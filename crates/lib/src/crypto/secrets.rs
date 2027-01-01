//! Multi-region envelope encryption and resolution for Worker `env` secrets (#231 / E-06).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use sha2::{Digest, Sha256};
use tonic::{Code, Status};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::cdn::{self, Bulks};
use crate::client::{Client, Found};
use crate::datasets::capabilities::QUICKSILVER;
use crate::deploy::{self, SecretMap, WorkerSecretsBundle};

use super::aead::{self, Aad};
use super::cache::{DekCache, DekScope};
use super::metrics::CryptoMetrics;
use super::providers::RegionKeyProviders;
use super::records::{self, TenantKeyRecord};
use super::{CryptoError, Dek, KekRef, KeyProvider, KeyState, KeyVersion, WrappedDek};

const WORKER_SECRET_DOMAIN: &str = "worker-secret";
/// Optimistic-concurrency transactions retried after a conflict before failing as unavailable.
const PLANS: u32 = 16;
/// Transient read retries per step.
const READ_ATTEMPTS: u32 = 4;

/// Decrypted Worker `env` secrets whose values are zeroized on drop and redacted from `Debug`.
#[derive(Clone, Default)]
pub struct ResolvedSecrets(BTreeMap<String, String>);

impl ResolvedSecrets {
    pub fn new(entries: BTreeMap<String, String>) -> Self {
        Self(entries)
    }

    pub fn as_map(&self) -> &BTreeMap<String, String> {
        &self.0
    }

    /// Merges plain `vars` with these secrets; secrets override plain vars sharing a name.
    pub fn merge_vars(&self, vars: &BTreeMap<String, String>) -> Self {
        let mut merged = vars.clone();
        for (key, value) in &self.0 {
            merged.insert(key.clone(), value.clone());
        }
        Self(merged)
    }
}

impl Deref for ResolvedSecrets {
    type Target = BTreeMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Zeroize for ResolvedSecrets {
    fn zeroize(&mut self) {
        for value in self.0.values_mut() {
            value.zeroize();
        }
        self.0.clear();
    }
}

impl ZeroizeOnDrop for ResolvedSecrets {}

impl Drop for ResolvedSecrets {
    fn drop(&mut self) {
        self.zeroize();
    }
}

impl fmt::Debug for ResolvedSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ResolvedSecrets([REDACTED])")
    }
}

/// Request to encrypt and store one versioned Worker secrets bundle in `quicksilver/deployments`.
pub struct SecretWriteRequest<'a> {
    pub tenant_id: &'a str,
    pub worker_id: &'a str,
    pub version: u64,
    pub secrets: &'a BTreeMap<String, String>,
    pub region_keks: &'a BTreeMap<String, KekRef>,
    pub home_region: &'a str,
    pub pinned: bool,
}

/// Encrypts `req.secrets` under a fresh 256-bit DEK, wraps that DEK for each entry in
/// `req.region_keks`, and commits the [`WorkerSecretsBundle`] to `quicksilver/deployments`
/// with write-once immutability per `(worker_id, version)`.
///
/// When `req.pinned` is true, only `req.region_keks` entries are wrapped (no fallback is added).
/// Unpinned bundles must include `req.home_region` in `req.region_keks`.
/// Never persists plaintext secrets or a plaintext DEK.
pub async fn publish_worker_secrets<B: Bulks>(
    client: &Client,
    bulks: &B,
    providers: &RegionKeyProviders,
    req: SecretWriteRequest<'_>,
) -> Result<WorkerSecretsBundle, CryptoError> {
    records::validate_segment("tenant_id", req.tenant_id)?;
    records::validate_segment("worker_id", req.worker_id)?;
    records::validate_segment("home_region", req.home_region)?;
    if req.version == 0 {
        return Err(CryptoError::InvalidInput(
            "secret version must be >= 1".into(),
        ));
    }
    if req.region_keks.is_empty() {
        return Err(CryptoError::InvalidInput(
            "region_keks must not be empty".into(),
        ));
    }
    for region in req.region_keks.keys() {
        records::validate_segment("region", region)?;
    }
    if !req.pinned && !req.region_keks.contains_key(req.home_region) {
        return Err(CryptoError::InvalidInput(format!(
            "unpinned worker secrets must include home_region {} in region_keks",
            req.home_region
        )));
    }
    let key = deploy::secrets_key(req.worker_id, req.version)
        .map_err(|err| CryptoError::InvalidInput(err.to_string()))?;

    let mut regions = BTreeSet::new();
    regions.insert(req.home_region);
    for region in req.region_keks.keys() {
        regions.insert(region.as_str());
    }
    for region in regions {
        ensure_tenant_not_revoked(client, req.tenant_id, region).await?;
    }

    let mut resolved_providers = Vec::with_capacity(req.region_keks.len());
    for (region, kek_ref) in req.region_keks {
        let provider = providers
            .resolve(region, kek_ref)
            .map_err(|err| match err {
                CryptoError::RegionDenied { region, .. } => CryptoError::RegionDenied {
                    worker: req.worker_id.to_owned(),
                    region,
                },
                other => other,
            })?;
        resolved_providers.push((region, kek_ref, provider));
    }

    let mut prepared: Option<(WorkerSecretsBundle, Vec<u8>)> = None;
    let mut at = 0;
    for _ in 0..PLANS {
        let (existing, rev) = read_secret_slot(client, &key, at).await?;
        if let Some(existing_bytes) = existing {
            if let Some((bundle, encoded)) = &prepared
                && existing_bytes == *encoded
            {
                return Ok(bundle.clone());
            }
            return Err(CryptoError::InvalidInput(format!(
                "secret version {} already exists for worker {}",
                req.version, req.worker_id
            )));
        }
        if prepared.is_none() {
            let bundle = build_secret_bundle(&req, &resolved_providers).await?;
            let encoded_bundle = bundle.encode_to_vec();
            prepared = Some((bundle, encoded_bundle));
        }
        let encoded_bundle = prepared.as_ref().expect("bundle prepared").1.clone();
        let changes = vec![(key.clone(), Some(encoded_bundle))];
        match cdn::retry(|| {
            bulks.commit(QUICKSILVER, deploy::NAMESPACE, changes.clone(), Some(rev))
        })
        .await
        {
            Ok(_) => return Ok(prepared.expect("bundle prepared").0),
            Err(cdn::Error::Conflict(head)) => at = head,
            Err(cdn::Error::Invalid(reason)) => return Err(CryptoError::InvalidInput(reason)),
            Err(cdn::Error::Unavailable(reason)) => return Err(CryptoError::Unavailable(reason)),
        }
    }
    Err(CryptoError::Unavailable(format!(
        "secret records changed under {PLANS} plans in a row"
    )))
}

async fn build_secret_bundle(
    req: &SecretWriteRequest<'_>,
    resolved_providers: &[(&String, &KekRef, Arc<dyn KeyProvider>)],
) -> Result<WorkerSecretsBundle, CryptoError> {
    let secret_dek = Dek::generate();
    let derived = aead::derive_subkey(&secret_dek, WORKER_SECRET_DOMAIN, req.worker_id);

    let mut secret_map = SecretMap {
        entries: req.secrets.clone(),
    };
    let mut encoded = Zeroizing::new(Vec::with_capacity(secret_map.encoded_len()));
    let encode_result = secret_map.encode(&mut *encoded);
    for value in secret_map.entries.values_mut() {
        value.zeroize();
    }
    encode_result
        .map_err(|err| CryptoError::InvalidInput(format!("failed to encode secret map: {err}")))?;

    let ciphertext = aead::encrypt(
        &derived,
        KeyVersion::first(),
        &Aad::worker_secret(
            req.tenant_id,
            req.worker_id,
            req.version,
            req.home_region,
            req.pinned,
        ),
        &encoded,
    )?;

    let mut wrapped_deks = BTreeMap::new();
    let mut kek_refs = BTreeMap::new();
    for (region, kek_ref, provider) in resolved_providers {
        let wrapped = provider.wrap(kek_ref, &secret_dek).await?;
        wrapped_deks.insert((*region).clone(), wrapped.into_bytes());
        kek_refs.insert((*region).clone(), kek_ref.as_str().to_owned());
    }

    let bundle = WorkerSecretsBundle {
        tenant_id: req.tenant_id.to_owned(),
        worker_id: req.worker_id.to_owned(),
        version: req.version,
        ciphertext,
        wrapped_deks,
        kek_refs,
        home_region: req.home_region.to_owned(),
        pinned: req.pinned,
        created_at_ms: crate::wall_ms(),
    };
    bundle
        .validate()
        .map_err(|status| CryptoError::InvalidInput(status.message().to_owned()))?;
    Ok(bundle)
}

/// Resolves, regionally authorizes, unwraps (cached in [`DekCache`]), and decrypts Worker secrets.
pub struct WorkerSecretResolver {
    client: Arc<Client>,
    cache: Arc<DekCache>,
    providers: Arc<RegionKeyProviders>,
    local_region: String,
    metrics: Option<Arc<CryptoMetrics>>,
}

impl WorkerSecretResolver {
    pub fn new(
        client: Arc<Client>,
        cache: Arc<DekCache>,
        providers: Arc<RegionKeyProviders>,
        local_region: impl Into<String>,
    ) -> Self {
        Self {
            client,
            cache,
            providers,
            local_region: local_region.into(),
            metrics: None,
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<CryptoMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn local_region(&self) -> &str {
        &self.local_region
    }

    pub fn cache(&self) -> &Arc<DekCache> {
        &self.cache
    }

    /// Reads and validates `worker_id`'s secret bundle at `version` (from `min_revision`) without
    /// touching KMS, returning a 32-byte fingerprint of its ciphertext so callers can distinguish
    /// replacement bundles published at the same version after `delete_worker`.
    pub async fn bundle_fingerprint(
        &self,
        tenant_id: &str,
        worker_id: &str,
        version: u64,
        min_revision: u64,
    ) -> Result<[u8; 32], CryptoError> {
        records::validate_segment("tenant_id", tenant_id)?;
        records::validate_segment("worker_id", worker_id)?;
        if version == 0 {
            return Err(CryptoError::InvalidInput(
                "secret version must be >= 1".into(),
            ));
        }

        let key = deploy::secrets_key(worker_id, version)
            .map_err(|err| CryptoError::InvalidInput(err.to_string()))?;
        let path = std::str::from_utf8(&key).expect("secrets_key is valid UTF-8");
        let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
            Box::pin(self.client.get(
                QUICKSILVER,
                QUICKSILVER,
                deploy::NAMESPACE,
                &key,
                min_revision,
            ));
        let found = found.await.map_err(status_to_crypto)?;
        if found.revision < min_revision {
            return Err(CryptoError::Unavailable(format!(
                "answered at revision {}, below {min_revision}",
                found.revision
            )));
        }
        let Some(bytes) = found.value else {
            return Err(CryptoError::NotFound(path.to_owned()));
        };
        let bundle = WorkerSecretsBundle::decode(bytes.as_slice())
            .map_err(|err| CryptoError::Corruption(format!("invalid secret bundle: {err}")))?;
        bundle
            .validate()
            .map_err(|status| CryptoError::Corruption(status.message().to_owned()))?;
        if bundle.tenant_id != tenant_id
            || bundle.worker_id != worker_id
            || bundle.version != version
        {
            return Err(CryptoError::Corruption(format!(
                "secret bundle identity mismatch at {path}: got ({}, {}, v{})",
                bundle.tenant_id, bundle.worker_id, bundle.version
            )));
        }
        Ok(Sha256::digest(&bundle.ciphertext).into())
    }

    /// Fetches and decrypts `worker_id`'s secrets at `version` (readable from `min_revision`).
    ///
    /// Enforces crypto-level regional pinning: uses `local_region` if wrapped for it, falls back
    /// to `home_region` only when `!bundle.pinned`, and otherwise fails closed with
    /// [`CryptoError::RegionDenied`].
    pub async fn resolve(
        &self,
        tenant_id: &str,
        worker_id: &str,
        version: u64,
        min_revision: u64,
    ) -> Result<ResolvedSecrets, CryptoError> {
        records::validate_segment("tenant_id", tenant_id)?;
        records::validate_segment("worker_id", worker_id)?;
        records::validate_segment("local_region", &self.local_region)?;
        if version == 0 {
            return Err(CryptoError::InvalidInput(
                "secret version must be >= 1".into(),
            ));
        }

        let key = deploy::secrets_key(worker_id, version)
            .map_err(|err| CryptoError::InvalidInput(err.to_string()))?;
        let path = std::str::from_utf8(&key).expect("secrets_key is valid UTF-8");
        // Type-erase `client.get` so callers do not exceed async future recursion limits.
        let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
            Box::pin(self.client.get(
                QUICKSILVER,
                QUICKSILVER,
                deploy::NAMESPACE,
                &key,
                min_revision,
            ));
        let (revocation, found) = tokio::join!(
            ensure_tenant_not_revoked(&self.client, tenant_id, &self.local_region),
            found,
        );
        revocation?;
        let found = found.map_err(status_to_crypto)?;
        if found.revision < min_revision {
            return Err(CryptoError::Unavailable(format!(
                "answered at revision {}, below {min_revision}",
                found.revision
            )));
        }
        let Some(bytes) = found.value else {
            return Err(CryptoError::NotFound(path.to_owned()));
        };

        let bundle = WorkerSecretsBundle::decode(bytes.as_slice())
            .map_err(|err| CryptoError::Corruption(format!("invalid secret bundle: {err}")))?;
        bundle
            .validate()
            .map_err(|status| CryptoError::Corruption(status.message().to_owned()))?;
        if bundle.tenant_id != tenant_id
            || bundle.worker_id != worker_id
            || bundle.version != version
        {
            return Err(CryptoError::Corruption(format!(
                "secret bundle identity mismatch at {path}: got ({}, {}, v{})",
                bundle.tenant_id, bundle.worker_id, bundle.version
            )));
        }

        let target_region = if bundle.wrapped_deks.contains_key(&self.local_region) {
            &self.local_region
        } else if !bundle.pinned && bundle.wrapped_deks.contains_key(&bundle.home_region) {
            &bundle.home_region
        } else {
            return Err(CryptoError::RegionDenied {
                worker: worker_id.to_owned(),
                region: self.local_region.clone(),
            });
        };
        if target_region != &self.local_region {
            ensure_tenant_not_revoked(&self.client, tenant_id, target_region).await?;
        }
        if bundle.home_region != self.local_region && bundle.home_region != *target_region {
            ensure_tenant_not_revoked(&self.client, tenant_id, &bundle.home_region).await?;
        }

        let raw_kek_ref = bundle
            .kek_refs
            .get(target_region)
            .ok_or_else(|| CryptoError::Corruption("missing kek_ref for target region".into()))?;
        let kek_ref = KekRef::new(raw_kek_ref.as_str())
            .map_err(|err| CryptoError::Corruption(err.to_string()))?;
        let raw_wrapped = bundle.wrapped_deks.get(target_region).ok_or_else(|| {
            CryptoError::Corruption("missing wrapped_dek for target region".into())
        })?;
        let wrapped = WrappedDek::new(raw_wrapped.clone())
            .map_err(|err| CryptoError::Corruption(err.to_string()))?;
        let provider =
            self.providers
                .resolve(target_region, &kek_ref)
                .map_err(|err| match err {
                    CryptoError::RegionDenied { region, .. } => CryptoError::RegionDenied {
                        worker: worker_id.to_owned(),
                        region,
                    },
                    CryptoError::NotFound(reason) => CryptoError::Unavailable(reason),
                    other => other,
                })?;

        let wrapped_fp = wrapped_dek_fingerprint(raw_wrapped);
        let cache_tenant = format!(
            "worker:{}:{tenant_id}:{}:{worker_id}:{version}:{wrapped_fp}",
            tenant_id.len(),
            worker_id.len()
        );
        let secret_dek = self
            .cache
            .get_or_load_scoped(
                DekScope::WorkerSecret,
                &cache_tenant,
                target_region,
                KeyVersion::first(),
                provider.provider_name(),
                || async { provider.unwrap(&kek_ref, &wrapped).await },
            )
            .await?;

        let derived = aead::derive_subkey(&secret_dek, WORKER_SECRET_DOMAIN, worker_id);
        let (_, plaintext) = match aead::decrypt(
            &derived,
            Some(KeyVersion::first()),
            &Aad::worker_secret(
                tenant_id,
                worker_id,
                version,
                &bundle.home_region,
                bundle.pinned,
            ),
            &bundle.ciphertext,
        ) {
            Ok(decrypted) => decrypted,
            Err(err) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record_aead_failure(err.outcome_label());
                }
                return Err(err);
            }
        };

        let secret_map = SecretMap::decode(plaintext.as_slice())
            .map_err(|err| CryptoError::Corruption(format!("invalid secret map: {err}")))?;
        Ok(ResolvedSecrets::new(secret_map.entries))
    }
}

fn wrapped_dek_fingerprint(raw_wrapped: &[u8]) -> String {
    use std::fmt::Write;
    let digest = Sha256::digest(raw_wrapped);
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

async fn read_secret_slot(
    client: &Client,
    key: &[u8],
    min_revision: u64,
) -> Result<(Option<Vec<u8>>, u64), CryptoError> {
    let mut attempt = 1;
    loop {
        // Type-erase `client.get` so callers do not exceed async future recursion limits.
        let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
            Box::pin(client.get(
                QUICKSILVER,
                QUICKSILVER,
                deploy::NAMESPACE,
                key,
                min_revision,
            ));
        match found.await.map_err(status_to_crypto) {
            Ok(found) if found.revision < min_revision => {
                let err = CryptoError::Unavailable(format!(
                    "answered at revision {}, below {min_revision}",
                    found.revision
                ));
                if attempt >= READ_ATTEMPTS {
                    return Err(err);
                }
            }
            Ok(found) => return Ok((found.value, found.revision)),
            Err(CryptoError::Unavailable(_)) if attempt < READ_ATTEMPTS => {}
            Err(err) => return Err(err),
        }
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        attempt += 1;
    }
}

async fn ensure_tenant_not_revoked(
    client: &Client,
    tenant_id: &str,
    region: &str,
) -> Result<(), CryptoError> {
    let path = records::tenant_key_path(tenant_id, region)?;
    let mut attempt = 1;
    loop {
        // Type-erase `client.get` so callers do not exceed async future recursion limits.
        let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
            Box::pin(client.get(
                QUICKSILVER,
                QUICKSILVER,
                records::INFRASTRUCTURE_NAMESPACE,
                path.as_bytes(),
                0,
            ));
        match found.await.map_err(status_to_crypto) {
            Ok(found) => {
                if let Some(bytes) = found.value {
                    let record = TenantKeyRecord::decode_record(&bytes)?;
                    if record.key_state()? == KeyState::Revoked {
                        return Err(CryptoError::Revoked {
                            tenant: tenant_id.to_owned(),
                            region: region.to_owned(),
                        });
                    }
                }
                return Ok(());
            }
            Err(CryptoError::Unavailable(_)) if attempt < READ_ATTEMPTS => {}
            Err(err) => return Err(err),
        }
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        attempt += 1;
    }
}

fn status_to_crypto(status: Status) -> CryptoError {
    match status.code() {
        Code::InvalidArgument => CryptoError::InvalidInput(status.message().to_owned()),
        Code::DataLoss => CryptoError::Corruption(status.message().to_owned()),
        _ => CryptoError::Unavailable(status.to_string()),
    }
}
