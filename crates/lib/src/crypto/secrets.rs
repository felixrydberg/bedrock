//! Multi-region envelope encryption and resolution for Worker `env` secrets (#231 / E-06).

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;

use prost::Message;
use tonic::{Code, Status};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::cdn::{self, Bulks};
use crate::client::{Client, Found};
use crate::datasets::capabilities::QUICKSILVER;
use crate::deploy::{self, SecretMap, WorkerSecretsBundle};

use super::aead::{self, Aad};
use super::cache::DekCache;
use super::metrics::CryptoMetrics;
use super::providers::RegionKeyProviders;
use super::records;
use super::{CryptoError, Dek, KekRef, KeyVersion, WrappedDek};

const WORKER_SECRET_DOMAIN: &str = "worker-secret";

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
/// `req.region_keks`, and commits the [`WorkerSecretsBundle`] to `quicksilver/deployments`.
///
/// When `req.pinned` is true, only `req.region_keks` entries are wrapped (no fallback is added).
/// Never persists plaintext secrets or a plaintext DEK.
pub async fn publish_worker_secrets<B: Bulks>(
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
        &Aad::worker_secret(req.tenant_id, req.worker_id, req.version),
        &encoded,
    )?;

    let mut wrapped_deks = BTreeMap::new();
    let mut kek_refs = BTreeMap::new();
    for (region, kek_ref) in req.region_keks {
        let provider = providers.resolve(region, kek_ref)?;
        let wrapped = provider.wrap(kek_ref, &secret_dek).await?;
        wrapped_deks.insert(region.clone(), wrapped.into_bytes());
        kek_refs.insert(region.clone(), kek_ref.as_str().to_owned());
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

    let key = deploy::secrets_key(req.worker_id, req.version).into_bytes();
    let changes = vec![(key, Some(bundle.encode_to_vec()))];
    cdn::retry(|| bulks.commit(QUICKSILVER, deploy::NAMESPACE, changes.clone(), None))
        .await
        .map_err(|err| match err {
            cdn::Error::Invalid(reason) => CryptoError::InvalidInput(reason),
            cdn::Error::Conflict(head) => {
                CryptoError::Unavailable(format!("secret write conflicted at revision {head}"))
            }
            cdn::Error::Unavailable(reason) => CryptoError::Unavailable(reason),
        })?;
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

        let path = deploy::secrets_key(worker_id, version);
        // Type-erase `client.get` so callers do not exceed async future recursion limits.
        let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
            Box::pin(self.client.get(
                QUICKSILVER,
                QUICKSILVER,
                deploy::NAMESPACE,
                path.as_bytes(),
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
            return Err(CryptoError::NotFound(path));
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
                    other => other,
                })?;

        let cache_tenant = format!(
            "worker:{}:{tenant_id}:{}:{worker_id}:{version}",
            tenant_id.len(),
            worker_id.len()
        );
        let secret_dek = self
            .cache
            .get_or_load(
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
            &Aad::worker_secret(tenant_id, worker_id, version),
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

fn status_to_crypto(status: Status) -> CryptoError {
    match status.code() {
        Code::InvalidArgument => CryptoError::InvalidInput(status.message().to_owned()),
        Code::DataLoss => CryptoError::Corruption(status.message().to_owned()),
        _ => CryptoError::Unavailable(status.to_string()),
    }
}
