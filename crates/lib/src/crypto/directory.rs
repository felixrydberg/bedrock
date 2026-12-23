//! Optimistic-concurrency manager and cached resolver for regional tenant keys (#231 / E-02).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tonic::{Code, Status};

use crate::cdn::{self, Bulks, Changes};
use crate::client::{Client, Found};
use crate::datasets::capabilities::QUICKSILVER;

use super::cache::DekCache;
use super::metrics::CryptoMetrics;
use super::records::{
    INFRASTRUCTURE_NAMESPACE, KeyVersionEntry, RecordState, TenantKeyRecord, tenant_key_path,
};
use super::{CryptoError, Dek, KekRef, KeyProvider, KeyState, KeyVersion, WrappedDek};

/// Optimistic-concurrency transactions retried after a conflict before failing as unavailable.
const PLANS: u32 = 16;
/// Transient read/commit retries per step.
const READ_ATTEMPTS: u32 = 4;

/// Manages regional tenant key records in `quicksilver/infrastructure` with `If-Match` optimistic concurrency.
pub struct TenantKeyManager<B> {
    client: Arc<Client>,
    bulks: B,
}

impl<B: Bulks> TenantKeyManager<B> {
    /// Creates a manager reading via `client` and committing optimistic-concurrency bulks via `bulks`.
    pub fn new(client: impl Into<Arc<Client>>, bulks: B) -> Self {
        Self {
            client: client.into(),
            bulks,
        }
    }

    /// Reads the tenant key record for `(tenant_id, region)` at `min_revision` or later.
    pub async fn read(
        &self,
        tenant_id: &str,
        region: &str,
        min_revision: u64,
    ) -> Result<Option<(TenantKeyRecord, u64)>, CryptoError> {
        read_record(&self.client, tenant_id, region, min_revision).await
    }

    /// Provisions an active v1 wrapped DEK for `(tenant_id, region)`.
    ///
    /// Idempotent when an active record already exists; returns [`CryptoError::Revoked`] if revoked.
    pub async fn provision(
        &self,
        tenant_id: &str,
        region: &str,
        kek_ref: &KekRef,
        provider: &dyn KeyProvider,
    ) -> Result<TenantKeyRecord, CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        let key = path.into_bytes();
        let mut prepared_entry: Option<KeyVersionEntry> = None;
        let mut at = 0;

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            if let Some(record) = existing {
                return match record.key_state()? {
                    KeyState::Active => Ok(record),
                    KeyState::Revoked => Err(CryptoError::Revoked {
                        tenant: tenant_id.to_owned(),
                        region: region.to_owned(),
                    }),
                };
            }

            let entry = match prepared_entry.clone() {
                Some(entry) => entry,
                None => {
                    let dek = Dek::generate();
                    let wrapped = provider.wrap(kek_ref, &dek).await?;
                    let entry = KeyVersionEntry {
                        key_version: KeyVersion::first().get(),
                        kek_ref: kek_ref.as_str().to_owned(),
                        wrapped_dek: wrapped.into_bytes(),
                        created_at_ms: crate::wall_ms(),
                    };
                    prepared_entry = Some(entry.clone());
                    entry
                }
            };
            let record = TenantKeyRecord {
                tenant_id: tenant_id.to_owned(),
                region: region.to_owned(),
                active_version: KeyVersion::first().get(),
                state: RecordState::Active as i32,
                versions: vec![entry],
                updated_at_ms: crate::wall_ms(),
            };
            record.validate()?;
            let changes = vec![(key.clone(), Some(record.encode_record()))];
            match commit_with_retry(&self.bulks, changes, rev).await {
                Ok(_) => return Ok(record),
                Err(CommitStepError::Conflict(head)) => at = head,
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }

    /// Re-wraps every key version under `new_kek_ref` without changing `key_version` or rewriting data.
    ///
    /// Calls [`KeyProvider::rewrap`] when `new_kek_ref` matches an entry's current `kek_ref`, or
    /// `unwrap` + `wrap` when migrating to a different `kek_ref`. Refuses revoked records and
    /// returns [`CryptoError::NotFound`] when missing.
    pub async fn rotate_kek(
        &self,
        tenant_id: &str,
        region: &str,
        new_kek_ref: &KekRef,
        provider: &dyn KeyProvider,
    ) -> Result<TenantKeyRecord, CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        let key = path.clone().into_bytes();
        let mut at = 0;

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            let mut record = existing.ok_or_else(|| CryptoError::NotFound(path.clone()))?;
            if record.key_state()? == KeyState::Revoked {
                return Err(CryptoError::Revoked {
                    tenant: tenant_id.to_owned(),
                    region: region.to_owned(),
                });
            }

            for entry in &mut record.versions {
                let current_kek = KekRef::new(&entry.kek_ref)?;
                let current_wrapped = WrappedDek::new(entry.wrapped_dek.clone())?;
                let rewrapped = if &current_kek == new_kek_ref {
                    provider.rewrap(&current_kek, &current_wrapped).await?
                } else {
                    let dek = provider.unwrap(&current_kek, &current_wrapped).await?;
                    provider.wrap(new_kek_ref, &dek).await?
                };
                entry.kek_ref = new_kek_ref.as_str().to_owned();
                entry.wrapped_dek = rewrapped.into_bytes();
            }
            record.updated_at_ms = crate::wall_ms();
            record.validate()?;

            let changes = vec![(key.clone(), Some(record.encode_record()))];
            match commit_with_retry(&self.bulks, changes, rev).await {
                Ok(_) => return Ok(record),
                Err(CommitStepError::Conflict(head)) => at = head,
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }

    /// Generates a new 256-bit DEK, wraps it with `kek_ref`, and appends `active_version + 1`.
    ///
    /// Retains older versions so existing ciphertexts remain decryptable. Refuses revoked records
    /// and returns [`CryptoError::NotFound`] when missing.
    pub async fn rotate_dek(
        &self,
        tenant_id: &str,
        region: &str,
        kek_ref: &KekRef,
        provider: &dyn KeyProvider,
    ) -> Result<TenantKeyRecord, CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        let key = path.clone().into_bytes();
        let mut prepared_wrapped: Option<(WrappedDek, u64)> = None;
        let mut at = 0;

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            let mut record = existing.ok_or_else(|| CryptoError::NotFound(path.clone()))?;
            if record.key_state()? == KeyState::Revoked {
                return Err(CryptoError::Revoked {
                    tenant: tenant_id.to_owned(),
                    region: region.to_owned(),
                });
            }

            let next_version = record
                .active_version
                .checked_add(1)
                .ok_or_else(|| CryptoError::InvalidInput("key_version overflow".into()))?;
            let (wrapped, created_at_ms) = match prepared_wrapped.clone() {
                Some(pair) => pair,
                None => {
                    let dek = Dek::generate();
                    let wrapped = provider.wrap(kek_ref, &dek).await?;
                    let now = crate::wall_ms();
                    prepared_wrapped = Some((wrapped.clone(), now));
                    (wrapped, now)
                }
            };

            record.versions.push(KeyVersionEntry {
                key_version: next_version,
                kek_ref: kek_ref.as_str().to_owned(),
                wrapped_dek: wrapped.into_bytes(),
                created_at_ms,
            });
            record.active_version = next_version;
            record.updated_at_ms = crate::wall_ms();
            record.validate()?;

            let changes = vec![(key.clone(), Some(record.encode_record()))];
            match commit_with_retry(&self.bulks, changes, rev).await {
                Ok(_) => return Ok(record),
                Err(CommitStepError::Conflict(head)) => at = head,
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }

    /// Marks the tenant key record revoked. Terminal and idempotent; returns [`CryptoError::NotFound`] if missing.
    pub async fn revoke(
        &self,
        tenant_id: &str,
        region: &str,
    ) -> Result<TenantKeyRecord, CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        let key = path.clone().into_bytes();
        let mut at = 0;

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            let mut record = existing.ok_or_else(|| CryptoError::NotFound(path.clone()))?;
            if record.key_state()? == KeyState::Revoked {
                return Ok(record);
            }

            record.state = RecordState::Revoked as i32;
            record.updated_at_ms = crate::wall_ms();
            record.validate()?;

            let changes = vec![(key.clone(), Some(record.encode_record()))];
            match commit_with_retry(&self.bulks, changes, rev).await {
                Ok(_) => return Ok(record),
                Err(CommitStepError::Conflict(head)) => at = head,
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }
}

/// Resolves and caches unwrapped tenant [`Dek`]s from `quicksilver/infrastructure`.
pub struct TenantKeyResolver {
    client: Arc<Client>,
    cache: Arc<DekCache>,
    providers: BTreeMap<String, Arc<dyn KeyProvider>>,
    metrics: Option<Arc<CryptoMetrics>>,
}

impl TenantKeyResolver {
    /// Creates a resolver backed by `client`, `cache`, and region-keyed `providers`.
    pub fn new(
        client: impl Into<Arc<Client>>,
        cache: Arc<DekCache>,
        providers: BTreeMap<String, Arc<dyn KeyProvider>>,
    ) -> Self {
        Self {
            client: client.into(),
            cache,
            providers,
            metrics: None,
        }
    }

    /// Attaches [`CryptoMetrics`] to this resolver.
    pub fn with_metrics(mut self, metrics: Arc<CryptoMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Returns the underlying [`DekCache`].
    pub fn cache(&self) -> &Arc<DekCache> {
        &self.cache
    }

    /// Resolves `(target_version, Dek)` for `(tenant_id, region)`, unwrapping via `DekCache`.
    ///
    /// Evicts `(tenant_id, region)` from the cache immediately and returns [`CryptoError::Revoked`]
    /// if the authoritative record is revoked.
    pub async fn resolve(
        &self,
        tenant_id: &str,
        region: &str,
        version: Option<KeyVersion>,
    ) -> Result<(KeyVersion, Arc<Dek>), CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        let record = match read_record(&self.client, tenant_id, region, 0).await {
            Ok(Some((record, _))) => record,
            Ok(None) => return Err(CryptoError::NotFound(path)),
            Err(err) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record_kms_error("directory", err.outcome_label());
                }
                return Err(err);
            }
        };

        if record.key_state()? == KeyState::Revoked {
            self.cache.evict_tenant_region(tenant_id, region);
            let err = CryptoError::Revoked {
                tenant: tenant_id.to_owned(),
                region: region.to_owned(),
            };
            if let Some(metrics) = &self.metrics {
                metrics.record_kms_error("directory", err.outcome_label());
            }
            return Err(err);
        }

        let active_version = KeyVersion::new(record.active_version)?;
        let target_version = version.unwrap_or(active_version);
        let entry = record.entry(target_version).ok_or_else(|| {
            CryptoError::NotFound(format!("{path} version {}", target_version.get()))
        })?;
        let provider = self.providers.get(region).ok_or_else(|| {
            CryptoError::Unavailable(format!("no key provider configured for region {region}"))
        })?;
        let kek_ref = KekRef::new(&entry.kek_ref)?;
        let wrapped = WrappedDek::new(entry.wrapped_dek.clone())?;

        let dek = self
            .cache
            .get_or_load(
                tenant_id,
                region,
                target_version,
                provider.provider_name(),
                || async { provider.unwrap(&kek_ref, &wrapped).await },
            )
            .await?;
        Ok((target_version, dek))
    }

    /// Checks whether `(tenant_id, region)` is revoked, evicting the cache immediately when revoked.
    pub async fn is_revoked(&self, tenant_id: &str, region: &str) -> Result<bool, CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        let Some((record, _)) = read_record(&self.client, tenant_id, region, 0).await? else {
            return Err(CryptoError::NotFound(path));
        };
        let revoked = record.key_state()? == KeyState::Revoked;
        if revoked {
            self.cache.evict_tenant_region(tenant_id, region);
        }
        Ok(revoked)
    }
}

enum CommitStepError {
    Conflict(u64),
    Crypto(CryptoError),
}

async fn read_record(
    client: &Client,
    tenant_id: &str,
    region: &str,
    min_revision: u64,
) -> Result<Option<(TenantKeyRecord, u64)>, CryptoError> {
    let path = tenant_key_path(tenant_id, region)?;
    // Type-erase `client.get` so callers do not exceed async future recursion limits.
    let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
        Box::pin(client.get(
            QUICKSILVER,
            QUICKSILVER,
            INFRASTRUCTURE_NAMESPACE,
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
        return Ok(None);
    };
    let record = TenantKeyRecord::decode_record(&bytes)?;
    if record.tenant_id != tenant_id || record.region != region {
        return Err(CryptoError::Corruption(format!(
            "tenant key record mismatch at {path}: got ({}, {})",
            record.tenant_id, record.region
        )));
    }
    Ok(Some((record, found.revision)))
}

async fn read_with_retry(
    client: &Client,
    tenant_id: &str,
    region: &str,
    min_revision: u64,
) -> Result<(Option<TenantKeyRecord>, u64), CryptoError> {
    let path = tenant_key_path(tenant_id, region)?;
    let mut attempt = 1;
    loop {
        let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
            Box::pin(client.get(
                QUICKSILVER,
                QUICKSILVER,
                INFRASTRUCTURE_NAMESPACE,
                path.as_bytes(),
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
            Ok(found) => {
                let record = match found.value {
                    None => None,
                    Some(bytes) => {
                        let record = TenantKeyRecord::decode_record(&bytes)?;
                        if record.tenant_id != tenant_id || record.region != region {
                            return Err(CryptoError::Corruption(format!(
                                "tenant key record mismatch at {path}: got ({}, {})",
                                record.tenant_id, record.region
                            )));
                        }
                        Some(record)
                    }
                };
                return Ok((record, found.revision));
            }
            Err(CryptoError::Unavailable(_)) if attempt < READ_ATTEMPTS => {}
            Err(err) => return Err(err),
        }
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        attempt += 1;
    }
}

async fn commit_with_retry<B: Bulks>(
    bulks: &B,
    changes: Changes,
    expected: u64,
) -> Result<u64, CommitStepError> {
    match cdn::retry(|| {
        bulks.commit(
            QUICKSILVER,
            INFRASTRUCTURE_NAMESPACE,
            changes.clone(),
            Some(expected),
        )
    })
    .await
    {
        Ok(rev) => Ok(rev),
        Err(cdn::Error::Conflict(head)) => Err(CommitStepError::Conflict(head)),
        Err(cdn::Error::Invalid(reason)) => {
            Err(CommitStepError::Crypto(CryptoError::InvalidInput(reason)))
        }
        Err(cdn::Error::Unavailable(reason)) => {
            Err(CommitStepError::Crypto(CryptoError::Unavailable(reason)))
        }
    }
}

fn status_to_crypto(status: Status) -> CryptoError {
    match status.code() {
        Code::InvalidArgument => CryptoError::InvalidInput(status.message().to_owned()),
        Code::DataLoss => CryptoError::Corruption(status.message().to_owned()),
        _ => CryptoError::Unavailable(status.to_string()),
    }
}

fn contended() -> CryptoError {
    CryptoError::Unavailable(format!(
        "tenant key record changed under {PLANS} plans in a row"
    ))
}
