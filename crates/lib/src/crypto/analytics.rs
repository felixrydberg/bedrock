//! Home-region envelope encryption for Analytics WAL batches, Parquet objects, and S3 CAS catalog (#231 / E-05, #232 / A-01).

#[cfg(any(test, madsim, feature = "test-support"))]
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message;
use tonic::{Code, Status};
use zeroize::Zeroizing;

use crate::cdn::{self, Bulks, Changes};
use crate::client::{Client, Found};
use crate::datasets::capabilities::QUICKSILVER;

use super::aead::{self, Aad};
use super::cache::{DekCache, DekScope};
use super::directory::list_with_retry;
use super::metrics::CryptoMetrics;
use super::providers::RegionKeyProviders;
use super::records::{self, INFRASTRUCTURE_NAMESPACE, TenantKeyRecord};
use super::{CryptoError, Dek, DerivedKey, KekRef, KeyState, KeyVersion, WrappedDek};

pub const FORMAT_VERSION: u32 = 1;
const ANALYTICS_WAL_DOMAIN: &str = "analytics-wal";
const ANALYTICS_PARQUET_DOMAIN: &str = "analytics-parquet";
const ANALYTICS_CATALOG_DOMAIN: &str = "analytics-catalog";
const PLANS: u32 = 16;
const READ_ATTEMPTS: u32 = 4;

/// Returns the Quicksilver `infrastructure` key path `analytics/keys/{dataset_id}`.
pub fn dataset_key_path(dataset_id: &str) -> Result<String, CryptoError> {
    records::validate_segment("dataset_id", dataset_id)?;
    Ok(format!("analytics/keys/{dataset_id}"))
}

/// One wrapped DEK version inside [`AnalyticsDatasetKeys`]. Never holds plaintext key material.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AnalyticsKeyVersion {
    #[prost(uint32, tag = "1")]
    pub key_version: u32,
    #[prost(bytes = "vec", tag = "2")]
    pub wrapped_dek: Vec<u8>,
    #[prost(string, tag = "3")]
    pub kek_ref: String,
    #[prost(uint64, tag = "4")]
    pub created_at_ms: u64,
}

/// Per-dataset `home_region`-only envelope key record stored at `analytics/keys/{dataset_id}`.
///
/// Every analytics dataset (customer and `_system`) is strictly pinned to its `home_region`:
/// each DEK version is wrapped solely for `home_region`, enforcing regional residency
/// cryptographically.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AnalyticsDatasetKeys {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(string, tag = "2")]
    pub tenant_id: String,
    #[prost(string, tag = "3")]
    pub dataset_id: String,
    #[prost(string, tag = "4")]
    pub home_region: String,
    #[prost(uint32, tag = "6")]
    pub active_version: u32,
    #[prost(message, repeated, tag = "7")]
    pub versions: Vec<AnalyticsKeyVersion>,
    #[prost(uint64, tag = "8")]
    pub updated_at_ms: u64,
}

impl AnalyticsDatasetKeys {
    pub fn validate(&self) -> Result<(), CryptoError> {
        if self.format_version != FORMAT_VERSION {
            return Err(CryptoError::InvalidInput(format!(
                "unsupported analytics key format version {}",
                self.format_version
            )));
        }
        records::validate_segment("tenant_id", &self.tenant_id)?;
        records::validate_segment("dataset_id", &self.dataset_id)?;
        records::validate_segment("home_region", &self.home_region)?;
        if self.active_version == 0 {
            return Err(CryptoError::InvalidInput(
                "active_version must be >= 1".into(),
            ));
        }
        if self.versions.is_empty() {
            return Err(CryptoError::InvalidInput(
                "versions must not be empty".into(),
            ));
        }
        let mut prev_version = 0u32;
        let mut found_active = false;
        for entry in &self.versions {
            if entry.key_version == 0 || entry.key_version <= prev_version {
                return Err(CryptoError::InvalidInput(
                    "versions must be strictly increasing and >= 1".into(),
                ));
            }
            prev_version = entry.key_version;
            if entry.key_version == self.active_version {
                found_active = true;
            }
            if entry.wrapped_dek.is_empty() {
                return Err(CryptoError::InvalidInput(
                    "wrapped_dek must not be empty".into(),
                ));
            }
            KekRef::new(entry.kek_ref.as_str())?;
        }
        if !found_active {
            return Err(CryptoError::InvalidInput(
                "active_version must exist in versions".into(),
            ));
        }
        Ok(())
    }

    pub fn active_entry(&self) -> Result<&AnalyticsKeyVersion, CryptoError> {
        let active = KeyVersion::new(self.active_version)?;
        self.entry(active).ok_or_else(|| {
            CryptoError::Corruption(format!(
                "active_version {} missing from versions",
                self.active_version
            ))
        })
    }

    pub fn entry(&self, version: KeyVersion) -> Option<&AnalyticsKeyVersion> {
        self.versions
            .iter()
            .find(|entry| entry.key_version == version.get())
    }

    pub fn encode_record(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    pub fn decode_record(bytes: &[u8]) -> Result<Self, CryptoError> {
        let record = Self::decode(bytes).map_err(|err| {
            CryptoError::Corruption(format!("invalid analytics dataset keys record: {err}"))
        })?;
        record.validate().map_err(|err| match err {
            CryptoError::Corruption(_) => err,
            other => CryptoError::Corruption(other.to_string()),
        })?;
        Ok(record)
    }
}

/// Request to provision v1 `home_region` keys for an analytics dataset.
pub struct DatasetKeyProvisionRequest<'a> {
    pub tenant_id: &'a str,
    pub dataset_id: &'a str,
    pub home_region: &'a str,
    pub kek_ref: &'a KekRef,
}

/// Manages `analytics/keys/{dataset_id}` records in `quicksilver/infrastructure`.
pub struct AnalyticsKeyManager<B> {
    client: Arc<Client>,
    bulks: B,
}

impl<B: Bulks> AnalyticsKeyManager<B> {
    pub fn new(client: impl Into<Arc<Client>>, bulks: B) -> Self {
        Self {
            client: client.into(),
            bulks,
        }
    }

    pub async fn read(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<Option<(AnalyticsDatasetKeys, u64)>, CryptoError> {
        let (record, rev) = read_dataset_keys(&self.client, dataset_id, min_revision).await?;
        Ok(record.map(|r| (r, rev)))
    }

    /// Provisions v1 wrapped DEK for `req.dataset_id` in `req.home_region`. Idempotent if already provisioned.
    ///
    /// Requires the tenant's key record for the home region, `_system` included, so that the
    /// tenant can be revoked; returns [`CryptoError::NotFound`] without one.
    pub async fn provision(
        &self,
        providers: &RegionKeyProviders,
        req: DatasetKeyProvisionRequest<'_>,
    ) -> Result<AnalyticsDatasetKeys, CryptoError> {
        let path = dataset_key_path(req.dataset_id)?;
        records::validate_segment("tenant_id", req.tenant_id)?;
        records::validate_segment("home_region", req.home_region)?;

        let provider =
            resolve_region_provider(providers, req.dataset_id, req.home_region, req.kek_ref)?;
        let key = path.into_bytes();
        let mut prepared: Option<AnalyticsKeyVersion> = None;
        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        for _ in 0..PLANS {
            let (existing, rev) = read_dataset_keys(&self.client, req.dataset_id, at).await?;
            if verified_head.is_none() {
                // Establish an authoritative head before trusting an Active/absent read or calling KMS.
                let probe_changes = match &existing {
                    Some(record) => vec![(key.clone(), Some(record.encode_record()))],
                    None => vec![(key.clone(), None)],
                };
                match commit_with_retry(&self.bulks, probe_changes, rev).await {
                    Ok(new_rev) => {
                        at = new_rev;
                        verified_head = Some(new_rev);
                    }
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
                continue;
            }
            if let Some(record) = existing {
                if record.tenant_id != req.tenant_id || record.home_region != req.home_region {
                    return Err(CryptoError::InvalidInput(format!(
                        "analytics dataset {} already provisioned with different identity or home_region",
                        req.dataset_id
                    )));
                }
                require_tenant_key(&self.client, req.tenant_id, req.home_region, at.max(rev))
                    .await?;
                return Ok(record);
            }
            require_tenant_key(&self.client, req.tenant_id, req.home_region, at.max(rev)).await?;

            let entry = match prepared.clone() {
                Some(entry) => entry,
                None => {
                    let entry =
                        wrap_new_version(KeyVersion::first(), req.kek_ref, &*provider).await?;
                    prepared = Some(entry.clone());
                    entry
                }
            };
            let record = AnalyticsDatasetKeys {
                format_version: FORMAT_VERSION,
                tenant_id: req.tenant_id.to_owned(),
                dataset_id: req.dataset_id.to_owned(),
                home_region: req.home_region.to_owned(),
                active_version: KeyVersion::first().get(),
                versions: vec![entry],
                updated_at_ms: crate::wall_ms(),
            };
            record.validate()?;
            let changes = vec![(key.clone(), Some(record.encode_record()))];
            match commit_with_retry(&self.bulks, changes, rev).await {
                Ok(_) => return Ok(record),
                Err(CommitStepError::Conflict(head)) => {
                    at = head;
                    verified_head = Some(head);
                }
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }

    /// Generates a new DEK version wrapped for `home_region` under `kek_ref` and advances `active_version`.
    pub async fn rotate_dek(
        &self,
        dataset_id: &str,
        kek_ref: &KekRef,
        providers: &RegionKeyProviders,
    ) -> Result<AnalyticsDatasetKeys, CryptoError> {
        let path = dataset_key_path(dataset_id)?;
        let key = path.clone().into_bytes();
        let mut prepared: Option<AnalyticsKeyVersion> = None;
        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        for _ in 0..PLANS {
            let (existing, rev) = read_dataset_keys(&self.client, dataset_id, at).await?;
            if verified_head.is_none() {
                let probe_changes = match &existing {
                    Some(record) => vec![(key.clone(), Some(record.encode_record()))],
                    None => vec![(key.clone(), None)],
                };
                match commit_with_retry(&self.bulks, probe_changes, rev).await {
                    Ok(new_rev) => {
                        at = new_rev;
                        verified_head = Some(new_rev);
                    }
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
                continue;
            }
            let Some(mut record) = existing else {
                return Err(CryptoError::NotFound(path));
            };
            ensure_tenant_not_revoked(
                &self.client,
                &record.tenant_id,
                &record.home_region,
                at.max(rev),
            )
            .await?;
            let provider =
                resolve_region_provider(providers, dataset_id, &record.home_region, kek_ref)?;
            if let Some(ref entry) = prepared
                && record.versions.iter().any(|existing| existing == entry)
            {
                return Ok(record);
            }
            let next_raw = record
                .versions
                .last()
                .map_or(record.active_version, |v| v.key_version)
                .checked_add(1)
                .ok_or_else(|| CryptoError::InvalidInput("key_version overflow".into()))?;
            let next_version = KeyVersion::new(next_raw)?;
            let entry = match prepared.clone() {
                Some(entry) if entry.key_version == next_raw => entry,
                _ => {
                    let entry = wrap_new_version(next_version, kek_ref, &*provider).await?;
                    prepared = Some(entry.clone());
                    entry
                }
            };
            record.versions.push(entry);
            record.active_version = next_raw;
            record.updated_at_ms = crate::wall_ms();
            record.validate()?;
            let changes = vec![(key.clone(), Some(record.encode_record()))];
            match commit_with_retry(&self.bulks, changes, rev).await {
                Ok(_) => return Ok(record),
                Err(CommitStepError::Conflict(head)) => {
                    at = head;
                    verified_head = Some(head);
                }
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }

    /// Re-wraps every key version for `home_region` under `new_kek_ref` without changing `key_version`.
    pub async fn rewrap_kek(
        &self,
        dataset_id: &str,
        region: &str,
        new_kek_ref: &KekRef,
        providers: &RegionKeyProviders,
    ) -> Result<AnalyticsDatasetKeys, CryptoError> {
        rewrap_dataset_kek(
            &self.client,
            &self.bulks,
            dataset_id,
            region,
            new_kek_ref,
            providers,
        )
        .await
    }
}

async fn rewrap_dataset_kek<B: Bulks>(
    client: &Client,
    bulks: &B,
    dataset_id: &str,
    region: &str,
    new_kek_ref: &KekRef,
    providers: &RegionKeyProviders,
) -> Result<AnalyticsDatasetKeys, CryptoError> {
    let path = dataset_key_path(dataset_id)?;
    records::validate_segment("region", region)?;
    let dest_provider = resolve_region_provider(providers, dataset_id, region, new_kek_ref)?;
    let key = path.clone().into_bytes();
    let mut verified_head = bulks
        .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
        .await
        .map_err(cdn_to_crypto)?;
    let mut at = verified_head.unwrap_or(0);

    for _ in 0..PLANS {
        let (existing, rev) = read_dataset_keys(client, dataset_id, at).await?;
        if verified_head.is_none() {
            let probe_changes = match &existing {
                Some(record) => vec![(key.clone(), Some(record.encode_record()))],
                None => vec![(key.clone(), None)],
            };
            match commit_with_retry(bulks, probe_changes, rev).await {
                Ok(new_rev) => {
                    at = new_rev;
                    verified_head = Some(new_rev);
                }
                Err(CommitStepError::Conflict(head)) => {
                    at = head;
                    verified_head = Some(head);
                }
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
            continue;
        }
        let Some(mut record) = existing else {
            return Err(CryptoError::NotFound(path));
        };
        if region != record.home_region {
            return Err(CryptoError::RegionDenied {
                worker: dataset_id.to_owned(),
                region: region.to_owned(),
            });
        }
        ensure_tenant_not_revoked(client, &record.tenant_id, &record.home_region, at.max(rev))
            .await?;
        for entry in &mut record.versions {
            let current_kek = KekRef::new(entry.kek_ref.as_str())?;
            let current_wrapped = WrappedDek::new(entry.wrapped_dek.clone())?;
            let rewrapped = if &current_kek == new_kek_ref {
                dest_provider.rewrap(&current_kek, &current_wrapped).await?
            } else {
                let source = resolve_region_provider(providers, dataset_id, region, &current_kek)?;
                let dek = source.unwrap(&current_kek, &current_wrapped).await?;
                dest_provider.wrap(new_kek_ref, &dek).await?
            };
            entry.wrapped_dek = rewrapped.into_bytes();
            entry.kek_ref = new_kek_ref.as_str().to_owned();
        }
        record.updated_at_ms = crate::wall_ms();
        record.validate()?;
        let changes = vec![(key.clone(), Some(record.encode_record()))];
        match commit_with_retry(bulks, changes, rev).await {
            Ok(_) => return Ok(record),
            Err(CommitStepError::Conflict(head)) => {
                at = head;
                verified_head = Some(head);
            }
            Err(CommitStepError::Crypto(err)) => return Err(err),
        }
    }
    Err(contended())
}

/// Re-wraps the keys of every dataset `tenant_id` has in `region`, for a tenant KEK rotation.
/// `min_revision` must cover every dataset provisioned before the rotation.
pub(super) async fn rewrap_tenant_dataset_keks<B: Bulks>(
    client: &Client,
    bulks: &B,
    tenant_id: &str,
    region: &str,
    new_kek_ref: &KekRef,
    providers: &RegionKeyProviders,
    min_revision: u64,
) -> Result<(), CryptoError> {
    let mut start_after = Vec::new();
    loop {
        let page = list_with_retry(
            client,
            INFRASTRUCTURE_NAMESPACE,
            b"analytics/keys/",
            &start_after,
            min_revision,
        )
        .await?;
        if let Some((last, _)) = page.entries.last() {
            start_after = last.clone();
        }
        for (_, value) in page.entries {
            let Ok(record) = AnalyticsDatasetKeys::decode_record(&value) else {
                continue;
            };
            if record.tenant_id == tenant_id && record.home_region == region {
                rewrap_dataset_kek(
                    client,
                    bulks,
                    &record.dataset_id,
                    region,
                    new_kek_ref,
                    providers,
                )
                .await?;
            }
        }
        if !page.more {
            return Ok(());
        }
    }
}

enum AnalyticsKeySource {
    Client(Arc<Client>),
    #[cfg(any(test, madsim, feature = "test-support"))]
    Memory {
        datasets: Arc<Mutex<BTreeMap<String, AnalyticsDatasetKeys>>>,
        tenants: Arc<Mutex<BTreeMap<(String, String), TenantKeyRecord>>>,
    },
}

/// Resolves analytics dataset DEKs strictly against `local_region` KMS providers.
///
/// Never makes cross-region KMS calls: if `record.home_region != self.local_region`, returns
/// [`CryptoError::RegionDenied`].
pub struct AnalyticsKeyResolver {
    source: AnalyticsKeySource,
    cache: Arc<DekCache>,
    providers: Arc<RegionKeyProviders>,
    local_region: String,
    metrics: Option<Arc<CryptoMetrics>>,
    min_revision: AtomicU64,
    observed_revoked: Mutex<BTreeSet<(String, String)>>,
}

impl AnalyticsKeyResolver {
    pub fn new(
        client: impl Into<Arc<Client>>,
        cache: Arc<DekCache>,
        providers: Arc<RegionKeyProviders>,
        local_region: impl Into<String>,
    ) -> Self {
        Self {
            source: AnalyticsKeySource::Client(client.into()),
            cache,
            providers,
            local_region: local_region.into(),
            metrics: None,
            min_revision: AtomicU64::new(0),
            observed_revoked: Mutex::new(BTreeSet::new()),
        }
    }

    #[cfg(any(test, madsim, feature = "test-support"))]
    pub fn in_memory(
        cache: Arc<DekCache>,
        providers: Arc<RegionKeyProviders>,
        local_region: impl Into<String>,
        datasets: Arc<Mutex<BTreeMap<String, AnalyticsDatasetKeys>>>,
        tenants: Arc<Mutex<BTreeMap<(String, String), TenantKeyRecord>>>,
    ) -> Self {
        Self {
            source: AnalyticsKeySource::Memory { datasets, tenants },
            cache,
            providers,
            local_region: local_region.into(),
            metrics: None,
            min_revision: AtomicU64::new(0),
            observed_revoked: Mutex::new(BTreeSet::new()),
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<CryptoMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn local_region(&self) -> &str {
        &self.local_region
    }

    /// Advances the monotonic revision floor observed by this resolver.
    pub fn advance_min_revision(&self, rev: u64) {
        self.min_revision.fetch_max(rev, Ordering::AcqRel);
    }

    async fn read_keys(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<Option<(AnalyticsDatasetKeys, u64)>, CryptoError> {
        let floor = min_revision.max(self.min_revision.load(Ordering::Acquire));
        match &self.source {
            AnalyticsKeySource::Client(client) => {
                let (record, rev) = read_dataset_keys(client, dataset_id, floor).await?;
                self.min_revision.fetch_max(rev, Ordering::AcqRel);
                Ok(record.map(|r| (r, rev)))
            }
            #[cfg(any(test, madsim, feature = "test-support"))]
            AnalyticsKeySource::Memory { datasets, .. } => {
                let path = dataset_key_path(dataset_id)?;
                let Some(record) = datasets.lock().unwrap().get(dataset_id).cloned() else {
                    return Ok(None);
                };
                record.validate()?;
                if record.dataset_id != dataset_id {
                    return Err(CryptoError::Corruption(format!(
                        "analytics key record mismatch at {path}"
                    )));
                }
                Ok(Some((record, floor)))
            }
        }
    }

    async fn check_tenant_active(
        &self,
        tenant_id: &str,
        region: &str,
        min_revision: u64,
    ) -> Result<(), CryptoError> {
        if self
            .observed_revoked
            .lock()
            .unwrap()
            .contains(&(tenant_id.to_owned(), region.to_owned()))
        {
            self.cache.evict_tenant_region(tenant_id, region);
            return Err(CryptoError::Revoked {
                tenant: tenant_id.to_owned(),
                region: region.to_owned(),
            });
        }
        let floor = min_revision.max(self.min_revision.load(Ordering::Acquire));
        let result = match &self.source {
            AnalyticsKeySource::Client(client) => {
                match ensure_tenant_not_revoked(client, tenant_id, region, floor).await {
                    Ok((rev, _)) => {
                        self.min_revision.fetch_max(rev, Ordering::AcqRel);
                        Ok(())
                    }
                    Err(err) => Err(err),
                }
            }
            #[cfg(any(test, madsim, feature = "test-support"))]
            AnalyticsKeySource::Memory { tenants, .. } => {
                if let Some(record) = tenants
                    .lock()
                    .unwrap()
                    .get(&(tenant_id.to_owned(), region.to_owned()))
                    .cloned()
                {
                    record.validate()?;
                    if record.key_state()? == KeyState::Revoked {
                        Err(CryptoError::Revoked {
                            tenant: tenant_id.to_owned(),
                            region: region.to_owned(),
                        })
                    } else {
                        Ok(())
                    }
                } else {
                    Ok(())
                }
            }
        };
        if let Err(CryptoError::Revoked { tenant, region }) = &result {
            self.observed_revoked
                .lock()
                .unwrap()
                .insert((tenant.clone(), region.clone()));
            self.cache.evict_tenant_region(tenant, region);
        }
        result
    }

    /// Resolves `(key_version, Dek)` for `dataset_id` using only `home_region`'s KMS.
    pub async fn resolve(
        &self,
        dataset_id: &str,
        version: Option<KeyVersion>,
        min_revision: u64,
    ) -> Result<(KeyVersion, Arc<Dek>), CryptoError> {
        let path = dataset_key_path(dataset_id)?;
        let (record, rev) = self
            .read_keys(dataset_id, min_revision)
            .await?
            .ok_or_else(|| CryptoError::NotFound(path.clone()))?;

        if record.home_region != self.local_region {
            return Err(CryptoError::RegionDenied {
                worker: dataset_id.to_owned(),
                region: self.local_region.clone(),
            });
        }

        let tenant_floor = min_revision
            .max(self.min_revision.load(Ordering::Acquire))
            .max(rev);
        // Evicts the tenant's keys itself, and only for an established revocation.
        self.check_tenant_active(&record.tenant_id, &self.local_region, tenant_floor)
            .await?;

        let target_version = match version {
            Some(v) => v,
            None => KeyVersion::new(record.active_version)?,
        };
        let entry = record
            .entry(target_version)
            .ok_or_else(|| CryptoError::NotFound(format!("{path} v{}", target_version.get())))?;

        let kek_ref = KekRef::new(entry.kek_ref.as_str())
            .map_err(|err| CryptoError::Corruption(err.to_string()))?;
        let wrapped = WrappedDek::new(entry.wrapped_dek.clone())
            .map_err(|err| CryptoError::Corruption(err.to_string()))?;
        let provider = self
            .providers
            .resolve(&self.local_region, &kek_ref)
            .map_err(|err| match err {
                CryptoError::RegionDenied { region, .. } => CryptoError::RegionDenied {
                    worker: dataset_id.to_owned(),
                    region,
                },
                CryptoError::NotFound(reason) => CryptoError::Unavailable(reason),
                other => other,
            })?;

        let cache_tenant = format!(
            "analytics:{}:{}:{}:{}",
            record.tenant_id.len(),
            record.tenant_id,
            dataset_id.len(),
            dataset_id
        );
        let dek = self
            .cache
            .get_or_load_scoped(
                DekScope::AnalyticsDataset,
                &cache_tenant,
                &self.local_region,
                target_version,
                provider.provider_name(),
                || async { provider.unwrap(&kek_ref, &wrapped).await },
            )
            .await?;
        let is_revoked = self
            .observed_revoked
            .lock()
            .unwrap()
            .contains(&(record.tenant_id.clone(), self.local_region.clone()));
        if is_revoked {
            self.cache
                .evict_tenant_region(&record.tenant_id, &self.local_region);
            return Err(CryptoError::Revoked {
                tenant: record.tenant_id,
                region: self.local_region.clone(),
            });
        }
        Ok((target_version, dek))
    }

    pub fn record_aead_failure(&self, err: &CryptoError) {
        if let Some(metrics) = &self.metrics {
            metrics.record_aead_failure(err.outcome_label());
        }
    }
}

/// Derives the per-`(dataset_id, source_id)` WAL AEAD subkey.
pub fn derive_wal_key(dek: &Dek, dataset_id: &str, source_id: &str) -> DerivedKey {
    let scope = format!("{dataset_id}\0{source_id}");
    aead::derive_subkey(dek, ANALYTICS_WAL_DOMAIN, &scope)
}

/// Derives the per-`(dataset_id, key_version)` uniform AES-256-GCM Parquet footer key.
pub fn derive_parquet_key(dek: &Dek, dataset_id: &str, key_version: KeyVersion) -> DerivedKey {
    let scope = format!("{dataset_id}\0v{}", key_version.get());
    aead::derive_subkey(dek, ANALYTICS_PARQUET_DOMAIN, &scope)
}

/// Derives the per-`dataset_id` catalog AEAD subkey for encrypted S3 CAS manifests.
pub fn derive_catalog_key(dek: &Dek, dataset_id: &str) -> DerivedKey {
    aead::derive_subkey(dek, ANALYTICS_CATALOG_DOMAIN, dataset_id)
}

/// Encrypts one S3 catalog object (root or child manifest) bound to its tenant, dataset, kind, object ID, and key version.
pub fn encrypt_catalog_object(
    dek: &Dek,
    tenant_id: &str,
    dataset_id: &str,
    object_kind: &str,
    object_id: &str,
    key_version: KeyVersion,
    plaintext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let subkey = derive_catalog_key(dek, dataset_id);
    let aad = Aad::analytics_catalog(tenant_id, dataset_id, object_kind, object_id, key_version);
    aead::encrypt(&subkey, key_version, &aad, plaintext)
}

/// Decrypts and authenticates one S3 catalog object using the `key_version` recorded in its header.
pub fn decrypt_catalog_object(
    dek: &Dek,
    tenant_id: &str,
    dataset_id: &str,
    object_kind: &str,
    object_id: &str,
    ciphertext: &[u8],
) -> Result<(KeyVersion, Zeroizing<Vec<u8>>), CryptoError> {
    let version = aead::peek_key_version(ciphertext)?;
    let subkey = derive_catalog_key(dek, dataset_id);
    let aad = Aad::analytics_catalog(tenant_id, dataset_id, object_kind, object_id, version);
    aead::decrypt(&subkey, Some(version), &aad, ciphertext)
}

/// Encrypts one analytics WAL batch payload bound to its exact tenant, dataset, source, epoch, seq, and key version.
#[allow(clippy::too_many_arguments)]
pub fn encrypt_wal_batch(
    dek: &Dek,
    tenant_id: &str,
    dataset_id: &str,
    source_id: &str,
    epoch: u64,
    seq: u64,
    key_version: KeyVersion,
    plaintext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let subkey = derive_wal_key(dek, dataset_id, source_id);
    let aad = Aad::analytics_wal(tenant_id, dataset_id, source_id, epoch, seq, key_version);
    aead::encrypt(&subkey, key_version, &aad, plaintext)
}

/// Decrypts and authenticates one analytics WAL batch payload.
#[allow(clippy::too_many_arguments)]
pub fn decrypt_wal_batch(
    dek: &Dek,
    tenant_id: &str,
    dataset_id: &str,
    source_id: &str,
    epoch: u64,
    seq: u64,
    expected_version: KeyVersion,
    ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
    let subkey = derive_wal_key(dek, dataset_id, source_id);
    let aad = Aad::analytics_wal(
        tenant_id,
        dataset_id,
        source_id,
        epoch,
        seq,
        expected_version,
    );
    let (_, plaintext) = aead::decrypt(&subkey, Some(expected_version), &aad, ciphertext)?;
    Ok(plaintext)
}

fn resolve_region_provider(
    providers: &RegionKeyProviders,
    dataset_id: &str,
    region: &str,
    kek_ref: &KekRef,
) -> Result<Arc<dyn super::KeyProvider>, CryptoError> {
    providers.resolve(region, kek_ref).map_err(|err| match err {
        CryptoError::RegionDenied { region, .. } => CryptoError::RegionDenied {
            worker: dataset_id.to_owned(),
            region,
        },
        other => other,
    })
}

async fn wrap_new_version(
    version: KeyVersion,
    kek_ref: &KekRef,
    provider: &dyn super::KeyProvider,
) -> Result<AnalyticsKeyVersion, CryptoError> {
    let dek = Dek::generate();
    let wrapped = provider.wrap(kek_ref, &dek).await?;
    Ok(AnalyticsKeyVersion {
        key_version: version.get(),
        wrapped_dek: wrapped.into_bytes(),
        kek_ref: kek_ref.as_str().to_owned(),
        created_at_ms: crate::wall_ms(),
    })
}

async fn read_dataset_keys(
    client: &Client,
    dataset_id: &str,
    min_revision: u64,
) -> Result<(Option<AnalyticsDatasetKeys>, u64), CryptoError> {
    let path = dataset_key_path(dataset_id)?;
    let (raw, rev) = read_with_retry(client, dataset_id, min_revision).await?;
    let Some(bytes) = raw else {
        return Ok((None, rev));
    };
    let record = AnalyticsDatasetKeys::decode_record(&bytes)?;
    if record.dataset_id != dataset_id {
        return Err(CryptoError::Corruption(format!(
            "analytics key record mismatch at {path}: got {}",
            record.dataset_id
        )));
    }
    Ok((Some(record), rev))
}

async fn read_with_retry(
    client: &Client,
    dataset_id: &str,
    min_revision: u64,
) -> Result<(Option<Vec<u8>>, u64), CryptoError> {
    let path = dataset_key_path(dataset_id)?;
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
            Ok(found) => return Ok((found.value, found.revision)),
            Err(CryptoError::Unavailable(_)) if attempt < READ_ATTEMPTS => {}
            Err(err) => return Err(err),
        }
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        attempt += 1;
    }
}

/// Returns the proving revision and whether a tenant key record exists.
async fn ensure_tenant_not_revoked(
    client: &Client,
    tenant_id: &str,
    region: &str,
    min_revision: u64,
) -> Result<(u64, bool), CryptoError> {
    let path = records::tenant_key_path(tenant_id, region)?;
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
                let exists = found.value.is_some();
                if let Some(bytes) = found.value {
                    let record = TenantKeyRecord::decode_record(&bytes)?;
                    if record.key_state()? == KeyState::Revoked {
                        return Err(CryptoError::Revoked {
                            tenant: tenant_id.to_owned(),
                            region: region.to_owned(),
                        });
                    }
                }
                return Ok((found.revision, exists));
            }
            Err(CryptoError::Unavailable(_)) if attempt < READ_ATTEMPTS => {}
            Err(err) => return Err(err),
        }
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        attempt += 1;
    }
}

async fn require_tenant_key(
    client: &Client,
    tenant_id: &str,
    region: &str,
    min_revision: u64,
) -> Result<(), CryptoError> {
    match ensure_tenant_not_revoked(client, tenant_id, region, min_revision).await? {
        (_, true) => Ok(()),
        (_, false) => Err(CryptoError::NotFound(records::tenant_key_path(
            tenant_id, region,
        )?)),
    }
}

enum CommitStepError {
    Conflict(u64),
    Crypto(CryptoError),
}

async fn commit_with_retry<B: Bulks>(
    bulks: &B,
    changes: Changes,
    expected: u64,
) -> Result<u64, CommitStepError> {
    let mut attempt = 1;
    loop {
        match bulks
            .commit(
                QUICKSILVER,
                INFRASTRUCTURE_NAMESPACE,
                changes.clone(),
                Some(expected),
            )
            .await
        {
            Ok(rev) => return Ok(rev),
            Err(cdn::Error::Unavailable(reason)) if attempt < READ_ATTEMPTS => {
                tracing::warn!(attempt, %reason, "analytics key commit failed; retrying");
                tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
                attempt += 1;
            }
            Err(cdn::Error::Conflict(head)) => return Err(CommitStepError::Conflict(head)),
            Err(cdn::Error::Invalid(reason)) => {
                return Err(CommitStepError::Crypto(CryptoError::InvalidInput(reason)));
            }
            Err(cdn::Error::Unavailable(reason)) => {
                return Err(CommitStepError::Crypto(CryptoError::Unavailable(reason)));
            }
        }
    }
}

fn contended() -> CryptoError {
    CryptoError::Unavailable(format!(
        "analytics keys changed under {PLANS} plans in a row"
    ))
}

fn cdn_to_crypto(err: cdn::Error) -> CryptoError {
    match err {
        cdn::Error::Conflict(head) => {
            CryptoError::Unavailable(format!("analytics key write conflict at revision {head}"))
        }
        cdn::Error::Invalid(reason) => CryptoError::InvalidInput(reason),
        cdn::Error::Unavailable(reason) => CryptoError::Unavailable(reason),
    }
}

fn status_to_crypto(status: Status) -> CryptoError {
    match status.code() {
        Code::InvalidArgument => CryptoError::InvalidInput(status.message().to_owned()),
        Code::DataLoss => CryptoError::Corruption(status.message().to_owned()),
        _ => CryptoError::Unavailable(status.to_string()),
    }
}
