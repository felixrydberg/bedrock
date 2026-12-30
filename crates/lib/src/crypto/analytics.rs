//! Multi-region envelope encryption for Analytics WAL batches and Parquet objects (#231 / E-05, #232 / A-01).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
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
use super::metrics::CryptoMetrics;
use super::providers::RegionKeyProviders;
use super::records::{self, INFRASTRUCTURE_NAMESPACE, TenantKeyRecord};
use super::{CryptoError, Dek, DerivedKey, KekRef, KeyState, KeyVersion, WrappedDek};

pub const FORMAT_VERSION: u32 = 1;
const ANALYTICS_WAL_DOMAIN: &str = "analytics-wal";
const ANALYTICS_PARQUET_DOMAIN: &str = "analytics-parquet";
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
    #[prost(btree_map = "string, bytes", tag = "2")]
    pub wrapped_deks: BTreeMap<String, Vec<u8>>,
    #[prost(btree_map = "string, string", tag = "3")]
    pub kek_refs: BTreeMap<String, String>,
    #[prost(uint64, tag = "4")]
    pub created_at_ms: u64,
}

/// Per-dataset multi-region envelope key record stored at `analytics/keys/{dataset_id}`.
///
/// Unpinned datasets wrap each DEK version for every region allowed to ingest or query.
/// Jurisdiction-pinned datasets wrap only `home_region`, enforcing regional residency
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
    #[prost(bool, tag = "5")]
    pub jurisdiction_pinned: bool,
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
            if entry.wrapped_deks.is_empty() {
                return Err(CryptoError::InvalidInput(
                    "wrapped_deks must not be empty".into(),
                ));
            }
            if entry.wrapped_deks.len() != entry.kek_refs.len() {
                return Err(CryptoError::InvalidInput(
                    "wrapped_deks and kek_refs regions must match".into(),
                ));
            }
            for (region, wrapped) in &entry.wrapped_deks {
                records::validate_segment("region", region)?;
                if wrapped.is_empty() {
                    return Err(CryptoError::InvalidInput(format!(
                        "wrapped_dek for region {region} must not be empty"
                    )));
                }
                let kek_ref = entry.kek_refs.get(region).ok_or_else(|| {
                    CryptoError::InvalidInput(format!("missing kek_ref for region {region}"))
                })?;
                KekRef::new(kek_ref.as_str())?;
            }
            if self.jurisdiction_pinned {
                if entry.wrapped_deks.len() != 1
                    || !entry.wrapped_deks.contains_key(&self.home_region)
                {
                    return Err(CryptoError::InvalidInput(format!(
                        "jurisdiction_pinned dataset keys must wrap only home_region {}",
                        self.home_region
                    )));
                }
            } else if !entry.wrapped_deks.contains_key(&self.home_region) {
                return Err(CryptoError::InvalidInput(format!(
                    "unpinned dataset keys must include home_region {}",
                    self.home_region
                )));
            }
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

/// Request to provision v1 multi-region keys for an analytics dataset.
pub struct DatasetKeyProvisionRequest<'a> {
    pub tenant_id: &'a str,
    pub dataset_id: &'a str,
    pub home_region: &'a str,
    pub jurisdiction_pinned: bool,
    pub region_keks: &'a BTreeMap<String, KekRef>,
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

    /// Provisions v1 wrapped DEKs for `req.dataset_id`. Idempotent if already provisioned.
    pub async fn provision(
        &self,
        providers: &RegionKeyProviders,
        req: DatasetKeyProvisionRequest<'_>,
    ) -> Result<AnalyticsDatasetKeys, CryptoError> {
        let path = dataset_key_path(req.dataset_id)?;
        records::validate_segment("tenant_id", req.tenant_id)?;
        records::validate_segment("home_region", req.home_region)?;
        validate_region_keks(req.home_region, req.jurisdiction_pinned, req.region_keks)?;

        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        let mut regions = BTreeSet::new();
        regions.insert(req.home_region);
        for region in req.region_keks.keys() {
            regions.insert(region.as_str());
        }

        let resolved = resolve_region_providers(providers, req.dataset_id, req.region_keks)?;
        let key = path.into_bytes();
        let mut prepared: Option<AnalyticsKeyVersion> = None;

        for _ in 0..PLANS {
            let (existing, rev) = read_dataset_keys(&self.client, req.dataset_id, at).await?;
            for region in &regions {
                ensure_tenant_not_revoked(&self.client, req.tenant_id, region, rev).await?;
            }
            if let Some(record) = existing {
                if record.tenant_id != req.tenant_id
                    || record.home_region != req.home_region
                    || record.jurisdiction_pinned != req.jurisdiction_pinned
                {
                    return Err(CryptoError::InvalidInput(format!(
                        "analytics dataset {} already provisioned with different identity or pinning",
                        req.dataset_id
                    )));
                }
                if verified_head.is_some() {
                    return Ok(record);
                }
                let changes = vec![(key.clone(), Some(record.encode_record()))];
                match commit_with_retry(&self.bulks, changes, rev).await {
                    Ok(_) => return Ok(record),
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                        continue;
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
            }

            let entry = match prepared.clone() {
                Some(entry) => entry,
                None => {
                    let entry =
                        wrap_new_version(KeyVersion::first(), req.region_keks, &resolved).await?;
                    prepared = Some(entry.clone());
                    entry
                }
            };
            let record = AnalyticsDatasetKeys {
                format_version: FORMAT_VERSION,
                tenant_id: req.tenant_id.to_owned(),
                dataset_id: req.dataset_id.to_owned(),
                home_region: req.home_region.to_owned(),
                jurisdiction_pinned: req.jurisdiction_pinned,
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

    /// Generates a new DEK version wrapped for `region_keks` and advances `active_version`.
    pub async fn rotate_dek(
        &self,
        dataset_id: &str,
        region_keks: &BTreeMap<String, KekRef>,
        providers: &RegionKeyProviders,
    ) -> Result<AnalyticsDatasetKeys, CryptoError> {
        let path = dataset_key_path(dataset_id)?;
        let resolved = resolve_region_providers(providers, dataset_id, region_keks)?;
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
            let Some(mut record) = existing else {
                if verified_head.is_some() {
                    return Err(CryptoError::NotFound(path));
                }
                match commit_with_retry(&self.bulks, vec![(key.clone(), None)], rev).await {
                    Ok(_) => return Err(CryptoError::NotFound(path)),
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                        continue;
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
            };
            validate_region_keks(&record.home_region, record.jurisdiction_pinned, region_keks)?;
            for region in region_keks.keys() {
                ensure_tenant_not_revoked(&self.client, &record.tenant_id, region, rev).await?;
            }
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
                    let entry = wrap_new_version(next_version, region_keks, &resolved).await?;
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

    /// Re-wraps every key version for `region` under `new_kek_ref` without changing `key_version`.
    pub async fn rewrap_kek(
        &self,
        dataset_id: &str,
        region: &str,
        new_kek_ref: &KekRef,
        providers: &RegionKeyProviders,
    ) -> Result<AnalyticsDatasetKeys, CryptoError> {
        let path = dataset_key_path(dataset_id)?;
        records::validate_segment("region", region)?;
        let dest_provider = providers.resolve(region, new_kek_ref)?;
        let key = path.clone().into_bytes();
        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        for _ in 0..PLANS {
            let (existing, rev) = read_dataset_keys(&self.client, dataset_id, at).await?;
            let Some(mut record) = existing else {
                if verified_head.is_some() {
                    return Err(CryptoError::NotFound(path));
                }
                match commit_with_retry(&self.bulks, vec![(key.clone(), None)], rev).await {
                    Ok(_) => return Err(CryptoError::NotFound(path)),
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                        continue;
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
            };
            ensure_tenant_not_revoked(&self.client, &record.tenant_id, region, rev).await?;
            if region != record.home_region {
                ensure_tenant_not_revoked(
                    &self.client,
                    &record.tenant_id,
                    &record.home_region,
                    rev,
                )
                .await?;
            }
            if record.jurisdiction_pinned && region != record.home_region {
                return Err(CryptoError::RegionDenied {
                    worker: dataset_id.to_owned(),
                    region: region.to_owned(),
                });
            }
            let mut matched = 0usize;
            for entry in &mut record.versions {
                let (raw_kek, raw_wrapped) =
                    match (entry.kek_refs.get(region), entry.wrapped_deks.get(region)) {
                        (None, None) => continue,
                        (Some(raw_kek), Some(raw_wrapped)) => (raw_kek, raw_wrapped),
                        (Some(_), None) => {
                            return Err(CryptoError::Corruption(format!(
                                "missing wrapped_dek for region {region} in version {}",
                                entry.key_version
                            )));
                        }
                        (None, Some(_)) => {
                            return Err(CryptoError::Corruption(format!(
                                "missing kek_ref for region {region} in version {}",
                                entry.key_version
                            )));
                        }
                    };
                matched += 1;
                let current_kek = KekRef::new(raw_kek.as_str())?;
                let current_wrapped = WrappedDek::new(raw_wrapped.clone())?;
                let rewrapped = if &current_kek == new_kek_ref {
                    dest_provider.rewrap(&current_kek, &current_wrapped).await?
                } else {
                    let source = providers.resolve(region, &current_kek)?;
                    let dek = source.unwrap(&current_kek, &current_wrapped).await?;
                    dest_provider.wrap(new_kek_ref, &dek).await?
                };
                entry
                    .wrapped_deks
                    .insert(region.to_owned(), rewrapped.into_bytes());
                entry
                    .kek_refs
                    .insert(region.to_owned(), new_kek_ref.as_str().to_owned());
            }
            if matched == 0 {
                if verified_head.is_none() {
                    let changes = vec![(key.clone(), Some(record.encode_record()))];
                    match commit_with_retry(&self.bulks, changes, rev).await {
                        Ok(_) => {}
                        Err(CommitStepError::Conflict(head)) => {
                            at = head;
                            verified_head = Some(head);
                            continue;
                        }
                        Err(CommitStepError::Crypto(err)) => return Err(err),
                    }
                }
                return Err(CryptoError::RegionDenied {
                    worker: dataset_id.to_owned(),
                    region: region.to_owned(),
                });
            }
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
/// Never makes cross-region KMS calls: if `local_region` is absent from `wrapped_deks`, returns
/// [`CryptoError::RegionDenied`].
pub struct AnalyticsKeyResolver {
    source: AnalyticsKeySource,
    cache: Arc<DekCache>,
    providers: Arc<RegionKeyProviders>,
    local_region: String,
    metrics: Option<Arc<CryptoMetrics>>,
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

    async fn read_keys(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<Option<(AnalyticsDatasetKeys, u64)>, CryptoError> {
        match &self.source {
            AnalyticsKeySource::Client(client) => {
                let (record, rev) = read_dataset_keys(client, dataset_id, min_revision).await?;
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
                Ok(Some((record, min_revision)))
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
        let result = match &self.source {
            AnalyticsKeySource::Client(client) => {
                ensure_tenant_not_revoked(client, tenant_id, region, min_revision).await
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

    /// Resolves `(key_version, Dek)` for `dataset_id` using only `local_region`'s KMS.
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
        let check_rev = rev.max(min_revision);

        if let Err(err) = self
            .check_tenant_active(&record.tenant_id, &self.local_region, check_rev)
            .await
        {
            self.cache
                .evict_tenant_region(&record.tenant_id, &self.local_region);
            return Err(err);
        }
        if record.home_region != self.local_region
            && let Err(err) = self
                .check_tenant_active(&record.tenant_id, &record.home_region, check_rev)
                .await
        {
            self.cache
                .evict_tenant_region(&record.tenant_id, &self.local_region);
            return Err(err);
        }

        let target_version = match version {
            Some(v) => v,
            None => KeyVersion::new(record.active_version)?,
        };
        let entry = record
            .entry(target_version)
            .ok_or_else(|| CryptoError::NotFound(format!("{path} v{}", target_version.get())))?;

        let raw_wrapped = entry.wrapped_deks.get(&self.local_region).ok_or_else(|| {
            CryptoError::RegionDenied {
                worker: dataset_id.to_owned(),
                region: self.local_region.clone(),
            }
        })?;
        let raw_kek = entry
            .kek_refs
            .get(&self.local_region)
            .ok_or_else(|| CryptoError::Corruption("missing kek_ref for local region".into()))?;
        let kek_ref = KekRef::new(raw_kek.as_str())
            .map_err(|err| CryptoError::Corruption(err.to_string()))?;
        let wrapped = WrappedDek::new(raw_wrapped.clone())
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
        let revoked_region = {
            let revoked = self.observed_revoked.lock().unwrap();
            if revoked.contains(&(record.tenant_id.clone(), self.local_region.clone())) {
                Some(self.local_region.clone())
            } else if record.home_region != self.local_region
                && revoked.contains(&(record.tenant_id.clone(), record.home_region.clone()))
            {
                Some(record.home_region.clone())
            } else {
                None
            }
        };
        if let Some(region) = revoked_region {
            self.cache
                .evict_tenant_region(&record.tenant_id, &self.local_region);
            if region != self.local_region {
                self.cache.evict_tenant_region(&record.tenant_id, &region);
            }
            return Err(CryptoError::Revoked {
                tenant: record.tenant_id,
                region,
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

fn validate_region_keks(
    home_region: &str,
    jurisdiction_pinned: bool,
    region_keks: &BTreeMap<String, KekRef>,
) -> Result<(), CryptoError> {
    if region_keks.is_empty() {
        return Err(CryptoError::InvalidInput(
            "region_keks must not be empty".into(),
        ));
    }
    for region in region_keks.keys() {
        records::validate_segment("region", region)?;
    }
    if jurisdiction_pinned {
        if region_keks.len() != 1 || !region_keks.contains_key(home_region) {
            return Err(CryptoError::InvalidInput(format!(
                "jurisdiction_pinned dataset keys must wrap only home_region {home_region}"
            )));
        }
    } else if !region_keks.contains_key(home_region) {
        return Err(CryptoError::InvalidInput(format!(
            "unpinned dataset keys must include home_region {home_region}"
        )));
    }
    Ok(())
}

fn resolve_region_providers(
    providers: &RegionKeyProviders,
    dataset_id: &str,
    region_keks: &BTreeMap<String, KekRef>,
) -> Result<BTreeMap<String, Arc<dyn super::KeyProvider>>, CryptoError> {
    let mut out = BTreeMap::new();
    for (region, kek_ref) in region_keks {
        let provider = providers
            .resolve(region, kek_ref)
            .map_err(|err| match err {
                CryptoError::RegionDenied { region, .. } => CryptoError::RegionDenied {
                    worker: dataset_id.to_owned(),
                    region,
                },
                other => other,
            })?;
        out.insert(region.clone(), provider);
    }
    Ok(out)
}

async fn wrap_new_version(
    version: KeyVersion,
    region_keks: &BTreeMap<String, KekRef>,
    resolved: &BTreeMap<String, Arc<dyn super::KeyProvider>>,
) -> Result<AnalyticsKeyVersion, CryptoError> {
    let dek = Dek::generate();
    let mut wrapped_deks = BTreeMap::new();
    let mut kek_refs = BTreeMap::new();
    for (region, kek_ref) in region_keks {
        let provider = resolved
            .get(region)
            .ok_or_else(|| CryptoError::Unavailable(format!("no provider for {region}")))?;
        let wrapped = provider.wrap(kek_ref, &dek).await?;
        wrapped_deks.insert(region.clone(), wrapped.into_bytes());
        kek_refs.insert(region.clone(), kek_ref.as_str().to_owned());
    }
    Ok(AnalyticsKeyVersion {
        key_version: version.get(),
        wrapped_deks,
        kek_refs,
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

async fn ensure_tenant_not_revoked(
    client: &Client,
    tenant_id: &str,
    region: &str,
    min_revision: u64,
) -> Result<(), CryptoError> {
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
