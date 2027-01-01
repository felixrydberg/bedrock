//! Optimistic-concurrency manager and cached resolver for regional tenant keys (#231 / E-02).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message;
use tonic::{Code, Status};

use crate::cdn::{self, Bulks, Changes};
use crate::client::{Client, Found};
use crate::datasets::capabilities::QUICKSILVER;
use crate::deploy::{self, WorkerSecretsBundle};

use super::analytics::rewrap_tenant_dataset_keks;
use super::cache::DekCache;
use super::metrics::CryptoMetrics;
use super::providers::RegionKeyProviders;
use super::records::{
    INFRASTRUCTURE_NAMESPACE, KeyVersionEntry, RecordState, TenantKeyRecord, tenant_key_path,
};
use super::{CryptoError, Dek, KekRef, KeyProvider, KeyState, KeyVersion, WrappedDek};

/// Optimistic-concurrency transactions retried after a conflict before failing as unavailable.
const PLANS: u32 = 16;
/// Transient read/commit retries per step.
const READ_ATTEMPTS: u32 = 4;
/// Non-existent probe key used to obtain an authoritative `deployments` head when `Bulks::head`
/// is unavailable.
const DEPLOY_HEAD_PROBE_KEY: &[u8] = b"_probe/rotate_kek";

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
        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            if let Some(record) = existing {
                match record.key_state()? {
                    KeyState::Revoked => {
                        return Err(CryptoError::Revoked {
                            tenant: tenant_id.to_owned(),
                            region: region.to_owned(),
                        });
                    }
                    KeyState::Active if verified_head.is_some() => return Ok(record),
                    KeyState::Active => {
                        // The backend could not report an authoritative head; verify `rev`
                        // with an If-Match commit before trusting an Active read.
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
                }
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
                Err(CommitStepError::Conflict(head)) => {
                    at = head;
                    verified_head = Some(head);
                }
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }

    /// Re-wraps every key version under `new_kek_ref` without changing `key_version` or rewriting data.
    /// Worker secret bundles and analytics dataset keys of the tenant in `region` follow.
    ///
    /// Resolves destination and source [`KeyProvider`]s through `providers` for `region`. Calls
    /// [`KeyProvider::rewrap`] when `new_kek_ref` matches an entry's current `kek_ref`, or unwraps
    /// via the entry's resolved source provider and wraps via the destination provider when
    /// migrating to a different `kek_ref`. Refuses revoked records and returns
    /// [`CryptoError::NotFound`] when missing.
    pub async fn rotate_kek(
        &self,
        tenant_id: &str,
        region: &str,
        new_kek_ref: &KekRef,
        providers: &RegionKeyProviders,
    ) -> Result<TenantKeyRecord, CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        let dest_provider = providers.resolve(region, new_kek_ref)?;
        let key = path.clone().into_bytes();
        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            let Some(mut record) = existing else {
                if verified_head.is_some() {
                    return Err(CryptoError::NotFound(path));
                }
                let changes = vec![(key.clone(), None)];
                match commit_with_retry(&self.bulks, changes, rev).await {
                    Ok(_) => return Err(CryptoError::NotFound(path)),
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                        continue;
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
            };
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
                    dest_provider.rewrap(&current_kek, &current_wrapped).await?
                } else {
                    let source_provider = providers.resolve(region, &current_kek)?;
                    let dek = source_provider
                        .unwrap(&current_kek, &current_wrapped)
                        .await?;
                    dest_provider.wrap(new_kek_ref, &dek).await?
                };
                entry.kek_ref = new_kek_ref.as_str().to_owned();
                entry.wrapped_dek = rewrapped.into_bytes();
            }
            record.updated_at_ms = crate::wall_ms();
            record.validate()?;

            let changes = vec![(key.clone(), Some(record.encode_record()))];
            match commit_with_retry(&self.bulks, changes, rev).await {
                Ok(rev) => {
                    self.rewrap_worker_secrets(
                        tenant_id,
                        region,
                        new_kek_ref,
                        dest_provider.as_ref(),
                        providers,
                    )
                    .await?;
                    rewrap_tenant_dataset_keks(
                        &self.client,
                        &self.bulks,
                        tenant_id,
                        region,
                        new_kek_ref,
                        providers,
                        rev,
                    )
                    .await?;
                    return Ok(record);
                }
                Err(CommitStepError::Conflict(head)) => {
                    at = head;
                    verified_head = Some(head);
                }
                Err(CommitStepError::Crypto(err)) => return Err(err),
            }
        }
        Err(contended())
    }

    /// Re-wraps every Worker secrets bundle for `(tenant_id, region)` under `new_kek_ref`.
    async fn rewrap_worker_secrets(
        &self,
        tenant_id: &str,
        region: &str,
        new_kek_ref: &KekRef,
        dest_provider: &dyn KeyProvider,
        providers: &RegionKeyProviders,
    ) -> Result<usize, CryptoError> {
        let deploy_head = authoritative_deploy_head(&self.bulks).await?;
        let mut keys = Vec::new();
        let mut start_after = Vec::new();
        loop {
            let page = list_with_retry(
                &self.client,
                deploy::NAMESPACE,
                b"worker/",
                &start_after,
                deploy_head,
            )
            .await?;
            if let Some((last, _)) = page.entries.last() {
                start_after = last.clone();
            }
            for (key, value) in page.entries {
                if !is_worker_secret_key(&key) {
                    continue;
                }
                let Ok(bundle) = WorkerSecretsBundle::decode(value.as_slice()) else {
                    continue;
                };
                if bundle.tenant_id == tenant_id && bundle.wrapped_deks.contains_key(region) {
                    keys.push(key);
                }
            }
            if !page.more {
                break;
            }
        }

        let mut rewrapped_count = 0usize;
        for key in keys {
            let verified_head = self
                .bulks
                .head(QUICKSILVER, deploy::NAMESPACE)
                .await
                .map_err(cdn_to_crypto)?;
            let mut at = verified_head.unwrap_or(deploy_head).max(deploy_head);
            let mut done = false;
            for _ in 0..PLANS {
                let (existing, rev) = read_deploy_key_with_retry(&self.client, &key, at).await?;
                let Some(raw) = existing else {
                    done = true;
                    break;
                };
                let mut bundle = WorkerSecretsBundle::decode(raw.as_slice()).map_err(|err| {
                    CryptoError::Corruption(format!("invalid secret bundle: {err}"))
                })?;
                bundle
                    .validate()
                    .map_err(|status| CryptoError::Corruption(status.message().to_owned()))?;
                if bundle.tenant_id != tenant_id || !bundle.wrapped_deks.contains_key(region) {
                    done = true;
                    break;
                }
                let raw_kek = bundle.kek_refs.get(region).ok_or_else(|| {
                    CryptoError::Corruption("missing kek_ref for secret bundle region".into())
                })?;
                let current_kek = KekRef::new(raw_kek.as_str())?;
                let raw_wrapped = bundle.wrapped_deks.get(region).ok_or_else(|| {
                    CryptoError::Corruption("missing wrapped_dek for secret bundle region".into())
                })?;
                let current_wrapped = WrappedDek::new(raw_wrapped.clone())?;
                let rewrapped = if &current_kek == new_kek_ref {
                    dest_provider.rewrap(&current_kek, &current_wrapped).await?
                } else {
                    let source_provider = providers.resolve(region, &current_kek)?;
                    let dek = source_provider
                        .unwrap(&current_kek, &current_wrapped)
                        .await?;
                    dest_provider.wrap(new_kek_ref, &dek).await?
                };
                bundle
                    .wrapped_deks
                    .insert(region.to_owned(), rewrapped.into_bytes());
                bundle
                    .kek_refs
                    .insert(region.to_owned(), new_kek_ref.as_str().to_owned());
                bundle
                    .validate()
                    .map_err(|status| CryptoError::Corruption(status.message().to_owned()))?;

                let changes = vec![(key.clone(), Some(bundle.encode_to_vec()))];
                match commit_deploy_with_retry(&self.bulks, changes, rev).await {
                    Ok(_) => {
                        rewrapped_count += 1;
                        done = true;
                        break;
                    }
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
            }
            if !done {
                return Err(contended());
            }
        }
        Ok(rewrapped_count)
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
        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            let Some(mut record) = existing else {
                if verified_head.is_some() {
                    return Err(CryptoError::NotFound(path));
                }
                let changes = vec![(key.clone(), None)];
                match commit_with_retry(&self.bulks, changes, rev).await {
                    Ok(_) => return Err(CryptoError::NotFound(path)),
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                        continue;
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
            };
            if let Some((ref wrapped, created_at_ms)) = prepared_wrapped
                && record.versions.iter().any(|entry| {
                    entry.kek_ref == kek_ref.as_str()
                        && entry.wrapped_dek == wrapped.as_bytes()
                        && entry.created_at_ms == created_at_ms
                })
            {
                return Ok(record);
            }
            if record.key_state()? == KeyState::Revoked {
                return Err(CryptoError::Revoked {
                    tenant: tenant_id.to_owned(),
                    region: region.to_owned(),
                });
            }

            let next_version = record
                .versions
                .last()
                .map_or(record.active_version, |entry| entry.key_version)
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
                Err(CommitStepError::Conflict(head)) => {
                    at = head;
                    verified_head = Some(head);
                }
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
        let mut verified_head = self
            .bulks
            .head(QUICKSILVER, INFRASTRUCTURE_NAMESPACE)
            .await
            .map_err(cdn_to_crypto)?;
        let mut at = verified_head.unwrap_or(0);

        for _ in 0..PLANS {
            let (existing, rev) = read_with_retry(&self.client, tenant_id, region, at).await?;
            let Some(mut record) = existing else {
                if verified_head.is_some() {
                    return Err(CryptoError::NotFound(path));
                }
                let changes = vec![(key.clone(), None)];
                match commit_with_retry(&self.bulks, changes, rev).await {
                    Ok(_) => return Err(CryptoError::NotFound(path)),
                    Err(CommitStepError::Conflict(head)) => {
                        at = head;
                        verified_head = Some(head);
                        continue;
                    }
                    Err(CommitStepError::Crypto(err)) => return Err(err),
                }
            };
            if record.key_state()? == KeyState::Revoked {
                return Ok(record);
            }

            record.state = RecordState::Revoked as i32;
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

enum KeyRecordSource {
    Client(Arc<Client>),
    #[cfg(any(test, madsim, feature = "test-support"))]
    Memory(Arc<Mutex<BTreeMap<(String, String), TenantKeyRecord>>>),
}

/// Resolves and caches unwrapped tenant [`Dek`]s from `quicksilver/infrastructure`.
pub struct TenantKeyResolver {
    source: KeyRecordSource,
    cache: Arc<DekCache>,
    providers: Arc<RegionKeyProviders>,
    metrics: Option<Arc<CryptoMetrics>>,
    min_revision: AtomicU64,
    revoked: Mutex<BTreeSet<(String, String)>>,
}

impl TenantKeyResolver {
    /// Creates a resolver backed by `client`, `cache`, and regional `providers`.
    pub fn new(
        client: impl Into<Arc<Client>>,
        cache: Arc<DekCache>,
        providers: Arc<RegionKeyProviders>,
    ) -> Self {
        Self {
            source: KeyRecordSource::Client(client.into()),
            cache,
            providers,
            metrics: None,
            min_revision: AtomicU64::new(0),
            revoked: Mutex::new(BTreeSet::new()),
        }
    }

    /// Creates an in-memory resolver for unit and volume-only tests without Quicksilver.
    #[cfg(any(test, madsim, feature = "test-support"))]
    pub fn in_memory(
        cache: Arc<DekCache>,
        providers: Arc<RegionKeyProviders>,
        records: Arc<Mutex<BTreeMap<(String, String), TenantKeyRecord>>>,
    ) -> Self {
        Self {
            source: KeyRecordSource::Memory(records),
            cache,
            providers,
            metrics: None,
            min_revision: AtomicU64::new(0),
            revoked: Mutex::new(BTreeSet::new()),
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

    fn is_locally_revoked(&self, tenant_id: &str, region: &str) -> bool {
        self.revoked
            .lock()
            .unwrap()
            .contains(&(tenant_id.to_owned(), region.to_owned()))
    }

    fn mark_revoked(&self, tenant_id: &str, region: &str) {
        self.revoked
            .lock()
            .unwrap()
            .insert((tenant_id.to_owned(), region.to_owned()));
        self.cache.evict_tenant_region(tenant_id, region);
    }

    async fn read_source(
        &self,
        tenant_id: &str,
        region: &str,
        min_rev: u64,
    ) -> Result<Option<(TenantKeyRecord, u64)>, CryptoError> {
        match &self.source {
            KeyRecordSource::Client(client) => {
                read_record(client, tenant_id, region, min_rev).await
            }
            #[cfg(any(test, madsim, feature = "test-support"))]
            KeyRecordSource::Memory(records) => {
                let path = tenant_key_path(tenant_id, region)?;
                let guard = records.lock().unwrap();
                let Some(record) = guard
                    .get(&(tenant_id.to_owned(), region.to_owned()))
                    .cloned()
                else {
                    return Ok(None);
                };
                record.validate()?;
                if record.tenant_id != tenant_id || record.region != region {
                    return Err(CryptoError::Corruption(format!(
                        "tenant key record mismatch at {path}: got ({}, {})",
                        record.tenant_id, record.region
                    )));
                }
                Ok(Some((record, min_rev)))
            }
        }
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
        if self.is_locally_revoked(tenant_id, region) {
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

        let min_rev = self.min_revision.load(Ordering::Acquire);
        let (record, rev) = match self.read_source(tenant_id, region, min_rev).await {
            Ok(Some((record, rev))) => (record, rev),
            Ok(None) => return Err(CryptoError::NotFound(path)),
            Err(err) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record_kms_error("directory", err.outcome_label());
                }
                return Err(err);
            }
        };
        self.min_revision.fetch_max(rev, Ordering::AcqRel);

        if record.key_state()? == KeyState::Revoked {
            self.mark_revoked(tenant_id, region);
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
        let kek_ref = KekRef::new(&entry.kek_ref)?;
        let provider = self
            .providers
            .resolve(region, &kek_ref)
            .map_err(|err| match err {
                CryptoError::NotFound(detail) => CryptoError::Unavailable(detail),
                other => other,
            })?;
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
        if self.is_locally_revoked(tenant_id, region) {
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
        Ok((target_version, dek))
    }

    /// Checks whether `(tenant_id, region)` is revoked, evicting the cache immediately when revoked.
    pub async fn is_revoked(&self, tenant_id: &str, region: &str) -> Result<bool, CryptoError> {
        let path = tenant_key_path(tenant_id, region)?;
        if self.is_locally_revoked(tenant_id, region) {
            self.cache.evict_tenant_region(tenant_id, region);
            return Ok(true);
        }
        let min_rev = self.min_revision.load(Ordering::Acquire);
        let Some((record, rev)) = self.read_source(tenant_id, region, min_rev).await? else {
            return Err(CryptoError::NotFound(path));
        };
        self.min_revision.fetch_max(rev, Ordering::AcqRel);
        let revoked = record.key_state()? == KeyState::Revoked;
        if revoked {
            self.mark_revoked(tenant_id, region);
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
                tracing::warn!(attempt, %reason, "tenant key commit failed; retrying");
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

fn is_worker_secret_key(key: &[u8]) -> bool {
    let Ok(s) = std::str::from_utf8(key) else {
        return false;
    };
    let mut parts = s.split('/');
    matches!(
        (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next()
        ),
        (
            Some("worker"),
            Some(worker_id),
            Some("secrets"),
            Some(ver),
            None
        ) if !worker_id.is_empty() && ver.parse::<u64>().is_ok_and(|v| v >= 1)
    )
}

async fn authoritative_deploy_head<B: Bulks>(bulks: &B) -> Result<u64, CryptoError> {
    if let Some(head) = bulks
        .head(QUICKSILVER, deploy::NAMESPACE)
        .await
        .map_err(cdn_to_crypto)?
    {
        return Ok(head);
    }
    match commit_deploy_with_retry(bulks, vec![(DEPLOY_HEAD_PROBE_KEY.to_vec(), None)], 0).await {
        Ok(rev) => Ok(rev),
        Err(CommitStepError::Conflict(head)) => Ok(head),
        Err(CommitStepError::Crypto(err)) => Err(err),
    }
}

pub(super) async fn list_with_retry(
    client: &Client,
    namespace: &str,
    prefix: &[u8],
    start_after: &[u8],
    min_revision: u64,
) -> Result<crate::client::Page, CryptoError> {
    let mut attempt = 1;
    loop {
        match client
            .list(
                QUICKSILVER,
                QUICKSILVER,
                namespace,
                prefix,
                start_after,
                0,
                min_revision,
            )
            .await
            .map_err(status_to_crypto)
        {
            Ok(page) if page.revision < min_revision => {
                let err = CryptoError::Unavailable(format!(
                    "list answered at revision {}, below {min_revision}",
                    page.revision
                ));
                if attempt >= READ_ATTEMPTS {
                    return Err(err);
                }
            }
            Ok(page) => return Ok(page),
            Err(CryptoError::Unavailable(_)) if attempt < READ_ATTEMPTS => {}
            Err(err) => return Err(err),
        }
        tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        attempt += 1;
    }
}

async fn read_deploy_key_with_retry(
    client: &Client,
    key: &[u8],
    min_revision: u64,
) -> Result<(Option<Vec<u8>>, u64), CryptoError> {
    let mut attempt = 1;
    loop {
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

async fn commit_deploy_with_retry<B: Bulks>(
    bulks: &B,
    changes: Changes,
    expected: u64,
) -> Result<u64, CommitStepError> {
    let mut attempt = 1;
    loop {
        match bulks
            .commit(
                QUICKSILVER,
                deploy::NAMESPACE,
                changes.clone(),
                Some(expected),
            )
            .await
        {
            Ok(rev) => return Ok(rev),
            Err(cdn::Error::Unavailable(reason)) if attempt < READ_ATTEMPTS => {
                tracing::warn!(attempt, %reason, "worker secret rewrap commit failed; retrying");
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

fn cdn_to_crypto(err: cdn::Error) -> CryptoError {
    match err {
        cdn::Error::Invalid(reason) => CryptoError::InvalidInput(reason),
        cdn::Error::Unavailable(reason) => CryptoError::Unavailable(reason),
        cdn::Error::Conflict(head) => {
            CryptoError::Unavailable(format!("namespace moved on to revision {head}"))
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
