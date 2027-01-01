//! 2-level encrypted S3 CAS manifest catalog (`S3Catalog`) for Bedrock Analytics (#232 / A-01).
//!
//! Layout inside `bedrock-analytics-{home_region}`:
//! - Root manifest: `{tenant_id}/{dataset_id}/_catalog/current.bin` (mutable only via ETag CAS)
//! - Child manifests: `{tenant_id}/{dataset_id}/_catalog/manifests/{manifest_id}.bin` (immutable)
//! - Parquet data: `{tenant_id}/{dataset_id}/dt=YYYY-MM-DD/hr=HH/{file_id}.parquet`
//!
//! Every catalog object is encrypted with [`encrypt_catalog_object`] (E-05) and carries no
//! plaintext metadata on S3.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use axum::body::Bytes;
use lru::LruCache;
use prost::Message;
use tonic::Status;

use super::pb;
use super::schema::{FileStats, TableKind};
use super::validate_path_segment;
use crate::crypto::CryptoError;
use crate::crypto::KeyVersion;
use crate::crypto::aead;
use crate::crypto::analytics::{
    AnalyticsKeyResolver, decrypt_catalog_object, encrypt_catalog_object,
};
use crate::{uuidv7, wall_ms};

/// Current protobuf format version for `CatalogRoot` and `CatalogManifest`.
pub const CATALOG_FORMAT_VERSION: u32 = 1;
/// AAD `object_kind` for the mutable dataset root manifest (`current.bin`).
pub const CATALOG_ROOT_KIND: &str = "root";
/// AAD `object_kind` for immutable child manifests (`manifests/{manifest_id}.bin`).
pub const CATALOG_MANIFEST_KIND: &str = "manifest";
/// Fixed AAD `object_id` for the dataset root manifest.
pub const CATALOG_ROOT_OBJECT_ID: &str = "current";

/// Errors returned by [`CatalogObjectStore`] and [`S3Catalog`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    InvalidInput(String),
    NotFound(String),
    Conflict(String),
    Purging(String),
    Corruption(String),
    Crypto(CryptoError),
    Unavailable(String),
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(msg) => write!(f, "invalid catalog input: {msg}"),
            Self::NotFound(msg) => write!(f, "catalog object not found: {msg}"),
            Self::Conflict(msg) => write!(f, "catalog CAS conflict: {msg}"),
            Self::Purging(msg) => write!(f, "catalog dataset purging: {msg}"),
            Self::Corruption(msg) => write!(f, "catalog corruption: {msg}"),
            Self::Crypto(err) => write!(f, "catalog crypto error: {err}"),
            Self::Unavailable(msg) => write!(f, "catalog unavailable: {msg}"),
        }
    }
}

impl std::error::Error for CatalogError {}

impl From<CryptoError> for CatalogError {
    fn from(err: CryptoError) -> Self {
        Self::Crypto(err)
    }
}

impl From<Status> for CatalogError {
    fn from(status: Status) -> Self {
        Self::InvalidInput(status.message().to_owned())
    }
}

/// Conditional put mode for [`CatalogObjectStore::put_if`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogPutMode {
    /// Succeed only if no object exists at `path` (`If-None-Match: *`).
    Create,
    /// Succeed only if the object at `path` currently has this ETag (`If-Match`).
    Update(String),
}

/// Response from [`CatalogObjectStore::get_if_none_match`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogGet {
    NotFound,
    NotModified,
    Found { bytes: Bytes, etag: String },
}

/// Object-store seam for `S3Catalog`, keeping `cfg(madsim)` deterministic and testable.
#[async_trait]
pub trait CatalogObjectStore: Send + Sync {
    /// Conditionally writes `body` to `path`, returning the resulting ETag.
    ///
    /// Returns [`CatalogError::Conflict`] when the precondition fails.
    async fn put_if(
        &self,
        path: &str,
        body: Bytes,
        mode: CatalogPutMode,
    ) -> Result<String, CatalogError>;

    /// Reads `path`, returning [`CatalogGet::NotModified`] when `if_none_match` matches.
    async fn get_if_none_match(
        &self,
        path: &str,
        if_none_match: Option<&str>,
    ) -> Result<CatalogGet, CatalogError>;

    /// Deletes `path`. Succeeds idempotently when the object does not exist (404).
    async fn delete(&self, path: &str) -> Result<(), CatalogError>;

    /// Lists all object paths under `prefix` in deterministic ascending lexicographic order.
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, CatalogError>;
}

/// Returns `{tenant_id}/{dataset_id}/_catalog/current.bin`.
pub fn catalog_root_path(tenant_id: &str, dataset_id: &str) -> Result<String, Status> {
    validate_path_segment("tenant_id", tenant_id)?;
    validate_path_segment("dataset_id", dataset_id)?;
    Ok(format!("{tenant_id}/{dataset_id}/_catalog/current.bin"))
}

/// Returns `{tenant_id}/{dataset_id}/_catalog/manifests/{manifest_id}.bin`.
pub fn catalog_manifest_path(
    tenant_id: &str,
    dataset_id: &str,
    manifest_id: &str,
) -> Result<String, Status> {
    validate_path_segment("tenant_id", tenant_id)?;
    validate_path_segment("dataset_id", dataset_id)?;
    validate_path_segment("manifest_id", manifest_id)?;
    Ok(format!(
        "{tenant_id}/{dataset_id}/_catalog/manifests/{manifest_id}.bin"
    ))
}

/// Returns `{tenant_id}/{dataset_id}/` for dataset-wide listing and purge.
pub fn dataset_prefix(tenant_id: &str, dataset_id: &str) -> Result<String, Status> {
    validate_path_segment("tenant_id", tenant_id)?;
    validate_path_segment("dataset_id", dataset_id)?;
    Ok(format!("{tenant_id}/{dataset_id}/"))
}

fn manifest_id_from_path<'a>(
    tenant_id: &str,
    dataset_id: &str,
    s3_path: &'a str,
) -> Result<&'a str, CatalogError> {
    let prefix = format!("{tenant_id}/{dataset_id}/_catalog/manifests/");
    let rest = s3_path
        .strip_prefix(&prefix)
        .ok_or_else(|| CatalogError::Corruption(format!("unexpected manifest path: {s3_path}")))?;
    let id = rest.strip_suffix(".bin").ok_or_else(|| {
        CatalogError::Corruption(format!("manifest path missing .bin: {s3_path}"))
    })?;
    validate_path_segment("manifest_id", id)?;
    Ok(id)
}

/// Validates that `s3_path` is strictly inside `{tenant_id}/{dataset_id}/`, outside `_catalog/`,
/// and contains only valid path segments (no empty, `.`, `..`, `\`, `\0`, or control chars).
fn validate_data_path(
    tenant_id: &str,
    dataset_id: &str,
    s3_path: &str,
) -> Result<(), CatalogError> {
    let prefix = dataset_prefix(tenant_id, dataset_id)?;
    let rest = s3_path.strip_prefix(&prefix).ok_or_else(|| {
        CatalogError::InvalidInput(format!(
            "s3_path {s3_path:?} escapes dataset prefix {prefix:?}"
        ))
    })?;
    if rest.is_empty() {
        return Err(CatalogError::InvalidInput(
            "s3_path must name an object under the dataset prefix".into(),
        ));
    }
    if rest == "_catalog" || rest.starts_with("_catalog/") {
        return Err(CatalogError::InvalidInput(format!(
            "s3_path {s3_path:?} must not reference _catalog/"
        )));
    }
    for segment in rest.split('/') {
        validate_path_segment("s3_path segment", segment)?;
    }
    Ok(())
}

/// Native `object_store` adapter using S3 conditional puts (`PutMode::Create` / `ETagMatch`).
#[cfg(not(madsim))]
pub struct ObjectStoreCatalog {
    store: Arc<dyn object_store::ObjectStore>,
}

#[cfg(not(madsim))]
impl ObjectStoreCatalog {
    pub fn new(store: Arc<dyn object_store::ObjectStore>) -> Self {
        Self { store }
    }
}

#[cfg(not(madsim))]
fn parse_object_path(path: &str) -> Result<object_store::path::Path, CatalogError> {
    object_store::path::Path::parse(path)
        .map_err(|err| CatalogError::InvalidInput(format!("invalid object path {path:?}: {err}")))
}

#[cfg(not(madsim))]
#[async_trait]
impl CatalogObjectStore for ObjectStoreCatalog {
    async fn put_if(
        &self,
        path: &str,
        body: Bytes,
        mode: CatalogPutMode,
    ) -> Result<String, CatalogError> {
        use object_store::{PutMode, PutOptions, UpdateVersion};

        let obj_path = parse_object_path(path)?;
        let put_mode = match mode {
            CatalogPutMode::Create => PutMode::Create,
            CatalogPutMode::Update(e_tag) => PutMode::Update(UpdateVersion {
                e_tag: Some(e_tag),
                version: None,
            }),
        };
        let opts = PutOptions::from(put_mode);
        let result = self
            .store
            .put_opts(&obj_path, body.into(), opts)
            .await
            .map_err(|err| match err {
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. } => {
                    CatalogError::Conflict(format!("conditional put failed for {path}"))
                }
                other => CatalogError::Unavailable(format!("put {path}: {other}")),
            })?;
        result.e_tag.ok_or_else(|| {
            CatalogError::Unavailable(format!("object store omitted ETag for {path}"))
        })
    }

    async fn get_if_none_match(
        &self,
        path: &str,
        if_none_match: Option<&str>,
    ) -> Result<CatalogGet, CatalogError> {
        use object_store::GetOptions;

        let obj_path = parse_object_path(path)?;
        let opts = GetOptions {
            if_none_match: if_none_match.map(str::to_owned),
            ..Default::default()
        };
        match self.store.get_opts(&obj_path, opts).await {
            Ok(result) => {
                let etag = result.meta.e_tag.clone().ok_or_else(|| {
                    CatalogError::Unavailable(format!("object store omitted ETag for {path}"))
                })?;
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|err| CatalogError::Unavailable(format!("read {path}: {err}")))?;
                Ok(CatalogGet::Found { bytes, etag })
            }
            Err(object_store::Error::NotFound { .. }) => Ok(CatalogGet::NotFound),
            Err(object_store::Error::NotModified { .. }) => Ok(CatalogGet::NotModified),
            Err(other) => Err(CatalogError::Unavailable(format!("get {path}: {other}"))),
        }
    }

    async fn delete(&self, path: &str) -> Result<(), CatalogError> {
        use object_store::ObjectStoreExt;

        let obj_path = parse_object_path(path)?;
        match self.store.delete(&obj_path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(other) => Err(CatalogError::Unavailable(format!("delete {path}: {other}"))),
        }
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, CatalogError> {
        use tokio_stream::StreamExt;

        let obj_prefix = parse_object_path(prefix)?;
        let mut stream = self.store.list(Some(&obj_prefix));
        let mut keys = Vec::new();
        while let Some(item) = stream.next().await {
            let meta =
                item.map_err(|err| CatalogError::Unavailable(format!("list {prefix}: {err}")))?;
            keys.push(meta.location.to_string());
        }
        keys.sort();
        Ok(keys)
    }
}

/// Deterministic in-memory [`CatalogObjectStore`] with atomic ETag CAS for tests and madsim.
#[cfg(any(test, madsim, feature = "test-support"))]
pub type BeforePutHook = Box<dyn FnOnce(&str, &mut MemoryCatalogState) + Send>;

#[cfg(any(test, madsim, feature = "test-support"))]
pub struct MemoryCatalogState {
    objects: BTreeMap<String, (Bytes, String)>,
    next_etag: u64,
    pub deleted_order: Vec<String>,
    pub get_count: u64,
    pub not_modified_count: u64,
}

#[cfg(any(test, madsim, feature = "test-support"))]
impl MemoryCatalogState {
    fn new() -> Self {
        Self {
            objects: BTreeMap::new(),
            next_etag: 1,
            deleted_order: Vec::new(),
            get_count: 0,
            not_modified_count: 0,
        }
    }

    fn alloc_etag(&mut self) -> String {
        let etag = format!("\"etag-{}\"", self.next_etag);
        self.next_etag += 1;
        etag
    }

    /// Inserts or overwrites a raw object (test setup / simulated concurrent writer).
    pub fn put_raw(&mut self, path: impl Into<String>, body: impl Into<Bytes>) -> String {
        let etag = self.alloc_etag();
        self.objects
            .insert(path.into(), (body.into(), etag.clone()));
        etag
    }

    /// Reads raw bytes for inspection without affecting `get_count`.
    pub fn get_raw(&self, path: &str) -> Option<Bytes> {
        self.objects.get(path).map(|(b, _)| b.clone())
    }

    pub fn contains(&self, path: &str) -> bool {
        self.objects.contains_key(path)
    }
}

#[cfg(any(test, madsim, feature = "test-support"))]
struct MemoryInner {
    state: MemoryCatalogState,
    before_put: Option<BeforePutHook>,
    fail_next_put: Option<(Option<String>, CatalogError)>,
}

#[cfg(any(test, madsim, feature = "test-support"))]
#[derive(Clone)]
pub struct MemoryCatalogStore {
    inner: Arc<Mutex<MemoryInner>>,
}

#[cfg(any(test, madsim, feature = "test-support"))]
impl Default for MemoryCatalogStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(test, madsim, feature = "test-support"))]
impl MemoryCatalogStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(MemoryInner {
                state: MemoryCatalogState::new(),
                before_put: None,
                fail_next_put: None,
            })),
        }
    }

    pub fn with_state<R>(&self, f: impl FnOnce(&mut MemoryCatalogState) -> R) -> R {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        f(&mut inner.state)
    }

    /// Installs a one-shot hook executed immediately before the next `put_if` check.
    pub fn set_before_put(&self, hook: BeforePutHook) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.before_put = Some(hook);
    }

    /// Forces the next `put_if` call to fail with `err`.
    pub fn set_fail_next_put(&self, err: CatalogError) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.fail_next_put = Some((None, err));
    }

    /// Forces the next `put_if` call targeting `path` to fail with `err`.
    pub fn set_fail_next_put_for(&self, path: impl Into<String>, err: CatalogError) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.fail_next_put = Some((Some(path.into()), err));
    }

    pub fn get_raw(&self, path: &str) -> Option<Bytes> {
        self.with_state(|s| s.get_raw(path))
    }

    pub fn put_raw(&self, path: impl Into<String>, body: impl Into<Bytes>) -> String {
        self.with_state(|s| s.put_raw(path, body))
    }

    pub fn contains(&self, path: &str) -> bool {
        self.with_state(|s| s.contains(path))
    }

    pub fn deleted_order(&self) -> Vec<String> {
        self.with_state(|s| s.deleted_order.clone())
    }

    pub fn get_count(&self) -> u64 {
        self.with_state(|s| s.get_count)
    }

    pub fn not_modified_count(&self) -> u64 {
        self.with_state(|s| s.not_modified_count)
    }
}

#[cfg(any(test, madsim, feature = "test-support"))]
#[async_trait]
impl CatalogObjectStore for MemoryCatalogStore {
    async fn put_if(
        &self,
        path: &str,
        body: Bytes,
        mode: CatalogPutMode,
    ) -> Result<String, CatalogError> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(hook) = inner.before_put.take() {
            hook(path, &mut inner.state);
        }
        if let Some((target, err)) = inner.fail_next_put.take() {
            if target.as_deref().is_none_or(|t| t == path) {
                return Err(err);
            }
            inner.fail_next_put = Some((target, err));
        }
        match mode {
            CatalogPutMode::Create => {
                if inner.state.objects.contains_key(path) {
                    return Err(CatalogError::Conflict(format!(
                        "object already exists: {path}"
                    )));
                }
            }
            CatalogPutMode::Update(expected) => match inner.state.objects.get(path) {
                Some((_, current)) if current == &expected => {}
                _ => {
                    return Err(CatalogError::Conflict(format!("etag mismatch for {path}")));
                }
            },
        }
        let etag = inner.state.alloc_etag();
        inner
            .state
            .objects
            .insert(path.to_owned(), (body, etag.clone()));
        Ok(etag)
    }

    async fn get_if_none_match(
        &self,
        path: &str,
        if_none_match: Option<&str>,
    ) -> Result<CatalogGet, CatalogError> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.state.get_count += 1;
        let Some((bytes, etag)) = inner.state.objects.get(path) else {
            return Ok(CatalogGet::NotFound);
        };
        if if_none_match == Some(etag.as_str()) {
            inner.state.not_modified_count += 1;
            return Ok(CatalogGet::NotModified);
        }
        Ok(CatalogGet::Found {
            bytes: bytes.clone(),
            etag: etag.clone(),
        })
    }

    async fn delete(&self, path: &str) -> Result<(), CatalogError> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.state.deleted_order.push(path.to_owned());
        inner.state.objects.remove(path);
        Ok(())
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, CatalogError> {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(inner
            .state
            .objects
            .range(prefix.to_owned()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, _)| k.clone())
            .collect())
    }
}

/// Configuration for [`S3Catalog`].
#[derive(Clone, Debug)]
pub struct S3CatalogConfig {
    /// Maximum number of dataset roots cached with their ETags.
    pub root_cache_capacity: usize,
    /// Maximum number of immutable child manifests cached in memory.
    pub manifest_cache_capacity: usize,
    /// Maximum CAS retry attempts on concurrent `current.bin` updates.
    pub max_cas_retries: usize,
    /// Target byte size per compacted partition when planning compactions.
    pub compaction_target_bytes: u64,
    /// Minimum number of manifests in a closed partition before emitting a compaction plan.
    pub compaction_min_files: usize,
}

impl Default for S3CatalogConfig {
    fn default() -> Self {
        Self {
            root_cache_capacity: 1024,
            manifest_cache_capacity: 4096,
            max_cas_retries: 16,
            compaction_target_bytes: 64 * 1024 * 1024,
            compaction_min_files: 2,
        }
    }
}

/// Explicit outcome of [`S3Catalog::register_file`] enforcing Rules 6, 7, 8, and 9.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegisterOutcome {
    Registered {
        watermark: u64,
        manifest_ids: Vec<String>,
    },
    AlreadyRegistered {
        watermark: u64,
    },
    Gap {
        watermark: u64,
    },
    Overlap {
        watermark: u64,
    },
}

/// Query pruning criteria for [`S3Catalog::plan_query`].
#[derive(Clone, Debug)]
pub struct QueryPlanRequest {
    pub table: TableKind,
    pub start_ts_ns: i64,
    pub end_ts_ns: i64,
    pub service_name: Option<String>,
    pub index_key: Option<String>,
    pub trace_id: Option<String>,
}

/// Input parameters for [`S3Catalog::commit_compaction`].
#[derive(Clone, Debug)]
pub struct CommitCompactionRequest {
    /// Every manifest whose files are being inspected/replaced (verified live under Rule 11).
    pub input_manifest_ids: Vec<String>,
    /// Exact Parquet `file_id`s replaced by `output_files` and scheduled for delayed GC.
    pub replaced_file_ids: Vec<String>,
    /// Newly written compacted Parquet files.
    pub output_files: Vec<pb::ManifestFileInput>,
    pub now_ms: i64,
    pub grace_ms: i64,
}

/// Summary returned by [`S3Catalog::run_gc`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    pub removed_entries: u64,
    pub deleted_parquet_objects: u64,
    pub deleted_manifest_objects: u64,
}

#[derive(Clone)]
struct CachedRoot {
    etag: String,
    key_version: KeyVersion,
    root: pb::CatalogRoot,
}

#[derive(Clone)]
struct CachedManifest {
    key_version: KeyVersion,
    manifest: Arc<pb::CatalogManifest>,
}

enum CasDecision<T> {
    Commit {
        new_root: pb::CatalogRoot,
        output: T,
    },
    Noop(T),
}

enum CasError {
    Fatal(CatalogError),
    ConflictExhausted,
}

/// 2-level encrypted S3 CAS manifest catalog shared across datasets in one region.
pub struct S3Catalog {
    store: Arc<dyn CatalogObjectStore>,
    keys: Arc<AnalyticsKeyResolver>,
    config: S3CatalogConfig,
    root_cache: Mutex<LruCache<(String, String), CachedRoot>>,
    manifest_cache: Mutex<LruCache<(String, String, String), CachedManifest>>,
}

impl S3Catalog {
    pub fn new(
        store: Arc<dyn CatalogObjectStore>,
        keys: Arc<AnalyticsKeyResolver>,
        config: S3CatalogConfig,
    ) -> Self {
        let root_cap = NonZeroUsize::new(config.root_cache_capacity.max(1)).unwrap();
        let manifest_cap = NonZeroUsize::new(config.manifest_cache_capacity.max(1)).unwrap();
        Self {
            store,
            keys,
            config,
            root_cache: Mutex::new(LruCache::new(root_cap)),
            manifest_cache: Mutex::new(LruCache::new(manifest_cap)),
        }
    }

    pub fn root_cache_len(&self) -> usize {
        self.root_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub fn manifest_cache_len(&self) -> usize {
        self.manifest_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Reads and decrypts the dataset's current [`pb::CatalogRoot`], using `If-None-Match`.
    pub async fn read_root(
        &self,
        tenant_id: &str,
        dataset_id: &str,
    ) -> Result<Option<pb::CatalogRoot>, CatalogError> {
        Ok(self.load_root(tenant_id, dataset_id).await?.map(|(r, _)| r))
    }

    /// Returns the monotonic watermark for `source_id` (`0` if absent).
    pub async fn get_watermark(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        source_id: &str,
    ) -> Result<u64, CatalogError> {
        Ok(self
            .load_root(tenant_id, dataset_id)
            .await?
            .and_then(|(root, _)| root.watermarks.get(source_id).copied())
            .unwrap_or(0))
    }

    /// Registers every file from one flush atomically (Rules 6, 7, 8, and 9).
    ///
    /// When `files` is empty, advances only the source watermark (for NOOP-only flushes) without
    /// writing any child manifest. Otherwise, files are grouped by `(table, tier)` into immutable
    /// child manifests written with `PutMode::Create`, then linked into `current.bin` in a single
    /// ETag CAS commit.
    pub async fn register_file(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        source_id: &str,
        start_seq: u64,
        end_seq: u64,
        files: Vec<pb::ManifestFileInput>,
    ) -> Result<RegisterOutcome, CatalogError> {
        validate_path_segment("tenant_id", tenant_id)?;
        validate_path_segment("dataset_id", dataset_id)?;
        if source_id.is_empty() {
            return Err(CatalogError::InvalidInput(
                "source_id must not be empty".into(),
            ));
        }
        if start_seq >= end_seq {
            return Err(CatalogError::InvalidInput(format!(
                "start_seq ({start_seq}) must be < end_seq ({end_seq})"
            )));
        }

        if files.is_empty() {
            let cas_res = self
                .cas_update_root(tenant_id, dataset_id, |current| {
                    let mut root = current.cloned().unwrap_or_else(empty_root);
                    if root.purging {
                        return Err(purging_error(tenant_id, dataset_id));
                    }
                    let wm = root.watermarks.get(source_id).copied().unwrap_or(0);
                    if end_seq <= wm {
                        return Ok(CasDecision::Noop(RegisterOutcome::AlreadyRegistered {
                            watermark: wm,
                        }));
                    }
                    if start_seq > wm {
                        return Ok(CasDecision::Noop(RegisterOutcome::Gap { watermark: wm }));
                    }
                    if start_seq < wm {
                        return Ok(CasDecision::Noop(RegisterOutcome::Overlap {
                            watermark: wm,
                        }));
                    }
                    root.watermarks.insert(source_id.to_owned(), end_seq);
                    Ok(CasDecision::Commit {
                        new_root: root,
                        output: RegisterOutcome::Registered {
                            watermark: end_seq,
                            manifest_ids: Vec::new(),
                        },
                    })
                })
                .await;
            return match cas_res {
                Ok((_, outcome)) => Ok(outcome),
                Err(CasError::ConflictExhausted) => Err(CatalogError::Conflict(format!(
                    "exceeded {} CAS retries registering NOOP watermark advance",
                    self.config.max_cas_retries
                ))),
                Err(CasError::Fatal(err)) => Err(err),
            };
        }

        let mut seen_ids = BTreeSet::new();
        let mut seen_paths = BTreeSet::new();
        let mut grouped: BTreeMap<(i32, u32), Vec<pb::ManifestFile>> = BTreeMap::new();
        for input in files {
            let table = TableKind::from_proto(input.table)?;
            validate_manifest_file_input(tenant_id, dataset_id, &input)?;
            if !seen_ids.insert(input.file_id.clone()) {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate file_id {} in register_file batch",
                    input.file_id
                )));
            }
            if !seen_paths.insert(input.s3_path.clone()) {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate s3_path {:?} in register_file batch",
                    input.s3_path
                )));
            }
            let key = (table.to_proto() as i32, input.tier);
            grouped.entry(key).or_default().push(pb::ManifestFile {
                file_id: input.file_id,
                table: table.to_proto() as i32,
                source_id: source_id.to_owned(),
                start_seq,
                end_seq,
                dt: input.dt,
                hr: input.hr,
                s3_path: input.s3_path,
                tier: input.tier,
                key_version: input.key_version,
                row_count: input.row_count,
                byte_size: input.byte_size,
                min_ts_ns: input.min_ts_ns,
                max_ts_ns: input.max_ts_ns,
                stats_json: input.stats_json,
                committed_at_min_ms: input.committed_at_min_ms,
                created_at_ms: input.created_at_ms,
            });
        }

        // Pre-check purging, watermark, and live manifest duplicates before writing child manifests.
        let mut remaining = self.config.max_cas_retries.max(1);
        let mut checked_manifests = BTreeSet::new();
        loop {
            let Some((initial_root, _)) = self.load_root(tenant_id, dataset_id).await? else {
                break;
            };
            if initial_root.purging {
                return Err(purging_error(tenant_id, dataset_id));
            }
            let initial_wm = initial_root.watermarks.get(source_id).copied().unwrap_or(0);
            if end_seq <= initial_wm {
                return Ok(RegisterOutcome::AlreadyRegistered {
                    watermark: initial_wm,
                });
            }
            if start_seq > initial_wm {
                return Ok(RegisterOutcome::Gap {
                    watermark: initial_wm,
                });
            }
            if start_seq < initial_wm {
                return Ok(RegisterOutcome::Overlap {
                    watermark: initial_wm,
                });
            }
            match self
                .check_live_duplicates(
                    tenant_id,
                    dataset_id,
                    &initial_root,
                    &seen_ids,
                    &seen_paths,
                    &mut checked_manifests,
                )
                .await
            {
                Ok(()) => break,
                Err(CatalogError::NotFound(_)) => {
                    self.root_cache
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .pop(&(tenant_id.to_owned(), dataset_id.to_owned()));
                    if remaining <= 1 {
                        return Err(CatalogError::Conflict(format!(
                            "exceeded {} CAS retries checking live manifests",
                            self.config.max_cas_retries
                        )));
                    }
                    remaining -= 1;
                }
                Err(err) => return Err(err),
            }
        }

        // Write immutable child manifests before the root CAS commit.
        let mut new_manifests = Vec::with_capacity(grouped.len());
        let mut summaries = Vec::with_capacity(grouped.len());
        let mut written_paths = Vec::with_capacity(grouped.len());
        let mut manifest_ids = Vec::with_capacity(grouped.len());

        for ((table, tier), mut mfiles) in grouped {
            mfiles.sort_by(|a, b| {
                a.min_ts_ns
                    .cmp(&b.min_ts_ns)
                    .then_with(|| a.file_id.cmp(&b.file_id))
            });
            let manifest_id = uuidv7();
            let manifest = pb::CatalogManifest {
                format_version: CATALOG_FORMAT_VERSION,
                manifest_id: manifest_id.clone(),
                table,
                tier,
                files: mfiles,
            };
            let summary = summarize_manifest(&manifest)?;
            let path = catalog_manifest_path(tenant_id, dataset_id, &manifest_id)?;
            let key_version = match self.write_manifest(tenant_id, dataset_id, &manifest).await {
                Ok((_, key_version)) => key_version,
                Err(err) => {
                    self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                        .await;
                    return Err(err);
                }
            };
            written_paths.push(path);
            manifest_ids.push(manifest_id);
            summaries.push(summary);
            new_manifests.push((manifest, key_version));
        }

        enum RegisterCasStep {
            Done(RegisterOutcome),
            NeedCheck(pb::CatalogRoot),
        }

        while remaining > 0 {
            let cas_res = self
                .cas_update_root_with_budget(tenant_id, dataset_id, &mut remaining, |current| {
                    let mut root = current.cloned().unwrap_or_else(empty_root);
                    if root.purging {
                        return Err(purging_error(tenant_id, dataset_id));
                    }
                    let wm = root.watermarks.get(source_id).copied().unwrap_or(0);
                    // Rule 7 & 8: strictly sequential per source_id; repeated/old flushes are no-ops.
                    if end_seq <= wm {
                        return Ok(CasDecision::Noop(RegisterCasStep::Done(
                            RegisterOutcome::AlreadyRegistered { watermark: wm },
                        )));
                    }
                    if start_seq > wm {
                        return Ok(CasDecision::Noop(RegisterCasStep::Done(
                            RegisterOutcome::Gap { watermark: wm },
                        )));
                    }
                    if start_seq < wm {
                        return Ok(CasDecision::Noop(RegisterCasStep::Done(
                            RegisterOutcome::Overlap { watermark: wm },
                        )));
                    }
                    if root
                        .manifests
                        .iter()
                        .any(|s| !checked_manifests.contains(&s.manifest_id))
                    {
                        return Ok(CasDecision::Noop(RegisterCasStep::NeedCheck(root)));
                    }
                    root.watermarks.insert(source_id.to_owned(), end_seq);
                    root.manifests.extend(summaries.clone());
                    Ok(CasDecision::Commit {
                        new_root: root,
                        output: RegisterCasStep::Done(RegisterOutcome::Registered {
                            watermark: end_seq,
                            manifest_ids: manifest_ids.clone(),
                        }),
                    })
                })
                .await;

            match cas_res {
                Ok((_, RegisterCasStep::Done(outcome))) => {
                    if matches!(outcome, RegisterOutcome::Registered { .. }) {
                        self.cache_manifests(tenant_id, dataset_id, new_manifests);
                    } else {
                        self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                            .await;
                    }
                    return Ok(outcome);
                }
                Ok((_, RegisterCasStep::NeedCheck(root))) => {
                    match self
                        .check_live_duplicates(
                            tenant_id,
                            dataset_id,
                            &root,
                            &seen_ids,
                            &seen_paths,
                            &mut checked_manifests,
                        )
                        .await
                    {
                        Ok(()) => {}
                        Err(CatalogError::NotFound(_)) => {
                            // Root snapshot went stale (e.g. concurrent compaction/GC or purge);
                            // reload on the next iteration using the shared retry budget.
                            self.root_cache
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .pop(&(tenant_id.to_owned(), dataset_id.to_owned()));
                        }
                        Err(err) => {
                            self.cleanup_unreferenced_orphans(
                                tenant_id,
                                dataset_id,
                                &written_paths,
                            )
                            .await;
                            return Err(err);
                        }
                    }
                }
                Err(CasError::ConflictExhausted) => {
                    self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                        .await;
                    return Err(CatalogError::Conflict(format!(
                        "exceeded {} CAS retries registering flush",
                        self.config.max_cas_retries
                    )));
                }
                Err(CasError::Fatal(err)) => {
                    // Do not delete on ambiguous Unavailable: the put may have committed server-side.
                    if !matches!(err, CatalogError::Unavailable(_)) {
                        self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                            .await;
                    }
                    return Err(err);
                }
            }
        }
        self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
            .await;
        Err(CatalogError::Conflict(format!(
            "exceeded {} CAS retries registering flush",
            self.config.max_cas_retries
        )))
    }

    /// Prunes manifests via `current.bin` summaries, then prunes files via `FileStats`.
    pub async fn plan_query(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        req: QueryPlanRequest,
    ) -> Result<Vec<pb::ManifestFile>, CatalogError> {
        let Some((root, _)) = self.load_root(tenant_id, dataset_id).await? else {
            return Ok(Vec::new());
        };
        let target_table = req.table.to_proto() as i32;
        let matching_summaries: Vec<&pb::ManifestSummary> = root
            .manifests
            .iter()
            .filter(|s| {
                s.table == target_table
                    && s.max_ts_ns >= req.start_ts_ns
                    && s.min_ts_ns <= req.end_ts_ns
            })
            .collect();

        let mut files = Vec::new();
        for summary in matching_summaries {
            let manifest = self
                .load_manifest_for_summary(tenant_id, dataset_id, summary)
                .await?;
            for file in &manifest.files {
                if file.table != target_table {
                    continue;
                }
                if file.max_ts_ns < req.start_ts_ns || file.min_ts_ns > req.end_ts_ns {
                    continue;
                }
                if req.service_name.is_some() || req.index_key.is_some() || req.trace_id.is_some() {
                    let stats = FileStats::from_json(&file.stats_json)
                        .map_err(|s| CatalogError::Corruption(s.message().to_owned()))?;
                    if !stats_match_filters(&stats, &req) {
                        continue;
                    }
                }
                files.push(file.clone());
            }
        }
        files.sort_by(|a, b| {
            a.min_ts_ns
                .cmp(&b.min_ts_ns)
                .then_with(|| a.file_id.cmp(&b.file_id))
        });
        Ok(files)
    }

    /// Identifies closed-hour (`tier 0 -> 1`) and closed-day (`tier 1 -> 2`) compaction plans.
    pub async fn plan_compactions(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        now_ms: i64,
        close_after_ms: i64,
    ) -> Result<Vec<pb::CompactionPlan>, CatalogError> {
        let Some((root, _)) = self.load_root(tenant_id, dataset_id).await? else {
            return Ok(Vec::new());
        };
        let cutoff_ns = now_ms
            .saturating_sub(close_after_ms)
            .saturating_mul(1_000_000);
        let min_files = self.config.compaction_min_files.max(2);

        // Group eligible closed raw/hourly manifests deterministically.
        type CompactionGroup = Vec<(String, pb::CompactFileInput)>;
        let mut hourly_groups: BTreeMap<(i32, String, u32), CompactionGroup> = BTreeMap::new();
        let mut daily_groups: BTreeMap<(i32, String), CompactionGroup> = BTreeMap::new();

        for summary in &root.manifests {
            if summary.max_ts_ns >= cutoff_ns {
                continue;
            }
            if summary.tier > 1 {
                continue;
            }
            let manifest = self
                .load_manifest_for_summary(tenant_id, dataset_id, summary)
                .await?;
            for file in &manifest.files {
                let input = pb::CompactFileInput {
                    file_id: file.file_id.clone(),
                    s3_path: file.s3_path.clone(),
                    key_version: file.key_version,
                    byte_size: file.byte_size,
                };
                if file.tier == 0 {
                    hourly_groups
                        .entry((file.table, file.dt.clone(), file.hr))
                        .or_default()
                        .push((summary.manifest_id.clone(), input));
                } else if file.tier == 1 {
                    daily_groups
                        .entry((file.table, file.dt.clone()))
                        .or_default()
                        .push((summary.manifest_id.clone(), input));
                }
            }
        }

        let mut plans = Vec::new();
        for ((table, dt, hr), mut entries) in hourly_groups {
            if entries.len() < min_files {
                continue;
            }
            entries.sort_by(|a, b| a.1.file_id.cmp(&b.1.file_id));
            let chunk =
                take_compaction_batch(entries, self.config.compaction_target_bytes, min_files);
            if chunk.len() >= min_files {
                let manifest_ids: BTreeSet<String> =
                    chunk.iter().map(|(mid, _)| mid.clone()).collect();
                let input_files = chunk.into_iter().map(|(_, f)| f).collect();
                plans.push(pb::CompactionPlan {
                    job_id: uuidv7(),
                    table,
                    target_tier: 1,
                    dt,
                    hr,
                    input_manifest_ids: manifest_ids.into_iter().collect(),
                    input_files,
                });
            }
        }
        for ((table, dt), mut entries) in daily_groups {
            if entries.len() < min_files {
                continue;
            }
            entries.sort_by(|a, b| a.1.file_id.cmp(&b.1.file_id));
            let chunk =
                take_compaction_batch(entries, self.config.compaction_target_bytes, min_files);
            if chunk.len() >= min_files {
                let manifest_ids: BTreeSet<String> =
                    chunk.iter().map(|(mid, _)| mid.clone()).collect();
                let input_files = chunk.into_iter().map(|(_, f)| f).collect();
                plans.push(pb::CompactionPlan {
                    job_id: uuidv7(),
                    table,
                    target_tier: 2,
                    dt,
                    hr: 0,
                    input_manifest_ids: manifest_ids.into_iter().collect(),
                    input_files,
                });
            }
        }
        Ok(plans)
    }

    /// Atomically commits a compaction if every input `manifest_id` is still active (Rule 11).
    ///
    /// Unreplaced files from input manifests are carried forward into the new manifest so no live
    /// row is lost. Old manifest paths and replaced Parquet paths are appended to `gc_objects`
    /// with `gc_after_ms = now_ms + grace_ms` (Rule 12) and `delete_referenced_files = false`.
    pub async fn commit_compaction(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        req: CommitCompactionRequest,
    ) -> Result<bool, CatalogError> {
        let started = crate::monotonic_now();
        validate_path_segment("tenant_id", tenant_id)?;
        validate_path_segment("dataset_id", dataset_id)?;
        if req.input_manifest_ids.is_empty() {
            return Err(CatalogError::InvalidInput(
                "input_manifest_ids must not be empty".into(),
            ));
        }
        if req.replaced_file_ids.is_empty() {
            return Err(CatalogError::InvalidInput(
                "replaced_file_ids must not be empty".into(),
            ));
        }
        if req.output_files.is_empty() {
            return Err(CatalogError::InvalidInput(
                "output_files must not be empty".into(),
            ));
        }
        if req.grace_ms < 0 {
            return Err(CatalogError::InvalidInput(
                "grace_ms must be non-negative".into(),
            ));
        }

        let input_manifest_set: BTreeSet<String> = req.input_manifest_ids.into_iter().collect();
        let replaced_set: BTreeSet<String> = req.replaced_file_ids.into_iter().collect();

        // Check current root first so stale compaction jobs bail out cleanly before reading manifests.
        let Some((initial_root, _)) = self.load_root(tenant_id, dataset_id).await? else {
            return Ok(false);
        };
        if initial_root.purging {
            return Err(purging_error(tenant_id, dataset_id));
        }
        let active_summaries: BTreeMap<&str, &pb::ManifestSummary> = initial_root
            .manifests
            .iter()
            .map(|m| (m.manifest_id.as_str(), m))
            .collect();
        if !input_manifest_set
            .iter()
            .all(|id| active_summaries.contains_key(id.as_str()))
        {
            return Ok(false);
        }

        let mut all_input_files = Vec::new();
        for manifest_id in &input_manifest_set {
            let summary = active_summaries[manifest_id.as_str()];
            let manifest = match self
                .load_manifest_for_summary(tenant_id, dataset_id, summary)
                .await
            {
                Ok(manifest) => manifest,
                // A concurrent GC or compaction removed this manifest after our root snapshot.
                Err(CatalogError::NotFound(_)) => return Ok(false),
                Err(err) => return Err(err),
            };
            all_input_files.extend(manifest.files.iter().cloned());
        }

        let mut replaced_paths = Vec::new();
        let mut found_replaced = BTreeSet::new();
        let mut grouped: BTreeMap<(i32, u32), Vec<pb::ManifestFile>> = BTreeMap::new();
        for file in all_input_files {
            if replaced_set.contains(&file.file_id) {
                found_replaced.insert(file.file_id.clone());
                replaced_paths.push(file.s3_path);
            } else {
                // Carry forward unreplaced files so no live row disappears when a manifest is swapped.
                grouped
                    .entry((file.table, file.tier))
                    .or_default()
                    .push(file);
            }
        }
        if found_replaced.len() != replaced_set.len() {
            return Err(CatalogError::InvalidInput(
                "replaced_file_ids contains file(s) not present in input_manifest_ids".into(),
            ));
        }

        let replaced_path_set: BTreeSet<String> = replaced_paths.iter().cloned().collect();
        let mut live_file_ids = BTreeSet::new();
        let mut live_s3_paths = BTreeSet::new();
        for mfiles in grouped.values() {
            for file in mfiles {
                if !live_file_ids.insert(file.file_id.clone()) {
                    return Err(CatalogError::InvalidInput(format!(
                        "duplicate surviving file_id {}",
                        file.file_id
                    )));
                }
                if replaced_path_set.contains(&file.s3_path) {
                    return Err(CatalogError::InvalidInput(format!(
                        "surviving file s3_path {:?} collides with replaced file",
                        file.s3_path
                    )));
                }
                if !live_s3_paths.insert(file.s3_path.clone()) {
                    return Err(CatalogError::InvalidInput(format!(
                        "duplicate surviving s3_path {:?}",
                        file.s3_path
                    )));
                }
            }
        }

        for output in req.output_files {
            let table = TableKind::from_proto(output.table)?;
            validate_manifest_file_input(tenant_id, dataset_id, &output)?;
            if !live_file_ids.insert(output.file_id.clone()) {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate file_id {} in commit_compaction outputs",
                    output.file_id
                )));
            }
            if replaced_path_set.contains(&output.s3_path) {
                return Err(CatalogError::InvalidInput(format!(
                    "compaction output s3_path {:?} collides with replaced file",
                    output.s3_path
                )));
            }
            if !live_s3_paths.insert(output.s3_path.clone()) {
                return Err(CatalogError::InvalidInput(format!(
                    "duplicate s3_path {:?} in commit_compaction outputs",
                    output.s3_path
                )));
            }
            grouped
                .entry((table.to_proto() as i32, output.tier))
                .or_default()
                .push(pb::ManifestFile {
                    file_id: output.file_id,
                    table: table.to_proto() as i32,
                    source_id: String::new(),
                    start_seq: 0,
                    end_seq: 0,
                    dt: output.dt,
                    hr: output.hr,
                    s3_path: output.s3_path,
                    tier: output.tier,
                    key_version: output.key_version,
                    row_count: output.row_count,
                    byte_size: output.byte_size,
                    min_ts_ns: output.min_ts_ns,
                    max_ts_ns: output.max_ts_ns,
                    stats_json: output.stats_json,
                    committed_at_min_ms: output.committed_at_min_ms,
                    created_at_ms: output.created_at_ms,
                });
        }

        let mut new_manifests = Vec::with_capacity(grouped.len());
        let mut new_summaries = Vec::with_capacity(grouped.len());
        let mut written_paths = Vec::with_capacity(grouped.len());
        for ((table, tier), mut mfiles) in grouped {
            mfiles.sort_by(|a, b| {
                a.min_ts_ns
                    .cmp(&b.min_ts_ns)
                    .then_with(|| a.file_id.cmp(&b.file_id))
            });
            let manifest_id = uuidv7();
            let manifest = pb::CatalogManifest {
                format_version: CATALOG_FORMAT_VERSION,
                manifest_id: manifest_id.clone(),
                table,
                tier,
                files: mfiles,
            };
            let summary = summarize_manifest(&manifest)?;
            let path = catalog_manifest_path(tenant_id, dataset_id, &manifest_id)?;
            let key_version = match self.write_manifest(tenant_id, dataset_id, &manifest).await {
                Ok((_, key_version)) => key_version,
                Err(err) => {
                    self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                        .await;
                    return Err(err);
                }
            };
            written_paths.push(path);
            new_summaries.push(summary);
            new_manifests.push((manifest, key_version));
        }

        replaced_paths.sort();
        replaced_paths.dedup();
        let input_manifest_paths: Vec<String> = input_manifest_set
            .iter()
            .map(|id| catalog_manifest_path(tenant_id, dataset_id, id))
            .collect::<Result<_, _>>()?;

        let cas_res = self
            .cas_update_root(tenant_id, dataset_id, |current| {
                let Some(mut root) = current.cloned() else {
                    return Ok(CasDecision::Noop(false));
                };
                if root.purging {
                    return Err(purging_error(tenant_id, dataset_id));
                }
                // Rule 11: verify every replaced manifest_id is still live in current.bin.
                let present: BTreeSet<&str> = root
                    .manifests
                    .iter()
                    .map(|m| m.manifest_id.as_str())
                    .collect();
                if !input_manifest_set
                    .iter()
                    .all(|id| present.contains(id.as_str()))
                {
                    return Ok(CasDecision::Noop(false));
                }
                let elapsed_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                let gc_after_ms = req
                    .now_ms
                    .saturating_add(elapsed_ms)
                    .saturating_add(req.grace_ms);
                root.manifests
                    .retain(|m| !input_manifest_set.contains(&m.manifest_id));
                root.manifests.extend(new_summaries.clone());
                for s3_path in &input_manifest_paths {
                    root.gc_objects.push(pb::PendingGc {
                        s3_path: s3_path.clone(),
                        gc_after_ms,
                        // Unreplaced files may live on in the new manifest; replaced Parquet files are listed explicitly below.
                        delete_referenced_files: false,
                    });
                }
                for s3_path in &replaced_paths {
                    root.gc_objects.push(pb::PendingGc {
                        s3_path: s3_path.clone(),
                        gc_after_ms,
                        delete_referenced_files: false,
                    });
                }
                Ok(CasDecision::Commit {
                    new_root: root,
                    output: true,
                })
            })
            .await;

        match cas_res {
            Ok((_, true)) => {
                self.cache_manifests(tenant_id, dataset_id, new_manifests);
                Ok(true)
            }
            Ok((_, false)) => {
                self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                    .await;
                Ok(false)
            }
            Err(CasError::ConflictExhausted) => {
                self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                    .await;
                Err(CatalogError::Conflict(format!(
                    "exceeded {} CAS retries committing compaction",
                    self.config.max_cas_retries
                )))
            }
            Err(CasError::Fatal(err)) => {
                if !matches!(err, CatalogError::Unavailable(_)) {
                    self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &written_paths)
                        .await;
                }
                Err(err)
            }
        }
    }

    /// Merges small manifests of the same `(table, tier)` without rewriting Parquet files.
    ///
    /// Enqueues superseded manifest paths with `delete_referenced_files = false` so live Parquet
    /// objects are never deleted. Returns `Ok(None)` if any source manifest is no longer active.
    pub async fn compact_manifests(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        manifest_ids: Vec<String>,
        now_ms: i64,
        grace_ms: i64,
    ) -> Result<Option<pb::ManifestSummary>, CatalogError> {
        let started = crate::monotonic_now();
        validate_path_segment("tenant_id", tenant_id)?;
        validate_path_segment("dataset_id", dataset_id)?;
        if manifest_ids.len() < 2 {
            return Err(CatalogError::InvalidInput(
                "compact_manifests requires at least two manifest_ids".into(),
            ));
        }
        if grace_ms < 0 {
            return Err(CatalogError::InvalidInput(
                "grace_ms must be non-negative".into(),
            ));
        }
        let source_set: BTreeSet<String> = manifest_ids.into_iter().collect();
        if source_set.len() < 2 {
            return Err(CatalogError::InvalidInput(
                "compact_manifests requires at least two distinct manifest_ids".into(),
            ));
        }

        let Some((initial_root, _)) = self.load_root(tenant_id, dataset_id).await? else {
            return Ok(None);
        };
        if initial_root.purging {
            return Err(purging_error(tenant_id, dataset_id));
        }
        let active_summaries: BTreeMap<&str, &pb::ManifestSummary> = initial_root
            .manifests
            .iter()
            .map(|m| (m.manifest_id.as_str(), m))
            .collect();
        if !source_set
            .iter()
            .all(|id| active_summaries.contains_key(id.as_str()))
        {
            return Ok(None);
        }

        let mut table_tier: Option<(i32, u32)> = None;
        let mut merged_files = Vec::new();
        for manifest_id in &source_set {
            let summary = active_summaries[manifest_id.as_str()];
            let manifest = match self
                .load_manifest_for_summary(tenant_id, dataset_id, summary)
                .await
            {
                Ok(manifest) => manifest,
                Err(CatalogError::NotFound(_)) => return Ok(None),
                Err(err) => return Err(err),
            };
            match table_tier {
                None => table_tier = Some((manifest.table, manifest.tier)),
                Some(expected) if expected != (manifest.table, manifest.tier) => {
                    return Err(CatalogError::InvalidInput(
                        "compact_manifests requires all manifests to share table and tier".into(),
                    ));
                }
                Some(_) => {}
            }
            merged_files.extend(manifest.files.iter().cloned());
        }
        let (table, tier) = table_tier.expect("source_set has >= 2 items");
        merged_files.sort_by(|a, b| {
            a.min_ts_ns
                .cmp(&b.min_ts_ns)
                .then_with(|| a.file_id.cmp(&b.file_id))
        });

        let new_id = uuidv7();
        let merged = pb::CatalogManifest {
            format_version: CATALOG_FORMAT_VERSION,
            manifest_id: new_id.clone(),
            table,
            tier,
            files: merged_files,
        };
        let merged_summary = summarize_manifest(&merged)?;
        let merged_path = catalog_manifest_path(tenant_id, dataset_id, &new_id)?;
        let (_, merged_key_version) = self.write_manifest(tenant_id, dataset_id, &merged).await?;

        let old_manifest_paths: Vec<String> = source_set
            .iter()
            .map(|old_id| catalog_manifest_path(tenant_id, dataset_id, old_id))
            .collect::<Result<_, _>>()?;

        let cas_res = self
            .cas_update_root(tenant_id, dataset_id, |current| {
                let Some(mut root) = current.cloned() else {
                    return Ok(CasDecision::Noop(None));
                };
                if root.purging {
                    return Err(purging_error(tenant_id, dataset_id));
                }
                // Rule 11: verify every source manifest is still live.
                let present: BTreeSet<&str> = root
                    .manifests
                    .iter()
                    .map(|m| m.manifest_id.as_str())
                    .collect();
                if !source_set.iter().all(|id| present.contains(id.as_str())) {
                    return Ok(CasDecision::Noop(None));
                }
                let elapsed_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                let gc_after_ms = now_ms.saturating_add(elapsed_ms).saturating_add(grace_ms);
                root.manifests
                    .retain(|m| !source_set.contains(&m.manifest_id));
                root.manifests.push(merged_summary.clone());
                for s3_path in &old_manifest_paths {
                    root.gc_objects.push(pb::PendingGc {
                        s3_path: s3_path.clone(),
                        gc_after_ms,
                        delete_referenced_files: false,
                    });
                }
                Ok(CasDecision::Commit {
                    new_root: root,
                    output: Some(merged_summary.clone()),
                })
            })
            .await;

        match cas_res {
            Ok((_, Some(summary))) => {
                self.cache_manifests(tenant_id, dataset_id, vec![(merged, merged_key_version)]);
                Ok(Some(summary))
            }
            Ok((_, None)) => {
                self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &[merged_path])
                    .await;
                Ok(None)
            }
            Err(CasError::ConflictExhausted) => {
                self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &[merged_path])
                    .await;
                Err(CatalogError::Conflict(format!(
                    "exceeded {} CAS retries compacting manifests",
                    self.config.max_cas_retries
                )))
            }
            Err(CasError::Fatal(err)) => {
                if !matches!(err, CatalogError::Unavailable(_)) {
                    self.cleanup_unreferenced_orphans(tenant_id, dataset_id, &[merged_path])
                        .await;
                }
                Err(err)
            }
        }
    }

    /// Expires whole manifests with `max_ts_ns < cutoff_ns`, scheduling delayed deletion (Rule 12).
    pub async fn expire_retention(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        cutoff_ns: i64,
        now_ms: i64,
        grace_ms: i64,
    ) -> Result<Vec<String>, CatalogError> {
        let started = crate::monotonic_now();
        validate_path_segment("tenant_id", tenant_id)?;
        validate_path_segment("dataset_id", dataset_id)?;
        if grace_ms < 0 {
            return Err(CatalogError::InvalidInput(
                "grace_ms must be non-negative".into(),
            ));
        }

        let cas_res = self
            .cas_update_root(tenant_id, dataset_id, |current| {
                let Some(mut root) = current.cloned() else {
                    return Ok(CasDecision::Noop(Vec::new()));
                };
                if root.purging {
                    return Err(purging_error(tenant_id, dataset_id));
                }
                let mut expired = Vec::new();
                let mut kept = Vec::with_capacity(root.manifests.len());
                for summary in root.manifests {
                    if summary.max_ts_ns < cutoff_ns {
                        expired.push(summary);
                    } else {
                        kept.push(summary);
                    }
                }
                if expired.is_empty() {
                    return Ok(CasDecision::Noop(Vec::new()));
                }
                let elapsed_ms = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                let gc_after_ms = now_ms.saturating_add(elapsed_ms).saturating_add(grace_ms);
                let mut expired_ids = Vec::with_capacity(expired.len());
                for summary in expired {
                    let path = catalog_manifest_path(tenant_id, dataset_id, &summary.manifest_id)?;
                    root.gc_objects.push(pb::PendingGc {
                        s3_path: path,
                        gc_after_ms,
                        delete_referenced_files: true,
                    });
                    expired_ids.push(summary.manifest_id);
                }
                root.manifests = kept;
                Ok(CasDecision::Commit {
                    new_root: root,
                    output: expired_ids,
                })
            })
            .await;

        match cas_res {
            Ok((_, expired_ids)) => Ok(expired_ids),
            Err(CasError::ConflictExhausted) => Err(CatalogError::Conflict(format!(
                "exceeded {} CAS retries expiring retention",
                self.config.max_cas_retries
            ))),
            Err(CasError::Fatal(err)) => Err(err),
        }
    }

    /// Executes due `gc_objects` entries (`gc_after_ms <= now_ms`).
    ///
    /// For entries with `delete_referenced_files = true`, decrypts the manifest and deletes every
    /// referenced Parquet file *before* deleting the manifest object itself. All deletes are
    /// idempotent on 404.
    pub async fn run_gc(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        now_ms: i64,
    ) -> Result<GcReport, CatalogError> {
        let Some((root, _)) = self.load_root(tenant_id, dataset_id).await? else {
            return Ok(GcReport::default());
        };
        if root.purging {
            return Err(purging_error(tenant_id, dataset_id));
        }
        let due: Vec<pb::PendingGc> = root
            .gc_objects
            .into_iter()
            .filter(|entry| entry.gc_after_ms <= now_ms)
            .collect();
        if due.is_empty() {
            return Ok(GcReport::default());
        }

        let mut report = GcReport::default();
        let mut completed: BTreeSet<(String, i64, bool)> = BTreeSet::new();

        for entry in due {
            if entry.delete_referenced_files {
                let manifest_id = manifest_id_from_path(tenant_id, dataset_id, &entry.s3_path)?;
                match self.store.get_if_none_match(&entry.s3_path, None).await? {
                    CatalogGet::Found { bytes, .. } => {
                        let (manifest, _) = self
                            .decrypt_manifest(tenant_id, dataset_id, manifest_id, &bytes)
                            .await?;
                        // Defensively validate every path before issuing any delete.
                        for file in &manifest.files {
                            validate_data_path(tenant_id, dataset_id, &file.s3_path)?;
                        }
                        // Delete all referenced Parquet objects BEFORE deleting the manifest itself.
                        for file in &manifest.files {
                            self.store.delete(&file.s3_path).await?;
                            report.deleted_parquet_objects += 1;
                        }
                        self.store.delete(&entry.s3_path).await?;
                        report.deleted_manifest_objects += 1;
                    }
                    CatalogGet::NotFound | CatalogGet::NotModified => {
                        // Already deleted on a prior run; keep idempotent.
                    }
                }
                self.evict_manifest(tenant_id, dataset_id, manifest_id);
            } else {
                let is_manifest = manifest_id_from_path(tenant_id, dataset_id, &entry.s3_path);
                if is_manifest.is_err() {
                    validate_data_path(tenant_id, dataset_id, &entry.s3_path)?;
                }
                self.store.delete(&entry.s3_path).await?;
                if let Ok(manifest_id) = is_manifest {
                    self.evict_manifest(tenant_id, dataset_id, manifest_id);
                    report.deleted_manifest_objects += 1;
                } else {
                    report.deleted_parquet_objects += 1;
                }
            }
            completed.insert((
                entry.s3_path,
                entry.gc_after_ms,
                entry.delete_referenced_files,
            ));
        }

        let cas_res = self
            .cas_update_root(tenant_id, dataset_id, |current| {
                let Some(mut root) = current.cloned() else {
                    return Ok(CasDecision::Noop(0u64));
                };
                if root.purging {
                    return Err(purging_error(tenant_id, dataset_id));
                }
                let before = root.gc_objects.len();
                root.gc_objects.retain(|item| {
                    !completed.contains(&(
                        item.s3_path.clone(),
                        item.gc_after_ms,
                        item.delete_referenced_files,
                    ))
                });
                let removed = (before - root.gc_objects.len()) as u64;
                if removed == 0 {
                    return Ok(CasDecision::Noop(0));
                }
                Ok(CasDecision::Commit {
                    new_root: root,
                    output: removed,
                })
            })
            .await;

        match cas_res {
            Ok((_, removed)) => {
                report.removed_entries = removed;
                Ok(report)
            }
            Err(CasError::ConflictExhausted) => Err(CatalogError::Conflict(format!(
                "exceeded {} CAS retries confirming GC",
                self.config.max_cas_retries
            ))),
            Err(CasError::Fatal(err)) => Err(err),
        }
    }

    /// Atomically fences a dataset against further mutations by setting `CatalogRoot.purging = true`.
    ///
    /// Creates a tombstone root if absent, updates via ETag CAS if present, and is idempotent when
    /// already marked purging.
    pub async fn mark_purging(
        &self,
        tenant_id: &str,
        dataset_id: &str,
    ) -> Result<(), CatalogError> {
        validate_path_segment("tenant_id", tenant_id)?;
        validate_path_segment("dataset_id", dataset_id)?;
        let cas_res = self
            .cas_update_root(tenant_id, dataset_id, |current| {
                if current.is_some_and(|r| r.purging) {
                    return Ok(CasDecision::Noop(()));
                }
                let mut root = current.cloned().unwrap_or_else(empty_root);
                root.purging = true;
                Ok(CasDecision::Commit {
                    new_root: root,
                    output: (),
                })
            })
            .await;
        match cas_res {
            Ok(_) => Ok(()),
            Err(CasError::ConflictExhausted) => Err(CatalogError::Conflict(format!(
                "exceeded {} CAS retries marking dataset purging",
                self.config.max_cas_retries
            ))),
            Err(CasError::Fatal(err)) => Err(err),
        }
    }

    /// Fences the dataset, deletes every object under `{tenant_id}/{dataset_id}/`, and clears caches.
    ///
    /// Callers must quiesce or drain writers (or revoke dataset keys) before calling `purge_dataset`
    /// so the prefix settles. The final `current.bin` tombstone is deleted only after a listing
    /// pass observes no remaining non-root objects; otherwise it is preserved and
    /// [`CatalogError::Unavailable`] is returned so the caller can retry.
    pub async fn purge_dataset(
        &self,
        tenant_id: &str,
        dataset_id: &str,
    ) -> Result<u64, CatalogError> {
        let prefix = dataset_prefix(tenant_id, dataset_id)?;
        let root_path = catalog_root_path(tenant_id, dataset_id)?;
        self.mark_purging(tenant_id, dataset_id).await?;

        let mut deleted = 0u64;
        let mut saw_root = false;
        let mut empty_confirmed = false;
        // Loop up to 4 passes to remove objects that were in-flight before `mark_purging` landed.
        for _ in 0..4 {
            let keys = self.store.list_prefix(&prefix).await?;
            let mut non_root_found = false;
            // Delete data and child manifests before `current.bin`.
            for key in keys {
                if key == root_path {
                    saw_root = true;
                    continue;
                }
                non_root_found = true;
                self.store.delete(&key).await?;
                deleted += 1;
            }
            if !non_root_found {
                empty_confirmed = true;
                break;
            }
        }
        if !empty_confirmed {
            return Err(CatalogError::Unavailable(
                "dataset prefix still receiving objects during purge; retry after writers drain"
                    .into(),
            ));
        }
        if saw_root {
            self.store.delete(&root_path).await?;
            deleted += 1;
        }
        self.evict_dataset(tenant_id, dataset_id);
        Ok(deleted)
    }

    async fn check_key_active(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        version: KeyVersion,
    ) -> Result<(), CatalogError> {
        match self.keys.resolve(dataset_id, Some(version), 0).await {
            Ok(_) => Ok(()),
            Err(err) => {
                if matches!(err, CryptoError::Revoked { .. }) {
                    self.evict_dataset(tenant_id, dataset_id);
                }
                Err(err.into())
            }
        }
    }

    async fn resolve_key_evicting(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        version: Option<KeyVersion>,
    ) -> Result<(KeyVersion, Arc<crate::crypto::Dek>), CatalogError> {
        match self.keys.resolve(dataset_id, version, 0).await {
            Ok(resolved) => Ok(resolved),
            Err(err) => {
                if matches!(err, CryptoError::Revoked { .. }) {
                    self.evict_dataset(tenant_id, dataset_id);
                }
                Err(err.into())
            }
        }
    }

    async fn load_root(
        &self,
        tenant_id: &str,
        dataset_id: &str,
    ) -> Result<Option<(pb::CatalogRoot, String)>, CatalogError> {
        let path = catalog_root_path(tenant_id, dataset_id)?;
        let cache_key = (tenant_id.to_owned(), dataset_id.to_owned());
        let cached = self
            .root_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&cache_key)
            .cloned();
        let if_none_match = cached.as_ref().map(|c| c.etag.as_str());
        match self.store.get_if_none_match(&path, if_none_match).await? {
            CatalogGet::NotModified => {
                let Some(entry) = cached else {
                    return Err(CatalogError::Unavailable(format!(
                        "unexpected NotModified without cached ETag for {path}"
                    )));
                };
                self.check_key_active(tenant_id, dataset_id, entry.key_version)
                    .await?;
                Ok(Some((entry.root, entry.etag)))
            }
            CatalogGet::NotFound => {
                self.root_cache
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .pop(&cache_key);
                Ok(None)
            }
            CatalogGet::Found { bytes, etag } => {
                let (root, key_version) = self.decrypt_root(tenant_id, dataset_id, &bytes).await?;
                self.root_cache
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .put(
                        cache_key,
                        CachedRoot {
                            etag: etag.clone(),
                            key_version,
                            root: root.clone(),
                        },
                    );
                Ok(Some((root, etag)))
            }
        }
    }

    async fn load_manifest_for_summary(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        summary: &pb::ManifestSummary,
    ) -> Result<Arc<pb::CatalogManifest>, CatalogError> {
        let manifest = self
            .load_manifest(tenant_id, dataset_id, &summary.manifest_id)
            .await?;
        if manifest.table != summary.table || manifest.tier != summary.tier {
            return Err(CatalogError::Corruption(format!(
                "manifest {} metadata ({}, tier {}) disagrees with summary ({}, tier {})",
                summary.manifest_id, manifest.table, manifest.tier, summary.table, summary.tier
            )));
        }
        Ok(manifest)
    }

    async fn load_manifest(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        manifest_id: &str,
    ) -> Result<Arc<pb::CatalogManifest>, CatalogError> {
        let cache_key = (
            tenant_id.to_owned(),
            dataset_id.to_owned(),
            manifest_id.to_owned(),
        );
        let hit = self
            .manifest_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&cache_key)
            .cloned();
        if let Some(entry) = hit {
            self.check_key_active(tenant_id, dataset_id, entry.key_version)
                .await?;
            return Ok(entry.manifest);
        }
        let path = catalog_manifest_path(tenant_id, dataset_id, manifest_id)?;
        let CatalogGet::Found { bytes, .. } = self.store.get_if_none_match(&path, None).await?
        else {
            return Err(CatalogError::NotFound(path));
        };
        let (manifest, key_version) = self
            .decrypt_manifest(tenant_id, dataset_id, manifest_id, &bytes)
            .await?;
        let manifest = Arc::new(manifest);
        self.manifest_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .put(
                cache_key,
                CachedManifest {
                    key_version,
                    manifest: Arc::clone(&manifest),
                },
            );
        Ok(manifest)
    }

    async fn write_manifest(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        manifest: &pb::CatalogManifest,
    ) -> Result<(String, KeyVersion), CatalogError> {
        let path = catalog_manifest_path(tenant_id, dataset_id, &manifest.manifest_id)?;
        let (key_version, dek) = self
            .resolve_key_evicting(tenant_id, dataset_id, None)
            .await?;
        let plaintext = manifest.encode_to_vec();
        let ciphertext = encrypt_catalog_object(
            &dek,
            tenant_id,
            dataset_id,
            CATALOG_MANIFEST_KIND,
            &manifest.manifest_id,
            key_version,
            &plaintext,
        )?;
        let etag = self
            .store
            .put_if(&path, Bytes::from(ciphertext), CatalogPutMode::Create)
            .await?;
        Ok((etag, key_version))
    }

    async fn decrypt_root(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        ciphertext: &[u8],
    ) -> Result<(pb::CatalogRoot, KeyVersion), CatalogError> {
        let version = aead::peek_key_version(ciphertext)?;
        let (_, dek) = self
            .resolve_key_evicting(tenant_id, dataset_id, Some(version))
            .await?;
        let (_, plaintext) = decrypt_catalog_object(
            &dek,
            tenant_id,
            dataset_id,
            CATALOG_ROOT_KIND,
            CATALOG_ROOT_OBJECT_ID,
            ciphertext,
        )?;
        let root = pb::CatalogRoot::decode(plaintext.as_slice())
            .map_err(|err| CatalogError::Corruption(format!("decode CatalogRoot: {err}")))?;
        if root.format_version != CATALOG_FORMAT_VERSION {
            return Err(CatalogError::Corruption(format!(
                "unsupported CatalogRoot format_version {}",
                root.format_version
            )));
        }
        Ok((root, version))
    }

    async fn decrypt_manifest(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        manifest_id: &str,
        ciphertext: &[u8],
    ) -> Result<(pb::CatalogManifest, KeyVersion), CatalogError> {
        let version = aead::peek_key_version(ciphertext)?;
        let (_, dek) = self
            .resolve_key_evicting(tenant_id, dataset_id, Some(version))
            .await?;
        let (_, plaintext) = decrypt_catalog_object(
            &dek,
            tenant_id,
            dataset_id,
            CATALOG_MANIFEST_KIND,
            manifest_id,
            ciphertext,
        )?;
        let manifest = pb::CatalogManifest::decode(plaintext.as_slice())
            .map_err(|err| CatalogError::Corruption(format!("decode CatalogManifest: {err}")))?;
        if manifest.format_version != CATALOG_FORMAT_VERSION {
            return Err(CatalogError::Corruption(format!(
                "unsupported CatalogManifest format_version {}",
                manifest.format_version
            )));
        }
        if manifest.manifest_id != manifest_id {
            return Err(CatalogError::Corruption(format!(
                "CatalogManifest id mismatch: expected {manifest_id}, got {}",
                manifest.manifest_id
            )));
        }
        Ok((manifest, version))
    }

    async fn cas_update_root<T>(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        mutator: impl FnMut(Option<&pb::CatalogRoot>) -> Result<CasDecision<T>, CatalogError>,
    ) -> Result<(Option<pb::CatalogRoot>, T), CasError> {
        let mut remaining = self.config.max_cas_retries.max(1);
        self.cas_update_root_with_budget(tenant_id, dataset_id, &mut remaining, mutator)
            .await
    }

    async fn cas_update_root_with_budget<T>(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        attempts_left: &mut usize,
        mut mutator: impl FnMut(Option<&pb::CatalogRoot>) -> Result<CasDecision<T>, CatalogError>,
    ) -> Result<(Option<pb::CatalogRoot>, T), CasError> {
        let path =
            catalog_root_path(tenant_id, dataset_id).map_err(|s| CasError::Fatal(s.into()))?;
        let cache_key = (tenant_id.to_owned(), dataset_id.to_owned());

        while *attempts_left > 0 {
            *attempts_left -= 1;
            let loaded = self
                .load_root(tenant_id, dataset_id)
                .await
                .map_err(CasError::Fatal)?;
            let current_root = loaded.as_ref().map(|(r, _)| r);
            let mode = match loaded.as_ref() {
                Some((_, etag)) => CatalogPutMode::Update(etag.clone()),
                None => CatalogPutMode::Create,
            };
            let decision = mutator(current_root).map_err(CasError::Fatal)?;
            let (mut new_root, output) = match decision {
                CasDecision::Noop(output) => return Ok((current_root.cloned(), output)),
                CasDecision::Commit { new_root, output } => (new_root, output),
            };
            // Rules 8 & 9: watermarks must never shrink across any root mutation.
            if let Some(prev) = current_root {
                for (src, &prev_wm) in &prev.watermarks {
                    let next_wm = new_root.watermarks.get(src).copied().unwrap_or(0);
                    if next_wm < prev_wm {
                        return Err(CasError::Fatal(CatalogError::Corruption(format!(
                            "watermark for source {src} regressed from {prev_wm} to {next_wm}"
                        ))));
                    }
                }
            }
            new_root.format_version = CATALOG_FORMAT_VERSION;
            new_root.generation = current_root.map_or(1, |r| r.generation.saturating_add(1));
            new_root.updated_at_ms = wall_ms();

            let (key_version, dek) = self
                .resolve_key_evicting(tenant_id, dataset_id, None)
                .await
                .map_err(CasError::Fatal)?;
            let plaintext = new_root.encode_to_vec();
            let ciphertext = encrypt_catalog_object(
                &dek,
                tenant_id,
                dataset_id,
                CATALOG_ROOT_KIND,
                CATALOG_ROOT_OBJECT_ID,
                key_version,
                &plaintext,
            )
            .map_err(|e| CasError::Fatal(e.into()))?;

            match self
                .store
                .put_if(&path, Bytes::from(ciphertext), mode)
                .await
            {
                Ok(new_etag) => {
                    self.root_cache
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .put(
                            cache_key,
                            CachedRoot {
                                etag: new_etag,
                                key_version,
                                root: new_root.clone(),
                            },
                        );
                    return Ok((Some(new_root), output));
                }
                Err(CatalogError::Conflict(_)) => {
                    self.root_cache
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .pop(&cache_key);
                }
                Err(err) => return Err(CasError::Fatal(err)),
            }
        }
        Err(CasError::ConflictExhausted)
    }

    async fn check_live_duplicates(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        root: &pb::CatalogRoot,
        incoming_ids: &BTreeSet<String>,
        incoming_paths: &BTreeSet<String>,
        checked_manifests: &mut BTreeSet<String>,
    ) -> Result<(), CatalogError> {
        for summary in &root.manifests {
            if checked_manifests.contains(&summary.manifest_id) {
                continue;
            }
            let manifest = self
                .load_manifest_for_summary(tenant_id, dataset_id, summary)
                .await?;
            for file in &manifest.files {
                if incoming_ids.contains(&file.file_id) {
                    return Err(CatalogError::InvalidInput(format!(
                        "duplicate file_id {} already exists in live manifest {}",
                        file.file_id, summary.manifest_id
                    )));
                }
                if incoming_paths.contains(&file.s3_path) {
                    return Err(CatalogError::InvalidInput(format!(
                        "duplicate s3_path {:?} already exists in live manifest {}",
                        file.s3_path, summary.manifest_id
                    )));
                }
            }
            checked_manifests.insert(summary.manifest_id.clone());
        }
        Ok(())
    }

    async fn cleanup_unreferenced_orphans(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        written_paths: &[String],
    ) {
        if written_paths.is_empty() {
            return;
        }
        let cache_key = (tenant_id.to_owned(), dataset_id.to_owned());
        self.root_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop(&cache_key);
        let loaded = match self.load_root(tenant_id, dataset_id).await {
            Ok(loaded) => loaded,
            Err(err) => {
                tracing::warn!(
                    tenant_id,
                    dataset_id,
                    %err,
                    "skipping orphan manifest cleanup because root reload failed"
                );
                return;
            }
        };
        let mut referenced = BTreeSet::new();
        if let Some((root, _)) = loaded {
            for summary in &root.manifests {
                if let Ok(path) = catalog_manifest_path(tenant_id, dataset_id, &summary.manifest_id)
                {
                    referenced.insert(path);
                }
            }
            for gc in &root.gc_objects {
                referenced.insert(gc.s3_path.clone());
            }
        }
        for path in written_paths {
            if referenced.contains(path) {
                continue;
            }
            if let Err(err) = self.store.delete(path).await {
                tracing::warn!(%path, %err, "failed to delete uncommitted orphan child manifest");
            }
        }
    }

    fn cache_manifests(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        manifests: Vec<(pb::CatalogManifest, KeyVersion)>,
    ) {
        let mut cache = self
            .manifest_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (manifest, key_version) in manifests {
            let key = (
                tenant_id.to_owned(),
                dataset_id.to_owned(),
                manifest.manifest_id.clone(),
            );
            cache.put(
                key,
                CachedManifest {
                    key_version,
                    manifest: Arc::new(manifest),
                },
            );
        }
    }

    fn evict_manifest(&self, tenant_id: &str, dataset_id: &str, manifest_id: &str) {
        self.manifest_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop(&(
                tenant_id.to_owned(),
                dataset_id.to_owned(),
                manifest_id.to_owned(),
            ));
    }

    fn evict_dataset(&self, tenant_id: &str, dataset_id: &str) {
        self.root_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop(&(tenant_id.to_owned(), dataset_id.to_owned()));
        let mut cache = self
            .manifest_cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let keys_to_remove: Vec<_> = cache
            .iter()
            .filter_map(|((t, d, m), _)| {
                if t == tenant_id && d == dataset_id {
                    Some((t.clone(), d.clone(), m.clone()))
                } else {
                    None
                }
            })
            .collect();
        for key in keys_to_remove {
            cache.pop(&key);
        }
    }
}

fn purging_error(tenant_id: &str, dataset_id: &str) -> CatalogError {
    CatalogError::Purging(format!("dataset {tenant_id}/{dataset_id} is purging"))
}

fn empty_root() -> pb::CatalogRoot {
    pb::CatalogRoot {
        format_version: CATALOG_FORMAT_VERSION,
        generation: 0,
        watermarks: BTreeMap::new(),
        manifests: Vec::new(),
        gc_objects: Vec::new(),
        updated_at_ms: 0,
        purging: false,
    }
}

fn validate_manifest_file_input(
    tenant_id: &str,
    dataset_id: &str,
    input: &pb::ManifestFileInput,
) -> Result<(), CatalogError> {
    validate_path_segment("file_id", &input.file_id)?;
    validate_data_path(tenant_id, dataset_id, &input.s3_path)?;
    if input.key_version == 0 {
        return Err(CatalogError::InvalidInput(
            "manifest file key_version must be >= 1".into(),
        ));
    }
    if input.hr > 23 {
        return Err(CatalogError::InvalidInput(format!(
            "invalid hour partition {}",
            input.hr
        )));
    }
    if input.min_ts_ns > input.max_ts_ns {
        return Err(CatalogError::InvalidInput(
            "manifest file min_ts_ns must be <= max_ts_ns".into(),
        ));
    }
    let stats = FileStats::from_json(&input.stats_json)
        .map_err(|s| CatalogError::InvalidInput(s.message().to_owned()))?;
    if stats.min_ts_ns > stats.max_ts_ns {
        return Err(CatalogError::InvalidInput(
            "file stats min_ts_ns must be <= max_ts_ns".into(),
        ));
    }
    for (label, lo, hi) in [
        (
            "service",
            stats.min_service.as_deref(),
            stats.max_service.as_deref(),
        ),
        (
            "index_key",
            stats.min_index_key.as_deref(),
            stats.max_index_key.as_deref(),
        ),
        (
            "trace_id",
            stats.min_trace_id.as_deref(),
            stats.max_trace_id.as_deref(),
        ),
    ] {
        match (lo, hi) {
            (Some(min), Some(max)) if min > max => {
                return Err(CatalogError::InvalidInput(format!(
                    "file stats min_{label} must be <= max_{label}"
                )));
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(CatalogError::InvalidInput(format!(
                    "file stats min_{label} and max_{label} must both be present or both absent"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

fn summarize_manifest(manifest: &pb::CatalogManifest) -> Result<pb::ManifestSummary, CatalogError> {
    let first = manifest
        .files
        .first()
        .ok_or_else(|| CatalogError::InvalidInput("cannot summarize empty manifest".into()))?;
    let mut total_bytes = 0u64;
    let mut min_ts_ns = first.min_ts_ns;
    let mut max_ts_ns = first.max_ts_ns;
    let mut min_dt = first.dt.as_str();
    let mut max_dt = first.dt.as_str();
    for file in &manifest.files {
        total_bytes = total_bytes.saturating_add(file.byte_size);
        min_ts_ns = min_ts_ns.min(file.min_ts_ns);
        max_ts_ns = max_ts_ns.max(file.max_ts_ns);
        if file.dt.as_str() < min_dt {
            min_dt = file.dt.as_str();
        }
        if file.dt.as_str() > max_dt {
            max_dt = file.dt.as_str();
        }
    }
    Ok(pb::ManifestSummary {
        manifest_id: manifest.manifest_id.clone(),
        table: manifest.table,
        tier: manifest.tier,
        file_count: manifest.files.len() as u64,
        total_bytes,
        min_ts_ns,
        max_ts_ns,
        min_dt: min_dt.to_owned(),
        max_dt: max_dt.to_owned(),
    })
}

fn range_contains(min: Option<&str>, max: Option<&str>, value: &str) -> bool {
    match (min, max) {
        (Some(lo), Some(hi)) => value >= lo && value <= hi,
        _ => false,
    }
}

fn stats_match_filters(stats: &FileStats, req: &QueryPlanRequest) -> bool {
    if let Some(service) = req.service_name.as_deref()
        && !range_contains(
            stats.min_service.as_deref(),
            stats.max_service.as_deref(),
            service,
        )
    {
        return false;
    }
    if let Some(index_key) = req.index_key.as_deref()
        && !range_contains(
            stats.min_index_key.as_deref(),
            stats.max_index_key.as_deref(),
            index_key,
        )
    {
        return false;
    }
    if let Some(trace_id) = req.trace_id.as_deref()
        && !range_contains(
            stats.min_trace_id.as_deref(),
            stats.max_trace_id.as_deref(),
            trace_id,
        )
    {
        return false;
    }
    true
}

/// Selects up to `target_bytes` of undersized files, treating `target_bytes` as a soft limit until
/// `min_files` inputs are selected (up to `min_files * target_bytes`).
fn take_compaction_batch(
    inputs: Vec<(String, pb::CompactFileInput)>,
    target_bytes: u64,
    min_files: usize,
) -> Vec<(String, pb::CompactFileInput)> {
    let eligible: Vec<_> = inputs
        .into_iter()
        .filter(|(_, file)| file.byte_size < target_bytes)
        .collect();
    if eligible.len() < min_files {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut bytes = 0u64;
    for entry in eligible {
        if out.len() >= min_files && bytes.saturating_add(entry.1.byte_size) > target_bytes {
            break;
        }
        bytes = bytes.saturating_add(entry.1.byte_size);
        out.push(entry);
    }
    out
}
