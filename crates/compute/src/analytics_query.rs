//! Ephemeral DuckDB `AnalyticsQuery` gRPC service for regional `Query` and `Compact` RPCs (#232 / A-05).
//!
//! Each query runs in an isolated, locked-down ephemeral DuckDB CLI subprocess (or [`InMemoryQueryEngine`]
//! in tests and `madsim`) over presigned object-store URLs with per-`key_version` Parquet Modular
//! Encryption keys piped strictly over stdin and zeroized immediately after write.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Bytes;
use bedrock_lib::admin::Admin;
use bedrock_lib::analytics::pb::analytics_query_server::AnalyticsQuery;
use bedrock_lib::analytics::pb::{
    CompactReply, CompactRequest, ManifestFile, ManifestFileInput, QueryReply, QueryRequest,
};
use bedrock_lib::analytics::{
    AnalyticsDataset, AnalyticsMetrics, CatalogError, EventRow, LogRow, MetricRow,
    QueryPlanRequest, RowBatch, S3Catalog, SpanRow, TableKind, object_path, read_encrypted_parquet,
    write_encrypted_parquet,
};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::analytics::{AnalyticsKeyResolver, derive_parquet_key};
use bedrock_lib::crypto::cache::DekCache;
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::{CryptoError, DerivedKey, KeyVersion, RegionKeyProviders};
use bedrock_lib::datasets::capabilities::{ANALYTICS, COMPUTE, GATEWAY};
use bedrock_lib::node::{ConfigError, Location};
use bedrock_lib::s3::S3Config;
use bedrock_lib::transport::Caller;
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

const MAX_SQL_BYTES: usize = 32 * 1024;
const MAX_QUERY_FILES: usize = 4096;
const MAX_COMPACTION_FILES: usize = 1024;
const DEFAULT_MAX_CONCURRENT_QUERIES: usize = 8;
const DEFAULT_MAX_CONCURRENT_COMPACTIONS: usize = 4;
const DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_DUCKDB_MEMORY_LIMIT: &str = "512MB";
const DEFAULT_DUCKDB_THREADS: u32 = 2;
const DEFAULT_PRESIGN_TTL_SECS: u64 = 120;
const DEFAULT_MAX_ROWS_CAP: u32 = 10_000;
const DEFAULT_MAX_COMPACTION_BYTES: u64 = 256 * 1024 * 1024;

#[cfg(all(unix, not(madsim)))]
const MAX_DUCKDB_STDOUT_BYTES: usize = 64 * 1024 * 1024;
#[cfg(all(unix, not(madsim)))]
const MAX_DUCKDB_STDERR_BYTES: usize = 64 * 1024;

const FORBIDDEN_SQL_PREFIXES: &[&str] = &[
    "READ_",
    "PARQUET_",
    "DUCKDB_",
    "PRAGMA_",
    "SQLITE_",
    "POSTGRES_",
    "MYSQL_",
    "SNIFF_",
    "ICEBERG_",
    "DELTA_",
    "AZURE_",
    "GCS_",
    "HTTP_",
    "S3_",
];

const FORBIDDEN_SQL_SUFFIXES: &[&str] = &["_SCAN"];

const FORBIDDEN_SQL_TOKENS: &[&str] = &[
    "PRAGMA",
    "COPY",
    "ATTACH",
    "DETACH",
    "INSTALL",
    "LOAD",
    "LOAD_EXTENSION",
    "SET",
    "RESET",
    "CALL",
    "CREATE",
    "ALTER",
    "DROP",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "TRUNCATE",
    "EXPORT",
    "IMPORT",
    "CHECKPOINT",
    "VACUUM",
    "GLOB",
    "QUERY",
    "QUERY_TABLE",
    "CURRENT_SETTING",
    "GETENV",
    "WHICH_SECRET",
    "EXECUTE",
    "PREPARE",
    "DESCRIBE",
    "SUMMARIZE",
    "SHOW",
    "PIVOT",
    "UNPIVOT",
    "EXPLAIN",
    "ST_READ",
    "JSON_EXECUTE_SERIALIZED_SQL",
    "JSON_SERIALIZE_SQL",
];

const ALLOWED_TABLE_FUNCTIONS: &[&str] = &["UNNEST", "RANGE", "GENERATE_SERIES"];

fn is_forbidden_sql_token(upper: &str) -> bool {
    FORBIDDEN_SQL_TOKENS.contains(&upper)
        || FORBIDDEN_SQL_PREFIXES.iter().any(|p| upper.starts_with(p))
        || FORBIDDEN_SQL_SUFFIXES.iter().any(|s| upper.ends_with(s))
}

fn default_max_concurrent_queries() -> usize {
    DEFAULT_MAX_CONCURRENT_QUERIES
}
fn default_max_concurrent_compactions() -> usize {
    DEFAULT_MAX_CONCURRENT_COMPACTIONS
}
fn default_query_timeout_ms() -> u64 {
    DEFAULT_QUERY_TIMEOUT_MS
}
fn default_duckdb_memory_limit() -> String {
    DEFAULT_DUCKDB_MEMORY_LIMIT.to_owned()
}
fn default_duckdb_threads() -> u32 {
    DEFAULT_DUCKDB_THREADS
}
fn default_presign_ttl_secs() -> u64 {
    DEFAULT_PRESIGN_TTL_SECS
}
fn default_max_rows_cap() -> u32 {
    DEFAULT_MAX_ROWS_CAP
}
fn default_max_compaction_bytes() -> u64 {
    DEFAULT_MAX_COMPACTION_BYTES
}

/// Configuration for the optional regional `AnalyticsQuery` gRPC service on `bedrock-compute`.
#[derive(Clone, Deserialize)]
pub struct AnalyticsQueryConfig {
    /// Path to the DuckDB CLI binary; defaults to `"duckdb"` on `PATH` when unset.
    #[serde(default)]
    pub duckdb_bin: Option<String>,
    /// Optional read-only directory containing pre-installed DuckDB extensions (e.g., `httpfs`).
    #[serde(default)]
    pub duckdb_extension_dir: Option<String>,
    /// Regional analytics bucket S3 credentials (secrets redacted in `Debug`).
    #[serde(default)]
    pub s3: Option<S3Config>,
    /// Dedicated concurrency limit for `Query` RPCs (separate from Workers and DOs).
    #[serde(default = "default_max_concurrent_queries")]
    pub max_concurrent_queries: usize,
    /// Dedicated concurrency limit for `Compact` RPCs.
    #[serde(default = "default_max_concurrent_compactions")]
    pub max_concurrent_compactions: usize,
    #[serde(default = "default_query_timeout_ms")]
    pub query_timeout_ms: u64,
    #[serde(default = "default_duckdb_memory_limit")]
    pub duckdb_memory_limit: String,
    #[serde(default = "default_duckdb_threads")]
    pub duckdb_threads: u32,
    #[serde(default = "default_presign_ttl_secs")]
    pub presign_ttl_secs: u64,
    #[serde(default = "default_max_rows_cap")]
    pub max_rows_cap: u32,
    #[serde(default = "default_max_compaction_bytes")]
    pub max_compaction_bytes: u64,
}

impl Default for AnalyticsQueryConfig {
    fn default() -> Self {
        Self {
            duckdb_bin: None,
            duckdb_extension_dir: None,
            s3: None,
            max_concurrent_queries: DEFAULT_MAX_CONCURRENT_QUERIES,
            max_concurrent_compactions: DEFAULT_MAX_CONCURRENT_COMPACTIONS,
            query_timeout_ms: DEFAULT_QUERY_TIMEOUT_MS,
            duckdb_memory_limit: DEFAULT_DUCKDB_MEMORY_LIMIT.to_owned(),
            duckdb_threads: DEFAULT_DUCKDB_THREADS,
            presign_ttl_secs: DEFAULT_PRESIGN_TTL_SECS,
            max_rows_cap: DEFAULT_MAX_ROWS_CAP,
            max_compaction_bytes: DEFAULT_MAX_COMPACTION_BYTES,
        }
    }
}

impl fmt::Debug for AnalyticsQueryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnalyticsQueryConfig")
            .field("duckdb_bin", &self.duckdb_bin)
            .field("duckdb_extension_dir", &self.duckdb_extension_dir)
            // `S3Config`'s Debug impl already redacts `secret_access_key`.
            .field("s3", &self.s3)
            .field("max_concurrent_queries", &self.max_concurrent_queries)
            .field(
                "max_concurrent_compactions",
                &self.max_concurrent_compactions,
            )
            .field("query_timeout_ms", &self.query_timeout_ms)
            .field("duckdb_memory_limit", &self.duckdb_memory_limit)
            .field("duckdb_threads", &self.duckdb_threads)
            .field("presign_ttl_secs", &self.presign_ttl_secs)
            .field("max_rows_cap", &self.max_rows_cap)
            .field("max_compaction_bytes", &self.max_compaction_bytes)
            .finish()
    }
}

impl AnalyticsQueryConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.max_concurrent_queries == 0 {
            return Err(ConfigError(
                "analytics.max_concurrent_queries must be > 0".into(),
            ));
        }
        if self.max_concurrent_compactions == 0 {
            return Err(ConfigError(
                "analytics.max_concurrent_compactions must be > 0".into(),
            ));
        }
        if self.query_timeout_ms == 0 {
            return Err(ConfigError("analytics.query_timeout_ms must be > 0".into()));
        }
        if self.duckdb_threads == 0 {
            return Err(ConfigError("analytics.duckdb_threads must be > 0".into()));
        }
        if self.presign_ttl_secs == 0 {
            return Err(ConfigError("analytics.presign_ttl_secs must be > 0".into()));
        }
        if self.max_rows_cap == 0 {
            return Err(ConfigError("analytics.max_rows_cap must be > 0".into()));
        }
        if self.max_compaction_bytes == 0 {
            return Err(ConfigError(
                "analytics.max_compaction_bytes must be > 0".into(),
            ));
        }
        validate_memory_limit(&self.duckdb_memory_limit)
            .map(drop)
            .map_err(|e| ConfigError(format!("analytics.duckdb_memory_limit: {}", e.message())))?;
        Ok(())
    }
}

/// Builds the production `AnalyticsQueryService` for `bedrock-compute`.
#[allow(clippy::too_many_arguments)]
pub fn build_service(
    config: &AnalyticsQueryConfig,
    location: &Location,
    admin: &Admin,
    client: Arc<Client>,
    dek_cache: Arc<DekCache>,
    providers: Arc<RegionKeyProviders>,
    crypto_metrics: Arc<CryptoMetrics>,
) -> Result<AnalyticsQueryService, ConfigError> {
    config.validate()?;
    #[cfg(all(unix, not(madsim)))]
    {
        let s3 = config
            .s3
            .as_ref()
            .ok_or_else(|| ConfigError("analytics.s3 must be configured".into()))?;
        let s3_io = Arc::new(S3ParquetIo::new(s3)?);
        let io: Arc<dyn ParquetObjectIo> = s3_io.clone();
        let duckdb_bin = config
            .duckdb_bin
            .clone()
            .unwrap_or_else(|| "duckdb".to_owned());
        let mut duckdb_engine = DuckDbSubprocessEngine::new(duckdb_bin, io.clone());
        if let Some(ext_dir) = &config.duckdb_extension_dir {
            duckdb_engine = duckdb_engine.with_extension_directory(ext_dir.clone());
        }
        let engine: Arc<dyn QueryEngine> = Arc::new(duckdb_engine);
        let datasets: Arc<dyn DatasetLookup> =
            Arc::new(QuicksilverDatasetLookup::new(client.clone()));
        let keys = Arc::new(
            AnalyticsKeyResolver::new(client, dek_cache, providers, &location.region)
                .with_metrics(crypto_metrics),
        );
        let catalog_store: Arc<dyn bedrock_lib::analytics::CatalogObjectStore> = Arc::new(
            bedrock_lib::analytics::catalog::ObjectStoreCatalog::new(s3_io.store()),
        );
        let catalog = Arc::new(S3Catalog::new(
            catalog_store,
            keys.clone(),
            bedrock_lib::analytics::S3CatalogConfig::default(),
        ));
        let planner: Arc<dyn CatalogPlanner> =
            Arc::new(S3CatalogPlanner::new(catalog).with_keys(keys.clone()));
        let metrics = AnalyticsMetrics::register(admin, &location.cell, &location.dc);
        Ok(AnalyticsQueryService::new(
            config.clone(),
            &location.region,
            datasets,
            planner,
            io,
            keys,
            engine,
        )
        .with_metrics(metrics))
    }
    #[cfg(not(all(unix, not(madsim))))]
    {
        let _ = (
            location,
            admin,
            client,
            dek_cache,
            providers,
            crypto_metrics,
        );
        Err(ConfigError(
            "analytics query service requires a unix non-madsim build".into(),
        ))
    }
}

/// Reads `AnalyticsDataset` records from Quicksilver.
#[async_trait]
pub trait DatasetLookup: Send + Sync {
    async fn read_dataset(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<(Option<AnalyticsDataset>, u64), Status>;
}

/// Production [`DatasetLookup`] backed by the Quicksilver `Client`.
pub struct QuicksilverDatasetLookup {
    client: Arc<Client>,
}

impl QuicksilverDatasetLookup {
    pub fn new(client: Arc<Client>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl DatasetLookup for QuicksilverDatasetLookup {
    async fn read_dataset(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<(Option<AnalyticsDataset>, u64), Status> {
        bedrock_lib::analytics::dataset::read(&self.client, dataset_id, min_revision).await
    }
}

/// Plans active manifest files matching a table and timestamp range from the dataset's S3 catalog.
#[async_trait]
pub trait CatalogPlanner: Send + Sync {
    async fn plan_query(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
        table: TableKind,
        start_ts_ns: i64,
        end_ts_ns: i64,
    ) -> Result<Vec<ManifestFile>, Status>;
}

/// Production [`CatalogPlanner`] backed by the encrypted S3 CAS manifest catalog (`S3Catalog`).
pub struct S3CatalogPlanner {
    catalog: Arc<S3Catalog>,
    keys: Option<Arc<AnalyticsKeyResolver>>,
}

impl S3CatalogPlanner {
    pub fn new(catalog: Arc<S3Catalog>) -> Self {
        Self {
            catalog,
            keys: None,
        }
    }

    pub fn with_keys(mut self, keys: Arc<AnalyticsKeyResolver>) -> Self {
        self.keys = Some(keys);
        self
    }
}

fn catalog_to_status(err: CatalogError) -> Status {
    match err {
        CatalogError::InvalidInput(msg) => Status::invalid_argument(msg),
        CatalogError::NotFound(msg) => Status::not_found(msg),
        CatalogError::Conflict(msg) => Status::aborted(msg),
        CatalogError::Purging(msg) => Status::failed_precondition(msg),
        CatalogError::Corruption(msg) => Status::data_loss(msg),
        CatalogError::Crypto(err) => crypto_to_status(err),
        CatalogError::Unavailable(msg) => Status::unavailable(msg),
    }
}

#[async_trait]
impl CatalogPlanner for S3CatalogPlanner {
    async fn plan_query(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
        table: TableKind,
        start_ts_ns: i64,
        end_ts_ns: i64,
    ) -> Result<Vec<ManifestFile>, Status> {
        let start_ts_ns = if start_ts_ns == 0 {
            i64::MIN
        } else {
            start_ts_ns
        };
        let end_ts_ns = if end_ts_ns == 0 { i64::MAX } else { end_ts_ns };
        self.catalog
            .plan_query(
                &dataset.tenant,
                dataset_id,
                QueryPlanRequest {
                    table,
                    start_ts_ns,
                    end_ts_ns,
                    service_name: None,
                    index_key: None,
                    trace_id: None,
                },
            )
            .await
            .map_err(|err| {
                if let (CatalogError::Crypto(crypto_err), Some(keys)) = (&err, &self.keys) {
                    keys.record_aead_failure(crypto_err);
                }
                catalog_to_status(err)
            })
    }
}

/// Object-store seam for reading, writing, and presigning encrypted analytics Parquet objects.
#[async_trait]
pub trait ParquetObjectIo: Send + Sync {
    async fn get_object(&self, s3_path: &str, max_bytes: u64) -> Result<Bytes, Status>;
    async fn put_object(&self, s3_path: &str, bytes: Vec<u8>) -> Result<(), Status>;
    async fn presign_get(&self, s3_path: &str, ttl: Duration) -> Result<String, Status>;
}

/// Production [`ParquetObjectIo`] wrapping `bedrock_lib::s3::amazon_s3`.
#[cfg(not(madsim))]
pub struct S3ParquetIo {
    store: Arc<object_store::aws::AmazonS3>,
}

#[cfg(not(madsim))]
impl S3ParquetIo {
    pub fn new(config: &S3Config) -> Result<Self, ConfigError> {
        let store = bedrock_lib::s3::amazon_s3(config)
            .map_err(|e| ConfigError(format!("analytics.s3: {e}")))?;
        Ok(Self { store })
    }

    pub fn store(&self) -> Arc<object_store::aws::AmazonS3> {
        self.store.clone()
    }
}

#[cfg(not(madsim))]
fn scrub_object_store_err(op: &str, err: object_store::Error) -> Status {
    match err {
        object_store::Error::NotFound { .. } => {
            Status::not_found(format!("{op}: object not found"))
        }
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => {
            Status::permission_denied(format!("{op}: object store permission denied"))
        }
        object_store::Error::NotSupported { .. } | object_store::Error::NotImplemented { .. } => {
            Status::unimplemented(format!("{op}: object store operation unsupported"))
        }
        _ => Status::unavailable(format!("{op}: object store unavailable")),
    }
}

#[cfg(not(madsim))]
#[async_trait]
impl ParquetObjectIo for S3ParquetIo {
    async fn get_object(&self, s3_path: &str, max_bytes: u64) -> Result<Bytes, Status> {
        use futures_util::StreamExt;
        use object_store::ObjectStoreExt;
        validate_s3_path(s3_path)?;
        let path = object_store::path::Path::parse(s3_path)
            .map_err(|_| Status::invalid_argument("invalid analytics s3_path"))?;
        let result = self
            .store
            .get(&path)
            .await
            .map_err(|e| scrub_object_store_err("get_object", e))?;
        if result.meta.size > max_bytes {
            return Err(Status::resource_exhausted(format!(
                "get_object: object size {} exceeds remaining budget {max_bytes}",
                result.meta.size
            )));
        }
        let mut stream = result.into_stream();
        let mut buf = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| scrub_object_store_err("get_object", e))?;
            let next_len = (buf.len() as u64).saturating_add(chunk.len() as u64);
            if next_len > max_bytes {
                return Err(Status::resource_exhausted(format!(
                    "get_object: object bytes {next_len} exceeds remaining budget {max_bytes}"
                )));
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(Bytes::from(buf))
    }

    async fn put_object(&self, s3_path: &str, bytes: Vec<u8>) -> Result<(), Status> {
        use object_store::ObjectStoreExt;
        validate_s3_path(s3_path)?;
        let path = object_store::path::Path::parse(s3_path)
            .map_err(|_| Status::invalid_argument("invalid analytics s3_path"))?;
        self.store
            .put(&path, bytes.into())
            .await
            .map(drop)
            .map_err(|e| scrub_object_store_err("put_object", e))
    }

    async fn presign_get(&self, s3_path: &str, ttl: Duration) -> Result<String, Status> {
        use object_store::signer::{Method, Signer};
        validate_s3_path(s3_path)?;
        let path = object_store::path::Path::parse(s3_path)
            .map_err(|_| Status::invalid_argument("invalid analytics s3_path"))?;
        let url = self
            .store
            .signed_url(Method::GET, &path, ttl)
            .await
            .map_err(|e| scrub_object_store_err("presign_get", e))?;
        Ok(url.to_string())
    }
}

/// Deterministic in-memory [`ParquetObjectIo`] for unit tests and `madsim` simulations.
#[derive(Clone, Default)]
pub struct MemoryParquetIo {
    objects: Arc<Mutex<BTreeMap<String, Bytes>>>,
    base_url: Option<String>,
}

impl MemoryParquetIo {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into().trim_end_matches('/').to_owned());
        self
    }

    pub fn insert(&self, s3_path: impl Into<String>, bytes: Vec<u8>) {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(s3_path.into(), Bytes::from(bytes));
    }

    pub fn get(&self, s3_path: &str) -> Option<Bytes> {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(s3_path)
            .cloned()
    }

    pub fn paths(&self) -> Vec<String> {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }
}

#[async_trait]
impl ParquetObjectIo for MemoryParquetIo {
    async fn get_object(&self, s3_path: &str, max_bytes: u64) -> Result<Bytes, Status> {
        validate_s3_path(s3_path)?;
        let bytes = self
            .objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(s3_path)
            .cloned()
            .ok_or_else(|| Status::not_found("object not found"))?;
        if bytes.len() as u64 > max_bytes {
            return Err(Status::resource_exhausted(format!(
                "get_object: object size {} exceeds remaining budget {max_bytes}",
                bytes.len()
            )));
        }
        Ok(bytes)
    }

    async fn put_object(&self, s3_path: &str, bytes: Vec<u8>) -> Result<(), Status> {
        validate_s3_path(s3_path)?;
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(s3_path.to_owned(), Bytes::from(bytes));
        Ok(())
    }

    async fn presign_get(&self, s3_path: &str, _ttl: Duration) -> Result<String, Status> {
        validate_s3_path(s3_path)?;
        let base = self.base_url.as_deref().unwrap_or("memory://bucket");
        Ok(format!("{base}/{s3_path}"))
    }
}

/// One planned Parquet object passed to a [`QueryEngine`].
#[derive(Clone, Debug)]
pub struct QueryFile {
    pub file_id: String,
    pub s3_path: String,
    pub table: TableKind,
    pub key_version: u32,
    pub byte_size: u64,
}

/// Inputs for one isolated read-only analytics query execution.
pub struct QueryExecution {
    pub validated_sql: String,
    pub files: Vec<QueryFile>,
    /// Derived AES-256-GCM Parquet footer keys keyed by `key_version` (zeroized on drop).
    pub keys: BTreeMap<u32, DerivedKey>,
    pub max_rows: u32,
    pub timeout: Duration,
    pub presign_ttl: Duration,
    pub memory_limit: String,
    pub threads: u32,
}

/// Structured output returned by a [`QueryEngine`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows_json: Vec<String>,
    pub truncated: bool,
}

/// Execution seam allowing real DuckDB CLI execution and deterministic pure-Rust simulation.
#[async_trait]
pub trait QueryEngine: Send + Sync {
    async fn execute(&self, exec: QueryExecution) -> Result<QueryResult, Status>;
}

/// Ephemeral DuckDB CLI subprocess query engine with stdin-only key injection and locked configuration.
#[cfg(all(unix, not(madsim)))]
pub struct DuckDbSubprocessEngine {
    duckdb_bin: String,
    extension_dir: Option<String>,
    io: Arc<dyn ParquetObjectIo>,
}

#[cfg(all(unix, not(madsim)))]
impl DuckDbSubprocessEngine {
    pub fn new(duckdb_bin: impl Into<String>, io: Arc<dyn ParquetObjectIo>) -> Self {
        Self {
            duckdb_bin: duckdb_bin.into(),
            extension_dir: None,
            io,
        }
    }

    /// Configures a read-only directory containing pre-installed extensions (such as `httpfs`),
    /// loaded before `LocalFileSystem` is disabled and configuration is locked.
    pub fn with_extension_directory(mut self, dir: impl Into<String>) -> Self {
        self.extension_dir = Some(dir.into());
        self
    }
}

#[cfg(all(unix, not(madsim)))]
fn sql_quote_literal(value: &str) -> Result<String, Status> {
    if value.contains('\0') || value.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "control character in SQL literal value",
        ));
    }
    Ok(format!("'{}'", value.replace('\'', "''")))
}

#[cfg(all(unix, not(madsim)))]
fn empty_view_sql(table: TableKind) -> &'static str {
    match table {
        TableKind::Events => {
            "CREATE VIEW events AS SELECT \
             CAST(NULL AS TIMESTAMPTZ) AS timestamp, \
             CAST(NULL AS BIGINT) AS committed_at, \
             CAST(NULL AS VARCHAR) AS event_name, \
             CAST(NULL AS VARCHAR) AS index_key, \
             CAST(NULL AS DOUBLE) AS value, \
             CAST(NULL AS VARCHAR) AS attributes \
             WHERE 1 = 0;"
        }
        TableKind::Logs => {
            "CREATE VIEW logs AS SELECT \
             CAST(NULL AS TIMESTAMPTZ) AS timestamp, \
             CAST(NULL AS BIGINT) AS committed_at, \
             CAST(NULL AS INTEGER) AS severity_number, \
             CAST(NULL AS VARCHAR) AS severity_text, \
             CAST(NULL AS VARCHAR) AS service_name, \
             CAST(NULL AS VARCHAR) AS trace_id, \
             CAST(NULL AS VARCHAR) AS span_id, \
             CAST(NULL AS VARCHAR) AS body, \
             CAST(NULL AS VARCHAR) AS attributes \
             WHERE 1 = 0;"
        }
        TableKind::Spans => {
            "CREATE VIEW spans AS SELECT \
             CAST(NULL AS TIMESTAMPTZ) AS timestamp, \
             CAST(NULL AS TIMESTAMPTZ) AS end_timestamp, \
             CAST(NULL AS BIGINT) AS duration_ns, \
             CAST(NULL AS BIGINT) AS committed_at, \
             CAST(NULL AS VARCHAR) AS service_name, \
             CAST(NULL AS VARCHAR) AS trace_id, \
             CAST(NULL AS VARCHAR) AS span_id, \
             CAST(NULL AS VARCHAR) AS parent_span_id, \
             CAST(NULL AS VARCHAR) AS name, \
             CAST(NULL AS INTEGER) AS kind, \
             CAST(NULL AS INTEGER) AS status_code, \
             CAST(NULL AS VARCHAR) AS status_message, \
             CAST(NULL AS VARCHAR) AS attributes \
             WHERE 1 = 0;"
        }
        TableKind::Metrics => {
            "CREATE VIEW metrics AS SELECT \
             CAST(NULL AS TIMESTAMPTZ) AS timestamp, \
             CAST(NULL AS BIGINT) AS committed_at, \
             CAST(NULL AS VARCHAR) AS service_name, \
             CAST(NULL AS VARCHAR) AS metric_name, \
             CAST(NULL AS INTEGER) AS metric_type, \
             CAST(NULL AS DOUBLE) AS value_f64, \
             CAST(NULL AS BIGINT) AS value_i64, \
             CAST(NULL AS VARCHAR) AS unit, \
             CAST(NULL AS VARCHAR) AS attributes \
             WHERE 1 = 0;"
        }
    }
}

#[cfg(all(unix, not(madsim)))]
async fn read_bounded<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "duckdb output exceeded limit",
            ));
        }
        out.extend_from_slice(&buf[..n]);
    }
    Ok(out)
}

#[cfg(all(unix, not(madsim)))]
fn build_duckdb_script(
    exec: &QueryExecution,
    presigned: &BTreeMap<TableKind, BTreeMap<u32, Vec<String>>>,
    extension_dir: Option<&str>,
) -> Result<zeroize::Zeroizing<String>, Status> {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use std::fmt::Write;
    use zeroize::Zeroizing;

    let memory_limit = validate_memory_limit(&exec.memory_limit)?;
    if exec.threads == 0 {
        return Err(Status::invalid_argument("duckdb threads must be > 0"));
    }
    let mut script = Zeroizing::new(String::with_capacity(1024));
    let _ = writeln!(script, "SET enable_progress_bar = false;");
    let _ = writeln!(script, "SET memory_limit = '{memory_limit}';");
    let _ = writeln!(script, "SET threads = {};", exec.threads);
    let _ = writeln!(script, "SET temp_directory = '';");
    let _ = writeln!(script, "SET allow_community_extensions = false;");
    let _ = writeln!(script, "SET autoinstall_known_extensions = false;");
    let _ = writeln!(script, "SET autoload_known_extensions = false;");
    if let Some(dir) = extension_dir {
        let quoted_dir = sql_quote_literal(dir)?;
        let _ = writeln!(script, "SET extension_directories = [{quoted_dir}];");
        let _ = writeln!(script, "LOAD httpfs;");
    }
    // DuckDB v2.0.1 mixes up per-branch `footer_key`s when pushing TOP_N/LIMIT into UNION ALL
    // over encrypted `read_parquet` calls. Disable those optimizers before locking configuration.
    let _ = writeln!(script, "SET disabled_optimizers = 'limit_pushdown,top_n';");
    let _ = writeln!(script, "SET disabled_filesystems = 'LocalFileSystem';");

    let used_versions: BTreeSet<u32> = presigned
        .values()
        .flat_map(|by_ver| by_ver.keys().copied())
        .collect();
    for ver in used_versions {
        let key = exec
            .keys
            .get(&ver)
            .ok_or_else(|| Status::internal(format!("missing derived key for version {ver}")))?;
        let b64 = Zeroizing::new(STANDARD.encode(key.as_bytes()));
        let _ = writeln!(
            script,
            "PRAGMA add_parquet_key('k{ver}', '{}');",
            b64.as_str()
        );
    }

    for table in [
        TableKind::Events,
        TableKind::Logs,
        TableKind::Spans,
        TableKind::Metrics,
    ] {
        match presigned.get(&table) {
            Some(by_ver) if !by_ver.is_empty() => {
                let mut selects = Vec::with_capacity(by_ver.len());
                for (ver, urls) in by_ver {
                    let quoted_urls: Vec<String> = urls
                        .iter()
                        .map(|u| sql_quote_literal(u))
                        .collect::<Result<_, _>>()?;
                    selects.push(format!(
                        "SELECT * FROM read_parquet([{}], encryption_config := {{footer_key: 'k{ver}'}})",
                        quoted_urls.join(", ")
                    ));
                }
                let _ = writeln!(
                    script,
                    "CREATE VIEW {} AS {};",
                    table.as_str(),
                    selects.join(" UNION ALL ")
                );
            }
            _ => {
                let _ = writeln!(script, "{}", empty_view_sql(table));
            }
        }
    }

    // Lock DuckDB configuration BEFORE user SQL runs.
    let _ = writeln!(script, "SET lock_configuration = true;");
    let fetch_limit = u64::from(exec.max_rows).saturating_add(1);
    // Emit a newline before `)` so a trailing `-- comment` cannot swallow `) LIMIT ...`.
    let _ = writeln!(
        script,
        "SELECT * FROM ({}\n) LIMIT {fetch_limit};",
        exec.validated_sql
    );
    Ok(script)
}

/// JSON object wrapper preserving wire key order without enabling `serde_json/preserve_order`.
struct OrderedRow(Vec<(String, Value)>);

impl<'de> serde::Deserialize<'de> for OrderedRow {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct OrderedRowVisitor;

        impl<'de> serde::de::Visitor<'de> for OrderedRowVisitor {
            type Value = OrderedRow;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut fields = Vec::new();
                while let Some((key, value)) = map.next_entry::<String, Value>()? {
                    fields.push((key, value));
                }
                Ok(OrderedRow(fields))
            }
        }

        deserializer.deserialize_map(OrderedRowVisitor)
    }
}

impl serde::Serialize for OrderedRow {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

#[cfg(all(unix, not(madsim)))]
fn parse_duckdb_json(stdout: &[u8], max_rows: u32) -> Result<QueryResult, Status> {
    let trimmed = std::str::from_utf8(stdout)
        .map_err(|_| Status::internal("duckdb emitted non-UTF-8 output"))?
        .trim();
    if trimmed.is_empty() {
        return Ok(QueryResult {
            columns: Vec::new(),
            rows_json: Vec::new(),
            truncated: false,
        });
    }
    // `PRAGMA add_parquet_key` emits empty `[]` JSON arrays before the final query's result array.
    let mut last_rows: Option<Vec<OrderedRow>> = None;
    for item in serde_json::Deserializer::from_str(trimmed).into_iter::<Vec<OrderedRow>>() {
        let rows =
            item.map_err(|e| Status::internal(format!("duckdb emitted invalid JSON: {e}")))?;
        last_rows = Some(rows);
    }
    let rows = last_rows.unwrap_or_default();
    let limit = max_rows as usize;
    let truncated = rows.len() > limit;
    let mut columns = Vec::new();
    let mut rows_json = Vec::with_capacity(rows.len().min(limit));
    for (idx, row) in rows.into_iter().take(limit).enumerate() {
        if idx == 0 {
            columns.extend(row.0.iter().map(|(k, _)| k.clone()));
        }
        let encoded = serde_json::to_string(&row)
            .map_err(|e| Status::internal(format!("row serialization failed: {e}")))?;
        rows_json.push(encoded);
    }
    Ok(QueryResult {
        columns,
        rows_json,
        truncated,
    })
}

#[cfg(all(unix, not(madsim)))]
fn find_ascii_case_insensitive(haystack: &str, needle_lower: &str) -> Option<usize> {
    let h = haystack.as_bytes();
    let n = needle_lower.as_bytes();
    if n.is_empty() || h.len() < n.len() {
        return None;
    }
    (0..=h.len() - n.len()).find(|&i| h[i..i + n.len()].eq_ignore_ascii_case(n))
}

#[cfg(all(unix, not(madsim)))]
fn scrub_duckdb_stderr(stderr: &str, extension_dir: Option<&str>) -> String {
    let mut scrubbed = String::with_capacity(stderr.len());
    let mut rest = stderr;
    while let Some(pos) = find_ascii_case_insensitive(rest, "http://")
        .into_iter()
        .chain(find_ascii_case_insensitive(rest, "https://"))
        .min()
    {
        scrubbed.push_str(&rest[..pos]);
        let after = &rest[pos..];
        let end = after
            .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | ',' | ')' | ']'))
            .unwrap_or(after.len());
        scrubbed.push_str("<redacted-url>");
        rest = &after[end..];
    }
    scrubbed.push_str(rest);
    if let Some(dir) = extension_dir
        && !dir.is_empty()
    {
        scrubbed = scrubbed.replace(dir, "<redacted-ext-dir>");
    }
    for marker in [
        "x-amz-signature=",
        "x-amz-credential=",
        "x-amz-security-token=",
    ] {
        let mut cursor = 0usize;
        while let Some(rel) = find_ascii_case_insensitive(&scrubbed[cursor..], marker) {
            let val_start = cursor + rel + marker.len();
            let val_end = scrubbed[val_start..]
                .find(|c: char| c.is_whitespace() || matches!(c, '&' | '\'' | '"' | ')' | ']'))
                .map_or(scrubbed.len(), |off| val_start + off);
            scrubbed.replace_range(val_start..val_end, "<redacted>");
            cursor = val_start + "<redacted>".len();
        }
    }
    scrubbed
}

#[cfg(all(unix, not(madsim)))]
#[allow(clippy::disallowed_methods)] // Resolves executable path against parent PATH before env_clear().
fn resolve_executable(bin: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    let path = Path::new(bin);
    if path.is_absolute() || bin.contains('/') {
        return path.to_path_buf();
    }
    if let Some(paths) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&paths) {
            if dir.as_os_str().is_empty() {
                continue;
            }
            let candidate = dir.join(bin);
            if let Ok(meta) = candidate.metadata()
                && meta.is_file()
                && (meta.permissions().mode() & 0o111 != 0)
            {
                return candidate;
            }
        }
    }
    PathBuf::from(bin)
}

#[cfg(all(unix, not(madsim)))]
#[async_trait]
impl QueryEngine for DuckDbSubprocessEngine {
    // Subprocess adapter is gated to unix non-madsim builds (B-23a).
    #[allow(clippy::disallowed_types)]
    async fn execute(&self, exec: QueryExecution) -> Result<QueryResult, Status> {
        use std::process::Stdio;
        use tokio::io::AsyncWriteExt;

        let mut presigned: BTreeMap<TableKind, BTreeMap<u32, Vec<String>>> = BTreeMap::new();
        for file in &exec.files {
            let url = self.io.presign_get(&file.s3_path, exec.presign_ttl).await?;
            presigned
                .entry(file.table)
                .or_default()
                .entry(file.key_version)
                .or_default()
                .push(url);
        }

        let script = build_duckdb_script(&exec, &presigned, self.extension_dir.as_deref())?;
        let max_rows = exec.max_rows;
        let timeout = exec.timeout;

        let duckdb_path = resolve_executable(&self.duckdb_bin);
        let run = async {
            let mut cmd = tokio::process::Command::new(&duckdb_path);
            // Cannot pass `-safe` here because it locks configuration at startup before
            // `SET memory_limit`, `LOAD httpfs`, and `SET disabled_optimizers` run on stdin;
            // we emit `SET lock_configuration = true;` explicitly before user SQL instead.
            cmd.arg(":memory:")
                .arg("-json")
                .arg("-bail")
                .env_clear()
                .current_dir("/")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let mut child = cmd
                .spawn()
                .map_err(|e| Status::unavailable(format!("failed to spawn duckdb: {e}")))?;

            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| Status::internal("duckdb stdin unavailable"))?;
            let stdout = child
                .stdout
                .take()
                .ok_or_else(|| Status::internal("duckdb stdout unavailable"))?;
            let stderr = child
                .stderr
                .take()
                .ok_or_else(|| Status::internal("duckdb stderr unavailable"))?;

            let mut stdout_task = tokio::spawn(read_bounded(stdout, MAX_DUCKDB_STDOUT_BYTES));
            let mut stderr_task = tokio::spawn(read_bounded(stderr, MAX_DUCKDB_STDERR_BYTES));

            let write_res = stdin.write_all(script.as_bytes()).await;
            let flush_res = stdin.shutdown().await;
            // Drop stdin (EOF) and explicitly drop zeroizing SQL buffer immediately.
            drop(stdin);
            drop(script);

            if let Err(err) = write_res.and(flush_res) {
                let _ = child.kill().await;
                let _ = stdout_task.await;
                let _ = stderr_task.await;
                return Err(Status::internal(format!(
                    "failed writing duckdb script: {err}"
                )));
            }

            let mut stdout_bytes: Option<Vec<u8>> = None;
            let mut stderr_bytes: Option<Vec<u8>> = None;
            let status = loop {
                tokio::select! {
                    biased;
                    wait_res = child.wait() => {
                        break wait_res
                            .map_err(|e| Status::internal(format!("duckdb wait failed: {e}")))?;
                    }
                    out_res = &mut stdout_task, if stdout_bytes.is_none() => {
                        match out_res {
                            Ok(Ok(bytes)) => stdout_bytes = Some(bytes),
                            Ok(Err(e)) => {
                                let _ = child.kill().await;
                                stderr_task.abort();
                                return Err(Status::resource_exhausted(format!("duckdb stdout: {e}")));
                            }
                            Err(_) => {
                                let _ = child.kill().await;
                                stderr_task.abort();
                                return Err(Status::internal("duckdb stdout reader panicked"));
                            }
                        }
                    }
                    err_res = &mut stderr_task, if stderr_bytes.is_none() => {
                        match err_res {
                            Ok(Ok(bytes)) => stderr_bytes = Some(bytes),
                            Ok(Err(e)) => {
                                let _ = child.kill().await;
                                stdout_task.abort();
                                return Err(Status::resource_exhausted(format!("duckdb stderr: {e}")));
                            }
                            Err(_) => {
                                let _ = child.kill().await;
                                stdout_task.abort();
                                return Err(Status::internal("duckdb stderr reader panicked"));
                            }
                        }
                    }
                }
            };
            let stdout_bytes = match stdout_bytes {
                Some(bytes) => bytes,
                None => stdout_task
                    .await
                    .map_err(|_| Status::internal("duckdb stdout reader panicked"))?
                    .map_err(|e| Status::resource_exhausted(format!("duckdb stdout: {e}")))?,
            };
            let stderr_bytes = match stderr_bytes {
                Some(bytes) => bytes,
                None => stderr_task
                    .await
                    .map_err(|_| Status::internal("duckdb stderr reader panicked"))?
                    .map_err(|e| Status::resource_exhausted(format!("duckdb stderr: {e}")))?,
            };

            if !status.success() {
                let detail = String::from_utf8_lossy(&stderr_bytes);
                let scrubbed = scrub_duckdb_stderr(detail.trim(), self.extension_dir.as_deref());
                let msg = if scrubbed.is_empty() {
                    format!("duckdb exited with {status}")
                } else {
                    format!("duckdb query failed: {scrubbed}")
                };
                return Err(Status::invalid_argument(msg));
            }

            bedrock_lib::blocking(move || parse_duckdb_json(&stdout_bytes, max_rows))
                .await
                .map_err(|_| Status::internal("duckdb JSON parse task panicked"))?
        };

        tokio::time::timeout(timeout, run)
            .await
            .map_err(|_| Status::deadline_exceeded("analytics query timed out"))?
    }
}

/// Deterministic pure-Rust [`QueryEngine`] for unit tests and `madsim` simulations.
///
/// Decrypts Parquet objects via [`ParquetObjectIo::get_object`] + [`read_encrypted_parquet`]
/// (verifying `bedrock.file_id`) and executes simple
/// `SELECT <cols|*|COUNT(*)> FROM <table> [ORDER BY timestamp [ASC|DESC]] [LIMIT n]` queries.
pub struct InMemoryQueryEngine {
    io: Arc<dyn ParquetObjectIo>,
}

impl InMemoryQueryEngine {
    pub fn new(io: Arc<dyn ParquetObjectIo>) -> Self {
        Self { io }
    }
}

#[async_trait]
impl QueryEngine for InMemoryQueryEngine {
    async fn execute(&self, exec: QueryExecution) -> Result<QueryResult, Status> {
        let mut tables: BTreeMap<TableKind, RowBatch> = BTreeMap::new();
        for file in &exec.files {
            let key = exec.keys.get(&file.key_version).ok_or_else(|| {
                Status::internal(format!(
                    "missing derived key for version {}",
                    file.key_version
                ))
            })?;
            let raw = self.io.get_object(&file.s3_path, u64::MAX).await?;
            let batch = read_encrypted_parquet(raw, file.table, key, Some(&file.file_id))
                .map_err(crypto_to_status)?;
            merge_batch(&mut tables, batch)?;
        }

        let plan = parse_simple_select(&exec.validated_sql)?;
        let rows = tables
            .remove(&plan.table)
            .map(batch_to_json_rows)
            .unwrap_or_default();

        if plan.count_star {
            let col = plan
                .count_alias
                .unwrap_or_else(|| "count_star()".to_owned());
            if plan.limit == Some(0) {
                return Ok(QueryResult {
                    columns: vec![col],
                    rows_json: Vec::new(),
                    truncated: false,
                });
            }
            if exec.max_rows == 0 {
                return Ok(QueryResult {
                    columns: vec![col],
                    rows_json: Vec::new(),
                    truncated: true,
                });
            }
            let mut obj = Map::new();
            obj.insert(col.clone(), Value::from(rows.len() as u64));
            let row_json = serde_json::to_string(&Value::Object(obj))
                .map_err(|e| Status::internal(format!("row serialization failed: {e}")))?;
            return Ok(QueryResult {
                columns: vec![col],
                rows_json: vec![row_json],
                truncated: false,
            });
        }

        let schema_cols = default_columns(plan.table);
        let selected_cols = plan.columns.unwrap_or_else(|| schema_cols.clone());
        let known_cols: BTreeSet<&str> =
            schema_cols.iter().map(|(name, _)| name.as_str()).collect();
        for (src, _) in &selected_cols {
            if !known_cols.contains(src.as_str()) {
                return Err(Status::invalid_argument(format!(
                    "unknown column {src:?} on table {}",
                    plan.table.as_str()
                )));
            }
        }

        let mut rows = rows;
        if let Some(desc) = plan.order_by_ts_desc {
            rows.sort_by(|a, b| {
                let ta = a.0;
                let tb = b.0;
                if desc { tb.cmp(&ta) } else { ta.cmp(&tb) }
            });
        }

        let sql_result_len = match plan.limit {
            Some(lim) => rows.len().min(usize::try_from(lim).unwrap_or(usize::MAX)),
            None => rows.len(),
        };
        let effective_limit = sql_result_len.min(exec.max_rows as usize);
        let truncated = sql_result_len > exec.max_rows as usize;
        let output_columns: Vec<String> = selected_cols
            .iter()
            .map(|(_, alias)| alias.clone())
            .collect();

        let mut rows_json = Vec::with_capacity(effective_limit);
        for (_, row_map) in rows.into_iter().take(effective_limit) {
            let mut out = Vec::with_capacity(selected_cols.len());
            for (src, alias) in &selected_cols {
                let val = row_map.get(src).cloned().ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "unknown column {src:?} on table {}",
                        plan.table.as_str()
                    ))
                })?;
                out.push((alias.clone(), val));
            }
            let encoded = serde_json::to_string(&OrderedRow(out))
                .map_err(|e| Status::internal(format!("row serialization failed: {e}")))?;
            rows_json.push(encoded);
        }

        Ok(QueryResult {
            columns: output_columns,
            rows_json,
            truncated,
        })
    }
}

struct SimpleSelect {
    table: TableKind,
    count_star: bool,
    count_alias: Option<String>,
    columns: Option<Vec<(String, String)>>,
    order_by_ts_desc: Option<bool>,
    limit: Option<u64>,
}

fn default_columns(table: TableKind) -> Vec<(String, String)> {
    table
        .arrow_schema()
        .fields()
        .iter()
        .map(|f| {
            let name = f.name().clone();
            (name.clone(), name)
        })
        .collect()
}

fn strip_sql_comments(sql: &str) -> Result<String, Status> {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' => {
                out.push(c);
                loop {
                    let Some(sc) = chars.next() else {
                        return Err(Status::invalid_argument("unterminated string literal"));
                    };
                    out.push(sc);
                    if sc == '\'' {
                        if chars.peek() == Some(&'\'') {
                            out.push(chars.next().unwrap());
                        } else {
                            break;
                        }
                    }
                }
            }
            '-' if chars.peek() == Some(&'-') => {
                chars.next();
                for lc in chars.by_ref() {
                    if lc == '\n' || lc == '\r' {
                        out.push(lc);
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut depth = 1usize;
                while depth > 0 {
                    let Some(bc) = chars.next() else {
                        return Err(Status::invalid_argument("unterminated block comment"));
                    };
                    if bc == '/' && chars.peek() == Some(&'*') {
                        chars.next();
                        depth += 1;
                    } else if bc == '*' && chars.peek() == Some(&'/') {
                        chars.next();
                        depth -= 1;
                    }
                }
                out.push(' ');
            }
            _ => out.push(c),
        }
    }
    Ok(out)
}

fn parse_simple_select(sql: &str) -> Result<SimpleSelect, Status> {
    let stripped = strip_sql_comments(sql)?;
    let trimmed = stripped.trim();
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.is_empty() || !tokens[0].eq_ignore_ascii_case("SELECT") {
        return Err(Status::unimplemented(
            "InMemoryQueryEngine supports SELECT ... FROM <table>",
        ));
    }
    let Some(from_idx) = tokens.iter().position(|t| t.eq_ignore_ascii_case("FROM")) else {
        return Err(Status::unimplemented(
            "InMemoryQueryEngine requires a FROM clause",
        ));
    };
    let select_part = tokens[1..from_idx].join(" ");
    let table_tok = tokens
        .get(from_idx + 1)
        .ok_or_else(|| Status::invalid_argument("missing table name after FROM"))?
        .trim_matches('"')
        .to_ascii_lowercase();
    let table = TableKind::parse(&table_tok).ok_or_else(|| {
        Status::invalid_argument(format!("unknown analytics table {table_tok:?}"))
    })?;

    let mut idx = from_idx + 2;
    let mut order_by_ts_desc = None;
    if idx < tokens.len() && tokens[idx].eq_ignore_ascii_case("ORDER") {
        if tokens
            .get(idx + 1)
            .is_none_or(|t| !t.eq_ignore_ascii_case("BY"))
        {
            return Err(Status::unimplemented("expected ORDER BY timestamp"));
        }
        let col = tokens
            .get(idx + 2)
            .ok_or_else(|| Status::invalid_argument("missing ORDER BY column"))?
            .trim_matches('"');
        if !col.eq_ignore_ascii_case("timestamp") {
            return Err(Status::unimplemented(
                "InMemoryQueryEngine supports ORDER BY timestamp only",
            ));
        }
        idx += 3;
        if let Some(dir) = tokens.get(idx) {
            if dir.eq_ignore_ascii_case("DESC") {
                order_by_ts_desc = Some(true);
                idx += 1;
            } else if dir.eq_ignore_ascii_case("ASC") {
                order_by_ts_desc = Some(false);
                idx += 1;
            } else {
                order_by_ts_desc = Some(false);
            }
        } else {
            order_by_ts_desc = Some(false);
        }
    }

    let mut limit = None;
    if idx < tokens.len() && tokens[idx].eq_ignore_ascii_case("LIMIT") {
        let lim_str = tokens
            .get(idx + 1)
            .ok_or_else(|| Status::invalid_argument("missing LIMIT value"))?;
        limit = Some(
            lim_str
                .parse::<u64>()
                .map_err(|_| Status::invalid_argument("invalid LIMIT value"))?,
        );
        idx += 2;
    }

    if idx != tokens.len() {
        return Err(Status::unimplemented(
            "InMemoryQueryEngine supports SELECT ... FROM <table> [ORDER BY timestamp [ASC|DESC]] [LIMIT n]",
        ));
    }

    let select_trim = select_part.trim();
    let select_upper = select_trim.to_ascii_uppercase();
    if let Some(rest) = select_upper.strip_prefix("COUNT(*)") {
        let rest_orig = select_trim["COUNT(*)".len()..].trim();
        let alias = if rest.trim().is_empty() {
            None
        } else {
            let parts: Vec<&str> = rest_orig.split_whitespace().collect();
            if parts.len() == 2 && parts[0].eq_ignore_ascii_case("AS") {
                Some(parts[1].trim_matches('"').to_owned())
            } else {
                return Err(Status::unimplemented("unsupported COUNT(*) expression"));
            }
        };
        return Ok(SimpleSelect {
            table,
            count_star: true,
            count_alias: alias,
            columns: None,
            order_by_ts_desc,
            limit,
        });
    }

    let columns = if select_trim == "*" {
        None
    } else {
        let mut parsed = Vec::new();
        for item in select_trim.split(',') {
            let parts: Vec<&str> = item.split_whitespace().collect();
            match parts.as_slice() {
                [col] => {
                    let name = col.trim_matches('"').to_ascii_lowercase();
                    parsed.push((name.clone(), name));
                }
                [col, as_kw, alias] if as_kw.eq_ignore_ascii_case("AS") => {
                    parsed.push((
                        col.trim_matches('"').to_ascii_lowercase(),
                        alias.trim_matches('"').to_owned(),
                    ));
                }
                _ => {
                    return Err(Status::unimplemented(
                        "InMemoryQueryEngine supports column names with optional AS alias",
                    ));
                }
            }
        }
        Some(parsed)
    };

    Ok(SimpleSelect {
        table,
        count_star: false,
        count_alias: None,
        columns,
        order_by_ts_desc,
        limit,
    })
}

fn opt_str_val(v: Option<String>) -> Value {
    v.map_or(Value::Null, Value::String)
}

fn opt_f64_val(v: Option<f64>) -> Value {
    v.and_then(serde_json::Number::from_f64)
        .map_or(Value::Null, Value::Number)
}

fn opt_i64_val(v: Option<i64>) -> Value {
    v.map_or(Value::Null, Value::from)
}

fn batch_to_json_rows(batch: RowBatch) -> Vec<(i64, BTreeMap<String, Value>)> {
    match batch {
        RowBatch::Events(rows) => rows
            .into_iter()
            .map(|r: EventRow| {
                let mut m = BTreeMap::new();
                m.insert("timestamp".into(), Value::from(r.timestamp_ns));
                m.insert("committed_at".into(), Value::from(r.committed_at_ms));
                m.insert("event_name".into(), Value::String(r.event_name));
                m.insert("index_key".into(), opt_str_val(r.index_key));
                m.insert("value".into(), opt_f64_val(r.value));
                m.insert("attributes".into(), opt_str_val(r.attributes_json));
                (r.timestamp_ns, m)
            })
            .collect(),
        RowBatch::Logs(rows) => rows
            .into_iter()
            .map(|r: LogRow| {
                let mut m = BTreeMap::new();
                m.insert("timestamp".into(), Value::from(r.timestamp_ns));
                m.insert("committed_at".into(), Value::from(r.committed_at_ms));
                m.insert("severity_number".into(), Value::from(r.severity_number));
                m.insert("severity_text".into(), Value::String(r.severity_text));
                m.insert("service_name".into(), Value::String(r.service_name));
                m.insert("trace_id".into(), opt_str_val(r.trace_id));
                m.insert("span_id".into(), opt_str_val(r.span_id));
                m.insert("body".into(), Value::String(r.body));
                m.insert("attributes".into(), opt_str_val(r.attributes_json));
                (r.timestamp_ns, m)
            })
            .collect(),
        RowBatch::Spans(rows) => rows
            .into_iter()
            .map(|r: SpanRow| {
                let mut m = BTreeMap::new();
                m.insert("timestamp".into(), Value::from(r.timestamp_ns));
                m.insert("end_timestamp".into(), Value::from(r.end_timestamp_ns));
                m.insert("duration_ns".into(), Value::from(r.duration_ns));
                m.insert("committed_at".into(), Value::from(r.committed_at_ms));
                m.insert("service_name".into(), Value::String(r.service_name));
                m.insert("trace_id".into(), Value::String(r.trace_id));
                m.insert("span_id".into(), Value::String(r.span_id));
                m.insert("parent_span_id".into(), opt_str_val(r.parent_span_id));
                m.insert("name".into(), Value::String(r.name));
                m.insert("kind".into(), Value::from(r.kind));
                m.insert("status_code".into(), Value::from(r.status_code));
                m.insert("status_message".into(), opt_str_val(r.status_message));
                m.insert("attributes".into(), opt_str_val(r.attributes_json));
                (r.timestamp_ns, m)
            })
            .collect(),
        RowBatch::Metrics(rows) => rows
            .into_iter()
            .map(|r: MetricRow| {
                let mut m = BTreeMap::new();
                m.insert("timestamp".into(), Value::from(r.timestamp_ns));
                m.insert("committed_at".into(), Value::from(r.committed_at_ms));
                m.insert("service_name".into(), Value::String(r.service_name));
                m.insert("metric_name".into(), Value::String(r.metric_name));
                m.insert("metric_type".into(), Value::from(r.metric_type));
                m.insert("value_f64".into(), opt_f64_val(r.value_f64));
                m.insert("value_i64".into(), opt_i64_val(r.value_i64));
                m.insert("unit".into(), opt_str_val(r.unit));
                m.insert("attributes".into(), opt_str_val(r.attributes_json));
                (r.timestamp_ns, m)
            })
            .collect(),
    }
}

fn merge_batch(tables: &mut BTreeMap<TableKind, RowBatch>, batch: RowBatch) -> Result<(), Status> {
    let table = batch.table();
    match tables.get_mut(&table) {
        None => {
            tables.insert(table, batch);
            Ok(())
        }
        Some(existing) => append_batch(existing, batch),
    }
}

fn append_batch(dst: &mut RowBatch, src: RowBatch) -> Result<(), Status> {
    match (dst, src) {
        (RowBatch::Events(a), RowBatch::Events(b)) => a.extend(b),
        (RowBatch::Logs(a), RowBatch::Logs(b)) => a.extend(b),
        (RowBatch::Spans(a), RowBatch::Spans(b)) => a.extend(b),
        (RowBatch::Metrics(a), RowBatch::Metrics(b)) => a.extend(b),
        _ => return Err(Status::data_loss("mismatched analytics table batch")),
    }
    Ok(())
}

/// Validates DuckDB memory limit syntax (positive integer + optional single space + unit)
/// and returns the canonical normalized form (for example `"512MB"`).
pub fn validate_memory_limit(raw: &str) -> Result<String, Status> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(Status::invalid_argument("memory limit must not be empty"));
    }
    let split = s
        .bytes()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(s.len());
    if split == 0 {
        return Err(Status::invalid_argument(format!(
            "invalid memory limit {raw:?}"
        )));
    }
    let num: u64 = s[..split]
        .parse()
        .map_err(|_| Status::invalid_argument(format!("invalid memory limit {raw:?}")))?;
    if num == 0 {
        return Err(Status::invalid_argument("memory limit must be > 0"));
    }
    let rest = &s[split..];
    let unit = if let Some(after_space) = rest.strip_prefix(' ') {
        if after_space.starts_with(char::is_whitespace) {
            return Err(Status::invalid_argument(format!(
                "invalid memory limit spacing in {raw:?}"
            )));
        }
        after_space
    } else if rest.starts_with(char::is_whitespace) {
        return Err(Status::invalid_argument(format!(
            "invalid memory limit spacing in {raw:?}"
        )));
    } else {
        rest
    };
    let normalized_unit = unit.to_ascii_uppercase();
    let unit_ok = matches!(
        normalized_unit.as_str(),
        "B" | "KB" | "MB" | "GB" | "TB" | "KIB" | "MIB" | "GIB" | "TIB"
    );
    if !unit_ok {
        return Err(Status::invalid_argument(format!(
            "invalid memory limit unit in {raw:?}"
        )));
    }
    Ok(format!("{num}{normalized_unit}"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SqlToken {
    Word(String),
    DoubleQuoted(String),
    StringLiteral,
    Comma,
    Dot,
    LParen,
    RParen,
    Other,
}

impl SqlToken {
    fn ident_text(&self) -> Option<&str> {
        match self {
            Self::Word(s) | Self::DoubleQuoted(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct FromState {
    in_from: bool,
    expecting_source: bool,
    just_consumed_source: bool,
    is_func_call: bool,
    func_name: Option<String>,
    saw_query: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum IsClause {
    #[default]
    None,
    Is,
    IsNot,
    IsDistinct,
}

fn is_from_expr_func(frame: &FromState) -> bool {
    frame.is_func_call
        && !frame.saw_query
        && frame.func_name.as_deref().is_some_and(|name| {
            matches!(
                name,
                "TRIM"
                    | "LTRIM"
                    | "RTRIM"
                    | "BTRIM"
                    | "EXTRACT"
                    | "SUBSTRING"
                    | "SUBSTR"
                    | "OVERLAY"
            )
        })
}

fn collect_cte_names(tokens: &[SqlToken]) -> BTreeSet<String> {
    let mut ctes = BTreeSet::new();
    let mut depth = 0usize;
    let mut expecting_cte_name = false;
    for (idx, tok) in tokens.iter().enumerate() {
        match tok {
            SqlToken::LParen => depth += 1,
            SqlToken::RParen => depth = depth.saturating_sub(1),
            SqlToken::Word(w) if depth == 0 && w.eq_ignore_ascii_case("WITH") => {
                expecting_cte_name = true;
            }
            SqlToken::Word(w)
                if depth == 0 && expecting_cte_name && w.eq_ignore_ascii_case("RECURSIVE") => {}
            SqlToken::Word(w) | SqlToken::DoubleQuoted(w) if depth == 0 && expecting_cte_name => {
                // Skip optional column list `(col1, col2)` before `AS`.
                let mut look = idx + 1;
                if matches!(tokens.get(look), Some(SqlToken::LParen)) {
                    let mut col_depth = 1usize;
                    look += 1;
                    while look < tokens.len() && col_depth > 0 {
                        match tokens[look] {
                            SqlToken::LParen => col_depth += 1,
                            SqlToken::RParen => col_depth -= 1,
                            _ => {}
                        }
                        look += 1;
                    }
                }
                if matches!(tokens.get(look), Some(SqlToken::Word(kw)) if kw.eq_ignore_ascii_case("AS"))
                {
                    ctes.insert(w.to_ascii_lowercase());
                }
                expecting_cte_name = false;
            }
            SqlToken::Comma if depth == 0 && !ctes.is_empty() => {
                expecting_cte_name = true;
            }
            SqlToken::Word(w)
                if depth == 0
                    && matches!(w.to_ascii_uppercase().as_str(), "SELECT")
                    && !expecting_cte_name =>
            {
                break;
            }
            _ => {}
        }
    }
    ctes
}

fn is_path_or_uri_like(ident: &str) -> bool {
    ident
        .chars()
        .any(|c| matches!(c, '/' | '\\' | ':' | '*' | '?'))
}

/// Validates that `sql` is a single read-only `SELECT` or `WITH` query with no forbidden statements,
/// CLI dot-commands, dollar-quoting, replacement scans, unbalanced parentheses, or dangerous functions.
pub fn validate_read_only_sql(sql: &str) -> Result<String, Status> {
    if sql.len() > MAX_SQL_BYTES {
        return Err(Status::invalid_argument(format!(
            "SQL exceeds maximum length of {MAX_SQL_BYTES} bytes"
        )));
    }
    if sql
        .chars()
        .any(|c| c.is_ascii_control() && !matches!(c, '\t' | '\n' | '\r'))
    {
        return Err(Status::invalid_argument(
            "SQL must not contain control characters",
        ));
    }
    let tokens = scan_sql_tokens(sql)?;
    let Some(SqlToken::Word(first)) = tokens.first() else {
        return Err(Status::invalid_argument(
            "SQL must start with SELECT or WITH",
        ));
    };
    let first_upper = first.to_ascii_uppercase();
    if first_upper != "SELECT" && first_upper != "WITH" {
        return Err(Status::invalid_argument(
            "SQL must start with SELECT or WITH",
        ));
    }

    let mut paren_depth: i64 = 0;
    for tok in &tokens {
        match tok {
            SqlToken::LParen => paren_depth += 1,
            SqlToken::RParen => {
                paren_depth -= 1;
                if paren_depth < 0 {
                    return Err(Status::invalid_argument("unbalanced parentheses in SQL"));
                }
            }
            _ => {}
        }
        if let Some(ident) = tok.ident_text() {
            let upper = ident.to_ascii_uppercase();
            if is_forbidden_sql_token(&upper) {
                return Err(Status::invalid_argument(format!(
                    "forbidden SQL token {upper}"
                )));
            }
        }
    }
    if paren_depth != 0 {
        return Err(Status::invalid_argument("unbalanced parentheses in SQL"));
    }

    let cte_names = collect_cte_names(&tokens);
    let mut stack = vec![FromState::default()];
    let mut prev_word: Option<String> = None;
    let mut prev_is_func_ident = false;
    let mut is_clause = IsClause::None;
    for (idx, tok) in tokens.iter().enumerate() {
        let next = tokens.get(idx + 1);
        match tok {
            SqlToken::LParen => {
                let inherit_expect = stack.last().is_some_and(|s| s.expecting_source);
                if let Some(parent) = stack.last_mut() {
                    parent.expecting_source = false;
                    parent.just_consumed_source = false;
                }
                let is_func_call = prev_is_func_ident;
                let func_name = if is_func_call {
                    prev_word.clone()
                } else {
                    None
                };
                stack.push(FromState {
                    in_from: inherit_expect,
                    expecting_source: inherit_expect,
                    just_consumed_source: false,
                    is_func_call,
                    func_name,
                    saw_query: false,
                });
                prev_word = None;
                prev_is_func_ident = false;
                is_clause = IsClause::None;
            }
            SqlToken::RParen => {
                if stack.len() > 1 {
                    stack.pop();
                }
                if let Some(cur) = stack.last_mut() {
                    cur.just_consumed_source = false;
                }
                prev_word = None;
                prev_is_func_ident = false;
                is_clause = IsClause::None;
            }
            SqlToken::Comma => {
                if let Some(cur) = stack.last_mut() {
                    if cur.in_from {
                        cur.expecting_source = true;
                    }
                    cur.just_consumed_source = false;
                }
                prev_word = None;
                prev_is_func_ident = false;
                is_clause = IsClause::None;
            }
            SqlToken::Dot => {
                if let Some(cur) = stack.last_mut()
                    && cur.just_consumed_source
                {
                    cur.expecting_source = true;
                    cur.just_consumed_source = false;
                }
                prev_word = None;
                prev_is_func_ident = false;
                is_clause = IsClause::None;
            }
            SqlToken::Other => {
                if let Some(cur) = stack.last_mut() {
                    cur.just_consumed_source = false;
                }
                prev_word = None;
                prev_is_func_ident = false;
                is_clause = IsClause::None;
            }
            SqlToken::StringLiteral => {
                if stack.last().is_some_and(|s| s.expecting_source) {
                    return Err(Status::invalid_argument(
                        "string literal table sources are not permitted",
                    ));
                }
                if let Some(cur) = stack.last_mut() {
                    cur.just_consumed_source = false;
                }
                prev_word = None;
                prev_is_func_ident = false;
                is_clause = IsClause::None;
            }
            SqlToken::DoubleQuoted(ident) => {
                if let Some(cur) = stack.last_mut() {
                    if cur.expecting_source {
                        if matches!(next, Some(SqlToken::LParen)) {
                            return Err(Status::invalid_argument(
                                "quoted table function calls are not permitted",
                            ));
                        }
                        let lower = ident.to_ascii_lowercase();
                        let allowed =
                            TableKind::parse(&lower).is_some() || cte_names.contains(&lower);
                        if is_path_or_uri_like(ident) || !allowed {
                            return Err(Status::invalid_argument(
                                "quoted table source is not permitted",
                            ));
                        }
                        cur.expecting_source = false;
                        cur.just_consumed_source = true;
                    } else {
                        cur.just_consumed_source = false;
                    }
                }
                prev_word = None;
                prev_is_func_ident = true;
                is_clause = IsClause::None;
            }
            SqlToken::Word(word) => {
                let upper = word.to_ascii_uppercase();
                let next_is_lparen = matches!(next, Some(SqlToken::LParen));
                if let Some(cur) = stack.last_mut() {
                    let was_expecting_source = cur.expecting_source;
                    if cur.expecting_source
                        && next_is_lparen
                        && !ALLOWED_TABLE_FUNCTIONS.contains(&upper.as_str())
                    {
                        return Err(Status::invalid_argument(format!(
                            "table function {upper} is not permitted"
                        )));
                    }
                    if matches!(upper.as_str(), "SELECT" | "WITH") {
                        cur.saw_query = true;
                    }
                    let is_expr_from = upper == "FROM"
                        && (is_clause == IsClause::IsDistinct || is_from_expr_func(cur));
                    if matches!(
                        upper.as_str(),
                        "FROM"
                            | "JOIN"
                            | "TABLE"
                            | "PIVOT"
                            | "UNPIVOT"
                            | "DESCRIBE"
                            | "SUMMARIZE"
                            | "SHOW"
                    ) && !is_expr_from
                    {
                        cur.in_from = true;
                        cur.expecting_source = true;
                        cur.just_consumed_source = false;
                    } else if cur.expecting_source && matches!(upper.as_str(), "LATERAL" | "ONLY") {
                        cur.expecting_source = true;
                        cur.just_consumed_source = false;
                    } else if cur.in_from
                        && upper == "WITH"
                        && matches!(
                            next,
                            Some(SqlToken::Word(n)) if n.eq_ignore_ascii_case("ORDINALITY")
                        )
                    {
                        // Keep `cur.in_from = true` so comma-separated sources after
                        // `WITH ORDINALITY` remain validated as table sources.
                        cur.expecting_source = false;
                        cur.just_consumed_source = false;
                    } else if cur.in_from
                        && prev_word.as_deref() != Some("AS")
                        && matches!(
                            upper.as_str(),
                            "WHERE"
                                | "GROUP"
                                | "HAVING"
                                | "ORDER"
                                | "LIMIT"
                                | "OFFSET"
                                | "WINDOW"
                                | "QUALIFY"
                                | "UNION"
                                | "INTERSECT"
                                | "EXCEPT"
                                | "SET"
                                | "SELECT"
                                | "WITH"
                        )
                    {
                        cur.in_from = false;
                        cur.expecting_source = false;
                        cur.just_consumed_source = false;
                    } else {
                        cur.expecting_source = false;
                        cur.just_consumed_source = was_expecting_source;
                    }
                }
                is_clause = match (is_clause, upper.as_str()) {
                    (_, "IS") => IsClause::Is,
                    (IsClause::Is, "NOT") => IsClause::IsNot,
                    (IsClause::Is | IsClause::IsNot, "DISTINCT") => IsClause::IsDistinct,
                    _ => IsClause::None,
                };
                prev_word = Some(upper);
                prev_is_func_ident = true;
            }
        }
    }
    Ok(sql.trim().to_owned())
}

/// Token-aware scanner extracting unquoted words, double-quoted identifiers, punctuation, and
/// string literal markers while rejecting unterminated quotes/comments, semicolons, dollar signs,
/// `E'...'` escape strings, and lines starting with CLI dot-commands outside single-quoted strings.
fn scan_sql_tokens(sql: &str) -> Result<Vec<SqlToken>, Status> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut line_start = true;
    let mut tokens = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\n' | b'\r' => {
                line_start = true;
                i += 1;
            }
            b' ' | b'\t' | b'\x0b' | b'\x0c' => {
                i += 1;
            }
            b'.' if line_start => {
                return Err(Status::invalid_argument(
                    "CLI dot-commands are not permitted in analytics queries",
                ));
            }
            b'.' => {
                line_start = false;
                tokens.push(SqlToken::Dot);
                i += 1;
            }
            b'$' => {
                return Err(Status::invalid_argument(
                    "dollar characters are not permitted outside string literals",
                ));
            }
            b',' => {
                line_start = false;
                tokens.push(SqlToken::Comma);
                i += 1;
            }
            b'(' => {
                line_start = false;
                tokens.push(SqlToken::LParen);
                i += 1;
            }
            b')' => {
                line_start = false;
                tokens.push(SqlToken::RParen);
                i += 1;
            }
            b'\'' => {
                line_start = false;
                i += 1;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                if !closed {
                    return Err(Status::invalid_argument("unterminated string literal"));
                }
                tokens.push(SqlToken::StringLiteral);
            }
            b'"' => {
                line_start = false;
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            ident.push('"');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let rest = &sql[i..];
                        let ch = rest
                            .chars()
                            .next()
                            .ok_or_else(|| Status::invalid_argument("invalid UTF-8 in SQL"))?;
                        ident.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed {
                    return Err(Status::invalid_argument("unterminated quoted identifier"));
                }
                if !ident.is_empty() {
                    tokens.push(SqlToken::DoubleQuoted(ident));
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut depth = 1usize;
                while depth > 0 {
                    if i + 1 >= bytes.len() {
                        return Err(Status::invalid_argument("unterminated block comment"));
                    }
                    if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            b';' => {
                return Err(Status::invalid_argument(
                    "semicolons are not permitted in analytics queries",
                ));
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                line_start = false;
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &sql[start..i];
                if word.eq_ignore_ascii_case("E") && bytes.get(i) == Some(&b'\'') {
                    return Err(Status::invalid_argument(
                        "escape string literals (E'...') are not permitted",
                    ));
                }
                tokens.push(SqlToken::Word(word.to_owned()));
            }
            _ => {
                line_start = false;
                let ch = sql[i..]
                    .chars()
                    .next()
                    .ok_or_else(|| Status::invalid_argument("invalid UTF-8 in SQL"))?;
                i += ch.len_utf8();
                tokens.push(SqlToken::Other);
            }
        }
    }
    Ok(tokens)
}

/// Returns canonical [`TableKind`]s referenced outside string literals and comments in `sql`.
pub fn detect_referenced_tables(sql: &str) -> Vec<TableKind> {
    let Ok(tokens) = scan_sql_tokens(sql) else {
        return vec![
            TableKind::Events,
            TableKind::Logs,
            TableKind::Spans,
            TableKind::Metrics,
        ];
    };
    let mut found = BTreeSet::new();
    for tok in tokens {
        if let Some(ident) = tok.ident_text()
            && let Some(table) = TableKind::parse(&ident.to_ascii_lowercase())
        {
            found.insert(table);
        }
    }
    found.into_iter().collect()
}

fn validate_id(label: &str, value: &str) -> Result<(), Status> {
    if value.is_empty() || value.contains('\0') || value.chars().any(char::is_control) {
        return Err(Status::invalid_argument(format!("invalid {label}")));
    }
    Ok(())
}

fn validate_dataset_s3_path(
    tenant: &str,
    dataset_id: &str,
    s3_path: &str,
    expected_file_id: Option<&str>,
) -> Result<(), Status> {
    validate_s3_path(s3_path)?;
    let prefix = format!("{tenant}/{dataset_id}/");
    let rest = s3_path
        .strip_prefix(&prefix)
        .ok_or_else(|| Status::invalid_argument("s3_path does not belong to dataset"))?;
    if rest == "_catalog" || rest.starts_with("_catalog/") {
        return Err(Status::invalid_argument(
            "s3_path must not reference _catalog/",
        ));
    }
    if let Some(file_id) = expected_file_id {
        let suffix = format!("/{file_id}.parquet");
        if !s3_path.ends_with(&suffix) {
            return Err(Status::invalid_argument(
                "s3_path filename does not match file_id",
            ));
        }
    }
    Ok(())
}

fn validate_s3_path(path: &str) -> Result<(), Status> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path.chars().any(char::is_control)
        || !path.ends_with(".parquet")
    {
        return Err(Status::invalid_argument(format!(
            "invalid s3_path {path:?}"
        )));
    }
    let mut segments = path.split('/').peekable();
    while let Some(seg) = segments.next() {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(Status::invalid_argument(format!(
                "invalid s3_path segment {seg:?}"
            )));
        }
        if segments.peek().is_none() && seg == ".parquet" {
            return Err(Status::invalid_argument(format!(
                "invalid s3_path filename {seg:?}"
            )));
        }
    }
    Ok(())
}

fn is_leap_year(year: u32) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn validate_dt(dt: &str) -> Result<(), Status> {
    let bytes = dt.as_bytes();
    let valid = bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit)
        && {
            let year = dt[0..4].parse::<u32>().unwrap_or(0);
            let month = dt[5..7].parse::<u32>().unwrap_or(0);
            let day = dt[8..10].parse::<u32>().unwrap_or(0);
            year >= 1
                && (1..=12).contains(&month)
                && (1..=days_in_month(year, month)).contains(&day)
        };
    if !valid {
        return Err(Status::invalid_argument(format!(
            "invalid partition date {dt:?}, expected valid YYYY-MM-DD"
        )));
    }
    Ok(())
}

fn crypto_to_status(err: CryptoError) -> Status {
    match err {
        CryptoError::Corruption(msg) => Status::data_loss(msg),
        CryptoError::Unavailable(msg) => Status::unavailable(msg),
        CryptoError::Revoked { tenant, region } => Status::permission_denied(format!(
            "key revoked for tenant {tenant} in region {region}"
        )),
        CryptoError::RegionDenied { worker, region } => {
            Status::permission_denied(format!("dataset {worker} denied access in region {region}"))
        }
        CryptoError::NotFound(msg) => Status::not_found(msg),
        CryptoError::InvalidInput(msg) => Status::invalid_argument(msg),
    }
}

fn outcome_label(status: &Status) -> &'static str {
    match status.code() {
        tonic::Code::InvalidArgument => "invalid",
        tonic::Code::NotFound => "not_found",
        tonic::Code::PermissionDenied => "denied",
        tonic::Code::Aborted => "conflict",
        tonic::Code::ResourceExhausted => "throttled",
        tonic::Code::DeadlineExceeded => "timeout",
        tonic::Code::FailedPrecondition => "precondition",
        tonic::Code::DataLoss => "corruption",
        _ => "error",
    }
}

fn tier_label(tier: u32) -> &'static str {
    match tier {
        0 => "t0",
        1 => "t1",
        2 => "t2",
        _ => "other",
    }
}

/// Regional stateless `AnalyticsQuery` gRPC service hosted on `bedrock-compute`.
pub struct AnalyticsQueryService {
    config: AnalyticsQueryConfig,
    local_region: String,
    datasets: Arc<dyn DatasetLookup>,
    planner: Arc<dyn CatalogPlanner>,
    io: Arc<dyn ParquetObjectIo>,
    keys: Arc<AnalyticsKeyResolver>,
    engine: Arc<dyn QueryEngine>,
    metrics: Option<AnalyticsMetrics>,
    query_sem: Arc<Semaphore>,
    compact_sem: Arc<Semaphore>,
}

impl AnalyticsQueryService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: AnalyticsQueryConfig,
        local_region: impl Into<String>,
        datasets: Arc<dyn DatasetLookup>,
        planner: Arc<dyn CatalogPlanner>,
        io: Arc<dyn ParquetObjectIo>,
        keys: Arc<AnalyticsKeyResolver>,
        engine: Arc<dyn QueryEngine>,
    ) -> Self {
        let query_sem = Arc::new(Semaphore::new(config.max_concurrent_queries.max(1)));
        let compact_sem = Arc::new(Semaphore::new(config.max_concurrent_compactions.max(1)));
        Self {
            config,
            local_region: local_region.into(),
            datasets,
            planner,
            io,
            keys,
            engine,
            metrics: None,
            query_sem,
            compact_sem,
        }
    }

    pub fn with_metrics(mut self, metrics: AnalyticsMetrics) -> Self {
        self.metrics = Some(metrics);
        self
    }

    async fn load_dataset_for_region(
        &self,
        dataset_id: &str,
        owner: &str,
        min_revision: u64,
    ) -> Result<AnalyticsDataset, Status> {
        let (record, found_rev) = self.datasets.read_dataset(dataset_id, min_revision).await?;
        if found_rev < min_revision {
            return Err(Status::unavailable(format!(
                "dataset directory at revision {found_rev}, below {min_revision}"
            )));
        }
        let Some(dataset) = record else {
            return Err(Status::not_found("analytics dataset not found"));
        };
        if dataset.tenant != owner {
            return Err(Status::not_found("analytics dataset not found"));
        }
        if dataset.home_region != self.local_region {
            return Err(Status::failed_precondition(format!(
                "analytics dataset belongs to region {}, not {}",
                dataset.home_region, self.local_region
            )));
        }
        Ok(dataset)
    }

    async fn resolve_parquet_key(
        &self,
        dataset_id: &str,
        version: Option<KeyVersion>,
        min_revision: u64,
    ) -> Result<(KeyVersion, DerivedKey), Status> {
        let (kv, dek) = self
            .keys
            .resolve(dataset_id, version, min_revision)
            .await
            .map_err(|err| {
                self.keys.record_aead_failure(&err);
                crypto_to_status(err)
            })?;
        Ok((kv, derive_parquet_key(&dek, dataset_id, kv)))
    }

    async fn run_query(&self, req: QueryRequest) -> Result<QueryReply, Status> {
        validate_id("dataset_id", &req.dataset_id)?;
        validate_id("owner", &req.owner)?;
        let validated_sql = validate_read_only_sql(&req.sql)?;
        if req.start_ts_ns != 0 && req.end_ts_ns != 0 && req.start_ts_ns > req.end_ts_ns {
            return Err(Status::invalid_argument("start_ts_ns must be <= end_ts_ns"));
        }
        let max_rows = if req.max_rows == 0 {
            self.config.max_rows_cap
        } else {
            req.max_rows.min(self.config.max_rows_cap)
        };

        let dataset = self
            .load_dataset_for_region(&req.dataset_id, &req.owner, req.min_revision)
            .await?;

        let _permit = self
            .query_sem
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("analytics query concurrency limit reached"))?;

        let tables = detect_referenced_tables(&validated_sql);
        let mut files = Vec::new();
        let mut bytes_scanned = 0u64;
        for table in tables {
            let planned = self
                .planner
                .plan_query(
                    &req.dataset_id,
                    &dataset,
                    table,
                    req.start_ts_ns,
                    req.end_ts_ns,
                )
                .await?;
            for mf in planned {
                if files.len() >= MAX_QUERY_FILES {
                    return Err(Status::resource_exhausted(format!(
                        "query exceeds maximum of {MAX_QUERY_FILES} files"
                    )));
                }
                validate_id("file_id", &mf.file_id)?;
                validate_dataset_s3_path(
                    &dataset.tenant,
                    &req.dataset_id,
                    &mf.s3_path,
                    Some(&mf.file_id),
                )?;
                let mf_table = TableKind::from_proto(mf.table)?;
                if mf_table != table {
                    return Err(Status::data_loss(format!(
                        "catalog returned table {} while planning {}",
                        mf_table.as_str(),
                        table.as_str()
                    )));
                }
                let _ = KeyVersion::new(mf.key_version).map_err(crypto_to_status)?;
                bytes_scanned = bytes_scanned.saturating_add(mf.byte_size);
                files.push(QueryFile {
                    file_id: mf.file_id,
                    s3_path: mf.s3_path,
                    table: mf_table,
                    key_version: mf.key_version,
                    byte_size: mf.byte_size,
                });
            }
        }
        let files_scanned = u32::try_from(files.len()).unwrap_or(u32::MAX);

        let key_versions: BTreeSet<u32> = files.iter().map(|f| f.key_version).collect();
        let mut keys = BTreeMap::new();
        for ver in key_versions {
            let kv = KeyVersion::new(ver).map_err(crypto_to_status)?;
            let (_, derived) = self
                .resolve_parquet_key(&req.dataset_id, Some(kv), req.min_revision)
                .await?;
            keys.insert(ver, derived);
        }

        let timeout = Duration::from_millis(self.config.query_timeout_ms);
        let exec = QueryExecution {
            validated_sql,
            files,
            keys,
            max_rows,
            timeout,
            presign_ttl: Duration::from_secs(self.config.presign_ttl_secs),
            memory_limit: self.config.duckdb_memory_limit.clone(),
            threads: self.config.duckdb_threads,
        };
        let result = tokio::time::timeout(timeout, self.engine.execute(exec))
            .await
            .map_err(|_| Status::deadline_exceeded("analytics query timed out"))?
            .inspect_err(|status| {
                if status.code() == tonic::Code::DataLoss {
                    self.keys
                        .record_aead_failure(&CryptoError::Corruption(status.message().to_owned()));
                }
            })?;

        Ok(QueryReply {
            columns: result.columns,
            rows_json: result.rows_json,
            files_scanned,
            bytes_scanned,
            truncated: result.truncated,
        })
    }

    async fn run_compact(&self, req: CompactRequest) -> Result<CompactReply, Status> {
        validate_id("dataset_id", &req.dataset_id)?;
        validate_id("owner", &req.owner)?;
        let table = TableKind::from_proto(req.table)?;
        if !(1..=2).contains(&req.target_tier) {
            return Err(Status::invalid_argument("target_tier must be 1 or 2"));
        }
        if req.input_files.is_empty() {
            return Err(Status::invalid_argument(
                "compaction input_files must not be empty",
            ));
        }
        if req.input_files.len() > MAX_COMPACTION_FILES {
            return Err(Status::resource_exhausted(format!(
                "compaction input_files exceeds maximum of {MAX_COMPACTION_FILES}"
            )));
        }
        validate_dt(&req.output_dt)?;
        if req.output_hr > 23 {
            return Err(Status::invalid_argument("output_hr must be in 0..=23"));
        }

        let mut seen_ids = BTreeSet::new();
        let mut declared_bytes = 0u64;
        for input in &req.input_files {
            validate_id("input file_id", &input.file_id)?;
            if !seen_ids.insert(input.file_id.as_str()) {
                return Err(Status::invalid_argument(format!(
                    "duplicate input file_id {:?}",
                    input.file_id
                )));
            }
            validate_s3_path(&input.s3_path)?;
            let _ = KeyVersion::new(input.key_version).map_err(crypto_to_status)?;
            declared_bytes = declared_bytes
                .checked_add(input.byte_size)
                .ok_or_else(|| Status::invalid_argument("compaction input byte_size overflow"))?;
        }
        if declared_bytes > self.config.max_compaction_bytes {
            return Err(Status::resource_exhausted(format!(
                "compaction input bytes {declared_bytes} exceeds limit {}",
                self.config.max_compaction_bytes
            )));
        }

        let dataset = self
            .load_dataset_for_region(&req.dataset_id, &req.owner, 0)
            .await?;
        if dataset.dataset_state()? != bedrock_lib::analytics::DatasetState::Active {
            return Err(Status::failed_precondition("analytics dataset is deleting"));
        }
        for input in &req.input_files {
            validate_dataset_s3_path(
                &dataset.tenant,
                &req.dataset_id,
                &input.s3_path,
                Some(&input.file_id),
            )?;
        }

        let permit = self.compact_sem.clone().try_acquire_owned().map_err(|_| {
            Status::resource_exhausted("analytics compaction concurrency limit reached")
        })?;

        let mut input_keys: BTreeMap<u32, DerivedKey> = BTreeMap::new();
        let mut fetched_inputs: Vec<(String, u32, Bytes)> =
            Vec::with_capacity(req.input_files.len());
        let mut fetched_bytes = 0u64;
        for input in req.input_files {
            if let std::collections::btree_map::Entry::Vacant(entry) =
                input_keys.entry(input.key_version)
            {
                let kv = KeyVersion::new(input.key_version).map_err(crypto_to_status)?;
                let (_, derived) = self
                    .resolve_parquet_key(&req.dataset_id, Some(kv), 0)
                    .await?;
                entry.insert(derived);
            }
            let remaining = self
                .config
                .max_compaction_bytes
                .saturating_sub(fetched_bytes);
            let raw = self.io.get_object(&input.s3_path, remaining).await?;
            fetched_bytes = fetched_bytes.saturating_add(raw.len() as u64);
            if fetched_bytes > self.config.max_compaction_bytes {
                return Err(Status::resource_exhausted(
                    "fetched compaction bytes exceed limit",
                ));
            }
            fetched_inputs.push((input.file_id, input.key_version, raw));
        }

        let target_ver = if req.key_version == 0 {
            None
        } else {
            Some(KeyVersion::new(req.key_version).map_err(crypto_to_status)?)
        };
        let (out_kv, out_key) = self
            .resolve_parquet_key(&req.dataset_id, target_ver, 0)
            .await?;

        let new_file_id = bedrock_lib::uuidv7();
        let tenant = dataset.tenant;
        let dataset_id = req.dataset_id;
        let compact_work = bedrock_lib::blocking(move || {
            // Keep the semaphore permit alive inside the blocking pool even if the RPC future is dropped.
            let held_permit = permit;
            let mut merged: Option<RowBatch> = None;
            for (file_id, key_version, raw) in fetched_inputs {
                let key = input_keys.get(&key_version).ok_or_else(|| {
                    (
                        None,
                        Status::internal("missing resolved compaction input key"),
                    )
                })?;
                let batch = read_encrypted_parquet(raw, table, key, Some(&file_id))
                    .map_err(|err| (Some(err), Status::internal("decode failed")))?;
                match &mut merged {
                    None => merged = Some(batch),
                    Some(dst) => append_batch(dst, batch).map_err(|s| (None, s))?,
                }
            }
            drop(input_keys);

            let Some(mut merged) = merged else {
                return Err((None, Status::invalid_argument("no compaction inputs")));
            };
            if merged.is_empty() {
                return Err((
                    None,
                    Status::data_loss("compaction inputs produced zero rows"),
                ));
            }
            merged.sort_by_timestamp();

            let (parquet_bytes, stats) = write_encrypted_parquet(&merged, &out_key, &new_file_id)
                .map_err(|err| (None, crypto_to_status(err)))?;
            let s3_path = object_path(&tenant, &dataset_id, stats.min_ts_ns, &new_file_id)
                .map_err(|s| (None, s))?;
            Ok((held_permit, new_file_id, parquet_bytes, stats, s3_path))
        })
        .await
        .map_err(|_| Status::internal("compaction blocking task panicked"))?;

        let (_permit, new_file_id, parquet_bytes, stats, s3_path) = match compact_work {
            Ok(out) => out,
            Err((Some(crypto_err), _)) => {
                self.keys.record_aead_failure(&crypto_err);
                return Err(crypto_to_status(crypto_err));
            }
            Err((None, status)) => return Err(status),
        };
        let byte_size = parquet_bytes.len() as u64;
        self.io.put_object(&s3_path, parquet_bytes).await?;

        let created_at_ms = i64::try_from(bedrock_lib::wall_ms()).unwrap_or(i64::MAX);
        Ok(CompactReply {
            output_files: vec![ManifestFileInput {
                file_id: new_file_id,
                table: table.to_proto() as i32,
                dt: req.output_dt,
                hr: req.output_hr,
                s3_path,
                tier: req.target_tier,
                key_version: out_kv.get(),
                row_count: stats.row_count,
                byte_size,
                min_ts_ns: stats.min_ts_ns,
                max_ts_ns: stats.max_ts_ns,
                stats_json: stats.to_json(),
                committed_at_min_ms: stats.committed_at_min_ms,
                created_at_ms,
            }],
        })
    }
}

#[tonic::async_trait]
impl AnalyticsQuery for AnalyticsQueryService {
    async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&[GATEWAY, COMPUTE, ANALYTICS], None)?;
        }
        let started = bedrock_lib::monotonic_now();
        let result = self.run_query(request.into_inner()).await;
        if let Some(metrics) = &self.metrics {
            let outcome = match &result {
                Ok(_) => "ok",
                Err(status) => outcome_label(status),
            };
            metrics.record_query("query", outcome, started.elapsed().as_secs_f64());
        }
        result.map(Response::new)
    }

    async fn compact(
        &self,
        request: Request<CompactRequest>,
    ) -> Result<Response<CompactReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&[GATEWAY, COMPUTE, ANALYTICS], None)?;
        }
        let tier = tier_label(request.get_ref().target_tier);
        let result = self.run_compact(request.into_inner()).await;
        if let Some(metrics) = &self.metrics {
            let outcome = match &result {
                Ok(_) => "ok",
                Err(status) => outcome_label(status),
            };
            metrics.record_compaction(tier, outcome);
        }
        result.map(Response::new)
    }
}

#[cfg(test)]
#[path = "../tests/unit/analytics_query.rs"]
mod tests;
