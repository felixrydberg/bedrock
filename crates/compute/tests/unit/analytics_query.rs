use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bedrock_lib::analytics::catalog::MemoryCatalogStore;
use bedrock_lib::analytics::pb::{
    CompactFileInput, CompactRequest, ManifestFile, ManifestFileInput, QueryRequest,
};
use bedrock_lib::analytics::{
    AnalyticsDataset, CatalogError, DatasetState, EventRow, FileStats, QueryPlanRequest,
    RegisterOutcome, RowBatch, S3Catalog, S3CatalogConfig, TableKind, object_path,
    read_encrypted_parquet, write_encrypted_parquet,
};
use bedrock_lib::crypto::analytics::{
    AnalyticsDatasetKeys, AnalyticsKeyVersion, derive_parquet_key,
};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::records::{KeyVersionEntry, RecordState, TenantKeyRecord};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{Dek, KekRef, KeyProvider, KeyVersion, RegionKeyProviders};
use bedrock_lib::s3::S3Config;
use tonic::Code;

use super::*;

struct FakeDatasets {
    datasets: Mutex<BTreeMap<String, AnalyticsDataset>>,
}

#[async_trait]
impl DatasetLookup for FakeDatasets {
    async fn read_dataset(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<(Option<AnalyticsDataset>, u64), Status> {
        let ds = self.datasets.lock().unwrap().get(dataset_id).cloned();
        Ok((ds, min_revision.max(1)))
    }
}

struct FakePlanner {
    files: Mutex<BTreeMap<TableKind, Vec<ManifestFile>>>,
}

#[async_trait]
impl CatalogPlanner for FakePlanner {
    async fn plan_query(
        &self,
        _dataset_id: &str,
        _dataset: &AnalyticsDataset,
        table: TableKind,
        _start_ts_ns: i64,
        _end_ts_ns: i64,
    ) -> Result<Vec<ManifestFile>, Status> {
        Ok(self
            .files
            .lock()
            .unwrap()
            .get(&table)
            .cloned()
            .unwrap_or_default())
    }
}

struct TestEnv {
    dataset_id: String,
    tenant: String,
    region: String,
    datasets: Arc<FakeDatasets>,
    planner: Arc<FakePlanner>,
    io: Arc<MemoryParquetIo>,
    keys: Arc<AnalyticsKeyResolver>,
    tenants: Arc<Mutex<BTreeMap<(String, String), TenantKeyRecord>>>,
    deks: BTreeMap<u32, Dek>,
    service: AnalyticsQueryService,
}

async fn setup_env(config: AnalyticsQueryConfig) -> TestEnv {
    let dataset_id = "eu_aaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned();
    let tenant = "0123456789abcdef0123456789abcdef".to_owned();
    let region = "eu".to_owned();

    let sim_eu = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let kek = KekRef::new("sim://eu/analytics").unwrap();
    let dek1 = Dek::from_bytes([0x11; 32]);
    let dek2 = Dek::from_bytes([0x22; 32]);
    let w1 = sim_eu.wrap(&kek, &dek1).await.unwrap();
    let w2 = sim_eu.wrap(&kek, &dek2).await.unwrap();

    let providers = Arc::new(RegionKeyProviders::new().with_region("eu", sim_eu.clone()));
    let key_records = Arc::new(Mutex::new(BTreeMap::from([(
        dataset_id.clone(),
        AnalyticsDatasetKeys {
            format_version: 1,
            tenant_id: tenant.clone(),
            dataset_id: dataset_id.clone(),
            home_region: region.clone(),
            active_version: 2,
            versions: vec![
                AnalyticsKeyVersion {
                    key_version: 1,
                    wrapped_dek: w1.into_bytes(),
                    kek_ref: kek.as_str().to_owned(),
                    created_at_ms: 1000,
                },
                AnalyticsKeyVersion {
                    key_version: 2,
                    wrapped_dek: w2.into_bytes(),
                    kek_ref: kek.as_str().to_owned(),
                    created_at_ms: 2000,
                },
            ],
            updated_at_ms: 2000,
        },
    )])));
    let tenants = Arc::new(Mutex::new(BTreeMap::new()));
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let keys = Arc::new(AnalyticsKeyResolver::in_memory(
        cache,
        providers.clone(),
        &region,
        key_records.clone(),
        tenants.clone(),
    ));

    let datasets = Arc::new(FakeDatasets {
        datasets: Mutex::new(BTreeMap::from([(
            dataset_id.clone(),
            AnalyticsDataset {
                version: 1,
                tenant: tenant.clone(),
                name: "app-events".into(),
                home_region: region.clone(),
                retention_days: 30,
                state: DatasetState::Active as i32,
                created_at_ms: 1000,
            },
        )])),
    });
    let planner = Arc::new(FakePlanner {
        files: Mutex::new(BTreeMap::new()),
    });
    let io = Arc::new(MemoryParquetIo::new());
    let engine = Arc::new(InMemoryQueryEngine::new(io.clone()));
    let service = AnalyticsQueryService::new(
        config,
        &region,
        datasets.clone(),
        planner.clone(),
        io.clone(),
        keys.clone(),
        engine,
    );

    let mut deks = BTreeMap::new();
    deks.insert(1, dek1);
    deks.insert(2, dek2);

    TestEnv {
        dataset_id,
        tenant,
        region,
        datasets,
        planner,
        io,
        keys,
        tenants,
        deks,
        service,
    }
}

fn write_events_file(
    env: &TestEnv,
    file_id: &str,
    key_version: u32,
    rows: Vec<EventRow>,
) -> ManifestFile {
    let dek = env.deks.get(&key_version).unwrap();
    let derived = derive_parquet_key(dek, &env.dataset_id, KeyVersion::new(key_version).unwrap());
    let batch = RowBatch::Events(rows);
    let (bytes, stats) = write_encrypted_parquet(&batch, &derived, file_id).unwrap();
    let path = object_path(&env.tenant, &env.dataset_id, stats.min_ts_ns, file_id).unwrap();
    let byte_size = bytes.len() as u64;
    env.io.insert(path.clone(), bytes);
    ManifestFile {
        file_id: file_id.into(),
        table: TableKind::Events.to_proto() as i32,
        dt: "2026-01-01".into(),
        hr: 0,
        s3_path: path,
        tier: 0,
        key_version,
        row_count: stats.row_count,
        byte_size,
        min_ts_ns: stats.min_ts_ns,
        max_ts_ns: stats.max_ts_ns,
        stats_json: stats.to_json(),
        committed_at_min_ms: stats.committed_at_min_ms,
        created_at_ms: 1000,
        ..Default::default()
    }
}

fn event_row(ts_ns: i64, committed_at_ms: i64, name: &str, val: f64) -> EventRow {
    EventRow {
        timestamp_ns: ts_ns,
        committed_at_ms,
        event_name: name.into(),
        index_key: Some("idx-a".into()),
        value: Some(val),
        attributes_json: Some(r#"{"env":"prod"}"#.into()),
    }
}

#[test]
fn config_debug_redacts_s3_secret() {
    let cfg = AnalyticsQueryConfig {
        s3: Some(S3Config {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "bedrock-analytics-eu".into(),
            region: "eu".into(),
            access_key_id: "AKIA_TEST".into(),
            secret_access_key: "TOP_SECRET_S3_KEY".into(),
            max_attempts: 3,
            attempt_timeout_ms: 5_000,
        }),
        ..Default::default()
    };
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("TOP_SECRET_S3_KEY"));
    assert!(cfg.validate().is_ok());
}

#[test]
fn sql_validator_enforces_read_only_safety() {
    // Valid SELECT and WITH queries, including forbidden words inside string literals and comments.
    assert!(validate_read_only_sql("SELECT * FROM events").is_ok());
    assert!(
        validate_read_only_sql(
            "/* lead comment */ WITH cte AS (SELECT * FROM events) SELECT * FROM cte"
        )
        .is_ok()
    );
    assert!(
        validate_read_only_sql("SELECT * FROM events WHERE event_name = 'DROP COPY PRAGMA; -- ok'")
            .is_ok()
    );
    assert!(
        validate_read_only_sql("SELECT * FROM events WHERE event_name = 'it''s DELETE ok'").is_ok()
    );
    assert!(validate_read_only_sql("SELECT * FROM range(3)").is_ok());
    assert!(
        validate_read_only_sql("SELECT * FROM events JOIN unnest([1,2]) AS t(x) ON true").is_ok()
    );
    assert!(
        validate_read_only_sql("SELECT * FROM logs WHERE service_name IS DISTINCT FROM 'x'")
            .is_ok()
    );
    assert!(
        validate_read_only_sql("SELECT * FROM logs WHERE service_name IS NOT DISTINCT FROM 'x'")
            .is_ok()
    );
    assert!(validate_read_only_sql("SELECT trim('x' FROM 'xxx') FROM events").is_ok());
    assert!(validate_read_only_sql("SELECT extract(year FROM timestamp) FROM events").is_ok());
    assert!(validate_read_only_sql("SELECT events.timestamp FROM events").is_ok());
    assert!(validate_read_only_sql("SELECT substring(body FROM 1 FOR 3) FROM logs").is_ok());
    assert_eq!(
        detect_referenced_tables("SELECT * FROM events WHERE body = 'logs spans'"),
        vec![TableKind::Events]
    );
    assert_eq!(
        detect_referenced_tables(r#"SELECT * FROM "metrics""#),
        vec![TableKind::Metrics]
    );

    // Rejected queries.
    let bad = [
        "",
        "   ",
        "SELECT 1; SELECT 2",
        "PRAGMA table_info('events')",
        "COPY events TO '/tmp/out.csv'",
        "SELECT * FROM read_parquet('/etc/passwd')",
        "SELECT * FROM read_csv('/etc/passwd')",
        "SELECT * FROM read_csv_auto('/etc/passwd')",
        "SELECT * FROM read_json('/etc/passwd')",
        "SELECT * FROM read_text('/etc/passwd')",
        "SELECT * FROM read_blob('/etc/passwd')",
        "SELECT * FROM glob('/*')",
        "SELECT * FROM parquet_scan('a.parquet')",
        "SELECT * FROM parquet_metadata('a.parquet')",
        "SELECT * FROM sqlite_scan('a.db', 't')",
        "SELECT * FROM postgres_scan('dbname=x', 'public', 't')",
        "SELECT * FROM mysql_scan('db', 't')",
        "SELECT * FROM sniff_csv('/etc/passwd')",
        "SELECT * FROM custom_scan('x')",
        "SELECT * FROM query('SELECT 1')",
        "SELECT * FROM query_table('events')",
        "SELECT * FROM duckdb_settings()",
        "SELECT * FROM duckdb_secrets()",
        "SELECT * FROM pragma_version()",
        "SELECT which_secret('http://x', 's3')",
        "SELECT current_setting('memory_limit')",
        "SELECT getenv('AWS_SECRET_ACCESS_KEY')",
        "SELECT /* hidden */ DROP TABLE events",
        "/* nested /* comment */ */ DELETE FROM events",
        "SELECT * FROM \"read_parquet\"('/etc/passwd')",
        "SELECT * FROM 'http://169.254.169.254/latest/meta-data/'",
        "SELECT * FROM ('http://169.254.169.254/latest/meta-data/')",
        "SELECT * FROM events JOIN 'http://169.254.169.254/' ON true",
        "SELECT * FROM events, 'http://169.254.169.254/latest/meta-data/'",
        "SELECT * FROM events e, 'http://169.254.169.254/latest/meta-data/'",
        "SELECT * FROM events JOIN LATERAL 'http://169.254.169.254/' ON true",
        "SELECT * FROM (TABLE 'http://169.254.169.254/latest/meta-data/')",
        "SELECT * FROM (TABLE \"http://169.254.169.254/latest/meta-data/\")",
        "SELECT * FROM events, VALUES ('a'), 'http://169.254.169.254/latest/meta-data/'",
        "SELECT * FROM json_execute_serialized_sql(json_serialize_sql('SELECT * FROM read_text(''http://host/x'')'))",
        "SELECT * FROM range(1) WITH ORDINALITY, 'http://host/x.parquet'",
        "SELECT * FROM custom_tbl_fn(1)",
        "SELECT * FROM \"events\"()",
        "SELECT * FROM main.custom_tbl_fn('http://host/x.parquet')",
        "SELECT * FROM main.\"events\"()",
        "SELECT * FROM main.\"http://169.254.169.254/latest/meta-data/\"",
        "SELECT * FROM system.main.some_unlisted_fn('http://host/x.parquet')",
        "SELECT * FROM logs WHERE x IS DISTINCT = FROM 'http://host/x.parquet'",
        "SELECT * FROM events AS select, 'http://host/x.parquet'",
        "SELECT * FROM events WHERE event_name IN (SELECT event_name FROM 'http://host/x.parquet')",
        "SELECT * FROM events WHERE event_name IS DISTINCT FROM (SELECT event_name FROM 'http://host/x.parquet')",
        "SELECT trim('x' FROM (SELECT event_name FROM 'http://host/x.parquet')) FROM events",
        "SELECT * FROM (SELECT * FROM 'http://host/x.parquet')",
        "SELECT * FROM \"http://169.254.169.254/latest/meta-data/\"",
        "SELECT * FROM \"/etc/passwd\"",
        "SELECT * FROM \"other_unknown_table\"",
        "SELECT 1 --\r; DROP TABLE events",
        "SELECT * FROM events --\r, 'http://169.254.169.254/'",
        "SELECT 1\n\x0b.shell id",
        "SELECT 1) LIMIT 999999999 --",
        "SELECT (1 + 2",
        "DESCRIBE events",
        "SUMMARIZE events",
        "SHOW TABLES",
        "PIVOT events ON event_name",
        "EXPLAIN SELECT * FROM events",
        "SELECT * FROM iceberg_metadata('x')",
        "SELECT http_get('http://169.254.169.254/')",
        "SELECT * FROM s3_list('s3://bucket/')",
        "SELECT * FROM azure_scan('x')",
        "SELECT * FROM delta_scan('x')",
        "SELECT * FROM gcs_read('x')",
        "SELECT * FROM st_read('/etc/passwd')",
        "SELECT $$');\n.shell id\n--$$",
        "SELECT $tag$');\n.shell id\n--$tag$",
        "SELECT E'\\x27); .shell id'",
        "SELECT 1\n.shell id",
        "SELECT 1\n  .system id",
        "/* ok */\n.read /etc/passwd",
        "\"SELECT\" 1",
        "EXECUTE stmt",
        "PREPARE stmt AS SELECT 1",
        "SELECT 'unterminated",
        "SELECT \"unterminated",
        "SELECT /* unterminated",
        "INSERT INTO events VALUES (1)",
        "UPDATE events SET value = 1",
        "CREATE TABLE evil (a INT)",
        "ATTACH '/tmp/x.db'",
        "SET memory_limit = '10GB'",
    ];
    for q in bad {
        let err = validate_read_only_sql(q).unwrap_err();
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "expected rejection for {q:?}"
        );
    }

    let huge = format!("SELECT '{}'", "a".repeat(MAX_SQL_BYTES + 1));
    assert_eq!(
        validate_read_only_sql(&huge).unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn memory_limit_validation() {
    assert_eq!(validate_memory_limit("512MB").unwrap(), "512MB");
    assert_eq!(validate_memory_limit("2 GiB").unwrap(), "2GIB");
    assert!(validate_memory_limit("2\tGiB").is_err());
    assert!(validate_memory_limit("2  MB").is_err());
    assert!(validate_memory_limit("0MB").is_err());
    assert!(validate_memory_limit("512MB'; DROP TABLE x; --").is_err());
    assert!(validate_memory_limit("128XY").is_err());
}

#[test]
fn catalog_error_mapping_to_grpc_status() {
    assert_eq!(
        catalog_to_status(CatalogError::InvalidInput("bad".into())).code(),
        Code::InvalidArgument
    );
    assert_eq!(
        catalog_to_status(CatalogError::NotFound("missing".into())).code(),
        Code::NotFound
    );
    assert_eq!(
        catalog_to_status(CatalogError::Conflict("etag".into())).code(),
        Code::Aborted
    );
    assert_eq!(
        catalog_to_status(CatalogError::Purging("purging".into())).code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        catalog_to_status(CatalogError::Corruption("corrupt".into())).code(),
        Code::DataLoss
    );
    assert_eq!(
        catalog_to_status(CatalogError::Unavailable("down".into())).code(),
        Code::Unavailable
    );
    assert_eq!(
        catalog_to_status(CatalogError::Crypto(CryptoError::Revoked {
            tenant: "t".into(),
            region: "eu".into(),
        }))
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        catalog_to_status(CatalogError::Crypto(CryptoError::RegionDenied {
            worker: "d".into(),
            region: "eu".into(),
        }))
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        catalog_to_status(CatalogError::Crypto(CryptoError::NotFound("k".into()))).code(),
        Code::NotFound
    );
    assert_eq!(
        catalog_to_status(CatalogError::Crypto(CryptoError::InvalidInput("k".into()))).code(),
        Code::InvalidArgument
    );
    assert_eq!(
        catalog_to_status(CatalogError::Crypto(CryptoError::Corruption("k".into()))).code(),
        Code::DataLoss
    );
    assert_eq!(
        catalog_to_status(CatalogError::Crypto(CryptoError::Unavailable("k".into()))).code(),
        Code::Unavailable
    );
    assert_eq!(outcome_label(&Status::aborted("etag conflict")), "conflict");
}

struct S3CatalogTestEnv {
    dataset_id: String,
    tenant: String,
    region: String,
    dataset: AnalyticsDataset,
    sim_eu: Arc<SimKeyProvider>,
    store: Arc<MemoryCatalogStore>,
    key_records: Arc<Mutex<BTreeMap<String, AnalyticsDatasetKeys>>>,
    tenants: Arc<Mutex<BTreeMap<(String, String), TenantKeyRecord>>>,
    io: Arc<MemoryParquetIo>,
    writer_catalog: Arc<S3Catalog>,
    reader_catalog: Arc<S3Catalog>,
    planner: Arc<S3CatalogPlanner>,
    deks: BTreeMap<u32, Dek>,
    service: AnalyticsQueryService,
}

async fn setup_s3_catalog_env(
    manifest_cache_capacity: usize,
    initial_active_version: u32,
) -> S3CatalogTestEnv {
    let dataset_id = "eu_bbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned();
    let tenant = "0123456789abcdef0123456789abcdef".to_owned();
    let region = "eu".to_owned();

    let sim_eu = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let kek = KekRef::new("sim://eu/analytics").unwrap();
    let dek1 = Dek::from_bytes([0x31; 32]);
    let dek2 = Dek::from_bytes([0x32; 32]);
    let w1 = sim_eu.wrap(&kek, &dek1).await.unwrap();
    let w2 = sim_eu.wrap(&kek, &dek2).await.unwrap();

    let providers = Arc::new(RegionKeyProviders::new().with_region("eu", sim_eu.clone()));
    let mut versions = vec![AnalyticsKeyVersion {
        key_version: 1,
        wrapped_dek: w1.into_bytes(),
        kek_ref: kek.as_str().to_owned(),
        created_at_ms: 1000,
    }];
    if initial_active_version >= 2 {
        versions.push(AnalyticsKeyVersion {
            key_version: 2,
            wrapped_dek: w2.into_bytes(),
            kek_ref: kek.as_str().to_owned(),
            created_at_ms: 2000,
        });
    }
    let key_records = Arc::new(Mutex::new(BTreeMap::from([(
        dataset_id.clone(),
        AnalyticsDatasetKeys {
            format_version: 1,
            tenant_id: tenant.clone(),
            dataset_id: dataset_id.clone(),
            home_region: region.clone(),
            active_version: initial_active_version,
            versions,
            updated_at_ms: 2000,
        },
    )])));
    let tenants = Arc::new(Mutex::new(BTreeMap::new()));
    let keys = Arc::new(AnalyticsKeyResolver::in_memory(
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        &region,
        key_records.clone(),
        tenants.clone(),
    ));
    let writer_keys = Arc::new(AnalyticsKeyResolver::in_memory(
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        &region,
        key_records.clone(),
        tenants.clone(),
    ));

    let dataset = AnalyticsDataset {
        version: 1,
        tenant: tenant.clone(),
        name: "s3cat-events".into(),
        home_region: region.clone(),
        retention_days: 30,
        state: DatasetState::Active as i32,
        created_at_ms: 1000,
    };
    let datasets = Arc::new(FakeDatasets {
        datasets: Mutex::new(BTreeMap::from([(dataset_id.clone(), dataset.clone())])),
    });
    let store = Arc::new(MemoryCatalogStore::new());
    let writer_catalog = Arc::new(S3Catalog::new(
        store.clone(),
        writer_keys,
        S3CatalogConfig {
            root_cache_capacity: 8,
            manifest_cache_capacity: 8,
            ..Default::default()
        },
    ));
    let reader_catalog = Arc::new(S3Catalog::new(
        store.clone(),
        keys.clone(),
        S3CatalogConfig {
            root_cache_capacity: 8,
            manifest_cache_capacity,
            ..Default::default()
        },
    ));
    let planner = Arc::new(S3CatalogPlanner::new(reader_catalog.clone()).with_keys(keys.clone()));
    let io = Arc::new(MemoryParquetIo::new());
    let engine = Arc::new(InMemoryQueryEngine::new(io.clone()));
    let service = AnalyticsQueryService::new(
        AnalyticsQueryConfig::default(),
        &region,
        datasets.clone(),
        planner.clone(),
        io.clone(),
        keys.clone(),
        engine,
    );

    let mut deks = BTreeMap::new();
    deks.insert(1, dek1);
    deks.insert(2, dek2);

    S3CatalogTestEnv {
        dataset_id,
        tenant,
        region,
        dataset,
        sim_eu,
        store,
        key_records,
        tenants,
        io,
        writer_catalog,
        reader_catalog,
        planner,
        deks,
        service,
    }
}

fn empty_file_stats(ts_ns: i64) -> FileStats {
    FileStats {
        row_count: 1,
        min_ts_ns: ts_ns,
        max_ts_ns: ts_ns,
        committed_at_min_ms: ts_ns / 1_000_000,
        min_service: None,
        max_service: None,
        min_index_key: None,
        max_index_key: None,
        min_trace_id: None,
        max_trace_id: None,
    }
}

fn manifest_file_input(
    env: &S3CatalogTestEnv,
    file_id: &str,
    table: TableKind,
    key_version: u32,
    byte_size: u64,
    stats: FileStats,
) -> ManifestFileInput {
    let ts_ns = stats.min_ts_ns;
    let s3_path = object_path(&env.tenant, &env.dataset_id, ts_ns, file_id).unwrap();
    let (dt, hr) = bedrock_lib::analytics::hour_partition(ts_ns);
    ManifestFileInput {
        file_id: file_id.into(),
        table: table.to_proto() as i32,
        dt,
        hr,
        s3_path,
        tier: 0,
        key_version,
        row_count: stats.row_count,
        byte_size,
        min_ts_ns: stats.min_ts_ns,
        max_ts_ns: stats.max_ts_ns,
        stats_json: stats.to_json(),
        committed_at_min_ms: stats.committed_at_min_ms,
        created_at_ms: ts_ns / 1_000_000,
    }
}

fn write_s3_events_file(
    env: &S3CatalogTestEnv,
    file_id: &str,
    key_version: u32,
    rows: Vec<EventRow>,
) -> ManifestFileInput {
    let dek = &env.deks[&key_version];
    let derived = derive_parquet_key(dek, &env.dataset_id, KeyVersion::new(key_version).unwrap());
    let batch = RowBatch::Events(rows);
    let (bytes, stats) = write_encrypted_parquet(&batch, &derived, file_id).unwrap();
    let s3_path = object_path(&env.tenant, &env.dataset_id, stats.min_ts_ns, file_id).unwrap();
    let byte_size = bytes.len() as u64;
    env.io.insert(s3_path, bytes);
    manifest_file_input(
        env,
        file_id,
        TableKind::Events,
        key_version,
        byte_size,
        stats,
    )
}

#[tokio::test]
async fn s3_catalog_planner_etag_root_and_lru_manifest_caching() {
    let env = setup_s3_catalog_env(2, 1).await;
    let base = 1_767_225_600_000_000_000i64; // 2026-01-01T00:00:00Z
    let hr = 3_600_000_000_000i64;

    for (idx, file_id) in ["f1", "f2", "f3"].iter().enumerate() {
        let ts = base + (idx as i64) * hr;
        let input = manifest_file_input(
            &env,
            file_id,
            TableKind::Events,
            1,
            128,
            empty_file_stats(ts),
        );
        let outcome = env
            .writer_catalog
            .register_file(
                &env.tenant,
                &env.dataset_id,
                "eu:dc1:0",
                idx as u64,
                idx as u64 + 1,
                vec![input],
            )
            .await
            .unwrap();
        assert!(matches!(outcome, RegisterOutcome::Registered { .. }));
    }

    let g0 = env.store.get_count();
    let nm0 = env.store.not_modified_count();

    // Cold read for f1: fetches current.bin + f1's child manifest.
    let planned = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, base, base)
        .await
        .unwrap();
    assert_eq!(planned.len(), 1);
    assert_eq!(planned[0].file_id, "f1");
    assert_eq!(env.store.get_count() - g0, 2);
    assert_eq!(env.store.not_modified_count() - nm0, 0);
    assert_eq!(env.reader_catalog.root_cache_len(), 1);
    assert_eq!(env.reader_catalog.manifest_cache_len(), 1);

    // Repeat read for f1: root hits If-None-Match (304 NotModified), child manifest hits LRU cache.
    let planned = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, base, base)
        .await
        .unwrap();
    assert_eq!(planned.len(), 1);
    assert_eq!(env.store.get_count() - g0, 3);
    assert_eq!(env.store.not_modified_count() - nm0, 1);

    // Read f2 (manifest cache fills to capacity 2: [f1, f2]).
    let planned = env
        .planner
        .plan_query(
            &env.dataset_id,
            &env.dataset,
            TableKind::Events,
            base + hr,
            base + hr,
        )
        .await
        .unwrap();
    assert_eq!(planned[0].file_id, "f2");
    assert_eq!(env.reader_catalog.manifest_cache_len(), 2);
    assert_eq!(env.store.get_count() - g0, 5);
    assert_eq!(env.store.not_modified_count() - nm0, 2);

    // Touch f1 again so f2 becomes the LRU entry: [f2, f1].
    let planned = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, base, base)
        .await
        .unwrap();
    assert_eq!(planned[0].file_id, "f1");
    assert_eq!(env.store.get_count() - g0, 6);
    assert_eq!(env.store.not_modified_count() - nm0, 3);

    // Read f3: evicts LRU entry f2 (not FIFO entry f1), leaving [f1, f3].
    let planned = env
        .planner
        .plan_query(
            &env.dataset_id,
            &env.dataset,
            TableKind::Events,
            base + 2 * hr,
            base + 2 * hr,
        )
        .await
        .unwrap();
    assert_eq!(planned[0].file_id, "f3");
    assert_eq!(env.reader_catalog.manifest_cache_len(), 2);
    assert_eq!(env.store.get_count() - g0, 8);
    assert_eq!(env.store.not_modified_count() - nm0, 4);

    // Re-reading f1 hits LRU cache (only 1 root conditional GET -> 304).
    let planned = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, base, base)
        .await
        .unwrap();
    assert_eq!(planned[0].file_id, "f1");
    assert_eq!(env.store.get_count() - g0, 9);
    assert_eq!(env.store.not_modified_count() - nm0, 5);

    // Re-reading f3 hits LRU cache (only 1 root conditional GET -> 304).
    let planned = env
        .planner
        .plan_query(
            &env.dataset_id,
            &env.dataset,
            TableKind::Events,
            base + 2 * hr,
            base + 2 * hr,
        )
        .await
        .unwrap();
    assert_eq!(planned[0].file_id, "f3");
    assert_eq!(env.store.get_count() - g0, 10);
    assert_eq!(env.store.not_modified_count() - nm0, 6);

    // Re-reading evicted f2 refetches child manifest from S3 (root 304 + manifest GET).
    let planned = env
        .planner
        .plan_query(
            &env.dataset_id,
            &env.dataset,
            TableKind::Events,
            base + hr,
            base + hr,
        )
        .await
        .unwrap();
    assert_eq!(planned[0].file_id, "f2");
    assert_eq!(env.store.get_count() - g0, 12);
    assert_eq!(env.store.not_modified_count() - nm0, 7);
}

#[tokio::test]
async fn s3_catalog_planner_unbounded_zero_bounds() {
    let env = setup_s3_catalog_env(8, 1).await;
    let base = 1_767_225_600_000_000_000i64; // 2026-01-01T00:00:00Z
    let hr = 3_600_000_000_000i64;

    for (idx, (file_id, ts)) in [("f-neg", -hr), ("f-mid", base), ("f-late", base + 2 * hr)]
        .iter()
        .enumerate()
    {
        let input = manifest_file_input(
            &env,
            file_id,
            TableKind::Events,
            1,
            64,
            empty_file_stats(*ts),
        );
        env.writer_catalog
            .register_file(
                &env.tenant,
                &env.dataset_id,
                "eu:dc1:0",
                idx as u64,
                idx as u64 + 1,
                vec![input],
            )
            .await
            .unwrap();
    }

    let ids = |files: Vec<ManifestFile>| -> Vec<String> {
        files.into_iter().map(|f| f.file_id).collect()
    };

    // (0, 0) => [i64::MIN, i64::MAX] returns everything.
    let all = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, 0, 0)
        .await
        .unwrap();
    assert_eq!(ids(all), vec!["f-neg", "f-mid", "f-late"]);

    // (base, 0) => [base, i64::MAX].
    let from_base = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, base, 0)
        .await
        .unwrap();
    assert_eq!(ids(from_base), vec!["f-mid", "f-late"]);

    // (0, base) => [i64::MIN, base].
    let until_base = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, 0, base)
        .await
        .unwrap();
    assert_eq!(ids(until_base), vec!["f-neg", "f-mid"]);
}

#[tokio::test]
async fn s3_catalog_planner_summary_and_filestats_pruning() {
    let env = setup_s3_catalog_env(8, 1).await;
    let base = 1_767_225_600_000_000_000i64;
    let hr = 3_600_000_000_000i64;

    let s_alpha = FileStats {
        min_service: Some("alpha".into()),
        max_service: Some("alpha".into()),
        min_index_key: Some("idx-a".into()),
        max_index_key: Some("idx-a".into()),
        ..empty_file_stats(base)
    };

    let s_beta = FileStats {
        min_service: Some("beta".into()),
        max_service: Some("beta".into()),
        min_index_key: Some("idx-b".into()),
        max_index_key: Some("idx-b".into()),
        ..empty_file_stats(base)
    };

    let s_later = empty_file_stats(base + 10 * hr);

    let f_alpha = manifest_file_input(&env, "f-alpha", TableKind::Events, 1, 64, s_alpha);
    let f_beta = manifest_file_input(&env, "f-beta", TableKind::Events, 1, 64, s_beta);
    let f_later = manifest_file_input(&env, "f-later", TableKind::Events, 1, 64, s_later);
    let f_log = manifest_file_input(
        &env,
        "f-log",
        TableKind::Logs,
        1,
        64,
        empty_file_stats(base),
    );

    env.writer_catalog
        .register_file(
            &env.tenant,
            &env.dataset_id,
            "eu:dc1:0",
            0,
            1,
            vec![f_alpha, f_beta, f_log],
        )
        .await
        .unwrap();
    env.writer_catalog
        .register_file(
            &env.tenant,
            &env.dataset_id,
            "eu:dc1:0",
            1,
            2,
            vec![f_later],
        )
        .await
        .unwrap();

    let g0 = env.store.get_count();
    // Summary pruning skips f-log (wrong table) and f-later (out of range): only root + 1 manifest fetched.
    let planned = env
        .planner
        .plan_query(&env.dataset_id, &env.dataset, TableKind::Events, base, base)
        .await
        .unwrap();
    let planned_ids: Vec<&str> = planned.iter().map(|f| f.file_id.as_str()).collect();
    assert_eq!(planned_ids, vec!["f-alpha", "f-beta"]);
    assert_eq!(env.store.get_count() - g0, 2);

    // FileStats pruning on the backing S3Catalog narrows to the matching service / index_key.
    let by_service = env
        .reader_catalog
        .plan_query(
            &env.tenant,
            &env.dataset_id,
            QueryPlanRequest {
                table: TableKind::Events,
                start_ts_ns: base,
                end_ts_ns: base + 20 * hr,
                service_name: Some("alpha".into()),
                index_key: None,
                trace_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(by_service.len(), 1);
    assert_eq!(by_service[0].file_id, "f-alpha");

    let by_index = env
        .reader_catalog
        .plan_query(
            &env.tenant,
            &env.dataset_id,
            QueryPlanRequest {
                table: TableKind::Events,
                start_ts_ns: base,
                end_ts_ns: base + 20 * hr,
                service_name: None,
                index_key: Some("idx-b".into()),
                trace_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(by_index.len(), 1);
    assert_eq!(by_index[0].file_id, "f-beta");
}

#[tokio::test]
async fn s3_catalog_planner_multi_key_version_rotation_and_revocation() {
    let env = setup_s3_catalog_env(8, 1).await;
    let base = 1_767_225_600_000_000_000i64;
    let sec = 1_000_000_000i64;

    // Register v1 file while active_version == 1.
    let f1 = write_s3_events_file(&env, "f-v1", 1, vec![event_row(base, 1000, "evt-v1", 1.0)]);
    env.writer_catalog
        .register_file(&env.tenant, &env.dataset_id, "eu:dc1:0", 0, 1, vec![f1])
        .await
        .unwrap();

    // Rotate dataset keys to v2 while preserving v1 for reading older manifests & Parquet files.
    let kek = KekRef::new("sim://eu/analytics").unwrap();
    let w2 = env.sim_eu.wrap(&kek, &env.deks[&2]).await.unwrap();
    {
        let mut records = env.key_records.lock().unwrap();
        let rec = records.get_mut(&env.dataset_id).unwrap();
        rec.active_version = 2;
        rec.versions.push(AnalyticsKeyVersion {
            key_version: 2,
            wrapped_dek: w2.into_bytes(),
            kek_ref: kek.as_str().to_owned(),
            created_at_ms: 2000,
        });
        rec.updated_at_ms = 2000;
    }

    // Register v2 file encrypted under key version 2.
    let f2 = write_s3_events_file(
        &env,
        "f-v2",
        2,
        vec![event_row(base + sec, 2000, "evt-v2", 2.0)],
    );
    env.writer_catalog
        .register_file(&env.tenant, &env.dataset_id, "eu:dc1:0", 1, 2, vec![f2])
        .await
        .unwrap();

    // Query spans both v1 and v2 manifests and Parquet files end-to-end through AnalyticsQueryService.
    let reply = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT event_name FROM events".into(),
            start_ts_ns: base,
            end_ts_ns: base + 10 * sec,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.files_scanned, 2);
    assert_eq!(reply.rows_json.len(), 2);
    assert!(reply.rows_json.iter().any(|r| r.contains("evt-v1")));
    assert!(reply.rows_json.iter().any(|r| r.contains("evt-v2")));

    // Revoking tenant key must fail closed even when root + manifests are already cached.
    env.tenants.lock().unwrap().insert(
        (env.tenant.clone(), env.region.clone()),
        TenantKeyRecord {
            tenant_id: env.tenant.clone(),
            region: env.region.clone(),
            active_version: 1,
            versions: vec![KeyVersionEntry {
                key_version: 1,
                kek_ref: "sim://eu/analytics".into(),
                wrapped_dek: Vec::new(),
                created_at_ms: 1000,
            }],
            state: RecordState::Revoked as i32,
            updated_at_ms: 3000,
        },
    );
    let err = env
        .planner
        .plan_query(
            &env.dataset_id,
            &env.dataset,
            TableKind::Events,
            base,
            base + 10 * sec,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);

    let q_err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT event_name FROM events".into(),
            start_ts_ns: base,
            end_ts_ns: base + 10 * sec,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(q_err.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn tenant_region_and_revocation_isolation() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let f1 = write_events_file(
        &env,
        "f1",
        1,
        vec![event_row(
            1_767_225_600_000_000_000,
            1000,
            "secret-evt",
            1.0,
        )],
    );
    env.planner
        .files
        .lock()
        .unwrap()
        .insert(TableKind::Events, vec![f1]);

    // Wrong owner returns NotFound.
    let err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: "other-tenant".into(),
            sql: "SELECT * FROM events".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // Foreign home_region returns FailedPrecondition.
    env.datasets
        .datasets
        .lock()
        .unwrap()
        .get_mut(&env.dataset_id)
        .unwrap()
        .home_region = "us".into();
    let err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT * FROM events".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Restore region, then revoke tenant key -> fail closed with PermissionDenied.
    env.datasets
        .datasets
        .lock()
        .unwrap()
        .get_mut(&env.dataset_id)
        .unwrap()
        .home_region = env.region.clone();
    env.tenants.lock().unwrap().insert(
        (env.tenant.clone(), env.region.clone()),
        TenantKeyRecord {
            tenant_id: env.tenant.clone(),
            region: env.region.clone(),
            active_version: 1,
            versions: vec![KeyVersionEntry {
                key_version: 1,
                kek_ref: "sim://eu/analytics".into(),
                wrapped_dek: Vec::new(),
                created_at_ms: 1000,
            }],
            state: RecordState::Revoked as i32,
            updated_at_ms: 3000,
        },
    );
    let err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT * FROM events".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn query_multi_key_version_truncation_and_empty_table() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let base_ts = 1_767_225_600_000_000_000i64;
    let f1 = write_events_file(
        &env,
        "f-v1",
        1,
        vec![
            event_row(base_ts + 20, 1002, "b", 2.0),
            event_row(base_ts + 10, 1001, "a", 1.0),
        ],
    );
    let f2 = write_events_file(
        &env,
        "f-v2",
        2,
        vec![event_row(base_ts + 30, 1003, "c", 3.0)],
    );
    env.planner
        .files
        .lock()
        .unwrap()
        .insert(TableKind::Events, vec![f1.clone(), f2.clone()]);

    // Truncated query across both key versions.
    let resp = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT event_name, value FROM events ORDER BY timestamp ASC".into(),
            max_rows: 2,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.files_scanned, 2);
    assert_eq!(resp.bytes_scanned, f1.byte_size + f2.byte_size);
    assert!(resp.truncated);
    assert_eq!(resp.rows_json.len(), 2);
    assert!(resp.rows_json[0].contains("\"event_name\":\"a\""));
    assert!(resp.rows_json[1].contains("\"event_name\":\"b\""));

    // Empty table (`logs`) returns 0 count cleanly.
    let empty = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT COUNT(*) AS cnt FROM logs".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(empty.files_scanned, 0);
    assert!(!empty.truncated);
    assert_eq!(empty.rows_json, vec![r#"{"cnt":0}"#]);
}

#[tokio::test]
async fn in_memory_engine_limit_truncation_and_column_validation() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let base_ts = 1_767_225_600_000_000_000i64;
    let f1 = write_events_file(
        &env,
        "lim-f1",
        1,
        vec![
            event_row(base_ts + 10, 1001, "a", 1.0),
            event_row(base_ts + 20, 1002, "b", 2.0),
            event_row(base_ts + 30, 1003, "c", 3.0),
        ],
    );
    let qfile = QueryFile {
        file_id: f1.file_id.clone(),
        s3_path: f1.s3_path.clone(),
        table: TableKind::Events,
        key_version: 1,
        byte_size: f1.byte_size,
    };
    let dek1 = env.deks.get(&1).unwrap();
    let engine = InMemoryQueryEngine::new(env.io.clone());
    let run = |sql: &str, max_rows: u32, files: Vec<QueryFile>| {
        let mut keys = BTreeMap::new();
        keys.insert(
            1,
            derive_parquet_key(dek1, &env.dataset_id, KeyVersion::new(1).unwrap()),
        );
        engine.execute(QueryExecution {
            validated_sql: sql.to_owned(),
            files,
            keys,
            max_rows,
            timeout: Duration::from_secs(5),
            presign_ttl: Duration::from_secs(60),
            memory_limit: "256MB".into(),
            threads: 1,
        })
    };

    // COUNT(*) LIMIT 0 returns 0 rows and truncated = false.
    let c0 = run(
        "SELECT COUNT(*) AS cnt FROM events LIMIT 0",
        10,
        vec![qfile.clone()],
    )
    .await
    .unwrap();
    assert_eq!(c0.columns, vec!["cnt"]);
    assert!(c0.rows_json.is_empty());
    assert!(!c0.truncated);

    // COUNT(*) LIMIT 1 with max_rows > 0 returns 1 row, truncated = false.
    let c1 = run(
        "SELECT COUNT(*) AS cnt FROM events LIMIT 1",
        10,
        vec![qfile.clone()],
    )
    .await
    .unwrap();
    assert_eq!(c1.columns, vec!["cnt"]);
    assert_eq!(c1.rows_json, vec![r#"{"cnt":3}"#]);
    assert!(!c1.truncated);

    // COUNT(*) with max_rows == 0 reports truncated = true for both LIMIT >= 1 and no LIMIT.
    let c1_zero = run(
        "SELECT COUNT(*) AS cnt FROM events LIMIT 1",
        0,
        vec![qfile.clone()],
    )
    .await
    .unwrap();
    assert_eq!(c1_zero.columns, vec!["cnt"]);
    assert!(c1_zero.rows_json.is_empty());
    assert!(c1_zero.truncated);

    let c_none_zero = run("SELECT COUNT(*) AS cnt FROM events", 0, vec![qfile.clone()])
        .await
        .unwrap();
    assert_eq!(c_none_zero.columns, vec!["cnt"]);
    assert!(c_none_zero.rows_json.is_empty());
    assert!(c_none_zero.truncated);

    // SQL LIMIT smaller than max_rows must NOT report truncated = true.
    let lim1 = run(
        "SELECT event_name FROM events LIMIT 1",
        10,
        vec![qfile.clone()],
    )
    .await
    .unwrap();
    assert_eq!(lim1.rows_json.len(), 1);
    assert!(!lim1.truncated);

    // SQL result larger than max_rows reports truncated = true.
    let lim3 = run(
        "SELECT event_name FROM events LIMIT 3",
        2,
        vec![qfile.clone()],
    )
    .await
    .unwrap();
    assert_eq!(lim3.rows_json.len(), 2);
    assert!(lim3.truncated);

    // Unknown column rejected even on empty table or LIMIT 0.
    let empty_err = run("SELECT nonexistent FROM logs", 10, Vec::new())
        .await
        .unwrap_err();
    assert_eq!(empty_err.code(), Code::InvalidArgument);

    let lim0_err = run("SELECT nonexistent FROM events LIMIT 0", 10, vec![qfile])
        .await
        .unwrap_err();
    assert_eq!(lim0_err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn compact_merges_rotated_keys_verifies_file_id_and_keeps_ciphertext() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let base_ts = 1_767_225_600_000_000_000i64;
    let f1 = write_events_file(
        &env,
        "comp-v1",
        1,
        vec![event_row(base_ts + 300, 500, "secret-late-event", 3.0)],
    );
    let f2 = write_events_file(
        &env,
        "comp-v2",
        2,
        vec![
            event_row(base_ts + 100, 250, "secret-early-event", 1.0),
            event_row(base_ts + 200, 400, "secret-mid-event", 2.0),
        ],
    );

    // Inner `bedrock.file_id` mismatch (even at a matching filename) must fail closed with DataLoss.
    let swapped_path =
        object_path(&env.tenant, &env.dataset_id, base_ts + 300, "wrong-file-id").unwrap();
    env.io.insert(
        swapped_path.clone(),
        env.io.get(&f1.s3_path).unwrap().to_vec(),
    );
    let err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![CompactFileInput {
                file_id: "wrong-file-id".into(),
                s3_path: swapped_path,
                key_version: 1,
                byte_size: f1.byte_size,
            }],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::DataLoss);

    // Valid compaction across v1 + v2 -> active v2.
    let reply = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![
                CompactFileInput {
                    file_id: f1.file_id.clone(),
                    s3_path: f1.s3_path.clone(),
                    key_version: 1,
                    byte_size: f1.byte_size,
                },
                CompactFileInput {
                    file_id: f2.file_id.clone(),
                    s3_path: f2.s3_path.clone(),
                    key_version: 2,
                    byte_size: f2.byte_size,
                },
            ],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.output_files.len(), 1);
    let out = &reply.output_files[0];
    assert_eq!(out.tier, 1);
    assert_eq!(out.key_version, 2);
    assert_eq!(out.row_count, 3);
    assert_eq!(out.min_ts_ns, base_ts + 100);
    assert_eq!(out.max_ts_ns, base_ts + 300);
    assert_eq!(out.committed_at_min_ms, 250);
    let stats = FileStats::from_json(&out.stats_json).unwrap();
    assert_eq!(stats.row_count, 3);
    assert_eq!(stats.committed_at_min_ms, 250);

    // Confirm raw object bytes leak no plaintext and decrypt cleanly with v2 key + new file_id.
    let raw = env.io.get(&out.s3_path).unwrap();
    assert!(!raw.windows(18).any(|w| w == b"secret-early-event"));
    assert!(!raw.windows(17).any(|w| w == b"secret-late-event"));

    let key_v2 = derive_parquet_key(
        env.deks.get(&2).unwrap(),
        &env.dataset_id,
        KeyVersion::new(2).unwrap(),
    );
    let decoded =
        read_encrypted_parquet(raw, TableKind::Events, &key_v2, Some(&out.file_id)).unwrap();
    let RowBatch::Events(rows) = decoded else {
        panic!("expected Events batch");
    };
    let names: Vec<&str> = rows.iter().map(|r| r.event_name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "secret-early-event",
            "secret-mid-event",
            "secret-late-event"
        ]
    );
}

#[tokio::test]
async fn concurrency_semaphore_rejects_excess_queries() {
    let cfg = AnalyticsQueryConfig {
        max_concurrent_queries: 1,
        ..Default::default()
    };
    let env = setup_env(cfg).await;
    let permit = env.service.query_sem.clone().acquire_owned().await.unwrap();
    let err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT COUNT(*) FROM events".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    drop(permit);
}

#[cfg(all(unix, not(madsim)))]
#[tokio::test]
async fn duckdb_subprocess_decrypts_over_http_and_locks_filesystem() {
    let Ok(duckdb_bin) = std::env::var("BEDROCK_DUCKDB") else {
        eprintln!("BEDROCK_DUCKDB not set; skipping live DuckDB subprocess test");
        return;
    };

    use std::convert::Infallible;

    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request as HttpRequest, Response as HttpResponse, StatusCode};
    use hyper_util::rt::TokioIo;

    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let base_ts = 1_767_225_600_000_000_000i64;
    let f1 = write_events_file(
        &env,
        "duck-v1",
        1,
        vec![
            event_row(base_ts + 10, 100, "alpha", 10.5),
            event_row(base_ts + 20, 200, "beta", 20.5),
        ],
    );
    let f2 = write_events_file(
        &env,
        "duck-v2",
        2,
        vec![event_row(base_ts + 30, 300, "gamma", 30.5)],
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let io_state = env.io.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let io_conn = io_state.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: HttpRequest<Incoming>| {
                    let io_req = io_conn.clone();
                    async move {
                        let path = req.uri().path().trim_start_matches('/');
                        let resp = match io_req.get(path) {
                            Some(bytes) => {
                                let total = bytes.len();
                                if let Some(range_hdr) = req
                                    .headers()
                                    .get(hyper::header::RANGE)
                                    .and_then(|v| v.to_str().ok())
                                    .and_then(|s| s.strip_prefix("bytes="))
                                    .and_then(|s| s.split_once('-'))
                                {
                                    let start = range_hdr.0.parse::<usize>().unwrap_or(0);
                                    let end = if range_hdr.1.is_empty() {
                                        total.saturating_sub(1)
                                    } else {
                                        range_hdr
                                            .1
                                            .parse::<usize>()
                                            .unwrap_or(total.saturating_sub(1))
                                            .min(total.saturating_sub(1))
                                    };
                                    if start <= end && start < total {
                                        let slice = bytes.slice(start..=end);
                                        HttpResponse::builder()
                                            .status(StatusCode::PARTIAL_CONTENT)
                                            .header(
                                                hyper::header::CONTENT_RANGE,
                                                format!("bytes {start}-{end}/{total}"),
                                            )
                                            .header(hyper::header::CONTENT_LENGTH, slice.len())
                                            .header(hyper::header::ACCEPT_RANGES, "bytes")
                                            .body(Full::new(slice))
                                            .unwrap()
                                    } else {
                                        HttpResponse::builder()
                                            .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                            .header(
                                                hyper::header::CONTENT_RANGE,
                                                format!("bytes */{total}"),
                                            )
                                            .body(Full::new(Bytes::new()))
                                            .unwrap()
                                    }
                                } else {
                                    HttpResponse::builder()
                                        .status(StatusCode::OK)
                                        .header(hyper::header::CONTENT_LENGTH, total)
                                        .header(hyper::header::ACCEPT_RANGES, "bytes")
                                        .body(Full::new(bytes))
                                        .unwrap()
                                }
                            }
                            None => HttpResponse::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Full::new(Bytes::new()))
                                .unwrap(),
                        };
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    let http_io = Arc::new(
        env.io
            .as_ref()
            .clone()
            .with_base_url(format!("http://{addr}")),
    );
    let mut engine = DuckDbSubprocessEngine::new(&duckdb_bin, http_io);
    if let Ok(ext_dir) = std::env::var("BEDROCK_DUCKDB_EXT_DIR") {
        engine = engine.with_extension_directory(ext_dir);
    }

    let mut keys = BTreeMap::new();
    keys.insert(
        1,
        derive_parquet_key(
            env.deks.get(&1).unwrap(),
            &env.dataset_id,
            KeyVersion::new(1).unwrap(),
        ),
    );
    keys.insert(
        2,
        derive_parquet_key(
            env.deks.get(&2).unwrap(),
            &env.dataset_id,
            KeyVersion::new(2).unwrap(),
        ),
    );

    let exec = QueryExecution {
        validated_sql:
            "SELECT value, event_name FROM events ORDER BY timestamp ASC -- trailing comment".into(),
        files: vec![
            QueryFile {
                file_id: f1.file_id.clone(),
                s3_path: f1.s3_path.clone(),
                table: TableKind::Events,
                key_version: 1,
                byte_size: f1.byte_size,
            },
            QueryFile {
                file_id: f2.file_id.clone(),
                s3_path: f2.s3_path.clone(),
                table: TableKind::Events,
                key_version: 2,
                byte_size: f2.byte_size,
            },
        ],
        keys,
        max_rows: 10,
        timeout: Duration::from_secs(15),
        presign_ttl: Duration::from_secs(60),
        memory_limit: "256MB".into(),
        threads: 1,
    };

    let result = engine.execute(exec).await.unwrap();
    assert!(!result.truncated);
    assert_eq!(result.columns, vec!["value", "event_name"]);
    assert_eq!(result.rows_json.len(), 3);
    assert!(result.rows_json[0].starts_with("{\"value\":10.5,\"event_name\":\"alpha\""));
    assert!(result.rows_json[1].starts_with("{\"value\":20.5,\"event_name\":\"beta\""));
    assert!(result.rows_json[2].starts_with("{\"value\":30.5,\"event_name\":\"gamma\""));

    // Verify local filesystem access is blocked even when bypassing SQL validator directly.
    let escape_exec = QueryExecution {
        validated_sql: "SELECT * FROM read_text('/etc/hostname')".into(),
        files: Vec::new(),
        keys: BTreeMap::new(),
        max_rows: 10,
        timeout: Duration::from_secs(15),
        presign_ttl: Duration::from_secs(60),
        memory_limit: "256MB".into(),
        threads: 1,
    };
    assert!(engine.execute(escape_exec).await.is_err());

    // Verify config tampering is blocked by `lock_configuration = true` using a reversible setting.
    let tamper_exec = QueryExecution {
        validated_sql: "SELECT 1); SET threads = 64; --".into(),
        files: Vec::new(),
        keys: BTreeMap::new(),
        max_rows: 10,
        timeout: Duration::from_secs(15),
        presign_ttl: Duration::from_secs(60),
        memory_limit: "256MB".into(),
        threads: 1,
    };
    let tamper_err = engine.execute(tamper_exec).await.unwrap_err();
    assert!(
        tamper_err
            .message()
            .to_ascii_lowercase()
            .contains("lock_configuration")
            || tamper_err
                .message()
                .to_ascii_lowercase()
                .contains("cannot change")
            || tamper_err.message().to_ascii_lowercase().contains("locked"),
        "expected lock_configuration error, got: {}",
        tamper_err.message()
    );

    server.abort();
}

#[tokio::test]
async fn query_preserves_projection_order_and_trailing_comment() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let base_ts = 1_767_225_600_000_000_000i64;
    let f1 = write_events_file(
        &env,
        "proj-1",
        1,
        vec![event_row(base_ts + 10, 100, "alpha", 1.5)],
    );
    env.planner
        .files
        .lock()
        .unwrap()
        .insert(TableKind::Events, vec![f1]);

    let resp = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT value, event_name FROM events ORDER BY timestamp ASC -- keep order".into(),
            max_rows: 10,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.columns, vec!["value", "event_name"]);
    assert_eq!(
        resp.rows_json,
        vec![r#"{"value":1.5,"event_name":"alpha"}"#]
    );
}

#[tokio::test]
async fn compact_passes_remaining_byte_budget_and_rejects_oversized_object() {
    struct RecordingIo {
        inner: Arc<MemoryParquetIo>,
        seen_limits: Mutex<Vec<u64>>,
    }

    #[async_trait]
    impl ParquetObjectIo for RecordingIo {
        async fn get_object(&self, s3_path: &str, max_bytes: u64) -> Result<Bytes, Status> {
            self.seen_limits.lock().unwrap().push(max_bytes);
            self.inner.get_object(s3_path, max_bytes).await
        }
        async fn put_object(&self, s3_path: &str, bytes: Vec<u8>) -> Result<(), Status> {
            self.inner.put_object(s3_path, bytes).await
        }
        async fn presign_get(&self, s3_path: &str, ttl: Duration) -> Result<String, Status> {
            self.inner.presign_get(s3_path, ttl).await
        }
    }

    let env = setup_env(AnalyticsQueryConfig {
        max_compaction_bytes: 100,
        ..Default::default()
    })
    .await;
    let f1 = write_events_file(
        &env,
        "oversized",
        1,
        vec![event_row(1_767_225_600_000_000_000, 100, "big", 1.0)],
    );
    assert!(f1.byte_size > 100);

    let rec_io = Arc::new(RecordingIo {
        inner: env.io.clone(),
        seen_limits: Mutex::new(Vec::new()),
    });
    let svc = AnalyticsQueryService::new(
        AnalyticsQueryConfig {
            max_compaction_bytes: 100,
            ..Default::default()
        },
        &env.region,
        env.datasets.clone(),
        env.planner.clone(),
        rec_io.clone(),
        env.keys.clone(),
        Arc::new(InMemoryQueryEngine::new(rec_io.clone())),
    );

    // Lie about byte_size in request (claim 10 bytes < 100 budget).
    let err = svc
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![CompactFileInput {
                file_id: f1.file_id,
                s3_path: f1.s3_path,
                key_version: 1,
                byte_size: 10,
            }],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert_eq!(*rec_io.seen_limits.lock().unwrap(), vec![100]);
}

#[tokio::test]
async fn cross_dataset_s3_path_and_filename_checks() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let foreign = write_events_file(
        &env,
        "good-id",
        1,
        vec![event_row(1_767_225_600_000_000_000, 100, "evt", 1.0)],
    );
    let mut foreign_manifest = foreign.clone();
    foreign_manifest.s3_path = "other-tenant/other-ds/dt=2026-01-01/hr=00/good-id.parquet".into();
    env.planner
        .files
        .lock()
        .unwrap()
        .insert(TableKind::Events, vec![foreign_manifest]);

    let q_err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT * FROM events".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(q_err.code(), Code::InvalidArgument);

    // Compact rejects foreign prefix.
    let c_err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![CompactFileInput {
                file_id: "good-id".into(),
                s3_path: "other-tenant/other-ds/dt=2026-01-01/hr=00/good-id.parquet".into(),
                key_version: 1,
                byte_size: foreign.byte_size,
            }],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(c_err.code(), Code::InvalidArgument);

    // Compact rejects filename not matching `file_id`.
    let m_err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![CompactFileInput {
                file_id: "wrong-name".into(),
                s3_path: foreign.s3_path.clone(),
                key_version: 1,
                byte_size: foreign.byte_size,
            }],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(m_err.code(), Code::InvalidArgument);

    // Rejects `_catalog/` paths in validate_dataset_s3_path, compact, and query.
    let catalog_path = format!("{}/{}/_catalog/foo.parquet", env.tenant, env.dataset_id);
    assert_eq!(
        validate_dataset_s3_path(&env.tenant, &env.dataset_id, &catalog_path, Some("foo"))
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let cat_c_err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![CompactFileInput {
                file_id: "foo".into(),
                s3_path: catalog_path.clone(),
                key_version: 1,
                byte_size: foreign.byte_size,
            }],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(cat_c_err.code(), Code::InvalidArgument);

    // Query rejects `_catalog/` path and mismatched `file_id` filename.
    let mut bad_cat_manifest = foreign.clone();
    bad_cat_manifest.file_id = "foo".into();
    bad_cat_manifest.s3_path = catalog_path;
    env.planner
        .files
        .lock()
        .unwrap()
        .insert(TableKind::Events, vec![bad_cat_manifest]);
    let cat_q_err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT * FROM events".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(cat_q_err.code(), Code::InvalidArgument);

    let mut bad_name_manifest = foreign;
    bad_name_manifest.file_id = "wrong-name".into();
    env.planner
        .files
        .lock()
        .unwrap()
        .insert(TableKind::Events, vec![bad_name_manifest]);
    let name_q_err = env
        .service
        .query(Request::new(QueryRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            sql: "SELECT * FROM events".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(name_q_err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn compact_validation_and_deleting_dataset_rejection() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let valid_input = CompactFileInput {
        file_id: "f1".into(),
        s3_path: format!(
            "{}/{}/dt=2026-01-01/hr=00/f1.parquet",
            env.tenant, env.dataset_id
        ),
        key_version: 1,
        byte_size: 16,
    };

    // Empty input_files.
    let err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: Vec::new(),
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Duplicate file_id.
    let err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![valid_input.clone(), valid_input.clone()],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Invalid output_dt and output_hr > 23 and target_tier outside 1..=2.
    for (dt, hr, tier) in [
        ("2026-02-30", 0, 1),
        ("2026-01-01", 24, 1),
        ("2026-01-01", 0, 0),
        ("2026-01-01", 0, 3),
    ] {
        let err = env
            .service
            .compact(Request::new(CompactRequest {
                dataset_id: env.dataset_id.clone(),
                owner: env.tenant.clone(),
                table: TableKind::Events.to_proto() as i32,
                target_tier: tier,
                input_files: vec![valid_input.clone()],
                output_dt: dt.into(),
                output_hr: hr,
                key_version: 0,
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    // Input count cap.
    let too_many: Vec<CompactFileInput> = (0..=MAX_COMPACTION_FILES)
        .map(|i| CompactFileInput {
            file_id: format!("f{i}"),
            s3_path: format!(
                "{}/{}/dt=2026-01-01/hr=00/f{i}.parquet",
                env.tenant, env.dataset_id
            ),
            key_version: 1,
            byte_size: 1,
        })
        .collect();
    let err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: too_many,
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Deleting dataset rejected with FailedPrecondition.
    env.datasets
        .datasets
        .lock()
        .unwrap()
        .get_mut(&env.dataset_id)
        .unwrap()
        .state = DatasetState::Deleting as i32;
    let err = env
        .service
        .compact(Request::new(CompactRequest {
            dataset_id: env.dataset_id.clone(),
            owner: env.tenant.clone(),
            table: TableKind::Events.to_proto() as i32,
            target_tier: 1,
            input_files: vec![valid_input],
            output_dt: "2026-01-01".into(),
            output_hr: 0,
            key_version: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn caller_allowlist_rejects_unauthorized_service() {
    let env = setup_env(AnalyticsQueryConfig::default()).await;
    let bad_caller = Caller {
        service: "quicksilver".into(),
        cell: "eu-c1".into(),
        node_id: "qs-1".into(),
        hosts: Vec::new(),
    };

    let mut q_req = Request::new(QueryRequest {
        dataset_id: env.dataset_id.clone(),
        owner: env.tenant.clone(),
        sql: "SELECT * FROM events".into(),
        ..Default::default()
    });
    q_req.extensions_mut().insert(bad_caller.clone());
    assert_eq!(
        env.service.query(q_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );

    let mut c_req = Request::new(CompactRequest {
        dataset_id: env.dataset_id.clone(),
        owner: env.tenant.clone(),
        table: TableKind::Events.to_proto() as i32,
        target_tier: 1,
        output_dt: "2026-01-01".into(),
        output_hr: 0,
        ..Default::default()
    });
    c_req.extensions_mut().insert(bad_caller);
    assert_eq!(
        env.service.compact(c_req).await.unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[cfg(all(unix, not(madsim)))]
#[test]
fn scrub_duckdb_stderr_redacts_urls_signatures_and_ext_dir() {
    let raw = "HTTP error reading 'https://s3.eu.internal/bucket/file.parquet?X-Amz-Signature=deadbeef&X-Amz-Credential=AKIA123%2Ffoo' and 'HTTP://169.254.169.254/secret' from /opt/duckdb/ext; trailing x-amz-signature=cafebabe";
    let scrubbed = scrub_duckdb_stderr(raw, Some("/opt/duckdb/ext"));
    assert!(!scrubbed.contains("s3.eu.internal"));
    assert!(!scrubbed.contains("169.254.169.254"));
    assert!(!scrubbed.contains("deadbeef"));
    assert!(!scrubbed.contains("AKIA123"));
    assert!(!scrubbed.contains("/opt/duckdb/ext"));
    assert!(!scrubbed.contains("cafebabe"));
    assert!(scrubbed.contains("<redacted-url>"));
    assert!(scrubbed.contains("<redacted-ext-dir>"));
    assert!(scrubbed.contains("x-amz-signature=<redacted>"));
}
