//! Contract tests for Bedrock Analytics directory, schemas, E-05 encryption, and Parquet codec (#232 / A-01).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use bedrock_lib::actors::{ActorId, Dc, Regions, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::analytics::dataset::{
    AnalyticsDataset, DatasetState, FORMAT_VERSION, SYSTEM_TENANT, check_ingest_region,
    system_dataset_id,
};
use bedrock_lib::analytics::{
    AnalyticsMetrics, EventRow, FileStats, LogRow, MetricRow, RowBatch, SpanRow, TableKind,
    bucket_name, hour_partition, object_path, pb, read_encrypted_parquet, source_id,
    write_encrypted_parquet,
};
use bedrock_lib::crypto::aead;
use bedrock_lib::crypto::analytics::{
    AnalyticsDatasetKeys, AnalyticsKeyResolver, AnalyticsKeyVersion, FORMAT_VERSION as KEY_VERSION,
    dataset_key_path, decrypt_catalog_object, decrypt_wal_batch, derive_catalog_key,
    derive_parquet_key, derive_wal_key, encrypt_catalog_object, encrypt_wal_batch,
};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::records::{KeyVersionEntry, RecordState, TenantKeyRecord};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, KeyVersion, RegionKeyProviders};
use bedrock_lib::records::Record;
use bedrock_lib::uuidv7;
use prost::Message;

fn test_regions() -> Regions {
    let mut regions = Regions::new();
    for region in ["eu", "us"] {
        regions.insert(
            region.into(),
            Topology {
                format_version: 1,
                region: region.into(),
                version: 1,
                dcs: vec![Dc {
                    name: format!("{region}-dc1"),
                    cells: vec![format!("{region}-c1"), format!("{region}-c2")],
                }],
                previous_dcs: vec![],
            },
        );
    }
    regions
}

fn sample_events() -> RowBatch {
    RowBatch::Events(vec![
        EventRow {
            timestamp_ns: 1_767_000_120_000_000_000,
            committed_at_ms: 1_767_000_120_050,
            event_name: "request_secret_alpha".into(),
            index_key: Some("idx-b".into()),
            value: Some(42.5),
            attributes_json: Some(
                r#"{"k":"attr_marker_one","blobs":["hi"],"doubles":[1.5]}"#.into(),
            ),
        },
        EventRow {
            timestamp_ns: 1_767_000_060_000_000_000,
            committed_at_ms: 1_767_000_060_010,
            event_name: "request_secret_beta".into(),
            index_key: Some("idx-a".into()),
            value: None,
            attributes_json: Some(r#"{"k":"attr_marker_two"}"#.into()),
        },
    ])
}

#[tokio::test]
async fn uuidv7_is_rfc9562_and_time_ordered() {
    let a = uuidv7();
    assert_eq!(a.len(), 36);
    let parts: Vec<&str> = a.split('-').collect();
    assert_eq!(parts.len(), 5);
    assert_eq!(&parts[2][0..1], "7");
    let variant = u8::from_str_radix(&parts[3][0..1], 16).unwrap();
    assert!((8..=11).contains(&variant));
    let hex: String = parts.concat();
    let ts_ms = u64::from_str_radix(&hex[0..12], 16).unwrap();
    let now = bedrock_lib::wall_ms();
    assert!(ts_ms <= now + 1000);
}

#[test]
fn dataset_paths_and_residency_validation() {
    let regions = test_regions();
    assert_eq!(bucket_name("eu").unwrap(), "bedrock-analytics-eu");
    assert!(bucket_name("eu/bad").is_err());

    let ts = 1_767_000_000_000_000_000i64; // 2025-12-29T09:20:00Z
    let (dt, hr) = hour_partition(ts);
    assert_eq!(dt, "2025-12-29");
    assert_eq!(hr, 9);

    let sys_id = system_dataset_id(&regions, "eu").unwrap();
    assert!(sys_id.starts_with("eu_"));
    assert_eq!(sys_id, system_dataset_id(&regions, "eu").unwrap());

    let path = object_path(SYSTEM_TENANT, &sys_id, ts, "file-1").unwrap();
    assert_eq!(
        path,
        format!("_system/{sys_id}/dt=2025-12-29/hr=09/file-1.parquet")
    );
    assert!(object_path("../bad", &sys_id, ts, "file-1").is_err());
    assert!(object_path("t1", &sys_id, ts, "a/b").is_err());
    assert_eq!(source_id("eu", "eu-dc1", 0), "eu:eu-dc1:0");

    let customer = AnalyticsDataset {
        version: FORMAT_VERSION,
        tenant: "0123456789abcdef0123456789abcdef".into(),
        name: "app-events".into(),
        home_region: "eu".into(),
        retention_days: 30,
        state: DatasetState::Active as i32,
        created_at_ms: 1_767_000_000_000,
    };
    assert!(customer.valid());
    check_ingest_region(&customer, "eu").unwrap();
    assert_eq!(
        check_ingest_region(&customer, "us").unwrap_err().code(),
        tonic::Code::PermissionDenied
    );

    let deleting = AnalyticsDataset {
        state: DatasetState::Deleting as i32,
        ..customer
    };
    assert_eq!(
        check_ingest_region(&deleting, "eu").unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );

    let system = AnalyticsDataset {
        version: FORMAT_VERSION,
        tenant: SYSTEM_TENANT.into(),
        name: SYSTEM_TENANT.into(),
        home_region: "eu".into(),
        retention_days: 14,
        state: DatasetState::Active as i32,
        created_at_ms: 1_767_000_000_000,
    };
    assert!(system.valid());
    check_ingest_region(&system, "eu").unwrap();
    assert_eq!(
        check_ingest_region(&system, "us").unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let decoded = AnalyticsDataset::decode_record(&system.encode_to_vec()).unwrap();
    assert_eq!(decoded, system);
}

/// A one-column Parquet file carrying file ID `file-1`, encrypted only when given a key.
fn one_column_parquet(key: Option<&[u8]>) -> Bytes {
    let column: Arc<dyn arrow_array::Array> =
        Arc::new(arrow_array::TimestampNanosecondArray::from(vec![1i64]).with_timezone("UTC"));
    let columns = arrow_array::RecordBatch::try_from_iter([("timestamp", column)]).unwrap();
    let mut props =
        parquet::file::properties::WriterProperties::builder().set_key_value_metadata(Some(vec![
            parquet::file::metadata::KeyValue::new(
                "bedrock.file_id".into(),
                Some("file-1".to_owned()),
            ),
        ]));
    if let Some(key) = key {
        props = props.with_file_encryption_properties(
            parquet::encryption::encrypt::FileEncryptionProperties::builder(key.to_vec())
                .build()
                .unwrap(),
        );
    }
    let props = props.build();
    let mut out = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut out, columns.schema(), Some(props)).unwrap();
    writer.write(&columns).unwrap();
    writer.close().unwrap();
    Bytes::from(out)
}

#[test]
fn unencrypted_or_short_parquet_is_corruption() {
    let key = derive_parquet_key(&Dek::generate(), "eu_ds1", KeyVersion::first());
    // Without a key anyone can write the first; the second has one column where events need six.
    for file in [
        one_column_parquet(None),
        one_column_parquet(Some(key.as_bytes())),
    ] {
        assert!(matches!(
            read_encrypted_parquet(file, TableKind::Events, &key, Some("file-1")),
            Err(CryptoError::Corruption(_))
        ));
    }
}

#[test]
fn row_batch_with_another_tables_rows_is_refused() {
    let mixed = pb::RowBatchProto {
        table: pb::TableKind::Events as i32,
        events: vec![pb::EventRowProto::default()],
        logs: vec![pb::LogRowProto::default()],
        ..Default::default()
    };
    assert!(RowBatch::from_proto(mixed).is_err());
}

#[tokio::test]
async fn parquet_encrypted_roundtrip_all_tables_and_tamper_detection() {
    let dek = Dek::generate();
    let v1 = KeyVersion::first();
    let pkey = derive_parquet_key(&dek, "eu_ds1", v1);
    let wrong_key = derive_parquet_key(&Dek::generate(), "eu_ds1", v1);

    let batches = vec![
        sample_events(),
        RowBatch::Logs(vec![LogRow {
            timestamp_ns: 1_767_000_100_000_000_000,
            committed_at_ms: 1_767_000_100_005,
            severity_number: 9,
            severity_text: "INFO".into(),
            service_name: "gateway".into(),
            trace_id: Some("trace-abc".into()),
            span_id: Some("span-1".into()),
            body: "secret_log_body_marker".into(),
            attributes_json: Some(r#"{"ray":"r1"}"#.into()),
        }]),
        RowBatch::Spans(vec![SpanRow {
            timestamp_ns: 1_767_000_200_000_000_000,
            end_timestamp_ns: 1_767_000_200_005_000_000,
            duration_ns: 5_000_000,
            committed_at_ms: 1_767_000_200_010,
            service_name: "compute".into(),
            trace_id: "trace-xyz".into(),
            span_id: "span-2".into(),
            parent_span_id: Some("span-1".into()),
            name: "secret_span_name".into(),
            kind: 2,
            status_code: 1,
            status_message: None,
            attributes_json: None,
        }]),
        RowBatch::Metrics(vec![MetricRow {
            timestamp_ns: 1_767_000_300_000_000_000,
            committed_at_ms: 1_767_000_300_020,
            service_name: "analytics".into(),
            metric_name: "secret_metric_name".into(),
            metric_type: 1,
            value_f64: Some(123.45),
            value_i64: None,
            unit: Some("ms".into()),
            attributes_json: Some(r#"{"cell":"eu-c1"}"#.into()),
        }]),
    ];

    let markers = [
        "request_secret_alpha",
        "attr_marker_one",
        "secret_log_body_marker",
        "secret_span_name",
        "secret_metric_name",
    ];

    for batch in batches {
        let table = batch.table();
        let (bytes, stats) = write_encrypted_parquet(&batch, &pkey, "file-uuid-1").unwrap();
        assert_eq!(stats.row_count, batch.len() as u64);
        assert_eq!(stats, FileStats::from_json(&stats.to_json()).unwrap());

        for marker in markers {
            assert!(
                !bytes.windows(marker.len()).any(|w| w == marker.as_bytes()),
                "plaintext marker {marker} leaked into encrypted parquet for {:?}",
                table
            );
        }

        let decoded = read_encrypted_parquet(
            Bytes::from(bytes.clone()),
            table,
            &pkey,
            Some("file-uuid-1"),
        )
        .unwrap();
        let mut expected = batch;
        expected.sort_by_timestamp();
        assert_eq!(decoded, expected);

        assert!(matches!(
            read_encrypted_parquet(Bytes::from(bytes.clone()), table, &wrong_key, None),
            Err(CryptoError::Corruption(_))
        ));
        assert!(matches!(
            read_encrypted_parquet(
                Bytes::from(bytes.clone()),
                table,
                &pkey,
                Some("wrong-file-id")
            ),
            Err(CryptoError::Corruption(_))
        ));

        // Flip bytes in the first encrypted page (past PARE + 4-byte length + 12-byte nonce),
        // the encrypted footer, and the trailing magic; all must fail with Corruption.
        for offset in [24, bytes.len() - 40, bytes.len() - 1] {
            let mut flipped = bytes.clone();
            flipped[offset] ^= 0x01;
            let res =
                read_encrypted_parquet(Bytes::from(flipped), table, &pkey, Some("file-uuid-1"));
            assert!(
                matches!(res, Err(CryptoError::Corruption(_))),
                "expected Corruption flipping byte {offset}/{} for {table:?}, got {res:?}",
                bytes.len()
            );
        }
    }
}

#[test]
fn partition_by_hour_splits_multi_hour_batch() {
    let batch = RowBatch::Events(vec![
        EventRow {
            timestamp_ns: 1_767_000_000_000_000_000, // 09:20Z
            committed_at_ms: 1,
            event_name: "a".into(),
            index_key: None,
            value: None,
            attributes_json: None,
        },
        EventRow {
            timestamp_ns: 1_767_003_600_000_000_000, // 10:20Z
            committed_at_ms: 2,
            event_name: "b".into(),
            index_key: None,
            value: None,
            attributes_json: None,
        },
    ]);
    let parts = batch.partition_by_hour();
    assert_eq!(parts.len(), 2);
    assert!(parts.contains_key(&("2025-12-29".into(), 9)));
    assert!(parts.contains_key(&("2025-12-29".into(), 10)));
}

#[tokio::test]
async fn wal_aead_roundtrip_and_tamper_detection() {
    let dek = Dek::generate();
    let v1 = KeyVersion::first();
    let ct = encrypt_wal_batch(&dek, "t1", "eu_ds1", "eu:0", 1, 7, v1, b"wal-payload").unwrap();
    assert!(!ct.windows(11).any(|w| w == b"wal-payload"));
    let pt = decrypt_wal_batch(&dek, "t1", "eu_ds1", "eu:0", 1, 7, v1, &ct).unwrap();
    assert_eq!(&pt[..], b"wal-payload");

    assert!(matches!(
        decrypt_wal_batch(&dek, "t1", "eu_ds1", "eu:0", 1, 8, v1, &ct),
        Err(CryptoError::Corruption(_))
    ));
    let mut bad = ct;
    let last = bad.len() - 1;
    bad[last] ^= 0xff;
    assert!(matches!(
        decrypt_wal_batch(&dek, "t1", "eu_ds1", "eu:0", 1, 7, v1, &bad),
        Err(CryptoError::Corruption(_))
    ));
    assert_ne!(
        derive_wal_key(&dek, "eu_ds1", "eu:0").as_bytes(),
        derive_wal_key(&dek, "eu_ds1", "eu:1").as_bytes()
    );
}

#[tokio::test]
async fn e05_dataset_keys_pinning_and_revocation() {
    let regions = test_regions();
    let ds_id = ActorId::unique(&regions, "eu").unwrap().to_string();
    assert_eq!(
        dataset_key_path(&ds_id).unwrap(),
        format!("analytics/keys/{ds_id}")
    );

    let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
    let us_provider = Arc::new(SimKeyProvider::new("sim-us"));
    let eu_kek = KekRef::new("sim://eu/transit/kek").unwrap();

    let dek = Dek::generate();
    let eu_wrapped = eu_provider.wrap(&eu_kek, &dek).await.unwrap();

    let invalid_empty = AnalyticsDatasetKeys {
        format_version: KEY_VERSION,
        tenant_id: "t1".into(),
        dataset_id: ds_id.clone(),
        home_region: "eu".into(),
        active_version: 1,
        versions: vec![AnalyticsKeyVersion {
            key_version: 1,
            wrapped_dek: vec![],
            kek_ref: eu_kek.as_str().into(),
            created_at_ms: 1,
        }],
        updated_at_ms: 1,
    };
    assert!(invalid_empty.validate().is_err());

    let home_only = AnalyticsDatasetKeys {
        versions: vec![AnalyticsKeyVersion {
            key_version: 1,
            wrapped_dek: eu_wrapped.as_bytes().to_vec(),
            kek_ref: eu_kek.as_str().into(),
            created_at_ms: 1,
        }],
        ..invalid_empty
    };
    home_only.validate().unwrap();

    let datasets = Arc::new(Mutex::new(BTreeMap::from([(ds_id.clone(), home_only)])));
    let tenants = Arc::new(Mutex::new(BTreeMap::new()));
    let providers = Arc::new(
        RegionKeyProviders::new()
            .with_region("eu", eu_provider)
            .with_region("us", us_provider.clone()),
    );
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));

    let eu_resolver = AnalyticsKeyResolver::in_memory(
        cache.clone(),
        providers.clone(),
        "eu",
        datasets.clone(),
        tenants.clone(),
    );
    let us_resolver =
        AnalyticsKeyResolver::in_memory(cache.clone(), providers, "us", datasets, tenants.clone());

    let (ver, resolved) = eu_resolver.resolve(&ds_id, None, 0).await.unwrap();
    assert_eq!(ver, KeyVersion::first());
    assert_eq!(resolved.as_bytes(), dek.as_bytes());
    assert_eq!(cache.len(), 1);

    // Every dataset is strictly pinned to home_region; foreign region gets RegionDenied with zero KMS calls.
    let us_unwraps_before = us_provider.unwrap_count();
    let us_wraps_before = us_provider.wrap_count();
    assert!(matches!(
        us_resolver.resolve(&ds_id, None, 0).await,
        Err(CryptoError::RegionDenied { .. })
    ));
    assert_eq!(us_provider.unwrap_count(), us_unwraps_before);
    assert_eq!(us_provider.wrap_count(), us_wraps_before);

    // Tenant revocation evicts cached AnalyticsDataset DEK and fails closed.
    tenants.lock().unwrap().insert(
        ("t1".into(), "eu".into()),
        TenantKeyRecord {
            tenant_id: "t1".into(),
            region: "eu".into(),
            active_version: 1,
            state: RecordState::Revoked as i32,
            versions: vec![KeyVersionEntry {
                key_version: 1,
                kek_ref: eu_kek.as_str().into(),
                wrapped_dek: vec![],
                created_at_ms: 1,
            }],
            updated_at_ms: 2,
        },
    );
    assert!(matches!(
        eu_resolver.resolve(&ds_id, None, 0).await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(cache.is_empty());

    // Sticky revocation: even if a stale holder/store reports Active again, resolve must stay Revoked.
    tenants.lock().unwrap().insert(
        ("t1".into(), "eu".into()),
        TenantKeyRecord {
            tenant_id: "t1".into(),
            region: "eu".into(),
            active_version: 1,
            state: RecordState::Active as i32,
            versions: vec![KeyVersionEntry {
                key_version: 1,
                kek_ref: eu_kek.as_str().into(),
                wrapped_dek: vec![],
                created_at_ms: 1,
            }],
            updated_at_ms: 3,
        },
    );
    assert!(matches!(
        eu_resolver.resolve(&ds_id, None, 0).await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(cache.is_empty());
}

#[test]
fn metrics_use_only_low_cardinality_labels() {
    let admin = Admin::new();
    let metrics = AnalyticsMetrics::register(&admin, "eu-c1", "eu-dc1");
    metrics.record_queryable_lag("raw", "ok", 12.5);
    metrics.record_ingest("wal", "ok", 0.004);
    metrics.record_flush("raw", "ok", 4096, 0.25);
    metrics.record_query("query", "ok", 0.12);
    metrics.record_compaction("hourly", "ok");
    metrics.record_gc_deleted("raw", "ok", 3);

    let text = admin.render();
    assert!(text.contains("analytics_ingest_to_queryable_lag_seconds"));
    assert!(text.contains("cell=\"eu-c1\""));
    assert!(text.contains("dc=\"eu-dc1\""));
    assert!(text.contains("tier=\"raw\""));
    assert!(text.contains("outcome=\"ok\""));
    assert!(!text.contains("tenant="));
    assert!(!text.contains("dataset="));
}

#[cfg(not(madsim))]
mod cas_tests {
    use std::collections::BTreeMap;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bedrock_lib::actors::{self, ActorId};
    use bedrock_lib::admin::Admin;
    use bedrock_lib::analytics::dataset::{
        AnalyticsDataset, DatasetState, FORMAT_VERSION, SYSTEM_TENANT, create_system,
        key as dataset_key, system_dataset_id,
    };
    use bedrock_lib::cdn::{self, Bulks, Changes};
    use bedrock_lib::client::Client;
    use bedrock_lib::crypto::analytics::{AnalyticsKeyManager, DatasetKeyProvisionRequest};
    use bedrock_lib::crypto::directory::TenantKeyManager;
    use bedrock_lib::crypto::sim::SimKeyProvider;
    use bedrock_lib::crypto::{CryptoError, KekRef, KeyProvider, RegionKeyProviders, WrappedDek};
    use bedrock_lib::datasets::capabilities::QUICKSILVER;
    use bedrock_lib::replication::pb;
    use bedrock_lib::replication::writer::{Persistence, Writer};
    use bedrock_lib::storage::sim::MemoryFactory;
    use bedrock_lib::transport::Peers;
    use prost::Message;
    use tokio_stream::Stream;
    use tonic::{Request, Response, Status, Streaming};

    use super::test_regions;

    #[derive(Default)]
    struct StoreState {
        revision: u64,
        entries: BTreeMap<Vec<u8>, Vec<u8>>,
    }

    struct TestHolder {
        state: Arc<Mutex<StoreState>>,
    }

    #[tonic::async_trait]
    impl pb::reads_server::Reads for TestHolder {
        async fn get(
            &self,
            request: Request<pb::GetRequest>,
        ) -> Result<Response<pb::GetReply>, Status> {
            let req = request.into_inner();
            let state = self.state.lock().unwrap();
            if state.revision < req.min_revision {
                return Err(Status::aborted("behind"));
            }
            Ok(Response::new(pb::GetReply {
                revision: state.revision,
                value: state.entries.get(&req.key).cloned(),
            }))
        }

        async fn list(
            &self,
            request: Request<pb::ListRequest>,
        ) -> Result<Response<pb::ListReply>, Status> {
            let req = request.into_inner();
            let state = self.state.lock().unwrap();
            if state.revision < req.min_revision {
                return Err(Status::aborted("behind"));
            }
            let entries = state
                .entries
                .iter()
                .filter(|(k, _)| k.starts_with(&req.prefix) && **k > req.start_after)
                .take(req.limit as usize)
                .map(|(k, v)| pb::StateEntry {
                    key: k.clone(),
                    value: v.clone(),
                })
                .collect();
            Ok(Response::new(pb::ListReply {
                revision: state.revision,
                entries,
                more: false,
            }))
        }
    }

    type Frames = Pin<Box<dyn Stream<Item = Result<pb::RelayFrame, Status>> + Send>>;

    #[derive(Clone)]
    struct TestRelay {
        table: pb::RoutesReply,
    }

    #[tonic::async_trait]
    impl pb::relay_server::Relay for TestRelay {
        type SessionStream = Frames;

        async fn session(
            &self,
            _: Request<Streaming<pb::RelayRequest>>,
        ) -> Result<Response<Frames>, Status> {
            Err(Status::unimplemented("routes only"))
        }

        async fn routes(
            &self,
            _: Request<pb::RoutesRequest>,
        ) -> Result<Response<pb::RoutesReply>, Status> {
            Ok(Response::new(self.table.clone()))
        }

        async fn cells(
            &self,
            _: Request<pb::CellsRequest>,
        ) -> Result<Response<pb::CellsReply>, Status> {
            Err(Status::unimplemented("routes only"))
        }
    }

    type PendingWrite = Option<(Vec<u8>, Vec<u8>)>;

    #[derive(Clone)]
    struct TestBulks {
        writer: Arc<Writer>,
        state: Arc<Mutex<StoreState>>,
        before_commit: Arc<Mutex<PendingWrite>>,
        report_head: bool,
    }

    #[async_trait]
    impl Bulks for TestBulks {
        async fn commit(
            &self,
            dataset: &str,
            namespace: &str,
            changes: Changes,
            expected: Option<u64>,
        ) -> Result<u64, cdn::Error> {
            let before = self.before_commit.lock().unwrap().take();
            if let Some((k, v)) = before {
                let rev = Bulks::commit(
                    &self.writer,
                    dataset,
                    namespace,
                    vec![(k.clone(), Some(v.clone()))],
                    None,
                )
                .await?;
                let mut state = self.state.lock().unwrap();
                state.revision = rev;
                state.entries.insert(k, v);
            }
            let rev =
                Bulks::commit(&self.writer, dataset, namespace, changes.clone(), expected).await?;
            let mut state = self.state.lock().unwrap();
            // The fake has one revision for all namespaces; keep it from going back.
            state.revision = state.revision.max(rev);
            for (k, v) in changes {
                match v {
                    Some(val) => {
                        state.entries.insert(k, val);
                    }
                    None => {
                        state.entries.remove(&k);
                    }
                }
            }
            Ok(rev)
        }

        async fn head(&self, dataset: &str, namespace: &str) -> Result<Option<u64>, cdn::Error> {
            if !self.report_head {
                return Ok(None);
            }
            Bulks::head(&self.writer, dataset, namespace).await
        }
    }

    async fn serve(router: tonic::transport::server::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(
            router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        address
    }

    async fn setup_cluster(report_head: bool) -> (Arc<Client>, TestBulks, Arc<Mutex<StoreState>>) {
        let state = Arc::new(Mutex::new(StoreState::default()));
        let holder_addr = serve(tonic::transport::Server::builder().add_service(
            pb::reads_server::ReadsServer::new(TestHolder {
                state: state.clone(),
            }),
        ))
        .await;
        let range = pb::Range {
            owners: vec![pb::range::Owner {
                generation: 0,
                node_id: "qs-1".into(),
                state: pb::range::owner::State::Ready as i32,
            }],
        };
        let member = pb::Member {
            node_id: "qs-1".into(),
            service: QUICKSILVER.into(),
            cell: "c1".into(),
            address: holder_addr,
            datasets: vec![QUICKSILVER.into()],
            ..Default::default()
        };
        let table = pb::RoutesReply {
            current: true,
            revision: 1,
            entries: vec![
                pb::StateEntry {
                    key: format!("range/{QUICKSILVER}/{:016x}", 0u64).into_bytes(),
                    value: range.encode_to_vec(),
                },
                pb::StateEntry {
                    key: b"qs-1".to_vec(),
                    value: member.encode_to_vec(),
                },
            ],
            cell: "c1".into(),
        };
        let relay_addr = serve(
            tonic::transport::Server::builder()
                .add_service(pb::relay_server::RelayServer::new(TestRelay { table })),
        )
        .await;
        let admin = Admin::new();
        let client = Arc::new(Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![relay_addr],
            String::new(),
        ));
        let writer = Writer::open(
            || 0,
            Persistence {
                factory: Arc::new(MemoryFactory::default()),
                retention: Default::default(),
                metrics: Default::default(),
            },
        )
        .await
        .unwrap();
        let bulks = TestBulks {
            writer,
            state: state.clone(),
            before_commit: Arc::new(Mutex::new(None)),
            report_head,
        };
        (client, bulks, state)
    }

    #[tokio::test]
    async fn create_system_does_not_overwrite_concurrent_writer_record() {
        let (client, bulks, state) = setup_cluster(false).await;
        let regions = test_regions();
        let eu_topology = regions.get("eu").unwrap().clone();
        let topo_key = actors::topology_key("eu");
        let topo_rev = Bulks::commit(
            &bulks.writer,
            actors::DATASET,
            actors::NAMESPACE,
            vec![(topo_key.clone(), Some(eu_topology.encode_to_vec()))],
            None,
        )
        .await
        .unwrap();
        {
            let mut guard = state.lock().unwrap();
            guard.revision = topo_rev;
            guard.entries.insert(topo_key, eu_topology.encode_to_vec());
        }

        let sys_id = system_dataset_id(&regions, "eu").unwrap();
        let sys_key = dataset_key(&sys_id).unwrap();
        let competing = AnalyticsDataset {
            version: FORMAT_VERSION,
            tenant: SYSTEM_TENANT.into(),
            name: SYSTEM_TENANT.into(),
            home_region: "eu".into(),
            retention_days: 7,
            state: DatasetState::Deleting as i32,
            created_at_ms: 1_767_000_000_000,
        };
        *bulks.before_commit.lock().unwrap() = Some((sys_key.clone(), competing.encode_to_vec()));

        let (returned_id, returned) = create_system(&client, &bulks, "eu", 30).await.unwrap();
        assert_eq!(returned_id, sys_id);
        assert_eq!(returned, competing);

        let stored = state
            .lock()
            .unwrap()
            .entries
            .get(&sys_key)
            .cloned()
            .unwrap();
        assert_eq!(AnalyticsDataset::decode_record(&stored).unwrap(), competing);
    }

    #[tokio::test]
    async fn tenant_kek_rotation_rewraps_the_tenants_dataset_keys() {
        let (client, bulks, _state) = setup_cluster(true).await;
        let provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let providers = RegionKeyProviders::new().with_region("eu", provider.clone());
        let old = KekRef::new("sim://eu/transit/kek-1").unwrap();
        let new = KekRef::new("sim://eu/transit/kek-2").unwrap();
        let tenants = TenantKeyManager::new(client.clone(), bulks.clone());
        let datasets = AnalyticsKeyManager::new(client, bulks);
        let ds_id = ActorId::unique(&test_regions(), "eu").unwrap().to_string();
        tenants
            .provision("t1", "eu", &old, provider.as_ref())
            .await
            .unwrap();
        datasets
            .provision(
                &providers,
                DatasetKeyProvisionRequest {
                    tenant_id: "t1",
                    dataset_id: &ds_id,
                    home_region: "eu",
                    kek_ref: &old,
                },
            )
            .await
            .unwrap();

        tenants
            .rotate_kek("t1", "eu", &new, &providers)
            .await
            .unwrap();
        provider.destroy_kek(&old);

        let (record, _) = datasets.read(&ds_id, 0).await.unwrap().unwrap();
        assert_eq!(record.versions[0].kek_ref, new.as_str());
        let wrapped = WrappedDek::new(record.versions[0].wrapped_dek.clone()).unwrap();
        provider.unwrap(&new, &wrapped).await.unwrap();
    }

    #[tokio::test]
    async fn rewrap_kek_rewraps_all_versions_in_home_region_and_denies_foreign() {
        let (client, bulks, _state) = setup_cluster(true).await;
        let regions = test_regions();
        let ds_id = ActorId::unique(&regions, "eu").unwrap().to_string();

        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let us_provider = Arc::new(SimKeyProvider::new("sim-us"));
        let providers = RegionKeyProviders::new()
            .with_region("eu", eu_provider.clone())
            .with_region("us", us_provider.clone());

        let eu_kek_v1 = KekRef::new("sim://eu/transit/kek-1").unwrap();
        let eu_kek_v2 = KekRef::new("sim://eu/transit/kek-2").unwrap();
        let us_kek = KekRef::new("sim://us/transit/kek-1").unwrap();

        let manager = AnalyticsKeyManager::new(client.clone(), bulks.clone());
        let request = || DatasetKeyProvisionRequest {
            tenant_id: "t1",
            dataset_id: &ds_id,
            home_region: "eu",
            kek_ref: &eu_kek_v1,
        };
        // A tenant with no key record could not be revoked.
        assert!(matches!(
            manager.provision(&providers, request()).await,
            Err(CryptoError::NotFound(_))
        ));
        TenantKeyManager::new(client, bulks)
            .provision("t1", "eu", &eu_kek_v1, eu_provider.as_ref())
            .await
            .unwrap();
        let provisioned = manager
            .provision(
                &providers,
                DatasetKeyProvisionRequest {
                    tenant_id: "t1",
                    dataset_id: &ds_id,
                    home_region: "eu",
                    kek_ref: &eu_kek_v1,
                },
            )
            .await
            .unwrap();
        assert_eq!(provisioned.versions.len(), 1);
        let v1_before = provisioned.versions[0].clone();
        let v1_dek_before = eu_provider
            .unwrap(
                &eu_kek_v1,
                &WrappedDek::new(v1_before.wrapped_dek.clone()).unwrap(),
            )
            .await
            .unwrap();

        let rotated = manager
            .rotate_dek(&ds_id, &eu_kek_v1, &providers)
            .await
            .unwrap();
        assert_eq!(rotated.versions.len(), 2);
        let v2_before = rotated.versions[1].clone();
        let v2_dek_before = eu_provider
            .unwrap(
                &eu_kek_v1,
                &WrappedDek::new(v2_before.wrapped_dek.clone()).unwrap(),
            )
            .await
            .unwrap();

        // Foreign region is rejected with RegionDenied and zero cross-region KMS calls.
        assert!(matches!(
            manager.rewrap_kek(&ds_id, "us", &us_kek, &providers).await,
            Err(CryptoError::RegionDenied { .. })
        ));
        assert_eq!(us_provider.unwrap_count(), 0);
        assert_eq!(us_provider.wrap_count(), 0);

        let rewrapped = manager
            .rewrap_kek(&ds_id, "eu", &eu_kek_v2, &providers)
            .await
            .unwrap();
        assert_eq!(rewrapped.versions.len(), 2);
        for (after, before, dek_before) in [
            (&rewrapped.versions[0], &v1_before, &v1_dek_before),
            (&rewrapped.versions[1], &v2_before, &v2_dek_before),
        ] {
            assert_eq!(after.key_version, before.key_version);
            assert_eq!(after.kek_ref, eu_kek_v2.as_str());
            assert_ne!(after.wrapped_dek, before.wrapped_dek);
            let dek_after = eu_provider
                .unwrap(
                    &eu_kek_v2,
                    &WrappedDek::new(after.wrapped_dek.clone()).unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(dek_after.as_bytes(), dek_before.as_bytes());
        }
    }
}

#[cfg(not(madsim))]
#[test]
#[allow(clippy::disallowed_types, clippy::disallowed_methods)]
fn duckdb_decrypts_rust_written_encrypted_parquet() {
    use base64::Engine;
    use std::process::Command;

    let Ok(duckdb) = std::env::var("BEDROCK_DUCKDB") else {
        eprintln!("skipping DuckDB interop test: BEDROCK_DUCKDB unset");
        return;
    };

    let dek = Dek::generate();
    let pkey = derive_parquet_key(&dek, "eu_ds1", KeyVersion::first());
    let (bytes, _) = write_encrypted_parquet(&sample_events(), &pkey, "file-interop-1").unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.parquet");
    std::fs::write(&path, &bytes).unwrap();
    let path_str = path.to_str().unwrap().replace('\\', "/");
    let key_b64 = base64::engine::general_purpose::STANDARD.encode(pkey.as_bytes());

    let sql = format!(
        "PRAGMA add_parquet_key('k1', '{key_b64}'); \
         SELECT event_name, index_key, COALESCE(CAST(value AS VARCHAR), ''), attributes->>'$.k' \
         FROM read_parquet('{path_str}', encryption_config := {{footer_key: 'k1'}}) \
         ORDER BY timestamp;"
    );
    let output = Command::new(&duckdb)
        .args(["-noheader", "-csv", "-c", &sql])
        .output()
        .expect("run duckdb");
    assert!(
        output.status.success(),
        "duckdb failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 2, "unexpected stdout: {stdout}");
    assert_eq!(lines[0], "request_secret_beta,idx-a,,attr_marker_two");
    assert_eq!(lines[1], "request_secret_alpha,idx-b,42.5,attr_marker_one");

    let unkeyed = Command::new(&duckdb)
        .args(["-c", &format!("SELECT * FROM read_parquet('{path_str}');")])
        .output()
        .expect("run duckdb without key");
    assert!(!unkeyed.status.success(), "unkeyed read must fail");
    assert_eq!(bedrock_lib::analytics::TableKind::Events.as_str(), "events");
}

#[tokio::test]
#[ignore = "performance measurement; run explicitly with --ignored --nocapture"]
async fn measure_100k_events_encrypted_parquet_encode() {
    let rows: Vec<EventRow> = (0..100_000)
        .map(|i| EventRow {
            timestamp_ns: 1_767_000_000_000_000_000 + i * 1_000,
            committed_at_ms: 1_767_000_000_000,
            event_name: "http_request".into(),
            index_key: Some(format!("route-{}", i % 100)),
            value: Some((i % 500) as f64),
            attributes_json: Some(r#"{"method":"GET","status":200}"#.into()),
        })
        .collect();
    let batch = RowBatch::Events(rows);
    let pkey = derive_parquet_key(&Dek::generate(), "eu_ds1", KeyVersion::first());
    let start = bedrock_lib::monotonic_now();
    let (bytes, stats) = write_encrypted_parquet(&batch, &pkey, "perf-100k").unwrap();
    let elapsed = start.elapsed();
    assert_eq!(stats.row_count, 100_000);
    println!(
        "100k events encrypted Parquet: {} bytes in {} ms",
        bytes.len(),
        elapsed.as_millis()
    );
    assert!(
        elapsed.as_millis() < 2000,
        "encode took too long: {} ms",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn catalog_crypto_domain_separation_rotation_and_aad_tampering() {
    let dek = Dek::generate();
    let v1 = KeyVersion::first();
    let v2 = KeyVersion::new(2).unwrap();

    // Domain separation between catalog, WAL, and Parquet subkeys.
    let cat_key = derive_catalog_key(&dek, "eu_ds1");
    let wal_key = derive_wal_key(&dek, "eu_ds1", "eu:dc1:0");
    let pq_key = derive_parquet_key(&dek, "eu_ds1", v1);
    assert_ne!(cat_key.as_bytes(), wal_key.as_bytes());
    assert_ne!(cat_key.as_bytes(), pq_key.as_bytes());

    let plaintext = b"secret_manifest_id_xyz_s3_path_marker";
    let ct_v1 =
        encrypt_catalog_object(&dek, "t1", "eu_ds1", "manifest", "m1", v1, plaintext).unwrap();
    let ct_v2 =
        encrypt_catalog_object(&dek, "t1", "eu_ds1", "root", "current", v2, plaintext).unwrap();

    assert_eq!(aead::peek_key_version(&ct_v1).unwrap(), v1);
    assert_eq!(aead::peek_key_version(&ct_v2).unwrap(), v2);
    assert!(
        !ct_v1
            .windows(b"secret_manifest_id_xyz".len())
            .any(|w| w == b"secret_manifest_id_xyz")
    );

    let (dec_v1, pt1) =
        decrypt_catalog_object(&dek, "t1", "eu_ds1", "manifest", "m1", &ct_v1).unwrap();
    assert_eq!(dec_v1, v1);
    assert_eq!(&pt1[..], plaintext);

    let (dec_v2, pt2) =
        decrypt_catalog_object(&dek, "t1", "eu_ds1", "root", "current", &ct_v2).unwrap();
    assert_eq!(dec_v2, v2);
    assert_eq!(&pt2[..], plaintext);

    // Swapping object_kind, object_id, dataset_id, or tenant_id must fail authentication.
    for (t, d, kind, id) in [
        ("t2", "eu_ds1", "manifest", "m1"),
        ("t1", "eu_ds2", "manifest", "m1"),
        ("t1", "eu_ds1", "root", "m1"),
        ("t1", "eu_ds1", "manifest", "m2"),
    ] {
        assert!(matches!(
            decrypt_catalog_object(&dek, t, d, kind, id, &ct_v1),
            Err(CryptoError::Corruption(_))
        ));
    }
}

#[cfg(any(test, madsim, feature = "test-support"))]
mod s3_catalog_tests {
    use bedrock_lib::analytics::MAX_COMPACTION_INPUT_FILES;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use bedrock_lib::actors::ActorId;
    use bedrock_lib::analytics::catalog::{
        CATALOG_ROOT_KIND, CATALOG_ROOT_OBJECT_ID, CatalogError, CatalogObjectStore,
        CommitCompactionRequest, MemoryCatalogStore, QueryPlanRequest, RegisterOutcome, S3Catalog,
        S3CatalogConfig, catalog_manifest_path, catalog_root_path,
    };
    use bedrock_lib::analytics::pb;
    use bedrock_lib::analytics::{FileStats, TableKind, hour_partition, object_path, source_id};
    use bedrock_lib::crypto::aead;
    use bedrock_lib::crypto::analytics::{
        AnalyticsDatasetKeys, AnalyticsKeyResolver, AnalyticsKeyVersion,
        FORMAT_VERSION as KEY_VERSION, decrypt_catalog_object,
    };
    use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
    use bedrock_lib::crypto::sim::SimKeyProvider;
    use bedrock_lib::crypto::{
        CryptoError, Dek, KekRef, KeyProvider, KeyVersion, RegionKeyProviders,
    };
    use prost::Message;

    use super::test_regions;

    async fn setup_catalog(
        config: S3CatalogConfig,
    ) -> (
        String,
        String,
        Arc<MemoryCatalogStore>,
        Arc<S3Catalog>,
        Arc<Mutex<BTreeMap<String, AnalyticsDatasetKeys>>>,
        Arc<SimKeyProvider>,
        KekRef,
        Dek,
    ) {
        let regions = test_regions();
        let tenant = "t1".to_owned();
        let ds_id = ActorId::unique(&regions, "eu").unwrap().to_string();
        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let eu_kek = KekRef::new("sim://eu/transit/kek").unwrap();
        let dek = Dek::generate();
        let wrapped = eu_provider.wrap(&eu_kek, &dek).await.unwrap();
        let keys_record = AnalyticsDatasetKeys {
            format_version: KEY_VERSION,
            tenant_id: tenant.clone(),
            dataset_id: ds_id.clone(),
            home_region: "eu".into(),
            active_version: 1,
            versions: vec![AnalyticsKeyVersion {
                key_version: 1,
                wrapped_dek: wrapped.into_bytes(),
                kek_ref: eu_kek.as_str().into(),
                created_at_ms: 1,
            }],
            updated_at_ms: 1,
        };
        let datasets = Arc::new(Mutex::new(BTreeMap::from([(ds_id.clone(), keys_record)])));
        let tenants = Arc::new(Mutex::new(BTreeMap::new()));
        let providers = Arc::new(RegionKeyProviders::new().with_region("eu", eu_provider.clone()));
        let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
        let resolver = Arc::new(AnalyticsKeyResolver::in_memory(
            cache,
            providers,
            "eu",
            datasets.clone(),
            tenants,
        ));
        let store = Arc::new(MemoryCatalogStore::new());
        let catalog = Arc::new(S3Catalog::new(store.clone(), resolver, config));
        (
            tenant,
            ds_id,
            store,
            catalog,
            datasets,
            eu_provider,
            eu_kek,
            dek,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn make_file(
        tenant: &str,
        ds_id: &str,
        file_id: &str,
        table: TableKind,
        ts_ns: i64,
        tier: u32,
        byte_size: u64,
        service: Option<&str>,
        index_key: Option<&str>,
        trace_id: Option<&str>,
    ) -> pb::ManifestFileInput {
        let (dt, hr) = hour_partition(ts_ns);
        let s3_path = object_path(tenant, ds_id, ts_ns, file_id).unwrap();
        let stats = FileStats {
            row_count: 10,
            min_ts_ns: ts_ns,
            max_ts_ns: ts_ns + 1_000,
            committed_at_min_ms: ts_ns / 1_000_000,
            min_service: service.map(str::to_owned),
            max_service: service.map(str::to_owned),
            min_index_key: index_key.map(str::to_owned),
            max_index_key: index_key.map(str::to_owned),
            min_trace_id: trace_id.map(str::to_owned),
            max_trace_id: trace_id.map(str::to_owned),
        };
        pb::ManifestFileInput {
            file_id: file_id.to_owned(),
            table: table.to_proto() as i32,
            dt,
            hr,
            s3_path,
            tier,
            key_version: 1,
            row_count: 10,
            byte_size,
            min_ts_ns: ts_ns,
            max_ts_ns: ts_ns + 1_000,
            stats_json: stats.to_json(),
            committed_at_min_ms: ts_ns / 1_000_000,
            created_at_ms: ts_ns / 1_000_000,
        }
    }

    #[tokio::test]
    async fn register_rules_6_7_8_9_and_orphan_cleanup() {
        let (tenant, ds_id, store, catalog, datasets, eu_provider, eu_kek, dek) =
            setup_catalog(S3CatalogConfig::default()).await;
        let _ = (datasets, eu_provider, eu_kek);
        let base_ts = 1_767_000_000_000_000_000i64; // 09:20Z
        let next_hr = base_ts + 3_600_000_000_000; // 10:20Z
        let dc1 = source_id("eu", "eu-dc1", 0);
        let dc2 = source_id("eu", "eu-dc2", 0);

        // Rule 6: multi-hour, multi-table flush registers atomically in one root commit.
        let f1 = make_file(
            &tenant,
            &ds_id,
            "file-secret-01",
            TableKind::Events,
            base_ts,
            0,
            100,
            None,
            Some("idx-secret-alpha"),
            None,
        );
        let f2 = make_file(
            &tenant,
            &ds_id,
            "f2",
            TableKind::Events,
            next_hr,
            0,
            120,
            None,
            Some("idx-b"),
            None,
        );
        let f3 = make_file(
            &tenant,
            &ds_id,
            "f3",
            TableKind::Logs,
            base_ts,
            0,
            80,
            Some("gateway"),
            None,
            Some("tr-1"),
        );
        let out = catalog
            .register_file(&tenant, &ds_id, &dc1, 0, 2, vec![f1, f2, f3])
            .await
            .unwrap();
        let RegisterOutcome::Registered {
            watermark,
            manifest_ids,
        } = out
        else {
            panic!("expected Registered, got {out:?}");
        };
        assert_eq!(watermark, 2);
        assert_eq!(manifest_ids.len(), 2); // one manifest per table
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            2
        );
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc2).await.unwrap(),
            0
        );

        // Ciphertext on S3 must contain no plaintext metadata markers.
        let root_path = catalog_root_path(&tenant, &ds_id).unwrap();
        let root_ct = store.get_raw(&root_path).unwrap();
        for marker in [
            dc1.as_bytes(),
            manifest_ids[0].as_bytes(),
            b"file-secret-01",
            b"idx-secret-alpha",
        ] {
            assert!(
                !root_ct.windows(marker.len()).any(|w| w == marker),
                "plaintext leaked into current.bin"
            );
        }
        let (_, root_pt) = decrypt_catalog_object(
            &dek,
            &tenant,
            &ds_id,
            CATALOG_ROOT_KIND,
            CATALOG_ROOT_OBJECT_ID,
            &root_ct,
        )
        .unwrap();
        let decoded_root = pb::CatalogRoot::decode(root_pt.as_slice()).unwrap();
        assert_eq!(decoded_root.watermarks.get(&dc1).copied(), Some(2));
        let m_path = catalog_manifest_path(&tenant, &ds_id, &manifest_ids[0]).unwrap();
        let m_ct = store.get_raw(&m_path).unwrap();
        assert!(!m_ct.windows(b"parquet".len()).any(|w| w == b"parquet"));
        assert!(
            !m_ct
                .windows(b"file-secret-01".len())
                .any(|w| w == b"file-secret-01")
        );

        let objects_before = store
            .list_prefix(&format!("{tenant}/{ds_id}/"))
            .await
            .unwrap();
        let deletes_before = store.deleted_order().len();

        // Rule 7 & 8: AlreadyRegistered, Gap, Overlap are no-ops and pre-check avoids writing child manifests.
        let dup = make_file(
            &tenant,
            &ds_id,
            "f-dup",
            TableKind::Events,
            base_ts,
            0,
            50,
            None,
            None,
            None,
        );
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 0, 2, vec![dup.clone()])
                .await
                .unwrap(),
            RegisterOutcome::AlreadyRegistered { watermark: 2 }
        );
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 3, 4, vec![dup.clone()])
                .await
                .unwrap(),
            RegisterOutcome::Gap { watermark: 2 }
        );
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 1, 3, vec![dup])
                .await
                .unwrap(),
            RegisterOutcome::Overlap { watermark: 2 }
        );
        let objects_after = store
            .list_prefix(&format!("{tenant}/{ds_id}/"))
            .await
            .unwrap();
        assert_eq!(
            objects_before, objects_after,
            "orphan manifests must be deleted"
        );
        assert_eq!(
            store.deleted_order().len(),
            deletes_before,
            "pre-check must avoid writing orphan manifests on AlreadyRegistered/Gap/Overlap"
        );

        // Rule 9: second DC source WAL has an independent watermark.
        let dc2_file = make_file(
            &tenant,
            &ds_id,
            "f-dc2",
            TableKind::Events,
            base_ts,
            0,
            90,
            None,
            Some("idx-c"),
            None,
        );
        let out2 = catalog
            .register_file(&tenant, &ds_id, &dc2, 0, 5, vec![dc2_file])
            .await
            .unwrap();
        assert!(matches!(
            out2,
            RegisterOutcome::Registered { watermark: 5, .. }
        ));
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            2
        );
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc2).await.unwrap(),
            5
        );

        // Ambiguous Unavailable on root put must NOT delete the newly written child manifest.
        let count_before_ambig = store
            .list_prefix(&format!("{tenant}/{ds_id}/_catalog/manifests/"))
            .await
            .unwrap()
            .len();
        store.set_fail_next_put_for(
            root_path.clone(),
            CatalogError::Unavailable("simulated timeout".into()),
        );
        let f_ambig = make_file(
            &tenant,
            &ds_id,
            "f-ambig",
            TableKind::Events,
            base_ts,
            0,
            10,
            None,
            None,
            None,
        );
        let err = catalog
            .register_file(&tenant, &ds_id, &dc1, 2, 3, vec![f_ambig])
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)));
        assert_eq!(
            store
                .list_prefix(&format!("{tenant}/{ds_id}/_catalog/manifests/"))
                .await
                .unwrap()
                .len(),
            count_before_ambig + 1
        );
    }

    #[tokio::test]
    async fn compaction_rule_11_compact_manifests_and_gc_rule_12() {
        let (tenant, ds_id, store, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let t0 = 1_767_000_000_000_000_000i64; // 09:20Z
        let t1 = t0 + 3_600_000_000_000; // 10:20Z
        let dc1 = source_id("eu", "eu-dc1", 0);

        let f1 = make_file(
            &tenant,
            &ds_id,
            "f1",
            TableKind::Events,
            t0,
            0,
            100,
            None,
            None,
            None,
        );
        let f_keep = make_file(
            &tenant,
            &ds_id,
            "f-keep",
            TableKind::Events,
            t1,
            0,
            110,
            None,
            None,
            None,
        );
        let f2 = make_file(
            &tenant,
            &ds_id,
            "f2",
            TableKind::Events,
            t0 + 60_000_000_000,
            0,
            90,
            None,
            None,
            None,
        );

        store.put_raw(&f1.s3_path, vec![1u8; 4]);
        store.put_raw(&f_keep.s3_path, vec![2u8; 4]);
        store.put_raw(&f2.s3_path, vec![3u8; 4]);

        let RegisterOutcome::Registered {
            manifest_ids: m1_ids,
            ..
        } = catalog
            .register_file(
                &tenant,
                &ds_id,
                &dc1,
                0,
                1,
                vec![f1.clone(), f_keep.clone()],
            )
            .await
            .unwrap()
        else {
            panic!("expected registered");
        };
        let RegisterOutcome::Registered {
            manifest_ids: m2_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 1, 2, vec![f2.clone()])
            .await
            .unwrap()
        else {
            panic!("expected registered");
        };
        let m1 = m1_ids[0].clone();
        let m2 = m2_ids[0].clone();

        // plan_compactions groups the two closed-hour tier-0 files in hour 09.
        let now_ms = (t1 / 1_000_000) + 10_000_000;
        let plans = catalog
            .plan_compactions(&tenant, &ds_id, now_ms, 60_000)
            .await
            .unwrap();
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].target_tier, 1);
        assert_eq!(plans[0].input_files.len(), 2);

        // Partial compaction replaces f1 + f2 with f_comp, keeping unreplaced f_keep alive!
        let f_comp = make_file(
            &tenant,
            &ds_id,
            "f-comp",
            TableKind::Events,
            t0,
            1,
            150,
            None,
            None,
            None,
        );
        store.put_raw(&f_comp.s3_path, vec![4u8; 4]);

        let grace_ms = 60_000;
        let committed = catalog
            .commit_compaction(
                &tenant,
                &ds_id,
                CommitCompactionRequest {
                    input_manifest_ids: vec![m1.clone(), m2.clone()],
                    replaced_file_ids: vec!["f1".into(), "f2".into()],
                    output_files: vec![f_comp.clone()],
                    now_ms,
                    grace_ms,
                },
            )
            .await
            .unwrap();
        assert!(committed);

        // Rule 11: repeating commit_compaction with stale manifest IDs returns false.
        let stale = catalog
            .commit_compaction(
                &tenant,
                &ds_id,
                CommitCompactionRequest {
                    input_manifest_ids: vec![m1.clone(), m2.clone()],
                    replaced_file_ids: vec!["f1".into(), "f2".into()],
                    output_files: vec![f_comp.clone()],
                    now_ms,
                    grace_ms,
                },
            )
            .await
            .unwrap();
        assert!(!stale);

        // Surviving file f_keep and new f_comp must both be queryable; watermark never shrinks.
        let files = catalog
            .plan_query(
                &tenant,
                &ds_id,
                QueryPlanRequest {
                    table: TableKind::Events,
                    start_ts_ns: t0 - 1,
                    end_ts_ns: t1 + 10_000,
                    service_name: None,
                    index_key: None,
                    trace_id: None,
                },
            )
            .await
            .unwrap();
        let file_ids: Vec<&str> = files.iter().map(|f| f.file_id.as_str()).collect();
        assert_eq!(file_ids, vec!["f-comp", "f-keep"]);
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            2
        );

        // Rule 8: repeated RegisterFile after compaction still returns AlreadyRegistered.
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![f1.clone()])
                .await
                .unwrap(),
            RegisterOutcome::AlreadyRegistered { watermark: 2 }
        );

        // Rule 12: before grace_ms elapses, run_gc deletes nothing.
        let gc_early = catalog
            .run_gc(&tenant, &ds_id, now_ms + grace_ms - 1)
            .await
            .unwrap();
        assert_eq!(gc_early.removed_entries, 0);
        assert!(store.contains(&f1.s3_path));
        assert!(store.contains(&f2.s3_path));

        // After grace_ms elapses, run_gc deletes replaced Parquet & old manifests, keeping f_keep and f_comp.
        let gc_done = catalog
            .run_gc(&tenant, &ds_id, now_ms + grace_ms + 1_000)
            .await
            .unwrap();
        assert_eq!(gc_done.removed_entries, 4); // m1, m2, f1, f2
        assert!(!store.contains(&f1.s3_path));
        assert!(!store.contains(&f2.s3_path));
        assert!(store.contains(&f_keep.s3_path));
        assert!(store.contains(&f_comp.s3_path));

        // compact_manifests merges two same-(table, tier) manifests without rewriting Parquet files.
        let f3 = make_file(
            &tenant,
            &ds_id,
            "f3",
            TableKind::Events,
            t0 + 120_000_000_000,
            1,
            50,
            None,
            None,
            None,
        );
        let f4 = make_file(
            &tenant,
            &ds_id,
            "f4",
            TableKind::Events,
            t0 + 180_000_000_000,
            1,
            50,
            None,
            None,
            None,
        );
        store.put_raw(&f3.s3_path, vec![5u8; 4]);
        store.put_raw(&f4.s3_path, vec![6u8; 4]);
        let RegisterOutcome::Registered {
            manifest_ids: m3_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 2, 3, vec![f3.clone()])
            .await
            .unwrap()
        else {
            panic!();
        };
        let RegisterOutcome::Registered {
            manifest_ids: m4_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 3, 4, vec![f4.clone()])
            .await
            .unwrap()
        else {
            panic!();
        };
        let merged = catalog
            .compact_manifests(
                &tenant,
                &ds_id,
                vec![m3_ids[0].clone(), m4_ids[0].clone()],
                now_ms + 200_000,
                grace_ms,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(merged.file_count, 2);

        // Stale compact_manifests returns None.
        assert!(
            catalog
                .compact_manifests(
                    &tenant,
                    &ds_id,
                    vec![m3_ids[0].clone(), m4_ids[0].clone()],
                    now_ms + 200_000,
                    grace_ms,
                )
                .await
                .unwrap()
                .is_none()
        );

        // GC after compact_manifests deletes old manifests only; Parquet files survive.
        catalog
            .run_gc(&tenant, &ds_id, now_ms + 200_000 + grace_ms)
            .await
            .unwrap();
        assert!(store.contains(&f3.s3_path));
        assert!(store.contains(&f4.s3_path));
        assert!(!store.contains(&catalog_manifest_path(&tenant, &ds_id, &m3_ids[0]).unwrap()));

        // expire_retention + run_gc with delete_referenced_files = true deletes Parquet BEFORE manifest!
        let exp_time = now_ms + 400_000;
        let expired = catalog
            .expire_retention(&tenant, &ds_id, t0 + 1_000_000_000_000, exp_time, grace_ms)
            .await
            .unwrap();
        assert!(expired.contains(&merged.manifest_id));
        // Watermark stays at 4 even after retention expiry.
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            4
        );

        let before_deletes = store.deleted_order().len();
        catalog
            .run_gc(&tenant, &ds_id, exp_time + grace_ms)
            .await
            .unwrap();
        let new_deletes = &store.deleted_order()[before_deletes..];
        let merged_path = catalog_manifest_path(&tenant, &ds_id, &merged.manifest_id).unwrap();
        let f3_idx = new_deletes.iter().position(|p| p == &f3.s3_path).unwrap();
        let f4_idx = new_deletes.iter().position(|p| p == &f4.s3_path).unwrap();
        let m_idx = new_deletes.iter().position(|p| p == &merged_path).unwrap();
        assert!(
            f3_idx < m_idx && f4_idx < m_idx,
            "Parquet objects must be deleted BEFORE manifest"
        );
        assert!(!store.contains(&f3.s3_path));
        assert!(!store.contains(&f4.s3_path));
        assert!(!store.contains(&merged_path));

        // Idempotent repeat GC on empty / already-deleted state.
        let repeat = catalog
            .run_gc(&tenant, &ds_id, exp_time + grace_ms + 1000)
            .await
            .unwrap();
        assert_eq!(repeat.removed_entries, 0);
    }

    #[tokio::test]
    async fn etag_cache_lru_pruning_cas_retry_rotation_and_purge() {
        let (tenant, ds_id, store, catalog, datasets, eu_provider, eu_kek, _dek_v1) =
            setup_catalog(S3CatalogConfig {
                root_cache_capacity: 4,
                manifest_cache_capacity: 2,
                max_cas_retries: 8,
                compaction_target_bytes: 1024,
                compaction_min_files: 2,
            })
            .await;
        let t0 = 1_767_000_000_000_000_000i64;
        let dc1 = source_id("eu", "eu-dc1", 0);

        let f1 = make_file(
            &tenant,
            &ds_id,
            "f1",
            TableKind::Logs,
            t0,
            0,
            100,
            Some("alpha"),
            None,
            Some("trace-1"),
        );
        store.put_raw(&f1.s3_path, b"data1".to_vec());
        catalog
            .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![f1.clone()])
            .await
            .unwrap();

        // Repeated reads hit ETag If-None-Match (NotModified).
        let nm_before = store.not_modified_count();
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            1
        );
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            1
        );
        assert_eq!(store.not_modified_count() - nm_before, 2);

        // Rotate DEK to v2; catalog reads v1 manifest and writes v2 root on next CAS commit.
        let dek_v2 = Dek::generate();
        let wrapped_v2 = eu_provider.wrap(&eu_kek, &dek_v2).await.unwrap();
        {
            let mut guard = datasets.lock().unwrap();
            let rec = guard.get_mut(&ds_id).unwrap();
            rec.active_version = 2;
            rec.versions.push(AnalyticsKeyVersion {
                key_version: 2,
                wrapped_dek: wrapped_v2.into_bytes(),
                kek_ref: eu_kek.as_str().into(),
                created_at_ms: 2,
            });
        }

        let f2 = make_file(
            &tenant,
            &ds_id,
            "f2",
            TableKind::Logs,
            t0 + 10_000,
            0,
            100,
            Some("beta"),
            None,
            Some("trace-2"),
        );
        let f3 = make_file(
            &tenant,
            &ds_id,
            "f3",
            TableKind::Logs,
            t0 + 20_000,
            0,
            100,
            Some("gamma"),
            None,
            Some("trace-3"),
        );

        let root_path = catalog_root_path(&tenant, &ds_id).unwrap();
        let root_path_clone = root_path.clone();
        catalog
            .register_file(&tenant, &ds_id, &dc1, 1, 2, vec![f2])
            .await
            .unwrap();
        let root_ct = store.get_raw(&root_path).unwrap();
        assert_eq!(
            aead::peek_key_version(&root_ct).unwrap(),
            KeyVersion::new(2).unwrap()
        );

        // LRU manifest cache stays bounded at exactly capacity 2 after registering 3 manifests.
        catalog
            .register_file(&tenant, &ds_id, &dc1, 2, 3, vec![f3])
            .await
            .unwrap();
        assert_eq!(catalog.manifest_cache_len(), 2);

        // After rotating to v2 and evicting f1 from the LRU manifest cache, plan_query must
        // reload and decrypt f1's v1 manifest from S3.
        let reloaded_v1 = catalog
            .plan_query(
                &tenant,
                &ds_id,
                QueryPlanRequest {
                    table: TableKind::Logs,
                    start_ts_ns: t0,
                    end_ts_ns: t0 + 1_000,
                    service_name: Some("alpha".into()),
                    index_key: None,
                    trace_id: Some("trace-1".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(reloaded_v1.len(), 1);
        assert_eq!(reloaded_v1[0].file_id, "f1");

        // Stats pruning returns only matching file.
        let matched = catalog
            .plan_query(
                &tenant,
                &ds_id,
                QueryPlanRequest {
                    table: TableKind::Logs,
                    start_ts_ns: t0,
                    end_ts_ns: t0 + 100_000,
                    service_name: Some("beta".into()),
                    index_key: None,
                    trace_id: Some("trace-2".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].file_id, "f2");

        // Trigger a root CAS conflict during expire_retention and verify retry preserves competing watermark
        // and all 3 manifests written so far.
        let competing_root_bytes = {
            let ct = store.get_raw(&root_path).unwrap();
            let (_, pt) = decrypt_catalog_object(
                &dek_v2,
                &tenant,
                &ds_id,
                CATALOG_ROOT_KIND,
                CATALOG_ROOT_OBJECT_ID,
                &ct,
            )
            .unwrap();
            let mut decoded = pb::CatalogRoot::decode(pt.as_slice()).unwrap();
            decoded.watermarks.insert("eu:eu-dc9:0".into(), 7);
            decoded.generation += 1;
            bedrock_lib::crypto::analytics::encrypt_catalog_object(
                &dek_v2,
                &tenant,
                &ds_id,
                CATALOG_ROOT_KIND,
                CATALOG_ROOT_OBJECT_ID,
                KeyVersion::new(2).unwrap(),
                &decoded.encode_to_vec(),
            )
            .unwrap()
        };
        store.set_before_put(Box::new(move |path, state| {
            if path == root_path_clone {
                state.put_raw(path, competing_root_bytes);
            }
        }));
        let expired = catalog
            .expire_retention(&tenant, &ds_id, t0 + 100_000_000, 2_000_000_000_000, 60_000)
            .await
            .unwrap();
        assert_eq!(expired.len(), 3);
        assert_eq!(
            catalog
                .get_watermark(&tenant, &ds_id, "eu:eu-dc9:0")
                .await
                .unwrap(),
            7
        );

        // purge_dataset leaves only the tombstone under {tenant}/{ds_id}/ and evicts caches.
        let deleted = catalog.purge_dataset(&tenant, &ds_id).await.unwrap();
        assert!(deleted >= 1);
        assert_eq!(
            store
                .list_prefix(&format!("{tenant}/{ds_id}/"))
                .await
                .unwrap(),
            vec![catalog_root_path(&tenant, &ds_id).unwrap()]
        );
        assert_eq!(catalog.root_cache_len(), 0);
        assert_eq!(catalog.manifest_cache_len(), 0);
    }

    #[tokio::test]
    async fn validation_compaction_collisions_and_plan_compactions_chunk_ids() {
        let (tenant, ds_id, store, catalog, _, _, _, _) = setup_catalog(S3CatalogConfig {
            compaction_target_bytes: 150,
            compaction_min_files: 2,
            ..S3CatalogConfig::default()
        })
        .await;
        let t0 = 1_767_000_000_000_000_000i64;
        let dc1 = source_id("eu", "eu-dc1", 0);

        let valid = make_file(
            &tenant,
            &ds_id,
            "f-valid",
            TableKind::Events,
            t0,
            0,
            60,
            None,
            Some("k1"),
            None,
        );

        // Reject cross-tenant, traversal, and _catalog/ s3_paths, key_version == 0, and bad FileStats.
        let mut cross_tenant = valid.clone();
        cross_tenant.s3_path = format!("other/{ds_id}/dt=2025-12-29/hr=09/f.parquet");
        let mut traversal = valid.clone();
        traversal.s3_path = format!("{tenant}/{ds_id}/dt=2025-12-29/../f.parquet");
        let mut catalog_path = valid.clone();
        catalog_path.s3_path = format!("{tenant}/{ds_id}/_catalog/current.bin");
        let mut bad_kv = valid.clone();
        bad_kv.key_version = 0;
        let mut bad_stats_order = valid.clone();
        bad_stats_order.stats_json = serde_json::to_string(&FileStats {
            row_count: 1,
            min_ts_ns: t0,
            max_ts_ns: t0 + 1,
            committed_at_min_ms: 0,
            min_service: Some("z".into()),
            max_service: Some("a".into()),
            min_index_key: None,
            max_index_key: None,
            min_trace_id: None,
            max_trace_id: None,
        })
        .unwrap();
        let mut bad_stats_half = valid.clone();
        bad_stats_half.stats_json = serde_json::to_string(&FileStats {
            row_count: 1,
            min_ts_ns: t0,
            max_ts_ns: t0 + 1,
            committed_at_min_ms: 0,
            min_service: Some("a".into()),
            max_service: None,
            min_index_key: None,
            max_index_key: None,
            min_trace_id: None,
            max_trace_id: None,
        })
        .unwrap();

        for bad in [
            cross_tenant,
            traversal,
            catalog_path.clone(),
            bad_kv,
            bad_stats_order,
            bad_stats_half,
        ] {
            assert!(
                matches!(
                    catalog
                        .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![bad])
                        .await,
                    Err(CatalogError::InvalidInput(_))
                ),
                "expected InvalidInput"
            );
        }

        // Register three manifests: f1 (60B), f2 (60B), f3 (100B). With target 150B,
        // plan_compactions must pick only [f1, f2] and exclude f3's manifest_id!
        let f1 = make_file(
            &tenant,
            &ds_id,
            "f1",
            TableKind::Events,
            t0,
            0,
            60,
            None,
            None,
            None,
        );
        let f2 = make_file(
            &tenant,
            &ds_id,
            "f2",
            TableKind::Events,
            t0 + 1000,
            0,
            60,
            None,
            None,
            None,
        );
        let f3 = make_file(
            &tenant,
            &ds_id,
            "f3",
            TableKind::Events,
            t0 + 2000,
            0,
            100,
            None,
            None,
            None,
        );
        let f_keep = make_file(
            &tenant,
            &ds_id,
            "f-keep",
            TableKind::Events,
            t0 + 3_600_000_000_000,
            0,
            10,
            None,
            None,
            None,
        );
        let RegisterOutcome::Registered {
            manifest_ids: m1_ids,
            ..
        } = catalog
            .register_file(
                &tenant,
                &ds_id,
                &dc1,
                0,
                1,
                vec![f1.clone(), f_keep.clone()],
            )
            .await
            .unwrap()
        else {
            panic!();
        };
        let RegisterOutcome::Registered {
            manifest_ids: m2_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 1, 2, vec![f2.clone()])
            .await
            .unwrap()
        else {
            panic!();
        };
        let RegisterOutcome::Registered {
            manifest_ids: m3_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 2, 3, vec![f3.clone()])
            .await
            .unwrap()
        else {
            panic!();
        };
        let m1 = m1_ids[0].clone();
        let m2 = m2_ids[0].clone();
        let m3 = m3_ids[0].clone();

        let now_ms = (t0 / 1_000_000) + 10_000_000;
        let plans = catalog
            .plan_compactions(&tenant, &ds_id, now_ms, 60_000)
            .await
            .unwrap();
        assert_eq!(plans.len(), 1);
        let ids: Vec<&str> = plans[0]
            .input_files
            .iter()
            .map(|f| f.file_id.as_str())
            .collect();
        assert_eq!(ids, vec!["f1", "f2"]);
        assert!(plans[0].input_manifest_ids.contains(&m1));
        assert!(plans[0].input_manifest_ids.contains(&m2));
        assert!(!plans[0].input_manifest_ids.contains(&m3));

        // commit_compaction rejects:
        // - replaced_file_ids not in input_manifest_ids
        // - output s3_path escaping dataset prefix / _catalog/
        // - output colliding with replaced s3_path or surviving file_id/s3_path
        // - duplicate output file_id or s3_path
        let out_ok = make_file(
            &tenant,
            &ds_id,
            "f-out",
            TableKind::Events,
            t0,
            1,
            80,
            None,
            None,
            None,
        );
        assert!(matches!(
            catalog
                .commit_compaction(
                    &tenant,
                    &ds_id,
                    CommitCompactionRequest {
                        input_manifest_ids: vec![m1.clone(), m2.clone()],
                        replaced_file_ids: vec!["not-present".into()],
                        output_files: vec![out_ok.clone()],
                        now_ms,
                        grace_ms: 60_000,
                    },
                )
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
        assert!(matches!(
            catalog
                .commit_compaction(
                    &tenant,
                    &ds_id,
                    CommitCompactionRequest {
                        input_manifest_ids: vec![m1.clone(), m2.clone()],
                        replaced_file_ids: vec!["f1".into(), "f2".into()],
                        output_files: vec![catalog_path],
                        now_ms,
                        grace_ms: 60_000,
                    },
                )
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
        let mut collides_replaced = out_ok.clone();
        collides_replaced.s3_path = f1.s3_path.clone();
        let mut collides_surviving_id = out_ok.clone();
        collides_surviving_id.file_id = f_keep.file_id.clone();
        let mut collides_surviving_path = out_ok.clone();
        collides_surviving_path.s3_path = f_keep.s3_path.clone();
        for bad_out in [
            collides_replaced,
            collides_surviving_id,
            collides_surviving_path,
        ] {
            assert!(matches!(
                catalog
                    .commit_compaction(
                        &tenant,
                        &ds_id,
                        CommitCompactionRequest {
                            input_manifest_ids: vec![m1.clone(), m2.clone()],
                            replaced_file_ids: vec!["f1".into(), "f2".into()],
                            output_files: vec![bad_out],
                            now_ms,
                            grace_ms: 60_000,
                        },
                    )
                    .await,
                Err(CatalogError::InvalidInput(_))
            ));
        }
        let mut dup_out_path = out_ok.clone();
        dup_out_path.file_id = "f-out-2".into();
        for outputs in [
            vec![out_ok.clone(), out_ok.clone()],
            vec![out_ok, dup_out_path],
        ] {
            assert!(matches!(
                catalog
                    .commit_compaction(
                        &tenant,
                        &ds_id,
                        CommitCompactionRequest {
                            input_manifest_ids: vec![m1.clone(), m2.clone()],
                            replaced_file_ids: vec!["f1".into(), "f2".into()],
                            output_files: outputs,
                            now_ms,
                            grace_ms: 60_000,
                        },
                    )
                    .await,
                Err(CatalogError::InvalidInput(_))
            ));
        }

        // compact_manifests rejects mismatched (table, tier).
        let f_log = make_file(
            &tenant,
            &ds_id,
            "f-log",
            TableKind::Logs,
            t0,
            0,
            50,
            Some("svc"),
            None,
            None,
        );
        let RegisterOutcome::Registered {
            manifest_ids: log_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 3, 4, vec![f_log])
            .await
            .unwrap()
        else {
            panic!();
        };
        assert!(matches!(
            catalog
                .compact_manifests(
                    &tenant,
                    &ds_id,
                    vec![m2.clone(), log_ids[0].clone()],
                    now_ms,
                    60_000
                )
                .await,
            Err(CatalogError::InvalidInput(_))
        ));

        // Corrupting a manifest in the store must never poison run_gc or caches.
        let f_t1 = make_file(
            &tenant,
            &ds_id,
            "f-t1",
            TableKind::Events,
            t0,
            1,
            50,
            None,
            None,
            None,
        );
        let RegisterOutcome::Registered {
            manifest_ids: t1_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 4, 5, vec![f_t1])
            .await
            .unwrap()
        else {
            panic!();
        };
        assert!(matches!(
            catalog
                .compact_manifests(&tenant, &ds_id, vec![m3, t1_ids[0].clone()], now_ms, 60_000)
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
        assert!(store.contains(&catalog_manifest_path(&tenant, &ds_id, &m2).unwrap()));
    }

    #[tokio::test]
    async fn revocation_on_caches_corruption_isolation_and_query_edge_cases() {
        use bedrock_lib::crypto::records::{KeyVersionEntry, RecordState, TenantKeyRecord};

        let regions = test_regions();
        let tenant1 = "t1".to_owned();
        let tenant2 = "t2".to_owned();
        let ds1 = ActorId::unique(&regions, "eu").unwrap().to_string();
        let ds2 = ActorId::unique(&regions, "eu").unwrap().to_string();
        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let eu_kek = KekRef::new("sim://eu/transit/kek").unwrap();
        let dek1 = Dek::generate();
        let dek2 = Dek::generate();
        let w1 = eu_provider.wrap(&eu_kek, &dek1).await.unwrap();
        let w2 = eu_provider.wrap(&eu_kek, &dek2).await.unwrap();
        let datasets = Arc::new(Mutex::new(BTreeMap::from([
            (
                ds1.clone(),
                AnalyticsDatasetKeys {
                    format_version: KEY_VERSION,
                    tenant_id: tenant1.clone(),
                    dataset_id: ds1.clone(),
                    home_region: "eu".into(),
                    active_version: 1,
                    versions: vec![AnalyticsKeyVersion {
                        key_version: 1,
                        wrapped_dek: w1.into_bytes(),
                        kek_ref: eu_kek.as_str().into(),
                        created_at_ms: 1,
                    }],
                    updated_at_ms: 1,
                },
            ),
            (
                ds2.clone(),
                AnalyticsDatasetKeys {
                    format_version: KEY_VERSION,
                    tenant_id: tenant2.clone(),
                    dataset_id: ds2.clone(),
                    home_region: "eu".into(),
                    active_version: 1,
                    versions: vec![AnalyticsKeyVersion {
                        key_version: 1,
                        wrapped_dek: w2.into_bytes(),
                        kek_ref: eu_kek.as_str().into(),
                        created_at_ms: 1,
                    }],
                    updated_at_ms: 1,
                },
            ),
        ])));
        let tenants = Arc::new(Mutex::new(BTreeMap::new()));
        let providers = Arc::new(RegionKeyProviders::new().with_region("eu", eu_provider));
        let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
        let resolver = Arc::new(AnalyticsKeyResolver::in_memory(
            cache,
            providers,
            "eu",
            datasets,
            tenants.clone(),
        ));
        let store = Arc::new(MemoryCatalogStore::new());
        let catalog = Arc::new(S3Catalog::new(
            store.clone(),
            resolver,
            S3CatalogConfig::default(),
        ));
        let dc1 = source_id("eu", "eu-dc1", 0);

        // Edge cases for plan_query: negative timestamps, == boundaries, index_key, None stats, table pruning.
        let neg_ts = -1_000_000_000i64;
        let f_neg = make_file(
            &tenant1,
            &ds1,
            "f-neg",
            TableKind::Events,
            neg_ts,
            0,
            50,
            None,
            Some("idx-x"),
            None,
        );
        let f_no_stats = make_file(
            &tenant1,
            &ds1,
            "f-none",
            TableKind::Events,
            neg_ts + 10_000,
            0,
            50,
            None,
            None,
            None,
        );
        store.put_raw(&f_neg.s3_path, b"neg".to_vec());
        catalog
            .register_file(&tenant1, &ds1, &dc1, 0, 1, vec![f_neg, f_no_stats])
            .await
            .unwrap();

        // Exact equality boundary (end_ts_ns == min_ts_ns) matches f-neg only.
        let eq_hits = catalog
            .plan_query(
                &tenant1,
                &ds1,
                QueryPlanRequest {
                    table: TableKind::Events,
                    start_ts_ns: neg_ts - 500,
                    end_ts_ns: neg_ts,
                    service_name: None,
                    index_key: Some("idx-x".into()),
                    trace_id: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(eq_hits.len(), 1);
        assert_eq!(eq_hits[0].file_id, "f-neg");

        // Wrong table prunes everything.
        let wrong_table = catalog
            .plan_query(
                &tenant1,
                &ds1,
                QueryPlanRequest {
                    table: TableKind::Metrics,
                    start_ts_ns: neg_ts - 500,
                    end_ts_ns: neg_ts + 50_000,
                    service_name: None,
                    index_key: None,
                    trace_id: None,
                },
            )
            .await
            .unwrap();
        assert!(wrong_table.is_empty());

        // Populate ds2 cache and confirm purge_dataset on ds2 leaves ds1 completely intact.
        let f_ds2 = make_file(
            &tenant2,
            &ds2,
            "f-ds2",
            TableKind::Events,
            1000,
            0,
            50,
            None,
            None,
            None,
        );
        store.put_raw(&f_ds2.s3_path, b"ds2".to_vec());
        catalog
            .register_file(&tenant2, &ds2, &dc1, 0, 1, vec![f_ds2.clone()])
            .await
            .unwrap();
        assert_eq!(catalog.root_cache_len(), 2);
        assert_eq!(catalog.manifest_cache_len(), 2);

        catalog.purge_dataset(&tenant2, &ds2).await.unwrap();
        assert_eq!(catalog.root_cache_len(), 1);
        assert_eq!(catalog.manifest_cache_len(), 1);
        assert_eq!(
            catalog.get_watermark(&tenant1, &ds1, &dc1).await.unwrap(),
            1
        );
        assert!(!store.contains(&f_ds2.s3_path));

        // Corrupt bytes for a fresh ds3 must never be inserted into caches.
        let bad_root = catalog_root_path(&tenant2, &ds2).unwrap();
        store.put_raw(&bad_root, b"corrupt-bytes".to_vec());
        assert!(matches!(
            catalog.read_root(&tenant2, &ds2).await,
            Err(CatalogError::Crypto(CryptoError::Corruption(_)))
        ));
        assert_eq!(catalog.root_cache_len(), 1);

        // Revoking tenant1 must fail BOTH 304 NotModified (get_watermark) AND manifest_cache hits (plan_query)
        // and evict tenant1's dataset from both caches.
        tenants.lock().unwrap().insert(
            (tenant1.clone(), "eu".into()),
            TenantKeyRecord {
                tenant_id: tenant1.clone(),
                region: "eu".into(),
                active_version: 1,
                state: RecordState::Revoked as i32,
                versions: vec![KeyVersionEntry {
                    key_version: 1,
                    kek_ref: eu_kek.as_str().into(),
                    wrapped_dek: vec![],
                    created_at_ms: 1,
                }],
                updated_at_ms: 2,
            },
        );
        let nm_before = store.not_modified_count();
        assert!(matches!(
            catalog.get_watermark(&tenant1, &ds1, &dc1).await,
            Err(CatalogError::Crypto(CryptoError::Revoked { .. }))
        ));
        assert_eq!(store.not_modified_count(), nm_before + 1);
        assert_eq!(catalog.root_cache_len(), 0);
        assert_eq!(catalog.manifest_cache_len(), 0);

        assert!(matches!(
            catalog
                .plan_query(
                    &tenant1,
                    &ds1,
                    QueryPlanRequest {
                        table: TableKind::Events,
                        start_ts_ns: neg_ts,
                        end_ts_ns: neg_ts + 50_000,
                        service_name: None,
                        index_key: None,
                        trace_id: None,
                    },
                )
                .await,
            Err(CatalogError::Crypto(CryptoError::Revoked { .. }))
        ));
    }

    #[test]
    fn analytics_dataset_keys_validate_edge_cases() {
        let base = AnalyticsDatasetKeys {
            format_version: KEY_VERSION,
            tenant_id: "t1".into(),
            dataset_id: "eu_ds1".into(),
            home_region: "eu".into(),
            active_version: 1,
            versions: vec![AnalyticsKeyVersion {
                key_version: 1,
                wrapped_dek: vec![1u8; 8],
                kek_ref: "sim://eu/transit/kek".into(),
                created_at_ms: 1,
            }],
            updated_at_ms: 1,
        };
        base.validate().unwrap();

        let mut wrong_fmt = base.clone();
        wrong_fmt.format_version = 99;
        assert!(wrong_fmt.validate().is_err());

        let mut missing_active = base.clone();
        missing_active.active_version = 2;
        assert!(missing_active.validate().is_err());

        let mut dup_versions = base.clone();
        dup_versions.versions.push(base.versions[0].clone());
        assert!(dup_versions.validate().is_err());

        let mut non_inc = base.clone();
        non_inc.versions.insert(
            0,
            AnalyticsKeyVersion {
                key_version: 2,
                wrapped_dek: vec![2u8; 8],
                kek_ref: "sim://eu/transit/kek".into(),
                created_at_ms: 2,
            },
        );
        assert!(non_inc.validate().is_err());

        let mut bad_kek = base;
        bad_kek.versions[0].kek_ref = String::new();
        assert!(bad_kek.validate().is_err());
    }

    #[tokio::test]
    async fn lost_response_conflict_preserves_committed_child_manifest() {
        use axum::body::Bytes;
        use bedrock_lib::analytics::catalog::{CatalogGet, CatalogPutMode};

        struct LostResponseStore {
            inner: Arc<MemoryCatalogStore>,
            root_path: String,
            lost_once: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl CatalogObjectStore for LostResponseStore {
            async fn put_if(
                &self,
                path: &str,
                body: Bytes,
                mode: CatalogPutMode,
            ) -> Result<String, CatalogError> {
                let etag = self.inner.put_if(path, body, mode).await?;
                // Simulate a lost response after the server actually committed `current.bin`.
                if path == self.root_path
                    && self
                        .lost_once
                        .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    return Err(CatalogError::Conflict("simulated lost response".into()));
                }
                Ok(etag)
            }

            async fn get_if_none_match(
                &self,
                path: &str,
                if_none_match: Option<&str>,
            ) -> Result<CatalogGet, CatalogError> {
                self.inner.get_if_none_match(path, if_none_match).await
            }

            async fn delete(&self, path: &str) -> Result<(), CatalogError> {
                self.inner.delete(path).await
            }

            async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, CatalogError> {
                self.inner.list_prefix(prefix).await
            }
        }

        let (tenant, ds_id, mem, _, datasets, _, _, _dek) =
            setup_catalog(S3CatalogConfig::default()).await;
        let root_path = catalog_root_path(&tenant, &ds_id).unwrap();
        let store = Arc::new(LostResponseStore {
            inner: mem.clone(),
            root_path: root_path.clone(),
            lost_once: std::sync::atomic::AtomicBool::new(true),
        });
        let regions = test_regions();
        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let eu_kek = KekRef::new("sim://eu/transit/kek").unwrap();
        let dek = Dek::generate();
        let wrapped = eu_provider.wrap(&eu_kek, &dek).await.unwrap();
        datasets.lock().unwrap().insert(
            ds_id.clone(),
            AnalyticsDatasetKeys {
                format_version: KEY_VERSION,
                tenant_id: tenant.clone(),
                dataset_id: ds_id.clone(),
                home_region: "eu".into(),
                active_version: 1,
                versions: vec![AnalyticsKeyVersion {
                    key_version: 1,
                    wrapped_dek: wrapped.into_bytes(),
                    kek_ref: eu_kek.as_str().into(),
                    created_at_ms: 1,
                }],
                updated_at_ms: 1,
            },
        );
        let _ = regions;
        let providers = Arc::new(RegionKeyProviders::new().with_region("eu", eu_provider));
        let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
        let resolver = Arc::new(AnalyticsKeyResolver::in_memory(
            cache,
            providers,
            "eu",
            datasets,
            Arc::new(Mutex::new(BTreeMap::new())),
        ));
        let catalog = S3Catalog::new(store.clone(), resolver, S3CatalogConfig::default());

        let t0 = 1_767_000_000_000_000_000i64;
        let dc1 = source_id("eu", "eu-dc1", 0);
        let f1 = make_file(
            &tenant,
            &ds_id,
            "file-lost-resp",
            TableKind::Events,
            t0,
            0,
            100,
            None,
            None,
            None,
        );
        let outcome = catalog
            .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![f1])
            .await
            .unwrap();
        assert_eq!(outcome, RegisterOutcome::AlreadyRegistered { watermark: 1 });

        // Child manifest referenced by committed root must remain readable in the store.
        let root_ct = mem.get_raw(&root_path).unwrap();
        let (_, root_pt) = decrypt_catalog_object(
            &dek,
            &tenant,
            &ds_id,
            CATALOG_ROOT_KIND,
            CATALOG_ROOT_OBJECT_ID,
            &root_ct,
        )
        .unwrap();
        let root = pb::CatalogRoot::decode(root_pt.as_slice()).unwrap();
        assert_eq!(root.manifests.len(), 1);
        let m_path =
            catalog_manifest_path(&tenant, &ds_id, &root.manifests[0].manifest_id).unwrap();
        assert!(
            mem.contains(&m_path),
            "committed child manifest must not be deleted"
        );
        let files = catalog
            .plan_query(
                &tenant,
                &ds_id,
                QueryPlanRequest {
                    table: TableKind::Events,
                    start_ts_ns: t0 - 1,
                    end_ts_ns: t0 + 10_000,
                    service_name: None,
                    index_key: None,
                    trace_id: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file_id, "file-lost-resp");
    }

    #[tokio::test]
    async fn register_rejects_paths_that_are_not_the_files_own() {
        let (tenant, ds_id, store, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let t0 = 1_767_000_000_000_000_000i64;
        let dc1 = source_id("eu", "eu-dc1", 0);
        let dc2 = source_id("eu", "eu-dc2", 0);

        let f1 = make_file(
            &tenant,
            &ds_id,
            "file-dup-1",
            TableKind::Events,
            t0,
            0,
            100,
            None,
            None,
            None,
        );
        let mut f2_same_path = make_file(
            &tenant,
            &ds_id,
            "file-dup-2",
            TableKind::Events,
            t0 + 1000,
            0,
            100,
            None,
            None,
            None,
        );
        f2_same_path.s3_path = f1.s3_path.clone();

        // Duplicate s3_path within a single batch rejected before creating any object.
        assert!(matches!(
            catalog
                .register_file(
                    &tenant,
                    &ds_id,
                    &dc1,
                    0,
                    1,
                    vec![f1.clone(), f2_same_path.clone()]
                )
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
        assert!(
            store
                .list_prefix(&format!("{tenant}/{ds_id}/"))
                .await
                .unwrap()
                .is_empty()
        );

        // Register f1, then attempt to register a different source/file_id with the same s3_path.
        assert!(matches!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![f1.clone()])
                .await
                .unwrap(),
            RegisterOutcome::Registered { watermark: 1, .. }
        ));
        assert!(matches!(
            catalog
                .register_file(&tenant, &ds_id, &dc2, 0, 1, vec![f2_same_path.clone()])
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
        let mut same_id_diff_path = make_file(
            &tenant,
            &ds_id,
            "file-dup-1",
            TableKind::Events,
            t0 + 2000,
            0,
            100,
            None,
            None,
            None,
        );
        same_id_diff_path.s3_path = object_path(&tenant, &ds_id, t0 + 2000, "other-path").unwrap();
        assert!(matches!(
            catalog
                .register_file(&tenant, &ds_id, &dc2, 0, 1, vec![same_id_diff_path])
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
    }

    #[tokio::test]
    async fn mark_purging_fences_all_mutations_and_purge_leaves_empty_prefix() {
        let (tenant, ds_id, store, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let t0 = 1_767_000_000_000_000_000i64;
        let dc1 = source_id("eu", "eu-dc1", 0);

        let f1 = make_file(
            &tenant,
            &ds_id,
            "f1",
            TableKind::Events,
            t0,
            0,
            100,
            None,
            None,
            None,
        );
        let f2 = make_file(
            &tenant,
            &ds_id,
            "f2",
            TableKind::Events,
            t0 + 1000,
            0,
            100,
            None,
            None,
            None,
        );
        store.put_raw(&f1.s3_path, vec![1u8; 4]);
        store.put_raw(&f2.s3_path, vec![2u8; 4]);
        let RegisterOutcome::Registered {
            manifest_ids: m1_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![f1.clone()])
            .await
            .unwrap()
        else {
            panic!();
        };
        let RegisterOutcome::Registered {
            manifest_ids: m2_ids,
            ..
        } = catalog
            .register_file(&tenant, &ds_id, &dc1, 1, 2, vec![f2.clone()])
            .await
            .unwrap()
        else {
            panic!();
        };

        // mark_purging writes the tombstone and is idempotent.
        catalog.mark_purging(&tenant, &ds_id).await.unwrap();
        catalog.mark_purging(&tenant, &ds_id).await.unwrap();
        assert!(matches!(
            catalog.read_root(&tenant, &ds_id).await,
            Err(CatalogError::Purging(_))
        ));

        let f3 = make_file(
            &tenant,
            &ds_id,
            "f3",
            TableKind::Events,
            t0 + 2000,
            0,
            100,
            None,
            None,
            None,
        );
        assert!(matches!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 2, 3, vec![f3.clone()])
                .await,
            Err(CatalogError::Purging(_))
        ));
        assert!(matches!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 2, 3, Vec::new())
                .await,
            Err(CatalogError::Purging(_))
        ));
        assert!(matches!(
            catalog
                .commit_compaction(
                    &tenant,
                    &ds_id,
                    CommitCompactionRequest {
                        input_manifest_ids: vec![m1_ids[0].clone()],
                        replaced_file_ids: vec!["f1".into()],
                        output_files: vec![f3],
                        now_ms: 1_000,
                        grace_ms: 60_000,
                    },
                )
                .await,
            Err(CatalogError::Purging(_))
        ));
        assert!(matches!(
            catalog
                .compact_manifests(
                    &tenant,
                    &ds_id,
                    vec![m1_ids[0].clone(), m2_ids[0].clone()],
                    1_000,
                    60_000,
                )
                .await,
            Err(CatalogError::Purging(_))
        ));
        assert!(matches!(
            catalog
                .expire_retention(&tenant, &ds_id, t0 + 10_000, 1_000, 60_000)
                .await,
            Err(CatalogError::Purging(_))
        ));
        assert!(matches!(
            catalog.run_gc(&tenant, &ds_id, i64::MAX).await,
            Err(CatalogError::Purging(_))
        ));

        let root_path = catalog_root_path(&tenant, &ds_id).unwrap();
        let deleted = catalog.purge_dataset(&tenant, &ds_id).await.unwrap();
        assert!(deleted >= 4); // f1, f2, m1, m2
        assert_eq!(
            store
                .list_prefix(&format!("{tenant}/{ds_id}/"))
                .await
                .unwrap(),
            vec![root_path]
        );
        assert_eq!(catalog.purge_dataset(&tenant, &ds_id).await.unwrap(), 0);

        // Purging an absent dataset leaves only the tombstone.
        let empty_ds = ActorId::unique(&test_regions(), "eu").unwrap().to_string();
        assert_eq!(catalog.purge_dataset(&tenant, &empty_ds).await.unwrap(), 0);
        assert!(store.contains(&catalog_root_path(&tenant, &empty_ds).unwrap()));
    }

    #[tokio::test]
    async fn register_empty_files_advances_noop_watermark() {
        let (tenant, ds_id, store, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let dc1 = source_id("eu", "eu-dc1", 0);
        let dc2 = source_id("eu", "eu-dc2", 0);

        // Empty files advances watermark without writing any child manifest.
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 0, 3, Vec::new())
                .await
                .unwrap(),
            RegisterOutcome::Registered {
                watermark: 3,
                manifest_ids: Vec::new(),
            }
        );
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            3
        );
        assert!(
            store
                .list_prefix(&format!("{tenant}/{ds_id}/_catalog/manifests/"))
                .await
                .unwrap()
                .is_empty()
        );

        // Rules 7, 8, 9 enforced for NOOP-only flushes.
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 0, 3, Vec::new())
                .await
                .unwrap(),
            RegisterOutcome::AlreadyRegistered { watermark: 3 }
        );
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 4, 5, Vec::new())
                .await
                .unwrap(),
            RegisterOutcome::Gap { watermark: 3 }
        );
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 2, 4, Vec::new())
                .await
                .unwrap(),
            RegisterOutcome::Overlap { watermark: 3 }
        );
        assert!(matches!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 3, 3, Vec::new())
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
        assert_eq!(
            catalog
                .register_file(&tenant, &ds_id, &dc2, 0, 1, Vec::new())
                .await
                .unwrap(),
            RegisterOutcome::Registered {
                watermark: 1,
                manifest_ids: Vec::new(),
            }
        );
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc1).await.unwrap(),
            3
        );
        assert_eq!(
            catalog.get_watermark(&tenant, &ds_id, &dc2).await.unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn percent_rejected_in_path_segments() {
        let (tenant, ds_id, _store, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let t0 = 1_767_000_000_000_000_000i64;
        let dc1 = source_id("eu", "eu-dc1", 0);

        assert!(object_path("t%201", &ds_id, t0, "f1").is_err());
        assert!(catalog_root_path("t%201", &ds_id).is_err());

        let mut bad_path = make_file(
            &tenant,
            &ds_id,
            "f1",
            TableKind::Events,
            t0,
            0,
            10,
            None,
            None,
            None,
        );
        bad_path.s3_path = format!("{tenant}/{ds_id}/dt=2025-12-29/hr=09/a%20b.parquet");
        assert!(matches!(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![bad_path])
                .await,
            Err(CatalogError::InvalidInput(_))
        ));
    }

    #[tokio::test]
    async fn compaction_batching_soft_target_and_skips_oversized() {
        const MIB: u64 = 1024 * 1024;
        let cfg = S3CatalogConfig {
            compaction_target_bytes: 64 * MIB,
            compaction_min_files: 2,
            ..S3CatalogConfig::default()
        };
        let t0 = 1_767_000_000_000_000_000i64;
        let now_ms = (t0 / 1_000_000) + 10_000_000;
        let dc1 = source_id("eu", "eu-dc1", 0);

        // Case 1: [40 MiB, 40 MiB] with 64 MiB target still compacts to satisfy min_files = 2.
        let (tenant, ds_id, _, catalog, _, _, _, _) = setup_catalog(cfg.clone()).await;
        let f_a = make_file(
            &tenant,
            &ds_id,
            "f-a",
            TableKind::Events,
            t0,
            0,
            40 * MIB,
            None,
            None,
            None,
        );
        let f_b = make_file(
            &tenant,
            &ds_id,
            "f-b",
            TableKind::Events,
            t0 + 1000,
            0,
            40 * MIB,
            None,
            None,
            None,
        );
        catalog
            .register_file(&tenant, &ds_id, &dc1, 0, 1, vec![f_a, f_b])
            .await
            .unwrap();
        let plans = catalog
            .plan_compactions(&tenant, &ds_id, now_ms, 60_000)
            .await
            .unwrap();
        assert_eq!(plans.len(), 1);
        let ids: Vec<&str> = plans[0]
            .input_files
            .iter()
            .map(|f| f.file_id.as_str())
            .collect();
        assert_eq!(ids, vec!["f-a", "f-b"]);

        // Case 2: [80 MiB, 10 MiB, 10 MiB] skips the oversized 80 MiB file and compacts the two 10 MiB files.
        let (tenant2, ds_id2, _, catalog2, _, _, _, _) = setup_catalog(cfg).await;
        let f_big = make_file(
            &tenant2,
            &ds_id2,
            "f-0-big",
            TableKind::Events,
            t0,
            0,
            80 * MIB,
            None,
            None,
            None,
        );
        let f_s1 = make_file(
            &tenant2,
            &ds_id2,
            "f-1-small",
            TableKind::Events,
            t0 + 1000,
            0,
            10 * MIB,
            None,
            None,
            None,
        );
        let f_s2 = make_file(
            &tenant2,
            &ds_id2,
            "f-2-small",
            TableKind::Events,
            t0 + 2000,
            0,
            10 * MIB,
            None,
            None,
            None,
        );
        catalog2
            .register_file(&tenant2, &ds_id2, &dc1, 0, 1, vec![f_big, f_s1, f_s2])
            .await
            .unwrap();
        let plans2 = catalog2
            .plan_compactions(&tenant2, &ds_id2, now_ms, 60_000)
            .await
            .unwrap();
        assert_eq!(plans2.len(), 1);
        let ids2: Vec<&str> = plans2[0]
            .input_files
            .iter()
            .map(|f| f.file_id.as_str())
            .collect();
        assert_eq!(ids2, vec!["f-1-small", "f-2-small"]);
    }

    #[tokio::test]
    async fn purge_dataset_keeps_tombstone_when_prefix_stays_nonempty() {
        use axum::body::Bytes;
        use bedrock_lib::analytics::catalog::{CatalogGet, CatalogPutMode};

        struct PersistentObjectStore {
            inner: Arc<MemoryCatalogStore>,
            lingering_key: String,
        }

        #[async_trait::async_trait]
        impl CatalogObjectStore for PersistentObjectStore {
            async fn put_if(
                &self,
                path: &str,
                body: Bytes,
                mode: CatalogPutMode,
            ) -> Result<String, CatalogError> {
                self.inner.put_if(path, body, mode).await
            }

            async fn get_if_none_match(
                &self,
                path: &str,
                if_none_match: Option<&str>,
            ) -> Result<CatalogGet, CatalogError> {
                self.inner.get_if_none_match(path, if_none_match).await
            }

            async fn delete(&self, path: &str) -> Result<(), CatalogError> {
                self.inner.delete(path).await
            }

            async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, CatalogError> {
                let mut keys = self.inner.list_prefix(prefix).await?;
                if !keys.contains(&self.lingering_key) {
                    keys.push(self.lingering_key.clone());
                    keys.sort();
                }
                Ok(keys)
            }
        }

        let (tenant, ds_id, mem, _, datasets, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let lingering_key = format!("{tenant}/{ds_id}/dt=2025-12-29/hr=09/inflight.parquet");
        let store = Arc::new(PersistentObjectStore {
            inner: mem.clone(),
            lingering_key,
        });
        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let eu_kek = KekRef::new("sim://eu/transit/kek").unwrap();
        let w = eu_provider.wrap(&eu_kek, &Dek::generate()).await.unwrap();
        datasets.lock().unwrap().insert(
            ds_id.clone(),
            AnalyticsDatasetKeys {
                format_version: KEY_VERSION,
                tenant_id: tenant.clone(),
                dataset_id: ds_id.clone(),
                home_region: "eu".into(),
                active_version: 1,
                versions: vec![AnalyticsKeyVersion {
                    key_version: 1,
                    wrapped_dek: w.into_bytes(),
                    kek_ref: eu_kek.as_str().into(),
                    created_at_ms: 1,
                }],
                updated_at_ms: 1,
            },
        );
        let resolver = Arc::new(AnalyticsKeyResolver::in_memory(
            Arc::new(DekCache::new(DekCacheConfig::default())),
            Arc::new(RegionKeyProviders::new().with_region("eu", eu_provider)),
            "eu",
            datasets,
            Arc::new(Mutex::new(BTreeMap::new())),
        ));
        let catalog = S3Catalog::new(store, resolver, S3CatalogConfig::default());

        let err = catalog.purge_dataset(&tenant, &ds_id).await.unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "got {err:?}");
        let root_path = catalog_root_path(&tenant, &ds_id).unwrap();
        assert!(
            mem.contains(&root_path),
            "current.bin tombstone must be preserved while prefix stays non-empty"
        );
        assert!(matches!(
            catalog.read_root(&tenant, &ds_id).await,
            Err(CatalogError::Purging(_))
        ));
    }
    async fn register_one(
        catalog: &S3Catalog,
        tenant: &str,
        ds_id: &str,
        seq: u64,
        file: pb::ManifestFileInput,
    ) -> Result<RegisterOutcome, CatalogError> {
        let dc1 = source_id("eu", "eu-dc1", 0);
        catalog
            .register_file(tenant, ds_id, &dc1, seq, seq + 1, vec![file])
            .await
    }

    fn event_file(
        tenant: &str,
        ds_id: &str,
        id: &str,
        ts_ns: i64,
        tier: u32,
    ) -> pb::ManifestFileInput {
        make_file(
            tenant,
            ds_id,
            id,
            TableKind::Events,
            ts_ns,
            tier,
            100,
            None,
            None,
            None,
        )
    }

    fn manifest_ids(outcome: RegisterOutcome) -> Vec<String> {
        match outcome {
            RegisterOutcome::Registered { manifest_ids, .. } => manifest_ids,
            other => panic!("expected Registered, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn register_reads_no_live_manifest() {
        let (tenant, ds_id, store, catalog, _, _, _, _) = setup_catalog(S3CatalogConfig {
            manifest_cache_capacity: 1,
            ..S3CatalogConfig::default()
        })
        .await;
        let t0 = 1_767_000_000_000_000_000i64;
        let first = manifest_ids(
            register_one(
                &catalog,
                &tenant,
                &ds_id,
                0,
                event_file(&tenant, &ds_id, "f0", t0, 0),
            )
            .await
            .unwrap(),
        );
        // An unreadable live manifest does not stop later flushes, which read only the root.
        store.put_raw(
            catalog_manifest_path(&tenant, &ds_id, &first[0]).unwrap(),
            vec![9u8; 64],
        );
        let before = store.get_count();
        manifest_ids(
            register_one(
                &catalog,
                &tenant,
                &ds_id,
                1,
                event_file(&tenant, &ds_id, "f1", t0, 0),
            )
            .await
            .unwrap(),
        );
        assert_eq!(store.get_count() - before, 2);
    }

    #[tokio::test]
    async fn register_rejects_a_path_queued_for_deletion() {
        let (tenant, ds_id, _, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let t0 = 1_767_000_000_000_000_000i64;
        let old = event_file(&tenant, &ds_id, "f0", t0, 0);
        let input = manifest_ids(
            register_one(&catalog, &tenant, &ds_id, 0, old.clone())
                .await
                .unwrap(),
        );
        assert!(
            catalog
                .commit_compaction(
                    &tenant,
                    &ds_id,
                    CommitCompactionRequest {
                        input_manifest_ids: input,
                        replaced_file_ids: vec!["f0".into()],
                        output_files: vec![event_file(&tenant, &ds_id, "c", t0, 1)],
                        now_ms: 1,
                        grace_ms: 60_000,
                    },
                )
                .await
                .unwrap()
        );
        assert!(matches!(
            register_one(&catalog, &tenant, &ds_id, 1, old).await,
            Err(CatalogError::InvalidInput(_))
        ));
    }
    /// Holds the next child manifest PUT until released, or loses the next root reply.
    struct FaultStore {
        lose_root_reply: std::sync::atomic::AtomicBool,
        inner: Arc<MemoryCatalogStore>,
        hold: std::sync::atomic::AtomicBool,
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl CatalogObjectStore for FaultStore {
        async fn put_if(
            &self,
            path: &str,
            body: axum::body::Bytes,
            mode: bedrock_lib::analytics::CatalogPutMode,
        ) -> Result<String, CatalogError> {
            if path.contains("/manifests/")
                && self.hold.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.reached.notify_one();
                self.release.notified().await;
            }
            let etag = self.inner.put_if(path, body, mode).await?;
            if path.ends_with("current.bin")
                && self
                    .lose_root_reply
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                // object_store retries a 5xx, and its second PUT gets 412.
                return Err(CatalogError::Conflict("412 on retry".into()));
            }
            Ok(etag)
        }

        async fn get_if_none_match(
            &self,
            path: &str,
            if_none_match: Option<&str>,
        ) -> Result<bedrock_lib::analytics::CatalogGet, CatalogError> {
            self.inner.get_if_none_match(path, if_none_match).await
        }

        async fn delete(&self, path: &str) -> Result<(), CatalogError> {
            self.inner.delete(path).await
        }

        async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, CatalogError> {
            self.inner.list_prefix(prefix).await
        }
    }

    async fn setup_faulty() -> (
        String,
        String,
        Arc<MemoryCatalogStore>,
        Arc<FaultStore>,
        Arc<S3Catalog>,
    ) {
        let (tenant, ds_id, mem, _, datasets, eu_provider, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let store = Arc::new(FaultStore {
            inner: mem.clone(),
            lose_root_reply: false.into(),
            hold: false.into(),
            reached: Default::default(),
            release: Default::default(),
        });
        let resolver = Arc::new(AnalyticsKeyResolver::in_memory(
            Arc::new(DekCache::new(DekCacheConfig::default())),
            Arc::new(RegionKeyProviders::new().with_region("eu", eu_provider)),
            "eu",
            datasets,
            Arc::new(Mutex::new(BTreeMap::new())),
        ));
        let catalog = Arc::new(S3Catalog::new(
            store.clone(),
            resolver,
            S3CatalogConfig::default(),
        ));
        (tenant, ds_id, mem, store, catalog)
    }

    #[tokio::test]
    async fn committed_compaction_with_a_lost_reply_reports_true() {
        let (tenant, ds_id, _, store, catalog) = setup_faulty().await;
        let t0 = 1_767_000_000_000_000_000i64;
        let input = manifest_ids(
            register_one(
                &catalog,
                &tenant,
                &ds_id,
                0,
                event_file(&tenant, &ds_id, "f0", t0, 0),
            )
            .await
            .unwrap(),
        );
        store
            .lose_root_reply
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let committed = catalog
            .commit_compaction(
                &tenant,
                &ds_id,
                CommitCompactionRequest {
                    input_manifest_ids: input,
                    replaced_file_ids: vec!["f0".into()],
                    output_files: vec![event_file(&tenant, &ds_id, "c", t0, 1)],
                    now_ms: 1,
                    grace_ms: 0,
                },
            )
            .await
            .unwrap();
        assert!(committed);
    }

    #[tokio::test]
    async fn a_future_row_does_not_keep_its_flush_past_retention() {
        let (tenant, ds_id, _, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let day = 86_400_000_000_000i64;
        let t0 = 1_767_000_000_000_000_000i64;
        let dc1 = source_id("eu", "eu-dc1", 0);
        let flush = vec![
            event_file(&tenant, &ds_id, "normal", t0, 0),
            event_file(&tenant, &ds_id, "future", t0 + 18_000 * day, 0),
        ];
        let registered = manifest_ids(
            catalog
                .register_file(&tenant, &ds_id, &dc1, 0, 1, flush)
                .await
                .unwrap(),
        );
        assert_eq!(registered.len(), 2);
        let expired = catalog
            .expire_retention(&tenant, &ds_id, t0 + day, 1, 0)
            .await
            .unwrap();
        assert_eq!(expired.len(), 1);
        let root = catalog.read_root(&tenant, &ds_id).await.unwrap().unwrap();
        assert_eq!(root.manifests.len(), 1);
        assert!(root.manifests[0].min_ts_ns > t0 + day);
    }

    #[tokio::test]
    async fn first_flush_in_flight_cannot_recreate_a_purged_dataset() {
        let (tenant, ds_id, mem, store, catalog) = setup_faulty().await;
        store.hold.store(true, std::sync::atomic::Ordering::SeqCst);
        let file = event_file(&tenant, &ds_id, "f1", 1_767_000_000_000_000_000, 0);
        let flush = tokio::spawn({
            let (catalog, tenant, ds_id) = (catalog.clone(), tenant.clone(), ds_id.clone());
            async move { register_one(&catalog, &tenant, &ds_id, 0, file).await }
        });
        store.reached.notified().await;
        catalog.purge_dataset(&tenant, &ds_id).await.unwrap();
        store.release.notify_one();

        assert!(matches!(
            flush.await.unwrap(),
            Err(CatalogError::Purging(_))
        ));
        assert_eq!(
            mem.list_prefix(&format!("{tenant}/{ds_id}/"))
                .await
                .unwrap(),
            vec![catalog_root_path(&tenant, &ds_id).unwrap()]
        );
    }

    #[tokio::test]
    async fn purge_needs_no_dataset_key() {
        for damage in ["key removed", "corrupt root"] {
            let (tenant, ds_id, store, catalog, datasets, _, _, _) =
                setup_catalog(S3CatalogConfig::default()).await;
            let file = event_file(&tenant, &ds_id, "f1", 1_767_000_000_000_000_000, 0);
            store.put_raw(&file.s3_path, vec![1u8; 4]);
            register_one(&catalog, &tenant, &ds_id, 0, file)
                .await
                .unwrap();
            let root_path = catalog_root_path(&tenant, &ds_id).unwrap();
            match damage {
                "key removed" => datasets.lock().unwrap().clear(),
                _ => {
                    store.put_raw(&root_path, vec![9u8; 64]);
                }
            }
            assert_eq!(catalog.purge_dataset(&tenant, &ds_id).await.unwrap(), 2);
            assert_eq!(
                store
                    .list_prefix(&format!("{tenant}/{ds_id}/"))
                    .await
                    .unwrap(),
                vec![root_path],
                "{damage}"
            );
        }
    }
    const HOUR_NS: i64 = 3_600_000_000_000;
    /// 2025-12-30T00:00:00Z.
    const MIDNIGHT_NS: i64 = 1_767_052_800_000_000_000;

    #[tokio::test]
    async fn compaction_waits_for_the_partition_to_end() {
        let (tenant, ds_id, _, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        for (seq, tier) in [(0, 0), (1, 0), (2, 1), (3, 1)] {
            let file = event_file(&tenant, &ds_id, &format!("f{seq}"), MIDNIGHT_NS, tier);
            register_one(&catalog, &tenant, &ds_id, seq, file)
                .await
                .unwrap();
        }
        for (now_ns, tiers) in [
            (MIDNIGHT_NS + HOUR_NS / 2, vec![]),
            (MIDNIGHT_NS + HOUR_NS, vec![1]),
            (MIDNIGHT_NS + 23 * HOUR_NS, vec![1]),
            (MIDNIGHT_NS + 24 * HOUR_NS, vec![1, 2]),
        ] {
            let plans = catalog
                .plan_compactions(&tenant, &ds_id, now_ns / 1_000_000, 0)
                .await
                .unwrap();
            let got: Vec<u32> = plans.iter().map(|p| p.target_tier).collect();
            assert_eq!(got, tiers, "at {now_ns}");
        }
    }

    #[tokio::test]
    async fn plans_of_one_call_share_no_manifest() {
        let (tenant, ds_id, _, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let dc1 = source_id("eu", "eu-dc1", 0);
        // One flush crosses 01:00, so its manifest holds both hours; each other one adds to one hour.
        for (seq, hours) in [(0, vec![0, 1]), (1, vec![0]), (2, vec![1]), (3, vec![1])] {
            let files = hours
                .into_iter()
                .map(|hour: i64| {
                    let id = format!("h{hour}-{seq}");
                    event_file(&tenant, &ds_id, &id, MIDNIGHT_NS + hour * HOUR_NS, 0)
                })
                .collect();
            catalog
                .register_file(&tenant, &ds_id, &dc1, seq, seq + 1, files)
                .await
                .unwrap();
        }
        let now_ms = (MIDNIGHT_NS + 10 * HOUR_NS) / 1_000_000;
        let plans = catalog
            .plan_compactions(&tenant, &ds_id, now_ms, 0)
            .await
            .unwrap();
        // Hour 1 waits whole, although two of its files are in manifests hour 0 does not use.
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].hr, 0);
    }

    #[tokio::test]
    async fn a_plan_names_at_most_the_input_file_limit() {
        let (tenant, ds_id, _, catalog, _, _, _, _) =
            setup_catalog(S3CatalogConfig::default()).await;
        let dc1 = source_id("eu", "eu-dc1", 0);
        let files = (0..=MAX_COMPACTION_INPUT_FILES)
            .map(|i| event_file(&tenant, &ds_id, &format!("f{i:04}"), MIDNIGHT_NS, 0))
            .collect();
        catalog
            .register_file(&tenant, &ds_id, &dc1, 0, 1, files)
            .await
            .unwrap();
        let now_ms = (MIDNIGHT_NS + 10 * HOUR_NS) / 1_000_000;
        let plans = catalog
            .plan_compactions(&tenant, &ds_id, now_ms, 0)
            .await
            .unwrap();
        assert_eq!(plans[0].input_files.len(), MAX_COMPACTION_INPUT_FILES);
    }
}

#[cfg(not(madsim))]
mod analytics_key_revision_tests {
    use bedrock_lib::crypto::cache::DekScope;
    use std::collections::BTreeMap;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bedrock_lib::actors::ActorId;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::cdn::{self, Bulks, Changes};
    use bedrock_lib::client::Client;
    use bedrock_lib::crypto::analytics::{
        AnalyticsDatasetKeys, AnalyticsKeyManager, AnalyticsKeyResolver, AnalyticsKeyVersion,
        DatasetKeyProvisionRequest, FORMAT_VERSION as KEY_VERSION, dataset_key_path,
    };
    use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
    use bedrock_lib::crypto::records::{
        INFRASTRUCTURE_NAMESPACE, KeyVersionEntry, RecordState, TenantKeyRecord, tenant_key_path,
    };
    use bedrock_lib::crypto::sim::SimKeyProvider;
    use bedrock_lib::crypto::{
        CryptoError, Dek, KekRef, KeyProvider, KeyVersion, RegionKeyProviders,
    };
    use bedrock_lib::datasets::capabilities::QUICKSILVER;
    use bedrock_lib::replication::pb;
    use bedrock_lib::replication::writer::{Persistence, Writer};
    use bedrock_lib::storage::sim::MemoryFactory;
    use bedrock_lib::transport::Peers;
    use prost::Message;
    use tokio_stream::Stream;
    use tonic::{Request, Response, Status, Streaming};

    use super::test_regions;

    #[derive(Default)]
    struct HolderState {
        revision: u64,
        entries: BTreeMap<Vec<u8>, Vec<u8>>,
        last_tenant_min_rev: u64,
        last_dataset_min_rev: u64,
        force_tenant_reply_rev: Option<u64>,
    }

    struct TestHolder {
        state: Arc<Mutex<HolderState>>,
    }

    #[tonic::async_trait]
    impl pb::reads_server::Reads for TestHolder {
        async fn get(
            &self,
            request: Request<pb::GetRequest>,
        ) -> Result<Response<pb::GetReply>, Status> {
            let req = request.into_inner();
            let mut state = self.state.lock().unwrap();
            let key_str = String::from_utf8_lossy(&req.key);
            let is_tenant = key_str.starts_with("tenants/");
            if is_tenant {
                state.last_tenant_min_rev = req.min_revision;
            } else {
                state.last_dataset_min_rev = req.min_revision;
            }
            let reply_rev = if is_tenant {
                state.force_tenant_reply_rev.unwrap_or(state.revision)
            } else {
                state.revision
            };
            Ok(Response::new(pb::GetReply {
                revision: reply_rev,
                value: state.entries.get(&req.key).cloned(),
            }))
        }

        async fn list(
            &self,
            _request: Request<pb::ListRequest>,
        ) -> Result<Response<pb::ListReply>, Status> {
            Err(Status::unimplemented("get only"))
        }
    }

    type Frames = Pin<Box<dyn Stream<Item = Result<pb::RelayFrame, Status>> + Send>>;

    #[derive(Clone)]
    struct TestRelay {
        table: pb::RoutesReply,
    }

    #[tonic::async_trait]
    impl pb::relay_server::Relay for TestRelay {
        type SessionStream = Frames;

        async fn session(
            &self,
            _: Request<Streaming<pb::RelayRequest>>,
        ) -> Result<Response<Frames>, Status> {
            Err(Status::unimplemented("routes only"))
        }

        async fn routes(
            &self,
            _: Request<pb::RoutesRequest>,
        ) -> Result<Response<pb::RoutesReply>, Status> {
            Ok(Response::new(self.table.clone()))
        }

        async fn cells(
            &self,
            _: Request<pb::CellsRequest>,
        ) -> Result<Response<pb::CellsReply>, Status> {
            Err(Status::unimplemented("routes only"))
        }
    }

    #[derive(Clone)]
    struct TestBulks {
        writer: Arc<Writer>,
        state: Arc<Mutex<HolderState>>,
        report_head: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Bulks for TestBulks {
        async fn commit(
            &self,
            dataset: &str,
            namespace: &str,
            changes: Changes,
            expected: Option<u64>,
        ) -> Result<u64, cdn::Error> {
            let rev =
                Bulks::commit(&self.writer, dataset, namespace, changes.clone(), expected).await?;
            let mut state = self.state.lock().unwrap();
            state.revision = rev;
            for (k, v) in changes {
                match v {
                    Some(val) => {
                        state.entries.insert(k, val);
                    }
                    None => {
                        state.entries.remove(&k);
                    }
                }
            }
            Ok(rev)
        }

        async fn head(&self, dataset: &str, namespace: &str) -> Result<Option<u64>, cdn::Error> {
            if !self.report_head.load(Ordering::SeqCst) {
                return Ok(None);
            }
            Bulks::head(&self.writer, dataset, namespace).await
        }
    }

    async fn serve(router: tonic::transport::server::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(
            router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        address
    }

    async fn make_harness() -> (Arc<Client>, TestBulks, Arc<Mutex<HolderState>>) {
        let state = Arc::new(Mutex::new(HolderState::default()));
        let holder_addr = serve(tonic::transport::Server::builder().add_service(
            pb::reads_server::ReadsServer::new(TestHolder {
                state: state.clone(),
            }),
        ))
        .await;
        let range = pb::Range {
            owners: vec![pb::range::Owner {
                generation: 0,
                node_id: "qs-1".into(),
                state: pb::range::owner::State::Ready as i32,
            }],
        };
        let member = pb::Member {
            node_id: "qs-1".into(),
            service: QUICKSILVER.into(),
            cell: "c1".into(),
            address: holder_addr,
            datasets: vec![QUICKSILVER.into()],
            ..Default::default()
        };
        let relay = TestRelay {
            table: pb::RoutesReply {
                current: true,
                revision: 1,
                entries: vec![
                    pb::StateEntry {
                        key: format!("range/{QUICKSILVER}/{:016x}", 0u64).into_bytes(),
                        value: range.encode_to_vec(),
                    },
                    pb::StateEntry {
                        key: b"qs-1".to_vec(),
                        value: member.encode_to_vec(),
                    },
                ],
                cell: "c1".into(),
            },
        };
        let relay_addr = serve(
            tonic::transport::Server::builder()
                .add_service(pb::relay_server::RelayServer::new(relay)),
        )
        .await;
        let admin = Admin::new();
        let client = Arc::new(Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![relay_addr],
            String::new(),
        ));
        let writer = Writer::open(
            || 0,
            Persistence {
                factory: Arc::new(MemoryFactory::default()),
                retention: Default::default(),
                metrics: Default::default(),
            },
        )
        .await
        .unwrap();
        let bulks = TestBulks {
            writer,
            state: state.clone(),
            report_head: Arc::new(AtomicBool::new(true)),
        };
        (client, bulks, state)
    }

    #[tokio::test]
    async fn resolver_min_revision_floor_and_stale_tenant_reply_rejected() {
        let (client, _bulks, state) = make_harness().await;
        let regions = test_regions();
        let ds_id = ActorId::unique(&regions, "eu").unwrap().to_string();
        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let eu_kek = KekRef::new("sim://eu/transit/kek").unwrap();
        let dek = Dek::generate();
        let wrapped = eu_provider.wrap(&eu_kek, &dek).await.unwrap();
        let ds_rec = AnalyticsDatasetKeys {
            format_version: KEY_VERSION,
            tenant_id: "t1".into(),
            dataset_id: ds_id.clone(),
            home_region: "eu".into(),
            active_version: 1,
            versions: vec![AnalyticsKeyVersion {
                key_version: 1,
                wrapped_dek: wrapped.into_bytes(),
                kek_ref: eu_kek.as_str().into(),
                created_at_ms: 1,
            }],
            updated_at_ms: 1,
        };
        let tenant_rec = TenantKeyRecord {
            tenant_id: "t1".into(),
            region: "eu".into(),
            active_version: 1,
            state: RecordState::Active as i32,
            versions: vec![KeyVersionEntry {
                key_version: 1,
                kek_ref: eu_kek.as_str().into(),
                wrapped_dek: vec![1u8; 8],
                created_at_ms: 1,
            }],
            updated_at_ms: 1,
        };
        {
            let mut s = state.lock().unwrap();
            s.revision = 7;
            s.entries.insert(
                dataset_key_path(&ds_id).unwrap().into_bytes(),
                ds_rec.encode_record(),
            );
            s.entries.insert(
                tenant_key_path("t1", "eu").unwrap().into_bytes(),
                tenant_rec.encode_record(),
            );
        }

        let providers = Arc::new(RegionKeyProviders::new().with_region("eu", eu_provider));
        let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
        let resolver = AnalyticsKeyResolver::new(client, cache, providers, "eu");

        // Reject too-old tenant reply (< dataset revision 7).
        state.lock().unwrap().force_tenant_reply_rev = Some(6);
        let err = resolver.resolve(&ds_id, None, 0).await.unwrap_err();
        assert!(matches!(err, CryptoError::Unavailable(_)), "got {err:?}");
        assert!(state.lock().unwrap().last_tenant_min_rev >= 7);

        // Keep state.revision = 7 while tenant replies at 8 to prove check_tenant_active itself
        // advances min_revision to 8.
        state.lock().unwrap().force_tenant_reply_rev = Some(8);
        resolver.resolve(&ds_id, None, 0).await.unwrap();
        assert_eq!(state.lock().unwrap().last_tenant_min_rev, 7);

        // Next resolve(.., 0) must request >= 8 and fail closed against stale dataset revision 7.
        let err = resolver.resolve(&ds_id, None, 0).await.unwrap_err();
        assert!(matches!(err, CryptoError::Unavailable(_)), "got {err:?}");
        assert_eq!(state.lock().unwrap().last_dataset_min_rev, 8);

        // Explicit advance_min_revision(10) forces subsequent resolve(.., 0) to request >= 10.
        resolver.advance_min_revision(10);
        let err = resolver.resolve(&ds_id, None, 0).await.unwrap_err();
        assert!(matches!(err, CryptoError::Unavailable(_)), "got {err:?}");
        assert!(state.lock().unwrap().last_dataset_min_rev >= 10);
    }

    #[tokio::test]
    async fn manager_provision_verifies_head_and_rejects_stale_tenant_before_kms() {
        let (client, bulks, state) = make_harness().await;
        let regions = test_regions();
        let ds_id = ActorId::unique(&regions, "eu").unwrap().to_string();
        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let eu_kek = KekRef::new("sim://eu/transit/kek").unwrap();
        let tenant_rec = TenantKeyRecord {
            tenant_id: "t1".into(),
            region: "eu".into(),
            active_version: 1,
            state: RecordState::Active as i32,
            versions: vec![KeyVersionEntry {
                key_version: 1,
                kek_ref: eu_kek.as_str().into(),
                wrapped_dek: vec![1u8; 8],
                created_at_ms: 1,
            }],
            updated_at_ms: 1,
        };
        let rev = Bulks::commit(
            &bulks,
            QUICKSILVER,
            INFRASTRUCTURE_NAMESPACE,
            vec![(
                tenant_key_path("t1", "eu").unwrap().into_bytes(),
                Some(tenant_rec.encode_record()),
            )],
            None,
        )
        .await
        .unwrap();
        assert!(rev >= 1);
        // Simulate a backend that omits Bulks::head and a stale holder returning rev - 1 for tenant active check.
        bulks.report_head.store(false, Ordering::SeqCst);
        state.lock().unwrap().force_tenant_reply_rev = Some(rev - 1);

        let providers = RegionKeyProviders::new().with_region("eu", eu_provider.clone());
        let mgr = AnalyticsKeyManager::new(client, bulks);
        let wraps_before = eu_provider.wrap_count();
        let err = mgr
            .provision(
                &providers,
                DatasetKeyProvisionRequest {
                    tenant_id: "t1",
                    dataset_id: &ds_id,
                    home_region: "eu",
                    kek_ref: &eu_kek,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CryptoError::Unavailable(_)), "got {err:?}");
        // The authoritative head probe advances the namespace past `rev`.
        assert!(state.lock().unwrap().last_tenant_min_rev > rev);
        assert_eq!(eu_provider.wrap_count(), wraps_before);
    }

    #[tokio::test]
    async fn a_stale_tenant_read_evicts_no_tenant_key() {
        let (client, _bulks, state) = make_harness().await;
        let ds_id = ActorId::unique(&test_regions(), "eu").unwrap().to_string();
        let provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let kek = KekRef::new("sim://eu/transit/kek").unwrap();
        let wrapped = provider.wrap(&kek, &Dek::generate()).await.unwrap();
        let dataset = AnalyticsDatasetKeys {
            format_version: KEY_VERSION,
            tenant_id: "t1".into(),
            dataset_id: ds_id.clone(),
            home_region: "eu".into(),
            active_version: 1,
            versions: vec![AnalyticsKeyVersion {
                key_version: 1,
                wrapped_dek: wrapped.into_bytes(),
                kek_ref: kek.as_str().into(),
                created_at_ms: 1,
            }],
            updated_at_ms: 1,
        };
        {
            let mut state = state.lock().unwrap();
            state.revision = 7;
            state.entries.insert(
                dataset_key_path(&ds_id).unwrap().into_bytes(),
                dataset.encode_record(),
            );
            state.force_tenant_reply_rev = Some(6);
        }
        // Compute shares one cache between actor keys and analytics keys.
        let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
        cache.insert_scoped(
            DekScope::Tenant,
            "t1",
            "eu",
            KeyVersion::first(),
            Dek::generate(),
        );
        let resolver = AnalyticsKeyResolver::new(
            client,
            cache.clone(),
            Arc::new(RegionKeyProviders::new().with_region("eu", provider)),
            "eu",
        );
        let err = resolver.resolve(&ds_id, None, 0).await.unwrap_err();
        assert!(matches!(err, CryptoError::Unavailable(_)), "got {err:?}");
        assert!(cache.get("t1", "eu", KeyVersion::first()).is_some());
    }
}
