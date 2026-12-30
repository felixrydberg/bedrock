//! Contract tests for Bedrock Analytics directory, schemas, E-05 encryption, and Parquet codec (#232 / A-01).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use bedrock_lib::actors::{ActorId, Dc, Kind, Regions, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::analytics::dataset::{
    AnalyticsDataset, CatalogSharding, DatasetState, FORMAT_VERSION, SYSTEM_TENANT,
    check_ingest_region, system_dataset_id,
};
use bedrock_lib::analytics::{
    AnalyticsMetrics, EventRow, FileStats, LogRow, MetricRow, RowBatch, SpanRow, bucket_name,
    catalog_actor, hour_partition, month_partition, object_path, read_encrypted_parquet, source_id,
    write_encrypted_parquet,
};
use bedrock_lib::crypto::analytics::{
    AnalyticsDatasetKeys, AnalyticsKeyResolver, AnalyticsKeyVersion, FORMAT_VERSION as KEY_VERSION,
    dataset_key_path, decrypt_wal_batch, derive_parquet_key, derive_wal_key, encrypt_wal_batch,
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
    assert_eq!(month_partition(ts), "2025-12");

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

    let single = catalog_actor(&sys_id, CatalogSharding::Single, None, &regions).unwrap();
    assert_eq!(single.namespace, sys_id);
    assert_eq!(single.id, sys_id);
    assert_eq!(single.kind, Kind::AnalyticsCatalog as i32);

    let m1 = catalog_actor(&sys_id, CatalogSharding::Monthly, Some("2025-12"), &regions).unwrap();
    let m2 = catalog_actor(&sys_id, CatalogSharding::Monthly, Some("2026-01"), &regions).unwrap();
    assert_eq!(m1.namespace, sys_id);
    assert_eq!(m2.namespace, sys_id);
    assert_ne!(m1.id, m2.id);
    assert!(m1.id.starts_with("eu_"));
    assert!(catalog_actor(&sys_id, CatalogSharding::Monthly, None, &regions).is_err());
    assert!(catalog_actor(&sys_id, CatalogSharding::Monthly, Some("2025-13"), &regions).is_err());
    assert_eq!(source_id("eu", 0), "eu:0");

    let pinned = AnalyticsDataset {
        version: FORMAT_VERSION,
        tenant: "0123456789abcdef0123456789abcdef".into(),
        name: "app-events".into(),
        home_region: "eu".into(),
        jurisdiction_pinned: true,
        retention_days: 30,
        catalog_sharding: CatalogSharding::Single as i32,
        state: DatasetState::Active as i32,
        created_at_ms: 1_767_000_000_000,
    };
    assert!(pinned.valid());
    check_ingest_region(&pinned, "eu").unwrap();
    assert_eq!(
        check_ingest_region(&pinned, "us").unwrap_err().code(),
        tonic::Code::PermissionDenied
    );

    let unpinned = AnalyticsDataset {
        jurisdiction_pinned: false,
        ..pinned.clone()
    };
    check_ingest_region(&unpinned, "us").unwrap();

    let deleting = AnalyticsDataset {
        state: DatasetState::Deleting as i32,
        ..pinned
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
        jurisdiction_pinned: true,
        retention_days: 14,
        catalog_sharding: CatalogSharding::Monthly as i32,
        state: DatasetState::Active as i32,
        created_at_ms: 1_767_000_000_000,
    };
    assert!(system.valid());
    let decoded = AnalyticsDataset::decode_record(&system.encode_to_vec()).unwrap();
    assert_eq!(decoded, system);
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
    let us_kek = KekRef::new("sim://us/transit/kek").unwrap();

    let dek = Dek::generate();
    let eu_wrapped = eu_provider.wrap(&eu_kek, &dek).await.unwrap();
    let us_wrapped = us_provider.wrap(&us_kek, &dek).await.unwrap();

    let pinned_invalid = AnalyticsDatasetKeys {
        format_version: KEY_VERSION,
        tenant_id: "t1".into(),
        dataset_id: ds_id.clone(),
        home_region: "eu".into(),
        jurisdiction_pinned: true,
        active_version: 1,
        versions: vec![AnalyticsKeyVersion {
            key_version: 1,
            wrapped_deks: BTreeMap::from([
                ("eu".into(), eu_wrapped.as_bytes().to_vec()),
                ("us".into(), us_wrapped.as_bytes().to_vec()),
            ]),
            kek_refs: BTreeMap::from([
                ("eu".into(), eu_kek.as_str().into()),
                ("us".into(), us_kek.as_str().into()),
            ]),
            created_at_ms: 1,
        }],
        updated_at_ms: 1,
    };
    assert!(pinned_invalid.validate().is_err());

    let pinned = AnalyticsDatasetKeys {
        versions: vec![AnalyticsKeyVersion {
            key_version: 1,
            wrapped_deks: BTreeMap::from([("eu".into(), eu_wrapped.as_bytes().to_vec())]),
            kek_refs: BTreeMap::from([("eu".into(), eu_kek.as_str().into())]),
            created_at_ms: 1,
        }],
        ..pinned_invalid
    };
    pinned.validate().unwrap();

    let datasets = Arc::new(Mutex::new(BTreeMap::from([(ds_id.clone(), pinned)])));
    let tenants = Arc::new(Mutex::new(BTreeMap::new()));
    let providers = Arc::new(
        RegionKeyProviders::new()
            .with_region("eu", eu_provider)
            .with_region("us", us_provider),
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

    // Pinned EU dataset cannot be decrypted in US.
    assert!(matches!(
        us_resolver.resolve(&ds_id, None, 0).await,
        Err(CryptoError::RegionDenied { .. })
    ));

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
        AnalyticsDataset, CatalogSharding, DatasetState, FORMAT_VERSION, SYSTEM_TENANT,
        create_system, key as dataset_key, system_dataset_id,
    };
    use bedrock_lib::cdn::{self, Bulks, Changes};
    use bedrock_lib::client::Client;
    use bedrock_lib::crypto::analytics::{AnalyticsKeyManager, DatasetKeyProvisionRequest};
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
            jurisdiction_pinned: true,
            retention_days: 7,
            catalog_sharding: CatalogSharding::Monthly as i32,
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
    async fn rewrap_kek_skips_versions_without_region_and_updates_matching_versions() {
        let (client, bulks, _state) = setup_cluster(true).await;
        let regions = test_regions();
        let ds_id = ActorId::unique(&regions, "eu").unwrap().to_string();

        let eu_provider = Arc::new(SimKeyProvider::new("sim-eu"));
        let us_provider = Arc::new(SimKeyProvider::new("sim-us"));
        let ap_provider = Arc::new(SimKeyProvider::new("sim-ap"));
        let providers = RegionKeyProviders::new()
            .with_region("eu", eu_provider.clone())
            .with_region("us", us_provider.clone())
            .with_region("ap", ap_provider);

        let eu_kek = KekRef::new("sim://eu/transit/kek-1").unwrap();
        let us_kek_v1 = KekRef::new("sim://us/transit/kek-1").unwrap();
        let us_kek_v2 = KekRef::new("sim://us/transit/kek-2").unwrap();
        let ap_kek = KekRef::new("sim://ap/transit/kek-1").unwrap();

        let manager = AnalyticsKeyManager::new(client, bulks);
        let v1_keks = BTreeMap::from([("eu".into(), eu_kek.clone())]);
        let provisioned = manager
            .provision(
                &providers,
                DatasetKeyProvisionRequest {
                    tenant_id: "t1",
                    dataset_id: &ds_id,
                    home_region: "eu",
                    jurisdiction_pinned: false,
                    region_keks: &v1_keks,
                },
            )
            .await
            .unwrap();
        assert_eq!(provisioned.versions.len(), 1);
        let v1_before = provisioned.versions[0].clone();

        let v2_keks = BTreeMap::from([
            ("eu".into(), eu_kek.clone()),
            ("us".into(), us_kek_v1.clone()),
        ]);
        let rotated = manager
            .rotate_dek(&ds_id, &v2_keks, &providers)
            .await
            .unwrap();
        assert_eq!(rotated.versions.len(), 2);
        let v2_before = rotated.versions[1].clone();
        let v2_dek_before = us_provider
            .unwrap(
                &us_kek_v1,
                &WrappedDek::new(v2_before.wrapped_deks["us"].clone()).unwrap(),
            )
            .await
            .unwrap();

        let rewrapped = manager
            .rewrap_kek(&ds_id, "us", &us_kek_v2, &providers)
            .await
            .unwrap();
        assert_eq!(rewrapped.versions.len(), 2);

        // v1 had no "us" wrap and must be left completely untouched.
        assert_eq!(rewrapped.versions[0], v1_before);
        assert!(!rewrapped.versions[0].wrapped_deks.contains_key("us"));
        assert!(!rewrapped.versions[0].kek_refs.contains_key("us"));

        // v2 keeps its "eu" wrap untouched and updates "us" to us_kek_v2 with the same DEK.
        let v2_after = &rewrapped.versions[1];
        assert_eq!(v2_after.wrapped_deks["eu"], v2_before.wrapped_deks["eu"]);
        assert_eq!(v2_after.kek_refs["eu"], eu_kek.as_str());
        assert_eq!(v2_after.kek_refs["us"], us_kek_v2.as_str());
        assert_ne!(v2_after.wrapped_deks["us"], v2_before.wrapped_deks["us"]);
        let v2_dek_after = us_provider
            .unwrap(
                &us_kek_v2,
                &WrappedDek::new(v2_after.wrapped_deks["us"].clone()).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(v2_dek_after.as_bytes(), v2_dek_before.as_bytes());

        // A region absent from every retained version still returns RegionDenied.
        assert!(matches!(
            manager.rewrap_kek(&ds_id, "ap", &ap_kek, &providers).await,
            Err(CryptoError::RegionDenied { .. })
        ));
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
