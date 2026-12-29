#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::aead::{Aad, decrypt, derive_subkey, encrypt};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::directory::{TenantKeyManager, TenantKeyResolver};
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::records::{
    INFRASTRUCTURE_NAMESPACE, KeyVersionEntry, RecordState, TenantKeyRecord, tenant_key_path,
    validate_segment,
};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, KekRef, KeyProvider, KeyState, KeyVersion};
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::replication::pb;
use bedrock_lib::replication::writer::{Persistence, Writer};
use bedrock_lib::storage::sim::MemoryFactory;
use bedrock_lib::transport::Peers;
use prost::Message;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

#[derive(Default)]
struct StoreState {
    revision: u64,
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
    deploy_revision: u64,
    deploy_entries: BTreeMap<Vec<u8>, Vec<u8>>,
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
        let (revision, entries) = if req.namespace == bedrock_lib::deploy::NAMESPACE {
            (state.deploy_revision, &state.deploy_entries)
        } else {
            (state.revision, &state.entries)
        };
        if revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        Ok(Response::new(pb::GetReply {
            revision,
            value: entries.get(&req.key).cloned(),
        }))
    }

    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        let (revision, entries_map) = if req.namespace == bedrock_lib::deploy::NAMESPACE {
            (state.deploy_revision, &state.deploy_entries)
        } else {
            (state.revision, &state.entries)
        };
        if revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        let entries = entries_map
            .iter()
            .filter(|(k, _)| k.starts_with(&req.prefix) && **k > req.start_after)
            .take(req.limit as usize)
            .map(|(k, v)| pb::StateEntry {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        Ok(Response::new(pb::ListReply {
            revision,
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

#[derive(Clone)]
struct TestBulks {
    writer: Arc<Writer>,
    state: Arc<Mutex<StoreState>>,
    inject_conflict_once: Arc<AtomicBool>,
    conflict_count: Arc<AtomicUsize>,
    inject_lost_ack_once: Arc<AtomicBool>,
    lost_ack_count: Arc<AtomicUsize>,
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
        if self.inject_conflict_once.swap(false, Ordering::SeqCst) {
            // Simulate a concurrent commit advancing the namespace by 1 before this bulk lands.
            let rev = Bulks::commit(
                &self.writer,
                dataset,
                namespace,
                vec![(b"concurrent/sentinel".to_vec(), Some(b"1".to_vec()))],
                None,
            )
            .await?;
            let mut state = self.state.lock().unwrap();
            if namespace == bedrock_lib::deploy::NAMESPACE {
                state.deploy_revision = rev;
            } else {
                state.revision = rev;
            }
            drop(state);
            self.conflict_count.fetch_add(1, Ordering::SeqCst);
            return Err(cdn::Error::Conflict(rev));
        }

        let rev =
            Bulks::commit(&self.writer, dataset, namespace, changes.clone(), expected).await?;
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        let (revision, entries) = if namespace == bedrock_lib::deploy::NAMESPACE {
            (&mut state.deploy_revision, &mut state.deploy_entries)
        } else {
            (&mut state.revision, &mut state.entries)
        };
        *revision = rev;
        for (k, v) in changes {
            match v {
                Some(val) => {
                    entries.insert(k, val);
                }
                None => {
                    entries.remove(&k);
                }
            }
        }
        drop(guard);
        if self.inject_lost_ack_once.swap(false, Ordering::SeqCst) {
            self.lost_ack_count.fetch_add(1, Ordering::SeqCst);
            return Err(cdn::Error::Unavailable("simulated lost ack".into()));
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

fn routes_reply(holder_addr: &str) -> pb::RoutesReply {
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
        address: holder_addr.into(),
        datasets: vec![QUICKSILVER.into()],
        ..Default::default()
    };
    pb::RoutesReply {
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
    }
}

struct TestCluster {
    client: Arc<Client>,
    bulks: TestBulks,
    state: Arc<Mutex<StoreState>>,
}

async fn setup_cluster() -> TestCluster {
    let state = Arc::new(Mutex::new(StoreState::default()));
    let holder_addr = serve(tonic::transport::Server::builder().add_service(
        pb::reads_server::ReadsServer::new(TestHolder {
            state: state.clone(),
        }),
    ))
    .await;
    let relay_addr = serve(tonic::transport::Server::builder().add_service(
        pb::relay_server::RelayServer::new(TestRelay {
            table: routes_reply(&holder_addr),
        }),
    ))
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
        inject_conflict_once: Arc::new(AtomicBool::new(false)),
        conflict_count: Arc::new(AtomicUsize::new(0)),
        inject_lost_ack_once: Arc::new(AtomicBool::new(false)),
        lost_ack_count: Arc::new(AtomicUsize::new(0)),
        report_head: Arc::new(AtomicBool::new(true)),
    };
    TestCluster {
        client,
        bulks,
        state,
    }
}

#[test]
fn path_validation_and_record_round_trip() {
    assert_eq!(INFRASTRUCTURE_NAMESPACE, "infrastructure");
    assert_eq!(
        tenant_key_path("tenant-1", "eu-west-1").unwrap(),
        "tenants/tenant-1/keys/eu-west-1"
    );

    for bad in ["", "a/b", "a\0b", "a b", "a\tb", "a\nb"] {
        assert!(matches!(
            validate_segment("tenant_id", bad),
            Err(CryptoError::InvalidInput(_))
        ));
        assert!(matches!(
            tenant_key_path(bad, "us-east-1"),
            Err(CryptoError::InvalidInput(_))
        ));
        assert!(matches!(
            tenant_key_path("tenant-1", bad),
            Err(CryptoError::InvalidInput(_))
        ));
    }

    assert_eq!(RecordState::from(KeyState::Active), RecordState::Active);
    assert_eq!(RecordState::from(KeyState::Revoked), RecordState::Revoked);
    assert_eq!(KeyState::from(RecordState::Active), KeyState::Active);
    assert_eq!(KeyState::from(RecordState::Revoked), KeyState::Revoked);

    let record = TenantKeyRecord {
        tenant_id: "tenant-1".into(),
        region: "us-east-1".into(),
        active_version: 2,
        state: RecordState::Active as i32,
        versions: vec![
            KeyVersionEntry {
                key_version: 1,
                kek_ref: "sim://us-east-1/k1".into(),
                wrapped_dek: vec![1, 2, 3],
                created_at_ms: 100,
            },
            KeyVersionEntry {
                key_version: 2,
                kek_ref: "sim://us-east-1/k1".into(),
                wrapped_dek: vec![4, 5, 6],
                created_at_ms: 200,
            },
        ],
        updated_at_ms: 200,
    };
    assert!(record.validate().is_ok());
    assert_eq!(record.key_state().unwrap(), KeyState::Active);
    assert_eq!(record.active_entry().unwrap().key_version, 2);
    assert_eq!(
        record.entry(KeyVersion::first()).unwrap().wrapped_dek,
        vec![1, 2, 3]
    );
    assert!(record.entry(KeyVersion::new(3).unwrap()).is_none());

    let encoded = record.encode_record();
    let decoded = TenantKeyRecord::decode_record(&encoded).unwrap();
    assert_eq!(decoded, record);

    // Invalid records rejected by validate() and decode_record().
    assert!(TenantKeyRecord::decode_record(&[0xff, 0x01]).is_err());

    let bad_state = TenantKeyRecord {
        state: 99,
        ..record.clone()
    };
    assert!(bad_state.validate().is_err());
    assert!(matches!(
        TenantKeyRecord::decode_record(&bad_state.encode_record()),
        Err(CryptoError::Corruption(_))
    ));

    let zero_active = TenantKeyRecord {
        active_version: 0,
        ..record.clone()
    };
    assert!(zero_active.validate().is_err());

    let empty_versions = TenantKeyRecord {
        versions: vec![],
        ..record.clone()
    };
    assert!(empty_versions.validate().is_err());

    let non_increasing = TenantKeyRecord {
        versions: vec![
            KeyVersionEntry {
                key_version: 2,
                kek_ref: "sim://us-east-1/k1".into(),
                wrapped_dek: vec![1],
                created_at_ms: 1,
            },
            KeyVersionEntry {
                key_version: 2,
                kek_ref: "sim://us-east-1/k1".into(),
                wrapped_dek: vec![2],
                created_at_ms: 2,
            },
        ],
        ..record.clone()
    };
    assert!(non_increasing.validate().is_err());

    let missing_active = TenantKeyRecord {
        active_version: 5,
        ..record.clone()
    };
    assert!(missing_active.validate().is_err());

    let empty_wrapped_active = TenantKeyRecord {
        versions: vec![
            KeyVersionEntry {
                key_version: 1,
                kek_ref: "sim://us-east-1/k1".into(),
                wrapped_dek: vec![1],
                created_at_ms: 1,
            },
            KeyVersionEntry {
                key_version: 2,
                kek_ref: "sim://us-east-1/k1".into(),
                wrapped_dek: vec![],
                created_at_ms: 2,
            },
        ],
        ..record.clone()
    };
    assert!(empty_wrapped_active.validate().is_err());

    let empty_kek = TenantKeyRecord {
        versions: vec![
            KeyVersionEntry {
                key_version: 1,
                kek_ref: String::new(),
                wrapped_dek: vec![1],
                created_at_ms: 1,
            },
            KeyVersionEntry {
                key_version: 2,
                kek_ref: "sim://us-east-1/k1".into(),
                wrapped_dek: vec![2],
                created_at_ms: 2,
            },
        ],
        ..record
    };
    assert!(empty_kek.validate().is_err());
}

#[tokio::test]
async fn provision_idempotency_no_plaintext_dek_and_conflict_retry() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-east-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://us-east-1/kek-1").unwrap();

    assert_eq!(manager.read("t1", "us-east-1", 0).await.unwrap(), None);

    // Inject one optimistic-concurrency conflict and verify provision retries and converges.
    cluster
        .bulks
        .inject_conflict_once
        .store(true, Ordering::SeqCst);
    let provisioned = manager
        .provision("t1", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(cluster.bulks.conflict_count.load(Ordering::SeqCst), 1);
    assert_eq!(provisioned.active_version, 1);
    assert_eq!(provisioned.key_state().unwrap(), KeyState::Active);
    assert_eq!(provisioned.versions.len(), 1);

    // Idempotent second provision returns the existing record without creating a v2.
    let second = manager
        .provision("t1", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(second, provisioned);

    // Verify zero plaintext DEK bytes are present in the stored protobuf record.
    let mut providers = BTreeMap::new();
    providers.insert(
        "us-east-1".to_owned(),
        provider.clone() as Arc<dyn KeyProvider>,
    );
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = TenantKeyResolver::new(
        cluster.client.clone(),
        cache,
        Arc::new(RegionKeyProviders::from(providers)),
    );
    let (ver, dek) = resolver.resolve("t1", "us-east-1", None).await.unwrap();
    assert_eq!(ver, KeyVersion::first());

    let stored_bytes = cluster
        .state
        .lock()
        .unwrap()
        .entries
        .get(b"tenants/t1/keys/us-east-1".as_slice())
        .unwrap()
        .clone();
    let encoded_bytes = provisioned.encode_record();
    assert!(
        !stored_bytes
            .windows(dek.as_bytes().len())
            .any(|w| w == dek.as_bytes()),
        "stored bytes must never contain plaintext DEK"
    );
    assert!(
        !encoded_bytes
            .windows(dek.as_bytes().len())
            .any(|w| w == dek.as_bytes()),
        "encoded protobuf record must never contain plaintext DEK"
    );
}

#[tokio::test]
async fn rotate_kek_preserves_ciphertext_and_rotate_dek_retains_versions() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu-west-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());

    let kek1 = KekRef::new("sim://eu-west-1/kek-v1").unwrap();
    let kek2 = KekRef::new("sim://eu-west-1/kek-v2").unwrap();
    let region_providers = Arc::new(
        RegionKeyProviders::new()
            .with_region("eu-west-1", provider.clone() as Arc<dyn KeyProvider>),
    );

    // Missing records return NotFound.
    assert!(matches!(
        manager
            .rotate_kek("t1", "eu-west-1", &kek1, &region_providers)
            .await,
        Err(CryptoError::NotFound(_))
    ));
    assert!(matches!(
        manager
            .rotate_dek("t1", "eu-west-1", &kek1, provider.as_ref())
            .await,
        Err(CryptoError::NotFound(_))
    ));

    let v1_rec = manager
        .provision("t1", "eu-west-1", &kek1, provider.as_ref())
        .await
        .unwrap();

    let admin = Admin::new();
    let metrics = Arc::new(CryptoMetrics::register(&admin, "c1", "arn1"));
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()).with_metrics(metrics.clone()));
    let resolver = TenantKeyResolver::new(
        cluster.client.clone(),
        cache.clone(),
        region_providers.clone(),
    )
    .with_metrics(metrics);

    let (v1, dek1) = resolver.resolve("t1", "eu-west-1", None).await.unwrap();
    assert_eq!(v1.get(), 1);
    assert_eq!(provider.unwrap_count(), 1);
    // Cache hit avoids KMS unwrap.
    let (_, dek1_cached) = resolver.resolve("t1", "eu-west-1", None).await.unwrap();
    assert_eq!(dek1.as_bytes(), dek1_cached.as_bytes());
    assert_eq!(provider.unwrap_count(), 1);

    let sub1 = derive_subkey(&dek1, "kv_value", "ns-1");
    let aad1 = Aad::kv_value("ns-1", b"alpha", v1);
    let ct_v1 = encrypt(&sub1, v1, &aad1, b"hello-v1").unwrap();

    // Rotate KEK in-place (same kek_ref, bumped KMS KEK version -> calls rewrap).
    provider.rotate_kek(&kek1);
    let rewrapped = manager
        .rotate_kek("t1", "eu-west-1", &kek1, &region_providers)
        .await
        .unwrap();
    assert_eq!(provider.rewrap_count(), 1);
    assert_eq!(rewrapped.active_version, 1);
    assert_ne!(
        rewrapped.versions[0].wrapped_dek,
        v1_rec.versions[0].wrapped_dek
    );

    // Rotate KEK to a new kek_ref (calls unwrap + wrap).
    let migrated = manager
        .rotate_kek("t1", "eu-west-1", &kek2, &region_providers)
        .await
        .unwrap();
    assert_eq!(migrated.active_version, 1);
    assert_eq!(migrated.versions[0].kek_ref, kek2.as_str());

    // Evict cache so resolver must unwrap from the newly rotated wrapped_dek; ciphertext stays decryptable!
    cache.evict_tenant_region("t1", "eu-west-1");
    let (v1_after_kek, dek1_after_kek) = resolver.resolve("t1", "eu-west-1", None).await.unwrap();
    assert_eq!(v1_after_kek, v1);
    assert_eq!(dek1_after_kek.as_bytes(), dek1.as_bytes());
    let sub1_after = derive_subkey(&dek1_after_kek, "kv_value", "ns-1");
    let (_, pt1) = decrypt(&sub1_after, Some(v1), &aad1, &ct_v1).unwrap();
    assert_eq!(pt1.as_slice(), b"hello-v1");

    // Rotate DEK -> appends v2 while keeping v1 decryptable.
    let v2_rec = manager
        .rotate_dek("t1", "eu-west-1", &kek2, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(v2_rec.active_version, 2);
    assert_eq!(v2_rec.versions.len(), 2);
    assert_eq!(v2_rec.versions[0].key_version, 1);
    assert_eq!(v2_rec.versions[1].key_version, 2);

    let (v2, dek2) = resolver.resolve("t1", "eu-west-1", None).await.unwrap();
    assert_eq!(v2.get(), 2);
    assert_ne!(dek2.as_bytes(), dek1.as_bytes());

    let sub2 = derive_subkey(&dek2, "kv_value", "ns-1");
    let aad2 = Aad::kv_value("ns-1", b"beta", v2);
    let ct_v2 = encrypt(&sub2, v2, &aad2, b"hello-v2").unwrap();

    // Old ciphertext still resolves under Some(v1) and decrypts.
    let (got_v1, got_dek1) = resolver.resolve("t1", "eu-west-1", Some(v1)).await.unwrap();
    assert_eq!(got_v1, v1);
    let (_, got_pt1) = decrypt(
        &derive_subkey(&got_dek1, "kv_value", "ns-1"),
        Some(v1),
        &aad1,
        &ct_v1,
    )
    .unwrap();
    assert_eq!(got_pt1.as_slice(), b"hello-v1");

    let (_, got_pt2) = decrypt(
        &derive_subkey(&dek2, "kv_value", "ns-1"),
        Some(v2),
        &aad2,
        &ct_v2,
    )
    .unwrap();
    assert_eq!(got_pt2.as_slice(), b"hello-v2");
}

#[tokio::test]
async fn revoke_is_terminal_idempotent_and_immediately_evicts_resolver_cache() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-west-2"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://us-west-2/kek").unwrap();

    assert!(matches!(
        manager.revoke("t1", "us-west-2").await,
        Err(CryptoError::NotFound(_))
    ));

    manager
        .provision("t1", "us-west-2", &kek, provider.as_ref())
        .await
        .unwrap();

    let region_providers = Arc::new(
        RegionKeyProviders::new()
            .with_region("us-west-2", provider.clone() as Arc<dyn KeyProvider>),
    );
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = TenantKeyResolver::new(
        cluster.client.clone(),
        cache.clone(),
        region_providers.clone(),
    );

    assert!(!resolver.is_revoked("t1", "us-west-2").await.unwrap());
    let (v1, _) = resolver.resolve("t1", "us-west-2", None).await.unwrap();
    assert!(cache.get("t1", "us-west-2", v1).is_some());

    let revoked = manager.revoke("t1", "us-west-2").await.unwrap();
    assert_eq!(revoked.key_state().unwrap(), KeyState::Revoked);
    // Revoke is idempotent.
    let revoked_again = manager.revoke("t1", "us-west-2").await.unwrap();
    assert_eq!(revoked_again.key_state().unwrap(), KeyState::Revoked);

    // Blocks provision, rotate_kek, and rotate_dek.
    assert!(matches!(
        manager
            .provision("t1", "us-west-2", &kek, provider.as_ref())
            .await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(matches!(
        manager
            .rotate_kek("t1", "us-west-2", &kek, &region_providers)
            .await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(matches!(
        manager
            .rotate_dek("t1", "us-west-2", &kek, provider.as_ref())
            .await,
        Err(CryptoError::Revoked { .. })
    ));

    // Resolver immediately evicts cached DEK and returns Revoked.
    assert!(matches!(
        resolver.resolve("t1", "us-west-2", None).await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(cache.get("t1", "us-west-2", v1).is_none());

    // Re-populate cache artificially to verify is_revoked also evicts immediately.
    cache.insert(
        "t1",
        "us-west-2",
        v1,
        bedrock_lib::crypto::Dek::from_bytes([0x99; 32]),
    );
    assert!(cache.get("t1", "us-west-2", v1).is_some());
    assert!(resolver.is_revoked("t1", "us-west-2").await.unwrap());
    assert!(cache.get("t1", "us-west-2", v1).is_none());

    // Missing record on resolver returns NotFound.
    assert!(matches!(
        resolver.resolve("missing", "us-west-2", None).await,
        Err(CryptoError::NotFound(_))
    ));
    assert!(matches!(
        resolver.is_revoked("missing", "us-west-2").await,
        Err(CryptoError::NotFound(_))
    ));
}

#[tokio::test]
async fn lagging_replica_cannot_resurrect_revoked_key() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-east-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://us-east-1/kek").unwrap();

    manager
        .provision("t1", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    manager
        .provision("t2", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    let (active_rev, active_entries) = {
        let state = cluster.state.lock().unwrap();
        (state.revision, state.entries.clone())
    };

    let mut providers = BTreeMap::new();
    providers.insert(
        "us-east-1".to_owned(),
        provider.clone() as Arc<dyn KeyProvider>,
    );
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = TenantKeyResolver::new(
        cluster.client.clone(),
        cache.clone(),
        Arc::new(RegionKeyProviders::from(providers)),
    );

    let (v1, _) = resolver.resolve("t1", "us-east-1", None).await.unwrap();
    assert!(cache.get("t1", "us-east-1", v1).is_some());

    manager.revoke("t1", "us-east-1").await.unwrap();
    manager.revoke("t2", "us-east-1").await.unwrap();

    // Observe revocation via resolve for t1 and via is_revoked for t2.
    assert!(matches!(
        resolver.resolve("t1", "us-east-1", None).await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(resolver.is_revoked("t2", "us-east-1").await.unwrap());

    // Roll back replica state to the pre-revocation snapshot (lagging Quicksilver replica).
    {
        let mut state = cluster.state.lock().unwrap();
        state.revision = active_rev;
        state.entries = active_entries;
    }

    // Sticky revocation prevents resurrecting either key from the lagging replica.
    assert!(matches!(
        resolver.resolve("t1", "us-east-1", None).await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(resolver.is_revoked("t1", "us-east-1").await.unwrap());
    assert!(matches!(
        resolver.resolve("t2", "us-east-1", None).await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(resolver.is_revoked("t2", "us-east-1").await.unwrap());
}

#[tokio::test]
async fn lagging_replica_cannot_roll_back_dek_rotation() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu-west-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://eu-west-1/kek").unwrap();

    manager
        .provision("t1", "eu-west-1", &kek, provider.as_ref())
        .await
        .unwrap();
    let (v1_rev, v1_entries) = {
        let state = cluster.state.lock().unwrap();
        (state.revision, state.entries.clone())
    };

    manager
        .rotate_dek("t1", "eu-west-1", &kek, provider.as_ref())
        .await
        .unwrap();

    let mut providers = BTreeMap::new();
    providers.insert(
        "eu-west-1".to_owned(),
        provider.clone() as Arc<dyn KeyProvider>,
    );
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = TenantKeyResolver::new(
        cluster.client.clone(),
        cache,
        Arc::new(RegionKeyProviders::from(providers)),
    );

    let (v2, _) = resolver.resolve("t1", "eu-west-1", None).await.unwrap();
    assert_eq!(v2.get(), 2);

    // Roll back replica state to v1 (lagging Quicksilver replica).
    {
        let mut state = cluster.state.lock().unwrap();
        state.revision = v1_rev;
        state.entries = v1_entries;
    }

    // Resolver enforces monotonic min_revision and refuses to roll back to v1.
    assert!(matches!(
        resolver.resolve("t1", "eu-west-1", None).await,
        Err(CryptoError::Unavailable(_))
    ));
}

#[tokio::test]
async fn provision_rejects_stale_active_read_after_revoke() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-east-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://us-east-1/kek").unwrap();

    manager
        .provision("t1", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    let (active_rev, active_entries) = {
        let state = cluster.state.lock().unwrap();
        (state.revision, state.entries.clone())
    };

    manager.revoke("t1", "us-east-1").await.unwrap();
    let (revoked_rev, revoked_entries) = {
        let state = cluster.state.lock().unwrap();
        (state.revision, state.entries.clone())
    };

    // Roll back replica state to stale Active snapshot while Writer is at revoked_rev.
    {
        let mut state = cluster.state.lock().unwrap();
        state.revision = active_rev;
        state.entries = active_entries.clone();
    }

    // Path 1: Bulks::head reports authoritative head -> provision must not return Ok(Active).
    cluster.bulks.report_head.store(true, Ordering::SeqCst);
    assert!(matches!(
        manager
            .provision("t1", "us-east-1", &kek, provider.as_ref())
            .await,
        Err(CryptoError::Unavailable(_))
    ));

    // Path 2: Bulks::head returns None -> provision verifies via conditional commit, hits
    // Conflict(revoked_rev), and fails closed instead of returning Ok(Active).
    cluster.bulks.report_head.store(false, Ordering::SeqCst);
    assert!(matches!(
        manager
            .provision("t1", "us-east-1", &kek, provider.as_ref())
            .await,
        Err(CryptoError::Unavailable(_))
    ));

    // Once the replica catches up to revoked_rev, provision returns Revoked.
    {
        let mut state = cluster.state.lock().unwrap();
        state.revision = revoked_rev;
        state.entries = revoked_entries;
    }
    assert!(matches!(
        manager
            .provision("t1", "us-east-1", &kek, provider.as_ref())
            .await,
        Err(CryptoError::Revoked { .. })
    ));
}

#[tokio::test]
async fn rotate_kek_rewraps_all_versions_and_preserves_decryption() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu-west-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek1 = KekRef::new("sim://eu-west-1/kek-v1").unwrap();
    let kek2 = KekRef::new("sim://eu-west-1/kek-v2").unwrap();

    manager
        .provision("t1", "eu-west-1", &kek1, provider.as_ref())
        .await
        .unwrap();
    let before = manager
        .rotate_dek("t1", "eu-west-1", &kek1, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(before.active_version, 2);
    assert_eq!(before.versions.len(), 2);

    let region_providers = Arc::new(
        RegionKeyProviders::new()
            .with_region("eu-west-1", provider.clone() as Arc<dyn KeyProvider>),
    );
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = TenantKeyResolver::new(
        cluster.client.clone(),
        cache.clone(),
        region_providers.clone(),
    );

    let v1 = KeyVersion::first();
    let (got_v1, dek1) = resolver.resolve("t1", "eu-west-1", Some(v1)).await.unwrap();
    assert_eq!(got_v1, v1);
    let (v2, dek2) = resolver.resolve("t1", "eu-west-1", None).await.unwrap();
    assert_eq!(v2.get(), 2);

    let aad1 = Aad::kv_value("ns-1", b"k1", v1);
    let ct1 = encrypt(
        &derive_subkey(&dek1, "kv_value", "ns-1"),
        v1,
        &aad1,
        b"v1-data",
    )
    .unwrap();
    let aad2 = Aad::kv_value("ns-1", b"k2", v2);
    let ct2 = encrypt(
        &derive_subkey(&dek2, "kv_value", "ns-1"),
        v2,
        &aad2,
        b"v2-data",
    )
    .unwrap();

    // Rotate KEK to kek2 across all versions.
    let rotated = manager
        .rotate_kek("t1", "eu-west-1", &kek2, &region_providers)
        .await
        .unwrap();
    assert_eq!(rotated.active_version, 2);
    assert_eq!(rotated.versions.len(), 2);
    assert_eq!(rotated.versions[0].kek_ref, kek2.as_str());
    assert_eq!(rotated.versions[1].kek_ref, kek2.as_str());
    assert_ne!(
        rotated.versions[0].wrapped_dek,
        before.versions[0].wrapped_dek
    );
    assert_ne!(
        rotated.versions[1].wrapped_dek,
        before.versions[1].wrapped_dek
    );

    // Evict cached DEKs and verify both v1 and v2 unwrap and decrypt cleanly.
    cache.evict_tenant_region("t1", "eu-west-1");
    let (_, dek1_after) = resolver.resolve("t1", "eu-west-1", Some(v1)).await.unwrap();
    let (_, dek2_after) = resolver.resolve("t1", "eu-west-1", Some(v2)).await.unwrap();
    assert_eq!(dek1_after.as_bytes(), dek1.as_bytes());
    assert_eq!(dek2_after.as_bytes(), dek2.as_bytes());

    let (_, pt1) = decrypt(
        &derive_subkey(&dek1_after, "kv_value", "ns-1"),
        Some(v1),
        &aad1,
        &ct1,
    )
    .unwrap();
    let (_, pt2) = decrypt(
        &derive_subkey(&dek2_after, "kv_value", "ns-1"),
        Some(v2),
        &aad2,
        &ct2,
    )
    .unwrap();
    assert_eq!(pt1.as_slice(), b"v1-data");
    assert_eq!(pt2.as_slice(), b"v2-data");
}

#[tokio::test]
async fn rotate_kek_and_revoke_retry_on_conflict() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-east-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek1 = KekRef::new("sim://us-east-1/kek-1").unwrap();
    let kek2 = KekRef::new("sim://us-east-1/kek-2").unwrap();

    manager
        .provision("t1", "us-east-1", &kek1, provider.as_ref())
        .await
        .unwrap();

    let region_providers = RegionKeyProviders::new()
        .with_region("us-east-1", provider.clone() as Arc<dyn KeyProvider>);

    cluster
        .bulks
        .inject_conflict_once
        .store(true, Ordering::SeqCst);
    let rotated = manager
        .rotate_kek("t1", "us-east-1", &kek2, &region_providers)
        .await
        .unwrap();
    assert_eq!(cluster.bulks.conflict_count.load(Ordering::SeqCst), 1);
    assert_eq!(rotated.versions[0].kek_ref, kek2.as_str());

    cluster
        .bulks
        .inject_conflict_once
        .store(true, Ordering::SeqCst);
    let revoked = manager.revoke("t1", "us-east-1").await.unwrap();
    assert_eq!(cluster.bulks.conflict_count.load(Ordering::SeqCst), 2);
    assert_eq!(revoked.key_state().unwrap(), KeyState::Revoked);
}

#[tokio::test]
async fn rotate_kek_migrates_across_providers_in_same_region_and_preserves_rewrap() {
    let cluster = setup_cluster().await;
    let source_provider = Arc::new(SimKeyProvider::new("openbao").with_region("eu-central-1"));
    let dest_provider = Arc::new(SimKeyProvider::new("aws-kms").with_region("eu-central-1"));
    let region_providers = Arc::new(
        RegionKeyProviders::new()
            .with_region(
                "eu-central-1",
                source_provider.clone() as Arc<dyn KeyProvider>,
            )
            .with_prefix(
                "eu-central-1",
                "arn:aws:kms:eu-central-1:123456789012:",
                dest_provider.clone() as Arc<dyn KeyProvider>,
            ),
    );
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek_source = KekRef::new("openbao://eu-central-1/tenant-k1").unwrap();
    let kek_dest = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/byok-1").unwrap();

    manager
        .provision("t1", "eu-central-1", &kek_source, source_provider.as_ref())
        .await
        .unwrap();
    manager
        .rotate_dek("t1", "eu-central-1", &kek_source, source_provider.as_ref())
        .await
        .unwrap();

    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = TenantKeyResolver::new(
        cluster.client.clone(),
        cache.clone(),
        region_providers.clone(),
    );

    let v1 = KeyVersion::first();
    let (_, dek1) = resolver
        .resolve("t1", "eu-central-1", Some(v1))
        .await
        .unwrap();
    let (v2, dek2) = resolver.resolve("t1", "eu-central-1", None).await.unwrap();
    assert_eq!(v2.get(), 2);

    let aad1 = Aad::kv_value("ns-1", b"k1", v1);
    let ct1 = encrypt(
        &derive_subkey(&dek1, "kv_value", "ns-1"),
        v1,
        &aad1,
        b"openbao-v1",
    )
    .unwrap();
    let aad2 = Aad::kv_value("ns-1", b"k2", v2);
    let ct2 = encrypt(
        &derive_subkey(&dek2, "kv_value", "ns-1"),
        v2,
        &aad2,
        b"openbao-v2",
    )
    .unwrap();

    source_provider.reset_counts();
    dest_provider.reset_counts();

    // Migrate all versions from default provider (openbao) to prefix provider (aws-kms BYOK).
    let migrated = manager
        .rotate_kek("t1", "eu-central-1", &kek_dest, &region_providers)
        .await
        .unwrap();
    assert_eq!(migrated.active_version, 2);
    assert_eq!(migrated.versions.len(), 2);
    assert_eq!(migrated.versions[0].kek_ref, kek_dest.as_str());
    assert_eq!(migrated.versions[1].kek_ref, kek_dest.as_str());
    assert_eq!(source_provider.unwrap_count(), 2);
    assert_eq!(source_provider.wrap_count(), 0);
    assert_eq!(source_provider.rewrap_count(), 0);
    assert_eq!(dest_provider.wrap_count(), 2);
    assert_eq!(dest_provider.unwrap_count(), 0);
    assert_eq!(dest_provider.rewrap_count(), 0);

    // Destroying the old KEK proves all versions now unwrap solely from the destination provider.
    source_provider.destroy_kek(&kek_source);
    cache.evict_tenant_region("t1", "eu-central-1");
    let (_, dek1_after) = resolver
        .resolve("t1", "eu-central-1", Some(v1))
        .await
        .unwrap();
    let (_, dek2_after) = resolver
        .resolve("t1", "eu-central-1", Some(v2))
        .await
        .unwrap();
    assert_eq!(dek1_after.as_bytes(), dek1.as_bytes());
    assert_eq!(dek2_after.as_bytes(), dek2.as_bytes());
    let (_, pt1) = decrypt(
        &derive_subkey(&dek1_after, "kv_value", "ns-1"),
        Some(v1),
        &aad1,
        &ct1,
    )
    .unwrap();
    let (_, pt2) = decrypt(
        &derive_subkey(&dek2_after, "kv_value", "ns-1"),
        Some(v2),
        &aad2,
        &ct2,
    )
    .unwrap();
    assert_eq!(pt1.as_slice(), b"openbao-v1");
    assert_eq!(pt2.as_slice(), b"openbao-v2");

    // Same-reference KEK rotation still uses destination provider's rewrap path.
    source_provider.reset_counts();
    dest_provider.reset_counts();
    dest_provider.rotate_kek(&kek_dest);
    let rewrapped = manager
        .rotate_kek("t1", "eu-central-1", &kek_dest, &region_providers)
        .await
        .unwrap();
    assert_eq!(dest_provider.rewrap_count(), 2);
    assert_eq!(dest_provider.unwrap_count(), 0);
    assert_eq!(dest_provider.wrap_count(), 0);
    assert_eq!(source_provider.unwrap_count(), 0);
    assert_ne!(
        rewrapped.versions[0].wrapped_dek,
        migrated.versions[0].wrapped_dek
    );
    assert_ne!(
        rewrapped.versions[1].wrapped_dek,
        migrated.versions[1].wrapped_dek
    );

    cache.evict_tenant_region("t1", "eu-central-1");
    let (_, dek1_rewrapped) = resolver
        .resolve("t1", "eu-central-1", Some(v1))
        .await
        .unwrap();
    let (_, dek2_rewrapped) = resolver
        .resolve("t1", "eu-central-1", Some(v2))
        .await
        .unwrap();
    assert_eq!(dek1_rewrapped.as_bytes(), dek1.as_bytes());
    assert_eq!(dek2_rewrapped.as_bytes(), dek2.as_bytes());
}

#[tokio::test]
async fn rotate_dek_lost_ack_retry_is_idempotent() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-east-1"));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://us-east-1/kek-1").unwrap();

    manager
        .provision("t1", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(provider.wrap_count(), 1);

    // First commit actually lands in Quicksilver, then loses its ack so commit_with_retry retries
    // and hits a conflict. rotate_dek must recognize its prepared version and append only v2.
    cluster
        .bulks
        .inject_lost_ack_once
        .store(true, Ordering::SeqCst);
    let rotated = manager
        .rotate_dek("t1", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(cluster.bulks.lost_ack_count.load(Ordering::SeqCst), 1);
    assert_eq!(rotated.active_version, 2);
    assert_eq!(rotated.versions.len(), 2);
    assert_eq!(rotated.versions[0].key_version, 1);
    assert_eq!(rotated.versions[1].key_version, 2);
    assert_eq!(provider.wrap_count(), 2);

    let (stored, _) = manager.read("t1", "us-east-1", 0).await.unwrap().unwrap();
    assert_eq!(stored, rotated);

    // An ordinary conflict (concurrent unrelated write) still retries and appends exactly v3.
    cluster
        .bulks
        .inject_conflict_once
        .store(true, Ordering::SeqCst);
    let v3 = manager
        .rotate_dek("t1", "us-east-1", &kek, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(cluster.bulks.conflict_count.load(Ordering::SeqCst), 1);
    assert_eq!(v3.active_version, 3);
    assert_eq!(v3.versions.len(), 3);
    assert_eq!(provider.wrap_count(), 3);
}

#[tokio::test]
async fn rotate_and_revoke_recover_from_stale_revision_zero_read() {
    let cluster = setup_cluster().await;
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu-west-1"));
    let providers = RegionKeyProviders::new().with_region("eu-west-1", provider.clone());
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek1 = KekRef::new("sim://eu-west-1/kek-1").unwrap();
    let kek2 = KekRef::new("sim://eu-west-1/kek-2").unwrap();

    // Provision commits to the writer and advances revision, then use a lagging rev-0 reader
    // with head() unavailable so initial read_with_retry returns (None, 0).
    manager
        .provision("t-stale", "eu-west-1", &kek1, provider.as_ref())
        .await
        .unwrap();
    cluster.bulks.report_head.store(false, Ordering::SeqCst);

    let real_state = cluster.state.clone();
    let lagging_addr = serve(tonic::transport::Server::builder().add_service(
        pb::reads_server::ReadsServer::new(LaggingRevZeroHolder {
            state: real_state.clone(),
        }),
    ))
    .await;
    let lag_relay_addr = serve(tonic::transport::Server::builder().add_service(
        pb::relay_server::RelayServer::new(TestRelay {
            table: routes_reply(&lagging_addr),
        }),
    ))
    .await;
    let admin = Admin::new();
    let lag_client = Arc::new(Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        vec![lag_relay_addr],
        "az1".into(),
    ));
    let lag_manager = TenantKeyManager::new(lag_client, cluster.bulks.clone());

    let rewrapped = lag_manager
        .rotate_kek("t-stale", "eu-west-1", &kek2, &providers)
        .await
        .unwrap();
    assert_eq!(rewrapped.versions[0].kek_ref, kek2.as_str());

    let rotated = lag_manager
        .rotate_dek("t-stale", "eu-west-1", &kek2, provider.as_ref())
        .await
        .unwrap();
    assert_eq!(rotated.active_version, 2);

    let revoked = lag_manager.revoke("t-stale", "eu-west-1").await.unwrap();
    assert_eq!(revoked.key_state().unwrap(), KeyState::Revoked);

    // A genuinely absent key still returns NotFound after verifying absence conditionally.
    assert!(matches!(
        lag_manager.revoke("t-never-created", "eu-west-1").await,
        Err(CryptoError::NotFound(_))
    ));
}

struct LaggingRevZeroHolder {
    state: Arc<Mutex<StoreState>>,
}

#[tonic::async_trait]
impl pb::reads_server::Reads for LaggingRevZeroHolder {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        let req = request.into_inner();
        if req.min_revision == 0 {
            return Ok(Response::new(pb::GetReply {
                revision: 0,
                value: None,
            }));
        }
        let state = self.state.lock().unwrap();
        let (revision, entries) = if req.namespace == bedrock_lib::deploy::NAMESPACE {
            (state.deploy_revision, &state.deploy_entries)
        } else {
            (state.revision, &state.entries)
        };
        if revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        Ok(Response::new(pb::GetReply {
            revision,
            value: entries.get(&req.key).cloned(),
        }))
    }

    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        let (revision, entries_map) = if req.namespace == bedrock_lib::deploy::NAMESPACE {
            (state.deploy_revision, &state.deploy_entries)
        } else {
            (state.revision, &state.entries)
        };
        if revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        let entries = entries_map
            .iter()
            .filter(|(k, _)| k.starts_with(&req.prefix) && **k > req.start_after)
            .take(req.limit as usize)
            .map(|(k, v)| pb::StateEntry {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        Ok(Response::new(pb::ListReply {
            revision,
            entries,
            more: false,
        }))
    }
}
