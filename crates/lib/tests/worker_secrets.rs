#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::secrets::{
    SecretWriteRequest, WorkerSecretResolver, publish_worker_secrets,
};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, KekRef, KeyProvider};
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::deploy::{self, Deployment, Settings, WorkerSecretsBundle};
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

#[derive(Clone)]
struct TestBulks {
    writer: Arc<Writer>,
    state: Arc<Mutex<StoreState>>,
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
        assert_eq!(dataset, QUICKSILVER);
        assert_eq!(namespace, deploy::NAMESPACE);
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
    admin: Arc<Admin>,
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
    };
    TestCluster {
        client,
        bulks,
        state,
        admin,
    }
}

fn setup_providers() -> (
    Arc<SimKeyProvider>,
    Arc<SimKeyProvider>,
    Arc<RegionKeyProviders>,
    KekRef,
    KekRef,
) {
    let eu = Arc::new(SimKeyProvider::new("sim-eu").with_region("eu"));
    let us = Arc::new(SimKeyProvider::new("sim-us").with_region("us"));
    let providers = Arc::new(
        RegionKeyProviders::new()
            .with_region("eu", eu.clone() as Arc<dyn KeyProvider>)
            .with_region("us", us.clone() as Arc<dyn KeyProvider>),
    );
    let eu_kek = KekRef::new("sim://eu/worker-kek").unwrap();
    let us_kek = KekRef::new("sim://us/worker-kek").unwrap();
    (eu, us, providers, eu_kek, us_kek)
}

#[test]
fn deploy_secret_key_bundle_and_settings_validation() {
    assert_eq!(deploy::secrets_key("api", 3), "worker/api/secrets/3");

    let valid = WorkerSecretsBundle {
        tenant_id: "t1".into(),
        worker_id: "w1".into(),
        version: 1,
        ciphertext: vec![1, 2, 3],
        wrapped_deks: [("eu".into(), vec![4, 5])].into(),
        kek_refs: [("eu".into(), "sim://eu/k".into())].into(),
        home_region: "eu".into(),
        pinned: true,
        created_at_ms: 42,
    };
    assert!(valid.validate().is_ok());

    for bad in [
        WorkerSecretsBundle {
            tenant_id: String::new(),
            ..valid.clone()
        },
        WorkerSecretsBundle {
            worker_id: String::new(),
            ..valid.clone()
        },
        WorkerSecretsBundle {
            home_region: String::new(),
            ..valid.clone()
        },
        WorkerSecretsBundle {
            version: 0,
            ..valid.clone()
        },
        WorkerSecretsBundle {
            ciphertext: Vec::new(),
            ..valid.clone()
        },
        WorkerSecretsBundle {
            wrapped_deks: BTreeMap::new(),
            kek_refs: BTreeMap::new(),
            ..valid.clone()
        },
        WorkerSecretsBundle {
            kek_refs: [("us".into(), "sim://us/k".into())].into(),
            ..valid.clone()
        },
        WorkerSecretsBundle {
            wrapped_deks: [("eu".into(), Vec::new())].into(),
            ..valid.clone()
        },
        WorkerSecretsBundle {
            kek_refs: [("eu".into(), String::new())].into(),
            ..valid
        },
    ] {
        assert!(bad.validate().is_err());
    }

    let missing_owner = Deployment {
        settings: Settings {
            secrets_version: 1,
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };
    assert!(missing_owner.settings().is_err());

    let with_owner = Deployment {
        owner: "t1".into(),
        settings: Settings {
            secrets_version: 1,
            allowed_regions: vec!["eu".into(), "us".into()],
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };
    assert!(with_owner.settings().is_ok());

    for allowed_regions in [vec![String::new()], vec!["eu".into(), "eu".into()]] {
        let bad = Deployment {
            owner: "t1".into(),
            settings: Settings {
                allowed_regions,
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        assert!(bad.settings().is_err());
    }
}

#[tokio::test]
async fn multi_region_wrapping_survives_single_region_kms_outage() {
    let cluster = setup_cluster().await;
    let (eu, us, providers, eu_kek, us_kek) = setup_providers();
    let secrets = BTreeMap::from([("API_SECRET".into(), "super-secret-value".into())]);
    let region_keks = BTreeMap::from([("eu".into(), eu_kek), ("us".into(), us_kek)]);

    publish_worker_secrets(
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &secrets,
            region_keks: &region_keks,
            home_region: "eu",
            pinned: false,
        },
    )
    .await
    .unwrap();

    us.set_unavailable(true);
    let eu_resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    );
    let us_resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "us",
    );

    let resolved = eu_resolver.resolve("t1", "w1", 1, 0).await.unwrap();
    assert_eq!(
        resolved.get("API_SECRET").map(String::as_str),
        Some("super-secret-value")
    );
    assert_eq!(eu.unwrap_count(), 1);
    assert_eq!(us.unwrap_count(), 0);

    assert!(matches!(
        us_resolver.resolve("t1", "w1", 1, 0).await,
        Err(CryptoError::Unavailable(_))
    ));
}

#[tokio::test]
async fn crypto_enforced_pinning_and_unpinned_home_fallback() {
    let cluster = setup_cluster().await;
    let (eu, us, providers, eu_kek, _) = setup_providers();
    let eu_only = BTreeMap::from([("eu".into(), eu_kek)]);
    let secrets = BTreeMap::from([("TOKEN".into(), "eu-only-token".into())]);

    publish_worker_secrets(
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "pinned-w",
            version: 1,
            secrets: &secrets,
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    publish_worker_secrets(
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "unpinned-w",
            version: 1,
            secrets: &secrets,
            region_keks: &eu_only,
            home_region: "eu",
            pinned: false,
        },
    )
    .await
    .unwrap();

    let us_resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "us",
    );

    assert!(matches!(
        us_resolver.resolve("t1", "pinned-w", 1, 0).await,
        Err(CryptoError::RegionDenied { ref worker, ref region })
            if worker == "pinned-w" && region == "us"
    ));
    assert_eq!(us.unwrap_count(), 0);
    assert_eq!(eu.unwrap_count(), 0);

    let fallback = us_resolver.resolve("t1", "unpinned-w", 1, 0).await.unwrap();
    assert_eq!(
        fallback.get("TOKEN").map(String::as_str),
        Some("eu-only-token")
    );
    assert_eq!(eu.unwrap_count(), 1);
    assert_eq!(us.unwrap_count(), 0);
}

#[tokio::test]
async fn rotation_coexistence_no_plaintext_tamper_detection_and_cache_coalescing() {
    let cluster = setup_cluster().await;
    let (eu, _, providers, eu_kek, _) = setup_providers();
    let region_keks = BTreeMap::from([("eu".into(), eu_kek)]);
    let v1_secret = "plaintext-secret-alpha-12345";
    let v2_secret = "plaintext-secret-bravo-67890";

    publish_worker_secrets(
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), v1_secret.into())]),
            region_keks: &region_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();
    publish_worker_secrets(
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 2,
            secrets: &BTreeMap::from([("API_SECRET".into(), v2_secret.into())]),
            region_keks: &region_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    // Neither plaintext secret value nor plaintext DEK may appear in the stored protobuf bytes.
    let key_v1 = deploy::secrets_key("w1", 1).into_bytes();
    let raw_v1 = cluster
        .state
        .lock()
        .unwrap()
        .entries
        .get(&key_v1)
        .unwrap()
        .clone();
    assert!(
        !raw_v1
            .windows(v1_secret.len())
            .any(|w| w == v1_secret.as_bytes())
    );
    let bundle_v1 = WorkerSecretsBundle::decode(raw_v1.as_slice()).unwrap();
    let eu_provider = providers
        .resolve("eu", &KekRef::new("sim://eu/worker-kek").unwrap())
        .unwrap();
    let dek_v1 = eu_provider
        .unwrap(
            &KekRef::new(&bundle_v1.kek_refs["eu"]).unwrap(),
            &bedrock_lib::crypto::WrappedDek::new(bundle_v1.wrapped_deks["eu"].clone()).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        !raw_v1
            .windows(dek_v1.as_bytes().len())
            .any(|w| w == dek_v1.as_bytes())
    );
    eu.reset_counts();

    let metrics = Arc::new(CryptoMetrics::register(&cluster.admin, "c1", "eu1"));
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()).with_metrics(metrics.clone()));
    let resolver = Arc::new(
        WorkerSecretResolver::new(cluster.client.clone(), cache, providers, "eu")
            .with_metrics(metrics),
    );

    // Concurrent resolves for (w1, v1, eu) coalesce into 1 KMS unwrap.
    eu.set_latency(std::time::Duration::from_millis(20));
    let mut tasks = Vec::new();
    for _ in 0..6 {
        let r = resolver.clone();
        tasks.push(tokio::spawn(async move {
            r.resolve("t1", "w1", 1, 0).await.unwrap()
        }));
    }
    for task in tasks {
        let got = task.await.unwrap();
        assert_eq!(got.get("API_SECRET").map(String::as_str), Some(v1_secret));
    }
    assert_eq!(eu.unwrap_count(), 1);
    eu.set_latency(std::time::Duration::ZERO);

    // Both v1 and v2 coexist and resolve independently.
    let got_v1 = resolver.resolve("t1", "w1", 1, 0).await.unwrap();
    let got_v2 = resolver.resolve("t1", "w1", 2, 0).await.unwrap();
    assert_eq!(
        got_v1.get("API_SECRET").map(String::as_str),
        Some(v1_secret)
    );
    assert_eq!(
        got_v2.get("API_SECRET").map(String::as_str),
        Some(v2_secret)
    );
    assert_eq!(eu.unwrap_count(), 2);

    // Wrong tenant, wrong worker (bundle copied to another worker's key), and wrong version fail with Corruption.
    assert!(matches!(
        resolver.resolve("other-tenant", "w1", 1, 0).await,
        Err(CryptoError::Corruption(_))
    ));
    let other_worker_key = deploy::secrets_key("other-worker", 1).into_bytes();
    cluster
        .state
        .lock()
        .unwrap()
        .entries
        .insert(other_worker_key, bundle_v1.encode_to_vec());
    assert!(matches!(
        resolver.resolve("t1", "other-worker", 1, 0).await,
        Err(CryptoError::Corruption(_))
    ));
    assert!(matches!(
        resolver.resolve("t1", "w1", 99, 0).await,
        Err(CryptoError::NotFound(_))
    ));

    // Tampered ciphertext fails with Corruption and records crypto_aead_failures.
    let mut tampered = bundle_v1.clone();
    let last = tampered.ciphertext.len() - 1;
    tampered.ciphertext[last] ^= 0xff;
    cluster
        .state
        .lock()
        .unwrap()
        .entries
        .insert(key_v1.clone(), tampered.encode_to_vec());
    assert!(matches!(
        resolver.resolve("t1", "w1", 1, 0).await,
        Err(CryptoError::Corruption(_))
    ));
    let rendered = cluster.admin.render();
    assert!(rendered.contains("crypto_aead_failures"));

    // Identity-mismatched version stored under v1 key fails with Corruption.
    let mismatched_version = WorkerSecretsBundle {
        version: 2,
        ..bundle_v1
    };
    cluster
        .state
        .lock()
        .unwrap()
        .entries
        .insert(key_v1, mismatched_version.encode_to_vec());
    assert!(matches!(
        resolver.resolve("t1", "w1", 1, 0).await,
        Err(CryptoError::Corruption(_))
    ));
}
