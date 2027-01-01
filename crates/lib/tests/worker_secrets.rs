#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::aead::{self, Aad};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig, DekScope};
use bedrock_lib::crypto::directory::TenantKeyManager;
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::records::INFRASTRUCTURE_NAMESPACE;
use bedrock_lib::crypto::secrets::{
    ResolvedSecrets, SecretWriteRequest, WorkerSecretResolver, publish_worker_secrets,
};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, KeyState, KeyVersion};
use bedrock_lib::datasets::capabilities::{COMPUTE, QUICKSILVER};
use bedrock_lib::deploy::{self, Deployment, SecretMap, Settings, WorkerSecretsBundle};
use bedrock_lib::replication::pb;
use bedrock_lib::replication::writer::{Persistence, Writer};
use bedrock_lib::storage::sim::MemoryFactory;
use bedrock_lib::transport::Peers;
use bedrock_lib::volume;
use prost::Message;
use sha2::{Digest, Sha256};
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

#[derive(Default)]
struct StoreState {
    revision: u64,
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
    infra_revision: u64,
    infra_entries: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The next list finds the holder behind.
    list_behind: bool,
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
        let (revision, entries) = if req.namespace == INFRASTRUCTURE_NAMESPACE {
            (state.infra_revision, &state.infra_entries)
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
        let mut state = self.state.lock().unwrap();
        if std::mem::take(&mut state.list_behind) {
            return Err(Status::aborted("behind"));
        }
        let (revision, entries_map) = if req.namespace == INFRASTRUCTURE_NAMESPACE {
            (state.infra_revision, &state.infra_entries)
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

type CompetingBundle = (Vec<u8>, Vec<u8>);
type ConflictBudget = (Vec<u8>, usize);

#[derive(Clone)]
struct TestBulks {
    writer: Arc<Writer>,
    state: Arc<Mutex<StoreState>>,
    inject_lost_ack_once: Arc<AtomicBool>,
    lost_ack_count: Arc<AtomicUsize>,
    inject_competing_bundle_once: Arc<Mutex<Option<CompetingBundle>>>,
    conflict_count: Arc<AtomicUsize>,
    report_head: Arc<AtomicBool>,
    deploy_conflict_remaining: Arc<Mutex<Option<ConflictBudget>>>,
    fail_secret_deletes: Arc<AtomicBool>,
    allow_secret_deletes: Arc<Mutex<usize>>,
    secret_delete_sizes: Arc<Mutex<Vec<usize>>>,
}

fn encoded_len(key: &[u8], value: Option<&[u8]>) -> usize {
    let field = |len: usize| 1 + prost::length_delimiter_len(len) + len;
    let change = field(key.len()) + value.map_or(0, |v| field(v.len()));
    field(change)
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
        if namespace == INFRASTRUCTURE_NAMESPACE {
            let rev =
                Bulks::commit(&self.writer, dataset, namespace, changes.clone(), expected).await?;
            let mut state = self.state.lock().unwrap();
            state.infra_revision = rev;
            for (k, v) in changes {
                match v {
                    Some(val) => {
                        state.infra_entries.insert(k, val);
                    }
                    None => {
                        state.infra_entries.remove(&k);
                    }
                }
            }
            return Ok(rev);
        }
        assert_eq!(namespace, deploy::NAMESPACE);
        let is_secret_delete = !changes.is_empty()
            && changes
                .iter()
                .all(|(k, v)| k.starts_with(b"worker/w-del/secrets/") && v.is_none());
        if is_secret_delete && self.fail_secret_deletes.load(Ordering::SeqCst) {
            let mut allowed = self.allow_secret_deletes.lock().unwrap();
            if *allowed == 0 {
                return Err(cdn::Error::Unavailable("injected batch failure".into()));
            }
            *allowed -= 1;
        }
        let budget_hit = {
            let mut budget = self.deploy_conflict_remaining.lock().unwrap();
            if let Some((target, remaining)) = budget.as_mut()
                && *remaining > 0
                && changes.iter().any(|(k, _)| k == target)
            {
                *remaining -= 1;
                true
            } else {
                false
            }
        };
        if budget_hit {
            let rev = Bulks::commit(
                &self.writer,
                dataset,
                namespace,
                vec![(b"concurrent/sentinel".to_vec(), Some(b"1".to_vec()))],
                None,
            )
            .await?;
            let mut state = self.state.lock().unwrap();
            state.revision = rev;
            state
                .entries
                .insert(b"concurrent/sentinel".to_vec(), b"1".to_vec());
            drop(state);
            self.conflict_count.fetch_add(1, Ordering::SeqCst);
            return Err(cdn::Error::Conflict(rev));
        }
        let competing = self.inject_competing_bundle_once.lock().unwrap().take();
        if let Some((key, value)) = competing {
            let rev = Bulks::commit(
                &self.writer,
                dataset,
                namespace,
                vec![(key.clone(), Some(value.clone()))],
                None,
            )
            .await?;
            let mut state = self.state.lock().unwrap();
            state.revision = rev;
            state.entries.insert(key, value);
            drop(state);
            self.conflict_count.fetch_add(1, Ordering::SeqCst);
            return Err(cdn::Error::Conflict(rev));
        }
        let batch_bytes: usize = changes
            .iter()
            .map(|(k, v)| encoded_len(k, v.as_deref()))
            .sum();
        let rev =
            Bulks::commit(&self.writer, dataset, namespace, changes.clone(), expected).await?;
        if is_secret_delete {
            self.secret_delete_sizes.lock().unwrap().push(batch_bytes);
        }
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
        drop(state);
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
    admin: Arc<Admin>,
    relay_addr: String,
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
        vec![relay_addr.clone()],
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
        inject_lost_ack_once: Arc::new(AtomicBool::new(false)),
        lost_ack_count: Arc::new(AtomicUsize::new(0)),
        inject_competing_bundle_once: Arc::new(Mutex::new(None)),
        conflict_count: Arc::new(AtomicUsize::new(0)),
        report_head: Arc::new(AtomicBool::new(true)),
        deploy_conflict_remaining: Arc::new(Mutex::new(None)),
        fail_secret_deletes: Arc::new(AtomicBool::new(false)),
        allow_secret_deletes: Arc::new(Mutex::new(0)),
        secret_delete_sizes: Arc::new(Mutex::new(Vec::new())),
    };
    TestCluster {
        client,
        bulks,
        state,
        admin,
        relay_addr,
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
    assert_eq!(
        deploy::secrets_key("api", 3).unwrap(),
        b"worker/api/secrets/3"
    );
    assert!(deploy::secrets_key("", 1).is_err());
    assert!(deploy::secrets_key("a/b", 1).is_err());
    assert!(deploy::secrets_key("api", 0).is_err());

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
        &cluster.client,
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
        &cluster.client,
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
        &cluster.client,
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
        &cluster.client,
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
        &cluster.client,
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
    let key_v1 = deploy::secrets_key("w1", 1).unwrap();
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
    let other_worker_key = deploy::secrets_key("other-worker", 1).unwrap();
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

fn aead_failure_count(admin: &Admin) -> u64 {
    admin
        .render()
        .lines()
        .filter(|line| line.starts_with("bedrock_crypto_aead_failures_total{"))
        .filter_map(|line| line.rsplit_once(' ')?.1.parse::<u64>().ok())
        .sum()
}

fn hex_prefix_16(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

#[tokio::test]
async fn tampered_pinned_flag_rejected_by_aead_and_increments_metric() {
    let cluster = setup_cluster().await;
    let (_, _, providers, eu_kek, _) = setup_providers();
    let eu_only = BTreeMap::from([("eu".into(), eu_kek)]);
    let secrets = BTreeMap::from([("TOKEN".into(), "eu-only-secret".into())]);

    publish_worker_secrets(
        &cluster.client,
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

    let metrics = Arc::new(CryptoMetrics::register(&cluster.admin, "c1", "us1"));
    let us_resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "us",
    )
    .with_metrics(metrics.clone());
    let eu_resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    )
    .with_metrics(metrics);

    assert!(matches!(
        us_resolver.resolve("t1", "pinned-w", 1, 0).await,
        Err(CryptoError::RegionDenied { .. })
    ));
    assert_eq!(aead_failure_count(&cluster.admin), 0);

    // Flip `bundle.pinned` from `true` to `false` in storage to attempt a pinning bypass.
    let key = deploy::secrets_key("pinned-w", 1).unwrap();
    let raw = cluster
        .state
        .lock()
        .unwrap()
        .entries
        .get(&key)
        .unwrap()
        .clone();
    let mut tampered = WorkerSecretsBundle::decode(raw.as_slice()).unwrap();
    assert!(tampered.pinned);
    tampered.pinned = false;
    cluster
        .state
        .lock()
        .unwrap()
        .entries
        .insert(key, tampered.encode_to_vec());

    assert!(matches!(
        us_resolver.resolve("t1", "pinned-w", 1, 0).await,
        Err(CryptoError::Corruption(_))
    ));
    assert_eq!(aead_failure_count(&cluster.admin), 1);

    assert!(matches!(
        eu_resolver.resolve("t1", "pinned-w", 1, 0).await,
        Err(CryptoError::Corruption(_))
    ));
    assert_eq!(aead_failure_count(&cluster.admin), 2);
}

#[tokio::test]
async fn shared_dek_cache_isolates_tenant_and_worker_secret_scopes_and_busts_on_wrapped_change() {
    let cluster = setup_cluster().await;
    let (eu, _, providers, eu_kek, _) = setup_providers();
    let eu_only = BTreeMap::from([("eu".into(), eu_kek.clone())]);

    let bundle = publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "real-worker-secret".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();
    eu.reset_counts();

    let wrapped_fp = hex_prefix_16(&bundle.wrapped_deks["eu"]);
    let colliding_tenant = format!("worker:2:t1:2:w1:1:{wrapped_fp}");
    let shared_cache = Arc::new(DekCache::new(DekCacheConfig::default()));

    // Populate DekScope::Tenant with the exact formatted tenant key used by WorkerSecretResolver.
    let decoy = shared_cache
        .get_or_load_scoped(
            DekScope::Tenant,
            &colliding_tenant,
            "eu",
            KeyVersion::first(),
            "sim-eu",
            || async { Ok(Dek::from_bytes([0xaa; 32])) },
        )
        .await
        .unwrap();
    assert_eq!(decoy.as_bytes(), &[0xaa; 32]);

    let resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        shared_cache.clone(),
        providers.clone(),
        "eu",
    );
    let resolved = resolver.resolve("t1", "w1", 1, 0).await.unwrap();
    assert_eq!(
        resolved.get("API_SECRET").map(String::as_str),
        Some("real-worker-secret")
    );
    assert_eq!(eu.unwrap_count(), 1);

    // The DekScope::Tenant entry must remain untouched and distinct.
    let still_decoy = shared_cache
        .get_or_load_scoped(
            DekScope::Tenant,
            &colliding_tenant,
            "eu",
            KeyVersion::first(),
            "sim-eu",
            || async { panic!("Tenant scope entry must still hit cache") },
        )
        .await
        .unwrap();
    assert_eq!(still_decoy.as_bytes(), &[0xaa; 32]);

    // If storage ever replaces the bundle with a new wrapped DEK, the fingerprint busts the cache.
    let replacement_dek = Dek::generate();
    let replacement_derived = aead::derive_subkey(&replacement_dek, "worker-secret", "w1");
    let replacement_plain = SecretMap {
        entries: BTreeMap::from([("API_SECRET".into(), "replaced-worker-secret".into())]),
    }
    .encode_to_vec();
    let replacement_ct = aead::encrypt(
        &replacement_derived,
        KeyVersion::first(),
        &Aad::worker_secret("t1", "w1", 1, "eu", true),
        &replacement_plain,
    )
    .unwrap();
    let replacement_wrapped = eu.wrap(&eu_kek, &replacement_dek).await.unwrap();
    let replacement_bundle = WorkerSecretsBundle {
        ciphertext: replacement_ct,
        wrapped_deks: BTreeMap::from([("eu".into(), replacement_wrapped.into_bytes())]),
        ..bundle
    };
    let key = deploy::secrets_key("w1", 1).unwrap();
    cluster
        .state
        .lock()
        .unwrap()
        .entries
        .insert(key, replacement_bundle.encode_to_vec());

    let updated = resolver.resolve("t1", "w1", 1, 0).await.unwrap();
    assert_eq!(
        updated.get("API_SECRET").map(String::as_str),
        Some("replaced-worker-secret")
    );
    assert_eq!(eu.unwrap_count(), 2);
}

#[tokio::test]
async fn publish_rejects_duplicate_version_overwrite() {
    let cluster = setup_cluster().await;
    let (_, _, providers, eu_kek, _) = setup_providers();
    let eu_only = BTreeMap::from([("eu".into(), eu_kek)]);

    publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "immutable-v1".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let dup = publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "overwritten-v1".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await;
    assert!(matches!(
        dup,
        Err(CryptoError::InvalidInput(ref msg)) if msg.contains("already exists")
    ));

    // Version 2 for the same worker and version 1 for another worker still succeed.
    publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 2,
            secrets: &BTreeMap::from([("API_SECRET".into(), "immutable-v2".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();
    publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w2",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "other-worker-v1".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    );
    let got = resolver.resolve("t1", "w1", 1, 0).await.unwrap();
    assert_eq!(
        got.get("API_SECRET").map(String::as_str),
        Some("immutable-v1")
    );
}

#[tokio::test]
async fn unpinned_home_region_check_kek_redaction_missing_provider_and_debug_redaction() {
    let cluster = setup_cluster().await;
    let (_, us, providers, eu_kek, us_kek) = setup_providers();
    let secrets = BTreeMap::from([("API_SECRET".into(), "top-secret-value".into())]);

    // Unpinned bundle missing home_region in region_keks is rejected.
    let missing_home = publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w-unpinned",
            version: 1,
            secrets: &secrets,
            region_keks: &BTreeMap::from([("us".into(), us_kek.clone())]),
            home_region: "eu",
            pinned: false,
        },
    )
    .await;
    assert!(matches!(missing_home, Err(CryptoError::InvalidInput(_))));

    // Region mismatch in publish_worker_secrets redacts kek_ref to worker_id.
    let mismatched_ref = KekRef::new("sim://us/private-kek-name-123").unwrap();
    let pub_mismatch = publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w-mismatch",
            version: 1,
            secrets: &secrets,
            region_keks: &BTreeMap::from([("eu".into(), mismatched_ref)]),
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        pub_mismatch,
        CryptoError::RegionDenied { ref worker, ref region }
            if worker == "w-mismatch" && region == "eu"
    ));
    assert!(!pub_mismatch.to_string().contains("private-kek-name-123"));

    // Publish valid EU bundle, then test missing regional provider -> CryptoError::Unavailable.
    let eu_only = BTreeMap::from([("eu".into(), eu_kek)]);
    let bundle = publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w-eu",
            version: 1,
            secrets: &secrets,
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let us_only_providers =
        Arc::new(RegionKeyProviders::new().with_region("us", us as Arc<dyn KeyProvider>));
    let missing_provider_resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        us_only_providers,
        "eu",
    );
    assert!(matches!(
        missing_provider_resolver.resolve("t1", "w-eu", 1, 0).await,
        Err(CryptoError::Unavailable(_))
    ));

    // Region mismatch in stored bundle during resolve also redacts kek_ref to worker_id.
    let mut bad_kek_bundle = bundle;
    bad_kek_bundle
        .kek_refs
        .insert("eu".into(), "sim://us/stored-private-kek-456".into());
    let key = deploy::secrets_key("w-eu", 1).unwrap();
    cluster
        .state
        .lock()
        .unwrap()
        .entries
        .insert(key, bad_kek_bundle.encode_to_vec());
    let eu_resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    );
    let resolve_mismatch = eu_resolver.resolve("t1", "w-eu", 1, 0).await.unwrap_err();
    assert!(matches!(
        resolve_mismatch,
        CryptoError::RegionDenied { ref worker, ref region }
            if worker == "w-eu" && region == "eu"
    ));
    assert!(
        !resolve_mismatch
            .to_string()
            .contains("stored-private-kek-456")
    );

    // ResolvedSecrets Debug output redacts both keys and values.
    let resolved = ResolvedSecrets::new(BTreeMap::from([(
        "TOP_SECRET_KEY".into(),
        "top-secret-value".into(),
    )]));
    let debug = format!("{resolved:?}");
    assert_eq!(debug, "ResolvedSecrets([REDACTED])");
    assert!(!debug.contains("TOP_SECRET_KEY"));
    assert!(!debug.contains("top-secret-value"));
}

#[tokio::test]
async fn publish_lost_ack_retry_is_idempotent_and_competing_bundle_is_rejected() {
    let cluster = setup_cluster().await;
    let (eu, _, providers, eu_kek, _) = setup_providers();
    let eu_only = BTreeMap::from([("eu".into(), eu_kek.clone())]);

    // 1. Exact-match idempotent retry: commit lands, ack is lost, retry hits Conflict and observes
    // its own encoded bundle -> returns Ok(prepared_bundle) without re-wrapping or failing.
    cluster
        .bulks
        .inject_lost_ack_once
        .store(true, Ordering::SeqCst);
    let published = publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w-lost-ack",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "idempotent-secret".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(cluster.bulks.lost_ack_count.load(Ordering::SeqCst), 1);
    assert_eq!(eu.wrap_count(), 1);

    let lost_ack_key = deploy::secrets_key("w-lost-ack", 1).unwrap();
    let stored = cluster
        .state
        .lock()
        .unwrap()
        .entries
        .get(&lost_ack_key)
        .unwrap()
        .clone();
    assert_eq!(stored, published.encode_to_vec());

    let resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    );
    let resolved = resolver.resolve("t1", "w-lost-ack", 1, 0).await.unwrap();
    assert_eq!(
        resolved.get("API_SECRET").map(String::as_str),
        Some("idempotent-secret")
    );

    // 2. Differing bundle at the same version (concurrent writer wins the slot before our commit)
    // is still rejected with CryptoError::InvalidInput and leaves the winning bundle intact.
    let competing_dek = Dek::generate();
    let competing_derived = aead::derive_subkey(&competing_dek, "worker-secret", "w-race");
    let competing_plain = SecretMap {
        entries: BTreeMap::from([("API_SECRET".into(), "winner-secret".into())]),
    }
    .encode_to_vec();
    let competing_ct = aead::encrypt(
        &competing_derived,
        KeyVersion::first(),
        &Aad::worker_secret("t1", "w-race", 1, "eu", true),
        &competing_plain,
    )
    .unwrap();
    let competing_wrapped = eu.wrap(&eu_kek, &competing_dek).await.unwrap();
    let competing_bundle = WorkerSecretsBundle {
        tenant_id: "t1".into(),
        worker_id: "w-race".into(),
        version: 1,
        ciphertext: competing_ct,
        wrapped_deks: BTreeMap::from([("eu".into(), competing_wrapped.into_bytes())]),
        kek_refs: BTreeMap::from([("eu".into(), eu_kek.as_str().to_owned())]),
        home_region: "eu".into(),
        pinned: true,
        created_at_ms: 1,
    };
    let race_key = deploy::secrets_key("w-race", 1).unwrap();
    *cluster.bulks.inject_competing_bundle_once.lock().unwrap() =
        Some((race_key, competing_bundle.encode_to_vec()));

    let err = publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w-race",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "loser-secret".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(cluster.bulks.conflict_count.load(Ordering::SeqCst), 1);
    assert!(matches!(
        err,
        CryptoError::InvalidInput(ref msg) if msg.contains("already exists")
    ));

    let winner = resolver.resolve("t1", "w-race", 1, 0).await.unwrap();
    assert_eq!(
        winner.get("API_SECRET").map(String::as_str),
        Some("winner-secret")
    );
}

#[tokio::test]
async fn rotate_kek_rewraps_worker_secrets_bundles() {
    let cluster = setup_cluster().await;
    let eu = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(RegionKeyProviders::new().with_region("eu", eu.clone() as Arc<dyn KeyProvider>));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek1 = KekRef::new("sim://eu/kek-1").unwrap();
    let kek2 = KekRef::new("sim://eu/kek-2").unwrap();

    manager
        .provision("t1", "eu", &kek1, eu.as_ref())
        .await
        .unwrap();
    let eu_only = BTreeMap::from([("eu".into(), kek1.clone())]);
    publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w-rot",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "survives-kek-rotation".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    manager
        .rotate_kek("t1", "eu", &kek2, &providers)
        .await
        .unwrap();
    // Retiring kek-1 proves both the tenant key and Worker secret bundle moved to kek-2.
    eu.destroy_kek(&kek1);

    let resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    );
    let resolved = resolver.resolve("t1", "w-rot", 1, 0).await.unwrap();
    assert_eq!(
        resolved.get("API_SECRET").map(String::as_str),
        Some("survives-kek-rotation")
    );
}

#[tokio::test]
async fn revoked_tenant_refuses_cold_worker_resolve_and_publish() {
    let cluster = setup_cluster().await;
    let eu = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(RegionKeyProviders::new().with_region("eu", eu.clone() as Arc<dyn KeyProvider>));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://eu/kek-rev").unwrap();

    manager
        .provision("t-rev", "eu", &kek, eu.as_ref())
        .await
        .unwrap();
    let eu_only = BTreeMap::from([("eu".into(), kek)]);
    publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t-rev",
            worker_id: "w-rev",
            version: 1,
            secrets: &BTreeMap::from([("TOKEN".into(), "must-stop".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        cache.clone(),
        providers.clone(),
        "eu",
    );
    // Warm the Worker secret DEK cache first, then confirm evict_tenant_region clears it too.
    assert_eq!(
        resolver
            .resolve("t-rev", "w-rev", 1, 0)
            .await
            .unwrap()
            .get("TOKEN")
            .map(String::as_str),
        Some("must-stop")
    );
    assert!(!cache.is_empty());
    cache.evict_tenant_region("t-rev", "eu");
    assert!(cache.is_empty());

    let revoked = manager.revoke("t-rev", "eu").await.unwrap();
    assert_eq!(revoked.key_state().unwrap(), KeyState::Revoked);

    // Both cold resolve and new publish must fail closed with CryptoError::Revoked.
    assert!(matches!(
        resolver.resolve("t-rev", "w-rev", 1, 0).await,
        Err(CryptoError::Revoked { ref tenant, ref region })
            if tenant == "t-rev" && region == "eu"
    ));
    assert!(matches!(
        publish_worker_secrets(
            &cluster.client,
            &cluster.bulks,
            &providers,
            SecretWriteRequest {
                tenant_id: "t-rev",
                worker_id: "w-rev",
                version: 2,
                secrets: &BTreeMap::from([("TOKEN".into(), "new-secret".into())]),
                region_keks: &eu_only,
                home_region: "eu",
                pinned: true,
            },
        )
        .await,
        Err(CryptoError::Revoked { ref tenant, ref region })
            if tenant == "t-rev" && region == "eu"
    ));
}

struct StaleEmptyListHolder {
    state: Arc<Mutex<StoreState>>,
    stale_list_sent: Arc<AtomicBool>,
}

#[tonic::async_trait]
impl pb::reads_server::Reads for StaleEmptyListHolder {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        let (revision, entries) = if req.namespace == INFRASTRUCTURE_NAMESPACE {
            (state.infra_revision, &state.infra_entries)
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
        if req.namespace == deploy::NAMESPACE
            && (req.min_revision == 0 || !self.stale_list_sent.swap(true, Ordering::SeqCst))
        {
            return Ok(Response::new(pb::ListReply {
                revision: 0,
                entries: Vec::new(),
                more: false,
            }));
        }
        let state = self.state.lock().unwrap();
        let (revision, entries_map) = if req.namespace == INFRASTRUCTURE_NAMESPACE {
            (state.infra_revision, &state.infra_entries)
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

#[tokio::test]
async fn rotate_kek_rejects_stale_empty_deploy_list_and_discovers_bundles() {
    let cluster = setup_cluster().await;
    let eu = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(RegionKeyProviders::new().with_region("eu", eu.clone() as Arc<dyn KeyProvider>));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek1 = KekRef::new("sim://eu/kek-1").unwrap();
    let kek2 = KekRef::new("sim://eu/kek-2").unwrap();
    let kek3 = KekRef::new("sim://eu/kek-3").unwrap();

    manager
        .provision("t1", "eu", &kek1, eu.as_ref())
        .await
        .unwrap();
    let eu_only = BTreeMap::from([("eu".into(), kek1)]);
    publish_worker_secrets(
        &cluster.client,
        &cluster.bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w-stale",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "survives-stale-empty-list".into())]),
            region_keks: &eu_only,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let stale_list_sent = Arc::new(AtomicBool::new(false));
    let holder_addr = serve(tonic::transport::Server::builder().add_service(
        pb::reads_server::ReadsServer::new(StaleEmptyListHolder {
            state: cluster.state.clone(),
            stale_list_sent: stale_list_sent.clone(),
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
    let lag_client = Arc::new(Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        vec![relay_addr],
        String::new(),
    ));
    let lag_manager = TenantKeyManager::new(lag_client, cluster.bulks.clone());

    // First with authoritative head() available.
    lag_manager
        .rotate_kek("t1", "eu", &kek2, &providers)
        .await
        .unwrap();
    assert!(stale_list_sent.load(Ordering::SeqCst));

    // Then with head() unavailable, so authoritative_deploy_head probes deploy::NAMESPACE.
    stale_list_sent.store(false, Ordering::SeqCst);
    cluster.bulks.report_head.store(false, Ordering::SeqCst);
    lag_manager
        .rotate_kek("t1", "eu", &kek3, &providers)
        .await
        .unwrap();
    assert!(stale_list_sent.load(Ordering::SeqCst));

    eu.destroy_kek(&eu_only["eu"]);
    eu.destroy_kek(&kek2);
    let resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    );
    let resolved = resolver.resolve("t1", "w-stale", 1, 0).await.unwrap();
    assert_eq!(
        resolved.get("API_SECRET").map(String::as_str),
        Some("survives-stale-empty-list")
    );
}

#[tokio::test]
async fn rotate_kek_bundle_conflict_budget_succeeds_at_15_and_fails_at_16() {
    let cluster = setup_cluster().await;
    let eu = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(RegionKeyProviders::new().with_region("eu", eu.clone() as Arc<dyn KeyProvider>));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek1 = KekRef::new("sim://eu/kek-1").unwrap();
    let kek2 = KekRef::new("sim://eu/kek-2").unwrap();
    let kek3 = KekRef::new("sim://eu/kek-3").unwrap();

    manager
        .provision("t1", "eu", &kek1, eu.as_ref())
        .await
        .unwrap();
    let eu_only = BTreeMap::from([("eu".into(), kek1.clone())]);
    for (worker_id, secret) in [("w-a", "alpha"), ("w-b", "beta")] {
        publish_worker_secrets(
            &cluster.client,
            &cluster.bulks,
            &providers,
            SecretWriteRequest {
                tenant_id: "t1",
                worker_id,
                version: 1,
                secrets: &BTreeMap::from([("S".into(), secret.into())]),
                region_keks: &eu_only,
                home_region: "eu",
                pinned: true,
            },
        )
        .await
        .unwrap();
    }

    let key_a = deploy::secrets_key("w-a", 1).unwrap();
    let key_b = deploy::secrets_key("w-b", 1).unwrap();
    let bundle_kek = |key: &[u8]| {
        let raw = cluster.state.lock().unwrap().entries[key].clone();
        WorkerSecretsBundle::decode(raw.as_slice())
            .unwrap()
            .kek_refs["eu"]
            .clone()
    };

    *cluster.bulks.deploy_conflict_remaining.lock().unwrap() = Some((key_b.clone(), 15));
    manager
        .rotate_kek("t1", "eu", &kek2, &providers)
        .await
        .unwrap();
    assert_eq!(bundle_kek(&key_a), kek2.as_str());
    assert_eq!(bundle_kek(&key_b), kek2.as_str());

    *cluster.bulks.deploy_conflict_remaining.lock().unwrap() = Some((key_b.clone(), 16));
    let err = manager
        .rotate_kek("t1", "eu", &kek3, &providers)
        .await
        .unwrap_err();
    assert!(
        matches!(err, CryptoError::Unavailable(_)),
        "expected Unavailable after 16 conflicts, got {err:?}"
    );
    assert_eq!(bundle_kek(&key_a), kek3.as_str());
    assert_eq!(bundle_kek(&key_b), kek2.as_str());

    // Retrying finishes the remaining bundle and lets old KEKs be retired.
    manager
        .rotate_kek("t1", "eu", &kek3, &providers)
        .await
        .unwrap();
    eu.destroy_kek(&kek1);
    eu.destroy_kek(&kek2);
    let resolver = WorkerSecretResolver::new(
        cluster.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    );
    assert_eq!(
        resolver.resolve("t1", "w-a", 1, 0).await.unwrap()["S"],
        "alpha"
    );
    assert_eq!(
        resolver.resolve("t1", "w-b", 1, 0).await.unwrap()["S"],
        "beta"
    );
}

#[tokio::test]
async fn delete_worker_batches_secret_tombstones_and_resumes_on_retry() {
    let cluster = setup_cluster().await;
    let eu = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(RegionKeyProviders::new().with_region("eu", eu.clone() as Arc<dyn KeyProvider>));
    let manager = TenantKeyManager::new(cluster.client.clone(), cluster.bulks.clone());
    let kek = KekRef::new("sim://eu/kek-del").unwrap();

    manager
        .provision("t1", "eu", &kek, eu.as_ref())
        .await
        .unwrap();
    let eu_only = BTreeMap::from([("eu".into(), kek)]);
    for version in 1..=4 {
        publish_worker_secrets(
            &cluster.client,
            &cluster.bulks,
            &providers,
            SecretWriteRequest {
                tenant_id: "t1",
                worker_id: "w-del",
                version,
                secrets: &BTreeMap::from([("K".into(), format!("v{version}"))]),
                region_keks: &eu_only,
                home_region: "eu",
                pinned: true,
            },
        )
        .await
        .unwrap();
    }

    let admin = Admin::new();
    let deployer = deploy::Deployer {
        client: Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![cluster.relay_addr.clone()],
            String::new(),
        ),
        publisher: cdn::Publisher {
            origin: Arc::new(cdn::S3::new(
                Arc::new(object_store::memory::InMemory::new()),
                None,
            )),
            bulks: Arc::new(cluster.bulks.clone()),
            bulk_max_bytes: 60,
        },
    };

    *cluster.bulks.allow_secret_deletes.lock().unwrap() = 1;
    cluster
        .bulks
        .fail_secret_deletes
        .store(true, Ordering::SeqCst);
    let err = deployer.delete_worker("w-del").await.unwrap_err();
    assert!(
        matches!(err, cdn::Error::Unavailable(_)),
        "expected Unavailable on failed second batch, got {err:?}"
    );
    let present = |version: u64| {
        let key = deploy::secrets_key("w-del", version).unwrap();
        cluster.state.lock().unwrap().entries.contains_key(&key)
    };
    assert!(!present(1));
    assert!(!present(2));
    assert!(present(3));
    assert!(present(4));

    cluster
        .bulks
        .fail_secret_deletes
        .store(false, Ordering::SeqCst);
    // The only holder has not applied the delete's first commit when the bundles are listed.
    cluster.state.lock().unwrap().list_behind = true;
    deployer.delete_worker("w-del").await.unwrap();
    for version in 1..=4 {
        assert!(!present(version), "secret version {version} must be gone");
    }
    let sizes = cluster.bulks.secret_delete_sizes.lock().unwrap().clone();
    assert!(sizes.len() >= 2, "expected multiple batches, got {sizes:?}");
    assert!(
        sizes.iter().all(|&size| size <= 60),
        "tombstone batch exceeded 60-byte cap: {sizes:?}"
    );
}

/// A Compute host on which every start succeeds, during which `replace` becomes the Worker's secret bundle.
struct TestStarter {
    bulks: TestBulks,
    replace: Arc<Mutex<Option<WorkerSecretsBundle>>>,
}

#[tonic::async_trait]
impl volume::workers_server::Workers for TestStarter {
    async fn invoke(
        &self,
        _: Request<volume::WorkerRequest>,
    ) -> Result<Response<volume::WorkerReply>, Status> {
        Err(Status::unimplemented("starts only"))
    }

    async fn start(
        &self,
        _: Request<volume::StartRequest>,
    ) -> Result<Response<volume::StartReply>, Status> {
        let replace = self.replace.lock().unwrap().take();
        if let Some(bundle) = replace {
            commit_bundle(&self.bulks, &bundle).await;
        }
        Ok(Response::new(volume::StartReply::default()))
    }
}

async fn commit_bundle(bulks: &TestBulks, bundle: &WorkerSecretsBundle) {
    let key = deploy::secrets_key(&bundle.worker_id, bundle.version).unwrap();
    let changes = vec![(key, Some(bundle.encode_to_vec()))];
    bulks
        .commit(QUICKSILVER, deploy::NAMESPACE, changes, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn activation_refuses_secrets_replaced_since_the_start_but_not_rewrapped_ones() {
    let cluster = setup_cluster().await;
    let replace = Arc::new(Mutex::new(None));
    let compute = serve(tonic::transport::Server::builder().add_service(
        volume::workers_server::WorkersServer::new(TestStarter {
            bulks: cluster.bulks.clone(),
            replace: replace.clone(),
        }),
    ))
    .await;
    let holder = serve(tonic::transport::Server::builder().add_service(
        pb::reads_server::ReadsServer::new(TestHolder {
            state: cluster.state.clone(),
        }),
    ))
    .await;
    let mut table = routes_reply(&holder);
    let member = pb::Member {
        node_id: "compute-1".into(),
        service: COMPUTE.into(),
        cell: "c1".into(),
        address: compute,
        datasets: vec![COMPUTE.into()],
        ..Default::default()
    };
    table.entries.push(pb::StateEntry {
        key: b"compute-1".to_vec(),
        value: member.encode_to_vec(),
    });
    let relay = serve(
        tonic::transport::Server::builder()
            .add_service(pb::relay_server::RelayServer::new(TestRelay { table })),
    )
    .await;
    let admin = Admin::new();
    let deployer = deploy::Deployer {
        client: Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![relay],
            String::new(),
        ),
        publisher: cdn::Publisher {
            origin: Arc::new(cdn::S3::new(
                Arc::new(object_store::memory::InMemory::new()),
                None,
            )),
            bulks: Arc::new(cluster.bulks.clone()),
            bulk_max_bytes: 1 << 20,
        },
    };

    let bundle = WorkerSecretsBundle {
        tenant_id: "t1".into(),
        worker_id: "w1".into(),
        version: 1,
        ciphertext: vec![1; 40],
        wrapped_deks: BTreeMap::from([("eu".into(), vec![2])]),
        kek_refs: BTreeMap::from([("eu".into(), "sim://eu/kek".into())]),
        home_region: "eu".into(),
        pinned: false,
        created_at_ms: 1,
    };
    commit_bundle(&cluster.bulks, &bundle).await;
    let deployment = Deployment {
        worker_id: "w1".into(),
        state: deploy::State::Live as i32,
        owner: "t1".into(),
        bundle: vec![7; 32],
        settings: Settings {
            secrets_version: 1,
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };
    let record = vec![(
        deploy::deployment_key("d1").unwrap(),
        Some(deployment.encode_to_vec()),
    )];
    cluster
        .bulks
        .commit(QUICKSILVER, deploy::NAMESPACE, record, None)
        .await
        .unwrap();
    let active = || {
        let state = cluster.state.lock().unwrap();
        state
            .entries
            .get(&deploy::active_key("w1").unwrap())
            .cloned()
    };

    // `delete_worker` and another publish of the same version, while the Worker starts.
    let replaced = WorkerSecretsBundle {
        ciphertext: vec![3; 40],
        ..bundle
    };
    *replace.lock().unwrap() = Some(replaced.clone());
    let refused = deployer.activate("w1", "d1").await;
    assert!(
        matches!(&refused, Err(cdn::Error::Unavailable(reason)) if reason.contains("were replaced")),
        "{refused:?}"
    );
    assert_eq!(active(), None);

    // A KEK re-wrap keeps the ciphertext.
    let rewrapped = WorkerSecretsBundle {
        wrapped_deks: BTreeMap::from([("eu".into(), vec![4])]),
        ..replaced
    };
    *replace.lock().unwrap() = Some(rewrapped);
    deployer.activate("w1", "d1").await.unwrap();
    assert!(replace.lock().unwrap().is_none());
    assert_eq!(active(), Some(b"d1".to_vec()));
}

#[tokio::test]
async fn deploy_preflight_accounts_for_cron_arming_and_owner_bulk_together() {
    let cluster = setup_cluster().await;
    let region = format!("eu-{}", "r".repeat(29));
    let topology = bedrock_lib::actors::Topology {
        format_version: bedrock_lib::actors::FORMAT_VERSION,
        region: region.clone(),
        version: 1,
        dcs: vec![bedrock_lib::actors::Dc {
            name: "dc1".into(),
            cells: vec!["c1".into()],
        }],
        ..Default::default()
    };
    cluster.state.lock().unwrap().infra_entries.insert(
        bedrock_lib::actors::topology_key(&region),
        topology.encode_to_vec(),
    );

    let bundle = cdn::File::new(
        None,
        "application/javascript",
        b"export default {};".to_vec(),
    );
    let record = Deployment {
        worker_id: "w".into(),
        owner: "t".into(),
        settings: Settings {
            crons: vec!["* * * * *".into()],
            cron_region: region.clone(),
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };

    let sample_id = format!("{region}_{}", "a".repeat(26));
    let cron_key = deploy::cron_key(&record.worker_id).unwrap();
    let owner_key = deploy::cron_owner_key(&sample_id).unwrap();
    let arming_val = format!("{}{sample_id}", deploy::ARMING).into_bytes();
    let arming_bulk = encoded_len(&cron_key, Some(&arming_val))
        + encoded_len(&owner_key, Some(record.owner.as_bytes()));
    let largest_record = Deployment {
        bundle: bundle.sha256.0.to_vec(),
        assets: cdn::Hash::of(&[]).0.to_vec(),
        cdn_revision: u64::MAX,
        state: deploy::State::Deleted as i32,
        ..record.clone()
    };
    let record_size = encoded_len(
        &deploy::deployment_key("d").unwrap(),
        Some(&largest_record.encode_to_vec()),
    );
    let activation_size = encoded_len(&deploy::active_key(&record.worker_id).unwrap(), Some(b"d"))
        + encoded_len(&cron_key, Some(sample_id.as_bytes()));
    assert!(
        arming_bulk > record_size && arming_bulk > activation_size,
        "test setup requires arming_bulk ({arming_bulk}) > record ({record_size}) and activation ({activation_size})"
    );

    let admin = Admin::new();
    let deployer = deploy::Deployer {
        client: Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![cluster.relay_addr.clone()],
            String::new(),
        ),
        publisher: cdn::Publisher {
            origin: Arc::new(cdn::S3::new(
                Arc::new(object_store::memory::InMemory::new()),
                None,
            )),
            bulks: Arc::new(cluster.bulks.clone()),
            bulk_max_bytes: arming_bulk - 1,
        },
    };
    let files = [bundle];
    let err = deployer
        .deploy(deploy::Deploy {
            deployment_id: "d",
            record,
            files: &files,
            wait: None,
            activate: true,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(&err, cdn::Error::Invalid(reason) if reason.contains("bulk cap")),
        "expected bulk cap error, got {err:?}"
    );
    assert!(
        cluster.state.lock().unwrap().entries.is_empty(),
        "preflight must reject before writing a pending deployment record"
    );
}
