//! #231 / E-07: deterministic simulation tests covering Track Q per-tenant envelope encryption.
//!
//! Scenarios:
//! 1. Blind storage opacity for SQLite DO/D1 pages and KV values on Volume (keys remain plaintext for LIST).
//! 2. Parallel wake & single KMS unwrap coalescing (5 actors -> 1 unwrap).
//! 3. KMS outage fail-closed & clean recovery for actors and Workers.
//! 4. KEK rotation (without rewriting Volume ciphertext) and DEK rotation (v1 read + v2 write).
//! 5. Immediate key revocation (< 1 s simulated time) via `spawn_revocation_watch`.
//! 6. Crypto-enforced regional Worker pinning (`eu` allowed, `us` denied, zero key material in JS env).
//! 7. Tampered ciphertext detection across SQLite pages, KV values, and `WorkerSecretsBundle`.
//! 8. Low-cardinality Prometheus `/metrics` audit across all 5 `bedrock_crypto_*` metrics.
//! 9. Deterministic seed replay with `Runtime::with_seed_and_config(231, ...)`.
#![cfg(madsim)]

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::crypto::{
    ActorCrypto, ActorTenant, ActorTenantResolver, QuicksilverTenantResolver,
};
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::storage::{SIZE_KEY, Storage};
use bedrock_compute::actors::volume::{self, Host, Slot};
use bedrock_compute::builtin::kv_handler;
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, Instance, RustExecutor};
use bedrock_compute::sandbox::test::TestSandbox;
use bedrock_compute::sandbox::{SandboxExecutor, Services};
use bedrock_lib::actors::{self, ActorId, ActorNamespace, Dc, Kind, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes, Hash};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::aead::{MAGIC, peek_key_version};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::directory::{TenantKeyManager, TenantKeyResolver};
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::secrets::{
    SecretWriteRequest, WorkerSecretResolver, publish_worker_secrets,
};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::deploy::{self, Deployment, Settings, State as DeployState, WorkerSecretsBundle};
use bedrock_lib::kv;
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::replication::pb as rep_pb;
use bedrock_lib::storage::sim::SimEngine;
use bedrock_lib::storage::{KeyRange, StorageEngine, WriteBatch, WriteOp};
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use bedrock_lib::volume::volume_server::VolumeServer;
use bedrock_sim::harness;
use bedrock_volume::serve::Service;
use bedrock_volume::store::{Actor as StoreActor, Store, prefix_len};
use futures_util::Stream;
use futures_util::future::join_all;
use madsim::Config;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use prost::bytes::Bytes;
use tokio::time::sleep;
use tonic::{Code, Request, Response, Status, Streaming};

const QS_IP: &str = "10.0.231.2";
const SLOT_IPS: [&str; 3] = ["10.0.231.11", "10.0.231.12", "10.0.231.13"];
const CELLS: [&str; 3] = ["eu-1a", "eu-1b", "eu-1c"];
const COMPUTE_EU_IP: &str = "10.0.231.51";
const COMPUTE_US_IP: &str = "10.0.231.52";
const WORKER_CODE: &[u8] = b"encryption-sim-worker";

type Frames = Pin<Box<dyn Stream<Item = Result<rep_pb::RelayFrame, Status>> + Send>>;

#[derive(Default)]
struct QsState {
    revision: u64,
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl QsState {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> u64 {
        self.revision += 1;
        self.entries.insert(key, value);
        self.revision
    }
}

struct MockReads {
    state: Arc<Mutex<QsState>>,
}

#[tonic::async_trait]
impl rep_pb::reads_server::Reads for MockReads {
    async fn get(
        &self,
        request: Request<rep_pb::GetRequest>,
    ) -> Result<Response<rep_pb::GetReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        if state.revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        Ok(Response::new(rep_pb::GetReply {
            revision: state.revision,
            value: state.entries.get(&req.key).cloned(),
        }))
    }

    async fn list(
        &self,
        request: Request<rep_pb::ListRequest>,
    ) -> Result<Response<rep_pb::ListReply>, Status> {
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
            .map(|(k, v)| rep_pb::StateEntry {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        Ok(Response::new(rep_pb::ListReply {
            revision: state.revision,
            entries,
            more: false,
        }))
    }
}

#[derive(Clone)]
struct MockRelay {
    table: rep_pb::RoutesReply,
}

#[tonic::async_trait]
impl rep_pb::relay_server::Relay for MockRelay {
    type SessionStream = Frames;

    async fn session(
        &self,
        _: Request<Streaming<rep_pb::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        Err(Status::unimplemented("routes only"))
    }

    async fn routes(
        &self,
        _: Request<rep_pb::RoutesRequest>,
    ) -> Result<Response<rep_pb::RoutesReply>, Status> {
        Ok(Response::new(self.table.clone()))
    }

    async fn cells(
        &self,
        _: Request<rep_pb::CellsRequest>,
    ) -> Result<Response<rep_pb::CellsReply>, Status> {
        Err(Status::unimplemented("routes only"))
    }
}

#[derive(Clone)]
struct MockBulks {
    state: Arc<Mutex<QsState>>,
}

#[async_trait]
impl Bulks for MockBulks {
    async fn commit(
        &self,
        _dataset: &str,
        _namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, cdn::Error> {
        let mut state = self.state.lock().unwrap();
        if let Some(exp) = expected
            && state.revision != exp
        {
            return Err(cdn::Error::Conflict(state.revision));
        }
        state.revision += 1;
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
        Ok(state.revision)
    }
}

struct MockQs {
    state: Arc<Mutex<QsState>>,
    bulks: MockBulks,
    relay_addr: String,
    _node: NodeHandle,
}

impl MockQs {
    fn start() -> Self {
        let state = Arc::new(Mutex::new(QsState::default()));
        let addr = format!("{QS_IP}:7000");
        let range = rep_pb::Range {
            owners: vec![rep_pb::range::Owner {
                generation: 0,
                node_id: "qs-1".into(),
                state: rep_pb::range::owner::State::Ready as i32,
            }],
        };
        let member = rep_pb::Member {
            node_id: "qs-1".into(),
            service: QUICKSILVER.into(),
            cell: CELLS[0].into(),
            address: addr.clone(),
            datasets: vec![QUICKSILVER.into()],
            ..Default::default()
        };
        let table = rep_pb::RoutesReply {
            revision: 1,
            current: true,
            entries: vec![
                rep_pb::StateEntry {
                    key: format!("range/{QUICKSILVER}/{:016x}", 0u64).into_bytes(),
                    value: range.encode_to_vec(),
                },
                rep_pb::StateEntry {
                    key: b"qs-1".to_vec(),
                    value: member.encode_to_vec(),
                },
            ],
            cell: CELLS[0].into(),
        };

        let reads_state = state.clone();
        let bind_addr = addr.clone();
        let node = Handle::current()
            .create_node()
            .name("qs")
            .ip(QS_IP.parse().unwrap())
            .init(move || {
                let reads_state = reads_state.clone();
                let table = table.clone();
                let bind_addr = bind_addr.clone();
                async move {
                    tonic::transport::Server::builder()
                        .add_service(rep_pb::reads_server::ReadsServer::new(MockReads {
                            state: reads_state,
                        }))
                        .add_service(rep_pb::relay_server::RelayServer::new(MockRelay { table }))
                        .serve(bind_addr.parse().unwrap())
                        .await
                        .unwrap();
                }
            })
            .build();
        let bulks = MockBulks {
            state: state.clone(),
        };
        Self {
            state,
            bulks,
            relay_addr: addr,
            _node: node,
        }
    }
}

struct FixedPlacement;

#[async_trait]
impl Placement for FixedPlacement {
    async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        let slots = std::array::from_fn(|i| Slot {
            cell: CELLS[i].into(),
            address: format!("{}:7000", SLOT_IPS[i]),
            identity: tls::Identity {
                service: "volume".into(),
                cell: CELLS[i].into(),
                node_id: format!("volume-{i}"),
                host: SLOT_IPS[i].into(),
            },
        });
        Ok((slots, 0))
    }
}

struct VolumeCluster {
    engines: Vec<Arc<SimEngine>>,
    _nodes: Vec<NodeHandle>,
}

impl VolumeCluster {
    fn start() -> Self {
        let mut engines = Vec::with_capacity(3);
        let mut nodes = Vec::with_capacity(3);
        for i in 0..3 {
            let name = format!("volume-{i}");
            let engine = Arc::new(SimEngine::new(&name, Arc::new(|_| None), None, false));
            engines.push(engine.clone());
            let node = Handle::current()
                .create_node()
                .name(&name)
                .ip(SLOT_IPS[i].parse().unwrap())
                .init(move || {
                    let engine = engine.clone();
                    let name = name.clone();
                    async move {
                        let store = Arc::new(Store::new(engine));
                        let service =
                            Service::new(&Admin::new(), store, &name, CELLS[i], "arn1").unwrap();
                        let owner = Owner {
                            node: name,
                            state: State::Ready,
                        };
                        *service.directory.write().unwrap() = BTreeMap::from([(0, vec![owner])]);
                        tonic::transport::Server::builder()
                            .add_service(VolumeServer::new(service))
                            .serve(format!("{}:7000", SLOT_IPS[i]).parse().unwrap())
                            .await
                            .unwrap();
                    }
                })
                .build();
            nodes.push(node);
        }
        Self {
            engines,
            _nodes: nodes,
        }
    }

    fn snapshot_all(&self) -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
        self.engines
            .iter()
            .map(|engine| {
                engine
                    .scan(&KeyRange::all())
                    .unwrap()
                    .map(|item| item.unwrap())
                    .collect()
            })
            .collect()
    }

    async fn tamper_overlay_value(&self, actor: &pb::Actor, key: &[u8]) {
        let _store_actor = StoreActor::new(actor).unwrap();
        let mut raw_key =
            Vec::with_capacity(12 + actor.namespace.len() + actor.id.len() + 5 + key.len());
        let hash = ActorId::hash_of(&actor.id).unwrap();
        raw_key.extend_from_slice(b"s/");
        raw_key.extend_from_slice(&hash.to_be_bytes());
        raw_key.extend_from_slice(actor.namespace.as_bytes());
        raw_key.push(0);
        raw_key.extend_from_slice(actor.id.as_bytes());
        raw_key.push(0);
        raw_key.extend_from_slice(b"data/");
        raw_key.extend_from_slice(key);

        // Quorum writes commit on 2 of 3 slots first; give the 3rd slot a brief moment to catch up
        // so no untampered replica remains.
        for _ in 0..25 {
            let present = self
                .engines
                .iter()
                .filter(|engine| engine.get(&raw_key).unwrap().is_some())
                .count();
            if present == 3 {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }

        let mut modified = 0usize;
        for engine in &self.engines {
            if let Some(bytes) = engine.get(&raw_key).unwrap() {
                let mut record = pb::OverlayRecord::decode(bytes.as_slice()).unwrap();
                let value = record.value.as_mut().expect("overlay value present");
                let last = value.len() - 1;
                value[last] ^= 0xff;
                let mut batch = WriteBatch::default();
                batch.ops.push(WriteOp::Put {
                    key: raw_key.clone(),
                    value: record.encode_to_vec(),
                });
                engine.write(batch).unwrap();
                modified += 1;
            }
        }
        assert!(
            modified >= 2,
            "expected tampered overlay record in at least a quorum of slots, got {modified}"
        );
    }
}

struct StorageCaptureExecutor {
    storages: Arc<Mutex<BTreeMap<String, Storage>>>,
}

struct NoopInstance;

#[async_trait]
impl Instance for NoopInstance {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        Ok(request)
    }
}

#[async_trait]
impl Executor for StorageCaptureExecutor {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        if let ExecutionSpec::Actor { actor, storage } = spec {
            self.storages.lock().unwrap().insert(actor.id, storage);
        }
        Ok(Box::new(NoopInstance))
    }
}

struct StaticTenant {
    tenant_id: String,
    region: String,
}

#[async_trait]
impl ActorTenantResolver for StaticTenant {
    async fn resolve(&self, _actor: &pb::Actor) -> Result<ActorTenant, CryptoError> {
        Ok(ActorTenant {
            tenant_id: self.tenant_id.clone(),
            region: self.region.clone(),
        })
    }
}

#[derive(Default)]
struct TestServices {
    deployment: Mutex<Deployment>,
}

#[async_trait]
impl Services for TestServices {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }

    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        Ok(("dep-1".into(), 1))
    }

    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
        Ok((self.deployment.lock().unwrap().clone(), 0))
    }

    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(WORKER_CODE))
    }

    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!()
    }
}

fn test_sandbox() -> Arc<TestSandbox> {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        WORKER_CODE.to_vec(),
        Arc::new(|_, _, _| Box::pin(async { Ok(pb::HttpResponse::default()) })),
    );
    Arc::new(sandbox)
}

fn deployment_with(owner: &str, worker_id: &str, settings: &Settings) -> Deployment {
    Deployment {
        worker_id: worker_id.into(),
        bundle: Hash::of(WORKER_CODE).0.to_vec(),
        owner: owner.into(),
        state: DeployState::Live as i32,
        settings: settings.encode_to_vec(),
        ..Default::default()
    }
}

fn worker_spec(worker_id: &str) -> ExecutionSpec {
    ExecutionSpec::Worker {
        worker: worker_id.into(),
        deployment: String::new(),
        min_revision: 0,
        preview: false,
        owner: None,
    }
}

fn make_topology() -> (actors::Regions, Topology) {
    let topology = Topology {
        format_version: actors::FORMAT_VERSION,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: "arn1".into(),
            cells: vec![CELLS[0].into()],
        }],
        ..Default::default()
    };
    (BTreeMap::from([("eu".into(), topology.clone())]), topology)
}

fn seed_kv_namespace(qs: &MockQs, ns_id: &str, tenant: &str, region: &str) -> pb::Actor {
    let (regions, topology) = make_topology();
    let mut state = qs.state.lock().unwrap();
    state.put(actors::topology_key(region), topology.encode_to_vec());
    let record = kv::Record {
        format_version: kv::FORMAT_VERSION,
        id: ns_id.into(),
        tenant: tenant.into(),
        title: "sim-kv".into(),
        home_region: region.into(),
        storage: kv::storage_id(ns_id),
        cache_ttl_seconds: kv::CACHE_TTL_SECONDS,
        ..Default::default()
    };
    state.put(kv::namespace_key(ns_id), record.encode_to_vec());
    kv::actor(&regions, region, ns_id).unwrap()
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn actor_id(idx: usize) -> String {
    let (regions, _) = make_topology();
    ActorId::from_name(&regions, "eu", "ns", &format!("actor-{idx}"))
        .unwrap()
        .to_string()
}

fn make_host(
    admin: &Arc<Admin>,
    host_name: &str,
    crypto: Arc<ActorCrypto>,
    rust: Arc<dyn Executor>,
    sandbox: Arc<dyn Executor>,
) -> ActorHost {
    let holder = pb::Holder {
        cell: CELLS[0].into(),
        host: host_name.into(),
    };
    let volume = Host::start(Arc::new(Peers::new(admin)), holder);
    ActorHost::new(
        admin,
        CELLS[0],
        "arn1",
        volume,
        Arc::new(FixedPlacement),
        rust,
        sandbox,
        crypto,
    )
}

fn aead_failure_count(admin: &Admin) -> u64 {
    let text = admin.render();
    let mut total = 0u64;
    for line in text.lines() {
        if line.starts_with("bedrock_crypto_aead_failures_total")
            && let Some(val) = line.split_whitespace().last()
            && let Ok(n) = val.parse::<u64>()
        {
            total += n;
        }
    }
    total
}

async fn setup_sim_cluster() -> (MockQs, VolumeCluster, NodeHandle) {
    let qs = MockQs::start();
    let volumes = VolumeCluster::start();
    let compute = Handle::current()
        .create_node()
        .name("compute-eu")
        .ip(COMPUTE_EU_IP.parse().unwrap())
        .build();
    sleep(Duration::from_millis(50)).await;
    (qs, volumes, compute)
}

fn new_client(admin: &Arc<Admin>, relay_addr: &str) -> Arc<Client> {
    let peers = Arc::new(Peers::new(admin));
    Arc::new(Client::new(
        admin,
        peers,
        vec![relay_addr.to_owned()],
        String::new(),
    ))
}

async fn acquire_retrying(
    host: &ActorHost,
    actor: &pb::Actor,
) -> Arc<bedrock_compute::actors::host::Awake> {
    for _ in 0..30 {
        match host.acquire(actor).await {
            Ok(awake) => return awake,
            Err(Error::Redirect(_)) => sleep(Duration::from_millis(200)).await,
            Err(err) => panic!("acquire failed unexpectedly: {err}"),
        }
    }
    panic!("actor did not release/transfer lease within retry budget");
}

#[test]
fn blind_storage_opacity_for_sqlite_and_kv_with_plaintext_list_pagination() {
    harness::run(231, async {
        let (qs, volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();
        let kv_actor = seed_kv_namespace(&qs, "0123456789abcdef0123456789abcdef", "tenant-1", "eu");
        let do_actor = pb::Actor {
            namespace: "ns".into(),
            id: actor_id(1),
            kind: Kind::Do as i32,
        };
        let engines = volumes.engines.clone();

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let metrics = Arc::new(CryptoMetrics::register(&admin, CELLS[0], "arn1"));
                let cache = Arc::new(
                    DekCache::new(DekCacheConfig::default()).with_metrics(metrics.clone()),
                );
                let manager = TenantKeyManager::new(client.clone(), bulks);
                let kek = KekRef::new("sim://eu/kek-1").unwrap();
                manager
                    .provision("tenant-1", "eu", &kek, sim.as_ref())
                    .await
                    .unwrap();
                let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
                    BTreeMap::from([("eu".into(), sim as Arc<dyn KeyProvider>)]);
                let resolver = Arc::new(
                    TenantKeyResolver::new(
                        client.clone(),
                        cache,
                        Arc::new(RegionKeyProviders::from(providers)),
                    )
                    .with_metrics(metrics.clone()),
                );

                // Write SQLite DO state.
                let storages = Arc::new(Mutex::new(BTreeMap::new()));
                let capture = Arc::new(StorageCaptureExecutor {
                    storages: storages.clone(),
                });
                let sql_crypto = Arc::new(
                    ActorCrypto::new(
                        resolver.clone(),
                        Arc::new(StaticTenant {
                            tenant_id: "tenant-1".into(),
                            region: "eu".into(),
                        }),
                    )
                    .with_metrics(metrics.clone()),
                );
                let sql_host =
                    make_host(&admin, "compute-sql", sql_crypto, capture.clone(), capture);
                sql_host.acquire(&do_actor).await.unwrap();
                let sql_storage = storages.lock().unwrap()[&do_actor.id].clone();
                sql_storage
                    .sql(|tx| {
                        tx.execute_batch(
                            "CREATE TABLE secrets (body TEXT NOT NULL);
                             INSERT INTO secrets (body) VALUES ('SUPER_SECRET_SQL_MARKER');",
                        )
                    })
                    .await
                    .unwrap()
                    .unwrap();

                // Write KV actor state through real kv_handler + QuicksilverTenantResolver.
                let directory = Arc::new(kv::DirectoryView::new(client.clone()));
                let kv_crypto = Arc::new(
                    ActorCrypto::new(resolver, Arc::new(QuicksilverTenantResolver::new(client)))
                        .with_metrics(metrics),
                );
                let rust = Arc::new(RustExecutor::new([(
                    Kind::Kv,
                    kv_handler(&admin, directory),
                )]));
                let kv_host = make_host(&admin, "compute-kv", kv_crypto, rust.clone(), rust);
                let awake_kv = kv_host.acquire(&kv_actor).await.unwrap();
                let put = kv::Request {
                    tenant: "tenant-1".into(),
                    operation: Some(kv::request::Operation::Write(kv::Write {
                        retry: Some("retry-1".into()),
                        changes: vec![
                            kv::put(
                                "alpha/1",
                                b"SECRET_KV_VAL_1".to_vec(),
                                Some("{\"secret\":\"SECRET_KV_META_1\"}".into()),
                                None,
                                None,
                            )
                            .unwrap(),
                            kv::put("alpha/2", b"SECRET_KV_VAL_2".to_vec(), None, None, None)
                                .unwrap(),
                            kv::put("beta/1", b"SECRET_KV_VAL_3".to_vec(), None, None, None)
                                .unwrap(),
                        ],
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                let reply = kv::Reply::decode(
                    awake_kv
                        .invoke(put.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(reply.code, 0, "{}", reply.message);

                // Inspect raw Volume SimEngine storage across all 3 slots.
                let mut saw_size_key = false;
                let mut saw_sql_page = false;
                let mut saw_kv_alpha1 = false;
                for engine in &engines {
                    for item in engine.scan(&KeyRange::all()).unwrap() {
                        let (k, v) = item.unwrap();
                        for secret in [
                            b"SUPER_SECRET_SQL_MARKER".as_slice(),
                            b"SQLite format 3".as_slice(),
                            b"SECRET_KV_VAL_1".as_slice(),
                            b"SECRET_KV_VAL_2".as_slice(),
                            b"SECRET_KV_VAL_3".as_slice(),
                            b"SECRET_KV_META_1".as_slice(),
                        ] {
                            assert!(!contains_bytes(&k, secret), "plaintext secret in key {k:?}");
                            assert!(!contains_bytes(&v, secret), "plaintext secret in val {k:?}");
                        }
                        if let Some(plen) = prefix_len(&k)
                            && let Some(sub) = k[plen..].strip_prefix(b"data/")
                        {
                            let record = pb::OverlayRecord::decode(v.as_slice()).unwrap();
                            let encrypted = record.value.expect("overlay record value");
                            assert!(
                                encrypted.starts_with(MAGIC),
                                "raw Volume data key {sub:?} must start with BENC"
                            );
                            if sub == SIZE_KEY {
                                saw_size_key = true;
                            } else if sub.len() == 4 {
                                saw_sql_page = true;
                            } else if sub == b"d/alpha/1" {
                                saw_kv_alpha1 = true;
                            }
                        }
                    }
                }
                assert!(saw_size_key && saw_sql_page && saw_kv_alpha1);

                // GET decrypts values and metadata.
                let get = kv::Request {
                    tenant: "tenant-1".into(),
                    operation: Some(kv::request::Operation::Get(kv::Get {
                        keys: vec![b"alpha/1".to_vec(), b"missing".to_vec()],
                        min_revision: reply.revision,
                    })),
                    ..Default::default()
                };
                let got = kv::Reply::decode(
                    awake_kv
                        .invoke(get.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(got.code, 0, "{}", got.message);
                assert_eq!(
                    got.items[0].value.as_ref().unwrap().value,
                    b"SECRET_KV_VAL_1"
                );
                assert_eq!(
                    got.items[0].value.as_ref().unwrap().metadata.as_deref(),
                    Some("{\"secret\":\"SECRET_KV_META_1\"}")
                );
                assert!(got.items[1].value.is_none());

                // Native prefix LIST paginates plaintext keys and returns decrypted metadata.
                let list1 = kv::Request {
                    tenant: "tenant-1".into(),
                    operation: Some(kv::request::Operation::List(kv::List {
                        prefix: b"alpha/".to_vec(),
                        after: None,
                        limit: 1,
                        min_revision: reply.revision,
                    })),
                    ..Default::default()
                };
                let l1 = kv::Reply::decode(
                    awake_kv
                        .invoke(list1.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(l1.items.len(), 1);
                assert_eq!(l1.items[0].key, b"alpha/1");
                assert_eq!(
                    l1.items[0].value.as_ref().unwrap().metadata.as_deref(),
                    Some("{\"secret\":\"SECRET_KV_META_1\"}")
                );
                assert_eq!(l1.cursor.as_deref(), Some(b"alpha/1".as_slice()));

                let list2 = kv::Request {
                    tenant: "tenant-1".into(),
                    operation: Some(kv::request::Operation::List(kv::List {
                        prefix: b"alpha/".to_vec(),
                        after: l1.cursor,
                        limit: 1,
                        min_revision: reply.revision,
                    })),
                    ..Default::default()
                };
                let l2 = kv::Reply::decode(
                    awake_kv
                        .invoke(list2.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(l2.items.len(), 1);
                assert_eq!(l2.items[0].key, b"alpha/2");
                assert!(l2.cursor.is_none());
            })
            .await
            .unwrap();
    });
}

#[test]
fn parallel_wake_triggers_single_kms_unwrap_per_tenant_region() {
    harness::run(231, async {
        let (qs, _volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
                let manager = TenantKeyManager::new(client.clone(), bulks);
                let kek = KekRef::new("sim://eu/kek-1").unwrap();
                manager
                    .provision("tenant-par", "eu", &kek, sim.as_ref())
                    .await
                    .unwrap();

                sim.set_latency(Duration::from_millis(25));
                let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
                    BTreeMap::from([("eu".into(), sim.clone() as Arc<dyn KeyProvider>)]);
                let resolver = Arc::new(TenantKeyResolver::new(
                    client,
                    cache,
                    Arc::new(RegionKeyProviders::from(providers)),
                ));
                let crypto = Arc::new(ActorCrypto::new(
                    resolver,
                    Arc::new(StaticTenant {
                        tenant_id: "tenant-par".into(),
                        region: "eu".into(),
                    }),
                ));
                let exec = Arc::new(StorageCaptureExecutor {
                    storages: Arc::new(Mutex::new(BTreeMap::new())),
                });
                let host = make_host(&admin, "compute-par", crypto, exec.clone(), exec);

                let actors: Vec<pb::Actor> = (0..5)
                    .map(|i| pb::Actor {
                        namespace: "ns".into(),
                        id: actor_id(i),
                        kind: Kind::Do as i32,
                    })
                    .collect();
                let results = join_all(actors.iter().map(|a| host.acquire(a))).await;
                for res in results {
                    res.unwrap();
                }
                assert_eq!(host.awake().await, 5);
                assert_eq!(sim.unwrap_count(), 1);
            })
            .await
            .unwrap();
    });
}

#[test]
fn kms_outage_fails_closed_for_actors_and_workers_then_recovers() {
    harness::run(231, async {
        let (qs, _volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
                let manager = TenantKeyManager::new(client.clone(), bulks.clone());
                let kek = KekRef::new("sim://eu/kek-1").unwrap();
                manager
                    .provision("tenant-outage", "eu", &kek, sim.as_ref())
                    .await
                    .unwrap();

                let region_providers = Arc::new(
                    RegionKeyProviders::new()
                        .with_region("eu", sim.clone() as Arc<dyn KeyProvider>),
                );
                let eu_keks = BTreeMap::from([("eu".into(), kek)]);
                publish_worker_secrets(
                    &client,
                    &bulks,
                    &region_providers,
                    SecretWriteRequest {
                        tenant_id: "tenant-outage",
                        worker_id: "w-outage",
                        version: 1,
                        secrets: &BTreeMap::from([(
                            "API_SECRET".into(),
                            "kms-outage-secret".into(),
                        )]),
                        region_keks: &eu_keks,
                        home_region: "eu",
                        pinned: true,
                    },
                )
                .await
                .unwrap();

                let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
                    BTreeMap::from([("eu".into(), sim.clone() as Arc<dyn KeyProvider>)]);
                let resolver = Arc::new(TenantKeyResolver::new(
                    client.clone(),
                    cache.clone(),
                    Arc::new(RegionKeyProviders::from(providers)),
                ));
                let crypto = Arc::new(ActorCrypto::new(
                    resolver,
                    Arc::new(StaticTenant {
                        tenant_id: "tenant-outage".into(),
                        region: "eu".into(),
                    }),
                ));
                let storages = Arc::new(Mutex::new(BTreeMap::new()));
                let exec = Arc::new(StorageCaptureExecutor {
                    storages: storages.clone(),
                });
                let host = make_host(&admin, "compute-outage", crypto, exec.clone(), exec);
                let actor = pb::Actor {
                    namespace: "ns".into(),
                    id: actor_id(10),
                    kind: Kind::Do as i32,
                };
                host.acquire(&actor).await.unwrap();
                let storage = storages.lock().unwrap()[&actor.id].clone();
                storage
                    .sql(|tx| {
                        tx.execute_batch(
                            "CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('survives-outage');",
                        )
                    })
                    .await
                    .unwrap()
                    .unwrap();
                drop(storage);
                storages.lock().unwrap().clear();
                assert_eq!(host.evict_tenant_region("tenant-outage", "eu").await, 1);

                let settings = Settings {
                    secrets_version: 1,
                    allowed_regions: vec!["eu".into()],
                    ..Default::default()
                };
                let services = Arc::new(TestServices {
                    deployment: Mutex::new(deployment_with("tenant-outage", "w-outage", &settings)),
                });
                let sandbox = test_sandbox();
                let worker_resolver = Arc::new(WorkerSecretResolver::new(
                    client,
                    cache,
                    region_providers,
                    "eu",
                ));
                let executor = SandboxExecutor::new(sandbox.clone(), services, worker_resolver);

                // KMS outage: actor cold wake and Worker cold start both fail closed.
                sim.set_unavailable(true);
                let actor_err = match host.acquire(&actor).await {
                    Err(err) => err,
                    Ok(_) => panic!("cold wake must fail when KMS is unavailable"),
                };
                assert!(
                    matches!(actor_err, Error::Volume(volume::Error::Unavailable(_))),
                    "expected Unavailable, got {actor_err:?}"
                );
                assert_eq!(host.awake().await, 0);

                let worker_err = match executor.start(worker_spec("w-outage")).await {
                    Err(err) => err,
                    Ok(_) => panic!("Worker cold start must fail when KMS is unavailable"),
                };
                assert!(
                    matches!(worker_err, Error::Handler(ref msg) if msg.contains("unavailable")),
                    "expected Handler unavailable error, got {worker_err:?}"
                );

                // Recovery: both succeed with zero data loss.
                sim.set_unavailable(false);
                host.acquire(&actor).await.unwrap();
                let storage = storages.lock().unwrap()[&actor.id].clone();
                let recovered: String = storage
                    .sql(|tx| tx.query_row("SELECT v FROM t", [], |r| r.get(0)))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(recovered, "survives-outage");

                executor.start(worker_spec("w-outage")).await.unwrap();
                let env = sandbox.last_env().unwrap();
                assert_eq!(
                    env.get("API_SECRET").map(String::as_str),
                    Some("kms-outage-secret")
                );
            })
            .await
            .unwrap();
    });
}

#[test]
fn kek_and_dek_rotation_preserve_reads_and_upgrade_writes() {
    harness::run(231, async {
        let (qs, volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();
        let kv_actor =
            seed_kv_namespace(&qs, "fedcba9876543210fedcba9876543210", "tenant-rot", "eu");

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
                let manager = TenantKeyManager::new(client.clone(), bulks);
                let kek1 = KekRef::new("sim://eu/kek-1").unwrap();
                let kek2 = KekRef::new("sim://eu/kek-2").unwrap();
                manager
                    .provision("tenant-rot", "eu", &kek1, sim.as_ref())
                    .await
                    .unwrap();

                let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
                    BTreeMap::from([("eu".into(), sim.clone() as Arc<dyn KeyProvider>)]);
                let resolver = Arc::new(TenantKeyResolver::new(
                    client.clone(),
                    cache,
                    Arc::new(RegionKeyProviders::from(providers)),
                ));
                let directory = Arc::new(kv::DirectoryView::new(client.clone()));
                let crypto = Arc::new(ActorCrypto::new(
                    resolver,
                    Arc::new(QuicksilverTenantResolver::new(client)),
                ));
                let rust1 = Arc::new(RustExecutor::new([(
                    Kind::Kv,
                    kv_handler(&admin, directory.clone()),
                )]));
                let host1 = make_host(
                    &admin,
                    "compute-rot-1",
                    crypto.clone(),
                    rust1.clone(),
                    rust1,
                );
                let awake1 = host1.acquire(&kv_actor).await.unwrap();

                let put1 = kv::Request {
                    tenant: "tenant-rot".into(),
                    operation: Some(kv::request::Operation::Write(kv::Write {
                        changes: vec![
                            kv::put("k1", b"VALUE_V1".to_vec(), None, None, None).unwrap(),
                        ],
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                let rep1 = kv::Reply::decode(
                    awake1
                        .invoke(put1.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(rep1.code, 0);
                assert_eq!(host1.evict_tenant_region("tenant-rot", "eu").await, 1);

                // KEK rotation re-wraps DEKs without rewriting any Volume data.
                // Only the values, from any slot: the evicted actor's release may still be reaching the slots.
                let values = || -> BTreeSet<_> {
                    let slots = volumes.snapshot_all().into_iter().flatten();
                    slots
                        .filter(|(k, _)| {
                            prefix_len(k).is_some_and(|len| k[len..].starts_with(b"data/"))
                        })
                        .collect()
                };
                let before_kek_rotate = values();
                assert!(!before_kek_rotate.is_empty());
                let rotate_providers = RegionKeyProviders::new()
                    .with_region("eu", sim.clone() as Arc<dyn KeyProvider>);
                let rotated_kek = manager
                    .rotate_kek("tenant-rot", "eu", &kek2, &rotate_providers)
                    .await
                    .unwrap();
                assert_eq!(rotated_kek.active_version, 1);
                assert_eq!(rotated_kek.versions[0].kek_ref, kek2.as_str());
                assert_eq!(values(), before_kek_rotate);
                sim.destroy_kek(&kek1);

                let rust2 = Arc::new(RustExecutor::new([(
                    Kind::Kv,
                    kv_handler(&admin, directory.clone()),
                )]));
                let host2 = make_host(
                    &admin,
                    "compute-rot-2",
                    crypto.clone(),
                    rust2.clone(),
                    rust2,
                );
                let awake2 = acquire_retrying(&host2, &kv_actor).await;
                let get1 = kv::Request {
                    tenant: "tenant-rot".into(),
                    operation: Some(kv::request::Operation::Get(kv::Get {
                        keys: vec![b"k1".to_vec()],
                        min_revision: rep1.revision,
                    })),
                    ..Default::default()
                };
                let got1 = kv::Reply::decode(
                    awake2
                        .invoke(get1.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(got1.items[0].value.as_ref().unwrap().value, b"VALUE_V1");
                assert_eq!(host2.evict_tenant_region("tenant-rot", "eu").await, 1);

                // DEK rotation: v1 -> v2; reads v1, writes v2.
                let rotated_dek = manager
                    .rotate_dek("tenant-rot", "eu", &kek2, sim.as_ref())
                    .await
                    .unwrap();
                assert_eq!(rotated_dek.active_version, 2);

                let rust3 = Arc::new(RustExecutor::new([(
                    Kind::Kv,
                    kv_handler(&admin, directory),
                )]));
                let host3 = make_host(&admin, "compute-rot-3", crypto, rust3.clone(), rust3);
                let awake3 = acquire_retrying(&host3, &kv_actor).await;

                let put2 = kv::Request {
                    tenant: "tenant-rot".into(),
                    operation: Some(kv::request::Operation::Write(kv::Write {
                        changes: vec![
                            kv::put("k2", b"VALUE_V2".to_vec(), None, None, None).unwrap(),
                        ],
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                let rep2 = kv::Reply::decode(
                    awake3
                        .invoke(put2.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(rep2.code, 0);

                // Inspect raw Volume versions across all 3 quorum slots: d/k1 is v1, d/k2 is v2.
                let snap = volumes.snapshot_all();
                let mut found_v1 = false;
                let mut found_v2 = false;
                for slot in &snap {
                    for (k, v) in slot {
                        if let Some(plen) = prefix_len(k)
                            && let Some(sub) = k[plen..].strip_prefix(b"data/")
                        {
                            let rec = pb::OverlayRecord::decode(v.as_slice()).unwrap();
                            if sub == b"d/k1" {
                                assert_eq!(
                                    peek_key_version(rec.value.as_ref().unwrap()).unwrap().get(),
                                    1
                                );
                                found_v1 = true;
                            } else if sub == b"d/k2" {
                                assert_eq!(
                                    peek_key_version(rec.value.as_ref().unwrap()).unwrap().get(),
                                    2
                                );
                                found_v2 = true;
                            }
                        }
                    }
                }
                assert!(found_v1 && found_v2);

                let get_both = kv::Request {
                    tenant: "tenant-rot".into(),
                    operation: Some(kv::request::Operation::Get(kv::Get {
                        keys: vec![b"k1".to_vec(), b"k2".to_vec()],
                        min_revision: rep2.revision,
                    })),
                    ..Default::default()
                };
                let got_both = kv::Reply::decode(
                    awake3
                        .invoke(get_both.encode_to_vec())
                        .await
                        .unwrap()
                        .as_slice(),
                )
                .unwrap();
                assert_eq!(got_both.items[0].value.as_ref().unwrap().value, b"VALUE_V1");
                assert_eq!(got_both.items[1].value.as_ref().unwrap().value, b"VALUE_V2");
            })
            .await
            .unwrap();
    });
}

#[test]
fn immediate_revocation_evicts_cache_and_stops_actors_under_one_second() {
    harness::run(231, async {
        let (qs, _volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
                let manager = TenantKeyManager::new(client.clone(), bulks);
                let kek = KekRef::new("sim://eu/kek-1").unwrap();
                manager
                    .provision("tenant-rev", "eu", &kek, sim.as_ref())
                    .await
                    .unwrap();

                let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
                    BTreeMap::from([("eu".into(), sim as Arc<dyn KeyProvider>)]);
                let resolver = Arc::new(TenantKeyResolver::new(
                    client,
                    cache.clone(),
                    Arc::new(RegionKeyProviders::from(providers)),
                ));
                let crypto = Arc::new(ActorCrypto::new(
                    resolver,
                    Arc::new(StaticTenant {
                        tenant_id: "tenant-rev".into(),
                        region: "eu".into(),
                    }),
                ));
                let exec = Arc::new(StorageCaptureExecutor {
                    storages: Arc::new(Mutex::new(BTreeMap::new())),
                });
                let host = make_host(&admin, "compute-rev", crypto, exec.clone(), exec);
                let actor = pb::Actor {
                    namespace: "ns".into(),
                    id: actor_id(20),
                    kind: Kind::Do as i32,
                };
                let awake = host.acquire(&actor).await.unwrap();
                assert_eq!(host.awake().await, 1);
                assert_eq!(cache.len(), 1);

                let watch = host.spawn_revocation_watch(Duration::from_millis(250));
                let started = bedrock_lib::monotonic_now();
                manager.revoke("tenant-rev", "eu").await.unwrap();

                // Advance simulated time < 1 s until the revocation watch stops the actor and clears cache.
                let deadline = started + Duration::from_millis(950);
                while !(cache.is_empty() && !awake.serving()) {
                    assert!(
                        bedrock_lib::monotonic_now() < deadline,
                        "revocation did not take effect within 1 s"
                    );
                    sleep(Duration::from_millis(50)).await;
                }
                assert!(started.elapsed() < Duration::from_secs(1));
                assert_eq!(host.awake().await, 0);
                assert!(cache.is_empty());
                assert!(!awake.serving());

                let err = match host.acquire(&actor).await {
                    Err(err) => err,
                    Ok(_) => panic!("wake after revocation must be refused"),
                };
                assert!(
                    matches!(err, Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::PermissionDenied),
                    "expected PermissionDenied after revocation, got {err:?}"
                );
                watch.abort();
            })
            .await
            .unwrap();
    });
}

#[test]
fn crypto_enforced_regional_worker_pinning() {
    harness::run(231, async {
        let (qs, _volumes, compute_eu) = setup_sim_cluster().await;
        let compute_us = Handle::current()
            .create_node()
            .name("compute-us")
            .ip(COMPUTE_US_IP.parse().unwrap())
            .build();
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();

        let eu_sim =
            Arc::new(SimKeyProvider::new("sim-eu").with_region("eu")) as Arc<dyn KeyProvider>;
        let eu_providers = Arc::new(RegionKeyProviders::new().with_region("eu", eu_sim.clone()));
        let eu_keks = BTreeMap::from([("eu".into(), KekRef::new("sim://eu/kek-1").unwrap())]);

        let settings = Settings {
            vars: [("PLAIN_VAR".into(), "public".into())].into(),
            secrets_version: 1,
            ..Default::default()
        };
        let services = Arc::new(TestServices {
            deployment: Mutex::new(deployment_with("tenant-pin", "w-pin", &settings)),
        });

        // Publish and resolve on EU host; verify env.API_SECRET and zero leaked key metadata.
        let relay_eu = relay_addr.clone();
        let services_eu = services.clone();
        let providers_eu = eu_providers.clone();
        let bulks_eu = bulks.clone();
        compute_eu
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_eu);
                publish_worker_secrets(
                    &client,
                    &bulks_eu,
                    &providers_eu,
                    SecretWriteRequest {
                        tenant_id: "tenant-pin",
                        worker_id: "w-pin",
                        version: 1,
                        secrets: &BTreeMap::from([("API_SECRET".into(), "eu-only-secret".into())]),
                        region_keks: &eu_keks,
                        home_region: "eu",
                        pinned: true,
                    },
                )
                .await
                .unwrap();
                let sandbox = test_sandbox();
                let resolver = Arc::new(WorkerSecretResolver::new(
                    client,
                    Arc::new(DekCache::new(DekCacheConfig::default())),
                    providers_eu,
                    "eu",
                ));
                let executor = SandboxExecutor::new(sandbox.clone(), services_eu, resolver);
                executor.start(worker_spec("w-pin")).await.unwrap();
                let env = sandbox.last_env().unwrap();
                assert_eq!(
                    env.get("API_SECRET").map(String::as_str),
                    Some("eu-only-secret")
                );
                assert_eq!(env.get("PLAIN_VAR").map(String::as_str), Some("public"));
                for forbidden in ["dek", "secret_dek", "kek_ref", "kms"] {
                    assert!(
                        !env.keys()
                            .any(|k| k.to_ascii_lowercase().contains(forbidden)),
                        "unexpected key material field {forbidden} in env: {env:?}"
                    );
                }
            })
            .await
            .unwrap();

        // US host fails closed with RegionDenied -> Error::Refused even when the EU KEK is reachable.
        let providers_us = Arc::new(
            RegionKeyProviders::new()
                .with_region("eu", eu_sim)
                .with_region(
                    "us",
                    Arc::new(SimKeyProvider::new("sim-us").with_region("us"))
                        as Arc<dyn KeyProvider>,
                ),
        );
        compute_us
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let resolver = Arc::new(WorkerSecretResolver::new(
                    client,
                    Arc::new(DekCache::new(DekCacheConfig::default())),
                    providers_us,
                    "us",
                ));
                let executor = SandboxExecutor::new(test_sandbox(), services, resolver);
                assert!(matches!(
                    executor.start(worker_spec("w-pin")).await,
                    Err(Error::Refused(msg)) if msg.contains("denied access to region us")
                ));
            })
            .await
            .unwrap();
    });
}

#[test]
fn tampered_ciphertext_detected_across_sqlite_kv_and_worker_secrets() {
    harness::run(231, async {
        let (qs, volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();
        let qs_state = qs.state.clone();
        let kv_actor = seed_kv_namespace(
            &qs,
            "11111111111111112222222222222222",
            "tenant-tamper",
            "eu",
        );
        let sql_actor = pb::Actor {
            namespace: "ns".into(),
            id: actor_id(30),
            kind: Kind::Do as i32,
        };

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let metrics = Arc::new(CryptoMetrics::register(&admin, CELLS[0], "arn1"));
                let cache = Arc::new(
                    DekCache::new(DekCacheConfig::default()).with_metrics(metrics.clone()),
                );
                let manager = TenantKeyManager::new(client.clone(), bulks.clone());
                let kek = KekRef::new("sim://eu/kek-1").unwrap();
                manager
                    .provision("tenant-tamper", "eu", &kek, sim.as_ref())
                    .await
                    .unwrap();

                let providers_map: BTreeMap<String, Arc<dyn KeyProvider>> =
                    BTreeMap::from([("eu".into(), sim.clone() as Arc<dyn KeyProvider>)]);
                let resolver = Arc::new(
                    TenantKeyResolver::new(
                        client.clone(),
                        cache.clone(),
                        Arc::new(RegionKeyProviders::from(providers_map)),
                    )
                    .with_metrics(metrics.clone()),
                );

                // 1. SQLite page tampering.
                let storages = Arc::new(Mutex::new(BTreeMap::new()));
                let capture = Arc::new(StorageCaptureExecutor {
                    storages: storages.clone(),
                });
                let sql_crypto = Arc::new(
                    ActorCrypto::new(
                        resolver.clone(),
                        Arc::new(StaticTenant {
                            tenant_id: "tenant-tamper".into(),
                            region: "eu".into(),
                        }),
                    )
                    .with_metrics(metrics.clone()),
                );
                let sql_host1 = make_host(&admin, "compute-sql-1", sql_crypto.clone(), capture.clone(), capture);
                sql_host1.acquire(&sql_actor).await.unwrap();
                let storage1 = storages.lock().unwrap()[&sql_actor.id].clone();
                storage1
                    .sql(|tx| {
                        tx.execute_batch("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('hello');")
                    })
                    .await
                    .unwrap()
                    .unwrap();
                drop(storage1);
                storages.lock().unwrap().clear();
                assert_eq!(sql_host1.evict_tenant_region("tenant-tamper", "eu").await, 1);

                volumes.tamper_overlay_value(&sql_actor, &0u32.to_be_bytes()).await;
                let storages2 = Arc::new(Mutex::new(BTreeMap::new()));
                let capture2 = Arc::new(StorageCaptureExecutor {
                    storages: storages2.clone(),
                });
                let sql_host2 =
                    make_host(&admin, "compute-sql-2", sql_crypto, capture2.clone(), capture2);
                acquire_retrying(&sql_host2, &sql_actor).await;
                let storage2 = storages2.lock().unwrap()[&sql_actor.id].clone();
                let sql_err = storage2
                    .sql(|tx| tx.query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0)))
                    .await
                    .unwrap_err();
                assert!(
                    matches!(sql_err, volume::Error::Rpc(ref s) if s.code() == Code::DataLoss),
                    "expected DataLoss for tampered SQLite page, got {sql_err:?}"
                );
                assert_eq!(aead_failure_count(&admin), 1);

                // 2. KV value tampering.
                let directory = Arc::new(kv::DirectoryView::new(client.clone()));
                let kv_crypto = Arc::new(
                    ActorCrypto::new(
                        resolver,
                        Arc::new(QuicksilverTenantResolver::new(client.clone())),
                    )
                    .with_metrics(metrics.clone()),
                );
                let rust = Arc::new(RustExecutor::new([(
                    Kind::Kv,
                    kv_handler(&admin, directory),
                )]));
                let kv_host = make_host(&admin, "compute-kv", kv_crypto, rust.clone(), rust);
                let awake_kv = kv_host.acquire(&kv_actor).await.unwrap();
                let put = kv::Request {
                    tenant: "tenant-tamper".into(),
                    operation: Some(kv::request::Operation::Write(kv::Write {
                        changes: vec![kv::put("k1", b"SECRET".to_vec(), None, None, None).unwrap()],
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                let rep = kv::Reply::decode(
                    awake_kv.invoke(put.encode_to_vec()).await.unwrap().as_slice(),
                )
                .unwrap();
                assert_eq!(rep.code, 0);

                volumes.tamper_overlay_value(&kv_actor, b"d/k1").await;
                let get = kv::Request {
                    tenant: "tenant-tamper".into(),
                    operation: Some(kv::request::Operation::Get(kv::Get {
                        keys: vec![b"k1".to_vec()],
                        min_revision: rep.revision,
                    })),
                    ..Default::default()
                };
                let kv_err = awake_kv.invoke(get.encode_to_vec()).await.unwrap_err();
                assert!(
                    matches!(kv_err, Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::DataLoss),
                    "expected DataLoss for tampered KV value, got {kv_err:?}"
                );
                assert_eq!(aead_failure_count(&admin), 2);

                // 3. Quicksilver WorkerSecretsBundle tampering.
                let region_providers = Arc::new(
                    RegionKeyProviders::new().with_region("eu", sim as Arc<dyn KeyProvider>),
                );
                let eu_keks = BTreeMap::from([("eu".into(), kek)]);
                publish_worker_secrets(
                    &client,
                    &bulks,
                    &region_providers,
                    SecretWriteRequest {
                        tenant_id: "tenant-tamper",
                        worker_id: "w-tamper",
                        version: 1,
                        secrets: &BTreeMap::from([("API_SECRET".into(), "secret".into())]),
                        region_keks: &eu_keks,
                        home_region: "eu",
                        pinned: true,
                    },
                )
                .await
                .unwrap();

                {
                    let key = deploy::secrets_key("w-tamper", 1).unwrap();
                    let mut state = qs_state.lock().unwrap();
                    let raw = state.entries.get(&key).unwrap().clone();
                    let mut bundle = WorkerSecretsBundle::decode(raw.as_slice()).unwrap();
                    let last = bundle.ciphertext.len() - 1;
                    bundle.ciphertext[last] ^= 0xff;
                    state.put(key, bundle.encode_to_vec());
                }

                let worker_resolver = Arc::new(
                    WorkerSecretResolver::new(client, cache, region_providers, "eu")
                        .with_metrics(metrics),
                );
                let secret_err = worker_resolver
                    .resolve("tenant-tamper", "w-tamper", 1, 0)
                    .await
                    .unwrap_err();
                assert!(
                    matches!(secret_err, CryptoError::Corruption(_)),
                    "expected Corruption for tampered WorkerSecretsBundle, got {secret_err:?}"
                );
                assert_eq!(aead_failure_count(&admin), 3);
            })
            .await
            .unwrap();
    });
}

#[test]
fn low_cardinality_prometheus_metrics_audit() {
    harness::run(231, async {
        let (qs, volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let metrics = Arc::new(CryptoMetrics::register(&admin, CELLS[0], "arn1"));
                let cache = Arc::new(
                    DekCache::new(DekCacheConfig::default()).with_metrics(metrics.clone()),
                );
                let manager = TenantKeyManager::new(client.clone(), bulks.clone());
                let kek = KekRef::new("sim://eu/kek-audit-1").unwrap();
                manager
                    .provision("tenant-audit", "eu", &kek, sim.as_ref())
                    .await
                    .unwrap();

                let region_providers = Arc::new(
                    RegionKeyProviders::new()
                        .with_region("eu", sim.clone() as Arc<dyn KeyProvider>),
                );
                let eu_keks = BTreeMap::from([("eu".into(), kek)]);
                publish_worker_secrets(
                    &client,
                    &bulks,
                    &region_providers,
                    SecretWriteRequest {
                        tenant_id: "tenant-audit",
                        worker_id: "worker-audit",
                        version: 1,
                        secrets: &BTreeMap::from([("AUDIT_SECRET".into(), "audit-value".into())]),
                        region_keks: &eu_keks,
                        home_region: "eu",
                        pinned: true,
                    },
                )
                .await
                .unwrap();
                let worker_resolver = WorkerSecretResolver::new(
                    client.clone(),
                    cache.clone(),
                    region_providers,
                    "eu",
                )
                .with_metrics(metrics.clone());
                let _ = worker_resolver
                    .resolve("tenant-audit", "worker-audit", 1, 0)
                    .await
                    .unwrap();

                let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
                    BTreeMap::from([("eu".into(), sim.clone() as Arc<dyn KeyProvider>)]);
                let resolver = Arc::new(
                    TenantKeyResolver::new(
                        client,
                        cache,
                        Arc::new(RegionKeyProviders::from(providers)),
                    )
                    .with_metrics(metrics.clone()),
                );
                let crypto = Arc::new(
                    ActorCrypto::new(
                        resolver,
                        Arc::new(StaticTenant {
                            tenant_id: "tenant-audit".into(),
                            region: "eu".into(),
                        }),
                    )
                    .with_metrics(metrics),
                );
                let storages = Arc::new(Mutex::new(BTreeMap::new()));
                let exec = Arc::new(StorageCaptureExecutor {
                    storages: storages.clone(),
                });
                let host = make_host(&admin, "compute-audit", crypto, exec.clone(), exec);

                let actor1 = pb::Actor {
                    namespace: "ns".into(),
                    id: actor_id(40),
                    kind: Kind::Do as i32,
                };
                let actor2 = pb::Actor {
                    namespace: "ns".into(),
                    id: actor_id(41),
                    kind: Kind::Do as i32,
                };

                // Miss + unwrap duration, then cache hit.
                host.acquire(&actor1).await.unwrap();
                let storage1 = storages.lock().unwrap()[&actor1.id].clone();
                storage1
                    .sql(|tx| {
                        tx.execute_batch("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('a');")
                    })
                    .await
                    .unwrap()
                    .unwrap();
                drop(storage1);
                storages.lock().unwrap().clear();
                host.acquire(&actor2).await.unwrap();
                storages.lock().unwrap().clear();

                // KMS error.
                assert_eq!(host.evict_tenant_region("tenant-audit", "eu").await, 2);
                sim.set_unavailable(true);
                assert!(host.acquire(&actor1).await.is_err());
                sim.set_unavailable(false);

                // AEAD failure.
                volumes
                    .tamper_overlay_value(&actor1, &0u32.to_be_bytes())
                    .await;
                host.acquire(&actor1).await.unwrap();
                let storage1 = storages.lock().unwrap()[&actor1.id].clone();
                let _ = storage1
                    .sql(|tx| tx.query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0)))
                    .await
                    .unwrap_err();

                let rendered = admin.render();
                let expected_prefixes = [
                    "bedrock_crypto_kms_unwrap_duration_seconds",
                    "bedrock_crypto_kms_errors_total",
                    "bedrock_crypto_dek_cache_hits_total",
                    "bedrock_crypto_dek_cache_misses_total",
                    "bedrock_crypto_aead_failures_total",
                ];
                let allowed_labels: BTreeSet<&str> =
                    ["cell", "dc", "provider", "outcome"].into_iter().collect();

                for prefix in expected_prefixes {
                    let samples: Vec<&str> = rendered
                        .lines()
                        .filter(|line| !line.starts_with('#') && line.starts_with(prefix))
                        .collect();
                    assert!(
                        !samples.is_empty(),
                        "expected sample lines for {prefix} in:\n{rendered}"
                    );
                    for sample in samples {
                        let start = sample.find('{').expect("labelled sample");
                        let end = sample.find('}').expect("closing brace");
                        let metric_name = &sample[..start];
                        let is_bucket = metric_name.ends_with("_bucket");
                        let labels = &sample[start + 1..end];
                        let mut seen = BTreeSet::new();
                        for pair in labels.split(',') {
                            let (k, _) = pair.split_once('=').expect("label=value");
                            assert!(
                                allowed_labels.contains(k) || (is_bucket && k == "le"),
                                "disallowed label {k:?} on {sample}"
                            );
                            seen.insert(k);
                        }
                        for req in &allowed_labels {
                            assert!(seen.contains(req), "missing label {req:?} on {sample}");
                        }
                    }
                }

                for forbidden in [
                    "tenant-audit",
                    "worker-audit",
                    "kek-audit-1",
                    &actor1.id,
                    &actor2.id,
                ] {
                    assert!(
                        !rendered.contains(forbidden),
                        "high-cardinality identifier {forbidden:?} leaked into /metrics"
                    );
                }
            })
            .await
            .unwrap();
    });
}

#[derive(Debug, PartialEq, Eq)]
struct ReplayTrace {
    volume_snapshots: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    bundle_ciphertext: Vec<u8>,
    sql_value: String,
    kv_v1: Vec<u8>,
    kv_v2: Vec<u8>,
}

async fn run_replay_workload() -> ReplayTrace {
    let (qs, volumes, compute) = setup_sim_cluster().await;
    let relay_addr = qs.relay_addr.clone();
    let bulks = qs.bulks.clone();
    let kv_actor = seed_kv_namespace(
        &qs,
        "abcdef0123456789abcdef0123456789",
        "tenant-replay",
        "eu",
    );
    let sql_actor = pb::Actor {
        namespace: "ns".into(),
        id: actor_id(50),
        kind: Kind::Do as i32,
    };

    let (bundle_ciphertext, sql_value, kv_v1, kv_v2) = compute
        .spawn(async move {
            let admin = Admin::new();
            let client = new_client(&admin, &relay_addr);
            let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
            let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
            let manager = TenantKeyManager::new(client.clone(), bulks.clone());
            let kek = KekRef::new("sim://eu/kek-replay").unwrap();
            manager
                .provision("tenant-replay", "eu", &kek, sim.as_ref())
                .await
                .unwrap();

            let region_providers = Arc::new(
                RegionKeyProviders::new().with_region("eu", sim.clone() as Arc<dyn KeyProvider>),
            );
            let eu_keks = BTreeMap::from([("eu".into(), kek.clone())]);
            let bundle = publish_worker_secrets(
                &client,
                &bulks,
                &region_providers,
                SecretWriteRequest {
                    tenant_id: "tenant-replay",
                    worker_id: "w-replay",
                    version: 1,
                    secrets: &BTreeMap::from([("API_SECRET".into(), "replay-secret".into())]),
                    region_keks: &eu_keks,
                    home_region: "eu",
                    pinned: true,
                },
            )
            .await
            .unwrap();

            let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
                BTreeMap::from([("eu".into(), sim.clone() as Arc<dyn KeyProvider>)]);
            let resolver = Arc::new(TenantKeyResolver::new(
                client.clone(),
                cache,
                Arc::new(RegionKeyProviders::from(providers)),
            ));

            let storages = Arc::new(Mutex::new(BTreeMap::new()));
            let capture = Arc::new(StorageCaptureExecutor {
                storages: storages.clone(),
            });
            let sql_crypto = Arc::new(ActorCrypto::new(
                resolver.clone(),
                Arc::new(StaticTenant {
                    tenant_id: "tenant-replay".into(),
                    region: "eu".into(),
                }),
            ));
            let sql_host = make_host(
                &admin,
                "compute-replay-sql",
                sql_crypto,
                capture.clone(),
                capture,
            );
            sql_host.acquire(&sql_actor).await.unwrap();
            let sql_storage = storages.lock().unwrap()[&sql_actor.id].clone();
            sql_storage
                .sql(|tx| {
                    tx.execute_batch(
                        "CREATE TABLE r (v TEXT); INSERT INTO r VALUES ('replay-row');",
                    )
                })
                .await
                .unwrap()
                .unwrap();
            let sql_value: String = sql_storage
                .sql(|tx| tx.query_row("SELECT v FROM r", [], |r| r.get(0)))
                .await
                .unwrap()
                .unwrap();

            let directory = Arc::new(kv::DirectoryView::new(client.clone()));
            let kv_crypto = Arc::new(ActorCrypto::new(
                resolver,
                Arc::new(QuicksilverTenantResolver::new(client)),
            ));
            let rust = Arc::new(RustExecutor::new([(
                Kind::Kv,
                kv_handler(&admin, directory.clone()),
            )]));
            let kv_host = make_host(
                &admin,
                "compute-replay-kv",
                kv_crypto.clone(),
                rust.clone(),
                rust,
            );
            let awake1 = kv_host.acquire(&kv_actor).await.unwrap();
            let put1 = kv::Request {
                tenant: "tenant-replay".into(),
                operation: Some(kv::request::Operation::Write(kv::Write {
                    changes: vec![kv::put("k1", b"V1".to_vec(), None, None, None).unwrap()],
                    ..Default::default()
                })),
                ..Default::default()
            };
            let rep1 = kv::Reply::decode(
                awake1
                    .invoke(put1.encode_to_vec())
                    .await
                    .unwrap()
                    .as_slice(),
            )
            .unwrap();
            assert_eq!(rep1.code, 0);
            assert_eq!(kv_host.evict_tenant_region("tenant-replay", "eu").await, 1);

            manager
                .rotate_dek("tenant-replay", "eu", &kek, sim.as_ref())
                .await
                .unwrap();

            let rust2 = Arc::new(RustExecutor::new([(
                Kind::Kv,
                kv_handler(&admin, directory),
            )]));
            let kv_host2 = make_host(
                &admin,
                "compute-replay-kv-2",
                kv_crypto,
                rust2.clone(),
                rust2,
            );
            let awake2 = acquire_retrying(&kv_host2, &kv_actor).await;
            let put2 = kv::Request {
                tenant: "tenant-replay".into(),
                operation: Some(kv::request::Operation::Write(kv::Write {
                    changes: vec![kv::put("k2", b"V2".to_vec(), None, None, None).unwrap()],
                    ..Default::default()
                })),
                ..Default::default()
            };
            let rep2 = kv::Reply::decode(
                awake2
                    .invoke(put2.encode_to_vec())
                    .await
                    .unwrap()
                    .as_slice(),
            )
            .unwrap();
            assert_eq!(rep2.code, 0);

            let get = kv::Request {
                tenant: "tenant-replay".into(),
                operation: Some(kv::request::Operation::Get(kv::Get {
                    keys: vec![b"k1".to_vec(), b"k2".to_vec()],
                    min_revision: rep2.revision,
                })),
                ..Default::default()
            };
            let got =
                kv::Reply::decode(awake2.invoke(get.encode_to_vec()).await.unwrap().as_slice())
                    .unwrap();
            (
                bundle.ciphertext,
                sql_value,
                got.items[0].value.as_ref().unwrap().value.clone(),
                got.items[1].value.as_ref().unwrap().value.clone(),
            )
        })
        .await
        .unwrap();

    ReplayTrace {
        volume_snapshots: volumes.snapshot_all(),
        bundle_ciphertext,
        sql_value,
        kv_v1,
        kv_v2,
    }
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run_seed(seed: u64) -> ReplayTrace {
    std::thread::spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, Config::default());
        runtime.set_time_limit(Duration::from_secs(60));
        runtime.block_on(run_replay_workload())
    })
    .join()
    .unwrap()
}

#[test]
fn deterministic_seed_replay_produces_identical_ciphertext_and_outcomes() {
    let run_a = run_seed(231);
    let run_b = run_seed(231);
    assert_eq!(run_a, run_b);
}

struct HangingKeyProvider;

#[async_trait]
impl KeyProvider for HangingKeyProvider {
    fn provider_name(&self) -> &'static str {
        "hanging"
    }

    async fn wrap(&self, _kek_ref: &KekRef, _dek: &Dek) -> Result<WrappedDek, CryptoError> {
        sleep(Duration::from_secs(15)).await;
        Err(CryptoError::Unavailable("hanging KMS".into()))
    }

    async fn unwrap(&self, _kek_ref: &KekRef, _wrapped: &WrappedDek) -> Result<Dek, CryptoError> {
        sleep(Duration::from_secs(15)).await;
        Err(CryptoError::Unavailable("hanging KMS".into()))
    }
}

struct PrefixTenantResolver {
    hang_actor: String,
}

#[async_trait]
impl ActorTenantResolver for PrefixTenantResolver {
    async fn resolve(&self, actor: &pb::Actor) -> Result<ActorTenant, CryptoError> {
        let tenant_id = if actor.id == self.hang_actor {
            "tenant-hang"
        } else {
            "tenant-ok"
        };
        Ok(ActorTenant {
            tenant_id: tenant_id.into(),
            region: "eu".into(),
        })
    }
}

#[test]
fn hanging_tenant_kms_fails_only_that_tenant_within_hop_budget() {
    harness::run(231, async {
        let (qs, _volumes, compute) = setup_sim_cluster().await;
        let relay_addr = qs.relay_addr.clone();
        let bulks = qs.bulks.clone();

        compute
            .spawn(async move {
                let admin = Admin::new();
                let client = new_client(&admin, &relay_addr);
                let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
                let hang = Arc::new(HangingKeyProvider);
                let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
                let manager = TenantKeyManager::new(client.clone(), bulks.clone());

                let ok_kek = KekRef::new("sim://eu/ok-1").unwrap();
                let hang_kek = KekRef::new("sim://eu/hang-1").unwrap();
                // Provision both with sim, then route hang-1 prefix to HangingKeyProvider.
                manager
                    .provision("tenant-ok", "eu", &ok_kek, sim.as_ref())
                    .await
                    .unwrap();
                manager
                    .provision("tenant-hang", "eu", &hang_kek, sim.as_ref())
                    .await
                    .unwrap();

                let providers = Arc::new(
                    RegionKeyProviders::new()
                        .with_region("eu", sim as Arc<dyn KeyProvider>)
                        .with_prefix("eu", "sim://eu/hang-", hang as Arc<dyn KeyProvider>),
                );
                let resolver = Arc::new(TenantKeyResolver::new(client, cache, providers));
                let hang_actor = pb::Actor {
                    namespace: "ns-hang".into(),
                    id: actor_id(90),
                    kind: Kind::Do as i32,
                };
                let crypto = Arc::new(ActorCrypto::new(
                    resolver,
                    Arc::new(PrefixTenantResolver {
                        hang_actor: hang_actor.id.clone(),
                    }),
                ));
                let exec = Arc::new(StorageCaptureExecutor {
                    storages: Arc::new(Mutex::new(BTreeMap::new())),
                });
                let host = make_host(&admin, "compute-hang-iso", crypto, exec.clone(), exec);

                let started = bedrock_lib::monotonic_now();
                let hang_task = {
                    let host = host.clone();
                    let hang_actor = hang_actor.clone();
                    tokio::spawn(async move { host.acquire(&hang_actor).await })
                };
                // Healthy tenant wakes succeed immediately while tenant-hang is blocked on KMS.
                for i in 0..5usize {
                    let ok_actor = pb::Actor {
                        namespace: format!("ns-ok-{i}"),
                        id: actor_id(91 + i),
                        kind: Kind::Do as i32,
                    };
                    host.acquire(&ok_actor).await.unwrap();
                }
                let hang_res = hang_task.await.unwrap();
                let elapsed = started.elapsed();
                match hang_res {
                    Err(Error::Volume(volume::Error::Unavailable(_))) => {}
                    Err(err) => panic!("expected Unavailable for hanging tenant, got {err}"),
                    Ok(_) => panic!("expected Unavailable for hanging tenant, got Ok"),
                }
                assert!(
                    elapsed < bedrock_lib::client::TIMEOUT,
                    "hanging tenant KMS took {elapsed:?}, exceeding hop deadline"
                );
            })
            .await
            .unwrap();
    });
}
