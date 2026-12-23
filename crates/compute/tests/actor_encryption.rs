#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
use bedrock_lib::actors::{self, ActorId, ActorNamespace, Dc, Kind, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::aead::{MAGIC, peek_key_version};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::directory::{TenantKeyManager, TenantKeyResolver};
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};
use bedrock_lib::d1;
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::deploy::{self, Deployment, State as DeployState};
use bedrock_lib::kv;
use bedrock_lib::replication::pb as rep_pb;
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use futures_util::Stream;
use prost::Message;
use tokio::sync::Barrier;
use tonic::{Code, Request, Response, Status, Streaming};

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

async fn serve(router: tonic::transport::server::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        let next = listener.accept().await.map(|(stream, _)| stream);
        Some((next, listener))
    });
    tokio::spawn(router.serve_with_incoming(incoming));
    addr.to_string()
}

struct MockQs {
    state: Arc<Mutex<QsState>>,
    client: Arc<Client>,
    bulks: MockBulks,
    admin: Arc<Admin>,
}

impl MockQs {
    async fn start() -> Self {
        let state = Arc::new(Mutex::new(QsState::default()));
        let holder_addr = serve(tonic::transport::Server::builder().add_service(
            rep_pb::reads_server::ReadsServer::new(MockReads {
                state: state.clone(),
            }),
        ))
        .await;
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
            cell: "c1".into(),
            address: holder_addr,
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
            cell: "c1".into(),
        };
        let relay_addr = serve(
            tonic::transport::Server::builder()
                .add_service(rep_pb::relay_server::RelayServer::new(MockRelay { table })),
        )
        .await;
        let admin = Admin::new();
        let peers = Arc::new(Peers::new(&admin));
        let client = Arc::new(Client::new(&admin, peers, vec![relay_addr], String::new()));
        let bulks = MockBulks {
            state: state.clone(),
        };
        Self {
            state,
            client,
            bulks,
            admin,
        }
    }
}

#[derive(Default)]
struct ActorSlotState {
    reserved: u64,
    epoch: u64,
    holder: Option<pb::Holder>,
    released: bool,
    log: Vec<pb::Entry>,
    kv: BTreeMap<Vec<u8>, Vec<u8>>,
    alarm_ms: Option<u64>,
    committed: u64,
}

impl ActorSlotState {
    fn slot(&self) -> pb::Slot {
        let end = self.log.last().map(|e| pb::LogEnd {
            seq: e.seq,
            epoch: e.epoch,
        });
        pb::Slot {
            voting: true,
            reserved: self.reserved,
            epoch: self.epoch,
            holder: self.holder.clone(),
            version: 1,
            end,
            committed: self.committed,
            released: self.released,
            ..Default::default()
        }
    }
}

#[derive(Default)]
struct VolumeState {
    actors: BTreeMap<(String, String), ActorSlotState>,
    release_count: u64,
    reserve_barrier: Option<Arc<Barrier>>,
}

#[derive(Clone)]
struct MockVolume {
    state: Arc<Mutex<VolumeState>>,
}

impl MockVolume {
    fn new(state: Arc<Mutex<VolumeState>>) -> Self {
        Self { state }
    }
}

fn actor_key(actor: Option<&pb::Actor>) -> (String, String) {
    let a = actor.expect("actor");
    (a.namespace.clone(), a.id.clone())
}

#[tonic::async_trait]
impl pb::volume_server::Volume for MockVolume {
    async fn reserve(
        &self,
        request: Request<pb::ReserveRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        let barrier = self.state.lock().unwrap().reserve_barrier.clone();
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
        let req = request.into_inner();
        let mut state = self.state.lock().unwrap();
        let slot = state
            .actors
            .entry(actor_key(req.actor.as_ref()))
            .or_default();
        if req.epoch <= slot.reserved {
            return Ok(Response::new(pb::Answer {
                refused: pb::Refusal::StaleEpoch as i32,
                slot: Some(slot.slot()),
            }));
        }
        slot.reserved = req.epoch;
        Ok(Response::new(pb::Answer {
            refused: pb::Refusal::None as i32,
            slot: Some(slot.slot()),
        }))
    }

    async fn claim(
        &self,
        request: Request<pb::ClaimRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        let req = request.into_inner();
        let mut state = self.state.lock().unwrap();
        let slot = state
            .actors
            .entry(actor_key(req.actor.as_ref()))
            .or_default();
        if req.epoch <= slot.epoch {
            return Ok(Response::new(pb::Answer {
                refused: pb::Refusal::StaleEpoch as i32,
                slot: Some(slot.slot()),
            }));
        }
        slot.reserved = slot.reserved.max(req.epoch);
        slot.epoch = req.epoch;
        slot.holder = req.holder;
        slot.released = false;
        Ok(Response::new(pb::Answer {
            refused: pb::Refusal::None as i32,
            slot: Some(slot.slot()),
        }))
    }

    async fn append(
        &self,
        request: Request<pb::AppendRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        let req = request.into_inner();
        let mut state = self.state.lock().unwrap();
        let slot = state
            .actors
            .entry(actor_key(req.actor.as_ref()))
            .or_default();
        if req.epoch != slot.epoch || req.holder != slot.holder {
            return Ok(Response::new(pb::Answer {
                refused: pb::Refusal::NotPromised as i32,
                slot: Some(slot.slot()),
            }));
        }
        for entry in req.entries {
            if entry.seq as usize <= slot.log.len() {
                slot.log.truncate(entry.seq as usize - 1);
            }
            for change in &entry.changes {
                match &change.value {
                    Some(v) => {
                        slot.kv.insert(change.key.clone(), v.clone());
                    }
                    None => {
                        slot.kv.remove(&change.key);
                    }
                }
            }
            if let Some(alarm) = &entry.alarm {
                slot.alarm_ms = alarm.at_ms;
            }
            slot.log.push(entry);
        }
        slot.committed = slot.committed.max(req.commit);
        Ok(Response::new(pb::Answer {
            refused: pb::Refusal::None as i32,
            slot: Some(slot.slot()),
        }))
    }

    async fn release(
        &self,
        request: Request<pb::AppendRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        let req = request.into_inner();
        let mut state = self.state.lock().unwrap();
        let slot = state
            .actors
            .entry(actor_key(req.actor.as_ref()))
            .or_default();
        if req.epoch != slot.epoch || req.holder != slot.holder {
            return Ok(Response::new(pb::Answer {
                refused: pb::Refusal::NotPromised as i32,
                slot: Some(slot.slot()),
            }));
        }
        for entry in req.entries {
            slot.log.push(entry);
        }
        slot.released = true;
        let reply_slot = slot.slot();
        state.release_count += 1;
        Ok(Response::new(pb::Answer {
            refused: pb::Refusal::None as i32,
            slot: Some(reply_slot),
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<pb::HeartbeatRequest>,
    ) -> Result<Response<pb::HeartbeatReply>, Status> {
        Ok(Response::new(pb::HeartbeatReply {
            ended: request.into_inner().ended,
        }))
    }

    async fn read(
        &self,
        request: Request<pb::ReadRequest>,
    ) -> Result<Response<pb::ReadReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        let slot = state.actors.get(&actor_key(req.actor.as_ref()));
        let values = req
            .keys
            .into_iter()
            .map(|key| pb::Value {
                value: slot.and_then(|s| s.kv.get(&key).cloned()),
                key,
            })
            .collect();
        Ok(Response::new(pb::ReadReply {
            answer: Some(pb::Answer {
                refused: pb::Refusal::None as i32,
                slot: Some(slot.map_or_else(
                    || pb::Slot {
                        voting: true,
                        ..Default::default()
                    },
                    ActorSlotState::slot,
                )),
            }),
            values,
        }))
    }

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<pb::ScanReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        let slot = state.actors.get(&actor_key(req.actor.as_ref()));
        let mut values = Vec::new();
        let mut more = false;
        if let Some(slot) = slot {
            let mut iter = slot.kv.range(req.start..);
            while values.len() < req.limit as usize {
                let Some((k, v)) = iter.next() else { break };
                values.push(pb::Value {
                    key: k.clone(),
                    value: Some(v.clone()),
                });
            }
            more = iter.next().is_some();
        }
        Ok(Response::new(pb::ScanReply {
            answer: Some(pb::Answer {
                refused: pb::Refusal::None as i32,
                slot: Some(slot.map_or_else(
                    || pb::Slot {
                        voting: true,
                        ..Default::default()
                    },
                    ActorSlotState::slot,
                )),
            }),
            values,
            more,
        }))
    }

    async fn log(
        &self,
        request: Request<pb::LogRequest>,
    ) -> Result<Response<pb::LogReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        let slot = state.actors.get(&actor_key(req.actor.as_ref()));
        let entries = slot
            .map(|s| {
                s.log
                    .iter()
                    .filter(|e| e.seq >= req.from)
                    .take(req.limit as usize)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        Ok(Response::new(pb::LogReply {
            answer: Some(pb::Answer {
                refused: pb::Refusal::None as i32,
                slot: Some(slot.map_or_else(
                    || pb::Slot {
                        voting: true,
                        ..Default::default()
                    },
                    ActorSlotState::slot,
                )),
            }),
            entries,
            more: false,
        }))
    }

    async fn truncate(
        &self,
        _request: Request<pb::TruncateRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn repair(
        &self,
        _request: Request<pb::RepairRequest>,
    ) -> Result<Response<pb::RepairReply>, Status> {
        Err(Status::unimplemented("unused"))
    }

    async fn import(
        &self,
        _request: Request<pb::ImportRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

struct FixedPlacement([Slot; 3]);

#[async_trait]
impl Placement for FixedPlacement {
    async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        Ok((self.0.clone(), 1))
    }
}

async fn start_volume_slots() -> (Vec<Arc<Mutex<VolumeState>>>, Arc<FixedPlacement>) {
    let mut states = Vec::new();
    let mut slots = Vec::new();
    for i in 0..3 {
        let state = Arc::new(Mutex::new(VolumeState::default()));
        let addr = serve(tonic::transport::Server::builder().add_service(
            pb::volume_server::VolumeServer::new(MockVolume::new(state.clone())),
        ))
        .await;
        states.push(state);
        slots.push(Slot {
            cell: "c1".into(),
            address: addr,
            identity: tls::Identity {
                service: "volume".into(),
                cell: "c1".into(),
                node_id: format!("v-{i}"),
                host: "127.0.0.1".into(),
            },
        });
    }
    (
        states,
        Arc::new(FixedPlacement([
            slots[0].clone(),
            slots[1].clone(),
            slots[2].clone(),
        ])),
    )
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

struct BarrierProvider {
    inner: Arc<SimKeyProvider>,
    barrier: Arc<Barrier>,
    once: AtomicBool,
}

#[async_trait]
impl KeyProvider for BarrierProvider {
    fn provider_name(&self) -> &'static str {
        self.inner.provider_name()
    }

    async fn wrap(&self, kek_ref: &KekRef, dek: &Dek) -> Result<WrappedDek, CryptoError> {
        self.inner.wrap(kek_ref, dek).await
    }

    async fn unwrap(&self, kek_ref: &KekRef, wrapped: &WrappedDek) -> Result<Dek, CryptoError> {
        if !self.once.swap(true, Ordering::SeqCst) {
            self.barrier.wait().await;
        }
        self.inner.unwrap(kek_ref, wrapped).await
    }
}

fn make_topology() -> (actors::Regions, Topology) {
    let topology = Topology {
        format_version: actors::FORMAT_VERSION,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: "dc1".into(),
            cells: vec!["c1".into()],
        }],
        ..Default::default()
    };
    (BTreeMap::from([("eu".into(), topology.clone())]), topology)
}

fn seed_kv_namespace(qs: &MockQs, ns_id: &str, tenant: &str, region: &str) -> pb::Actor {
    let (regions, topology) = make_topology();
    qs.state
        .lock()
        .unwrap()
        .put(actors::topology_key(region), topology.encode_to_vec());
    let record = kv::Record {
        format_version: kv::FORMAT_VERSION,
        id: ns_id.into(),
        tenant: tenant.into(),
        title: "test".into(),
        home_region: region.into(),
        storage: kv::storage_id(ns_id),
        cache_ttl_seconds: kv::CACHE_TTL_SECONDS,
        state: kv::Lifecycle::Active as i32,
        ..Default::default()
    };
    qs.state
        .lock()
        .unwrap()
        .put(kv::namespace_key(ns_id), record.encode_to_vec());
    kv::actor(&regions, region, ns_id).unwrap()
}

fn make_host(
    admin: &Arc<Admin>,
    placement: Arc<FixedPlacement>,
    crypto: Arc<ActorCrypto>,
    rust: Arc<dyn Executor>,
    sandbox: Arc<dyn Executor>,
) -> ActorHost {
    let holder = pb::Holder {
        cell: "c1".into(),
        host: format!("compute-{}", next_id()),
    };
    let volume = Host::start(Arc::new(Peers::new(admin)), holder);
    ActorHost::new(admin, "c1", "dc1", volume, placement, rust, sandbox).with_crypto(crypto)
}

fn next_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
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

struct Env {
    qs: MockQs,
    sim: Arc<SimKeyProvider>,
    cache: Arc<DekCache>,
    manager: TenantKeyManager<MockBulks>,
    resolver: Arc<TenantKeyResolver>,
    metrics: Arc<CryptoMetrics>,
    kek: KekRef,
}

impl Env {
    async fn new(tenant: &str, region: &str) -> Self {
        let qs = MockQs::start().await;
        let sim = Arc::new(SimKeyProvider::new("sim").with_region(region));
        let metrics = Arc::new(CryptoMetrics::register(&qs.admin, "c1", "dc1"));
        let cache =
            Arc::new(DekCache::new(DekCacheConfig::default()).with_metrics(metrics.clone()));
        let manager = TenantKeyManager::new(qs.client.clone(), qs.bulks.clone());
        let kek = KekRef::new(format!("sim://{region}/kek-1")).unwrap();
        manager
            .provision(tenant, region, &kek, sim.as_ref())
            .await
            .unwrap();
        let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
            BTreeMap::from([(region.to_owned(), sim.clone() as Arc<dyn KeyProvider>)]);
        let resolver = Arc::new(
            TenantKeyResolver::new(qs.client.clone(), cache.clone(), providers)
                .with_metrics(metrics.clone()),
        );
        Self {
            qs,
            sim,
            cache,
            manager,
            resolver,
            metrics,
            kek,
        }
    }
}

#[tokio::test]
async fn parallel_wake_unwrap_overlaps_with_volume_open_and_coalesces_dek() {
    let qs = MockQs::start().await;
    let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let kek = KekRef::new("sim://eu/kek-1").unwrap();
    let manager = TenantKeyManager::new(qs.client.clone(), qs.bulks.clone());
    manager
        .provision("tenant-a", "eu", &kek, sim.as_ref())
        .await
        .unwrap();

    // A 2-party barrier across MockVolume::reserve and KeyProvider::unwrap proves they execute concurrently.
    let barrier = Arc::new(Barrier::new(2));
    let (states, placement) = start_volume_slots().await;
    for state in &states {
        state.lock().unwrap().reserve_barrier = Some(barrier.clone());
    }
    let provider = Arc::new(BarrierProvider {
        inner: sim.clone(),
        barrier: barrier.clone(),
        once: AtomicBool::new(false),
    });
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let providers: BTreeMap<String, Arc<dyn KeyProvider>> =
        BTreeMap::from([("eu".into(), provider as Arc<dyn KeyProvider>)]);
    let resolver = Arc::new(TenantKeyResolver::new(qs.client.clone(), cache, providers));
    let crypto = Arc::new(ActorCrypto::new(
        resolver,
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let storages = Arc::new(Mutex::new(BTreeMap::new()));
    let exec = Arc::new(StorageCaptureExecutor { storages });
    let host = make_host(&qs.admin, placement, crypto, exec.clone(), exec);

    let actor1 = pb::Actor {
        namespace: "ns".into(),
        id: "eu_aaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        kind: Kind::Do as i32,
    };
    tokio::time::timeout(Duration::from_secs(5), host.acquire(&actor1))
        .await
        .expect("reserve and unwrap must overlap without deadlocking")
        .unwrap();

    // Waking a second actor for the same tenant reuses the cached DEK with no second KMS unwrap.
    for state in &states {
        state.lock().unwrap().reserve_barrier = None;
    }
    let actor2 = pb::Actor {
        namespace: "ns".into(),
        id: "eu_bbbbbbbbbbbbbbbbbbbbbbbbba".into(),
        kind: Kind::Do as i32,
    };
    host.acquire(&actor2).await.unwrap();
    assert_eq!(sim.unwrap_count(), 1);
}

#[tokio::test]
async fn sqlite_pages_and_size_key_are_encrypted_at_rest() {
    let env = Env::new("tenant-a", "eu").await;
    let (states, placement) = start_volume_slots().await;
    let crypto = Arc::new(
        ActorCrypto::new(
            env.resolver.clone(),
            Arc::new(StaticTenant {
                tenant_id: "tenant-a".into(),
                region: "eu".into(),
            }),
        )
        .with_metrics(env.metrics.clone()),
    );
    let storages = Arc::new(Mutex::new(BTreeMap::new()));
    let exec = Arc::new(StorageCaptureExecutor {
        storages: storages.clone(),
    });
    let host = make_host(
        &env.qs.admin,
        placement.clone(),
        crypto.clone(),
        exec.clone(),
        exec,
    );

    let actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_aaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        kind: Kind::Do as i32,
    };
    host.acquire(&actor).await.unwrap();
    let storage = storages.lock().unwrap().get(&actor.id).unwrap().clone();
    storage
        .sql(|tx| {
            tx.execute_batch(
                "CREATE TABLE secrets (body TEXT NOT NULL);
                 INSERT INTO secrets (body) VALUES ('SUPER_SECRET_SQL_MARKER');",
            )
        })
        .await
        .unwrap()
        .unwrap();

    // Verify raw Volume bytes hold BENC envelopes and zero plaintext.
    let key = (actor.namespace.clone(), actor.id.clone());
    let slot_kv = states[0]
        .lock()
        .unwrap()
        .actors
        .get(&key)
        .unwrap()
        .kv
        .clone();
    let raw_size = slot_kv.get(SIZE_KEY).expect("encrypted SIZE_KEY");
    assert!(raw_size.starts_with(MAGIC));
    assert_ne!(raw_size.len(), 8);
    let mut page_count = 0usize;
    for (k, v) in &slot_kv {
        if k.len() == 4 {
            page_count += 1;
            assert!(v.starts_with(MAGIC), "page {k:?} must start with BENC");
            assert!(!contains_bytes(v, b"SUPER_SECRET_SQL_MARKER"));
            assert!(!contains_bytes(v, b"SQLite format 3"));
        }
    }
    assert!(page_count >= 1);

    // Reopen on a second host instance and read back the decrypted rows.
    assert_eq!(host.evict_tenant_region("tenant-a", "eu").await, 1);
    let storages2 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec2 = Arc::new(StorageCaptureExecutor {
        storages: storages2.clone(),
    });
    let host2 = make_host(&env.qs.admin, placement, crypto, exec2.clone(), exec2);
    host2.acquire(&actor).await.unwrap();
    let storage2 = storages2.lock().unwrap().get(&actor.id).unwrap().clone();
    let got: String = storage2
        .sql(|tx| tx.query_row("SELECT body FROM secrets", [], |row| row.get(0)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, "SUPER_SECRET_SQL_MARKER");
}

#[tokio::test]
async fn kv_actor_encrypts_values_and_events_while_keeping_keys_plaintext() {
    let env = Env::new("tenant-a", "eu").await;
    let ns_id = "0123456789abcdef0123456789abcdef";
    let actor = seed_kv_namespace(&env.qs, ns_id, "tenant-a", "eu");
    let (states, placement) = start_volume_slots().await;
    let directory = Arc::new(kv::DirectoryView::new(env.qs.client.clone()));
    let crypto = Arc::new(
        ActorCrypto::new(
            env.resolver.clone(),
            Arc::new(QuicksilverTenantResolver::new(env.qs.client.clone())),
        )
        .with_metrics(env.metrics.clone()),
    );
    let rust = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory),
    )]));
    let host = make_host(&env.qs.admin, placement, crypto, rust.clone(), rust);
    let awake = host.acquire(&actor).await.unwrap();

    let put = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            retry: Some("retry-1".into()),
            changes: vec![
                kv::put(
                    "alpha/1",
                    b"SECRET_VAL_ONE".to_vec(),
                    Some("{\"secret\":\"META_ONE\"}".into()),
                    None,
                    None,
                )
                .unwrap(),
                kv::put("alpha/2", b"SECRET_VAL_TWO".to_vec(), None, None, None).unwrap(),
                kv::put("beta/1", b"SECRET_VAL_THREE".to_vec(), None, None, None).unwrap(),
            ],
            ..Default::default()
        })),
        ..Default::default()
    };
    let reply =
        kv::Reply::decode(awake.invoke(put.encode_to_vec()).await.unwrap().as_slice()).unwrap();
    assert_eq!(reply.code, 0, "{}", reply.message);

    // Raw Volume keys stay plaintext for native prefix LIST while all values are BENC envelopes.
    let key = (actor.namespace.clone(), actor.id.clone());
    let slot_kv = states[0]
        .lock()
        .unwrap()
        .actors
        .get(&key)
        .unwrap()
        .kv
        .clone();
    assert!(slot_kv.contains_key(b"m".as_slice()));
    assert!(slot_kv.contains_key(b"d/alpha/1".as_slice()));
    assert!(slot_kv.contains_key(b"d/alpha/2".as_slice()));
    assert!(slot_kv.contains_key(b"d/beta/1".as_slice()));
    assert!(slot_kv.contains_key(b"r/retry-1".as_slice()));
    assert!(slot_kv.keys().any(|k| k.starts_with(b"e/")));
    for (k, v) in &slot_kv {
        assert!(v.starts_with(MAGIC), "raw key {k:?} must be encrypted");
        assert!(!contains_bytes(v, b"SECRET_VAL_ONE"));
        assert!(!contains_bytes(v, b"SECRET_VAL_TWO"));
        assert!(!contains_bytes(v, b"META_ONE"));
    }

    // GET decrypts values and metadata.
    let get = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"alpha/1".to_vec(), b"missing".to_vec()],
            min_revision: reply.revision,
        })),
        ..Default::default()
    };
    let get_reply =
        kv::Reply::decode(awake.invoke(get.encode_to_vec()).await.unwrap().as_slice()).unwrap();
    assert_eq!(get_reply.code, 0, "{}", get_reply.message);
    assert_eq!(
        get_reply.items[0].value.as_ref().unwrap().value,
        b"SECRET_VAL_ONE"
    );
    assert_eq!(
        get_reply.items[0]
            .value
            .as_ref()
            .unwrap()
            .metadata
            .as_deref(),
        Some("{\"secret\":\"META_ONE\"}")
    );
    assert!(get_reply.items[1].value.is_none());

    // Native prefix LIST paginates across plaintext keys.
    let list1 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::List(kv::List {
            prefix: b"alpha/".to_vec(),
            after: None,
            limit: 1,
            min_revision: reply.revision,
        })),
        ..Default::default()
    };
    let list_reply1 = kv::Reply::decode(
        awake
            .invoke(list1.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(list_reply1.code, 0, "{}", list_reply1.message);
    assert_eq!(list_reply1.items.len(), 1);
    assert_eq!(list_reply1.items[0].key, b"alpha/1");
    assert_eq!(
        list_reply1.items[0]
            .value
            .as_ref()
            .unwrap()
            .metadata
            .as_deref(),
        Some("{\"secret\":\"META_ONE\"}")
    );
    assert_eq!(list_reply1.cursor.as_deref(), Some(b"alpha/1".as_slice()));

    let list2 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::List(kv::List {
            prefix: b"alpha/".to_vec(),
            after: list_reply1.cursor,
            limit: 1,
            min_revision: reply.revision,
        })),
        ..Default::default()
    };
    let list_reply2 = kv::Reply::decode(
        awake
            .invoke(list2.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(list_reply2.code, 0, "{}", list_reply2.message);
    assert_eq!(list_reply2.items.len(), 1);
    assert_eq!(list_reply2.items[0].key, b"alpha/2");
    assert!(list_reply2.cursor.is_none());
}

#[tokio::test]
async fn dek_rotation_decrypts_v1_and_encrypts_new_writes_with_v2() {
    let env = Env::new("tenant-a", "eu").await;
    let ns_id = "fedcba9876543210fedcba9876543210";
    let actor = seed_kv_namespace(&env.qs, ns_id, "tenant-a", "eu");
    let (states, placement) = start_volume_slots().await;
    let directory = Arc::new(kv::DirectoryView::new(env.qs.client.clone()));
    let crypto = Arc::new(
        ActorCrypto::new(
            env.resolver.clone(),
            Arc::new(QuicksilverTenantResolver::new(env.qs.client.clone())),
        )
        .with_metrics(env.metrics.clone()),
    );
    let rust = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory.clone()),
    )]));
    let host1 = make_host(
        &env.qs.admin,
        placement.clone(),
        crypto.clone(),
        rust.clone(),
        rust,
    );
    let awake1 = host1.acquire(&actor).await.unwrap();

    let put1 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k1", b"VALUE_V1".to_vec(), None, None, None).unwrap()],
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
    assert_eq!(rep1.code, 0, "{}", rep1.message);
    let key = (actor.namespace.clone(), actor.id.clone());
    let raw_v1 = states[0].lock().unwrap().actors[&key].kv[b"d/k1".as_slice()].clone();
    assert_eq!(peek_key_version(&raw_v1).unwrap().get(), 1);

    // Rotate tenant DEK from v1 to v2 and wake on a fresh host instance.
    let rotated = env
        .manager
        .rotate_dek("tenant-a", "eu", &env.kek, env.sim.as_ref())
        .await
        .unwrap();
    assert_eq!(rotated.active_version, 2);
    assert_eq!(host1.evict_tenant_region("tenant-a", "eu").await, 1);

    let rust2 = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory),
    )]));
    let host2 = make_host(&env.qs.admin, placement, crypto, rust2.clone(), rust2);
    let awake2 = host2.acquire(&actor).await.unwrap();

    let put2 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k2", b"VALUE_V2".to_vec(), None, None, None).unwrap()],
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
    assert_eq!(rep2.code, 0, "{}", rep2.message);
    let raw_v2 = states[0].lock().unwrap().actors[&key].kv[b"d/k2".as_slice()].clone();
    assert_eq!(peek_key_version(&raw_v2).unwrap().get(), 2);

    let get = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"k1".to_vec(), b"k2".to_vec()],
            min_revision: rep2.revision,
        })),
        ..Default::default()
    };
    let got =
        kv::Reply::decode(awake2.invoke(get.encode_to_vec()).await.unwrap().as_slice()).unwrap();
    assert_eq!(got.code, 0, "{}", got.message);
    assert_eq!(got.items[0].value.as_ref().unwrap().value, b"VALUE_V1");
    assert_eq!(got.items[1].value.as_ref().unwrap().value, b"VALUE_V2");
}

#[tokio::test]
async fn bit_flip_tampering_returns_data_loss_and_increments_metric() {
    let env = Env::new("tenant-a", "eu").await;

    // SQLite page tampering.
    let (sql_states, sql_placement) = start_volume_slots().await;
    let sql_crypto = Arc::new(
        ActorCrypto::new(
            env.resolver.clone(),
            Arc::new(StaticTenant {
                tenant_id: "tenant-a".into(),
                region: "eu".into(),
            }),
        )
        .with_metrics(env.metrics.clone()),
    );
    let storages1 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec1 = Arc::new(StorageCaptureExecutor {
        storages: storages1.clone(),
    });
    let sql_host1 = make_host(
        &env.qs.admin,
        sql_placement.clone(),
        sql_crypto.clone(),
        exec1.clone(),
        exec1,
    );
    let sql_actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_ccccccccccccccccccccccccca".into(),
        kind: Kind::Do as i32,
    };
    sql_host1.acquire(&sql_actor).await.unwrap();
    let storage1 = storages1.lock().unwrap()[&sql_actor.id].clone();
    storage1
        .sql(|tx| tx.execute_batch("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('hello');"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sql_host1.evict_tenant_region("tenant-a", "eu").await, 1);

    let sql_key = (sql_actor.namespace.clone(), sql_actor.id.clone());
    for state in &sql_states {
        if let Some(page) = state
            .lock()
            .unwrap()
            .actors
            .get_mut(&sql_key)
            .and_then(|s| s.kv.get_mut(0u32.to_be_bytes().as_slice()))
        {
            let last = page.len() - 1;
            page[last] ^= 0xff;
        }
    }
    let storages2 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec2 = Arc::new(StorageCaptureExecutor {
        storages: storages2.clone(),
    });
    let sql_host2 = make_host(
        &env.qs.admin,
        sql_placement,
        sql_crypto,
        exec2.clone(),
        exec2,
    );
    sql_host2.acquire(&sql_actor).await.unwrap();
    let storage2 = storages2.lock().unwrap()[&sql_actor.id].clone();
    let err = storage2
        .sql(|tx| tx.query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0)))
        .await
        .unwrap_err();
    assert!(
        matches!(err, volume::Error::Rpc(ref s) if s.code() == Code::DataLoss),
        "expected DataLoss for tampered SQLite page, got {err:?}"
    );
    assert_eq!(aead_failure_count(&env.qs.admin), 1);

    // KV value tampering.
    let ns_id = "11111111111111112222222222222222";
    let kv_actor = seed_kv_namespace(&env.qs, ns_id, "tenant-a", "eu");
    let (kv_states, kv_placement) = start_volume_slots().await;
    let directory = Arc::new(kv::DirectoryView::new(env.qs.client.clone()));
    let kv_crypto = Arc::new(
        ActorCrypto::new(
            env.resolver.clone(),
            Arc::new(QuicksilverTenantResolver::new(env.qs.client.clone())),
        )
        .with_metrics(env.metrics.clone()),
    );
    let rust = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory),
    )]));
    let kv_host = make_host(&env.qs.admin, kv_placement, kv_crypto, rust.clone(), rust);
    let awake = kv_host.acquire(&kv_actor).await.unwrap();
    let put = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k1", b"SECRET".to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep =
        kv::Reply::decode(awake.invoke(put.encode_to_vec()).await.unwrap().as_slice()).unwrap();
    assert_eq!(rep.code, 0);

    let kv_key = (kv_actor.namespace.clone(), kv_actor.id.clone());
    for state in &kv_states {
        if let Some(val) = state
            .lock()
            .unwrap()
            .actors
            .get_mut(&kv_key)
            .and_then(|s| s.kv.get_mut(b"d/k1".as_slice()))
        {
            let last = val.len() - 1;
            val[last] ^= 0x01;
        }
    }
    let get = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"k1".to_vec()],
            min_revision: rep.revision,
        })),
        ..Default::default()
    };
    let err = awake.invoke(get.encode_to_vec()).await.unwrap_err();
    assert!(
        matches!(err, Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::DataLoss),
        "expected DataLoss for tampered KV value, got {err:?}"
    );
    assert_eq!(aead_failure_count(&env.qs.admin), 2);
}

#[tokio::test]
async fn kms_outage_fails_closed_and_releases_volume_claim() {
    let env = Env::new("tenant-a", "eu").await;
    let (states, placement) = start_volume_slots().await;
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let storages = Arc::new(Mutex::new(BTreeMap::new()));
    let exec = Arc::new(StorageCaptureExecutor { storages });
    let host = make_host(&env.qs.admin, placement, crypto, exec.clone(), exec);
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_ddddddddddddddddddddddddda".into(),
        kind: Kind::Do as i32,
    };

    env.sim.set_unavailable(true);
    let err = match host.acquire(&actor).await {
        Err(err) => err,
        Ok(_) => panic!("cold wake must fail when KMS is unavailable"),
    };
    assert!(
        matches!(err, Error::Volume(volume::Error::Unavailable(_))),
        "expected Unavailable, got {err:?}"
    );
    assert_eq!(host.awake().await, 0);
    assert!(
        states.iter().any(|s| s.lock().unwrap().release_count >= 1),
        "claim must be released when DEK unwrap fails"
    );

    env.sim.set_unavailable(false);
    host.acquire(&actor).await.unwrap();
    assert_eq!(host.awake().await, 1);
}

#[tokio::test]
async fn revocation_stops_awake_actor_evicts_cache_and_refuses_wake() {
    let env = Env::new("tenant-a", "eu").await;
    let (_states, placement) = start_volume_slots().await;
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let storages = Arc::new(Mutex::new(BTreeMap::new()));
    let exec = Arc::new(StorageCaptureExecutor { storages });
    let host = make_host(&env.qs.admin, placement, crypto, exec.clone(), exec);
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_eeeeeeeeeeeeeeeeeeeeeeeeea".into(),
        kind: Kind::Do as i32,
    };
    let awake = host.acquire(&actor).await.unwrap();
    assert_eq!(host.awake().await, 1);
    assert_eq!(env.cache.len(), 1);

    env.manager.revoke("tenant-a", "eu").await.unwrap();
    assert_eq!(host.poll_revocations().await, 1);
    assert_eq!(host.awake().await, 0);
    assert!(env.cache.is_empty());
    assert!(!awake.serving());

    let err = match host.acquire(&actor).await {
        Err(err) => err,
        Ok(_) => panic!("wake after revocation must be refused"),
    };
    assert!(
        matches!(err, Error::Refused(_)),
        "expected Refused after revocation, got {err:?}"
    );
}

#[tokio::test]
async fn quicksilver_tenant_resolver_resolves_kv_d1_and_do() {
    let qs = MockQs::start().await;
    let (regions, topology) = make_topology();
    let resolver = QuicksilverTenantResolver::new(qs.client.clone());

    // KV
    let kv_actor = seed_kv_namespace(&qs, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "tenant-kv", "eu");
    assert_eq!(
        resolver.resolve(&kv_actor).await.unwrap(),
        ActorTenant {
            tenant_id: "tenant-kv".into(),
            region: "eu".into(),
        }
    );

    // D1
    let d1_id = ActorId::from_name(&regions, "eu", d1::NAMESPACE_ID, "db1")
        .unwrap()
        .to_string();
    let d1_record = d1::Database {
        version: d1::FORMAT_VERSION,
        owner: "tenant-d1".into(),
        name: "db1".into(),
        state: d1::State::Active as i32,
        created_at: 1,
    };
    qs.state
        .lock()
        .unwrap()
        .put(d1::key(&d1_id).unwrap(), d1_record.encode_to_vec());
    let d1_actor = d1::actor(&d1_id);
    assert_eq!(
        resolver.resolve(&d1_actor).await.unwrap(),
        ActorTenant {
            tenant_id: "tenant-d1".into(),
            region: "eu".into(),
        }
    );

    // DO
    let ns_id = "do-ns";
    let ns = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: "worker-1".into(),
        class: "Room".into(),
        kind: Kind::Do as i32,
    };
    let deployment = Deployment {
        worker_id: "worker-1".into(),
        state: DeployState::Live as i32,
        owner: "tenant-do".into(),
        ..Default::default()
    };
    qs.state
        .lock()
        .unwrap()
        .put(actors::topology_key("eu"), topology.encode_to_vec());
    qs.state
        .lock()
        .unwrap()
        .put(actors::actor_ns_key(ns_id), ns.encode_to_vec());
    qs.state.lock().unwrap().put(
        deploy::deployment_key("dep-1").unwrap(),
        deployment.encode_to_vec(),
    );
    qs.state
        .lock()
        .unwrap()
        .put(deploy::active_key("worker-1").unwrap(), b"dep-1".to_vec());
    let do_actor = pb::Actor {
        namespace: ns_id.into(),
        id: ActorId::from_name(&regions, "eu", ns_id, "room-1")
            .unwrap()
            .to_string(),
        kind: Kind::Do as i32,
    };
    assert_eq!(
        resolver.resolve(&do_actor).await.unwrap(),
        ActorTenant {
            tenant_id: "tenant-do".into(),
            region: "eu".into(),
        }
    );

    // Unsupported kind fails closed.
    let queue_actor = pb::Actor {
        namespace: "q".into(),
        id: d1_id,
        kind: Kind::Queue as i32,
    };
    assert!(matches!(
        resolver.resolve(&queue_actor).await,
        Err(CryptoError::InvalidInput(_))
    ));
}
