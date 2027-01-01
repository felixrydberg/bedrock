#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::crypto::{
    ActorCrypto, ActorTenant, ActorTenantResolver, QuicksilverTenantResolver,
};
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::serve::Actors;
use bedrock_compute::actors::storage::{SIZE_KEY, Storage};
use bedrock_compute::actors::volume::{self, Host, Slot};
use bedrock_compute::builtin::{cron_handler, d1_handler, kv_handler};
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, Instance, RustExecutor};
use bedrock_lib::actors::{self, ActorId, ActorNamespace, Dc, Kind, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes};
use bedrock_lib::client::Client;
use bedrock_lib::cron;
use bedrock_lib::crypto::aead::{MAGIC, peek_key_version};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::directory::{TenantKeyManager, TenantKeyResolver};
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};
use bedrock_lib::d1;
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::deploy;
use bedrock_lib::kv;
use bedrock_lib::replication::pb as rep_pb;
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use bedrock_lib::volume::actors_server::Actors as _;
use futures_util::Stream;
use prost::Message;
use tokio::sync::{Barrier, Notify};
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
    lease_live: bool,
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
    stall_release: Arc<AtomicBool>,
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
        if slot.lease_live && !slot.released {
            return Ok(Response::new(pb::Answer {
                refused: pb::Refusal::LeaseLive as i32,
                slot: Some(slot.slot()),
            }));
        }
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
                        slot.kv.insert(change.key.clone(), v.to_vec());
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
        let stall = self.state.lock().unwrap().stall_release.clone();
        if stall.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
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
            closed: Vec::new(),
            seals: 0,
        }))
    }

    async fn close(
        &self,
        _request: Request<pb::CloseRequest>,
    ) -> Result<Response<pb::CloseReply>, Status> {
        Ok(Response::new(pb::CloseReply::default()))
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

async fn wait_for_key(
    states: &[Arc<Mutex<VolumeState>>],
    actor_key: &(String, String),
    key: &[u8],
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ready = states.iter().all(|state| {
                state
                    .lock()
                    .unwrap()
                    .actors
                    .get(actor_key)
                    .is_some_and(|slot| slot.kv.contains_key(key))
            });
            if ready {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for key {key:?} on all replicas"));
}

async fn wait_for_key_version(
    states: &[Arc<Mutex<VolumeState>>],
    actor_key: &(String, String),
    key: &[u8],
    version: u32,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ready = states.iter().all(|state| {
                state
                    .lock()
                    .unwrap()
                    .actors
                    .get(actor_key)
                    .and_then(|slot| slot.kv.get(key))
                    .and_then(|raw| peek_key_version(raw).ok())
                    .is_some_and(|v| v.get() == version)
            });
            if ready {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for key {key:?} at version {version} on all replicas")
    });
}

async fn wait_for_absent(
    states: &[Arc<Mutex<VolumeState>>],
    actor_key: &(String, String),
    key: &[u8],
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let absent = states.iter().all(|state| {
                state
                    .lock()
                    .unwrap()
                    .actors
                    .get(actor_key)
                    .is_some_and(|slot| !slot.kv.contains_key(key))
            });
            if absent {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for key {key:?} removal on all replicas"));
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
    ActorHost::new(admin, "c1", "dc1", volume, placement, rust, sandbox, crypto)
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
            TenantKeyResolver::new(
                qs.client.clone(),
                cache.clone(),
                Arc::new(RegionKeyProviders::from(providers)),
            )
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

    // A 4-party barrier across the 3 MockVolume::reserve calls and KeyProvider::unwrap proves they execute concurrently.
    let barrier = Arc::new(Barrier::new(4));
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
    let resolver = Arc::new(TenantKeyResolver::new(
        qs.client.clone(),
        cache,
        Arc::new(RegionKeyProviders::from(providers)),
    ));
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
    wait_for_key(&states, &key, SIZE_KEY).await;
    wait_for_key(&states, &key, &0u32.to_be_bytes()).await;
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
    for expected in [
        b"m".as_slice(),
        b"d/alpha/1".as_slice(),
        b"d/alpha/2".as_slice(),
        b"d/beta/1".as_slice(),
        b"r/retry-1".as_slice(),
    ] {
        wait_for_key(&states, &key, expected).await;
    }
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
    assert!(
        !slot_kv.keys().any(|k| k.starts_with(b"e/")),
        "duplicate e/ event log keys were removed in #252"
    );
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
    wait_for_key(&states, &key, b"d/k1").await;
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
    wait_for_key(&states, &key, b"d/k2").await;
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
    wait_for_key(&sql_states, &sql_key, &0u32.to_be_bytes()).await;
    for state in &sql_states {
        let mut guard = state.lock().unwrap();
        let page = guard
            .actors
            .get_mut(&sql_key)
            .expect("SQLite actor slot must exist on replica")
            .kv
            .get_mut(0u32.to_be_bytes().as_slice())
            .expect("SQLite page 0 must exist on replica");
        let last = page.len() - 1;
        page[last] ^= 0xff;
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
    wait_for_key(&kv_states, &kv_key, b"d/k1").await;
    for state in &kv_states {
        let mut guard = state.lock().unwrap();
        let val = guard
            .actors
            .get_mut(&kv_key)
            .expect("KV actor slot must exist on replica")
            .kv
            .get_mut(b"d/k1".as_slice())
            .expect("KV key d/k1 must exist on replica");
        let last = val.len() - 1;
        val[last] ^= 0x01;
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
    let released = states
        .iter()
        .filter(|s| s.lock().unwrap().release_count >= 1)
        .count();
    assert!(
        released >= 2,
        "a quorum must release the claim when DEK unwrap fails, got {released}"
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
        matches!(
            err,
            Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::PermissionDenied
        ),
        "expected PermissionDenied after revocation, got {err:?}"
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
    // KV invalid actor ID and mismatched region fail closed.
    let bad_kv_id = pb::Actor {
        namespace: kv_actor.namespace.clone(),
        id: "not-a-valid-actor-id".into(),
        kind: Kind::Kv as i32,
    };
    assert!(matches!(
        resolver.resolve(&bad_kv_id).await,
        Err(CryptoError::InvalidInput(_))
    ));
    let us_topology = Topology {
        format_version: actors::FORMAT_VERSION,
        region: "us".into(),
        version: 1,
        dcs: vec![Dc {
            name: "dc1".into(),
            cells: vec!["c1".into()],
        }],
        ..Default::default()
    };
    let us_regions = BTreeMap::from([("us".into(), us_topology)]);
    let wrong_region_kv = pb::Actor {
        namespace: kv_actor.namespace.clone(),
        id: ActorId::from_name(&us_regions, "us", &kv_actor.namespace, "")
            .unwrap()
            .to_string(),
        kind: Kind::Kv as i32,
    };
    assert!(matches!(
        resolver.resolve(&wrong_region_kv).await,
        Err(CryptoError::InvalidInput(_))
    ));

    // D1
    let d1_id = ActorId::from_name(&regions, "eu", d1::NAMESPACE_ID, "db1")
        .unwrap()
        .to_string();
    let d1_record = d1::Database {
        version: d1::FORMAT_VERSION,
        owner: "tenant-d1".into(),
        name: "db1".into(),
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
    // D1 with unexpected namespace fails closed.
    let wrong_ns_d1 = pb::Actor {
        namespace: "wrong-namespace".into(),
        id: d1_id.clone(),
        kind: Kind::D1 as i32,
    };
    assert!(matches!(
        resolver.resolve(&wrong_ns_d1).await,
        Err(CryptoError::InvalidInput(_))
    ));

    // DO (resolves owner directly from ActorNamespace.owner, #241)
    let ns_id = "do-ns";
    let ns = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: "worker-1".into(),
        class: "Room".into(),
        kind: Kind::Do as i32,
        owner: "tenant-do".into(),
        region: String::new(),
    };
    qs.state
        .lock()
        .unwrap()
        .put(actors::topology_key("eu"), topology.encode_to_vec());
    qs.state
        .lock()
        .unwrap()
        .put(actors::actor_ns_key(ns_id), ns.encode_to_vec());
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
    // Workflow resolves from ActorNamespace.owner as well.
    let wf_ns_id = "wf-ns";
    let wf_ns = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: "worker-1".into(),
        class: "Flow".into(),
        kind: Kind::Workflow as i32,
        owner: "tenant-wf".into(),
        region: "eu".into(),
    };
    qs.state
        .lock()
        .unwrap()
        .put(actors::actor_ns_key(wf_ns_id), wf_ns.encode_to_vec());
    let wf_actor = pb::Actor {
        namespace: wf_ns_id.into(),
        id: ActorId::from_name(&regions, "eu", wf_ns_id, "run-1")
            .unwrap()
            .to_string(),
        kind: Kind::Workflow as i32,
    };
    assert_eq!(
        resolver.resolve(&wf_actor).await.unwrap(),
        ActorTenant {
            tenant_id: "tenant-wf".into(),
            region: "eu".into(),
        }
    );
    // DO namespace with wrong kind fails closed.
    let wrong_kind_ns = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: "worker-1".into(),
        class: "Queue".into(),
        kind: Kind::Queue as i32,
        owner: "tenant-do".into(),
        region: String::new(),
    };
    qs.state.lock().unwrap().put(
        actors::actor_ns_key("do-wrong-kind"),
        wrong_kind_ns.encode_to_vec(),
    );
    let wrong_kind_do = pb::Actor {
        namespace: "do-wrong-kind".into(),
        id: do_actor.id.clone(),
        kind: Kind::Do as i32,
    };
    assert!(matches!(
        resolver.resolve(&wrong_kind_do).await,
        Err(CryptoError::InvalidInput(_))
    ));
    // DO namespace with empty owner fails closed.
    let empty_owner_ns = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: "worker-2".into(),
        class: "Room".into(),
        kind: Kind::Do as i32,
        owner: String::new(),
        region: String::new(),
    };
    qs.state.lock().unwrap().put(
        actors::actor_ns_key("do-empty-owner"),
        empty_owner_ns.encode_to_vec(),
    );
    let empty_owner_do = pb::Actor {
        namespace: "do-empty-owner".into(),
        id: do_actor.id.clone(),
        kind: Kind::Do as i32,
    };
    assert!(matches!(
        resolver.resolve(&empty_owner_do).await,
        Err(CryptoError::Corruption(_))
    ));

    // Queue resolves from queue/{id}.
    let q_id = ActorId::from_name(&regions, "eu", bedrock_lib::queue::NAMESPACE_ID, "jobs")
        .unwrap()
        .to_string();
    let q_record = bedrock_lib::queue::Queue {
        version: bedrock_lib::queue::FORMAT_VERSION,
        owner: "tenant-q".into(),
        name: "jobs".into(),
        delivery_delay_s: 0,
        retention_s: bedrock_lib::queue::DEFAULT_RETENTION_S,
        consumer: None,
        created_at: 1,
    };
    qs.state.lock().unwrap().put(
        bedrock_lib::records::key::<bedrock_lib::queue::Queue>(&q_id).unwrap(),
        q_record.encode_to_vec(),
    );
    assert_eq!(
        resolver
            .resolve(&bedrock_lib::queue::actor(&q_id))
            .await
            .unwrap(),
        ActorTenant {
            tenant_id: "tenant-q".into(),
            region: "eu".into(),
        }
    );
    // Queue with unexpected namespace fails closed.
    assert!(matches!(
        resolver
            .resolve(&pb::Actor {
                namespace: "q".into(),
                id: q_id,
                kind: Kind::Queue as i32,
            })
            .await,
        Err(CryptoError::InvalidInput(_))
    ));

    // Cron resolves from cron/{id} in deployments namespace.
    let cron_id = ActorId::from_name(&regions, "eu", bedrock_lib::cron::NAMESPACE_ID, "w1")
        .unwrap()
        .to_string();
    qs.state.lock().unwrap().put(
        deploy::cron_owner_key(&cron_id).unwrap(),
        b"tenant-cron".to_vec(),
    );
    assert_eq!(
        resolver
            .resolve(&bedrock_lib::cron::actor(&cron_id))
            .await
            .unwrap(),
        ActorTenant {
            tenant_id: "tenant-cron".into(),
            region: "eu".into(),
        }
    );
    // Cron with unexpected namespace fails closed.
    assert!(matches!(
        resolver
            .resolve(&pb::Actor {
                namespace: "wrong".into(),
                id: cron_id,
                kind: Kind::Cron as i32,
            })
            .await,
        Err(CryptoError::InvalidInput(_))
    ));
}

#[tokio::test]
async fn key_version_header_bit_flip_returns_data_loss_and_increments_metric() {
    let env = Env::new("tenant-a", "eu").await;

    // SQLite page key_version bit-flip (v1 -> v3, absent from tenant key record).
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
        id: "eu_fffffffffffffffffffffffffa".into(),
        kind: Kind::Do as i32,
    };
    sql_host1.acquire(&sql_actor).await.unwrap();
    let storage1 = storages1.lock().unwrap()[&sql_actor.id].clone();
    storage1
        .sql(|tx| tx.execute_batch("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('secret');"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sql_host1.evict_tenant_region("tenant-a", "eu").await, 1);

    let sql_key = (sql_actor.namespace.clone(), sql_actor.id.clone());
    wait_for_key(&sql_states, &sql_key, &0u32.to_be_bytes()).await;
    for state in &sql_states {
        let mut guard = state.lock().unwrap();
        let page = guard
            .actors
            .get_mut(&sql_key)
            .expect("SQLite actor slot must exist on replica")
            .kv
            .get_mut(0u32.to_be_bytes().as_slice())
            .expect("SQLite page 0 must exist on replica");
        // Header bytes 6..10 hold big-endian key_version (0x00000001 -> 0x00000003).
        page[9] ^= 0x02;
        assert_eq!(peek_key_version(page).unwrap().get(), 3);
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
        "expected DataLoss for key_version bit-flip on SQLite page, got {err:?}"
    );
    assert_eq!(aead_failure_count(&env.qs.admin), 1);

    // KV value key_version bit-flip: both absent version (v1 -> v3) and invalid version (v1 -> v0).
    let ns_id = "22222222222222223333333333333333";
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
            changes: vec![
                kv::put("k1", b"SECRET_1".to_vec(), None, None, None).unwrap(),
                kv::put("k2", b"SECRET_2".to_vec(), None, None, None).unwrap(),
            ],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep =
        kv::Reply::decode(awake.invoke(put.encode_to_vec()).await.unwrap().as_slice()).unwrap();
    assert_eq!(rep.code, 0);

    let kv_key = (kv_actor.namespace.clone(), kv_actor.id.clone());
    wait_for_key(&kv_states, &kv_key, b"d/k1").await;
    wait_for_key(&kv_states, &kv_key, b"d/k2").await;
    for state in &kv_states {
        let mut guard = state.lock().unwrap();
        let slot = guard
            .actors
            .get_mut(&kv_key)
            .expect("KV actor slot must exist on replica");
        slot.kv
            .get_mut(b"d/k1".as_slice())
            .expect("KV key d/k1 must exist on replica")[9] ^= 0x02;
        slot.kv
            .get_mut(b"d/k2".as_slice())
            .expect("KV key d/k2 must exist on replica")[9] ^= 0x01;
    }

    let get_k1 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"k1".to_vec()],
            min_revision: rep.revision,
        })),
        ..Default::default()
    };
    let err = awake.invoke(get_k1.encode_to_vec()).await.unwrap_err();
    assert!(
        matches!(err, Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::DataLoss),
        "expected DataLoss for key_version v1->v3 flip, got {err:?}"
    );
    assert_eq!(aead_failure_count(&env.qs.admin), 2);

    // Re-acquire after the prior volume error stopped the instance, then test v1 -> v0.
    let awake = kv_host.acquire(&kv_actor).await.unwrap();
    let get_k2 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"k2".to_vec()],
            min_revision: rep.revision,
        })),
        ..Default::default()
    };
    let err = awake.invoke(get_k2.encode_to_vec()).await.unwrap_err();
    assert!(
        matches!(err, Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::DataLoss),
        "expected DataLoss for key_version v1->v0 flip, got {err:?}"
    );
    assert_eq!(aead_failure_count(&env.qs.admin), 3);
}

#[tokio::test]
async fn sqlite_dek_rotation_and_size_key_tamper() {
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
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_ggggggggggggggggggggggggga".into(),
        kind: Kind::Do as i32,
    };
    let key = (actor.namespace.clone(), actor.id.clone());

    // Write multiple pages under DEK v1.
    let storages1 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec1 = Arc::new(StorageCaptureExecutor {
        storages: storages1.clone(),
    });
    let host1 = make_host(
        &env.qs.admin,
        placement.clone(),
        crypto.clone(),
        exec1.clone(),
        exec1,
    );
    host1.acquire(&actor).await.unwrap();
    let storage1 = storages1.lock().unwrap()[&actor.id].clone();
    storage1
        .sql(|tx| {
            tx.execute_batch(
                "CREATE TABLE t1 (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
                 WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 200)
                 INSERT INTO t1 SELECT n, printf('%0200d', n) FROM c;",
            )
        })
        .await
        .unwrap()
        .unwrap();
    wait_for_key(&states, &key, SIZE_KEY).await;
    wait_for_key(&states, &key, &0u32.to_be_bytes()).await;
    {
        let slot_kv = &states[0].lock().unwrap().actors[&key].kv;
        assert_eq!(peek_key_version(&slot_kv[SIZE_KEY]).unwrap().get(), 1);
        for (k, v) in slot_kv {
            if k.len() == 4 {
                assert_eq!(peek_key_version(v).unwrap().get(), 1);
            }
        }
    }

    // Rotate DEK to v2, evict host1, wake on host2, read v1 rows and write v2 rows.
    let rotated = env
        .manager
        .rotate_dek("tenant-a", "eu", &env.kek, env.sim.as_ref())
        .await
        .unwrap();
    assert_eq!(rotated.active_version, 2);
    assert_eq!(host1.evict_tenant_region("tenant-a", "eu").await, 1);

    let storages2 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec2 = Arc::new(StorageCaptureExecutor {
        storages: storages2.clone(),
    });
    let host2 = make_host(
        &env.qs.admin,
        placement.clone(),
        crypto.clone(),
        exec2.clone(),
        exec2,
    );
    host2.acquire(&actor).await.unwrap();
    let storage2 = storages2.lock().unwrap()[&actor.id].clone();
    let count: i64 = storage2
        .sql(|tx| tx.query_row("SELECT count(*) FROM t1", [], |r| r.get(0)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 200);
    storage2
        .sql(|tx| {
            tx.execute_batch(
                "CREATE TABLE t2 (body TEXT NOT NULL);
                 INSERT INTO t2 VALUES ('ROTATED_V2_MARKER');",
            )
        })
        .await
        .unwrap()
        .unwrap();
    wait_for_key_version(&states, &key, SIZE_KEY, 2).await;
    {
        let slot_kv = &states[0].lock().unwrap().actors[&key].kv;
        assert_eq!(peek_key_version(&slot_kv[SIZE_KEY]).unwrap().get(), 2);
        let mut v1_pages = 0usize;
        let mut v2_pages = 0usize;
        for (k, v) in slot_kv {
            if k.len() == 4 {
                assert!(!contains_bytes(v, b"ROTATED_V2_MARKER"));
                match peek_key_version(v).unwrap().get() {
                    1 => v1_pages += 1,
                    2 => v2_pages += 1,
                    other => panic!("unexpected page key version {other}"),
                }
            }
        }
        assert!(v1_pages >= 1, "untouched v1 pages should remain at v1");
        assert!(v2_pages >= 1, "new/modified pages must be encrypted at v2");
    }

    // Reopen on host3 and verify both v1 and v2 tables read back cleanly.
    assert_eq!(host2.evict_tenant_region("tenant-a", "eu").await, 1);
    let storages3 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec3 = Arc::new(StorageCaptureExecutor {
        storages: storages3.clone(),
    });
    let host3 = make_host(
        &env.qs.admin,
        placement.clone(),
        crypto.clone(),
        exec3.clone(),
        exec3,
    );
    host3.acquire(&actor).await.unwrap();
    let storage3 = storages3.lock().unwrap()[&actor.id].clone();
    let (count_reopened, body): (i64, String) = storage3
        .sql(|tx| {
            let c: i64 = tx.query_row("SELECT count(*) FROM t1", [], |r| r.get(0))?;
            let b: String = tx.query_row("SELECT body FROM t2", [], |r| r.get(0))?;
            Ok((c, b))
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count_reopened, 200);
    assert_eq!(body, "ROTATED_V2_MARKER");

    // Tamper SIZE_KEY and verify DataLoss + aead_failures increment on open.
    assert_eq!(host3.evict_tenant_region("tenant-a", "eu").await, 1);
    wait_for_key(&states, &key, SIZE_KEY).await;
    for state in &states {
        let mut guard = state.lock().unwrap();
        let size_val = guard
            .actors
            .get_mut(&key)
            .expect("SQLite actor slot must exist on replica")
            .kv
            .get_mut(SIZE_KEY)
            .expect("SIZE_KEY must exist on replica");
        let last = size_val.len() - 1;
        size_val[last] ^= 0xff;
    }
    let storages4 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec4 = Arc::new(StorageCaptureExecutor {
        storages: storages4.clone(),
    });
    let host4 = make_host(&env.qs.admin, placement, crypto, exec4.clone(), exec4);
    host4.acquire(&actor).await.unwrap();
    let storage4 = storages4.lock().unwrap()[&actor.id].clone();
    let err = storage4
        .sql(|tx| tx.query_row("SELECT body FROM t2", [], |r| r.get::<_, String>(0)))
        .await
        .unwrap_err();
    assert!(
        matches!(err, volume::Error::Rpc(ref s) if s.code() == Code::DataLoss),
        "expected DataLoss for tampered SIZE_KEY, got {err:?}"
    );
    assert_eq!(aead_failure_count(&env.qs.admin), 1);
}

#[tokio::test]
async fn serve_invoke_reply_preserves_permission_denied_and_data_loss_codes() {
    let env = Env::new("tenant-a", "eu").await;
    let ns_id = "44444444444444445555555555555555";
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
    let rust1 = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory.clone()),
    )]));
    let host1 = make_host(
        &env.qs.admin,
        placement.clone(),
        crypto.clone(),
        rust1.clone(),
        rust1,
    );
    let service1 = Actors::new(
        host1.clone(),
        pb::Holder {
            cell: "c1".into(),
            host: "compute-serve-1".into(),
        },
    );

    // Put k1 under DEK v1 through Actors::invoke.
    let put1 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k1", b"V1_SECRET".to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let reply = service1
        .invoke(Request::new(pb::InvokeRequest {
            actor: Some(actor.clone()),
            payload: put1.encode_to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.code, 0, "{}", reply.message);
    let kv_rep1 = kv::Reply::decode(reply.payload.as_slice()).unwrap();
    assert_eq!(kv_rep1.code, 0, "{}", kv_rep1.message);

    // Tamper d/k1 and verify Actors::invoke surfaces Code::DataLoss.
    let key = (actor.namespace.clone(), actor.id.clone());
    wait_for_key(&states, &key, b"d/k1").await;
    let orig_k1 = states[0].lock().unwrap().actors[&key].kv[b"d/k1".as_slice()].clone();
    for state in &states {
        let mut guard = state.lock().unwrap();
        let val = guard
            .actors
            .get_mut(&key)
            .expect("KV actor slot must exist on replica")
            .kv
            .get_mut(b"d/k1".as_slice())
            .expect("KV key d/k1 must exist on replica");
        let last = val.len() - 1;
        val[last] ^= 0x80;
    }
    let get_k1 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"k1".to_vec()],
            min_revision: kv_rep1.revision,
        })),
        ..Default::default()
    };
    let tamper_reply = service1
        .invoke(Request::new(pb::InvokeRequest {
            actor: Some(actor.clone()),
            payload: get_k1.encode_to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        tamper_reply.code,
        Code::DataLoss as i32,
        "expected DataLoss in InvokeReply, got {} ({})",
        tamper_reply.code,
        tamper_reply.message
    );

    // Restore d/k1, rotate DEK to v2, and rewrite k2 on host1 so META is v2 while d/k1 stays v1.
    for state in &states {
        let mut guard = state.lock().unwrap();
        let slot = guard
            .actors
            .get_mut(&key)
            .expect("KV actor slot must exist on replica");
        slot.kv.insert(b"d/k1".to_vec(), orig_k1.clone());
    }
    env.manager
        .rotate_dek("tenant-a", "eu", &env.kek, env.sim.as_ref())
        .await
        .unwrap();
    let put2 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k2", b"V2_SECRET".to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let reply_v2 = service1
        .invoke(Request::new(pb::InvokeRequest {
            actor: Some(actor.clone()),
            payload: put2.encode_to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply_v2.code, 0, "{}", reply_v2.message);
    let kv_rep2 = kv::Reply::decode(reply_v2.payload.as_slice()).unwrap();
    host1.evict_tenant_region("tenant-a", "eu").await;

    // Wake warm on service2 reading only k2 (v2 META + v2 row), so service2 caches only v2.
    let rust2 = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory),
    )]));
    let host2 = make_host(&env.qs.admin, placement, crypto, rust2.clone(), rust2);
    let service2 = Actors::new(
        host2.clone(),
        pb::Holder {
            cell: "c1".into(),
            host: "compute-serve-2".into(),
        },
    );
    let get_k2 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"k2".to_vec()],
            min_revision: kv_rep2.revision,
        })),
        ..Default::default()
    };
    let reply2 = service2
        .invoke(Request::new(pb::InvokeRequest {
            actor: Some(actor.clone()),
            payload: get_k2.encode_to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply2.code, 0, "{}", reply2.message);
    assert_eq!(host2.awake().await, 1);

    // Revoke tenant without polling; warm actor reading v1 key fails with PermissionDenied.
    env.manager.revoke("tenant-a", "eu").await.unwrap();
    let warm_revoked = service2
        .invoke(Request::new(pb::InvokeRequest {
            actor: Some(actor.clone()),
            payload: get_k1.encode_to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        warm_revoked.code,
        Code::PermissionDenied as i32,
        "expected PermissionDenied for warm actor on revocation, got {} ({})",
        warm_revoked.code,
        warm_revoked.message
    );

    // Cold wake on a fresh actor for the revoked tenant also returns PermissionDenied.
    let cold_actor = seed_kv_namespace(
        &env.qs,
        "66666666666666667777777777777777",
        "tenant-a",
        "eu",
    );
    let cold_revoked = service2
        .invoke(Request::new(pb::InvokeRequest {
            actor: Some(cold_actor),
            payload: get_k1.encode_to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        cold_revoked.code,
        Code::PermissionDenied as i32,
        "expected PermissionDenied for cold wake on revocation, got {} ({})",
        cold_revoked.code,
        cold_revoked.message
    );
}

/// A database that was never created answers as a deleted one, though no tenant's key can wake its actor.
#[tokio::test]
async fn a_d1_database_without_a_record_answers_404_and_never_starts() {
    let env = Env::new("tenant-a", "eu").await;
    let (_states, placement) = start_volume_slots().await;
    let client = env.qs.client.clone();
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(QuicksilverTenantResolver::new(client.clone())),
    ));
    let rust = Arc::new(RustExecutor::new([(Kind::D1, d1_handler(client.clone()))]));
    let host = make_host(&env.qs.admin, placement, crypto, rust.clone(), rust);
    let service = Actors::new(host.clone(), pb::Holder::default())
        .with_kv(Arc::new(kv::DirectoryView::new(client)));
    let (regions, _) = make_topology();
    let id = ActorId::from_name(&regions, "eu", d1::NAMESPACE_ID, "db")
        .unwrap()
        .to_string();
    let query = || {
        let payload = pb::HttpRequest {
            method: "POST".into(),
            url: "/query".into(),
            body: br#"{"sql":"SELECT 1"}"#.to_vec(),
            ..Default::default()
        };
        service.invoke(Request::new(pb::InvokeRequest {
            actor: Some(d1::actor(&id)),
            payload: payload.encode_to_vec(),
            owner: "tenant-b".into(),
            ..Default::default()
        }))
    };

    let reply = query().await.unwrap().into_inner();
    assert_eq!(reply.code, 0, "{}", reply.message);
    let response = pb::HttpResponse::decode(reply.payload.as_slice()).unwrap();
    let body = String::from_utf8(response.body).unwrap();
    assert_eq!(response.status, 404, "{body}");
    assert!(body.contains(r#""code":7404"#), "{body}");
    assert_eq!(host.awake().await, 0);

    // One that exists is not reported missing because its tenant has no key.
    let record = d1::Database {
        version: d1::FORMAT_VERSION,
        owner: "tenant-b".into(),
        name: "db".into(),
        created_at: 1,
    };
    let key = d1::key(&id).unwrap();
    env.qs
        .state
        .lock()
        .unwrap()
        .put(key, record.encode_to_vec());
    let reply = query().await.unwrap().into_inner();
    assert_ne!(reply.code, 0);
    assert_eq!(host.awake().await, 0);
}

#[tokio::test]
async fn cron_state_is_encrypted_at_rest_and_tamper_checked() {
    const CRON: &str = "0 0 1 1 *";
    let env = Env::new("tenant-a", "eu").await;
    let (states, placement) = start_volume_slots().await;
    let client = env.qs.client.clone();
    let (regions, _) = make_topology();
    let id = ActorId::from_name(&regions, "eu", cron::NAMESPACE_ID, "w1")
        .unwrap()
        .to_string();
    let deployment = deploy::Deployment {
        worker_id: "w1".into(),
        owner: "tenant-a".into(),
        state: deploy::State::Live as i32,
        settings: deploy::Settings {
            crons: vec![CRON.into()],
            cron_region: "eu".into(),
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };
    let marker = deploy::cron_key("w1").unwrap();
    for (key, value) in [
        (deploy::cron_owner_key(&id).unwrap(), b"tenant-a".to_vec()),
        (marker.clone(), id.clone().into_bytes()),
        (deploy::active_key("w1").unwrap(), b"dep1".to_vec()),
        (
            deploy::deployment_key("dep1").unwrap(),
            deployment.encode_to_vec(),
        ),
    ] {
        env.qs.state.lock().unwrap().put(key, value);
    }
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(QuicksilverTenantResolver::new(client.clone())),
    ));
    let workers = Arc::new(RustExecutor::new([]));
    let rust = Arc::new(RustExecutor::new([(
        Kind::Cron,
        cron_handler(client, workers),
    )]));
    let host = make_host(&env.qs.admin, placement, crypto, rust.clone(), rust);
    let actor = cron::actor(&id);
    let request = cron::Request {
        worker: "w1".into(),
        ..Default::default()
    }
    .encode_to_vec();

    let awake = host.acquire(&actor).await.unwrap();
    awake.invoke(request.clone()).await.unwrap();
    let key = (actor.namespace.clone(), actor.id.clone());
    wait_for_key(&states, &key, b"s").await;
    let flip = || {
        for state in &states {
            let mut guard = state.lock().unwrap();
            let slot = guard.actors.get_mut(&key).unwrap();
            let sealed = slot.kv.get_mut(b"s".as_slice()).unwrap();
            assert!(sealed.starts_with(MAGIC));
            assert!(!contains_bytes(sealed, CRON.as_bytes()));
            *sealed.last_mut().unwrap() ^= 0x01;
        }
    };

    flip();
    let err = awake.invoke(request.clone()).await.unwrap_err();
    assert!(
        matches!(err, Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::DataLoss),
        "expected DataLoss for tampered cron state, got {err:?}"
    );

    // Restored, it opens: without the Worker's record, only the stored state still names the Worker.
    flip();
    env.qs.state.lock().unwrap().entries.remove(&marker);
    let awake = host.acquire(&actor).await.unwrap();
    awake.invoke(request).await.unwrap();
}

struct BlockingExecutor {
    block_actor_id: String,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

struct BlockingInstance {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Instance for BlockingInstance {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(request)
    }
}

#[async_trait]
impl Executor for BlockingExecutor {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        if let ExecutionSpec::Actor { actor, .. } = spec
            && actor.id == self.block_actor_id
        {
            return Ok(Box::new(BlockingInstance {
                entered: self.entered.clone(),
                release: self.release.clone(),
            }));
        }
        Ok(Box::new(NoopInstance))
    }
}

struct GatedUnwrapProvider {
    inner: Arc<SimKeyProvider>,
    gate_on_call: usize,
    calls: AtomicUsize,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl KeyProvider for GatedUnwrapProvider {
    fn provider_name(&self) -> &'static str {
        self.inner.provider_name()
    }

    async fn wrap(&self, kek_ref: &KekRef, dek: &Dek) -> Result<WrappedDek, CryptoError> {
        self.inner.wrap(kek_ref, dek).await
    }

    async fn unwrap(&self, kek_ref: &KekRef, wrapped: &WrappedDek) -> Result<Dek, CryptoError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == self.gate_on_call {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.unwrap(kek_ref, wrapped).await
    }
}

#[tokio::test]
async fn concurrent_revocation_during_in_flight_request_avoids_hol_stall_and_subkey_repopulation() {
    // Part 1: One slow in-flight request on actor_a (tenant-a) must not stall eviction of
    // actor_b (tenant-b) across distinct tenants in poll_revocations.
    let env = Env::new("tenant-a", "eu").await;
    env.manager
        .provision("tenant-b", "eu", &env.kek, env.sim.as_ref())
        .await
        .unwrap();
    let (_states, placement) = start_volume_slots().await;
    struct ActorMapTenant;
    #[async_trait]
    impl ActorTenantResolver for ActorMapTenant {
        async fn resolve(&self, actor: &pb::Actor) -> Result<ActorTenant, CryptoError> {
            let tenant_id = if actor.namespace == "ns-b" {
                "tenant-b"
            } else {
                "tenant-a"
            };
            Ok(ActorTenant {
                tenant_id: tenant_id.into(),
                region: "eu".into(),
            })
        }
    }
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(ActorMapTenant),
    ));
    let actor_a = pb::Actor {
        namespace: "ns".into(),
        id: "eu_aaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        kind: Kind::Do as i32,
    };
    let actor_b = pb::Actor {
        namespace: "ns-b".into(),
        id: "eu_bbbbbbbbbbbbbbbbbbbbbbbbba".into(),
        kind: Kind::Do as i32,
    };
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let exec = Arc::new(BlockingExecutor {
        block_actor_id: actor_a.id.clone(),
        entered: entered.clone(),
        release: release.clone(),
    });
    let host = make_host(&env.qs.admin, placement, crypto, exec.clone(), exec);
    let awake_a = host.acquire(&actor_a).await.unwrap();
    let awake_b = host.acquire(&actor_b).await.unwrap();
    assert_eq!(host.awake().await, 2);

    let awake_a_task = awake_a.clone();
    let invoke_task = tokio::spawn(async move { awake_a_task.invoke(b"slow".to_vec()).await });
    entered.notified().await;

    env.manager.revoke("tenant-a", "eu").await.unwrap();
    env.manager.revoke("tenant-b", "eu").await.unwrap();
    let host_evict = host.clone();
    let evict_task = tokio::spawn(async move { host_evict.poll_revocations().await });

    // tenant-b's actor_b must stop serving while tenant-a's actor_a is still blocked.
    tokio::time::timeout(Duration::from_secs(5), async {
        while awake_b.serving() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("eviction of tenant-b must not be head-of-line blocked by tenant-a");
    assert!(!awake_b.serving());

    release.notify_one();
    assert_eq!(evict_task.await.unwrap(), 2);
    let invoke_err = invoke_task.await.unwrap().unwrap_err();
    assert!(
        matches!(invoke_err, Error::Volume(volume::Error::Fenced(_))),
        "expected Fenced for revoked in-flight request, got {invoke_err:?}"
    );
    assert_eq!(host.awake().await, 0);

    // Part 2: Eviction racing with an in-flight subkey_for(v1) must never re-populate the ring.
    let qs = MockQs::start().await;
    let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let kek = KekRef::new("sim://eu/kek-1").unwrap();
    let manager = TenantKeyManager::new(qs.client.clone(), qs.bulks.clone());
    manager
        .provision("tenant-b", "eu", &kek, sim.as_ref())
        .await
        .unwrap();
    let (_sql_states, sql_placement) = start_volume_slots().await;
    let cache1 = Arc::new(DekCache::new(DekCacheConfig::default()));
    let providers1: BTreeMap<String, Arc<dyn KeyProvider>> =
        BTreeMap::from([("eu".into(), sim.clone() as Arc<dyn KeyProvider>)]);
    let resolver1 = Arc::new(TenantKeyResolver::new(
        qs.client.clone(),
        cache1,
        Arc::new(RegionKeyProviders::from(providers1)),
    ));
    let crypto1 = Arc::new(ActorCrypto::new(
        resolver1,
        Arc::new(StaticTenant {
            tenant_id: "tenant-b".into(),
            region: "eu".into(),
        }),
    ));
    let sql_actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_hhhhhhhhhhhhhhhhhhhhhhhhha".into(),
        kind: Kind::Do as i32,
    };
    let storages1 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec1 = Arc::new(StorageCaptureExecutor {
        storages: storages1.clone(),
    });
    let host1 = make_host(
        &qs.admin,
        sql_placement.clone(),
        crypto1,
        exec1.clone(),
        exec1,
    );
    host1.acquire(&sql_actor).await.unwrap();
    let storage1 = storages1.lock().unwrap()[&sql_actor.id].clone();
    storage1
        .sql(|tx| tx.execute_batch("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('v1_data');"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(host1.evict_tenant_region("tenant-b", "eu").await, 1);

    // Rotate to v2 so waking on host2 caches v2 and must resolve v1 on first SQLite read.
    manager
        .rotate_dek("tenant-b", "eu", &kek, sim.as_ref())
        .await
        .unwrap();
    let v1_entered = Arc::new(Notify::new());
    let v1_release = Arc::new(Notify::new());
    let gated = Arc::new(GatedUnwrapProvider {
        inner: sim.clone(),
        gate_on_call: 2,
        calls: AtomicUsize::new(0),
        entered: v1_entered.clone(),
        release: v1_release.clone(),
    });
    let cache2 = Arc::new(DekCache::new(DekCacheConfig::default()));
    let providers2: BTreeMap<String, Arc<dyn KeyProvider>> =
        BTreeMap::from([("eu".into(), gated.clone() as Arc<dyn KeyProvider>)]);
    let resolver2 = Arc::new(TenantKeyResolver::new(
        qs.client.clone(),
        cache2,
        Arc::new(RegionKeyProviders::from(providers2)),
    ));
    let crypto2 = Arc::new(ActorCrypto::new(
        resolver2,
        Arc::new(StaticTenant {
            tenant_id: "tenant-b".into(),
            region: "eu".into(),
        }),
    ));
    let storages2 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec2 = Arc::new(StorageCaptureExecutor {
        storages: storages2.clone(),
    });
    let host2 = make_host(&qs.admin, sql_placement, crypto2, exec2.clone(), exec2);
    host2.acquire(&sql_actor).await.unwrap();
    assert_eq!(gated.calls.load(Ordering::SeqCst), 1);

    let storage2 = storages2.lock().unwrap()[&sql_actor.id].clone();
    let storage2_read = storage2.clone();
    let read_task = tokio::spawn(async move {
        storage2_read
            .sql(|tx| tx.query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0)))
            .await
    });
    v1_entered.notified().await;

    // Evict while subkey_for(v1) is awaiting key_resolver.resolve, then release the unwrap.
    assert_eq!(host2.evict_tenant_region("tenant-b", "eu").await, 1);
    v1_release.notify_one();

    let err = read_task.await.unwrap().unwrap_err();
    assert!(
        matches!(err, volume::Error::Rpc(ref s) if s.code() == Code::PermissionDenied),
        "expected PermissionDenied when eviction raced with subkey_for, got {err:?}"
    );
    // Subsequent access must stay evicted and never invoke the KMS provider again.
    let err2 = storage2
        .sql(|tx| tx.query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0)))
        .await
        .unwrap_err();
    assert!(
        matches!(err2, volume::Error::Rpc(ref s) if s.code() == Code::PermissionDenied),
        "expected PermissionDenied on evicted ring, got {err2:?}"
    );
    assert_eq!(gated.calls.load(Ordering::SeqCst), 2);
}

#[derive(Clone, PartialEq, Message)]
struct TestKvRow {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    revision: u64,
    #[prost(message, optional, tag = "3")]
    value: Option<kv::Stored>,
}

#[derive(Clone, PartialEq, Message)]
struct TestKvRetained {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    revision: u64,
    #[prost(uint64, tag = "3")]
    committed_at: u64,
    #[prost(uint64, tag = "4")]
    expires_at: u64,
    #[prost(message, optional, tag = "5")]
    write: Option<kv::Write>,
    #[prost(uint32, tag = "6")]
    written_keys: u32,
}

#[tokio::test]
async fn kv_quota_retry_and_cleanup_under_encryption() {
    let env = Env::new("tenant-a", "eu").await;
    let ns_id = "88888888888888889999999999999999";
    let (regions, topology) = make_topology();
    env.qs
        .state
        .lock()
        .unwrap()
        .put(actors::topology_key("eu"), topology.encode_to_vec());
    let record = kv::Record {
        format_version: kv::FORMAT_VERSION,
        id: ns_id.into(),
        tenant: "tenant-a".into(),
        title: "quota-test".into(),
        home_region: "eu".into(),
        storage: kv::storage_id(ns_id),
        cache_ttl_seconds: kv::CACHE_TTL_SECONDS,
        storage_bytes: Some(80),
        ..Default::default()
    };
    env.qs
        .state
        .lock()
        .unwrap()
        .put(kv::namespace_key(ns_id), record.encode_to_vec());
    let actor = kv::actor(&regions, "eu", ns_id).unwrap();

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
    let host = make_host(&env.qs.admin, placement, crypto.clone(), rust.clone(), rust);
    let awake = host.acquire(&actor).await.unwrap();

    // 1. Write with retry identity and relative TTL.
    let put1 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            retry: Some("idem-1".into()),
            changes: vec![kv::put("k_exp", vec![b'A'; 40], None, None, Some(60)).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep1 =
        kv::Reply::decode(awake.invoke(put1.encode_to_vec()).await.unwrap().as_slice()).unwrap();
    assert_eq!(rep1.code, 0, "{}", rep1.message);
    assert_eq!(rep1.revision, 1);

    // 2. Duplicate retry returns the original encrypted retry reply without advancing revision.
    let dup = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            retry: Some("idem-1".into()),
            changes: vec![kv::put("other", b"X".to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep_dup =
        kv::Reply::decode(awake.invoke(dup.encode_to_vec()).await.unwrap().as_slice()).unwrap();
    assert_eq!(rep_dup.code, 0, "{}", rep_dup.message);
    assert_eq!(rep_dup.revision, rep1.revision);
    assert_eq!(rep_dup.committed_at, rep1.committed_at);
    assert_eq!(rep_dup.written_keys, rep1.written_keys);

    let key = (actor.namespace.clone(), actor.id.clone());
    assert!(
        !states[0].lock().unwrap().actors[&key]
            .kv
            .contains_key(b"d/other".as_slice())
    );

    // 3. Quota enforcement rejects writes pushing bytes over 80, while replacing k_exp succeeds.
    let put_big = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k_big", vec![b'B'; 40], None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep_quota = kv::Reply::decode(
        awake
            .invoke(put_big.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep_quota.code, Code::ResourceExhausted as i32);

    let replace = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k_exp", vec![b'C'; 40], None, None, Some(60)).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep2 = kv::Reply::decode(
        awake
            .invoke(replace.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep2.code, 0, "{}", rep2.message);
    assert_eq!(rep2.revision, 2);

    // 4. Backdate encrypted d/k_exp and r/idem-1 so Compact cleans both and reclaims quota.
    let ring = crypto.unwrap_for_actor(&actor).await.unwrap();
    wait_for_key(&states, &key, b"d/k_exp").await;
    wait_for_key(&states, &key, b"r/idem-1").await;
    let (raw_row, raw_retry) = {
        let slot_kv = &states[0].lock().unwrap().actors[&key].kv;
        (
            slot_kv[b"d/k_exp".as_slice()].clone(),
            slot_kv[b"r/idem-1".as_slice()].clone(),
        )
    };
    let plain_row = ring
        .decrypt_kv_value(ns_id, b"k_exp", &raw_row)
        .await
        .unwrap();
    let mut row = TestKvRow::decode(plain_row.as_slice()).unwrap();
    // 1_000_000_000 is in the past and keeps the same 5-byte protobuf varint length as current Unix seconds.
    row.value.as_mut().unwrap().expiration = 1_000_000_000;
    let enc_row = ring
        .encrypt_kv_value(ns_id, b"k_exp", &row.encode_to_vec())
        .await
        .unwrap();

    let plain_retry = ring.decrypt_meta(b"r/idem-1", &raw_retry).await.unwrap();
    let mut retry_ret = TestKvRetained::decode(plain_retry.as_slice()).unwrap();
    retry_ret.committed_at = 1_000;
    retry_ret.expires_at = 1_000 + kv::RETRY_MS;
    let enc_retry = ring
        .encrypt_meta(b"r/idem-1", &retry_ret.encode_to_vec())
        .await
        .unwrap();

    for state in &states {
        let mut guard = state.lock().unwrap();
        let slot = guard.actors.get_mut(&key).unwrap();
        slot.kv.insert(b"d/k_exp".to_vec(), enc_row.clone());
        slot.kv.insert(b"r/idem-1".to_vec(), enc_retry.clone());
    }

    let compact = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Compact(true)),
        ..Default::default()
    };
    let compact_rep = kv::Reply::decode(
        awake
            .invoke(compact.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(compact_rep.code, 0, "{}", compact_rep.message);
    assert_eq!(compact_rep.revision, 2);
    wait_for_absent(&states, &key, b"d/k_exp").await;
    wait_for_absent(&states, &key, b"r/idem-1").await;
    wait_for_key(&states, &key, b"m").await;
    {
        let slot_kv = &states[0].lock().unwrap().actors[&key].kv;
        assert!(!slot_kv.contains_key(b"d/k_exp".as_slice()));
        assert!(!slot_kv.contains_key(b"r/idem-1".as_slice()));
        assert!(slot_kv[b"m".as_slice()].starts_with(MAGIC));
    }

    // 5. After encrypted cleanup reclaimed quota, writing k_big now succeeds and decrypts cleanly.
    let rep_after = kv::Reply::decode(
        awake
            .invoke(put_big.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep_after.code, 0, "{}", rep_after.message);
    let get_big = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"k_big".to_vec()],
            min_revision: rep_after.revision,
        })),
        ..Default::default()
    };
    let got_big = kv::Reply::decode(
        awake
            .invoke(get_big.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(got_big.code, 0, "{}", got_big.message);
    assert_eq!(
        got_big.items[0].value.as_ref().unwrap().value,
        vec![b'B'; 40]
    );
}

#[tokio::test]
async fn sql_until_interrupts_on_decrypt_meta_and_decrypt_page_timeout() {
    let qs = MockQs::start().await;
    let sim = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let kek = KekRef::new("sim://eu/kek-1").unwrap();
    let manager = TenantKeyManager::new(qs.client.clone(), qs.bulks.clone());
    manager
        .provision("tenant-a", "eu", &kek, sim.as_ref())
        .await
        .unwrap();

    // First write encrypted SQLite state with DEK v1.
    let (states, placement) = start_volume_slots().await;
    let cache1 = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver1 = Arc::new(TenantKeyResolver::new(
        qs.client.clone(),
        cache1,
        Arc::new(RegionKeyProviders::from(BTreeMap::from([(
            "eu".into(),
            sim.clone() as Arc<dyn KeyProvider>,
        )]))),
    ));
    let crypto1 = Arc::new(ActorCrypto::new(
        resolver1.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let storages1 = Arc::new(Mutex::new(BTreeMap::new()));
    let exec1 = Arc::new(StorageCaptureExecutor {
        storages: storages1.clone(),
    });
    let host1 = make_host(&qs.admin, placement.clone(), crypto1, exec1.clone(), exec1);
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_fffffffffffffffffffffffffa".into(),
        kind: Kind::Do as i32,
    };
    host1.acquire(&actor).await.unwrap();
    let storage1 = storages1.lock().unwrap()[&actor.id].clone();
    storage1
        .sql(|tx| tx.execute_batch("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('v1');"))
        .await
        .unwrap()
        .unwrap();
    let crypto_v1 = ActorCrypto::new(
        resolver1.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    );
    let ring_v1 = crypto_v1.unwrap_for_actor(&actor).await.unwrap();
    // Rotate to DEK v2 so cold hosts wake with v2 while older ciphertext still needs v1 unwrap.
    manager
        .rotate_dek("tenant-a", "eu", &kek, sim.as_ref())
        .await
        .unwrap();
    assert_eq!(host1.evict_tenant_region("tenant-a", "eu").await, 1);

    // Helper: fresh host whose provider blocks on call #2 (call #1 = wake v2, call #2 = v1 unwrap).
    let run_gated_timeout = || {
        let qs_admin = qs.admin.clone();
        let qs_client = qs.client.clone();
        let sim = sim.clone();
        let placement = placement.clone();
        let actor = actor.clone();
        async move {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let gated = Arc::new(GatedUnwrapProvider {
                inner: sim,
                gate_on_call: 2,
                calls: AtomicUsize::new(0),
                entered: entered.clone(),
                release: release.clone(),
            });
            let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
            let resolver = Arc::new(TenantKeyResolver::new(
                qs_client,
                cache,
                Arc::new(RegionKeyProviders::from(BTreeMap::from([(
                    "eu".into(),
                    gated.clone() as Arc<dyn KeyProvider>,
                )]))),
            ));
            let crypto = Arc::new(ActorCrypto::new(
                resolver,
                Arc::new(StaticTenant {
                    tenant_id: "tenant-a".into(),
                    region: "eu".into(),
                }),
            ));
            let storages = Arc::new(Mutex::new(BTreeMap::new()));
            let exec = Arc::new(StorageCaptureExecutor {
                storages: storages.clone(),
            });
            let host = make_host(&qs_admin, placement, crypto, exec.clone(), exec);
            host.acquire(&actor).await.unwrap();
            assert_eq!(gated.calls.load(Ordering::SeqCst), 1);
            let storage = storages.lock().unwrap()[&actor.id].clone();
            let deadline_offset = Duration::from_secs(30);
            let at = bedrock_lib::monotonic_now() + deadline_offset;
            let task = tokio::spawn(async move {
                storage
                    .sql_until(at, |tx| {
                        tx.query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0))
                    })
                    .await
                    .unwrap()
            });
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .expect("sql_until must reach the gated v1 unwrap before timing out");
            assert!(
                !task.is_finished(),
                "sql_until must remain pending while the v1 unwrap gate is closed"
            );
            tokio::time::pause();
            tokio::time::advance(deadline_offset + Duration::from_secs(1)).await;
            let res = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("sql_until must interrupt at its deadline without releasing the gate")
                .unwrap();
            tokio::time::resume();
            assert_eq!(gated.calls.load(Ordering::SeqCst), 2);
            release.notify_waiters();
            res.unwrap_err().sqlite_error_code()
        }
    };

    // Case 1: SIZE_KEY decrypt_meta blocks past a future deadline -> SQLITE_INTERRUPT.
    assert_eq!(
        run_gated_timeout().await,
        Some(rusqlite::ErrorCode::OperationInterrupted)
    );

    // Case 2: Re-encrypt only SIZE_KEY under v2 (warmed on wake) while SQLite pages stay on v1,
    // proving the timeout interrupts inside decrypt_page rather than SIZE_KEY or a pre-SQL check.
    let key = (actor.namespace.clone(), actor.id.clone());
    wait_for_key(&states, &key, SIZE_KEY).await;
    let size_enc_v1 = states[0].lock().unwrap().actors[&key].kv[SIZE_KEY].clone();
    let size_plain = ring_v1.decrypt_meta(SIZE_KEY, &size_enc_v1).await.unwrap();
    let crypto_v2 = ActorCrypto::new(
        resolver1,
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    );
    let ring_v2 = crypto_v2.unwrap_for_actor(&actor).await.unwrap();
    let size_enc_v2 = ring_v2.encrypt_meta(SIZE_KEY, &size_plain).await.unwrap();
    for state in &states {
        let mut guard = state.lock().unwrap();
        let slot = guard
            .actors
            .get_mut(&key)
            .expect("SQLite actor slot must exist on replica");
        slot.kv.insert(SIZE_KEY.to_vec(), size_enc_v2.clone());
    }
    assert_eq!(
        run_gated_timeout().await,
        Some(rusqlite::ErrorCode::OperationInterrupted)
    );
}

#[tokio::test]
async fn kv_cleanup_defers_on_kms_unavailable_and_retries_after_recovery() {
    let env = Env::new("tenant-a", "eu").await;
    let ns_id = "66666666666666667777777777777777";
    let actor = seed_kv_namespace(&env.qs, ns_id, "tenant-a", "eu");
    let (states, placement) = start_volume_slots().await;
    let directory = Arc::new(kv::DirectoryView::new(env.qs.client.clone()));
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(QuicksilverTenantResolver::new(env.qs.client.clone())),
    ));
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

    // Write an unexpired entry under DEK v1, keep its v1 ring, then rotate to v2 and write
    // another key so META (`m`) is encrypted under v2 while `d/k_exp` stays on v1.
    let put_exp = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k_exp", vec![b'E'; 16], None, None, Some(60)).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep1 = kv::Reply::decode(
        awake1
            .invoke(put_exp.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep1.code, 0, "{}", rep1.message);

    let key = (actor.namespace.clone(), actor.id.clone());
    wait_for_key(&states, &key, b"d/k_exp").await;
    let ring_v1 = crypto.unwrap_for_actor(&actor).await.unwrap();
    let raw_row = states[0].lock().unwrap().actors[&key].kv[b"d/k_exp".as_slice()].clone();
    let plain_row = ring_v1
        .decrypt_kv_value(ns_id, b"k_exp", &raw_row)
        .await
        .unwrap();

    env.manager
        .rotate_dek("tenant-a", "eu", &env.kek, env.sim.as_ref())
        .await
        .unwrap();
    assert_eq!(host1.evict_tenant_region("tenant-a", "eu").await, 1);

    let rust2 = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory.clone()),
    )]));
    let host2 = make_host(
        &env.qs.admin,
        placement.clone(),
        crypto.clone(),
        rust2.clone(),
        rust2,
    );
    let awake2 = host2.acquire(&actor).await.unwrap();
    let put_v2 = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k_v2", b"warm".to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep_v2 = kv::Reply::decode(
        awake2
            .invoke(put_v2.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep_v2.code, 0, "{}", rep_v2.message);
    wait_for_key_version(&states, &key, b"m", 2).await;

    // Backdate `d/k_exp` (still encrypted under v1), then evict and wake host3 with only v2 cached.
    let mut row = TestKvRow::decode(plain_row.as_slice()).unwrap();
    row.value.as_mut().unwrap().expiration = 1_000_000_000;
    let enc_row = ring_v1
        .encrypt_kv_value(ns_id, b"k_exp", &row.encode_to_vec())
        .await
        .unwrap();
    for state in &states {
        let mut guard = state.lock().unwrap();
        let slot = guard
            .actors
            .get_mut(&key)
            .expect("KV actor slot must exist on replica");
        slot.kv.insert(b"d/k_exp".to_vec(), enc_row.clone());
    }
    assert_eq!(host2.evict_tenant_region("tenant-a", "eu").await, 1);

    let rust3 = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory),
    )]));
    let host3 = make_host(&env.qs.admin, placement, crypto, rust3.clone(), rust3);
    let awake3 = host3.acquire(&actor).await.unwrap();
    env.sim.set_unavailable(true);

    let put_new = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("k_new", b"ok".to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep2 = kv::Reply::decode(
        awake3
            .invoke(put_new.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep2.code, 0, "{}", rep2.message);
    wait_for_key(&states, &key, b"d/k_new").await;
    assert!(
        states[0].lock().unwrap().actors[&key]
            .kv
            .contains_key(b"d/k_exp".as_slice()),
        "expired v1 row cleanup must be deferred while KMS is unavailable"
    );

    // Once KMS recovers, Compact retries cleanup and removes the expired v1 row.
    env.sim.set_unavailable(false);
    let compact = kv::Request {
        tenant: "tenant-a".into(),
        operation: Some(kv::request::Operation::Compact(true)),
        ..Default::default()
    };
    let compact_rep = kv::Reply::decode(
        awake3
            .invoke(compact.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(compact_rep.code, 0, "{}", compact_rep.message);
    wait_for_absent(&states, &key, b"d/k_exp").await;
}

#[tokio::test]
async fn redirect_returns_immediately_when_kms_unwrap_hangs() {
    let env = Env::new("tenant-a", "eu").await;
    let (states, placement) = start_volume_slots().await;
    let actor = pb::Actor {
        namespace: "ns-redir".into(),
        id: "eu_bbbbbbbbbbbbbbbbbbbbbbbbba".into(),
        kind: Kind::Do as i32,
    };
    let key = (actor.namespace.clone(), actor.id.clone());
    for state in &states {
        let mut guard = state.lock().unwrap();
        let slot = guard.actors.entry(key.clone()).or_default();
        slot.released = false;
        slot.lease_live = true;
        slot.holder = Some(pb::Holder {
            cell: "eu-1a".into(),
            host: "other-host".into(),
        });
    }

    let entered = Arc::new(Notify::new());
    let never_release = Arc::new(Notify::new());
    let gated = Arc::new(GatedUnwrapProvider {
        inner: env.sim.clone(),
        gate_on_call: 1,
        calls: AtomicUsize::new(0),
        entered: entered.clone(),
        release: never_release,
    });
    let resolver = Arc::new(TenantKeyResolver::new(
        env.qs.client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        Arc::new(RegionKeyProviders::from(BTreeMap::from([(
            "eu".into(),
            gated as Arc<dyn KeyProvider>,
        )]))),
    ));
    let crypto = Arc::new(ActorCrypto::new(
        resolver,
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let exec = Arc::new(StorageCaptureExecutor {
        storages: Arc::new(Mutex::new(BTreeMap::new())),
    });
    let host = make_host(&env.qs.admin, placement, crypto, exec.clone(), exec);

    let res = tokio::time::timeout(Duration::from_millis(500), host.acquire(&actor))
        .await
        .expect("redirect must not wait for a hanging KMS unwrap");
    match res {
        Err(Error::Redirect(ref h)) if h.host == "other-host" => {}
        Err(err) => panic!("expected Redirect to other-host, got {err}"),
        Ok(_) => panic!("expected Redirect to other-host, got Ok"),
    }
}

#[tokio::test]
async fn sqlite_values_moved_to_another_page_or_actor_are_refused() {
    let env = Env::new("tenant-a", "eu").await;
    let (states, placement) = start_volume_slots().await;
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let open = || {
        let storages = Arc::new(Mutex::new(BTreeMap::new()));
        let exec = Arc::new(StorageCaptureExecutor {
            storages: storages.clone(),
        });
        (
            make_host(
                &env.qs.admin,
                placement.clone(),
                crypto.clone(),
                exec.clone(),
                exec,
            ),
            storages,
        )
    };
    let actor = |namespace: &str, id: &str| pb::Actor {
        namespace: namespace.into(),
        id: id.into(),
        kind: Kind::Do as i32,
    };
    let fill = "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
        WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 400)
        INSERT INTO t SELECT n, printf('%0200d', n) FROM c;";
    let read = "SELECT sum(length(body)) FROM t";
    let id = "eu_ccccccccccccccccccccccccca";
    let other = "eu_ddddddddddddddddddddddddda";

    // (label, namespace, target_key, source_actor, source_key, expect_ok)
    let cases = [
        (
            "nothing moved",
            "ns0",
            1u32.to_be_bytes().to_vec(),
            ("ns0", id),
            1u32.to_be_bytes().to_vec(),
            true,
        ),
        (
            "page 2 over page 1",
            "ns1",
            1u32.to_be_bytes().to_vec(),
            ("ns1", id),
            2u32.to_be_bytes().to_vec(),
            false,
        ),
        (
            "another actor's page 1",
            "ns2",
            1u32.to_be_bytes().to_vec(),
            ("ns2", other),
            1u32.to_be_bytes().to_vec(),
            false,
        ),
        (
            "another actor's size metadata",
            "ns3",
            SIZE_KEY.to_vec(),
            ("ns3", other),
            SIZE_KEY.to_vec(),
            false,
        ),
    ];
    for (what, namespace, to, from_actor, from, expect_ok) in cases {
        for a in [actor(namespace, id), actor(from_actor.0, from_actor.1)] {
            let (host, storages) = open();
            if states[0]
                .lock()
                .unwrap()
                .actors
                .get(&(a.namespace.clone(), a.id.clone()))
                .is_some_and(|s| !s.kv.is_empty())
            {
                continue;
            }
            host.acquire(&a).await.unwrap();
            let storage = storages.lock().unwrap()[&a.id].clone();
            storage
                .sql(move |tx| tx.execute_batch(fill))
                .await
                .unwrap()
                .unwrap();
            wait_for_key(
                &states,
                &(a.namespace.clone(), a.id.clone()),
                &1u32.to_be_bytes(),
            )
            .await;
            wait_for_key(&states, &(a.namespace.clone(), a.id.clone()), SIZE_KEY).await;
            host.evict_tenant_region("tenant-a", "eu").await;
        }
        for state in &states {
            let mut guard = state.lock().unwrap();
            let bytes = guard.actors[&(from_actor.0.to_owned(), from_actor.1.to_owned())].kv
                [from.as_slice()]
            .clone();
            let target = guard
                .actors
                .get_mut(&(namespace.to_owned(), id.to_owned()))
                .unwrap();
            target.kv.insert(to.clone(), bytes);
        }
        let (host, storages) = open();
        host.acquire(&actor(namespace, id)).await.unwrap();
        let storage = storages.lock().unwrap()[id].clone();
        let got = storage
            .sql(move |tx| tx.query_row(read, [], |r| r.get::<_, i64>(0)))
            .await;
        if expect_ok {
            assert_eq!(got.unwrap().unwrap(), 80_000, "{what}");
        } else {
            assert!(
                matches!(&got, Err(volume::Error::Rpc(status)) if status.code() == Code::DataLoss),
                "{what}: expected DataLoss, got {got:?}"
            );
        }
        host.evict_tenant_region("tenant-a", "eu").await;
    }
}

#[tokio::test]
async fn wake_crypto_failure_bounds_writer_release_and_returns_crypto_error() {
    let env = Env::new("tenant-a", "eu").await;
    let (states, placement) = start_volume_slots().await;
    for state in &states {
        state
            .lock()
            .unwrap()
            .stall_release
            .store(true, Ordering::SeqCst);
    }
    env.manager.revoke("tenant-a", "eu").await.unwrap();

    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let exec = Arc::new(StorageCaptureExecutor {
        storages: Arc::new(Mutex::new(BTreeMap::new())),
    });
    let host = make_host(&env.qs.admin, placement, crypto, exec.clone(), exec);
    let actor = pb::Actor {
        namespace: "ns-stall".into(),
        id: "eu_eeeeeeeeeeeeeeeeeeeeeeeeea".into(),
        kind: Kind::Do as i32,
    };

    let res = tokio::time::timeout(Duration::from_secs(5), host.acquire(&actor))
        .await
        .expect("wake crypto failure cleanup must be bounded below the 5 s control deadline");
    match res {
        Err(Error::Volume(volume::Error::Rpc(status))) => {
            assert_eq!(status.code(), Code::PermissionDenied, "{status}");
        }
        Err(other) => panic!("expected PermissionDenied from revoked key, got {other}"),
        Ok(_) => panic!("expected PermissionDenied from revoked key, got Ok"),
    }
}

/// The actor's event holds its input gate, so the stopping host's watcher holds its wake lock, which the host's own poll
/// skips.
#[tokio::test]
async fn a_revocation_reaches_an_actor_that_drains_at_shutdown() {
    let env = Env::new("tenant-a", "eu").await;
    let (_states, placement) = start_volume_slots().await;
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_iiiiiiiiiiiiiiiiiiiiiiiiia".into(),
        kind: Kind::Do as i32,
    };
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let exec = Arc::new(BlockingExecutor {
        block_actor_id: actor.id.clone(),
        entered: entered.clone(),
        release: release.clone(),
    });
    let host = make_host(&env.qs.admin, placement, crypto, exec.clone(), exec);
    let awake = host.acquire(&actor).await.unwrap();
    let running = tokio::spawn({
        let awake = awake.clone();
        async move { awake.invoke(b"slow".to_vec()).await }
    });
    entered.notified().await;

    let stopping = tokio::spawn({
        let host = host.clone();
        async move { host.stop().await }
    });
    tokio::time::timeout(Duration::from_secs(2), awake.wait_watcher_locked())
        .await
        .expect("the watcher must acquire the wake lock while draining");
    assert!(awake.serving(), "the event drains");
    env.manager.revoke("tenant-a", "eu").await.unwrap();
    assert_eq!(host.poll_revocations().await, 0);
    tokio::time::timeout(Duration::from_secs(2), async {
        while awake.serving() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a revocation must reach an actor that drains");
    assert!(env.cache.is_empty());

    release.notify_one();
    let error = running.await.unwrap().unwrap_err();
    assert!(
        matches!(error, Error::Volume(volume::Error::Fenced(_))),
        "{error:?}"
    );
    stopping.await.unwrap();
    assert_eq!(host.awake().await, 0);
}

#[tokio::test]
async fn a_revocation_reaches_an_actor_that_drains_during_delete() {
    let env = Env::new("tenant-a", "eu").await;
    let (_states, placement) = start_volume_slots().await;
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(StaticTenant {
            tenant_id: "tenant-a".into(),
            region: "eu".into(),
        }),
    ));
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: "eu_jjjjjjjjjjjjjjjjjjjjjjjjja".into(),
        kind: Kind::Do as i32,
    };
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let captured: Arc<Mutex<Option<Storage>>> = Arc::new(Mutex::new(None));
    struct CapturingBlockingExecutor {
        storage: Arc<Mutex<Option<Storage>>>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }
    #[async_trait]
    impl Executor for CapturingBlockingExecutor {
        async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
            if let ExecutionSpec::Actor { storage, .. } = spec {
                *self.storage.lock().unwrap() = Some(storage);
            }
            Ok(Box::new(BlockingInstance {
                entered: self.entered.clone(),
                release: self.release.clone(),
            }))
        }
    }
    let exec = Arc::new(CapturingBlockingExecutor {
        storage: captured.clone(),
        entered: entered.clone(),
        release: release.clone(),
    });
    let host = make_host(&env.qs.admin, placement, crypto, exec.clone(), exec);
    let awake = host.acquire(&actor).await.unwrap();
    let storage = captured
        .lock()
        .unwrap()
        .clone()
        .expect("actor storage captured");
    storage
        .sql(|tx| tx.execute_batch("CREATE TABLE t (x TEXT); INSERT INTO t VALUES ('secret');"))
        .await
        .unwrap()
        .unwrap();
    assert!(!env.cache.is_empty());

    let running = tokio::spawn({
        let awake = awake.clone();
        async move { awake.invoke(b"slow".to_vec()).await }
    });
    entered.notified().await;

    let deleting = tokio::spawn({
        let host = host.clone();
        let actor = actor.clone();
        async move { host.delete(&actor).await }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while awake.serving() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("delete must stop serving and wait on the running request");

    env.manager.revoke("tenant-a", "eu").await.unwrap();
    assert_eq!(host.poll_revocations().await, 0);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match storage
                .sql(|tx| tx.query_row("SELECT x FROM t", [], |r| r.get::<_, String>(0)))
                .await
            {
                Err(volume::Error::Rpc(status)) if status.code() == Code::PermissionDenied => {
                    break;
                }
                Ok(Ok(value)) => {
                    assert_eq!(value, "secret");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(volume::Error::Fenced(_)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                other => panic!("unexpected storage result while draining delete: {other:?}"),
            }
        }
    })
    .await
    .expect("key invalidation must reach an actor draining in delete before release");
    assert!(env.cache.is_empty());

    drop(storage);
    captured.lock().unwrap().take();
    release.notify_one();
    let error = running.await.unwrap().unwrap_err();
    assert!(
        matches!(error, Error::Volume(volume::Error::Fenced(_))),
        "{error:?}"
    );
    deleting.await.unwrap().unwrap();
    assert_eq!(host.awake().await, 0);
}

/// As when OpenBao refuses the node's token: the actor needs a key version it has not cached.
#[tokio::test]
async fn an_unavailable_kms_fails_an_event_but_keeps_the_actor_awake() {
    let env = Env::new("tenant-a", "eu").await;
    let actor = seed_kv_namespace(
        &env.qs,
        "88888888888888889999999999999999",
        "tenant-a",
        "eu",
    );
    let (_states, placement) = start_volume_slots().await;
    let directory = Arc::new(kv::DirectoryView::new(env.qs.client.clone()));
    let crypto = Arc::new(ActorCrypto::new(
        env.resolver.clone(),
        Arc::new(QuicksilverTenantResolver::new(env.qs.client.clone())),
    ));
    let rust = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&env.qs.admin, directory),
    )]));
    let host = make_host(&env.qs.admin, placement, crypto, rust.clone(), rust);
    let request = |operation| {
        kv::Request {
            tenant: "tenant-a".into(),
            operation: Some(operation),
            ..Default::default()
        }
        .encode_to_vec()
    };
    let put = request(kv::request::Operation::Write(kv::Write {
        changes: vec![kv::put("k", b"v".to_vec(), None, None, None).unwrap()],
        ..Default::default()
    }));
    let get = request(kv::request::Operation::Get(kv::Get {
        keys: vec![b"k".to_vec()],
        min_revision: 0,
    }));
    let awake = host.acquire(&actor).await.unwrap();
    awake.invoke(put).await.unwrap();

    // It wakes with version 2, and its rows need version 1.
    env.manager
        .rotate_dek("tenant-a", "eu", &env.kek, env.sim.as_ref())
        .await
        .unwrap();
    assert_eq!(host.evict_tenant_region("tenant-a", "eu").await, 1);
    let awake = host.acquire(&actor).await.unwrap();
    env.sim.set_unavailable(true);
    let error = awake.invoke(get.clone()).await.unwrap_err();
    assert!(
        matches!(error, Error::Volume(volume::Error::NoKey(_))),
        "{error:?}"
    );
    assert!(awake.serving());

    env.sim.set_unavailable(false);
    let reply = awake.invoke(get).await.unwrap();
    let reply = kv::Reply::decode(reply.as_slice()).unwrap();
    assert_eq!(reply.items[0].value.as_ref().unwrap().value, b"v");
}
