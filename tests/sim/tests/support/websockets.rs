//! Real volume, actor, callback and HTTP transports; only control-plane hints are fixed.
use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bedrock_compute::actors::crypto::{ActorCrypto, ActorTenant, ActorTenantResolver};
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::serve::Actors;
use bedrock_compute::actors::volume::{Host, Slot};
use bedrock_compute::runtime::{Error, Executor, RustExecutor};
use bedrock_compute::sandbox::Workers;
use bedrock_gateway::actors::{Dispatch, Router};
use bedrock_gateway::deployments::Deployments;
use bedrock_gateway::sockets::Sockets;
use bedrock_lib::admin::Admin;
use bedrock_lib::client::{Client, Location};
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::replication::pb as rp;
use bedrock_lib::storage::{
    KeyRange, Scan, Snapshot, StorageEngine, StorageResult, WriteBatch, WriteOp,
};
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use bedrock_lib::websockets::Limits;
use bedrock_volume::serve::Service;
use bedrock_volume::store::Store;
use hyper_util::rt::TokioIo;
use prost::Message;
use tokio::sync::Notify;
use tonic::{Request, Response, Status, Streaming};

struct StaticTenant;

#[async_trait]
impl ActorTenantResolver for StaticTenant {
    async fn resolve(
        &self,
        _actor: &pb::Actor,
    ) -> Result<ActorTenant, bedrock_lib::crypto::CryptoError> {
        Ok(ActorTenant {
            tenant_id: "t1".into(),
            region: "eu".into(),
        })
    }
}

async fn test_actor_crypto() -> Arc<ActorCrypto> {
    use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
    use bedrock_lib::crypto::directory::TenantKeyResolver;
    use bedrock_lib::crypto::records::{KeyVersionEntry, RecordState, TenantKeyRecord};
    use bedrock_lib::crypto::sim::SimKeyProvider;
    use bedrock_lib::crypto::{Dek, KekRef, KeyProvider, KeyVersion, RegionKeyProviders};

    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers = Arc::new(RegionKeyProviders::new().with_region("eu", provider.clone()));
    let kek_ref = KekRef::new("sim://eu/k1").unwrap();
    let wrapped = provider.wrap(&kek_ref, &Dek::generate()).await.unwrap();
    let record = TenantKeyRecord {
        tenant_id: "t1".into(),
        region: "eu".into(),
        active_version: KeyVersion::first().get(),
        state: RecordState::Active as i32,
        versions: vec![KeyVersionEntry {
            key_version: KeyVersion::first().get(),
            kek_ref: kek_ref.as_str().to_owned(),
            wrapped_dek: wrapped.into_bytes(),
            created_at_ms: bedrock_lib::wall_ms(),
        }],
        updated_at_ms: bedrock_lib::wall_ms(),
    };
    let records = Arc::new(Mutex::new(BTreeMap::from([(
        ("t1".to_owned(), "eu".to_owned()),
        record,
    )])));
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = Arc::new(TenantKeyResolver::in_memory(cache, providers, records));
    Arc::new(ActorCrypto::new(resolver, Arc::new(StaticTenant)))
}

#[derive(Default)]
struct DurabilityState {
    logs: BTreeMap<(u16, Vec<u8>), Vec<String>>,
    upgrades: Vec<BTreeMap<String, BTreeSet<u16>>>,
}
/// Snapshots the real durable-write ledger before an HTTP 101 is handed to hyper.
#[derive(Default)]
pub struct Durability(Mutex<DurabilityState>);
impl Durability {
    fn copies(&self, id: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .logs
            .iter()
            .filter(|(_, ids)| ids.iter().any(|stored| stored == id))
            .map(|((slot, _), _)| *slot)
            .collect::<BTreeSet<_>>()
            .len()
    }
    fn response_ready(&self) {
        let mut state = self.0.lock().unwrap();
        let mut durable: BTreeMap<String, BTreeSet<u16>> = BTreeMap::new();
        for ((slot, _), ids) in &state.logs {
            for id in ids {
                durable.entry(id.clone()).or_default().insert(*slot);
            }
        }
        state.upgrades.push(durable);
    }
    pub fn copies_before_first_upgrade(&self, id: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .upgrades
            .first()
            .and_then(|snapshot| snapshot.get(id))
            .map_or(0, BTreeSet::len)
    }
}
/// Observes successful adapter writes, before Store can acknowledge them. It never fabricates durability.
struct ObservedEngine {
    inner: Arc<dyn StorageEngine>,
    slot: u16,
    observer: Arc<Durability>,
}
impl StorageEngine for ObservedEngine {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        self.inner.scan(range)
    }
    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        // Serialize observation with the underlying write: concurrent actor batches must not
        // reorder a successful delete and put in the ledger after returning from the adapter.
        let mut state = self.observer.0.lock().unwrap();
        let ops = batch.ops.clone();
        self.inner.write(batch)?;
        for op in ops {
            match op {
                WriteOp::Put { key, value } => {
                    let ids = bedrock_volume::store::prefix_len(&key)
                        .filter(|&len| key[len..].starts_with(b"log/") && key.len() == len + 12)
                        .and_then(|_| pb::Entry::decode(value.as_slice()).ok())
                        .into_iter()
                        .flat_map(|entry| entry.changes)
                        .filter_map(|change| {
                            let value = change.value?;
                            if !value.starts_with(bedrock_lib::crypto::aead::MAGIC) {
                                return None;
                            }
                            let id = change.key.strip_prefix(b"bedrock/socket/")?;
                            let id = std::str::from_utf8(id).ok()?;
                            (!id.is_empty()).then(|| id.to_owned())
                        })
                        .collect::<Vec<_>>();
                    state.logs.remove(&(self.slot, key.clone()));
                    if !ids.is_empty() {
                        state.logs.insert((self.slot, key), ids);
                    }
                }
                WriteOp::Delete { key } => {
                    state.logs.remove(&(self.slot, key));
                }
                WriteOp::DeleteRange(range) => {
                    state
                        .logs
                        .retain(|(slot, key), _| *slot != self.slot || !range.contains(key));
                }
            }
        }
        Ok(())
    }
    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.inner.revision(name)
    }
    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
        self.inner.snapshot()
    }
    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
        self.inner.restore(from)
    }
    fn disk_usage(&self) -> StorageResult<u64> {
        self.inner.disk_usage()
    }
    fn health(&self) -> StorageResult<()> {
        self.inner.health()
    }
}

/// The client's connection an object's request event came with, which its code is to accept.
pub fn offered(payload: &[u8]) -> Option<pb::SocketConnection> {
    let request = pb::HttpRequest::decode(payload).ok()?;
    request.socket.map(|connection| *connection)
}

/// The answer of an event that accepted it.
pub fn switching() -> Vec<u8> {
    let response = pb::HttpResponse {
        status: 101,
        accepted: true,
        ..Default::default()
    };
    response.encode_to_vec()
}

pub fn actor() -> pb::Actor {
    pb::Actor {
        namespace: "sockets".into(),
        id: format!("eu_{}a", "b".repeat(25)),
        kind: 0,
    }
}
fn member(name: &str, service: &str, address: String) -> rp::Member {
    rp::Member {
        node_id: name.into(),
        service: service.into(),
        cell: "cell".into(),
        dc: "dc".into(),
        region: "eu".into(),
        address,
        roles: vec![service.into()],
        status: rp::member::Status::Ready as i32,
        ..Default::default()
    }
}

pub async fn listen(port: u16) -> tokio::net::TcpListener {
    #[cfg(not(madsim))]
    let address = {
        let _ = port;
        "127.0.0.1:0".to_owned()
    };
    #[cfg(madsim)]
    let address = format!("10.8.0.1:{port}");
    tokio::net::TcpListener::bind(address).await.unwrap()
}
async fn serve(router: tonic::transport::server::Router, port: u16) -> String {
    #[cfg(not(madsim))]
    {
        let listener = listen(port).await;
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(
            router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        address
    }
    #[cfg(madsim)]
    {
        let address = format!("10.8.0.1:{port}");
        let bind = address.parse().unwrap();
        tokio::spawn(async move {
            router.serve(bind).await.unwrap();
        });
        address
    }
}

struct Fixed([Slot; 3]);
#[async_trait]
impl Placement for Fixed {
    async fn slots(&self, _: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        Ok((self.0.clone(), 0))
    }
}

type Versions = BTreeMap<u64, Vec<u8>>;

/// Fixed authoritative topology/membership HINTS; no actor or socket outcomes are fabricated.
struct Control {
    computes: Mutex<Vec<rp::Member>>,
    /// Whether the relay takes requests for the Compute hosts and never answers.
    offline: AtomicBool,
    revision: AtomicU64,
    quicksilver: Mutex<Option<rp::Member>>,
    /// Quicksilver's records besides the topology, each with the revision it is from. A read gets the oldest that is
    /// new enough for it, as from a replica that is behind.
    records: Mutex<BTreeMap<Vec<u8>, Versions>>,
}
type Frames = Pin<Box<dyn tokio_stream::Stream<Item = Result<rp::RelayFrame, Status>> + Send>>;
#[tonic::async_trait]
impl rp::relay_server::Relay for Control {
    type SessionStream = Frames;
    async fn session(
        &self,
        _: Request<Streaming<rp::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        Err(Status::unimplemented("fixed hints"))
    }
    async fn cells(
        &self,
        _: Request<rp::CellsRequest>,
    ) -> Result<Response<rp::CellsReply>, Status> {
        Err(Status::unimplemented("one cell"))
    }
    async fn routes(
        &self,
        request: Request<rp::RoutesRequest>,
    ) -> Result<Response<rp::RoutesReply>, Status> {
        let mut entries = Vec::new();
        if request.get_ref().service == "compute" {
            if self.offline.load(Ordering::SeqCst) {
                return std::future::pending().await;
            }
            for member in self.computes.lock().unwrap().iter() {
                entries.push(rp::StateEntry {
                    key: member.node_id.as_bytes().to_vec(),
                    value: member.encode_to_vec(),
                });
            }
        } else {
            let member = self.quicksilver.lock().unwrap().clone().unwrap();
            entries.push(rp::StateEntry {
                key: member.node_id.as_bytes().to_vec(),
                value: member.encode_to_vec(),
            });
            let range = rp::Range {
                owners: vec![rp::range::Owner {
                    node_id: member.node_id,
                    state: rp::range::owner::State::Ready as i32,
                    ..Default::default()
                }],
            };
            entries.push(rp::StateEntry {
                key: b"range/quicksilver/0000000000000000".to_vec(),
                value: range.encode_to_vec(),
            });
        }
        Ok(Response::new(rp::RoutesReply {
            current: true,
            revision: self.revision.load(Ordering::SeqCst),
            entries,
            cell: "cell".into(),
        }))
    }
}
#[tonic::async_trait]
impl rp::reads_server::Reads for Control {
    async fn get(
        &self,
        request: Request<rp::GetRequest>,
    ) -> Result<Response<rp::GetReply>, Status> {
        let rp::GetRequest {
            key, min_revision, ..
        } = request.get_ref();
        if *key != bedrock_lib::actors::topology_key("eu") {
            let records = self.records.lock().unwrap();
            let versions = records.get(key).into_iter().flatten();
            let newest = versions.clone().next_back();
            let found = versions.clone().find(|(at, _)| *at >= min_revision);
            let (revision, value) = found.or(newest).unzip();
            return Ok(Response::new(rp::GetReply {
                revision: *revision.unwrap_or(&1).max(min_revision),
                value: value.cloned(),
            }));
        }
        let topology = bedrock_lib::actors::Topology {
            format_version: 1,
            region: "eu".into(),
            version: 0,
            dcs: vec![bedrock_lib::actors::Dc {
                name: "dc".into(),
                cells: vec!["cell".into()],
            }],
            previous_dcs: Vec::new(),
        };
        Ok(Response::new(rp::GetReply {
            revision: 1,
            value: Some(topology.encode_to_vec()),
        }))
    }
    async fn list(&self, _: Request<rp::ListRequest>) -> Result<Response<rp::ListReply>, Status> {
        Err(Status::unimplemented("topology only"))
    }
}

/// A transport fault returns no owner receipt; successful calls always run the real owner.
pub struct OwnerEndpoint {
    pub current: Mutex<Arc<Sockets>>,
    pub unavailable: AtomicBool,
    pub stall_apply: AtomicBool,
    pub apply_started: Notify,
    pub apply_calls: AtomicUsize,
    pub presence_only_calls: AtomicUsize,
    pub lookup_attachment_bytes: AtomicUsize,
    pub stall_lookup: AtomicBool,
    pub lookup_started: Notify,
    pub lookups_before_unavailable: AtomicUsize,
    /// Holds each answer after its object accepted and committed, before the client gets it.
    pub hold_answers: AtomicBool,
    pub answer_held: Notify,
    pub release_answer: Notify,
}
#[tonic::async_trait]
impl pb::sockets_server::Sockets for OwnerEndpoint {
    async fn bind(
        &self,
        request: Request<pb::SocketBind>,
    ) -> Result<Response<pb::SocketBound>, Status> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("owner partition"));
        }
        let current = self.current.lock().unwrap().clone();
        pb::sockets_server::Sockets::bind(current.as_ref(), request).await
    }
    async fn lookup(
        &self,
        request: Request<pb::SocketLookup>,
    ) -> Result<Response<pb::SocketSnapshots>, Status> {
        if request.get_ref().presence_only {
            self.presence_only_calls.fetch_add(1, Ordering::SeqCst);
        }
        self.lookup_started.notify_one();
        if self.unavailable.load(Ordering::SeqCst)
            || self.lookups_before_unavailable.load(Ordering::SeqCst) == 0
        {
            return Err(Status::unavailable("owner partition"));
        }
        if self.stall_lookup.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let current = self.current.lock().unwrap().clone();
        let answer = pb::sockets_server::Sockets::lookup(current.as_ref(), request).await?;
        self.lookup_attachment_bytes.fetch_add(
            answer
                .get_ref()
                .sockets
                .iter()
                .map(|socket| socket.attachment.len())
                .sum(),
            Ordering::SeqCst,
        );
        let mut left = self.lookups_before_unavailable.load(Ordering::SeqCst);
        while left != usize::MAX && left != 0 {
            match self.lookups_before_unavailable.compare_exchange_weak(
                left,
                left - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(current) => left = current,
            }
        }
        Ok(answer)
    }
    async fn apply(
        &self,
        request: Request<pb::SocketApply>,
    ) -> Result<Response<pb::SocketReport>, Status> {
        self.apply_calls.fetch_add(1, Ordering::SeqCst);
        self.apply_started.notify_one();
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("owner partition"));
        }
        if self.stall_apply.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let current = self.current.lock().unwrap().clone();
        pb::sockets_server::Sockets::apply(current.as_ref(), request).await
    }
}
struct ComputeEndpoint {
    inner: Actors,
    online: Arc<AtomicBool>,
    refused: Arc<AtomicUsize>,
    lose_message_reply: Arc<AtomicBool>,
}
#[tonic::async_trait]
impl pb::actors_server::Actors for ComputeEndpoint {
    async fn invoke(
        &self,
        request: Request<pb::InvokeRequest>,
    ) -> Result<Response<pb::InvokeReply>, Status> {
        if !self.online.load(Ordering::SeqCst) {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Err(Status::unavailable("compute transport stopped"));
        }
        let message = request
            .get_ref()
            .socket
            .as_ref()
            .is_some_and(|event| event.kind == pb::socket_event::Kind::Message as i32);
        let lose_reply = message && self.lose_message_reply.swap(false, Ordering::SeqCst);
        let response = pb::actors_server::Actors::invoke(&self.inner, request).await?;
        if lose_reply {
            Err(Status::unavailable("executed socket message; reply lost"))
        } else {
            Ok(response)
        }
    }
}

pub struct Gateway {
    pub address: String,
    pub endpoint: Arc<OwnerEndpoint>,
    owner: rp::Member,
    pub router: Arc<Router>,
    pub client: Arc<Client>,
    peers: Arc<Peers>,
    limits: Limits,
}
impl Gateway {
    /// Serves deployments as the Gateway's public listener does, and returns its address. Each connection ends after
    /// `lifetime` unless it was upgraded.
    pub async fn public(&self, domain: &str, lifetime: std::time::Duration) -> String {
        let deployments = Arc::new(Deployments::new(
            &Admin::new(),
            self.client.clone(),
            self.peers.clone(),
            self.endpoint.current.lock().unwrap().clone(),
            Some(domain),
            1,
        ));
        let listener = listen(8600).await;
        let address = listener.local_addr().unwrap().to_string();
        let limit = bedrock_lib::http::Limit {
            permits: Arc::new(tokio::sync::Semaphore::new(16)),
            lifetime,
            refused: Default::default(),
        };
        tokio::spawn(bedrock_lib::http::serve(
            listener,
            deployments.router(),
            None,
            Some(limit),
        ));
        address
    }
    pub fn restart_registry(&self) {
        *self.endpoint.current.lock().unwrap() = Arc::new(
            Sockets::new(self.owner.clone(), self.router.clone(), self.limits.clone()).unwrap(),
        );
    }
}
pub struct Fixture {
    pub hosts: Vec<ActorHost>,
    pub computes: Vec<String>,
    pub compute_admins: Vec<Arc<Admin>>,
    pub durability: Arc<Durability>,
    pub volumes_online: Vec<Arc<AtomicBool>>,
    pub gateways: Vec<Gateway>,
    pub compute_online: Arc<AtomicBool>,
    pub compute_refused: Arc<AtomicUsize>,
    pub lose_message_reply: Arc<AtomicBool>,
    stores: Vec<Arc<Store>>,
    control: Arc<Control>,
    second: rp::Member,
}
impl Fixture {
    /// Exercise real tail replacement on a separate actor before any HTTP upgrade. Its
    /// uncommitted candidate must disappear from the observer when Store deletes its log.
    pub fn replace_uncommitted_socket_tail(&self) -> String {
        let reference = pb::SocketConnection {
            id: "f".repeat(32),
            gateway: Some(self.gateways[0].owner.clone()),
            tags: Vec::new(),
        };
        let mut target = actor();
        target.id = format!("eu_{}a", "c".repeat(25));
        let target = bedrock_volume::store::Actor::new(&target).unwrap();
        let holder = pb::Holder {
            cell: "cell".into(),
            host: "tail-regression".into(),
        };
        for store in &self.stores[..2] {
            let (answer, _) = store.claim(&target, &holder, 1, 0, |_| false).unwrap();
            assert_eq!(answer.refused, pb::Refusal::None as i32);
            let outcome = store
                .append(
                    &target,
                    &pb::AppendRequest {
                        holder: Some(holder.clone()),
                        epoch: 1,
                        entries: vec![
                            pb::Entry {
                                seq: 1,
                                epoch: 1,
                                kind: pb::entry::Kind::Noop as i32,
                                ..Default::default()
                            },
                            pb::Entry {
                                seq: 2,
                                epoch: 1,
                                changes: vec![pb::Change {
                                    key: [b"bedrock/socket/".as_slice(), reference.id.as_bytes()]
                                        .concat(),
                                    value: Some(
                                        bedrock_lib::crypto::aead::encrypt(
                                            &bedrock_lib::crypto::DerivedKey::from_bytes(
                                                [0x5a; 32],
                                            ),
                                            bedrock_lib::crypto::KeyVersion::first(),
                                            &bedrock_lib::crypto::aead::Aad::actor_meta(
                                                &format!("eu_{}a", "c".repeat(25)),
                                                &[
                                                    b"bedrock/socket/".as_slice(),
                                                    reference.id.as_bytes(),
                                                ]
                                                .concat(),
                                                bedrock_lib::crypto::KeyVersion::first(),
                                            ),
                                            &reference.encode_to_vec(),
                                        )
                                        .unwrap()
                                        .into(),
                                    ),
                                }],
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    },
                )
                .unwrap();
            assert_eq!(outcome.answer.refused, pb::Refusal::None as i32);
            assert_eq!(outcome.answer.slot.as_ref().unwrap().committed, 0);
        }
        assert_eq!(self.durability.copies(&reference.id), 2);
        for store in &self.stores[..2] {
            let (answer, _) = store.claim(&target, &holder, 2, 0, |_| false).unwrap();
            assert_eq!(answer.refused, pb::Refusal::None as i32);
            let outcome = store
                .append(
                    &target,
                    &pb::AppendRequest {
                        holder: Some(holder.clone()),
                        epoch: 2,
                        entries: vec![pb::Entry {
                            seq: 1,
                            epoch: 2,
                            kind: pb::entry::Kind::Noop as i32,
                            ..Default::default()
                        }],
                        commit: 1,
                        ..Default::default()
                    },
                )
                .unwrap();
            assert_eq!(outcome.answer.refused, pb::Refusal::None as i32);
            let (_, entries, _) = store.log(&target, &holder, 2, 1, 10).unwrap();
            assert_eq!(entries.len(), 1);
            assert!(entries[0].changes.is_empty());
        }
        reference.id
    }

    /// Stores a Quicksilver record, which every read finds.
    pub fn record(&self, key: Vec<u8>, value: Vec<u8>) {
        self.record_at(1, key, value);
    }

    /// Stores a Quicksilver record written at `revision`: reads that ask for no such revision still get an older one.
    pub fn record_at(&self, revision: u64, key: Vec<u8>, value: Vec<u8>) {
        let mut records = self.control.records.lock().unwrap();
        records.entry(key).or_default().insert(revision, value);
    }

    pub fn relay_offline(&self, offline: bool) {
        self.control.offline.store(offline, Ordering::SeqCst);
    }

    pub fn publish_second_holder(&self) {
        self.control
            .computes
            .lock()
            .unwrap()
            .push(self.second.clone());
        self.control.revision.fetch_add(1, Ordering::SeqCst);
    }
    /// Publishes these Compute hosts, as (name, address), in place of the table's.
    pub fn publish(&self, hosts: &[(&str, String)]) {
        let hosts = hosts
            .iter()
            .map(|(name, address)| member(name, "compute", address.clone()));
        *self.control.computes.lock().unwrap() = hosts.collect();
        self.control.revision.fetch_add(1, Ordering::SeqCst);
    }
    pub async fn new(executor: Arc<dyn Executor>, limits: Limits) -> Self {
        Self::new_with_gateways(executor, limits, 2).await
    }
    pub async fn new_with_gateways(
        executor: Arc<dyn Executor>,
        limits: Limits,
        count: u16,
    ) -> Self {
        Self::new_with_compute_limits(executor, limits.clone(), [limits.clone(), limits], count)
            .await
    }
    pub async fn new_with_compute_limits(
        executor: Arc<dyn Executor>,
        limits: Limits,
        compute_limits: [Limits; 2],
        count: u16,
    ) -> Self {
        // These clients only answer pings while a test reads them; `crates/gateway/tests/unit/sockets.rs` covers pings.
        let limits = Limits {
            ping_ms: 600_000,
            ..limits
        };
        let mut slots = Vec::new();
        let mut volumes_online = Vec::new();
        let mut stores = Vec::new();
        let durability = Arc::new(Durability::default());
        for i in 0..3 {
            let name = format!("volume-{i}");
            #[cfg(not(madsim))]
            let engine: Arc<dyn StorageEngine> =
                Arc::new(bedrock_lib::storage::memory::MemoryEngine::new("volume"));
            #[cfg(madsim)]
            let engine: Arc<dyn StorageEngine> = Arc::new(
                bedrock_lib::storage::sim::SimEngine::new(&name, Arc::new(|_| None), None, false),
            );
            let store = Arc::new(Store::new(Arc::new(ObservedEngine {
                inner: engine,
                slot: i,
                observer: durability.clone(),
            })));
            store.hold(0, 0, 0).unwrap();
            stores.push(store.clone());
            let service = Service::new(&Admin::new(), store.clone(), &name, "cell", "dc").unwrap();
            *service.directory.write().unwrap() = BTreeMap::from([(
                0,
                vec![Owner {
                    node: name.clone(),
                    state: State::Ready,
                }],
            )]);
            let online = Arc::new(AtomicBool::new(true));
            let serving = online.clone();
            let volume = pb::volume_server::VolumeServer::with_interceptor(
                service,
                move |request: Request<()>| {
                    if serving.load(Ordering::SeqCst) {
                        Ok(request)
                    } else {
                        Err(Status::unavailable("slot transport partition"))
                    }
                },
            );
            let address = serve(
                tonic::transport::Server::builder().add_service(volume),
                8100 + i,
            )
            .await;
            slots.push(Slot {
                cell: "cell".into(),
                address,
                identity: tls::Identity {
                    service: "volume".into(),
                    cell: "cell".into(),
                    node_id: name,
                    host: "127.0.0.1".into(),
                },
            });
            volumes_online.push(online);
        }
        let control = Arc::new(Control {
            computes: Mutex::new(Vec::new()),
            offline: AtomicBool::new(false),
            revision: AtomicU64::new(1),
            quicksilver: Mutex::new(None),
            records: Mutex::default(),
        });
        let relay = serve(
            tonic::transport::Server::builder()
                .add_service(rp::relay_server::RelayServer::from_arc(control.clone()))
                .add_service(rp::reads_server::ReadsServer::from_arc(control.clone())),
            8200,
        )
        .await;
        let mut quicksilver = member("quicksilver", "quicksilver", relay.clone());
        quicksilver.datasets = vec!["quicksilver".into()];
        *control.quicksilver.lock().unwrap() = Some(quicksilver);
        let compute_online = Arc::new(AtomicBool::new(true));
        let compute_refused = Arc::new(AtomicUsize::new(0));
        let lose_message_reply = Arc::new(AtomicBool::new(false));
        let mut hosts = Vec::new();
        let mut computes = Vec::new();
        let crypto = test_actor_crypto().await;
        let mut compute_admins = Vec::new();
        for i in 0..2 {
            let admin = Admin::new();
            let peers = Arc::new(Peers::new(&admin));
            let client = Arc::new(Client::new(
                &admin,
                peers.clone(),
                vec![relay.clone()],
                String::new(),
            ));
            let holder = pb::Holder {
                cell: "cell".into(),
                host: format!("compute-{i}"),
            };
            let volume = Host::start(peers, holder.clone());
            let host = ActorHost::new(
                &admin,
                "cell",
                "dc",
                volume,
                Arc::new(Fixed(slots.clone().try_into().unwrap())),
                Arc::new(RustExecutor::new([])),
                executor.clone(),
                crypto.clone(),
            )
            .with_sockets(&admin, client, compute_limits[i as usize].clone())
            .unwrap();
            let service = ComputeEndpoint {
                inner: Actors::new(host.clone(), holder),
                online: compute_online.clone(),
                refused: compute_refused.clone(),
                lose_message_reply: lose_message_reply.clone(),
            };
            computes.push(
                serve(
                    tonic::transport::Server::builder()
                        .add_service(pb::actors_server::ActorsServer::new(service))
                        .add_service(pb::workers_server::WorkersServer::new(Workers::new(
                            executor.clone(),
                            "cell".into(),
                        ))),
                    8300 + i,
                )
                .await,
            );
            hosts.push(host);
            compute_admins.push(admin);
        }
        let first = member("compute-0", "compute", computes[0].clone());
        let second = member("compute-1", "compute", computes[1].clone());
        control.computes.lock().unwrap().push(first);
        let mut gateways = Vec::new();
        for i in 0..count {
            let admin = Admin::new();
            let peers = Arc::new(Peers::new(&admin));
            let client = Arc::new(Client::new(
                &admin,
                peers.clone(),
                vec![relay.clone()],
                String::new(),
            ));
            let router = Arc::new(Router::new(
                &admin,
                client.clone(),
                peers.clone(),
                Location {
                    region: "eu".into(),
                    dc: "dc".into(),
                    cell: "cell".into(),
                },
                16,
            ));
            // Reserve the callback listener before publishing this owner's endpoint.
            #[cfg(not(madsim))]
            let callback_listener = listen(8400 + i).await;
            #[cfg(not(madsim))]
            let callback = callback_listener.local_addr().unwrap().to_string();
            #[cfg(madsim)]
            let callback = format!("10.8.0.1:{}", 8400 + i);
            let owner = member(&format!("gateway-{i}"), "gateway", callback);
            let sockets =
                Arc::new(Sockets::new(owner.clone(), router.clone(), limits.clone()).unwrap());
            let endpoint = Arc::new(OwnerEndpoint {
                current: Mutex::new(sockets),
                unavailable: AtomicBool::new(false),
                stall_apply: AtomicBool::new(false),
                apply_started: Notify::new(),
                apply_calls: AtomicUsize::new(0),
                presence_only_calls: AtomicUsize::new(0),
                lookup_attachment_bytes: AtomicUsize::new(0),
                stall_lookup: AtomicBool::new(false),
                lookup_started: Notify::new(),
                lookups_before_unavailable: AtomicUsize::new(usize::MAX),
                hold_answers: AtomicBool::new(false),
                answer_held: Notify::new(),
                release_answer: Notify::new(),
            });
            let callback_server = tonic::transport::Server::builder().add_service(
                pb::sockets_server::SocketsServer::from_arc(endpoint.clone())
                    .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
            );
            #[cfg(not(madsim))]
            tokio::spawn(callback_server.serve_with_incoming(
                tokio_stream::wrappers::TcpListenerStream::new(callback_listener),
            ));
            #[cfg(madsim)]
            {
                let address = owner.address.parse().unwrap();
                tokio::spawn(async move {
                    callback_server.serve(address).await.unwrap();
                });
            }
            let listener = listen(8500 + i).await;
            let address = listener.local_addr().unwrap().to_string();
            let public = endpoint.clone();
            let objects = router.clone();
            let observer = durability.clone();
            tokio::spawn(async move {
                loop {
                    let (io, _) = listener.accept().await.unwrap();
                    let endpoint = public.clone();
                    let observer = observer.clone();
                    let objects = objects.clone();
                    tokio::spawn(async move {
                        // Every client's Worker passes its request to the one object.
                        let service = hyper::service::service_fn(move |request| {
                            let sockets = endpoint.current.lock().unwrap().clone();
                            let observer = observer.clone();
                            let served = pass_on(endpoint.clone(), objects.clone());
                            async move {
                                let response = sockets
                                    .upgrade("tenant", request, served)
                                    .await
                                    .map_err(|e| std::io::Error::other(e.to_string()));
                                if response
                                    .as_ref()
                                    .is_ok_and(|response| response.status() == 101)
                                {
                                    observer.response_ready();
                                }
                                response
                            }
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(io), service)
                            .with_upgrades()
                            .await;
                    });
                }
            });
            gateways.push(Gateway {
                address,
                endpoint,
                owner,
                router,
                client,
                peers,
                limits: limits.clone(),
            });
        }
        Self {
            hosts,
            computes,
            compute_admins,
            durability,
            volumes_online,
            gateways,
            compute_online,
            compute_refused,
            lose_message_reply,
            stores,
            control,
            second,
        }
    }
}

type Served = Pin<Box<dyn Future<Output = Result<(PublicResponse, bool), Status>> + Send>>;
type PublicResponse = hyper::Response<bedrock_gateway::sockets::Body>;

fn pass_on(
    endpoint: Arc<OwnerEndpoint>,
    objects: Arc<Router>,
) -> impl FnOnce(hyper::Request<hyper::body::Incoming>, pb::SocketConnection) -> Served {
    move |request, socket| {
        let event = pb::InvokeRequest {
            actor: Some(actor()),
            owner: "tenant".into(),
            payload: pb::HttpRequest {
                method: "GET".into(),
                url: format!("http://object{}", request.uri().path()),
                socket: Some(Box::new(socket)),
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        Box::pin(async move {
            let deadline = bedrock_lib::monotonic_now() + std::time::Duration::from_secs(15);
            let reply = loop {
                match objects.route(event.clone()).await {
                    // The object's host is moving.
                    Err(status)
                        if Dispatch::undispatched(&status)
                            && bedrock_lib::monotonic_now() < deadline =>
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    reply => break reply?,
                }
            };
            let reply = pb::HttpResponse::decode(reply.as_slice()).unwrap();
            if endpoint.hold_answers.load(Ordering::SeqCst) {
                endpoint.answer_held.notify_one();
                endpoint.release_answer.notified().await;
            }
            Ok((hyper::Response::default(), reply.accepted))
        })
    }
}
