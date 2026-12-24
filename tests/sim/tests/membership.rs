//! #15 / B-12 acceptance: cell membership from relay streams; #19 / B-16: the L2 placement directory published
//! beside it, with #13 / B-14 storage health in member updates; #22 / B-21: range handoff with data following
//! ownership while writes run. Uses real relay entry points and the API only for product data. Replay one seed
//! with `BEDROCK_MEMBERSHIP_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::health::storage::StorageHealth;
use bedrock_lib::membership::{self, View};
use bedrock_lib::node::{ApiConfig, RelayConfig, default_replicas};
use bedrock_lib::placement::hash_of;
use bedrock_lib::placement::{Directory, State};
use bedrock_lib::reconciliation::drain::{self, Drain, Scope};
use bedrock_lib::relays::client::{Holdings, Session};
use bedrock_lib::replication::pb;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::storage::{KeyRange, StorageEngine, l2_parts};
use bedrock_lib::transport::Peers;
use bedrock_sim::harness::{self, spawn};
use bedrock_sim::history::{OwnerState, Placement, check_coverage, check_handoff};
use madsim::runtime::{Handle, NodeHandle};
use tokio::sync::Notify;
use tokio::time::sleep;

const API: &str = "10.0.2.1";
const S3: &str = "http://10.0.2.99:9000";
const CELL_RELAYS: [&str; 3] = ["10.0.2.11", "10.0.2.12", "10.0.2.13"];
const OTHER_RELAY: &str = "10.0.2.14";
const OTHER_RELAYS: [&str; 3] = [OTHER_RELAY, "10.0.2.15", "10.0.2.16"];
const TOKEN: &str = "simulation-writer-token";
const GRACE: Duration = Duration::from_secs(20);
/// A silent peer is noticed within the relay stream deadline.
const IDLE: Duration = bedrock_lib::relays::IDLE;

fn install_disks() {
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let namespaces = Arc::new(MemoryFactory::default());
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || namespaces.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
}

#[allow(clippy::disallowed_types, clippy::disallowed_methods)] // Test adapter for the operator retry timestamp.
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

async fn control_write(ip: &str, request: pb::ControlWrite) -> Result<u64, tonic::Status> {
    let peers = Peers::new(&Admin::new());
    let address = format!("{ip}:7000");
    let channel = peers
        .channel(&address, bedrock_lib::transport::Class::Control)
        .map_err(|error| tonic::Status::unavailable(error.to_string()))?;
    let mut client = pb::cell_control_client::CellControlClient::new(channel);
    let mut request = tonic::Request::new(request);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    tokio::time::timeout(Duration::from_secs(12), client.write(request))
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("operator write timeout"))?
        .map(|response| response.into_inner().revision)
}

/// The operator writes drain record `id` into `namespace` through any cell relay, retried; `None` cancels it. Returns
/// the revision it committed at. Runs on a simulated node with an address.
async fn order_drain(namespace: &'static str, id: &'static str, record: Option<Drain>) -> u64 {
    let value = record.as_ref().map(Drain::encode);
    let request = pb::ControlWrite {
        namespace: namespace.into(),
        key: Drain::key(id).into_bytes(),
        expected: None,
        expected_term: 0,
        idempotency_key: format!("{}:drain-{id}-{}", now(), value.is_some()),
        value,
    };
    for attempt in 1..=15 {
        match control_write(CELL_RELAYS[(attempt - 1) % 3], request.clone()).await {
            Ok(revision) => return revision,
            Err(error) => {
                assert!(
                    attempt < 15,
                    "drain write failed after {attempt} attempts: {error}"
                );
                sleep(Duration::from_millis(200)).await;
            }
        }
    }
    unreachable!()
}

/// The state of drain record `id` in `service`'s namespace, as a cell relay's `Relay.Routes` returns it; `None` while
/// absent or unreachable.
async fn drain_state(service: &str, id: &str) -> Option<drain::State> {
    let peers = Peers::new(&Admin::new());
    let channel = peers
        .channel(
            &format!("{}:7000", CELL_RELAYS[0]),
            bedrock_lib::transport::Class::Control,
        )
        .ok()?;
    let request = pb::RoutesRequest {
        service: service.into(),
    };
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        pb::relay_client::RelayClient::new(channel).routes(request),
    )
    .await
    .ok()?
    .ok()?
    .into_inner();
    let key = Drain::key(id).into_bytes();
    let entry = reply.entries.into_iter().find(|entry| entry.key == key)?;
    Some(Drain::decode(&entry.value).unwrap().state)
}

fn api() -> ApiConfig {
    harness::api(API, TOKEN, S3)
}

fn relay(name: &str, ip: &str, cell: &str, relays: &[&str]) -> RelayConfig {
    let mut config = harness::cell_relay(ip, cell, &[API], relays, TOKEN, GRACE);
    // Keep per-node data_dir distinct when scenarios give runtime nodes different display names.
    config.node.data_dir = format!("/data/{name}").into();
    config
}

/// A leaf's storage-health manager and its one dataset's engine, raw and wrapped.
type Storage = (
    Arc<StorageHealth>,
    Arc<MemoryEngine>,
    Arc<dyn StorageEngine>,
);

/// What a test reads from a leaf process, across its restarts.
#[derive(Default)]
struct Leaf {
    view: Mutex<Option<Arc<View>>>,
    revision: AtomicU64,
    drain: Notify,
    storage: Mutex<Option<Storage>>,
    /// The `cdn` ranges a holder keeps; it survives restarts.
    data: Option<Arc<MemoryEngine>>,
    /// A `cdn` holder reports holding nothing, as if its artifacts were still fetching (#91 / B-43).
    fetching: AtomicBool,
}

impl Leaf {
    fn directory_of(&self, dataset: &str) -> Directory {
        self.view
            .lock()
            .unwrap()
            .as_ref()
            .map(|view| view.directory(dataset).unwrap())
            .unwrap_or_default()
    }

    fn members(&self) -> Vec<String> {
        self.view
            .lock()
            .unwrap()
            .as_ref()
            .map(|view| view.members().unwrap().into_keys().collect())
            .unwrap_or_default()
    }

    /// The unhealthy datasets `node` announced, as this leaf's view has them.
    fn unhealthy(&self, node: &str) -> Vec<String> {
        self.view
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|view| view.members().unwrap().remove(node))
            .map(|member| member.unhealthy)
            .unwrap_or_default()
    }

    fn directory(&self) -> Directory {
        self.view
            .lock()
            .unwrap()
            .as_ref()
            .map(|view| view.directory("cdn").unwrap())
            .unwrap_or_default()
    }
}

/// Every `cdn` range has its replica count of ready owners from `members` (#82 / B-34), or all of them when there are
/// fewer.
fn placed(directory: &Directory, members: &[&str]) -> bool {
    directory.contains_key(&0)
        && directory.values().all(|owners| {
            owners.len() == members.len().min(default_replicas("cdn"))
                && owners
                    .iter()
                    .all(|o| o.state == State::Ready && members.contains(&o.node.as_str()))
        })
}

fn spawn_leaf(
    name: &'static str,
    ip: &str,
    service: &'static str,
    cell: &'static str,
    relays: Vec<String>,
) -> (NodeHandle, Arc<Leaf>) {
    spawn_member(name, ip, service, cell, relays, Leaf::default())
}

/// A `bedrock-cdn` member carrying the `cdn` dataset. It runs the same session as the binary (`Session::join_holding`
/// with the dataset's engine) over an engine the test can read. It retains no artifacts, so it holds every range whose
/// streams are done ([`NoArtifacts`]).
fn spawn_holder(name: &'static str, ip: &str, relays: Vec<String>) -> (NodeHandle, Arc<Leaf>) {
    let leaf = Leaf {
        data: Some(Arc::new(MemoryEngine::new("cdn"))),
        ..Leaf::default()
    };
    spawn_member(name, ip, "cdn", "eu-1a", relays, leaf)
}

/// A `cdn` member's report when no artifact is retained: each pushed span is held, unless the leaf is still
/// [`Leaf::fetching`] (#91 / B-43).
struct NoArtifacts(Arc<Leaf>);

impl Holdings for NoArtifacts {
    fn settle(
        &self,
        dataset: &str,
        spans: &[pb::Span],
        generations: &[u64],
        _: &[pb::Span],
    ) -> Result<Vec<(pb::Span, u64)>, tonic::Status> {
        Ok(self.held(dataset, spans, generations))
    }
    fn held(&self, _: &str, spans: &[pb::Span], _: &[u64]) -> Vec<(pb::Span, u64)> {
        if self.0.fetching.load(Ordering::SeqCst) {
            return Vec::new();
        }
        spans.iter().map(|span| (*span, 0)).collect()
    }
    fn all(&self, _: &str) -> Vec<pb::Span> {
        Vec::new()
    }
}

fn spawn_member(
    name: &'static str,
    ip: &str,
    service: &'static str,
    cell: &'static str,
    relays: Vec<String>,
    leaf: Leaf,
) -> (NodeHandle, Arc<Leaf>) {
    let leaf = Arc::new(leaf);
    let state = leaf.clone();
    let address = format!("{ip}:7000");
    let node = Handle::current()
        .create_node()
        .name(name)
        .ip(ip.parse().unwrap())
        .init(move || {
            let (state, relays, address) = (state.clone(), relays.clone(), address.clone());
            async move {
                let (view, target) = View::new(service, cell);
                let view = Arc::new(view);
                *state.view.lock().unwrap() = Some(view.clone());
                let admin = Admin::new();
                let peers = Arc::new(Peers::new(&admin));
                let storage = StorageHealth::new(&admin);
                let engine = state
                    .data
                    .clone()
                    .unwrap_or_else(|| Arc::new(MemoryEngine::new(service)));
                let wrapped = storage.wrap(service, "engine", engine.clone());
                *state.storage.lock().unwrap() = Some((storage.clone(), engine, wrapped.clone()));
                // Relays push ranges of the dataset named after the service; customer KV has none.
                let mut ranged: BTreeMap<String, Arc<dyn StorageEngine>> = BTreeMap::new();
                if service != "kv" {
                    ranged.insert(service.into(), wrapped);
                }
                let member = pb::Member {
                    node_id: name.into(),
                    service: service.into(),
                    datasets: vec![service.into()],
                    region: "eu".into(),
                    dc: "eu-1".into(),
                    cell: cell.into(),
                    roles: vec!["l2".into()],
                    status: pb::member::Status::Ready as i32,
                    address,
                    ..Default::default()
                };
                let mut holdings: BTreeMap<String, Arc<dyn Holdings>> = BTreeMap::new();
                if service == "cdn" {
                    holdings.insert(service.into(), Arc::new(NoArtifacts(state.clone())));
                }
                let session = Session::join_holding(
                    peers.clone(),
                    relays,
                    vec![target],
                    member,
                    ranged,
                    holdings,
                )
                .unwrap();
                let namespace = membership::namespace(service, cell);
                loop {
                    tokio::select! {
                        biased;
                        () = state.drain.notified() => break,
                        () = sleep(Duration::from_millis(100)) => {
                            if let Some(revision) = session.applied(membership::DATASET, &namespace) {
                                state.revision.store(revision, Ordering::Relaxed);
                            }
                            view.refresh(&session, &peers).unwrap();
                            session.set_unhealthy(&storage.unhealthy(), &storage.damaged());
                            // As `bedrock-cdn` after each prewarm pass: a range whose streams just caught up is held.
                            if service == "cdn" {
                                session.report();
                            }
                        },
                    }
                }
                session.drain().await;
            }
        })
        .build();
    (node, leaf)
}

async fn until(what: &str, within: Duration, ready: impl Fn() -> bool) {
    harness::until_ok(what, within, Duration::from_millis(100), ready).await;
}

/// The view must not change at all for `period`.
async fn steady(what: &str, leaf: &Leaf, period: Duration, members: &[&str]) {
    // The leaf samples its applied revision every 100 ms.
    sleep(Duration::from_millis(200)).await;
    let revision = leaf.revision.load(Ordering::Relaxed);
    let deadline = bedrock_lib::monotonic_now() + period;
    while bedrock_lib::monotonic_now() < deadline {
        assert_eq!(leaf.members(), members, "{what}: membership changed");
        assert_eq!(
            leaf.revision.load(Ordering::Relaxed),
            revision,
            "{what}: a membership write happened"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

async fn scenario() -> Vec<String> {
    let handle = Handle::current();
    let mut trace = Vec::new();
    let started = bedrock_lib::monotonic_now();
    let mark = |trace: &mut Vec<String>, event: &str| {
        trace.push(format!("{} {event}", started.elapsed().as_millis()));
    };
    install_disks();
    let relays: Vec<NodeHandle> = CELL_RELAYS
        .iter()
        .enumerate()
        .map(|(i, ip)| {
            let name = format!("relay-{}", i + 1);
            let config = relay(&name, ip, "eu-1a", &CELL_RELAYS);
            spawn(&name, ip, move || bedrock_relay::run(config.clone()))
        })
        .collect();
    for (i, ip) in OTHER_RELAYS.iter().enumerate() {
        let name = format!("relay-b-{i}");
        let config = relay(&name, ip, "eu-1b", &OTHER_RELAYS);
        spawn(&name, ip, move || bedrock_relay::run(config.clone()));
    }
    let ordered = |first: usize| -> Vec<String> {
        (0..3)
            .map(|i| format!("{}:7000", CELL_RELAYS[(first + i) % 3]))
            .collect()
    };
    let (kv1_node, kv1) = spawn_leaf("kv-1", "10.0.2.21", "kv", "eu-1a", ordered(0));
    let (_, kv2) = spawn_leaf("kv-2", "10.0.2.22", "kv", "eu-1a", ordered(1));
    let (_, cdn1) = spawn_leaf("cdn-1", "10.0.2.23", "cdn", "eu-1a", ordered(0));
    let (_, kvb) = spawn_leaf(
        "kv-b",
        "10.0.2.24",
        "kv",
        "eu-1b",
        vec![format!("{OTHER_RELAY}:7000")],
    );
    let both = ["kv-1", "kv-2"];

    // A connecting node appears in every node's view; services and cells stay apart.
    until("joined", Duration::from_secs(60), || {
        kv1.members() == both
            && kv2.members() == both
            && cdn1.members() == ["cdn-1"]
            && kvb.members() == ["kv-b"]
    })
    .await;
    mark(&mut trace, "joined");

    // Killing the relay that holds kv-1 and cdn-1 (and publishes) changes nothing while they fail over.
    handle.kill(relays[0].id());
    steady(
        "relay failover",
        &kv2,
        GRACE + IDLE + Duration::from_secs(10),
        &both,
    )
    .await;
    assert_eq!(cdn1.members(), ["cdn-1"]);
    handle.restart(relays[0].id());
    sleep(Duration::from_secs(5)).await;
    mark(&mut trace, "relay failover");

    // A node restarted within the grace period rejoins with the same identity and no change.
    handle.kill(kv1_node.id());
    sleep(Duration::from_secs(5)).await;
    handle.restart(kv1_node.id());
    steady("restart within grace", &kv2, GRACE + IDLE, &both).await;
    until("restarted node's own view", Duration::from_secs(30), || {
        kv1.members() == both
    })
    .await;
    mark(&mut trace, "restarted");

    // Graceful shutdown removes the member without waiting out the grace period.
    kv1.drain.notify_one();
    until("drained member removed", GRACE / 2, || {
        kv2.members() == ["kv-2"]
    })
    .await;
    mark(&mut trace, "drained");
    handle.kill(kv1_node.id());
    handle.restart(kv1_node.id());
    until("rejoined", Duration::from_secs(30), || {
        kv2.members() == both
    })
    .await;
    mark(&mut trace, "rejoined");

    // Cut off from every relay, kv-1 is removed although its peers can still reach it.
    let network = madsim::net::NetSim::current();
    let cut: Vec<_> = relays.iter().map(NodeHandle::id).collect();
    for relay in &cut {
        network.clog_link(kv1_node.id(), *relay);
        network.clog_link(*relay, kv1_node.id());
    }
    sleep(GRACE - Duration::from_secs(1)).await;
    assert_eq!(kv2.members(), both, "removed before the grace period");
    until("cut-off member removed", IDLE + GRACE, || {
        kv2.members() == ["kv-2"]
    })
    .await;
    mark(&mut trace, "cut off");
    for relay in &cut {
        network.unclog_link(kv1_node.id(), *relay);
        network.unclog_link(*relay, kv1_node.id());
    }
    until("healed member rejoined", Duration::from_secs(60), || {
        kv2.members() == both
    })
    .await;
    mark(&mut trace, "healed");

    // A killed node is removed after the grace period, not before.
    handle.kill(kv1_node.id());
    sleep(GRACE - Duration::from_secs(1)).await;
    assert_eq!(kv2.members(), both, "removed before the grace period");
    until("killed member removed", IDLE + GRACE, || {
        kv2.members() == ["kv-2"]
    })
    .await;
    mark(&mut trace, "killed");

    // With every cell relay down, nodes keep the last view and keep serving it.
    for relay in &relays {
        handle.kill(relay.id());
    }
    steady("all relays down", &kv2, Duration::from_secs(60), &["kv-2"]).await;
    assert_eq!(cdn1.members(), ["cdn-1"]);
    assert_eq!(kvb.members(), ["kv-b"]);
    mark(&mut trace, "frozen");
    trace.push(format!("revision {}", kv2.revision.load(Ordering::Relaxed)));
    trace
}

/// Cell `eu-1a` places its CDN members' L2 ranges, and reassigns a killed member's after the grace period; `eu-1b`
/// keeps its own directory.
async fn placement() -> Vec<String> {
    let handle = Handle::current();
    let mut trace = Vec::new();
    let started = bedrock_lib::monotonic_now();
    install_disks();
    // Placement's initial product ranges need a verified empty bootstrap before readiness.
    spawn("api", API, || bedrock_api::run(api()));
    for (i, ip) in CELL_RELAYS.iter().enumerate() {
        let name = format!("relay-{}", i + 1);
        let config = relay(&name, ip, "eu-1a", &CELL_RELAYS);
        spawn(&name, ip, move || bedrock_relay::run(config.clone()));
    }
    for (i, ip) in OTHER_RELAYS.iter().enumerate() {
        let name = format!("relay-b-{i}");
        let config = relay(&name, ip, "eu-1b", &OTHER_RELAYS);
        spawn(&name, ip, move || bedrock_relay::run(config.clone()));
    }
    let relays: Vec<String> = CELL_RELAYS.iter().map(|ip| format!("{ip}:7000")).collect();
    let names = ["cdn-1", "cdn-2", "cdn-3", "cdn-4"];
    let leaves: Vec<(NodeHandle, Arc<Leaf>)> = names
        .iter()
        .zip(["10.0.2.31", "10.0.2.32", "10.0.2.33", "10.0.2.34"])
        .map(|(name, ip)| spawn_leaf(name, ip, "cdn", "eu-1a", relays.clone()))
        .collect();
    let (_, other) = spawn_leaf(
        "cdn-b",
        "10.0.2.35",
        "cdn",
        "eu-1b",
        vec![format!("{OTHER_RELAY}:7000")],
    );
    // Each handoff waits for its new owners' relays to report them ready, so rebalancing takes several passes and
    // can pass through placed states between moves. Wait until the directory stops changing.
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(120);
    let mut seen = (
        leaves[0].1.revision.load(Ordering::Relaxed),
        bedrock_lib::monotonic_now(),
    );
    loop {
        let now = bedrock_lib::monotonic_now();
        let revision = leaves[0].1.revision.load(Ordering::Relaxed);
        if revision != seen.0 {
            seen = (revision, now);
        }
        if now.duration_since(seen.1) >= Duration::from_secs(5)
            && leaves
                .iter()
                .all(|(_, leaf)| placed(&leaf.directory(), &names))
            && placed(&other.directory(), &["cdn-b"])
        {
            break;
        }
        assert!(now < deadline, "placement settled within 120s");
        sleep(Duration::from_millis(100)).await;
    }
    let ranges = leaves[0].1.directory().len();
    trace.push(format!(
        "{} placed {ranges} ranges",
        started.elapsed().as_millis()
    ));

    // A killed member keeps its ranges through the grace period, then they move to the others.
    handle.kill(leaves[3].0.id());
    sleep(GRACE - Duration::from_secs(1)).await;
    assert!(
        placed(&leaves[0].1.directory(), &names),
        "moved before the grace period"
    );
    until("reassigned", IDLE + GRACE, || {
        leaves[..3]
            .iter()
            .all(|(_, leaf)| placed(&leaf.directory(), &names[..3]))
    })
    .await;
    trace.push(format!("{} reassigned", started.elapsed().as_millis()));
    assert!(placed(&other.directory(), &["cdn-b"]));

    // Corruption quarantines cdn-1's dataset; every node's view shows it, then shows the recovery.
    let (storage, raw, engine) = leaves[0].1.storage.lock().unwrap().clone().unwrap();
    engine.put(b"k", b"v").unwrap();
    raw.corrupt(b"k");
    assert!(engine.get(b"k").is_err());
    until("quarantine published", Duration::from_secs(10), || {
        leaves[..3]
            .iter()
            .all(|(_, leaf)| leaf.unhealthy("cdn-1") == ["cdn"])
    })
    .await;
    trace.push(format!("{} quarantined", started.elapsed().as_millis()));
    assert!(storage.rebuilding("cdn", "engine"));
    raw.delete(b"k").unwrap();
    assert!(storage.recovered("cdn", "engine"));
    until("recovery published", Duration::from_secs(10), || {
        leaves[..3]
            .iter()
            .all(|(_, leaf)| leaf.unhealthy("cdn-1").is_empty())
    })
    .await;
    trace.push(format!("{} recovered", started.elapsed().as_millis()));
    assert!(placed(&leaves[0].1.directory(), &names[..3]));

    // #91 / B-43: a joining holder still fetching its artifacts takes ranges but stays populating, and every range it
    // was given keeps two holding owners, the one it replaces leaving; once it holds them, the handoffs complete.
    let joiner = Leaf {
        data: Some(Arc::new(MemoryEngine::new("cdn"))),
        fetching: AtomicBool::new(true),
        ..Leaf::default()
    };
    let (_, joiner) = spawn_member("cdn-5", "10.0.2.36", "cdn", "eu-1a", relays, joiner);
    let given = |directory: &Directory| {
        directory
            .values()
            .filter(|owners| owners.iter().any(|o| o.node == "cdn-5"))
            .cloned()
            .collect::<Vec<_>>()
    };
    until("cdn-5 given ranges", Duration::from_secs(30), || {
        !given(&leaves[0].1.directory()).is_empty()
    })
    .await;
    for _ in 0..50 {
        for owners in given(&leaves[0].1.directory()) {
            let holding = owners
                .iter()
                .filter(|o| bedrock_lib::placement::holds(o))
                .count();
            assert!(
                owners
                    .iter()
                    .all(|o| o.node != "cdn-5" || o.state == State::Populating)
                    && holding == 2,
                "a range given to a fetching holder: {owners:?}"
            );
        }
        sleep(Duration::from_millis(100)).await;
    }
    trace.push(format!("{} held back", started.elapsed().as_millis()));
    joiner.fetching.store(false, Ordering::SeqCst);
    let four = ["cdn-1", "cdn-2", "cdn-3", "cdn-5"];
    until("cdn-5 ready", Duration::from_secs(60), || {
        placed(&leaves[0].1.directory(), &four)
            && leaves[0]
                .1
                .directory()
                .values()
                .any(|owners| owners.iter().any(|o| o.node == "cdn-5"))
    })
    .await;
    trace.push(format!("{} joined", started.elapsed().as_millis()));
    trace
}

const WRITER: &str = "10.0.3.50";
const NAMESPACE: &str = "deployments";
const KEYS: u64 = 24;

/// `(namespace, key)` → value.
type Values = BTreeMap<(String, Vec<u8>), Vec<u8>>;

/// The writer's record of what it committed, and a pause switch for data checks.
#[derive(Default)]
struct Model {
    values: Mutex<Values>,
    writes: AtomicU64,
    pause: AtomicBool,
    paused: AtomicBool,
}

/// One write through `bedrock-api`'s HTTP endpoint; `None` deletes.
async fn write(
    dataset: &str,
    namespace: &str,
    key: &[u8],
    value: Option<&[u8]>,
    idempotency: &str,
) -> Result<(), String> {
    let key = String::from_utf8(key.to_vec()).unwrap();
    let (status, body) = harness::http_send(
        &format!("{API}:7002"),
        if value.is_some() { "PUT" } else { "DELETE" },
        &format!("/v1/{dataset}/{namespace}/{key}"),
        Some(TOKEN),
        Some(&format!("handoff-{idempotency}")),
        value.unwrap_or_default().to_vec(),
        Duration::from_secs(5),
    )
    .await?;
    if (200..300).contains(&status) {
        Ok(())
    } else {
        Err(format!("HTTP {status}: {body:?}"))
    }
}

/// Writes throughout: every 100 ms one key is set, or every fifth time deleted. A failed write is
/// retried with the same idempotency key, so the record matches what was committed.
async fn writer(model: Arc<Model>) {
    loop {
        if model.pause.load(Ordering::SeqCst) {
            model.paused.store(true, Ordering::SeqCst);
            sleep(Duration::from_millis(50)).await;
            continue;
        }
        model.paused.store(false, Ordering::SeqCst);
        let n = model.writes.load(Ordering::SeqCst);
        let namespace = NAMESPACE;
        let key = format!("k{:02}", (n * 7) % KEYS).into_bytes();
        let value = (n % 5 != 4).then(|| format!("v{n}").into_bytes());
        while write("cdn", namespace, &key, value.as_deref(), &n.to_string())
            .await
            .is_err()
        {
            sleep(Duration::from_millis(200)).await;
        }
        {
            let mut values = model.values.lock().unwrap();
            match value {
                Some(value) => values.insert((namespace.into(), key), value),
                None => values.remove(&(namespace.into(), key)),
            };
        }
        model.writes.store(n + 1, Ordering::SeqCst);
        sleep(Duration::from_millis(100)).await;
    }
}

/// `(namespace, key)` → value of every key a holder stores, by its stored hash.
fn stored(engine: &MemoryEngine) -> BTreeMap<(String, Vec<u8>), (u64, Vec<u8>)> {
    engine
        .scan(&KeyRange::prefix(*b"l2/"))
        .unwrap()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            let hash = u64::from_be_bytes(key[3..11].try_into().unwrap());
            let (namespace, key) = l2_parts(&key).unwrap();
            let namespace = String::from_utf8(namespace.to_vec()).unwrap();
            ((namespace, key.to_vec()), (hash, value))
        })
        .collect()
}

/// The directory's entries as `(start, end)` ranges with their owners; `end` 0 is 2⁶⁴.
fn entries(directory: &Directory) -> Vec<((u64, u64), Vec<bedrock_lib::placement::Owner>)> {
    let mut entries = directory.iter().peekable();
    let mut out = Vec::new();
    while let Some((&start, owners)) = entries.next() {
        let end = entries.peek().map_or(0, |(next, _)| **next);
        out.push(((start, end), owners.clone()));
    }
    out
}

fn within((start, end): (u64, u64), hash: u64) -> bool {
    hash >= start && (end == 0 || hash < end)
}

/// Whether, in `reference`'s directory, every `ready` holder in `holders` stores exactly the committed data of its
/// ranges and no holder stores a key outside the ranges it is listed for in any state.
fn follows_ownership(
    reference: &Leaf,
    holders: &[(&str, &Arc<Leaf>)],
    expected: &BTreeMap<(String, Vec<u8>), Vec<u8>>,
) -> Result<(), String> {
    let directory = entries(&reference.directory_of("cdn"));
    if directory.is_empty() {
        return Err("no directory".into());
    }
    for (name, leaf) in holders {
        let held = stored(leaf.data.as_ref().unwrap());
        for ((namespace, key), (hash, _)) in &held {
            if !directory.iter().any(|(range, owners)| {
                within(*range, *hash) && owners.iter().any(|o| o.node == *name)
            }) {
                return Err(format!(
                    "{name} keeps {namespace}/{key:?} outside its ranges"
                ));
            }
        }
        for (range, owners) in &directory {
            if !owners
                .iter()
                .any(|o| o.node == *name && o.state == State::Ready)
            {
                continue;
            }
            let mine = |hash: u64| within(*range, hash);
            let want: BTreeMap<_, _> = expected
                .iter()
                .filter(|((namespace, key), _)| mine(hash_of("cdn", namespace, key)))
                .collect();
            let have: BTreeMap<_, _> = held
                .iter()
                .filter(|(_, (hash, _))| mine(*hash))
                .map(|(at, (_, value))| (at, value))
                .collect();
            if want != have {
                return Err(format!("{name} differs from the writer in {range:x?}"));
            }
        }
    }
    Ok(())
}

/// Pauses the writer, then waits until data follows ownership in `reference`'s directory.
async fn check_data(what: &str, model: &Model, reference: &Leaf, holders: &[(&str, &Arc<Leaf>)]) {
    model.pause.store(true, Ordering::SeqCst);
    until("writer paused", Duration::from_secs(30), || {
        model.paused.load(Ordering::SeqCst)
    })
    .await;
    let expected = model.values.lock().unwrap().clone();
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(60);
    loop {
        match follows_ownership(reference, holders, &expected) {
            Ok(()) => break,
            Err(why) => assert!(
                bedrock_lib::monotonic_now() < deadline,
                "{what}: data does not follow ownership: {why}"
            ),
        }
        sleep(Duration::from_millis(200)).await;
    }
    model.pause.store(false, Ordering::SeqCst);
}

/// Every range of `reference`'s `cdn` directory has `min(3, members)` ready owners from `members`, and the
/// directory has not changed for 5 s.
async fn settled(what: &str, reference: &Leaf, members: &[&str]) {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
    let mut seen = (
        reference.revision.load(Ordering::Relaxed),
        bedrock_lib::monotonic_now(),
    );
    loop {
        let now = bedrock_lib::monotonic_now();
        let revision = reference.revision.load(Ordering::Relaxed);
        if revision != seen.0 {
            seen = (revision, now);
        }
        if now.duration_since(seen.1) >= Duration::from_secs(5)
            && placed(&reference.directory_of("cdn"), members)
        {
            return;
        }
        assert!(now < deadline, "{what}: placement settled within 180 s");
        sleep(Duration::from_millis(100)).await;
    }
}

/// A directory merge can become ready before its consumers join. Their stored parts must cover the whole range.
fn has_progress(revisions: &BTreeMap<String, u64>, namespace: &str, range: (u64, u64)) -> bool {
    let end = |value: u64| {
        if value == 0 {
            1u128 << 64
        } else {
            value.into()
        }
    };
    let mut covered = u128::from(range.0);
    // Revision names sort by their fixed-width range start, including overlapping remnants of a split.
    for (start, stop) in revisions.iter().filter_map(|(marker, value)| {
        if *value != 1 {
            return None;
        }
        let rest = marker.strip_prefix("relay:range:cdn:")?;
        let start = u64::from_str_radix(rest.get(..16)?, 16).ok()?;
        let stop = u64::from_str_radix(rest.get(17..33)?, 16).ok()?;
        (rest.get(34..)? == namespace).then_some((start, stop))
    }) {
        if u128::from(start) > covered {
            break;
        }
        covered = covered.max(end(stop));
        if covered >= end(range.1) {
            return true;
        }
    }
    false
}

#[test]
fn merged_range_progress_requires_gap_free_parts() {
    const HALF: u64 = 1 << 63;
    for (parts, range, expected) in [
        (vec![(0, HALF), (HALF, 0)], (0, 0), true),
        (vec![(0, HALF)], (0, 0), false),
        (vec![(0, HALF), (HALF + 1, 0)], (0, 0), false),
        (vec![(0, HALF + 1), (HALF, 0)], (0, 0), true),
        (vec![(0, 0)], (1, u64::MAX), true),
    ] {
        let revisions = parts
            .iter()
            .map(|(start, end)| {
                (
                    format!("relay:range:cdn:{start:016x}-{end:016x}:deployments"),
                    1,
                )
            })
            .collect();
        assert_eq!(
            has_progress(&revisions, "deployments", range),
            expected,
            "{parts:?}"
        );
        assert!(!has_progress(&revisions, "other", range));
    }
}

/// Runs throughout: no member's view lists a directory owner it never saw as a member (one revision order), and no
/// member's own view shows it `ready` for a range it holds no progress for in some namespace the writer has written
/// (no owner is ready before its copy). Another member's view may lag behind a revoke the owner already applied.
async fn invariants(leaves: Vec<(&'static str, Arc<Leaf>)>, model: Arc<Model>) {
    let mut seen: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    loop {
        sleep(Duration::from_millis(200)).await;
        let written: BTreeSet<String> = model
            .values
            .lock()
            .unwrap()
            .keys()
            .map(|(namespace, _)| namespace.clone())
            .collect();
        for (name, leaf) in &leaves {
            let Some(view) = leaf.view.lock().unwrap().clone() else {
                continue;
            };
            // The directory first: its owners were members at its revision or before.
            let (Ok(directory), Ok(members)) = (view.directory("cdn"), view.members()) else {
                continue;
            };
            let ever = seen.entry(name).or_default();
            ever.extend(members.into_keys());
            for (range, owners) in entries(&directory) {
                for owner in &owners {
                    assert!(
                        ever.contains(&owner.node),
                        "{name} sees owner {} it never saw as a member",
                        owner.node
                    );
                    if owner.state != State::Ready || owner.node != *name {
                        continue;
                    }
                    let revisions = leaf
                        .data
                        .as_ref()
                        .unwrap()
                        .snapshot()
                        .unwrap()
                        .revisions()
                        .unwrap();
                    for namespace in &written {
                        assert!(
                            has_progress(&revisions, namespace, range),
                            "{} is ready for {range:x?} without progress in {namespace}",
                            owner.node
                        );
                    }
                }
            }
        }
    }
}

/// #22 / B-21: data follows ownership through joins, failures, drains and relay faults, with writes running.
async fn replication() -> Vec<String> {
    let handle = Handle::current();
    let mut trace = Vec::new();
    let started = bedrock_lib::monotonic_now();
    let mark = |trace: &mut Vec<String>, event: &str, leaf: &Leaf| {
        trace.push(format!(
            "{} {event} at revision {} with {} ranges",
            started.elapsed().as_millis(),
            leaf.revision.load(Ordering::Relaxed),
            leaf.directory_of("cdn").len()
        ));
    };
    install_disks();
    spawn("api", API, || bedrock_api::run(api()));
    let relays: Vec<NodeHandle> = CELL_RELAYS
        .iter()
        .enumerate()
        .map(|(i, ip)| {
            let name = format!("relay-{}", i + 1);
            let config = relay(&name, ip, "eu-1a", &CELL_RELAYS);
            spawn(&name, ip, move || bedrock_relay::run(config.clone()))
        })
        .collect();
    let ordered = |first: usize| -> Vec<String> {
        (0..3)
            .map(|i| format!("{}:7000", CELL_RELAYS[(first + i) % 3]))
            .collect()
    };
    let model = Arc::new(Model::default());
    let writing = model.clone();
    let writer_node = Handle::current()
        .create_node()
        .name("writer")
        .ip(WRITER.parse().unwrap())
        .init(move || writer(writing.clone()))
        .build();
    let (_, q1) = spawn_holder("holder-1", "10.0.3.21", ordered(0));
    let (q2_node, q2) = spawn_holder("holder-2", "10.0.3.22", ordered(1));
    let (q3_node, q3) = spawn_holder("holder-3", "10.0.3.23", ordered(2));
    let all = |holders: &[(&'static str, &Arc<Leaf>)]| -> Vec<(&'static str, Arc<Leaf>)> {
        holders.iter().map(|(n, l)| (*n, (*l).clone())).collect()
    };

    settled(
        "initial placement",
        &q1,
        &["holder-1", "holder-2", "holder-3"],
    )
    .await;
    check_data(
        "initial placement",
        &model,
        &q1,
        &[("holder-1", &q1), ("holder-2", &q2), ("holder-3", &q3)],
    )
    .await;
    mark(&mut trace, "placed", &q1);

    // A joining member takes ranges; the others hand theirs off and drop what they no longer own.
    let (q4_node, q4) = spawn_holder("holder-4", "10.0.3.24", ordered(0));
    let watched = all(&[
        ("holder-1", &q1),
        ("holder-2", &q2),
        ("holder-3", &q3),
        ("holder-4", &q4),
    ]);
    tokio::spawn(invariants(watched, model.clone()));
    let four = ["holder-1", "holder-2", "holder-3", "holder-4"];
    settled("join", &q1, &four).await;
    assert!(
        entries(&q1.directory_of("cdn"))
            .iter()
            .any(|(_, owners)| owners.iter().any(|o| o.node == "holder-4")),
        "the joining member took no range"
    );
    let holders = [
        ("holder-1", &q1),
        ("holder-2", &q2),
        ("holder-3", &q3),
        ("holder-4", &q4),
    ];
    check_data("join", &model, &q1, &holders).await;
    mark(&mut trace, "joined", &q1);

    // A relay failover within the grace period moves nothing.
    let before = q2.directory_of("cdn");
    handle.kill(relays[0].id());
    sleep(GRACE - Duration::from_secs(2)).await;
    assert_eq!(
        q2.directory_of("cdn"),
        before,
        "relay failover moved ranges"
    );
    handle.restart(relays[0].id());
    settled("relay failover", &q2, &four).await;
    check_data("relay failover", &model, &q2, &holders).await;
    mark(&mut trace, "relay failover", &q2);

    // A member restarted within the grace period keeps its ranges and resumes them.
    let before = q1.directory_of("cdn");
    handle.kill(q2_node.id());
    sleep(Duration::from_secs(3)).await;
    handle.restart(q2_node.id());
    sleep(Duration::from_secs(5)).await;
    assert_eq!(
        q1.directory_of("cdn"),
        before,
        "a restart within grace moved ranges"
    );
    check_data("restart", &model, &q1, &holders).await;
    mark(&mut trace, "restarted", &q1);

    // A member cut off from every relay loses its ranges after the grace period and takes ranges again once healed.
    let network = madsim::net::NetSim::current();
    let relay_ids: Vec<_> = relays.iter().map(NodeHandle::id).collect();
    for relay in &relay_ids {
        network.clog_link(q3_node.id(), *relay);
        network.clog_link(*relay, q3_node.id());
    }
    settled("cut off", &q1, &["holder-1", "holder-2", "holder-4"]).await;
    check_data(
        "cut off",
        &model,
        &q1,
        &[("holder-1", &q1), ("holder-2", &q2), ("holder-4", &q4)],
    )
    .await;
    mark(&mut trace, "cut off", &q1);
    for relay in &relay_ids {
        network.unclog_link(q3_node.id(), *relay);
        network.unclog_link(*relay, q3_node.id());
    }
    settled("healed", &q1, &four).await;
    check_data("healed", &model, &q1, &holders).await;
    mark(&mut trace, "healed", &q1);

    // A drain record (#68 / B-21b) hands a member's ranges off while it stays connected, within the drain's rate, and
    // cancelling it makes the member eligible again. The record sits beside the members in the cell's namespace.
    // The main test node has no IP; operator calls run on the writer's simulated network node.
    let order =
        |record: Option<Drain>| writer_node.spawn(order_drain("cdn.eu-1a", "holder-1", record));
    let record = Drain {
        scope: Scope::Node("holder-1".into()),
        datasets: Vec::new(),
        namespace: None,
        state: drain::State::Draining,
        rate: 1,
    };
    order(Some(record)).await.unwrap();
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
    while holds(&q1, "holder-1") {
        let moving = entries(&q1.directory_of("cdn"))
            .iter()
            .filter(|(_, owners)| owners.iter().any(|o| o.state != State::Ready))
            .count();
        assert!(
            moving <= 1,
            "a drain with rate 1 had {moving} ranges moving"
        );
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "the drained member still holds ranges"
        );
        sleep(Duration::from_millis(100)).await;
    }
    settled("drain record", &q1, &["holder-2", "holder-3", "holder-4"]).await;
    check_data("drain record", &model, &q1, &holders).await;
    assert!(
        q1.members().contains(&"holder-1".to_string()),
        "a drain record removed the member"
    );
    mark(&mut trace, "drain ordered", &q1);
    order(None).await.unwrap();
    until(
        "the cancelled drain's member to take ranges",
        GRACE * 3,
        || holds(&q1, "holder-1"),
    )
    .await;
    settled("drain cancelled", &q1, &four).await;
    check_data("drain cancelled", &model, &q1, &holders).await;
    mark(&mut trace, "drain cancelled", &q1);

    // A killed member's ranges are rebuilt elsewhere after the grace period. The publishing relay dies mid-handoff, and
    // its siblings finish from published state (#41 / B-12b).
    handle.kill(q4_node.id());
    let three = ["holder-1", "holder-2", "holder-3"];
    until("a handoff to start", IDLE + GRACE, || {
        entries(&q1.directory_of("cdn"))
            .iter()
            .any(|(_, owners)| owners.iter().any(|o| o.state == State::Populating))
    })
    .await;
    handle.kill(relays[0].id());
    settled("killed", &q1, &three).await;
    handle.restart(relays[0].id());
    check_data(
        "killed",
        &model,
        &q1,
        &[("holder-1", &q1), ("holder-2", &q2), ("holder-3", &q3)],
    )
    .await;
    mark(&mut trace, "killed", &q1);

    // A draining member gets nothing new and leaves at once; the others take its ranges.
    q3.drain.notify_one();
    settled("drained", &q1, &["holder-1", "holder-2"]).await;
    check_data(
        "drained",
        &model,
        &q1,
        &[("holder-1", &q1), ("holder-2", &q2)],
    )
    .await;
    mark(&mut trace, "drained", &q1);

    // Without a relay majority nothing moves or is revoked, even when a member returns.
    handle.kill(relays[1].id());
    handle.kill(relays[2].id());
    let before = q1.directory_of("cdn");
    let revision = q1.revision.load(Ordering::Relaxed);
    handle.restart(q4_node.id());
    sleep(GRACE + IDLE).await;
    assert_eq!(
        q1.directory_of("cdn"),
        before,
        "placement moved without a majority"
    );
    assert_eq!(
        q1.revision.load(Ordering::Relaxed),
        revision,
        "a write happened without a majority"
    );
    mark(&mut trace, "frozen", &q1);
    handle.restart(relays[1].id());
    handle.restart(relays[2].id());
    settled("majority back", &q1, &["holder-1", "holder-2", "holder-4"]).await;
    check_data(
        "majority back",
        &model,
        &q1,
        &[("holder-1", &q1), ("holder-2", &q2), ("holder-4", &q4)],
    )
    .await;
    mark(&mut trace, "majority back", &q1);
    trace.push(format!("{} writes", model.writes.load(Ordering::SeqCst)));
    trace
}

/// The owners that serve `hash`: every one listed for it that is not still `populating`.
fn serving(directory: &Directory, hash: u64) -> BTreeSet<&str> {
    let (_, owners) = directory.range(..=hash).next_back().unwrap();
    owners
        .iter()
        .filter(|o| o.state != State::Populating)
        .map(|o| o.node.as_str())
        .collect()
}

/// While the writer is away, `reference`'s directory lists for every hash exactly the serving owners it had `before`
/// (nobody new is ready, nobody stops serving), and each of them stores every value it serves (#224). `before` must have no
/// handoff under way: one whose target the relay fixed before it lost the writer may still finish.
async fn waits(
    what: &str,
    before: &Directory,
    reference: &Leaf,
    holders: &[(&str, &Arc<Leaf>)],
    values: &Values,
) {
    let until = bedrock_lib::monotonic_now() + IDLE + GRACE;
    while bedrock_lib::monotonic_now() < until {
        let directory = reference.directory_of("cdn");
        for start in before.keys().chain(directory.keys()) {
            assert_eq!(
                serving(&directory, *start),
                serving(before, *start),
                "{what}: serving owners of {start:x} changed without the writer"
            );
        }
        let held: BTreeMap<_, _> = holders
            .iter()
            .map(|(name, leaf)| (*name, stored(leaf.data.as_ref().unwrap())))
            .collect();
        for (at, value) in values {
            for owner in serving(&directory, hash_of("cdn", &at.0, &at.1)) {
                assert_eq!(
                    held[owner].get(at).map(|(_, value)| value),
                    Some(value),
                    "{what}: {owner} serves {at:?} without its value"
                );
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// A healthy cell keeps its authority through isolation and a complete relay restart: it accepts a drain and its
/// cancellation. Moving product data waits for the writer (#224), and every range keeps its serving owners meanwhile.
async fn autonomous_cell() -> Vec<String> {
    install_disks();
    let handle = Handle::current();
    let api_node = spawn("api", API, || bedrock_api::run(api()));
    let relays: Vec<_> = CELL_RELAYS
        .iter()
        .enumerate()
        .map(|(i, ip)| {
            let name = format!("relay-{i}");
            let mut config = relay(&name, ip, "eu-1a", &CELL_RELAYS);
            // Failure domains may differ within the configured cell quorum.
            config.node.location.failure_domain = format!("rack-{i}");
            spawn(&name, ip, move || bedrock_relay::run(config.clone()))
        })
        .collect();
    let addresses: Vec<_> = CELL_RELAYS.iter().map(|ip| format!("{ip}:7000")).collect();
    let names = ["cdn-1", "cdn-2", "cdn-3", "cdn-4"];
    let leaves: Vec<_> = names
        .iter()
        .zip(["10.0.2.31", "10.0.2.32", "10.0.2.33", "10.0.2.34"])
        .map(|(name, ip)| spawn_holder(name, ip, addresses.clone()))
        .collect();
    let holders: Vec<_> = names
        .into_iter()
        .zip(leaves.iter().map(|(_, leaf)| leaf))
        .collect();
    let operator = handle
        .create_node()
        .name("operator")
        .ip(WRITER.parse().unwrap())
        .build();
    settled("before isolation", &leaves[0].1, &names).await;
    let values: Values = (0..KEYS)
        .map(|n| {
            let key = format!("k{n:02}").into_bytes();
            ((NAMESPACE.into(), key), format!("v{n}").into_bytes())
        })
        .collect();
    let written = values.clone();
    operator
        .spawn(async move {
            for (n, ((namespace, key), value)) in written.iter().enumerate() {
                while write("cdn", namespace, key, Some(value), &n.to_string())
                    .await
                    .is_err()
                {
                    sleep(Duration::from_millis(200)).await;
                }
            }
        })
        .await
        .unwrap();
    // Nothing else writes, so the data checks have no writer to pause.
    let model = Model {
        values: Mutex::new(values.clone()),
        paused: AtomicBool::new(true),
        ..Model::default()
    };
    check_data("before isolation", &model, &leaves[0].1, &holders).await;
    let before = leaves[1].1.directory_of("cdn");
    assert!(holds(&leaves[1].1, "cdn-1"));
    handle.kill(api_node.id());
    // Identity is checked before even parsing a Raft packet or delivering it to consensus.
    operator
        .spawn(async {
            let peers = Peers::new(&Admin::new());
            let channel = peers
                .channel(
                    &format!("{}:7000", CELL_RELAYS[0]),
                    bedrock_lib::transport::Class::Control,
                )
                .unwrap();
            let mut client = pb::cell_control_client::CellControlClient::new(channel);
            let mut voters: Vec<_> = CELL_RELAYS.iter().map(|ip| format!("{ip}:7000")).collect();
            voters.sort();
            let packet = pb::ControlPacket {
                region: "eu".into(),
                dc: "arn1".into(),
                cell: "eu-1a".into(),
                voters,
                voter_ids: CELL_RELAYS
                    .iter()
                    .map(|ip| (format!("{ip}:7000"), (*ip).into()))
                    .collect(),
                payload: vec![0xff],
            };
            for mismatch in 0..4 {
                let mut wrong = packet.clone();
                match mismatch {
                    0 => wrong.region = "other".into(),
                    1 => wrong.dc = "other".into(),
                    2 => wrong.cell = "other".into(),
                    _ => wrong.voters[0] = "10.0.2.99:7000".into(),
                }
                assert_eq!(
                    client.step(wrong).await.unwrap_err().code(),
                    tonic::Code::PermissionDenied
                );
            }
            assert_eq!(
                client.step(packet).await.unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        })
        .await
        .unwrap();
    let record = Drain {
        scope: Scope::Node("cdn-1".into()),
        datasets: Vec::new(),
        namespace: None,
        state: drain::State::Draining,
        rate: 1,
    };
    let request = pb::ControlWrite {
        namespace: "cdn.eu-1a".into(),
        key: Drain::key("cdn-1").into_bytes(),
        value: Some(record.encode()),
        expected: None,
        expected_term: 0,
        idempotency_key: format!("{}:autonomous-drain", now()),
    };
    let apply = |request: pb::ControlWrite| {
        operator.spawn(async move {
            for attempt in 0..15 {
                match control_write(CELL_RELAYS[attempt % 3], request.clone()).await {
                    Ok(revision) => return revision,
                    Err(error) => {
                        assert!(attempt < 14, "cell operator write failed: {error}");
                        sleep(Duration::from_millis(200)).await;
                    }
                }
            }
            unreachable!()
        })
    };
    let drain_revision = apply(request.clone()).await.unwrap();
    let drained = &leaves[1].1;
    waits("drain", &before, drained, &holders, &values).await;
    // The cell acted on the drain: a move off cdn-1 has started and is waiting for the writer.
    assert!(drained.directory_of("cdn").values().any(|owners| {
        owners.iter().any(|o| o.state == State::Populating)
            && owners
                .iter()
                .any(|o| o.node == "cdn-1" && o.state == State::Leaving)
    }));
    assert_eq!(leaves[1].1.members(), names);
    for relay in &relays {
        handle.kill(relay.id());
    }
    sleep(Duration::from_secs(3)).await;
    for relay in &relays {
        handle.restart(relay.id());
    }
    // A fresh subscriber proves the restarted authority serves the same owners, not a leaf's cached view.
    let dashboard = Arc::new(Leaf::default());
    let observed = dashboard.clone();
    let fresh = handle
        .create_node()
        .name("fresh-dashboard")
        .ip("10.0.2.39".parse().unwrap())
        .build();
    fresh.spawn(async move {
        let (view, target) = View::new("cdn", "eu-1a");
        let view = Arc::new(view);
        *observed.view.lock().unwrap() = Some(view.clone());
        let peers = Arc::new(Peers::new(&Admin::new()));
        let session = Session::start(peers.clone(), addresses, vec![target]).unwrap();
        loop {
            sleep(Duration::from_millis(100)).await;
            if let Some(revision) = session.applied("membership", "cdn.eu-1a") {
                observed.revision.store(revision, Ordering::Relaxed);
            }
            view.refresh(&session, &peers).unwrap();
        }
    });
    until(
        "durable drain after all relay restarts",
        Duration::from_secs(60),
        || {
            dashboard.revision.load(Ordering::Relaxed) >= drain_revision
                && dashboard.members() == names
                && dashboard.directory_of("cdn") == drained.directory_of("cdn")
        },
    )
    .await;
    assert_eq!(
        apply(request.clone()).await.unwrap(),
        drain_revision,
        "durable operator retry changed revision"
    );
    let cancel = pb::ControlWrite {
        value: None,
        idempotency_key: format!("{}:autonomous-cancel", now()),
        ..request.clone()
    };
    apply(cancel).await.unwrap();
    // No relay has heard the writer since it restarted, only its own replay log.
    waits("cancel", &before, &dashboard, &holders, &values).await;
    // A single surviving configured voter cannot acknowledge an operator mutation.
    handle.kill(relays[1].id());
    handle.kill(relays[2].id());
    sleep(IDLE + Duration::from_secs(5)).await;
    let revision = dashboard.revision.load(Ordering::Relaxed);
    let minority = pb::ControlWrite {
        idempotency_key: format!("{}:minority-drain", now()),
        ..request
    };
    let result = operator
        .spawn(async move { control_write(CELL_RELAYS[0], minority).await })
        .await
        .unwrap();
    assert!(
        result.is_err(),
        "a minority acknowledged an operator mutation"
    );
    sleep(Duration::from_secs(3)).await;
    assert_eq!(
        dashboard.revision.load(Ordering::Relaxed),
        revision,
        "minority published a mutation"
    );
    handle.restart(relays[1].id());
    handle.restart(relays[2].id());
    waits("majority back", &before, &dashboard, &holders, &values).await;
    // With the writer back the move finishes, and the cancelled drain leaves cdn-1 eligible.
    handle.restart(api_node.id());
    settled("API back", &dashboard, &names).await;
    assert!(holds(&dashboard, "cdn-1"), "the cancel was not honoured");
    check_data("API back", &model, &dashboard, &holders).await;
    vec![
        format!("drain revision {drain_revision}"),
        format!("cancel revision {revision}"),
    ]
}

/// `cdn`'s directory as the history checker's placement.
fn placed_now(leaf: &Leaf) -> Placement {
    entries(&leaf.directory_of("cdn"))
        .into_iter()
        .map(|(range, owners)| {
            let owners = owners
                .into_iter()
                .map(|owner| {
                    let state = match owner.state {
                        State::Populating => OwnerState::Populating,
                        State::Ready => OwnerState::Ready,
                        State::Leaving => OwnerState::Leaving,
                    };
                    (owner.node, state)
                })
                .collect();
            (range, owners)
        })
        .collect()
}

/// Runs throughout the operations scenario: the directory tiles the hash space, every range keeps the `cdn` replica
/// count of owners holding its data (`ready` or `leaving`), and no change leaves a range without a serving owner. No member stays down past
/// the grace period there, so every member counts as healthy. A restarted reference bootstraps its view again, so a
/// handoff is checked only between views whose revision did not go back.
async fn redundancy(reference: Arc<Leaf>, members: BTreeSet<String>) {
    let mut before: Option<(u64, Placement)> = None;
    loop {
        sleep(Duration::from_millis(100)).await;
        let revision = reference.revision.load(Ordering::Relaxed);
        let placed = placed_now(&reference);
        if placed.is_empty() {
            before = None;
            continue;
        }
        check_coverage(&placed).unwrap();
        for (range, owners) in &placed {
            let holding = owners
                .iter()
                .filter(|(_, state)| *state != OwnerState::Populating)
                .count();
            assert!(
                holding >= default_replicas("cdn"),
                "range {range:x?} fell to {owners:?}"
            );
        }
        match &before {
            Some((seen, earlier)) if *seen <= revision => {
                check_handoff(earlier, &placed, &members).unwrap();
            }
            _ => {}
        }
        before = Some((revision, placed));
    }
}

fn holds(leaf: &Leaf, node: &str) -> bool {
    entries(&leaf.directory_of("cdn"))
        .iter()
        .any(|(_, owners)| owners.iter().any(|o| o.node == node))
}

/// #104 / B-63: operating a live cell while writes run. It scales out, cancels a drain mid-handoff, scales in, drains
/// below the replica count, drains the whole cell and restarts every holder and relay in turn. Throughout, every range
/// keeps the `cdn` replica count of owners holding its data ([`redundancy`]); after each step, data follows ownership ([`check_data`]), which
/// also proves that nobody keeps a partial copy outside its ranges.
async fn operations() -> Vec<String> {
    let handle = Handle::current();
    let mut trace = Vec::new();
    let started = bedrock_lib::monotonic_now();
    let mark = |trace: &mut Vec<String>, event: &str, leaf: &Leaf| {
        trace.push(format!(
            "{} {event} at revision {} with {} ranges",
            started.elapsed().as_millis(),
            leaf.revision.load(Ordering::Relaxed),
            leaf.directory_of("cdn").len()
        ));
    };
    install_disks();
    spawn("api", API, || bedrock_api::run(api()));
    let relays: Vec<NodeHandle> = CELL_RELAYS
        .iter()
        .enumerate()
        .map(|(i, ip)| {
            let name = format!("relay-{}", i + 1);
            let config = relay(&name, ip, "eu-1a", &CELL_RELAYS);
            spawn(&name, ip, move || bedrock_relay::run(config.clone()))
        })
        .collect();
    for (i, ip) in OTHER_RELAYS.iter().enumerate() {
        let name = format!("relay-b-{i}");
        let config = relay(&name, ip, "eu-1b", &OTHER_RELAYS);
        spawn(&name, ip, move || bedrock_relay::run(config.clone()));
    }
    let ordered = |first: usize| -> Vec<String> {
        (0..3)
            .map(|i| format!("{}:7000", CELL_RELAYS[(first + i) % 3]))
            .collect()
    };
    let holder = |name: &'static str, ip: &str, cell: &'static str, relays: Vec<String>| {
        let leaf = Leaf {
            data: Some(Arc::new(MemoryEngine::new("cdn"))),
            ..Leaf::default()
        };
        spawn_member(name, ip, "cdn", cell, relays, leaf)
    };
    let model = Arc::new(Model::default());
    let writing = model.clone();
    handle
        .create_node()
        .name("writer")
        .ip(WRITER.parse().unwrap())
        .init(move || writer(writing.clone()))
        .build();
    // Operator writes and route reads need an address; the main test node has none.
    let operator = handle
        .create_node()
        .name("operator")
        .ip("10.0.4.90".parse().unwrap())
        .build();
    let order = |id: &'static str, record: Option<Drain>| {
        operator.spawn(order_drain("cdn.eu-1a", id, record))
    };
    let state_of = |id: &'static str| operator.spawn(drain_state("cdn", id));
    let draining = |scope: Scope, rate: u32| Drain {
        scope,
        datasets: Vec::new(),
        namespace: None,
        state: drain::State::Draining,
        rate,
    };
    let (n1, q1) = holder("holder-1", "10.0.4.21", "eu-1a", ordered(0));
    let (n2, q2) = holder("holder-2", "10.0.4.22", "eu-1a", ordered(1));
    let (n3, q3) = holder("holder-3", "10.0.4.23", "eu-1a", ordered(2));
    let (_, qb) = holder(
        "holder-b",
        "10.0.4.31",
        "eu-1b",
        vec![format!("{OTHER_RELAY}:7000")],
    );
    let three = ["holder-1", "holder-2", "holder-3"];
    settled("initial placement", &q1, &three).await;
    settled("other cell", &qb, &["holder-b"]).await;
    check_data(
        "initial placement",
        &model,
        &q1,
        &[("holder-1", &q1), ("holder-2", &q2), ("holder-3", &q3)],
    )
    .await;
    mark(&mut trace, "placed", &q1);
    let members = [
        "holder-1", "holder-2", "holder-3", "holder-4", "holder-5", "holder-6",
    ];
    tokio::spawn(redundancy(
        q1.clone(),
        members.iter().map(|n| n.to_string()).collect(),
    ));

    // Scale out: two members join and take ranges.
    let (n4, q4) = holder("holder-4", "10.0.4.24", "eu-1a", ordered(0));
    let (n5, q5) = holder("holder-5", "10.0.4.25", "eu-1a", ordered(1));
    let five = ["holder-1", "holder-2", "holder-3", "holder-4", "holder-5"];
    let all = [
        ("holder-1", &q1),
        ("holder-2", &q2),
        ("holder-3", &q3),
        ("holder-4", &q4),
        ("holder-5", &q5),
    ];
    settled("scale out", &q1, &five).await;
    assert!(holds(&q1, "holder-4") && holds(&q1, "holder-5"));
    check_data("scale out", &model, &q1, &all).await;
    mark(&mut trace, "scaled out", &q1);

    // A drain cancelled while one of its handoffs is in flight: the target is eligible again and no copy is left behind.
    order(
        "holder-1",
        Some(draining(Scope::Node("holder-1".into()), 1)),
    )
    .await
    .unwrap();
    // The ranges holder-1 is leaving. A leaving owner never turns `ready` again: it goes once the others are ready.
    let leaving = |leaf: &Leaf| -> Vec<(u64, u64)> {
        entries(&leaf.directory_of("cdn"))
            .into_iter()
            .filter(|(_, owners)| {
                owners
                    .iter()
                    .any(|o| o.node == "holder-1" && o.state == State::Leaving)
            })
            .map(|(range, _)| range)
            .collect()
    };
    until("a drain handoff in flight", Duration::from_secs(60), || {
        !leaving(&q1).is_empty()
    })
    .await;
    let moving = leaving(&q1);
    let cancelled = order("holder-1", None).await.unwrap();
    // The cancel must land while that handoff is still in flight: at its revision holder-1 is still leaving there.
    until("the cancel applied", Duration::from_secs(30), || {
        q1.revision.load(Ordering::Relaxed) >= cancelled
    })
    .await;
    assert!(
        leaving(&q1)
            .iter()
            .any(|(start, _)| moving.iter().any(|range| within(*range, *start))),
        "the drain's handoff of {moving:x?} finished before the cancel"
    );
    settled("drain cancelled mid-handoff", &q1, &five).await;
    assert!(
        holds(&q1, "holder-1"),
        "the cancelled drain's target holds nothing"
    );
    check_data("drain cancelled mid-handoff", &model, &q1, &all).await;
    mark(&mut trace, "drain cancelled mid-handoff", &q1);

    // Scale in: two members drain completely and stay members holding nothing, then are removed.
    for id in ["holder-4", "holder-5"] {
        order(id, Some(draining(Scope::Node(id.into()), 2)))
            .await
            .unwrap();
    }
    settled("scale in", &q1, &three).await;
    check_data("scale in", &model, &q1, &all).await;
    for id in ["holder-4", "holder-5"] {
        assert!(
            q1.members().contains(&id.to_string()),
            "{id} left on a drain"
        );
        let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(30);
        while state_of(id).await.unwrap() != Some(drain::State::Drained) {
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "{id}'s drain completed"
            );
            sleep(Duration::from_millis(200)).await;
        }
    }
    handle.kill(n4.id());
    handle.kill(n5.id());
    until("drained members removed", IDLE + GRACE * 2, || {
        q1.members() == three
    })
    .await;
    mark(&mut trace, "scaled in", &q1);

    // Draining below the replica count moves nothing: no member is left to take the ranges, so the target keeps them.
    // holder-3 drains first, which leaves the replica count of members owning every range; holder-2's drain then has no
    // eligible taker.
    let two = ["holder-1", "holder-2"];
    assert_eq!(two.len(), default_replicas("cdn"));
    for id in ["holder-3", "holder-2"] {
        order(id, Some(draining(Scope::Node(id.into()), 1)))
            .await
            .unwrap();
        if id == "holder-3" {
            settled("holder-3 drained", &q1, &two).await;
        }
    }
    let deadline = bedrock_lib::monotonic_now() + GRACE + IDLE;
    while bedrock_lib::monotonic_now() < deadline {
        assert!(
            placed(&q1.directory_of("cdn"), &two),
            "a drain below the replica count moved a range"
        );
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        state_of("holder-2").await.unwrap(),
        Some(drain::State::Draining)
    );
    order("holder-2", None).await.unwrap();
    order("holder-3", None).await.unwrap();
    settled("drains below replicas cancelled", &q1, &three).await;
    check_data(
        "drain below replicas",
        &model,
        &q1,
        &[("holder-1", &q1), ("holder-2", &q2), ("holder-3", &q3)],
    )
    .await;
    mark(&mut trace, "drain below replicas held", &q1);

    // A cell drain moves nothing (every cell keeps its own copy) and gives the cell no new assignments: a member joining
    // the drained cell gets nothing, and the other cell is untouched.
    let other = qb.revision.load(Ordering::Relaxed);
    let before = qb.directory_of("cdn");
    order("eu-1a", Some(draining(Scope::Cell("eu-1a".into()), 1)))
        .await
        .unwrap();
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(30);
    while state_of("eu-1a").await.unwrap() != Some(drain::State::Drained) {
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "the cell drain completed"
        );
        sleep(Duration::from_millis(200)).await;
    }
    let (n6, q6) = holder("holder-6", "10.0.4.26", "eu-1a", ordered(2));
    until("holder-6 joined", Duration::from_secs(60), || {
        q1.members().contains(&"holder-6".to_string())
    })
    .await;
    let deadline = bedrock_lib::monotonic_now() + GRACE + IDLE;
    while bedrock_lib::monotonic_now() < deadline {
        assert!(
            placed(&q1.directory_of("cdn"), &three),
            "a cell drain moved a range"
        );
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        qb.revision.load(Ordering::Relaxed),
        other,
        "the other cell changed"
    );
    assert_eq!(qb.directory_of("cdn"), before);
    order("eu-1a", None).await.unwrap();
    let four = ["holder-1", "holder-2", "holder-3", "holder-6"];
    let held = [
        ("holder-1", &q1),
        ("holder-2", &q2),
        ("holder-3", &q3),
        ("holder-6", &q6),
    ];
    settled("cell drain cancelled", &q1, &four).await;
    assert!(
        holds(&q1, "holder-6"),
        "the cancelled cell drain still excludes a joiner"
    );
    check_data("cell drain cancelled", &model, &q1, &held).await;
    mark(&mut trace, "cell drain", &q1);

    // Rolling restart: each holder, then each relay, restarted within the grace period while writes run.
    for (node, leaf) in [(&n1, &q2), (&n2, &q1), (&n3, &q1), (&n6, &q1)] {
        handle.kill(node.id());
        sleep(Duration::from_secs(3)).await;
        handle.restart(node.id());
        sleep(Duration::from_secs(5)).await;
        settled("holder restart", leaf, &four).await;
        check_data("holder restart", &model, leaf, &held).await;
    }
    for relay in &relays {
        handle.kill(relay.id());
        sleep(Duration::from_secs(3)).await;
        handle.restart(relay.id());
        sleep(Duration::from_secs(5)).await;
        settled("relay restart", &q1, &four).await;
        check_data("relay restart", &model, &q1, &held).await;
    }
    mark(&mut trace, "rolling restart", &q1);
    trace.push(format!("{} writes", model.writes.load(Ordering::SeqCst)));
    trace
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run<F: Future<Output = Vec<String>> + 'static>(seed: u64, scenario: fn() -> F) -> Vec<String> {
    std::thread::spawn(move || harness::run(seed, scenario()))
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_MEMBERSHIP_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test membership -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_MEMBERSHIP_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42])
}

#[test]
fn membership_follows_relay_streams_and_replays_per_seed() {
    for seed in seeds() {
        let first = run(seed, scenario);
        assert_eq!(first, run(seed, scenario), "seed {seed} changed its trace");
        println!("membership seed {seed}: {first:?}");
    }
}

#[test]
fn data_follows_ownership_through_faults_and_replays_per_seed() {
    for seed in seeds() {
        let first = run(seed, replication);
        assert_eq!(
            first,
            run(seed, replication),
            "seed {seed} changed its trace"
        );
        println!("replication seed {seed}: {first:?}");
    }
}

#[test]
fn placement_follows_membership_and_replays_per_seed() {
    for seed in seeds() {
        let first = run(seed, placement);
        assert_eq!(first, run(seed, placement), "seed {seed} changed its trace");
        println!("placement seed {seed}: {first:?}");
    }
}

#[test]
fn cell_authority_survives_upstream_loss_restart_and_minority_and_replays_per_seed() {
    for seed in seeds() {
        let first = run(seed, autonomous_cell);
        assert_eq!(
            first,
            run(seed, autonomous_cell),
            "seed {seed} changed its trace"
        );
        println!("autonomous cell seed {seed}: {first:?}");
    }
}

#[test]
fn operations_keep_redundancy_and_data_and_replay_per_seed() {
    for seed in seeds() {
        let first = run(seed, operations);
        assert_eq!(
            first,
            run(seed, operations),
            "seed {seed} changed its trace"
        );
        println!("operations seed {seed}: {first:?}");
    }
}
