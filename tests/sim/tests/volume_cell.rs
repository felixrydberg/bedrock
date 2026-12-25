//! #114 / S-06 end to end: real relays place a one-cell DC's `volume` ranges on real `bedrock-volume` nodes, and a
//! Compute holder commits through `bedrock_compute`'s volume client while
//!
//! - the cell's first three owners bootstrap ready from an empty directory,
//! - a drain hands one owner's range to a new node, which copies from the sealed leaving owner and becomes ready only
//!   through the generation it reported to its relay, and
//! - an owner loses its disk and repairs from its peers through the topology record and the cell's routes.
//!
//! A second scenario puts all of the cell's load on one actor: placement by load (#127 / S-19) narrows its range around
//! it without moving its slots.
//!
//! A third scenario (#107 / B-66) cuts the cell's leading relay off just before its followers apply the first owners, and
//! wipes an owner that only the two lagging relays can answer for: it must not take its empty disk for a new node's.
//!
//! A fourth scenario (#268) cuts an owner off from the relays, but not from the hosts, until the relays replace it; in a
//! variant, one of the relays is cut off with it. A fifth cuts every owner off from the relays, briefly and then for
//! longer: a short outage refuses no claim, and a long one stops only new claims.
//!
//! A sixth scenario (#282) cuts the old owner off in the middle of a move, before or after it sealed the range, and in
//! variants lets it come back while the new owner waits to copy from the others.
//!
//! Every acknowledged commit is read back afterwards, and a seed replays the same trace. Replay one seed with
//! `BEDROCK_VOLUME_CELL_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_compute::actors::volume::{Host, Slot, Writer, slot_nodes};
use bedrock_lib::actors::{self, ActorId, Dc, FORMAT_VERSION, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::node::ServiceConfig;
use bedrock_lib::placement::{Directory, State};
use bedrock_lib::reconciliation::drain::{self, Drain, Scope};
use bedrock_lib::replication::pb as rpb;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Access, Disks, Fingerprint, MemoryFactory};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_sim::harness;
use bedrock_volume::VolumeConfig;
use bedrock_volume::{repair, store};
use madsim::net::NetSim;
use madsim::runtime::{Handle, NodeHandle};
use madsim::task::NodeId;
use prost::Message;
use tokio::time::sleep;

const API: &str = "10.0.4.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.4.11", "10.0.4.12", "10.0.4.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.4.21", "10.0.4.22"];
const VOLUMES: [(&str, &str); 4] = [
    ("v1", "10.0.4.31"),
    ("v2", "10.0.4.32"),
    ("v3", "10.0.4.33"),
    ("v4", "10.0.4.34"),
];
const OBSERVER: &str = "10.0.4.50";
const HOLDERS: [&str; 2] = ["10.0.4.60", "10.0.4.61"];
/// Each phase waits for this many more acknowledged commits.
const STEP: usize = 8;

fn service(name: &str, ip: &str, data_dir: &str, datasets: &[&str]) -> ServiceConfig {
    let mut cfg = harness::service(name, ip, CELL, &RELAYS, API, datasets);
    cfg.node.data_dir = data_dir.into();
    cfg
}

/// A volume node. Its disk is `/data/{name}-{disk}`; raising `disk` before a restart gives it an empty one.
fn volume(name: &'static str, ip: &'static str, disk: Arc<AtomicU64>) -> NodeHandle {
    harness::spawn(name, ip, move || {
        let data_dir = format!("/data/{name}-{}", disk.load(Ordering::SeqCst));
        bedrock_volume::run(VolumeConfig {
            service: service(name, ip, &data_dir, &[]),
            s3: None,
            sibling_relays: BTreeMap::new(),
            cache_mb: 64,
        })
    })
}

fn actor() -> pb::Actor {
    pb::Actor {
        namespace: "ns".into(),
        id: format!("eu_{}a", "c".repeat(25)),
        kind: 0,
    }
}

fn topology() -> Topology {
    Topology {
        format_version: FORMAT_VERSION,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: DC.into(),
            cells: vec![CELL.into()],
        }],
        previous_dcs: Vec::new(),
    }
}

fn client() -> Client {
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        RELAYS.iter().map(|ip| format!("{ip}:7000")).collect(),
        String::new(),
    )
}

/// The current `volume` directory. A new client each time: a client caches its table until told it is stale.
async fn directory() -> Directory {
    match client().routes(VOLUME, None).await {
        Ok(table) => table.directories.get(VOLUME).cloned().unwrap_or_default(),
        Err(_) => Directory::new(),
    }
}

/// The owners of the whole hash space, when one entry covers it and all are ready.
fn ready_owners(directory: &Directory) -> Option<Vec<String>> {
    let mut owners = Vec::new();
    for entry in directory.values() {
        if entry.iter().any(|o| o.state != State::Ready) {
            return None;
        }
        let mut nodes: Vec<String> = entry.iter().map(|o| o.node.clone()).collect();
        nodes.sort();
        if !owners.is_empty() && owners != nodes {
            return None;
        }
        owners = nodes;
    }
    (!owners.is_empty()).then_some(owners)
}

/// The actor's slots from the current routes, through a new client as in [`directory`].
async fn slots() -> Option<[Slot; 3]> {
    let table = client().routes(VOLUME, None).await.ok()?;
    let topology = topology();
    let regions = BTreeMap::from([("eu".to_owned(), topology.clone())]);
    let id = ActorId::parse(&regions, &actor().id).unwrap();
    let tables = BTreeMap::from([(CELL.to_owned(), table)]);
    slot_nodes(&id, &topology, &tables).ok()
}

/// One `PUT` through the API's write listener; the committed sequence on success.
async fn put(dataset: &str, namespace: &str, key: &str, value: Vec<u8>, id: &str) -> Option<u64> {
    let (status, body) = harness::http_send(
        &format!("{API}:7002"),
        "PUT",
        &format!("/v1/{dataset}/{namespace}/{key}"),
        Some(TOKEN),
        Some(id),
        value,
        Duration::from_secs(5),
    )
    .await
    .ok()?;
    (200..300)
        .contains(&status)
        .then(|| std::str::from_utf8(&body).unwrap().parse().unwrap())
}

fn now() -> u64 {
    bedrock_lib::wall_ms()
}

async fn control_write(request: rpb::ControlWrite) {
    let peers = Peers::new(&Admin::new());
    for attempt in 0..30 {
        let address = format!("{}:7000", RELAYS[attempt % 3]);
        let channel = peers
            .channel(&address, bedrock_lib::transport::Class::Control)
            .unwrap();
        let mut client = rpb::cell_control_client::CellControlClient::new(channel);
        let mut call = tonic::Request::new(request.clone());
        call.metadata_mut()
            .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
        match tokio::time::timeout(Duration::from_secs(12), client.write(call)).await {
            Ok(Ok(_)) => return,
            Ok(Err(status)) if status.code() == tonic::Code::InvalidArgument => {
                panic!("the cell refused the operator write: {status}")
            }
            _ => {}
        }
        sleep(Duration::from_millis(500)).await;
    }
    panic!("the cell did not take the operator write");
}

async fn until<F: Future<Output = bool>>(what: &str, within: Duration, check: impl Fn() -> F) {
    harness::until_some(what, within, Duration::from_millis(500), || async {
        check().await.then_some(())
    })
    .await;
}

/// What the holder acknowledged, by commit number.
#[derive(Default)]
struct Holder {
    writing: AtomicBool,
    acked: Mutex<Vec<u64>>,
    reopened: AtomicU64,
}

impl Holder {
    fn count(&self) -> usize {
        self.acked.lock().unwrap().len()
    }
}

fn change(n: u64) -> Vec<pb::Change> {
    vec![pb::Change {
        key: format!("k{n:04}").into_bytes(),
        value: Some(n.to_be_bytes().to_vec().into()),
    }]
}

fn names(slots: &[Slot; 3]) -> Vec<String> {
    slots.iter().map(|s| s.identity.node_id.clone()).collect()
}

/// A writer and the slot nodes it opened on.
async fn open(host: &Arc<Host>) -> Option<(Writer, Vec<String>)> {
    let slots = slots().await?;
    let on = names(&slots);
    match Writer::open(host.clone(), actor(), slots, 0).await {
        Ok(w) => Some((w, on)),
        Err(_) => None,
    }
}

/// Commits one change at a time, reopening on new slots whenever the writer stops. With `follow`, it also reopens as
/// soon as the routes move the actor's slots, as a Compute host does; without, it keeps its slots until they fail.
async fn hold(holder: Arc<Holder>, follow: bool) {
    let host = Host::start(
        Arc::new(Peers::new(&Admin::new())),
        pb::Holder {
            cell: CELL.into(),
            host: "compute-1".into(),
        },
    );
    let mut writer: Option<(Writer, Vec<String>)> = None;
    let mut n = 0;
    while holder.writing.load(Ordering::SeqCst) {
        // A Compute host reopens on the actor's new slots when the routes move them.
        let now = if follow {
            slots().await.map(|s| names(&s))
        } else {
            None
        };
        if let (Some((_, on)), Some(now)) = (&writer, &now)
            && on != now
        {
            let (old, _) = writer.take().unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(5), old.release(0)).await;
        }
        if writer.as_ref().is_none_or(|(w, _)| !w.serving()) {
            writer = open(&host).await;
            if writer.is_none() {
                sleep(Duration::from_millis(500)).await;
                continue;
            }
            holder.reopened.fetch_add(1, Ordering::SeqCst);
        }
        n += 1;
        // A commit waits for a quorum of its slots; after a handoff or a wipe that quorum may be gone, and a Compute
        // host would reopen on the new routes.
        let commit = writer.as_ref().unwrap().0.commit(change(n), None, n);
        match tokio::time::timeout(Duration::from_secs(5), commit).await {
            Ok(Ok(_)) => holder.acked.lock().unwrap().push(n),
            Ok(Err(_)) | Err(_) => writer = None,
        }
        sleep(Duration::from_millis(200)).await;
    }
    if let Some((writer, _)) = writer {
        let _ = writer.release(0).await;
    }
}

/// Each volume node's actor claim record, on every disk it had.
fn claims(disks: &Disks, generations: &[Arc<AtomicU64>]) -> Vec<String> {
    let key = store::claim_key(&store::Actor::new(&actor()).unwrap());
    let mut out = Vec::new();
    for ((name, _), disk) in VOLUMES.iter().zip(generations) {
        for d in 0..=disk.load(Ordering::SeqCst) {
            let dir = std::path::PathBuf::from(format!("/data/{name}-{d}"));
            let record = disks
                .get(&dir, "volume")
                .and_then(|engine| engine.get(&key).unwrap())
                .map(|bytes| pb::ClaimRecord::decode(bytes.as_slice()).unwrap());
            out.push(format!("{name}-{d}: {record:?}"));
        }
    }
    out
}

/// A booted cell: its disks, its relays, each volume node's disk generation, the volume nodes started, and an observer
/// node.
struct Cell {
    disks: Arc<Disks>,
    relays: Vec<NodeHandle>,
    generations: Vec<Arc<AtomicU64>>,
    nodes: Vec<NodeHandle>,
    observer: NodeHandle,
}

/// Whether the relay at `ip` has an owner of a `volume` range on disk, applied or only logged.
fn owners_logged(disks: &Disks, ip: &str) -> bool {
    disks
        .get(std::path::Path::new(&format!("/data/{ip}")), "control")
        .and_then(|engine| engine.get(b"cell-control-v1").unwrap())
        .is_some_and(|saved| saved.windows(13).any(|key| key == b"range/volume/"))
}

/// Starts the API, relays, Quicksilvers and the first `volumes` volume nodes, and writes the topology record, which
/// repair reads to find an actor's cells.
async fn boot(volumes: usize) -> Cell {
    boot_with(volumes, None).await
}

/// Runs, with the relays' nodes, once the first relay, which leads, committed the cell's first `volume` owners and before
/// it tells any follower.
type Committed = Box<dyn Fn(&[NodeId]) + Send + Sync>;

/// [`boot`], running `committed` at its moment: the first relay's next write to its control disk after a follower logged
/// the owners. The leader learns of the commit from that follower's acknowledgement, and saves the commit and what it
/// applies before it sends either on.
async fn boot_with(volumes: usize, committed: Option<Committed>) -> Cell {
    let handle = Handle::current();
    let ids: Arc<Mutex<Vec<NodeId>>> = Arc::default();
    let spawned = ids.clone();
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let (followers, committed) = (disks.clone(), Mutex::new(committed));
    let watch = move |access| {
        let mut pending = committed.lock().unwrap();
        if access == Access::Write
            && pending.is_some()
            && RELAYS[1..].iter().any(|ip| owners_logged(&followers, ip))
        {
            pending.take().unwrap()(&spawned.lock().unwrap());
        }
        None
    };
    // Only the first relay's control disk, so `watch` sees no other write and never its own reads.
    let leader = Disks::new(Arc::new(watch), None, false, Fingerprint::new());
    let first = std::path::PathBuf::from(format!("/data/{}", RELAYS[0]));
    let namespaces = Arc::new(MemoryFactory::default());
    let opened = disks.clone();
    install(Hooks {
        engine: Box::new(move |dir, name| {
            let disks = if dir == first && name == "control" {
                &leader
            } else {
                &*opened
            };
            disks.open(dir, name) as Arc<dyn StorageEngine>
        }),
        namespaces: Box::new(move || namespaces.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    harness::spawn("api", API, || {
        bedrock_api::run(harness::api(API, TOKEN, "http://10.0.4.99:9000"))
    });
    let relays: Vec<NodeHandle> = RELAYS
        .into_iter()
        .map(|ip| {
            harness::spawn(&format!("relay-{ip}"), ip, move || {
                bedrock_relay::run(harness::cell_relay(
                    ip,
                    CELL,
                    &[API],
                    &RELAYS,
                    TOKEN,
                    Duration::from_secs(20),
                ))
            })
        })
        .collect();
    *ids.lock().unwrap() = relays.iter().map(NodeHandle::id).collect();
    for (i, ip) in QUICKSILVERS.into_iter().enumerate() {
        let name = format!("qs-{i}");
        let config = service(&name, ip, &format!("/data/{name}"), &["quicksilver"]);
        harness::spawn(&name, ip, move || bedrock_quicksilver::run(config.clone()));
    }
    let generations: Vec<Arc<AtomicU64>> = (0..4).map(|_| Arc::default()).collect();
    let nodes: Vec<NodeHandle> = VOLUMES[..volumes]
        .iter()
        .zip(&generations)
        .map(|((name, ip), disk)| volume(name, ip, disk.clone()))
        .collect();
    let observer = handle
        .create_node()
        .name("observer")
        .ip(OBSERVER.parse().unwrap())
        .build();
    observer
        .spawn(async {
            let key = String::from_utf8(actors::topology_key("eu")).unwrap();
            until("the topology write", Duration::from_secs(60), || async {
                put(
                    actors::DATASET,
                    actors::NAMESPACE,
                    &key,
                    topology().encode_to_vec(),
                    "topology-eu",
                )
                .await
                .is_some()
            })
            .await;
        })
        .await
        .unwrap();
    Cell {
        disks,
        relays,
        generations,
        nodes,
        observer,
    }
}

async fn scenario(follow: bool) -> Vec<String> {
    let handle = Handle::current();
    let Cell {
        disks,
        generations,
        mut nodes,
        observer,
        ..
    } = boot(3).await;
    let mut trace = Vec::new();
    let observed = |want: &'static [&'static str]| {
        observer.spawn(async move {
            until(
                &format!("owners {want:?}"),
                Duration::from_secs(300),
                || async {
                    ready_owners(&directory().await).is_some_and(|owners| {
                        owners == want.iter().map(|s| s.to_string()).collect::<Vec<_>>()
                    })
                },
            )
            .await;
        })
    };
    observed(&["v1", "v2", "v3"]).await.unwrap();
    trace.push("bootstrapped v1 v2 v3".to_owned());

    let holder = Arc::new(Holder::default());
    holder.writing.store(true, Ordering::SeqCst);
    let computer = handle
        .create_node()
        .name("compute-1")
        .ip(HOLDERS[0].parse().unwrap())
        .build();
    let holding = computer.spawn(hold(holder.clone(), follow));
    let progress = |what: &'static str, from: usize| {
        let holder = holder.clone();
        observer.spawn(async move {
            until(what, Duration::from_secs(300), || {
                let holder = holder.clone();
                async move { holder.count() >= from + STEP }
            })
            .await;
        })
    };
    progress("commits before the handoff", 0).await.unwrap();
    trace.push(format!("acked {}", holder.count()));

    // Handoff: drain v3 into the new node v4.
    nodes.push(volume(VOLUMES[3].0, VOLUMES[3].1, generations[3].clone()));
    let record = Drain {
        scope: Scope::Node("v3".into()),
        datasets: Vec::new(),
        namespace: None,
        state: drain::State::Draining,
        rate: 1,
    };
    observer
        .spawn(control_write(rpb::ControlWrite {
            namespace: bedrock_lib::membership::namespace(VOLUME, CELL),
            key: Drain::key("v3").into_bytes(),
            value: Some(record.encode()),
            expected: None,
            expected_term: 0,
            idempotency_key: format!("{}:drain-v3", now()),
        }))
        .await
        .unwrap();
    observed(&["v1", "v2", "v4"]).await.unwrap();
    trace.push("handed v3 to v4".to_owned());
    progress("commits after the handoff", holder.count())
        .await
        .unwrap();
    trace.push(format!("acked {}", holder.count()));

    // v1 loses its disk and repairs from v2 and v4.
    handle.kill(nodes[0].id());
    generations[0].fetch_add(1, Ordering::SeqCst);
    sleep(Duration::from_millis(100)).await;
    handle.restart(nodes[0].id());
    trace.push("wiped v1".to_owned());
    let from = holder.count();
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(300);
    while holder.count() < from + STEP {
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "no commits after the wipe within 300 s; slots:\n{}",
            claims(&disks, &generations).join("\n")
        );
        sleep(Duration::from_millis(500)).await;
    }
    // A repair that may lift its range mark first waits out claims in flight at the loss (#77 / B-58).
    sleep(repair::HOLD + Duration::from_secs(30)).await;
    // v1 repaired: its new disk holds the actor again.
    let key = store::claim_key(&store::Actor::new(&actor()).unwrap());
    let repaired = disks
        .get(std::path::Path::new("/data/v1-1"), "volume")
        .and_then(|engine| engine.get(&key).unwrap());
    assert!(
        repaired.is_some(),
        "v1 did not repair; slots:\n{}",
        claims(&disks, &generations).join("\n")
    );
    progress("commits after v1 repaired", holder.count())
        .await
        .unwrap();
    holder.writing.store(false, Ordering::SeqCst);
    holding.await.unwrap();
    let acked = holder.acked.lock().unwrap().clone();
    trace.push(format!(
        "acked {acked:?} reopened {}",
        holder.reopened.load(Ordering::SeqCst)
    ));

    let read = read_back(acked).await;
    trace.push(format!("read {read}"));
    trace
}

/// A new holder on its own node reads every acknowledged commit back; how many it read.
async fn read_back(acked: Vec<u64>) -> usize {
    let reader = Handle::current()
        .create_node()
        .name("compute-2")
        .ip(HOLDERS[1].parse().unwrap())
        .build();
    reader
        .spawn(async move {
            let host = Host::start(
                Arc::new(Peers::new(&Admin::new())),
                pb::Holder {
                    cell: CELL.into(),
                    host: "compute-2".into(),
                },
            );
            let mut writer = None;
            for _ in 0..120 {
                writer = open(&host).await;
                if writer.is_some() {
                    break;
                }
                sleep(Duration::from_millis(500)).await;
            }
            let (writer, _) = writer.expect("a new holder opens");
            let keys = acked
                .iter()
                .map(|n| format!("k{n:04}").into_bytes())
                .collect();
            let values = writer.read(keys).await.unwrap();
            assert_eq!(values.len(), acked.len(), "a read answers every key");
            for (n, value) in acked.iter().zip(&values) {
                assert_eq!(
                    value.value.as_deref(),
                    Some(&n.to_be_bytes()[..]),
                    "acknowledged commit {n} was lost"
                );
            }
            values.len()
        })
        .await
        .unwrap()
}

/// The actor's range in `directory`: its start and its end.
fn hot_range(directory: &Directory) -> (u64, u128) {
    let hash = store::Actor::new(&actor()).unwrap().hash();
    let (&start, _) = directory.range(..=hash).next_back().unwrap();
    let end = directory
        .range(start + 1..)
        .next()
        .map_or(1 << 64, |(next, _)| u128::from(*next));
    (start, end)
}

/// #127 / S-19: four volume nodes, three replicas, and one actor serving all of the cell's load. Placement by load
/// narrows the actor's range around it, sub-bucket by sub-bucket, handing the cold rest to the fourth node, and never
/// moves the actor itself: that would only make its taker as hot.
async fn hot_actor() -> Vec<String> {
    let Cell { observer, .. } = boot(4).await;
    let mut trace = Vec::new();
    let settled = observer
        .spawn(async {
            // Placement settles first: every range ready, and nothing changed for a minute.
            let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(600);
            let (mut last, mut since) = (Directory::new(), bedrock_lib::monotonic_now());
            loop {
                let directory = directory().await;
                if directory != last {
                    (last, since) = (directory.clone(), bedrock_lib::monotonic_now());
                }
                let ready = !directory.is_empty()
                    && directory
                        .values()
                        .all(|o| o.iter().all(|o| o.state == State::Ready));
                if ready && since.elapsed() >= Duration::from_secs(60) {
                    return directory;
                }
                assert!(
                    bedrock_lib::monotonic_now() < deadline,
                    "placement did not settle within 600 s"
                );
                sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .unwrap();
    let (start, end) = hot_range(&settled);
    let wide = end - u128::from(start);
    // The actor's slots in slot order, which a narrowing must leave exactly as they are.
    let before = observer
        .spawn(async { names(&slots().await.expect("the actor's slots")) })
        .await
        .unwrap();
    trace.push(format!("hot actor on {before:?} in [{start:x}, {end:x})"));

    let holder = Arc::new(Holder::default());
    holder.writing.store(true, Ordering::SeqCst);
    let computer = Handle::current()
        .create_node()
        .name("compute-1")
        .ip(HOLDERS[0].parse().unwrap())
        .build();
    let holding = computer.spawn(hold(holder.clone(), true));
    let narrowed = observer
        .spawn(async move {
            let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(900);
            loop {
                let (start, end) = hot_range(&directory().await);
                // Its slots never move or change order, however its range is cut.
                if let Some(now) = slots().await {
                    assert_eq!(names(&now), before, "the hot actor's slots moved");
                }
                if (end - u128::from(start)) * 16 <= wide {
                    return (start, end);
                }
                assert!(
                    bedrock_lib::monotonic_now() < deadline,
                    "the hot actor's range [{start:x}, {end:x}) did not narrow to a sixteenth within 900 s"
                );
                sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .unwrap();
    trace.push(format!("narrowed to [{:x}, {:x})", narrowed.0, narrowed.1));
    holder.writing.store(false, Ordering::SeqCst);
    holding.await.unwrap();
    let acked = holder.acked.lock().unwrap().clone();
    trace.push(format!("acked {}", acked.len()));
    let read = read_back(acked).await;
    trace.push(format!("read {read}"));
    trace
}

/// The slot store of a volume node's disk, as it stands.
fn disk(disks: &Disks, dir: &str) -> Option<store::Store> {
    let store = store::Store::new(disks.get(std::path::Path::new(dir), "volume")?);
    store.recover().unwrap();
    Some(store)
}

/// #107 / B-66: the routes a starting volume node reads are discovery, and a majority of relays can answer with views
/// that all lag the last commit: the followers have it logged at most, not applied. The leader is cut
/// off from both followers just before they learn that the cell's first owners committed, pushes them to the volume
/// nodes, and dies. `v1`, which by then holds its range, loses its disk and can ask only the two followers. Taking its
/// empty store for a new node's would let it vote blank, without the promises it may have made.
async fn stale_start() -> Vec<String> {
    let committed = |ids: &[NodeId]| {
        for follower in &ids[1..] {
            NetSim::current().clog_link(ids[0], *follower);
        }
        // Neither follower can replace the leader, so they go on lagging.
        NetSim::current().clog_link(ids[1], ids[2]);
        NetSim::current().clog_link(ids[2], ids[1]);
    };
    let Cell {
        disks,
        relays,
        generations,
        observer,
        ..
    } = boot_with(0, Some(Box::new(committed))).await;
    // Slots read the topology before they take a claim, and Quicksilver's own placement needs the relay leader: both
    // must be settled before the volume nodes join, since the cut follows at once.
    observer
        .spawn(async {
            let key = actors::topology_key("eu");
            until("the topology read", Duration::from_secs(60), || async {
                let found = client()
                    .get("quicksilver", actors::DATASET, actors::NAMESPACE, &key, 1)
                    .await;
                found.is_ok_and(|found| found.value.is_some())
            })
            .await;
        })
        .await
        .unwrap();
    let nodes: Vec<NodeHandle> = VOLUMES[..3]
        .iter()
        .zip(&generations)
        .map(|((name, ip), disk)| volume(name, ip, disk.clone()))
        .collect();
    let mut trace = Vec::new();
    let handle = Handle::current();
    let holding = |dir: &str| disk(&disks, dir).is_some_and(|s| !s.held().list().is_empty());
    harness::until_ok(
        "every first owner holding its range",
        Duration::from_secs(60),
        Duration::from_millis(50),
        || {
            VOLUMES[..3]
                .iter()
                .all(|(name, _)| holding(&format!("/data/{name}-0")))
        },
    )
    .await;
    handle.kill(relays[0].id());
    handle.kill(nodes[0].id());
    generations[0].fetch_add(1, Ordering::SeqCst);
    sleep(Duration::from_millis(100)).await;
    handle.restart(nodes[0].id());
    // Both followers answer throughout, so only their lag can hold the node back.
    for _ in 0..20 {
        sleep(Duration::from_secs(1)).await;
        let fresh = disk(&disks, "/data/v1-1").and_then(|s| s.fresh());
        assert_ne!(
            fresh,
            Some(true),
            "v1 took its lost disk for a new node's from relays that lag the commit of its range"
        );
    }
    trace.push("v1 waited for a current view".to_owned());

    for a in &relays {
        for b in &relays {
            NetSim::current().unclog_link(a.id(), b.id());
        }
    }
    handle.restart(relays[0].id());
    // No slot takes a claim before a majority of the relays confirmed its range (#268), so the first commits come now,
    // while v1 waits to copy.
    let holder = Arc::new(Holder::default());
    holder.writing.store(true, Ordering::SeqCst);
    let computer = handle
        .create_node()
        .name("compute-1")
        .ip(HOLDERS[0].parse().unwrap())
        .build();
    let writing = computer.spawn(hold(holder.clone(), false));
    harness::until_ok(
        "commits at v2 and v3",
        Duration::from_secs(60),
        Duration::from_millis(50),
        || holder.count() >= STEP,
    )
    .await;
    holder.writing.store(false, Ordering::SeqCst);
    writing.await.unwrap();
    let acked = holder.acked.lock().unwrap().clone();
    trace.push(format!("acked {}", acked.len()));

    harness::until_ok(
        "v1 holding its range again",
        repair::HOLD + Duration::from_secs(120),
        Duration::from_millis(500),
        || holding("/data/v1-1"),
    )
    .await;
    assert_eq!(
        disk(&disks, "/data/v1-1").and_then(|s| s.fresh()),
        Some(false)
    );
    let key = store::claim_key(&store::Actor::new(&actor()).unwrap());
    assert!(
        disks
            .get(std::path::Path::new("/data/v1-1"), "volume")
            .and_then(|engine| engine.get(&key).unwrap())
            .is_some(),
        "v1 holds its range without the actor's claim"
    );
    let read = read_back(acked).await;
    trace.push(format!("v1 repaired, read {read}"));
    trace
}

/// #282: `v3` hands its range to `v4` and is cut off from the relays before `v4` has a copy: having `sealed` the range
/// or not, and coming `back` while `v4` waits out [`repair::HOLD`] or not. The relays must replace it with `v4`, which
/// copies from `v1` and `v2`, and `v4`'s slot must then work: the actor goes on once `v1` is gone.
async fn cut_mid_move(sealed: bool, back: bool) -> Vec<String> {
    let handle = Handle::current();
    let Cell {
        disks,
        relays,
        generations,
        mut nodes,
        observer,
    } = boot(3).await;
    let entry = |what: &'static str, within: Duration, check: fn(&[(String, State)]) -> bool| {
        observer.spawn(async move {
            until(what, within, || async {
                let directory = directory().await;
                !directory.is_empty()
                    && directory.values().all(|owners| {
                        let mut owners: Vec<_> =
                            owners.iter().map(|o| (o.node.clone(), o.state)).collect();
                        owners.sort_by(|a, b| a.0.cmp(&b.0));
                        check(&owners)
                    })
            })
            .await;
        })
    };
    let minutes = |n: u64| Duration::from_secs(60 * n);
    entry("the first owners", minutes(2), |o| {
        o.len() == 3 && o.iter().all(|(_, s)| *s == State::Ready)
    })
    .await
    .unwrap();
    let holder = Arc::new(Holder::default());
    holder.writing.store(true, Ordering::SeqCst);
    let computer = handle
        .create_node()
        .name("compute-1")
        .ip(HOLDERS[0].parse().unwrap())
        .build();
    let holding = computer.spawn(hold(holder.clone(), true));
    let progress = |what: &'static str| {
        let (holder, from) = (holder.clone(), holder.count());
        async move {
            let done = || holder.count() >= from + STEP;
            harness::until_ok(what, minutes(5), Duration::from_millis(500), done).await;
        }
    };
    progress("commits before the move").await;
    // Longer than a volume node takes to report the sizes that show its range whole.
    sleep(Duration::from_secs(40)).await;

    // The drain waits for a node to take the range, so v3 is the owner that moves.
    let record = Drain {
        scope: Scope::Node("v3".into()),
        datasets: Vec::new(),
        namespace: None,
        state: drain::State::Draining,
        rate: 1,
    };
    observer
        .spawn(control_write(rpb::ControlWrite {
            namespace: bedrock_lib::membership::namespace(VOLUME, CELL),
            key: Drain::key("v3").into_bytes(),
            value: Some(record.encode()),
            expected: None,
            expected_term: 0,
            idempotency_key: format!("{}:drain-v3", now()),
        }))
        .await
        .unwrap();
    let (name, ip) = VOLUMES[3];
    nodes.push(volume(name, ip, generations[3].clone()));
    let net = NetSim::current();
    let (v3, v4) = (nodes[2].id(), nodes[3].id());
    // v4 gets no copy from v3. Its request to seal the range arrives only in the `sealed` variants.
    net.clog_link(v3, v4);
    if !sealed {
        net.clog_link(v4, v3);
    }
    entry("the move from v3 to v4", minutes(2), |o| {
        o.iter().any(|(n, s)| n == "v3" && *s == State::Leaving)
            && o.iter().any(|(n, s)| n == "v4" && *s == State::Populating)
    })
    .await
    .unwrap();
    let marked = |dir: &str| disk(&disks, dir).unwrap();
    if sealed {
        harness::until_ok(
            "v3 sealing its range",
            minutes(1),
            Duration::from_millis(100),
            || !marked("/data/v3-0").sealed().list().is_empty(),
        )
        .await;
    }
    for relay in &relays {
        net.clog_link(relay.id(), v3);
        net.clog_link(v3, relay.id());
    }
    entry("v3 replaced", minutes(3), |o| {
        o.iter().all(|(n, _)| n != "v3")
    })
    .await
    .unwrap();
    assert_eq!(
        !marked("/data/v3-0").sealed().list().is_empty(),
        sealed,
        "v3 was cut off at the wrong moment"
    );
    assert!(marked("/data/v4-0").held().list().is_empty());
    if back {
        sleep(repair::HOLD / 3).await;
        net.unclog_link(v3, v4);
        net.unclog_link(v4, v3);
        for relay in &relays {
            net.unclog_link(relay.id(), v3);
            net.unclog_link(v3, relay.id());
        }
    }
    entry("v4 in v3's place", repair::HOLD + minutes(1), |o| {
        o.iter()
            .map(|(n, s)| (n.as_str(), *s))
            .eq(["v1", "v2", "v4"].map(|n| (n, State::Ready)))
    })
    .await
    .unwrap();
    let mut trace = vec![format!("v4 replaced v3, acked {}", holder.count())];
    let key = store::claim_key(&store::Actor::new(&actor()).unwrap());
    harness::until_ok(
        "v4's slot voting",
        minutes(2),
        Duration::from_millis(500),
        || {
            disks
                .get(std::path::Path::new("/data/v4-0"), "volume")
                .and_then(|engine| engine.get(&key).unwrap())
                .is_some_and(|b| !pb::ClaimRecord::decode(b.as_slice()).unwrap().repaired)
        },
    )
    .await;
    handle.kill(nodes[0].id());
    progress("commits at v2 and v4").await;
    holder.writing.store(false, Ordering::SeqCst);
    holding.await.unwrap();
    let acked = holder.acked.lock().unwrap().clone();
    trace.push(format!("acked {}", acked.len()));
    trace.push(format!("read {}", read_back(acked).await));
    trace
}

/// Opens another actor on `slots` and waits until every slot has its claim. A slot reads the topology before it takes a
/// claim, so this gives each the route to Quicksilver, as a node that has served for a while has it; without one, a node
/// cut off from the relays refuses every claim.
async fn warm(observer: &NodeHandle, slots: [Slot; 3]) -> Writer {
    observer
        .spawn(async move {
            let holder = pb::Holder {
                cell: CELL.into(),
                host: "observer".into(),
            };
            let host = Host::start(Arc::new(Peers::new(&Admin::new())), holder);
            let writer = Writer::open(host, other(), slots, 0).await.unwrap();
            // Long enough for the slot that was not needed to take the claim too.
            sleep(Duration::from_secs(5)).await;
            writer
        })
        .await
        .unwrap()
}

fn other() -> pb::Actor {
    pb::Actor {
        id: format!("eu_d{}a", "c".repeat(24)),
        ..actor()
    }
}

/// How many of the first owners take a reservation of [`actor`] at `epoch`.
async fn reserving(epoch: u64) -> usize {
    let peers = Peers::new(&Admin::new());
    let mut taken = 0;
    for (_, ip) in &VOLUMES[..3] {
        let channel = peers
            .channel(
                &format!("{ip}:7000"),
                bedrock_lib::transport::Class::Control,
            )
            .unwrap();
        let request = pb::ReserveRequest {
            actor: Some(actor()),
            epoch,
            version: 0,
        };
        let mut slot = pb::volume_client::VolumeClient::new(channel);
        let answer = tokio::time::timeout(Duration::from_secs(2), slot.reserve(request)).await;
        taken += usize::from(
            matches!(answer, Ok(Ok(a)) if a.get_ref().refused == pb::Refusal::None as i32),
        );
    }
    taken
}

/// #268: every owner loses the relays. For 7 s none refuses a reservation: at worst the last confirmation was asked for 6
/// s before the outage and the next one 6 s after it. Past [`repair::CONFIRMED`] they refuse, while an actor that is
/// awake goes on committing, and once the relays are back they take reservations again.
async fn relay_outage() -> Vec<String> {
    let Cell {
        relays,
        nodes,
        observer,
        ..
    } = boot(3).await;
    let slots = observer
        .spawn(async {
            until("the first owners", Duration::from_secs(120), || async {
                ready_owners(&directory().await).is_some_and(|o| o == ["v1", "v2", "v3"])
            })
            .await;
            slots().await.expect("slots from the current routes")
        })
        .await
        .unwrap();
    let writer = warm(&observer, slots).await;
    let net = NetSim::current();
    let outage = |on: bool| {
        for relay in &relays {
            for node in &nodes {
                for (a, b) in [(relay.id(), node.id()), (node.id(), relay.id())] {
                    if on {
                        net.clog_link(a, b);
                    } else {
                        net.unclog_link(a, b);
                    }
                }
            }
        }
    };
    let reserve = |epoch| observer.spawn(reserving(epoch));
    let mut epoch = 0;
    outage(true);
    for second in 0..20 {
        if second == 7 {
            outage(false);
        }
        epoch += 1;
        assert_eq!(reserve(epoch).await.unwrap(), 3, "refused at {second} s");
        sleep(Duration::from_secs(1)).await;
    }
    outage(true);
    sleep(repair::CONFIRMED + Duration::from_secs(1)).await;
    assert_eq!(reserve(epoch + 1).await.unwrap(), 0, "taken unconfirmed");
    observer
        .spawn(async move {
            let commit = writer.commit(change(1), None, 1);
            let commit = tokio::time::timeout(Duration::from_secs(5), commit).await;
            assert!(matches!(commit, Ok(Ok(_))), "an awake actor stopped");
            assert!(writer.serving());
        })
        .await
        .unwrap();
    outage(false);
    let mut waited = 0;
    while reserve(epoch + 2 + waited).await.unwrap() < 3 {
        waited += 1;
        assert!(waited < 30, "refused after the outage");
        sleep(Duration::from_secs(1)).await;
    }
    vec![format!("reservations again after {waited} s")]
}

/// #268: `v3` loses its relays but still answers hosts, and the relays give its range to `v4`. A host with the old
/// routes claims the actor for the first time at `v1` and `v3` while one with the new routes claims it at `v2` and
/// `v4`. Each has two of its three slots, so only `v3` can keep both from serving. With `minority`, `v3` still reaches
/// one relay, which is cut off from the other two and goes on naming `v3`.
async fn replaced_while_serving(minority: bool) -> Vec<String> {
    let Cell {
        relays,
        generations,
        nodes,
        observer,
        ..
    } = boot(3).await;
    let find = |observer: &NodeHandle| {
        observer.spawn(async {
            until("the first owners", Duration::from_secs(120), || async {
                ready_owners(&directory().await).is_some_and(|o| o == ["v1", "v2", "v3"])
            })
            .await;
            slots().await.expect("slots from the current routes")
        })
    };
    let old = find(&observer).await.unwrap();
    let writer = warm(&observer, old.clone()).await;
    observer
        .spawn(async move { writer.release(0).await.unwrap() })
        .await
        .unwrap();
    // Longer than a volume node takes to report the sizes that show its range whole.
    sleep(Duration::from_secs(40)).await;
    let net = NetSim::current();
    let cut = |a: NodeId, b: NodeId| {
        net.clog_link(a, b);
        net.clog_link(b, a);
    };
    let (majority, lone) = relays.split_at(3 - usize::from(minority));
    for relay in majority {
        cut(relay.id(), nodes[2].id());
        for lone in lone {
            cut(relay.id(), lone.id());
        }
    }
    // The relays notice the silence after 30 s and drop v3 20 s later. A node that joins sooner is given ranges by a
    // planned move, which waits for v3.
    sleep(Duration::from_secs(70)).await;
    let (name, ip) = VOLUMES[3];
    let _v4 = volume(name, ip, generations[3].clone());
    let new = observer
        .spawn(async {
            until("v4 in v3's place", Duration::from_secs(300), || async {
                ready_owners(&directory().await).is_some_and(|o| o == ["v1", "v2", "v4"])
            })
            .await;
            slots().await.expect("slots from the current routes")
        })
        .await
        .unwrap();
    let mut trace = vec![format!("{:?} became {:?}", names(&old), names(&new))];

    // Each host reaches two of its slots: the old routes' host not v2, the new routes' host not v1.
    let mut opened = Vec::new();
    for ((name, ip), (slots, lost)) in ["compute-1", "compute-2"]
        .into_iter()
        .zip(HOLDERS)
        .zip([(old, nodes[1].id()), (new, nodes[0].id())])
    {
        let computer = Handle::current()
            .create_node()
            .name(name)
            .ip(ip.parse().unwrap())
            .build();
        cut(computer.id(), lost);
        let writer = computer
            .spawn(async move {
                let holder = pb::Holder {
                    cell: CELL.into(),
                    host: name.into(),
                };
                let host = Host::start(Arc::new(Peers::new(&Admin::new())), holder);
                Writer::open(host, actor(), slots, 0).await
            })
            .await
            .unwrap();
        trace.push(match &writer {
            Ok(writer) => format!("{name} opened at epoch {}", writer.epoch()),
            Err(error) => format!("{name} refused: {error:?}"),
        });
        opened.push((computer, writer));
    }
    let mut committed = 0;
    for (n, (computer, writer)) in (1..).zip(opened) {
        if let Ok(writer) = writer {
            let commit = computer
                .spawn(async move {
                    let commit = writer.commit(change(n), None, n);
                    tokio::time::timeout(Duration::from_secs(5), commit).await
                })
                .await
                .unwrap();
            committed += usize::from(matches!(commit, Ok(Ok(_))));
        }
    }
    trace.push(format!("{committed} of the hosts committed"));
    assert_eq!(committed, 1, "one host serves the actor: {trace:?}");
    trace
}

fn run(seed: u64, follow: bool) -> Vec<String> {
    run_with(seed, move || scenario(follow))
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread, with room for `run`'s futures, resets the simulator's seeded std map hashing.
fn run_with<F: Future<Output = Vec<String>> + 'static>(
    seed: u64,
    scenario: impl FnOnce() -> F + Send + 'static,
) -> Vec<String> {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || harness::run(seed, Box::pin(scenario())))
        .unwrap()
        .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_VOLUME_CELL_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test volume_cell -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_VOLUME_CELL_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3])
}

#[test]
fn a_cell_hands_off_and_repairs_volume_ranges_without_losing_commits_and_replays_per_seed() {
    for seed in seeds() {
        let first = run(seed, true);
        assert_eq!(first, run(seed, true), "seed {seed} changed its trace");
        println!("volume cell seed {seed}: {first:?}");
    }
}

/// The holder keeps its slots through the handoff, so v4 copies v3's sealed log while v1 and v2 commit past it. After
/// v1 is wiped, v2 and v4 are the voting slots, and v4 must catch up for a claim to commit.
#[test]
fn a_slot_left_behind_by_a_handoff_catches_up_after_another_is_wiped() {
    for seed in seeds() {
        let first = run(seed, false);
        assert_eq!(first, run(seed, false), "seed {seed} changed its trace");
        println!("volume cell (kept slots) seed {seed}: {first:?}");
    }
}

#[test]
fn a_hot_actor_range_narrows_around_it_without_moving_it_and_replays_per_seed() {
    for seed in seeds() {
        let first = run_with(seed, hot_actor);
        assert_eq!(
            first,
            run_with(seed, hot_actor),
            "seed {seed} changed its trace"
        );
        println!("volume cell (hot actor) seed {seed}: {first:?}");
    }
}

#[test]
fn a_wiped_owner_never_starts_fresh_from_relays_that_lag_its_assignment() {
    for seed in seeds() {
        let first = run_with(seed, stale_start);
        assert_eq!(
            first,
            run_with(seed, stale_start),
            "seed {seed} changed its trace"
        );
        println!("volume cell (stale start) seed {seed}: {first:?}");
    }
}

#[test]
fn a_replaced_owner_cut_off_from_its_relays_lets_no_second_host_serve() {
    for (seed, minority) in seeds().into_iter().flat_map(|s| [(s, false), (s, true)]) {
        let run = || run_with(seed, move || replaced_while_serving(minority));
        let first = run();
        assert_eq!(first, run(), "seed {seed} changed its trace");
        println!("volume cell (replaced owner, minority {minority}) seed {seed}: {first:?}");
    }
}

#[test]
fn a_short_relay_outage_refuses_no_claim_and_a_long_one_stops_no_awake_actor() {
    for seed in seeds() {
        let first = run_with(seed, relay_outage);
        assert_eq!(
            first,
            run_with(seed, relay_outage),
            "seed {seed} changed its trace"
        );
        println!("volume cell (relay outage) seed {seed}: {first:?}");
    }
}

/// One test per variant, so they run in parallel.
fn replaced_mid_move(sealed: bool, back: bool) {
    for seed in seeds() {
        let run = || run_with(seed, move || cut_mid_move(sealed, back));
        let first = run();
        assert_eq!(first, run(), "seed {seed} changed its trace");
        println!("volume cell (cut mid-move, sealed {sealed}, back {back}) seed {seed}: {first:?}");
    }
}

#[test]
fn an_owner_cut_off_mid_move_is_replaced() {
    replaced_mid_move(false, false);
}

#[test]
fn a_sealed_owner_cut_off_mid_move_is_replaced() {
    replaced_mid_move(true, false);
}

#[test]
fn an_owner_back_after_its_replacement_mid_move_changes_nothing() {
    replaced_mid_move(false, true);
}

#[test]
fn a_sealed_owner_back_after_its_replacement_mid_move_changes_nothing() {
    replaced_mid_move(true, true);
}
