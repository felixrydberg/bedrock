//! #82 / B-34 acceptance over the real entry points: after a publish writes ref keys through the API, each artifact is
//! held, verified, by exactly two of the cell's four `bedrock-cdn` nodes, the owners of its range, and a held-only ask
//! of any other node finds nothing. #93 / B-45 acceptance follows ([`readiness`]). Runs the real relay, API and CDN
//! entry points. Replay one seed with
//! `BEDROCK_CDN_HOLDERS_SEED=42` and the documented simulation flags.
//!
//! #91 / B-43 acceptance, with S3 emptied so every copy must come from a peer: a killed holder is replaced and two
//! verified holders return; a node joining takes ranges and a node drained hands its ranges off; and at every check
//! through all three, each artifact has a verified copy at one of its range's ready or leaving owners.
//!
//! #222 acceptance ([`a_quarantined_cache`]): a holder whose artifact cache fails is healthy and holds its artifacts again
//! without a restart, with its engine untouched.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_cdn::artifact_storage::{Artifacts, Hash, Memory, Origin};
use bedrock_cdn::artifact_transfer::Transfer;
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::ref_key;
use bedrock_lib::client::Client;
use bedrock_lib::health::protection;
use bedrock_lib::health::storage::StorageHealth;
use bedrock_lib::membership::View;
use bedrock_lib::placement::{self, Directory, State};
use bedrock_lib::reconciliation::drain::{self, Drain, Scope};
use bedrock_lib::relays::client::Session;
use bedrock_lib::replication::pb;
use bedrock_lib::sim::{Hooks, install, install_artifacts};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{
    Access, ArtifactAccess, ArtifactFault, Disks, Fingerprint, MemoryFactory, SimArtifacts,
};
use bedrock_lib::transport::Peers;
use bedrock_sim::harness;
use hyper::body::Bytes;
use madsim::runtime::{Handle, NodeHandle};
use madsim::task::NodeId;
use tokio::time::sleep;

const API: &str = "10.0.6.1";
const S3: &str = "http://10.0.6.99:9000";
const RELAYS: [&str; 3] = ["10.0.6.11", "10.0.6.12", "10.0.6.13"];
const HOLDERS: [&str; 4] = ["10.0.6.21", "10.0.6.22", "10.0.6.23", "10.0.6.24"];
/// The holder that joins after the kill (#91 / B-43).
const JOINER: &str = "10.0.6.25";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const GRACE: Duration = Duration::from_secs(20);
const ARTIFACTS: usize = 8;

/// One ref key written through the API, retried with the same idempotency key until it commits.
async fn retain(sha256: &Hash) {
    let key = String::from_utf8(ref_key(sha256, "d1").unwrap()).unwrap();
    let path = format!("/v1/cdn/deployments/{key}");
    let idempotency = format!("cdn-holders-{key}");
    harness::until_some(
        &format!("retain {key}"),
        Duration::from_secs(60),
        Duration::from_millis(200),
        || async {
            harness::http_send(
                &format!("{API}:7002"),
                "PUT",
                &path,
                Some(TOKEN),
                Some(&idempotency),
                Vec::new(),
                Duration::from_secs(5),
            )
            .await
            .ok()
            .filter(|(status, _)| (200..300).contains(status))
            .map(|_| ())
        },
    )
    .await;
}

/// The CDN node at `ip`; simulation runs without TLS, so its identity is not checked.
fn peer(ip: &str) -> bedrock_lib::replication::pb::Member {
    bedrock_lib::replication::pb::Member {
        node_id: ip.into(),
        address: format!("{ip}:7000"),
        ..Default::default()
    }
}

fn artifact(i: usize) -> Bytes {
    format!("artifact {i}").repeat(1000).into()
}

/// Starts the cell's API and relays, and returns how often each node wrote to its engines.
fn start_cell() -> Arc<Mutex<BTreeMap<NodeId, usize>>> {
    let writes = Arc::new(Mutex::new(BTreeMap::new()));
    let counted = writes.clone();
    let faults = move |access| {
        if access == Access::Write {
            let mut writes = counted.lock().unwrap();
            *writes.entry(madsim::plugin::node()).or_default() += 1;
        }
        None
    };
    let disks = Arc::new(Disks::new(
        Arc::new(faults),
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
    harness::spawn("api", API, || {
        bedrock_api::run(harness::api(API, TOKEN, S3))
    });
    for ip in RELAYS {
        harness::spawn(ip, ip, move || {
            bedrock_relay::run(harness::cell_relay(ip, CELL, &[API], &RELAYS, TOKEN, GRACE))
        });
    }
    writes
}

async fn scenario() -> Vec<String> {
    start_cell();
    let handle = Handle::current();
    let mut nodes = BTreeMap::new();
    for (i, ip) in HOLDERS.iter().enumerate() {
        nodes.insert(format!("cdn-{}", i + 1), start_holder(i + 1, ip).id());
    }
    handle
        .create_node()
        .name("client")
        .ip("10.0.6.90".parse().unwrap())
        .build()
        .spawn(check(handle.clone(), nodes))
        .await
        .unwrap()
}

fn start_holder(n: usize, ip: &'static str) -> NodeHandle {
    let name = format!("cdn-{n}");
    let config = harness::service(&name, ip, CELL, &RELAYS, API, &["cdn"]);
    harness::spawn(&name, ip, move || bedrock_cdn::run(config.clone()))
}

async fn check(handle: Handle, nodes: BTreeMap<String, NodeId>) -> Vec<String> {
    let started = bedrock_lib::monotonic_now();
    let mut trace = Vec::new();
    // A client that only asks holders for their copies; its own S3 is empty.
    let admin = Admin::new();
    // The cell's placement as members see it, read without joining.
    let peers = Arc::new(Peers::new(&admin));
    let (view, target) = View::new("cdn", CELL);
    let relays = harness::addresses(&RELAYS, 7000);
    let session = Session::start(peers.clone(), relays, vec![target]).unwrap();
    let asker = Transfer::new(
        Arc::new(Artifacts::new(
            Arc::new(Memory::default()),
            Arc::new(Memory::default()),
            StorageHealth::new(&admin),
        )),
        peers.clone(),
        &protection::Metrics::new(&admin),
        &Default::default(),
    );
    // The publish uploads first (B-33), then retains.
    let s3 = Memory::shared();
    let mut hashes = Vec::new();
    for i in 0..ARTIFACTS {
        let bytes = artifact(i);
        let sha256 = Hash::of(&bytes);
        s3.put_bytes(&sha256, bytes).await.unwrap();
        hashes.push(sha256);
    }
    for sha256 in &hashes {
        retain(sha256).await;
    }
    trace.push(format!("{} retained", started.elapsed().as_millis()));

    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
    for (i, sha256) in hashes.iter().enumerate() {
        loop {
            let mut held = Vec::new();
            for ip in HOLDERS {
                // Held-only: a node without a verified copy answers nothing and reads no S3.
                if let Ok(Some(bytes)) = asker.held(&peer(ip), sha256, false).await {
                    assert_eq!(bytes, artifact(i));
                    held.push(format!("{ip}:7000"));
                }
            }
            view.refresh(&session, &peers).unwrap();
            let (members, directory) = (view.members().unwrap(), view.directory("cdn").unwrap());
            let owners = placement::owners(&directory, placement::content(&sha256.0));
            // A range mid-handoff is unsettled, not misplaced: wait for two ready owners.
            let settled = owners.len() == 2 && owners.iter().all(|o| o.state == State::Ready);
            let mut owned: Vec<String> = owners
                .iter()
                .filter_map(|o| Some(members.get(&o.node)?.address.clone()))
                .collect();
            owned.sort();
            if settled && held == owned {
                trace.push(format!(
                    "{} {i} held by {held:?}",
                    started.elapsed().as_millis()
                ));
                break;
            }
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "the owners {owned:?} alone hold {sha256}; now {held:?}"
            );
            sleep(Duration::from_millis(500)).await;
        }
    }
    readiness(&hashes, &nodes, &mut trace).await;

    // #91 / B-43: from here on no node can read S3, so every repair and migration copies from a peer.
    s3.0.lock().unwrap().clear();
    let probe = Probe {
        asker,
        view,
        session,
        peers,
        hashes,
    };
    // Kill one holder: after the grace period its ranges get new owners, which copy from the surviving holders.
    handle.kill(nodes["cdn-1"]);
    let live = &HOLDERS[1..];
    let settled = probe.until(live, "a holder killed", |_| true).await;
    trace.push(format!(
        "{} repaired {settled}",
        started.elapsed().as_millis()
    ));
    // A holder joins: rebalancing moves ranges to it.
    let _joiner = start_holder(5, JOINER);
    let live = [&HOLDERS[1..], &[JOINER]].concat();
    let joined = |directory: &Directory| owns(directory, "cdn-5");
    let settled = probe.until(&live, "a holder joined", joined).await;
    trace.push(format!(
        "{} rebalanced {settled}",
        started.elapsed().as_millis()
    ));
    // Drain two at once: their ranges hand off within the cell, and a range both own gets two new owners. Each new
    // owner is ready only once it holds the bytes, so the leaving ones keep serving until then. The probe watches
    // from before the first order until placement settles.
    let orders = async {
        for node in ["cdn-2", "cdn-3"] {
            order(
                node,
                &Drain {
                    scope: Scope::Node(node.into()),
                    datasets: vec!["cdn".into()],
                    namespace: None,
                    state: drain::State::Draining,
                    rate: 16,
                },
            )
            .await;
        }
    };
    let drained = |directory: &Directory| !owns(directory, "cdn-2") && !owns(directory, "cdn-3");
    let ((), settled) = tokio::join!(orders, probe.until(&live, "a holder drained", drained));
    trace.push(format!(
        "{} drained {settled}",
        started.elapsed().as_millis()
    ));
    trace
}

/// #222: every read of `cdn-1`'s artifact cache returns damaged bytes until the disk is replaced, so the cache is
/// quarantined. Its node then empties it, is healthy and holds every artifact again, all without a restart, and no read
/// returned damaged bytes. Its engine, with the path rows, ref keys and relay cursors, was neither rebuilt nor written to.
async fn a_quarantined_cache() {
    let writes = start_cell();
    let failing = Arc::new(AtomicBool::new(false));
    let s3 = Arc::new(SimArtifacts::new(Arc::new(|_| None)));
    let dir = harness::node("cdn-1", HOLDERS[0], CELL).data_dir;
    install_artifacts({
        let (s3, failing) = (s3.clone(), failing.clone());
        Box::new(move |opened| match opened {
            None => s3.clone(),
            Some(opened) => {
                let failing = (opened == dir).then(|| failing.clone());
                Arc::new(SimArtifacts::new(Arc::new(move |access| {
                    let failing = failing.as_ref()?.load(Ordering::Relaxed);
                    (failing && access == ArtifactAccess::Read).then_some(ArtifactFault::Garbled)
                })))
            }
        })
    });
    let nodes = [start_holder(1, HOLDERS[0]), start_holder(2, HOLDERS[1])];
    let holder = nodes[0].id();
    let written = move || writes.lock().unwrap().get(&holder).copied().unwrap_or(0);
    let check = async move {
        let admin = Admin::new();
        let peers = Arc::new(Peers::new(&admin));
        let asker = Transfer::new(
            Arc::new(Artifacts::new(
                Arc::new(Memory::default()),
                Arc::new(Memory::default()),
                StorageHealth::new(&admin),
            )),
            peers.clone(),
            &protection::Metrics::new(&admin),
            &Default::default(),
        );
        let relays = harness::addresses(&RELAYS, 7000);
        let client = Client::new(&admin, peers, relays, String::new());
        let mut hashes = Vec::new();
        for i in 0..ARTIFACTS {
            let hash = Hash::of(&artifact(i));
            Origin::put(&*s3, &hash, artifact(i)).await.unwrap();
            retain(&hash).await;
            hashes.push(hash);
        }
        // How many artifacts `cdn-1` holds verified, and whether its `cdn` storage is `state`.
        let held = || async {
            let mut held = 0;
            for (i, hash) in hashes.iter().enumerate() {
                if let Ok(Some(bytes)) = asker.held(&peer(HOLDERS[0]), hash, false).await {
                    assert_eq!(bytes, artifact(i), "never a damaged copy");
                    held += 1;
                }
            }
            held
        };
        let is = |state: &'static str| async move {
            let line = format!(r#"storage_health{{dataset="cdn",state="{state}"}} "#);
            let page = metrics(HOLDERS[0]).await;
            let count = page
                .lines()
                .find_map(|l| l.split(&line).nth(1)?.parse().ok());
            count.unwrap_or(0) > 0
        };
        ready_becomes(&client, &hashes, true, "the published set is ready").await;
        sleep(Duration::from_secs(5)).await;
        let before = written();
        assert!(before > 0);

        failing.store(true, Ordering::Relaxed);
        let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(30);
        while !is("Unhealthy").await {
            held().await;
            assert!(bedrock_lib::monotonic_now() < deadline, "quarantined");
        }
        for (i, hash) in hashes.iter().enumerate() {
            let got = bedrock_lib::cdn::get_artifact(&client, hash).await;
            assert_eq!(got.unwrap(), Some(artifact(i)), "read past the cache");
        }

        failing.store(false, Ordering::Relaxed);
        let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
        while is("Unhealthy").await || is("Rebuilding").await || held().await < ARTIFACTS {
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "cdn-1 is healthy and holds every artifact again within 180 s"
            );
            sleep(Duration::from_millis(500)).await;
        }
        // A relay recovery, a discard or a cursor's move would each write.
        assert_eq!(written(), before, "the engine is untouched");
        let page = metrics(HOLDERS[0]).await;
        let repairs = "reconcile_repairs_total{reconciler=";
        assert!(page.contains(&format!(r#"{repairs}"rebuild_artifacts",outcome="ok"}}"#)));
        assert!(!page.contains(&format!(r#"{repairs}"rebuild","#)));
    };
    Handle::current()
        .create_node()
        .name("client")
        .ip("10.0.6.90".parse().unwrap())
        .build()
        .spawn(check)
        .await
        .unwrap()
}

/// The `/metrics` page of the process at `ip`.
async fn metrics(ip: &str) -> String {
    let (_, body) = harness::http_send(
        &format!("{ip}:7001"),
        "GET",
        "/metrics",
        None,
        None,
        Vec::new(),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

fn owns(directory: &Directory, node: &str) -> bool {
    directory
        .values()
        .any(|owners| owners.iter().any(|o| o.node == node))
}

/// Watches the cell's placement and the holders' copies after S3 was emptied.
struct Probe {
    asker: Transfer,
    view: View,
    session: Session,
    peers: Arc<Peers>,
    hashes: Vec<Hash>,
}

impl Probe {
    /// Waits until `done` holds of the directory, every range has two ready owners and each owner holds its artifacts,
    /// verified. Until then, every check finds each artifact held, verified, by one of its range's ready or leaving
    /// owners among the `live` nodes. Returns how many checks it took.
    async fn until(&self, live: &[&str], what: &str, done: impl Fn(&Directory) -> bool) -> usize {
        let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(300);
        for checks in 1.. {
            self.view.refresh(&self.session, &self.peers).unwrap();
            let (members, directory) = (
                self.view.members().unwrap(),
                self.view.directory("cdn").unwrap(),
            );
            let mut settled = done(&directory);
            for sha256 in &self.hashes {
                let mut held = Vec::new();
                for ip in live {
                    if let Ok(Some(bytes)) = self.asker.held(&peer(ip), sha256, false).await {
                        assert_eq!(Hash::of(&bytes), *sha256);
                        held.push(format!("{ip}:7000"));
                    }
                }
                let owners = placement::owners(&directory, placement::content(&sha256.0));
                let address = |node: &str| members.get(node).map(|m| m.address.clone());
                let available = owners.iter().any(|o| {
                    placement::holds(o) && address(&o.node).is_some_and(|a| held.contains(&a))
                });
                assert!(
                    available,
                    "{what}: {sha256} lost its last available replica: owners {owners:?}, held at {held:?}"
                );
                settled &= owners.len() == 2
                    && owners.iter().all(|o| {
                        o.state == State::Ready
                            && address(&o.node).is_some_and(|a| held.contains(&a))
                    });
            }
            if settled {
                return checks;
            }
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "{what}: settled within 300 s; directory {directory:?}"
            );
            sleep(Duration::from_millis(100)).await;
        }
        unreachable!()
    }
}

/// Writes drain record `id` to the cell's `cdn` membership namespace through any relay, retried.
async fn order(id: &str, record: &Drain) {
    let request = pb::ControlWrite {
        namespace: format!("cdn.{CELL}"),
        key: Drain::key(id).into_bytes(),
        expected: None,
        expected_term: 0,
        idempotency_key: format!("{}:cdn-holders-drain-{id}", now()),
        value: Some(record.encode()),
    };
    let peers = Peers::new(&Admin::new());
    let mut failed = None;
    for attempt in 0..15 {
        let channel = peers
            .channel(
                &format!("{}:7000", RELAYS[attempt % 3]),
                bedrock_lib::transport::Class::Control,
            )
            .unwrap();
        let mut call = tonic::Request::new(request.clone());
        call.metadata_mut()
            .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
        let mut control = pb::cell_control_client::CellControlClient::new(channel);
        match tokio::time::timeout(Duration::from_secs(12), control.write(call)).await {
            Ok(Ok(_)) => return,
            Ok(Err(status)) => failed = Some(status),
            Err(_) => {}
        }
        sleep(Duration::from_millis(200)).await;
    }
    panic!("the drain write failed after 15 attempts: {failed:?}");
}

/// The operator's clock in milliseconds, as an idempotency key starts with; simulated under madsim.
#[allow(clippy::disallowed_types, clippy::disallowed_methods)]
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Polls the cell's readiness (#93 / B-45) of `hashes` until it is `want`, within 180 s.
async fn ready_becomes(client: &Client, hashes: &[Hash], want: bool, what: &str) {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
    while bedrock_lib::cdn::ready(client, hashes).await.ok() != Some(want) {
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "{what} within 180 s"
        );
        sleep(Duration::from_millis(500)).await;
    }
}

/// #93 / B-45 acceptance: the published set reports ready; then every first request is an L2 hit, proven by retrieving
/// it with S3 emptied; losing a holder makes the set not ready, and its restart (an empty cache, refilled by prewarm
/// repair) makes it ready again.
async fn readiness(hashes: &[Hash], nodes: &BTreeMap<String, NodeId>, trace: &mut Vec<String>) {
    let started = bedrock_lib::monotonic_now();
    let admin = Admin::new();
    let relays = harness::addresses(&RELAYS, 7000);
    let client = Client::new(&admin, Arc::new(Peers::new(&admin)), relays, String::new());
    ready_becomes(&client, hashes, true, "the published set is ready").await;
    trace.push(format!("{} ready", started.elapsed().as_millis()));

    // With S3 empty, any request that missed L2 would fail or find nothing.
    let s3 = Memory::shared();
    let saved = std::mem::take(&mut *s3.0.lock().unwrap());
    for (i, sha256) in hashes.iter().enumerate() {
        let got = bedrock_lib::cdn::get_artifact(&client, sha256).await;
        assert_eq!(got.ok().flatten(), Some(artifact(i)), "{i} is an L2 hit");
    }
    *s3.0.lock().unwrap() = saved;
    trace.push(format!("{} all l2 hits", started.elapsed().as_millis()));

    // Lose a holder of the first artifact.
    let table = client.routes("cdn", None).await.unwrap();
    let directory = table.directories.get("cdn").cloned().unwrap_or_default();
    let lost = placement::owners(&directory, placement::content(&hashes[0].0))[0]
        .node
        .clone();
    Handle::current().kill(nodes[&lost]);
    ready_becomes(&client, hashes, false, "losing a holder unreadies the set").await;
    trace.push(format!(
        "{} {lost} lost, not ready",
        started.elapsed().as_millis()
    ));
    Handle::current().restart(nodes[&lost]);
    ready_becomes(&client, hashes, true, "the set is ready again after repair").await;
    trace.push(format!("{} ready again", started.elapsed().as_millis()));
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::spawn(move || harness::run(seed, scenario()))
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_CDN_HOLDERS_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test cdn_holders -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

#[test]
fn every_retained_artifact_has_two_verified_holders_and_replays_per_seed() {
    let seeds = std::env::var("BEDROCK_CDN_HOLDERS_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("cdn_holders seed {seed}: {first:?}");
    }
}

#[test]
fn a_quarantined_cache_is_rebuilt_without_a_restart() {
    for seed in [1, 2, 42] {
        #[allow(clippy::disallowed_methods)] // As in `run`.
        std::thread::spawn(move || harness::run(seed, a_quarantined_cache()))
            .join()
            .unwrap_or_else(|failure| {
                eprintln!("a_quarantined_cache failed with seed {seed}");
                std::panic::resume_unwind(failure)
            });
    }
}
