//! #104 / B-63: reads keep going while a live cell is operated. Real API, relay and `bedrock-quicksilver` entry points;
//! a writer commits through the API at a fixed pace and a reader reads every key through the shared client
//! (`bedrock_lib::client`) while the cell scales out, drains three owners, cancels, drains the whole cell and restarts
//! every owner, relay and the API in turn. Each answer is checked against the writer's history, and the reader passes
//! the last revision it saw as its minimum, so a read going backwards or a lost write fails the run. A probe client
//! fetches its routing table before the scale-out and reads again only after the drains, so every owner its table names
//! rejects the read and it must fetch a newer table. Holder-side drain checks (redundancy, no partial copies, scale-in)
//! are in `membership.rs`. Replay one seed with `BEDROCK_OPERATIONS_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::node::{
    ApiConfig, Budget, Location, MembershipSettings, NodeConfig, RelayConfig, Role, ServiceConfig,
    Tier,
};
use bedrock_lib::placement::{Directory, State};
use bedrock_lib::reconciliation::drain::{self, Drain, Scope};
use bedrock_lib::replication::pb;
use bedrock_lib::s3::S3Config;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::transport::{Class, Peers};
use bedrock_sim::history::{History, Stream};
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use tokio::time::sleep;

const API: &str = "10.0.6.1";
const RELAYS: [&str; 3] = ["10.0.6.11", "10.0.6.12", "10.0.6.13"];
const OWNERS: [&str; 6] = [
    "10.0.6.21",
    "10.0.6.22",
    "10.0.6.23",
    "10.0.6.24",
    "10.0.6.25",
    "10.0.6.26",
];
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const GRACE: Duration = Duration::from_secs(20);
const NAMESPACE: &str = "infrastructure";
const KEYS: u64 = 24;

fn node(name: &str, ip: &str) -> NodeConfig {
    NodeConfig {
        node_id: name.into(),
        location: Location {
            region: "eu".into(),
            dc: "eu-1".into(),
            cell: CELL.into(),
            failure_domain: String::new(),
        },
        listen: format!("{ip}:7000").parse().unwrap(),
        advertise: None,
        admin_listen: format!("{ip}:7001").parse().unwrap(),
        data_dir: format!("/data/{name}").into(),
        budget: Budget::default(),
        tls: None,
    }
}

fn api() -> ApiConfig {
    ApiConfig {
        node: node("api", API),
        write_listen: format!("{API}:7002").parse().unwrap(),
        write_token: TOKEN.into(),
        retention: Default::default(),
        bulk_max_bytes: bedrock_lib::node::DEFAULT_BULK_MAX_BYTES,
        raft: Default::default(),
        s3: S3Config {
            endpoint: "http://10.0.6.99:9000".into(),
            bucket: "bedrock".into(),
            region: "us-east-1".into(),
            access_key_id: "sim".into(),
            secret_access_key: "sim".into(),
            max_attempts: 3,
            attempt_timeout_ms: 30_000,
        },
    }
}

fn relay(ip: &str) -> RelayConfig {
    RelayConfig {
        node: node(ip, ip),
        tier: Tier::Cell,
        upstreams: vec![format!("{API}:7000")],
        replay_peers: RELAYS
            .iter()
            .filter(|peer| **peer != ip)
            .map(|peer| format!("{peer}:7000"))
            .collect(),
        replay: Default::default(),
        membership: Some(MembershipSettings {
            voter_ids: RELAYS
                .iter()
                .map(|peer| (format!("{peer}:7000"), (*peer).into()))
                .collect(),
            bootstrap: true,
            grace_ms: GRACE.as_millis() as u64,
            replicas: Default::default(),
            max_moving: Default::default(),
        }),
        write_token: Some(TOKEN.into()),
    }
}

fn owner(i: usize) -> ServiceConfig {
    ServiceConfig {
        node: node(&name(i), OWNERS[i]),
        roles: vec![Role::L2],
        datasets: vec!["quicksilver".into()],
        relays: RELAYS.iter().map(|ip| format!("{ip}:7000")).collect(),
        api: vec![format!("{API}:7002")],
        s3_endpoint: "http://10.0.6.99:9000".into(),
    }
}

fn name(i: usize) -> String {
    format!("quicksilver-{}", i + 1)
}

fn spawn<F>(name: &str, ip: &str, start: impl Fn() -> F + Send + Sync + 'static) -> NodeHandle
where
    F: Future<Output = Result<(), bedrock_lib::node::ConfigError>> + 'static,
{
    Handle::current()
        .create_node()
        .name(name)
        .ip(ip.parse().unwrap())
        .init(move || {
            let run = start();
            async move { run.await.unwrap() }
        })
        .build()
}

fn spawn_owner(i: usize) -> NodeHandle {
    let config = owner(i);
    spawn(&name(i), OWNERS[i], move || {
        bedrock_quicksilver::run(config.clone())
    })
}

fn stream() -> Stream {
    ("quicksilver".into(), NAMESPACE.into())
}

/// A read answer: `(min_revision, revision, key, value)`.
type Answer = (u64, u64, Vec<u8>, Option<Vec<u8>>);

/// What the writer acknowledged and the reader saw.
#[derive(Default)]
struct Shared {
    history: Mutex<History>,
    pause: AtomicBool,
    paused: AtomicBool,
    writes: AtomicU64,
    reads: AtomicU64,
    /// Answers whose revision the history could not explain yet.
    pending: Mutex<Vec<Answer>>,
}

impl Shared {
    /// Checks every pending answer the history can now explain.
    fn check(&self) {
        let history = self.history.lock().unwrap();
        let known = history.known_through(&stream());
        self.pending
            .lock()
            .unwrap()
            .retain(|(min, revision, key, value)| {
                if *revision > known {
                    return true;
                }
                if let Err(violation) =
                    history.check_read(&stream(), *min, *revision, key, value.as_deref())
                {
                    panic!("{violation}");
                }
                false
            });
    }
}

/// Every 100 ms one key is set, or every fifth time deleted, each retried with its idempotency key until acknowledged.
async fn writer(shared: Arc<Shared>) {
    let mut n = 0u64;
    loop {
        if shared.pause.load(Ordering::SeqCst) {
            shared.paused.store(true, Ordering::SeqCst);
            sleep(Duration::from_millis(50)).await;
            continue;
        }
        shared.paused.store(false, Ordering::SeqCst);
        let key = format!("k{:02}", (n * 7) % KEYS);
        let value = (n % 5 != 4).then(|| format!("v{n}"));
        let id = format!("operations-{n}");
        let sequence = loop {
            let request = hyper::Request::builder()
                .method(if value.is_some() { "PUT" } else { "DELETE" })
                .uri(format!("/v1/quicksilver/{NAMESPACE}/{key}"))
                .header("host", "api")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("idempotency-key", &id)
                .body(Full::new(Bytes::from(value.clone().unwrap_or_default())))
                .unwrap();
            match bedrock_lib::http::send(
                &format!("{API}:7002"),
                None,
                request,
                Duration::from_secs(5),
            )
            .await
            {
                Ok((status, body)) if status.is_success() => {
                    break std::str::from_utf8(&body).unwrap().parse::<u64>().unwrap();
                }
                _ => sleep(Duration::from_millis(200)).await,
            }
        };
        shared
            .history
            .lock()
            .unwrap()
            .acknowledged(
                &stream(),
                sequence,
                &id,
                key.as_bytes(),
                value.as_deref().map(str::as_bytes),
            )
            .unwrap();
        n += 1;
        shared.writes.store(n, Ordering::SeqCst);
        sleep(Duration::from_millis(100)).await;
    }
}

/// Reads every key in turn through the shared client, each at least at the last revision seen. A failed read (all
/// holders and table refreshes exhausted) is retried; answers are checked against the history.
async fn reader(shared: Arc<Shared>, client: Arc<Client>) {
    let mut last = 0u64;
    let mut n = 0u64;
    loop {
        let key = format!("k{:02}", n % KEYS).into_bytes();
        match client
            .get("quicksilver", "quicksilver", NAMESPACE, &key, last)
            .await
        {
            Ok(found) => {
                assert!(
                    found.revision >= last,
                    "a read went back from {last} to {}",
                    found.revision
                );
                shared
                    .pending
                    .lock()
                    .unwrap()
                    .push((last, found.revision, key, found.value));
                last = found.revision;
                shared.reads.fetch_add(1, Ordering::SeqCst);
                n += 1;
            }
            Err(_) => sleep(Duration::from_millis(200)).await,
        }
        shared.check();
        sleep(Duration::from_millis(50)).await;
    }
}

fn client(admin: &Admin) -> Client {
    Client::new(
        admin,
        Arc::new(Peers::new(admin)),
        RELAYS.iter().map(|ip| format!("{ip}:7000")).collect(),
        String::new(),
    )
}

/// The cell's `quicksilver` directory as a relay serves it now.
async fn directory() -> Option<Directory> {
    let client = client(&Admin::new());
    let table = client.routes("quicksilver", None).await.ok()?;
    Some(
        table
            .directories
            .get("quicksilver")
            .cloned()
            .unwrap_or_default(),
    )
}

/// Every range has its configured number of `ready` owners, all from `owners`.
fn placed(directory: &Directory, owners: &[String]) -> bool {
    !directory.is_empty()
        && directory.values().all(|listed| {
            listed.len() == bedrock_lib::node::default_replicas("quicksilver")
                && listed
                    .iter()
                    .all(|o| o.state == State::Ready && owners.contains(&o.node))
        })
}

/// Whether every node of `nodes` is a `ready` owner of some range.
fn hold(directory: &Directory, nodes: &[String]) -> bool {
    nodes.iter().all(|node| {
        directory
            .values()
            .flatten()
            .any(|o| o.node == *node && o.state == State::Ready)
    })
}

/// Placement over `owners` that has not changed for 5 s, with every node of `holding` a `ready` owner somewhere.
async fn settled(what: &str, owners: &[String], holding: &[String]) -> Directory {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
    let mut seen: Option<(Directory, tokio::time::Instant)> = None;
    loop {
        let now = bedrock_lib::monotonic_now();
        let current = directory().await.unwrap_or_default();
        assert!(
            now < deadline,
            "{what}: placement over {owners:?} holding {holding:?} settled within 180 s; last {current:?}"
        );
        match &seen {
            Some((before, since)) if *before == current => {
                if placed(&current, owners) && hold(&current, holding) && now >= *since {
                    return current;
                }
            }
            _ => seen = Some((current, now + Duration::from_secs(5))),
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// One operator write through any cell relay, retried; `None` cancels the record.
async fn order(id: &str, record: Option<Drain>) {
    let value = record.as_ref().map(Drain::encode);
    let request = pb::ControlWrite {
        namespace: format!("quicksilver.{CELL}"),
        key: Drain::key(id).into_bytes(),
        expected: None,
        expected_term: 0,
        idempotency_key: format!("{}:drain-{id}-{}", now(), value.is_some()),
        value,
    };
    let peers = Peers::new(&Admin::new());
    for attempt in 0..15 {
        let channel = peers
            .channel(&format!("{}:7000", RELAYS[attempt % 3]), Class::Control)
            .unwrap();
        let mut call = tonic::Request::new(request.clone());
        call.metadata_mut()
            .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
        let mut control = pb::cell_control_client::CellControlClient::new(channel);
        if let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(12), control.write(call)).await
        {
            return;
        }
        sleep(Duration::from_millis(200)).await;
    }
    panic!("drain write {id} failed after 15 attempts");
}

/// The state of drain record `id`, as a relay's `Relay.Routes` returns it.
async fn drain_state(id: &str) -> Option<drain::State> {
    let peers = Peers::new(&Admin::new());
    let channel = peers
        .channel(&format!("{}:7000", RELAYS[0]), Class::Control)
        .ok()?;
    let request = pb::RoutesRequest {
        service: "quicksilver".into(),
    };
    let mut relay = pb::relay_client::RelayClient::new(channel);
    let reply = tokio::time::timeout(Duration::from_secs(5), relay.routes(request))
        .await
        .ok()?
        .ok()?
        .into_inner();
    let key = Drain::key(id).into_bytes();
    let entry = reply.entries.into_iter().find(|entry| entry.key == key)?;
    Some(Drain::decode(&entry.value).unwrap().state)
}

async fn until_drain(id: &str, state: drain::State) {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
    while drain_state(id).await != Some(state) {
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "drain {id} reached {state:?}"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

#[allow(clippy::disallowed_types, clippy::disallowed_methods)] // Test adapter for the operator retry timestamp.
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn draining(scope: Scope, rate: u32) -> Drain {
    Drain {
        scope,
        datasets: Vec::new(),
        namespace: None,
        state: drain::State::Draining,
        rate,
    }
}

/// The reader's count of routing tables it fetched again because every listed holder rejected a read.
fn stale_refreshes(admin: &Admin) -> u64 {
    admin
        .render()
        .lines()
        .filter(|line| line.contains("client_route_refreshes") && line.contains("stale"))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .sum::<f64>() as u64
}

async fn scenario() -> Vec<String> {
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
    let handle = Handle::current();
    let api_node = spawn("api", API, || bedrock_api::run(api()));
    let relays: Vec<NodeHandle> = RELAYS
        .iter()
        .map(|ip| spawn(ip, ip, move || bedrock_relay::run(relay(ip))))
        .collect();
    let mut owners: Vec<NodeHandle> = (0..3).map(spawn_owner).collect();
    let shared = Arc::new(Shared::default());
    let writing = shared.clone();
    handle
        .create_node()
        .name("writer")
        .ip("10.0.6.50".parse().unwrap())
        .init(move || writer(writing.clone()))
        .build();
    let reading = (shared.clone(), Arc::new(client(&Admin::new())));
    let reader_node = handle
        .create_node()
        .name("reader")
        .ip("10.0.6.51".parse().unwrap())
        .build();
    reader_node.spawn(reader(reading.0, reading.1));
    let operator = handle
        .create_node()
        .name("operator")
        .ip("10.0.6.90".parse().unwrap())
        .build();
    let started = bedrock_lib::monotonic_now();
    let mut trace = Vec::new();
    let names = |range: std::ops::Range<usize>| -> Vec<String> { range.map(name).collect() };
    // Each step must let the reader through, and its answers must check out.
    let mut reads = 0;
    let mut step = |trace: &mut Vec<String>, event: &str| {
        let now = shared.reads.load(Ordering::SeqCst);
        assert!(now > reads, "no read succeeded during {event}");
        reads = now;
        trace.push(format!("{} {event}", started.elapsed().as_millis()));
    };
    operator
        .spawn(async move { settled("initial placement", &names(0..3), &[]).await })
        .await
        .unwrap();
    step(&mut trace, "placed");
    // A probe client fetches its table now, naming only the first three owners, and reads once more after they drain.
    let probe_admin = Admin::new();
    let probe = Arc::new(client(&probe_admin));
    let fetching = probe.clone();
    operator
        .spawn(async move { fetching.routes("quicksilver", None).await.unwrap() })
        .await
        .unwrap();
    assert_eq!(stale_refreshes(&probe_admin), 0);

    // Scale out to six owners, each new one ready on some range. The probe keeps its table, which still names only the
    // first three.
    owners.extend((3..6).map(spawn_owner));
    operator
        .spawn(async move { settled("scale out", &names(0..6), &names(3..6)).await })
        .await
        .unwrap();
    step(&mut trace, "scaled out");

    // Drain the first three: their ranges move to the new owners, and they reject reads the stale table sends them.
    operator
        .spawn(async move {
            for i in 0..3 {
                let id = name(i);
                order(&id, Some(draining(Scope::Node(id.clone()), 2))).await;
            }
            settled("node drains", &names(3..6), &[]).await;
            for i in 0..3 {
                until_drain(&name(i), drain::State::Drained).await;
            }
        })
        .await
        .unwrap();
    step(&mut trace, "drained three owners");
    // Every owner the probe's table names now rejects the read, so it must fetch a newer table, and still read right.
    let (reading, head) = (
        probe.clone(),
        shared.history.lock().unwrap().head(&stream()),
    );
    let found = operator
        .spawn(async move {
            reading
                .get("quicksilver", "quicksilver", NAMESPACE, b"k00", head)
                .await
                .unwrap()
        })
        .await
        .unwrap();
    shared
        .pending
        .lock()
        .unwrap()
        .push((head, found.revision, b"k00".to_vec(), found.value));
    assert!(
        stale_refreshes(&probe_admin) > 0,
        "a read through a stale table did not refresh it"
    );

    // Cancelling makes them eligible again: each takes a range back.
    operator
        .spawn(async move {
            for i in 0..3 {
                order(&name(i), None).await;
            }
            settled("drains cancelled", &names(0..6), &names(0..3)).await;
        })
        .await
        .unwrap();
    step(&mut trace, "drains cancelled");

    // A cell drain moves nothing within the cell.
    operator
        .spawn(async move {
            let before = settled("before the cell drain", &names(0..6), &[]).await;
            order(CELL, Some(draining(Scope::Cell(CELL.into()), 1))).await;
            until_drain(CELL, drain::State::Drained).await;
            sleep(GRACE).await;
            assert_eq!(
                directory().await,
                Some(before),
                "a cell drain moved a range"
            );
            order(CELL, None).await;
        })
        .await
        .unwrap();
    step(&mut trace, "cell drain");

    // Rolling restart: each owner, each relay and the API, restarted within the grace period. The reader must get
    // through within 30 s of each restart, before placement is waited for.
    for node in owners.iter().chain(&relays).chain([&api_node]) {
        handle.kill(node.id());
        sleep(Duration::from_secs(3)).await;
        handle.restart(node.id());
        let (before, deadline) = (
            shared.reads.load(Ordering::SeqCst),
            bedrock_lib::monotonic_now() + Duration::from_secs(30),
        );
        while shared.reads.load(Ordering::SeqCst) == before {
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "no read within 30 s of a restart"
            );
            sleep(Duration::from_millis(100)).await;
        }
        operator
            .spawn(async move { settled("rolling restart", &names(0..6), &[]).await })
            .await
            .unwrap();
    }
    step(&mut trace, "rolling restart");

    // Every acknowledged write is read back at the writer's head.
    shared.pause.store(true, Ordering::SeqCst);
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(60);
    while !shared.paused.load(Ordering::SeqCst) {
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "write {} not acknowledged within 60 s",
            shared.writes.load(Ordering::SeqCst)
        );
        sleep(Duration::from_millis(50)).await;
    }
    // The reader stops too, so every answer it got is checked below.
    handle.kill(reader_node.id());
    let head = shared.history.lock().unwrap().head(&stream());
    let checked = shared.clone();
    operator
        .spawn(async move {
            let client = client(&Admin::new());
            for k in 0..KEYS {
                let key = format!("k{k:02}").into_bytes();
                let found = client
                    .get("quicksilver", "quicksilver", NAMESPACE, &key, head)
                    .await
                    .unwrap();
                checked
                    .history
                    .lock()
                    .unwrap()
                    .check_read(
                        &stream(),
                        head,
                        found.revision,
                        &key,
                        found.value.as_deref(),
                    )
                    .unwrap();
            }
        })
        .await
        .unwrap();
    shared.check();
    let unexplained = shared.pending.lock().unwrap().len();
    assert_eq!(unexplained, 0, "answers past the writer's head {head}");
    trace.push(format!(
        "{} writes, head {head}",
        shared.writes.load(Ordering::SeqCst)
    ));
    trace
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::spawn(move || {
        Runtime::with_seed_and_config(seed, madsim::Config::default()).block_on(scenario())
    })
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_OPERATIONS_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test operations -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

#[test]
fn reads_hold_through_scale_out_drains_and_rolling_restart_and_replay_per_seed() {
    let seeds = std::env::var("BEDROCK_OPERATIONS_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("operations seed {seed}: {first:?}");
    }
}
