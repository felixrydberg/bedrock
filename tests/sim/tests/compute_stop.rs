//! #288: one of two real `bedrock-compute` hosts stops normally (Ctrl-C) under load, behind a real cell Gateway with real
//! volume nodes, relays and Quicksilver owners. Worker requests and client WebSockets go through the public listener,
//! actor requests as a Worker binding sends them.
//!
//! - No request, socket message or Worker request fails that never ran, and none runs twice. A handler that was running
//!   when the process ended may fail: the caller cannot know whether it committed.
//! - The same when the host's relays answer its leave late, so that it drains for seconds.
//! - A message on a WebSocket reaches its object with the ray ID its client got with the 101 (#253).
//!
//! Replay one seed with `BEDROCK_COMPUTE_STOP_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::ComputeConfig;
use bedrock_compute::actors::sockets::Context;
use bedrock_compute::actors::storage::Storage;
use bedrock_compute::bindings;
use bedrock_compute::runtime::{Error, Event, ExecutionSpec, Executor, Instance};
use bedrock_gateway::GatewayConfig;
use bedrock_lib::actors::{self, ActorId, Dc, Kind, Regions, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Hash, Origin, Publisher, WriteApi};
use bedrock_lib::client::{Client, Location};
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::deploy::{self, Deployer, Deployment, Settings, State};
use bedrock_lib::node::{ApiConfig, NodeConfig, RelayConfig, ServiceConfig};
use bedrock_lib::ray;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::storage::{StorageEngine, StorageResult};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_sim::harness;
use bedrock_volume::VolumeConfig;
use futures_util::{SinkExt, StreamExt};
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::net::NetSim;
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use tokio::time::sleep;
use tokio_tungstenite::{WebSocketStream, tungstenite};

const API: &str = "10.0.9.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const VOLUMES: [&str; 3] = ["10.0.9.31", "10.0.9.32", "10.0.9.33"];
const GATEWAY: &str = "10.0.9.41";
const COMPUTES: [&str; 2] = ["10.0.9.51", "10.0.9.52"];
const DOMAIN: &str = "workers.test";
/// Enough that each host has some of each.
const WORKERS: usize = 6;
const ACTORS: usize = 6;
const SOCKETS: usize = 6;
/// Load before the stop, and after it.
const BEFORE: Duration = Duration::from_secs(3);
const AFTER: Duration = Duration::from_secs(15);
/// How long the relays keep a slow drain waiting.
const SLOW: Duration = Duration::from_secs(3);
/// How long an actor's event runs before its commit, so that events queue.
const WORK: Duration = Duration::from_millis(20);
/// The same, long enough that calls meet an actor its stopping host has not released yet. Two still fit in its drain.
const LONG_WORK: Duration = Duration::from_millis(1500);

fn node(name: &str, ip: &str) -> NodeConfig {
    harness::node(name, ip, CELL)
}

fn addresses(ips: &[&str]) -> Vec<String> {
    harness::addresses(ips, 7000)
}

fn api() -> ApiConfig {
    harness::api(API, TOKEN, "http://10.0.9.99:9000")
}

fn relay(ip: &str) -> RelayConfig {
    harness::cell_relay(ip, CELL, &[API], &RELAYS, TOKEN, Duration::from_secs(20))
}

fn service(name: &str, ip: &str, datasets: &[&str]) -> ServiceConfig {
    harness::service(name, ip, CELL, &RELAYS, API, datasets)
}

fn home() -> Location {
    Location {
        region: "eu".into(),
        dc: DC.into(),
        cell: CELL.into(),
    }
}

fn client() -> Client {
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        addresses(&RELAYS),
        String::new(),
    )
    .with_home(home())
}

/// What ran, by request: the hosts that ran it. In process memory, so a host's exit loses none.
type Ran = Arc<Mutex<BTreeMap<String, Vec<String>>>>;

/// Every spec's code on one host.
struct Code {
    host: String,
    work: Duration,
    ran: Ran,
    client: Arc<Client>,
}

#[async_trait]
impl Executor for Code {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        let storage = match spec {
            ExecutionSpec::Actor { storage, .. } => Some(storage),
            ExecutionSpec::Worker { .. } => None,
        };
        Ok(Box::new(Running {
            host: self.host.clone(),
            work: self.work,
            ran: self.ran.clone(),
            client: self.client.clone(),
            storage,
        }))
    }
}

struct Running {
    host: String,
    ran: Ran,
    client: Arc<Client>,
    /// `None` for a Worker.
    storage: Option<Storage>,
    work: Duration,
}

impl Running {
    /// Runs request `id`: an actor commits it before it answers.
    async fn run(&self, id: &[u8]) -> Result<(), Error> {
        let name = String::from_utf8(id.to_vec()).unwrap();
        {
            let mut ran = self.ran.lock().unwrap();
            ran.entry(name).or_default().push(self.host.clone());
        }
        if let Some(storage) = &self.storage {
            sleep(self.work).await;
            storage
                .commit(vec![pb::Change {
                    key: b"last".to_vec(),
                    value: Some(id.to_vec().into()),
                }])
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Instance for Running {
    /// A Worker's request: an upgrade goes to the object its path names, anything else is answered here.
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        let http = pb::HttpRequest::decode(request.as_slice()).unwrap();
        if http.socket.is_some() {
            let object = http.url.rsplit('/').next().unwrap();
            return bindings::call(&self.client, actor(object), request)
                .await
                .map_err(|status| Error::Handler(status.to_string()));
        }
        self.run(&http.body).await?;
        Ok(pb::HttpResponse {
            status: 200,
            ..Default::default()
        }
        .encode_to_vec())
    }

    async fn event(&mut self, event: Event, sockets: &mut Context<'_>) -> Result<Vec<u8>, Error> {
        // A Worker's payload is a whole request, an actor's here a request ID or an upgrade.
        match event {
            Event::Request(request) => {
                let upgrade = pb::HttpRequest::decode(request.payload.as_slice()).ok();
                if let Some(connection) = upgrade.and_then(|http| http.socket) {
                    sockets.accept(*connection).await?;
                    return Ok(pb::HttpResponse {
                        status: 101,
                        accepted: true,
                        ..Default::default()
                    }
                    .encode_to_vec());
                }
                self.run(&request.payload).await?;
            }
            Event::Socket(event) => {
                if let Some(frame) = event.frame {
                    self.run(&frame.data).await?;
                    let answer = [frame.data, ray::current().into_bytes()].concat();
                    sockets.send(&event.connection.unwrap().id, answer, true)?;
                }
            }
            Event::Alarm(_) => unreachable!("no alarms"),
        }
        Ok(Vec::new())
    }
}

fn topology() -> Topology {
    Topology {
        format_version: actors::FORMAT_VERSION,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: DC.into(),
            cells: vec![CELL.into()],
        }],
        previous_dcs: Vec::new(),
    }
}

fn actor(name: &str) -> pb::Actor {
    let regions: Regions = BTreeMap::from([("eu".to_owned(), topology())]);
    pb::Actor {
        namespace: "ns".into(),
        id: ActorId::from_name(&regions, "eu", "ns", name)
            .unwrap()
            .to_string(),
        kind: Kind::Do as i32,
    }
}

fn compute_name(ip: &str) -> String {
    format!("compute-{}", ip.rsplit('.').next().unwrap())
}

/// A `bedrock-compute` process. Its name joins `exited` once it would have exited: the simulation keeps its tasks running,
/// so the caller must kill it then.
fn compute(
    ip: &'static str,
    work: Duration,
    ran: Ran,
    exited: Arc<Mutex<BTreeSet<String>>>,
    providers: Arc<bedrock_lib::crypto::RegionKeyProviders>,
) -> NodeHandle {
    let name = compute_name(ip);
    harness::spawn(&name.clone(), ip, move || {
        let (name, exited) = (name.clone(), exited.clone());
        let code = Code {
            host: name.clone(),
            work,
            ran: ran.clone(),
            client: Arc::new(client()),
        };
        let run = bedrock_compute::run_with_workers(
            ComputeConfig {
                node: node(&name, ip),
                relays: addresses(&RELAYS),
                sockets: Default::default(),
                sibling_relays: BTreeMap::new(),
                workerd: None,
                compiled: None,
                crypto: bedrock_lib::crypto::CryptoConfig::from_providers(providers.clone()),
                analytics: None,
                tenant_resolver: None,
            },
            Arc::new(code),
        );
        async move {
            let result = run.await;
            exited.lock().unwrap().insert(name);
            result
        }
    })
}

/// Activation and deletion publish nothing.
struct NoOrigin;

#[async_trait]
impl Origin for NoOrigin {
    async fn put(&self, _: &Hash, _: u64, _: cdn::Body) -> StorageResult<()> {
        unreachable!()
    }
    async fn get(&self, _: &Hash) -> StorageResult<Option<Bytes>> {
        unreachable!()
    }
}

fn write_api() -> WriteApi {
    WriteApi {
        addresses: vec![format!("{API}:7002")],
        token: TOKEN.into(),
        tls: None,
    }
}

fn deployer() -> Deployer {
    Deployer {
        client: client(),
        publisher: Publisher {
            origin: Arc::new(NoOrigin),
            bulks: Arc::new(write_api()),
            bulk_max_bytes: 1 << 20,
        },
    }
}

async fn put(namespace: &str, key: &[u8], value: Vec<u8>) {
    let key = std::str::from_utf8(key).unwrap();
    until(key, || async {
        let sent = harness::http_send(
            &format!("{API}:7002"),
            "PUT",
            &format!("/v1/quicksilver/{namespace}/{key}"),
            Some(TOKEN),
            Some(&format!("{namespace}/{key}")),
            value.clone(),
            Duration::from_secs(30),
        )
        .await;
        matches!(sent, Ok((status, _)) if (200..300).contains(&status)).then_some(())
    })
    .await;
}

async fn until<T, F: Future<Output = Option<T>>>(what: &str, attempt: impl FnMut() -> F) -> T {
    harness::until_some(
        what,
        Duration::from_secs(240),
        Duration::from_millis(500),
        attempt,
    )
    .await
}

/// A client's WebSocket and the ray ID of its 101.
type Socket = (WebSocketStream<tokio::net::TcpStream>, String);

/// One Worker request through the public listener.
async fn fetch(worker: usize, id: &str) -> Result<(), String> {
    let request = hyper::Request::builder()
        .method("POST")
        .uri("/")
        .header("host", format!("w-{worker}.{DOMAIN}"))
        .body(Full::new(Bytes::from(id.to_owned())))
        .unwrap();
    let address = format!("{GATEWAY}:7080");
    match bedrock_lib::http::send(&address, None, request, Duration::from_secs(30)).await? {
        (status, _) if status.is_success() => Ok(()),
        (status, body) => Err(format!("{status} {}", String::from_utf8_lossy(&body))),
    }
}

/// A client's WebSocket to object `socket-{n}`, through Worker `n`.
async fn connect(n: usize) -> Option<Socket> {
    let stream = tokio::net::TcpStream::connect(format!("{GATEWAY}:7080"))
        .await
        .ok()?;
    let host = format!("w-{n}.{DOMAIN}");
    let request = hyper::Request::builder()
        .uri(format!("ws://{host}/socket-{n}"))
        .header("Host", host)
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(())
        .unwrap();
    let opened = tokio_tungstenite::client_async(request, stream).await;
    let (socket, response) = opened.ok()?;
    let ray = response.headers()[ray::HEADER].to_str().unwrap();
    Some((socket, ray.to_owned()))
}

/// One message and its echo, which ends in the ray ID its event had.
async fn echo((socket, ray): &mut Socket, id: &str) -> Result<(), String> {
    let echoed = tungstenite::Message::Text(format!("{id}{ray}").into());
    socket
        .send(tungstenite::Message::Text(id.into()))
        .await
        .map_err(|e| e.to_string())?;
    match tokio::time::timeout(Duration::from_secs(30), socket.next()).await {
        Ok(Some(Ok(answer))) if answer == echoed => Ok(()),
        other => Err(format!("{other:?}")),
    }
}

/// One client's place in the load.
enum Caller {
    Worker(usize, usize),
    Actor(usize, &'static str, Arc<Client>),
    Socket(usize, Box<Socket>),
}

#[derive(Debug)]
struct Failure {
    id: String,
    sent: Duration,
    error: String,
}

impl Caller {
    fn name(&self) -> String {
        match self {
            Self::Worker(n, caller) => format!("worker-{n}-{caller}"),
            Self::Actor(n, caller, _) => format!("actor-{n}{caller}"),
            Self::Socket(n, _) => format!("socket-{n}"),
        }
    }

    /// Sends requests one after another until `end`. A closed socket sends no more.
    async fn load(mut self, end: tokio::time::Instant) -> Vec<Failure> {
        let mut failures = Vec::new();
        for request in 0.. {
            if bedrock_lib::monotonic_now() >= end {
                break;
            }
            let id = format!("{}/{request}", self.name());
            let sent = bedrock_lib::monotonic_now();
            let result = match &mut self {
                Self::Worker(n, _) => fetch(*n, &id).await,
                Self::Actor(n, _, client) => {
                    bindings::call(client, actor(&format!("actor-{n}")), id.clone().into())
                        .await
                        .map(|_| ())
                        .map_err(|status| status.to_string())
                }
                Self::Socket(_, socket) => echo(socket, &id).await,
            };
            if let Err(error) = result {
                failures.push(Failure {
                    id,
                    sent: AFTER.saturating_sub(end.saturating_duration_since(sent)),
                    error,
                });
                if matches!(self, Self::Socket(..)) {
                    break;
                }
            }
            let pause = thread_rng().gen_range(20..150);
            sleep(Duration::from_millis(pause)).await;
        }
        failures
    }
}

async fn scenario(slow: bool, workers_only: bool, work: Duration) -> Vec<String> {
    let handle = Handle::current();
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let databases = Arc::new(MemoryFactory::default());
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || databases.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    harness::spawn("api", API, || bedrock_api::run(api()));
    let mut relays = Vec::new();
    for ip in RELAYS {
        let relay = harness::spawn(&format!("relay-{ip}"), ip, move || {
            let mut config = relay(ip);
            config.replay_peers =
                addresses(&RELAYS.into_iter().filter(|p| *p != ip).collect::<Vec<_>>());
            let membership = config.membership.as_mut().unwrap();
            membership.voter_ids = RELAYS
                .iter()
                .map(|peer| (format!("{peer}:7000"), (*peer).into()))
                .collect();
            membership.replicas.insert(VOLUME.into(), 3);
            bedrock_relay::run(config)
        });
        relays.push(relay.id());
    }
    for ip in QUICKSILVERS {
        let name = format!("qs-{ip}");
        harness::spawn(&name.clone(), ip, move || {
            bedrock_quicksilver::run(service(&name, ip, &["quicksilver"]))
        });
    }
    for (i, ip) in VOLUMES.into_iter().enumerate() {
        let name = format!("volume-{i}");
        harness::spawn(&name.clone(), ip, move || {
            bedrock_volume::run(VolumeConfig {
                service: service(&name, ip, &[]),
                s3: None,
                sibling_relays: BTreeMap::new(),
                cache_mb: 64,
            })
        });
    }
    harness::spawn("gw", GATEWAY, || {
        bedrock_gateway::run(GatewayConfig {
            node: node("gw", GATEWAY),
            relays: addresses(&RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            rate_limits: Vec::new(),
            public_listen: format!("{GATEWAY}:7080").parse().unwrap(),
            public_limit: bedrock_gateway::PUBLIC_LIMIT,
            actor_cache: bedrock_gateway::actors::CACHE,
            deployments_domain: Some(DOMAIN.into()),
            asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
            api_host: None,
            api: Vec::new(),
            write_token: None,
            sockets: Default::default(),
        })
    });
    let (ran, exited) = (Ran::default(), Arc::default());
    let sim_provider =
        Arc::new(bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu"));
    let providers = Arc::new(
        bedrock_lib::crypto::RegionKeyProviders::new().with_region("eu", sim_provider.clone()),
    );
    let hosts: BTreeMap<String, NodeHandle> = COMPUTES
        .into_iter()
        .map(|ip| {
            (
                compute_name(ip),
                compute(
                    ip,
                    work,
                    ran.clone(),
                    Arc::clone(&exited),
                    providers.clone(),
                ),
            )
        })
        .collect();

    let driver = handle
        .create_node()
        .name("driver")
        .ip("10.0.9.90".parse().unwrap())
        .build();
    let check = async move {
        let key = topology_key("eu");
        put("infrastructure", &key, topology().encode_to_vec()).await;
        put(
            "infrastructure",
            &actors::actor_ns_key("ns"),
            actors::ActorNamespace {
                format_version: actors::FORMAT_VERSION,
                worker: "w-0".into(),
                class: "Do".into(),
                kind: Kind::Do as i32,
                owner: "tenant".into(),
                region: String::new(),
            }
            .encode_to_vec(),
        )
        .await;
        harness::provision_tenant_key_http(
            &format!("{API}:7002"),
            TOKEN,
            "tenant",
            "eu",
            &sim_provider,
        )
        .await;
        for n in 0..WORKERS {
            let (worker, id) = (format!("w-{n}"), format!("d-{n}"));
            let deployment = Deployment {
                worker_id: worker.clone(),
                bundle: Hash::of(b"code").0.to_vec(),
                assets: Hash::of(b"").0.to_vec(),
                settings: Settings::default().encode_to_vec(),
                state: State::Live as i32,
                owner: "tenant".into(),
                worker_first: vec!["/*".into()],
                ..Default::default()
            };
            let key = deploy::deployment_key(&id).unwrap();
            put(deploy::NAMESPACE, &key, deployment.encode_to_vec()).await;
            until("the activation", || async {
                deployer().activate(&worker, &id).await.ok()
            })
            .await;
        }

        // Every caller works, on both hosts, before the load starts.
        let client = Arc::new(client());
        let mut callers = Vec::new();
        for n in 0..WORKERS {
            until("a Worker", || async {
                fetch(n, &format!("warm-worker-{n}")).await.ok()
            })
            .await;
            // Alone, enough of them that some call would be in flight whenever the host closes.
            let count = if workers_only { 8 } else { 1 };
            callers.extend((0..count).map(|caller| Caller::Worker(n, caller)));
        }
        for n in 0..ACTORS {
            let target = actor(&format!("actor-{n}"));
            until("an actor", || async {
                let id = format!("warm-actor-{n}").into_bytes();
                bindings::call(&client, target.clone(), id).await.ok()
            })
            .await;
            // Two callers each, so that events wait for each other.
            callers.push(Caller::Actor(n, "a", client.clone()));
            callers.push(Caller::Actor(n, "b", client.clone()));
        }
        for n in 0..SOCKETS {
            let mut socket = until("a socket", || connect(n)).await;
            echo(&mut socket, &format!("warm-socket-{n}"))
                .await
                .unwrap();
            callers.push(Caller::Socket(n, Box::new(socket)));
        }
        if workers_only {
            callers.retain(|caller| matches!(caller, Caller::Worker(..)));
        }
        let stopping = compute_name(COMPUTES[0]);
        for kind in ["warm-worker", "warm-actor", "warm-socket"] {
            let ran = ran.lock().unwrap();
            let here = |(id, hosts): (&String, &Vec<String>)| {
                id.starts_with(kind) && hosts.last() == Some(&stopping)
            };
            assert!(ran.iter().any(here), "no {kind} on {stopping}: {ran:?}");
        }

        let end = bedrock_lib::monotonic_now() + BEFORE + AFTER;
        let load: Vec<_> = callers
            .into_iter()
            .map(|caller| tokio::spawn(caller.load(end)))
            .collect();
        sleep(BEFORE).await;
        let (net, host) = (NetSim::current(), hosts[&stopping].id());
        if slow {
            // The host's leave reaches no relay for a while, so its session drains for that long.
            for relay in &relays {
                net.clog_link(host, *relay);
            }
        }
        Handle::current().send_ctrl_c(host);
        let stopped = bedrock_lib::monotonic_now();
        if slow {
            sleep(SLOW).await;
            assert!(
                !exited.lock().unwrap().contains(&stopping),
                "it is draining"
            );
            for relay in &relays {
                net.unclog_link(host, *relay);
            }
        }
        while !exited.lock().unwrap().contains(&stopping) {
            assert!(stopped.elapsed() < AFTER, "the host does not stop");
            sleep(Duration::from_millis(1)).await;
        }
        Handle::current().kill(host);
        let took = stopped.elapsed();

        let mut failures = Vec::new();
        for load in load {
            failures.extend(load.await.unwrap());
        }
        let ran = ran.lock().unwrap();
        let twice: Vec<_> = ran
            .iter()
            .filter(|(id, hosts)| !id.starts_with("warm") && hosts.len() > 1)
            .collect();
        let (cut, unsent): (Vec<_>, Vec<_>) =
            failures.iter().partition(|f| ran.contains_key(&f.id));
        let list = |failures: &[&Failure]| {
            failures.iter().fold(String::new(), |list, f| {
                format!(
                    "{list}\n  {} {:?} after the stop: {}",
                    f.id, f.sent, f.error
                )
            })
        };
        println!(
            "stopped in {took:?}; {} ran, {} failed after they ran:{}",
            ran.len(),
            cut.len(),
            list(&cut)
        );
        assert!(twice.is_empty(), "ran twice: {twice:?}");
        // With long events, each actor has one running and one waiting all the time: later ones must not hold up its
        // release.
        let limit = bedrock_lib::transport::DRAIN + bedrock_compute::LINGER;
        assert!(slow || took < limit, "the host stopped only at its limit");
        assert!(
            unsent.is_empty(),
            "{} failed that never ran, slow drain: {slow}{}",
            unsent.len(),
            list(&unsent)
        );
        vec![format!("{took:?} {ran:?}")]
    };
    driver.spawn(Box::pin(check)).await.unwrap()
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64, slow: bool, workers_only: bool, work: Duration) -> Vec<String> {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || {
            let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(7200));
            runtime.block_on(Box::pin(scenario(slow, workers_only, work)))
        })
        .unwrap()
        .join()
        .unwrap_or_else(|failure| {
            eprintln!(
                "Replay: BEDROCK_COMPUTE_STOP_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test compute_stop -- --nocapture"
            );
            std::panic::resume_unwind(failure)
        })
}

fn check(slow: bool, workers_only: bool, work: Duration) {
    let seeds = std::env::var("BEDROCK_COMPUTE_STOP_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3, 11]);
    for seed in seeds {
        assert_eq!(
            run(seed, slow, workers_only, work),
            run(seed, slow, workers_only, work),
            "seed {seed} changed its trace"
        );
    }
}

#[test]
fn a_host_that_stops_normally_fails_no_request_that_never_ran() {
    check(false, false, WORK);
}

/// Other hosts redirect to the stopping one until it has released such an actor.
#[test]
fn a_host_with_long_events_fails_no_request_that_never_ran() {
    check(false, false, LONG_WORK);
}

#[test]
fn a_host_that_drains_slowly_fails_no_request_that_never_ran() {
    check(true, false, WORK);
}

/// Without actor requests, no redirect tells the Gateway of the stop: the host turns a Worker request away.
#[test]
fn worker_requests_leave_a_host_that_stops() {
    check(false, true, WORK);
}
