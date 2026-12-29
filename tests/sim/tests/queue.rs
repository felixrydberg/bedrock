//! #120 / S-12 acceptance: queues on `bedrock-compute`, behind a cell Gateway, with real `bedrock-volume` nodes and
//! Quicksilver owners in one cell. Customer code is the sandbox's test adapter.
//!
//! - Every message a queue acknowledged is acknowledged by its consumer or reaches the dead-letter queue, also when the
//!   holder dies during a delivery.
//! - A consumer that is deployed late, after more failed starts than its retries, still gets the message.
//! - A message retried too often, and one whose handler always throws, ends in the dead-letter queue.
//!
//! Replay one seed with `BEDROCK_QUEUE_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::ComputeConfig;
use bedrock_compute::bindings;
use bedrock_compute::runtime::Error;
use bedrock_compute::sandbox::test::TestSandbox;
use bedrock_compute::sandbox::{Call, SandboxExecutor, Services};
use bedrock_gateway::GatewayConfig;
use bedrock_lib::actors::{self, ActorNamespace, Dc, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Hash, Origin, Publisher, WriteApi};
use bedrock_lib::client::{Client, Location};
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::deploy::{self, Deployer, Deployment, Settings, State};
use bedrock_lib::node::{ApiConfig, NodeConfig, RelayConfig, ServiceConfig};
use bedrock_lib::queue;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::storage::{StorageEngine, StorageResult};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_sim::harness;
use bedrock_volume::{VolumeConfig, store};
use futures_util::FutureExt;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use prost::bytes::Bytes;

const API: &str = "10.0.9.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const VOLUMES: [&str; 3] = ["10.0.9.31", "10.0.9.32", "10.0.9.33"];
const GATEWAY: &str = "10.0.9.41";
const COMPUTES: [&str; 2] = ["10.0.9.51", "10.0.9.52"];
const WORKER: &str = "w";
/// A consumer deployed after its queue holds a message, by a name that another tenant has (#305).
const LATE: &str = "late";
const OWNER: &str = "tenant";
const BUNDLE: &[u8] = b"queue";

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

#[derive(Default)]
struct Log {
    /// Bodies the consumer of `jobs` acknowledged.
    acked: BTreeSet<String>,
    /// Bodies that reached the dead-letter queue.
    dead: BTreeSet<String>,
    /// The next call never returns, until its host dies.
    hang: bool,
    hung: bool,
}

struct Platform(Client);

#[async_trait]
impl Services for Platform {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!("no Durable Objects")
    }

    async fn active(&self, worker: &str, at: u64) -> Result<(String, u64), Error> {
        deploy::active_at(&self.0, worker, at)
            .await
            .map_err(|status| Error::Handler(status.to_string()))?
            .ok_or_else(|| Error::Unsupported("no active deployment".into()))
    }

    async fn deployment(&self, _: &str, id: &str, at: u64) -> Result<Deployment, Error> {
        deploy::get(&self.0, id, at)
            .await
            .map_err(|status| Error::Handler(status.to_string()))?
            .ok_or_else(|| Error::Unsupported("no live deployment".into()))
    }

    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(BUNDLE))
    }

    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!("no bindings")
    }
}

/// Bodies say what the consumer does with them: `ok`, `twice` (acknowledged on the second attempt), `poison` (always
/// retried) or `throw`.
fn workers(log: Arc<Mutex<Log>>) -> Arc<SandboxExecutor> {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        BUNDLE.to_vec(),
        Arc::new(move |_, call, _| {
            let log = log.clone();
            async move {
                let Call::Queue(batch) = call else {
                    panic!("only queue() runs here");
                };
                let hang = {
                    let mut log = log.lock().unwrap();
                    let hang = std::mem::take(&mut log.hang);
                    log.hung |= hang;
                    hang
                };
                if hang {
                    std::future::pending::<()>().await;
                }
                let bodies: Vec<String> = batch
                    .messages
                    .iter()
                    .map(|m| String::from_utf8(m.body.clone()).unwrap())
                    .collect();
                let mut log = log.lock().unwrap();
                if batch.queue == "dead" {
                    log.dead.extend(bodies);
                    let outcomes = vec![r#"{"ack":true}"#; batch.messages.len()];
                    return Ok(response(&outcomes));
                }
                if bodies.iter().any(|b| b.starts_with("throw")) {
                    return Err(Error::Handler("the handler threw".into()));
                }
                let outcomes: Vec<&str> = batch
                    .messages
                    .iter()
                    .zip(bodies)
                    .map(|(m, body)| {
                        let ack =
                            body.starts_with("ok") || (body.starts_with("twice") && m.attempts > 1);
                        if ack {
                            log.acked.insert(body);
                            r#"{"ack":true}"#
                        } else {
                            r#"{"ack":false}"#
                        }
                    })
                    .collect();
                Ok(response(&outcomes))
            }
            .boxed()
        }),
    );
    Arc::new(SandboxExecutor::new(
        Arc::new(sandbox),
        Arc::new(Platform(client())),
    ))
}

fn response(outcomes: &[&str]) -> pb::HttpResponse {
    pb::HttpResponse {
        status: 200,
        body: format!("[{}]", outcomes.join(",")).into(),
        ..Default::default()
    }
}

fn compute(ip: &'static str, log: Arc<Mutex<Log>>) -> NodeHandle {
    let name = format!("compute-{}", ip.rsplit('.').next().unwrap());
    harness::spawn(&name.clone(), ip, move || {
        bedrock_compute::run_with_workers(
            ComputeConfig {
                node: node(&name, ip),
                relays: addresses(&RELAYS),
                sockets: Default::default(),
                sibling_relays: BTreeMap::new(),
                workerd: None,
                compiled: None,
            },
            workers(log.clone()),
        )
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
    deployer_with(Arc::new(write_api()))
}

fn deployer_with(bulks: Arc<dyn Bulks>) -> Deployer {
    Deployer {
        client: client(),
        publisher: Publisher {
            origin: Arc::new(NoOrigin),
            bulks,
            bulk_max_bytes: 1 << 20,
        },
    }
}

async fn put(namespace: &str, key: &[u8], value: Vec<u8>) {
    put_as("set", namespace, key, value).await;
}

/// [`put`] under the idempotency key of `attempt`, for a key written before.
async fn put_as(attempt: &str, namespace: &str, key: &[u8], value: Vec<u8>) {
    let key = std::str::from_utf8(key).unwrap();
    until(key, || async {
        let sent = harness::http_send(
            &format!("{API}:7002"),
            "PUT",
            &format!("/v1/quicksilver/{namespace}/{key}"),
            Some(TOKEN),
            Some(&format!("{namespace}/{key}#{attempt}")),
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

/// The host of the newest claim of `actor`.
fn holder(disks: &Disks, actor: &pb::Actor, volumes: std::ops::Range<usize>) -> String {
    let key = store::claim_key(&store::Actor::new(actor).unwrap());
    volumes
        .filter_map(|i| {
            let bytes = disks
                .get(format!("/data/volume-{i}").as_ref(), "volume")?
                .get(&key)
                .unwrap()?;
            Some(pb::ClaimRecord::decode(bytes.as_slice()).unwrap())
        })
        .max_by_key(|claim| claim.epoch)
        .and_then(|claim| claim.holder)
        .expect("the actor was claimed")
        .host
}

async fn scenario() -> Vec<String> {
    let handle = Handle::current();
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let disk_view = disks.clone();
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
    let mut owners = Vec::new();
    for ip in QUICKSILVERS {
        let name = format!("qs-{ip}");
        let owner = harness::spawn(&name.clone(), ip, move || {
            bedrock_quicksilver::run(service(&name, ip, &["quicksilver"]))
        });
        owners.push(owner.id());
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
            deployments_domain: None,
            asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
            api_host: None,
            api: Vec::new(),
            write_token: None,
            sockets: Default::default(),
        })
    });
    let log = Arc::new(Mutex::new(Log::default()));
    let hosts: BTreeMap<String, NodeHandle> = COMPUTES
        .into_iter()
        .map(|ip| {
            let node = compute(ip, log.clone());
            (format!("compute-{}", ip.rsplit('.').next().unwrap()), node)
        })
        .collect();

    let driver = handle
        .create_node()
        .name("driver")
        .ip("10.0.9.90".parse().unwrap())
        .build();
    driver
        .spawn(async move {
            let topology = Topology {
                format_version: actors::FORMAT_VERSION,
                region: "eu".into(),
                version: 1,
                dcs: vec![Dc {
                    name: DC.into(),
                    cells: vec![CELL.into()],
                }],
                previous_dcs: Vec::new(),
            };
            put(
                "infrastructure",
                &topology_key("eu"),
                topology.encode_to_vec(),
            )
            .await;
            let deployment = Deployment {
                worker_id: WORKER.into(),
                bundle: Hash::of(BUNDLE).0.to_vec(),
                assets: Hash::of(b"").0.to_vec(),
                settings: Settings::default().encode_to_vec(),
                state: State::Live as i32,
                owner: OWNER.into(),
                ..Default::default()
            };
            let key = deploy::deployment_key("consumer").unwrap();
            put(deploy::NAMESPACE, &key, deployment.encode_to_vec()).await;
            until("the activation", || async {
                harness::activate(&deployer(), OWNER, WORKER, "consumer")
                    .await
                    .ok()
            })
            .await;

            // Live, and never given this tenant's messages.
            let theirs = Deployment {
                worker_id: LATE.into(),
                owner: "another".into(),
                ..deployment.clone()
            };
            let key = deploy::deployment_key("theirs").unwrap();
            put(deploy::NAMESPACE, &key, theirs.encode_to_vec()).await;
            until("another tenant's activation", || async {
                harness::activate(&deployer(), "another", LATE, "theirs")
                    .await
                    .ok()
            })
            .await;

            let client = client();
            let dead = create(&client, "dead", WORKER, String::new()).await;
            let late = create(&client, "late", LATE, dead.clone()).await;
            let mut sent = BTreeSet::from(["ok-late".to_owned()]);
            send(&client, &queue::actor(&late), "ok-late".into()).await;
            let jobs = create(&client, "jobs", WORKER, dead).await;
            let jobs = queue::actor(&jobs);

            tokio::time::sleep(Duration::from_secs(60)).await;
            {
                let log = log.lock().unwrap();
                assert!(log.acked.is_empty() && log.dead.is_empty());
            }
            let (unique, _) = until("a claim of the name in use", || async {
                deployer().claim(OWNER, LATE).await.ok()
            })
            .await;
            assert_ne!(unique, LATE);
            let deployment = Deployment {
                worker_id: unique,
                ..deployment
            };
            let key = deploy::deployment_key("late").unwrap();
            put(deploy::NAMESPACE, &key, deployment.encode_to_vec()).await;
            until("the late activation", || async {
                harness::activate(&deployer(), OWNER, LATE, "late")
                    .await
                    .ok()
            })
            .await;
            for n in 0..12 {
                // One throwing message per batch would fail the whole batch: it is sent alone, last.
                let kind = ["ok", "twice", "poison", "ok"][n % 4];
                send(&client, &jobs, format!("{kind}-{n}")).await;
                sent.insert(format!("{kind}-{n}"));
            }
            settled(&log, &sent).await;
            send(&client, &jobs, "throw-12".into()).await;
            sent.insert("throw-12".into());
            settled(&log, &sent).await;

            // The holder dies with a delivery running: its lease expires and another host delivers again.
            log.lock().unwrap().hang = true;
            send(&client, &jobs, "ok-13".into()).await;
            sent.insert("ok-13".into());
            until("a delivery in flight", || async {
                log.lock().unwrap().hung.then_some(())
            })
            .await;
            let host = holder(&disk_view, &jobs, 0..VOLUMES.len());
            Handle::current().kill(hosts[&host].id());
            settled(&log, &sent).await;

            let trace = {
                let log = log.lock().unwrap();
                assert!(
                    log.dead
                        .iter()
                        .all(|b| !b.starts_with("ok") && !b.starts_with("twice")),
                    "{:?}",
                    log.dead
                );
                format!("{:?} {:?}", log.acked, log.dead)
            };

            // Delete (#264): another owner's purge is refused, the owner's deletes the actor, whose record then names
            // no queue anyone can send to.
            let purge = |owner: &str| pb::InvokeRequest {
                actor: Some(jobs.clone()),
                payload: queue::purge_event(0),
                owner: owner.into(),
                ..Default::default()
            };
            let refused = bindings::send(&client, purge("intruder")).await;
            assert_eq!(refused.unwrap_err().code(), tonic::Code::PermissionDenied);
            until("delete", || async {
                bindings::send(&client, purge(OWNER)).await.ok()
            })
            .await;
            let report = queue::Request {
                op: Some(queue::Op::Report(queue::Report::default())),
            };
            let gone = bindings::call(&client, jobs.clone(), report.encode_to_vec()).await;
            assert_eq!(gone.unwrap_err().code(), tonic::Code::NotFound);
            vec![trace]
        })
        .await
        .unwrap()
}

/// A queue of [`OWNER`] consumed by `worker`.
async fn create(client: &Client, name: &str, worker: &str, dead_letter_queue: String) -> String {
    let record = queue::Queue {
        version: queue::FORMAT_VERSION,
        owner: OWNER.into(),
        name: name.into(),
        delivery_delay_s: 0,
        retention_s: queue::DEFAULT_RETENTION_S,
        consumer: Some(queue::Consumer {
            max_batch_size: 3,
            max_batch_timeout_s: 1,
            max_retries: 2,
            dead_letter_queue,
            ..queue::Consumer::new(worker)
        }),
        created_at: 0,
    };
    until(name, || async {
        queue::create(client, &write_api(), "eu", &record)
            .await
            .ok()
    })
    .await
}

/// Sends until the queue acknowledges. A repeat keeps the ID, so it adds nothing while the first is still held.
async fn send(client: &Client, queue: &pb::Actor, body: String) {
    let message = queue::Message {
        id: body.clone(),
        content_type: queue::ContentType::Text as i32,
        delay_s: None,
        body: body.into_bytes(),
    };
    let request = queue::Request {
        op: Some(queue::Op::Send(queue::Send {
            owner: OWNER.into(),
            messages: vec![message],
        })),
    }
    .encode_to_vec();
    until("a send", || async {
        bindings::call(client, queue.clone(), request.clone())
            .await
            .ok()
    })
    .await;
}

/// Waits until every body in `sent` was acknowledged or dead-lettered.
async fn settled(log: &Mutex<Log>, sent: &BTreeSet<String>) {
    // Longer than a lost delivery's lease.
    harness::until_some(
        "every message acknowledged or dead-lettered",
        queue::RUN_LIMIT * 2,
        Duration::from_millis(500),
        || async {
            let log = log.lock().unwrap();
            sent.iter()
                .all(|b| log.acked.contains(b) || log.dead.contains(b))
                .then_some(())
        },
    )
    .await;
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || {
            let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(7200));
            runtime.block_on(Box::pin(scenario()))
        })
        .unwrap()
        .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_QUEUE_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test queue -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_QUEUE_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3])
}

#[test]
fn queues_deliver_or_dead_letter_every_message_and_seeds_replay() {
    for seed in seeds() {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("queue seed {seed}: {first:?}");
    }
}
