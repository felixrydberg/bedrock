//! #147 / S-20 acceptance: the `bedrock-compute` binary in a one-cell DC, next to three real `bedrock-volume` nodes, a
//! cell Gateway, cell relays and Quicksilver owners. The binary joins the cell relay as a `compute` member, takes events
//! from the Gateway and places slots from its own cell's `volume` routes.
//!
//! - A request through the Gateway wakes an actor on the wake host, and a second one reaches the same instance.
//! - With the holder killed, the other host serves the actor's next value: no gap, no repeat.
//! - The killed host leaves the cell's `compute` members, and once restarted rejoins them. While the actor is awake on
//!   the other host, the rejoined host redirects to it and the Gateway reaches that one instance; after the actor
//!   sleeps, the restarted host wakes it again from where it stopped.
//! - #148 / S-20b: in a three-cell DC, every cell stores the committed counter, and after sleeping the actor wakes
//!   from its persisted value through the Gateway. Then a sibling slot cell is lost whole: the holder keeps
//!   committing, and when it dies too the other host, which never read the lost cell's table, takes over within a
//!   lease plus a wake (#124 / S-16's cell-loss check). #61 / B-29: a customer-KV write acknowledged before the loss
//!   reads back after it and the holder's death, and the next write takes the next revision.
//!
//! Replay one seed with `BEDROCK_COMPUTE_BINARY_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::ComputeConfig;
use bedrock_compute::actors::host::IDLE;
use bedrock_compute::actors::storage::Storage;
use bedrock_compute::actors::volume::HEARTBEAT;
use bedrock_compute::runtime::{Error, Handler, Instance, RustExecutor};
use bedrock_gateway::GatewayConfig;
use bedrock_lib::actors::{self, ActorId, Dc, Kind, Regions, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::{COMPUTE, GATEWAY as GATEWAY_SERVICE, VOLUME};
use bedrock_lib::kv;
use bedrock_lib::node::{
    ApiConfig, Budget, Location, MembershipSettings, NodeConfig, RelayConfig, Role, ServiceConfig,
    Tier,
};
use bedrock_lib::replication::pb as rpb;
use bedrock_lib::s3::S3Config;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_volume::VolumeConfig;
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use tokio::time::sleep;

const API: &str = "10.0.9.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const CELLS: [&str; 3] = [CELL, "eu-1b", "eu-1c"];
const CELL_RELAYS: [[&str; 3]; 3] = [
    RELAYS,
    ["10.0.10.11", "10.0.10.12", "10.0.10.13"],
    ["10.0.11.11", "10.0.11.12", "10.0.11.13"],
];
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const VOLUMES: [&str; 3] = ["10.0.9.31", "10.0.9.32", "10.0.9.33"];
const GATEWAY: &str = "10.0.9.41";
const COMPUTES: [&str; 2] = ["10.0.9.51", "10.0.9.52"];
/// After a cell loss an actor serves again within a slot lease (5 s) plus a wake (v2 §11, S-16).
const AVAILABLE: Duration = Duration::from_secs(15);

fn node(name: &str, ip: &str) -> NodeConfig {
    NodeConfig {
        node_id: name.into(),
        location: Location {
            region: "eu".into(),
            dc: DC.into(),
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

fn addresses(ips: &[&str]) -> Vec<String> {
    ips.iter().map(|ip| format!("{ip}:7000")).collect()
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
            endpoint: "http://10.0.9.99:9000".into(),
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
        upstreams: addresses(&[API]),
        replay_peers: addresses(&RELAYS.into_iter().filter(|p| *p != ip).collect::<Vec<_>>()),
        replay: Default::default(),
        membership: Some(MembershipSettings {
            voter_ids: RELAYS
                .iter()
                .map(|peer| (format!("{peer}:7000"), (*peer).into()))
                .collect(),
            bootstrap: true,
            grace_ms: 20_000,
            replicas: Default::default(),
            max_moving: Default::default(),
        }),
        write_token: Some(TOKEN.into()),
    }
}

fn service(name: &str, ip: &str, datasets: &[&str]) -> ServiceConfig {
    ServiceConfig {
        node: node(name, ip),
        roles: vec![Role::L2],
        datasets: datasets.iter().map(|d| (*d).into()).collect(),
        relays: addresses(&RELAYS),
        api: vec![format!("{API}:7002")],
        s3_endpoint: "http://10.0.9.99:9000".into(),
    }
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
            // Boxed: the binaries' `run` futures are too large for a debug build's stack.
            let run = Box::pin(start());
            async move { run.await.unwrap() }
        })
        .build()
}

/// A test D1 handler: each event commits the counter plus one and answers "{host}#{instance} {counter}", where `instance`
/// counts the instances this process started.
struct Counter {
    instance: String,
    storage: Storage,
    value: Option<u64>,
}

#[async_trait]
impl Instance for Counter {
    async fn invoke(&mut self, _request: Vec<u8>) -> Result<Vec<u8>, Error> {
        let current = match self.value {
            Some(value) => value,
            None => self.storage.get(vec![b"n".to_vec()]).await?[0]
                .value
                .as_deref()
                .map_or(0, |v| u64::from_be_bytes(v.try_into().unwrap())),
        };
        let next = current + 1;
        self.storage
            .commit(vec![pb::Change {
                key: b"n".to_vec(),
                value: Some(next.to_be_bytes().to_vec()),
            }])
            .await?;
        self.value = Some(next);
        Ok(format!("{} {next}", self.instance).into_bytes())
    }
}

fn compute_name(ip: &str) -> String {
    format!("compute-{}", ip.rsplit('.').next().unwrap())
}

/// A `bedrock-compute` process running [`Counter`]; a restart starts its instance count again.
fn compute(ip: &'static str, multicell: bool) -> NodeHandle {
    let name = compute_name(ip);
    spawn(&name.clone(), ip, move || {
        let (name, instances) = (name.clone(), Arc::new(AtomicU64::new(0)));
        let counter: Handler = Arc::new(move |_, storage| {
            let instance = instances.fetch_add(1, Ordering::SeqCst) + 1;
            Box::new(Counter {
                instance: format!("{name}#{instance}"),
                storage,
                value: None,
            })
        });
        bedrock_compute::run(
            ComputeConfig {
                node: node(&compute_name(ip), ip),
                relays: addresses(&RELAYS),
                sockets: Default::default(),
                sibling_relays: siblings(0, multicell),
            },
            Arc::new(RustExecutor::new([(Kind::D1, counter)])),
        )
    })
}

/// Writes `value` at `key` of `quicksilver/infrastructure`, returning the committed revision.
async fn put(key: &[u8], value: Vec<u8>) -> Option<u64> {
    let key = std::str::from_utf8(key).unwrap();
    let request = hyper::Request::put(format!("/v1/quicksilver/infrastructure/{key}"))
        .header("host", "api")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("idempotency-key", key)
        .body(Full::new(Bytes::from(value)))
        .unwrap();
    match bedrock_lib::http::send(
        &format!("{API}:7002"),
        None,
        request,
        Duration::from_secs(30),
    )
    .await
    {
        Ok((status, body)) if status.is_success() => {
            std::str::from_utf8(&body).ok()?.trim().parse().ok()
        }
        _ => None,
    }
}

/// A client with no cached tables: one caches a table until it is told the table is stale.
fn client() -> Client {
    client_at(&RELAYS)
}

fn client_at(relays: &[&str]) -> Client {
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        addresses(relays),
        String::new(),
    )
}

/// The cell's `compute` members, by node ID.
async fn compute_members() -> Option<Vec<String>> {
    let table = client().routes(COMPUTE, None).await.ok()?;
    Some(table.members.keys().cloned().collect())
}

/// The host at `ip`'s (wakes, awake actors it dropped because its lease lapsed or its storage failed).
async fn wakes_and_expiries(ip: &str) -> (u64, u64) {
    let request = hyper::Request::get("/metrics")
        .header("host", "admin")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (_, body) =
        bedrock_lib::http::send(&format!("{ip}:7001"), None, request, Duration::from_secs(5))
            .await
            .unwrap();
    let body = String::from_utf8(body.to_vec()).unwrap();
    let sum = |series: &str| {
        body.lines()
            .filter(|line| line.starts_with(series))
            .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
            .sum()
    };
    (
        sum("bedrock_compute_actor_wake_seconds_count{"),
        sum("bedrock_compute_actor_lease_expiries_total{"),
    )
}

async fn until<T, F: Future<Output = Option<T>>>(
    what: &str,
    within: Duration,
    attempt: impl Fn() -> F,
) -> T {
    let deadline = bedrock_lib::monotonic_now() + within;
    loop {
        if let Some(done) = attempt().await {
            return done;
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "{what} within {within:?}"
        );
        sleep(Duration::from_millis(500)).await;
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

fn siblings(local: usize, multicell: bool) -> BTreeMap<String, Vec<String>> {
    if !multicell {
        return BTreeMap::new();
    }
    CELLS
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != local)
        .map(|(i, cell)| ((*cell).into(), addresses(&CELL_RELAYS[i])))
        .collect()
}

/// The volume nodes, one per cell when `multicell`.
fn volumes(multicell: bool) -> Vec<NodeHandle> {
    let mut nodes = Vec::new();
    for (i, ip) in VOLUMES.into_iter().enumerate() {
        let name = format!("volume-{i}");
        nodes.push(spawn(&name.clone(), ip, move || {
            let cell = if multicell { i } else { 0 };
            let mut config = service(&name, ip, &[]);
            config.node.location.cell = CELLS[cell].into();
            config.relays = addresses(&CELL_RELAYS[cell]);
            bedrock_volume::run(VolumeConfig {
                service: config,
                s3: None,
                sibling_relays: siblings(cell, multicell),
                cache_mb: 64,
            })
        }));
    }
    nodes
}

async fn scenario(multicell: bool) -> Vec<String> {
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
    spawn("api", API, || bedrock_api::run(api()));
    // Each cell's relays and Quicksilver nodes, so a lost cell can be killed whole.
    let mut cell_nodes: Vec<Vec<NodeHandle>> = (0..CELLS.len()).map(|_| Vec::new()).collect();
    for (cell, relays) in CELL_RELAYS
        .into_iter()
        .enumerate()
        .take(if multicell { 3 } else { 1 })
    {
        for ip in relays {
            let node = spawn(&format!("relay-{ip}"), ip, move || {
                let mut config = relay(ip);
                config.node.location.cell = CELLS[cell].into();
                config.replay_peers = addresses(
                    &CELL_RELAYS[cell]
                        .into_iter()
                        .filter(|p| *p != ip)
                        .collect::<Vec<_>>(),
                );
                let membership = config.membership.as_mut().unwrap();
                membership.voter_ids = CELL_RELAYS[cell]
                    .iter()
                    .map(|peer| (format!("{peer}:7000"), (*peer).into()))
                    .collect();
                membership
                    .replicas
                    .insert(VOLUME.into(), if multicell { 1 } else { 3 });
                bedrock_relay::run(config)
            });
            cell_nodes[cell].push(node);
        }
        let quicksilvers = match cell {
            0 => QUICKSILVERS,
            1 => ["10.0.10.21", "10.0.10.22"],
            _ => ["10.0.11.21", "10.0.11.22"],
        };
        for ip in quicksilvers {
            let name = format!("qs-{ip}");
            let node = spawn(&name.clone(), ip, move || {
                let mut config = service(&name, ip, &["quicksilver"]);
                config.node.location.cell = CELLS[cell].into();
                config.relays = addresses(&CELL_RELAYS[cell]);
                bedrock_quicksilver::run(config)
            });
            cell_nodes[cell].push(node);
        }
    }
    if !multicell {
        volumes(false);
    }
    spawn("gw", GATEWAY, || {
        bedrock_gateway::run(GatewayConfig {
            node: node("gw", GATEWAY),
            relays: addresses(&RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            public_listen: format!("{GATEWAY}:7080").parse().unwrap(),
            public_limit: bedrock_gateway::PUBLIC_LIMIT,
            actor_cache: bedrock_gateway::actors::CACHE,
            sockets: Default::default(),
        })
    });
    let hosts: BTreeMap<String, NodeHandle> = COMPUTES
        .into_iter()
        .map(|ip| (compute_name(ip), compute(ip, multicell)))
        .collect();

    let mut topology = topology();
    if multicell {
        topology.dcs[0].cells = CELLS.into_iter().map(str::to_owned).collect();
    }
    let regions: Regions = BTreeMap::from([("eu".to_owned(), topology.clone())]);
    // Only cell A hosts Compute and a Gateway in this focused fixture; keep the actor's first slot there.
    let id = if multicell {
        (0..)
            .map(|n| ActorId::from_name(&regions, "eu", "ns", &format!("counter-{n}")).unwrap())
            .find(|id| actors::cells_of(id, &topology).unwrap()[0] == CELL)
            .unwrap()
    } else {
        ActorId::from_name(&regions, "eu", "ns", "counter").unwrap()
    };
    let members: Vec<rpb::Member> = COMPUTES
        .iter()
        .map(|ip| rpb::Member {
            node_id: compute_name(ip),
            cell: CELL.into(),
            roles: vec![COMPUTE.into()],
            status: rpb::member::Status::Ready as i32,
            ..Default::default()
        })
        .collect();
    let wake = actors::wake_host(&id, &topology, &members, |_| true)
        .unwrap()
        .unwrap()
        .node_id
        .clone();
    let wake_ip = *COMPUTES.iter().find(|ip| compute_name(ip) == wake).unwrap();
    let other = COMPUTES
        .iter()
        .map(|ip| compute_name(ip))
        .find(|name| *name != wake)
        .unwrap();
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: id.to_string(),
        kind: Kind::D1 as i32,
    };
    // A KV namespace whose actor also keeps its first slot in cell A, so the lost cell holds one of its slots, and
    // wakes on the same host as the counter, so killing that host kills the KV holder too.
    let kv_namespace = (0u64..)
        .map(|n| format!("{n:032x}"))
        .find(|ns| {
            let kv_actor = kv::actor(&regions, "eu", ns).unwrap();
            let kv_id = ActorId::parse(&regions, &kv_actor.id).unwrap();
            actors::cells_of(&kv_id, &topology).unwrap()[0] == CELL
                && actors::wake_host(&kv_id, &topology, &members, |_| true)
                    .unwrap()
                    .is_some_and(|host| host.node_id == wake)
        })
        .unwrap();
    let kv_record = kv::Record {
        format_version: 1,
        id: kv_namespace.clone(),
        tenant: "tenant".into(),
        title: kv_namespace.clone(),
        home_region: "eu".into(),
        storage: format!("kv/{kv_namespace}"),
        storage_format: 1,
        cache_ttl_seconds: 60,
        state: kv::Lifecycle::Active as i32,
        created_at: 1,
        ..Default::default()
    };

    handle
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(async move {
            let mut trace = Vec::new();
            let key = topology_key("eu");
            let revision = until("topology write", Duration::from_secs(60), || {
                put(&key, topology.encode_to_vec())
            })
            .await;
            trace.push(format!("topology at {revision}"));
            let joined = until("both hosts join", Duration::from_secs(240), || async {
                compute_members().await.filter(|m| m.len() == 2)
            })
            .await;
            trace.push(format!("members {joined:?}"));

            let client = client();
            if multicell {
                // Start the first event only after routing and topology are usable, but before any
                // volume has joined. Its failure must come from Compute's empty placement view.
                until("Gateway joins", Duration::from_secs(120), || async {
                    client_at(&RELAYS)
                        .routes(GATEWAY_SERVICE, None)
                        .await
                        .ok()
                        .filter(|table| !table.members.is_empty())
                })
                .await;
                until("readable topology", Duration::from_secs(120), || async {
                    Topology::read(&client_at(&RELAYS), "eu", revision)
                        .await
                        .ok()
                })
                .await;
                let failed =
                    bedrock_compute::bindings::call(&client, actor.clone(), b"incr".to_vec())
                        .await
                        .expect_err("no event can run without volume owners");
                assert_eq!(failed.code(), tonic::Code::Unavailable);
                assert!(failed.message().contains("range owner"), "{failed}");
                trace.push("empty placement refused before handler execution".into());
                for (cell, node) in volumes(true).into_iter().enumerate() {
                    cell_nodes[cell].push(node);
                }
                let hash = ActorId::hash_of(&actor.id).unwrap();
                for relays in CELL_RELAYS {
                    until("volume owner ready", Duration::from_secs(240), || async {
                        let table = client_at(&relays).routes(VOLUME, None).await.ok()?;
                        let owners =
                            bedrock_lib::placement::owners(table.directories.get(VOLUME)?, hash);
                        (!owners.is_empty()
                            && owners
                                .iter()
                                .all(|owner| owner.state == bedrock_lib::placement::State::Ready))
                        .then_some(())
                    })
                    .await;
                }
            }
            let call = || async {
                let reply =
                    bedrock_compute::bindings::call(&client, actor.clone(), b"incr".to_vec())
                        .await
                        .ok()?;
                Some(String::from_utf8(reply).unwrap())
            };

            // A request wakes the actor on the wake host; the next reaches the same instance.
            let first = if multicell {
                call()
                    .await
                    .expect("the next caller refreshes the empty placement")
            } else {
                until("first call", Duration::from_secs(240), call).await
            };
            assert_eq!(first, format!("{wake}#1 1"));
            let second = call().await.expect("the awake actor serves");
            assert_eq!(second, format!("{wake}#1 2"), "the same instance");
            trace.extend([first, second]);

            if multicell {
                // Each cell has exactly one volume owner: checking its stored value rules out a local-only quorum.
                let slots = actors::slots(&id, &topology).unwrap();
                assert_eq!(
                    slots
                        .into_iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len(),
                    3
                );
                for (cell, ip) in CELLS.into_iter().zip(VOLUMES) {
                    until(
                        "every cell stores the committed counter",
                        Duration::from_secs(30),
                        || {
                            let actor = actor.clone();
                            async move {
                                let mut volume = pb::volume_client::VolumeClient::connect(format!(
                                    "http://{ip}:7000"
                                ))
                                .await
                                .ok()?;
                                let read = volume
                                    .read(pb::ReadRequest {
                                        actor: Some(actor),
                                        keys: vec![b"n".to_vec()],
                                        min_seq: 0,
                                    })
                                    .await
                                    .ok()?
                                    .into_inner();
                                (read.answer?.refused == pb::Refusal::None as i32
                                    && read.values.first()?.value.as_deref()
                                        == Some(2u64.to_be_bytes().as_slice()))
                                .then_some(())
                            }
                        },
                    )
                    .await;
                    trace.push(format!("{cell} committed 2"));
                }
                // Sleep discards the handler's counter; recover it without replaying either earlier event.
                sleep(IDLE + Duration::from_secs(3)).await;
                let third = call().await.expect("wake from sibling-cell slots");
                assert_eq!(third, format!("{wake}#2 3"));
                let fourth = call().await.expect("the same recovered instance serves");
                assert_eq!(fourth, format!("{wake}#2 4"));
                trace.extend([third, fourth]);

                let directory = kv::DirectoryView::new(Arc::new(client_at(&RELAYS)));
                let kv_call = |operation| {
                    let request = kv::Request {
                        tenant: "tenant".into(),
                        operation: Some(operation),
                        ..Default::default()
                    };
                    let (directory, record) = (&directory, &kv_record);
                    async move { kv::call(directory, record, request).await.ok() }
                };
                let kv_write = |key: &str, retry: &str| {
                    kv::request::Operation::Write(kv::Write {
                        changes: vec![kv::Mutation {
                            key: key.as_bytes().to_vec(),
                            value: Some(kv::Stored {
                                value: b"kept".to_vec(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        retry: Some(retry.into()),
                        expected: None,
                    })
                };
                let record_key = format!("kv/namespaces/{kv_namespace}");
                until("KV namespace record", Duration::from_secs(60), || {
                    put(record_key.as_bytes(), kv_record.encode_to_vec())
                })
                .await;
                let acknowledged = until("KV write", Duration::from_secs(120), || {
                    kv_call(kv_write("before", "before-loss"))
                })
                .await
                .revision;
                trace.push(format!("kv before the loss at {acknowledged}"));

                // #124 / S-16, deferred here: a sibling slot cell is lost whole (relays, Quicksilver, volume). The
                // holder keeps committing on the two other slots.
                let lost = slots[2];
                assert_ne!(lost, CELL);
                let lost_index = CELLS.iter().position(|c| *c == lost).unwrap();
                for node in &cell_nodes[lost_index] {
                    Handle::current().kill(node.id());
                }
                let lost_at = bedrock_lib::monotonic_now();
                let fifth = until("served without the lost cell", AVAILABLE, call).await;
                // `until` checks its deadline only between attempts; a slow attempt that succeeds must still be in time.
                assert!(bedrock_lib::monotonic_now() - lost_at <= AVAILABLE);
                assert_eq!(fifth, format!("{wake}#2 5"), "no lost or repeated commit");
                trace.push(format!("lost {lost}, {fifth}"));

                // The holder dies too. The other host has never read the lost cell's table, yet claims the actor
                // from the two live slots within the lease plus a wake.
                Handle::current().kill(hosts[&wake].id());
                let killed = bedrock_lib::monotonic_now();
                let taken = until("the other host takes over", AVAILABLE, call).await;
                assert!(bedrock_lib::monotonic_now() - killed <= AVAILABLE);
                assert_eq!(
                    taken,
                    format!("{other}#1 6"),
                    "one writer: no gap, no repeat"
                );
                trace.push(format!(
                    "{taken} after {:?}",
                    bedrock_lib::monotonic_now() - killed
                ));

                let get = kv::request::Operation::Get(kv::Get {
                    keys: vec![b"before".to_vec()],
                    min_revision: acknowledged,
                });
                let read =
                    until("KV read after the loss", AVAILABLE, || kv_call(get.clone())).await;
                // As above: the attempt that succeeds must also be in time.
                assert!(bedrock_lib::monotonic_now() - killed <= AVAILABLE);
                assert!(read.revision >= acknowledged);
                assert_eq!(
                    read.items[0].value.as_ref().map(|v| v.value.as_slice()),
                    Some(b"kept".as_slice()),
                    "no acknowledged KV write is lost with a cell"
                );
                let writing = bedrock_lib::monotonic_now();
                let next = until("KV write after the loss", AVAILABLE, || {
                    kv_call(kv_write("after", "after-loss"))
                })
                .await
                .revision;
                assert!(bedrock_lib::monotonic_now() - writing <= AVAILABLE);
                assert_eq!(next, acknowledged + 1);
                trace.push(format!("kv after the loss at {next}"));
                return trace;
            }

            // The holder dies: once its lease lapses the other host serves the next value.
            Handle::current().kill(hosts[&wake].id());
            let taken = until("the other host takes over", Duration::from_secs(120), call).await;
            // The surviving host sleeps the actor no earlier than this.
            let asleep = bedrock_lib::monotonic_now() + IDLE + HEARTBEAT;
            assert_eq!(
                taken,
                format!("{other}#1 3"),
                "one writer: no gap, no repeat"
            );
            trace.push(taken);

            // The killed host leaves the cell's members, and rejoins once restarted.
            until(
                "the killed host leaves",
                Duration::from_secs(120),
                || async { compute_members().await.filter(|m| *m == [other.clone()]) },
            )
            .await;
            Handle::current().restart(hosts[&wake].id());
            let rejoined = until("the host rejoins", Duration::from_secs(120), || async {
                compute_members().await.filter(|m| m.len() == 2)
            })
            .await;
            trace.push(format!("rejoined {rejoined:?}"));
            // Once the actor sleeps, the Gateway's cached host wakes it again.
            tokio::time::sleep_until(asleep).await;
            let kept = call().await.expect("the holder still serves");
            let instance = format!("{other}#");
            assert!(
                kept.starts_with(&instance) && kept.ends_with(" 4"),
                "one writer: {kept}"
            );
            let instance = kept.split(' ').next().unwrap().to_owned();
            assert_eq!(
                wakes_and_expiries(
                    COMPUTES
                        .iter()
                        .find(|ip| compute_name(ip) == other)
                        .unwrap()
                )
                .await,
                (2, 0),
                "{other} woke a second instance after a sleep, not a dropped one"
            );
            trace.push(kept);

            // The rejoined host serves no second instance while the actor is awake elsewhere: it redirects.
            let direct = pb::actors_client::ActorsClient::connect(format!("http://{wake_ip}:7000"))
                .await
                .unwrap();
            let invoke = || {
                let (mut direct, actor) = (direct.clone(), actor.clone());
                async move {
                    direct
                        .invoke(pb::InvokeRequest {
                            actor: Some(actor),
                            payload: b"incr".to_vec(),
                            host: String::new(),
                            alarm_ms: None,
                            socket: None,
                        })
                        .await
                        .ok()
                        .map(tonic::Response::into_inner)
                }
            };
            let redirected = until(
                "an answer from the rejoined host",
                Duration::from_secs(30),
                invoke,
            )
            .await;
            assert!(redirected.redirect, "{redirected:?}");
            assert_eq!(redirected.holder.unwrap().host, other);
            let same = call().await.expect("the holder still serves");
            assert_eq!(same, format!("{instance} 5"), "the same instance");
            trace.push(same);

            // Once the actor sleeps, the restarted host wakes it from where it stopped.
            sleep(IDLE + Duration::from_secs(3)).await;
            let woken = until(
                "wake on the restarted host",
                Duration::from_secs(60),
                || async {
                    let reply = invoke().await?;
                    (reply.code == 0 && !reply.redirect)
                        .then(|| String::from_utf8(reply.payload).unwrap())
                },
            )
            .await;
            assert_eq!(woken, format!("{wake}#1 6"));
            let followed = call().await.expect("the Gateway follows the move");
            assert_eq!(followed, format!("{wake}#1 7"));
            trace.extend([woken, followed]);
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64, multicell: bool) -> Vec<String> {
    std::thread::spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        // A stalled scenario fails with its seed instead of hanging.
        runtime.set_time_limit(Duration::from_secs(900));
        runtime.block_on(Box::pin(scenario(multicell)))
    })
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_COMPUTE_BINARY_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test compute_binary -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_COMPUTE_BINARY_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2])
}

#[test]
fn the_compute_binary_serves_one_instance_across_a_kill_and_a_rejoin_and_seeds_replay() {
    for seed in seeds() {
        let first = run(seed, false);
        assert_eq!(first, run(seed, false), "seed {seed} changed its trace");
        println!("compute binary seed {seed}: {first:?}");
    }
}

#[test]
fn the_compute_binary_commits_in_three_cells_and_recovers_after_sleep_and_seeds_replay() {
    for seed in seeds() {
        let first = run(seed, true);
        assert_eq!(first, run(seed, true), "seed {seed} changed its trace");
        println!("three-cell compute binary seed {seed}: {first:?}");
    }
}
