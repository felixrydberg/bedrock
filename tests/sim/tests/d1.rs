//! #119 / S-11 acceptance: D1 on the real `bedrock-compute` binary, behind a cell Gateway, with real `bedrock-volume`
//! nodes and Quicksilver owners in one cell.
//!
//! - Batches go to the database's actor through the Gateway as Cloudflare query requests. Each batch inserts ten rows
//!   tagged with its number and increments a counter, in one transaction.
//! - The holder named by the slots' claims is killed once a seeded batch's entry reached a slot, before any slot's
//!   answer can return. The other host takes the actor over and serves the next batches.
//! - Every batch is then present whole or absent whole, every acknowledged batch is present, and the counter equals
//!   the number of batches present: no batch is ever partly applied, across the kill included.
//! - A batch whose last statement fails leaves nothing; a public request of another owner is refused; a deleted
//!   database answers 404.
//!
//! Replay one seed with `BEDROCK_D1_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bedrock_compute::ComputeConfig;
use bedrock_compute::runtime::RustExecutor;
use bedrock_gateway::GatewayConfig;
use bedrock_lib::actors::{self, ActorId, Dc, Regions, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::d1;
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::node::{ApiConfig, NodeConfig, RelayConfig, ServiceConfig};
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_sim::harness;
use bedrock_volume::{VolumeConfig, store};
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use serde_json::{Value as Json, json};
use tokio::time::sleep;

const API: &str = "10.0.9.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const VOLUMES: [&str; 3] = ["10.0.9.31", "10.0.9.32", "10.0.9.33"];
const GATEWAY: &str = "10.0.9.41";
const COMPUTES: [&str; 2] = ["10.0.9.51", "10.0.9.52"];
const BATCHES: u64 = 12;
const ROWS: u64 = 10;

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

fn spawn<F>(name: &str, ip: &str, start: impl Fn() -> F + Send + Sync + 'static) -> NodeHandle
where
    F: Future<Output = Result<(), bedrock_lib::node::ConfigError>> + 'static,
{
    harness::spawn(name, ip, start)
}

fn compute_name(ip: &str) -> String {
    format!("compute-{}", ip.rsplit('.').next().unwrap())
}

/// A `bedrock-compute` process with no built-in kinds of its own: `run` serves `d1`.
fn compute(ip: &'static str) -> NodeHandle {
    let name = compute_name(ip);
    spawn(&name.clone(), ip, move || {
        bedrock_compute::run(
            ComputeConfig {
                node: node(&compute_name(ip), ip),
                relays: addresses(&RELAYS),
                sockets: Default::default(),
                sibling_relays: BTreeMap::new(),
                workerd: None,
            },
            Arc::new(RustExecutor::new([])),
        )
    })
}

/// Writes `value` at `key` of `quicksilver/infrastructure` under its own idempotency key, returning the revision.
async fn put(key: &[u8], value: Vec<u8>, attempt: &str) -> Option<u64> {
    let key = std::str::from_utf8(key).unwrap();
    match harness::http_send(
        &format!("{API}:7002"),
        "PUT",
        &format!("/v1/quicksilver/infrastructure/{key}"),
        Some(TOKEN),
        Some(&format!("{key}#{attempt}")),
        value,
        Duration::from_secs(30),
    )
    .await
    {
        Ok((status, body)) if (200..300).contains(&status) => {
            std::str::from_utf8(&body).ok()?.trim().parse().ok()
        }
        _ => None,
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
}

async fn until<T, F: Future<Output = Option<T>>>(
    what: &str,
    within: Duration,
    attempt: impl Fn() -> F,
) -> T {
    harness::until_some(what, within, Duration::from_millis(500), attempt).await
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

/// One query request to database `id` through the Gateway: `Some((status, envelope))`, or `None` when the call failed
/// on the way and may or may not have run.
async fn query(client: &Client, id: &str, body: Json, owner: Option<&str>) -> Option<(u32, Json)> {
    let mut headers = Vec::new();
    if let Some(owner) = owner {
        headers.push(pb::Header {
            name: "bedrock-owner".into(),
            value: owner.into(),
        });
    }
    let request = pb::HttpRequest {
        method: "POST".into(),
        url: "/query".into(),
        headers,
        body: body.to_string().into_bytes(),
    };
    let reply = bedrock_compute::bindings::call(client, d1::actor(id), request.encode_to_vec())
        .await
        .ok()?;
    let response = pb::HttpResponse::decode(reply.as_slice()).unwrap();
    Some((
        response.status,
        serde_json::from_slice(&response.body).unwrap(),
    ))
}

/// Batch `n`: ten rows tagged `n`, then the counter, in one transaction.
fn batch(n: u64) -> Json {
    let mut batch: Vec<Json> = (0..ROWS)
        .map(|i| json!({"sql": "INSERT INTO rows (batch, i) VALUES (?, ?)", "params": [n, i]}))
        .collect();
    batch.push(json!({"sql": "UPDATE counter SET n = n + 1"}));
    json!({ "batch": batch })
}

/// Each volume disk's claim record of `actor`.
fn claims(disks: &Disks, actor: &pb::Actor) -> Vec<pb::ClaimRecord> {
    let key = store::claim_key(&store::Actor::new(actor).unwrap());
    (0..VOLUMES.len())
        .filter_map(|i| {
            let bytes = disks
                .get(format!("/data/volume-{i}").as_ref(), "volume")?
                .get(&key)
                .unwrap()?;
            Some(pb::ClaimRecord::decode(bytes.as_slice()).unwrap())
        })
        .collect()
}

/// The highest entry any slot holds.
fn end(claims: &[pb::ClaimRecord]) -> u64 {
    let seq = |c: &pb::ClaimRecord| c.end.as_ref().map_or(0, |end| end.seq);
    claims.iter().map(seq).max().unwrap_or(0)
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
    spawn("api", API, || bedrock_api::run(api()));
    for ip in RELAYS {
        spawn(&format!("relay-{ip}"), ip, move || {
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
    }
    for ip in QUICKSILVERS {
        let name = format!("qs-{ip}");
        spawn(&name.clone(), ip, move || {
            bedrock_quicksilver::run(service(&name, ip, &["quicksilver"]))
        });
    }
    for (i, ip) in VOLUMES.into_iter().enumerate() {
        let name = format!("volume-{i}");
        spawn(&name.clone(), ip, move || {
            bedrock_volume::run(VolumeConfig {
                service: service(&name, ip, &[]),
                s3: None,
                sibling_relays: BTreeMap::new(),
                cache_mb: 64,
            })
        });
    }
    spawn("gw", GATEWAY, || {
        bedrock_gateway::run(GatewayConfig {
            node: node("gw", GATEWAY),
            relays: addresses(&RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            public_listen: format!("{GATEWAY}:7080").parse().unwrap(),
            public_limit: bedrock_gateway::PUBLIC_LIMIT,
            actor_cache: bedrock_gateway::actors::CACHE,
            deployments_domain: None,
            asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
            sockets: Default::default(),
        })
    });
    let hosts: BTreeMap<String, NodeHandle> = COMPUTES
        .into_iter()
        .map(|ip| (compute_name(ip), compute(ip)))
        .collect();

    let topology = topology();
    let regions: Regions = BTreeMap::from([("eu".to_owned(), topology.clone())]);
    let id = ActorId::from_name(&regions, "eu", d1::NAMESPACE_ID, "orders")
        .unwrap()
        .to_string();
    // Under one network hop (madsim sends take 1 ms or more) with the barrier's 100 µs poll, so no slot's answer to
    // the append has reached the holder when it dies.
    let (killed_batch, delay_us) = (
        thread_rng().gen_range(2..BATCHES - 2),
        thread_rng().gen_range(0..900u64),
    );
    let record = |state: d1::State| {
        d1::Database {
            version: d1::FORMAT_VERSION,
            owner: "tenant".into(),
            name: "orders".into(),
            state: state as i32,
        }
        .encode_to_vec()
    };

    handle
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(async move {
            let mut trace = vec![format!("kill during batch {killed_batch} after {delay_us} µs")];
            let (topology_at, record_at) = (topology_key("eu"), d1::key(&id).unwrap());
            until("topology write", Duration::from_secs(60), || {
                put(&topology_at, topology.encode_to_vec(), "1")
            })
            .await;
            until("database record", Duration::from_secs(60), || {
                put(&record_at, record(d1::State::Active), "1")
            })
            .await;
            let client = Arc::new(client());
            let schema = json!({"sql": "CREATE TABLE rows (batch INTEGER, i INTEGER, PRIMARY KEY (batch, i)); \
                CREATE TABLE counter (n INTEGER); INSERT INTO counter VALUES (0);"});
            // Until the holder's Quicksilver copy has the record, the database answers 404.
            let (status, created) = until("schema", Duration::from_secs(240), || async {
                query(&client, &id, schema.clone(), None)
                    .await
                    .filter(|(status, _)| *status != 404)
            })
            .await;
            assert_eq!((status, &created["success"]), (200, &json!(true)), "{created}");

            // A batch whose last statement fails leaves nothing.
            let (status, failed) = query(
                &client,
                &id,
                json!({"batch": [
                    {"sql": "INSERT INTO rows (batch, i) VALUES (999, 0)"},
                    {"sql": "INSERT INTO missing (x) VALUES (1)"},
                ]}),
                None,
            )
            .await
            .expect("the awake database answers");
            assert_eq!(status, 400);
            assert_eq!(
                failed["errors"][0]["message"],
                json!("D1_ERROR: no such table: missing: SQLITE_ERROR")
            );

            let mut acknowledged = Vec::new();
            for n in 1..=BATCHES {
                let answer = if n == killed_batch {
                    let before = end(&claims(&disk_view, &d1::actor(&id)));
                    let in_flight = {
                        let (client, id) = (client.clone(), id.clone());
                        tokio::spawn(async move { query(&client, &id, batch(n), None).await })
                    };
                    let appended = async {
                        loop {
                            let claims = claims(&disk_view, &d1::actor(&id));
                            if end(&claims) > before {
                                break claims;
                            }
                            sleep(Duration::from_micros(100)).await;
                        }
                    };
                    let appended = tokio::time::timeout(Duration::from_secs(30), appended)
                        .await
                        .expect("the batch never reached its append");
                    let holder = appended.iter().max_by_key(|c| c.epoch).unwrap();
                    let holder = holder.holder.clone().unwrap().host;
                    sleep(Duration::from_micros(delay_us)).await;
                    assert!(
                        !in_flight.is_finished()
                            && claims(&disk_view, &d1::actor(&id))
                                .iter()
                                .all(|c| c.committed <= before),
                        "the append committed before its holder was killed"
                    );
                    Handle::current().kill(hosts[&holder].id());
                    trace.push(format!("killed {holder} mid-append"));
                    in_flight.await.unwrap()
                } else {
                    // After the kill, the next batch waits for the other host to take the actor over.
                    until("a batch answer", Duration::from_secs(60), || {
                        query(&client, &id, batch(n), None)
                    })
                    .await
                    .into()
                };
                match answer {
                    Some((200, _)) => acknowledged.push(n),
                    // A retry of a batch whose first answer was lost after it committed.
                    Some((400, body))
                        if body["errors"][0]["message"]
                            .as_str()
                            .is_some_and(|m| m.contains("UNIQUE constraint failed")) =>
                    {
                        trace.push(format!("batch {n} committed before its retry"));
                        acknowledged.push(n);
                    }
                    Some((status, body)) => panic!("batch {n} answered {status}: {body}"),
                    // Lost on the way: it may or may not have committed.
                    None => trace.push(format!("batch {n} unanswered")),
                }
            }

            let (_, read) = until("the final read", Duration::from_secs(60), || {
                query(
                    &client,
                    &id,
                    json!({"batch": [
                        {"sql": "SELECT batch, count(*) AS rows FROM rows GROUP BY batch ORDER BY batch"},
                        {"sql": "SELECT n FROM counter"},
                    ]}),
                    None,
                )
            })
            .await;
            let groups = read["result"][0]["results"].as_array().unwrap();
            let present: Vec<u64> = groups
                .iter()
                .map(|g| {
                    assert_eq!(g["rows"], json!(ROWS), "a partly applied batch: {g}");
                    g["batch"].as_u64().unwrap()
                })
                .collect();
            for n in &acknowledged {
                assert!(present.contains(n), "acknowledged batch {n} is missing");
            }
            assert!(!present.contains(&999), "a failed batch left rows");
            assert_eq!(
                read["result"][1]["results"][0]["n"],
                json!(present.len()),
                "the counter matches the batches present"
            );
            trace.push(format!("present {present:?}, acknowledged {acknowledged:?}"));

            // A public request of another owner is refused; the owner's own is served.
            let select = json!({"sql": "SELECT count(*) AS n FROM counter"});
            let (status, _) = query(&client, &id, select.clone(), Some("intruder")).await.unwrap();
            assert_eq!(status, 403);
            let (status, _) = query(&client, &id, select.clone(), Some("tenant")).await.unwrap();
            assert_eq!(status, 200);

            // A deleted database answers 404 once its record says so.
            let deleted = until("delete", Duration::from_secs(60), || {
                put(&record_at, record(d1::State::Deleting), "2")
            })
            .await;
            trace.push(format!("deleted at {deleted}"));
            let (status, gone) = until("deletion observed", Duration::from_secs(60), || async {
                query(&client, &id, select.clone(), None)
                    .await
                    .filter(|(status, _)| *status == 404)
            })
            .await;
            assert_eq!(gone["errors"][0]["code"], json!(7404), "{status} {gone}");
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.set_time_limit(Duration::from_secs(900));
        runtime.block_on(Box::pin(scenario()))
    })
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_D1_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test d1 -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_D1_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3])
}

#[test]
fn d1_batches_are_atomic_across_a_holder_kill_and_seeds_replay() {
    for seed in seeds() {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("d1 seed {seed}: {first:?}");
    }
}
