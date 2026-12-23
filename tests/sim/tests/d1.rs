//! #119 / S-11 acceptance: D1 on the real `bedrock-compute` binary, behind a cell Gateway, with real `bedrock-volume`
//! nodes and Quicksilver owners in one cell.
//!
//! - Batches go to the database's actor through the Gateway as Cloudflare query requests. Each batch inserts ten rows
//!   tagged with its number and increments a counter, in one transaction.
//! - For a seeded batch, the links from the slots back to the holder named by their claims are cut first, so no slot's
//!   answer can return. The holder is killed once a seeded number of slots hold the batch's entry. The other host takes
//!   the actor over and serves the next batches.
//! - Every batch is then present whole, with exactly its ten rows, or absent whole, every acknowledged batch is present, and the counter equals
//!   the number of batches present: no batch is ever partly applied, across the kill included.
//! - A batch whose last statement fails leaves nothing; a request of another owner is refused; a deleted
//!   database answers 404.
//!
//! #203 / S-11b acceptance, on the same cluster through the Gateway's public D1 API with real API keys:
//!
//! - Databases are created, queried, listed and deleted. Every request carries forged `bedrock-owner` headers, and every
//!   wrong key is refused.
//! - A database is warm when its delete answers success. The next `SELECT`, public or from a binding, is refused, and two
//!   slots hold its tombstone. It stays refused while its record reads as active again, as in a replica that lags.
//! - Another's holder is killed once a seeded number of slots hold its `DELETE`. That request does not answer success, a
//!   retry does, and nothing runs on the database afterwards, also once the killed host is back.
//!
//! #218 acceptance: deletes stopped partway, which no client asks for again.
//!
//! - One stopped after the mark, and one stopped after its actor was destroyed, are finished: record and index entry gone,
//!   two slots holding the tombstone. A new database under a reused name, and another one, are untouched.
//! - The Gateway finishing a delete is killed while its `DELETE` is on the slots. A second Gateway finishes it.
//! - Two Gateways finish deletes while a client retries one of them, the other marked by a clock far ahead.
//! - An index entry for a database that is not deleting leaves it untouched.
//! - Deletes started and finished at once lose no entry. A full index refuses a new delete, not one already in it.
//!
//! Replay one seed with `BEDROCK_D1_SEED=42` and the documented simulation flags.
#![cfg(madsim)]
// The nested scenario futures need more than the default 128 to be proven `Send`.
#![recursion_limit = "256"]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bedrock_compute::ComputeConfig;
use bedrock_compute::runtime::RustExecutor;
use bedrock_gateway::GatewayConfig;
use bedrock_gateway::d1::{READ, WRITE};
use bedrock_lib::actors::{self, ActorId, Dc, Regions, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::auth;
use bedrock_lib::cdn::WriteApi;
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
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::net::NetSim;
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::{Handle, NodeHandle, Runtime};
use madsim::task::NodeId;
use prost::Message;
use serde_json::{Value as Json, json};

const API: &str = "10.0.9.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const VOLUMES: [&str; 3] = ["10.0.9.31", "10.0.9.32", "10.0.9.33"];
const GATEWAY: &str = "10.0.9.41";
const SECOND_GATEWAY: &str = "10.0.9.42";
const COMPUTES: [&str; 2] = ["10.0.9.51", "10.0.9.52"];
const OWNER: &str = "tenant";
const OTHER: &str = "intruder";
const API_HOST: &str = "api.test";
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
                compiled: None,
            },
            Arc::new(RustExecutor::new([])),
        )
    })
}

/// A cell Gateway with the D1 API on.
fn gateway(name: &'static str, ip: &'static str) -> NodeHandle {
    spawn(name, ip, move || {
        bedrock_gateway::run(GatewayConfig {
            node: node(name, ip),
            relays: addresses(&RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            rate_limits: Vec::new(),
            public_listen: format!("{ip}:7080").parse().unwrap(),
            public_limit: bedrock_gateway::PUBLIC_LIMIT,
            actor_cache: bedrock_gateway::actors::CACHE,
            deployments_domain: None,
            asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
            api_host: Some(API_HOST.into()),
            api: vec![format!("{API}:7002")],
            write_token: Some(TOKEN.into()),
            sockets: Default::default(),
        })
    })
}

/// Writes `value` at `key` of `quicksilver/infrastructure` under its own idempotency key, returning the revision.
async fn put(key: &[u8], value: Vec<u8>, attempt: &str) -> Option<u64> {
    put_in("quicksilver/infrastructure", key, value, attempt).await
}

/// [`put`] in `scope` (`{dataset}/{namespace}`).
async fn put_in(scope: &str, key: &[u8], value: Vec<u8>, attempt: &str) -> Option<u64> {
    let key = std::str::from_utf8(key).unwrap();
    match harness::http_send(
        &format!("{API}:7002"),
        "PUT",
        &format!("/v1/{scope}/{key}"),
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

/// One query request of `owner` to database `id` through the Gateway: `Some((status, envelope))`, or `None` when the call failed
/// on the way and may or may not have run.
async fn query(client: &Client, id: &str, body: Json, owner: &str) -> Option<(u32, Json)> {
    let headers = vec![pb::Header {
        name: "bedrock-owner".into(),
        value: owner.into(),
    }];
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

/// One request to the public D1 API for `path` under `/client/v4/accounts/`: `Some((status, envelope))`, or `None`
/// without an answer. It always claims other owners too: were those headers passed on, the database would refuse it.
async fn call(method: &str, path: &str, key: &str, body: Json) -> Option<(u16, Json)> {
    let request = hyper::Request::builder()
        .method(method)
        .uri(format!("/client/v4/accounts/{path}"))
        .header("host", API_HOST)
        .header("authorization", format!("Bearer {key}"))
        .header("bedrock-owner", OTHER)
        .header("bedrock-owner", OWNER)
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let address = format!("{GATEWAY}:7080");
    let (status, body) = bedrock_lib::http::send(&address, None, request, Duration::from_secs(60))
        .await
        .ok()?;
    Some((status.as_u16(), serde_json::from_slice(&body).unwrap()))
}

/// Writes a key of `tenant` to `auth/keys`.
async fn api_key(tenant: &str, permissions: &[&str], status: auth::Status) -> String {
    let key = auth::generate();
    let hash = auth::hash(&key);
    let record = auth::ApiKey {
        tenant: tenant.into(),
        permissions: permissions.iter().map(|p| (*p).into()).collect(),
        status: status as i32,
        ..Default::default()
    };
    until("an API key", Duration::from_secs(60), || {
        put_in("auth/keys", hash.as_bytes(), record.encode_to_vec(), "1")
    })
    .await;
    key
}

/// Asserts that database `id`, whose delete answered success, is gone for its owner: through the public API and for a
/// binding, on the first answer of each. A 503 or a lost call ran nothing.
async fn assert_gone(client: &Client, id: &str, key: &str) {
    let select = json!({"sql": "SELECT count(*) AS n FROM t"});
    let path = format!("{OWNER}/d1/database/{id}/query");
    let (status, body) = until("a public answer", Duration::from_secs(60), || async {
        let answer = call("POST", &path, key, select.clone()).await?;
        (answer.0 != 503).then_some(answer)
    })
    .await;
    assert_eq!(status, 404, "a public query after the delete: {body}");
    let (status, body) = until("a binding's answer", Duration::from_secs(60), || {
        query(client, id, select.clone(), OWNER)
    })
    .await;
    assert_eq!(status, 404, "a binding's query after the delete: {body}");
}

fn tombstones(disks: &Disks, id: &str) -> usize {
    let claims = claims(disks, &d1::actor(id));
    claims.iter().filter(|c| c.deleted.is_some()).count()
}

/// The last entry a slot holds.
fn end(claim: &pb::ClaimRecord) -> u64 {
    claim.end.as_ref().map_or(0, |end| end.seq)
}

/// The running cluster: its disks, the volume nodes and the compute hosts by name.
struct Cluster {
    disks: Arc<Disks>,
    volumes: Vec<NodeId>,
    gateway: NodeId,
    hosts: BTreeMap<String, NodeHandle>,
}

fn cluster() -> Cluster {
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
    let mut volumes = Vec::new();
    for (i, ip) in VOLUMES.into_iter().enumerate() {
        let name = format!("volume-{i}");
        let volume = spawn(&name.clone(), ip, move || {
            bedrock_volume::run(VolumeConfig {
                service: service(&name, ip, &[]),
                s3: None,
                sibling_relays: BTreeMap::new(),
                cache_mb: 64,
            })
        });
        volumes.push(volume.id());
    }
    let gateway = gateway("gw", GATEWAY).id();
    let hosts = COMPUTES
        .into_iter()
        .map(|ip| (compute_name(ip), compute(ip)))
        .collect();
    Cluster {
        disks: disk_view,
        volumes,
        gateway,
        hosts,
    }
}

async fn atomicity() -> Vec<String> {
    let handle = Handle::current();
    let Cluster {
        disks: disk_view,
        volumes,
        hosts,
        ..
    } = cluster();
    let topology = topology();
    let regions: Regions = BTreeMap::from([("eu".to_owned(), topology.clone())]);
    let id = ActorId::from_name(&regions, "eu", d1::NAMESPACE_ID, "orders")
        .unwrap()
        .to_string();
    let (killed_batch, held) = (
        thread_rng().gen_range(2..BATCHES - 2),
        thread_rng().gen_range(1..=VOLUMES.len()),
    );
    let record = |state: d1::State| {
        d1::Database {
            version: d1::FORMAT_VERSION,
            owner: OWNER.into(),
            name: "orders".into(),
            state: state as i32,
            created_at: 0,
        }
        .encode_to_vec()
    };

    handle
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(async move {
            let mut trace = vec![format!("kill during batch {killed_batch} once {held} slots hold it")];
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
                query(&client, &id, schema.clone(), OWNER)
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
                OWNER,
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
                    let actor = d1::actor(&id);
                    let claimed = claims(&disk_view, &actor);
                    let before = claimed.iter().map(end).max().unwrap();
                    let newest = claimed.iter().max_by_key(|c| c.epoch).unwrap();
                    let holder = newest.holder.clone().unwrap().host;
                    for volume in &volumes {
                        NetSim::current().clog_link(*volume, hosts[&holder].id());
                    }
                    let in_flight = {
                        let (client, id) = (client.clone(), id.clone());
                        tokio::spawn(async move { query(&client, &id, batch(n), OWNER).await })
                    };
                    let (within, poll) = (Duration::from_secs(3), Duration::from_micros(100));
                    harness::until_some("the batch's append", within, poll, || async {
                        let claims = claims(&disk_view, &actor);
                        (claims.iter().filter(|c| end(c) > before).count() >= held).then_some(())
                    })
                    .await;
                    assert!(
                        !in_flight.is_finished()
                            && claims(&disk_view, &actor).iter().all(|c| c.committed <= before),
                        "the append committed before its holder was killed"
                    );
                    Handle::current().kill(hosts[&holder].id());
                    trace.push(format!("killed {holder} mid-append"));
                    in_flight.await.unwrap()
                } else {
                    // After the kill, the next batch waits for the other host to take the actor over.
                    until("a batch answer", Duration::from_secs(60), || {
                        query(&client, &id, batch(n), OWNER)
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
                        {"sql": "SELECT batch, i FROM rows ORDER BY batch, i"},
                        {"sql": "SELECT n FROM counter"},
                    ]}),
                    OWNER,
                )
            })
            .await;
            let mut batches: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
            for row in read["result"][0]["results"].as_array().unwrap() {
                let column = |name: &str| row[name].as_u64().unwrap();
                batches.entry(column("batch")).or_default().push(column("i"));
            }
            for (n, rows) in &batches {
                assert!(rows.iter().copied().eq(0..ROWS), "batch {n} partly applied: {rows:?}");
            }
            let present: Vec<u64> = batches.into_keys().collect();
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

            // A request of another owner is refused; the owner's own is served.
            let select = json!({"sql": "SELECT count(*) AS n FROM counter"});
            let (status, _) = query(&client, &id, select.clone(), "intruder").await.unwrap();
            assert_eq!(status, 403);
            let (status, _) = query(&client, &id, select.clone(), OWNER).await.unwrap();
            assert_eq!(status, 200);

            // A deleted database answers 404 once its record says so.
            let deleted = until("delete", Duration::from_secs(60), || {
                put(&record_at, record(d1::State::Deleting), "2")
            })
            .await;
            trace.push(format!("deleted at {deleted}"));
            let (status, gone) = until("deletion observed", Duration::from_secs(60), || async {
                query(&client, &id, select.clone(), OWNER)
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

async fn deletion() -> Vec<String> {
    let Cluster { disks, hosts, .. } = cluster();
    let held = thread_rng().gen_range(1..=VOLUMES.len());
    Handle::current()
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(Box::pin(delete_databases(disks, hosts, held)))
        .await
        .unwrap()
}

async fn delete_databases(
    disks: Arc<Disks>,
    hosts: BTreeMap<String, NodeHandle>,
    held: usize,
) -> Vec<String> {
    let mut trace = vec![format!("kill once {held} slots hold the DELETE")];
    let minute = Duration::from_secs(60);
    let topology_at = topology_key("eu");
    until("topology write", minute, || {
        put(&topology_at, topology().encode_to_vec(), "1")
    })
    .await;
    let client = client();
    let root = format!("{OWNER}/d1/database");
    let theirs = format!("{OTHER}/d1/database");
    let all = [READ, WRITE];
    let owner = api_key(OWNER, &all, auth::Status::Active).await;
    let other = api_key(OTHER, &all, auth::Status::Active).await;
    let reader = api_key(OWNER, &[READ], auth::Status::Active).await;
    let revoked = api_key(OWNER, &all, auth::Status::Revoked).await;

    let mut databases = Vec::new();
    for name in ["users", "orders"] {
        // Every key is refused until the Gateway has proven its copy current.
        let id = until("create", Duration::from_secs(240), || async {
            let created = call("POST", &root, &owner, json!({ "name": name })).await?;
            (created.0 == 200).then(|| created.1["result"]["uuid"].as_str().unwrap().to_owned())
        })
        .await;
        let schema = json!({"sql": "CREATE TABLE IF NOT EXISTS t (x); INSERT INTO t VALUES (1)"});
        let path = format!("{root}/{id}/query");
        // 404 until the replicas have the record.
        until("schema", Duration::from_secs(120), || async {
            let ran = call("POST", &path, &owner, schema.clone()).await?;
            (ran.0 == 200).then_some(())
        })
        .await;
        databases.push(id);
    }
    let [users, orders] = &databases[..] else {
        unreachable!()
    };
    let select = json!({"sql": "SELECT x FROM t"});
    let at = |root: &str, id: &str, action: &str| format!("{root}/{id}{action}");
    let (status, rows) = call("POST", &at(&root, users, "/raw"), &owner, select.clone())
        .await
        .unwrap();
    assert_eq!(status, 200, "{rows}");
    assert_eq!(rows["result"][0]["results"]["rows"], json!([[1]]));

    let query_users = at(&root, users, "/query");
    for (key, expected) in [("", 401), (&revoked, 401), (&reader, 403), (&other, 403)] {
        let (status, body) = call("POST", &query_users, key, select.clone())
            .await
            .unwrap();
        assert_eq!((status, &body["success"]), (expected, &json!(false)));
    }
    for (method, action) in [("POST", "/query"), ("GET", ""), ("DELETE", "")] {
        let path = at(&theirs, users, action);
        let (status, _) = call(method, &path, &other, select.clone()).await.unwrap();
        assert_eq!(status, 404, "{method} of another tenant's database");
    }
    let listed = |root: String, key: String| async move {
        let (status, body) = call("GET", &root, &key, Json::Null).await.unwrap();
        assert_eq!(status, 200, "{body}");
        body["result"].as_array().unwrap().len()
    };
    assert_eq!(listed(root.clone(), owner.clone()).await, 2);
    assert_eq!(listed(theirs.clone(), other.clone()).await, 0);
    trace.push("created, queried and listed".to_owned());

    // An active database's actor is not deleted, whoever asks.
    let refused = bedrock_compute::bindings::call(&client, d1::actor(users), d1::purge_event(0))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);

    // Deleted while warm: its holder is alive and just answered from it.
    for (status, _) in [
        call("POST", &query_users, &owner, select.clone())
            .await
            .map(|(s, b)| (u32::from(s), b)),
        query(&client, users, select.clone(), OWNER).await,
    ]
    .map(Option::unwrap)
    {
        assert_eq!(status, 200);
    }
    let delete_users = at(&root, users, "");
    let (status, body) = call("DELETE", &delete_users, &owner, Json::Null)
        .await
        .unwrap();
    assert_eq!((status, &body["result"]), (200, &Json::Null), "{body}");
    assert_gone(&client, users, &owner).await;
    assert!(tombstones(&disks, users) >= 2);
    // A replica that never heard of the deletion, everywhere at once: only the tombstone refuses now.
    let record = d1::Database {
        version: d1::FORMAT_VERSION,
        owner: OWNER.into(),
        name: "users".into(),
        ..Default::default()
    };
    let users_at = d1::key(users).unwrap();
    until("the stale record", minute, || {
        put(&users_at, record.encode_to_vec(), "stale")
    })
    .await;
    until("the stale record read", minute, || async {
        let (status, _) = call("GET", &delete_users, &owner, Json::Null).await?;
        (status == 200).then_some(())
    })
    .await;
    assert_gone(&client, users, &owner).await;
    let (status, _) = call("DELETE", &delete_users, &owner, Json::Null)
        .await
        .unwrap();
    assert_eq!(status, 200, "deleting a deleted actor again");
    trace.push("a warm database is gone".to_owned());

    // The holder dies with its DELETE on some slots and no answer sent.
    let actor = d1::actor(orders);
    let newest = claims(&disks, &actor).into_iter().max_by_key(|c| c.epoch);
    let holder = newest.unwrap().holder.unwrap().host;
    let delete_orders = at(&root, orders, "");
    let in_flight = {
        let (path, key) = (delete_orders.clone(), owner.clone());
        tokio::spawn(async move { call("DELETE", &path, &key, Json::Null).await })
    };
    let poll = Duration::from_micros(100);
    harness::until_some("the DELETE on the slots", minute, poll, || async {
        let claims = claims(&disks, &actor);
        let deleting = claims
            .iter()
            .filter(|c| c.deleting.is_some() || c.deleted.is_some());
        (deleting.count() >= held).then_some(())
    })
    .await;
    assert!(
        !in_flight.is_finished(),
        "answered before its DELETE committed"
    );
    Handle::current().kill(hosts[&holder].id());
    let interrupted = in_flight.await.unwrap();
    assert!(
        interrupted
            .as_ref()
            .is_none_or(|(status, _)| *status == 503),
        "{interrupted:?}"
    );
    trace.push(format!(
        "killed {holder}, {} tombstones",
        tombstones(&disks, orders)
    ));
    until("the retried delete", minute, || async {
        let (status, _) = call("DELETE", &delete_orders, &owner, Json::Null).await?;
        (status == 200).then_some(())
    })
    .await;
    assert!(tombstones(&disks, orders) >= 2);
    assert_gone(&client, orders, &owner).await;
    Handle::current().restart(hosts[&holder].id());
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_gone(&client, orders, &owner).await;
    assert_eq!(listed(root.clone(), owner.clone()).await, 0);
    for method in ["GET", "DELETE"] {
        let (status, _) = call(method, &delete_orders, &owner, Json::Null)
            .await
            .unwrap();
        assert_eq!(status, 404);
    }
    trace.push("an interrupted delete finished".to_owned());
    trace
}

async fn abandoned() -> Vec<String> {
    let Cluster { disks, gateway, .. } = cluster();
    Handle::current()
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(Box::pin(abandon_deletes(disks, gateway)))
        .await
        .unwrap()
}

/// The D1 write API the test marks deletes through, as a Gateway that stopped right after would have.
fn writes() -> WriteApi {
    WriteApi {
        addresses: vec![format!("{API}:7002")],
        token: TOKEN.into(),
        tls: None,
    }
}

async fn mark(client: &Client, id: &str) -> u64 {
    let writes = writes();
    until("the mark", Duration::from_secs(60), || async {
        d1::delete(client, &writes, OWNER, id).await.ok().flatten()
    })
    .await
}

/// Replaces the index of unfinished deletes.
async fn set_index(entries: Vec<d1::Delete>, attempt: &str) {
    let index = d1::Deletes {
        version: d1::FORMAT_VERSION,
        entries,
    };
    until("the index", Duration::from_secs(60), || {
        put(d1::INDEX.as_bytes(), index.encode_to_vec(), attempt)
    })
    .await;
}

/// A revision every commit that finished before this call is in.
async fn barrier(attempt: &str) -> u64 {
    until("a barrier write", Duration::from_secs(60), || {
        put(b"sim-barrier", Vec::new(), attempt)
    })
    .await
}

/// The unfinished deletes at `revision` or later.
async fn pending(client: &Client, revision: u64) -> Vec<d1::Delete> {
    until("the index read", Duration::from_secs(60), || async {
        d1::deleting(client, revision).await.ok()
    })
    .await
    .0
}

fn entry(id: &str, began_ms: u64) -> d1::Delete {
    d1::Delete {
        id: id.into(),
        began_ms,
    }
}

/// Waits until neither `id`'s record nor its index entry is left.
async fn finished(client: &Client, id: &str, within: Duration) {
    until("the delete finished", within, || async {
        let (record, _) = d1::read(client, id, 0).await.ok()?;
        let (pending, _) = d1::deleting(client, 0).await.ok()?;
        (record.is_none() && pending.iter().all(|p| p.id != id)).then_some(())
    })
    .await;
}

/// The value of the gauge `name` of the Gateway at `ip`.
async fn gauge(ip: &str, name: &str) -> Option<u64> {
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
    .ok()?;
    let wanted = format!("bedrock_gateway_d1_{name} ");
    let text = String::from_utf8_lossy(&body);
    text.lines()
        .find_map(|line| line.strip_prefix(&wanted)?.parse().ok())
}

async fn abandon_deletes(disks: Arc<Disks>, first: NodeId) -> Vec<String> {
    let started = bedrock_lib::monotonic_now();
    let mut trace = Vec::new();
    let minute = Duration::from_secs(60);
    let topology_at = topology_key("eu");
    until("topology write", minute, || {
        put(&topology_at, topology().encode_to_vec(), "1")
    })
    .await;
    let client = client();
    let root = format!("{OWNER}/d1/database");
    let key = api_key(OWNER, &[READ, WRITE], auth::Status::Active).await;
    let create = |name: &'static str| {
        let (root, key) = (root.clone(), key.clone());
        async move {
            let id = until("create", Duration::from_secs(240), || async {
                let created = call("POST", &root, &key, json!({ "name": name })).await?;
                (created.0 == 200).then(|| created.1["result"]["uuid"].as_str().unwrap().to_owned())
            })
            .await;
            let schema =
                json!({"sql": "CREATE TABLE IF NOT EXISTS t (x); INSERT INTO t VALUES (1)"});
            let path = format!("{root}/{id}/query");
            until("schema", Duration::from_secs(120), || async {
                let ran = call("POST", &path, &key, schema.clone()).await?;
                (ran.0 == 200).then_some(())
            })
            .await;
            id
        }
    };
    let marked = create("marked").await;
    let purged = create("purged").await;
    let kept = create("kept").await;

    // Stopped after the mark, and after the actor was destroyed.
    // An ID that names no database gets no marker.
    let unknown = ActorId::from_name(
        &BTreeMap::from([("eu".to_owned(), topology())]),
        "eu",
        d1::NAMESPACE_ID,
        "unknown",
    )
    .unwrap()
    .to_string();
    until("the unknown delete", minute, || async {
        let deleted = d1::delete(&client, &writes(), OWNER, &unknown).await;
        matches!(deleted, Ok(None)).then_some(())
    })
    .await;
    mark(&client, &marked).await;
    let revision = mark(&client, &purged).await;
    until("the purge", minute, || async {
        bedrock_compute::bindings::call(&client, d1::actor(&purged), d1::purge_event(revision))
            .await
            .ok()
    })
    .await;
    assert!(tombstones(&disks, &purged) >= 2);
    let reused = create("marked").await;
    until(
        "the unfinished deletes counted",
        Duration::from_secs(150),
        || async {
            let count = gauge(GATEWAY, "unfinished_deletes").await?;
            let oldest = gauge(GATEWAY, "oldest_unfinished_delete_seconds").await?;
            (count == 2 && oldest > 0).then_some(())
        },
    )
    .await;
    // Not taken over while a request may still be at it.
    tokio::time::sleep(Duration::from_secs(60)).await;
    let unfinished = pending(&client, 0).await;
    assert_eq!(unfinished.len(), 2, "finished too early");
    finished(&client, &marked, Duration::from_secs(600)).await;
    finished(&client, &purged, minute * 3).await;
    assert!(tombstones(&disks, &marked) >= 2);
    until("the gauges cleared", Duration::from_secs(150), || async {
        let count = gauge(GATEWAY, "unfinished_deletes").await?;
        let oldest = gauge(GATEWAY, "oldest_unfinished_delete_seconds").await?;
        (count == 0 && oldest == 0).then_some(())
    })
    .await;
    trace.push(format!(
        "{marked} and {purged} finished by {:?}",
        started.elapsed()
    ));

    // The only Gateway dies with the DELETE on its way; another one takes over.
    let interrupted = create("interrupted").await;
    mark(&client, &interrupted).await;
    set_index(vec![entry(&interrupted, 0)], "interrupted").await;
    let actor = d1::actor(&interrupted);
    let poll = Duration::from_micros(100);
    harness::until_some("the DELETE on the slots", minute * 3, poll, || async {
        let claims = claims(&disks, &actor);
        claims
            .iter()
            .any(|c| c.deleting.is_some() || c.deleted.is_some())
            .then_some(())
    })
    .await;
    // Frozen, so what is read now still holds when it dies.
    Handle::current().pause(first);
    let revision = barrier("frozen").await;
    let record = until("the record", minute, || async {
        d1::read(&client, &interrupted, revision).await.ok()
    })
    .await
    .0;
    assert!(record.is_some(), "the Gateway had already finished");
    let unfinished = pending(&client, revision).await;
    assert!(unfinished.iter().any(|d| d.id == interrupted));
    Handle::current().kill(first);
    gateway("gw-2", SECOND_GATEWAY);
    finished(&client, &interrupted, minute * 5).await;
    assert!(tombstones(&disks, &interrupted) >= 2);
    trace.push(format!(
        "another gateway finished {interrupted} by {:?}",
        started.elapsed()
    ));

    // Both Gateways finish while a client retries.
    Handle::current().restart(first);
    let contested = create("contested").await;
    let other = create("other").await;
    // The second mark is from a clock far ahead.
    for id in [&contested, &other] {
        mark(&client, id).await;
    }
    set_index(
        vec![entry(&contested, 0), entry(&other, u64::MAX)],
        "contested",
    )
    .await;
    let path = format!("{root}/{contested}");
    let actor = d1::actor(&contested);
    harness::until_some("a Gateway at it", minute * 3, poll, || async {
        let claims = claims(&disks, &actor);
        claims
            .iter()
            .any(|c| c.deleting.is_some() || c.deleted.is_some())
            .then_some(())
    })
    .await;
    until("the client's retries", minute * 5, || async {
        let (status, body) = call("DELETE", &path, &key, Json::Null).await?;
        assert!([200, 404, 503].contains(&status), "{status} {body}");
        (status == 404).then_some(())
    })
    .await;
    finished(&client, &contested, minute * 5).await;
    finished(&client, &other, minute * 5).await;
    assert!(tombstones(&disks, &other) >= 2);
    trace.push(format!(
        "{contested} and {other} finished by {:?}",
        started.elapsed()
    ));

    // An entry alone deletes nothing: the record of this database is active. Three minutes are at least two looks.
    set_index(vec![entry(&kept, 0)], "active").await;
    tokio::time::sleep(minute * 3).await;
    assert_eq!(gauge(GATEWAY, "unfinished_deletes").await, Some(1));
    set_index(Vec::new(), "cleared").await;

    // Deletes started at once, then finished at once, all rewrite the one index.
    let mut several = Vec::new();
    for name in ["one", "two", "three", "four", "five", "six"] {
        several.push(create(name).await);
    }
    let marks: Vec<_> = several
        .iter()
        .cloned()
        .map(|id| tokio::spawn(async move { mark(&self::client(), &id).await }))
        .collect();
    for mark in marks {
        mark.await.unwrap();
    }
    let revision = barrier("marked").await;
    let unfinished = pending(&client, revision).await;
    assert_eq!(unfinished.len(), several.len(), "{unfinished:?}");
    let deletes: Vec<_> = several
        .iter()
        .map(|id| {
            let (path, key) = (format!("{root}/{id}"), key.clone());
            tokio::spawn(async move {
                until(
                    "a delete among others",
                    Duration::from_secs(120),
                    || async {
                        let (status, _) = call("DELETE", &path, &key, Json::Null).await?;
                        (status == 200 || status == 404).then_some(())
                    },
                )
                .await;
            })
        })
        .collect();
    for delete in deletes {
        delete.await.unwrap();
    }
    for id in &several {
        finished(&client, id, minute).await;
        assert!(tombstones(&disks, id) >= 2);
    }
    trace.push(format!(
        "{several:?} deleted at once by {:?}",
        started.elapsed()
    ));

    // A full index refuses a new delete and still finishes one it holds.
    let held = create("held").await;
    let refused = create("refused").await;
    mark(&client, &held).await;
    let now = bedrock_lib::wall_ms();
    let regions = BTreeMap::from([("eu".to_owned(), topology())]);
    let mut full = vec![entry(&held, now)];
    full.extend((1..d1::MAX_DELETING).map(|i| {
        let name = format!("filler-{i}");
        let id = ActorId::from_name(&regions, "eu", d1::NAMESPACE_ID, &name).unwrap();
        entry(&id.to_string(), now)
    }));
    set_index(full, "full").await;
    let revision = barrier("full").await;
    assert_eq!(pending(&client, revision).await.len(), d1::MAX_DELETING);
    let path = format!("{root}/{refused}");
    let (status, body) = until("a full index", minute, || async {
        let answer = call("DELETE", &path, &key, Json::Null).await?;
        (answer.0 != 503).then_some(answer)
    })
    .await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(body["errors"][0]["message"], json!(d1::FULL));
    let (status, _) = call("GET", &path, &key, Json::Null).await.unwrap();
    assert_eq!(status, 200, "a refused delete marked the database");
    for id in [&held, &refused] {
        let path = format!("{root}/{id}");
        until("a delete with room", minute * 2, || async {
            let (status, _) = call("DELETE", &path, &key, Json::Null).await?;
            (status == 200).then_some(())
        })
        .await;
        finished(&client, id, minute).await;
    }
    set_index(Vec::new(), "emptied").await;
    trace.push(format!("a full index held by {:?}", started.elapsed()));

    // What nobody deleted still answers.
    for id in [&kept, &reused] {
        let select = json!({"sql": "SELECT x FROM t"});
        let path = format!("{root}/{id}/query");
        let (status, rows) = until("an untouched database", minute, || {
            call("POST", &path, &key, select.clone())
        })
        .await;
        assert_eq!(status, 200, "{rows}");
        assert_eq!(tombstones(&disks, id), 0);
    }
    trace
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run<F: Future<Output = Vec<String>> + 'static>(seed: u64, scenario: fn() -> F) -> Vec<String> {
    std::thread::spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.set_time_limit(Duration::from_secs(2400));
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

fn replay<F: Future<Output = Vec<String>> + 'static>(scenario: fn() -> F) {
    for seed in seeds() {
        let first = run(seed, scenario);
        assert_eq!(first, run(seed, scenario), "seed {seed} changed its trace");
        println!("d1 seed {seed}: {first:?}");
    }
}

#[test]
fn d1_batches_are_atomic_across_a_holder_kill_and_seeds_replay() {
    replay(atomicity);
}

#[test]
fn a_deleted_database_runs_nothing_again_across_a_holder_kill_and_seeds_replay() {
    replay(deletion);
}

#[test]
fn abandoned_deletes_are_finished_by_the_gateways_and_seeds_replay() {
    replay(abandoned);
}
