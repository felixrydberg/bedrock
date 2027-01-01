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
//! - Databases are created, queried, listed and deleted. Every request carries forged owner headers, and every
//!   wrong key is refused.
//! - A database is warm when its delete answers success. The next `SELECT`, public or from a binding, is refused, and two
//!   slots hold its tombstone. It stays refused while its record reads as active again, as in a replica that lags.
//! - Compute's log line of the event a public request sends has that request's ray ID (#253).
//! - Another's holder is killed once a seeded number of slots hold its `DELETE`. That request does not answer success, a
//!   retry does, and nothing runs on the database afterwards, also once the killed host is back.
//!
//! #218 acceptance: a delete stopped between its steps, by a Gateway cut off from the hosts or the write API or killed,
//! never leaves a database without its record that the volume does not hold as deleted, and repeating it finishes it.
//!
//! #245 acceptance, on the same cluster: a Durable Object namespace is deleted through the Gateway. The hosts run its
//! objects without looking at its record, as a host does whose replica of the record still lags from before the delete, so
//! only the volume refuses them.
//!
//! - One object is awake and idle and answers from memory, so nothing but its lease can stop it. The slots' answers to
//!   its host are cut just before the delete. Another object sleeps, and a third has an alarm. After the delete
//!   answered success, no object runs or answers, one never used included, and no alarm fires.
//! - Another tenant's key, a key without the permission and a D1 key cannot delete it. The objects of another namespace
//!   and its alarm go on.
//! - A delete whose record cannot be removed stays listed and is finished by repeating it. Its awake object keeps the
//!   lease, and the heartbeat replies stop it.
//! - A cell of another region, reached through its Gateway, is closed as well. While its volume node does not answer, a
//!   delete is not confirmed, although the objects in the first region are refused. Repeating it finishes it.
//! - A Compute host asked directly refuses to close another tenant's namespace, or one of another kind. So does the
//!   Gateway: a Workflow's namespace is not deleted.
//! - A volume node joins during a delete, and another loses its disk after it. Both refuse the namespace, and every slot
//!   ends with tombstones only.
//!
//! Replay one seed with `BEDROCK_D1_SEED=42` and the documented simulation flags.
#![cfg(madsim)]
#![recursion_limit = "256"]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::ComputeConfig;
use bedrock_compute::actors::storage::Storage;
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, Instance};
use bedrock_gateway::GatewayConfig;
use bedrock_gateway::d1::{READ, WRITE};
use bedrock_gateway::namespaces;
use bedrock_lib::actors::{
    self, ActorId, ActorNamespace, Dc, Kind, Regions, Topology, actor_ns_key, topology_key,
};
use bedrock_lib::admin::Admin;
use bedrock_lib::auth;
use bedrock_lib::cdn::WriteApi;
use bedrock_lib::client::{Client, gateways_key};
use bedrock_lib::d1;
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::node::{ApiConfig, NodeConfig, RelayConfig, ServiceConfig};
use bedrock_lib::queue;
use bedrock_lib::ray;
use bedrock_lib::records;
use bedrock_lib::replication::pb as rpb;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_lib::workflow::index;
use bedrock_sim::harness;
use bedrock_volume::{VolumeConfig, store};
use futures_util::FutureExt;
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::net::NetSim;
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::{Handle, NodeHandle, Runtime};
use madsim::task::NodeId;
use prost::Message;
use serde_json::{Value as Json, json};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing_subscriber::fmt::MakeWriter;

const API: &str = "10.0.9.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const VOLUMES: [&str; 3] = ["10.0.9.31", "10.0.9.32", "10.0.9.33"];
const GATEWAY: &str = "10.0.9.41";
const COMPUTES: [&str; 2] = ["10.0.9.51", "10.0.9.52"];
const OWNER: &str = "tenant";
const OTHER: &str = "intruder";
const API_HOST: &str = "api.test";
/// What Compute logged in [`deletion`], from debug up.
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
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

/// The objects whose alarm ran, as `{namespace}/{id}`.
type Alarms = Arc<Mutex<Vec<String>>>;

/// Runs every Durable Object as an [`Object`], whatever its namespace's record says.
struct Objects(Alarms);

#[async_trait]
impl Executor for Objects {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        let ExecutionSpec::Actor { actor, storage } = spec else {
            unreachable!("only Durable Objects run here");
        };
        Ok(Box::new(Object {
            name: format!("{}/{}", actor.namespace, actor.id),
            // A workflow instance's host runs its calls itself (#294).
            workflow: actor.kind == Kind::Workflow as i32,
            finished: false,
            storage,
            value: None,
            alarms: self.0.clone(),
        }))
    }
}

/// A counter: `incr` commits it plus one, `read` answers from memory once it is loaded, and eight bytes set an alarm.
struct Object {
    name: String,
    storage: Storage,
    value: Option<u64>,
    alarms: Alarms,
    workflow: bool,
    finished: bool,
}

/// The instance `done` of workflow `listed`, which its first alarm finishes, as if its retention had ended.
fn done() -> String {
    let regions = BTreeMap::from([("eu".to_owned(), topology())]);
    ActorId::from_name(&regions, "eu", "listed", "done")
        .unwrap()
        .to_string()
}

#[async_trait]
impl Instance for Object {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        let value = match self.value {
            Some(value) => value,
            None => self.storage.get(vec![b"n".to_vec()]).await?[0]
                .value
                .as_deref()
                .map_or(0, |v| u64::from_be_bytes(v.try_into().unwrap())),
        };
        self.value = Some(value);
        match request.as_slice() {
            b"read" => {}
            b"incr" => {
                let next = value + 1;
                let change = pb::Change {
                    key: b"n".to_vec(),
                    value: Some(next.to_be_bytes().to_vec().into()),
                };
                self.storage.commit(vec![change]).await?;
                self.value = Some(next);
            }
            at => {
                let at = u64::from_be_bytes(at.try_into().unwrap());
                self.storage.commit_with_alarm(Vec::new(), Some(at)).await?;
            }
        }
        Ok(self.value.unwrap().to_be_bytes().to_vec())
    }

    fn workflow(&self) -> Option<String> {
        self.workflow.then(|| OWNER.to_owned())
    }

    fn finished(&self) -> bool {
        self.finished
    }

    async fn alarm(&mut self, _at: u64) -> Result<(), Error> {
        if self.workflow {
            self.finished = self.name == format!("listed/{}", done());
            self.storage.commit_with_alarm(Vec::new(), None).await?;
            return Ok(());
        }
        // Counted before the commit, which a closed namespace refuses.
        self.alarms.lock().unwrap().push(self.name.clone());
        self.storage.commit_with_alarm(Vec::new(), None).await?;
        Ok(())
    }
}

/// A `bedrock-compute` process with no built-in kinds of its own: `run` serves `d1`. Durable Objects run as [`Objects`].
fn compute(
    ip: &'static str,
    alarms: Alarms,
    providers: Arc<bedrock_lib::crypto::RegionKeyProviders>,
) -> NodeHandle {
    let name = compute_name(ip);
    spawn(&name.clone(), ip, move || {
        bedrock_compute::run_with_workers(
            ComputeConfig {
                node: node(&compute_name(ip), ip),
                relays: addresses(&RELAYS),
                sockets: Default::default(),
                sibling_relays: BTreeMap::new(),
                workerd: None,
                compiled: None,
                crypto: bedrock_lib::crypto::CryptoConfig::from_providers(providers.clone()),
                analytics: None,
                tenant_resolver: None,
            },
            Arc::new(Objects(alarms.clone())),
        )
    })
}

fn volume(i: usize, ip: &'static str) -> NodeId {
    let name = format!("volume-{i}");
    spawn(&name.clone(), ip, move || {
        bedrock_volume::run(VolumeConfig {
            service: service(&name, ip, &[]),
            s3: None,
            sibling_relays: BTreeMap::new(),
            cache_mb: 64,
        })
    })
    .id()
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

fn writes() -> WriteApi {
    WriteApi {
        addresses: vec![format!("{API}:7002")],
        token: TOKEN.into(),
        tls: None,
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
    // Boxed, or the scenarios' futures overflow the test thread's stack.
    Box::pin(harness::until_some(
        what,
        within,
        Duration::from_millis(500),
        attempt,
    ))
    .await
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
    let request = pb::HttpRequest {
        method: "POST".into(),
        url: "/query".into(),
        body: body.to_string().into_bytes(),
        ..Default::default()
    };
    let request = pb::InvokeRequest {
        actor: Some(d1::actor(id)),
        payload: request.encode_to_vec(),
        owner: owner.into(),
        ..Default::default()
    };
    let reply = bedrock_compute::bindings::send(client, request)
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

/// Each volume disk's claim record of `actor`, on the node that joins a scenario later as well.
fn claims(disks: &Disks, actor: &pb::Actor) -> Vec<pb::ClaimRecord> {
    let key = store::claim_key(&store::Actor::new(actor).unwrap());
    (0..=VOLUMES.len())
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
    let request = public(method, path, key, body);
    let address = format!("{GATEWAY}:7080");
    let (status, body) = bedrock_lib::http::send(&address, None, request, Duration::from_secs(60))
        .await
        .ok()?;
    Some((status.as_u16(), serde_json::from_slice(&body).unwrap()))
}

fn public(method: &str, path: &str, key: &str, body: Json) -> hyper::Request<Full<Bytes>> {
    hyper::Request::builder()
        .method(method)
        .uri(format!("/client/v4/accounts/{path}"))
        .header("host", API_HOST)
        .header("authorization", format!("Bearer {key}"))
        .header("bedrock-owner", OTHER)
        .header("bedrock-owner", OWNER)
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap()
}

/// Sends `request`, which answers 200 with a ray ID that is on Compute's log line of its event at database `id`.
async fn assert_logged(request: hyper::Request<Full<Bytes>>, id: &str) {
    // `tracing` decides once per process whether a log line is wanted. For these, another test's thread, which logs
    // nothing, may have come first; earlier requests ran them here too, so this decides again for this thread.
    tracing::callsite::rebuild_interest_cache();
    let stream = tokio::net::TcpStream::connect(format!("{GATEWAY}:7080"));
    let io = hyper_util::rt::TokioIo::new(stream.await.unwrap());
    let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(connection);
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), 200);
    let ray = response.headers()[ray::HEADER].to_str().unwrap();
    let log = String::from_utf8(LOG.lock().unwrap().clone()).unwrap();
    let logged = |line: &str| {
        [ray, "bedrock_compute", id]
            .iter()
            .all(|s| line.contains(s))
    };
    assert!(log.lines().any(logged), "{ray} and {id} in {log}");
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
    api: NodeId,
    gateway: NodeId,
    hosts: BTreeMap<String, NodeHandle>,
    sim_provider: Arc<bedrock_lib::crypto::sim::SimKeyProvider>,
}

fn cluster(alarms: Alarms) -> Cluster {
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
    let write_api = spawn("api", API, || bedrock_api::run(api())).id();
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
    let volumes = VOLUMES
        .into_iter()
        .enumerate()
        .map(|(i, ip)| volume(i, ip))
        .collect();
    let gateway = spawn("gw", GATEWAY, || {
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
            api_host: Some(API_HOST.into()),
            api: vec![format!("{API}:7002")],
            write_token: Some(TOKEN.into()),
            sockets: Default::default(),
        })
    })
    .id();
    let (sim_provider, providers) = harness::sim_providers("eu");
    let hosts = COMPUTES
        .into_iter()
        .map(|ip| {
            (
                compute_name(ip),
                compute(ip, alarms.clone(), providers.clone()),
            )
        })
        .collect();
    Cluster {
        disks: disk_view,
        volumes,
        api: write_api,
        gateway,
        hosts,
        sim_provider,
    }
}

async fn atomicity() -> Vec<String> {
    let handle = Handle::current();
    let Cluster {
        disks: disk_view,
        volumes,
        hosts,
        sim_provider,
        ..
    } = cluster(Alarms::default());
    let topology = topology();
    let regions: Regions = BTreeMap::from([("eu".to_owned(), topology.clone())]);
    let id = ActorId::from_name(&regions, "eu", d1::NAMESPACE_ID, "orders")
        .unwrap()
        .to_string();
    let (killed_batch, held) = (
        thread_rng().gen_range(2..BATCHES - 2),
        thread_rng().gen_range(1..=VOLUMES.len()),
    );
    let record = d1::Database {
        version: d1::FORMAT_VERSION,
        owner: OWNER.into(),
        name: "orders".into(),
        created_at: 0,
    }
    .encode_to_vec();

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
            harness::provision_tenant_key_http(
                &format!("{API}:7002"),
                TOKEN,
                OWNER,
                "eu",
                &sim_provider,
            )
            .await;
            harness::provision_tenant_key_http(
                &format!("{API}:7002"),
                TOKEN,
                OTHER,
                "eu",
                &sim_provider,
            )
            .await;
            until("database record", Duration::from_secs(60), || {
                put(&record_at, record.clone(), "1")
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

            // A database answers 404 once its record is gone.
            until("delete", Duration::from_secs(60), || async {
                records::remove::<d1::Database>(&writes(), &id).await.ok()?;
                Some(())
            })
            .await;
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
    LOG.lock().unwrap().clear();
    // In the runtime, which seeds the filter's hash maps. `error` keeps the span of the ray ID, which is `bedrock_lib`'s.
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("error,bedrock_compute=debug")
        .with_writer(|| LOG.make_writer())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let Cluster {
        disks,
        hosts,
        sim_provider,
        ..
    } = cluster(Alarms::default());
    let held = thread_rng().gen_range(1..=VOLUMES.len());
    Handle::current()
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(Box::pin(delete_databases(disks, hosts, sim_provider, held)))
        .await
        .unwrap()
}

async fn delete_databases(
    disks: Arc<Disks>,
    hosts: BTreeMap<String, NodeHandle>,
    sim_provider: Arc<bedrock_lib::crypto::sim::SimKeyProvider>,
    held: usize,
) -> Vec<String> {
    let mut trace = vec![format!("kill once {held} slots hold the DELETE")];
    let minute = Duration::from_secs(60);
    let topology_at = topology_key("eu");
    until("topology write", minute, || {
        put(&topology_at, topology().encode_to_vec(), "1")
    })
    .await;
    harness::provision_tenant_key_http(&format!("{API}:7002"), TOKEN, OWNER, "eu", &sim_provider)
        .await;
    harness::provision_tenant_key_http(&format!("{API}:7002"), TOKEN, OTHER, "eu", &sim_provider)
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
        databases.push(create(&owner, name).await);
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
    assert_logged(public("POST", &query_users, &owner, select.clone()), users).await;

    // A purge in another owner's name deletes nothing.
    let purge = pb::InvokeRequest {
        actor: Some(d1::actor(users)),
        payload: d1::purge_event(0),
        owner: OTHER.into(),
        ..Default::default()
    };
    let refused = bedrock_compute::bindings::send(&client, purge)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);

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
    // Deleting a deleted actor again.
    assert_logged(public("DELETE", &delete_users, &owner, Json::Null), users).await;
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
    // So does a purge that another delete overtook.
    let purge = pb::InvokeRequest {
        actor: Some(d1::actor(orders)),
        payload: d1::purge_event(0),
        owner: OWNER.into(),
        ..Default::default()
    };
    let overtaken = bedrock_compute::bindings::send(&client, purge)
        .await
        .unwrap_err();
    assert_eq!(overtaken.code(), tonic::Code::NotFound);
    trace.push("an interrupted delete finished".to_owned());
    delete_a_queue(&client).await;
    list_instances(&client, &hosts).await;
    trace
}

/// A queue's delete takes the same way (#264): from the Gateway's public API to the host that holds its message.
async fn delete_a_queue(client: &Client) {
    let minute = Duration::from_secs(60);
    let all = [
        bedrock_gateway::queues::READ,
        bedrock_gateway::queues::WRITE,
    ];
    let key = api_key(OWNER, &all, auth::Status::Active).await;
    let root = format!("{OWNER}/queues");
    let id = until("queue create", minute, || async {
        let body = json!({ "queue_name": "jobs" });
        let (status, created) = call("POST", &root, &key, body).await?;
        (status == 200).then(|| created["result"]["queue_id"].as_str().unwrap().to_owned())
    })
    .await;
    let message = queue::Message {
        id: "1".into(),
        content_type: queue::ContentType::Text as i32,
        delay_s: None,
        body: b"kept until the delete".to_vec(),
    };
    let send = queue::Request {
        op: Some(queue::Op::Send(queue::Send {
            owner: OWNER.into(),
            messages: vec![message],
        })),
    }
    .encode_to_vec();
    until("a send", minute, || async {
        bedrock_compute::bindings::call(client, queue::actor(&id), send.clone())
            .await
            .ok()
    })
    .await;

    let path = format!("{root}/{id}");
    until("the queue's delete", minute, || async {
        let (status, _) = call("DELETE", &path, &key, Json::Null).await?;
        (status == 200).then_some(())
    })
    .await;
    let gone = bedrock_compute::bindings::call(client, queue::actor(&id), send.clone()).await;
    assert_eq!(gone.unwrap_err().code(), tonic::Code::NotFound);
    // The Gateway's replica may still have the record.
    until("the queue to be gone", minute, || async {
        let (status, _) = call("GET", &path, &key, Json::Null).await?;
        (status == 404).then_some(())
    })
    .await;
}

/// A workflow's instances are listed from its index actor (#294), which survives its hosts and answers only the owner.
async fn list_instances(client: &Client, hosts: &BTreeMap<String, NodeHandle>) {
    let minute = Duration::from_secs(60);
    let record = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: "worker".into(),
        class: "Flow".into(),
        kind: Kind::Workflow as i32,
        owner: OWNER.into(),
        region: "eu".into(),
    };
    let at = actor_ns_key("listed");
    until("the workflow's record", minute, || {
        put(&at, record.encode_to_vec(), "1")
    })
    .await;
    let regions = BTreeMap::from([("eu".to_owned(), topology())]);
    let index = index::actor(&regions, "eu", "listed").unwrap();
    let request = |owner: &str, op| index::Request {
        owner: owner.into(),
        revision: 0,
        op: Some(op),
    };
    let add = |owner: &str, id: &str, created_ms, age: Duration| {
        let instance = Some(index::Entry {
            id: id.into(),
            created_ms,
        });
        let sent_ms = bedrock_lib::wall_ms() - age.as_millis() as u64;
        let op = index::Op::Add(index::Add { instance, sent_ms });
        request(owner, op).encode_to_vec()
    };
    for (id, created_ms) in [("first", 1), ("second", 2), ("third", 3), ("second", 2)] {
        until("an add", minute, || async {
            let add = add(OWNER, id, created_ms, Duration::ZERO);
            bedrock_compute::bindings::call(client, index.clone(), add)
                .await
                .ok()
        })
        .await;
    }
    for refused in [
        add(OTHER, "theirs", 4, Duration::ZERO),
        add(OWNER, "late", 4, index::ADD_LIMIT * 2),
    ] {
        let answer = bedrock_compute::bindings::call(client, index.clone(), refused).await;
        assert_eq!(answer.unwrap_err().code(), tonic::Code::FailedPrecondition);
    }
    let remove = request(OWNER, index::Op::Remove("third".into())).encode_to_vec();
    until("a remove", minute, || async {
        bedrock_compute::bindings::call(client, index.clone(), remove.clone())
            .await
            .ok()
    })
    .await;
    // Not `restart`, which may bind again before the old process has let go of its port.
    for host in hosts.values() {
        Handle::current().kill(host.id());
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    for host in hosts.values() {
        Handle::current().restart(host.id());
    }

    let all = [bedrock_gateway::workflows::READ];
    let key = api_key(OWNER, &all, auth::Status::Active).await;
    let writer = api_key(
        OWNER,
        &[bedrock_gateway::workflows::WRITE],
        auth::Status::Active,
    )
    .await;
    let path = format!("{OWNER}/workflows/listed/instances?per_page=1");
    let page = |path: String, key: String| async move {
        until("a page of instances", minute, || async {
            let (status, body) = call("GET", &path, &key, Json::Null).await?;
            (status == 200).then_some(body)
        })
        .await
    };
    let first = page(path.clone(), key.clone()).await;
    assert_eq!(first["result"][0]["id"], "first", "{first}");
    let cursor = first["result_info"]["cursor"].as_str().unwrap();
    let second = page(format!("{path}&cursor={cursor}"), key.clone()).await;
    assert_eq!(second["result"][0]["id"], "second", "{second}");
    assert_eq!(second["result_info"]["cursor"], Json::Null, "{second}");
    let theirs = format!("{OTHER}/workflows/listed/instances");
    let both = [
        bedrock_gateway::workflows::READ,
        bedrock_gateway::workflows::WRITE,
    ];
    let other = api_key(OTHER, &both, auth::Status::Active).await;
    for (method, route, body) in [
        ("GET", "", Json::Null),
        ("GET", "/first", Json::Null),
        ("POST", "", json!({})),
        ("PATCH", "/first/status", json!({ "status": "terminate" })),
        ("POST", "/first/events/x", json!(1)),
    ] {
        let path = format!("{theirs}{route}");
        // A new key is refused until the Gateway has it.
        let (status, body) = until("another tenant's answer", minute, || async {
            let answer = call(method, &path, &other, body.clone()).await?;
            (!matches!(answer.0, 401 | 503)).then_some(answer)
        })
        .await;
        assert_eq!(status, 404, "{method} {route}: {body}");
    }

    // The routes that reach an instance.
    let own = api_key(OWNER, &both, auth::Status::Active).await;
    let root = format!("{OWNER}/workflows/listed/instances");
    let send = async |method: &str, route: &str, body: Json| {
        let path = format!("{root}{route}");
        until("an instance's answer", minute, || async {
            let answer = call(method, &path, &own, body.clone()).await?;
            (!matches!(answer.0, 401 | 503)).then_some(answer)
        })
        .await
    };
    let make = json!({ "instance_id": "made", "params": { "a": 1 } });
    let (status, body) = send("POST", "", make.clone()).await;
    assert_eq!(
        (status, &body["result"]["id"]),
        (200, &json!("made")),
        "{body}"
    );
    assert_eq!(send("POST", "", make).await.0, 409, "a taken ID");
    let short = json!({ "retention": { "success_retention": 1 } });
    assert_eq!(send("POST", "", short).await.0, 400, "a bad retention");
    assert_eq!(send("GET", "/unknown", Json::Null).await.0, 404);
    let (status, body) = send("GET", "/made", Json::Null).await;
    assert_eq!(
        (status, &body["result"]["status"]),
        (200, &json!("queued")),
        "{body}"
    );
    assert_eq!(send("POST", "/made/events/x", json!([1])).await.0, 200);
    let terminate = json!({ "status": "terminate" });
    assert_eq!(
        send("PATCH", "/made/status", terminate.clone()).await.0,
        200
    );
    let (_, body) = send("GET", "/made", Json::Null).await;
    assert_eq!(body["result"]["status"], "terminated", "{body}");
    assert_eq!(
        send("PATCH", "/made/status", terminate).await.0,
        409,
        "ended"
    );

    // Its actor is deleted: its owner learns the ID is taken, no one else, and a wake left over ends.
    let gone = json!({ "instance_id": "done" });
    assert_eq!(send("POST", "", gone.clone()).await.0, 200);
    until("the instance deleted", minute, || async {
        let (status, _) = call("GET", &format!("{root}/done"), &own, Json::Null).await?;
        (status == 404).then_some(())
    })
    .await;
    assert_eq!(
        send("POST", "", gone).await.0,
        409,
        "a deleted instance's ID"
    );
    let actor = pb::Actor {
        namespace: "listed".into(),
        id: done(),
        kind: Kind::Workflow as i32,
    };
    let wake = pb::InvokeRequest {
        actor: Some(actor.clone()),
        alarm_ms: Some(1),
        ..Default::default()
    };
    until("a left-over wake", minute, || async {
        bedrock_compute::bindings::send(client, wake.clone())
            .await
            .ok()
    })
    .await;
    let foreign = pb::InvokeRequest {
        actor: Some(actor),
        owner: OTHER.into(),
        rpc: bedrock_lib::workflow::RPC.into(),
        payload: br#"{"call":"status"}"#.to_vec(),
        ..Default::default()
    };
    let refused = bedrock_compute::bindings::send(client, foreign)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unimplemented, "{refused}");
    let (status, _) = call("GET", &path, &writer, Json::Null).await.unwrap();
    assert_eq!(status, 403, "a key without workflows:read");
}

/// Creates `owner`'s database `name` through the public API, with one table and one row.
async fn create(owner: &str, name: &str) -> String {
    let root = format!("{OWNER}/d1/database");
    // Every key is refused until the Gateway has proven its copy current.
    let id = until("create", Duration::from_secs(240), || async {
        let created = call("POST", &root, owner, json!({ "name": name })).await?;
        (created.0 == 200).then(|| created.1["result"]["uuid"].as_str().unwrap().to_owned())
    })
    .await;
    let schema = json!({"sql": "CREATE TABLE IF NOT EXISTS t (x); INSERT INTO t VALUES (1)"});
    let path = format!("{root}/{id}/query");
    // 404 until the replicas have the record.
    until("schema", Duration::from_secs(120), || async {
        let ran = call("POST", &path, owner, schema.clone()).await?;
        (ran.0 == 200).then_some(())
    })
    .await;
    id
}

fn cut(a: NodeId, b: NodeId) {
    NetSim::current().clog_link(a, b);
    NetSim::current().clog_link(b, a);
}

fn mend(a: NodeId, b: NodeId) {
    NetSim::current().unclog_link(a, b);
    NetSim::current().unclog_link(b, a);
}

async fn partway() -> Vec<String> {
    let cluster = cluster(Alarms::default());
    Handle::current()
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(Box::pin(stop_deletes(cluster)))
        .await
        .unwrap()
}

/// Stops a delete between each two of its steps.
async fn stop_deletes(cluster: Cluster) -> Vec<String> {
    let Cluster {
        disks,
        api,
        gateway,
        hosts,
        sim_provider,
        ..
    } = cluster;
    let mut trace = Vec::new();
    let minute = Duration::from_secs(60);
    let topology_at = topology_key("eu");
    until("topology write", minute, || {
        put(&topology_at, topology().encode_to_vec(), "1")
    })
    .await;
    harness::provision_tenant_key_http(&format!("{API}:7002"), TOKEN, OWNER, "eu", &sim_provider)
        .await;
    harness::provision_tenant_key_http(&format!("{API}:7002"), TOKEN, OTHER, "eu", &sim_provider)
        .await;
    let client = client();
    let owner = api_key(OWNER, &[READ, WRITE], auth::Status::Active).await;
    let path = |id: &str| format!("{OWNER}/d1/database/{id}");
    // The record stays until two slots hold the tombstone, so an owner can always name what is not yet deleted.
    let kept = |id: String| {
        let (client, disks) = (&client, &disks);
        async move {
            let (record, _) = until("the record read", minute, || async {
                d1::read(client, &id, 0).await.ok()
            })
            .await;
            assert!(
                record.is_some() || tombstones(disks, &id) >= 2,
                "no record, {} tombstones",
                tombstones(disks, &id)
            );
            record.is_some()
        }
    };
    let delete = |id: &str| {
        let (path, key) = (path(id), owner.clone());
        tokio::spawn(async move { call("DELETE", &path, &key, Json::Null).await })
    };

    // Stopped before the actor is deleted: no host is reached.
    let id = create(&owner, "unreached").await;
    for host in hosts.values() {
        cut(gateway, host.id());
    }
    let answer = delete(&id).await.unwrap();
    assert!(answer.as_ref().is_none_or(|a| a.0 == 503), "{answer:?}");
    assert!(kept(id.clone()).await, "the record went before the actor");
    assert_eq!(tombstones(&disks, &id), 0);
    for host in hosts.values() {
        mend(gateway, host.id());
    }
    until("the repeated delete", minute, || async {
        (delete(&id).await.unwrap()?.0 == 200).then_some(())
    })
    .await;
    until("the record removed", minute, || async {
        (!kept(id.clone()).await).then_some(())
    })
    .await;
    trace.push("finished after no host was reached".to_owned());

    // Stopped after: the record cannot be removed, so the database stays listed, though its data is gone.
    let id = create(&owner, "unremoved").await;
    cut(gateway, api);
    let answer = delete(&id).await.unwrap();
    assert!(answer.as_ref().is_none_or(|a| a.0 == 503), "{answer:?}");
    assert!(tombstones(&disks, &id) >= 2);
    assert_gone(&client, &id, &owner).await;
    assert!(kept(id.clone()).await);
    mend(gateway, api);
    until("the repeated delete", minute, || async {
        (delete(&id).await.unwrap()?.0 == 200).then_some(())
    })
    .await;
    // The client's replica may show the removal later than the answer.
    until("the record removed", minute, || async {
        (!kept(id.clone()).await).then_some(())
    })
    .await;
    trace.push("finished after the record could not be removed".to_owned());

    // The Gateway dies between the two.
    let id = create(&owner, "killed").await;
    cut(gateway, api);
    let in_flight = delete(&id);
    let poll = Duration::from_micros(100);
    harness::until_some("the tombstones", minute, poll, || async {
        (tombstones(&disks, &id) >= 2).then_some(())
    })
    .await;
    Handle::current().kill(gateway);
    assert!(in_flight.await.unwrap().is_none_or(|a| a.0 != 200));
    mend(gateway, api);
    Handle::current().restart(gateway);
    assert!(kept(id.clone()).await);
    until(
        "the delete after the restart",
        Duration::from_secs(240),
        || async { (delete(&id).await.unwrap()?.0 == 200).then_some(()) },
    )
    .await;
    until("the record removed", minute, || async {
        (!kept(id.clone()).await).then_some(())
    })
    .await;
    trace.push("finished after the Gateway died".to_owned());
    trace
}

/// The cell of the second region: relays, a Quicksilver owner, a volume node, a Gateway and a Compute host.
const FAR: (&str, &str, &str) = ("us", "iad1", "us-1a");
const FAR_RELAYS: [&str; 3] = ["10.0.9.61", "10.0.9.62", "10.0.9.63"];
const FAR_QUICKSILVER: &str = "10.0.9.64";
const FAR_VOLUME: &str = "10.0.9.65";
const FAR_GATEWAY: &str = "10.0.9.66";
const FAR_COMPUTE: &str = "10.0.9.67";

/// Starts the second region's cell and returns its volume node and Compute host. No object is placed there.
fn far_cell(alarms: Alarms) -> (NodeId, NodeId) {
    fn far(mut node: NodeConfig) -> NodeConfig {
        node.location.region = FAR.0.into();
        node.location.dc = FAR.1.into();
        node.location.cell = FAR.2.into();
        node
    }
    fn far_service(name: &str, ip: &str, datasets: &[&str]) -> ServiceConfig {
        let mut config = harness::service(name, ip, FAR.2, &FAR_RELAYS, API, datasets);
        config.node = far(config.node);
        config
    }
    for ip in FAR_RELAYS {
        spawn(&format!("relay-{ip}"), ip, move || {
            let grace = Duration::from_secs(20);
            let mut config = harness::cell_relay(ip, FAR.2, &[API], &FAR_RELAYS, TOKEN, grace);
            config.node = far(config.node);
            let membership = config.membership.as_mut().unwrap();
            membership.replicas.insert(VOLUME.into(), 1);
            bedrock_relay::run(config)
        });
    }
    spawn("qs-far", FAR_QUICKSILVER, || {
        bedrock_quicksilver::run(far_service("qs-far", FAR_QUICKSILVER, &["quicksilver"]))
    });
    spawn("gw-far", FAR_GATEWAY, || {
        bedrock_gateway::run(GatewayConfig {
            node: far(node("gw-far", FAR_GATEWAY)),
            relays: addresses(&FAR_RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            rate_limits: Vec::new(),
            public_listen: format!("{FAR_GATEWAY}:7080").parse().unwrap(),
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
    let volume = spawn("volume-far", FAR_VOLUME, || {
        bedrock_volume::run(VolumeConfig {
            service: far_service("volume-far", FAR_VOLUME, &[]),
            s3: None,
            sibling_relays: BTreeMap::new(),
            cache_mb: 64,
        })
    });
    let (_, far_providers) = harness::sim_providers(FAR.0);
    let compute = spawn("compute-far", FAR_COMPUTE, move || {
        bedrock_compute::run_with_workers(
            ComputeConfig {
                node: far(node("compute-far", FAR_COMPUTE)),
                relays: addresses(&FAR_RELAYS),
                sockets: Default::default(),
                sibling_relays: BTreeMap::new(),
                workerd: None,
                compiled: None,
                crypto: bedrock_lib::crypto::CryptoConfig::from_providers(far_providers.clone()),
                analytics: None,
                tenant_resolver: None,
            },
            Arc::new(Objects(alarms.clone())),
        )
    });
    (volume.id(), compute.id())
}

/// Whether the volume node `name` holds the mark of `namespace`.
fn marked(disks: &Disks, name: &str, namespace: &str) -> bool {
    let disk = disks.get(format!("/data/{name}").as_ref(), "volume");
    disk.is_some_and(|disk| {
        let mark = disk.get(format!("m/closed/{namespace}").as_bytes());
        mark.unwrap().is_some()
    })
}

const OBJECTS: [&str; 3] = ["awake", "asleep", "alarmed"];

fn object(namespace: &str, name: &str) -> pb::Actor {
    let regions: Regions = BTreeMap::from([("eu".to_owned(), topology())]);
    let id = ActorId::from_name(&regions, "eu", namespace, name).unwrap();
    pb::Actor {
        namespace: namespace.into(),
        id: id.to_string(),
        kind: Kind::Do as i32,
    }
}

/// The counter an object answered, or `None` if the event failed or took longer than 5 s.
async fn event(client: &Client, actor: &pb::Actor, payload: &[u8]) -> Option<u64> {
    let sent = bedrock_compute::bindings::call(client, actor.clone(), payload.to_vec()).boxed();
    let answer = tokio::time::timeout(Duration::from_secs(5), sent).await;
    let answer = answer.ok()?.ok()?;
    Some(u64::from_be_bytes(answer.try_into().unwrap()))
}

/// Reads `actor` every 20 ms, which keeps it awake although it writes nothing, until aborted. Also returns when the last
/// read that it answered was sent.
fn keep_reading(client: &Arc<Client>, actor: pb::Actor) -> (JoinHandle<()>, Arc<Mutex<Instant>>) {
    let answered = Arc::new(Mutex::new(bedrock_lib::monotonic_now()));
    let (client, last) = (client.clone(), answered.clone());
    let reads = tokio::spawn(async move {
        loop {
            let sent = bedrock_lib::monotonic_now();
            if event(&client, &actor, b"read").await.is_some() {
                *last.lock().unwrap() = sent;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    (reads, answered)
}

async fn delete_namespace(key: &str, namespace: &str) -> Option<u16> {
    let path = format!("{OWNER}/workers/durable_objects/namespaces/{namespace}");
    call("DELETE", &path, key, Json::Null).await.map(|a| a.0)
}

/// Asserts for a while that no object of `namespace` answers, one never used included.
async fn assert_erased(client: &Client, namespace: &str) {
    for round in 0..5 {
        for name in OBJECTS.into_iter().chain(["unseen"]) {
            for payload in [&b"read"[..], b"incr"] {
                let answer = event(client, &object(namespace, name), payload).await;
                assert_eq!(answer, None, "{namespace}/{name} in round {round}");
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn namespace_deletion() -> Vec<String> {
    let alarms = Alarms::default();
    let cluster = cluster(alarms.clone());
    let far = far_cell(alarms.clone());
    Handle::current()
        .create_node()
        .name("worker")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(Box::pin(delete_namespaces(cluster, far, alarms)))
        .await
        .unwrap()
}

async fn delete_namespaces(
    cluster: Cluster,
    (far_volume, far_compute): (NodeId, NodeId),
    alarms: Alarms,
) -> Vec<String> {
    let Cluster {
        disks,
        mut volumes,
        api,
        gateway,
        hosts,
        sim_provider,
    } = cluster;
    let minute = Duration::from_secs(60);
    let mut trace = Vec::new();
    let topology_at = topology_key("eu");
    until("topology write", minute, || {
        put(&topology_at, topology().encode_to_vec(), "1")
    })
    .await;
    harness::provision_tenant_key_http(&format!("{API}:7002"), TOKEN, OWNER, "eu", &sim_provider)
        .await;
    harness::provision_tenant_key_http(&format!("{API}:7002"), TOKEN, OTHER, "eu", &sim_provider)
        .await;
    let far_gateways = rpb::Gateways {
        members: vec![rpb::Member {
            node_id: "gw-far".into(),
            cell: FAR.2.into(),
            address: format!("{FAR_GATEWAY}:7000"),
            ..Default::default()
        }],
    };
    let far_topology = Topology {
        region: FAR.0.into(),
        dcs: vec![Dc {
            name: FAR.1.into(),
            cells: vec![FAR.2.into()],
        }],
        ..topology()
    };
    for (key, value) in [
        (gateways_key(FAR.0, FAR.1), far_gateways.encode_to_vec()),
        (topology_key(FAR.0), far_topology.encode_to_vec()),
    ] {
        until("the second region", minute, || {
            put(&key, value.clone(), "1")
        })
        .await;
    }
    let client = Arc::new(client());
    let owner = api_key(OWNER, &[namespaces::WRITE], auth::Status::Active).await;
    let d1_only = api_key(OWNER, &[READ, WRITE], auth::Status::Active).await;
    let other = api_key(OTHER, &[namespaces::WRITE], auth::Status::Active).await;
    let record = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: "worker".into(),
        class: "Object".into(),
        kind: Kind::Do as i32,
        owner: OWNER.into(),
        region: String::new(),
    };
    // A Workflow's namespace. Written first, so that every replica has it by the time its delete is refused.
    let flows = ActorNamespace {
        kind: Kind::Workflow as i32,
        region: "eu".into(),
        ..record.clone()
    };
    let key = actor_ns_key("flows");
    let flows_at = until("a Workflow's record", minute, || {
        put(&key, flows.encode_to_vec(), "1")
    })
    .await;
    let namespaces = ["doomed", "kept", "unremoved", "unanswered", "moved"];
    for namespace in namespaces {
        let key = actor_ns_key(namespace);
        until("a namespace record", minute, || {
            put(&key, record.encode_to_vec(), "1")
        })
        .await;
        for name in OBJECTS {
            let actor = object(namespace, name);
            until("an object", Duration::from_secs(240), || {
                event(&client, &actor, b"incr")
            })
            .await;
        }
    }
    let listed = |namespace: &'static str| {
        let client = &client;
        async move {
            let read = || async { ActorNamespace::read(client, namespace, 0).await.ok() };
            until("a namespace record", minute, read).await.0.is_some()
        }
    };

    // Every key is refused until the Gateway has proven its copy current.
    for (key, status) in [(&other, 404), (&d1_only, 403)] {
        // `other` names its own account, where the namespace answers like one that does not exist.
        let account = if status == 404 { OTHER } else { OWNER };
        let path = format!("{account}/workers/durable_objects/namespaces/doomed");
        until("a refusal", Duration::from_secs(240), || async {
            let answer = call("DELETE", &path, key, Json::Null).await?;
            assert_ne!(answer.0, 200);
            (answer.0 == status).then_some(())
        })
        .await;
    }
    let status = until("an answer", minute, || delete_namespace(&owner, "absent")).await;
    assert_eq!(status, 404);
    let status = until("an answer", minute, || delete_namespace(&owner, "flows")).await;
    assert_eq!(status, 404);
    assert!(listed("flows").await);
    trace.push("refused other keys".to_owned());

    // The host checks the owner, the kind and the record's kind itself.
    for (namespace, tenant, kind) in [
        ("kept", OTHER, Kind::Do),
        ("kept", OWNER, Kind::D1),
        ("flows", OWNER, Kind::Do),
    ] {
        let request = pb::InvokeRequest {
            actor: Some(pb::Actor {
                kind: kind as i32,
                ..object(namespace, "awake")
            }),
            owner: tenant.into(),
            close: Some(flows_at),
            ..Default::default()
        };
        let code = until("the host's refusal", minute, || async {
            let address = format!("http://{}:7000", COMPUTES[0]);
            let connected = pb::actors_client::ActorsClient::connect(address).await;
            let reply = connected.ok()?.invoke(request.clone()).await.ok()?;
            let code = reply.into_inner().code;
            (code != tonic::Code::Unavailable as i32).then_some(code)
        })
        .await;
        assert_eq!(
            code,
            tonic::Code::NotFound as i32,
            "{namespace} {tenant} {kind:?}"
        );
    }
    for namespace in ["kept", "flows"] {
        assert!((0..VOLUMES.len()).all(|i| !marked(&disks, &format!("volume-{i}"), namespace)));
    }

    // One object of each namespace sleeps, one has an alarm after the delete, and one is awake and only read.
    let at = bedrock_lib::wall_ms() + 120_000;
    let at_bytes = at.to_be_bytes();
    for namespace in ["doomed", "kept"] {
        let actor = object(namespace, "alarmed");
        until("an alarm", minute, || event(&client, &actor, &at_bytes)).await;
    }
    let awake = object("doomed", "awake");
    let (reads, answered) = keep_reading(&client, awake.clone());
    tokio::time::sleep(Duration::from_secs(20)).await;
    let holder = claims(&disks, &awake).into_iter().max_by_key(|c| c.epoch);
    let holder = holder.unwrap().holder.unwrap().host;
    let reading = answered.lock().unwrap().elapsed();
    assert!(reading < Duration::from_secs(1), "not awake: {reading:?}");
    let holder = hosts[&holder].id();
    for volume in &volumes {
        NetSim::current().clog_link(*volume, holder);
    }
    tokio::time::sleep(Duration::from_millis(thread_rng().gen_range(0..1000))).await;
    until("the delete", Duration::from_secs(100), || async {
        (delete_namespace(&owner, "doomed").await? == 200).then_some(())
    })
    .await;
    let confirmed = bedrock_lib::monotonic_now();
    assert!(marked(&disks, "volume-far", "doomed"));
    assert!(bedrock_lib::wall_ms() < at, "too late to check the alarm");
    assert_erased(&client, "doomed").await;
    for volume in &volumes {
        NetSim::current().unclog_link(*volume, holder);
    }
    assert_erased(&client, "doomed").await;
    reads.abort();
    let last = *answered.lock().unwrap();
    assert!(
        last < confirmed,
        "an awake object answered after the delete"
    );
    until("the record removed", minute, || async {
        (!listed("doomed").await).then_some(())
    })
    .await;
    until("a repeated delete's 404", minute, || async {
        (delete_namespace(&owner, "doomed").await? == 404).then_some(())
    })
    .await;
    let kept = object("kept", "alarmed");
    let ran = format!("kept/{}", kept.id);
    until("the kept alarm", Duration::from_secs(180), || async {
        alarms.lock().unwrap().contains(&ran).then_some(())
    })
    .await;
    tokio::time::sleep(minute).await;
    let alarms = alarms.lock().unwrap().clone();
    assert!(alarms.iter().all(|a| *a == ran), "{alarms:?}");
    for name in OBJECTS {
        let actor = object("kept", name);
        let read = until("a kept object", minute, || event(&client, &actor, b"read")).await;
        assert_eq!(read, 1, "kept/{name}");
    }
    trace.push("deleted".to_owned());

    // The record cannot be removed: the delete is not confirmed, but no object answers, and repeating it finishes it. One
    // object is awake and keeps its lease, so only the heartbeat replies stop it.
    let (reads, answered) = keep_reading(&client, object("unremoved", "awake"));
    tokio::time::sleep(Duration::from_secs(20)).await;
    let reading = answered.lock().unwrap().elapsed();
    assert!(reading < Duration::from_secs(1), "not awake: {reading:?}");
    cut(gateway, api);
    let status = delete_namespace(&owner, "unremoved").await;
    assert!(status.is_none_or(|s| s == 503), "{status:?}");
    let stopped = bedrock_lib::monotonic_now();
    assert!(listed("unremoved").await);
    assert_erased(&client, "unremoved").await;
    reads.abort();
    let last = *answered.lock().unwrap();
    assert!(
        last < stopped,
        "an awake object answered after its namespace was closed"
    );
    mend(gateway, api);
    until("the repeated delete", minute, || async {
        (delete_namespace(&owner, "unremoved").await? == 200).then_some(())
    })
    .await;
    trace.push("finished after the record could not be removed".to_owned());

    // One volume node of the other region does not answer: the delete is not confirmed, and repeating it finishes it.
    cut(far_volume, far_compute);
    let status = delete_namespace(&owner, "unanswered").await;
    assert_eq!(status, Some(503));
    assert!(!marked(&disks, "volume-far", "unanswered"));
    assert!(listed("unanswered").await);
    assert_erased(&client, "unanswered").await;
    mend(far_volume, far_compute);
    until("the repeated delete", Duration::from_secs(120), || async {
        (delete_namespace(&owner, "unanswered").await? == 200).then_some(())
    })
    .await;
    assert!(marked(&disks, "volume-far", "unanswered"));
    trace.push("finished after a volume node did not answer".to_owned());

    // A node joins during the delete and takes ranges over, then another starts again with an empty disk.
    let deleting = tokio::spawn(async move {
        until("the delete", Duration::from_secs(120), || async {
            (delete_namespace(&owner, "moved").await? == 200).then_some(())
        })
        .await;
    });
    tokio::time::sleep(Duration::from_millis(thread_rng().gen_range(0..6000))).await;
    volumes.push(volume(VOLUMES.len(), "10.0.9.34"));
    deleting.await.unwrap();
    assert_erased(&client, "moved").await;
    let wiped = VOLUMES.len() - 1;
    Handle::current().kill(volumes[wiped]);
    disks.wipe(format!("/data/volume-{wiped}").as_ref());
    Handle::current().restart(volumes[wiped]);
    for i in [wiped, VOLUMES.len()] {
        until("the marks copied", Duration::from_secs(240), || async {
            let name = format!("volume-{i}");
            ["doomed", "unremoved", "unanswered", "moved"]
                .iter()
                .all(|n| marked(&disks, &name, n))
                .then_some(())
        })
        .await;
    }
    assert_erased(&client, "moved").await;
    let actor = object("kept", "awake");
    let counted = until("a kept object", minute, || event(&client, &actor, b"incr")).await;
    assert!(counted >= 2);
    until("only tombstones", minute, || async {
        let objects = ["doomed", "unremoved", "unanswered", "moved"]
            .into_iter()
            .flat_map(|namespace| OBJECTS.map(|name| object(namespace, name)));
        objects
            .flat_map(|actor| claims(&disks, &actor))
            .all(|c| c.deleted.is_some())
            .then_some(())
    })
    .await;
    trace.push("moved ranges stay closed".to_owned());
    trace
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run<F: Future<Output = Vec<String>> + 'static>(seed: u64, scenario: fn() -> F) -> Vec<String> {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || {
            let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(900));
            runtime.block_on(Box::pin(scenario()))
        })
        .unwrap()
        .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_D1_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test d1 -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

/// Seed 14: a slot took the claim after the writer's first append, and was dropped (#217).
fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_D1_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3, 14])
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
fn a_delete_stopped_between_its_steps_is_finished_and_seeds_replay() {
    replay(partway);
}

#[test]
fn a_deleted_namespace_runs_nothing_again_and_seeds_replay() {
    replay(namespace_deletion);
}
