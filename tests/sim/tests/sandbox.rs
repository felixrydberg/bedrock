//! #118 / S-10: customer code through the sandbox executor on the actor host, against three `bedrock-volume` slots.
//!
//! - A Durable Object's SQL ops commit before its answer leaves: killing its host mid-request loses no acknowledged
//!   write, and a new host wakes it from the slots.
//! - Concurrent events on one object never interleave inside a storage transaction.
//! - A stateless Worker request runs the same bundle through the same adapter and wakes no actor.
//! - An alarm handler that sets its own time again is not cleared after it.
//! - A Durable Object's failed KV binding write is an exception: caught, the event answers; uncaught, only that event
//!   fails. Either way its storage writes stay (#191 / S-24).
//! - An object answers only deployments of its namespace's owner, though nothing checked them when they were deployed,
//!   and starts only over such a deployment (#206).
//! - An awake object restarts on a newly active deployment between two events, under the same claim: no event runs on
//!   the old bundle after it, no acknowledged write is lost, and nothing runs while the new one cannot start (#189).
//! - A workflow instance's calls commit beside its running step: a pause lets it finish, a restart or end stops it, and
//!   an accepted event outlives the host (#281). A host that stops normally answers or redirects each call, loses none it
//!   accepted, and releases the instance.
//! - A seed replays its trace.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::volume::{Host, Slot};
use bedrock_compute::bindings::KvOp;
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, RustExecutor};
use bedrock_compute::sandbox::test::TestSandbox;
use bedrock_compute::sandbox::{
    Call, HostChannel, HostOp, HostReply, SandboxExecutor, Services, Statement, Target,
};
use bedrock_lib::actors::{ActorNamespace, Kind};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::Hash;
use bedrock_lib::deploy::{Binding, Deployment, Limit, Limits, Settings};
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::sim::{Access, Fault, Fingerprint, SimEngine};
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume::volume_server::VolumeServer;
use bedrock_lib::volume::{self as pb};
use bedrock_lib::workflow::index;
use bedrock_volume::serve::Service;
use bedrock_volume::store::Store;
use futures_util::FutureExt;
use madsim::net::NetSim;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use prost::bytes::Bytes;
use serde_json::json;
use tokio::time::sleep;

const SLOT_IPS: [&str; 3] = ["10.0.1.1", "10.0.1.2", "10.0.1.3"];
const CELLS: [&str; 3] = ["cell-1", "cell-2", "cell-3"];
const BUNDLE: &[u8] = b"counter";
/// The bundle of deployment `new`, with the same code.
const NEW: &[u8] = b"new";

fn object() -> pb::Actor {
    pb::Actor {
        namespace: "ns".into(),
        id: format!("eu_{}a", "b".repeat(25)),
        kind: Kind::Do as i32,
    }
}

fn slot_node(i: usize, engine: Arc<dyn StorageEngine>) -> NodeHandle {
    let name = format!("volume-{i}");
    Handle::current()
        .create_node()
        .name(&name)
        .ip(SLOT_IPS[i].parse().unwrap())
        .init(move || {
            let (engine, name) = (engine.clone(), name.clone());
            async move {
                let store = Arc::new(Store::new(engine));
                let service = Service::new(&Admin::new(), store, &name, CELLS[i], "dc1").unwrap();
                let owner = Owner {
                    node: name,
                    state: State::Ready,
                };
                *service.directory.write().unwrap() = BTreeMap::from([(0, vec![owner])]);
                tonic::transport::Server::builder()
                    .add_service(VolumeServer::new(service))
                    .serve(format!("{}:7000", SLOT_IPS[i]).parse().unwrap())
                    .await
                    .unwrap();
            }
        })
        .build()
}

/// Every actor's slots are the three slot nodes.
struct Fixed;

#[async_trait]
impl Placement for Fixed {
    async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        let slots = std::array::from_fn(|i| Slot {
            cell: CELLS[i].into(),
            address: format!("{}:7000", SLOT_IPS[i]),
            identity: tls::Identity {
                service: "volume".into(),
                cell: CELLS[i].into(),
                node_id: format!("volume-{i}"),
                host: SLOT_IPS[i].into(),
            },
        });
        Ok((slots, 0))
    }
}

/// Every Worker's active deployment is `d`, the `counter` bundle, until another is activated. Each is bound to namespace
/// `ns` of `tenant`, which runs class `Counter` of Worker `w`. Worker `intruder` is of tenant `other`; `lost` is
/// `tenant`'s namespace that names it. Calls go to the host and are counted.
#[derive(Default)]
struct Platform {
    host: OnceLock<ActorHost>,
    calls: AtomicUsize,
    /// The deployments activated after `d`, one revision each. `unreadable` fails the read, and `broken` has no bundle
    /// that starts. `brief` is `new` with a wall time of 2 s.
    activated: Mutex<Vec<&'static str>>,
    /// Quicksilver answers with the oldest revision the read allows.
    stale: AtomicBool,
    index: Arc<Index>,
    /// No deployment of its Worker can be read.
    broken: bool,
    /// Pauses the host for longer than an add may take, at the next read of a broken Worker.
    pause: Arc<AtomicBool>,
}

/// A workflow's index, shared by the hosts: what reached it, and nothing while `down`.
#[derive(Default)]
struct Index {
    down: AtomicBool,
    log: Mutex<Vec<String>>,
    /// The oldest an add was on arrival, in ms.
    oldest: AtomicU64,
    /// Takes removes and no add.
    refuses: AtomicBool,
}

impl Index {
    fn has(&self, entry: &str) -> bool {
        self.log.lock().unwrap().iter().any(|e| e == entry)
    }
}

impl Platform {
    fn activate(&self, id: &'static str) {
        self.activated.lock().unwrap().push(id);
    }
}

/// Namespaces a Durable Object binding must not reach, bound under their own names: two built-in actors' without a
/// record, `tenant`'s own of other kinds, and one whose record cannot be read.
const UNREACHABLE: [&str; 5] = ["cron", "kv-ns", "queue", "flow", "unreadable"];

#[async_trait]
impl Services for Platform {
    async fn namespace(&self, id: &str) -> Result<ActorNamespace, Error> {
        let worker = match id {
            "ns" => "w",
            "lost" => "intruder",
            "queue" | "flow" => "w",
            "quick" => "peer",
            "unreadable" => return Err(Error::Handler("Quicksilver is down".into())),
            // As `ClientServices` answers without a record.
            _ => return Err(Error::Unsupported(format!("no actor namespace {id}"))),
        };
        Ok(ActorNamespace {
            format_version: 1,
            worker: worker.into(),
            class: "Counter".into(),
            kind: match id {
                "queue" => Kind::Queue,
                "flow" => Kind::Workflow,
                _ => Kind::Do,
            } as i32,
            owner: "tenant".into(),
            region: match id {
                "flow" => "eu".into(),
                _ => String::new(),
            },
        })
    }
    async fn index(
        &self,
        region: &str,
        namespace: &str,
        request: index::Request,
    ) -> Result<(), Error> {
        assert_eq!(
            (region, namespace, &*request.owner),
            ("eu", "flow", "tenant")
        );
        if self.index.down.load(Ordering::SeqCst) {
            return Err(Error::Handler("the index is down".into()));
        }
        let push = |entry: String| self.index.log.lock().unwrap().push(entry);
        match request.op.unwrap() {
            index::Op::Add(add) => {
                if self.index.refuses.load(Ordering::SeqCst) {
                    return Err(Error::Refused("the add is too old".into()));
                }
                let age = bedrock_lib::wall_ms().saturating_sub(add.sent_ms);
                self.index.oldest.fetch_max(age, Ordering::SeqCst);
                push(format!("add {}", add.instance.unwrap().id));
            }
            index::Op::Remove(id) => {
                push(format!("removing {id}"));
                sleep(Duration::from_secs(5)).await;
                push(format!("removed {id}"));
            }
            index::Op::List(_) => panic!("a host never lists"),
        }
        Ok(())
    }

    async fn active(&self, _: &str, min_revision: u64) -> Result<(String, u64), Error> {
        if self.broken {
            if self.pause.swap(false, Ordering::SeqCst) {
                madsim::time::advance(Duration::from_secs(40));
            }
            sleep(Duration::from_secs(1)).await;
            return Err(Error::Unsupported("no active deployment".into()));
        }
        let activated = self.activated.lock().unwrap();
        let revision = match self.stale.load(Ordering::SeqCst) {
            true => min_revision as usize,
            false => activated.len(),
        };
        match revision.checked_sub(1).map_or("d", |at| activated[at]) {
            "unreadable" => Err(Error::Handler("Quicksilver is down".into())),
            id => Ok((id.into(), revision as u64)),
        }
    }
    async fn deployment(&self, worker: &str, id: &str, _: u64) -> Result<(Deployment, u64), Error> {
        let owner = match worker {
            "w" | "peer" => "tenant",
            "intruder" => "other",
            other => panic!("Worker {other}"),
        };
        let object = |name: &str| Binding {
            name: name.into(),
            durable_object: name.into(),
            region: "eu".into(),
            ..Default::default()
        };
        let workflow = |name: &str, namespace: &str| Binding {
            name: name.into(),
            workflow: namespace.into(),
            region: "eu".into(),
            ..Default::default()
        };
        // Worker `peer`'s objects, in namespace `quick`, have less wall time than a caller of theirs.
        let wall_ms = match (worker, id) {
            ("peer", _) => 5_000,
            (_, "brief") => 2_000,
            _ => 0,
        };
        let limits = Some(Limits {
            wall_ms,
            ..Default::default()
        });
        let record = Deployment {
            bundle: Hash::of(match id {
                "d" => BUNDLE,
                "brief" => NEW,
                id => id.as_bytes(),
            })
            .0
            .to_vec(),
            settings: Settings {
                limits,
                bindings: vec![
                    Binding {
                        name: "KV".into(),
                        kv: "kv-ns".into(),
                        ..Default::default()
                    },
                    object("ns"),
                    object("quick"),
                    workflow("workflow", "flow"),
                    workflow("objects", "ns"),
                ]
                .into_iter()
                .chain(UNREACHABLE.map(object))
                .collect(),
                ..Default::default()
            }
            .encode_to_vec(),
            owner: owner.into(),
            ..Default::default()
        };
        Ok((record, 0))
    }
    async fn bundle(&self, hash: &Hash) -> Result<Bytes, Error> {
        let bundles = [BUNDLE, NEW, b"broken"];
        let bundle = bundles.into_iter().find(|code| Hash::of(code) == *hash);
        Ok(Bytes::from_static(bundle.expect("a known bundle")))
    }
    async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let host = self.host.get().expect("a host");
        let actor = request.actor.as_ref().expect("an actor");
        host.acquire(actor).await?.request(request).await
    }
    async fn kv(&self, owner: &str, namespace: &str, _: KvOp, _: &[u8]) -> Result<Vec<u8>, Error> {
        assert_eq!((owner, namespace), ("tenant", "kv-ns"));
        Err(Error::Handler("KV is down".into()))
    }
}

/// One SQL op's results.
async fn sql(host: &dyn HostChannel, statements: &[&str]) -> Result<serde_json::Value, Error> {
    let statements = statements
        .iter()
        .map(|sql| Statement {
            sql: (*sql).into(),
            params: vec![],
        })
        .collect();
    match host
        .handle(HostOp::Sql { statements }, Bytes::new())
        .await?
    {
        HostReply::Json(results) => Ok(results),
        HostReply::Response(_) | HostReply::Asset { .. } => unreachable!(),
    }
}

const ALARMS: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS a (n INTEGER)",
    "INSERT INTO a VALUES (1)",
    "SELECT count(*) FROM a",
];

/// The counter's code: an object inserts a row and answers the row count in one transaction; the Worker answers
/// without storage. `/arm` sets an alarm, whose first run sets the same time again; `/alarms` counts the runs.
fn sandbox() -> TestSandbox {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        BUNDLE.to_vec(),
        Arc::new(|target, call: Call, host: Arc<dyn HostChannel>| {
            async move {
                let request = match call {
                    Call::Alarm(at) => {
                        sql(&*host, &["CREATE TABLE IF NOT EXISTS nap (n INTEGER)"]).await?;
                        let napping = sql(&*host, &["SELECT count(*) FROM nap"]).await?;
                        if napping[0]["rows"][0][0] != 0 {
                            sleep(Duration::from_secs(40)).await;
                            sql(&*host, &["DELETE FROM nap"]).await?;
                            return Ok(pb::HttpResponse::default());
                        }
                        let doomed = [
                            "CREATE TABLE IF NOT EXISTS doom (n INTEGER)",
                            "SELECT count(*) FROM doom",
                        ];
                        if sql(&*host, &doomed).await?[1]["rows"][0][0] != 0 {
                            sql(&*host, &ALARMS).await?;
                            return Err(Error::Limit(Limit::Memory));
                        }
                        let runs = sql(&*host, &ALARMS).await?;
                        if runs[2]["rows"][0][0] == 1 {
                            let rearm = HostOp::SetAlarm { at: Some(at) };
                            host.handle(rearm, Bytes::new()).await?;
                        }
                        return Ok(pb::HttpResponse::default());
                    }
                    Call::Scheduled { .. } => unreachable!("no cron triggers"),
                    Call::Socket(_) => unreachable!("no sockets"),
                    Call::Queue(_) => unreachable!("no queues"),
                    Call::Fetch(request) => request,
                    // A method call runs as the fetch of its name and arguments, and calls on the same way.
                    Call::Rpc { method, args } => pb::HttpRequest {
                        url: format!("rpc://object/{method}/{}", String::from_utf8(args).unwrap()),
                        ..Default::default()
                    },
                };
                let url = request.url;
                // Calls a method of `quick`'s object that runs past its wall time.
                if let Some((_, id)) = url.split_once("/hop/") {
                    let slow = HostOp::Rpc {
                        binding: "quick".into(),
                        id: id.into(),
                        method: "slow".into(),
                    };
                    return match host.handle(slow, Bytes::new()).await {
                        Err(Error::Limit(Limit::Wall)) => Ok(pb::HttpResponse {
                            body: b"limit".to_vec(),
                            ..Default::default()
                        }),
                        other => panic!("{other:?}"),
                    };
                }
                if url.ends_with("/nap") {
                    sql(
                        &*host,
                        &[
                            "CREATE TABLE IF NOT EXISTS nap (n INTEGER)",
                            "INSERT INTO nap VALUES (1)",
                        ],
                    )
                    .await?;
                    let at = Some(bedrock_lib::wall_ms() + 500);
                    host.handle(HostOp::SetAlarm { at }, Bytes::new()).await?;
                    return Ok(pb::HttpResponse {
                        body: b"0".to_vec(),
                        ..Default::default()
                    });
                }
                // A write in the event's last moment.
                if url.ends_with("/stuck") {
                    sleep(Duration::from_millis(29_900)).await;
                    let write = ["CREATE TABLE IF NOT EXISTS s (n INTEGER)"];
                    sql(&*host, &write).await?;
                    return Ok(pb::HttpResponse::default());
                }
                // Sets the pending alarm again, at the very same time.
                if url.ends_with("/again") {
                    let HostReply::Json(at) = host.handle(HostOp::GetAlarm, Bytes::new()).await?
                    else {
                        unreachable!()
                    };
                    let at = at.as_u64();
                    host.handle(HostOp::SetAlarm { at }, Bytes::new()).await?;
                    return Ok(pb::HttpResponse {
                        body: b"0".to_vec(),
                        ..Default::default()
                    });
                }
                if url.ends_with("/doom") {
                    sql(
                        &*host,
                        &[
                            "CREATE TABLE IF NOT EXISTS doom (n INTEGER)",
                            "INSERT INTO doom VALUES (1)",
                        ],
                    )
                    .await?;
                    let at = Some(bedrock_lib::wall_ms() + 500);
                    host.handle(HostOp::SetAlarm { at }, Bytes::new()).await?;
                    return Ok(pb::HttpResponse {
                        body: b"0".to_vec(),
                        ..Default::default()
                    });
                }
                // A pragma lives on the database's connection.
                if let Some((_, on)) = url.split_once("/like") {
                    if !on.is_empty() {
                        sql(&*host, &["PRAGMA case_sensitive_like = ON"]).await?;
                    }
                    let like = sql(&*host, &["SELECT 'a' LIKE 'A'"]).await?;
                    return Ok(pb::HttpResponse {
                        body: like[0]["rows"][0][0].to_string().into_bytes(),
                        ..Default::default()
                    });
                }
                if url.ends_with("/alarm-at") {
                    let HostReply::Json(at) = host.handle(HostOp::GetAlarm, Bytes::new()).await?
                    else {
                        unreachable!()
                    };
                    return Ok(pb::HttpResponse {
                        body: at.as_u64().unwrap_or(0).to_string().into_bytes(),
                        ..Default::default()
                    });
                }
                // `ring/a,b`: call object `a`, which calls `b`. `later/a` waits first, so two objects can cross.
                let ids = url.split_once("/ring/").map(|(_, ids)| (ids, false));
                let later = url.split_once("/later/").map(|(_, ids)| (ids, true));
                if target != Target::Worker
                    && let Some((ids, wait)) = ids.or(later)
                {
                    if wait {
                        sleep(Duration::from_millis(100)).await;
                    }
                    let (next, rest) = ids.split_once(',').unwrap_or((ids, ""));
                    if next.is_empty() {
                        return Ok(pb::HttpResponse {
                            body: b"0".to_vec(),
                            ..Default::default()
                        });
                    }
                    let (op, body) = if url.starts_with("rpc://") {
                        let method = "ring".into();
                        let binding = "ns".into();
                        let id = next.into();
                        let op = HostOp::Rpc {
                            binding,
                            id,
                            method,
                        };
                        (op, Bytes::from(rest.to_owned()))
                    } else {
                        let op = HostOp::Fetch {
                            binding: "ns".into(),
                            id: next.into(),
                            method: "GET".into(),
                            url: format!("https://object/ring/{rest}"),
                            headers: vec![],
                            socket: None,
                        };
                        (op, Bytes::new())
                    };
                    return match host.handle(op, body).await? {
                        HostReply::Response(response) => Ok(response),
                        other => panic!("{other:?}"),
                    };
                }
                if url.ends_with("/arm") {
                    let at = Some(bedrock_lib::wall_ms() + 500);
                    host.handle(HostOp::SetAlarm { at }, Bytes::new()).await?;
                    return Ok(pb::HttpResponse {
                        body: b"0".to_vec(),
                        ..Default::default()
                    });
                }
                if url.ends_with("/alarms") {
                    let runs = sql(&*host, &[ALARMS[0], ALARMS[2]]).await?;
                    return Ok(pb::HttpResponse {
                        body: runs[1]["rows"][0][0].to_string().into_bytes(),
                        ..Default::default()
                    });
                }
                if let Some((_, binding)) = url.split_once("/stub/") {
                    let fetch = HostOp::Fetch {
                        binding: binding.into(),
                        id: object().id,
                        method: "GET".into(),
                        url: "https://object/".into(),
                        headers: vec![],
                        socket: None,
                    };
                    return match host.handle(fetch, Bytes::new()).await? {
                        HostReply::Response(response) => Ok(response),
                        other => panic!("{other:?}"),
                    };
                }
                if target == Target::Worker {
                    return Ok(pb::HttpResponse {
                        status: 200,
                        body: b"worker".to_vec(),
                        ..Default::default()
                    });
                }
                assert!(request.headers.is_empty(), "the object saw its owner");
                let results = sql(
                    &*host,
                    &[
                        "CREATE TABLE IF NOT EXISTS c (n INTEGER)",
                        "INSERT INTO c VALUES (1)",
                        "SELECT count(*) FROM c",
                    ],
                )
                .await?;
                let count = results[2]["rows"][0][0].as_u64().unwrap();
                if url.ends_with("/pause") {
                    sleep(Duration::from_secs(2)).await;
                }
                if url.ends_with("/slow") || url.ends_with("/slow/") {
                    let late = host.clone();
                    tokio::spawn(async move {
                        sleep(Duration::from_secs(40)).await;
                        let write = sql(&*late, &["INSERT INTO c VALUES (1)"]).await;
                        assert!(write.is_err(), "a stopped event wrote");
                    });
                    sleep(Duration::from_secs(60)).await;
                }
                if url.contains("/kv") {
                    let put = HostOp::Kv {
                        binding: "KV".into(),
                        call: KvOp::Put {
                            key: "k".into(),
                            metadata: None,
                            expiration: None,
                            expiration_ttl: None,
                        },
                    };
                    let failed = host.handle(put, Bytes::from_static(b"v")).await;
                    assert!(failed.is_err());
                    if url.ends_with("/kv-uncaught") {
                        failed?;
                    }
                }
                if url.ends_with("/too-large") {
                    let rows = [
                        "CREATE TABLE IF NOT EXISTS b (v BLOB)",
                        "INSERT INTO b VALUES (zeroblob(110000000))",
                    ];
                    match sql(&*host, &rows).await {
                        Err(Error::Handler(detail)) => assert!(detail.contains("SQLITE_TOOBIG")),
                        other => panic!("an oversized transaction answered {other:?}"),
                    }
                }
                Ok(pb::HttpResponse {
                    status: 200,
                    body: count.to_string().into_bytes(),
                    ..Default::default()
                })
            }
            .boxed()
        }),
    );
    sandbox
}

/// The bundle and the object instance of every event, in order.
type Ran = Arc<Mutex<Vec<(&'static [u8], u64)>>>;

/// The counter as both bundles.
fn versions(ran: &Ran) -> TestSandbox {
    let mut sandbox = sandbox();
    let counter = sandbox.code[BUNDLE].clone();
    for bundle in [BUNDLE, NEW] {
        let (counter, ran) = (counter.clone(), ran.clone());
        sandbox.code.insert(
            bundle.to_vec(),
            Arc::new(move |target, call, host| {
                let Target::Object { instance, .. } = &target else {
                    unreachable!("no Worker requests")
                };
                ran.lock().unwrap().push((bundle, *instance));
                counter(target, call, host)
            }),
        );
    }
    sandbox
}

fn executor(sandbox: Arc<TestSandbox>) -> Arc<SandboxExecutor> {
    Arc::new(SandboxExecutor::new(
        sandbox,
        Arc::new(Platform::default()),
        bedrock_sim::harness::test_secret_resolver("eu"),
    ))
}

struct StaticTenant;

#[async_trait]
impl bedrock_compute::actors::crypto::ActorTenantResolver for StaticTenant {
    async fn resolve(
        &self,
        _actor: &pb::Actor,
    ) -> Result<bedrock_compute::actors::crypto::ActorTenant, bedrock_lib::crypto::CryptoError>
    {
        Ok(bedrock_compute::actors::crypto::ActorTenant {
            tenant_id: "t1".into(),
            region: "eu".into(),
        })
    }
}

async fn test_actor_crypto() -> Arc<bedrock_compute::actors::crypto::ActorCrypto> {
    let resolver = bedrock_sim::harness::in_memory_key_resolver("t1", "eu").await;
    Arc::new(bedrock_compute::actors::crypto::ActorCrypto::new(
        resolver,
        Arc::new(StaticTenant),
    ))
}

fn host(
    name: &str,
    executor: Arc<SandboxExecutor>,
    crypto: Arc<bedrock_compute::actors::crypto::ActorCrypto>,
) -> ActorHost {
    let admin = Admin::new();
    let holder = pb::Holder {
        cell: CELLS[0].into(),
        host: name.into(),
    };
    let volume = Host::start(Arc::new(Peers::new(&admin)), holder);
    ActorHost::new(
        &admin,
        CELLS[0],
        "dc1",
        volume,
        Arc::new(Fixed),
        Arc::new(RustExecutor::new([])),
        executor,
        crypto,
    )
}

fn compute(n: usize) -> NodeHandle {
    Handle::current()
        .create_node()
        .name(format!("compute-{n}"))
        .ip(format!("10.0.0.{}", n + 10).parse().unwrap())
        .build()
}

/// `request` as `owner`'s Worker sends it.
fn sent(owner: &str, request: &pb::HttpRequest) -> pb::InvokeRequest {
    pb::InvokeRequest {
        payload: request.encode_to_vec(),
        owner: owner.into(),
        ..Default::default()
    }
}

/// One request to the object; its count.
async fn count(host: &ActorHost) -> Result<u64, Error> {
    request(host, "https://object/").await
}

async fn request(host: &ActorHost, url: &str) -> Result<u64, Error> {
    let request = pb::HttpRequest {
        method: "POST".into(),
        url: url.into(),
        ..Default::default()
    };
    answer(host, sent("tenant", &request)).await
}

/// A method call that does what a request to `/{path}` does.
async fn method(host: &ActorHost, path: &str) -> Result<u64, Error> {
    let request = pb::InvokeRequest {
        payload: path.into(),
        owner: "tenant".into(),
        rpc: "run".into(),
        ..Default::default()
    };
    answer(host, request).await
}

async fn answer(host: &ActorHost, request: pb::InvokeRequest) -> Result<u64, Error> {
    let reply = host.acquire(&object()).await?.request(request).await?;
    let response = pb::HttpResponse::decode(reply.as_slice()).unwrap();
    Ok(String::from_utf8(response.body).unwrap().parse().unwrap())
}

async fn eventually(host: &ActorHost) -> u64 {
    for _ in 0..60 {
        match count(host).await {
            Ok(n) => return n,
            Err(Error::Redirect(_) | Error::Volume(_)) => sleep(Duration::from_millis(500)).await,
            Err(error) => panic!("the object failed: {error}"),
        }
    }
    panic!("the object never answered");
}

/// Stands in for `volume`'s alarm hints: a limit stop ends the wake, and a due alarm needs another.
async fn woken(host: &ActorHost, seconds: u32) {
    for _ in 0..seconds {
        // Refused while another host's claim is live.
        let _ = host.acquire(&object()).await;
        sleep(Duration::from_secs(1)).await;
    }
}

async fn scenario() -> u64 {
    let fingerprint = Fingerprint::new();
    let slots: Vec<NodeHandle> = (0..3)
        .map(|i| {
            let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
            slot_node(i, Arc::new(disk.recorded(fingerprint.clone())))
        })
        .collect();
    sleep(Duration::from_secs(6)).await;

    // Requests back to back until the host is killed, at a seeded moment, most likely mid-request.
    let acknowledged = Arc::new(Mutex::new(Vec::new()));
    let first = compute(0);
    let a = acknowledged.clone();
    let crypto = test_actor_crypto().await;
    let first_crypto = crypto.clone();
    first.spawn(async move {
        let host = host("first", executor(Arc::new(sandbox())), first_crypto);
        loop {
            let n = eventually(&host).await;
            a.lock().unwrap().push(n);
        }
    });
    sleep(Duration::from_millis(
        2000 + madsim::rand::random::<u64>() % 500,
    ))
    .await;
    Handle::current().kill(first.id());
    let acknowledged = acknowledged.lock().unwrap().clone();
    assert!(acknowledged.len() > 3, "too few requests before the kill");
    assert_eq!(
        acknowledged,
        (1..=acknowledged.len() as u64).collect::<Vec<_>>()
    );

    let second = compute(1);
    let sandbox = Arc::new(sandbox());
    let executor = executor(sandbox.clone());
    let trace = second
        .spawn(async move {
            let host = host("second", executor.clone(), crypto);
            let woken = eventually(&host).await;
            // Two concurrent events: the input gate runs their transactions one after the other.
            let (x, y) = tokio::join!(count(&host), count(&host));
            let mut both = [x.unwrap(), y.unwrap()];
            both.sort();
            assert_eq!(both, [woken + 1, woken + 2]);
            assert_eq!(
                request(&host, "https://object/kv-caught").await.unwrap(),
                woken + 3
            );
            match request(&host, "https://object/kv-uncaught").await {
                Err(Error::Handler(detail)) => assert_eq!(detail, "KV is down"),
                other => panic!("an uncaught KV failure answered {other:?}"),
            }
            assert_eq!(count(&host).await.unwrap(), woken + 5);
            // A transaction over the volume entry cap is the code's error, and the object keeps serving.
            assert_eq!(
                request(&host, "https://object/too-large").await.unwrap(),
                woken + 6
            );
            assert_eq!(count(&host).await.unwrap(), woken + 7);
            // A Worker request: same bundle, same adapter, no actor.
            let mut worker = executor
                .start(ExecutionSpec::Worker {
                    worker: "w".into(),
                    deployment: String::new(),
                    min_revision: 0,
                    preview: false,
                    owner: None,
                })
                .await
                .unwrap();
            let reply = worker
                .invoke(pb::HttpRequest::default().encode_to_vec())
                .await
                .unwrap();
            let response = pb::HttpResponse::decode(reply.as_slice()).unwrap();
            assert_eq!(response.body, b"worker");
            assert_eq!(host.awake().await, 1, "a Worker request woke an actor");
            request(&host, "https://object/arm").await.unwrap();
            sleep(Duration::from_secs(3)).await;
            let runs = request(&host, "https://object/alarms").await.unwrap();
            assert_eq!(runs, 2, "the alarm set again at its own time was cleared");
            woken
        })
        .await
        .unwrap();
    // The object and the Worker ran in one launch of the bundle.
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 1);
    let last = *acknowledged.last().unwrap();
    // Every acknowledged write survived; at most the one in flight at the kill committed unacknowledged.
    assert!(
        trace == last + 1 || trace == last + 2,
        "woke at {trace} after {last} acknowledged"
    );
    fingerprint.mix(("sandbox", acknowledged.len() as u64, trace));
    Handle::current().kill(second.id());
    for node in &slots {
        Handle::current().kill(node.id());
    }
    fingerprint.value()
}

/// `worker`'s answer to a request for which it calls the object in `namespace`, claiming to be `tenant`.
async fn stub(executor: &SandboxExecutor, worker: &str, namespace: &str) -> Result<String, Error> {
    let spec = ExecutionSpec::Worker {
        worker: worker.into(),
        deployment: String::new(),
        min_revision: 0,
        preview: false,
        owner: None,
    };
    let request = pb::HttpRequest {
        url: format!("https://worker/stub/{namespace}"),
        ..Default::default()
    };
    let mut worker = executor.start(spec).await?;
    let reply = worker.invoke(request.encode_to_vec()).await?;
    let response = pb::HttpResponse::decode(reply.as_slice()).unwrap();
    Ok(String::from_utf8(response.body).unwrap())
}

async fn limits() {
    // While set, the slots answer heartbeats but store nothing.
    let full = Arc::new(AtomicBool::new(false));
    let _slots: Vec<NodeHandle> = (0..3)
        .map(|i| {
            let full = full.clone();
            let faults = move |access| {
                (access == Access::Write && full.load(Ordering::SeqCst))
                    .then_some(Fault::Unavailable)
            };
            let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(faults), None, false);
            slot_node(i, Arc::new(disk))
        })
        .collect();
    sleep(Duration::from_secs(6)).await;
    let other = format!("eu_{}a", "c".repeat(25));
    let crypto = test_actor_crypto().await;
    let serving = {
        let crypto = crypto.clone();
        move |name: &'static str| {
            let crypto = crypto.clone();
            async move {
                let platform = Arc::new(Platform::default());
                let executor = Arc::new(SandboxExecutor::new(
                    Arc::new(sandbox()),
                    platform.clone(),
                    bedrock_sim::harness::test_secret_resolver("eu"),
                ));
                let host = host(name, executor, crypto);
                assert!(platform.host.set(host.clone()).is_ok());
                host
            }
        }
    };
    let first = compute(0);
    let first_serving = serving.clone();
    first
        .spawn(async move {
            let host = first_serving("first").await;
            assert_eq!(count(&host).await.unwrap(), 1);

            // Past the wall time: what it committed stays, and it writes nothing after.
            let started = bedrock_lib::monotonic_now();
            match request(&host, "https://object/slow").await {
                Err(Error::Limit(Limit::Wall)) => {}
                other => panic!("a slow event answered {other:?}"),
            }
            assert_eq!(started.elapsed().as_secs(), 30);
            sleep(Duration::from_secs(15)).await;
            assert_eq!(eventually(&host).await, 3);

            // A call to itself, or back to a caller, is refused at once.
            let me = object().id;
            for ring in [me.clone(), format!("{other},{me}")] {
                let started = bedrock_lib::monotonic_now();
                match request(&host, &format!("https://object/ring/{ring}")).await {
                    Err(Error::Handler(detail)) => {
                        assert!(detail.contains("would deadlock"), "{detail}")
                    }
                    other => panic!("a ring answered {other:?}"),
                }
                assert!(started.elapsed() < Duration::from_secs(5));
            }
            // Two events that call each other's object are in no one chain: the time limit ends them.
            let asked = |actor: &str, next: &str| {
                let actor = pb::Actor {
                    id: actor.into(),
                    ..object()
                };
                let request = pb::HttpRequest {
                    url: format!("https://object/later/{next}"),
                    ..Default::default()
                };
                let host = host.clone();
                async move {
                    host.acquire(&actor)
                        .await?
                        .request(sent("tenant", &request))
                        .await
                }
            };
            let started = bedrock_lib::monotonic_now();
            let (a, b) = tokio::join!(asked(&me, &other), asked(&other, &me));
            assert!(a.is_err() || b.is_err(), "{a:?} {b:?}");
            assert!(started.elapsed() <= Duration::from_secs(31));
            sleep(Duration::from_secs(2)).await;
            eventually(&host).await;

            // A request queued behind a long alarm is refused at its own wall time, not when the alarm ends.
            request(&host, "https://object/nap").await.unwrap();
            sleep(Duration::from_secs(2)).await;
            let started = bedrock_lib::monotonic_now();
            match request(&host, "https://object/").await {
                Err(Error::Handler(detail)) => assert!(detail.contains("waited"), "{detail}"),
                other => panic!("a queued request answered {other:?}"),
            }
            assert_eq!(started.elapsed().as_secs(), 30);
            sleep(Duration::from_secs(15)).await;
            eventually(&host).await;

            // A write that cannot reach its quorum holds the answer only until the drain ends, though the lease stays.
            let cut = async {
                sleep(Duration::from_millis(29_800)).await;
                full.store(true, Ordering::SeqCst);
            };
            let started = bedrock_lib::monotonic_now();
            let (stuck, ()) = tokio::join!(request(&host, "https://object/stuck"), cut);
            assert!(matches!(stuck, Err(Error::Limit(Limit::Wall))), "{stuck:?}");
            assert!(
                started.elapsed() < Duration::from_millis(32_500),
                "{:?}",
                started.elapsed()
            );
            sleep(Duration::from_secs(15)).await;
            full.store(false, Ordering::SeqCst);
            eventually(&host).await;

            // A method call is refused and stopped as a fetch is.
            let method = async |rpc: &str, args: String| {
                let request = pb::InvokeRequest {
                    payload: args.into_bytes(),
                    owner: "tenant".into(),
                    rpc: rpc.into(),
                    ..Default::default()
                };
                host.acquire(&object()).await?.request(request).await
            };
            // What a method wrote is durable when it returns: the next event counts it.
            let before = count(&host).await.unwrap();
            let reply = method("add", String::new()).await.unwrap();
            let reply = pb::HttpResponse::decode(reply.as_slice()).unwrap();
            assert_eq!(reply.body, (before + 1).to_string().into_bytes());
            assert_eq!(count(&host).await.unwrap(), before + 2);
            match method("ring", format!("{other},{me}")).await {
                Err(Error::Handler(detail)) => {
                    assert!(detail.contains("would deadlock"), "{detail}")
                }
                other => panic!("a ring of method calls answered {other:?}"),
            }
            // A method the callee's wall time stops gives the calling object the limit error.
            let started = bedrock_lib::monotonic_now();
            let hop = pb::HttpRequest {
                url: format!("https://object/hop/{other}"),
                ..Default::default()
            };
            let reply = host.acquire(&object()).await.unwrap();
            let reply = reply
                .request(pb::InvokeRequest {
                    payload: hop.encode_to_vec(),
                    owner: "tenant".into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            let reply = pb::HttpResponse::decode(reply.as_slice()).unwrap();
            assert_eq!(reply.body, b"limit");
            assert_eq!(started.elapsed().as_secs(), 5);
            match method("slow", String::new()).await {
                Err(Error::Limit(Limit::Wall)) => {}
                other => panic!("a slow method answered {other:?}"),
            }
            sleep(Duration::from_secs(15)).await;
            eventually(&host).await;

            request(&host, "https://object/doom").await.unwrap();
            // Three of the seven runs: at 0.5 s, then 2 s and 4 s later.
            woken(&host, 10).await;
            // The same time set again is a new alarm, with all its retries.
            request(&host, "https://object/again").await.unwrap();
        })
        .await
        .unwrap();
    // The count of retries is the alarm's, not the host's.
    Handle::current().kill(first.id());
    compute(1)
        .spawn(async move {
            let host = serving("second").await;
            eventually(&host).await;
            woken(&host, 150).await;
            let runs = request(&host, "https://object/alarms").await.unwrap();
            let next = request(&host, "https://object/alarm-at").await.unwrap();
            assert_eq!(
                (runs, next),
                (10, 0),
                "three runs, then six retries of the alarm set again"
            );

            // A workflow's alarm outlives as many stops: without it the instance would never go on.
            let flow = pb::Actor {
                namespace: "flow".into(),
                kind: Kind::Workflow as i32,
                ..object()
            };
            let ask = async |url: &str| {
                let request = pb::HttpRequest {
                    url: url.into(),
                    ..Default::default()
                };
                let awake = host.acquire(&flow).await.unwrap();
                let reply = awake.request(sent("tenant", &request)).await.unwrap();
                let body = pb::HttpResponse::decode(reply.as_slice()).unwrap().body;
                String::from_utf8(body).unwrap().parse::<u64>().unwrap()
            };
            ask("https://object/doom").await;
            // Seven runs take 126.5 s, and the next is 128 s later.
            for _ in 0..150 {
                let _ = host.acquire(&flow).await;
                sleep(Duration::from_secs(1)).await;
            }
            assert_eq!(ask("https://object/alarms").await, 7);
            assert_ne!(ask("https://object/alarm-at").await, 0);
        })
        .await
        .unwrap();
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // As above: nested stubs need the stack.
#[test]
fn limits_end_slow_events_deadlocks_and_alarm_retries() {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(|| {
            let mut runtime = Runtime::with_seed_and_config(1, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(600));
            runtime.block_on(limits());
        })
        .unwrap()
        .join()
        .unwrap_or_else(|failure| std::panic::resume_unwind(failure));
}

async fn restarts() {
    let _slots: Vec<NodeHandle> = (0..3)
        .map(|i| {
            let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
            slot_node(i, Arc::new(disk))
        })
        .collect();
    sleep(Duration::from_secs(6)).await;
    let platform = Arc::new(Platform::default());
    let ran = Ran::default();
    let crypto = test_actor_crypto().await;
    let serving = {
        let (platform, ran, crypto) = (platform.clone(), ran.clone(), crypto.clone());
        move |name: &str| {
            let sandbox = Arc::new(versions(&ran));
            host(
                name,
                Arc::new(SandboxExecutor::new(
                    sandbox,
                    platform.clone(),
                    bedrock_sim::harness::test_secret_resolver("eu"),
                )),
                crypto.clone(),
            )
        }
    };
    let (first, start) = (compute(0), serving.clone());
    let p = platform.clone();
    let acknowledged = first
        .spawn(async move {
            let host = start("first");
            let ran = || std::mem::take(&mut *ran.lock().unwrap());
            assert_eq!(count(&host).await.unwrap(), 1);
            assert_eq!(request(&host, "https://object/like-on").await.unwrap(), 0);
            assert_eq!(request(&host, "https://object/like").await.unwrap(), 0);
            let awake = host.acquire(&object()).await.unwrap();
            let old = ran()[0];
            assert_eq!(old.0, BUNDLE);

            // Activated while an event runs and two wait: that one finishes on the old bundle, the others run on the new.
            let (paused, a, b, ()) = tokio::join!(
                request(&host, "https://object/pause"),
                async {
                    sleep(Duration::from_millis(500)).await;
                    count(&host).await
                },
                async {
                    sleep(Duration::from_millis(500)).await;
                    count(&host).await
                },
                async {
                    sleep(Duration::from_secs(1)).await;
                    p.activate("new");
                }
            );
            let mut queued = [a.unwrap(), b.unwrap()];
            queued.sort();
            assert_eq!((paused.unwrap(), queued), (2, [3, 4]));
            let events = ran();
            let new = events[1];
            assert_eq!(events, [old, new, new]);
            assert!(new.0 == NEW && new.1 != old.1, "{events:?}");
            // The old code's connection settings are gone.
            assert_eq!(request(&host, "https://object/like").await.unwrap(), 1);

            // A replica behind the activation does not take the object back.
            p.stale.store(true, Ordering::SeqCst);
            assert_eq!(count(&host).await.unwrap(), 5);
            p.stale.store(false, Ordering::SeqCst);
            assert_eq!(ran(), [new, new]);

            // A due alarm restarts the object too, here on a rollback.
            request(&host, "https://object/arm").await.unwrap();
            p.activate("d");
            sleep(Duration::from_secs(2)).await;
            let events = ran();
            assert_eq!((events.len(), events[0]), (3, new));
            assert!(events[1].0 == BUNDLE && events[1] != old && events[1] == events[2]);

            // Nothing runs while the pointer cannot be read or the new bundle does not start. The alarm waits.
            request(&host, "https://object/arm").await.unwrap();
            ran();
            for id in ["unreadable", "broken"] {
                p.activate(id);
                for refused in [count(&host).await, method(&host, "").await] {
                    match refused {
                        Err(Error::Handler(_)) => {}
                        other => panic!("{id} answered {other:?}"),
                    }
                }
                sleep(Duration::from_secs(1)).await;
            }
            assert_eq!(ran(), []);
            p.activate("new");
            sleep(Duration::from_secs(6)).await;
            let events = ran();
            assert!(!events.is_empty() && events.iter().all(|e| e.0 == NEW));
            assert_eq!(count(&host).await.unwrap(), 6);
            // All of it in one wake, so under one claim.
            assert!(Arc::ptr_eq(&awake, &host.acquire(&object()).await.unwrap()));

            // A method call restarts the object too. Events queued behind a long alarm then wait as long as the new
            // deployment allows, not the first one.
            p.activate("brief");
            method(&host, "nap").await.unwrap();
            sleep(Duration::from_secs(1)).await;
            let sent = bedrock_lib::monotonic_now();
            let (fetch, rpc) = tokio::join!(count(&host), method(&host, ""));
            assert!(fetch.is_err() && rpc.is_err(), "{fetch:?} {rpc:?}");
            assert!(sent.elapsed() < Duration::from_secs(3));
            sleep(Duration::from_secs(41)).await;
            // An alarm that restarts the object publishes the limit before its handler runs: a request that arrives
            // behind it waits for the new deployment's 30 s, not the old one's 2 s.
            method(&host, "nap").await.unwrap();
            p.activate("new");
            sleep(Duration::from_secs(1)).await;
            let sent = bedrock_lib::monotonic_now();
            assert!(count(&host).await.is_err());
            assert!(
                sent.elapsed() > Duration::from_secs(20),
                "refused at the old limit"
            );
            sleep(Duration::from_secs(15)).await;

            // Restart before every event until the host is killed.
            let acknowledged = Arc::new(AtomicUsize::new(6));
            let a = acknowledged.clone();
            tokio::spawn(async move {
                for id in ["d", "new"].into_iter().cycle() {
                    p.activate(id);
                    a.store(count(&host).await.unwrap() as usize, Ordering::SeqCst);
                }
            });
            acknowledged
        })
        .await
        .unwrap();
    sleep(Duration::from_millis(
        1000 + madsim::rand::random::<u64>() % 500,
    ))
    .await;
    Handle::current().kill(first.id());
    let last = acknowledged.load(Ordering::SeqCst) as u64;
    assert!(last > 8, "too few restarts before the kill");
    let woken = compute(1)
        .spawn(async move { eventually(&serving("second")).await })
        .await
        .unwrap();
    assert!(
        woken == last + 1 || woken == last + 2,
        "woke at {woken} after {last} acknowledged"
    );
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // As above: the scenario needs the stack.
#[test]
fn awake_objects_restart_on_a_newly_active_deployment() {
    for seed in 1..=3 {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn(move || {
                let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
                runtime.set_time_limit(Duration::from_secs(300));
                runtime.block_on(restarts());
            })
            .unwrap()
            .join()
            .unwrap_or_else(|failure| {
                eprintln!("Failed at seed {seed}");
                std::panic::resume_unwind(failure)
            });
    }
}

fn assert_unsupported<T>(result: Result<T, Error>, expected: &str) {
    match result {
        Err(Error::Unsupported(detail)) => assert_eq!(detail, expected),
        Err(other) => panic!("{other}, not {expected}"),
        Ok(_) => panic!("answered, not {expected}"),
    }
}

async fn ownership() {
    const REFUSED: &str = "no actor namespace ns";
    let _slots: Vec<NodeHandle> = (0..3)
        .map(|i| {
            let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
            slot_node(i, Arc::new(disk))
        })
        .collect();
    sleep(Duration::from_secs(6)).await;
    compute(0)
        .spawn(async move {
            let platform = Arc::new(Platform::default());
            let mut sandbox = sandbox();
            let code = sandbox.code[BUNDLE].clone();
            sandbox.code.insert(NEW.to_vec(), code);
            let executor = Arc::new(SandboxExecutor::new(
                Arc::new(sandbox),
                platform.clone(),
                bedrock_sim::harness::test_secret_resolver("eu"),
            ));
            let host = host("first", executor.clone(), test_actor_crypto().await);
            assert!(platform.host.set(host.clone()).is_ok());

            // A refused call never leaves the caller's host, so it wakes and claims nothing.
            assert_unsupported(stub(&executor, "intruder", "ns").await, REFUSED);
            assert_unsupported(
                stub(&executor, "intruder", "workflow").await,
                "no actor namespace flow",
            );
            // A workflow binding reaches no objects, and a Durable Object binding no workflow.
            assert_unsupported(stub(&executor, "w", "objects").await, REFUSED);
            for namespace in ["cron", "kv-ns", "queue", "flow"] {
                assert_unsupported(
                    stub(&executor, "w", namespace).await,
                    &format!("no actor namespace {namespace}"),
                );
            }
            match stub(&executor, "w", "unreadable").await {
                Err(Error::Handler(detail)) => assert_eq!(detail, "Quicksilver is down"),
                other => panic!("{other:?}"),
            }
            assert_eq!(platform.calls.load(Ordering::SeqCst), 0);
            assert_eq!(host.awake().await, 0, "a refused call woke an object");

            assert_eq!(stub(&executor, "w", "ns").await.unwrap(), "1");
            assert_unsupported(stub(&executor, "intruder", "ns").await, REFUSED);
            // Another Worker of the tenant, and no refused call counted.
            assert_eq!(stub(&executor, "peer", "ns").await.unwrap(), "2");
            // Only the owner's calls were sent.
            assert_eq!(platform.calls.load(Ordering::SeqCst), 2);

            // The object's host refuses by itself, whatever the caller's host let through.
            let awake = host.acquire(&object()).await.unwrap();
            for owner in ["", "other"] {
                let request = sent(owner, &pb::HttpRequest::default());
                assert_unsupported(awake.request(request).await, REFUSED);
            }
            for kind in [Kind::Kv, Kind::Workflow] {
                let other = pb::Actor {
                    kind: kind as i32,
                    ..object()
                };
                assert_unsupported(host.acquire(&other).await, REFUSED);
            }
            // `tenant`'s namespace, whose Worker is now another tenant's. The caller is not told about the Worker.
            let lost = pb::Actor {
                namespace: "lost".into(),
                ..object()
            };
            match host.acquire(&lost).await {
                Err(Error::Handler(detail)) => {
                    assert_eq!(detail, "an object of actor namespace lost could not start")
                }
                Err(other) => panic!("{other}"),
                Ok(_) => panic!("another tenant's code started"),
            }
            assert_eq!(count(&host).await.unwrap(), 3);
            assert_eq!(stub(&executor, "w", "workflow").await.unwrap(), "1");
            // An awake workflow restarts on a new deployment as what it is.
            platform.activate("new");
            assert_eq!(stub(&executor, "w", "workflow").await.unwrap(), "2");
        })
        .await
        .unwrap();
}

/// One commit of a workflow's engine.
async fn commit(
    host: &dyn HostChannel,
    step: serde_json::Value,
) -> Result<serde_json::Value, Error> {
    let mut op = step;
    op["op"] = "workflow".into();
    let op = serde_json::from_value(op).unwrap();
    match host.handle(op, Bytes::new()).await? {
        HostReply::Json(reply) => Ok(reply),
        _ => unreachable!(),
    }
}

/// A workflow whose run is a step of 30 s and a wait, as `shim.js` replays it. `starts` counts the step's runs.
fn engine(starts: Arc<AtomicUsize>) -> TestSandbox {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        BUNDLE.to_vec(),
        Arc::new(move |_, call: Call, host: Arc<dyn HostChannel>| {
            let starts = starts.clone();
            async move {
                assert!(matches!(call, Call::Alarm(_)), "{call:?}");
                let done = Ok(pb::HttpResponse::default());
                let begun = commit(&*host, json!({"do": "begin"})).await?;
                if begun.is_null() {
                    return done;
                }
                let steps = begun["steps"].as_array().unwrap();
                if !steps
                    .iter()
                    .any(|step| step["key"] == "a" && step["done"] == true)
                {
                    let start = json!({"do": "start", "key": "a", "attempts": 1, "wake": 0});
                    if commit(&*host, start).await? == false {
                        commit(&*host, json!({"do": "wait", "wake": 0, "types": []})).await?;
                        return done;
                    }
                    starts.fetch_add(1, Ordering::SeqCst);
                    sleep(Duration::from_secs(30)).await;
                    let record = json!({"do": "record", "key": "a", "attempts": 1, "output": "1"});
                    commit(&*host, record).await?;
                }
                let day = bedrock_lib::wall_ms() + 86_400_000;
                let take =
                    json!({"do": "take", "key": "w", "type": "x", "wake": day, "late": "late"});
                let taken = commit(&*host, take).await?;
                let unread = sql(&*host, &["SELECT count(*) FROM events"]).await?;
                let end = match &taken["output"] {
                    serde_json::Value::Null => json!({"do": "wait", "wake": day, "types": ["x"]}),
                    output => {
                        let output =
                            format!("[{},{}]", unread[0]["rows"][0][0], output.as_str().unwrap());
                        json!({"do": "finish", "output": output})
                    }
                };
                commit(&*host, end).await?;
                done
            }
            .boxed()
        }),
    );
    sandbox
}

/// The instance of workflow `flow`.
fn flow() -> pb::Actor {
    pb::Actor {
        namespace: "flow".into(),
        kind: Kind::Workflow as i32,
        ..object()
    }
}

async fn call_flow(
    host: &ActorHost,
    owner: &str,
    call: bedrock_lib::workflow::Request,
) -> Result<bedrock_lib::workflow::Reply, Error> {
    let request = pb::InvokeRequest {
        payload: serde_json::to_vec(&call).unwrap(),
        owner: owner.into(),
        rpc: bedrock_lib::workflow::RPC.into(),
        ..Default::default()
    };
    let sent = bedrock_lib::monotonic_now();
    let reply = host.acquire(&flow()).await?.request(request).await?;
    // A step runs for 30 s, and waking a stopped actor takes a few.
    assert!(
        sent.elapsed() < Duration::from_secs(12),
        "{call:?} waited for the step"
    );
    let reply = pb::HttpResponse::decode(reply.as_slice()).unwrap();
    Ok(serde_json::from_slice(&reply.body).unwrap())
}

/// #294: an instance whose Worker cannot start is listed, once, and deleted after its retention, also while the index
/// refuses its adds.
async fn workflow_without_a_worker(refuses: bool) {
    use bedrock_lib::workflow::{Reply, Request};
    let _slots: Vec<NodeHandle> = (0..3)
        .map(|i| {
            let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
            slot_node(i, Arc::new(disk))
        })
        .collect();
    sleep(Duration::from_secs(6)).await;
    let indexed = Arc::new(Index::default());
    indexed.refuses.store(refuses, Ordering::SeqCst);
    let index = indexed.clone();
    compute(0)
        .spawn(async move {
            let starts = Arc::new(AtomicUsize::new(0));
            // The host is paused between the first add's alarm and its sending.
            let platform = Arc::new(Platform {
                index: index.clone(),
                broken: true,
                pause: Arc::new(AtomicBool::new(!refuses)),
                ..Default::default()
            });
            let sandbox = Arc::new(engine(starts.clone()));
            let host = host(
                "first",
                Arc::new(SandboxExecutor::new(
                    sandbox,
                    platform,
                    bedrock_sim::harness::test_secret_resolver("eu"),
                )),
                test_actor_crypto().await,
            );
            // Another tenant is refused before the Worker is tried.
            let stranger = sent("other", &pb::HttpRequest::default());
            assert_unsupported(
                host.acquire(&flow()).await.unwrap().request(stranger).await,
                "no actor namespace flow",
            );
            let create = pb::InvokeRequest {
                payload: serde_json::to_vec(&Request::Create {
                    id: "one".into(),
                    params: "1".into(),
                    success_retention_ms: Some(60_000),
                    error_retention_ms: None,
                })
                .unwrap(),
                owner: "tenant".into(),
                rpc: bedrock_lib::workflow::RPC.into(),
                ..Default::default()
            };
            host.acquire(&flow())
                .await
                .unwrap()
                .request(create)
                .await
                .unwrap();
            if !refuses {
                for _ in 0..200 {
                    if index.has("add one") {
                        break;
                    }
                    sleep(Duration::from_millis(500)).await;
                }
                assert!(index.has("add one"), "never listed");
                let oldest = index.oldest.load(Ordering::SeqCst);
                assert!(oldest >= 40_000, "an add looked {oldest} ms old");
                // Calls wake it, so that its alarm goes on failing. The paused event may have lost its claim before
                // it stored the answer: after a few more, it is stored.
                let calls = async || {
                    for _ in 0..40 {
                        let _ = call_flow(&host, "tenant", Request::Status).await;
                        sleep(Duration::from_millis(500)).await;
                    }
                    index.log.lock().unwrap().len()
                };
                let adds = calls().await;
                assert_eq!(calls().await, adds, "a listed instance added itself again");
            }
            // Its alarm stops the actor each time, so a call may meet that.
            for _ in 0..40 {
                match call_flow(&host, "tenant", Request::Terminate).await {
                    Ok(reply) => {
                        assert_eq!(reply, Reply::Done);
                        break;
                    }
                    Err(_) => sleep(Duration::from_millis(500)).await,
                }
            }
            for _ in 0..600 {
                match call_flow(&host, "tenant", Request::Status).await {
                    Err(Error::Volume(bedrock_compute::actors::volume::Error::Deleted)) => {
                        assert!(index.has("removed one"));
                        assert_eq!(index.has("add one"), !refuses);
                        assert_eq!(starts.load(Ordering::SeqCst), 0, "a Worker ran");
                        return;
                    }
                    _ => sleep(Duration::from_millis(500)).await,
                }
            }
            panic!("the actor was never deleted");
        })
        .await
        .unwrap();
}

/// #294: a retention counts from the commit that ends the instance, not from when its call reached the host.
async fn workflow_retention_counts_from_its_commit() {
    use bedrock_lib::workflow::{Reply, Request};
    let slots: Vec<NodeHandle> = (0..3)
        .map(|i| {
            let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
            slot_node(i, Arc::new(disk))
        })
        .collect();
    let slots: Vec<_> = slots.iter().map(|slot| slot.id()).collect();
    sleep(Duration::from_secs(6)).await;
    compute(0)
        .spawn(async move {
            let platform = Arc::new(Platform::default());
            let sandbox = Arc::new(engine(Arc::new(AtomicUsize::new(0))));
            let host = host(
                "first",
                Arc::new(SandboxExecutor::new(
                    sandbox,
                    platform,
                    bedrock_sim::harness::test_secret_resolver("eu"),
                )),
                test_actor_crypto().await,
            );
            let create = Request::Create {
                id: "one".into(),
                params: "1".into(),
                success_retention_ms: Some(180_000),
                error_retention_ms: None,
            };
            let reply = call_flow(&host, "tenant", create).await.unwrap();
            assert_eq!(reply, Reply::Done);
            // Into its step, which commits nothing for 30 s.
            sleep(Duration::from_secs(3)).await;
            // No commit passes for 2 s: `terminate` waits for the storage behind the event.
            for slot in &slots[..2] {
                NetSim::current().clog_node(*slot);
            }
            let send = Request::SendEvent {
                kind: "x".into(),
                payload: "1".into(),
            };
            let (sent, ended, unclogged) = tokio::join!(
                call_flow(&host, "tenant", send),
                async {
                    sleep(Duration::from_millis(50)).await;
                    call_flow(&host, "tenant", Request::Terminate).await
                },
                async {
                    // Less than the writer waits for its heartbeats.
                    sleep(Duration::from_secs(2)).await;
                    for slot in &slots[..2] {
                        NetSim::current().unclog_node(*slot);
                    }
                    bedrock_lib::wall_ms()
                },
            );
            assert_eq!((sent.unwrap(), ended.unwrap()), (Reply::Done, Reply::Done));
            for _ in 0..600 {
                match call_flow(&host, "tenant", Request::Status).await {
                    Ok(Reply::Refused { .. })
                    | Err(Error::Volume(bedrock_compute::actors::volume::Error::Deleted)) => {
                        let kept = bedrock_lib::wall_ms() - unclogged;
                        assert!(kept >= 180_000, "gone {kept} ms after its terminate");
                        return;
                    }
                    _ => sleep(Duration::from_millis(500)).await,
                }
            }
            panic!("the instance stayed");
        })
        .await
        .unwrap();
}

/// #281: the calls to a workflow instance commit while its step holds the input gate.
async fn workflow_calls() {
    use bedrock_lib::workflow::{RPC, Refusal, Reply, Request};
    let _slots: Vec<NodeHandle> = (0..3)
        .map(|i| {
            let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
            slot_node(i, Arc::new(disk))
        })
        .collect();
    sleep(Duration::from_secs(6)).await;
    let call = call_flow;
    // An actor that was stopped wakes again once its writer is released.
    let status = async move |host: &ActorHost| {
        for _ in 0..40 {
            match call(host, "tenant", Request::Status).await {
                Ok(Reply::Status { status, output, .. }) => {
                    return (status, output.unwrap_or_default());
                }
                Ok(other) => panic!("{other:?}"),
                Err(_) => sleep(Duration::from_millis(500)).await,
            }
        }
        panic!("the instance never answered");
    };
    // Its alarm needs an awake actor here: no volume node scans for due ones.
    let until = async move |host: &ActorHost, wanted: &str| {
        for _ in 0..120 {
            let (status, output) = status(host).await;
            if status == wanted {
                return output;
            }
            sleep(Duration::from_millis(500)).await;
        }
        panic!("never {wanted}");
    };
    let event = |payload: &str| Request::SendEvent {
        kind: "x".into(),
        payload: payload.into(),
    };
    let starts = Arc::new(AtomicUsize::new(0));
    let indexed = Arc::new(Index::default());
    indexed.down.store(true, Ordering::SeqCst);
    let crypto = test_actor_crypto().await;
    let serving = {
        let (starts, indexed) = (starts.clone(), indexed.clone());
        move |name: &str| {
            let platform = Arc::new(Platform {
                index: indexed.clone(),
                ..Default::default()
            });
            let sandbox = Arc::new(engine(starts.clone()));
            host(
                name,
                Arc::new(SandboxExecutor::new(
                    sandbox,
                    platform,
                    bedrock_sim::harness::test_secret_resolver("eu"),
                )),
                crypto.clone(),
            )
        }
    };
    let (first, start, ran) = (compute(0), serving.clone(), starts.clone());
    first
        .spawn(async move {
            let host = start("first");
            let run = |request| call(&host, "tenant", request);
            let create = Request::Create {
                id: "one".into(),
                params: "1".into(),
                success_retention_ms: Some(60_000),
                error_retention_ms: None,
            };
            assert_eq!(run(create).await.unwrap(), Reply::Done);
            // Its commit alone starts it: no other call comes.
            sleep(Duration::from_secs(3)).await;
            assert_eq!(ran.load(Ordering::SeqCst), 1, "the alarm did not fire");
            until(&host, "running").await;
            // Another tenant sees and changes nothing.
            for request in [Request::Status, Request::Terminate] {
                assert_unsupported(
                    call(&host, "other", request).await,
                    "no actor namespace flow",
                );
            }

            // Paused in its step, which ends and is recorded. The event is kept meanwhile.
            run(Request::Pause).await.unwrap();
            run(event("2")).await.unwrap();
            assert_eq!(status(&host).await.0, "waitingForPause");
            until(&host, "paused").await;
            sleep(Duration::from_secs(5)).await;
            assert_eq!(status(&host).await.0, "paused");
            run(Request::Resume).await.unwrap();
            sleep(Duration::from_secs(3)).await;
            let (ended, output) = status(&host).await;
            assert_eq!(ended, "complete", "the alarm did not fire");
            assert!(output.contains(r#"["payload",2]"#), "{output}");
            assert_eq!(ran.load(Ordering::SeqCst), 1, "the recorded step ran again");

            // Restarted in its step: that one is stopped, and the new run does not wait for it.
            let awake = host.acquire(&flow()).await.unwrap();
            run(Request::Restart).await.unwrap();
            until(&host, "running").await;
            sleep(Duration::from_secs(1)).await;
            assert_eq!(ran.load(Ordering::SeqCst), 2);
            assert!(awake.serving(), "a restart stopped the run it began");
            let restarted = bedrock_lib::monotonic_now();
            run(Request::Restart).await.unwrap();
            while ran.load(Ordering::SeqCst) == 2 {
                status(&host).await;
                sleep(Duration::from_millis(200)).await;
            }
            assert!(
                restarted.elapsed() < Duration::from_secs(15),
                "{:?}",
                restarted.elapsed()
            );
            // Ended in its step: nothing goes on.
            run(Request::Terminate).await.unwrap();
            sleep(Duration::from_secs(40)).await;
            assert_eq!(status(&host).await.0, "terminated");
            assert_eq!(ran.load(Ordering::SeqCst), 3);

            // An event accepted while the step runs outlives the host.
            run(Request::Restart).await.unwrap();
            until(&host, "running").await;
            sleep(Duration::from_secs(1)).await;
            run(event("3")).await.unwrap();
        })
        .await
        .unwrap();
    Handle::current().kill(first.id());
    // Without an index the instance ran all the same. It appears once the index answers.
    assert!(indexed.log.lock().unwrap().is_empty());
    indexed.down.store(false, Ordering::SeqCst);
    let (second, start) = (compute(1), serving.clone());
    let accepted = second
        .spawn(async move {
            let host = start("second");
            let run = |request| call(&host, "tenant", request);
            let output = until(&host, "complete").await;
            assert!(output.contains(r#"["payload",3]"#), "{output}");

            // Stopped normally under callers that never pause. Paused, so that no event holds the gate and the stop meets
            // only calls beside it.
            run(Request::Restart).await.unwrap();
            until(&host, "waiting").await;
            run(Request::Pause).await.unwrap();
            assert_eq!(status(&host).await.0, "paused");
            // Half of the callers keep the actor they acquired before the stop.
            let early = host.acquire(&flow()).await.unwrap();
            let stopped = AtomicBool::new(false);
            let caller = async |n: usize| {
                let (mut accepted, mut redirected) = (0, 0);
                while !stopped.load(Ordering::SeqCst) {
                    for call in [event("4"), Request::Status] {
                        let sent = call == event("4");
                        let request = pb::InvokeRequest {
                            payload: serde_json::to_vec(&call).unwrap(),
                            owner: "tenant".into(),
                            rpc: RPC.into(),
                            ..Default::default()
                        };
                        let reply = if n % 2 == 0 {
                            early.request(request).await
                        } else {
                            match host.acquire(&flow()).await {
                                Ok(awake) => awake.request(request).await,
                                Err(error) => Err(error),
                            }
                        };
                        match reply {
                            Ok(_) => {
                                assert_eq!(redirected, 0, "served after the release");
                                accepted += u64::from(sent);
                            }
                            Err(Error::Redirect(_)) => {
                                redirected += 1;
                                // A redirect takes no time, and the simulation needs some to go on.
                                sleep(Duration::from_micros(100)).await;
                            }
                            Err(error) => panic!("neither accepted nor redirected: {error}"),
                        }
                    }
                }
                assert!(redirected > 0, "caller {n} was never redirected");
                accepted
            };
            let stop = async {
                sleep(Duration::from_millis(200)).await;
                let stopping = bedrock_lib::monotonic_now();
                host.stop().await;
                let took = stopping.elapsed();
                assert!(
                    took < Duration::from_secs(1),
                    "the callers held up the stop: {took:?}"
                );
                // Everyone meets the released actor too.
                sleep(Duration::from_millis(20)).await;
                stopped.store(true, Ordering::SeqCst);
            };
            let callers = futures_util::future::join_all((0..8).map(caller));
            let (accepted, ()) = futures_util::join!(callers, stop);
            accepted.into_iter().sum::<u64>()
        })
        .await
        .unwrap();
    assert!(accepted > 8, "only {accepted} events were sent");
    Handle::current().kill(second.id());
    let (third, start, index) = (compute(2), serving.clone(), indexed.clone());
    third
        .spawn(async move {
            let host = start("third");
            let waking = bedrock_lib::monotonic_now();
            call(&host, "tenant", Request::Resume).await.unwrap();
            let woke = waking.elapsed();
            assert!(
                woke < Duration::from_secs(2),
                "it waited {woke:?} for the lease"
            );
            let output = until(&host, "complete").await;
            let unread = accepted - 1;
            assert!(
                output.starts_with(&format!("[{unread},")),
                "{accepted} sent: {output}"
            );
            // Its retention ends, and the host dies while the entry is removed.
            for _ in 0..300 {
                if index.has("removing one") {
                    break;
                }
                // Keeps the actor awake, whose alarm does the work.
                drop(call(&host, "tenant", Request::Status).await);
                sleep(Duration::from_millis(500)).await;
            }
            assert!(index.has("add one") && index.has("removing one"));
            let gone = call(&host, "tenant", Request::Restart).await.unwrap();
            let missing = matches!(
                gone,
                Reply::Refused {
                    code: Refusal::Missing,
                    ..
                }
            );
            assert!(missing, "{gone:?}");
        })
        .await
        .unwrap();
    Handle::current().kill(third.id());
    assert!(!indexed.has("removed one"));
    compute(3)
        .spawn(async move {
            let host = serving("fourth");
            for _ in 0..300 {
                match call(&host, "tenant", Request::Status).await {
                    Err(Error::Volume(bedrock_compute::actors::volume::Error::Deleted)) => {
                        assert!(indexed.has("removed one"));
                        return;
                    }
                    _ => sleep(Duration::from_millis(500)).await,
                }
            }
            panic!("the actor was never deleted");
        })
        .await
        .unwrap();
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // As above: the scenario needs the stack.
#[test]
fn workflow_calls_commit_beside_a_running_step() {
    for seed in 1..=3 {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn(move || {
                let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
                runtime.set_time_limit(Duration::from_secs(600));
                runtime.block_on(workflow_calls());
                // A fresh cluster, whose instance the run above has deleted.
                let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
                runtime.set_time_limit(Duration::from_secs(600));
                runtime.block_on(workflow_without_a_worker(false));
                let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
                runtime.set_time_limit(Duration::from_secs(600));
                runtime.block_on(workflow_without_a_worker(true));
                let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
                runtime.set_time_limit(Duration::from_secs(600));
                runtime.block_on(workflow_retention_counts_from_its_commit());
            })
            .unwrap()
            .join()
            .unwrap_or_else(|failure| {
                eprintln!("Failed at seed {seed}");
                std::panic::resume_unwind(failure)
            });
    }
}

// A fresh test thread resets the simulator's seeded std map hashing, and debug-build futures need the stack.
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
fn run(seed: u64) -> u64 {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || {
            let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(300));
            runtime.block_on(scenario())
        })
        .unwrap()
        .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_SANDBOX_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test sandbox"
        );
        std::panic::resume_unwind(failure)
    })
}

#[test]
fn durable_objects_lose_no_acknowledged_write_and_workers_wake_no_actor() {
    let seeds = std::env::var("BEDROCK_SANDBOX_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3]);
    for seed in seeds {
        let trace = run(seed);
        assert_eq!(run(seed), trace, "seed {seed} did not replay its trace");
    }
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // The Worker's and the object's debug-build futures nest on one stack.
#[test]
fn objects_answer_only_their_namespace_owners_deployments() {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(|| {
            let mut runtime = Runtime::with_seed_and_config(1, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(300));
            runtime.block_on(ownership());
        })
        .unwrap()
        .join()
        .unwrap_or_else(|failure| std::panic::resume_unwind(failure));
}
