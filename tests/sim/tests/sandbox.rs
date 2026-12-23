//! #118 / S-10: customer code through the sandbox executor on the actor host, against three `bedrock-volume` slots.
//!
//! - A Durable Object's SQL ops commit before its answer leaves: killing its host mid-request loses no acknowledged
//!   write, and a new host wakes it from the slots.
//! - Concurrent events on one object never interleave inside a storage transaction.
//! - A stateless Worker request runs the same bundle through the same adapter and wakes no actor.
//! - An alarm handler that sets its own time again is not cleared after it.
//! - A Durable Object's failed KV binding write is an exception: caught, the event answers; uncaught, only that event
//!   fails. Either way its storage writes stay (#191 / S-24).
//! - A seed replays its trace.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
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
use bedrock_lib::deploy::{Binding, Deployment, Settings};
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::sim::{Fingerprint, SimEngine};
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume::volume_server::VolumeServer;
use bedrock_lib::volume::{self as pb};
use bedrock_volume::serve::Service;
use bedrock_volume::store::Store;
use futures_util::FutureExt;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use prost::bytes::Bytes;
use tokio::time::sleep;

const SLOT_IPS: [&str; 3] = ["10.0.1.1", "10.0.1.2", "10.0.1.3"];
const CELLS: [&str; 3] = ["cell-1", "cell-2", "cell-3"];
const BUNDLE: &[u8] = b"counter";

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

/// Namespace `ns` runs class `Counter` of Worker `w`, whose active deployment is the `counter` bundle.
struct Platform;

#[async_trait]
impl Services for Platform {
    async fn namespace(&self, id: &str) -> Result<ActorNamespace, Error> {
        assert_eq!(id, "ns");
        Ok(ActorNamespace {
            format_version: 1,
            worker: "w".into(),
            class: "Counter".into(),
            kind: Kind::Do as i32,
        })
    }
    async fn deployment(
        &self,
        worker: &str,
        _: &str,
        _: u64,
    ) -> Result<(String, Deployment, u64), Error> {
        assert_eq!(worker, "w");
        let record = Deployment {
            bundle: Hash::of(BUNDLE).0.to_vec(),
            settings: Settings {
                bindings: vec![Binding {
                    name: "KV".into(),
                    kv: "kv-ns".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec(),
            owner: "tenant".into(),
            ..Default::default()
        };
        Ok(("d".into(), record, 0))
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(BUNDLE))
    }
    async fn call(&self, _: pb::Actor, _: Vec<u8>) -> Result<Vec<u8>, Error> {
        unreachable!("the counter has no actor bindings")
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
                let url = match call {
                    Call::Alarm(at) => {
                        let runs = sql(&*host, &ALARMS).await?;
                        if runs[2]["rows"][0][0] == 1 {
                            let rearm = HostOp::SetAlarm { at: Some(at) };
                            host.handle(rearm, Bytes::new()).await?;
                        }
                        return Ok(pb::HttpResponse::default());
                    }
                    Call::Fetch(request) => request.url,
                };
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
                if target == Target::Worker {
                    return Ok(pb::HttpResponse {
                        status: 200,
                        body: b"worker".to_vec(),
                        ..Default::default()
                    });
                }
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

fn executor(sandbox: Arc<TestSandbox>) -> Arc<SandboxExecutor> {
    Arc::new(SandboxExecutor::new(
        sandbox,
        Arc::new(Platform),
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
    let reply = host
        .acquire(&object())
        .await?
        .invoke(request.encode_to_vec())
        .await?;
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
            // A Worker request: same bundle, same adapter, no actor.
            let mut worker = executor
                .start(ExecutionSpec::Worker {
                    worker: "w".into(),
                    deployment: String::new(),
                    min_revision: 0,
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

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> u64 {
    std::thread::spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.set_time_limit(Duration::from_secs(300));
        runtime.block_on(scenario())
    })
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
