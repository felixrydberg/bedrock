//! #118 / S-10: customer code through the sandbox executor on the actor host, against three `bedrock-volume` slots.
//!
//! - A Durable Object's SQL ops commit before its answer leaves: killing its host mid-request loses no acknowledged
//!   write, and a new host wakes it from the slots.
//! - Concurrent events on one object never interleave inside a storage transaction.
//! - A stateless Worker request runs the same bundle through the same adapter and wakes no actor.
//! - A seed replays its trace.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::volume::{Host, Slot};
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, RustExecutor};
use bedrock_compute::sandbox::test::TestSandbox;
use bedrock_compute::sandbox::{
    Call, HostChannel, HostOp, HostReply, SandboxExecutor, Services, Statement, Target,
};
use bedrock_lib::actors::{ActorNamespace, Kind};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::Hash;
use bedrock_lib::deploy::Deployment;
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
    async fn deployment(&self, worker: &str, _: &str, _: u64) -> Result<Deployment, Error> {
        assert_eq!(worker, "w");
        Ok(Deployment {
            bundle: Hash::of(BUNDLE).0.to_vec(),
            ..Default::default()
        })
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(BUNDLE))
    }
    async fn call(&self, _: pb::Actor, _: Vec<u8>) -> Result<Vec<u8>, Error> {
        unreachable!("the counter has no bindings")
    }
}

/// The counter's code: an object inserts a row and answers the row count in one transaction; the Worker answers
/// without storage.
fn sandbox() -> TestSandbox {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        BUNDLE.to_vec(),
        Arc::new(|target, _call: Call, host: Arc<dyn HostChannel>| {
            async move {
                if target == Target::Worker {
                    return Ok(pb::HttpResponse {
                        status: 200,
                        body: b"worker".to_vec(),
                        ..Default::default()
                    });
                }
                let statements = [
                    "CREATE TABLE IF NOT EXISTS c (n INTEGER)",
                    "INSERT INTO c VALUES (1)",
                    "SELECT count(*) FROM c",
                ]
                .map(|sql| Statement {
                    sql: sql.into(),
                    params: vec![],
                })
                .into();
                let HostReply::Json(results) = host
                    .handle(HostOp::Sql { statements }, Bytes::new())
                    .await?
                else {
                    unreachable!()
                };
                let count = results[2]["rows"][0][0].as_u64().unwrap();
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
    Arc::new(SandboxExecutor::new(sandbox, Arc::new(Platform)))
}

fn host(name: &str, executor: Arc<SandboxExecutor>) -> ActorHost {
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
    )
}

fn compute(n: usize) -> NodeHandle {
    Handle::current()
        .create_node()
        .name(format!("compute-{n}"))
        .ip(format!("10.0.0.{}", n + 10).parse().unwrap())
        .build()
}

/// One request to the object, retried while a previous holder's lease is live; its count.
async fn count(host: &ActorHost) -> Result<u64, Error> {
    let request = pb::HttpRequest {
        method: "POST".into(),
        url: "https://object/".into(),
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
    first.spawn(async move {
        let host = host("first", executor(Arc::new(sandbox())));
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
            let host = host("second", executor.clone());
            let woken = eventually(&host).await;
            // Two concurrent events: the input gate runs their transactions one after the other.
            let (x, y) = tokio::join!(count(&host), count(&host));
            let mut both = [x.unwrap(), y.unwrap()];
            both.sort();
            assert_eq!(both, [woken + 1, woken + 2]);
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
            "Replay: seed {seed}, RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test sandbox"
        );
        std::panic::resume_unwind(failure)
    })
}

#[test]
fn durable_objects_lose_no_acknowledged_write_and_workers_wake_no_actor() {
    let traces: Vec<u64> = (1..=3).map(run).collect();
    for (seed, trace) in (1..=3).zip(&traces) {
        assert_eq!(run(seed), *trace, "seed {seed} did not replay its trace");
    }
}
