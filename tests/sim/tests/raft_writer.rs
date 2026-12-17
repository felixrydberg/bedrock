//! #75 / B-09b acceptance over three `bedrock-api` voters (`docs/spec/raft_writer.tla`). Writes carry idempotency keys
//! and are retried, on every voter in turn, until one answers. Each seed isolates the leader while it holds writes the
//! store has not published, so the isolated leader can neither commit nor publish; the majority elects a new leader
//! that takes writes within the election timeout plus its rebuild, keeps every acknowledged write, and answers every
//! retry with its original revision. A write still sent to the old leader after the failover, cut off or rejoined, is
//! refused with a 503 and never applied (#107 / B-66). Once it rejoined as a follower, the new leader is killed and
//! restarted, and the namespace still holds exactly one revision per write, gap-free. Runs in quorum and durable mode.
//! Replay one seed with `BEDROCK_RAFT_WRITER_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::node::{ApiConfig, RaftConfig};
use bedrock_lib::replication::writer::{Ack, Settings};
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_sim::harness;
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::net::NetSim;
use madsim::runtime::{Handle, NodeHandle};
use tokio::time::sleep;

const VOTERS: [&str; 3] = ["10.0.7.1", "10.0.7.2", "10.0.7.3"];
const TOKEN: &str = "simulation-writer-token";
const WRITES: usize = 30;
/// The longest election (20 ticks of 100 ms for voter 3) plus heartbeats, with room for the rebuild.
const FAILOVER: Duration = Duration::from_secs(10);

fn config(ip: &str, ack: Ack) -> ApiConfig {
    let mut cfg = harness::api(ip, TOKEN, "http://10.0.7.99:9000");
    cfg.node = harness::node(&format!("api-{ip}"), ip, "core-1a");
    cfg.node.location.region = "core".into();
    cfg.raft = RaftConfig {
        voters: harness::addresses(&VOTERS, 7000),
        writes: harness::addresses(&VOTERS, 7002),
        bootstrap: true,
        join: false,
        settings: Settings {
            ack,
            // Long enough that the isolated leader holds unpublished writes.
            persist_interval_ms: 2_000,
            truncate_entries: 8,
            ..Settings::default()
        },
    };
    cfg
}

fn spawn(ip: &str, ack: Ack) -> NodeHandle {
    let config = config(ip, ack);
    harness::spawn(&format!("api-{ip}"), ip, move || {
        bedrock_api::run(config.clone())
    })
}

/// One write to `addresses`, first answer that is not a follower's 503.
async fn put(addresses: &[String], key: &str, value: &str) -> Result<u64, String> {
    let path = format!("/v1/quicksilver/infrastructure/{key}");
    let body = Bytes::from(value.to_owned());
    let request = |address: &str| {
        hyper::Request::builder()
            .method("PUT")
            .uri(path.as_str())
            .header("host", address)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("idempotency-key", key)
            .body(Full::new(body.clone()))
            .map_err(|e| e.to_string())
    };
    let (status, body) =
        bedrock_lib::http::send_first(addresses, None, request, Duration::from_secs(3)).await?;
    let body = String::from_utf8_lossy(&body).into_owned();
    if status != hyper::StatusCode::OK {
        return Err(format!("{status}: {body}"));
    }
    body.trim().parse().map_err(|_| body)
}

/// Asserts that the only voter in `address` answers a write with a 503 rather than holding it until the caller gives up:
/// it knows it does not lead.
async fn refused(address: &[String], what: &str) {
    let answer = put(address, "stale", "never").await;
    assert!(
        answer.as_ref().is_err_and(|e| e.starts_with("503")),
        "{what} did not refuse a write: {answer:?}"
    );
}

/// Retries until committed, as a caller does with its idempotency key.
async fn commit(addresses: &[String], key: &str, value: &str) -> u64 {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(120);
    loop {
        match put(addresses, key, value).await {
            Ok(revision) => return revision,
            Err(error) => {
                assert!(
                    bedrock_lib::monotonic_now() < deadline,
                    "{key} never committed: {error}"
                );
                sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// Which voter serves, probed via a non-mutating `If-Match` check on the write endpoint.
async fn leader(not: Option<usize>) -> Option<usize> {
    for (i, ip) in VOTERS.iter().enumerate() {
        if Some(i) == not {
            continue;
        }
        let address = format!("{ip}:7002");
        let request = hyper::Request::builder()
            .method("PUT")
            .uri("/v1/quicksilver/infrastructure/probe")
            .header("host", &address)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("if-match", u64::MAX.to_string())
            .body(Full::new(Bytes::new()))
            .unwrap();
        if let Ok((hyper::StatusCode::PRECONDITION_FAILED, _)) =
            bedrock_lib::http::send(&address, None, request, Duration::from_secs(1)).await
        {
            return Some(i);
        }
    }
    None
}

async fn wait_for_leader(not: Option<usize>) -> usize {
    harness::until_some(
        "no leader",
        FAILOVER,
        Duration::from_millis(100),
        || async { leader(not).await },
    )
    .await
}

async fn scenario(ack: Ack) -> Vec<String> {
    let handle = Handle::current();
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let databases = Arc::new(MemoryFactory::default());
    let factory = databases.clone();
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || factory.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    let nodes: Vec<_> = VOTERS.iter().map(|ip| spawn(ip, ack)).collect();
    let client = handle
        .create_node()
        .name("client")
        .ip("10.0.7.90".parse().unwrap())
        .build();
    let all = harness::addresses(&VOTERS, 7002);
    client
        .spawn(async move {
            let mut trace = Vec::new();
            let mut acked = BTreeMap::new();
            let first = wait_for_leader(None).await;
            trace.push(format!("leader {first}"));
            for i in 0..WRITES / 2 {
                let key = format!("w{i}");
                acked.insert(key.clone(), commit(&all, &key, "v").await);
            }
            // Isolate the leader from the other voters, both ways, with writes it applied but the store has not
            // published. Clients still reach it, and it cannot commit without a majority.
            let started = bedrock_lib::monotonic_now();
            let old = nodes[first].id();
            let peers: Vec<_> = (0..VOTERS.len())
                .filter(|i| *i != first)
                .map(|i| nodes[i].id())
                .collect();
            for peer in &peers {
                NetSim::current().clog_link(old, *peer);
                NetSim::current().clog_link(*peer, old);
            }
            let isolated = vec![all[first].clone()];
            assert!(
                put(&isolated, "stale", "never").await.is_err(),
                "an isolated leader committed a write"
            );
            let others: Vec<String> = all
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != first)
                .map(|(_, address)| address.clone())
                .collect();
            let revision = commit(&others, &format!("w{}", WRITES / 2), "v").await;
            let failover = started.elapsed();
            assert!(failover < FAILOVER, "a new leader took {failover:?}");
            acked.insert(format!("w{}", WRITES / 2), revision);
            let second = wait_for_leader(Some(first)).await;
            trace.push(format!("leader {second}"));
            // A caller that still addresses the old leader after the failover is refused, never served (#107 / B-66).
            refused(&isolated, "the isolated old leader").await;
            for i in WRITES / 2 + 1..WRITES {
                let key = format!("w{i}");
                acked.insert(key.clone(), commit(&others, &key, "v").await);
            }
            // The old leader rejoins as a follower, which refuses writes too; then the new leader dies and restarts.
            for peer in &peers {
                NetSim::current().unclog_link(old, *peer);
                NetSim::current().unclog_link(*peer, old);
            }
            sleep(Duration::from_secs(1)).await;
            refused(&isolated, "the rejoined old leader").await;
            Handle::current().kill(nodes[second].id());
            let third = wait_for_leader(Some(second)).await;
            trace.push(format!("leader {third}"));
            Handle::current().restart(nodes[second].id());
            // Every retry answers its original revision; none applies again.
            for (key, revision) in &acked {
                assert_eq!(
                    commit(&all, key, "v").await,
                    *revision,
                    "{key} answered differently"
                );
            }
            let mut revisions: Vec<u64> = acked.values().copied().collect();
            revisions.sort();
            let expected: Vec<u64> = (1..=WRITES as u64).collect();
            assert_eq!(revisions, expected, "one revision per write, gap-free");
            let next = commit(&all, "after", "v").await;
            assert_eq!(next, WRITES as u64 + 1, "the stale write never committed");
            trace.push(format!("revisions 1..={next}"));
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64, ack: Ack) -> Vec<String> {
    std::thread::spawn(move || harness::run(seed, scenario(ack)))
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_RAFT_WRITER_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test raft_writer -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_RAFT_WRITER_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42])
}

#[test]
fn leader_failover_keeps_every_acknowledged_write_and_replays_per_seed() {
    for ack in [Ack::Quorum, Ack::Durable] {
        for seed in seeds() {
            let first = run(seed, ack);
            assert_eq!(first, run(seed, ack), "seed {seed} changed its trace");
            println!("raft_writer {ack:?} seed {seed}: {first:?}");
        }
    }
}
