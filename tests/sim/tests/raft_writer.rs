//! #75 / B-09b acceptance over three `bedrock-api` voters (`docs/spec/raft_writer.tla`). Writes carry idempotency keys
//! and are retried, on every voter in turn, until one answers. Each seed isolates the leader while it holds writes the
//! store has not published, so the isolated leader can neither commit nor publish; the majority elects a new leader
//! that takes writes within the election timeout plus its rebuild, keeps every acknowledged write, and answers every
//! retry with its original revision. The old leader then rejoins as a follower, the new leader is killed and restarted,
//! and the namespace still holds exactly one revision per write, gap-free. Runs in quorum and durable mode. Replay one
//! seed with `BEDROCK_RAFT_WRITER_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::node::{ApiConfig, Budget, Location, NodeConfig, RaftConfig};
use bedrock_lib::replication::writer::{Ack, Settings};
use bedrock_lib::s3::S3Config;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::net::NetSim;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use tokio::time::sleep;

const VOTERS: [&str; 3] = ["10.0.7.1", "10.0.7.2", "10.0.7.3"];
const TOKEN: &str = "simulation-writer-token";
const WRITES: usize = 30;
/// The longest election (20 ticks of 100 ms for voter 3) plus heartbeats, with room for the rebuild.
const FAILOVER: Duration = Duration::from_secs(10);

fn config(ip: &str, ack: Ack) -> ApiConfig {
    ApiConfig {
        node: NodeConfig {
            node_id: format!("api-{ip}"),
            location: Location {
                region: "core".into(),
                dc: "arn1".into(),
                cell: "core-1a".into(),
                failure_domain: String::new(),
            },
            listen: format!("{ip}:7000").parse().unwrap(),
            advertise: None,
            admin_listen: format!("{ip}:7001").parse().unwrap(),
            data_dir: format!("/data/api-{ip}").into(),
            budget: Budget::default(),
            tls: None,
        },
        write_listen: format!("{ip}:7002").parse().unwrap(),
        write_token: TOKEN.into(),
        retention: Default::default(),
        bulk_max_bytes: bedrock_lib::node::DEFAULT_BULK_MAX_BYTES,
        raft: RaftConfig {
            voters: VOTERS.iter().map(|ip| format!("{ip}:7000")).collect(),
            writes: VOTERS.iter().map(|ip| format!("{ip}:7002")).collect(),
            bootstrap: true,
            settings: Settings {
                ack,
                // Long enough that the isolated leader holds unpublished writes.
                persist_interval_ms: 2_000,
                truncate_entries: 8,
                ..Settings::default()
            },
        },
        s3: S3Config {
            endpoint: "http://10.0.7.99:9000".into(),
            bucket: "bedrock".into(),
            region: "us-east-1".into(),
            access_key_id: "sim".into(),
            secret_access_key: "sim".into(),
            max_attempts: 3,
            attempt_timeout_ms: 30_000,
        },
    }
}

fn spawn(ip: &str, ack: Ack) -> NodeHandle {
    let config = config(ip, ack);
    Handle::current()
        .create_node()
        .name(format!("api-{ip}"))
        .ip(ip.parse().unwrap())
        .init(move || {
            let config = config.clone();
            async move { bedrock_api::run(config).await.unwrap() }
        })
        .build()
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

/// Which voter serves, from its introspection.
async fn leader() -> Option<usize> {
    for (i, ip) in VOTERS.iter().enumerate() {
        let request = hyper::Request::builder()
            .uri("/introspect/writer")
            .header("host", *ip)
            .body(Full::new(Bytes::new()))
            .unwrap();
        if let Ok((_, body)) =
            bedrock_lib::http::send(&format!("{ip}:7001"), None, request, Duration::from_secs(1))
                .await
            && String::from_utf8_lossy(&body).contains(r#""serving":true"#)
        {
            return Some(i);
        }
    }
    None
}

async fn wait_for_leader(not: Option<usize>) -> usize {
    let deadline = bedrock_lib::monotonic_now() + FAILOVER;
    loop {
        if let Some(i) = leader().await
            && Some(i) != not
        {
            return i;
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "no leader within {FAILOVER:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }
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
    let all: Vec<String> = VOTERS.iter().map(|ip| format!("{ip}:7002")).collect();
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
            for i in WRITES / 2 + 1..WRITES {
                let key = format!("w{i}");
                acked.insert(key.clone(), commit(&others, &key, "v").await);
            }
            // The old leader rejoins as a follower; then the new leader dies and restarts.
            for peer in &peers {
                NetSim::current().unclog_link(old, *peer);
                NetSim::current().unclog_link(*peer, old);
            }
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
    std::thread::spawn(move || {
        Runtime::with_seed_and_config(seed, madsim::Config::default()).block_on(scenario(ack))
    })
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
