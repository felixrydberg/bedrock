//! #108 / B-67 acceptance over three founding `bedrock-api` voters in failure domains a, b and c, and a fourth node in
//! domain a that starts with `raft.join` (`docs/spec/raft_members.tla`). Each seed:
//! - isolates a follower, then a second one, for longer than any grace period: writes stop without a majority, and no
//!   node's members change;
//! - checks each refusal: a learner that has not caught up, a reachable voter that is not drained, a removal that would
//!   leave domain a with a majority, and (last) the minimum of two voters;
//! - adds the fourth node as a learner and promotes it once caught up;
//! - forces that removal of a cut-off voter while killing the leader, then retries it until it applies: every node
//!   ends with the same members;
//! - restarts the removed voter, which never learned of its removal; it never leads, while writes keep committing one
//!   revision each, gap-free;
//! - removes the drained leader, which first hands leadership to a caught-up voter.
//!
//! Replay one seed with `BEDROCK_RAFT_MEMBERS_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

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
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::{Handle, NodeHandle, Runtime};
use tokio::time::sleep;

const NODES: [&str; 4] = ["10.0.8.1", "10.0.8.2", "10.0.8.3", "10.0.8.4"];
const DOMAINS: [&str; 4] = ["a", "b", "c", "a"];
const FOUNDING: usize = 3;
const TOKEN: &str = "simulation-writer-token";
const CONTROL: &str = "simulation-control-token";
/// Longer than any election and rebuild.
const SETTLE: Duration = Duration::from_secs(15);
/// Longer than relay membership's grace period: a voter stays a voter however long it is away.
const PARTITION: Duration = Duration::from_secs(60);

fn config(i: usize) -> ApiConfig {
    let ip = NODES[i];
    ApiConfig {
        node: NodeConfig {
            node_id: format!("api-{ip}"),
            location: Location {
                region: "core".into(),
                dc: "arn1".into(),
                cell: "core-1a".into(),
                failure_domain: DOMAINS[i].into(),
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
        control_token: Some(CONTROL.into()),
        retention: Default::default(),
        bulk_max_bytes: bedrock_lib::node::DEFAULT_BULK_MAX_BYTES,
        rate_limits: Vec::new(),
        relays: vec![format!("{ip}:7000")],
        crypto: bedrock_lib::crypto::CryptoConfig::from_providers(
            bedrock_sim::harness::sim_providers("core").1,
        ),
        keys: None,
        raft: RaftConfig {
            voters: NODES[..FOUNDING]
                .iter()
                .map(|ip| format!("{ip}:7000"))
                .collect(),
            writes: NODES[..FOUNDING]
                .iter()
                .map(|ip| format!("{ip}:7002"))
                .collect(),
            bootstrap: i < FOUNDING,
            join: i >= FOUNDING,
            settings: Settings {
                ack: Ack::Quorum,
                truncate_entries: 8,
                min_voters: 2,
                ..Settings::default()
            },
        },
        s3: S3Config {
            endpoint: "http://10.0.8.99:9000".into(),
            bucket: "bedrock".into(),
            region: "us-east-1".into(),
            access_key_id: "sim".into(),
            secret_access_key: "sim".into(),
            max_attempts: 3,
            attempt_timeout_ms: 30_000,
        },
    }
}

fn spawn(i: usize) -> NodeHandle {
    let config = config(i);
    Handle::current()
        .create_node()
        .name(format!("api-{}", NODES[i]))
        .ip(NODES[i].parse().unwrap())
        .init(move || {
            let config = config.clone();
            async move { bedrock_api::run(config).await.unwrap() }
        })
        .build()
}

fn writes() -> Vec<String> {
    NODES.iter().map(|ip| format!("{ip}:7002")).collect()
}

/// One request to `addresses` with `token`; the first answer that is not a 503.
async fn call(
    addresses: &[String],
    method: &str,
    path: &str,
    token: &str,
    body: &str,
    key: Option<&str>,
) -> Result<(u16, String), String> {
    let body = Bytes::from(body.to_owned());
    let request = |address: &str| {
        let mut request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header("host", address)
            .header("authorization", format!("Bearer {token}"));
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        request
            .body(Full::new(body.clone()))
            .map_err(|e| e.to_string())
    };
    let (status, body) =
        bedrock_lib::http::send_first(addresses, None, request, Duration::from_secs(3)).await?;
    Ok((status.as_u16(), String::from_utf8_lossy(&body).into_owned()))
}

/// Retries a write with its idempotency key until committed.
async fn commit(key: &str) -> u64 {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(120);
    let path = format!("/v1/quicksilver/infrastructure/{key}");
    loop {
        match call(&writes(), "PUT", &path, TOKEN, "v", Some(key)).await {
            Ok((200, body)) => return body.trim().parse().unwrap(),
            other => assert!(
                bedrock_lib::monotonic_now() < deadline,
                "{key} never committed: {other:?}"
            ),
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// A membership command, retried while the group answers 503; returns the status and body of the first other answer.
async fn control(method: &str, path: &str, body: &str) -> (u16, String) {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(120);
    loop {
        if let Ok((status, body)) = call(&writes(), method, path, CONTROL, body, None).await
            && status != 503
        {
            return (status, body);
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "{method} {path} never answered"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

/// Node `i`'s own view of the members, as `id:voter` pairs.
async fn members(i: usize) -> Option<String> {
    let address = [format!("{}:7002", NODES[i])];
    let (status, body) = call(&address, "GET", "/control/raft", CONTROL, "", None)
        .await
        .ok()?;
    let view: serde_json::Value = serde_json::from_str(&body).ok()?;
    (status == 200).then(|| {
        view["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| format!("{}:{}", m["id"], if m["voter"] == true { "v" } else { "l" }))
            .collect::<Vec<_>>()
            .join(",")
    })
}

/// Which node serves writes, probed via a non-mutating `If-Match` check on the write endpoint.
async fn leader() -> Option<usize> {
    for (i, ip) in NODES.iter().enumerate() {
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

async fn wait_for_leader() -> usize {
    let deadline = bedrock_lib::monotonic_now() + SETTLE;
    loop {
        if let Some(i) = leader().await {
            return i;
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "no leader within {SETTLE:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

/// Waits until every node in `nodes` reports `expected`.
async fn converge(nodes: &[usize], expected: &str) {
    let deadline = bedrock_lib::monotonic_now() + SETTLE;
    for i in nodes {
        loop {
            let seen = members(*i).await;
            if seen.as_deref() == Some(expected) {
                break;
            }
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "node {i} reports {seen:?}, not {expected}"
            );
            sleep(Duration::from_millis(200)).await;
        }
    }
}

fn isolate(nodes: &[NodeHandle], i: usize, clogged: bool) {
    for (j, other) in nodes.iter().enumerate() {
        if i != j {
            let net = NetSim::current();
            if clogged {
                net.clog_link(nodes[i].id(), other.id());
                net.clog_link(other.id(), nodes[i].id());
            } else {
                net.unclog_link(nodes[i].id(), other.id());
                net.unclog_link(other.id(), nodes[i].id());
            }
        }
    }
}

async fn scenario() -> Vec<String> {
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
    let nodes: Vec<_> = (0..NODES.len()).map(spawn).collect();
    let client = handle
        .create_node()
        .name("client")
        .ip("10.0.8.90".parse().unwrap())
        .build();
    client
        .spawn(async move {
            let mut trace = Vec::new();
            let mut revisions = Vec::new();
            let founding = "1:v,2:v,3:v";
            let first = wait_for_leader().await;
            trace.push(format!("leader {first}"));
            for i in 0..5 {
                revisions.push(commit(&format!("w{i}")).await);
            }

            // A long partition changes no voters: first a follower, then a second one, which stops writes.
            let followers: Vec<usize> = (0..FOUNDING).filter(|i| *i != first).collect();
            isolate(&nodes, followers[0], true);
            for i in 5..10 {
                revisions.push(commit(&format!("w{i}")).await);
            }
            sleep(PARTITION).await;
            converge(&[first], founding).await;
            isolate(&nodes, followers[1], true);
            let path = "/v1/quicksilver/infrastructure/stalled";
            let stalled = call(
                &writes()[..FOUNDING],
                "PUT",
                path,
                TOKEN,
                "v",
                Some("stalled"),
            )
            .await;
            assert!(
                !matches!(stalled, Ok((200, _))),
                "a minority committed: {stalled:?}"
            );
            sleep(PARTITION).await;
            isolate(&nodes, followers[0], false);
            isolate(&nodes, followers[1], false);
            // The refused write may still commit from the old leader's log; its retry answers either way.
            revisions.push(commit("stalled").await);
            converge(&[0, 1, 2], founding).await;
            trace.push(format!("after partitions: {founding}"));

            // A learner is promoted only once caught up: unreachable, it holds nothing.
            isolate(&nodes, 3, true);
            let add = r#"{"address": "10.0.8.4:7000", "write": "10.0.8.4:7002"}"#;
            let (status, body) = control("POST", "/control/raft/members", add).await;
            assert_eq!(status, 200, "{body}");
            let (status, body) = control("POST", "/control/raft/members/4/promote", "").await;
            assert_eq!(status, 409, "{body}");
            assert!(body.contains("caught up"), "{body}");
            isolate(&nodes, 3, false);
            let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(120);
            loop {
                let (status, body) = control("POST", "/control/raft/members/4/promote", "").await;
                match status {
                    200 => break,
                    409 if body.contains("caught up") => {
                        assert!(
                            bedrock_lib::monotonic_now() < deadline,
                            "the learner never caught up: {body}"
                        );
                        sleep(Duration::from_millis(500)).await;
                    }
                    _ => panic!("promotion answered {status}: {body}"),
                }
            }
            let four = "1:v,2:v,3:v,4:v";
            converge(&[0, 1, 2, 3], four).await;
            trace.push(format!("promoted: {four}"));
            revisions.push(commit("w10").await);

            // Removing a founding voter of domain b or c that does not lead.
            let leading = wait_for_leader().await;
            let victim = if leading == 1 { 2 } else { 1 };
            let id = victim + 1;
            let removal = format!("/control/raft/members/{id}");
            let (status, body) = control("DELETE", &removal, "").await;
            assert_eq!(status, 409, "{body}");
            assert!(body.contains("reachable"), "{body}");
            let (status, body) = control("POST", &format!("{removal}/drain"), "").await;
            assert_eq!(status, 200, "{body}");
            let (status, body) = control("DELETE", &removal, "").await;
            assert_eq!(status, 409, "{body}");
            assert!(body.contains("failure domain"), "{body}");

            // Forced, as for a lost node, while the leader dies: once retried, every node holds one membership. The
            // victim is cut off, so it never learns it was removed.
            isolate(&nodes, victim, true);
            let forced = format!("{removal}?force=true");
            let leading = wait_for_leader().await;
            let racing = tokio::spawn({
                let forced = forced.clone();
                async move { call(&writes(), "DELETE", &forced, CONTROL, "", None).await }
            });
            // The seed decides whether the leader dies before, while or after it commits the removal.
            sleep(Duration::from_millis(thread_rng().gen_range(0..400))).await;
            Handle::current().kill(nodes[leading].id());
            let raced = match racing.await.unwrap() {
                Ok((200, _)) => "applied before the crash",
                _ => "cut off by the crash",
            };
            trace.push(format!("racing removal {raced}"));
            // With the victim cut off, the group needs the dead leader back for a majority of four.
            Handle::current().restart(nodes[leading].id());
            let (status, body) = control("DELETE", &forced, "").await;
            assert_eq!(status, 200, "{body}");
            let remaining: Vec<String> = (1..=4)
                .filter(|v| *v != id)
                .map(|v| format!("{v}:v"))
                .collect();
            let remaining = remaining.join(",");
            let live: Vec<usize> = (0..4).filter(|i| *i != victim).collect();
            converge(&live, &remaining).await;
            trace.push(format!("killed {leading} during removal: {remaining}"));

            // The removed voter restarts and returns, still believing it votes: the group refuses its packets, so it
            // never leads, and writes go on.
            Handle::current().kill(nodes[victim].id());
            Handle::current().restart(nodes[victim].id());
            isolate(&nodes, victim, false);
            for i in 11..20 {
                revisions.push(commit(&format!("w{i}")).await);
                assert_ne!(leader().await, Some(victim), "a removed voter leads");
            }
            sleep(SETTLE).await;
            assert_ne!(leader().await, Some(victim), "a removed voter leads");

            // Removing the drained leader moves leadership to a caught-up voter first; the retry removes it. One
            // failure domain already held a majority, so this removal may keep it.
            let leading = wait_for_leader().await;
            let removal = format!("/control/raft/members/{}", leading + 1);
            let (status, body) = control("POST", &format!("{removal}/drain"), "").await;
            assert_eq!(status, 200, "{body}");
            let (status, body) = control("DELETE", &removal, "").await;
            assert_eq!(status, 200, "{body}");
            let two: Vec<String> = (1..=4)
                .filter(|v| *v != id && *v != leading + 1)
                .map(|v| format!("{v}:v"))
                .collect();
            let two = two.join(",");
            let live: Vec<usize> = (0..4).filter(|i| *i != victim && *i != leading).collect();
            converge(&live, &two).await;
            trace.push(format!("removed leader {leading}: {two}"));
            revisions.push(commit("w20").await);
            assert!(
                ![Some(victim), Some(leading)].contains(&leader().await),
                "a removed voter leads"
            );

            // The minimum of two voters stays, forced or not.
            let last = format!("/control/raft/members/{}?force=true", live[0] + 1);
            let (status, body) = control("DELETE", &last, "").await;
            assert_eq!(status, 409, "{body}");
            assert!(body.contains("minimum"), "{body}");
            revisions.push(commit("w21").await);
            revisions.sort();
            let expected: Vec<u64> = (1..=revisions.len() as u64).collect();
            assert_eq!(revisions, expected, "one revision per write, gap-free");
            trace.push(format!("revisions 1..={}", revisions.len()));
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::spawn(move || {
        Runtime::with_seed_and_config(seed, madsim::Config::default()).block_on(scenario())
    })
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_RAFT_MEMBERS_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test raft_members -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_RAFT_MEMBERS_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42])
}

#[test]
fn voters_change_only_by_checked_command_and_replay_per_seed() {
    for seed in seeds() {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("raft_members seed {seed}: {first:?}");
    }
}
