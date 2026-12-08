//! #87 / B-40 acceptance: a cell's relays report `full_replica` completeness of `quicksilver`. Killing an owner reports
//! the cell degraded at once and through the grace period, until its ranges are rebuilt on the others; then coverage and
//! redundancy are complete again. Runs the real relay, API and Quicksilver entry points. Replay one seed with
//! `BEDROCK_FULL_REPLICA_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_sim::harness;
use madsim::runtime::{Handle, NodeHandle};
use tokio::time::sleep;

const API: &str = "10.0.5.1";
const S3: &str = "http://10.0.5.99:9000";
const RELAYS: [&str; 3] = ["10.0.5.11", "10.0.5.12", "10.0.5.13"];
const OWNERS: [&str; 4] = ["10.0.5.21", "10.0.5.22", "10.0.5.23", "10.0.5.24"];
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const GRACE: Duration = Duration::from_secs(20);

/// The `quicksilver` completeness gauges a relay reports: `(complete, redundant, degraded)`, `None` before its first
/// report or while it cannot be reached.
async fn report(relay: &str) -> Option<(f64, f64, bool)> {
    let (_, body) = harness::http_send(
        &format!("{relay}:7001"),
        "GET",
        "/metrics",
        None,
        None,
        Vec::new(),
        Duration::from_secs(5),
    )
    .await
    .ok()?;
    let page = String::from_utf8(body.to_vec()).ok()?;
    let gauge = |name: &str| -> Option<f64> {
        page.lines()
            .filter(|line| line.starts_with(name) && line.contains(r#"dataset="quicksilver""#))
            .find_map(|line| line.rsplit(' ').next()?.parse().ok())
    };
    Some((
        gauge("bedrock_full_replica_complete_ratio")?,
        gauge("bedrock_full_replica_redundant_ratio")?,
        gauge("bedrock_full_replica_degraded")? == 1.0,
    ))
}

async fn until(what: &str, within: Duration, done: impl Fn(Option<(f64, f64, bool)>) -> bool) {
    let deadline = bedrock_lib::monotonic_now() + within;
    loop {
        let last = report(RELAYS[0]).await;
        if done(last) {
            return;
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "{what} within {within:?}; last report {last:?}"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

/// One `quicksilver` write through the API, retried with the same idempotency key until it commits.
async fn write(key: &str) {
    let within = Duration::from_secs(60);
    let deadline = bedrock_lib::monotonic_now() + within;
    let idempotency = format!("full-replica-{key}");
    let path = format!("/v1/quicksilver/infrastructure/{key}");
    loop {
        let last = match harness::http_send(
            &format!("{API}:7002"),
            "PUT",
            &path,
            Some(TOKEN),
            Some(&idempotency),
            key.as_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        {
            Ok((status, _)) if (200..300).contains(&status) => return,
            Ok((status, _)) => format!("HTTP {status}"),
            Err(error) => error,
        };
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "write {key} (idempotency key {idempotency}) within {within:?}; last {last}"
        );
        sleep(Duration::from_millis(200)).await;
    }
}

async fn scenario() -> Vec<String> {
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let namespaces = Arc::new(MemoryFactory::default());
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || namespaces.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    let handle = Handle::current();
    harness::spawn("api", API, || {
        bedrock_api::run(harness::api(API, TOKEN, S3))
    });
    for ip in RELAYS {
        harness::spawn(ip, ip, move || {
            bedrock_relay::run(harness::cell_relay(ip, CELL, &[API], &RELAYS, TOKEN, GRACE))
        });
    }
    let owners: Vec<NodeHandle> = OWNERS
        .iter()
        .enumerate()
        .map(|(i, ip)| {
            let name = format!("quicksilver-{}", i + 1);
            let config = harness::service(&name, ip, CELL, &RELAYS, API, &["quicksilver"]);
            harness::spawn(&name, ip, move || bedrock_quicksilver::run(config.clone()))
        })
        .collect();
    let victim = owners[3].id();
    // Admin pages and the API are reached from a client process.
    let client = handle
        .create_node()
        .name("client")
        .ip("10.0.5.90".parse().unwrap())
        .build();
    client
        .spawn(async move { check(handle, victim).await })
        .await
        .unwrap()
}

async fn check(handle: Handle, victim: madsim::task::NodeId) -> Vec<String> {
    let started = bedrock_lib::monotonic_now();
    let mut trace = Vec::new();
    let mut mark = |event: &str| trace.push(format!("{} {event}", started.elapsed().as_millis()));
    let complete = |r: Option<(f64, f64, bool)>| r == Some((1.0, 1.0, false));

    until(
        "four owners cover every range three times",
        Duration::from_secs(120),
        complete,
    )
    .await;
    mark("complete");
    for key in ["routing/a", "routing/b", "ownership/c", "config/d"] {
        write(key).await;
    }
    mark("written");

    // A killed owner stops holding at once: its ranges lose a copy, but every key is still held.
    handle.kill(victim);
    let killed = bedrock_lib::monotonic_now();
    until("degraded after the kill", Duration::from_secs(10), |r| {
        r.is_some_and(|(complete, _, degraded)| complete == 1.0 && degraded)
    })
    .await;
    mark("degraded");

    // Nothing is rebuilt within the grace period, so the cell stays degraded.
    sleep(
        (killed + GRACE - Duration::from_secs(2))
            .saturating_duration_since(bedrock_lib::monotonic_now()),
    )
    .await;
    let (_, redundant, degraded) = report(RELAYS[0]).await.unwrap();
    assert!(
        degraded && redundant < 1.0,
        "degraded through the grace period"
    );
    mark("still degraded");

    // After the grace period the others rebuild its ranges, and the cell is complete again.
    until(
        "rebuilt on the other owners",
        GRACE + Duration::from_secs(120),
        |r| complete(r) && bedrock_lib::monotonic_now() >= killed + GRACE,
    )
    .await;
    mark("rebuilt");
    trace
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::spawn(move || harness::run(seed, scenario()))
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_FULL_REPLICA_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test full_replica -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

#[test]
fn a_killed_owner_is_degraded_until_rebuilt_and_replays_per_seed() {
    let seeds = std::env::var("BEDROCK_FULL_REPLICA_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("full_replica seed {seed}: {first:?}");
    }
}
