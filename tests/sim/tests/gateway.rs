//! #89 / B-57 part 1 acceptance: routing between cells through `bedrock-gateway`. One DC with two cells, each with
//! cell relays, Quicksilver owners and a cell Gateway, under two DC relays with a DC Gateway. A node in cell a reads a
//! key of cell b with no table or relay of cell b: the shared client finds the DC's Gateways in Quicksilver, the DC
//! Gateway learns cell b from `Relay.Cells`, resolves its Gateways with `Relay.Routes` and forwards, and cell b's
//! Gateway reads its holders, for a key and for a list. A read inside cell a passes no Gateway. Once the DC Gateway is
//! killed, the client falls back to the region's Gateway, which walks region relays, then DC relays. Replay one seed
//! with `BEDROCK_GATEWAY_SEED=42` and the documented simulation flags.
//!
//! #140 / B-57b acceptance, in the same topology without Quicksilver: cell a's Gateway proves `auth/keys` current
//! through its relays and stays fresh. Once both DC relays are cut off from the region relay, the cell relays still
//! look healthy and keep the Gateway's session alive, yet the Gateway reports itself not fresh within 30 seconds and
//! stays so; once healed it is fresh again. A public listener flooded to its limit refuses further connections while
//! the internal listener keeps serving. Replay one seed with `BEDROCK_GATEWAY_FRESH_SEED=42`.
//!
//! #90 / B-42 acceptance, with a Gateway in each cell: a key written to `auth/keys` is admitted at both, and once
//! revoked is rejected at both within 30 seconds. Behind relays cut off from the writer, an unrevoked key is rejected
//! within 30 seconds, and a Gateway restarted there keeps the key in its durable copy yet still rejects it until a new
//! proof arrives after healing. Each Gateway's verdict is [`Gateway::check`]'s: fresh (`gateway_fresh`) and
//! [`bedrock_lib::auth::check`] on its own `auth` engine. Replay one seed with `BEDROCK_GATEWAY_KEYS_SEED=42`.
//!
//! #107 / B-66, in the same topology: S3 becomes unreachable while every relay stays healthy. The writer can no longer
//! prove it owns `auth/keys`, so the Gateway fails closed within 30 seconds and admits nothing while S3 is down; a
//! write is not acknowledged, to an open namespace or to one the writer must first open; holders keep serving what was
//! acknowledged, never a read above it. Once S3 is back the Gateway admits the key again and each write's retry gets the
//! one revision after the last acknowledged one. Replay one seed with `BEDROCK_GATEWAY_S3_SEED=42`.
#![cfg(madsim)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bedrock_gateway::GatewayConfig;
use bedrock_lib::admin::Admin;
use bedrock_lib::auth;
use bedrock_lib::client::{Client, Location as Target, gateways_key};
use bedrock_lib::node::{ApiConfig, RelayConfig, ServiceConfig, Tier};
use bedrock_lib::replication::pb;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, SimFactory, StoreFault};
use bedrock_lib::transport::Peers;
use bedrock_sim::harness::{self, spawn};
use madsim::net::NetSim;
use madsim::runtime::Handle;
use prost::Message;
use tokio::time::sleep;

const API: &str = "10.0.7.1";
const S3: &str = "http://10.0.7.99:9000";
const TOKEN: &str = "simulation-writer-token";
const GRACE: Duration = Duration::from_secs(20);
const REGION_RELAY: &str = "10.0.7.3";
const DC_RELAYS: [&str; 2] = ["10.0.7.5", "10.0.7.6"];
const DC_GATEWAY: &str = "10.0.7.71";
const REGION_GATEWAY: &str = "10.0.7.72";
/// Per cell: relays, Quicksilver owners and the cell Gateway.
const CELLS: [(&str, [&str; 3], [&str; 2], &str); 2] = [
    (
        "eu-1a",
        ["10.0.7.11", "10.0.7.12", "10.0.7.13"],
        ["10.0.7.21", "10.0.7.22"],
        "10.0.7.31",
    ),
    (
        "eu-1b",
        ["10.0.7.41", "10.0.7.42", "10.0.7.43"],
        ["10.0.7.51", "10.0.7.52"],
        "10.0.7.61",
    ),
];

/// Cell b's `bedrock-cdn` nodes, for a readiness ask forwarded between cells (#93 / B-45).
const FAR_CDN: [&str; 2] = ["10.0.7.53", "10.0.7.54"];

fn addresses(ips: &[&str]) -> Vec<String> {
    harness::addresses(ips, 7000)
}

fn api() -> ApiConfig {
    harness::api(API, TOKEN, S3)
}

fn region_relay() -> RelayConfig {
    harness::upper_relay(REGION_RELAY, Tier::Region, &[API], &[])
}

fn dc_relay(ip: &str) -> RelayConfig {
    harness::upper_relay(ip, Tier::Dc, &[REGION_RELAY], &DC_RELAYS)
}

fn cell_relay(ip: &str, cell: &str, relays: &[&str]) -> RelayConfig {
    harness::cell_relay(ip, cell, &DC_RELAYS, relays, TOKEN, GRACE)
}

fn quicksilver(name: &str, ip: &str, cell: &str, relays: &[&str]) -> ServiceConfig {
    harness::service(name, ip, cell, relays, API, &["quicksilver"])
}

fn gateway(name: &str, ip: &str, cell: &str, relays: &[&str]) -> GatewayConfig {
    GatewayConfig {
        node: harness::node(name, ip, cell),
        relays: addresses(relays),
        internal_limit: bedrock_gateway::INTERNAL_LIMIT,
        public_listen: format!("{ip}:7080").parse().unwrap(),
        public_limit: bedrock_gateway::PUBLIC_LIMIT,
        rate_limits: Vec::new(),
        actor_cache: bedrock_gateway::actors::CACHE,
        sockets: Default::default(),
        deployments_domain: None,
        asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
        api_host: None,
        api: Vec::new(),
        write_token: None,
    }
}

/// Writes `value` at `key` of `quicksilver/infrastructure`, returning the committed revision.
async fn put(key: &[u8], value: Vec<u8>) -> Option<u64> {
    put_in("quicksilver/infrastructure", key, value).await
}

/// Writes `value` at `key` of `scope` (`{dataset}/{namespace}`), returning the committed revision.
async fn put_in(scope: &str, key: &[u8], value: Vec<u8>) -> Option<u64> {
    let key = String::from_utf8(key.to_vec()).unwrap();
    put_as(scope, &key, value, &key).await
}

/// [`put_in`] under its own idempotency key, for a second write to the same key.
async fn put_as(scope: &str, key: &str, value: Vec<u8>, idempotency: &str) -> Option<u64> {
    match harness::http_send(
        &format!("{API}:7002"),
        "PUT",
        &format!("/v1/{scope}/{key}"),
        Some(TOKEN),
        Some(idempotency),
        value,
        Duration::from_secs(30),
    )
    .await
    {
        Ok((status, body)) if (200..300).contains(&status) => {
            std::str::from_utf8(&body).ok()?.trim().parse().ok()
        }
        // A write refused for what it says never commits, which would pass for one an outage held back.
        Ok((status, body)) if (400..500).contains(&status) => {
            panic!("{scope}/{key} refused with {status}: {body:?}")
        }
        _ => None,
    }
}

/// The `/metrics` page of the process at `ip`.
async fn metrics(ip: &str) -> String {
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
    .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

/// `gateway_requests` served for Quicksilver by the Gateway at `ip`, in `role`.
async fn served(ip: &str, role: &str) -> u64 {
    let wanted = format!(
        r#"bedrock_gateway_requests_total{{role="{role}",service="quicksilver",outcome="served"}} "#
    );
    metrics(ip)
        .await
        .lines()
        .find_map(|line| line.strip_prefix(&wanted)?.parse().ok())
        .unwrap_or(0)
}

/// A counter or gauge of the process at `ip`, 0 when absent.
async fn value(ip: &str, name: &str) -> u64 {
    metrics(ip)
        .await
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name} "))?.parse().ok())
        .unwrap_or(0)
}

async fn fresh(ip: &str) -> bool {
    value(ip, "bedrock_gateway_fresh").await == 1
}

async fn until<T, F: Future<Output = Option<T>>>(
    what: &str,
    within: Duration,
    attempt: impl Fn() -> F,
) -> T {
    let deadline = bedrock_lib::monotonic_now() + within;
    loop {
        let done = attempt().await;
        // Checked after the attempt too, so a success observed past the deadline still fails.
        assert!(
            bedrock_lib::monotonic_now() <= deadline,
            "{what} within {within:?}"
        );
        if let Some(done) = done {
            return done;
        }
        sleep(Duration::from_millis(500)).await;
    }
}

fn hooks() -> Arc<Disks> {
    hooks_with(Arc::default())
}

/// [`hooks`] with an object store that fails every call while `s3_down` is set.
fn hooks_with(s3_down: Arc<AtomicBool>) -> Arc<Disks> {
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let databases = Arc::new(SimFactory::new(Arc::new(move |_| {
        s3_down
            .load(Ordering::SeqCst)
            .then_some(StoreFault::Unavailable)
    })));
    let opened = disks.clone();
    install(Hooks {
        engine: Box::new(move |dir, name| opened.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || databases.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    disks
}

async fn scenario() -> Vec<String> {
    let handle = Handle::current();
    hooks();
    spawn("api", API, || bedrock_api::run(api()));
    let config = region_relay();
    spawn("region-relay", REGION_RELAY, move || {
        bedrock_relay::run(config.clone())
    });
    for ip in DC_RELAYS {
        let config = dc_relay(ip);
        spawn(&format!("dc-relay-{ip}"), ip, move || {
            bedrock_relay::run(config.clone())
        });
    }
    for (cell, relays, quicksilvers, gateway_ip) in CELLS {
        for ip in relays {
            let config = cell_relay(ip, cell, &relays);
            spawn(&format!("relay-{ip}"), ip, move || {
                bedrock_relay::run(config.clone())
            });
        }
        for (i, ip) in quicksilvers.iter().enumerate() {
            let name = format!("qs-{cell}-{i}");
            let config = quicksilver(&name, ip, cell, &relays);
            spawn(&name, ip, move || bedrock_quicksilver::run(config.clone()));
        }
        if cell == CELLS[1].0 {
            for (i, ip) in FAR_CDN.iter().enumerate() {
                let name = format!("cdn-{cell}-{i}");
                let config = ServiceConfig {
                    datasets: vec!["cdn".into()],
                    ..quicksilver(&name, ip, cell, &relays)
                };
                spawn(&name, ip, move || bedrock_cdn::run(config.clone()));
            }
        }
        let name = format!("gw-{cell}");
        let config = gateway(&name, gateway_ip, cell, &relays);
        spawn(&name, gateway_ip, move || {
            bedrock_gateway::run(config.clone())
        });
    }
    // An upper-tier Gateway's certificate names its DC or region where a cell Gateway's names its cell.
    let config = gateway("gw-arn1", DC_GATEWAY, "arn1", &DC_RELAYS);
    let dc_gateway = spawn("gw-arn1", DC_GATEWAY, move || {
        bedrock_gateway::run(config.clone())
    });
    let config = gateway("gw-eu", REGION_GATEWAY, "eu", &[REGION_RELAY]);
    spawn("gw-eu", REGION_GATEWAY, move || {
        bedrock_gateway::run(config.clone())
    });

    let [
        (home_cell, home_relays, _, home_gateway),
        (far_cell, _, _, far_gateway),
    ] = CELLS;
    let caller = handle
        .create_node()
        .name("caller")
        .ip("10.0.7.90".parse().unwrap())
        .build();
    let caller_id = caller.id();
    caller
        .spawn(async move {
            let mut trace = Vec::new();
            for (dc, node_id, cell, ip) in [
                ("arn1", "gw-arn1", "arn1", DC_GATEWAY),
                ("", "gw-eu", "eu", REGION_GATEWAY),
            ] {
                let listed = pb::Gateways {
                    members: vec![pb::Member {
                        node_id: node_id.into(),
                        cell: cell.into(),
                        address: format!("{ip}:7000"),
                        ..Default::default()
                    }],
                }
                .encode_to_vec();
                let key = gateways_key("eu", dc);
                until("gateway list write", Duration::from_secs(60), || {
                    put(&key, listed.clone())
                })
                .await;
            }
            let revision = until("probe write", Duration::from_secs(60), || {
                put(b"probe", b"v".to_vec())
            })
            .await;
            trace.push(format!("written at {revision}"));

            // The caller knows only its own cell's relays.
            let admin = Admin::new();
            let client = Client::new(
                &admin,
                Arc::new(Peers::new(&admin)),
                addresses(&home_relays),
                String::new(),
            )
            .with_home(Target {
                region: "eu".into(),
                dc: "arn1".into(),
                cell: home_cell.into(),
            });
            let target = |cell: &str| Target {
                region: "eu".into(),
                dc: "arn1".into(),
                cell: cell.into(),
            };
            // Until the DC Gateway has learned cell b, a read may fall back to the region's Gateway; wait for the DC's.
            let far = until("read of cell b", Duration::from_secs(240), || async {
                let found = client
                    .get_in(
                        &target(far_cell),
                        "quicksilver",
                        "quicksilver",
                        "infrastructure",
                        b"probe",
                        revision,
                    )
                    .await
                    .ok()?;
                (served(DC_GATEWAY, "dc").await >= 1).then_some(found)
            })
            .await;
            assert_eq!(far.value.as_deref(), Some(&b"v"[..]));
            assert!(far.revision >= revision);
            trace.push(format!("cell b answered at {}", far.revision));
            assert!(
                served(far_gateway, "cell").await >= 1,
                "cell b's Gateway served it"
            );

            let near = client
                .get_in(
                    &target(home_cell),
                    "quicksilver",
                    "quicksilver",
                    "infrastructure",
                    b"probe",
                    revision,
                )
                .await
                .unwrap();
            assert_eq!(near.value.as_deref(), Some(&b"v"[..]));
            assert_eq!(
                served(home_gateway, "cell").await,
                0,
                "a read in the cell passes no Gateway"
            );
            // No table of another service or cell was fetched: only Quicksilver's, of the caller's own cell.
            let refreshes = admin.render();
            assert!(!refreshes.contains(r#"service="gateway""#), "{refreshes}");
            trace.push("cell a answered directly".into());

            // A list of cell b is the whole cell's page, merged by its Gateway.
            let page = client
                .list_in(
                    &target(far_cell),
                    "quicksilver",
                    "quicksilver",
                    "infrastructure",
                    b"pro",
                    b"",
                    0,
                    revision,
                )
                .await
                .unwrap();
            assert_eq!(page.entries, [(b"probe".to_vec(), b"v".to_vec())]);
            trace.push(format!("cell b listed at {}", page.revision));

            // A readiness ask of cell b (#93 / B-45) is answered by its CDN nodes through the Gateways: an empty set is
            // ready, and an artifact nothing retains is not, once its range has two owners.
            let far = target(far_cell);
            let empty = until("empty set in cell b", Duration::from_secs(60), || async {
                bedrock_lib::cdn::ready_in(&client, &far, &[]).await.ok()
            })
            .await;
            assert!(empty, "an empty set is ready");
            let unretained = bedrock_lib::cdn::Hash::of(b"never published");
            let ready = until("readiness of cell b", Duration::from_secs(120), || async {
                bedrock_lib::cdn::ready_in(&client, &far, &[unretained])
                    .await
                    .ok()
            })
            .await;
            assert!(!ready, "nothing holds an unretained artifact");
            // Waiting for one of two cells returns once cell b is ready; cell a has no CDN node, so it is not.
            let cells = [target(home_cell), far.clone()];
            let waited =
                bedrock_lib::cdn::wait_ready(&client, &cells, &[], 1, Duration::from_secs(60))
                    .await;
            assert_eq!(waited, [false, true]);
            // A set that never turns ready is asked until the timeout, and no longer.
            let asked = bedrock_lib::monotonic_now();
            let waited = bedrock_lib::cdn::wait_ready(
                &client,
                &cells[1..],
                &[unretained],
                1,
                Duration::from_secs(3),
            )
            .await;
            assert_eq!(waited, [false]);
            let took = asked.elapsed();
            assert!(
                took >= Duration::from_secs(3) && took < Duration::from_millis(3100),
                "took {took:?}"
            );
            // With the caller cut off, the ask still pending at the deadline (each call waits 5 s) is dropped there.
            let net = NetSim::current();
            net.clog_node(caller_id);
            let asked = bedrock_lib::monotonic_now();
            let waited =
                bedrock_lib::cdn::wait_ready(&client, &cells[1..], &[], 1, Duration::from_secs(2))
                    .await;
            net.unclog_node(caller_id);
            assert_eq!(waited, [false]);
            let took = asked.elapsed();
            assert!(
                took >= Duration::from_secs(2) && took < Duration::from_millis(2100),
                "took {took:?}"
            );
            trace.push("cell b answered readiness".into());

            // Without the DC's Gateway the read falls back to the region's.
            let before = served(REGION_GATEWAY, "region").await;
            Handle::current().kill(dc_gateway.id());
            let fallback = until(
                "read through the region",
                Duration::from_secs(60),
                || async {
                    client
                        .get_in(
                            &target(far_cell),
                            "quicksilver",
                            "quicksilver",
                            "infrastructure",
                            b"probe",
                            revision,
                        )
                        .await
                        .ok()
                },
            )
            .await;
            assert_eq!(fallback.value.as_deref(), Some(&b"v"[..]));
            assert!(
                served(REGION_GATEWAY, "region").await > before,
                "the region Gateway forwarded it"
            );
            trace.push("the region's Gateway answered".into());
            trace
        })
        .await
        .unwrap()
}

/// The freshness scenario of #140 / B-57b; the trace records the simulated seconds each step took.
async fn fresh_scenario() -> Vec<String> {
    hooks();
    spawn("api", API, || bedrock_api::run(api()));
    let config = region_relay();
    let region = spawn("region-relay", REGION_RELAY, move || {
        bedrock_relay::run(config.clone())
    });
    let mut dcs = Vec::new();
    for ip in DC_RELAYS {
        let config = dc_relay(ip);
        dcs.push(spawn(&format!("dc-relay-{ip}"), ip, move || {
            bedrock_relay::run(config.clone())
        }));
    }
    let (cell, relays, _, gateway_ip) = CELLS[0];
    for ip in relays {
        let config = cell_relay(ip, cell, &relays);
        spawn(&format!("relay-{ip}"), ip, move || {
            bedrock_relay::run(config.clone())
        });
    }
    let mut config = gateway("gw-a", gateway_ip, cell, &relays);
    config.public_limit = 2;
    spawn("gw-a", gateway_ip, move || {
        bedrock_gateway::run(config.clone())
    });
    let caller = Handle::current()
        .create_node()
        .name("caller")
        .ip("10.0.7.90".parse().unwrap())
        .build();
    caller
        .spawn(async move {
            let mut trace = Vec::new();
            let started = bedrock_lib::monotonic_now();
            let revision = until("key write", Duration::from_secs(60), || {
                put_in("auth/keys", b"k1", b"secret".to_vec())
            })
            .await;
            until("fresh", Duration::from_secs(180), || async {
                fresh(gateway_ip).await.then_some(())
            })
            .await;
            trace.push(format!(
                "key {revision} fresh after {} s",
                started.elapsed().as_secs()
            ));
            // Steady state: a proof is at most a poll, a reuse per tier and the round trips old, well under 30 s.
            for _ in 0..60 {
                sleep(Duration::from_secs(1)).await;
                assert!(fresh(gateway_ip).await, "fresh in steady state");
            }

            // Cut the DC relays off from the region relay. The cell relays and the Gateway's session stay up, so only
            // the proofs can tell.
            let net = NetSim::current();
            for dc in &dcs {
                net.clog_link(dc.id(), region.id());
                net.clog_link(region.id(), dc.id());
            }
            let cut = bedrock_lib::monotonic_now();
            until("failing closed", Duration::from_secs(35), || async {
                (!fresh(gateway_ip).await).then_some(())
            })
            .await;
            let closed = cut.elapsed();
            assert!(
                closed <= Duration::from_secs(31),
                "failed closed after {closed:?}"
            );
            trace.push(format!("not fresh {} s after the cut", closed.as_secs()));
            for _ in 0..60 {
                sleep(Duration::from_secs(1)).await;
                assert!(
                    !fresh(gateway_ip).await,
                    "a relay cut off from its parent made the Gateway look fresh"
                );
            }

            for dc in &dcs {
                net.unclog_link(dc.id(), region.id());
                net.unclog_link(region.id(), dc.id());
            }
            let healed = bedrock_lib::monotonic_now();
            until("fresh again", Duration::from_secs(120), || async {
                fresh(gateway_ip).await.then_some(())
            })
            .await;
            trace.push(format!(
                "fresh {} s after healing",
                healed.elapsed().as_secs()
            ));

            // Flood the public listener to its limit of 2: a third connection is closed on accept, while the internal
            // listener still serves.
            let public = format!("{gateway_ip}:7080");
            let mut held = Vec::new();
            for _ in 0..2 {
                held.push(tokio::net::TcpStream::connect(&public).await.unwrap());
            }
            until(
                "a public connection refused",
                Duration::from_secs(10),
                || async {
                    let _ = tokio::net::TcpStream::connect(&public).await;
                    (value(gateway_ip, "bedrock_gateway_public_refused_total").await >= 1)
                        .then_some(())
                },
            )
            .await;
            let admin = Admin::new();
            let peers = Peers::new(&admin);
            let channel = peers
                .channel(
                    &format!("{gateway_ip}:7000"),
                    bedrock_lib::transport::Class::Control,
                )
                .unwrap();
            let request =
                bedrock_lib::client::targeted(pb::GetRequest::default(), "none", cell).unwrap();
            let status = pb::reads_client::ReadsClient::new(channel)
                .get(request)
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
            trace.push("internal listener served while the public one was full".into());
            drop(held);
            let (status, _) = until("a public answer", Duration::from_secs(10), || async {
                harness::http_send(
                    &public,
                    "GET",
                    "/",
                    None,
                    None,
                    Vec::new(),
                    Duration::from_secs(5),
                )
                .await
                .ok()
            })
            .await;
            assert_eq!(status, 404);
            trace.push("public listener answers 404".into());
            trace
        })
        .await
        .unwrap()
}

/// Whether the cell Gateway `name` at `ip` would admit `key`, as [`bedrock_gateway::Gateway::check`] decides: fresh,
/// and the key's record in its own `auth` copy admits it. A Gateway that does not answer admits nothing.
async fn admits(disks: &Disks, name: &str, ip: &str, key: &str) -> bool {
    let fresh = harness::http_send(
        &format!("{ip}:7001"),
        "GET",
        "/metrics",
        None,
        None,
        Vec::new(),
        Duration::from_secs(5),
    )
    .await
    .is_ok_and(|(_, body)| {
        String::from_utf8_lossy(&body)
            .lines()
            .any(|line| line == "bedrock_gateway_fresh 1")
    });
    fresh && held(disks, name, key)
}

/// Whether the `auth` copy of the Gateway `name` holds `key` as admissible, freshness aside.
fn held(disks: &Disks, name: &str, key: &str) -> bool {
    disks
        .get(std::path::Path::new(&format!("/data/{name}")), "auth")
        .is_some_and(|keys| {
            auth::check(
                &*keys,
                key,
                PEER.parse().unwrap(),
                "kv:read",
                bedrock_lib::wall_ms(),
            )
            .is_ok()
        })
}

fn record(status: auth::Status) -> Vec<u8> {
    auth::ApiKey {
        tenant: "t1".into(),
        permissions: vec!["kv:read".into()],
        status: status as i32,
        ..Default::default()
    }
    .encode_to_vec()
}

const PEER: &str = "203.0.113.7";

async fn keys_scenario() -> Vec<String> {
    let disks = hooks();
    spawn("api", API, || bedrock_api::run(api()));
    let config = region_relay();
    let region = spawn("region-relay", REGION_RELAY, move || {
        bedrock_relay::run(config.clone())
    });
    let mut dcs = Vec::new();
    for ip in DC_RELAYS {
        let config = dc_relay(ip);
        dcs.push(spawn(&format!("dc-relay-{ip}"), ip, move || {
            bedrock_relay::run(config.clone())
        }));
    }
    let mut gateways = Vec::new();
    for (cell, relays, _, gateway_ip) in CELLS {
        for ip in relays {
            let config = cell_relay(ip, cell, &relays);
            spawn(&format!("relay-{ip}"), ip, move || {
                bedrock_relay::run(config.clone())
            });
        }
        let name = format!("gw-{cell}");
        let config = gateway(&name, gateway_ip, cell, &relays);
        let handle = spawn(&name, gateway_ip, move || {
            bedrock_gateway::run(config.clone())
        });
        gateways.push((name, gateway_ip, handle));
    }
    let caller = Handle::current()
        .create_node()
        .name("caller")
        .ip("10.0.7.90".parse().unwrap())
        .build();
    caller
        .spawn(async move {
            let mut trace = Vec::new();
            let all = |key: String, admitted: bool| {
                let (disks, gateways) = (&disks, &gateways);
                async move {
                    for (name, ip, _) in gateways {
                        if admits(disks, name, ip, &key).await != admitted {
                            return None;
                        }
                    }
                    Some(())
                }
            };
            let first = auth::generate();
            let hash = auth::hash(&first);
            until("key write", Duration::from_secs(60), || {
                put_in("auth/keys", hash.as_bytes(), record(auth::Status::Active))
            })
            .await;
            until("admitted everywhere", Duration::from_secs(180), || {
                all(first.clone(), true)
            })
            .await;
            trace.push("admitted in both cells".into());

            let revocation = format!("revoke-{hash}");
            until("revocation write", Duration::from_secs(30), || {
                put_as(
                    "auth/keys",
                    &hash,
                    record(auth::Status::Revoked),
                    &revocation,
                )
            })
            .await;
            let revoked = bedrock_lib::monotonic_now();
            until("revoked everywhere", Duration::from_secs(30), || {
                all(first.clone(), false)
            })
            .await;
            trace.push(format!(
                "revoked in both cells after {} s",
                revoked.elapsed().as_secs()
            ));

            let second = auth::generate();
            let hash = auth::hash(&second);
            until("second key write", Duration::from_secs(30), || {
                put_in("auth/keys", hash.as_bytes(), record(auth::Status::Active))
            })
            .await;
            until("second key admitted", Duration::from_secs(60), || {
                all(second.clone(), true)
            })
            .await;

            // Cut the writer off. Nothing is revoked, yet every key is rejected within 30 seconds.
            let net = NetSim::current();
            for dc in &dcs {
                net.clog_link(dc.id(), region.id());
                net.clog_link(region.id(), dc.id());
            }
            let cut = bedrock_lib::monotonic_now();
            until("failing closed", Duration::from_secs(30), || {
                all(second.clone(), false)
            })
            .await;
            trace.push(format!(
                "rejected in both cells {} s after the cut",
                cut.elapsed().as_secs()
            ));

            // A restart keeps the copy but not the proof.
            let (name, ip, handle) = &gateways[0];
            Handle::current().kill(handle.id());
            sleep(Duration::from_secs(1)).await;
            Handle::current().restart(handle.id());
            for _ in 0..45 {
                sleep(Duration::from_secs(1)).await;
                assert!(held(&disks, name, &second), "the durable copy lost the key");
                assert!(
                    !admits(&disks, name, ip, &second).await,
                    "a restarted Gateway admitted a key without a proof"
                );
            }
            trace.push("restarted Gateway kept the key and rejected it".into());

            for dc in &dcs {
                net.unclog_link(dc.id(), region.id());
                net.unclog_link(region.id(), dc.id());
            }
            let healed = bedrock_lib::monotonic_now();
            until("admitted again", Duration::from_secs(120), || {
                all(second.clone(), true)
            })
            .await;
            trace.push(format!(
                "admitted again {} s after healing",
                healed.elapsed().as_secs()
            ));
            trace
        })
        .await
        .unwrap()
}

/// Reads `probe` of `quicksilver/infrastructure` through the cell's holders at `min_revision`.
async fn read_probe(client: &Client, min_revision: u64) -> Result<(u64, Option<Vec<u8>>), String> {
    client
        .get(
            "quicksilver",
            "quicksilver",
            "infrastructure",
            b"probe",
            min_revision,
        )
        .await
        .map(|found| (found.revision, found.value))
        .map_err(|status| status.to_string())
}

async fn s3_scenario() -> Vec<String> {
    let s3_down = Arc::new(AtomicBool::new(false));
    let disks = hooks_with(s3_down.clone());
    spawn("api", API, || bedrock_api::run(api()));
    let config = region_relay();
    spawn("region-relay", REGION_RELAY, move || {
        bedrock_relay::run(config.clone())
    });
    for ip in DC_RELAYS {
        let config = dc_relay(ip);
        spawn(&format!("dc-relay-{ip}"), ip, move || {
            bedrock_relay::run(config.clone())
        });
    }
    let (cell, relays, quicksilvers, gateway_ip) = CELLS[0];
    for ip in relays {
        let config = cell_relay(ip, cell, &relays);
        spawn(&format!("relay-{ip}"), ip, move || {
            bedrock_relay::run(config.clone())
        });
    }
    for (i, ip) in quicksilvers.iter().enumerate() {
        let name = format!("qs-{cell}-{i}");
        let config = quicksilver(&name, ip, cell, &relays);
        spawn(&name, ip, move || bedrock_quicksilver::run(config.clone()));
    }
    let name = format!("gw-{cell}");
    let config = gateway(&name, gateway_ip, cell, &relays);
    spawn(&name, gateway_ip, move || {
        bedrock_gateway::run(config.clone())
    });
    let caller = Handle::current()
        .create_node()
        .name("caller")
        .ip("10.0.7.90".parse().unwrap())
        .build();
    caller
        .spawn(async move {
            let mut trace = Vec::new();
            let key = auth::generate();
            let hash = auth::hash(&key);
            until("key write", Duration::from_secs(60), || {
                put_in("auth/keys", hash.as_bytes(), record(auth::Status::Active))
            })
            .await;
            let acked = until("probe write", Duration::from_secs(60), || {
                put(b"probe", b"v".to_vec())
            })
            .await;
            until("admitted", Duration::from_secs(180), || async {
                admits(&disks, &name, gateway_ip, &key).await.then_some(())
            })
            .await;
            let admin = Admin::new();
            let client = Client::new(
                &admin,
                Arc::new(Peers::new(&admin)),
                addresses(&relays),
                String::new(),
            );
            until("probe read", Duration::from_secs(60), || async {
                read_probe(&client, acked).await.ok()
            })
            .await;
            trace.push(format!("probe at {acked}, key admitted"));

            // S3 goes away; every relay, holder and the Gateway's session stay up.
            s3_down.store(true, Ordering::SeqCst);
            let cut = bedrock_lib::monotonic_now();
            assert_eq!(
                put_as(
                    "quicksilver/infrastructure",
                    "during",
                    b"v".to_vec(),
                    "during"
                )
                .await,
                None,
                "a write was acknowledged without S3"
            );
            // Nothing here follows `cdn`, so the writer never opened this namespace and cannot know whether S3 already
            // holds it: an unreachable store is not an empty one. The write waits for S3 until its caller gives up.
            let first = || put_as("cdn/deployments", "first", b"v".to_vec(), "first");
            let closing = async {
                until("failing closed", Duration::from_secs(35), || async {
                    (!admits(&disks, &name, gateway_ip, &key).await).then_some(())
                })
                .await;
                cut.elapsed()
            };
            let (opened, closed) = tokio::join!(first(), closing);
            assert_eq!(opened, None, "a namespace was opened without S3");
            assert!(
                closed <= Duration::from_secs(31),
                "failed closed after {closed:?}"
            );
            trace.push(format!(
                "rejected {} s after S3 went away",
                closed.as_secs()
            ));
            for _ in 0..60 {
                sleep(Duration::from_secs(1)).await;
                assert!(
                    !admits(&disks, &name, gateway_ip, &key).await,
                    "a Gateway admitted a key while its writer could not prove ownership"
                );
                let (revision, value) = read_probe(&client, acked)
                    .await
                    .expect("healthy relays keep acknowledged reads available");
                assert!(revision >= acked, "a read below its minimum revision");
                assert_eq!(value.as_deref(), Some(&b"v"[..]));
                assert!(
                    read_probe(&client, acked + 1).await.is_err(),
                    "a holder answered above the last acknowledged revision"
                );
            }
            trace.push("reads served at the acknowledged revision only".into());

            s3_down.store(false, Ordering::SeqCst);
            let healed = bedrock_lib::monotonic_now();
            until("admitted again", Duration::from_secs(120), || async {
                admits(&disks, &name, gateway_ip, &key).await.then_some(())
            })
            .await;
            trace.push(format!(
                "admitted {} s after S3 returned",
                healed.elapsed().as_secs()
            ));
            let retried = until("retried write", Duration::from_secs(60), || {
                put_as(
                    "quicksilver/infrastructure",
                    "during",
                    b"v".to_vec(),
                    "during",
                )
            })
            .await;
            assert_eq!(
                retried,
                acked + 1,
                "one revision for the unacknowledged write"
            );
            trace.push(format!("retry committed at {retried}"));
            let opened = until("first write of a namespace", Duration::from_secs(60), first).await;
            assert_eq!(opened, 1, "one revision for the namespace's first write");
            trace.push(format!("namespace opened at {opened}"));
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run<F: Future<Output = Vec<String>> + 'static>(
    seed: u64,
    scenario: fn() -> F,
    variable: &'static str,
    test: &'static str,
) -> Vec<String> {
    std::thread::spawn(move || harness::run(seed, Box::pin(scenario())))
        .join()
        .unwrap_or_else(|failure| {
            eprintln!(
                "Replay: {variable}={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test gateway {test} -- --nocapture"
            );
            std::panic::resume_unwind(failure)
        })
}

fn seeds(variable: &str) -> Vec<u64> {
    std::env::var(variable)
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42])
}

#[test]
fn a_node_reads_another_cell_through_gateways_and_its_own_cell_directly() {
    const VARIABLE: &str = "BEDROCK_GATEWAY_SEED";
    const TEST: &str = "a_node_reads_another_cell_through_gateways_and_its_own_cell_directly";
    for seed in seeds(VARIABLE) {
        let first = run(seed, scenario, VARIABLE, TEST);
        assert_eq!(
            first,
            run(seed, scenario, VARIABLE, TEST),
            "seed {seed} changed its trace"
        );
        println!("gateway seed {seed}: {first:?}");
    }
}

#[test]
fn a_gateway_behind_a_relay_cut_off_from_its_parent_fails_closed_and_recovers() {
    const VARIABLE: &str = "BEDROCK_GATEWAY_FRESH_SEED";
    const TEST: &str = "a_gateway_behind_a_relay_cut_off_from_its_parent_fails_closed_and_recovers";
    for seed in seeds(VARIABLE) {
        let first = run(seed, fresh_scenario, VARIABLE, TEST);
        assert_eq!(
            first,
            run(seed, fresh_scenario, VARIABLE, TEST),
            "seed {seed} changed its trace"
        );
        println!("gateway freshness seed {seed}: {first:?}");
    }
}

#[test]
fn a_revoked_key_is_rejected_in_every_cell_within_30_seconds_or_the_check_fails_closed() {
    const VARIABLE: &str = "BEDROCK_GATEWAY_KEYS_SEED";
    const TEST: &str =
        "a_revoked_key_is_rejected_in_every_cell_within_30_seconds_or_the_check_fails_closed";
    for seed in seeds(VARIABLE) {
        let first = run(seed, keys_scenario, VARIABLE, TEST);
        assert_eq!(
            first,
            run(seed, keys_scenario, VARIABLE, TEST),
            "seed {seed} changed its trace"
        );
        println!("gateway keys seed {seed}: {first:?}");
    }
}

#[test]
fn s3_unreachable_while_relays_are_healthy_fails_closed_and_loses_no_write() {
    const VARIABLE: &str = "BEDROCK_GATEWAY_S3_SEED";
    const TEST: &str = "s3_unreachable_while_relays_are_healthy_fails_closed_and_loses_no_write";
    for seed in seeds(VARIABLE) {
        let first = run(seed, s3_scenario, VARIABLE, TEST);
        assert_eq!(
            first,
            run(seed, s3_scenario, VARIABLE, TEST),
            "seed {seed} changed its trace"
        );
        println!("gateway s3 seed {seed}: {first:?}");
    }
}
