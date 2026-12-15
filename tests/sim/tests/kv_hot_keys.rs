//! #88 / B-41: a skewed customer-KV read load on a real cell's value caches. Each cache serves one read at a time and
//! takes `SERVICE` per read, modelled by the simulation's RPC hook in front of every call to it. The same Zipf load runs
//! twice from one Worker-like caller: once sent to each key's preferred cache only, as before B-41, and once to the
//! cache `Client::kv_caches` picks, the selection `kv::get` uses, which spreads hot keys over their first ranked caches
//! by load. Spreading must cut p99 latency by at least a quarter and lower the busiest cache's share of reads.
//! Replay one seed with `BEDROCK_KV_HOT_KEYS_SEED=42` and `--cfg madsim`.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_gateway::GatewayConfig;
use bedrock_lib::actors::{self, Dc, Kind, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::kv::{self, Lifecycle, Record};
use bedrock_lib::node::ServiceConfig;
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::replication::pb as rpb;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory, SimEngine};
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use bedrock_sim::harness;
use bedrock_volume::{serve::Service, store::Store};
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::{Handle, NodeHandle, Runtime};
use prost::Message;
use tokio::sync::Semaphore;
use tokio::time::sleep;

const API: &str = "10.0.19.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.19.11", "10.0.19.12", "10.0.19.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.19.21", "10.0.19.22"];
const VOLUMES: [&str; 3] = ["10.0.19.31", "10.0.19.32", "10.0.19.33"];
const GATEWAY: &str = "10.0.19.41";
const COMPUTES: [&str; 2] = ["10.0.19.51", "10.0.19.52"];
const CACHES: [&str; 4] = ["10.0.19.61", "10.0.19.62", "10.0.19.63", "10.0.19.64"];
const NS: &str = "88888888888888888888888888888888";
/// One cache's time per read; it serves one read at a time, so about 143 reads per second.
const SERVICE: Duration = Duration::from_millis(7);
const KEYS: usize = 64;
/// Zipf exponent of the key popularity.
const SKEW: f64 = 1.1;
/// Mean time between reads: 250 reads per second, 44% of the cell's capacity. Half the reads go to one cache under
/// preferred-only routing, so it runs near 87% busy.
const ARRIVAL: Duration = Duration::from_millis(4);
const READS: usize = 4_000;

fn addresses(ips: &[&str]) -> Vec<String> {
    harness::addresses(ips, 7000)
}

fn service(name: &str, ip: &str) -> ServiceConfig {
    harness::service(name, ip, CELL, &RELAYS, API, &["quicksilver"])
}

fn spawn<F>(name: &str, ip: &str, start: impl Fn() -> F + Send + Sync + 'static) -> NodeHandle
where
    F: Future<Output = Result<(), bedrock_lib::node::ConfigError>> + 'static,
{
    harness::spawn(name, ip, start)
}

fn slot(i: usize, store: Arc<Store>) -> NodeHandle {
    let name = format!("volume-{i}");
    Handle::current()
        .create_node()
        .name(&name)
        .ip(VOLUMES[i].parse().unwrap())
        .init(move || {
            let (store, name) = (store.clone(), name.clone());
            async move {
                let service = Service::new(&Admin::new(), store, &name, CELL, DC).unwrap();
                *service.directory.write().unwrap() = BTreeMap::from([(
                    0,
                    vec![Owner {
                        node: name,
                        state: State::Ready,
                    }],
                )]);
                tonic::transport::Server::builder()
                    .add_service(pb::volume_server::VolumeServer::new(service))
                    .serve(format!("{}:7000", VOLUMES[i]).parse().unwrap())
                    .await
                    .unwrap();
            }
        })
        .build()
}

struct Fixed;

#[async_trait::async_trait]
impl bedrock_compute::actors::host::Placement for Fixed {
    async fn slots(
        &self,
        _actor: &pb::Actor,
    ) -> Result<([bedrock_compute::actors::volume::Slot; 3], u64), bedrock_compute::runtime::Error>
    {
        Ok((
            std::array::from_fn(|i| bedrock_compute::actors::volume::Slot {
                cell: CELL.into(),
                address: format!("{}:7000", VOLUMES[i]),
                identity: tls::Identity {
                    service: "volume".into(),
                    cell: CELL.into(),
                    node_id: format!("volume-{i}"),
                    host: VOLUMES[i].into(),
                },
            }),
            0,
        ))
    }
}

fn compute(ip: &'static str) -> NodeHandle {
    use bedrock_compute::actors::host::ActorHost;
    use bedrock_compute::actors::serve::Actors;
    use bedrock_compute::actors::volume::Host;
    use bedrock_compute::builtin::kv_handler;
    use bedrock_compute::runtime::RustExecutor;
    let name = format!("compute-{}", ip.rsplit('.').next().unwrap());
    Handle::current()
        .create_node()
        .name(&name)
        .ip(ip.parse().unwrap())
        .init(move || {
            let name = name.clone();
            async move {
                let admin = Admin::new();
                let peers = Arc::new(Peers::new(&admin));
                let holder = pb::Holder {
                    cell: CELL.into(),
                    host: name.clone(),
                };
                let client = Arc::new(Client::new(
                    &admin,
                    peers.clone(),
                    addresses(&RELAYS),
                    String::new(),
                ));
                let directory = Arc::new(kv::DirectoryView::new(client));
                let fallback = Arc::new(RustExecutor::new([]));
                let host = ActorHost::new(
                    &admin,
                    CELL,
                    DC,
                    Host::start(peers.clone(), holder.clone()),
                    Arc::new(Fixed),
                    Arc::new(
                        RustExecutor::new([(Kind::Kv, kv_handler(&admin, directory.clone()))])
                            .with_fallback(fallback.clone()),
                    ),
                    fallback,
                );
                let member = rpb::Member {
                    node_id: name,
                    service: "compute".into(),
                    region: "eu".into(),
                    dc: DC.into(),
                    cell: CELL.into(),
                    roles: vec!["compute".into()],
                    status: rpb::member::Status::Ready as i32,
                    address: format!("{ip}:7000"),
                    ..Default::default()
                };
                let (_view, target) = bedrock_lib::membership::View::new("compute", CELL);
                let _session = bedrock_lib::relays::client::Session::join(
                    peers,
                    addresses(&RELAYS),
                    vec![target],
                    member,
                    BTreeMap::new(),
                )
                .unwrap();
                tonic::transport::Server::builder()
                    .add_service(
                        pb::actors_server::ActorsServer::new(
                            Actors::new(host, holder).with_kv(directory),
                        )
                        .max_decoding_message_size(kv::MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(kv::MAX_MESSAGE_BYTES),
                    )
                    .serve(format!("{ip}:7000").parse().unwrap())
                    .await
                    .unwrap();
            }
        })
        .build()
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

async fn put(key: &[u8], value: Vec<u8>) -> Option<u64> {
    let key = std::str::from_utf8(key).unwrap();
    match harness::http_send(
        &format!("{API}:7002"),
        "PUT",
        &format!("/v1/quicksilver/infrastructure/{key}"),
        Some(TOKEN),
        Some(&format!("{key}:hot-keys")),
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

async fn until<T, F: Future<Output = Option<T>>>(what: &str, attempt: impl Fn() -> F) -> T {
    harness::until_some(
        what,
        Duration::from_secs(240),
        Duration::from_millis(500),
        attempt,
    )
    .await
}

fn record() -> Record {
    Record {
        format_version: 1,
        id: NS.into(),
        tenant: "tenant".into(),
        title: NS.into(),
        home_region: "eu".into(),
        storage: format!("kv/{NS}"),
        storage_bytes: Some(1 << 20),
        cache_ttl_seconds: 60,
        state: Lifecycle::Active as i32,
        created_at: 1,
        ..Default::default()
    }
}

async fn bulk_write(body: String) -> u16 {
    let path = format!("/client/v4/accounts/tenant/storage/kv/namespaces/{NS}/bulk");
    let request = hyper::Request::builder()
        .method("PUT")
        .uri(path)
        .header("host", "kv")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .header("idempotency-key", "hot-keys-bulk")
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    bedrock_lib::http::send(
        &format!("{}:7003", CACHES[0]),
        None,
        request,
        Duration::from_secs(30),
    )
    .await
    .map_or(0, |(status, _)| status.as_u16())
}

/// Reads served per cache address, counted by the service model.
type Served = Arc<Mutex<BTreeMap<String, u64>>>;

/// Each cache takes one read at a time for `SERVICE`; other calls pass through.
fn service_model(served: Served) -> impl Fn(&str) -> bedrock_lib::sim::RpcFuture {
    let caches: BTreeMap<String, Arc<Semaphore>> = addresses(&CACHES)
        .into_iter()
        .map(|address| (address, Arc::new(Semaphore::new(1))))
        .collect();
    move |addr| {
        let queue = caches.get(addr).cloned();
        let (served, addr) = (served.clone(), addr.to_owned());
        Box::pin(async move {
            if let Some(queue) = queue {
                let _serving = queue.acquire_owned().await.unwrap();
                sleep(SERVICE).await;
                *served.lock().unwrap().entry(addr).or_default() += 1;
            }
            Ok(None)
        })
    }
}

/// Zipf-distributed key indices over `KEYS`, drawn from the seeded simulation RNG.
fn zipf(n: usize) -> Vec<usize> {
    let weights: Vec<f64> = (1..=KEYS)
        .map(|rank| 1.0 / (rank as f64).powf(SKEW))
        .collect();
    let total: f64 = weights.iter().sum();
    let mut rng = thread_rng();
    (0..n)
        .map(|_| {
            let mut u = rng.gen_range(0.0..total);
            weights
                .iter()
                .position(|w| {
                    u -= w;
                    u < 0.0
                })
                .unwrap_or(KEYS - 1)
        })
        .collect()
}

/// One read of `key`: from its preferred cache only, as before B-41, or from the cache the caller's `Spread` picks,
/// as `kv::get` does. Both skip `kv::get`'s per-read directory lookup, whose simulated throughput would otherwise
/// bound the load before the caches do, and make one attempt, so a slow cache shows in the tail.
async fn read(client: &Client, key: &[u8], spread: bool) -> Result<rpb::GetReply, tonic::Status> {
    let table = client.routes("kv", None).await?;
    let member = if spread {
        client.kv_caches(table.members.values(), NS, key)[0].clone()
    } else {
        let hash = bedrock_lib::placement::hash_of("kv", NS, key);
        bedrock_lib::placement::rank(hash, table.members.values())[0].clone()
    };
    let _busy = client.spread().busy(&member.address);
    get(client, &member, key).await
}

/// A read of `key` from its `n`th ranked cache.
async fn nth(client: &Client, key: &[u8], n: usize) -> Result<rpb::GetReply, tonic::Status> {
    let table = client.routes("kv", None).await?;
    let hash = bedrock_lib::placement::hash_of("kv", NS, key);
    get(
        client,
        &bedrock_lib::placement::rank(hash, table.members.values())[n].clone(),
        key,
    )
    .await
}

async fn get(
    client: &Client,
    member: &rpb::Member,
    key: &[u8],
) -> Result<rpb::GetReply, tonic::Status> {
    let request = rpb::GetRequest {
        dataset: "kv".into(),
        namespace: NS.into(),
        key: key.to_vec(),
        min_revision: 0,
    };
    client
        .call_member(member, |channel| async move {
            rpb::reads_client::ReadsClient::new(channel)
                .get(request)
                .await
        })
        .await
}

/// Fills every cache with every key, so a phase measures steady state rather than cold actor fetches, and returns when
/// the fill started: the caches' 60-second windows all end soon after it, and a phase must finish before then.
async fn warm(client: &Client) -> tokio::time::Instant {
    let started = bedrock_lib::monotonic_now();
    for i in 0..KEYS {
        let key = format!("key-{i}");
        for n in 0..CACHES.len() {
            until("warm-up read", || async {
                nth(client, key.as_bytes(), n).await.ok()
            })
            .await;
        }
    }
    started
}

struct Phase {
    p99: Duration,
    /// The busiest cache's reads over the mean.
    peak: f64,
    /// Reads that timed out, waiting on an overloaded cache.
    timeouts: usize,
}

/// Runs the skewed load open loop and returns its p99 latency and node-load peak.
async fn phase(
    directory: Arc<kv::DirectoryView>,
    served: &Served,
    spread: bool,
    keys: &[usize],
) -> Phase {
    served.lock().unwrap().clear();
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(keys.len())));
    let mut reads = Vec::with_capacity(keys.len());
    let mut rng = thread_rng();
    for &key in keys {
        let (directory, latencies) = (directory.clone(), latencies.clone());
        reads.push(tokio::spawn(async move {
            let key = format!("key-{key}");
            let started = bedrock_lib::monotonic_now();
            let value = read(&directory.client, key.as_bytes(), spread)
                .await
                .map(|reply| {
                    reply
                        .value
                        .map(|bytes| kv::Stored::decode(bytes.as_slice()).unwrap().value)
                });
            // An overloaded cache times reads out; their wait still counts in the tail.
            let ok = match value {
                Ok(value) => {
                    assert_eq!(value, Some(key.into_bytes()), "spread={spread}");
                    true
                }
                Err(status) if status.code() == tonic::Code::DeadlineExceeded => false,
                Err(status) => panic!("spread={spread}: {status}"),
            };
            latencies
                .lock()
                .unwrap()
                .push((bedrock_lib::monotonic_now() - started, ok));
        }));
        // Exponential gaps: a Poisson arrival stream.
        let gap = -ARRIVAL.as_secs_f64() * (1.0 - rng.gen_range(0.0..1.0f64)).ln();
        sleep(Duration::from_secs_f64(gap)).await;
    }
    for read in reads {
        read.await.unwrap();
    }
    let mut latencies = latencies.lock().unwrap().clone();
    latencies.sort();
    let p99 = latencies[latencies.len() * 99 / 100].0;
    let timeouts = latencies.iter().filter(|(_, ok)| !ok).count();
    let served = served.lock().unwrap();
    let total: u64 = served.values().sum();
    let peak = *served.values().max().unwrap() as f64 / (total as f64 / CACHES.len() as f64);
    Phase {
        p99,
        peak,
        timeouts,
    }
}

async fn scenario() -> Vec<String> {
    let handle = Handle::current();
    let fingerprint = Fingerprint::new();
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        fingerprint.clone(),
    ));
    let factories = Arc::new(MemoryFactory::default());
    let served = Served::default();
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || factories.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(service_model(served.clone())),
    });
    for i in 0..3 {
        let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
        slot(
            i,
            Arc::new(Store::new(Arc::new(disk.recorded(fingerprint.clone())))),
        );
    }
    spawn("api", API, || {
        bedrock_api::run(harness::api(API, TOKEN, "http://10.0.19.99:9000"))
    });
    for ip in RELAYS {
        spawn(&format!("relay-{ip}"), ip, move || {
            bedrock_relay::run(harness::cell_relay(
                ip,
                CELL,
                &[API],
                &RELAYS,
                TOKEN,
                Duration::from_secs(20),
            ))
        });
    }
    for (i, ip) in QUICKSILVERS.into_iter().enumerate() {
        let name = format!("qs-{i}");
        spawn(&name.clone(), ip, move || {
            bedrock_quicksilver::run(service(&name, ip))
        });
    }
    spawn("gateway", GATEWAY, || {
        bedrock_gateway::run(GatewayConfig {
            node: harness::node("gateway", GATEWAY, CELL),
            relays: addresses(&RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            public_listen: format!("{GATEWAY}:7080").parse().unwrap(),
            public_limit: bedrock_gateway::PUBLIC_LIMIT,
            actor_cache: bedrock_gateway::actors::CACHE,
            sockets: Default::default(),
        })
    });
    for ip in COMPUTES {
        compute(ip);
    }
    for ip in CACHES {
        let name = format!("kv-{ip}");
        let mut cache_service = service(&name, ip);
        cache_service.datasets.clear();
        let config = bedrock_kv::KvConfig {
            manage_listen: Some(format!("{ip}:7003").parse().unwrap()),
            write_token: Some(TOKEN.into()),
            ..bedrock_kv::KvConfig::from(cache_service)
        };
        spawn(&name, ip, move || bedrock_kv::run(config.clone()));
    }
    let topology = Topology {
        format_version: actors::FORMAT_VERSION,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: DC.into(),
            cells: vec![CELL.into()],
        }],
        previous_dcs: Vec::new(),
    };

    handle
        .create_node()
        .name("worker")
        .ip("10.0.19.90".parse().unwrap())
        .build()
        .spawn(async move {
            let directory = Arc::new(kv::DirectoryView::new(Arc::new(client())));
            until("topology bootstrap", || async {
                put(&topology_key("eu"), topology.encode_to_vec()).await
            })
            .await;
            until("namespace bootstrap", || async {
                put(
                    format!("kv/namespaces/{NS}").as_bytes(),
                    record().encode_to_vec(),
                )
                .await
            })
            .await;
            until("cell members", || async {
                let fresh = client();
                (fresh.routes("compute", None).await.ok()?.members.len() == 2
                    && fresh.routes("kv", None).await.ok()?.members.len() == CACHES.len())
                .then_some(())
            })
            .await;
            until("namespace directory readable", || async {
                directory.record(NS, 0).await.ok()
            })
            .await;
            let body = serde_json::to_string(
                &(0..KEYS)
                    .map(|i| serde_json::json!({"key": format!("key-{i}"), "value": format!("key-{i}")}))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            until("bulk write", || async {
                (bulk_write(body.clone()).await == 200).then_some(())
            })
            .await;

            let keys = zipf(READS);
            let warmed = warm(&directory.client).await;
            let before = phase(directory.clone(), &served, false, &keys).await;
            // Wait out the cache window, so the second phase starts as warm as the first.
            sleep((warmed + Duration::from_secs(61)).saturating_duration_since(bedrock_lib::monotonic_now())).await;
            warm(&directory.client).await;
            let after = phase(directory.clone(), &served, true, &keys).await;
            let trace = vec![
                format!("preferred only: p99 {:?}, busiest cache {:.2}x the mean, {} timeouts", before.p99, before.peak, before.timeouts),
                format!("spread: p99 {:?}, busiest cache {:.2}x the mean, {} timeouts", after.p99, after.peak, after.timeouts),
            ];
            println!("{trace:?}");
            assert_eq!(after.timeouts, 0, "{trace:?}");
            assert!(after.p99 * 4 < before.p99 * 3, "{trace:?}");
            assert!(after.peak < before.peak, "{trace:?}");
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread resets the simulator's seeded map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::Builder::new().stack_size(64 << 20).spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.set_time_limit(Duration::from_secs(1200));
        runtime.block_on(Box::pin(scenario()))
    }).unwrap().join().unwrap_or_else(|failure| {
        eprintln!("Replay: BEDROCK_KV_HOT_KEYS_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test kv_hot_keys -- --nocapture");
        std::panic::resume_unwind(failure)
    })
}

#[test]
fn skewed_reads_spread_lowers_p99_and_evens_cache_load() {
    let seeds = std::env::var("BEDROCK_KV_HOT_KEYS_SEED")
        .map(|s| vec![s.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
    }
}
