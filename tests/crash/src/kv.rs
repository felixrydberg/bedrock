//! #61 / B-29: customer KV end to end on real processes, as amended for S-18 (#126): relays, Quicksilver, three
//! `bedrock-volume` slots, a cell Gateway, two `bedrock-compute` hosts running the built-in KV actor and two
//! `bedrock-kv` cache nodes serving the REST API, in one cell. The run, in order:
//!
//! - **API.** Bulk writes with metadata and TTL, values, metadata, bulk reads, deletes, bulk deletes and prefix listing
//!   whose pages alternate nodes while the namespace revision moves.
//! - **Retry.** A write whose reply is cut is retried with its idempotency key: the retry, also after both Compute hosts
//!   were killed in turn so the holder moved, returns the original revision, and the next write takes the next one.
//! - **No S3 on the write path.** With S3 refused, home-DC writes are still acknowledged.
//! - **Load.** Writers and readers run while a Compute host, a volume slot, a KV cache node or a relay is killed and
//!   restarted in turn. Every write must be acknowledged within [`BOUND`] (retrying its idempotency key), and a read
//!   at an acknowledged write's revision never returns an older value, nor one never written. The retry namespace
//!   stays idle meanwhile, so its actor sleeps, and must wake with its value afterwards.
//! - **End.** Every key reads its last acknowledged value on both cache nodes, the TTL key reads as absent, and no
//!   relay carries a customer-KV namespace.
//!
//! Superseded by S-18 and left out, as the user decided on 2026-11-30: the per-namespace S3 reader scenarios (cold
//! open, eviction/reopen, bounded handles, delayed S3 reads, checkpoint publication, relay loss under S3 reads, one
//! namespace's corruption). Dashboards are a follow-up; the latencies printed here are loopback numbers, not an SLA.
//! Leader changes wait for #75 / B-09b.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::transport::Peers;
use bedrock_lib::transport::tls::{Identity, Tls};
use bedrock_sim::history::Violation;
use hyper::body::Bytes;
use prost::Message;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};
use serde_json::{Value, json};
use tokio::time::sleep;

use super::proxy::Mode;
use super::volume::{HOLDER, Stopping, ready_owners, topology, until_ready};
use super::{CELL, Cluster, Kind, Node, Options, TOKEN, certificate_paths, request, submit};

const ROOT: &str = "/client/v4/accounts/tenant/storage/kv/namespaces";
const WRITERS: usize = 3;
const READERS: usize = 3;
const KEYS_PER_WRITER: u64 = 4;
/// How long one write may take to be acknowledged, retries and faults included.
const BOUND: Duration = Duration::from_secs(120);
/// The TTL key's lifetime, Cloudflare's minimum.
const TTL: u64 = 60;

fn broke(invariant: &'static str, detail: String) -> Violation {
    Violation { invariant, detail }
}

/// One REST call to KV node `node`, through its proxy; `None` when there is no answer.
async fn rest(
    cluster: &Cluster,
    node: &Node,
    method: &str,
    path: &str,
    retry: Option<&str>,
    body: impl Into<Vec<u8>>,
) -> Option<(u16, Bytes)> {
    let mut headers = vec![
        ("authorization", format!("Bearer {TOKEN}")),
        ("content-type", "application/json".to_owned()),
    ];
    if let Some(retry) = retry {
        headers.push(("idempotency-key", retry.to_owned()));
    }
    let address = format!("127.0.0.1:{}", node.write_proxy.as_ref().unwrap().port);
    request(
        Some(&cluster.tls),
        &address,
        method,
        path,
        &headers,
        body.into(),
    )
    .await
}

fn parsed(body: &[u8]) -> Value {
    serde_json::from_slice(body).unwrap_or(Value::Null)
}

/// Repeats a write on the cache nodes in turn until one acknowledges it within [`BOUND`]; returns its revision.
async fn write(
    cluster: &Cluster,
    path: &str,
    method: &str,
    retry: &str,
    body: &str,
) -> Result<u64, Violation> {
    let nodes: Vec<_> = cluster.of(Kind::Kv).collect();
    let deadline = Instant::now() + BOUND;
    for attempt in 0.. {
        match rest(
            cluster,
            nodes[attempt % nodes.len()],
            method,
            path,
            Some(retry),
            body,
        )
        .await
        {
            Some((200, reply)) => {
                return parsed(&reply)["result"]["revision"]
                    .as_u64()
                    .ok_or_else(|| broke("write reply", format!("{path}: {reply:?}")));
            }
            Some((status, reply)) if (400..500).contains(&status) && status != 429 => {
                return Err(broke(
                    "write accepted",
                    format!("{method} {path}: {status} {reply:?}"),
                ));
            }
            _ if Instant::now() >= deadline => {
                return Err(broke(
                    "write acknowledged within the bound",
                    format!("{method} {path} ({retry}) after {BOUND:?}"),
                ));
            }
            _ => sleep(Duration::from_millis(300)).await,
        }
    }
    unreachable!()
}

/// A GET on `node`, retried while there is no answer or a 5xx; the final status and body.
async fn read(cluster: &Cluster, node: &Node, path: &str) -> Result<(u16, Bytes), Violation> {
    let deadline = Instant::now() + BOUND;
    loop {
        match rest(cluster, node, "GET", path, None, Vec::new()).await {
            Some((status, body)) if status < 500 => return Ok((status, body)),
            _ if Instant::now() >= deadline => {
                return Err(broke(
                    "read answered within the bound",
                    format!("{}: GET {path}", node.name),
                ));
            }
            _ => sleep(Duration::from_millis(300)).await,
        }
    }
}

fn expect(what: &'static str, ok: bool, detail: impl FnOnce() -> String) -> Result<(), Violation> {
    if ok {
        Ok(())
    } else {
        Err(broke(what, detail()))
    }
}

/// What the load saw.
#[derive(Default)]
struct Load {
    stop: AtomicBool,
    failure: Mutex<Option<Violation>>,
    /// Per key: the highest value sent and the last acknowledged (value, revision).
    sent: Mutex<BTreeMap<String, u64>>,
    acked: Mutex<BTreeMap<String, (u64, u64)>>,
    reads: AtomicU64,
    unanswered: AtomicU64,
    write_ms: Mutex<Vec<u64>>,
    read_ms: Mutex<Vec<u64>>,
}

impl Load {
    fn fail(&self, violation: Violation) {
        self.failure.lock().unwrap().get_or_insert(violation);
        self.stop.store(true, Ordering::Relaxed);
    }
}

async fn writer(cluster: Arc<Cluster>, load: Arc<Load>, ns: String, id: usize) {
    let mut n = 0;
    while !load.stop.load(Ordering::Relaxed) {
        n += 1;
        for k in 0..KEYS_PER_WRITER {
            let key = format!("load-{id}-{k}");
            load.sent.lock().unwrap().insert(key.clone(), n);
            let started = Instant::now();
            let path = format!("{ROOT}/{ns}/values/{key}");
            match write(
                &cluster,
                &path,
                "PUT",
                &format!("{key}-{n}"),
                &n.to_string(),
            )
            .await
            {
                Ok(revision) => {
                    load.write_ms
                        .lock()
                        .unwrap()
                        .push(started.elapsed().as_millis() as u64);
                    let before = load
                        .acked
                        .lock()
                        .unwrap()
                        .insert(key.clone(), (n, revision));
                    if let Some((_, earlier)) = before.filter(|(_, r)| *r >= revision) {
                        load.fail(broke(
                            "revisions grow",
                            format!("{key}={n} at {revision}, after {earlier}"),
                        ));
                    }
                }
                Err(violation) => return load.fail(violation),
            }
        }
    }
}

async fn reader(cluster: Arc<Cluster>, load: Arc<Load>, ns: String, seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let nodes: Vec<_> = cluster.of(Kind::Kv).cloned().collect();
    while !load.stop.load(Ordering::Relaxed) {
        let acked: Vec<_> = load.acked.lock().unwrap().clone().into_iter().collect();
        let Some((key, (value, revision))) = acked.choose(&mut rng).cloned() else {
            sleep(Duration::from_millis(100)).await;
            continue;
        };
        let node = nodes.choose(&mut rng).unwrap();
        let path = format!("{ROOT}/{ns}/values/{key}?min_revision={revision}");
        let started = Instant::now();
        let answer = rest(&cluster, node, "GET", &path, None, Vec::new()).await;
        load.reads.fetch_add(1, Ordering::Relaxed);
        let read = match answer {
            Some((200, body)) => std::str::from_utf8(&body)
                .ok()
                .and_then(|s| s.parse::<u64>().ok()),
            Some((404, _)) => {
                return load.fail(broke(
                    "acknowledged keys read",
                    format!("{}: {key} absent at min_revision {revision}", node.name),
                ));
            }
            _ => {
                load.unanswered.fetch_add(1, Ordering::Relaxed);
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        load.read_ms
            .lock()
            .unwrap()
            .push(started.elapsed().as_millis() as u64);
        let sent = load.sent.lock().unwrap()[&key];
        match read {
            Some(read) if read < value => {
                return load.fail(broke(
                    "minimum-revision reads never go backwards",
                    format!(
                        "{}: {key}={read} at min_revision {revision}, acknowledged {value}",
                        node.name
                    ),
                ));
            }
            Some(read) if read > sent => {
                return load.fail(broke(
                    "reads return written values",
                    format!("{}: {key}={read}, only {sent} sent", node.name),
                ));
            }
            Some(_) => {}
            None => return load.fail(broke("value bytes", format!("{}: {key}", node.name))),
        }
    }
}

/// Kills one process and restarts it once its data dir is released.
async fn bounce(cluster: &Cluster, node: &Node, down: Duration) {
    cluster.kill(node);
    sleep(down).await;
    cluster.start(node);
    until_ready(node).await;
}

/// Kills a Compute host, a volume slot, a KV cache node or a relay in turn until the load stops; the faults run.
async fn faults(cluster: Arc<Cluster>, load: Arc<Load>, seed: u64) -> usize {
    let mut rng = StdRng::seed_from_u64(seed);
    let targets: Vec<_> = [Kind::Compute, Kind::Volume, Kind::Kv, Kind::Relay]
        .into_iter()
        .flat_map(|kind| cluster.of(kind).cloned().collect::<Vec<_>>())
        .collect();
    let mut count = 0;
    while !load.stop.load(Ordering::Relaxed) {
        let node = &targets[count % targets.len()];
        bounce(
            &cluster,
            node,
            Duration::from_millis(rng.gen_range(500..4_000)),
        )
        .await;
        count += 1;
        sleep(Duration::from_millis(rng.gen_range(1_000..3_000))).await;
    }
    count
}

fn percentiles(samples: &Mutex<Vec<u64>>) -> [u64; 3] {
    let mut samples = samples.lock().unwrap().clone();
    samples.sort_unstable();
    [50, 95, 99].map(|p| {
        samples
            .get((samples.len() * p / 100).min(samples.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0)
    })
}

/// What a KV run saw.
#[derive(Debug)]
pub struct KvOutcome {
    pub faults: usize,
    pub writes: usize,
    pub reads: u64,
    pub unanswered_reads: u64,
    pub retried_revision: u64,
    /// Loopback milliseconds, p50/p95/p99, faults included.
    pub write_ms: [u64; 3],
    pub read_ms: [u64; 3],
}

pub async fn run(options: Options) -> Result<KvOutcome, Violation> {
    let cluster = Arc::new(
        Cluster::with(
            options.clone(),
            &[
                (Kind::Relay, "relay", 3),
                (Kind::Quicksilver, "quicksilver", 2),
                (Kind::Volume, "volume", 3),
                (Kind::Gateway, "gateway", 1),
                (Kind::Compute, "compute", 2),
                (Kind::Kv, "kv", 2),
            ],
        )
        .await,
    );
    cluster.create_bucket().await;
    let _stopping = Stopping(&cluster);
    for node in &cluster.nodes {
        cluster.start(node);
    }
    setup(&cluster, &options).await;
    let (ns, idle) = (
        namespace(&cluster, "load").await?,
        namespace(&cluster, "retry").await?,
    );
    let ttl_written = api(&cluster, &ns).await?;
    let retried_revision = retry(&cluster, &idle).await?;
    // Every process stays up while S3 refuses: a home-DC write needs no S3 call.
    cluster.s3.set(Mode::Refuse);
    for n in 0..10 {
        let path = format!("{ROOT}/{ns}/values/no-s3-{n}");
        write(&cluster, &path, "PUT", &format!("no-s3-{n}"), "v").await?;
    }
    cluster.s3.set(Mode::Open);

    let load = Arc::new(Load::default());
    let mut tasks = Vec::new();
    for id in 0..WRITERS {
        tasks.push(tokio::spawn(writer(
            cluster.clone(),
            load.clone(),
            ns.clone(),
            id,
        )));
    }
    for id in 0..READERS {
        let seed = options.seed ^ (id as u64 + 1);
        tasks.push(tokio::spawn(reader(
            cluster.clone(),
            load.clone(),
            ns.clone(),
            seed,
        )));
    }
    let faulting = tokio::spawn(faults(cluster.clone(), load.clone(), options.seed));
    let until = Instant::now() + options.safety;
    while Instant::now() < until && !load.stop.load(Ordering::Relaxed) {
        sleep(Duration::from_millis(200)).await;
    }
    load.stop.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await.unwrap();
    }
    let faults = faulting.await.unwrap();
    if let Some(violation) = load.failure.lock().unwrap().clone() {
        return Err(violation);
    }
    for node in &cluster.nodes {
        if !node.running() {
            cluster.start(node);
        }
        until_ready(node).await;
    }
    finish(&cluster, &ns, &idle, &load, ttl_written).await?;
    let writes = load.write_ms.lock().unwrap().len();
    Ok(KvOutcome {
        faults,
        writes,
        reads: load.reads.load(Ordering::Relaxed),
        unanswered_reads: load.unanswered.load(Ordering::Relaxed),
        retried_revision,
        write_ms: percentiles(&load.write_ms),
        read_ms: percentiles(&load.read_ms),
    })
}

/// Waits for the volume hash space, writes the region topology and waits for every service's members.
async fn setup(cluster: &Cluster, options: &Options) {
    let admin = Admin::new();
    // Relays answer routes to member services only, so the harness asks with a `compute` certificate.
    let tls = Tls::start(
        &certificate_paths(&options.dir, HOLDER),
        Identity {
            service: "compute".into(),
            cell: CELL.into(),
            node_id: HOLDER.into(),
            host: "127.0.0.1".into(),
        },
        &admin,
    )
    .await
    .unwrap();
    let peers = Arc::new(Peers::new(&admin).with_tls(Some(tls)));
    let relays = cluster.addresses(Kind::Relay);
    let deadline = Instant::now() + Duration::from_secs(180);
    let logs = options.dir.display();
    while let Err(answer) = ready_owners(&peers, relays.clone()).await {
        assert!(
            Instant::now() < deadline,
            "volume did not take the hash space ({answer}); logs in {logs}"
        );
        sleep(Duration::from_millis(500)).await;
    }
    let stream = ("quicksilver".to_owned(), "infrastructure".to_owned());
    let record = topology().encode_to_vec();
    let key = bedrock_lib::actors::topology_key("eu");
    while submit(
        &cluster.tls,
        &cluster.write_address(),
        &stream,
        "topology-eu",
        &key,
        Some(&record),
    )
    .await
    .is_none()
    {
        assert!(
            Instant::now() < deadline,
            "the topology write did not commit; logs in {logs}"
        );
        sleep(Duration::from_millis(500)).await;
    }
    for (service, count) in [("compute", 2), ("gateway", 1), ("kv", 2)] {
        loop {
            let client = Client::new(&admin, peers.clone(), relays.clone(), String::new());
            let members = client.routes(service, None).await.map(|t| t.members.len());
            if members.as_ref().is_ok_and(|n| *n == count) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{service} members: {members:?}; logs in {logs}"
            );
            sleep(Duration::from_millis(500)).await;
        }
    }
    for node in &cluster.nodes {
        until_ready(node).await;
    }
}

/// Creates a namespace and waits until a write to it is acknowledged; its ID.
async fn namespace(cluster: &Cluster, title: &str) -> Result<String, Violation> {
    let kv = cluster.of(Kind::Kv).next().unwrap();
    let deadline = Instant::now() + BOUND;
    let id = loop {
        let body = json!({ "title": title }).to_string();
        if let Some((200, reply)) = rest(cluster, kv, "POST", ROOT, None, body).await
            && let Some(id) = parsed(&reply)["result"]["id"].as_str()
        {
            break id.to_owned();
        }
        expect("namespace created", Instant::now() < deadline, || {
            title.into()
        })?;
        sleep(Duration::from_millis(500)).await;
    };
    write(
        cluster,
        &format!("{ROOT}/{id}/values/ready"),
        "PUT",
        &format!("{title}-ready"),
        "1",
    )
    .await?;
    Ok(id)
}

/// The API surface on both cache nodes; returns when the TTL key was written.
async fn api(cluster: &Cluster, ns: &str) -> Result<Instant, Violation> {
    let nodes: Vec<_> = cluster.of(Kind::Kv).collect();
    let root = format!("{ROOT}/{ns}");
    let mut bulk: Vec<Value> = (1..=5)
        .map(|i| json!({"key": format!("api/list/{i}"), "value": format!("v{i}")}))
        .collect();
    bulk.push(json!({"key": "api/meta", "value": "m", "metadata": {"source": "crash"}}));
    bulk.push(json!({"key": "api/ttl", "value": "t", "expiration_ttl": TTL}));
    let ttl_written = Instant::now();
    let r1 = write(
        cluster,
        &format!("{root}/bulk"),
        "PUT",
        "api-bulk",
        &Value::from(bulk).to_string(),
    )
    .await?;
    for node in &nodes {
        let got = read(
            cluster,
            node,
            &format!("{root}/values/api/list/3?min_revision={r1}"),
        )
        .await?;
        expect("bulk value", got == (200, Bytes::from("v3")), || {
            format!("{}: {got:?}", node.name)
        })?;
        let got = read(
            cluster,
            node,
            &format!("{root}/values/api/ttl?min_revision={r1}"),
        )
        .await?;
        expect(
            "TTL value before expiry",
            got == (200, Bytes::from("t")),
            || format!("{got:?}"),
        )?;
        let (status, body) = read(cluster, node, &format!("{root}/metadata/api/meta")).await?;
        let metadata = parsed(&body)["result"].clone();
        expect(
            "metadata",
            status == 200 && metadata == json!({"source": "crash"}),
            || format!("{status} {metadata}"),
        )?;
    }
    let body =
        json!({"keys": ["api/meta", "api/absent"], "with_metadata": true, "min_revision": r1})
            .to_string();
    let (status, reply) = rest(
        cluster,
        nodes[1],
        "POST",
        &format!("{root}/bulk/get"),
        None,
        body,
    )
    .await
    .unwrap_or_default();
    let values = parsed(&reply)["result"]["values"].clone();
    expect(
        "bulk read",
        status == 200 && values["api/meta"]["value"] == "m" && values["api/absent"].is_null(),
        || format!("{status} {values}"),
    )?;

    // Pages alternate nodes while writes outside the prefix move the revision.
    let (mut names, mut cursor, mut page) = (Vec::new(), String::new(), 0);
    loop {
        let path =
            format!("{root}/keys?prefix=api/list/&limit=2&cursor={cursor}&min_revision={r1}");
        let (status, body) = read(cluster, nodes[page % 2], &path).await?;
        let body = parsed(&body);
        expect("list page", status == 200, || format!("{status} {body}"))?;
        names.extend(
            body["result"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|k| k["name"].as_str().unwrap_or("").to_owned()),
        );
        if body["result_info"]["list_complete"].as_bool() != Some(false) {
            break;
        }
        cursor = body["result_info"]["cursor"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        page += 1;
        write(
            cluster,
            &format!("{root}/values/api/other-{page}"),
            "PUT",
            &format!("api-other-{page}"),
            "o",
        )
        .await?;
    }
    let expected: Vec<String> = (1..=5).map(|i| format!("api/list/{i}")).collect();
    expect("pagination lists each key once", names == expected, || {
        format!("{names:?}")
    })?;

    let r2 = write(
        cluster,
        &format!("{root}/values/api/list/5"),
        "DELETE",
        "api-delete",
        "",
    )
    .await?;
    let r3 = write(
        cluster,
        &format!("{root}/bulk/delete"),
        "POST",
        "api-bulk-delete",
        r#"["api/list/4"]"#,
    )
    .await?;
    expect("deletes take revisions", r1 < r2 && r2 < r3, || {
        format!("{r1} {r2} {r3}")
    })?;
    for node in &nodes {
        for key in ["api/list/5", "api/list/4"] {
            let (status, _) = read(
                cluster,
                node,
                &format!("{root}/values/{key}?min_revision={r3}"),
            )
            .await?;
            expect("deleted keys read as absent", status == 404, || {
                format!("{}: {key} {status}", node.name)
            })?;
        }
        let (status, body) = read(
            cluster,
            node,
            &format!("{root}/keys?prefix=api/list/&min_revision={r3}"),
        )
        .await?;
        let listed = parsed(&body)["result"].as_array().map_or(0, Vec::len);
        expect(
            "listing after deletes",
            status == 200 && listed == 3,
            || format!("{status} {listed}"),
        )?;
    }
    Ok(ttl_written)
}

/// A write whose reply was cut, retried before and after the holder moved; its revision.
async fn retry(cluster: &Cluster, ns: &str) -> Result<u64, Violation> {
    let kv = cluster.of(Kind::Kv).next().unwrap();
    let path = format!("{ROOT}/{ns}/values/retried");
    let proxy = kv.write_proxy.as_ref().unwrap();
    proxy.set(Mode::CutReplies);
    let cut = rest(cluster, kv, "PUT", &path, Some("retried-1"), "first").await;
    proxy.set(Mode::Open);
    expect("cut reply", cut.is_none(), || format!("{cut:?}"))?;
    let revision = write(cluster, &path, "PUT", "retried-1", "first").await?;
    let again = write(cluster, &path, "PUT", "retried-1", "first").await?;
    expect(
        "a retry returns the original revision",
        again == revision,
        || format!("{revision} then {again}"),
    )?;
    for node in cluster.of(Kind::Compute) {
        bounce(cluster, node, Duration::from_secs(1)).await;
    }
    let moved = write(cluster, &path, "PUT", "retried-1", "first").await?;
    expect(
        "a retry after the holder moved returns the original revision",
        moved == revision,
        || format!("{revision} then {moved}"),
    )?;
    let next = write(
        cluster,
        &format!("{ROOT}/{ns}/values/next"),
        "PUT",
        "next-1",
        "n",
    )
    .await?;
    expect(
        "a retried write is applied once",
        next == revision + 1,
        || format!("{revision} then {next}"),
    )?;
    Ok(revision)
}

/// After the load: every key's last acknowledged value on both nodes, the sleeping actor's value, the TTL expiry and
/// no customer-KV namespace at any relay.
async fn finish(
    cluster: &Cluster,
    ns: &str,
    idle: &str,
    load: &Load,
    ttl_written: Instant,
) -> Result<(), Violation> {
    let acked = load.acked.lock().unwrap().clone();
    expect(
        "the load acknowledged writes",
        acked.len() == WRITERS * KEYS_PER_WRITER as usize,
        || format!("{acked:?}"),
    )?;
    for node in cluster.of(Kind::Kv) {
        for (key, (value, revision)) in &acked {
            let got = read(
                cluster,
                node,
                &format!("{ROOT}/{ns}/values/{key}?min_revision={revision}"),
            )
            .await?;
            expect(
                "no acknowledged write is lost",
                got == (200, Bytes::from(value.to_string())),
                || format!("{}: {key}={value} at {revision}: {got:?}", node.name),
            )?;
        }
        // A bulk read is a holder event, so the idle namespace's actor wakes for it.
        let body = json!({"keys": ["retried"], "with_metadata": true}).to_string();
        let path = format!("{ROOT}/{idle}/bulk/get");
        let (status, reply) = rest(cluster, node, "POST", &path, None, body)
            .await
            .unwrap_or_default();
        let value = parsed(&reply)["result"]["values"]["retried"]["value"].clone();
        expect(
            "a sleeping actor wakes with its value",
            status == 200 && value == "first",
            || format!("{status} {value}"),
        )?;
    }
    let expiry = ttl_written + Duration::from_secs(TTL + 1);
    sleep(expiry.saturating_duration_since(Instant::now())).await;
    for node in cluster.of(Kind::Kv) {
        let (status, _) = read(cluster, node, &format!("{ROOT}/{ns}/values/api/ttl")).await?;
        expect("expired values read as absent", status == 404, || {
            format!("{}: {status}", node.name)
        })?;
    }
    for relay in cluster.of(Kind::Relay) {
        let address = format!("127.0.0.1:{}", relay.admin);
        for query in ["dataset=kv", "service=kv"] {
            let path = format!("/introspect/namespaces?{query}");
            let answer = request(None, &address, "GET", &path, &[], Vec::new()).await;
            let items = answer
                .as_ref()
                .map(|(_, body)| parsed(body)["items"].clone());
            expect(
                "no customer-KV relay subscription",
                items == Some(json!([])),
                || format!("{}: {path}: {answer:?}", relay.name),
            )?;
        }
    }
    Ok(())
}
