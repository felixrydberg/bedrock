//! #61 / B-29: customer KV end to end on real processes, as amended for S-18 (#126): relays, Quicksilver, three
//! `bedrock-volume` slots, a cell Gateway, two `bedrock-compute` hosts running the built-in KV actor and two
//! `bedrock-kv` cache nodes serving the REST API, in one cell. The run, in order:
//!
//! - **API.** Bulk writes with metadata and TTL, values, metadata, bulk reads, deletes, bulk deletes and prefix listing
//!   whose pages alternate nodes while the namespace revision moves.
//! - **Retry.** A write whose reply is lost commits at the next revision, and retries with its idempotency key, also
//!   while each Compute host in turn is down so the holder moves, return that revision; the next write takes the next.
//! - **No S3 on the commit path.** With S3 refused, overwrites of a key still in the overlay are acknowledged. Keys
//!   flushed to the cold tier, or never written, are read from S3 for their quota charge, by design.
//! - **Load.** Writers and readers run while a Compute host, a volume slot, a KV cache node or a relay is killed and
//!   restarted in turn. Every write must be acknowledged within [`BOUND`] (retrying its idempotency key), and a read
//!   at an acknowledged write's revision never returns an older value, nor one never written. The retry namespace
//!   stays idle meanwhile, so its actor sleeps, and must wake with its value afterwards.
//! - **End.** Every key reads its last acknowledged value on both cache nodes, the TTL key reads as absent, and no
//!   relay carries a customer-KV namespace.
//!
//! Superseded by S-18 and left out, as the user decided on 2026-11-30: the per-namespace S3 reader scenarios (cold
//! open, eviction/reopen, bounded handles, delayed S3 reads, checkpoint publication, relay loss under S3 reads, one
//! namespace's corruption). Leader changes wait for #75 / B-09b.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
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
/// One REST exchange; a write after a holder kill waits out a slot lease and a wake.
const TIMEOUT: Duration = Duration::from_secs(30);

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
    exchange(cluster, node, method, path, retry, body)
        .await
        .ok()
}

/// [`rest`], with why there was no answer.
async fn exchange(
    cluster: &Cluster,
    node: &Node,
    method: &str,
    path: &str,
    retry: Option<&str>,
    body: impl Into<Vec<u8>>,
) -> Result<(u16, Bytes), String> {
    revised(cluster, node, method, path, retry, body)
        .await
        .map(|(status, body, _)| (status, body))
}

/// [`exchange`], with the answer's `x-bedrock-revision`.
async fn revised(
    cluster: &Cluster,
    node: &Node,
    method: &str,
    path: &str,
    retry: Option<&str>,
    body: impl Into<Vec<u8>>,
) -> Result<(u16, Bytes, Option<u64>), String> {
    let mut request = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", "kv")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json");
    if let Some(retry) = retry {
        request = request.header("idempotency-key", retry);
    }
    let request = request
        .body(http_body_util::Full::new(Bytes::from(body.into())))
        .unwrap();
    let address = format!("127.0.0.1:{}", node.write_proxy.as_ref().unwrap().port);
    let identity = Identity {
        service: "kv".into(),
        cell: CELL.into(),
        node_id: node.name.clone(),
        host: "127.0.0.1".into(),
    };
    let attempt = async {
        let io = cluster
            .tls
            .dial_to(&address, &identity)
            .await
            .map_err(|e| e.to_string())?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(io))
                .await
                .map_err(|e| e.to_string())?;
        tokio::spawn(connection);
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let revision = response
            .headers()
            .get("x-bedrock-revision")
            .and_then(|v| v.to_str().ok()?.parse().ok());
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        Ok((status, body, revision))
    };
    tokio::time::timeout(TIMEOUT, attempt)
        .await
        .map_err(|_| format!("no answer within {TIMEOUT:?}"))?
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
        let answer = exchange(
            cluster,
            nodes[attempt % nodes.len()],
            method,
            path,
            Some(retry),
            body,
        )
        .await;
        match &answer {
            Ok((200, _)) if Instant::now() > deadline => {
                return Err(broke(
                    "write acknowledged within the bound",
                    format!("{method} {path} ({retry}) acknowledged after {BOUND:?}"),
                ));
            }
            Ok((200, reply)) => {
                return parsed(reply)["result"]["revision"]
                    .as_u64()
                    .ok_or_else(|| broke("write reply", format!("{path}: {reply:?}")));
            }
            Ok((status, reply)) if (400..500).contains(status) && *status != 429 => {
                return Err(broke(
                    "write accepted",
                    format!("{method} {path}: {status} {reply:?}"),
                ));
            }
            _ if Instant::now() >= deadline => {
                return Err(broke(
                    "write acknowledged within the bound",
                    format!("{method} {path} ({retry}) after {BOUND:?}, last {answer:?}"),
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
            Some((status, _)) if status < 500 && Instant::now() > deadline => {
                return Err(broke(
                    "read answered within the bound",
                    format!("{}: GET {path} answered after {BOUND:?}", node.name),
                ));
            }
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

/// A GET of a value at `min_revision` on `node`, retried like [`read`]: its status and body, after checking that a found
/// value's `x-bedrock-revision` is at least `min_revision`.
async fn value_at(
    cluster: &Cluster,
    node: &Node,
    path: &str,
    min_revision: u64,
) -> Result<(u16, Bytes), Violation> {
    let deadline = Instant::now() + BOUND;
    loop {
        match revised(cluster, node, "GET", path, None, Vec::new()).await {
            Ok((status, _, _)) if status < 500 && Instant::now() > deadline => {
                return Err(broke(
                    "read answered within the bound",
                    format!("{}: GET {path} answered after {BOUND:?}", node.name),
                ));
            }
            Ok((200, body, revision)) => {
                expect(
                    "a value's revision is at least the minimum",
                    revision.is_some_and(|r| r >= min_revision),
                    || format!("{}: GET {path}: {revision:?}", node.name),
                )?;
                return Ok((200, body));
            }
            Ok((status, body, _)) if status < 500 => return Ok((status, body)),
            answer if Instant::now() >= deadline => {
                return Err(broke(
                    "read answered within the bound",
                    format!("{}: GET {path}, last {answer:?}", node.name),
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
    /// Set while a killed process is down or restarting.
    down: AtomicBool,
    /// Checked reads sent while `down` was set.
    reads_while_down: AtomicU64,
    writes: AtomicUsize,
    /// Whether any relay (before a kill or at finish) observed `bedrock-kv` following `membership`.
    saw_kv_membership: AtomicBool,
    /// Forbidden `bedrock_relay_follows_total` samples observed across all relay incarnations.
    forbidden_relay_follows: Mutex<Vec<String>>,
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
                    load.writes.fetch_add(1, Ordering::Relaxed);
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
        let while_down = load.down.load(Ordering::Relaxed);
        let answer = revised(&cluster, node, "GET", &path, None, Vec::new()).await;
        // Every value the answer can hold had been sent by now.
        let sent = load.sent.lock().unwrap()[&key];
        load.reads.fetch_add(1, Ordering::Relaxed);
        let read = match answer {
            Ok((200, _, at)) if at.is_none_or(|at| at < revision) => {
                return load.fail(broke(
                    "a value's revision is at least the minimum",
                    format!("{}: {key} at {at:?}, min_revision {revision}", node.name),
                ));
            }
            Ok((200, body, _)) => std::str::from_utf8(&body)
                .ok()
                .and_then(|s| s.parse::<u64>().ok()),
            Ok((404, _, _)) => {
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
            Some(_) if while_down => {
                load.reads_while_down.fetch_add(1, Ordering::Relaxed);
            }
            Some(_) => {}
            None => return load.fail(broke("value bytes", format!("{}: {key}", node.name))),
        }
    }
}

/// Scrapes one relay's `/metrics` for `bedrock_relay_follows_total` samples, preserving
/// observations across relay kills and restarts.
async fn scrape_relay_follows(relay: &Node, load: &Load) -> Result<(), String> {
    let address = format!("127.0.0.1:{}", relay.admin);
    let answer = request(None, &address, "GET", "/metrics", &[], Vec::new()).await;
    let Some((200, body)) = answer.as_ref() else {
        return Err(format!("{}: /metrics: {answer:?}", relay.name));
    };
    let page = String::from_utf8_lossy(body);
    if !page.trim_end().ends_with("# EOF") {
        return Err(format!("{}: /metrics truncated", relay.name));
    }
    for line in page
        .lines()
        .filter(|l| l.starts_with("bedrock_relay_follows_total{"))
    {
        if line.contains(r#"service="kv""#) && line.contains(r#"dataset="membership""#) {
            load.saw_kv_membership.store(true, Ordering::Relaxed);
        }
        if line.contains(r#"dataset="kv""#)
            || (line.contains(r#"service="kv""#) && !line.contains(r#"dataset="membership""#))
        {
            load.forbidden_relay_follows
                .lock()
                .unwrap()
                .push(format!("{}: {line}", relay.name));
        }
    }
    Ok(())
}

/// Kills one process and restarts it once its data dir is released.
async fn bounce(cluster: &Cluster, node: &Node, down: Duration) {
    cluster.kill(node);
    sleep(down).await;
    cluster.start(node);
    until_ready(node).await;
}

/// Kills a Compute host, a volume slot, a KV cache node or a relay in turn until the load stops: one of each kind
/// first, so a short run still covers them all. Returns the faults run and the kinds they covered.
async fn faults(cluster: Arc<Cluster>, load: Arc<Load>, seed: u64) -> (usize, BTreeSet<String>) {
    let mut rng = StdRng::seed_from_u64(seed);
    let groups: Vec<Vec<_>> = [Kind::Compute, Kind::Volume, Kind::Kv, Kind::Relay]
        .into_iter()
        .map(|kind| cluster.of(kind).cloned().collect())
        .collect();
    let longest = groups.iter().map(Vec::len).max().unwrap_or(0);
    let targets: Vec<_> = (0..longest)
        .flat_map(|i| groups.iter().filter_map(move |group| group.get(i).cloned()))
        .collect();
    let (mut count, mut kinds) = (0, BTreeSet::new());
    while !load.stop.load(Ordering::Relaxed) {
        let node = &targets[count % targets.len()];
        kinds.insert(format!("{:?}", node.kind));
        if node.kind == Kind::Relay
            && let Err(detail) = scrape_relay_follows(node, &load).await
        {
            load.fail(broke("relay /metrics scraped before kill", detail));
            break;
        }
        load.down.store(true, Ordering::Relaxed);
        bounce(
            &cluster,
            node,
            Duration::from_millis(rng.gen_range(500..4_000)),
        )
        .await;
        load.down.store(false, Ordering::Relaxed);
        count += 1;
        sleep(Duration::from_millis(rng.gen_range(1_000..3_000))).await;
    }
    (count, kinds)
}

/// What a KV run saw.
#[derive(Debug)]
pub struct KvOutcome {
    pub faults: usize,
    pub writes: usize,
    pub reads: u64,
    pub unanswered_reads: u64,
    pub retried_revision: u64,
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
    // A fresh namespace, before any of its events expire (60 s): the expiry cleanup scans the cold tier.
    let hot = namespace(&cluster, "no-s3").await?;
    no_s3(&cluster, &hot).await?;
    let (ns, idle) = (
        namespace(&cluster, "load").await?,
        namespace(&cluster, "retry").await?,
    );
    let ttl_written = api(&cluster, &ns).await?;
    let retried_revision = retry(&cluster, &idle).await?;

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
    let (faults, kinds) = faulting.await.unwrap();
    if let Some(violation) = load.failure.lock().unwrap().clone() {
        return Err(violation);
    }
    expect("every kind was killed under load", kinds.len() == 4, || {
        format!("only {kinds:?}; raise BEDROCK_CRASH_SECONDS")
    })?;
    let checked = load.reads_while_down.load(Ordering::Relaxed);
    expect(
        "reads were checked while a process was down",
        checked > 0,
        String::new,
    )?;
    for node in &cluster.nodes {
        if !node.running() {
            cluster.start(node);
        }
        until_ready(node).await;
    }
    finish(&cluster, &ns, &idle, &load, ttl_written).await?;
    Ok(KvOutcome {
        faults,
        writes: load.writes.load(Ordering::Relaxed),
        reads: load.reads.load(Ordering::Relaxed),
        unanswered_reads: load.unanswered.load(Ordering::Relaxed),
        retried_revision,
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

/// With S3 refused, overwrites of a key still in the slots' overlay are acknowledged: the commit needs no S3 call. A
/// KV write reads each key's old value for its quota charge and the retry record of its idempotency key, and once
/// events or values expire its cleanup scans the expiry index. A key flushed to the cold tier (every second) or never
/// written, and every scan of a flushed actor, is read from S3 by design (user decision, 2026-11-30). So these
/// overwrites carry no idempotency key and run in a namespace with nothing expired yet: nothing is faulted here, and
/// each must be answered. A flush between the first
/// write and the refusal would make the first overwrite such a read, so that round starts again.
async fn no_s3(cluster: &Cluster, ns: &str) -> Result<(), Violation> {
    let path = format!("{ROOT}/{ns}/values/no-s3");
    let kv = cluster.of(Kind::Kv).next().unwrap();
    let mut last = String::new();
    for round in 0..3 {
        write(cluster, &path, "PUT", &format!("no-s3-{round}"), "open").await?;
        cluster.s3.set(Mode::Refuse);
        let mut acknowledged = 0;
        for n in 0..10 {
            match exchange(cluster, kv, "PUT", &path, None, n.to_string()).await {
                Ok((200, _)) => acknowledged += 1,
                answer => {
                    last = format!("overwrite {n} of round {round}: {answer:?}");
                    break;
                }
            }
        }
        cluster.s3.set(Mode::Open);
        if acknowledged == 10 {
            return Ok(());
        }
    }
    Err(broke("a commit needs no S3 call", last))
}

/// Creates a namespace and waits until a write to it is acknowledged; its ID.
async fn namespace(cluster: &Cluster, title: &str) -> Result<String, Violation> {
    let kv = cluster.of(Kind::Kv).next().unwrap();
    let deadline = Instant::now() + BOUND;
    // Create is not idempotent: an attempt whose answer was lost may have created its title, so each takes its own.
    let mut attempt = 0;
    let id = loop {
        attempt += 1;
        let body = json!({ "title": format!("{title}-{attempt}") }).to_string();
        let answer = exchange(cluster, kv, "POST", ROOT, None, body).await;
        if let Ok((200, reply)) = &answer
            && let Some(id) = parsed(reply)["result"]["id"].as_str()
        {
            break id.to_owned();
        }
        expect("namespace created", Instant::now() < deadline, || {
            format!("{title}: {answer:?}")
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
    let r1 = write(
        cluster,
        &format!("{root}/bulk"),
        "PUT",
        "api-bulk",
        &Value::from(bulk).to_string(),
    )
    .await?;
    // The holder resolves the TTL when it admits the write, before this acknowledgement.
    let ttl_written = Instant::now();
    for node in &nodes {
        let got = value_at(
            cluster,
            node,
            &format!("{root}/values/api/list/3?min_revision={r1}"),
            r1,
        )
        .await?;
        expect("bulk value", got == (200, Bytes::from("v3")), || {
            format!("{}: {got:?}", node.name)
        })?;
        let got = value_at(
            cluster,
            node,
            &format!("{root}/values/api/ttl?min_revision={r1}"),
            r1,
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
    let wanted = json!({
        "api/meta": {"value": "m", "metadata": {"source": "crash"}},
        "api/absent": null,
    });
    expect("bulk read", status == 200 && values == wanted, || {
        format!("{status} {values}")
    })?;

    // Pages alternate nodes while writes outside the prefix move the revision.
    let (mut names, mut cursor, mut page) = (Vec::new(), String::new(), 0);
    loop {
        let path =
            format!("{root}/keys?prefix=api/list/&limit=2&cursor={cursor}&min_revision={r1}");
        let (status, body) = read(cluster, nodes[page % 2], &path).await?;
        let body = parsed(&body);
        let keys = body["result"].as_array().cloned().unwrap_or_default();
        // Five keys at two a page: 2, 2, then 1 with the listing complete.
        let last = page == 2;
        expect(
            "list pages of 2, 2 and 1",
            status == 200
                && keys.len() == if last { 1 } else { 2 }
                && body["result_info"]["list_complete"].as_bool() == Some(last),
            || format!("page {page}: {status} {body}"),
        )?;
        names.extend(
            keys.iter()
                .map(|k| k["name"].as_str().unwrap_or("").to_owned()),
        );
        if last {
            break;
        }
        let next = body["result_info"]["cursor"].as_str().unwrap_or("");
        expect(
            "an incomplete page has a new cursor",
            !next.is_empty() && next != cursor,
            || format!("{body}"),
        )?;
        cursor = next.to_owned();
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

/// A write whose reply was lost, retried while each Compute host in turn is down; its revision.
async fn retry(cluster: &Cluster, ns: &str) -> Result<u64, Violation> {
    let kv = cluster.of(Kind::Kv).next().unwrap();
    let base = write(
        cluster,
        &format!("{ROOT}/{ns}/values/base"),
        "PUT",
        "base-1",
        "b",
    )
    .await?;
    let path = format!("{ROOT}/{ns}/values/retried");
    // The Gateway's replies are held: the KV node's open connection carries the write to the holder, which commits it,
    // and the answer never comes back, so the outcome is unknown. (Holding the KV node's own replies would hold its TLS
    // handshake, and the write would never arrive.)
    let gateway = cluster.of(Kind::Gateway).next().unwrap();
    gateway.proxy.set(Mode::StallReplies);
    let lost = rest(cluster, kv, "PUT", &path, Some("retried-1"), "first").await;
    gateway.proxy.set(Mode::Open);
    // The KV node gives up on the holder and answers a retryable 503, or no answer arrives at all.
    expect(
        "the lost reply is not an acknowledgement",
        !matches!(lost, Some((200, _))),
        || format!("{lost:?}"),
    )?;
    // It committed at the next revision before any retry.
    let revision = base + 1;
    let (status, body) = value_at(
        cluster,
        kv,
        &format!("{path}?min_revision={revision}"),
        revision,
    )
    .await?;
    expect(
        "the write whose reply was lost committed",
        status == 200 && body == "first",
        || format!("{status} {body:?}"),
    )?;
    let again = write(cluster, &path, "PUT", "retried-1", "first").await?;
    expect(
        "a retry returns the original revision",
        again == revision,
        || format!("{revision} then {again}"),
    )?;
    // Each Compute host in turn is down while the retry runs, so one of these retries runs with the holder gone.
    for node in cluster.of(Kind::Compute) {
        cluster.kill(node);
        let moved = write(cluster, &path, "PUT", "retried-1", "first").await;
        cluster.start(node);
        until_ready(node).await;
        let moved = moved?;
        expect(
            "a retry while the holder is down returns the original revision",
            moved == revision,
            || format!("{} down: {revision} then {moved}", node.name),
        )?;
    }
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

/// Actor wakes the Compute hosts have counted since they started. Every host must answer with a complete metrics page;
/// one with no wake since its restart has no counter line yet, which counts as zero.
async fn wakes(cluster: &Cluster) -> Result<u64, Violation> {
    let mut sum = 0;
    for node in cluster.of(Kind::Compute) {
        let address = format!("127.0.0.1:{}", node.admin);
        let answer = request(None, &address, "GET", "/metrics", &[], Vec::new()).await;
        let count = answer.as_ref().and_then(|(status, body)| {
            let page = String::from_utf8_lossy(body);
            if *status != 200 || !page.trim_end().ends_with("# EOF") {
                return None;
            }
            page.lines()
                .filter(|line| line.starts_with("bedrock_compute_actor_wake_seconds_count"))
                .map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
                .sum::<Option<u64>>()
        });
        sum += count.ok_or_else(|| {
            broke(
                "wake counter readable",
                format!("{}: {answer:?}", node.name),
            )
        })?;
    }
    Ok(sum)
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
            let got = value_at(
                cluster,
                node,
                &format!("{ROOT}/{ns}/values/{key}?min_revision={revision}"),
                *revision,
            )
            .await?;
            expect(
                "no acknowledged write is lost",
                got == (200, Bytes::from(value.to_string())),
                || format!("{}: {key}={value} at {revision}: {got:?}", node.name),
            )?;
        }
        // A bulk read is a holder event: the idle namespace's actor, asleep since before the load, wakes for it.
        let before = wakes(cluster).await?;
        let body = json!({"keys": ["retried"], "with_metadata": true}).to_string();
        let path = format!("{ROOT}/{idle}/bulk/get");
        let (status, reply) = rest(cluster, node, "POST", &path, None, body)
            .await
            .unwrap_or_default();
        if node.name == "kv-1" {
            let after = wakes(cluster).await?;
            expect("the idle actor woke", after > before, || {
                format!("wakes {before} then {after}")
            })?;
        }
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
        if let Err(detail) = scrape_relay_follows(relay, load).await {
            return Err(broke(
                "no customer-KV or non-membership kv-service relay subscription",
                detail,
            ));
        }
    }
    let forbidden = load.forbidden_relay_follows.lock().unwrap().clone();
    expect(
        "no customer-KV or non-membership kv-service relay subscription",
        forbidden.is_empty(),
        || format!("forbidden relay follows: {forbidden:?}"),
    )?;
    expect(
        "at least one relay observed bedrock-kv following membership",
        load.saw_kv_membership.load(Ordering::Relaxed),
        || {
            "no relay reported bedrock_relay_follows_total for service=\"kv\", dataset=\"membership\"".into()
        },
    )?;
    Ok(())
}
