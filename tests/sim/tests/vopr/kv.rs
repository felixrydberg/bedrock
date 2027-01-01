//! #77 / B-58: customer KV in the fixed load. Namespaces are created, read, listed and deleted through `bedrock-kv`'s
//! management API, and their data is written, read at minimum revisions, read absent and listed through its REST API,
//! by the namespace actors on Compute behind a cell Gateway with slots on three volume nodes. Every answer has an expected
//! result in the history: data at a namespace's revision, and directory records through the infrastructure follower.
//!
//! Each lifecycle keeps one namespace at a time: it creates it, runs [`CLIENTS`] clients of [`OPS`] requests on it, and
//! deletes it, after which the namespace refuses writes and reads at its deletion's directory revision. Clients pause
//! longer than [`IDLE`] now and then, so holders sleep and the next request wakes one. Values outgrow each namespace's
//! share of the 1 MiB value caches. The seed decides only arrival, hot keys and sizes, as for the rest of the load.

use super::*;

use bedrock_compute::actors::host::IDLE;
use bedrock_lib::kv::Record;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde_json::{Value as Json, json};

pub const TENANT: &str = "vopr";
/// Namespaces live at once, each in its own lifecycle.
const LIFECYCLES: usize = 2;
const CLIENTS: usize = 2;
/// Requests each client sends to one namespace.
const OPS: u64 = 40;
/// A client pauses past [`IDLE`] after this many requests.
const QUIET_EVERY: u64 = 20;
const KEYS: u32 = 16;
const BULK_KEYS: std::ops::RangeInclusive<usize> = 1..=4;
const PADDING: usize = 8192;
const PAGE: usize = 4;
/// Deleted namespaces kept by ID for listing checks; older ones keep only a digest of their ID, so long soaks stay small.
const DELETED_KEPT: usize = 256;

/// The customer-KV load's state, shared by its tasks.
#[derive(Default)]
pub struct Load {
    /// New requests may start.
    pub running: AtomicBool,
    /// Tasks still sending; each finishes what it started.
    pub tasks: AtomicUsize,
    /// Creates whose namespace is not known yet: a listing may show it.
    creating: AtomicUsize,
    state: Mutex<State>,
    /// Answers by request type, so a seed shows what it exercised.
    pub answered: Mutex<BTreeMap<&'static str, u64>>,
}

fn answered(run: &Run, request: &'static str) {
    *run.kv.answered.lock().unwrap().entry(request).or_default() += 1;
}

#[derive(Default)]
struct State {
    live: BTreeMap<String, Arc<Namespace>>,
    /// Deleted namespaces with their deletion's directory revision.
    deleted: BTreeMap<String, u64>,
    /// Digests of deleted namespaces past [`DELETED_KEPT`], and the highest deletion revision among them.
    // ponytail: 8 bytes per deletion still grows; a Bloom filter if a soak ever outgrows it.
    pruned: BTreeSet<u64>,
    pruned_through: u64,
}

impl State {
    fn pruned(&self, id: &str) -> bool {
        self.pruned.contains(&digest(id))
    }
}

fn digest(id: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::hash::DefaultHasher::new();
    id.hash(&mut hasher);
    hasher.finish()
}

struct Namespace {
    id: String,
    title: String,
    /// A directory revision that holds the namespace, the floor of every request to it.
    created: u64,
    /// The highest revision a client saw acknowledged: the next read's minimum.
    acked: AtomicU64,
    /// Writes sent so far. Each commits at most one revision, so an answer served before the `n`th write was sent
    /// reflects a revision of at most `n - 1`.
    started: AtomicU64,
    deleting: AtomicBool,
    /// Checks of answers that name no revision, run once the namespace's history is complete.
    deferred: Mutex<Vec<Check>>,
}

impl Namespace {
    fn stream(&self) -> Stream {
        ("kv".into(), self.id.clone())
    }

    fn root(&self) -> String {
        format!("{}/{}", namespaces(), self.id)
    }
}

fn namespaces() -> String {
    format!("/client/v4/accounts/{TENANT}/storage/kv/namespaces")
}

pub fn infrastructure() -> Stream {
    ("quicksilver".into(), "infrastructure".into())
}

fn record_key(id: &str) -> Key {
    bedrock_kv::namespaces::key(id)
}

fn key_of(n: u32) -> Key {
    format!("a{n:02}").into_bytes()
}

fn text(key: &[u8]) -> &str {
    std::str::from_utf8(key).expect("the load's keys are text")
}

fn lifecycle(detail: String) -> Violation {
    Violation {
        invariant: "NamespaceLifecycle",
        detail,
    }
}

/// Starts the load: the region's topology first, which every actor placement reads, then the lifecycles.
pub fn start(run: &Arc<Run>) {
    run.kv.running.store(true, Ordering::SeqCst);
    let started = run.clone();
    spawn(run, async move {
        let topology = bedrock_lib::actors::Topology {
            format_version: bedrock_lib::actors::FORMAT_VERSION,
            region: "eu".into(),
            version: 1,
            dcs: vec![bedrock_lib::actors::Dc {
                name: DC.into(),
                cells: vec![CELL.into()],
            }],
            previous_dcs: Vec::new(),
        };
        let (key_path, key_value) =
            harness::wrapped_tenant_key_entry(TENANT, "eu", &started.sim_provider).await;
        let changes = [
            (
                bedrock_lib::actors::topology_key("eu"),
                Some(topology.encode_to_vec()),
            ),
            (key_path, Some(key_value)),
        ];
        let stream = infrastructure();
        let _write = started.write();
        loop {
            if started.failed() {
                return;
            }
            let address = format!("{API}:7002");
            if let Some(sequence) = submit(&address, &stream, "topology", &changes).await {
                let mut history = started.history.lock().unwrap();
                let acknowledged =
                    history.acknowledged_changes(&stream, sequence, "topology", &changes);
                drop(history);
                started.check(acknowledged);
                break;
            }
            sleep(Duration::from_millis(200)).await;
        }
        for n in 0..LIFECYCLES {
            spawn(&started, lifecycle_of(started.clone(), n));
        }
    });
}

/// Runs `task` counted in [`Load::tasks`].
fn spawn(run: &Arc<Run>, task: impl Future<Output = ()> + Send + 'static) {
    run.kv.tasks.fetch_add(1, Ordering::SeqCst);
    let run = run.clone();
    tokio::spawn(async move {
        task.await;
        run.kv.tasks.fetch_sub(1, Ordering::SeqCst);
    });
}

fn running(run: &Run) -> bool {
    run.kv.running.load(Ordering::SeqCst) && !run.failed()
}

/// One request to a `bedrock-kv` node, either of them: its status, `x-bedrock-revision` and body. `None` means the
/// outcome is unknown.
async fn http(
    run: &Run,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Option<(u16, Option<u64>, Bytes)> {
    let ip = KVS[thread_rng().gen_range(0..KVS.len())];
    let attempt = async {
        let tcp = tokio::net::TcpStream::connect(format!("{ip}:{KV_PORT}"))
            .await
            .ok()?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
            .await
            .ok()?;
        tokio::spawn(connection);
        let mut request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header("host", "kv")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("content-type", "application/json");
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let response = sender
            .send_request(request.body(Full::new(Bytes::from(body))).unwrap())
            .await
            .ok()?;
        let status = response.status().as_u16();
        let revision = response
            .headers()
            .get("x-bedrock-revision")
            .map(|value| value.to_str().unwrap().parse().unwrap());
        let body = response.into_body().collect().await.ok()?.to_bytes();
        Some((status, revision, body))
    };
    let answer = tokio::time::timeout(Duration::from_secs(5), attempt)
        .await
        .ok()
        .flatten();
    if !matches!(answer, Some((200, ..))) {
        let status = answer.as_ref().map_or(0, |(status, ..)| *status);
        *run.kv
            .answered
            .lock()
            .unwrap()
            .entry(unanswered(status))
            .or_default() += 1;
        if let Some((500.., _, body)) = &answer {
            run.record(format!("kv {method} {path}: {status} {}", message(body)));
        }
    }
    answer
}

/// The name a failed answer is counted under, 0 for no answer.
fn unanswered(status: u16) -> &'static str {
    match status {
        0 => "no-answer",
        404 => "404",
        409 => "409",
        500 => "500",
        503 => "503",
        _ => "other",
    }
}

fn json_of(body: &[u8]) -> Json {
    serde_json::from_slice(body).expect("bedrock-kv answers JSON")
}

fn message(body: &[u8]) -> String {
    serde_json::from_slice::<Json>(body)
        .ok()
        .and_then(|body| Some(body["errors"][0]["message"].as_str()?.to_owned()))
        .unwrap_or_default()
}

async fn pause() {
    sleep(Duration::from_millis(thread_rng().gen_range(50..500))).await;
}

async fn lifecycle_of(run: Arc<Run>, n: usize) {
    let mut generation = 0;
    while running(&run) {
        generation += 1;
        let title = format!("vopr-{n}-{generation}");
        run.kv.creating.fetch_add(1, Ordering::SeqCst);
        let created = create(&run, &title).await;
        run.kv.creating.fetch_sub(1, Ordering::SeqCst);
        let Some(namespace) = created else {
            return;
        };
        let active = Arc::new(AtomicUsize::new(CLIENTS));
        for c in 0..CLIENTS {
            let (run, namespace, active) = (run.clone(), namespace.clone(), active.clone());
            spawn(&run.clone(), async move {
                client(&run, &namespace, c).await;
                active.fetch_sub(1, Ordering::SeqCst);
            });
        }
        while active.load(Ordering::SeqCst) > 0 {
            sleep(Duration::from_millis(thread_rng().gen_range(1_000..4_000))).await;
            if running(&run) {
                read_namespace(&run, &namespace).await;
                list_namespaces(&run).await;
            }
        }
        // A namespace the load stopped in stays, for the final reads after the faults.
        if !running(&run) {
            return;
        }
        let Some(deleted) = delete(&run, &namespace).await else {
            return;
        };
        refused(&run, &namespace, deleted).await;
        finish(&run, &namespace);
    }
}

/// Creates a namespace titled `title`. A retry after an unknown outcome answers that the title is taken, and the
/// namespace that took it is then found by title, which is unique per tenant.
async fn create(run: &Arc<Run>, title: &str) -> Option<Arc<Namespace>> {
    let body = json!({ "title": title }).to_string().into_bytes();
    loop {
        if run.failed() {
            return None;
        }
        match http(run, "POST", &namespaces(), &[], body.clone()).await {
            Some((200, _, answer)) => {
                let result = &json_of(&answer)["result"];
                let id = result["id"].as_str().unwrap().to_owned();
                let revision = result["revision"].as_u64().unwrap();
                let mut seen = result["title"].as_str().unwrap().to_owned();
                if run.garbles(Garble::NamespaceCreate) {
                    seen.push('!');
                }
                let (key, wanted, created) = (record_key(&id), title.to_owned(), id.clone());
                run.pend(
                    &infrastructure(),
                    revision,
                    Box::new(move |history| {
                        let stream = infrastructure();
                        if history.blind(&stream, revision - 1) || history.blind(&stream, revision) {
                            return Ok(());
                        }
                        let record = history.value_at(&stream, revision, &key).map(Record::decode);
                        let fresh = history.value_at(&stream, revision - 1, &key).is_none();
                        match record {
                            Some(Ok(r))
                                if fresh
                                    && r.id == created
                                    && r.tenant == TENANT
                                    && r.title == wanted
                                    && seen == wanted =>
                            {
                                Ok(())
                            }
                            other => Err(lifecycle(format!(
                                "create of {wanted:?} answered {created} titled {seen:?} at {revision}, which holds \
                                 {other:?} (fresh {fresh})"
                            ))),
                        }
                    }),
                );
                answered(run, "create");
                return Some(adopt(run, id, title, revision));
            }
            Some((400, _, answer)) if message(&answer).contains("already exists") => {
                return found(run, title).await;
            }
            // 409: the directory moved under every attempt, and nothing committed.
            Some((status @ 400..500, _, answer)) if status != 409 => {
                run.check(Err(lifecycle(format!(
                    "create of {title:?} answered {status}: {}",
                    message(&answer)
                ))));
                return None;
            }
            _ => pause().await,
        }
    }
}

/// The namespace an earlier, unanswered create of `title` made. A listing from a lagging copy may not show it yet.
async fn found(run: &Arc<Run>, title: &str) -> Option<Arc<Namespace>> {
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    loop {
        if run.failed() {
            return None;
        }
        let path = format!("{}?per_page=1000", namespaces());
        if let Some((200, _, answer)) = http(run, "GET", &path, &[], Vec::new()).await {
            let listed = json_of(&answer)["result"].as_array().unwrap().clone();
            let Some(id) = listed
                .iter()
                .find(|n| n["title"] == title)
                .map(|n| n["id"].as_str().unwrap().to_owned())
            else {
                if bedrock_lib::monotonic_now() >= deadline {
                    run.check(Err(lifecycle(format!("{title:?} is taken but not listed"))));
                    return None;
                }
                pause().await;
                continue;
            };
            // A read of the record itself names a revision that holds it; a listing's is only its lowest range's.
            let path = format!("{}/{id}", namespaces());
            if let Some((200, _, answer)) = http(run, "GET", &path, &[], Vec::new()).await {
                let revision = json_of(&answer)["result"]["revision"].as_u64().unwrap();
                return Some(adopt(run, id, title, revision));
            }
        }
        pause().await;
    }
}

fn adopt(run: &Run, id: String, title: &str, created: u64) -> Arc<Namespace> {
    let namespace = Arc::new(Namespace {
        id: id.clone(),
        title: title.to_owned(),
        created,
        acked: AtomicU64::new(0),
        started: AtomicU64::new(0),
        deleting: AtomicBool::new(false),
        deferred: Mutex::default(),
    });
    let mut state = run.kv.state.lock().unwrap();
    state.live.insert(id, namespace.clone());
    namespace
}

/// A live namespace reads back at its creation's revision or later, as the directory holds it.
async fn read_namespace(run: &Run, namespace: &Namespace) {
    let path = format!("{}?min_revision={}", namespace.root(), namespace.created);
    match http(run, "GET", &path, &[], Vec::new()).await {
        Some((200, _, answer)) => {
            answered(run, "namespace-get");
            let result = &json_of(&answer)["result"];
            let revision = result["revision"].as_u64().unwrap();
            let answered_id = result["id"].as_str().unwrap_or_default().to_owned();
            let mut seen = result["title"].as_str().unwrap().to_owned();
            if run.garbles(Garble::NamespaceGet) {
                seen.push('!');
            }
            let (id, key, minimum, title) = (
                namespace.id.clone(),
                record_key(&namespace.id),
                namespace.created,
                namespace.title.clone(),
            );
            run.pend(
                &infrastructure(),
                revision,
                Box::new(move |history| {
                    if revision < minimum || answered_id != id {
                        return Err(lifecycle(format!(
                            "a read of {id} answered {answered_id} at {revision} (minimum {minimum})"
                        )));
                    }
                    if history.blind(&infrastructure(), revision) {
                        return Ok(());
                    }
                    let record = history
                        .value_at(&infrastructure(), revision, &key)
                        .map(Record::decode);
                    match record {
                        Some(Ok(r)) if r.title == seen && seen == title => Ok(()),
                        other => Err(lifecycle(format!(
                            "{id} read as {seen:?} at {revision} (minimum {minimum}), which holds {other:?}"
                        ))),
                    }
                }),
            );
        }
        Some((404, _, _)) => not_found(namespace, "a read of it"),
        _ => {}
    }
}

/// A listing at a revision lists every namespace created by then and not being deleted, and none deleted by then.
async fn list_namespaces(run: &Run) {
    // Not being deleted at any point of the request: a deletion may commit while the listing is on its way.
    let undeleted = || -> BTreeSet<String> {
        let state = run.kv.state.lock().unwrap();
        let live = state.live.values();
        let live = live.filter(|n| !n.deleting.load(Ordering::SeqCst));
        live.map(|n| n.id.clone()).collect()
    };
    let (minimum, before, absent, pruned_absent) = {
        let state = run.kv.state.lock().unwrap();
        let minimum = state.live.values().map(|n| n.created).max().unwrap_or(0);
        let absent: BTreeSet<String> = state
            .deleted
            .iter()
            .filter(|(_, deleted)| **deleted <= minimum)
            .map(|(id, _)| id.clone())
            .collect();
        let pruned_absent = state.pruned_through <= minimum;
        drop(state);
        (minimum, undeleted(), absent, pruned_absent)
    };
    let path = format!("{}?per_page=1000&min_revision={minimum}", namespaces());
    let Some((200, _, answer)) = http(run, "GET", &path, &[], Vec::new()).await else {
        return;
    };
    answered(run, "namespace-list");
    let present: BTreeSet<String> = before.intersection(&undeleted()).cloned().collect();
    let answer = json_of(&answer);
    let ids: Vec<String> = answer["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].as_str().unwrap().to_owned())
        .collect();
    let mut listed: BTreeSet<String> = ids.iter().cloned().collect();
    // The lowest revision of the ranges read, each at least the minimum.
    let revision = answer["result_info"]["revision"].as_u64().unwrap();
    // A namespace the load never made, unless a create is still finding out what it made.
    let (unexpected, pruned): (Vec<String>, Vec<String>) = {
        let state = run.kv.state.lock().unwrap();
        let known = |id: &String| {
            state.live.contains_key(id) || state.deleted.contains_key(id) || state.pruned(id)
        };
        let creating = run.kv.creating.load(Ordering::SeqCst) > 0;
        let unexpected = listed
            .iter()
            .filter(|id| !known(id) && !creating)
            .cloned()
            .collect();
        let pruned = listed.iter().filter(|id| state.pruned(id));
        (unexpected, pruned.cloned().collect())
    };
    if ids.len() != listed.len() || !unexpected.is_empty() || revision < minimum {
        run.check(Err(lifecycle(format!(
            "a listing at {revision} (minimum {minimum}) showed {ids:?}, unknown {unexpected:?}"
        ))));
        return;
    }
    if run.garbles(Garble::NamespaceList)
        && let Some(first) = present.first()
    {
        listed.remove(first);
    }
    let missing: Vec<_> = present.difference(&listed).collect();
    let mut stale: Vec<_> = absent.intersection(&listed).collect();
    if pruned_absent {
        stale.extend(&pruned);
    }
    if !missing.is_empty() || !stale.is_empty() {
        run.check(Err(lifecycle(format!(
            "a listing at {minimum} missed {missing:?} and showed deleted {stale:?}"
        ))));
    }
}

/// Deletes the namespace, answering a directory revision without its record.
async fn delete(run: &Arc<Run>, namespace: &Namespace) -> Option<u64> {
    namespace.deleting.store(true, Ordering::SeqCst);
    let mut repeated = false;
    let revision = loop {
        if run.failed() {
            return None;
        }
        match http(run, "DELETE", &namespace.root(), &[], Vec::new()).await {
            Some((200, _, answer)) => {
                let revision = json_of(&answer)["result"]["revision"].as_u64().unwrap();
                break revision - u64::from(run.garbles(Garble::NamespaceDelete));
            }
            // An earlier attempt finished unheard.
            Some((404, _, _)) if repeated => {
                if let Some(revision) = removed(run, namespace) {
                    break revision;
                }
            }
            // 409: the directory moved under every attempt, and nothing committed.
            Some((status @ 400..500, _, answer)) if status != 409 => {
                run.check(Err(lifecycle(format!(
                    "deleting {} answered {status}: {}",
                    namespace.id,
                    message(&answer)
                ))));
                return None;
            }
            _ => {}
        }
        repeated = true;
        pause().await;
    };
    let (id, key) = (namespace.id.clone(), record_key(&namespace.id));
    let created = namespace.created;
    run.pend(
        &infrastructure(),
        revision,
        Box::new(move |history| {
            // The record is absent before its creation too.
            if revision <= created {
                return Err(lifecycle(format!(
                    "deleting {id} answered {revision}, but it was created at {created}"
                )));
            }
            if history.blind(&infrastructure(), revision) {
                return Ok(());
            }
            match history.value_at(&infrastructure(), revision, &key) {
                None => Ok(()),
                Some(record) => Err(lifecycle(format!(
                    "deleting {id} answered {revision}, which holds {:?}",
                    Record::decode(record)
                ))),
            }
        }),
    );
    answered(run, "delete");
    let mut state = run.kv.state.lock().unwrap();
    state.live.remove(&namespace.id);
    state.deleted.insert(namespace.id.clone(), revision);
    while state.deleted.len() > DELETED_KEPT {
        let oldest = state
            .deleted
            .iter()
            .min_by(|(ka, ra), (kb, rb)| ra.cmp(rb).then_with(|| ka.cmp(kb)))
            .map(|(k, _)| k.clone());
        if let Some(oldest) = oldest {
            let revision = state.deleted.remove(&oldest).unwrap();
            state.pruned.insert(digest(&oldest));
            state.pruned_through = state.pruned_through.max(revision);
        } else {
            break;
        }
    }
    Some(revision)
}

/// A directory revision at which the history shows `namespace` removed, for a delete whose answer was lost. A listing's
/// revision would not do: it is the lowest of the ranges read, and the removal may be later.
fn removed(run: &Run, namespace: &Namespace) -> Option<u64> {
    let stream = infrastructure();
    let history = run.history.lock().unwrap();
    let known = history.known_through(&stream);
    let removed = known > namespace.created
        && !history.blind(&stream, known)
        && history
            .value_at(&stream, known, &record_key(&namespace.id))
            .is_none();
    removed.then_some(known)
}

/// At its deletion's directory revision a namespace refuses writes and reads as not found.
async fn refused(run: &Run, namespace: &Namespace, deleted: u64) {
    let floor = [(bedrock_lib::kv::DIRECTORY_REVISION, deleted.to_string())];
    let retry = (
        "idempotency-key",
        format!("{}-after-deletion", namespace.id),
    );
    let write = json!([{ "key": "a00", "value": "after deletion" }]);
    let read = json!({ "keys": ["a00"], "directory_min_revision": deleted });
    let requests = [
        (
            "PUT",
            format!("{}/bulk", namespace.root()),
            vec![floor[0].clone(), retry],
            write,
        ),
        (
            "POST",
            format!("{}/bulk/get", namespace.root()),
            Vec::new(),
            read,
        ),
    ];
    for (method, path, headers, body) in requests {
        loop {
            if run.failed() {
                return;
            }
            let answer = http(run, method, &path, &headers, body.to_string().into_bytes()).await;
            let status = match answer {
                Some((404, ..))
                    if run.garbles(if method == "PUT" {
                        Garble::Deleted
                    } else {
                        Garble::DeletedRead
                    }) =>
                {
                    200
                }
                Some((status, ..)) => status,
                None => 503,
            };
            match status {
                404 => {
                    answered(run, "refused");
                    break;
                }
                500.. => pause().await,
                status => {
                    run.check(Err(Violation {
                        invariant: "DeletedRejects",
                        detail: format!(
                            "{method} {path} at deletion revision {deleted} answered {status}"
                        ),
                    }));
                    return;
                }
            }
        }
    }
}

/// A live namespace was not found at its creation's directory revision. Its record exists from then until its
/// deletion, so the answer is wrong; checked with the rest at the end, so a broken directory copy is named first by the
/// checks of what Quicksilver holds.
fn not_found(namespace: &Namespace, request: &'static str) {
    let (id, created) = (namespace.id.clone(), namespace.created);
    let check: Check = Box::new(move |history| {
        let record = history.value_at(&infrastructure(), created, &record_key(&id));
        Err(lifecycle(format!(
            "{request} found no live namespace {id} at {created}, which holds {:?}",
            record.map(Record::decode)
        )))
    });
    namespace.deferred.lock().unwrap().push(check);
}

/// Checks everything the namespace answered against its finished history, then forgets it.
fn finish(run: &Run, namespace: &Namespace) {
    let mut history = run.history.lock().unwrap();
    let stream = namespace.stream();
    let (known, head) = (history.known_through(&stream), history.head(&stream));
    if known < head {
        run.check(Err(Violation {
            invariant: "GapFreeApply",
            detail: format!("{stream:?} has no write at {} below head {head}", known + 1),
        }));
        return;
    }
    check_pending(run, &history, &stream);
    for check in std::mem::take(&mut *namespace.deferred.lock().unwrap()) {
        run.check(check(&history));
    }
    history.retire(&stream);
}

/// A client's requests to one namespace: writes, deletes, single and bulk reads at its read floor, and listings.
async fn client(run: &Arc<Run>, namespace: &Namespace, c: usize) {
    let arrival = &run.chaos.profile.arrival;
    for n in 1..=OPS {
        if !running(run) {
            return;
        }
        let operation = format!("{}-{c}-{n}", &namespace.id[..8]);
        let minimum = namespace.acked.load(Ordering::SeqCst);
        // The same mix every seed: of each 20 requests, 8 puts, 3 deletes, 3 reads, 3 bulk reads and 3 listings.
        match (n + 7 * c as u64) % 20 {
            0..8 => {
                let changes = keys(arrival)
                    .into_iter()
                    .map(|key| (key, Some(value(&operation))))
                    .collect();
                write(run, namespace, &operation, changes).await;
            }
            8..11 => {
                let changes = keys(arrival).into_iter().map(|key| (key, None)).collect();
                write(run, namespace, &operation, changes).await;
            }
            11..14 => read(run, namespace, &arrival.kv_key(), minimum).await,
            14..17 => {
                bulk_read(run, namespace, &keys(arrival), minimum).await;
            }
            _ => {
                list(run, namespace, minimum).await;
            }
        }
        if n.is_multiple_of(QUIET_EVERY) {
            // The holder sleeps, and the next request wakes the namespace, maybe on the other host.
            sleep(IDLE + Duration::from_secs(3)).await;
        } else if let Some(pause) = arrival.pause(n) {
            sleep(pause).await;
        }
    }
}

/// Distinct keys, as a bulk requires; hot draws may leave fewer than drawn.
fn keys(arrival: &Arrival) -> Vec<Key> {
    let drawn = thread_rng().gen_range(BULK_KEYS);
    let keys: BTreeSet<Key> = (0..drawn).map(|_| arrival.kv_key()).collect();
    keys.into_iter().collect()
}

/// A value that names `operation`, up to [`PADDING`] bytes longer.
fn value(operation: &str) -> Value {
    let mut value = operation.as_bytes().to_vec();
    value.resize(value.len() + thread_rng().gen_range(0..=PADDING), b'.');
    value
}

impl Arrival {
    fn kv_key(&self) -> Key {
        let mut rng = thread_rng();
        let hot = rng.gen_bool(self.hot);
        key_of(rng.gen_range(0..if hot { 2 } else { KEYS }))
    }
}

/// Writes `changes` with idempotency key `operation` until acknowledged, as every client of the load retries.
async fn write(run: &Run, namespace: &Namespace, operation: &str, changes: Vec<Change>) {
    let deletes = changes[0].1.is_none();
    let (method, path, body) = if deletes {
        let keys: Vec<&str> = changes.iter().map(|(key, _)| text(key)).collect();
        (
            "POST",
            format!("{}/bulk/delete", namespace.root()),
            json!(keys),
        )
    } else {
        let pairs: Vec<Json> = changes
            .iter()
            .map(|(key, value)| json!({ "key": text(key), "value": text(value.as_ref().unwrap()) }))
            .collect();
        ("PUT", format!("{}/bulk", namespace.root()), json!(pairs))
    };
    let headers = [
        ("idempotency-key", operation.to_owned()),
        (
            bedrock_lib::kv::DIRECTORY_REVISION,
            namespace.created.to_string(),
        ),
    ];
    let stream = namespace.stream();
    namespace.started.fetch_add(1, Ordering::SeqCst);
    loop {
        match http(run, method, &path, &headers, body.to_string().into_bytes()).await {
            Some((200, _, answer)) => {
                let result = &json_of(&answer)["result"];
                let mut revision = result["revision"].as_u64().unwrap();
                if run.garbles(if deletes {
                    Garble::KvDelete
                } else {
                    Garble::KvPut
                }) {
                    revision += 1;
                }
                let mut count = result["successful_key_count"].as_u64();
                if run.garbles(Garble::KvCount) {
                    count = count.map(|c| c + 1);
                }
                if count != Some(changes.len() as u64) || result["unsuccessful_keys"] != json!([]) {
                    run.check(Err(Violation {
                        invariant: "NoLostAck",
                        detail: format!(
                            "{operation} wrote {} keys, answered {result}",
                            changes.len()
                        ),
                    }));
                    return;
                }
                let mut history = run.history.lock().unwrap();
                let acknowledged =
                    history.acknowledged_changes(&stream, revision, operation, &changes);
                drop(history);
                run.check(acknowledged);
                namespace.acked.fetch_max(revision, Ordering::SeqCst);
                answered(run, if deletes { "delete-keys" } else { "write" });
                run.record(format!("ack {operation} {stream:?} {revision}"));
                return;
            }
            Some((404, _, _)) => {
                not_found(namespace, "a write");
                return;
            }
            Some((status @ (400 | 413), _, answer)) => {
                panic!(
                    "the load sent an invalid KV write ({status}): {}",
                    message(&answer)
                )
            }
            _ => {}
        }
        if run.failed() {
            return;
        }
        pause().await;
    }
}

/// One key at `minimum`: a value names the revision it was read at; a key not found names none, so it must have been
/// absent at `minimum` or later.
async fn read(run: &Run, namespace: &Namespace, key: &[u8], minimum: u64) {
    let path = format!(
        "{}/values/{}?min_revision={minimum}&directory_min_revision={}",
        namespace.root(),
        text(key),
        namespace.created
    );
    let stream = namespace.stream();
    let key = key.to_vec();
    match http(run, "GET", &path, &[], Vec::new()).await {
        Some((200, Some(revision), body)) => {
            answered(run, "get");
            let mut observed = body.to_vec();
            if run.garbles(Garble::KvValue) {
                observed.push(b'!');
            }
            run.pend(
                &stream.clone(),
                revision,
                Box::new(move |history| {
                    history.check_read(&stream, minimum, revision, &key, Some(&observed))
                }),
            );
        }
        Some((404, _, answer)) if message(&answer) == "key not found" => {
            answered(run, "get-absent");
            // No write sent after the answer can explain it.
            let through = namespace.started.load(Ordering::SeqCst);
            let observed = run.garbles(Garble::KvNotFound).then(|| b"garbled".to_vec());
            namespace
                .deferred
                .lock()
                .unwrap()
                .push(Box::new(move |history| {
                    if history.held_between(&stream, minimum, through, &key, observed.as_deref()) {
                        return Ok(());
                    }
                    Err(Violation {
                        invariant: "MinRevisionReads",
                        detail: format!(
                            "{stream:?} key {} was not found at {minimum} or later, but was never absent then",
                            text(&key)
                        ),
                    })
                }));
        }
        Some((200, None, _)) => run.check(Err(Violation {
            invariant: "MinRevisionReads",
            detail: format!("{stream:?} read of {} named no revision", text(&key)),
        })),
        Some((404, _, _)) => not_found(namespace, "a read"),
        _ => {}
    }
}

/// `keys` from one snapshot at `minimum`, which proves the values and the absences alike. Whether it answered.
async fn bulk_read(run: &Run, namespace: &Namespace, keys: &[Key], minimum: u64) -> bool {
    let names: Vec<&str> = keys.iter().map(|key| text(key)).collect();
    let body = json!({
        "keys": names,
        "min_revision": minimum,
        "directory_min_revision": namespace.created,
    });
    let path = format!("{}/bulk/get", namespace.root());
    let Some((200, _, answer)) = http(run, "POST", &path, &[], body.to_string().into_bytes()).await
    else {
        return false;
    };
    answered(run, "bulk-get");
    let result = &json_of(&answer)["result"];
    let revision = result["revision"].as_u64().unwrap();
    // Exactly the keys asked, each a string or null.
    let values = result["values"].as_object();
    let shaped = values.is_some_and(|values| {
        values.len()
            == names
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
            && names.iter().all(|name| {
                values
                    .get(*name)
                    .is_some_and(|v| v.is_string() || v.is_null())
            })
    });
    if !shaped {
        run.check(Err(Violation {
            invariant: "MinRevisionReads",
            detail: format!(
                "{} bulk read at {revision} answered values {:?} for {names:?}",
                namespace.id, result["values"]
            ),
        }));
        return true;
    }
    let mut observed: Vec<(Key, Option<Value>)> = keys
        .iter()
        .map(|key| {
            let value = result["values"][text(key)].as_str();
            (key.clone(), value.map(|v| v.as_bytes().to_vec()))
        })
        .collect();
    if run.garbles(Garble::KvAbsence)
        && let Some((_, absent)) = observed.iter_mut().find(|(_, value)| value.is_none())
    {
        *absent = Some(b"garbled".to_vec());
    }
    let stream = namespace.stream();
    run.pend(
        &stream.clone(),
        revision,
        Box::new(move |history| {
            for (key, value) in &observed {
                history.check_read(&stream, minimum, revision, key, value.as_deref())?;
            }
            Ok(())
        }),
    );
    true
}

/// Every page of the namespace's keys at `minimum`, [`PAGE`] at a time; each page is one snapshot, and the revision may
/// move between pages. Whether every page answered.
async fn list(run: &Run, namespace: &Namespace, minimum: u64) -> bool {
    let stream = namespace.stream();
    let (mut after, mut cursor): (Option<Key>, String) = (None, String::new());
    loop {
        let path = format!(
            "{}/keys?limit={PAGE}&min_revision={minimum}&directory_min_revision={}&cursor={cursor}",
            namespace.root(),
            namespace.created
        );
        let Some((200, _, answer)) = http(run, "GET", &path, &[], Vec::new()).await else {
            return false;
        };
        answered(run, "list-page");
        let answer = json_of(&answer);
        let info = &answer["result_info"];
        let revision = info["revision"].as_u64().unwrap();
        let complete = info["list_complete"].as_bool().unwrap();
        let mut listed: Vec<Key> = answer["result"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["name"].as_str().unwrap().as_bytes().to_vec())
            .collect();
        if run.garbles(Garble::KvList) && !listed.is_empty() {
            listed.remove(0);
        }
        let (page, from, stream) = (listed.clone(), after.clone(), stream.clone());
        run.pend(
            &stream.clone(),
            revision,
            Box::new(move |history| {
                let from = from.as_deref();
                history.check_page(&stream, minimum, revision, b"", from, PAGE, &page, complete)
            }),
        );
        if complete || listed.is_empty() {
            return true;
        }
        after = listed.last().cloned();
        let next = info["cursor"].as_str().unwrap().to_owned();
        if next == cursor {
            run.check(Err(Violation {
                invariant: "MinRevisionReads",
                detail: format!(
                    "{} listing at {revision} repeated cursor {next:?}",
                    namespace.id
                ),
            }));
            return true;
        }
        cursor = next;
    }
}

/// Stops the load and waits, with faults stopped, for every request it started to finish, restarting what a supervisor
/// would.
pub async fn drain(run: &Arc<Run>, processes: &[Process]) -> Result<(), Violation> {
    run.kv.running.store(false, Ordering::SeqCst);
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    let mut unready = BTreeMap::new();
    while run.kv.tasks.load(Ordering::SeqCst) > 0 {
        if bedrock_lib::monotonic_now() >= deadline {
            return Err(Violation {
                invariant: "Converged",
                detail: "the KV load did not finish its requests".into(),
            });
        }
        supervise(run, processes, &mut unready).await;
        sleep(Duration::from_secs(1)).await;
    }
    Ok(())
}

/// After the faults, every live namespace reads back whole at its head, through either `bedrock-kv` node.
pub async fn converge(run: &Arc<Run>) -> Result<(), Violation> {
    let live: Vec<Arc<Namespace>> = run
        .kv
        .state
        .lock()
        .unwrap()
        .live
        .values()
        .cloned()
        .collect();
    let all: Vec<Key> = (0..KEYS).map(key_of).collect();
    for namespace in live {
        let head = run.history.lock().unwrap().head(&namespace.stream());
        let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
        while !(bulk_read(run, &namespace, &all, head).await && list(run, &namespace, head).await) {
            if bedrock_lib::monotonic_now() >= deadline {
                let path = format!("{}/keys?min_revision={head}", namespace.root());
                let answer = http(run, "GET", &path, &[], Vec::new()).await;
                let answer = answer.map(|(status, _, body)| (status, message(&body)));
                return Err(Violation {
                    invariant: "Converged",
                    detail: format!(
                        "namespace {} is unreadable at {head} after the faults: {answer:?}",
                        namespace.id
                    ),
                });
            }
            sleep(Duration::from_secs(1)).await;
        }
        finish(run, &namespace);
    }
    run.failure.lock().unwrap().clone().map_or(Ok(()), Err)
}
