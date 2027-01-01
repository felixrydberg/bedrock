//! #101 / B-60: deployments in the fixed load. Three sites, one of each kind (assets only, Worker only, Worker with
//! assets), are deployed with the real [`Deployer`], requested through the Gateway, rolled back, activated again and
//! deleted, while the Worker runs in the real compute hosts on a sandbox that answers with the deployment it loaded.
//!
//! Every file and Worker answer names its deployment, so each public response can be attributed: it must be exactly what
//! one deployment of the site that was ever activated answers. An assets-only site alternates between a fallback page
//! and a 404 for misses. Each control step has its own expected result: a deploy and an activation are what the pointer
//! then names, a rollback is served again, the active deployment cannot be deleted, and a deleted one cannot be
//! activated. Once faults stop, every site serves exactly its last activation. The seed decides only arrival, hot paths
//! and sizes.

use super::*;

use bedrock_compute::runtime::Executor;
use bedrock_compute::sandbox::{
    Bundle, Call, ClientServices, HostChannel, Loaded, Sandbox, SandboxExecutor, Target,
};
use bedrock_lib::cdn::{File, Hash, PathRow, Publisher};
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::deploy::{self, Deploy, Deployer, Deployment, Missing};
use bedrock_lib::volume as vpb;
use bedrock_sim::history::check_deployment;

pub const DOMAIN: &str = "workers.test";
/// Requests sent after each control step.
const REQUESTS: usize = 12;
const SIZES: std::ops::RangeInclusive<usize> = 1..=4 * 1024;
const BULK_MAX_BYTES: usize = 4096;
/// One request of each type any site answers, which together show the assets, the Worker and the miss policy served.
const EACH: [(&str, &str); 5] = [
    ("GET", "/"),
    ("GET", "/app.js"),
    ("GET", "/miss/0"),
    ("GET", "/api/0"),
    ("POST", "/api/form"),
];
/// The asset paths every deployment with assets publishes, and the file each names.
const ASSET_FILES: [(&str, &str); 2] = [("/", "index.html"), ("/app.js", "app.js")];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Assets,
    Worker,
    Both,
}

const SITES: [(&str, Kind); 3] = [
    ("site-assets", Kind::Assets),
    ("site-worker", Kind::Worker),
    ("site-both", Kind::Both),
];

#[derive(Debug, Clone, Copy)]
struct Version {
    /// Pads this deployment's files.
    size: usize,
    /// An assets-only deployment serves its fallback page for a miss, else 404.
    fallback: bool,
}

#[derive(Default)]
struct Site {
    /// Every deployment an activation of which has started.
    activated: BTreeMap<String, Version>,
    /// The one the last acknowledged activation names.
    current: Option<String>,
}

#[derive(Default)]
pub struct Load {
    pub running: AtomicBool,
    pub tasks: AtomicUsize,
    sites: [Mutex<Site>; SITES.len()],
    /// The Quicksilver nodes.
    replicas: Mutex<Vec<Process>>,
    /// Answers by request type, so a seed shows what it exercised.
    pub answered: Mutex<BTreeMap<&'static str, u64>>,
}

/// The stand-in for customer code: it answers with the deployment whose bundle it loaded.
struct Code;

/// What a compute host runs Workers in: [`Code`], with the real loading of records and bundles.
pub fn workers() -> Arc<dyn Executor> {
    let client = Arc::new(client());
    let services = ClientServices {
        directory: Arc::new(bedrock_lib::kv::DirectoryView::new(client.clone())),
        client,
        publisher: None,
    };
    Arc::new(SandboxExecutor::new(Arc::new(Code), Arc::new(services)))
}

struct Loads(String);

#[async_trait::async_trait]
impl Sandbox for Code {
    async fn launch(
        &self,
        bundle: Arc<Bundle>,
    ) -> Result<Arc<dyn Loaded>, bedrock_compute::runtime::Error> {
        let text = String::from_utf8_lossy(&bundle.code);
        let id = text.strip_prefix("bundle ").unwrap_or_default();
        Ok(Arc::new(Loads(id.to_owned())))
    }
}

#[async_trait::async_trait]
impl Loaded for Loads {
    async fn call(
        &self,
        _: &Target,
        call: Call,
        _: Arc<dyn HostChannel>,
    ) -> Result<vpb::HttpResponse, bedrock_compute::runtime::Error> {
        let Call::Fetch(request) = call else {
            return Ok(Default::default());
        };
        // `http://{host}{path}`.
        let path = request.url.splitn(4, '/').nth(3).unwrap_or_default();
        Ok(vpb::HttpResponse {
            status: 200,
            body: format!("worker {} {} /{path}", self.0, request.method).into_bytes(),
            ..Default::default()
        })
    }
}

fn page(id: &str, name: &str, size: usize) -> Bytes {
    let mut bytes = format!("{id} {name}").into_bytes();
    bytes.resize(size.max(bytes.len()), b'.');
    bytes.into()
}

fn files(kind: Kind, id: &str, version: Version) -> Vec<File> {
    let file =
        |path: Option<&str>, bytes: Bytes| File::new(path.map(str::to_owned), "text/plain", bytes);
    let mut files = Vec::new();
    if kind != Kind::Worker {
        for (_, name) in ASSET_FILES {
            files.push(file(Some(name), page(id, name, version.size)));
        }
    }
    if kind != Kind::Assets {
        files.push(file(None, format!("bundle {id}").into()));
    }
    files
}

const OWNER: &str = "tenant";

fn record(worker: &str, kind: Kind, version: Version) -> Deployment {
    let missing = match kind {
        Kind::Assets if version.fallback => Missing::Fallback,
        Kind::Assets => Missing::NotFound,
        _ => Missing::Worker,
    };
    Deployment {
        worker_id: worker.into(),
        owner: OWNER.into(),
        worker_first: match kind {
            Kind::Both => vec!["/api/*".into()],
            _ => Vec::new(),
        },
        missing: missing as i32,
        fallback: "index.html".into(),
        ..Default::default()
    }
}

/// What deployment `id` answers, and the request type this is.
fn answer(
    kind: Kind,
    id: &str,
    version: Version,
    method: &str,
    path: &str,
) -> (&'static str, u16, Bytes) {
    let worker = |request| {
        let body = format!("worker {id} {method} {path}");
        (request, 200, Bytes::from(body))
    };
    let asset = ASSET_FILES.iter().find(|(asset, _)| *asset == path);
    match (kind, method) {
        (Kind::Assets, "GET") => match asset {
            Some((_, name)) => ("asset", 200, page(id, name, version.size)),
            None if version.fallback => ("fallback", 200, page(id, "index.html", version.size)),
            None => ("not-found", 404, Bytes::from_static(b"not found")),
        },
        (Kind::Assets, _) => (
            "not-allowed",
            405,
            Bytes::from_static(b"method not allowed"),
        ),
        (_, "POST") => worker("post"),
        (Kind::Worker, _) => worker("worker"),
        (Kind::Both, _) if path.starts_with("/api/") => worker("worker-first"),
        (Kind::Both, _) => match asset {
            Some((_, name)) => ("asset", 200, page(id, name, version.size)),
            None => worker("worker-miss"),
        },
    }
}

/// One public request to the Gateway: its status and body.
async fn send(worker: &str, method: &str, path: &str, etag: Option<&str>) -> Option<(u16, Bytes)> {
    let mut builder = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", format!("{worker}.{DOMAIN}"));
    if let Some(etag) = etag {
        builder = builder.header("if-none-match", etag);
    }
    let request = builder
        .body(http_body_util::Full::new(Bytes::new()))
        .unwrap();
    let address = format!("{GATEWAY}:7080");
    let sent = bedrock_lib::http::send(&address, None, request, Duration::from_secs(10)).await;
    let (status, body) = sent.ok()?;
    Some((status.as_u16(), body))
}

/// Whether an answer is an explicit error, never a wrong answer. A path row whose artifact S3 lacks is one: only a
/// deleted deployment may lose its artifacts.
fn unavailable(status: u16, body: &[u8]) -> bool {
    status == 503 || (status == 502 && body != b"asset unavailable")
}

fn answered(run: &Run, request: &'static str) {
    *run.deploy
        .answered
        .lock()
        .unwrap()
        .entry(request)
        .or_default() += 1;
}

/// What the site may answer right now, given what it did answer, and the request type the current deployment makes of
/// it. `tagged` is the ETag sent and the deployment it names.
fn allowed(
    run: &Run,
    n: usize,
    method: &str,
    path: &str,
    status: u16,
    body: &[u8],
    tagged: Option<&(String, String)>,
) -> (Vec<(u16, Vec<u8>)>, Option<&'static str>) {
    let kind = SITES[n].1;
    let site = run.deploy.sites[n].lock().unwrap();
    let current = site.current.as_ref();
    let type_of = current.map(|id| answer(kind, id, site.activated[id], method, path).0);
    // A file or a Worker's answer names its deployment, so only that one can have sent it. A refusal names none, and
    // any that was activated may have.
    let text = String::from_utf8_lossy(body);
    let named = match tagged {
        Some((_, id)) if status == 304 => Some(id.clone()),
        _ => text
            .trim_start_matches("worker ")
            .split(' ')
            .next()
            .filter(|id| site.activated.contains_key(*id))
            .map(str::to_owned),
    };
    let ids: Vec<&String> = match &named {
        Some(id) => vec![id],
        None => site.activated.keys().collect(),
    };
    let expected = ids
        .into_iter()
        .map(|id| {
            let (_, status, bytes) = answer(kind, id, site.activated[id], method, path);
            match tagged {
                Some((_, matched)) if matched == id => (304, Vec::new()),
                _ => (status, bytes.to_vec()),
            }
        })
        .collect();
    (expected, type_of)
}

/// Sends one request and checks its answer against every deployment the site may be serving.
async fn request(run: &Run, n: usize, method: &str, path: &str, conditional: bool) {
    let (worker, kind) = SITES[n];
    // The ETag of the asset the current deployment answers with: 304 from it, the new bytes from any other.
    let tagged = conditional.then(|| {
        let site = run.deploy.sites[n].lock().unwrap();
        let id = site.current.clone()?;
        let (request, _, body) = answer(kind, &id, site.activated[&id], method, path);
        let row = PathRow {
            sha256: Hash::of(&body),
            content_type: "text/plain".into(),
            size: body.len() as u64,
        };
        matches!(request, "asset" | "fallback")
            .then(|| (bedrock_gateway::deployments::etag(&row), id))
    });
    let tagged = tagged.flatten();
    let etag = tagged.as_ref().map(|(etag, _)| etag.as_str());
    let Some((status, mut body)) = send(worker, method, path, etag).await else {
        return;
    };
    if unavailable(status, &body) {
        return;
    }
    let (expected, mut type_of) = allowed(run, n, method, path, status, &body, tagged.as_ref());
    if tagged.is_some() && status == 304 {
        type_of = Some("not-modified");
    }
    if let Some(request) = type_of {
        answered(run, request);
        if run.garbles(Garble::Deploy(request)) {
            body = Bytes::from([&body[..], b"!"].concat());
        }
    }
    let what = format!("{worker} {method} {path}");
    report(
        run,
        check_deployment("OneDeployment", &what, &expected, (status, &body)),
    );
}

/// A burst of requests over the site's paths.
async fn requests(run: &Arc<Run>, n: usize) {
    let mut sent = 0;
    while sent < REQUESTS && !run.failed() {
        let burst = (run.chaos.profile.arrival.burst as usize).min(REQUESTS - sent);
        let burst: Vec<_> = (0..burst)
            .map(|i| {
                // Each burst's first requests cover every request type; the hot path takes the seed's share.
                let k = sent + i;
                let hot = run.chaos.profile.arrival.hot;
                let (method, mut path, conditional) = match k % 6 {
                    0 => ("GET", "/".to_owned(), false),
                    1 => ("GET", "/app.js".to_owned(), false),
                    2 => (
                        "GET",
                        format!("/miss/{}", thread_rng().gen_range(0..8)),
                        false,
                    ),
                    3 => (
                        "GET",
                        format!("/api/{}", thread_rng().gen_range(0..8)),
                        false,
                    ),
                    4 => ("POST", "/api/form".to_owned(), false),
                    _ => ("GET", "/".to_owned(), true),
                };
                if k >= 6 && method == "GET" && thread_rng().gen_bool(hot) {
                    path = "/".to_owned();
                }
                let run = run.clone();
                tokio::spawn(async move { request(&run, n, method, &path, conditional).await })
            })
            .collect();
        sent += burst.len();
        for sending in burst {
            sending.await.unwrap();
        }
        pause().await;
    }
}

async fn pause() {
    sleep(Duration::from_millis(thread_rng().gen_range(50..500))).await;
}

/// Runs a control step until it answers, as it converges when rerun. `None` once the run failed.
async fn retried<T, F>(
    run: &Run,
    step: impl Fn() -> F,
) -> Option<Result<T, bedrock_lib::cdn::Error>>
where
    F: Future<Output = Result<T, bedrock_lib::cdn::Error>>,
{
    while !run.failed() {
        match step().await {
            Err(bedrock_lib::cdn::Error::Unavailable(_)) => pause().await,
            done => return Some(done),
        }
    }
    None
}

/// Checks that the active pointer, read at `revision`, names `id`.
async fn points(
    run: &Run,
    client: &Client,
    step: &'static str,
    invariant: &'static str,
    worker: &str,
    id: &str,
    revision: u64,
) {
    while !run.failed() {
        let Ok(active) = deploy::active(client, worker, revision).await else {
            pause().await;
            continue;
        };
        answered(run, step);
        let mut active = active.unwrap_or_default();
        if run.garbles(Garble::Deploy(step)) {
            active.push('!');
        }
        report(
            run,
            check_deployment(
                invariant,
                &format!("{step} of {id}: the active pointer of {worker} at {revision}"),
                &[(200, id.as_bytes().to_vec())],
                (200, active.as_bytes()),
            ),
        );
        return;
    }
}

/// Checks a delete or activation that must be refused.
fn refused<T: std::fmt::Debug>(
    run: &Run,
    step: &'static str,
    what: &str,
    result: Result<T, bedrock_lib::cdn::Error>,
) {
    answered(run, step);
    let refused = matches!(result, Err(bedrock_lib::cdn::Error::Invalid(_)))
        && !run.garbles(Garble::Deploy(step));
    let observed = if refused {
        "refused".to_owned()
    } else {
        format!("{result:?}")
    };
    report(
        run,
        check_deployment(
            "Deleted",
            what,
            &[(200, b"refused".to_vec())],
            (200, observed.as_bytes()),
        ),
    );
}

/// Every finding of this load goes through here. A deliberate bug aimed elsewhere can spoil a deployment too, and must
/// not end the run before the check it targets has looked, so then the load reports nothing.
fn report(run: &Run, result: Result<(), Violation>) {
    if matches!(run.bug, None | Some(Deliberate::Garble(Garble::Deploy(_)))) {
        run.check(result);
    }
}

async fn activate(run: &Arc<Run>, deployer: &Deployer, n: usize, step: &'static str, id: &str) {
    let worker = SITES[n].0;
    let Some(result) = retried(run, || harness::activate(deployer, OWNER, worker, id)).await else {
        return;
    };
    let revision = match result {
        Ok(revision) => revision,
        Err(error) => {
            return report(
                run,
                Err(Violation {
                    invariant: "Activated",
                    detail: format!("{step} of {id} refused: {error}"),
                }),
            );
        }
    };
    run.deploy.sites[n].lock().unwrap().current = Some(id.to_owned());
    let invariant = if step == "rollback" {
        "Restored"
    } else {
        "Activated"
    };
    points(run, &deployer.client, step, invariant, worker, id, revision).await;
}

/// A deliberate bug: a rolled-back site with assets and a Worker still runs the newer Worker, or an assets-only one still
/// has the newer miss policy.
fn unrestored(run: &Run, kind: Kind, request: &str) -> bool {
    let garble = match (kind, request) {
        (Kind::Both, "worker-first" | "worker-miss" | "post") => "restored-worker",
        (Kind::Assets, "fallback" | "not-found") => "restored-miss",
        _ => return false,
    };
    run.garbles(Garble::Deploy(garble))
}

/// Waits until the Gateway serves all of `id` again, as a rollback must. `false` when the load stopped or the run failed
/// first.
async fn restored(run: &Run, n: usize, id: &str) -> bool {
    let (worker, kind) = SITES[n];
    let version = run.deploy.sites[n].lock().unwrap().activated[id];
    for (method, path) in EACH {
        let (request, status, body) = answer(kind, id, version, method, path);
        let mut deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
        // Faults may keep the site unavailable for any time: only answers of something else count against the bound. The
        // end of the load cuts the wait short; the site then stays rolled back, for [`converge`] to check.
        loop {
            if !run.deploy.running.load(Ordering::SeqCst) || run.failed() {
                return false;
            }
            let got = send(worker, method, path, None).await;
            if got
                .as_ref()
                .is_some_and(|(s, b)| *s == status && *b == body)
                && !unrestored(run, kind, request)
            {
                break;
            }
            // While it waits, another activated deployment may still answer; nothing else may.
            match &got {
                Some((s, b)) if !unavailable(*s, b) => {
                    let expected = allowed(run, n, method, path, *s, b, None).0;
                    let what = format!("{worker} {method} {path} after a rollback");
                    report(
                        run,
                        check_deployment("OneDeployment", &what, &expected, (*s, b)),
                    );
                }
                _ => deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND,
            }
            if bedrock_lib::monotonic_now() >= deadline {
                report(
                    run,
                    Err(Violation {
                        invariant: "Restored",
                        detail: format!(
                            "{worker} {method} {path} does not serve {id} again: {got:?}"
                        ),
                    }),
                );
            }
            pause().await;
        }
    }
    true
}

fn client() -> Client {
    let admin = Admin::new();
    let peers = Arc::new(Peers::new(&admin));
    Client::new(&admin, peers, relay_addresses(), String::new())
}

async fn lifecycle_of(run: Arc<Run>, n: usize) {
    let (worker, kind) = SITES[n];
    let deployer = Deployer {
        client: client(),
        publisher: Publisher {
            origin: run.artifacts.s3.clone(),
            bulks: cdn::api(&run, format!("s{n}")),
            bulk_max_bytes: BULK_MAX_BYTES,
        },
    };
    // The two deployments before the newest: the rollback target, and the one deleted next.
    let mut earlier: VecDeque<String> = VecDeque::new();
    let mut generation = 0;
    match retried(&run, || deployer.claim(OWNER, worker)).await {
        Some(Ok((held, _))) if held == worker => {}
        Some(claimed) => {
            return report(
                &run,
                Err(Violation {
                    invariant: "Activated",
                    detail: format!("the claim of {worker}: {claimed:?}"),
                }),
            );
        }
        None => return,
    }
    while run.deploy.running.load(Ordering::SeqCst) && !run.failed() {
        generation += 1;
        let id = format!("w{n}-{generation}");
        let version = Version {
            size: thread_rng().gen_range(SIZES),
            fallback: generation % 2 == 1,
        };
        let files = files(kind, &id, version);
        cdn::publishing(&run, &files);
        run.deploy.sites[n]
            .lock()
            .unwrap()
            .activated
            .insert(id.clone(), version);
        let deploy = || {
            deployer.deploy(Deploy {
                deployment_id: &id,
                record: record(worker, kind, version),
                files: &files,
                wait: None,
                activate: true,
            })
        };
        let Some(result) = retried(&run, deploy).await else {
            return;
        };
        let revision = match result {
            Ok(revision) => revision,
            Err(error) => {
                return report(
                    &run,
                    Err(Violation {
                        invariant: "Activated",
                        detail: format!("deploy {id} refused: {error}"),
                    }),
                );
            }
        };
        run.deploy.sites[n].lock().unwrap().current = Some(id.clone());
        points(
            &run,
            &deployer.client,
            "deploy",
            "Activated",
            worker,
            &id,
            revision,
        )
        .await;
        // A replica still behind the site's first activation rightly answers that it has none, so requests start once
        // every replica holds it: from then on no answer may be "no deployment".
        if generation == 1 {
            replicated(&run, worker, revision).await;
        }
        requests(&run, n).await;
        if let Some(previous) = earlier.back().cloned() {
            activate(&run, &deployer, n, "rollback", &previous).await;
            if !restored(&run, n, &previous).await {
                return;
            }
            requests(&run, n).await;
            activate(&run, &deployer, n, "activate", &id).await;
            requests(&run, n).await;
            let delete = || deployer.delete(worker, &id, &files);
            let Some(result) = retried(&run, delete).await else {
                return;
            };
            refused(
                &run,
                "delete-active",
                &format!("delete of the active {id}"),
                result,
            );
        }
        earlier.push_back(id);
        if earlier.len() > 2 {
            let old = earlier.pop_front().unwrap();
            let version = run.deploy.sites[n].lock().unwrap().activated[&old];
            let files = self::files(kind, &old, version);
            let Some(result) = retried(&run, || deployer.delete(worker, &old, &files)).await else {
                return;
            };
            if let Err(error) = result {
                return report(
                    &run,
                    Err(Violation {
                        invariant: "Deleted",
                        detail: format!("delete of {old} refused: {error}"),
                    }),
                );
            }
            answered(&run, "delete");
            let Some(result) =
                retried(&run, || harness::activate(&deployer, OWNER, worker, &old)).await
            else {
                return;
            };
            refused(
                &run,
                "delete",
                &format!("activation of the deleted {old}"),
                result,
            );
        }
    }
}

/// Waits until every Quicksilver replica of `worker`'s active pointer has applied `revision`.
async fn replicated(run: &Run, worker: &str, revision: u64) {
    let stream = (QUICKSILVER.to_owned(), deploy::NAMESPACE.to_owned());
    let hash = hash_of(&stream.0, &stream.1, &deploy::active_key(worker).unwrap());
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    while run.deploy.running.load(Ordering::SeqCst) && !run.failed() {
        let processes = run.deploy.replicas.lock().unwrap().clone();
        // From each disk's stored progress, not [`copies`]: that skips a whole replica for one damaged record, and such a
        // replica still answers for every other key, the pointer included.
        let revisions: Vec<u64> = processes
            .iter()
            .filter_map(|process| run.disks.get(&process.dir, QUICKSILVER))
            .flat_map(|disk| applied_ranges(&disk.frozen(), QUICKSILVER).unwrap())
            .filter(|(namespace, span, _)| *namespace == stream.1 && within(*span, hash))
            .map(|(_, _, revision)| revision)
            .collect();
        if !revisions.is_empty() && revisions.iter().all(|held| *held >= revision) {
            return;
        }
        if bedrock_lib::monotonic_now() >= deadline {
            return report(
                run,
                Err(Violation {
                    invariant: "Converged",
                    detail: format!("replicas of {worker} hold {revisions:?}, not {revision}"),
                }),
            );
        }
        pause().await;
    }
}

pub fn start(run: &Arc<Run>, processes: &[Process]) {
    *run.deploy.replicas.lock().unwrap() = processes
        .iter()
        .filter(|process| process.datasets.contains(&QUICKSILVER))
        .cloned()
        .collect();
    run.deploy.running.store(true, Ordering::SeqCst);
    for n in 0..SITES.len() {
        run.deploy.tasks.fetch_add(1, Ordering::SeqCst);
        let run = run.clone();
        tokio::spawn(async move {
            lifecycle_of(run.clone(), n).await;
            run.deploy.tasks.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

/// Stops the load and waits, with faults stopped, for what it started, restarting what a supervisor would.
pub async fn drain(run: &Arc<Run>, processes: &[Process]) -> Result<(), Violation> {
    run.deploy.running.store(false, Ordering::SeqCst);
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    let mut unready = BTreeMap::new();
    while run.deploy.tasks.load(Ordering::SeqCst) > 0 {
        if bedrock_lib::monotonic_now() >= deadline {
            return Err(Violation {
                invariant: "Converged",
                detail: "the deploy load did not finish its requests".into(),
            });
        }
        supervise(run, processes, &mut unready).await;
        sleep(Duration::from_secs(1)).await;
    }
    Ok(())
}

/// After the faults, every site answers exactly as its last activation does.
pub async fn converge(run: &Arc<Run>) -> Result<(), Violation> {
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    for (n, (worker, kind)) in SITES.into_iter().enumerate() {
        let (current, newest) = {
            let site = run.deploy.sites[n].lock().unwrap();
            let current = site.current.clone().map(|id| (site.activated[&id], id));
            (current, format!("w{n}-{}", site.activated.len()))
        };
        let Some((version, id)) = current else {
            return Err(Violation {
                invariant: "Converged",
                detail: format!("{worker} was never deployed"),
            });
        };
        for (method, path) in EACH {
            let (request, status, body) = answer(kind, &id, version, method, path);
            let garbled = run.garbles(Garble::Deploy("final"))
                || (id != newest && unrestored(run, kind, request));
            loop {
                let got = send(worker, method, path, None).await;
                if let Some((got_status, got_body)) = &got
                    && *got_status == status
                    && *got_body == body
                    && !garbled
                {
                    break;
                }
                if bedrock_lib::monotonic_now() >= deadline {
                    return Err(Violation {
                        invariant: "Restored",
                        detail: format!("{worker} {method} {path} does not serve {id}: {got:?}"),
                    });
                }
                sleep(Duration::from_secs(1)).await;
            }
        }
    }
    run.failure.lock().unwrap().clone().map_or(Ok(()), Err)
}
