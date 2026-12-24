//! #85 / B-59: CDN publishing and artifact retrieval in the fixed load. Deployments are published with the real
//! [`Publisher`] to the simulation's S3 and, in bulks, through the write API to `cdn/deployments`, read back by path
//! from the rows' owners, retrieved by SHA-256 from the CDN nodes, and released. Every answer has an expected result in
//! the history: rows at the revisions the history knows, artifacts as published while referenced.
//!
//! Each lifecycle keeps one deployment at a time: it publishes it, sends [`COLD`] concurrent first requests for its own
//! new artifact, reads its rows and artifacts [`READS`] times, releases it, and checks its rows are gone. Deployments
//! share artifacts from a [`POOL`], so a release leaves artifacts another deployment still references. Each also has the
//! one [`LARGE`] artifact, which moves only in checked chunks (#96 / B-49) and is read in ranges. Once faults stop,
//! S3 and every owner of each referenced artifact's range hold it, and the CDN nodes serve it. The seed decides only
//! arrival, hot artifacts and sizes.
//!
//! B-44 (#180) deletes released artifacts from caches and S3; what remains referenced must still pass [`converge`].

use super::*;

use bedrock_lib::cdn::{
    BUDGET, Bulks, CHUNK, Changes, Error, File, Hash, PathRow, Publisher, get_artifact,
    get_artifact_range, path_key, ref_key,
};
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::CDN;
use bedrock_lib::storage::sim::SimArtifacts;
use bedrock_sim::history::{check_artifact, check_served};

const NAMESPACE: &str = "deployments";
/// Deployments live at once, each in its own lifecycle.
const LIFECYCLES: usize = 2;
/// Artifacts deployments share.
const POOL: usize = 16;
/// Static assets per deployment, from the pool; each deployment also has its own new page and a Worker bundle.
const ASSETS: usize = 5;
/// Path reads, each followed by a retrieval of its artifact, per deployment.
const READS: u64 = 20;
/// Concurrent first requests for each deployment's new artifact.
const COLD: usize = 8;
const SIZES: std::ops::RangeInclusive<usize> = 1..=16 * 1024;
/// Over the budget, so no transfer may hold it whole, with a short last chunk.
// ponytail: one shared artifact; every copy hashes all of it, so more of them slow every seed.
const LARGE: usize = (BUDGET + CHUNK / 2) as usize;
/// The longest range read, which spans up to three chunks.
const RANGE: u64 = CHUNK + CHUNK / 2;
/// Small, so a deployment takes several bulks.
const BULK_MAX_BYTES: usize = 512;

/// The CDN load's state, shared by its tasks.
#[derive(Default)]
pub struct Load {
    /// New requests may start.
    pub running: AtomicBool,
    /// Tasks still sending; each finishes what it started.
    pub tasks: AtomicUsize,
    pool: Mutex<Vec<Bytes>>,
    large: Mutex<Bytes>,
    /// Every artifact handed to the publisher, by SHA-256.
    published: Mutex<BTreeMap<Hash, Bytes>>,
    /// Answers by request type, so a seed shows what it exercised.
    pub answered: Mutex<BTreeMap<&'static str, u64>>,
}

fn answered(run: &Run, request: &'static str) {
    *run.cdn.answered.lock().unwrap().entry(request).or_default() += 1;
}

fn stream() -> Stream {
    (CDN.into(), NAMESPACE.into())
}

/// The simulation's S3 and the CDN nodes' artifact caches, with faults (#85 / B-59).
pub struct Artifacts {
    pub s3: Arc<SimArtifacts>,
    caches: Mutex<BTreeMap<PathBuf, Arc<SimArtifacts>>>,
    chaos: Arc<Chaos>,
}

impl Artifacts {
    pub fn new(chaos: &Arc<Chaos>, bug: Option<Deliberate>) -> Arc<Self> {
        Arc::new(Artifacts {
            s3: Arc::new(SimArtifacts::new(faults(chaos, false, bug))),
            caches: Mutex::default(),
            chaos: chaos.clone(),
        })
    }

    /// S3 for `None`, or the cache under `dir`, which outlives its node's restarts as its disk would.
    pub fn open(&self, dir: Option<&Path>) -> Arc<SimArtifacts> {
        let Some(dir) = dir else {
            return self.s3.clone();
        };
        let mut caches = self.caches.lock().unwrap();
        let cache = caches.entry(dir.to_owned());
        cache
            .or_insert_with(|| Arc::new(SimArtifacts::new(faults(&self.chaos, true, None))))
            .clone()
    }

    fn cache(&self, dir: &Path) -> Option<Arc<SimArtifacts>> {
        self.caches.lock().unwrap().get(dir).cloned()
    }
}

/// What real S3 and caches do, at the seed's storage and corruption rates: fail or stall; a cache also drops an artifact
/// or its copy rots, and S3 damages a read in transit. [`Deliberate::LostArtifact`] makes S3 acknowledge uploads it never
/// stores.
fn faults(chaos: &Arc<Chaos>, cache: bool, bug: Option<Deliberate>) -> ArtifactFaults {
    let chaos = chaos.clone();
    Arc::new(move |access| {
        if bug == Some(Deliberate::LostArtifact) && access == ArtifactAccess::Write {
            return Some(ArtifactFault::Lost);
        }
        let fault = if chaos.strikes(Class::Storage) {
            let mut rng = thread_rng();
            Some(match rng.gen_range(0..3) {
                0 => ArtifactFault::Unavailable,
                1 => ArtifactFault::Delay(Duration::from_millis(rng.gen_range(10..3_000))),
                _ if cache && access == ArtifactAccess::Read => ArtifactFault::Dropped,
                _ => ArtifactFault::Unavailable,
            })
        } else if access == ArtifactAccess::Read && chaos.strikes(Class::Corruption) {
            // A cache's disk rots; S3's copy stays whole, and only the read is damaged on its way.
            Some(if cache {
                ArtifactFault::Damaged
            } else {
                ArtifactFault::Garbled
            })
        } else {
            None
        };
        chaos.fingerprint.mix((cache, access, fault));
        fault
    })
}

/// Commits a publisher's bulks and a deployer's transactions through the write API with an idempotency key each, retried
/// until answered as the writers do, so the history knows every revision.
struct Api {
    run: Arc<Run>,
    deployment: String,
    next: AtomicU64,
}

#[async_trait::async_trait]
impl Bulks for Api {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, Error> {
        let n = self.next.fetch_add(1, Ordering::SeqCst);
        let operation = format!("{}-{n}", self.deployment);
        let stream = (dataset.to_owned(), namespace.to_owned());
        let body = pb::Bulk {
            changes: changes
                .iter()
                .cloned()
                .map(|(key, value)| pb::Change { key, value })
                .collect(),
        }
        .encode_to_vec();
        let _write = self.run.write();
        loop {
            if self.run.failed() {
                return Err(Error::Unavailable("the run failed".into()));
            }
            let address = format!("{API}:7002");
            let mut request = hyper::Request::builder()
                .method("POST")
                .uri(format!("/v1/{dataset}/{namespace}"))
                .header("host", &address)
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("idempotency-key", &operation);
            if let Some(expected) = expected {
                request = request.header("if-match", expected.to_string());
            }
            let request = request.body(http_body_util::Full::new(body.clone().into()));
            let answer =
                bedrock_lib::http::send(&address, None, request.unwrap(), Duration::from_secs(5))
                    .await
                    .map(|(status, body)| (status.as_u16(), body));
            match answer {
                Ok((200, body)) => {
                    let sequence = std::str::from_utf8(&body).unwrap().parse().unwrap();
                    let mut history = self.run.history.lock().unwrap();
                    let acknowledged =
                        history.acknowledged_changes(&stream, sequence, &operation, &changes);
                    drop(history);
                    self.run.check(acknowledged);
                    self.run
                        .record(format!("ack {operation} {stream:?} {sequence}"));
                    if dataset == CDN {
                        answered(&self.run, "bulk");
                    }
                    return Ok(sequence);
                }
                // The body is the head.
                Ok((412, body)) => {
                    let head = std::str::from_utf8(&body).unwrap().trim().parse().unwrap();
                    return Err(Error::Conflict(head));
                }
                Ok((status @ (400 | 413), body)) => panic!(
                    "the CDN load sent an invalid bulk: {status} {}",
                    String::from_utf8_lossy(&body)
                ),
                _ => pause().await,
            }
        }
    }
}

/// The write API as one load's deployer and publisher see it; `name` keeps its idempotency keys apart.
pub fn api(run: &Arc<Run>, name: String) -> Arc<dyn Bulks> {
    Arc::new(Api {
        run: run.clone(),
        deployment: name,
        next: AtomicU64::new(0),
    })
}

/// Records artifacts about to be published, which [`converge`] then requires while referenced.
pub fn publishing(run: &Run, files: &[File]) {
    let mut published = run.cdn.published.lock().unwrap();
    for file in files {
        published.insert(file.sha256, bytes_of(file));
    }
}

/// Starts the load: the shared artifacts first, then the lifecycles.
pub fn start(run: &Arc<Run>) {
    let mut rng = thread_rng();
    let pool = (0..POOL)
        .map(|i| padded(format!("asset {i}"), rng.gen_range(SIZES)))
        .collect();
    *run.cdn.pool.lock().unwrap() = pool;
    // Every chunk differs, so one served in another's place does not verify.
    let large: Vec<u8> = (0..LARGE).map(|i| (i / CHUNK as usize + i) as u8).collect();
    *run.cdn.large.lock().unwrap() = large.into();
    run.cdn.running.store(true, Ordering::SeqCst);
    for n in 0..LIFECYCLES {
        spawn(run, lifecycle_of(run.clone(), n));
    }
}

fn padded(text: String, size: usize) -> Bytes {
    let mut bytes = text.into_bytes();
    bytes.resize(size.max(bytes.len()), b'.');
    bytes.into()
}

/// Runs `task` counted in [`Load::tasks`].
fn spawn(run: &Arc<Run>, task: impl Future<Output = ()> + Send + 'static) {
    run.cdn.tasks.fetch_add(1, Ordering::SeqCst);
    let run = run.clone();
    tokio::spawn(async move {
        task.await;
        run.cdn.tasks.fetch_sub(1, Ordering::SeqCst);
    });
}

fn running(run: &Run) -> bool {
    run.cdn.running.load(Ordering::SeqCst) && !run.failed()
}

async fn pause() {
    sleep(Duration::from_millis(thread_rng().gen_range(50..500))).await;
}

fn client() -> Arc<Client> {
    let admin = Admin::new();
    let peers = Arc::new(Peers::new(&admin));
    Arc::new(Client::new(&admin, peers, relay_addresses(), String::new()))
}

/// A deployment's files: pool assets, the hot ones more often, its own new page, the large asset, and a Worker bundle
/// from the pool.
fn files(run: &Run, id: &str) -> Vec<File> {
    let pool = run.cdn.pool.lock().unwrap().clone();
    let hot = run.chaos.profile.arrival.hot;
    let mut rng = thread_rng();
    let mut pick = || {
        let first = if rng.gen_bool(hot) { 2 } else { POOL };
        pool[rng.gen_range(0..first)].clone()
    };
    let file = |path: Option<String>, bytes| File::new(path, "text/plain", bytes);
    let mut files: Vec<File> = (0..ASSETS)
        .map(|k| file(Some(format!("a{k}.txt")), pick()))
        .collect();
    let bundle = pick();
    let size = thread_rng().gen_range(SIZES);
    files.push(file(
        Some("index.html".into()),
        padded(format!("index of {id}"), size),
    ));
    let large = run.cdn.large.lock().unwrap().clone();
    files.push(file(Some("large.bin".into()), large));
    files.push(file(None, bundle));
    files
}

fn row(file: &File) -> Vec<u8> {
    let row = PathRow {
        sha256: file.sha256,
        content_type: file.content_type.clone(),
        size: file.size,
    };
    row.encode().unwrap()
}

async fn lifecycle_of(run: Arc<Run>, n: usize) {
    let client = client();
    let mut generation = 0;
    while running(&run) {
        generation += 1;
        // Never reused: an idempotency key names one bulk of one deployment.
        let id = format!("d{n}-{generation}");
        let files = files(&run, &id);
        let publisher = Publisher {
            origin: run.artifacts.s3.clone(),
            bulks: Arc::new(Api {
                run: run.clone(),
                deployment: id.clone(),
                next: AtomicU64::new(0),
            }),
            bulk_max_bytes: BULK_MAX_BYTES,
        };
        let Some(published) = publish(&run, &publisher, &id, &files).await else {
            return;
        };
        cold(&run, &client, &files[ASSETS]).await;
        for _ in 0..READS {
            if !running(&run) {
                // A deployment the load stopped in stays referenced, for the checks after the faults.
                return;
            }
            let file = &files[thread_rng().gen_range(0..files.len())];
            if file.path.is_some() {
                read(&run, &client, &id, file, published, Some(row(file))).await;
            }
            if file.size <= BUDGET {
                retrieve(&run, &client, file, "artifact").await;
            }
            range(&run, &client, file).await;
            pause().await;
        }
        let Some(released) = release(&run, &client, &publisher, &id, &files).await else {
            return;
        };
        for file in files.iter().filter(|file| file.path.is_some()) {
            read(&run, &client, &id, file, released, None).await;
        }
    }
}

/// Publishes `files` until it succeeds; a publish rewrites the same objects and keys, so a rerun converges. Returns the
/// revision from which every row reads back.
async fn publish(run: &Run, publisher: &Publisher, id: &str, files: &[File]) -> Option<u64> {
    let mut sent = files.to_vec();
    if run.garbles(Garble::Publish) {
        // Its artifact is still published, so only the check of its row can see it.
        sent[0].path = None;
    }
    publishing(run, files);
    loop {
        if run.failed() {
            return None;
        }
        match publisher.publish(NAMESPACE, id, &sent).await {
            Ok(revision) => {
                answered(run, "publish");
                return Some(revision);
            }
            Err(Error::Invalid(reason)) => panic!("the CDN load published {id} invalid: {reason}"),
            Err(Error::Conflict(head)) => {
                panic!("the CDN load published {id} with unexpected conflict at {head}")
            }
            Err(Error::Unavailable(_)) => pause().await,
        }
    }
}

/// Releases the deployment, rows before ref keys, until it succeeds. Returns the revision from which no row reads back.
async fn release(
    run: &Run,
    client: &Client,
    publisher: &Publisher,
    id: &str,
    files: &[File],
) -> Option<u64> {
    let mut paths: Vec<String> = files.iter().filter_map(|f| f.path.clone()).collect();
    let mut artifacts: Vec<Hash> = files.iter().map(|f| f.sha256).collect();
    if run.garbles(Garble::Release) {
        // The row stays, with its ref key, so only the release's own check can see it.
        paths.remove(0);
        let kept = artifacts.remove(0);
        artifacts.retain(|sha256| *sha256 != kept);
    }
    if run.garbles(Garble::Unreferenced) {
        // Ref keys first: a row stays visible without them.
        let unreferenced = released(run, publisher.release(NAMESPACE, id, &[], &artifacts)).await?;
        read(
            run,
            client,
            id,
            &files[0],
            unreferenced,
            Some(row(&files[0])),
        )
        .await;
    }
    let revision = released(run, publisher.release(NAMESPACE, id, &paths, &artifacts)).await?;
    answered(run, "release");
    Some(revision)
}

async fn released(run: &Run, release: impl Future<Output = Result<u64, Error>>) -> Option<u64> {
    // Bulks are retried until acknowledged, so only a failed run stops one.
    let released = release.await;
    if run.failed() {
        return None;
    }
    Some(released.unwrap_or_else(|error| panic!("the CDN load's release failed: {error}")))
}

/// Reads `file`'s row at `minimum` or later from its owners: `expected` there, as the history also holds it, with its
/// artifact's ref key beside it.
async fn read(
    run: &Run,
    client: &Client,
    id: &str,
    file: &File,
    minimum: u64,
    expected: Option<Vec<u8>>,
) {
    let path = file.path.as_deref().expect("a static asset");
    let key = path_key(id, path).unwrap();
    let Ok(found) = client.get(CDN, CDN, NAMESPACE, &key, minimum).await else {
        return;
    };
    answered(run, "path");
    let served = found.value;
    let mut observed = served.clone();
    if run.garbles(Garble::Path) {
        observed = Some(b"garbled".to_vec());
    }
    let (revision, reference) = (found.revision, ref_key(&file.sha256, id).unwrap());
    // After the history check, so a store that served the wrong revision is reported as such.
    run.pend(
        &stream(),
        revision,
        Box::new(move |history| {
            history.check_read(&stream(), minimum, revision, &key, observed.as_deref())?;
            history.check_row_retained(&stream(), revision, &key, &reference)?;
            check_served(&key, expected.as_deref(), served.as_deref())
        }),
    );
}

/// Retrieves `file`'s artifact by SHA-256 while its deployment references it: the published bytes.
async fn retrieve(run: &Run, client: &Client, file: &File, request: &'static str) {
    let sha256 = file.sha256;
    let Ok(found) = get_artifact(client, &sha256).await else {
        return;
    };
    answered(run, request);
    let mut observed = found.map(|bytes| bytes.to_vec());
    if run.garbles(Garble::Artifact)
        && let Some(observed) = &mut observed
    {
        observed.push(b'!');
    }
    run.check(check_artifact(
        &sha256.to_string(),
        &bytes_of(file),
        observed.as_deref(),
    ));
}

/// Retrieves a range of `file`'s artifact, which may pass its end: those published bytes.
async fn range(run: &Run, client: &Client, file: &File) {
    let sha256 = file.sha256;
    let size = file.size;
    let (start, length) = {
        let mut rng = thread_rng();
        (rng.gen_range(0..size), rng.gen_range(1..=RANGE))
    };
    let Ok(found) = get_artifact_range(client, &sha256, start..start + length).await else {
        return;
    };
    let large = size > BUDGET;
    answered(run, if large { "large-range" } else { "range" });
    let mut observed = found.map(|bytes| bytes.to_vec());
    if run.garbles(Garble::Range)
        && let Some(observed) = &mut observed
    {
        observed.push(b'!');
    }
    let expected = &bytes_of(file)[start as usize..(start + length).min(size) as usize];
    run.check(check_artifact(
        &format!("{sha256} from byte {start}"),
        expected,
        observed.as_deref(),
    ));
}

/// [`COLD`] first requests for a just-published artifact at once. That they share one fetch is checked in
/// `crates/cdn/tests/unit/artifact_transfer.rs`, where no fault repeats it.
async fn cold(run: &Arc<Run>, client: &Arc<Client>, file: &File) {
    let requests: Vec<_> = (0..COLD)
        .map(|_| {
            let (run, client, file) = (run.clone(), client.clone(), file.clone());
            tokio::spawn(async move { retrieve(&run, &client, &file, "cold").await })
        })
        .collect();
    for request in requests {
        request.await.unwrap();
    }
}

/// Stops the load and waits, with faults stopped, for every request it started to finish, restarting what a supervisor
/// would.
pub async fn drain(run: &Arc<Run>, processes: &[Process]) -> Result<(), Violation> {
    run.cdn.running.store(false, Ordering::SeqCst);
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    let mut unready = BTreeMap::new();
    while run.cdn.tasks.load(Ordering::SeqCst) > 0 {
        if bedrock_lib::monotonic_now() >= deadline {
            return Err(Violation {
                invariant: "Converged",
                detail: "the CDN load did not finish its requests".into(),
            });
        }
        supervise(run, processes, &mut unready).await;
        sleep(Duration::from_secs(1)).await;
    }
    Ok(())
}

/// After the faults, S3 and every owner of its range hold each artifact a ref key references at the head, as published,
/// and a client retrieves it: a large one's last bytes, across its last chunks.
pub async fn converge(run: &Arc<Run>) -> Result<(), Violation> {
    let referenced: Vec<(Hash, Bytes)> = {
        let history = run.history.lock().unwrap();
        let head = history.head(&stream());
        let refs = history.state_at(&stream(), head, |key| key.starts_with(b"ref/"));
        let published = run.cdn.published.lock().unwrap();
        refs.keys()
            .map(|key| {
                let sha256 = Hash::parse(std::str::from_utf8(&key[4..68]).unwrap()).unwrap();
                (sha256, published[&sha256].clone())
            })
            .collect()
    };
    let views = run.views().expect("the observer runs");
    let client = client();
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    for (sha256, bytes) in referenced {
        let name = sha256.to_string();
        let observed = |held: bool| held.then_some(&bytes[..]);
        run.check(check_artifact(
            &format!("{name} in S3"),
            &bytes,
            observed(run.artifacts.s3.holds(&sha256, &bytes)),
        ));
        loop {
            let directory = views.cdn.directory(CDN).unwrap_or_default();
            let owners = bedrock_lib::placement::owners(
                &directory,
                bedrock_lib::placement::content(&sha256.0),
            );
            let Some(missing) = owners.iter().find(|owner| {
                let cache = run.artifacts.cache(&data_dir(&owner.node));
                let held = cache.is_some_and(|cache| cache.holds(&sha256, &bytes));
                let garbled = run.garbles(Garble::Held) && owner.node == owners[0].node;
                !bedrock_lib::placement::holds(owner) || !held || garbled
            }) else {
                break;
            };
            if bedrock_lib::monotonic_now() >= deadline {
                run.check(check_artifact(
                    &format!("{name} on {} ({:?})", missing.node, missing.state),
                    &bytes,
                    None,
                ));
                break;
            }
            sleep(Duration::from_secs(1)).await;
        }
        let size = bytes.len() as u64;
        let start = if size > BUDGET { size - RANGE } else { 0 };
        while !run.failed() {
            let answer = if size > BUDGET {
                get_artifact_range(&client, &sha256, start..size).await
            } else {
                get_artifact(&client, &sha256).await
            };
            let error = match answer {
                Ok(_) if run.garbles(Garble::Served) => "garbled".to_owned(),
                Ok(found) => {
                    let expected = &bytes[start as usize..];
                    run.check(check_artifact(&name, expected, found.as_deref()));
                    break;
                }
                Err(status) => status.to_string(),
            };
            if bedrock_lib::monotonic_now() >= deadline {
                run.check(Err(Violation {
                    invariant: "Converged",
                    detail: format!("no CDN node serves {name}: {error}"),
                }));
            }
            sleep(Duration::from_secs(1)).await;
        }
        if run.failed() {
            break;
        }
    }
    run.failure.lock().unwrap().clone().map_or(Ok(()), Err)
}

/// The bytes of a file made from bytes, whose source answers at once.
fn bytes_of(file: &File) -> Bytes {
    futures_util::FutureExt::now_or_never(bedrock_lib::cdn::collect((file.source)()))
        .expect("an in-memory source")
        .unwrap()
}
