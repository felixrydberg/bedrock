//! #97 / B-50 acceptance over the real relay, API, Quicksilver and CDN entry points, with the deploy control plane
//! ([`Deployer`]) in a caller node writing through the write API.
//!
//! - A deploy killed after each of its commits, rerun, ends with the same record and active pointer, and at every
//!   kill point each deployment record Quicksilver holds has its path rows and ref keys in the CDN.
//! - A delete killed between marking the record deleted and releasing converges on a rerun; deleting the active
//!   deployment is refused, and so is deploying a deleted one, also when the delete lands during the deploy.
//! - A rollback to a deployment whose artifacts its holders verified needs no S3: S3 is emptied first.
//! - Before a deployment is activated, a Compute host starts it without a request (#303). One that cannot start is
//!   refused, by a deploy and by a rollback, and the active deployment stays; without a host the refusal is another one,
//!   and a deployment without a Worker needs none.
//! - A stateless Worker request (#118 / S-10) through the `Workers` service runs the active deployment's bundle, read
//!   from the CDN, in the sandbox.
//! - Compiled Worker output (#99 / B-48) one host published to the CDN is loaded by another host without compiling;
//!   a host on another runtime version compiles.
//!
//! Replay one seed with `BEDROCK_DEPLOY_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_cdn::artifact_storage::Memory;
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes, Error, File, Hash, Publisher, WriteApi};
use bedrock_lib::client::{Client, Location};
use bedrock_lib::datasets::capabilities::CDN;
use bedrock_lib::deploy::{self, ASSETS, Deploy, Deployer, Deployment, Missing, Wait};
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::transport::Peers;
use bedrock_sim::harness::{self, spawn};
use hyper::body::Bytes;
use madsim::runtime::{Handle, NodeHandle};

const API: &str = "10.0.8.1";
const S3: &str = "http://10.0.8.99:9000";
const RELAYS: [&str; 3] = ["10.0.8.11", "10.0.8.12", "10.0.8.13"];
const QUICKSILVER: [&str; 2] = ["10.0.8.21", "10.0.8.22"];
const CDN_NODES: [&str; 2] = ["10.0.8.31", "10.0.8.32"];
const COMPUTE: &str = "10.0.8.51";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const GRACE: Duration = Duration::from_secs(20);
const WORKER: &str = "w1";
/// Small enough that a publish takes several bulks, so kills land between them.
const BULK_MAX_BYTES: usize = 400;

/// Another caller's work, run just before the Quicksilver commit of the given index (from 0) is forwarded.
type Race = (usize, Pin<Box<dyn Future<Output = ()> + Send>>);

/// The write API until its budget of commits is spent; then the control plane is dead and every commit fails for good.
/// With `lost`, the last commit of the budget lands but its acknowledgment is lost. With `flaky`, every other commit
/// that lands answers unavailable, so the caller retries it. A `race` runs before its Quicksilver commit.
struct Killed {
    api: WriteApi,
    budget: AtomicUsize,
    lost: bool,
    flaky: bool,
    landed: AtomicUsize,
    quicksilver: AtomicUsize,
    race: Mutex<Option<Race>>,
}

#[async_trait::async_trait]
impl Bulks for Killed {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, Error> {
        let left = self.budget.load(Ordering::SeqCst);
        if left == 0 {
            return Err(Error::Invalid("killed".into()));
        }
        if dataset == "quicksilver" {
            let index = self.quicksilver.fetch_add(1, Ordering::SeqCst);
            let race = {
                let mut race = self.race.lock().unwrap();
                match race.take() {
                    Some((at, run)) if at == index => Some(run),
                    other => {
                        *race = other;
                        None
                    }
                }
            };
            if let Some(race) = race {
                race.await;
            }
        }
        let revision = self
            .api
            .commit(dataset, namespace, changes, expected)
            .await?;
        self.budget.store(left - 1, Ordering::SeqCst);
        if self.lost && left == 1 {
            return Err(Error::Invalid("killed".into()));
        }
        if self.flaky && self.landed.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
            return Err(Error::Unavailable("acknowledgment lost".into()));
        }
        Ok(revision)
    }
}

/// A control plane that dies after `budget` commits, and its write API.
fn deployer(budget: usize, lost: bool) -> (Deployer, Arc<Killed>) {
    deployer_with(budget, lost, false, None)
}

fn deployer_with(
    budget: usize,
    lost: bool,
    flaky: bool,
    race: Option<Race>,
) -> (Deployer, Arc<Killed>) {
    let killed = Arc::new(Killed {
        api: WriteApi {
            addresses: vec![format!("{API}:7002")],
            token: TOKEN.into(),
            tls: None,
        },
        budget: AtomicUsize::new(budget),
        lost,
        flaky,
        landed: AtomicUsize::new(0),
        quicksilver: AtomicUsize::new(0),
        race: Mutex::new(race),
    });
    let deployer = Deployer {
        client: client(),
        publisher: Publisher {
            origin: Memory::shared(),
            bulks: killed.clone(),
            bulk_max_bytes: BULK_MAX_BYTES,
        },
    };
    (deployer, killed)
}

fn client() -> Client {
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        harness::addresses(&RELAYS, 7000),
        String::new(),
    )
    .with_home(home())
}

fn home() -> Location {
    Location {
        region: "eu".into(),
        dc: "arn1".into(),
        cell: CELL.into(),
    }
}

/// A deployment's files: a Worker bundle and assets, distinct per `version`.
fn files(version: &str) -> Vec<File> {
    let asset = |path: &str, content_type: &str| {
        File::new(
            Some(path.into()),
            content_type,
            Bytes::from(format!("{version} {path} ").repeat(200)),
        )
    };
    vec![
        File::new(
            None,
            "application/javascript",
            Bytes::from(format!("export default {{}} // {version}").repeat(50)),
        ),
        asset("index.html", "text/html"),
        asset("app.js", "text/javascript"),
        asset("style.css", "text/css"),
        asset("img/logo.svg", "image/svg+xml"),
    ]
}

fn record() -> Deployment {
    Deployment {
        worker_id: WORKER.into(),
        worker_first: vec!["/api/*".into()],
        missing: Missing::Fallback as i32,
        fallback: "index.html".into(),
        ..Default::default()
    }
}

fn request<'a>(id: &'a str, files: &'a [File], wait: bool) -> Deploy<'a> {
    Deploy {
        deployment_id: id,
        record: record(),
        files,
        wait: wait.then(|| Wait {
            cells: vec![home()],
            threshold: 1,
            timeout: Duration::from_secs(120),
        }),
        activate: true,
    }
}

/// What the Compute host starts bundles in: one that says it throws cannot start, and none is ever called.
struct Starts;

#[async_trait::async_trait]
impl bedrock_compute::sandbox::Sandbox for Starts {
    async fn launch(
        &self,
        bundle: Arc<bedrock_compute::sandbox::Bundle>,
    ) -> Result<Arc<dyn bedrock_compute::sandbox::Loaded>, bedrock_compute::runtime::Error> {
        if bundle.code.starts_with(b"throw") {
            return Err(bedrock_compute::runtime::Error::Start("boom".into()));
        }
        Ok(Arc::new(Starts))
    }
}

#[async_trait::async_trait]
impl bedrock_compute::sandbox::Loaded for Starts {
    async fn call(
        &self,
        _: &bedrock_compute::sandbox::Target,
        _: bedrock_compute::sandbox::Call,
        _: Arc<dyn bedrock_compute::sandbox::HostChannel>,
    ) -> Result<bedrock_lib::volume::HttpResponse, bedrock_compute::runtime::Error> {
        panic!("starting a deployment called its code");
    }
}

fn compute() -> NodeHandle {
    let provider = Arc::new(bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(bedrock_lib::crypto::RegionKeyProviders::new().with_region("eu", provider));
    spawn("compute", COMPUTE, move || {
        let services = bedrock_compute::sandbox::ClientServices {
            client: Arc::new(client()),
            directory: Arc::new(bedrock_lib::kv::DirectoryView::new(Arc::new(client()))),
            publisher: None,
        };
        let executor = bedrock_compute::sandbox::SandboxExecutor::new(
            Arc::new(Starts),
            Arc::new(services),
            harness::test_secret_resolver("eu"),
        );
        bedrock_compute::run_with_workers(
            bedrock_compute::ComputeConfig {
                node: harness::node("compute", COMPUTE, CELL),
                relays: harness::addresses(&RELAYS, 7000),
                sockets: Default::default(),
                sibling_relays: Default::default(),
                workerd: None,
                compiled: None,
                crypto: bedrock_lib::crypto::CryptoConfig::from_providers(providers.clone()),
                analytics: None,
                tenant_resolver: None,
            },
            Arc::new(executor),
        )
    })
}

/// Every file of `id`'s record, if Quicksilver holds one, has its path row and ref key at the record's CDN revision.
async fn retained(client: &Client, id: &str, files: &[File]) -> Option<Deployment> {
    let record = ok(|| deploy::get(client, id, 0)).await?;
    for file in files {
        let sha256 = file.sha256;
        let key = cdn::ref_key(&sha256, id).unwrap();
        let found = ok(|| client.get(CDN, CDN, ASSETS, &key, record.cdn_revision)).await;
        assert!(
            found.value.is_some(),
            "{id} names {sha256}, which nothing retains"
        );
        if let Some(path) = &file.path {
            let row = ok(|| cdn::get_path(client, ASSETS, id, path, record.cdn_revision))
                .await
                .unwrap_or_else(|| panic!("{id} names {path}, which has no row"));
            assert_eq!(row.sha256, sha256);
        }
    }
    Some(record)
}

/// Runs Worker `WORKER` through the `Workers` service with the platform's real reads (`ClientServices`); the test
/// adapter answers with the bundle it was launched with, which must be the active deployment's, from the CDN.
async fn worker_request(revision: u64, bundle: &Bytes) -> String {
    use bedrock_compute::sandbox::test::TestSandbox;
    use bedrock_compute::sandbox::{ClientServices, SandboxExecutor, Workers};
    use bedrock_lib::volume::{self as pb, workers_server::Workers as _};
    use futures_util::FutureExt;

    let mut sandbox = TestSandbox::default();
    let answer = bundle.clone();
    sandbox.code.insert(
        bundle.to_vec(),
        Arc::new(move |_, _, _| {
            let body = answer.to_vec();
            async move {
                Ok(pb::HttpResponse {
                    status: 200,
                    body,
                    ..Default::default()
                })
            }
            .boxed()
        }),
    );
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(
        sandbox.clone(),
        Arc::new(ClientServices {
            client: Arc::new(client()),
            directory: Arc::new(bedrock_lib::kv::DirectoryView::new(Arc::new(client()))),
            publisher: None,
        }),
        harness::test_secret_resolver("eu"),
    );
    let workers = Workers::new(Arc::new(executor), CELL.into());
    for _ in 0..2 {
        let reply = workers
            .invoke(tonic::Request::new(pb::WorkerRequest {
                worker: WORKER.into(),
                request: Some(pb::HttpRequest::default()),
                min_revision: revision,
                preview: false,
                deployment_id: String::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.code, 0, "{}", reply.message);
        assert_eq!(reply.response.unwrap().body, bundle.to_vec());
    }
    assert_eq!(
        sandbox.launches.load(Ordering::SeqCst),
        1,
        "a warm Worker launched again"
    );
    "worker served from the CDN".into()
}

/// [`ClientServices`] with a real publisher, which tells the test when a background publish of compiled output returned
/// and at which revision, so no publish outlives its step.
struct Published {
    inner: bedrock_compute::sandbox::ClientServices,
    revision: tokio::sync::mpsc::UnboundedSender<u64>,
}

#[async_trait::async_trait]
impl bedrock_compute::sandbox::Services for Published {
    async fn namespace(
        &self,
        id: &str,
    ) -> Result<bedrock_lib::actors::ActorNamespace, bedrock_compute::runtime::Error> {
        self.inner.namespace(id).await
    }
    async fn active(
        &self,
        worker: &str,
        min_revision: u64,
    ) -> Result<(String, u64), bedrock_compute::runtime::Error> {
        self.inner.active(worker, min_revision).await
    }
    async fn deployment(
        &self,
        worker: &str,
        id: &str,
        min_revision: u64,
    ) -> Result<(Deployment, u64), bedrock_compute::runtime::Error> {
        self.inner.deployment(worker, id, min_revision).await
    }
    async fn bundle(&self, hash: &Hash) -> Result<Bytes, bedrock_compute::runtime::Error> {
        self.inner.bundle(hash).await
    }
    async fn call(
        &self,
        request: bedrock_lib::volume::InvokeRequest,
    ) -> Result<Vec<u8>, bedrock_compute::runtime::Error> {
        self.inner.call(request).await
    }
    async fn compiled(&self, key: &Hash) -> Result<Option<Bytes>, bedrock_compute::runtime::Error> {
        self.inner.compiled(key).await
    }
    async fn publish_compiled(
        &self,
        key: &Hash,
        compiled: Bytes,
    ) -> Result<u64, bedrock_compute::runtime::Error> {
        let revision = self.inner.publish_compiled(key, compiled).await;
        let _ = self.revision.send(*revision.as_ref().unwrap_or(&0));
        revision
    }
}

/// #99 / B-48 over the real write API, S3 model and CDN: host A compiles WORKER's bundle once and publishes it; once
/// both CDN owners hold the entry, a new host B loads it without compiling, and host C on another runtime compiles.
async fn compiled_cache(revision: u64) -> String {
    use bedrock_compute::sandbox::test::TestSandbox;
    use bedrock_compute::sandbox::{ClientServices, SandboxExecutor, Workers};
    use bedrock_lib::replication::pb::{GetRequest, reads_client::ReadsClient};
    use bedrock_lib::volume::{self as pb, workers_server::Workers as _};
    use futures_util::FutureExt;

    let client = client();
    let bundle = ok(|| deploy::get(&client, "a", revision))
        .await
        .unwrap()
        .bundle()
        .unwrap();
    let code = ok(|| cdn::get_artifact(&client, &bundle)).await.unwrap();
    let (sent, mut published) = tokio::sync::mpsc::unbounded_channel();
    // One host: a fresh sandbox on `runtime` and a fresh warm set; answers the sandbox.
    let serve = |runtime: &'static str| {
        let (code, sent) = (code.clone(), sent.clone());
        async move {
            let mut sandbox = TestSandbox {
                runtime: Some(runtime.into()),
                ..Default::default()
            };
            sandbox.code.insert(
                code.to_vec(),
                Arc::new(|_, _, _| async { Ok(pb::HttpResponse::default()) }.boxed()),
            );
            let sandbox = Arc::new(sandbox);
            let services = Published {
                inner: ClientServices {
                    client: Arc::new(self::client()),
                    directory: Arc::new(bedrock_lib::kv::DirectoryView::new(Arc::new(
                        self::client(),
                    ))),
                    publisher: Some(Arc::new(Publisher {
                        origin: Memory::shared(),
                        bulks: Arc::new(WriteApi {
                            addresses: vec![format!("{API}:7002")],
                            token: TOKEN.into(),
                            tls: None,
                        }),
                        bulk_max_bytes: BULK_MAX_BYTES,
                    })),
                },
                revision: sent,
            };
            let executor = SandboxExecutor::new(
                sandbox.clone(),
                Arc::new(services),
                harness::test_secret_resolver("eu"),
            );
            let reply = Workers::new(Arc::new(executor), CELL.into())
                .invoke(tonic::Request::new(pb::WorkerRequest {
                    worker: WORKER.into(),
                    request: Some(pb::HttpRequest::default()),
                    min_revision: revision,
                    preview: false,
                    deployment_id: String::new(),
                }))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(reply.code, 0, "{}", reply.message);
            sandbox
        }
    };
    let compiles = |sandbox: &TestSandbox| sandbox.compiles.load(Ordering::SeqCst);

    let a = serve("test-1").await;
    let at = published.recv().await.unwrap();
    assert!(at > 0, "host A's publish failed");
    assert_eq!(compiles(&a), 1);
    // Both owners of the entry's row are at its revision, so B reads it from either.
    let key = bedrock_compute::sandbox::compiled_key(&bundle, "test-1", "");
    let row = cdn::path_key(&cdn::compiled_id(&key), "compiled").unwrap();
    harness::until_some(
        "both CDN owners hold the compiled entry",
        Duration::from_secs(60),
        Duration::from_secs(1),
        || async {
            let table = client.routes(CDN, None).await.ok()?;
            for member in table.members.values() {
                let request = GetRequest {
                    dataset: CDN.into(),
                    namespace: ASSETS.into(),
                    key: row.clone(),
                    min_revision: at,
                };
                let found = client
                    .call_member(member, |channel| async move {
                        ReadsClient::new(channel).get(request).await
                    })
                    .await
                    .ok()?;
                found.value?;
            }
            Some(())
        },
    )
    .await;
    let b = serve("test-1").await;
    assert_eq!(b.compiled_launches.load(Ordering::SeqCst), 1);
    let c = serve("test-2").await;
    assert!(published.recv().await.unwrap() > 0);
    assert_eq!(compiles(&c), 1, "another runtime used the entry");
    assert_eq!(compiles(&b), 0, "a cached compile ran again");
    format!("compiled once at {at}, then loaded from the CDN")
}

/// `f`'s answer once a read succeeds: a range can briefly have no ready holder while placement settles.
async fn ok<T, F: Future<Output = Result<T, tonic::Status>>>(f: impl Fn() -> F) -> T {
    harness::until_some(
        "a read",
        Duration::from_secs(60),
        Duration::from_secs(1),
        || async { f().await.ok() },
    )
    .await
}

/// Retries `f` while Quicksilver or the CDN are still starting.
async fn eventually<T, F: Future<Output = Result<T, Error>>>(what: &str, f: impl Fn() -> F) -> T {
    harness::until_some(
        what,
        Duration::from_secs(120),
        Duration::from_secs(1),
        || async { f().await.ok() },
    )
    .await
}

async fn scenario() -> Vec<String> {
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
    spawn("api", API, || {
        bedrock_api::run(harness::api(API, TOKEN, S3))
    });
    for ip in RELAYS {
        spawn(ip, ip, move || {
            bedrock_relay::run(harness::cell_relay(ip, CELL, &[API], &RELAYS, TOKEN, GRACE))
        });
    }
    for (i, ip) in QUICKSILVER.iter().enumerate() {
        let config = harness::service(&format!("qs-{i}"), ip, CELL, &RELAYS, API, &["quicksilver"]);
        spawn(&format!("qs-{i}"), ip, move || {
            bedrock_quicksilver::run(config.clone())
        });
    }
    for (i, ip) in CDN_NODES.iter().enumerate() {
        let config = harness::service(&format!("cdn-{i}"), ip, CELL, &RELAYS, API, &["cdn"]);
        spawn(&format!("cdn-{i}"), ip, move || {
            bedrock_cdn::run(config.clone())
        });
    }
    let compute = compute();
    Handle::current()
        .create_node()
        .name("caller")
        .ip("10.0.8.90".parse().unwrap())
        .build()
        .spawn(Box::pin(check(compute)))
        .await
        .unwrap()
}

async fn check(compute: NodeHandle) -> Vec<String> {
    let mut trace = Vec::new();
    let client = client();

    // The first deploy, waited for and active, retried while the services start.
    let a = files("a");
    let (full, _) = deployer(usize::MAX, false);
    let revision = eventually("first deploy", || full.deploy(request("a", &a, true))).await;
    assert_eq!(
        ok(|| deploy::active(&client, WORKER, revision))
            .await
            .as_deref(),
        Some("a")
    );
    let expected = retained(&client, "a", &a).await.unwrap();
    trace.push(worker_request(revision, &bytes_of(&a[0])).await);
    trace.push(compiled_cache(revision).await);
    // A reused ID with the same bundle but other asset bytes or content type is refused before any CDN write; the
    // same files in another order are the same request.
    for changed in [
        {
            let mut files = a.clone();
            files[1] = File::new(
                files[1].path.clone(),
                files[1].content_type.clone(),
                Bytes::from_static(b"other bytes"),
            );
            files
        },
        {
            let mut files = a.clone();
            files[1].content_type = "text/plain".into();
            files
        },
    ] {
        let (reused, writes) = deployer(usize::MAX, false);
        assert!(matches!(
            reused.deploy(request("a", &changed, false)).await,
            Err(Error::Invalid(_))
        ));
        // Only the refusal's Quicksilver proof was committed.
        assert_eq!(usize::MAX - writes.budget.load(Ordering::SeqCst), 1);
    }
    let reordered: Vec<File> = a.iter().rev().cloned().collect();
    full.deploy(request("a", &reordered, false)).await.unwrap();
    assert_eq!(retained(&client, "a", &a).await.unwrap(), expected);
    // A deploy on the started cluster counts the commits a whole deploy takes.
    let m = files("m");
    let (counted, writes) = deployer(usize::MAX, false);
    counted.deploy(request("m", &m, false)).await.unwrap();
    let commits = usize::MAX - writes.budget.load(Ordering::SeqCst);
    trace.push(format!(
        "a active at {revision}, a deploy takes {commits} commits"
    ));

    // Killed after each commit, with the last acknowledgment delivered or lost, then rerun. A deploy whose every
    // commit lands only fails when its last acknowledgment is lost.
    for kill in 0..=commits {
        for lost in [false, true] {
            if (lost && kill == 0) || (!lost && kill == commits) {
                continue;
            }
            let id = format!("k{kill}{}", if lost { "l" } else { "" });
            let site = files(&id);
            let (killed, _) = deployer(kill, lost);
            assert!(killed.deploy(request(&id, &site, false)).await.is_err());
            retained(&client, &id, &site).await;
            let active = ok(|| deploy::active(&client, WORKER, 0)).await.unwrap();
            assert!(ok(|| deploy::get(&client, &active, 0)).await.is_some());
            if kill == commits {
                // The activation landed: the record is live and active before the rerun.
                assert_eq!(active, id);
                assert!(retained(&client, &id, &site).await.is_some());
            }

            let revision = full.deploy(request(&id, &site, false)).await.unwrap();
            assert_eq!(
                ok(|| deploy::active(&client, WORKER, revision)).await,
                Some(id.clone())
            );
            let stored = retained(&client, &id, &site).await.unwrap();
            assert_eq!(stored.worker_first, expected.worker_first);
            assert_eq!(stored.bundle(), Some(site[0].sha256));
            trace.push(format!("{id} converged at {revision}"));
        }
    }

    // Rollback to a, whose holders verified its artifacts, with S3 empty.
    let s3 = std::mem::take(&mut *Memory::shared().0.lock().unwrap());
    let revision = full.activate(WORKER, "a").await.unwrap();
    assert_eq!(
        ok(|| deploy::active(&client, WORKER, revision))
            .await
            .as_deref(),
        Some("a")
    );
    let record = ok(|| deploy::get(&client, "a", revision)).await.unwrap();
    for file in &a {
        let sha256 = match &file.path {
            Some(path) => {
                ok(|| cdn::get_path(&client, ASSETS, "a", path, record.cdn_revision))
                    .await
                    .unwrap()
                    .sha256
            }
            None => record.bundle().unwrap(),
        };
        let bytes = ok(|| cdn::get_artifact(&client, &sha256)).await;
        assert_eq!(bytes.as_ref(), Some(&bytes_of(file)), "{sha256} without S3");
    }
    *Memory::shared().0.lock().unwrap() = s3;
    trace.push(format!("rolled back to a at {revision} without S3"));

    // A delete that loses the race to an activation of its deployment is refused, and its rows stay.
    let race: Race = (
        0,
        Box::pin(async {
            let (other, _) = deployer(usize::MAX, false);
            other.activate(WORKER, "k1").await.unwrap();
        }),
    );
    let (racing, _) = deployer_with(usize::MAX, false, false, Some(race));
    let site = files("k1");
    assert!(matches!(
        racing.delete(WORKER, "k1", &site).await,
        Err(Error::Invalid(_))
    ));
    assert!(retained(&client, "k1", &site).await.is_some());
    // An activation that loses the race to its deployment's delete is refused.
    let revision = full.activate(WORKER, "a").await.unwrap();
    let race: Race = (
        0,
        Box::pin(async {
            let (other, _) = deployer(usize::MAX, false);
            other.delete(WORKER, "k2", &files("k2")).await.unwrap();
        }),
    );
    let (racing, _) = deployer_with(usize::MAX, false, false, Some(race));
    assert!(matches!(
        racing.activate(WORKER, "k2").await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        ok(|| deploy::active(&client, WORKER, revision))
            .await
            .as_deref(),
        Some("a")
    );
    // A deploy whose deployment is deleted while it publishes is refused, and so is every later deploy of the ID.
    let site = files("r");
    let race: Race = (
        1,
        Box::pin(async {
            let (other, _) = deployer(usize::MAX, false);
            other.delete(WORKER, "r", &files("r")).await.unwrap();
        }),
    );
    let (racing, _) = deployer_with(usize::MAX, false, false, Some(race));
    assert!(matches!(
        racing.deploy(request("r", &site, false)).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        full.deploy(request("r", &site, false)).await,
        Err(Error::Invalid(_))
    ));
    assert!(ok(|| deploy::get(&client, "r", 0)).await.is_none());
    assert_eq!(
        ok(|| deploy::active(&client, WORKER, 0)).await.as_deref(),
        Some("a")
    );
    trace.push("races refused".into());

    // Lost acknowledgments: retried bulks, conflicts and plans again, to the same end state.
    let site = files("f");
    let (flaky, _) = deployer_with(usize::MAX, false, true, None);
    let revision = flaky.deploy(request("f", &site, false)).await.unwrap();
    assert_eq!(
        ok(|| deploy::active(&client, WORKER, revision))
            .await
            .as_deref(),
        Some("f")
    );
    assert!(retained(&client, "f", &site).await.is_some());
    flaky.activate(WORKER, "a").await.unwrap();
    flaky.delete(WORKER, "f", &site).await.unwrap();
    harness::until_some(
        "f's deletion reaches Quicksilver",
        Duration::from_secs(60),
        Duration::from_secs(1),
        || async {
            ok(|| deploy::get(&client, "f", 0))
                .await
                .is_none()
                .then_some(())
        },
    )
    .await;
    trace.push("lost acknowledgments converged".into());

    // The active deployment cannot be deleted; the others can, also when killed between the mark and the release.
    assert!(matches!(
        full.delete(WORKER, "a", &a).await,
        Err(Error::Invalid(_))
    ));
    assert!(retained(&client, "a", &a).await.is_some());
    let id = "k0";
    let site = files(id);
    let (killed, _) = deployer(1, false);
    assert!(killed.delete(WORKER, id, &site).await.is_err());
    let released = full.delete(WORKER, id, &site).await.unwrap();
    harness::until_some(
        "the record's deletion reaches Quicksilver",
        Duration::from_secs(60),
        Duration::from_secs(1),
        || async {
            ok(|| deploy::get(&client, id, 0))
                .await
                .is_none()
                .then_some(())
        },
    )
    .await;
    for file in &site {
        let key = cdn::ref_key(&file.sha256, id).unwrap();
        let found = ok(|| client.get(CDN, CDN, ASSETS, &key, released)).await;
        assert!(found.value.is_none(), "{id} still retains its files");
        if let Some(path) = &file.path {
            let row = ok(|| cdn::get_path(&client, ASSETS, id, path, released)).await;
            assert!(row.is_none());
        }
    }
    // A delete rerun after it finished changes nothing.
    full.delete(WORKER, id, &site).await.unwrap();
    trace.push(format!("{id} deleted at {released}"));
    // Activation refuses missing/invalid/mismatched secret bundles and mismatched cron owners.
    let api = WriteApi {
        addresses: vec![format!("{API}:7002")],
        token: TOKEN.into(),
        tls: None,
    };
    let qs_ns = deploy::NAMESPACE;
    let secret_worker = "w-sec";
    let sec_dep = Deployment {
        worker_id: secret_worker.into(),
        state: deploy::State::Live as i32,
        owner: "tenant-a".into(),
        settings: prost::Message::encode_to_vec(&deploy::Settings {
            secrets_version: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![(
            deploy::deployment_key("d-sec").unwrap(),
            Some(prost::Message::encode_to_vec(&sec_dep)),
        )],
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        full.activate(secret_worker, "d-sec").await,
        Err(Error::Invalid(_))
    ));
    let sec_key = deploy::secrets_key(secret_worker, 1).unwrap();
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![(sec_key.clone(), Some(vec![0xff]))],
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        full.activate(secret_worker, "d-sec").await,
        Err(Error::Invalid(_))
    ));
    let mut bundle = deploy::WorkerSecretsBundle {
        tenant_id: "tenant-b".into(),
        worker_id: secret_worker.into(),
        version: 1,
        ciphertext: vec![1, 2, 3],
        wrapped_deks: std::collections::BTreeMap::from([("eu".into(), vec![4, 5, 6])]),
        kek_refs: std::collections::BTreeMap::from([("eu".into(), "sim://eu/kek".into())]),
        home_region: "eu".into(),
        pinned: false,
        created_at_ms: 1,
    };
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![(
            sec_key.clone(),
            Some(prost::Message::encode_to_vec(&bundle)),
        )],
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        full.activate(secret_worker, "d-sec").await,
        Err(Error::Invalid(_))
    ));
    bundle.tenant_id = "tenant-a".into();
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![(sec_key, Some(prost::Message::encode_to_vec(&bundle)))],
        None,
    )
    .await
    .unwrap();
    full.activate(secret_worker, "d-sec").await.unwrap();

    // Pinned secret bundle missing an allowed region or cron_region is refused before switching active.
    let pinned_worker = "w-sec-pinned";
    let pinned_dep = Deployment {
        worker_id: pinned_worker.into(),
        state: deploy::State::Live as i32,
        owner: "tenant-a".into(),
        settings: prost::Message::encode_to_vec(&deploy::Settings {
            secrets_version: 1,
            allowed_regions: vec!["eu".into(), "us".into()],
            ..Default::default()
        }),
        ..Default::default()
    };
    let pinned_bundle = deploy::WorkerSecretsBundle {
        tenant_id: "tenant-a".into(),
        worker_id: pinned_worker.into(),
        version: 1,
        ciphertext: vec![1, 2, 3],
        wrapped_deks: std::collections::BTreeMap::from([("eu".into(), vec![4, 5, 6])]),
        kek_refs: std::collections::BTreeMap::from([("eu".into(), "sim://eu/kek".into())]),
        home_region: "eu".into(),
        pinned: true,
        created_at_ms: 1,
    };
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![
            (
                deploy::deployment_key("d-sec-pinned").unwrap(),
                Some(prost::Message::encode_to_vec(&pinned_dep)),
            ),
            (
                deploy::secrets_key(pinned_worker, 1).unwrap(),
                Some(prost::Message::encode_to_vec(&pinned_bundle)),
            ),
        ],
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        full.activate(pinned_worker, "d-sec-pinned").await,
        Err(Error::Invalid(_))
    ));
    let pinned_cron_dep = Deployment {
        worker_id: pinned_worker.into(),
        state: deploy::State::Live as i32,
        owner: "tenant-a".into(),
        settings: prost::Message::encode_to_vec(&deploy::Settings {
            secrets_version: 1,
            crons: vec!["* * * * *".into()],
            cron_region: "us".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![(
            deploy::deployment_key("d-sec-pinned-cron").unwrap(),
            Some(prost::Message::encode_to_vec(&pinned_cron_dep)),
        )],
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        full.activate(pinned_worker, "d-sec-pinned-cron").await,
        Err(Error::Invalid(_))
    ));

    let cron_worker = "w-cron-owner";
    let cron_actor_id = "eu_ownercheckactor";
    let cron_dep = Deployment {
        worker_id: cron_worker.into(),
        state: deploy::State::Live as i32,
        owner: "tenant-b".into(),
        settings: prost::Message::encode_to_vec(&deploy::Settings {
            crons: vec!["* * * * *".into()],
            cron_region: "eu".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let unscheduled_ownerless = Deployment {
        worker_id: cron_worker.into(),
        state: deploy::State::Live as i32,
        owner: String::new(),
        settings: prost::Message::encode_to_vec(&deploy::Settings::default()),
        ..Default::default()
    };
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![
            (
                deploy::deployment_key("d-cron-owner").unwrap(),
                Some(prost::Message::encode_to_vec(&cron_dep)),
            ),
            (
                deploy::deployment_key("d-cron-stop").unwrap(),
                Some(prost::Message::encode_to_vec(&unscheduled_ownerless)),
            ),
            (
                deploy::cron_key(cron_worker).unwrap(),
                Some(cron_actor_id.as_bytes().to_vec()),
            ),
            (
                deploy::cron_owner_key(cron_actor_id).unwrap(),
                Some(b"tenant-a".to_vec()),
            ),
        ],
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        full.activate(cron_worker, "d-cron-owner").await,
        Err(Error::Invalid(_))
    ));
    // An ownerless, unscheduled deployment can still activate to stop schedules.
    full.activate(cron_worker, "d-cron-stop").await.unwrap();
    trace.push("activation preconditions enforced".into());

    // Deleting a Worker removes its secret bundles so a new owner can publish version 1.
    let sec_worker = "w-del-sec";
    let sec_key = deploy::secrets_key(sec_worker, 1).unwrap();
    let old_bundle = deploy::WorkerSecretsBundle {
        tenant_id: "tenant-a".into(),
        worker_id: sec_worker.into(),
        version: 1,
        ciphertext: vec![1, 2, 3],
        wrapped_deks: std::collections::BTreeMap::from([("eu".into(), vec![4, 5, 6])]),
        kek_refs: std::collections::BTreeMap::from([("eu".into(), "sim://eu/k1".into())]),
        home_region: "eu".into(),
        pinned: true,
        created_at_ms: 1,
    };
    api.commit(
        bedrock_lib::datasets::capabilities::QUICKSILVER,
        qs_ns,
        vec![(
            sec_key.clone(),
            Some(prost::Message::encode_to_vec(&old_bundle)),
        )],
        None,
    )
    .await
    .unwrap();
    let deleted_rev = full.delete_worker(sec_worker).await.unwrap();
    let after_delete = client
        .get(
            bedrock_lib::datasets::capabilities::QUICKSILVER,
            bedrock_lib::datasets::capabilities::QUICKSILVER,
            qs_ns,
            &sec_key,
            deleted_rev,
        )
        .await
        .unwrap();
    assert!(
        after_delete.value.is_none(),
        "delete_worker must remove worker secret bundles"
    );
    let new_owner_bundle = deploy::WorkerSecretsBundle {
        tenant_id: "tenant-b".into(),
        ..old_bundle
    };
    let repub_rev = api
        .commit(
            bedrock_lib::datasets::capabilities::QUICKSILVER,
            qs_ns,
            vec![(
                sec_key.clone(),
                Some(prost::Message::encode_to_vec(&new_owner_bundle)),
            )],
            Some(deleted_rev),
        )
        .await
        .unwrap();
    let repub_found = client
        .get(
            bedrock_lib::datasets::capabilities::QUICKSILVER,
            bedrock_lib::datasets::capabilities::QUICKSILVER,
            qs_ns,
            &sec_key,
            repub_rev,
        )
        .await
        .unwrap();
    let decoded = <deploy::WorkerSecretsBundle as prost::Message>::decode(
        repub_found.value.unwrap().as_slice(),
    )
    .unwrap();
    assert_eq!(decoded.tenant_id, "tenant-b");
    trace.push("delete_worker cleared secret bundles".into());
    trace.push(started_first(&client, &full, compute).await);
    trace
}

/// #303, with `a` active.
async fn started_first(client: &Client, full: &Deployer, compute: NodeHandle) -> String {
    let active = async |worker: &str, revision: u64, expected: &str| {
        let active = ok(|| deploy::active(client, worker, revision)).await;
        assert_eq!(active.as_deref(), Some(expected));
    };
    let mut broken = files("broken");
    broken[0] = File::new(
        None,
        "application/javascript",
        Bytes::from_static(b"throw new Error('boom');"),
    );
    // The deploy, its rerun, and an activation such as a rollback's.
    for _ in 0..2 {
        match full.deploy(request("broken", &broken, false)).await {
            Err(Error::Invalid(reason)) => assert!(reason.ends_with("cannot start: boom")),
            other => panic!("a deployment that cannot start: {other:?}"),
        }
    }
    assert!(matches!(
        full.activate(WORKER, "broken").await,
        Err(Error::Invalid(_))
    ));
    // It is live, and so deleted like any other: the active one would be refused.
    assert!(retained(client, "broken", &broken).await.is_some());
    full.delete(WORKER, "broken", &broken).await.unwrap();

    // Deleted between its start and the activation's commit.
    let race: Race = (
        1,
        Box::pin(async {
            let (other, _) = deployer(usize::MAX, false);
            other.delete(WORKER, "m", &files("m")).await.unwrap();
        }),
    );
    let (racing, _) = deployer_with(usize::MAX, false, false, Some(race));
    assert!(matches!(
        racing.activate(WORKER, "m").await,
        Err(Error::Invalid(_))
    ));

    // Without a Compute host nobody can tell, now or once the relays have dropped it.
    Handle::current().kill(compute.id());
    for _ in 0..2 {
        match full.activate(WORKER, "k1").await {
            Err(Error::Unavailable(_)) => {}
            other => panic!("an activation without a Compute host: {other:?}"),
        }
        tokio::time::sleep(2 * GRACE).await;
    }
    // Assets need none.
    let site = files("site").split_off(1);
    let mut assets = request("site", &site, false);
    assets.record.worker_id = "w2".into();
    let revision = full.deploy(assets).await.unwrap();
    active("w2", revision, "site").await;
    // Nothing above replaced the active deployment.
    active(WORKER, revision, "a").await;

    Handle::current().restart(compute.id());
    eventually("a rollback once a host is back", || {
        full.activate(WORKER, "k1")
    })
    .await;
    "started before activation".into()
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread, with room for the scenario's futures, resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || harness::run(seed, Box::pin(scenario())))
        .unwrap()
        .join()
        .unwrap_or_else(|failure| {
            eprintln!(
                "Replay: BEDROCK_DEPLOY_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test deploy -- --nocapture"
            );
            std::panic::resume_unwind(failure)
        })
}

#[test]
fn killed_deploys_converge_and_rollbacks_need_no_s3_per_seed() {
    let seeds = std::env::var("BEDROCK_DEPLOY_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("deploy seed {seed}: {first:?}");
    }
}

/// The bytes of a file made from bytes, whose source answers at once.
fn bytes_of(file: &File) -> Bytes {
    futures_util::FutureExt::now_or_never(bedrock_lib::cdn::collect((file.source)()))
        .expect("an in-memory source")
        .unwrap()
}
