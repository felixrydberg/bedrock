//! #100 / B-52: deploys end to end on real processes in two regions. Cells `eu-1a` and `us-1a` each run two region
//! relays, three cell relays, three machines of `bedrock-quicksilver` and `bedrock-cdn`, a cell Gateway and a Compute
//! host running Workers in a real workerd. The deploy control plane ([`Deployer`]) runs in the harness, homed in
//! `eu-1a`, and waits for every deployment to be ready in both cells through the other region's Gateway (#93 / B-45).
//! In turn, the run:
//!
//! 1. deploys an assets-only site, a Worker-only API and a Worker with assets (decision 17), and both Gateways serve
//!    each: assets and fallbacks are served from cold while Compute refuses connections, and no Gateway dials it; then
//!    misses and `worker_first` routes, also one that names an asset, run the Worker's code in workerd;
//! 2. activates a second deployment and rolls back to the first, each switching assets and Worker in both regions,
//!    then deletes the second: its record, path rows and ref keys are gone in both cells, and the active one cannot be
//!    deleted; then deploys a Worker that throws at startup and one with a date workerd does not support yet: both are
//!    refused with workerd's own error, and the first deployment answers every request (#303);
//! 3. kills the control plane after a seeded commit of a deploy (the commit lands, its caller never hears back): once
//!    every landed commit is readable in both cells, the deployment that was active still is, and answers every request;
//!    the rerun converges and is served;
//! 4. kills a cell relay in each cell and a region relay between a deploy's CDN bulks: that deploy itself completes,
//!    without a rerun, and is served in both regions with the relays still down. How soon the cells follow again is
//!    bounded only by `LIVENESS_BOUND`;
//! 5. kills, in each cell, the Quicksilver node asked first for the active deployment: served deployments answer every
//!    request, with no retry, until well after the cell dropped the node, and one activated afterwards is served in both
//!    regions from the other Quicksilver nodes and the CDN. One of three nodes dies, so this shows failover between
//!    holders, not the loss of the service.
//!
//! Not deterministic, as the other real-binary runs: a failure names its seed and keeps its logs.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock_lib::cdn::{self, Bulks, Changes, Error, File, Origin, Publisher, S3, WriteApi};
use bedrock_lib::client::Location;
use bedrock_lib::datasets::capabilities::{CDN, QUICKSILVER};
use bedrock_lib::deploy::{self, ASSETS, Deploy, Deployer, Deployment, Missing, Settings, Wait};
use bedrock_lib::placement;
use bedrock_lib::replication::pb;
use bedrock_lib::s3::S3Config;
use bedrock_sim::history::Violation;
use hyper::body::Bytes;
use prost::Message;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::sync::{Notify, oneshot};

use super::cdn::{Side, US, back, metric};
use super::proxy::Mode;
use super::{
    Attempt, CELL, Cluster, DEPLOYMENTS_DOMAIN, GRACE_MS, Kind, Node, Outcome, Run, TOKEN, broke,
    eventually, run_with, submit, supervisor, waiting, workerd,
};

const EU_LAYOUT: [(Kind, &str, usize); 6] = [
    (Kind::Region, "region-eu", 2),
    (Kind::Relay, "relay-eu", 3),
    (Kind::Quicksilver, "quicksilver-eu", 3),
    (Kind::Cdn, "cdn-eu", 3),
    (Kind::Gateway, "gateway-eu", 1),
    (Kind::Compute, "compute-eu", 1),
];
const US_LAYOUT: [(Kind, &str, usize); 6] = [
    (Kind::Region, "region-us", 2),
    (Kind::Relay, "relay-us", 3),
    (Kind::Quicksilver, "quicksilver-us", 3),
    (Kind::Cdn, "cdn-us", 3),
    (Kind::Gateway, "gateway-us", 1),
    (Kind::Compute, "compute-us", 1),
];
/// Small, so a deploy's ref keys and path rows take several CDN bulks and a relay can die between them; its finalize
/// still fits one.
const BULK_MAX_BYTES: usize = 256;
/// A public request's bound: a Worker's first request starts its workerd.
const PUBLIC_TIMEOUT: Duration = Duration::from_secs(60);
/// The bound of a request to a deployment already served, also while a node it would ask is down.
const SERVING_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a deploy may take to reach its pause.
const PAUSE_TIMEOUT: Duration = Duration::from_secs(300);

pub async fn run(options: super::Options) -> Result<Outcome, Violation> {
    if workerd().is_none() {
        return Err(broke(
            "Workerd",
            "no workerd binary: set BEDROCK_WORKERD or put workerd on PATH".into(),
        ));
    }
    let cluster = Cluster::cells(options, &[(CELL, &EU_LAYOUT), (US, &US_LAYOUT)]).await;
    run_with(cluster, &[], drive).await
}

fn location(cell: &str) -> Location {
    let region = super::region_of(cell);
    Location {
        region: region.into(),
        dc: if region == "eu" { "arn1" } else { "iad1" }.into(),
        cell: cell.into(),
    }
}

/// A Worker bundle answering every request with its deployment ID and the path.
fn bundle(id: &str) -> File {
    File::new(
        None,
        "application/javascript",
        Bytes::from(format!(
            "export default {{ async fetch(request) {{ return new Response(\"{id} \" + new URL(request.url).pathname); }} }};\n"
        )),
    )
}

/// An asset of deployment `id`, its body `"{id} {path}"`.
fn asset(id: &str, path: &str) -> File {
    File::new(
        Some(path.into()),
        "text/plain",
        Bytes::from(format!("{id} {path}")),
    )
}

fn asset_body(id: &str, path: &str) -> Bytes {
    bytes_of(&asset(id, path))
}

/// The three shapes (decision 17).
fn site(id: &str) -> Vec<File> {
    vec![asset(id, "index.html"), asset(id, "app.css")]
}

fn api(id: &str) -> Vec<File> {
    vec![bundle(id)]
}

fn app(id: &str) -> Vec<File> {
    vec![
        bundle(id),
        asset(id, "index.html"),
        asset(id, "app.js"),
        asset(id, "style.css"),
        asset(id, "img/logo.svg"),
        // Hidden by the `worker_first` route.
        asset(id, "api/x"),
    ]
}

/// A public request and the body that answers it: Worker, method, path, body.
type Check = (&'static str, &'static str, &'static str, Bytes);

/// `id`'s assets for `app`, and its Worker on the `worker_first` route that also names an asset.
fn app_checks(id: &str) -> [Check; 3] {
    [
        ("app", "GET", "/", asset_body(id, "index.html")),
        ("app", "GET", "/app.js", asset_body(id, "app.js")),
        ("app", "GET", "/api/x", format!("{id} /api/x").into()),
    ]
}

const OWNER: &str = "tenant";

fn record(worker: &str) -> Deployment {
    let (missing, worker_first, fallback) = match worker {
        "site" => (Missing::Fallback, vec![], "index.html"),
        "api" => (Missing::Worker, vec![], ""),
        _ => (Missing::Worker, vec!["/api/*".to_owned()], ""),
    };
    Deployment {
        worker_id: worker.into(),
        owner: OWNER.into(),
        worker_first,
        missing: missing as i32,
        fallback: fallback.into(),
        ..Default::default()
    }
}

/// The write API, recording landed commits. With `at`, the commit it selects lands, then its caller hears nothing until
/// `resume` is notified; `pause` is told.
struct Counting {
    api: Arc<dyn Bulks>,
    /// The dataset and revision of every landed commit.
    landed: std::sync::Mutex<Vec<(String, u64)>>,
    /// Pauses after this commit (from 1), or, with `0`, after the first CDN bulk.
    at: Option<usize>,
    pause: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    resume: Notify,
}

impl Counting {
    /// The revisions landed in `dataset`.
    fn revisions(&self, dataset: &str) -> Vec<u64> {
        let landed = self.landed.lock().unwrap();
        let of = landed.iter().filter(|(d, _)| d == dataset);
        of.map(|(_, revision)| *revision).collect()
    }
}

#[async_trait::async_trait]
impl Bulks for Counting {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, Error> {
        let revision = self
            .api
            .commit(dataset, namespace, changes, expected)
            .await?;
        let landed = {
            let mut landed = self.landed.lock().unwrap();
            landed.push((dataset.into(), revision));
            landed.len()
        };
        let paused = match self.at {
            Some(0) => dataset == CDN,
            Some(at) => landed == at,
            None => false,
        };
        let pause = if paused {
            self.pause.lock().unwrap().take()
        } else {
            None
        };
        if let Some(pause) = pause {
            let _ = pause.send(());
            self.resume.notified().await;
        }
        Ok(revision)
    }
}

/// What every step shares.
struct Deploys<'a> {
    run: &'a Run,
    sides: [Side; 2],
    origin: Arc<dyn Origin>,
    api: Arc<dyn Bulks>,
    gateways: Vec<&'a Arc<Node>>,
}

impl Deploys<'_> {
    fn deployer(&self, bulks: Arc<dyn Bulks>) -> Deployer {
        Deployer {
            client: self.sides[0].fresh().with_home(location(CELL)),
            publisher: Publisher {
                origin: self.origin.clone(),
                bulks,
                bulk_max_bytes: BULK_MAX_BYTES,
            },
        }
    }

    fn counting(&self, at: Option<usize>) -> (Arc<Counting>, oneshot::Receiver<()>) {
        let (pause, paused) = oneshot::channel();
        let counting = Arc::new(Counting {
            api: self.api.clone(),
            landed: std::sync::Mutex::default(),
            at,
            pause: std::sync::Mutex::new(Some(pause)),
            resume: Notify::new(),
        });
        (counting, paused)
    }

    /// Claims `worker`, then deploys and activates `id` of it once, waiting until it is ready in both cells.
    async fn deploy(
        &self,
        deployer: &Deployer,
        worker: &str,
        id: &str,
        files: &[File],
    ) -> Result<(), Violation> {
        // Not with `deployer`, which may count its commits.
        (self.deployer(self.api.clone()).claim(OWNER, worker).await)
            .map_err(|e| broke("Claimed", format!("{worker}: {e}")))?;
        let revision = deployer
            .deploy(request(worker, id, files))
            .await
            .map_err(|e| broke("Deployed", format!("{id}: {e}")))?;
        self.run.record(format!("{id} deployed at {revision}"));
        Ok(())
    }

    /// Waits until both Gateways answer every check.
    async fn served(&self, checks: &[Check]) -> Result<(), Violation> {
        for gateway in &self.gateways {
            for check in checks {
                eventually(self.run, async || {
                    answers(gateway, check, PUBLIC_TIMEOUT)
                        .await
                        .map_err(Attempt::Waiting)
                })
                .await?;
            }
        }
        Ok(())
    }

    /// Both Gateways answer every check the first time, within [`SERVING_TIMEOUT`].
    async fn keeps_serving(&self, checks: &[Check]) -> Result<(), Violation> {
        for gateway in &self.gateways {
            for check in checks {
                answers(gateway, check, SERVING_TIMEOUT).await?;
            }
        }
        Ok(())
    }
}

/// One request to `gateway`: anything but a 200 with the check's body breaks `Served`.
async fn answers(gateway: &Node, check: &Check, timeout: Duration) -> Result<(), Violation> {
    let (worker, method, path, body) = check;
    let got = tokio::time::timeout(timeout, public(gateway, method, worker, path))
        .await
        .ok()
        .flatten();
    if got.as_ref().is_some_and(|(s, b)| *s == 200 && b == body) {
        return Ok(());
    }
    Err(broke(
        "Served",
        format!(
            "{} {method} {worker}{path}: {got:?}, want {body:?}",
            gateway.name
        ),
    ))
}

/// Waits for the deploy `task` to pause, failing `invariant` when it ends first or never pauses.
async fn pause<T: std::fmt::Debug>(
    paused: oneshot::Receiver<()>,
    task: &mut tokio::task::JoinHandle<T>,
    invariant: &'static str,
) -> Result<(), Violation> {
    tokio::select! {
        got = tokio::time::timeout(PAUSE_TIMEOUT, paused) => match got {
            Ok(Ok(())) => Ok(()),
            _ => Err(broke(invariant, "the deploy never paused".into())),
        },
        ended = task => Err(broke(invariant, format!("the deploy ended before its pause: {ended:?}"))),
    }
}

fn request<'a>(worker: &str, id: &'a str, files: &'a [File]) -> Deploy<'a> {
    Deploy {
        deployment_id: id,
        record: record(worker),
        files,
        wait: Some(Wait {
            cells: vec![location(CELL), location(US)],
            threshold: 2,
            timeout: Duration::from_secs(120),
        }),
        activate: true,
    }
}

/// One public request to `gateway` for Worker `worker`'s subdomain; `None` when there is no answer.
async fn public(gateway: &Node, method: &str, worker: &str, path: &str) -> Option<(u16, Bytes)> {
    use http_body_util::{BodyExt, Full};
    let stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{}", gateway.write))
        .await
        .ok()?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .ok()?;
    tokio::spawn(connection);
    let request = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", format!("{worker}.{DEPLOYMENTS_DOMAIN}"))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let response = sender.send_request(request).await.ok()?;
    let status = response.status().as_u16();
    Some((
        status,
        response.into_body().collect().await.ok()?.to_bytes(),
    ))
}

/// Lists each cell's Gateway in Quicksilver, as an operator does, so callers reach the other region (#89 / B-57).
async fn list_gateways(run: &Run) -> Result<(), Violation> {
    let cluster = &run.cluster;
    let stream = ("quicksilver".to_owned(), "infrastructure".to_owned());
    for gateway in cluster.of(Kind::Gateway) {
        let at = location(gateway.cell);
        let record = pb::Gateways {
            members: vec![pb::Member {
                node_id: gateway.name.clone(),
                service: "gateway".into(),
                region: at.region.clone(),
                dc: at.dc.clone(),
                cell: gateway.cell.into(),
                address: gateway.address(),
                ..Default::default()
            }],
        }
        .encode_to_vec();
        let key = bedrock_lib::client::gateways_key(&at.region, &at.dc);
        eventually(run, async || {
            match submit(
                &cluster.tls,
                &cluster.write_address(),
                &stream,
                &format!("gateways-{}", gateway.name),
                &key,
                Some(&record),
            )
            .await
            {
                Some(_) => Ok(()),
                None => Err(waiting(
                    "Listed",
                    format!("{} not listed yet", gateway.name),
                )),
            }
        })
        .await?;
    }
    Ok(())
}

async fn drive(run: &Arc<Run>) -> Result<Outcome, Violation> {
    tokio::spawn(supervisor(run.clone()));
    let cluster = &run.cluster;
    let sides = [Side::new(cluster, CELL).await, Side::new(cluster, US).await];
    let s3 = S3Config {
        endpoint: cluster.options.s3.clone(),
        bucket: cluster.bucket.clone(),
        region: "us-east-1".into(),
        access_key_id: "local".into(),
        secret_access_key: "local".into(),
        max_attempts: 3,
        attempt_timeout_ms: 30_000,
    };
    let d = Deploys {
        run,
        sides,
        origin: Arc::new(S3::new(bedrock_lib::s3::object_store(&s3).unwrap(), None)),
        api: Arc::new(WriteApi {
            addresses: vec![cluster.write_address()],
            token: TOKEN.into(),
            tls: Some(cluster.tls.clone()),
        }),
        gateways: cluster.of(Kind::Gateway).collect(),
    };
    for side in &d.sides {
        eventually(run, async || side.placed().await).await?;
    }
    for node in cluster.of(Kind::Gateway).chain(cluster.of(Kind::Compute)) {
        back(run, node).await?;
    }
    list_gateways(run).await?;
    let full = d.deployer(d.api.clone());
    let mut deployed = 0;
    let mut kills = 0;

    // 1. Three shapes, served in both regions; assets never reach compute.
    let (site1, api1, app1) = (site("site-1"), api("api-1"), app("app-1"));
    // The services may still be starting; from here on a deploy succeeds the first time.
    eventually(run, async || {
        let deploy = d.deploy(&full, "site", "site-1", &site1);
        deploy.await.map_err(Attempt::Waiting)
    })
    .await?;
    d.deploy(&full, "api", "api-1", &api1).await?;
    d.deploy(&full, "app", "app-1", &app1).await?;
    deployed += 3;
    let computes: Vec<_> = cluster.of(Kind::Compute).collect();
    let dialed = || {
        computes
            .iter()
            .map(|c| c.proxy.refused())
            .collect::<Vec<_>>()
    };
    for compute in &computes {
        compute.proxy.set(Mode::Refuse);
    }
    // Every Gateway knows its Compute host and dials it for a Worker, so the count below can catch an asset that does.
    eventually(run, async || {
        for gateway in &d.gateways {
            tokio::time::timeout(PUBLIC_TIMEOUT, public(gateway, "GET", "api", "/"))
                .await
                .ok();
        }
        if dialed().contains(&0) {
            return Err(waiting(
                "AssetsWithoutCompute",
                format!("Worker requests dialed {:?} times", dialed()),
            ));
        }
        Ok(())
    })
    .await?;
    let before = dialed();
    // The first request of each asset, then its cached answer.
    let assets = [
        ("site", "GET", "/", asset_body("site-1", "index.html")),
        ("site", "GET", "/app.css", asset_body("site-1", "app.css")),
        // A miss serves the fallback page.
        (
            "site",
            "GET",
            "/missing",
            asset_body("site-1", "index.html"),
        ),
        ("app", "GET", "/", asset_body("app-1", "index.html")),
        ("app", "GET", "/app.js", asset_body("app-1", "app.js")),
    ];
    d.served(&assets).await?;
    d.keeps_serving(&assets).await?;
    let after = dialed();
    if after != before {
        return Err(broke(
            "AssetsWithoutCompute",
            format!("asset requests took the dials of Compute from {before:?} to {after:?}"),
        ));
    }
    for compute in &computes {
        compute.proxy.set(Mode::Open);
    }
    let api_check = ("api", "GET", "/", Bytes::from("api-1 /"));
    d.served(&[
        ("app", "GET", "/missing", "app-1 /missing".into()),
        ("app", "POST", "/app.js", "app-1 /app.js".into()),
        ("api", "GET", "/anything", "api-1 /anything".into()),
        api_check.clone(),
    ])
    .await?;
    d.served(&app_checks("app-1")).await?;
    run.record("three shapes served in both regions, assets without compute".into());

    // 2. Activate a second deployment, roll back, delete the second.
    let app2 = app("app-2");
    let measured = d.counting(None).0;
    d.deploy(&d.deployer(measured.clone()), "app", "app-2", &app2)
        .await?;
    deployed += 1;
    let bulks = measured.revisions(CDN).len();
    let total = bulks + measured.revisions(QUICKSILVER).len();
    run.record(format!(
        "app-2 took {total} commits, {bulks} of them CDN bulks"
    ));
    if bulks < 2 {
        return Err(broke("Bulks", format!("app-2 took {bulks} CDN bulks")));
    }
    d.served(&app_checks("app-2")).await?;
    let (_, claim) =
        (full.claim(OWNER, "app").await).map_err(|e| broke("RolledBack", e.to_string()))?;
    let rolled_back = full
        .activate("app", "app-1", &claim.activation)
        .await
        .map_err(|e| broke("RolledBack", e.to_string()))?;
    d.served(&app_checks("app-1")).await?;
    run.record(format!("rolled back to app-1 at {rolled_back}"));
    let released = full
        .delete("app", "app-2", &app2)
        .await
        .map_err(|e| broke("Deleted", e.to_string()))?;
    for side in &d.sides {
        eventually(run, async || {
            // `app-2` was live before the rollback, and its delete is the next commit, so none from there on is deleted.
            if deploy::get(&side.client, "app-2", rolled_back + 1)
                .await
                .map_err(|e| waiting("Deleted", e.to_string()))?
                .is_some()
            {
                return Err(waiting(
                    "Deleted",
                    format!("{}: app-2 still live", side.cell),
                ));
            }
            for file in &app2 {
                let key = cdn::ref_key(&file.sha256, "app-2").unwrap();
                let found = side
                    .client
                    .get(CDN, CDN, ASSETS, &key, released)
                    .await
                    .map_err(|e| waiting("Deleted", e.to_string()))?;
                if found.value.is_some() {
                    return Err(Attempt::Broke(broke(
                        "Deleted",
                        format!("{}: app-2 still retains a file at {released}", side.cell),
                    )));
                }
                if let Some(path) = &file.path {
                    let row = cdn::get_path(&side.client, ASSETS, "app-2", path, released)
                        .await
                        .map_err(|e| waiting("Deleted", e.to_string()))?;
                    if row.is_some() {
                        return Err(Attempt::Broke(broke(
                            "Deleted",
                            format!("{}: app-2 still has {path} at {released}", side.cell),
                        )));
                    }
                }
            }
            Ok(())
        })
        .await?;
    }
    if !matches!(
        full.delete("app", "app-1", &app1).await,
        Err(Error::Invalid(_))
    ) {
        return Err(broke("Deleted", "the active app-1 was deleted".into()));
    }
    d.served(&app_checks("app-1")).await?;
    run.record(format!("app-2 deleted at {released}; app-1 kept"));

    let throws = "throw new Error('boom at startup'); export default {};";
    for (id, code, date, reason) in [
        ("app-throws", throws, "", "boom at startup"),
        (
            "app-future",
            "export default {};",
            "2099-01-01",
            "newest date supported",
        ),
    ] {
        let files = [File::new(None, "application/javascript", Bytes::from(code))];
        let mut deploy = request("app", id, &files);
        deploy.record.settings = Settings {
            compatibility_date: date.into(),
            ..Default::default()
        }
        .encode_to_vec();
        match full.deploy(deploy).await {
            Err(Error::Invalid(error)) if error.contains(reason) => {
                run.record(format!("{id} refused: {error}"));
            }
            other => return Err(broke("StartedFirst", format!("{id}: {other:?}"))),
        }
        d.keeps_serving(&app_checks("app-1")).await?;
    }

    // 3. The control plane killed after a seeded commit, before the activation's, then rerun.
    if total < 2 {
        return Err(broke("Killed", format!("a deploy took {total} commits")));
    }
    let kill_at = StdRng::seed_from_u64(cluster.options.seed).gen_range(1..total);
    let app3 = app("app-3");
    let (counting, paused) = d.counting(Some(kill_at));
    let mut killed = {
        let (deployer, files) = (d.deployer(counting.clone()), app3.clone());
        tokio::spawn(async move { deployer.deploy(request("app", "app-3", &files)).await })
    };
    pause(paused, &mut killed, "Killed").await?;
    killed.abort();
    if !killed.await.is_err_and(|e| e.is_cancelled()) {
        return Err(broke(
            "Killed",
            "the deploy finished before its kill".into(),
        ));
    }
    kills += 1;
    // Nothing commits until the rerun, so what each cell reads at the last landed revisions stays.
    let last = |dataset| counting.revisions(dataset).last().copied();
    let records = last(QUICKSILVER).ok_or_else(|| broke("Killed", "no record landed".into()))?;
    // The claim is the first record commit and the finalize the second. After it `app-3` is live, but not active.
    let finalized = counting.revisions(QUICKSILVER).len() >= 2;
    for side in &d.sides {
        eventually(run, async || {
            let unread = |status| waiting("Killed", format!("{}: {status}", side.cell));
            let active = deploy::active(&side.client, "app", records)
                .await
                .map_err(unread)?;
            let live = deploy::get(&side.client, "app-3", records)
                .await
                .map_err(unread)?;
            if active.as_deref() != Some("app-1") || live.is_some() != finalized {
                return Err(Attempt::Broke(broke(
                    "Killed",
                    format!("{}: {active:?} active, app-3 {live:?}", side.cell),
                )));
            }
            if let Some(rows) = last(CDN) {
                let key = cdn::ref_key(&app3[0].sha256, "app-3").unwrap();
                side.client
                    .get(CDN, CDN, ASSETS, &key, rows)
                    .await
                    .map_err(unread)?;
            }
            Ok(())
        })
        .await?;
    }
    d.keeps_serving(&app_checks("app-1")).await?;
    d.deploy(&full, "app", "app-3", &app3).await?;
    deployed += 1;
    d.served(&app_checks("app-3")).await?;
    run.record(format!(
        "control plane killed after commit {kill_at} of {total}, finalized: {finalized}; the rerun converged"
    ));

    // 4. Relays killed between a deploy's CDN bulks.
    let app4 = app("app-4");
    let (counting, paused) = d.counting(Some(0));
    let mut deploying = {
        let (deployer, files) = (d.deployer(counting.clone()), app4.clone());
        tokio::spawn(async move { deployer.deploy(request("app", "app-4", &files)).await })
    };
    pause(paused, &mut deploying, "RelayKilled").await?;
    let relays = [
        run.node("relay-eu-1"),
        run.node("relay-us-1"),
        run.node("region-eu-1"),
    ];
    for relay in relays {
        cluster.kill(relay);
        kills += 1;
    }
    counting.resume.notify_one();
    // Its own retries and readiness wait outlast the relays' failover: a rerun would hide a deploy that does not.
    deploying
        .await
        .map_err(|e| broke("RelayKilled", e.to_string()))?
        .map_err(|e| broke("RelayKilled", format!("app-4: {e}")))?;
    deployed += 1;
    let bulks = counting.revisions(CDN).len();
    if bulks < 2 {
        return Err(broke(
            "RelayKilled",
            format!("app-4 committed {bulks} CDN bulks around the kill"),
        ));
    }
    d.served(&app_checks("app-4")).await?;
    for relay in relays {
        cluster.start(relay);
        back(run, relay).await?;
    }
    run.record(format!(
        "relays killed after app-4's first of {bulks} CDN bulks"
    ));

    // 5. The Quicksilver node asked first for the active deployment killed in each cell.
    let active = deploy::active_key("app").unwrap();
    let hash = placement::hash_of(QUICKSILVER, deploy::NAMESPACE, &active);
    let mut quicksilver = Vec::new();
    for side in &d.sides {
        let table = side
            .fresh()
            .routes(QUICKSILVER, None)
            .await
            .map_err(|e| broke("Placed", format!("{}: {e}", side.cell)))?;
        let owners = table
            .directories
            .get(QUICKSILVER)
            .map(|directory| placement::owners(directory, hash))
            .unwrap_or_default();
        let first = owners
            .first()
            .ok_or_else(|| broke("Placed", format!("{}: no Quicksilver owner", side.cell)))?;
        quicksilver.push(run.node(&first.node));
    }
    let failed = async |gateway| -> Result<f64, Violation> {
        let calls = "bedrock_transport_calls_total";
        Ok(metric(&[gateway], calls, &["outcome=\"Error\""]).await?
            + metric(&[gateway], calls, &["outcome=\"Timeout\""]).await?)
    };
    let mut before = Vec::new();
    for gateway in &d.gateways {
        before.push(failed(gateway).await?);
    }
    for node in &quicksilver {
        cluster.kill(node);
        kills += 1;
    }
    let mut live = app_checks("app-4").to_vec();
    live.extend([assets[1].clone(), api_check]);
    let dropped = Instant::now() + 2 * Duration::from_millis(GRACE_MS);
    let mut rounds = 0;
    while Instant::now() < dropped {
        d.keeps_serving(&live).await?;
        rounds += 1;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // A Gateway none of whose calls failed never asked the dead node, so the rounds above showed no failover.
    for (gateway, before) in d.gateways.iter().zip(before) {
        if failed(gateway).await? <= before {
            return Err(broke(
                "QuicksilverKilled",
                format!("{} made no call that failed", gateway.name),
            ));
        }
    }
    let app5 = app("app-5");
    d.deploy(&full, "app", "app-5", &app5).await?;
    deployed += 1;
    d.served(&app_checks("app-5")).await?;
    for node in quicksilver {
        cluster.start(node);
        back(run, node).await?;
    }
    run.record(format!(
        "{rounds} rounds and app-5 served with a Quicksilver node down in each cell"
    ));

    if let Some(violation) = run.failure.lock().unwrap().clone() {
        return Err(violation);
    }
    Ok(Outcome {
        acknowledged: deployed,
        kills,
    })
}

/// The bytes of a file made from bytes, whose source answers at once.
fn bytes_of(file: &File) -> Bytes {
    futures_util::FutureExt::now_or_never(bedrock_lib::cdn::collect((file.source)()))
        .expect("an in-memory source")
        .unwrap()
}
