//! #100 / B-52: deploys end to end on real processes in two regions. Cells `eu-1a` and `us-1a` each run two region
//! relays, three cell relays, three machines of `bedrock-quicksilver` and `bedrock-cdn`, a cell Gateway and a Compute
//! host running Workers in a real workerd. The deploy control plane ([`Deployer`]) runs in the harness, homed in
//! `eu-1a`, and waits for every deployment to be ready in both cells through the other region's Gateway (#93 / B-45).
//! In turn, the run:
//!
//! 1. deploys an assets-only site, a Worker-only API and a Worker with assets (decision 17), and both Gateways serve
//!    each: assets and fallbacks never reach compute (the Gateways count exactly those requests as assets and none as
//!    Worker requests), while misses and `worker_first` routes run the Worker's code in workerd;
//! 2. activates a second deployment and rolls back to the first, each switching assets and Worker in both regions,
//!    then deletes the second: its record, path rows and ref keys are gone in both cells, and the active one cannot be
//!    deleted;
//! 3. kills the control plane after a seeded commit of a deploy (the commit lands, its caller never hears back): both
//!    regions keep serving the deployment that was active, and the rerun converges and is served;
//! 4. kills a cell relay in each cell and a region relay between a deploy's CDN bulks: the deploy completes and is
//!    served in both regions;
//! 5. kills `bedrock-quicksilver` on a machine in each cell: served deployments keep answering, and one activated
//!    afterwards is served in both regions from the other Quicksilver nodes and the CDN.
//!
//! Not deterministic, as the other real-binary runs: a failure names its seed and keeps its logs.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes, Error, File, Hash, Origin, Publisher, S3, WriteApi};
use bedrock_lib::client::{Client, Location};
use bedrock_lib::datasets::capabilities::CDN;
use bedrock_lib::deploy::{self, ASSETS, Deploy, Deployer, Deployment, Missing, Wait};
use bedrock_lib::replication::pb;
use bedrock_lib::s3::S3Config;
use bedrock_sim::history::Violation;
use hyper::body::Bytes;
use prost::Message;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::sync::{Notify, oneshot};

use super::cdn::{Attempt, Side, US, back, broke, eventually, metric, named, waiting};
use super::{
    CELL, Cluster, DEPLOYMENTS_DOMAIN, Kind, Node, Outcome, Run, TOKEN, run_with, submit,
    supervisor, workerd,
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
    File {
        path: None,
        content_type: "application/javascript".into(),
        bytes: Bytes::from(format!(
            "export default {{ async fetch(request) {{ return new Response(\"{id} \" + new URL(request.url).pathname); }} }};\n"
        )),
    }
}

/// An asset of deployment `id`, its body `"{id} {path}"`.
fn asset(id: &str, path: &str) -> File {
    File {
        path: Some(path.into()),
        content_type: "text/plain".into(),
        bytes: Bytes::from(format!("{id} {path}")),
    }
}

fn asset_body(id: &str, path: &str) -> Bytes {
    asset(id, path).bytes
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
    ]
}

fn record(worker: &str) -> Deployment {
    let (missing, worker_first, fallback) = match worker {
        "site" => (Missing::Fallback, vec![], "index.html"),
        "api" => (Missing::Worker, vec![], ""),
        _ => (Missing::Worker, vec!["/api/*".to_owned()], ""),
    };
    Deployment {
        worker_id: worker.into(),
        worker_first,
        missing: missing as i32,
        fallback: fallback.into(),
        ..Default::default()
    }
}

/// The write API, counting landed commits. With `pause`, the commit it selects lands, then its caller hears nothing
/// until `resume` is notified: `pause` gets the number of commits landed so far.
struct Counting {
    api: Arc<dyn Bulks>,
    landed: AtomicUsize,
    cdn: AtomicUsize,
    /// Pauses after this commit (from 1), or, with `0`, after the first CDN bulk.
    at: Option<usize>,
    pause: std::sync::Mutex<Option<oneshot::Sender<usize>>>,
    resume: Notify,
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
        let landed = self.landed.fetch_add(1, Ordering::SeqCst) + 1;
        let cdn = if dataset == CDN {
            self.cdn.fetch_add(1, Ordering::SeqCst) + 1
        } else {
            0
        };
        let paused = match self.at {
            Some(0) => cdn == 1,
            Some(at) => landed == at,
            None => false,
        };
        let pause = if paused {
            self.pause.lock().unwrap().take()
        } else {
            None
        };
        if let Some(pause) = pause {
            let _ = pause.send(landed);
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
        let side = &self.sides[0];
        Deployer {
            client: Client::new(
                &Admin::new(),
                side.gateway.clone(),
                side.relays.clone(),
                String::new(),
            )
            .with_home(location(CELL)),
            publisher: Publisher {
                origin: self.origin.clone(),
                bulks,
                bulk_max_bytes: BULK_MAX_BYTES,
            },
        }
    }

    fn counting(&self, at: Option<usize>) -> (Arc<Counting>, oneshot::Receiver<usize>) {
        let (pause, paused) = oneshot::channel();
        let counting = Arc::new(Counting {
            api: self.api.clone(),
            landed: AtomicUsize::new(0),
            cdn: AtomicUsize::new(0),
            at,
            pause: std::sync::Mutex::new(Some(pause)),
            resume: Notify::new(),
        });
        (counting, paused)
    }

    /// Deploys and activates `id` of `worker`, waiting until it is ready in both cells, and retrying while the services
    /// start or recover. A refusal breaks the run.
    async fn deploy(
        &self,
        deployer: &Deployer,
        worker: &str,
        id: &str,
        files: &[File],
    ) -> Result<u64, Violation> {
        let mut revision = 0;
        eventually(self.run, async || {
            match deployer.deploy(request(worker, id, files)).await {
                Ok(at) => {
                    revision = at;
                    Ok(())
                }
                Err(Error::Invalid(why)) => Err(Attempt::Broke(broke(
                    "Deployed",
                    format!("{id} refused: {why}"),
                ))),
                Err(error) => Err(waiting("Deployed", format!("{id}: {error}"))),
            }
        })
        .await?;
        self.run.record(format!("{id} deployed at {revision}"));
        Ok(revision)
    }

    /// Waits until both Gateways answer `method path` for `worker` with `status` and `body`.
    async fn served(
        &self,
        worker: &str,
        method: &str,
        path: &str,
        status: u16,
        body: &[u8],
    ) -> Result<(), Violation> {
        for gateway in &self.gateways {
            eventually(self.run, async || {
                let got = public(gateway, method, worker, path).await;
                match &got {
                    Some((s, b)) if *s == status && b == body => Ok(()),
                    _ => Err(waiting(
                        "Served",
                        format!(
                            "{} {method} {worker}{path}: {got:?}, want {status} {:?}",
                            gateway.name,
                            String::from_utf8_lossy(body)
                        ),
                    )),
                }
            })
            .await?;
        }
        Ok(())
    }

    /// Both Gateways answer `id`'s assets for `worker` and its Worker for `/api/x`.
    async fn serves_app(&self, id: &str) -> Result<(), Violation> {
        self.served("app", "GET", "/", 200, &asset_body(id, "index.html"))
            .await?;
        self.served("app", "GET", "/app.js", 200, &asset_body(id, "app.js"))
            .await?;
        self.served(
            "app",
            "POST",
            "/api/x",
            200,
            format!("{id} /api/x").as_bytes(),
        )
        .await
    }

    /// Every Gateway's request count with `outcome`.
    async fn outcomes(&self, outcome: &str) -> Result<f64, Violation> {
        metric(
            &self.gateways,
            "bedrock_gateway_deployment_requests_total",
            &[&format!("outcome=\"{outcome}\"")],
        )
        .await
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
    let attempt = async {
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
    };
    tokio::time::timeout(PUBLIC_TIMEOUT, attempt)
        .await
        .ok()
        .flatten()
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
        origin: Arc::new(S3(bedrock_lib::s3::object_store(&s3).unwrap())),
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
    d.deploy(&full, "site", "site-1", &site1).await?;
    d.deploy(&full, "api", "api-1", &api1).await?;
    d.deploy(&full, "app", "app-1", &app1).await?;
    deployed += 3;
    let assets = [
        ("site", "/", asset_body("site-1", "index.html")),
        ("site", "/app.css", asset_body("site-1", "app.css")),
        // A miss serves the fallback page.
        ("site", "/missing", asset_body("site-1", "index.html")),
        ("app", "/", asset_body("app-1", "index.html")),
        ("app", "/app.js", asset_body("app-1", "app.js")),
    ];
    let workers = [
        ("app", "GET", "/missing"),
        ("app", "POST", "/api/x"),
        ("api", "GET", "/"),
        ("api", "GET", "/anything"),
    ];
    let id_of = |worker: &str| format!("{worker}-1");
    // Wait until everything is served, so the counted round below has no retries.
    for (worker, path, body) in &assets {
        d.served(worker, "GET", path, 200, body).await?;
    }
    for (worker, method, path) in workers {
        let body = format!("{} {path}", id_of(worker));
        d.served(worker, method, path, 200, body.as_bytes()).await?;
    }
    let others = ["worker", "failed", "unavailable", "not_found"];
    let before_assets = d.outcomes("asset").await?;
    // The warm-up above served assets and Workers, so a scrape that finds none reads the wrong metric.
    if before_assets == 0.0 || d.outcomes("worker").await? == 0.0 {
        return Err(broke(
            "Metrics",
            "the Gateways count no asset or Worker requests".into(),
        ));
    }
    let mut before = Vec::new();
    for outcome in others {
        before.push(d.outcomes(outcome).await?);
    }
    for gateway in &d.gateways {
        for (worker, path, body) in &assets {
            let got = public(gateway, "GET", worker, path).await;
            if got.as_ref().is_none_or(|(s, b)| *s != 200 || b != body) {
                return Err(broke(
                    "Served",
                    format!("{} GET {worker}{path}: {got:?}", gateway.name),
                ));
            }
        }
    }
    let counted = d.outcomes("asset").await? - before_assets;
    let expected = (assets.len() * d.gateways.len()) as f64;
    for (outcome, was) in others.iter().zip(&before) {
        let now = d.outcomes(outcome).await?;
        if now != *was {
            return Err(broke(
                "AssetsWithoutCompute",
                format!("asset requests changed {outcome} from {was} to {now}"),
            ));
        }
    }
    if counted != expected {
        return Err(broke(
            "AssetsWithoutCompute",
            format!("{expected} asset requests counted as {counted} assets"),
        ));
    }
    run.record(format!(
        "three shapes served in both regions, {counted} assets without compute"
    ));

    // 2. Activate a second deployment, roll back, delete the second.
    let app2 = app("app-2");
    let measured = d.counting(None).0;
    d.deploy(&d.deployer(measured.clone()), "app", "app-2", &app2)
        .await?;
    deployed += 1;
    let total = measured.landed.load(Ordering::SeqCst);
    let bulks = measured.cdn.load(Ordering::SeqCst);
    run.record(format!(
        "app-2 took {total} commits, {bulks} of them CDN bulks"
    ));
    if bulks < 2 {
        return Err(broke("Bulks", format!("app-2 took {bulks} CDN bulks")));
    }
    d.serves_app("app-2").await?;
    let rolled_back = full
        .activate("app", "app-1")
        .await
        .map_err(|e| broke("RolledBack", e.to_string()))?;
    d.serves_app("app-1").await?;
    run.record(format!("rolled back to app-1 at {rolled_back}"));
    let released = full
        .delete("app", "app-2", &app2)
        .await
        .map_err(|e| broke("Deleted", e.to_string()))?;
    for side in &d.sides {
        eventually(run, async || {
            if deploy::get(&side.client, "app-2", 0)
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
                let key = cdn::ref_key(&Hash::of(&file.bytes), "app-2").unwrap();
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
    d.serves_app("app-1").await?;
    run.record(format!("app-2 deleted at {released}; app-1 kept"));

    // 3. The control plane killed after a seeded commit, before the finalize, then rerun.
    if total < 2 {
        return Err(broke("Killed", format!("a deploy took {total} commits")));
    }
    let kill_at = StdRng::seed_from_u64(cluster.options.seed).gen_range(1..total);
    let app3 = app("app-3");
    let (counting, paused) = d.counting(Some(kill_at));
    let killed = {
        let (deployer, files) = (d.deployer(counting.clone()), app3.clone());
        tokio::spawn(async move { deployer.deploy(request("app", "app-3", &files)).await })
    };
    paused.await.map_err(|_| {
        broke(
            "Killed",
            format!("the deploy never reached commit {kill_at}"),
        )
    })?;
    killed.abort();
    if !killed.await.is_err_and(|e| e.is_cancelled()) {
        return Err(broke(
            "Killed",
            "the deploy finished before its kill".into(),
        ));
    }
    kills += 1;
    d.serves_app("app-1").await?;
    d.deploy(&full, "app", "app-3", &app3).await?;
    deployed += 1;
    d.serves_app("app-3").await?;
    run.record(format!(
        "control plane killed after commit {kill_at} of {total}; the rerun converged"
    ));

    // 4. Relays killed between a deploy's CDN bulks.
    let app4 = app("app-4");
    let (counting, paused) = d.counting(Some(0));
    let deploying = {
        let (deployer, files) = (d.deployer(counting.clone()), app4.clone());
        tokio::spawn(async move { deployer.deploy(request("app", "app-4", &files)).await })
    };
    paused
        .await
        .map_err(|_| broke("RelayKilled", "the deploy committed no CDN bulk".into()))?;
    let relays = [
        named(run, "relay-eu-1"),
        named(run, "relay-us-1"),
        named(run, "region-eu-1"),
    ];
    for relay in relays {
        cluster.kill(relay);
        kills += 1;
    }
    counting.resume.notify_one();
    let outcome = deploying
        .await
        .map_err(|e| broke("RelayKilled", e.to_string()))?;
    if let Err(error) = outcome {
        run.record(format!(
            "app-4 failed while relays were down ({error}); rerunning"
        ));
        d.deploy(&full, "app", "app-4", &app4).await?;
    }
    deployed += 1;
    let bulks = counting.cdn.load(Ordering::SeqCst);
    if bulks < 2 {
        return Err(broke(
            "RelayKilled",
            format!("app-4 committed {bulks} CDN bulks around the kill"),
        ));
    }
    d.serves_app("app-4").await?;
    for relay in relays {
        cluster.start(relay);
        back(run, relay).await?;
    }
    run.record(format!(
        "relays killed after app-4's first of {bulks} CDN bulks"
    ));

    // 5. Quicksilver killed on a machine of each cell.
    let quicksilver = [
        named(run, "quicksilver-eu-1"),
        named(run, "quicksilver-us-1"),
    ];
    for node in quicksilver {
        cluster.kill(node);
        kills += 1;
    }
    d.serves_app("app-4").await?;
    d.served(
        "site",
        "GET",
        "/app.css",
        200,
        &asset_body("site-1", "app.css"),
    )
    .await?;
    d.served("api", "GET", "/", 200, b"api-1 /").await?;
    let app5 = app("app-5");
    d.deploy(&full, "app", "app-5", &app5).await?;
    deployed += 1;
    d.serves_app("app-5").await?;
    for node in quicksilver {
        cluster.start(node);
        back(run, node).await?;
    }
    run.record("served with a Quicksilver machine down in each cell".into());

    if let Some(violation) = run.failure.lock().unwrap().clone() {
        return Err(violation);
    }
    Ok(Outcome {
        acknowledged: deployed,
        kills,
    })
}
