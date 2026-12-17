//! #84 / B-36: the CDN end to end on real processes in two regions. Cells `eu-1a` and `us-1a` each run two region
//! relays, three cell relays and three machines of `bedrock-quicksilver`, `bedrock-kv` and `bedrock-cdn`; the API runs in
//! `eu-1a`. In turn, the run:
//!
//! 1. publishes a deployment through the B-33 client, waits until each cell reports it ready (#93 / B-45), then reads
//!    every path row and artifact from each region through the B-35 calls (`get_path` at the publish revision,
//!    `get_artifact`) without reading S3, and finds each artifact held, verified, by both of its range's owners in each
//!    cell, as the replica gauge counts;
//! 2. kills a cell relay in each cell and a region relay while a second deployment publishes;
//! 3. kills one L2 holder: the cell reports d1 not ready, reads keep being served from the other holder without S3,
//!    and a new owner restores two verified holders and readiness, copied from a peer without S3 (#91 / B-43); the
//!    holder then rejoins and takes ranges back, and at every check while placement rebalances each artifact is held,
//!    verified, by one of its range's ready or leaving owners;
//! 4. corrupts every copy a holder keeps on disk while it is down: asked directly, it serves each artifact verified,
//!    and each damaged artifact is held verified again;
//! 5. sends many concurrent requests in both regions for an artifact no node has, with S3's replies held until they
//!    all arrived: every caller gets it, they share the fetches, and each cell reads at most two copies' payload from
//!    S3;
//! 6. kills `bedrock-cdn` on a machine: that machine's `bedrock-quicksilver` and `bedrock-kv` stay up and ready;
//! 7. kills `bedrock-quicksilver` and `bedrock-kv` on a machine: that machine's `bedrock-cdn` stays ready and serves.
//!
//! Every scenario reads the nodes' `/metrics` too. Not deterministic, as the
//! other real-binary runs: a failure names its seed and keeps its logs.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::pb::artifact_transfer_client::ArtifactTransferClient;
use bedrock_lib::cdn::pb::retrieval_client::RetrievalClient;
use bedrock_lib::cdn::pb::{FetchRequest, RetrieveRequest};
use bedrock_lib::cdn::{
    Bulks, File, Hash, Origin, Publisher, S3, WriteApi, get_artifact, get_path,
};
use bedrock_lib::client::Client;
use bedrock_lib::placement::{self, State};
use bedrock_lib::s3::S3Config;
use bedrock_lib::transport::tls::{Identity, Tls};
use bedrock_lib::transport::{Class, Peers};
use bedrock_sim::history::Violation;
use hyper::body::Bytes;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::time::sleep;

use super::{
    CELL, Cluster, Kind, LIVENESS_BOUND, Node, Options, Outcome, Run, TOKEN, callers,
    certificate_paths, ready, request, run_with, supervisor,
};

pub(crate) const US: &str = "us-1a";
const NAMESPACE: &str = "deployments";
/// Small, so a deployment takes several bulks and a relay can die between them.
const BULK_MAX_BYTES: usize = 1024;
/// Concurrent cold requests per region.
const COLD_REQUESTS: usize = 32;
/// How long a machine's other processes are watched after one of them is killed.
const WATCH: Duration = Duration::from_secs(10);

const EU_LAYOUT: [(Kind, &str, usize); 5] = [
    (Kind::Region, "region-eu", 2),
    (Kind::Relay, "relay-eu", 3),
    (Kind::Quicksilver, "quicksilver-eu", 3),
    (Kind::Kv, "kv-eu", 3),
    (Kind::Cdn, "cdn-eu", 3),
];
const US_LAYOUT: [(Kind, &str, usize); 5] = [
    (Kind::Region, "region-us", 2),
    (Kind::Relay, "relay-us", 3),
    (Kind::Quicksilver, "quicksilver-us", 3),
    (Kind::Kv, "kv-us", 3),
    (Kind::Cdn, "cdn-us", 3),
];

pub async fn run(options: Options) -> Result<Outcome, Violation> {
    let cluster = Cluster::cells(options, &[(CELL, &EU_LAYOUT), (US, &US_LAYOUT)]).await;
    run_with(cluster, &[], drive).await
}

pub(crate) fn broke(invariant: &'static str, detail: String) -> Violation {
    Violation { invariant, detail }
}

/// Waits until `done` holds, or fails with what it last said. A violation it returns as such ends the wait at once.
pub(crate) async fn eventually(
    run: &Run,
    mut done: impl AsyncFnMut() -> Result<(), Attempt>,
) -> Result<(), Violation> {
    let deadline = Instant::now() + LIVENESS_BOUND;
    loop {
        if let Some(violation) = run.failure.lock().unwrap().clone() {
            return Err(violation);
        }
        match done().await {
            Ok(()) => return Ok(()),
            Err(Attempt::Broke(violation)) => return Err(violation),
            Err(Attempt::Waiting(why)) if Instant::now() >= deadline => return Err(why),
            Err(Attempt::Waiting(_)) => sleep(Duration::from_millis(500)).await,
        }
    }
}

/// Why a check did not pass yet: it may still come true, or it never can.
pub(crate) enum Attempt {
    Waiting(Violation),
    Broke(Violation),
}

pub(crate) fn waiting(invariant: &'static str, detail: String) -> Attempt {
    Attempt::Waiting(broke(invariant, detail))
}

/// One region's view of the CDN, as a Gateway and a CDN peer of its cell see it.
pub(crate) struct Side {
    pub(crate) cell: &'static str,
    relays: Vec<String>,
    /// A Gateway's connections: `Retrieve`, `Reads` and routing tables.
    gateway: Arc<Peers>,
    /// A `cdn` peer's connections: held-only `Fetch` asks.
    probe: Arc<Peers>,
    pub(crate) client: Arc<Client>,
}

impl Side {
    pub(crate) async fn new(cluster: &Cluster, cell: &'static str) -> Side {
        let admin = Admin::new();
        let mut peers = Vec::new();
        for (name, service) in callers(cell) {
            let tls = Tls::start(
                &certificate_paths(&cluster.options.dir, &name),
                Identity {
                    service: service.into(),
                    cell: cell.into(),
                    node_id: name,
                    host: "127.0.0.1".into(),
                },
                &admin,
            )
            .await
            .unwrap();
            peers.push(Arc::new(Peers::new(&admin).with_tls(Some(tls))));
        }
        let probe = peers.pop().unwrap();
        let gateway = peers.pop().unwrap();
        let relays = cluster.addresses_in(Kind::Relay, cell);
        let client = Arc::new(Client::new(
            &admin,
            gateway.clone(),
            relays.clone(),
            String::new(),
        ));
        Side {
            cell,
            relays,
            gateway,
            probe,
            client,
        }
    }

    /// A client with no tables yet: a client keeps a table until told it is stale.
    pub(crate) fn fresh(&self) -> Client {
        Client::new(
            &Admin::new(),
            self.gateway.clone(),
            self.relays.clone(),
            String::new(),
        )
    }

    /// The cell's `cdn` table, fetched afresh.
    async fn table(&self) -> Result<Arc<bedrock_lib::client::Table>, Attempt> {
        self.fresh()
            .routes("cdn", None)
            .await
            .map_err(|status| waiting("Placed", format!("{}: no cdn table: {status}", self.cell)))
    }

    /// Every `cdn` range has two ready owners.
    pub(crate) async fn placed(&self) -> Result<(), Attempt> {
        let table = self.table().await?;
        let directory = table.directories.get("cdn").cloned().unwrap_or_default();
        let settled = directory.keys().next() == Some(&0)
            && directory
                .values()
                .all(|owners| owners.len() == 2 && owners.iter().all(|o| o.state == State::Ready));
        if settled {
            Ok(())
        } else {
            Err(waiting(
                "Placed",
                format!("{}: cdn directory {directory:?}", self.cell),
            ))
        }
    }

    /// The nodes of the cell that answer a held-only ask for `sha256` with its verified bytes. A node that serves other
    /// bytes breaks the run: every copy a node serves must verify.
    async fn holders(&self, cluster: &Cluster, sha256: &Hash) -> Result<Vec<String>, Attempt> {
        let mut held = Vec::new();
        for node in cluster
            .of(Kind::Cdn)
            .filter(|n| n.cell == self.cell && n.running())
        {
            let Ok(channel) = self
                .probe
                .pinned(&node.address(), Class::Bulk, identity(node))
            else {
                continue;
            };
            let request = FetchRequest {
                hash: Bytes::copy_from_slice(&sha256.0),
                held_only: true,
                read: false,
                ..Default::default()
            };
            let fetch = async {
                let mut stream = ArtifactTransferClient::new(channel)
                    .fetch(request)
                    .await?
                    .into_inner();
                let mut body = Vec::new();
                while let Some(chunk) = stream.message().await? {
                    body.extend_from_slice(&chunk.data);
                }
                Ok::<_, tonic::Status>(body)
            };
            if let Ok(Ok(body)) = tokio::time::timeout(Duration::from_secs(10), fetch).await {
                if Hash::of(&body) != *sha256 {
                    return Err(Attempt::Broke(broke(
                        "ServedVerified",
                        format!(
                            "{} served {} bytes that are not {sha256}",
                            node.name,
                            body.len()
                        ),
                    )));
                }
                held.push(node.name.clone());
            }
        }
        held.sort();
        Ok(held)
    }

    /// `sha256` is held, verified, by both of its range's ready owners. Other nodes may hold copies too: retrieval fills
    /// their caches, and a range's former owner keeps its copies until eviction (B-44).
    async fn two_holders(&self, cluster: &Cluster, sha256: &Hash) -> Result<(), Attempt> {
        // Probed before the table is read, so an owner assigned meanwhile must hold the bytes on the next try.
        let held = self.holders(cluster, sha256).await?;
        let table = self.table().await?;
        let directory = table.directories.get("cdn").cloned().unwrap_or_default();
        let owners = placement::owners(&directory, placement::content(&sha256.0));
        let mut owned: Vec<String> = owners.iter().map(|o| o.node.clone()).collect();
        owned.sort();
        let settled = owners.len() == 2 && owners.iter().all(|o| o.state == State::Ready);
        if settled && owned.iter().all(|owner| held.contains(owner)) {
            Ok(())
        } else {
            Err(waiting(
                "TwoVerifiedHolders",
                format!(
                    "{}: {sha256} owned by {owners:?}, held by {held:?}",
                    self.cell
                ),
            ))
        }
    }

    /// `sha256` is held, verified, by one of its range's ready or leaving owners (#91 / B-43); anything else breaks the run.
    async fn available(&self, cluster: &Cluster, sha256: &Hash) -> Result<(), Attempt> {
        let table = self.table().await?;
        let held = self.holders(cluster, sha256).await?;
        let directory = table.directories.get("cdn").cloned().unwrap_or_default();
        let owners = placement::owners(&directory, placement::content(&sha256.0));
        if owners
            .iter()
            .any(|o| placement::holds(o) && held.contains(&o.node))
        {
            Ok(())
        } else {
            Err(Attempt::Broke(broke(
                "OneAvailableReplica",
                format!(
                    "{}: {sha256} owned by {owners:?}, held by {held:?}",
                    self.cell
                ),
            )))
        }
    }

    /// Every path row of `deployment` at `revision` or later, and every artifact, read through the B-35 calls. A row
    /// proven absent at a revision the publish reached, or a wrong row or body, breaks the run; failures are retried.
    async fn serves(&self, deployment: &str, files: &[File], revision: u64) -> Result<(), Attempt> {
        for file in files {
            let sha256 = Hash::of(&file.bytes);
            if let Some(path) = &file.path {
                let row = get_path(&self.client, NAMESPACE, deployment, path, revision)
                    .await
                    .map_err(|status| {
                        waiting("PathServed", format!("{}: {path}: {status}", self.cell))
                    })?;
                let expected = (sha256, file.content_type.as_str(), file.bytes.len() as u64);
                match row {
                    Some(row) if (row.sha256, row.content_type.as_str(), row.size) == expected => {}
                    row => {
                        return Err(Attempt::Broke(broke(
                            "PathServed",
                            format!(
                                "{}: {deployment}{path} at {revision} read {row:?}",
                                self.cell
                            ),
                        )));
                    }
                }
            }
            match get_artifact(&self.client, &sha256).await {
                Ok(Some(bytes)) if bytes == file.bytes => {}
                Ok(other) => {
                    return Err(Attempt::Broke(broke(
                        "ArtifactServed",
                        format!(
                            "{}: {sha256} read {:?} bytes",
                            self.cell,
                            other.map(|b| b.len())
                        ),
                    )));
                }
                Err(status) => {
                    return Err(waiting(
                        "ArtifactServed",
                        format!("{}: {sha256}: {status}", self.cell),
                    ));
                }
            }
        }
        Ok(())
    }

    /// The cell reports `files`' artifacts ready (#93 / B-45) as `want`, asked as a Gateway of the cell asks.
    async fn ready(&self, files: &[File], want: bool) -> Result<(), Attempt> {
        match bedrock_lib::cdn::ready(&self.client, &hashes(files)).await {
            Ok(ready) if ready == want => Ok(()),
            other => Err(waiting(
                "Readiness",
                format!("{}: ready {other:?}, waiting for {want}", self.cell),
            )),
        }
    }

    /// `sha256` from one node's `Retrieve`, as a Gateway of the cell asks it.
    async fn retrieve_at(&self, node: &Node, sha256: &Hash) -> Result<Bytes, String> {
        let channel = self
            .gateway
            .pinned(&node.address(), Class::Bulk, identity(node))
            .map_err(|e| e.to_string())?;
        let request = RetrieveRequest {
            hash: Bytes::copy_from_slice(&sha256.0),
            ..Default::default()
        };
        let retrieve = async {
            let mut stream = RetrievalClient::new(channel)
                .retrieve(request)
                .await?
                .into_inner();
            let mut body = Vec::new();
            while let Some(chunk) = stream.message().await? {
                body.extend_from_slice(&chunk.data);
            }
            Ok::<_, tonic::Status>(Bytes::from(body))
        };
        match tokio::time::timeout(Duration::from_secs(30), retrieve).await {
            Ok(Ok(bytes)) => Ok(bytes),
            Ok(Err(status)) => Err(status.to_string()),
            Err(_) => Err("timed out".into()),
        }
    }
}

/// The sum over `nodes` of the metric samples named `name` whose labels contain every one of `labels`. A node that
/// does not answer breaks the scrape.
pub(crate) async fn metric(
    nodes: &[&Arc<Node>],
    name: &str,
    labels: &[&str],
) -> Result<f64, Violation> {
    Ok(samples(nodes, name, labels).await?.iter().sum())
}

/// The values of every sample [`metric`] sums.
async fn samples(nodes: &[&Arc<Node>], name: &str, labels: &[&str]) -> Result<Vec<f64>, Violation> {
    let mut found = Vec::new();
    for node in nodes {
        let address = format!("127.0.0.1:{}", node.admin);
        let Some((200, body)) = request(None, &address, "GET", "/metrics", &[], Vec::new()).await
        else {
            return Err(broke(
                "Metrics",
                format!("{} serves no /metrics", node.name),
            ));
        };
        for line in String::from_utf8_lossy(&body).lines() {
            let Some(rest) = line.strip_prefix(name) else {
                continue;
            };
            if !(rest.starts_with('{') || rest.starts_with(' '))
                || !labels.iter().all(|l| rest.contains(l))
            {
                continue;
            }
            if let Some(value) = rest.rsplit(' ').next().and_then(|v| v.parse::<f64>().ok()) {
                found.push(value);
            }
        }
    }
    Ok(found)
}

/// The write API, pausing after a deployment's first bulk commits: it reports the revision and waits for the driver
/// to kill relays before the next bulk starts. A dropped acknowledgment fails the publish.
struct Signalling {
    api: Arc<dyn Bulks>,
    first: std::sync::Mutex<Option<Pause>>,
}

/// Where the first bulk's revision goes, and the driver's go-ahead.
type Pause = (
    tokio::sync::oneshot::Sender<u64>,
    tokio::sync::oneshot::Receiver<()>,
);

#[async_trait::async_trait]
impl Bulks for Signalling {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: bedrock_lib::cdn::Changes,
        expected: Option<u64>,
    ) -> Result<u64, bedrock_lib::cdn::Error> {
        let revision = self
            .api
            .commit(dataset, namespace, changes, expected)
            .await?;
        let first = self.first.lock().unwrap().take();
        if let Some((committed, resume)) = first {
            let _ = committed.send(revision);
            resume.await.map_err(|_| {
                bedrock_lib::cdn::Error::Invalid("the driver stopped before the kills".into())
            })?;
        }
        Ok(revision)
    }
}

/// The certificate identity `node` presents: a caller pins each CDN node, as a routing table names it.
fn identity(node: &Node) -> Identity {
    Identity {
        service: "cdn".into(),
        cell: node.cell.into(),
        node_id: node.name.clone(),
        host: "127.0.0.1".into(),
    }
}

pub(crate) fn named<'a>(run: &'a Run, name: &str) -> &'a Arc<Node> {
    run.cluster.nodes.iter().find(|n| n.name == name).unwrap()
}

fn cdn_nodes<'a>(run: &'a Run, cell: Option<&str>) -> Vec<&'a Arc<Node>> {
    run.cluster
        .of(Kind::Cdn)
        .filter(|n| cell.is_none_or(|cell| n.cell == cell))
        .collect()
}

/// A deployment of `count` static assets and a Worker bundle, `size` bytes each, unique to `name` and the seed.
fn deployment(seed: u64, name: &str, count: usize, size: usize) -> Vec<File> {
    let mut rng = StdRng::seed_from_u64(seed ^ name.bytes().map(u64::from).sum::<u64>());
    (0..=count)
        .map(|i| {
            let bytes: Bytes = (0..size).map(|_| rng.r#gen::<u8>()).collect();
            File {
                path: (i < count).then(|| format!("/assets/{i}.js")),
                content_type: "text/javascript".into(),
                bytes,
            }
        })
        .collect()
}

fn hashes(files: &[File]) -> Vec<Hash> {
    files.iter().map(|f| Hash::of(&f.bytes)).collect()
}

/// Waits until `node` answers ready again.
pub(crate) async fn back(run: &Run, node: &Node) -> Result<(), Violation> {
    eventually(run, async || {
        if ready(node).await {
            Ok(())
        } else {
            Err(waiting("Restarted", format!("{} is not ready", node.name)))
        }
    })
    .await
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
    let origin: Arc<dyn Origin> =
        Arc::new(S3::new(bedrock_lib::s3::object_store(&s3).unwrap(), None));
    let publisher = Publisher {
        origin: origin.clone(),
        bulks: Arc::new(WriteApi {
            addresses: vec![cluster.write_address()],
            token: TOKEN.into(),
            tls: Some(cluster.tls.clone()),
        }),
        bulk_max_bytes: BULK_MAX_BYTES,
    };
    let published =
        |what: &str, error: bedrock_lib::cdn::Error| broke("Published", format!("{what}: {error}"));
    let seed = cluster.options.seed;
    let mut kills = 0;
    for side in &sides {
        eventually(run, async || side.placed().await).await?;
    }
    run.record("placed in both cells".into());

    // 1. Publish, then read from every region.
    let d1 = deployment(seed, "d1", 12, 48 << 10);
    let revision = publisher
        .publish(NAMESPACE, "d1", &d1)
        .await
        .map_err(|e| published("d1", e))?;
    run.record(format!("published d1 at revision {revision}"));
    for side in &sides {
        // #93 / B-45: once the cell reports d1 ready, its first requests read no S3.
        eventually(run, async || side.ready(&d1, true).await).await?;
        let nodes = cdn_nodes(run, Some(side.cell));
        let s3 = ["flow=\"from_s3\""];
        let before = metric(&nodes, "bedrock_cdn_transfer_bytes_total", &s3).await?;
        eventually(run, async || side.serves("d1", &d1, revision).await).await?;
        let after = metric(&nodes, "bedrock_cdn_transfer_bytes_total", &s3).await?;
        if after > before {
            return Err(broke(
                "ReadyServesFromL2",
                format!(
                    "{} read {} S3 bytes serving d1 after it was ready",
                    side.cell,
                    after - before
                ),
            ));
        }
        for sha256 in hashes(&d1) {
            eventually(run, async || side.two_holders(cluster, &sha256).await).await?;
        }
        // The gauge is set at the start of each prewarm pass, so it trails the holders by up to a pass.
        eventually(run, async || {
            let nodes = cdn_nodes(run, Some(side.cell));
            let replicas = metric(&nodes, "bedrock_cdn_l2_replicas", &[])
                .await
                .map_err(Attempt::Broke)?;
            if replicas == 2.0 * d1.len() as f64 {
                Ok(())
            } else {
                Err(waiting(
                    "ReplicaMetric",
                    format!(
                        "{} reports {replicas} replicas of {} artifacts",
                        side.cell,
                        d1.len()
                    ),
                ))
            }
        })
        .await?;
    }
    run.record("d1 ready, then served from L2 alone and held twice in both cells".into());

    // A node without a copy serves from an L2 holder over mutual TLS, reading no S3.
    for side in &sides {
        let nodes = cdn_nodes(run, Some(side.cell));
        let mut lacking = None;
        for file in &d1 {
            let held = side
                .holders(cluster, &Hash::of(&file.bytes))
                .await
                .map_err(|a| match a {
                    Attempt::Broke(v) | Attempt::Waiting(v) => v,
                })?;
            if let Some(node) = nodes.iter().find(|n| !held.contains(&n.name)) {
                lacking = Some((*node, file));
                break;
            }
        }
        let Some((node, file)) = lacking else {
            return Err(broke(
                "ServedFromL2",
                format!("every {} node holds all of d1", side.cell),
            ));
        };
        let hits = ["tier=\"l2\"", "outcome=\"hit\""];
        let tier = "bedrock_fallback_tier_reads_total";
        let s3 = ["flow=\"from_s3\""];
        let (l2_before, s3_before) = (
            metric(&[node], tier, &hits).await?,
            metric(&nodes, "bedrock_cdn_transfer_bytes_total", &s3).await?,
        );
        let bytes = side
            .retrieve_at(node, &Hash::of(&file.bytes))
            .await
            .map_err(|e| broke("ServedFromL2", format!("{}: {e}", node.name)))?;
        let l2_after = metric(&[node], tier, &hits).await?;
        let s3_after = metric(&nodes, "bedrock_cdn_transfer_bytes_total", &s3).await?;
        if bytes != file.bytes || l2_after <= l2_before || s3_after > s3_before {
            return Err(broke(
                "ServedFromL2",
                format!(
                    "{} served {} bytes with l2 hits {l2_before}->{l2_after}, S3 bytes {s3_before}->{s3_after}",
                    node.name,
                    bytes.len()
                ),
            ));
        }
        run.record(format!("{} served from an L2 holder", node.name));
    }

    // 2. Relays die while a deployment publishes.
    let d2 = deployment(seed, "d2", 24, 8 << 10);
    let relays = ["relay-eu-1", "relay-us-2", "region-eu-1"].map(|name| named(run, name));
    let (first, committed) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let publishing = {
        let d2 = d2.clone();
        let publisher = Publisher {
            origin: origin.clone(),
            bulks: Arc::new(Signalling {
                api: publisher.bulks.clone(),
                first: std::sync::Mutex::new(Some((first, resumed))),
            }),
            bulk_max_bytes: BULK_MAX_BYTES,
        };
        tokio::spawn(async move { publisher.publish(NAMESPACE, "d2", &d2).await })
    };
    let first = committed
        .await
        .map_err(|_| broke("Published", "d2 committed no bulk".into()))?;
    for relay in relays {
        run.record(format!("kill {} during publish", relay.name));
        cluster.kill(relay);
        kills += 1;
    }
    let _ = resume.send(());
    let revision = publishing.await.unwrap().map_err(|e| published("d2", e))?;
    if revision <= first {
        return Err(broke(
            "Published",
            format!("d2 ended at revision {revision}, not after the kills at {first}"),
        ));
    }
    run.record(format!(
        "published d2 through revision {revision}, relays killed after its first bulk at {first}"
    ));
    for side in &sides {
        eventually(run, async || side.serves("d2", &d2, revision).await).await?;
    }
    for relay in relays {
        cluster.start(relay);
        back(run, relay).await?;
    }
    for side in &sides {
        for sha256 in hashes(&d2) {
            eventually(run, async || side.two_holders(cluster, &sha256).await).await?;
        }
    }
    run.record("d2 served in both cells across relay kills".into());

    // 3. One L2 holder dies: its peer serves without S3, and a new owner restores two holders.
    let eu = &sides[0];
    let sha256 = Hash::of(&d1[0].bytes);
    let table = eu
        .table()
        .await
        .map_err(|_| broke("Placed", "no eu table".into()))?;
    let directory = table.directories.get("cdn").cloned().unwrap_or_default();
    let killed = named(
        run,
        &placement::owners(&directory, placement::content(&sha256.0))[0].node,
    );
    // The repair checked: an artifact of the killed node held by its range's owners alone, so the node replacing it
    // verifiably lacked it (the reads below, and earlier retrievals, fill the caches of the nodes that serve them).
    let mut check = None;
    for file in &d1[1..] {
        let candidate = Hash::of(&file.bytes);
        let mut owned: Vec<String> =
            placement::owners(&directory, placement::content(&candidate.0))
                .iter()
                .map(|o| o.node.clone())
                .collect();
        owned.sort();
        let held = eu.holders(cluster, &candidate).await.map_err(|a| match a {
            Attempt::Broke(v) | Attempt::Waiting(v) => v,
        })?;
        if owned.contains(&killed.name) && held == owned {
            check = Some(candidate);
            break;
        }
    }
    let check = check.ok_or_else(|| {
        broke(
            "RepairedFromPeers",
            format!("no artifact of {} is held by its owners alone", killed.name),
        )
    })?;
    let all = cdn_nodes(run, None);
    let s3_bytes = |nodes| {
        metric(
            nodes,
            "bedrock_cdn_transfer_bytes_total",
            &["flow=\"from_s3\""],
        )
    };
    // The killed node's counters die with it, so the others' are compared.
    let live: Vec<_> = cdn_nodes(run, Some(CELL))
        .into_iter()
        .filter(|n| n.name != killed.name)
        .collect();
    let (generations_before, before) = (generations(&live), s3_bytes(&live).await?);
    run.record(format!("kill holder {}", killed.name));
    cluster.kill(killed);
    kills += 1;
    eventually(run, async || eu.ready(&d1, false).await).await?;
    run.record("d1 not ready in eu with a holder down".into());
    for _ in 0..8 {
        eventually(run, async || eu.serves("d1", &d1[..1], 0).await).await?;
    }
    let after = s3_bytes(&live).await?;
    restarted(&live, &generations_before)?;
    if after > before {
        return Err(broke(
            "ServedFromL2",
            format!(
                "eu read {} bytes from S3 while one holder of {sha256} was down",
                after - before
            ),
        ));
    }
    eventually(run, async || eu.two_holders(cluster, &sha256).await).await?;
    eventually(run, async || eu.two_holders(cluster, &check).await).await?;
    eventually(run, async || eu.ready(&d1, true).await).await?;
    // Sampled once the cell is ready again, so no S3 read of the repair is missed, from the same processes.
    restarted(&live, &generations_before)?;
    let repaired = s3_bytes(&live).await?;
    if repaired > before {
        return Err(broke(
            "RepairedFromPeers",
            format!(
                "eu read {} bytes from S3 restoring two holders",
                repaired - before
            ),
        ));
    }
    run.record(format!(
        "{} replaced from a peer; d1 ready again",
        killed.name
    ));
    cluster.start(killed);
    back(run, killed).await?;
    // #91 / B-43: rebalancing gives the rejoined node ranges, and never leaves an artifact without an available copy.
    let retained: Vec<Hash> = hashes(&d1).into_iter().chain(hashes(&d2)).collect();
    eventually(run, async || {
        for sha256 in &retained {
            eu.available(cluster, sha256).await?;
        }
        let table = eu.table().await?;
        let directory = table.directories.get("cdn").cloned().unwrap_or_default();
        if !directory
            .values()
            .any(|owners| owners.iter().any(|o| o.node == killed.name))
        {
            return Err(waiting(
                "Rebalanced",
                format!("{} owns no range yet", killed.name),
            ));
        }
        eu.placed().await?;
        for sha256 in &retained {
            eu.two_holders(cluster, sha256).await?;
        }
        Ok(())
    })
    .await?;
    run.record(format!("{} took ranges back", killed.name));

    // 4. A holder's cache is damaged while it is down.
    let us = &sides[1];
    let sha256 = Hash::of(&d1[1].bytes);
    let table = us
        .table()
        .await
        .map_err(|_| broke("Placed", "no us table".into()))?;
    let directory = table.directories.get("cdn").cloned().unwrap_or_default();
    let damaged = named(
        run,
        &placement::owners(&directory, placement::content(&sha256.0))[0].node,
    );
    // Holders write copies to disk as they cache them, so a kill keeps them (#84 / B-36). Only the artifacts it owns
    // are damaged: its prewarming must fetch each again.
    let owned: Vec<File> = d1
        .iter()
        .filter(|file| {
            let content = placement::content(&Hash::of(&file.bytes).0);
            placement::owners(&directory, content)
                .iter()
                .any(|owner| owner.node == damaged.name)
        })
        .cloned()
        .collect();
    let cache = damaged.data.join("cdn-artifacts");
    eventually(run, async || {
        let copies = on_disk(&cache, &owned);
        if copies.len() == owned.len() {
            Ok(())
        } else {
            Err(waiting(
                "CachePersisted",
                format!(
                    "{} has {} of its {} artifacts on disk",
                    damaged.name,
                    copies.len(),
                    owned.len()
                ),
            ))
        }
    })
    .await?;
    cluster.kill(damaged);
    kills += 1;
    let copies = on_disk(&cache, &owned);
    if copies.len() != owned.len() {
        return Err(broke(
            "CachePersisted",
            format!(
                "{} kept {} of {} copies on disk",
                damaged.name,
                copies.len(),
                owned.len()
            ),
        ));
    }
    corrupt(&copies);
    run.record(format!(
        "{} down; damaged its {} copies on disk",
        damaged.name,
        copies.len()
    ));
    cluster.start(damaged);
    back(run, damaged).await?;
    // The damaged node itself, asked directly, serves each damaged artifact verified: its checks drop the bad copy.
    for file in &owned {
        let sha256 = Hash::of(&file.bytes);
        eventually(run, async || match us.retrieve_at(damaged, &sha256).await {
            Ok(bytes) if bytes == file.bytes => Ok(()),
            Ok(bytes) => Err(Attempt::Broke(broke(
                "ServedVerified",
                format!(
                    "{} served {} wrong bytes of {sha256}",
                    damaged.name,
                    bytes.len()
                ),
            ))),
            Err(e) => Err(waiting("ServedVerified", format!("{}: {e}", damaged.name))),
        })
        .await?;
    }
    eventually(run, async || us.serves("d1", &d1, 0).await).await?;
    // Each damaged artifact is held verified again by its owners: the damaged node, or new owners if its range moved.
    // A held-only ask serves only verified bytes, so a damaged copy cannot pass.
    let mut moved = 0;
    for file in &owned {
        let sha256 = Hash::of(&file.bytes);
        eventually(run, async || us.two_holders(cluster, &sha256).await).await?;
        let table = us
            .table()
            .await
            .map_err(|_| broke("Placed", "no us table".into()))?;
        let directory = table.directories.get("cdn").cloned().unwrap_or_default();
        if !placement::owners(&directory, placement::content(&sha256.0))
            .iter()
            .any(|o| o.node == damaged.name)
        {
            moved += 1;
        }
    }
    for sha256 in hashes(&d1) {
        eventually(run, async || us.two_holders(cluster, &sha256).await).await?;
    }
    run.record(format!(
        "{} replaced its {} damaged copies ({moved} moved to other owners)",
        damaged.name,
        copies.len()
    ));

    // 5. Many concurrent cold requests for one artifact.
    let cold = deployment(seed, "cold", 0, 1 << 20).remove(0).bytes;
    let sha256 = Hash::of(&cold);
    origin
        .put(&sha256, cold.clone())
        .await
        .map_err(|e| broke("Published", format!("cold upload: {e}")))?;
    for side in &sides {
        let held = side.holders(cluster, &sha256).await.map_err(|a| match a {
            Attempt::Broke(v) | Attempt::Waiting(v) => v,
        })?;
        if !held.is_empty() {
            return Err(broke(
                "Cold",
                format!("{} holds the cold artifact: {held:?}", side.cell),
            ));
        }
    }
    // Verified S3 payload per cell, in copies of the artifact, and requests that waited on another's fetch.
    let cells: Vec<Vec<&Arc<Node>>> = sides
        .iter()
        .map(|side| cdn_nodes(run, Some(side.cell)))
        .collect();
    let coalesced = || metric(&all, "bedrock_read_coalesced_total", &[]);
    let generations_before = generations(&all);
    let mut before = Vec::new();
    for nodes in &cells {
        before.push(s3_bytes(nodes).await?);
    }
    let shared_before = coalesced().await?;
    // S3's replies are held until every caller reached the cold path, so they must share the fetches in flight.
    cluster.s3.set(super::proxy::Mode::StallReplies);
    let mut requests = tokio::task::JoinSet::new();
    for side in &sides {
        for _ in 0..COLD_REQUESTS {
            let client = side.client.clone();
            requests.spawn(async move { get_artifact(&client, &sha256).await });
        }
    }
    let fetching = eventually(run, async || {
        let running = metric(
            &all,
            "bedrock_read_limit_running",
            &["source=\"artifact_s3\""],
        )
        .await
        .map_err(Attempt::Broke)?;
        if running >= sides.len() as f64 {
            Ok(())
        } else {
            Err(waiting(
                "ColdShared",
                format!("{running} S3 fetches in flight"),
            ))
        }
    })
    .await;
    sleep(Duration::from_secs(1)).await;
    cluster.s3.set(super::proxy::Mode::Open);
    fetching?;
    for got in requests.join_all().await {
        match got {
            Ok(Some(bytes)) if bytes == cold => {}
            got => {
                return Err(broke(
                    "ColdServed",
                    format!("a cold request read {:?}", got.map(|b| b.map(|b| b.len()))),
                ));
            }
        }
    }
    restarted(&all, &generations_before)?;
    let mut copies = Vec::new();
    for (nodes, before) in cells.iter().zip(before) {
        copies.push((s3_bytes(nodes).await? - before) / cold.len() as f64);
    }
    let shared = coalesced().await? - shared_before;
    // The budget is verified payload, not GET requests: at most two copies of the artifact per cell.
    if copies.iter().any(|&c| c > 2.0) || shared < COLD_REQUESTS as f64 {
        return Err(broke(
            "ColdCoalesced",
            format!(
                "{} cold requests read {copies:?} copies from S3 per cell; {shared} shared a fetch",
                sides.len() * COLD_REQUESTS
            ),
        ));
    }
    run.record(format!(
        "{} cold requests read {copies:?} copies from S3 per cell; {shared} shared a fetch",
        sides.len() * COLD_REQUESTS
    ));

    // 6. Kill bedrock-cdn on a machine; its other processes are unaffected.
    let cdn = named(run, "cdn-eu-2");
    cluster.kill(cdn);
    kills += 1;
    unaffected(
        run,
        &[named(run, "quicksilver-eu-2"), named(run, "kv-eu-2")],
        async || Ok(()),
    )
    .await?;
    cluster.start(cdn);
    back(run, cdn).await?;
    run.record("killed cdn-eu-2; quicksilver-eu-2 and kv-eu-2 stayed ready".into());

    // 7. Kill bedrock-quicksilver and bedrock-kv on a machine; its bedrock-cdn is unaffected and serves.
    let others = [named(run, "quicksilver-us-2"), named(run, "kv-us-2")];
    let cdn = named(run, "cdn-us-2");
    for node in others {
        cluster.kill(node);
        kills += 1;
    }
    let sha256 = Hash::of(&d1[2].bytes);
    unaffected(run, &[cdn], async || {
        let bytes = us.retrieve_at(cdn, &sha256).await?;
        if bytes == d1[2].bytes {
            Ok(())
        } else {
            Err(format!("cdn-us-2 served {} wrong bytes", bytes.len()))
        }
    })
    .await?;
    for node in others {
        cluster.start(node);
        back(run, node).await?;
    }
    run.record("killed quicksilver-us-2 and kv-us-2; cdn-us-2 stayed ready and served".into());

    // Key CDN metrics moved: tier hits, S3 reads, peer transfers and served bytes.
    for (name, labels) in [
        (
            "bedrock_fallback_tier_reads_total",
            ["dataset=\"cdn\"", "tier=\"cache\""],
        ),
        (
            "bedrock_fallback_tier_reads_total",
            ["tier=\"l2\"", "outcome=\"hit\""],
        ),
        // Cold reads reach S3 through a holder's peer fetch, which the retrieval chain counts as a `peer` hit.
        (
            "bedrock_cdn_transfer_bytes_total",
            ["flow=\"from_s3\"", "{"],
        ),
        (
            "bedrock_cdn_transfer_bytes_total",
            ["flow=\"from_peer\"", "{"],
        ),
        (
            "bedrock_cdn_transfer_bytes_total",
            ["flow=\"to_caller\"", "{"],
        ),
    ] {
        if metric(&all, name, &labels).await? <= 0.0 {
            return Err(broke("Metrics", format!("{name} {labels:?} never moved")));
        }
    }
    // Settled, nothing is pending, but the missing-replica series must exist.
    if samples(
        &all,
        "bedrock_reconcile_pending",
        &["reconciler=\"prewarm\""],
    )
    .await?
    .is_empty()
    {
        return Err(broke(
            "Metrics",
            "no prewarm reconcile_pending series".into(),
        ));
    }
    for side in &sides {
        eventually(run, async || side.placed().await).await?;
    }
    Ok(Outcome {
        acknowledged: d1.len() + d2.len(),
        kills,
    })
}

/// Runs `serve` every half second for [`WATCH`] while `nodes` must stay running and ready.
async fn unaffected(
    run: &Run,
    nodes: &[&Arc<Node>],
    mut serve: impl AsyncFnMut() -> Result<(), String>,
) -> Result<(), Violation> {
    let until = Instant::now() + WATCH;
    let start = generations(nodes);
    while Instant::now() < until {
        restarted(nodes, &start).map_err(|v| broke("Unaffected", v.detail))?;
        for node in nodes {
            if let Some(status) = run.cluster.exited(node) {
                return Err(broke(
                    "Unaffected",
                    format!("{} exited ({status})", node.name),
                ));
            }
            if !ready(node).await {
                return Err(broke("Unaffected", format!("{} turned unready", node.name)));
            }
        }
        serve()
            .await
            .map_err(|detail| broke("Unaffected", detail))?;
        sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

/// Each node's process generation, which changes with every start or exit.
fn generations(nodes: &[&Arc<Node>]) -> Vec<usize> {
    nodes
        .iter()
        .map(|node| node.generation.load(std::sync::atomic::Ordering::SeqCst))
        .collect()
}

/// Fails when a node started or exited since `before` was taken, so its counters or readiness no longer compare.
fn restarted(nodes: &[&Arc<Node>], before: &[usize]) -> Result<(), Violation> {
    let now = generations(nodes);
    match nodes
        .iter()
        .zip(now.iter().zip(before))
        .find(|(_, (now, was))| now != was)
    {
        Some((node, _)) => Err(broke(
            "SameProcess",
            format!("{} restarted meanwhile", node.name),
        )),
        None => Ok(()),
    }
}

/// One artifact's whole payload in a Foyer file.
struct Copy {
    file: std::path::PathBuf,
    at: usize,
    size: usize,
}

/// The copies of `artifacts` found whole in the Foyer files under `dir`, by artifact.
fn on_disk(dir: &std::path::Path, artifacts: &[File]) -> std::collections::BTreeMap<Hash, Copy> {
    let mut found = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(dir.join("foyer"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let Ok(bytes) = std::fs::read(entry.path()) else {
            continue;
        };
        for file in artifacts {
            // A 4 KiB prefix of random bytes appears nowhere else; the whole payload must follow it.
            let prefix = &file.bytes[..4096];
            let whole = bytes
                .windows(prefix.len())
                .enumerate()
                .filter(|(_, window)| *window == prefix)
                .map(|(at, _)| at)
                .find(|&at| bytes.get(at..at + file.bytes.len()) == Some(&file.bytes[..]));
            if let Some(at) = whole {
                found.insert(
                    Hash::of(&file.bytes),
                    Copy {
                        file: entry.path(),
                        at,
                        size: file.bytes.len(),
                    },
                );
            }
        }
    }
    found
}

/// Flips one byte in the middle of each copy.
fn corrupt(copies: &std::collections::BTreeMap<Hash, Copy>) {
    for copy in copies.values() {
        let mut bytes = std::fs::read(&copy.file).unwrap();
        bytes[copy.at + copy.size / 2] ^= 0xff;
        std::fs::write(&copy.file, bytes).unwrap();
    }
}
