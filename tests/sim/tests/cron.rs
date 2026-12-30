//! #121 / S-13 acceptance: Cron Triggers on `bedrock-compute`, behind a cell Gateway, with real `bedrock-volume` nodes
//! and Quicksilver owners in one cell, activated by the deploy control plane. Customer code is the sandbox's test
//! adapter.
//!
//! - A schedule runs once per due time, and keeps doing so when its holder is killed after a run's commit.
//! - A holder killed during a run has that due time run again, and no other.
//! - Schedules due at the same time all run then.
//! - A run that takes its sandbox down counts as failed: it does not repeat, and the next due time runs.
//! - A run that never reached its sandbox is retried for the same due time.
//! - A due schedule runs the deployment that declared it, also when another is activated before it starts.
//! - A deploy with an armed cron actor does not need its region's topology.
//! - Activating changed schedules replaces the old ones; a repeated or older request changes nothing.
//! - An activation whose request never arrives takes effect all the same: the first one, a later one, a rollback, and one
//!   made while no Gateway answers. One followed at once by `delete_worker` runs nothing.
//! - `delete_worker` destroys the actor, also finishing one that stopped after marking it; a later activation makes a
//!   new actor, also when the deletion lands inside that activation.
//! - A refused activation leaves no actor.
//!
//! Replay one seed with `BEDROCK_CRON_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::ComputeConfig;
use bedrock_compute::runtime::Error;
use bedrock_compute::sandbox::test::TestSandbox;
use bedrock_compute::sandbox::{Call, SandboxExecutor, Services};
use bedrock_gateway::GatewayConfig;
use bedrock_lib::actors::{self, ActorId, ActorNamespace, Dc, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes, File, Hash, Origin, Publisher, WriteApi};
use bedrock_lib::client::{Client, Location};
use bedrock_lib::cron;
use bedrock_lib::datasets::capabilities::{QUICKSILVER, VOLUME};
use bedrock_lib::deploy::{self, Deploy, Deployer, Deployment, Settings, State};
use bedrock_lib::node::{ApiConfig, NodeConfig, RelayConfig, ServiceConfig};
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::storage::{StorageEngine, StorageResult};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_sim::harness;
use bedrock_volume::{VolumeConfig, store};
use futures_util::FutureExt;
use madsim::net::NetSim;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use madsim::task::NodeId;
use madsim::time::sleep;
use prost::Message;
use prost::bytes::Bytes;

const API: &str = "10.0.9.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const VOLUMES: [&str; 3] = ["10.0.9.31", "10.0.9.32", "10.0.9.33"];
const GATEWAY: &str = "10.0.9.41";
const COMPUTES: [&str; 2] = ["10.0.9.51", "10.0.9.52"];
const WORKER: &str = "w";
const OWNER: &str = "tenant";
const BUNDLE: &[u8] = b"cron";
const MINUTE: u64 = 60_000;

fn node(name: &str, ip: &str) -> NodeConfig {
    harness::node(name, ip, CELL)
}

fn addresses(ips: &[&str]) -> Vec<String> {
    harness::addresses(ips, 7000)
}

fn api() -> ApiConfig {
    harness::api(API, TOKEN, "http://10.0.9.99:9000")
}

fn relay(ip: &str) -> RelayConfig {
    harness::cell_relay(ip, CELL, &[API], &RELAYS, TOKEN, Duration::from_secs(20))
}

fn service(name: &str, ip: &str, datasets: &[&str]) -> ServiceConfig {
    harness::service(name, ip, CELL, &RELAYS, API, datasets)
}

fn home() -> Location {
    Location {
        region: "eu".into(),
        dc: DC.into(),
        cell: CELL.into(),
    }
}

fn client() -> Client {
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        addresses(&RELAYS),
        String::new(),
    )
    .with_home(home())
}

/// One `scheduled()` call.
#[derive(Clone, Debug, PartialEq)]
struct Run {
    cron: String,
    at: u64,
}

#[derive(Default)]
struct Log {
    runs: Vec<Run>,
    /// The next call never returns, until its host dies.
    hang: bool,
    /// The next call takes its sandbox's process down.
    crash: bool,
    /// The next call finds its sandbox's process dead and never reaches the code.
    undelivered: bool,
    /// `none` becomes active right before the next Worker start.
    overtaken: bool,
    /// The deployment each start ran.
    started: Vec<String>,
    /// [`TestSandbox::over_limit`] of every host.
    over_limit: Arc<AtomicBool>,
}

struct Platform(Client, Arc<Mutex<Log>>);

#[async_trait]
impl Services for Platform {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!("no Durable Objects")
    }

    async fn active(&self, worker: &str, at: u64) -> Result<(String, u64), Error> {
        deploy::active_at(&self.0, worker, at)
            .await
            .map_err(|status| Error::Handler(status.to_string()))?
            .ok_or_else(|| Error::Unsupported("no active deployment".into()))
    }

    async fn deployment(&self, _: &str, id: &str, at: u64) -> Result<Deployment, Error> {
        let failed = |status: tonic::Status| Error::Handler(status.to_string());
        let overtaken = std::mem::take(&mut self.1.lock().unwrap().overtaken);
        if overtaken {
            activate_silently("overtaking", "none").await;
            sleep(Duration::from_secs(1)).await;
        }
        self.1.lock().unwrap().started.push(id.to_owned());
        deploy::get(&self.0, id, at)
            .await
            .map_err(failed)?
            .ok_or_else(|| Error::Unsupported("no live deployment".into()))
    }

    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(BUNDLE))
    }

    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!("no bindings")
    }
}

fn workers(log: Arc<Mutex<Log>>) -> Arc<SandboxExecutor> {
    let mut sandbox = TestSandbox::default();
    let dead = sandbox.dead.clone();
    sandbox.over_limit = log.lock().unwrap().over_limit.clone();
    let platform = Platform(client(), log.clone());
    sandbox.code.insert(
        BUNDLE.to_vec(),
        Arc::new(move |_, call, _| {
            let (log, dead) = (log.clone(), dead.clone());
            async move {
                let Call::Scheduled { cron, at } = call else {
                    panic!("only cron triggers run here");
                };
                let (hang, crash) = {
                    let mut log = log.lock().unwrap();
                    if std::mem::take(&mut log.undelivered) {
                        dead.store(true, Ordering::SeqCst);
                        return Err(Error::Refused("nothing listens".into()));
                    }
                    log.runs.push(Run { cron, at });
                    (
                        std::mem::take(&mut log.hang),
                        std::mem::take(&mut log.crash),
                    )
                };
                dead.store(crash, Ordering::SeqCst);
                if crash {
                    return Err(Error::Handler("the connection closed".into()));
                }
                if hang {
                    std::future::pending::<()>().await;
                }
                Ok(pb::HttpResponse::default())
            }
            .boxed()
        }),
    );
    Arc::new(SandboxExecutor::new(Arc::new(sandbox), Arc::new(platform)))
}

fn compute(ip: &'static str, log: Arc<Mutex<Log>>) -> NodeHandle {
    let name = format!("compute-{}", ip.rsplit('.').next().unwrap());
    harness::spawn(&name.clone(), ip, move || {
        bedrock_compute::run_with_workers(
            ComputeConfig {
                node: node(&name, ip),
                relays: addresses(&RELAYS),
                sockets: Default::default(),
                sibling_relays: BTreeMap::new(),
                workerd: None,
                compiled: None,
            },
            workers(log.clone()),
        )
    })
}

/// Activation and deletion publish nothing.
struct NoOrigin;

#[async_trait]
impl Origin for NoOrigin {
    async fn put(&self, _: &Hash, _: u64, _: cdn::Body) -> StorageResult<()> {
        unreachable!()
    }
    async fn get(&self, _: &Hash) -> StorageResult<Option<Bytes>> {
        unreachable!()
    }
}

fn write_api() -> WriteApi {
    WriteApi {
        addresses: vec![format!("{API}:7002")],
        token: TOKEN.into(),
        tls: None,
    }
}

fn deployer() -> Deployer {
    deployer_with(Arc::new(write_api()))
}

fn deployer_with(bulks: Arc<dyn Bulks>) -> Deployer {
    Deployer {
        client: client(),
        publisher: Publisher {
            origin: Arc::new(NoOrigin),
            bulks,
            bulk_max_bytes: 1 << 20,
        },
    }
}

/// The write API, with all of `race` right before the first commit that would set `key`.
struct Raced {
    key: Vec<u8>,
    race: fn() -> Pin<Box<dyn Future<Output = ()> + Send>>,
    ran: AtomicBool,
}

#[async_trait]
impl Bulks for Raced {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, cdn::Error> {
        if changes.iter().any(|(k, v)| *k == self.key && v.is_some())
            && !self.ran.swap(true, Ordering::SeqCst)
        {
            (self.race)().await;
        }
        write_api()
            .commit(dataset, namespace, changes, expected)
            .await
    }
}

async fn put(namespace: &str, key: &[u8], value: Vec<u8>) {
    put_as("set", namespace, key, value).await;
}

/// [`put`] under the idempotency key of `attempt`, for a key written before.
async fn put_as(attempt: &str, namespace: &str, key: &[u8], value: Vec<u8>) {
    let key = std::str::from_utf8(key).unwrap();
    until(key, || async {
        let sent = harness::http_send(
            &format!("{API}:7002"),
            "PUT",
            &format!("/v1/quicksilver/{namespace}/{key}"),
            Some(TOKEN),
            Some(&format!("{namespace}/{key}#{attempt}")),
            value.clone(),
            Duration::from_secs(30),
        )
        .await;
        matches!(sent, Ok((status, _)) if (200..300).contains(&status)).then_some(())
    })
    .await;
}

async fn until<T, F: Future<Output = Option<T>>>(what: &str, attempt: impl FnMut() -> F) -> T {
    harness::until_some(
        what,
        Duration::from_secs(240),
        Duration::from_millis(500),
        attempt,
    )
    .await
}

/// Checks that a refused activation recorded no cron actor for `worker`.
async fn unmarked(client: &Client, worker: &str) {
    sleep(Duration::from_secs(1)).await;
    let key = deploy::cron_key(worker).unwrap();
    let marker = until("the other Worker's marker", || async {
        client
            .get(QUICKSILVER, QUICKSILVER, deploy::NAMESPACE, &key, 0)
            .await
            .ok()
    })
    .await;
    assert_eq!(marker.value, None, "a refused activation made an actor");
}

/// A live deployment of the Worker with `crons`, as [`Deployer::deploy`] writes it for [`bundle`].
fn deployment(crons: &[&str]) -> Deployment {
    let settings = Settings {
        crons: crons.iter().map(|c| c.to_string()).collect(),
        cron_region: "eu".into(),
        ..Default::default()
    };
    Deployment {
        worker_id: WORKER.into(),
        bundle: Hash::of(BUNDLE).0.to_vec(),
        assets: Hash::of(b"").0.to_vec(),
        settings: settings.encode_to_vec(),
        state: State::Live as i32,
        owner: OWNER.into(),
        ..Default::default()
    }
}

fn bundle() -> File {
    File::new(None, "application/javascript", Bytes::from_static(BUNDLE))
}

/// A live deployment `id` of the Worker with `crons`.
async fn record(id: &str, crons: &[&str]) {
    let key = deploy::deployment_key(id).unwrap();
    put(deploy::NAMESPACE, &key, deployment(crons).encode_to_vec()).await;
}

async fn activate(deployer: &Deployer, id: &str) {
    until(id, || async {
        let activated = harness::activate(deployer, OWNER, WORKER, id).await;
        if let Err(error) = &activated {
            // Nothing deletes the Worker here: an owner that is behind must not look like it.
            assert!(!error.to_string().contains("changed during"), "{error}");
        }
        activated.ok()
    })
    .await;
}

/// [`activate`] of a new deployment `id`, running every minute, while the relays cannot reach one Quicksilver owner,
/// which keeps answering from before the deployment.
async fn activate_with_a_lagging_owner(
    deployer: &Deployer,
    id: &str,
    relays: &[NodeId],
    owner: NodeId,
) {
    // Both owners apply what came before.
    sleep(Duration::from_secs(1)).await;
    for relay in relays {
        NetSim::current().clog_link(*relay, owner);
    }
    record(id, &["* * * * *"]).await;
    activate(deployer, id).await;
    for relay in relays {
        NetSim::current().unclog_link(*relay, owner);
    }
}

/// What a control plane that stopped right after its activation's commit leaves: `id` active, and nobody asked the cron
/// actor to read. `attempt` is unique per call.
async fn activate_silently(attempt: &str, id: &str) {
    let key = deploy::active_key(WORKER).unwrap();
    put_as(attempt, deploy::NAMESPACE, &key, id.into()).await;
}

/// The run after the first `from`, given the time of a whole recheck.
async fn rechecked(log: &Mutex<Log>, from: usize) -> Run {
    harness::until_some(
        "a run after the recheck",
        cron::RECHECK + Duration::from_secs(150),
        Duration::from_millis(500),
        || async { log.lock().unwrap().runs.get(from).cloned() },
    )
    .await
}

/// No schedule runs any more.
async fn silent(log: &Mutex<Log>, what: &str) {
    let stopped = log.lock().unwrap().runs.len();
    sleep(Duration::from_secs(150)).await;
    assert_eq!(log.lock().unwrap().runs.len(), stopped, "{what}");
}

/// The Worker's cron actor.
async fn cron_actor(client: &Client) -> String {
    let key = deploy::cron_key(WORKER).unwrap();
    until("the cron marker", || async {
        let found = client
            .get(QUICKSILVER, QUICKSILVER, deploy::NAMESPACE, &key, 0)
            .await
            .ok()?;
        Some(String::from_utf8(found.value?).unwrap())
    })
    .await
}

/// The runs from `from` on, once there are `n`.
async fn runs(log: &Mutex<Log>, from: usize, n: usize) -> Vec<Run> {
    until("the runs", || async {
        let log = log.lock().unwrap();
        (log.runs.len() >= from + n).then(|| log.runs[from..].to_vec())
    })
    .await
}

/// Every minute once: each run is the minute after the one before.
fn consecutive(runs: &[Run]) {
    for pair in runs.windows(2) {
        assert_eq!(pair[1].at, pair[0].at + MINUTE, "{runs:?}");
    }
}

/// The host of the newest claim of `actor`.
fn holder(disks: &Disks, actor: &pb::Actor, volumes: Range<usize>) -> String {
    let key = store::claim_key(&store::Actor::new(actor).unwrap());
    volumes
        .filter_map(|i| {
            let bytes = disks
                .get(format!("/data/volume-{i}").as_ref(), "volume")?
                .get(&key)
                .unwrap()?;
            Some(pb::ClaimRecord::decode(bytes.as_slice()).unwrap())
        })
        .max_by_key(|claim| claim.epoch)
        .and_then(|claim| claim.holder)
        .expect("the actor was claimed")
        .host
}

async fn scenario() -> Vec<String> {
    let handle = Handle::current();
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let disk_view = disks.clone();
    let databases = Arc::new(MemoryFactory::default());
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || databases.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    harness::spawn("api", API, || bedrock_api::run(api()));
    let mut relays = Vec::new();
    for ip in RELAYS {
        let relay = harness::spawn(&format!("relay-{ip}"), ip, move || {
            let mut config = relay(ip);
            config.replay_peers =
                addresses(&RELAYS.into_iter().filter(|p| *p != ip).collect::<Vec<_>>());
            let membership = config.membership.as_mut().unwrap();
            membership.voter_ids = RELAYS
                .iter()
                .map(|peer| (format!("{peer}:7000"), (*peer).into()))
                .collect();
            membership.replicas.insert(VOLUME.into(), 3);
            bedrock_relay::run(config)
        });
        relays.push(relay.id());
    }
    let mut owners = Vec::new();
    for ip in QUICKSILVERS {
        let name = format!("qs-{ip}");
        let owner = harness::spawn(&name.clone(), ip, move || {
            bedrock_quicksilver::run(service(&name, ip, &["quicksilver"]))
        });
        owners.push(owner.id());
    }
    for (i, ip) in VOLUMES.into_iter().enumerate() {
        let name = format!("volume-{i}");
        harness::spawn(&name.clone(), ip, move || {
            bedrock_volume::run(VolumeConfig {
                service: service(&name, ip, &[]),
                s3: None,
                sibling_relays: BTreeMap::new(),
                cache_mb: 64,
            })
        });
    }
    let gateway = harness::spawn("gw", GATEWAY, || {
        bedrock_gateway::run(GatewayConfig {
            node: node("gw", GATEWAY),
            relays: addresses(&RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            rate_limits: Vec::new(),
            public_listen: format!("{GATEWAY}:7080").parse().unwrap(),
            public_limit: bedrock_gateway::PUBLIC_LIMIT,
            actor_cache: bedrock_gateway::actors::CACHE,
            deployments_domain: None,
            asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
            api_host: None,
            api: Vec::new(),
            write_token: None,
            sockets: Default::default(),
        })
    });
    let log = Arc::new(Mutex::new(Log::default()));
    let hosts: BTreeMap<String, NodeHandle> = COMPUTES
        .into_iter()
        .map(|ip| {
            let node = compute(ip, log.clone());
            (format!("compute-{}", ip.rsplit('.').next().unwrap()), node)
        })
        .collect();

    let driver = handle
        .create_node()
        .name("driver")
        .ip("10.0.9.90".parse().unwrap())
        .build();
    driver
        .spawn(async move {
            let mut trace = Vec::new();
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
            put(
                "infrastructure",
                &topology_key("eu"),
                topology.encode_to_vec(),
            )
            .await;
            record("minutely", &["* * * * *"]).await;
            record("even", &["*/2 * * * *"]).await;
            record("none", &[]).await;
            record("both", &["* * * * *", "*/2 * * * *"]).await;
            let client = client();
            let deployer = deployer();

            activate(&deployer, "minutely").await;
            let id = cron_actor(&client).await;
            let actor = cron::actor(&id);
            consecutive(&runs(&log, 0, 2).await);

            // Killed after a run committed: the other host goes on with the next minute.
            sleep(Duration::from_secs(5)).await;
            let first = holder(&disk_view, &actor, 0..VOLUMES.len());
            Handle::current().kill(hosts[&first].id());
            let after = runs(&log, 0, 4).await;
            consecutive(&after);
            trace.push(format!("killed {first} between runs: {after:?}"));
            Handle::current().restart(hosts[&first].id());

            // Killed during a run: that minute runs again, and only that one.
            let from = log.lock().unwrap().runs.len();
            log.lock().unwrap().hang = true;
            let hung = runs(&log, from, 1).await[0].clone();
            let second = holder(&disk_view, &actor, 0..VOLUMES.len());
            Handle::current().kill(hosts[&second].id());
            let again = runs(&log, from, 3).await;
            assert_eq!(again[1], hung, "the interrupted run repeats");
            consecutive(&again[1..]);
            trace.push(format!("killed {second} during a run: {again:?}"));
            Handle::current().restart(hosts[&second].id());

            // A run that takes its sandbox down is over: the next one is the next minute's.
            let from = log.lock().unwrap().runs.len();
            log.lock().unwrap().crash = true;
            let crashed = runs(&log, from, 3).await;
            assert!(!log.lock().unwrap().crash);
            consecutive(&crashed);
            trace.push(format!("crashed a sandbox: {crashed:?}"));

            // A run that never reached the code is still due.
            let from = log.lock().unwrap().runs.len();
            log.lock().unwrap().undelivered = true;
            let delivered = runs(&log, from, 2).await;
            assert!(!log.lock().unwrap().undelivered);
            assert_eq!(delivered[0].at, crashed[2].at + MINUTE);
            consecutive(&delivered);
            trace.push(format!("retried an undelivered run: {delivered:?}"));

            // An activation between a due schedule's read and its run: the deployment that declared it runs.
            let from = log.lock().unwrap().runs.len();
            log.lock().unwrap().overtaken = true;
            runs(&log, from, 1).await;
            assert!(!log.lock().unwrap().overtaken);
            assert_eq!(log.lock().unwrap().started.last().unwrap(), "minutely");

            // Changed schedules replace the old ones; repeated and older requests change nothing.
            activate(&deployer, "even").await;
            activate(&deployer, "even").await;
            let stale = cron::Request {
                worker: WORKER.into(),
                revision: 1,
                delete: false,
            };
            until("a stale request", || async {
                bedrock_compute::bindings::call(&client, actor.clone(), stale.encode_to_vec())
                    .await
                    .ok()
            })
            .await;
            let from = log.lock().unwrap().runs.len();
            let even = runs(&log, from, 2).await;
            for pair in even.windows(2) {
                assert_eq!(pair[1].at, pair[0].at + 2 * MINUTE, "{even:?}");
            }
            assert!(
                even.iter()
                    .all(|r| r.cron == "*/2 * * * *" && r.at % (2 * MINUTE) == 0)
            );
            trace.push(format!("replaced: {even:?}"));

            // Only a Worker being deleted loses its actor.
            let delete = cron::Request {
                worker: WORKER.into(),
                delete: true,
                ..Default::default()
            };
            let refused =
                bedrock_compute::bindings::call(&client, actor.clone(), delete.encode_to_vec())
                    .await
                    .unwrap_err();
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");

            // A bundle stopped while loading fails its run: the schedule moves on instead of launching it until it loads.
            let over = log.lock().unwrap().over_limit.clone();
            over.store(true, Ordering::SeqCst);
            let cut = bedrock_lib::wall_ms();
            sleep(Duration::from_secs(360)).await;
            let from = log.lock().unwrap().runs.len();
            over.store(false, Ordering::SeqCst);
            let next = runs(&log, from, 1).await;
            assert!(next[0].at > cut + 4 * MINUTE, "{next:?} after {cut}");

            // A deployment without schedules stops them.
            activate(&deployer, "none").await;
            let stopped = log.lock().unwrap().runs.len();
            sleep(Duration::from_secs(240)).await;
            assert_eq!(
                log.lock().unwrap().runs.len(),
                stopped,
                "a removed schedule ran"
            );

            // Nobody asks the actor to read these: an activation, then a rollback.
            activate_silently("silent", "even").await;
            let followed = rechecked(&log, stopped).await;
            assert_eq!(followed.cron, "*/2 * * * *");
            trace.push(format!("followed on its own: {followed:?}"));
            activate_silently("rollback", "none").await;
            sleep(cron::RECHECK).await;
            silent(&log, "a rolled back schedule ran").await;
            let stopped = log.lock().unwrap().runs.len();

            // Both are due on an even minute.
            activate(&deployer, "both").await;
            let both = runs(&log, stopped, 5).await;
            let even = both[1..]
                .iter()
                .find(|r| r.cron == "*/2 * * * *")
                .expect("an even minute passed")
                .at;
            let at_even: Vec<&str> = both
                .iter()
                .filter(|r| r.at == even)
                .map(|r| r.cron.as_str())
                .collect();
            assert_eq!(at_even, ["* * * * *", "*/2 * * * *"], "{both:?}");
            until("delete_worker", || async {
                deployer.delete_worker(WORKER, OWNER).await.ok()
            })
            .await;
            let stopped = log.lock().unwrap().runs.len();
            sleep(Duration::from_secs(240)).await;
            assert_eq!(
                log.lock().unwrap().runs.len(),
                stopped,
                "a deleted Worker ran"
            );

            // A first activation whose control plane is gone: it armed the actor and committed, no more.
            let regions = BTreeMap::from([("eu".to_owned(), topology)]);
            let orphaned = ActorId::unique(&regions, "eu").unwrap().to_string();
            let key = deploy::cron_key(WORKER).unwrap();
            let arming = format!("{}{orphaned}", deploy::ARMING).into_bytes();
            put_as("arming", deploy::NAMESPACE, &key, arming).await;
            let arm = cron::Request {
                worker: WORKER.into(),
                ..Default::default()
            };
            until("the actor to arm", || async {
                let (actor, arm) = (cron::actor(&orphaned), arm.encode_to_vec());
                bedrock_compute::bindings::call(&client, actor, arm)
                    .await
                    .ok()
            })
            .await;
            put_as("armed", deploy::NAMESPACE, &key, orphaned.clone().into()).await;
            activate_silently("first", "minutely").await;
            let first = rechecked(&log, stopped).await;
            trace.push(format!("first activation followed on its own: {first:?}"));

            // Deleted while the actor has yet to read an activation.
            activate_silently("raced", "both").await;
            until("delete_worker during a recheck", || async {
                deployer.delete_worker(WORKER, OWNER).await.ok()
            })
            .await;
            silent(&log, "a Worker deleted before its recheck ran").await;
            let stopped = log.lock().unwrap().runs.len();

            activate_with_a_lagging_owner(&deployer, "lagging-0", &relays, owners[0]).await;
            let next = cron_actor(&client).await;
            assert!(
                next != id && next != orphaned,
                "a deleted actor is never reused"
            );
            consecutive(&runs(&log, stopped, 2).await);

            // A deletion that stopped after its mark: activation waits for it, and a rerun finishes it.
            let key = deploy::cron_key(WORKER).unwrap();
            let marker = format!("{}{next}", deploy::DELETING).into_bytes();
            put_as("marked", deploy::NAMESPACE, &key, marker).await;
            until("the refusal", || async {
                let refused = harness::activate(&deployer, OWNER, WORKER, "minutely")
                    .await
                    .err()?;
                refused.to_string().contains("being deleted").then_some(())
            })
            .await;
            until("delete_worker again", || async {
                deployer.delete_worker(WORKER, OWNER).await.ok()
            })
            .await;
            let stopped = log.lock().unwrap().runs.len();
            activate_with_a_lagging_owner(&deployer, "lagging-1", &relays, owners[1]).await;
            assert_ne!(cron_actor(&client).await, next);
            consecutive(&runs(&log, stopped, 2).await);

            // Another Worker's deployment is refused before an actor is made for it.
            until("the refusal of another Worker's deployment", || async {
                let refused = harness::activate(&deployer, OWNER, "other", "minutely")
                    .await
                    .err()?;
                refused.to_string().contains("another Worker").then_some(())
            })
            .await;
            unmarked(&client, "other").await;

            // Nor is one recorded once the name has passed to another tenant, after the activation was allowed (#305).
            let key = deploy::deployment_key("passed").unwrap();
            let passed = Deployment {
                worker_id: "passed".into(),
                ..deployment(&["* * * * *"])
            };
            put(deploy::NAMESPACE, &key, passed.encode_to_vec()).await;
            let (_, claim) = until("the claim of a name that passes on", || async {
                deployer.claim(OWNER, "passed").await.ok()
            })
            .await;
            let racing = Arc::new(Raced {
                key: deploy::cron_key("passed").unwrap(),
                race: || {
                    Box::pin(async {
                        until("the name's next tenant", || async {
                            let deployer = deployer();
                            let at = deployer.delete_worker("passed", OWNER).await.ok()?;
                            deployer.free("passed", OWNER, at).await.ok()?;
                            deployer.claim("another", "passed").await.ok()
                        })
                        .await;
                    })
                },
                ran: AtomicBool::new(false),
            });
            let overtaken = deployer_with(racing.clone());
            until("the refusal at another tenant's name", || async {
                let activated = overtaken.activate("passed", "passed", &claim.activation);
                let refused = activated.await.err()?.to_string();
                refused.contains("another tenant").then_some(())
            })
            .await;
            assert!(racing.ran.load(Ordering::SeqCst), "the name passed on");
            unmarked(&client, "passed").await;

            // A deletion that lands between an activation's armed actor and its commit: it arms another.
            until("delete_worker before the race", || async {
                deployer.delete_worker(WORKER, OWNER).await.ok()
            })
            .await;
            let stopped = log.lock().unwrap().runs.len();
            let racing = Arc::new(Raced {
                key: deploy::active_key(WORKER).unwrap(),
                race: || {
                    Box::pin(async {
                        until("delete_worker inside an activation", || async {
                            deployer().delete_worker(WORKER, OWNER).await.ok()
                        })
                        .await;
                    })
                },
                ran: AtomicBool::new(false),
            });
            activate(&deployer_with(racing.clone()), "minutely").await;
            assert!(racing.ran.load(Ordering::SeqCst), "the deletion ran");
            consecutive(&runs(&log, stopped, 2).await);

            // An activation needs no answer from the actor once it is armed.
            Handle::current().kill(gateway.id());
            activate(&deployer, "even").await;
            Handle::current().restart(gateway.id());
            until("the schedules activated without a Gateway", || async {
                let log = log.lock().unwrap();
                (log.runs.last()?.cron == "*/2 * * * *").then_some(())
            })
            .await;

            // The armed actor is reused, so a topology nobody can read does not fail a deploy.
            put_as("broken", "infrastructure", &topology_key("eu"), b"?".into()).await;
            sleep(Duration::from_secs(1)).await;
            let (_, claim) = until("the claim", || async {
                deployer.claim(OWNER, WORKER).await.ok()
            })
            .await;
            // As its deploy leaves it before activating.
            let last = Deployment {
                replaces: claim.activation,
                ..deployment(&["* * * * *"])
            };
            let key = deploy::deployment_key("last").unwrap();
            put(deploy::NAMESPACE, &key, last.encode_to_vec()).await;
            until("a deploy without a topology", || async {
                deployer
                    .deploy(Deploy {
                        deployment_id: "last",
                        record: deployment(&["* * * * *"]),
                        files: &[bundle()],
                        wait: None,
                        activate: true,
                    })
                    .await
                    .ok()
            })
            .await;
            trace.push(format!("{:?}", log.lock().unwrap().runs));
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.set_time_limit(Duration::from_secs(7200));
        runtime.block_on(Box::pin(scenario()))
    })
    .join()
    .unwrap_or_else(|failure| {
        eprintln!(
            "Replay: BEDROCK_CRON_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test cron -- --nocapture"
        );
        std::panic::resume_unwind(failure)
    })
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_CRON_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3])
}

#[test]
fn cron_triggers_fire_once_per_due_time_and_seeds_replay() {
    for seed in seeds() {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("cron seed {seed}: {first:?}");
    }
}
