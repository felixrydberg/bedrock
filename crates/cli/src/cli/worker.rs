//! Workers, their deployments, hostnames and artifacts.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use bedrock_lib::actors::{self, ActorId, Kind};
use bedrock_lib::cdn::{self, File, Hash, PathRow};
use bedrock_lib::datasets::capabilities::{CDN, QUICKSILVER};
use bedrock_lib::deploy::{
    self, ASSETS, Binding, Claim, Deploy, Missing, NAMESPACE, Settings, State,
};
use bedrock_lib::{queue, records};
use clap::{Args, Subcommand};
use oxc_allocator::Allocator;
use oxc_parser::Parser;
use oxc_span::SourceType;
use prost::Message;
use reqwest::Method;
use serde_json::{Value, json};

use super::cluster::{Cluster, TRIES};
use super::decode::{self, Row};
use super::wrangler::{Consumer, Extra};
use super::{Answer, Body, Result, actor, api};

#[derive(Subcommand)]
pub enum Worker {
    /// Every Worker, or those of `--tenant`
    List,
    /// A Worker's active deployment, hostnames, cron actor and deployments, oldest first
    Get { worker: String },
    /// Uploads a script, assets or both as a new deployment and serves it, at `{worker}.{the Gateway's domain}`. While
    /// another tenant has that name, the Worker gets a unique one, `{worker}-{6 characters}`, and keeps it. With the ID of
    /// an earlier deployment, serves that one again: a rollback, which leaves the queues it consumes as they are
    Deploy(Box<Upload>),
    /// Deletes a Worker: its hostnames, cron actor and every deployment, except one made meanwhile, listed as `left`. Repeat
    /// it if it fails or is interrupted. Its Durable Objects stay, and so do the queues it consumes, listed as
    /// `still_consumer_of`: they keep naming it as their consumer
    Delete { worker: String },
    /// Also serves a deployed Worker at another hostname, such as your own domain; uploads nothing
    Route { worker: String, hostname: String },
    /// Stops serving the Worker at a hostname that `route` added
    Unroute { worker: String, hostname: String },
}

#[derive(Subcommand)]
pub enum Deployment {
    /// Every deployment, or those of one Worker, oldest first
    List { worker: Option<String> },
    /// A deployment's record and assets, and as `ready` whether both CDN holders of each artifact have it: never so in
    /// a cell with one CDN node
    Get { id: String },
    /// Deletes a deployment that is not active and releases its artifacts; repeat it if it fails, or if a deploy of it was
    /// still running and is killed
    Delete { id: String },
}

#[derive(Subcommand)]
pub enum Cdn {
    /// Every file, or those of one Worker: its deployment, path, SHA-256, size and type. A script has no path
    List { worker: Option<String> },
    /// Writes a file's bytes to stdout
    Get { sha256: String },
}

#[derive(Args, Default)]
pub struct Upload {
    /// The Worker's name; a new one is created. Every command takes the name you chose, also for a Worker that got a
    /// unique one
    pub(super) worker: String,
    /// One of the Worker's deployments, to serve again without an upload
    #[arg(conflicts_with_all = [
        "script", "assets", "assets_binding", "kv", "d1", "queue", "durable_object", "workflow", "var", "cron",
        "compatibility_date", "id", "upload_only",
    ])]
    pub(super) deployment: Option<String>,
    /// The Worker's bundled ES module
    #[arg(long, value_name = "FILE")]
    pub(super) script: Option<PathBuf>,
    /// Static assets
    #[arg(long, value_name = "DIR")]
    pub(super) assets: Option<PathBuf>,
    /// Binds the assets in `env`
    #[arg(long, value_name = "NAME", requires = "assets")]
    pub(super) assets_binding: Option<String>,
    /// A KV namespace, by title or ID
    #[arg(long, value_name = "NAME=NAMESPACE", value_parser = pair)]
    pub(super) kv: Vec<(String, String)>,
    /// A D1 database, by name or ID
    #[arg(long, value_name = "NAME=DATABASE", value_parser = pair)]
    pub(super) d1: Vec<(String, String)>,
    /// A queue to send to, by name or ID
    #[arg(long, value_name = "NAME=QUEUE", value_parser = pair)]
    pub(super) queue: Vec<(String, String)>,
    /// A Durable Object class the script exports; its namespace is created the first time
    #[arg(long, value_name = "NAME=CLASS", value_parser = pair)]
    pub(super) durable_object: Vec<(String, String)>,
    /// A workflow class the script exports; its namespace is created the first time
    #[arg(long, value_name = "NAME=CLASS", value_parser = pair)]
    pub(super) workflow: Vec<(String, String)>,
    /// A plain-text variable in `env`
    #[arg(long, value_name = "NAME=VALUE", value_parser = pair)]
    pub(super) var: Vec<(String, String)>,
    /// When to run the script's `scheduled()`, such as '*/5 * * * *'; may be repeated, as every binding may
    #[arg(long, value_name = "EXPRESSION")]
    pub(super) cron: Vec<String>,
    /// workerd's compatibility date [default: the sandbox's]
    #[arg(long, value_name = "YYYY-MM-DD")]
    pub(super) compatibility_date: Option<String>,
    /// The deployment's ID, to repeat a deploy that failed, unless another deployment is active: then deploy again
    /// without it, or with `--upload-only` [default: a new one]
    #[arg(long)]
    pub(super) id: Option<String>,
    /// Uploads the deployment without serving it
    #[arg(long)]
    pub(super) upload_only: bool,
    /// The tenant's API key, for what the deploy creates.
    #[arg(skip)]
    pub(super) key: Option<String>,
    /// What only a Wrangler configuration says.
    #[arg(skip)]
    pub(super) wrangler: Option<Extra>,
}

pub(super) fn pair(text: &str) -> std::result::Result<(String, String), String> {
    match text.split_once('=') {
        Some((name, value)) if !name.is_empty() => Ok((name.into(), value.into())),
        _ => Err("not NAME=VALUE".into()),
    }
}

/// `tenant` is the `--tenant` given, and `acting` the one to act for without it.
pub async fn workers(
    cluster: &Cluster,
    command: Worker,
    tenant: Option<String>,
    acting: String,
) -> Result<Answer> {
    match command {
        Worker::List => {
            let mut workers = summaries(&records(cluster).await?);
            if let Some(tenant) = tenant {
                workers.retain(|_, worker| worker["tenant"] == tenant.as_str());
            }
            Ok(json!(workers).into())
        }
        Worker::Get { worker } => {
            let mut workers = summaries(&records(cluster).await?);
            let id = meant(&workers, &worker, tenant.as_ref().unwrap_or(&acting));
            let mut found = workers
                .remove(&id)
                .ok_or_else(|| format!("no Worker {worker}"))?;
            found["worker"] = json!(id);
            Ok(found.into())
        }
        Worker::Deploy(upload) => {
            let Some(id) = &upload.deployment else {
                return deploy(cluster, *upload, acting).await;
            };
            let (worker, _) = owned(cluster, &upload.worker, tenant.as_deref(), &acting).await?;
            if let Some(tenant) = tenant {
                check_deployment_owner(cluster, id, &tenant).await?;
            }
            let deployer = cluster.deployer()?;
            let claim = match claim(cluster, &worker).await? {
                Some(claim) => claim,
                // From before names were claimed.
                None => {
                    let (_, record) = stored(cluster, id).await?;
                    deployer.claim(&record.owner, &worker).await?.1
                }
            };
            let revision = deployer.activate(&worker, id, &claim.activation).await?;
            Ok(json!({
                "worker": worker,
                "url": url(cluster, &worker),
                "deployment": id,
                "active": true,
                "revision": revision,
            })
            .into())
        }
        Worker::Delete { worker } => delete(cluster, &worker, tenant, acting).await,
        Worker::Route { worker, hostname } => {
            let (worker, owner) = owned(cluster, &worker, tenant.as_deref(), &acting).await?;
            let deployer = cluster.deployer()?;
            let revision = deployer.route(&hostname, &worker, &owner).await?;
            Ok(json!({ "worker": worker, "hostname": hostname, "revision": revision }).into())
        }
        Worker::Unroute { worker, hostname } => {
            let (worker, owner) = owned(cluster, &worker, tenant.as_deref(), &acting).await?;
            let deployer = cluster.deployer()?;
            let revision = deployer.unroute(&hostname, &worker, &owner).await?;
            Ok(json!({ "unrouted": hostname, "revision": revision }).into())
        }
    }
}

/// The ID of the Worker that `tenant` means by `name`: its own, also when that got a unique name, or else the one that is
/// called so.
pub(super) fn meant(workers: &BTreeMap<String, Value>, name: &str, tenant: &str) -> String {
    let theirs = |id: &str| {
        let found = workers.get(id);
        found.is_some_and(|worker| worker["tenant"] == tenant)
    };
    let unique = deploy::unique(tenant, name);
    if !theirs(name) && theirs(&unique) {
        unique
    } else {
        name.to_owned()
    }
}

/// The ID of the Worker meant by `name` and its tenant, refused when that is not `tenant`, the `--tenant` given. The
/// deployer checks the tenant again when it commits.
async fn owned(
    cluster: &Cluster,
    name: &str,
    tenant: Option<&str>,
    acting: &str,
) -> Result<(String, String)> {
    let workers = summaries(&records(cluster).await?);
    let id = meant(&workers, name, tenant.unwrap_or(acting));
    let found = workers.get(&id);
    if let Some(tenant) = tenant {
        belongs(&id, found, tenant)?;
    }
    let owner = found.and_then(|worker| worker["tenant"].as_str());
    let owner = owner.or(tenant).unwrap_or(acting).to_owned();
    Ok((id, owner))
}

/// Who holds the Worker ID `worker`, and its latest activation.
async fn claim(cluster: &Cluster, worker: &str) -> Result<Option<Claim>> {
    let key = String::from_utf8(deploy::claim_key(worker)?)?;
    let (_, bytes) = cluster.get(QUICKSILVER, NAMESPACE, &key).await?;
    Ok(bytes
        .map(|bytes| Claim::decode(bytes.as_slice()))
        .transpose()?)
}

/// Where the Gateway serves the hostname label `label`.
fn url(cluster: &Cluster, label: &str) -> Option<String> {
    let url = cluster.config.deployments_url.as_ref();
    url.map(|url| url.replace('*', label))
}

/// A record's owner never changes, so what this finds still holds at a later commit.
async fn check_deployment_owner(cluster: &Cluster, id: &str, tenant: &str) -> Result<()> {
    let (_, record) = stored(cluster, id).await?;
    if record.owner != tenant {
        return Err(format!("deployment {id} is not tenant {tenant}'s").into());
    }
    Ok(())
}

/// A Worker without a deployment is nobody's.
pub(super) fn belongs(
    worker: &str,
    found: Option<&Value>,
    tenant: &str,
) -> std::result::Result<(), String> {
    match found.and_then(|worker| worker["tenant"].as_str()) {
        Some(owner) if owner != tenant => Err(format!(
            "Worker {worker} belongs to tenant {owner}, not {tenant}"
        )),
        _ => Ok(()),
    }
}

/// The hostnames of a Worker without an active deployment: only an interrupted delete leaves them, and one from before names
/// were claimed left the name free too (#305).
pub(super) fn abandoned(worker: &Value) -> Option<&Value> {
    let left = worker["hostnames"]
        .as_array()
        .is_some_and(|h| !h.is_empty());
    (worker["active"].is_null() && left).then(|| &worker["hostnames"])
}

pub(super) async fn records(cluster: &Cluster) -> Result<Vec<Row>> {
    Ok(oldest_first(
        cluster.rows(QUICKSILVER, NAMESPACE, "").await?.1,
    ))
}

/// Deployments in the order their files were published, the unpublished last. IDs are random, but every publish gets a
/// later CDN revision.
pub(super) fn oldest_first(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort_by_key(|row| {
        let revision = row.value["cdn_revision"].as_u64();
        revision.map(|revision| (revision == 0, revision))
    });
    rows
}

/// Each Worker that is claimed or has a deployment, hostname, active pointer or cron actor. Its tenant is the one that
/// claimed it. One from before names were claimed is its active deployment's, or without one any deployment's.
pub(super) fn summaries(rows: &[Row]) -> BTreeMap<String, Value> {
    let mut workers = BTreeMap::new();
    for row in rows.iter().filter(|row| !row.deleted()) {
        let (worker, field) = match row.kind {
            "deployment" => (row.value["worker"].as_str(), "deployments"),
            "host" => (row.value.as_str(), "hostnames"),
            // `worker/{id}/active` and `worker/{id}/cron`.
            "worker" | "claim" => (row.key.split('/').nth(1), row.id()),
            _ => continue,
        };
        let Some(worker) = worker else { continue };
        let entry = workers.entry(worker.to_owned()).or_insert_with(|| {
            json!({ "tenant": null, "active": null, "cron": null, "hostnames": [], "deployments": [] })
        });
        if row.kind != "claim" {
            match &mut entry[field] {
                Value::Array(ids) => ids.push(row.id().into()),
                pointer => *pointer = row.value.clone(),
            }
        }
        if row.tenant.is_some() {
            entry["tenant"] = json!(row.tenant);
        }
    }
    for row in rows.iter().filter(|row| row.kind == "deployment") {
        let worker = row.value["worker"].as_str();
        if let Some(entry) = worker.and_then(|worker| workers.get_mut(worker))
            && row.tenant.is_some()
            && entry["active"] == row.id()
        {
            entry["tenant"] = json!(row.tenant);
        }
    }
    for row in rows.iter().filter(|row| row.kind == "claim") {
        let worker = row.key.split('/').nth(1);
        if let Some(entry) = worker.and_then(|worker| workers.get_mut(worker)) {
            entry["tenant"] = json!(row.tenant);
        }
    }
    workers
}

/// Creates the KV namespaces, databases and queues that `upload` names and `tenant` does not have, and returns them as
/// `{kind} {name}`.
async fn create(
    cluster: &Cluster,
    upload: &Upload,
    consumers: &[Consumer],
    tenant: &str,
) -> Result<Vec<String>> {
    let (_, rows) = cluster.rows(QUICKSILVER, actors::NAMESPACE, "").await?;
    let names = |pairs: &[(String, String)]| pairs.iter().map(|(_, name)| name.clone()).collect();
    let mut queues: BTreeSet<_> = names(&upload.queue);
    for consumer in consumers {
        queues.insert(consumer.queue.clone());
        queues.extend(consumer.dead_letter_queue.clone());
    }
    consumable(&rows, consumers, &upload.worker, tenant)?;
    let wanted = [
        ("kv", "storage/kv/namespaces", "title", names(&upload.kv)),
        ("d1", "d1/database", "name", names(&upload.d1)),
        ("queue", "queues", "queue_name", queues),
    ];
    // Every name before the first request, so that a deploy that is refused leaves nothing behind.
    let mut missing = Vec::new();
    for (kind, path, field, names) in wanted {
        for name in names {
            if !records::is_name(&name) {
                return Err(format!("{name:?} cannot be the name of a {kind}").into());
            }
            // The ID of a database or queue that is gone is an error, not a name for a new one. One of a KV namespace is a
            // title: the IDs in a Cloudflare project look the same.
            if ActorId::hash_of(&name).is_ok() {
                resource(cluster, kind, tenant, &name).await?;
            } else if named(&rows, kind, tenant, &name)?.is_none() {
                missing.push((kind, path, field, name));
            }
        }
    }
    let mut created = Vec::new();
    for (kind, path, field, name) in missing {
        let body = json!({ field: name });
        request(cluster, Method::POST, path, tenant, &body, &upload.key)
            .await
            .map_err(|e| format!("creating {kind} {name}: {e}"))?;
        created.push(format!("{kind} {name}"));
    }
    Ok(created)
}

/// Refuses a queue that another Worker consumes, one with two consumers in the configuration, and one that is its own
/// dead-letter queue, also when it is once given by name and once by ID.
pub(super) fn consumable(
    rows: &[Row],
    consumers: &[Consumer],
    worker: &str,
    tenant: &str,
) -> std::result::Result<(), String> {
    let mut seen = BTreeSet::new();
    for consumer in consumers {
        let queue = &consumer.queue;
        let id = named(rows, "queue", tenant, queue)?;
        if !seen.insert(id.clone().unwrap_or_else(|| queue.clone())) {
            return Err(format!("queue {queue} has two consumers"));
        }
        // One that does not exist yet has only its name, which the configuration's own check compares.
        let Some(id) = id else {
            continue;
        };
        if let Some(name) = &consumer.dead_letter_queue
            && named(rows, "queue", tenant, name)?.as_ref() == Some(&id)
        {
            return Err(format!("queue {queue} is its own dead_letter_queue"));
        }
        let row = rows.iter().find(|r| r.kind == "queue" && r.id() == id);
        let now = row.and_then(|row| row.value["consumer"]["worker"].as_str());
        only_consumer(queue, now, worker)?;
    }
    Ok(())
}

async fn request(
    cluster: &Cluster,
    method: Method,
    path: &str,
    tenant: &str,
    body: &Value,
    key: &Option<String>,
) -> Result<()> {
    let body = Some(body.to_string().into_bytes());
    let answer = api(cluster, method, path, tenant, body, key.clone()).await?;
    match answer.body {
        _ if answer.ok => Ok(()),
        Body::Json(value) => Err(value["errors"].to_string().into()),
        Body::Bytes(bytes) => Err(String::from_utf8_lossy(&bytes).into()),
    }
}

/// Refuses a queue whose consumer, `now`, is another Worker.
fn only_consumer(queue: &str, now: Option<&str>, worker: &str) -> std::result::Result<(), String> {
    match now {
        Some(other) if other != worker => {
            Err(format!("queue {queue} already has the consumer {other}"))
        }
        _ => Ok(()),
    }
}

/// Makes `wanted` the consumer of `queue`, whose ID is `id`, and keeps the rest of the queue as it is. Refused once
/// another deployment of `worker` than `deployment`, active at `revision`, is: the queue then has that one's settings.
// ponytail: the check and the write are two commits, so a deploy that activates between them can still lose its settings;
// closing that takes the deployment's ID in the queue's record.
async fn consume(
    cluster: &Cluster,
    queue: &str,
    id: &str,
    wanted: &queue::Consumer,
    (worker, deployment, revision): (&str, &str, u64),
) -> Result<()> {
    let mut tries = 1;
    loop {
        let (was, _) = queue::read(&cluster.client, id, 0).await?;
        let error = match was {
            Some(was) => {
                let now = was
                    .consumer
                    .as_ref()
                    .map(|consumer| consumer.worker.as_str());
                only_consumer(queue, now, &wanted.worker)?;
                let record = queue::Queue {
                    consumer: Some(wanted.clone()),
                    ..was.clone()
                };
                // After the queue's read: what a later deployment wrote since makes the update fail. The update also runs
                // when it changes nothing, as `was` may come from a replica that is behind.
                match deploy::active(&cluster.client, worker, revision).await {
                    Ok(active) if active.as_deref() != Some(deployment) => {
                        return Err(format!("deployment {deployment} is no longer active").into());
                    }
                    Ok(_) => {
                        // Not through the Gateway, whose API replaces whatever is there by then.
                        let writes = cluster.writes();
                        let update =
                            queue::update(&cluster.client, &writes, id, &record, Some(&was));
                        match update.await {
                            Ok(()) => return Ok(()),
                            Err(error) => error.to_string(),
                        }
                    }
                    // The replica that answered may not have reached `revision`.
                    Err(status) => status.to_string(),
                }
            }
            // One created just now may not have reached the replica that answered.
            None => format!("queue {queue} is gone"),
        };
        if tries == TRIES {
            return Err(error.into());
        }
        tries += 1;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The modules of Node's library, which workerd has with and without `node:`.
const NODE: [&str; 42] = [
    "assert",
    "async_hooks",
    "buffer",
    "child_process",
    "cluster",
    "console",
    "constants",
    "crypto",
    "dgram",
    "diagnostics_channel",
    "dns",
    "domain",
    "events",
    "fs",
    "http",
    "http2",
    "https",
    "inspector",
    "module",
    "net",
    "os",
    "path",
    "perf_hooks",
    "process",
    "punycode",
    "querystring",
    "readline",
    "repl",
    "stream",
    "string_decoder",
    "sys",
    "timers",
    "tls",
    "trace_events",
    "tty",
    "url",
    "util",
    "v8",
    "vm",
    "wasi",
    "worker_threads",
    "zlib",
];

/// Refuses a script that no sandbox can start, before anything is published: it gets this one module, so an import of any
/// other fails. The cluster refuses to activate one that fails otherwise (#303).
pub(super) fn startable(script: &[u8]) -> std::result::Result<(), String> {
    let text = std::str::from_utf8(script).map_err(|_| "it is not UTF-8")?;
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, text, SourceType::mjs()).parse();
    if let Some(error) = parsed.errors.first() {
        let at = error
            .labels
            .iter()
            .flatten()
            .next()
            .map_or(0, |label| label.offset());
        let line = text.bytes().take(at).filter(|byte| *byte == b'\n').count() + 1;
        return Err(format!("line {line}: {error}"));
    }
    let built_in = |name: &str| {
        let node = name
            .split('/')
            .next()
            .is_some_and(|name| NODE.contains(&name));
        node || name.starts_with("node:") || name.starts_with("cloudflare:")
    };
    let modules = parsed.module_record.requested_modules.keys();
    match modules
        .map(|name| name.as_str())
        .filter(|name| !built_in(name))
        .min()
    {
        Some(name) => Err(format!(
            "it imports {name:?}, and Bedrock deploys one JavaScript module: bundle what it imports into it"
        )),
        None => Ok(()),
    }
}

/// Refuses settings that only the services would refuse, once the deploy has created or activated something.
pub(super) fn check(
    upload: &Upload,
    settings: &Settings,
    today: &str,
) -> std::result::Result<(), String> {
    let mut names = BTreeSet::new();
    let pairs = [
        &upload.kv,
        &upload.d1,
        &upload.queue,
        &upload.durable_object,
        &upload.workflow,
        &upload.var,
    ];
    let bound = pairs.into_iter().flatten().map(|(name, _)| name);
    let mut bound = bound.chain(&upload.assets_binding);
    if let Some(name) = bound.find(|name| !names.insert(*name)) {
        return Err(format!("{name} is the name of two bindings or variables"));
    }
    if !settings.crons.is_empty() && upload.script.is_none() {
        return Err("a cron schedule needs a script to run".into());
    }
    let date = &settings.compatibility_date;
    if deploy::is_date(date) && date.as_str() > today {
        return Err(format!("the compatibility date {date} is in the future"));
    }
    let record = deploy::Deployment {
        settings: settings.encode_to_vec(),
        ..Default::default()
    };
    (record.settings().map(drop)).map_err(|status| status.message().into())
}

pub async fn deploy(cluster: &Cluster, mut upload: Upload, tenant: String) -> Result<Answer> {
    if let Some(id) = &upload.id {
        deploy::deployment_key(id)?;
    }
    let wrangler = upload.wrangler.take();
    let activate = !upload.upload_only;

    let mut files = Vec::new();
    if let Some(script) = &upload.script {
        let bytes = read(script)?;
        startable(&bytes).map_err(|e| format!("{}: {e}", script.display()))?;
        files.push(File::new(None, "application/javascript", bytes));
    }
    if let Some(root) = &upload.assets {
        assets(root, &mut files)?;
    }
    if files.is_empty() {
        return Err(
            "nothing to deploy: pass --script, --assets or both, or a deployment's ID".into(),
        );
    }

    deploy::bundle_of(&files)?;

    let region = &cluster.config.location.region;
    let mut settings = Settings {
        bindings: Vec::new(),
        vars: upload.var.iter().cloned().collect(),
        compatibility_date: upload.compatibility_date.take().unwrap_or_default(),
        cron_region: if upload.cron.is_empty() {
            String::new()
        } else {
            region.clone()
        },
        crons: std::mem::take(&mut upload.cron),
        limits: wrangler.as_ref().and_then(|extra| extra.limits),
    };
    let now = i64::try_from(bedrock_lib::wall_ms())?;
    let today = chrono::DateTime::from_timestamp_millis(now).ok_or("the clock is wrong")?;
    check(&upload, &settings, &today.date_naive().to_string())?;

    // What the deploy creates names the Worker by the ID that this gives it.
    let deployer = cluster.deployer()?;
    let (worker, _) = deployer.claim(&tenant, &upload.worker).await?;
    let rows = records(cluster).await?;
    let existing = summaries(&rows).remove(&worker);
    if let Some(hostnames) = existing.as_ref().and_then(abandoned) {
        return Err(format!("a deleted Worker {worker} left the hostnames {hostnames}, which would serve this one: run `worker delete {}` first", upload.worker).into());
    }
    let serving = existing.as_ref().and_then(|found| found["active"].as_str());

    let created = match &wrangler {
        Some(extra) => create(cluster, &upload, &extra.consumers, &tenant).await?,
        None => Vec::new(),
    };

    let bindings = &mut settings.bindings;
    for (kind, pairs) in [
        ("kv", upload.kv),
        ("d1", upload.d1),
        ("queue", upload.queue),
    ] {
        for (name, wanted) in pairs {
            let id = resource(cluster, kind, &tenant, &wanted).await?;
            let mut binding = Binding {
                name,
                ..Default::default()
            };
            match kind {
                "kv" => binding.kv = id,
                "d1" => binding.d1 = id,
                _ => binding.queue = id,
            }
            bindings.push(binding);
        }
    }
    let classes = [
        (Kind::Do, upload.durable_object),
        (Kind::Workflow, upload.workflow),
    ];
    let mut namespaces = BTreeMap::new();
    for (kind, pairs) in classes {
        for (name, class) in pairs {
            let (id, region) = actor::namespace(cluster, &tenant, &worker, &class, kind).await?;
            namespaces.insert(class, id.clone());
            let mut binding = Binding {
                name,
                region,
                ..Default::default()
            };
            match kind {
                Kind::Do => binding.durable_object = id,
                _ => binding.workflow = id,
            }
            bindings.push(binding);
        }
    }
    bindings.extend(upload.assets_binding.map(|name| Binding {
        name,
        assets: true,
        ..Default::default()
    }));

    const INDEX: &str = "index.html";
    let index = files.iter().any(|f| f.path.as_deref() == Some(INDEX));
    let (missing, fallback) = match (&upload.script, index, &wrangler) {
        (_, _, Some(Extra { spa: true, .. })) => (Missing::Fallback, INDEX),
        (Some(_), ..) => (Missing::Worker, ""),
        (None, true, None) => (Missing::Fallback, INDEX),
        (None, ..) => (Missing::NotFound, ""),
    };
    let Extra {
        worker_first,
        consumers,
        preview_urls,
        ignored,
        ..
    } = wrangler.unwrap_or_default();
    // By ID from here on, as the bindings are: a queue made later under the same name is another one.
    let mut consuming = Vec::new();
    for consumer in &consumers {
        let queue = resource(cluster, "queue", &tenant, &consumer.queue).await?;
        let dead_letter_queue = match &consumer.dead_letter_queue {
            Some(name) => resource(cluster, "queue", &tenant, name).await?,
            None => String::new(),
        };
        let wanted = consumer.record(&upload.worker, dead_letter_queue);
        consuming.push((&consumer.queue, queue, wanted));
    }
    let id = upload.id.unwrap_or_else(bedrock_lib::uuid);
    let request = Deploy {
        deployment_id: &id,
        record: deploy::Deployment {
            worker_id: worker.clone(),
            missing: missing as i32,
            fallback: fallback.into(),
            settings: settings.encode_to_vec(),
            worker_first,
            preview_urls,
            owner: tenant.clone(),
            ..Default::default()
        },
        files: &files,
        wait: None,
        activate,
    };
    let revision = match deployer.deploy(request).await {
        Ok(revision) => revision,
        Err(e) => {
            let (deleted, live, replaces) = (stored(cluster, &id).await)
                .map(|(row, record)| {
                    let live = record.state == State::Live as i32;
                    (row.deleted(), live, record.replaces)
                })
                .unwrap_or_default();
            let left = format!("`deployment delete {id}` removes what this one left");
            let now = claim(cluster, &worker).await.ok().flatten();
            let next = if deleted {
                // The delete did not see what this published after it.
                match deployer.delete(&worker, &id, &files).await {
                    Ok(_) => "its files are released; deploy again without --id".to_owned(),
                    Err(e) => format!("releasing its files: {e}; {left}"),
                }
            } else if live && now.is_some_and(|claim| claim.activation != replaces) {
                format!("`worker deploy {} {id}` serves it; {left}", upload.worker)
            } else if matches!(e, cdn::Error::Invalid(_)) {
                "fix that and deploy again without --id".to_owned()
            } else {
                format!("repeat it with --id {id}")
            };
            return Err(format!("deployment {id}: {e}; {next}").into());
        }
    };
    // Not before: a message sent to a Worker that is not there uses up its retries.
    let mut failed = BTreeMap::new();
    for (name, queue, wanted) in &consuming {
        if let Err(error) = consume(
            cluster,
            name,
            queue,
            wanted,
            (worker.as_str(), id.as_str(), revision),
        )
        .await
        {
            failed.insert(name, error.to_string());
        }
    }
    if !failed.is_empty() {
        eprintln!(
            "error: {worker} is live but does not consume every queue as configured; unless another deployment is active now, finish with `deploy --id {id}`"
        );
    }
    // The active deployment's setting counts, for its own tenant's.
    let previews = if activate {
        preview_urls
    } else {
        (rows.iter())
            .filter(|row| row.kind == "deployment" && Some(row.id()) == serving)
            .any(|row| row.tenant.as_ref() == Some(&tenant) && row.value["preview_urls"] == true)
    };
    let preview_url = url(cluster, &id).filter(|_| previews && deploy::is_id(&id));
    let body = json!({
        "worker": worker,
        "url": url(cluster, &worker),
        "deployment": id,
        "preview_url": preview_url,
        "active": activate || serving == Some(id.as_str()),
        "files": files.iter().map(|f| json!({
            "path": f.path,
            "sha256": f.sha256.to_string(),
            "size": f.size,
            "content_type": f.content_type,
        })).collect::<Vec<_>>(),
        "created": created,
        "ignored": ignored,
        "actor_namespaces": namespaces,
        "failed_consumers": failed,
        "revision": revision,
    });
    Ok(Answer {
        ok: failed.is_empty(),
        ..body.into()
    })
}

/// Each deployment's files, from the CDN's path rows and, for one without a path, its ref key.
pub(super) fn files(kept: &[Row], deployments: &[Row]) -> Vec<Value> {
    let workers: BTreeMap<_, _> = (deployments.iter())
        .filter(|row| row.kind == "deployment")
        .map(|row| (row.id(), &row.value["worker"]))
        .collect();
    let mut files = Vec::new();
    let mut with_path = BTreeSet::new();
    for row in kept.iter().filter(|row| row.kind == "path") {
        let mut parts = row.key.splitn(3, '/').skip(1);
        let (Some(deployment), Some(path)) = (parts.next(), parts.next()) else {
            continue;
        };
        with_path.insert((row.value["sha256"].as_str(), deployment));
        let mut file = row.value.clone();
        file["path"] = path.into();
        file["deployment"] = deployment.into();
        file["worker"] = json!(workers.get(deployment));
        files.push(file);
    }
    for row in kept.iter().filter(|row| row.kind == "ref") {
        let (deployment, sha256) = (row.id(), row.key.split('/').nth(1));
        if !with_path.contains(&(sha256, deployment)) {
            files.push(json!({
                "path": null,
                "sha256": sha256,
                "deployment": deployment,
                "worker": workers.get(deployment),
            }));
        }
    }
    files
}

/// The ID of `tenant`'s `kind` that `wanted` names.
async fn resource(cluster: &Cluster, kind: &str, tenant: &str, wanted: &str) -> Result<String> {
    let mut tries = 1;
    loop {
        let (_, rows) = cluster.rows(QUICKSILVER, actors::NAMESPACE, "").await?;
        match named(&rows, kind, tenant, wanted) {
            // One created just now may not have reached the replica that answered.
            Ok(None) if tries < TRIES => {
                tries += 1;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            found => {
                let missing =
                    || format!("tenant {tenant} has no {kind} {wanted}; see `actor list`");
                return Ok(found?.ok_or_else(missing)?);
            }
        }
    }
}

/// An ID goes before a name; a name that several have is refused.
pub(super) fn named(
    rows: &[Row],
    kind: &str,
    tenant: &str,
    wanted: &str,
) -> std::result::Result<Option<String>, String> {
    let owned = || (rows.iter()).filter(|r| r.kind == kind && r.tenant.as_deref() == Some(tenant));
    if owned().any(|row| row.id() == wanted) {
        return Ok(Some(wanted.into()));
    }
    let field = if kind == "kv" { "title" } else { "name" };
    let mut ids = owned()
        .filter(|row| row.value[field] == wanted)
        .map(Row::id);
    match (ids.next(), ids.next()) {
        (Some(_), Some(_)) => Err(format!("several {kind} are named {wanted}; pass an ID")),
        (id, _) => Ok(id.map(String::from)),
    }
}

pub(super) fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()).into())
}

/// Adds the files under `root`, by their paths below it.
pub(super) fn assets(root: &Path, files: &mut Vec<File>) -> Result<()> {
    // Published as they are, they would show what they hide, or the server's code.
    for name in [".assetsignore", "_headers", "_redirects", "_worker.js"] {
        if root.join(name).exists() {
            return Err(format!("Bedrock does not apply {name} in the assets").into());
        }
    }
    let real = std::fs::canonicalize(root).map_err(|e| format!("{}: {e}", root.display()))?;
    assets_in(root, &real, root, files)
}

/// `real` is what `root` is without links.
fn assets_in(root: &Path, real: &Path, dir: &Path, files: &mut Vec<File>) -> Result<()> {
    let entries = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    for entry in entries {
        let path = entry?.path();
        let target =
            std::fs::canonicalize(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        if !target.starts_with(real) {
            return Err(format!("{} links to a file outside the assets", path.display()).into());
        }
        if path.is_dir() {
            assets_in(root, real, &path, files)?;
            continue;
        }
        let parts = path.strip_prefix(root)?.iter();
        let parts: Option<Vec<_>> = parts.map(|part| part.to_str()).collect();
        let name = parts.ok_or_else(|| format!("{} is not UTF-8", path.display()))?;
        files.push(File::new(
            Some(name.join("/")),
            content_type(&path),
            read(&path)?,
        ));
    }
    Ok(())
}

// ponytail: the types browsers need to render a page; add the `mime_guess` crate when others matter.
fn content_type(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js" | "mjs") => "application/javascript",
        Some("json") => "application/json",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("txt") => "text/plain; charset=utf-8",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("ico") => "image/x-icon",
        Some("woff2") => "font/woff2",
        Some("pdf") => "application/pdf",
        Some("wasm") => "application/wasm",
        Some("xml") => "application/xml",
        _ => "application/octet-stream",
    }
}

/// The active deployment first, so nothing reaches the Worker while the rest goes. A hostname is added only while there
/// is one, so none is missed after that. The name goes last, so what an interrupted delete leaves passes to nobody. A
/// repeat deletes what is left.
async fn delete(
    cluster: &Cluster,
    name: &str,
    tenant: Option<String>,
    acting: String,
) -> Result<Answer> {
    let rows = records(cluster).await?;
    let mut workers = summaries(&rows);
    let worker = &meant(&workers, name, tenant.as_ref().unwrap_or(&acting));
    let found = workers.remove(worker);
    let (_, kept) = cluster.rows(CDN, ASSETS, "").await?;
    let listed = listed(worker, &rows, &kept);
    if found.is_none() && listed.is_empty() {
        return Err(format!("no Worker {worker}").into());
    }
    // What is deleted below is what this read found, so its owner counts, not that of another read.
    if let Some(tenant) = &tenant {
        belongs(worker, found.as_ref(), tenant)?;
    }
    let owner = found.as_ref().and_then(|found| found["tenant"].as_str());
    let owner = owner.or(tenant.as_deref()).unwrap_or(&acting);
    let deployer = cluster.deployer()?;
    let revision = deployer.delete_worker(worker, owner).await?;
    let (_, hosts) = (cluster.list(QUICKSILVER, NAMESPACE, "host/", revision)).await?;
    for (key, _) in hosts.iter().filter(|(_, of)| of == worker.as_bytes()) {
        let hostname = std::str::from_utf8(&key["host/".len()..])?;
        deployer.unroute(hostname, worker, owner).await?;
    }
    for id in &listed {
        (release(cluster, id).await)
            .map_err(|e| format!("deployment {id}: {e}; repeat this to finish"))?;
    }
    // From that revision on, the read shows every deployment that it took offline.
    let (_, entries) = (cluster.list(QUICKSILVER, NAMESPACE, "deployment/", revision)).await?;
    let rows: Vec<_> = (entries.iter())
        .map(|(key, value)| decode::row(QUICKSILVER, NAMESPACE, key, value))
        .collect();
    let left = unlisted(&rows, worker, &listed);
    if left.is_empty() {
        deployer.free(worker, owner).await?;
    } else {
        eprintln!("error: {worker} was deployed again meanwhile; repeat this to delete that too");
    }
    let (_, rows) = cluster.rows(QUICKSILVER, actors::NAMESPACE, "").await?;
    let queues = (rows.iter())
        .filter(|row| row.kind == "queue" && row.tenant.as_deref() == Some(owner))
        .filter(|row| {
            let consumer = row.value["consumer"]["worker"].as_str();
            consumer.is_some_and(|name| name == worker || deploy::unique(owner, name) == *worker)
        })
        .map(|row| &row.value["name"]);
    let queues: Vec<_> = queues.collect();
    let body =
        json!({ "deleted": worker, "was": found, "still_consumer_of": queues, "left": left });
    Ok(Answer {
        ok: left.is_empty(),
        ..body.into()
    })
}

/// The Worker's deployments, and those already marked deleted of which the CDN still keeps files: a delete stopped before
/// it released them.
pub(super) fn listed(worker: &str, deployments: &[Row], kept: &[Row]) -> Vec<String> {
    let files = files(kept, deployments);
    let unreleased: BTreeSet<_> = (files.iter())
        .filter_map(|file| file["deployment"].as_str())
        .collect();
    (deployments.iter())
        .filter(|row| row.kind == "deployment" && row.value["worker"] == worker)
        .filter(|row| !row.deleted() || unreleased.contains(row.id()))
        .map(|row| row.id().to_owned())
        .collect()
}

/// The Worker's deployments that are not among `listed`.
pub(super) fn unlisted<'a>(rows: &'a [Row], worker: &str, listed: &[String]) -> Vec<&'a str> {
    (rows.iter())
        .filter(|row| row.kind == "deployment" && !row.deleted() && row.value["worker"] == worker)
        .map(Row::id)
        .filter(|id| listed.iter().all(|listed| listed != id))
        .collect()
}

pub async fn deployments(
    cluster: &Cluster,
    command: Deployment,
    tenant: Option<String>,
) -> Result<Answer> {
    match command {
        Deployment::List { worker } => {
            let mut rows = records(cluster).await?;
            rows.retain(|row| {
                let wanted = worker.as_ref();
                row.kind == "deployment" && wanted.is_none_or(|w| row.value["worker"] == w.as_str())
            });
            let rows: Vec<_> = rows.into_iter().map(Value::from).collect();
            Ok(json!({ "deployments": rows }).into())
        }
        Deployment::Get { id } => {
            let (row, record) = stored(cluster, &id).await?;
            let files = artifacts(cluster, &id, &record).await?;
            let mut hashes: Vec<Hash> = files.iter().map(|f| f.sha256).collect();
            hashes.sort_unstable();
            hashes.dedup();
            // An error is not "no": the CDN may be unreachable.
            let ready = match cdn::ready(&cluster.client, &hashes).await {
                Ok(ready) => json!(ready),
                Err(status) => json!({ "error": status.to_string() }),
            };
            let assets: BTreeMap<_, _> = (files.iter())
                .filter_map(|f| {
                    let hash = f.sha256.to_string();
                    let asset =
                        json!({ "sha256": hash, "size": f.size, "content_type": f.content_type });
                    Some((f.path.clone()?, asset))
                })
                .collect();
            let mut body = Value::from(row);
            body["assets"] = json!(assets);
            body["ready"] = ready;
            Ok(body.into())
        }
        Deployment::Delete { id } => {
            if let Some(tenant) = tenant {
                check_deployment_owner(cluster, &id, &tenant).await?;
            }
            let revision = release(cluster, &id).await?;
            Ok(json!({ "deleted": id, "cdn_revision": revision }).into())
        }
    }
}

async fn stored(cluster: &Cluster, id: &str) -> Result<(Row, deploy::Deployment)> {
    let key = String::from_utf8(deploy::deployment_key(id)?)?;
    let (_, bytes) = cluster.get(QUICKSILVER, NAMESPACE, &key).await?;
    let bytes = bytes.ok_or_else(|| format!("no deployment {id}"))?;
    let record = deploy::Deployment::decode(bytes.as_slice())?;
    let row = decode::row(QUICKSILVER, NAMESPACE, key.as_bytes(), &bytes);
    Ok((row, record))
}

async fn release(cluster: &Cluster, id: &str) -> Result<u64> {
    let (_, record) = stored(cluster, id).await?;
    let files = artifacts(cluster, id, &record).await?;
    if files.is_empty() && record.state == State::Deleted as i32 {
        return Ok(record.cdn_revision);
    }
    let deployer = cluster.deployer()?;
    Ok(deployer.delete(&record.worker_id, id, &files).await?)
}

/// What the CDN keeps for the deployment, without the bytes: an asset for each path row, and the rest without a path.
// ponytail: scans every deployment's ref keys, which are by artifact; an index by deployment if a cluster has many.
async fn artifacts(cluster: &Cluster, id: &str, record: &deploy::Deployment) -> Result<Vec<File>> {
    let file = |path: Option<String>, content_type: String, sha256, size| File {
        sha256,
        size,
        ..File::new(path, content_type, Vec::<u8>::new())
    };
    let prefix = format!("path/{id}/");
    let at = record.cdn_revision;
    let (_, paths) = cluster.list(CDN, ASSETS, &prefix, at).await?;
    let (_, refs) = cluster.list(CDN, ASSETS, "ref/", at).await?;
    let mut files = Vec::new();
    for (key, value) in &paths {
        let path = String::from_utf8(key[prefix.len()..].to_vec())?;
        let row = PathRow::decode(value)?;
        files.push(file(Some(path), row.content_type, row.sha256, row.size));
    }
    let retained = refs.iter().filter_map(|(key, _)| {
        let (hash, deployment) = std::str::from_utf8(key)
            .ok()?
            .strip_prefix("ref/")?
            .split_once('/')?;
        (deployment == id).then(|| Hash::parse(hash))?
    });
    for hash in retained.chain(record.bundle()) {
        if files.iter().all(|f| f.sha256 != hash) {
            files.push(file(None, String::new(), hash, 0));
        }
    }
    Ok(files)
}

pub async fn cdn(cluster: &Cluster, command: Cdn) -> Result<Answer> {
    let sha256 = match command {
        Cdn::Get { sha256 } => sha256,
        Cdn::List { worker } => {
            let (revision, kept) = cluster.rows(CDN, ASSETS, "").await?;
            let mut files = files(&kept, &records(cluster).await?);
            files.retain(|file| {
                (worker.as_ref()).is_none_or(|worker| file["worker"] == worker.as_str())
            });
            return Ok(json!({ "revision": revision, "files": files }).into());
        }
    };
    let hash = decode::hash(&sha256)?;
    let bytes = cdn::get_artifact_whole(&cluster.client, &hash).await?;
    let bytes = bytes.ok_or_else(|| format!("no artifact {sha256}"))?;
    Ok(Answer {
        body: Body::Bytes(bytes.into()),
        ok: true,
    })
}
