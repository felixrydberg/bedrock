//! Workers, their deployments, hostnames and artifacts.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use bedrock_lib::actors::{self, Kind};
use bedrock_lib::cdn::{self, File, Hash, PathRow};
use bedrock_lib::datasets::capabilities::{CDN, QUICKSILVER};
use bedrock_lib::deploy::{self, ASSETS, Binding, Deploy, Missing, NAMESPACE, Settings, State};
use clap::{Args, Subcommand};
use prost::Message;
use serde_json::{Value, json};

use super::cluster::Cluster;
use super::decode::{self, Row};
use super::{Answer, Body, Result, actor};

#[derive(Subcommand)]
pub enum Worker {
    /// Every Worker, or those of `--tenant`
    List,
    /// A Worker's active deployment, hostnames, cron actor and deployments
    Get { worker: String },
    /// Uploads a script, assets or both as a new deployment and makes it live, at `{worker}.{the Gateway's domain}`
    Deploy(Box<Upload>),
    /// Makes one of the Worker's deployments active: an earlier one is a rollback
    Activate { worker: String, deployment: String },
    /// Deletes a Worker: its hostnames, cron actor and every deployment. Its Durable Objects stay
    Delete { worker: String },
    /// Also serves a deployed Worker at another hostname, such as your own domain; uploads nothing
    Route { worker: String, hostname: String },
    /// Stops serving the Worker at a hostname that `route` added
    Unroute { worker: String, hostname: String },
}

#[derive(Subcommand)]
pub enum Deployment {
    /// Every deployment, or those of one Worker
    List { worker: Option<String> },
    /// A deployment's record and assets, and as `ready` whether both CDN holders of each artifact have it: never so in
    /// a cell with one CDN node
    Get { id: String },
    /// Deletes a deployment that is not active and releases its artifacts; repeat it if it fails
    Delete { id: String },
}

#[derive(Subcommand)]
pub enum Cdn {
    /// Every file, or those of one Worker: its deployment, path, SHA-256, size and type. A script has no path
    List { worker: Option<String> },
    /// Writes a file's bytes to stdout
    Get { sha256: String },
}

#[derive(Args)]
pub struct Upload {
    /// The Worker's name; a new one is created
    worker: String,
    /// The Worker's bundled ES module
    #[arg(long, value_name = "FILE")]
    script: Option<PathBuf>,
    /// Static assets
    #[arg(long, value_name = "DIR")]
    assets: Option<PathBuf>,
    /// Binds the assets in `env`
    #[arg(long, value_name = "NAME", requires = "assets")]
    assets_binding: Option<String>,
    /// A KV namespace, by title or ID
    #[arg(long, value_name = "NAME=NAMESPACE", value_parser = pair)]
    kv: Vec<(String, String)>,
    /// A D1 database, by name or ID
    #[arg(long, value_name = "NAME=DATABASE", value_parser = pair)]
    d1: Vec<(String, String)>,
    /// A queue to send to, by name or ID
    #[arg(long, value_name = "NAME=QUEUE", value_parser = pair)]
    queue: Vec<(String, String)>,
    /// A Durable Object class the script exports; its namespace is created the first time
    #[arg(long, value_name = "NAME=CLASS", value_parser = pair)]
    durable_object: Vec<(String, String)>,
    /// A workflow class the script exports; its namespace is created the first time
    #[arg(long, value_name = "NAME=CLASS", value_parser = pair)]
    workflow: Vec<(String, String)>,
    /// A plain-text variable in `env`
    #[arg(long, value_name = "NAME=VALUE", value_parser = pair)]
    var: Vec<(String, String)>,
    /// When to run the script's `scheduled()`, such as '*/5 * * * *'; may be repeated, as every binding may
    #[arg(long, value_name = "EXPRESSION")]
    cron: Vec<String>,
    /// workerd's compatibility date [default: the sandbox's]
    #[arg(long, value_name = "YYYY-MM-DD")]
    compatibility_date: Option<String>,
    /// The deployment's ID, to repeat a deploy that failed [default: a new one]
    #[arg(long)]
    id: Option<String>,
    /// Leaves the active deployment as it is
    #[arg(long)]
    no_activate: bool,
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
            let found = summaries(&records(cluster).await?).remove(&worker);
            Ok(found.ok_or_else(|| format!("no Worker {worker}"))?.into())
        }
        Worker::Deploy(upload) => deploy(cluster, *upload, acting).await,
        Worker::Activate { worker, deployment } => {
            let revision = cluster.deployer()?.activate(&worker, &deployment).await?;
            Ok(json!({ "worker": worker, "active": deployment, "revision": revision }).into())
        }
        Worker::Delete { worker } => delete(cluster, &worker).await,
        Worker::Route { worker, hostname } => {
            let revision = cluster.deployer()?.route(&hostname, &worker).await?;
            Ok(json!({ "worker": worker, "hostname": hostname, "revision": revision }).into())
        }
        Worker::Unroute { worker, hostname } => {
            let revision = cluster.deployer()?.unroute(&hostname, &worker).await?;
            Ok(json!({ "unrouted": hostname, "revision": revision }).into())
        }
    }
}

async fn records(cluster: &Cluster) -> Result<Vec<Row>> {
    Ok(cluster.rows(QUICKSILVER, NAMESPACE, "").await?.1)
}

/// Each Worker that has a deployment, hostname, active pointer or cron actor.
pub(super) fn summaries(rows: &[Row]) -> BTreeMap<String, Value> {
    let mut workers = BTreeMap::new();
    for row in rows.iter().filter(|row| !row.deleted()) {
        let (worker, field) = match row.kind {
            "deployment" => (row.value["worker"].as_str(), "deployments"),
            "host" => (row.value.as_str(), "hostnames"),
            // `worker/{id}/active` and `worker/{id}/cron`.
            "worker" => (row.key.split('/').nth(1), row.id()),
            _ => continue,
        };
        let Some(worker) = worker else { continue };
        let entry = workers.entry(worker.to_owned()).or_insert_with(|| {
            json!({ "tenant": null, "active": null, "cron": null, "hostnames": [], "deployments": [] })
        });
        match &mut entry[field] {
            Value::Array(ids) => ids.push(row.id().into()),
            pointer => *pointer = row.value.clone(),
        }
        if row.tenant.is_some() {
            entry["tenant"] = json!(row.tenant);
        }
    }
    workers
}

async fn deploy(cluster: &Cluster, upload: Upload, tenant: String) -> Result<Answer> {
    let worker = upload.worker;
    let existing = summaries(&records(cluster).await?).remove(&worker);
    if let Some(owner) = existing.as_ref().and_then(|w| w["tenant"].as_str())
        && owner != tenant
    {
        return Err(format!("Worker {worker} belongs to tenant {owner}, not {tenant}").into());
    }

    let mut files = Vec::new();
    if let Some(script) = &upload.script {
        let bytes = read(script)?;
        files.push(File::new(None, "application/javascript", bytes));
    }
    if let Some(root) = &upload.assets {
        assets(root, root, &mut files)?;
    }
    if files.is_empty() {
        return Err("nothing to deploy: pass --script, --assets or both".into());
    }

    let region = &cluster.config.location.region;
    let mut bindings = Vec::new();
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
            let id = actor::namespace(cluster, &tenant, &worker, &class, kind).await?;
            namespaces.insert(class, id.clone());
            let mut binding = Binding {
                name,
                region: region.clone(),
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
    let settings = Settings {
        bindings,
        vars: upload.var.into_iter().collect(),
        compatibility_date: upload.compatibility_date.unwrap_or_default(),
        cron_region: if upload.cron.is_empty() {
            String::new()
        } else {
            region.clone()
        },
        crons: upload.cron,
        limits: None,
    };

    const INDEX: &str = "index.html";
    let index = files.iter().any(|f| f.path.as_deref() == Some(INDEX));
    let (missing, fallback) = match (&upload.script, index) {
        (Some(_), _) => (Missing::Worker, ""),
        (None, true) => (Missing::Fallback, INDEX),
        (None, false) => (Missing::NotFound, ""),
    };
    let id = upload.id.unwrap_or_else(bedrock_lib::uuid);
    let request = Deploy {
        deployment_id: &id,
        record: deploy::Deployment {
            worker_id: worker.clone(),
            missing: missing as i32,
            fallback: fallback.into(),
            settings: settings.encode_to_vec(),
            owner: tenant,
            ..Default::default()
        },
        files: &files,
        wait: None,
        activate: !upload.no_activate,
    };
    let revision = (cluster.deployer()?.deploy(request).await)
        .map_err(|e| format!("deployment {id}: {e}; repeat it with --id {id}"))?;
    let body = json!({
        "worker": worker,
        "deployment": id,
        "active": !upload.no_activate,
        "files": files.iter().map(|f| json!({
            "path": f.path,
            "sha256": f.sha256.to_string(),
            "size": f.size,
            "content_type": f.content_type,
        })).collect::<Vec<_>>(),
        "actor_namespaces": namespaces,
        "revision": revision,
    });
    Ok(body.into())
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
    const TRIES: u32 = 5;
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

fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()).into())
}

/// Adds the files under `dir`, by their paths below `root`.
fn assets(root: &Path, dir: &Path, files: &mut Vec<File>) -> Result<()> {
    let entries = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    for entry in entries {
        let path = entry?.path();
        if path.is_dir() {
            assets(root, &path, files)?;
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
        _ => "application/octet-stream",
    }
}

/// Hostnames first, so nothing reaches the Worker while its deployments go. A repeat deletes what is left, except a
/// deployment whose artifacts were not released: it no longer counts as the Worker's, so the error names it.
async fn delete(cluster: &Cluster, worker: &str) -> Result<Answer> {
    let rows = records(cluster).await?;
    let found = summaries(&rows).remove(worker);
    let found = found.ok_or_else(|| format!("no Worker {worker}"))?;
    let ids = |field: &str| -> Vec<String> {
        let ids = found[field].as_array().into_iter().flatten();
        ids.filter_map(|id| id.as_str().map(String::from)).collect()
    };
    let deployer = cluster.deployer()?;
    for hostname in ids("hostnames") {
        deployer.unroute(&hostname, worker).await?;
    }
    deployer.delete_worker(worker).await?;
    for id in ids("deployments") {
        (release(cluster, &id).await)
            .map_err(|e| format!("{e}; finish with `deployment delete {id}`, then repeat this"))?;
    }
    Ok(json!({ "deleted": worker, "was": found }).into())
}

pub async fn deployments(cluster: &Cluster, command: Deployment) -> Result<Answer> {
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
