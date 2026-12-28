//! A folder's Wrangler configuration as an [`Upload`]. What Bedrock has is applied; a setting that changes nothing the
//! Worker sees is reported as ignored; every other one is refused, so nothing deploys with a part missing.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use bedrock_lib::deploy;
use bedrock_lib::queue::{self, Queue};
use bedrock_lib::records::Record;
use figment::Figment;
use figment::providers::{Format, Toml};
use serde::Deserialize;
use serde_json::Value;

use super::Result;
use super::worker::{Upload, read};

/// In Wrangler's order.
const FILES: [&str; 3] = ["wrangler.json", "wrangler.jsonc", "wrangler.toml"];

/// Settings of Cloudflare accounts, of Wrangler's bundler and other commands, and of what Bedrock does by itself.
const IGNORED: [&str; 28] = [
    "$schema",
    "account_id",
    "alias",
    "base_dir",
    "build",
    "define",
    "dev",
    "env",
    "find_additional_modules",
    "jsx_factory",
    "jsx_fragment",
    "keep_names",
    "logpush",
    "migrations",
    "minify",
    "no_bundle",
    "observability",
    "placement",
    "preserve_file_names",
    "previews",
    "route",
    "routes",
    "rules",
    "send_metrics",
    "tsconfig",
    "upload_source_maps",
    "workers_dev",
    "dependencies_instrumentation",
];
/// The same in a binding.
const IGNORED_IN_BINDINGS: [&str; 8] = [
    "preview_id",
    "preview_database_id",
    "remote",
    "migrations_dir",
    "migrations_table",
    "migrations_pattern",
    "database_internal_env",
    "html_handling",
];

/// How long Bedrock lets code run by default, so a `cpu_ms` up to it changes nothing for the Worker.
const CPU_MS: u32 = 10_000;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Config {
    name: String,
    main: Option<PathBuf>,
    compatibility_date: Option<String>,
    compatibility_flags: Vec<String>,
    assets: Option<Assets>,
    vars: BTreeMap<String, Value>,
    kv_namespaces: Vec<Kv>,
    d1_databases: Vec<D1>,
    queues: Queues,
    durable_objects: DurableObjects,
    workflows: Vec<Workflow>,
    triggers: Triggers,
    limits: Limits,
    keep_vars: bool,
    preview_urls: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Limits {
    cpu_ms: Option<u32>,
    subrequests: Option<u32>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Assets {
    directory: Option<PathBuf>,
    binding: Option<String>,
    not_found_handling: Option<String>,
    run_worker_first: Option<WorkerFirst>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WorkerFirst {
    All(bool),
    Paths(Vec<String>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Kv {
    binding: String,
    id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct D1 {
    binding: String,
    database_name: Option<String>,
    database_id: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Queues {
    producers: Vec<Producer>,
    consumers: Vec<Consumer>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Producer {
    binding: String,
    queue: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Consumer {
    pub queue: String,
    pub max_batch_size: Option<u32>,
    pub max_batch_timeout: Option<u32>,
    pub max_retries: Option<u32>,
    pub retry_delay: Option<u32>,
    pub dead_letter_queue: Option<String>,
}

impl Consumer {
    /// `worker` as the consumer in the queue's record, with the dead-letter queue's ID.
    pub fn record(&self, worker: &str, dead_letter_queue: String) -> queue::Consumer {
        let default = queue::Consumer::new(worker);
        queue::Consumer {
            max_batch_size: self.max_batch_size.unwrap_or(default.max_batch_size),
            max_batch_timeout_s: (self.max_batch_timeout).unwrap_or(default.max_batch_timeout_s),
            max_retries: self.max_retries.unwrap_or(default.max_retries),
            retry_delay_s: self.retry_delay.unwrap_or(default.retry_delay_s),
            dead_letter_queue,
            ..default
        }
    }

    /// Whether the queue's record could hold it.
    fn valid(&self, worker: &str) -> bool {
        let record = Queue {
            version: queue::FORMAT_VERSION,
            owner: worker.into(),
            name: self.queue.clone(),
            retention_s: queue::DEFAULT_RETENTION_S,
            consumer: Some(self.record(worker, String::new())),
            ..Default::default()
        };
        record.valid() && self.dead_letter_queue.as_ref() != Some(&self.queue)
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DurableObjects {
    bindings: Vec<DurableObject>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DurableObject {
    name: String,
    class_name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Workflow {
    binding: String,
    name: String,
    class_name: String,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Triggers {
    crons: Vec<String>,
}

/// What the options of `worker deploy` do not say.
#[derive(Default)]
pub struct Extra {
    /// Serves `index.html` for a path without an asset.
    pub spa: bool,
    pub worker_first: Vec<String>,
    pub consumers: Vec<Consumer>,
    pub limits: Option<deploy::Limits>,
    /// Opens each of the Worker's deployments at its own address while this one is active.
    pub preview_urls: bool,
    pub ignored: Vec<String>,
}

/// What `dir`'s configuration deploys, with `script` in place of its `main`.
pub fn upload(dir: &Path, script: Option<PathBuf>) -> Result<Upload> {
    let file = FILES
        .iter()
        .map(|name| dir.join(name))
        .find(|f| f.is_file());
    let file = file.ok_or_else(|| format!("no {} in {}", FILES.join(", "), dir.display()))?;
    let text = String::from_utf8(read(&file)?)?;
    let toml = file
        .extension()
        .is_some_and(|extension| extension == "toml");
    convert(&text, toml, dir, script).map_err(|e| format!("{}: {e}", file.display()).into())
}

pub(super) fn convert(
    text: &str,
    toml: bool,
    dir: &Path,
    script: Option<PathBuf>,
) -> Result<Upload> {
    let mut value: Value = if toml {
        Figment::from(Toml::string(text)).extract()?
    } else {
        json5::from_str(text)?
    };
    let mut ignored = ignore(&mut value);
    let config: Config =
        serde_json::from_value(value).map_err(|e| format!("Bedrock does not support this: {e}"))?;
    let worker = config.name;
    if worker.is_empty() {
        return Err("it needs a `name`".into());
    }
    if let Some(flag) = config
        .compatibility_flags
        .iter()
        .find(|f| *f != "nodejs_compat")
    {
        return Err(format!(
            "Bedrock runs every Worker with nodejs_compat and no other flag, not {flag}"
        )
        .into());
    }
    if config.keep_vars {
        return Err("Bedrock cannot `keep_vars`: a deployment has only its own".into());
    }
    let mut workflows = BTreeMap::new();
    for workflow in &config.workflows {
        let name = workflows.entry(&workflow.class_name);
        let name = *name.or_insert(&workflow.name);
        if *name != workflow.name {
            return Err(format!(
                "Bedrock has one workflow for each class, so {name} and {} would share the instances of {}: give each its own class",
                workflow.name, workflow.class_name
            )
            .into());
        }
    }
    if !config.workflows.is_empty() {
        ignored.push("workflows.name".into());
    }
    let limits = config.limits.cpu_ms.filter(|ms| *ms > CPU_MS);
    if config.limits.cpu_ms.is_some() && limits.is_none() {
        ignored.push("limits.cpu_ms".into());
    }
    if config.limits.subrequests.is_some() {
        ignored.push("limits.subrequests".into());
    }

    let bundled = |main: &PathBuf| main.extension().is_some_and(|e| e == "js" || e == "mjs");
    let script = match (script, config.main) {
        (Some(script), _) => Some(script),
        (None, Some(main)) if !bundled(&main) => {
            return Err(format!(
                "`main` is {}, and Bedrock deploys one bundled JavaScript module: run `npx wrangler deploy --dry-run --outdir dist`, then deploy with `--script` and the .js file in `dist`",
                main.display()
            )
            .into());
        }
        (None, main) => main.map(|main| dir.join(main)),
    };
    let consumers = config.queues.consumers;
    if !consumers.is_empty() && script.is_none() {
        return Err("a queue consumer needs a script to run, the `main`".into());
    }
    if let Some(consumer) = consumers.iter().find(|consumer| !consumer.valid(&worker)) {
        return Err(format!(
            "the consumer of queue {:?} needs a `max_batch_size` of 1 to {}, a `max_batch_timeout` of up to {} seconds, up to {} `max_retries`, a `retry_delay` of up to {} seconds, and another queue as its `dead_letter_queue`",
            consumer.queue,
            queue::MAX_BATCH,
            queue::MAX_BATCH_TIMEOUT_S,
            queue::MAX_RETRIES,
            queue::MAX_DELAY_S,
        )
        .into());
    }

    if config
        .assets
        .as_ref()
        .is_some_and(|a| a.directory.is_none())
    {
        return Err("`assets` needs a `directory`".into());
    }
    let assets = config.assets.unwrap_or_default();
    let worker_first = match assets.run_worker_first {
        Some(WorkerFirst::All(true)) => vec!["/*".into()],
        Some(WorkerFirst::Paths(paths)) => paths,
        _ => Vec::new(),
    };
    let supported = |path: &String| {
        path.starts_with('/') && !path.strip_suffix('*').unwrap_or(path).contains('*')
    };
    if let Some(path) = worker_first.iter().find(|path| !supported(path)) {
        return Err(format!(
            "`run_worker_first` takes paths and prefixes such as /api/*, not {path}"
        )
        .into());
    }
    let spa = match assets.not_found_handling.as_deref() {
        None | Some("none") => false,
        Some("single-page-application") if script.is_none() || !worker_first.is_empty() => true,
        Some("single-page-application") => {
            return Err("a single-page application with a Worker needs `run_worker_first` with the Worker's paths: Bedrock serves index.html for every other path without an asset".into());
        }
        Some(other) => return Err(format!("Bedrock has no `not_found_handling` {other}").into()),
    };

    let mut var = Vec::new();
    for (name, value) in config.vars {
        let Value::String(value) = value else {
            return Err(format!("Bedrock has only text in `vars`, and {name} is {value}").into());
        };
        var.push((name, value));
    }
    // As Wrangler names what it creates.
    let default = |binding: &str| format!("{worker}-{}", binding.to_lowercase().replace('_', "-"));
    let kv = |kv: Kv| {
        let title = kv.id.unwrap_or_else(|| default(&kv.binding));
        (kv.binding, title)
    };
    let d1 = |d1: D1| {
        let ours = |id: &String| bedrock_lib::actors::ActorId::hash_of(id).is_ok();
        // Cloudflare's ID says nothing here, so the name goes before it.
        let name = (d1.database_id.clone().filter(ours))
            .or(d1.database_name)
            .or(d1.database_id)
            .unwrap_or_else(|| default(&d1.binding));
        (d1.binding, name)
    };
    let queue = |producer: Producer| {
        let name = producer.queue.unwrap_or_else(|| default(&producer.binding));
        (producer.binding, name)
    };
    Ok(Upload {
        script,
        assets: assets.directory.map(|directory| dir.join(directory)),
        assets_binding: assets.binding,
        kv: config.kv_namespaces.into_iter().map(kv).collect(),
        d1: config.d1_databases.into_iter().map(d1).collect(),
        queue: config.queues.producers.into_iter().map(queue).collect(),
        durable_object: (config.durable_objects.bindings.into_iter())
            .map(|binding| (binding.name, binding.class_name))
            .collect(),
        workflow: (config.workflows.into_iter())
            .map(|workflow| (workflow.binding, workflow.class_name))
            .collect(),
        var,
        cron: config.triggers.crons,
        compatibility_date: config.compatibility_date,
        wrangler: Some(Extra {
            spa,
            worker_first,
            consumers,
            limits: limits.map(|cpu_stall_ms| deploy::Limits {
                cpu_stall_ms,
                ..Default::default()
            }),
            preview_urls: config.preview_urls,
            ignored,
        }),
        worker,
        ..Default::default()
    })
}

/// Takes out what is ignored, and returns its names.
fn ignore(config: &mut Value) -> Vec<String> {
    let mut ignored = Vec::new();
    let Some(config) = config.as_object_mut() else {
        return ignored;
    };
    for name in IGNORED {
        if config.remove(name).is_some() && name != "$schema" {
            ignored.push(name.into());
        }
    }
    for (section, value) in config {
        let bindings: Vec<_> = match (section.as_str(), value) {
            ("kv_namespaces" | "d1_databases", Value::Array(bindings)) => {
                bindings.iter_mut().collect()
            }
            ("queues", value) => match value.get_mut("producers") {
                Some(Value::Array(bindings)) => bindings.iter_mut().collect(),
                _ => continue,
            },
            ("assets", value) => vec![value],
            _ => continue,
        };
        for binding in bindings.into_iter().filter_map(Value::as_object_mut) {
            for name in IGNORED_IN_BINDINGS {
                if binding.remove(name).is_some() {
                    ignored.push(format!("{section}.{name}"));
                }
            }
        }
    }
    ignored
}
