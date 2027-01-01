//! Commands and their output: JSON on stdout, errors on stderr, exit status 1 when a command failed or [`Command::Status`]
//! found something wrong.
//!
//! It needs no endpoint of its own. It reads and writes through the APIs the services already have, as four callers:
//!
//! | Caller | Used for |
//! |---|---|
//! | a `compute` member certificate | routing tables, Quicksilver and CDN rows, volume slots, actor events |
//! | the same, on a relay session without a member | `auth/keys`, which no service answers reads of |
//! | the write token | every record, KV namespaces, publishing |
//! | a tenant's API key | D1, Queues, Workflows and Durable Object namespaces, on the Gateway |
//!
//! It never announces itself as a cell member, so no placement or routing changes while it runs.

mod actor;
mod cluster;
mod decode;
mod tenant;
mod worker;
mod wrangler;

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use bedrock_lib::datasets::capabilities;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use serde_json::{Value, json};

use cluster::Cluster;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Without clap's list of commands, which stops at the first level: [`commands`] comes after the options.
const HELP: &str = "{about}\n\n{usage-heading} {usage}\n\nOptions:\n{options}{after-help}\n";
const EXAMPLES: &str = "\
Examples:
  bedrock-cli status
  bedrock-cli deploy examples/guestbook
  bedrock-cli tenant create acme
  bedrock-cli --tenant acme worker deploy site --assets ./dist
  bedrock-cli worker list
  bedrock-cli cdn list site
  bedrock-cli actor get d1 --id eu_abc...
  bedrock-cli record list quicksilver infrastructure
  bedrock-cli api GET storage/kv/namespaces
  bedrock-cli api POST d1/database --data '{\"name\":\"db\"}'
  bedrock-cli admin gateway /metrics --grep fresh";

/// Inspects and manages a running Bedrock cluster. Output is JSON.
#[derive(Parser)]
#[command(name = "bedrock-cli", help_template = HELP)]
struct Cli {
    /// The cluster's addresses and credentials (TOML); required
    // Never a file of the current folder by default: a project would choose where `--key` is sent.
    #[arg(long, env = "BEDROCK_CONFIG", global = true)]
    config: Option<PathBuf>,
    /// The tenant to act for, or to list [default when acting: the config's `tenant`]
    #[arg(long, global = true)]
    tenant: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Whether every process is ready and every member healthy; exits 1 otherwise
    Status,
    /// Deploys a folder by its Wrangler configuration (wrangler.json, .jsonc or .toml), and creates the KV namespaces, D1
    /// databases and queues it names that do not exist
    Deploy {
        #[arg(default_value = ".")]
        dir: PathBuf,
        /// The bundled ES module to deploy instead of the configuration's `main`
        #[arg(long, value_name = "FILE")]
        script: Option<PathBuf>,
        /// The deployment's ID, to repeat a deploy that failed, unless another deployment is active: then deploy again
        /// without it. The folder is read again, so leave it as it was [default: a new one]
        #[arg(long)]
        id: Option<String>,
        /// The tenant's API key, to create databases and queues with; the rest needs none [default: the config's
        /// `api_key`]
        #[arg(long)]
        key: Option<String>,
    },
    /// A service's members and range owners, as the cell's relays publish them
    Routes {
        /// quicksilver, kv, cdn, volume, gateway or compute
        service: String,
    },
    /// Reads a process's admin endpoint: /metrics, /health, /ready, or /hot-keys on kv
    Admin {
        /// A name under the config's `nodes`
        node: String,
        #[arg(default_value = "/metrics")]
        path: String,
        /// Only lines containing this
        #[arg(long)]
        grep: Option<String>,
    },
    /// The write API's Raft members, and its leader's write endpoint if `raft.writes` lists it
    Raft,
    /// Calls the Cloudflare-compatible API, which creates, changes and deletes KV namespaces, D1 databases, queues and
    /// workflow instances
    Api {
        /// GET, POST, PUT, PATCH or DELETE
        method: reqwest::Method,
        /// Below /client/v4/accounts/{tenant}/, such as d1/database or storage/kv/namespaces
        path: String,
        /// The body, or @FILE
        #[arg(long)]
        data: Option<String>,
        /// The tenant's API key [default: the config's `api_key`]; KV uses the write token instead
        #[arg(long)]
        key: Option<String>,
    },
    /// Raw replicated records of any dataset: quicksilver, auth and cdn
    #[command(subcommand)]
    Record(Record),
    /// Tenants. One exists while an API key or a resource names it
    #[command(subcommand)]
    Tenant(tenant::Tenant),
    /// API keys, in `auth/keys`
    #[command(subcommand)]
    Key(tenant::Key),
    /// Workers, their deployments and hostnames
    #[command(subcommand)]
    Worker(worker::Worker),
    /// Single deployments
    #[command(subcommand)]
    Deployment(worker::Deployment),
    /// The files the CDN keeps for deployments
    #[command(subcommand)]
    Cdn(worker::Cdn),
    /// Actors (Durable Objects, D1, queues, KV, cron, workflows) and their namespaces
    #[command(subcommand)]
    Actor(actor::Actor),
}

#[derive(Subcommand)]
enum Record {
    /// Every record of a namespace, decoded, or without NAMESPACE the names of the dataset's namespaces
    List {
        /// `quicksilver`, `auth` or `cdn`
        dataset: String,
        namespace: Option<String>,
        #[arg(default_value = "")]
        prefix: String,
    },
    /// One record, decoded, and the revision that proves it or its absence
    Get {
        dataset: String,
        namespace: String,
        key: String,
    },
    /// Writes raw bytes, unchecked: a value its readers cannot decode breaks them
    Put {
        dataset: String,
        namespace: String,
        key: String,
        /// The value, or @FILE
        #[arg(long)]
        data: String,
        /// Only while the namespace is at this revision
        #[arg(long)]
        if_match: Option<u64>,
    },
    /// Deletes one key; what the record names stays
    Delete {
        dataset: String,
        namespace: String,
        key: String,
        /// Only while the namespace is at this revision
        #[arg(long)]
        if_match: Option<u64>,
    },
}

/// What a command prints, and whether it found what it should.
struct Answer {
    body: Body,
    ok: bool,
}

enum Body {
    Json(Value),
    Bytes(Vec<u8>),
}

impl From<Value> for Answer {
    fn from(value: Value) -> Self {
        Answer {
            body: Body::Json(value),
            ok: true,
        }
    }
}

/// The parser, whose `--help` lists the commands of every group too.
fn parser() -> clap::Command {
    let cli = Cli::command();
    let help = format!("{}\n{EXAMPLES}", commands(&cli));
    cli.after_help(help)
}

fn commands(cli: &clap::Command) -> String {
    let about = |command: &clap::Command| command.get_about().cloned().unwrap_or_default();
    let line = |group: &str, command: &clap::Command| {
        let arguments: String = (command.get_positionals())
            .map(|argument| format!(" {argument}"))
            .collect();
        let name = command.get_name();
        format!("  {group}{name}{arguments}\n      {}\n", about(command))
    };
    let mut single = String::from("Commands (`bedrock-cli COMMAND --help` lists its options):\n");
    let mut groups = String::new();
    for command in cli.get_subcommands() {
        if !command.has_subcommands() {
            single += &line("", command);
            continue;
        }
        let name = command.get_name();
        groups += &format!("\n{name}: {}\n", about(command));
        for inner in command.get_subcommands() {
            groups += &line(&format!("{name} "), inner);
        }
    }
    single + &groups
}

pub async fn main() -> ExitCode {
    let cli = Cli::from_arg_matches(&parser().get_matches()).unwrap_or_else(|error| error.exit());
    let level = tracing_subscriber::EnvFilter::try_from_default_env();
    tracing_subscriber::fmt()
        .with_env_filter(level.unwrap_or_else(|_| "error".into()))
        .with_writer(std::io::stderr)
        .init();
    // Ends `run` here, so that it removes its temporary file.
    let interrupted = async {
        bedrock_lib::node::shutdown_signal().await;
        Err("interrupted".into())
    };
    let answer = tokio::select! {
        biased;
        answer = run(cli) => answer,
        answer = interrupted => answer,
    };
    let answer = match answer {
        Ok(answer) => answer,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    };
    let bytes = match answer.body {
        Body::Json(value) => format!("{value:#}\n").into_bytes(),
        Body::Bytes(bytes) => bytes,
    };
    let mut stdout = std::io::stdout();
    if let Err(error) = stdout.write_all(&bytes).and_then(|()| stdout.flush())
        // A closed pipe, such as `| head`, is no failure.
        && error.kind() != std::io::ErrorKind::BrokenPipe
    {
        eprintln!("error: the command ran, but its output was not written: {error}");
        return ExitCode::FAILURE;
    }
    if answer.ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

async fn run(cli: Cli) -> Result<Answer> {
    let config = cli.config;
    let config = config.ok_or("no cluster config: pass --config, or set BEDROCK_CONFIG")?;
    let cluster = Cluster::connect(&config).await?;
    let tenant = cli.tenant;
    let acting = tenant.as_ref().unwrap_or(&cluster.config.tenant).clone();
    match cli.command {
        Command::Status => status(&cluster).await,
        Command::Deploy {
            dir,
            script,
            id,
            key,
        } => {
            let upload = wrangler::upload(&dir, script)?;
            worker::deploy(&cluster, worker::Upload { id, key, ..upload }, acting).await
        }
        Command::Routes { service } => {
            Ok(decode::table(&*cluster.client.routes(&service, None).await?).into())
        }
        Command::Admin { node, path, grep } => admin(&cluster, &node, &path, grep).await,
        Command::Raft => raft(&cluster).await,
        Command::Api {
            method,
            path,
            data,
            key,
        } => {
            let data = data.as_deref().map(bytes_of).transpose()?;
            api(&cluster, method, &path, &acting, data, key).await
        }
        Command::Record(command) => record(&cluster, command).await,
        Command::Tenant(command) => tenant::tenants(&cluster, command).await,
        Command::Key(command) => tenant::keys(&cluster, command, tenant, acting).await,
        Command::Worker(command) => worker::workers(&cluster, command, tenant, acting).await,
        Command::Deployment(command) => {
            worker::deployments(&cluster, command, tenant, acting).await
        }
        Command::Cdn(command) => worker::cdn(&cluster, command, acting).await,
        Command::Actor(command) => actor::actors(&cluster, command, tenant, acting).await,
    }
}

/// `data`, or the bytes of the file it names as `@FILE`.
fn bytes_of(data: &str) -> Result<Vec<u8>> {
    match data.strip_prefix('@') {
        Some(file) => std::fs::read(file).map_err(|e| format!("{file}: {e}").into()),
        None => Ok(data.into()),
    }
}

async fn status(cluster: &Cluster) -> Result<Answer> {
    let mut ok = true;
    let mut nodes = serde_json::Map::new();
    for (name, address) in &cluster.config.nodes {
        let answer = cluster.admin(address, "/ready").await;
        let ready = matches!(&answer, Ok((status, _)) if status.is_success());
        ok &= ready;
        let mut node = json!({ "admin": address, "ready": ready });
        if let Err(error) = answer {
            node["error"] = error.to_string().into();
        }
        nodes.insert(name.clone(), node);
    }
    let mut services = serde_json::Map::new();
    for service in bedrock_lib::datasets::capabilities::SERVICES {
        let summary = match cluster.client.routes(service, None).await {
            Ok(table) => {
                ok &= decode::healthy(&table);
                decode::summary(&table)
            }
            Err(status) => {
                ok = false;
                json!({ "error": status.to_string() })
            }
        };
        services.insert(service.into(), summary);
    }
    Ok(Answer {
        ok,
        ..json!({ "ok": ok, "nodes": nodes, "services": services }).into()
    })
}

async fn admin(cluster: &Cluster, node: &str, path: &str, grep: Option<String>) -> Result<Answer> {
    let address = cluster.config.nodes.get(node).ok_or_else(|| {
        let known: Vec<_> = cluster.config.nodes.keys().cloned().collect();
        format!("no node {node}; the config names {}", known.join(", "))
    })?;
    let (status, body) = cluster.admin(address, path).await?;
    let body = match grep {
        None => body,
        Some(wanted) => String::from_utf8_lossy(&body)
            .lines()
            .filter(|line| line.contains(&wanted))
            .flat_map(|line| [line, "\n"])
            .collect::<String>()
            .into_bytes(),
    };
    Ok(http(status, body, false))
}

async fn raft(cluster: &Cluster) -> Result<Answer> {
    let token = cluster.config.control_token.as_ref();
    let token = token.ok_or("the config has no `control_token`")?;
    let mut last = "the config's `api` is empty".into();
    for address in &cluster.config.api {
        let url = format!("{}://{address}/control/raft", cluster.scheme());
        match cluster.send(cluster.http.get(url).bearer_auth(token)).await {
            Ok((status, body)) => return Ok(http(status, body, false)),
            Err(error) => last = error,
        }
    }
    Err(last)
}

async fn api(
    cluster: &Cluster,
    method: reqwest::Method,
    path: &str,
    tenant: &str,
    data: Option<Vec<u8>>,
    key: Option<String>,
) -> Result<Answer> {
    let config = &cluster.config;
    let path = path.trim_start_matches('/');
    // What is stored, which another writing of the same JSON is not.
    let raw = method == reqwest::Method::GET
        && path.starts_with("storage/kv/")
        && path.contains("/values/");
    let path = format!("client/v4/accounts/{tenant}/{path}");
    let mut request = if path.contains("/storage/kv/") {
        let url = format!("{}://{}/{path}", cluster.scheme(), config.kv);
        (cluster.http.request(method, url)).bearer_auth(&config.write_token)
    } else {
        let key = key.as_ref().or(config.api_key.as_ref());
        let key = key.ok_or("no API key: pass --key, or set `api_key` in the config")?;
        let url = format!("{}/{path}", config.gateway.trim_end_matches('/'));
        (cluster.public.request(method, url))
            .header(reqwest::header::HOST, &config.api_host)
            .bearer_auth(key)
    };
    if let Some(data) = data {
        let is_json = serde_json::from_slice::<Value>(&data).is_ok();
        let kind = ["application/octet-stream", "application/json"][usize::from(is_json)];
        request = request
            .header(reqwest::header::CONTENT_TYPE, kind)
            .body(data);
    }
    let (status, body) = cluster.send(request).await?;
    Ok(http(status, body, raw))
}

/// An HTTP answer: unless `raw`, JSON objects and lists are printed as such, and anything else as its bytes.
fn http(status: reqwest::StatusCode, body: Vec<u8>, raw: bool) -> Answer {
    if !status.is_success() {
        eprintln!("HTTP {status}");
    }
    let body = match serde_json::from_slice::<Value>(&body) {
        Ok(value) if !raw && (value.is_object() || value.is_array()) => Body::Json(value),
        _ => Body::Bytes(body),
    };
    Answer {
        body,
        ok: status.is_success(),
    }
}

async fn record(cluster: &Cluster, command: Record) -> Result<Answer> {
    let committed = |revision: u64| Ok(json!({ "revision": revision }).into());
    match command {
        Record::List {
            dataset,
            namespace,
            prefix,
        } => {
            let Some(namespace) = namespace else {
                let namespaces = capabilities::namespaces(&dataset);
                if namespaces.is_empty() {
                    return Err(format!(
                        "no records in {dataset}: use quicksilver, auth or cdn, or `api GET storage/kv/namespaces` for KV"
                    )
                    .into());
                }
                return Ok(json!({ "dataset": dataset, "namespaces": namespaces }).into());
            };
            let (revision, rows) = cluster.rows(&dataset, &namespace, &prefix).await?;
            let rows: Vec<_> = rows.into_iter().map(Value::from).collect();
            Ok(json!({ "revision": revision, "records": rows }).into())
        }
        Record::Get {
            dataset,
            namespace,
            key,
        } => {
            let (revision, value) = cluster.get(&dataset, &namespace, &key).await?;
            let row = value.map(|v| decode::row(&dataset, &namespace, key.as_bytes(), &v));
            Ok(Answer {
                ok: row.is_some(),
                ..json!({ "revision": revision, "record": row.map(Value::from) }).into()
            })
        }
        Record::Put {
            dataset,
            namespace,
            key,
            data,
            if_match,
        } => {
            let change = vec![(key.into_bytes(), Some(bytes_of(&data)?))];
            committed(
                cluster
                    .commit(&dataset, &namespace, change, if_match)
                    .await?,
            )
        }
        Record::Delete {
            dataset,
            namespace,
            key,
            if_match,
        } => {
            let change = vec![(key.into_bytes(), None)];
            committed(
                cluster
                    .commit(&dataset, &namespace, change, if_match)
                    .await?,
            )
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/cli.rs"]
mod tests;
