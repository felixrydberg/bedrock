//! The workerd adapter: each loaded bundle runs in its own workerd child process, as V8 isolates, behind the bedrock
//! shim (`shim.js`), which turns an entrypoint call into the customer's `fetch` or `alarm` and its `env` and
//! `ctx.storage` calls into [`HostOp`]s.
//!
//! The transport is HTTP over two unix sockets in the bundle's directory:
//!
//! - `worker.sock` (workerd listens): one request per [`Call`]. A fetch is the customer's request with a `bedrock-call`
//!   header of JSON `{id, url, target, alarm}`; the answer is the customer's response, or a `bedrock-error` header and
//!   the exception's text.
//! - `host.sock` (the host listens; the shim's `HOST` binding): one POST per op whose body is the op's JSON, which
//!   names its call `id`, a newline, then the op's payload (a stub `fetch`'s request body). The answer is JSON, a stub's
//!   response, or a `bedrock-error` header and the error.
//!
//! An asset's answer is streamed with its `content-length`, so a read that fails closes the connection short and the
//! code's read of the body fails. It closes its connection too, and the call's end drops one still unread: workerd
//! itself keeps it while the event's `waitUntil` lasts.
//!
//! The process, its files and its sockets go when the [`Loaded`] is dropped. File and process access stays here.
// Adapter code: the bundle's files and the workerd child process are OS resources by design (B-23a); the module is not
// built under madsim.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::volume as pb;
use futures_util::TryStreamExt;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper_util::rt::TokioIo;
use prost::bytes::Bytes;
use serde::Deserialize;
use serde_json::json;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, watch};
use zeroize::{Zeroize, Zeroizing};

use super::{Bundle, Call, HostChannel, HostOp, HostReply, Loaded, Sandbox, Target, WorkerdConfig};
use crate::runtime::Error;

const SHIM: &str = include_str!("shim.js");
/// How long a new process may take to listen.
const START: Duration = Duration::from_secs(10);

pub struct Workerd {
    config: WorkerdConfig,
    next: AtomicU64,
    reclaim: std::sync::Once,
}

/// Overwrites `path` with zeros, flushes data to storage, and unlinks it.
fn scrub_and_remove(path: &Path) {
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
    {
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        let zeros = [0u8; 4096];
        let mut remaining = len;
        while remaining > 0 {
            let chunk = remaining.min(zeros.len() as u64) as usize;
            if file.write_all(&zeros[..chunk]).is_err() {
                break;
            }
            remaining -= chunk as u64;
        }
        let _ = file.sync_data();
    }
    let _ = std::fs::remove_file(path);
}

/// Removes the bundle directories of hosts that are gone (a crash runs no `Drop`); a live host's stay.
fn reclaim(root: &Path) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let pid = name.to_str().and_then(|n| {
            n.strip_prefix('b')?
                .split_once('-')?
                .0
                .parse::<libc::pid_t>()
                .ok()
        });
        // SAFETY: signal 0 only checks that the process exists.
        let gone = |pid| unsafe { libc::kill(pid, 0) } != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        if let Some(pid) = pid
            && pid > 0
            && gone(pid)
        {
            scrub_and_remove(&entry.path().join("settings.json"));
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

impl Workerd {
    pub fn new(config: WorkerdConfig) -> Self {
        Self {
            config,
            next: AtomicU64::new(0),
            reclaim: std::sync::Once::new(),
        }
    }
}

fn io(context: &str) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| Error::Handler(format!("workerd {context}: {e}"))
}

/// The calls in progress. A call's `watch` closes when its entry goes.
type Calls = Arc<Mutex<BTreeMap<u64, (Arc<dyn HostChannel>, watch::Sender<()>)>>>;

#[async_trait]
impl Sandbox for Workerd {
    async fn launch(&self, bundle: Arc<Bundle>) -> Result<Arc<dyn Loaded>, Error> {
        // Written into the config below as Cap'n Proto strings.
        let root = self
            .config
            .dir
            .to_str()
            .filter(|d| !d.chars().any(|c| c == '"' || c == '\\' || c.is_control()));
        let Some(root) = root else {
            return Err(Error::Handler(format!(
                "workerd.dir {:?} cannot be written into workerd's config",
                self.config.dir
            )));
        };
        std::fs::create_dir_all(root).map_err(io("directory"))?;
        // Another user able to rename in it could swap a bundle's directory for their own.
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::symlink_metadata(root).map_err(io("directory"))?;
        // SAFETY: geteuid has no preconditions.
        if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o022 != 0 {
            return Err(Error::Handler(format!(
                "workerd.dir {root:?} must be a directory of this user that no one else can write"
            )));
        }
        self.reclaim.call_once(|| reclaim(Path::new(root)));
        // Short names: the socket paths must fit in 107 bytes. Created anew and private, so never another launch's or
        // another host's.
        let dir = loop {
            let dir = self.config.dir.join(format!(
                "b{}-{}",
                std::process::id(),
                self.next.fetch_add(1, Ordering::Relaxed)
            ));
            // A unix socket path is at most 107 bytes; `worker.sock` is the longer one.
            if dir.join("worker.sock").as_os_str().len() > 107 {
                return Err(Error::Handler(format!(
                    "workerd.dir {root:?} is too long for the bundles' socket paths"
                )));
            }
            match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => break dir,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(io("directory")(e)),
            }
        };
        // Owns the directory, server and child from here: a failed launch drops it, which cleans up.
        let mut process = Process {
            dir,
            child: Mutex::new(None),
            calls: Calls::default(),
            next: AtomicU64::new(0),
            server: None,
        };
        let dir = process.dir.clone();
        let settings = &bundle.settings;
        let date = if settings.compatibility_date.is_empty() {
            &self.config.compatibility_date
        } else {
            &settings.compatibility_date
        };
        // Written into the config below: anything but a date could add to it.
        if !bedrock_lib::deploy::is_date(date) {
            return Err(Error::Handler(format!(
                "invalid compatibility date {date:?}"
            )));
        }
        // Secrets are merged solely into this ephemeral isolate config; never persisted or logged.
        let merged_vars = bundle.secrets.merge_vars(&settings.vars);
        let mut env = json!({
            "vars": merged_vars.as_map(),
            "bindings": settings.bindings.iter().map(|b| json!({
                "name": b.name, "durable_object": b.durable_object, "region": b.region, "d1": b.d1,
                "kv": b.kv,
                "assets": b.assets,
            })).collect::<Vec<_>>(),
        });
        let env_bytes = Zeroizing::new(env.to_string().into_bytes());
        if let Some(vars) = env
            .get_mut("vars")
            .and_then(serde_json::Value::as_object_mut)
        {
            for value in vars.values_mut() {
                if let serde_json::Value::String(mut text) = std::mem::take(value) {
                    text.zeroize();
                }
            }
        }
        drop(merged_vars);
        let settings_path = dir.join("settings.json");
        {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .truncate(true)
                .mode(0o600)
                .open(&settings_path)
                .map_err(io("files"))?;
            file.write_all(&env_bytes).map_err(io("files"))?;
        }
        drop(env_bytes);
        for (name, contents) in [
            ("shim.js", SHIM.as_bytes()),
            ("user.js", bundle.code.as_ref()),
            ("config.capnp", config(&dir, date).as_bytes()),
        ] {
            std::fs::write(dir.join(name), contents).map_err(io("files"))?;
        }
        let listener = UnixListener::bind(dir.join("host.sock")).map_err(io("host socket"))?;
        process.server = Some(tokio::spawn(serve(listener, process.calls.clone())));
        let log = std::fs::File::create(dir.join("log")).map_err(io("log"))?;
        let mut command = Command::new(&self.config.binary);
        command
            .arg("serve")
            .arg(dir.join("config.capnp"))
            .arg("--experimental")
            .stdin(Stdio::null())
            .stdout(log.try_clone().map_err(io("log"))?)
            .stderr(log);
        die_with_host(&mut command);
        let child = command.spawn().map_err(io("spawn"))?;
        *process.lock() = Some(child);
        let deadline = bedrock_lib::monotonic_now() + START;
        let sock = process.dir.join("worker.sock");
        while UnixStream::connect(&sock).await.is_err() {
            if !process.alive() || bedrock_lib::monotonic_now() > deadline {
                let log = std::fs::read_to_string(process.dir.join("log")).unwrap_or_default();
                return Err(Error::Handler(format!("workerd did not start: {log}")));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // workerd has embedded `settings.json` into isolate memory; scrub and unlink it from disk now.
        scrub_and_remove(&settings_path);
        Ok(Arc::new(process))
    }
}

/// The child is killed when the host dies, even by SIGKILL, which runs no `Drop`. Linux ties this to the thread that
/// spawns the child: a launch on a thread that exits first loses its process, which the next call finds dead and
/// launches again.
#[cfg(target_os = "linux")]
fn die_with_host(command: &mut Command) {
    use std::os::unix::process::CommandExt;
    let host = std::process::id();
    // SAFETY: between fork and exec the closure makes only async-signal-safe calls and does not allocate.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            // The host may have died before the prctl took effect.
            if libc::getppid() as u32 != host {
                return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
            }
            Ok(())
        });
    }
}

// ponytail: other unix hosts (macOS development) keep orphans after a SIGKILL.
#[cfg(not(target_os = "linux"))]
fn die_with_host(_: &mut Command) {}

/// The workerd config: the shim as the main module, the bundle beside it, and the host as the `HOST` service.
fn config(dir: &Path, date: &str) -> String {
    let dir = dir.display();
    format!(
        r#"using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = (
      modules = [
        (name = "shim.js", esModule = embed "shim.js"),
        (name = "user.js", esModule = embed "user.js"),
      ],
      compatibilityDate = "{date}",
      compatibilityFlags = ["nodejs_compat"],
      bindings = [
        (name = "HOST", service = "host"),
        (name = "BEDROCK", json = embed "settings.json"),
      ],
    )),
    (name = "host", external = (address = "unix:{dir}/host.sock", http = ())),
  ],
  sockets = [(name = "http", address = "unix:{dir}/worker.sock", http = (), service = "main")],
);
"#
    )
}

struct Process {
    dir: PathBuf,
    child: Mutex<Option<Child>>,
    calls: Calls,
    next: AtomicU64,
    server: Option<tokio::task::JoinHandle<()>>,
}

impl Process {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Child>> {
        self.child.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(mut child) = self.lock().take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(server) = &self.server {
            server.abort();
        }
        // Scrub `settings.json` (which holds merged plaintext secrets) before removing the directory.
        scrub_and_remove(&self.dir.join("settings.json"));
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Removes a call from the map when it ends, so its late ops are refused.
struct Registered<'a>(&'a Calls, u64);

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.1);
    }
}

/// Hop-by-hop and framing headers, which each HTTP hop sets for itself.
fn hop(name: &str) -> bool {
    [
        "connection",
        "content-length",
        "transfer-encoding",
        "keep-alive",
        "upgrade",
        "te",
        "trailer",
    ]
    .iter()
    .any(|h| name.eq_ignore_ascii_case(h))
}

#[async_trait]
impl Loaded for Process {
    fn alive(&self) -> bool {
        matches!(self.lock().as_mut().map(Child::try_wait), Some(Ok(None)))
    }

    async fn release(&self, target: &Target) {
        let release = pb::HttpRequest {
            method: "POST".into(),
            url: "http://release/".into(),
            ..Default::default()
        };
        // Idempotent, so retried; a lost release keeps only memory, as the next wake is a new instance.
        for attempt in 1..=3 {
            match self
                .send(target, release.clone(), json!({ "release": true }))
                .await
            {
                Ok(_) => return,
                Err(error) if attempt == 3 => {
                    tracing::warn!(%error, "releasing a Durable Object instance failed")
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }

    async fn call(
        &self,
        target: &Target,
        call: Call,
        host: Arc<dyn HostChannel>,
    ) -> Result<pb::HttpResponse, Error> {
        let (request, alarm) = match call {
            Call::Fetch(request) => (request, None),
            Call::Alarm(at) => (
                pb::HttpRequest {
                    method: "POST".into(),
                    url: "http://alarm/".into(),
                    ..Default::default()
                },
                Some(at),
            ),
        };
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, (host, watch::channel(()).0));
        let _registered = Registered(&self.calls, id);
        self.send(target, request, json!({ "id": id, "alarm": alarm }))
            .await
    }
}

impl Process {
    /// One request to the shim; `meta` gains the target and the customer's URL.
    async fn send(
        &self,
        target: &Target,
        request: pb::HttpRequest,
        mut meta: serde_json::Value,
    ) -> Result<pb::HttpResponse, Error> {
        let target = match target {
            Target::Worker => json!({ "worker": true }),
            Target::Object {
                class,
                id,
                instance,
            } => json!({ "object": { "class": class, "id": id, "instance": instance } }),
        };
        meta["url"] = json!(request.url);
        meta["target"] = target;
        let mut builder = hyper::Request::builder()
            .method(request.method.as_str())
            .uri("/")
            .header("host", "worker")
            .header("bedrock-call", ascii_json(&meta));
        for header in &request.headers {
            // The customer's URL travels in `bedrock-call`; HTTP/1 needs exactly one Host.
            if !header.name.eq_ignore_ascii_case("bedrock-call")
                && !header.name.eq_ignore_ascii_case("host")
                && !hop(&header.name)
            {
                builder = builder.header(&header.name, &header.value);
            }
        }
        let request = builder
            .body(Full::new(Bytes::from(request.body)))
            .map_err(|e| Error::Handler(format!("invalid request: {e}")))?;
        let stream = UnixStream::connect(self.dir.join("worker.sock"))
            .await
            .map_err(io("connect"))?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| Error::Handler(format!("workerd: {e}")))?;
        // Aborted when dropped, also when this call is cancelled.
        let mut connection_task = tokio::task::JoinSet::new();
        connection_task.spawn(connection);
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| Error::Handler(format!("workerd: {e}")))?;
        let (parts, body) = response.into_parts();
        // Bounded while it arrives, not only once held: the code chooses its size.
        let body = http_body_util::Limited::new(body, bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .collect()
            .await
            .map_err(|e| Error::Handler(format!("workerd response: {e}")))?
            .to_bytes();
        drop(connection_task);
        if parts.headers.contains_key("bedrock-error") {
            return Err(Error::Handler(String::from_utf8_lossy(&body).into_owned()));
        }
        Ok(pb::HttpResponse {
            status: parts.status.as_u16().into(),
            headers: headers(&parts.headers),
            body: body.to_vec(),
        })
    }
}

fn headers(map: &hyper::HeaderMap) -> Vec<pb::Header> {
    map.iter()
        .filter(|(name, _)| !hop(name.as_str()))
        .filter_map(|(name, value)| {
            Some(pb::Header {
                name: name.to_string(),
                value: value.to_str().ok()?.to_owned(),
            })
        })
        .collect()
}

/// JSON with every non-ASCII character escaped, so it fits in a header.
fn ascii_json(value: &serde_json::Value) -> String {
    let mut out = String::new();
    for c in value.to_string().chars() {
        if c.is_ascii() {
            out.push(c);
        } else {
            for unit in c.encode_utf16(&mut [0; 2]) {
                out.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    out
}

#[cfg(test)]
#[path = "../../tests/unit/workerd.rs"]
mod tests;

async fn serve(listener: UnixListener, calls: Calls) {
    // Owned here, so aborting the server stops every connection's task with it.
    let mut connections = tokio::task::JoinSet::new();
    while let Ok((stream, _)) = listener.accept().await {
        while connections.try_join_next().is_some() {}
        let calls = calls.clone();
        connections.spawn(async move {
            let (streaming, mut streamed) = mpsc::unbounded_channel::<watch::Receiver<()>>();
            let service = hyper::service::service_fn(move |request| {
                op(request, calls.clone(), streaming.clone())
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service);
            // A connection with an asset on it goes with its call: a body nobody reads would otherwise stay.
            let ended = async {
                match streamed.recv().await {
                    Some(mut call) => while call.changed().await.is_ok() {},
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                _ = connection => {}
                _ = ended => {}
            }
        });
    }
}

#[derive(Deserialize)]
struct Envelope {
    call: u64,
    #[serde(flatten)]
    op: HostOp,
}

type Reply = UnsyncBoxBody<Bytes, Error>;

fn full(body: impl Into<Bytes>) -> Reply {
    Full::new(body.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

async fn op(
    request: hyper::Request<Incoming>,
    calls: Calls,
    streaming: mpsc::UnboundedSender<watch::Receiver<()>>,
) -> Result<hyper::Response<Reply>, Infallible> {
    let mut call = None;
    let reply = async {
        // Bounded while it arrives: the code chooses an op's size, and it is held before any check.
        let body =
            http_body_util::Limited::new(request.into_body(), bedrock_lib::kv::MAX_MESSAGE_BYTES)
                .collect()
                .await
                .map_err(|e| Error::Handler(e.to_string()))?
                .to_bytes();
        let split = body.iter().position(|b| *b == b'\n').unwrap_or(body.len());
        let envelope: Envelope = serde_json::from_slice(&body[..split])
            .map_err(|e| Error::Handler(format!("invalid op: {e}")))?;
        let host = calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&envelope.call)
            .map(|(host, ended)| {
                call = Some(ended.subscribe());
                host.clone()
            })
            .ok_or_else(|| Error::Handler("the event has finished".into()))?;
        host.handle(envelope.op, body.slice((split + 1).min(body.len())..))
            .await
    }
    .await;
    let response = match reply {
        Ok(HostReply::Json(value)) => hyper::Response::builder()
            .header("content-type", "application/json")
            .body(full(value.to_string())),
        Ok(HostReply::Response(response)) => {
            let mut builder = hyper::Response::builder().status(response.status as u16);
            for header in response.headers {
                if !header.name.eq_ignore_ascii_case("bedrock-error") && !hop(&header.name) {
                    builder = builder.header(header.name, header.value);
                }
            }
            builder.body(full(response.body))
        }
        Ok(HostReply::Asset {
            content_type,
            size,
            body,
        }) => {
            if let Some(call) = call {
                let _ = streaming.send(call);
            }
            hyper::Response::builder()
                .header("content-type", content_type)
                .header("content-length", size)
                .header("connection", "close")
                .body(StreamBody::new(body.0.map_ok(Frame::data)).boxed_unsync())
        }
        Err(error) => hyper::Response::builder()
            .status(500)
            .header("bedrock-error", "1")
            .body(full(error.to_string())),
    };
    Ok(response.unwrap_or_else(|e| {
        hyper::Response::builder()
            .status(500)
            .header("bedrock-error", "1")
            .body(full(e.to_string()))
            .expect("a fixed response")
    }))
}
