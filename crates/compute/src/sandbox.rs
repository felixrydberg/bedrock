//! The sandbox (#118 / S-10, `statefull/v2.md` §8, §10 item 8): all customer code, stateless Workers and Durable
//! Objects alike, runs through [`SandboxExecutor`], one [`crate::runtime::Executor`] beside the built-in actors' Rust
//! executor. Below it, [`Sandbox`] is the adapter contract, and the adapter is a deployment choice:
//!
//! - [`workerd`]: V8 isolates in a workerd child process (unix builds outside simulation).
//! - [`test`]: Rust closures standing in for customer code, for unit and simulation tests.
//! - Later: the same workerd in a Firecracker microVM, over vsock, behind the same contract.
//!
//! An adapter never sees claims, leases, the volume or the gates. It runs one [`Call`] of a [`Target`] and sends every
//! call the code makes back out as a [`HostOp`] over the [`HostChannel`], which the host serves outside the sandbox:
//!
//! - **Storage.** A Durable Object's SQLite runs in the host (user decision 2026-12-13), over [`Storage::sql`]: each
//!   storage op is one SQLite transaction that returns only after its commit's quorum. `ctx.storage.sql.exec` is
//!   therefore async, unlike Cloudflare's. The KV API is the hidden table `_cf_KV` in the same database, which customer
//!   SQL cannot name. A multi-statement transaction is one [`HostOp::Sql`] batch; a JavaScript transaction spanning
//!   several round trips is not offered.
//! - **Bindings** are resolved by name from the deployment's [`Settings`] (decision 15). Customer code never gets an
//!   address: a Durable Object stub's `fetch`, and a D1 binding's query ([`HostOp::D1`], #119 / S-11, at most
//!   [`D1_QUERIES`] per call), go through this cell's Gateway to the holder (S-08), which checks the owner the host
//!   sends with each; a stub's namespace is also checked here first (#206). A KV binding ([`HostOp::Kv`], #191 /
//!   S-24, at most [`KV_OPS`] per call) reads this cell's value cache and writes and lists through the holder. The
//!   `ASSETS` binding (#188 / S-21, decision 17) reads the started deployment's path rows and artifacts from the CDN,
//!   resolving a path as the Gateway does, the fallback page included; a miss is a 404 and never runs the Worker. An
//!   asset is streamed in [`cdn::CHUNK`] ranges, each read as the code takes it, so the host never holds it whole; what
//!   is unread is bounded per call and per Worker.
//! - **Gates.** The actor host's event lock is the input gate. The output gate: every storage op answers after its
//!   quorum, the reply leaves only once every op of its call has finished, and ops arriving after that are refused. A
//!   failed storage op fails the event, whatever the code answered.
//!
//! Workers are not actors: [`ExecutionSpec::Worker`] reads the Worker's active (or Gateway-pinned, B-51) deployment (B-50) and its bundle from the
//! CDN (B-35), and its calls have no storage. A preview (#301) is a pinned deployment that is not active. It runs with its
//! own record's bindings, usually the same databases, namespaces and queues, and the objects it calls run the active
//! deployment's code.
//! Before a deployment is activated, one host starts it without a call ([`Executor::check`], #303), apart from the Worker's
//! warm loads, so the active deployment does not start cold.
//!
//! WebSockets (#190 / S-23, `docs/spec/websockets.md`): the Gateway holds the sockets, and a socket event is one more
//! [`Call`] of the object. What the handler sends, closes or attaches leaves the sandbox once, in order, as
//! [`HostOp::SocketEffects`], and joins the event's [`Context`] only if the event succeeded, so it is sent after the
//! event's commits. `getWebSockets` is async and leaves out sockets of a Gateway that does not answer.
//!
//! Restarts (#189 / S-22, `docs/spec/restart.tla`): before each event of an awake object, under the input gate, the
//! executor reads its Worker's active deployment. If that changed, a new instance starts from it over the same storage,
//! claim and alarm, and the old one is dropped. If the pointer cannot be read or the new deployment does not start, the
//! event fails without running, and the next one tries again.
//!
//! Compiled bundles (#99 / B-48): an adapter with a compiled form ([`Sandbox::runtime`]) launches [`Sandbox::compile`]'s
//! output in place of compiling. The executor caches that output as an ordinary CDN artifact under a reserved retention
//! ID ([`cdn::compiled_id`]) in the deployments' namespace, keyed by the bundle's hash, the runtime and the
//! compatibility date. A cold load reads the cache beside the bundle, for at most [`COMPILED_BUDGET`], and a hit launches
//! without compiling. Anything else launches from source, so no request waits for a compile or fails by one; a miss or a
//! refused entry then compiles, launches once as a check and publishes (B-33) in the background. workerd names no
//! runtime yet, as it cannot export compiled code (user decision 2026-12-13).
//!
//! Tenants with the same code share an entry, so a faster cold start can reveal that someone ran it before: an accepted
//! exception to the rule that publishes hide stored bytes. Entries are never released yet. Their release must scan
//! `ref/*/c{key}`, as replacing an entry leaves the old output's ref key and its path row names only the new one. Every
//! compute host that publishes holds the write API's token, so hosts trust each other's compiled bytes.
//!
//! Limits (S-26): one storage op's SQL stops after 30 s and answers at most about 50 MB. An event runs at most its
//! bundle's wall time ([`deploy::Limits`], an alarm handler [`ALARM_WALL`]), counted from when it reached this host; then no
//! further op is accepted and it fails with [`Error::Limit`]. A write still in its quorum is waited for [`DRAIN`] longer,
//! then the object gives its storage up. A caller's hop allows 60 s from the send, cold start included, so a cold start
//! before a long event can end the hop first, with a transport error. The adapter bounds CPU stalls and memory by killing the
//! process, so every event running there fails with that limit. Ops already committed stay. An alarm a limit stopped is
//! retried after 2 to 64 s and dropped after [`ALARM_RETRIES`] retries, a workflow's never; a CPU or memory kill counts for every alarm it
//! stopped, also one another event caused, as the host cannot tell whose it was. Setting or clearing an alarm, or
//! completing it, starts the count anew. A stub `fetch` to an object that waits for this
//! event (itself, or one that called it) is refused, as it would wait on its own input gate; two events that call each
//! other's objects independently end by the time limit.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::{ActorId, ActorNamespace, Kind, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, File, Hash, PathRow, Publisher};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::CryptoError;
use bedrock_lib::crypto::secrets::{ResolvedSecrets, WorkerSecretResolver};
use bedrock_lib::datasets::capabilities::{COMPUTE, GATEWAY};
use bedrock_lib::deploy::{self, ALARM_WALL, Deployment, Limit, Settings};
use bedrock_lib::kv;
use bedrock_lib::queue;
use bedrock_lib::ray;
use bedrock_lib::volume as pb;
use bedrock_lib::workflow::index;
use futures_util::stream::{self, BoxStream, StreamExt, TryStreamExt};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prost::Message;
use prost::bytes::Bytes;
use rusqlite::types::{Value, ValueRef};
use rusqlite::{OptionalExtension, Transaction};
use serde::Deserialize;
use serde_json::{Value as Json, json};
use tokio::sync::{OnceCell, RwLock, Semaphore, mpsc, oneshot};
use tonic::{Request, Response, Status};

use crate::actors::sockets::{Connection, Context};
use crate::actors::storage::{self, Storage};
use crate::actors::volume;
use crate::bindings::{self, KvOp};
use crate::runtime::{Batch, Error, Event, ExecutionSpec, Executor, Instance, MessageOutcome};

#[cfg(any(test, feature = "test-support"))]
pub mod test;
#[cfg(all(unix, not(madsim)))]
pub mod workerd;
pub(crate) mod workflow;
use workflow::Due;

/// `workerd` in the compute config.
#[derive(Clone, Debug, Deserialize)]
pub struct WorkerdConfig {
    /// The workerd binary.
    pub binary: std::path::PathBuf,
    /// An absolute directory for each loaded bundle's config, modules and sockets; keep it short, as a unix socket path
    /// is at most 107 bytes.
    pub dir: std::path::PathBuf,
    /// The compatibility date of bundles whose settings name none.
    #[serde(default = "default_date")]
    pub compatibility_date: String,
}

fn default_date() -> String {
    "2025-09-01".into()
}

/// A Worker bundle as the sandbox loads it: one ES module, and the settings its `env` is built from.
#[derive(Clone)]
pub struct Bundle {
    pub hash: Hash,
    pub code: Bytes,
    pub settings: Settings,
    /// [`Sandbox::compile`]'s output for this code, runtime and compatibility date, from the cache or just compiled.
    /// An adapter refuses output it cannot load, and the executor then launches from source.
    pub compiled: Option<Bytes>,
    /// Decrypted Worker `env` secrets injected outside the isolate; zeroized on drop and never stored in
    /// `Deployment.settings`.
    pub secrets: ResolvedSecrets,
}

impl Bundle {
    fn with(&self, compiled: Bytes) -> Arc<Self> {
        Arc::new(Self {
            compiled: Some(compiled),
            ..self.clone()
        })
    }

    fn without_secrets(&self) -> Arc<Self> {
        Arc::new(Self {
            hash: self.hash,
            code: self.code.clone(),
            settings: self.settings.clone(),
            compiled: self.compiled.clone(),
            secrets: ResolvedSecrets::default(),
        })
    }
}

/// What an adapter's compiled output depends on besides the code (#99 / B-48).
#[derive(Clone, Debug)]
pub struct Runtime {
    /// Everything but the code and the date that changes the output: the version, the target and its CPU features, the
    /// compatibility flags and any shim compiled in, such as `test-1/x86_64-linux`. Empty is no compiled form.
    pub id: String,
    /// This host's date for deployments that name none.
    pub compatibility_date: String,
}

/// Whom a call runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    /// The bundle's default export.
    Worker,
    /// Object `id` of the exported Durable Object class `class`, in this wake of it: a new `instance` per
    /// [`Executor::start`], so an object woken again never sees an earlier wake's in-memory state.
    /// `workflow` says whether the class must be a workflow (#122 / S-14).
    Object {
        class: String,
        id: String,
        instance: u64,
        workflow: bool,
    },
}

/// One entrypoint call; Workers and Durable Objects take the same calls.
#[derive(Clone, Debug)]
pub enum Call {
    Fetch(pb::HttpRequest),
    /// A stub's method call (S-25). The arguments and the response body are the shim's encoding.
    Rpc {
        method: String,
        args: Vec<u8>,
    },
    Alarm(u64),
    /// A message, close or error of a socket the Gateway holds (S-23); its response is ignored.
    Socket(Box<pb::SocketEvent>),
    /// A queue consumer's batch (S-12); the response body is a JSON [`MessageOutcome`] per message.
    Queue(Arc<Batch>),
    /// A Cron Trigger (S-13) and the time it was due; its response is ignored.
    Scheduled {
        cron: String,
        at: u64,
    },
}

/// The adapter contract.
#[async_trait]
pub trait Sandbox: Send + Sync {
    /// Loads a bundle. The executor keeps the result warm and calls it for every target of the bundle.
    async fn launch(&self, bundle: Arc<Bundle>) -> Result<Arc<dyn Loaded>, Error>;

    /// The runtime compiled output belongs to; `None` when the adapter has no compiled form, as workerd has none yet
    /// (#99 / B-48).
    fn runtime(&self) -> Option<Runtime> {
        None
    }

    /// Compiles a bundle's code for `compatibility_date` (the deployment's, or else [`Runtime::compatibility_date`]). It
    /// sees only what the cache key holds, never `vars` or bindings: deployments and tenants with the same code share
    /// the output.
    async fn compile(&self, _code: &Bytes, _compatibility_date: &str) -> Result<Bytes, Error> {
        Err(Error::Unsupported(
            "this sandbox has no compiled form".into(),
        ))
    }
}

/// A loaded bundle; dropping it stops it.
#[async_trait]
pub trait Loaded: Send + Sync {
    /// Whether it can still take calls; a dead one is launched again.
    fn alive(&self) -> bool {
        true
    }

    /// The limit this adapter stopped it for, if it did.
    async fn limit_hit(&self) -> Option<Limit> {
        None
    }

    /// Drops an object instance's in-memory state once its wake ends.
    async fn release(&self, _target: &Target) {}

    /// Runs `call`; every call the code makes back out goes to `host`. An alarm's response is ignored.
    /// [`Error::Refused`] says the call certainly never reached the code.
    async fn call(
        &self,
        target: &Target,
        call: Call,
        host: Arc<dyn HostChannel>,
    ) -> Result<pb::HttpResponse, Error>;
}

/// A call from the code to the host. The JSON form is what the workerd shim sends.
#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum HostOp {
    /// Statements run in one transaction; each answers its columns, rows and rows written.
    Sql {
        statements: Vec<Statement>,
    },
    /// The KV API. Values are JSON text.
    Get {
        keys: Vec<String>,
    },
    Put {
        entries: BTreeMap<String, String>,
    },
    Delete {
        keys: Vec<String>,
    },
    List {
        #[serde(default)]
        prefix: String,
        start: Option<String>,
        end: Option<String>,
        limit: Option<u32>,
        #[serde(default)]
        reverse: bool,
    },
    DeleteAll,
    GetAlarm,
    SetAlarm {
        at: Option<u64>,
    },
    /// A Durable Object stub's method call (S-25); the encoded arguments are the op's body.
    Rpc {
        binding: String,
        id: String,
        method: String,
    },
    /// A Durable Object stub's `fetch`; the request body is the op's body.
    Fetch {
        binding: String,
        id: String,
        method: String,
        url: String,
        #[serde(default)]
        headers: Vec<(String, String)>,
        /// The client's connection, when this request passes its upgrade on (#267). Only the host sets it.
        #[serde(skip)]
        socket: Option<Box<pb::SocketConnection>>,
    },
    /// A D1 binding's query (#119 / S-11); the op's body is the query API's JSON body. Answers the database's response.
    D1 {
        binding: String,
        path: D1Path,
    },
    /// A KV binding's call (#191 / S-24); a put's value is the op's body.
    Kv {
        binding: String,
        #[serde(flatten)]
        call: KvOp,
    },
    /// A queue binding's `send` or `sendBatch` (S-12); the op's body is the messages' bodies, one after another.
    Queue {
        binding: String,
        messages: Vec<Produced>,
    },
    /// The `ASSETS` binding's `fetch` (#188 / S-21); `path` is the URL's, still percent-encoded. Answers the asset, or
    /// a 404. For a HEAD, a found asset answers its headers and [`ASSET_SIZE`] without being read.
    Asset {
        binding: String,
        path: String,
        #[serde(default)]
        head: bool,
    },
    /// A commit of the workflow engine (#281).
    Workflow {
        #[serde(flatten)]
        step: workflow::Engine,
    },
    /// The object's sockets (S-23). Answers `[id, attachment, tags]` for each.
    WebSockets,
    /// All an event did to its sockets, by ID and in order, as the last thing it does.
    SocketEffects {
        effects: Vec<(String, SocketEffect)>,
        /// The tags of the client's WebSocket, if the event accepts it (#267).
        #[serde(default)]
        accept: Option<Vec<String>>,
        /// That WebSocket's connection. Only the host sets it.
        #[serde(skip)]
        socket: Option<Box<pb::SocketConnection>>,
    },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SocketEffect {
    Text(String),
    Blob(Vec<u8>),
    /// In the shim's encoding.
    Attachment(String),
    Close {
        code: u32,
        reason: String,
    },
}

/// One message of a [`HostOp::Queue`].
#[derive(Debug, Deserialize)]
pub struct Produced {
    /// Its bytes in the op's body.
    pub len: usize,
    /// `json`, `text` or `bytes`.
    pub content_type: String,
    pub delay_seconds: Option<u32>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum D1Path {
    Query,
    Raw,
}

/// What one call's unfinished `ASSETS` bodies may cost together. Each costs its size, at least [`ASSET_FLOOR`] and at
/// most one [`cdn::CHUNK`], which is what the host holds of it. A `fetch` over the budget fails at once rather than
/// wait, as the code may only read the other bodies after this one.
const ASSET_BUDGET: u32 = 64 << 20;
const ASSET_FLOOR: u64 = 64 << 10;

/// The same, for all calls of one Worker on this host, as calls are not bounded in number: what one Worker can keep
/// from the others is this, not [`ASSET_BUDGET`] times its calls. Four calls at their whole budget, or 256 large assets
/// being read at once: well above what reads that progress hold together, and small beside a host's memory.
const WORKER_ASSET_BUDGET: u32 = 4 * ASSET_BUDGET;

/// What is left of each Worker's [`WORKER_ASSET_BUDGET`]. Its previews (#301), keyed `true`, have one of their own, so
/// whoever opens them cannot fail the active deployment's reads. Its instances and unfinished bodies
/// hold the semaphore, so an idle Worker's entry is dead, and dropped when another Worker's is added.
#[derive(Default)]
struct WorkerBudgets(Mutex<BTreeMap<(String, bool), Weak<Semaphore>>>);

impl WorkerBudgets {
    fn of(&self, worker: &str, preview: bool) -> Arc<Semaphore> {
        let key = (worker.to_owned(), preview);
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(budget) = all.get(&key).and_then(Weak::upgrade) {
            return budget;
        }
        all.retain(|_, budget| budget.strong_count() > 0);
        let budget = Arc::new(Semaphore::new(WORKER_ASSET_BUDGET as usize));
        all.insert(key, Arc::downgrade(&budget));
        budget
    }
}

/// The header with an asset's size in the answer to a HEAD, which the shim turns into `content-length`: the transport
/// writes its own for the empty body.
const ASSET_SIZE: &str = "bedrock-asset-size";

/// An asset's bytes, read from the CDN as they are polled for.
pub struct AssetBody(pub BoxStream<'static, Result<Bytes, Error>>);

impl std::fmt::Debug for AssetBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AssetBody")
    }
}

/// One call's `ASSETS` bodies: what is left of its [`ASSET_BUDGET`], and whether the call has ended.
struct Bodies {
    budget: Arc<Semaphore>,
    ended: Arc<AtomicBool>,
}

impl Bodies {
    fn new(budget: u32) -> Self {
        Self {
            budget: Arc::new(Semaphore::new(budget as usize)),
            ended: Arc::default(),
        }
    }
}

/// Cloudflare's D1 queries per Worker invocation (Workers Paid); a batch counts as one.
pub const D1_QUERIES: u32 = 1000;
/// Cloudflare's KV operations per Worker invocation; a get of several keys counts each.
pub const KV_OPS: u32 = 1000;

#[derive(Debug, Deserialize)]
pub struct Statement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Json>,
}

#[derive(Debug)]
pub enum HostReply {
    Json(Json),
    Response(pb::HttpResponse),
    /// An asset of `size` bytes. Its `body` fails if a read does, and once the call has ended.
    Asset {
        content_type: String,
        size: u64,
        body: AssetBody,
    },
}

/// The host side of the storage channel and the bindings, served outside the sandbox.
#[async_trait]
pub trait HostChannel: Send + Sync {
    /// An error is the code's exception.
    async fn handle(&self, op: HostOp, body: Bytes) -> Result<HostReply, Error>;
}

/// What the executor reads from the rest of the platform. [`ClientServices`] in production.
#[async_trait]
pub trait Services: Send + Sync {
    /// `actor_ns/{id}`.
    async fn namespace(&self, id: &str) -> Result<ActorNamespace, Error>;
    /// `worker`'s active deployment ID at `min_revision` or later, and the revision it was read at.
    async fn active(&self, worker: &str, min_revision: u64) -> Result<(String, u64), Error>;
    /// `worker`'s live deployment `id` at `min_revision` or later: a revision at which it was live.
    async fn deployment(
        &self,
        worker: &str,
        id: &str,
        min_revision: u64,
    ) -> Result<(Deployment, u64), Error>;
    /// `path`'s row in deployment `id`, readable from `cdn_revision`, or `None` when it has none.
    async fn path_row(
        &self,
        _id: &str,
        _path: &str,
        _cdn_revision: u64,
    ) -> Result<Option<PathRow>, Error> {
        Err(Error::Unsupported("these services have no assets".into()))
    }
    /// The artifact with this SHA-256 and `size` in [`cdn::CHUNK`] ranges, the first already read.
    async fn asset(&self, _hash: &Hash, _size: u64) -> Result<AssetBody, Error> {
        Err(Error::Unsupported("these services have no assets".into()))
    }
    /// The bundle with this SHA-256.
    async fn bundle(&self, hash: &Hash) -> Result<Bytes, Error>;
    /// A binding's event for another actor, through this cell's Gateway; answers the actor's payload.
    async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error>;
    /// Sends `request` to the index of the workflow of `namespace`, whose instances live in `region` (#294).
    async fn index(
        &self,
        _region: &str,
        _namespace: &str,
        _request: index::Request,
    ) -> Result<(), Error> {
        Err(Error::Unsupported(
            "these services have no workflow index".into(),
        ))
    }
    /// A KV binding's call for `owner` ([`bindings::kv`]).
    async fn kv(
        &self,
        _owner: &str,
        _namespace: &str,
        _call: KvOp,
        _body: &[u8],
    ) -> Result<Vec<u8>, Error> {
        Err(Error::Unsupported("this host has no KV".into()))
    }
    /// The compiled output cached under `key` (#99 / B-48), or `None`.
    async fn compiled(&self, _key: &Hash) -> Result<Option<Bytes>, Error> {
        Ok(None)
    }
    /// Caches `compiled` under `key`; answers the CDN revision from which it is readable.
    async fn publish_compiled(&self, _key: &Hash, _compiled: Bytes) -> Result<u64, Error> {
        Ok(0)
    }
}

pub struct ClientServices {
    pub client: Arc<Client>,
    pub directory: Arc<kv::DirectoryView>,
    /// Publishes compiled output; without it the host only reads the cache.
    pub publisher: Option<Arc<Publisher>>,
}

/// The path of a compiled-cache entry's one row, under [`cdn::compiled_id`].
const COMPILED_PATH: &str = "compiled";

/// How long a cold load waits for the compiled cache. The Gateway gives a whole invocation 60 s, and one hung CDN node
/// may hold a read for [`cdn::DEADLINE`].
const COMPILED_BUDGET: Duration = Duration::from_secs(5);

/// How long one background compile and its publish may take.
const COMPILE_LIMIT: Duration = Duration::from_secs(300);

/// Background compiles at once, each holding its whole output. One over this is skipped until another cold load misses.
const COMPILES: usize = 4;

/// Deployments started at once only to see whether they do (#303), each a process beside the ones that serve. One over
/// this waits.
const CHECKS: usize = 2;

/// The cache key: the bundle's hash, the runtime and the compatibility date, each length-prefixed.
pub fn compiled_key(bundle: &Hash, runtime: &str, compatibility_date: &str) -> Hash {
    let mut input = Vec::new();
    for part in [
        &bundle.0[..],
        runtime.as_bytes(),
        compatibility_date.as_bytes(),
    ] {
        input.extend_from_slice(&(part.len() as u64).to_be_bytes());
        input.extend_from_slice(part);
    }
    Hash::of(&input)
}

/// The answer for a missing namespace and for another tenant's alike.
pub(crate) fn no_namespace(id: &str) -> Error {
    Error::Unsupported(format!("no actor namespace {id}"))
}

fn unavailable(status: Status) -> Error {
    Error::Handler(format!("{}: {}", status.code(), status.message()))
}

#[async_trait]
impl Services for ClientServices {
    async fn index(
        &self,
        region: &str,
        namespace: &str,
        request: index::Request,
    ) -> Result<(), Error> {
        let (topology, _) = Topology::read(&self.client, region, 0)
            .await
            .map_err(|e| Error::Handler(format!("region {region}: {e}")))?;
        let regions = BTreeMap::from([(region.to_owned(), topology)]);
        let actor = index::actor(&regions, region, namespace)
            .map_err(|e| Error::Handler(format!("region {region}: {e}")))?;
        let request = pb::InvokeRequest {
            actor: Some(actor),
            owner: request.owner.clone(),
            payload: request.encode_to_vec(),
            ..Default::default()
        };
        self.call(request).await.map(drop)
    }

    async fn namespace(&self, id: &str) -> Result<ActorNamespace, Error> {
        ActorNamespace::read(&self.client, id, 0)
            .await
            .map_err(|e| Error::Handler(format!("actor namespace {id}: {e}")))?
            .0
            .ok_or_else(|| no_namespace(id))
    }

    async fn active(&self, worker: &str, min_revision: u64) -> Result<(String, u64), Error> {
        deploy::active_at(&self.client, worker, min_revision)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| Error::Unsupported(format!("Worker {worker} has no active deployment")))
    }

    async fn deployment(
        &self,
        worker: &str,
        id: &str,
        min_revision: u64,
    ) -> Result<(Deployment, u64), Error> {
        deploy::get_at(&self.client, id, min_revision)
            .await
            .map_err(unavailable)?
            .filter(|(record, _)| record.worker_id == worker)
            .ok_or_else(|| {
                Error::Unsupported(format!("no live deployment {id} of Worker {worker}"))
            })
    }

    async fn path_row(
        &self,
        id: &str,
        path: &str,
        cdn_revision: u64,
    ) -> Result<Option<PathRow>, Error> {
        cdn::get_path(&self.client, deploy::ASSETS, id, path, cdn_revision)
            .await
            .map_err(unavailable)
    }

    async fn asset(&self, hash: &Hash, size: u64) -> Result<AssetBody, Error> {
        let body = cdn::get_artifact_stream(self.client.clone(), *hash, size, cdn::CHUNK)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| Error::Handler("the CDN has no such artifact".into()))?;
        Ok(AssetBody(body.map_err(unavailable).boxed()))
    }

    async fn bundle(&self, hash: &Hash) -> Result<Bytes, Error> {
        cdn::get_artifact_whole(&self.client, hash)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| Error::Handler("the CDN has no such artifact".into()))
    }

    async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        bindings::send(&self.client, request)
            .await
            .map_err(unavailable)
    }

    async fn kv(
        &self,
        owner: &str,
        namespace: &str,
        call: KvOp,
        body: &[u8],
    ) -> Result<Vec<u8>, Error> {
        bindings::kv(&self.directory, owner, namespace, call, body)
            .await
            .map_err(unavailable)
    }

    async fn compiled(&self, key: &Hash) -> Result<Option<Bytes>, Error> {
        // A corrupt entry is refused, so it is compiled and published again; anything else may pass.
        let failed = |status: Status| match status.code() {
            tonic::Code::DataLoss => Error::Refused(format!("corrupt entry: {}", status.message())),
            _ => unavailable(status),
        };
        let row = cdn::get_path(
            &self.client,
            deploy::ASSETS,
            &cdn::compiled_id(key),
            COMPILED_PATH,
            0,
        )
        .await
        .map_err(failed)?;
        match row {
            Some(row) => cdn::get_artifact_whole(&self.client, &row.sha256)
                .await
                .map_err(failed),
            None => Ok(None),
        }
    }

    async fn publish_compiled(&self, key: &Hash, compiled: Bytes) -> Result<u64, Error> {
        let Some(publisher) = &self.publisher else {
            return Ok(0);
        };
        let file = File::new(
            Some(COMPILED_PATH.into()),
            "application/octet-stream",
            compiled,
        );
        publisher
            .publish(deploy::ASSETS, &cdn::compiled_id(key), &[file])
            .await
            .map_err(|e| Error::Handler(format!("publishing compiled output: {e}")))
    }
}

type Load = (Arc<dyn Loaded>, Arc<Settings>);
/// A load by the bundle hash, encoded settings, owner, and optional secret-bundle fingerprint.
type Slot = (
    (Vec<u8>, Vec<u8>, String, Option<[u8; 32]>),
    Arc<OnceCell<Load>>,
);
/// Each Worker's load. A newer deployment replaces it; calls and awake objects keep their own reference until they end.
/// Its previews (#301), keyed `true`, have [`PREVIEW_LOADS`] of their own, so whoever opens them never makes the active
/// deployment start cold.
type Warm = BTreeMap<(String, bool), Vec<Slot>>;

/// The previews of one Worker loaded on this host. One in use is never replaced, since it would run on beside its
/// successor: whoever alternates between previews could then start any number of processes.
const PREVIEW_LOADS: usize = 2;
/// Bounds secret bundle reads and KMS unwraps below the caller's hop deadline.
const SECRET_RESOLVE_TIMEOUT: Duration = Duration::from_secs(3);

/// Whether no call uses `slot` or waits for its launch.
fn idle((_, cell): &mut Slot) -> bool {
    Arc::get_mut(cell).is_some_and(|cell| {
        cell.get_mut()
            .is_none_or(|(loaded, _)| Arc::get_mut(loaded).is_some())
    })
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Outcome {
    outcome: &'static str,
}

/// Runs customer code: Durable Objects (kind `do`) and stateless Workers. Clones share everything; an awake object
/// keeps one to restart itself.
#[derive(Clone)]
pub struct SandboxExecutor {
    sandbox: Arc<dyn Sandbox>,
    services: Arc<dyn Services>,
    secret_resolver: Arc<WorkerSecretResolver>,
    /// Compiled-cache lookups and background compiles by outcome.
    cache: Family<Outcome, Counter>,
    compiles: Arc<Semaphore>,
    checks: Arc<Semaphore>,
    // ponytail: every Worker this host ran stays warm until the process ends; evict the least recently used once a
    // host runs more Workers than fit.
    warm: Arc<Mutex<Warm>>,
    asset_budgets: Arc<WorkerBudgets>,
    instances: Arc<AtomicU64>,
}

impl SandboxExecutor {
    pub fn new(
        sandbox: Arc<dyn Sandbox>,
        services: Arc<dyn Services>,
        secret_resolver: Arc<WorkerSecretResolver>,
    ) -> Self {
        Self {
            sandbox,
            services,
            secret_resolver,
            cache: Family::default(),
            compiles: Arc::new(Semaphore::new(COMPILES)),
            checks: Arc::new(Semaphore::new(CHECKS)),
            warm: Default::default(),
            asset_budgets: Default::default(),
            instances: Default::default(),
        }
    }

    /// Exports the compiled-cache counter, labelled by `cell`.
    pub fn register(&self, admin: &Admin, cell: &str) {
        admin.register_labelled(vec![("cell", cell.to_owned())], |registry| {
            registry.register(
                "compute_compiled_cache",
                "Compiled Worker cache lookups (hit, miss, rejected, unreadable) and background compiles not confirmed cached (skipped, compile_failed, publish_failed, timed_out)",
                self.cache.clone(),
            );
        });
    }

    fn count(&self, outcome: &'static str) {
        self.cache.get_or_create(&Outcome { outcome }).inc();
    }

    /// Launches `hash`'s bundle: the cached compiled output, or else the source.
    async fn launch(
        &self,
        hash: Hash,
        mut settings: Settings,
        secrets: ResolvedSecrets,
    ) -> Result<Arc<dyn Loaded>, Error> {
        let Some(runtime) = self.sandbox.runtime().filter(|r| !r.id.is_empty()) else {
            let code = self.services.bundle(&hash).await?;
            let bundle = Bundle {
                hash,
                code,
                settings,
                compiled: None,
                secrets,
            };
            return self.sandbox.launch(Arc::new(bundle)).await;
        };
        // The key, the compile and every launch see the date that applies, never "this host's default".
        if settings.compatibility_date.is_empty() {
            settings.compatibility_date = runtime.compatibility_date;
        }
        let key = compiled_key(&hash, &runtime.id, &settings.compatibility_date);
        let (code, cached) = tokio::join!(
            self.services.bundle(&hash),
            tokio::time::timeout(COMPILED_BUDGET, self.services.compiled(&key))
        );
        let source = Arc::new(Bundle {
            hash,
            code: code?,
            settings,
            compiled: None,
            secrets,
        });
        let outcome = match cached {
            Ok(Ok(Some(compiled))) => match self.sandbox.launch(source.with(compiled)).await {
                Ok(loaded) => {
                    self.count("hit");
                    return Ok(loaded);
                }
                Err(error) => {
                    tracing::warn!(%key, %error, "cached compiled output refused");
                    "rejected"
                }
            },
            Ok(Ok(None)) => "miss",
            Ok(Err(Error::Refused(error))) => {
                tracing::warn!(%key, %error, "compiled cache entry refused");
                "rejected"
            }
            // The entry may well exist, so it is not compiled again.
            Ok(Err(error)) => {
                tracing::debug!(%key, %error, "compiled cache unreadable");
                "unreadable"
            }
            Err(_) => "unreadable",
        };
        // A Worker that cannot start in any form fails here: it is neither compiled nor blamed on the cache.
        let loaded = self.sandbox.launch(source.clone()).await?;
        self.count(outcome);
        if outcome != "unreadable" {
            let stripped = source.without_secrets();
            self.compile(key, stripped);
        }
        Ok(loaded)
    }

    /// Compiles `source` and caches the output under `key`, in the background. Only output that launches is published.
    fn compile(&self, key: Hash, source: Arc<Bundle>) {
        let Ok(permit) = self.compiles.clone().try_acquire_owned() else {
            self.count("skipped");
            return;
        };
        let (sandbox, services) = (self.sandbox.clone(), self.services.clone());
        let cache = self.cache.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let work = async {
                let failed = |error| ("compile_failed", error);
                let compiled = sandbox
                    .compile(&source.code, &source.settings.compatibility_date)
                    .await
                    .map_err(failed)?;
                sandbox
                    .launch(source.with(compiled.clone()))
                    .await
                    .map_err(failed)?;
                services
                    .publish_compiled(&key, compiled)
                    .await
                    .map_err(|error| ("publish_failed", error))
            };
            let result = tokio::time::timeout(COMPILE_LIMIT, work).await;
            if let Err((outcome, error)) = result.unwrap_or_else(|_| {
                Err(("timed_out", Error::Handler("the time limit passed".into())))
            }) {
                tracing::warn!(%key, %error, outcome, "caching compiled output failed");
                cache.get_or_create(&Outcome { outcome }).inc();
            }
        });
    }

    /// The warm load of `worker`'s deployment `id`, or of its active one when that is empty, and that deployment with
    /// its ID and the revision it was read at.
    async fn load(
        &self,
        worker: &str,
        mut id: String,
        mut revision: u64,
        preview: bool,
        owner: Option<&str>,
    ) -> Result<(Load, String, u64, Deployment), Error> {
        // A pinned ID comes with the revision its caller saw it live at.
        if id.is_empty() {
            (id, revision) = self.services.active(worker, revision).await?;
        }
        let (deployment, read_revision) = self.services.deployment(worker, &id, revision).await?;
        // Before anything of it is read or launched.
        if owner.is_some_and(|owner| owner != deployment.owner) {
            return Err(Error::Unsupported(format!(
                "Worker {worker} is another owner's"
            )));
        }
        let hash = bundle_of(worker, &deployment)?;
        let settings = deployment.settings().map_err(unavailable)?;
        let min_secret_rev = revision.max(read_revision);
        let secret_fp = if settings.secrets_version > 0 {
            self.ensure_region_allowed(worker, &settings)?;
            let fp = tokio::time::timeout(
                SECRET_RESOLVE_TIMEOUT,
                self.secret_resolver.bundle_fingerprint(
                    &deployment.owner,
                    worker,
                    settings.secrets_version,
                    min_secret_rev,
                ),
            )
            .await
            .unwrap_or_else(|_| {
                Err(CryptoError::Unavailable(
                    "Worker secret fingerprint read timed out".into(),
                ))
            })
            .map_err(|err| crypto_error(worker, err))?;
            Some(fp)
        } else {
            None
        };
        let cell = {
            let mut warm = self.warm.lock().unwrap_or_else(PoisonError::into_inner);
            let key = (
                hash.0.to_vec(),
                deployment.settings.clone(),
                deployment.owner.clone(),
                secret_fp,
            );
            let slots = warm.entry((worker.to_owned(), preview)).or_default();
            slots.retain(|(_, cell)| cell.get().is_none_or(|(loaded, _)| loaded.alive()));
            match slots.iter().find(|(loaded, _)| *loaded == key) {
                Some((_, cell)) => cell.clone(),
                None => {
                    if !preview {
                        slots.clear();
                    } else if slots.len() >= PREVIEW_LOADS {
                        let Some(at) = slots.iter_mut().position(idle) else {
                            return Err(Error::Refused(format!(
                                "Worker {worker} has {PREVIEW_LOADS} other previews in use"
                            )));
                        };
                        slots.remove(at);
                    }
                    let cell = Arc::<OnceCell<Load>>::default();
                    slots.push((key, cell.clone()));
                    cell
                }
            }
        };
        let loaded = cell
            .get_or_try_init(|| async {
                let secrets = self
                    .resolve_launch_secrets(worker, &deployment, &settings, min_secret_rev)
                    .await?;
                let loaded = self.launch(hash, settings.clone(), secrets).await?;
                Ok::<_, Error>((loaded, Arc::new(settings)))
            })
            .await?;
        Ok((loaded.clone(), id, revision, deployment))
    }

    fn ensure_region_allowed(&self, worker: &str, settings: &Settings) -> Result<(), Error> {
        if !settings.allowed_regions.is_empty()
            && !settings
                .allowed_regions
                .iter()
                .any(|region| region == self.secret_resolver.local_region())
        {
            return Err(Error::Refused(format!(
                "Worker {worker} is not allowed in region {}",
                self.secret_resolver.local_region()
            )));
        }
        Ok(())
    }

    async fn resolve_launch_secrets(
        &self,
        worker: &str,
        deployment: &Deployment,
        settings: &Settings,
        min_revision: u64,
    ) -> Result<ResolvedSecrets, Error> {
        self.ensure_region_allowed(worker, settings)?;
        if settings.secrets_version == 0 {
            return Ok(ResolvedSecrets::default());
        }
        let resolved = tokio::time::timeout(
            SECRET_RESOLVE_TIMEOUT,
            self.secret_resolver.resolve(
                &deployment.owner,
                worker,
                settings.secrets_version,
                min_revision,
            ),
        )
        .await
        .unwrap_or_else(|_| {
            Err(CryptoError::Unavailable(
                "Worker secret resolution timed out".into(),
            ))
        })
        .map_err(|err| crypto_error(worker, err))?;
        if let Some(binding) = settings
            .bindings
            .iter()
            .find(|b| resolved.contains_key(&b.name))
        {
            return Err(Error::Refused(format!(
                "Worker {worker} secret collides with binding {}",
                binding.name
            )));
        }
        Ok(resolved)
    }
}

fn crypto_error(worker: &str, err: CryptoError) -> Error {
    match err {
        CryptoError::RegionDenied { .. }
        | CryptoError::Revoked { .. }
        | CryptoError::InvalidInput(_) => Error::Refused(err.to_string()),
        CryptoError::NotFound(_) => {
            Error::Refused(format!("Worker {worker} secrets missing: {err}"))
        }
        CryptoError::Corruption(_) => {
            Error::Handler(format!("Worker {worker} secrets corrupt: {err}"))
        }
        CryptoError::Unavailable(_) => {
            Error::Handler(format!("Worker {worker} secrets unavailable: {err}"))
        }
    }
}

impl SandboxExecutor {
    /// Starts `spec`. An object starts on the deployment `restart` and the revision it was seen active at, or on the
    /// active one.
    async fn running(
        &self,
        spec: ExecutionSpec,
        restart: Option<(String, u64)>,
    ) -> Result<Running, Error> {
        let mut object = None;
        let (target, worker, deployment, min_revision, preview, owner, storage) = match spec {
            ExecutionSpec::Worker {
                worker,
                deployment,
                min_revision,
                preview,
                owner,
            } => (
                Target::Worker,
                worker,
                deployment,
                min_revision,
                preview,
                owner,
                None,
            ),
            ExecutionSpec::Actor { actor, storage } => {
                if ![Kind::Do as i32, Kind::Workflow as i32].contains(&actor.kind) {
                    return Err(Error::Unsupported(format!(
                        "no handler for actor kind {}",
                        actor.kind
                    )));
                }
                let namespace = self.services.namespace(&actor.namespace).await?;
                if namespace.kind != actor.kind {
                    return Err(Error::Unsupported(format!(
                        "actor namespace {} is of another kind",
                        actor.namespace
                    )));
                }
                let target = Target::Object {
                    class: namespace.class,
                    id: actor.id,
                    instance: self.instances.fetch_add(1, Ordering::Relaxed),
                    workflow: actor.kind == Kind::Workflow as i32,
                };
                // Another tenant's code must not run over the namespace's storage.
                let owner = Some(namespace.owner);
                object = Some(actor.namespace);
                let (deployment, revision) = restart.unwrap_or_default();
                (
                    target,
                    namespace.worker,
                    deployment,
                    revision,
                    false,
                    owner,
                    Some(storage),
                )
            }
        };
        let started = self
            .load(&worker, deployment, min_revision, preview, owner.as_deref())
            .await;
        let ((loaded, settings), deployment_id, revision, record) =
            started.map_err(|error| match &object {
                Some(id) => not_started(id, &worker, &error),
                None => error,
            })?;
        let id = match &target {
            Target::Object { id, .. } => Some(id.clone()),
            Target::Worker => None,
        };
        let worker_assets = self.asset_budgets.of(&worker, preview);
        Ok(Running {
            loaded,
            arrived: None,
            restart: object.is_some().then(|| (self.clone(), worker)),
            revision,
            owner: String::new(),
            callers: Vec::new(),
            rpc: String::new(),
            sockets: None,
            attachments: BTreeMap::new(),
            target,
            host: Arc::new(Host {
                object: object.zip(id),
                storage,
                settings,
                deployment_id,
                record,
                services: self.services.clone(),
                worker_assets,
                alarm_written: AtomicBool::new(false),
                listing: Mutex::default(),
            }),
        })
    }
}

fn bundle_of(worker: &str, deployment: &Deployment) -> Result<Hash, Error> {
    deployment
        .bundle()
        .ok_or_else(|| Error::Unsupported(format!("Worker {worker} deploys no bundle")))
}

#[async_trait]
impl Executor for SandboxExecutor {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        match spec {
            // Its Worker is loaded only for `run()`: the rest of its alarms and its calls need none (#294).
            ExecutionSpec::Actor { actor, storage } if actor.kind == Kind::Workflow as i32 => {
                let namespace = self.services.namespace(&actor.namespace).await?;
                if namespace.kind != actor.kind {
                    return Err(Error::Unsupported(format!(
                        "actor namespace {} is of another kind",
                        actor.namespace
                    )));
                }
                Ok(Box::new(WorkflowInstance {
                    executor: self.clone(),
                    owner: namespace.owner,
                    actor,
                    storage,
                    arrived: None,
                    ran: None,
                    finished: false,
                }))
            }
            spec => Ok(Box::new(self.running(spec, None).await?)),
        }
    }

    async fn check(&self, worker: String, id: String, min_revision: u64) -> Result<(), Error> {
        let _permit = self.checks.acquire().await.expect("never closed");
        let (deployment, read_revision) =
            self.services.deployment(&worker, &id, min_revision).await?;
        let hash = bundle_of(&worker, &deployment)?;
        let settings = deployment.settings().map_err(unavailable)?;
        let secrets = self
            .resolve_launch_secrets(
                &worker,
                &deployment,
                &settings,
                min_revision.max(read_revision),
            )
            .await?;
        self.launch(hash, settings, secrets).await.map(drop)
    }
}

/// A workflow instance, and its Worker once an event of it has had `run()` to run.
struct WorkflowInstance {
    executor: SandboxExecutor,
    actor: pb::Actor,
    storage: Storage,
    /// The namespace's.
    owner: String,
    /// When the event about to run reached this host, and what it came in, without its payload.
    arrived: Option<(tokio::time::Instant, pb::InvokeRequest)>,
    ran: Option<Box<Running>>,
    /// Its entry is gone, so that its actor can go.
    finished: bool,
}

impl WorkflowInstance {
    /// Runs `f` as one transaction with the alarm it answers.
    async fn transaction<R>(
        &self,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<(R, workflow::Alarm)>,
    ) -> Result<R, Error> {
        let until = bedrock_lib::monotonic_now() + SQL_LIMIT;
        self.storage
            .sql_moving_alarm(Some(until), f)
            .await?
            .map_err(sql)
    }

    /// The Worker, on its active deployment.
    async fn worker(&mut self) -> Result<&mut Running, Error> {
        let ran = match &mut self.ran {
            Some(ran) => {
                ran.refresh().await?;
                ran
            }
            none => {
                let spec = ExecutionSpec::Actor {
                    actor: self.actor.clone(),
                    storage: self.storage.clone(),
                };
                none.insert(Box::new(self.executor.running(spec, None).await?))
            }
        };
        if let Some((at, request)) = &self.arrived {
            ran.arrived(*at, request);
        }
        Ok(ran)
    }

    /// An alarm: listing and retention (#294), or `run()` on the Worker.
    async fn alarmed(&mut self, at: u64, context: &mut Context<'_>) -> Result<(), Error> {
        // An add is as old as this transaction's clock. The index takes none older than 30 s, which keeps one that
        // was held up, with its host or in it, from bringing back an instance deleted since.
        let (due, sent_ms) = self
            .transaction(|tx| {
                let now = bedrock_lib::wall_ms();
                let (due, alarm) = workflow::due(tx, now)?;
                Ok(((due, now), alarm))
            })
            .await?;
        let index = Index {
            services: self.executor.services.clone(),
            namespace: self.actor.namespace.clone(),
            id: self.actor.id.clone(),
            owner: self.owner.clone(),
        };
        // A failure leaves the alarm that `due` set, which tries again.
        let failed = |error| tracing::warn!(%error, "the workflow index did not answer");
        match due {
            Due::Run(entry) => {
                // Before the Worker: an instance is listed also while its Worker cannot start.
                let added = entry.map(|entry| tokio::spawn(index.add(entry, sent_ms)));
                let ran = match self.worker().await {
                    Ok(ran) => ran,
                    Err(error) => {
                        // Stored here too, or each retry would add again.
                        if let Some(added) = added
                            && matches!(
                                tokio::time::timeout(LISTED_WAIT, added).await,
                                Ok(Ok(Ok(())))
                            )
                        {
                            self.transaction(|tx| workflow::listed(tx, bedrock_lib::wall_ms()))
                                .await?;
                        }
                        // As a failed wake: the actor stops, and its alarm wakes it again.
                        return Err(Error::Volume(volume::Error::Fenced(error.to_string())));
                    }
                };
                if let Some(added) = added {
                    *ran.host.listing() = Some(added);
                }
                // Boxed: it would make every event's future larger.
                Box::pin(ran.event(Event::Alarm(at), context)).await?;
            }
            Due::Add(entry) => match index.add(entry, sent_ms).await {
                Ok(()) => {
                    self.transaction(|tx| workflow::listed(tx, bedrock_lib::wall_ms()))
                        .await?;
                }
                Err(error) => failed(error),
            },
            Due::Remove(id) => match index.send(index::Op::Remove(id)).await {
                Ok(()) => self.finished = true,
                Err(error) => failed(error),
            },
            Due::Wait => {}
        }
        Ok(())
    }
}

#[async_trait]
impl Instance for WorkflowInstance {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        self.worker().await?.invoke(request).await
    }

    fn arrived(&mut self, at: tokio::time::Instant, request: &pb::InvokeRequest) {
        let request = pb::InvokeRequest {
            owner: request.owner.clone(),
            rpc: request.rpc.clone(),
            callers: request.callers.clone(),
            ..Default::default()
        };
        self.arrived = Some((at, request));
    }

    fn wall(&self) -> Option<Duration> {
        self.ran.as_ref().and_then(|ran| ran.wall())
    }

    fn workflow(&self) -> Option<String> {
        Some(self.owner.clone())
    }

    fn finished(&self) -> bool {
        self.finished
    }

    async fn event(&mut self, event: Event, context: &mut Context<'_>) -> Result<Vec<u8>, Error> {
        match event {
            Event::Alarm(at) => self.alarmed(at, context).await.map(|()| Vec::new()),
            // Before the load: another tenant never learns whether the Worker starts.
            Event::Request(request) if request.owner != self.owner => {
                Err(no_namespace(&self.actor.namespace))
            }
            event => Box::pin(self.worker().await?.event(event, context)).await,
        }
    }
}

/// The index of a workflow, as one of its instances reaches it.
struct Index {
    services: Arc<dyn Services>,
    namespace: String,
    /// The instance's, which names the index's region.
    id: String,
    owner: String,
}

impl Index {
    async fn send(self, op: index::Op) -> Result<(), Error> {
        let region = self.id.rsplit_once('_').map_or("", |(region, _)| region);
        let request = index::Request {
            owner: self.owner,
            revision: 0,
            op: Some(op),
        };
        let sent = self.services.index(region, &self.namespace, request);
        tokio::time::timeout(INDEX_LIMIT, sent)
            .await
            .map_err(|_| Error::Handler("the workflow index did not answer in time".into()))?
    }

    async fn add(self, entry: index::Entry, sent_ms: u64) -> Result<(), Error> {
        let add = index::Add {
            instance: Some(entry),
            sent_ms,
        };
        self.send(index::Op::Add(add)).await
    }
}

/// The caller may be another tenant, unknown until its event runs: only this host's log tells it about the Worker.
fn not_started(namespace: &str, worker: &str, error: &Error) -> Error {
    tracing::warn!(%namespace, %worker, %error, "a Durable Object could not start");
    Error::Handler(format!(
        "an object of actor namespace {namespace} could not start"
    ))
}

/// A started Worker or Durable Object.
struct Running {
    loaded: Arc<dyn Loaded>,
    target: Target,
    host: Arc<Host>,
    /// When the event about to run reached this host.
    arrived: Option<tokio::time::Instant>,
    /// What an object restarts with: its executor and its Worker. `None` for a Worker.
    restart: Option<(SandboxExecutor, String)>,
    /// The deployments revision this instance has seen: a lagging replica never takes it back to an older deployment.
    revision: u64,
    /// The tenant that sent it, and the objects whose events wait for it.
    owner: String,
    callers: Vec<ActorKey>,
    /// The method it calls, for a stub's method call.
    rpc: String,
    /// The running event's.
    sockets: Option<Arc<EventSockets>>,
    /// The attachments set or read in this wake, also by an earlier deployment's code: an event that waited at the input
    /// gate may bring an older one.
    // ponytail: one for each socket that had one, until its terminal event or the wake's end; drop them with the roster
    // if a wake outlives many sockets whose Gateway was lost.
    attachments: BTreeMap<String, Vec<u8>>,
}

/// An event's way to its [`Context`], which only the event's own future may use.
struct EventSockets {
    asks: mpsc::UnboundedSender<Ask>,
    /// The last lookup's answer.
    read: Mutex<Arc<[Connection]>>,
    effects: Mutex<Vec<pb::SocketEffect>>,
    limits: Option<bedrock_lib::websockets::Limits>,
}

/// What an event's code needs its [`Context`] for while it runs.
enum Ask {
    List(oneshot::Sender<Result<Arc<[Connection]>, Error>>),
    Accept(
        Box<pb::SocketConnection>,
        oneshot::Sender<Result<(), Error>>,
    ),
}

impl EventSockets {
    async fn ask<T>(
        &self,
        ask: impl FnOnce(oneshot::Sender<Result<T, Error>>) -> Ask,
    ) -> Result<T, Error> {
        let (answer, answered) = oneshot::channel();
        let _ = self.asks.send(ask(answer));
        answered
            .await
            .map_err(|_| Error::Handler("the event has finished".into()))?
    }

    async fn list(&self) -> Result<Json, Error> {
        let connections = self.ask(Ask::List).await?;
        *self.read.lock().unwrap_or_else(PoisonError::into_inner) = connections.clone();
        Ok(connections
            .iter()
            .filter(|c| c.outcome == pb::SocketOutcome::Accepted)
            .map(|c| {
                let attachment = String::from_utf8_lossy(&c.attachment);
                json!([c.reference.id, attachment, c.reference.tags])
            })
            .collect())
    }

    async fn accept(&self, connection: Box<pb::SocketConnection>) -> Result<(), Error> {
        self.ask(|answer| Ask::Accept(connection, answer)).await
    }

    /// Refuses effects over the event's limits while it still runs, so that it fails as if its code had thrown: an alarm
    /// stays set, and the code forgets them.
    fn stage(&self, effects: Vec<(String, SocketEffect)>) -> Result<(), Error> {
        use pb::socket_effect::Action;
        let effects = effects.into_iter().map(|(id, effect)| pb::SocketEffect {
            id,
            action: Some(match effect {
                SocketEffect::Text(text) => Action::Send(pb::SocketFrame {
                    data: text.into_bytes(),
                    text: true,
                }),
                SocketEffect::Blob(data) => Action::Send(pb::SocketFrame { data, text: false }),
                SocketEffect::Attachment(json) => Action::Attachment(json.into_bytes()),
                SocketEffect::Close { code, reason } => {
                    Action::Close(pb::SocketClose { code, reason })
                }
            }),
        });
        let limits = self
            .limits
            .as_ref()
            .ok_or_else(|| Error::Unsupported("WebSocket host is not configured".into()))?;
        let mut staged = self.effects.lock().unwrap_or_else(PoisonError::into_inner);
        let effects: Vec<_> = effects.collect();
        for effect in &effects {
            limits
                .effect(effect)
                .map_err(|e| Error::Handler(e.message().into()))?;
        }
        let all = || staged.iter().chain(&effects);
        if all().count() > limits.effects
            || all().map(Message::encoded_len).sum::<usize>() > limits.effect_bytes
        {
            return Err(Error::Handler("socket event output limit".into()));
        }
        staged.extend(effects);
        Ok(())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if matches!(self.target, Target::Object { .. }) {
            let (loaded, target) = (self.loaded.clone(), self.target.clone());
            ray::spawn(async move { loaded.release(&target).await });
        }
    }
}

impl Running {
    /// `callers` are the objects whose events wait for this one.
    async fn run(&self, call: Call, callers: Vec<ActorKey>) -> Result<pb::HttpResponse, Error> {
        let limits = self.host.settings.limits.unwrap_or_default();
        let wall = match call {
            Call::Alarm(_) => ALARM_WALL,
            Call::Queue(_) => queue::RUN_LIMIT,
            Call::Scheduled { .. } => limits.wall().min(bedrock_lib::cron::RUN_LIMIT),
            Call::Fetch(_) | Call::Rpc { .. } | Call::Socket(_) => limits.wall(),
        };
        let now = bedrock_lib::monotonic_now();
        let deadline = self.arrived.unwrap_or(now) + wall;
        // Nothing ran, so the instance is sound: not a limit stop, which would end its wake.
        if deadline <= now {
            return Err(Error::Handler(WAITED.into()));
        }
        let upgrade = match &call {
            Call::Fetch(request) => request.socket.clone(),
            _ => None,
        };
        let gate = Arc::new(Gate {
            host: self.host.clone(),
            ops: RwLock::new(()),
            failed: Mutex::new(None),
            d1_queries: AtomicU64::new(0),
            kv_ops: AtomicU64::new(0),
            bodies: Bodies::new(ASSET_BUDGET),
            deadline,
            callers,
            sockets: self.sockets.clone(),
            upgrade: Mutex::new(upgrade),
            accepted: AtomicBool::new(false),
        });
        let (reply, drained) = {
            let mut running = std::pin::pin!(self.loaded.call(&self.target, call, gate.clone()));
            let early = tokio::select! {
                biased;
                reply = &mut running => Some(reply),
                () = tokio::time::sleep_until(deadline) => None,
            };
            // The output gate: wait for every op of this call and refuse later ones.
            let drain = (deadline + DRAIN).saturating_duration_since(bedrock_lib::monotonic_now());
            let mut closed = std::pin::pin!(tokio::time::timeout(drain, async {
                let _none = gate.ops.write().await;
                gate.bodies.ended.store(true, Ordering::Release);
            }));
            match early {
                Some(reply) => (reply, closed.await),
                // Polled on while the ops in flight finish: none is cancelled, and no new one starts.
                None => {
                    let drained = tokio::select! {
                        biased;
                        drained = &mut closed => drained,
                        _ = &mut running => closed.await,
                    };
                    (Err(Error::Limit(Limit::Wall)), drained)
                }
            }
        };
        // A write is stuck in its quorum, and the caller's hop ends soon: give the storage up, which stops the object.
        if drained.is_err() {
            gate.bodies.ended.store(true, Ordering::Release);
            if let Some(storage) = &self.host.storage {
                storage.fence();
            }
            return Err(Error::Limit(Limit::Wall));
        }
        // Nothing ran, and a Worker keeps no instance in the process that could be lost.
        if matches!(
            (&self.target, &reply),
            (Target::Worker, Err(Error::Refused(_)))
        ) {
            return reply;
        }
        if reply.is_err()
            && let Some(limit) = self.loaded.limit_hit().await
        {
            return Err(Error::Limit(limit));
        }
        // A dead process lost the instance: the actor host drops this wake on a volume error, so the next event starts
        // a new one. The failed event is answered, not replayed.
        if reply.is_err() && !self.loaded.alive() {
            return Err(Error::Volume(crate::actors::volume::Error::Fenced(
                "the sandbox process exited".into(),
            )));
        }
        if let Some(error) = gate
            .failed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            return Err(error);
        }
        let mut response = reply?;
        response.accepted = response.status == 101 && gate.accepted.load(Ordering::Acquire);
        if response.status == 101 && !response.accepted {
            return Err(Error::Handler(
                "a 101 answer needs a WebSocket that an object accepted with ctx.acceptWebSocket()"
                    .into(),
            ));
        }
        Ok(response)
    }
}

#[async_trait]
impl Instance for Running {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        // An object answers only its owner's deployments, as a D1 database does (#206).
        if matches!(self.target, Target::Object { .. })
            && (self.owner.is_empty() || self.owner != self.host.record.owner)
        {
            let namespace = self.host.object.as_ref().map_or("", |(id, _)| id);
            return Err(no_namespace(namespace));
        }
        let callers = std::mem::take(&mut self.callers);
        let method = std::mem::take(&mut self.rpc);
        let rpc = !method.is_empty();
        let call = if !rpc {
            Call::Fetch(
                pb::HttpRequest::decode(request.as_slice())
                    .map_err(|e| Error::Handler(format!("not an HTTP request: {e}")))?,
            )
        } else {
            Call::Rpc {
                method,
                args: request,
            }
        };
        let mut response = self.run(call, callers).await?;
        if rpc && response.body.len() > MAX_RPC {
            response = rpc_too_large();
        }
        Ok(response.encode_to_vec())
    }

    async fn event(&mut self, event: Event, context: &mut Context<'_>) -> Result<Vec<u8>, Error> {
        let (asks, mut asked) = mpsc::unbounded_channel();
        let sockets = Arc::new(EventSockets {
            asks,
            read: Mutex::default(),
            effects: Mutex::default(),
            limits: context.limits().cloned(),
        });
        self.sockets = Some(sockets.clone());
        let tags = match &event {
            Event::Socket(event) => event
                .connection
                .as_ref()
                .and_then(|c| context.tags(&c.id))
                .map(<[String]>::to_vec),
            _ => None,
        };
        let reply = {
            let run = async {
                match event {
                    Event::Request(request) => self.invoke(request.payload).await,
                    Event::Alarm(at) => self.alarm(at).await.map(|()| Vec::new()),
                    Event::Socket(mut event) => {
                        if event.kind == pb::socket_event::Kind::Abandoned as i32 && tags.is_none()
                        {
                            // The accepting event failed, so the object has never had this socket.
                            return Ok(Vec::new());
                        }
                        if let Some(connection) = &mut event.connection {
                            connection.tags = tags.unwrap_or_default();
                        }
                        let id = event.connection.as_ref().map_or("", |c| &c.id);
                        if let Some(own) = self.attachments.get(id) {
                            event.attachment.clone_from(own);
                        }
                        if event.kind != pb::socket_event::Kind::Message as i32 {
                            self.attachments.remove(id);
                        }
                        // Boxed, as the other two are: it would make every event's future larger.
                        Box::pin(self.run(Call::Socket(event), Vec::new())).await?;
                        Ok(Vec::new())
                    }
                }
            };
            let answer = async {
                while let Some(asked) = asked.recv().await {
                    match asked {
                        Ask::List(answer) => {
                            let _ = answer.send(context.connections().await);
                        }
                        Ask::Accept(connection, answer) => {
                            let _ = answer.send(context.accept(*connection).await);
                        }
                    }
                }
            };
            tokio::select! {
                biased;
                reply = run => reply,
                () = answer => unreachable!("`sockets` holds a sender"),
            }
        };
        // Also what a failed event read. An older value, or one set in this wake, stays.
        let read =
            std::mem::take(&mut *sockets.read.lock().unwrap_or_else(PoisonError::into_inner));
        for c in read
            .iter()
            .filter(|c| c.outcome == pb::SocketOutcome::Accepted)
        {
            self.attachments
                .entry(c.reference.id.clone())
                .or_insert_with(|| c.attachment.clone());
        }
        let reply = reply?;
        let effects = std::mem::take(
            &mut *sockets
                .effects
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        context.stage(effects).await?;
        for effect in context.effects() {
            if let Some(pb::socket_effect::Action::Attachment(value)) = &effect.action {
                self.attachments.insert(effect.id.clone(), value.clone());
            }
        }
        Ok(reply)
    }

    /// Restarts an object on its Worker's active deployment if that is another one (module docs).
    async fn refresh(&mut self) -> Result<(), Error> {
        let (Some((executor, worker)), Some((namespace, id))) = (&self.restart, &self.host.object)
        else {
            return Ok(());
        };
        let (deployment, revision) = executor
            .services
            .active(worker, self.revision)
            .await
            .map_err(|error| not_started(namespace, worker, &error))?;
        self.revision = revision;
        if deployment == self.host.deployment_id {
            return Ok(());
        }
        let storage = self.host.storage()?.clone();
        let spec = ExecutionSpec::Actor {
            actor: pb::Actor {
                namespace: namespace.clone(),
                id: id.clone(),
                kind: if self.is_workflow() {
                    Kind::Workflow
                } else {
                    Kind::Do
                } as i32,
            },
            storage: storage.clone(),
        };
        // Boxed: rare, and it would make every event's future larger.
        let started = Box::pin(executor.running(spec, Some((deployment, revision)))).await?;
        // The old code's connection settings (its pragmas) end with it.
        storage.close().await;
        let attachments = std::mem::take(&mut self.attachments);
        *self = started;
        self.attachments = attachments;
        Ok(())
    }

    fn arrived(&mut self, at: tokio::time::Instant, request: &pb::InvokeRequest) {
        self.arrived = Some(at);
        self.owner.clone_from(&request.owner);
        self.rpc.clone_from(&request.rpc);
        self.callers = request
            .callers
            .iter()
            .map(|a| (a.namespace.clone(), a.id.clone()))
            .collect();
    }

    async fn queue(&mut self, batch: &Batch) -> Result<Vec<MessageOutcome>, Error> {
        let batch = Arc::new(batch.clone());
        let count = batch.messages.len();
        let response = self.run(Call::Queue(batch), Vec::new()).await?;
        let outcomes: Vec<MessageOutcome> = serde_json::from_slice(&response.body)
            .map_err(|e| Error::Handler(format!("queue() answered no outcomes: {e}")))?;
        if outcomes.len() != count {
            return Err(Error::Handler("queue() answered too few outcomes".into()));
        }
        Ok(outcomes)
    }

    fn wall(&self) -> Option<Duration> {
        Some(self.host.settings.limits.unwrap_or_default().wall())
    }

    async fn scheduled(&mut self, cron: &str, at_ms: u64) -> Result<(), Error> {
        let cron = cron.to_owned();
        self.run(Call::Scheduled { cron, at: at_ms }, Vec::new())
            .await?;
        Ok(())
    }

    async fn alarm(&mut self, at_ms: u64) -> Result<(), Error> {
        self.host.alarm_written.store(false, Ordering::Relaxed);
        let ran = self.run(Call::Alarm(at_ms), Vec::new()).await;
        if let Err(error) = ran {
            // A storage given up takes no strike.
            if matches!(error, Error::Limit(_))
                && self.pending(at_ms)?
                && self.host.storage()?.serving()
            {
                strike(self.host.storage()?, at_ms, self.is_workflow()).await?;
            }
            return Err(error);
        }
        // The handler ran. Clear the alarm unless it wrote one, even at the same time; a kill before the clear fires
        // it again, so alarms are at least once, as Cloudflare's are.
        if self.pending(at_ms)? {
            set_alarm(self.host.storage()?, None).await?;
        }
        Ok(())
    }
}

impl Running {
    fn is_workflow(&self) -> bool {
        matches!(self.target, Target::Object { workflow: true, .. })
    }

    /// Whether the alarm that fired is still set: the handler wrote none, not even at the same time.
    fn pending(&self, at_ms: u64) -> Result<bool, Error> {
        let storage = self.host.storage()?;
        Ok(!self.host.alarm_written.load(Ordering::Relaxed) && storage.alarm_ms() == Some(at_ms))
    }
}

const ALARM_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS _cf_ALARM (at INTEGER NOT NULL, strikes INTEGER NOT NULL)";

/// Sets or clears the alarm and, in the same entry, the count of limit stops, which was the replaced alarm's.
async fn set_alarm(storage: &Storage, at_ms: Option<u64>) -> Result<(), Error> {
    storage
        .sql_with_alarm(
            |tx| {
                tx.execute(ALARM_TABLE, [])?;
                // A `WHERE`, so an empty table is not rewritten by every `setAlarm`.
                tx.execute("DELETE FROM _cf_ALARM WHERE strikes > 0", [])
                    .map(drop)
            },
            at_ms,
        )
        .await?
        .map_err(sql)
}

/// Counts a limit stop of the alarm at `at_ms` and moves it, or drops it after the last retry, in one entry. The count
/// is of this alarm: a row whose time is not the alarm's is left from an earlier one. With `keep` it is never dropped: a
/// workflow without its alarm would never go on, and its engine counts the stops of its own code. An alarm that a call
/// beside the gate moved meanwhile stays.
async fn strike(storage: &Storage, at_ms: u64, keep: bool) -> Result<(), Error> {
    let at = at_ms.cast_signed();
    let now = bedrock_lib::wall_ms();
    storage
        .sql_moving_alarm(None, |tx| {
            if storage.alarm_ms() != Some(at_ms) {
                return Ok(((), None));
            }
            tx.execute(ALARM_TABLE, [])?;
            let strikes = tx
                .query_row("SELECT strikes FROM _cf_ALARM WHERE at = ?1", [at], |row| {
                    row.get::<_, u32>(0)
                })
                .optional()?
                .unwrap_or(0);
            let next = (keep || strikes < ALARM_RETRIES)
                .then(|| now + (2000 << strikes.min(ALARM_RETRIES)));
            tx.execute("DELETE FROM _cf_ALARM", [])?;
            if let Some(next) = next {
                tx.execute(
                    "INSERT INTO _cf_ALARM (at, strikes) VALUES (?1, ?2)",
                    (next.cast_signed(), strikes + 1),
                )?;
            }
            Ok(((), Some(next)))
        })
        .await?
        .map_err(sql)
}

/// One call's view of the host: ops run until it has ended.
struct Gate {
    host: Arc<Host>,
    /// Read by every op while it runs.
    ops: RwLock<()>,
    failed: Mutex<Option<Error>>,
    d1_queries: AtomicU64,
    kv_ops: AtomicU64,
    bodies: Bodies,
    /// When the event's wall time ends.
    deadline: tokio::time::Instant,
    callers: Vec<ActorKey>,
    sockets: Option<Arc<EventSockets>>,
    /// The client's connection this call's request came with, until it accepts it or an object it calls does (#267).
    upgrade: Mutex<Option<Box<pb::SocketConnection>>>,
    accepted: AtomicBool,
}

impl Gate {
    fn upgrade(&self) -> std::sync::MutexGuard<'_, Option<Box<pb::SocketConnection>>> {
        self.upgrade.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hands the client's connection to an op that may accept it, and returns it.
    fn offer(&self, op: &mut HostOp) -> Option<Box<pb::SocketConnection>> {
        match op {
            HostOp::Fetch {
                headers, socket, ..
            } if headers.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("upgrade") && value.eq_ignore_ascii_case("websocket")
            }) =>
            {
                *socket = self.upgrade().take();
                socket.clone()
            }
            HostOp::SocketEffects {
                accept: Some(_),
                socket,
                ..
            } => {
                *socket = self.upgrade().take();
                socket.clone()
            }
            _ => None,
        }
    }
}

#[async_trait]
impl HostChannel for Gate {
    async fn handle(&self, mut op: HostOp, body: Bytes) -> Result<HostReply, Error> {
        let _running = self.ops.read().await;
        if self.bodies.ended.load(Ordering::Acquire) {
            return Err(Error::Handler("the event has finished".into()));
        }
        if matches!(op, HostOp::D1 { .. })
            && self.d1_queries.fetch_add(1, Ordering::Relaxed) >= u64::from(D1_QUERIES)
        {
            return Ok(HostReply::Response(crate::builtin::d1::refused_response(
                crate::builtin::d1::sql_error("Too many API requests by single Worker invocation"),
            )));
        }
        if matches!(op, HostOp::Kv { .. } | HostOp::Queue { .. })
            && self.kv_ops.fetch_add(1, Ordering::Relaxed) >= u64::from(KV_OPS)
        {
            return Err(Error::Handler(
                "Too many API requests by single Worker invocation".into(),
            ));
        }
        // The permit is held until a failure is recorded, so the closing gate sees it.
        // A call out ends with the event; a stub's sooner, by a second or half of a shorter time left, so the code can
        // still answer its failure. Storage ops are not cancelled: a commit left half-way fences the storage.
        let remote = matches!(
            op,
            HostOp::Fetch { .. }
                | HostOp::Rpc { .. }
                | HostOp::D1 { .. }
                | HostOp::Kv { .. }
                | HostOp::Queue { .. }
                | HostOp::Asset { .. }
                | HostOp::WebSockets
        );
        let mut left = self
            .deadline
            .saturating_duration_since(bedrock_lib::monotonic_now());
        if matches!(op, HostOp::Fetch { .. } | HostOp::Rpc { .. }) {
            left -= STUB_MARGIN.min(left / 2);
        }
        let offered = self.offer(&mut op);
        // Boxed: a stub's call nests another event's future in this one.
        let handled = Box::pin(self.host.handle(
            op,
            body,
            &self.bodies,
            self.deadline,
            &self.callers,
            self.sockets.as_deref(),
        ));
        let handled = if remote {
            tokio::time::timeout(left, handled)
                .await
                .unwrap_or_else(|_| {
                    Err(Error::Handler(
                        "the call out ran past the event's time limit".into(),
                    ))
                })
        } else {
            handled.await
        };
        match (&handled, offered) {
            // An object answered without it, so another may still have it. After an error it may be taken.
            (Ok(HostReply::Response(response)), Some(socket)) if !response.accepted => {
                *self.upgrade() = Some(socket);
            }
            (Ok(_), Some(_)) => self.accepted.store(true, Ordering::Release),
            _ => {}
        }
        match handled {
            Err(Error::Volume(error)) => {
                let detail = format!("storage failed: {error}");
                self.failed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get_or_insert(Error::Volume(error));
                Err(Error::Handler(detail))
            }
            other => other,
        }
    }
}

/// The host side of an instance's calls.
struct Host {
    /// `None` for a Worker.
    storage: Option<Storage>,
    settings: Arc<Settings>,
    /// The deployment this instance runs, whose assets the `ASSETS` binding reads. The other bindings
    /// reach only its owner's databases and namespaces. The sandbox never sees either.
    deployment_id: String,
    record: Deployment,
    services: Arc<dyn Services>,
    /// The Worker's, shared with its other instances on this host.
    worker_assets: Arc<Semaphore>,
    /// Set by an alarm write, so an alarm handler that set one is not cleared after it.
    alarm_written: AtomicBool,
    /// An object's actor namespace and ID.
    object: Option<ActorKey>,
    /// A workflow instance's add to its index, beside the event that sent it (#294).
    listing: Mutex<Option<tokio::task::JoinHandle<Result<(), Error>>>>,
}

/// How long one request to a workflow's index takes at most.
const INDEX_LIMIT: Duration = Duration::from_secs(30);
/// How long the commit that ends an event waits for the answer to its add.
const LISTED_WAIT: Duration = Duration::from_secs(1);

/// An object's actor namespace and ID.
type ActorKey = (String, String);
const MAX_CALLERS: usize = 16;
/// The most a method call's encoded arguments, or its answer, may take (S-25).
const MAX_RPC: usize = 32 << 20;

/// A method call's answer over [`MAX_RPC`], in the shim's encoding: the caller's code is thrown the shim's error.
fn rpc_too_large() -> pb::HttpResponse {
    pb::HttpResponse {
        status: 200,
        body: br#"["o",[["error",["e","DataCloneError","a method call carries at most 32 MiB",["u"]]]]]"#
            .to_vec(),
        ..Default::default()
    }
}
const STUB_MARGIN: Duration = Duration::from_secs(1);
/// How long past its wall time an event waits for the ops in flight: a caller's hop allows 5 s past the longest.
const DRAIN: Duration = Duration::from_secs(2);
/// The refusal of an event that waited behind another.
pub(crate) const BUSY: &str =
    "the event waited for the object behind another event, past its time limit";
/// The refusal of one whose time had passed for any other reason, such as a slow restart.
const WAITED: &str = "the event waited for the object past its wall-time limit";
/// Retries of an alarm handler a limit stopped, as Cloudflare's.
pub const ALARM_RETRIES: u32 = 6;

/// Cloudflare's limits for the KV API.
const MAX_KEY: usize = 2048;
const MAX_VALUE: usize = 128 << 10;
const KV_TABLE: &str =
    "CREATE TABLE IF NOT EXISTS _cf_KV (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID";

/// How long one storage op's SQL may run, on a host thread: Cloudflare's default CPU limit of a request.
const SQL_LIMIT: Duration = Duration::from_secs(30);
/// The values all statements of one op may answer, about as JSON, so a query cannot fill the host's memory.
const MAX_RESULTS: usize = crate::builtin::d1::MAX_RESULT;

/// Takes `weight` from an op's result budget, or fails once it is spent.
fn spend(budget: &mut usize, weight: usize) -> rusqlite::Result<()> {
    *budget = budget.checked_sub(weight).ok_or_else(|| {
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_TOOBIG),
            Some(format!("the results exceed {MAX_RESULTS} bytes")),
        )
    })?;
    Ok(())
}

/// At least `s`'s length as a JSON string: escapes take two bytes, control characters up to six.
fn encoded(s: &str) -> usize {
    2 + s
        .bytes()
        .map(|b| match b {
            b'"' | b'\\' => 2,
            0..=0x1f => 6,
            _ => 1,
        })
        .sum::<usize>()
}

fn sql(error: rusqlite::Error) -> Error {
    Error::Handler(format!("SQL: {error}"))
}

impl Host {
    fn storage(&self) -> Result<&Storage, Error> {
        self.storage
            .as_ref()
            .ok_or_else(|| Error::Handler("a Worker has no storage".into()))
    }

    /// Runs `f` as one transaction within [`SQL_LIMIT`] and by `until`, after its quorum.
    async fn transaction<R>(
        &self,
        until: tokio::time::Instant,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
    ) -> Result<R, Error> {
        self.transaction_moving_alarm(until, |tx| Ok((f(tx)?, None)))
            .await
    }

    /// [`Host::transaction`] with the alarm `f` answers ([`Storage::sql_moving_alarm`]).
    async fn transaction_moving_alarm<R>(
        &self,
        until: tokio::time::Instant,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<(R, workflow::Alarm)>,
    ) -> Result<R, Error> {
        let at = (bedrock_lib::monotonic_now() + SQL_LIMIT).min(until);
        match self.storage()?.sql_moving_alarm(Some(at), f).await {
            // Nothing was appended and the writer still serves: the code gets an error it can catch, as for D1, where
            // a volume error would stop the object.
            Err(volume::Error::TooLarge(bytes)) => Err(Error::Handler(format!(
                "SQL: the transaction's changes ({bytes} bytes) exceed the maximum size: SQLITE_TOOBIG"
            ))),
            ran => ran?.map_err(sql),
        }
    }

    fn listing(
        &self,
    ) -> std::sync::MutexGuard<'_, Option<tokio::task::JoinHandle<Result<(), Error>>>> {
        self.listing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the add of this event was answered, waiting briefly for it.
    async fn answered(&self) -> bool {
        let added = self.listing().take();
        match added {
            Some(added) => matches!(
                tokio::time::timeout(LISTED_WAIT, added).await,
                Ok(Ok(Ok(())))
            ),
            None => false,
        }
    }

    async fn handle(
        &self,
        op: HostOp,
        body: Bytes,
        bodies: &Bodies,
        until: tokio::time::Instant,
        callers: &[ActorKey],
        sockets: Option<&EventSockets>,
    ) -> Result<HostReply, Error> {
        let sockets = || sockets.ok_or_else(|| Error::Handler("a Worker has no sockets".into()));
        let reply = match op {
            HostOp::WebSockets => sockets()?.list().await?,
            HostOp::SocketEffects {
                effects,
                accept,
                socket,
            } => {
                let sockets = sockets()?;
                sockets.stage(effects)?;
                if let Some(tags) = accept {
                    let mut connection = socket.ok_or_else(|| {
                        Error::Handler(
                            "this request has no WebSocket to accept: it is not an upgrade, or another object has it"
                                .into(),
                        )
                    })?;
                    connection.tags = tags;
                    sockets.accept(connection).await?;
                }
                Json::Null
            }
            HostOp::Fetch {
                binding,
                id,
                method,
                url,
                headers,
                socket,
            } => {
                let headers = headers.into_iter();
                let request = pb::HttpRequest {
                    method,
                    url,
                    headers: headers
                        .map(|(name, value)| pb::Header { name, value })
                        .collect(),
                    body: body.to_vec(),
                    socket,
                };
                let payload = request.encode_to_vec();
                return self
                    .stub(&binding, id, String::new(), payload, callers)
                    .await;
            }
            HostOp::Rpc {
                binding,
                id,
                method,
            } => {
                // An empty name would be taken for a `fetch`.
                if method.is_empty() {
                    return Err(Error::Handler("a method has a name".into()));
                }
                // Refused before it is routed: the shim's count is only an early stop.
                if body.len() > MAX_RPC {
                    return Ok(HostReply::Response(rpc_too_large()));
                }
                return self
                    .stub(&binding, id, method, body.to_vec(), callers)
                    .await;
            }
            HostOp::D1 { binding, path } => return self.d1(&binding, path, body).await,
            HostOp::Kv { binding, call } => return self.kv(&binding, call, body).await,
            HostOp::Queue { binding, messages } => {
                self.send(&binding, messages, body).await?;
                Json::Null
            }
            HostOp::Asset {
                binding,
                path,
                head,
            } => return self.asset(&binding, &path, head, bodies).await,
            HostOp::Sql { statements } => Json::Array(
                self.transaction(until, |tx| execute(tx, &statements))
                    .await?,
            ),
            HostOp::Get { .. }
            | HostOp::Put { .. }
            | HostOp::Delete { .. }
            | HostOp::List { .. }
            | HostOp::DeleteAll => {
                check(&op)?;
                self.transaction(until, |tx| kv(tx, &op)).await?
            }
            HostOp::Workflow { step } => {
                let ends = matches!(
                    step,
                    workflow::Engine::Wait { .. } | workflow::Engine::Finish { .. }
                );
                // Stored in the commit that ends the event, which then knows which alarm it needs.
                let listed = ends && self.answered().await;
                let run = |tx: &Transaction<'_>| {
                    // Read here, after the wait for the storage: a retention counts from its commit.
                    let now = bedrock_lib::wall_ms();
                    if listed {
                        workflow::listed(tx, now)?;
                    }
                    let (reply, alarm) = workflow::engine(tx, &step, now)?;
                    Ok(((reply, alarm.is_some()), alarm))
                };
                let (reply, moved) = self.transaction_moving_alarm(until, run).await?;
                if moved {
                    self.alarm_written.store(true, Ordering::Relaxed);
                }
                reply
            }
            HostOp::GetAlarm => json!(self.storage()?.alarm_ms()),
            HostOp::SetAlarm { at } => {
                self.alarm_written.store(true, Ordering::Relaxed);
                set_alarm(self.storage()?, at).await?;
                Json::Null
            }
        };
        Ok(HostReply::Json(reply))
    }

    /// A D1 binding's query, sent to the database's actor through this cell's Gateway like a stub's `fetch`.
    async fn d1(&self, binding: &str, path: D1Path, body: Bytes) -> Result<HostReply, Error> {
        let binding = self
            .settings
            .bindings
            .iter()
            .find(|b| b.name == binding && !b.d1.is_empty())
            .ok_or_else(|| Error::Handler(format!("no D1 binding {binding}")))?;
        ActorId::hash_of(&binding.d1)
            .map_err(|e| Error::Handler(format!("invalid D1 database ID: {e}")))?;
        let request = pb::HttpRequest {
            method: "POST".into(),
            url: match path {
                D1Path::Query => "/query",
                D1Path::Raw => "/raw",
            }
            .into(),
            headers: vec![pb::Header {
                name: "content-type".into(),
                value: "application/json".into(),
            }],
            body: body.to_vec(),
            ..Default::default()
        };
        let reply = self
            .services
            .call(pb::InvokeRequest {
                actor: Some(bedrock_lib::d1::actor(&binding.d1)),
                payload: request.encode_to_vec(),
                owner: self.record.owner.clone(),
                ..Default::default()
            })
            .await?;
        let response = pb::HttpResponse::decode(reply.as_slice())
            .map_err(|e| Error::Handler(format!("the database answered no HTTP response: {e}")))?;
        Ok(HostReply::Response(response))
    }

    /// A queue binding's send, to the queue's actor, which checks the deployment's owner.
    async fn send(&self, binding: &str, produced: Vec<Produced>, body: Bytes) -> Result<(), Error> {
        let binding = self
            .settings
            .bindings
            .iter()
            .find(|b| b.name == binding && !b.queue.is_empty())
            .ok_or_else(|| Error::Handler(format!("no queue binding {binding}")))?;
        ActorId::hash_of(&binding.queue)
            .map_err(|e| Error::Handler(format!("invalid queue ID: {e}")))?;
        if produced.len() > queue::MAX_SEND_MESSAGES || body.len() > queue::MAX_SEND_BYTES {
            return Err(Error::Handler(
                "sendBatch() takes at most 100 messages of 256000 bytes together".into(),
            ));
        }
        let mut rest = &body[..];
        let mut messages = Vec::with_capacity(produced.len());
        for message in produced {
            if message.len > queue::MAX_MESSAGE_BYTES || message.len > rest.len() {
                return Err(Error::Handler("a message exceeds 128000 bytes".into()));
            }
            let (content, after) = rest.split_at(message.len);
            rest = after;
            let content_type = match message.content_type.as_str() {
                "json" => queue::ContentType::Json,
                "text" => queue::ContentType::Text,
                "bytes" => queue::ContentType::Bytes,
                other => return Err(Error::Handler(format!("unknown contentType {other}"))),
            };
            if message
                .delay_seconds
                .is_some_and(|s| s > queue::MAX_DELAY_S)
            {
                return Err(Error::Handler("delaySeconds is at most 86400".into()));
            }
            messages.push(queue::Message {
                id: bedrock_lib::uuid(),
                content_type: content_type as i32,
                delay_s: message.delay_seconds,
                body: content.to_vec(),
            });
        }
        let send = queue::Op::Send(queue::Send {
            owner: self.record.owner.clone(),
            messages,
        });
        let request = queue::Request { op: Some(send) }.encode_to_vec();
        self.services
            .call(pb::InvokeRequest {
                actor: Some(queue::actor(&binding.queue)),
                payload: request,
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    /// A KV binding's call, checked against the deployment's owner.
    async fn kv(&self, binding: &str, call: KvOp, body: Bytes) -> Result<HostReply, Error> {
        let binding = self
            .settings
            .bindings
            .iter()
            .find(|b| b.name == binding && !b.kv.is_empty())
            .ok_or_else(|| Error::Handler(format!("no KV binding {binding}")))?;
        let body = self
            .services
            .kv(&self.record.owner, &binding.kv, call, &body)
            .await?;
        Ok(HostReply::Response(pb::HttpResponse {
            status: 200,
            body,
            ..Default::default()
        }))
    }

    /// The `ASSETS` binding's answer for `path`, resolved as the Gateway resolves it. An unavailable read is an error,
    /// never a 404.
    async fn asset(
        &self,
        binding: &str,
        path: &str,
        head: bool,
        bodies: &Bodies,
    ) -> Result<HostReply, Error> {
        self.settings
            .bindings
            .iter()
            .find(|b| b.name == binding && b.assets)
            .ok_or_else(|| Error::Handler(format!("no assets binding {binding}")))?;
        let header = |name: &str, value: String| pb::Header {
            name: name.into(),
            value,
        };
        let plain = |status, body: &str| {
            Ok(HostReply::Response(pb::HttpResponse {
                status,
                headers: vec![header("content-type", "text/plain; charset=utf-8".into())],
                body: body.into(),
                ..Default::default()
            }))
        };
        let Some(path) = deploy::decode_path(path) else {
            return plain(400, "path is not UTF-8");
        };
        let (id, revision) = (&self.deployment_id, self.record.cdn_revision);
        let mut row = self
            .services
            .path_row(id, &deploy::asset_path(&path), revision)
            .await?;
        if row.is_none()
            && let Some(fallback) = self.record.fallback_path()
        {
            row = self.services.path_row(id, fallback, revision).await?;
        }
        let Some(row) = row else {
            return plain(404, "not found");
        };
        if head {
            return Ok(HostReply::Response(pb::HttpResponse {
                status: 200,
                headers: vec![
                    header("content-type", row.content_type),
                    header(ASSET_SIZE, row.size.to_string()),
                ],
                body: Vec::new(),
                ..Default::default()
            }));
        }
        let cost = row.size.clamp(ASSET_FLOOR, cdn::CHUNK) as u32;
        let permit = bodies
            .budget
            .clone()
            .try_acquire_many_owned(cost)
            .map_err(|_| {
                Error::Handler("too many unread assets; read or cancel their bodies".into())
            })?;
        let worker_permit = self
            .worker_assets
            .clone()
            .try_acquire_many_owned(cost)
            .map_err(|_| {
                Error::Handler(
                    "this Worker's calls hold too many unread assets on this host; try again"
                        .into(),
                )
            })?;
        let body = self.services.asset(&row.sha256, row.size).await?.0;
        let held = (body, (permit, worker_permit), bodies.ended.clone());
        let body = stream::try_unfold(held, |(mut body, permit, ended)| async move {
            if ended.load(Ordering::Acquire) {
                return Err(Error::Handler("the event has finished".into()));
            }
            let piece = body.try_next().await?;
            Ok(piece.map(|piece| (piece, (body, permit, ended))))
        });
        Ok(HostReply::Asset {
            content_type: row.content_type,
            size: row.size,
            body: AssetBody(body.boxed()),
        })
    }

    /// A stub's `fetch`, or with `rpc` its method call, to object `id`.
    async fn stub(
        &self,
        binding: &str,
        id: String,
        rpc: String,
        payload: Vec<u8>,
        callers: &[ActorKey],
    ) -> Result<HostReply, Error> {
        let (target, kind) = self
            .settings
            .bindings
            .iter()
            .find(|b| b.name == binding)
            .and_then(|b| {
                [(&b.durable_object, Kind::Do), (&b.workflow, Kind::Workflow)]
                    .into_iter()
                    .find(|(target, _)| !target.is_empty())
            })
            .ok_or_else(|| Error::Handler(format!("no Durable Object binding {binding}")))?;
        ActorId::hash_of(&id).map_err(|e| Error::Handler(format!("invalid object ID: {e}")))?;
        // As for a KV binding: another tenant's namespace, or a built-in actor's, is refused before a call wakes or
        // claims anything there, and an unreadable record fails the call unsent.
        let namespace = self.services.namespace(target).await?;
        if namespace.owner != self.record.owner || namespace.kind != kind as i32 {
            return Err(no_namespace(target));
        }
        // An instance in another region than its record would be a second one of the same ID, which the API never finds.
        if kind == Kind::Workflow && !id.starts_with(&format!("{}_", namespace.region)) {
            return Err(Error::Handler(format!(
                "workflow {target} lives in region {}, not in the binding's",
                namespace.region
            )));
        }
        let actor = pb::Actor {
            namespace: target.clone(),
            id,
            kind: kind as i32,
        };
        // Every object in the chain holds its input gate until this event ends. A workflow's calls take none.
        let gated = kind != Kind::Workflow || rpc != bedrock_lib::workflow::RPC;
        let callers = callers.iter().chain(&self.object).filter(|_| gated);
        let chain: Vec<ActorKey> = callers.cloned().collect();
        if chain.contains(&(actor.namespace.clone(), actor.id.clone())) {
            return Err(Error::Handler(
                "this call would deadlock: the object is waiting for this event".into(),
            ));
        }
        if chain.len() > MAX_CALLERS {
            return Err(Error::Handler(
                "too many objects are calling each other".into(),
            ));
        }
        // The object's host checks the owner again.
        let callers = chain.into_iter().map(|(namespace, id)| pb::Actor {
            namespace,
            id,
            kind: Kind::Do as i32,
        });
        let reply = self
            .services
            .call(pb::InvokeRequest {
                actor: Some(actor),
                payload,
                rpc,
                owner: self.record.owner.clone(),
                callers: callers.collect(),
                ..Default::default()
            })
            .await?;
        let response = pb::HttpResponse::decode(reply.as_slice())
            .map_err(|e| Error::Handler(format!("the object answered no HTTP response: {e}")))?;
        Ok(HostReply::Response(response))
    }
}

/// Cloudflare's key and value limits.
fn check(op: &HostOp) -> Result<(), Error> {
    let (keys, values): (Vec<&String>, Vec<&String>) = match op {
        HostOp::Get { keys } | HostOp::Delete { keys } => (keys.iter().collect(), Vec::new()),
        HostOp::Put { entries } => (entries.keys().collect(), entries.values().collect()),
        _ => (Vec::new(), Vec::new()),
    };
    if keys.iter().any(|k| k.len() > MAX_KEY) {
        return Err(Error::Handler("a key exceeds 2048 bytes".into()));
    }
    if values.iter().any(|v| v.len() > MAX_VALUE) {
        return Err(Error::Handler("a value exceeds 128 KiB".into()));
    }
    Ok(())
}

/// The KV API over the hidden `_cf_KV` table.
fn kv(tx: &Transaction<'_>, op: &HostOp) -> rusqlite::Result<Json> {
    tx.execute(KV_TABLE, [])?;
    let mut budget = MAX_RESULTS;
    Ok(match op {
        HostOp::Get { keys } => {
            let mut get = tx.prepare("SELECT value FROM _cf_KV WHERE key = ?1")?;
            let mut found = serde_json::Map::new();
            for key in keys {
                if found.contains_key(key) {
                    continue;
                }
                if let Some(value) = get
                    .query_row([key], |row| row.get::<_, String>(0))
                    .optional()?
                {
                    // `"key":"value",`
                    spend(&mut budget, encoded(key) + encoded(&value) + 2)?;
                    found.insert(key.clone(), Json::String(value));
                }
            }
            Json::Object(found)
        }
        HostOp::Put { entries } => {
            let mut put =
                tx.prepare("INSERT OR REPLACE INTO _cf_KV (key, value) VALUES (?1, ?2)")?;
            for (key, value) in entries {
                put.execute([key, value])?;
            }
            Json::Null
        }
        HostOp::Delete { keys } => {
            let mut delete = tx.prepare("DELETE FROM _cf_KV WHERE key = ?1")?;
            json!(
                keys.iter()
                    .try_fold(0, |n, key| delete.execute([key]).map(|d| n + d))?
            )
        }
        HostOp::List {
            prefix,
            start,
            end,
            limit,
            reverse,
        } => {
            let order = if *reverse { "DESC" } else { "ASC" };
            let mut list = tx.prepare(&format!(
                "SELECT key, value FROM _cf_KV \
                 WHERE substr(CAST(key AS BLOB), 1, length(CAST(?1 AS BLOB))) = CAST(?1 AS BLOB) \
                 AND (?2 IS NULL OR key >= ?2) AND (?3 IS NULL OR key < ?3) ORDER BY key {order} LIMIT ?4"
            ))?;
            let limit = limit.map_or(-1, i64::from);
            let mut rows = list.query(rusqlite::params![prefix, start, end, limit])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let (key, value) = (row.get_ref(0)?.as_str()?, row.get_ref(1)?.as_str()?);
                // `["key","value"],`
                spend(&mut budget, encoded(key) + encoded(value) + 4)?;
                out.push(json!([key, value]));
            }
            Json::Array(out)
        }
        HostOp::DeleteAll => {
            tx.execute("DELETE FROM _cf_KV", [])?;
            Json::Null
        }
        _ => unreachable!("not a KV op"),
    })
}

/// Customer statements, with the hidden tables, other databases and transaction control refused.
fn execute(tx: &Transaction<'_>, statements: &[Statement]) -> rusqlite::Result<Vec<Json>> {
    let mut budget = MAX_RESULTS;
    storage::guarded(tx, || {
        statements
            .iter()
            .map(|s| {
                storage::in_time()?;
                statement(tx, s, &mut budget)
            })
            .collect()
    })
}

fn statement(
    tx: &Transaction<'_>,
    statement: &Statement,
    budget: &mut usize,
) -> rusqlite::Result<Json> {
    let mut prepared = tx.prepare(&statement.sql)?;
    let columns: Vec<String> = prepared.column_names().map(String::from).collect();
    let params: Vec<Value> = statement.params.iter().map(to_sql).collect();
    let before = tx.total_changes();
    let mut rows = prepared.query(rusqlite::params_from_iter(params))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let mut values = Vec::with_capacity(columns.len());
        for i in 0..columns.len() {
            let value = row.get_ref(i)?;
            // Weighed before it is held: a blob's bytes become a JSON array of numbers.
            let weight = match value {
                ValueRef::Blob(b) => 4 * b.len() + 12,
                ValueRef::Text(t) => t.len() + 2,
                _ => 24,
            };
            spend(budget, weight)?;
            values.push(to_json(value));
        }
        out.push(Json::Array(values));
    }
    drop(rows);
    let written = tx.total_changes() - before;
    Ok(json!({ "columns": columns, "rows": out, "rows_written": written }))
}

/// JSON to SQL: a blob is `{"blob": [bytes]}`.
fn to_sql(value: &Json) -> Value {
    if let Some(scalar) = crate::builtin::d1::scalar_to_sql(value) {
        return scalar;
    }
    match value {
        Json::Object(o) => match o.get("blob").and_then(Json::as_array) {
            Some(bytes) => Value::Blob(
                bytes
                    .iter()
                    .map(|b| b.as_u64().unwrap_or(0) as u8)
                    .collect(),
            ),
            None => Value::Text(value.to_string()),
        },
        _ => Value::Text(value.to_string()),
    }
}

fn to_json(value: ValueRef<'_>) -> Json {
    match value {
        ValueRef::Null => Json::Null,
        ValueRef::Integer(i) => json!(i),
        ValueRef::Real(f) => json!(f),
        ValueRef::Text(t) => Json::String(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => json!({ "blob": b }),
    }
}

/// The `Workers` service: a stateless Worker request on this host, sent by a Gateway of its cell (B-51), and the start of
/// a deployment before it is activated (#303).
pub struct Workers {
    executor: Arc<dyn Executor>,
    cell: String,
    left: Arc<AtomicBool>,
}

impl Workers {
    pub fn new(executor: Arc<dyn Executor>, cell: String) -> Self {
        Self {
            executor,
            cell,
            left: Arc::default(),
        }
    }

    /// Refuses requests with `RESOURCE_EXHAUSTED` once `left` is set, when the cell's tables no longer name this host: a
    /// Gateway then tries the next host and fetches a newer table.
    pub fn until(mut self, left: Arc<AtomicBool>) -> Self {
        self.left = left;
        self
    }

    async fn run(
        &self,
        request: Request<pb::WorkerRequest>,
    ) -> Result<Response<pb::WorkerReply>, Status> {
        if let Some(caller) = bedrock_lib::transport::Caller::of(&request) {
            caller.require(&[GATEWAY], Some(&self.cell))?;
        }
        if self.left.load(Ordering::Relaxed) {
            return Err(Status::resource_exhausted("the host is stopping"));
        }
        let request = request.into_inner();
        tracing::debug!(worker = %request.worker, "running a Worker request");
        let spec = ExecutionSpec::Worker {
            worker: request.worker,
            deployment: request.deployment_id,
            min_revision: request.min_revision,
            preview: request.preview,
            owner: None,
        };
        // Nothing ran before the instance started: `FAILED_PRECONDITION` tells a Gateway it may try another host, such as
        // one with a sandbox. `NOT_FOUND` says no host has this deployment.
        let mut instance = match self.executor.start(spec).await {
            Ok(instance) => instance,
            // Loading ran the code: another host would be stopped the same way.
            Err(Error::Limit(limit)) => {
                return Ok(Response::new(pb::WorkerReply {
                    code: limit.code() as i32,
                    message: limit.message().into(),
                    ..Default::default()
                }));
            }
            Err(Error::Unsupported(detail)) => return Err(Status::not_found(detail)),
            Err(other) => return Err(Status::failed_precondition(other.to_string())),
        };
        let payload = request.request.unwrap_or_default().encode_to_vec();
        let reply = match instance.invoke(payload).await {
            Ok(bytes) => pb::WorkerReply {
                response: Some(
                    pb::HttpResponse::decode(bytes.as_slice())
                        .map_err(|e| Status::internal(e.to_string()))?,
                ),
                ..Default::default()
            },
            Err(Error::Limit(limit)) => pb::WorkerReply {
                code: limit.code() as i32,
                message: limit.message().into(),
                ..Default::default()
            },
            Err(error) => pb::WorkerReply {
                code: tonic::Code::Internal as i32,
                message: error.to_string(),
                ..Default::default()
            },
        };
        // An answer the transport would refuse still says the Worker ran.
        let reply = if reply.encoded_len() > bedrock_lib::kv::MAX_MESSAGE_BYTES {
            pb::WorkerReply {
                code: tonic::Code::ResourceExhausted as i32,
                message: "the Worker's response exceeds the message size limit".into(),
                ..Default::default()
            }
        } else {
            reply
        };
        Ok(Response::new(reply))
    }
}

#[tonic::async_trait]
impl pb::workers_server::Workers for Workers {
    async fn invoke(
        &self,
        request: Request<pb::WorkerRequest>,
    ) -> Result<Response<pb::WorkerReply>, Status> {
        let mut headers = request.get_ref().request.iter().flat_map(|r| &r.headers);
        let ray = headers.find(|h| h.name == ray::HEADER);
        let ray = ray.map(|h| h.value.clone()).unwrap_or_default();
        ray::scope(ray, self.run(request)).await
    }

    async fn start(
        &self,
        request: Request<pb::StartRequest>,
    ) -> Result<Response<pb::StartReply>, Status> {
        // Whoever deploys reads the cell's records as one of these, and neither gets an answer of the code here.
        if let Some(caller) = bedrock_lib::transport::Caller::of(&request) {
            caller.require(&[GATEWAY, COMPUTE], Some(&self.cell))?;
        }
        if self.left.load(Ordering::Relaxed) {
            return Err(Status::resource_exhausted("the host is stopping"));
        }
        let pb::StartRequest {
            worker,
            deployment_id,
            min_revision,
        } = request.into_inner();
        let error = match self
            .executor
            .check(worker, deployment_id, min_revision)
            .await
        {
            Ok(()) => String::new(),
            Err(Error::Start(detail)) => detail,
            Err(Error::Limit(limit)) => limit.message().into(),
            Err(other) => return Err(Status::failed_precondition(other.to_string())),
        };
        Ok(Response::new(pb::StartReply { error }))
    }
}

#[cfg(test)]
#[path = "../tests/unit/sandbox.rs"]
mod tests;
