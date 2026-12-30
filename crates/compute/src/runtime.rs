//! The one execution seam (`statefull/v2.md` §8, §9, §10 item 8; #115 / S-07): every event reaches a Worker or an actor
//! through an [`Executor`] that starts an [`Instance`] for an [`ExecutionSpec`]. Built-in actor kinds run in the
//! [`RustExecutor`]; customer code (Workers, Durable Objects) runs in [`crate::sandbox::SandboxExecutor`]. There is no
//! second invoke path.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::actors::Kind;
use bedrock_lib::deploy::Limit;
use bedrock_lib::volume as pb;

use crate::actors::sockets::Context;
use crate::actors::storage::Storage;
use crate::actors::volume;

#[derive(Debug)]
pub enum Error {
    /// Another host holds the actor; send the request there.
    Redirect(pb::Holder),
    /// The actor's storage failed, or this holder stopped serving. A request that fails this way may be retried; a
    /// commit it made may still have committed.
    Volume(volume::Error),
    /// No executor here runs this spec (an unknown kind, no active deployment), or the actor ID does not place.
    Unsupported(String),
    /// This host cannot run the spec, though another may: no sandbox is configured here. Nothing ran.
    Refused(String),
    /// The code cannot start, in the runtime's own words: its top level failed, or the runtime refuses its settings.
    Start(String),
    /// The handler failed; nothing it did is lost or sent.
    Handler(String),
    /// A resource limit stopped the event (S-26). Ops it committed stay; it is not retried.
    Limit(Limit),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Redirect(h) => write!(f, "held by {} in {}", h.host, h.cell),
            Self::Volume(error) => write!(f, "volume: {error}"),
            Self::Unsupported(detail) => write!(f, "unsupported: {detail}"),
            Self::Refused(detail) => write!(f, "refused: {detail}"),
            Self::Start(detail) => write!(f, "cannot start: {detail}"),
            Self::Handler(detail) => write!(f, "handler failed: {detail}"),
            Self::Limit(limit) => f.write_str(limit.message()),
        }
    }
}

impl std::error::Error for Error {}

impl From<volume::Error> for Error {
    fn from(error: volume::Error) -> Self {
        match error {
            volume::Error::Held(holder) => Self::Redirect(holder),
            other => Self::Volume(other),
        }
    }
}

/// One batch for a consumer's `queue()` (S-12).
#[derive(Clone, Debug)]
pub struct Batch {
    /// The queue's name.
    pub queue: String,
    pub messages: Vec<Delivered>,
}

#[derive(Clone, Debug)]
pub struct Delivered {
    pub id: String,
    pub content_type: bedrock_lib::queue::ContentType,
    pub sent_ms: u64,
    /// This delivery's, from 1.
    pub attempts: u32,
    pub body: Vec<u8>,
}

/// What `queue()` did with one message: acknowledged it, or asked for it again, after `delay_s` if it named one.
#[derive(Debug, serde::Deserialize)]
pub struct MessageOutcome {
    pub ack: bool,
    pub delay_s: Option<u32>,
}

/// What to run.
pub enum ExecutionSpec {
    /// A stateless Worker: one execution of its active deployment's bundle (B-50, B-35) on any host, with no claim,
    /// lease, actor ID or storage. Runs in the sandbox (S-10). `min_revision` is the deployments namespace revision the
    /// caller has seen. A non-empty `deployment` runs that live deployment of the Worker instead of the active one.
    Worker {
        worker: String,
        deployment: String,
        min_revision: u64,
        /// Whether `deployment` is another than the active one (#301): it is kept warm apart from that one.
        preview: bool,
        /// Whose Worker it must be: another tenant's is refused before its bundle is read or launched.
        owner: Option<String>,
    },
    /// An awake actor of `actor.kind`, with its volume-backed storage.
    Actor { actor: pb::Actor, storage: Storage },
}

impl ExecutionSpec {
    /// The built-in actor kind a Rust handler runs, or `None` for customer code, which runs in the sandbox. An unknown
    /// kind is customer code, so it never reaches a built-in handler.
    pub fn builtin(&self) -> Option<Kind> {
        match self {
            Self::Worker { .. } => None,
            Self::Actor { actor, .. } => match Kind::try_from(actor.kind) {
                Ok(
                    kind @ (Kind::D1
                    | Kind::Queue
                    | Kind::Cron
                    | Kind::Kv
                    | Kind::WorkflowIndex
                    | Kind::AnalyticsCatalog),
                ) => Some(kind),
                _ => None,
            },
        }
    }
}

/// Starts instances for specs.
#[async_trait]
pub trait Executor: Send + Sync {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error>;

    /// Starts `worker`'s live deployment and drops it, calling no handler (#303). [`Error::Start`] and [`Error::Limit`]
    /// say that it cannot start, any other error that this host could not tell.
    async fn check(
        &self,
        worker: String,
        deployment: String,
        min_revision: u64,
    ) -> Result<(), Error> {
        let spec = ExecutionSpec::Worker {
            worker,
            deployment,
            min_revision,
            preview: true,
            owner: None,
        };
        self.start(spec).await.map(drop)
    }
}

/// A started Worker or actor. The actor host calls [`Instance::event`] one event at a time (the input gate).
#[async_trait]
pub trait Instance: Send {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error>;

    /// First for each event, under the input gate: moves to the code that must run it. A failure fails the event.
    async fn refresh(&mut self) -> Result<(), Error> {
        Ok(())
    }

    /// Before each event: when it reached this host, as its wall-time limit counts its wait at the input gate, and for
    /// a request the message it came in, payload included.
    fn arrived(&mut self, _at: tokio::time::Instant, _request: &pb::InvokeRequest) {}

    /// How long a request may wait at the input gate and run, counted from when it arrived.
    fn wall(&self) -> Option<std::time::Duration> {
        None
    }

    /// A workflow instance past its retention, with its index entry gone (#294): the host deletes its actor after this
    /// event.
    fn finished(&self) -> bool {
        false
    }

    /// For a workflow instance, the tenant whose calls ([`bedrock_lib::workflow`]) its host answers beside the input gate.
    fn workflow(&self) -> Option<String> {
        None
    }

    /// Every actor event shares the host's input/output gate. Effects are borrowed for this event only.
    async fn event(&mut self, event: Event, _sockets: &mut Context<'_>) -> Result<Vec<u8>, Error> {
        match event {
            Event::Request(request) => self.invoke(request.payload).await,
            Event::Alarm(at) => self.alarm(at).await.map(|()| Vec::new()),
            Event::Socket(_) => Err(Error::Unsupported(
                "this instance has no WebSocket handler".into(),
            )),
        }
    }

    /// A Worker's `scheduled()` handler for the Cron Trigger `cron`, due at `at_ms` (S-13).
    async fn scheduled(&mut self, _cron: &str, _at_ms: u64) -> Result<(), Error> {
        Err(Error::Unsupported(
            "this instance has no scheduled handler".into(),
        ))
    }

    /// A consumer Worker's `queue()` handler (S-12). Answers one outcome per message, in their order.
    async fn queue(&mut self, _batch: &Batch) -> Result<Vec<MessageOutcome>, Error> {
        Err(Error::Unsupported(
            "this instance has no queue handler".into(),
        ))
    }

    /// A due alarm, dispatched by the actor host through the same input and output gates.
    /// The handler must commit its clear or reschedule together with its state changes.
    async fn alarm(&mut self, _at_ms: u64) -> Result<(), Error> {
        Err(Error::Unsupported(
            "this instance has no alarm handler".into(),
        ))
    }
}

/// Typed actor events; opaque application requests are never decoded as socket events.
#[derive(Clone)]
pub enum Event {
    Request(Box<pb::InvokeRequest>),
    Alarm(u64),
    Socket(Box<pb::SocketEvent>),
}

/// Builds a built-in kind's instance over the actor's storage.
pub type Handler = Arc<dyn Fn(pb::Actor, Storage) -> Box<dyn Instance> + Send + Sync>;

/// Runs built-in actor kinds as Rust handlers in the host, without a sandbox.
pub struct RustExecutor {
    handlers: BTreeMap<i32, Handler>,
    fallback: Option<Arc<dyn Executor>>,
}

impl RustExecutor {
    /// `handlers` by built-in kind; S-11 … S-18 add theirs.
    pub fn new(handlers: impl IntoIterator<Item = (Kind, Handler)>) -> Self {
        RustExecutor {
            handlers: handlers
                .into_iter()
                .map(|(kind, h)| (kind as i32, h))
                .collect(),
            fallback: None,
        }
    }

    /// Delegates specs with no handler registered here to `fallback`.
    pub fn with_fallback(mut self, fallback: Arc<dyn Executor>) -> Self {
        self.fallback = Some(fallback);
        self
    }
}

#[async_trait]
impl Executor for RustExecutor {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        let kind = spec.builtin();
        if let Some(handler) = kind.and_then(|kind| self.handlers.get(&(kind as i32))) {
            let ExecutionSpec::Actor { actor, storage } = spec else {
                unreachable!("builtin identified an actor");
            };
            return Ok(handler(actor, storage));
        }
        if let Some(fallback) = &self.fallback {
            return fallback.start(spec).await;
        }
        match spec {
            ExecutionSpec::Worker { .. } => {
                Err(Error::Refused("a Worker runs in the sandbox".into()))
            }
            ExecutionSpec::Actor { actor, .. } => Err(Error::Unsupported(format!(
                "no built-in handler for kind {}",
                actor.kind
            ))),
        }
    }
}
