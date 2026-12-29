//! Live WebSocket ownership (#123 / S-15). Actor references are durable; this registry is deliberately volatile.
//!
//! A client's upgrade is one ordinary request (#267). [`Sockets::upgrade`] reserves a connection for the tenant, sends it
//! along, and answers 101 only if an object bound it and that request says so. Until then the object's output waits in
//! the connection's queue. If the client never gets its 101, the object that bound it is told once.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

pub use axum::body::Body;
use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderName, StatusCode, header};
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::replication::pb::Member;
use bedrock_lib::transport::Caller;
use bedrock_lib::{
    volume as pb,
    websockets::{self, Limits, SNAPSHOT_BYTES, SNAPSHOT_OVERHEAD},
};
use futures_util::{SinkExt, StreamExt};
use hyper_util::rt::TokioIo;
use tokio::sync::{Notify, mpsc, watch};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        self, Message,
        protocol::{Role, WebSocketConfig},
    },
};
use tonic::{Request, Response, Status};

use crate::actors::{Dispatch, Router};

type ActorKey = (String, String);

/// How long a stopping Gateway waits for its clients and objects to hear of it.
const DRAIN: Duration = Duration::from_secs(5);
/// Going away (RFC 6455 §7.4.1).
const GOING_AWAY: u16 = 1001;

struct Connection {
    /// The object that accepted it.
    actor: Option<pb::Actor>,
    tenant: String,
    /// The client has its 101.
    open: bool,
    attachment: Vec<u8>,
    last: (u64, u64),
    closing: bool,
    draining: bool,
    flush: bool,
    outgoing: VecDeque<Message>,
    bytes: usize,
    messages: usize,
    /// When the client was last heard.
    heard: tokio::time::Instant,
    notify: Arc<Notify>,
    stop: watch::Sender<bool>,
}

impl Connection {
    /// Whether `key` accepted it and it still takes callbacks.
    fn serves(&self, key: &ActorKey) -> bool {
        !self.closing && self.is_of(key)
    }

    fn is_of(&self, key: &ActorKey) -> bool {
        self.actor
            .as_ref()
            .is_some_and(|a| a.namespace == key.0 && a.id == key.1)
    }
}

#[derive(Default)]
struct Usage {
    connections: usize,
    bytes: usize,
}

#[derive(Default)]
struct State {
    connections: BTreeMap<String, Connection>,
    bytes: usize,
    /// Each tenant with a connection.
    tenants: BTreeMap<String, Usage>,
    stopping: bool,
}

impl State {
    fn insert(&mut self, id: String, connection: Connection) {
        let tenant = self.tenants.entry(connection.tenant.clone()).or_default();
        tenant.connections += 1;
        self.connections.insert(id, connection);
    }

    fn remove(&mut self, id: &str) -> Option<Connection> {
        let connection = self.connections.remove(id)?;
        self.bytes -= connection.bytes;
        if let Some(tenant) = self.tenants.get_mut(&connection.tenant) {
            tenant.connections -= 1;
            tenant.bytes -= connection.bytes;
            if tenant.connections == 0 {
                self.tenants.remove(&connection.tenant);
            }
        }
        Some(connection)
    }

    /// Charges one message to connection `id`, its tenant and the Gateway, unless one of them is full.
    fn charge(&mut self, id: &str, bytes: usize, limits: &Limits) -> bool {
        let Some(connection) = self.connections.get_mut(id) else {
            return false;
        };
        let Some(tenant) = self.tenants.get_mut(&connection.tenant) else {
            return false;
        };
        if connection.messages >= limits.queue_messages
            || connection.bytes + bytes > limits.queue_bytes
            || tenant.bytes + bytes > limits.tenant_queue_bytes
            || self.bytes + bytes > limits.total_queue_bytes
        {
            return false;
        }
        connection.messages += 1;
        connection.bytes += bytes;
        tenant.bytes += bytes;
        self.bytes += bytes;
        true
    }
}

/// Gateway-owned transports and bounded queues. No socket, attachment or callback is recovered or replayed.
pub struct Sockets {
    owner: Member,
    router: Arc<Router>,
    limits: Limits,
    state: Mutex<State>,
    /// Holds a receiver for each connection until its object has heard that it ended.
    owners: watch::Sender<()>,
}

impl Sockets {
    pub fn new(owner: Member, router: Arc<Router>, limits: Limits) -> Result<Self, Status> {
        limits.validate()?;
        websockets::connection(&pb::SocketConnection {
            id: "0".repeat(32),
            gateway: Some(owner.clone()),
            tags: Vec::new(),
        })?;
        Ok(Self {
            owner,
            router,
            limits,
            state: Mutex::default(),
            owners: watch::channel(()).0,
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if let Some(caller) = Caller::of(request) {
            caller.require(&[COMPUTE], None)?;
        }
        Ok(())
    }

    /// Returns the last attachment, for the terminal event.
    fn remove(&self, id: &str) -> Vec<u8> {
        let Some(connection) = self.state().remove(id) else {
            return Vec::new();
        };
        let _ = connection.stop.send(true);
        connection.notify.notify_one();
        connection.attachment
    }

    fn attachment(&self, id: &str) -> Vec<u8> {
        let state = self.state();
        let entry = state.connections.get(id);
        entry.map_or_else(Vec::new, |entry| entry.attachment.clone())
    }

    fn reserve(&self, id: &str, bytes: usize) -> bool {
        let mut state = self.state();
        let sealed = |c: &Connection| c.closing || c.draining;
        if state.connections.get(id).is_none_or(sealed) {
            return false;
        }
        state.charge(id, bytes, &self.limits)
    }

    fn consumed(&self, id: &str, bytes: usize) {
        let mut state = self.state();
        let state = &mut *state;
        if let Some(connection) = state.connections.get_mut(id) {
            if connection.closing {
                return;
            }
            connection.bytes -= bytes;
            connection.messages -= 1;
            if let Some(tenant) = state.tenants.get_mut(&connection.tenant) {
                tenant.bytes -= bytes;
            }
            state.bytes -= bytes;
        }
    }

    fn event(
        &self,
        actor: pb::Actor,
        event: pb::SocketEvent,
    ) -> Pin<Box<dyn Future<Output = Result<(), Status>> + Send + '_>> {
        Box::pin(async move {
            let dispatch = async {
                loop {
                    match self.router.socket(actor.clone(), event.clone()).await {
                        Err(status) if Dispatch::undispatched(&status) => {
                            tokio::time::sleep(Duration::from_millis(50)).await
                        }
                        result => return result.map(|_| ()),
                    }
                }
            };
            tokio::time::timeout(Duration::from_millis(self.limits.recovery_ms), dispatch)
                .await
                .map_err(|_| Status::deadline_exceeded("socket actor recovery deadline"))?
        })
    }

    /// Reserves a connection for `tenant`, which holds its share of this Gateway from here on.
    fn open(&self, tenant: &str) -> Result<Reserved, Status> {
        let id = bedrock_lib::uuid();
        let (stop, stopped) = watch::channel(false);
        let notify = Arc::new(Notify::new());
        let mut state = self.state();
        if state.stopping {
            return Err(Status::unavailable("this Gateway is stopping"));
        }
        if state.connections.len() >= self.limits.connections {
            return Err(Status::unavailable(
                "this Gateway holds its most WebSockets",
            ));
        }
        let held = state.tenants.get(tenant).map_or(0, |t| t.connections);
        if held >= self.limits.tenant_connections {
            return Err(Status::resource_exhausted("too many WebSockets"));
        }
        state.insert(
            id.clone(),
            Connection {
                actor: None,
                tenant: tenant.into(),
                open: false,
                attachment: Vec::new(),
                last: (0, 0),
                closing: false,
                draining: false,
                flush: false,
                outgoing: VecDeque::new(),
                bytes: 0,
                messages: 0,
                heard: bedrock_lib::monotonic_now(),
                notify: notify.clone(),
                stop,
            },
        );
        Ok(Reserved {
            connection: pb::SocketConnection {
                id,
                gateway: Some(self.owner.clone()),
                tags: Vec::new(),
            },
            notify,
            stopped,
        })
    }

    /// The object that accepted connection `id`, if its client is to get the 101. One that object has closed, or this
    /// Gateway's stop, still opens, so that the client gets the code; one whose queue overflowed does not.
    fn accepted(&self, id: &str) -> Option<pb::Actor> {
        let state = self.state();
        let entry = state.connections.get(id)?;
        entry.actor.clone().filter(|_| !*entry.stop.borrow())
    }

    /// Serves a client's WebSocket upgrade: `serve` runs the request with the connection reserved for it, and says
    /// whether its 101 comes from an object that accepted it. `INVALID_ARGUMENT` is a malformed handshake,
    /// `RESOURCE_EXHAUSTED` the tenant's limit and `UNAVAILABLE` the Gateway's; for these `serve` never ran.
    pub async fn upgrade<B, F>(
        self: &Arc<Self>,
        tenant: &str,
        mut request: hyper::Request<B>,
        serve: impl FnOnce(hyper::Request<B>, pb::SocketConnection) -> F,
    ) -> Result<hyper::Response<Body>, Status>
    where
        F: Future<Output = Result<(hyper::Response<Body>, bool), Status>> + Send + 'static,
    {
        let mut head = hyper::Request::new(());
        *head.method_mut() = request.method().clone();
        *head.uri_mut() = request.uri().clone();
        *head.version_mut() = request.version();
        *head.headers_mut() = request.headers().clone();
        let handshake = tungstenite::handshake::server::create_response(&head)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let reserved = self.open(tenant)?;
        let id = reserved.connection.id.clone();
        let upgrade = hyper::upgrade::on(&mut request);
        let running = serve(request, reserved.connection.clone());
        let owner = self.clone();
        let told = self.owners.subscribe();
        let (respond, answer) = tokio::sync::oneshot::channel();
        // The task owns cleanup even if the client leaves during the request or the handshake.
        bedrock_lib::ray::spawn(async move {
            let mut opened = None;
            let response = match running.await {
                Ok((response, true)) => match switching(handshake, response, head.headers()) {
                    Ok(response) => {
                        opened = owner.accepted(&id);
                        if opened.is_some() {
                            Ok(response)
                        } else {
                            Err(Status::unavailable(
                                "the WebSocket was closed while opening",
                            ))
                        }
                    }
                    Err(status) => Err(status),
                },
                other => other.map(|(response, _)| response),
            };
            let sent = respond.send(response).is_ok();
            let wait = Duration::from_millis(owner.limits.recovery_ms);
            if let Some(actor) = opened
                && sent
                && let Ok(Ok(transport)) = tokio::time::timeout(wait, upgrade).await
            {
                // Not before: until the client has its 101, a lookup must not call the connection missing.
                if let Some(entry) = owner.state().connections.get_mut(&id) {
                    entry.open = true;
                    entry.heard = bedrock_lib::monotonic_now();
                }
                let terminal = owner
                    .run(
                        actor.clone(),
                        reserved.connection.clone(),
                        TokioIo::new(transport),
                        reserved.notify,
                        reserved.stopped,
                    )
                    .await;
                let attachment = owner.remove(&id);
                owner
                    .tell(actor, reserved.connection, terminal, attachment)
                    .await;
            } else {
                owner.abandon(reserved.connection).await;
            }
            drop(told);
        });
        answer
            .await
            .map_err(|_| Status::unavailable("the WebSocket's task stopped"))?
    }

    /// Ends a connection whose client never got its 101. The object that bound it is told while lookups still answer for
    /// the connection, so that none of them removes the roster entry first.
    async fn abandon(&self, connection: pb::SocketConnection) {
        let actor = {
            let mut state = self.state();
            state.connections.get_mut(&connection.id).and_then(|entry| {
                entry.closing = true;
                entry.actor.clone()
            })
        };
        let id = connection.id.clone();
        if let Some(actor) = actor {
            let attachment = self.attachment(&id);
            let kind = (pb::socket_event::Kind::Abandoned, None);
            self.tell(actor, connection, kind, attachment).await;
        }
        self.remove(&id);
    }

    async fn tell(
        &self,
        actor: pb::Actor,
        connection: pb::SocketConnection,
        (kind, close): (pb::socket_event::Kind, Option<pb::SocketClose>),
        attachment: Vec<u8>,
    ) {
        let event = pb::SocketEvent {
            connection: Some(connection),
            kind: kind as i32,
            close,
            frame: None,
            attachment,
        };
        let _ = self.event(actor, event).await;
    }

    /// Refuses new upgrades, closes every socket with 1001 and waits until its object knows, for at most [`DRAIN`].
    pub async fn drain(&self) {
        {
            let mut state = self.state();
            state.stopping = true;
            for entry in state
                .connections
                .values_mut()
                .filter(|entry| !entry.closing)
            {
                // Uncharged: nothing follows it.
                entry.closing = true;
                entry
                    .outgoing
                    .push_back(Message::Close(Some(tungstenite::protocol::CloseFrame {
                        code: GOING_AWAY.into(),
                        reason: "".into(),
                    })));
                entry.notify.notify_one();
            }
        }
        if tokio::time::timeout(DRAIN, self.owners.closed())
            .await
            .is_err()
        {
            tracing::warn!("stopping before every WebSocket's object heard of its close");
        }
    }

    async fn run<T>(
        &self,
        actor: pb::Actor,
        connection: pb::SocketConnection,
        io: T,
        notify: Arc<Notify>,
        mut stopped: watch::Receiver<bool>,
    ) -> (pb::socket_event::Kind, Option<pb::SocketClose>)
    where
        T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let config = WebSocketConfig::default()
            .max_message_size(Some(self.limits.frame_bytes))
            .max_frame_size(Some(self.limits.frame_bytes.max(125)));
        let socket = WebSocketStream::from_raw_socket(io, Role::Server, Some(config)).await;
        let (mut sink, mut stream) = socket.split();
        let id = &connection.id;
        let (inputs, mut events) = mpsc::channel(self.limits.queue_messages);
        let reader = async move {
            while let Some(message) = stream.next().await {
                if message.is_ok()
                    && let Some(entry) = self.state().connections.get_mut(id)
                {
                    entry.heard = bedrock_lib::monotonic_now();
                }
                match message {
                    Ok(message @ (Message::Text(_) | Message::Binary(_))) => {
                        let frame = match message {
                            Message::Text(text) => pb::SocketFrame {
                                data: text.as_bytes().to_vec(),
                                text: true,
                            },
                            Message::Binary(data) => pb::SocketFrame {
                                data: data.to_vec(),
                                text: false,
                            },
                            _ => unreachable!(),
                        };
                        let bytes = frame.data.len();
                        if !self.reserve(id, bytes) {
                            break;
                        }
                        if inputs.try_send(frame).is_err() {
                            self.consumed(id, bytes);
                            break;
                        }
                    }
                    Ok(Message::Ping(_)) => {
                        if let Some(entry) = self.state().connections.get_mut(id) {
                            entry.flush = true;
                            entry.notify.notify_one();
                        }
                    }
                    Ok(Message::Pong(_)) => {}
                    Ok(Message::Close(close)) => {
                        let close = close
                            .map(|value| pb::SocketClose {
                                code: u16::from(value.code) as u32,
                                reason: value.reason.to_string(),
                            })
                            .filter(|value| websockets::close(value).is_ok());
                        if let Some(entry) = self.state().connections.get_mut(id) {
                            entry.draining = true;
                            entry.flush = true;
                            entry.notify.notify_one();
                        }
                        drop(inputs);
                        return (pb::socket_event::Kind::Close, close);
                    }
                    Err(_) => return (pb::socket_event::Kind::Error, None),
                    Ok(Message::Frame(_)) => {}
                }
            }
            drop(inputs);
            (pb::socket_event::Kind::Error, None)
        };
        let execute = async {
            while let Some(frame) = events.recv().await {
                // Keep in-flight input charged while routing/actor execution still retains its bytes.
                let bytes = frame.data.len();
                let event = pb::SocketEvent {
                    connection: Some(connection.clone()),
                    kind: pb::socket_event::Kind::Message as i32,
                    frame: Some(frame),
                    close: None,
                    attachment: self.attachment(id),
                };
                let result = self.event(actor.clone(), event).await;
                self.consumed(id, bytes);
                if result.is_err() {
                    return false;
                }
            }
            true
        };
        let ping = Duration::from_millis(self.limits.ping_ms);
        let writer = async {
            // The silence it last pinged into, by when that began.
            let mut pinged = None;
            loop {
                let heard = self.state().connections.get(id).map(|entry| entry.heard);
                let now = bedrock_lib::monotonic_now();
                let heard = heard.unwrap_or(now);
                if now >= heard + 2 * ping {
                    return (pb::socket_event::Kind::Error, None);
                }
                if now >= heard + ping && pinged != Some(heard) {
                    pinged = Some(heard);
                    let sent = tokio::time::timeout(
                        Duration::from_millis(self.limits.callback_ms),
                        sink.send(Message::Ping(Bytes::new())),
                    )
                    .await;
                    if !matches!(sent, Ok(Ok(()))) {
                        return (pb::socket_event::Kind::Error, None);
                    }
                }
                let (flush, draining) = self
                    .state()
                    .connections
                    .get_mut(id)
                    .map(|entry| (std::mem::take(&mut entry.flush), entry.draining))
                    .unwrap_or((false, false));
                if flush {
                    let result = tokio::time::timeout(
                        Duration::from_millis(self.limits.callback_ms),
                        sink.flush(),
                    )
                    .await;
                    if !matches!(result, Ok(Ok(()))) && !draining {
                        return (pb::socket_event::Kind::Error, None);
                    }
                }
                if draining {
                    return (pb::socket_event::Kind::Close, None);
                }
                let message = self
                    .state()
                    .connections
                    .get_mut(id)
                    .and_then(|entry| entry.outgoing.pop_front());
                if let Some(message) = message {
                    let bytes = message.len();
                    let close = message.is_close();
                    let reason = if let Message::Close(value) = &message {
                        value.as_ref().map(|value| pb::SocketClose {
                            code: u16::from(value.code) as u32,
                            reason: value.reason.to_string(),
                        })
                    } else {
                        None
                    };
                    let sent = tokio::time::timeout(
                        Duration::from_millis(self.limits.callback_ms),
                        sink.send(message),
                    )
                    .await;
                    self.consumed(id, bytes);
                    if !matches!(sent, Ok(Ok(()))) {
                        return (pb::socket_event::Kind::Error, None);
                    }
                    if close {
                        return (pb::socket_event::Kind::Close, reason);
                    }
                } else {
                    let due = heard
                        + if pinged == Some(heard) {
                            2 * ping
                        } else {
                            ping
                        };
                    tokio::select! {
                        biased;
                        () = notify.notified() => {},
                        () = tokio::time::sleep_until(due) => {},
                    }
                }
            }
        };
        let terminal = {
            tokio::pin!(reader, execute, writer);
            let mut peer_closed = false;
            let mut terminal = tokio::select! {
                biased;
                _ = stopped.changed() => (pb::socket_event::Kind::Error, None),
                terminal = &mut writer => terminal,
                _ = &mut execute => (pb::socket_event::Kind::Error, None),
                terminal = &mut reader => {
                    peer_closed = terminal.0 == pb::socket_event::Kind::Close;
                    terminal
                },
            };
            if peer_closed {
                // A Close seals the channel; accepted inputs must finish before the terminal actor event.
                let drained = tokio::select! {
                    biased;
                    _ = stopped.changed() => false,
                    drained = &mut execute => drained,
                    _ = &mut writer => {
                        tokio::select! {
                            biased;
                            _ = stopped.changed() => false,
                            drained = &mut execute => drained,
                        }
                    },
                };
                if !drained {
                    terminal = (pb::socket_event::Kind::Error, None);
                }
            }
            terminal
        };
        // Callback visibility ends before the final flush; physical reservations end in the owner cleanup.
        if let Some(entry) = self.state().connections.get_mut(id) {
            entry.closing = true;
        }
        // Tungstenite queued the protocol reply when the peer sent Close. Bound its final flush too.
        let _ = tokio::time::timeout(Duration::from_millis(self.limits.callback_ms), sink.close())
            .await;
        terminal
    }
}

/// A connection reserved for a client whose request still runs.
struct Reserved {
    connection: pb::SocketConnection,
    notify: Arc<Notify>,
    stopped: watch::Receiver<bool>,
}

/// The client's 101: the Worker's headers, and over them the handshake's. The connection's framing is this Gateway's, and
/// it offers no extension.
fn switching(
    handshake: tungstenite::handshake::server::Response,
    response: hyper::Response<Body>,
    asked: &HeaderMap,
) -> Result<hyper::Response<Body>, Status> {
    const OURS: [HeaderName; 7] = [
        header::CONNECTION,
        header::CONTENT_LENGTH,
        header::TRANSFER_ENCODING,
        header::TE,
        header::TRAILER,
        header::UPGRADE,
        header::SEC_WEBSOCKET_EXTENSIONS,
    ];
    let mut headers = response.into_parts().0.headers;
    for name in &OURS {
        headers.remove(name);
    }
    let mut chosen = headers.get_all(header::SEC_WEBSOCKET_PROTOCOL).iter();
    if let Some(protocol) = chosen.next() {
        // A client closes a connection whose subprotocol it did not ask for.
        let offered = asked
            .get_all(header::SEC_WEBSOCKET_PROTOCOL)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().as_bytes() == protocol.as_bytes());
        if !offered || chosen.next().is_some() {
            return Err(Status::internal(
                "the Worker chose a WebSocket subprotocol the client did not offer",
            ));
        }
    }
    let mut switching = hyper::Response::new(Body::empty());
    *switching.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    for (name, value) in handshake.headers() {
        headers.insert(name.clone(), value.clone());
    }
    *switching.headers_mut() = headers;
    Ok(switching)
}

#[tonic::async_trait]
impl pb::sockets_server::Sockets for Sockets {
    async fn bind(
        &self,
        request: Request<pb::SocketBind>,
    ) -> Result<Response<pb::SocketBound>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let actor = request
            .actor
            .ok_or_else(|| Status::invalid_argument("missing actor"))?;
        websockets::id(&request.id)?;
        let mut state = self.state();
        match state.connections.get_mut(&request.id) {
            Some(entry) if !entry.closing && entry.actor.is_none() => {
                entry.actor = Some(actor);
                Ok(Response::new(pb::SocketBound {}))
            }
            Some(entry) if !entry.closing => {
                Err(Status::already_exists("another event accepted it"))
            }
            _ => Err(Status::not_found("the client is gone")),
        }
    }

    async fn lookup(
        &self,
        request: Request<pb::SocketLookup>,
    ) -> Result<Response<pb::SocketSnapshots>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let actor = request
            .actor
            .ok_or_else(|| Status::invalid_argument("missing actor"))?;
        if request.ids.len() > self.limits.roster {
            return Err(Status::resource_exhausted("socket lookup limit"));
        }
        for id in &request.ids {
            websockets::id(id)?;
        }
        let state = self.state();
        let key = (actor.namespace, actor.id);
        // Bound cloning before constructing a reply, including repeated IDs and large configured attachments.
        let bytes: usize = request
            .ids
            .iter()
            .map(|id| {
                SNAPSHOT_OVERHEAD
                    + if request.presence_only {
                        0
                    } else {
                        state
                            .connections
                            .get(id)
                            .filter(|entry| entry.serves(&key))
                            .map_or(0, |entry| entry.attachment.len())
                    }
            })
            .sum();
        if bytes > SNAPSHOT_BYTES {
            return Err(Status::resource_exhausted("socket snapshot byte limit"));
        }
        let sockets = request
            .ids
            .into_iter()
            .map(|id| {
                match state.connections.get(&id).filter(|entry| entry.is_of(&key)) {
                    // Its object will still be told that the client never got its 101.
                    Some(entry) if entry.closing && !entry.open => pb::SocketSnapshot {
                        id,
                        outcome: pb::SocketOutcome::Unavailable as i32,
                        attachment: Vec::new(),
                    },
                    Some(entry) if entry.closing => pb::SocketSnapshot {
                        id,
                        outcome: pb::SocketOutcome::Missing as i32,
                        attachment: Vec::new(),
                    },
                    Some(entry) => pb::SocketSnapshot {
                        id,
                        outcome: pb::SocketOutcome::Accepted as i32,
                        attachment: if request.presence_only {
                            Vec::new()
                        } else {
                            entry.attachment.clone()
                        },
                    },
                    None => pb::SocketSnapshot {
                        id,
                        outcome: pb::SocketOutcome::Missing as i32,
                        attachment: Vec::new(),
                    },
                }
            })
            .collect();
        Ok(Response::new(pb::SocketSnapshots { sockets }))
    }

    async fn apply(
        &self,
        request: Request<pb::SocketApply>,
    ) -> Result<Response<pb::SocketReport>, Status> {
        self.authorize(&request)?;
        let request = request.into_inner();
        let actor = request
            .actor
            .ok_or_else(|| Status::invalid_argument("missing actor"))?;
        if request.epoch == 0 || request.event == 0 {
            return Err(Status::invalid_argument("missing callback order"));
        }
        if request.effects.len() > self.limits.effects {
            return Err(Status::resource_exhausted("socket effects limit"));
        }
        let mut bytes = 0;
        let mut closing = BTreeSet::new();
        for effect in &request.effects {
            self.limits.effect(effect)?;
            if closing.contains(&effect.id) {
                return Err(Status::invalid_argument("effect follows socket Close"));
            }
            if matches!(effect.action, Some(pb::socket_effect::Action::Close(_))) {
                closing.insert(effect.id.clone());
            }
            bytes += match effect.action.as_ref().unwrap() {
                pb::socket_effect::Action::Send(frame) => frame.data.len(),
                pb::socket_effect::Action::Attachment(value) => value.len(),
                pb::socket_effect::Action::Close(close) => close.reason.len(),
            };
        }
        if bytes > self.limits.effect_bytes {
            return Err(Status::resource_exhausted("socket effects byte limit"));
        }
        let key = (actor.namespace, actor.id);
        let order = (request.epoch, request.event);
        let mut state = self.state();
        // Check order once per connection: an event may stage multiple effects for the same socket.
        let mut outcomes = BTreeMap::new();
        for effect in &request.effects {
            outcomes.entry(effect.id.clone()).or_insert_with(|| {
                match state
                    .connections
                    .get_mut(&effect.id)
                    .filter(|entry| entry.serves(&key))
                {
                    None => pb::SocketOutcome::Missing,
                    Some(entry) if entry.draining => pb::SocketOutcome::Unavailable,
                    Some(entry) if order <= entry.last => pb::SocketOutcome::Stale,
                    Some(entry) => {
                        entry.last = order;
                        pb::SocketOutcome::Accepted
                    }
                }
            });
        }
        let mut results = Vec::new();
        for effect in request.effects {
            let mut outcome = outcomes[&effect.id];
            if outcome == pb::SocketOutcome::Accepted {
                let message = match effect.action.unwrap() {
                    pb::socket_effect::Action::Attachment(value) => {
                        if let Some(entry) = state.connections.get_mut(&effect.id) {
                            entry.attachment = value;
                        }
                        None
                    }
                    pb::socket_effect::Action::Send(frame) => Some(if frame.text {
                        Message::Text(String::from_utf8(frame.data).unwrap().into())
                    } else {
                        Message::Binary(frame.data.into())
                    }),
                    pb::socket_effect::Action::Close(close) => {
                        Some(Message::Close(Some(tungstenite::protocol::CloseFrame {
                            code: (close.code as u16).into(),
                            reason: close.reason.into(),
                        })))
                    }
                };
                if let Some(message) = message {
                    let charged = state.charge(&effect.id, message.len(), &self.limits);
                    if let Some(entry) = state.connections.get_mut(&effect.id) {
                        if !charged {
                            outcome = pb::SocketOutcome::Overloaded;
                            outcomes.insert(effect.id.clone(), outcome);
                            entry.closing = true;
                            let _ = entry.stop.send(true);
                            entry.notify.notify_one();
                        } else {
                            entry.closing = message.is_close();
                            entry.outgoing.push_back(message);
                            entry.notify.notify_one();
                        }
                    }
                }
            }
            results.push(pb::SocketResult {
                id: effect.id,
                outcome: outcome as i32,
                detail: String::new(),
            });
        }
        Ok(Response::new(pb::SocketReport { results }))
    }
}

#[cfg(all(test, not(madsim)))]
#[path = "../tests/unit/sockets.rs"]
mod tests;
