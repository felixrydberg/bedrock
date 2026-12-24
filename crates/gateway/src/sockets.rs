//! Live WebSocket ownership (#123 / S-15). Actor references are durable; this registry is deliberately volatile.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::replication::pb::Member;
use bedrock_lib::transport::Caller;
use bedrock_lib::{
    volume as pb,
    websockets::{self, Limits, SNAPSHOT_BYTES, SNAPSHOT_OVERHEAD},
};
use futures_util::{SinkExt, StreamExt};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use tokio::sync::{Notify, Semaphore, mpsc, watch};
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
struct Connection {
    actor: ActorKey,
    attachment: Vec<u8>,
    last: (u64, u64),
    closing: bool,
    draining: bool,
    flush: bool,
    outgoing: VecDeque<Message>,
    bytes: usize,
    messages: usize,
    notify: Arc<Notify>,
    stop: watch::Sender<bool>,
}
#[derive(Default)]
struct State {
    connections: BTreeMap<String, Connection>,
    bytes: usize,
}

/// Gateway-owned transports and bounded queues. No socket, attachment or callback is recovered or replayed.
pub struct Sockets {
    owner: Member,
    router: Arc<Router>,
    limits: Limits,
    state: Mutex<State>,
    callbacks: Semaphore,
}

impl Sockets {
    pub fn new(owner: Member, router: Arc<Router>, limits: Limits) -> Result<Self, Status> {
        limits.validate()?;
        websockets::connection(&pb::SocketConnection {
            id: "0".repeat(32),
            gateway: Some(owner.clone()),
        })?;
        Ok(Self {
            owner,
            router,
            callbacks: Semaphore::new(limits.callback_concurrency),
            limits,
            state: Mutex::default(),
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
        let mut state = self.state();
        let Some(connection) = state.connections.remove(id) else {
            return Vec::new();
        };
        state.bytes -= connection.bytes;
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
        let total = state.bytes;
        let Some(connection) = state.connections.get_mut(id) else {
            return false;
        };
        if connection.closing
            || connection.draining
            || connection.messages >= self.limits.queue_messages
            || connection.bytes + bytes > self.limits.queue_bytes
            || total + bytes > self.limits.total_queue_bytes
        {
            return false;
        }
        connection.bytes += bytes;
        connection.messages += 1;
        state.bytes += bytes;
        true
    }

    fn consumed(&self, id: &str, bytes: usize) {
        let mut state = self.state();
        if let Some(connection) = state.connections.get_mut(id) {
            if connection.closing {
                return;
            }
            connection.bytes -= bytes;
            connection.messages -= 1;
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

    /// Mount on the public listener. Open is committed before the HTTP 101 response is returned.
    pub async fn upgrade<B: Send + 'static>(
        self: &Arc<Self>,
        actor: pb::Actor,
        mut request: hyper::Request<B>,
    ) -> Result<hyper::Response<Full<Bytes>>, Status> {
        let mut head = hyper::Request::new(());
        *head.method_mut() = request.method().clone();
        *head.uri_mut() = request.uri().clone();
        *head.version_mut() = request.version();
        *head.headers_mut() = request.headers().clone();
        let response = tungstenite::handshake::server::create_response(&head)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let id = bedrock_lib::uuid();
        let (stop, stopped) = watch::channel(false);
        let notify = Arc::new(Notify::new());
        {
            let mut state = self.state();
            if state.connections.len() >= self.limits.connections {
                return Err(Status::resource_exhausted("Gateway socket limit"));
            }
            state.connections.insert(
                id.clone(),
                Connection {
                    actor: (actor.namespace.clone(), actor.id.clone()),
                    attachment: Vec::new(),
                    last: (0, 0),
                    closing: false,
                    draining: false,
                    flush: false,
                    outgoing: VecDeque::new(),
                    bytes: 0,
                    messages: 0,
                    notify: notify.clone(),
                    stop,
                },
            );
        }
        let connection = pb::SocketConnection {
            id: id.clone(),
            gateway: Some(self.owner.clone()),
        };
        let open = pb::SocketEvent {
            connection: Some(connection.clone()),
            kind: pb::socket_event::Kind::Open as i32,
            ..Default::default()
        };
        let upgrade = hyper::upgrade::on(&mut request);
        let owner = self.clone();
        let (accepted, answer) = tokio::sync::oneshot::channel();
        // The task owns cleanup even if the request is cancelled during Open or the upgrade handshake.
        tokio::spawn(async move {
            let result = owner.event(actor.clone(), open).await;
            let opened = result.is_ok();
            let mut terminal = (pb::socket_event::Kind::Error, None);
            if accepted.send(result).is_ok() && opened {
                let transport =
                    tokio::time::timeout(Duration::from_millis(owner.limits.recovery_ms), upgrade)
                        .await;
                if let Ok(Ok(transport)) = transport {
                    terminal = owner
                        .run(
                            actor.clone(),
                            connection.clone(),
                            TokioIo::new(transport),
                            notify,
                            stopped,
                        )
                        .await;
                }
            }
            let attachment = owner.remove(&id);
            let _ = owner
                .event(
                    actor,
                    pb::SocketEvent {
                        connection: Some(connection),
                        kind: terminal.0 as i32,
                        close: terminal.1,
                        frame: None,
                        attachment,
                    },
                )
                .await;
        });
        answer
            .await
            .map_err(|_| Status::unavailable("socket Open task stopped"))??;
        Ok(response.map(|_| Full::new(Bytes::new())))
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
        let writer = async {
            loop {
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
                    notify.notified().await;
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

#[tonic::async_trait]
impl pb::sockets_server::Sockets for Sockets {
    async fn lookup(
        &self,
        request: Request<pb::SocketLookup>,
    ) -> Result<Response<pb::SocketSnapshots>, Status> {
        self.authorize(&request)?;
        let _permit = self
            .callbacks
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("socket callback limit"))?;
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
                            .filter(|entry| entry.actor == key && !entry.closing)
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
                match state
                    .connections
                    .get(&id)
                    .filter(|entry| entry.actor == key && !entry.closing)
                {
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
        let _permit = self
            .callbacks
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("socket callback limit"))?;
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
                    .filter(|entry| entry.actor == key && !entry.closing)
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
                    let total = state.bytes;
                    if let Some(entry) = state.connections.get_mut(&effect.id) {
                        let bytes = message.len();
                        if entry.messages >= self.limits.queue_messages
                            || entry.bytes + bytes > self.limits.queue_bytes
                            || total + bytes > self.limits.total_queue_bytes
                        {
                            outcome = pb::SocketOutcome::Overloaded;
                            outcomes.insert(effect.id.clone(), outcome);
                            entry.closing = true;
                            let _ = entry.stop.send(true);
                            entry.notify.notify_one();
                        } else {
                            entry.closing = message.is_close();
                            entry.bytes += bytes;
                            entry.messages += 1;
                            entry.outgoing.push_back(message);
                            entry.notify.notify_one();
                            state.bytes += bytes;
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
