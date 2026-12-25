//! S-15: recoverable references and event-scoped outputs; transport/attachments remain at the Gateway.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::replication::pb::Member;
use bedrock_lib::volume as pb;
use bedrock_lib::websockets::{self, Limits};
use futures_util::{StreamExt, stream};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::{counter::Counter, family::Family};
use prost::Message;
use tonic::Status;
use zeroize::Zeroizing;

use super::crypto::crypto_error_to_volume;
use super::storage::Storage;
use crate::runtime::{Error, Event};

// SQLite uses four-byte page keys and sqlite/size; DO customer KV is a hidden SQLite table.
const PREFIX: &[u8] = b"bedrock/socket/";
type Owner = (String, String, String);

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Outcome {
    outcome: &'static str,
}

pub(crate) struct Settings {
    client: Arc<Client>,
    pub limits: Limits,
    results: Family<Outcome, Counter>,
}

impl Settings {
    /// The budget of a lookup or a bind. A lower registration cap must not starve references recovered under an older cap.
    fn lookup_ms(&self) -> u64 {
        let waves = websockets::MAX_ROSTER.div_ceil(self.limits.callback_concurrency);
        self.limits.callback_ms.max(waves as u64 + 1)
    }

    fn budget(&self, owners: usize, callback_ms: u64) -> Duration {
        let waves = owners.div_ceil(self.limits.callback_concurrency).max(1) as u32;
        // Leave one timer tick per wave inside the shared deadline.
        Duration::from_millis(callback_ms.saturating_sub(u64::from(waves))) / waves
    }

    pub fn new(admin: &Admin, client: Arc<Client>, limits: Limits) -> Result<Self, Status> {
        limits.validate()?;
        let results = Family::default();
        admin.register(
            "compute_socket_outputs",
            "Socket output results (accepted means queued, not received)",
            results.clone(),
        );
        Ok(Self {
            client,
            limits,
            results,
        })
    }

    fn record(&self, report: &pb::SocketReport) {
        for result in &report.results {
            let outcome = match pb::SocketOutcome::try_from(result.outcome) {
                Ok(pb::SocketOutcome::Accepted) => "accepted",
                Ok(pb::SocketOutcome::Missing) => "missing",
                Ok(pb::SocketOutcome::Overloaded) => "overloaded",
                Ok(pb::SocketOutcome::Unavailable) => "unavailable",
                Ok(pb::SocketOutcome::Stale) => "stale",
                _ => "uncertain",
            };
            self.results.get_or_create(&Outcome { outcome }).inc();
            if outcome != "accepted" {
                tracing::warn!(connection = %result.id, outcome, detail = %result.detail, "socket output was not confirmed queued");
            }
        }
    }
}

/// A candidate connection's current owner result; unavailable is not absence.
#[derive(Clone, Debug)]
pub struct Connection {
    pub reference: pb::SocketConnection,
    pub outcome: pb::SocketOutcome,
    pub attachment: Vec<u8>,
}

/// A borrowed event capability: it cannot be cloned or retained by a detached task.
pub struct Context<'a> {
    actor: &'a pb::Actor,
    storage: &'a Storage,
    settings: Option<&'a Settings>,
    references: Option<BTreeMap<String, pb::SocketConnection>>,
    snapshots: Option<Arc<[Connection]>>,
    accepted: Option<pb::SocketConnection>,
    /// The roster's entry of a terminal event's socket.
    known: Option<pb::SocketConnection>,
    retiring: BTreeSet<String>,
    effects: Vec<pb::SocketEffect>,
    bytes: usize,
    event: u64,
    authority: &'a super::host::Awake,
}

/// Whether an event comes from the connection the roster names; tags are the roster's own.
fn same(saved: &pb::SocketConnection, reference: &pb::SocketConnection) -> bool {
    saved.id == reference.id && saved.gateway == reference.gateway
}

fn key(id: &str) -> Vec<u8> {
    [PREFIX, id.as_bytes()].concat()
}
fn owner(member: &Member) -> Owner {
    (
        member.cell.clone(),
        member.node_id.clone(),
        member.address.clone(),
    )
}
fn failure(detail: impl Into<String>) -> Error {
    Error::Handler(detail.into())
}

async fn decode(
    storage: &Storage,
    value: pb::Value,
) -> Result<Option<pb::SocketConnection>, Error> {
    let Some(bytes) = value.value else {
        return Ok(None);
    };
    let plain = storage
        .actor_keys()
        .decrypt_meta(&value.key, &bytes)
        .await
        .map_err(|err| {
            if matches!(
                err,
                bedrock_lib::crypto::CryptoError::Revoked { .. }
                    | bedrock_lib::crypto::CryptoError::RegionDenied { .. }
            ) {
                storage.evict_crypto_state();
            }
            Error::Volume(crypto_error_to_volume(err))
        })?;
    let corrupt =
        |detail: String| Error::Volume(super::volume::Error::Rpc(Status::data_loss(detail)));
    let reference = pb::SocketConnection::decode(plain.as_slice())
        .map_err(|error| corrupt(format!("socket roster: {error}")))?;
    websockets::connection(&reference).map_err(|error| corrupt(error.to_string()))?;
    websockets::tags(&reference.tags).map_err(|error| corrupt(error.to_string()))?;
    if key(&reference.id) != value.key {
        return Err(corrupt("invalid socket roster key".into()));
    }
    Ok(Some(reference))
}

impl<'a> Context<'a> {
    pub(crate) fn new(
        actor: &'a pb::Actor,
        storage: &'a Storage,
        settings: Option<&'a Settings>,
        event: u64,
        authority: &'a super::host::Awake,
    ) -> Self {
        Self {
            actor,
            storage,
            settings,
            references: None,
            snapshots: None,
            accepted: None,
            known: None,
            retiring: BTreeSet::new(),
            effects: Vec::new(),
            bytes: 0,
            event,
            authority,
        }
    }

    fn settings(&self) -> Result<&Settings, Error> {
        self.settings
            .ok_or_else(|| Error::Unsupported("WebSocket host is not configured".into()))
    }

    async fn load(&mut self) -> Result<(), Error> {
        if self.references.is_some() {
            return Ok(());
        }
        self.settings()?;
        // Configuration limits new registrations; existing rosters remain readable after a lower cap.
        let limit = websockets::MAX_ROSTER;
        let mut references = BTreeMap::new();
        let mut start = PREFIX.to_vec();
        'pages: loop {
            let (values, more) = self
                .storage
                .scan(
                    start.clone(),
                    ((limit + 1 - references.len()).min(128)) as u32,
                )
                .await?;
            if more && values.is_empty() {
                return Err(Error::Volume(super::volume::Error::Rpc(Status::data_loss(
                    "empty socket roster page with continuation",
                ))));
            }
            for value in values {
                if !value.key.starts_with(PREFIX) {
                    break 'pages;
                }
                start = value.key.clone();
                start.push(0);
                let reference = decode(self.storage, value)
                    .await?
                    .ok_or_else(|| failure("socket roster scan returned a tombstone"))?;
                if references.insert(reference.id.clone(), reference).is_some() {
                    return Err(Error::Volume(super::volume::Error::Rpc(Status::data_loss(
                        "invalid socket roster key",
                    ))));
                }
                if references.len() > limit {
                    return Err(failure("socket roster exceeds supported bound"));
                }
            }
            if !more {
                break;
            }
        }
        self.references = Some(references);
        Ok(())
    }

    pub(crate) async fn prepare(&mut self, event: &Event) -> Result<(), Error> {
        let Event::Socket(event) = event else {
            return Ok(());
        };
        websockets::event(event, &self.settings()?.limits).map_err(|e| failure(e.to_string()))?;
        let reference = event.connection.as_ref().expect("validated connection");
        let kind = pb::socket_event::Kind::try_from(event.kind).expect("validated kind");
        if kind != pb::socket_event::Kind::Message {
            let id_key = key(&reference.id);
            let mut values = self.storage.get(vec![id_key.clone()]).await?;
            if values.len() != 1 || values[0].key != id_key {
                return Err(Error::Volume(super::volume::Error::Rpc(Status::data_loss(
                    "invalid socket roster read",
                ))));
            }
            self.known = decode(self.storage, values.remove(0)).await?;
            if self.known.as_ref().is_some_and(|s| !same(s, reference)) {
                return Err(failure("connection owner does not match its roster"));
            }
            self.retiring.insert(reference.id.clone());
            return Ok(());
        }
        self.load().await?;
        match self.references.as_ref().unwrap().get(&reference.id) {
            Some(saved) if same(saved, reference) => Ok(()),
            Some(_) => Err(failure("connection owner does not match its roster")),
            None => Err(failure("connection was retired")),
        }
    }

    /// The tags of the socket this event is from; `None` if the roster does not hold it.
    pub fn tags(&self, id: &str) -> Option<&[String]> {
        let listed = self.references.as_ref().and_then(|r| r.get(id));
        let known = self.known.as_ref().filter(|known| known.id == id);
        listed.or(known).map(|entry| entry.tags.as_slice())
    }

    /// Accepts the client's connection this event came with (#267): its Gateway keeps it for this object from here on,
    /// and it joins the roster when the event commits. Call it last: the Gateway tells the object if the client leaves,
    /// and that must wait only for the commit.
    pub async fn accept(&mut self, mut connection: pb::SocketConnection) -> Result<(), Error> {
        websockets::connection(&connection)
            .and_then(|()| websockets::tags(&connection.tags))
            .map_err(|e| failure(e.message()))?;
        if self.accepted.is_some() {
            return Err(failure("the event has already accepted its WebSocket"));
        }
        self.load().await?;
        let limit = self.settings()?.limits.roster;
        if self.references.as_ref().unwrap().len() >= limit {
            self.lookup(true).await?;
            let retiring = &self.retiring;
            self.references
                .as_mut()
                .unwrap()
                .retain(|id, _| !retiring.contains(id));
        }
        let references = self.references.as_mut().unwrap();
        if references.len() >= limit {
            return Err(failure("the object holds its most WebSockets"));
        }
        if references.contains_key(&connection.id) {
            return Err(failure("connection is already registered"));
        }
        let settings = self.settings()?;
        let member = connection.gateway.take().expect("validated owner");
        let request = pb::SocketBind {
            actor: Some(self.actor.clone()),
            id: connection.id.clone(),
        };
        let bind: futures_util::future::BoxFuture<'_, Result<pb::SocketBound, Status>> =
            Box::pin(settings.client.call_member(&member, |channel| async move {
                pb::sockets_client::SocketsClient::new(channel)
                    .bind(request)
                    .await
            }));
        let budget = Duration::from_millis(settings.lookup_ms());
        tokio::time::timeout(budget, bind)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("Gateway callback deadline")))
            .map_err(|e| {
                failure(format!(
                    "the client's Gateway no longer holds it: {}",
                    e.message()
                ))
            })?;
        connection.gateway = Some(member);
        self.references
            .as_mut()
            .unwrap()
            .insert(connection.id.clone(), connection.clone());
        self.accepted = Some(connection);
        Ok(())
    }

    /// Enumerates all durable candidates, preserving unavailable owner results explicitly.
    pub async fn connections(&mut self) -> Result<Arc<[Connection]>, Error> {
        self.load().await?;
        if let Some(snapshots) = &self.snapshots {
            return Ok(snapshots.clone());
        }
        let snapshots = self.lookup(false).await?;
        self.snapshots = Some(snapshots.clone());
        Ok(snapshots)
    }

    async fn lookup(&mut self, presence_only: bool) -> Result<Arc<[Connection]>, Error> {
        let settings = self.settings()?;
        let mut groups: BTreeMap<Owner, (Member, Vec<pb::SocketConnection>)> = BTreeMap::new();
        for reference in self.references.as_ref().expect("loaded roster").values() {
            let member = reference.gateway.as_ref().expect("validated owner");
            groups
                .entry(owner(member))
                .or_insert_with(|| (member.clone(), Vec::new()))
                .1
                .push(reference.clone());
        }
        let callback_ms = settings.lookup_ms();
        let deadline = bedrock_lib::monotonic_now() + Duration::from_millis(callback_ms);
        let actor = self.actor;
        let client = &settings.client;
        let max_attachment = settings.limits.attachment_bytes;
        let budget = settings.budget(groups.len(), callback_ms);
        let page_len = websockets::SNAPSHOT_BYTES
            / (if presence_only { 0 } else { max_attachment } + websockets::SNAPSHOT_OVERHEAD);
        let retained = Mutex::new(0);
        let retained = &retained;
        let mut pending = stream::iter(groups.into_values().map(|(member, refs)| async move {
            let owner_deadline = deadline.min(bedrock_lib::monotonic_now() + budget);
            let mut snapshots: Vec<_> = refs
                .into_iter()
                .map(|reference| Connection {
                    reference,
                    outcome: pb::SocketOutcome::Unavailable,
                    attachment: Vec::new(),
                })
                .collect();
            let mut pages: VecDeque<_> = (0..snapshots.len())
                .step_by(page_len)
                .map(|start| (start, (start + page_len).min(snapshots.len())))
                .collect();
            while let Some((start, end)) = pages.pop_front() {
                if bedrock_lib::monotonic_now() >= owner_deadline {
                    break;
                }
                let page = &mut snapshots[start..end];
                let request = pb::SocketLookup {
                    actor: Some(actor.clone()),
                    presence_only,
                    ids: page
                        .iter()
                        .map(|connection| connection.reference.id.clone())
                        .collect(),
                };
                let call: futures_util::future::BoxFuture<'_, Result<pb::SocketSnapshots, Status>> =
                    Box::pin(client.call_member(&member, |channel| async move {
                        pb::sockets_client::SocketsClient::new(channel)
                            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                            .lookup(request)
                            .await
                    }));
                let answer = match tokio::time::timeout(
                    owner_deadline.saturating_duration_since(bedrock_lib::monotonic_now()),
                    call,
                )
                .await
                {
                    Ok(Ok(answer)) => answer,
                    Ok(Err(error)) if error.code() == tonic::Code::ResourceExhausted => {
                        if end - start > 1 {
                            let mid = start + (end - start) / 2;
                            pages.push_front((mid, end));
                            pages.push_front((start, mid));
                        }
                        continue;
                    }
                    _ => break,
                };
                let mut received: BTreeMap<_, _> = answer
                    .sockets
                    .into_iter()
                    .map(|s| (s.id.clone(), s))
                    .collect();
                for connection in page {
                    let snapshot = received.remove(&connection.reference.id);
                    (connection.outcome, connection.attachment) = match snapshot {
                        Some(s)
                            if s.outcome == pb::SocketOutcome::Accepted as i32
                                && s.attachment.len() <= max_attachment
                                && (!presence_only || s.attachment.is_empty()) =>
                        {
                            let mut bytes = retained.lock().unwrap_or_else(PoisonError::into_inner);
                            if s.attachment.len() <= websockets::SNAPSHOT_BYTES - *bytes {
                                *bytes += s.attachment.len();
                                (pb::SocketOutcome::Accepted, s.attachment)
                            } else {
                                (pb::SocketOutcome::Unavailable, Vec::new())
                            }
                        }
                        Some(s)
                            if s.outcome == pb::SocketOutcome::Missing as i32
                                && s.attachment.is_empty() =>
                        {
                            (pb::SocketOutcome::Missing, Vec::new())
                        }
                        _ => (pb::SocketOutcome::Unavailable, Vec::new()),
                    };
                }
            }
            snapshots
        }))
        // An unavailable first owner must not prevent later healthy owners from starting.
        .buffer_unordered(settings.limits.callback_concurrency);
        let mut snapshots = Vec::new();
        while let Some(group) = pending.next().await {
            snapshots.extend(group);
        }
        drop(pending);
        for snapshot in &snapshots {
            if snapshot.outcome == pb::SocketOutcome::Missing {
                self.retiring.insert(snapshot.reference.id.clone());
            }
        }
        snapshots.sort_by(|a, b| a.reference.id.cmp(&b.reference.id));
        Ok(snapshots.into())
    }

    /// The limits of an event's effects, if this host holds sockets.
    pub fn limits(&self) -> Option<&websockets::Limits> {
        self.settings.map(|settings| &settings.limits)
    }

    /// The effects staged so far.
    pub fn effects(&self) -> &[pb::SocketEffect] {
        &self.effects
    }

    /// Adds a handler's effects in order. One for a socket no longer in the roster is dropped, as its client is gone.
    pub async fn stage(&mut self, effects: Vec<pb::SocketEffect>) -> Result<(), Error> {
        if effects.is_empty() {
            return Ok(());
        }
        self.load().await?;
        for effect in effects {
            if self
                .references
                .as_ref()
                .is_some_and(|r| r.contains_key(&effect.id))
            {
                self.push(effect)?;
            }
        }
        Ok(())
    }

    fn push(&mut self, effect: pb::SocketEffect) -> Result<(), Error> {
        let limits = &self.settings()?.limits;
        limits.effect(&effect).map_err(|e| failure(e.to_string()))?;
        if self
            .references
            .as_ref()
            .is_none_or(|r| !r.contains_key(&effect.id))
        {
            return Err(failure(
                "enumerate connections before sending to an unknown socket",
            ));
        }
        if self.effects.iter().any(|prior| {
            prior.id == effect.id
                && matches!(prior.action, Some(pb::socket_effect::Action::Close(_)))
        }) {
            return Err(failure("connection was already closed in this event"));
        }
        let bytes = self
            .bytes
            .checked_add(effect.encoded_len())
            .ok_or_else(|| failure("socket effects overflow"))?;
        if self.effects.len() >= limits.effects || bytes > limits.effect_bytes {
            return Err(failure("socket event output limit"));
        }
        self.bytes = bytes;
        self.effects.push(effect);
        Ok(())
    }

    pub fn send(&mut self, id: &str, data: Vec<u8>, text: bool) -> Result<(), Error> {
        self.push(pb::SocketEffect {
            id: id.into(),
            action: Some(pb::socket_effect::Action::Send(pb::SocketFrame {
                data,
                text,
            })),
        })
    }
    pub fn attachment(&mut self, id: &str, bytes: Vec<u8>) -> Result<(), Error> {
        self.push(pb::SocketEffect {
            id: id.into(),
            action: Some(pb::socket_effect::Action::Attachment(bytes)),
        })
    }
    /// Retires the durable ID even if its Gateway cannot currently be reached.
    pub fn close(&mut self, id: &str, code: u32, reason: String) -> Result<(), Error> {
        self.push(pb::SocketEffect {
            id: id.into(),
            action: Some(pb::socket_effect::Action::Close(pb::SocketClose {
                code,
                reason,
            })),
        })
    }

    pub(crate) async fn finish(
        mut self,
        result: Result<Vec<u8>, Error>,
        socket_event: bool,
    ) -> Result<Vec<u8>, Error> {
        // A limit stop ends the wake, maybe with its storage (S-26): nothing more is committed that could wait or fail.
        if matches!(result, Err(Error::Limit(_))) {
            return result;
        }
        if !self.authority.serving() {
            return Err(super::volume::Error::Fenced(
                "the host stopped the actor before socket roster commit".into(),
            )
            .into());
        }
        if result.is_err() {
            self.effects.clear();
            self.accepted = None;
        }
        for effect in &self.effects {
            if matches!(effect.action, Some(pb::socket_effect::Action::Close(_))) {
                self.retiring.insert(effect.id.clone());
            }
        }
        // Missing/closed references are cleanup even when the application rejects its close callback.
        let mut changes: Vec<_> = self
            .retiring
            .iter()
            .map(|id| pb::Change {
                key: key(id),
                value: None,
            })
            .collect();
        if let Some(reference) = &self.accepted
            && !self.retiring.contains(&reference.id)
        {
            let entry_key = key(&reference.id);
            let plain = Zeroizing::new(reference.encode_to_vec());
            let encrypted = self
                .storage
                .actor_keys()
                .encrypt_meta(&entry_key, &plain)
                .await
                .map_err(|err| {
                    if matches!(
                        err,
                        bedrock_lib::crypto::CryptoError::Revoked { .. }
                            | bedrock_lib::crypto::CryptoError::RegionDenied { .. }
                    ) {
                        self.storage.evict_crypto_state();
                    }
                    Error::Volume(crypto_error_to_volume(err))
                })?;
            changes.push(pb::Change {
                key: entry_key,
                value: Some(encrypted.into()),
            });
        }
        if !changes.is_empty() {
            self.storage.commit(changes).await?;
        }
        let payload = result?;
        if !self.authority.serving() {
            return Err(super::volume::Error::Fenced(
                "the host stopped the actor before socket output".into(),
            )
            .into());
        }
        let report = self.flush().await?;
        if socket_event {
            Ok(report.encode_to_vec())
        } else {
            Ok(payload)
        }
    }

    async fn flush(&mut self) -> Result<pb::SocketReport, Error> {
        if self.effects.is_empty() {
            return Ok(pb::SocketReport::default());
        }
        let settings = self.settings()?;
        let mut groups: BTreeMap<Owner, (Member, Vec<pb::SocketEffect>)> = BTreeMap::new();
        for effect in &self.effects {
            let member = self
                .references
                .as_ref()
                .and_then(|r| r.get(&effect.id))
                .and_then(|r| r.gateway.as_ref())
                .expect("validated effect destination");
            groups
                .entry(owner(member))
                .or_insert_with(|| (member.clone(), Vec::new()))
                .1
                .push(effect.clone());
        }
        let deadline =
            bedrock_lib::monotonic_now() + Duration::from_millis(settings.limits.callback_ms);
        let actor = self.actor;
        let epoch = self.storage.epoch();
        let event = self.event;
        let authority = self.authority;
        let storage = self.storage;
        let budget = settings.budget(groups.len(), settings.limits.callback_ms);
        let mut pending = stream::iter(groups.into_values().map(|(member, effects)| async move {
            let ids: BTreeSet<_> = effects.iter().map(|effect| effect.id.clone()).collect();
            if !authority.serving() || bedrock_lib::monotonic_now() >= deadline {
                return pb::SocketReport {
                    results: ids
                        .into_iter()
                        .map(|id| pb::SocketResult {
                            id,
                            outcome: pb::SocketOutcome::Unavailable as i32,
                            detail: "holder fenced or callback budget expired before emission"
                                .into(),
                        })
                        .collect(),
                };
            }
            let request = pb::SocketApply {
                actor: Some(actor.clone()),
                epoch,
                event,
                effects,
            };
            let owner_deadline = deadline.min(bedrock_lib::monotonic_now() + budget);
            let call: futures_util::future::BoxFuture<'_, Result<pb::SocketReport, Status>> =
                Box::pin(settings.client.call_member(&member, |channel| async move {
                    if !authority.serving() {
                        return Err(Status::aborted("holder stopped before Apply"));
                    }
                    pb::sockets_client::SocketsClient::new(channel)
                        .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                        .apply(request)
                        .await
                }));
            // Cancel transport readiness and the one-shot RPC together; an emitted packet cannot be recalled.
            let result = tokio::select! {
                biased;
                () = authority.wait_stopped(storage) => Err(Status::aborted("holder stopped during Apply; outcome unknown")),
                result = tokio::time::timeout(
                    owner_deadline.saturating_duration_since(bedrock_lib::monotonic_now()),
                    call,
                ) => result.unwrap_or_else(|_| Err(Status::deadline_exceeded("Gateway callback deadline; outcome unknown"))),
            };
            match result {
                Ok(report) => {
                    let mut results: BTreeMap<_, _> = report
                        .results
                        .into_iter()
                        .map(|r| (r.id.clone(), r))
                        .collect();
                    pb::SocketReport {
                        results: ids
                            .into_iter()
                            .map(|id| {
                                results.remove(&id).unwrap_or(pb::SocketResult {
                                    id,
                                    outcome: pb::SocketOutcome::Uncertain as i32,
                                    detail: "incomplete Gateway callback result".into(),
                                })
                            })
                            .collect(),
                    }
                }
                Err(status) => {
                    let detail = format!("{}: {}", status.code(), status.message());
                    pb::SocketReport {
                        results: ids
                            .into_iter()
                            .map(|id| pb::SocketResult {
                                id,
                                outcome: pb::SocketOutcome::Uncertain as i32,
                                detail: detail.clone(),
                            })
                            .collect(),
                    }
                }
            }
        }))
        .buffer_unordered(settings.limits.callback_concurrency);
        let mut report = pb::SocketReport::default();
        while let Some(answer) = pending.next().await {
            settings.record(&answer);
            report.results.extend(answer.results);
        }
        report.results.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(report)
    }
}
