use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

use super::consumer::Consumer;
use super::handoff::{holdings, join, settle};
use super::intake::{Action, Intake};
use super::{
    Membership, Progress, Pushed, Rebuilds, Scope, Selection, Target, changed, range, span,
};
use crate::replication::log::Watched;
use crate::replication::pb;
use crate::transport::{Class, Peers};

const TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const IDLE: Duration = Duration::from_secs(30);

pub(super) async fn send(
    requests: &mpsc::Sender<pb::RelayRequest>,
    request: pb::RelayRequest,
) -> Result<(), Status> {
    tokio::time::timeout(TIMEOUT, requests.send(request))
        .await
        .map_err(|_| Status::deadline_exceeded("relay request stalled"))?
        .map_err(|_| Status::unavailable("relay request stream closed"))
}

fn draining(member: &pb::Member) -> bool {
    member.status == pb::member::Status::Draining as i32
}

/// The entry once it differs from what the relay has, or at once while draining.
async fn announce(member: Option<&Membership>, sent: Option<pb::Member>) -> pb::Member {
    match member {
        Some(member) => {
            member
                .wait_until(|m| draining(m) || Some(m) != sent.as_ref())
                .await
        }
        None => std::future::pending().await,
    }
}

/// Owns the mutable session state driven by the reconnecting background task.
pub(super) struct Driver {
    pub(super) peers: Arc<Peers>,
    pub(super) consumers: BTreeMap<Scope, Consumer>,
    pub(super) pushed: Pushed,
    pub(super) progress: Arc<Mutex<Progress>>,
    pub(super) changes: Arc<Watched<u64>>,
    pub(super) rebuilds: Rebuilds,
    pub(super) member: Option<Membership>,
}

impl Driver {
    fn drained(&self) -> bool {
        self.member.as_ref().is_some_and(|m| draining(&m.get()))
    }

    pub(super) async fn run(mut self, upstreams: Vec<String>) {
        let mut last = None;
        loop {
            for upstream in self.peers.health().route(&upstreams) {
                if self.drained() {
                    return;
                }
                let requested = self.rebuilds.get();
                for consumer in self.consumers.values_mut() {
                    consumer.reconnect();
                    consumer.start_rebuild(&requested);
                }
                changed(&self.progress, &self.changes, |state| {
                    state.connected = false;
                    for (scope, (_, head, validated)) in state.scopes.iter_mut() {
                        *head = None;
                        *validated = self.consumers[scope].validated();
                    }
                });
                // A new session starts with the relay's current set.
                self.pushed.pending.clear();
                self.pushed.retired.clear();
                self.pushed.merges.clear();
                self.pushed.applied.clear();
                let error = self.connection(upstream, &mut last).await;
                if self.drained() {
                    return;
                }
                tracing::warn!(%upstream, %error, "relay session ended");
                changed(&self.progress, &self.changes, |state| {
                    state.connected = false;
                    state.error = Some(error.clone());
                });
                // Local failures do not poison a healthy upstream's breaker.
                if error.metadata().get("bedrock-local-error").is_none()
                    && matches!(
                        error.code(),
                        tonic::Code::Unavailable
                            | tonic::Code::DeadlineExceeded
                            | tonic::Code::Unknown
                            | tonic::Code::Internal
                            | tonic::Code::ResourceExhausted
                            | tonic::Code::DataLoss
                    )
                {
                    self.peers.health().trip(upstream);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn connection(&mut self, upstream: &str, last: &mut Option<String>) -> Status {
        match self.connected(upstream, last).await {
            Ok(()) => Status::unavailable("relay stream ended"),
            Err(error) => error,
        }
    }

    async fn connected(&mut self, upstream: &str, last: &mut Option<String>) -> Result<(), Status> {
        let Driver {
            peers,
            consumers,
            pushed,
            progress,
            changes,
            rebuilds,
            member,
        } = self;
        let member = member.as_ref();
        let (requests, receiver) = mpsc::channel(16);
        let mut sent = member.map(|m| m.get());
        send(
            &requests,
            pb::RelayRequest {
                kind: Some(pb::relay_request::Kind::Hello(pb::Hello {
                    version: 1,
                    tier: 0,
                    member: sent.clone(),
                    moved: last.as_deref().is_some_and(|last| last != upstream),
                    ..Default::default()
                })),
            },
        )
        .await?;
        let channel = peers
            .channel(upstream, Class::Control)
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let mut client = pb::relay_client::RelayClient::new(channel);
        let mut stream = peers
            .call(
                upstream,
                Class::Control,
                TIMEOUT,
                client.session(ReceiverStream::new(receiver)),
            )
            .await?
            .into_inner();
        let welcome = peers
            .call(upstream, Class::Control, TIMEOUT, stream.message())
            .await?;
        match welcome.and_then(|frame| frame.kind) {
            Some(pb::relay_frame::Kind::Welcome(w))
                if w.version == 1 && w.tier > 0 && w.tier <= 4 => {}
            _ => return Err(Status::failed_precondition("invalid relay handshake")),
        }
        *last = Some(upstream.to_owned());
        for consumer in consumers.values().filter(|c| c.target.span.is_none()) {
            send(&requests, consumer.request()).await?;
        }
        // One follow per range; the relay starts every namespace, each where its consumer left off.
        for (dataset, range) in pushed.groups.keys() {
            let from_namespaces = consumers
                .values()
                .filter(|c| c.target.selection.dataset == *dataset && c.target.span == Some(*range))
                .map(|c| (c.target.selection.namespace.clone(), c.resume()))
                .collect();
            let follow = pb::Follow {
                dataset: dataset.clone(),
                namespace: String::new(),
                from: 0,
                span: span(Some(*range)),
                from_namespaces,
                ..Default::default()
            };
            send(
                &requests,
                pb::RelayRequest {
                    kind: Some(pb::relay_request::Kind::Follow(follow)),
                },
            )
            .await?;
        }
        changed(progress, changes, |state| {
            state.connected = true;
            state.error = None;
            state.fresh.reconnect();
        });
        let mut tick = tokio::time::interval(Duration::from_secs(10));
        // Created once the session proves something, so other sessions keep their timers and simulation traces.
        let mut poll: Option<tokio::time::Interval> = None;
        let mut intake = Intake::default();
        let reports = pushed.reports.clone();
        let mut reported = reports.get();
        loop {
            // Keep this read's deadline when sending progress; outbound activity cannot prove the source is alive.
            let frame = {
                let mut reading =
                    std::pin::pin!(peers.call(upstream, Class::Control, IDLE, stream.message()));
                loop {
                    if poll.is_none() && progress.lock().unwrap().fresh.proving() {
                        poll = Some(tokio::time::interval(super::super::fresh::POLL));
                    }
                    tokio::select! {
                        biased;
                        update = announce(member, sent.clone()) => {
                            if draining(&update) {
                                break None;
                            }
                            send(&requests, pb::RelayRequest {
                                kind: Some(pb::relay_request::Kind::Member(update.clone())),
                            }).await?;
                            sent = Some(update);
                        },
                        _ = async { poll.as_mut().unwrap().tick().await }, if poll.is_some() => {
                            let asks = progress.lock().unwrap().fresh.asks(crate::monotonic_now());
                            for ask in asks {
                                send(&requests, pb::RelayRequest {
                                    kind: Some(pb::relay_request::Kind::Fresh(ask)),
                                }).await?;
                            }
                        },
                        _ = tick.tick() => {
                            send(&requests, pb::RelayRequest {
                                kind: Some(pb::relay_request::Kind::Progress(true)),
                            }).await?;
                            for scope in intake.due(consumers) {
                                send(&requests, consumers.get(&scope).unwrap().request()).await?;
                            }
                        },
                        requested = rebuilds.wait_until(|r| consumers.values().any(|c| c.rebuild_requested(r))) => {
                            for (scope, consumer) in consumers.iter_mut() {
                                if !consumer.start_rebuild(&requested) {
                                    continue;
                                }
                                // Drain the current subscription like after a local failure, and recover at once.
                                intake.fail(scope, consumer, Status::aborted("local storage is rebuilding"));
                                intake.retries.remove(scope);
                                changed(progress, changes, |state| {
                                    state.scopes.get_mut(scope).unwrap().2 = false;
                                });
                                send(&requests, consumer.request()).await?;
                            }
                        },
                        seen = reports.wait_until(|v| *v != reported) => {
                            reported = seen;
                            for frame in pushed.applied.values() {
                                let ack = holdings(pushed, frame, None);
                                send(&requests, pb::RelayRequest {
                                    kind: Some(pb::relay_request::Kind::Ranges(ack)),
                                }).await?;
                            }
                        },
                        frame = &mut reading => break Some(frame?),
                    }
                }
            };
            let Some(frame) = frame else {
                send(
                    &requests,
                    pb::RelayRequest {
                        kind: Some(pb::relay_request::Kind::Member(member.unwrap().get())),
                    },
                )
                .await?;
                // Half-close; the relay ends the stream once it has processed the status.
                drop(requests);
                while peers
                    .call(upstream, Class::Control, TIMEOUT, stream.message())
                    .await?
                    .is_some()
                {}
                return Ok(());
            };
            let Some(frame) = frame else {
                return Ok(());
            };
            let (scope, action) = match frame.kind {
                Some(pb::relay_frame::Kind::Tick(true)) => continue,
                Some(pb::relay_frame::Kind::Fresh(answer)) => {
                    progress
                        .lock()
                        .unwrap()
                        .fresh
                        .answer(&answer, crate::monotonic_now());
                    continue;
                }
                Some(pb::relay_frame::Kind::Ranges(ranges)) => {
                    pushed.pending.insert(ranges.dataset.clone(), ranges);
                    settle(&requests, consumers, pushed, progress, changes).await?;
                    // A merge's parts may already agree, and a quiet stream would bring no frame to try it after.
                    for kind in join(consumers, pushed, progress, changes)? {
                        send(&requests, pb::RelayRequest { kind: Some(kind) }).await?;
                    }
                    intake.forget(consumers);
                    continue;
                }
                Some(pb::relay_frame::Kind::Delivery(d)) => (
                    (
                        d.dataset.clone(),
                        d.namespace.clone(),
                        range(d.span.as_ref()),
                    ),
                    Action::Delivery(d),
                ),
                Some(pb::relay_frame::Kind::Range(r)) => (
                    (
                        r.dataset.clone(),
                        r.namespace.clone(),
                        range(r.span.as_ref()),
                    ),
                    Action::Range(r),
                ),
                Some(pb::relay_frame::Kind::Bootstrap(b)) => (
                    (
                        b.dataset.clone(),
                        b.namespace.clone(),
                        range(b.span.as_ref()),
                    ),
                    Action::Bootstrap(b),
                ),
                Some(pb::relay_frame::Kind::Error(e)) => (
                    (
                        e.dataset.clone(),
                        e.namespace.clone(),
                        range(e.span.as_ref()),
                    ),
                    Action::Error(e),
                ),
                _ => return Err(Status::data_loss("unexpected relay frame")),
            };
            // A range stream's first frame for a namespace creates that namespace's consumer.
            if !consumers.contains_key(&scope)
                && let (dataset, namespace, Some(range)) = &scope
                && let Some(engine) = pushed.groups.get(&(dataset.clone(), *range))
            {
                let target = Target {
                    selection: Selection {
                        dataset: dataset.clone(),
                        namespace: String::new(),
                    },
                    engine: engine.clone(),
                    prefix: Vec::new(),
                    span: Some(*range),
                };
                let consumer = Consumer::in_range(&target, namespace, *range)?;
                changed(progress, changes, |state| {
                    state.scopes.insert(
                        scope.clone(),
                        (consumer.applied, None, consumer.validated()),
                    );
                });
                consumers.insert(scope.clone(), consumer);
            }
            let Some(consumer) = consumers.get_mut(&scope) else {
                if let (dataset, _, Some(range)) = &scope
                    && pushed.retired.contains(&(dataset.clone(), *range))
                {
                    continue;
                }
                return Err(Status::data_loss("unsolicited relay scope"));
            };
            let effect = intake.apply(&scope, consumer, action)?;
            changed(progress, changes, |state| {
                let entry = state.scopes.get_mut(&scope).unwrap();
                entry.0 = consumer.applied;
                entry.2 = consumer.validated();
                if entry.2 {
                    state.rebuilt.insert(scope.clone(), consumer.rebuild);
                }
                // A recovery's confirmation names the head it was made against, which a later announcement may have passed
                // (#77 / B-58): the known head only grows.
                entry.1 = entry.1.max(effect.head);
                if let Some(error) = effect.error {
                    state.error = Some(error);
                } else if intake.failed.is_empty() {
                    state.error = None;
                }
            });
            if effect.refollow {
                send(&requests, consumer.request()).await?;
            }
            if effect.acknowledge {
                send(
                    &requests,
                    pb::RelayRequest {
                        kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                            dataset: scope.0,
                            namespace: scope.1,
                            applied: consumer.applied,
                            span: span(scope.2),
                        })),
                    },
                )
                .await?;
            }
            // The membership view may have reached a pushed set's revision.
            if !pushed.pending.is_empty() {
                settle(&requests, consumers, pushed, progress, changes).await?;
                intake.forget(consumers);
            }
            // This frame may have brought a merge's consumers level.
            if !pushed.merges.is_empty() {
                for kind in join(consumers, pushed, progress, changes)? {
                    send(&requests, pb::RelayRequest { kind: Some(kind) }).await?;
                }
                intake.forget(consumers);
            }
        }
    }
}
