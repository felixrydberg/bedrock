use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use prost::Message;
use tokio::sync::mpsc;
use tonic::Status;

use super::{
    Held, Hub, IDLE, Interest, MAX_BYTES, MAX_EVENTS, MemberKey, StreamKey, Subscriber, fresh,
    pushed, queued_events, range, ranges, release, siblings, span,
};
use crate::datasets::capabilities::reports_holdings;
use crate::replication::pb;

/// Whether a member's stream of range `span` in every one of `namespaces` (with their source heads) finished any
/// bootstrap and was acknowledged through the head seen once that held (#22 / B-21, `docs/spec/handoff.tla`, `ReadyFor`).
/// A namespace whose head the relay does not know from the writer is not ready and fixes no target (#224). A bootstrap
/// awaiting confirmation fixes none either. Fixing a target discards the member's holdings report of the span, as one
/// read before may rest on a copy behind that target.
fn streamed(
    follows: &mut BTreeMap<StreamKey, Interest>,
    reported: &mut BTreeMap<String, (u64, Vec<Held>)>,
    dataset: &str,
    namespaces: &[(String, Option<u64>)],
    span: (u64, u64),
) -> bool {
    namespaces.iter().all(|(namespace, head)| {
        follows
            .get_mut(&((dataset.to_owned(), namespace.clone()), Some(span)))
            .is_some_and(|interest| {
                if interest.confirming {
                    return false;
                }
                let target = match (interest.target, head) {
                    (Some(target), _) => target,
                    (None, Some(head)) => {
                        forget_report(reported, dataset, Some(span));
                        *interest.target.insert(*head)
                    }
                    (None, None) => return false,
                };
                interest.acked >= target
            })
    })
}

/// Drops `dataset`'s holdings report of the spans overlapping `span` (all of them for `None`), so they wait for a
/// report read after their streams caught up again (#91 / B-43).
fn forget_report(
    reported: &mut BTreeMap<String, (u64, Vec<Held>)>,
    dataset: &str,
    span: Option<(u64, u64)>,
) {
    if reports_holdings(dataset)
        && let Some((_, held)) = reported.get_mut(dataset)
    {
        held.retain(|&(start, end, _)| {
            span.is_some_and(|span| !ranges::overlaps((start, end), span))
        });
    }
}

impl Hub {
    /// Members on this relay's leaf sessions; the newest session wins a duplicate identity. Graceful leavers stay
    /// `LEFT` for [`IDLE`].
    pub fn members(&self) -> siblings::Members {
        let mut members = BTreeMap::new();
        let now = crate::monotonic_now();
        let mut departed = self.0.departed.lock().unwrap();
        let before = departed.len();
        departed.retain(|_, (_, at)| now.duration_since(*at) < IDLE);
        if departed.len() != before {
            self.members_changed();
        }
        for (key, (member, _)) in departed.iter() {
            members.insert(key.clone(), member.clone());
        }
        drop(departed);
        for sub in self.0.subscribers.lock().unwrap().values() {
            if let Some(member) = &sub.member {
                members.insert(crate::membership::key(member), member.clone());
            }
        }
        members
    }

    /// The newest session of each leaf member, as [`Hub::members`] resolves a duplicate identity.
    fn newest(subscribers: &BTreeMap<u64, Subscriber>) -> BTreeMap<MemberKey, u64> {
        subscribers
            .iter()
            .filter_map(|(id, sub)| Some((crate::membership::key(sub.member.as_ref()?), *id)))
            .collect()
    }

    /// Pushes a leaf member its range set of one dataset from the published directory (#22 / B-21), unless its
    /// session already has that set. A matching set is suppressed even if its revision differs; a missing session is
    /// ignored. Relays push only published state.
    pub fn push_ranges(&self, member: &MemberKey, frame: pb::Ranges) {
        let id = {
            let mut subscribers = self.0.subscribers.lock().unwrap();
            let Some(&id) = Self::newest(&subscribers).get(member) else {
                return;
            };
            let sub = subscribers.get_mut(&id).unwrap();
            if sub.pushed.get(&frame.dataset).is_some_and(|pushed| {
                pushed.spans == frame.spans && pushed.generations == frame.generations
            }) {
                return;
            }
            sub.pushed.insert(frame.dataset.clone(), frame.clone());
            id
        };
        self.send(id, pb::relay_frame::Kind::Ranges(frame));
    }

    pub(super) fn ranges_acked(&self, id: u64, mut ack: pb::RangesAck) {
        let heads = reports_holdings(&ack.dataset).then(|| self.heads(&ack.dataset));
        let mut subscribers = self.0.subscribers.lock().unwrap();
        let Some(sub) = subscribers.get_mut(&id) else {
            return;
        };
        // A streamed dataset's report counts only for spans whose streams the member had acknowledged through their
        // target before it: acknowledgements and reports share this ordered stream, so the report was read after the
        // member's copy caught up, and a copy still catching up, which names nothing it lacks, never counts (#91 / B-43,
        // `docs/spec/handoff.tla` with `Bytes`, bug `vacuous`).
        if let Some(heads) = &heads {
            let (dataset, follows, reported) = (&ack.dataset, &mut sub.follows, &mut sub.reported);
            let (ready, generations) = ack
                .ready
                .iter()
                .zip(ack.generations.iter().chain(std::iter::repeat(&0)))
                .filter(|(span, _)| {
                    streamed(follows, reported, dataset, heads, (span.start, span.end))
                })
                .map(|(span, generation)| (*span, *generation))
                .unzip();
            (ack.ready, ack.generations) = (ready, generations);
        }
        if !ack.refused.is_empty() {
            tracing::warn!(
                member = ?sub.member.as_ref().map(crate::membership::key),
                dataset = %ack.dataset,
                refused = ?ack.refused,
                reason = %ack.reason,
                "a member refused a revoke that its directory view does not confirm"
            );
            // Forget the refused set, so the next publish pass pushes it again.
            if sub
                .pushed
                .get(&ack.dataset)
                .is_some_and(|pushed| pushed.revision == ack.revision)
            {
                sub.pushed.remove(&ack.dataset);
            }
        }
        if !pushed(&ack.dataset) || reports_holdings(&ack.dataset) {
            let reported = sub.reported.entry(ack.dataset.clone()).or_default();
            if ack.revision >= reported.0 {
                *reported = (
                    ack.revision,
                    ack.ready
                        .iter()
                        .enumerate()
                        .map(|(i, s)| {
                            (s.start, s.end, ack.generations.get(i).copied().unwrap_or(0))
                        })
                        .collect(),
                );
            }
        }
        let acked = sub.ranges_acked.entry(ack.dataset).or_default();
        *acked = (*acked).max(ack.revision);
    }

    /// The ranges each leaf member of this relay is ready for, per dataset (#22 / B-21, `docs/spec/handoff.tla`,
    /// `ReadyFor`): the member acknowledged the latest set pushed to it, and in every namespace this relay knows the
    /// range's stream finished any bootstrap and was acknowledged through the head seen once that held. The member
    /// sends its stream changes before `RangesAck`, so a stream it dropped is gone by then and stale acknowledgements
    /// never count. The head must be the writer's ([`Hub::knows_head`]): until the relay hears it, no target is fixed.
    /// A stream that already has its target keeps it, and may still reach it. A dataset no relay
    /// streams (`volume`) has no stream to finish: its range is ready, for a generation, once the member's latest
    /// acknowledgement, of the latest set, reports holding a copy for that generation (#114 / S-06,
    /// `docs/spec/handoff.tla` with `Reported`). The publisher counts it only for the owner's current generation. A pushed
    /// dataset that [`reports_holdings`] (`cdn`) needs both: its streams done and the latest acknowledgement, of the
    /// latest set, reporting the span held (#91 / B-43, `docs/spec/handoff.tla` with `Bytes`).
    pub fn ready(&self) -> siblings::Ready {
        let datasets: BTreeSet<String> = self
            .0
            .subscribers
            .lock()
            .unwrap()
            .values()
            .flat_map(|sub| sub.pushed.keys().cloned())
            .filter(|dataset| pushed(dataset))
            .collect();
        let heads: BTreeMap<String, Vec<(String, Option<u64>)>> = datasets
            .into_iter()
            .map(|dataset| {
                let heads = self.heads(&dataset);
                (dataset, heads)
            })
            .collect();
        let mut ready = siblings::Ready::new();
        let mut subscribers = self.0.subscribers.lock().unwrap();
        for (member, id) in Self::newest(&subscribers) {
            let Subscriber {
                pushed: frames,
                ranges_acked,
                reported,
                follows,
                ..
            } = subscribers.get_mut(&id).unwrap();
            for (dataset, frame) in frames.iter() {
                if !pushed(dataset) {
                    let Some((revision, held)) = reported.get(dataset) else {
                        continue;
                    };
                    let spans: Vec<(u64, u64, u64)> = frame
                        .spans
                        .iter()
                        .enumerate()
                        .map(|(i, s)| {
                            (
                                s.start,
                                s.end,
                                frame.generations.get(i).copied().unwrap_or(0),
                            )
                        })
                        .filter(|(start, end, generation)| {
                            *revision >= frame.revision
                                && held.iter().any(|(s, e, g)| {
                                    g == generation && ranges::within((*start, *end), (*s, *e))
                                })
                        })
                        .collect();
                    if !spans.is_empty() {
                        ready.insert((member.clone(), dataset.clone()), spans);
                    }
                    continue;
                }
                // A dataset pushed since `heads` was read is not ready this pass.
                let Some(namespaces) = heads.get(dataset) else {
                    continue;
                };
                if ranges_acked
                    .get(dataset)
                    .is_none_or(|r| *r < frame.revision)
                {
                    continue;
                }
                let spans: Vec<(u64, u64, u64)> = frame
                    .spans
                    .iter()
                    .map(|s| (s.start, s.end, 0))
                    // Streams first: fixing a target there discards a report read before it.
                    .filter(|&(start, end, _)| {
                        streamed(follows, reported, dataset, namespaces, (start, end))
                            && (!reports_holdings(dataset)
                                || reported.get(dataset).is_some_and(|(revision, held)| {
                                    *revision >= frame.revision
                                        && held
                                            .iter()
                                            .any(|(s, e, _)| ranges::within((start, end), (*s, *e)))
                                }))
                    })
                    .collect();
                if !spans.is_empty() {
                    ready.insert((member.clone(), dataset.clone()), spans);
                }
            }
        }
        ready
    }

    /// Each namespace of pushed `dataset`, with the writer's head when this relay knows it.
    fn heads(&self, dataset: &str) -> Vec<(String, Option<u64>)> {
        self.namespaces(dataset)
            .into_iter()
            .map(|namespace| {
                let key = (dataset.to_owned(), namespace);
                let head = self
                    .knows_head(&key)
                    .then(|| self.source_head(&key))
                    .flatten();
                (key.1, head)
            })
            .collect()
    }

    pub(super) fn remove(&self, id: u64) {
        self.0.fresh.lock().unwrap().remove(id);
        let removed = self.0.subscribers.lock().unwrap().remove(&id);
        if let Some(sub) = removed {
            sub.closed.update(|v| *v = true);
            sub.changed.update(|v| *v = v.wrapping_add(1));
            for interest in sub.follows.values() {
                interest.woken.update(|v| *v = v.wrapping_add(1));
            }
            if let Some(mut member) = sub.member {
                if member.status == pb::member::Status::Draining as i32 {
                    member.status = pb::member::Status::Left as i32;
                    self.0.departed.lock().unwrap().insert(
                        crate::membership::key(&member),
                        (member, crate::monotonic_now()),
                    );
                }
                self.members_changed();
            }
        }
        self.changed();
    }

    /// A subscriber's freshness ask (#140 / B-57b). The writer answers from its live head; a relay from an answer to
    /// its own upward ask. An ask about anything else, or an answer that finds a full queue, is dropped: the asker's
    /// proofs only age.
    pub(super) async fn fresh(&self, id: u64, ask: pb::Fresh) {
        if !fresh::askable(&ask.dataset, &ask.namespace) {
            return;
        }
        let answer = if let Some(writer) = &self.0.writer {
            writer
                .fresh_head(&ask.dataset, &ask.namespace)
                .await
                .map(|head| pb::Fresh {
                    head,
                    age_ms: 0,
                    ..ask
                })
        } else {
            let mut asks = self.0.fresh.lock().unwrap();
            let answer = asks.ask(id, &ask, crate::monotonic_now());
            if asks.wanted() {
                self.0.fresh_wanted.update(|v| *v = v.wrapping_add(1));
            }
            answer
        };
        if let Some(answer) = answer {
            let _ = self.enqueue(
                id,
                pb::RelayFrame {
                    kind: Some(pb::relay_frame::Kind::Fresh(answer)),
                },
                None,
            );
        }
    }

    /// The first member must arrive on a leaf Hello; later ones may change only its status, unhealthy datasets and range
    /// sizes.
    pub(super) fn member(&self, id: u64, member: pb::Member) -> bool {
        if crate::membership::validate(&member).is_err() {
            return false;
        }
        let mut subscribers = self.0.subscribers.lock().unwrap();
        let Some(sub) = subscribers.get_mut(&id) else {
            return false;
        };
        let Some(current) = sub.member.as_mut().filter(|current| {
            crate::membership::key(current) == crate::membership::key(&member)
                && member
                    .unhealthy
                    .iter()
                    .all(|d| current.datasets.contains(d))
        }) else {
            return false;
        };
        current.status = member.status;
        current.unhealthy = member.unhealthy;
        current.damaged = member.damaged;
        current.sizes = member.sizes;
        drop(subscribers);
        self.members_changed();
        true
    }

    /// Immediate send for control frames: a full queue disconnects the subscriber.
    pub(super) fn send(&self, id: u64, kind: pb::relay_frame::Kind) -> bool {
        match self.enqueue(id, pb::RelayFrame { kind: Some(kind) }, None) {
            Ok(sent) => sent,
            Err(_) => {
                self.drop_full(id);
                false
            }
        }
    }

    /// Waits for queue budget; a subscriber that drains nothing for IDLE is disconnected.
    pub(super) async fn send_scoped(
        &self,
        id: u64,
        key: &StreamKey,
        generation: u64,
        mut kind: pb::relay_frame::Kind,
    ) -> bool {
        let Some((changes, follow)) = self.0.subscribers.lock().unwrap().get(&id).map(|s| {
            let follow = s.follows.get(key).map_or(0, |interest| interest.follow);
            (s.changed.clone(), follow)
        }) else {
            return false;
        };
        match &mut kind {
            pb::relay_frame::Kind::Delivery(d) => d.follow = follow,
            pb::relay_frame::Kind::Bootstrap(b) => b.follow = follow,
            pb::relay_frame::Kind::Range(r) => r.follow = follow,
            _ => {}
        }
        let mut frame = pb::RelayFrame { kind: Some(kind) };
        let queued = tokio::time::timeout(IDLE, async move {
            loop {
                let version = changes.get();
                match self.enqueue(id, frame, Some((key, generation))) {
                    Ok(sent) => return sent,
                    Err(rejected) => frame = *rejected,
                }
                changes.wait_until(|v| *v != version).await;
            }
        })
        .await;
        queued.unwrap_or_else(|_| {
            self.drop_full(id);
            false
        })
    }

    /// `Ok(false)`: subscriber or scope is gone. `Err`: the frame does not fit the queue budget yet.
    pub(super) fn enqueue(
        &self,
        id: u64,
        frame: pb::RelayFrame,
        scope: Option<(&StreamKey, u64)>,
    ) -> Result<bool, Box<pb::RelayFrame>> {
        let len = frame.encoded_len();
        let events = queued_events(&frame);
        let mut subscribers = self.0.subscribers.lock().unwrap();
        let Some(sub) = subscribers.get_mut(&id) else {
            return Ok(false);
        };
        if let Some((key, generation)) = scope
            && sub
                .follows
                .get(key)
                .is_none_or(|f| f.generation != generation)
        {
            return Ok(false);
        }
        if sub.bytes.load(Ordering::Relaxed).saturating_add(len) > MAX_BYTES
            || sub.events.load(Ordering::Relaxed).saturating_add(events) > MAX_EVENTS
        {
            return Err(Box::new(frame));
        }
        let position = match &frame.kind {
            Some(pb::relay_frame::Kind::Delivery(d)) => Some((d.through.saturating_add(1), None)),
            Some(pb::relay_frame::Kind::Bootstrap(b)) if b.end => {
                Some((b.boundary.saturating_add(1), Some(b.boundary)))
            }
            _ => None,
        };
        let confirming = match &frame.kind {
            Some(pb::relay_frame::Kind::Bootstrap(b)) if b.begin => Some(true),
            Some(pb::relay_frame::Kind::Range(r)) if r.recovered => Some(false),
            _ => None,
        };
        let delivery = match &frame.kind {
            Some(pb::relay_frame::Kind::Delivery(d)) => Some(d.dataset.clone()),
            _ => None,
        };
        sub.bytes.fetch_add(len, Ordering::Relaxed);
        sub.events.fetch_add(events, Ordering::Relaxed);
        match sub.tx.try_send(Ok(frame)) {
            Ok(()) => {
                if let Some(dataset) = delivery {
                    self.0.stats.sent(dataset, events);
                }
                // Published under the lock, so no acknowledgement can observe the frame first.
                if let Some((key, _)) = scope
                    && let Some(interest) = sub.follows.get_mut(key)
                {
                    if let Some((from, baseline)) = position {
                        interest.from = from;
                        if let Some(baseline) = baseline {
                            interest.baseline = baseline;
                            interest.bootstrap_acked = false;
                        }
                    }
                    if let Some(confirming) = confirming {
                        interest.confirming = confirming;
                        if confirming {
                            interest.target = None;
                            // A report read before this bootstrap may miss what it brings.
                            let ((dataset, _), span) = key;
                            forget_report(&mut sub.reported, dataset, *span);
                        }
                    }
                }
                Ok(true)
            }
            Err(error) => {
                release(&sub.bytes, len);
                release(&sub.events, events);
                drop(subscribers);
                match error {
                    mpsc::error::TrySendError::Full(Ok(frame)) => Err(Box::new(frame)),
                    _ => {
                        self.remove(id);
                        Ok(false)
                    }
                }
            }
        }
    }

    pub(super) fn current(
        &self,
        id: u64,
        key: &StreamKey,
        generation: u64,
    ) -> Option<(u64, u64, bool)> {
        self.0
            .subscribers
            .lock()
            .unwrap()
            .get(&id)?
            .follows
            .get(key)
            .filter(|f| f.generation == generation)
            .map(|f| (f.from, f.acked, f.bootstrap_acked))
    }

    /// Where a recovery asks its next source to start, and whether that is a full recovery. A bootstrap sent but not yet
    /// confirmed makes it one: only a full recovery ends in the confirmation the subscriber is waiting for.
    pub(super) fn recovery_start(
        &self,
        id: u64,
        key: &StreamKey,
        generation: u64,
        force: bool,
    ) -> Option<(u64, bool)> {
        let subscribers = self.0.subscribers.lock().unwrap();
        let interest = subscribers
            .get(&id)?
            .follows
            .get(key)
            .filter(|interest| interest.generation == generation)?;
        Some(if force || interest.confirming {
            (0, true)
        } else {
            (interest.from, false)
        })
    }

    pub(super) fn advance(&self, id: u64, key: &StreamKey, generation: u64, through: u64) {
        if let Some(interest) = self
            .0
            .subscribers
            .lock()
            .unwrap()
            .get_mut(&id)
            .and_then(|sub| sub.follows.get_mut(key))
            .filter(|f| f.generation == generation)
        {
            let next = through.saturating_add(1);
            assert!(next >= interest.from, "a subscription moved backwards");
            interest.from = next;
        }
    }

    pub(super) fn baseline(&self, id: u64, key: &StreamKey, generation: u64, boundary: u64) {
        if let Some(interest) = self
            .0
            .subscribers
            .lock()
            .unwrap()
            .get_mut(&id)
            .and_then(|s| s.follows.get_mut(key))
            .filter(|i| i.generation == generation)
        {
            interest.baseline = boundary;
        }
    }

    pub(super) fn outstanding(&self, id: u64, key: &StreamKey) -> u64 {
        self.0
            .subscribers
            .lock()
            .unwrap()
            .get(&id)
            .and_then(|s| s.follows.get(key))
            .map_or(0, |i| {
                i.from
                    .saturating_sub(i.acked.max(i.baseline).saturating_add(1))
            })
    }

    pub(super) fn error(&self, id: u64, key: &StreamKey, error: Status) {
        self.send(
            id,
            pb::relay_frame::Kind::Error(pb::RelayError {
                dataset: key.0.0.clone(),
                namespace: key.0.1.clone(),
                code: error.code() as u32,
                detail: error.message().into(),
                span: span(key.1),
            }),
        );
    }

    pub(super) fn acknowledge(&self, id: u64, ack: pb::Ack) {
        if let Some(sub) = self.0.subscribers.lock().unwrap().get_mut(&id) {
            let key = ((ack.dataset, ack.namespace), range(ack.span.as_ref()));
            if let Some(interest) = sub.follows.get_mut(&key) {
                if ack.applied < interest.from {
                    interest.acked = interest.acked.max(ack.applied);
                    if interest.confirming && ack.applied >= interest.baseline {
                        interest.bootstrap_acked = true;
                    }
                }
                interest.woken.update(|v| *v = v.wrapping_add(1));
            }
        }
    }

    /// An empty namespace with a range unfollows that range in every namespace of the dataset.
    pub(super) fn unfollow(&self, id: u64, unfollow: pb::Unfollow) {
        let range = range(unfollow.span.as_ref());
        if let Some(sub) = self.0.subscribers.lock().unwrap().get_mut(&id) {
            match range.filter(|_| unfollow.namespace.is_empty()) {
                Some(range) => {
                    sub.ranges.remove(&(unfollow.dataset.clone(), range));
                    sub.follows.retain(|((dataset, _), r), interest| {
                        let kept = *dataset != unfollow.dataset || *r != Some(range);
                        if !kept {
                            interest.woken.update(|v| *v = v.wrapping_add(1));
                        }
                        kept
                    });
                }
                None => {
                    if let Some(interest) = sub
                        .follows
                        .remove(&((unfollow.dataset, unfollow.namespace), range))
                    {
                        interest.woken.update(|v| *v = v.wrapping_add(1));
                    }
                }
            }
            sub.changed.update(|v| *v = v.wrapping_add(1));
        }
        self.changed();
    }
}
