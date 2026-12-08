use std::sync::Arc;
use std::sync::atomic::Ordering;

use prost::Message;
use sha2::Digest;
use tonic::Status;

use super::{
    Hub, IDLE, Interest, MAX_BYTES, MAX_EVENTS, PROGRESS, StreamKey, client, range, selectable,
    selects, span,
};
use crate::placement::hash_of;
use crate::replication::pb;
use crate::replication::writer::RecoveryLease;

impl Hub {
    pub(super) async fn follow(
        &self,
        id: u64,
        follow: pb::Follow,
        visited: Vec<String>,
        force: bool,
    ) {
        let key = (
            (follow.dataset.clone(), follow.namespace.clone()),
            range(follow.span.as_ref()),
        );
        if !selectable(&follow) {
            self.error(
                id,
                &key,
                Status::invalid_argument("invalid pushed subscription scope"),
            );
            return;
        }
        if let Err(error) = self.local_control(&key.0) {
            self.error(id, &key, error);
            return;
        }
        match key.1.filter(|_| follow.namespace.is_empty()) {
            Some(range) => self.follow_range(id, follow, range, visited),
            None => self.follow_stream(id, key, follow.from, follow.follow, visited, force),
        }
    }

    /// The namespaces of `dataset`, fixed in code ([`crate::placement::namespaces`]).
    pub(super) fn namespaces(&self, dataset: &str) -> Vec<String> {
        crate::placement::namespaces(dataset)
            .iter()
            .map(|namespace| namespace.to_string())
            .collect()
    }

    /// Follows `range` in every namespace of the dataset.
    // ponytail: one stream task per subscriber, namespace and range; drive idle namespaces from one task per range if
    // namespace counts grow.
    fn follow_range(&self, id: u64, follow: pb::Follow, range: (u64, u64), visited: Vec<String>) {
        let dataset = follow.dataset.clone();
        match self.0.subscribers.lock().unwrap().get_mut(&id) {
            Some(sub) => sub.ranges.insert((dataset.clone(), range)),
            None => return,
        };
        // The upstream loop follows the dataset as soon as one subscriber follows it by range.
        self.changed();
        for namespace in self.namespaces(&dataset) {
            // 0 asks for a fresh baseline; a namespace the subscriber has not seen starts at 1.
            let from = follow.from_namespaces.get(&namespace).copied().unwrap_or(1);
            let key = ((dataset.clone(), namespace), Some(range));
            self.follow_stream(id, key, from, follow.follow, visited.clone(), from == 0);
        }
    }

    fn follow_stream(
        &self,
        id: u64,
        key: StreamKey,
        from: u64,
        follow: u64,
        visited: Vec<String>,
        force: bool,
    ) {
        // Seed the validated cache's lower bound before upstream traffic can arrive.
        self.source_head(&key.0);
        let generation = self.0.ids.fetch_add(1, Ordering::Relaxed);
        {
            let mut subscribers = self.0.subscribers.lock().unwrap();
            let Some(sub) = subscribers.get_mut(&id) else {
                return;
            };
            let replaced = sub.follows.insert(
                key.clone(),
                Interest {
                    from: from.max(1),
                    acked: from.max(1) - 1,
                    generation,
                    follow,
                    baseline: from.max(1) - 1,
                    confirming: false,
                    bootstrap_acked: false,
                    target: None,
                    woken: Arc::default(),
                },
            );
            if let Some(replaced) = replaced {
                replaced.woken.update(|v| *v = v.wrapping_add(1));
            }
            sub.changed.update(|v| *v = v.wrapping_add(1));
        }
        self.changed();
        let hub = self.clone();
        tokio::spawn(async move {
            let result = hub.pump(id, key.clone(), generation, visited, force).await;
            if let Err(error) = result {
                hub.error(id, &key, error);
            }
            if let Some(sub) = hub.0.subscribers.lock().unwrap().get_mut(&id)
                && sub
                    .follows
                    .get(&key)
                    .is_some_and(|i| i.generation == generation)
            {
                sub.follows.remove(&key);
            }
            hub.changed();
        });
    }

    pub(super) async fn pump(
        &self,
        id: u64,
        key: StreamKey,
        generation: u64,
        visited: Vec<String>,
        force: bool,
    ) -> Result<(), Status> {
        let control = self.local_control(&key.0)?.cloned();
        let control_changes = control.as_ref().map(|control| control.changed());
        let opened = crate::monotonic_now();
        let Some((changes, mut moved)) =
            self.0.subscribers.lock().unwrap().get(&id).and_then(|s| {
                // A stream followed long after the session opened is new work, not failover.
                let moved = s.moved.filter(|at| opened.duration_since(*at) < IDLE);
                let interest = s.follows.get(&key).filter(|i| i.generation == generation)?;
                Some((interest.woken.clone(), moved))
            })
        else {
            return Ok(());
        };
        let mut announced = false;
        let mut forced = force;
        let mut lease: Option<Arc<RecoveryLease>> = None;
        let mut local_recovery = false;
        let mut renewed_through = 0;
        let mut local_renewed_through = None;
        let mut local_deadline = crate::monotonic_now();
        let mut recovery_permit = None;
        // The head when the baseline went out: the recovery is confirmed once the subscriber acknowledged through it, and
        // later revisions are the live tail. Waiting for the live head never ends while writes arrive faster than
        // acknowledgements return, and the recovery keeps its slot (`relays.tla` `Confirm`, #77 / B-58, VOPR seed 229).
        let mut target = 0;
        // One timer for the whole stream: a new sleep on every pass leaves one behind per event, for its full length (B-61).
        let mut recheck = std::pin::pin!(tokio::time::sleep(PROGRESS));
        // Only what concerns this stream wakes it: its own interest (`changes`), its namespace's head or arrivals, and the
        // recheck. The hub-wide signal moves on every follow, unfollow and stream end, and waking every stream for each
        // costs the square of the stream count, which grows as ranges split (#66 / B-61).
        let arrival = self.arrival(&key.0);
        loop {
            let arrived = arrival.get();
            let control_version = control_changes.as_ref().map(|changed| changed.get());
            let local_version = changes.get();
            let Some((from, acked, bootstrap_acked)) = self.current(id, &key, generation) else {
                return Ok(());
            };
            let h = if let Some(control) = &control {
                Some(control.head(&key.0.1)?)
            } else {
                self.source_head(&key.0)
            };
            if let Some(at) = moved
                && h.is_some_and(|head| acked >= head)
            {
                self.0.stats.caught_up(&key.0.0, at);
                moved = None;
            }
            if !announced && let Some(head) = h {
                let ranges = if control.is_some() {
                    Vec::new()
                } else {
                    self.0
                        .replay
                        .as_ref()
                        .map(|r| r.ranges(&key.0.0, &key.0.1))
                        .unwrap_or_default()
                };
                let (first, last) = ranges.first().copied().unwrap_or((0, 0));
                if !self
                    .send_scoped(
                        id,
                        &key,
                        generation,
                        pb::relay_frame::Kind::Range(pb::ReplayRange {
                            dataset: key.0.0.clone(),
                            namespace: key.0.1.clone(),
                            first,
                            last,
                            head,
                            recovered: false,
                            span: span(key.1),
                        }),
                    )
                    .await
                {
                    return Ok(());
                }
                announced = true;
            }
            if local_recovery {
                // Like the writer's lease: acknowledgement progress renews the slot, silence for IDLE gives it up.
                if local_renewed_through.map_or(bootstrap_acked, |through| acked > through) {
                    local_renewed_through = Some(acked);
                    local_deadline = crate::monotonic_now() + IDLE;
                } else if crate::monotonic_now() >= local_deadline {
                    return Err(Status::deadline_exceeded(
                        "cell recovery acknowledgement stalled",
                    ));
                }
            }
            if local_recovery && acked >= target {
                if !self
                    .send_scoped(
                        id,
                        &key,
                        generation,
                        pb::relay_frame::Kind::Range(pb::ReplayRange {
                            dataset: key.0.0.clone(),
                            namespace: key.0.1.clone(),
                            head: target,
                            recovered: true,
                            span: span(key.1),
                            ..Default::default()
                        }),
                    )
                    .await
                {
                    return Ok(());
                }
                local_recovery = false;
                drop(recovery_permit.take());
            }
            if let Some(pin) = &lease {
                if !pin.valid() {
                    return Err(Status::deadline_exceeded(
                        "bootstrap recovery lease expired",
                    ));
                }
                if acked > renewed_through {
                    pin.renew();
                    renewed_through = acked;
                }
                if acked >= target {
                    self.send_scoped(
                        id,
                        &key,
                        generation,
                        pb::relay_frame::Kind::Range(pb::ReplayRange {
                            dataset: key.0.0.clone(),
                            namespace: key.0.1.clone(),
                            first: 0,
                            last: 0,
                            head: target,
                            recovered: true,
                            span: span(key.1),
                        }),
                    )
                    .await;
                    lease = None;
                    drop(recovery_permit.take());
                }
            }
            if self.outstanding(id, &key) >= MAX_EVENTS as u64 {
                let wait = async {
                    while self.outstanding(id, &key) >= MAX_EVENTS as u64 {
                        let version = changes.get();
                        if self.current(id, &key, generation).is_none() {
                            return;
                        }
                        if self.outstanding(id, &key) < MAX_EVENTS as u64 {
                            break;
                        }
                        changes.wait_until(|v| *v != version).await;
                    }
                };
                if tokio::time::timeout(IDLE, wait).await.is_err() {
                    self.remove(id);
                    return Ok(());
                }
                continue;
            }
            if forced || h.is_some_and(|head| from <= head) {
                let read = if forced {
                    Err(Status::out_of_range("fresh baseline requested"))
                } else if let (Some(writer), Some(pin)) = (&self.0.writer, &lease) {
                    writer
                        .recovery_events(&key.0.0, &key.0.1, from, pin)
                        .await
                        .map(|events| {
                            events
                                .into_iter()
                                .map(|e| (e.sequence, self.encoded(e)))
                                .collect()
                        })
                        .map_err(|e| Status::unavailable(e.to_string()))
                } else {
                    self.read(&key.0, from).await
                };
                if self.current(id, &key, generation).is_none() {
                    return Ok(());
                }
                match read {
                    Ok(mut events) if !events.is_empty() => {
                        events.truncate(
                            (MAX_EVENTS as u64).saturating_sub(self.outstanding(id, &key)) as usize,
                        );
                        let mut bytes = 128 + key.0.0.len() + key.0.1.len();
                        let fitting = events
                            .iter()
                            .take_while(|(_, event)| {
                                bytes = bytes.saturating_add(event.bytes.len() + 16);
                                bytes <= MAX_BYTES
                            })
                            .count();
                        events.truncate(fitting);
                        let Some(&(through, _)) = events.last() else {
                            return Err(Status::resource_exhausted(
                                "event cannot fit the bounded delivery frame",
                            ));
                        };
                        let selected = events
                            .into_iter()
                            .filter_map(|(_, event)| event.selected(&key))
                            .collect();
                        if !self
                            .send_scoped(
                                id,
                                &key,
                                generation,
                                pb::relay_frame::Kind::Delivery(pb::Delivery {
                                    dataset: key.0.0.clone(),
                                    namespace: key.0.1.clone(),
                                    from,
                                    through,
                                    events: selected,
                                    span: span(key.1),
                                    ..Default::default()
                                }),
                            )
                            .await
                        {
                            return Ok(());
                        }
                        self.advance(id, &key, generation, through);
                        continue;
                    }
                    Err(error) if error.code() == tonic::Code::OutOfRange => {
                        if let Some(control) = &control {
                            if recovery_permit.is_none() {
                                recovery_permit = Some(self.recovery_permit().await?);
                            }
                            let view = control.view(&key.0.1)?;
                            let boundary = view.sequence;
                            if !self.control_bootstrap(id, &key, generation, view).await? {
                                return Ok(());
                            }
                            self.advance(id, &key, generation, boundary);
                            self.baseline(id, &key, generation, boundary);
                            target = control.head(&key.0.1)?.max(boundary);
                            local_recovery = true;
                            local_renewed_through = None;
                            local_deadline = crate::monotonic_now() + IDLE;
                            forced = false;
                            continue;
                        }
                        if let Some(writer) = &self.0.writer {
                            recovery_permit = Some(self.recovery_permit().await?);
                            let (mut view, pin) =
                                writer
                                    .begin_recovery(&key.0.0, &key.0.1)
                                    .await
                                    .map_err(|e| Status::unavailable(e.to_string()))?;
                            let mut hash = client::bootstrap_digest(
                                &key.0.0,
                                &key.0.1,
                                view.sequence,
                                view.committed_at,
                            );
                            let base = pb::Bootstrap {
                                dataset: key.0.0.clone(),
                                namespace: key.0.1.clone(),
                                boundary: view.sequence,
                                committed_at: view.committed_at,
                                begin: false,
                                end: false,
                                entries: Vec::new(),
                                checksum: Vec::new(),
                                span: span(key.1),
                                ..Default::default()
                            };
                            if !self
                                .send_scoped(
                                    id,
                                    &key,
                                    generation,
                                    pb::relay_frame::Kind::Bootstrap(pb::Bootstrap {
                                        begin: true,
                                        ..base.clone()
                                    }),
                                )
                                .await
                            {
                                return Ok(());
                            }
                            loop {
                                if self.current(id, &key, generation).is_none() {
                                    return Ok(());
                                }
                                if !pin.valid() {
                                    return Err(Status::deadline_exceeded(
                                        "bootstrap lease expired during transfer",
                                    ));
                                }
                                let page = tokio::time::timeout(IDLE, view.next_page())
                                    .await
                                    .map_err(|_| {
                                        Status::deadline_exceeded("bootstrap scan stalled")
                                    })?
                                    .map_err(|e| Status::unavailable(e.to_string()))?;
                                if !pin.valid() {
                                    return Err(Status::deadline_exceeded(
                                        "bootstrap lease expired during transfer",
                                    ));
                                }
                                if page.is_empty() {
                                    break;
                                }
                                let mut entries = Vec::new();
                                for (k, v) in page {
                                    if !selects(&key, hash_of(&key.0.0, &key.0.1, &k)) {
                                        continue;
                                    }
                                    for part in [&k, &v] {
                                        hash.update((part.len() as u64).to_be_bytes());
                                        hash.update(part);
                                    }
                                    entries.push(pb::StateEntry { key: k, value: v });
                                }
                                // Empty filtered pages still make scan progress visible downstream.
                                let chunk = pb::Bootstrap {
                                    entries,
                                    ..base.clone()
                                };
                                if chunk.encoded_len().saturating_add(16) > MAX_BYTES {
                                    return Err(Status::resource_exhausted(
                                        "state entry cannot fit bounded bootstrap frame",
                                    ));
                                }
                                if !self
                                    .send_scoped(
                                        id,
                                        &key,
                                        generation,
                                        pb::relay_frame::Kind::Bootstrap(chunk),
                                    )
                                    .await
                                {
                                    return Ok(());
                                }
                                pin.renew();
                                tokio::task::yield_now().await;
                            }
                            if !pin.valid() {
                                return Err(Status::deadline_exceeded(
                                    "bootstrap lease expired during transfer",
                                ));
                            }
                            if !self
                                .send_scoped(
                                    id,
                                    &key,
                                    generation,
                                    pb::relay_frame::Kind::Bootstrap(pb::Bootstrap {
                                        end: true,
                                        checksum: hash.finalize().to_vec(),
                                        ..base
                                    }),
                                )
                                .await
                            {
                                return Ok(());
                            }
                            target = self
                                .source_head(&key.0)
                                .unwrap_or(view.sequence)
                                .max(view.sequence);
                            self.send_scoped(
                                id,
                                &key,
                                generation,
                                pb::relay_frame::Kind::Range(pb::ReplayRange {
                                    dataset: key.0.0.clone(),
                                    namespace: key.0.1.clone(),
                                    first: 0,
                                    last: 0,
                                    head: target,
                                    recovered: false,
                                    span: span(key.1),
                                }),
                            )
                            .await;
                            self.advance(id, &key, generation, view.sequence);
                            self.baseline(id, &key, generation, view.sequence);
                            lease = Some(pin);
                            forced = false;
                            continue;
                        }
                        self.proxy(id, &key, generation, &visited, forced).await?;
                        forced = false;
                        continue;
                    }
                    Err(error) => return Err(error),
                    _ => {}
                }
            }
            if let Some(changed) = &control_changes {
                tokio::select! {biased;
                    _ = changes.wait_until(|v| *v != local_version) => {},
                    _ = changed.wait_until(|v| Some(*v) != control_version) => {},
                    _ = recheck.as_mut(), if local_recovery => recheck.as_mut().reset(crate::monotonic_now() + PROGRESS),
                }
            } else if let Some(writer) = &self.0.writer {
                if !writer.serving() {
                    return Err(super::not_leader());
                }
                let head = writer.log().head(&key.0.0, &key.0.1);
                tokio::select! {biased;
                    _ = changes.wait_until(|v| *v != local_version) => {},
                    _ = head.wait_until(|v| Some(*v) != h) => {},
                    _ = recheck.as_mut() => recheck.as_mut().reset(crate::monotonic_now() + PROGRESS),
                }
            } else {
                tokio::select! {biased;
                    _ = arrival.wait_until(|v| *v != arrived) => {},
                    _ = changes.wait_until(|v| *v != local_version) => {},
                    _ = recheck.as_mut() => recheck.as_mut().reset(crate::monotonic_now() + PROGRESS),
                }
            }
        }
    }
}
