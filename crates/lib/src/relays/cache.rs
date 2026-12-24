use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use prost::{Message, bytes::Bytes};
use tokio::sync::mpsc;
use tonic::Status;

use super::{Encoded, Hub, Key, MAX_BYTES, ReplayItem, StreamKey, release, selects};
use crate::placement::hash_of;
use crate::replication::log::Watched;
use crate::replication::{Event, Operation, pb};

#[derive(Clone)]
pub(super) struct EncodedEvent {
    pub(super) bytes: Bytes,
    placement: Placement,
}

#[derive(Clone)]
enum Placement {
    /// The key's placement hash.
    Key(u64),
    /// A bulk is encoded as the event without changes, `header` bytes long, followed by one `changes` field per
    /// change. Each change keeps its hash and where its field ends, so a range stream copies the fields it selects
    /// instead of decoding the bulk (#76 / B-09c).
    Bulk {
        header: usize,
        changes: Arc<[(u64, usize)]>,
    },
}

impl EncodedEvent {
    pub(super) fn new(event: Event) -> Self {
        let (dataset, namespace) = (event.dataset.clone(), event.namespace.clone());
        let mut event = pb::Event::from(event);
        if event.changes.is_empty() {
            return EncodedEvent {
                placement: Placement::Key(hash_of(&dataset, &namespace, &event.key)),
                bytes: Bytes::from(event.encode_to_vec()),
            };
        }
        let changes = std::mem::take(&mut event.changes);
        let mut bytes = event.encode_to_vec();
        let header = bytes.len();
        let ends = changes
            .iter()
            .map(|change| {
                prost::encoding::message::encode(9, change, &mut bytes);
                (hash_of(&dataset, &namespace, &change.key), bytes.len())
            })
            .collect();
        EncodedEvent {
            bytes: Bytes::from(bytes),
            placement: Placement::Bulk {
                header,
                changes: ends,
            },
        }
    }

    /// What `stream` carries of the event: all of it, a bulk cut to the changes in its range, or nothing, which
    /// leaves only coverage of this revision.
    pub(super) fn selected(self, stream: &StreamKey) -> Option<Bytes> {
        let (header, changes) = match self.placement {
            Placement::Key(hash) => return selects(stream, hash).then_some(self.bytes),
            Placement::Bulk { header, changes } => (header, changes),
        };
        let kept = changes
            .iter()
            .filter(|(hash, _)| selects(stream, *hash))
            .count();
        if kept == 0 {
            return None;
        }
        if kept == changes.len() {
            return Some(self.bytes);
        }
        let mut part = self.bytes[..header].to_vec();
        let mut start = header;
        for &(hash, end) in changes.iter() {
            if selects(stream, hash) {
                part.extend_from_slice(&self.bytes[start..end]);
            }
            start = end;
        }
        Some(Bytes::from(part))
    }
}

impl Hub {
    pub(super) async fn persist_replay(&self, mut pending: mpsc::Receiver<ReplayItem>) {
        let mut rebuild_after = crate::monotonic_now();
        while let Some((event, mut now, size)) = pending.recv().await {
            release(&self.0.replay_bytes, size);
            let mut events = vec![event];
            while events.len() < 256 {
                let Ok((event, at, size)) = pending.try_recv() else {
                    break;
                };
                release(&self.0.replay_bytes, size);
                now = now.max(at);
                events.push(event);
            }
            let Some(replay) = self.0.replay.clone() else {
                continue;
            };
            let can_rebuild = crate::monotonic_now() >= rebuild_after;
            let operation = move || {
                if !replay.healthy() {
                    if !can_rebuild {
                        return Ok(());
                    }
                    replay.rebuild()?;
                }
                replay.append_batch(&events, now)
            };
            let result = crate::blocking(operation)
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r.map_err(|e| e.to_string()));
            if let Err(error) = result {
                rebuild_after = crate::monotonic_now() + Duration::from_secs(1);
                tracing::warn!(%error, "replay persistence disabled; forwarding continues");
            }
        }
    }

    fn head(&self, key: &Key) -> Arc<Watched<Option<u64>>> {
        let mut heads = self.0.heads.lock().unwrap();
        heads
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Watched::new(None)))
            .clone()
    }

    pub(super) fn source_head(&self, key: &Key) -> Option<u64> {
        match self.local_control(key) {
            Ok(Some(control)) => return control.head(&key.1).ok(),
            Err(_) => return None,
            Ok(None) => {}
        }
        if let Some(writer) = &self.0.writer {
            return writer.head(&key.0, &key.1);
        }
        let head = self.head(key);
        if head.get().is_none()
            && let Some(last) = self
                .0
                .replay
                .as_ref()
                .and_then(|replay| replay.ranges(&key.0, &key.1).last().map(|range| range.1))
        {
            head.update(|current| {
                if current.is_none() {
                    *current = Some(last)
                }
            });
        }
        head.get()
    }

    /// Whether [`Hub::source_head`] is the writer's head, not only a lower bound. Read it before the head it vouches for.
    pub(super) fn knows_head(&self, key: &Key) -> bool {
        self.0.writer.is_some()
            || !self.external(&key.0)
            || self.0.known.lock().unwrap().contains(key)
    }

    /// Records whether the head of `key` is the writer's, and wakes its streams to announce a change.
    pub(super) fn set_known(&self, key: &Key, known: bool) {
        let mut all = self.0.known.lock().unwrap();
        let changed = if known {
            all.insert(key.clone())
        } else {
            all.remove(key)
        };
        drop(all);
        if changed {
            self.arrived(key);
        }
    }

    pub(super) fn arrival(&self, key: &Key) -> Arc<Watched<u64>> {
        self.0
            .arrivals
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone()
    }

    /// Wakes the streams of `key`: something arrived from upstream, possibly below the head they last saw.
    pub(super) fn arrived(&self, key: &Key) {
        self.arrival(key).update(|v| *v = v.wrapping_add(1));
    }

    pub(super) fn observe_head(&self, key: &Key, sequence: u64) {
        self.head(key)
            .update(|head| *head = Some(head.unwrap_or(0).max(sequence)));
    }

    /// Live subscriptions start after the contiguous prefix the relay can already serve. A cursor proves what precedes it
    /// exists, so the head moves up to it: a stream started past this relay's history, as one for a sibling's subscribers
    /// is, delivers nothing from before the cursor, and a subscriber behind it must see it is behind to fetch the rest.
    pub(super) fn resume_from(&self, key: &Key, from: u64) -> u64 {
        let mut ranges = self
            .0
            .replay
            .as_ref()
            .map(|r| r.ranges(&key.0, &key.1))
            .unwrap_or_default();
        let recent = self.0.recent.lock().unwrap();
        let mut span: Option<(u64, u64)> = None;
        for ((_, sequence), _) in recent
            .records
            .range((key.clone(), from)..)
            .take_while(|((scope, _), _)| scope == key)
        {
            match span.as_mut() {
                Some((_, last)) if last.checked_add(1) == Some(*sequence) => *last = *sequence,
                _ => {
                    if let Some(span) = span.take() {
                        ranges.push(span)
                    }
                    span = Some((*sequence, *sequence));
                }
            }
        }
        if let Some(span) = span {
            ranges.push(span)
        }
        drop(recent);
        ranges.sort_unstable();
        let mut next = from;
        for (first, last) in ranges {
            if first > next {
                break;
            }
            if last >= next {
                next = last.saturating_add(1);
            }
        }
        if next > 1 {
            self.observe_head(key, next - 1);
        }
        next
    }

    pub(super) fn encoded(&self, event: Event) -> EncodedEvent {
        let key = (
            (event.dataset.clone(), event.namespace.clone()),
            event.sequence,
        );
        let mut recent = self.0.recent.lock().unwrap();
        if let Some(bytes) = recent.records.get(&key) {
            return bytes.clone();
        }
        let bytes = EncodedEvent::new(event);
        recent.bytes += bytes.bytes.len();
        recent.records.insert(key.clone(), bytes.clone());
        recent.order.push_back(key);
        while recent.records.len() > 4096 || recent.bytes > MAX_BYTES {
            if let Some(key) = recent.order.pop_front()
                && let Some(bytes) = recent.records.remove(&key)
            {
                recent.bytes -= bytes.bytes.len();
            }
        }
        bytes
    }

    pub(super) fn publish(&self, event: Event) {
        let key = (event.dataset.clone(), event.namespace.clone());
        let sequence = event.sequence;
        if self.0.replay.is_some() {
            let now = self
                .0
                .clock
                .lock()
                .unwrap()
                .map_or(event.committed_at, |clock| clock());
            // Replay is disposable. A full persistence queue drops cache entries, never live traffic.
            let size = 128
                + event.dataset.len()
                + event.namespace.len()
                + event.stream.len()
                + event.key.len()
                + match &event.operation {
                    Operation::Set(value) => value.len(),
                    Operation::Delete => 0,
                    Operation::Bulk(changes) => changes
                        .iter()
                        .map(|(key, value)| 16 + key.len() + value.as_ref().map_or(0, Vec::len))
                        .sum(),
                };
            let mut queued = self.0.replay_bytes.load(Ordering::Relaxed);
            let mut reserved = false;
            while let Some(next) = queued.checked_add(size).filter(|next| *next <= MAX_BYTES) {
                match self.0.replay_bytes.compare_exchange_weak(
                    queued,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        reserved = true;
                        break;
                    }
                    Err(current) => queued = current,
                }
            }
            if reserved
                && self
                    .0
                    .replay_queue
                    .try_send((event.clone(), now, size))
                    .is_err()
            {
                release(&self.0.replay_bytes, size);
            }
        }
        let committed_at = event.committed_at;
        let _ = self.encoded(event);
        let now = self.0.clock.lock().unwrap().map(|clock| clock());
        self.0.stats.received(&key.0, committed_at, now);
        self.observe_head(&key, sequence);
    }

    pub(super) async fn read(&self, key: &Key, from: u64) -> Result<Vec<Encoded>, Status> {
        if let Some(control) = self.local_control(key)? {
            return control.read(&key.1, from, 256).map(|events| {
                events
                    .into_iter()
                    .map(|e| (e.sequence, EncodedEvent::new(e)))
                    .collect()
            });
        }
        if let Some(writer) = &self.0.writer {
            if !writer.serving() {
                return Err(super::not_leader());
            }
            return writer
                .log()
                .read(&key.0, &key.1, from, 256)
                .await
                .map(|events| {
                    events
                        .into_iter()
                        .map(|e| (e.sequence, self.encoded(e)))
                        .collect()
                });
        }
        let recent: Vec<_> = self
            .0
            .recent
            .lock()
            .unwrap()
            .records
            .range((key.clone(), from)..)
            .take_while(|((k, _), _)| k == key)
            .take(256)
            .map(|((_, s), b)| (*s, b.clone()))
            .collect();
        if recent.first().is_some_and(|(s, _)| *s == from) {
            let mut next = from;
            return Ok(recent
                .into_iter()
                .take_while(|(s, _)| {
                    let ok = *s == next;
                    next = next.saturating_add(1);
                    ok
                })
                .collect());
        }
        if let Some(replay) = &self.0.replay {
            if let Some(clock) = *self.0.clock.lock().unwrap() {
                let _ = replay.prune(clock());
            }
            if let Ok(events) = replay.read(&key.0, &key.1, from, 256)
                && !events.is_empty()
            {
                return Ok(events
                    .into_iter()
                    .map(|e| (e.sequence, self.encoded(e)))
                    .collect());
            }
        }
        Err(Status::out_of_range("local replay does not cover cursor"))
    }
}
