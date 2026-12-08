use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use prost::Message as _;

use super::super::materialized::{Persisted, RaftPosition, checkpoint_position};
use super::super::pb;
use super::super::quorum::{self, Command};
use super::super::raft::{Input, Machine};
use super::Writer;
use super::leader::Leader;
use super::namespace::Namespace;
use super::types::{Ack, CommitError, MAX_BACKOFF, unavailable};
use crate::storage::{ErrorContext, StorageError, StorageResult};

impl Leader {
    /// A committed truncation record: release the checkpoints of records two behind it.
    pub(super) fn truncated(self: &Arc<Self>, writer: &Arc<Writer>, cut: pb::Truncation) {
        self.truncating.store(0, Ordering::SeqCst);
        let released = {
            let mut records = self.records.lock().unwrap();
            if records.back().is_some_and(|last| last.index >= cut.index) {
                return;
            }
            records.push_back(cut);
            (records.len() > 2).then(|| records.pop_front()).flatten()
        };
        if let Some(old) = released {
            // A namespace idle since keeps its checkpoint, carried to the newest record, until a newer one covers it.
            // ponytail: carried only in memory, so a restart leaks those checkpoints rather than losing coverage.
            let superseded: Vec<_> = {
                let mut records = self.records.lock().unwrap();
                let (superseded, kept): (Vec<_>, Vec<_>) =
                    old.checkpoints.into_iter().partition(|checkpoint| {
                        records.iter().any(|record| {
                            record.checkpoints.iter().any(|newer| {
                                newer.dataset == checkpoint.dataset
                                    && newer.namespace == checkpoint.namespace
                            })
                        })
                    });
                records
                    .back_mut()
                    .expect("a record was just pushed")
                    .checkpoints
                    .extend(kept);
                superseded
            };
            let factory = writer.persistence.factory.clone();
            tokio::spawn(async move {
                for checkpoint in superseded {
                    // ponytail: a failed release only leaks one checkpoint; GC it by name if it ever matters.
                    if let Err(error) = factory
                        .delete_checkpoint(
                            &checkpoint.dataset,
                            &checkpoint.namespace,
                            &checkpoint.id,
                        )
                        .await
                    {
                        tracing::warn!(%error, "releasing a truncation checkpoint");
                    }
                }
            });
        }
    }

    /// Persists the namespace's retained tail in batches until the leadership ends.
    pub(super) async fn persist_loop(self: Arc<Self>, writer: Arc<Writer>, ns: Arc<Namespace>) {
        let mut backoff = Duration::from_millis(50);
        loop {
            if self.stopped.get() {
                return;
            }
            if ns.state.lock().unwrap().tail.is_empty() {
                tokio::select! {
                    biased;
                    () = ns.wake.notified() => {}
                    _ = self.stopped.wait_until(|stopped| *stopped) => return,
                }
                continue;
            }
            if writer.settings.ack == Ack::Quorum
                && self.tail_entries.load(Ordering::SeqCst) < writer.settings.flush_entries
            {
                tokio::time::sleep(Duration::from_millis(writer.settings.persist_interval_ms))
                    .await;
            }
            match self.persist_batch(&writer, &ns).await {
                Ok(()) => {
                    backoff = Duration::from_millis(50);
                    writer.schedule_cleanup(ns.clone());
                    self.maybe_truncate(&writer);
                }
                Err(StorageError::Fenced(_)) if ns.state.lock().unwrap().fenced => {
                    tracing::error!(
                        dataset = ns.dataset,
                        namespace = ns.name,
                        "write leader fenced"
                    );
                    let waiting = std::mem::take(&mut ns.state.lock().unwrap().waiting);
                    for (_, reply, _) in waiting {
                        let _ = reply.send(Err(CommitError::Fenced));
                    }
                    // Another leader holds the store: this leadership is stale.
                    self.fenced.store(true, Ordering::SeqCst);
                    self.ready.store(false, Ordering::SeqCst);
                    return;
                }
                Err(error) => {
                    tracing::warn!(%error, dataset = ns.dataset, namespace = ns.name, "persisting the retained tail");
                    // The entries are committed and persistence keeps trying; a caller retries with its key.
                    let waiting = std::mem::take(&mut ns.state.lock().unwrap().waiting);
                    for (_, reply, _) in waiting {
                        let _ = reply.send(Err(CommitError::Unavailable(error.to_string())));
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    /// `Persist` and `Flush` in raft_writer.tla: one atomic batch with the Raft position of its last entry.
    pub(super) async fn persist_batch(
        self: &Arc<Self>,
        writer: &Arc<Writer>,
        ns: &Arc<Namespace>,
    ) -> StorageResult<()> {
        let _persisting = ns.persisting.lock().await;
        let source = ns.source(writer, self).await?;
        let (batch, position) = {
            let state = ns.state.lock().unwrap();
            let mut bytes = 0;
            let mut batch = Vec::new();
            let mut position = None;
            for tailed in &state.tail {
                if !batch.is_empty() && bytes + tailed.bytes > writer.settings.batch_bytes {
                    break;
                }
                bytes += tailed.bytes;
                batch.extend(tailed.entry.clone());
                position = Some(RaftPosition {
                    index: tailed.index,
                    term: tailed.term,
                });
            }
            (batch, position)
        };
        let Some(position) = position else {
            return Ok(());
        };
        let _slot = writer
            .slots
            .acquire()
            .await
            .map_err(|_| unavailable("persistence closed"))?;
        let persisted = source.persist(&batch, Some(position)).await;
        let Persisted { sequence, .. } = match persisted {
            Ok(persisted) => persisted,
            Err(error) => {
                ns.discard(writer, &source, &error).await;
                return Err(error);
            }
        };
        let mut released = Vec::new();
        let mut state = ns.state.lock().unwrap();
        while state
            .tail
            .front()
            .is_some_and(|t| t.index <= position.index)
        {
            let tailed = state.tail.pop_front().expect("checked");
            self.tail_entries.fetch_sub(1, Ordering::SeqCst);
            self.tail_bytes.fetch_sub(tailed.bytes, Ordering::SeqCst);
            if writer.settings.ack == Ack::Durable
                && let Some(committed) = tailed.entry
            {
                self.log
                    .append(committed.event)
                    .expect("persisted events continue the leader's log");
            }
        }
        assert!(
            sequence >= state.durable,
            "the namespace's durable revision moved backwards"
        );
        state.durable = sequence;
        state.durable_index = position.index;
        let durable = state.durable;
        let (ready, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut state.waiting)
            .into_iter()
            .partition(|(needs, ..)| *needs <= durable);
        state.waiting = waiting;
        released.extend(ready);
        drop(state);
        for (_, reply, result) in released {
            let _ = reply.send(result);
        }
        self.gauges(writer);
        let metrics = &writer.persistence.metrics;
        let oldest = self.oldest_unpersisted();
        let applied = self.applied.load(Ordering::SeqCst);
        metrics
            .persistence_lag
            .set(oldest.map_or(0, |oldest| applied.saturating_sub(oldest) + 1) as i64);
        Ok(())
    }

    fn oldest_unpersisted(&self) -> Option<u64> {
        let namespaces: Vec<_> = self.namespaces.lock().unwrap().values().cloned().collect();
        namespaces
            .iter()
            .filter_map(|ns| ns.state.lock().unwrap().tail.front().map(|t| t.index))
            .min()
    }

    /// `Checkpoint` and `Truncate` in raft_writer.tla. Once enough entries follow the last cutoff, cut where every
    /// earlier entry is persisted, checkpoint and verify every namespace touched since the last cutoff, and commit the
    /// record through the log.
    pub(super) fn maybe_truncate(self: &Arc<Self>, writer: &Arc<Writer>) {
        let truncated = writer.store.0.read().unwrap().disk.truncated().0;
        let applied = self.applied.load(Ordering::SeqCst);
        let window = writer.settings.truncate_entries;
        // A record that never committed (the proposal was dropped) is retried a window later.
        let started = self.truncating.load(Ordering::SeqCst);
        if applied.saturating_sub(truncated) < window
            || (started != 0 && applied < started.saturating_add(window))
        {
            return;
        }
        let cut = self
            .oldest_unpersisted()
            .map_or(applied, |oldest| (oldest - 1).min(applied));
        if cut <= truncated || self.checkpointing.swap(true, Ordering::SeqCst) {
            return;
        }
        self.truncating.store(applied.max(1), Ordering::SeqCst);
        let (leader, writer) = (self.clone(), writer.clone());
        tokio::spawn(async move {
            if let Err(error) = leader.truncate(&writer, truncated, cut).await {
                tracing::warn!(%error, cut, "truncating the write log");
                leader.truncating.store(0, Ordering::SeqCst);
            }
            leader.checkpointing.store(false, Ordering::SeqCst);
        });
    }

    async fn truncate(
        self: &Arc<Self>,
        writer: &Arc<Writer>,
        truncated: u64,
        cut: u64,
    ) -> StorageResult<()> {
        let namespaces: Vec<_> = self.namespaces.lock().unwrap().values().cloned().collect();
        let mut checkpoints = Vec::new();
        // Every namespace touched since the last cutoff, open or idle, including those touched after `cut`.
        for ns in namespaces {
            let (represented, durable_index) = {
                let state = ns.state.lock().unwrap();
                (state.represented, state.durable_index)
            };
            if represented <= truncated || durable_index == 0 {
                continue;
            }
            let source = ns.source(writer, self).await?;
            let id = source.checkpoint().await?;
            let position = checkpoint_position(
                writer.persistence.factory.as_ref(),
                &ns.dataset,
                &ns.name,
                &id,
            )
            .await?;
            // Everything of this namespace through `cut` was persisted before the checkpoint.
            let covered = position.is_some_and(|position| position.index >= durable_index.min(cut));
            if !covered {
                return Err(StorageError::Corruption(ErrorContext {
                    engine: "writer",
                    instance: format!("{}/{}", ns.dataset, ns.name),
                    file: None,
                    partition: None,
                    detail: format!("checkpoint {id} does not cover log index {durable_index}"),
                }));
            }
            checkpoints.push(pb::NamespaceCheckpoint {
                dataset: ns.dataset.clone(),
                namespace: ns.name.clone(),
                id,
                index: position.map_or(0, |position| position.index),
            });
        }
        let term = raft::Storage::term(&writer.store, cut)
            .map_err(|error| unavailable(&error.to_string()))?;
        let record = pb::Truncation {
            index: cut,
            term,
            voters: writer.service.voters.clone(),
            checkpoints,
        };
        // The record travels as a log entry and as a lagging voter's snapshot, each in one Raft packet. One that could
        // not would stall replication, so the log keeps growing instead.
        // ponytail: bounded by namespaces touched per window; chunk the snapshot if that ever nears the limit.
        if record.encoded_len() > quorum::MAX_PACKET / 2 {
            return Err(unavailable(&format!(
                "a truncation record naming {} checkpoints exceeds a Raft packet",
                record.checkpoints.len()
            )));
        }
        writer
            .input
            .send(Input::Command(Command::Truncate(record)))
            .await
            .map_err(|_| unavailable("write log stopped"))
    }
}
