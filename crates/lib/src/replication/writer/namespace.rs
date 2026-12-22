use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use super::super::materialized::{Committed, Materialized, Progress, Retries};
use super::super::quorum::Reply;
use super::Writer;
use super::leader::Leader;
use super::types::{CommitError, RecoveryLease, STALE, fenced, unavailable};
use crate::storage::{StorageError, StorageResult};

pub(super) struct Namespace {
    pub(super) dataset: String,
    pub(super) name: String,
    pub(super) state: Mutex<State>,
    pub(super) source: tokio::sync::Mutex<Option<Arc<Materialized>>>,
    pub(super) wake: tokio::sync::Notify,
    pub(super) flow: Mutex<CleanupFlow>,
    pub(super) recovery: Mutex<Vec<Weak<RecoveryLease>>>,
    /// One persistence at a time, so completions arrive in order.
    pub(super) persisting: tokio::sync::Mutex<()>,
}

#[derive(Default)]
pub(super) struct CleanupFlow {
    pub(super) running: bool,
    pub(super) requested: u64,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) head: u64,
    pub(super) committed_at: u64,
    pub(super) retries: Retries,
    /// The last log index the applied state includes; replay skips entries at or below it.
    pub(super) represented: u64,
    /// The persisted revision and the Raft index it represents.
    pub(super) durable: u64,
    pub(super) durable_index: u64,
    pub(super) tail: VecDeque<Tailed>,
    /// Answers held until `durable` reaches their revision (durable mode).
    pub(super) waiting: Vec<(u64, Reply, Result<u64, CommitError>)>,
    pub(super) fenced: bool,
    /// The last database this leader opened, dropped or not; none once it started opening another.
    pub(super) opened: Weak<Materialized>,
}

pub(super) struct Tailed {
    pub(super) index: u64,
    pub(super) term: u64,
    /// `None` for an entry that changed nothing (a retry or a conflict). Persisting its position anyway keeps a replay
    /// from deciding it again after cleanup removed the retry record it was answered from.
    pub(super) entry: Option<Committed>,
    pub(super) bytes: usize,
}

impl Namespace {
    /// The open database, reopened after a failure. Reopening fences whoever held it; if the store then represents
    /// log entries this leadership never applied, another leader wrote it, and this one is stale.
    pub(super) async fn source(
        &self,
        writer: &Writer,
        leader: &Leader,
    ) -> StorageResult<Arc<Materialized>> {
        let applied = leader.applied.load(Ordering::SeqCst);
        if writer.closed.load(Ordering::SeqCst) {
            return Err(unavailable("writer closed"));
        }
        let mut slot = self.source.lock().await;
        // A stopped leadership opens nothing: that would fence the next leader. `stop` marks it before taking slots.
        if leader.stopped.get() {
            return Err(unavailable("leadership ended"));
        }
        if self.state.lock().unwrap().fenced {
            return Err(fenced(
                &self.dataset,
                &self.name,
                "another writer owns this namespace".into(),
            ));
        }
        if let Some(source) = &*slot {
            return Ok(source.clone());
        }
        // Another namespace was taken: opening this one would fence the writer that replaced this leader.
        if leader.fenced.load(Ordering::SeqCst) {
            return Err(fenced(&self.dataset, &self.name, STALE.into()));
        }
        // Even an open that fails may have fenced the last handle.
        self.state.lock().unwrap().opened = Weak::new();
        let (source, progress, landed) = match self.reopen(writer).await {
            Ok(opened) => opened,
            Err(error) => {
                // This leader opens one handle at a time, so in a group of one only another writer can have fenced it.
                if matches!(error, StorageError::Fenced(_)) && !writer.grouped() {
                    leader.fence(writer, self, &mut self.state.lock().unwrap());
                }
                return Err(error);
            }
        };
        let (index, term) = progress
            .raft
            .map_or((0, 0), |position| (position.index, position.term));
        // Only committed entries are persisted. In a group, a store past what this leader applied, written in no newer
        // term, holds entries it has yet to apply (a deposed leader persisted them): wait. A group of one has no other
        // leader, so anything past it is another writer's. A newer term means a newer leader, and
        // a store within what this leader applied yet different is another writer's: this leadership is stale.
        let verdict = {
            let mut state = self.state.lock().unwrap();
            if index > applied && term <= leader.term && writer.grouped() {
                Some(false)
            } else if index > state.represented
                || progress.sequence > state.head
                // A persist of this leader that finished since `durable` was read trimmed its entries from the tail.
                || !landed.iter().all(|event| {
                    event.event.sequence <= state.durable
                        || state
                            .tail
                            .iter()
                            .any(|tailed| tailed.entry.as_ref() == Some(event))
                })
            {
                leader.fence(writer, self, &mut state);
                Some(true)
            } else {
                if progress.sequence > state.durable {
                    // A batch whose flush landed but reported failure.
                    state.durable = progress.sequence;
                    state.durable_index = index;
                }
                None
            }
        };
        if let Some(stale) = verdict {
            let _ = source.close().await;
            return Err(if stale {
                fenced(
                    &self.dataset,
                    &self.name,
                    format!("another writer persisted log index {index} past this leader's"),
                )
            } else {
                unavailable("the store is ahead of the applied log; retrying once it is applied")
            });
        }
        self.state.lock().unwrap().opened = Arc::downgrade(&source);
        *slot = Some(source.clone());
        Ok(source)
    }

    /// Opens the database and reads its position and the revisions past `durable`, which landed from a flush that reported
    /// failure or are another writer's.
    async fn reopen(
        &self,
        writer: &Writer,
    ) -> StorageResult<(Arc<Materialized>, Progress, Vec<Committed>)> {
        let source = Arc::new(
            Materialized::open(
                writer.persistence.factory.as_ref(),
                &self.dataset,
                &self.name,
            )
            .await?,
        );
        let read = async {
            let progress = source.progress().await?;
            let durable = self.state.lock().unwrap().durable;
            let landed = if progress.sequence > durable {
                source
                    .events_from(durable + 1, progress.sequence - durable)
                    .await?
            } else {
                Vec::new()
            };
            Ok((progress, landed))
        }
        .await;
        match read {
            Ok((progress, landed)) => Ok((source, progress, landed)),
            Err(error) => {
                let _ = source.close().await;
                Err(error)
            }
        }
    }

    /// SlateDB closes a database for good when one of its background tasks fails, which a single failed S3 request can
    /// cause. So a failed handle is dropped, and the next use reopens it, which fences the old handle.
    ///
    /// A fenced handle: in a group of one nothing else may write, so another writer opened the store and this one
    /// stops, whether or not it already dropped the handle. But once this leader opened another, that open fenced the
    /// operations still in flight on the earlier ones (seed 161, #85 / B-59). In a larger group a deposed leader that
    /// reopened fenced it, so it is dropped too, and reopening lets [`Self::source`] decide which of the two is stale.
    pub(super) async fn discard(
        &self,
        writer: &Writer,
        leader: &Leader,
        failed: &Arc<Materialized>,
        error: &StorageError,
    ) {
        let mut slot = self.source.lock().await;
        if matches!(error, StorageError::Fenced(_)) && !writer.grouped() {
            let mut state = self.state.lock().unwrap();
            if std::ptr::eq(state.opened.as_ptr(), Arc::as_ptr(failed)) {
                leader.fence(writer, self, &mut state);
            }
        }
        slot.take_if(|source| Arc::ptr_eq(source, failed));
    }
}
