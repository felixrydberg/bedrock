use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prost::Message as _;

use super::super::log::{MemoryLog, Watched};
use super::super::materialized::{Committed, Materialized, RetryRecord};
use super::super::quorum::Reply;
use super::super::{Event, Operation, pb, stream};
use super::Writer;
use super::namespace::{Namespace, State, Tailed};
use super::types::{Ack, CommitError, MAX_BACKOFF, STALE, fenced, unavailable};
use crate::storage::{StorageError, StorageResult};

/// One leadership: the state it rebuilt and everything it has applied since.
pub(super) struct Leader {
    pub(super) term: u64,
    pub(super) log: Arc<MemoryLog>,
    /// It applied an entry of its own term, so everything committed before is applied too.
    pub(super) ready: AtomicBool,
    /// Another writer holds one of its databases: this leadership is stale for its term. Set by [`Self::fence`].
    pub(super) fenced: Watched<bool>,
    pub(super) stopped: Watched<bool>,
    pub(super) applied: AtomicU64,
    pub(super) namespaces: Mutex<BTreeMap<(String, String), Arc<Namespace>>>,
    pub(super) tail_entries: AtomicUsize,
    pub(super) tail_bytes: AtomicUsize,
    /// The applied index when the last truncation started, 0 once its record applied. A record that never committed is
    /// retried a window later.
    pub(super) truncating: AtomicU64,
    /// A checkpoint pass is running; no second one starts meanwhile.
    pub(super) checkpointing: AtomicBool,
    /// Serializes opening databases: a second open would fence the first.
    pub(super) loading: tokio::sync::Mutex<()>,
    /// The truncation records this leadership applied, newest last; older checkpoints are released.
    pub(super) records: Mutex<VecDeque<pb::Truncation>>,
}

impl Leader {
    pub(super) fn new(term: u64, clock: fn() -> u64, event_retention_ms: u64) -> Self {
        Self {
            term,
            log: Arc::new(MemoryLog::with_retention(clock, event_retention_ms)),
            ready: AtomicBool::new(false),
            fenced: Watched::new(false),
            stopped: Watched::new(false),
            applied: AtomicU64::new(0),
            namespaces: Mutex::default(),
            tail_entries: AtomicUsize::new(0),
            tail_bytes: AtomicUsize::new(0),
            truncating: AtomicU64::new(0),
            checkpointing: AtomicBool::new(false),
            loading: tokio::sync::Mutex::new(()),
            records: Mutex::default(),
        }
    }

    pub(super) fn serves(&self) -> bool {
        self.ready.load(Ordering::SeqCst) && !self.fenced.get()
    }

    /// Another writer took the namespace's store: the leadership is stale, so all of it stops serving (#205). Only for a
    /// fence known to be another writer's, not one from this leader's own reopen ([`Namespace::discard`]).
    pub(super) fn fence(&self, writer: &Writer, ns: &Namespace, state: &mut State) {
        if std::mem::replace(&mut state.fenced, true) {
            return;
        }
        for (_, reply, _) in std::mem::take(&mut state.waiting) {
            let _ = reply.send(Err(CommitError::Fenced));
        }
        self.lost(writer, &ns.dataset, &ns.name);
    }

    /// The leadership half of [`Self::fence`], for a namespace that never finished loading.
    fn lost(&self, writer: &Writer, dataset: &str, namespace: &str) {
        if self.fenced.get() {
            return;
        }
        tracing::error!(dataset, namespace, "write leader fenced");
        self.fenced.update(|fenced| *fenced = true);
        writer.started.update(|v| *v += 1);
    }

    pub(super) async fn stop(&self) -> Option<StorageError> {
        if self.stopped.get() {
            return None;
        }
        self.stopped.update(|v| *v = true);
        let namespaces: Vec<_> = self.namespaces.lock().unwrap().values().cloned().collect();
        let mut failure = None;
        for ns in namespaces {
            ns.wake.notify_one();
            let waiting = std::mem::take(&mut ns.state.lock().unwrap().waiting);
            for (_, reply, _) in waiting {
                let _ = reply.send(Err(CommitError::Unavailable(
                    "leadership ended before persistence".into(),
                )));
            }
            if let Some(source) = ns.source.lock().await.take()
                && let Err(error) = source.close().await
                && !matches!(error, StorageError::Fenced(_))
            {
                failure.get_or_insert(error);
            }
        }
        failure
    }

    /// Opens a database unless the leadership is fenced, or is while the open is under way: it would take the store from
    /// the writer that replaced this one. Nothing recalls a request already sent, so an open can still win that race.
    // ponytail: SlateDB has no cancellable open, so one dropped late keeps its background tasks, as a failed one does.
    pub(super) async fn open(
        &self,
        writer: &Writer,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Arc<Materialized>> {
        tokio::select! {
            biased;
            _ = self.fenced.wait_until(|fenced| *fenced) => Err(fenced(dataset, namespace, STALE.into())),
            source = Materialized::open(writer.persistence.factory.as_ref(), dataset, namespace) => source.map(Arc::new),
        }
    }

    /// Opens a namespace's database and restores its durable state and retained events.
    pub(super) async fn load(
        self: &Arc<Self>,
        writer: &Arc<Writer>,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Arc<Namespace>> {
        let _loading = self.loading.lock().await;
        if let Some(ns) = self
            .namespaces
            .lock()
            .unwrap()
            .get(&(dataset.into(), namespace.into()))
        {
            return Ok(ns.clone());
        }
        let source = self.open(writer, dataset, namespace).await?;
        let restored = async {
            let progress = source.progress().await?;
            let events = source.events().await?;
            self.log
                .reset(dataset, namespace, progress.pruned_through)
                .map_err(|detail| unavailable(&detail))?;
            for entry in events {
                self.log
                    .append(entry.event)
                    .map_err(|detail| unavailable(&detail))?;
            }
            if self.log.head(dataset, namespace).get() != progress.sequence {
                return Err(unavailable("restored events do not reach the durable head"));
            }
            Ok(progress)
        }
        .await;
        let progress = match restored {
            Ok(progress) => progress,
            Err(error) => {
                let _ = source.close().await;
                return Err(error);
            }
        };
        let index = progress.raft.map_or(0, |position| position.index);
        let ns = Arc::new(Namespace {
            dataset: dataset.into(),
            name: namespace.into(),
            state: Mutex::new(State {
                head: progress.sequence,
                committed_at: progress.committed_at,
                retries: progress.retries.into(),
                represented: index,
                durable: progress.sequence,
                durable_index: index,
                opened: Arc::downgrade(&source),
                ..State::default()
            }),
            source: tokio::sync::Mutex::new(Some(source)),
            wake: tokio::sync::Notify::new(),
            flow: Mutex::default(),
            recovery: Mutex::default(),
            persisting: tokio::sync::Mutex::default(),
        });
        self.namespaces
            .lock()
            .unwrap()
            .insert((dataset.into(), namespace.into()), ns.clone());
        // `stop` marks the leadership before it lists the namespaces, so one inserted after that list closes here.
        if self.stopped.get() {
            if let Some(source) = ns.source.lock().await.take() {
                let _ = source.close().await;
            }
            return Err(unavailable("leadership ended"));
        }
        tokio::spawn(self.clone().persist_loop(writer.clone(), ns.clone()));
        Ok(ns)
    }

    /// The namespace, loaded on first use. A load failure is retried until it succeeds or the leadership ends: the
    /// entries after it cannot be applied without it.
    pub(super) async fn namespace(
        self: &Arc<Self>,
        writer: &Arc<Writer>,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Arc<Namespace>> {
        let mut backoff = Duration::from_millis(50);
        loop {
            match self.load(writer, dataset, namespace).await {
                Ok(ns) => return Ok(ns),
                // Role loss reaches the Raft status at once, while the apply queue is held here.
                Err(error)
                    if self.stopped.get() || self.fenced.get() || !writer.leads(self.term) =>
                {
                    return Err(error);
                }
                // Loads run one at a time, so in a group of one only another writer can have fenced this one.
                Err(error @ StorageError::Fenced(_)) if !writer.grouped() => {
                    self.lost(writer, dataset, namespace);
                    return Err(error);
                }
                Err(error) => {
                    tracing::warn!(%error, dataset, namespace, "loading a namespace for the write leader");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    /// Applies one committed entry, in log order (`Apply` in raft_writer.tla). It counts as applied only once handled,
    /// tail included, so a truncation never cuts past an entry still on its way to a tail.
    pub(super) async fn apply(
        self: &Arc<Self>,
        writer: &Arc<Writer>,
        entry: &raft::eraftpb::Entry,
        decoded: Option<pb::log_entry::Kind>,
        reply: Option<Reply>,
    ) {
        self.apply_entry(writer, entry, decoded, reply).await;
        self.applied.store(entry.index, Ordering::SeqCst);
        // Entries that leave no tail (conflicts on an empty namespace) never reach persistence's trigger.
        if self.tail_entries.load(Ordering::SeqCst) == 0 {
            self.maybe_truncate(writer);
        }
    }

    async fn apply_entry(
        self: &Arc<Self>,
        writer: &Arc<Writer>,
        entry: &raft::eraftpb::Entry,
        decoded: Option<pb::log_entry::Kind>,
        reply: Option<Reply>,
    ) {
        let answer = |reply: Option<Reply>, result: Result<u64, CommitError>| {
            if let Some(reply) = reply {
                let _ = reply.send(result);
            }
        };
        if entry.term == self.term {
            self.ready.store(true, Ordering::SeqCst);
        }
        // Membership changes belong to the Raft layer.
        if entry.data.is_empty() || entry.get_entry_type() != raft::eraftpb::EntryType::EntryNormal
        {
            return;
        }
        let kind = match decoded {
            Some(kind) => kind,
            None => match pb::LogEntry::decode(entry.data.as_ref()) {
                Ok(pb::LogEntry { kind: Some(kind) }) => kind,
                _ => {
                    // The Raft layer already validated it.
                    return answer(
                        reply,
                        Err(CommitError::Unavailable("undecodable log entry".into())),
                    );
                }
            },
        };
        let proposal = match kind {
            pb::log_entry::Kind::Truncation(cut) => {
                self.truncated(writer, cut);
                return;
            }
            pb::log_entry::Kind::Drain(_) => return,
            pb::log_entry::Kind::Write(proposal) => proposal,
        };
        let Ok(ns) = self
            .namespace(writer, &proposal.dataset, &proposal.namespace)
            .await
        else {
            return answer(
                reply,
                Err(CommitError::Unavailable("leadership ended".into())),
            );
        };
        let durable_mode = writer.settings.ack == Ack::Durable;
        let mut state = ns.state.lock().unwrap();
        if self.fenced.get() {
            // Another writer holds one of the databases: this leadership is stale. Checked under the state lock, so
            // the persist loop leaves no answer waiting when it stops.
            drop(state);
            return answer(reply, Err(CommitError::Fenced));
        }
        if entry.index <= state.represented {
            // The database already has it (replay after a restart or failover).
            drop(state);
            return answer(
                reply,
                Err(CommitError::Unavailable(
                    "replayed entry; retry with the idempotency key".into(),
                )),
            );
        }
        state.represented = entry.index;
        // Decided only from what the store keeps (the last revision's time and its retry records) and the entry itself,
        // so a rebuild after a flush of nothing but positions decides a replay the same way.
        let at = proposal.at.max(state.committed_at);
        let key = (!proposal.idempotency_key.is_empty()).then_some(proposal.idempotency_key);
        let mut changed = false;
        let (result, needs) = if let Some(retry) = key
            .as_ref()
            .and_then(|key| state.retries.get(key))
            .filter(|retry| retry.expires_at > at)
        {
            (Ok(retry.sequence), retry.sequence)
        } else if proposal
            .expected
            .is_some_and(|expected| expected != state.head)
        {
            (Err(CommitError::Conflict { head: state.head }), state.head)
        } else if let (Some(sequence), Some(expires)) = (
            state.head.checked_add(1),
            at.checked_add(proposal.retry_retention_ms),
        ) {
            let operation = if proposal.bulk {
                Operation::Bulk(
                    proposal
                        .changes
                        .into_iter()
                        .map(|c| (c.key, c.value))
                        .collect(),
                )
            } else {
                proposal.value.map_or(Operation::Delete, Operation::Set)
            };
            let event = Event {
                stream: stream(&proposal.dataset, 0),
                dataset: proposal.dataset,
                namespace: proposal.namespace,
                sequence,
                epoch: entry.term,
                committed_at: at,
                key: proposal.key,
                operation,
            };
            let bytes = event_encoded_len(&event);
            // As the store expires them: at each revision's commit time.
            state.retries.expire(at);
            if let Some(key) = &key {
                state.retries.insert(
                    key.clone(),
                    RetryRecord {
                        sequence,
                        expires_at: expires,
                    },
                );
            }
            state.head = sequence;
            state.committed_at = at;
            if !durable_mode {
                self.log
                    .append(event.clone())
                    .expect("applied events continue the leader's log");
            }
            state.tail.push_back(Tailed {
                index: entry.index,
                term: entry.term,
                entry: Some(Committed {
                    event,
                    retry_expires_at: if key.is_some() { expires } else { 0 },
                    retry_key: key,
                }),
                bytes,
            });
            self.tail_bytes.fetch_add(bytes, Ordering::SeqCst);
            changed = true;
            (Ok(sequence), sequence)
        } else {
            (
                Err(CommitError::Unavailable(
                    "namespace revision exhausted".into(),
                )),
                0,
            )
        };
        // A namespace with no revision has nothing a replay could decide differently.
        if changed || state.head > 0 {
            if !changed {
                state.tail.push_back(Tailed {
                    index: entry.index,
                    term: entry.term,
                    entry: None,
                    bytes: 0,
                });
            }
            self.tail_entries.fetch_add(1, Ordering::SeqCst);
            ns.wake.notify_one();
        }
        if durable_mode && needs > state.durable {
            if let Some(reply) = reply {
                state.waiting.push((needs, reply, result));
            }
            return;
        }
        drop(state);
        answer(reply, result);
    }
}

/// Exact protobuf encoded length of `pb::Event::from(event)` without cloning or allocating.
pub(super) fn event_encoded_len(event: &Event) -> usize {
    use prost::encoding::{encoded_len_varint, key_len};
    let len_delimited = |tag: u32, len: usize| key_len(tag) + encoded_len_varint(len as u64) + len;
    let opt_str = |tag: u32, s: &str| {
        if s.is_empty() {
            0
        } else {
            len_delimited(tag, s.len())
        }
    };
    let opt_u64 = |tag: u32, v: u64| {
        if v == 0 {
            0
        } else {
            key_len(tag) + encoded_len_varint(v)
        }
    };
    let mut total = opt_str(1, &event.dataset)
        + opt_str(2, &event.namespace)
        + opt_str(3, &event.stream)
        + opt_u64(4, event.sequence)
        + opt_u64(5, event.epoch)
        + opt_u64(6, event.committed_at)
        + if event.key.is_empty() {
            0
        } else {
            len_delimited(7, event.key.len())
        };
    match &event.operation {
        Operation::Set(value) => {
            total += len_delimited(8, value.len());
        }
        Operation::Delete => {}
        Operation::Bulk(changes) => {
            for (k, v) in changes {
                let clen = if k.is_empty() {
                    0
                } else {
                    len_delimited(1, k.len())
                } + v.as_ref().map_or(0, |val| len_delimited(2, val.len()));
                total += len_delimited(9, clen);
            }
        }
    }
    total
}
