//! Single-node ordered commits (#9 / B-09, #11 / B-11).
//! Each SlateDB batch atomically stores original events, resolved values, retry results
//! and progress. Only remote durability allows a response or subscription publication.
//! Future B-09b commits through Raft first and uses the same persistence operation.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use prometheus_client::{
    encoding::EncodeLabelSet,
    metrics::{counter::Counter, family::Family},
};
use tokio::sync::oneshot;

use super::log::MemoryLog;
use super::materialized::{
    Committed, Materialized, Persisted, Reader, Retention, Retries, RetryRecord, Snapshot, View,
    validate_scope,
};
use super::{Event, Operation, stream};
use crate::admin::Admin;
use crate::storage::namespace::NamespaceFactory;
use crate::storage::{ErrorContext, StorageError, StorageResult};

pub const EPOCH: u64 = 1;
/// A recovery lease lapses after this long without transfer progress.
const RECOVERY_LEASE: std::time::Duration = std::time::Duration::from_secs(60);
/// Renewal never extends a recovery lease past this age.
const RECOVERY_MAX: std::time::Duration = std::time::Duration::from_secs(600);
/// Maximum writes waiting for the next namespace batch.
pub const MAX_QUEUED: usize = 1024;
/// The largest bulk the writer commits: its changes' protobuf size, the same as a `Bulk` request body holding them. A committed event must fit one relay delivery frame
/// (4 MiB) with room to spare, or its stream stalls. `bedrock-api` caps bulks lower by configuration.
pub const MAX_BULK_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Write {
    pub dataset: String,
    pub namespace: String,
    /// Empty for an [`Operation::Bulk`], which commits all its keys as one revision.
    pub key: Vec<u8>,
    pub operation: Operation,
    /// Until fixed expiry, a retry returns its original sequence without applying again.
    pub idempotency_key: Option<String>,
    /// Commit only as the revision after this one: the write was planned from it, and anything newer invalidates the plan.
    pub expected: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitError {
    Invalid(String),
    Busy,
    /// The namespace moved past [`Write::expected`] to `head`; nothing was written. A caller that planned from a
    /// lagging replica re-reads at `head` and plans again (#56 / B-25).
    Conflict {
        head: u64,
    },
    Fenced,
    /// Persistence may have completed; retry with the same idempotency key.
    Unavailable(String),
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => write!(f, "invalid write: {reason}"),
            Self::Busy => f.write_str("too many writes waiting in this namespace"),
            Self::Conflict { head } => {
                write!(
                    f,
                    "the namespace moved past the expected revision to {head}"
                )
            }
            Self::Fenced => f.write_str("another writer owns this namespace"),
            Self::Unavailable(detail) => write!(f, "commit outcome unknown: {detail}"),
        }
    }
}
impl std::error::Error for CommitError {}

pub struct Persistence {
    pub factory: Arc<dyn NamespaceFactory>,
    pub retention: Retention,
    pub metrics: PersistenceMetrics,
}

#[derive(Clone, Default)]
pub struct PersistenceMetrics {
    runs: Family<PersistenceLabel, Counter>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PersistenceLabel {
    dataset: String,
    outcome: String,
}

impl PersistenceMetrics {
    pub fn new(admin: &Admin) -> Self {
        let metrics = Self::default();
        admin.register(
            "retention_runs",
            "Event-triggered namespace expiry cleanup runs by outcome",
            metrics.runs.clone(),
        );
        metrics
    }
    fn record(&self, dataset: &str, failed: bool) {
        self.runs
            .get_or_create(&PersistenceLabel {
                dataset: dataset.into(),
                outcome: if failed { "failed" } else { "cleaned" }.into(),
            })
            .inc();
    }
}

pub struct Writer {
    clock: fn() -> u64,
    log: Arc<MemoryLog>,
    namespaces: Mutex<BTreeMap<(String, String), Arc<Namespace>>>,
    persistence: Persistence,
    slots: tokio::sync::Semaphore,
    closed: AtomicBool,
}

#[derive(Default)]
struct Namespace {
    queue: Mutex<Vec<Queued>>,
    state: tokio::sync::Mutex<State>,
    flow: Mutex<CleanupFlow>,
}

#[derive(Default)]
struct CleanupFlow {
    running: bool,
    requested: u64,
}

struct Queued {
    write: Write,
    done: oneshot::Sender<Result<u64, CommitError>>,
}

#[derive(Default)]
struct State {
    source: Option<Arc<Materialized>>,
    head: u64,
    committed_at: u64,
    retries: Retries,
    unresolved: Option<Vec<Committed>>,
    fenced: bool,
    /// This writer opened the namespace once, so a discarded handle may be reopened by a freshness ask.
    held: bool,
    recovery: Vec<std::sync::Weak<RecoveryLease>>,
}

/// Keeps the committed tail after a coherent view available while it is transferred.
pub struct RecoveryLease {
    dataset: String,
    namespace: String,
    boundary: u64,
    expires: Mutex<tokio::time::Instant>,
    deadline: tokio::time::Instant,
}

impl RecoveryLease {
    pub fn valid(&self) -> bool {
        crate::monotonic_now() < *self.expires.lock().unwrap()
    }

    /// Transfer progress extends a still-valid lease, never past its absolute deadline.
    pub fn renew(&self) {
        let now = crate::monotonic_now();
        let mut expires = self.expires.lock().unwrap();
        if now < *expires {
            *expires = (now + RECOVERY_LEASE).min(self.deadline);
        }
    }
}

fn unavailable(detail: &str) -> StorageError {
    StorageError::Unavailable(ErrorContext {
        engine: "writer",
        instance: "api".into(),
        file: None,
        partition: None,
        detail: detail.into(),
    })
}

impl Writer {
    pub fn log(&self) -> Arc<MemoryLog> {
        self.log.clone()
    }

    /// Returns a freshness head only while this writer still owns the namespace in storage (#140 / B-57b). Ownership is
    /// checked by a read through the open handle, never by reopening, which would take the store back from its owner.
    /// A namespace this writer has not held, or one busy committing, proves nothing this time. A failed handle is
    /// discarded and reopened by the next ask, as the commit path does, and that reopen fences this writer if another
    /// one committed meanwhile.
    pub(crate) async fn fresh_head(&self, dataset: &str, namespace: &str) -> Option<u64> {
        if self.closed.load(Ordering::SeqCst) {
            return None;
        }
        let ns = self.namespace(dataset, namespace);
        let mut state = ns.state.try_lock().ok()?;
        if state.fenced || state.unresolved.is_some() {
            return None;
        }
        let source = match state.source.clone() {
            Some(source) => source,
            // Reopened sources were just read, which checks ownership.
            None if state.held => {
                // A writable open takes the store from whoever holds it, so look read-only first: a head past this
                // writer's own means another writer committed, and this one fences itself without displacing it. A
                // commit landing between this look and the open is still caught by the reopen, after displacing.
                if let Some(reader) =
                    Reader::open(self.persistence.factory.as_ref(), dataset, namespace)
                        .await
                        .ok()?
                {
                    let position = reader.position().await;
                    let _ = reader.close().await;
                    if position.ok()?.sequence > state.head {
                        state.fenced = true;
                        return None;
                    }
                }
                self.source(&mut state, dataset, namespace).await.ok()?;
                return Some(self.log.head(dataset, namespace).get());
            }
            None => return None,
        };
        if let Err(error) = source.owned().await {
            Self::discard(&mut state, &error);
            return None;
        }
        Some(self.log.head(dataset, namespace).get())
    }

    pub async fn open(clock: fn() -> u64, config: Persistence) -> StorageResult<Arc<Self>> {
        config.retention.validate()?;
        let log = Arc::new(MemoryLog::with_retention(
            clock,
            config.retention.event_retention_ms,
        ));
        let writer = Arc::new(Self {
            clock,
            log,
            namespaces: Mutex::default(),
            persistence: config,
            slots: tokio::sync::Semaphore::new(4),
            closed: AtomicBool::new(false),
        });
        let result = async {
            for (dataset, namespace) in writer.persistence.factory.namespaces().await? {
                validate_scope(&dataset, &namespace)?;
                let ns = writer.namespace(&dataset, &namespace);
                let mut state = ns.state.lock().await;
                writer.source(&mut state, &dataset, &namespace).await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            let _ = writer.close().await;
            return Err(error);
        }
        Ok(writer)
    }

    async fn source(
        &self,
        state: &mut State,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Arc<Materialized>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(unavailable("writer closed"));
        }
        // Opening the store again would take it back from the writer that fenced this one.
        if state.fenced {
            return Err(StorageError::Fenced(ErrorContext {
                engine: "writer",
                instance: format!("{dataset}/{namespace}"),
                file: None,
                partition: None,
                detail: "another writer owns this namespace".into(),
            }));
        }
        if let Some(source) = &state.source {
            return Ok(source.clone());
        }
        let source = Arc::new(
            Materialized::open(self.persistence.factory.as_ref(), dataset, namespace).await?,
        );
        let restored = async {
            let progress = source.progress().await?;
            if progress.raft.is_some() {
                return Err(unavailable(
                    "Raft-backed namespace requires the Raft writer",
                ));
            }
            // A reopen after `discard` keeps the log, which holds what was durable. It gains what became durable since,
            // such as a batch whose flush landed but reported failure, and may lack nothing.
            let head = self.log.head(dataset, namespace).get();
            if progress.sequence < head {
                return Err(StorageError::Corruption(ErrorContext {
                    engine: "writer",
                    instance: format!("{dataset}/{namespace}"),
                    file: None,
                    partition: None,
                    detail: format!(
                        "reopened store is at {} behind durable head {head}",
                        progress.sequence
                    ),
                }));
            }
            let entries = source.events().await?;
            // Durable events past the log are this writer's unresolved batch, or none. Anything else another writer
            // committed while this one was away (the stale publisher): it fences itself rather than retry its batch on
            // top of them. A namespace this writer never held has no log to compare; one it held empty compares with none.
            // Every revision past its head must still be retained: one already pruned was not its own.
            if state.held || head > 0 || state.unresolved.is_some() {
                let tail: Vec<_> = entries
                    .iter()
                    .filter(|entry| entry.event.sequence > head)
                    .collect();
                let unresolved = state.unresolved.as_deref().unwrap_or_default();
                if progress.sequence > head
                    && (tail.len() as u64 != progress.sequence - head
                        || !tail.iter().copied().eq(unresolved))
                {
                    return Err(StorageError::Fenced(ErrorContext {
                        engine: "writer",
                        instance: format!("{dataset}/{namespace}"),
                        file: None,
                        partition: None,
                        detail: format!(
                            "another writer committed through {} past this writer's {head}",
                            progress.sequence
                        ),
                    }));
                }
            }
            if head == 0 {
                self.log
                    .reset(dataset, namespace, progress.pruned_through)
                    .map_err(|detail| unavailable(&detail))?;
            }
            for entry in entries
                .into_iter()
                .filter(|entry| entry.event.sequence > head)
            {
                self.log
                    .append(entry.event)
                    .map_err(|detail| unavailable(&detail))?;
            }
            if self.log.head(dataset, namespace).get() != progress.sequence {
                return Err(unavailable("restored events do not reach the durable head"));
            }
            state.head = progress.sequence;
            state.committed_at = progress.committed_at;
            state.retries = progress.retries.into();
            Ok(())
        }
        .await;
        if let Err(error) = restored {
            if matches!(error, StorageError::Fenced(_)) {
                state.fenced = true;
                state.unresolved = None;
            }
            let _ = source.close().await;
            return Err(error);
        }
        state.source = Some(source.clone());
        state.held = true;
        Ok(source)
    }

    /// SlateDB closes a database for good when one of its background tasks fails, which a single failed S3 request can
    /// cause. So a failed handle is dropped, and the next use reopens the namespace from the store, as a restart would,
    /// which fences the old handle. Closing it instead could flush the failed batch. A fenced one stays fenced: another
    /// writer owns the namespace.
    fn discard(state: &mut State, error: &StorageError) {
        if matches!(error, StorageError::Fenced(_)) {
            state.fenced = true;
        } else {
            state.source = None;
        }
    }

    /// A coherent view, discarding the handle if it fails.
    async fn read_view(
        &self,
        state: &mut State,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<View> {
        let view = self.source(state, dataset, namespace).await?.view().await;
        if let Err(error) = &view {
            Self::discard(state, error);
        }
        view
    }

    /// Owns a complete coherent view before releasing the namespace gate.
    pub async fn bootstrap(&self, dataset: &str, namespace: &str) -> StorageResult<View> {
        validate_scope(dataset, namespace)?;
        let ns = self.namespace(dataset, namespace);
        let mut state = ns.state.lock().await;
        self.settle(&mut state, dataset, namespace).await?;
        self.read_view(&mut state, dataset, namespace).await
    }

    /// Settles a failed flush before a read that needs a coherent view. Waiting for a later commit could wait forever: a
    /// membership publisher writes only once its own bootstrap succeeded.
    async fn settle(&self, state: &mut State, dataset: &str, namespace: &str) -> StorageResult<()> {
        if state.fenced {
            return Err(unavailable("another writer owns this namespace"));
        }
        self.source(state, dataset, namespace).await?;
        if let Some(entries) = state.unresolved.take() {
            self.persist(state, entries)
                .await
                .map_err(|error| unavailable(&error.to_string()))?;
        }
        Ok(())
    }

    pub async fn begin_recovery(
        &self,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<(Snapshot, Arc<RecoveryLease>)> {
        validate_scope(dataset, namespace)?;
        let ns = self.namespace(dataset, namespace);
        let mut state = ns.state.lock().await;
        self.settle(&mut state, dataset, namespace).await?;
        state
            .recovery
            .retain(|lease| lease.upgrade().is_some_and(|l| l.valid()));
        if state.recovery.len() >= 4 {
            return Err(unavailable("namespace recovery capacity exhausted"));
        }
        let source = self.source(&mut state, dataset, namespace).await?;
        // File protection outlasts bounded capture plus the absolute tail lease.
        let view = tokio::time::timeout(
            RECOVERY_LEASE,
            source.snapshot(RECOVERY_MAX + 2 * RECOVERY_LEASE),
        )
        .await
        .map_err(|_| unavailable("snapshot capture timed out"))
        .and_then(|view| view);
        if let Err(error) = &view {
            Self::discard(&mut state, error);
        }
        let view = view?;
        let now = crate::monotonic_now();
        let lease = Arc::new(RecoveryLease {
            dataset: dataset.into(),
            namespace: namespace.into(),
            boundary: view.sequence,
            expires: Mutex::new(now + RECOVERY_LEASE),
            deadline: now + RECOVERY_MAX,
        });
        state.recovery.push(Arc::downgrade(&lease));
        Ok((view, lease))
    }

    pub async fn recovery_events(
        &self,
        dataset: &str,
        namespace: &str,
        from: u64,
        lease: &RecoveryLease,
    ) -> StorageResult<Vec<Event>> {
        if !lease.valid()
            || from <= lease.boundary
            || lease.dataset != dataset
            || lease.namespace != namespace
        {
            return Err(unavailable(
                "recovery lease expired or invalid scope/cursor",
            ));
        }
        let (source, durable) = {
            let ns = self.namespace(dataset, namespace);
            let mut state = ns.state.lock().await;
            let source = self.source(&mut state, dataset, namespace).await?;
            (source, state.head)
        };
        // The namespace gate is released so commits continue during the bounded read. The store can also hold batches
        // whose flush has not succeeded, and a crash may yet erase those, so nothing past the durable head goes out.
        Ok(source
            .events_from(from, 256)
            .await?
            .into_iter()
            .map(|entry| entry.event)
            .take_while(|event| event.sequence <= durable)
            .collect())
    }

    /// Cleanup is the only post-response flow. It never decides commit success.
    pub async fn cleanup(&self, dataset: &str, namespace: &str) -> StorageResult<()> {
        validate_scope(dataset, namespace)?;
        let ns = self.namespace(dataset, namespace);
        let mut state = ns.state.lock().await;
        if state.fenced || state.unresolved.is_some() {
            return Ok(());
        }
        let source = self.source(&mut state, dataset, namespace).await?;
        let _slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| unavailable("persistence closed"))?;
        let now = (self.clock)().max(state.committed_at);
        state
            .recovery
            .retain(|lease| lease.upgrade().is_some_and(|l| l.valid()));
        let through = state
            .recovery
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .map(|lease| lease.boundary)
            .min()
            .unwrap_or(u64::MAX);
        let removed = match source
            .cleanup_through(now, &self.persistence.retention, through)
            .await
        {
            Ok(removed) => removed,
            Err(error) => {
                Self::discard(&mut state, &error);
                return Err(error);
            }
        };
        assert!(
            removed <= through,
            "cleanup removed through {removed}, past recovery boundary {through}"
        );
        self.log
            .prune(dataset, namespace, removed)
            .map_err(|detail| unavailable(&detail))?;
        state.retries.expire(now);
        Ok(())
    }

    pub async fn close(&self) -> StorageResult<()> {
        self.closed.store(true, Ordering::SeqCst);
        let namespaces: Vec<_> = self.namespaces.lock().unwrap().values().cloned().collect();
        let mut failure = None;
        for ns in namespaces {
            let mut state = ns.state.lock().await;
            if let Some(source) = state.source.take()
                && let Err(error) = source.close().await
            {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub async fn commit(self: &Arc<Self>, write: Write) -> Result<u64, CommitError> {
        validate(&write)?;
        if self.closed.load(Ordering::SeqCst) {
            return Err(CommitError::Unavailable("writer closed".into()));
        }
        let ns = self.namespace(&write.dataset, &write.namespace);
        let (done, committed) = oneshot::channel();
        {
            let mut queue = ns.queue.lock().unwrap();
            if queue.len() >= MAX_QUEUED {
                return Err(CommitError::Busy);
            }
            queue.push(Queued { write, done });
        }
        // Caller cancellation cannot interrupt persistence between buffering and durability.
        tokio::spawn(self.clone().drain(ns));
        committed
            .await
            .unwrap_or_else(|_| Err(CommitError::Unavailable("writer stopped".into())))
    }

    fn namespace(&self, dataset: &str, namespace: &str) -> Arc<Namespace> {
        self.namespaces
            .lock()
            .unwrap()
            .entry((dataset.into(), namespace.into()))
            .or_default()
            .clone()
    }

    async fn drain(self: Arc<Self>, ns: Arc<Namespace>) {
        let mut state = ns.state.lock().await;
        let queued = std::mem::take(&mut *ns.queue.lock().unwrap());
        if queued.is_empty() {
            return;
        }
        let dataset = queued[0].write.dataset.clone();
        let name = queued[0].write.namespace.clone();
        let setup = if state.fenced {
            Err(CommitError::Fenced)
        } else {
            self.source(&mut state, &dataset, &name)
                .await
                .map(|_| ())
                .map_err(commit_error)
        };
        if let Err(error) = setup {
            for item in queued {
                let _ = item.done.send(Err(error.clone()));
            }
            return;
        }
        if let Some(entries) = state.unresolved.take()
            && let Err(error) = self.persist(&mut state, entries).await
        {
            for item in queued {
                let _ = item.done.send(Err(error.clone()));
            }
            return;
        }
        let committed_at = (self.clock)().max(state.committed_at);
        let Some(retry_expires_at) =
            committed_at.checked_add(self.persistence.retention.retry_retention_ms)
        else {
            for item in queued {
                let _ = item.done.send(Err(CommitError::Unavailable(
                    "retry expiry exceeds timestamp range".into(),
                )));
            }
            return;
        };
        state.retries.expire(committed_at);
        let mut entries = Vec::new();
        let mut in_batch = BTreeMap::new();
        let mut waiting = Vec::new();
        // Answered after persistence: `head` may count this batch's earlier writes, which a failed flush leaves unpublished.
        let mut conflicts = Vec::new();
        for Queued { write, done } in queued {
            let key = write.idempotency_key;
            if let Some(sequence) = key
                .as_ref()
                .and_then(|key| state.retries.get(key))
                .map(|retry| retry.sequence)
            {
                let _ = done.send(Ok(sequence));
                continue;
            }
            if let Some(&sequence) = key.as_ref().and_then(|key| in_batch.get(key)) {
                waiting.push((done, sequence));
                continue;
            }
            let head = state.head + entries.len() as u64;
            if write.expected.is_some_and(|expected| expected != head) {
                conflicts.push((done, head));
                continue;
            }
            let Some(sequence) = state
                .head
                .checked_add(entries.len() as u64)
                .and_then(|n| n.checked_add(1))
            else {
                let _ = done.send(Err(CommitError::Unavailable(
                    "namespace revision exhausted".into(),
                )));
                continue;
            };
            if let Some(key) = &key {
                in_batch.insert(key.clone(), sequence);
            }
            entries.push(Committed {
                event: Event {
                    stream: stream(&write.dataset, 0),
                    dataset: write.dataset,
                    namespace: write.namespace,
                    sequence,
                    epoch: EPOCH,
                    committed_at,
                    key: write.key,
                    operation: write.operation,
                },
                retry_expires_at: if key.is_some() { retry_expires_at } else { 0 },
                retry_key: key,
            });
            waiting.push((done, sequence));
        }
        let result = if entries.is_empty() {
            Ok(())
        } else {
            self.persist(&mut state, entries).await
        };
        drop(state);
        for (done, sequence) in waiting {
            let _ = done.send(result.clone().map(|()| sequence));
        }
        for (done, head) in conflicts {
            let _ = done.send(result.clone().and(Err(CommitError::Conflict { head })));
        }
        if result.is_ok() {
            self.schedule_cleanup(ns, dataset, name);
        }
    }

    async fn persist(&self, state: &mut State, entries: Vec<Committed>) -> Result<(), CommitError> {
        let _slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| CommitError::Unavailable("persistence closed".into()))?;
        let source = state
            .source
            .as_ref()
            .expect("source opened before persistence");
        match source.persist(&entries, None).await {
            Ok(Persisted {
                sequence,
                committed_at,
                ..
            }) => {
                assert!(sequence >= state.head, "the namespace head moved backwards");
                let last = entries.last().map(|entry| entry.event.clone());
                for entry in entries {
                    if entry.event.sequence > state.head {
                        if let Some(key) = entry.retry_key {
                            let retry = RetryRecord {
                                sequence: entry.event.sequence,
                                expires_at: entry.retry_expires_at,
                            };
                            state.retries.insert(key, retry);
                        }
                        self.log
                            .append(entry.event)
                            .expect("batch continues durable log");
                    }
                }
                if let Some(last) = last {
                    assert_eq!(sequence, last.sequence, "persisted a different head");
                    let log = self.log.head(&last.dataset, &last.namespace).get();
                    assert_eq!(log, sequence, "the log and the durable head disagree");
                }
                state.head = sequence;
                state.committed_at = committed_at;
                Ok(())
            }
            Err(error) => {
                if !matches!(error, StorageError::Fenced(_)) {
                    state.unresolved = Some(entries);
                }
                Self::discard(state, &error);
                Err(commit_error(error))
            }
        }
    }

    fn schedule_cleanup(self: &Arc<Self>, ns: Arc<Namespace>, dataset: String, name: String) {
        {
            let mut flow = ns.flow.lock().unwrap();
            flow.requested = flow.requested.saturating_add(1);
            if flow.running {
                return;
            }
            flow.running = true;
        }
        let writer = self.clone();
        tokio::spawn(async move {
            loop {
                let requested = ns.flow.lock().unwrap().requested;
                let result = writer.cleanup(&dataset, &name).await;
                writer.persistence.metrics.record(&dataset, result.is_err());
                let mut flow = ns.flow.lock().unwrap();
                if flow.requested <= requested {
                    flow.running = false;
                    return;
                }
            }
        });
    }
}

fn commit_error(error: StorageError) -> CommitError {
    match error {
        StorageError::Fenced(_) => CommitError::Fenced,
        error => CommitError::Unavailable(error.to_string()),
    }
}

/// One change's size inside a protobuf `Bulk` or `Event`, framing included.
pub(crate) fn encoded_change_len(key: &[u8], value: Option<&[u8]>) -> usize {
    let field = |len: usize| 1 + prost::length_delimiter_len(len) + len;
    let change = field(key.len()) + value.map_or(0, |value| field(value.len()));
    field(change)
}

fn validate(write: &Write) -> Result<(), CommitError> {
    validate_scope(&write.dataset, &write.namespace)
        .map_err(|error| CommitError::Invalid(error.to_string()))?;
    let Operation::Bulk(changes) = &write.operation else {
        if write.key.is_empty() {
            return Err(CommitError::Invalid("key must not be empty".into()));
        }
        return Ok(());
    };
    if !write.key.is_empty() || changes.is_empty() {
        return Err(CommitError::Invalid(
            "a bulk has no key of its own and at least one change".into(),
        ));
    }
    let mut keys = std::collections::BTreeSet::new();
    let mut bytes = 0usize;
    for (key, value) in changes {
        if key.is_empty() || !keys.insert(key.as_slice()) {
            return Err(CommitError::Invalid(
                "bulk keys must be non-empty and distinct".into(),
            ));
        }
        bytes += encoded_change_len(key, value.as_deref());
    }
    if bytes > MAX_BULK_BYTES {
        return Err(CommitError::Invalid(format!(
            "bulk of {bytes} bytes exceeds {MAX_BULK_BYTES}"
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/replication/materialized_writer.rs"]
mod materialized_tests;
#[cfg(test)]
#[path = "../../tests/unit/replication/writer.rs"]
mod tests;
