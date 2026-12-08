//! Ordered commits through the write API's Raft group (#9 / B-09, #11 / B-11, #75 / B-09b,
//! `docs/spec/raft_writer.tla`).
//!
//! A write is proposed to the [`quorum`] log and commits once a majority has fsynced it. Only the leader applies: it
//! assigns the namespace revision, answers retries from the durable retry records plus the retained tail, and persists
//! batches through [`Materialized::persist`] with the Raft position they represent. In [`Ack::Quorum`] the leader
//! answers and publishes to relays once it has applied the write; in [`Ack::Durable`] once the batch holding it is
//! remote-durable. A one-voter group in durable mode is the standalone writer.
//!
//! A newly elected leader opens every namespace database, which fences the previous leader's handles, and replays the
//! log after the truncation cutoff, skipping what each database already represents. Committed, applied, durable and
//! visible positions stay separate: see [`Writer::positions`]. The log is truncated only through a cutoff that a
//! verified native checkpoint of every namespace touched since the last cutoff covers.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prost::Message as _;
use serde::Deserialize;
use tokio::sync::{mpsc, oneshot};

use super::log::{MemoryLog, Watched};
use super::materialized::{
    Committed, Materialized, Persisted, RaftPosition, Reader, Retention, Retries, RetryRecord,
    Snapshot, View, checkpoint_position, represented, validate_scope,
};
use super::quorum::{self, Command, Event as RaftEvent, Reply};
use super::raft::{Input, Machine, Store};
use super::{Event, Operation, pb, stream};
use crate::admin::Admin;
use crate::storage::namespace::NamespaceFactory;
use crate::storage::{ErrorContext, StorageEngine, StorageError, StorageResult};
use crate::transport::Peers;

/// A recovery lease lapses after this long without transfer progress.
const RECOVERY_LEASE: Duration = Duration::from_secs(60);
/// Renewal never extends a recovery lease past this age.
const RECOVERY_MAX: Duration = Duration::from_secs(600);
/// The largest bulk the writer commits: its changes' protobuf size, the same as a `Bulk` request body holding them. A committed event must fit one relay delivery frame
/// (4 MiB) with room to spare, or its stream stalls. `bedrock-api` caps bulks lower by configuration.
pub const MAX_BULK_BYTES: usize = 2 * 1024 * 1024;
/// The longest wait between failed persistence attempts of a namespace.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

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
    /// The retained tail is full, or the log refused more uncommitted entries.
    Busy,
    /// The namespace moved past [`Write::expected`] to `head`; nothing was written. A caller that planned from a
    /// lagging replica re-reads at `head` and plans again (#56 / B-25).
    Conflict {
        head: u64,
    },
    Fenced,
    /// This voter does not lead; [`Writer::leader`] names who does, when known.
    NotLeader,
    /// The write may still commit; retry with the same idempotency key.
    Unavailable(String),
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => write!(f, "invalid write: {reason}"),
            Self::Busy => f.write_str("too many writes waiting for persistence"),
            Self::Conflict { head } => {
                write!(
                    f,
                    "the namespace moved past the expected revision to {head}"
                )
            }
            Self::Fenced => f.write_str("another writer owns this namespace"),
            Self::NotLeader => f.write_str("this write API voter is not the leader"),
            Self::Unavailable(detail) => write!(f, "commit outcome unknown: {detail}"),
        }
    }
}
impl std::error::Error for CommitError {}

/// When a write is acknowledged and published to relays.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Ack {
    /// Once a majority has fsynced it and the leader applied it. Losing a majority at once can lose what SlateDB had
    /// not made durable yet.
    Quorum,
    /// Once its namespace database is also remote-durable.
    #[default]
    Durable,
}

/// The Raft group's tunables (`[raft]` in `bedrock-api`'s config).
#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub ack: Ack,
    /// Writes are refused with 429 while this many applied entries wait for persistence.
    pub max_tail_entries: usize,
    /// ... or while their events take this many bytes.
    pub max_tail_bytes: usize,
    /// The largest batch one persistence writes.
    pub batch_bytes: usize,
    /// In quorum mode, how long a namespace gathers entries before persisting them.
    pub persist_interval_ms: u64,
    /// Once this many entries wait, every namespace persists at once.
    pub flush_entries: usize,
    /// The log is truncated once this many entries follow the last cutoff.
    pub truncate_entries: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            ack: Ack::Durable,
            max_tail_entries: 65_536,
            max_tail_bytes: 256 * 1024 * 1024,
            batch_bytes: 1024 * 1024,
            persist_interval_ms: 100,
            flush_entries: 10_000,
            truncate_entries: 10_000,
        }
    }
}

impl Settings {
    pub fn validate(&self) -> Result<(), String> {
        if self.max_tail_entries == 0
            || self.max_tail_bytes == 0
            || self.batch_bytes == 0
            || self.flush_entries == 0
            || self.truncate_entries == 0
        {
            return Err("raft limits must be positive".into());
        }
        Ok(())
    }
}

pub struct Persistence {
    pub factory: Arc<dyn NamespaceFactory>,
    pub retention: Retention,
    pub metrics: PersistenceMetrics,
}

/// The Raft group this writer votes in.
pub struct Group {
    /// This voter's 1-based position in `voters`.
    pub id: u64,
    /// Every voter's replication address, in voter-ID order. Fixed: changing it is B-67.
    pub voters: Vec<String>,
    /// Where each voter takes writes, for leader hints; empty when unknown.
    pub writes: Vec<String>,
    /// The local fsynced log.
    pub engine: Arc<dyn StorageEngine>,
    /// Raft traffic to the other voters; `None` for a single voter.
    pub peers: Option<Arc<Peers>>,
    /// This is the group's first start, so an empty log may be created. A voter of a larger group refuses to create one
    /// otherwise: a replaced disk would vote again in terms it already voted in.
    pub bootstrap: bool,
    pub settings: Settings,
}

#[derive(Clone, Default)]
pub struct PersistenceMetrics {
    runs: Family<PersistenceLabel, Counter>,
    commit: Option<Histogram>,
    recovery: Option<Histogram>,
    leaderships: Counter,
    tail_entries: Gauge,
    tail_bytes: Gauge,
    persistence_lag: Gauge,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PersistenceLabel {
    dataset: String,
    outcome: String,
}

impl PersistenceMetrics {
    pub fn new(admin: &Admin) -> Self {
        let commit = Histogram::new(exponential_buckets(0.0005, 2.0, 16));
        let recovery = Histogram::new(exponential_buckets(0.01, 2.0, 14));
        let metrics = Self {
            commit: Some(commit.clone()),
            recovery: Some(recovery.clone()),
            ..Self::default()
        };
        admin.register(
            "retention_runs",
            "Event-triggered namespace expiry cleanup runs by outcome",
            metrics.runs.clone(),
        );
        admin.register(
            "writer_commit_seconds",
            "From proposal to the leader's answer: quorum commit, apply and, in durable mode, persistence",
            commit,
        );
        admin.register(
            "writer_recovery_seconds",
            "A new leader's rebuild from the namespace databases and the log before it takes writes",
            recovery,
        );
        admin.register(
            "writer_leaderships",
            "Times this voter became the write leader",
            metrics.leaderships.clone(),
        );
        admin.register(
            "writer_tail_entries",
            "Applied entries waiting for persistence (the retained tail)",
            metrics.tail_entries.clone(),
        );
        admin.register(
            "writer_tail_bytes",
            "Event bytes of the retained tail",
            metrics.tail_bytes.clone(),
        );
        admin.register(
            "writer_persistence_lag_entries",
            "Log entries between the leader's applied index and the oldest unpersisted one",
            metrics.persistence_lag.clone(),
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

fn fenced(dataset: &str, namespace: &str, detail: String) -> StorageError {
    StorageError::Fenced(ErrorContext {
        engine: "writer",
        instance: format!("{dataset}/{namespace}"),
        file: None,
        partition: None,
        detail,
    })
}

/// How far each position has reached (introspection; the metrics carry only totals).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Positions {
    /// The Raft commit index this voter knows.
    pub committed: u64,
    /// The last log index the leader applied; 0 on a follower.
    pub applied: u64,
    /// The truncation cutoff: every entry through it is in a verified checkpoint.
    pub truncated: u64,
    /// Applied entries waiting for persistence.
    pub tail: usize,
}

/// One namespace's position on the leader: `head` is applied (and visible in quorum mode), `durable` persisted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespacePosition {
    pub dataset: String,
    pub namespace: String,
    pub head: u64,
    pub durable: u64,
    pub tail: usize,
}

pub struct Writer {
    clock: fn() -> u64,
    persistence: Persistence,
    settings: Settings,
    writes: Vec<String>,
    input: mpsc::Sender<Input<Command>>,
    store: Store<quorum::Log>,
    status: Arc<RwLock<quorum::Leadership>>,
    leader: RwLock<Option<Arc<Leader>>>,
    /// Served while this voter does not lead, so readers see nothing rather than a stale leadership's log.
    idle: Arc<MemoryLog>,
    /// Why the last leadership could not start, until one does.
    failed: Mutex<Option<StorageError>>,
    started: Watched<u64>,
    service: quorum::Service,
    closed: AtomicBool,
    slots: tokio::sync::Semaphore,
    /// One permit per write from admission to its answer, so committed writes still queued for the applier count too.
    admitted: tokio::sync::Semaphore,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// One leadership: the state it rebuilt and everything it has applied since.
struct Leader {
    term: u64,
    log: Arc<MemoryLog>,
    /// It applied an entry of its own term, so everything committed before is applied too.
    ready: AtomicBool,
    /// Another writer holds one of its databases: this leadership is stale.
    fenced: AtomicBool,
    stopped: Watched<bool>,
    applied: AtomicU64,
    namespaces: Mutex<BTreeMap<(String, String), Arc<Namespace>>>,
    tail_entries: AtomicUsize,
    tail_bytes: AtomicUsize,
    /// The applied index when the last truncation started, 0 once its record applied. A record that never committed is
    /// retried a window later.
    truncating: AtomicU64,
    /// A checkpoint pass is running; no second one starts meanwhile.
    checkpointing: AtomicBool,
    /// Serializes opening databases: a second open would fence the first.
    loading: tokio::sync::Mutex<()>,
    /// The truncation records this leadership applied, newest last; older checkpoints are released.
    records: Mutex<VecDeque<pb::Truncation>>,
}

struct Namespace {
    dataset: String,
    name: String,
    state: Mutex<State>,
    source: tokio::sync::Mutex<Option<Arc<Materialized>>>,
    wake: tokio::sync::Notify,
    flow: Mutex<CleanupFlow>,
    recovery: Mutex<Vec<Weak<RecoveryLease>>>,
    /// One persistence at a time, so completions arrive in order.
    persisting: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct CleanupFlow {
    running: bool,
    requested: u64,
}

#[derive(Default)]
struct State {
    head: u64,
    committed_at: u64,
    retries: Retries,
    /// The last log index the applied state includes; replay skips entries at or below it.
    represented: u64,
    /// The persisted revision and the Raft index it represents.
    durable: u64,
    durable_index: u64,
    tail: VecDeque<Tailed>,
    /// Answers held until `durable` reaches their revision (durable mode).
    waiting: Vec<(u64, Reply, Result<u64, CommitError>)>,
    fenced: bool,
}

struct Tailed {
    index: u64,
    term: u64,
    /// `None` for an entry that changed nothing (a retry or a conflict). Persisting its position anyway keeps a replay
    /// from deciding it again after cleanup removed the retry record it was answered from.
    entry: Option<Committed>,
    bytes: usize,
}

impl Writer {
    /// A one-voter group in durable mode over an in-memory log: the standalone writer. Waits until it leads.
    pub async fn open(clock: fn() -> u64, persistence: Persistence) -> StorageResult<Arc<Self>> {
        let group = Group {
            id: 1,
            voters: vec!["local".into()],
            writes: Vec::new(),
            engine: Arc::new(crate::storage::memory::MemoryEngine::new("raft")),
            peers: None,
            bootstrap: false,
            settings: Settings::default(),
        };
        Self::start(clock, persistence, group).await
    }

    /// Joins `group`. A single voter returns once it leads and has rebuilt its namespaces, or with the error that
    /// stopped it; a voter of a larger group returns at once.
    pub async fn start(
        clock: fn() -> u64,
        persistence: Persistence,
        group: Group,
    ) -> StorageResult<Arc<Self>> {
        persistence.retention.validate()?;
        group
            .settings
            .validate()
            .map_err(|detail| unavailable(&detail))?;
        if group.id == 0 || group.id as usize > group.voters.len() {
            return Err(unavailable("this voter is not in the configured voters"));
        }
        let mut base = (0, 0);
        if quorum::fresh(&*group.engine).map_err(|detail| unavailable(&detail))? {
            let factory = persistence.factory.as_ref();
            for (dataset, namespace) in factory.namespaces().await? {
                // Alone, this voter is the only writer, so opening fences nobody; in a group, opening would fence the
                // leader.
                let position = if group.voters.len() == 1 {
                    let source = Materialized::open(factory, &dataset, &namespace).await?;
                    let progress = source.progress().await;
                    source.close().await?;
                    progress?.raft
                } else {
                    represented(factory, &dataset, &namespace).await?
                };
                if let Some(position) = position {
                    base = base.max((position.index, position.term));
                }
            }
        }
        let saved = quorum::open(&*group.engine, &group.voters, base, group.bootstrap)
            .map_err(|detail| unavailable(&detail))?;
        let truncated = saved.disk.position().0;
        let admitted = group.settings.max_tail_entries;
        let (events, receiver) = mpsc::unbounded_channel();
        let status = Arc::new(RwLock::new(quorum::Leadership::default()));
        let single = group.voters.len() == 1;
        let (store, input, raft) = quorum::start(
            group.id,
            group.voters.clone(),
            saved,
            group.engine.clone(),
            group.peers.clone(),
            clock,
            events,
            status.clone(),
        )
        .map_err(|detail| unavailable(&detail))?;
        let writer = Arc::new(Self {
            clock,
            idle: Arc::new(MemoryLog::with_retention(
                clock,
                persistence.retention.event_retention_ms,
            )),
            persistence,
            settings: group.settings,
            writes: group.writes,
            service: quorum::Service {
                id: group.id,
                voters: group.voters,
                input: input.clone(),
            },
            input,
            store,
            status,
            leader: RwLock::new(None),
            failed: Mutex::new(None),
            started: Watched::new(0),
            closed: AtomicBool::new(false),
            slots: tokio::sync::Semaphore::new(4),
            admitted: tokio::sync::Semaphore::new(admitted),
            tasks: Mutex::new(vec![raft]),
        });
        let applier = tokio::spawn(writer.clone().apply_events(receiver, truncated));
        writer.tasks.lock().unwrap().push(applier);
        if single {
            writer
                .started
                .wait_until(|_| writer.serving() || writer.failed.lock().unwrap().is_some())
                .await;
            let failed = writer.failed.lock().unwrap().clone();
            if let Some(error) = failed {
                let _ = writer.close().await;
                return Err(error);
            }
        }
        Ok(writer)
    }

    /// Raft traffic from the other voters, served beside the relay sessions in packets of up to
    /// [`quorum::MAX_PACKET`].
    pub fn raft_service(self: &Arc<Self>) -> RaftService {
        RaftService(self.clone())
    }

    /// The leader's committed events, which relays stream. Empty while this voter does not lead.
    pub fn log(&self) -> Arc<MemoryLog> {
        match self.current() {
            Some(leader) => leader.log.clone(),
            None => self.idle.clone(),
        }
    }

    /// Resolves once the write log has stopped, after an error such as a failed fsync. It never restarts in place:
    /// memory may be ahead of the disk, so the process exits and reopens the log.
    pub async fn stopped(&self) {
        self.input.closed().await
    }

    /// Leads and has applied everything committed before its term, so it may answer writes and relay sessions.
    pub fn serving(&self) -> bool {
        self.current()
            .is_some_and(|leader| leader.ready.load(Ordering::SeqCst) && self.leads(leader.term))
    }

    /// Where the current leader takes writes, if known.
    pub fn leader(&self) -> Option<String> {
        let leader = self.status.read().unwrap().leader;
        self.writes.get(leader.checked_sub(1)? as usize).cloned()
    }

    pub fn positions(&self) -> Positions {
        let saved = self.store.0.read().unwrap();
        let (committed, truncated) = (saved.hard.commit, saved.disk.truncated().0);
        drop(saved);
        let leader = self.current();
        Positions {
            committed,
            applied: leader
                .as_ref()
                .map_or(0, |l| l.applied.load(Ordering::SeqCst)),
            truncated,
            tail: leader.map_or(0, |l| l.tail_entries.load(Ordering::SeqCst)),
        }
    }

    /// Every namespace with a retained tail, for introspection.
    pub fn tails(&self) -> Vec<NamespacePosition> {
        let Some(leader) = self.current() else {
            return Vec::new();
        };
        let namespaces: Vec<_> = leader
            .namespaces
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        namespaces
            .into_iter()
            .filter_map(|ns| {
                let state = ns.state.lock().unwrap();
                (!state.tail.is_empty()).then(|| NamespacePosition {
                    dataset: ns.dataset.clone(),
                    namespace: ns.name.clone(),
                    head: state.head,
                    durable: state.durable,
                    tail: state.tail.len(),
                })
            })
            .collect()
    }

    /// Returns a freshness head only while this leader still owns the namespace in storage (#140 / B-57b). Ownership is
    /// checked by a read through the open handle. A namespace this leader has not loaded, or one busy persisting,
    /// proves nothing this time. A failed handle is discarded and reopened by the next ask; before reopening, a
    /// read-only look finds another writer's commits, so this leader fences itself without displacing that writer.
    pub(crate) async fn fresh_head(
        self: &Arc<Self>,
        dataset: &str,
        namespace: &str,
    ) -> Option<u64> {
        let leader = self.serving_leader().ok()?;
        let ns = leader
            .namespaces
            .lock()
            .unwrap()
            .get(&(dataset.to_owned(), namespace.to_owned()))
            .cloned()?;
        if ns.state.lock().unwrap().fenced {
            return None;
        }
        let open = ns.source.try_lock().ok()?.clone();
        let Some(source) = open else {
            if let Some(reader) =
                Reader::open(self.persistence.factory.as_ref(), dataset, namespace)
                    .await
                    .ok()?
            {
                let position = reader.position().await;
                let _ = reader.close().await;
                let mut state = ns.state.lock().unwrap();
                if position.ok()?.sequence > state.head {
                    state.fenced = true;
                    return None;
                }
            }
            // A reopen reads the store, which checks ownership.
            ns.source(self, &leader).await.ok()?;
            return Some(leader.log.head(dataset, namespace).get());
        };
        if let Err(error) = source.owned().await {
            ns.discard(self, &source, &error).await;
            return None;
        }
        Some(leader.log.head(dataset, namespace).get())
    }

    /// The Raft layer's own view: this voter leads in `term`. Updated outside the ordered apply queue, so a leadership
    /// still waiting for its step-down event stops serving at once.
    fn leads(&self, term: u64) -> bool {
        let status = *self.status.read().unwrap();
        status.leader == self.service.id && status.term == term
    }

    fn current(&self) -> Option<Arc<Leader>> {
        self.leader
            .read()
            .unwrap()
            .clone()
            .filter(|leader| !leader.stopped.get())
    }

    fn serving_leader(&self) -> StorageResult<Arc<Leader>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(unavailable("writer closed"));
        }
        self.current()
            .filter(|leader| leader.ready.load(Ordering::SeqCst) && self.leads(leader.term))
            .ok_or_else(|| unavailable("this write API voter is not the leader"))
    }

    pub async fn commit(self: &Arc<Self>, write: Write) -> Result<u64, CommitError> {
        validate(&write)?;
        let started = crate::monotonic_now();
        let leader = self.serving_leader().map_err(|_| {
            if self.closed.load(Ordering::SeqCst) {
                CommitError::Unavailable("writer closed".into())
            } else if self
                .current()
                .is_some_and(|leader| leader.fenced.load(Ordering::SeqCst))
            {
                CommitError::Fenced
            } else {
                CommitError::NotLeader
            }
        })?;
        if leader.tail_entries.load(Ordering::SeqCst) >= self.settings.max_tail_entries
            || leader.tail_bytes.load(Ordering::SeqCst) >= self.settings.max_tail_bytes
        {
            return Err(CommitError::Busy);
        }
        let _admitted = self.admitted.try_acquire().map_err(|_| CommitError::Busy)?;
        let (value, changes, bulk) = match write.operation {
            Operation::Set(value) => (Some(value), Vec::new(), false),
            Operation::Delete => (None, Vec::new(), false),
            Operation::Bulk(changes) => (
                None,
                changes
                    .into_iter()
                    .map(|(key, value)| pb::Change { key, value })
                    .collect(),
                true,
            ),
        };
        let proposal = pb::Proposal {
            dataset: write.dataset,
            namespace: write.namespace,
            key: write.key,
            value,
            changes,
            bulk,
            idempotency_key: write.idempotency_key.unwrap_or_default(),
            expected: write.expected,
            at: 0,
            retry_retention_ms: self.persistence.retention.retry_retention_ms,
        };
        let (reply, answer) = oneshot::channel();
        self.input
            .send(Input::Command(Command::Write(proposal, reply)))
            .await
            .map_err(|_| CommitError::Unavailable("write log stopped".into()))?;
        let result = answer
            .await
            .unwrap_or_else(|_| Err(CommitError::Unavailable("writer stopped".into())));
        if let Some(histogram) = &self.persistence.metrics.commit {
            histogram.observe(started.elapsed().as_secs_f64());
        }
        result
    }

    /// Applies committed entries and follows leadership changes, in log order.
    async fn apply_events(
        self: Arc<Self>,
        mut events: mpsc::UnboundedReceiver<RaftEvent>,
        mut handed: u64,
    ) {
        while let Some(event) = events.recv().await {
            match event {
                RaftEvent::Entry(entry, reply) => {
                    handed = entry.index;
                    match self.current() {
                        Some(leader) => leader.apply(&self, &entry, reply).await,
                        None => {
                            if let Some(reply) = reply {
                                let _ = reply.send(Err(CommitError::NotLeader));
                            }
                        }
                    }
                }
                RaftEvent::Role { leader, term } => {
                    self.step_down().await;
                    let mut backoff = Duration::from_millis(100);
                    // A voter of a larger group keeps trying while it still leads; a single voter reports the failure.
                    while leader
                        && !self.closed.load(Ordering::SeqCst)
                        && !self.lead(term, handed).await
                        && self.service.voters.len() > 1
                        && self.leads(term)
                    {
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                    }
                }
            }
        }
        self.step_down().await;
        // The Raft actor stopped: a start still waiting for leadership gives up.
        self.failed
            .lock()
            .unwrap()
            .get_or_insert_with(|| unavailable("write log stopped"));
        self.started.update(|v| *v += 1);
    }

    /// Rebuilds every namespace from its database and replays the log through `handed`. False if a database failed.
    async fn lead(self: &Arc<Self>, term: u64, handed: u64) -> bool {
        let started = crate::monotonic_now();
        let leader = Arc::new(Leader {
            term,
            log: Arc::new(MemoryLog::with_retention(
                self.clock,
                self.persistence.retention.event_retention_ms,
            )),
            ready: AtomicBool::new(false),
            fenced: AtomicBool::new(false),
            stopped: Watched::new(false),
            applied: AtomicU64::new(0),
            namespaces: Mutex::default(),
            tail_entries: AtomicUsize::new(0),
            tail_bytes: AtomicUsize::new(0),
            truncating: AtomicU64::new(0),
            checkpointing: AtomicBool::new(false),
            loading: tokio::sync::Mutex::new(()),
            records: Mutex::default(),
        });
        // Published before it opens anything, so `close` and a step-down stop whatever the rebuild opened. It serves
        // nothing until it is ready.
        *self.leader.write().unwrap() = Some(leader.clone());
        if self.closed.load(Ordering::SeqCst) || !self.leads(term) {
            // Closed, or a queued promotion whose term already ended: opening databases would fence the real leader.
            self.step_down().await;
            return false;
        }
        let rebuilt = async {
            for (dataset, namespace) in self.persistence.factory.namespaces().await? {
                validate_scope(&dataset, &namespace)?;
                if !self.leads(term) {
                    return Err(unavailable("leadership ended during the rebuild"));
                }
                leader.load(self, &dataset, &namespace).await?;
            }
            Ok::<_, StorageError>(())
        }
        .await;
        if let Err(error) = rebuilt {
            tracing::error!(%error, term, "write leader could not rebuild its namespaces");
            self.step_down().await;
            *self.failed.lock().unwrap() = Some(error);
            self.started.update(|v| *v += 1);
            return false;
        }
        let (truncated, entries) = {
            let saved = self.store.0.read().unwrap();
            let entries: Vec<_> = saved
                .entries
                .iter()
                .filter(|entry| entry.index <= handed)
                .cloned()
                .collect();
            (saved.disk.truncated().0, entries)
        };
        leader.applied.store(truncated, Ordering::SeqCst);
        if let Some(cut) = self.store.0.read().unwrap().disk.cut.clone() {
            leader.records.lock().unwrap().push_back(cut);
        }
        for entry in &entries {
            leader.apply(self, entry, None).await;
        }
        self.persistence.metrics.leaderships.inc();
        if let Some(histogram) = &self.persistence.metrics.recovery {
            histogram.observe(started.elapsed().as_secs_f64());
        }
        *self.failed.lock().unwrap() = None;
        self.started.update(|v| *v += 1);
        tracing::info!(
            term,
            truncated,
            replayed = entries.len(),
            "leading the write API"
        );
        true
    }

    async fn step_down(&self) {
        let leader = self.leader.write().unwrap().take();
        if let Some(leader) = leader {
            leader.stop().await;
            self.started.update(|v| *v += 1);
        }
    }

    /// Owns a complete coherent view of the durable state.
    pub async fn bootstrap(
        self: &Arc<Self>,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<View> {
        validate_scope(dataset, namespace)?;
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        // Settle the retained tail first, so the view is everything applied, or say why it cannot be.
        while !ns.state.lock().unwrap().tail.is_empty() {
            leader.persist_batch(self, &ns).await?;
        }
        // With no persistence in flight, the handle holds only flushed batches: a failed flush discards it.
        let _persisting = ns.persisting.lock().await;
        let source = ns.source(self, &leader).await?;
        let view = source.view().await;
        if let Err(error) = &view {
            ns.discard(self, &source, error).await;
        }
        view
    }

    pub async fn begin_recovery(
        self: &Arc<Self>,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<(Snapshot, Arc<RecoveryLease>)> {
        validate_scope(dataset, namespace)?;
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        {
            let mut recovery = ns.recovery.lock().unwrap();
            recovery.retain(|lease| lease.upgrade().is_some_and(|l| l.valid()));
            if recovery.len() >= 4 {
                return Err(unavailable("namespace recovery capacity exhausted"));
            }
        }
        let source = ns.source(self, &leader).await?;
        // File protection outlasts bounded capture plus the absolute tail lease.
        let view = tokio::time::timeout(
            RECOVERY_LEASE,
            source.snapshot(RECOVERY_MAX + 2 * RECOVERY_LEASE),
        )
        .await
        .map_err(|_| unavailable("snapshot capture timed out"))
        .and_then(|view| view);
        if let Err(error) = &view {
            ns.discard(self, &source, error).await;
        }
        let view = view?;
        // A failed flush can leave a buffered batch in the handle; in durable mode nothing past `durable` is visible.
        if self.settings.ack == Ack::Durable && view.sequence > ns.state.lock().unwrap().durable {
            ns.discard(self, &source, &unavailable("buffered state"))
                .await;
            return Err(unavailable("the namespace has unpersisted writes; retry"));
        }
        let now = crate::monotonic_now();
        let lease = Arc::new(RecoveryLease {
            dataset: dataset.into(),
            namespace: namespace.into(),
            boundary: view.sequence,
            expires: Mutex::new(now + RECOVERY_LEASE),
            deadline: now + RECOVERY_MAX,
        });
        ns.recovery.lock().unwrap().push(Arc::downgrade(&lease));
        Ok((view, lease))
    }

    pub async fn recovery_events(
        self: &Arc<Self>,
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
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        let durable = ns.state.lock().unwrap().durable;
        if from > durable {
            // Applied but not yet persisted: the leader's log has it, and in durable mode nothing past `durable` is
            // visible anyway.
            return leader
                .log
                .read(dataset, namespace, from, 256)
                .await
                .map_err(|status| unavailable(status.message()));
        }
        let source = ns.source(self, &leader).await?;
        // The store can also hold batches whose flush has not succeeded, and a crash may yet erase those, so nothing
        // past the durable head goes out.
        Ok(source
            .events_from(from, 256)
            .await?
            .into_iter()
            .map(|entry| entry.event)
            .take_while(|event| event.sequence <= durable)
            .collect())
    }

    /// Cleanup is the only post-response flow. It never decides commit success.
    pub async fn cleanup(self: &Arc<Self>, dataset: &str, namespace: &str) -> StorageResult<()> {
        validate_scope(dataset, namespace)?;
        let leader = self.serving_leader()?;
        let ns = leader.namespace(self, dataset, namespace).await?;
        // Retry records expire only at the store's last revision time, which every later entry is applied at or
        // after, so a record that answers a later retry is kept. The tail reaches the store first.
        loop {
            let (fenced, empty) = {
                let state = ns.state.lock().unwrap();
                (state.fenced, state.tail.is_empty())
            };
            if fenced {
                return Ok(());
            }
            if empty {
                break;
            }
            leader.persist_batch(self, &ns).await?;
        }
        let now = (self.clock)();
        let source = ns.source(self, &leader).await?;
        let _slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| unavailable("persistence closed"))?;
        let through = {
            let mut recovery = ns.recovery.lock().unwrap();
            recovery.retain(|lease| lease.upgrade().is_some_and(|l| l.valid()));
            recovery
                .iter()
                .filter_map(Weak::upgrade)
                .map(|lease| lease.boundary)
                .min()
                .unwrap_or(u64::MAX)
        };
        let removed = match source
            .cleanup_through(now, &self.persistence.retention, through)
            .await
        {
            Ok(removed) => removed,
            Err(error) => {
                ns.discard(self, &source, &error).await;
                return Err(error);
            }
        };
        assert!(
            removed <= through,
            "cleanup removed through {removed}, past recovery boundary {through}"
        );
        leader
            .log
            .prune(dataset, namespace, removed)
            .map_err(|detail| unavailable(&detail))?;
        Ok(())
    }

    pub async fn close(&self) -> StorageResult<()> {
        self.closed.store(true, Ordering::SeqCst);
        let leader = self.leader.write().unwrap().take();
        let failure = match leader {
            Some(leader) => leader.stop().await,
            None => None,
        };
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
        failure.map_or(Ok(()), Err)
    }

    fn schedule_cleanup(self: &Arc<Self>, ns: Arc<Namespace>) {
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
                let result = writer.cleanup(&ns.dataset, &ns.name).await;
                writer
                    .persistence
                    .metrics
                    .record(&ns.dataset, result.is_err());
                let mut flow = ns.flow.lock().unwrap();
                if flow.requested <= requested {
                    flow.running = false;
                    return;
                }
            }
        });
    }
}

impl Namespace {
    /// The open database, reopened after a failure. Reopening fences whoever held it; if the store then represents
    /// log entries this leadership never applied, another leader wrote it, and this one is stale.
    async fn source(&self, writer: &Writer, leader: &Leader) -> StorageResult<Arc<Materialized>> {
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
        let source = Arc::new(
            Materialized::open(
                writer.persistence.factory.as_ref(),
                &self.dataset,
                &self.name,
            )
            .await?,
        );
        let progress = match source.progress().await {
            Ok(progress) => progress,
            Err(error) => {
                let _ = source.close().await;
                return Err(error);
            }
        };
        let (index, term) = progress
            .raft
            .map_or((0, 0), |position| (position.index, position.term));
        // Revisions past `durable` landed from a flush that reported failure, or are another writer's.
        let durable = self.state.lock().unwrap().durable;
        let landed = if progress.sequence > durable {
            match source
                .events_from(durable + 1, progress.sequence - durable)
                .await
            {
                Ok(landed) => landed,
                Err(error) => {
                    let _ = source.close().await;
                    return Err(error);
                }
            }
        } else {
            Vec::new()
        };
        // Only committed entries are persisted. In a group, a store past what this leader applied, written in no newer
        // term, holds entries it has yet to apply (a deposed leader persisted them): wait. A group of one has no other
        // leader, so anything past it is another writer's. A newer term means a newer leader, and
        // a store within what this leader applied yet different is another writer's: this leadership is stale.
        let verdict = {
            let mut state = self.state.lock().unwrap();
            if index > applied && term <= leader.term && writer.service.voters.len() > 1 {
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
                state.fenced = true;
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
        *slot = Some(source.clone());
        Ok(source)
    }

    /// SlateDB closes a database for good when one of its background tasks fails, which a single failed S3 request can
    /// cause. So a failed handle is dropped, and the next use reopens it, which fences the old handle.
    ///
    /// A fenced handle: in a group of one nothing else may write, so another writer opened the store and this one
    /// stops, unless this leader's own reopen fenced it, as it does an operation still in flight on the handle it
    /// replaced. In a larger group a deposed leader that reopened fenced it, so it is dropped too, and reopening lets
    /// [`Self::source`] decide which of the two is stale.
    async fn discard(&self, writer: &Writer, failed: &Arc<Materialized>, error: &StorageError) {
        let mut slot = self.source.lock().await;
        let replaced = slot
            .as_ref()
            .is_some_and(|source| !Arc::ptr_eq(source, failed));
        if matches!(error, StorageError::Fenced(_))
            && writer.service.voters.len() == 1
            && !replaced
        {
            self.state.lock().unwrap().fenced = true;
        }
        if !replaced {
            *slot = None;
        }
    }
}

impl Leader {
    async fn stop(&self) -> Option<StorageError> {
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

    /// Opens a namespace's database and restores its durable state and retained events.
    async fn load(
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
        let source = Arc::new(
            Materialized::open(writer.persistence.factory.as_ref(), dataset, namespace).await?,
        );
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
    async fn namespace(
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
                Err(error) if self.stopped.get() || !writer.leads(self.term) => return Err(error),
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
    async fn apply(
        self: &Arc<Self>,
        writer: &Arc<Writer>,
        entry: &raft::eraftpb::Entry,
        reply: Option<Reply>,
    ) {
        self.apply_entry(writer, entry, reply).await;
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
        reply: Option<Reply>,
    ) {
        let answer = |reply: Option<Reply>, result: Result<u64, CommitError>| {
            if let Some(reply) = reply {
                let _ = reply.send(result);
            }
        };
        // A fenced leadership stays stale for its term.
        if entry.term == self.term && !self.fenced.load(Ordering::SeqCst) {
            self.ready.store(true, Ordering::SeqCst);
        }
        if entry.data.is_empty() {
            return;
        }
        let kind = match pb::LogEntry::decode(entry.data.as_ref()) {
            Ok(pb::LogEntry { kind: Some(kind) }) => kind,
            _ => {
                // The Raft layer already validated it.
                return answer(
                    reply,
                    Err(CommitError::Unavailable("undecodable log entry".into())),
                );
            }
        };
        let proposal = match kind {
            pb::log_entry::Kind::Truncation(cut) => {
                self.truncated(writer, cut);
                return;
            }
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
        if state.fenced {
            // Another leader holds the database: this leadership is stale.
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
            let bytes = pb::Event::from(event.clone()).encoded_len();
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
            self.gauges(writer);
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

    fn gauges(&self, writer: &Writer) {
        let metrics = &writer.persistence.metrics;
        metrics
            .tail_entries
            .set(self.tail_entries.load(Ordering::SeqCst) as i64);
        metrics
            .tail_bytes
            .set(self.tail_bytes.load(Ordering::SeqCst) as i64);
    }

    /// A committed truncation record: release the checkpoints of records two behind it.
    fn truncated(self: &Arc<Self>, writer: &Arc<Writer>, cut: pb::Truncation) {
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
    async fn persist_loop(self: Arc<Self>, writer: Arc<Writer>, ns: Arc<Namespace>) {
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
    async fn persist_batch(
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
    fn maybe_truncate(self: &Arc<Self>, writer: &Arc<Writer>) {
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

/// The tonic service for [`Writer::raft_service`].
pub struct RaftService(Arc<Writer>);

#[tonic::async_trait]
impl pb::writer_raft_server::WriterRaft for RaftService {
    async fn step(
        &self,
        request: tonic::Request<pb::WriterPacket>,
    ) -> Result<tonic::Response<pb::WriterAck>, tonic::Status> {
        pb::writer_raft_server::WriterRaft::step(&self.0.service, request).await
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
    if write
        .idempotency_key
        .as_ref()
        .is_some_and(|key| key.is_empty())
    {
        return Err(CommitError::Invalid(
            "idempotency key must not be empty".into(),
        ));
    }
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
