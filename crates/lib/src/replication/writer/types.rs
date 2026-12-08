use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use serde::Deserialize;

use super::super::Operation;
use super::super::materialized::{Retention, validate_scope};
use crate::admin::Admin;
use crate::storage::namespace::NamespaceFactory;
use crate::storage::{ErrorContext, StorageEngine, StorageError};
use crate::transport::Peers;

/// A recovery lease lapses after this long without transfer progress.
pub(super) const RECOVERY_LEASE: Duration = Duration::from_secs(60);
/// Renewal never extends a recovery lease past this age.
pub(super) const RECOVERY_MAX: Duration = Duration::from_secs(600);
/// The largest bulk the writer commits: its changes' protobuf size, the same as a `Bulk` request body holding them. A committed event must fit one relay delivery frame
/// (4 MiB) with room to spare, or its stream stalls. `bedrock-api` caps bulks lower by configuration.
pub const MAX_BULK_BYTES: usize = 2 * 1024 * 1024;
/// The longest wait between failed persistence attempts of a namespace.
pub(super) const MAX_BACKOFF: Duration = Duration::from_secs(5);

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
    /// This voter does not lead; [`super::Writer::leader`] names who does, when known.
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
    /// A removal never leaves fewer voters than this, forced or not (#108 / B-67). A group may start with fewer and grow.
    pub min_voters: usize,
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
            min_voters: 3,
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
            || self.min_voters == 0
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

/// The Raft group this writer is a member of.
pub struct Group {
    /// This node's 1-based position in `voters`, or 0 when it joined later (#108 / B-67): its log then holds its ID.
    pub id: u64,
    /// The founding voters' replication addresses, in voter-ID order: the group's identity. Later members are added by
    /// operator command and recorded in the log.
    pub voters: Vec<String>,
    /// Where each founding voter takes writes, for leader hints; empty when unknown.
    pub writes: Vec<String>,
    /// This node's failure domain, which a removal checks.
    pub domain: String,
    /// The local fsynced log.
    pub engine: Arc<dyn StorageEngine>,
    /// Raft traffic to the other members; `None` for a writer that never has any.
    pub peers: Option<Arc<Peers>>,
    /// This is the group's first start, so an empty log may be created. A voter of a larger group refuses to create one
    /// otherwise: a replaced disk would vote again in terms it already voted in.
    pub bootstrap: bool,
    pub settings: Settings,
}

#[derive(Clone, Default)]
pub struct PersistenceMetrics {
    pub(super) runs: Family<PersistenceLabel, Counter>,
    pub(super) commit: Option<Histogram>,
    pub(super) recovery: Option<Histogram>,
    pub(super) leaderships: Counter,
    pub(super) tail_entries: Gauge,
    pub(super) tail_bytes: Gauge,
    pub(super) persistence_lag: Gauge,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub(super) struct PersistenceLabel {
    pub(super) dataset: String,
    pub(super) outcome: String,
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

    pub(super) fn record(&self, dataset: &str, failed: bool) {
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
    pub(super) dataset: String,
    pub(super) namespace: String,
    pub(super) boundary: u64,
    pub(super) expires: Mutex<tokio::time::Instant>,
    pub(super) deadline: tokio::time::Instant,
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

pub(super) fn unavailable(detail: &str) -> StorageError {
    StorageError::Unavailable(ErrorContext {
        engine: "writer",
        instance: "api".into(),
        file: None,
        partition: None,
        detail: detail.into(),
    })
}

pub(super) fn fenced(dataset: &str, namespace: &str, detail: String) -> StorageError {
    StorageError::Fenced(ErrorContext {
        engine: "writer",
        instance: format!("{dataset}/{namespace}"),
        file: None,
        partition: None,
        detail,
    })
}

/// One change's size inside a protobuf `Bulk` or `Event`, framing included.
pub(crate) fn encoded_change_len(key: &[u8], value: Option<&[u8]>) -> usize {
    let field = |len: usize| 1 + prost::length_delimiter_len(len) + len;
    let change = field(key.len()) + value.map_or(0, |value| field(value.len()));
    field(change)
}

pub(super) fn validate(write: &Write) -> Result<(), CommitError> {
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
    let mut keys = BTreeSet::new();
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
