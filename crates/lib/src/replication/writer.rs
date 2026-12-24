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

mod leader;
mod leadership;
mod namespace;
mod persist;
mod recovery;
mod types;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use tokio::sync::{mpsc, oneshot};

use super::log::{MemoryLog, Watched};
use super::materialized::{Materialized, represented, state};
use super::quorum::{self, Command};
use super::raft::{Input, Machine, Store};
use super::{Operation, pb};
use crate::storage::{StorageError, StorageResult};

use leader::Leader;
use types::{STALE, unavailable, writer_context};

pub use super::quorum::{MemberCommand, MemberError};
pub use leadership::RaftService;
#[cfg(test)]
pub use types::Positions;
pub(crate) use types::encoded_change_len;
pub use types::{
    Ack, CommitError, Group, MAX_BULK_BYTES, Persistence, PersistenceMetrics, RecoveryLease,
    Settings, ValidatedWrite, Write,
};

pub struct Writer {
    clock: fn() -> u64,
    persistence: Persistence,
    settings: Settings,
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
    /// The configured write endpoints of the founding voters, newer than any the log recorded for them.
    writes: Vec<String>,
    closed: AtomicBool,
    slots: tokio::sync::Semaphore,
    /// One permit per write from admission to its answer, so committed writes still queued for the applier count too.
    admitted: tokio::sync::Semaphore,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Writer {
    /// A one-voter group in durable mode over an in-memory log: the standalone writer. Waits until it leads.
    pub async fn open(clock: fn() -> u64, persistence: Persistence) -> StorageResult<Arc<Self>> {
        let group = Group {
            id: 1,
            voters: vec!["local".into()],
            writes: Vec::new(),
            domain: String::new(),
            group: 0,
            engine: Arc::new(crate::storage::memory::MemoryEngine::new("raft")),
            peers: None,
            bootstrap: false,
            settings: Settings::default(),
        };
        Self::start(clock, persistence, group).await
    }

    /// Joins `group`. A single voter returns once it leads and has rebuilt its namespaces, even if another writer has
    /// already fenced it, or with the error that stopped it; a voter of a larger group returns at once.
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
        let mut base = (0, 0);
        if quorum::fresh(&*group.engine, group.group).map_err(|detail| unavailable(&detail))? {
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
        let (id, mut saved) = quorum::open(
            &*group.engine,
            group.group,
            &group.voters,
            &group.writes,
            group.id,
            base,
            group.bootstrap,
        )
        .map_err(|detail| unavailable(&detail))?;
        saved.disk.metrics = persistence.metrics.log.clone();
        let truncated = saved.disk.position().0;
        let admitted = group.settings.max_tail_entries;
        let (events, receiver) = mpsc::unbounded_channel();
        let status = Arc::new(RwLock::new(quorum::Leadership::default()));
        // Only the sole voter can lead on its own; a learner of a one-voter group never does, and a founder whose log
        // holds later changes needs its peers, which reach it only once this returns.
        let single = quorum::alone(&saved, id);
        let local = quorum::Local {
            id,
            voters: group.voters.clone(),
            domain: group.domain.clone(),
            min_voters: group.settings.min_voters,
        };
        let (store, input, raft) = quorum::start(
            local,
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
            service: quorum::Service {
                id,
                voters: group.voters,
                domain: group.domain,
                store: store.clone(),
                input: input.clone(),
            },
            writes: group.writes,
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
                .wait_until(|_| {
                    writer.serving() || writer.fenced() || writer.failed.lock().unwrap().is_some()
                })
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
        self.serving_log().is_some()
    }

    /// The namespace's head, while [`Self::serving`].
    pub fn head(&self, dataset: &str, namespace: &str) -> Option<u64> {
        Some(self.serving_log()?.head(dataset, namespace).get())
    }

    fn serving_log(&self) -> Option<Arc<MemoryLog>> {
        let leader = self.current()?;
        (leader.serves() && self.leads(leader.term)).then(|| leader.log.clone())
    }

    /// Another writer took the store from this leadership. It serves nothing for the rest of its term, so a writer that
    /// is alone needs a restart (#205).
    pub fn fenced(&self) -> bool {
        self.current().is_some_and(|leader| leader.fenced.get())
    }

    /// Waits until [`Self::fenced`] is `fenced`.
    pub async fn fenced_is(&self, fenced: bool) {
        self.started.wait_until(|_| self.fenced() == fenced).await;
    }

    /// Where the current leader takes writes, if known.
    pub fn leader(&self) -> Option<String> {
        let leader = self.status.read().unwrap().leader;
        let saved = self.store.0.read().unwrap();
        let member = saved.disk.membership.members.get(&leader)?;
        // A founding voter's configured endpoint wins over the one the log recorded; later members only have that one.
        let write = self
            .writes
            .get(leader as usize - 1)
            .unwrap_or(&member.write);
        (!write.is_empty()).then(|| write.clone())
    }

    /// The group's members as this node last applied them (#108 / B-67).
    pub fn members(&self) -> Vec<pb::RaftMember> {
        let saved = self.store.0.read().unwrap();
        saved.disk.membership.members.values().cloned().collect()
    }

    /// Runs an operator's membership command on the leader and answers the members once it applied.
    pub async fn member(&self, command: MemberCommand) -> Result<Vec<pb::RaftMember>, MemberError> {
        let (reply, answer) = oneshot::channel();
        self.input
            .send(Input::Command(Command::Member(command, reply)))
            .await
            .map_err(|_| MemberError::Unavailable("write log stopped".into()))?;
        answer
            .await
            .unwrap_or_else(|_| Err(MemberError::Unavailable("write log stopped".into())))
    }

    /// The group has had another member, so another leader may exist or have existed.
    fn grouped(&self) -> bool {
        quorum::grouped(&self.store.0.read().unwrap())
    }

    #[cfg(test)]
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
        let open = ns.source.try_lock().ok()?.clone();
        let Some(source) = open else {
            if let Some(stored) = state(self.persistence.factory.as_ref(), dataset, namespace)
                .await
                .ok()?
            {
                let mut state = ns.state.lock().unwrap();
                if stored.sequence > state.head {
                    leader.fence(self, &ns, &mut state);
                    return None;
                }
            }
            // A reopen reads the store, which checks ownership.
            ns.source(self, &leader).await.ok()?;
            return Some(leader.log.head(dataset, namespace).get());
        };
        if let Err(error) = source.owned().await {
            ns.discard(self, &leader, &source, &error).await;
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
        match self.current() {
            Some(leader) if leader.fenced.get() => Err(StorageError::Fenced(writer_context(STALE))),
            Some(leader) if leader.serves() && self.leads(leader.term) => Ok(leader),
            _ => Err(unavailable("this write API voter is not the leader")),
        }
    }

    pub async fn commit(self: &Arc<Self>, write: Write) -> Result<u64, CommitError> {
        self.commit_validated(write.validated()?).await
    }

    /// Commits a write already checked with [`Write::validated`].
    pub async fn commit_validated(
        self: &Arc<Self>,
        write: ValidatedWrite,
    ) -> Result<u64, CommitError> {
        let write = write.0;
        let started = crate::monotonic_now();
        let leader = self.serving_leader().map_err(|error| match error {
            StorageError::Fenced(_) => CommitError::Fenced,
            _ if self.closed.load(Ordering::SeqCst) => {
                CommitError::Unavailable("writer closed".into())
            }
            _ => CommitError::NotLeader,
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
}

#[cfg(test)]
use std::collections::BTreeMap;

#[cfg(test)]
use prost::Message as _;

#[cfg(test)]
use super::materialized::{Committed, Retention, checkpoint_position};
#[cfg(test)]
use super::{Event, stream};
#[cfg(test)]
use crate::storage::namespace::NamespaceFactory;
#[cfg(test)]
use namespace::Namespace;
#[cfg(test)]
use types::{RECOVERY_LEASE, fenced};

#[cfg(test)]
#[path = "../../tests/unit/replication/materialized_writer.rs"]
mod materialized_tests;
#[cfg(test)]
#[path = "../../tests/unit/replication/writer.rs"]
mod tests;
