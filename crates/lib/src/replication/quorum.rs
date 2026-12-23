//! The write API's Raft group (#75 / B-09b, `docs/spec/raft_writer.tla`): a local fsynced log and a single leader. This
//! layer only orders and fsyncs log entries; the leader's [`super::writer`] applies them, assigning namespace
//! revisions, and persists them through B-11. Followers keep the log and apply nothing: a new leader rebuilds from the
//! namespace databases and replays the log after the truncation cutoff.
//!
//! Voters change only by an operator's command (#108 / B-67, `docs/spec/raft_members.tla`): a new node joins as a
//! learner, is promoted once caught up, and a voter is removed only past the safety checks in [`Actor::member`].
//! Nothing here changes members because a node is unreachable. Each change is one Raft configuration change, and
//! raft-rs's pending-configuration rule keeps at most one uncommitted. Member IDs are never reused.
//!
//! A node has one log store, a single engine that every writer group on it shares (#106 / B-65). Each group keeps its own
//! keys there, under its group ID: the identity (the founding voters), this node's member ID, the hard state, the latest
//! truncation record with the membership (as the Raft snapshot) and one key per entry. Only changed entries are
//! rewritten. A group writes one synced batch per Ready, holding everything queued since the last one, and RocksDB joins
//! the batches that several groups write at once into one fsync. The API runs one group so far.
//!
//! A log written before #106 / B-65 has no group ID in its keys. That layout is not supported: [`fresh`] and `open`
//! refuse it before anything changes. Only the write log is replaced, never the namespace databases: see "A refused
//! log" in `docs/spec/raft_writer.md`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use prometheus_client::metrics::histogram::Histogram;
use prost::Message as _;
use protobuf::Message as _;
use raft::eraftpb::{
    ConfChange, ConfChangeType, ConfState, Entry, EntryType, HardState, Message, MessageType,
    Snapshot,
};
use raft::{RawNode, StateRole};
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use super::pb;
use super::raft::{self as runtime, Input, Machine, Saved, Store};
use super::writer::CommitError;
use crate::storage::{KeyRange, StorageEngine, WriteBatch};
use crate::transport::{Caller, Class, Peers};

const IDENTITY: &[u8] = b"identity";
/// This node's member ID.
const SELF: &[u8] = b"self";
const HARD: &[u8] = b"hard";
const SNAPSHOT: &[u8] = b"snapshot";
const ENTRY: &[u8] = b"e/";
/// Where every key was before logs had group IDs.
const UNGROUPED: &[u8] = b"raft/";
/// The largest Raft packet: a bulk of up to `MAX_BULK_BYTES` plus framing, with room for a batch of small entries.
pub const MAX_PACKET: usize = 16 * 1024 * 1024;
const RPC_TIMEOUT: Duration = Duration::from_secs(3);
/// One Raft tick. Elections take 13 to 34 ticks, depending on the member ID.
pub const TICK: Duration = Duration::from_millis(100);
/// A peer that answered none of the leader's packets for this long counts as unreachable for a removal. Heartbeats go
/// out every two ticks.
const REACHABLE: Duration = Duration::from_secs(2);

/// The key `name` of `group`'s log.
fn key(group: u64, name: &[u8]) -> Vec<u8> {
    [b"group/", &group.to_be_bytes()[..], b"/", name].concat()
}

fn entry_key(group: u64, index: u64) -> Vec<u8> {
    [key(group, ENTRY), index.to_be_bytes().to_vec()].concat()
}

/// The answer to a write, sent once the leader has applied it.
pub(crate) type Reply = oneshot::Sender<Result<u64, CommitError>>;
/// The answer to a membership command: the members once the change applied.
pub(crate) type MemberReply = oneshot::Sender<Result<Vec<pb::RaftMember>, MemberError>>;

/// What the applier hears from the Raft layer, in log order.
pub(crate) enum Event {
    /// A committed entry, with its pre-decoded payload (if any) and the waiting caller if this node proposed it in that term.
    Entry(Entry, Option<Box<pb::log_entry::Kind>>, Option<Reply>),
    /// This node became leader in `term`, or stopped leading.
    Role { leader: bool, term: u64 },
}

/// A command for the Raft actor.
pub(crate) enum Command {
    Write(pb::Proposal, Reply),
    Truncate(pb::Truncation),
    Member(MemberCommand, MemberReply),
}

/// An operator's membership command (#108 / B-67). Each is idempotent: repeating one that already took effect answers
/// the current members, so a retry after a leader change settles on one membership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberCommand {
    /// Add the node at `address` (its replication address) as a learner; `write` is its write endpoint for leader hints.
    Add { address: String, write: String },
    /// Make learner `id` a voter, once it holds the committed log.
    Promote(u64),
    /// Mark voter `id` as drained, so it may be removed while reachable.
    Drain(u64),
    /// Remove member `id`. `force` skips the reachability and failure-domain checks, never the minimum.
    Remove { id: u64, force: bool },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberError {
    /// This node does not lead; retry on the leader.
    NotLeader,
    /// A safety check refused the command; it changes nothing.
    Refused(String),
    /// Retry later: an earlier change is still pending, or leadership is moving.
    Unavailable(String),
}

impl std::fmt::Display for MemberError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader => f.write_str("this write API voter is not the leader"),
            Self::Refused(reason) => write!(f, "membership change refused: {reason}"),
            Self::Unavailable(detail) => write!(f, "membership change unavailable: {detail}"),
        }
    }
}
impl std::error::Error for MemberError {}

/// Who leads in which term, for leader hints and the writer's own leadership check. 0 is no known leader.
#[derive(Clone, Copy, Default)]
pub(crate) struct Leadership {
    pub(crate) leader: u64,
    pub(crate) term: u64,
}

/// The group's members by ID as of the applied position, and the next unused ID.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Membership {
    pub(crate) members: BTreeMap<u64, pb::RaftMember>,
    pub(crate) next_id: u64,
}

impl Membership {
    /// The founding voters take IDs 1 to n in order.
    fn founding(voters: &[String], writes: &[String]) -> Self {
        let members = voters
            .iter()
            .enumerate()
            .map(|(i, address)| {
                let id = i as u64 + 1;
                let member = pb::RaftMember {
                    id,
                    address: address.clone(),
                    write: writes.get(i).cloned().unwrap_or_default(),
                    voter: true,
                    drained: false,
                };
                (id, member)
            })
            .collect();
        Self {
            members,
            next_id: voters.len() as u64 + 1,
        }
    }

    fn of(cut: &pb::Truncation) -> Self {
        Self {
            members: cut.members.iter().map(|m| (m.id, m.clone())).collect(),
            next_id: cut.next_id,
        }
    }

    fn conf(&self) -> ConfState {
        let mut state = ConfState::default();
        for member in self.members.values() {
            if member.voter {
                state.voters.push(member.id);
            } else {
                state.learners.push(member.id);
            }
        }
        state
    }

    pub(crate) fn voters(&self) -> impl Iterator<Item = &pb::RaftMember> {
        self.members.values().filter(|member| member.voter)
    }

    /// Applies a configuration change unless the membership already reflects it, which a snapshot taken after it does:
    /// each ID only ever goes from learner to voter to removed. Returns whether it changed anything.
    fn change(&mut self, change: &ConfChange, context: &[u8]) -> Result<bool, String> {
        let id = change.node_id;
        match change.get_change_type() {
            ConfChangeType::AddLearnerNode => {
                if id < self.next_id {
                    return Ok(false);
                }
                let member = pb::RaftMember::decode(context).map_err(|e| e.to_string())?;
                if id != self.next_id || member.id != id || member.voter || member.drained {
                    return Err("an added member's ID is out of order".into());
                }
                self.members.insert(id, member);
                self.next_id += 1;
                Ok(true)
            }
            ConfChangeType::AddNode => match self.members.get_mut(&id) {
                Some(member) if !member.voter => {
                    member.voter = true;
                    Ok(true)
                }
                Some(_) => Ok(false),
                None if id < self.next_id => Ok(false),
                None => Err("promotion of a member never added".into()),
            },
            ConfChangeType::RemoveNode => Ok(self.members.remove(&id).is_some()),
        }
    }
}

/// An applied entry, with its pre-decoded payload and the configuration change Raft must apply too, if it changed the members.
pub(crate) struct Applied {
    pub(crate) entry: Entry,
    kind: Option<pb::log_entry::Kind>,
    conf: Option<ConfChange>,
}

/// One observation of each per synced write of a group. RocksDB may join several groups' writes into one fsync.
#[derive(Clone, Debug, Default)]
pub(crate) struct LogMetrics(pub(crate) Option<(Histogram, Histogram)>);

impl LogMetrics {
    fn observe(&self, took: Duration, entries: usize) {
        if let Some((seconds, size)) = &self.0 {
            seconds.observe(took.as_secs_f64());
            size.observe(entries as f64);
        }
    }
}

/// What is currently persisted on disk, updated only after `engine.write` succeeds.
#[derive(Debug)]
struct Written {
    hard: HardState,
    entries: Vec<(u64, u64)>,
    snapshot: (u64, u64, ConfState),
}

/// The durable Raft state machine: log bookkeeping, the membership, and the latest truncation record.
#[derive(Clone, Debug)]
pub(crate) struct Log {
    /// The group whose keys in the node's log store this is.
    group: u64,
    pub(crate) metrics: LogMetrics,
    pub(crate) membership: Membership,
    applied: (u64, u64),
    truncated: (u64, u64),
    /// The latest committed truncation record, which is also the Raft snapshot with the membership.
    pub(crate) cut: Option<pb::Truncation>,
    /// On-disk state shared across clones; mutated only after `engine.write` succeeds, so a failed persist rolls back cleanly.
    written: Arc<Mutex<Written>>,
}

impl Machine for Log {
    type Applied = Applied;

    fn conf(&self) -> ConfState {
        self.membership.conf()
    }

    /// IDs are assigned by the log, so a vote for a member promoted after the last applied entry is plausible.
    fn valid_vote(&self, _id: u64) -> bool {
        true
    }

    fn position(&self) -> (u64, u64) {
        self.applied
    }

    fn truncated(&self) -> (u64, u64) {
        self.truncated
    }

    fn truncate(&mut self, index: u64, term: u64) {
        self.truncated = (index, term);
    }

    fn snapshot_point(&self) -> (u64, u64) {
        self.cut
            .as_ref()
            .map_or((0, 0), |cut| (cut.index, cut.term))
    }

    fn compact_to(&self) -> Option<u64> {
        self.cut.as_ref().map(|cut| cut.index)
    }

    /// A lagging member installs the truncation record and its membership: it keeps no namespace state to restore.
    fn restore(&mut self, snapshot: &Snapshot) -> Result<(), String> {
        let cut = pb::Truncation::decode(snapshot.data.as_ref()).map_err(|e| e.to_string())?;
        let meta = snapshot.get_metadata();
        if cut.index != meta.index || cut.term != meta.term {
            return Err("truncation snapshot metadata mismatch".into());
        }
        if (meta.index, meta.term) > self.applied {
            self.applied = (meta.index, meta.term);
        }
        self.membership = Membership::of(&cut);
        self.cut = Some(cut);
        Ok(())
    }

    fn apply(&mut self, entry: &Entry, results: &mut Vec<Applied>) -> Result<(), String> {
        if entry.index <= self.applied.0 {
            return Ok(());
        }
        if entry.index != self.applied.0 + 1 {
            return Err("invalid committed write log entry".into());
        }
        let mut conf = None;
        let mut kind = None;
        match entry.get_entry_type() {
            EntryType::EntryConfChange => {
                let change =
                    ConfChange::parse_from_bytes(&entry.data).map_err(|e| e.to_string())?;
                if self.membership.change(&change, &entry.context)? {
                    conf = Some(change);
                }
            }
            EntryType::EntryNormal if entry.data.is_empty() => {}
            EntryType::EntryNormal => {
                let decoded =
                    pb::LogEntry::decode(entry.data.as_ref()).map_err(|e| e.to_string())?;
                match decoded.kind {
                    Some(pb::log_entry::Kind::Write(proposal)) => {
                        kind = Some(pb::log_entry::Kind::Write(proposal));
                    }
                    Some(pb::log_entry::Kind::Truncation(cut)) => {
                        let current = self.cut.as_ref().map_or(0, |cut| cut.index);
                        if cut.index >= entry.index {
                            return Err("truncation record past its own entry".into());
                        }
                        // A stale record is ignored: a newer one already covers it.
                        if cut.index > current {
                            self.cut = Some(cut.clone());
                        }
                        kind = Some(pb::log_entry::Kind::Truncation(cut));
                    }
                    Some(pb::log_entry::Kind::Drain(id)) => {
                        if let Some(member) = self.membership.members.get_mut(&id) {
                            member.drained |= member.voter;
                        }
                        kind = Some(pb::log_entry::Kind::Drain(id));
                    }
                    None => return Err("write log entry has no kind".into()),
                }
            }
            EntryType::EntryConfChangeV2 => {
                return Err("joint configuration changes are not used".into());
            }
        }
        results.push(Applied {
            entry: entry.clone(),
            kind,
            conf,
        });
        self.applied = (entry.index, entry.term);
        Ok(())
    }

    /// The truncation record with the current membership: a member replaying the log after it skips what it reflects.
    fn snapshot(&self) -> Result<Vec<u8>, String> {
        Ok(self
            .cut
            .as_ref()
            .map(|cut| {
                pb::Truncation {
                    members: self.membership.members.values().cloned().collect(),
                    next_id: self.membership.next_id,
                    ..cut.clone()
                }
                .encode_to_vec()
            })
            .unwrap_or_default())
    }

    fn persist(
        &mut self,
        hard: &HardState,
        entries: &[Entry],
        snapshot: &Snapshot,
        engine: &dyn StorageEngine,
    ) -> Result<(), String> {
        let mut written = self.written.lock().unwrap();
        let mut batch = WriteBatch::default();
        let group = self.group;
        let meta = snapshot.get_metadata();
        let snapshot_changed = meta.index != written.snapshot.0
            || meta.term != written.snapshot.1
            || meta.get_conf_state() != &written.snapshot.2;
        if snapshot_changed {
            batch.put(
                key(group, SNAPSHOT),
                snapshot.write_to_bytes().map_err(|e| e.to_string())?,
            );
        }
        let first = self.truncated.0 + 1;
        // Truncated entries go, then every changed or removed one.
        let kept = written.entries.partition_point(|&(index, _)| index < first);
        if kept > 0 {
            batch.delete_range(KeyRange {
                start: entry_key(group, 0),
                end: Some(entry_key(group, first)),
            });
        }
        let old = &written.entries[kept..];
        let same = old
            .iter()
            .zip(entries)
            .take_while(|((index, term), entry)| *index == entry.index && *term == entry.term)
            .count();
        for entry in &entries[same..] {
            batch.put(
                entry_key(group, entry.index),
                entry.write_to_bytes().map_err(|e| e.to_string())?,
            );
        }
        for &(index, _) in old.iter().skip(entries.len()) {
            batch.delete(entry_key(group, index));
        }
        // Raft requires term, vote, log entries, and snapshots to be durable (Ongaro §5.2); commitIndex is volatile
        // except that `validate_raft` requires durable `hard.commit >= truncated`. Skip a second fsync when only
        // volatile `commit` advanced after entries were already fsynced, piggybacking `HARD` onto the next write.
        let hard_must_sync = hard.term != written.hard.term
            || hard.vote != written.hard.vote
            || written.hard.commit < self.truncated.0;
        if !hard_must_sync && batch.ops.is_empty() {
            return Ok(());
        }
        let hard_changed = hard != &written.hard;
        if hard_changed {
            batch.put(
                key(group, HARD),
                hard.write_to_bytes().map_err(|e| e.to_string())?,
            );
        }
        let started = crate::monotonic_now();
        engine.write(batch).map_err(|e| e.to_string())?;
        self.metrics
            .observe(started.elapsed(), entries.len() - same);
        if hard_changed {
            written.hard = hard.clone();
        }
        if snapshot_changed {
            written.snapshot = (meta.index, meta.term, meta.get_conf_state().clone());
        }
        if kept > 0 {
            written.entries.drain(..kept);
        }
        written.entries.truncate(same);
        written
            .entries
            .extend(entries[same..].iter().map(|e| (e.index, e.term)));
        Ok(())
    }
}

/// Whether `engine` holds no log of `group` yet.
pub fn fresh(engine: &dyn StorageEngine, group: u64) -> Result<bool, String> {
    Ok(identity(engine, group)?.is_none())
}

fn holds(engine: &dyn StorageEngine, prefix: Vec<u8>) -> Result<bool, String> {
    let mut keys = engine
        .scan(&KeyRange::prefix(prefix))
        .map_err(|e| e.to_string())?;
    Ok(keys.next().is_some())
}

/// `group`'s identity record, or `None` before its log exists. An engine in the old layout is refused, so its log never
/// passes for an empty one.
fn identity(engine: &dyn StorageEngine, group: u64) -> Result<Option<Vec<u8>>, String> {
    if holds(engine, UNGROUPED.to_vec())? {
        return Err(
            "a write log from before B-65 has no writer group ID and is unsupported; keep the namespace databases and \
             follow \"A refused log\" in docs/spec/raft_writer.md"
                .into(),
        );
    }
    engine.get(&key(group, IDENTITY)).map_err(|e| e.to_string())
}

fn create(
    engine: &dyn StorageEngine,
    group: u64,
    voters: &[String],
    id: u64,
    hard: &HardState,
    snapshot: &Snapshot,
) -> Result<(), String> {
    let mut batch = WriteBatch::default();
    batch.put(key(group, IDENTITY), voters.join("\n").into_bytes());
    batch.put(key(group, SELF), id.to_be_bytes().to_vec());
    batch.put(
        key(group, HARD),
        hard.write_to_bytes().map_err(|e| e.to_string())?,
    );
    batch.put(
        key(group, SNAPSHOT),
        snapshot.write_to_bytes().map_err(|e| e.to_string())?,
    );
    engine.write(batch).map_err(|e| e.to_string())
}

/// Creates the empty log of a node joining the group founded by `voters` as member `id`, which the leader assigned when
/// the operator added it. It holds no entries and votes in nothing until the leader sends it the log or a snapshot.
pub(crate) fn join(
    engine: &dyn StorageEngine,
    group: u64,
    voters: &[String],
    id: u64,
) -> Result<(), String> {
    engine.health().map_err(|e| e.to_string())?;
    if !fresh(engine, group)? {
        return Err("the write log already exists".into());
    }
    if id <= voters.len() as u64 {
        return Err("a joining node cannot take a founding voter's ID".into());
    }
    let mut snapshot = Snapshot::default();
    snapshot
        .mut_metadata()
        .set_conf_state(Membership::founding(voters, &[]).conf());
    create(engine, group, voters, id, &HardState::default(), &snapshot)
}

/// Opens `group`'s local log, or creates it as founding voter `id` (1-based) of `voters` on an empty engine. A log made for
/// another group is refused. Returns this node's member ID with the log.
///
/// A new log starts after `base`, the highest Raft position any namespace database represents: those databases came
/// from an earlier log, and their state is the new log's starting point, as if truncated there.
pub(crate) fn open(
    engine: &dyn StorageEngine,
    group: u64,
    voters: &[String],
    writes: &[String],
    id: u64,
    base: (u64, u64),
    bootstrap: bool,
) -> Result<(u64, Saved<Log>), String> {
    engine.health().map_err(|e| e.to_string())?;
    let founding = Membership::founding(voters, writes);
    let Some(stored) = identity(engine, group)? else {
        if holds(engine, key(group, b""))? {
            return Err("write log has entries without its identity record".into());
        }
        if id == 0 || id > voters.len() as u64 {
            return Err(
                "this node is not a founding voter and has not joined: start it with raft.join and add it (B-67)"
                    .into(),
            );
        }
        if voters.len() > 1 && !bootstrap {
            return Err(
                "the write log is empty: a voter of a group only creates one on the group's first start \
                 (raft.bootstrap); a replaced disk rejoins as a new member with raft.join (B-67)"
                    .into(),
            );
        }
        let mut snapshot = Snapshot::default();
        snapshot.mut_metadata().set_conf_state(founding.conf());
        let mut hard = HardState::default();
        let cut = (base.0 > 0).then(|| pb::Truncation {
            index: base.0,
            term: base.1,
            checkpoints: Vec::new(),
            members: founding.members.values().cloned().collect(),
            next_id: founding.next_id,
        });
        if let Some(cut) = &cut {
            snapshot.mut_metadata().index = cut.index;
            snapshot.mut_metadata().term = cut.term;
            snapshot.set_data(cut.encode_to_vec().into());
            hard.term = cut.term;
            hard.commit = cut.index;
        }
        create(engine, group, voters, id, &hard, &snapshot)?;
        let written = Arc::new(Mutex::new(Written {
            hard: hard.clone(),
            entries: Vec::new(),
            snapshot: (base.0, base.1, founding.conf()),
        }));
        return Ok((
            id,
            Saved {
                disk: Log {
                    group,
                    metrics: LogMetrics::default(),
                    membership: founding,
                    applied: base,
                    truncated: base,
                    cut,
                    written,
                },
                hard,
                entries: Vec::new(),
                snapshot,
            },
        ));
    };
    if stored != voters.join("\n").into_bytes() {
        return Err("write log belongs to another voter configuration".into());
    }
    let id = match engine.get(&key(group, SELF)).map_err(|e| e.to_string())? {
        Some(bytes) => u64::from_be_bytes(
            bytes
                .as_slice()
                .try_into()
                .map_err(|_| "write log member ID is corrupt")?,
        ),
        None => {
            return Err("write log has its identity but no member ID".into());
        }
    };
    let hard = match engine.get(&key(group, HARD)).map_err(|e| e.to_string())? {
        Some(bytes) => HardState::parse_from_bytes(&bytes).map_err(|e| e.to_string())?,
        None => return Err("write log has its identity but no hard state".into()),
    };
    let snapshot = match engine
        .get(&key(group, SNAPSHOT))
        .map_err(|e| e.to_string())?
    {
        Some(bytes) => Snapshot::parse_from_bytes(&bytes).map_err(|e| e.to_string())?,
        None => return Err("write log has its identity but no snapshot".into()),
    };
    let cut = if snapshot.get_metadata().index == 0 {
        None
    } else {
        Some(pb::Truncation::decode(snapshot.data.as_ref()).map_err(|e| e.to_string())?)
    };
    // Without a record the log starts at the founding voters; a record carries the membership it was saved with.
    let membership = cut.as_ref().map_or(founding, Membership::of);
    let point = cut.as_ref().map_or((0, 0), |cut| (cut.index, cut.term));
    let mut entries = Vec::new();
    let mut written = Vec::new();
    for item in engine
        .scan(&KeyRange::prefix(key(group, ENTRY)))
        .map_err(|e| e.to_string())?
    {
        let (stored, bytes) = item.map_err(|e| e.to_string())?;
        let entry = Entry::parse_from_bytes(&bytes).map_err(|e| e.to_string())?;
        if stored != entry_key(group, entry.index) {
            return Err("write log entry stored under another index's key".into());
        }
        written.push((entry.index, entry.term));
        // A crash between saving a truncation record and deleting what it covers leaves those entries; the next
        // persist deletes them.
        if entry.index > point.0 {
            entries.push(entry);
        }
    }
    let meta = snapshot.get_metadata();
    let written = Arc::new(Mutex::new(Written {
        hard: hard.clone(),
        entries: written,
        snapshot: (meta.index, meta.term, meta.get_conf_state().clone()),
    }));
    let saved = Saved {
        disk: Log {
            group,
            metrics: LogMetrics::default(),
            membership,
            // Nothing is applied after a restart: the leader rebuilds from the cutoff.
            applied: point,
            truncated: point,
            written,
            cut,
        },
        hard,
        entries,
        snapshot,
    };
    saved.validate_raft()?;
    Ok((id, saved))
}

/// Whether the group has ever had a member besides one founding voter, so another leader may exist or have existed.
pub(crate) fn grouped(saved: &Saved<Log>) -> bool {
    saved.disk.membership.next_id > 2
        || saved
            .entries
            .iter()
            .any(|entry| entry.get_entry_type() == EntryType::EntryConfChange)
}

/// Whether member `id` is the only voter by the latest configuration in its log. The applied one can be older: a
/// restarted founder replays later changes only after it starts, and must not lead alone meanwhile.
pub(crate) fn alone(saved: &Saved<Log>, id: u64) -> bool {
    saved.disk.conf().voters == [id]
        && !saved
            .entries
            .iter()
            .any(|entry| entry.get_entry_type() == EntryType::EntryConfChange)
}

/// What the leader last heard from each peer: when it answered a packet and its failure domain.
pub(crate) type Heard = Arc<Mutex<BTreeMap<u64, (tokio::time::Instant, String)>>>;

/// The running actor: its log, its input queue and its task.
pub(crate) type Started = (
    Store<Log>,
    mpsc::Sender<Input<Command>>,
    tokio::task::JoinHandle<()>,
);

/// What a member needs besides its log: who founded the group, where it is, and the removal minimum.
pub(crate) struct Local {
    pub(crate) id: u64,
    /// The founding voters, the group's identity on every packet.
    pub(crate) voters: Vec<String>,
    pub(crate) domain: String,
    pub(crate) min_voters: usize,
}

/// Starts the Raft actor for member `local.id`, sending what commits to `events`.
pub(crate) fn start(
    local: Local,
    saved: Saved<Log>,
    engine: Arc<dyn StorageEngine>,
    peers: Option<Arc<Peers>>,
    clock: fn() -> u64,
    events: mpsc::UnboundedSender<Event>,
    status: Arc<RwLock<Leadership>>,
) -> Result<Started, String> {
    let id = local.id;
    let applied = saved.disk.position().0;
    let alone = alone(&saved, id);
    let store = Store(Arc::new(RwLock::new(saved)));
    // A singleton election range removes raft-rs's unseeded random timeout choice. Member IDs grow without bound, so
    // the spread wraps.
    let election = 13 + ((id - 1) % 8) as usize * 3;
    let config = raft::Config {
        id,
        election_tick: 10,
        heartbeat_tick: 2,
        min_election_tick: election,
        max_election_tick: election + 1,
        applied,
        check_quorum: true,
        pre_vote: true,
        max_size_per_msg: 1024 * 1024,
        max_uncommitted_size: 64 * 1024 * 1024,
        max_inflight_msgs: 64,
        max_committed_size_per_ready: 4 * 1024 * 1024,
        ..raft::Config::default()
    };
    let logger = slog::Logger::root(slog::Discard, slog::o!());
    let mut raw = RawNode::new(&config, store.clone(), &logger).map_err(|e| e.to_string())?;
    if alone {
        // Alone, there is nobody to wait for.
        raw.campaign().map_err(|e| e.to_string())?;
    }
    let (input, receiver) = mpsc::channel(1024);
    let mut actor = Actor {
        raw,
        store: store.clone(),
        engine,
        peers,
        input: input.clone(),
        outbound: runtime::Outbound::default(),
        pending: BTreeMap::new(),
        clock,
        stamped: 0,
        role: (false, 0),
        led_since: None,
        heard: Heard::default(),
        invites: Arc::default(),
        local,
        events,
        status,
    };
    actor.connect();
    let task = tokio::spawn(async move {
        if let Err(error) = runtime::run(&mut actor, receiver, TICK).await {
            tracing::error!(%error, "write log stopped");
        }
        actor.fail_pending("write log stopped");
        // A stopped actor leads nothing: a leader still loading a namespace stops retrying.
        actor.status.write().unwrap().leader = 0;
        let _ = actor.events.send(Event::Role {
            leader: false,
            term: actor.role.1,
        });
    });
    Ok((store, input, task))
}

async fn send(
    peers: &Peers,
    voters: &[String],
    address: &str,
    message: Message,
    invite: bool,
) -> Result<String, Status> {
    let channel = peers
        .channel(address, Class::Control)
        .map_err(|error| Status::unavailable(error.to_string()))?;
    let mut client = pb::writer_raft_client::WriterRaftClient::new(channel)
        .max_decoding_message_size(MAX_PACKET)
        .max_encoding_message_size(MAX_PACKET);
    let payload = message
        .write_to_bytes()
        .map_err(|error| Status::internal(error.to_string()))?;
    let ack = peers
        .call(
            address,
            Class::Control,
            RPC_TIMEOUT,
            client.step(pb::WriterPacket {
                voters: voters.to_vec(),
                payload,
                invite,
            }),
        )
        .await?
        .into_inner();
    if ack.voters != voters {
        return Err(Status::permission_denied(
            "write peer has another voter configuration",
        ));
    }
    Ok(ack.failure_domain)
}

/// What a proposal waits for.
enum Waiter {
    Write(Reply),
    Member(MemberReply),
}

struct Actor {
    raw: RawNode<Store<Log>>,
    store: Store<Log>,
    engine: Arc<dyn StorageEngine>,
    peers: Option<Arc<Peers>>,
    input: mpsc::Sender<Input<Command>>,
    outbound: runtime::Outbound,
    /// Proposals by log index, with the term that proposed them.
    pending: BTreeMap<u64, (u64, Waiter)>,
    clock: fn() -> u64,
    /// The last commit time stamped, so stamps never go backwards within a leadership.
    stamped: u64,
    role: (bool, u64),
    /// When this node last became leader: before a reachability window has passed, it has not heard everyone.
    led_since: Option<tokio::time::Instant>,
    heard: Heard,
    /// Learners the leader holds no progress for: packets to them may name a joining node's ID.
    invites: Arc<Mutex<BTreeSet<u64>>>,
    local: Local,
    events: mpsc::UnboundedSender<Event>,
    status: Arc<RwLock<Leadership>>,
}

impl Actor {
    fn fail_pending(&mut self, detail: &str) {
        for (_, (_, waiter)) in std::mem::take(&mut self.pending) {
            match waiter {
                Waiter::Write(reply) => {
                    let _ = reply.send(Err(CommitError::Unavailable(detail.into())));
                }
                Waiter::Member(reply) => {
                    let _ = reply.send(Err(MemberError::Unavailable(detail.into())));
                }
            }
        }
    }

    fn membership(&self) -> Membership {
        self.store.0.read().unwrap().disk.membership.clone()
    }

    /// One outbound queue per other member; rebuilt when the members change, dropping what the old queues held, which
    /// Raft sends again.
    fn connect(&mut self) {
        let Some(peers) = self.peers.clone() else {
            return;
        };
        let others: Vec<u64> = self
            .membership()
            .members
            .into_keys()
            .filter(|id| *id != self.local.id)
            .collect();
        if self
            .outbound
            .queues
            .keys()
            .copied()
            .eq(others.iter().copied())
        {
            return;
        }
        let (store, voters, heard, invites) = (
            self.store.clone(),
            self.local.voters.clone(),
            self.heard.clone(),
            self.invites.clone(),
        );
        self.outbound = runtime::Outbound::start(others, self.input.clone(), move |to, message| {
            let (peers, store, voters, heard) =
                (peers.clone(), store.clone(), voters.clone(), heard.clone());
            let invite = invites.lock().unwrap().contains(&to);
            async move {
                let address = store
                    .0
                    .read()
                    .unwrap()
                    .disk
                    .membership
                    .members
                    .get(&to)
                    .map(|member| member.address.clone());
                let Some(address) = address else {
                    return false;
                };
                match send(&peers, &voters, &address, message, invite).await {
                    Ok(domain) => {
                        heard
                            .lock()
                            .unwrap()
                            .insert(to, (crate::monotonic_now(), domain));
                        true
                    }
                    Err(_) => false,
                }
            }
        });
    }

    fn propose(&mut self, command: Command) {
        let (entry, waiter) = match command {
            Command::Write(mut proposal, reply) => {
                if self.raw.raft.state != StateRole::Leader {
                    let _ = reply.send(Err(CommitError::NotLeader));
                    return;
                }
                // Stamped once here; every voter applies this time, so replays stay identical.
                self.stamped = (self.clock)().max(self.stamped);
                proposal.at = self.stamped;
                let kind = pb::log_entry::Kind::Write(proposal);
                (
                    pb::LogEntry { kind: Some(kind) },
                    Some(Waiter::Write(reply)),
                )
            }
            Command::Truncate(cut) => {
                if self.raw.raft.state != StateRole::Leader {
                    return;
                }
                let kind = pb::log_entry::Kind::Truncation(cut);
                (pb::LogEntry { kind: Some(kind) }, None)
            }
            Command::Member(command, reply) => return self.member(command, reply),
        };
        let proposed = self.raw.propose(Vec::new(), entry.encode_to_vec());
        self.proposed(proposed, waiter);
    }

    fn proposed(&mut self, proposed: raft::Result<()>, waiter: Option<Waiter>) {
        let Some(waiter) = waiter else {
            return;
        };
        match (proposed, waiter) {
            (Ok(()), waiter) => {
                let index = self.raw.raft.raft_log.last_index();
                self.pending.insert(index, (self.raw.raft.term, waiter));
            }
            (Err(error), Waiter::Write(reply)) => {
                let _ = reply.send(Err(match error {
                    raft::Error::ProposalDropped => CommitError::Busy,
                    error => CommitError::Unavailable(error.to_string()),
                }));
            }
            (Err(error), Waiter::Member(reply)) => {
                let _ = reply.send(Err(MemberError::Unavailable(error.to_string())));
            }
        }
    }

    fn propose_change(
        &mut self,
        change_type: ConfChangeType,
        id: u64,
        context: Vec<u8>,
        reply: MemberReply,
    ) {
        // raft-rs would silently turn a second pending change into an empty entry, so it is refused here.
        if self.raw.raft.has_pending_conf() {
            let _ = reply.send(Err(MemberError::Unavailable(
                "an earlier membership change, or this leader's first entry, is not applied yet"
                    .into(),
            )));
            return;
        }
        let mut change = ConfChange::default();
        change.set_change_type(change_type);
        change.node_id = id;
        let proposed = self.raw.propose_conf_change(context, change);
        self.proposed(proposed, Some(Waiter::Member(reply)));
    }

    /// The operator's membership commands with their safety checks (`raft_members.tla`).
    fn member(&mut self, command: MemberCommand, reply: MemberReply) {
        if self.raw.raft.state != StateRole::Leader {
            let _ = reply.send(Err(MemberError::NotLeader));
            return;
        }
        let membership = self.membership();
        let current = || Ok(membership.members.values().cloned().collect());
        let refuse = |reason: String| Err(MemberError::Refused(reason));
        tracing::info!(?command, "write group membership command");
        match command {
            MemberCommand::Add { address, write } => {
                if address.is_empty() {
                    let _ = reply.send(refuse("a member needs its replication address".into()));
                } else if membership.members.values().any(|m| m.address == address) {
                    let _ = reply.send(current());
                } else if membership
                    .members
                    .values()
                    .map(|m| m.encoded_len())
                    .sum::<usize>()
                    + address.len()
                    + write.len()
                    > MAX_PACKET / 4
                {
                    // The membership travels in every snapshot beside a truncation record of up to half a packet.
                    let _ = reply.send(refuse("the members would not fit a Raft snapshot".into()));
                } else {
                    let member = pb::RaftMember {
                        id: membership.next_id,
                        address,
                        write,
                        voter: false,
                        drained: false,
                    };
                    let id = member.id;
                    let context = member.encode_to_vec();
                    self.propose_change(ConfChangeType::AddLearnerNode, id, context, reply);
                }
            }
            MemberCommand::Promote(id) => match membership.members.get(&id) {
                None => {
                    let _ = reply.send(refuse(format!("{id} is not a member")));
                }
                Some(member) if member.voter => {
                    let _ = reply.send(current());
                }
                Some(_) => {
                    let committed = self.raw.raft.raft_log.committed;
                    let matched = self.raw.raft.prs().get(id).map_or(0, |p| p.matched);
                    if matched < committed {
                        let _ = reply.send(refuse(format!(
                            "learner {id} has not caught up: it holds the log through {matched} of {committed} committed"
                        )));
                    } else {
                        self.propose_change(ConfChangeType::AddNode, id, Vec::new(), reply);
                    }
                }
            },
            MemberCommand::Drain(id) => match membership.members.get(&id) {
                Some(member) if member.voter && member.drained => {
                    let _ = reply.send(current());
                }
                // A drain waits like a membership change, so it never lands behind a pending removal of its voter.
                Some(member) if member.voter && self.raw.raft.has_pending_conf() => {
                    let _ = reply.send(Err(MemberError::Unavailable(
                        "an earlier membership change, or this leader's first entry, is not applied yet"
                            .into(),
                    )));
                }
                Some(member) if member.voter => {
                    let kind = pb::log_entry::Kind::Drain(id);
                    let entry = pb::LogEntry { kind: Some(kind) }.encode_to_vec();
                    let proposed = self.raw.propose(Vec::new(), entry);
                    self.proposed(proposed, Some(Waiter::Member(reply)));
                }
                _ => {
                    let _ = reply.send(refuse(format!("{id} is not a voter")));
                }
            },
            MemberCommand::Remove { id, force } => match membership.members.get(&id) {
                None => {
                    let _ = reply.send(current());
                }
                Some(member) if !member.voter => {
                    self.propose_change(ConfChangeType::RemoveNode, id, Vec::new(), reply);
                }
                Some(member) => {
                    let drained = member.drained;
                    match self.removal(&membership, id, drained, force) {
                        Ok(()) => {
                            self.propose_change(ConfChangeType::RemoveNode, id, Vec::new(), reply);
                        }
                        Err(error) => {
                            let _ = reply.send(Err(error));
                        }
                    }
                }
            },
        }
    }

    /// Whether voter `id` may be removed now. Removing the leader first moves leadership to a caught-up voter.
    fn removal(
        &mut self,
        membership: &Membership,
        id: u64,
        drained: bool,
        force: bool,
    ) -> Result<(), MemberError> {
        let remaining: Vec<u64> = membership
            .voters()
            .map(|m| m.id)
            .filter(|v| *v != id)
            .collect();
        minimum(&self.local, &remaining, id)?;
        if id == self.local.id {
            let committed = self.raw.raft.raft_log.committed;
            let prs = self.raw.raft.prs();
            let now = crate::monotonic_now();
            let heard = self.heard.lock().unwrap();
            // Only a voter that answers recently can take over; an offline one may still show enough progress.
            let next = remaining
                .iter()
                .copied()
                .filter(|v| prs.get(*v).is_some_and(|p| p.matched >= committed))
                .filter(|v| heard.get(v).is_some_and(|(at, _)| now - *at < REACHABLE))
                .max_by_key(|v| prs.get(*v).map_or(0, |p| p.matched));
            drop(heard);
            return match next {
                Some(next) => {
                    self.raw.transfer_leader(next);
                    Err(MemberError::Unavailable(format!(
                        "this voter leads; leadership is moving to voter {next}: retry the removal there"
                    )))
                }
                None => Err(MemberError::Refused(
                    "this voter leads and no other reachable voter has caught up to take over"
                        .into(),
                )),
            };
        }
        let now = crate::monotonic_now();
        let settled = self.led_since.is_some_and(|since| now - since >= REACHABLE);
        let heard = self.heard.lock().unwrap().clone();
        removable(&self.local, &remaining, id, drained, force, settled, &heard)
    }

    fn ready(&mut self) -> Result<(), String> {
        while self.raw.has_ready() {
            let (_, _, applied) =
                runtime::advance(&mut self.raw, &self.store, &*self.engine, |messages| {
                    self.outbound.send(messages)
                })?;
            for Applied { entry, kind, conf } in applied {
                if let Some(conf) = conf {
                    self.raw
                        .apply_conf_change(&conf)
                        .map_err(|error| error.to_string())?;
                    if conf.node_id == self.local.id
                        && conf.get_change_type() == ConfChangeType::RemoveNode
                    {
                        tracing::warn!(
                            id = self.local.id,
                            "this node was removed from the write API group"
                        );
                    }
                }
                let waiter = match self.pending.remove(&entry.index) {
                    Some((term, waiter)) if term == entry.term => Some(waiter),
                    Some((_, waiter)) => {
                        // Another leader's entry replaced this proposal.
                        let detail = "leadership changed before the change committed";
                        match waiter {
                            Waiter::Write(reply) => {
                                let _ = reply.send(Err(CommitError::Unavailable(detail.into())));
                            }
                            Waiter::Member(reply) => {
                                let _ = reply.send(Err(MemberError::Unavailable(detail.into())));
                            }
                        }
                        None
                    }
                    None => None,
                };
                let reply = match waiter {
                    Some(Waiter::Write(reply)) => Some(reply),
                    Some(Waiter::Member(reply)) => {
                        let members = self.membership().members.into_values().collect();
                        let _ = reply.send(Ok(members));
                        None
                    }
                    None => None,
                };
                let _ = self
                    .events
                    .send(Event::Entry(entry, kind.map(Box::new), reply));
            }
            // A snapshot can change the members too.
            self.connect();
            let invites = match self.raw.raft.state {
                StateRole::Leader => self
                    .membership()
                    .members
                    .values()
                    .filter(|m| {
                        !m.voter
                            && self
                                .raw
                                .raft
                                .prs()
                                .get(m.id)
                                .is_some_and(|p| p.matched == 0)
                    })
                    .map(|m| m.id)
                    .collect(),
                _ => BTreeSet::new(),
            };
            *self.invites.lock().unwrap() = invites;
            let role = (self.raw.raft.state == StateRole::Leader, self.raw.raft.term);
            *self.status.write().unwrap() = Leadership {
                leader: self.raw.raft.leader_id,
                term: self.raw.raft.term,
            };
            if role != self.role {
                self.role = role;
                self.led_since = role.0.then(crate::monotonic_now);
                let _ = self.events.send(Event::Role {
                    leader: role.0,
                    term: role.1,
                });
            }
            if !role.0 {
                // The caller retries with its idempotency key: the write may still commit under the new leader.
                self.fail_pending("leadership changed before the write committed");
            }
        }
        Ok(())
    }
}

/// A removal never leaves fewer voters than the minimum, forced or not.
fn minimum(local: &Local, remaining: &[u64], id: u64) -> Result<(), MemberError> {
    if remaining.len() < local.min_voters {
        return Err(MemberError::Refused(format!(
            "removing voter {id} would leave {} voters, below the minimum of {}",
            remaining.len(),
            local.min_voters
        )));
    }
    Ok(())
}

/// The checks `force` overrides, for a lost node: voter `id` must be drained or unreachable, and removing it must not
/// leave one failure domain with a majority unless one already had it. `settled` says the leader has led long enough
/// to have heard every reachable peer; `heard` is when each last answered and its failure domain.
fn removable(
    local: &Local,
    remaining: &[u64],
    id: u64,
    drained: bool,
    force: bool,
    settled: bool,
    heard: &BTreeMap<u64, (tokio::time::Instant, String)>,
) -> Result<(), MemberError> {
    if force {
        tracing::warn!(id, drained, "forced removal of a write API voter");
        return Ok(());
    }
    let now = crate::monotonic_now();
    let reachable = |v: u64| heard.get(&v).is_some_and(|(at, _)| now - *at < REACHABLE);
    if !drained && (!settled || reachable(id)) {
        return Err(MemberError::Refused(format!(
            "voter {id} is reachable and not drained: drain it first, or force the removal of a lost node"
        )));
    }
    let domain = |v: u64| -> Option<String> {
        if v == local.id {
            Some(local.domain.clone())
        } else {
            heard.get(&v).map(|(_, domain)| domain.clone())
        }
    };
    let mut after = Vec::new();
    for v in remaining {
        after.push(domain(*v).ok_or_else(|| {
            MemberError::Refused(format!(
                "the failure domain of voter {v} is not known yet: retry once it answers, or force"
            ))
        })?);
    }
    // The removed voter's domain may be unknown: then it counts as its own.
    let mut before: Vec<Option<String>> = after.iter().cloned().map(Some).collect();
    before.push(domain(id));
    if lopsided(after.iter().map(|d| Some(d.as_str())))
        && !lopsided(before.iter().map(Option::as_deref))
    {
        return Err(MemberError::Refused(format!(
            "removing voter {id} would leave one failure domain with a majority of the voters"
        )));
    }
    Ok(())
}

/// Whether one failure domain holds a majority of these voters. An unknown (`None`) or empty domain is its own.
fn lopsided<'a>(domains: impl Iterator<Item = Option<&'a str>>) -> bool {
    let domains: Vec<_> = domains.collect();
    domains
        .iter()
        .flatten()
        .filter(|domain| !domain.is_empty())
        .any(|domain| 2 * domains.iter().filter(|d| **d == Some(*domain)).count() > domains.len())
}

impl runtime::Policy for Actor {
    type Machine = Log;
    type Command = Command;

    fn raw(&mut self) -> &mut RawNode<Store<Log>> {
        &mut self.raw
    }

    fn command(&mut self, command: Command) {
        self.propose(command);
    }

    fn ready(&mut self) -> Result<(), String> {
        Actor::ready(self)
    }
}

/// Whether `caller`'s certificate names the host of `voter`, the address the packet claims to come from.
pub(crate) fn sent_by(caller: &Caller, voter: &str) -> bool {
    caller.has_host(crate::transport::host_of(voter))
}

/// Whether a packet from member `from` may reach this node. A member this node knows must send from its own host; an
/// ID past every one it knows is a member added since, whose packets bring the change. A lower ID that is no member
/// was removed, and its packets are refused, so a removed voter that restarts cannot disturb the group.
fn admit(membership: &Membership, from: u64, caller: Option<&Caller>) -> Result<(), Status> {
    match membership.members.get(&from) {
        Some(member) => {
            if caller.is_some_and(|caller| !sent_by(caller, &member.address)) {
                return Err(Status::permission_denied(
                    "Raft packet sender is not the member it claims to be",
                ));
            }
            Ok(())
        }
        None if from >= membership.next_id => Ok(()),
        None => Err(Status::permission_denied(
            "Raft packet from a member removed from the write API group",
        )),
    }
}

/// Serves Raft traffic from the other members on the replication listener.
pub struct Service {
    pub(crate) id: u64,
    pub(crate) voters: Vec<String>,
    pub(crate) domain: String,
    pub(crate) store: Store<Log>,
    pub(crate) input: mpsc::Sender<Input<Command>>,
}

/// Checks a packet's identity, size and shape, and returns its message.
fn unpack(
    request: Request<pb::WriterPacket>,
    voters: &[String],
) -> Result<(Option<Caller>, Message, bool), Status> {
    let caller = Caller::require_mtls(&request)?;
    if let Some(caller) = &caller {
        caller.require(&["api"], None)?;
    }
    let packet = request.into_inner();
    if packet.voters != voters {
        return Err(Status::permission_denied(
            "write peer has another voter configuration",
        ));
    }
    if packet.payload.len() > MAX_PACKET {
        return Err(Status::invalid_argument("write Raft packet too large"));
    }
    let message = Message::parse_from_bytes(&packet.payload)
        .map_err(|_| Status::invalid_argument("malformed Raft packet"))?;
    if message.from == 0
        || message.to == 0
        || message.from == message.to
        || raft::raw_node::is_local_msg(message.get_msg_type())
        || message.get_msg_type() == MessageType::MsgPropose
    {
        return Err(Status::permission_denied(
            "Raft packet is not between members",
        ));
    }
    Ok((caller, message, packet.invite))
}

#[tonic::async_trait]
impl pb::writer_raft_server::WriterRaft for Service {
    async fn step(
        &self,
        request: Request<pb::WriterPacket>,
    ) -> Result<Response<pb::WriterAck>, Status> {
        let (caller, message, _) = unpack(request, &self.voters)?;
        if message.to != self.id {
            return Err(Status::permission_denied(
                "Raft packet is for another member",
            ));
        }
        let membership = self.store.0.read().unwrap().disk.membership.clone();
        admit(&membership, message.from, caller.as_ref())?;
        let (tx, rx) = oneshot::channel();
        self.input
            .send(Input::Step(message, tx))
            .await
            .map_err(|_| Status::unavailable("write log stopped"))?;
        rx.await
            .map_err(|_| Status::unavailable("write log stopped"))?
            .map_err(Status::unavailable)?;
        Ok(Response::new(pb::WriterAck {
            voters: self.voters.clone(),
            failure_domain: self.domain.clone(),
        }))
    }
}

/// A joining node's replication listener before it has a log: the first invitation from the group names the member ID
/// the leader assigned when the operator added this node. That creates the log; the packet itself is refused, and Raft
/// sends it again once the node runs. Only an invitation counts: the leader sends one only to a learner it holds no
/// progress for, so a blank node at a current member's address never takes over that member's ID and votes.
pub struct Joining {
    group: u64,
    pub(crate) voters: Vec<String>,
    pub(crate) engine: Arc<dyn StorageEngine>,
    pub(crate) joined: Mutex<Option<oneshot::Sender<u64>>>,
}

impl Joining {
    /// Serves until the group names this node's member ID, which the receiver gets once its log exists.
    pub fn new(
        group: u64,
        voters: Vec<String>,
        engine: Arc<dyn StorageEngine>,
    ) -> (Self, oneshot::Receiver<u64>) {
        let (tx, rx) = oneshot::channel();
        let joining = Self {
            group,
            voters,
            engine,
            joined: Mutex::new(Some(tx)),
        };
        (joining, rx)
    }
}

#[tonic::async_trait]
impl pb::writer_raft_server::WriterRaft for Joining {
    async fn step(
        &self,
        request: Request<pb::WriterPacket>,
    ) -> Result<Response<pb::WriterAck>, Status> {
        let (_, message, invite) = unpack(request, &self.voters)?;
        if !invite {
            return Err(Status::failed_precondition(
                "not invited: this blank node joins only as a newly added learner",
            ));
        }
        let mut joined = self.joined.lock().unwrap();
        if let Some(tx) = joined.take() {
            if let Err(error) = join(&*self.engine, self.group, &self.voters, message.to) {
                *joined = Some(tx);
                return Err(Status::failed_precondition(error));
            }
            tracing::info!(id = message.to, "joined the write API group");
            let _ = tx.send(message.to);
        }
        Err(Status::unavailable("joining the write API group"))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/replication/quorum.rs"]
mod tests;
