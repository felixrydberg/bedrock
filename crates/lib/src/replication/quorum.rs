//! The write API's Raft group (#75 / B-09b, `docs/spec/raft_writer.tla`): fixed voters, a local fsynced log, and a
//! single leader. This layer only orders and fsyncs log entries; the leader's [`super::writer`] applies them, assigning
//! namespace revisions, and persists them through B-11. Followers keep the log and apply nothing: a new leader rebuilds
//! from the namespace databases and replays the log after the truncation cutoff.
//!
//! The local log is one engine: the hard state, the latest truncation record (as the Raft snapshot) and one key per
//! entry. Only changed entries are rewritten.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use prost::Message as _;
use protobuf::Message as _;
use raft::eraftpb::{ConfState, Entry, EntryType, HardState, Message, MessageType, Snapshot};
use raft::{RawNode, StateRole};
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use super::pb;
use super::raft::{self as runtime, Input, Machine, Saved, Store};
use super::writer::CommitError;
use crate::storage::{KeyRange, StorageEngine, WriteBatch};
use crate::transport::{Caller, Class, Peers};

const IDENTITY: &[u8] = b"raft/identity";
const HARD: &[u8] = b"raft/hard";
const SNAPSHOT: &[u8] = b"raft/snapshot";
const ENTRY: &[u8] = b"raft/e/";
/// The largest Raft packet: a bulk of up to `MAX_BULK_BYTES` plus framing, with room for a batch of small entries.
pub const MAX_PACKET: usize = 16 * 1024 * 1024;
const RPC_TIMEOUT: Duration = Duration::from_secs(3);
/// One Raft tick. Elections take 10 to 20 ticks, depending on the voter ID.
pub const TICK: Duration = Duration::from_millis(100);

fn entry_key(index: u64) -> Vec<u8> {
    [ENTRY, &index.to_be_bytes()].concat()
}

/// The answer to a write, sent once the leader has applied it.
pub(crate) type Reply = oneshot::Sender<Result<u64, CommitError>>;

/// What the applier hears from the Raft layer, in log order.
pub(crate) enum Event {
    /// A committed entry, with the waiting caller if this node proposed it in that term.
    Entry(Entry, Option<Reply>),
    /// This node became leader in `term`, or stopped leading.
    Role { leader: bool, term: u64 },
}

/// A command for the Raft actor.
pub(crate) enum Command {
    Write(pb::Proposal, Reply),
    Truncate(pb::Truncation),
}

/// Who leads in which term, for leader hints and the writer's own leadership check. 0 is no known leader.
#[derive(Clone, Copy, Default)]
pub(crate) struct Leadership {
    pub(crate) leader: u64,
    pub(crate) term: u64,
}

/// The durable Raft state machine: only log bookkeeping and the latest truncation record.
#[derive(Clone, Debug)]
pub(crate) struct Log {
    voters: u64,
    applied: (u64, u64),
    truncated: (u64, u64),
    /// The latest committed truncation record, which is also the Raft snapshot.
    pub(crate) cut: Option<pb::Truncation>,
    /// The `(index, term)` of every entry on disk, so a persist rewrites only what changed.
    written: Vec<(u64, u64)>,
    written_snapshot: (u64, u64),
}

fn conf(voters: u64) -> ConfState {
    let mut state = ConfState::default();
    state.set_voters((1..=voters).collect());
    state
}

impl Machine for Log {
    type Applied = Entry;

    fn conf(&self) -> ConfState {
        conf(self.voters)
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

    /// A lagging follower installs the truncation record: it keeps no namespace state to restore.
    fn restore(&mut self, snapshot: &Snapshot) -> Result<(), String> {
        let cut = pb::Truncation::decode(snapshot.data.as_ref()).map_err(|e| e.to_string())?;
        let meta = snapshot.get_metadata();
        if cut.index != meta.index || cut.term != meta.term {
            return Err("truncation snapshot metadata mismatch".into());
        }
        if (meta.index, meta.term) > self.applied {
            self.applied = (meta.index, meta.term);
        }
        self.cut = Some(cut);
        Ok(())
    }

    fn apply(&mut self, entry: &Entry, results: &mut Vec<Entry>) -> Result<(), String> {
        if entry.index <= self.applied.0 {
            return Ok(());
        }
        if entry.index != self.applied.0 + 1 || entry.get_entry_type() != EntryType::EntryNormal {
            return Err("invalid committed write log entry".into());
        }
        if !entry.data.is_empty() {
            let decoded = pb::LogEntry::decode(entry.data.as_ref()).map_err(|e| e.to_string())?;
            match decoded.kind {
                Some(pb::log_entry::Kind::Write(_)) => {}
                Some(pb::log_entry::Kind::Truncation(cut)) => {
                    let current = self.cut.as_ref().map_or(0, |cut| cut.index);
                    if cut.index >= entry.index {
                        return Err("truncation record past its own entry".into());
                    }
                    // A stale record is ignored: a newer one already covers it.
                    if cut.index > current {
                        self.cut = Some(cut);
                    }
                }
                None => return Err("write log entry has no kind".into()),
            }
        }
        results.push(entry.clone());
        self.applied = (entry.index, entry.term);
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, String> {
        Ok(self
            .cut
            .as_ref()
            .map(|cut| cut.encode_to_vec())
            .unwrap_or_default())
    }

    fn persist(
        &mut self,
        hard: &HardState,
        entries: &[Entry],
        snapshot: &Snapshot,
        engine: &dyn StorageEngine,
    ) -> Result<(), String> {
        let mut batch = WriteBatch::default();
        batch.put(HARD, hard.write_to_bytes().map_err(|e| e.to_string())?);
        let meta = snapshot.get_metadata();
        if (meta.index, meta.term) != self.written_snapshot {
            batch.put(
                SNAPSHOT,
                snapshot.write_to_bytes().map_err(|e| e.to_string())?,
            );
        }
        let first = self.truncated.0 + 1;
        // Truncated entries go, then every changed or removed one.
        let kept = self.written.partition_point(|&(index, _)| index < first);
        if kept > 0 {
            batch.delete_range(KeyRange {
                start: entry_key(0),
                end: Some(entry_key(first)),
            });
        }
        let old = &self.written[kept..];
        let same = old
            .iter()
            .zip(entries)
            .take_while(|((index, term), entry)| *index == entry.index && *term == entry.term)
            .count();
        for entry in &entries[same..] {
            batch.put(
                entry_key(entry.index),
                entry.write_to_bytes().map_err(|e| e.to_string())?,
            );
        }
        for &(index, _) in old.iter().skip(entries.len()) {
            batch.delete(entry_key(index));
        }
        engine.write(batch).map_err(|e| e.to_string())?;
        self.written = entries.iter().map(|e| (e.index, e.term)).collect();
        self.written_snapshot = (meta.index, meta.term);
        Ok(())
    }
}

/// Whether `engine` holds no log yet.
pub(crate) fn fresh(engine: &dyn StorageEngine) -> Result<bool, String> {
    Ok(engine.get(IDENTITY).map_err(|e| e.to_string())?.is_none())
}

/// Opens the local log, or creates it for `voters` on an empty engine. A log made for other voters is refused.
///
/// A new log starts after `base`, the highest Raft position any namespace database represents: those databases came
/// from an earlier log, and their state is the new log's starting point, as if truncated there.
pub(crate) fn open(
    engine: &dyn StorageEngine,
    voters: &[String],
    base: (u64, u64),
    bootstrap: bool,
) -> Result<Saved<Log>, String> {
    engine.health().map_err(|e| e.to_string())?;
    let identity = voters.join("\n").into_bytes();
    let count = voters.len() as u64;
    let Some(stored) = engine.get(IDENTITY).map_err(|e| e.to_string())? else {
        if engine
            .scan(&KeyRange::prefix(b"raft/".to_vec()))
            .map_err(|e| e.to_string())?
            .next()
            .is_some()
        {
            return Err("write log has entries without its identity record".into());
        }
        if voters.len() > 1 && !bootstrap {
            return Err(
                "the write log is empty: a voter of a group only creates one on the group's first start \
                 (raft.bootstrap); a replaced disk needs a membership change (B-67)"
                    .into(),
            );
        }
        let mut snapshot = Snapshot::default();
        snapshot.mut_metadata().set_conf_state(conf(count));
        let mut hard = HardState::default();
        let cut = (base.0 > 0).then(|| pb::Truncation {
            index: base.0,
            term: base.1,
            voters: voters.to_vec(),
            checkpoints: Vec::new(),
        });
        if let Some(cut) = &cut {
            snapshot.mut_metadata().index = cut.index;
            snapshot.mut_metadata().term = cut.term;
            snapshot.set_data(cut.encode_to_vec().into());
            hard.term = cut.term;
            hard.commit = cut.index;
        }
        let mut batch = WriteBatch::default();
        batch.put(IDENTITY, identity);
        batch.put(HARD, hard.write_to_bytes().map_err(|e| e.to_string())?);
        batch.put(
            SNAPSHOT,
            snapshot.write_to_bytes().map_err(|e| e.to_string())?,
        );
        engine.write(batch).map_err(|e| e.to_string())?;
        return Ok(Saved {
            disk: Log {
                voters: count,
                applied: base,
                truncated: base,
                cut,
                written: Vec::new(),
                written_snapshot: base,
            },
            hard,
            entries: Vec::new(),
            snapshot,
        });
    };
    if stored != identity {
        return Err("write log belongs to another voter configuration".into());
    }
    let hard = match engine.get(HARD).map_err(|e| e.to_string())? {
        Some(bytes) => HardState::parse_from_bytes(&bytes).map_err(|e| e.to_string())?,
        None => return Err("write log has its identity but no hard state".into()),
    };
    let snapshot = match engine.get(SNAPSHOT).map_err(|e| e.to_string())? {
        Some(bytes) => Snapshot::parse_from_bytes(&bytes).map_err(|e| e.to_string())?,
        None => {
            let mut snapshot = Snapshot::default();
            snapshot.mut_metadata().set_conf_state(conf(count));
            snapshot
        }
    };
    let cut = if snapshot.get_metadata().index == 0 {
        None
    } else {
        Some(pb::Truncation::decode(snapshot.data.as_ref()).map_err(|e| e.to_string())?)
    };
    let point = cut.as_ref().map_or((0, 0), |cut| (cut.index, cut.term));
    let mut entries = Vec::new();
    let mut written = Vec::new();
    for item in engine
        .scan(&KeyRange::prefix(ENTRY.to_vec()))
        .map_err(|e| e.to_string())?
    {
        let (key, bytes) = item.map_err(|e| e.to_string())?;
        let entry = Entry::parse_from_bytes(&bytes).map_err(|e| e.to_string())?;
        if key[..] != entry_key(entry.index)[..] {
            return Err("write log entry stored under another index's key".into());
        }
        written.push((entry.index, entry.term));
        // A crash between saving a truncation record and deleting what it covers leaves those entries; the next
        // persist deletes them.
        if entry.index > point.0 {
            entries.push(entry);
        }
    }
    let saved = Saved {
        disk: Log {
            voters: count,
            // Nothing is applied after a restart: the leader rebuilds from the cutoff.
            applied: point,
            truncated: point,
            written,
            written_snapshot: (snapshot.get_metadata().index, snapshot.get_metadata().term),
            cut,
        },
        hard,
        entries,
        snapshot,
    };
    saved.validate_raft()?;
    Ok(saved)
}

/// The running actor: its log, its input queue and its task.
pub(crate) type Started = (
    Store<Log>,
    mpsc::Sender<Input<Command>>,
    tokio::task::JoinHandle<()>,
);

/// Starts the Raft actor for voter `id` (1-based) of `voters`, sending what commits to `events`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start(
    id: u64,
    voters: Vec<String>,
    saved: Saved<Log>,
    engine: Arc<dyn StorageEngine>,
    peers: Option<Arc<Peers>>,
    clock: fn() -> u64,
    events: mpsc::UnboundedSender<Event>,
    status: Arc<RwLock<Leadership>>,
) -> Result<Started, String> {
    let applied = saved.disk.position().0;
    let store = Store(Arc::new(RwLock::new(saved)));
    // A singleton election range removes raft-rs's unseeded random timeout choice.
    let election = 10 + id as usize * 3;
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
    if voters.len() == 1 {
        // Alone, there is nobody to wait for.
        raw.campaign().map_err(|e| e.to_string())?;
    }
    let (input, receiver) = mpsc::channel(1024);
    let outbound = match peers {
        Some(peers) => {
            let voters = voters.clone();
            runtime::Outbound::start(
                (1..=voters.len() as u64).filter(|to| *to != id),
                input.clone(),
                move |to, message| {
                    let (peers, voters) = (peers.clone(), voters.clone());
                    async move { send(&peers, &voters, to, message).await.is_ok() }
                },
            )
        }
        None => runtime::Outbound::default(),
    };
    let mut actor = Actor {
        raw,
        store: store.clone(),
        engine,
        outbound,
        pending: BTreeMap::new(),
        clock,
        stamped: 0,
        role: (false, 0),
        events,
        status,
    };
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

async fn send(peers: &Peers, voters: &[String], to: u64, message: Message) -> Result<(), Status> {
    let address = &voters[to as usize - 1];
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
            }),
        )
        .await?
        .into_inner();
    if ack.voters != voters {
        return Err(Status::permission_denied(
            "write peer has another voter configuration",
        ));
    }
    Ok(())
}

struct Actor {
    raw: RawNode<Store<Log>>,
    store: Store<Log>,
    engine: Arc<dyn StorageEngine>,
    outbound: runtime::Outbound,
    /// Proposals by log index, with the term that proposed them.
    pending: BTreeMap<u64, (u64, Reply)>,
    clock: fn() -> u64,
    /// The last commit time stamped, so stamps never go backwards within a leadership.
    stamped: u64,
    role: (bool, u64),
    events: mpsc::UnboundedSender<Event>,
    status: Arc<RwLock<Leadership>>,
}

impl Actor {
    fn fail_pending(&mut self, detail: &str) {
        for (_, (_, reply)) in std::mem::take(&mut self.pending) {
            let _ = reply.send(Err(CommitError::Unavailable(detail.into())));
        }
    }

    fn propose(&mut self, command: Command) {
        let (entry, reply) = match command {
            Command::Write(mut proposal, reply) => {
                if self.raw.raft.state != StateRole::Leader {
                    let _ = reply.send(Err(CommitError::NotLeader));
                    return;
                }
                // Stamped once here; every voter applies this time, so replays stay identical.
                self.stamped = (self.clock)().max(self.stamped);
                proposal.at = self.stamped;
                let kind = pb::log_entry::Kind::Write(proposal);
                (pb::LogEntry { kind: Some(kind) }, Some(reply))
            }
            Command::Truncate(cut) => {
                if self.raw.raft.state != StateRole::Leader {
                    return;
                }
                let kind = pb::log_entry::Kind::Truncation(cut);
                (pb::LogEntry { kind: Some(kind) }, None)
            }
        };
        match self.raw.propose(Vec::new(), entry.encode_to_vec()) {
            Ok(()) => {
                if let Some(reply) = reply {
                    let index = self.raw.raft.raft_log.last_index();
                    self.pending.insert(index, (self.raw.raft.term, reply));
                }
            }
            Err(error) => {
                if let Some(reply) = reply {
                    let _ = reply.send(Err(match error {
                        raft::Error::ProposalDropped => CommitError::Busy,
                        error => CommitError::Unavailable(error.to_string()),
                    }));
                }
            }
        }
    }

    fn ready(&mut self) -> Result<(), String> {
        while self.raw.has_ready() {
            let (_, _, applied) =
                runtime::advance(&mut self.raw, &self.store, &*self.engine, |messages| {
                    self.outbound.send(messages)
                })?;
            for entry in applied {
                let reply = match self.pending.remove(&entry.index) {
                    Some((term, reply)) if term == entry.term => Some(reply),
                    Some((_, reply)) => {
                        // Another leader's entry replaced this proposal.
                        let _ = reply.send(Err(CommitError::Unavailable(
                            "leadership changed before the write committed".into(),
                        )));
                        None
                    }
                    None => None,
                };
                let _ = self.events.send(Event::Entry(entry, reply));
            }
            let role = (self.raw.raft.state == StateRole::Leader, self.raw.raft.term);
            *self.status.write().unwrap() = Leadership {
                leader: self.raw.raft.leader_id,
                term: self.raw.raft.term,
            };
            if role != self.role {
                self.role = role;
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

/// Serves Raft traffic from the other voters on the replication listener.
pub struct Service {
    pub(crate) id: u64,
    pub(crate) voters: Vec<String>,
    pub(crate) input: mpsc::Sender<Input<Command>>,
}

#[tonic::async_trait]
impl pb::writer_raft_server::WriterRaft for Service {
    async fn step(
        &self,
        request: Request<pb::WriterPacket>,
    ) -> Result<Response<pb::WriterAck>, Status> {
        #[cfg(not(madsim))]
        let caller =
            Some(Caller::of(&request).cloned().ok_or_else(|| {
                Status::unauthenticated("write Raft traffic requires mutual TLS")
            })?);
        #[cfg(madsim)]
        let caller = Caller::of(&request).cloned();
        if let Some(caller) = &caller {
            caller.require(&["api"], None)?;
        }
        let packet = request.into_inner();
        if packet.voters != self.voters {
            return Err(Status::permission_denied(
                "write peer has another voter configuration",
            ));
        }
        if packet.payload.len() > MAX_PACKET {
            return Err(Status::invalid_argument("write Raft packet too large"));
        }
        let message = Message::parse_from_bytes(&packet.payload)
            .map_err(|_| Status::invalid_argument("malformed Raft packet"))?;
        if message.to != self.id
            || message.from == self.id
            || message.from == 0
            || message.from > self.voters.len() as u64
            || raft::raw_node::is_local_msg(message.get_msg_type())
            || message.get_msg_type() == MessageType::MsgPropose
        {
            return Err(Status::permission_denied(
                "Raft packet is not between configured voters",
            ));
        }
        if let Some(caller) = &caller
            && !sent_by(caller, &self.voters[message.from as usize - 1])
        {
            return Err(Status::permission_denied(
                "Raft packet sender is not the voter it claims to be",
            ));
        }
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
        }))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/replication/quorum.rs"]
mod tests;
