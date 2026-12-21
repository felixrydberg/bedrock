//! Raft storage and durable Ready processing, independent of the state machine: each cell's control authority (fixed
//! voters) and the write API (#75 / B-09b, voters changed by operator command in #108 / B-67) supply their own
//! [`Machine`].

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use protobuf::Message as _;
use raft::eraftpb::{ConfState, Entry, HardState, Message, MessageType, Snapshot};
use raft::{GetEntriesContext, RawNode, Storage};
use tokio::sync::{mpsc, oneshot};

use crate::storage::StorageEngine;

/// Commands and admission policy belong to the owner; Raft traffic uses the same actor queue.
pub enum Input<C> {
    Step(Message, oneshot::Sender<Result<(), String>>),
    Command(C),
    Sent { to: u64, snapshot: bool, ok: bool },
}

/// The owner publishes durable outcomes and leadership changes in `ready`.
pub trait Policy {
    type Machine: Machine;
    type Command;

    fn raw(&mut self) -> &mut RawNode<Store<Self::Machine>>;
    fn command(&mut self, command: Self::Command);
    fn ready(&mut self) -> Result<(), String>;
}

/// Maximum queued inputs drained into a single Ready pass to enable group commit without starving ticks.
const MAX_INPUT_BATCH: usize = 64;

type StepReply = (oneshot::Sender<Result<(), String>>, Result<(), String>);

/// Apply one input to `policy`, collecting any `Step` reply to acknowledge only after `ready()` succeeds.
fn handle_input<P: Policy>(
    policy: &mut P,
    input: Input<P::Command>,
    step_replies: &mut Vec<StepReply>,
) {
    match input {
        Input::Step(message, reply) => {
            let stepped = policy
                .raw()
                .step(message)
                .map_err(|error| error.to_string());
            step_replies.push((reply, stepped));
        }
        Input::Command(command) => {
            policy.command(command);
        }
        Input::Sent { to, snapshot, ok } => {
            if snapshot {
                policy.raw().report_snapshot(
                    to,
                    if ok {
                        raft::SnapshotStatus::Finish
                    } else {
                        raft::SnapshotStatus::Failure
                    },
                );
            } else if !ok {
                policy.raw().report_unreachable(to);
            }
        }
    }
}

/// Drive a Raft actor, acknowledging inbound steps only after Ready processing.
pub async fn run<P: Policy>(
    policy: &mut P,
    mut receiver: mpsc::Receiver<Input<P::Command>>,
    tick_period: Duration,
) -> Result<(), String> {
    let mut tick = tokio::time::interval(tick_period);
    let mut step_replies = Vec::new();
    policy.ready()?;
    loop {
        tokio::select! {
            biased;
            _ = tick.tick() => {
                policy.raw().tick();
                policy.ready()?;
            },
            input = receiver.recv() => match input {
                None => return Ok(()),
                Some(first) => {
                    step_replies.clear();
                    handle_input(policy, first, &mut step_replies);
                    for _ in 1..MAX_INPUT_BATCH {
                        match receiver.try_recv() {
                            Ok(next) => handle_input(policy, next, &mut step_replies),
                            Err(_) => break,
                        }
                    }
                    policy.ready()?;
                    for (reply, stepped) in step_replies.drain(..) {
                        let _ = reply.send(stepped);
                    }
                }
            }
        }
    }
}

/// One bounded, ordered queue per peer. Dropping the owner cancels every worker.
#[derive(Default)]
pub struct Outbound {
    pub queues: BTreeMap<u64, mpsc::Sender<Message>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Outbound {
    pub fn start<C, F, Fut>(
        peers: impl IntoIterator<Item = u64>,
        input: mpsc::Sender<Input<C>>,
        send: F,
    ) -> Self
    where
        C: Send + 'static,
        F: Fn(u64, Message) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = bool> + Send + 'static,
    {
        let mut outbound = Self::default();
        for to in peers {
            let (tx, mut rx) = mpsc::channel::<Message>(256);
            outbound.queues.insert(to, tx);
            let (input, send) = (input.clone(), send.clone());
            outbound.tasks.push(tokio::spawn(async move {
                while let Some(message) = rx.recv().await {
                    let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
                    let ok = send(to, message).await;
                    if (snapshot || !ok)
                        && input.send(Input::Sent { to, snapshot, ok }).await.is_err()
                    {
                        break;
                    }
                }
            }));
        }
        outbound
    }

    pub fn send(&self, mut messages: Vec<Message>) -> Vec<(u64, bool)> {
        // Stable sorting preserves each peer's order and removes map iteration from delivery order.
        messages.sort_by_key(|message| message.to);
        let mut failed = Vec::new();
        for message in messages {
            let to = message.to;
            let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
            if self
                .queues
                .get(&to)
                .is_none_or(|tx| tx.try_send(message).is_err())
            {
                failed.push((to, snapshot));
            }
        }
        failed
    }
}

impl Drop for Outbound {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// The owner validates/applies commands and encodes its durable envelope. `persist` must
/// atomically save the machine, its applied position, and all supplied Raft state.
pub trait Machine: Clone {
    type Applied;

    /// The voters and learners as of the applied position, which the snapshot carries too.
    fn conf(&self) -> ConfState;
    /// Whether a durable vote for `id` is plausible. A machine whose voters change may have voted for a node it has not
    /// yet applied the promotion of.
    fn valid_vote(&self, id: u64) -> bool {
        self.conf().get_voters().contains(&id)
    }
    fn position(&self) -> (u64, u64);
    fn truncated(&self) -> (u64, u64);
    fn truncate(&mut self, index: u64, term: u64);
    /// The applied index and term the Raft snapshot stands for. A machine whose snapshot is its whole applied state
    /// uses its position.
    fn snapshot_point(&self) -> (u64, u64) {
        self.position()
    }
    /// The index the log may be truncated through now. By default the applied position less 64 entries, once 256
    /// are applied past the last truncation.
    fn compact_to(&self) -> Option<u64> {
        let applied = self.position().0;
        (applied.saturating_sub(self.truncated().0) >= 256).then(|| applied - 64)
    }
    fn restore(&mut self, snapshot: &Snapshot) -> Result<(), String>;
    fn apply(&mut self, entry: &Entry, results: &mut Vec<Self::Applied>) -> Result<(), String>;
    fn snapshot(&self) -> Result<Vec<u8>, String>;
    fn persist(
        &mut self,
        hard: &HardState,
        entries: &[Entry],
        snapshot: &Snapshot,
        engine: &dyn StorageEngine,
    ) -> Result<(), String>;
}

#[derive(Clone, Debug)]
pub struct Saved<M> {
    pub disk: M,
    pub hard: HardState,
    pub entries: Vec<Entry>,
    pub snapshot: Snapshot,
}

impl<M: Machine> Saved<M> {
    fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.disk.truncated().0, |entry| entry.index)
    }

    /// Whether the whole log is applied, the part not known to be committed included. False before the first entry.
    pub fn current(&self) -> bool {
        let applied = self.disk.position().0;
        applied > 0 && applied == self.last_index()
    }

    pub fn persist(&mut self, engine: &dyn StorageEngine) -> Result<(), String> {
        self.disk
            .persist(&self.hard, &self.entries, &self.snapshot, engine)
    }

    /// Validate the log and durable positions before exposing them to Raft.
    pub fn validate_raft(&self) -> Result<(), String> {
        let (applied, term) = self.disk.position();
        let (point, point_term) = self.disk.snapshot_point();
        let (truncated, truncated_term) = self.disk.truncated();
        let voters = self.disk.conf();
        let meta = self.snapshot.get_metadata();
        if meta.get_conf_state() != &voters || meta.index != point || meta.term != point_term {
            return Err("Raft snapshot metadata mismatch".into());
        }
        if truncated > applied
            || (truncated == 0) != (truncated_term == 0)
            || truncated_term > term
            || self.hard.commit < applied
            || self.hard.term < term
            || (self.hard.vote != 0 && !self.disk.valid_vote(self.hard.vote))
        {
            return Err("invalid Raft durable progress".into());
        }
        for (offset, entry) in self.entries.iter().enumerate() {
            if entry.index != truncated + offset as u64 + 1
                || entry.term == 0
                || entry.term > self.hard.term
            {
                return Err("invalid Raft log prefix".into());
            }
        }
        if !self.entries.is_sorted_by(|a, b| a.term <= b.term) {
            return Err("Raft log terms regressed".into());
        }
        if self.hard.commit > self.last_index() {
            return Err("Raft commit exceeds durable log".into());
        }
        Ok(())
    }
}

/// Rebuilds the snapshot when its point or the configuration moved.
fn refresh_snapshot_for<M: Machine>(disk: &M, current: &mut Snapshot) -> Result<(), String> {
    let (index, term) = disk.snapshot_point();
    let meta = current.get_metadata();
    if index == 0
        || ((meta.index, meta.term) == (index, term) && meta.get_conf_state() == &disk.conf())
    {
        return Ok(());
    }
    let payload = disk.snapshot()?;
    let mut snapshot = Snapshot::default();
    snapshot.mut_metadata().index = index;
    snapshot.mut_metadata().term = term;
    snapshot.mut_metadata().set_conf_state(disk.conf());
    snapshot.set_data(payload.into());
    *current = snapshot;
    Ok(())
}

/// Raft reads only the last synchronously persisted state, including a real state-machine snapshot.
#[derive(Clone)]
pub struct Store<M: Machine>(pub Arc<RwLock<Saved<M>>>);

impl<M: Machine> Storage for Store<M> {
    fn initial_state(&self) -> raft::Result<raft::RaftState> {
        let s = self.0.read().unwrap();
        Ok(raft::RaftState::new(s.hard.clone(), s.disk.conf()))
    }
    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let s = self.0.read().unwrap();
        if high < low {
            return Err(raft::Error::Store(raft::StorageError::Unavailable));
        }
        if low <= s.disk.truncated().0 {
            return Err(raft::Error::Store(raft::StorageError::Compacted));
        }
        let start = (low - s.disk.truncated().0 - 1) as usize;
        let end = (high - s.disk.truncated().0 - 1) as usize;
        let Some(entries) = s.entries.get(start..end) else {
            return Err(raft::Error::Store(raft::StorageError::Unavailable));
        };
        let mut bytes = 0_u64;
        let limit = max_size.into().unwrap_or(u64::MAX);
        Ok(entries
            .iter()
            .enumerate()
            .take_while(|(i, e)| {
                bytes = bytes.saturating_add(e.compute_size() as u64);
                *i == 0 || bytes <= limit
            })
            .map(|(_, e)| e.clone())
            .collect())
    }
    fn term(&self, index: u64) -> raft::Result<u64> {
        let s = self.0.read().unwrap();
        if index == s.disk.truncated().0 {
            return Ok(s.disk.truncated().1);
        }
        if index < s.disk.truncated().0 {
            return Err(raft::Error::Store(raft::StorageError::Compacted));
        }
        s.entries
            .get((index - s.disk.truncated().0 - 1) as usize)
            .map(|e| e.term)
            .ok_or(raft::Error::Store(raft::StorageError::Unavailable))
    }
    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.0.read().unwrap().disk.truncated().0 + 1)
    }
    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.0.read().unwrap().last_index())
    }
    fn snapshot(&self, requested: u64, _: u64) -> raft::Result<Snapshot> {
        let s = self.0.read().unwrap();
        if s.snapshot.get_metadata().index < requested {
            return Err(raft::Error::Store(
                raft::StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        Ok(s.snapshot.clone())
    }
}

/// Process one Ready without publishing apply outcomes until all persistence succeeds.
/// Sends retain their original position relative to Ready/LightReady persistence.
pub fn advance<M: Machine>(
    raw: &mut RawNode<Store<M>>,
    store: &Store<M>,
    engine: &dyn StorageEngine,
    mut send: impl FnMut(Vec<Message>) -> Vec<(u64, bool)>,
) -> Result<(u64, u64, Vec<M::Applied>), String> {
    let mut ready = raw.ready();
    let before_applied = store.0.read().unwrap().disk.position().0;
    let mut applied = Vec::new();
    let durable = ready.snapshot().get_metadata().index != 0
        || ready.hs().is_some()
        || !ready.entries().is_empty()
        || !ready.committed_entries().is_empty();
    if durable {
        let mut guard = store.0.write().unwrap();
        let mut next_disk = guard.disk.clone();
        let mut next_hard = guard.hard.clone();
        let mut next_snapshot = guard.snapshot.clone();
        let protected_commit = next_hard.commit.max(ready.snapshot().get_metadata().index);
        let prev_len = guard.entries.len();
        let mut old_entries: Option<Vec<Entry>> = None;
        let mut replaced: Vec<Entry> = Vec::new();
        let outcome = (|| -> Result<(), String> {
            let snapshot = ready.snapshot();
            if snapshot.get_metadata().index != 0 {
                next_disk.restore(snapshot)?;
                if snapshot.get_metadata().get_conf_state() != &next_disk.conf() {
                    return Err("snapshot voter configuration mismatch".into());
                }
                next_disk.truncate(snapshot.get_metadata().index, snapshot.get_metadata().term);
                old_entries = Some(std::mem::take(&mut guard.entries));
                next_snapshot = snapshot.clone();
            }
            if let Some(hard) = ready.hs() {
                next_hard = hard.clone();
            }
            for entry in ready.entries() {
                if entry.index <= next_disk.truncated().0 {
                    continue;
                }
                let offset = (entry.index - next_disk.truncated().0 - 1) as usize;
                if offset > guard.entries.len() {
                    return Err("Raft append leaves a log gap".into());
                }
                if entry.index <= protected_commit
                    && guard.entries.get(offset).is_some_and(|old| old != entry)
                {
                    return Err("Raft overwrote committed history".into());
                }
                let kept = prev_len - replaced.len();
                if old_entries.is_none() && offset < kept {
                    let mut prefix: Vec<Entry> = guard.entries.drain(offset..kept).collect();
                    prefix.append(&mut replaced);
                    replaced = prefix;
                    guard.entries.truncate(offset);
                } else if offset < guard.entries.len() {
                    guard.entries.truncate(offset);
                }
                guard.entries.push(entry.clone());
            }
            for entry in ready.take_committed_entries() {
                next_disk.apply(&entry, &mut applied)?;
            }
            refresh_snapshot_for(&next_disk, &mut next_snapshot)?;
            next_disk.persist(&next_hard, &guard.entries, &next_snapshot, engine)
        })();
        match outcome {
            Ok(()) => {
                guard.disk = next_disk;
                guard.hard = next_hard;
                guard.snapshot = next_snapshot;
            }
            Err(error) => {
                if let Some(old) = old_entries {
                    guard.entries = old;
                } else {
                    guard.entries.truncate(prev_len - replaced.len());
                    guard.entries.extend(replaced);
                }
                return Err(error);
            }
        }
    }
    let mut messages = ready.take_messages();
    messages.extend(ready.take_persisted_messages());
    let mut failed_sends = send(messages);
    let mut light = raw.advance(ready);
    let entries = light.take_committed_entries();
    if light.commit_index().is_some() || !entries.is_empty() {
        let mut guard = store.0.write().unwrap();
        let mut next_disk = guard.disk.clone();
        let mut next_hard = guard.hard.clone();
        let mut next_snapshot = guard.snapshot.clone();
        if let Some(commit) = light.commit_index() {
            next_hard.commit = commit;
        }
        for entry in entries {
            next_disk.apply(&entry, &mut applied)?;
        }
        refresh_snapshot_for(&next_disk, &mut next_snapshot)?;
        next_disk.persist(&next_hard, &guard.entries, &next_snapshot, engine)?;
        guard.disk = next_disk;
        guard.hard = next_hard;
        guard.snapshot = next_snapshot;
    }
    failed_sends.extend(send(light.take_messages()));
    let index = store.0.read().unwrap().disk.position().0;
    raw.advance_apply_to(index);
    // RawNode cannot be mutated while a Ready is outstanding, even to report a full outbound queue.
    for (to, snapshot) in failed_sends {
        if snapshot {
            raw.report_snapshot(to, raft::SnapshotStatus::Failure);
        } else {
            raw.report_unreachable(to);
        }
    }
    {
        let mut guard = store.0.write().unwrap();
        if let Some(through) = guard
            .disk
            .compact_to()
            .filter(|&through| through > guard.disk.truncated().0)
        {
            let pos = guard
                .entries
                .iter()
                .position(|e| e.index == through)
                .ok_or("compaction boundary missing from log")?;
            let term = guard.entries[pos].term;
            let mut next_disk = guard.disk.clone();
            next_disk.truncate(through, term);
            next_disk.persist(
                &guard.hard,
                &guard.entries[pos + 1..],
                &guard.snapshot,
                engine,
            )?;
            guard.entries.drain(..=pos);
            guard.disk = next_disk;
        }
    }
    Ok((before_applied, index, applied))
}
