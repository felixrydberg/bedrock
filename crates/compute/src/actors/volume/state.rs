use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bedrock_lib::actors::SLOTS;
use bedrock_lib::volume::{self as pb, Refusal, entry::Kind};
use prost::Message;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, sleep_until};
use tonic::{Code, Status};

use super::host::Joined;
use super::slot::{
    Error, FENCE, HEARTBEAT, MAX_ENTRY_BYTES, RETAIN, RETAIN_BYTES, RETRY, Slot, call, call_moving,
    quorum_point, refused, repaired_above, slot_of,
};

/// The writer's log and each slot's progress.
pub(super) struct State {
    /// Entries `base + 1 ..= last`.
    pub(super) log: VecDeque<pb::Entry>,
    pub(super) base: u64,
    /// The epoch of entry `base`.
    pub(super) base_epoch: u64,
    pub(super) noop: u64,
    /// Per slot: the next entry to send, the last entry it holds, whether it votes and the commit point it knows.
    pub(super) next: [u64; SLOTS],
    pub(super) acked: [u64; SLOTS],
    pub(super) voting: [bool; SLOTS],
    pub(super) told: [u64; SLOTS],
    /// Per slot, when the last claim was sent that it answered with a promise to this writer's epoch.
    pub(super) proof: [Option<Instant>; SLOTS],
    pub(super) commit: u64,
    /// The alarm at `commit`, including the flushed baseline; pending entries never change it.
    pub(super) alarm_ms: Option<u64>,
    /// Encoded bytes of this writer's entries above the commit point, and of committed entries still kept.
    pub(super) pending: usize,
    pub(super) retained: usize,
    /// Slots whose answers no longer count (corrupt, behind what it keeps, or promised elsewhere); S-06 repairs them.
    pub(super) lost: [bool; SLOTS],
    pub(super) fenced: bool,
    /// Why it fenced, for [`Error::Fenced`].
    pub(super) fenced_by: String,
}

pub(super) enum Next {
    Send(pb::AppendRequest),
    Idle,
}

impl State {
    pub(super) fn empty() -> Self {
        State {
            log: VecDeque::new(),
            base: 0,
            base_epoch: 0,
            noop: 0,
            next: [1; SLOTS],
            acked: [0; SLOTS],
            voting: [true; SLOTS],
            told: [0; SLOTS],
            proof: [None; SLOTS],
            commit: 0,
            alarm_ms: None,
            pending: 0,
            retained: 0,
            lost: [false; SLOTS],
            fenced: false,
            fenced_by: String::new(),
        }
    }

    /// The error of a writer that stopped.
    pub(super) fn stopped(&self) -> Error {
        Error::Fenced(self.fenced_by.clone())
    }

    pub(super) fn last(&self) -> u64 {
        self.base + self.log.len() as u64
    }

    pub(super) fn entry(&self, seq: u64) -> Option<&pb::Entry> {
        let i = seq.checked_sub(self.base + 1)?;
        self.log.get(usize::try_from(i).ok()?)
    }

    /// The epoch of entry `seq`, which lies between `base` and the log end.
    fn epoch_at(&self, seq: u64) -> u64 {
        if seq == self.base {
            self.base_epoch
        } else {
            self.entry(seq).expect("within the log").epoch
        }
    }

    /// Slot `i` holds the log through `through` and knows commit point `told`.
    pub(super) fn ack(&mut self, i: usize, through: u64, voting: bool, told: u64) {
        self.acked[i] = self.acked[i].max(through);
        self.next[i] = self.next[i].max(through + 1);
        self.voting[i] = voting;
        self.told[i] = self.told[i].max(told);
        // A lost slot's last acknowledgement is stale: it may have lost those entries since.
        let counted = std::array::from_fn(|i| self.voting[i] && !self.lost[i]);
        if let Some(point) = quorum_point(&self.acked, &counted, self.noop)
            && point > self.commit
        {
            for seq in self.commit + 1..=point {
                if let Some(alarm) = self.entry(seq).and_then(|entry| entry.alarm.as_ref()) {
                    self.alarm_ms = alarm.at_ms;
                }
                let size = self.entry(seq).map_or(0, Message::encoded_len);
                if seq >= self.noop {
                    self.pending -= size;
                }
                self.retained += size;
            }
            self.commit = point;
        }
        // Keep what a slot still lacks, including the entry it holds last, which a commit-only append resends; but no
        // more than RETAIN committed entries or RETAIN_BYTES.
        let slowest = (0..SLOTS)
            .filter(|&i| !self.lost[i])
            .map(|i| self.acked[i])
            .min()
            .unwrap_or(self.commit);
        let floor = self
            .commit
            .min(slowest.saturating_sub(1))
            .max(self.commit.saturating_sub(RETAIN));
        while self.base < self.commit
            && (self.base < floor || (self.retained > RETAIN_BYTES && self.base + 1 < self.commit))
        {
            let entry = self
                .log
                .pop_front()
                .expect("committed entries lie within the log");
            self.retained -= entry.encoded_len();
            self.base = entry.seq;
            self.base_epoch = entry.epoch;
        }
    }

    /// Slot `i`'s next append: the log from its next entry, or after an idle wait the commit point alone (its last
    /// entry again, which the slot skips).
    pub(super) fn request(&self, shared: &Shared, i: usize, idle: bool) -> Next {
        let last = self.last();
        let from = if self.next[i] <= last {
            self.next[i].max(self.base + 1)
        } else if idle && self.commit > self.told[i] && self.acked[i] > self.base {
            self.acked[i]
        } else {
            return Next::Idle;
        };
        let commit_only = self.next[i] > last;
        let prev_epoch = self.epoch_at(from - 1);
        let mut entries = Vec::new();
        let mut bytes = 0;
        for seq in from..=last {
            let entry = self.entry(seq).expect("within the log");
            bytes += entry.encoded_len();
            if !entries.is_empty() && (bytes > MAX_ENTRY_BYTES || commit_only) {
                break;
            }
            entries.push(entry.clone());
        }
        Next::Send(pb::AppendRequest {
            actor: Some(shared.actor.clone()),
            holder: Some(shared.joined.host.holder.clone()),
            epoch: shared.epoch,
            version: shared.version,
            prev_epoch,
            entries,
            commit: self.commit,
        })
    }
}

pub(super) struct Shared {
    pub(super) joined: Joined,
    pub(super) actor: pb::Actor,
    pub(super) epoch: u64,
    pub(super) version: u64,
    /// The claim's entry is `DELETE`: a slot's tombstone answers it rather than stopping it.
    pub(super) deleting: bool,
    pub(super) state: Mutex<State>,
    /// Woken on every change to `state`. Not a `watch`: it picks its waiter shard with tokio's thread RNG, which the
    /// simulation seed does not decide; `Notify` wakes in order.
    pub(super) changed: Arc<Notify>,
}

impl Shared {
    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stops the writer; the first reason given is the one [`Error::Fenced`] reports.
    pub(super) fn fence(&self, state: &mut State, why: impl Into<String>) {
        if !state.fenced {
            state.fenced_by = why.into();
        }
        state.fenced = true;
        self.changed.notify_waiters();
    }

    /// Slot `i` counts towards no commit of this writer any more, because of `why`; it is still probed.
    pub(super) fn lose(&self, i: usize, why: impl std::fmt::Display) {
        let mut state = self.lock();
        state.lost[i] = true;
        self.fence_without_quorum(&mut state, &format!("slot {i} dropped: {why}"));
    }

    /// Fences once fewer than two slots can count towards a commit: not lost, and voting as of their last answer. A
    /// repaired slot votes again only once an entry of this epoch commits (`Replicate` in `volume.tla`), which takes two
    /// voters, so with fewer no entry can commit again and only a new claim makes progress. Returns whether it fenced.
    pub(super) fn fence_without_quorum(&self, state: &mut State, after: &str) -> bool {
        let voters = (0..SLOTS)
            .filter(|&i| state.voting[i] && !state.lost[i])
            .count();
        if voters < 2 {
            let why = format!(
                "{after}; fewer than two voting slots left (voting {:?}, lost {:?})",
                state.voting, state.lost
            );
            self.fence(state, why);
        }
        voters < 2
    }

    /// Slot `i` holds the actor's tombstone: it knows a `DELETE` committed, and takes nothing more. Any writer that is
    /// not deleting stops serving. Returns false: nothing is left to send the slot.
    fn buried(&self, state: &mut State, i: usize) -> bool {
        state.told[i] = u64::MAX;
        if self.deleting {
            self.changed.notify_waiters();
        } else {
            self.fence(state, format!("slot {i} holds the actor's tombstone"));
        }
        false
    }

    /// The slots that promised this writer's epoch and still take its appends, with when each last showed the promise:
    /// their heartbeats hold its lease.
    pub(super) fn usable(&self, state: &State) -> Vec<(Slot, Instant)> {
        (0..SLOTS)
            .filter(|&i| !state.lost[i])
            .filter_map(|i| Some((self.joined.slots[i].clone(), state.proof[i]?)))
            .collect()
    }
}

/// Asks slot `i` whether it promised this writer's epoch, by sending it the claim (again). A slot that has not taken the
/// claim yet does so; one that has refuses the repeat, names the promise and writes nothing. Returns false once the
/// writer stopped.
async fn prove(shared: &Shared, i: usize) -> bool {
    let host = &shared.joined.host;
    let request = pb::ClaimRequest {
        actor: Some(shared.actor.clone()),
        holder: Some(host.holder.clone()),
        epoch: shared.epoch,
        version: shared.version,
    };
    let sent = bedrock_lib::monotonic_now();
    let claim = call(&host.peers, &shared.joined.slots[i], |mut c| async move {
        c.claim(request).await
    });
    let answer = match claim.await {
        Ok(answer) => answer,
        // A node that just restarted answers heartbeats before it knows its ranges, and one that sealed the range is
        // unavailable for it. The slot holds no lease until it shows its promise, so it is asked again rather than
        // dropped for good.
        Err(status) if matches!(status.code(), Code::FailedPrecondition | Code::Unavailable) => {
            sleep(HEARTBEAT).await;
            return true;
        }
        Err(status) => return failed(shared, i, status).await,
    };
    let slot = slot_of(&answer);
    let ours = slot.epoch == shared.epoch && slot.holder.as_ref() == Some(&host.holder);
    let mut state = shared.lock();
    match refused(&answer) {
        Some(Refusal::None | Refusal::StaleEpoch) if ours => {
            state.proof[i] = Some(sent);
            state.voting[i] = slot.voting;
            !shared.fence_without_quorum(&mut state, &format!("slot {i} answered the claim"))
        }
        Some(refusal @ (Refusal::StaleEpoch | Refusal::StaleVersion)) => {
            let why = format!("slot {i} answered {refusal:?} at epoch {}", slot.epoch);
            shared.fence(&mut state, why);
            false
        }
        Some(Refusal::Deleted) => shared.buried(&mut state, i),
        // An older holder's lease is still live there, or the slot takes no claim yet.
        _ => {
            drop(state);
            sleep(HEARTBEAT).await;
            true
        }
    }
}

/// Handles a call to slot `i` that failed with `status`. Returns false once the writer stopped.
async fn failed(shared: &Shared, i: usize, status: Status) -> bool {
    match status.code() {
        // The slot refuses this request itself, so a retry cannot help: stop rather than hold every commit.
        Code::InvalidArgument
        | Code::ResourceExhausted
        | Code::OutOfRange
        | Code::Unimplemented => {
            shared.fence(
                &mut shared.lock(),
                format!("slot {i} refused a call: {status}"),
            );
            false
        }
        // A corrupt slot is dropped until it repairs, and so is a node that no longer serves the slot's range (a
        // handoff moved it, or it is not ready yet): its heartbeats would otherwise keep a writer serving that can
        // commit nothing there. A new claim reads where the range is now.
        // It is still sent the log after a pause: once repaired it answers above this epoch, and the writer stops
        // so a new claim lifts it (#77 / B-58). Its answers never count.
        Code::DataLoss | Code::FailedPrecondition => {
            shared.lose(i, status);
            sleep(HEARTBEAT).await;
            true
        }
        _ => {
            sleep(RETRY).await;
            true
        }
    }
}

/// Sends slot `i` the log until the writer stops. A slot gets no append until it has shown that it promised this epoch:
/// an append that overtakes the claim is refused like one to a slot that lost its promise, which drops the slot (#217).
/// It shows it again after a gap in the heartbeats, in which it may have promised another host.
pub(super) async fn replicate(shared: Arc<Shared>, i: usize) {
    let mut idle = false;
    // When an idle slot is sent the commit point alone. Absolute, so other slots' acknowledgements, which wake this
    // task, cannot keep pushing it back.
    let mut due: Option<Instant> = None;
    loop {
        // Registered before reading the state, so no change between the two is missed.
        let mut changed = std::pin::pin!(shared.changed.notified());
        changed.as_mut().enable();
        let next = {
            let state = shared.lock();
            if state.fenced {
                return;
            }
            let slot = &shared.joined.slots[i];
            // A lost slot counts towards nothing, so it needs no proof.
            let ask = !state.lost[i] && shared.joined.host.unproven(slot, state.proof[i]);
            (!ask).then(|| state.request(&shared, i, idle))
        };
        let Some(next) = next else {
            if !prove(&shared, i).await {
                return;
            }
            continue;
        };
        idle = false;
        let request = match next {
            Next::Send(request) => {
                due = None;
                request
            }
            Next::Idle => {
                let at = *due.get_or_insert_with(|| bedrock_lib::monotonic_now() + HEARTBEAT);
                tokio::select! {
                    biased;
                    () = changed => {}
                    () = sleep_until(at) => {
                        idle = true;
                        due = None;
                    }
                }
                continue;
            }
        };
        let from = request.entries[0].seq;
        let last = request.entries.last().expect("an append carries entries");
        let (through, release) = (last.seq, last.kind == Kind::Release as i32);
        let answer = call_moving(
            &shared.joined.host.peers,
            &shared.joined.slots[i],
            request.encoded_len(),
            |mut c| async move {
                if release {
                    c.release(request).await
                } else {
                    c.append(request).await
                }
            },
        )
        .await;
        let answer = match answer {
            Ok(answer) => answer,
            Err(status) => {
                if !failed(&shared, i, status).await {
                    return;
                }
                continue;
            }
        };
        let slot = slot_of(&answer);
        let mut state = shared.lock();
        match refused(&answer) {
            Some(Refusal::None) => {
                // The commit point the slot learned, which is below the one sent while it lacks entries up to it.
                state.ack(i, through, slot.voting, slot.committed);
                if shared.fence_without_quorum(&mut state, &format!("slot {i} acknowledged")) {
                    return;
                }
                // A slot repaired at or above this epoch votes again only for a newer claim, and until then a second
                // lost slot leaves the actor one voter: stop, so the next event claims above it (#77 / B-58).
                if repaired_above(&slot, shared.epoch) {
                    return shared.fence(
                        &mut state,
                        format!("slot {i} was repaired at reservation {}", slot.reserved),
                    );
                }
                shared.changed.notify_waiters();
            }
            Some(Refusal::Deleted) => {
                shared.buried(&mut state, i);
                return;
            }
            Some(Refusal::LogGap) => {
                // A repaired slot lacks the log it lost; dropping it would leave it unheard until another claim.
                if repaired_above(&slot, shared.epoch) {
                    return shared.fence(
                        &mut state,
                        format!("slot {i} was repaired at reservation {}", slot.reserved),
                    );
                }
                if from <= state.base + 1 {
                    drop(state);
                    return shared.lose(
                        i,
                        format!(
                            "it lacks entries before {from}, which this writer no longer keeps"
                        ),
                    );
                }
                let end = slot.end.unwrap_or_default().seq;
                state.next[i] = (from - 1).min(end + 1);
            }
            // A newer claim or topology took the slot: stop serving. A slot that lost our promise in a wipe is
            // dropped until it repairs.
            Some(refusal @ (Refusal::NotPromised | Refusal::StaleVersion)) => {
                if refusal == Refusal::StaleVersion || slot.epoch > shared.epoch {
                    let why = format!("slot {i} answered {refusal:?} at epoch {}", slot.epoch);
                    return shared.fence(&mut state, why);
                }
                drop(state);
                shared.lose(i, "it lost this writer's promise");
                sleep(HEARTBEAT).await;
            }
            _ => {
                drop(state);
                sleep(RETRY).await;
            }
        }
    }
}

pub(super) fn late_heartbeats() -> String {
    format!("fewer than two slots acknowledged a heartbeat sent within {FENCE:?}")
}

/// Fences the writer once its lease deadline passes without a heartbeat extending it.
pub(super) async fn lease(shared: Arc<Shared>) {
    loop {
        let usable = shared.usable(&shared.lock());
        let deadline = shared.joined.host.deadline(&usable);
        match deadline {
            Some(deadline) if deadline > bedrock_lib::monotonic_now() => {
                sleep_until(deadline).await
            }
            _ => {
                shared.fence(&mut shared.lock(), late_heartbeats());
                return;
            }
        }
    }
}
