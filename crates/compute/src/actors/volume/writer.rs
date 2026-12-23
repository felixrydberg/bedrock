use std::sync::{Arc, Mutex};

use bedrock_lib::actors::SLOTS;
use bedrock_lib::transport::Peers;
use bedrock_lib::volume::volume_client::VolumeClient;
use bedrock_lib::volume::{self as pb, Refusal, entry::Kind};
use prost::Message;
use prost::bytes::Bytes;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tonic::Status;
use tonic::transport::Channel;

use super::host::Host;
use super::slot::{
    ATTEMPTS, CHUNK_PAGES, Error, FENCE, HEARTBEAT, LOG_PAGE, LOG_PAGE_BYTES, MAX_ENTRY_BYTES,
    RETRY, SCAN_LIMIT, Slot, WINDOW_BYTES, WINDOW_ENTRIES, buried, call, call_moving, counts,
    gather, not_imported, quorum, refused, slot_of, too_large, transient,
};
use super::state::{Shared, State, late_heartbeats, lease, replicate};

/// An open actor: the holder's writer over its three slots.
pub struct Writer {
    pub(super) shared: Arc<Shared>,
    pub(super) tasks: Vec<JoinHandle<()>>,
}

impl Drop for Writer {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Writer {
    /// Reserves, claims and recovers `actor` on `slots` as `host`'s holder, at topology `version`; opens once the claim's
    /// no-op commits. [`Error::Held`] names a holder whose lease is still live.
    pub async fn open(
        host: Arc<Host>,
        actor: pb::Actor,
        slots: [Slot; SLOTS],
        version: u64,
    ) -> Result<Self, Error> {
        Self::open_as(host, actor, slots, version, Kind::Noop, 0).await
    }

    /// The mover of a DC change (S-17, `Move` in `volume_dc.tla`): claims `actor` on its old DC's `slots` like
    /// [`Writer::open`], but its claim entry is `MOVE` instead of the no-op. Returns the `MOVE`'s epoch and sequence once
    /// it committed; from then on no claim in this DC serves the actor. A claimant that finds a `MOVE` commits it again.
    pub async fn move_out(
        host: Arc<Host>,
        actor: pb::Actor,
        slots: [Slot; SLOTS],
        version: u64,
    ) -> Result<(u64, u64), Error> {
        let writer = Self::open_as(host, actor, slots, version, Kind::Move, 0).await?;
        let seq = writer.shared.lock().noop;
        // The slots flush and truncate only what they know committed: tell two of them before stopping.
        let told =
            writer.wait(|s| (s.told.iter().filter(|t| **t >= seq).count() >= 2).then_some(()));
        let told = tokio::time::timeout(FENCE, told).await;
        writer
            .shared
            .fence(&mut writer.shared.lock(), "its MOVE committed");
        match told {
            Ok(result) => result?,
            Err(_) => {
                return Err(Error::Unavailable(
                    "the slots did not learn that MOVE committed".into(),
                ));
            }
        }
        Ok((writer.shared.epoch, seq))
    }

    /// Deletes `actor` (S-05b, `Write(h, TRUE)` in `volume.tla`): claims it on `slots` like [`Writer::open`], but its
    /// claim entry is `DELETE`, and returns once the `DELETE` committed and two slots learned it, so they hold its
    /// tombstone. From then on no claim serves the actor. A retry claims past one tombstone on the other two slots and
    /// commits `DELETE` again; it succeeds at once when two slots hold one. A live holder elsewhere is [`Error::Held`],
    /// and deletion goes through it. `committed_at` is the `DELETE`'s: the grace period before the
    /// actor's keys leave its range database runs from it.
    pub async fn delete(
        host: Arc<Host>,
        actor: pb::Actor,
        slots: [Slot; SLOTS],
        version: u64,
        committed_at: u64,
    ) -> Result<(), Error> {
        let opened = Self::open_as(host, actor, slots, version, Kind::Delete, committed_at).await;
        let writer = match opened {
            Err(Error::Deleted) => return Ok(()),
            opened => opened?,
        };
        let seq = writer.shared.lock().noop;
        let told =
            writer.wait(|s| (s.told.iter().filter(|t| **t >= seq).count() >= 2).then_some(()));
        let told = tokio::time::timeout(FENCE, told).await;
        writer
            .shared
            .fence(&mut writer.shared.lock(), "its DELETE committed");
        match told {
            Ok(result) => result,
            Err(_) => Err(Error::Unavailable(
                "the slots did not learn that DELETE committed".into(),
            )),
        }
    }

    /// Claims and recovers `actor`, then opens once the claim's entry of `kind` (the no-op, `MOVE` or `DELETE`) commits.
    /// A serving claim refuses an actor that moved: one whose slots truncated a committed `MOVE` or whose recovered log
    /// holds one. Any other claim refuses a deleted actor ([`Error::Deleted`]): a slot holds its tombstone, or the
    /// recovered log holds a `DELETE`. A deleting claim counts a tombstone as no grant, and stops with
    /// [`Error::Deleted`] once two slots hold one.
    async fn open_as(
        host: Arc<Host>,
        actor: pb::Actor,
        slots: [Slot; SLOTS],
        version: u64,
        kind: Kind,
        committed_at: u64,
    ) -> Result<Self, Error> {
        // Leaves the heartbeat set on every early return and on cancellation.
        let mut joined = host.join(&slots, &actor);
        host.beat_all(&slots).await;
        let now = bedrock_lib::monotonic_now();
        if host.live(&slots.clone().map(|slot| (slot, now))) < 2 {
            return Err(Error::Unavailable(
                "fewer than two slots answered a heartbeat".into(),
            ));
        }
        let peers = host.peers.clone();
        let holder = host.holder.clone();
        let mut epoch = 1;
        // A slot not imported yet refused the last attempt: once a retry above every epoch named still finds one and
        // no quorum, the actor is not imported here.
        let mut unimported_before = false;
        for _ in 0..ATTEMPTS {
            let reserves = slots.iter().map(|slot| {
                let (peers, slot) = (peers.clone(), slot.clone());
                let request = pb::ReserveRequest {
                    actor: Some(actor.clone()),
                    epoch,
                    version,
                };
                async move {
                    call(
                        &peers,
                        &slot,
                        |mut c| async move { c.reserve(request).await },
                    )
                    .await
                }
            });
            let answers = gather(reserves, |a| quorum(a) >= 2).await;
            buried(kind, &answers)?;
            let mut seen = epoch;
            let mut unimported = false;
            let mut wrong_kind = false;
            for (_, answer) in &answers {
                if let Ok(answer) = answer {
                    if refused(answer) == Some(Refusal::StaleVersion) {
                        return Err(Error::StaleVersion);
                    }
                    unimported |= refused(answer) == Some(Refusal::NotImported);
                    wrong_kind |= refused(answer) == Some(Refusal::WrongKind);
                    let slot = slot_of(answer);
                    seen = seen.max(slot.reserved).max(slot.epoch);
                }
            }
            if quorum(&answers) < 2 {
                if wrong_kind {
                    return Err(Error::WrongKind);
                }
                // An import needs only two slots, so the third may refuse while the other two grant.
                if unimported && unimported_before {
                    return Err(not_imported());
                }
                unimported_before = unimported;
                epoch = seen + 1;
                sleep(RETRY).await;
                continue;
            }
            joined.claimed.push(epoch);
            let sent = bedrock_lib::monotonic_now();
            let claims =
                slots.iter().map(|slot| {
                    let (peers, slot) = (peers.clone(), slot.clone());
                    let request = pb::ClaimRequest {
                        actor: Some(actor.clone()),
                        holder: Some(holder.clone()),
                        epoch,
                        version,
                    };
                    async move {
                        call(&peers, &slot, |mut c| async move { c.claim(request).await }).await
                    }
                });
            // Two of the slots that promised must also answer heartbeats, or the writer would stop as it opens.
            let leased = |answers: &[(usize, Result<pb::Answer, Status>)]| {
                let promised = answers
                    .iter()
                    .filter(|(_, a)| a.as_ref().is_ok_and(|a| refused(a) == Some(Refusal::None)));
                let promised: Vec<_> = promised.map(|(i, _)| (slots[*i].clone(), sent)).collect();
                host.live(&promised) >= 2
            };
            let answers = gather(claims, |a| quorum(a) >= 2 && leased(a)).await;
            buried(kind, &answers)?;
            if quorum(&answers) >= 2 {
                let granted = answers.iter().filter(|(_, a)| counts(a)).map(|(i, a)| {
                    (
                        slot_of(a.as_ref().expect("counted"))
                            .end
                            .unwrap_or_default(),
                        *i,
                    )
                });
                let (end, from) = granted
                    .max_by_key(|(end, i)| (end.epoch, end.seq, std::cmp::Reverse(*i)))
                    .expect("two grants");
                let truncated_move = answers
                    .iter()
                    .filter(|(_, a)| counts(a))
                    .any(|(_, a)| slot_of(a.as_ref().expect("counted")).moved.is_some());
                let mut state = recover(
                    &peers,
                    &slots[from],
                    &actor,
                    &holder,
                    epoch,
                    end,
                    kind,
                    committed_at,
                )
                .await?;
                let recovered_move = state
                    .log
                    .iter()
                    .rev()
                    .skip(1)
                    .any(|e| e.kind == Kind::Move as i32);
                if kind != Kind::Move && (truncated_move || recovered_move) {
                    return Err(Error::Moved);
                }
                let recovered_delete = state
                    .log
                    .iter()
                    .rev()
                    .skip(1)
                    .any(|e| e.kind == Kind::Delete as i32);
                if kind != Kind::Delete && recovered_delete {
                    return Err(Error::Deleted);
                }
                for (i, answer) in &answers {
                    if answer
                        .as_ref()
                        .is_ok_and(|a| refused(a) == Some(Refusal::None))
                    {
                        state.proof[*i] = Some(sent);
                    }
                }
                let shared = Arc::new(Shared {
                    joined,
                    actor,
                    epoch,
                    version,
                    deleting: kind == Kind::Delete,
                    state: Mutex::new(state),
                    changed: Arc::new(Notify::new()),
                });
                return Self::start(shared).await;
            }
            let mut unimported = false;
            for (_, answer) in answers
                .iter()
                .filter_map(|(i, a)| Some((i, a.as_ref().ok()?)))
            {
                let slot = slot_of(answer);
                match refused(answer) {
                    Some(Refusal::LeaseLive) => {
                        return Err(Error::Held(slot.holder.unwrap_or_default()));
                    }
                    Some(Refusal::StaleVersion) => return Err(Error::StaleVersion),
                    Some(Refusal::WrongKind) => return Err(Error::WrongKind),
                    Some(Refusal::Deleted) => {}
                    Some(Refusal::NotImported) => unimported = true,
                    _ => seen = seen.max(slot.reserved).max(slot.epoch),
                }
            }
            if unimported && unimported_before {
                return Err(not_imported());
            }
            unimported_before = unimported;
            epoch = seen + 1;
            sleep(RETRY).await;
        }
        Err(Error::Unavailable(
            "no epoch was reserved and claimed at a quorum".into(),
        ))
    }

    /// Starts the slot tasks and waits for the no-op to commit.
    async fn start(shared: Arc<Shared>) -> Result<Self, Error> {
        let mut tasks: Vec<_> = (0..SLOTS)
            .map(|i| tokio::spawn(replicate(shared.clone(), i)))
            .collect();
        tasks.push(tokio::spawn(lease(shared.clone())));
        let writer = Writer { shared, tasks };
        let noop = writer.shared.lock().noop;
        match tokio::time::timeout(FENCE, writer.wait(|s| (s.commit >= noop).then_some(()))).await {
            Ok(Ok(())) => Ok(writer),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(Error::Unavailable(
                "the claim's no-op did not commit".into(),
            )),
        }
    }

    pub fn epoch(&self) -> u64 {
        self.shared.epoch
    }

    /// The commit point: every entry through it is acknowledged by two voting slots.
    pub fn committed(&self) -> u64 {
        self.shared.lock().commit
    }

    /// The alarm as of the acknowledged commit point.
    pub fn alarm_ms(&self) -> Option<u64> {
        self.shared.lock().alarm_ms
    }

    /// Whether this writer may still serve: it has not stopped, and two of the slots still taking its appends
    /// acknowledged a heartbeat sent within [`FENCE`]. Once false it stays false; the actor host claims again.
    pub fn serving(&self) -> bool {
        let mut state = self.shared.lock();
        if !state.fenced && self.shared.joined.host.live(&self.shared.usable(&state)) < 2 {
            self.shared.fence(&mut state, late_heartbeats());
        }
        !state.fenced
    }

    pub(crate) async fn wait_stopped(&self) {
        let _ = self.wait::<()>(|_| None).await;
    }

    /// Notified whenever committed writer state (including the alarm or fence flag) changes.
    pub(crate) fn changed(&self) -> Arc<Notify> {
        self.shared.changed.clone()
    }

    /// Waits until `ready` returns a value, failing once the writer stops serving, even when an acknowledgement that
    /// arrived after the fence made it ready.
    pub(super) async fn wait<R>(
        &self,
        mut ready: impl FnMut(&mut State) -> Option<R>,
    ) -> Result<R, Error> {
        loop {
            let mut changed = std::pin::pin!(self.shared.changed.notified());
            changed.as_mut().enable();
            {
                let mut state = self.shared.lock();
                if state.fenced {
                    return Err(state.stopped());
                }
                if let Some(value) = ready(&mut state) {
                    return Ok(value);
                }
            }
            if !self.serving() {
                return Err(self.shared.lock().stopped());
            }
            tokio::select! {
                biased;
                () = changed => {}
                () = sleep(HEARTBEAT) => {}
            }
        }
    }

    /// Commits `changes` and the alarm change as one entry; returns its sequence once two voting slots hold it.
    /// `committed_at` is carried unchanged.
    pub async fn commit(
        &self,
        changes: Vec<pb::Change>,
        alarm: Option<pb::Alarm>,
        committed_at: u64,
    ) -> Result<u64, Error> {
        self.append(Kind::Data, changes, alarm, committed_at).await
    }

    /// Appends the `RELEASE` entry and stops: after it commits, a new claim needs no lease wait.
    pub async fn release(self, committed_at: u64) -> Result<u64, Error> {
        let seq = self
            .append(Kind::Release, Vec::new(), None, committed_at)
            .await?;
        self.shared.fence(&mut self.shared.lock(), "it released");
        Ok(seq)
    }

    async fn append(
        &self,
        kind: Kind,
        changes: Vec<pb::Change>,
        alarm: Option<pb::Alarm>,
        committed_at: u64,
    ) -> Result<u64, Error> {
        let mut entry = Some(pb::Entry {
            seq: 0,
            epoch: self.shared.epoch,
            committed_at,
            kind: kind as i32,
            changes,
            alarm,
        });
        // The sequence adds at most ten bytes.
        let size = entry.as_ref().map_or(0, Message::encoded_len) + 10;
        if size > MAX_ENTRY_BYTES {
            return Err(Error::TooLarge(size));
        }
        let seq = self
            .wait(|state| {
                let in_flight = state.last() - state.commit;
                let room = in_flight == 0
                    || (in_flight < WINDOW_ENTRIES && state.pending + size <= WINDOW_BYTES);
                if !room {
                    return None;
                }
                let mut entry = entry.take().expect("pushed once");
                entry.seq = state.last() + 1;
                // Counted with its sequence, as the commit releases it.
                state.pending += entry.encoded_len();
                state.log.push_back(entry);
                Some(state.last())
            })
            .await?;
        self.shared.changed.notify_waiters();
        self.wait(|state| (state.commit >= seq).then_some(seq))
            .await
    }

    /// `keys` at the commit point or later from the nearest slot caught up with it; a missing key has no value. A value
    /// may come from this writer's own pending commit (see the module docs).
    ///
    /// A reply too large to decode is split: each half is read on its own, at the commit point when it is sent.
    pub async fn read(&self, keys: Vec<Vec<u8>>) -> Result<Vec<pb::Value>, Error> {
        match self.read_once(keys.clone()).await {
            Err(Error::Rpc(status)) if too_large(&status) && keys.len() > 1 => {
                let (first, second) = keys.split_at(keys.len() / 2);
                let mut values = Box::pin(self.read(first.to_vec())).await?;
                values.extend(Box::pin(self.read(second.to_vec())).await?);
                Ok(values)
            }
            other => other,
        }
    }

    async fn read_once(&self, keys: Vec<Vec<u8>>) -> Result<Vec<pb::Value>, Error> {
        let request = pb::ReadRequest {
            actor: Some(self.shared.actor.clone()),
            keys,
            min_seq: self.committed(),
        };
        let reply = self
            .nearest(
                |mut c| {
                    let request = request.clone();
                    async move { c.read(request).await }
                },
                |r: &pb::ReadReply| r.answer.as_ref(),
            )
            .await?;
        Ok(reply.values)
    }

    /// The aligned [`CHUNK_PAGES`] SQLite pages around `page`, keyed by big-endian `u32` page number.
    pub async fn read_chunk(&self, page: u32) -> Result<Vec<pb::Value>, Error> {
        let first = page & !(CHUNK_PAGES - 1);
        let keys = (first..=first + (CHUNK_PAGES - 1))
            .map(|p| p.to_be_bytes().to_vec())
            .collect();
        self.read(keys).await
    }

    /// Up to `limit` live keys from `start` in order at the commit point or later, and whether more follow. Like
    /// [`Writer::read`], it may include this writer's own pending commits.
    /// A reply too large to decode is asked again with half the limit, so it returns fewer keys and `more`.
    pub async fn scan(&self, start: Vec<u8>, limit: u32) -> Result<(Vec<pb::Value>, bool), Error> {
        // Above the slot's own clamp, halving would ask for the same page again.
        let mut limit = limit.min(SCAN_LIMIT);
        loop {
            match self.scan_once(start.clone(), limit).await {
                Err(Error::Rpc(status)) if too_large(&status) && limit > 1 => limit /= 2,
                other => return other,
            }
        }
    }

    async fn scan_once(&self, start: Vec<u8>, limit: u32) -> Result<(Vec<pb::Value>, bool), Error> {
        let request = pb::ScanRequest {
            actor: Some(self.shared.actor.clone()),
            start,
            limit,
            min_seq: self.committed(),
        };
        let reply = self
            .nearest(
                |mut c| {
                    let request = request.clone();
                    async move { c.scan(request).await }
                },
                |r: &pb::ScanReply| r.answer.as_ref(),
            )
            .await?;
        Ok((reply.values, reply.more))
    }

    /// Tries the slots in the holder's cell first, then the rest in slot order, until one promised to this epoch is
    /// caught up. A slot still promised to an older epoch may hold that epoch's uncommitted tail.
    async fn nearest<T, Fut>(
        &self,
        f: impl Fn(VolumeClient<Channel>) -> Fut,
        answer: impl Fn(&T) -> Option<&pb::Answer>,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let shared = &self.shared;
        let mut order: Vec<usize> = (0..SLOTS).collect();
        order.sort_by_key(|&i| shared.joined.slots[i].cell != shared.joined.host.holder.cell);
        let mut last = String::from("no slot answered");
        for (attempt, i) in order.into_iter().enumerate() {
            // The reply's size is unknown. A hung slot asked first costs only `CALL`; a serving writer has at most one, so
            // the next slot may take as long as the largest reply needs.
            let bytes = if attempt == 0 { 0 } else { MAX_ENTRY_BYTES };
            let slot = &shared.joined.slots[i];
            let reply = tokio::select! {
                biased;
                // A writer that stopped serving may be behind a newer holder. Its read ends now, as the actor's gate and
                // its next wake wait for it.
                Err(error) = self.wait::<()>(|_| None) => return Err(error),
                reply = call_moving(&shared.joined.host.peers, slot, bytes, &f) => reply,
            };
            match reply {
                Ok(reply) => match answer(&reply).map(|a| (refused(a), slot_of(a).epoch)) {
                    Some((Some(Refusal::None), epoch)) if epoch == shared.epoch => {
                        if !self.serving() {
                            return Err(self.shared.lock().stopped());
                        }
                        return Ok(reply);
                    }
                    Some((Some(Refusal::None), epoch)) => {
                        last = format!("slot {i} is promised to epoch {epoch}");
                    }
                    Some((Some(Refusal::Deleted), _)) => {
                        shared.fence(
                            &mut shared.lock(),
                            format!("slot {i} holds the actor's tombstone"),
                        );
                        return Err(Error::Deleted);
                    }
                    refusal => last = format!("slot {i} refused: {refusal:?}"),
                },
                Err(status) if transient(&status) => last = format!("slot {i}: {status}"),
                Err(status) => return Err(Error::Rpc(status)),
            }
        }
        Err(Error::Unavailable(last))
    }
}

/// Adds a recovery page's `entries` to `log`. Their decoded values are slices of the whole page, up to 200 MiB: copied,
/// so that dropping an entry frees its memory and `RETAIN_BYTES` bounds what a lagging slot keeps here.
pub(super) fn extend(log: &mut Vec<pb::Entry>, entries: Vec<pb::Entry>) -> Result<(), Error> {
    for mut entry in entries {
        if log.last().is_some_and(|last| entry.seq != last.seq + 1) {
            return Err(Error::Unavailable("the recovered log has a gap".into()));
        }
        for value in entry.changes.iter_mut().filter_map(|c| c.value.as_mut()) {
            *value = Bytes::copy_from_slice(value);
        }
        log.push(entry);
    }
    Ok(())
}

/// Reads the most advanced log, which ends at `end`, from `slot` and appends the claim's entry of `kind` (the no-op,
/// `MOVE` or `DELETE`) at `epoch`, with `committed_at`.
#[allow(clippy::too_many_arguments)]
async fn recover(
    peers: &Peers,
    slot: &Slot,
    actor: &pb::Actor,
    holder: &pb::Holder,
    epoch: u64,
    end: pb::LogEnd,
    kind: Kind,
    committed_at: u64,
) -> Result<State, Error> {
    let mut log: Vec<pb::Entry> = Vec::new();
    // 0 asks for the first entry after the slot's flushed point.
    let mut from = 0;
    let mut flushed = pb::LogEnd::default();
    let mut alarm_ms = None;
    loop {
        let request = pb::LogRequest {
            actor: Some(actor.clone()),
            holder: Some(holder.clone()),
            epoch,
            from,
            limit: LOG_PAGE,
        };
        let reply = call_moving(peers, slot, LOG_PAGE_BYTES, |c| async move {
            c.max_decoding_message_size(LOG_PAGE_BYTES)
                .log(request)
                .await
        })
        .await
        .map_err(|s| Error::Unavailable(format!("reading the log: {s}")))?;
        match reply.answer.as_ref().and_then(refused) {
            Some(Refusal::None) => {}
            Some(Refusal::Deleted) if kind != Kind::Delete => return Err(Error::Deleted),
            // One tombstone: a retry of the deletion claims the other two slots.
            Some(Refusal::Deleted) => {
                return Err(Error::Unavailable(
                    "the recovery slot buried the actor during the claim".into(),
                ));
            }
            _ => {
                return Err(Error::Unavailable(
                    "the recovery slot took a newer claim".into(),
                ));
            }
        }
        if from == 0 {
            let slot = reply.answer.as_ref().map(slot_of).unwrap_or_default();
            // The slot may have truncated a `MOVE` since it answered the claim; only the mover recovers past it.
            if kind != Kind::Move && slot.moved.is_some() {
                return Err(Error::Moved);
            }
            flushed = pb::LogEnd {
                seq: slot.flushed,
                epoch: slot.flushed_epoch,
            };
            alarm_ms = slot.flushed_alarm_ms;
        }
        extend(&mut log, reply.entries)?;
        if !reply.more {
            break;
        }
        from = log.last().map_or(0, |e| e.seq + 1);
    }
    let base = log.first().map_or(end.seq, |e| e.seq - 1);
    if base + log.len() as u64 != end.seq {
        return Err(Error::Unavailable(
            "the recovered log does not end where the claim said".into(),
        ));
    }
    // The log starts after the slot's flushed point, or is empty and ends there.
    let base_epoch = if log.is_empty() {
        end.epoch
    } else if base == flushed.seq {
        flushed.epoch
    } else {
        return Err(Error::Unavailable(
            "the recovered log does not start after the flushed point".into(),
        ));
    };
    let noop = pb::Entry {
        seq: end.seq + 1,
        epoch,
        kind: kind as i32,
        committed_at,
        ..Default::default()
    };
    // Everything through the flushed point is committed.
    let mut state = State {
        log: log.into(),
        base,
        base_epoch,
        commit: base,
        alarm_ms,
        noop: noop.seq,
        pending: noop.encoded_len(),
        next: [noop.seq; SLOTS],
        ..State::empty()
    };
    state.log.push_back(noop);
    Ok(state)
}
