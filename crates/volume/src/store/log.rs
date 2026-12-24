//! Quorum log replication, truncation, burial and cold-tier flush accounting.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::PoisonError;
use std::sync::atomic::Ordering;

use bedrock_lib::storage::{KeyRange, WriteBatch, WriteOp};
use bedrock_lib::volume as pb;
use pb::Refusal;
use pb::entry::Kind as EntryKind;
use prost::Message;

use super::keys::{data_key, log_bytes, log_key, overlay_size, owed_key};
use super::{
    Actor, Error, MAX_UNFLUSHED_ENTRIES, Outcome, Store, answer, buried, corrupt, deletes, end,
    invalid, missing, span,
};

/// What a flush writes for one actor: its keys as of `through` (its commit point), rebuilt from the log.
#[derive(Debug, Clone, PartialEq)]
pub struct Pending {
    pub actor: pb::Actor,
    /// The slot's flushed point: the changes start after it.
    pub flushed: u64,
    pub through: u64,
    /// More committed entries remain after this bounded flush prefix.
    pub more: bool,
    pub epoch: u64,
    pub alarm: Option<u64>,
    /// The log's first `MOVE`, when it is at or before `through` (S-17).
    pub moved: Option<pb::LogEnd>,
    /// The last write of each key in `(flushed, through]`, in key order; `None` deletes it.
    pub changes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

impl Pending {
    pub fn bytes(&self) -> u64 {
        self.changes
            .iter()
            .map(|(k, v)| (k.len() + v.as_ref().map_or(0, Vec::len)) as u64)
            .sum()
    }
}

impl Store {
    pub(super) fn entry(&self, actor: &Actor, seq: u64) -> Result<pb::Entry, Error> {
        let bytes = self
            .engine
            .get(&log_key(actor, seq))?
            .ok_or_else(|| missing(seq))?;
        pb::Entry::decode(bytes.as_slice()).map_err(|e| corrupt("a log entry", e))
    }

    /// The batch's last operation on this log entry wins, including a copied or truncated range.
    pub(super) fn entry_in(
        &self,
        actor: &Actor,
        seq: u64,
        pending: &[WriteOp],
    ) -> Result<pb::Entry, Error> {
        let at = log_key(actor, seq);
        for op in pending.iter().rev() {
            match op {
                WriteOp::Put { key, value } if key == &at => {
                    return pb::Entry::decode(value.as_slice())
                        .map_err(|e| corrupt("a log entry", e));
                }
                WriteOp::Delete { key } if key == &at => return Err(missing(seq)),
                WriteOp::DeleteRange(range) if range.contains(&at) => return Err(missing(seq)),
                _ => {}
            }
        }
        self.entry(actor, seq)
    }

    /// The log from `from` through `through`, in order. One scan, failing like [`Store::entry`] on a missing entry.
    pub(super) fn entries(
        &self,
        actor: &Actor,
        from: u64,
        through: u64,
    ) -> Result<Vec<pb::Entry>, Error> {
        if through < from {
            return Ok(Vec::new());
        }
        let range = KeyRange::new(log_key(actor, from), log_key(actor, through + 1));
        let mut log = Vec::new();
        for item in self.engine.scan(&range)? {
            let (_, bytes) = item?;
            let entry =
                pb::Entry::decode(bytes.as_slice()).map_err(|e| corrupt("a log entry", e))?;
            let expected = from + log.len() as u64;
            if entry.seq != expected {
                return Err(missing(expected));
            }
            log.push(entry);
        }
        let next = from + log.len() as u64;
        if next <= through {
            return Err(missing(next));
        }
        Ok(log)
    }

    /// The epoch of entry `seq`, which lies between `claim.flushed` and the log end.
    fn epoch_at(&self, actor: &Actor, claim: &pb::ClaimRecord, seq: u64) -> Result<u64, Error> {
        let end = end(claim);
        Ok(if seq == 0 {
            0
        } else if seq == claim.flushed {
            claim.flushed_epoch
        } else if seq == end.seq {
            end.epoch
        } else {
            self.entry(actor, seq)?.epoch
        })
    }

    /// The truncations other slots still owe, in key order.
    pub fn owed(&self) -> Vec<(pb::Actor, u64)> {
        self.owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    pub(super) fn owe(&self, prefix: &[u8], kind: i32, through: u64) {
        if let Some(parsed) = Actor::parse(prefix, kind) {
            self.owed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(prefix.to_vec(), (parsed, through));
        }
    }

    /// Drops the obligation to have `actor`'s other slots truncate through `through`, once they have; a newer one
    /// raised meanwhile stays.
    pub fn settle(&self, actor: &Actor, through: u64) -> Result<(), Error> {
        let _lock = self.lock(actor);
        if self
            .owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&actor.prefix)
            .is_none_or(|(_, owed)| *owed != through)
        {
            return Ok(());
        }
        let mut batch = WriteBatch::default();
        batch.delete(owed_key(actor));
        self.commit(batch)?;
        self.owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&actor.prefix);
        Ok(())
    }

    /// Notes whether `actor` has committed entries beyond its flushed point.
    pub(super) fn mark(&self, prefix: &[u8], claim: &pb::ClaimRecord) {
        let mut dirty = self.dirty.lock().unwrap_or_else(PoisonError::into_inner);
        if claim.committed <= claim.flushed {
            dirty.remove(prefix);
        } else if !dirty.contains_key(prefix)
            && let Some(parsed) = Actor::parse(prefix, claim.kind)
        {
            dirty.insert(prefix.to_vec(), parsed);
        }
    }

    /// The actors of `[start, end)` (`end` 0 meaning 2⁶⁴) with committed entries not yet flushed, in key order.
    pub fn dirty(&self, start: u64, end: u64) -> Vec<pb::Actor> {
        let span = span(start, end);
        let bounds = span.bounds().expect("a hash span is never empty");
        self.dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .range::<[u8], _>(bounds)
            .map(|(_, actor)| actor.clone())
            .collect()
    }

    /// What a flush writes: a prefix of complete committed entries under `max_bytes` (one larger entry is atomic),
    /// or `None` when nothing committed is unflushed.
    /// Keys come from the log, not the overlay, which may already hold a newer, uncommitted value.
    pub fn pending(&self, actor: &Actor, max_bytes: u64) -> Result<Option<Pending>, Error> {
        let _lock = self.lock(actor);
        let claim = self.stored(actor)?;
        if claim.committed <= claim.flushed {
            return Ok(None);
        }
        let mut changes = BTreeMap::new();
        let mut alarm = claim.flushed_alarm_ms;
        let mut through = claim.flushed;
        let mut epoch = claim.flushed_epoch;
        let mut moved = claim.moved;
        let mut bytes = 0;
        let mut limited = false;
        let range = KeyRange::new(
            log_key(actor, claim.flushed + 1),
            log_key(actor, claim.committed + 1),
        );
        for item in self.engine.scan(&range)? {
            let (_, raw) = item?;
            let entry = pb::Entry::decode(raw.as_slice()).map_err(|e| corrupt("a log entry", e))?;
            if entry.seq != through + 1 {
                return Err(missing(through + 1));
            }
            let size = entry.encoded_len() as u64;
            if through > claim.flushed && bytes + size > max_bytes {
                limited = true;
                break;
            }
            bytes += size;
            through = entry.seq;
            epoch = entry.epoch;
            if entry.kind == EntryKind::Move as i32 {
                moved.get_or_insert(pb::LogEnd {
                    seq: through,
                    epoch,
                });
            }
            for change in entry.changes {
                changes.insert(change.key, change.value);
            }
            if let Some(at) = entry.alarm {
                alarm = at.at_ms;
            }
        }
        if !limited && through != claim.committed {
            return Err(missing(through + 1));
        }
        Ok(Some(Pending {
            actor: Actor::parse(&actor.prefix, claim.kind)
                .ok_or_else(|| Error::Invalid("an actor prefix does not parse".into()))?,
            flushed: claim.flushed,
            through,
            more: through < claim.committed,
            epoch,
            alarm,
            moved,
            changes: changes
                .into_iter()
                .map(|(key, value)| (key, value.map(Into::into)))
                .collect(),
        }))
    }

    /// Writes entries at the slot's promise (epoch and holder), once its log holds the holder's entry before them. An
    /// entry the slot already has at the same epoch is skipped; one at another epoch is an old epoch's uncommitted tail,
    /// which is truncated with the overlay changes it made.
    pub fn append(&self, actor: &Actor, request: &pb::AppendRequest) -> Result<Outcome, Error> {
        let Some(holder) = &request.holder else {
            return invalid("an append names its holder");
        };
        let Some(first) = request.entries.first() else {
            return invalid("an append carries entries");
        };
        let mut epoch = request.prev_epoch;
        for (i, entry) in request.entries.iter().enumerate() {
            if entry.encoded_len() > bedrock_lib::kv::MAX_ENTRY_BYTES {
                return invalid("entry exceeds the byte limit");
            }
            if first.seq == 0 || entry.seq != first.seq + i as u64 {
                return invalid("entries are consecutive from sequence 1 or later");
            }
            if entry.epoch < epoch || entry.epoch > request.epoch {
                return invalid("entry epochs rise from prev_epoch to the request's epoch");
            }
            epoch = entry.epoch;
        }
        let last = first.seq + request.entries.len() as u64 - 1;

        let _lock = self.lock(actor);
        self.check_sealed(actor)?;
        let old = self.load(actor)?;
        if let Some(refused) = buried(&old) {
            return Ok(Outcome::new(refused));
        }
        let voting = !old.repaired;
        if old.epoch != request.epoch || old.holder.as_ref() != Some(holder) {
            return Ok(Outcome::new(answer(Refusal::NotPromised, &old, voting)));
        }
        if request.version < old.version {
            return Ok(Outcome::new(answer(Refusal::StaleVersion, &old, voting)));
        }
        let old_end = end(&old);
        // S3 holds everything through `flushed`, which is committed, so the holder's copies of it match.
        let (prev, prev_epoch) = if first.seq - 1 < old.flushed {
            (old.flushed, old.flushed_epoch)
        } else {
            (first.seq - 1, request.prev_epoch)
        };
        if prev > old_end.seq || self.epoch_at(actor, &old, prev)? != prev_epoch {
            return Ok(Outcome::new(answer(Refusal::LogGap, &old, voting)));
        }
        let mut entries = request.entries.iter().filter(|e| e.seq > old.flushed);
        // Skip what the slot already has; the first entry it lacks or holds at another epoch starts the write.
        let mut fresh = Vec::new();
        let mut conflict = None;
        for entry in entries.by_ref() {
            if entry.seq > old_end.seq {
                fresh.push(entry);
                break;
            }
            if self.epoch_at(actor, &old, entry.seq)? != entry.epoch {
                conflict = Some(entry.seq);
                fresh.push(entry);
                break;
            }
        }
        fresh.extend(entries);

        // Only growth past the bounds waits for a flush: a new epoch's recovery that replaces an old tail with as much
        // or less still goes through.
        let added: i64 = fresh.iter().map(|e| log_bytes(actor, e)).sum();
        let replaced: i64 = match conflict {
            Some(from) => self
                .entries(actor, from, old_end.seq)?
                .iter()
                .map(|e| log_bytes(actor, e))
                .sum(),
            None => 0,
        };
        let full = added > replaced
            && fresh.last().is_some_and(|last| {
                last.seq - old.flushed > MAX_UNFLUSHED_ENTRIES
                    || self.unflushed().max(0) as u64 >= self.max_unflushed
            });
        if full {
            // The log matches the holder's up to its own end, or up to the conflict, so it still learns the commit
            // point there: without it the slot could never truncate, and would stay full.
            let matched = conflict.map_or(old_end.seq, |from| from - 1);
            let commit = request.commit.min(last).min(matched);
            if commit > old.committed {
                let new = pb::ClaimRecord {
                    committed: commit,
                    ..old.clone()
                };
                if deletes(&new) {
                    return self.bury(actor, &old, new, &[]);
                }
                let batch = WriteBatch::default();
                self.save_and_commit(batch, actor, &old, &new)?;
                self.mark(&actor.prefix, &new);
            }
            return Err(Error::Backpressure);
        }
        let mut new = pb::ClaimRecord {
            version: request.version,
            // A repair can copy a promise beside a record of another kind: the log is the writer's (#243).
            kind: actor.kind,
            ..old.clone()
        };
        let mut batch = WriteBatch::default();
        let mut logged = 0;
        // Overlay records to write (`None` removes one, so reads fall back to S3).
        let mut overlay: BTreeMap<Vec<u8>, Option<pb::OverlayRecord>> = BTreeMap::new();
        if let Some(from) = conflict {
            logged -= self.truncate_tail(actor, &mut new, from, &mut batch, &mut overlay)?;
        }
        for entry in &fresh {
            let encoded = entry.encode_to_vec();
            logged += (actor.prefix.len() + 12 + encoded.len()) as i64;
            batch.put(log_key(actor, entry.seq), encoded);
            for change in &entry.changes {
                overlay.insert(
                    data_key(actor, &change.key),
                    Some(pb::OverlayRecord {
                        seq: entry.seq,
                        value: change.value.as_deref().map(<[u8]>::to_vec),
                    }),
                );
            }
            if let Some(alarm) = &entry.alarm {
                new.alarm_ms = alarm.at_ms;
            }
            // A `MOVE` (S-17) or `DELETE` (S-05b) ends the holder's claim like a release.
            let ends = [EntryKind::Release, EntryKind::Move, EntryKind::Delete]
                .map(|k| k as i32)
                .contains(&entry.kind);
            if ends && entry.epoch == request.epoch {
                new.released = true;
            }
            if entry.kind == EntryKind::Delete as i32 && new.deleting.is_none() {
                new.deleting = Some(pb::LogEnd {
                    seq: entry.seq,
                    epoch: entry.epoch,
                });
            }
            new.end = Some(pb::LogEnd {
                seq: entry.seq,
                epoch: entry.epoch,
            });
        }
        // The slot's log matches the holder's through `last`, so it may learn the commit point up to there.
        let commit = request.commit.min(last);
        new.committed = new.committed.max(commit.min(end(&new).seq));
        // A repaired slot votes again once a claim above its reservation has committed an entry (`Replicate`).
        if new.repaired && request.epoch > new.reserved && commit > old.flushed {
            let epoch_of = |seq: u64| match fresh.iter().find(|e| e.seq == seq) {
                Some(entry) => Ok(entry.epoch),
                None => self.epoch_at(actor, &new, seq),
            };
            if epoch_of(commit)? == request.epoch {
                new.repaired = false;
            }
        }
        if deletes(&new) {
            return self.bury(actor, &old, new, &fresh);
        }
        let mut delta = 0;
        for (key, record) in overlay {
            if let Some(prev) = self.engine.get(&key)? {
                delta -= (key.len() + prev.len()) as i64;
            }
            match record {
                Some(record) => {
                    let encoded = record.encode_to_vec();
                    delta += (key.len() + encoded.len()) as i64;
                    batch.put(key, encoded);
                }
                None => {
                    batch.delete(key);
                }
            }
        }
        let fsync = self.save_and_commit(batch, actor, &old, &new)?;
        self.unflushed.fetch_add(logged, Ordering::Relaxed);
        self.mark(&actor.prefix, &new);
        Ok(Outcome {
            answer: answer(Refusal::None, &new, voting),
            overlay: delta,
            fsync: Some(fsync),
        })
    }

    /// Drops the log from `from` (an old epoch's uncommitted tail) and restores the overlay and alarm it changed from
    /// the rest of the log, or from S3's state where the log no longer has them. Returns the log bytes dropped.
    fn truncate_tail(
        &self,
        actor: &Actor,
        claim: &mut pb::ClaimRecord,
        from: u64,
        batch: &mut WriteBatch,
        overlay: &mut BTreeMap<Vec<u8>, Option<pb::OverlayRecord>>,
    ) -> Result<i64, Error> {
        let log = self.entries(actor, claim.flushed + 1, end(claim).seq)?;
        let (kept, dropped) = log.split_at(log.partition_point(|e| e.seq < from));
        batch.delete_range(KeyRange::new(
            log_key(actor, from),
            log_key(actor, end(claim).seq + 1),
        ));
        // The last value the kept log wrote to each key, deletes included.
        let mut last = BTreeMap::new();
        for entry in kept {
            for change in &entry.changes {
                last.insert(change.key.as_slice(), (entry.seq, &change.value));
            }
        }
        for change in dropped.iter().flat_map(|e| &e.changes) {
            let restored = last
                .get(change.key.as_slice())
                .map(|(seq, value)| pb::OverlayRecord {
                    seq: *seq,
                    value: value.as_deref().map(<[u8]>::to_vec),
                });
            overlay.insert(data_key(actor, &change.key), restored);
        }
        if claim.deleting.is_some_and(|d| d.seq >= from) {
            claim.deleting = None;
        }
        if dropped.iter().any(|e| e.alarm.is_some()) {
            claim.alarm_ms = kept
                .iter()
                .rev()
                .find_map(|e| e.alarm.as_ref())
                .map_or(claim.flushed_alarm_ms, |alarm| alarm.at_ms);
        }
        claim.end = Some(match kept.last() {
            Some(e) => pb::LogEnd {
                seq: e.seq,
                epoch: e.epoch,
            },
            None => pb::LogEnd {
                seq: claim.flushed,
                epoch: claim.flushed_epoch,
            },
        });
        Ok(dropped.iter().map(|e| log_bytes(actor, e)).sum())
    }

    /// Writes `new`, whose `DELETE` committed, as the actor's tombstone (S-05b, `Replicate` in `volume.tla`): one batch
    /// drops its log, overlay, alarm and owed truncation, and keeps only the claim, which then refuses reservations,
    /// claims, appends and reads with `DELETED`. `fresh` holds entries of the request not written yet; the `DELETE` is
    /// there or in the log. Answers `DELETED`.
    pub(super) fn bury(
        &self,
        actor: &Actor,
        old: &pb::ClaimRecord,
        new: pb::ClaimRecord,
        fresh: &[&pb::Entry],
    ) -> Result<Outcome, Error> {
        let delete = new.deleting.expect("a claim that deletes has its DELETE");
        let at = match fresh.iter().find(|e| e.seq == delete.seq) {
            Some(entry) => entry.committed_at,
            None => self.entry(actor, delete.seq)?.committed_at,
        };
        self.entomb(actor, old, new, delete, at)
    }

    /// Replaces everything stored of the actor with its tombstone: deleted by the entry `delete` at `at`, the start of the
    /// grace period.
    pub(super) fn entomb(
        &self,
        actor: &Actor,
        old: &pb::ClaimRecord,
        new: pb::ClaimRecord,
        delete: pb::LogEnd,
        at: u64,
    ) -> Result<Outcome, Error> {
        let (mut logged, mut overlay) = (0, 0);
        // Key by key, as this reads every key anyway: deleting a namespace erases many small actors at once (#245), and a
        // range delete for each made 100,000 of them take 556 s instead of 126 s, likely because they slow later scans.
        let mut batch = WriteBatch::default();
        for item in self.engine.scan(&KeyRange::prefix(actor.prefix.clone()))? {
            let (key, value) = item?;
            let name = &key[actor.prefix.len()..];
            let size = (key.len() + value.len()) as i64;
            if name.starts_with(b"log/") {
                logged += size;
            } else if name.starts_with(b"data/") {
                overlay += size;
            }
            batch.delete(key);
        }
        let end = end(&new);
        let tomb = pb::ClaimRecord {
            released: true,
            committed: end.seq,
            flushed: end.seq,
            flushed_epoch: end.epoch,
            alarm_ms: None,
            flushed_alarm_ms: None,
            deleting: None,
            deleted: Some(delete),
            deleted_at_ms: at,
            ..new
        };
        let fsync = self.save_and_commit(batch, actor, old, &tomb)?;
        self.unflushed.fetch_sub(logged, Ordering::Relaxed);
        self.mark(&actor.prefix, &tomb);
        self.owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&actor.prefix);
        Ok(Outcome {
            answer: answer(Refusal::Deleted, &tomb, !tomb.repaired),
            overlay: -overlay,
            fsync: Some(fsync),
        })
    }

    /// Drops the log and overlay through `through`, which S3 now holds (S-05's maintainer calls this). Only committed
    /// entries can be dropped, so a slot that knows less is committed truncates that far and answers `Behind`; its
    /// `flushed` says how far it got. Without that, a lagging slot whose log is full could never shrink.
    pub fn truncate(&self, actor: &Actor, through: u64) -> Result<Outcome, Error> {
        self.truncate_and(actor, through, false)
    }

    /// [`Store::truncate`] by the actor's maintainer, which also records, in the same batch, that the actor's other
    /// slots owe a truncation through `through` until [`Store::settle`]: the obligation survives a restart and moves
    /// with the range. An obligation only rises: a lower one leaves a higher one in place.
    pub fn truncate_owing(&self, actor: &Actor, through: u64) -> Result<Outcome, Error> {
        self.truncate_and(actor, through, true)
    }

    fn truncate_and(&self, actor: &Actor, owed: u64, owe: bool) -> Result<Outcome, Error> {
        let _lock = self.lock(actor);
        let old = self.stored(actor)?;
        let voting = !old.repaired;
        let refused = if owed > old.committed {
            Refusal::Behind
        } else {
            Refusal::None
        };
        let through = owed.min(old.committed);
        // The actor's stripe lock is held, so the obligation cannot change under this check.
        // A tombstone owes nothing: a flush under way when its namespace closed (#245) can end after the erase pass.
        let owe = owe && old.deleted.is_none();
        let owed = self
            .owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&actor.prefix)
            .map_or(owed, |(_, held)| owed.max(*held));
        let mut batch = WriteBatch::default();
        if owe {
            batch.put(owed_key(actor), owed.to_be_bytes().to_vec());
        }
        if through <= old.flushed {
            if owe {
                self.commit(batch)?;
                self.owe(&actor.prefix, old.kind, owed);
            }
            return Ok(Outcome::new(answer(refused, &old, voting)));
        }
        let log = self.entries(actor, old.flushed + 1, through)?;
        let mut new = old.clone();
        batch.delete_range(KeyRange::new(
            log_key(actor, old.flushed + 1),
            log_key(actor, through + 1),
        ));
        let mut delta = 0;
        let mut seen = BTreeSet::new();
        for entry in &log {
            for change in &entry.changes {
                let key = data_key(actor, &change.key);
                if !seen.insert(key.clone()) {
                    continue;
                }
                let record = self.overlay(&key)?;
                if record.as_ref().is_some_and(|r| r.seq <= through) {
                    delta -= overlay_size(&key, record.as_ref());
                    batch.delete(key);
                }
            }
            if let Some(alarm) = &entry.alarm {
                new.flushed_alarm_ms = alarm.at_ms;
            }
            // Only committed entries are truncated, in order, so the first `MOVE` truncated is the log's first (S-17).
            if entry.kind == EntryKind::Move as i32 && new.moved.is_none() {
                new.moved = Some(pb::LogEnd {
                    seq: entry.seq,
                    epoch: entry.epoch,
                });
            }
        }
        new.flushed = through;
        new.flushed_epoch = self.epoch_at(actor, &old, through)?;
        let fsync = self.save_and_commit(batch, actor, &old, &new)?;
        let freed: i64 = log.iter().map(|e| log_bytes(actor, e)).sum();
        self.unflushed.fetch_sub(freed, Ordering::Relaxed);
        self.mark(&actor.prefix, &new);
        if owe {
            self.owe(&actor.prefix, new.kind, owed);
        }
        Ok(Outcome {
            answer: answer(refused, &new, voting),
            overlay: delta,
            fsync: Some(fsync),
        })
    }

    /// Takes S3's state of the actor at `seq`, whose entry has `epoch`, with the alarm `alarm` there, as this slot's
    /// flushed point when its log ends below it (S-06, `Skip` in `volume.tla`). A holder that recovered from a slot
    /// that truncated cannot resend what S3 holds, while this slot kept every promise and reservation, so it keeps its
    /// vote. S3 holds only committed entries, so what the slot had up to there is either the same or could never commit.
    /// Only to an S3 point no newer than the slot's promise: the promised holder's log then holds it, so its appends
    /// continue S3's state, while a holder a newer one fenced may lack it. The answer is `None` when the log already
    /// reaches `seq` or `epoch` is above the promise. `moved` is the first `MOVE` S3 holds (S-17), which the slot keeps
    /// as its own, so a later `MOVE` never takes its place.
    #[allow(clippy::too_many_arguments)]
    pub fn skip(
        &self,
        actor: &Actor,
        holder: &pb::Holder,
        promise: u64,
        seq: u64,
        epoch: u64,
        alarm: Option<u64>,
        moved: Option<pb::LogEnd>,
    ) -> Result<Option<Outcome>, Error> {
        let _lock = self.lock(actor);
        self.check_sealed(actor)?;
        let old = self.load(actor)?;
        let old_end = end(&old);
        // Only for the holder whose append found the gap, while the slot still promises it: another claim may have come
        // in since.
        let promised = old.holder.as_ref() == Some(holder) && old.epoch == promise;
        if !promised || old_end.seq >= seq || epoch > old.epoch || old.deleted.is_some() {
            return Ok(None);
        }
        let log = self.entries(actor, old.flushed + 1, old_end.seq)?;
        let mut batch = WriteBatch::default();
        batch.delete_range(KeyRange::new(
            log_key(actor, old.flushed + 1),
            log_key(actor, old_end.seq + 1),
        ));
        // Every overlay record is older than `seq`: reads of those keys go to S3.
        let mut delta = 0;
        let mut seen = BTreeSet::new();
        for entry in &log {
            for change in &entry.changes {
                let key = data_key(actor, &change.key);
                if seen.insert(key.clone())
                    && let Some(prev) = self.engine.get(&key)?
                {
                    delta -= (key.len() + prev.len()) as i64;
                    batch.delete(key);
                }
            }
        }
        let new = pb::ClaimRecord {
            end: Some(pb::LogEnd { seq, epoch }),
            committed: old.committed.max(seq),
            flushed: seq,
            flushed_epoch: epoch,
            alarm_ms: alarm,
            flushed_alarm_ms: alarm,
            moved: old.moved.or(moved),
            kind: actor.kind,
            // The dropped log ends below S3, which holds only committed entries and never a `DELETE`: a slot that knows
            // its `DELETE` committed is a tombstone, so it never flushes one.
            deleting: None,
            ..old.clone()
        };
        let fsync = self.save_and_commit(batch, actor, &old, &new)?;
        let freed: i64 = log.iter().map(|e| log_bytes(actor, e)).sum();
        self.unflushed.fetch_sub(freed, Ordering::Relaxed);
        self.mark(&actor.prefix, &new);
        Ok(Some(Outcome {
            answer: answer(Refusal::None, &new, !new.repaired),
            overlay: delta,
            fsync: Some(fsync),
        }))
    }
}
