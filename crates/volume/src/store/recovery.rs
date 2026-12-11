//! Startup recovery, range clearing and peer repair/handoff installation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::PoisonError;
use std::sync::atomic::Ordering;

use bedrock_lib::storage::{ErrorContext, KeyRange, StorageError, WriteBatch};
use bedrock_lib::volume as pb;
use prost::Message;

use super::claims::endings;
use super::keys::alarm_actor;
use super::spans::{FRESH, HELD, Marks, REPAIRED, SEALED, STALE};
use super::{
    Actor, Error, Spans, Store, bad_alarm_key, claim_key, corrupt, deletes, end, invalid,
    prefix_len, span,
};

impl Store {
    /// Drops every record and mark of `[start, end)`, in one batch: a range this node no longer owns, or one it is about
    /// to copy again. It holds every stripe lock meanwhile, so no write admitted before it lands after the delete.
    pub fn clear(&self, start: u64, end: u64) -> Result<(), Error> {
        // ponytail: blocks every actor's writes for one clear; lock only the span's stripes if clears get frequent.
        let _stripes: Vec<_> = self
            .locks
            .iter()
            .map(|l| l.lock().unwrap_or_else(PoisonError::into_inner))
            .collect();
        let mut batch = WriteBatch::default();
        batch.delete_range(span(start, end));
        let (freed, _) = self.tally(start, end)?;
        // ponytail: scans the whole alarm and tombstone indexes; keep them per range if clears get frequent.
        for (index, at) in [(b"alarm/".as_slice(), 14), (b"gone/".as_slice(), 13)] {
            for item in self.engine.scan(&KeyRange::prefix(index.to_vec()))? {
                let (key, _) = item?;
                let hash = key
                    .get(at..at + 8)
                    .map(|h| u64::from_be_bytes(h.try_into().unwrap()));
                if hash.is_some_and(|h| h >= start && (end == 0 || h < end)) {
                    batch.delete(key);
                }
            }
        }
        let mut marks = self.marks();
        let mut next = Marks {
            held: marks.held.clone(),
            sealed: marks.sealed.clone(),
            repaired: marks.repaired.clone(),
            stale: marks.stale.clone(),
            copying: marks.copying.clone(),
            ..*marks
        };
        next.held.remove(start, end);
        next.sealed.remove(start, end);
        next.repaired.remove(start, end);
        next.stale.add(start, end);
        batch.put(HELD.to_vec(), next.held.encode());
        batch.put(SEALED.to_vec(), next.sealed.encode());
        batch.put(REPAIRED.to_vec(), next.repaired.encode());
        batch.put(STALE.to_vec(), next.stale.encode());
        self.commit(batch)?;
        *marks = next;
        drop(marks);
        self.unflushed.fetch_sub(freed, Ordering::Relaxed);
        let outside = |prefix: &Vec<u8>| {
            let hash = u64::from_be_bytes(prefix[2..10].try_into().unwrap());
            hash < start || (end != 0 && hash >= end)
        };
        self.dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|k, _| outside(k));
        self.owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|k, _| outside(k));
        self.alarm_summaries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|k, _| outside(k));
        Ok(())
    }

    /// The log bytes of `[start, end)` and its claims and owed truncations, by actor prefix.
    #[allow(clippy::type_complexity)]
    fn tally(
        &self,
        start: u64,
        end: u64,
    ) -> Result<(i64, Vec<(Vec<u8>, Option<pb::ClaimRecord>, Option<u64>)>), Error> {
        let mut logged = 0;
        let mut actors: Vec<(Vec<u8>, Option<pb::ClaimRecord>, Option<u64>)> = Vec::new();
        for item in self.engine.scan(&span(start, end))? {
            let (key, value) = item?;
            let Some(at) = prefix_len(&key) else {
                continue;
            };
            if actors.last().is_none_or(|(p, _, _)| p[..] != key[..at]) {
                actors.push((key[..at].to_vec(), None, None));
            }
            let actor = actors.last_mut().unwrap();
            let name = &key[at..];
            if name == b"claim" {
                actor.1 = Some(
                    pb::ClaimRecord::decode(value.as_slice()).map_err(|e| corrupt("a claim", e))?,
                );
            } else if name.starts_with(b"log/") {
                logged += (key.len() + value.len()) as i64;
            } else if name == b"owed" {
                actor.2 = <[u8; 8]>::try_from(value.as_slice())
                    .ok()
                    .map(u64::from_be_bytes);
            }
        }
        Ok((logged, actors))
    }

    /// Takes a copied span into the flush state: its actors with committed entries not yet flushed and its owed
    /// truncations. [`Store::install`] already counted its log bytes. The span is not served while it is copied, so
    /// nothing else changes it meanwhile.
    pub fn adopt(&self, start: u64, end: u64) -> Result<(), Error> {
        let (_, actors) = self.tally(start, end)?;
        for (prefix, claim, owed) in actors {
            let Some(claim) = claim else { continue };
            self.mark(&prefix, &claim);
            if let Some(through) = owed {
                self.owe(&prefix, claim.kind, through);
            }
        }
        Ok(())
    }

    /// Installs one actor's records, copied from another slot. A range handoff (`repair` false) copies the sealed leaving
    /// owner as it is. A repair keeps the more advanced log of the slot here and the copy, with its overlay, and the
    /// higher promise and reservation, and marks the actor `repaired`; a copy that is itself repaired is no voting peer
    /// and is skipped, as are its maintainer obligations (`owed`), which belong to the cell copied from. Call
    /// [`Store::adopt`] once the copy is done, to rebuild flush state.
    pub fn install(&self, records: &[pb::Record], repair: bool) -> Result<(), Error> {
        let Some(at) = records.first().and_then(|r| prefix_len(&r.key)) else {
            return Ok(());
        };
        let prefix = &records[0].key[..at];
        let claim_at = [prefix, b"claim".as_slice()].concat();
        let Some(claim) = records.iter().find(|r| r.key == claim_at) else {
            return Ok(());
        };
        if records.iter().any(|r| !r.key.starts_with(prefix)) {
            return invalid("copied records span more than one actor");
        }
        let copied =
            pb::ClaimRecord::decode(claim.value.as_slice()).map_err(|e| corrupt("a claim", e))?;
        let parsed = Actor::parse(prefix, copied.kind)
            .ok_or_else(|| Error::Invalid("a copied actor prefix does not parse".into()))?;
        let actor = Actor::new(&parsed)?;
        let _lock = self.lock(&actor);
        // A tombstone is a committed fact, so it is copied even from a repaired slot. Otherwise a repaired copy is no
        // voting peer and its log is not taken, but it saw the actor: the actor stays repaired here, above what that copy
        // reserved, rather than voting as an actor no slot saw (#77 / B-58).
        if repair && copied.repaired && copied.deleted.is_none() {
            let stored = self
                .engine
                .get(&claim_key(&actor))?
                .map(|bytes| {
                    pb::ClaimRecord::decode(bytes.as_slice()).map_err(|e| corrupt("a claim", e))
                })
                .transpose()?;
            let old = stored.clone().unwrap_or_default();
            let mut seen = stored.unwrap_or_else(|| pb::ClaimRecord {
                version: copied.version,
                kind: copied.kind,
                imported: copied.imported,
                ..Default::default()
            });
            seen.repaired = true;
            seen.reserved = seen.reserved.max(copied.reserved).max(copied.epoch);
            let mut batch = WriteBatch::default();
            self.save(&mut batch, &actor, &old, &seen)?;
            self.commit(batch)?;
            return Ok(());
        }
        let here = self
            .engine
            .get(&claim_key(&actor))?
            .map(|bytes| {
                pb::ClaimRecord::decode(bytes.as_slice()).map_err(|e| corrupt("a claim", e))
            })
            .transpose()?;
        if let Some(tomb) = here
            .as_ref()
            .filter(|h| h.deleted.is_some())
            .or(copied.deleted.is_some().then_some(&copied))
        {
            return self.install_tombstone(&actor, here.as_ref(), &copied, tomb.clone(), repair);
        }
        let last = |c: &pb::ClaimRecord| {
            let end = end(c);
            (end.epoch, end.seq)
        };
        let mut batch = WriteBatch::default();
        let take = here.as_ref().is_none_or(|h| last(&copied) > last(h));
        // Log bytes count towards backpressure from when they are on disk, as `recover` counts them: those replaced
        // leave, those copied enter. A copy cut short is then cleared without miscounting.
        let mut logged = 0;
        let mut new = if take {
            let is_log = |key: &[u8]| key[at..].starts_with(b"log/");
            for item in self.engine.scan(&KeyRange::prefix(prefix.to_vec()))? {
                let (key, value) = item?;
                if is_log(&key) {
                    logged -= (key.len() + value.len()) as i64;
                }
            }
            logged += records
                .iter()
                .filter(|r| is_log(&r.key))
                .map(|r| (r.key.len() + r.value.len()) as i64)
                .sum::<i64>();
            batch.delete_range(KeyRange::prefix(prefix.to_vec()));
            for record in records {
                if record.key != claim.key && !(repair && record.key[at..] == *b"owed") {
                    batch.put(record.key.clone(), record.value.clone());
                }
            }
            copied.clone()
        } else {
            let mut kept = here.clone().unwrap();
            // Logs that end at the same entry are the same log (Raft's log matching), so the further commit point holds.
            if last(&copied) == last(&kept) {
                kept.committed = kept.committed.max(copied.committed);
            }
            kept
        };
        if let Some(here) = &here {
            let promise = if copied.epoch > here.epoch {
                &copied
            } else {
                here
            };
            new.epoch = promise.epoch;
            new.holder = promise.holder.clone();
            new.released = promise.released && new.end == promise.end;
            new.ended = endings(here.ended.iter().chain(&copied.ended).cloned(), new.epoch);
            new.reserved = here.reserved.max(copied.reserved);
            new.version = here.version.max(copied.version);
        }
        if repair {
            new.repaired = true;
        }
        let old = here.unwrap_or_default();
        self.save(&mut batch, &actor, &old, &new)?;
        self.commit(batch)?;
        // A copied log may replace an earlier summary at the same sequence boundaries.
        self.alarm_summaries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&actor.prefix);
        if end(&new).seq > new.committed || (!new.released && new.alarm_ms.is_some()) {
            self.alarms
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(actor.prefix.clone());
        }
        self.unflushed.fetch_add(logged, Ordering::Relaxed);
        // The copy's commit point can reach the kept log's `DELETE`.
        if deletes(&new) {
            self.bury(&actor, &new, new.clone(), &[])?;
        }
        Ok(())
    }

    /// Installs a tombstone (S-05b): the one here, or `tomb` copied from another slot. The actor's other records here
    /// are dropped, and the higher promise and reservation kept.
    fn install_tombstone(
        &self,
        actor: &Actor,
        here: Option<&pb::ClaimRecord>,
        copied: &pb::ClaimRecord,
        mut tomb: pb::ClaimRecord,
        repair: bool,
    ) -> Result<(), Error> {
        let old = here.cloned().unwrap_or_default();
        for other in [&old, copied] {
            if other.epoch > tomb.epoch {
                tomb.epoch = other.epoch;
                tomb.holder = other.holder.clone();
            }
            tomb.reserved = tomb.reserved.max(other.reserved);
            tomb.version = tomb.version.max(other.version);
        }
        tomb.repaired |= repair;
        let mut logged = 0;
        for item in self.engine.scan(&KeyRange::prefix(actor.prefix.clone()))? {
            let (key, value) = item?;
            if key[actor.prefix.len()..].starts_with(b"log/") {
                logged += (key.len() + value.len()) as i64;
            }
        }
        let mut batch = WriteBatch::default();
        batch.delete_range(KeyRange::prefix(actor.prefix.clone()));
        self.save(&mut batch, actor, &old, &tomb)?;
        self.commit(batch)?;
        self.unflushed.fetch_sub(logged, Ordering::Relaxed);
        self.mark(&actor.prefix, &tomb);
        self.owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&actor.prefix);
        Ok(())
    }

    /// Rebuilds the in-memory flush state and alarm hints, repairs the released-alarm index, and returns overlay bytes
    /// per actor kind for the gauge: one pass over every slot record at startup.
    // ponytail: a full scan at startup; keep running totals in a record if startup time matters.
    pub fn recover(&self) -> Result<BTreeMap<i32, i64>, Error> {
        self.alarm_summaries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        {
            let mut guard = self.marks();
            let marks = &mut *guard;
            for (key, spans) in [
                (HELD, &mut marks.held),
                (SEALED, &mut marks.sealed),
                (REPAIRED, &mut marks.repaired),
                (STALE, &mut marks.stale),
            ] {
                if let Some(bytes) = self.engine.get(key)? {
                    *spans = Spans::decode(&bytes)?;
                }
            }
            if let Some(fresh) = self.engine.get(FRESH)? {
                marks.initialized = true;
                marks.fresh = fresh == [1];
            }
        }
        let mut bytes = BTreeMap::new();
        let mut kind = 0;
        let mut logged = 0;
        let mut alarm_keys = BTreeSet::new();
        for item in self.engine.scan(&KeyRange::prefix(*b"alarm/"))? {
            let (key, _) = item?;
            let suffix = key.get(14..).ok_or_else(bad_alarm_key)?;
            alarm_actor(&[b"s/".as_slice(), suffix].concat())?;
            alarm_keys.insert(key);
        }
        let mut alarm_repairs = WriteBatch::default();
        for item in self.engine.scan(&KeyRange::prefix(*b"s/"))? {
            let (key, value) = item?;
            // `s/`, the hash, then `{namespace}\0{id}\0` and the record's name.
            let Some(at) = prefix_len(&key) else {
                continue;
            };
            let name = &key[at..];
            if name == b"claim" {
                let claim =
                    pb::ClaimRecord::decode(value.as_slice()).map_err(|e| corrupt("a claim", e))?;
                kind = claim.kind;
                let pending = end(&claim).seq > claim.committed;
                // A repaired actor stays hinted until a claim lifts it, alarm or not.
                if claim.repaired && claim.deleted.is_none() && claim.moved.is_none() {
                    self.alarms
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(key[..at].to_vec());
                }
                if (pending || claim.alarm_ms.is_some())
                    && let Some(parsed) = Actor::parse(&key[..at], kind)
                {
                    let actor = Actor::new(&parsed)?;
                    // Pending tails may commit an alarm even when the current claim field is clear.
                    if pending || !claim.released {
                        self.alarms
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .insert(key[..at].to_vec());
                    }
                    if let Some(key) = self.alarm_key(&actor, &claim, None)?
                        && !alarm_keys.remove(&key)
                    {
                        alarm_repairs.put(key, Vec::new());
                    }
                }
                if claim.repaired {
                    self.alarms
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(key[..at].to_vec());
                }
                self.mark(&key[..at], &claim);
            } else if name.starts_with(b"data/") {
                *bytes.entry(kind).or_default() += (key.len() + value.len()) as i64;
            } else if name.starts_with(b"log/") {
                logged += (key.len() + value.len()) as i64;
            } else if name == b"owed" {
                let through = <[u8; 8]>::try_from(value.as_slice()).map_err(|_| {
                    Error::Storage(StorageError::Corruption(ErrorContext {
                        engine: "volume",
                        instance: "volume".into(),
                        file: None,
                        partition: None,
                        detail: "an owed truncation is not 8 bytes".into(),
                    }))
                })?;
                self.owe(&key[..at], kind, u64::from_be_bytes(through));
            }
        }
        for key in alarm_keys {
            alarm_repairs.delete(key);
        }
        if !alarm_repairs.ops.is_empty() {
            self.commit(alarm_repairs)?;
        }
        self.unflushed.store(logged, Ordering::Relaxed);
        Ok(bytes)
    }
}
