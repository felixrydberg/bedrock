//! Reservations, claims, lease endings, DC imports and tombstone expiry.

use std::sync::PoisonError;

use bedrock_lib::storage::{KeyRange, WriteBatch};
use bedrock_lib::volume as pb;
use pb::Refusal;
use tokio::time::Instant;

use super::keys::gone_key;
use super::{Actor, Error, Store, answer, buried};
use crate::repair::CONFIRMED;

/// Endings of claims above the promise a slot stores; `end_lease` refuses more, and the host resends them.
const PENDING_ENDINGS: usize = 8;

/// Whether the promised holder said it stopped running the actor at this promise.
pub(super) fn lease_ended(claim: &pb::ClaimRecord) -> bool {
    claim.holder.is_some()
        && claim
            .ended
            .iter()
            .any(|e| e.epoch == claim.epoch && e.holder == claim.holder)
}

/// Endings worth keeping under a promise at `epoch`: none below it, each once, lowest first.
pub(super) fn endings(ended: impl IntoIterator<Item = pb::Ending>, epoch: u64) -> Vec<pb::Ending> {
    let mut kept: Vec<pb::Ending> = Vec::new();
    for e in ended {
        if e.epoch >= epoch && !kept.contains(&e) {
            kept.push(e);
        }
    }
    kept.sort_by_key(|e| e.epoch);
    kept
}

/// Whether `actor` names another kind than the one its log here was written as (`WrongKind` in `volume.tla`, #243). A
/// claim without an entry fixes nothing, so a slot that took one the quorum refused still takes the actor's own.
fn wrong_kind(claim: &pb::ClaimRecord, actor: &Actor) -> bool {
    claim.end.is_some() && claim.kind != actor.kind
}

impl Store {
    /// Records that the relays, asked at `asked`, listed this node as serving exactly `spans`. From the first call on,
    /// the store takes a new reservation, claim or import only in a span confirmed within [`CONFIRMED`].
    pub fn confirm(&self, asked: Instant, spans: Vec<(u64, u64)>) {
        *self
            .confirmed
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some((asked, spans));
    }

    /// Fails once the relays may have given the actor's range to another node without this one hearing of it (`Replace`
    /// in `volume.tla`, #268). Checked right before the write, so a request that waited for the actor counts too.
    fn check_confirmed(&self, actor: &Actor) -> Result<(), Error> {
        let confirmed = self
            .confirmed
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let Some((asked, spans)) = &*confirmed else {
            return Ok(());
        };
        let serves =
            |&(start, end): &(u64, u64)| start <= actor.hash && (end == 0 || actor.hash < end);
        if asked.elapsed() < CONFIRMED && spans.iter().any(serves) {
            return Ok(());
        }
        Err(Error::Unconfirmed)
    }

    /// The tombstones of `[start, end)` (`end` 0 meaning 2⁶⁴) whose `DELETE` committed before `before_ms`, oldest
    /// first, at most `limit`: each actor and its `DELETE` (S-05b).
    pub fn expired(
        &self,
        start: u64,
        end: u64,
        before_ms: u64,
        limit: usize,
    ) -> Result<Vec<(pb::Actor, pb::LogEnd)>, Error> {
        let at = |ms: u64, hash: u64| {
            [b"gone/".as_slice(), &ms.to_be_bytes(), &hash.to_be_bytes()].concat()
        };
        let mut from = at(0, start);
        let mut expired = Vec::new();
        let until = at(before_ms, 0);
        while expired.len() < limit && from < until {
            let range = KeyRange::new(from, until.clone());
            let Some(item) = self.engine.scan(&range)?.next() else {
                break;
            };
            let (key, _) = item?;
            let word = |i: usize| {
                let bytes = key.get(i..i + 8).and_then(|b| <[u8; 8]>::try_from(b).ok());
                bytes.map(u64::from_be_bytes)
            };
            let (Some(ms), Some(hash)) = (word(5), word(13)) else {
                return Err(super::damaged("a tombstone's index entry is malformed"));
            };
            // The objects of one namespace expire at one time (#245), so jump over the hashes of other ranges.
            // ponytail: a seek per entry and per other time; key the index by hash first if many times wait at once.
            if hash < start {
                from = at(ms, start);
                continue;
            }
            if end != 0 && hash >= end {
                from = at(ms + 1, start);
                continue;
            }
            from = [key.as_slice(), &[0]].concat();
            let prefix = [b"s/".as_slice(), &key[13..]].concat();
            let Some(parsed) = Actor::parse(&prefix, 0) else {
                continue;
            };
            let claim = self.stored(&Actor::new(&parsed)?)?;
            if let Some(deleted) = claim.deleted {
                expired.push((
                    pb::Actor {
                        kind: claim.kind,
                        ..parsed
                    },
                    deleted,
                ));
            }
        }
        Ok(expired)
    }

    /// Drops the tombstone index entry of `deleted` (S-05b): its range database no longer holds the actor, or this node
    /// never purges it (its first slot is in another cell). The tombstone itself stays, so the actor's ID is never
    /// claimed again.
    pub fn unindex(&self, actor: &Actor, deleted: pb::LogEnd) -> Result<(), Error> {
        let _lock = self.lock(actor);
        let old = self.stored(actor)?;
        if old.deleted == Some(deleted) {
            let mut batch = WriteBatch::default();
            Self::index(&mut batch, gone_key(actor, &old), None);
            self.commit(batch)?;
        }
        Ok(())
    }

    /// Reserves `epoch` for a claim: only above the slot's highest reservation, and never on a repaired slot (#131 /
    /// S-02b). The reservation is synced before the answer.
    pub fn reserve(&self, actor: &Actor, epoch: u64, version: u64) -> Result<pb::Answer, Error> {
        let _lock = self.lock(actor);
        self.check_sealed(actor)?;
        let old = self.load(actor)?;
        if let Some(refused) = buried(&old) {
            return Ok(refused);
        }
        let voting = !old.repaired;
        let refused = if wrong_kind(&old, actor) {
            Refusal::WrongKind
        } else if !voting {
            Refusal::NotVoting
        } else if version < old.version {
            Refusal::StaleVersion
        } else if epoch <= old.reserved {
            Refusal::StaleEpoch
        } else {
            Refusal::None
        };
        if refused != Refusal::None {
            return Ok(answer(refused, &old, voting));
        }
        self.check_confirmed(actor)?;
        let new = pb::ClaimRecord {
            reserved: epoch,
            version,
            kind: actor.kind,
            ..old.clone()
        };
        let batch = WriteBatch::default();
        self.save_and_commit(batch, actor, &old, &new)?;
        Ok(answer(refused, &new, voting))
    }

    /// Starts the actor on this slot of its new DC at `seq`, whose entry has `epoch`, with `alarm_ms` as of there: the
    /// flushed `MOVE` of a DC change or a restore's point (S-17, `Import` in `volume_dc.tla`). The slot holds no log; S3
    /// holds everything through `seq`. Repeating the same import, alarm included, is a no-op, also after claims moved the
    /// slot on; a slot holding anything else of the actor refuses with `STALE_EPOCH`. Synced before the answer.
    pub fn import(
        &self,
        actor: &Actor,
        epoch: u64,
        seq: u64,
        alarm_ms: Option<u64>,
        version: u64,
    ) -> Result<pb::Answer, Error> {
        let _lock = self.lock(actor);
        self.check_sealed(actor)?;
        let old = self.load(actor)?;
        if let Some(refused) = buried(&old) {
            return Ok(refused);
        }
        let voting = !old.repaired;
        let point = pb::Import {
            epoch,
            seq,
            alarm_ms,
        };
        if old.imported == Some(point) {
            return Ok(answer(Refusal::None, &old, voting));
        }
        // A slot in a repaired span starts repaired; the import keeps that, and the slot votes once a claim commits.
        // Endings of claims still in flight say nothing about the slot's state.
        let blank = pb::ClaimRecord {
            repaired: false,
            ended: Vec::new(),
            ..old.clone()
        };
        if blank != pb::ClaimRecord::default() {
            return Ok(answer(Refusal::StaleEpoch, &old, voting));
        }
        // An import only this node and one peer took would be missing at the range's new owner, which may have copied.
        self.check_confirmed(actor)?;
        let new = pb::ClaimRecord {
            epoch,
            reserved: epoch,
            released: true,
            version,
            committed: seq,
            end: Some(pb::LogEnd { seq, epoch }),
            flushed: seq,
            flushed_epoch: epoch,
            alarm_ms,
            flushed_alarm_ms: alarm_ms,
            kind: actor.kind,
            imported: Some(point),
            ..old.clone()
        };
        let batch = WriteBatch::default();
        self.save_and_commit(batch, actor, &old, &new)?;
        Ok(answer(Refusal::None, &new, voting))
    }

    /// The `NOT_IMPORTED` refusal while this slot has not been imported: for an actor moving into this DC (S-17).
    pub fn unimported(&self, actor: &Actor) -> Result<Option<pb::Answer>, Error> {
        let old = self.load(actor)?;
        Ok(old
            .imported
            .is_none()
            .then(|| answer(Refusal::NotImported, &old, !old.repaired)))
    }

    /// Promises `epoch` to `holder`: only above the slot's promise, at its topology version or newer, and while no other
    /// holder's lease is `live`. Returns whether this took over from a holder whose lease expired.
    pub fn claim(
        &self,
        actor: &Actor,
        holder: &pb::Holder,
        epoch: u64,
        version: u64,
        live: impl Fn(&pb::Holder) -> bool,
    ) -> Result<(pb::Answer, bool), Error> {
        let _lock = self.lock(actor);
        self.check_sealed(actor)?;
        let old = self.load(actor)?;
        if let Some(refused) = buried(&old) {
            return Ok((refused, false));
        }
        let voting = !old.repaired;
        let other = old
            .holder
            .as_ref()
            .filter(|h| *h != holder && !old.released && !lease_ended(&old));
        let refused = if wrong_kind(&old, actor) {
            Refusal::WrongKind
        } else if version < old.version {
            Refusal::StaleVersion
        } else if epoch <= old.epoch {
            Refusal::StaleEpoch
        } else if other.is_some_and(&live) {
            Refusal::LeaseLive
        } else {
            Refusal::None
        };
        if refused != Refusal::None {
            return Ok((answer(refused, &old, voting), false));
        }
        self.check_confirmed(actor)?;
        let new = pb::ClaimRecord {
            epoch,
            holder: Some(holder.clone()),
            released: false,
            version,
            kind: actor.kind,
            ..old.clone()
        };
        let batch = WriteBatch::default();
        self.save_and_commit(batch, actor, &old, &new)?;
        Ok((answer(refused, &new, voting), other.is_some()))
    }

    /// Ends the lease of the claim `holder` took at `epoch`: the holder no longer runs the actor there, so another may
    /// claim it while the holder's host heartbeats for other actors. The ending is kept for a claim that has not arrived
    /// yet, as a claim call can land after its writer gave up. `Ok` means it took effect or has none: a newer promise
    /// or a tombstone stands.
    pub fn end_lease(&self, actor: &Actor, holder: &pb::Holder, epoch: u64) -> Result<(), Error> {
        let _lock = self.lock(actor);
        self.check_sealed(actor)?;
        let old = self.load(actor)?;
        let ending = pb::Ending {
            epoch,
            holder: Some(holder.clone()),
        };
        let other_holder = epoch == old.epoch && old.holder != ending.holder;
        if epoch < old.epoch
            || other_holder
            || old.ended.contains(&ending)
            || buried(&old).is_some()
        {
            return Ok(());
        }
        let ended = endings(old.ended.iter().cloned().chain([ending]), old.epoch);
        // The current promise's ending always fits; a full list refuses another future one rather than drop a stored one.
        if epoch > old.epoch
            && ended.iter().filter(|e| e.epoch > old.epoch).count() > PENDING_ENDINGS
        {
            return Err(Error::Backpressure);
        }
        // An ending can be all a slot knows of the actor: it then names the actor's kind, which tells the alarm scanner and
        // a namespace's deletion whose it is.
        let known = old.end.is_some() || old.epoch > 0 || old.reserved > 0;
        let new = pb::ClaimRecord {
            ended,
            kind: if known { old.kind } else { actor.kind },
            ..old.clone()
        };
        let batch = WriteBatch::default();
        self.save_and_commit(batch, actor, &old, &new)?;
        Ok(())
    }
}
