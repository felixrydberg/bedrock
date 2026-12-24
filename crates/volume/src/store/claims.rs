//! Reservations, claims, lease endings, DC imports and tombstone expiry.

use std::sync::PoisonError;

use bedrock_lib::storage::{KeyRange, WriteBatch};
use bedrock_lib::volume as pb;
use pb::Refusal;
use tokio::time::Instant;

use super::keys::gone_key;
use super::{Actor, Error, MAX_LIMIT, Store, answer, buried};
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
    /// first, at most [`MAX_LIMIT`]: each actor and its `DELETE` (S-05b).
    pub fn expired(
        &self,
        start: u64,
        end: u64,
        before_ms: u64,
    ) -> Result<Vec<(pb::Actor, pb::LogEnd)>, Error> {
        let range = KeyRange::new(
            b"gone/".to_vec(),
            [b"gone/".as_slice(), &before_ms.to_be_bytes()].concat(),
        );
        let mut expired = Vec::new();
        // ponytail: one index for every range; key it by hash first if many tombstones wait at once.
        for item in self.engine.scan(&range)? {
            let (key, _) = item?;
            let prefix = [b"s/".as_slice(), &key[13..]].concat();
            let Some(hash) = prefix.get(2..10) else {
                continue;
            };
            let hash = u64::from_be_bytes(hash.try_into().unwrap());
            if hash < start || (end != 0 && hash >= end) {
                continue;
            }
            let Some(parsed) = Actor::parse(&prefix, 0) else {
                continue;
            };
            let claim = self.load(&Actor::new(&parsed)?)?;
            if let Some(deleted) = claim.deleted {
                expired.push((
                    pb::Actor {
                        kind: claim.kind,
                        ..parsed
                    },
                    deleted,
                ));
                if expired.len() == MAX_LIMIT as usize {
                    break;
                }
            }
        }
        Ok(expired)
    }

    /// Drops the tombstone index entry of `deleted` (S-05b): its range database no longer holds the actor, or this node
    /// never purges it (its first slot is in another cell). The tombstone itself stays, so the actor's ID is never
    /// claimed again.
    pub fn unindex(&self, actor: &Actor, deleted: pb::LogEnd) -> Result<(), Error> {
        let _lock = self.lock(actor);
        let old = self.load(actor)?;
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
        let new = pb::ClaimRecord {
            ended,
            ..old.clone()
        };
        let batch = WriteBatch::default();
        self.save_and_commit(batch, actor, &old, &new)?;
        Ok(())
    }
}
