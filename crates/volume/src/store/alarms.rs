//! Alarm index keys, committed-alarm summaries and due-alarm scanning.

use std::collections::BTreeSet;
use std::sync::PoisonError;

use bedrock_lib::storage::{KeyRange, WriteOp};
use bedrock_lib::volume as pb;

use super::claims::lease_ended;
use super::keys::alarm_actor;
use super::{Actor, Error, Store, bad_alarm_key, claim_key, end};

/// A due alarm hint. The receiving holder validates it against its recovered, committed alarm before invoking.
#[derive(Clone, Debug)]
pub struct AlarmCandidate {
    pub actor: pb::Actor,
    pub at_ms: u64,
    pub released: bool,
    pub holder: Option<pb::Holder>,
}

#[derive(Clone, Copy)]
pub(super) struct AlarmSummary {
    pub(super) flushed: u64,
    pub(super) flushed_epoch: u64,
    pub(super) flushed_alarm_ms: Option<u64>,
    pub(super) committed: u64,
    pub(super) alarm_ms: Option<u64>,
}

impl Store {
    /// The alarm as of the slot's commit point. A pending tail's clear or reschedule takes effect only once it commits,
    /// so until then the committed alarm is the one a Wake must match.
    fn committed_alarm(
        &self,
        actor: &Actor,
        claim: &pb::ClaimRecord,
    ) -> Result<Option<u64>, Error> {
        self.committed_alarm_in(actor, claim, None)
    }

    fn committed_alarm_in(
        &self,
        actor: &Actor,
        claim: &pb::ClaimRecord,
        pending: Option<&[WriteOp]>,
    ) -> Result<Option<u64>, Error> {
        let remember = pending.is_none();
        let pending = pending.unwrap_or_default();
        let cached = self
            .alarm_summaries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&actor.prefix)
            .copied()
            .filter(|s| {
                s.flushed == claim.flushed
                    && s.flushed_epoch == claim.flushed_epoch
                    && s.flushed_alarm_ms == claim.flushed_alarm_ms
                    && s.committed <= claim.committed
                    // A repair's batch view may replace committed log entries too.
                    && !pending.iter().any(|op| matches!(op, WriteOp::DeleteRange(range)
                        if range.contains(&claim_key(actor))))
            });
        let (from, mut alarm) = if end(claim).seq <= claim.committed {
            (claim.committed, claim.alarm_ms)
        } else if let Some(cached) = cached {
            (cached.committed, cached.alarm_ms)
        } else {
            (claim.flushed, claim.flushed_alarm_ms)
        };
        if from < claim.committed {
            let log = if pending.is_empty() {
                self.entries(actor, from + 1, claim.committed)?
            } else {
                (from + 1..=claim.committed)
                    .map(|seq| self.entry_in(actor, seq, pending))
                    .collect::<Result<Vec<_>, _>>()?
            };
            for entry in log {
                if let Some(at) = entry.alarm {
                    alarm = at.at_ms;
                }
            }
        }
        // A prospective batch must never publish a summary before its storage write succeeds.
        // Only cache while a pending tail exists; otherwise the claim field already holds the committed alarm in O(1).
        if remember {
            let mut summaries = self
                .alarm_summaries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if end(claim).seq > claim.committed {
                summaries.insert(
                    actor.prefix.clone(),
                    AlarmSummary {
                        flushed: claim.flushed,
                        flushed_epoch: claim.flushed_epoch,
                        flushed_alarm_ms: claim.flushed_alarm_ms,
                        committed: claim.committed,
                        alarm_ms: alarm,
                    },
                );
            } else {
                summaries.remove(&actor.prefix);
            }
        }
        Ok(alarm)
    }

    /// A pending clear or reschedule keeps the committed alarm indexed; otherwise preserve released hints.
    pub(super) fn alarm_key(
        &self,
        actor: &Actor,
        claim: &pb::ClaimRecord,
        pending: Option<&[WriteOp]>,
    ) -> Result<Option<Vec<u8>>, Error> {
        if !claim.released {
            return Ok(None);
        }
        let mut alarm = claim.alarm_ms;
        if end(claim).seq > claim.committed {
            alarm = self.committed_alarm_in(actor, claim, pending)?.or(alarm);
        }
        Ok(alarm.map(|at| [b"alarm/".as_slice(), &at.to_be_bytes(), &actor.prefix[2..]].concat()))
    }

    /// Hints a repaired actor to the alarm scanner, which wakes it until a claim makes this slot vote again.
    pub(super) fn heal(&self, actor: &Actor) {
        self.alarms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(actor.prefix.clone());
    }

    /// Released alarms use the durable time index. Held alarms are also scanned so a crashed holder's alarm can be
    /// delivered after its host lease expires; the caller checks that lease. These are hints, and never consume an
    /// alarm. Compute validates against recovered committed state under its input gate.
    ///
    /// Only an actor whose `DELETE` committed, whose namespace is closed, or that moved to another DC, is skipped. An uncommitted `DELETE` is an
    /// old epoch's tail: a wake may make the next claim truncate it, exactly as any other request would, so the actor
    /// still serves and its committed alarm still fires. A repaired actor is due at 0 until a claim lifts its slot.
    pub fn due_alarms(&self, now_ms: u64) -> Result<Vec<AlarmCandidate>, Error> {
        let mut due = Vec::new();
        let mut indexed = BTreeSet::new();
        for item in self.engine.scan(&KeyRange::prefix(*b"alarm/"))? {
            let (key, _) = item?;
            let at = key
                .get(6..14)
                .and_then(|v| <[u8; 8]>::try_from(v).ok())
                .ok_or_else(bad_alarm_key)?;
            let at_ms = u64::from_be_bytes(at);
            if at_ms > now_ms {
                break;
            }
            let prefix = [b"s/".as_slice(), &key[14..]].concat();
            let wire = alarm_actor(&prefix)?;
            let actor = Actor::new(&wire)?;
            let _stripe = self.lock(&actor);
            let claim = self.stored(&actor)?;
            let claim = self.close_claim(&actor, claim.kind, claim);
            if claim.released
                && self.alarm_key(&actor, &claim, None)?.as_ref() == Some(&key)
                && claim.deleted.is_none()
                && claim.moved.is_none()
            {
                indexed.insert(prefix);
                due.push(AlarmCandidate {
                    actor: pb::Actor {
                        kind: claim.kind,
                        ..wire
                    },
                    at_ms,
                    released: true,
                    holder: claim.holder,
                });
            }
        }
        // Never hold the hint lock while waiting for a stripe: every writer takes them in the other order.
        let prefixes: Vec<_> = self
            .alarms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .cloned()
            .collect();
        for prefix in prefixes {
            let wire = alarm_actor(&prefix)?;
            let actor = Actor::new(&wire)?;
            let _stripe = self.lock(&actor);
            let claim = self.stored(&actor)?;
            let claim = self.close_claim(&actor, claim.kind, claim);
            // A pending clear or reschedule above the commit point leaves the committed alarm wakeable.
            let alarm = self.committed_alarm(&actor, &claim)?;
            if end(&claim).seq <= claim.committed
                && (claim.released || alarm.is_none())
                && (!claim.repaired || claim.deleted.is_some() || claim.moved.is_some())
            {
                self.alarms
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&prefix);
                self.alarm_summaries
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&prefix);
                continue;
            }
            // An uncommitted tail may still commit an alarm, and the claim's own `alarm_ms` is that tail, so the hint
            // would not come back on the commit: keep it until the tail commits or is truncated. A holder can commit
            // that tail by quorum and crash before this slot learns it, so with no committed alarm the tail's is the
            // hint; the caller sends it only once the lease lapsed, and the next claim's recovery decides.
            let alarm = alarm.or(claim.alarm_ms.filter(|_| end(&claim).seq > claim.committed));
            if indexed.contains(&prefix) || claim.deleted.is_some() || claim.moved.is_some() {
                continue;
            }
            // A repaired slot votes again once a claim above its floor commits: an idle actor is woken at 0, a time
            // no alarm matches, so its host claims and releases it (#77 / B-58). Until then a second lost slot would
            // leave it one voter.
            let ripe = alarm.filter(|at| *at <= now_ms);
            if let Some(at_ms) = ripe.or(claim.repaired.then_some(0)) {
                due.push(AlarmCandidate {
                    actor: pb::Actor {
                        kind: claim.kind,
                        ..wire
                    },
                    at_ms,
                    // An ended lease no longer holds up the alarm: no one runs the actor.
                    released: claim.released || lease_ended(&claim),
                    holder: claim.holder,
                });
            }
        }
        Ok(due)
    }
}
