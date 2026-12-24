//! Deleted Durable Object namespaces (#245, `Mark` in `docs/spec/volume.tla`).
//!
//! [`Store::close`] marks a namespace for good. From then on every object of it is refused with `DELETED`, one this node
//! has never seen included, and [`Store::erase`] turns the stored ones into ordinary tombstones, whose data in S3 the
//! maintainer purges after the grace period (S-05b).
//!
//! Only [`Kind::Do`] actors are affected: slot keys do not carry the kind, and a D1 database, KV namespace, queue or cron
//! actor may use the same namespace ID.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{PoisonError, RwLockReadGuard};

use bedrock_lib::actors::Kind;
use bedrock_lib::storage::{KeyRange, WriteBatch};
use bedrock_lib::volume as pb;
use prost::Message as _;
use tokio::time::Instant;

use super::{Actor, Error, MAX_LIMIT, Store, corrupt, end, invalid, prefix_len, span};
use crate::serve::LEASE;

const CLOSED: &[u8] = b"m/closed/";

/// The closed namespaces: when each was closed (wall clock), and when this process learned it.
// ponytail: every mark stays in memory, about 100 bytes each; read them from the store if millions are deleted.
#[derive(Default)]
pub(super) struct Closed {
    namespaces: BTreeMap<String, (u64, Instant)>,
    /// Objects of a closed namespace may be stored that no pass of [`Store::erase`] has seen.
    unerased: bool,
}

/// What one page of [`Store::erase`] did.
#[derive(Default)]
pub struct Erased {
    /// Where the next page starts; `None` after the last actor.
    pub next: Option<Vec<u8>>,
    /// Change in overlay bytes.
    pub overlay: i64,
    /// Why an object could not be erased, or the pass ended early.
    pub failed: Option<Error>,
}

impl Store {
    fn closed(&self) -> RwLockReadGuard<'_, Closed> {
        self.closed.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// When Durable Object namespace `namespace` was closed here; `None` for an open one or another `kind`.
    pub(super) fn closed_at(&self, namespace: &str, kind: i32) -> Option<u64> {
        (kind == Kind::Do as i32)
            .then(|| self.closed().namespaces.get(namespace).map(|(at, _)| *at))
            .flatten()
    }

    /// `claim` of `actor`, whose kind is `kind`, as a tombstone if its namespace is closed.
    pub(super) fn close_claim(
        &self,
        actor: &Actor,
        kind: i32,
        mut claim: pb::ClaimRecord,
    ) -> pb::ClaimRecord {
        if claim.deleted.is_none() && self.closed_at(actor.namespace(), kind).is_some() {
            claim.deleted = Some(end(&claim));
        }
        claim
    }

    /// Closes `namespaces`, each at its time in ms, durably and for good. Once this returns, no reservation, claim or
    /// append of their objects is in flight or accepted later. A namespace closed before keeps its time.
    pub fn close(&self, namespaces: &[pb::Closed]) -> Result<(), Error> {
        if (namespaces.iter()).any(|c| c.namespace.is_empty() || c.namespace.contains('\0')) {
            return invalid("an actor namespace is not empty and has no NUL");
        }
        {
            let mut closed = self.closed.write().unwrap_or_else(PoisonError::into_inner);
            let new: Vec<_> = namespaces
                .iter()
                .filter(|c| !closed.namespaces.contains_key(&c.namespace))
                .collect();
            if !new.is_empty() {
                let mut batch = WriteBatch::default();
                for c in &new {
                    let key = [CLOSED, c.namespace.as_bytes()].concat();
                    batch.put(key, c.at_ms.to_be_bytes().to_vec());
                }
                self.commit(batch)?;
                let now = bedrock_lib::monotonic_now();
                for c in new {
                    closed
                        .namespaces
                        .insert(c.namespace.clone(), (c.at_ms, now));
                }
                closed.unerased = true;
            }
        }
        // Also when all were closed before: the call that closed them may still be waiting.
        self.drain();
        Ok(())
    }

    /// Whether this node has known for a [`LEASE`] that `namespace` is closed. A holder heard so in its heartbeats, or
    /// heard nothing for so long that it stopped counting this node (`Waited` in `volume.tla`).
    pub fn settled(&self, namespace: &str) -> bool {
        (self.closed().namespaces.get(namespace)).is_some_and(|(_, at)| at.elapsed() >= LEASE)
    }

    /// The namespaces this process learned to be closed within two [`LEASE`]s, for heartbeat replies. After a restart
    /// that is all of them. A host that heard nothing for longer has to prove its claims again, which finds the mark.
    pub fn recently_closed(&self) -> Vec<String> {
        (self.closed().namespaces.iter())
            .filter(|(_, (_, at))| at.elapsed() < 2 * LEASE)
            .map(|(namespace, _)| namespace.clone())
            .collect()
    }

    /// At most `limit` closed namespaces after `after` in name order, for the copy of a range, and whether more follow.
    pub fn closed_after(&self, after: &str, limit: u32) -> (Vec<pb::Closed>, bool) {
        let closed = self.closed();
        let mut rest = (closed.namespaces)
            .range::<str, _>((Bound::Excluded(after), Bound::Unbounded))
            .map(|(namespace, (at_ms, _))| pb::Closed {
                namespace: namespace.clone(),
                at_ms: *at_ms,
            });
        let page = (rest.by_ref())
            .take(limit.clamp(1, MAX_LIMIT) as usize)
            .collect();
        (page, rest.next().is_some())
    }

    /// Reads the marks at startup. Objects a pass had not reached before the restart are found by a new one.
    pub(super) fn recover_closed(&self) -> Result<(), Error> {
        let mut closed = self.closed.write().unwrap_or_else(PoisonError::into_inner);
        *closed = Closed::default();
        let now = bedrock_lib::monotonic_now();
        for item in self.engine.scan(&KeyRange::prefix(CLOSED.to_vec()))? {
            let (key, at_ms) = item?;
            let namespace = std::str::from_utf8(&key[CLOSED.len()..]).ok();
            let at_ms = <[u8; 8]>::try_from(at_ms.as_slice()).ok();
            let (Some(namespace), Some(at_ms)) = (namespace, at_ms) else {
                return Err(super::damaged("a closed namespace's mark is malformed"));
            };
            closed
                .namespaces
                .insert(namespace.to_owned(), (u64::from_be_bytes(at_ms), now));
        }
        closed.unerased = !closed.namespaces.is_empty();
        Ok(())
    }

    /// Asks for another pass of [`Store::erase`], once a copied range or a failed pass may have left objects.
    pub fn erase_again(&self) {
        let mut closed = self.closed.write().unwrap_or_else(PoisonError::into_inner);
        closed.unerased = !closed.namespaces.is_empty();
    }

    /// Whether a pass of [`Store::erase`] is due. The caller then runs one, which covers every namespace closed before.
    pub fn erase_due(&self) -> bool {
        let mut closed = self.closed.write().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut closed.unerased)
    }

    /// Erases the objects of closed namespaces among the next `limit` actors from key `from` on (empty for the first),
    /// going on past one that fails. It seeks from one actor to the next, so long logs of other actors cost nothing.
    /// A record the engine cannot read ends the pass, as it gives no key to go on from.
    pub fn erase(&self, from: &[u8], limit: usize) -> Erased {
        let mut erased = Erased::default();
        let mut range = span(0, 0);
        if !from.is_empty() {
            range.start = from.to_vec();
        }
        for _ in 0..limit {
            let first = self
                .engine
                .scan(&range)
                .and_then(|mut s| s.next().transpose());
            let (key, value) = match first {
                Ok(Some(entry)) => entry,
                Ok(None) => return erased,
                Err(error) => {
                    erased.failed = Some(error.into());
                    return erased;
                }
            };
            let Some(at) = prefix_len(&key) else {
                range.start = [key.as_slice(), &[0]].concat();
                continue;
            };
            let next = KeyRange::prefix(key[..at].to_vec()).end;
            range.start = next.expect("an actor prefix ends in NUL, so it has an end");
            // The first record of an actor by name.
            if key[at..] != *b"claim" {
                continue;
            }
            let object = Actor::parse(&key[..at], Kind::Do as i32);
            let Some(object) = object.filter(|o| self.closed_at(&o.namespace, o.kind).is_some())
            else {
                continue;
            };
            match self.erase_object(&object, &value) {
                Ok(overlay) => erased.overlay += overlay,
                Err(error) => erased.failed = erased.failed.or(Some(error)),
            }
        }
        erased.next = Some(range.start);
        erased
    }

    /// Replaces what is stored of `object`, in a closed namespace, with its tombstone, unless its `claim` is of an actor of
    /// another kind. Returns the change in overlay bytes.
    fn erase_object(&self, object: &pb::Actor, claim: &[u8]) -> Result<i64, Error> {
        let claim = pb::ClaimRecord::decode(claim).map_err(|e| corrupt("a claim", e))?;
        if claim.kind != object.kind {
            return Ok(0);
        }
        let actor = &Actor::new(object)?;
        let _lock = self.lock(actor);
        let old = self.stored(actor)?;
        // Without an entry the claim may be a refused call to an actor of another kind (`wrong_kind`), and holds no data.
        // A sealed range is its new owner's to erase, which copies it with the mark.
        if old.deleted.is_some() || old.end.is_none() || self.check_sealed(actor).is_err() {
            return Ok(0);
        }
        let Some(at_ms) = self.closed_at(actor.namespace(), old.kind) else {
            return Ok(0);
        };
        let outcome = self.entomb(actor, &old, old.clone(), end(&old), at_ms)?;
        Ok(outcome.overlay)
    }
}
