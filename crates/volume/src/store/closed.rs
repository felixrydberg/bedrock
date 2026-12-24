//! Deleted Durable Object namespaces (#245, `Mark` in `docs/spec/volume.tla`).
//!
//! [`Store::close`] marks a namespace for good. From then on every object of it is refused with `DELETED`, one this node
//! has never seen included, and [`Store::erase`] turns the stored ones into ordinary tombstones, whose data in S3 the
//! maintainer purges after the grace period (S-05b).
//!
//! Only [`Kind::Do`] actors are affected: slot keys do not carry the kind, and a D1 database, KV namespace, queue or cron
//! actor may use the same namespace ID.

use std::collections::BTreeMap;
use std::sync::{PoisonError, RwLockReadGuard};

use bedrock_lib::actors::Kind;
use bedrock_lib::storage::{KeyRange, WriteBatch};
use bedrock_lib::volume as pb;
use prost::Message as _;
use tokio::time::Instant;

use super::{Actor, Error, Store, corrupt, end, invalid, prefix_len, span};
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

    /// Every closed namespace, for the copy of a range.
    // ponytail: one message; page them once they outgrow it (about 400,000 namespaces).
    pub fn all_closed(&self) -> Vec<pb::Closed> {
        (self.closed().namespaces.iter())
            .map(|(namespace, (at_ms, _))| pb::Closed {
                namespace: namespace.clone(),
                at_ms: *at_ms,
            })
            .collect()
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
    /// and returns where the next page starts, or `None` after the last actor. It seeks from one actor to the next, so
    /// long logs of other actors cost nothing.
    pub fn erase(&self, from: &[u8], limit: usize) -> Result<Option<Vec<u8>>, Error> {
        let mut range = span(0, 0);
        if !from.is_empty() {
            range.start = from.to_vec();
        }
        for _ in 0..limit {
            let Some(item) = self.engine.scan(&range)?.next() else {
                return Ok(None);
            };
            let (key, value) = item?;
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
            let claim =
                pb::ClaimRecord::decode(value.as_slice()).map_err(|e| corrupt("a claim", e))?;
            if let Some(wire) = Actor::parse(&key[..at], claim.kind)
                && self.closed_at(&wire.namespace, claim.kind).is_some()
            {
                self.erase_object(&Actor::new(&wire)?)?;
            }
        }
        Ok(Some(range.start))
    }

    /// Replaces what is stored of an object in a closed namespace with its tombstone.
    fn erase_object(&self, actor: &Actor) -> Result<(), Error> {
        let _lock = self.lock(actor);
        let old = self.stored(actor)?;
        // Without an entry the claim may be a refused call to an actor of another kind (`wrong_kind`), and holds no data.
        // A sealed range is its new owner's to erase, which copies it with the mark.
        if old.deleted.is_some() || old.end.is_none() || self.check_sealed(actor).is_err() {
            return Ok(());
        }
        let Some(at_ms) = self.closed_at(actor.namespace(), old.kind) else {
            return Ok(());
        };
        self.entomb(actor, &old, old.clone(), end(&old), at_ms)?;
        Ok(())
    }
}
