//! Slot records and their rules (#111 / S-03, `statefull/v2.md` §5, `docs/spec/volume.tla`).
//!
//! Records live in a [`StorageEngine`]: RocksDB, or the in-memory engine in simulation builds. Every actor key starts
//! with `s/` and the actor's big-endian hash, so a hash range is one scan and dropping it one `delete_range`:
//! `s/{hash}{namespace}\0{id}\0` followed by `claim`, `log/{seq}`, `data/{key}` (the overlay) or `owed` (a flush's
//! truncation the actor's other slots have not confirmed, kept by its maintainer). Released actors with an
//! alarm are also indexed by time, `alarm/{when}{hash}{namespace}\0{id}`, removed when claimed again, and
//! tombstones of deleted actors (S-05b) by their `DELETE`'s time under `gone/`, removed with the tombstone.
//!
//! Each request is one atomic batch: log entries, overlay changes and the claim together. The engine syncs every batch
//! before it returns, and RocksDB group-commits concurrent batches into one fsync, so an answer always follows its fsync.
//!
//! The rules are the model's: [`Store::reserve`] is `Reserve`, [`Store::claim`] is `Grant` and [`Store::append`] is
//! `Replicate`. A `repaired` slot takes claims and appends, but its answers say it does not vote; it votes again once an
//! append shows that a claim above its reservation has committed.
//!
//! Range marks (#114 / S-06, `crate::repair`) sit outside the actor keys, each one record of hash spans: `m/held` (spans
//! this node holds a complete copy of), `m/sealed` (spans a range handoff sealed: no reservation, claim or append),
//! `m/seals` (how many spans it ever sealed),
//! `m/repaired` (spans where an actor with no claim record here starts `repaired`, with floor 0, until a clean repair
//! lifts it) and `m/fresh` (the store started empty while this node owned no range, so a range it is first given
//! `ready` has nothing to copy).
//!
//! `m/closed/{namespace}` is the permanent mark of a deleted Durable Object namespace (#245, [`closed`]). It covers the
//! whole node, outlives every range, and makes each of the namespace's objects read as deleted.

mod alarms;
mod claims;
mod closed;
mod keys;
mod log;
mod reads;
mod recovery;
mod spans;

pub use alarms::AlarmCandidate;
pub use keys::{Actor, claim_key, prefix_len, span};
pub use log::Pending;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;

use bedrock_lib::placement::FLUSH_LAG_MS;
use bedrock_lib::ranges::Spans;
use bedrock_lib::replication::pb::RangeSize;
#[cfg(test)]
use bedrock_lib::replication::pb::Span;
use bedrock_lib::storage::{ErrorContext, StorageEngine, StorageError, WriteBatch};
#[cfg(test)]
use bedrock_lib::storage::{KeyRange, StorageResult};
use bedrock_lib::volume as pb;
use pb::Refusal;
#[cfg(test)]
use pb::entry::Kind as EntryKind;
use prost::Message;
use tokio::time::Instant;

use alarms::AlarmSummary;
use closed::Closed;
use keys::gone_key;
#[cfg(test)]
use keys::{data_key, log_key};
#[cfg(test)]
use spans::HELD;
use spans::Marks;

/// Striped locks: each actor's read-modify-write is serialized, and actors in other stripes write concurrently.
// ponytail: 64 stripes; per-actor locks if stripes contend.
const STRIPES: u64 = 64;
/// The most entries one `Scan` or `Repair` answer carries.
pub const MAX_LIMIT: u32 = 1000;
/// A response page fits one largest atomic entry plus its envelope, under the transport limit.
pub const PAGE_BYTES: usize = bedrock_lib::kv::MAX_ENTRY_BYTES + (64 << 10);

/// Log entries an actor may hold beyond its flushed point before its appends are refused (S-05 backpressure). It keeps
/// one actor whose range database cannot flush from filling the node.
pub const MAX_UNFLUSHED_ENTRIES: u64 = 100_000;
/// Log bytes the node may hold beyond the flushed points before every append is refused.
pub const MAX_UNFLUSHED_BYTES: u64 = 16 << 30;

#[derive(Debug)]
pub enum Error {
    Storage(StorageError),
    Invalid(String),
    /// Too much is not yet flushed to S3, or too many lease endings wait for their claims; the caller retries later.
    /// Nothing was written.
    Backpressure,
    /// A multi-key read must be split before it can fit in one response.
    ReplyTooLarge,
    /// A range handoff sealed the actor's range here (S-06); its new owner serves it once ready.
    Sealed,
    /// The relays have not confirmed this node's range lately ([`Store::confirm`]), so another node may have it.
    Unconfirmed,
}

impl From<StorageError> for Error {
    fn from(error: StorageError) -> Self {
        Error::Storage(error)
    }
}

fn invalid<T>(detail: impl Into<String>) -> Result<T, Error> {
    Err(Error::Invalid(detail.into()))
}

fn corrupt(what: &str, error: prost::DecodeError) -> Error {
    Error::Storage(StorageError::Corruption(ErrorContext {
        engine: "volume",
        instance: "volume".into(),
        file: None,
        partition: None,
        detail: format!("{what} does not decode: {error}"),
    }))
}

fn missing(seq: u64) -> Error {
    Error::Storage(StorageError::Corruption(ErrorContext {
        engine: "volume",
        instance: "volume".into(),
        file: None,
        partition: Some(format!("log {seq}")),
        detail: "an entry below the log end is missing".into(),
    }))
}

fn damaged(detail: &str) -> Error {
    Error::Storage(StorageError::Corruption(ErrorContext {
        engine: "volume",
        instance: "volume".into(),
        file: None,
        partition: None,
        detail: detail.into(),
    }))
}

fn bad_alarm_key() -> Error {
    damaged("an alarm candidate has an invalid actor key")
}

/// What an append or truncation did besides its answer, for metrics.
pub struct Outcome {
    pub answer: pb::Answer,
    /// Change in overlay bytes (keys plus stored records).
    pub overlay: i64,
    /// How long the synced batch took, when one was written.
    pub fsync: Option<Duration>,
}

impl Outcome {
    fn new(answer: pb::Answer) -> Self {
        Outcome {
            answer,
            overlay: 0,
            fsync: None,
        }
    }
}

/// When the relays were asked, and the spans they said this node serves.
type Confirmed = (Instant, Vec<(u64, u64)>);

pub struct Store {
    engine: Arc<dyn StorageEngine>,
    locks: Vec<Mutex<()>>,
    /// Actors with committed entries not yet flushed, by slot-store prefix: the maintainer's flush candidates.
    dirty: Mutex<BTreeMap<Vec<u8>, pb::Actor>>,
    /// Volatile hints for held alarms and pending tails. Rebuilt at startup; updated after a claim write succeeds. Stale
    /// prefixes are harmless and pruned while holding the actor stripe, which serializes repair and range deletion.
    alarms: Mutex<BTreeSet<Vec<u8>>>,
    /// Committed-alarm summaries; actor stripes serialize reads, replacements and invalidation.
    alarm_summaries: Mutex<BTreeMap<Vec<u8>, AlarmSummary>>,
    /// Log bytes beyond the flushed points, for backpressure.
    unflushed: AtomicI64,
    max_unflushed: u64,
    /// Truncations the actors' other slots owe after a flush, by slot-store prefix; stored as `owed` records too.
    owed: Mutex<BTreeMap<Vec<u8>, (pb::Actor, u64)>>,
    marks: RwLock<Marks>,
    /// The relays' last confirmation (#268). `None` needs none: only [`crate::run`] has relays.
    confirmed: RwLock<Option<Confirmed>>,
    closed: RwLock<Closed>,
}

fn answer(refused: Refusal, claim: &pb::ClaimRecord, voting: bool) -> pb::Answer {
    pb::Answer {
        refused: refused as i32,
        slot: Some(pb::Slot {
            voting,
            reserved: claim.reserved,
            epoch: claim.epoch,
            holder: claim.holder.clone(),
            version: claim.version,
            end: claim.end,
            committed: claim.committed,
            flushed: claim.flushed,
            released: claim.released,
            flushed_epoch: claim.flushed_epoch,
            moved: claim.moved,
            flushed_alarm_ms: claim.flushed_alarm_ms,
            imported: claim.imported,
            deleted: claim.deleted,
        }),
    }
}

/// The `DELETED` refusal of a slot holding the actor's tombstone (S-05b).
fn buried(claim: &pb::ClaimRecord) -> Option<pb::Answer> {
    claim
        .deleted
        .is_some()
        .then(|| answer(Refusal::Deleted, claim, !claim.repaired))
}

/// Whether the claim knows its `DELETE` committed and is not a tombstone yet.
fn deletes(claim: &pb::ClaimRecord) -> bool {
    claim.deleted.is_none() && claim.deleting.is_some_and(|d| claim.committed >= d.seq)
}

fn end(claim: &pb::ClaimRecord) -> pb::LogEnd {
    claim.end.unwrap_or_default()
}

impl Store {
    pub fn new(engine: Arc<dyn StorageEngine>) -> Self {
        Store {
            engine,
            locks: (0..STRIPES).map(|_| Mutex::new(())).collect(),
            dirty: Mutex::default(),
            alarms: Mutex::default(),
            alarm_summaries: Mutex::default(),
            unflushed: AtomicI64::new(0),
            max_unflushed: MAX_UNFLUSHED_BYTES,
            owed: Mutex::default(),
            marks: RwLock::default(),
            confirmed: RwLock::default(),
            closed: RwLock::default(),
        }
    }

    /// Refuses appends once the node holds `bytes` of unflushed log.
    pub fn with_max_unflushed(mut self, bytes: u64) -> Self {
        self.max_unflushed = bytes;
        self
    }

    /// Log bytes beyond the flushed points.
    pub fn unflushed(&self) -> i64 {
        self.unflushed.load(Ordering::Relaxed)
    }

    fn lock(&self, actor: &Actor) -> MutexGuard<'_, ()> {
        self.locks[(actor.hash % STRIPES) as usize]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The actor's claim, a tombstone while its namespace is closed (#245). Never write what this returns while it is
    /// [`buried`]: only [`Store::stored`] is on disk.
    fn load(&self, actor: &Actor) -> Result<pb::ClaimRecord, Error> {
        let claim = self.stored(actor)?;
        // A claim without an entry fixes no kind (`wrong_kind`), so the request's decides.
        let kind = if claim.end.is_some() {
            claim.kind
        } else {
            actor.kind
        };
        Ok(self.close_claim(actor, kind, claim))
    }

    /// The actor's claim; without one, an empty claim, `repaired` where a repair left the range marked so (S-06).
    fn stored(&self, actor: &Actor) -> Result<pb::ClaimRecord, Error> {
        match self.engine.get(&claim_key(actor))? {
            Some(bytes) => {
                pb::ClaimRecord::decode(bytes.as_slice()).map_err(|e| corrupt("a claim", e))
            }
            None => Ok(pb::ClaimRecord {
                repaired: self.marks().repaired.contains(actor.hash),
                ..Default::default()
            }),
        }
    }

    fn overlay(&self, key: &[u8]) -> Result<Option<pb::OverlayRecord>, Error> {
        self.engine
            .get(key)?
            .map(|bytes| {
                pb::OverlayRecord::decode(bytes.as_slice())
                    .map_err(|e| corrupt("an overlay record", e))
            })
            .transpose()
    }

    /// Fails once the engine takes no more writes until a restart (#270).
    pub fn health(&self) -> bedrock_lib::storage::StorageResult<()> {
        self.engine.health()
    }

    fn commit(&self, batch: WriteBatch) -> Result<Duration, Error> {
        let started = bedrock_lib::monotonic_now();
        self.engine.write(batch)?;
        Ok(started.elapsed())
    }

    /// Adds the claim and its alarm and tombstone index entries to `batch`, commits it, and updates the in-memory
    /// alarm hints and summary cache.
    fn save_and_commit(
        &self,
        mut batch: WriteBatch,
        actor: &Actor,
        old: &pb::ClaimRecord,
        new: &pb::ClaimRecord,
    ) -> Result<Duration, Error> {
        let was = self.alarm_key(actor, old, None)?;
        let is = self.alarm_key(actor, new, Some(&batch.ops))?;
        if was != is
            && let Some(was) = was
        {
            batch.delete(was);
        }
        if let Some(is) = is {
            batch.put(is, Vec::new());
        }
        // Every write of a repaired claim (a copy, a claim, an import) keeps it hinted until a claim lifts it. A hint
        // before the commit lands is only a spare scan.
        if new.repaired {
            self.heal(actor);
        }
        Self::index(&mut batch, gone_key(actor, old), gone_key(actor, new));
        batch.put(claim_key(actor), new.encode_to_vec());
        let elapsed = self.commit(batch)?;
        let pending = end(new).seq > new.committed;
        if !pending {
            self.alarm_summaries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&actor.prefix);
        }
        if pending || (!new.released && new.alarm_ms.is_some()) {
            let mut alarms = self.alarms.lock().unwrap_or_else(PoisonError::into_inner);
            if !alarms.contains(&actor.prefix) {
                alarms.insert(actor.prefix.clone());
            }
        }
        Ok(elapsed)
    }

    fn index(batch: &mut WriteBatch, was: Option<Vec<u8>>, is: Option<Vec<u8>>) {
        if was != is {
            if let Some(was) = was {
                batch.delete(was);
            }
            if let Some(is) = is {
                batch.put(is, Vec::new());
            }
        }
    }
}

/// Whether `new` sizes are worth a membership write over the `published` ones: the ranges differ, one range's bytes
/// moved by more than an eighth and 1 MiB, its total load by more than an eighth and [`LOAD_STEP`], it now publishes its
/// sub-buckets, or its flush lag crossed [`FLUSH_LAG_MS`]. Placement's own band absorbs smaller drift.
// ponytail: only a range's total load is compared; republish on sub-bucket shifts if splits cut at stale edges.
pub fn worth_publishing(published: &[RangeSize], new: &[RangeSize]) -> bool {
    let lagging = |size: &RangeSize| size.lag_ms >= FLUSH_LAG_MS;
    published.len() != new.len()
        || published.iter().zip(new).any(|(old, new)| {
            let moved = old.bytes.abs_diff(new.bytes);
            let (was, is) = (old.load.iter().sum::<u64>(), new.load.iter().sum::<u64>());
            let shifted = was.abs_diff(is);
            old.span != new.span
                || old.healing != new.healing
                || (moved > old.bytes / 8 && moved > 1 << 20)
                || (shifted > was / 8 && shifted > LOAD_STEP)
                || old.load.len() != new.load.len()
                || lagging(old) != lagging(new)
        })
}

/// Load changes below this, in served cost per measure, are not worth a membership write.
const LOAD_STEP: u64 = 64;

#[cfg(test)]
#[path = "../tests/unit/store.rs"]
mod tests;
