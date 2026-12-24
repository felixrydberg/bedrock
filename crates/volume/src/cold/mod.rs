//! The cold tier (#113 / S-05, `statefull/v2.md` §5 Cold tier).
//!
//! Each `volume` range of each cell has one range database ([`db`]) holding the actors in that range whose first slot is
//! in that cell. Its maintainer is the first owner of the range that is not populating: it opens the database as
//! writer, which fences any other, and every [`FLUSH_INTERVAL`] (sooner after [`FLUSH_BYTES`]) writes every changed
//! actor's keys up to its commit point in one batch with each actor's `meta`. Once that batch is durable, the actor's
//! slots truncate their log and overlay through it. Other slots read the database through [`readers`].
//!
//! Range database keys are `{actor}d{key}` for values and `{actor}m` for the actor's [`Meta`], where `{actor}` is
//! `{hash}{namespace}\0{id}\0` as on the slots. Keys start with the hash, so a hash span is one key range, which a
//! clone can take (SlateDB takes one range per source). A writer reads an actor's meta the first time it flushes it and
//! keeps it.
//!
//! - **Split and merge.** The cell's [`db::Catalog`] names the database serving each span. A maintainer whose range has
//!   no database of its own fences and retires each database serving part of it, clones a new one from them, and
//!   commits it by replacing the catalog conditionally. A retired database is never written again, so the clone holds
//!   everything flushed to it; of concurrent clones only the one that replaced the catalog is ever used.
//! - **First-slot moves.** When a topology change moves an actor's first slot to this cell, the actor's slot is flushed
//!   beyond what this cell's database holds. The maintainer then copies the actor's keys from the cell database that
//!   holds it at the slot's flushed point or later, in the same batch as its pending changes. Until then (an idle
//!   actor has nothing to flush), cold reads find the actor in that other cell's database.
//! - **Exactly once.** An actor is written only beyond the sequence its `meta` holds, and the batch carries the keys as
//!   of its commit point, rebuilt from the log. A crash between a flush and its truncation flushes the same keys again
//!   (the same values), or, past them, only what is newer; a slot truncating twice is a no-op.
//! - **Commit point.** Only what a slot knows is committed is flushed, which is at most what the holder announced.
//! - **Backpressure.** While a range cannot flush, its slots' logs grow until the store refuses appends.
//! - **Deletion** (S-05b). Once a deleted actor's tombstone is older than [`DELETE_GRACE`], its maintainer scans the
//!   actor's keys and deletes them in the range's flush batch. Tombstones stay on every slot, so the actor's ID is never
//!   claimed again; when an ID may be reused is not decided yet.

mod catalog;
pub mod db;
mod flush;
mod meta;
pub mod placement;
mod read;
pub mod readers;
pub mod restore;

pub use catalog::{Plan, maintainer, plan};
pub use meta::{Meta, data_key, meta_key};
pub use read::merge;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
#[cfg(test)]
use bedrock_lib::placement::Directory;
use bedrock_lib::storage::StorageError;
use bedrock_lib::volume as pb;
use tokio::time::Instant;
use tonic::Status;

#[cfg(test)]
use crate::store::Actor;
use crate::store::{Error, Store};
#[cfg(test)]
use db::Generation;
use db::{Catalog, Database, Databases, Writer, database};
use meta::undecodable;
use readers::Readers;

/// How often a range flushes.
pub const FLUSH_INTERVAL: Duration = Duration::from_secs(1);
/// Unflushed log bytes on the node that start a flush before the interval ends, and the most one batch carries.
pub const FLUSH_BYTES: u64 = 4 << 20;
/// Batches one range flushes per round at most; what is left stays dirty for the next round, so a busy range cannot
/// hold up the others, pending truncations or reader sweeps.
pub const FLUSH_ROUNDS: usize = 8;
/// How long a fenced maintainer waits before opening the database again.
pub const FENCED_WAIT: Duration = Duration::from_secs(5);
/// How long a cold read waits for its reader to see the slot's flushed point.
pub const BEHIND_WAIT: Duration = Duration::from_secs(2);
/// Owed slot truncations one tick asks for, and how many it asks at once, so a busier range cannot make a flush wait
/// on all of them in turn.
pub const SETTLE_ACTORS: usize = 64;
pub const SETTLE_CONCURRENCY: usize = 4;
/// How long one tick waits for its owed truncations: one call may spend `placement::TIMEOUT` on each of the actor's
/// slot cells, so a slow-but-healthy actor finishes here instead of being retried from the start every tick. The rest
/// wait for the next tick.
pub const SETTLE_WAIT: Duration =
    Duration::from_secs(placement::TIMEOUT.as_secs() * bedrock_lib::actors::SLOTS as u64);
/// How long a deleted actor's tombstone and range-database keys stay after its `DELETE` committed (S-05b).
// ponytail: a placeholder until the user decides the grace period (#137's open question).
pub const DELETE_GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// Keys of a deleted actor one flush batch deletes at most; the rest wait for the next batch.
pub const PURGE_PAGE: usize = 1000;
/// Deleted actors one flush batch looks at, each a read of S3 the batch's other actors wait for: a deleted namespace may
/// hold millions, which all expire at once (#245).
pub const PURGE_ACTORS: usize = 16;
/// How often one open tries again after a concurrent catalog change.
const OPEN_ATTEMPTS: usize = 3;
/// How often a first-slot move rereads a source whose actor changed during the copy.
const COPY_ATTEMPTS: usize = 3;
/// How many actors' flushed points one writer keeps in memory before starting its cache over, about a million.
const KNOWN: usize = 1 << 20;

async fn close(name: &str, db: &dyn Database) {
    if let Err(error) = db.close().await {
        tracing::debug!(%error, database = %name, "closing a range database handle failed");
    }
}

/// Where an actor's slots and range database are, across cells. Implemented over the topology record and sibling cells'
/// routes; tests stub it.
#[async_trait]
pub trait Placement: Send + Sync {
    /// Whether this node's cell holds the actor's first slot.
    async fn first_here(&self, actor: &pb::Actor) -> Result<bool, Status>;
    /// Asks the actor's slots on other nodes to truncate through `through`. `Ok(false)` while one has not yet.
    async fn truncate_others(&self, actor: &pb::Actor, through: u64) -> Result<bool, Status>;
    /// The cell of the actor's first slot, whose range databases hold it.
    async fn first_cell(&self, actor: &pb::Actor) -> Result<String, Status>;
    /// Whether a DC change in progress moves the actor into this node's DC, by a topology at `version` or newer (S-17):
    /// its slots here then take claims only once imported. Stubs for tests that move nothing keep the default.
    async fn moving_in(&self, _actor: &pb::Actor, _version: u64) -> Result<bool, Status> {
        Ok(false)
    }
}

/// An open writer and the flushed point of every actor it has flushed or read. `known` is locked for a whole flush,
/// which serializes the flushes of one database without holding up other ranges or reads.
struct Maintained {
    name: String,
    db: Arc<dyn Writer>,
    known: tokio::sync::Mutex<BTreeMap<Vec<u8>, Meta>>,
}

pub struct Cold {
    store: Arc<Store>,
    databases: Arc<dyn Databases>,
    placement: Arc<dyn Placement>,
    pub readers: Readers,
    cell: String,
    node: String,
    /// Range databases this node writes, by span. Locked only to look one up, never across range I/O.
    writers: Mutex<BTreeMap<(u64, u64), Arc<Maintained>>>,
    /// When a fenced span may be opened again.
    fenced: Mutex<BTreeMap<(u64, u64), Instant>>,
    /// Since when each maintained span has ended its flush rounds with work left or an error (#127 / S-19).
    behind: Mutex<BTreeMap<(u64, u64), Instant>>,
    /// Catalogs cold reads and copies used, by cell; dropped when a read through one fails.
    catalogs: Mutex<BTreeMap<String, Arc<Catalog>>>,
    /// The last owed actor [`Cold::settle`] tried, by key: the next tick starts after it, so an actor whose truncation
    /// keeps failing does not starve the ones after it.
    settle_cursor: Mutex<Option<Vec<u8>>>,
    /// Unflushed bytes at the last flush, for the early trigger.
    mark: Mutex<i64>,
    /// [`DELETE_GRACE`], shorter in tests.
    grace: Duration,
}

fn status(error: Error) -> Status {
    crate::serve::status(error)
}

fn storage(error: StorageError) -> Status {
    status(Error::Storage(error))
}

impl Cold {
    pub fn new(
        store: Arc<Store>,
        databases: Arc<dyn Databases>,
        placement: Arc<dyn Placement>,
        readers: Readers,
        cell: &str,
        node: &str,
    ) -> Self {
        Cold {
            store,
            databases,
            placement,
            readers,
            cell: cell.to_owned(),
            node: node.to_owned(),
            writers: Mutex::default(),
            fenced: Mutex::default(),
            behind: Mutex::default(),
            catalogs: Mutex::default(),
            settle_cursor: Mutex::default(),
            mark: Mutex::new(0),
            grace: DELETE_GRACE,
        }
    }

    /// Purges deleted actors after `grace` instead of [`DELETE_GRACE`].
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// Whether a DC change moves `actor` into this DC (S-17); see [`Placement::moving_in`].
    pub async fn moving_in(&self, actor: &pb::Actor, version: u64) -> Result<bool, Status> {
        self.placement.moving_in(actor, version).await
    }

    /// Whether enough was appended since the last flush to flush before the interval ends.
    pub fn due(&self) -> bool {
        self.store.unflushed() - *self.mark.lock().unwrap_or_else(PoisonError::into_inner)
            >= FLUSH_BYTES as i64
    }

    fn writer(&self, span: (u64, u64)) -> Option<Arc<Maintained>> {
        self.writers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&span)
            .cloned()
    }

    /// Bytes of the range database this node writes for `[start, end)`, from its manifest; 0 when it writes none. It
    /// never waits for a flush.
    pub fn size(&self, start: u64, end: u64) -> u64 {
        self.writer((start, end)).map_or(0, |m| m.db.size())
    }

    /// How long the database of `[start, end)` has been behind its slot log, by this node's flush rounds; zero when it
    /// caught up in the last round or this node does not write it.
    pub fn lag(&self, start: u64, end: u64) -> Duration {
        self.behind
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(start, end))
            .map_or(Duration::ZERO, Instant::elapsed)
    }

    /// The database of `cell` serving `hash`, from the catalog this node last read for it.
    async fn serving(&self, cell: &str, hash: u64) -> Result<Option<String>, StorageError> {
        let cached = self
            .catalogs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(cell)
            .cloned();
        let catalog = match cached {
            Some(catalog) => catalog,
            None => {
                let catalog = Arc::new(self.databases.catalog(cell).await?.0);
                self.catalogs
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(cell.to_owned(), catalog.clone());
                catalog
            }
        };
        Ok(catalog::serving(&catalog, hash).map(|db| database(cell, &db)))
    }

    /// Forgets `cell`'s catalog after reading it or a database it names failed.
    fn forget_catalog(&self, cell: &str) {
        self.catalogs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(cell);
    }

    /// Forgets `cell`'s catalog and `name`'s reader after a read through them failed.
    fn forget(&self, cell: &str, name: &str, db: &Arc<dyn Database>) {
        self.forget_catalog(cell);
        self.readers.discard(name, db);
    }

    /// Takes the writer of `span` out of service when `error` says it was fenced, so the span waits [`FENCED_WAIT`]
    /// before it opens again.
    fn failed(&self, span: (u64, u64), error: StorageError) -> Status {
        if matches!(error, StorageError::Fenced(_)) {
            self.writers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&span);
            self.fenced
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(span, bedrock_lib::monotonic_now() + FENCED_WAIT);
        }
        storage(error)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/cold.rs"]
mod tests;
