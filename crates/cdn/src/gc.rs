//! S3 garbage collection of released artifacts (#92 / B-44, `cdn.md` §3, `docs/spec/cdn_gc.tla`).
//!
//! It runs on the CDN nodes of one designated cell, the ones configured with [`GcConfig`]: every ref key of an artifact
//! lies in its range, so the range's holders see whether anything retains it. Each artifact is collected by the first
//! ready owner of its range in that cell's directory, while its stream for the range is validated.
//!
//! An artifact is two S3 objects, its bytes and its chunk manifest ([`Object`], #96 / B-49), each collected on its own
//! by the same rules: no delete depends on the other's, so whichever a crash or a half-done publish leaves behind
//! still goes.
//!
//! - **Released.** When an artifact's last ref key leaves between two passes, each owner of its range records the S3
//!   version of each object current at that moment; only the first ready owner deletes it. Once [`GcConfig::grace_s`]
//!   and a freshness bound have passed, and its copy of the range is proven fresh (#140 / B-57b) and still holds no ref
//!   key, it deletes that version alone. A publish uploads before it writes its ref keys and every upload makes new
//!   versions (`bedrock_lib::cdn::Origin`), so a publish that started after the release keeps its own. One that started
//!   before either writes its ref keys within the grace, or finds that it took too long and uploads again once they are
//!   written (`bedrock_lib::cdn::RETAIN_WITHIN`, which the grace must exceed).
//!   A ref key that reappears cancels the deletion. The retained artifacts and pending releases are kept in a local
//!   store ([`Collector::open`]) and written with each pass, so a restart keeps them, and a release while the node was
//!   down shows as a retained artifact gone. A restart starts a pending release's grace again: it waits longer, never
//!   less. The other owners drop their record once S3 no longer has that version as the current one. Whichever version
//!   is current after that, such as an older one the delete uncovered, waits out a grace of its own.
//! - **Orphans.** Uploads no ref key ever retained (a failed publish), and releases the collector missed, are swept once
//!   per grace, alongside the passes: an object of an artifact with no ref key whose current version is older than
//!   [`GcConfig::orphan_grace_s`] loses that version. An older version it uncovers goes in a later sweep.
//!
//! **The bucket** must be versioned, and needs a lifecycle rule that expires noncurrent versions: every publish writes a
//! new version of every file, and the collector removes only current ones. Nothing is deleted from a bucket whose
//! versioning is off or suspended, nor uploads made while it was.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::datasets::capabilities::CDN;
use bedrock_lib::placement::{self, Directory, State};
use bedrock_lib::relays::client::Proven;
use bedrock_lib::relays::fresh::BOUND;
use bedrock_lib::storage::{KeyRange, StorageEngine, StorageResult, WriteBatch, l2_parts, l2_span};
use serde::Deserialize;
use tokio::time::Instant;
use tokio_stream::StreamExt;

use crate::artifact_storage::{Hash, Object, Origin};
use crate::retention::{Placement, ref_hash, retained};

/// The namespace ref keys live in (decision 17).
const NAMESPACE: &str = "deployments";
/// How often a collector looks for releases. A ref key written and deleted between two passes is missed, and left to
/// the orphan sweep.
// ponytail: scans every key each pass, as prewarming does; share prewarming's scan if that shows.
pub const PASS: Duration = Duration::from_secs(1);
/// How long a release that could not be settled, or a sweep that failed, waits before it is tried again.
const RETRY: Duration = Duration::from_secs(60);
const UNVERSIONED: &str =
    "upload has no version of its own; enable bucket versioning for it to be collected";
/// The most artifacts a pass records as released, and the most objects it settles; the rest wait for the next pass, so
/// a large release delays no other.
const PER_PASS: usize = 100;

/// Garbage collection settings, set only on the designated cell's CDN nodes. The bucket must be versioned and have a
/// lifecycle rule that expires noncurrent versions; Bedrock does not check that it does.
#[derive(Clone, Debug, Deserialize)]
pub struct GcConfig {
    /// How long after its release an artifact's version may be deleted. It must exceed
    /// [`bedrock_lib::cdn::RETAIN_WITHIN`].
    #[serde(default = "default_grace_s")]
    pub grace_s: u64,
    /// How old an object of an artifact nothing retains must be before the sweep deletes it.
    #[serde(default = "default_orphan_grace_s")]
    pub orphan_grace_s: u64,
}

impl GcConfig {
    pub fn validate(&self) -> Result<(), String> {
        let bound = bedrock_lib::cdn::RETAIN_WITHIN.as_secs();
        if self.grace_s <= bound {
            return Err(format!("gc.grace_s must exceed {bound}"));
        }
        if self.orphan_grace_s <= self.grace_s {
            return Err("gc.orphan_grace_s must exceed gc.grace_s".into());
        }
        Ok(())
    }
}

fn default_grace_s() -> u64 {
    3600
}

fn default_orphan_grace_s() -> u64 {
    7 * 24 * 3600
}

/// Local store keys: an artifact retained on the last pass, and a pending release of its bytes or of its manifest, with
/// the version as the value.
const RETAINED: u8 = b'r';
const RELEASE: u8 = b'm';
const RELEASE_MANIFEST: u8 = b'c';

fn store_key(kind: u8, hash: &Hash) -> Vec<u8> {
    let mut key = vec![kind];
    key.extend_from_slice(&hash.0);
    key
}

fn release_key(object: &Object) -> Vec<u8> {
    match object {
        Object::Artifact(hash) => store_key(RELEASE, hash),
        Object::Manifest(hash) => store_key(RELEASE_MANIFEST, hash),
    }
}

/// A release waiting out its grace: the version current when it was seen, and when it may be deleted, or is next tried.
struct Release {
    version: String,
    due: Instant,
}

#[derive(Default)]
struct Seen {
    /// Artifacts retained in this node's ranges on the last pass.
    retained: BTreeSet<Hash>,
    releases: BTreeMap<Object, Release>,
}

pub struct Collector {
    pub engine: Arc<dyn StorageEngine>,
    /// This node's own record of retained artifacts and pending releases, outside the replicated `cdn` data.
    store: Arc<dyn StorageEngine>,
    pub placement: Placement,
    pub me: String,
    pub origin: Arc<dyn Origin>,
    /// Whether this node's ranges are current, from its relay session (`Session::proven`).
    pub proven: Proven,
    pub grace: Duration,
    pub orphan_grace: Duration,
    state: Mutex<Seen>,
}

impl Collector {
    /// Loads what `store` kept from before a restart. Its pending releases wait a whole grace from now.
    pub fn open(
        engine: Arc<dyn StorageEngine>,
        store: Arc<dyn StorageEngine>,
        placement: Placement,
        me: String,
        origin: Arc<dyn Origin>,
        proven: Proven,
        config: &GcConfig,
    ) -> Result<Self, String> {
        let mut seen = Seen::default();
        let grace = Duration::from_secs(config.grace_s);
        let due = bedrock_lib::monotonic_now() + grace + BOUND;
        for entry in store.scan(&KeyRange::all()).map_err(|e| e.to_string())? {
            let (key, value) = entry.map_err(|e| e.to_string())?;
            let hash = key
                .get(1..)
                .and_then(|hash| hash.try_into().ok())
                .map(Hash)
                .ok_or("malformed gc store key")?;
            match key[0] {
                RETAINED => {
                    seen.retained.insert(hash);
                }
                kind @ (RELEASE | RELEASE_MANIFEST) => {
                    let object = match kind {
                        RELEASE => Object::Artifact(hash),
                        _ => Object::Manifest(hash),
                    };
                    let version = String::from_utf8(value.to_vec())
                        .map_err(|_| "malformed gc store version")?;
                    seen.releases.insert(object, Release { version, due });
                }
                _ => return Err("malformed gc store key".into()),
            }
        }
        Ok(Collector {
            engine,
            store,
            placement,
            me,
            origin,
            proven,
            grace,
            orphan_grace: Duration::from_secs(config.orphan_grace_s),
            state: Mutex::new(seen),
        })
    }

    /// Whether this node collects `hash`: the first ready owner of its range.
    fn collects(&self, directory: &Directory, hash: &Hash) -> bool {
        placement::owners(directory, placement::content(&hash.0))
            .iter()
            .find(|owner| owner.state == State::Ready)
            .is_some_and(|owner| owner.node == self.me)
    }

    /// Whether this node owns `hash`'s range in any state. Every owner records releases, so a range's first ready owner
    /// has them even if it was populating when the ref key left.
    fn owns(&self, directory: &Directory, hash: &Hash) -> bool {
        placement::owners(directory, placement::content(&hash.0))
            .iter()
            .any(|owner| owner.node == self.me)
    }

    /// Whether `hash` may go now: its copy of the range is proven current, then names no ref key of it, twice, then this
    /// node, in the directory as it is now, still collects it. The proof comes first so the reads see every write up to
    /// the head it vouches for; the ownership check is last, nearest the delete. Anything unreadable keeps it.
    ///
    /// A rebuild discards a range's ref keys only after quarantining it, and the engine's health gate then refuses every
    /// read. A read can still pass the gate just before a quarantine and see the discard; the second read, gated again,
    /// succeeds only if no quarantine had begun by then, so none had discarded anything before the first. A quarantine
    /// after that cannot change what the reads saw.
    fn releasable(&self, hash: &Hash) -> bool {
        let absent = || retained(&*self.engine, hash).is_ok_and(|retained| !retained);
        self.proven
            .fresh_at(CDN, NAMESPACE, placement::content(&hash.0))
            && absent()
            && absent()
            && (self.placement)().is_ok_and(|(_, directory)| self.collects(&directory, hash))
    }

    /// The release of `object`'s current version as of now, or `None` when there is none that could be collected.
    async fn release(&self, object: &Object) -> StorageResult<Option<Release>> {
        let Some(version) = self.origin.head(object).await? else {
            return Ok(None);
        };
        // Sampled after the head, so the grace never starts before the upload it saw.
        let due = bedrock_lib::monotonic_now() + self.grace + BOUND;
        let Some(version) = version.id else {
            tracing::warn!(%object, "{UNVERSIONED}");
            return Ok(None);
        };
        Ok(Some(Release { version, due }))
    }

    /// One pass: records new releases and settles those past their grace.
    pub async fn pass(&self) -> Result<(), String> {
        let (_, directory) = (self.placement)()?;
        // Before membership bootstrap the directory is empty and this node owns nothing in it: a pass would drop every
        // pending release it restored. Nothing is collectable then anyway.
        if directory.is_empty() {
            return Ok(());
        }
        let mut retained = BTreeSet::new();
        for entry in self
            .engine
            .scan(&l2_span(0, 0))
            .map_err(|e| e.to_string())?
        {
            let (physical, _) = entry.map_err(|e| e.to_string())?;
            if let Some(hash) = l2_parts(&physical).and_then(|(_, key)| ref_hash(key)) {
                retained.insert(hash);
            }
        }
        // The ref keys of a range handed to another node leave too; those releases are its new owners' to see.
        let released: Vec<Hash> = {
            let state = self.state.lock().unwrap();
            state
                .retained
                .difference(&retained)
                .filter(|hash| self.owns(&directory, hash))
                .copied()
                .collect()
        };
        // Counted as retained still, so the next pass sees the release anew.
        retained.extend(released.iter().skip(PER_PASS));
        let mut recorded = BTreeMap::new();
        for object in released.into_iter().take(PER_PASS).flat_map(Object::of) {
            match self.release(&object).await {
                Ok(Some(release)) => {
                    tracing::info!(%object, version = %release.version, "artifact released");
                    recorded.insert(object, release);
                }
                Ok(None) => {}
                // As above, and then both objects are recorded again.
                Err(error) => {
                    tracing::warn!(%object, %error, "released artifact unreadable");
                    retained.insert(*object.hash());
                }
            }
        }
        {
            let mut state = self.state.lock().unwrap();
            // A ref key that came back, or a range this node no longer owns, cancels a release.
            let dropped: Vec<Object> = state
                .releases
                .keys()
                .filter(|object| {
                    let hash = object.hash();
                    retained.contains(hash) || !self.owns(&directory, hash)
                })
                .copied()
                .collect();
            let mut batch = WriteBatch::default();
            for hash in state.retained.difference(&retained) {
                batch.delete(store_key(RETAINED, hash));
            }
            for hash in retained.difference(&state.retained) {
                batch.put(store_key(RETAINED, hash), Vec::new());
            }
            for object in &dropped {
                batch.delete(release_key(object));
            }
            for (object, release) in &recorded {
                batch.put(release_key(object), release.version.as_bytes().to_vec());
            }
            // Memory follows the store only once the store has it.
            self.store.write(batch).map_err(|e| e.to_string())?;
            for object in dropped {
                state.releases.remove(&object);
            }
            state.releases.extend(recorded);
            state.retained = retained;
        }
        let now = bedrock_lib::monotonic_now();
        let due: Vec<(Object, String)> = self
            .state
            .lock()
            .unwrap()
            .releases
            .iter()
            .filter(|(_, release)| release.due <= now)
            .map(|(object, release)| (*object, release.version.clone()))
            .collect();
        let mut settled = 0;
        for (object, version) in due {
            // The checks scan without awaiting.
            tokio::task::yield_now().await;
            settled += usize::from(self.settle(&object, &version).await?);
            if settled == PER_PASS {
                break;
            }
        }
        Ok(())
    }

    /// Settles a release past its grace: the collector deletes `version`, and every owner then records whichever
    /// version is current now, if any, in its place. Returns whether S3 was asked anything.
    async fn settle(&self, object: &Object, version: &str) -> Result<bool, String> {
        let (_, directory) = (self.placement)()?;
        if self.collects(&directory, object.hash()) {
            if !self.releasable(object.hash()) {
                return Ok(false);
            }
            if let Err(error) = self.origin.delete_version(object, version).await {
                tracing::warn!(%object, %error, "released artifact not deleted");
                self.postpone(object);
                return Ok(true);
            }
            tracing::info!(%object, %version, "released artifact deleted");
        }
        let next = match self.release(object).await {
            // The collector has not deleted it yet, and this node may become the collector.
            Ok(Some(next)) if next.version == version => {
                self.postpone(object);
                return Ok(true);
            }
            Ok(next) => next,
            // Deleting the version again is harmless.
            Err(error) => {
                tracing::warn!(%object, %error, "released artifact unreadable");
                self.postpone(object);
                return Ok(true);
            }
        };
        let mut batch = WriteBatch::default();
        match &next {
            Some(next) => batch.put(release_key(object), next.version.as_bytes().to_vec()),
            None => batch.delete(release_key(object)),
        };
        self.store.write(batch).map_err(|e| e.to_string())?;
        let mut state = self.state.lock().unwrap();
        match next {
            Some(next) => state.releases.insert(*object, next),
            None => state.releases.remove(object),
        };
        Ok(true)
    }

    fn postpone(&self, object: &Object) {
        if let Some(release) = self.state.lock().unwrap().releases.get_mut(object) {
            release.due = bedrock_lib::monotonic_now() + RETRY;
        }
    }

    /// Deletes the current version of every object of an artifact this node collects that nothing retains, once that
    /// version is older than the orphan grace.
    // ponytail: every collector lists the whole bucket once per grace; list by hash prefix per range if buckets grow.
    pub async fn sweep(&self) -> Result<(), String> {
        let (_, directory) = (self.placement)()?;
        if directory.is_empty() {
            return Err("no placement directory yet".into());
        }
        let mut listing = self.origin.list();
        while let Some(listed) = listing.next().await {
            let (object, age) = listed.map_err(|e| e.to_string())?;
            if age < self.orphan_grace
                || !self.collects(&directory, object.hash())
                || self.state.lock().unwrap().releases.contains_key(&object)
            {
                continue;
            }
            // The checks scan without awaiting.
            tokio::task::yield_now().await;
            if !self.releasable(object.hash()) {
                continue;
            }
            let version = match self.origin.head(&object).await {
                Ok(Some(version)) if version.age >= self.orphan_grace => version,
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(%object, %error, "orphan unreadable");
                    continue;
                }
            };
            // A ref key applied while the head was in flight keeps it.
            if !self.releasable(object.hash()) {
                continue;
            }
            let Some(id) = version.id else {
                tracing::warn!(%object, "{UNVERSIONED}");
                continue;
            };
            match self.origin.delete_version(&object, &id).await {
                Ok(()) => tracing::info!(%object, version = %id, "orphaned artifact deleted"),
                Err(error) => tracing::warn!(%object, %error, "orphaned artifact not deleted"),
            }
        }
        Ok(())
    }

    /// Runs a pass every [`PASS`], and beside them a sweep once per grace, so a long sweep delays no release.
    pub async fn run(self) {
        let passes = async {
            let mut every = tokio::time::interval(PASS);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                if let Err(error) = self.pass().await {
                    tracing::warn!(%error, "garbage collection pass failed");
                }
            }
        };
        let sweeps = async {
            loop {
                let wait = match self.sweep().await {
                    Ok(()) => self.grace,
                    Err(error) => {
                        tracing::warn!(%error, "orphan sweep failed");
                        RETRY
                    }
                };
                tokio::time::sleep(wait).await;
            }
        };
        tokio::join!(passes, sweeps);
    }
}

#[cfg(test)]
#[path = "../tests/unit/gc.rs"]
mod tests;
