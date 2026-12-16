//! S3 garbage collection of released artifacts (#92 / B-44, `cdn.md` §3, `docs/spec/cdn_gc.tla`).
//!
//! It runs on the CDN nodes of one designated cell, the ones configured with [`GcConfig`]: every ref key of an artifact
//! lies in its range, so the range's holders see whether anything retains it. Each artifact is collected by the first
//! ready owner of its range in that cell's directory, while its stream for the range is validated.
//!
//! An artifact is two S3 objects, its bytes and its chunk manifest ([`Object`], #96 / B-49), and each is collected on its
//! own by the same rules: no delete depends on the other's, so whichever a crash or a half-done publish leaves behind
//! still goes.
//!
//! - **Released.** When an artifact's last ref key leaves between two passes, each owner of its range records the S3
//!   version of each object current at that moment; only the first ready owner deletes it. Once [`GcConfig::grace_s`]
//!   and a freshness bound have passed, and its copy of the range is proven fresh (#140 / B-57b) and still holds no ref
//!   key, it deletes that version alone. A publish uploads before it writes its ref keys and every upload makes new
//!   versions (`bedrock_lib::cdn::Origin`), so a publish that started after the release keeps its own, and one that
//!   started before has written its ref keys within the grace.
//!   A ref key that reappears cancels the deletion. The retained artifacts and pending releases are kept in a local
//!   store ([`Collector::open`]) and written with each pass, so a restart keeps them, and a release while the node was
//!   down shows as a retained artifact gone. A restart starts a pending release's grace again: it waits longer, never
//!   less.
//! - **Orphans.** Uploads no ref key ever retained (a failed publish), and releases the collector missed, are swept once
//!   per grace: an object of an artifact with no ref key whose current version is older than
//!   [`GcConfig::orphan_grace_s`], which is far longer than any publish takes, loses that version. An older version it
//!   uncovers goes in a later sweep.
//!
//! A bucket without versions gives no version IDs, and nothing is deleted from it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::datasets::capabilities::CDN;
use bedrock_lib::placement::{self, Directory, State};
use bedrock_lib::relays::client::Proven;
use bedrock_lib::relays::fresh::BOUND;
use bedrock_lib::storage::{KeyRange, StorageEngine, WriteBatch, l2_parts, l2_span};
use serde::Deserialize;
use tokio::time::Instant;

use crate::artifact_storage::{Hash, Object, Origin};
use crate::retention::{Placement, ref_hash, retained};

/// The namespace ref keys live in (decision 17).
const NAMESPACE: &str = "deployments";
/// How often a collector looks for releases. A ref key written and deleted between two passes is missed, and left to
/// the orphan sweep.
// ponytail: scans every key each pass, as prewarming does; share prewarming's scan if that shows.
pub const PASS: Duration = Duration::from_secs(1);

/// Garbage collection settings, set only on the designated cell's CDN nodes.
#[derive(Clone, Debug, Deserialize)]
pub struct GcConfig {
    /// How long after its release an artifact's version may be deleted. It must exceed the longest publish, from
    /// upload to its last ref key, plus replication lag.
    #[serde(default = "default_grace_s")]
    pub grace_s: u64,
    /// How old an object of an artifact nothing retains must be before the sweep deletes it.
    #[serde(default = "default_orphan_grace_s")]
    pub orphan_grace_s: u64,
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

/// A release waiting out its grace: the version current when it was seen.
struct Release {
    version: String,
    at: Instant,
}

#[derive(Default)]
struct Seen {
    /// Artifacts retained in this node's ranges on the last pass.
    retained: BTreeSet<Hash>,
    releases: BTreeMap<Object, Release>,
    swept: Option<Instant>,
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
        let now = bedrock_lib::monotonic_now();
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
                    seen.releases.insert(object, Release { version, at: now });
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
            grace: Duration::from_secs(config.grace_s),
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

    /// One pass: records new releases, deletes those past their grace, and sweeps orphans once per grace.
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
        let now = bedrock_lib::monotonic_now();
        let released: Vec<Hash> = {
            let state = self.state.lock().unwrap();
            state.retained.difference(&retained).copied().collect()
        };
        let mut recorded = BTreeMap::new();
        for object in released.into_iter().flat_map(Object::of) {
            let head = self.origin.head(&object).await;
            // Sampled after the head, so the grace never starts before the upload it saw.
            let at = bedrock_lib::monotonic_now();
            match head {
                Ok(Some(version)) => match version.id {
                    Some(version) => {
                        tracing::info!(%object, %version, "artifact released");
                        recorded.insert(object, Release { version, at });
                    }
                    None => {
                        tracing::warn!(%object, "the artifact bucket is not versioned; nothing is collected")
                    }
                },
                Ok(None) => {}
                // Counted as retained still, so the next pass sees the release anew and records both objects again.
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
        let due: Vec<(Object, String)> = self
            .state
            .lock()
            .unwrap()
            .releases
            .iter()
            .filter(|(_, release)| now.saturating_duration_since(release.at) >= self.grace + BOUND)
            .map(|(object, release)| (*object, release.version.clone()))
            .collect();
        for (object, version) in due {
            if !self.releasable(object.hash()) {
                continue;
            }
            match self.origin.delete_version(&object, &version).await {
                Ok(()) => {
                    tracing::info!(%object, %version, "released artifact deleted");
                    let mut batch = WriteBatch::default();
                    batch.delete(release_key(&object));
                    // Kept until the store forgets it, so a failed write retries the (harmless) delete.
                    self.store.write(batch).map_err(|e| e.to_string())?;
                    self.state.lock().unwrap().releases.remove(&object);
                }
                Err(error) => tracing::warn!(%object, %error, "released artifact not deleted"),
            }
        }
        let sweep = self
            .state
            .lock()
            .unwrap()
            .swept
            .is_none_or(|at| now.saturating_duration_since(at) >= self.grace);
        if sweep {
            self.sweep().await?;
            self.state.lock().unwrap().swept = Some(now);
        }
        Ok(())
    }

    /// Deletes the current version of every object of an artifact this node collects that nothing retains, once that
    /// version is older than the orphan grace.
    // ponytail: every collector lists the whole bucket once per grace; list by hash prefix per range if buckets grow.
    async fn sweep(&self) -> Result<(), String> {
        let releases: BTreeSet<Object> = self
            .state
            .lock()
            .unwrap()
            .releases
            .keys()
            .copied()
            .collect();
        for object in self.origin.list().await.map_err(|e| e.to_string())? {
            if releases.contains(&object) || !self.releasable(object.hash()) {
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
                tracing::warn!(%object, "the artifact bucket is not versioned; nothing is collected");
                continue;
            };
            match self.origin.delete_version(&object, &id).await {
                Ok(()) => tracing::info!(%object, version = %id, "orphaned artifact deleted"),
                Err(error) => tracing::warn!(%object, %error, "orphaned artifact not deleted"),
            }
        }
        Ok(())
    }

    /// Runs a pass every [`PASS`].
    pub async fn run(self) {
        let mut every = tokio::time::interval(PASS);
        loop {
            every.tick().await;
            if let Err(error) = self.pass().await {
                tracing::warn!(%error, "garbage collection pass failed");
            }
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/gc.rs"]
mod tests;
