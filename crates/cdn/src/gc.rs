//! S3 garbage collection of released artifacts (#92 / B-44, `cdn.md` §3, `docs/spec/cdn_gc.tla`).
//!
//! It runs on the CDN nodes of one designated cell, the ones configured with [`GcConfig`]: every ref key of an artifact
//! lies in its range, so the range's holders see whether anything retains it. Each artifact is collected by the first
//! ready owner of its range in that cell's directory, while its stream for the range is validated.
//!
//! - **Released.** When an artifact's last ref key leaves between two passes, each owner of its range records the S3
//!   version current at that moment; only the first ready owner deletes it. Once [`GcConfig::grace_s`] and a freshness bound have passed, and its copy of the range is
//!   proven fresh (#140 / B-57b) and still holds no ref key, it deletes that version alone. A publish uploads before
//!   it writes its ref keys and every upload makes a new version (`bedrock_lib::cdn::Origin`), so a publish that started
//!   after the release keeps its own version, and one that started before has written its ref keys within the grace.
//!   A ref key that reappears cancels the deletion. Records are kept in memory: a restart forgets them.
//! - **Orphans.** Uploads no ref key ever retained (a failed publish), and releases a restart forgot, are swept once
//!   per grace: an artifact with no ref key whose current version is older than [`GcConfig::orphan_grace_s`], which is
//!   far longer than any publish takes, loses that version.
//!
//! A bucket without versions gives no version IDs, and nothing is deleted from it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::datasets::capabilities::CDN;
use bedrock_lib::placement::{self, Directory, State};
use bedrock_lib::relays::client::Proven;
use bedrock_lib::relays::fresh::BOUND;
use bedrock_lib::storage::{StorageEngine, l2_parts, l2_span};
use serde::Deserialize;
use tokio::time::Instant;

use crate::artifact_storage::{Hash, Origin};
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
    /// How old an artifact nothing retains must be before the sweep deletes it.
    #[serde(default = "default_orphan_grace_s")]
    pub orphan_grace_s: u64,
}

fn default_grace_s() -> u64 {
    3600
}

fn default_orphan_grace_s() -> u64 {
    7 * 24 * 3600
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
    releases: BTreeMap<Hash, Release>,
    swept: Option<Instant>,
}

pub struct Collector {
    pub engine: Arc<dyn StorageEngine>,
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
    pub fn new(
        engine: Arc<dyn StorageEngine>,
        placement: Placement,
        me: String,
        origin: Arc<dyn Origin>,
        proven: Proven,
        config: &GcConfig,
    ) -> Self {
        Collector {
            engine,
            placement,
            me,
            origin,
            proven,
            grace: Duration::from_secs(config.grace_s),
            orphan_grace: Duration::from_secs(config.orphan_grace_s),
            state: Mutex::default(),
        }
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

    /// Whether `hash` may go now: this node collects it, its copy of the range is proven current, and it names no ref key
    /// of it. Anything unreadable keeps it.
    fn releasable(&self, directory: &Directory, hash: &Hash) -> bool {
        self.collects(directory, hash)
            && self
                .proven
                .fresh_at(CDN, NAMESPACE, placement::content(&hash.0))
            && retained(&*self.engine, hash).is_ok_and(|retained| !retained)
    }

    /// One pass: records new releases, deletes those past their grace, and sweeps orphans once per grace.
    pub async fn pass(&self) -> Result<(), String> {
        let (_, directory) = (self.placement)()?;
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
            let mut state = self.state.lock().unwrap();
            let released = state.retained.difference(&retained).copied().collect();
            // A ref key that came back, or a range this node no longer owns, cancels a release.
            state
                .releases
                .retain(|hash, _| !retained.contains(hash) && self.owns(&directory, hash));
            state.retained = retained;
            released
        };
        for hash in released {
            let head = self.origin.head(&hash).await;
            // Sampled after the head, so the grace never starts before the upload it saw.
            let at = bedrock_lib::monotonic_now();
            match head {
                Ok(Some(version)) => match version.id {
                    Some(version) => {
                        tracing::info!(%hash, %version, "artifact released");
                        let release = Release { version, at };
                        self.state.lock().unwrap().releases.insert(hash, release);
                    }
                    None => {
                        tracing::warn!(%hash, "the artifact bucket is not versioned; nothing is collected")
                    }
                },
                Ok(None) => {}
                // Counted as retained again, so the next pass sees the release anew and retries.
                Err(error) => {
                    tracing::warn!(%hash, %error, "released artifact unreadable");
                    self.state.lock().unwrap().retained.insert(hash);
                }
            }
        }
        let due: Vec<(Hash, String)> = self
            .state
            .lock()
            .unwrap()
            .releases
            .iter()
            .filter(|(_, release)| now.saturating_duration_since(release.at) >= self.grace + BOUND)
            .map(|(hash, release)| (*hash, release.version.clone()))
            .collect();
        for (hash, version) in due {
            if !self.releasable(&directory, &hash) {
                continue;
            }
            match self.origin.delete_version(&hash, &version).await {
                Ok(()) => {
                    tracing::info!(%hash, %version, "released artifact deleted");
                    self.state.lock().unwrap().releases.remove(&hash);
                }
                Err(error) => tracing::warn!(%hash, %error, "released artifact not deleted"),
            }
        }
        let sweep = self
            .state
            .lock()
            .unwrap()
            .swept
            .is_none_or(|at| now.saturating_duration_since(at) >= self.grace);
        if sweep {
            self.sweep(&directory).await?;
            self.state.lock().unwrap().swept = Some(now);
        }
        Ok(())
    }

    /// Deletes the current version of every artifact this node collects that nothing retains and that is older than the
    /// orphan grace.
    // ponytail: every collector lists the whole bucket once per grace; list by hash prefix per range if buckets grow.
    async fn sweep(&self, directory: &Directory) -> Result<(), String> {
        let releases: BTreeSet<Hash> = self
            .state
            .lock()
            .unwrap()
            .releases
            .keys()
            .copied()
            .collect();
        for hash in self.origin.list().await.map_err(|e| e.to_string())? {
            if releases.contains(&hash) || !self.releasable(directory, &hash) {
                continue;
            }
            let version = match self.origin.head(&hash).await {
                Ok(Some(version)) if version.age >= self.orphan_grace => version,
                Ok(_) => continue,
                Err(error) => {
                    tracing::warn!(%hash, %error, "orphan unreadable");
                    continue;
                }
            };
            let Some(id) = version.id else {
                tracing::warn!(%hash, "the artifact bucket is not versioned; nothing is collected");
                continue;
            };
            match self.origin.delete_version(&hash, &id).await {
                Ok(()) => tracing::info!(%hash, version = %id, "orphaned artifact deleted"),
                Err(error) => tracing::warn!(%hash, %error, "orphaned artifact not deleted"),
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
