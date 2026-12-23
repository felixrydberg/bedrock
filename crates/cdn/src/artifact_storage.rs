//! Content-addressed artifact storage (#78 / B-30, `cdn.md` §3). S3 holds every artifact under its SHA-256 and is the
//! authority; a [`CacheStorage`] keeps local copies. [`Artifacts`] verifies each artifact's hash before it is cached and
//! before it is served.
//!
//! A cached artifact that fails verification is quarantined alone: evicted, refetched from S3 and reported to the
//! storage-health manager (B-14) without escalating. Only [`bedrock_lib::health::CONSECUTIVE_FAILURES`] failures with
//! no verified read between them quarantine the whole cache; reads and fills then bypass it to S3 until a rebuild
//! ([`Artifacts::rebuild`], #222) has emptied it. Prewarming and reads fill it again.
//!
//! An artifact over [`BUDGET`] is never held whole (#96 / B-49): it is read, cached and served in [`CHUNK`]s, each
//! checked against its [`Manifest`], and its whole SHA-256 is checked as a fill streams into the cache.
//!
//! Foyer, the filesystem cache and native S3 I/O ([`S3`]) are compiled out of simulation builds, like RocksDB; simulation supplies its own
//! [`Origin`] and [`CacheStorage`].

use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::health::storage::{State, StorageHealth};
use bedrock_lib::reconciliation::rebuild::{INTERVAL, Rebuild, Restore};
use bedrock_lib::reconciliation::{Config, Metrics, Reconciler};
use bedrock_lib::storage::{ErrorContext, StorageError, StorageResult};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio_stream::{Stream, StreamExt};

#[cfg(not(madsim))]
#[allow(clippy::disallowed_methods)] // adapter code: the inventory's files on disk
mod foyer;
#[cfg(not(madsim))]
pub use self::foyer::Foyer;
#[cfg(not(madsim))]
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
// adapter code: artifact files on disk
mod filesystem;
#[cfg(not(madsim))]
pub use self::filesystem::Filesystem;
mod l1;
pub use self::l1::L1;

pub use bedrock_lib::cdn::{BUDGET, Body, CHUNK, Hash, Manifest, Object, Origin};
use bedrock_lib::cdn::{error_context, over_budget};

/// A body of one chunk.
pub fn body(bytes: Bytes) -> Body {
    Box::pin(tokio_stream::once(Ok(bytes)))
}

/// Reads a whole body. Only for artifacts within [`BUDGET`]: larger ones move in chunks.
pub async fn collect(mut body: Body) -> StorageResult<Bytes> {
    let Some(first) = body.next().await else {
        return Ok(Bytes::new());
    };
    let first = first?;
    let Some(second) = body.next().await else {
        return Ok(first);
    };
    let second = second?;
    let mut all = Vec::with_capacity(first.len() + second.len());
    all.extend_from_slice(&first);
    all.extend_from_slice(&second);
    while let Some(chunk) = body.next().await {
        all.extend_from_slice(&chunk?);
    }
    Ok(all.into())
}

/// The SHA-256 of a body, and its bytes if `keep`, which holds at most [`BUDGET`] of them.
async fn digest(hash: &Hash, mut body: Body, keep: bool) -> StorageResult<(Hash, Bytes)> {
    let (mut hasher, mut all) = (Sha256::new(), Vec::new());
    while let Some(piece) = body.next().await {
        let piece = piece?;
        hasher.update(&piece);
        if keep {
            if (all.len() + piece.len()) as u64 > BUDGET {
                return Err(over_budget(hash));
            }
            all.extend_from_slice(&piece);
        }
    }
    Ok((Hash(hasher.finalize().into()), all.into()))
}

/// A local artifact cache, independent of KV's `StorageEngine` (`cdn.md` Core Principle 7). It may drop artifacts at
/// any time; S3 still has them. It stores what it is given: [`Artifacts`] verifies hashes on both sides.
#[async_trait]
pub trait CacheStorage: Send + Sync {
    /// Stores the artifact streamed in `body`. A body that fails, at any point, stores nothing.
    async fn put(&self, hash: &Hash, body: Body) -> StorageResult<()>;
    /// The artifact, or `Ok(None)` when it is not cached.
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>>;
    /// `range` of the artifact, cut at its end, or `Ok(None)` when it is not cached. This default reads the whole
    /// artifact, for caches that only hold artifacts within [`BUDGET`].
    async fn get_range(&self, hash: &Hash, range: Range<u64>) -> StorageResult<Option<Bytes>> {
        let Some(body) = self.get(hash).await? else {
            return Ok(None);
        };
        let bytes = collect(body).await?;
        let end = (range.end as usize).min(bytes.len());
        Ok(Some(bytes.slice((range.start as usize).min(end)..end)))
    }
    /// The artifact's size, or `Ok(None)` when it is not cached.
    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>>;
    /// The manifest of a cached artifact over [`BUDGET`], built from bytes that matched its SHA-256 (#96 / B-49), so a
    /// holder checks the chunks it serves without asking S3; `Ok(None)` when the cache keeps none.
    async fn manifest(&self, _hash: &Hash) -> StorageResult<Option<Manifest>> {
        Ok(None)
    }
    /// The largest artifact the cache can hold; a larger one is not fetched for it.
    fn largest(&self) -> u64 {
        u64::MAX
    }
    /// Removes the artifact; removing an absent one succeeds.
    async fn delete(&self, hash: &Hash) -> StorageResult<()>;
    /// The local artifact inventory, with sizes, in hash order. The L2 adapters keep it across restarts.
    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>>;
    /// Bytes of artifacts in the inventory.
    fn usage(&self) -> StorageResult<u64>;
    /// Flushes buffered cache state before shutdown.
    async fn close(&self) -> StorageResult<()> {
        Ok(())
    }
}

#[cfg(not(madsim))]
pub use bedrock_lib::cdn::S3;

// Simulation builds use it as their S3 and cache (B-23a).
#[cfg(any(test, feature = "test-support", madsim))]
pub use memory::Memory;

#[cfg(any(test, feature = "test-support", madsim))]
#[path = "../tests/support/memory.rs"]
mod memory;

/// The health manager's source for the artifact cache.
pub const DATASET: &str = bedrock_lib::datasets::capabilities::CDN;
pub const LAYER: &str = "artifacts";
/// A quarantined cache is rebuilt at once. If it fails again, the next rebuild starts at least this long after the last
/// one did, and that wait doubles with each repeat, up to [`REBUILD_AT_MOST`]. The node stays unhealthy while it waits, so
/// a disk that keeps failing makes it healthy, and given new ranges, only rarely.
const REBUILD_EVERY: Duration = Duration::from_secs(60);
const REBUILD_AT_MOST: Duration = Duration::from_secs(3600);
/// How long the cache must be in service without a break for its next failure to count as a first one. A quarantine
/// sooner than that after a rebuild is a repeat, however well the rebuild went, and so is a rebuild that failed.
const HEALTHY_FOR: Duration = Duration::from_secs(3600);

/// Artifacts in their [`Origin`] by SHA-256, read through a local cache.
pub struct Artifacts {
    origin: Arc<dyn Origin>,
    cache: Arc<dyn CacheStorage>,
    health: Arc<StorageHealth>,
    /// Manifests read from the origin, which never change.
    manifests: Mutex<Manifests>,
    /// Shared by each fill and read while it uses the cache; a rebuild takes it alone to empty the cache.
    using: tokio::sync::RwLock<()>,
}

/// The memo of manifests, and how many chunks they list.
#[derive(Default)]
struct Manifests(BTreeMap<Hash, Arc<Manifest>>, usize);

/// Chunk hashes the manifest memo holds: 2 MiB of them, or about 64 GiB of artifacts.
// ponytail: the memo is emptied when full; keep the most recently used ones if large artifacts churn through it.
const MEMO_CHUNKS: usize = 1 << 16;

impl Artifacts {
    pub fn new(
        origin: Arc<dyn Origin>,
        cache: Arc<dyn CacheStorage>,
        health: Arc<StorageHealth>,
    ) -> Self {
        Artifacts {
            origin,
            cache,
            health,
            manifests: Mutex::default(),
            using: Default::default(),
        }
    }

    /// Rebuilds the cache in the background whenever it is quarantined (#222). It runs apart from the engine's rebuilds,
    /// so neither waits for the other. Repeats wait longer each time ([`REBUILD_EVERY`]). `seed` seeds retry jitter (B-23a).
    pub fn rebuild(self: Arc<Self>, metrics: &Metrics, seed: u64) -> tokio::task::JoinHandle<()> {
        let health = self.health.clone();
        let source: Arc<dyn Restore> = self.clone();
        let rebuild = Rebuild::new(health, [((DATASET.to_owned(), LAYER), source)].into());
        let config = Config {
            burst: 1,
            refill: REBUILD_EVERY,
            repair_timeout: Duration::from_secs(600),
            base_backoff: Duration::from_secs(1),
            max_backoff: REBUILD_EVERY,
            seed,
        };
        let mut reconciler =
            Reconciler::new("rebuild_artifacts", Arc::new(rebuild), config, metrics);
        tokio::spawn(async move {
            // The reconciler forgets a rebuild that succeeded, so repeats are counted here, as the wait they lead to.
            let mut wait = REBUILD_EVERY;
            let mut not_before = bedrock_lib::monotonic_now();
            let mut healthy_since = None;
            loop {
                let now = bedrock_lib::monotonic_now();
                let healthy = self.healthy();
                if !healthy {
                    healthy_since = None;
                } else if now - *healthy_since.get_or_insert(now) >= HEALTHY_FOR {
                    wait = REBUILD_EVERY;
                }
                // A pass over a healthy cache only settles the metrics.
                if (healthy || now >= not_before)
                    && let Ok(pass) = reconciler.pass().await
                    && pass.repaired + pass.failed > 0
                {
                    not_before = now + wait;
                    tracing::info!(?wait, "artifact cache rebuild tried; the next waits");
                    wait = (wait * 2).min(REBUILD_AT_MOST);
                }
                tokio::time::sleep(INTERVAL).await;
            }
        })
    }

    /// Stores `body` in the origin under its SHA-256, which it returns. Uploading an artifact that exists succeeds.
    pub async fn upload(&self, body: Body) -> StorageResult<Hash> {
        let body = collect(body).await?;
        let hash = Hash::of(&body);
        self.origin.put_bytes(&hash, body).await?;
        Ok(hash)
    }

    /// The artifacts cached on this node: its local availability, apart from which ranges it owns (#82 / B-34). Each was
    /// verified when cached and is verified again when read, which evicts a damaged one. A quarantined cache serves
    /// nothing and takes no fills, so its inventory is unavailable rather than held or empty.
    pub fn inventory(&self) -> StorageResult<std::collections::BTreeSet<Hash>> {
        if !self.healthy() {
            return Err(quarantined());
        }
        Ok(self
            .cache
            .inventory()?
            .into_iter()
            .map(|(hash, _)| hash)
            .collect())
    }

    /// The cached artifacts with their sizes, as [`Artifacts::inventory`] has them (#92 / B-44's storage pressure).
    pub fn sizes(&self) -> StorageResult<std::collections::BTreeMap<Hash, u64>> {
        Ok(self.inventory_sorted()?.into_iter().collect())
    }

    /// The cached artifacts with their sizes, in hash order, without rebuilding a map or set.
    pub(crate) fn inventory_sorted(&self) -> StorageResult<Vec<(Hash, u64)>> {
        if !self.healthy() {
            return Err(quarantined());
        }
        self.cache.inventory()
    }

    /// Bytes of cached artifacts, or an error when the cache is quarantined.
    pub(crate) fn usage(&self) -> StorageResult<u64> {
        if !self.healthy() {
            return Err(quarantined());
        }
        self.cache.usage()
    }

    /// Removes the cached copy (#92 / B-44); S3 keeps the artifact.
    pub async fn evict(&self, hash: &Hash) -> StorageResult<()> {
        self.cache.delete(hash).await
    }

    /// Flushes any buffered local cache state before shutdown.
    pub async fn close(&self) -> StorageResult<()> {
        self.cache.close().await
    }

    /// The origin, for garbage collection (#92 / B-44).
    pub fn origin(&self) -> &Arc<dyn Origin> {
        &self.origin
    }

    /// The verified artifact, or `Ok(None)` when the origin has no artifact by that hash.
    pub async fn fetch(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        if let Some(bytes) = self.cached(hash).await {
            return Ok(Some(body(bytes)));
        }
        Ok(self.fetch_origin(hash).await?.map(body))
    }

    /// The verified artifact from the origin, which then fills the cache.
    pub(crate) async fn fetch_origin(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        let Some(bytes) = self.origin.get(hash).await? else {
            return Ok(None);
        };
        // Origin damage is not local damage.
        if Hash::of(&bytes) != *hash {
            return Err(StorageError::Corruption(error_context(
                "origin",
                hash,
                "SHA-256 differs from the artifact's name",
            )));
        }
        self.fill(hash, bytes.clone()).await;
        Ok(Some(bytes))
    }

    /// The artifact's manifest (#96 / B-49) from the cache, then the origin unless `local`; `Ok(None)` when it has none:
    /// the artifact is absent or was stored before manifests. Remembered once read.
    pub async fn manifest(&self, hash: &Hash, local: bool) -> StorageResult<Option<Arc<Manifest>>> {
        if let Some(manifest) = self.manifests.lock().unwrap().0.get(hash) {
            return Ok(Some(manifest.clone()));
        }
        let cached = match self.healthy() {
            true => self.cache.manifest(hash).await.ok().flatten(),
            false => None,
        };
        let manifest = match cached {
            Some(manifest) => manifest,
            None if local => return Ok(None),
            None => match self.origin.manifest(hash).await? {
                Some(manifest) => manifest,
                None => return Ok(None),
            },
        };
        let manifest = Arc::new(manifest);
        let mut memo = self.manifests.lock().unwrap();
        if memo.1 + manifest.chunks.len() > MEMO_CHUNKS {
            *memo = Manifests::default();
        }
        memo.1 += manifest.chunks.len();
        memo.0.insert(*hash, manifest.clone());
        Ok(Some(manifest))
    }

    /// The cached artifact's size, or `Ok(None)` when it is not cached; a quarantined cache holds nothing it serves.
    pub async fn held_size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        if !self.healthy() {
            return Err(quarantined());
        }
        self.cache.size(hash).await
    }

    /// `range` of the artifact in the origin, unchecked: the caller checks each chunk against the manifest.
    pub(crate) async fn origin_range(
        &self,
        hash: &Hash,
        range: Range<u64>,
    ) -> StorageResult<Option<Body>> {
        self.origin.get_range(hash, range).await
    }

    /// Whether the artifact is known to be over [`BUDGET`], from its cached copy or a remembered manifest, so it is read
    /// in chunks without first trying it whole.
    pub async fn over_budget(&self, hash: &Hash) -> bool {
        let remembered = self.manifests.lock().unwrap().0.get(hash).map(|m| m.size);
        let size = match remembered {
            Some(size) => Some(size),
            None => self.cache.size(hash).await.ok().flatten(),
        };
        size.is_some_and(|size| size > BUDGET)
    }

    /// Chunk `index` of the cached artifact, checked against `manifest`; `None` when it is not cached, or damaged and
    /// then evicted and reported.
    pub(crate) async fn cached_chunk(&self, manifest: &Manifest, index: u64) -> Option<Bytes> {
        let hash = &manifest.sha256;
        let _using = self.using()?;
        let error = match self.cache.get_range(hash, manifest.chunk(index)).await {
            Ok(None) => return None,
            Ok(Some(bytes)) if manifest.verify(index, &bytes) => {
                self.health.verified(DATASET, LAYER);
                return Some(bytes);
            }
            Ok(Some(_)) => StorageError::Corruption(error_context(
                "cache",
                hash,
                "cached chunk failed SHA-256 verification",
            )),
            Err(error) => error,
        };
        self.evict_damaged(hash, &error).await;
        None
    }

    /// Whether the cache can take an artifact of `size` bytes now; checked before any of it is fetched.
    pub(crate) fn fillable(&self, hash: &Hash, size: u64) -> StorageResult<()> {
        if !self.healthy() {
            return Err(quarantined());
        }
        if size > self.cache.largest() {
            return Err(StorageError::Unsupported(error_context(
                "cache",
                hash,
                "larger than the cache can hold",
            )));
        }
        Ok(())
    }

    /// Caches the artifact streamed in `body`, whose chunks the caller verified; its whole SHA-256 is checked as it
    /// ends, and nothing is cached unless it matches (#96 / B-49). `Ok` only once the artifact is cached: unlike
    /// [`Artifacts::fill`], whose caller has the bytes anyway, a fill that stored nothing is an error. A failure of the
    /// cache is also reported.
    pub(crate) async fn fill_stream(&self, hash: &Hash, body: Body) -> StorageResult<()> {
        let Some(_using) = self.using() else {
            return Err(quarantined());
        };
        let source_failed = Arc::new(AtomicBool::new(false));
        let checked = Checked {
            body,
            hasher: Some(Sha256::new()),
            hash: *hash,
            source_failed: source_failed.clone(),
        };
        match self.cache.put(hash, Box::pin(checked)).await {
            Err(error) if source_failed.load(Ordering::Relaxed) => Err(error),
            Err(error) => {
                self.failed(&error);
                Err(error)
            }
            // A cache may drop an artifact; then it is not held.
            Ok(()) if self.cache.size(hash).await?.is_none() => Err(StorageError::Unavailable(
                error_context("cache", hash, "the cache dropped the artifact"),
            )),
            Ok(()) => Ok(()),
        }
    }

    /// Caches `bytes`, which the caller verified against `hash`. A failure is reported, not returned: the cache may
    /// drop artifacts anyway.
    pub(crate) async fn fill(&self, hash: &Hash, bytes: Bytes) {
        // Rechecked: other fetches may have quarantined the cache meanwhile.
        if let Some(_using) = self.using()
            && let Err(error) = self.cache.put(hash, body(bytes)).await
        {
            self.failed(&error);
        }
    }

    /// Lets a fill or read use the cache while held; `None` when it is out of service. Checked in this order, a rebuild
    /// waits for the caller or the caller sees the rebuild.
    fn using(&self) -> Option<tokio::sync::RwLockReadGuard<'_, ()>> {
        let using = self.using.try_read().ok()?;
        self.healthy().then_some(using)
    }

    /// Reports a failure of the cache. One that ends after the quarantine says nothing about the cache once emptied, so
    /// it does not count: enough of them would quarantine it again and cost the rebuild its turn.
    fn failed(&self, error: &StorageError) {
        if self.healthy() {
            self.health.report_contained(DATASET, LAYER, error);
        }
    }

    /// Whether the cache is in service; a quarantined one is bypassed.
    pub(crate) fn healthy(&self) -> bool {
        self.health
            .state(DATASET, LAYER)
            .is_none_or(|state| state == State::Healthy)
    }

    /// Which of `hashes` this node holds verified (#93 / B-45): listed in the inventory and matching its SHA-256 when
    /// read. A damaged copy is evicted as [`Artifacts::cached`] does, so prewarming fetches it again.
    // ponytail: reads every listed copy per ask; readiness callers poll only until ready. Track verification times if
    // repeated asks for large sets show up in disk reads.
    pub async fn held_verified(
        &self,
        hashes: impl IntoIterator<Item = &Hash>,
    ) -> StorageResult<std::collections::BTreeSet<Hash>> {
        let listed = self.inventory()?;
        let mut held = std::collections::BTreeSet::new();
        for hash in hashes {
            // Streamed through the hash, so an artifact over the budget is checked without being held.
            if listed.contains(hash) && matches!(self.read(hash, false).await, Ok(Some(_))) {
                held.insert(*hash);
            }
        }
        Ok(held)
    }

    /// The cached artifact if the cache is in service and the artifact verifies. Otherwise a damaged one is evicted
    /// and reported, and the caller refetches it.
    pub(crate) async fn cached(&self, hash: &Hash) -> Option<Bytes> {
        self.lookup(hash).await.ok().flatten()
    }

    /// The cached artifact, verified. `Ok(None)` only when the cache is in service and holds no verified copy, a damaged
    /// one being evicted and reported; a quarantined cache or a failed read is an error, so a held-only ask does not
    /// take it for a miss (#91 / B-43).
    /// One over [`BUDGET`] is `Unsupported`: read it in chunks.
    pub(crate) async fn lookup(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        self.read(hash, true).await
    }

    /// [`Artifacts::lookup`], keeping the bytes only if `keep`; otherwise an artifact of any size is checked as it
    /// streams through its SHA-256, and a verified one is `Some` of nothing.
    async fn read(&self, hash: &Hash, keep: bool) -> StorageResult<Option<Bytes>> {
        let Some(_using) = self.using() else {
            return Err(quarantined());
        };
        if keep
            && let Ok(Some(size)) = self.cache.size(hash).await
            && size > BUDGET
        {
            return Err(over_budget(hash));
        }
        let (error, failed) = match self.cache.get(hash).await {
            Ok(None) => return Ok(None),
            Ok(Some(body)) => match digest(hash, body, keep).await {
                Ok((got, bytes)) if got == *hash => {
                    self.health.verified(DATASET, LAYER);
                    return Ok(Some(bytes));
                }
                Ok(_) => (
                    StorageError::Corruption(error_context(
                        "cache",
                        hash,
                        "cached artifact failed SHA-256 verification",
                    )),
                    false,
                ),
                // Listed within the budget, so larger contents are damage.
                Err(StorageError::Unsupported(_)) => (
                    StorageError::Corruption(error_context(
                        "cache",
                        hash,
                        "cached artifact is larger than listed",
                    )),
                    false,
                ),
                Err(error) => (error, true),
            },
            Err(error) => (error, true),
        };
        self.evict_damaged(hash, &error).await;
        if failed { Err(error) } else { Ok(None) }
    }

    /// Evicts and reports a damaged or unreadable cached artifact.
    async fn evict_damaged(&self, hash: &Hash, error: &StorageError) {
        tracing::warn!(%hash, %error, "evicting a damaged cached artifact");
        self.failed(error);
        if let Err(error) = self.cache.delete(hash).await {
            tracing::warn!(%hash, %error, "could not evict a damaged cached artifact");
        }
    }
}

#[async_trait]
impl Restore for Artifacts {
    /// Empties the cache, which has no ranges. An empty cache holds nothing to validate, and each artifact is verified as
    /// it is filled and read again.
    async fn restore(&self, _: &[(u64, u64)]) -> StorageResult<()> {
        // Fills under way write what the emptying must remove, and reads would evict what is filled after it.
        let _emptying = self.using.write().await;
        for (hash, _) in self.cache.inventory()? {
            self.cache.delete(&hash).await?;
            // The adapters delete without waiting, and a full cache is many files.
            tokio::task::yield_now().await;
        }
        Ok(())
    }
}

/// A body passed through its SHA-256: it ends in an error, and so stores nothing, unless the whole matches `hash`.
/// `source_failed` records that the body, not the cache, failed.
struct Checked {
    body: Body,
    hasher: Option<Sha256>,
    hash: Hash,
    source_failed: Arc<AtomicBool>,
}

impl Stream for Checked {
    type Item = StorageResult<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = match self.body.as_mut().poll_next(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(item) => item,
        };
        let item = match item {
            Some(Ok(piece)) => {
                if let Some(hasher) = &mut self.hasher {
                    hasher.update(&piece);
                }
                Some(Ok(piece))
            }
            Some(Err(error)) => Some(Err(error)),
            None => match self.hasher.take().map(|h| Hash(h.finalize().into())) {
                Some(got) if got != self.hash => {
                    Some(Err(StorageError::Corruption(error_context(
                        "transfer",
                        &self.hash,
                        "streamed artifact failed SHA-256 verification",
                    ))))
                }
                _ => None,
            },
        };
        if matches!(item, Some(Err(_))) {
            self.source_failed.store(true, Ordering::Relaxed);
        }
        Poll::Ready(item)
    }
}

fn quarantined() -> StorageError {
    StorageError::Unavailable(ErrorContext {
        engine: "cache",
        instance: DATASET.into(),
        file: None,
        partition: None,
        detail: "the artifact cache is quarantined".into(),
    })
}

#[cfg(all(test, not(madsim)))]
#[path = "../tests/unit/artifact_storage.rs"]
mod tests;
