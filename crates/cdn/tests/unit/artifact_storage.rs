use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bedrock_lib::admin::Admin;
use bedrock_lib::health::CONSECUTIVE_FAILURES;
use bedrock_lib::health::storage::{State, StorageHealth};
use bedrock_lib::storage::StorageError;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;

use tokio_stream::wrappers::ReceiverStream;

use super::*;

/// A cache that flips a byte of every artifact it returns while `damaged` is set, and counts reads.
#[derive(Default)]
struct Damaged {
    artifacts: Mutex<BTreeMap<Hash, Bytes>>,
    damaged: std::sync::atomic::AtomicBool,
    /// Every read fails while set.
    broken: std::sync::atomic::AtomicBool,
    reads: AtomicUsize,
    /// Listings, one for each time a rebuild empties the cache.
    listings: AtomicUsize,
    /// A put stores its bytes only once it gets a permit, while this is set.
    gate: Option<tokio::sync::Semaphore>,
    /// The same for a read, before it returns.
    read_gate: Option<tokio::sync::Semaphore>,
}

#[async_trait]
impl CacheStorage for Damaged {
    async fn put(&self, hash: &Hash, body: Body) -> StorageResult<()> {
        let bytes = collect(body).await?;
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        self.artifacts.lock().unwrap().insert(*hash, bytes);
        Ok(())
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.read_gate {
            gate.acquire().await.unwrap().forget();
        }
        if self.broken.load(Ordering::Relaxed) {
            return Err(StorageError::IoError(error_context(
                "cache",
                hash,
                "read failed",
            )));
        }
        let Some(bytes) = self.artifacts.lock().unwrap().get(hash).cloned() else {
            return Ok(None);
        };
        let mut bytes = bytes.to_vec();
        if self.damaged.load(Ordering::Relaxed) {
            bytes[0] ^= 1;
        }
        Ok(Some(body(bytes.into())))
    }
    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        Ok(self
            .artifacts
            .lock()
            .unwrap()
            .get(hash)
            .map(|b| b.len() as u64))
    }
    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        self.artifacts.lock().unwrap().remove(hash);
        Ok(())
    }
    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
        self.listings.fetch_add(1, Ordering::Relaxed);
        let artifacts = self.artifacts.lock().unwrap();
        Ok(artifacts
            .iter()
            .map(|(h, b)| (*h, b.len() as u64))
            .collect())
    }
    fn usage(&self) -> StorageResult<u64> {
        unreachable!()
    }
}

async fn read(artifacts: &Artifacts, hash: &Hash) -> Option<Bytes> {
    Some(
        collect(artifacts.fetch(hash).await.unwrap()?)
            .await
            .unwrap(),
    )
}

#[test]
fn hashes_round_trip_through_hex() {
    let hash = Hash::of(b"artifact");
    assert_eq!(Hash::parse(&hash.to_string()), Some(hash));
    assert_eq!(Hash::parse(&hash.to_string().to_uppercase()), None);
    assert_eq!(Hash::parse("00"), None);
}

async fn upload_then_fetch_round_trips(cache: Arc<dyn CacheStorage>) {
    let artifacts = Artifacts::new(
        Arc::new(S3::new(Arc::new(InMemory::new()), None)),
        cache.clone(),
        StorageHealth::new(&Admin::new()),
    );

    let hash = artifacts
        .upload(body(Bytes::from_static(b"bundle")))
        .await
        .unwrap();
    assert_eq!(hash, Hash::of(b"bundle"));
    // Content addressing makes a repeated upload a no-op.
    assert_eq!(
        artifacts
            .upload(body(Bytes::from_static(b"bundle")))
            .await
            .unwrap(),
        hash
    );
    assert!(cache.size(&hash).await.unwrap().is_none());

    assert_eq!(
        read(&artifacts, &hash).await.as_deref(),
        Some(&b"bundle"[..])
    );
    assert!(
        cache.size(&hash).await.unwrap().is_some(),
        "a fetch fills the cache"
    );
    assert_eq!(
        read(&artifacts, &hash).await.as_deref(),
        Some(&b"bundle"[..])
    );
    assert_eq!(read(&artifacts, &Hash::of(b"missing")).await, None);
}

#[tokio::test]
async fn upload_then_fetch_round_trips_through_foyer() {
    let dir = tempfile::tempdir().unwrap();
    upload_then_fetch_round_trips(Arc::new(Foyer::open(dir.path(), 4, 16).await.unwrap())).await;
}

#[tokio::test]
async fn upload_then_fetch_round_trips_through_the_filesystem_cache() {
    let dir = tempfile::tempdir().unwrap();
    upload_then_fetch_round_trips(Arc::new(Filesystem::open(dir.path(), 16).unwrap())).await;
}

/// A file that rots while the node runs is caught when read: reported once, refetched from S3 and rewritten in place.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test damages the adapter's files
async fn a_damaged_filesystem_artifact_is_reported_and_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(Filesystem::open(dir.path(), 16).unwrap());
    let health = StorageHealth::new(&Admin::new());
    let artifacts = Artifacts::new(
        Arc::new(S3::new(Arc::new(InMemory::new()), None)),
        cache.clone(),
        health.clone(),
    );
    let hash = artifacts
        .upload(body(Bytes::from_static(b"page")))
        .await
        .unwrap();
    read(&artifacts, &hash).await;
    let file = dir.path().join("files").join(hash.to_string());
    std::fs::write(&file, b"pAge").unwrap();

    assert_eq!(read(&artifacts, &hash).await.as_deref(), Some(&b"page"[..]));
    assert_eq!(std::fs::read(&file).unwrap(), b"page", "rewritten");
    assert_eq!(health.state(DATASET, LAYER), Some(State::Healthy));
    assert_eq!(cache.inventory().unwrap(), vec![(hash, 4)]);
    assert_eq!(cache.usage().unwrap(), 4);
}

#[tokio::test]
async fn a_corrupted_cached_artifact_is_evicted_reported_and_refetched() {
    let cache = Arc::new(Damaged::default());
    let health = StorageHealth::new(&Admin::new());
    let artifacts = Artifacts::new(
        Arc::new(S3::new(Arc::new(InMemory::new()), None)),
        cache.clone(),
        health.clone(),
    );
    let hash = artifacts
        .upload(body(Bytes::from_static(b"page")))
        .await
        .unwrap();
    read(&artifacts, &hash).await;

    cache.damaged.store(true, Ordering::Relaxed);
    assert_eq!(read(&artifacts, &hash).await.as_deref(), Some(&b"page"[..]));
    assert_eq!(
        health.state(DATASET, LAYER),
        Some(State::Healthy),
        "one bad artifact does not quarantine the cache"
    );
    assert!(health.unhealthy().is_empty());
    // Evicted, then refilled from S3.
    assert!(cache.size(&hash).await.unwrap().is_some());
}

#[tokio::test]
async fn repeated_corruption_quarantines_the_cache_and_reads_bypass_it() {
    let cache = Arc::new(Damaged::default());
    let health = StorageHealth::new(&Admin::new());
    let artifacts = Artifacts::new(
        Arc::new(S3::new(Arc::new(InMemory::new()), None)),
        cache.clone(),
        health.clone(),
    );
    let hash = artifacts
        .upload(body(Bytes::from_static(b"page")))
        .await
        .unwrap();
    read(&artifacts, &hash).await;
    cache.damaged.store(true, Ordering::Relaxed);
    for _ in 0..CONSECUTIVE_FAILURES {
        assert_eq!(read(&artifacts, &hash).await.as_deref(), Some(&b"page"[..]));
    }
    assert_eq!(health.state(DATASET, LAYER), Some(State::Unhealthy));

    let reads = cache.reads.load(Ordering::Relaxed);
    assert_eq!(read(&artifacts, &hash).await.as_deref(), Some(&b"page"[..]));
    assert_eq!(
        cache.reads.load(Ordering::Relaxed),
        reads,
        "a quarantined cache is not read"
    );
    // Prewarming (#82 / B-34) must not count its entries as held.
    assert!(matches!(
        artifacts.inventory(),
        Err(StorageError::Unavailable(_))
    ));
}

/// `cache` in front of an S3 holding `pages`, rebuilt in the background.
async fn rebuilt(
    cache: &Arc<Damaged>,
    pages: &[&'static [u8]],
) -> (Arc<Artifacts>, Arc<StorageHealth>) {
    let admin = Admin::new();
    let health = StorageHealth::new(&admin);
    let artifacts = Arc::new(Artifacts::new(
        Arc::new(S3::new(Arc::new(InMemory::new()), None)),
        cache.clone(),
        health.clone(),
    ));
    for page in pages {
        artifacts
            .upload(body(Bytes::from_static(page)))
            .await
            .unwrap();
    }
    artifacts
        .clone()
        .rebuild(&bedrock_lib::reconciliation::Metrics::new(&admin), 7);
    (artifacts, health)
}

fn quarantine(health: &StorageHealth, hash: &Hash) {
    let error = StorageError::IoError(error_context("cache", hash, "read failed"));
    for _ in 0..CONSECUTIVE_FAILURES {
        health.report_contained(DATASET, LAYER, &error);
    }
    assert_eq!(health.state(DATASET, LAYER), Some(State::Unhealthy));
}

/// #222: a quarantined cache is emptied and serves again without a restart, and every read on the way is verified.
#[tokio::test(start_paused = true)]
async fn a_quarantined_cache_is_emptied_and_serves_again() {
    let cache = Arc::new(Damaged::default());
    let (artifacts, health) = rebuilt(&cache, &[b"page", b"other"]).await;
    let (page, other) = (Hash::of(b"page"), Hash::of(b"other"));
    read(&artifacts, &other).await;
    read(&artifacts, &page).await;
    cache.damaged.store(true, Ordering::Relaxed);
    for _ in 0..CONSECUTIVE_FAILURES {
        assert_eq!(read(&artifacts, &page).await.as_deref(), Some(&b"page"[..]));
    }
    assert!(health.unhealthy().contains(DATASET));
    cache.damaged.store(false, Ordering::Relaxed);

    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert!(health.unhealthy().is_empty(), "healthy without a restart");
    assert!(
        artifacts.inventory().unwrap().is_empty(),
        "nothing from before the quarantine is kept"
    );
    // S3 fills it again, and then it serves.
    assert_eq!(read(&artifacts, &page).await.as_deref(), Some(&b"page"[..]));
    let served = artifacts.lookup(&page).await.unwrap();
    assert_eq!(served.as_deref(), Some(&b"page"[..]));
}

/// Reads `page` once a second for `seconds`. Returns when each rebuild ran, in seconds from the first, and for how many
/// seconds the node was healthy.
async fn rebuilds(
    cache: &Damaged,
    artifacts: &Artifacts,
    health: &StorageHealth,
    seconds: u64,
) -> (Vec<u64>, u64) {
    let page = Hash::of(b"page");
    let (mut at, mut healthy) = (Vec::new(), 0);
    let mut seen = cache.listings.load(Ordering::Relaxed);
    for second in 0..seconds {
        assert_eq!(read(artifacts, &page).await.as_deref(), Some(&b"page"[..]));
        healthy += u64::from(health.unhealthy().is_empty());
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let now = cache.listings.load(Ordering::Relaxed);
        if now != seen {
            at.push(second);
            seen = now;
        }
    }
    let first = at.first().copied().unwrap_or(0);
    (at.iter().map(|second| second - first).collect(), healthy)
}

/// The waits between rebuilds, each at most a few seconds over what is `expected`.
fn assert_waits(at: &[u64], expected: &[u64]) {
    let waits: Vec<u64> = at.windows(2).map(|w| w[1] - w[0]).collect();
    assert_eq!(waits.len(), expected.len(), "{waits:?}");
    for (wait, expected) in waits.iter().zip(expected) {
        assert!((*expected..=expected + 3).contains(wait), "{waits:?}");
    }
}

/// A cache that always fails is rebuilt after waits that double up to [`REBUILD_AT_MOST`], so its node is healthy only
/// rarely, and nothing it damaged is served.
#[tokio::test(start_paused = true)]
async fn a_cache_that_keeps_failing_is_rebuilt_ever_more_rarely() {
    let cache = Arc::new(Damaged::default());
    cache.damaged.store(true, Ordering::Relaxed);
    let (artifacts, health) = rebuilt(&cache, &[b"page"]).await;
    let (at, healthy) = rebuilds(&cache, &artifacts, &health, 12_000).await;
    assert_waits(&at, &[60, 120, 240, 480, 960, 1920, 3600, 3600]);
    assert!(healthy < 120, "healthy for {healthy} of 12000 s");
}

/// Only [`HEALTHY_FOR`] in service makes the next failure a first one again, rebuilt at once and then a minute later.
#[tokio::test(start_paused = true)]
async fn a_long_healthy_period_resets_the_wait() {
    let cache = Arc::new(Damaged::default());
    let (artifacts, health) = rebuilt(&cache, &[b"page"]).await;
    let set_damaged = |damaged| cache.damaged.store(damaged, Ordering::Relaxed);
    let run = |seconds| rebuilds(&cache, &artifacts, &health, seconds);
    set_damaged(true);
    assert_waits(&run(500).await.0, &[60, 120, 240]);

    // One more rebuild, then half an hour of health: too short, so the next wait doubles again.
    set_damaged(false);
    assert_eq!(run(480 + 1800).await.0.len(), 1);
    set_damaged(true);
    assert_waits(&run(2000).await.0, &[1920]);

    set_damaged(false);
    assert_eq!(run(3600 + 3700).await.0.len(), 1);
    set_damaged(true);
    assert_waits(&run(300).await.0, &[60, 120]);
}

/// A fill under way when the cache was quarantined ends before the cache is emptied, and none starts until it is back
/// in service.
#[tokio::test(start_paused = true)]
async fn no_fill_lands_in_a_cache_being_rebuilt() {
    let cache = Arc::new(Damaged {
        gate: Some(tokio::sync::Semaphore::new(0)),
        ..Damaged::default()
    });
    let (artifacts, health) = rebuilt(&cache, &[]).await;
    let (early, late) = (Hash::of(b"early"), Hash::of(b"late"));
    let filling = tokio::spawn({
        let artifacts = artifacts.clone();
        async move { artifacts.fill(&early, Bytes::from_static(b"early")).await }
    });
    tokio::task::yield_now().await;
    quarantine(&health, &early);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert_eq!(
        health.state(DATASET, LAYER),
        Some(State::Rebuilding),
        "waits for the fill"
    );
    // Neither waits for the gate: a cache out of service takes no fill.
    artifacts.fill(&late, Bytes::from_static(b"late")).await;
    let streamed = artifacts
        .fill_stream(&late, body(Bytes::from_static(b"late")))
        .await;
    assert!(matches!(streamed, Err(StorageError::Unavailable(_))));

    cache.gate.as_ref().unwrap().add_permits(1);
    filling.await.unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(health.state(DATASET, LAYER), Some(State::Healthy));
    assert!(artifacts.inventory().unwrap().is_empty());
}

/// Reads under way when the cache was quarantined end before it is emptied, and their failures, however many, do not
/// quarantine it again: they say nothing about the emptied cache.
#[tokio::test(start_paused = true)]
async fn late_read_failures_do_not_quarantine_a_rebuilt_cache() {
    let cache = Arc::new(Damaged {
        read_gate: Some(tokio::sync::Semaphore::new(0)),
        broken: true.into(),
        ..Damaged::default()
    });
    let (artifacts, health) = rebuilt(&cache, &[]).await;
    let page = Hash::of(b"page");
    let late = CONSECUTIVE_FAILURES as usize;
    let reads: Vec<_> = (0..=late)
        .map(|_| {
            let artifacts = artifacts.clone();
            tokio::spawn(async move { artifacts.lookup(&page).await })
        })
        .collect();
    tokio::task::yield_now().await;
    quarantine(&health, &page);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let gate = cache.read_gate.as_ref().unwrap();
    gate.add_permits(late);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert_eq!(
        health.state(DATASET, LAYER),
        Some(State::Rebuilding),
        "waits for the last read"
    );
    gate.add_permits(1);
    for read in reads {
        assert!(read.await.unwrap().is_err());
    }
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(health.state(DATASET, LAYER), Some(State::Healthy));
}

#[tokio::test]
async fn an_s3_object_that_does_not_match_its_name_is_corruption() {
    let s3 = Arc::new(InMemory::new());
    let health = StorageHealth::new(&Admin::new());
    let cache = Arc::new(Damaged::default());
    let artifacts = Artifacts::new(
        Arc::new(S3::new(s3.clone(), None)),
        cache.clone(),
        health.clone(),
    );
    let hash = Hash::of(b"expected");
    let path = Path::from(format!("artifacts/{hash}"));
    bedrock_lib::s3::put_checked(
        &*s3,
        &path,
        b"other".to_vec(),
        object_store::PutMode::Create,
    )
    .await
    .unwrap();
    assert!(matches!(
        artifacts.fetch(&hash).await,
        Err(StorageError::Corruption(_))
    ));
    assert_eq!(
        health.state(DATASET, LAYER),
        None,
        "S3 damage is not local damage"
    );
    assert!(cache.size(&hash).await.unwrap().is_none(), "nor cached");
}

/// The `CacheStorage` contract every adapter passes (#95 / B-47), on an empty cache.
async fn contract(cache: &dyn CacheStorage) {
    let (a, b, missing) = (Hash::of(b"a"), Hash::of(b"bb"), Hash::of(b"missing"));
    assert!(cache.get(&missing).await.unwrap().is_none());
    assert!(cache.size(&missing).await.unwrap().is_none());
    cache.delete(&missing).await.unwrap();
    assert_eq!(cache.inventory().unwrap(), vec![]);
    assert_eq!(cache.usage().unwrap(), 0);

    cache
        .put(&b, body(Bytes::from_static(b"bb")))
        .await
        .unwrap();
    cache.put(&a, body(Bytes::from_static(b"a"))).await.unwrap();
    // Content addressing makes a repeated put a no-op.
    cache.put(&a, body(Bytes::from_static(b"a"))).await.unwrap();
    assert!(cache.size(&a).await.unwrap().is_some());
    let got = collect(cache.get(&b).await.unwrap().unwrap())
        .await
        .unwrap();
    assert_eq!(&got[..], b"bb");
    let mut expected = vec![(a, 1), (b, 2)];
    expected.sort();
    assert_eq!(cache.inventory().unwrap(), expected, "in hash order");
    assert_eq!(cache.usage().unwrap(), 3);

    cache.delete(&a).await.unwrap();
    assert!(cache.size(&a).await.unwrap().is_none());
    assert!(cache.get(&a).await.unwrap().is_none());
    assert_eq!(cache.inventory().unwrap(), vec![(b, 2)]);
    assert_eq!(cache.usage().unwrap(), 2);
}

/// The contract's restart half, for adapters on disk: `open` reopens the same directory.
async fn survives_a_restart<C: CacheStorage>(
    dir: &std::path::Path,
    open: impl AsyncFn(&std::path::Path) -> C,
    close: impl AsyncFn(&C),
) {
    let (a, b) = (Hash::of(b"a"), Hash::of(b"bb"));
    {
        let cache = open(dir).await;
        cache.put(&a, body(Bytes::from_static(b"a"))).await.unwrap();
        cache
            .put(&b, body(Bytes::from_static(b"bb")))
            .await
            .unwrap();
        close(&cache).await;
    }
    let cache = open(dir).await;
    let mut expected = vec![(a, 1), (b, 2)];
    expected.sort();
    assert_eq!(cache.inventory().unwrap(), expected);
    assert_eq!(cache.usage().unwrap(), 3);
    let got = collect(cache.get(&b).await.unwrap().unwrap())
        .await
        .unwrap();
    assert_eq!(&got[..], b"bb");
}

#[tokio::test]
async fn memory_meets_the_cache_contract() {
    contract(&Memory::default()).await;
}

#[tokio::test]
async fn l1_meets_the_cache_contract() {
    contract(&L1::new(1 << 20)).await;
}

/// #94 acceptance: L1 evicts its least recently used artifacts by bytes, a read or a repeated put counting as a use,
/// keeps no artifact larger than itself and evicts nothing for one, counts a repeated put once, and never touches the L2
/// cache beside it.
#[tokio::test]
async fn l1_evicts_least_recently_used_bytes_and_never_l2() {
    let artifact = |n: u8| Bytes::from(vec![n; 4]);
    let hash = |n: u8| Hash::of(&artifact(n));
    let l2 = Arc::new(Memory::default());
    let artifacts = Artifacts::new(
        Arc::new(Memory::with(&[])),
        l2.clone(),
        StorageHealth::new(&Admin::new()),
    );
    let l1 = L1::new(3 * (4 + L1::ENTRY));
    for n in 0..3 {
        artifacts.fill(&hash(n), artifact(n)).await;
        l1.put(&hash(n), body(artifact(n))).await.unwrap();
    }
    l1.put(&hash(1), body(artifact(1))).await.unwrap();
    assert_eq!(l1.usage().unwrap(), 12, "a repeated put counts once");
    assert!(l1.get(&hash(0)).await.unwrap().is_some());
    // 1 was put again and 0 read since, so 2 is the least recently used.
    l1.put(&hash(3), body(artifact(3))).await.unwrap();
    assert!(l1.size(&hash(2)).await.unwrap().is_none());
    assert!(l1.size(&hash(0)).await.unwrap().is_some());
    assert!(l1.size(&hash(1)).await.unwrap().is_some());
    assert_eq!(l1.usage().unwrap(), 12);

    let big = Bytes::from(vec![9; l1.largest() as usize + 1]);
    l1.put(&Hash::of(&big), body(big.clone())).await.unwrap();
    assert!(l1.size(&Hash::of(&big)).await.unwrap().is_none());
    assert_eq!(l1.inventory().unwrap().len(), 3, "nothing evicted for it");

    // L1's evictions left L2 whole, and L2's leave L1 serving.
    assert_eq!(artifacts.inventory().unwrap().len(), 3);
    artifacts.evict(&hash(0)).await.unwrap();
    assert!(l1.get(&hash(0)).await.unwrap().is_some());
}

/// #94: many tiny artifacts are charged for their entries too, so they cannot hold far more memory than `l1_mb`.
#[tokio::test]
async fn l1_charges_each_entry_beyond_its_bytes() {
    let l1 = L1::new(1024);
    for n in 0..100u8 {
        l1.put(&Hash::of(&[n]), body(Bytes::from(vec![n])))
            .await
            .unwrap();
    }
    let held = l1.inventory().unwrap().len() as u64;
    assert_eq!(held, 1024 / (1 + L1::ENTRY));
    assert_eq!(
        l1.usage().unwrap(),
        held,
        "usage counts the artifacts' own bytes"
    );
}

#[tokio::test]
async fn foyer_meets_the_cache_contract() {
    let dir = tempfile::tempdir().unwrap();
    contract(&Foyer::open(dir.path(), 4, 16).await.unwrap()).await;
    let dir = tempfile::tempdir().unwrap();
    survives_a_restart(
        dir.path(),
        async |dir| Foyer::open(dir, 4, 16).await.unwrap(),
        async |cache| cache.close().await.unwrap(),
    )
    .await;
}

#[tokio::test]
async fn the_filesystem_cache_meets_the_cache_contract() {
    let dir = tempfile::tempdir().unwrap();
    contract(&Filesystem::open(dir.path(), 16).unwrap()).await;
    let dir = tempfile::tempdir().unwrap();
    survives_a_restart(
        dir.path(),
        async |dir| Filesystem::open(dir, 16).unwrap(),
        async |_| {},
    )
    .await;
}

/// A Foyer record torn by a crash is dropped on open.
#[tokio::test]
async fn a_torn_foyer_record_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let a = Hash::of(b"a");
    {
        let cache = Foyer::open(dir.path(), 4, 16).await.unwrap();
        cache.put(&a, body(Bytes::from_static(b"a"))).await.unwrap();
        cache.close().await.unwrap();
    }
    #[allow(clippy::disallowed_methods)] // the test tears an adapter file
    std::fs::write(
        dir.path()
            .join("inventory")
            .join(Hash::of(b"c").to_string()),
        "",
    )
    .unwrap();
    let cache = Foyer::open(dir.path(), 4, 16).await.unwrap();
    assert_eq!(cache.inventory().unwrap(), vec![(a, 1)]);
}

#[tokio::test]
async fn artifacts_close_flushes_foyer_cache() {
    let dir = tempfile::tempdir().unwrap();
    let s3 = Arc::new(InMemory::new());
    let payload = Bytes::from_static(b"flushed through CacheStorage::close");
    let hash = {
        let cache: Arc<dyn CacheStorage> = Arc::new(Foyer::open(dir.path(), 4, 16).await.unwrap());
        let artifacts = Artifacts::new(
            Arc::new(S3::new(s3.clone(), None)),
            cache,
            StorageHealth::new(&Admin::new()),
        );
        let hash = artifacts.upload(body(payload.clone())).await.unwrap();
        read(&artifacts, &hash).await;
        artifacts.close().await.unwrap();
        hash
    };
    let reopened = Artifacts::new(
        Arc::new(S3::new(Arc::new(InMemory::new()), None)),
        Arc::new(Foyer::open(dir.path(), 4, 16).await.unwrap()),
        StorageHealth::new(&Admin::new()),
    );
    assert_eq!(
        reopened.lookup(&hash).await.unwrap().as_deref(),
        Some(payload.as_ref())
    );
}

/// Opening drops interrupted writes, misnamed files and files whose contents fail SHA-256; the rest stay listed.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test damages the adapter's files
async fn the_filesystem_scan_keeps_only_verified_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let (good, bad) = (Hash::of(b"good"), Hash::of(b"bad"));
    {
        let cache = Filesystem::open(dir.path(), 16).unwrap();
        cache
            .put(&good, body(Bytes::from_static(b"good")))
            .await
            .unwrap();
        cache
            .put(&bad, body(Bytes::from_static(b"bad")))
            .await
            .unwrap();
    }
    let files = dir.path().join("files");
    std::fs::write(files.join(bad.to_string()), b"bAd").unwrap();
    std::fs::write(files.join("not-a-hash"), b"x").unwrap();
    let torn = dir.path().join("tmp").join(Hash::of(b"torn").to_string());
    std::fs::write(&torn, b"to").unwrap();

    let cache = Filesystem::open(dir.path(), 16).unwrap();
    assert_eq!(cache.inventory().unwrap(), vec![(good, 4)]);
    assert!(cache.get(&bad).await.unwrap().is_none());
    let mut left: Vec<_> = std::fs::read_dir(&files)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    left.sort();
    assert_eq!(left, vec![std::ffi::OsString::from(good.to_string())]);
    assert!(!torn.exists(), "interrupted writes are cleared");
}

/// The filesystem cache evicts its oldest-written artifacts to fit `capacity_mb`, in the same order after a restart,
/// and drops an artifact larger than the whole cache.
#[tokio::test]
async fn the_filesystem_cache_evicts_the_oldest_to_fit() {
    const MIB: usize = 1 << 20;
    let dir = tempfile::tempdir().unwrap();
    let artifact = |n: u8| Bytes::from(vec![n; MIB]);
    let hash = |n: u8| Hash::of(&artifact(n));
    {
        let cache = Filesystem::open(dir.path(), 3).unwrap();
        for n in 0..3 {
            cache.put(&hash(n), body(artifact(n))).await.unwrap();
            // Distinct modification times, so the restart recovers the write order.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        cache.put(&hash(3), body(artifact(3))).await.unwrap();
        assert!(
            cache.size(&hash(0)).await.unwrap().is_none(),
            "the oldest went"
        );
        assert_eq!(cache.usage().unwrap(), 3 * MIB as u64);

        let big = Bytes::from(vec![9; 3 * MIB + 1]);
        cache.put(&Hash::of(&big), body(big.clone())).await.unwrap();
        assert!(cache.size(&Hash::of(&big)).await.unwrap().is_none());
        assert_eq!(
            cache.usage().unwrap(),
            3 * MIB as u64,
            "nothing evicted for it"
        );
    }
    // A lowered capacity evicts at once, oldest first.
    let cache = Filesystem::open(dir.path(), 2).unwrap();
    let mut expected = vec![(hash(2), MIB as u64), (hash(3), MIB as u64)];
    expected.sort();
    assert_eq!(cache.inventory().unwrap(), expected);
}

/// A file that cannot be removed stays listed so a later delete retries; one that cannot be read fails the open
/// rather than being taken for damage.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test replaces an artifact file with a directory
async fn filesystem_errors_are_not_swallowed() {
    let dir = tempfile::tempdir().unwrap();
    let hash = Hash::of(b"a");
    let file = dir.path().join("files").join(hash.to_string());
    let cache = Filesystem::open(dir.path(), 16).unwrap();
    cache
        .put(&hash, body(Bytes::from_static(b"a")))
        .await
        .unwrap();
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();

    assert!(matches!(
        cache.get(&hash).await,
        Err(StorageError::IoError(_))
    ));
    assert!(matches!(
        cache.delete(&hash).await,
        Err(StorageError::IoError(_))
    ));
    assert_eq!(cache.inventory().unwrap(), vec![(hash, 1)]);
    drop(cache);
    assert!(matches!(
        Filesystem::open(dir.path(), 16),
        Err(StorageError::IoError(_))
    ));
}

/// Write errors leave inventory and usage matching the surviving destination, even if temporary cleanup fails.
#[cfg(unix)]
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test obstructs writes through the adapter's files and permissions
async fn failed_filesystem_writes_account_for_the_surviving_destination() {
    use std::os::unix::fs::PermissionsExt;

    for existing in [false, true] {
        for after_rename in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let hash = Hash::of(b"artifact");
            let cache = Filesystem::open(dir.path(), 16).unwrap();
            let files = dir.path().join("files");
            let file = files.join(hash.to_string());
            if existing {
                cache
                    .put(&hash, body(Bytes::from_static(b"artifact")))
                    .await
                    .unwrap();
                std::fs::write(&file, b"old").unwrap();
            }
            let tmp = dir.path().join("tmp");
            let permissions = std::fs::metadata(&files).unwrap().permissions();
            if after_rename {
                // Rename needs write/execute permission; opening the directory to sync needs read permission.
                std::fs::set_permissions(&files, std::fs::Permissions::from_mode(0o300)).unwrap();
            } else {
                // Creating the temporary file fails.
                std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o500)).unwrap();
            }

            let result = cache
                .put(&hash, body(Bytes::from_static(b"artifact")))
                .await;
            std::fs::set_permissions(&files, permissions.clone()).unwrap();
            std::fs::set_permissions(&tmp, permissions).unwrap();
            assert!(matches!(result, Err(StorageError::IoError(_))));
            let expected: Option<&[u8]> = if after_rename {
                Some(b"artifact")
            } else if existing {
                Some(b"old")
            } else {
                None
            };
            assert_eq!(
                cache.size(&hash).await.unwrap().is_some(),
                expected.is_some()
            );
            assert_eq!(
                cache.inventory().unwrap(),
                expected
                    .map(|bytes| vec![(hash, bytes.len() as u64)])
                    .unwrap_or_default()
            );
            assert_eq!(
                cache.usage().unwrap(),
                expected.map_or(0, |b| b.len() as u64)
            );
            let actual = match cache.get(&hash).await.unwrap() {
                Some(body) => Some(collect(body).await.unwrap()),
                None => None,
            };
            assert_eq!(actual.as_deref(), expected);
            assert_eq!(
                std::fs::read_dir(&tmp).unwrap().count(),
                0,
                "no write left behind"
            );
            cache.delete(&hash).await.unwrap();
            assert_eq!(cache.inventory().unwrap(), vec![]);
            assert_eq!(cache.usage().unwrap(), 0);
        }
    }
}

/// A replacement that cannot make room leaves the old file listed, so a rebuild that empties the cache finds it (#222).
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test makes an artifact file undeletable
async fn a_replacement_that_cannot_make_room_keeps_the_old_file_listed() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Filesystem::open(dir.path(), 1).unwrap();
    let (stuck, hash) = (Hash::of(b"stuck"), Hash::of(b"artifact"));
    let large = body(Bytes::from(vec![0; 700 << 10]));
    cache.put(&stuck, large).await.unwrap();
    cache
        .put(&hash, body(Bytes::from_static(b"old")))
        .await
        .unwrap();
    let file = dir.path().join("files").join(stuck.to_string());
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();

    let larger = body(Bytes::from(vec![0; 600 << 10]));
    let failed = cache.put(&hash, larger).await;
    assert!(matches!(failed, Err(StorageError::IoError(_))));
    assert!(cache.get(&hash).await.unwrap().is_some(), "still readable");
    assert_eq!(cache.size(&hash).await.unwrap(), Some(3));
    assert_eq!(cache.usage().unwrap(), (700 << 10) + 3);
}

/// A file removed outside the cache reads as a miss and is no longer listed.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test removes an artifact file
async fn a_filesystem_artifact_removed_outside_the_cache_is_forgotten() {
    let dir = tempfile::tempdir().unwrap();
    let hash = Hash::of(b"a");
    let cache = Filesystem::open(dir.path(), 16).unwrap();
    cache
        .put(&hash, body(Bytes::from_static(b"a")))
        .await
        .unwrap();
    std::fs::remove_file(dir.path().join("files").join(hash.to_string())).unwrap();
    assert!(cache.get(&hash).await.unwrap().is_none());
    assert_eq!(cache.inventory().unwrap(), vec![]);
    assert_eq!(cache.usage().unwrap(), 0);
}

/// Foyer checks its own disk blocks, so damage there reads as a miss and the artifact is refetched from S3.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test damages the adapter's files
async fn damage_on_foyers_disk_is_refetched_from_s3() {
    let dir = tempfile::tempdir().unwrap();
    let s3 = Arc::new(InMemory::new());
    let artifact: Vec<u8> = (0..64 << 10).map(|i| (i * 7 % 251) as u8).collect();
    let hash = {
        let cache = Arc::new(Foyer::open(dir.path(), 4, 16).await.unwrap());
        let artifacts = Artifacts::new(
            Arc::new(S3::new(s3.clone(), None)),
            cache.clone(),
            StorageHealth::new(&Admin::new()),
        );
        let hash = artifacts
            .upload(body(artifact.clone().into()))
            .await
            .unwrap();
        read(&artifacts, &hash).await;
        cache.close().await.unwrap();
        hash
    };
    let mut damaged = 0;
    for entry in std::fs::read_dir(dir.path().join("foyer")).unwrap() {
        let path = entry.unwrap().path();
        let mut bytes = std::fs::read(&path).unwrap();
        if let Some(at) = bytes.windows(4096).position(|w| w == &artifact[..4096]) {
            bytes[at + 100] ^= 1;
            std::fs::write(&path, bytes).unwrap();
            damaged += 1;
        }
    }
    assert_eq!(damaged, 1, "the artifact reached Foyer's disk");

    let cache = Arc::new(Foyer::open(dir.path(), 4, 16).await.unwrap());
    let health = StorageHealth::new(&Admin::new());
    let artifacts = Artifacts::new(Arc::new(S3::new(s3, None)), cache.clone(), health.clone());
    assert!(cache.get(&hash).await.unwrap().is_none());
    assert_eq!(
        read(&artifacts, &hash).await.as_deref(),
        Some(&artifact[..])
    );
    assert!(
        cache.size(&hash).await.unwrap().is_some(),
        "refilled from S3"
    );
    // ponytail: Foyer cannot tell damage from eviction, so the health manager never hears of it.
    assert_eq!(health.state(DATASET, LAYER), None);
}

/// Foyer holds whole values, so it drops an artifact over the budget without an error (#96 / B-49); every one it keeps
/// fits its 16 MiB disk block.
#[tokio::test]
async fn foyer_drops_an_artifact_over_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    let big = Bytes::from(vec![7u8; BUDGET as usize + 1]);
    let hash = Hash::of(&big);
    let cache = Foyer::open(dir.path(), 64, 128).await.unwrap();
    cache.put(&hash, body(big)).await.unwrap();
    assert!(cache.get(&hash).await.unwrap().is_none());
    assert!(cache.inventory().unwrap().is_empty());

    // So a chunked fill for it is refused before anything is fetched, rather than fetched and dropped.
    let admin = Admin::new();
    let artifacts = Artifacts::new(
        Arc::new(Memory::default()),
        Arc::new(cache),
        StorageHealth::new(&admin),
    );
    let refused = artifacts.fillable(&hash, BUDGET + 1);
    assert!(
        matches!(refused, Err(StorageError::Unsupported(_))),
        "{refused:?}"
    );
}

/// A record that cannot be removed stays listed so a later cleanup retries; one that cannot be read fails the open
/// rather than being taken for a torn record.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test replaces a record file with a directory
async fn inventory_file_errors_are_not_swallowed() {
    let dir = tempfile::tempdir().unwrap();
    let hash = Hash::of(b"a");
    let record = dir.path().join("inventory").join(hash.to_string());
    let cache = Foyer::open(dir.path(), 4, 16).await.unwrap();
    cache
        .put(&hash, body(Bytes::from_static(b"a")))
        .await
        .unwrap();
    std::fs::remove_file(&record).unwrap();
    std::fs::create_dir(&record).unwrap();

    assert!(matches!(
        cache.delete(&hash).await,
        Err(StorageError::IoError(_))
    ));
    assert_eq!(cache.inventory().unwrap(), vec![(hash, 1)]);
    cache.close().await.unwrap();
    drop(cache);
    // Reading the directory fails even for root, unlike a mode-000 file.
    assert!(matches!(
        Foyer::open(dir.path(), 4, 16).await,
        Err(StorageError::IoError(_))
    ));
}

/// A held-only ask (#91 / B-43) is a miss only when a cache in service holds no verified copy; a failed read or a
/// quarantined cache is an error, where `cached` answered `None` for all three.
#[tokio::test]
async fn lookup_misses_only_when_the_cache_answers() {
    let cache = Arc::new(Damaged::default());
    let health = StorageHealth::new(&Admin::new());
    let artifacts = Artifacts::new(
        Arc::new(S3::new(Arc::new(InMemory::new()), None)),
        cache.clone(),
        health.clone(),
    );
    let hash = artifacts
        .upload(body(Bytes::from_static(b"page")))
        .await
        .unwrap();
    assert!(
        matches!(artifacts.lookup(&hash).await, Ok(None)),
        "not cached"
    );
    read(&artifacts, &hash).await;
    assert_eq!(
        artifacts.lookup(&hash).await.unwrap().as_deref(),
        Some(&b"page"[..])
    );
    cache.damaged.store(true, Ordering::Relaxed);
    assert!(
        matches!(artifacts.lookup(&hash).await, Ok(None)),
        "a damaged copy is evicted: no copy"
    );
    cache.damaged.store(false, Ordering::Relaxed);
    read(&artifacts, &hash).await;
    cache.broken.store(true, Ordering::Relaxed);
    assert!(matches!(
        artifacts.lookup(&hash).await,
        Err(StorageError::IoError(_))
    ));
    assert_eq!(
        artifacts.cached(&hash).await,
        None,
        "where `cached` saw a miss"
    );
    cache.broken.store(false, Ordering::Relaxed);
    read(&artifacts, &hash).await;
    cache.damaged.store(true, Ordering::Relaxed);
    for _ in 0..CONSECUTIVE_FAILURES {
        read(&artifacts, &hash).await;
    }
    assert_eq!(health.state(DATASET, LAYER), Some(State::Unhealthy));
    assert!(matches!(
        artifacts.lookup(&hash).await,
        Err(StorageError::Unavailable(_))
    ));
}

async fn listed(origin: &dyn Origin) -> Vec<Object> {
    let mut objects = Vec::new();
    let mut listing = origin.list();
    while let Some(listed) = listing.next().await {
        objects.push(listed.unwrap().0);
    }
    objects.sort();
    objects
}

/// #92 / B-44: the simulated bucket keeps each upload as a version of the artifact and of its manifest, and deleting one
/// leaves a newer one current; a bucket without versions names none, so nothing is collected from it.
#[tokio::test]
async fn origins_keep_each_upload_and_delete_one_version_alone() {
    let bytes = Bytes::from_static(b"artifact");
    let hash = Hash::of(&bytes);
    let memory = Memory::default();
    for _ in 0..2 {
        Origin::put_bytes(&memory, &hash, bytes.clone())
            .await
            .unwrap();
    }
    assert_eq!(memory.versions(&hash), [2; 2]);
    for object in Object::of(hash) {
        let current = memory.head(&object).await.unwrap().unwrap();
        assert_eq!(current.id.as_deref(), Some("2"));
        memory.delete_version(&object, "1").await.unwrap();
    }
    assert!(Origin::manifest(&memory, &hash).await.unwrap().is_some());
    assert_eq!(
        Origin::get(&memory, &hash).await.unwrap(),
        Some(bytes.clone())
    );
    let [artifact, manifest] = Object::of(hash);
    memory.delete_version(&artifact, "2").await.unwrap();
    assert_eq!(Origin::get(&memory, &hash).await.unwrap(), None);
    assert_eq!(listed(&memory).await, [manifest]);
    let left = Origin::manifest(&memory, &hash).await.unwrap();
    assert_eq!(left, Some(Manifest::of(&bytes)));
    memory.delete_version(&manifest, "2").await.unwrap();
    assert_eq!(listed(&memory).await, []);
    assert_eq!(Origin::manifest(&memory, &hash).await.unwrap(), None);

    let s3 = S3::new(Arc::new(InMemory::new()), None);
    for _ in 0..2 {
        s3.put_bytes(&hash, bytes.clone()).await.unwrap();
    }
    assert_eq!(listed(&s3).await, [artifact, manifest]);
    for object in [artifact, manifest] {
        assert_eq!(s3.head(&object).await.unwrap().unwrap().id, None);
        assert!(matches!(
            s3.delete_version(&object, "1").await,
            Err(StorageError::Unsupported(_))
        ));
    }
}

/// #92 / B-44: a publish of a stored artifact writes its manifest anew too, so a collection that recorded the old
/// version of either object leaves the publish both.
#[tokio::test]
async fn a_racing_publish_writes_its_own_version_of_both_objects() {
    let store = Arc::new(InMemory::new());
    let s3 = S3::new(store.clone(), None);
    let bytes = Bytes::from_static(b"artifact");
    let hash = Hash::of(&bytes);
    let mut tags = Vec::new();
    for _ in 0..2 {
        s3.put_bytes(&hash, bytes.clone()).await.unwrap();
        for object in Object::of(hash) {
            let meta = store.head(&object.path().into()).await.unwrap();
            tags.push(meta.e_tag.unwrap());
        }
    }
    assert_ne!(tags[0], tags[2], "the artifact was not written again");
    assert_ne!(tags[1], tags[3], "the manifest was not written again");
}

/// #96 / B-49: the filesystem cache streams a put in pieces, reads back in chunks no larger than [`CHUNK`], serves a
/// range by its bytes alone, and keeps nothing of a put whose body fails.
#[tokio::test]
async fn the_filesystem_cache_streams_and_reads_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Filesystem::open(dir.path(), 16).unwrap();
    let artifact: Bytes = (0..3 * CHUNK + 1).map(|i| (i % 251) as u8).collect();
    let hash = Hash::of(&artifact);
    let pieces: Vec<_> = artifact
        .chunks(1000)
        .map(|p| Ok(Bytes::copy_from_slice(p)))
        .collect();
    cache
        .put(&hash, Box::pin(tokio_stream::iter(pieces)))
        .await
        .unwrap();
    assert_eq!(
        cache.size(&hash).await.unwrap(),
        Some(artifact.len() as u64)
    );

    let mut body = cache.get(&hash).await.unwrap().unwrap();
    let mut read = Vec::new();
    while let Some(piece) = body.next().await {
        let piece = piece.unwrap();
        assert!(piece.len() as u64 <= CHUNK);
        read.extend_from_slice(&piece);
    }
    assert_eq!(read, artifact);
    let range = cache.get_range(&hash, CHUNK - 2..CHUNK + 2).await.unwrap();
    assert_eq!(
        range.unwrap(),
        artifact.slice((CHUNK - 2) as usize..(CHUNK + 2) as usize)
    );

    let failing = Hash::of(b"failing");
    let pieces = [
        Ok(Bytes::from_static(b"part")),
        Err(StorageError::Corruption(bedrock_lib::cdn::error_context(
            "test",
            &failing,
            "body failed",
        ))),
    ];
    assert!(
        cache
            .put(&failing, Box::pin(tokio_stream::iter(pieces)))
            .await
            .is_err()
    );
    assert!(cache.size(&failing).await.unwrap().is_none());
    #[allow(clippy::disallowed_methods)] // the test inspects the adapter's files
    let left = std::fs::read_dir(dir.path().join("tmp")).unwrap().count();
    assert_eq!(left, 0);
}

/// A put dropped mid-write leaves nothing in `tmp/`, and the manifest of a large artifact, built as it was written,
/// survives a restart, so a holder checks its ranges without S3 (#96 / B-49).
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test lists the adapter's temporary files
async fn a_dropped_filesystem_put_leaves_no_file_and_manifests_survive_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Filesystem::open(dir.path(), 64).unwrap();
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tx.send(Ok(Bytes::from_static(b"one piece"))).await.unwrap();
    let never = Hash::of(b"never");
    let put = cache.put(&never, Box::pin(ReceiverStream::new(rx)));
    let pending = tokio::time::timeout(std::time::Duration::from_millis(50), put).await;
    assert!(pending.is_err(), "the body never ends");
    assert_eq!(
        std::fs::read_dir(dir.path().join("tmp")).unwrap().count(),
        0
    );
    drop(tx);

    let artifact: Bytes = (0..BUDGET + CHUNK + 1).map(|i| (i % 251) as u8).collect();
    let hash = Hash::of(&artifact);
    cache.put(&hash, body(artifact.clone())).await.unwrap();
    assert_eq!(
        cache.manifest(&hash).await.unwrap(),
        Some(Manifest::of(&artifact))
    );
    drop(cache);
    let cache = Filesystem::open(dir.path(), 64).unwrap();
    assert_eq!(
        cache.manifest(&hash).await.unwrap(),
        Some(Manifest::of(&artifact))
    );
}

/// A failed refill keeps the manifest of the copy that survives it.
#[cfg(unix)]
#[tokio::test]
#[allow(clippy::disallowed_methods)] // the test obstructs writes through the adapter's permissions
async fn a_failed_filesystem_refill_keeps_the_manifest() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let cache = Filesystem::open(dir.path(), 64).unwrap();
    let artifact: Bytes = (0..BUDGET + 1).map(|i| (i % 251) as u8).collect();
    let hash = Hash::of(&artifact);
    cache.put(&hash, body(artifact.clone())).await.unwrap();
    let tmp = dir.path().join("tmp");
    let permissions = std::fs::metadata(&tmp).unwrap().permissions();
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o500)).unwrap();
    let refill = cache.put(&hash, body(artifact.clone())).await;
    std::fs::set_permissions(&tmp, permissions).unwrap();
    assert!(refill.is_err());
    assert_eq!(
        cache.manifest(&hash).await.unwrap(),
        Some(Manifest::of(&artifact))
    );
}
