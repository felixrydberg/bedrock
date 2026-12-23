use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;
use crate::artifact_storage::Memory;
use bedrock_lib::placement::Owner;
use bedrock_lib::storage::memory::MemoryEngine;

async fn advance(duration: Duration) {
    #[cfg(not(madsim))]
    tokio::time::advance(duration).await;
    #[cfg(madsim)]
    tokio::time::advance(duration);
}

/// #92 / B-44: a pending release, of the artifact and of its manifest, restored after a restart survives passes made before membership bootstrap, while the
/// directory is still empty, and is dropped only once the directory shows this node no longer owns the range.
#[tokio::test]
async fn a_restored_release_survives_passes_before_bootstrap() {
    let hash = Hash([7; 32]);
    let store = Arc::new(MemoryEngine::new("cdn-gc"));
    for object in Object::of(hash) {
        store.put(&release_key(&object), b"v1").unwrap();
    }
    let directory = Arc::new(Mutex::new(Directory::new()));
    let view = directory.clone();
    let collector = Collector::open(
        Arc::new(MemoryEngine::new("cdn")),
        store,
        Box::new(move || Ok((BTreeMap::new(), view.lock().unwrap().clone()))),
        "a".into(),
        Arc::new(Memory::default()),
        Proven::default(),
        &GcConfig {
            grace_s: 60,
            orphan_grace_s: 600,
        },
    )
    .unwrap();
    let stored = || {
        Object::of(hash).map(|object| {
            collector
                .store
                .get(&release_key(&object))
                .unwrap()
                .is_some()
        })
    };
    let owned = |node: &str| {
        Directory::from([(
            0,
            vec![Owner {
                node: node.into(),
                state: State::Ready,
            }],
        )])
    };

    collector.pass().await.unwrap();
    assert_eq!(stored(), [true; 2], "kept before bootstrap");
    *directory.lock().unwrap() = owned("a");
    collector.pass().await.unwrap();
    assert_eq!(stored(), [true; 2], "kept while this node owns the range");
    *directory.lock().unwrap() = owned("b");
    collector.pass().await.unwrap();
    assert_eq!(stored(), [false; 2], "dropped once the range moved");
}

const GRACE: Duration = Duration::from_secs(60);
const ORPHAN: Duration = Duration::from_secs(600);

type OnHead = Box<dyn Fn() + Send + Sync>;

/// A bucket that counts version requests, refuses deletes while `refuse` is set and heads of `unreadable` objects, runs
/// `on_head` in each head, and lists every object `ahead` older than it is.
#[derive(Default)]
struct Bucket {
    memory: Memory,
    heads: AtomicUsize,
    deletes: AtomicUsize,
    refuse: AtomicBool,
    on_head: Mutex<Option<OnHead>>,
    unreadable: Mutex<BTreeSet<Object>>,
    ahead: Mutex<Duration>,
}

#[async_trait::async_trait]
impl Origin for Bucket {
    async fn put(&self, hash: &Hash, size: u64, body: bedrock_lib::cdn::Body) -> StorageResult<()> {
        Origin::put(&self.memory, hash, size, body).await
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<bytes::Bytes>> {
        Origin::get(&self.memory, hash).await
    }
    async fn head(&self, object: &Object) -> StorageResult<Option<bedrock_lib::cdn::Version>> {
        self.heads.fetch_add(1, Ordering::Relaxed);
        if let Some(on_head) = &*self.on_head.lock().unwrap() {
            on_head();
        }
        if self.unreadable.lock().unwrap().contains(object) {
            let context = bedrock_lib::cdn::error_context("origin", object.hash(), "unreadable");
            return Err(bedrock_lib::storage::StorageError::Unavailable(context));
        }
        self.memory.head(object).await
    }
    async fn delete_version(&self, object: &Object, id: &str) -> StorageResult<()> {
        self.deletes.fetch_add(1, Ordering::Relaxed);
        if self.refuse.load(Ordering::Relaxed) {
            let context = bedrock_lib::cdn::error_context("origin", object.hash(), "refused");
            return Err(bedrock_lib::storage::StorageError::Unavailable(context));
        }
        self.memory.delete_version(object, id).await
    }
    fn list(&self) -> bedrock_lib::cdn::Listing<'_> {
        let ahead = *self.ahead.lock().unwrap();
        Box::pin(
            self.memory
                .list()
                .map(move |listed| listed.map(|(object, age)| (object, age + ahead))),
        )
    }
}

/// One range, its owners in order, and the bucket they share.
struct World {
    engine: Arc<MemoryEngine>,
    owners: Arc<Mutex<Directory>>,
    bucket: Arc<Bucket>,
}

impl World {
    fn new(owners: &[&str]) -> Self {
        let world = World {
            engine: Arc::new(MemoryEngine::new("cdn")),
            owners: Arc::default(),
            bucket: Arc::default(),
        };
        world.own(owners);
        world
    }

    fn own(&self, owners: &[&str]) {
        let owners = owners
            .iter()
            .map(|node| Owner {
                node: (*node).into(),
                state: State::Ready,
            })
            .collect();
        *self.owners.lock().unwrap() = Directory::from([(0, owners)]);
    }

    fn collector(&self, me: &str) -> Collector {
        let owners = self.owners.clone();
        Collector::open(
            self.engine.clone(),
            Arc::new(MemoryEngine::new("cdn-gc")),
            Box::new(move || Ok((BTreeMap::new(), owners.lock().unwrap().clone()))),
            me.into(),
            self.bucket.clone(),
            Proven::default(),
            &GcConfig {
                grace_s: GRACE.as_secs(),
                orphan_grace_s: ORPHAN.as_secs(),
            },
        )
        .unwrap()
    }

    async fn put(&self, content: &'static [u8]) -> Hash {
        let hash = Hash::of(content);
        Origin::put_bytes(
            &self.bucket.memory,
            &hash,
            bytes::Bytes::from_static(content),
        )
        .await
        .unwrap();
        hash
    }

    fn retain(&self, hash: &Hash, retain: bool) {
        reference(&self.engine, hash, retain);
    }

    fn versions(&self, hash: &Hash) -> [usize; 2] {
        self.bucket.memory.versions(hash)
    }
}

fn reference(engine: &MemoryEngine, hash: &Hash, retain: bool) {
    let key = bedrock_lib::cdn::ref_key(hash, "d1").unwrap();
    let at = placement::hash_of(CDN, NAMESPACE, &key);
    let physical = bedrock_lib::storage::l2_key(at, NAMESPACE, &key);
    match retain {
        true => engine.put(&physical, b"").unwrap(),
        false => engine.delete(&physical).unwrap(),
    }
}

/// A pass with the copy proven current now.
async fn pass(collector: &mut Collector) {
    collector.proven = Proven::with(CDN, NAMESPACE, 5, 5, true);
    collector.pass().await.unwrap();
}

/// #92 / B-44: an owner that does not collect the range drops its record once the collector deleted the version, so
/// releases do not pile up in its store.
#[tokio::test(start_paused = true)]
async fn every_owner_forgets_a_release_once_its_version_is_gone() {
    let world = World::new(&["a", "b"]);
    let (mut a, mut b) = (world.collector("a"), world.collector("b"));
    let hash = world.put(b"artifact").await;
    world.retain(&hash, true);
    for collector in [&mut a, &mut b] {
        pass(collector).await;
    }
    world.retain(&hash, false);
    for collector in [&mut a, &mut b] {
        pass(collector).await;
        assert_eq!(collector.state.lock().unwrap().releases.len(), 2);
    }
    advance(GRACE + BOUND).await;
    // The other owner first: the version is still there, so it keeps its record and deletes nothing.
    pass(&mut b).await;
    assert_eq!(world.versions(&hash), [1; 2]);
    assert_eq!(b.state.lock().unwrap().releases.len(), 2);
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [0; 2]);
    advance(RETRY).await;
    pass(&mut b).await;
    for collector in [&a, &b] {
        assert!(collector.state.lock().unwrap().releases.is_empty());
        let mut kept = collector.store.scan(&KeyRange::all()).unwrap();
        assert!(kept.next().is_none(), "a record is left in the store");
    }
}

/// #92 / B-44: a version that a delete uncovers is collected after a grace of its own, not by the orphan sweep.
#[tokio::test(start_paused = true)]
async fn a_republished_artifact_is_collected_version_by_version() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    for _ in 0..3 {
        world.put(b"artifact").await;
    }
    let hash = Hash::of(b"artifact");
    world.retain(&hash, true);
    pass(&mut a).await;
    world.retain(&hash, false);
    pass(&mut a).await;
    for left in [2, 1, 0] {
        advance(GRACE + BOUND).await;
        pass(&mut a).await;
        assert_eq!(world.versions(&hash), [left; 2]);
    }
    assert!(a.state.lock().unwrap().releases.is_empty());
}

/// #92 / B-44: nothing is deleted unless this node's copy of the range is proven current, can be read, names no ref key,
/// and is this node's to collect.
#[tokio::test(start_paused = true)]
async fn a_release_is_deleted_only_while_every_check_passes() {
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::storage::StorageHealth;
    use bedrock_lib::storage::{ErrorContext, StorageError};

    let world = World::new(&["a", "b"]);
    let mut a = world.collector("a");
    let hash = world.put(b"artifact").await;
    let current = || Proven::with(CDN, NAMESPACE, 5, 5, true);
    a.proven = current();
    assert!(a.releasable(&hash));

    for (proven, what) in [
        (Proven::default(), "without a proof"),
        (Proven::with(CDN, NAMESPACE, 5, 4, true), "behind the head"),
        (Proven::with(CDN, NAMESPACE, 5, 5, false), "not validated"),
    ] {
        a.proven = proven;
        assert!(!a.releasable(&hash), "{what}");
    }
    a.proven = current();
    advance(BOUND).await;
    assert!(!a.releasable(&hash), "a proof past its bound");

    a.proven = current();
    world.retain(&hash, true);
    assert!(!a.releasable(&hash), "retained");
    world.retain(&hash, false);
    world.own(&["b", "a"]);
    assert!(!a.releasable(&hash), "another node collects the range");
    world.own(&["b"]);
    assert!(!a.releasable(&hash), "the range moved away");
    world.own(&["a", "b"]);
    assert!(a.releasable(&hash));

    let health = StorageHealth::new(&Admin::new());
    a.engine = health.wrap(CDN, "engine", world.engine.clone());
    assert!(a.releasable(&hash));
    let damage = StorageError::Corruption(ErrorContext {
        engine: "test",
        instance: CDN.into(),
        file: None,
        partition: None,
        detail: "damaged".into(),
    });
    health.report(CDN, "engine", &damage);
    assert!(!a.releasable(&hash), "a quarantined copy");
}

/// #92 / B-44: a check that stalls proves nothing: the range may have been dropped, read as empty, and handed back.
#[tokio::test(start_paused = true)]
async fn a_check_that_stalls_does_not_count() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let hash = world.put(b"artifact").await;
    a.proven = Proven::with(CDN, NAMESPACE, 5, 5, true);
    assert!(a.releasable(&hash));
    let owners = world.owners.clone();
    a.placement = Box::new(move || {
        #[cfg(not(madsim))]
        {
            // One poll moves the paused clock.
            let mut stall = std::pin::pin!(tokio::time::advance(CHECKS));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            let _ = stall.as_mut().poll(&mut context);
        }
        #[cfg(madsim)]
        tokio::time::advance(CHECKS);
        Ok((BTreeMap::new(), owners.lock().unwrap().clone()))
    });
    assert!(!a.releasable(&hash));
}

/// #92 / B-44: a sweep releases an orphan past its grace, which then waits out a release's grace, and keeps one that a ref
/// key retained while it asked S3. Younger uploads cost no request.
#[tokio::test(start_paused = true)]
async fn a_sweep_checks_again_after_asking_s3_and_asks_nothing_about_young_uploads() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let (orphan, raced) = (world.put(b"orphan").await, world.put(b"raced").await);
    a.proven = Proven::with(CDN, NAMESPACE, 5, 5, true);
    a.sweep().await.unwrap();
    assert_eq!(world.bucket.heads.load(Ordering::Relaxed), 0);

    advance(ORPHAN).await;
    a.proven = Proven::with(CDN, NAMESPACE, 5, 5, true);
    let engine = world.engine.clone();
    *world.bucket.on_head.lock().unwrap() =
        Some(Box::new(move || reference(&engine, &raced, true)));
    a.sweep().await.unwrap();
    pass(&mut a).await;
    assert_eq!(world.versions(&orphan), [1; 2], "deleted without a grace");
    advance(GRACE + BOUND).await;
    pass(&mut a).await;
    assert_eq!(world.versions(&orphan), [0; 2]);
    assert_eq!(world.versions(&raced), [1; 2]);
}

/// #92 / B-44: a publish that retains its upload just within [`bedrock_lib::cdn::RETAIN_WITHIN`], and so does not upload
/// again, keeps it, although the sweep sees it past the shortest orphan grace with a proof from before the ref key.
#[tokio::test(start_paused = true)]
async fn a_sweep_keeps_an_upload_retained_after_its_proof() {
    let bound = bedrock_lib::cdn::RETAIN_WITHIN;
    let config = GcConfig {
        grace_s: bound.as_secs() + 1,
        orphan_grace_s: bound.as_secs() + 2,
    };
    config.validate().unwrap();
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    a.grace = Duration::from_secs(config.grace_s);
    a.orphan_grace = Duration::from_secs(config.orphan_grace_s);
    let hash = world.put(b"artifact").await;
    advance(bound - Duration::from_secs(5)).await;
    a.proven = Proven::with(CDN, NAMESPACE, 5, 5, true);
    // The ref key commits at the writer 4 s later, and has not reached this node when it sweeps.
    advance(Duration::from_secs(7)).await;
    a.sweep().await.unwrap();
    a.pass().await.unwrap();
    assert_eq!(world.versions(&hash), [1; 2], "a live upload was deleted");
    world.retain(&hash, true);
    for _ in 0..2 {
        pass(&mut a).await;
        advance(a.grace + BOUND).await;
    }
    assert_eq!(world.versions(&hash), [1; 2]);
}

/// #92 / B-44: S3's clock and this node's may disagree by any amount: an upload that looks old is still given a grace.
#[tokio::test(start_paused = true)]
async fn a_clock_ahead_of_s3_deletes_no_young_upload() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    *world.bucket.ahead.lock().unwrap() = 10 * ORPHAN;
    let hash = world.put(b"artifact").await;
    pass(&mut a).await;
    a.sweep().await.unwrap();
    advance(GRACE + BOUND - PASS).await;
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [1; 2], "deleted within the grace");
}

/// #92 / B-44: ref keys that leave with a range this node hands off are not releases: nothing is asked of S3.
#[tokio::test(start_paused = true)]
async fn a_range_handed_off_is_not_a_release() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let hash = world.put(b"artifact").await;
    world.retain(&hash, true);
    pass(&mut a).await;
    world.own(&["b"]);
    world.retain(&hash, false);
    pass(&mut a).await;
    assert_eq!(world.bucket.heads.load(Ordering::Relaxed), 0);
    assert!(a.state.lock().unwrap().retained.is_empty());
}

/// #92 / B-44: a refused delete is tried again after [`RETRY`], not on every pass.
#[tokio::test(start_paused = true)]
async fn a_refused_delete_backs_off() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let hash = world.put(b"artifact").await;
    world.retain(&hash, true);
    pass(&mut a).await;
    world.retain(&hash, false);
    pass(&mut a).await;
    world.bucket.refuse.store(true, Ordering::Relaxed);
    advance(GRACE + BOUND).await;
    for _ in 0..5 {
        pass(&mut a).await;
        advance(PASS).await;
    }
    assert_eq!(world.bucket.deletes.load(Ordering::Relaxed), 2);
    world.bucket.refuse.store(false, Ordering::Relaxed);
    advance(RETRY).await;
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [0; 2]);
}

/// #92 / B-44: a release S3 cannot answer about is asked about again after [`RETRY`], not on every pass, and does not hold
/// back the artifact's other object.
#[tokio::test(start_paused = true)]
async fn an_unreadable_release_backs_off_alone() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let hash = world.put(b"artifact").await;
    world.retain(&hash, true);
    pass(&mut a).await;
    world.retain(&hash, false);
    let manifest = Object::Manifest(hash);
    world.bucket.unreadable.lock().unwrap().insert(manifest);
    for _ in 0..5 {
        pass(&mut a).await;
        advance(PASS).await;
    }
    assert_eq!(world.bucket.heads.load(Ordering::Relaxed), 2);
    advance(GRACE + BOUND).await;
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [0, 1]);
    world.bucket.unreadable.lock().unwrap().clear();
    advance(RETRY).await;
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [0, 1], "deleted without a grace");
    advance(GRACE + BOUND).await;
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [0; 2]);
    assert!(a.state.lock().unwrap().releases.is_empty());
}

/// #92 / B-44: without a proof, a pass checks at most [`PER_PASS`] of the releases due, and the next one others.
#[tokio::test(start_paused = true)]
async fn releases_without_a_proof_are_checked_a_few_at_a_time() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let due = bedrock_lib::monotonic_now();
    for i in 0..PER_PASS as u32 + 10 {
        let release = Release {
            version: "1".into(),
            due,
        };
        let object = Object::Artifact(Hash::of(&i.to_be_bytes()));
        a.record(&object, Some(release)).unwrap();
    }
    let checks = Arc::new(AtomicUsize::new(0));
    let (owners, counted) = (world.owners.clone(), checks.clone());
    a.placement = Box::new(move || {
        counted.fetch_add(1, Ordering::Relaxed);
        Ok((BTreeMap::new(), owners.lock().unwrap().clone()))
    });
    // Each pass reads the directory once itself.
    for checked in [PER_PASS, 10, 0] {
        a.pass().await.unwrap();
        assert_eq!(checks.swap(0, Ordering::Relaxed), 1 + checked);
    }
}

/// #92 / B-44: a release of many artifacts is spread over passes, and all of it is recorded.
#[tokio::test(start_paused = true)]
async fn a_large_release_is_recorded_over_several_passes() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let hashes: Vec<Hash> = (0..PER_PASS as u32 + 10)
        .map(|i| Hash::of(&i.to_be_bytes()))
        .collect();
    for hash in &hashes {
        Origin::put_bytes(&world.bucket.memory, hash, bytes::Bytes::new())
            .await
            .unwrap();
        world.retain(hash, true);
    }
    pass(&mut a).await;
    for hash in &hashes {
        world.retain(hash, false);
    }
    for recorded in [PER_PASS, hashes.len()] {
        pass(&mut a).await;
        assert_eq!(a.state.lock().unwrap().releases.len(), 2 * recorded);
    }
}

#[test]
fn the_grace_must_exceed_the_publishers_bound() {
    let bound = bedrock_lib::cdn::RETAIN_WITHIN.as_secs();
    let config = |grace_s, orphan_grace_s| GcConfig {
        grace_s,
        orphan_grace_s,
    };
    assert!(config(bound, 10 * bound).validate().is_err());
    assert!(config(bound + 1, bound + 1).validate().is_err());
    assert!(config(bound + 1, bound + 2).validate().is_ok());
    // One the clock cannot hold is refused at startup, not a panic when a release is dated.
    assert!(config(u64::MAX - 1, u64::MAX).validate().is_err());
    let defaults = config(default_grace_s(), default_orphan_grace_s());
    assert!(defaults.validate().is_ok());
}

#[tokio::test]
async fn steady_state_pass_skips_empty_store_write() {
    struct CountingStore {
        inner: MemoryEngine,
        writes: AtomicUsize,
    }
    impl StorageEngine for CountingStore {
        fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            self.inner.get(key)
        }
        fn scan(&self, range: &KeyRange) -> StorageResult<bedrock_lib::storage::Scan<'_>> {
            self.inner.scan(range)
        }
        fn write(&self, batch: WriteBatch) -> StorageResult<()> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            self.inner.write(batch)
        }
        fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
            self.inner.revision(name)
        }
        fn snapshot(&self) -> StorageResult<Box<dyn bedrock_lib::storage::Snapshot + '_>> {
            self.inner.snapshot()
        }
        fn restore(&self, snapshot: &dyn bedrock_lib::storage::Snapshot) -> StorageResult<()> {
            self.inner.restore(snapshot)
        }
        fn disk_usage(&self) -> StorageResult<u64> {
            self.inner.disk_usage()
        }
        fn health(&self) -> StorageResult<()> {
            self.inner.health()
        }
    }

    let engine = Arc::new(MemoryEngine::new("cdn"));
    let hash = Hash([9; 32]);
    let ref_key = format!("ref/{hash}/dep1");
    engine
        .put(
            &bedrock_lib::storage::l2_key(
                placement::content(&hash.0),
                NAMESPACE,
                ref_key.as_bytes(),
            ),
            b"",
        )
        .unwrap();
    let store = Arc::new(CountingStore {
        inner: MemoryEngine::new("cdn-gc"),
        writes: AtomicUsize::new(0),
    });
    let dir = Directory::from([(
        0,
        vec![Owner {
            node: "a".into(),
            state: State::Ready,
        }],
    )]);
    let collector = Collector::open(
        engine,
        store.clone(),
        Box::new(move || Ok((BTreeMap::new(), dir.clone()))),
        "a".into(),
        Arc::new(Memory::default()),
        Proven::default(),
        &GcConfig {
            grace_s: 60,
            orphan_grace_s: 600,
        },
    )
    .unwrap();

    // First pass records the newly retained artifact.
    collector.pass().await.unwrap();
    assert_eq!(store.writes.load(Ordering::Relaxed), 1);
    // Steady-state passes with no changes skip writing an empty batch.
    collector.pass().await.unwrap();
    collector.pass().await.unwrap();
    assert_eq!(store.writes.load(Ordering::Relaxed), 1);
}
