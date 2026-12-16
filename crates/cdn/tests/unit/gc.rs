use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::*;
use crate::artifact_storage::Memory;
use bedrock_lib::placement::Owner;
use bedrock_lib::storage::memory::MemoryEngine;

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

/// A bucket that counts version requests, refuses deletes while `refuse` is set, and runs `on_head` in each head.
#[derive(Default)]
struct Bucket {
    memory: Memory,
    heads: AtomicUsize,
    deletes: AtomicUsize,
    refuse: AtomicBool,
    on_head: Mutex<Option<OnHead>>,
}

#[async_trait::async_trait]
impl Origin for Bucket {
    async fn put(&self, hash: &Hash, bytes: bytes::Bytes) -> StorageResult<()> {
        Origin::put(&self.memory, hash, bytes).await
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<bytes::Bytes>> {
        Origin::get(&self.memory, hash).await
    }
    async fn head(&self, object: &Object) -> StorageResult<Option<bedrock_lib::cdn::Version>> {
        self.heads.fetch_add(1, Ordering::Relaxed);
        if let Some(on_head) = &*self.on_head.lock().unwrap() {
            on_head();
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
        self.memory.list()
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
        Origin::put(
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
    tokio::time::advance(GRACE + BOUND).await;
    // The other owner first: the version is still there, so it keeps its record and deletes nothing.
    pass(&mut b).await;
    assert_eq!(world.versions(&hash), [1; 2]);
    assert_eq!(b.state.lock().unwrap().releases.len(), 2);
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [0; 2]);
    tokio::time::advance(RETRY).await;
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
        tokio::time::advance(GRACE + BOUND).await;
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
    tokio::time::advance(BOUND).await;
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

/// #92 / B-44: a sweep deletes an orphan past its grace, and keeps one that a ref key retained while it asked S3.
/// Younger uploads cost no request.
#[tokio::test(start_paused = true)]
async fn a_sweep_checks_again_after_asking_s3_and_asks_nothing_about_young_uploads() {
    let world = World::new(&["a"]);
    let mut a = world.collector("a");
    let (orphan, raced) = (world.put(b"orphan").await, world.put(b"raced").await);
    a.proven = Proven::with(CDN, NAMESPACE, 5, 5, true);
    a.sweep().await.unwrap();
    assert_eq!(world.bucket.heads.load(Ordering::Relaxed), 0);

    tokio::time::advance(ORPHAN).await;
    a.proven = Proven::with(CDN, NAMESPACE, 5, 5, true);
    let engine = world.engine.clone();
    *world.bucket.on_head.lock().unwrap() =
        Some(Box::new(move || reference(&engine, &raced, true)));
    a.sweep().await.unwrap();
    assert_eq!(world.versions(&orphan), [0; 2]);
    assert_eq!(world.versions(&raced), [1; 2]);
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
    tokio::time::advance(GRACE + BOUND).await;
    for _ in 0..5 {
        pass(&mut a).await;
        tokio::time::advance(PASS).await;
    }
    assert_eq!(world.bucket.deletes.load(Ordering::Relaxed), 2);
    world.bucket.refuse.store(false, Ordering::Relaxed);
    tokio::time::advance(RETRY).await;
    pass(&mut a).await;
    assert_eq!(world.versions(&hash), [0; 2]);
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
        Origin::put(&world.bucket.memory, hash, bytes::Bytes::new())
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
    let defaults = config(default_grace_s(), default_orphan_grace_s());
    assert!(defaults.validate().is_ok());
}
