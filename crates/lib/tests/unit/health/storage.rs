use super::*;
use crate::storage::memory::MemoryEngine;

const ENGINE: &str = "engine";

fn io() -> StorageError {
    StorageError::IoError(ErrorContext {
        engine: "test",
        instance: "a".into(),
        file: None,
        partition: None,
        detail: "read failed".into(),
    })
}

/// A memory engine whose reads fail with an I/O error while `failing` is set.
struct Flaky {
    inner: MemoryEngine,
    failing: AtomicBool,
}

impl StorageEngine for Flaky {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        if self.failing.load(Ordering::Relaxed) {
            return Err(io());
        }
        self.inner.get(key)
    }
    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        self.inner.scan(range)
    }
    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        self.inner.write(batch)
    }
    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.inner.revision(name)
    }
    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
        self.inner.snapshot()
    }
    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
        self.inner.restore(from)
    }
    fn disk_usage(&self) -> StorageResult<u64> {
        self.inner.disk_usage()
    }
    fn health(&self) -> StorageResult<()> {
        self.inner.health()
    }
    fn compact(&self, _range: &KeyRange) -> StorageResult<()> {
        if self.failing.load(Ordering::Relaxed) {
            return Err(io());
        }
        Ok(())
    }
}

#[test]
fn corruption_in_one_dataset_quarantines_only_that_dataset() {
    let admin = Admin::new();
    let health = StorageHealth::new(&admin);
    let raw_a = Arc::new(MemoryEngine::new("a"));
    let a = health.wrap("a", ENGINE, raw_a.clone());
    let b = health.wrap("b", ENGINE, Arc::new(MemoryEngine::new("b")));
    for engine in [&a, &b] {
        engine.put(b"k", b"v").unwrap();
        engine.put(b"other", b"v").unwrap();
    }
    raw_a.corrupt(b"k");

    // Corruption is reported as such, never as a miss, and then the whole instance is refused.
    assert!(matches!(a.get(b"k"), Err(StorageError::Corruption(_))));
    assert!(matches!(a.get(b"other"), Err(StorageError::Unavailable(_))));
    assert!(a.put(b"new", b"v").is_err());
    assert!(a.health().is_err());
    assert_eq!(health.state("a", ENGINE), Some(State::Unhealthy));

    // Dataset b keeps serving.
    assert_eq!(b.get(b"k").unwrap(), Some(b"v".to_vec()));
    b.put(b"new", b"v").unwrap();
    assert_eq!(health.state("b", ENGINE), Some(State::Healthy));
    assert_eq!(health.unhealthy(), BTreeSet::from(["a".to_string()]));

    let metrics = admin.render();
    assert!(metrics.contains(r#"bedrock_storage_health{dataset="a",state="Unhealthy"} 1"#));
    assert!(metrics.contains(r#"bedrock_storage_health{dataset="a",state="Healthy"} 0"#));
    assert!(metrics.contains(r#"bedrock_storage_health{dataset="b",state="Healthy"} 1"#));
    assert!(metrics.contains(r#"bedrock_storage_errors_total{dataset="a",kind="corruption"} 1"#));
}

#[test]
fn corruption_found_while_scanning_quarantines() {
    let health = StorageHealth::new(&Admin::new());
    let raw = Arc::new(MemoryEngine::new("a"));
    let engine = health.wrap("a", ENGINE, raw.clone());
    engine.put(b"k1", b"v").unwrap();
    engine.put(b"k2", b"v").unwrap();
    raw.corrupt(b"k2");
    let snapshot = engine.snapshot().unwrap();
    let entries: Vec<_> = snapshot.scan(&KeyRange::all()).unwrap().collect();
    assert!(entries[0].is_ok());
    assert!(matches!(entries[1], Err(StorageError::Corruption(_))));
    assert_eq!(health.state("a", ENGINE), Some(State::Unhealthy));
    assert!(snapshot.get(b"k1").is_err());
}

#[test]
fn repeated_io_errors_quarantine_and_a_success_resets_the_count() {
    let admin = Admin::new();
    let health = StorageHealth::new(&admin);
    let flaky = Arc::new(Flaky {
        inner: MemoryEngine::new("a"),
        failing: AtomicBool::new(true),
    });
    let engine = health.wrap("a", ENGINE, flaky.clone());
    for _ in 1..CONSECUTIVE_FAILURES {
        assert!(matches!(engine.get(b"k"), Err(StorageError::IoError(_))));
    }
    flaky.failing.store(false, Ordering::Relaxed);
    assert_eq!(engine.get(b"k").unwrap(), None);
    flaky.failing.store(true, Ordering::Relaxed);
    for _ in 1..CONSECUTIVE_FAILURES {
        assert!(engine.get(b"k").is_err());
    }
    assert_eq!(health.state("a", ENGINE), Some(State::Healthy));
    assert!(engine.get(b"k").is_err());
    assert_eq!(health.state("a", ENGINE), Some(State::Unhealthy));

    // Neither a fenced writer nor a missing capability is a storage failure.
    let other = health.wrap("b", ENGINE, Arc::new(MemoryEngine::new("b")));
    for _ in 0..CONSECUTIVE_FAILURES {
        assert!(matches!(
            other.disk_usage(),
            Err(StorageError::Unsupported(_))
        ));
    }
    assert_eq!(health.state("b", ENGINE), Some(State::Healthy));
    assert!(!admin.render().contains(r#"dataset="b",kind="#));
}

#[test]
fn rebuild_tracks_attempts_and_restores_service() {
    let health = StorageHealth::new(&Admin::new());
    let raw = Arc::new(MemoryEngine::new("a"));
    let engine = health.wrap("a", ENGINE, raw.clone());
    // Only an unhealthy source can start rebuilding, and only a rebuilding one recovers.
    assert!(!health.rebuilding("a", ENGINE));
    assert!(!health.recovered("a", ENGINE));
    health.report("a", ENGINE, &io());
    raw.corrupt(b"k");
    assert!(engine.get(b"k").is_err());

    assert!(health.rebuilding("a", ENGINE));
    assert!(
        engine.get(b"k").is_err(),
        "a rebuilding source is not served"
    );
    // A failure during the rebuild sends it back to unhealthy.
    health.report(
        "a",
        ENGINE,
        &StorageError::Corruption(io().context().clone()),
    );
    assert_eq!(health.state("a", ENGINE), Some(State::Unhealthy));
    assert!(health.rebuilding("a", ENGINE));
    raw.delete(b"k").unwrap();
    assert!(health.recovered("a", ENGINE));

    assert_eq!(engine.get(b"k").unwrap(), None);
    assert_eq!(health.state("a", ENGINE), Some(State::Healthy));
    assert!(health.unhealthy().is_empty());
}

#[test]
fn compaction_reaches_the_wrapped_engine() {
    let health = StorageHealth::new(&Admin::new());
    let flaky = Arc::new(Flaky {
        inner: MemoryEngine::new("a"),
        failing: AtomicBool::new(true),
    });
    let engine = health.wrap("a", ENGINE, flaky);
    // The trait's default would succeed without asking the adapter.
    assert_eq!(engine.compact(&KeyRange::all()), Err(io()));
}

/// Found by the simulation (#25 / B-23): a process that crashed mid-rebuild came back healthy and ready, with the damage
/// still on disk and nothing left to find it.
#[test]
fn a_restart_remembers_quarantine_until_a_rebuild_clears_it() {
    let raw = Arc::new(MemoryEngine::new("a"));
    let health = StorageHealth::new(&Admin::new());
    let engine = health.wrap("a", ENGINE, raw.clone());
    engine.put(b"k", b"v").unwrap();
    engine.put(b"other", b"v").unwrap();
    raw.corrupt(b"k");
    assert!(matches!(engine.get(b"k"), Err(StorageError::Corruption(_))));

    let restarted = StorageHealth::new(&Admin::new());
    let engine = restarted.wrap("a", ENGINE, raw.clone());
    assert_eq!(restarted.unhealthy(), BTreeSet::from(["a".to_string()]));
    assert!(matches!(
        engine.get(b"other"),
        Err(StorageError::Unavailable(_))
    ));

    // A rebuild replaces everything, the marker included.
    let empty = MemoryEngine::new("empty");
    raw.restore(&*empty.snapshot().unwrap()).unwrap();
    let rebuilt = StorageHealth::new(&Admin::new());
    let _engine = rebuilt.wrap("a", ENGINE, raw);
    assert!(rebuilt.unhealthy().is_empty());
}

/// Reading the record at startup can be what finds the damage, so its failure must count.
#[test]
fn a_failure_reading_the_quarantine_record_is_reported() {
    use crate::storage::sim::{Access, Fault, SimEngine};

    let faults = Arc::new(|access| (access == Access::Read).then_some(Fault::Corruption));
    let raw = Arc::new(SimEngine::new("a", faults, None, false));
    let health = StorageHealth::new(&Admin::new());
    let _engine = health.wrap("a", ENGINE, raw);
    assert_eq!(health.unhealthy(), BTreeSet::from(["a".to_string()]));
}

/// One corrupt item is evicted and refetched by its caller (B-30): only repeated failures with no verified read between
/// them quarantine the source.
#[test]
fn contained_corruption_quarantines_only_when_repeated() {
    const LAYER: &str = "artifacts";
    let admin = Admin::new();
    let health = StorageHealth::new(&admin);
    let corrupt = StorageError::Corruption(io().context().clone());
    for _ in 0..CONSECUTIVE_FAILURES * 2 {
        health.report_contained("a", LAYER, &corrupt);
        health.verified("a", LAYER);
    }
    assert_eq!(health.state("a", LAYER), Some(State::Healthy));
    let expected = format!(
        r#"bedrock_storage_errors_total{{dataset="a",kind="corruption"}} {}"#,
        u64::from(CONSECUTIVE_FAILURES) * 2
    );
    assert!(admin.render().contains(&expected));

    for _ in 1..CONSECUTIVE_FAILURES {
        health.report_contained("a", LAYER, &corrupt);
    }
    assert!(health.unhealthy().is_empty());
    health.report_contained("a", LAYER, &corrupt);
    assert_eq!(health.state("a", LAYER), Some(State::Unhealthy));
}

const HALF: u64 = 1 << 63;

/// A quarantined source narrowed to the lower half of the hash space (#103 / B-62), with a record on each side.
fn narrowed() -> (
    Arc<MemoryEngine>,
    Arc<StorageHealth>,
    Arc<dyn StorageEngine>,
) {
    let raw = Arc::new(MemoryEngine::new("a"));
    let health = StorageHealth::new(&Admin::new());
    let engine = health.wrap("a", ENGINE, raw.clone());
    engine
        .put(&crate::storage::l2_key(1, "n", b"low"), b"v")
        .unwrap();
    engine
        .put(&crate::storage::l2_key(HALF, "n", b"high"), b"v")
        .unwrap();
    health.report(
        "a",
        ENGINE,
        &StorageError::Corruption(io().context().clone()),
    );
    assert!(health.rebuilding("a", ENGINE));
    list(raw.as_ref(), &[(0, HALF)], true).unwrap();
    assert!(health.narrow("a", ENGINE, vec![(0, HALF)]));
    (raw, health, engine)
}

#[test]
fn a_narrowed_quarantine_refuses_only_its_ranges() {
    let (_raw, health, engine) = narrowed();
    let (low, high) = (
        crate::storage::l2_key(1, "n", b"low"),
        crate::storage::l2_key(HALF, "n", b"high"),
    );
    assert!(matches!(
        engine.get(&low),
        Err(StorageError::Unavailable(_))
    ));
    assert_eq!(engine.get(&high), Ok(Some(b"v".to_vec())));
    assert_eq!(engine.get(b"outside"), Ok(None));
    // A scan or write reaching into a quarantined range is refused whole, never served in part.
    assert!(engine.scan(&KeyRange::all()).is_err());
    assert!(engine.put(&low, b"w").is_err());
    engine.put(&high, b"w").unwrap();
    assert!(
        engine
            .restore(&*MemoryEngine::new("e").snapshot().unwrap())
            .is_err()
    );
    assert_eq!(health.unhealthy(), BTreeSet::from(["a".to_string()]));
    assert_eq!(
        health.damaged(),
        BTreeMap::from([("a".to_string(), vec![(0, HALF)])])
    );
}

#[test]
fn a_failure_while_narrowed_quarantines_the_whole_source() {
    let (_raw, health, engine) = narrowed();
    health.rebuild_failed("a", ENGINE);
    health.report(
        "a",
        ENGINE,
        &StorageError::Corruption(io().context().clone()),
    );
    let high = crate::storage::l2_key(HALF, "n", b"high");
    assert!(matches!(
        engine.get(&high),
        Err(StorageError::Unavailable(_))
    ));
    assert!(health.damaged().is_empty());
    assert!(health.ranges("a", ENGINE).is_empty());
}

#[test]
fn a_restart_refuses_the_ranges_its_record_lists() {
    let (raw, _health, _engine) = narrowed();
    let restarted = StorageHealth::new(&Admin::new());
    let engine = restarted.wrap("a", ENGINE, raw.clone());
    assert!(engine.get(&crate::storage::l2_key(1, "n", b"low")).is_err());
    assert_eq!(
        engine.get(&crate::storage::l2_key(HALF, "n", b"high")),
        Ok(Some(b"v".to_vec()))
    );
    assert_eq!(restarted.ranges("a", ENGINE), vec![(0, HALF)]);

    // A listing that cannot be read as a range means the whole instance.
    let mut bad = WriteBatch::default();
    bad.set_revision(format!("{LISTED}nonsense"), 1);
    raw.write(bad).unwrap();
    let restarted = StorageHealth::new(&Admin::new());
    let engine = restarted.wrap("a", ENGINE, raw.clone());
    assert!(
        engine
            .get(&crate::storage::l2_key(HALF, "n", b"high"))
            .is_err()
    );
    assert!(restarted.ranges("a", ENGINE).is_empty());

    // Released once a rebuild validated the ranges.
    release(raw.as_ref()).unwrap();
    let rebuilt = StorageHealth::new(&Admin::new());
    let _engine = rebuilt.wrap("a", ENGINE, raw);
    assert!(rebuilt.unhealthy().is_empty());
}

#[test]
fn merged_ranges_join_overlaps_and_the_end() {
    assert_eq!(
        merged(vec![(5, 9), (0, 3), (3, 4), (8, 12)]),
        vec![(0, 4), (5, 12)]
    );
    assert_eq!(merged(vec![(5, 0), (7, 9), (1, 2)]), vec![(1, 2), (5, 0)]);
}

/// A memory engine whose quarantine listing reads as corrupt, as a damaged revision does.
struct DamagedListing(MemoryEngine);

struct DamagedListingSnapshot<'a>(Box<dyn Snapshot + 'a>);

impl Snapshot for DamagedListingSnapshot<'_> {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        self.0.scan(range)
    }
    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.0.revision(name)
    }
    fn revisions(&self) -> StorageResult<BTreeMap<String, u64>> {
        self.0.revisions()
    }
    fn revisions_in(&self, _: &[crate::storage::Names]) -> StorageResult<BTreeMap<String, u64>> {
        Err(StorageError::Corruption(ErrorContext {
            engine: "test",
            instance: "a".into(),
            file: None,
            partition: Some(format!("{LISTED}0000000000000000-0000000000000001")),
            detail: "damaged revision".into(),
        }))
    }
}

impl StorageEngine for DamagedListing {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        self.0.scan(range)
    }
    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        self.0.write(batch)
    }
    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.0.revision(name)
    }
    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
        Ok(Box::new(DamagedListingSnapshot(self.0.snapshot()?)))
    }
    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
        self.0.restore(from)
    }
    fn disk_usage(&self) -> StorageResult<u64> {
        self.0.disk_usage()
    }
    fn health(&self) -> StorageResult<()> {
        self.0.health()
    }
    fn compact(&self, _range: &KeyRange) -> StorageResult<()> {
        Ok(())
    }
}

/// VOPR seed 163: a rebuild reading a damaged quarantine listing takes it for the whole instance. Reporting that read
/// quarantined the rebuilding source again, so the restore that replaces the listing was refused on every attempt.
#[test]
fn a_damaged_quarantine_listing_does_not_stop_its_rebuild() {
    let health = StorageHealth::new(&Admin::new());
    let engine = health.wrap_replication(
        "a",
        ENGINE,
        Arc::new(DamagedListing(MemoryEngine::new("a"))),
    );
    health.report(
        "a",
        ENGINE,
        &StorageError::Corruption(ErrorContext {
            engine: "test",
            instance: "a".into(),
            file: None,
            partition: None,
            detail: "damaged record".into(),
        }),
    );
    assert!(health.rebuilding("a", ENGINE));

    assert!(listed(engine.snapshot().unwrap().as_ref()).is_err());
    assert_eq!(health.state("a", ENGINE), Some(State::Rebuilding));
    let empty = MemoryEngine::new("empty");
    engine.restore(&*empty.snapshot().unwrap()).unwrap();
    assert!(health.recovered("a", ENGINE));
}

#[cfg(not(madsim))] // the test needs a second thread
/// An engine where `on_release` runs just before a batch that removes the quarantine record commits.
struct Releasing {
    inner: MemoryEngine,
    on_release: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[cfg(not(madsim))]
impl StorageEngine for Releasing {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        self.inner.scan(range)
    }
    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        if batch.revisions.get(QUARANTINED) == Some(&None)
            && let Some(hook) = self.on_release.lock().unwrap().take()
        {
            hook();
        }
        self.inner.write(batch)
    }
    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.inner.revision(name)
    }
    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
        self.inner.snapshot()
    }
    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
        self.inner.restore(from)
    }
    fn disk_usage(&self) -> StorageResult<u64> {
        self.inner.disk_usage()
    }
    fn health(&self) -> StorageResult<()> {
        self.inner.health()
    }
}

/// #227: damage found while a finished rebuild removed its record had its own record removed too, so a restart before the
/// next rebuild trusted the engine.
#[cfg(not(madsim))]
#[test]
#[allow(clippy::disallowed_methods)] // the race needs a second thread; nothing here is simulated
fn releasing_a_quarantine_keeps_the_record_of_damage_found_meanwhile() {
    let health = StorageHealth::new(&Admin::new());
    let disk = Arc::new(Releasing {
        inner: MemoryEngine::new("a"),
        on_release: Mutex::new(None),
    });
    let engine = health.wrap_replication("a", ENGINE, disk.clone());
    engine.put(b"first", b"v").unwrap();
    engine.put(b"later", b"v").unwrap();
    disk.inner.corrupt(b"first");
    assert!(engine.get(b"first").is_err());
    assert!(health.rebuilding("a", ENGINE));
    engine.put(b"first", b"v").unwrap();
    disk.inner.corrupt(b"later");

    let (done, reader_done) = std::sync::mpsc::channel();
    let reader = engine.clone();
    *disk.on_release.lock().unwrap() = Some(Box::new(move || {
        std::thread::spawn(move || {
            let read = reader.get(b"later");
            done.send(read.is_err()).unwrap();
        });
        // Long enough for the reader to record the damage first, unless the release holds it off.
        std::thread::sleep(std::time::Duration::from_millis(200));
    }));
    let _ = release(engine.as_ref());
    assert!(reader_done.recv().unwrap(), "the damage was found");

    assert!(!health.recovered("a", ENGINE));
    assert_eq!(disk.inner.revision(QUARANTINED), Ok(Some(WHOLE)));
    // Once it is known, the record cannot be removed at all.
    assert!(release(engine.as_ref()).is_err());
    assert_eq!(disk.inner.revision(QUARANTINED), Ok(Some(WHOLE)));
}
