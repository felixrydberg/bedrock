use std::io::{BufRead, BufReader};
use std::process::Stdio;

use tempfile::TempDir;

use super::*;
use crate::storage::contract::{Harness, storage_contract};

#[derive(Default)]
struct Rocks {
    dirs: Vec<TempDir>,
}

impl Harness for Rocks {
    type Engine = RocksDbAdapter;

    fn open(&mut self) -> RocksDbAdapter {
        let dir = tempfile::tempdir().unwrap();
        let engine = RocksDbAdapter::open(dir.path(), "test", &RocksDbOptions::default());
        self.dirs.push(dir);
        engine.unwrap()
    }

    fn corrupt(&mut self, engine: RocksDbAdapter, key: &[u8]) -> RocksDbAdapter {
        corrupt_sst(engine, key)
    }
}

storage_contract!(Rocks::default());

#[test]
#[allow(clippy::disallowed_methods)] // real threads exercise RocksDB's native write/restore race
fn writes_remain_atomic_while_restore_changes_generations() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    let start = std::sync::Barrier::new(2);
    for revision in 1..=4 {
        std::thread::scope(|scope| {
            let mut batch = WriteBatch::default();
            for key in 0u32..262_144 {
                batch.put(key.to_be_bytes(), [42; 64]);
            }
            batch.set_revision("ns", revision);
            let writer = scope.spawn(|| {
                start.wait();
                engine.write(batch)
            });
            start.wait();
            // Let the write start assembling its batch before restore changes generations.
            std::thread::sleep(std::time::Duration::from_millis(10));
            engine.restore(&*empty().snapshot().unwrap()).unwrap();
            writer.join().unwrap().unwrap();
        });
        let has_data = engine.get(&0u32.to_be_bytes()).unwrap().is_some();
        assert_eq!(has_data, engine.revision("ns").unwrap().is_some());
    }
}

/// Flushes `key` into an SST file, then flips bytes in the file's first data block while the DB is closed.
#[allow(clippy::disallowed_methods)] // test fault injection rewrites the instance's files
fn corrupt_sst(engine: RocksDbAdapter, key: &[u8]) -> RocksDbAdapter {
    assert!(engine.get(key).unwrap().is_some());
    engine.db.flush_cf(&engine.data()).unwrap();
    let path = engine.db.path().to_path_buf();
    drop(engine);
    let mut corrupted = 0;
    for entry in std::fs::read_dir(&path).unwrap() {
        let file = entry.unwrap().path();
        if file.extension().is_some_and(|ext| ext == "sst") {
            let mut bytes = std::fs::read(&file).unwrap();
            bytes[..8].iter_mut().for_each(|b| *b ^= 0xFF);
            std::fs::write(&file, bytes).unwrap();
            corrupted += 1;
        }
    }
    assert!(corrupted > 0, "flush wrote no SST file");
    RocksDbAdapter::open(&path, "test", &RocksDbOptions::default()).unwrap()
}

#[test]
fn corruption_names_the_file() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    engine.put(b"k", b"v").unwrap();
    let engine = harness.corrupt(engine, b"k");
    match engine.get(b"k") {
        Err(StorageError::Corruption(context)) => {
            let file = context.file.expect("file in context");
            assert!(file.ends_with(".sst"), "{file}");
        }
        other => panic!("expected Corruption, got {other:?}"),
    }
}

#[test]
fn data_and_revisions_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let options = RocksDbOptions {
        block_cache_mb: Some(8),
        write_buffer_mb: Some(8),
        max_background_jobs: Some(2),
        ..Default::default()
    };
    let engine = RocksDbAdapter::open(dir.path(), "test", &options).unwrap();
    let mut batch = WriteBatch::default();
    batch.put(*b"a", *b"1").set_revision("ns", 4);
    engine.write(batch).unwrap();
    drop(engine);

    let engine = RocksDbAdapter::open(dir.path(), "test", &options).unwrap();
    assert_eq!(engine.get(b"a"), Ok(Some(b"1".to_vec())));
    assert_eq!(engine.revision("ns"), Ok(Some(4)));
    assert!(engine.disk_usage().unwrap() > 0);
    assert_eq!(engine.health(), Ok(()));
}

#[test]
fn compact_reclaims_a_deleted_range() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    // Incompressible values, so the SST files hold about 8 MiB.
    let mut state = 1u64;
    for i in 0..2048u32 {
        let value: Vec<u8> = (0..4096)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                (state >> 56) as u8
            })
            .collect();
        engine
            .put(&[b"r/".as_slice(), &i.to_be_bytes()].concat(), &value)
            .unwrap();
    }
    engine.put(b"s/kept", b"v").unwrap();
    engine.db.flush_cf(&engine.data()).unwrap();
    let full = engine.disk_usage().unwrap();
    engine.delete_range(KeyRange::prefix(*b"r/")).unwrap();
    engine.compact(&KeyRange::prefix(*b"r/")).unwrap();
    let after = engine.disk_usage().unwrap();
    assert!(
        after + 4 * 1024 * 1024 < full,
        "{after} bytes left of {full}"
    );
    assert_eq!(engine.get(b"s/kept"), Ok(Some(b"v".to_vec())));
}

#[test]
fn file_in_message() {
    let message = "Corruption: block checksum mismatch: stored = 1, computed = 2, type = 4  in /d/000009.sst offset 0 size 77";
    assert_eq!(file_in(message).as_deref(), Some("/d/000009.sst"));
    assert_eq!(
        file_in("Corruption: bad record in C:\\d\\MANIFEST-000005:").as_deref(),
        Some("C:\\d\\MANIFEST-000005")
    );
    assert_eq!(file_in("IO error: No space left on device"), None);
}

const CRASH_DIR: &str = "BEDROCK_ROCKSDB_CRASH_DIR";
const ACKED: u64 = 100;

/// Child of `acknowledged_writes_survive_kill`: writes batches forever, printing each acknowledged revision.
#[test]
#[ignore = "run by acknowledged_writes_survive_kill"]
fn crash_writer() {
    let Ok(dir) = std::env::var(CRASH_DIR) else {
        return;
    };
    let engine = RocksDbAdapter::open(Path::new(&dir), "crash", &RocksDbOptions::default());
    let engine = engine.unwrap();
    for revision in 1u64..=u64::MAX {
        let mut batch = WriteBatch::default();
        batch
            .put(format!("ns/{revision}"), revision.to_string())
            .set_revision("ns", revision);
        engine.write(batch).unwrap();
        println!("ack {revision}");
    }
}

#[test]
#[allow(clippy::disallowed_types)] // a real process kill needs a child process
fn acknowledged_writes_survive_kill() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "storage::rocksdb::tests::crash_writer",
            "--ignored",
            "--nocapture",
        ])
        .env(CRASH_DIR, dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut acked = 0;
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        if let Some(revision) = line.unwrap().strip_prefix("ack ") {
            acked = revision.parse().unwrap();
            if acked == ACKED {
                break;
            }
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    assert_eq!(acked, ACKED, "writer exited early");

    let engine = RocksDbAdapter::open(dir.path(), "crash", &RocksDbOptions::default()).unwrap();
    let revision = engine.revision("ns").unwrap().unwrap();
    assert!(revision >= ACKED, "lost acknowledged revision {revision}");
    for r in 1..=revision {
        let value = engine.get(format!("ns/{r}").as_bytes()).unwrap();
        assert_eq!(value, Some(r.to_string().into_bytes()), "revision {r}");
    }
    let next = engine.get(format!("ns/{}", revision + 1).as_bytes());
    assert_eq!(next, Ok(None), "data committed without its revision");
}

fn reopened(engine: RocksDbAdapter) -> RocksDbAdapter {
    let path = engine.db.path().to_path_buf();
    drop(engine);
    RocksDbAdapter::open(&path, "test", &RocksDbOptions::default()).unwrap()
}

fn empty() -> crate::storage::memory::MemoryEngine {
    crate::storage::memory::MemoryEngine::new("empty")
}

const FIRST: &[u8] = b"k00000000";
const LAST: &[u8] = b"k00039999";

/// An engine with one table file large enough to have several blocks, with a block in the middle damaged.
#[allow(clippy::disallowed_methods)] // test fault injection rewrites the instance's files
fn damaged(harness: &mut Rocks) -> RocksDbAdapter {
    let engine = harness.open();
    for chunk in 0..40 {
        let mut batch = WriteBatch::default();
        for i in chunk * 1_000..(chunk + 1) * 1_000 {
            batch.put(format!("k{i:08}").into_bytes(), [b'v'; 200].to_vec());
        }
        engine.write(batch).unwrap();
    }
    engine.db.flush_cf(&engine.data()).unwrap();
    let path = engine.db.path().to_path_buf();
    drop(engine);
    let file = std::fs::read_dir(&path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|file| file.extension().is_some_and(|ext| ext == "sst"))
        .unwrap();
    let mut bytes = std::fs::read(&file).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle..middle + 64]
        .iter_mut()
        .for_each(|b| *b ^= 0xFF);
    std::fs::write(&file, bytes).unwrap();
    RocksDbAdapter::open(&path, "test", &RocksDbOptions::default()).unwrap()
}

/// Writes across the whole key space and compacts it, which rewrites any table file left there.
fn compact_over(engine: &RocksDbAdapter) -> StorageResult<()> {
    engine.put(FIRST, b"newer")?;
    engine.put(LAST, b"newer")?;
    engine.db.flush_cf(&engine.data()).unwrap();
    engine.compact(&KeyRange::new(*b"a", *b"z"))
}

/// A range delete would leave the damaged file, and scans would pass until compaction read it and stopped all writes.
#[test]
fn a_restore_removes_a_damaged_file() {
    let mut harness = Rocks::default();
    let engine = damaged(&mut harness);

    engine.restore(&*empty().snapshot().unwrap()).unwrap();

    compact_over(&engine).unwrap();
    engine.put(b"later", b"1").unwrap();
    assert_eq!(engine.get(FIRST), Ok(Some(b"newer".to_vec())));
}

/// Found by the crash tests (#25 / B-23 Layer 3): a compaction that read the damaged block stopped every write, and its
/// error kept `health` failing, so the rebuild could neither refill the instance nor pass validation until a restart.
#[test]
fn a_rebuild_after_a_failed_compaction_needs_no_reopen() {
    let mut harness = Rocks::default();
    let engine = damaged(&mut harness);
    assert!(matches!(
        compact_over(&engine),
        Err(StorageError::Unavailable(_))
    ));
    assert!(engine.health().is_err());

    let source = harness.open();
    source.put(b"fresh", b"1").unwrap();
    engine.restore(&*source.snapshot().unwrap()).unwrap();
    engine.put(b"later", b"1").unwrap();

    compact_over(&engine).unwrap();
    engine.health().unwrap();
    assert_eq!(engine.get(b"fresh"), Ok(Some(b"1".to_vec())));
    assert_eq!(engine.get(b"k00020000"), Ok(None));
}

/// Review of #227: a wipe commits its records with a synced write, and a rebuild often follows such a background error.
#[test]
fn a_wipe_after_a_failed_compaction_keeps_its_records_and_needs_no_reopen() {
    let mut harness = Rocks::default();
    let engine = damaged(&mut harness);
    assert!(compact_over(&engine).is_err());
    let image = empty();
    crate::health::storage::emptied(&image).unwrap();

    engine.restore(&*image.snapshot().unwrap()).unwrap();

    engine.health().unwrap();
    compact_over(&engine).unwrap();
    let engine = reopened(engine);
    assert_eq!(engine.get(FIRST), Ok(Some(b"newer".to_vec())));
    assert_eq!(engine.get(b"k00020000"), Ok(None));
    assert_eq!(
        engine.snapshot().unwrap().revisions().unwrap(),
        image.snapshot().unwrap().revisions().unwrap()
    );
}

#[test]
fn a_restore_lasts_through_a_reopen() {
    let mut harness = Rocks::default();
    let source = harness.open();
    source.put(b"new", b"1").unwrap();
    let engine = harness.open();
    engine.put(b"old", b"1").unwrap();

    for _ in 0..2 {
        engine.restore(&*source.snapshot().unwrap()).unwrap();
    }
    let engine = reopened(engine);

    assert_eq!(engine.get(b"old"), Ok(None));
    assert_eq!(engine.get(b"new"), Ok(Some(b"1".to_vec())));
}

/// Makes RocksDB fail to write every `OPTIONS` file but the next `allowed`, as on a full disk (#265): it writes one after
/// every change to the column families, which that failure does not undo. Dropping the directories frees the space.
#[allow(clippy::disallowed_methods)] // test fault injection adds directories to the instance's files
fn block_options(engine: &RocksDbAdapter, allowed: u64) -> Vec<TempDir> {
    let path = engine.db.path();
    let last = std::fs::read_dir(path)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            let digits: String = name.chars().filter(char::is_ascii_digit).collect();
            digits.parse::<u64>().ok()
        })
        .max()
        .unwrap();
    (last + 1 + allowed..last + 40)
        .map(|n| {
            tempfile::Builder::new()
                .prefix(&format!("OPTIONS-{n:06}.dbtmp"))
                .rand_bytes(0)
                .tempdir_in(path)
                .unwrap()
        })
        .collect()
}

#[test]
fn a_restore_that_fails_on_a_full_disk_can_be_retried() {
    let mut harness = Rocks::default();
    let source = harness.open();
    source.put(b"new", b"1").unwrap();
    let mut failures = 0;
    for allowed in 0..6 {
        let engine = harness.open();
        engine.put(b"old", b"1").unwrap();

        let blocked = block_options(&engine, allowed);
        for _ in 0..3 {
            let restored = engine.restore(&*source.snapshot().unwrap());
            failures += u32::from(restored.is_err());
            let holds = |key: &[u8]| engine.get(key).unwrap().is_some();
            assert_ne!(holds(b"old"), holds(b"new"), "{allowed}: {restored:?}");
            assert!(restored.is_err() || holds(b"new"));
        }
        drop(blocked);

        engine.restore(&*source.snapshot().unwrap()).unwrap();
        engine.put(b"later", b"1").unwrap();
        let engine = reopened(engine);
        assert_eq!(engine.get(b"old"), Ok(None));
        assert_eq!(engine.get(b"new"), Ok(Some(b"1".to_vec())));
        assert_eq!(engine.get(b"later"), Ok(Some(b"1".to_vec())));
    }
    assert!(failures > 0, "nothing failed");
}

/// A write that failed on a full disk leaves a torn record in the log. Opening reads the log only up to there, so a restore
/// that kept using it lost its own records and every later write at the next restart (#265).
#[test]
fn a_restore_leaves_a_torn_log_behind() {
    let marked = empty();
    crate::health::storage::emptied(&marked).unwrap();
    // The Gateway replaces an unreadable `auth/keys` copy with an image that holds nothing at all.
    for image in [marked, empty()] {
        leaves_a_torn_log_behind(&image);
    }
}

// Test fault injection damages the log and copies the files as a crash leaves them.
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
fn leaves_a_torn_log_behind(image: &crate::storage::memory::MemoryEngine) {
    let mut harness = Rocks::default();
    let engine = harness.open();
    engine.put(b"old", b"1").unwrap();
    engine.put(b"torn", b"1").unwrap();
    let files = || {
        std::fs::read_dir(engine.db.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
    };
    let log = files().find(|f| f.extension().is_some_and(|e| e == "log"));
    let log = std::fs::OpenOptions::new()
        .write(true)
        .open(log.unwrap())
        .unwrap();
    let end = log.metadata().unwrap().len();
    std::os::unix::fs::FileExt::write_all_at(&log, &[0xFF; 4], end - 4).unwrap();

    let crash = || {
        let crashed = tempfile::tempdir().unwrap();
        for file in files() {
            std::fs::copy(&file, crashed.path().join(file.file_name().unwrap())).unwrap();
        }
        crashed
    };
    engine.restore(&*image.snapshot().unwrap()).unwrap();
    let restored = crash();
    engine.put(b"later", b"1").unwrap();
    let written = crash();

    let open = |dir: &TempDir| {
        RocksDbAdapter::open(dir.path(), "crashed", &RocksDbOptions::default()).unwrap()
    };
    for (engine, later) in [
        (open(&written), Some(b"1".to_vec())),
        (reopened(engine), Some(b"1".to_vec())),
        (open(&restored), None),
    ] {
        assert_eq!(engine.get(b"old"), Ok(None));
        assert_eq!(engine.get(b"later"), Ok(later));
        assert_eq!(
            engine.snapshot().unwrap().revisions().unwrap(),
            image.snapshot().unwrap().revisions().unwrap()
        );
    }
}

/// A disk that took only part of a log record and is full until this is dropped: `/dev/full` stands in for the log's file.
struct FullDisk {
    fd: c_int,
    log: std::os::fd::OwnedFd,
}

unsafe extern "C" {
    fn dup2(from: c_int, to: c_int) -> c_int;
}

impl FullDisk {
    #[allow(clippy::disallowed_methods, clippy::disallowed_types)] // test fault injection swaps an open file
    fn new(engine: &RocksDbAdapter) -> Self {
        use std::io::Write;
        use std::os::fd::{AsRawFd, BorrowedFd};
        let files = |dir: &Path| -> Vec<_> {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect()
        };
        let log = files(engine.db.path())
            .into_iter()
            .filter(|f| f.extension().is_some_and(|e| e == "log"))
            .max()
            .unwrap();
        let fd: c_int = files(Path::new("/proc/self/fd"))
            .into_iter()
            .find(|fd| std::fs::read_link(fd).is_ok_and(|to| to == log))
            .and_then(|fd| fd.file_name()?.to_str()?.parse().ok())
            .expect("RocksDB holds its log open");
        // SAFETY: the engine keeps the descriptor open.
        let log = unsafe { BorrowedFd::borrow_raw(fd) }
            .try_clone_to_owned()
            .unwrap();
        std::fs::File::from(log.try_clone().unwrap())
            .write_all(&[0xFF; 5])
            .unwrap();
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        // SAFETY: both descriptors are open.
        assert_eq!(unsafe { dup2(full.as_raw_fd(), fd) }, fd);
        FullDisk { fd, log }
    }
}

impl Drop for FullDisk {
    fn drop(&mut self) {
        // SAFETY: the engine still holds `fd`: it takes no writes and starts no new log while the disk is full.
        unsafe { dup2(std::os::fd::AsRawFd::as_raw_fd(&self.log), self.fd) };
    }
}

/// Keeps RocksDB from creating table files in `dir` until dropped: it cannot create one where a directory is.
struct BlockedTables(Vec<std::path::PathBuf>);

impl BlockedTables {
    #[allow(clippy::disallowed_methods)] // test fault injection in the instance's directory
    fn new(dir: &Path) -> Self {
        let files = (1..200).map(|n| dir.join(format!("{n:06}.sst")));
        BlockedTables(
            files
                .filter(|file| std::fs::create_dir(file).is_ok())
                .collect(),
        )
    }
}

impl Drop for BlockedTables {
    #[allow(clippy::disallowed_methods)] // as above
    fn drop(&mut self) {
        for dir in &self.0 {
            // Opening may have removed it as a file it does not know.
            let _ = std::fs::remove_dir(dir);
        }
    }
}

/// A copy of the engine's files, as a crash leaves them.
#[allow(clippy::disallowed_methods)] // copies the instance's files
fn crash_copy(engine: &RocksDbAdapter) -> TempDir {
    let crashed = tempfile::tempdir().unwrap();
    for file in std::fs::read_dir(engine.db.path()).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), crashed.path().join(file.file_name())).unwrap();
    }
    crashed
}

fn after_a_crash(engine: &RocksDbAdapter) -> (TempDir, RocksDbAdapter) {
    let crashed = crash_copy(engine);
    let opened =
        RocksDbAdapter::open(crashed.path(), "crashed", &RocksDbOptions::default()).unwrap();
    (crashed, opened)
}

fn put(engine: &dyn StorageEngine, key: &[u8]) -> StorageResult<()> {
    let mut batch = WriteBatch::default();
    batch.put(key, *b"1").set_revision("written", 1);
    engine.write(batch)
}

/// RocksDB keeps using a log that a failed write tore, and opening stops reading at the tear, so later writes would be
/// acknowledged and lost (#270).
#[test]
fn a_failed_write_refuses_later_ones_until_a_restart() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    put(&engine, b"old").unwrap();
    let full = FullDisk::new(&engine);
    let failed = put(&engine, b"torn");
    assert!(
        matches!(failed, Err(StorageError::IoError(_))),
        "{failed:?}"
    );
    let refused = |result: StorageResult<()>| {
        assert!(
            matches!(result, Err(StorageError::Unavailable(_))),
            "{result:?}"
        );
    };
    refused(put(&engine, b"refused"));
    drop(full);

    for _ in 0..3 {
        refused(put(&engine, b"refused"));
    }
    refused(engine.discard(&KeyRange::all()));
    refused(engine.verify());
    refused(engine.health());
    assert_eq!(engine.get(b"old"), Ok(Some(b"1".to_vec())));

    let (_files, crashed) = after_a_crash(&engine);
    for engine in [crashed, reopened(engine)] {
        engine.health().unwrap();
        put(&engine, b"later").unwrap();
        let (_files, engine) = after_a_crash(&engine);
        for (key, there) in [
            ("old", true),
            ("later", true),
            ("torn", false),
            ("refused", false),
        ] {
            assert_eq!(
                engine.get(key.as_bytes()).unwrap().is_some(),
                there,
                "{key}"
            );
        }
        assert_eq!(engine.revision("written"), Ok(Some(1)));
    }
}

/// Threads share one log record group, so they fail together, and none is acknowledged.
#[test]
#[allow(clippy::disallowed_methods)] // concurrent writers need real threads
fn writes_that_fail_together_are_all_refused() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    put(&engine, b"old").unwrap();
    let full = FullDisk::new(&engine);
    let start = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                start.wait();
                put(&engine, b"torn").unwrap_err();
            });
        }
    });
    drop(full);
    put(&engine, b"torn").unwrap_err();
    let (_files, engine) = after_a_crash(&engine);
    assert_eq!(engine.get(b"old"), Ok(Some(b"1".to_vec())));
    assert_eq!(engine.get(b"torn"), Ok(None));
}

/// A restore writes to new column families and a new log. While RocksDB cannot write table files it fails instead of
/// waiting, as RocksDB's own wait for a flush would.
#[test]
#[allow(clippy::disallowed_methods)] // bounds a real wait
fn a_restore_makes_a_failed_store_writable_again() {
    let mut harness = Rocks::default();
    let image = harness.open();
    put(&image, b"restored").unwrap();
    let engine = harness.open();
    put(&engine, b"old").unwrap();
    let full = FullDisk::new(&engine);
    put(&engine, b"torn").unwrap_err();
    engine.restore(&*image.snapshot().unwrap()).unwrap_err();
    drop(full);

    let started = std::time::Instant::now();
    let blocked = BlockedTables::new(engine.db.path());
    for _ in 0..5 {
        let failed = engine.restore(&*image.snapshot().unwrap());
        assert!(
            matches!(failed, Err(StorageError::Unavailable(_))),
            "{failed:?}"
        );
        put(&engine, b"refused").unwrap_err();
        assert_eq!(engine.get(b"old"), Ok(Some(b"1".to_vec())));
    }
    assert!(
        started.elapsed().as_secs() < 30,
        "a failed restore took too long"
    );
    drop(blocked);

    engine.restore(&*image.snapshot().unwrap()).unwrap();
    engine.health().unwrap();
    put(&engine, b"later").unwrap();
    engine.verify().unwrap(); // the torn log is still there, but holds nothing current
    let (_files, engine) = after_a_crash(&engine);
    for (key, there) in [
        ("restored", true),
        ("later", true),
        ("old", false),
        ("refused", false),
    ] {
        assert_eq!(
            engine.get(key.as_bytes()).unwrap().is_some(),
            there,
            "{key}"
        );
    }
}

/// RocksDB never retries a failed flush by itself, so once its memtables are full a write would wait for one forever, and
/// keep a restore out. The log still takes writes here: only table files cannot be written.
#[test]
#[allow(clippy::disallowed_methods)] // bounds a real wait
fn a_write_is_refused_instead_of_waiting_for_a_failed_flush() {
    let mut harness = Rocks::default();
    let image = harness.open();
    put(&image, b"restored").unwrap();
    let engine = Arc::new(harness.open());
    let blocked = BlockedTables::new(engine.db.path());
    let (sender, receiver) = std::sync::mpsc::channel();
    let writer = engine.clone();
    std::thread::spawn(move || {
        let refused = (0..400u32).find_map(|n| {
            let mut batch = WriteBatch::default();
            batch.put(n.to_be_bytes(), vec![7; 1 << 20]);
            writer.write(batch).err().map(|error| (n, error))
        });
        drop(writer);
        sender.send(refused).unwrap();
    });
    let (acknowledged, error) = receiver
        .recv_timeout(std::time::Duration::from_secs(120))
        .expect("a write hangs")
        .expect("memtables grew without bound");
    assert!(matches!(error, StorageError::Unavailable(_)), "{error}");
    engine.health().unwrap_err();
    drop(blocked);

    let (_files, crashed) = after_a_crash(&engine);
    for n in 0..acknowledged {
        assert!(crashed.get(&n.to_be_bytes()).unwrap().is_some(), "{n}");
    }
    engine.restore(&*image.snapshot().unwrap()).unwrap();
    engine.health().unwrap();
    put(engine.as_ref(), b"later").unwrap();
    assert_eq!(engine.get(b"restored"), Ok(Some(b"1".to_vec())));
}

/// Keeps this process's one flush thread busy until dropped, which is what a very slow disk looks like to a store: its
/// flushes neither finish nor fail. The thread hangs opening a pipe that nothing reads.
struct SlowFlushes {
    pipes: Vec<std::path::PathBuf>,
    _engine: RocksDbAdapter,
    _dir: TempDir,
}

impl SlowFlushes {
    #[allow(clippy::disallowed_methods, clippy::disallowed_types)] // test fault injection in its own instance's directory
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = RocksDbAdapter::open(dir.path(), "slow", &RocksDbOptions::default()).unwrap();
        let pipes: Vec<_> = (1..50)
            .map(|n| dir.path().join(format!("{n:06}.sst")))
            .filter(|pipe| !pipe.exists())
            .collect();
        let made = std::process::Command::new("mkfifo").args(&pipes).status();
        assert!(made.unwrap().success());
        put(&engine, b"key").unwrap();
        let mut options = FlushOptions::default();
        options.set_wait(false);
        engine.db.flush_cf_opt(&engine.data(), &options).unwrap();
        SlowFlushes {
            pipes,
            _engine: engine,
            _dir: dir,
        }
    }
}

impl Drop for SlowFlushes {
    #[allow(clippy::disallowed_methods, clippy::disallowed_types)] // as above
    fn drop(&mut self) {
        // Opening both ends never blocks, and lets the flush go on. It then fails, but only in this instance.
        let open = |pipe: &std::path::PathBuf| {
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(pipe)
        };
        let ends: Vec<_> = self
            .pipes
            .iter()
            .filter_map(|pipe| open(pipe).ok())
            .collect();
        // The flush thread may still be busy elsewhere, and must not find the pipes closed when it gets here.
        for _ in 0..600 {
            if self._engine.background_errors().unwrap_or(1) > 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        drop(ends);
    }
}

/// Waiting for slow flushes bounds the memtables as RocksDB's own stop did, refuses nothing, and lets a restore start.
#[test]
#[allow(clippy::disallowed_methods)] // concurrent writers and a real wait
fn writes_wait_for_slow_flushes() {
    const WRITERS: u32 = 4;
    const EACH: u32 = 100;
    let mut harness = Rocks::default();
    let engine = harness.open();
    let slow = SlowFlushes::new();
    let done = AtomicU64::new(0);
    let sleep = |ms| std::thread::sleep(std::time::Duration::from_millis(ms));
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (engine, done) = (&engine, &done);
            scope.spawn(move || {
                for n in 0..EACH {
                    let mut batch = WriteBatch::default();
                    batch.put((writer * EACH + n).to_be_bytes(), vec![7; 1 << 20]);
                    engine.write(batch).unwrap();
                    done.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        let waiting = (0..600).any(|_| {
            sleep(100);
            engine.unflushed(&engine.data()).unwrap() == 2
        });
        sleep(1000);
        let before = done.load(Ordering::Relaxed);
        sleep(1000);
        let after = done.load(Ordering::Relaxed);
        let memtables = engine
            .db
            .property_int_value_cf(&engine.data(), properties::SIZE_ALL_MEM_TABLES);
        let healthy = engine.health();
        let unlocked = (0..1000).any(|_| {
            sleep(1);
            engine.generation.try_write().is_ok()
        });
        // Before the checks: a failed one would leave the writers waiting.
        drop(slow);
        assert!(waiting, "no write had to wait");
        assert_eq!(before, after);
        assert!(after < u64::from(WRITERS * EACH));
        // Three memtables of 64 MiB is RocksDB's limit. Each writer can go over it by one write.
        let memtables = memtables.unwrap().unwrap();
        assert!(memtables <= (3 * 64 + 8) << 20, "{memtables}");
        healthy.unwrap();
        assert!(unlocked, "a waiting write keeps a restore out");
    });
    engine.health().unwrap();
    for n in 0..WRITERS * EACH {
        assert!(engine.get(&n.to_be_bytes()).unwrap().is_some(), "{n}");
    }
}

/// RocksDB stops for good when it cannot start a new log, and does not count that as a background error.
#[test]
#[allow(clippy::disallowed_methods)] // bounds a real wait, and injects a fault in the instance's directory
fn a_waiting_write_notices_that_rocksdb_stopped() {
    let mut harness = Rocks::default();
    let engine = Arc::new(harness.open());
    let slow = SlowFlushes::new();
    let (sender, receiver) = std::sync::mpsc::channel();
    let writer = engine.clone();
    std::thread::spawn(move || {
        let refused = (0..400u32).find_map(|n| {
            let mut batch = WriteBatch::default();
            batch.put(n.to_be_bytes(), vec![7; 1 << 20]);
            writer.write(batch).err()
        });
        drop(writer);
        sender.send(refused).unwrap();
    });
    let waiting = (0..600).any(|_| {
        std::thread::sleep(std::time::Duration::from_millis(100));
        engine.unflushed(&engine.data()).unwrap() == 2
    });
    for n in 1..200 {
        // Fails for the log in use.
        let _ = std::fs::create_dir(engine.db.path().join(format!("{n:06}.log")));
    }
    let mut options = FlushOptions::default();
    options.set_wait(false);
    let stopped = engine.db.flush_cf_opt(&engine.data(), &options);
    let counted = engine.background_errors();
    let refused = receiver.recv_timeout(std::time::Duration::from_secs(30));
    drop(slow);
    assert!(waiting, "no write had to wait");
    stopped.unwrap_err();
    assert_eq!(counted, Ok(0));
    refused
        .expect("a write hangs")
        .expect("no write was refused");
    engine.health().unwrap_err();
}

/// Verifying flushes nothing, so it ends while table files cannot be written, and the rebuild goes on once they can.
#[tokio::test]
#[allow(clippy::disallowed_methods)] // concurrent writes, and bounds a real wait
async fn verifying_does_not_wait_for_table_files() {
    use crate::health::storage::{self, State, StorageHealth};
    use crate::reconciliation::Reconcile;
    use crate::reconciliation::rebuild::{Rebuild, Reinitialise, Restore};
    use std::collections::BTreeMap;
    let mut harness = Rocks::default();
    let engine = Arc::new(harness.open());
    put(engine.as_ref(), b"first").unwrap();
    // Starts a new log, and leaves the record above in the old one.
    engine.db.flush_cf(&engine.handle(REVISIONS)).unwrap();
    std::thread::scope(|scope| {
        let writes = scope.spawn(|| {
            for n in 0..200u32 {
                put(engine.as_ref(), &n.to_be_bytes()).unwrap();
            }
        });
        while !writes.is_finished() {
            engine.verify().unwrap();
        }
    });

    let blocked = BlockedTables::new(engine.db.path());
    let verified = engine.clone();
    ends(move || verified.verify()).unwrap();
    engine.health().unwrap();

    storage::emptied(engine.as_ref()).unwrap();
    let health = StorageHealth::new(&crate::admin::Admin::new());
    let replica = health.wrap_replication("a", "engine", engine.clone());
    let source = ("a".to_owned(), "engine");
    let restore: Arc<dyn Restore> = Arc::new(Reinitialise::new(replica, None));
    let rebuild = Rebuild::new(health.clone(), BTreeMap::from([(source.clone(), restore)]));
    rebuild.repair(&source, &()).await.unwrap_err();
    drop(blocked);
    rebuild.repair(&source, &()).await.unwrap();
    assert_eq!(health.state("a", "engine"), Some(State::Healthy));
}

/// Runs `call` on another thread, and fails if it does not end.
#[allow(clippy::disallowed_methods)] // bounds a real wait
fn ends<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || sender.send(call()));
    receiver
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("hangs")
}

/// RocksDB flushes what a compaction needs from the memtables, and would wait for that without end.
#[test]
fn a_compaction_that_cannot_write_table_files_fails() {
    let mut harness = Rocks::default();
    let engine = Arc::new(harness.open());
    put(engine.as_ref(), b"a").unwrap();
    let blocked = BlockedTables::new(engine.db.path());
    let compacted = engine.clone();
    let failed = ends(move || compacted.compact(&KeyRange::all()));
    assert!(
        matches!(failed, Err(StorageError::Unavailable(_))),
        "{failed:?}"
    );
    drop(blocked);
    engine
        .flush(DATA, engine.background_errors().unwrap())
        .unwrap();
    assert_eq!(engine.get(b"a"), Ok(Some(b"1".to_vec())));
}

/// With many files in level 0, RocksDB starts a flush only after a compaction, which here fails each time.
#[test]
fn a_compaction_behind_failing_ones_fails() {
    let mut harness = Rocks::default();
    let engine = Arc::new(damaged(&mut harness));
    let full = (0..200).any(|_| {
        let files = engine
            .db
            .property_value_cf(&engine.data(), "rocksdb.num-files-at-level0")
            .unwrap()
            .unwrap();
        if files.parse::<u32>().unwrap() >= 19 {
            return true;
        }
        engine.put(FIRST, b"newer").unwrap();
        engine.put(LAST, b"newer").unwrap();
        engine.db.flush_cf(&engine.data()).unwrap();
        false
    });
    assert!(full, "compactions keep level 0 small");
    let compacted = engine.clone();
    ends(move || compacted.compact(&KeyRange::all())).unwrap_err();
}

/// A compaction that waits for a slow flush lets a restore start, and ends when that restore drops the data.
#[test]
#[allow(clippy::disallowed_methods)] // a real wait
fn a_waiting_compaction_does_not_hold_up_a_restore() {
    let mut harness = Rocks::default();
    let engine = Arc::new(harness.open());
    put(engine.as_ref(), b"a").unwrap();
    let slow = SlowFlushes::new();
    let compacted = engine.clone();
    let compaction = std::thread::spawn(move || compacted.compact(&KeyRange::all()));
    let sleep = || std::thread::sleep(std::time::Duration::from_millis(10));
    let waiting = (0..6000).any(|_| {
        sleep();
        engine.unflushed(&engine.data()).unwrap() == 1
    });
    let unlocked = (0..100).any(|_| {
        sleep();
        engine.generation.try_write().is_ok()
    });
    engine.db.drop_cf(DATA).unwrap();
    let ended = (0..6000).any(|_| {
        sleep();
        compaction.is_finished()
    });
    drop(slow);
    assert!(waiting, "the compaction did not wait");
    assert!(unlocked, "a waiting compaction keeps a restore out");
    assert!(ended, "a compaction waits for data that is gone");
    compaction.join().unwrap().unwrap_err();
}

/// Opening writes what it read from the log to a table file. Failing at that must not look like damage, which would delete
/// a dataset's instance.
#[test]
fn a_torn_store_that_cannot_write_tables_is_not_taken_for_damaged() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    put(&engine, b"old").unwrap();
    let full = FullDisk::new(&engine);
    put(&engine, b"torn").unwrap_err();
    drop(full);
    let dir = crash_copy(&engine);
    let open = || RocksDbAdapter::open(dir.path(), "torn", &RocksDbOptions::default());
    let blocked = BlockedTables::new(dir.path());
    if let Err(error) = open() {
        assert!(!matches!(error, StorageError::Corruption(_)), "{error}");
    }
    drop(blocked);
    assert_eq!(open().unwrap().get(b"old"), Ok(Some(b"1".to_vec())));
}

/// The replay cache rebuilds itself on traffic, so a full disk must not turn it off until the relay restarts.
#[test]
fn the_replay_cache_rebuilds_after_a_failed_write() {
    use crate::relays::replay::Replay;
    use crate::replication::{Event, Operation};
    let mut harness = Rocks::default();
    let engine = Arc::new(harness.open());
    let replay = Replay::open(engine.clone(), Default::default()).unwrap();
    let append = |sequence| {
        let event = Event {
            dataset: "kv".into(),
            namespace: "n".into(),
            stream: "kv-0".into(),
            sequence,
            epoch: 1,
            committed_at: 1,
            key: b"key".to_vec(),
            operation: Operation::Set(b"value".to_vec()),
        };
        replay.append(&event, 0)
    };
    append(1).unwrap();
    let full = FullDisk::new(&engine);
    append(2).unwrap_err();
    replay.rebuild().unwrap_err();
    drop(full);
    assert!(!replay.healthy());

    replay.rebuild().unwrap();
    assert!(replay.healthy());
    append(3).unwrap();
    let (_files, engine) = after_a_crash(&engine);
    let reopened = Replay::open(Arc::new(engine), Default::default()).unwrap();
    assert_eq!(reopened.ranges("kv", "n"), [(3, 3)]);
}

/// Reads that still succeed must not keep a store that takes no writes in service, and a quarantine of some ranges must
/// become a full restore, as nothing can be discarded.
#[tokio::test]
async fn a_failed_write_in_a_narrowed_dataset_ends_in_a_full_restore() {
    use crate::health::storage::{self, State, StorageHealth};
    use crate::reconciliation::Reconcile;
    use crate::reconciliation::rebuild::{Rebuild, Reinitialise, Restore};
    use crate::storage::l2_key;
    use std::collections::BTreeMap;
    let mut harness = Rocks::default();
    let engine = Arc::new(harness.open());
    let key = l2_key(1 << 63, "n", b"key");
    put(engine.as_ref(), &key).unwrap();
    storage::list(engine.as_ref(), &[(1, 2)], true).unwrap();
    let health = StorageHealth::new(&crate::admin::Admin::new());
    let replica = health.wrap_replication("a", "engine", engine.clone());
    let serving = health.wrap("a", "engine", engine.clone());
    assert_eq!(health.ranges("a", "engine"), vec![(1, 2)]);
    assert_eq!(serving.get(&key), Ok(Some(b"1".to_vec())));

    let full = FullDisk::new(&engine);
    put(replica.as_ref(), &key).unwrap_err();
    drop(full);
    assert_eq!(health.state("a", "engine"), Some(State::Unhealthy));
    assert_eq!(health.ranges("a", "engine"), vec![]);
    serving.get(&key).unwrap_err();

    let source = ("a".to_owned(), "engine");
    let restore: Arc<dyn Restore> = Arc::new(Reinitialise::new(replica.clone(), None));
    let rebuild = Rebuild::new(health.clone(), BTreeMap::from([(source.clone(), restore)]));
    rebuild.repair(&source, &()).await.unwrap();
    assert_eq!(health.state("a", "engine"), Some(State::Healthy));
    assert_eq!(serving.get(&key), Ok(None));
    put(replica.as_ref(), &key).unwrap();
    assert_eq!(serving.get(&key), Ok(Some(b"1".to_vec())));
}

/// A drop that fails outright still loses the handle, so the engine moves on and says that it needs a restart (#265).
#[test]
fn a_restore_that_cannot_drop_the_old_data_asks_for_a_restart() {
    let mut harness = Rocks::default();
    let source = harness.open();
    source.put(b"new", b"1").unwrap();
    let engine = harness.open();
    engine.db.drop_cf(DATA).unwrap();

    engine.restore(&*source.snapshot().unwrap()).unwrap_err();

    assert_eq!(engine.get(b"new"), Ok(Some(b"1".to_vec())));
    let again = engine.restore(&*source.snapshot().unwrap()).unwrap_err();
    assert!(again.to_string().contains("restart"), "{again}");
    let engine = reopened(engine);
    engine.restore(&*source.snapshot().unwrap()).unwrap();
    assert_eq!(engine.get(b"new"), Ok(Some(b"1".to_vec())));
}

/// A crash before the old `data` is dropped has not committed, even with the new generation complete.
#[test]
fn a_restore_stopped_before_its_commit_changes_nothing() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    engine.put(b"old", b"1").unwrap();
    for cf in [name(DATA, 1), name(REVISIONS, 1)] {
        engine.db.create_cf(cf, &Options::default()).unwrap();
    }

    let engine = reopened(engine);

    assert_eq!(engine.get(b"old"), Ok(Some(b"1".to_vec())));
    assert!(engine.db.cf_handle(&name(DATA, 1)).is_none());
}

/// A crash after dropping the old `data` has committed, even with the old revisions still there.
#[test]
fn a_restore_stopped_after_its_commit_finishes_on_open() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    let mut batch = WriteBatch::default();
    batch.put(*b"old", *b"1").set_revision("ns", 3);
    engine.write(batch).unwrap();
    for cf in [name(DATA, 1), name(REVISIONS, 1)] {
        engine.db.create_cf(cf, &Options::default()).unwrap();
    }
    engine.db.drop_cf(DATA).unwrap();
    *engine.generation.write().unwrap() = 1;

    let engine = reopened(engine);

    assert_eq!(engine.get(b"old"), Ok(None));
    assert_eq!(engine.revision("ns"), Ok(None));
    assert!(engine.db.cf_handle(REVISIONS).is_none());
}

#[test]
fn a_snapshot_keeps_reading_through_a_restore() {
    let mut harness = Rocks::default();
    let engine = harness.open();
    engine.put(b"old", b"1").unwrap();
    let snapshot = engine.snapshot().unwrap();

    engine.restore(&*empty().snapshot().unwrap()).unwrap();

    assert_eq!(snapshot.get(b"old"), Ok(Some(b"1".to_vec())));
    assert_eq!(engine.get(b"old"), Ok(None));
}

mod ranges {
    //! #103 / B-62: find damage with VerifyChecksum, name its file's span, and discard it.
    use super::*;
    use crate::storage::{l2_key, l2_span};

    const HALF: u64 = 1 << 63;

    /// Writes a thousand records under `hash` and flushes them into their own table file, in level 0 or, with
    /// `compact`, moved below it.
    fn fill(engine: &RocksDbAdapter, hash: u64, compact: bool) {
        let mut batch = WriteBatch::default();
        for i in 0u32..1_000 {
            batch.put(l2_key(hash, "n", &i.to_be_bytes()), [b'v'; 200].to_vec());
        }
        engine.write(batch).unwrap();
        engine.db.flush_cf(&engine.data()).unwrap();
        if compact {
            engine.compact(&l2_span(hash, hash + 1)).unwrap();
        }
    }

    /// Flips bytes in the middle of the table file holding `hash`, while the engine is open.
    #[allow(clippy::disallowed_methods)] // test fault injection rewrites the instance's files
    fn damage(engine: &RocksDbAdapter, hash: u64) {
        let key = data_key(&l2_key(hash, "n", &0u32.to_be_bytes()));
        let file = engine
            .db
            .live_files()
            .unwrap()
            .into_iter()
            .find(|f| {
                f.start_key.as_deref() <= Some(&key[..]) && Some(&key[..]) <= f.end_key.as_deref()
            })
            .unwrap();
        let path = engine.db.path().join(file.name.trim_start_matches('/'));
        let mut bytes = std::fs::read(&path).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle..middle + 64]
            .iter_mut()
            .for_each(|b| *b ^= 0xFF);
        std::fs::write(&path, bytes).unwrap();
    }

    #[test]
    fn a_discarded_damaged_file_leaves_compaction_and_writes_working() {
        let mut harness = Rocks::default();
        let engine = harness.open();
        fill(&engine, 1, true);
        fill(&engine, HALF, true);
        // Warm the block cache, so reads alone could miss the damage.
        for entry in engine.scan(&KeyRange::all()).unwrap() {
            entry.unwrap();
        }
        damage(&engine, 1);

        let failure = engine.verify().unwrap_err();
        assert!(matches!(failure, StorageError::Corruption(_)), "{failure}");
        let span = engine
            .damaged(&failure)
            .expect("a level 1+ file names its span");
        assert!(l2_span(1, 2).contains(&span.start), "{span:?}");
        engine.discard(&l2_span(1, 2)).unwrap();
        engine.verify().unwrap();

        // The damaged file left, so compaction over its range and later writes work.
        engine.put(&l2_key(1, "n", b"new"), b"1").unwrap();
        engine.db.flush_cf(&engine.data()).unwrap();
        engine.compact(&KeyRange::all()).unwrap();
        engine.health().unwrap();
        engine.put(b"later", b"1").unwrap();
        assert_eq!(engine.get(&l2_key(1, "n", &0u32.to_be_bytes())), Ok(None));
        assert_eq!(engine.get(&l2_key(1, "n", b"new")), Ok(Some(b"1".to_vec())));
        let kept = l2_key(HALF, "n", &7u32.to_be_bytes());
        assert_eq!(engine.get(&kept), Ok(Some([b'v'; 200].to_vec())));
    }

    /// `DeleteFilesInRange` leaves level 0 files, so damage there names no span and rebuilds the whole instance.
    #[test]
    fn damage_in_level_zero_names_no_span() {
        let mut harness = Rocks::default();
        let engine = harness.open();
        fill(&engine, 1, false);
        damage(&engine, 1);
        let failure = engine.verify().unwrap_err();
        assert!(matches!(failure, StorageError::Corruption(_)), "{failure}");
        assert_eq!(engine.damaged(&failure), None);
    }
}

/// #106 / B-65: what opening does to a write-ahead log the disk damaged.
mod log_recovery {
    use super::*;

    fn open(dir: &Path, strict: bool) -> StorageResult<RocksDbAdapter> {
        let options = RocksDbOptions {
            strict,
            ..Default::default()
        };
        RocksDbAdapter::open(dir, "log", &options)
    }

    /// The write-ahead log of a new instance holding `entry-1` to `entry-3`, one synced batch each, with its length
    /// before the last one.
    #[allow(clippy::disallowed_methods)] // test fault injection reads the instance's files
    fn written(dir: &Path) -> (std::path::PathBuf, Vec<u8>, usize) {
        let engine = open(dir, true).unwrap();
        let wal = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|e| e == "log"))
            .max()
            .unwrap();
        for i in 1..=2 {
            engine.put(&[i], format!("entry-{i}").as_bytes()).unwrap();
        }
        let before = std::fs::metadata(&wal).unwrap().len() as usize;
        engine.put(&[3], b"entry-3").unwrap();
        drop(engine);
        let bytes = std::fs::read(&wal).unwrap();
        (wal, bytes, before)
    }

    fn kept(engine: &RocksDbAdapter) -> Vec<u8> {
        engine
            .scan(&KeyRange::all())
            .unwrap()
            .map(|entry| entry.unwrap().0[0])
            .collect()
    }

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn a_torn_tail_loses_only_the_write_it_cut() {
        let source = tempfile::tempdir().unwrap();
        let (_, bytes, before) = written(source.path());
        assert!(before < bytes.len());
        for cut in before..=bytes.len() {
            let dir = tempfile::tempdir().unwrap();
            let (wal, bytes, _) = written(dir.path());
            std::fs::write(&wal, &bytes[..cut]).unwrap();
            let engine = open(dir.path(), true).unwrap();
            let expected: &[u8] = if cut == bytes.len() {
                &[1, 2, 3]
            } else {
                &[1, 2]
            };
            assert_eq!(kept(&engine), expected, "cut at {cut}");
            engine.put(&[4], b"entry-4").unwrap();
        }
    }

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn a_strict_log_refuses_damage_before_its_tail() {
        for strict in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (wal, mut bytes, _) = written(dir.path());
            let at = bytes.windows(7).position(|w| w == b"entry-2").unwrap();
            bytes[at] ^= 0xFF;
            std::fs::write(&wal, bytes).unwrap();
            match open(dir.path(), strict) {
                // Why a log needs `strict`: a refillable instance opens without the synced write, silently.
                Ok(engine) => {
                    assert!(!strict, "a strict log dropped a synced write");
                    assert!(!kept(&engine).contains(&2));
                }
                Err(error) => {
                    assert!(strict, "{error}");
                    assert!(matches!(error, StorageError::Corruption(_)), "{error}");
                }
            }
        }
    }
}

/// #106 / B-65: writer groups sharing one log store on a real disk.
mod log_store {
    use std::collections::BTreeMap;

    use raft::eraftpb::Entry;

    use super::*;
    use crate::replication::quorum::{self, Log};
    use crate::replication::raft::Saved;

    const GROUPS: u64 = 8;

    fn open(dir: &Path) -> RocksDbAdapter {
        let options = RocksDbOptions {
            strict: true,
            ..Default::default()
        };
        RocksDbAdapter::open(dir, "raft", &options).unwrap()
    }

    fn group(engine: &RocksDbAdapter, group: u64) -> Saved<Log> {
        let voters = [format!("group-{group}:7000")];
        quorum::open(engine, group, &voters, &[], 1, (0, 0), false)
            .unwrap()
            .1
    }

    fn data(group: u64, index: u64) -> Vec<u8> {
        format!("{group}/{index}").into_bytes()
    }

    /// Appends one entry to `group`'s log, durable once this returns.
    fn append(engine: &RocksDbAdapter, group: u64, log: &mut Saved<Log>) -> u64 {
        let index = log.entries.last().map_or(1, |entry| entry.index + 1);
        let entry = Entry {
            index,
            term: 1,
            data: data(group, index).into(),
            ..Default::default()
        };
        log.hard.term = 1;
        log.entries.push(entry);
        log.persist(engine).unwrap();
        index
    }

    /// The numbers in the first `rocksdb.stats` line starting with `prefix`: RocksDB's own counts since it opened.
    fn counts(engine: &RocksDbAdapter, prefix: &str) -> Vec<u64> {
        let stats = engine.db.property_value("rocksdb.stats").unwrap().unwrap();
        let line = stats.lines().find(|line| line.starts_with(prefix));
        line.unwrap()
            .split(|c: char| !c.is_ascii_digit())
            .filter_map(|number| number.parse().ok())
            .collect()
    }

    #[test]
    fn groups_writing_at_once_share_fsyncs() {
        const APPENDS: u64 = 100;
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        let logs: Vec<_> = (0..GROUPS).map(|g| (g, group(&engine, g))).collect();
        let count = || {
            // Writes and syncs, then the batches RocksDB joined them into.
            let wal = counts(&engine, "Cumulative WAL:");
            (wal[0], wal[1], counts(&engine, "Cumulative writes:")[2])
        };
        let before = count();
        let start = std::sync::Barrier::new(GROUPS as usize);
        std::thread::scope(|scope| {
            for (g, mut log) in logs {
                let (engine, start) = (&engine, &start);
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..APPENDS {
                        append(engine, g, &mut log);
                    }
                });
            }
        });
        let after = count();
        let (writes, syncs) = (after.0 - before.0, after.1 - before.1);
        println!("{writes} synced writes of {GROUPS} groups took {syncs} fsyncs");
        assert_eq!(writes, GROUPS * APPENDS);
        assert_eq!(syncs, after.2 - before.2, "a batch costs one fsync");
        assert!(syncs < writes, "no batch was shared");
        for g in 0..GROUPS {
            assert_eq!(group(&engine, g).entries.len() as u64, APPENDS);
        }
    }

    /// Child of `groups_keep_every_acknowledged_entry_across_a_kill`: every group appends for ever, printing each
    /// acknowledged entry.
    #[test]
    #[ignore = "run by groups_keep_every_acknowledged_entry_across_a_kill"]
    fn crash_groups() {
        let Ok(dir) = std::env::var(CRASH_DIR) else {
            return;
        };
        let engine = open(Path::new(&dir));
        std::thread::scope(|scope| {
            for g in 0..GROUPS {
                let engine = &engine;
                scope.spawn(move || {
                    let mut log = group(engine, g);
                    loop {
                        println!("ack {g} {}", append(engine, g, &mut log));
                    }
                });
            }
        });
    }

    #[test]
    #[allow(clippy::disallowed_types)] // a real process kill needs a child process
    fn groups_keep_every_acknowledged_entry_across_a_kill() {
        let dir = tempfile::tempdir().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage::rocksdb::tests::log_store::crash_groups",
                "--ignored",
                "--nocapture",
            ])
            .env(CRASH_DIR, dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut acked = BTreeMap::new();
        // Batches are in flight in every group when the kill lands.
        for line in BufReader::new(child.stdout.take().unwrap()).lines() {
            if let Some(ack) = line.unwrap().strip_prefix("ack ") {
                let (g, index) = ack.split_once(' ').unwrap();
                acked.insert(g.parse::<u64>().unwrap(), index.parse::<u64>().unwrap());
                if acked.len() as u64 == GROUPS && acked.values().sum::<u64>() >= 40 * GROUPS {
                    break;
                }
            }
        }
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(acked.len() as u64, GROUPS, "the groups exited early");

        let engine = open(dir.path());
        for (g, acked) in acked {
            let mut log = group(&engine, g);
            assert!(log.entries.len() as u64 >= acked, "group {g} lost {acked}");
            for (entry, index) in log.entries.iter().zip(1..) {
                assert_eq!((entry.index, &entry.data[..]), (index, &data(g, index)[..]));
            }
            let next = log.entries.len() as u64 + 1;
            assert_eq!(append(&engine, g, &mut log), next);
        }
    }
}
