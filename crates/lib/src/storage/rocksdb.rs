//! RocksDB [`StorageEngine`] (B-05). Compiled out under `cfg(madsim)`, where nodes use the in-memory engine.
//!
//! Data lives in the `data` column family, every key stored behind a `0x00` byte so the key space ends at `[0x01]`
//! and unbounded range deletes become one RocksDB range tombstone. Applied revisions live in `revisions`, keyed by
//! name with a big-endian `u64` value. Every batch is synced before `write` returns.
//!
//! [`StorageEngine::restore`] moves to a new generation of both column families, because a damaged table file can only leave
//! with its column family: range deletes hide its records, and every later compaction would read the bad block and fail.
//! Dropping the old `data` column family is the commit, so the lowest generation with both column families is current.
//! A failed restore can leave column families that only opening can drop, so each attempt takes a new generation (#265).
//!
//! A rebuild of part of the instance (#103 / B-62) finds damage with RocksDB's `VerifyChecksum`, which reads every table
//! file directly: scans are served from the block cache and skip range-deleted blocks, so they miss damage that the next
//! compaction would still hit. It names the first damaged file only. [`StorageEngine::discard`] then drops that file with
//! `DeleteFilesInRange` over its key span, which leaves files in level 0, so damage there rebuilds the whole instance.

use std::collections::BTreeSet;
use std::ffi::{CStr, CString, c_char, c_int};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use ::rocksdb::checkpoint::Checkpoint;
use ::rocksdb::{
    BlockBasedOptions, BoundColumnFamily, Cache, ColumnFamilyDescriptor, DBCompressionType,
    DBRecoveryMode, DBWithThreadMode, Direction, ErrorKind, FlushOptions, IteratorMode,
    MultiThreaded, Options, ReadOptions, SnapshotWithThreadMode, WriteOptions, properties,
};
use serde::Deserialize;

use super::{
    ErrorContext, KeyRange, Scan, Snapshot, StorageEngine, StorageError, StorageResult, WriteBatch,
    WriteOp,
};

const ENGINE: &str = "rocksdb";
const DATA: &str = "data";
const REVISIONS: &str = "revisions";
/// Total log size at which RocksDB flushes the column family that holds the oldest log; close to its own default.
const MAX_LOG_BYTES: u64 = 1 << 30;
/// The first byte after every stored data key.
const KEY_END: [u8; 1] = [0x01];

/// Memory and compaction budgets for one instance. Unset fields keep RocksDB's defaults.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct RocksDbOptions {
    /// Block cache shared by both column families.
    pub block_cache_mb: Option<u64>,
    /// Memtable memory across column families; reaching it forces a flush.
    pub write_buffer_mb: Option<u64>,
    /// Concurrent flushes and compactions.
    pub max_background_jobs: Option<i32>,
    /// For a log whose acknowledged writes exist nowhere else on this node (#106 / B-65): a write-ahead log record
    /// that fails its checksum stops the open, where a cut-off tail does not, and a failed sync stops every later write
    /// until a reopen.
    #[serde(skip)]
    pub strict: bool,
}

type Db = DBWithThreadMode<MultiThreaded>;

pub struct RocksDbAdapter {
    instance: String,
    db: Db,
    cf_options: Options,
    generation: RwLock<u64>,
    /// The highest generation a restore tried since opening.
    tried: AtomicU64,
    /// A failed restore left a complete generation below the next one, which opening would take for the current one.
    needs_restart: AtomicBool,
    /// A write failed and may have torn the log (#270). RocksDB keeps using that log, and opening stops reading at the tear,
    /// so every write is refused until a restore starts a new log or the process restarts. ponytail: a write alongside is
    /// still acknowledged, and lost at the next restart, if the failing thread pauses before it sets this for longer than
    /// that write's fsync. Closing that would make each write wait for all those that started before it ended.
    failed: AtomicBool,
    /// Background errors counted before the last restore, which removed whatever caused them.
    restored_errors: AtomicU64,
}

impl RocksDbAdapter {
    /// Opens or creates the instance stored in `path`; `instance` names it in errors, normally the dataset.
    pub fn open(
        path: &Path,
        instance: impl Into<String>,
        options: &RocksDbOptions,
    ) -> StorageResult<Self> {
        let instance = instance.into();
        let mut db_options = Options::default();
        db_options.create_if_missing(true);
        db_options.create_missing_column_families(true);
        // RocksDB's own limit follows from the memtable limit below, which is not the real one.
        db_options.set_max_total_wal_size(MAX_LOG_BYTES);
        // With paranoid checks, a damaged block read by compaction stops every write until a reopen, so the restore that
        // removes the block could never refill the instance. Without them the error still counts in `health`, but opening
        // skips damaged write-ahead log records without a word, which only an instance that can be refilled may do.
        db_options.set_paranoid_checks(options.strict);
        if options.strict {
            db_options.set_wal_recovery_mode(DBRecoveryMode::TolerateCorruptedTailRecords);
        }
        if let Some(mb) = options.write_buffer_mb {
            db_options.set_db_write_buffer_size(mb_to_bytes(mb));
        }
        if let Some(jobs) = options.max_background_jobs {
            db_options.set_max_background_jobs(jobs);
        }

        let mut table = BlockBasedOptions::default();
        if let Some(mb) = options.block_cache_mb {
            table.set_block_cache(&Cache::new_lru_cache(mb_to_bytes(mb)));
        }
        let mut cf_options = Options::default();
        cf_options.set_compression_type(DBCompressionType::Lz4);
        cf_options.set_block_based_table_factory(&table);
        // RocksDB never stops writes: it would wait without end for a flush that failed, and also hold up a restore
        // (#285). `write` waits for flushes itself, which bounds the memtables. RocksDB's slowdowns stay.
        cf_options.set_max_write_buffer_number(64);
        cf_options.set_level_zero_stop_writes_trigger(i32::MAX);
        cf_options.set_hard_pending_compaction_bytes_limit(0);
        // Listing fails only for an instance that does not exist yet, or one that opening reports properly.
        let existing: BTreeSet<String> = Db::list_cf(&db_options, path)
            .unwrap_or_default()
            .into_iter()
            .collect();
        let generation = current(&existing);
        let current = [name(DATA, generation), name(REVISIONS, generation)];
        let cfs = existing
            .iter()
            .filter(|cf| *cf != "default")
            .chain(&current)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|cf| ColumnFamilyDescriptor::new(cf, cf_options.clone()));

        let db =
            Db::open_cf_descriptors(&db_options, path, cfs).map_err(|e| error(&instance, e))?;
        // What a restore left behind, before compaction can read a damaged file in it.
        for cf in existing
            .iter()
            .filter(|cf| *cf != "default" && !current.contains(cf))
        {
            drop_cf(&db, cf).map_err(|e| error(&instance, e))?;
        }
        Ok(RocksDbAdapter {
            instance,
            db,
            cf_options,
            generation: RwLock::new(generation),
            tried: AtomicU64::new(generation),
            needs_restart: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            restored_errors: AtomicU64::new(0),
        })
    }

    fn background_errors(&self) -> StorageResult<u64> {
        let errors = self
            .db
            .property_int_value(&**properties::BACKGROUND_ERRORS)
            .map_err(|e| error(&self.instance, e))?;
        Ok(errors.unwrap_or(0))
    }

    fn unavailable(&self, detail: impl Into<String>) -> StorageError {
        StorageError::Unavailable(ErrorContext {
            engine: ENGINE,
            instance: self.instance.clone(),
            file: Some(self.db.path().display().to_string()),
            partition: None,
            detail: detail.into(),
        })
    }

    /// Fails once a write failed, until a restore or a restart.
    fn writable(&self) -> StorageResult<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(self.unavailable(
                "a write failed, so this store takes no more until a restore or a restart",
            ));
        }
        Ok(())
    }

    fn handle(&self, cf: &str) -> Arc<BoundColumnFamily<'_>> {
        self.db.cf_handle(cf).expect("opened or created above")
    }

    fn data(&self) -> Arc<BoundColumnFamily<'_>> {
        self.handle(&name(DATA, *self.generation.read().unwrap()))
    }

    fn view(&self) -> View<'_> {
        let generation = self.generation.read().unwrap();
        View {
            engine: self,
            data: self.handle(&name(DATA, *generation)),
            revisions: self.handle(&name(REVISIONS, *generation)),
            snapshot: None,
        }
    }

    /// Creates generation `next` holding `from`'s contents.
    fn fill(&self, next: u64, from: &dyn Snapshot) -> StorageResult<()> {
        let (data, revisions) = (name(DATA, next), name(REVISIONS, next));
        for cf in [&data, &revisions] {
            self.db
                .create_cf(cf, &self.cf_options)
                .map_err(|e| error(&self.instance, e))?;
        }
        let (data, revisions) = (self.handle(&data), self.handle(&revisions));
        // ponytail: the whole image goes into one batch, so it must fit in memory; ingest SST files when it doesn't.
        let mut rocks = ::rocksdb::WriteBatch::default();
        for entry in from.scan(&KeyRange::all())? {
            let (key, value) = entry?;
            rocks.put_cf(&data, data_key(&key), value);
        }
        for (name, revision) in from.revisions()? {
            rocks.put_cf(&revisions, name, revision.to_be_bytes());
        }
        // Hides nothing, but flushing an empty image would not start a new log.
        rocks.delete_cf(&revisions, "");
        // The commit fails if RocksDB stopped its background work, so a flush can only fail from here on.
        let errors = self.background_errors()?;
        self.commit(rocks)?;
        // A write that failed earlier, as on a full disk, tore the log, and opening stops reading there. Flushing puts the
        // image into table files and starts a new log for later writes (#265).
        for base in [DATA, REVISIONS] {
            self.flush(&name(base, next), errors)?;
        }
        Ok(())
    }

    /// Flushes the column family named `cf`, or fails once that cannot finish, as when RocksDB counted more than `errors`
    /// background errors: with `paranoid_checks` off its own wait never ends then, not even once there is space (#270).
    fn flush(&self, cf: &str, errors: u64) -> StorageResult<()> {
        let mut options = FlushOptions::default();
        options.set_wait(false);
        // Or RocksDB first waits for compactions to make room in level 0, without end while they fail (#292).
        const { assert!(size_of::<FlushOptions>() == size_of::<*mut u8>()) };
        // SAFETY: `FlushOptions` is only this pointer, valid while `options` lives. The crate has no setter for it.
        unsafe {
            librocksdb_sys::rocksdb_flushoptions_set_allow_write_stall(
                std::mem::transmute_copy(&options),
                1,
            );
        }
        self.db
            .flush_cf_opt(&self.current(cf)?, &options)
            .map_err(|e| error(&self.instance, e))?;
        while self.unflushed(&self.current(cf)?)? > 0 {
            self.flushing(errors)?;
            pause();
        }
        Ok(())
    }

    /// The column family named `cf`, unless a restore dropped it. RocksDB never flushes a dropped one.
    fn current(&self, cf: &str) -> StorageResult<Arc<BoundColumnFamily<'_>>> {
        self.db
            .cf_handle(cf)
            .ok_or_else(|| self.unavailable("a restore replaced the data"))
    }

    /// Fails once the flushes under way cannot finish.
    fn flushing(&self, errors: u64) -> StorageResult<()> {
        if self.background_errors()? > errors {
            return Err(self.unavailable("a flush failed"));
        }
        // An error that stopped RocksDB's flushes for good may not be counted, as when it could not start a new log.
        // Every write returns it, so an empty one asks for it.
        self.db
            .write(::rocksdb::WriteBatch::default())
            .map_err(|e| self.refuse(error(&self.instance, e)))
    }

    /// How many full memtables of `cf` are not in table files yet.
    fn unflushed(&self, cf: &Arc<BoundColumnFamily<'_>>) -> StorageResult<u64> {
        let count = self
            .db
            .property_int_value_cf(cf, properties::NUM_IMMUTABLE_MEM_TABLE)
            .map_err(|e| error(&self.instance, e))?;
        Ok(count.unwrap_or(0))
    }

    fn commit(&self, batch: ::rocksdb::WriteBatch) -> StorageResult<()> {
        // ponytail: one fsync per batch; group concurrent batches if write throughput matters.
        let mut options = WriteOptions::default();
        options.set_sync(true);
        self.db
            .write_opt(batch, &options)
            .map_err(|e| self.refuse(error(&self.instance, e)))
    }

    /// Refuses writes from now on, because of `error`.
    fn refuse(&self, error: StorageError) -> StorageError {
        if !self.failed.swap(true, Ordering::AcqRel) {
            tracing::error!(
                store = %self.instance,
                %error,
                "a write failed: this store refuses writes until its disk has space and it is rebuilt or the process restarts"
            );
        }
        error
    }

    /// Runs `VerifyChecksum` over a hard-linked checkpoint of the instance, opened read-only through the C API: the
    /// `rocksdb` crate exposes neither the call nor its raw handle (user decision 2026-11-22).
    #[allow(clippy::disallowed_methods)] // adapter code: the checkpoint is a directory beside the instance
    fn verify_checksums(&self) -> StorageResult<()> {
        let path = self.db.path().with_extension("verify");
        let io_error = |e: std::io::Error| {
            StorageError::IoError(ErrorContext {
                engine: ENGINE,
                instance: self.instance.clone(),
                file: Some(path.display().to_string()),
                partition: None,
                detail: e.to_string(),
            })
        };
        // Left by a run that stopped part way; a checkpoint needs a new directory.
        match std::fs::remove_dir_all(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(io_error(e)),
            _ => {}
        }
        // Without a flush, which can wait without end after one failed (#292). The checkpoint then holds the logs instead.
        Checkpoint::new(&self.db)
            .and_then(|checkpoint| checkpoint.create_checkpoint_with_log_size(&path, u64::MAX))
            .map_err(|e| error(&self.instance, e))?;
        // Only table files are verified here, and a restore leaves a log behind that a failed write tore. The records in
        // use are in the memtables too, where `verify` reads them.
        for entry in std::fs::read_dir(&path).map_err(io_error)? {
            let file = entry.map_err(io_error)?.path();
            if file.extension().is_some_and(|e| e == "log") {
                std::fs::remove_file(file).map_err(io_error)?;
            }
        }
        let verified = verify_checkpoint(&path, &self.instance);
        let removed = std::fs::remove_dir_all(&path).map_err(io_error);
        verified.and(removed)
    }
}

/// Reads at the latest state, or through `snapshot`.
struct View<'a> {
    engine: &'a RocksDbAdapter,
    /// Held so a restore during this view leaves it reading what it started on.
    data: Arc<BoundColumnFamily<'a>>,
    revisions: Arc<BoundColumnFamily<'a>>,
    snapshot: Option<SnapshotWithThreadMode<'a, Db>>,
}

impl<'a> View<'a> {
    fn options(&self) -> ReadOptions {
        let mut options = ReadOptions::default();
        if let Some(snapshot) = &self.snapshot {
            options.set_snapshot(snapshot);
        }
        options
    }

    /// The scan reads through `self.snapshot`, so only the lifetime-bound [`Snapshot::scan`] hands out a snapshot
    /// scan; the engine scans without one.
    fn scan_unbound(&self, range: &KeyRange) -> Scan<'a> {
        if range.bounds().is_none() {
            return Box::new(std::iter::empty());
        }
        let mut options = self.options();
        options.set_iterate_upper_bound(range.end.as_deref().map_or(KEY_END.to_vec(), data_key));
        let engine = self.engine;
        let iter = with_data_key(&range.start, |start| {
            engine.db.iterator_cf_opt(
                &self.data,
                options,
                IteratorMode::From(start, Direction::Forward),
            )
        });
        Box::new(iter.map(move |item| {
            let (key, value) = item.map_err(|e| error(&engine.instance, e))?;
            Ok((key[1..].to_vec(), value.into_vec()))
        }))
    }

    fn decode_revision(&self, name: &str, value: &[u8]) -> StorageResult<u64> {
        let bytes = value.try_into().map_err(|_| {
            StorageError::Corruption(ErrorContext {
                engine: ENGINE,
                instance: self.engine.instance.clone(),
                file: None,
                partition: Some(format!("revision {name}")),
                detail: format!("revision value is {} bytes, not 8", value.len()),
            })
        })?;
        Ok(u64::from_be_bytes(bytes))
    }
}

impl Snapshot for View<'_> {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        let engine = self.engine;
        with_data_key(key, |prefixed| {
            engine
                .db
                .get_cf_opt(&self.data, prefixed, &self.options())
                .map_err(|e| error(&engine.instance, e))
        })
    }

    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        Ok(self.scan_unbound(range))
    }

    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        let engine = self.engine;
        let value = engine
            .db
            .get_cf_opt(&self.revisions, name, &self.options())
            .map_err(|e| error(&engine.instance, e))?;
        value
            .map(|value| self.decode_revision(name, &value))
            .transpose()
    }

    fn revisions(&self) -> StorageResult<std::collections::BTreeMap<String, u64>> {
        self.revisions_between("", None)
    }

    fn revisions_in(
        &self,
        ranges: &[super::Names],
    ) -> StorageResult<std::collections::BTreeMap<String, u64>> {
        let mut found = std::collections::BTreeMap::new();
        for (from, to) in ranges {
            found.extend(self.revisions_between(from, Some(to))?);
        }
        Ok(found)
    }
}

impl View<'_> {
    /// The revisions named in `[from, to)`, reading only those; no `to` reads to the end.
    fn revisions_between(
        &self,
        from: &str,
        to: Option<&str>,
    ) -> StorageResult<std::collections::BTreeMap<String, u64>> {
        let engine = self.engine;
        engine
            .db
            .iterator_cf_opt(
                &self.revisions,
                self.options(),
                IteratorMode::From(from.as_bytes(), Direction::Forward),
            )
            .take_while(|item| match (item, to) {
                (Ok((name, _)), Some(to)) => **name < *to.as_bytes(),
                _ => true,
            })
            .map(|item| {
                let (name, value) = item.map_err(|e| error(&engine.instance, e))?;
                let name = String::from_utf8(name.into_vec()).map_err(|e| {
                    StorageError::Corruption(ErrorContext {
                        engine: ENGINE,
                        instance: engine.instance.clone(),
                        file: None,
                        partition: Some("revisions".into()),
                        detail: format!("revision name is not UTF-8: {e}"),
                    })
                })?;
                let revision = self.decode_revision(&name, &value)?;
                Ok((name, revision))
            })
            .collect()
    }
}

impl StorageEngine for RocksDbAdapter {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.view().get(key)
    }

    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        Ok(self.view().scan_unbound(range))
    }

    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        if batch.ops.is_empty() && batch.revisions.is_empty() {
            return Ok(());
        }
        let (_generation, data, revisions) = loop {
            let generation = self.generation.read().unwrap();
            self.writable()?;
            let data = self.handle(&name(DATA, *generation));
            let revisions = self.handle(&name(REVISIONS, *generation));
            // Where RocksDB stops writes by default. Writes that pass alongside each other go over it by their own size.
            if self.unflushed(&data)? < 2 && self.unflushed(&revisions)? < 2 {
                break (generation, data, revisions);
            }
            self.flushing(self.restored_errors.load(Ordering::Relaxed))
                .map_err(|error| self.refuse(error))?;
            // Without the lock, so that a restore can start.
            drop(generation);
            pause();
        };
        let mut rocks = ::rocksdb::WriteBatch::default();
        for op in batch.ops {
            match op {
                WriteOp::Put { key, value } => {
                    with_data_key(&key, |prefixed| rocks.put_cf(&data, prefixed, value));
                }
                WriteOp::Delete { key } => {
                    with_data_key(&key, |prefixed| rocks.delete_cf(&data, prefixed));
                }
                WriteOp::DeleteRange(range) => {
                    if range.bounds().is_some() {
                        with_data_key(&range.start, |start| match range.end.as_deref() {
                            Some(end) => {
                                with_data_key(end, |end| rocks.delete_range_cf(&data, start, end));
                            }
                            None => rocks.delete_range_cf(&data, start, &KEY_END),
                        });
                    }
                }
            }
        }
        for (name, revision) in batch.revisions {
            match revision {
                Some(revision) => rocks.put_cf(&revisions, name, revision.to_be_bytes()),
                None => rocks.delete_cf(&revisions, name),
            }
        }
        if rocks.is_empty() {
            return Ok(());
        }
        self.commit(rocks)?;
        // A write alongside may have failed first and torn the log before this one.
        self.writable()
    }

    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.view().revision(name)
    }

    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
        // The column families first: a sequence number means nothing to ones created after it.
        let view = self.view();
        Ok(Box::new(View {
            snapshot: Some(self.db.snapshot()),
            ..view
        }))
    }

    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
        let mut generation = self.generation.write().unwrap();
        if self.needs_restart.load(Ordering::Relaxed) {
            return Err(self.unavailable(
                "a failed restore left data that only a restart of this node removes",
            ));
        }
        // Read first: an error during the restore may come from the new generation.
        let errors = self.background_errors()?;
        // ponytail: each attempt on a full disk can leave an empty column family until the next open; retries back off.
        let next = self.tried.fetch_add(1, Ordering::Relaxed) + 1;
        if let Err(failed) = self.fill(next, from) {
            let (data, revisions) = (name(DATA, next), name(REVISIONS, next));
            let created = self.db.cf_handle(&data).is_some();
            let kept = [data, revisions].map(|cf| drop_cf(&self.db, &cf).is_err());
            if created && kept == [true, true] {
                self.needs_restart.store(true, Ordering::Relaxed);
            }
            return Err(failed);
        }
        let old = std::mem::replace(&mut *generation, next);
        // Even a failed drop loses the handle, so the old generation is unreadable from here on.
        if let Err(e) = drop_cf(&self.db, &name(DATA, old)) {
            self.needs_restart.store(true, Ordering::Relaxed);
            return Err(error(&self.instance, e));
        }
        self.restored_errors.store(errors, Ordering::Relaxed);
        self.failed.store(false, Ordering::Release);
        if let Err(error) = drop_cf(&self.db, &name(REVISIONS, old)) {
            tracing::warn!(%error, "old revisions stay until the next open");
        }
        Ok(())
    }

    #[allow(clippy::disallowed_methods)] // adapter code: sums the instance's files on disk
    fn disk_usage(&self) -> StorageResult<u64> {
        let path = self.db.path();
        let io_error = |e: std::io::Error| {
            StorageError::IoError(ErrorContext {
                engine: ENGINE,
                instance: self.instance.clone(),
                file: Some(path.display().to_string()),
                partition: None,
                detail: e.to_string(),
            })
        };
        let mut bytes = 0;
        for entry in std::fs::read_dir(path).map_err(io_error)? {
            bytes += entry.and_then(|e| e.metadata()).map_err(io_error)?.len();
        }
        Ok(bytes)
    }

    /// RocksDB drops range tombstones and the keys under them only when compaction rewrites their files.
    fn compact(&self, range: &KeyRange) -> StorageResult<()> {
        if range.bounds().is_none() {
            return Ok(());
        }
        self.writable()?;
        // Otherwise RocksDB flushes first if the memtables hold anything in the range, and can wait for that without end
        // (#292). ponytail: a write into the range from here on brings that back; no one writes to a dropped range.
        let data = name(DATA, *self.generation.read().unwrap());
        self.flush(&data, self.background_errors()?)?;
        let end = range.end.as_deref().map_or(KEY_END.to_vec(), data_key);
        self.db
            .compact_range_cf(&self.data(), Some(data_key(&range.start)), Some(end));
        self.health()
    }

    /// From the SST index: memtables are not counted, and compressed files count as stored.
    fn approximate_size(&self, range: &KeyRange) -> StorageResult<u64> {
        if range.bounds().is_none() {
            return Ok(0);
        }
        let start = data_key(&range.start);
        let end = range.end.as_deref().map_or(KEY_END.to_vec(), data_key);
        let sizes = self
            .db
            .get_approximate_sizes_cf(&self.data(), &[rocksdb::Range::new(&start, &end)]);
        Ok(sizes[0])
    }

    fn verify(&self) -> StorageResult<()> {
        // A rebuild could not discard what it finds, so this sends it straight to a full restore.
        self.writable()?;
        self.verify_checksums()?;
        super::read_all(self)
    }

    /// The key span of the damaged table file `failure` names, when it holds data outside level 0 of the current
    /// generation: `DeleteFilesInRange` leaves level 0 files, and revisions are not keys.
    fn damaged(&self, failure: &StorageError) -> Option<KeyRange> {
        let file = Path::new(failure.context().file.as_deref()?)
            .file_name()?
            .to_str()?;
        let data = name(DATA, *self.generation.read().unwrap());
        let live = self.db.live_files().ok()?;
        let found = live.iter().find(|f| {
            f.name.trim_start_matches('/') == file && f.column_family_name == data && f.level > 0
        })?;
        let start = found.start_key.as_deref()?.strip_prefix(&[0])?.to_vec();
        let mut end = found.end_key.as_deref()?.strip_prefix(&[0])?.to_vec();
        end.push(0);
        Some(KeyRange::new(start, end))
    }

    /// Drops the table files wholly inside `range`, then deletes what is left of its records.
    fn discard(&self, range: &KeyRange) -> StorageResult<()> {
        if range.bounds().is_none() {
            return Ok(());
        }
        self.writable()?;
        // Errors counted so far came from the damage this removes, as after a restore. ponytail: forgives an unrelated
        // background error too; read the background error status if that hides one.
        let errors = self.background_errors()?;
        {
            let data = self.data();
            let end = range.end.as_deref().map_or(KEY_END.to_vec(), data_key);
            self.db
                .delete_file_in_range_cf(&data, data_key(&range.start), end)
                .map_err(|e| error(&self.instance, e))?;
        }
        let mut batch = WriteBatch::default();
        batch.delete_range(range.clone());
        self.write(batch)?;
        self.restored_errors.store(errors, Ordering::Relaxed);
        Ok(())
    }

    fn health(&self) -> StorageResult<()> {
        self.writable()?;
        // RocksDB's counter never falls, so only errors since the last restore count. ponytail: one transient flush error
        // keeps the instance unhealthy until its rebuild; read the background error status if that rebuilds too much.
        let n = self.background_errors()? - self.restored_errors.load(Ordering::Relaxed);
        if n == 0 {
            return Ok(());
        }
        Err(self.unavailable(format!("{n} background errors since the last restore")))
    }
}

/// Between two looks at RocksDB's flushes.
#[allow(clippy::disallowed_methods)] // adapter code: RocksDB flushes on its own threads
fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(1));
}

/// Drops `cf`. RocksDB writes its `OPTIONS` file after the drop took effect, so failing at that is no failure to drop.
fn drop_cf(db: &Db, cf: &str) -> Result<(), ::rocksdb::Error> {
    match db.drop_cf(cf) {
        Err(e) if e.as_ref().contains("Unable to persist options") => {
            tracing::warn!(%cf, error = %e, "dropped a column family without saving the options");
            Ok(())
        }
        result => result,
    }
}

/// The column family `base` of `generation`. Generation 0 keeps the original names.
fn name(base: &str, generation: u64) -> String {
    match generation {
        0 => base.to_owned(),
        n => format!("{base}.{n}"),
    }
}

/// The lowest generation with both column families, or 0 for a new instance.
fn current(existing: &BTreeSet<String>) -> u64 {
    existing
        .iter()
        .filter_map(|cf| match cf.split_once('.') {
            Some((DATA, n)) => n.parse().ok(),
            None if cf == DATA => Some(0),
            _ => None,
        })
        .filter(|generation| existing.contains(&name(REVISIONS, *generation)))
        .min()
        .unwrap_or(0)
}

fn data_key(key: &[u8]) -> Vec<u8> {
    let mut stored = Vec::with_capacity(key.len() + 1);
    stored.push(0x00);
    stored.extend_from_slice(key);
    stored
}

/// Prefix `key` with `0x00` on the stack for keys up to 255 bytes, avoiding heap allocation on hot paths.
#[inline]
fn with_data_key<R>(key: &[u8], f: impl FnOnce(&[u8]) -> R) -> R {
    let len = key.len() + 1;
    if len <= 256 {
        let mut buf = [0u8; 256];
        buf[1..len].copy_from_slice(key);
        f(&buf[..len])
    } else {
        let buf = data_key(key);
        f(&buf)
    }
}

fn mb_to_bytes(mb: u64) -> usize {
    usize::try_from(mb.saturating_mul(1 << 20)).unwrap_or(usize::MAX)
}

fn error(instance: &str, e: ::rocksdb::Error) -> StorageError {
    let kind = e.kind();
    let detail = e.into_string();
    let context = ErrorContext {
        engine: ENGINE,
        instance: instance.to_owned(),
        file: file_in(&detail),
        // RocksDB does not say which keys a damaged block held; `health::storage` quarantines the whole instance.
        partition: None,
        detail,
    };
    match kind {
        ErrorKind::Corruption => StorageError::Corruption(context),
        ErrorKind::NotSupported => StorageError::Unsupported(context),
        ErrorKind::ShutdownInProgress
        | ErrorKind::Busy
        | ErrorKind::TimedOut
        | ErrorKind::TryAgain
        | ErrorKind::Aborted
        | ErrorKind::ColumnFamilyDropped => StorageError::Unavailable(context),
        _ => StorageError::IoError(context),
    }
}

/// `VerifyChecksum` over the instance at `path`, opened read-only with every column family.
fn verify_checkpoint(path: &Path, instance: &str) -> StorageResult<()> {
    use librocksdb_sys as ffi;
    let families = Db::list_cf(&Options::default(), path).map_err(|e| error(instance, e))?;
    let utf8 = |s: &str| CString::new(s).expect("paths and column family names hold no NUL");
    let c_path = utf8(&path.to_string_lossy());
    let names: Vec<CString> = families.iter().map(|f| utf8(f)).collect();
    let name_ptrs: Vec<*const c_char> = names.iter().map(|n| n.as_ptr()).collect();
    let count = c_int::try_from(names.len()).expect("few column families");
    let mut failure: *mut c_char = std::ptr::null_mut();
    // SAFETY: every pointer passed lives until the call returns; the handles, database and options created here are
    // destroyed once each, after their last use, and the error string is freed by `rocksdb_free`.
    let message = unsafe {
        let options = ffi::rocksdb_options_create();
        let family_options = vec![options.cast_const(); names.len()];
        let mut handles = vec![std::ptr::null_mut(); names.len()];
        let db = ffi::rocksdb_open_for_read_only_column_families(
            options,
            c_path.as_ptr(),
            count,
            name_ptrs.as_ptr(),
            family_options.as_ptr(),
            handles.as_mut_ptr(),
            0,
            &mut failure,
        );
        if failure.is_null() {
            ffi::rocksdb_verify_checksum(db, &mut failure);
        }
        for handle in handles.into_iter().filter(|h| !h.is_null()) {
            ffi::rocksdb_column_family_handle_destroy(handle);
        }
        if !db.is_null() {
            ffi::rocksdb_close(db);
        }
        ffi::rocksdb_options_destroy(options);
        (!failure.is_null()).then(|| {
            let message = CStr::from_ptr(failure).to_string_lossy().into_owned();
            ffi::rocksdb_free(failure.cast());
            message
        })
    };
    let Some(detail) = message else {
        return Ok(());
    };
    let context = ErrorContext {
        engine: ENGINE,
        instance: instance.to_owned(),
        file: file_in(&detail),
        partition: None,
        detail,
    };
    Err(if context.detail.starts_with("Corruption") {
        StorageError::Corruption(context)
    } else {
        StorageError::IoError(context)
    })
}

/// The RocksDB file a message names, e.g. `.../000012.sst` in a checksum mismatch.
fn file_in(message: &str) -> Option<String> {
    message
        .split_whitespace()
        .map(|word| word.trim_end_matches([',', ':', ';', ')']))
        .find(|word| {
            [".sst", ".log", ".blob"]
                .iter()
                .any(|ext| word.ends_with(ext))
                || word.contains("MANIFEST-")
        })
        .map(str::to_owned)
}

#[cfg(test)]
#[path = "../../tests/unit/storage/rocksdb.rs"]
mod tests;
