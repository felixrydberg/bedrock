//! Local storage contract shared by every engine adapter (B-04, `kv.md` §6).
//!
//! Replication, caches, relays, recovery and S3 persistence use [`StorageEngine`] and never an adapter directly.
//! Each dataset gets its own engine instance per node (`kv.md` §7).
//!
//! Applied replication revisions live beside the data, outside the key space, and are committed in the same
//! [`WriteBatch`] as the data they describe, so after a crash both are either there or not.

pub mod memory;
pub mod namespace;
#[cfg(not(madsim))]
pub mod rocksdb;
/// Simulated storage, which lives with the simulation tests and never reaches production builds (#25 / B-23).
#[cfg(any(test, madsim, feature = "test-support"))]
#[path = "../../../tests/sim/src/storage.rs"]
pub mod sim;
#[cfg(not(madsim))]
pub mod slate;

#[cfg(test)]
#[path = "../tests/support/storage_contract.rs"]
mod contract;

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

pub type StorageResult<T> = Result<T, StorageError>;

/// A stored key and value.
pub type Entry = (Vec<u8>, Vec<u8>);

/// Entries in key order. A record that cannot be read yields an error item instead of being skipped.
pub type Scan<'a> = Box<dyn Iterator<Item = StorageResult<Entry>> + 'a>;

/// Key bounds as `BTreeMap::range` takes them.
pub type Bounds<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

/// A storage failure. A missing key is not one: reads return `Ok(None)`.
///
/// A miss falls back to other sources. `Corruption` also quarantines the instance through its
/// [`crate::health::storage`] wrapper (B-14), because the local copy can no longer be trusted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    IoError(ErrorContext),
    Corruption(ErrorContext),
    Unavailable(ErrorContext),
    /// A newer writer owns this engine; this handle cannot publish again.
    Fenced(ErrorContext),
    /// The adapter does not provide this capability. Adapters report it rather than approximate it.
    Unsupported(ErrorContext),
    /// The source is healthy but at its limit for this caller, who should retry with backoff (#24 / B-22b). It proves
    /// nothing about the key or the source's health.
    Overloaded(ErrorContext),
}

/// Where a storage error happened, as far as the adapter can tell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorContext {
    /// Adapter name, e.g. `memory` or `rocksdb`.
    pub engine: &'static str,
    /// Engine instance, normally the dataset it stores.
    pub instance: String,
    pub file: Option<String>,
    /// Affected key or key range, when the adapter can narrow it down.
    pub partition: Option<String>,
    pub detail: String,
}

impl StorageError {
    pub fn context(&self) -> &ErrorContext {
        match self {
            StorageError::IoError(c)
            | StorageError::Corruption(c)
            | StorageError::Unavailable(c)
            | StorageError::Fenced(c)
            | StorageError::Unsupported(c)
            | StorageError::Overloaded(c) => c,
        }
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            StorageError::IoError(_) => "I/O error",
            StorageError::Corruption(_) => "corruption",
            StorageError::Unavailable(_) => "unavailable",
            StorageError::Fenced(_) => "writer fenced",
            StorageError::Unsupported(_) => "unsupported",
            StorageError::Overloaded(_) => "overloaded",
        };
        let c = self.context();
        write!(f, "{kind} in {} instance {}", c.engine, c.instance)?;
        if let Some(file) = &c.file {
            write!(f, ", file {file}")?;
        }
        if let Some(partition) = &c.partition {
            write!(f, ", partition {partition}")?;
        }
        write!(f, ": {}", c.detail)
    }
}

impl std::error::Error for StorageError {}

/// Keys from `start` (inclusive) to `end` (exclusive; `None` is unbounded). A range with `end <= start` is empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    pub fn new(start: impl Into<Vec<u8>>, end: impl Into<Vec<u8>>) -> Self {
        KeyRange {
            start: start.into(),
            end: Some(end.into()),
        }
    }

    pub fn all() -> Self {
        KeyRange {
            start: Vec::new(),
            end: None,
        }
    }

    /// Every key that starts with `prefix`.
    pub fn prefix(prefix: impl Into<Vec<u8>>) -> Self {
        let start = prefix.into();
        // The first key after the prefix: drop trailing 0xFF bytes and increment the last remaining byte.
        let mut end = start.clone();
        while end.pop_if(|b| *b == 0xFF).is_some() {}
        let end = match end.last_mut() {
            Some(last) => {
                *last += 1;
                Some(end)
            }
            None => None,
        };
        KeyRange { start, end }
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && self.end.as_deref().is_none_or(|end| key < end)
    }

    /// Bounds for `BTreeMap::range`, or `None` when the range is empty (where `range` would panic).
    pub fn bounds(&self) -> Option<Bounds<'_>> {
        match self.end.as_deref() {
            Some(end) if end <= self.start.as_slice() => None,
            end => Some((
                Bound::Included(self.start.as_slice()),
                end.map_or(Bound::Unbounded, Bound::Excluded),
            )),
        }
    }

    /// [`KeyRange::bounds`] for the keys after cursor `after`. A cursor before the range starts at its start; one at or
    /// past its end leaves nothing.
    pub fn bounds_after<'a>(&'a self, after: Option<&'a [u8]>) -> Option<Bounds<'a>> {
        let (start, end) = self.bounds()?;
        match after {
            Some(after) if after >= self.start.as_slice() => self
                .contains(after)
                .then_some((Bound::Excluded(after), end)),
            _ => Some((start, end)),
        }
    }
}

/// Pushed L2 data in the hash-first layout (#22 / B-21): `l2/{8-byte big-endian hash}/{namespace}\0{key}`. A hash
/// range is one contiguous span across namespaces, dropped with one `delete_range` and reclaimed by `compact`.
/// Namespace IDs must not contain NUL.
pub fn l2_key(hash: u64, namespace: &str, key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + namespace.len() + key.len());
    out.extend_from_slice(b"l2/");
    out.extend_from_slice(&hash.to_be_bytes());
    out.push(b'/');
    out.extend_from_slice(namespace.as_bytes());
    out.push(0);
    out.extend_from_slice(key);
    out
}

/// Every [`l2_key`] whose hash lies in `[start, end)`, `end` 0 meaning 2⁶⁴.
pub fn l2_span(start: u64, end: u64) -> KeyRange {
    let at = |hash: u64| [b"l2/".as_slice(), &hash.to_be_bytes()].concat();
    match end {
        0 => KeyRange {
            start: at(start),
            end: KeyRange::prefix(*b"l2/").end,
        },
        end => KeyRange::new(at(start), at(end)),
    }
}

/// The namespace and key slices of an [`l2_key`]. Returns `None` if the `l2/` prefix, the following nine bytes, or
/// the namespace's NUL separator are missing. Does not validate the byte after the hash or the namespace encoding.
pub fn l2_parts(physical: &[u8]) -> Option<(&[u8], &[u8])> {
    let rest = physical.strip_prefix(b"l2/")?.get(9..)?;
    let nul = rest.iter().position(|b| *b == 0)?;
    Some((&rest[..nul], &rest[nul + 1..]))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    /// Namespace eviction and other bulk removal. Revisions are not keys and stay; set them in the same batch.
    DeleteRange(KeyRange),
}

/// Writes committed together by [`StorageEngine::write`]. Operations apply in order; nothing is visible or durable
/// until the batch commits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteBatch {
    pub ops: Vec<WriteOp>,
    /// Applied replication revision per name (namespace or stream), set together with the data. `None` deletes the name.
    pub revisions: BTreeMap<String, Option<u64>>,
}

impl WriteBatch {
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(WriteOp::Put {
            key: key.into(),
            value: value.into(),
        });
        self
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(WriteOp::Delete { key: key.into() });
        self
    }

    pub fn delete_range(&mut self, range: KeyRange) -> &mut Self {
        self.ops.push(WriteOp::DeleteRange(range));
        self
    }

    pub fn set_revision(&mut self, name: impl Into<String>, revision: u64) -> &mut Self {
        self.revisions.insert(name.into(), Some(revision));
        self
    }

    /// Removes `name`, so it reads as never set. The last call for a name in a batch wins.
    pub fn delete_revision(&mut self, name: impl Into<String>) -> &mut Self {
        self.revisions.insert(name.into(), None);
        self
    }
}

/// A point-in-time read view. Writes committed after it was taken are not visible through it.
pub trait Snapshot: Send + Sync {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>>;
    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>>;
    fn revision(&self, name: &str) -> StorageResult<Option<u64>>;
    fn revisions(&self) -> StorageResult<BTreeMap<String, u64>>;

    /// The revisions named within any of `ranges`, each a half-open `[from, to)` of names, in one read. Revision names
    /// grow with range history, so adapters override this to read only those names (#66 / B-61).
    fn revisions_in(&self, ranges: &[Names]) -> StorageResult<BTreeMap<String, u64>> {
        Ok(names_in(&self.revisions()?, ranges))
    }
}

/// A half-open range `[from, to)` of revision names.
pub type Names = (String, String);

/// Every name starting with `prefix`, which must end in an ASCII character other than DEL, as the callers' `:` does.
pub fn prefixed(prefix: &str) -> Names {
    let mut to = prefix.to_owned();
    let last = to.pop().filter(|c| c.is_ascii() && *c != '\x7f');
    let last = last.expect("a prefix ends in an ASCII character other than DEL");
    to.push(char::from(last as u8 + 1));
    (prefix.to_owned(), to)
}

/// Exactly `name`: nothing sorts between it and itself followed by NUL.
pub fn named(name: &str) -> Names {
    (name.to_owned(), format!("{name}\0"))
}

/// The entries of `revisions` named within any of `ranges`.
pub fn names_in(revisions: &BTreeMap<String, u64>, ranges: &[Names]) -> BTreeMap<String, u64> {
    let mut found = BTreeMap::new();
    for (from, to) in ranges.iter().filter(|(from, to)| from < to) {
        found.extend(
            revisions
                .range::<str, _>((
                    std::ops::Bound::Included(from.as_str()),
                    std::ops::Bound::Excluded(to.as_str()),
                ))
                .map(|(name, revision)| (name.clone(), *revision)),
        );
    }
    found
}

/// One local storage instance. Adapters pass the contract suite in `tests/support/storage_contract.rs`.
///
/// Calls are synchronous and short; once `write` or `restore` returns `Ok`, the change survives a crash.
pub trait StorageEngine: Send + Sync {
    /// `Ok(None)` when the key is not stored. Never an error.
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>>;

    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>>;

    /// Atomically commits every operation and revision in `batch`, or none of them.
    fn write(&self, batch: WriteBatch) -> StorageResult<()>;

    /// The applied revision last committed for `name`, or `None` if none was.
    fn revision(&self, name: &str) -> StorageResult<Option<u64>>;

    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>>;

    /// Atomically replaces all data and revisions with those of `from`. On error the engine is unchanged.
    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()>;

    /// Bytes on disk, or `Unsupported` for engines without a disk.
    fn disk_usage(&self) -> StorageResult<u64>;

    /// `Ok` when the instance can serve reads and writes; otherwise the error that stops it.
    fn health(&self) -> StorageResult<()>;

    fn put(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        let mut batch = WriteBatch::default();
        batch.put(key, value);
        self.write(batch)
    }

    fn delete(&self, key: &[u8]) -> StorageResult<()> {
        let mut batch = WriteBatch::default();
        batch.delete(key);
        self.write(batch)
    }

    fn delete_range(&self, range: KeyRange) -> StorageResult<()> {
        let mut batch = WriteBatch::default();
        batch.delete_range(range);
        self.write(batch)
    }

    /// About how many bytes `range` holds, for balancing ranges on stored bytes (#111 / S-03). The default sums its keys
    /// and values exactly; RocksDB answers from its file index instead.
    fn approximate_size(&self, range: &KeyRange) -> StorageResult<u64> {
        let mut bytes = 0;
        for item in self.scan(range)? {
            let (key, value) = item?;
            bytes += (key.len() + value.len()) as u64;
        }
        Ok(bytes)
    }

    /// Requests reclamation of space occupied by deleted keys in `range`, such as a revoked L2 range (#22 / B-21).
    /// The default implementation does nothing.
    fn compact(&self, _range: &KeyRange) -> StorageResult<()> {
        Ok(())
    }

    /// Checks the whole instance for damage and returns the first failure found (#103 / B-62). The default reads every
    /// record and revision; an adapter with its own verifier runs that first, since reads can miss damage.
    fn verify(&self) -> StorageResult<()> {
        read_all(self)
    }

    /// The span of keys to discard so that the storage `failure` hit leaves the instance, or `None` when the adapter
    /// cannot name one and the whole instance must be rebuilt. Only an adapter that can [`StorageEngine::discard`] names
    /// one.
    fn damaged(&self, _failure: &StorageError) -> Option<KeyRange> {
        None
    }

    /// Physically removes `range`'s storage, including any damaged file inside it, and its records. Revisions stay.
    fn discard(&self, _range: &KeyRange) -> StorageResult<()> {
        Err(StorageError::Unsupported(ErrorContext {
            engine: "storage",
            instance: String::new(),
            file: None,
            partition: None,
            detail: "this engine cannot discard part of itself".into(),
        }))
    }
}

/// Opens a local storage instance under `data_dir/name`: RocksDB in normal builds, simulated storage under `madsim`.
pub fn open_local(data_dir: &Path, name: &str) -> StorageResult<Arc<dyn StorageEngine>> {
    open_with(data_dir, name, false)
}

/// [`open_local`] for a durable log that nothing can refill (#106 / B-65): it refuses to open on a
/// record that fails its checksum, instead of dropping it.
pub fn open_log(data_dir: &Path, name: &str) -> StorageResult<Arc<dyn StorageEngine>> {
    open_with(data_dir, name, true)
}

#[cfg_attr(madsim, allow(unused_variables))] // simulated storage never drops a damaged record
fn open_with(data_dir: &Path, name: &str, strict: bool) -> StorageResult<Arc<dyn StorageEngine>> {
    #[cfg(not(madsim))]
    {
        let options = rocksdb::RocksDbOptions {
            strict,
            ..Default::default()
        };
        rocksdb::RocksDbAdapter::open(&data_dir.join(name), name, &options)
            .map(|engine| Arc::new(engine) as Arc<dyn StorageEngine>)
    }
    #[cfg(madsim)]
    {
        Ok(crate::sim::engine(data_dir, name))
    }
}

/// Reads every record and revision of `engine`, returning the first failure.
pub fn read_all(engine: &(impl StorageEngine + ?Sized)) -> StorageResult<()> {
    for entry in engine.scan(&KeyRange::all())? {
        entry?;
    }
    engine.snapshot()?.revisions().map(drop)
}

#[cfg(test)]
#[path = "../tests/unit/storage.rs"]
mod tests;
