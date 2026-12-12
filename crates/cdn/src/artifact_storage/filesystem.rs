//! The filesystem [`CacheStorage`] (#95 / B-47): one plain file per artifact under `files/`, named by its SHA-256.
//!
//! A put writes `tmp/{hash}`, fsyncs it and renames it into place, so a crash leaves either the whole artifact or
//! nothing listed; opening clears `tmp/`. Opening also scans `files/` and hashes every file, dropping any whose
//! contents no longer match its name, so the inventory lists only verified artifacts. Artifacts past the capacity are
//! evicted oldest-written first.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use bedrock_lib::storage::{ErrorContext, StorageError, StorageResult};
use bytes::Bytes;

use super::{CacheStorage, Hash};

pub struct Filesystem {
    files: PathBuf,
    tmp: PathBuf,
    capacity: u64,
    held: Mutex<Held>,
}

/// The listed artifacts: size and write order of each, and their total size.
#[derive(Default)]
struct Held {
    artifacts: BTreeMap<Hash, (u64, u64)>,
    by_age: BTreeMap<u64, Hash>,
    next: u64,
    total: u64,
}

impl Held {
    fn insert(&mut self, hash: Hash, size: u64) {
        self.artifacts.insert(hash, (self.next, size));
        self.by_age.insert(self.next, hash);
        self.next += 1;
        self.total += size;
    }

    fn remove(&mut self, hash: &Hash) {
        if let Some((age, size)) = self.artifacts.remove(hash) {
            self.by_age.remove(&age);
            self.total -= size;
        }
    }
}

fn failed(hash: Option<&Hash>, error: impl std::fmt::Display) -> StorageError {
    StorageError::IoError(ErrorContext {
        engine: "filesystem",
        instance: "cdn".into(),
        file: None,
        partition: hash.map(|hash| format!("artifact {hash}")),
        detail: error.to_string(),
    })
}

/// Removes `path`; an absent one is already removed.
fn remove(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

impl Filesystem {
    /// Opens the cache under `dir`, holding at most `capacity_mb` MiB, after verifying every artifact already there.
    // ponytail: the scan reads the whole cache once per start (about 10 s per 10 GB); persist verification times if
    // starts get slow.
    pub fn open(dir: &Path, capacity_mb: u64) -> StorageResult<Self> {
        let files = dir.join("files");
        let tmp = dir.join("tmp");
        for dir in [&files, &tmp] {
            fs::create_dir_all(dir).map_err(|e| failed(None, e))?;
        }
        // Writes a crash interrupted before their rename.
        for entry in fs::read_dir(&tmp).map_err(|e| failed(None, e))? {
            remove(&entry.map_err(|e| failed(None, e))?.path()).map_err(|e| failed(None, e))?;
        }
        let mut found = Vec::new();
        for entry in fs::read_dir(&files).map_err(|e| failed(None, e))? {
            let entry = entry.map_err(|e| failed(None, e))?;
            let path = entry.path();
            let named = entry.file_name().to_str().and_then(Hash::parse);
            // A failed read is an I/O error; only contents that do not match their name are damage.
            let bytes = fs::read(&path).map_err(|e| failed(named.as_ref(), e))?;
            match named {
                Some(hash) if Hash::of(&bytes) == hash => {
                    let written = entry
                        .metadata()
                        .and_then(|m| m.modified())
                        .map_err(|e| failed(Some(&hash), e))?;
                    found.push((written, hash, bytes.len() as u64));
                }
                _ => {
                    tracing::warn!(?path, "dropping a cached artifact that fails verification");
                    remove(&path).map_err(|e| failed(named.as_ref(), e))?;
                }
            }
        }
        // Oldest first, so eviction order survives a restart.
        found.sort();
        let mut held = Held::default();
        for (_, hash, size) in found {
            held.insert(hash, size);
        }
        let cache = Filesystem {
            files,
            tmp,
            capacity: capacity_mb << 20,
            held: Mutex::new(Held::default()),
        };
        // A lowered capacity applies at once.
        cache.evict(&mut held, 0)?;
        *cache.held.lock().unwrap_or_else(PoisonError::into_inner) = held;
        Ok(cache)
    }

    /// Evicts the oldest artifacts until `incoming` more bytes fit.
    fn evict(&self, held: &mut Held, incoming: u64) -> StorageResult<()> {
        while held.total + incoming > self.capacity {
            let Some((_, &hash)) = held.by_age.first_key_value() else {
                break;
            };
            remove(&self.files.join(hash.to_string())).map_err(|e| failed(Some(&hash), e))?;
            held.remove(&hash);
        }
        Ok(())
    }

    /// Writes `bytes` to `tmp/`, syncs them and renames them into `files/`.
    fn write(&self, hash: &Hash, bytes: &[u8]) -> std::io::Result<()> {
        let name = hash.to_string();
        let tmp = self.tmp.join(&name);
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&tmp, self.files.join(name))?;
        // The rename is durable once the directory is synced.
        #[cfg(unix)]
        File::open(&self.files)?.sync_all()?;
        Ok(())
    }
}

// ponytail: blocking file I/O on the runtime's threads, as Foyer's inventory does; move it to `spawn_blocking` if
// large artifacts stall other tasks.
#[async_trait]
impl CacheStorage for Filesystem {
    async fn put(&self, hash: &Hash, bytes: Bytes) -> StorageResult<()> {
        let size = bytes.len() as u64;
        // Too large for the whole cache: dropped, as any cache may drop an artifact.
        if size > self.capacity {
            return Ok(());
        }
        // ponytail: one lock serializes puts, evictions and deletes; per-hash locks if put throughput matters.
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        // Rewritten even when listed: a refill replaces a damaged copy that `delete` could not remove.
        held.remove(hash);
        self.evict(&mut held, size)?;
        if let Err(e) = self.write(hash, &bytes) {
            // Best effort: the next open clears `tmp/` anyway.
            let _ = remove(&self.tmp.join(hash.to_string()));
            // A failed replacement can leave the old file; a failed directory sync leaves the new one.
            match fs::metadata(self.files.join(hash.to_string())) {
                Ok(metadata) => held.insert(*hash, metadata.len()),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(failed(Some(hash), e)),
            }
            return Err(failed(Some(hash), e));
        }
        held.insert(*hash, size);
        Ok(())
    }

    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        let path = self.files.join(hash.to_string());
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes.into())),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // Removed outside the cache: stop listing it. Rechecked under the lock, which a put holds until its
                // file is in place and listed.
                let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
                match fs::metadata(&path) {
                    Err(e) if e.kind() == ErrorKind::NotFound => held.remove(hash),
                    Err(e) => return Err(failed(Some(hash), e)),
                    Ok(_) => {}
                }
                Ok(None)
            }
            Err(e) => Err(failed(Some(hash), e)),
        }
    }

    async fn contains(&self, hash: &Hash) -> StorageResult<bool> {
        Ok(self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .artifacts
            .contains_key(hash))
    }

    /// The artifact stays listed until its file is gone, so a failed removal is retried.
    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        remove(&self.files.join(hash.to_string())).map_err(|e| failed(Some(hash), e))?;
        held.remove(hash);
        Ok(())
    }

    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(held
            .artifacts
            .iter()
            .map(|(hash, &(_, size))| (*hash, size))
            .collect())
    }

    fn usage(&self) -> StorageResult<u64> {
        Ok(self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .total)
    }
}
