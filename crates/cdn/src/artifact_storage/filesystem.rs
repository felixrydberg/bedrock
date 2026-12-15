//! The filesystem [`CacheStorage`] (#95 / B-47): one plain file per artifact under `files/`, named by its SHA-256.
//!
//! A put streams into a file of its own under `tmp/`, fsyncs it and renames it into place, so a crash or a failed
//! body leaves either the whole artifact or nothing listed; opening clears `tmp/`. Opening also scans `files/` and
//! hashes every file, dropping any whose contents no longer match its name, so the inventory lists only verified
//! artifacts. Artifacts past the capacity are evicted oldest-written first. Reads stream in [`CHUNK`]s and ranges read
//! only their bytes (#96 / B-49), so no artifact is held whole. The scan and each put also build the [`Manifest`] of an
//! artifact over [`BUDGET`] from the bytes they hash, so a range of it is checked without S3.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use bedrock_lib::cdn::Chunker;
use bedrock_lib::storage::{ErrorContext, StorageError, StorageResult};
use bytes::Bytes;
use tokio_stream::StreamExt;

use super::{BUDGET, Body, CHUNK, CacheStorage, Hash, Manifest};

pub struct Filesystem {
    files: PathBuf,
    tmp: PathBuf,
    capacity: u64,
    held: Mutex<Held>,
}

/// The listed artifacts: size and write order of each, their total size, and the manifests of those over the budget.
// ponytail: manifests stay in memory, 32 bytes per MiB cached (32 MiB for 1 TiB); write them beside the files if that
// shows.
#[derive(Default)]
struct Held {
    artifacts: BTreeMap<Hash, (u64, u64)>,
    by_age: BTreeMap<u64, Hash>,
    manifests: BTreeMap<Hash, Manifest>,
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

    /// Lists an artifact whose bytes `manifest` was built from, keeping the manifest if they match `hash` and are over
    /// the budget.
    fn insert_built(&mut self, hash: Hash, manifest: Manifest) {
        self.insert(hash, manifest.size);
        self.insert_built_manifest(hash, manifest);
    }

    fn insert_built_manifest(&mut self, hash: Hash, manifest: Manifest) {
        if manifest.sha256 == hash && manifest.size > BUDGET {
            self.manifests.insert(hash, manifest);
        }
    }

    fn remove(&mut self, hash: &Hash) {
        if let Some((age, size)) = self.artifacts.remove(hash) {
            self.by_age.remove(&age);
            self.total -= size;
        }
        self.manifests.remove(hash);
    }
}

/// A put's file under `tmp/`, removed when the put ends however it ends: once renamed into place it is already gone.
struct Tmp(PathBuf);

impl Drop for Tmp {
    fn drop(&mut self) {
        // Best effort: the next open clears `tmp/` anyway.
        let _ = remove(&self.0);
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
            let mut chunker = Chunker::default();
            std::io::copy(
                &mut File::open(&path).map_err(|e| failed(named.as_ref(), e))?,
                &mut chunker,
            )
            .map_err(|e| failed(named.as_ref(), e))?;
            let manifest = chunker.finish();
            match named {
                Some(hash) if manifest.sha256 == hash => {
                    let written = entry
                        .metadata()
                        .and_then(|m| m.modified())
                        .map_err(|e| failed(Some(&hash), e))?;
                    found.push((written, hash, manifest));
                }
                _ => {
                    tracing::warn!(?path, "dropping a cached artifact that fails verification");
                    remove(&path).map_err(|e| failed(named.as_ref(), e))?;
                }
            }
        }
        // Oldest first, so eviction order survives a restart.
        found.sort_by_key(|&(written, hash, _)| (written, hash));
        let mut held = Held::default();
        for (_, hash, manifest) in found {
            held.insert_built(hash, manifest);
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

    /// Writes `body` to `tmp` and syncs it; the manifest of what it wrote, or `None` once it passes the capacity.
    async fn write(
        &self,
        hash: &Hash,
        tmp: &Path,
        mut body: Body,
    ) -> StorageResult<Option<Manifest>> {
        let mut file = File::create(tmp).map_err(|e| failed(Some(hash), e))?;
        let mut chunker = Chunker::default();
        let mut size = 0;
        while let Some(piece) = body.next().await {
            let piece = piece?;
            size += piece.len() as u64;
            // Too large for the whole cache: dropped, as any cache may drop an artifact.
            if size > self.capacity {
                return Ok(None);
            }
            chunker.update(&piece);
            file.write_all(&piece).map_err(|e| failed(Some(hash), e))?;
        }
        file.sync_all().map_err(|e| failed(Some(hash), e))?;
        Ok(Some(chunker.finish()))
    }

    /// Renames `tmp` into `files/`.
    fn commit(&self, hash: &Hash, tmp: &Path) -> std::io::Result<()> {
        fs::rename(tmp, self.files.join(hash.to_string()))?;
        // The rename is durable once the directory is synced.
        #[cfg(unix)]
        File::open(&self.files)?.sync_all()?;
        Ok(())
    }

    /// Lists the artifact as its file is after a failed put: a failed replacement can leave the old file, a failed
    /// directory sync the new one, `built` its manifest. Either is the artifact's bytes, so a manifest of its size, old
    /// or built, is kept.
    fn relist(&self, held: &mut Held, hash: &Hash, built: Option<Manifest>) -> StorageResult<()> {
        let manifest = built.or_else(|| held.manifests.get(hash).cloned());
        held.remove(hash);
        match fs::metadata(self.files.join(hash.to_string())) {
            Ok(metadata) => {
                held.insert(*hash, metadata.len());
                if let Some(manifest) = manifest.filter(|m| m.size == metadata.len()) {
                    held.insert_built_manifest(*hash, manifest);
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(failed(Some(hash), e)),
        }
        Ok(())
    }

    /// Opens the artifact's file, or `None` when it is gone, then no longer listing it.
    fn open_file(&self, hash: &Hash) -> StorageResult<Option<File>> {
        let path = self.files.join(hash.to_string());
        match File::open(&path) {
            Ok(file) => Ok(Some(file)),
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
}

/// Up to `limit` bytes from `file`; empty at its end.
fn read_up_to(file: &mut File, limit: u64) -> std::io::Result<Bytes> {
    let mut piece = Vec::with_capacity(limit.min(CHUNK) as usize);
    file.take(limit).read_to_end(&mut piece)?;
    Ok(piece.into())
}

// ponytail: blocking file I/O on the runtime's threads, as Foyer's inventory does; move it to `spawn_blocking` if
// large artifacts stall other tasks.
#[async_trait]
impl CacheStorage for Filesystem {
    async fn put(&self, hash: &Hash, body: Body) -> StorageResult<()> {
        // A file of its own, so concurrent puts of one artifact never write into one file. Removed if the put fails or
        // is dropped before its rename.
        let tmp = Tmp(self.tmp.join(format!("{hash}.{}", bedrock_lib::uuid())));
        let manifest = match self.write(hash, &tmp.0, body).await {
            Ok(Some(manifest)) => manifest,
            Ok(None) => return Ok(()),
            Err(e) => {
                self.relist(
                    &mut self.held.lock().unwrap_or_else(PoisonError::into_inner),
                    hash,
                    None,
                )?;
                return Err(e);
            }
        };
        // ponytail: one lock serializes commits, evictions and deletes; per-hash locks if put throughput matters.
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        // Rewritten even when listed: a refill replaces a damaged copy that `delete` could not remove.
        held.remove(hash);
        self.evict(&mut held, manifest.size)?;
        if let Err(e) = self.commit(hash, &tmp.0) {
            self.relist(&mut held, hash, Some(manifest))?;
            return Err(failed(Some(hash), e));
        }
        held.insert_built(*hash, manifest);
        Ok(())
    }

    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        let Some(mut file) = self.open_file(hash)? else {
            return Ok(None);
        };
        // The first chunk now, so a file that cannot be read fails here; the rest as the body is polled.
        let first = read_up_to(&mut file, CHUNK).map_err(|e| failed(Some(hash), e))?;
        let hash = *hash;
        let rest = std::iter::from_fn(move || match read_up_to(&mut file, CHUNK) {
            Ok(piece) if piece.is_empty() => None,
            read => Some(read.map_err(|e| failed(Some(&hash), e))),
        });
        let pieces = std::iter::once(Ok(first)).chain(rest);
        Ok(Some(Box::pin(tokio_stream::iter(pieces))))
    }

    async fn get_range(&self, hash: &Hash, range: Range<u64>) -> StorageResult<Option<Bytes>> {
        let Some(mut file) = self.open_file(hash)? else {
            return Ok(None);
        };
        file.seek(SeekFrom::Start(range.start))
            .and_then(|_| read_up_to(&mut file, range.end.saturating_sub(range.start)))
            .map(Some)
            .map_err(|e| failed(Some(hash), e))
    }

    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(held.artifacts.get(hash).map(|&(_, size)| size))
    }

    async fn manifest(&self, hash: &Hash) -> StorageResult<Option<Manifest>> {
        Ok(self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .manifests
            .get(hash)
            .cloned())
    }

    fn largest(&self) -> u64 {
        self.capacity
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
