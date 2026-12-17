//! The Foyer [`CacheStorage`]: Foyer's memory and disk tiers hold artifact bytes, and one small file per artifact under
//! `inventory/` lists them, since Foyer cannot list its keys. Foyer recovers its disk tier on open and the inventory is
//! reread, so both survive a restart.
//!
//! Foyer may drop an entry at any time (eviction, a full flush queue, a crash before its write) and reports no disk
//! evictions; a miss, or listing the inventory, then drops the artifact's record too. Only listed artifacts are served:
//! Foyer may still return an entry whose deletion it has only queued, or one whose inventory file was lost.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use bedrock_lib::storage::{ErrorContext, StorageError, StorageResult};
use bytes::Bytes;
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, PsyncIoEngineConfig, RecoverMode,
};

use tokio_stream::StreamExt;

use super::{BUDGET, Body, CacheStorage, Hash, body};

pub struct Foyer {
    cache: HybridCache<Vec<u8>, Bytes>,
    dir: PathBuf,
    inventory: Mutex<BTreeMap<Hash, u64>>,
}

fn failed(hash: Option<&Hash>, error: impl std::fmt::Display) -> StorageError {
    StorageError::IoError(ErrorContext {
        engine: "foyer",
        instance: "cdn".into(),
        file: None,
        partition: hash.map(|hash| format!("artifact {hash}")),
        detail: error.to_string(),
    })
}

impl Foyer {
    /// Opens the cache under `dir`, with `memory_mb` MiB in memory and `disk_mb` MiB on disk.
    // Foyer's 16 MiB default block size bounds what reaches disk; `put` keeps only artifacts within the 8 MiB budget.
    pub async fn open(dir: &Path, memory_mb: u64, disk_mb: u64) -> StorageResult<Self> {
        let inventory = dir.join("inventory");
        let data = dir.join("foyer");
        for dir in [&inventory, &data] {
            fs::create_dir_all(dir).map_err(|e| failed(None, e))?;
        }
        let device = FsDeviceBuilder::new(&data)
            .with_capacity((disk_mb << 20) as usize)
            .build()
            .map_err(|e| failed(None, e))?;
        // Queued for disk as inserted, not when the memory tier evicts it (#84 / B-36). `put` returns before the write
        // lands, so a crash or restart keeps only the copies whose writes finished; the rest are refetched.
        let cache = HybridCacheBuilder::new()
            .with_name("cdn_artifacts")
            .with_policy(HybridCachePolicy::WriteOnInsertion)
            .memory((memory_mb << 20) as usize)
            .with_weighter(|_, value: &Bytes| value.len())
            .storage()
            .with_io_engine_config(PsyncIoEngineConfig::new())
            .with_engine_config(BlockEngineConfig::new(device))
            .with_recover_mode(RecoverMode::Quiet)
            .build()
            .await
            .map_err(|e| failed(None, e))?;
        let mut listed = BTreeMap::new();
        for entry in fs::read_dir(&inventory).map_err(|e| failed(None, e))? {
            let path = entry.map_err(|e| failed(None, e))?.path();
            let record = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(Hash::parse);
            // A failed read is an I/O error; only contents that do not decode mark a torn record.
            let contents = fs::read(&path).map_err(|e| failed(None, e))?;
            let size = std::str::from_utf8(&contents)
                .ok()
                .and_then(|size| size.parse().ok());
            match record.zip(size) {
                Some((hash, size)) => {
                    listed.insert(hash, size);
                }
                // A record torn by a crash; the artifact is refetched if Foyer lost it too.
                None => fs::remove_file(&path).map_err(|e| failed(None, e))?,
            }
        }
        Ok(Foyer {
            cache,
            dir: inventory,
            inventory: Mutex::new(listed),
        })
    }

    /// Flushes the memory tier to disk, so a reopened cache still has it.
    pub async fn close(&self) -> StorageResult<()> {
        self.cache.close().await.map_err(|e| failed(None, e))
    }

    /// Drops the artifact's record, and its entry if `remove`; otherwise only while Foyer still lacks it, since `put`
    /// publishes under the same lock. The entry stays listed until its file is gone, so a failed removal is retried.
    fn forget(&self, hash: &Hash, remove: bool) -> StorageResult<()> {
        let mut inventory = self
            .inventory
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !remove && self.cache.contains(&hash.0[..]) {
            return Ok(());
        }
        if inventory.contains_key(hash) {
            match fs::remove_file(self.dir.join(hash.to_string())) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(failed(Some(hash), e));
                }
                _ => {
                    inventory.remove(hash);
                }
            }
        }
        if remove {
            self.cache.remove(&hash.0[..]);
        }
        Ok(())
    }

    /// The listed artifacts Foyer still holds. Foyer reports no disk evictions, so records of artifacts it dropped
    /// are forgotten here.
    fn held(&self) -> StorageResult<BTreeMap<Hash, u64>> {
        let listed = self
            .inventory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut held = BTreeMap::new();
        for (hash, size) in listed {
            if self.cache.contains(&hash.0[..]) {
                held.insert(hash, size);
            } else {
                self.forget(&hash, false)?;
            }
        }
        Ok(held)
    }
}

#[async_trait]
impl CacheStorage for Foyer {
    /// Foyer holds whole values, so an artifact over [`BUDGET`] is dropped, as any cache may drop one (#96 / B-49).
    async fn put(&self, hash: &Hash, mut body: Body) -> StorageResult<()> {
        let mut all = Vec::new();
        while let Some(piece) = body.next().await {
            all.extend_from_slice(&piece?);
            if all.len() as u64 > BUDGET {
                return Ok(());
            }
        }
        let bytes = Bytes::from(all);
        let size = bytes.len() as u64;
        // ponytail: one lock serializes puts and record cleanup; per-hash locks if put throughput matters.
        let mut inventory = self
            .inventory
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.cache.insert(hash.0.to_vec(), bytes);
        // ponytail: not fsynced; a crash loses only the listing, and Foyer may lose the bytes anyway.
        fs::write(self.dir.join(hash.to_string()), size.to_string())
            .map_err(|e| failed(Some(hash), e))?;
        inventory.insert(*hash, size);
        Ok(())
    }

    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        if !self
            .inventory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(hash)
        {
            return Ok(None);
        }
        match self.cache.get(&hash.0[..]).await {
            Ok(Some(entry)) => Ok(Some(body(entry.value().clone()))),
            Ok(None) => {
                self.forget(hash, false)?;
                Ok(None)
            }
            Err(e) => Err(failed(Some(hash), e)),
        }
    }

    /// Listed and still in Foyer, as `get` serves.
    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        let inventory = self
            .inventory
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(inventory
            .get(hash)
            .copied()
            .filter(|_| self.cache.contains(&hash.0[..])))
    }

    fn largest(&self) -> u64 {
        BUDGET
    }

    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        self.forget(hash, true)
    }

    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
        Ok(self.held()?.into_iter().collect())
    }

    // ponytail: both scan the inventory against Foyer's index on each call; keep a running total if callers poll often.
    fn usage(&self) -> StorageResult<u64> {
        Ok(self.held()?.values().sum())
    }
}
