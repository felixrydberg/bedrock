//! The optional per-node L1 (#94 / B-46, `cdn.md` Core Principle 4): verified artifact bytes in memory, least recently
//! used evicted first, never replicated and lost on restart. It is a separate [`CacheStorage`] from the node's L2 cache
//! and only retrieval reads it, so its evictions never touch L2 and its copies never count as replicas.

use std::sync::Mutex;

use async_trait::async_trait;
use bedrock_lib::storage::StorageResult;
use bytes::Bytes;
use lru::LruCache;

use super::{Body, CacheStorage, Hash, body, collect};

/// At most `capacity` bytes of artifacts. An artifact larger than the whole capacity is not kept, and evicts nothing.
pub struct L1 {
    capacity: u64,
    /// The artifacts, most recently used first, and their total size.
    entries: Mutex<(LruCache<Hash, Bytes>, u64)>,
}

impl L1 {
    pub fn new(capacity: u64) -> Self {
        L1 {
            capacity,
            entries: Mutex::new((LruCache::unbounded(), 0)),
        }
    }
}

#[async_trait]
impl CacheStorage for L1 {
    async fn put(&self, hash: &Hash, body: Body) -> StorageResult<()> {
        let bytes = collect(body).await?;
        let size = bytes.len() as u64;
        if size > self.capacity {
            return Ok(());
        }
        let mut entries = self.entries.lock().unwrap();
        let (cache, used) = &mut *entries;
        // Content-addressed: a repeated put only counts as a use.
        if cache.get(hash).is_some() {
            return Ok(());
        }
        while *used + size > self.capacity {
            let Some((_, evicted)) = cache.pop_lru() else {
                break;
            };
            *used -= evicted.len() as u64;
        }
        cache.put(*hash, bytes);
        *used += size;
        Ok(())
    }

    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        Ok(self.entries.lock().unwrap().0.get(hash).cloned().map(body))
    }

    async fn contains(&self, hash: &Hash) -> StorageResult<bool> {
        Ok(self.entries.lock().unwrap().0.contains(hash))
    }

    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        let mut entries = self.entries.lock().unwrap();
        let (cache, used) = &mut *entries;
        if let Some(bytes) = cache.pop(hash) {
            *used -= bytes.len() as u64;
        }
        Ok(())
    }

    /// Lost on restart, unlike the L2 adapters'.
    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
        let mut listed: Vec<(Hash, u64)> = self
            .entries
            .lock()
            .unwrap()
            .0
            .iter()
            .map(|(hash, bytes)| (*hash, bytes.len() as u64))
            .collect();
        listed.sort();
        Ok(listed)
    }

    fn usage(&self) -> StorageResult<u64> {
        Ok(self.entries.lock().unwrap().1)
    }
}
