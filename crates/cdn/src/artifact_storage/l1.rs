//! The optional per-node L1 (#94 / B-46, `cdn.md` Core Principle 4): verified artifact bytes in memory, least recently
//! used evicted first, never replicated and lost on restart. It is a separate [`CacheStorage`] from the node's L2 cache
//! and only retrieval reads it, so its evictions never touch L2 and its copies never count as replicas.
//!
//! It knows no ref keys: an artifact released (#92 / B-44), even one collected from S3, may be served by hash until it is
//! evicted here. Nothing is refilled from this copy, and garbage collection looks only at ref keys, so it keeps nothing
//! alive elsewhere.

use std::sync::Mutex;

use async_trait::async_trait;
use bedrock_lib::storage::StorageResult;
use bytes::Bytes;
use lru::LruCache;
use tokio_stream::StreamExt;

use super::{Body, CacheStorage, Hash, body};

/// At most `capacity` bytes, each artifact charged its size plus [`L1::ENTRY`], so many tiny artifacts cannot hold more
/// memory than that. An artifact that cannot fit in the whole capacity is not kept, and evicts nothing.
pub struct L1 {
    capacity: u64,
    /// The artifacts, most recently used first, and the bytes charged for them.
    entries: Mutex<(LruCache<Hash, Bytes>, u64)>,
}

impl L1 {
    /// What each artifact is charged beyond its bytes: about what its key, list links and index slot take.
    pub const ENTRY: u64 = 128;

    pub fn new(capacity: u64) -> Self {
        L1 {
            capacity,
            entries: Mutex::new((LruCache::unbounded(), 0)),
        }
    }
}

#[async_trait]
impl CacheStorage for L1 {
    async fn put(&self, hash: &Hash, mut body: Body) -> StorageResult<()> {
        let bytes = match body.next().await {
            None => {
                if Self::ENTRY > self.capacity {
                    return Ok(());
                }
                Bytes::new()
            }
            Some(first) => {
                let first = first?;
                if first.len() as u64 + Self::ENTRY > self.capacity {
                    return Ok(());
                }
                match body.next().await {
                    None => first,
                    Some(second) => {
                        let second = second?;
                        let len = first.len() + second.len();
                        if len as u64 + Self::ENTRY > self.capacity {
                            return Ok(());
                        }
                        let mut all = Vec::with_capacity(len);
                        all.extend_from_slice(&first);
                        all.extend_from_slice(&second);
                        while let Some(piece) = body.next().await {
                            let piece = piece?;
                            // Checked as it streams, so a body too large to keep is never buffered.
                            if (all.len() + piece.len()) as u64 + Self::ENTRY > self.capacity {
                                return Ok(());
                            }
                            all.extend_from_slice(&piece);
                        }
                        Bytes::from(all)
                    }
                }
            }
        };
        let size = bytes.len() as u64 + Self::ENTRY;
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
            *used -= evicted.len() as u64 + Self::ENTRY;
        }
        cache.put(*hash, bytes);
        *used += size;
        Ok(())
    }

    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        Ok(self.entries.lock().unwrap().0.get(hash).cloned().map(body))
    }

    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        let entries = self.entries.lock().unwrap();
        Ok(entries.0.peek(hash).map(|bytes| bytes.len() as u64))
    }

    fn largest(&self) -> u64 {
        self.capacity.saturating_sub(Self::ENTRY)
    }

    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        let mut entries = self.entries.lock().unwrap();
        let (cache, used) = &mut *entries;
        if let Some(bytes) = cache.pop(hash) {
            *used -= bytes.len() as u64 + Self::ENTRY;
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
        // The artifacts' own bytes, as the contract counts them.
        let entries = self.entries.lock().unwrap();
        Ok(entries.1 - entries.0.len() as u64 * Self::ENTRY)
    }
}
