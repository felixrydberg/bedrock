//! Artifacts in memory, as a cache or an origin, for tests and simulation. As an origin it is a versioned bucket
//! (#92 / B-44): every put adds a version, numbered from 1, stamped with the runtime clock.

use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use bedrock_lib::storage::StorageResult;
use bytes::Bytes;

use super::{Body, CacheStorage, Hash, Origin, body, collect};
use bedrock_lib::cdn::Version;
use tokio::time::Instant;

#[derive(Default)]
pub struct Memory(pub Mutex<BTreeMap<Hash, Bytes>>, Mutex<Versions>);

/// Each stored artifact's versions, oldest first, and the next version's number.
#[derive(Default)]
struct Versions(BTreeMap<Hash, Vec<(u64, Instant)>>, u64);

impl Versions {
    fn add(&mut self, hash: &Hash) {
        self.1 += 1;
        let version = (self.1, bedrock_lib::monotonic_now());
        self.0.entry(*hash).or_default().push(version);
    }
}

#[cfg(madsim)]
thread_local! {
    static SHARED: std::sync::Arc<Memory> = std::sync::Arc::default();
}

impl Memory {
    /// The bucket every node of this simulation shares, as they would share S3. Each seed runs on a fresh thread.
    #[cfg(madsim)]
    pub fn shared() -> std::sync::Arc<Self> {
        SHARED.with(Clone::clone)
    }

    /// Holding `artifacts`, each under its SHA-256.
    pub fn with(artifacts: &[&Bytes]) -> Self {
        let memory = Memory::default();
        for artifact in artifacts {
            let hash = Hash::of(artifact);
            memory.0.lock().unwrap().insert(hash, (*artifact).clone());
            memory.1.lock().unwrap().add(&hash);
        }
        memory
    }

    /// How many versions of `hash` the bucket holds.
    pub fn versions(&self, hash: &Hash) -> usize {
        self.1.lock().unwrap().0.get(hash).map_or(0, Vec::len)
    }
}

#[async_trait]
impl Origin for Memory {
    async fn put(&self, hash: &Hash, bytes: Bytes) -> StorageResult<()> {
        self.0.lock().unwrap().insert(*hash, bytes);
        self.1.lock().unwrap().add(hash);
        Ok(())
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        Ok(self.0.lock().unwrap().get(hash).cloned())
    }
    async fn head(&self, hash: &Hash) -> StorageResult<Option<Version>> {
        let versions = self.1.lock().unwrap();
        Ok(versions
            .0
            .get(hash)
            .and_then(|all| all.last())
            .map(|(id, at)| Version {
                id: Some(id.to_string()),
                age: bedrock_lib::monotonic_now().saturating_duration_since(*at),
            }))
    }
    async fn delete_version(&self, hash: &Hash, id: &str) -> StorageResult<()> {
        let mut versions = self.1.lock().unwrap();
        if let Some(all) = versions.0.get_mut(hash) {
            all.retain(|(version, _)| version.to_string() != id);
            if all.is_empty() {
                versions.0.remove(hash);
                self.0.lock().unwrap().remove(hash);
            }
        }
        Ok(())
    }
    async fn list(&self) -> StorageResult<Vec<Hash>> {
        Ok(self.1.lock().unwrap().0.keys().copied().collect())
    }
}

#[async_trait]
impl CacheStorage for Memory {
    async fn put(&self, hash: &Hash, body: Body) -> StorageResult<()> {
        let bytes = collect(body).await?;
        self.0.lock().unwrap().insert(*hash, bytes);
        Ok(())
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        Ok(self.0.lock().unwrap().get(hash).cloned().map(body))
    }
    async fn contains(&self, hash: &Hash) -> StorageResult<bool> {
        Ok(self.0.lock().unwrap().contains_key(hash))
    }
    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        self.0.lock().unwrap().remove(hash);
        Ok(())
    }
    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
        let artifacts = self.0.lock().unwrap();
        Ok(artifacts
            .iter()
            .map(|(h, b)| (*h, b.len() as u64))
            .collect())
    }
    fn usage(&self) -> StorageResult<u64> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .values()
            .map(|b| b.len() as u64)
            .sum())
    }
}
