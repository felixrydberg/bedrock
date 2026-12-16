//! Artifacts in memory, as a cache or an origin, for tests and simulation.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;

use async_trait::async_trait;
use bedrock_lib::storage::StorageResult;
use bytes::Bytes;

use super::{BUDGET, Body, CacheStorage, Hash, Manifest, Origin, body, collect};

#[derive(Default)]
pub struct Memory(pub Mutex<BTreeMap<Hash, Bytes>>);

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
        let artifacts = artifacts.iter().map(|a| (Hash::of(a), (*a).clone()));
        Memory(Mutex::new(artifacts.collect()))
    }
}

#[async_trait]
impl Origin for Memory {
    async fn put(&self, hash: &Hash, bytes: Bytes) -> StorageResult<()> {
        self.0.lock().unwrap().insert(*hash, bytes);
        Ok(())
    }
    /// Refuses an artifact over the budget, as S3 does.
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        let bytes = self.0.lock().unwrap().get(hash).cloned();
        match bytes {
            Some(bytes) if bytes.len() as u64 > BUDGET => Err(bedrock_lib::cdn::over_budget(hash)),
            bytes => Ok(bytes),
        }
    }
    async fn get_range(&self, hash: &Hash, range: Range<u64>) -> StorageResult<Option<Body>> {
        let bytes = self.0.lock().unwrap().get(hash).cloned();
        Ok(bytes.map(|bytes| {
            let end = (range.end as usize).min(bytes.len());
            body(bytes.slice((range.start as usize).min(end)..end))
        }))
    }
    /// Every artifact has one, as those S3 stored since #96 / B-49 do.
    async fn manifest(&self, hash: &Hash) -> StorageResult<Option<Manifest>> {
        Ok(self.0.lock().unwrap().get(hash).map(|b| Manifest::of(b)))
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
    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        Ok(self.0.lock().unwrap().get(hash).map(|b| b.len() as u64))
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

/// The simulation's faulty artifact cache (#85 / B-59), which `bedrock-lib` defines without this trait.
#[cfg(madsim)]
#[async_trait]
impl CacheStorage for bedrock_lib::storage::sim::SimArtifacts {
    async fn put(&self, hash: &Hash, body: Body) -> StorageResult<()> {
        bedrock_lib::storage::sim::SimArtifacts::put(self, hash, collect(body).await?).await
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Body>> {
        Ok(bedrock_lib::storage::sim::SimArtifacts::get(self, hash)
            .await?
            .map(body))
    }
    async fn get_range(&self, hash: &Hash, range: Range<u64>) -> StorageResult<Option<Bytes>> {
        bedrock_lib::storage::sim::SimArtifacts::get_range(self, hash, range).await
    }
    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        Ok(bedrock_lib::storage::sim::SimArtifacts::size(self, hash))
    }
    /// Only of a large artifact, as the filesystem cache keeps.
    async fn manifest(&self, hash: &Hash) -> StorageResult<Option<Manifest>> {
        let manifest = bedrock_lib::storage::sim::SimArtifacts::manifest(self, hash).await?;
        Ok(manifest.filter(|manifest| manifest.size > BUDGET))
    }
    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        bedrock_lib::storage::sim::SimArtifacts::delete(self, hash);
        Ok(())
    }
    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
        Ok(bedrock_lib::storage::sim::SimArtifacts::inventory(self))
    }
    fn usage(&self) -> StorageResult<u64> {
        let inventory = bedrock_lib::storage::sim::SimArtifacts::inventory(self);
        Ok(inventory.iter().map(|(_, size)| size).sum())
    }
}
