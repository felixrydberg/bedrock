//! Artifacts in memory, as a cache or an origin, for tests and simulation. As an origin it is a versioned bucket
//! (#92 / B-44): every put adds a version of the artifact and of its manifest, numbered from 1 and stamped with the runtime
//! clock.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;

use async_trait::async_trait;
use bedrock_lib::storage::StorageResult;
use bytes::Bytes;

use super::{BUDGET, Body, CacheStorage, Hash, Manifest, Object, Origin, body, collect};
use bedrock_lib::cdn::{Listing, Version};
use tokio::time::Instant;

#[derive(Default)]
pub struct Memory(pub Mutex<BTreeMap<Hash, Bytes>>, Mutex<Versions>);

/// Each stored object's versions, oldest first, and the last version's number. An artifact and its manifest put together
/// share theirs. Then the manifests of artifacts whose bytes were deleted, as a manifest may outlive them.
#[derive(Default)]
struct Versions(
    BTreeMap<Object, Vec<(u64, Instant)>>,
    u64,
    BTreeMap<Hash, Manifest>,
);

impl Versions {
    fn add(&mut self, objects: &[Object]) {
        self.1 += 1;
        let version = (self.1, bedrock_lib::monotonic_now());
        for object in objects {
            self.0.entry(*object).or_default().push(version);
        }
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
            memory.1.lock().unwrap().add(&Object::of(hash));
        }
        memory
    }

    /// How many versions of `hash` the bucket holds, and of its manifest.
    pub fn versions(&self, hash: &Hash) -> [usize; 2] {
        let versions = self.1.lock().unwrap();
        Object::of(*hash).map(|object| versions.0.get(&object).map_or(0, Vec::len))
    }

    /// What a publish of `hash` that died after its manifest leaves.
    pub fn put_manifest(&self, hash: &Hash) {
        self.1.lock().unwrap().add(&[Object::Manifest(*hash)]);
    }
}

#[async_trait]
impl Origin for Memory {
    async fn put(&self, hash: &Hash, _: u64, body: Body) -> StorageResult<()> {
        let bytes = bedrock_lib::cdn::collect(body).await?;
        self.0.lock().unwrap().insert(*hash, bytes);
        self.1.lock().unwrap().add(&Object::of(*hash));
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
    /// Built from the bytes, or kept from when they were deleted, while a version of it is stored.
    async fn manifest(&self, hash: &Hash) -> StorageResult<Option<Manifest>> {
        let versions = self.1.lock().unwrap();
        if !versions.0.contains_key(&Object::Manifest(*hash)) {
            return Ok(None);
        }
        let bytes = self.0.lock().unwrap().get(hash).cloned();
        Ok(bytes
            .map(|bytes| Manifest::of(&bytes))
            .or_else(|| versions.2.get(hash).cloned()))
    }
    async fn head(&self, object: &Object) -> StorageResult<Option<Version>> {
        let versions = self.1.lock().unwrap();
        Ok(versions
            .0
            .get(object)
            .and_then(|all| all.last())
            .map(|(id, _)| Version {
                id: Some(id.to_string()),
            }))
    }
    async fn delete_version(&self, object: &Object, id: &str) -> StorageResult<()> {
        let mut versions = self.1.lock().unwrap();
        if let Some(all) = versions.0.get_mut(object) {
            all.retain(|(version, _)| version.to_string() != id);
            if all.is_empty() {
                versions.0.remove(object);
                if let Object::Artifact(hash) = object
                    && let Some(bytes) = self.0.lock().unwrap().remove(hash)
                {
                    versions.2.insert(*hash, Manifest::of(&bytes));
                }
            }
        }
        Ok(())
    }
    fn list(&self) -> Listing<'_> {
        let now = bedrock_lib::monotonic_now();
        let versions = self.1.lock().unwrap();
        let listed: Vec<_> = versions
            .0
            .iter()
            .filter_map(|(object, all)| {
                Some(Ok((*object, now.saturating_duration_since(all.last()?.1))))
            })
            .collect();
        Box::pin(tokio_stream::iter(listed))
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
