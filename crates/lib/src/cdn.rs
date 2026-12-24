//! The `cdn` dataset's records and its publish client, shared by `bedrock-cdn` and its callers (`cdn.md` §3,
//! `feature-drafts.md` §4 decisions 14 and 17). They live here because the deploy control plane (B-50) cannot depend on
//! `bedrock-cdn`.
//!
//! | Key | Value | Placed by |
//! |---|---|---|
//! | `path/{deployment_id}/{path}` | [`PathRow`] | the normal `(dataset, namespace, key)` hash |
//! | `ref/{sha256}/{deployment_id}` | empty | the artifact's content hash ([`crate::placement::hash_of`]) |
//!
//! Namespaces and deployment IDs are opaque to the CDN. A deployment ID is any non-empty string without `/`, so a key
//! has one parse; the path is the rest of the key.
//!
//! [`Publisher`] (#81 / B-33) uploads a deployment's artifacts, then writes its ref keys and path rows in bulks (B-09c).
//! Ref keys commit before path rows and path rows are deleted before ref keys, so a visible path row's artifact is always
//! stored and retained. Every step writes the same objects and keys on a rerun, so a killed publish or release converges
//! when run again.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::http::StatusCode;
use futures_util::stream::{self, BoxStream, StreamExt};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio_stream::Stream;
use tonic::{Code, Status};

use crate::client::{Client, Location, targeted};
use crate::datasets::capabilities::CDN;
use crate::replication::materialized::validate_scope;
use crate::replication::writer::{CommitError, Write, Writer, encoded_change_len};
use crate::replication::{self, Operation};
use crate::storage::{ErrorContext, StorageError, StorageResult};
use crate::transport::Class;
use crate::transport::tls::Tls;

/// The retention ID of compiled Worker output cached under `key` (#99 / B-48), `c` and 64 hex digits: Compute publishes
/// and reads it as ordinary artifacts in the deployments' namespace. [`crate::deploy`] refuses it as a deployment ID, so
/// no deployment names an entry and no Gateway serves one.
pub fn compiled_id(key: &Hash) -> String {
    format!("c{key}")
}

/// Whether `id` is a [`compiled_id`].
pub fn is_compiled_id(id: &str) -> bool {
    id.strip_prefix('c').and_then(Hash::parse).is_some()
}

/// An artifact's name: the SHA-256 of its bytes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Hash(pub [u8; 32]);

impl Hash {
    pub fn of(body: &[u8]) -> Self {
        Hash(Sha256::digest(body).into())
    }

    /// Parses 64 lowercase hex digits, as [`Hash`] displays, S3 keys and inventories spell it.
    pub fn parse(hex: &str) -> Option<Self> {
        let digit = |c: u8| match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        };
        if hex.len() != 64 {
            return None;
        }
        let mut hash = [0; 32];
        for (byte, pair) in hash.iter_mut().zip(hex.as_bytes().chunks(2)) {
            *byte = digit(pair[0])? << 4 | digit(pair[1])?;
        }
        Some(Hash(hash))
    }

    /// Parses a 32-byte SHA-256 from a protobuf `bytes` field.
    pub fn from_proto(bytes: &[u8]) -> Result<Self, Status> {
        bytes
            .try_into()
            .map(Hash)
            .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))
    }
}

/// Parses a protobuf list of 32-byte artifact hashes.
pub fn hashes_of(list: &[Vec<u8>]) -> Result<Vec<Hash>, Status> {
    list.iter().map(|bytes| Hash::from_proto(bytes)).collect()
}

impl fmt::Display for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// Artifacts move and are verified in chunks of this size (#96 / B-49); an artifact's last chunk may be shorter.
pub const CHUNK: u64 = 1 << 20;
/// The most of one artifact a transfer holds in memory (#96 / B-49). A larger artifact is never read whole: it moves
/// chunk by chunk, each checked against its [`Manifest`].
pub const BUDGET: u64 = 8 << 20;

/// An artifact's bytes, or a range of them, as a stream of pieces.
pub type Body = Pin<Box<dyn Stream<Item = StorageResult<Bytes>> + Send>>;

/// The SHA-256 of each [`CHUNK`] of an artifact, stored in S3 beside it (#96 / B-49), so a range can be checked without
/// the whole artifact. S3's checksum metadata guards the manifest itself; a whole read still checks the artifact's own
/// SHA-256. When S3 cannot be read, a holder's copy is used, which only that holder vouches for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub sha256: Hash,
    pub size: u64,
    pub chunks: Vec<Hash>,
}

impl Manifest {
    pub fn of(bytes: &[u8]) -> Self {
        let mut chunker = Chunker::default();
        chunker.update(bytes);
        chunker.finish()
    }

    /// `{version}{sha256}{size as u64 BE}{chunk SHA-256s}`.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER + 32 * self.chunks.len());
        out.push(VERSION);
        out.extend_from_slice(&self.sha256.0);
        out.extend_from_slice(&self.size.to_be_bytes());
        self.chunks.iter().for_each(|c| out.extend_from_slice(&c.0));
        out
    }

    /// The manifest of `sha256`. One naming another artifact, or with a chunk count its size does not give, is malformed.
    pub fn decode(sha256: &Hash, value: &[u8]) -> Result<Self, Malformed> {
        if value.len() < HEADER || value[0] != VERSION {
            return Err(Malformed("manifest header"));
        }
        let named = Hash(value[1..33].try_into().unwrap());
        let size = u64::from_be_bytes(value[33..HEADER].try_into().unwrap());
        let chunks = &value[HEADER..];
        if named != *sha256 || chunks.len() as u64 != 32 * size.div_ceil(CHUNK) {
            return Err(Malformed("manifest does not describe this artifact"));
        }
        Ok(Manifest {
            sha256: named,
            size,
            chunks: chunks
                .chunks(32)
                .map(|c| Hash(c.try_into().unwrap()))
                .collect(),
        })
    }

    /// The bytes of chunk `index`.
    pub fn chunk(&self, index: u64) -> Range<u64> {
        index * CHUNK..((index + 1) * CHUNK).min(self.size)
    }

    /// The chunks that cover `range`.
    pub fn covering(&self, range: &Range<u64>) -> Range<u64> {
        range.start / CHUNK..range.end.div_ceil(CHUNK)
    }

    /// Whether `bytes` are chunk `index`.
    pub fn verify(&self, index: u64, bytes: &[u8]) -> bool {
        let range = self.chunk(index);
        self.chunks.get(index as usize).is_some_and(|hash| {
            bytes.len() as u64 == range.end - range.start && Hash::of(bytes) == *hash
        })
    }
}

/// Builds an artifact's [`Manifest`] from its bytes as they pass, in pieces of any size.
#[derive(Default)]
pub struct Chunker {
    whole: Sha256,
    chunk: Sha256,
    size: u64,
    chunks: Vec<Hash>,
}

impl Chunker {
    pub fn update(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let room = (CHUNK - self.size % CHUNK) as usize;
            let (piece, rest) = bytes.split_at(room.min(bytes.len()));
            self.whole.update(piece);
            self.chunk.update(piece);
            self.size += piece.len() as u64;
            bytes = rest;
            if self.size.is_multiple_of(CHUNK) {
                let chunk = std::mem::take(&mut self.chunk);
                self.chunks.push(Hash(chunk.finalize().into()));
            }
        }
    }

    pub fn finish(mut self) -> Manifest {
        if !self.size.is_multiple_of(CHUNK) {
            self.chunks.push(Hash(self.chunk.finalize().into()));
        }
        Manifest {
            sha256: Hash(self.whole.finalize().into()),
            size: self.size,
            chunks: self.chunks,
        }
    }
}

impl std::io::Write for Chunker {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The bytes a request asks for in an artifact of `size` bytes: `length` from `offset`, `0` meaning to the end, cut at
/// the end. An offset past the last byte is `OUT_OF_RANGE`; offset and length `0` are the whole artifact, even if empty.
pub fn span(offset: u64, length: u64, size: u64) -> Result<Range<u64>, Status> {
    if offset >= size && offset > 0 {
        return Err(Status::out_of_range(format!(
            "offset {offset} is past the artifact's {size} bytes"
        )));
    }
    let end = match length {
        0 => size,
        _ => offset.saturating_add(length).min(size),
    };
    Ok(offset..end)
}

/// Where artifacts live for good: S3, or a model of it in simulation. It returns what it holds; readers check that the
/// bytes match their name.
///
/// The bucket is versioned (#92 / B-44): every [`Origin::put`] makes a new version of both the artifact's objects
/// ([`Object`]), even of an artifact that exists, and garbage collection deletes only the version of each it found
/// released ([`Origin::delete_version`]), so a publish racing it keeps its own. Origins without versions answer the GC
/// methods with `Unsupported`, and nothing is collected.
#[async_trait]
pub trait Origin: Send + Sync {
    /// Stores the `size` bytes of `body` under `hash`, and their [`Manifest`], each as a new version; storing an artifact
    /// that exists succeeds. Nothing is stored unless `body` ends without an error.
    async fn put(&self, hash: &Hash, size: u64, body: Body) -> StorageResult<()>;
    /// [`Origin::put`] of bytes already in memory.
    async fn put_bytes(&self, hash: &Hash, bytes: Bytes) -> StorageResult<()> {
        self.put(hash, bytes.len() as u64, once(bytes)).await
    }
    /// The bytes stored under `hash`, or `Ok(None)`. An artifact over [`BUDGET`] is `Unsupported`: read it in ranges.
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>>;
    /// `range` of the bytes stored under `hash`, or `Ok(None)`. Readers check each chunk against the manifest.
    async fn get_range(&self, hash: &Hash, range: Range<u64>) -> StorageResult<Option<Body>> {
        let Some(bytes) = self.get(hash).await? else {
            return Ok(None);
        };
        let end = (range.end as usize).min(bytes.len());
        let piece = bytes.slice((range.start as usize).min(end)..end);
        Ok(Some(Box::pin(tokio_stream::once(Ok(piece)))))
    }
    /// The artifact's manifest, or `Ok(None)` when it is absent or was stored before #96 / B-49 without one.
    async fn manifest(&self, _hash: &Hash) -> StorageResult<Option<Manifest>> {
        Ok(None)
    }
    /// The current version of `object`, or `Ok(None)` when there is none.
    async fn head(&self, object: &Object) -> StorageResult<Option<Version>> {
        Err(unsupported(object.hash(), "this origin has no versions"))
    }
    /// Deletes version `id` of `object` alone; a newer version stays current. Deleting an absent version succeeds.
    async fn delete_version(&self, object: &Object, id: &str) -> StorageResult<()> {
        let _ = id;
        Err(unsupported(object.hash(), "this origin has no versions"))
    }
    /// Every object stored, in no particular order, with how long ago its current version was: a manifest is listed even
    /// without its artifact.
    fn list(&self) -> Listing<'_> {
        let error = unsupported(&Hash([0; 32]), "this origin cannot list");
        Box::pin(tokio_stream::once(Err(error)))
    }
}

/// `bytes` as a body of one piece.
fn once(bytes: Bytes) -> Body {
    Box::pin(stream::iter([Ok(bytes)]))
}

/// All of `body` in one buffer: only for a body known to be small.
pub async fn collect(mut body: Body) -> StorageResult<Bytes> {
    let mut whole = Vec::new();
    while let Some(piece) = body.next().await {
        whole.extend_from_slice(&piece?);
    }
    Ok(whole.into())
}

/// `body`, ending in [`StorageError::Corruption`] unless it is exactly the `size` bytes named `sha256`.
fn verified(sha256: Hash, size: u64, body: Body) -> Body {
    let mismatch = move || {
        let detail = "bytes do not match the expected SHA-256 and size";
        StorageError::Corruption(error_context("publisher", &sha256, detail))
    };
    let state = Some((body, Sha256::new(), 0));
    Box::pin(stream::unfold(state, move |state| async move {
        let (mut body, mut hasher, mut read) = state?;
        match body.next().await {
            Some(Ok(piece)) => {
                read += piece.len() as u64;
                hasher.update(&piece);
                if read > size {
                    return Some((Err(mismatch()), None));
                }
                Some((Ok(piece), Some((body, hasher, read))))
            }
            Some(Err(error)) => Some((Err(error), None)),
            None => (read != size || Hash(hasher.finalize().into()) != sha256)
                .then(|| (Err(mismatch()), None)),
        }
    }))
}

/// The objects of an [`Origin`], read as they are taken.
pub type Listing<'a> = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = StorageResult<(Object, Duration)>> + Send + 'a>,
>;

/// One of the two objects S3 keeps of an artifact. Garbage collection takes each on its own, so one left without the
/// other (a publish that died between its puts, a crash between two deletes) is collected all the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Object {
    /// The artifact's bytes.
    Artifact(Hash),
    /// Its [`Manifest`].
    Manifest(Hash),
}

impl Object {
    /// Both objects of `hash`.
    pub fn of(hash: Hash) -> [Object; 2] {
        [Object::Artifact(hash), Object::Manifest(hash)]
    }

    /// The artifact it belongs to.
    pub fn hash(&self) -> &Hash {
        match self {
            Object::Artifact(hash) | Object::Manifest(hash) => hash,
        }
    }

    /// Its name in S3.
    pub fn path(&self) -> String {
        match self {
            Object::Artifact(hash) => object_path(hash),
            Object::Manifest(hash) => manifest_path(hash),
        }
    }

    /// The object whose [`Object::path`] ends in `name`.
    // Only the S3 adapter lists, and simulation builds have none.
    #[cfg(not(madsim))]
    fn named(name: &str) -> Option<Object> {
        match name.strip_suffix(".chunks") {
            Some(hash) => Hash::parse(hash).map(Object::Manifest),
            None => Hash::parse(name).map(Object::Artifact),
        }
    }
}

impl fmt::Display for Object {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.path())
    }
}

/// One version of an [`Object`] in its origin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    /// The version's own ID; `None` when the bucket gave it none that later uploads leave alone, which garbage
    /// collection refuses: it is not versioned, or versioning was off or suspended for this upload.
    pub id: Option<String>,
}

fn unsupported(hash: &Hash, detail: &str) -> crate::storage::StorageError {
    crate::storage::StorageError::Unsupported(error_context("origin", hash, detail))
}

/// An artifact's object name in S3.
pub fn object_path(hash: &Hash) -> String {
    format!("artifacts/{hash}")
}

/// The object name of an artifact's [`Manifest`] in S3.
pub fn manifest_path(hash: &Hash) -> String {
    format!("artifacts/{hash}.chunks")
}

/// Reading `hash` whole would pass [`BUDGET`].
pub fn over_budget(hash: &Hash) -> StorageError {
    StorageError::Unsupported(error_context(
        "artifact",
        hash,
        "larger than the whole-read budget; read it in ranges",
    ))
}

/// Names the artifact in a storage error, for the storage-health manager.
pub fn error_context(engine: &'static str, hash: &Hash, detail: &str) -> ErrorContext {
    ErrorContext {
        engine,
        instance: CDN.into(),
        file: Some(object_path(hash)),
        partition: None,
        detail: detail.into(),
    }
}

// Native S3 I/O stays outside simulation (B-23a); simulation supplies its own [`Origin`].
#[cfg(not(madsim))]
pub use s3::S3;

#[cfg(not(madsim))]
mod s3 {
    use std::sync::Arc;
    use std::time::Duration;

    use std::ops::Range;

    use async_trait::async_trait;
    use axum::body::Bytes;
    use object_store::path::Path;
    use object_store::signer::{Method, SignedUrlOptions, Signer};
    use object_store::{
        Attribute, GetOptions, MultipartUpload, ObjectStore, ObjectStoreExt, PutMode,
        PutMultipartOptions, PutPayload,
    };
    use tokio_stream::StreamExt;

    use super::{
        BUDGET, Body, Chunker, Hash, Listing, Manifest, Object, Origin, Version, collect,
        error_context, manifest_path, object_path, over_budget,
    };
    use crate::s3::{get_checked, get_checked_within, put_checked};
    use crate::storage::{StorageError, StorageResult};

    /// The ID S3 gives every upload while versioning is suspended, and those from before it was enabled. The next such
    /// upload replaces that version, so deleting it could delete a publish's (#92 / B-44).
    const UNVERSIONED: &str = "null";
    /// How long a signed version delete stays valid.
    const SIGNED: Duration = Duration::from_secs(60);

    /// Artifacts in S3 under `artifacts/{sha256}`, each with its [`Manifest`] under `artifacts/{sha256}.chunks`.
    /// Without a signer, versions cannot be deleted.
    pub struct S3 {
        pub store: Arc<dyn ObjectStore>,
        pub signer: Option<Arc<dyn Signer>>,
        http: reqwest::Client,
    }

    impl S3 {
        pub fn new(store: Arc<dyn ObjectStore>, signer: Option<Arc<dyn Signer>>) -> Self {
            S3 {
                store,
                signer,
                http: reqwest::Client::new(),
            }
        }
    }

    // Backend errors can carry configured URLs, so only the classification is kept.
    fn unavailable(hash: &Hash, detail: &str) -> StorageError {
        StorageError::Unavailable(error_context("object_store", hash, detail))
    }

    /// How long ago S3 stored an object.
    #[allow(clippy::disallowed_methods)] // adapter code: S3 dates objects by wall time
    fn age(stored: std::time::SystemTime) -> Duration {
        std::time::SystemTime::now()
            .duration_since(stored)
            .unwrap_or_default()
    }

    /// A multipart upload, aborted when dropped before it completes: on an error, or when the publish is cancelled.
    /// The bucket's lifecycle rule aborts what a crash leaves (`cdn.md` §3).
    struct Unfinished(Option<Box<dyn MultipartUpload>>);

    impl Drop for Unfinished {
        fn drop(&mut self) {
            if let (Some(mut upload), Ok(runtime)) =
                (self.0.take(), tokio::runtime::Handle::try_current())
            {
                runtime.spawn(async move {
                    if upload.abort().await.is_err() {
                        tracing::warn!("abort failed; the bucket lifecycle rule removes the parts");
                    }
                });
            }
        }
    }

    impl S3 {
        /// Uploads `body` in [`BUDGET`] parts, holding one at a time, and builds its manifest as the bytes pass.
        /// [`super::LARGEST`] takes 640 of the 10,000 parts S3 allows.
        async fn put_parts(&self, hash: &Hash, mut body: Body) -> StorageResult<()> {
            let failed = || unavailable(hash, "artifact upload failed");
            let mut options = PutMultipartOptions::default();
            options.attributes.insert(
                Attribute::Metadata("sha256".into()),
                hash.to_string().into(),
            );
            let upload = self
                .store
                .put_multipart_opts(&object_path(hash).into(), options)
                .await
                .map_err(|_| failed())?;
            let mut upload = Unfinished(Some(upload));
            let mut chunker = Chunker::default();
            // Copied into one buffer, so a source of tiny pieces costs no more than its bytes.
            let mut part = Vec::with_capacity(BUDGET as usize);
            loop {
                let next = body.next().await.transpose()?;
                let last = next.is_none();
                let mut piece = next.unwrap_or_default();
                chunker.update(&piece);
                while part.len() + piece.len() >= BUDGET as usize || (last && !part.is_empty()) {
                    let room = BUDGET as usize - part.len();
                    part.extend_from_slice(&piece.split_to(piece.len().min(room)));
                    let payload = PutPayload::from(std::mem::take(&mut part));
                    let upload = upload.0.as_mut().expect("unfinished");
                    upload.put_part(payload).await.map_err(|_| failed())?;
                    part.reserve_exact(BUDGET as usize);
                }
                if last {
                    break;
                }
                part.extend_from_slice(&piece);
            }
            // The manifest before the artifact appears, so every artifact stored has one.
            let manifest = chunker.finish().encode();
            let path = manifest_path(hash).into();
            put_checked(&*self.store, &path, manifest, PutMode::Overwrite)
                .await
                .map_err(|_| failed())?;
            let pending = upload.0.as_mut().expect("unfinished");
            pending.complete().await.map_err(|_| failed())?;
            upload.0 = None;
            Ok(())
        }
    }

    #[async_trait]
    impl Origin for S3 {
        async fn put(&self, hash: &Hash, size: u64, body: Body) -> StorageResult<()> {
            if size > BUDGET {
                return self.put_parts(hash, body).await;
            }
            let bytes = collect(body).await?;
            // The manifest first, so every artifact stored from now on has one. Both overwrite, so each publish makes
            // versions a concurrent GC never deletes (#92 / B-44).
            let manifest = Manifest::of(&bytes).encode();
            for (path, body) in [
                (manifest_path(hash), manifest),
                (object_path(hash), bytes.into()),
            ] {
                put_checked(&*self.store, &path.into(), body, PutMode::Overwrite)
                    .await
                    .map_err(|_| unavailable(hash, "artifact upload failed"))?;
            }
            Ok(())
        }

        async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
            // `get_checked` matches the body to its metadata.
            let path: Path = object_path(hash).into();
            match get_checked_within(&*self.store, &path, BUDGET).await {
                Ok(bytes) => Ok(bytes),
                Err(StorageError::Unsupported(_)) => Err(over_budget(hash)),
                Err(error) => Err(error),
            }
        }

        async fn get_range(&self, hash: &Hash, range: Range<u64>) -> StorageResult<Option<Body>> {
            if range.is_empty() {
                return Ok(Some(Box::pin(tokio_stream::empty())));
            }
            let hash = *hash;
            let unavailable = move || {
                StorageError::Unavailable(error_context("object_store", &hash, "range read failed"))
            };
            let options = GetOptions::new().with_range(Some(range));
            match self
                .store
                .get_opts(&object_path(&hash).into(), options)
                .await
            {
                Ok(result) => Ok(Some(Box::pin(
                    result
                        .into_stream()
                        .map(move |piece| piece.map_err(|_| unavailable())),
                ))),
                // The manifest was found first, so the bucket exists.
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(_) => Err(unavailable()),
            }
        }

        async fn manifest(&self, hash: &Hash) -> StorageResult<Option<Manifest>> {
            let Some(value) = get_checked(&*self.store, &manifest_path(hash).into()).await? else {
                return Ok(None);
            };
            Manifest::decode(hash, &value).map(Some).map_err(|e| {
                StorageError::Corruption(error_context("object_store", hash, &e.to_string()))
            })
        }

        async fn head(&self, object: &Object) -> StorageResult<Option<Version>> {
            let (hash, path) = (object.hash(), object.path().into());
            match self.store.head(&path).await {
                Ok(meta) => Ok(Some(Version {
                    id: meta.version.filter(|id| id != UNVERSIONED),
                })),
                // S3 maps missing buckets and keys to the same error: a successful LIST confirms the bucket, as in
                // `get_checked`.
                Err(object_store::Error::NotFound { .. }) => {
                    match self.store.list(Some(&path)).next().await {
                        Some(Err(_)) => Err(unavailable(hash, "artifact bucket unavailable")),
                        _ => Ok(None),
                    }
                }
                Err(_) => Err(unavailable(hash, "artifact head failed")),
            }
        }

        async fn delete_version(&self, object: &Object, id: &str) -> StorageResult<()> {
            let hash = object.hash();
            // object_store deletes only current objects, which on a versioned bucket writes a delete marker over every
            // version; S3's DeleteObject with `versionId` removes that version alone.
            let Some(signer) = &self.signer else {
                return Err(StorageError::Unsupported(error_context(
                    "object_store",
                    hash,
                    "no signer for version deletes",
                )));
            };
            let options = SignedUrlOptions::default().with_query([("versionId", id)]);
            let url = signer
                .signed_url_opts(Method::DELETE, &object.path().into(), SIGNED, &options)
                .await
                .map_err(|_| unavailable(hash, "signing a version delete failed"))?;
            match tokio::time::timeout(SIGNED, self.http.delete(url).send()).await {
                Ok(Ok(reply)) if reply.status().is_success() => Ok(()),
                // The status tells a missing `s3:DeleteObjectVersion` permission from an outage.
                Ok(Ok(reply)) => Err(unavailable(
                    hash,
                    &format!("artifact version delete failed: {}", reply.status()),
                )),
                _ => Err(unavailable(hash, "artifact version delete failed")),
            }
        }

        fn list(&self) -> Listing<'_> {
            let listing = self.store.list(Some(&"artifacts".into()));
            Box::pin(listing.filter_map(|meta| match meta {
                Ok(meta) => Some(Ok((
                    Object::named(meta.location.filename()?)?,
                    age(meta.last_modified.into()),
                ))),
                Err(_) => Some(Err(unavailable(&Hash([0; 32]), "artifact listing failed"))),
            }))
        }
    }
}

/// The value-encoding version. A row with another version is [`Malformed`].
const VERSION: u8 = 1;
/// Version, SHA-256 and size; the content type follows.
const HEADER: usize = 1 + 32 + 8;

/// Which artifact a URL path serves, and how.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathRow {
    pub sha256: Hash,
    /// The `Content-Type` header value: visible ASCII, spaces and tabs.
    pub content_type: String,
    /// The artifact's size in bytes.
    pub size: u64,
}

/// A key or value that is not in the canonical form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Malformed(pub &'static str);

impl fmt::Display for Malformed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "malformed cdn record: {}", self.0)
    }
}

impl std::error::Error for Malformed {}

impl PathRow {
    /// `{version}{sha256}{size as u64 BE}{content type}`.
    pub fn encode(&self) -> Result<Vec<u8>, Malformed> {
        header_value(&self.content_type)?;
        let mut out = Vec::with_capacity(HEADER + self.content_type.len());
        out.push(VERSION);
        out.extend_from_slice(&self.sha256.0);
        out.extend_from_slice(&self.size.to_be_bytes());
        out.extend_from_slice(self.content_type.as_bytes());
        Ok(out)
    }

    pub fn decode(value: &[u8]) -> Result<Self, Malformed> {
        if value.len() < HEADER {
            return Err(Malformed("path row too short"));
        }
        if value[0] != VERSION {
            return Err(Malformed("unknown path row version"));
        }
        let content_type = std::str::from_utf8(&value[HEADER..])
            .map_err(|_| Malformed("content type is not UTF-8"))?;
        header_value(content_type)?;
        Ok(PathRow {
            sha256: Hash(value[1..33].try_into().unwrap()),
            size: u64::from_be_bytes(value[33..HEADER].try_into().unwrap()),
            content_type: content_type.to_owned(),
        })
    }
}

/// `path/{deployment_id}/{path}`.
pub fn path_key(deployment_id: &str, path: &str) -> Result<Vec<u8>, Malformed> {
    deployment(deployment_id)?;
    Ok(format!("path/{deployment_id}/{path}").into_bytes())
}

/// `ref/{sha256}/{deployment_id}`: keeps the artifact while it exists.
pub fn ref_key(sha256: &Hash, deployment_id: &str) -> Result<Vec<u8>, Malformed> {
    deployment(deployment_id)?;
    Ok(format!("{}{deployment_id}", ref_prefix(sha256)).into_bytes())
}

/// `ref/{sha256}/`: the prefix of every ref key of one artifact, whatever its deployment.
pub fn ref_prefix(sha256: &Hash) -> String {
    format!("ref/{sha256}/")
}

fn deployment(id: &str) -> Result<(), Malformed> {
    if id.is_empty() || id.contains('/') {
        return Err(Malformed("deployment ID is empty or contains '/'"));
    }
    Ok(())
}

/// A valid HTTP field value, so the Gateway can serve it as `Content-Type`.
fn header_value(value: &str) -> Result<(), Malformed> {
    if value
        .bytes()
        .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
    {
        Ok(())
    } else {
        Err(Malformed("content type is not a valid header value"))
    }
}

/// Changes of one bulk: a key and its value, or `None` to delete it.
pub type Changes = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// Why a publish or release stopped. Nothing it wrote needs undoing: rerun it, or release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The request can never succeed: a malformed key or row, a duplicate path, a change over the bulk cap, or an artifact
    /// that is not the bytes claimed or is over [`LARGEST`].
    Invalid(String),
    /// S3 or the write API failed after every attempt; a rerun may succeed.
    Unavailable(String),
    /// The namespace moved past the bulk's expected revision to this head; nothing was written.
    Conflict(u64),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Invalid(reason) => write!(f, "invalid cdn publish: {reason}"),
            Error::Unavailable(reason) => write!(f, "cdn publish unavailable: {reason}"),
            Error::Conflict(head) => write!(f, "namespace moved on to revision {head}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<Malformed> for Error {
    fn from(error: Malformed) -> Self {
        Error::Invalid(error.to_string())
    }
}

/// Commits one bulk to a namespace and returns its revision. With `expected`, it commits only while the namespace's head
/// is that revision, and answers [`Error::Conflict`] otherwise.
#[async_trait]
pub trait Bulks: Send + Sync {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, Error>;

    /// Authoritative head revision of `(dataset, namespace)`, if this backend can report it directly.
    ///
    /// Returns `Ok(None)` when the backend does not support head queries.
    async fn head(&self, _dataset: &str, _namespace: &str) -> Result<Option<u64>, Error> {
        Ok(None)
    }
}

/// An in-process writer, as in simulation and on the API node itself.
#[async_trait]
impl Bulks for Arc<Writer> {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, Error> {
        let write = Write {
            dataset: dataset.into(),
            namespace: namespace.into(),
            key: Vec::new(),
            operation: Operation::Bulk(changes),
            // A bulk sets or deletes fixed values, so committing it twice is harmless. An idempotency key would make
            // a republish after a release return the old revision and write nothing.
            idempotency_key: None,
            expected,
        };
        Writer::commit(self, write)
            .await
            .map_err(|error| match error {
                CommitError::Invalid(reason) => Error::Invalid(reason),
                CommitError::Conflict { head } => Error::Conflict(head),
                error => Error::Unavailable(error.to_string()),
            })
    }

    async fn head(&self, dataset: &str, namespace: &str) -> Result<Option<u64>, Error> {
        if let Some(head) = self.fresh_head(dataset, namespace).await {
            return Ok(Some(head));
        }
        if !self.serving() {
            return Err(Error::Unavailable(
                "this write API voter is not the leader".into(),
            ));
        }
        Ok(None)
    }
}

/// `bedrock-api`'s bulk endpoint, `POST /v1/{dataset}/{namespace}`, on each voter in turn until the leader answers.
pub struct WriteApi {
    pub addresses: Vec<String>,
    pub token: String,
    pub tls: Option<Arc<Tls>>,
}

const API_TIMEOUT: Duration = Duration::from_secs(10);

#[async_trait]
impl Bulks for WriteApi {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, Error> {
        // Also keeps the dataset and namespace one URI path segment each.
        scope(dataset, namespace)?;
        let changes = changes
            .into_iter()
            .map(|(key, value)| replication::pb::Change { key, value })
            .collect();
        let body = Bytes::from(replication::pb::Bulk { changes }.encode_to_vec());
        let request = |address: &str| {
            let mut request = hyper::Request::builder()
                .method(hyper::Method::POST)
                .uri(format!("/v1/{dataset}/{namespace}"))
                .header("host", crate::transport::host_of(address))
                .header("authorization", format!("Bearer {}", self.token));
            if let Some(expected) = expected {
                request = request.header("if-match", expected.to_string());
            }
            request
                .body(http_body_util::Full::new(body.clone()))
                .map_err(|e| e.to_string())
        };
        let (status, body) =
            crate::http::send_first(&self.addresses, self.tls.as_deref(), request, API_TIMEOUT)
                .await
                .map_err(Error::Unavailable)?;
        let body = String::from_utf8_lossy(&body);
        match status {
            StatusCode::OK => body
                .trim()
                .parse()
                .map_err(|_| Error::Unavailable(format!("200 without a revision: {body}"))),
            StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE => {
                Err(Error::Invalid(format!("api answered {status}: {body}")))
            }
            // The body is the head.
            StatusCode::PRECONDITION_FAILED => Err(body.trim().parse().map_or_else(
                |_| Error::Unavailable(format!("412 without a head: {body}")),
                Error::Conflict,
            )),
            status => Err(Error::Unavailable(format!("api answered {status}: {body}"))),
        }
    }
}

/// One artifact of a deployment: a static asset served at `path`, or the Worker bundle (`path: None`), which gets a ref
/// key and no path row.
#[derive(Clone)]
pub struct File {
    pub path: Option<String>,
    pub content_type: String,
    /// What `source` must yield: a publish of other bytes is refused.
    pub sha256: Hash,
    pub size: u64,
    pub source: Source,
}

/// Opens an artifact's bytes from the start; a publish opens it again to retry or repeat an upload. It must yield the same
/// bytes each time: a repeat runs after the ref keys are written, which stay when it fails.
pub type Source = Arc<dyn Fn() -> Body + Send + Sync>;

impl File {
    /// A file already in memory.
    pub fn new(
        path: Option<String>,
        content_type: impl Into<String>,
        bytes: impl Into<Bytes>,
    ) -> Self {
        let bytes = bytes.into();
        File {
            path,
            content_type: content_type.into(),
            sha256: Hash::of(&bytes),
            size: bytes.len() as u64,
            source: Arc::new(move || once(bytes.clone())),
        }
    }
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("File")
            .field("path", &self.path)
            .field("content_type", &self.content_type)
            .field("sha256", &self.sha256)
            .field("size", &self.size)
            .finish_non_exhaustive()
    }
}

/// Attempts per upload or bulk before the step fails.
const ATTEMPTS: u32 = 4;

/// Publishes and releases deployments in the `cdn` dataset.
///
/// Callers run at most one publish or release of a deployment at a time, and release a deployment only once no publish
/// of it can still be running. Otherwise a publish's path rows can commit after a release deleted their ref keys, and
/// the rows would point at artifacts nothing retains.
///
/// Garbage collection (#92 / B-44) may delete an upload nothing has retained for its grace, so a publish that took longer
/// than [`RETAIN_WITHIN`] to commit an artifact's ref key uploads it again before it writes any path row: the ref key is
/// there by then, and protects the new version.
pub struct Publisher {
    pub origin: Arc<dyn Origin>,
    pub bulks: Arc<dyn Bulks>,
    /// The write API's `bulk_max_bytes`; changes are split into bulks no larger.
    pub bulk_max_bytes: usize,
}

/// How long after an artifact's upload began its ref key must have committed for that upload to count. The collector's
/// grace must be longer (`bedrock-cdn` checks it at startup).
#[cfg(not(madsim))]
pub const RETAIN_WITHIN: Duration = Duration::from_secs(600);
/// Short, as the simulated graces are.
#[cfg(madsim)]
pub const RETAIN_WITHIN: Duration = Duration::from_secs(10);

impl Publisher {
    /// Uploads every artifact, writes its ref keys, uploads again any that took longer than [`RETAIN_WITHIN`] to retain,
    /// and then writes the path rows. Returns the last bulk's revision: from it on,
    /// every row is readable and every artifact retained until [`Publisher::release`].
    pub async fn publish(
        &self,
        namespace: &str,
        deployment_id: &str,
        files: &[File],
    ) -> Result<u64, Error> {
        scope(CDN, namespace)?;
        let mut artifacts = BTreeMap::new();
        let mut paths = BTreeMap::new();
        for file in files {
            let sha256 = file.sha256;
            // The upload stops at the claimed size, so no more than this is ever stored.
            if file.size > LARGEST {
                return Err(Error::Invalid(format!(
                    "{sha256} is {} bytes, over the {LARGEST}-byte limit",
                    file.size
                )));
            }
            // Only one source per hash is read and checked, so the others must claim the same size.
            if artifacts
                .insert(sha256, file)
                .is_some_and(|other: &File| other.size != file.size)
            {
                return Err(Error::Invalid(format!("{sha256} appears with two sizes")));
            }
            let Some(path) = &file.path else { continue };
            let row = PathRow {
                sha256,
                content_type: file.content_type.clone(),
                size: file.size,
            };
            let value = Some(row.encode()?);
            if paths
                .insert(path_key(deployment_id, path)?, value)
                .is_some()
            {
                return Err(Error::Invalid(format!("path {path:?} appears twice")));
            }
        }
        let refs = artifacts
            .keys()
            .map(|sha256| Ok((ref_key(sha256, deployment_id)?, Some(Vec::new()))))
            .collect::<Result<Changes, Malformed>>()?;
        // Checked before the first upload, so a publish that can never succeed stores nothing.
        let refs = split(refs, self.bulk_max_bytes)?;
        let paths = split(paths.into_iter().collect(), self.bulk_max_bytes)?;
        if refs.is_empty() {
            return Err(Error::Invalid(
                "a deployment has at least one artifact".into(),
            ));
        }
        // Never skipped because the object exists: that would tell one tenant another stored the file (decision 14).
        // ponytail: one upload at a time; bound concurrency if large deployments publish too slowly.
        let mut uploads = Vec::new();
        for file in artifacts.values() {
            uploads.push((crate::monotonic_now(), file));
            self.upload(file).await?;
        }
        let retained = self.write(namespace, refs).await?;
        let committed = crate::monotonic_now();
        for (began, file) in uploads {
            if committed.saturating_duration_since(began) >= RETAIN_WITHIN {
                tracing::info!(sha256 = %file.sha256, "artifact retained late; uploading it again");
                self.upload(file).await?;
            }
        }
        Ok(self.write(namespace, paths).await?.max(retained))
    }

    async fn upload(&self, file: &File) -> Result<(), Error> {
        retry(|| async {
            let body = verified(file.sha256, file.size, (file.source)());
            self.origin
                .put(&file.sha256, file.size, body)
                .await
                .map_err(|e| match e {
                    StorageError::Corruption(_) => Error::Invalid(e.to_string()),
                    e => Error::Unavailable(e.to_string()),
                })
        })
        .await
    }

    /// Deletes the path rows of `paths`, then the ref keys of `artifacts`. Callers first remove their references to the
    /// deployment. Returns the last bulk's revision.
    pub async fn release(
        &self,
        namespace: &str,
        deployment_id: &str,
        paths: &[String],
        artifacts: &[Hash],
    ) -> Result<u64, Error> {
        scope(CDN, namespace)?;
        let paths = paths
            .iter()
            .map(|path| path_key(deployment_id, path))
            .collect::<Result<BTreeSet<_>, _>>()?;
        let refs = artifacts
            .iter()
            .map(|sha256| ref_key(sha256, deployment_id))
            .collect::<Result<BTreeSet<_>, _>>()?;
        let changes = paths.into_iter().chain(refs).map(|key| (key, None));
        let bulks = split(changes.collect(), self.bulk_max_bytes)?;
        if bulks.is_empty() {
            return Err(Error::Invalid(
                "a deployment has at least one artifact".into(),
            ));
        }
        self.write(namespace, bulks).await
    }

    /// Commits `bulks` in order, each retried; returns the last revision.
    async fn write(&self, namespace: &str, bulks: Vec<Changes>) -> Result<u64, Error> {
        let mut revision = 0;
        for bulk in bulks {
            revision = retry(|| self.bulks.commit(CDN, namespace, bulk.clone(), None)).await?;
        }
        Ok(revision)
    }
}

/// The writer's namespace check, run before anything is uploaded or sent.
fn scope(dataset: &str, namespace: &str) -> Result<(), Error> {
    validate_scope(dataset, namespace).map_err(|e| Error::Invalid(e.to_string()))
}

/// Consecutive runs of `changes`, each of at most `max_bytes` as the writer counts them.
fn split(changes: Changes, max_bytes: usize) -> Result<Vec<Changes>, Error> {
    let mut bulks: Vec<Changes> = Vec::new();
    let mut bytes = 0;
    for (key, value) in changes {
        let size = encoded_change_len(&key, value.as_deref());
        if size > max_bytes {
            return Err(Error::Invalid(format!(
                "a change of {size} bytes exceeds the {max_bytes}-byte bulk cap"
            )));
        }
        match bulks.last_mut() {
            Some(bulk) if bytes + size <= max_bytes => bulk.push((key, value)),
            _ => {
                bulks.push(vec![(key, value)]);
                bytes = 0;
            }
        }
        bytes += size;
    }
    Ok(bulks)
}

/// Runs `step` until it succeeds, it fails for good, or [`ATTEMPTS`] have failed.
pub(crate) async fn retry<T, F: Future<Output = Result<T, Error>>>(
    step: impl Fn() -> F,
) -> Result<T, Error> {
    let mut attempt = 1;
    loop {
        match step().await {
            Err(Error::Unavailable(reason)) if attempt < ATTEMPTS => {
                tracing::warn!(attempt, %reason, "cdn publish step failed; retrying");
                tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

pub mod pb {
    tonic::include_proto!("bedrock.artifact");
}

/// Bounds a whole artifact transfer within [`BUDGET`], so a source trickling chunks cannot hold a fetch and everyone
/// waiting on it.
pub const DEADLINE: Duration = Duration::from_secs(120);
/// The slowest rate, in bytes a second, that a large transfer is given time for.
const SLOWEST: u64 = 8 << 20;
/// The largest artifact: 5 GiB. [`Publisher::publish`] refuses a larger one, and `bedrock-cdn` gives a repair time for one
/// this large.
pub const LARGEST: u64 = 5 << 30;

/// How long moving `size` bytes may take: [`DEADLINE`], plus time for what passes [`BUDGET`] at the slowest rate.
pub fn deadline(size: u64) -> Duration {
    DEADLINE + Duration::from_secs(size.saturating_sub(BUDGET) / SLOWEST)
}

/// The path row of `path` in `deployment_id`, read from its key's owners at `min_revision` or later (#83 / B-35), or
/// `None` when no row exists there. An owner behind `min_revision` turns the read down and the next one is tried; an
/// unavailable owner never proves a row missing.
pub async fn get_path(
    client: &Client,
    namespace: &str,
    deployment_id: &str,
    path: &str,
    min_revision: u64,
) -> Result<Option<PathRow>, Status> {
    let key = path_key(deployment_id, path).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let found = client.get(CDN, CDN, namespace, &key, min_revision).await?;
    // Owners check this themselves; a row behind the caller's minimum must never be returned.
    if found.revision < min_revision {
        return Err(Status::aborted(format!(
            "answered at revision {}, below {min_revision}",
            found.revision
        )));
    }
    found
        .value
        .map(|value| PathRow::decode(&value).map_err(|e| Status::data_loss(e.to_string())))
        .transpose()
}

/// The verified artifact by SHA-256 (#83 / B-35), or `None` when S3 has none by that hash. Asks the CDN nodes of the
/// caller's cell, the artifact's L2 holders first; each serves from its cache, the holders, peers or S3. When every node
/// in the table failed, a newer table is fetched, a bounded number of times, as [`Client::get`] does. It is held whole:
/// an artifact over [`BUDGET`] is `FAILED_PRECONDITION`: read it with [`get_artifact_range`]
/// or [`get_artifact_whole`].
pub async fn get_artifact(client: &Client, sha256: &Hash) -> Result<Option<Bytes>, Status> {
    get_range(client, sha256, 0..0).await
}

/// `range` of the artifact (#96 / B-49), of at most [`BUDGET`] bytes, cut at its end, or `None` when S3 has no artifact by that hash; `OUT_OF_RANGE`
/// when `range` starts past its last byte. The serving node checks every chunk it sends against the artifact's
/// [`Manifest`], and reads from its sources only the chunks the range covers.
pub async fn get_artifact_range(
    client: &Client,
    sha256: &Hash,
    range: Range<u64>,
) -> Result<Option<Bytes>, Status> {
    if range.is_empty() || range.end - range.start > BUDGET {
        return Err(Status::invalid_argument(format!(
            "an artifact range has at least one byte and at most {BUDGET}"
        )));
    }
    get_range(client, sha256, range).await
}

/// [`get_artifact`], however large: an artifact over [`BUDGET`] is read in ranges and held whole, checked against its
/// SHA-256. For callers that need all of it in memory, such as a Worker's bundle.
pub async fn get_artifact_whole(client: &Client, sha256: &Hash) -> Result<Option<Bytes>, Status> {
    match get_artifact(client, sha256).await {
        Err(status) if status.code() == Code::FailedPrecondition => {}
        got => return got,
    }
    let mut body = Vec::new();
    loop {
        let at = body.len() as u64;
        match get_artifact_range(client, sha256, at..at + BUDGET).await {
            // A node may cut a range short: the next one starts where it ended, until the bytes add up.
            Ok(Some(piece)) if piece.is_empty() => break,
            Ok(Some(piece)) => {
                body.extend_from_slice(&piece);
                if (piece.len() as u64) < BUDGET && Hash::of(&body) == *sha256 {
                    return Ok(Some(Bytes::from(body)));
                }
            }
            Ok(None) => return Ok(None),
            Err(status) if at > 0 && status.code() == Code::OutOfRange => break,
            Err(status) => return Err(status),
        }
    }
    if Hash::of(&body) != *sha256 {
        return Err(Status::data_loss(format!(
            "ranges of artifact {sha256} do not add up to it"
        )));
    }
    Ok(Some(Bytes::from(body)))
}

/// `sha256`'s artifact of `size` bytes, in ranges of `piece` bytes (at most [`BUDGET`]), or `None` when S3 has none. The
/// first range is read before this returns, each later one only when the stream is polled for it. A range that cannot
/// be read, or comes short, is an error.
pub async fn get_artifact_stream(
    client: Arc<Client>,
    sha256: Hash,
    size: u64,
    piece: u64,
) -> Result<Option<BoxStream<'static, Result<Bytes, Status>>>, Status> {
    if size == 0 {
        let found = get_artifact(&client, &sha256).await?;
        return Ok(found.map(|_| stream::empty().boxed()));
    }
    let Some(first) = get_piece(&client, &sha256, 0, size, piece).await? else {
        return Ok(None);
    };
    let at = first.len() as u64;
    let rest = stream::try_unfold(at, move |at| {
        let client = client.clone();
        async move {
            if at == size {
                return Ok(None);
            }
            let next = get_piece(&client, &sha256, at, size, piece)
                .await?
                .ok_or_else(|| Status::not_found(format!("artifact {sha256} is gone")))?;
            let end = at + next.len() as u64;
            Ok::<_, Status>(Some((next, end)))
        }
    });
    let first = stream::once(async move { Ok(first) });
    Ok(Some(first.chain(rest).boxed()))
}

/// Up to `piece` bytes from `at` of an artifact of `size` bytes; a short answer is an error.
async fn get_piece(
    client: &Client,
    sha256: &Hash,
    at: u64,
    size: u64,
    piece: u64,
) -> Result<Option<Bytes>, Status> {
    let end = (at + piece).min(size);
    let got = get_artifact_range(client, sha256, at..end).await?;
    if got.as_ref().is_some_and(|p| p.len() as u64 != end - at) {
        return Err(Status::data_loss(format!(
            "artifact {sha256} is shorter than its path row's {size} bytes"
        )));
    }
    Ok(got)
}

/// The whole artifact for an empty `range`.
async fn get_range(
    client: &Client,
    sha256: &Hash,
    range: Range<u64>,
) -> Result<Option<Bytes>, Status> {
    let mut stale = None;
    let mut last = Status::unavailable("no cdn node in this cell");
    for _ in 0..=crate::client::REFRESHES {
        let table = client.routes(CDN, stale).await?;
        stale = Some(table.revision);
        if let Some(found) = retrieve(client, &table, sha256, &range, &mut last).await {
            return found;
        }
    }
    Err(last)
}

/// The first answer from `table`'s CDN nodes, or `None` after every one failed, the last failure kept in `last`.
async fn retrieve(
    client: &Client,
    table: &crate::client::Table,
    sha256: &Hash,
    range: &Range<u64>,
    last: &mut Status,
) -> Option<Result<Option<Bytes>, Status>> {
    for member in client.holders_first(table, CDN, crate::placement::content(&sha256.0)) {
        let request = pb::RetrieveRequest {
            hash: Bytes::copy_from_slice(&sha256.0),
            offset: range.start,
            length: range.end - range.start,
        };
        let limit = deadline(range.end - range.start);
        // ponytail: answers are buffered, so at most BUDGET bytes, and a node that hangs holds the caller for up to its
        // deadline before the next is tried; bound the first answer and each chunk apart if that shows. A streaming
        // client for larger artifacts waits for a caller that needs one.
        let retrieve = async {
            let mut stream = client
                .call_member_on(&member, Class::Bulk, limit, |channel| async move {
                    pb::retrieval_client::RetrievalClient::new(channel)
                        .retrieve(request)
                        .await
                })
                .await?;
            let mut body = Vec::new();
            while let Some(chunk) = stream.message().await? {
                // A node that ignores ranges sends the artifact from its start.
                if body.is_empty() && chunk.offset != range.start {
                    return Err(Status::data_loss(format!(
                        "answered from byte {}, not {}",
                        chunk.offset, range.start
                    )));
                }
                body.extend_from_slice(&chunk.data);
                // A range longer than asked is that node's fault; a whole artifact over the budget is every node's.
                if !range.is_empty() && body.len() as u64 > range.end - range.start {
                    return Err(Status::data_loss(format!(
                        "more than the {} bytes asked for",
                        range.end - range.start
                    )));
                }
                if body.len() as u64 > BUDGET {
                    return Err(Status::failed_precondition(format!(
                        "artifact {sha256} is over the budget; read it in ranges"
                    )));
                }
            }
            Ok::<_, Status>(Bytes::from(body))
        };
        let got = tokio::time::timeout(limit, retrieve)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("artifact retrieval timed out")));
        match got {
            // A range was verified chunk by chunk where it was served; it may only be cut short at the artifact's end.
            Ok(body) if !range.is_empty() && body.len() as u64 <= range.end - range.start => {
                return Some(Ok(Some(body)));
            }
            Ok(body) if range.is_empty() && Hash::of(&body) == *sha256 => {
                return Some(Ok(Some(body)));
            }
            Ok(body) => {
                *last = Status::data_loss(format!(
                    "{} bytes from {} do not match the artifact's SHA-256",
                    body.len(),
                    member.node_id
                ))
            }
            // The node's chain reached S3, which proved the artifact absent.
            Err(status) if status.code() == Code::NotFound => return Some(Ok(None)),
            // Every node answers these alike.
            Err(status) if matches!(status.code(), Code::OutOfRange | Code::FailedPrecondition) => {
                return Some(Err(status));
            }
            Err(status) => *last = status,
        }
        tracing::warn!(node = %member.node_id, %sha256, status = %last, "artifact retrieval failed");
    }
    None
}

/// Whether every artifact of `hashes` is held verified by both its L2 holders in the caller's cell (#93 / B-45). A CDN
/// node of the cell groups them by owner from its placement directory and asks each owner; `false` covers an owner
/// that is down, lacks a copy, or a range without two owners. Holders fetch an artifact when its first ref key arrives
/// (B-34), so a published set turns ready on its own. Waiting is optional: a miss falls back to S3, cold.
pub async fn ready(client: &Client, hashes: &[Hash]) -> Result<bool, Status> {
    let request = pb::Hashes {
        hashes: hashes
            .iter()
            .map(|h| Bytes::copy_from_slice(&h.0))
            .collect(),
    };
    let first = hashes
        .first()
        .map_or(0, |h| crate::placement::content(&h.0));
    let mut stale = None;
    let mut last = Status::unavailable("no cdn node in this cell");
    for _ in 0..=crate::client::REFRESHES {
        let table = client.routes(CDN, stale).await?;
        stale = Some(table.revision);
        for member in client.holders_first(&table, CDN, first) {
            let request = request.clone();
            match client
                .call_member(&member, |channel| async move {
                    pb::readiness_client::ReadinessClient::new(channel)
                        .ready(request)
                        .await
                })
                .await
            {
                Ok(reply) => return Ok(reply.ready),
                Err(status) => last = status,
            }
        }
    }
    Err(last)
}

/// [`ready`] in `target`'s cell: directly in the caller's own cell, otherwise through a Gateway.
pub async fn ready_in(client: &Client, target: &Location, hashes: &[Hash]) -> Result<bool, Status> {
    if client.at_home(target)? {
        return ready(client, hashes).await;
    }
    let request = pb::Hashes {
        hashes: hashes
            .iter()
            .map(|h| Bytes::copy_from_slice(&h.0))
            .collect(),
    };
    let reply = client
        .through_gateways(target, |channel| {
            let request = targeted(request.clone(), CDN, &target.cell);
            async move {
                pb::readiness_client::ReadinessClient::new(channel)
                    .ready(request?)
                    .await
            }
        })
        .await?;
    Ok(reply.ready)
}

/// How often [`wait_ready`] asks the cells again.
const POLL: Duration = Duration::from_secs(1);
/// The longest [`wait_ready`] waits, so any `timeout` gives a deadline the clock can hold.
pub const MAX_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// Asks every cell of `cells` each round until at least `threshold` of them report `hashes` [`ready`] in that round, or
/// `timeout` passes; returns each cell's latest answer, in `cells` order. Pass `cells.len()` to wait for all. A cell that
/// fails to answer counts as not ready. No ask outlives `timeout`, which is capped at [`MAX_WAIT`]: at the deadline the
/// ask in flight is dropped, and it and the cells not yet asked in that round count as not ready.
pub async fn wait_ready(
    client: &Client,
    cells: &[Location],
    hashes: &[Hash],
    threshold: usize,
    timeout: Duration,
) -> Vec<bool> {
    let deadline = crate::monotonic_now() + timeout.min(MAX_WAIT);
    let mut ready = vec![false; cells.len()];
    loop {
        for (i, cell) in cells.iter().enumerate() {
            let left = deadline.saturating_duration_since(crate::monotonic_now());
            let Ok(answer) = tokio::time::timeout(left, ready_in(client, cell, hashes)).await
            else {
                ready[i..].fill(false);
                return ready;
            };
            ready[i] = answer.unwrap_or_else(|status| {
                tracing::info!(cell = %cell.cell, %status, "readiness: cell unavailable");
                false
            });
        }
        if ready.iter().filter(|r| **r).count() >= threshold || crate::monotonic_now() >= deadline {
            return ready;
        }
        tokio::time::sleep(POLL.min(deadline.saturating_duration_since(crate::monotonic_now())))
            .await;
    }
}

#[cfg(test)]
#[path = "../tests/unit/cdn.rs"]
mod tests;
