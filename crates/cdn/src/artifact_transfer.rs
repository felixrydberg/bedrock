//! Artifact transfer between CDN nodes (#79 / B-31, `cdn.md` §3 and Core Principle 6). A node gets a missing artifact
//! from the peers its caller names, then from S3, and serves the artifacts it has, or fetches, to its peers.
//!
//! - **Coalescing.** Concurrent requests for one hash on a node share one S3 fetch, whether they come from local callers
//!   (prewarming, retrieval) or from peers, and whichever arrives first starts it (#24 / B-22b [`Coalescer`]).
//! - **No forwarding.** A peer's request is answered from the cache or S3, never from other peers, and never waits on a
//!   fetch that is asking peers, so two nodes fetching from each other never wait on each other. It joins the S3 stage
//!   of such a fetch, or starts one that the fetch then joins.
//! - **Verification.** Every artifact is checked against its SHA-256 before it is cached or served; a truncated or
//!   damaged transfer is rejected and the next source tried. Peer damage is not reported as local storage damage.
//! - **Traffic separation and backpressure.** Transfers run on the peer's [`Class::Bulk`] connection, so they fill its
//!   HTTP/2 flow-control windows rather than delaying control and relay traffic. S3 fetches pass the `S3_FETCHES`
//!   limiter; a full queue fails at once with a retryable `Overloaded`.
//! - **Retries and timeouts.** Peers are tried in order, skipping those with an open breaker (B-13), then S3, whose
//!   client retries on its own. Every call and every chunk is bounded by [`TIMEOUT`].
//!
//! - **Availability.** [`Transfer::held`] asks a holder for its verified local copy only, never S3 (#82 / B-34): a
//!   holder that answers `None` lacks the bytes, and its caller reports that to `Sources::missing`.
//! - **Large objects and ranges** (#96 / B-49). An artifact over [`BUDGET`] is never moved whole: whole fetches refuse
//!   it (`FAILED_PRECONDITION` between peers), and it moves as a stream of [`CHUNK`]s, each checked against the
//!   artifact's [`Manifest`] before it is passed on, read from the cache, holders' verified copies, then S3 in
//!   budget-sized ranged reads. A range of any artifact the node does not hold reads only the chunks it covers.
//!
//! Which peers to name (`retention::sources`, B-34), what to prewarm and what to retain (B-32) are the caller's.
//!
//! [`Retrieval`] serves the CDN's callers by SHA-256 (#83 / B-35) through a B-22 [`SourceChain`] over the tiers above;
//! callers reach it with `bedrock_lib::cdn::get_artifact`, and read path rows with `bedrock_lib::cdn::get_path` from the
//! `cdn` range owners' `Reads` service.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{BUDGET, CHUNK, Manifest, deadline, span};
use bedrock_lib::datasets::capabilities::{CDN, COMPUTE, GATEWAY};
use bedrock_lib::health::fallback::{self, Found, Read, ReadKey, SourceChain, Tier};
use bedrock_lib::health::protection::{self, Coalescer, Limiter, S3_FETCHES};
use bedrock_lib::placement;
use bedrock_lib::relays::sources::Sources;
use bedrock_lib::replication::pb::Member;
use bedrock_lib::storage::{ErrorContext, StorageError, StorageResult};
use bedrock_lib::transport::tls::Identity;
use bedrock_lib::transport::{Caller, Class, Peers};
use bytes::{Bytes, BytesMut};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Code, Request, Response, Status, Streaming};

use crate::artifact_storage::{self, Artifacts, Body, CacheStorage, Hash, collect};
use crate::retention::{Placement, Usage, Used};

pub use bedrock_lib::cdn::{DEADLINE, pb};
use pb::artifact_transfer_client::ArtifactTransferClient;
pub use pb::artifact_transfer_server::ArtifactTransferServer;
pub use pb::readiness_server::ReadinessServer;
pub use pb::retrieval_server::RetrievalServer;

/// Bounds each peer call and each chunk read. A peer's first answer may wait on its own S3 fetch.
pub const TIMEOUT: Duration = Duration::from_secs(10);
/// The most artifacts one `Used` request names: about a quarter of tonic's 4 MiB message limit.
const USED_BATCH: usize = 1 << 15;
/// Message size of a whole artifact's stream; well under gRPC's 4 MiB message limit, as [`CHUNK`] is.
const MESSAGE: usize = 256 << 10;
/// Chunks of one ranged S3 read: [`BUDGET`] bytes.
const WINDOW: u64 = BUDGET / CHUNK;
/// The limiter lane of a peer's request when TLS does not name its cell.
const PEER_LANE: &str = "peer";

/// A finished fetch: the lane that led it, and its answer.
type Landed = (String, StorageResult<Option<Bytes>>);

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct Flow {
    /// `from_s3`, `from_peer`, `to_peer` or `to_caller`.
    flow: &'static str,
}

/// The CDN's dashboard inputs beside the tier outcomes of `fallback_tier_reads` (#84 / B-36), registered once per
/// process.
#[derive(Clone, Default)]
pub struct Metrics {
    bytes: Family<Flow, Counter>,
    /// Retained artifacts of this node's ranges it holds verified: its L2 replicas.
    pub replicas: Gauge,
}

impl Metrics {
    pub fn new(admin: &Admin) -> Self {
        let metrics = Metrics::default();
        admin.register(
            "cdn_transfer_bytes",
            "Verified artifact bytes moved, by flow (from_s3, from_peer, to_peer, to_caller)",
            metrics.bytes.clone(),
        );
        admin.register(
            "cdn_l2_replicas",
            "Retained artifacts of this node's ranges that it holds verified",
            metrics.replicas.clone(),
        );
        metrics
    }

    fn moved(&self, flow: &'static str, bytes: &Bytes) {
        self.bytes
            .get_or_create(&Flow { flow })
            .inc_by(bytes.len() as u64);
    }
}

pub struct Transfer {
    artifacts: Arc<Artifacts>,
    peers: Arc<Peers>,
    metrics: Metrics,
    /// Fetches asking peers. Peers' requests never join these, so two nodes asking each other never wait on each other.
    /// Keyed by the sources too: a failure behind one caller's peers says nothing about another's.
    from_peers: Coalescer<(Hash, Vec<String>), Landed>,
    /// Fetches from the cache, then S3: every peer request, local requests naming no peers, and the last stage of
    /// those that do.
    from_s3: Coalescer<Hash, Landed>,
    s3: Arc<Limiter>,
    /// When this node last used each artifact (#92 / B-44).
    pub usage: Usage,
}

impl Transfer {
    pub fn new(
        artifacts: Arc<Artifacts>,
        peers: Arc<Peers>,
        protection: &protection::Metrics,
        metrics: &Metrics,
    ) -> Self {
        Transfer {
            artifacts,
            peers,
            metrics: metrics.clone(),
            from_peers: Coalescer::new("artifact_peers", protection),
            from_s3: Coalescer::new("artifact", protection),
            s3: Arc::new(Limiter::new("artifact_s3", S3_FETCHES, protection)),
            usage: Usage::default(),
        }
    }

    /// The verified artifact from the local cache, then `sources` (peers, in order), then S3; `Ok(None)` when
    /// S3 has no artifact by that hash. `lane` pays for an S3 fetch: the caller's cell, or its own lane for background
    /// work, e.g. `cell-a/warm` for prewarming.
    pub async fn get(
        &self,
        lane: &str,
        hash: &Hash,
        sources: &[Member],
    ) -> StorageResult<Option<Bytes>> {
        if sources.is_empty() {
            return self.fetch_s3(lane, hash).await;
        }
        // ponytail: a peer's request arriving meanwhile reads S3 itself rather than wait, since this fetch may be waiting
        // on that peer, directly or through others. That costs one extra S3 read when a third node asks. Placement keeps
        // holders from naming each other instead: each names only the owners ahead of it (`retention::sources`, B-34).
        let fetch = || async {
            // Checked inside the fetch: a request that just missed the previous one finds what it cached.
            if let Some(bytes) = self.artifacts.cached(hash).await {
                return Ok(Some(bytes));
            }
            if let Some(bytes) = self.via_peers(hash, sources, false).await {
                return Ok(Some(bytes));
            }
            self.fetch_s3(lane, hash).await
        };
        let addresses = sources.iter().map(|peer| peer.address.clone()).collect();
        coalesced(&self.from_peers, (*hash, addresses), lane, fetch).await
    }

    /// The verified artifact from the first of `sources` (peers, in order) that has it or reads it from S3,
    /// then cached here; `None` when none could serve it. Not coalesced: callers coalesce. `read` marks a caller's read.
    async fn via_peers(&self, hash: &Hash, sources: &[Member], read: bool) -> Option<Bytes> {
        let addresses: Vec<&str> = sources.iter().map(|peer| peer.address.as_str()).collect();
        for &address in self.peers.health().route(&addresses) {
            let Some(peer) = sources.iter().find(|peer| peer.address == address) else {
                continue;
            };
            match self.fetch_peer(peer, hash, false, read).await {
                Ok(Some(bytes)) => {
                    self.artifacts.fill(hash, bytes.clone()).await;
                    return Some(bytes);
                }
                Ok(None) => {}
                Err(status) => {
                    tracing::warn!(peer = %peer.node_id, %hash, %status, "artifact transfer failed")
                }
            }
        }
        None
    }

    async fn fetch_s3(&self, lane: &str, hash: &Hash) -> StorageResult<Option<Bytes>> {
        let fetch = || async {
            if let Some(bytes) = self.artifacts.cached(hash).await {
                return Ok(Some(bytes));
            }
            let _permit = self.s3.acquire(lane).await?;
            let got = self.artifacts.fetch_origin(hash).await;
            if let Ok(Some(bytes)) = &got {
                self.metrics.moved("from_s3", bytes);
            }
            got
        };
        coalesced(&self.from_s3, *hash, lane, fetch).await
    }

    /// Fills the cache with an artifact over the budget (#96 / B-49), chunk by chunk from `holders`' verified copies,
    /// then S3, within the [`deadline`] for its size. Nothing is cached unless its whole SHA-256 matches, and nothing
    /// is fetched for a cache that cannot hold it. `Ok(None)` when S3 proved it absent and no holder failed.
    pub async fn fill_chunked(
        &self,
        lane: &str,
        manifest: Arc<Manifest>,
        holders: &[Member],
    ) -> StorageResult<Option<()>> {
        let (hash, size) = (manifest.sha256, manifest.size);
        self.artifacts.fillable(&hash, size)?;
        let sources = holders.iter().map(|h| Source::Holder(Box::new(h.clone())));
        let sources = sources.chain([Source::S3]).collect();
        let all = 0..manifest.chunks.len() as u64;
        let (body, outcome) = self
            .feed()
            .chunks(lane.into(), manifest, all, sources, false);
        let fill = self.artifacts.fill_stream(&hash, body);
        match tokio::time::timeout(deadline(size), fill).await {
            Ok(Ok(())) => Ok(Some(())),
            Ok(Err(_)) if outcome.absent() && !outcome.holder_failed.load(Ordering::Relaxed) => {
                Ok(None)
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(unavailable(format!(
                "filling {hash} took over {:?}",
                deadline(size)
            ))),
        }
    }

    fn feed(&self) -> Feed {
        Feed {
            artifacts: self.artifacts.clone(),
            peers: self.peers.clone(),
            metrics: self.metrics.clone(),
            s3: self.s3.clone(),
        }
    }

    /// `peer`'s verified copy of the artifact, or `None` when it holds none; it never reads S3 for this. Nothing is
    /// cached here. `read` marks a caller's read, which keeps the artifact in use on `peer` (#92 / B-44).
    pub async fn held(
        &self,
        peer: &Member,
        hash: &Hash,
        read: bool,
    ) -> Result<Option<Bytes>, Status> {
        self.fetch_peer(peer, hash, true, read).await
    }

    /// How long ago `peer` last used each of `hashes` (#92 / B-44), `None` where it has no record.
    pub async fn used_of(&self, peer: &Member, hashes: &[Hash]) -> Result<Vec<Used>, Status> {
        let mut used = Vec::new();
        for batch in hashes.chunks(USED_BATCH) {
            used.extend(self.used_batch(peer, batch).await?);
        }
        Ok(used)
    }

    async fn used_batch(&self, peer: &Member, hashes: &[Hash]) -> Result<Vec<Used>, Status> {
        let channel = self
            .peers
            .pinned(&peer.address, Class::Control, Identity::from_member(peer))
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let request = pb::Hashes {
            hashes: hashes
                .iter()
                .map(|h| Bytes::copy_from_slice(&h.0))
                .collect(),
        };
        let mut client = ArtifactTransferClient::new(channel);
        let reply = self
            .peers
            .call(&peer.address, Class::Control, TIMEOUT, client.used(request))
            .await?
            .into_inner();
        if reply.millis.len() != hashes.len() || reply.known.len() != hashes.len() {
            return Err(Status::data_loss("ages do not match the hashes asked"));
        }
        Ok(reply
            .millis
            .iter()
            .zip(&reply.known)
            .map(|(&millis, &known)| match known {
                true => Used::Ago(Duration::from_millis(millis)),
                false => Used::Unrecorded {
                    uptime: Duration::from_millis(reply.uptime_millis),
                },
            })
            .collect())
    }

    /// Which of `hashes` `peer` holds verified (#93 / B-45). One control-class call, answered from its inventory.
    pub async fn held_of(&self, peer: &Member, hashes: &[Hash]) -> Result<BTreeSet<Hash>, Status> {
        let channel = self
            .peers
            .pinned(&peer.address, Class::Control, Identity::from_member(peer))
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let request = pb::Hashes {
            hashes: hashes
                .iter()
                .map(|h| Bytes::copy_from_slice(&h.0))
                .collect(),
        };
        let mut client = ArtifactTransferClient::new(channel);
        let reply = self
            .peers
            .call(&peer.address, Class::Control, TIMEOUT, client.held(request))
            .await?;
        hashes_of(&reply.into_inner())
    }

    /// The artifact's manifest (#96 / B-49) from this node or S3, or when S3 fails, from the first of `holders` that has
    /// one: the S3 error stands if none has. A holder's manifest is checked only for naming the artifact, so it is not
    /// remembered: a fill still checks the whole SHA-256, but a range read with it trusts that holder.
    pub async fn manifest(
        &self,
        hash: &Hash,
        holders: &[Member],
    ) -> StorageResult<Option<Arc<Manifest>>> {
        let error = match self.artifacts.manifest(hash, false).await {
            Err(error) => error,
            got => return got,
        };
        for holder in holders {
            match self.manifest_of(holder, hash).await {
                Ok(Some(manifest)) => return Ok(Some(Arc::new(manifest))),
                Ok(None) => {}
                Err(status) => {
                    tracing::warn!(%hash, holder = %holder.node_id, %status, "manifest unavailable")
                }
            }
        }
        Err(error)
    }

    /// `peer`'s manifest of the artifact, or `None` when it has none or predates the call.
    async fn manifest_of(&self, peer: &Member, hash: &Hash) -> Result<Option<Manifest>, Status> {
        let channel = self
            .peers
            .pinned(&peer.address, Class::Control, Identity::from_member(peer))
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let request = pb::ManifestRequest {
            hash: Bytes::copy_from_slice(&hash.0),
        };
        let mut client = ArtifactTransferClient::new(channel);
        let call = client.manifest(request);
        match self
            .peers
            .call(&peer.address, Class::Control, TIMEOUT, call)
            .await
        {
            Ok(reply) => Manifest::decode(hash, &reply.into_inner().manifest)
                .map(Some)
                .map_err(|e| Status::data_loss(e.to_string())),
            Err(status)
                if matches!(
                    status.code(),
                    tonic::Code::NotFound | tonic::Code::Unimplemented
                ) =>
            {
                Ok(None)
            }
            Err(status) => Err(status),
        }
    }

    /// The artifact streamed from `peer` and verified, or `None` when the peer could not find it. An artifact over the
    /// budget is `FAILED_PRECONDITION`, from the peer or once more than the budget arrived.
    async fn fetch_peer(
        &self,
        peer: &Member,
        hash: &Hash,
        held_only: bool,
        read: bool,
    ) -> Result<Option<Bytes>, Status> {
        let Some(mut stream) = open(&self.peers, peer, hash, 0..0, held_only, read).await? else {
            return Ok(None);
        };
        let peer = peer.address.as_str();
        let read = async {
            let mut body = BytesMut::new();
            while let Some(chunk) = self
                .peers
                .call(peer, Class::Bulk, TIMEOUT, stream.message())
                .await?
            {
                body.extend_from_slice(&chunk.data);
                if body.len() as u64 > BUDGET {
                    return Err(Status::failed_precondition(format!(
                        "artifact {hash} is over the budget"
                    )));
                }
            }
            Ok::<_, Status>(body.freeze())
        };
        let body = tokio::time::timeout(DEADLINE, read)
            .await
            .map_err(|_| Status::deadline_exceeded(format!("transfer took over {DEADLINE:?}")))??;
        if Hash::of(&body) != *hash {
            return Err(Status::data_loss(format!(
                "{} bytes received do not match the artifact's SHA-256",
                body.len()
            )));
        }
        self.metrics.moved("from_peer", &body);
        Ok(Some(body))
    }
}

/// `range` of the artifact from `peer` (both ends `0` for the whole), or `None` when it has none.
async fn open(
    peers: &Peers,
    peer: &Member,
    hash: &Hash,
    range: std::ops::Range<u64>,
    held_only: bool,
    read: bool,
) -> Result<Option<Streaming<pb::Chunk>>, Status> {
    let channel = peers
        .pinned(&peer.address, Class::Bulk, Identity::from_member(peer))
        .map_err(|e| Status::unavailable(e.to_string()))?;
    let request = pb::FetchRequest {
        hash: Bytes::copy_from_slice(&hash.0),
        held_only,
        offset: range.start,
        length: range.end - range.start,
        read,
    };
    let mut client = ArtifactTransferClient::new(channel);
    let call = client.fetch(request);
    match peers.call(&peer.address, Class::Bulk, TIMEOUT, call).await {
        Ok(response) => Ok(Some(response.into_inner())),
        Err(status) if status.code() == Code::NotFound => Ok(None),
        Err(status) => Err(status),
    }
}

/// Where a chunk stream reads from.
enum Source {
    Cache,
    /// A holder's verified copy, never its S3 reads.
    Holder(Box<Member>),
    S3,
}

/// What a chunk stream found, read once it ends.
#[derive(Default)]
struct Outcome {
    /// S3 had no artifact before any chunk was sent, though the manifest named it.
    absent: AtomicBool,
    /// A holder failed rather than lacked a copy, so it may hold the only one.
    holder_failed: AtomicBool,
}

impl Outcome {
    fn absent(&self) -> bool {
        self.absent.load(Ordering::Relaxed)
    }
}

/// What a chunk stream needs, apart from the [`Transfer`] that started it.
struct Feed {
    artifacts: Arc<Artifacts>,
    peers: Arc<Peers>,
    metrics: Metrics,
    s3: Arc<Limiter>,
}

/// Pieces of a range as they arrive.
enum Pieces<'a> {
    Body(Body),
    Peer(&'a Peers, &'a str, Box<Streaming<pb::Chunk>>),
}

impl Pieces<'_> {
    async fn next(&mut self) -> Result<Option<Bytes>, String> {
        match self {
            Pieces::Body(body) => body.next().await.transpose().map_err(|e| e.to_string()),
            Pieces::Peer(peers, peer, stream) => peers
                .call(peer, Class::Bulk, TIMEOUT, stream.message())
                .await
                .map(|chunk| chunk.map(|c| c.data))
                .map_err(|status| status.to_string()),
        }
    }
}

impl Feed {
    /// Chunks `chunks` of the artifact `manifest` describes, in order, each checked against it (#96 / B-49): from the
    /// first of `sources` that has them, the next one taking over from the chunk where one fails. Read as the stream
    /// is polled, a chunk ahead, so it holds a few chunks however long it is. It ends in an error unless every chunk
    /// came. A source that sends nothing for [`TIMEOUT`] is dropped, and a dropped stream stops reading at once.
    fn chunks(
        self,
        lane: String,
        manifest: Arc<Manifest>,
        chunks: std::ops::Range<u64>,
        sources: Vec<Source>,
        read: bool,
    ) -> (Body, Arc<Outcome>) {
        let (tx, rx) = mpsc::channel(1);
        let outcome = Arc::new(Outcome::default());
        let seen = outcome.clone();
        tokio::spawn(async move {
            let feed = self.run(lane, manifest, chunks, sources, read, &tx, &seen);
            // Wherever the feed waits, a dropped reader ends it, releasing any S3 permit.
            tokio::select! {
                biased;
                _ = tx.closed() => {}
                _ = feed => {}
            }
        });
        (Box::pin(ReceiverStream::new(rx)), outcome)
    }

    /// The body of [`Feed::chunks`].
    #[allow(clippy::too_many_arguments)]
    async fn run(
        &self,
        lane: String,
        manifest: Arc<Manifest>,
        chunks: std::ops::Range<u64>,
        sources: Vec<Source>,
        read: bool,
        tx: &mpsc::Sender<StorageResult<Bytes>>,
        seen: &Outcome,
    ) {
        let hash = manifest.sha256;
        let mut next = chunks.start;
        let mut last = String::from("no source");
        for source in sources {
            if next == chunks.end || tx.is_closed() {
                break;
            }
            let bytes = |from: u64, to: u64| manifest.chunk(from).start..manifest.chunk(to - 1).end;
            let relayed = match &source {
                Source::Cache => {
                    while next < chunks.end {
                        let Some(chunk) = self.artifacts.cached_chunk(&manifest, next).await else {
                            break;
                        };
                        if tx.send(Ok(chunk)).await.is_err() {
                            return;
                        }
                        next += 1;
                    }
                    Ok(())
                }
                Source::Holder(holder) => {
                    match open(
                        &self.peers,
                        holder,
                        &hash,
                        bytes(next, chunks.end),
                        true,
                        read,
                    )
                    .await
                    {
                        Ok(Some(stream)) => {
                            let pieces =
                                Pieces::Peer(&self.peers, &holder.address, Box::new(stream));
                            let relayed = self
                                .relay(pieces, &manifest, &mut next, chunks.end, tx, "from_peer")
                                .await;
                            seen.holder_failed
                                .fetch_or(relayed.is_err(), Ordering::Relaxed);
                            relayed
                        }
                        Ok(None) => Err(format!("{} holds no copy", holder.node_id)),
                        Err(status) => {
                            seen.holder_failed.store(true, Ordering::Relaxed);
                            Err(format!("{}: {status}", holder.node_id))
                        }
                    }
                }
                // One permit for the whole stage, so a long artifact queues once.
                // ponytail: unlike whole reads, concurrent feeds of one artifact read S3 apart, costing one read per
                // reader of a cold large artifact until its holders have it; coalesce windows if S3 cost shows.
                Source::S3 => match self.s3.acquire(&lane).await {
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                    Ok(_permit) => {
                        let mut relayed = Ok(());
                        while next < chunks.end && relayed.is_ok() && !tx.is_closed() {
                            let end = chunks.end.min(next + WINDOW);
                            relayed =
                                match self.artifacts.origin_range(&hash, bytes(next, end)).await {
                                    Ok(Some(body)) => {
                                        self.relay(
                                            Pieces::Body(body),
                                            &manifest,
                                            &mut next,
                                            end,
                                            tx,
                                            "from_s3",
                                        )
                                        .await
                                    }
                                    Ok(None) => {
                                        seen.absent.store(next == chunks.start, Ordering::Relaxed);
                                        Err("not in S3".into())
                                    }
                                    Err(error) => Err(error.to_string()),
                                };
                        }
                        relayed
                    }
                },
            };
            if let Err(detail) = relayed {
                tracing::warn!(%hash, chunk = next, %detail, "artifact chunk source failed");
                last = detail;
            }
        }
        if next < chunks.end {
            let detail = format!("chunk {next} of {hash} unavailable: {last}");
            let _ = tx.send(Err(unavailable(detail))).await;
        }
    }

    /// Passes on chunks `*next..end` cut from `pieces`, each checked; stops at the first failure.
    async fn relay(
        &self,
        mut pieces: Pieces<'_>,
        manifest: &Manifest,
        next: &mut u64,
        end: u64,
        tx: &mpsc::Sender<StorageResult<Bytes>>,
        flow: &'static str,
    ) -> Result<(), String> {
        let mut buffer = BytesMut::new();
        while *next < end {
            let want = (manifest.chunk(*next).end - manifest.chunk(*next).start) as usize;
            let fill = async {
                while buffer.len() < want {
                    match pieces.next().await? {
                        Some(piece) => buffer.extend_from_slice(&piece),
                        None => return Err("the source ended early".to_string()),
                    }
                }
                Ok(())
            };
            tokio::time::timeout(TIMEOUT, fill)
                .await
                .map_err(|_| format!("no chunk within {TIMEOUT:?}"))??;
            let chunk = buffer.split_to(want).freeze();
            if !manifest.verify(*next, &chunk) {
                return Err(format!("chunk {next} failed SHA-256 verification"));
            }
            self.metrics.moved(flow, &chunk);
            if tx.send(Ok(chunk)).await.is_err() {
                return Ok(());
            }
            *next += 1;
        }
        Ok(())
    }
}

/// `span` of an artifact from a stream of its chunks starting at byte `base`, as messages counted toward `flow`. It ends
/// `NOT_FOUND` if S3 proved the artifact absent before any chunk came. With `whole`, the artifact's SHA-256 when `span` is
/// all of it, the bytes are hashed as they pass and a mismatch is `DATA_LOSS` in place of the last chunk: the manifest
/// may be a holder's, which only that holder vouches for.
fn cut(
    (body, outcome): (Body, Arc<Outcome>),
    base: u64,
    span: std::ops::Range<u64>,
    whole: Option<Hash>,
    metrics: &Metrics,
    flow: &'static str,
) -> Chunks {
    let metrics = metrics.clone();
    let mut at = base;
    let mut hasher = Sha256::new();
    Box::pin(body.map(move |chunk| {
        let chunk = chunk.map_err(|error| match outcome.absent() {
            true => Status::not_found(error.to_string()),
            false => status_of(error),
        })?;
        let start = (span.start.max(at) - at) as usize;
        let end = (span.end.min(at + chunk.len() as u64).max(at) - at) as usize;
        let offset = at + start as u64;
        at += chunk.len() as u64;
        if let Some(hash) = whole {
            hasher.update(&chunk);
            if at == span.end && Hash(hasher.finalize_reset().into()) != hash {
                return Err(Status::data_loss(format!(
                    "the chunks of {hash} do not match its SHA-256"
                )));
            }
        }
        let data = chunk.slice(start.min(end)..end);
        metrics.moved(flow, &data);
        Ok(pb::Chunk { data, offset })
    }))
}

/// The SHA-256s of a [`pb::Hashes`], each 32 bytes.
pub fn hashes_of(message: &pb::Hashes) -> Result<BTreeSet<Hash>, Status> {
    message
        .hashes
        .iter()
        .map(|hash| {
            <[u8; 32]>::try_from(&hash[..])
                .map(Hash)
                .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))
        })
        .collect()
}

/// Runs `fetch` in `flights`, or joins the one running for `key`.
async fn coalesced<K: Ord + Clone, F: Future<Output = StorageResult<Option<Bytes>>>>(
    flights: &Coalescer<K, Landed>,
    key: K,
    lane: &str,
    fetch: impl FnOnce() -> F,
) -> StorageResult<Option<Bytes>> {
    // Only a leader from `lane` can pass on an overload: it is that lane's queue that is full.
    let accept =
        |(leader, got): &Landed| leader == lane || !matches!(got, Err(StorageError::Overloaded(_)));
    let fetch = || async { (lane.to_owned(), fetch().await) };
    flights.run(key, accept, fetch).await.1
}

type Chunks = Pin<Box<dyn Stream<Item = Result<pb::Chunk, Status>> + Send>>;

#[tonic::async_trait]
impl pb::artifact_transfer_server::ArtifactTransfer for Transfer {
    type FetchStream = Chunks;

    async fn fetch(&self, request: Request<pb::FetchRequest>) -> Result<Response<Chunks>, Status> {
        let lane = match Caller::of(&request) {
            Some(caller) => {
                caller.require(&["cdn"], None)?;
                caller.cell.clone()
            }
            None => PEER_LANE.to_owned(),
        };
        let ask = request.get_ref();
        let hash = <[u8; 32]>::try_from(&ask.hash[..])
            .map(Hash)
            .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))?;
        let whole = |got| answer(&hash, got, ask.offset, ask.length, &self.metrics, "to_peer");
        if ask.offset == 0 && ask.length == 0 {
            let got = match ask.held_only {
                true => self.artifacts.lookup(&hash).await,
                false => self.get(&lane, &hash, &[]).await,
            };
            if ask.read && matches!(got, Ok(Some(_))) {
                self.usage.read(&hash);
            }
            return whole(got);
        }
        // A range: from the cache, or for a peer that is not asking a holder, the cache and then S3. A holder never asks
        // S3, for the manifest either.
        if ask.held_only
            && self
                .artifacts
                .held_size(&hash)
                .await
                .map_err(status_of)?
                .is_none()
        {
            return Err(Status::not_found(format!("no artifact {hash} held")));
        }
        let manifest = self.artifacts.manifest(&hash, ask.held_only);
        let Some(manifest) = manifest.await.map_err(status_of)? else {
            // No manifest, as for one stored before them: a held copy within the budget is sliced, and otherwise S3 read
            // whole.
            let got = match ask.held_only {
                true => self.artifacts.lookup(&hash).await,
                false => self.get(&lane, &hash, &[]).await,
            };
            if ask.read && matches!(got, Ok(Some(_))) {
                self.usage.read(&hash);
            }
            return whole(got);
        };
        let span = span(ask.offset, ask.length, manifest.size)?;
        if ask.read {
            self.usage.read(&hash);
        }
        let sources = match ask.held_only {
            true => vec![Source::Cache],
            false => vec![Source::Cache, Source::S3],
        };
        let chunks = manifest.covering(&span);
        let base = chunks.start * CHUNK;
        let body = self
            .feed()
            .chunks(lane, manifest, chunks, sources, ask.read);
        Ok(Response::new(cut(
            body,
            base,
            span,
            // The peer checks what it fetches.
            None,
            &self.metrics,
            "to_peer",
        )))
    }

    async fn used(&self, request: Request<pb::Hashes>) -> Result<Response<pb::Ages>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&["cdn"], None)?;
        }
        let ages: Vec<Option<Duration>> = request
            .get_ref()
            .hashes
            .iter()
            .map(|hash| {
                <[u8; 32]>::try_from(&hash[..])
                    .map(|hash| self.usage.reported(&Hash(hash)))
                    .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))
            })
            .collect::<Result<_, _>>()?;
        Ok(Response::new(pb::Ages {
            millis: ages
                .iter()
                .map(|age| age.map_or(0, |age| age.as_millis() as u64))
                .collect(),
            known: ages.iter().map(Option::is_some).collect(),
            uptime_millis: self.usage.uptime().as_millis() as u64,
        }))
    }

    async fn held(&self, request: Request<pb::Hashes>) -> Result<Response<pb::Hashes>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&["cdn"], None)?;
        }
        let held = self
            .artifacts
            .held_verified(&hashes_of(request.get_ref())?)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        Ok(Response::new(pb::Hashes {
            hashes: held.iter().map(|h| Bytes::copy_from_slice(&h.0)).collect(),
        }))
    }

    async fn manifest(
        &self,
        request: Request<pb::ManifestRequest>,
    ) -> Result<Response<pb::ManifestReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&["cdn"], None)?;
        }
        let hash = <[u8; 32]>::try_from(&request.get_ref().hash[..])
            .map(Hash)
            .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))?;
        // Only what this node knows: asking S3 or peers here could loop between holders.
        match self
            .artifacts
            .manifest(&hash, true)
            .await
            .map_err(status_of)?
        {
            Some(manifest) => Ok(Response::new(pb::ManifestReply {
                manifest: manifest.encode().into(),
            })),
            None => Err(Status::not_found(format!("no manifest of {hash}"))),
        }
    }
}

/// The artifact, or the range `offset` and `length` ask for, streamed in messages, or the status of a failed lookup.
/// Each message counts toward `flow` as it is emitted, so an abandoned stream counts only what was sent.
fn answer(
    hash: &Hash,
    got: StorageResult<Option<Bytes>>,
    offset: u64,
    length: u64,
    metrics: &Metrics,
    flow: &'static str,
) -> Result<Response<Chunks>, Status> {
    match got {
        // The stream is polled only as the bulk connection's flow control allows.
        Ok(Some(bytes)) => {
            let span = span(offset, length, bytes.len() as u64)?;
            let bytes = bytes.slice(span.start as usize..span.end as usize);
            let metrics = metrics.clone();
            let chunks = (0..bytes.len()).step_by(MESSAGE).map(move |at| {
                let data = bytes.slice(at..bytes.len().min(at + MESSAGE));
                metrics.moved(flow, &data);
                let offset = span.start + at as u64;
                Ok(pb::Chunk { data, offset })
            });
            Ok(Response::new(Box::pin(tokio_stream::iter(chunks))))
        }
        Ok(None) => Err(Status::not_found(format!("no artifact {hash}"))),
        Err(error) => Err(status_of(error)),
    }
}

fn status_of(error: StorageError) -> Status {
    match error {
        StorageError::Overloaded(_) => Status::resource_exhausted(error.to_string()),
        // Over the budget: not a failure of this node, so it opens no breaker. Ask for ranges.
        StorageError::Unsupported(_) => Status::failed_precondition(error.to_string()),
        error => Status::unavailable(error.to_string()),
    }
}

/// What a retrieval reads by: the artifact, and the limiter lane an S3 fetch for it pays from.
pub struct Get {
    pub lane: String,
    pub hash: Hash,
}

impl ReadKey for Get {
    fn cell(&self) -> &str {
        &self.lane
    }

    fn identity(&self) -> (String, Vec<u8>) {
        (String::new(), self.hash.0.to_vec())
    }
}

/// Retrieval by SHA-256 for the CDN's callers (#83 / B-35): the B-22 [`SourceChain`] over this node's optional L1
/// (#94 / B-46), its cache, the artifact's L2 holders ([`Transfer::held`]), the holders again as peers that read S3 for
/// it, then S3 itself. Every tier below L1 verifies what it returns, and L1 holds only what they returned; only S3 proves
/// an artifact absent. Holders and peers fill this node's cache, and every answer fills L1. An artifact over [`BUDGET`] is
/// read in chunks beside the chain, so it never enters L1; a range of one L1 holds is cut from that copy.
// ponytail: on a node that does not hold the artifact, an L1 miss still fills its L2 cache, which the next prewarm pass
// evicts. Skip L2 fills for ranges this node does not own when L1 is on, if that churn shows.
pub struct Retrieval {
    cell: String,
    chain: SourceChain<Get>,
    metrics: Metrics,
    transfer: Arc<Transfer>,
    holders: Arc<Holders>,
    l1: Option<Arc<dyn CacheStorage>>,
}

impl Retrieval {
    /// `me` is this node's ID as the directory names it, `domain` its failure domain, `cell` its cell; `l1`, when
    /// given, is read first and filled with every answer.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        transfer: Arc<Transfer>,
        l1: Option<Arc<dyn CacheStorage>>,
        placement: Placement,
        me: String,
        domain: String,
        cell: String,
        metrics_of_tiers: &fallback::Metrics,
        protection: &protection::Metrics,
    ) -> Self {
        let metrics = transfer.metrics.clone();
        let placed = Arc::new(Placed {
            transfer: transfer.clone(),
            placement,
            me,
        });
        let holders = Arc::new(Holders {
            placed: placed.clone(),
            domain,
            sources: Sources::default(),
        });
        let mut tiers: Vec<Arc<dyn Tier<Get>>> = Vec::new();
        if let Some(l1) = &l1 {
            tiers.push(Arc::new(L1(l1.clone())));
        }
        tiers.extend::<[Arc<dyn Tier<Get>>; 4]>([
            Arc::new(Cache(transfer.clone())),
            holders.clone(),
            Arc::new(AsPeers(placed)),
            Arc::new(FromS3(transfer.clone())),
        ]);
        Retrieval {
            cell,
            chain: SourceChain::new(CDN, tiers, metrics_of_tiers, protection),
            metrics,
            transfer,
            holders,
            l1,
        }
    }

    /// The verified artifact, or `Ok(None)` when S3 has none by that hash. `lane` pays for an S3 fetch: the caller's
    /// cell.
    pub async fn get_artifact(&self, lane: &str, hash: &Hash) -> StorageResult<Option<Bytes>> {
        let get = Get {
            lane: lane.to_owned(),
            hash: *hash,
        };
        // ponytail: `Found` holds a `Vec`, so each retrieval copies the artifact once; make it `Bytes` if that shows.
        let found = self.chain.read(&get, 0).await?.value.map(Bytes::from);
        // A read keeps the artifact in use here, an L1 hit included; the holders it came from recorded it too (#92 /
        // B-44).
        if found.is_some() {
            self.transfer.usage.read(hash);
        }
        Ok(found)
    }
}

#[tonic::async_trait]
impl pb::retrieval_server::Retrieval for Retrieval {
    type RetrieveStream = Chunks;

    async fn retrieve(
        &self,
        request: Request<pb::RetrieveRequest>,
    ) -> Result<Response<Chunks>, Status> {
        let lane = match Caller::of(&request) {
            Some(caller) => {
                caller.require(&[GATEWAY, COMPUTE, CDN], Some(&self.cell))?;
                caller.cell.clone()
            }
            None => self.cell.clone(),
        };
        let ask = request.get_ref();
        let hash = <[u8; 32]>::try_from(&ask.hash[..])
            .map(Hash)
            .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))?;
        let (offset, length) = (ask.offset, ask.length);
        let artifacts = &self.transfer.artifacts;
        let in_l1 = match &self.l1 {
            Some(l1) => l1.size(&hash).await.ok().flatten(),
            None => None,
        };
        let held = match in_l1 {
            Some(size) => Some(size),
            None => artifacts.held_size(&hash).await.ok().flatten(),
        };
        let whole = offset == 0 && length == 0;
        // Read whole only within the budget, and for a range only from a copy held here (#96 / B-49).
        let mut failed = None;
        if (whole || held.is_some()) && !artifacts.over_budget(&hash).await {
            match self.get_artifact(&lane, &hash).await {
                Err(error) => failed = Some(error),
                got => return answer(&hash, got, offset, length, &self.metrics, "to_caller"),
            }
        }
        // Without a placement view no holder is asked; the cache and S3 still are.
        let holders = self.holders.members(&hash).unwrap_or_else(|error| {
            tracing::warn!(%hash, %error, "artifact holders unknown");
            Vec::new()
        });
        let me = &self.holders.placed.me;
        let holders: Vec<_> = holders.into_iter().filter(|h| &h.node_id != me).collect();
        let manifest = match self.transfer.manifest(&hash, &holders).await {
            Ok(Some(manifest)) if !whole || manifest.size > BUDGET => manifest,
            // Stored before manifests, or within the budget and not readable whole.
            Ok(_) => {
                let got = match failed {
                    Some(error) => Err(error),
                    None => self.get_artifact(&lane, &hash).await,
                };
                return answer(&hash, got, offset, length, &self.metrics, "to_caller");
            }
            Err(error) => return Err(status_of(failed.unwrap_or(error))),
        };
        let span = span(offset, length, manifest.size)?;
        let mut sources = vec![Source::Cache];
        sources.extend(holders.into_iter().map(|h| Source::Holder(Box::new(h))));
        sources.push(Source::S3);
        let chunks = manifest.covering(&span);
        let base = chunks.start * CHUNK;
        let all = (span == (0..manifest.size)).then_some(hash);
        self.transfer.usage.read(&hash);
        let body = self
            .transfer
            .feed()
            .chunks(lane, manifest, chunks, sources, true);
        Ok(Response::new(cut(
            body,
            base,
            span,
            all,
            &self.metrics,
            "to_caller",
        )))
    }
}

fn found(bytes: Bytes) -> Read {
    Read::Found(Found {
        value: Some(bytes.to_vec()),
        revision: 0,
    })
}

fn unavailable(detail: String) -> StorageError {
    StorageError::Unavailable(ErrorContext {
        engine: "retrieval",
        instance: CDN.into(),
        file: None,
        partition: None,
        detail,
    })
}

/// This node's view of where artifacts are held.
struct Placed {
    transfer: Arc<Transfer>,
    placement: Placement,
    me: String,
}

/// The node's L1 (#94 / B-46): bytes a tier below verified, served without hashing them again.
struct L1(Arc<dyn CacheStorage>);

#[async_trait::async_trait]
impl Tier<Get> for L1 {
    fn name(&self) -> &'static str {
        "l1"
    }

    async fn read(&self, key: &Get, _: u64) -> StorageResult<Read> {
        Ok(match self.0.get(&key.hash).await? {
            Some(body) => found(collect(body).await?),
            None => Read::Miss,
        })
    }

    /// Keeps what a tier below found; an absence S3 proved is not kept.
    async fn fill(&self, key: &Get, found: &Found) -> StorageResult<()> {
        match &found.value {
            Some(bytes) => {
                let bytes = Bytes::copy_from_slice(bytes);
                self.0.put(&key.hash, artifact_storage::body(bytes)).await
            }
            None => Ok(()),
        }
    }
}

/// The node's own verified copy.
struct Cache(Arc<Transfer>);

#[async_trait::async_trait]
impl Tier<Get> for Cache {
    fn name(&self) -> &'static str {
        "cache"
    }

    async fn read(&self, key: &Get, _: u64) -> StorageResult<Read> {
        Ok(match self.0.artifacts.cached(&key.hash).await {
            Some(bytes) => found(bytes),
            None => Read::Miss,
        })
    }
}

/// The holders' verified copies, never their S3 reads (#82 / B-34). A holder without one is reported to
/// [`Sources::missing`], so reads skip it for [`bedrock_lib::relays::sources::RECHECK`].
struct Holders {
    placed: Arc<Placed>,
    domain: String,
    sources: Sources,
}

#[async_trait::async_trait]
impl Tier<Get> for Holders {
    fn name(&self) -> &'static str {
        "l2"
    }

    async fn read(&self, key: &Get, _: u64) -> StorageResult<Read> {
        let content = placement::content(&key.hash.0);
        let transfer = &self.placed.transfer;
        let holders = self.members(&key.hash)?;
        let mut failed = None;
        for holder in holders.iter().filter(|m| m.node_id != self.placed.me) {
            match transfer.held(holder, &key.hash, true).await {
                Ok(Some(bytes)) => {
                    transfer.artifacts.fill(&key.hash, bytes.clone()).await;
                    return Ok(found(bytes));
                }
                Ok(None) => self.sources.missing(&holder.node_id, CDN, content),
                Err(status) => {
                    tracing::warn!(node = %holder.node_id, hash = %key.hash, %status, "l2 holder read failed");
                    failed = Some(status.to_string());
                }
            }
        }
        failed.map_or(Ok(Read::Miss), |detail| Err(unavailable(detail)))
    }
}

impl Holders {
    /// The artifact's L2 holders, in the order reads try them.
    fn members(&self, hash: &Hash) -> StorageResult<Vec<Member>> {
        let (members, directory) = (self.placed.placement)().map_err(unavailable)?;
        Ok(self
            .sources
            .select(
                &members,
                &directory,
                self.placed.transfer.peers.health(),
                &self.domain,
                CDN,
                "",
                placement::content(&hash.0),
                0,
            )
            .into_iter()
            .cloned()
            .collect())
    }
}

/// The holders again, as peers that read S3 for an artifact they lack: a cold artifact is read from S3 once per
/// holder, however many nodes ask, and its holders keep it.
struct AsPeers(Arc<Placed>);

#[async_trait::async_trait]
impl Tier<Get> for AsPeers {
    fn name(&self) -> &'static str {
        "peer"
    }

    async fn read(&self, key: &Get, _: u64) -> StorageResult<Read> {
        let (members, directory) = (self.0.placement)().map_err(unavailable)?;
        let sources: Vec<Member> = placement::owners(&directory, placement::content(&key.hash.0))
            .iter()
            .filter(|owner| owner.node != self.0.me)
            .filter_map(|owner| members.get(&owner.node).cloned())
            .collect();
        Ok(
            match self.0.transfer.via_peers(&key.hash, &sources, true).await {
                Some(bytes) => found(bytes),
                None => Read::Miss,
            },
        )
    }
}

/// S3, through B-31's coalesced and limited fetch; the only tier that proves an artifact absent.
struct FromS3(Arc<Transfer>);

#[async_trait::async_trait]
impl Tier<Get> for FromS3 {
    fn name(&self) -> &'static str {
        "s3"
    }

    async fn read(&self, key: &Get, _: u64) -> StorageResult<Read> {
        Ok(match self.0.get(&key.lane, &key.hash, &[]).await? {
            Some(bytes) => found(bytes),
            None => Read::Found(Found {
                value: None,
                revision: 0,
            }),
        })
    }
}

#[cfg(all(test, not(madsim)))]
#[path = "../tests/unit/artifact_transfer.rs"]
mod tests;
