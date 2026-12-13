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
//!
//! Which peers to name (`retention::sources`, B-34), what to prewarm and what to retain (B-32) are the caller's.
//!
//! [`Retrieval`] serves the CDN's callers by SHA-256 (#83 / B-35) through a B-22 [`SourceChain`] over the tiers above;
//! callers reach it with `bedrock_lib::cdn::get_artifact`, and read path rows with `bedrock_lib::cdn::get_path` from the
//! `cdn` range owners' `Reads` service.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::admin::Admin;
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
use tokio_stream::Stream;
use tonic::{Code, Request, Response, Status};

use crate::artifact_storage::{Artifacts, CacheStorage, Hash, collect};
use crate::retention::{Placement, Usage};

pub use bedrock_lib::cdn::{DEADLINE, pb};
use pb::artifact_transfer_client::ArtifactTransferClient;
pub use pb::artifact_transfer_server::ArtifactTransferServer;
pub use pb::readiness_server::ReadinessServer;
pub use pb::retrieval_server::RetrievalServer;

/// Bounds each peer call and each chunk read. A peer's first answer may wait on its own S3 fetch.
pub const TIMEOUT: Duration = Duration::from_secs(10);
/// Well under gRPC's 4 MiB message limit.
const CHUNK: usize = 256 << 10;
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
    s3: Limiter,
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
            s3: Limiter::new("artifact_s3", S3_FETCHES, protection),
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
    pub async fn used_of(
        &self,
        peer: &Member,
        hashes: &[Hash],
    ) -> Result<Vec<Option<Duration>>, Status> {
        let channel = self
            .peers
            .pinned(&peer.address, Class::Control, identity(peer))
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
            .map(|(&millis, &known)| known.then_some(Duration::from_millis(millis)))
            .collect())
    }

    /// Which of `hashes` `peer` holds verified (#93 / B-45). One control-class call, answered from its inventory.
    pub async fn held_of(&self, peer: &Member, hashes: &[Hash]) -> Result<BTreeSet<Hash>, Status> {
        let channel = self
            .peers
            .pinned(&peer.address, Class::Control, identity(peer))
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

    /// The artifact streamed from `peer` and verified, or `None` when the peer could not find it.
    async fn fetch_peer(
        &self,
        peer: &Member,
        hash: &Hash,
        held_only: bool,
        read: bool,
    ) -> Result<Option<Bytes>, Status> {
        let channel = self
            .peers
            .pinned(&peer.address, Class::Bulk, identity(peer))
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let peer = peer.address.as_str();
        let request = pb::FetchRequest {
            hash: Bytes::copy_from_slice(&hash.0),
            held_only,
            read,
        };
        let mut client = ArtifactTransferClient::new(channel);
        let call = client.fetch(request);
        let mut stream = match self.peers.call(peer, Class::Bulk, TIMEOUT, call).await {
            Ok(response) => response.into_inner(),
            Err(status) if status.code() == Code::NotFound => return Ok(None),
            Err(status) => return Err(status),
        };
        // ponytail: whole artifacts are buffered, as in `artifact_storage::collect`.
        let read = async {
            let mut body = BytesMut::new();
            while let Some(chunk) = self
                .peers
                .call(peer, Class::Bulk, TIMEOUT, stream.message())
                .await?
            {
                body.extend_from_slice(&chunk.data);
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

/// Under mutual TLS an unpinned channel accepts only relays and the API: a peer must be the member it names.
fn identity(peer: &Member) -> Identity {
    Identity {
        service: peer.service.clone(),
        cell: peer.cell.clone(),
        node_id: peer.node_id.clone(),
        host: bedrock_lib::transport::host_of(&peer.address).into(),
    }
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
        let hash = <[u8; 32]>::try_from(&request.get_ref().hash[..])
            .map(Hash)
            .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))?;
        let got = if request.get_ref().held_only {
            self.artifacts.lookup(&hash).await
        } else {
            self.get(&lane, &hash, &[]).await
        };
        if request.get_ref().read && matches!(got, Ok(Some(_))) {
            self.usage.read(&hash);
        }
        answer(&hash, got, &self.metrics, "to_peer")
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
                    .map(|hash| self.usage.age(&Hash(hash)))
                    .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))
            })
            .collect::<Result<_, _>>()?;
        Ok(Response::new(pb::Ages {
            millis: ages
                .iter()
                .map(|age| age.map_or(0, |age| age.as_millis() as u64))
                .collect(),
            known: ages.iter().map(Option::is_some).collect(),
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
}

/// The artifact streamed in chunks, or the status of a failed lookup. Each chunk counts toward `flow` as it is
/// emitted, so an abandoned stream counts only what was sent.
fn answer(
    hash: &Hash,
    got: StorageResult<Option<Bytes>>,
    metrics: &Metrics,
    flow: &'static str,
) -> Result<Response<Chunks>, Status> {
    match got {
        // The stream is polled only as the bulk connection's flow control allows.
        Ok(Some(bytes)) => {
            let metrics = metrics.clone();
            let chunks = (0..bytes.len()).step_by(CHUNK).map(move |at| {
                let data = bytes.slice(at..bytes.len().min(at + CHUNK));
                metrics.moved(flow, &data);
                Ok(pb::Chunk { data })
            });
            Ok(Response::new(Box::pin(tokio_stream::iter(chunks))))
        }
        Ok(None) => Err(Status::not_found(format!("no artifact {hash}"))),
        Err(error @ StorageError::Overloaded(_)) => {
            Err(Status::resource_exhausted(error.to_string()))
        }
        Err(error) => Err(Status::unavailable(error.to_string())),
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
/// an artifact absent. Holders and peers fill this node's cache, and every answer fills L1.
// ponytail: on a node that does not hold the artifact, an L1 miss still fills its L2 cache, which the next prewarm pass
// evicts. Skip L2 fills for ranges this node does not own when L1 is on, if that churn shows.
pub struct Retrieval {
    cell: String,
    transfer: Arc<Transfer>,
    chain: SourceChain<Get>,
    metrics: Metrics,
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
        let serving = transfer.clone();
        let placed = Arc::new(Placed {
            transfer: transfer.clone(),
            placement,
            me,
        });
        let mut tiers: Vec<Arc<dyn Tier<Get>>> = Vec::new();
        if let Some(l1) = l1 {
            tiers.push(Arc::new(L1(l1)));
        }
        tiers.extend::<[Arc<dyn Tier<Get>>; 4]>([
            Arc::new(Cache(transfer.clone())),
            Arc::new(Holders {
                placed: placed.clone(),
                domain,
                sources: Sources::default(),
            }),
            Arc::new(AsPeers(placed)),
            Arc::new(FromS3(transfer)),
        ]);
        Retrieval {
            cell,
            transfer: serving,
            chain: SourceChain::new(CDN, tiers, metrics_of_tiers, protection),
            metrics,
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
        let hash = <[u8; 32]>::try_from(&request.get_ref().hash[..])
            .map(Hash)
            .map_err(|_| Status::invalid_argument("hash must be 32 bytes"))?;
        answer(
            &hash,
            self.get_artifact(&lane, &hash).await,
            &self.metrics,
            "to_caller",
        )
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
                self.0
                    .put(&key.hash, crate::artifact_storage::body(bytes))
                    .await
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
        let (members, directory) = (self.placed.placement)().map_err(unavailable)?;
        let content = placement::content(&key.hash.0);
        let transfer = &self.placed.transfer;
        let holders = self.sources.select(
            &members,
            &directory,
            transfer.peers.health(),
            &self.domain,
            CDN,
            "",
            content,
            0,
        );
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
