use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use async_trait::async_trait;
use bedrock_lib::admin::Admin;
use bedrock_lib::health::fallback;
use bedrock_lib::health::storage::StorageHealth;
use tokio::sync::watch;
use tokio::time::sleep;

use super::pb::artifact_transfer_server::ArtifactTransfer;
use super::*;
use crate::artifact_storage::{CacheStorage, Memory, Origin};

/// S3 holding `artifacts`; reads count, then wait until `open` is set.
struct Gated {
    artifacts: BTreeMap<Hash, Bytes>,
    gets: AtomicUsize,
    open: watch::Sender<bool>,
}

impl Gated {
    fn new(artifacts: &[&Bytes], open: bool) -> Arc<Self> {
        Arc::new(Gated {
            artifacts: artifacts
                .iter()
                .map(|a| (Hash::of(a), (*a).clone()))
                .collect(),
            gets: AtomicUsize::new(0),
            open: watch::channel(open).0,
        })
    }
}

#[async_trait]
impl Origin for Gated {
    async fn put(&self, _: &Hash, _: u64, _: bedrock_lib::cdn::Body) -> StorageResult<()> {
        unreachable!()
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.open.subscribe().wait_for(|open| *open).await.unwrap();
        Ok(self.artifacts.get(hash).cloned())
    }
}

struct Node {
    admin: Arc<Admin>,
    cache: Arc<Memory>,
    transfer: Arc<Transfer>,
}

fn node(origin: Arc<dyn Origin>) -> Node {
    let admin = Admin::new();
    let cache = Arc::new(Memory::default());
    let artifacts = Artifacts::new(origin, cache.clone(), StorageHealth::new(&admin));
    let transfer = Transfer::new(
        Arc::new(artifacts),
        Arc::new(Peers::new(&admin)),
        &protection::Metrics::new(&admin),
        &Metrics::new(&admin),
    );
    Node {
        admin,
        cache,
        transfer: Arc::new(transfer),
    }
}

/// Serves `service` on a local port and returns its address.
async fn serve<T: ArtifactTransfer>(service: Arc<T>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ArtifactTransferServer::from_arc(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    addr.to_string()
}

/// A peer's request, as another node sends it.
async fn peer_fetch(addr: String, hash: Hash) -> Bytes {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy();
    let request = pb::FetchRequest {
        hash: Bytes::copy_from_slice(&hash.0),
        ..Default::default()
    };
    let mut stream = ArtifactTransferClient::new(channel)
        .fetch(request)
        .await
        .unwrap()
        .into_inner();
    let mut body = BytesMut::new();
    while let Some(chunk) = stream.message().await.unwrap() {
        body.extend_from_slice(&chunk.data);
    }
    body.freeze()
}

/// The peer serving at `address`; without TLS its identity is not checked.
fn peer(address: &str) -> bedrock_lib::replication::pb::Member {
    bedrock_lib::replication::pb::Member {
        node_id: address.into(),
        address: address.into(),
        ..Default::default()
    }
}

fn artifact(len: usize) -> Bytes {
    (0..len).map(|i| (i * 7 % 251) as u8).collect()
}

/// Awaits `request`, counting it in `joined` once its first poll returns. Nothing before the coalescer awaits, so by
/// then it leads the S3 fetch or waits on it.
async fn joining<T>(request: impl Future<Output = T>, joined: &AtomicUsize) -> T {
    let mut request = std::pin::pin!(request);
    let mut first = true;
    std::future::poll_fn(|cx| {
        let poll = request.as_mut().poll(cx);
        if std::mem::take(&mut first) {
            joined.fetch_add(1, Ordering::SeqCst);
        }
        poll
    })
    .await
}

/// The node's transfer service, counting the peer requests that joined its fetch.
struct Counting(Arc<Transfer>, Arc<AtomicUsize>);

#[tonic::async_trait]
impl ArtifactTransfer for Counting {
    type FetchStream = Chunks;

    async fn fetch(&self, request: Request<pb::FetchRequest>) -> Result<Response<Chunks>, Status> {
        joining(self.0.fetch(request), &self.1).await
    }

    async fn held(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Hashes>, Status> {
        Err(Status::unimplemented("held"))
    }

    async fn used(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Ages>, Status> {
        Err(Status::unimplemented("used"))
    }

    async fn manifest(
        &self,
        _: Request<pb::ManifestRequest>,
    ) -> Result<Response<pb::ManifestReply>, Status> {
        Err(Status::unimplemented("manifest"))
    }
}

/// #79 acceptance: 100 concurrent requests for one missing hash, from peers and local prewarming, cause one S3 fetch,
/// and the peer request that arrives before prewarming starts leads it.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_peer_and_local_requests_share_one_s3_fetch() {
    let artifact = artifact(1 << 20);
    let hash = Hash::of(&artifact);
    let origin = Gated::new(&[&artifact], false);
    let server = node(origin.clone());
    let joined = Arc::new(AtomicUsize::new(0));
    let addr = serve(Arc::new(Counting(server.transfer.clone(), joined.clone()))).await;

    let mut requests = tokio::task::JoinSet::new();
    requests.spawn(peer_fetch(addr.clone(), hash));
    while origin.gets.load(Ordering::SeqCst) == 0 {
        sleep(Duration::from_millis(5)).await;
    }
    for i in 1..100 {
        if i % 2 == 0 {
            requests.spawn(peer_fetch(addr.clone(), hash));
        } else {
            let transfer = server.transfer.clone();
            let joined = joined.clone();
            requests.spawn(async move {
                let got = joining(transfer.get("cell-a/warm", &hash, &[]), &joined).await;
                got.unwrap().unwrap()
            });
        }
    }
    // Everyone joins the running fetch before S3 answers; a late joiner would hit the cache and miss the count below.
    while joined.load(Ordering::SeqCst) < 100 {
        sleep(Duration::from_millis(5)).await;
    }
    origin.open.send_replace(true);

    let got = requests.join_all().await;
    assert_eq!(got.len(), 100);
    assert!(got.iter().all(|bytes| *bytes == artifact));
    assert_eq!(origin.gets.load(Ordering::SeqCst), 1);
    let metrics = server.admin.render();
    assert!(
        metrics.contains(r#"bedrock_read_coalesced_total{source="artifact"} 99"#),
        "{metrics}"
    );
    assert!(server.cache.size(&hash).await.unwrap().is_some());
}

/// A peer's copy is used and cached, and S3 is not read.
#[tokio::test(flavor = "multi_thread")]
async fn a_peers_copy_is_streamed_verified_and_cached() {
    let artifact = artifact(MESSAGE * 3 + 5);
    let hash = Hash::of(&artifact);
    let holder = node(Gated::new(&[&artifact], true));
    let addr = serve(holder.transfer.clone()).await;
    let origin = Gated::new(&[], true);
    let receiver = node(origin.clone());

    let got = receiver.transfer.get("cell-a", &hash, &[peer(&addr)]).await;
    assert_eq!(got.unwrap().unwrap(), artifact);
    assert_eq!(origin.gets.load(Ordering::SeqCst), 0);
    assert!(receiver.cache.size(&hash).await.unwrap().is_some());
    // The call and its five chunk reads (four chunks and the end) ran on the bulk connection.
    let metrics = receiver.admin.render();
    assert!(
        metrics.contains(r#"bedrock_transport_calls_total{class="Bulk",outcome="Ok"} 6"#)
            && !metrics.contains(r#"class="Control""#),
        "{metrics}"
    );
    // The dashboards' transfer bytes (#84 / B-36): the holder read S3 and served its peer, which received the bytes.
    let size = artifact.len();
    assert!(
        metrics.contains(&format!(
            r#"bedrock_cdn_transfer_bytes_total{{flow="from_peer"}} {size}"#
        )),
        "{metrics}"
    );
    let served = holder.admin.render();
    for flow in ["from_s3", "to_peer"] {
        assert!(
            served.contains(&format!(
                r#"bedrock_cdn_transfer_bytes_total{{flow="{flow}"}} {size}"#
            )),
            "{served}"
        );
    }

    // Neither the peer nor S3 has it: a missing artifact, not an error.
    let missing = Hash::of(b"missing");
    let addr = serve(holder.transfer.clone()).await;
    let got = receiver
        .transfer
        .get("cell-a", &missing, &[peer(&addr)])
        .await;
    assert_eq!(got.unwrap(), None);
}

/// Two nodes fetching one artifact from each other do not wait on each other: each peer's request reads S3 instead of
/// joining the fetch that is asking the other node, which would stall both for `TIMEOUT`.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_fetching_from_each_other_do_not_wait_on_each_other() {
    let artifact = artifact(MESSAGE + 1);
    let hash = Hash::of(&artifact);
    let (a_origin, b_origin) = (
        Gated::new(&[&artifact], false),
        Gated::new(&[&artifact], false),
    );
    let (a, b) = (node(a_origin.clone()), node(b_origin.clone()));
    let (a_addr, b_addr) = (
        serve(a.transfer.clone()).await,
        serve(b.transfer.clone()).await,
    );

    let a_get = tokio::spawn({
        let transfer = a.transfer.clone();
        async move { transfer.get("cell-a/warm", &hash, &[peer(&b_addr)]).await }
    });
    let b_get = tokio::spawn({
        let transfer = b.transfer.clone();
        async move { transfer.get("cell-a/warm", &hash, &[peer(&a_addr)]).await }
    });
    // Each node's S3 is read for the other's request, not held up behind its own fetch.
    let reached = async {
        while a_origin.gets.load(Ordering::SeqCst) + b_origin.gets.load(Ordering::SeqCst) < 2 {
            sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(TIMEOUT / 2, reached).await.unwrap();
    a_origin.open.send_replace(true);
    b_origin.open.send_replace(true);

    assert_eq!(a_get.await.unwrap().unwrap().unwrap(), artifact);
    assert_eq!(b_get.await.unwrap().unwrap().unwrap(), artifact);
    assert_eq!(a_origin.gets.load(Ordering::SeqCst), 1);
    assert_eq!(b_origin.gets.load(Ordering::SeqCst), 1);
}

/// A peer whose stream ends early, with a clean end of stream.
struct Truncating(Bytes);

#[tonic::async_trait]
impl ArtifactTransfer for Truncating {
    type FetchStream = Chunks;

    async fn fetch(&self, _: Request<pb::FetchRequest>) -> Result<Response<Chunks>, Status> {
        let half = pb::Chunk {
            data: self.0.slice(..self.0.len() / 2),
            offset: 0,
        };
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(half)]))))
    }

    async fn held(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Hashes>, Status> {
        Err(Status::unimplemented("held"))
    }

    async fn used(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Ages>, Status> {
        Err(Status::unimplemented("used"))
    }

    async fn manifest(
        &self,
        _: Request<pb::ManifestRequest>,
    ) -> Result<Response<pb::ManifestReply>, Status> {
        Err(Status::unimplemented("manifest"))
    }
}

/// #79 acceptance: a truncated transfer is rejected, neither cached nor served, and the artifact comes from S3.
#[tokio::test(flavor = "multi_thread")]
async fn a_truncated_transfer_is_rejected() {
    let artifact = artifact(MESSAGE + 1);
    let hash = Hash::of(&artifact);
    let addr = serve(Arc::new(Truncating(artifact.clone()))).await;
    let origin = Gated::new(&[&artifact], true);
    let receiver = node(origin.clone());

    let got = receiver.transfer.get("cell-a", &hash, &[peer(&addr)]).await;
    assert_eq!(got.unwrap().unwrap(), artifact);
    assert_eq!(origin.gets.load(Ordering::SeqCst), 1);
    let cached = Origin::get(&*receiver.cache, &hash).await.unwrap();
    assert_eq!(cached.unwrap(), artifact);
}

/// A port nothing listens on: a holder that is down.
const DOWN: &str = "127.0.0.1:1";

/// `holders` (node ID and address) as members owning the whole ring in that order.
fn placed(holders: &[(&str, &str)]) -> Placement {
    use bedrock_lib::placement::{Owner, State};
    use bedrock_lib::replication::pb::{Member, member};
    let members: BTreeMap<String, Member> = holders
        .iter()
        .map(|(node, address)| {
            let member = Member {
                node_id: (*node).into(),
                service: CDN.into(),
                address: (*address).into(),
                status: member::Status::Ready as i32,
                ..Member::default()
            };
            ((*node).to_owned(), member)
        })
        .collect();
    let owners = holders
        .iter()
        .map(|(node, _)| Owner {
            node: (*node).into(),
            state: State::Ready,
        })
        .collect();
    let directory: bedrock_lib::placement::Directory = [(0, owners)].into_iter().collect();
    Box::new(move || Ok((members.clone(), directory.clone())))
}

/// `reader`'s retrieval, with `holders` (node ID and address) owning the whole ring in that order.
fn retrieval(reader: &Node, holders: &[(&str, &str)]) -> Retrieval {
    retrieval_with(reader, holders, None)
}

/// As [`retrieval`], reading `l1` first.
fn retrieval_with(
    reader: &Node,
    holders: &[(&str, &str)],
    l1: Option<Arc<dyn CacheStorage>>,
) -> Retrieval {
    // Its own registry: the reader's already holds the protection metrics.
    let admin = Admin::new();
    Retrieval::new(
        reader.transfer.clone(),
        l1,
        placed(holders),
        "reader".into(),
        String::new(),
        "cell-a".into(),
        &fallback::Metrics::new(&admin),
        &protection::Metrics::new(&admin),
    )
}

/// #83 acceptance: in steady state a non-holder is served from an L2 holder's copy, S3 is not read, and the bytes are
/// cached for the next read.
#[tokio::test(flavor = "multi_thread")]
async fn steady_state_reads_come_from_an_l2_holder() {
    let artifact = artifact(MESSAGE + 3);
    let hash = Hash::of(&artifact);
    let holder_origin = Gated::new(&[&artifact], true);
    let holder = node(holder_origin.clone());
    holder
        .transfer
        .get("cell-a/warm", &hash, &[])
        .await
        .unwrap();
    let addr = serve(holder.transfer.clone()).await;
    let origin = Gated::new(&[], true);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", &addr), ("h2", DOWN)]);

    let got = retrieval.get_artifact("cell-a", &hash).await.unwrap();
    assert_eq!(got.unwrap(), artifact);
    assert_eq!(origin.gets.load(Ordering::SeqCst), 0);
    // The holder served its copy and read nothing from S3 for it.
    assert_eq!(holder_origin.gets.load(Ordering::SeqCst), 1);
    assert!(reader.cache.size(&hash).await.unwrap().is_some());
}

/// #94 acceptance: a popular artifact keeps being served from the reader's L1 after both L2 copies were evicted, so
/// it costs no further holder or S3 read; without L1 the same read goes back to S3 through the holder.
#[tokio::test(flavor = "multi_thread")]
async fn repeated_reads_are_served_from_l1_after_l2_evicts() {
    for with_l1 in [true, false] {
        let artifact = artifact(MESSAGE + 3);
        let hash = Hash::of(&artifact);
        let holder_origin = Gated::new(&[&artifact], true);
        let holder = node(holder_origin.clone());
        let addr = serve(holder.transfer.clone()).await;
        let origin = Gated::new(&[], true);
        let reader = node(origin.clone());
        let l1 = with_l1.then(|| Arc::new(crate::artifact_storage::L1::new(1 << 20)));
        let retrieval = retrieval_with(
            &reader,
            &[("h1", &addr)],
            l1.clone().map(|l1| l1 as Arc<dyn CacheStorage>),
        );

        let got = retrieval.get_artifact("cell-a", &hash).await.unwrap();
        assert_eq!(got.unwrap(), artifact);
        assert_eq!(holder_origin.gets.load(Ordering::SeqCst), 1);
        if let Some(l1) = &l1 {
            assert!(
                l1.size(&hash).await.unwrap().is_some(),
                "every answer fills L1"
            );
        }
        // B-44 evicts both L2 copies; L1 keeps its own.
        reader.transfer.artifacts.evict(&hash).await.unwrap();
        holder.transfer.artifacts.evict(&hash).await.unwrap();
        for _ in 0..3 {
            let got = retrieval.get_artifact("cell-a", &hash).await.unwrap();
            assert_eq!(got.unwrap(), artifact);
            reader.transfer.artifacts.evict(&hash).await.unwrap();
        }
        let s3_reads = holder_origin.gets.load(Ordering::SeqCst);
        if with_l1 {
            assert_eq!(s3_reads, 1, "L1 answered every repeat read");
        } else {
            assert!(s3_reads > 1, "without L1 the repeats read S3 again");
        }
        assert_eq!(origin.gets.load(Ordering::SeqCst), 0);
    }
}

/// #83 acceptance: with both L2 holders down, the artifact still comes from S3.
#[tokio::test(flavor = "multi_thread")]
async fn both_holders_down_falls_back_to_s3() {
    let artifact = artifact(17);
    let hash = Hash::of(&artifact);
    let origin = Gated::new(&[&artifact], true);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", DOWN), ("h2", DOWN)]);

    let got = retrieval.get_artifact("cell-a", &hash).await.unwrap();
    assert_eq!(got.unwrap(), artifact);
    assert_eq!(origin.gets.load(Ordering::SeqCst), 1);
}

/// #83 acceptance: the returned bytes always match the SHA-256. A holder sending damaged bytes is passed over.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_holder_copy_is_never_returned() {
    let artifact = artifact(MESSAGE + 1);
    let hash = Hash::of(&artifact);
    let addr = serve(Arc::new(Truncating(artifact.clone()))).await;
    let origin = Gated::new(&[&artifact], true);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", &addr)]);

    let got = retrieval.get_artifact("cell-a", &hash).await.unwrap();
    assert_eq!(got.unwrap(), artifact);
    assert_eq!(origin.gets.load(Ordering::SeqCst), 1);
}

/// A holder without a cold artifact reads it from S3 for the reader and keeps it; an artifact S3 lacks is not found.
#[tokio::test(flavor = "multi_thread")]
async fn a_cold_artifact_warms_its_holder_and_a_missing_one_is_not_found() {
    let artifact = artifact(9);
    let hash = Hash::of(&artifact);
    let holder = node(Gated::new(&[&artifact], true));
    let addr = serve(holder.transfer.clone()).await;
    let origin = Gated::new(&[], true);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", &addr)]);

    let got = retrieval.get_artifact("cell-a", &hash).await.unwrap();
    assert_eq!(got.unwrap(), artifact);
    assert_eq!(origin.gets.load(Ordering::SeqCst), 0);
    assert!(holder.cache.size(&hash).await.unwrap().is_some());

    let missing = Hash::of(b"missing");
    assert_eq!(
        retrieval.get_artifact("cell-a", &missing).await.unwrap(),
        None
    );
}

/// `me`'s readiness check (#93 / B-45), as node `"me"` among `holders`.
fn readiness(me: &Node, holders: &[(&str, &str)]) -> crate::retention::Readiness {
    crate::retention::Readiness {
        placement: placed(holders),
        me: "me".into(),
        cell: "cell-a".into(),
        artifacts: me.transfer.artifacts.clone(),
        transfer: me.transfer.clone(),
    }
}

/// #93 acceptance: a set is ready only when every owner of each artifact, at least two, holds it verified. A missing
/// copy, a damaged one (which the ask evicts), a single owner or an owner that is down each make it not ready.
#[tokio::test(flavor = "multi_thread")]
async fn a_set_is_ready_only_when_both_owners_hold_every_artifact_verified() {
    let (a, b) = (artifact(5), artifact(6));
    let set: BTreeSet<Hash> = [Hash::of(&a), Hash::of(&b)].into();
    let me = node(Gated::new(&[&a, &b], true));
    let peer = node(Gated::new(&[&a, &b], true));
    for hash in &set {
        me.transfer.get("warm", hash, &[]).await.unwrap();
    }
    peer.transfer.get("warm", &Hash::of(&a), &[]).await.unwrap();
    let addr = serve(peer.transfer.clone()).await;
    let both = readiness(&me, &[("me", DOWN), ("peer", &addr)]);
    assert!(!both.ready(&set).await.unwrap(), "the peer lacks b");

    peer.transfer.get("warm", &Hash::of(&b), &[]).await.unwrap();
    assert!(both.ready(&set).await.unwrap());

    peer.cache
        .0
        .lock()
        .unwrap()
        .insert(Hash::of(&b), Bytes::from_static(b"damaged"));
    assert!(
        !both.ready(&set).await.unwrap(),
        "a damaged copy is not held"
    );
    assert!(
        peer.cache.size(&Hash::of(&b)).await.unwrap().is_none(),
        "and is evicted"
    );

    let alone = readiness(&me, &[("me", DOWN)]);
    assert!(
        !alone.ready(&set).await.unwrap(),
        "one owner is not two holders"
    );
    let down = readiness(&me, &[("me", DOWN), ("peer", DOWN)]);
    assert!(
        !down.ready(&set).await.unwrap(),
        "an owner that is down holds nothing"
    );
    assert!(
        down.ready(&BTreeSet::new()).await.unwrap(),
        "an empty set is ready"
    );
}

/// A held-only ask answers `NotFound` only for a miss; a cache that cannot answer is `Unavailable` (#91 / B-43), so a
/// repair does not take it for a holder without the artifact.
#[tokio::test]
async fn a_held_only_miss_is_not_found_and_a_failed_cache_unavailable() {
    use crate::artifact_storage::{Body, DATASET, LAYER};

    #[derive(Clone, Copy, Debug)]
    enum Read {
        Miss,
        CacheError,
        BodyError,
        Quarantined,
    }

    #[async_trait]
    impl CacheStorage for Read {
        async fn get(&self, _: &Hash) -> StorageResult<Option<Body>> {
            match self {
                Self::Miss => Ok(None),
                Self::CacheError => Err(unavailable("cache read failed".into())),
                Self::BodyError => Ok(Some(Box::pin(tokio_stream::once(Err(unavailable(
                    "body read failed".into(),
                )))))),
                Self::Quarantined => panic!("a quarantined cache must not be read"),
            }
        }
        async fn put(&self, _: &Hash, _: Body) -> StorageResult<()> {
            unreachable!()
        }
        async fn size(&self, _: &Hash) -> StorageResult<Option<u64>> {
            Ok(None)
        }
        async fn delete(&self, _: &Hash) -> StorageResult<()> {
            Ok(())
        }
        fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
            unreachable!()
        }
        fn usage(&self) -> StorageResult<u64> {
            unreachable!()
        }
    }

    let hash = Hash::of(b"artifact");
    for read in [
        Read::Miss,
        Read::CacheError,
        Read::BodyError,
        Read::Quarantined,
    ] {
        let admin = Admin::new();
        let health = StorageHealth::new(&admin);
        if matches!(read, Read::Quarantined) {
            health.report(
                DATASET,
                LAYER,
                &StorageError::Corruption(bedrock_lib::cdn::error_context(
                    "cache", &hash, "damaged",
                )),
            );
        }
        let origin = Gated::new(&[], true);
        let artifacts = Arc::new(Artifacts::new(origin.clone(), Arc::new(read), health));
        let transfer = Transfer::new(
            artifacts,
            Arc::new(Peers::new(&admin)),
            &protection::Metrics::new(&admin),
            &Metrics::new(&admin),
        );
        let request = Request::new(pb::FetchRequest {
            hash: Bytes::copy_from_slice(&hash.0),
            held_only: true,
            ..Default::default()
        });
        let code = transfer.fetch(request).await.err().unwrap().code();
        let expected = if matches!(read, Read::Miss) {
            Code::NotFound
        } else {
            Code::Unavailable
        };
        assert_eq!(code, expected, "{read:?}");
        assert_eq!(
            origin.gets.load(Ordering::SeqCst),
            0,
            "held-only never reads S3"
        );
    }
}

/// S3 with manifests, as artifacts are stored since #96 / B-49. It counts whole reads and the bytes ranged reads return,
/// and refuses whole reads over the budget, as S3 does. With `bytes` off it has only the manifests.
struct Ranged {
    memory: Memory,
    bytes: bool,
    wholes: AtomicUsize,
    ranged: AtomicU64,
}

impl Ranged {
    fn new(artifacts: &[&Bytes], bytes: bool) -> Arc<Self> {
        Arc::new(Ranged {
            memory: Memory::with(artifacts),
            bytes,
            wholes: AtomicUsize::new(0),
            ranged: AtomicU64::new(0),
        })
    }
}

#[async_trait]
impl Origin for Ranged {
    async fn put(&self, _: &Hash, _: u64, _: bedrock_lib::cdn::Body) -> StorageResult<()> {
        unreachable!()
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        self.wholes.fetch_add(1, Ordering::SeqCst);
        match self.bytes {
            true => Origin::get(&self.memory, hash).await,
            false => Ok(None),
        }
    }
    async fn get_range(
        &self,
        hash: &Hash,
        range: std::ops::Range<u64>,
    ) -> StorageResult<Option<Body>> {
        if !self.bytes {
            return Ok(None);
        }
        let Some(body) = Origin::get_range(&self.memory, hash, range).await? else {
            return Ok(None);
        };
        let bytes = crate::artifact_storage::collect(body).await?;
        self.ranged.fetch_add(bytes.len() as u64, Ordering::SeqCst);
        Ok(Some(crate::artifact_storage::body(bytes)))
    }
    async fn manifest(&self, hash: &Hash) -> StorageResult<Option<Manifest>> {
        Origin::manifest(&self.memory, hash).await
    }
}

/// A holder that serves any range asked of it with its first byte flipped.
struct Flipping(Bytes);

#[tonic::async_trait]
impl ArtifactTransfer for Flipping {
    type FetchStream = Chunks;

    async fn fetch(&self, request: Request<pb::FetchRequest>) -> Result<Response<Chunks>, Status> {
        let ask = request.get_ref();
        let span = span(ask.offset, ask.length, self.0.len() as u64)?;
        let mut data = self
            .0
            .slice(span.start as usize..span.end as usize)
            .to_vec();
        data[0] ^= 1;
        let chunk = pb::Chunk {
            data: data.into(),
            offset: span.start,
        };
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(chunk)]))))
    }

    async fn held(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Hashes>, Status> {
        Err(Status::unimplemented("held"))
    }

    async fn used(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Ages>, Status> {
        Err(Status::unimplemented("used"))
    }

    async fn manifest(
        &self,
        _: Request<pb::ManifestRequest>,
    ) -> Result<Response<pb::ManifestReply>, Status> {
        Err(Status::unimplemented("manifest"))
    }
}

/// `length` bytes of the artifact from `offset` through `retrieval` (both `0` for the whole), checking that no message
/// is over a chunk.
async fn retrieve(
    retrieval: &Retrieval,
    hash: &Hash,
    offset: u64,
    length: u64,
) -> Result<Bytes, Status> {
    use pb::retrieval_server::Retrieval as _;
    let request = Request::new(pb::RetrieveRequest {
        hash: Bytes::copy_from_slice(&hash.0),
        offset,
        length,
    });
    let mut stream = retrieval.retrieve(request).await?.into_inner();
    let mut body = BytesMut::new();
    while let Some(message) = stream.next().await {
        let data = message?.data;
        assert!(
            data.len() as u64 <= CHUNK,
            "{} bytes in one message",
            data.len()
        );
        body.extend_from_slice(&data);
    }
    Ok(body.freeze())
}

/// #96 acceptance: a cold range reads from S3 only the chunks it covers, never the whole artifact, for an artifact over
/// the budget and one within it; a range past the end is `OUT_OF_RANGE`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cold_range_reads_only_the_chunks_it_covers() {
    for size in [3 * CHUNK + 5, BUDGET + 3 * CHUNK + 5] {
        let artifact = artifact(size as usize);
        let hash = Hash::of(&artifact);
        let origin = Ranged::new(&[&artifact], true);
        let reader = node(origin.clone());
        let retrieval = retrieval(&reader, &[("h1", DOWN), ("h2", DOWN)]);

        // Ten bytes either side of the boundary between chunks 1 and 2.
        let got = retrieve(&retrieval, &hash, 2 * CHUNK - 10, 20)
            .await
            .unwrap();
        assert_eq!(
            got,
            artifact.slice((2 * CHUNK - 10) as usize..(2 * CHUNK + 10) as usize)
        );
        assert_eq!(origin.wholes.load(Ordering::SeqCst), 0);
        assert_eq!(origin.ranged.load(Ordering::SeqCst), 2 * CHUNK);
        assert!(
            reader.cache.size(&hash).await.unwrap().is_none(),
            "a range caches nothing"
        );

        // To the end, cut short there.
        let got = retrieve(&retrieval, &hash, size - 3, 100).await.unwrap();
        assert_eq!(got, artifact.slice(size as usize - 3..));
        let past = retrieve(&retrieval, &hash, size, 1).await.unwrap_err();
        assert_eq!(past.code(), Code::OutOfRange);
    }
}

/// #94 with #92 and #96: once L2 evicted an artifact, as after its release, L1 still serves it and its ranges, asking
/// neither holders nor S3, which may no longer have it, and refills neither; an artifact over the budget never enters L1, even one with room for it.
#[tokio::test(flavor = "multi_thread")]
async fn l1_serves_ranges_and_never_holds_large_artifacts() {
    let small = artifact((CHUNK + 5) as usize);
    let large = artifact((BUDGET + 7) as usize);
    let hash = Hash::of(&small);
    let origin = Ranged::new(&[&small, &large], true);
    let reader = node(origin.clone());
    let l1 = Arc::new(crate::artifact_storage::L1::new(4 * BUDGET));
    let retrieval = retrieval_with(&reader, &[("h1", DOWN)], Some(l1.clone()));

    assert_eq!(retrieve(&retrieval, &hash, 0, 0).await.unwrap(), small);
    reader.transfer.artifacts.evict(&hash).await.unwrap();
    let got = retrieve(&retrieval, &hash, CHUNK - 10, 12).await.unwrap();
    assert_eq!(got, small.slice(CHUNK as usize - 10..CHUNK as usize + 2));
    let past = retrieve(&retrieval, &hash, CHUNK + 5, 1).await.unwrap_err();
    assert_eq!(past.code(), Code::OutOfRange);
    assert_eq!(retrieve(&retrieval, &hash, 0, 0).await.unwrap(), small);
    assert!(reader.cache.size(&hash).await.unwrap().is_none());
    assert_eq!(origin.wholes.load(Ordering::SeqCst), 1, "the first read");
    assert_eq!(origin.ranged.load(Ordering::SeqCst), 0);

    let got = retrieve(&retrieval, &Hash::of(&large), 0, 0).await;
    assert_eq!(got.unwrap(), large);
    assert_eq!(l1.inventory().unwrap(), vec![(hash, CHUNK + 5)]);
}

/// #96 acceptance: an artifact over the budget is served whole as a stream of checked chunks, never read whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_artifact_streams_whole_in_chunks() {
    let artifact = artifact((BUDGET + CHUNK + 7) as usize);
    let hash = Hash::of(&artifact);
    let origin = Ranged::new(&[&artifact], true);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", DOWN)]);

    assert_eq!(retrieve(&retrieval, &hash, 0, 0).await.unwrap(), artifact);
    assert_eq!(origin.ranged.load(Ordering::SeqCst), artifact.len() as u64);
    // Tried whole once and refused; then known to be large.
    assert_eq!(origin.wholes.load(Ordering::SeqCst), 1);
    assert_eq!(retrieve(&retrieval, &hash, 0, 0).await.unwrap(), artifact);
    assert_eq!(origin.wholes.load(Ordering::SeqCst), 1);
}

/// A holder's damaged chunk is rejected and S3 serves the range instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_holder_chunk_is_rejected() {
    let artifact = artifact((2 * CHUNK) as usize);
    let hash = Hash::of(&artifact);
    let addr = serve(Arc::new(Flipping(artifact.clone()))).await;
    let origin = Ranged::new(&[&artifact], true);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", &addr)]);

    let got = retrieve(&retrieval, &hash, CHUNK + 1, 5).await.unwrap();
    assert_eq!(
        got,
        artifact.slice((CHUNK + 1) as usize..(CHUNK + 6) as usize)
    );
    assert_eq!(origin.ranged.load(Ordering::SeqCst), CHUNK);
}

/// #96 acceptance: a holder fills an artifact over the budget chunk by chunk, checking its whole SHA-256, and then
/// serves a reader's range from its copy, so the reader reads only the manifest from S3.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_artifact_is_filled_in_chunks_and_served_by_its_holder() {
    let artifact = artifact((BUDGET + 2 * CHUNK + 1) as usize);
    let hash = Hash::of(&artifact);
    let holder = node(Ranged::new(&[&artifact], true));
    let manifest = holder
        .transfer
        .artifacts
        .manifest(&hash, false)
        .await
        .unwrap()
        .unwrap();
    holder
        .transfer
        .fill_chunked("cell-a/warm", manifest, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        holder.cache.size(&hash).await.unwrap(),
        Some(artifact.len() as u64)
    );
    let held = holder
        .transfer
        .artifacts
        .held_verified([&hash])
        .await
        .unwrap();
    assert!(
        held.contains(&hash),
        "checked as it streams, never held whole"
    );

    let addr = serve(holder.transfer.clone()).await;
    let origin = Ranged::new(&[&artifact], false);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", &addr)]);
    let got = retrieve(&retrieval, &hash, 5 * CHUNK, CHUNK).await.unwrap();
    assert_eq!(
        got,
        artifact.slice((5 * CHUNK) as usize..(6 * CHUNK) as usize)
    );
    assert_eq!(origin.ranged.load(Ordering::SeqCst), 0);

    // A peer asking for it whole is told to ask for ranges, which opens no breaker.
    let whole = holder
        .transfer
        .held(&peer(&addr), &hash, false)
        .await
        .unwrap_err();
    assert_eq!(whole.code(), Code::FailedPrecondition);
}

/// A fill whose chunks match a manifest but whose whole does not match the artifact's SHA-256 caches nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunked_fill_that_fails_the_whole_hash_caches_nothing() {
    let (real, forged) = (
        artifact(3 * CHUNK as usize),
        Bytes::from(vec![9u8; 3 * CHUNK as usize]),
    );
    let manifest = Manifest {
        sha256: Hash::of(&real),
        ..Manifest::of(&forged)
    };
    // S3 serves the forged bytes under the real artifact's name.
    let memory = Memory::default();
    memory.0.lock().unwrap().insert(Hash::of(&real), forged);
    let origin = Arc::new(Ranged {
        memory,
        bytes: true,
        wholes: AtomicUsize::new(0),
        ranged: AtomicU64::new(0),
    });
    let node = node(origin);
    let got = node
        .transfer
        .fill_chunked("cell-a/warm", Arc::new(manifest), &[])
        .await;
    assert!(matches!(got, Err(StorageError::Corruption(_))), "{got:?}");
    assert!(node.cache.size(&Hash::of(&real)).await.unwrap().is_none());
}

/// An artifact S3 lost though its manifest names it is not found in chunks, so callers do not retry it as an outage,
/// and a fill of it reports it absent.
#[tokio::test(flavor = "multi_thread")]
async fn an_artifact_missing_from_s3_is_not_found_in_chunks() {
    let artifact = artifact((BUDGET + CHUNK) as usize);
    let hash = Hash::of(&artifact);
    let reader = node(Ranged::new(&[&artifact], false));
    let retrieval = retrieval(&reader, &[("h1", DOWN)]);
    let got = retrieve(&retrieval, &hash, CHUNK, 10).await.unwrap_err();
    assert_eq!(got.code(), Code::NotFound, "{got}");

    let artifacts = &reader.transfer.artifacts;
    let manifest = artifacts.manifest(&hash, false).await.unwrap().unwrap();
    let filled = reader.transfer.fill_chunked("cell-a/warm", manifest, &[]);
    assert_eq!(filled.await.unwrap(), None);
}

/// A reader that drops a large artifact's stream stops its S3 reads, rather than leaving them running.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_stream_stops_reading_s3() {
    use pb::retrieval_server::Retrieval as _;
    let artifact = artifact((BUDGET + 4 * CHUNK) as usize);
    let hash = Hash::of(&artifact);
    let origin = Ranged::new(&[&artifact], true);
    let reader = node(origin.clone());
    let retrieval = retrieval(&reader, &[("h1", DOWN)]);
    let request = Request::new(pb::RetrieveRequest {
        hash: Bytes::copy_from_slice(&hash.0),
        ..Default::default()
    });
    let mut stream = retrieval.retrieve(request).await.unwrap().into_inner();
    stream.next().await.unwrap().unwrap();
    drop(stream);
    sleep(Duration::from_millis(100)).await;
    let read = origin.ranged.load(Ordering::SeqCst);
    sleep(Duration::from_millis(200)).await;
    assert_eq!(origin.ranged.load(Ordering::SeqCst), read, "S3 reads go on");
    assert!(read <= BUDGET, "{read} bytes read for one chunk");
}

/// An S3 that cannot be read.
struct Down;

#[async_trait]
impl Origin for Down {
    async fn put(&self, _: &Hash, _: u64, _: bedrock_lib::cdn::Body) -> StorageResult<()> {
        unreachable!()
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        let context = bedrock_lib::cdn::error_context("origin", hash, "S3 down");
        Err(StorageError::Unavailable(context))
    }
    async fn manifest(&self, hash: &Hash) -> StorageResult<Option<Manifest>> {
        self.get(hash).await.map(|_| None)
    }
}

/// #96: with S3 down, a large artifact's manifest comes from its holder, so a range is served and a repair fills it
/// from the holder alone.
#[tokio::test(flavor = "multi_thread")]
async fn with_s3_down_a_holders_manifest_serves_ranges_and_repairs() {
    let artifact = artifact((BUDGET + 2 * CHUNK + 1) as usize);
    let hash = Hash::of(&artifact);
    let holder = node(Ranged::new(&[&artifact], true));
    let manifest = holder.transfer.artifacts.manifest(&hash, false);
    let manifest = manifest.await.unwrap().unwrap();
    holder
        .transfer
        .fill_chunked("cell-a/warm", manifest, &[])
        .await
        .unwrap()
        .unwrap();
    let addr = serve(holder.transfer.clone()).await;

    let reader = node(Arc::new(Down));
    let retrieval = retrieval(&reader, &[("h1", &addr)]);
    let got = retrieve(&retrieval, &hash, 5 * CHUNK, CHUNK + 3)
        .await
        .unwrap();
    assert_eq!(
        got,
        artifact.slice((5 * CHUNK) as usize..(6 * CHUNK + 3) as usize)
    );

    let holders = [peer(&addr)];
    let manifest = reader
        .transfer
        .manifest(&hash, &holders)
        .await
        .unwrap()
        .unwrap();
    let filled = reader
        .transfer
        .fill_chunked("cell-a/warm", manifest, &holders);
    assert_eq!(filled.await.unwrap(), Some(()));
    let held = reader
        .transfer
        .artifacts
        .held_verified([&hash])
        .await
        .unwrap();
    assert!(held.contains(&hash));

    // With no holder to ask, S3's outage stands.
    let other = Hash::of(b"other");
    let got = reader.transfer.manifest(&other, &holders).await;
    assert!(matches!(got, Err(StorageError::Unavailable(_))), "{got:?}");
}

/// A holder whose manifest and bytes are forged under a real artifact's name: they agree chunk by chunk, but the fill
/// fails the whole SHA-256, caches nothing, and its manifest is not passed on as this node's own. A whole read ends in
/// `DATA_LOSS`.
struct Forging(Hash, Bytes);

#[tonic::async_trait]
impl ArtifactTransfer for Forging {
    type FetchStream = Chunks;

    async fn fetch(&self, request: Request<pb::FetchRequest>) -> Result<Response<Chunks>, Status> {
        let ask = request.get_ref();
        let span = span(ask.offset, ask.length, self.1.len() as u64)?;
        let chunks: Vec<_> = (span.start..span.end)
            .step_by(CHUNK as usize)
            .map(|at| {
                let end = span.end.min(at + CHUNK);
                let data = self.1.slice(at as usize..end as usize);
                Ok(pb::Chunk { data, offset: at })
            })
            .collect();
        Ok(Response::new(Box::pin(tokio_stream::iter(chunks))))
    }

    async fn held(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Hashes>, Status> {
        Err(Status::unimplemented("held"))
    }

    async fn used(&self, _: Request<pb::Hashes>) -> Result<Response<pb::Ages>, Status> {
        Err(Status::unimplemented("used"))
    }

    async fn manifest(
        &self,
        _: Request<pb::ManifestRequest>,
    ) -> Result<Response<pb::ManifestReply>, Status> {
        let manifest = Manifest {
            sha256: self.0,
            ..Manifest::of(&self.1)
        };
        Ok(Response::new(pb::ManifestReply {
            manifest: manifest.encode().into(),
        }))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forged_holder_manifest_fills_nothing_and_is_not_remembered() {
    let real = artifact((BUDGET + CHUNK) as usize);
    let hash = Hash::of(&real);
    let forged = Bytes::from(vec![9u8; real.len()]);
    let addr = serve(Arc::new(Forging(hash, forged))).await;
    let reader = node(Arc::new(Down));
    let holders = [peer(&addr)];
    let manifest = reader
        .transfer
        .manifest(&hash, &holders)
        .await
        .unwrap()
        .unwrap();
    let filled = reader
        .transfer
        .fill_chunked("cell-a/warm", manifest, &holders)
        .await;
    assert!(
        matches!(filled, Err(StorageError::Corruption(_))),
        "{filled:?}"
    );
    assert!(reader.cache.size(&hash).await.unwrap().is_none());
    let artifacts = &reader.transfer.artifacts;
    assert!(artifacts.manifest(&hash, true).await.unwrap().is_none());

    let retrieval = retrieval(&reader, &[("h1", &addr)]);
    for length in [0, real.len() as u64] {
        let got = retrieve(&retrieval, &hash, 0, length).await.unwrap_err();
        assert_eq!(got.code(), Code::DataLoss, "{got}");
    }
}
