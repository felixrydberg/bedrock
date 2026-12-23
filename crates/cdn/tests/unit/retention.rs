use super::*;
use bedrock_lib::cdn::{PathRow, path_key, ref_key};
use bedrock_lib::placement::hash_of;
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::storage::{WriteBatch, l2_key};

async fn advance(duration: Duration) {
    #[cfg(not(madsim))]
    tokio::time::advance(duration).await;
    #[cfg(madsim)]
    tokio::time::advance(duration);
}

/// Stores `key` where a range holder applies it: the hash-first layout at its placement hash.
fn apply(engine: &MemoryEngine, namespace: &str, key: &[u8], value: Option<&[u8]>) {
    let physical = l2_key(hash_of("cdn", namespace, key), namespace, key);
    let mut batch = WriteBatch::default();
    match value {
        Some(value) => batch.put(physical, value.to_vec()),
        None => batch.delete(physical),
    };
    engine.write(batch).unwrap();
}

fn sha(first: u64, last: u8) -> Hash {
    let mut sha = [last; 32];
    sha[..8].copy_from_slice(&first.to_be_bytes());
    Hash(sha)
}

#[test]
fn a_shared_artifact_stays_retained_until_its_last_ref_key_is_deleted() {
    let engine = MemoryEngine::new("cdn");
    let shared = sha(7, 1);
    for deployment in ["d1", "d2"] {
        apply(
            &engine,
            "deployments",
            &ref_key(&shared, deployment).unwrap(),
            Some(b"".as_slice()),
        );
    }
    assert!(retained(&engine, &shared).unwrap());
    apply(
        &engine,
        "deployments",
        &ref_key(&shared, "d1").unwrap(),
        None,
    );
    assert!(retained(&engine, &shared).unwrap(), "d2 still refers to it");
    apply(
        &engine,
        "deployments",
        &ref_key(&shared, "d2").unwrap(),
        None,
    );
    assert!(!retained(&engine, &shared).unwrap());
}

#[test]
fn any_namespace_retains_and_neighbours_at_the_same_position_do_not() {
    let engine = MemoryEngine::new("cdn");
    // The last position in the hash space: the scan's end wraps to 2⁶⁴.
    let artifact = sha(u64::MAX, 1);
    let neighbour = sha(u64::MAX, 2);
    apply(
        &engine,
        "other",
        &ref_key(&artifact, "d1").unwrap(),
        Some(b"".as_slice()),
    );
    assert!(retained(&engine, &artifact).unwrap());
    assert!(
        !retained(&engine, &neighbour).unwrap(),
        "same 8 bytes, another artifact"
    );
    // A path row naming an artifact keeps nothing; only ref keys do.
    let row = PathRow {
        sha256: neighbour,
        content_type: String::new(),
        size: 0,
    };
    apply(
        &engine,
        "deployments",
        &path_key("d1", "/").unwrap(),
        Some(&row.encode().unwrap()),
    );
    assert!(!retained(&engine, &neighbour).unwrap());
    assert!(!retained(&engine, &sha(0, 1)).unwrap());
}

#[test]
fn holders_name_only_the_owners_ahead_of_them_so_no_two_name_each_other() {
    use bedrock_lib::placement::{Owner, State};
    use bedrock_lib::replication::pb::Member;

    let artifact = sha(5, 1);
    let owner = |node: &str, state| Owner {
        node: node.into(),
        state,
    };
    // A handoff in progress: two ready owners and a populating one.
    let directory = Directory::from([
        (0, vec![owner("x", State::Ready)]),
        (
            4,
            vec![
                owner("a", State::Ready),
                owner("b", State::Ready),
                owner("c", State::Populating),
            ],
        ),
    ]);
    let members: BTreeMap<String, Member> = ["a", "b", "c", "x"]
        .map(|node| {
            let member = Member {
                node_id: node.into(),
                address: format!("{node}:1"),
                ..Member::default()
            };
            (node.to_owned(), member)
        })
        .into();
    let of = |me| {
        sources(&directory, &members, me, &artifact).map(|peers| {
            peers
                .into_iter()
                .map(|peer| peer.address)
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(of("a"), Some(vec![]), "the first owner reads S3");
    assert_eq!(of("b"), Some(vec!["a:1".to_owned()]));
    assert_eq!(of("c"), Some(vec!["a:1".to_owned(), "b:1".to_owned()]));
    assert_eq!(of("x"), None, "not an owner of this range: no prewarming");
    // An owner the view no longer lists is skipped.
    let mut gone = members.clone();
    gone.remove("a");
    assert_eq!(sources(&directory, &gone, "b", &artifact), Some(vec![]));
}

#[test]
fn ref_keys_parse_back_to_their_artifact() {
    let artifact = sha(9, 3);
    assert_eq!(ref_hash(&ref_key(&artifact, "d1").unwrap()), Some(artifact));
    assert_eq!(ref_hash(&path_key("d1", "/a").unwrap()), None);
    assert_eq!(ref_hash(format!("ref/{artifact}").as_bytes()), None);
    assert_eq!(ref_hash(b"ref/zz"), None);
}

/// A repair asks the other owners that hold their copy first, whatever their order (#91 / B-43), never itself or a
/// populating owner.
#[test]
fn repairs_ask_the_other_holding_owners_first() {
    use bedrock_lib::placement::{Owner, State};
    use bedrock_lib::replication::pb::Member;

    let artifact = sha(5, 1);
    let owner = |node: &str, state| Owner {
        node: node.into(),
        state,
    };
    let directory = Directory::from([(
        0,
        vec![
            owner("a", State::Populating),
            owner("b", State::Leaving),
            owner("c", State::Ready),
            owner("d", State::Ready),
        ],
    )]);
    let members: BTreeMap<String, Member> = ["a", "b", "c"]
        .map(|node| {
            let member = Member {
                node_id: node.into(),
                ..Member::default()
            };
            (node.to_owned(), member)
        })
        .into();
    let of = |me| {
        holders(&directory, &members, me, &artifact)
            .0
            .into_iter()
            .map(|m| m.node_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(of("a"), ["b", "c"], "d is not a member");
    assert_eq!(of("c"), ["b"]);
    // d holds a copy no one can ask, so S3's absence proves nothing about it.
    assert!(holders(&directory, &members, "a", &artifact).1);
    assert!(!holders(&directory, &members, "d", &artifact).1);
}

/// Withdrawing absence evidence must revoke readiness before a failed, overloaded or cancelled repair (#91 / B-43).
#[tokio::test]
async fn repair_reports_dropped_absence_before_fetching() {
    use crate::artifact_storage::{Memory, Origin};
    use crate::artifact_transfer::Metrics;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::{protection, storage::StorageHealth};
    use bedrock_lib::transport::Peers;
    use std::task::Poll;

    #[derive(Clone, Copy, Debug)]
    enum Fetch {
        Failed,
        Busy,
        Pending,
    }

    #[async_trait::async_trait]
    impl Origin for Fetch {
        async fn put(&self, _: &Hash, _: u64, _: bedrock_lib::cdn::Body) -> StorageResult<()> {
            unreachable!()
        }
        async fn get(&self, hash: &Hash) -> StorageResult<Option<bytes::Bytes>> {
            let context = bedrock_lib::cdn::error_context("origin", hash, "fetch failed");
            match self {
                Self::Failed => Err(StorageError::IoError(context)),
                Self::Busy => Err(StorageError::Overloaded(context)),
                Self::Pending => std::future::pending().await,
            }
        }
    }

    for fetch in [Fetch::Failed, Fetch::Busy, Fetch::Pending] {
        let admin = Admin::new();
        let engine = Arc::new(MemoryEngine::new("cdn"));
        let hash = Hash::of(b"artifact");
        let key = ref_key(&hash, "d1").unwrap();
        apply(&engine, "deployments", &key, Some(b""));
        let refs = BTreeSet::from([l2_key(
            hash_of("cdn", "deployments", &key),
            "deployments",
            &key,
        )]);
        let absent = Absent::default();
        absent.lock().unwrap().insert(hash, refs.clone());
        let artifacts = Arc::new(Artifacts::new(
            Arc::new(fetch),
            Arc::new(Memory::default()),
            StorageHealth::new(&admin),
        ));
        let holding = Holding {
            engine: engine.clone(),
            artifacts: artifacts.clone(),
            absent: absent.clone(),
            idle: Absent::default(),
        };
        let spans = [Span { start: 0, end: 0 }];
        assert_eq!(holding.held("cdn", &spans, &[1]), [(spans[0], 1)]);
        let reports = Arc::new(Mutex::new(Vec::new()));
        let reported = reports.clone();
        let prewarm = Prewarm::new(
            engine,
            Box::new(|| unreachable!()),
            "a".into(),
            "cell/warm".into(),
            artifacts.clone(),
            Arc::new(Transfer::new(
                artifacts,
                Arc::new(Peers::new(&admin)),
                &protection::Metrics::new(&admin),
                &Metrics::new(&admin),
            )),
            Gauge::default(),
            absent,
            Absent::default(),
            Duration::from_secs(3600),
            0,
            Box::new(move || {
                reported
                    .lock()
                    .unwrap()
                    .push(holding.held("cdn", &spans, &[1]));
            }),
        );
        let sources = Sources {
            holders: vec![],
            unresolved: false,
            ahead: vec![],
            refs,
        };
        // Poll once, including a fetch that never completes, then drop it to cancel the repair.
        let mut repair = Box::pin(prewarm.fetch(&hash, &sources));
        let result = std::future::poll_fn(|cx| Poll::Ready(repair.as_mut().poll(cx))).await;
        match fetch {
            Fetch::Failed => assert!(matches!(result, Poll::Ready(Err(Error::Failed(_))))),
            Fetch::Busy => assert!(matches!(result, Poll::Ready(Err(Error::Busy(_))))),
            Fetch::Pending => assert!(result.is_pending()),
        }
        drop(repair);
        assert_eq!(
            *reports.lock().unwrap(),
            [vec![]],
            "{fetch:?}: not ready was reported"
        );
    }
}

/// A range is reported held once every artifact its ref keys retain is cached or proven absent from S3 (#91 / B-43);
/// artifacts of other ranges do not count.
#[tokio::test]
async fn a_range_is_held_once_its_retained_artifacts_are_cached_or_absent() {
    use crate::artifact_storage::Memory;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::storage::StorageHealth;
    use bedrock_lib::relays::client::Holdings;
    use bedrock_lib::replication::pb::Span;

    let engine = Arc::new(MemoryEngine::new("cdn"));
    let bytes = bytes::Bytes::from_static(b"artifact");
    let cached = Hash::of(&bytes);
    let missing = sha(u64::MAX, 2);
    for artifact in [cached, missing] {
        apply(
            &engine,
            "deployments",
            &ref_key(&artifact, "d1").unwrap(),
            Some(b"".as_slice()),
        );
    }
    let artifacts = Arc::new(Artifacts::new(
        Arc::new(Memory::default()),
        Arc::new(Memory::default()),
        StorageHealth::new(&Admin::new()),
    ));
    let holding = Holding {
        engine: engine.clone(),
        artifacts: artifacts.clone(),
        absent: Absent::default(),
        idle: Absent::default(),
    };
    let at = placement::content(&cached.0);
    let (own, high) = (
        Span {
            start: at,
            end: at + 1,
        },
        Span {
            start: u64::MAX,
            end: 0,
        },
    );
    let held = |spans: &[Span]| {
        holding
            .settle("cdn", spans, &[7, 8], &[])
            .unwrap()
            .into_iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(held(&[own, high]), [], "neither is cached");
    artifacts.fill(&cached, bytes).await;
    assert_eq!(held(&[own, high]), [(own, 7)], "generations pass through");
    // S3's absence counts only against the ref keys it was checked for (#91 / B-43).
    let physical = |deployment| {
        let key = ref_key(&missing, deployment).unwrap();
        l2_key(hash_of("cdn", "deployments", &key), "deployments", &key)
    };
    holding
        .absent
        .lock()
        .unwrap()
        .insert(missing, BTreeSet::from([physical("d1")]));
    assert_eq!(held(&[own, high]), [(own, 7), (high, 8)]);
    apply(
        &engine,
        "deployments",
        &ref_key(&missing, "d2").unwrap(),
        Some(b"".as_slice()),
    );
    assert_eq!(
        held(&[own, high]),
        [(own, 7)],
        "a new ref key, as a publish writes after its upload, makes the evidence stale"
    );
    holding
        .absent
        .lock()
        .unwrap()
        .insert(missing, BTreeSet::from([physical("d1"), physical("d2")]));
    assert_eq!(held(&[own, high]), [(own, 7), (high, 8)]);
    // An idle artifact holds its range back no more than an absent one, for the same ref keys (#92 / B-44).
    let evidence = std::mem::take(&mut *holding.absent.lock().unwrap());
    assert_eq!(held(&[own, high]), [(own, 7)]);
    *holding.idle.lock().unwrap() = evidence;
    assert_eq!(
        held(&[own, high]),
        [(own, 7), (high, 8)],
        "idle counts as held"
    );
    assert_eq!(
        holding.held("cdn", &[Span { start: 1, end: 2 }], &[]),
        [(Span { start: 1, end: 2 }, 0)],
        "a range retaining nothing is held"
    );
}

/// #92 / B-44: what is cached and not desired is evicted, after every fetch; under storage pressure the least recently
/// used in-use artifacts go first, those without a recorded use before any, down to the low water mark.
#[tokio::test]
async fn eviction_takes_the_undesired_and_under_pressure_the_least_recently_used() {
    use crate::artifact_storage::Memory;
    use crate::artifact_transfer::Metrics;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::{protection, storage::StorageHealth};
    use bedrock_lib::transport::Peers;

    let admin = Admin::new();
    let cache = Arc::new(Memory::default());
    let artifacts = Arc::new(Artifacts::new(
        Arc::new(Memory::default()),
        cache.clone(),
        StorageHealth::new(&admin),
    ));
    let transfer = Arc::new(Transfer::new(
        artifacts.clone(),
        Arc::new(Peers::new(&admin)),
        &protection::Metrics::new(&admin),
        &Metrics::new(&admin),
    ));
    let hashes: Vec<Hash> = (0..4u8)
        .map(|i| {
            let bytes = bytes::Bytes::from(vec![i; 100]);
            let hash = Hash::of(&bytes);
            cache.0.lock().unwrap().insert(hash, bytes);
            hash
        })
        .collect();
    // The first has no recorded use; the rest were used 30, 20 and 10 s ago.
    for (hash, ago) in hashes[1..].iter().zip([30, 20, 10]) {
        transfer.usage.used_ago(hash, Duration::from_secs(ago));
    }
    let prewarm = |capacity| Prewarm {
        engine: Arc::new(MemoryEngine::new("cdn")),
        placement: Box::new(|| unreachable!()),
        me: "a".into(),
        lane: "cell/warm".into(),
        artifacts: artifacts.clone(),
        transfer: transfer.clone(),
        replicas: Gauge::default(),
        absent: Absent::default(),
        idle: Absent::default(),
        window: Duration::from_secs(3600),
        capacity,
        report: Box::new(|| ()),
        state: Default::default(),
        desired: Default::default(),
    };
    let all = || hashes.iter().copied();
    assert_eq!(
        prewarm(0).pressed(all()),
        BTreeSet::new(),
        "no capacity, no pressure"
    );
    assert_eq!(
        prewarm(445).pressed(all()),
        BTreeSet::new(),
        "under the high water mark"
    );
    assert_eq!(prewarm(400).pressed(all()), BTreeSet::from([hashes[0]]));
    assert_eq!(
        prewarm(300).pressed(all()),
        BTreeSet::from([hashes[0], hashes[1]])
    );
    let plan = prewarm(0);
    assert!(matches!(
        plan.plan(&hashes[0], None, Some(&())),
        Some((1, Action::Evict))
    ));
    assert!(plan.plan(&hashes[0], None, None).is_none());
}

/// #94 / B-46 acceptance: under storage pressure a frequently read artifact outlives a later scan of artifacts read once,
/// which least-recently-used eviction would have kept instead; an unread artifact goes first.
#[tokio::test(start_paused = true)]
async fn pressure_evicts_the_least_popular_first() {
    use crate::artifact_storage::Memory;
    use crate::artifact_transfer::Metrics;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::{protection, storage::StorageHealth};
    use bedrock_lib::transport::Peers;

    let admin = Admin::new();
    let cache = Arc::new(Memory::default());
    let artifacts = Arc::new(Artifacts::new(
        Arc::new(Memory::default()),
        cache.clone(),
        StorageHealth::new(&admin),
    ));
    let transfer = Arc::new(Transfer::new(
        artifacts.clone(),
        Arc::new(Peers::new(&admin)),
        &protection::Metrics::new(&admin),
        &Metrics::new(&admin),
    ));
    let hashes: Vec<Hash> = (0..5u8)
        .map(|i| {
            let bytes = bytes::Bytes::from(vec![i; 100]);
            let hash = Hash::of(&bytes);
            cache.0.lock().unwrap().insert(hash, bytes);
            hash
        })
        .collect();
    let [hot, scan @ .., new] = &hashes[..] else {
        unreachable!()
    };
    for _ in 0..5 {
        transfer.usage.read(hot);
    }
    advance(Duration::from_secs(60)).await;
    for hash in scan {
        transfer.usage.read(hash);
        advance(Duration::from_secs(1)).await;
    }
    // A new ref key is a use, not a read.
    transfer.usage.used(new);
    let prewarm = Prewarm {
        engine: Arc::new(MemoryEngine::new("cdn")),
        placement: Box::new(|| unreachable!()),
        me: "a".into(),
        lane: "cell/warm".into(),
        artifacts,
        transfer: transfer.clone(),
        replicas: Gauge::default(),
        desired: Default::default(),
        absent: Absent::default(),
        idle: Absent::default(),
        window: Duration::from_secs(3600),
        // 500 bytes cached: high water 360, low water 320, so two go.
        capacity: 400,
        report: Box::new(|| ()),
        state: Default::default(),
    };
    assert_eq!(
        prewarm.pressed(hashes.iter().copied()),
        BTreeSet::from([*new, scan[0]]),
        "the unread one, then the oldest of the scan"
    );
    // Reads fade: hours later the scan's newer reads outweigh the old burst.
    for hash in scan {
        transfer.usage.read(hash);
    }
    advance(POPULARITY_HALF_LIFE * 4).await;
    for hash in scan {
        transfer.usage.read(hash);
    }
    assert!(prewarm.pressed(hashes.iter().copied()).contains(hot));
}

/// #92 / B-44: an artifact evicted under storage pressure stays undesired on later passes, so it is not fetched straight
/// back, until a read after the eviction makes it in use again.
#[tokio::test]
async fn a_pressure_eviction_holds_until_the_next_use() {
    use crate::artifact_storage::Memory;
    use crate::artifact_transfer::Metrics;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::{protection, storage::StorageHealth};
    use bedrock_lib::placement::Owner;
    use bedrock_lib::transport::Peers;

    let admin = Admin::new();
    let engine = Arc::new(MemoryEngine::new("cdn"));
    let cache = Arc::new(Memory::default());
    let artifacts = Arc::new(Artifacts::new(
        Arc::new(Memory::default()),
        cache.clone(),
        StorageHealth::new(&admin),
    ));
    let transfer = Arc::new(Transfer::new(
        artifacts.clone(),
        Arc::new(Peers::new(&admin)),
        &protection::Metrics::new(&admin),
        &Metrics::new(&admin),
    ));
    for i in 0..4u8 {
        let bytes = bytes::Bytes::from(vec![i; 100]);
        let hash = Hash::of(&bytes);
        cache.0.lock().unwrap().insert(hash, bytes);
        apply(
            &engine,
            "deployments",
            &ref_key(&hash, "d1").unwrap(),
            Some(b"".as_slice()),
        );
    }
    let prewarm = Prewarm {
        engine,
        placement: Box::new(|| {
            let owner = Owner {
                node: "a".into(),
                state: State::Ready,
            };
            Ok((BTreeMap::new(), Directory::from([(0, vec![owner])])))
        }),
        me: "a".into(),
        lane: "cell/warm".into(),
        artifacts,
        transfer: transfer.clone(),
        replicas: Gauge::default(),
        absent: Absent::default(),
        idle: Absent::default(),
        window: Duration::from_secs(3600),
        // 400 bytes cached: high water 270, low water 240, so two go.
        capacity: 300,
        report: Box::new(|| ()),
        state: Default::default(),
        desired: Default::default(),
    };
    let first: BTreeSet<Hash> = prewarm.desired().await.unwrap().into_keys().collect();
    assert_eq!(first.len(), 2, "pressure evicts down to the low water mark");
    let second: BTreeSet<Hash> = prewarm.desired().await.unwrap().into_keys().collect();
    assert_eq!(first, second, "a pressure eviction is not fetched back");
    let evicted = *prewarm.idle.lock().unwrap().keys().next().unwrap();
    assert!(!second.contains(&evicted));
    tokio::time::sleep(Duration::from_millis(5)).await;
    transfer.usage.used(&evicted);
    let third = prewarm.desired().await.unwrap();
    assert!(third.contains_key(&evicted), "a read makes it in use again");
}

/// A cache in which an artifact is read while it is listed the second time, which is when pressure picks what to evict.
struct ReadWhileListed {
    memory: crate::artifact_storage::Memory,
    listed: std::sync::atomic::AtomicUsize,
    read: std::sync::OnceLock<(Arc<Transfer>, Hash)>,
}

#[async_trait::async_trait]
impl crate::artifact_storage::CacheStorage for ReadWhileListed {
    async fn put(&self, hash: &Hash, body: crate::artifact_storage::Body) -> StorageResult<()> {
        crate::artifact_storage::CacheStorage::put(&self.memory, hash, body).await
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<crate::artifact_storage::Body>> {
        crate::artifact_storage::CacheStorage::get(&self.memory, hash).await
    }
    async fn size(&self, hash: &Hash) -> StorageResult<Option<u64>> {
        self.memory.size(hash).await
    }
    async fn delete(&self, hash: &Hash) -> StorageResult<()> {
        self.memory.delete(hash).await
    }
    fn inventory(&self) -> StorageResult<Vec<(Hash, u64)>> {
        let listed = self
            .listed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if listed == 1 {
            #[cfg(madsim)]
            tokio::time::advance(Duration::from_nanos(1));
            let (transfer, hash) = self.read.get().unwrap();
            transfer.usage.used(hash);
        }
        self.memory.inventory()
    }
    fn usage(&self) -> StorageResult<u64> {
        self.memory.usage()
    }
}

/// #92 / B-44: a read while pressure picks what to evict counts as after the eviction: it brings the artifact back.
#[tokio::test]
async fn a_read_during_a_pressure_eviction_brings_the_artifact_back() {
    use crate::artifact_transfer::Metrics;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::{protection, storage::StorageHealth};
    use bedrock_lib::placement::Owner;
    use bedrock_lib::transport::Peers;

    let admin = Admin::new();
    let engine = Arc::new(MemoryEngine::new("cdn"));
    let cache = Arc::new(ReadWhileListed {
        memory: Default::default(),
        listed: Default::default(),
        read: Default::default(),
    });
    let artifacts = Arc::new(Artifacts::new(
        Arc::new(crate::artifact_storage::Memory::default()),
        cache.clone(),
        StorageHealth::new(&admin),
    ));
    let transfer = Arc::new(Transfer::new(
        artifacts.clone(),
        Arc::new(Peers::new(&admin)),
        &protection::Metrics::new(&admin),
        &Metrics::new(&admin),
    ));
    let bytes = bytes::Bytes::from(vec![0; 100]);
    let hash = Hash::of(&bytes);
    cache.memory.0.lock().unwrap().insert(hash, bytes);
    let key = ref_key(&hash, "d1").unwrap();
    apply(&engine, "deployments", &key, Some(b"".as_slice()));
    cache.read.set((transfer.clone(), hash)).ok().unwrap();
    let mut prewarm = Prewarm::new(
        engine,
        Box::new(|| {
            let owner = Owner {
                node: "a".into(),
                state: State::Ready,
            };
            Ok((BTreeMap::new(), Directory::from([(0, vec![owner])])))
        }),
        "a".into(),
        "cell/warm".into(),
        artifacts,
        transfer,
        Gauge::default(),
        Absent::default(),
        Absent::default(),
        Duration::from_secs(3600),
        50,
        Box::new(|| ()),
    );
    assert!(prewarm.desired().await.unwrap().is_empty(), "evicted");
    prewarm.capacity = 0;
    let second = prewarm.desired().await.unwrap();
    assert!(second.contains_key(&hash), "the read was lost");
}

/// #92 / B-44: a holder that cannot answer keeps what is held from going idle, and does not bring back what is.
#[tokio::test(start_paused = true)]
async fn an_unreachable_holder_neither_evicts_nor_brings_back() {
    use crate::artifact_storage::Memory;
    use crate::artifact_transfer::Metrics;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::health::{protection, storage::StorageHealth};
    use bedrock_lib::placement::Owner;
    use bedrock_lib::transport::Peers;

    let window = Duration::from_secs(3600);
    let admin = Admin::new();
    let engine = Arc::new(MemoryEngine::new("cdn"));
    let cache = Arc::new(Memory::default());
    let artifacts = Arc::new(Artifacts::new(
        Arc::new(Memory::default()),
        cache.clone(),
        StorageHealth::new(&admin),
    ));
    let transfer = Arc::new(Transfer::new(
        artifacts.clone(),
        Arc::new(Peers::new(&admin)),
        &protection::Metrics::new(&admin),
        &Metrics::new(&admin),
    ));
    let held = bytes::Bytes::from_static(b"held");
    let [out, held] = [Hash::of(b"out"), {
        let hash = Hash::of(&held);
        cache.0.lock().unwrap().insert(hash, held);
        hash
    }];
    for hash in [out, held] {
        let key = ref_key(&hash, "d1").unwrap();
        apply(&engine, "deployments", &key, Some(b"".as_slice()));
    }
    let prewarm = Prewarm::new(
        engine,
        Box::new(|| {
            let owner = |node: &str| Owner {
                node: node.into(),
                state: State::Ready,
            };
            let down = Member {
                node_id: "b".into(),
                address: "127.0.0.1:1".into(),
                ..Default::default()
            };
            Ok((
                BTreeMap::from([("b".into(), down)]),
                Directory::from([(0, vec![owner("a"), owner("b")])]),
            ))
        }),
        "a".into(),
        "cell/warm".into(),
        artifacts,
        transfer.clone(),
        Gauge::default(),
        Absent::default(),
        Absent::default(),
        window,
        0,
        Box::new(|| ()),
    );
    advance(window).await;
    transfer.usage.idled(&out);
    let now = bedrock_lib::monotonic_now();
    prewarm.state.lock().unwrap().out.insert(out, now);
    for _ in 0..3 {
        let desired: Vec<Hash> = prewarm.desired().await.unwrap().into_keys().collect();
        assert_eq!(desired, [held]);
        advance(ASK_EVERY).await;
    }
    transfer.usage.used(&out);
    assert!(prewarm.desired().await.unwrap().contains_key(&out));
}

/// #92 / B-44: after a restart the ref keys already here are no uses, and the node says that it cannot know.
#[tokio::test(start_paused = true)]
async fn a_restarted_holder_is_unsure_for_a_window() {
    let window = Duration::from_secs(3600);
    let usage = Usage::default();
    let (read, unknown, idle) = (Hash::of(b"read"), Hash::of(b"unknown"), Hash::of(b"idle"));
    usage.used(&read);
    usage.idled(&idle);
    assert!(usage.unsure(&unknown, window));
    assert!(!usage.unsure(&read, window) && !usage.unsure(&idle, window));
    assert_eq!(usage.reported(&unknown), None);
    assert!(usage.reported(&idle).unwrap() > window);
    advance(window).await;
    assert!(!usage.unsure(&unknown, window));
    assert_eq!(usage.reported(&read), Some(window));
}
