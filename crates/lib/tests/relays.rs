//! Real relay protocol coverage shared by native and deterministic runtimes.
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::relays::Hub;
use bedrock_lib::relays::client::{Selection, Session, Target};
use bedrock_lib::relays::replay::{Replay, ReplayConfig};
use bedrock_lib::replication::Operation;
use bedrock_lib::replication::materialized::Retention;
use bedrock_lib::replication::pb;
use bedrock_lib::replication::writer::{Persistence, PersistenceMetrics, Write, Writer};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::storage::sim::MemoryFactory;
use bedrock_lib::transport::{Class, Peers};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const DEADLINE: Duration = Duration::from_secs(15);

fn peers() -> Arc<Peers> {
    Arc::new(Peers::new(&Admin::new()))
}

async fn writer() -> Arc<Writer> {
    Writer::open(
        || 1_700_000_000_000,
        Persistence {
            factory: Arc::new(MemoryFactory::default()),
            retention: Retention::default(),
            metrics: PersistenceMetrics::default(),
        },
    )
    .await
    .unwrap()
}

async fn commit(writer: &Arc<Writer>, dataset: &str, namespace: &str, operation: Operation) -> u64 {
    writer
        .commit(Write {
            dataset: dataset.into(),
            namespace: namespace.into(),
            key: b"key".to_vec(),
            operation,
            idempotency_key: None,
            expected: None,
        })
        .await
        .unwrap()
}

struct Server {
    address: String,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(not(madsim))]
async fn serve(hub: Hub, _: u16) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(pb::relay_server::RelayServer::new(hub.clone()))
            .add_service(pb::siblings_server::SiblingsServer::new(
                bedrock_lib::relays::siblings::Server(hub),
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    Server { address, task }
}

#[cfg(madsim)]
async fn serve(hub: Hub, port: u16) -> Server {
    let address = format!("127.0.0.1:{port}");
    let socket = address.parse().unwrap();
    let task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(pb::relay_server::RelayServer::new(hub.clone()))
            .add_service(pb::siblings_server::SiblingsServer::new(
                bedrock_lib::relays::siblings::Server(hub),
            ))
            .serve(socket)
            .await
            .unwrap();
    });
    tokio::task::yield_now().await;
    Server { address, task }
}

fn relay(id: &str, tier: u32, upstream: &str) -> Hub {
    Hub::relay(
        id.into(),
        tier,
        peers(),
        vec![upstream.into()],
        vec![upstream.into()],
        Some(Arc::new(
            Replay::open(Arc::new(MemoryEngine::new(id)), ReplayConfig::default()).unwrap(),
        )),
    )
}

fn targets(engine: &Arc<MemoryEngine>) -> Vec<Target> {
    [
        ("quicksilver", "infrastructure", b"q/".as_slice()),
        ("auth", "keys", b"a/".as_slice()),
    ]
    .into_iter()
    .map(|(dataset, namespace, prefix)| Target {
        selection: Selection {
            dataset: dataset.into(),
            namespace: namespace.into(),
        },
        engine: engine.clone(),
        prefix: prefix.to_vec(),
        span: None,
    })
    .collect()
}

async fn caught_up(session: &Session, revision: u64) {
    for (dataset, namespace) in [("quicksilver", "infrastructure"), ("auth", "keys")] {
        tokio::time::timeout(DEADLINE, session.wait_for(dataset, namespace, revision))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{dataset}/{namespace} failed to catch up: {:?}",
                    session.error()
                )
            });
    }
}

#[tokio::test]
async fn two_scopes_cross_writer_top_cell_and_resume_durable_local_state() {
    let writer = writer().await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17101).await;
    let top = relay("top", 3, &source.address);
    let top_task = top.start();
    let top_server = serve(top, 17102).await;
    let cell = relay("cell", 1, &top_server.address);
    let cell_task = cell.start();
    let cell_server = serve(cell, 17103).await;
    assert_eq!(
        commit(
            &writer,
            "quicksilver",
            "infrastructure",
            Operation::Set(b"configuration".to_vec())
        )
        .await,
        1
    );
    assert_eq!(
        commit(
            &writer,
            "auth",
            "keys",
            Operation::Set(b"credential".to_vec())
        )
        .await,
        1
    );
    let local = Arc::new(MemoryEngine::new("consumer"));
    let session =
        Session::start(peers(), vec![cell_server.address.clone()], targets(&local)).unwrap();
    caught_up(&session, 1).await;
    assert_eq!(
        local.get(b"q/key").unwrap(),
        Some(b"configuration".to_vec())
    );
    assert_eq!(local.get(b"a/key").unwrap(), Some(b"credential".to_vec()));
    drop(session);
    assert_eq!(
        commit(&writer, "quicksilver", "infrastructure", Operation::Delete).await,
        2
    );
    assert_eq!(
        commit(&writer, "auth", "keys", Operation::Set(b"rotated".to_vec())).await,
        2
    );
    let resumed =
        Session::start(peers(), vec![cell_server.address.clone()], targets(&local)).unwrap();
    caught_up(&resumed, 2).await;
    assert_eq!(local.get(b"q/key").unwrap(), None);
    assert_eq!(local.get(b"a/key").unwrap(), Some(b"rotated".to_vec()));
    top_task.abort();
    cell_task.abort();
    writer.close().await.unwrap();
}

fn request(kind: pb::relay_request::Kind) -> pb::RelayRequest {
    pb::RelayRequest { kind: Some(kind) }
}

async fn raw(
    address: &str,
    tier: u32,
) -> (
    mpsc::Sender<pb::RelayRequest>,
    tonic::Streaming<pb::RelayFrame>,
) {
    hello(
        address,
        pb::Hello {
            tier,
            ..Default::default()
        },
    )
    .await
}

async fn hello(
    address: &str,
    hello: pb::Hello,
) -> (
    mpsc::Sender<pb::RelayRequest>,
    tonic::Streaming<pb::RelayFrame>,
) {
    let (tx, rx) = mpsc::channel(16);
    tx.send(request(pb::relay_request::Kind::Hello(pb::Hello {
        version: 1,
        ..hello
    })))
    .await
    .unwrap();
    let channel = peers().channel(address, Class::Control).unwrap();
    let response = pb::relay_client::RelayClient::new(channel)
        .session(ReceiverStream::new(rx))
        .await
        .unwrap();
    let mut stream = response.into_inner();
    assert!(matches!(
        frame(&mut stream).await,
        pb::relay_frame::Kind::Welcome(_)
    ));
    (tx, stream)
}

async fn frame(stream: &mut tonic::Streaming<pb::RelayFrame>) -> pb::relay_frame::Kind {
    tokio::time::timeout(DEADLINE, stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .kind
        .unwrap()
}

fn follow((dataset, namespace): (&str, &str), from: u64) -> pb::RelayRequest {
    request(pb::relay_request::Kind::Follow(pb::Follow {
        dataset: dataset.into(),
        namespace: namespace.into(),
        from,
        span: None,
        from_namespaces: Default::default(),
        ..Default::default()
    }))
}

#[tokio::test]
async fn unfollowing_one_stream_preserves_the_other_on_the_same_session() {
    const UNFOLLOWED: (&str, &str) = ("auth", "keys");
    const KEPT: (&str, &str) = ("cdn", "deployments");
    let writer = writer().await;
    let server = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17201).await;
    for (dataset, namespace) in [UNFOLLOWED, KEPT] {
        commit(
            &writer,
            dataset,
            namespace,
            Operation::Set(b"first".to_vec()),
        )
        .await;
    }
    let (tx, mut stream) = raw(&server.address, 0).await;
    for stream in [UNFOLLOWED, KEPT] {
        tx.send(follow(stream, 1)).await.unwrap();
    }
    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < 2 {
        if let pb::relay_frame::Kind::Delivery(delivery) = frame(&mut stream).await {
            seen.insert(delivery.dataset.clone());
            tx.send(request(pb::relay_request::Kind::Ack(pb::Ack {
                dataset: delivery.dataset,
                namespace: delivery.namespace,
                applied: delivery.through,
                span: None,
            })))
            .await
            .unwrap();
        }
    }
    tx.send(request(pb::relay_request::Kind::Unfollow(pb::Unfollow {
        dataset: UNFOLLOWED.0.into(),
        namespace: UNFOLLOWED.1.into(),
        span: None,
    })))
    .await
    .unwrap();
    // This later follow's range is a protocol barrier: the earlier unfollow was processed.
    tx.send(follow(KEPT, 2)).await.unwrap();
    loop {
        if let pb::relay_frame::Kind::Range(range) = frame(&mut stream).await
            && (range.dataset.as_str(), range.namespace.as_str()) == KEPT
        {
            break;
        }
    }
    let (dataset, namespace) = UNFOLLOWED;
    commit(
        &writer,
        dataset,
        namespace,
        Operation::Set(b"unfollowed".to_vec()),
    )
    .await;
    let (dataset, namespace) = KEPT;
    commit(
        &writer,
        dataset,
        namespace,
        Operation::Set(b"still followed".to_vec()),
    )
    .await;
    loop {
        if let pb::relay_frame::Kind::Delivery(delivery) = frame(&mut stream).await {
            assert_ne!(delivery.dataset, UNFOLLOWED.0);
            if delivery.dataset == KEPT.0 && delivery.through == 2 {
                break;
            }
        }
    }
    drop(tx);
    writer.close().await.unwrap();
}

#[tokio::test]
async fn invalid_tier_and_customer_kv_subscriptions_are_rejected() {
    let writer = writer().await;
    let hub = Hub::writer("writer".into(), writer.clone(), peers());
    let server = serve(hub.clone(), 17301).await;
    for tier in [4, 5] {
        let (tx, rx) = mpsc::channel(1);
        tx.send(request(pb::relay_request::Kind::Hello(pb::Hello {
            version: 1,
            tier,
            member: None,
            moved: false,
            ..Default::default()
        })))
        .await
        .unwrap();
        let channel = peers().channel(&server.address, Class::Control).unwrap();
        let result = pb::relay_client::RelayClient::new(channel)
            .session(ReceiverStream::new(rx))
            .await;
        assert!(matches!(result, Err(error) if error.code() == tonic::Code::FailedPrecondition));
    }
    let (tx, mut stream) = raw(&server.address, 0).await;
    let customer = pb::Follow {
        dataset: "kv".into(),
        namespace: "customer".into(),
        from: 1,
        span: None,
        from_namespaces: Default::default(),
        ..Default::default()
    };
    for kind in [
        pb::relay_request::Kind::Follow(customer.clone()),
        pb::relay_request::Kind::Recover(pb::Recover {
            follow: Some(customer),
            forwarded: false,
        }),
    ] {
        tx.send(request(kind)).await.unwrap();
        assert!(
            matches!(frame(&mut stream).await, pb::relay_frame::Kind::Error(error) if error.code == tonic::Code::InvalidArgument as u32)
        );
    }
    writer.close().await.unwrap();
}

#[tokio::test]
async fn recovery_leases_are_bounded_and_release_capacity_on_drop() {
    let writer = writer().await;
    commit(
        &writer,
        "auth",
        "keys",
        Operation::Set(b"baseline".to_vec()),
    )
    .await;
    let mut leases = Vec::new();
    for _ in 0..4 {
        let (view, lease) = writer.begin_recovery("auth", "keys").await.unwrap();
        assert_eq!(view.sequence, 1);
        leases.push(lease);
    }
    assert!(writer.begin_recovery("auth", "keys").await.is_err());
    leases.pop();
    let (_, lease) = writer.begin_recovery("auth", "keys").await.unwrap();
    assert!(
        writer
            .recovery_events("auth", "keys", 1, &lease)
            .await
            .is_err()
    );
    commit(&writer, "auth", "keys", Operation::Set(b"tail".to_vec())).await;
    let events = writer
        .recovery_events("auth", "keys", 2, &lease)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].sequence, 2);
    assert_eq!(events[0].committed_at, 1_700_000_000_000);
    assert_eq!(events[0].operation, Operation::Set(b"tail".to_vec()));
    writer.close().await.unwrap();
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn recovery_lease_renews_on_progress_up_to_its_deadline() {
    let writer = writer().await;
    commit(&writer, "auth", "keys", Operation::Set(b"a".to_vec())).await;
    let (_, lease) = writer.begin_recovery("auth", "keys").await.unwrap();
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(50)).await;
        lease.renew();
    }
    // 150s exceeds the 60s base lease; progress kept it alive.
    commit(&writer, "auth", "keys", Operation::Set(b"b".to_vec())).await;
    assert_eq!(
        writer
            .recovery_events("auth", "keys", 2, &lease)
            .await
            .unwrap()
            .len(),
        1
    );
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_secs(50)).await;
        lease.renew();
    }
    assert!(!lease.valid(), "renewal must stop at the absolute deadline");
    writer.close().await.unwrap();
}

#[tokio::test]
async fn pruned_authoritative_cursor_bootstraps_through_two_tiers_then_applies_delete() {
    use std::sync::atomic::{AtomicU64, Ordering};
    static CLOCK: AtomicU64 = AtomicU64::new(1000);
    let writer = Writer::open(
        || CLOCK.load(Ordering::SeqCst),
        Persistence {
            factory: Arc::new(MemoryFactory::default()),
            retention: Retention {
                event_retention_ms: 1,
                retry_retention_ms: 1000,
            },
            metrics: PersistenceMetrics::default(),
        },
    )
    .await
    .unwrap();
    commit(&writer, "auth", "keys", Operation::Set(b"state".to_vec())).await;
    CLOCK.store(2000, Ordering::SeqCst);
    writer.cleanup("auth", "keys").await.unwrap();
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17401).await;
    let top = relay("top", 3, &source.address);
    let top_task = top.start();
    let top = serve(top, 17402).await;
    let cell = relay("cell", 1, &top.address);
    let cell_task = cell.start();
    let cell = serve(cell, 17403).await;
    let local = Arc::new(MemoryEngine::new("local"));
    let session = Session::start(
        peers(),
        vec![cell.address.clone()],
        vec![Target {
            selection: Selection {
                dataset: "auth".into(),
                namespace: "keys".into(),
            },
            engine: local.clone(),
            prefix: b"a/".to_vec(),
            span: None,
        }],
    )
    .unwrap();
    tokio::time::timeout(DEADLINE, session.wait_for("auth", "keys", 1))
        .await
        .unwrap_or_else(|_| panic!("bootstrap: {:?}", session.error()));
    assert_eq!(local.get(b"a/key").unwrap(), Some(b"state".to_vec()));
    commit(&writer, "auth", "keys", Operation::Delete).await;
    tokio::time::timeout(DEADLINE, session.wait_for("auth", "keys", 2))
        .await
        .unwrap_or_else(|_| panic!("tail: {:?}", session.error()));
    assert_eq!(local.get(b"a/key").unwrap(), None);
    top_task.abort();
    cell_task.abort();
    writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_protects_the_bootstrap_tail_until_lease_is_released() {
    use std::sync::atomic::{AtomicU64, Ordering};
    static CLOCK: AtomicU64 = AtomicU64::new(1000);
    let writer = Writer::open(
        || CLOCK.load(Ordering::SeqCst),
        Persistence {
            factory: Arc::new(MemoryFactory::default()),
            retention: Retention {
                event_retention_ms: 1,
                retry_retention_ms: 1000,
            },
            metrics: PersistenceMetrics::default(),
        },
    )
    .await
    .unwrap();
    commit(
        &writer,
        "auth",
        "keys",
        Operation::Set(b"baseline".to_vec()),
    )
    .await;
    let (view, lease) = writer.begin_recovery("auth", "keys").await.unwrap();
    commit(&writer, "auth", "keys", Operation::Delete).await;
    CLOCK.store(3000, Ordering::SeqCst);
    writer.cleanup("auth", "keys").await.unwrap();
    let tail = writer
        .recovery_events("auth", "keys", view.sequence + 1, &lease)
        .await
        .unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].operation, Operation::Delete);
    assert!(
        writer
            .recovery_events("quicksilver", "keys", view.sequence + 1, &lease)
            .await
            .is_err()
    );
    drop(lease);
    writer.cleanup("auth", "keys").await.unwrap();
    let new_view = writer.bootstrap("auth", "keys").await.unwrap();
    assert_eq!(new_view.pruned_through, 2);
    assert!(new_view.values.is_empty());
    writer.close().await.unwrap();
}

#[tokio::test]
async fn empty_authoritative_bootstrap_is_confirmed_through_relays_before_readiness() {
    let writer = writer().await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17501).await;
    let cell = relay("cell", 1, &source.address);
    let upstream = cell.start();
    let cell = serve(cell, 17502).await;
    let local = Arc::new(MemoryEngine::new("local"));
    local.put(b"a/stale", b"old").unwrap();
    let session = Session::start(
        peers(),
        vec![cell.address.clone()],
        vec![Target {
            selection: Selection {
                dataset: "auth".into(),
                namespace: "keys".into(),
            },
            engine: local.clone(),
            prefix: b"a/".to_vec(),
            span: None,
        }],
    )
    .unwrap();
    tokio::time::timeout(DEADLINE, session.wait_for("auth", "keys", 0))
        .await
        .unwrap_or_else(|_| panic!("empty bootstrap was not confirmed: {:?}", session.error()));
    assert!(session.ready());
    assert_eq!(local.get(b"a/stale").unwrap(), None);
    upstream.abort();
    writer.close().await.unwrap();
}

#[derive(Default)]
struct AuthUnavailable(bedrock_lib::storage::sim::MemoryFactory);
#[async_trait::async_trait]
impl bedrock_lib::storage::namespace::NamespaceFactory for AuthUnavailable {
    async fn namespaces(&self) -> bedrock_lib::storage::StorageResult<Vec<(String, String)>> {
        bedrock_lib::storage::namespace::NamespaceFactory::namespaces(&self.0).await
    }
    async fn open(
        &self,
        dataset: &str,
        namespace: &str,
    ) -> bedrock_lib::storage::StorageResult<
        Arc<dyn bedrock_lib::storage::namespace::NamespaceDatabase>,
    > {
        if dataset == "auth" {
            return Err(bedrock_lib::storage::StorageError::Unavailable(
                bedrock_lib::storage::ErrorContext {
                    engine: "test",
                    instance: "auth".into(),
                    file: None,
                    partition: None,
                    detail: "injected namespace failure".into(),
                },
            ));
        }
        bedrock_lib::storage::namespace::NamespaceFactory::open(&self.0, dataset, namespace).await
    }
}

#[tokio::test]
async fn failed_auth_recovery_does_not_starve_quicksilver_on_the_same_connection() {
    let writer = Writer::open(
        || 1000,
        Persistence {
            factory: Arc::new(AuthUnavailable::default()),
            retention: Retention::default(),
            metrics: PersistenceMetrics::default(),
        },
    )
    .await
    .unwrap();
    commit(
        &writer,
        "quicksilver",
        "infrastructure",
        Operation::Set(b"healthy".to_vec()),
    )
    .await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17601).await;
    let local = Arc::new(MemoryEngine::new("local"));
    local.put(b"a/key", b"requires recovery").unwrap();
    let session = Session::start(peers(), vec![source.address.clone()], targets(&local)).unwrap();
    tokio::time::timeout(
        DEADLINE,
        session.wait_for("quicksilver", "infrastructure", 1),
    )
    .await
    .unwrap();
    assert_eq!(local.get(b"q/key").unwrap(), Some(b"healthy".to_vec()));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(50),
            session.wait_for("auth", "keys", 0)
        )
        .await
        .is_err()
    );
    commit(
        &writer,
        "quicksilver",
        "infrastructure",
        Operation::Set(b"still healthy".to_vec()),
    )
    .await;
    tokio::time::timeout(
        DEADLINE,
        session.wait_for("quicksilver", "infrastructure", 2),
    )
    .await
    .unwrap();
    assert_eq!(
        local.get(b"q/key").unwrap(),
        Some(b"still healthy".to_vec())
    );
    assert!(!session.ready());
    writer.close().await.unwrap();
}

#[tokio::test]
async fn restarted_relay_serves_validated_persisted_replay_while_parent_is_unavailable() {
    let persisted = Arc::new(MemoryEngine::new("replay"));
    {
        let cache = Replay::open(persisted.clone(), ReplayConfig::default()).unwrap();
        for (sequence, key, operation) in [
            (1, b"obsolete".as_slice(), Operation::Set(b"old".to_vec())),
            (2, b"obsolete".as_slice(), Operation::Delete),
            (3, b"key".as_slice(), Operation::Set(b"restored".to_vec())),
        ] {
            cache
                .append(
                    &bedrock_lib::replication::Event {
                        dataset: "auth".into(),
                        namespace: "keys".into(),
                        stream: "auth-0".into(),
                        sequence,
                        epoch: 1,
                        committed_at: 1_700_000_000_000,
                        key: key.to_vec(),
                        operation,
                    },
                    1_700_000_000_000,
                )
                .unwrap();
        }
    }
    let reopened = Arc::new(Replay::open(persisted, ReplayConfig::default()).unwrap());
    assert_eq!(reopened.ranges("auth", "keys"), vec![(1, 3)]);

    // Reserve a native port without serving gRPC, so the unavailable parent cannot accidentally be another service.
    #[cfg(not(madsim))]
    let unavailable = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    #[cfg(not(madsim))]
    let parent = unavailable.local_addr().unwrap().to_string();
    #[cfg(madsim)]
    let parent = "127.0.0.1:17999".to_owned();

    let relay = Hub::relay(
        "restarted-cell".into(),
        1,
        peers(),
        vec![parent],
        Vec::new(),
        Some(reopened),
    );
    let upstream = relay.start();
    let server = serve(relay, 17701).await;
    let local = Arc::new(MemoryEngine::new("local"));
    let session = Session::start(
        peers(),
        vec![server.address.clone()],
        vec![Target {
            selection: Selection {
                dataset: "auth".into(),
                namespace: "keys".into(),
            },
            engine: local.clone(),
            prefix: b"a/".to_vec(),
            span: None,
        }],
    )
    .unwrap();
    tokio::time::timeout(DEADLINE, session.wait_for("auth", "keys", 3))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "persisted replay did not serve catch-up: {:?}",
                session.error()
            )
        });
    assert!(session.ready());
    assert_eq!(local.get(b"a/obsolete").unwrap(), None);
    assert_eq!(local.get(b"a/key").unwrap(), Some(b"restored".to_vec()));
    drop(session);
    upstream.abort();
}

#[tokio::test]
async fn stale_recovery_candidate_falls_back_to_the_writer_with_required_history() {
    let authoritative = writer().await;
    let stale = writer().await;
    for writer in [&authoritative, &stale] {
        assert_eq!(
            commit(writer, "auth", "keys", Operation::Set(b"baseline".to_vec())).await,
            1
        );
    }
    let writer_server = serve(
        Hub::writer("writer".into(), authoritative.clone(), peers()),
        17801,
    )
    .await;
    let stale_server = serve(
        Hub::writer("stale-writer".into(), stale.clone(), peers()),
        17802,
    )
    .await;
    let local = Arc::new(MemoryEngine::new("consumer"));
    let target = || Target {
        selection: Selection {
            dataset: "auth".into(),
            namespace: "keys".into(),
        },
        engine: local.clone(),
        prefix: b"a/".to_vec(),
        span: None,
    };
    let first =
        Session::start(peers(), vec![writer_server.address.clone()], vec![target()]).unwrap();
    tokio::time::timeout(DEADLINE, first.wait_for("auth", "keys", 1))
        .await
        .unwrap();
    drop(first);
    assert_eq!(
        commit(&authoritative, "auth", "keys", Operation::Delete).await,
        2
    );
    assert_eq!(
        commit(
            &authoritative,
            "auth",
            "keys",
            Operation::Set(b"latest".to_vec())
        )
        .await,
        3
    );

    // Persisted revision 3 establishes the known head but leaves the subscriber's missing revision 2 uncovered.
    let cache = Arc::new(
        Replay::open(
            Arc::new(MemoryEngine::new("replay")),
            ReplayConfig::default(),
        )
        .unwrap(),
    );
    let third = authoritative
        .log()
        .read("auth", "keys", 3, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    cache.append(&third, third.committed_at).unwrap();
    assert_eq!(cache.ranges("auth", "keys"), vec![(3, 3)]);
    let relay = Hub::relay(
        "cell".into(),
        1,
        peers(),
        vec![writer_server.address.clone()],
        vec![stale_server.address.clone()],
        Some(cache),
    );
    // Keep the aggregate live pump stopped so the missing event must traverse the temporary recovery chain.
    let cell = serve(relay, 17803).await;
    let resumed = Session::start(peers(), vec![cell.address.clone()], vec![target()]).unwrap();
    tokio::time::timeout(DEADLINE, resumed.wait_for("auth", "keys", 3))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "stale candidate blocked recovery fallback: {:?}",
                resumed.error()
            )
        });
    assert!(resumed.ready());
    assert_eq!(local.get(b"a/key").unwrap(), Some(b"latest".to_vec()));
    drop(resumed);
    authoritative.close().await.unwrap();
    stale.close().await.unwrap();
}

async fn put(writer: &Arc<Writer>, namespace: &str, key: &[u8], operation: Operation) {
    writer
        .commit(Write {
            dataset: "cdn".into(),
            namespace: namespace.into(),
            key: key.to_vec(),
            operation,
            idempotency_key: None,
            expected: None,
        })
        .await
        .unwrap();
}

async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(DEADLINE, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[tokio::test]
async fn range_follow_streams_only_its_hashes_through_two_tiers_and_resumes() {
    use bedrock_lib::placement::hash_of;
    use bedrock_lib::storage::{KeyRange, l2_key};
    const HALF: u64 = 1 << 63;
    let writer = writer().await;
    let keys: Vec<Vec<u8>> = (0u8..16).map(|i| vec![b'k', i]).collect();
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17501).await;
    let top = relay("top", 3, &source.address);
    let top_task = top.start();
    let top = serve(top, 17502).await;
    let cell = relay("cell", 1, &top.address);
    let cell_task = cell.start();
    let cell = serve(cell, 17503).await;
    let local = Arc::new(MemoryEngine::new("local"));
    let target = || Target {
        selection: Selection {
            dataset: "cdn".into(),
            namespace: String::new(),
        },
        engine: local.clone(),
        prefix: Vec::new(),
        span: Some((0, HALF)),
    };
    let stored = |key: &[u8]| {
        local
            .get(&l2_key(
                hash_of("cdn", "deployments", key),
                "deployments",
                key,
            ))
            .unwrap()
    };
    let inside = |key: &[u8]| hash_of("cdn", "deployments", key) < HALF;
    let complete = |value: &'static [u8]| {
        let keys = keys.clone();
        let stored = &stored;
        move || {
            keys.iter()
                .filter(|key| inside(key))
                .all(|key| stored(key).as_deref() == Some(value))
        }
    };
    // The namespace has no writes yet when the range is first followed.
    let session = Session::start(peers(), vec![cell.address.clone()], vec![target()]).unwrap();
    for key in &keys {
        put(&writer, "deployments", key, Operation::Set(b"one".to_vec())).await;
    }
    until("first writes", complete(b"one")).await;
    assert!(keys.iter().filter(|key| inside(key)).count() > 0);
    // Nothing outside the range arrives.
    for entry in local.scan(&KeyRange::prefix(*b"l2/")).unwrap() {
        let (key, _) = entry.unwrap();
        let hash = u64::from_be_bytes(key[3..11].try_into().unwrap());
        assert!(hash < HALF, "key outside the followed range");
    }
    drop(session);
    // Writes while the subscriber is away arrive when it resumes.
    for (i, key) in keys.iter().enumerate() {
        let operation = match i % 2 {
            0 => Operation::Delete,
            _ => Operation::Set(b"two".to_vec()),
        };
        put(&writer, "deployments", key, operation).await;
    }
    let resumed = Session::start(peers(), vec![cell.address.clone()], vec![target()]).unwrap();
    until("writes after restart", || {
        keys.iter()
            .enumerate()
            .filter(|(_, key)| inside(key))
            .all(|(i, key)| stored(key).as_deref() == (i % 2 == 1).then_some(b"two".as_slice()))
    })
    .await;
    drop(resumed);
    top_task.abort();
    cell_task.abort();
    writer.close().await.unwrap();
}

#[tokio::test]
async fn a_bulk_across_two_ranges_reaches_each_range_with_exactly_its_own_keys() {
    use bedrock_lib::placement::hash_of;
    use bedrock_lib::storage::{KeyRange, l2_key};
    const HALF: u64 = 1 << 63;
    let writer = writer().await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17511).await;
    let top = relay("top", 3, &source.address);
    let top_task = top.start();
    let top = serve(top, 17512).await;
    let cell = relay("cell", 1, &top.address);
    let cell_task = cell.start();
    let cell = serve(cell, 17513).await;
    let halves = [(0, HALF), (HALF, 0)];
    let engines = halves.map(|_| Arc::new(MemoryEngine::new("local")));
    let inside =
        |half: usize, key: &[u8]| (hash_of("cdn", "deployments", key) < HALF) == (half == 0);
    let sessions: Vec<_> = (0..2)
        .map(|half| {
            let target = Target {
                selection: Selection {
                    dataset: "cdn".into(),
                    namespace: String::new(),
                },
                engine: engines[half].clone(),
                prefix: Vec::new(),
                span: Some(halves[half]),
            };
            Session::start(peers(), vec![cell.address.clone()], vec![target]).unwrap()
        })
        .collect();
    let stored = |half: usize, key: &[u8]| {
        engines[half]
            .get(&l2_key(
                hash_of("cdn", "deployments", key),
                "deployments",
                key,
            ))
            .unwrap()
    };
    let keys: Vec<Vec<u8>> = (0u8..16).map(|i| vec![b'k', i]).collect();
    assert!((0..2).all(|half| keys.iter().any(|key| inside(half, key))));
    let bulk = |changes| async {
        put(&writer, "deployments", b"", Operation::Bulk(changes)).await;
    };
    // One bulk spanning both ranges, then one that deletes half its keys and changes the rest.
    bulk(
        keys.iter()
            .map(|key| (key.clone(), Some(b"one".to_vec())))
            .collect(),
    )
    .await;
    bulk(
        keys.iter()
            .enumerate()
            .map(|(i, key)| (key.clone(), i.is_multiple_of(2).then(|| b"two".to_vec())))
            .collect(),
    )
    .await;
    // A bulk entirely in the lower range is coverage alone for the upper one, which a later write there follows.
    let lower: Vec<_> = keys.iter().filter(|key| inside(0, key)).cloned().collect();
    bulk(
        lower
            .iter()
            .map(|key| (key.clone(), Some(b"three".to_vec())))
            .collect(),
    )
    .await;
    let last = keys.iter().find(|key| inside(1, key)).unwrap().clone();
    put(
        &writer,
        "deployments",
        &last,
        Operation::Set(b"four".to_vec()),
    )
    .await;
    let expected = |half: usize, i: usize, key: &[u8]| -> Option<&'static [u8]> {
        if !inside(half, key) {
            None
        } else if half == 0 {
            Some(b"three")
        } else if *key == *last {
            Some(b"four")
        } else {
            i.is_multiple_of(2).then_some(b"two")
        }
    };
    // The upper range's last write follows a revision it got only coverage for, so reaching it shows the gap closed.
    until("both ranges", || {
        (0..2).all(|half| {
            let mut keys = keys.iter().enumerate();
            keys.all(|(i, key)| stored(half, key).as_deref() == expected(half, i, key))
        })
    })
    .await;
    // Nothing of the other range arrives.
    for (half, engine) in engines.iter().enumerate() {
        for entry in engine.scan(&KeyRange::prefix(*b"l2/")).unwrap() {
            let (key, _) = entry.unwrap();
            let hash = u64::from_be_bytes(key[3..11].try_into().unwrap());
            assert_eq!(hash < HALF, half == 0, "key outside the followed range");
        }
    }
    drop(sessions);
    top_task.abort();
    cell_task.abort();
    writer.close().await.unwrap();
}

async fn admin_get(admin: &Arc<Admin>, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(admin.clone().serve(listener));
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    task.abort();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response.split_once("\r\n\r\n").unwrap().1.to_owned()
}

/// The series of `name` whose labels include every one of `labels`.
fn sample(metrics: &str, name: &str, labels: &[&str]) -> Option<String> {
    metrics
        .lines()
        .find(|line| {
            line.starts_with(&format!("{name}{{")) && labels.iter().all(|l| line.contains(l))
        })
        .map(|line| line.rsplit(' ').next().unwrap().to_owned())
}

#[tokio::test]
async fn siblings_stay_warm_until_the_last_subscriber_leaves() {
    use bedrock_lib::relays::{metrics, siblings::Siblings};
    let grace = Duration::from_secs(20);
    let writer = writer().await;
    let source_hub = Hub::writer("writer".into(), writer.clone(), peers());
    let source = serve(source_hub.clone(), 18001).await;
    let (a, b) = (
        relay("a", 1, &source.address),
        relay("b", 1, &source.address),
    );
    let admin = Admin::new();
    metrics::register(&admin, &b, "cell", "c1");
    let (a_task, b_task) = (a.start(), b.start());
    let a_server = serve(a.clone(), 18002).await;
    let b_server = serve(b.clone(), 18003).await;
    let (_, a_watch) = Siblings::start(a.clone(), peers(), vec![b_server.address.clone()], grace);
    let (_, b_watch) = Siblings::start(b.clone(), peers(), vec![a_server.address.clone()], grace);

    commit(&writer, "auth", "keys", Operation::Set(b"one".to_vec())).await;
    commit(
        &writer,
        "quicksilver",
        "infrastructure",
        Operation::Set(b"one".to_vec()),
    )
    .await;
    let local = Arc::new(MemoryEngine::new("consumer"));
    let session = Session::start(peers(), vec![a_server.address.clone()], targets(&local)).unwrap();
    caught_up(&session, 1).await;
    until("the idle sibling to follow", || {
        let (followed, _) = b.sibling_interests();
        followed.iter().any(|f| f.dataset == "auth")
            && followed.iter().any(|f| f.dataset == "quicksilver")
            && source_hub.requests("auth").0 == 2
            && source_hub.requests("quicksilver").0 == 2
    })
    .await;
    assert!(b.interests().is_empty(), "what it learned is not its own");

    // A subscriber arriving from another relay finds the sibling warm.
    let upstream = source_hub.requests("auth");
    commit(&writer, "auth", "keys", Operation::Set(b"two".to_vec())).await;
    let (tx, mut stream) = hello(
        &b_server.address,
        pb::Hello {
            tier: 0,
            moved: true,
            ..Default::default()
        },
    )
    .await;
    tx.send(request(pb::relay_request::Kind::Follow(pb::Follow {
        dataset: "auth".into(),
        namespace: "keys".into(),
        from: 2,
        span: None,
        from_namespaces: Default::default(),
        ..Default::default()
    })))
    .await
    .unwrap();
    let through = loop {
        if let pb::relay_frame::Kind::Delivery(delivery) = frame(&mut stream).await {
            break delivery.through;
        }
    };
    assert_eq!(through, 2);
    tx.send(request(pb::relay_request::Kind::Ack(pb::Ack {
        dataset: "auth".into(),
        namespace: "keys".into(),
        applied: through,
        span: None,
    })))
    .await
    .unwrap();
    let metrics = admin_get(&admin, "/metrics").await;
    assert_eq!(
        sample(
            &metrics,
            "bedrock_relay_events_out_total",
            &["dataset=\"auth\""]
        )
        .as_deref(),
        Some("1")
    );
    // Served from the sibling's existing follow: no new upstream request.
    assert_eq!(source_hub.requests("auth"), upstream);
    assert_eq!(b.requests("auth"), (1, 0));
    assert!(!b.interests().is_empty());

    // With both subscribers gone, neither sibling keeps the other's interest alive.
    drop((tx, stream));
    session.stop().await;
    let idle = |hub: &Hub| {
        let (namespaces, datasets) = hub.desired();
        namespaces.is_empty() && datasets.is_empty()
    };
    until("both siblings to drop the follows", || idle(&a) && idle(&b)).await;
    for task in [a_task, b_task, a_watch, b_watch] {
        task.abort();
    }
    writer.close().await.unwrap();
}

#[tokio::test]
async fn lag_and_event_metrics_are_reported_at_every_tier() {
    use bedrock_lib::relays::metrics;
    let writer = writer().await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17901).await;
    let clock = || 1_700_000_000_250;
    let top = relay("top", 3, &source.address).with_clock(clock);
    let top_admin = Admin::new();
    metrics::register(&top_admin, &top, "region", "c1");
    let top_task = top.start();
    let top_server = serve(top, 17902).await;
    let cell = relay("cell", 1, &top_server.address).with_clock(clock);
    let cell_admin = Admin::new();
    metrics::register(&cell_admin, &cell, "cell", "c1");
    let cell_task = cell.start();
    let cell_server = serve(cell, 17903).await;
    for value in [b"one".as_slice(), b"two"] {
        commit(
            &writer,
            "quicksilver",
            "infrastructure",
            Operation::Set(value.to_vec()),
        )
        .await;
        commit(&writer, "auth", "keys", Operation::Set(value.to_vec())).await;
    }
    let local = Arc::new(MemoryEngine::new("consumer"));
    let session =
        Session::start(peers(), vec![cell_server.address.clone()], targets(&local)).unwrap();
    caught_up(&session, 2).await;

    for (admin, tier) in [(&top_admin, "region"), (&cell_admin, "cell")] {
        let metrics = admin_get(admin, "/metrics").await;
        let labels = [
            &format!("tier=\"{tier}\"") as &str,
            "dataset=\"quicksilver\"",
        ];
        assert_eq!(
            sample(&metrics, "bedrock_relay_lag_seconds_count", &labels).as_deref(),
            Some("2"),
            "{metrics}"
        );
        assert_eq!(
            sample(&metrics, "bedrock_relay_lag_seconds_sum", &labels).as_deref(),
            Some("0.5"),
            "{metrics}"
        );
        assert_eq!(
            sample(&metrics, "bedrock_relay_events_in_total", &labels).as_deref(),
            Some("2"),
            "{metrics}"
        );
        let events_out: u64 = sample(&metrics, "bedrock_relay_events_out_total", &labels)
            .unwrap_or_else(|| panic!("missing bedrock_relay_events_out_total:\n{metrics}"))
            .parse()
            .unwrap();
        assert!(events_out >= 2, "{metrics}");
    }
    drop(session);
    top_task.abort();
    cell_task.abort();
    writer.close().await.unwrap();
}

#[tokio::test]
async fn quarantined_dataset_rebuilds_from_a_verified_bootstrap_while_the_other_keeps_applying() {
    use bedrock_lib::health::storage::{State, StorageHealth};
    use bedrock_lib::storage::{ErrorContext, StorageError};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    static CLOCK: AtomicU64 = AtomicU64::new(1000);
    let writer = Writer::open(
        || CLOCK.load(Ordering::SeqCst),
        Persistence {
            factory: Arc::new(MemoryFactory::default()),
            retention: Retention {
                event_retention_ms: 1,
                retry_retention_ms: 1000,
            },
            metrics: PersistenceMetrics::default(),
        },
    )
    .await
    .unwrap();
    commit(
        &writer,
        "quicksilver",
        "infrastructure",
        Operation::Set(b"configuration".to_vec()),
    )
    .await;
    commit(
        &writer,
        "auth",
        "keys",
        Operation::Set(b"credential".to_vec()),
    )
    .await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 18001).await;
    let cell = relay("cell", 1, &source.address);
    let cell_task = cell.start();
    let cell = serve(cell, 18002).await;

    let admin = Admin::new();
    let health = StorageHealth::new(&admin);
    let raw: BTreeMap<&'static str, Arc<MemoryEngine>> = BTreeMap::from([
        ("quicksilver", Arc::new(MemoryEngine::new("quicksilver"))),
        ("auth", Arc::new(MemoryEngine::new("auth"))),
    ]);
    let replication: BTreeMap<&'static str, Arc<dyn StorageEngine>> = raw
        .iter()
        .map(|(dataset, engine)| {
            (
                *dataset,
                health.wrap_replication(dataset, "engine", engine.clone()),
            )
        })
        .collect();
    let mut targets = targets(&raw["auth"]);
    for target in &mut targets {
        target.engine = replication[target.selection.dataset.as_str()].clone();
    }
    let session = Session::start(peers(), vec![cell.address.clone()], targets).unwrap();
    caught_up(&session, 1).await;

    // While auth's storage is damaged its key is deleted and the history that carried the delete expires.
    commit(&writer, "auth", "keys", Operation::Delete).await;
    CLOCK.store(2000, Ordering::SeqCst);
    writer.cleanup("auth", "keys").await.unwrap();
    health.report(
        "auth",
        "engine",
        &StorageError::Corruption(ErrorContext {
            engine: "test",
            instance: "auth".into(),
            file: None,
            partition: None,
            detail: "bad block".into(),
        }),
    );
    raw["auth"].put(b"a/ghost", b"leftover").unwrap();
    let rebuilding = bedrock_lib::reconciliation::rebuild::start(
        &bedrock_lib::reconciliation::Metrics::new(&admin),
        &health,
        &session,
        "engine",
        &replication,
        1,
    );
    commit(
        &writer,
        "quicksilver",
        "infrastructure",
        Operation::Set(b"rotated".to_vec()),
    )
    .await;
    tokio::time::timeout(
        DEADLINE,
        session.wait_for("quicksilver", "infrastructure", 2),
    )
    .await
    .expect("the healthy dataset keeps applying during the rebuild");
    tokio::time::timeout(DEADLINE, async {
        while health.state("auth", "engine") != Some(State::Healthy) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("auth was not rebuilt: {:?}", session.error()));
    rebuilding.abort();

    let auth = health.wrap("auth", "engine", raw["auth"].clone());
    assert_eq!(
        auth.get(b"a/key").unwrap(),
        None,
        "the expired delete stays applied"
    );
    assert_eq!(
        auth.get(b"a/ghost").unwrap(),
        None,
        "the damaged instance was recreated"
    );
    session.wait_for("auth", "keys", 2).await;
    assert_eq!(
        raw["quicksilver"].get(b"q/key").unwrap(),
        Some(b"rotated".to_vec())
    );
    assert_eq!(health.state("quicksilver", "engine"), Some(State::Healthy));
    drop(session);
    cell_task.abort();
    writer.close().await.unwrap();
}

/// #224: a relay that has only its replay log says so, and the cell relay below it reports no member ready until the
/// writer's head came through.
#[tokio::test]
async fn a_cell_relay_reports_ready_only_against_the_writers_head_through_two_tiers() {
    let writer = writer().await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 17801).await;
    let log = Replay::open(Arc::new(MemoryEngine::new("top")), ReplayConfig::default()).unwrap();
    for sequence in 1..=5 {
        let operation = Operation::Set(vec![sequence as u8]);
        assert_eq!(commit(&writer, "auth", "keys", operation).await, sequence);
    }
    for event in writer.log().read("auth", "keys", 1, 3).await.unwrap() {
        log.append(&event, 1_700_000_000_000).unwrap();
    }
    let top = Hub::relay(
        "top".into(),
        3,
        peers(),
        vec![source.address.clone()],
        Vec::new(),
        Some(Arc::new(log)),
    );
    // Its upstream loop is not started yet: it serves its log, which ends at 3, and has not heard the writer.
    let top_server = serve(top.clone(), 17802).await;
    let cell = relay("cell", 1, &top_server.address);
    let cell_task = cell.start();
    let cell_server = serve(cell.clone(), 17803).await;
    let node = pb::Member {
        node_id: "n1".into(),
        service: "quicksilver".into(),
        cell: "eu-1a".into(),
        ..Default::default()
    };
    let hello_member = pb::Hello {
        member: Some(node),
        ..Default::default()
    };
    let (tx, mut stream) = hello(&cell_server.address, hello_member).await;
    let member = ("quicksilver".to_string(), "n1".to_string());
    // `cdn` is not followed here; `quicksilver` has a namespace nobody ever wrote.
    for dataset in ["auth", "quicksilver"] {
        let whole = pb::Span { start: 0, end: 0 };
        cell.push_ranges(
            &member,
            pb::Ranges {
                dataset: dataset.into(),
                revision: 1,
                spans: vec![whole],
                ..Default::default()
            },
        );
        tx.send(request(pb::relay_request::Kind::Follow(pb::Follow {
            dataset: dataset.into(),
            span: Some(whole),
            ..Default::default()
        })))
        .await
        .unwrap();
        tx.send(request(pb::relay_request::Kind::Ranges(pb::RangesAck {
            dataset: dataset.into(),
            revision: 1,
            ..Default::default()
        })))
        .await
        .unwrap();
    }
    let applied = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let reader = tokio::spawn({
        let applied = applied.clone();
        async move {
            while let Ok(Some(frame)) = stream.message().await {
                if let Some(pb::relay_frame::Kind::Delivery(d)) = frame.kind {
                    applied.store(d.through, std::sync::atomic::Ordering::SeqCst);
                    let ack = pb::relay_request::Kind::Ack(pb::Ack {
                        dataset: d.dataset,
                        namespace: d.namespace,
                        applied: d.through,
                        span: d.span,
                    });
                    tx.send(request(ack)).await.unwrap();
                }
            }
        }
    });
    let at = |revision| applied.load(std::sync::atomic::Ordering::SeqCst) == revision;
    until("the top's log", || at(3)).await;
    for _ in 0..30 {
        assert!(cell.ready().is_empty(), "nobody heard the writer's head");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let top_task = top.start();
    until("both datasets ready", || {
        let ready = cell.ready();
        assert!(at(5) || !ready.contains_key(&(member.clone(), "auth".to_string())));
        ready.len() == 2
    })
    .await;
    reader.abort();
    top_task.abort();
    cell_task.abort();
    writer.close().await.unwrap();
}

/// Asks the relay at `address` for a baseline and returns the first recovery frame: a bootstrap chunk or an error.
async fn recover(address: &str) -> pb::relay_frame::Kind {
    let (tx, mut stream) = raw(address, 0).await;
    let recover = pb::relay_request::Kind::Recover(pb::Recover {
        follow: Some(pb::Follow {
            dataset: "auth".into(),
            namespace: "keys".into(),
            ..Default::default()
        }),
        forwarded: false,
    });
    tx.send(request(recover)).await.unwrap();
    loop {
        match frame(&mut stream).await {
            kind @ (pb::relay_frame::Kind::Bootstrap(_) | pb::relay_frame::Kind::Error(_)) => {
                return kind;
            }
            _ => {}
        }
    }
}

fn bare(tier: u32, upstreams: &[&str], siblings: &[&str]) -> Hub {
    let owned = |addresses: &[&str]| addresses.iter().map(|a| a.to_string()).collect();
    let id = format!("{tier} {upstreams:?} {siblings:?}");
    Hub::relay(id, tier, peers(), owned(upstreams), owned(siblings), None)
}

/// #278: only the relay a recovery entered asks its siblings. Every relay asked its own, so with the writer gone a recovery
/// walked every path through them.
#[cfg(madsim)]
#[tokio::test]
async fn a_failing_recovery_takes_each_path_up_once() {
    const CELL: [&str; 3] = ["127.0.0.1:18301", "127.0.0.1:18302", "127.0.0.1:18303"];
    const REGION: [&str; 2] = ["127.0.0.1:18304", "127.0.0.1:18305"];
    let mut hubs = Vec::new();
    let mut servers = Vec::new();
    for (port, address) in (18301..).zip(CELL.iter().chain(&REGION)) {
        let siblings = |all: &[&'static str]| -> Vec<_> {
            all.iter().filter(|a| *a != address).copied().collect()
        };
        let hub = if CELL.contains(address) {
            bare(1, &REGION, &siblings(&CELL))
        } else {
            bare(3, &["127.0.0.1:18399"], &siblings(&REGION))
        };
        hubs.push(hub.clone());
        servers.push(serve(hub, port).await);
    }
    let pb::relay_frame::Kind::Error(error) = recover(CELL[0]).await else {
        panic!("recovered without a writer");
    };
    assert_eq!(error.code, tonic::Code::Unavailable as u32, "{error:?}");
    // The client asks the first. It asks both siblings, and all three ask both region relays.
    let asked: Vec<_> = hubs.iter().map(|hub| hub.requests("auth").1).collect();
    assert_eq!(asked, [1, 1, 1, 3, 3]);
}

#[tokio::test]
async fn a_recovery_succeeds_through_the_one_sibling_that_reaches_the_tier_above() {
    let writer = writer().await;
    commit(&writer, "auth", "keys", Operation::Set(b"one".to_vec())).await;
    let source = serve(Hub::writer("writer".into(), writer.clone(), peers()), 18311).await;
    let top = serve(bare(3, &[&source.address], &[]), 18312).await;
    let sibling = serve(bare(1, &[&top.address], &[]), 18313).await;
    let cell = serve(bare(1, &[], &[&sibling.address]), 18314).await;
    let kind = recover(&cell.address).await;
    assert!(
        matches!(kind, pb::relay_frame::Kind::Bootstrap(_)),
        "{kind:?}"
    );
    writer.close().await.unwrap();
}

/// #278: nothing else stops a recovery from going around relays configured as each other's upstreams.
#[tokio::test]
async fn a_recovery_refuses_an_upstream_that_is_not_in_a_higher_tier() {
    for (port, tier) in [(18321, 1), (18323, 3)] {
        let lower = bare(tier, &[], &[]);
        let upstream = serve(lower.clone(), port).await;
        let relay = serve(bare(3, &[&upstream.address], &[]), port + 1).await;
        let pb::relay_frame::Kind::Error(error) = recover(&relay.address).await else {
            panic!("recovered from tier {tier}");
        };
        assert_eq!(error.code, tonic::Code::FailedPrecondition as u32);
        assert_eq!(lower.requests("auth").1, 0, "it must not be asked");
    }
}
