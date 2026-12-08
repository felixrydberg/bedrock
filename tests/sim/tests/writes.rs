//! B-09 acceptance over the real write path: concurrent HTTP writes, some retried with the same idempotency key, commit
//! once each with gap-free sequences per namespace and reach a stream subscriber in order. Runs over real sockets in
//! normal builds and simulated under `--cfg madsim`. Restarts and a second writer are covered next to the writer.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::relays::Hub;
use bedrock_lib::relays::client::{Selection, Session, Target};
use bedrock_lib::replication::pb;
use bedrock_lib::storage::{
    KeyRange, Scan, Snapshot, StorageEngine, StorageResult, StorageStats, WriteBatch, WriteOp,
};

use bedrock_lib::storage::memory::MemoryEngine;

use bedrock_lib::admin::Admin;
use bedrock_lib::transport::Peers;
use http_body_util::{BodyExt, Full};
use hyper::StatusCode;
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use prost::Message;
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Two streams with distinct namespaces, so records stay keyed by namespace.
const STREAMS: [(&str, &str); 2] = [("cdn", "deployments"), ("quicksilver", "infrastructure")];
fn dataset(namespace: &str) -> &'static str {
    STREAMS.iter().find(|(_, n)| *n == namespace).unwrap().0
}
const WRITES: usize = 200;
const WRITE_TOKEN: &str = "test-writer-token";
const AUTHORIZATION: &str = "Bearer test-writer-token";

/// Records successful commits together with their selector-scoped revisions.
struct Recorded {
    engine: MemoryEngine,
    batches: Mutex<Vec<WriteBatch>>,
}
impl Recorded {
    fn new() -> Self {
        Self {
            engine: MemoryEngine::new("cdn"),
            batches: Mutex::default(),
        }
    }
    fn operations(&self, namespace: &str) -> Vec<WriteOp> {
        let prefix = [namespace.as_bytes(), b"\0"].concat();
        self.batches
            .lock()
            .unwrap()
            .iter()
            .flat_map(|b| b.ops.iter())
            .filter(|op| match op {
                WriteOp::Put { key, .. } | WriteOp::Delete { key } => key.starts_with(&prefix),
                WriteOp::DeleteRange(_) => false,
            })
            .cloned()
            .collect()
    }
}
impl StorageEngine for Recorded {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.engine.get(key)
    }
    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        self.engine.scan(range)
    }
    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        self.engine.write(batch.clone())?;
        self.batches.lock().unwrap().push(batch);
        Ok(())
    }
    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.engine.revision(name)
    }
    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
        self.engine.snapshot()
    }
    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
        self.engine.restore(from)
    }
    fn stats(&self) -> StorageResult<StorageStats> {
        self.engine.stats()
    }
    fn disk_usage(&self) -> StorageResult<u64> {
        self.engine.disk_usage()
    }
    fn health(&self) -> StorageResult<()> {
        self.engine.health()
    }
}

/// One request on its own connection.
async fn send(
    api: SocketAddr,
    method: &str,
    path: &str,
    idempotency_key: &str,
    body: String,
    authorization: &[&str],
) -> (StatusCode, String) {
    send_bytes(
        api,
        method,
        path,
        idempotency_key,
        body.into(),
        authorization,
    )
    .await
}

async fn send_bytes(
    api: SocketAddr,
    method: &str,
    path: &str,
    idempotency_key: &str,
    body: Bytes,
    authorization: &[&str],
) -> (StatusCode, String) {
    let stream = TcpStream::connect(api).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    let mut request = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", "api")
        .header("idempotency-key", idempotency_key);
    for value in authorization {
        request = request.header("authorization", *value);
    }
    let request = request.body(Full::new(body)).unwrap();
    let response = sender.send_request(request).await.unwrap();
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED {
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

/// The client side; `api` serves writes and `replication` serves the committed log.
async fn scenario(api: SocketAddr, replication: String) {
    let peers = Arc::new(Peers::new(&Admin::new()));
    let applied = Arc::new(Recorded::new());
    let subscription = Session::start(
        peers,
        vec![replication],
        STREAMS
            .into_iter()
            .map(|(dataset, namespace)| Target {
                selection: Selection {
                    dataset: dataset.into(),
                    namespace: namespace.into(),
                },
                engine: applied.clone(),
                prefix: [namespace.as_bytes(), b"\0"].concat(),
                span: None,
            })
            .collect(),
    )
    .unwrap();

    for method in ["PUT", "DELETE"] {
        for authorization in [
            vec![],
            vec!["Bearer wrong-token"],
            vec!["Bearer test-writer-token-extra"],
            vec!["Basic test-writer-token"],
            vec!["Bearer"],
            vec!["Bearer "],
            vec![AUTHORIZATION, "Bearer wrong-token"],
            vec!["Bearer wrong-token", AUTHORIZATION],
        ] {
            let (status, _) = send(
                api,
                method,
                "/v1/cdn/deployments/key/0",
                "w0",
                "unauthorized".into(),
                &authorization,
            )
            .await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {authorization:?}"
            );
        }
    }

    let (status, _) = send(
        api,
        "PUT",
        "/v1/cdn/deployments/key/0",
        "",
        String::new(),
        &[AUTHORIZATION],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let writes: Vec<_> = (0..WRITES)
        .map(|i| {
            tokio::spawn(async move {
                let (dataset, namespace) = STREAMS[i % 2];
                let (method, body) = if i % 7 == 0 {
                    ("DELETE", String::new())
                } else {
                    ("PUT", i.to_string())
                };
                let path = format!("/v1/{dataset}/{namespace}/key/{}", i % 5);
                let (status, sequence) = send(
                    api,
                    method,
                    &path,
                    &format!("w{i}"),
                    body.clone(),
                    &[AUTHORIZATION],
                )
                .await;
                assert_eq!(status, StatusCode::OK, "{sequence}");
                if i % 10 == 0 {
                    let retried = send(
                        api,
                        method,
                        &path,
                        &format!("w{i}"),
                        body,
                        &["bEaReR test-writer-token"],
                    )
                    .await;
                    assert_eq!(retried, (StatusCode::OK, sequence.clone()), "retry of w{i}");
                }
                (namespace, sequence.parse::<u64>().unwrap(), i)
            })
        })
        .collect();
    let mut acked = BTreeMap::<&str, BTreeMap<u64, usize>>::new();
    for write in writes {
        let (namespace, sequence, i) = write.await.unwrap();
        let previous = acked.entry(namespace).or_default().insert(sequence, i);
        assert_eq!(
            previous, None,
            "{namespace} sequence {sequence} acknowledged twice"
        );
    }

    // A committed idempotency key still requires authorization on every retry.
    let (status, _) = send(
        api,
        "DELETE",
        "/v1/cdn/deployments/key/0",
        "w0",
        String::new(),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    for (namespace, acked) in &acked {
        let head = acked.len() as u64;
        assert_eq!(
            acked.keys().copied().collect::<Vec<_>>(),
            (1..=head).collect::<Vec<_>>()
        );
        timeout(
            Duration::from_secs(30),
            subscription.wait_for(dataset(namespace), namespace, head),
        )
        .await
        .unwrap_or_else(|_| panic!("{namespace} did not reach {head}"));
        let expected: Vec<_> = acked
            .values()
            .map(|i| {
                let key = format!("{namespace}\0key/{}", i % 5).into_bytes();
                if i % 7 == 0 {
                    WriteOp::Delete { key }
                } else {
                    WriteOp::Put {
                        key,
                        value: i.to_string().into_bytes(),
                    }
                }
            })
            .collect();
        assert_eq!(
            applied.operations(namespace),
            expected,
            "{namespace}: committed content/order"
        );
        for batch in applied
            .batches
            .lock()
            .unwrap()
            .iter()
            .filter(|batch| !batch.ops.is_empty())
        {
            assert!(
                batch
                    .revisions
                    .keys()
                    .any(|name| name.starts_with("relay:cursor:")),
                "data committed without selector cursor"
            );
        }
    }

    // #76 / B-09c: a bulk commits its keys as one revision, which subscribers apply in one batch.
    let head = acked["deployments"].len() as u64;
    let changes = (0..3)
        .map(|i| pb::Change {
            key: format!("bulk/{i}").into_bytes(),
            value: (i != 1).then(|| vec![i]),
        })
        .collect();
    let body = Bytes::from(pb::Bulk { changes }.encode_to_vec());
    let bulk = |body| {
        send_bytes(
            api,
            "POST",
            "/v1/cdn/deployments",
            "bulk",
            body,
            &[AUTHORIZATION],
        )
    };
    let committed = bulk(body.clone()).await;
    assert_eq!(committed, (StatusCode::OK, (head + 1).to_string()));
    assert_eq!(bulk(body).await, committed, "a retried bulk applies once");
    let oversized = Bytes::from(vec![0; bedrock_lib::node::DEFAULT_BULK_MAX_BYTES + 1]);
    assert_eq!(bulk(oversized).await.0, StatusCode::PAYLOAD_TOO_LARGE);
    let (status, _) = send_bytes(
        api,
        "POST",
        "/v1/cdn/deployments",
        "empty",
        Bytes::new(),
        &[AUTHORIZATION],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "an empty bulk");
    timeout(
        Duration::from_secs(30),
        subscription.wait_for("cdn", "deployments", head + 1),
    )
    .await
    .expect("the bulk reaches the subscriber");
    let last = applied
        .batches
        .lock()
        .unwrap()
        .iter()
        .rfind(|b| !b.ops.is_empty())
        .expect("the bulk's batch")
        .ops
        .clone();
    assert_eq!(
        last,
        [
            WriteOp::Put {
                key: b"deployments\0bulk/0".to_vec(),
                value: vec![0]
            },
            WriteOp::Delete {
                key: b"deployments\0bulk/1".to_vec()
            },
            WriteOp::Put {
                key: b"deployments\0bulk/2".to_vec(),
                value: vec![2]
            },
        ]
    );
    subscription.stop().await;
}

async fn open_writer() -> Arc<bedrock_lib::replication::writer::Writer> {
    use bedrock_lib::replication::materialized::Retention;
    use bedrock_lib::replication::writer::{Persistence, PersistenceMetrics, Writer};
    use bedrock_lib::storage::sim::MemoryFactory;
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

#[cfg(not(madsim))]
#[tokio::test(flavor = "multi_thread")]
async fn http_writes_commit_once_and_reach_subscribers_in_order() {
    use tokio::net::TcpListener;

    let writer = open_writer().await;
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = http.local_addr().unwrap();
    tokio::spawn(bedrock_lib::http::serve(
        http,
        bedrock_api::app(
            writer.clone(),
            WRITE_TOKEN.into(),
            bedrock_lib::node::DEFAULT_BULK_MAX_BYTES,
            unlimited(),
        )
        .unwrap(),
        None,
        None,
    ));
    let grpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replication = grpc.local_addr().unwrap().to_string();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(pb::relay_server::RelayServer::new(Hub::writer(
                "writer".into(),
                writer.clone(),
                Arc::new(Peers::new(&Admin::new())),
            )))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(grpc)),
    );
    scenario(api, replication).await;
    let (status, sequence) = send(
        api,
        "PUT",
        "/v1/kv/customer/key",
        "customer-write",
        "value".into(),
        &[AUTHORIZATION],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(sequence.contains("KV actor API"));
    assert_eq!(
        writer
            .bootstrap("kv", "customer")
            .await
            .unwrap()
            .values
            .get(b"key".as_slice()),
        None
    );
    writer.close().await.unwrap();
}

#[cfg(madsim)]
#[madsim::test]
async fn http_writes_commit_once_and_reach_subscribers_in_order() {
    simulated().await;
}

#[cfg(madsim)]
async fn simulated() {
    use tokio::net::TcpListener;

    let handle = madsim::runtime::Handle::current();
    let api: SocketAddr = "10.0.0.2:7002".parse().unwrap();
    let replication: SocketAddr = "10.0.0.2:7000".parse().unwrap();
    handle
        .create_node()
        .name("api")
        .ip(api.ip())
        .build()
        .spawn(async move {
            let writer = open_writer().await;
            let http = TcpListener::bind(api).await.unwrap();
            tokio::spawn(bedrock_lib::http::serve(
                http,
                bedrock_api::app(
                    writer.clone(),
                    WRITE_TOKEN.into(),
                    bedrock_lib::node::DEFAULT_BULK_MAX_BYTES,
                    unlimited(),
                )
                .unwrap(),
                None,
                None,
            ));
            tonic::transport::Server::builder()
                .add_service(pb::relay_server::RelayServer::new(Hub::writer(
                    "writer".into(),
                    writer.clone(),
                    Arc::new(Peers::new(&Admin::new())),
                )))
                .serve(replication)
                .await
                .unwrap();
        });
    handle
        .create_node()
        .name("client")
        .ip("10.0.0.1".parse().unwrap())
        .build()
        .spawn(async move {
            // Let the api bind first.
            tokio::time::sleep(Duration::from_millis(10)).await;
            scenario(api, replication.to_string()).await;
        })
        .await
        .unwrap();
}

/// A write API without rate limits.
fn unlimited() -> Arc<bedrock_lib::ratelimit::Limiter> {
    let metrics = bedrock_lib::ratelimit::Metrics::new(&Admin::new());
    Arc::new(bedrock_lib::ratelimit::Limiter::new(&metrics, "api", &[]))
}
