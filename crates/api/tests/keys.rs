#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::http::StatusCode;
use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::crypto::KeyProvider;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::http::{send, serve};
use bedrock_lib::node::KeysConfig;
use bedrock_lib::replication::materialized;
use bedrock_lib::replication::pb;
use bedrock_lib::replication::writer::{Group, Persistence, Settings, Writer};
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::MemoryFactory;
use bedrock_lib::transport::Peers;
use http_body_util::Full;
use prost::Message;
use tokio::net::TcpListener;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

struct FactoryHolder {
    factory: Arc<MemoryFactory>,
}

#[tonic::async_trait]
impl pb::reads_server::Reads for FactoryHolder {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        let req = request.into_inner();
        let revision = materialized::state(&*self.factory, &req.dataset, &req.namespace)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?
            .map_or(0, |s| s.sequence);
        if revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        let value = if let Some(reader) = self
            .factory
            .open_reader(&req.dataset, &req.namespace)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?
        {
            let mut prefixed = Vec::with_capacity(1 + req.key.len());
            prefixed.push(b'v');
            prefixed.extend_from_slice(&req.key);
            let value = reader
                .get(&prefixed)
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            let _ = reader.close().await;
            value
        } else {
            None
        };
        Ok(Response::new(pb::GetReply { revision, value }))
    }

    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListReply>, Status> {
        let req = request.into_inner();
        let revision = materialized::state(&*self.factory, &req.dataset, &req.namespace)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?
            .map_or(0, |s| s.sequence);
        if revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        let mut prefix = Vec::with_capacity(1 + req.prefix.len());
        prefix.push(b'v');
        prefix.extend_from_slice(&req.prefix);
        let after = (!req.start_after.is_empty()).then(|| {
            let mut key = Vec::with_capacity(1 + req.start_after.len());
            key.push(b'v');
            key.extend_from_slice(&req.start_after);
            key
        });
        let limit = if req.limit == 0 {
            1000
        } else {
            req.limit as usize
        };
        let (entries, more) = if let Some(reader) = self
            .factory
            .open_reader(&req.dataset, &req.namespace)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?
        {
            let rows = reader
                .scan(&prefix, after.as_deref(), limit + 1)
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            let _ = reader.close().await;
            let more = rows.len() > limit;
            let entries = rows
                .into_iter()
                .take(limit)
                .map(|(key, value)| pb::StateEntry {
                    key: key[1..].to_vec(),
                    value,
                })
                .collect();
            (entries, more)
        } else {
            (Vec::new(), false)
        };
        Ok(Response::new(pb::ListReply {
            revision,
            entries,
            more,
        }))
    }
}

type Frames = Pin<Box<dyn Stream<Item = Result<pb::RelayFrame, Status>> + Send>>;

#[derive(Clone)]
struct StaticRelay {
    table: pb::RoutesReply,
}

#[tonic::async_trait]
impl pb::relay_server::Relay for StaticRelay {
    type SessionStream = Frames;

    async fn session(
        &self,
        _: Request<Streaming<pb::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        Err(Status::unimplemented("routes only"))
    }

    async fn routes(
        &self,
        _: Request<pb::RoutesRequest>,
    ) -> Result<Response<pb::RoutesReply>, Status> {
        Ok(Response::new(self.table.clone()))
    }

    async fn cells(
        &self,
        _: Request<pb::CellsRequest>,
    ) -> Result<Response<pb::CellsReply>, Status> {
        Err(Status::unimplemented("routes only"))
    }
}

async fn serve_grpc(router: tonic::transport::server::Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(
        router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    address
}

fn routes_reply(holder_addr: &str) -> pb::RoutesReply {
    let range = pb::Range {
        owners: vec![pb::range::Owner {
            generation: 0,
            node_id: "qs-1".into(),
            state: pb::range::owner::State::Ready as i32,
        }],
    };
    let member = pb::Member {
        node_id: "qs-1".into(),
        service: QUICKSILVER.into(),
        cell: "c1".into(),
        address: holder_addr.into(),
        datasets: vec![QUICKSILVER.into()],
        ..Default::default()
    };
    pb::RoutesReply {
        current: true,
        revision: 1,
        entries: vec![
            pb::StateEntry {
                key: format!("range/{QUICKSILVER}/{:016x}", 0u64).into_bytes(),
                value: range.encode_to_vec(),
            },
            pb::StateEntry {
                key: b"qs-1".to_vec(),
                value: member.encode_to_vec(),
            },
        ],
        cell: "c1".into(),
    }
}

async fn setup_server() -> (String, Arc<MemoryFactory>, Arc<SimKeyProvider>) {
    let factory = Arc::new(MemoryFactory::default());
    let writer = Writer::open(
        || 0,
        Persistence {
            factory: factory.clone(),
            retention: Default::default(),
            metrics: Default::default(),
        },
    )
    .await
    .unwrap();

    let holder_addr = serve_grpc(tonic::transport::Server::builder().add_service(
        pb::reads_server::ReadsServer::new(FactoryHolder {
            factory: factory.clone(),
        }),
    ))
    .await;
    let relay_addr = serve_grpc(tonic::transport::Server::builder().add_service(
        pb::relay_server::RelayServer::new(StaticRelay {
            table: routes_reply(&holder_addr),
        }),
    ))
    .await;

    let admin = Admin::new();
    let client = Arc::new(Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        vec![relay_addr],
        String::new(),
    ));
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-east-1"));
    let mut providers: BTreeMap<String, Arc<dyn KeyProvider>> = BTreeMap::new();
    providers.insert("us-east-1".to_owned(), provider.clone());
    let keys = KeysConfig {
        client,
        providers: Arc::new(RegionKeyProviders::from(providers)),
    };
    (spawn_control(writer, keys).await, factory, provider)
}

async fn spawn_control(writer: Arc<Writer>, keys: KeysConfig) -> String {
    let router = bedrock_api::control(writer, "control-secret", keys).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(serve(listener, router, None, None));
    addr
}

async fn call(
    addr: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (StatusCode, serde_json::Value) {
    let mut builder = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", addr);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    let bytes = body.map(|s| Bytes::from(s.to_owned())).unwrap_or_default();
    let req = builder.body(Full::new(bytes)).unwrap();
    let (status, resp_body) = send(addr, None, req, Duration::from_secs(5)).await.unwrap();
    let json = serde_json::from_slice(&resp_body).unwrap_or(serde_json::Value::Null);
    (status, json)
}

#[tokio::test]
async fn bearer_auth_required_on_key_routes() {
    let (addr, _, _) = setup_server().await;
    let (status, _) = call(
        &addr,
        "GET",
        "/control/tenants/t1/keys/us-east-1",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = call(
        &addr,
        "GET",
        "/control/tenants/t1/keys/us-east-1",
        Some("wrong-token"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = call(
        &addr,
        "GET",
        "/control/tenants/t1/keys/us-east-1",
        Some("control-secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn tenant_key_control_lifecycle_and_no_plaintext_exposure() {
    let (addr, factory, provider) = setup_server().await;
    let token = Some("control-secret");

    // Unauthenticated rejected on key endpoints.
    let (status, _) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/us-east-1",
        None,
        Some(r#"{"kek_ref":"sim://us-east-1/k1"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Missing key returns 404.
    let (status, _) = call(
        &addr,
        "GET",
        "/control/tenants/t1/keys/us-east-1",
        token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Missing provider region returns 400.
    let (status, _) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/ap-south-1",
        token,
        Some(r#"{"kek_ref":"sim://ap-south-1/k1"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Wrong region KEK returns 403 RegionDenied.
    let (status, _) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/us-east-1",
        token,
        Some(r#"{"kek_ref":"sim://eu-west-1/k1"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Invalid body returns 400.
    let (status, _) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/us-east-1",
        token,
        Some(r#"{"kek_ref":""}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Provision succeeds.
    let (status, body) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/us-east-1",
        token,
        Some(r#"{"kek_ref":"sim://us-east-1/k1"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["tenant_id"], "t1");
    assert_eq!(body["region"], "us-east-1");
    assert_eq!(body["active_version"], 1);
    assert_eq!(body["state"], "active");
    assert_eq!(body["versions"].as_array().unwrap().len(), 1);
    assert_eq!(body["versions"][0]["key_version"], 1);
    assert_eq!(body["versions"][0]["kek_ref"], "sim://us-east-1/k1");
    assert!(body["versions"][0]["wrapped_dek_len"].as_u64().unwrap() > 0);
    assert!(body["versions"][0].get("wrapped_dek").is_none());
    assert!(body["versions"][0].get("dek").is_none());

    // GET returns the same metadata.
    let (status, got) = call(
        &addr,
        "GET",
        "/control/tenants/t1/keys/us-east-1",
        token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(got, body);

    // Rotate KEK to k2.
    let (status, rotated_kek) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/us-east-1/rotate-kek",
        token,
        Some(r#"{"kek_ref":"sim://us-east-1/k2"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rotated_kek["active_version"], 1);
    assert_eq!(rotated_kek["versions"][0]["kek_ref"], "sim://us-east-1/k2");

    // Rotate DEK -> active_version becomes 2 while retaining version 1.
    let (status, rotated_dek) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/us-east-1/rotate-dek",
        token,
        Some(r#"{"kek_ref":"sim://us-east-1/k2"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rotated_dek["active_version"], 2);
    assert_eq!(rotated_dek["versions"].as_array().unwrap().len(), 2);
    assert_eq!(rotated_dek["versions"][1]["key_version"], 2);
    assert!(rotated_dek["versions"][1].get("wrapped_dek").is_none());
    assert!(rotated_dek["versions"][1].get("dek").is_none());

    // Revoke succeeds and subsequent mutations return 409 Conflict.
    let (status, revoked) = call(
        &addr,
        "POST",
        "/control/tenants/t1/keys/us-east-1/revoke",
        token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(revoked["state"], "revoked");

    for (path, body) in [
        (
            "/control/tenants/t1/keys/us-east-1",
            Some(r#"{"kek_ref":"sim://us-east-1/k2"}"#),
        ),
        (
            "/control/tenants/t1/keys/us-east-1/rotate-kek",
            Some(r#"{"kek_ref":"sim://us-east-1/k2"}"#),
        ),
        (
            "/control/tenants/t1/keys/us-east-1/rotate-dek",
            Some(r#"{"kek_ref":"sim://us-east-1/k2"}"#),
        ),
    ] {
        let (status, _) = call(&addr, "POST", path, token, body).await;
        assert_eq!(status, StatusCode::CONFLICT, "{path}");
    }

    // Revoke unknown tenant returns 404.
    let (status, _) = call(
        &addr,
        "POST",
        "/control/tenants/unknown/keys/us-east-1/revoke",
        token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Ensure the underlying namespace actually persisted the key record and JSON metadata never exposes plaintext DEK.
    let reader = factory
        .open_reader("quicksilver", "infrastructure")
        .await
        .unwrap()
        .unwrap();
    let stored = reader
        .get(b"vtenants/t1/keys/us-east-1")
        .await
        .unwrap()
        .unwrap();
    let stored_record =
        bedrock_lib::crypto::records::TenantKeyRecord::decode_record(&stored).unwrap();
    let active_entry = stored_record.active_entry().unwrap();
    let dek = provider
        .unwrap(
            &bedrock_lib::crypto::KekRef::new(&active_entry.kek_ref).unwrap(),
            &bedrock_lib::crypto::WrappedDek::new(active_entry.wrapped_dek.clone()).unwrap(),
        )
        .await
        .unwrap();
    let (status, after_revoke) = call(
        &addr,
        "GET",
        "/control/tenants/t1/keys/us-east-1",
        token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(after_revoke["state"], "revoked");
    let dek_hex: String = dek.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
    let serialized = after_revoke.to_string();
    assert!(!serialized.contains(&dek_hex));
    assert!(
        !serialized
            .as_bytes()
            .windows(dek.as_bytes().len())
            .any(|w| w == dek.as_bytes())
    );
}

async fn call_with_headers(
    addr: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> (StatusCode, BTreeMap<String, String>, serde_json::Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let payload = body.unwrap_or("");
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    if let Some(token) = token {
        req.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(payload);
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let text = String::from_utf8(resp).unwrap();
    let (head, body_str) = text.split_once("\r\n\r\n").unwrap();
    let mut lines = head.lines();
    let status_line = lines.next().unwrap();
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let status = StatusCode::from_u16(code).unwrap();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let json = serde_json::from_str(body_str).unwrap_or(serde_json::Value::Null);
    (status, headers, json)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_rejects_key_mutations_with_503_and_leader_header() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raft1 = l1.local_addr().unwrap().to_string();
    let raft2 = l2.local_addr().unwrap().to_string();
    let write1 = "127.0.0.1:18081".to_owned();
    let write2 = "127.0.0.1:18082".to_owned();
    let voters = vec![raft1, raft2];
    let writes = vec![write1.clone(), write2.clone()];

    let factory1 = Arc::new(MemoryFactory::default());
    let factory2 = Arc::new(MemoryFactory::default());
    let factory = factory1.clone();
    let admin1 = Admin::new();
    let admin2 = Admin::new();
    let w1 = Writer::start(
        bedrock_lib::wall_ms,
        Persistence {
            factory: factory1,
            retention: Default::default(),
            metrics: Default::default(),
        },
        Group {
            id: 1,
            voters: voters.clone(),
            writes: writes.clone(),
            domain: String::new(),
            engine: Arc::new(MemoryEngine::new("raft-1")),
            group: 0,
            peers: Some(Arc::new(Peers::new(&admin1))),
            bootstrap: true,
            settings: Settings::default(),
        },
    )
    .await
    .unwrap();
    let w2 = Writer::start(
        bedrock_lib::wall_ms,
        Persistence {
            factory: factory2,
            retention: Default::default(),
            metrics: Default::default(),
        },
        Group {
            id: 2,
            voters,
            writes,
            domain: String::new(),
            engine: Arc::new(MemoryEngine::new("raft-2")),
            group: 0,
            peers: Some(Arc::new(Peers::new(&admin2))),
            bootstrap: true,
            settings: Settings::default(),
        },
    )
    .await
    .unwrap();

    let peer_caller = |mut req: tonic::Request<()>| {
        req.extensions_mut().insert(bedrock_lib::transport::Caller {
            service: "api".into(),
            cell: "test-cell".into(),
            node_id: "api-peer".into(),
            hosts: vec!["127.0.0.1".into()],
        });
        Ok(req)
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(pb::writer_raft_server::WriterRaftServer::with_interceptor(
                w1.raft_service(),
                peer_caller,
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(l1)),
    );
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(pb::writer_raft_server::WriterRaftServer::with_interceptor(
                w2.raft_service(),
                peer_caller,
            ))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(l2)),
    );

    // Wait for a leader to be elected and the follower to learn the leader hint.
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(10);
    let (follower, expected_leader) = loop {
        if w1.serving() && !w2.serving() && w2.leader().as_deref() == Some(write1.as_str()) {
            break (w2.clone(), write1.clone());
        }
        if w2.serving() && !w1.serving() && w1.leader().as_deref() == Some(write2.as_str()) {
            break (w1.clone(), write2.clone());
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "timed out waiting for Raft leader election: w1=({}, {:?}), w2=({}, {:?})",
            w1.serving(),
            w1.leader(),
            w2.serving(),
            w2.leader()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    let holder_addr = serve_grpc(tonic::transport::Server::builder().add_service(
        pb::reads_server::ReadsServer::new(FactoryHolder { factory }),
    ))
    .await;
    let relay_addr = serve_grpc(tonic::transport::Server::builder().add_service(
        pb::relay_server::RelayServer::new(StaticRelay {
            table: routes_reply(&holder_addr),
        }),
    ))
    .await;

    let admin = Admin::new();
    let client = Arc::new(Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        vec![relay_addr],
        String::new(),
    ));
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("us-east-1"));
    let mut providers: BTreeMap<String, Arc<dyn KeyProvider>> = BTreeMap::new();
    providers.insert("us-east-1".to_owned(), provider.clone());
    let addr = spawn_control(
        follower,
        KeysConfig {
            client,
            providers: Arc::new(RegionKeyProviders::from(providers)),
        },
    )
    .await;

    let token = Some("control-secret");
    for (path, body) in [
        (
            "/control/tenants/t1/keys/us-east-1",
            Some(r#"{"kek_ref":"sim://us-east-1/k1"}"#),
        ),
        (
            "/control/tenants/t1/keys/us-east-1/rotate-kek",
            Some(r#"{"kek_ref":"sim://us-east-1/k2"}"#),
        ),
        (
            "/control/tenants/t1/keys/us-east-1/rotate-dek",
            Some(r#"{"kek_ref":"sim://us-east-1/k2"}"#),
        ),
        ("/control/tenants/t1/keys/us-east-1/revoke", None),
    ] {
        let (status, headers, _) = call_with_headers(&addr, "POST", path, token, body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(
            headers.get(bedrock_api::LEADER).map(String::as_str),
            Some(expected_leader.as_str()),
            "{path}"
        );
    }

    assert_eq!(provider.wrap_count(), 0);
    assert_eq!(provider.unwrap_count(), 0);
    assert_eq!(provider.rewrap_count(), 0);

    let _ = w1.close().await;
    let _ = w2.close().await;
}
