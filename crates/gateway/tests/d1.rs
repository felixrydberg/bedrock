//! #203 / S-11b: Cloudflare's D1 API over HTTP with the Gateway's real key check, record writes and actor routing, against
//! a fake cluster on loopback: Quicksilver and the write API over one versioned store, and a compute host that keeps what
//! it receives. Real actors, volume slots and a holder kill are in `tests/sim/tests/d1.rs`.
#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use bedrock_gateway::actors::Router;
use bedrock_gateway::api::{Api, BODY_LIMIT};
use bedrock_gateway::d1::{READ, WRITE};
use bedrock_gateway::{Gateway, KEYS, Role, SERVICE};
use bedrock_lib::actors::{self, Dc, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::auth::{self, ApiKey};
use bedrock_lib::cdn::WriteApi;
use bedrock_lib::client::{Client, Location};
use bedrock_lib::d1::{self, Database};
use bedrock_lib::queue;
use bedrock_lib::ratelimit::{Limiter, Metrics, Policy};
use bedrock_lib::relays::client::Proven;
use bedrock_lib::replication::pb;
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as vpb;
use prost::Message;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_stream::Stream;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, Streaming};

const HOST: &str = "api.test";
const ROOT: &str = "/client/v4/accounts/t1/d1/database";
type Entries = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Default)]
struct Cluster {
    /// `infrastructure` at each revision.
    versions: Vec<Entries>,
    /// How many revisions the replica is behind, for a read that asks for no more.
    lag: usize,
    /// Commits whose acknowledgment is lost.
    lost: usize,
    /// How the next purges end instead of deleting the actor: a gRPC code, or an HTTP status from an older host.
    purges: Vec<Result<u32, tonic::Code>>,
    /// How long a purge takes.
    slow: std::time::Duration,
    /// Every event the compute host took.
    events: Vec<(vpb::Actor, vpb::HttpRequest)>,
    /// The owner each of them carried.
    owners: Vec<String>,
}

#[derive(Clone)]
struct Fake {
    cluster: Arc<Mutex<Cluster>>,
    address: String,
}

impl Fake {
    fn lock(&self) -> MutexGuard<'_, Cluster> {
        self.cluster.lock().unwrap()
    }

    /// The replica's entries and revision for a read at `min_revision`.
    fn at(&self, min_revision: u64) -> Result<(Entries, u64), Status> {
        let cluster = self.lock();
        let head = cluster.versions.len() - 1;
        let revision = (head - cluster.lag).max(min_revision as usize);
        let entries = cluster.versions.get(revision);
        let entries = entries.ok_or_else(|| Status::aborted("behind"))?;
        Ok((entries.clone(), revision as u64))
    }

    fn record(&self, id: &str) -> Option<Database> {
        let cluster = self.lock();
        let bytes = cluster.versions.last()?.get(&d1::key(id).unwrap())?;
        Some(Database::decode_record(bytes).unwrap())
    }

    fn events(&self) -> Vec<(vpb::Actor, vpb::HttpRequest)> {
        std::mem::take(&mut self.lock().events)
    }
}

type Frames = Pin<Box<dyn Stream<Item = Result<pb::RelayFrame, Status>> + Send>>;

#[tonic::async_trait]
impl pb::relay_server::Relay for Fake {
    type SessionStream = Frames;
    async fn session(
        &self,
        _: Request<Streaming<pb::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        Err(Status::unimplemented("routes only"))
    }
    async fn cells(
        &self,
        _: Request<pb::CellsRequest>,
    ) -> Result<Response<pb::CellsReply>, Status> {
        Err(Status::unimplemented("routes only"))
    }
    /// One member that owns everything of every service.
    async fn routes(
        &self,
        request: Request<pb::RoutesRequest>,
    ) -> Result<Response<pb::RoutesReply>, Status> {
        let service = request.into_inner().service;
        let member = pb::Member {
            node_id: "node".into(),
            service: service.clone(),
            cell: "c1".into(),
            address: self.address.clone(),
            datasets: vec![service.clone()],
            roles: vec![service.clone()],
            status: pb::member::Status::Ready as i32,
            ..Default::default()
        };
        let range = pb::Range {
            owners: vec![pb::range::Owner {
                node_id: "node".into(),
                state: pb::range::owner::State::Ready as i32,
                ..Default::default()
            }],
        };
        let entry = |key: String, value| pb::StateEntry {
            key: key.into_bytes(),
            value,
        };
        Ok(Response::new(pb::RoutesReply {
            current: true,
            revision: 1,
            entries: vec![
                entry("node".into(), member.encode_to_vec()),
                entry(format!("range/{service}/{:016x}", 0), range.encode_to_vec()),
            ],
            cell: "c1".into(),
        }))
    }
}

#[tonic::async_trait]
impl pb::reads_server::Reads for Fake {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        let request = request.into_inner();
        let (entries, revision) = self.at(request.min_revision)?;
        Ok(Response::new(pb::GetReply {
            revision,
            value: entries.get(&request.key).cloned(),
        }))
    }
    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListReply>, Status> {
        let request = request.into_inner();
        let (entries, revision) = self.at(request.min_revision)?;
        // Two entries a page, so every listing pages.
        let mut entries: Vec<_> = entries
            .into_iter()
            .filter(|(key, _)| key.starts_with(&request.prefix) && *key > request.start_after)
            .map(|(key, value)| pb::StateEntry { key, value })
            .collect();
        let more = entries.len() > 2;
        entries.truncate(2);
        Ok(Response::new(pb::ListReply {
            revision,
            entries,
            more,
        }))
    }
}

#[tonic::async_trait]
impl vpb::actors_server::Actors for Fake {
    async fn invoke(
        &self,
        request: Request<vpb::InvokeRequest>,
    ) -> Result<Response<vpb::InvokeReply>, Status> {
        let request = request.into_inner();
        // A queue's purge is no HTTP request.
        let event = vpb::HttpRequest::decode(request.payload.as_slice()).unwrap_or_default();
        {
            let mut cluster = self.lock();
            cluster.events.push((request.actor.unwrap(), event));
            cluster.owners.push(request.owner.clone());
        }
        let slow = self.lock().slow;
        tokio::time::sleep(slow).await;
        let mut cluster = self.lock();
        let mut reply = vpb::InvokeReply {
            holder: Some(vpb::Holder {
                cell: "c1".into(),
                host: "node".into(),
            }),
            ..Default::default()
        };
        let mut status = 200;
        if d1::purge_of(&request.payload).is_some() || queue::purge_of(&request.payload).is_some() {
            match cluster.purges.pop() {
                Some(Err(code)) => {
                    reply.code = code as i32;
                    return Ok(Response::new(reply));
                }
                Some(Ok(older)) => status = older,
                None => {}
            }
        }
        reply.payload = vpb::HttpResponse {
            status,
            headers: Vec::new(),
            body: br#"{"success":true}"#.to_vec(),
            ..Default::default()
        }
        .encode_to_vec();
        Ok(Response::new(reply))
    }
}

/// `bedrock-api`'s bulk endpoint.
async fn bulk(
    State(fake): State<Fake>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> (StatusCode, String) {
    assert_eq!(headers["authorization"], "Bearer writer");
    let mut cluster = fake.lock();
    let head = cluster.versions.len() - 1;
    let expected = headers.get("if-match");
    if expected.is_some_and(|e| e.to_str().unwrap() != head.to_string()) {
        return (StatusCode::PRECONDITION_FAILED, head.to_string());
    }
    let mut entries = cluster.versions[head].clone();
    for change in pb::Bulk::decode(body).unwrap().changes {
        match change.value {
            Some(value) => entries.insert(change.key, value),
            None => entries.remove(&change.key),
        };
    }
    cluster.versions.push(entries);
    if cluster.lost > 0 {
        cluster.lost -= 1;
        return (StatusCode::SERVICE_UNAVAILABLE, "lost".into());
    }
    (StatusCode::OK, (head + 1).to_string())
}

struct Harness {
    fake: Fake,
    keys: Arc<MemoryEngine>,
    /// The Gateway's public listener.
    address: String,
}

async fn listen() -> (tokio::net::TcpListener, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    (listener, address)
}

async fn harness(manages: bool) -> Harness {
    let (listener, address) = listen().await;
    let fake = Fake {
        cluster: Arc::default(),
        address: address.clone(),
    };
    let topology = Topology {
        format_version: actors::FORMAT_VERSION,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: "arn1".into(),
            cells: vec!["c1".into()],
        }],
        previous_dcs: Vec::new(),
    };
    let entries = Entries::from([(actors::topology_key("eu"), topology.encode_to_vec())]);
    fake.lock().versions = vec![entries.clone(), entries];
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(pb::relay_server::RelayServer::new(fake.clone()))
            .add_service(pb::reads_server::ReadsServer::new(fake.clone()))
            .add_service(vpb::actors_server::ActorsServer::new(fake.clone()))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let (listener, write_api) = listen().await;
    let app = axum::Router::new()
        .route("/v1/quicksilver/infrastructure", axum::routing::post(bulk))
        .with_state(fake.clone());
    tokio::spawn(bedrock_lib::http::serve(listener, app, None, None));

    let admin = Admin::new();
    let peers = Arc::new(Peers::new(&admin));
    let client = Arc::new(Client::new(
        &admin,
        peers.clone(),
        vec![address],
        String::new(),
    ));
    let home = Location {
        region: "eu".into(),
        dc: "arn1".into(),
        cell: "c1".into(),
    };
    let router = Router::new(&admin, client.clone(), peers, home, 16);
    let keys = Arc::new(MemoryEngine::new("auth"));
    let slow = Policy {
        service: SERVICE.into(),
        key: "slow".into(),
        rate: 1,
        burst: 1,
    };
    let gateway = Gateway::new(&admin, Role::Cell("c1".into()), client, 16)
        .with_actors(router)
        .with_keys(Proven::with("auth", KEYS, 1, 1, true), keys.clone())
        .with_rate_limits(Limiter::new(&Metrics::new(&admin), SERVICE, &[slow]));
    let writes = manages.then(|| WriteApi {
        addresses: vec![write_api],
        token: "writer".into(),
        tls: None,
    });
    let api = Api::new(Arc::new(gateway), HOST.into(), "eu".into(), writes);
    let site = axum::Router::new().fallback(|| async { "a deployment" });
    let (listener, address) = listen().await;
    tokio::spawn(bedrock_lib::http::serve(
        listener,
        api.over(site),
        None,
        None,
    ));
    Harness {
        fake,
        keys,
        address,
    }
}

impl Harness {
    fn key(&self, tenant: &str, permissions: &[&str], status: auth::Status) -> String {
        let key = auth::generate();
        let record = ApiKey {
            tenant: tenant.into(),
            permissions: permissions.iter().map(|p| (*p).into()).collect(),
            status: status as i32,
            ..Default::default()
        };
        self.keys
            .put(auth::hash(&key).as_bytes(), &record.encode_to_vec())
            .unwrap();
        key
    }

    /// A key of `tenant` for everything.
    fn owner(&self, tenant: &str) -> String {
        self.key(tenant, &[READ, WRITE], auth::Status::Active)
    }

    /// One request written byte for byte, with `headers` as given, each ending in CRLF: its whole answer.
    async fn raw(&self, method: &str, path: &str, headers: &str, body: &str) -> (u16, String) {
        let mut stream = tokio::net::TcpStream::connect(&self.address).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        (answer[9..12].parse().unwrap(), answer)
    }

    /// One request of the API with `key`: its status and envelope.
    async fn call(&self, method: &str, path: &str, key: &str, body: Value) -> (u16, Value) {
        let headers = format!("Host: {HOST}\r\nAuthorization: Bearer {key}\r\n");
        let (status, answer) = self.raw(method, path, &headers, &body.to_string()).await;
        let body = answer.split_once("\r\n\r\n").unwrap().1;
        (status, serde_json::from_str(body).unwrap())
    }

    async fn create(&self, tenant: &str, key: &str, name: &str) -> (u16, Value) {
        let path = format!("/client/v4/accounts/{tenant}/d1/database");
        self.call("POST", &path, key, json!({ "name": name })).await
    }

    /// A new database of `t1`, by its ID.
    async fn created(&self, key: &str, name: &str) -> String {
        let (status, created) = self.create("t1", key, name).await;
        assert_eq!((status, &created["success"]), (200, &json!(true)));
        created["result"]["uuid"].as_str().unwrap().to_owned()
    }
}

fn names(listed: &Value) -> Vec<&str> {
    let databases = listed["result"].as_array().unwrap();
    let mut names: Vec<_> = databases
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    names
}

#[tokio::test]
async fn queues_are_managed_by_their_owner_alone() {
    let h = harness(true).await;
    let permissions = [
        bedrock_gateway::queues::READ,
        bedrock_gateway::queues::WRITE,
    ];
    let owner = h.key("t1", &permissions, auth::Status::Active);
    let other = h.key("t2", &permissions, auth::Status::Active);
    let queues = "/client/v4/accounts/t1/queues";
    let theirs = "/client/v4/accounts/t2/queues";
    let create = async |path: &str, key: &str, name: &str| {
        h.call("POST", path, key, json!({ "queue_name": name }))
            .await
    };

    let (status, jobs) = create(queues, &owner, "jobs").await;
    assert_eq!(status, 200, "{jobs}");
    let id = jobs["result"]["queue_id"].as_str().unwrap().to_owned();
    let one = format!("{queues}/{id}");
    assert_eq!(create(queues, &owner, "jobs").await.0, 400);
    let (_, foreign) = create(theirs, &other, "jobs").await;
    let foreign = foreign["result"]["queue_id"].as_str().unwrap().to_owned();
    // A D1 key manages no queue, and another tenant sees none of this one's.
    let d1_key = h.owner("t1");
    assert_eq!(create(queues, &d1_key, "more").await.0, 403);
    for (method, body) in [
        ("GET", json!(null)),
        ("PUT", json!({ "queue_name": "taken" })),
        ("DELETE", json!(null)),
    ] {
        let path = format!("{theirs}/{id}");
        assert_eq!(h.call(method, &path, &other, body).await.0, 404, "{method}");
    }

    let (_, dead) = create(queues, &owner, "dead").await;
    let dead = dead["result"]["queue_id"].as_str().unwrap().to_owned();
    let spec = |name: &str, dlq: &str| {
        json!({
            "queue_name": name,
            "settings": { "message_retention_period": 120 },
            "consumer": { "script_name": "worker", "dead_letter_queue": dlq,
                          "settings": { "max_wait_time_ms": 1500 } },
        })
    };
    for refused in [spec("jobs", &foreign), spec("jobs", &id), spec("dead", "")] {
        let (status, answer) = h.call("PUT", &one, &owner, refused).await;
        assert_eq!(status, 400, "{answer}");
    }
    let (status, updated) = h.call("PUT", &one, &owner, spec("work", &dead)).await;
    assert_eq!(status, 200, "{updated}");
    let (_, read) = h.call("GET", &one, &owner, json!(null)).await;
    assert_eq!(read["result"], updated["result"]);
    assert_eq!(read["result"]["created_on"], jobs["result"]["created_on"]);
    assert_eq!(
        read["result"]["consumer"]["settings"]["max_wait_time_ms"],
        2000
    );
    let (_, listed) = h.call("GET", queues, &owner, json!(null)).await;
    assert_eq!(listed["result_info"]["total_count"], 2);

    // A delete that stops partway leaves the queue listed, and repeating it finishes it. Also for a queue's
    // dead-letter queue.
    let path = format!("{queues}/{dead}");
    h.fake.lock().purges = vec![Err(tonic::Code::Unavailable)];
    assert_eq!(h.call("DELETE", &path, &owner, json!(null)).await.0, 503);
    assert_eq!(h.call("GET", &path, &owner, json!(null)).await.0, 200);
    assert_eq!(h.call("DELETE", &path, &owner, json!(null)).await.0, 200);
    assert_eq!(h.call("GET", &path, &owner, json!(null)).await.0, 404);
    assert_eq!(h.call("DELETE", &path, &owner, json!(null)).await.0, 404);
    // The deleted queue cannot be named again.
    assert_eq!(
        h.call("PUT", &one, &owner, spec("work", &dead)).await.0,
        400
    );
}

#[tokio::test]
async fn a_key_is_refused_before_anything_is_read_or_run() {
    let h = harness(true).await;
    let owner = h.owner("t1");
    let id = h.created(&owner, "orders").await;
    let query = format!("{ROOT}/{id}/query");
    let revoked = h.key("t1", &[READ, WRITE], auth::Status::Revoked);
    let reader = h.key("t1", &[READ], auth::Status::Active);
    let writer = h.key("t1", &[WRITE], auth::Status::Active);
    let other = h.owner("t2");
    let one = format!("{ROOT}/{id}");
    for (method, path, key, expected) in [
        ("POST", query.as_str(), "", 401),
        ("POST", &query, "bdrk_short", 401),
        ("POST", &query, &auth::generate(), 401),
        ("POST", &query, &revoked, 401),
        ("POST", &query, &reader, 403),
        ("POST", ROOT, &reader, 403),
        ("DELETE", &one, &reader, 403),
        ("GET", ROOT, &writer, 403),
        ("GET", &one, &writer, 403),
        // A valid key under another account's path.
        ("POST", &query, &other, 403),
        ("GET", ROOT, &other, 403),
        ("DELETE", &one, &other, 403),
    ] {
        let (status, body) = h.call(method, path, key, json!({"sql": "SELECT 1"})).await;
        assert_eq!(status, expected, "{method} {path} {body}");
        assert_eq!(body["success"], json!(false));
        assert!(body["errors"][0]["message"].is_string(), "{body}");
    }
    // No header at all, and two of them.
    for headers in [
        format!("Host: {HOST}\r\n"),
        format!(
            "Host: {HOST}\r\nAuthorization: Bearer {owner}\r\nAuthorization: Bearer {owner}\r\n"
        ),
    ] {
        let (status, answer) = h.raw("POST", &query, &headers, "{}").await;
        assert_eq!(status, 401);
        assert!(
            answer
                .to_ascii_lowercase()
                .contains("www-authenticate: bearer")
        );
    }
    assert_eq!(h.fake.events(), [], "a refused request reached the actor");
    assert!(h.fake.record(&id).is_some());

    // The tenant's own limit answers in the envelope too.
    let slow = h.owner("slow");
    let path = "/client/v4/accounts/slow/d1/database";
    assert_eq!(h.call("GET", path, &slow, json!({})).await.0, 200);
    let headers = format!("Host: {HOST}\r\nAuthorization: Bearer {slow}\r\n");
    let (status, answer) = h.raw("GET", path, &headers, "").await;
    assert_eq!(status, 429);
    assert!(answer.contains("retry-after: 1\r\n") && answer.contains(r#""success":false"#));

    // The same path under any other Host is a deployment's.
    let headers = format!("Host: shop.test\r\nAuthorization: Bearer {owner}\r\n");
    let (status, answer) = h.raw("GET", ROOT, &headers, "").await;
    assert!(status == 200 && answer.ends_with("a deployment"));
}

#[tokio::test]
async fn a_query_reaches_only_its_owners_actor_with_no_header_of_the_client() {
    let h = harness(true).await;
    let owner = h.owner("t1");
    let id = h.created(&owner, "orders").await;
    let body = r#"{"sql":"SELECT 1"}"#;
    for action in ["query", "raw"] {
        let headers = format!(
            "Host: API.test:80\r\nAuthorization: bearer {owner}\r\nBeDrOcK-OwNeR: t2\r\nbedrock-owner: t3\r\nX-Other: 1\r\n"
        );
        let path = format!("{ROOT}/{id}/{action}?bedrock-owner=t2");
        let (status, answer) = h.raw("POST", &path, &headers, body).await;
        assert!(status == 200 && answer.ends_with(r#"{"success":true}"#));
        let header = |name: &str, value: &str| vpb::Header {
            name: name.into(),
            value: value.into(),
        };
        let expected = vpb::HttpRequest {
            method: "POST".into(),
            url: format!("/{action}"),
            headers: vec![header("content-type", "application/json")],
            body: body.into(),
            ..Default::default()
        };
        assert_eq!(h.fake.events(), [(d1::actor(&id), expected)]);
        assert_eq!(std::mem::take(&mut h.fake.lock().owners), ["t1"]);
    }

    // Another tenant's database is not there, like one that never was; no actor is asked.
    let other = h.owner("t2");
    let theirs = format!("/client/v4/accounts/t2/d1/database/{id}/query");
    let missing = format!("{ROOT}/eu_{}/query", "a".repeat(26));
    let malformed = format!("{ROOT}/nothing/query");
    for (path, key) in [(&theirs, &other), (&missing, &owner), (&malformed, &owner)] {
        let (status, body) = h.call("POST", path, key, json!({"sql": "SELECT 1"})).await;
        assert_eq!((status, &body["errors"][0]["code"]), (404, &json!(7404)));
    }
    // Neither a wrong method nor a purge gets past the routes.
    let path = format!("{ROOT}/{id}/query");
    assert_eq!(h.call("DELETE", &path, &owner, json!({})).await.0, 404);
    let headers = format!("Host: {HOST}\r\nAuthorization: Bearer {owner}\r\n");
    let (status, _) = h
        .raw("POST", &path, &headers, &" ".repeat(BODY_LIMIT + 1))
        .await;
    assert_eq!(status, 413);
    assert_eq!(h.fake.events(), []);
}

#[tokio::test]
async fn databases_are_created_listed_and_deleted_only_by_their_owner() {
    let h = harness(true).await;
    let (owner, other) = (h.owner("t1"), h.owner("t2"));
    let id = h.created(&owner, "orders").await;
    let record = h.fake.record(&id).unwrap();
    assert_eq!(record.owner, "t1");
    for name in ["users", "logs"] {
        h.created(&owner, name).await;
    }
    // A name is unique within its account only.
    let (status, refused) = h.create("t1", &owner, "orders").await;
    assert_eq!(status, 400, "{refused}");
    let (status, _) = h.create("t2", &other, "orders").await;
    assert_eq!(status, 200);
    for body in [
        json!({"name": ""}),
        json!({"name": "a\nb"}),
        json!({"name": "x".repeat(513)}),
        json!({}),
        json!({"name": "x", "jurisdiction": "eu"}),
    ] {
        assert_eq!(h.call("POST", ROOT, &owner, body).await.0, 400);
    }

    let (_, listed) = h.call("GET", ROOT, &owner, json!({})).await;
    assert_eq!(names(&listed), ["logs", "orders", "users"]);
    let created_at = listed["result"][0]["created_at"].as_str().unwrap();
    assert!(created_at.starts_with("20") && created_at.ends_with('Z'));
    let (_, page) = h
        .call(
            "GET",
            &format!("{ROOT}?page=2&per_page=2"),
            &owner,
            json!({}),
        )
        .await;
    assert_eq!(
        page["result_info"],
        json!({"page": 2, "per_page": 2, "count": 1, "total_count": 3})
    );
    let (_, named) = h
        .call("GET", &format!("{ROOT}?name=users"), &owner, json!({}))
        .await;
    assert_eq!(names(&named), ["users"]);
    for bad in ["page=0", "per_page=0", "page=x"] {
        let path = format!("{ROOT}?{bad}");
        assert_eq!(h.call("GET", &path, &owner, json!({})).await.0, 400);
    }
    let theirs = "/client/v4/accounts/t2/d1/database";
    let (_, listed) = h.call("GET", theirs, &other, json!({})).await;
    assert_eq!(names(&listed), ["orders"]);
    assert_ne!(listed["result"][0]["uuid"], json!(id));

    let one = format!("{ROOT}/{id}");
    let (status, found) = h.call("GET", &one, &owner, json!({})).await;
    assert_eq!((status, &found["result"]["name"]), (200, &json!("orders")));
    assert_eq!(found["result"]["version"], json!("production"));
    for method in ["GET", "DELETE"] {
        let path = format!("{theirs}/{id}");
        assert_eq!(h.call(method, &path, &other, json!({})).await.0, 404);
    }
    assert!(h.fake.record(&id).is_some());
    assert_eq!(h.fake.events(), []);

    let (status, deleted) = h.call("DELETE", &one, &owner, json!({})).await;
    assert_eq!((status, &deleted["result"]), (200, &Value::Null));
    let events = h.fake.events();
    assert_eq!(events.len(), 1);
    assert_eq!(
        (&events[0].0, events[0].1.method.as_str()),
        (&d1::actor(&id), "DELETE")
    );
    assert_eq!(h.fake.record(&id), None);
    for method in ["GET", "DELETE"] {
        assert_eq!(h.call(method, &one, &owner, json!({})).await.0, 404);
    }
    assert_ne!(
        h.created(&owner, "orders").await,
        id,
        "an ID is never reused"
    );
}

/// A record this code cannot read, such as a newer version's or one created in the year 10000, fails only its own tenant.
#[tokio::test]
async fn an_unreadable_record_fails_only_its_own_tenant() {
    let h = harness(true).await;
    let (owner, other) = (h.owner("t1"), h.owner("t2"));
    let theirs = "/client/v4/accounts/t2/d1/database";
    let id = format!("eu_{}", "a".repeat(26));
    for (version, created_at) in [
        (d1::FORMAT_VERSION + 1, 0),
        (d1::FORMAT_VERSION, 253_402_300_800_000),
    ] {
        let unreadable = Database {
            version,
            owner: "t2".into(),
            name: "orders".into(),
            created_at,
        };
        let entry = (d1::key(&id).unwrap(), unreadable.encode_to_vec());
        h.fake.lock().versions[1].extend([entry]);
        let (status, listed) = h.call("GET", ROOT, &owner, json!({})).await;
        assert_eq!(status, 200, "{listed}");
        for path in [theirs.to_owned(), format!("{theirs}/{id}")] {
            assert_eq!(h.call("GET", &path, &other, json!({})).await.0, 500);
        }
    }
    h.created(&owner, "orders").await;
    let (_, listed) = h.call("GET", ROOT, &owner, json!({})).await;
    assert_eq!(names(&listed), ["orders"]);
    assert_eq!(h.create("t2", &other, "new").await.0, 503);
}

#[tokio::test]
async fn an_interrupted_delete_keeps_the_record_and_its_retry_finishes() {
    let h = harness(true).await;
    let owner = h.owner("t1");
    let id = h.created(&owner, "orders").await;
    let one = format!("{ROOT}/{id}");
    // Taken from the end: first the holder is lost, then a host from before purges answers.
    h.fake.lock().purges = vec![Ok(405), Err(tonic::Code::Unavailable)];
    for _ in 0..2 {
        let (status, body) = h.call("DELETE", &one, &owner, json!({})).await;
        assert_eq!((status, &body["success"]), (503, &json!(false)));
        // The record stays until the actor is deleted, and with it the name.
        assert!(h.fake.record(&id).is_some());
        assert_eq!(h.call("GET", &one, &owner, json!({})).await.0, 200);
        assert_eq!(h.create("t1", &owner, "orders").await.0, 400);
    }
    assert_eq!(h.call("DELETE", &one, &owner, json!({})).await.0, 200);
    assert_eq!(h.fake.record(&id), None);
}

#[tokio::test]
async fn a_client_that_disconnects_does_not_stop_its_delete() {
    let h = harness(true).await;
    let owner = h.owner("t1");
    let id = h.created(&owner, "orders").await;
    h.fake.lock().slow = std::time::Duration::from_millis(500);
    let request = format!(
        "DELETE {ROOT}/{id} HTTP/1.1\r\nHost: {HOST}\r\nAuthorization: Bearer {owner}\r\n\r\n"
    );
    let mut stream = tokio::net::TcpStream::connect(&h.address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let wait = std::time::Duration::from_millis(10);
    while h.fake.lock().events.is_empty() {
        tokio::time::sleep(wait).await;
    }
    drop(stream);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while h.fake.record(&id).is_some() {
            tokio::time::sleep(wait).await;
        }
    })
    .await
    .expect("the record is removed");
}

#[tokio::test]
async fn lagging_replicas_and_lost_acknowledgments_change_no_answer() {
    let h = harness(true).await;
    let owner = h.owner("t1");
    // The replica never shows the newest commit to a read that does not ask for it.
    h.fake.lock().lag = 1;
    let id = h.created(&owner, "orders").await;
    let (status, _) = h.create("t1", &owner, "orders").await;
    assert_eq!(status, 400, "a duplicate the replica does not show yet");
    let one = format!("{ROOT}/{id}");
    assert_eq!(h.call("GET", &one, &owner, json!({})).await.0, 404);
    // Nor can it be deleted until the replica shows it.
    assert_eq!(h.call("DELETE", &one, &owner, json!({})).await.0, 404);
    h.fake.lock().lag = 0;
    assert_eq!(h.call("DELETE", &one, &owner, json!({})).await.0, 200);
    assert_eq!(h.fake.record(&id), None);
    h.fake.lock().lag = 1;
    // The replica still shows the record, so a repeat finishes it once more.
    assert_eq!(h.call("DELETE", &one, &owner, json!({})).await.0, 200);
    assert_eq!(h.fake.record(&id), None);

    // A create that commits without an acknowledgment is found, not refused as its own duplicate.
    h.fake.lock().lost = 1;
    let id = h.created(&owner, "users").await;
    h.fake.lock().lag = 0;
    let (_, listed) = h.call("GET", ROOT, &owner, json!({})).await;
    assert_eq!(names(&listed), ["users"]);
    assert_eq!(listed["result"][0]["uuid"], json!(id));
    // A removal that commits without an acknowledgment is found done.
    h.fake.lock().lost = 1;
    let one = format!("{ROOT}/{id}");
    assert_eq!(h.call("DELETE", &one, &owner, json!({})).await.0, 200);
    assert_eq!(h.fake.record(&id), None);
}

#[tokio::test]
async fn without_a_write_token_only_queries_are_served() {
    let h = harness(false).await;
    let owner = h.owner("t1");
    let id = format!("eu_{}", "a".repeat(26));
    let record = Database {
        version: d1::FORMAT_VERSION,
        owner: "t1".into(),
        name: "orders".into(),
        ..Default::default()
    };
    let entry = (d1::key(&id).unwrap(), record.encode_to_vec());
    h.fake.lock().versions[1].extend([entry]);
    let one = format!("{ROOT}/{id}");
    for (method, path) in [
        ("GET", ROOT),
        ("POST", ROOT),
        ("GET", &one),
        ("DELETE", &one),
    ] {
        let (status, _) = h.call(method, path, &owner, json!({"name": "x"})).await;
        assert_eq!(status, 404, "{method} {path}");
    }
    let query = format!("{one}/query");
    let (status, _) = h
        .call("POST", &query, &owner, json!({"sql": "SELECT 1"}))
        .await;
    assert_eq!(status, 200);
}
