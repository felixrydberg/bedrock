//! #126 / S-18: the real built-in KV holder, Gateway and three durable volume slots.
//! Replay with BEDROCK_KV_ACTOR_SEED=42 and RUSTFLAGS="--cfg madsim".
#![cfg(madsim)]
// The scenario's future is one deep type; proving it `Send` needs more than the default.
#![recursion_limit = "256"]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::host::{ActorHost, IDLE, Placement};
use bedrock_compute::actors::serve::Actors;
use bedrock_compute::actors::volume::{Host, Slot};
use bedrock_compute::bindings::{self, KvOp};
use bedrock_compute::builtin::kv_handler;
use bedrock_compute::runtime::{Error, RustExecutor};
use bedrock_gateway::GatewayConfig;
use bedrock_lib::actors::{self, ActorId, Dc, Kind, Topology, topology_key};
use bedrock_lib::admin::Admin;
use bedrock_lib::client::Client;
use bedrock_lib::kv::{
    self, Get, List, Mutation, Record, Reply, Request, Stored, Write, request::Operation,
};
use bedrock_lib::node::{ApiConfig, NodeConfig, RelayConfig, ServiceConfig};
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::replication::pb as rpb;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::namespace::{
    Changes, NamespaceDatabase, NamespaceFactory, NamespaceReader, NamespaceScan,
};
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory, SimEngine};
use bedrock_lib::storage::{Entry, ErrorContext, StorageEngine, StorageError, StorageResult};
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use bedrock_sim::harness;
use bedrock_volume::{serve::Service, store::Store};
use futures_util::future::join_all;
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::net::NetSim;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use madsim::task::NodeId;
use prost::Message;
use tokio::time::sleep;
use tonic::Status;

const API: &str = "10.0.18.1";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const DC: &str = "arn1";
const RELAYS: [&str; 3] = ["10.0.18.11", "10.0.18.12", "10.0.18.13"];
const QUICKSILVERS: [&str; 2] = ["10.0.18.21", "10.0.18.22"];
const VOLUMES: [&str; 3] = ["10.0.18.31", "10.0.18.32", "10.0.18.33"];
const GATEWAY: &str = "10.0.18.41";
const COMPUTES: [&str; 2] = ["10.0.18.51", "10.0.18.52"];
const NS: &str = "11111111111111111111111111111111";
const OTHER: &str = "22222222222222222222222222222222";
const REST_NS: &str = "33333333333333333333333333333333";
const QUOTA_NS: &str = "55555555555555555555555555555555";
const CACHES: [&str; 2] = ["10.0.18.61", "10.0.18.62"];

fn node(name: &str, ip: &str) -> NodeConfig {
    harness::node(name, ip, CELL)
}

fn addresses(ips: &[&str]) -> Vec<String> {
    harness::addresses(ips, 7000)
}

fn api() -> ApiConfig {
    harness::api(API, TOKEN, "http://10.0.18.99:9000")
}

fn relay(ip: &str) -> RelayConfig {
    harness::cell_relay(ip, CELL, &[API], &RELAYS, TOKEN, Duration::from_secs(20))
}

fn service(name: &str, ip: &str) -> ServiceConfig {
    harness::service(name, ip, CELL, &RELAYS, API, &["quicksilver"])
}

fn spawn<F>(name: &str, ip: &str, start: impl Fn() -> F + Send + Sync + 'static) -> NodeHandle
where
    F: Future<Output = Result<(), bedrock_lib::node::ConfigError>> + 'static,
{
    harness::spawn(name, ip, start)
}

/// Control-plane databases remain available; customer persistence is unavailable after bootstrap.
/// This adapter only injects I/O failure. All namespace and KV behavior comes from production code.
struct NoCustomerS3 {
    inner: MemoryFactory,
    fault: Arc<CustomerS3Fault>,
}

#[derive(Default)]
struct CustomerS3Fault {
    blocked: AtomicBool,
    attempts: AtomicU64,
}

impl CustomerS3Fault {
    fn check(&self, dataset: &str, namespace: &str) -> StorageResult<()> {
        if self.blocked.load(Ordering::Relaxed) && matches!(dataset, "kv" | "volume") {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            return Err(StorageError::Unavailable(ErrorContext {
                engine: "sim-no-customer-s3",
                instance: format!("{dataset}/{namespace}"),
                file: None,
                partition: None,
                detail: "customer S3 unavailable".into(),
            }));
        }
        Ok(())
    }
}

struct FaultedDatabase {
    inner: Arc<dyn NamespaceDatabase>,
    fault: Arc<CustomerS3Fault>,
    dataset: String,
    namespace: String,
}

#[async_trait]
impl NamespaceDatabase for FaultedDatabase {
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.get(key).await
    }
    async fn scan(&self, prefix: &[u8]) -> StorageResult<Vec<Entry>> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.scan(prefix).await
    }
    async fn snapshot(
        &self,
        prefix: &[u8],
        lifetime: Duration,
    ) -> StorageResult<Box<dyn NamespaceScan>> {
        self.fault.check(&self.dataset, &self.namespace)?;
        Ok(Box::new(FaultedScan {
            inner: self.inner.snapshot(prefix, lifetime).await?,
            fault: self.fault.clone(),
            dataset: self.dataset.clone(),
            namespace: self.namespace.clone(),
        }))
    }
    async fn write(&self, changes: Changes) -> StorageResult<()> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.write(changes).await
    }
    async fn flush(&self) -> StorageResult<()> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.flush().await
    }
    async fn close(&self) -> StorageResult<()> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.close().await
    }
}

struct FaultedReader {
    inner: Arc<dyn NamespaceReader>,
    fault: Arc<CustomerS3Fault>,
    dataset: String,
    namespace: String,
}

#[async_trait]
impl NamespaceReader for FaultedReader {
    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.get(key).await
    }
    async fn scan(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> StorageResult<Vec<Entry>> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.scan(prefix, after, limit).await
    }
    async fn close(&self) -> StorageResult<()> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.close().await
    }
}

struct FaultedScan {
    inner: Box<dyn NamespaceScan>,
    fault: Arc<CustomerS3Fault>,
    dataset: String,
    namespace: String,
}

#[async_trait]
impl NamespaceScan for FaultedScan {
    async fn next(&mut self) -> StorageResult<Option<Entry>> {
        self.fault.check(&self.dataset, &self.namespace)?;
        self.inner.next().await
    }
}

#[async_trait]
impl NamespaceFactory for NoCustomerS3 {
    async fn namespaces(&self) -> StorageResult<Vec<(String, String)>> {
        self.inner.namespaces().await
    }
    async fn open(
        &self,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Arc<dyn NamespaceDatabase>> {
        self.fault.check(dataset, namespace)?;
        let inner = self.inner.open(dataset, namespace).await?;
        if !matches!(dataset, "kv" | "volume") {
            return Ok(inner);
        }
        Ok(Arc::new(FaultedDatabase {
            inner,
            fault: self.fault.clone(),
            dataset: dataset.into(),
            namespace: namespace.into(),
        }))
    }
    async fn open_reader(
        &self,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Option<Arc<dyn NamespaceReader>>> {
        self.fault.check(dataset, namespace)?;
        let inner = self.inner.open_reader(dataset, namespace).await?;
        if !matches!(dataset, "kv" | "volume") {
            return Ok(inner);
        }
        Ok(inner.map(|inner| {
            Arc::new(FaultedReader {
                inner,
                fault: self.fault.clone(),
                dataset: dataset.into(),
                namespace: namespace.into(),
            }) as Arc<dyn NamespaceReader>
        }))
    }
}

fn slot(i: usize, store: Arc<Store>) -> NodeHandle {
    let name = format!("volume-{i}");
    Handle::current()
        .create_node()
        .name(&name)
        .ip(VOLUMES[i].parse().unwrap())
        .init(move || {
            let (store, name) = (store.clone(), name.clone());
            async move {
                let service = Service::new(&Admin::new(), store, &name, CELL, DC).unwrap();
                *service.directory.write().unwrap() = BTreeMap::from([(
                    0,
                    vec![Owner {
                        node: name,
                        state: State::Ready,
                    }],
                )]);
                tonic::transport::Server::builder()
                    .add_service(pb::volume_server::VolumeServer::new(service))
                    .serve(format!("{}:7000", VOLUMES[i]).parse().unwrap())
                    .await
                    .unwrap();
            }
        })
        .build()
}

struct Fixed;

#[async_trait]
impl Placement for Fixed {
    async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        Ok((
            std::array::from_fn(|i| Slot {
                cell: CELL.into(),
                address: format!("{}:7000", VOLUMES[i]),
                identity: tls::Identity {
                    service: "volume".into(),
                    cell: CELL.into(),
                    node_id: format!("volume-{i}"),
                    host: VOLUMES[i].into(),
                },
            }),
            0,
        ))
    }
}

fn compute_name(ip: &str) -> String {
    format!("compute-{}", ip.rsplit('.').next().unwrap())
}

fn compute(
    ip: &'static str,
    providers: Arc<bedrock_lib::crypto::RegionKeyProviders>,
) -> NodeHandle {
    let name = compute_name(ip);
    Handle::current()
        .create_node()
        .name(&name)
        .ip(ip.parse().unwrap())
        .init(move || {
            let name = name.clone();
            let providers = providers.clone();
            async move {
                let admin = Admin::new();
                let peers = Arc::new(Peers::new(&admin));
                let holder = pb::Holder {
                    cell: CELL.into(),
                    host: name.clone(),
                };
                let client = Arc::new(Client::new(
                    &admin,
                    peers.clone(),
                    addresses(&RELAYS),
                    String::new(),
                ));
                let dek_cache = Arc::new(bedrock_lib::crypto::cache::DekCache::new(
                    bedrock_lib::crypto::cache::DekCacheConfig::default(),
                ));
                let key_resolver =
                    Arc::new(bedrock_lib::crypto::directory::TenantKeyResolver::new(
                        client.clone(),
                        dek_cache,
                        providers,
                    ));
                let actor_crypto = Arc::new(bedrock_compute::actors::crypto::ActorCrypto::new(
                    key_resolver,
                    Arc::new(
                        bedrock_compute::actors::crypto::QuicksilverTenantResolver::new(
                            client.clone(),
                        ),
                    ),
                ));
                let directory = Arc::new(kv::DirectoryView::new(client));
                let fallback = Arc::new(RustExecutor::new([]));
                let host = ActorHost::new(
                    &admin,
                    CELL,
                    DC,
                    Host::start(peers.clone(), holder.clone()),
                    Arc::new(Fixed),
                    Arc::new(
                        RustExecutor::new([(Kind::Kv, kv_handler(&admin, directory.clone()))])
                            .with_fallback(fallback.clone()),
                    ),
                    fallback,
                    actor_crypto,
                );
                let member = rpb::Member {
                    node_id: name,
                    service: "compute".into(),
                    region: "eu".into(),
                    dc: DC.into(),
                    cell: CELL.into(),
                    roles: vec!["compute".into()],
                    status: rpb::member::Status::Ready as i32,
                    address: format!("{ip}:7000"),
                    ..Default::default()
                };
                let (_view, target) = bedrock_lib::membership::View::new("compute", CELL);
                let _session = bedrock_lib::relays::client::Session::join(
                    peers,
                    addresses(&RELAYS),
                    vec![target],
                    member,
                    BTreeMap::new(),
                )
                .unwrap();
                tonic::transport::Server::builder()
                    .add_service(
                        pb::actors_server::ActorsServer::new(
                            Actors::new(host, holder).with_kv(directory),
                        )
                        .max_decoding_message_size(kv::MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(kv::MAX_MESSAGE_BYTES),
                    )
                    .serve(format!("{ip}:7000").parse().unwrap())
                    .await
                    .unwrap();
            }
        })
        .build()
}

fn client() -> Client {
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        addresses(&RELAYS),
        String::new(),
    )
}

async fn put(key: &[u8], value: Vec<u8>) -> Option<u64> {
    let key = std::str::from_utf8(key).unwrap();
    let retry = bedrock_lib::placement::hash_of(
        "quicksilver",
        "infrastructure",
        &[key.as_bytes(), &value].concat(),
    );
    match harness::http_send(
        &format!("{API}:7002"),
        "PUT",
        &format!("/v1/quicksilver/infrastructure/{key}"),
        Some(TOKEN),
        Some(&format!("{key}:{retry}")),
        value,
        Duration::from_secs(30),
    )
    .await
    {
        Ok((status, body)) if (200..300).contains(&status) => {
            std::str::from_utf8(&body).ok()?.trim().parse().ok()
        }
        _ => None,
    }
}

async fn rest(ip: &str, method: &str, path: &str, body: &str) -> (u16, Vec<u8>) {
    let identity = bedrock_lib::placement::hash_of("kv", path, body.as_bytes());
    let request = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", "kv")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .header("idempotency-key", format!("rest-{method}-{identity}"))
        .body(Full::new(Bytes::from(body.to_owned())))
        .unwrap();
    let (status, body) = bedrock_lib::http::send(
        &format!("{ip}:7003"),
        None,
        request,
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    (status.as_u16(), body.to_vec())
}

async fn until<T, F: Future<Output = Option<T>>>(what: &str, attempt: impl Fn() -> F) -> T {
    harness::until_some(
        what,
        Duration::from_secs(240),
        Duration::from_millis(500),
        attempt,
    )
    .await
}

fn record(id: &str) -> Record {
    Record {
        format_version: 1,
        id: id.into(),
        tenant: "tenant".into(),
        title: id.into(),
        home_region: "eu".into(),
        storage: format!("kv/{id}"),
        storage_bytes: Some(512),
        permissions: Vec::new(),
        cache_ttl_seconds: 60,
        created_at: 1,
    }
}

fn request(operation: Operation) -> Request {
    Request {
        tenant: "tenant".into(),
        operation: Some(operation),
        ..Default::default()
    }
}
fn set(key: &str, value: &str, expiration: u64) -> Mutation {
    Mutation {
        key: key.as_bytes().to_vec(),
        value: Some(Stored {
            value: value.as_bytes().to_vec(),
            metadata: Some("{\"kind\":\"test\"}".into()),
            expiration,
        }),
        ..Default::default()
    }
}
fn write(changes: Vec<Mutation>, retry: Option<&str>) -> Operation {
    Operation::Write(Write {
        changes,
        retry: retry.map(str::to_owned),
        expected: None,
    })
}
fn get(keys: &[&str], min_revision: u64) -> Operation {
    Operation::Get(Get {
        keys: keys.iter().map(|key| key.as_bytes().to_vec()).collect(),
        min_revision,
    })
}
async fn call(client: &kv::DirectoryView, namespace: &Record, operation: Operation) -> Reply {
    kv::call(client, namespace, request(operation))
        .await
        .unwrap()
}

async fn bound(client: &kv::DirectoryView, op: KvOp, body: &str) -> Result<Vec<u8>, Status> {
    bindings::kv(client, "tenant", REST_NS, op, body.as_bytes()).await
}

fn bound_get(key: &str) -> KvOp {
    KvOp::Get { key: key.into() }
}

fn bound_put(key: &str, metadata: Option<&str>, expiration_ttl: Option<u64>) -> KvOp {
    KvOp::Put {
        key: key.into(),
        metadata: metadata.map(Into::into),
        expiration: None,
        expiration_ttl,
    }
}

fn bound_list(cursor: Option<&str>) -> KvOp {
    KvOp::List {
        prefix: "b-".into(),
        cursor: cursor.map(Into::into),
        limit: Some(1),
    }
}

/// A get's answer as its metadata and value; `None` when absent.
fn answer(bytes: &[u8]) -> Option<(serde_json::Value, Vec<u8>)> {
    let end = bytes.iter().position(|b| *b == b'\n').unwrap();
    let mut head: serde_json::Value = serde_json::from_slice(&bytes[..end]).unwrap();
    head["found"]
        .as_bool()
        .unwrap()
        .then(|| (head["metadata"].take(), bytes[end + 1..].to_vec()))
}

/// #191 / S-24: a Worker's KV binding against the REST API on the same namespace; its warm reads need no Gateway.
async fn binding_matches_rest(client: &kv::DirectoryView, root: &str, gateway: NodeHandle) {
    let json = |bytes: &[u8]| -> serde_json::Value { serde_json::from_slice(bytes).unwrap() };
    bound(
        client,
        bound_put("b-1", Some(r#"{"m":1}"#), Some(3600)),
        "one",
    )
    .await
    .unwrap();
    bound(client, bound_put("b-2", None, None), "two")
        .await
        .unwrap();
    assert_eq!(
        rest(CACHES[0], "GET", &format!("{root}/values/b-1"), "").await,
        (200, b"one".to_vec())
    );
    let (status, body) = rest(CACHES[1], "GET", &format!("{root}/metadata/b-1"), "").await;
    assert_eq!(
        (status, &json(&body)["result"]),
        (200, &serde_json::json!({"m":1}))
    );
    // Both page alike, and either's cursor continues the other's.
    let mut cursor: Option<String> = None;
    for _ in 0..2 {
        let query = cursor
            .as_ref()
            .map(|c| format!("&cursor={c}"))
            .unwrap_or_default();
        let (status, body) = rest(
            CACHES[0],
            "GET",
            &format!("{root}/keys?prefix=b-&limit=1{query}"),
            "",
        )
        .await;
        assert_eq!(status, 200);
        let listed = json(&body);
        let page = json(
            &bound(client, bound_list(cursor.as_deref()), "")
                .await
                .unwrap(),
        );
        assert_eq!(page["keys"], listed["result"]);
        assert_eq!(page["cursor"], listed["result_info"]["cursor"]);
        assert_eq!(
            page["list_complete"],
            listed["result_info"]["list_complete"]
        );
        cursor = page["cursor"].as_str().map(Into::into);
    }
    assert_eq!(cursor.as_deref(), Some(""), "two pages hold both keys");
    let read = |key: &'static str| async move {
        answer(&bound(client, bound_get(key), "").await.unwrap())
    };
    assert_eq!(
        read("cached").await,
        Some((serde_json::Value::Null, b"new-value".to_vec()))
    );
    assert_eq!(read("b-none").await, None);
    let warm = Some((serde_json::json!({"m":1}), b"one".to_vec()));
    assert_eq!(read("b-1").await, warm);

    // The REST API's limits.
    for (op, path) in [
        (
            bound_put("b-3", None, Some(59)),
            "values/b-3?expiration_ttl=59",
        ),
        (bound_put(".", None, None), "values/%2E%2E"),
    ] {
        assert_eq!(
            bound(client, op, "x").await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            rest(CACHES[0], "PUT", &format!("{root}/{path}"), "x")
                .await
                .0,
            400
        );
    }
    assert!(
        bound(client, bound_put("b-3", Some("not JSON"), None), "x")
            .await
            .is_err()
    );

    // Another tenant's namespace is as absent as a missing one, for every op.
    for (tenant, namespace) in [
        ("intruder", REST_NS),
        ("tenant", "00000000000000000000000000000000"),
    ] {
        for op in [
            bound_get("b-1"),
            bound_put("b-1", None, None),
            KvOp::Delete { key: "b-1".into() },
            bound_list(None),
        ] {
            let error = bindings::kv(client, tenant, namespace, op, b"intruder")
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::NotFound, "{error}");
        }
    }

    Handle::current().kill(gateway.id());
    assert_eq!(read("b-1").await, warm, "a cached read skips the Gateway");
    assert!(bound(client, bound_list(None), "").await.is_err());
    Handle::current().restart(gateway.id());
    until("the Gateway is back", || async {
        bound(client, KvOp::Delete { key: "b-2".into() }, "")
            .await
            .ok()
    })
    .await;
    assert_eq!(
        rest(CACHES[0], "GET", &format!("{root}/values/b-2"), "")
            .await
            .0,
        404
    );
}

/// The nodes a delete passes: the `bedrock-kv` node that runs it, the Gateway, the actor's hosts and the write API.
struct Nodes {
    kv: NodeId,
    gateway: NodeId,
    computes: Vec<NodeId>,
    api: NodeId,
}

fn cut(a: NodeId, b: NodeId) {
    NetSim::current().clog_link(a, b);
    NetSim::current().clog_link(b, a);
}

fn mend(a: NodeId, b: NodeId) {
    NetSim::current().unclog_link(a, b);
    NetSim::current().unclog_link(b, a);
}

/// One management request to the first `bedrock-kv` node; status 0 without an answer.
async fn manage(method: &str, path: &str, body: &str) -> (u16, serde_json::Value) {
    harness::http_json(
        &format!("{}:7003", CACHES[0]),
        method,
        path,
        Some(TOKEN),
        body,
    )
    .await
}

/// How many slots hold the tombstone of namespace `id`'s actor.
fn tombstones(slots: &[Arc<Store>], regions: &BTreeMap<String, Topology>, id: &str) -> usize {
    let actor = kv::actor(regions, "eu", id).unwrap();
    let actor = bedrock_volume::store::Actor::new(&actor).unwrap();
    let deleted = |slot: &&Arc<Store>| {
        slot.read(&actor, &[], 0).unwrap().0.refused == pb::Refusal::Deleted as i32
    };
    slots.iter().filter(deleted).count()
}

/// #248: a delete stopped after each of its steps leaves a namespace that is still listed, and repeating it finishes it.
async fn deletes(
    client: &kv::DirectoryView,
    regions: &BTreeMap<String, Topology>,
    slots: &[Arc<Store>],
    nodes: &Nodes,
) {
    let all = "/client/v4/accounts/tenant/storage/kv/namespaces";
    let path = |id: &str| format!("{all}/{id}");
    let create = |title: &'static str| async move {
        let body = serde_json::json!({ "title": title }).to_string();
        let id = until("create", || async {
            let (status, created) = manage("POST", all, &body).await;
            (status == 200).then(|| created["result"]["id"].as_str().unwrap().to_owned())
        })
        .await;
        let value = format!("{}/values/k", path(&id));
        until("the first write", || async {
            (manage("PUT", &value, "v").await.0 == 200).then_some(())
        })
        .await;
        id
    };
    // The record stays until two slots hold the tombstone, so its tenant can always name what is not yet deleted.
    let listed = |id: String| async move {
        let found = until("the namespace read", || async {
            let (status, _) = manage("GET", &path(&id), "").await;
            matches!(status, 200 | 404).then_some(status == 200)
        })
        .await;
        assert!(found || tombstones(slots, regions, &id) >= 2);
        found
    };
    let finish = |id: String| async move {
        until("the repeated delete", || async {
            (manage("DELETE", &path(&id), "").await.0 == 200).then_some(())
        })
        .await;
        assert!(!listed(id).await);
    };

    // Another tenant deletes nothing, through management or by naming the actor itself.
    let id = create("unreached").await;
    let theirs = path(&id).replace("/tenant/", "/intruder/");
    assert_eq!(manage("DELETE", &theirs, "").await.0, 404);
    let mut foreign = record(&id);
    foreign.tenant = "intruder".into();
    let refused = kv::purge(client, &foreign).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    // Nor is there a public route or a binding call for the actor's delete alone.
    let purge = format!("{}/purge", path(&id));
    assert_eq!(manage("POST", &purge, "").await.0, 404);
    assert!(serde_json::from_str::<KvOp>(r#"{"kv":"purge"}"#).is_err());

    // Stopped before the actor is deleted: no host is reached.
    for &compute in &nodes.computes {
        cut(nodes.gateway, compute);
    }
    let (status, body) = manage("DELETE", &path(&id), "").await;
    assert_eq!(status, 503, "{body}");
    assert!(listed(id.clone()).await);
    assert_eq!(tombstones(slots, regions, &id), 0);
    for &compute in &nodes.computes {
        mend(nodes.gateway, compute);
    }
    finish(id).await;

    // Stopped after: the record cannot be removed, so the namespace stays listed, though its data is gone.
    let id = create("unremoved").await;
    cut(nodes.kv, nodes.api);
    let (status, body) = manage("DELETE", &path(&id), "").await;
    assert_eq!(status, 503, "{body}");
    assert!(tombstones(slots, regions, &id) >= 2);
    assert!(listed(id.clone()).await);
    let gone = |id: String| async move {
        for operation in [write(vec![set("k", "revive", 0)], None), get(&["k"], 0)] {
            let refused = kv::call(client, &record(&id), request(operation)).await;
            assert_eq!(refused.unwrap_err().code(), tonic::Code::NotFound);
        }
    };
    gone(id.clone()).await;
    mend(nodes.kv, nodes.api);
    finish(id.clone()).await;

    // A host whose directory still has the record cannot bring the namespace back: only the tombstone refuses.
    let mut stale = record(&id);
    stale.title = "stale".into();
    let at = until("the stale record", || async {
        put(&kv::namespace_key(&id), stale.encode_to_vec()).await
    })
    .await;
    client.observe(at);
    gone(id).await;

    // The node dies between the two.
    let id = create("killed").await;
    cut(nodes.kv, nodes.api);
    let in_flight = {
        let path = path(&id);
        tokio::spawn(async move { manage("DELETE", &path, "").await })
    };
    harness::until_some(
        "the tombstones",
        Duration::from_secs(60),
        Duration::from_micros(100),
        || async { (tombstones(slots, regions, &id) >= 2).then_some(()) },
    )
    .await;
    Handle::current().kill(nodes.kv);
    assert_ne!(in_flight.await.unwrap().0, 200);
    mend(nodes.kv, nodes.api);
    Handle::current().restart(nodes.kv);
    assert!(listed(id.clone()).await);
    finish(id).await;
}

/// #223: with a Worker flooding a namespace with LISTs, REST reads and writes on it still answer within a caller's
/// timeout and another namespace admits its own; over the limit, both paths are refused alike.
async fn limits_hold(client: &kv::DirectoryView, root: &str) {
    let done = AtomicBool::new(false);
    let refused = AtomicU64::new(0);
    let flood = join_all((0..8).map(|_| async {
        while !done.load(Ordering::Relaxed) {
            if let Err(error) = bound(client, bound_list(None), "").await {
                assert_eq!(error.message(), kv::LISTS_BUSY, "{error}");
                refused.fetch_add(1, Ordering::Relaxed);
                sleep(Duration::from_millis(10)).await;
            }
        }
    }));
    let probe = async {
        until("the flood reaches the limit", || async {
            (refused.load(Ordering::Relaxed) > 0).then_some(())
        })
        .await;
        for i in 0..5 {
            let path = format!("{root}/values/flood-{i}");
            for (method, body) in [("PUT", "v"), ("GET", ""), ("DELETE", "")] {
                let started = bedrock_lib::monotonic_now();
                assert_eq!(rest(CACHES[0], method, &path, body).await.0, 200);
                assert!(started.elapsed() < bedrock_lib::client::TIMEOUT);
            }
        }
        let other = bindings::kv(client, "tenant", OTHER, bound_list(None), b"").await;
        other.unwrap();
        // The binding refuses another tenant before it calls the holder, so it learns nothing about the flood.
        for op in [bound_list(None), bound_put("k", None, None)] {
            let error = bindings::kv(client, "stranger", REST_NS, op, b"").await;
            assert_eq!(error.unwrap_err().message(), "namespace not found");
        }
        done.store(true, Ordering::Relaxed);
    };
    tokio::join!(flood, probe);

    // Ten writes at once are all admitted.
    let puts = (0..10).map(|_| bound(client, bound_put("burst", None, None), "v"));
    for put in join_all(puts).await {
        put.unwrap();
    }

    // A flood over either path is refused past the limit, and the rest hear why.
    let refusal = |body: &[u8], message: &str| String::from_utf8_lossy(body).contains(message);
    let paths: Vec<String> = (0..24)
        .map(|i| format!("{root}/values/burst-{i}"))
        .collect();
    let keys = format!("{root}/keys?prefix=b-");
    for (answers, message) in [
        (
            join_all((0..6).map(|i| rest(CACHES[i % 2], "GET", &keys, ""))).await,
            kv::LISTS_BUSY,
        ),
        (
            join_all(paths.iter().map(|path| rest(CACHES[0], "PUT", path, "v"))).await,
            kv::WRITES_BUSY,
        ),
    ] {
        assert!(
            answers.iter().any(|(status, _)| *status == 200),
            "{answers:?}"
        );
        assert!(
            answers.iter().any(|(status, _)| *status == 429),
            "{answers:?}"
        );
        for (status, body) in &answers {
            assert!(
                *status == 200 || *status == 429 && refusal(body, message),
                "{status}"
            );
        }
    }
    let writes =
        join_all((0..24).map(|_| bound(client, bound_put("burst", None, None), "v"))).await;
    assert!(writes.iter().any(Result::is_ok));
    let refused: Vec<_> = writes.into_iter().filter_map(Result::err).collect();
    assert!(!refused.is_empty());
    for error in refused {
        assert_eq!(error.message(), kv::WRITES_BUSY, "{error}");
    }
}

#[allow(clippy::disallowed_methods)] // madsim's simulated system clock supplies API expiry timestamps.
fn now_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// A lowered authoritative quota still permits shrinking the namespace, and rejected growth commits only cleanup.
async fn reduced_quota(
    client: &kv::DirectoryView,
    regions: &BTreeMap<String, Topology>,
    slots: &[Arc<Store>],
) {
    let mut namespace = record(QUOTA_NS);
    let published = until("quota namespace bootstrap", || async {
        put(
            format!("kv/namespaces/{QUOTA_NS}").as_bytes(),
            namespace.encode_to_vec(),
        )
        .await
    })
    .await;
    client.observe(published);
    let expires = now_seconds() + 61;
    let value = "v".repeat(64);
    let initial = call(
        client,
        &namespace,
        write(
            vec![
                set("keep", &value, 0),
                set("remove", &value, 0),
                set("expired", &value, expires),
            ],
            None,
        ),
    )
    .await;
    assert_eq!(initial.revision, 1);
    namespace.storage_bytes = Some(1);
    let lowered = until("lower authoritative namespace quota", || async {
        put(
            format!("kv/namespaces/{QUOTA_NS}").as_bytes(),
            namespace.encode_to_vec(),
        )
        .await
    })
    .await;
    client.observe(lowered);
    let smaller = "s".repeat(63);
    assert_eq!(
        call(
            client,
            &namespace,
            write(vec![set("keep", &smaller, 0)], None)
        )
        .await
        .revision,
        2,
        "a nonincreasing overwrite succeeds above the lowered quota"
    );
    let deletion = call(
        client,
        &namespace,
        write(
            vec![Mutation {
                key: b"remove".to_vec(),
                ..Default::default()
            }],
            None,
        ),
    )
    .await;
    assert_eq!(
        deletion.revision, 3,
        "deletion succeeds while other data still exceeds the quota"
    );
    let actor =
        bedrock_volume::store::Actor::new(&kv::actor(regions, "eu", QUOTA_NS).unwrap()).unwrap();
    // #247: a write stores no second copy of itself (it used to, under `e/{revision}`).
    let copies: Vec<_> = (1..=deletion.revision)
        .map(|revision| [b"e/".as_slice(), &revision.to_be_bytes()].concat())
        .collect();
    for slot in slots {
        let (answer, values, _) = slot.read(&actor, &copies, 0).unwrap();
        assert_eq!(answer.refused, pb::Refusal::None as i32);
        assert!(values.iter().all(|value| value.value.is_none()));
    }
    let physical_expired = |present| {
        slots
            .iter()
            .filter(|slot| {
                let (answer, values, _) = slot.read(&actor, &[b"d/expired".to_vec()], 0).unwrap();
                answer.refused == pb::Refusal::None as i32 && values[0].value.is_some() == present
            })
            .count()
    };
    assert!(
        physical_expired(true) >= 2,
        "the expiring row was physically persisted before cleanup"
    );
    sleep(Duration::from_secs(
        expires.saturating_sub(now_seconds()) + 1,
    ))
    .await;
    let rejected = kv::call(
        client,
        &namespace,
        request(write(
            vec![
                set("keep", "must not leak", 0),
                set("growth", &"g".repeat(256), 0),
            ],
            None,
        )),
    )
    .await
    .unwrap_err();
    assert_eq!(rejected.code(), tonic::Code::ResourceExhausted);
    assert!(
        physical_expired(false) >= 2,
        "the rejected growth still durably reclaimed the expired row on a quorum"
    );
    let after = call(
        client,
        &namespace,
        get(&["keep", "remove", "expired", "growth"], 3),
    )
    .await;
    assert_eq!(
        (after.revision, after.committed_at),
        (3, deletion.committed_at),
        "rejected growth and expiry cleanup allocate no namespace revision or new commit timestamp"
    );
    assert_eq!(
        after.items[0].value.as_ref().unwrap().value,
        smaller.as_bytes(),
        "the rejected bulk did not partially overwrite existing data"
    );
    assert!(after.items[1..].iter().all(|item| item.value.is_none()));
}

async fn scenario() -> Vec<String> {
    let handle = Handle::current();
    let fingerprint = Fingerprint::new();
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        fingerprint.clone(),
    ));
    let databases = Arc::new(NoCustomerS3 {
        inner: MemoryFactory::default(),
        fault: Arc::new(CustomerS3Fault::default()),
    });
    let factories = databases.clone();
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || factories.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    let mut slot_nodes = Vec::new();
    let mut slot_stores = Vec::new();
    for i in 0..3 {
        let disk = SimEngine::new(&format!("volume-{i}"), Arc::new(|_| None), None, false);
        let store = Arc::new(Store::new(Arc::new(disk.recorded(fingerprint.clone()))));
        slot_nodes.push(slot(i, store.clone()));
        slot_stores.push(store);
    }
    let api_node = spawn("api", API, || bedrock_api::run(api()));
    for ip in RELAYS {
        spawn(&format!("relay-{ip}"), ip, move || {
            bedrock_relay::run(relay(ip))
        });
    }
    for (i, ip) in QUICKSILVERS.into_iter().enumerate() {
        let name = format!("qs-{i}");
        spawn(&name.clone(), ip, move || {
            bedrock_quicksilver::run(service(&name, ip))
        });
    }
    let gateway = spawn("gateway", GATEWAY, || {
        bedrock_gateway::run(GatewayConfig {
            node: node("gateway", GATEWAY),
            relays: addresses(&RELAYS),
            internal_limit: bedrock_gateway::INTERNAL_LIMIT,
            public_listen: format!("{GATEWAY}:7080").parse().unwrap(),
            public_limit: bedrock_gateway::PUBLIC_LIMIT,
            rate_limits: Vec::new(),
            actor_cache: bedrock_gateway::actors::CACHE,
            sockets: Default::default(),
            deployments_domain: None,
            asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
            api_host: None,
            api: Vec::new(),
            write_token: None,
        })
    });
    let (sim_provider, providers) = harness::sim_providers("eu");
    let compute_nodes: Vec<_> = COMPUTES
        .into_iter()
        .map(|ip| compute(ip, providers.clone()))
        .collect();
    let mut cache_nodes = Vec::new();
    for ip in CACHES {
        let name = format!("kv-{ip}");
        let mut cache_service = service(&name, ip);
        cache_service.datasets.clear();
        let config = bedrock_kv::KvConfig {
            manage_listen: Some(format!("{ip}:7003").parse().unwrap()),
            write_token: Some(TOKEN.into()),
            ..bedrock_kv::KvConfig::from(cache_service)
        };
        cache_nodes.push(spawn(&name, ip, move || bedrock_kv::run(config.clone())).id());
    }
    let nodes = Nodes {
        api: api_node.id(),
        gateway: gateway.id(),
        computes: compute_nodes.iter().map(NodeHandle::id).collect(),
        kv: cache_nodes[0],
    };

    let topology = Topology {
        format_version: actors::FORMAT_VERSION,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: DC.into(),
            cells: vec![CELL.into()],
        }],
        previous_dcs: Vec::new(),
    };
    let regions = BTreeMap::from([("eu".to_owned(), topology.clone())]);
    let namespace = record(NS);
    let other_namespace = record(OTHER);
    let rest_namespace = record(REST_NS);
    let actor = kv::actor(&regions, "eu", NS).unwrap();
    let id = ActorId::parse(&regions, &actor.id).unwrap();
    let members: Vec<_> = COMPUTES
        .iter()
        .map(|ip| rpb::Member {
            node_id: compute_name(ip),
            cell: CELL.into(),
            roles: vec!["compute".into()],
            status: rpb::member::Status::Ready as i32,
            ..Default::default()
        })
        .collect();
    let wake = actors::wake_host(&id, &topology, &members, |_| true)
        .unwrap()
        .unwrap()
        .node_id
        .clone();
    let moved_ip = *COMPUTES.iter().find(|ip| compute_name(ip) != wake).unwrap();

    handle
        .create_node()
        .name("kv-caller")
        .ip("10.0.18.90".parse().unwrap())
        .build()
        .spawn(async move {
            let client = Arc::new(kv::DirectoryView::new(Arc::new(client())));
            until("topology bootstrap", || async {
                put(&topology_key("eu"), topology.encode_to_vec()).await
            })
            .await;
            harness::provision_tenant_key_http(
                &format!("{API}:7002"),
                TOKEN,
                "tenant",
                "eu",
                &sim_provider,
            )
            .await;
            for namespace in [&namespace, &other_namespace, &rest_namespace] {
                until("namespace bootstrap", || async {
                    put(
                        format!("kv/namespaces/{}", namespace.id).as_bytes(),
                        namespace.encode_to_vec(),
                    )
                    .await
                })
                .await;
            }
            until("compute and Gateway members", || async {
                let fresh = self::client();
                (fresh.routes("compute", None).await.ok()?.members.len() == 2
                    && fresh.routes("gateway", None).await.ok()?.members.len() == 1
                    && fresh.routes("kv", None).await.ok()?.members.len() == 2)
                    .then_some(())
            })
            .await;
            // Reading through the real Quicksilver client confirms replicated directory readiness before blocking S3.
            until("namespace directory readable", || async {
                client.record(NS, 0).await.ok()?;
                client.record(OTHER, 0).await.ok()?;
                Topology::read(&client.client, "eu", 0).await.ok()
            })
            .await;
            let held_writer = databases.open("volume", "fault-probe").await.unwrap();
            held_writer.write(vec![(b"k".to_vec(), Some(b"v".to_vec()))]).await.unwrap();
            held_writer.flush().await.unwrap();
            let held_reader = databases.open_reader("volume", "fault-probe").await.unwrap().unwrap();
            assert_eq!(held_reader.get(b"k").await.unwrap(), Some(b"v".to_vec()));
            let mut held_scan = held_writer.snapshot(b"", Duration::from_secs(30)).await.unwrap();
            databases.fault.blocked.store(true, Ordering::Relaxed);
            assert!(
                databases.open("kv", NS).await.is_err(),
                "S3 failure injection is armed"
            );
            assert!(held_writer.get(b"k").await.is_err());
            assert!(held_writer.scan(b"").await.is_err());
            assert!(held_writer.snapshot(b"", Duration::from_secs(30)).await.is_err());
            assert!(held_writer.write(Vec::new()).await.is_err());
            assert!(held_writer.flush().await.is_err());
            assert!(held_writer.close().await.is_err());
            assert!(held_reader.get(b"k").await.is_err());
            assert!(held_reader.scan(b"", None, 1).await.is_err());
            assert!(held_reader.close().await.is_err());
            assert!(held_scan.next().await.is_err());
            assert_eq!(databases.fault.attempts.load(Ordering::Relaxed), 11);
            databases.fault.attempts.store(0, Ordering::Relaxed);
            let mut trace = Vec::new();

            let root = format!("/client/v4/accounts/tenant/storage/kv/namespaces/{REST_NS}");
            let bulk_path = format!("{root}/bulk");
            let bulk = r#"[{"key":"cached","value":"rest-value","metadata":{"source":"rest"}},{"key":"ttl","value":"short","expiration_ttl":60}]"#;
            let response = until("REST bulk write", || async {
                let (status, body) = rest(CACHES[0], "PUT", &bulk_path, bulk).await;
                (status == 200).then_some(body)
            })
            .await;
            assert!(
                serde_json::from_slice::<serde_json::Value>(&response).unwrap()["success"]
                    .as_bool()
                    .unwrap()
            );
            let cached_path = format!("{root}/values/cached?min_revision=1");
            assert_eq!(rest(CACHES[0], "GET", &format!("{root}/values/cached?directory_min_revision={}", u64::MAX), "").await.0, 503);
            let healthy = until("ordinary reads recover after an unreachable caller directory floor", || async {
                let reply = rest(CACHES[0], "GET", &cached_path, "").await;
                (reply.0 == 200).then_some(reply.1)
            }).await;
            assert_eq!(healthy, b"rest-value", "a caller's unreachable floor cannot poison shared observed progress");
            for cache in CACHES {
                let (status, body) = rest(cache, "GET", &cached_path, "").await;
                assert_eq!((status, body), (200, b"rest-value".to_vec()));
            }
            let (status, body) =
                rest(CACHES[0], "GET", &format!("{root}/metadata/cached"), "").await;
            assert_eq!(status, 200);
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()["result"],
                serde_json::json!({"source":"rest"})
            );
            let (status, body) = rest(
                CACHES[1],
                "POST",
                &format!("{root}/bulk/get"),
                r#"{"keys":["cached","absent"],"with_metadata":true,"min_revision":1}"#,
            )
            .await;
            assert_eq!(status, 200);
            let bulk_read: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                bulk_read["result"]["values"]["cached"]["value"],
                "rest-value"
            );
            assert!(bulk_read["result"]["values"]["absent"].is_null());
            let (status, body) = rest(
                CACHES[0],
                "GET",
                &format!("{root}/keys?prefix=c&limit=1"),
                "",
            )
            .await;
            assert_eq!(status, 200);
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()["result"][0]["name"],
                "cached"
            );
            let absent_path = format!("{root}/values/absent");
            assert_eq!(rest(CACHES[0], "GET", &absent_path, "").await.0, 404);
            for compute in &compute_nodes {
                Handle::current().kill(compute.id());
            }
            assert_eq!(
                rest(CACHES[1], "GET", &cached_path, "").await,
                (200, b"rest-value".to_vec()),
                "the cell cache serves without an awake holder"
            );
            let (bound_value, revision) = kv::get(&client, "tenant", REST_NS, b"cached", 1)
                .await
                .unwrap();
            assert_eq!(revision, 1);
            assert_eq!(
                bound_value.unwrap().value,
                b"rest-value",
                "the Worker binding contract reads the cell cache"
            );
            for compute in &compute_nodes {
                Handle::current().restart(compute.id());
            }
            let update =
                r#"[{"key":"cached","value":"new-value"},{"key":"absent","value":"now-present"}]"#;
            until("REST bulk after holder restart", || async {
                (rest(CACHES[0], "PUT", &bulk_path, update).await.0 == 200).then_some(())
            })
            .await;
            assert_eq!(
                rest(
                    CACHES[1],
                    "GET",
                    &format!("{root}/values/cached?min_revision=2"),
                    ""
                )
                .await,
                (200, b"new-value".to_vec()),
                "minimum revision bypasses an older cached value"
            );
            assert_eq!(
                rest(
                    CACHES[0],
                    "GET",
                    &absent_path,
                    ""
                )
                .await,
                (200, b"now-present".to_vec()),
                "absence was not cached"
            );
            assert_eq!(
                rest(
                    CACHES[0],
                    "POST",
                    &format!("{root}/bulk/delete"),
                    r#"["absent"]"#
                )
                .await
                .0,
                200
            );
            assert_eq!(
                rest(
                    CACHES[1],
                    "GET",
                    &format!("{absent_path}?min_revision=3"),
                    ""
                )
                .await
                .0,
                404
            );
            let single = format!("{root}/values/single");
            assert_eq!(rest(CACHES[0], "PUT", &single, "single-value").await.0, 200);
            assert_eq!(
                rest(CACHES[1], "GET", &format!("{single}?min_revision=4"), "").await,
                (200, b"single-value".to_vec())
            );
            assert_eq!(rest(CACHES[1], "DELETE", &single, "").await.0, 200);
            assert_eq!(
                rest(CACHES[0], "GET", &format!("{single}?min_revision=5"), "")
                    .await
                    .0,
                404
            );
            binding_matches_rest(&client, &root, gateway).await;
            trace.push("Worker binding matches REST".into());
            limits_hold(&client, &root).await;
            trace.push("a flooded namespace keeps serving".into());
            sleep(Duration::from_secs(61)).await;
            assert_eq!(rest(CACHES[0], "GET", &format!("{root}/values/ttl?min_revision=5"), "").await.0, 404);
            let warm_started = bedrock_lib::monotonic_now();
            assert_eq!(rest(CACHES[1], "GET", &format!("{root}/values/cached?min_revision=5"), "").await,
                (200, b"new-value".to_vec()), "warm the cache again after the expiry check");
            let warm_deadline = warm_started + Duration::from_secs(60);
            let deleted = until("delete the warm namespace", || async {
                let (status, body) = manage("DELETE", &root, "").await;
                assert!(status == 200 || status == 503, "{status} {body}");
                (status == 200).then(|| body["result"]["revision"].as_u64().unwrap())
            })
            .await;
            assert!(tombstones(&slot_stores, &regions, REST_NS) >= 2);
            let deleted_warm = rest(CACHES[1], "GET", &format!("{root}/values/cached?directory_min_revision={deleted}"), "").await;
            assert!(bedrock_lib::monotonic_now() < warm_deadline, "cache response arrived after expiry; deletion was not proved");
            assert_eq!(deleted_warm.0, 404, "a still-warm value is not found at the deletion's revision");
            assert_eq!(rest(CACHES[1], "GET", &format!("{root}/values/cached"), "").await.0, 404, "the cache retains its observed deletion floor without a caller minimum");
            assert!(bedrock_lib::monotonic_now() < warm_deadline, "cache expired before the observed-floor check");
            // The node that deleted it needs no floor.
            for (method, path, body) in [
                ("GET", "values/cached", ""),
                ("PUT", "values/cached", "revive"),
                ("DELETE", "values/cached", ""),
                ("GET", "keys", ""),
            ] {
                assert_eq!(rest(CACHES[0], method, &format!("{root}/{path}"), body).await.0, 404, "{method} {path}");
            }
            assert_eq!(manage("DELETE", &root, "").await.0, 404, "nothing is left to delete");
            trace.push("REST bulk HRW cache minimum absence deletion".into());

            let empty = until("empty namespace holder ready", || async {
                kv::call(&client, &namespace, request(get(&["missing"], 0)))
                    .await
                    .ok()
            })
            .await;
            assert_eq!(
                empty.revision, 0,
                "the initial actor claim allocates no data revision"
            );
            assert!(empty.items[0].value.is_none());
            trace.push("empty revision0".into());

            let expires = now_seconds() + 61;
            let first_request = write(
                vec![
                    set("a", "first", 0),
                    set("b", "second", 0),
                    set("ttl", "expires", expires),
                ],
                Some("first"),
            );
            let first = until("first KV quorum write", || async {
                kv::call(&client, &namespace, request(first_request.clone()))
                    .await
                    .ok()
            })
            .await;
            assert_eq!(first.revision, 1, "claims are not namespace revisions");
            assert_eq!(
                databases.fault.attempts.load(Ordering::Relaxed),
                0,
                "write never asks customer S3"
            );
            trace.push(format!("write {}", first.revision));

            let read = call(&client, &namespace, get(&["a", "missing"], 1)).await;
            assert_eq!(read.revision, 1);
            assert_eq!(read.items[0].value.as_ref().unwrap().value, b"first");
            assert!(
                read.items[1].value.is_none(),
                "absence carries namespace revision"
            );
            let wrong_tenant = Request {
                tenant: "someone-else".into(),
                operation: Some(get(&["a"], 1)),
                ..Default::default()
            };
            assert_eq!(
                kv::call(&client, &namespace, wrong_tenant)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );

            let rejected = write(
                vec![
                    set("a", "must not leak", 0),
                    set("overflow", &"x".repeat(512), 0),
                ],
                None,
            );
            assert_eq!(
                kv::call(&client, &namespace, request(rejected))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::ResourceExhausted
            );
            let unchanged = call(&client, &namespace, get(&["a", "overflow"], 1)).await;
            assert_eq!(unchanged.revision, 1);
            assert_eq!(unchanged.items[0].value.as_ref().unwrap().value, b"first");
            assert!(
                unchanged.items[1].value.is_none(),
                "rejected bulk has no partial result"
            );
            trace.push("quota rejection atomic".into());

            let isolated = call(&client, &other_namespace, get(&["a"], 0)).await;
            assert_eq!(isolated.revision, 0);
            assert!(isolated.items[0].value.is_none());
            assert_eq!(
                call(
                    &client,
                    &other_namespace,
                    write(vec![set("a", "other tenant namespace", 0)], None)
                )
                .await
                .revision,
                1
            );
            assert_eq!(
                call(&client, &namespace, get(&["a"], 1)).await.items[0]
                    .value
                    .as_ref()
                    .unwrap()
                    .value,
                b"first"
            );
            trace.push("namespace isolation".into());

            let second = call(
                &client,
                &namespace,
                write(
                    vec![
                        Mutation {
                            key: b"b".to_vec(),
                            value: None,
                            ..Default::default()
                        },
                        set("a", "replacement", 0),
                        set("a", "last wins", 0),
                        set("c", "third", 0),
                    ],
                    Some("second"),
                ),
            )
            .await;
            assert_eq!(second.revision, 2);
            let list = |after| {
                Operation::List(List {
                    prefix: Vec::new(),
                    after,
                    limit: 1,
                    min_revision: 2,
                })
            };
            let page = call(&client, &namespace, list(None)).await;
            assert_eq!(page.items.len(), 1);
            assert_eq!(page.items[0].key, b"a");
            assert!(page.items[0].value.as_ref().unwrap().value.is_empty());
            assert_eq!(
                page.items[0].value.as_ref().unwrap().metadata.as_deref(),
                Some("{\"kind\":\"test\"}")
            );
            let next = call(&client, &namespace, list(page.cursor)).await;
            assert_eq!(next.items[0].key, b"c", "deleted b is not listed");
            trace.push("list a,c".into());

            // Sleeping releases the first claim. Wake explicitly on the other host, then follow the Gateway redirect.
            sleep(IDLE + Duration::from_secs(3)).await;
            let direct =
                pb::actors_client::ActorsClient::connect(format!("http://{moved_ip}:7000"))
                    .await
                    .unwrap();
            let moved = until("wake namespace on another holder", || {
                let mut direct = direct.clone();
                let actor = actor.clone();
                async move {
                    let reply = direct
                        .invoke(pb::InvokeRequest {
                            actor: Some(actor),
                            payload: request(get(&["missing"], 2)).encode_to_vec(),
                            ..Default::default()
                        })
                        .await
                        .ok()?
                        .into_inner();
                    if reply.redirect || reply.code != 0 {
                        return None;
                    }
                    let reply = Reply::decode(reply.payload.as_slice()).ok()?;
                    (reply.code == 0).then_some(reply)
                }
            })
            .await;
            assert_eq!(
                moved.revision, 2,
                "a new volume claim leaves namespace revision unchanged"
            );
            assert!(moved.items[0].value.is_none());
            let retried = call(&client, &namespace, first_request).await;
            assert_eq!(
                (retried.revision, retried.committed_at),
                (first.revision, first.committed_at),
                "retry on another holder keeps original result"
            );
            let changed_retry = call(
                &client,
                &namespace,
                write(
                    vec![set("different-retry-body", "must not apply", 0)],
                    Some("first"),
                ),
            )
            .await;
            assert_eq!(
                (changed_retry.revision, changed_retry.written_keys),
                (first.revision, 3)
            );
            assert!(
                call(&client, &namespace, get(&["different-retry-body"], 2))
                    .await
                    .items[0]
                    .value
                    .is_none()
            );
            assert_eq!(
                call(&client, &namespace, get(&["a"], 2)).await.items[0]
                    .value
                    .as_ref()
                    .unwrap()
                    .value,
                b"last wins",
                "retry did not apply its old mutation"
            );
            trace.push("move revision2 retry1".into());

            sleep(Duration::from_secs(62)).await;
            let expired = call(&client, &namespace, get(&["ttl", "b"], 2)).await;
            assert_eq!(expired.revision, 2);
            assert!(expired.items.iter().all(|item| item.value.is_none()));
            let after_expiry = call(
                &client,
                &namespace,
                Operation::List(List {
                    prefix: Vec::new(),
                    after: None,
                    limit: 1000,
                    min_revision: 2,
                }),
            )
            .await;
            assert_eq!(
                after_expiry
                    .items
                    .iter()
                    .map(|item| item.key.as_slice())
                    .collect::<Vec<_>>(),
                [b"a".as_slice(), b"c".as_slice()]
            );
            let compacted = call(&client, &namespace, Operation::Compact(true)).await;
            assert_eq!(
                compacted.revision, 2,
                "compaction does not allocate data revisions"
            );
            trace.push("expiry and compaction revision2".into());

            Box::pin(deletes(&client, &regions, &slot_stores, &nodes)).await;
            assert_eq!(
                call(&client, &namespace, get(&["a"], 2)).await.items[0]
                    .value
                    .as_ref()
                    .unwrap()
                    .value,
                b"last wins",
                "a delete touches no other namespace"
            );
            trace.push("deletes finish after each step, isolated".into());

            // A single surviving slot cannot acknowledge a new data entry. Restarts retain each slot's fsynced state.
            for slot in &slot_nodes[..2] {
                Handle::current().kill(slot.id());
            }
            let minority = write(
                vec![
                    set("unacked-left", "minority", 0),
                    set("unacked-right", "minority", 0),
                ],
                Some("minority"),
            );
            let unavailable = kv::call(&client, &namespace, request(minority.clone()))
                .await
                .unwrap_err();
            assert_eq!(unavailable.code(), tonic::Code::Unavailable);
            for slot in &slot_nodes[..2] {
                Handle::current().restart(slot.id());
            }
            let recovered = until("quorum returns with committed state", || async {
                kv::call(
                    &client,
                    &namespace,
                    request(get(&["a", "unacked-left", "unacked-right"], 2)),
                )
                .await
                .ok()
            })
            .await;
            assert!((2..=3).contains(&recovered.revision));
            assert_eq!(
                recovered.items[0].value.as_ref().unwrap().value,
                b"last wins"
            );
            let left = recovered.items[1]
                .value
                .as_ref()
                .map(|value| value.value.as_slice());
            let right = recovered.items[2]
                .value
                .as_ref()
                .map(|value| value.value.as_slice());
            assert_eq!(left, right, "an ambiguous bulk is still atomic");
            assert_eq!(recovered.revision, if left.is_some() { 3 } else { 2 });
            assert!(left.is_none() || left == Some(b"minority".as_slice()));
            let resolved = call(&client, &namespace, minority.clone()).await;
            let retried = call(&client, &namespace, minority).await;
            assert_eq!(
                resolved.revision, 3,
                "retry applies or recovers the ambiguous batch once"
            );
            assert_eq!(
                (retried.revision, retried.committed_at),
                (resolved.revision, resolved.committed_at)
            );
            let resolved_values = call(&client, &namespace, get(&["unacked-left", "unacked-right"], 3)).await;
            assert_eq!(resolved_values.revision, 3);
            assert_eq!(resolved_values.items.len(), 2);
            for (item, expected) in resolved_values.items.into_iter().zip([b"unacked-left".as_slice(), b"unacked-right".as_slice()]) {
                assert_eq!(item.key, expected);
                assert_eq!(item.value.unwrap().value, b"minority");
            }
            assert_eq!(
                call(
                    &client,
                    &namespace,
                    write(vec![set("healthy", "quorum", 0)], None)
                )
                .await
                .revision,
                4
            );
            trace.push(format!(
                "minority recovery{} retry3 next4",
                recovered.revision
            ));
            reduced_quota(&client, &regions, &slot_stores).await;
            trace.push("lowered quota shrinks and rejected growth persists expiry cleanup at revision3".into());
            assert_eq!(
                databases.fault.attempts.load(Ordering::Relaxed),
                0,
                "all holder I/O used volume quorum"
            );
            trace
        })
        .await
        .unwrap()
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread resets the simulator's seeded map hashing.
fn run(seed: u64) -> Vec<String> {
    // The debug orchestration future includes every service and REST scenario.
    std::thread::Builder::new().stack_size(64 << 20).spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.set_time_limit(Duration::from_secs(2400));
        runtime.block_on(Box::pin(scenario()))
    }).unwrap().join().unwrap_or_else(|failure| {
        eprintln!("Replay: BEDROCK_KV_ACTOR_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test kv_actor -- --nocapture");
        std::panic::resume_unwind(failure)
    })
}

#[test]
fn kv_quorum_bulk_retry_move_reads_expiry_and_namespaces_replay() {
    let seeds = std::env::var("BEDROCK_KV_ACTOR_SEED")
        .map(|s| vec![s.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("KV actor seed {seed}: {first:?}");
    }
}
