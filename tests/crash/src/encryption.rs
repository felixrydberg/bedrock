//! #231 / E-07: real OS `SIGKILL` RocksDB crash test over real `bedrock-volume` `Store`/`Service`,
//! `ActorHost`, `ActorCrypto`, SQLite VFS `Storage`, and `kv_handler` without requiring Docker or S3.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::crypto::{
    ActorCrypto, ActorTenant, ActorTenantResolver, QuicksilverTenantResolver,
};
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::storage::Storage;
use bedrock_compute::actors::volume::{self, Host, Slot};
use bedrock_compute::builtin::kv_handler;
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, Instance, RustExecutor};
use bedrock_lib::actors::{self, ActorId, Dc, Kind, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::aead::{self, Aad, HEADER_LEN, MAGIC, NONCE_LEN};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::directory::{TenantKeyManager, TenantKeyResolver};
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::{
    CryptoError, Dek, DerivedKey, KekRef, KeyProvider, KeyVersion, WrappedDek,
};
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::kv;
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::replication::pb as rep_pb;
use bedrock_lib::storage::rocksdb::{RocksDbAdapter, RocksDbOptions};
use bedrock_lib::storage::{KeyRange, StorageEngine, WriteBatch, WriteOp};
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use bedrock_lib::volume::volume_server::VolumeServer;
use bedrock_volume::serve::Service;
use bedrock_volume::store::Store;
use futures_util::Stream;
use prost::Message;
use tokio::time::sleep;
use tonic::{Code, Request, Response, Status, Streaming};

const CELLS: [&str; 3] = ["eu-1a", "eu-1b", "eu-1c"];
const TENANT_ID: &str = "tenant-crash";
const REGION: &str = "eu";
const KV_NS_ID: &str = "0123456789abcdef0123456789abcdef";
const KEK_URI: &str = "static://eu/kek-crash-1";

const SQLITE_SECRET_MARKER_1: &str = "PLAINTEXT_SQLITE_SECRET_MARKER_231_ROW1";
const SQLITE_SECRET_MARKER_2: &str = "PLAINTEXT_SQLITE_SECRET_MARKER_231_ROW2";
const KV_SECRET_MARKER_1: &[u8] = b"PLAINTEXT_KV_SECRET_MARKER_231_ALPHA";
const KV_SECRET_MARKER_2: &[u8] = b"PLAINTEXT_KV_SECRET_MARKER_231_BETA";

const ENV_CHILD: &str = "BEDROCK_ENCRYPTION_CRASH_CHILD";
const ENV_DIR: &str = "BEDROCK_ENCRYPTION_CRASH_DIR";
const ENV_QS: &str = "BEDROCK_ENCRYPTION_CRASH_QS";
const READY_MARKER: &str = "READY";

type Frames = Pin<Box<dyn Stream<Item = Result<rep_pb::RelayFrame, Status>> + Send>>;

/// Deterministic KMS provider shared by parent and child processes using XChaCha20-Poly1305 AEAD.
struct StaticKeyProvider;

impl StaticKeyProvider {
    fn kek() -> DerivedKey {
        DerivedKey::from_bytes([0x5Au8; 32])
    }

    fn aad(kek_ref: &KekRef) -> Aad {
        Aad::actor_meta(
            "crash-kms",
            kek_ref.as_str().as_bytes(),
            KeyVersion::first(),
        )
    }
}

#[async_trait]
impl KeyProvider for StaticKeyProvider {
    fn provider_name(&self) -> &'static str {
        "static-crash"
    }

    async fn wrap(&self, kek_ref: &KekRef, dek: &Dek) -> Result<WrappedDek, CryptoError> {
        let sealed = aead::encrypt(
            &Self::kek(),
            KeyVersion::first(),
            &Self::aad(kek_ref),
            dek.as_bytes(),
        )?;
        WrappedDek::new(sealed)
    }

    async fn unwrap(&self, kek_ref: &KekRef, wrapped: &WrappedDek) -> Result<Dek, CryptoError> {
        let (_, plaintext) = aead::decrypt(
            &Self::kek(),
            Some(KeyVersion::first()),
            &Self::aad(kek_ref),
            wrapped.as_bytes(),
        )?;
        let raw: [u8; 32] = plaintext
            .as_slice()
            .try_into()
            .map_err(|_| CryptoError::Corruption("unwrapped DEK length mismatch".into()))?;
        Ok(Dek::from_bytes(raw))
    }

    async fn rewrap(
        &self,
        kek_ref: &KekRef,
        wrapped: &WrappedDek,
    ) -> Result<WrappedDek, CryptoError> {
        let dek = self.unwrap(kek_ref, wrapped).await?;
        self.wrap(kek_ref, &dek).await
    }
}

#[derive(Default)]
struct QsState {
    revision: u64,
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl QsState {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> u64 {
        self.revision += 1;
        self.entries.insert(key, value);
        self.revision
    }
}

struct MockReads {
    state: Arc<Mutex<QsState>>,
}

#[tonic::async_trait]
impl rep_pb::reads_server::Reads for MockReads {
    async fn get(
        &self,
        request: Request<rep_pb::GetRequest>,
    ) -> Result<Response<rep_pb::GetReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        if state.revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        Ok(Response::new(rep_pb::GetReply {
            revision: state.revision,
            value: state.entries.get(&req.key).cloned(),
        }))
    }

    async fn list(
        &self,
        request: Request<rep_pb::ListRequest>,
    ) -> Result<Response<rep_pb::ListReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        if state.revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        let entries = state
            .entries
            .iter()
            .filter(|(k, _)| k.starts_with(&req.prefix) && **k > req.start_after)
            .take(req.limit as usize)
            .map(|(k, v)| rep_pb::StateEntry {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        Ok(Response::new(rep_pb::ListReply {
            revision: state.revision,
            entries,
            more: false,
        }))
    }
}

struct MockRelay {
    table: rep_pb::RoutesReply,
}

#[tonic::async_trait]
impl rep_pb::relay_server::Relay for MockRelay {
    type SessionStream = Frames;

    async fn session(
        &self,
        _: Request<Streaming<rep_pb::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        Err(Status::unimplemented("routes only"))
    }

    async fn routes(
        &self,
        _: Request<rep_pb::RoutesRequest>,
    ) -> Result<Response<rep_pb::RoutesReply>, Status> {
        Ok(Response::new(self.table.clone()))
    }

    async fn cells(
        &self,
        _: Request<rep_pb::CellsRequest>,
    ) -> Result<Response<rep_pb::CellsReply>, Status> {
        Err(Status::unimplemented("routes only"))
    }
}

#[derive(Clone)]
struct MockBulks {
    state: Arc<Mutex<QsState>>,
}

#[async_trait]
impl Bulks for MockBulks {
    async fn commit(
        &self,
        _dataset: &str,
        _namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, cdn::Error> {
        let mut state = self.state.lock().unwrap();
        if let Some(exp) = expected
            && state.revision != exp
        {
            return Err(cdn::Error::Conflict(state.revision));
        }
        state.revision += 1;
        for (k, v) in changes {
            match v {
                Some(val) => {
                    state.entries.insert(k, val);
                }
                None => {
                    state.entries.remove(&k);
                }
            }
        }
        Ok(state.revision)
    }
}

async fn serve(router: tonic::transport::server::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        let next = listener.accept().await.map(|(stream, _)| stream);
        Some((next, listener))
    });
    tokio::spawn(router.serve_with_incoming(incoming));
    addr.to_string()
}

struct MockQs {
    state: Arc<Mutex<QsState>>,
    bulks: MockBulks,
    relay_addr: String,
}

impl MockQs {
    async fn start() -> Self {
        let state = Arc::new(Mutex::new(QsState::default()));
        let holder_addr = serve(tonic::transport::Server::builder().add_service(
            rep_pb::reads_server::ReadsServer::new(MockReads {
                state: state.clone(),
            }),
        ))
        .await;
        let range = rep_pb::Range {
            owners: vec![rep_pb::range::Owner {
                generation: 0,
                node_id: "qs-1".into(),
                state: rep_pb::range::owner::State::Ready as i32,
            }],
        };
        let member = rep_pb::Member {
            node_id: "qs-1".into(),
            service: QUICKSILVER.into(),
            cell: CELLS[0].into(),
            address: holder_addr,
            datasets: vec![QUICKSILVER.into()],
            ..Default::default()
        };
        let table = rep_pb::RoutesReply {
            revision: 1,
            current: true,
            entries: vec![
                rep_pb::StateEntry {
                    key: format!("range/{QUICKSILVER}/{:016x}", 0u64).into_bytes(),
                    value: range.encode_to_vec(),
                },
                rep_pb::StateEntry {
                    key: b"qs-1".to_vec(),
                    value: member.encode_to_vec(),
                },
            ],
            cell: CELLS[0].into(),
        };
        let relay_addr = serve(
            tonic::transport::Server::builder()
                .add_service(rep_pb::relay_server::RelayServer::new(MockRelay { table })),
        )
        .await;
        let bulks = MockBulks {
            state: state.clone(),
        };
        Self {
            state,
            bulks,
            relay_addr,
        }
    }
}

struct FixedPlacement([Slot; 3]);

#[async_trait]
impl Placement for FixedPlacement {
    async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        Ok((self.0.clone(), 1))
    }
}

struct RocksVolumeCluster {
    engines: Vec<Arc<RocksDbAdapter>>,
    placement: Arc<FixedPlacement>,
}

impl RocksVolumeCluster {
    async fn open(admin: &Arc<Admin>, root: &Path) -> Self {
        let mut engines = Vec::with_capacity(3);
        let mut slots = Vec::with_capacity(3);
        for (i, cell) in CELLS.iter().enumerate() {
            let slot_dir = root.join(format!("slot-{i}"));
            fs::create_dir_all(&slot_dir).unwrap();
            let name = format!("volume-{i}");
            let engine = Arc::new(
                RocksDbAdapter::open(&slot_dir, &name, &RocksDbOptions::default()).unwrap(),
            );
            let store = Arc::new(Store::new(engine.clone()));
            let service = Service::new(admin, store, &name, cell, "arn1").unwrap();
            let owner = Owner {
                node: name.clone(),
                state: State::Ready,
            };
            *service.directory.write().unwrap() = BTreeMap::from([(0, vec![owner])]);
            let addr =
                serve(tonic::transport::Server::builder().add_service(VolumeServer::new(service)))
                    .await;
            engines.push(engine);
            slots.push(Slot {
                cell: (*cell).into(),
                address: addr,
                identity: tls::Identity {
                    service: "volume".into(),
                    cell: (*cell).into(),
                    node_id: name,
                    host: "127.0.0.1".into(),
                },
            });
        }
        let placement = Arc::new(FixedPlacement([
            slots[0].clone(),
            slots[1].clone(),
            slots[2].clone(),
        ]));
        Self { engines, placement }
    }

    async fn wait_for_key_on_all_slots(&self, raw_key: &[u8]) {
        for _ in 0..100 {
            if self
                .engines
                .iter()
                .all(|engine| engine.get(raw_key).unwrap().is_some())
            {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for raw key {raw_key:?} on all 3 RocksDB slots");
    }

    async fn wait_for_value_change_on_all_slots(&self, raw_key: &[u8], previous: &[u8]) -> Vec<u8> {
        let mut last_changed = 0usize;
        for _ in 0..250 {
            let mut changed_value = None;
            let mut changed = 0usize;
            for engine in &self.engines {
                if let Some(val) = engine
                    .get(raw_key)
                    .unwrap()
                    .and_then(|bytes| pb::OverlayRecord::decode(bytes.as_slice()).ok())
                    .and_then(|rec| rec.value)
                    && val.as_slice() != previous
                {
                    changed += 1;
                    if changed_value.is_none() {
                        changed_value = Some(val);
                    }
                }
            }
            last_changed = changed;
            if changed == self.engines.len() {
                return changed_value.expect("changed == engines.len()");
            }
            sleep(Duration::from_millis(20)).await;
        }
        panic!(
            "timed out waiting for updated ciphertext on all slots (changed={last_changed}/{}) for key {raw_key:?}",
            self.engines.len()
        );
    }

    fn read_overlay_value(&self, raw_key: &[u8]) -> Vec<u8> {
        let bytes = self.engines[0]
            .get(raw_key)
            .unwrap()
            .expect("expected overlay record in slot 0");
        let record = pb::OverlayRecord::decode(bytes.as_slice()).unwrap();
        record.value.expect("expected overlay record value")
    }

    fn tamper_overlay_value(&self, raw_key: &[u8]) {
        let mut modified = 0usize;
        for engine in &self.engines {
            if let Some(bytes) = engine.get(raw_key).unwrap() {
                let mut record = pb::OverlayRecord::decode(bytes.as_slice()).unwrap();
                let value = record.value.as_mut().expect("overlay value present");
                let last = value.len() - 1;
                value[last] ^= 0x01;
                let mut batch = WriteBatch::default();
                batch.ops.push(WriteOp::Put {
                    key: raw_key.to_vec(),
                    value: record.encode_to_vec(),
                });
                engine.write(batch).unwrap();
                modified += 1;
            }
        }
        assert!(
            modified >= 2,
            "expected tampered overlay record in at least a quorum of slots, got {modified}"
        );
    }
}

struct StaticTenant {
    tenant_id: String,
    region: String,
}

#[async_trait]
impl ActorTenantResolver for StaticTenant {
    async fn resolve(&self, _actor: &pb::Actor) -> Result<ActorTenant, CryptoError> {
        Ok(ActorTenant {
            tenant_id: self.tenant_id.clone(),
            region: self.region.clone(),
        })
    }
}

struct StorageCaptureExecutor {
    storages: Arc<Mutex<BTreeMap<String, Storage>>>,
}

struct NoopInstance;

#[async_trait]
impl Instance for NoopInstance {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        Ok(request)
    }
}

#[async_trait]
impl Executor for StorageCaptureExecutor {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        if let ExecutionSpec::Actor { actor, storage } = spec {
            self.storages.lock().unwrap().insert(actor.id, storage);
        }
        Ok(Box::new(NoopInstance))
    }
}

struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn make_topology() -> (actors::Regions, Topology) {
    let topology = Topology {
        format_version: actors::FORMAT_VERSION,
        region: REGION.into(),
        version: 1,
        dcs: vec![Dc {
            name: "arn1".into(),
            cells: vec![CELLS[0].into()],
        }],
        ..Default::default()
    };
    (
        BTreeMap::from([(REGION.into(), topology.clone())]),
        topology,
    )
}

fn do_actor() -> pb::Actor {
    let (regions, _) = make_topology();
    let id = ActorId::from_name(&regions, REGION, "ns", "crash-do-1")
        .unwrap()
        .to_string();
    pb::Actor {
        namespace: "ns".into(),
        id,
        kind: Kind::Do as i32,
    }
}

fn kv_actor() -> pb::Actor {
    let (regions, _) = make_topology();
    kv::actor(&regions, REGION, KV_NS_ID).unwrap()
}

fn seed_kv_namespace(qs: &MockQs) -> pb::Actor {
    let (regions, topology) = make_topology();
    let mut state = qs.state.lock().unwrap();
    state.put(actors::topology_key(REGION), topology.encode_to_vec());
    let record = kv::Record {
        format_version: kv::FORMAT_VERSION,
        id: KV_NS_ID.into(),
        tenant: TENANT_ID.into(),
        title: "crash-kv".into(),
        home_region: REGION.into(),
        storage: kv::storage_id(KV_NS_ID),
        cache_ttl_seconds: kv::CACHE_TTL_SECONDS,
        ..Default::default()
    };
    state.put(kv::namespace_key(KV_NS_ID), record.encode_to_vec());
    kv::actor(&regions, REGION, KV_NS_ID).unwrap()
}

fn raw_overlay_key(actor: &pb::Actor, key: &[u8]) -> Vec<u8> {
    let hash = ActorId::hash_of(&actor.id).unwrap();
    let mut raw_key =
        Vec::with_capacity(12 + actor.namespace.len() + actor.id.len() + 5 + key.len());
    raw_key.extend_from_slice(b"s/");
    raw_key.extend_from_slice(&hash.to_be_bytes());
    raw_key.extend_from_slice(actor.namespace.as_bytes());
    raw_key.push(0);
    raw_key.extend_from_slice(actor.id.as_bytes());
    raw_key.push(0);
    raw_key.extend_from_slice(b"data/");
    raw_key.extend_from_slice(key);
    raw_key
}

fn new_client(admin: &Arc<Admin>, relay_addr: &str) -> Arc<Client> {
    let peers = Arc::new(Peers::new(admin));
    Arc::new(Client::new(
        admin,
        peers,
        vec![relay_addr.to_owned()],
        String::new(),
    ))
}

fn make_host(
    admin: &Arc<Admin>,
    host_name: &str,
    placement: Arc<dyn Placement>,
    crypto: Arc<ActorCrypto>,
    rust: Arc<dyn Executor>,
    sandbox: Arc<dyn Executor>,
) -> ActorHost {
    let holder = pb::Holder {
        cell: CELLS[0].into(),
        host: host_name.into(),
    };
    let volume = Host::start(Arc::new(Peers::new(admin)), holder);
    ActorHost::new(
        admin, CELLS[0], "arn1", volume, placement, rust, sandbox, crypto,
    )
}

async fn acquire_retrying(
    host: &ActorHost,
    actor: &pb::Actor,
) -> Arc<bedrock_compute::actors::host::Awake> {
    for _ in 0..60 {
        match host.acquire(actor).await {
            Ok(awake) => return awake,
            Err(Error::Redirect(_)) => sleep(Duration::from_millis(250)).await,
            Err(err) => panic!("acquire failed unexpectedly: {err}"),
        }
    }
    panic!("actor did not release/transfer lease within retry budget");
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn scan_directory_for_markers(dir: &Path) -> (usize, usize, usize) {
    let mut sst_count = 0usize;
    let mut wal_count = 0usize;
    let mut manifest_count = 0usize;

    let mut paths: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    paths.sort();

    for path in paths {
        if !path.is_file() {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if name.ends_with(".sst") {
            sst_count += 1;
        } else if name.ends_with(".log") {
            wal_count += 1;
        } else if name.starts_with("MANIFEST-") {
            manifest_count += 1;
        }

        let bytes = fs::read(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
        for secret in [
            SQLITE_SECRET_MARKER_1.as_bytes(),
            SQLITE_SECRET_MARKER_2.as_bytes(),
            b"SQLite format 3".as_slice(),
            KV_SECRET_MARKER_1,
            KV_SECRET_MARKER_2,
        ] {
            assert!(
                !contains_bytes(&bytes, secret),
                "plaintext marker leaked in RocksDB file {}",
                path.display()
            );
        }
    }

    (sst_count, wal_count, manifest_count)
}

fn aead_failure_count(admin: &Admin) -> u64 {
    let text = admin.render();
    let mut total = 0u64;
    for line in text.lines() {
        if line.starts_with("bedrock_crypto_aead_failures_total")
            && let Some(val) = line.split_whitespace().last()
            && let Ok(n) = val.parse::<u64>()
        {
            total += n;
        }
    }
    total
}

/// Child-process entry point: opens real RocksDB-backed Volume `Store` + `Service`, writes
/// encrypted SQLite rows and KV entries through the real `ActorHost` + `ActorCrypto` paths,
/// compacts to SSTs plus live WAL entries, prints `READY`, and blocks until `SIGKILL`.
pub async fn rocksdb_encryption_crash_child() {
    let root = PathBuf::from(std::env::var_os(ENV_DIR).expect("missing crash dir env var"));
    let relay_addr = std::env::var(ENV_QS).expect("missing crash qs env var");

    let admin = Admin::new();
    let volumes = RocksVolumeCluster::open(&admin, &root).await;
    let client = new_client(&admin, &relay_addr);
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let providers: BTreeMap<String, Arc<dyn KeyProvider>> = BTreeMap::from([(
        REGION.into(),
        Arc::new(StaticKeyProvider) as Arc<dyn KeyProvider>,
    )]);
    let resolver = Arc::new(TenantKeyResolver::new(
        client.clone(),
        cache,
        Arc::new(RegionKeyProviders::from(providers)),
    ));

    let do_actor = do_actor();
    let kv_actor = kv_actor();

    // 1. Write encrypted SQLite row 1 through real ActorHost + ActorCrypto + Storage.
    let storages = Arc::new(Mutex::new(BTreeMap::new()));
    let capture = Arc::new(StorageCaptureExecutor {
        storages: storages.clone(),
    });
    let sql_crypto = Arc::new(ActorCrypto::new(
        resolver.clone(),
        Arc::new(StaticTenant {
            tenant_id: TENANT_ID.into(),
            region: REGION.into(),
        }),
    ));
    let sql_host = make_host(
        &admin,
        "compute-child-sql",
        volumes.placement.clone(),
        sql_crypto,
        capture.clone(),
        capture,
    );
    sql_host.acquire(&do_actor).await.unwrap();
    let sql_storage = storages.lock().unwrap()[&do_actor.id].clone();
    sql_storage
        .sql(|tx| {
            tx.execute_batch(&format!(
                "CREATE TABLE secrets (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
                 INSERT INTO secrets (id, body) VALUES (1, '{SQLITE_SECRET_MARKER_1}');"
            ))
        })
        .await
        .unwrap()
        .unwrap();

    // 2. Write encrypted KV entry 1 through real kv_handler + QuicksilverTenantResolver.
    let directory = Arc::new(kv::DirectoryView::new(client.clone()));
    let kv_crypto = Arc::new(ActorCrypto::new(
        resolver,
        Arc::new(QuicksilverTenantResolver::new(client)),
    ));
    let rust = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&admin, directory),
    )]));
    let kv_host = make_host(
        &admin,
        "compute-child-kv",
        volumes.placement.clone(),
        kv_crypto,
        rust.clone(),
        rust,
    );
    let awake_kv = kv_host.acquire(&kv_actor).await.unwrap();
    let put1 = kv::Request {
        tenant: TENANT_ID.into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("alpha", KV_SECRET_MARKER_1.to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep1 = kv::Reply::decode(
        awake_kv
            .invoke(put1.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep1.code, 0, "{}", rep1.message);

    // Wait for quorum replication onto all 3 slots, then compact to guarantee .sst files on disk.
    volumes
        .wait_for_key_on_all_slots(&raw_overlay_key(&do_actor, &0u32.to_be_bytes()))
        .await;
    volumes
        .wait_for_key_on_all_slots(&raw_overlay_key(&kv_actor, b"d/alpha"))
        .await;
    for engine in &volumes.engines {
        engine.compact(&KeyRange::all()).unwrap();
    }

    // 3. Write a second encrypted SQLite row and KV entry without compacting so live WAL (.log)
    // records also exist on disk at the moment of SIGKILL.
    sql_storage
        .sql(|tx| {
            tx.execute(
                "INSERT INTO secrets (id, body) VALUES (2, ?1)",
                [SQLITE_SECRET_MARKER_2],
            )
        })
        .await
        .unwrap()
        .unwrap();
    let put2 = kv::Request {
        tenant: TENANT_ID.into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![kv::put("beta", KV_SECRET_MARKER_2.to_vec(), None, None, None).unwrap()],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep2 = kv::Reply::decode(
        awake_kv
            .invoke(put2.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep2.code, 0, "{}", rep2.message);
    volumes
        .wait_for_key_on_all_slots(&raw_overlay_key(&kv_actor, b"d/beta"))
        .await;

    // Signal readiness to parent on its own line (libtest may prefix stdout with the test name)
    // and block forever so Store/RocksDbAdapter are never dropped cleanly.
    println!("\n{READY_MARKER}");
    std::io::stdout().flush().unwrap();
    std::future::pending::<()>().await;
}

/// Spawns a real child process, kills it with `SIGKILL` after encrypted SQLite + KV writes are
/// persisted to real RocksDB SSTs and WALs, scans every raw file on disk for plaintext opacity,
/// then reopens the killed RocksDB directories through real `Store` + `Service` + `ActorHost` +
/// `ActorCrypto` to verify recovery, nonce uniqueness, and `Code::DataLoss` tamper detection.
pub async fn rocksdb_encryption_crash_and_tamper() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Start MockQs and provision the tenant key + KV namespace metadata.
    let qs = MockQs::start().await;
    let kv_actor = seed_kv_namespace(&qs);
    let do_actor = do_actor();

    let setup_admin = Admin::new();
    let setup_client = new_client(&setup_admin, &qs.relay_addr);
    let manager = TenantKeyManager::new(setup_client, qs.bulks.clone());
    let kek = KekRef::new(KEK_URI).unwrap();
    manager
        .provision(TENANT_ID, REGION, &kek, &StaticKeyProvider)
        .await
        .unwrap();

    // 2. Self-exec child process to write encrypted SQLite + KV records to real RocksDB.
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "encryption_rocksdb_crash_and_tamper_child",
            "--nocapture",
        ])
        .env(ENV_CHILD, "1")
        .env(ENV_DIR, dir.path())
        .env(ENV_QS, &qs.relay_addr)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut guard = ChildGuard(Some(child));

    let ready = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::task::spawn_blocking(move || {
            let reader = BufReader::new(stdout);
            for line in reader.lines() {
                let line = line.unwrap();
                if line.trim() == READY_MARKER {
                    return true;
                }
            }
            false
        }),
    )
    .await
    .expect("timed out waiting for child READY marker")
    .unwrap();
    assert!(ready, "child exited before printing READY marker");

    // 3. Real OS SIGKILL (never allowing clean Store/RocksDB shutdown).
    let mut child = guard.0.take().unwrap();
    child.kill().unwrap();
    let exit_status = child.wait().unwrap();
    assert!(
        !exit_status.success(),
        "expected non-zero exit status from SIGKILL, got {exit_status:?}"
    );

    // 4. Scan every raw file across all 3 RocksDB slot directories for plaintext secret markers.
    let mut total_ssts = 0usize;
    let mut total_wals = 0usize;
    let mut total_manifests = 0usize;
    for i in 0..3 {
        let (ssts, wals, manifests) =
            scan_directory_for_markers(&dir.path().join(format!("slot-{i}")));
        total_ssts += ssts;
        total_wals += wals;
        total_manifests += manifests;
    }
    assert!(
        total_ssts >= 3,
        "expected at least 1 SST per slot, got {total_ssts}"
    );
    assert!(
        total_wals >= 3,
        "expected at least 1 WAL .log file per slot, got {total_wals}"
    );
    assert!(
        total_manifests >= 3,
        "expected at least 1 MANIFEST file per slot, got {total_manifests}"
    );

    // 5. Reopen the killed RocksDB directories through real Store + Service + ActorHost + ActorCrypto.
    let admin = Admin::new();
    let metrics = Arc::new(CryptoMetrics::register(&admin, CELLS[0], "arn1"));
    let volumes = RocksVolumeCluster::open(&admin, dir.path()).await;
    let client = new_client(&admin, &qs.relay_addr);
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()).with_metrics(metrics.clone()));
    let providers: BTreeMap<String, Arc<dyn KeyProvider>> = BTreeMap::from([(
        REGION.into(),
        Arc::new(StaticKeyProvider) as Arc<dyn KeyProvider>,
    )]);
    let resolver = Arc::new(
        TenantKeyResolver::new(
            client.clone(),
            cache,
            Arc::new(RegionKeyProviders::from(providers)),
        )
        .with_metrics(metrics.clone()),
    );

    let storages = Arc::new(Mutex::new(BTreeMap::new()));
    let capture = Arc::new(StorageCaptureExecutor {
        storages: storages.clone(),
    });
    let sql_crypto = Arc::new(
        ActorCrypto::new(
            resolver.clone(),
            Arc::new(StaticTenant {
                tenant_id: TENANT_ID.into(),
                region: REGION.into(),
            }),
        )
        .with_metrics(metrics.clone()),
    );
    let sql_host = make_host(
        &admin,
        "compute-parent-sql",
        volumes.placement.clone(),
        sql_crypto.clone(),
        capture.clone(),
        capture,
    );
    acquire_retrying(&sql_host, &do_actor).await;
    let sql_storage = storages.lock().unwrap()[&do_actor.id].clone();

    let rows: Vec<(i64, String)> = sql_storage
        .sql(|tx| {
            let mut stmt = tx.prepare("SELECT id, body FROM secrets ORDER BY id")?;
            let iter = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            iter.collect()
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, SQLITE_SECRET_MARKER_1.to_owned()),
            (2, SQLITE_SECRET_MARKER_2.to_owned()),
        ]
    );

    let directory = Arc::new(kv::DirectoryView::new(client.clone()));
    let kv_crypto = Arc::new(
        ActorCrypto::new(resolver, Arc::new(QuicksilverTenantResolver::new(client)))
            .with_metrics(metrics),
    );
    let rust = Arc::new(RustExecutor::new([(
        Kind::Kv,
        kv_handler(&admin, directory),
    )]));
    let kv_host = make_host(
        &admin,
        "compute-parent-kv",
        volumes.placement.clone(),
        kv_crypto,
        rust.clone(),
        rust,
    );
    let awake_kv = acquire_retrying(&kv_host, &kv_actor).await;
    let get_both = kv::Request {
        tenant: TENANT_ID.into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"alpha".to_vec(), b"beta".to_vec()],
            min_revision: 0,
        })),
        ..Default::default()
    };
    let got_both = kv::Reply::decode(
        awake_kv
            .invoke(get_both.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(got_both.code, 0, "{}", got_both.message);
    assert_eq!(
        got_both.items[0].value.as_ref().unwrap().value,
        KV_SECRET_MARKER_1
    );
    assert_eq!(
        got_both.items[1].value.as_ref().unwrap().value,
        KV_SECRET_MARKER_2
    );

    // 6. Rewrite SQLite row and KV entry through production write paths and verify fresh 24-byte nonces.
    let sql_page0_raw = raw_overlay_key(&do_actor, &0u32.to_be_bytes());
    let kv_alpha_raw = raw_overlay_key(&kv_actor, b"d/alpha");
    let old_sql_ct = volumes.read_overlay_value(&sql_page0_raw);
    let old_kv_ct = volumes.read_overlay_value(&kv_alpha_raw);
    assert!(old_sql_ct.starts_with(MAGIC));
    assert!(old_kv_ct.starts_with(MAGIC));

    sql_storage
        .sql(|tx| {
            tx.execute(
                "UPDATE secrets SET body = ?1 WHERE id = 1",
                ["UPDATED_SQLITE_SECRET_231"],
            )
        })
        .await
        .unwrap()
        .unwrap();
    let put_alpha_v2 = kv::Request {
        tenant: TENANT_ID.into(),
        operation: Some(kv::request::Operation::Write(kv::Write {
            changes: vec![
                kv::put("alpha", b"UPDATED_KV_SECRET_231".to_vec(), None, None, None).unwrap(),
            ],
            ..Default::default()
        })),
        ..Default::default()
    };
    let rep_v2 = kv::Reply::decode(
        awake_kv
            .invoke(put_alpha_v2.encode_to_vec())
            .await
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(rep_v2.code, 0, "{}", rep_v2.message);

    let new_sql_ct = volumes
        .wait_for_value_change_on_all_slots(&sql_page0_raw, &old_sql_ct)
        .await;
    let new_kv_ct = volumes
        .wait_for_value_change_on_all_slots(&kv_alpha_raw, &old_kv_ct)
        .await;
    let nonce_offset = HEADER_LEN - NONCE_LEN;
    assert_ne!(
        &old_sql_ct[nonce_offset..HEADER_LEN],
        &new_sql_ct[nonce_offset..HEADER_LEN],
        "rewritten SQLite page must use a fresh 24-byte nonce"
    );
    assert_ne!(
        &old_kv_ct[nonce_offset..HEADER_LEN],
        &new_kv_ct[nonce_offset..HEADER_LEN],
        "rewritten KV entry must use a fresh 24-byte nonce"
    );

    // 7. Flip a bit inside stored encrypted values in the real Store and verify Code::DataLoss + metric.
    assert_eq!(aead_failure_count(&admin), 0);

    volumes.tamper_overlay_value(&kv_alpha_raw);
    let get_tampered_kv = kv::Request {
        tenant: TENANT_ID.into(),
        operation: Some(kv::request::Operation::Get(kv::Get {
            keys: vec![b"alpha".to_vec()],
            min_revision: rep_v2.revision,
        })),
        ..Default::default()
    };
    let kv_err = awake_kv
        .invoke(get_tampered_kv.encode_to_vec())
        .await
        .unwrap_err();
    assert!(
        matches!(kv_err, Error::Volume(volume::Error::Rpc(ref s)) if s.code() == Code::DataLoss),
        "expected Code::DataLoss for tampered KV value, got {kv_err:?}"
    );
    assert_eq!(aead_failure_count(&admin), 1);

    drop(sql_storage);
    storages.lock().unwrap().clear();
    assert_eq!(sql_host.evict_tenant_region(TENANT_ID, REGION).await, 1);

    volumes.tamper_overlay_value(&sql_page0_raw);
    let storages2 = Arc::new(Mutex::new(BTreeMap::new()));
    let capture2 = Arc::new(StorageCaptureExecutor {
        storages: storages2.clone(),
    });
    let sql_host2 = make_host(
        &admin,
        "compute-parent-sql-2",
        volumes.placement.clone(),
        sql_crypto,
        capture2.clone(),
        capture2,
    );
    acquire_retrying(&sql_host2, &do_actor).await;
    let sql_storage2 = storages2.lock().unwrap()[&do_actor.id].clone();
    let sql_err = sql_storage2
        .sql(|tx| {
            tx.query_row("SELECT body FROM secrets WHERE id = 1", [], |r| {
                r.get::<_, String>(0)
            })
        })
        .await
        .unwrap_err();
    assert!(
        matches!(sql_err, volume::Error::Rpc(ref s) if s.code() == Code::DataLoss),
        "expected Code::DataLoss for tampered SQLite page, got {sql_err:?}"
    );
    assert_eq!(aead_failure_count(&admin), 2);
}
