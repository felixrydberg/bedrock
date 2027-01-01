//! Protocol, residency, encryption, and flusher contract tests for `bedrock-analytics` (#232 / A-04).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Bytes;
use bedrock_lib::analytics::catalog::MemoryCatalogStore;
use bedrock_lib::analytics::dataset::FORMAT_VERSION;
use bedrock_lib::analytics::pb::{self, SlotRefusal};
use bedrock_lib::analytics::{
    AnalyticsDataset, CatalogError, CatalogGet, CatalogObjectStore, CatalogPutMode, DatasetState,
    EventRow, RegisterOutcome, RowBatch, S3Catalog, S3CatalogConfig, TableKind,
    read_encrypted_parquet,
};
use bedrock_lib::crypto::analytics::{
    AnalyticsDatasetKeys, AnalyticsKeyResolver, AnalyticsKeyVersion,
    FORMAT_VERSION as KEY_FORMAT_VERSION, derive_parquet_key,
};
use bedrock_lib::crypto::cache::DekCache;
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{Dek, KekRef, KeyProvider, KeyVersion};
use bedrock_lib::placement::{Directory, Owner, State};
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::transport::Caller;
use tonic::{Code, Request, Status};

use bedrock_analytics::flusher::{CatalogClient, Flusher, MemoryParquetStore, S3CatalogClient};
use bedrock_analytics::ingest::{
    DatasetReader, IngestOutcome, IngestRouter, IngestService, check_ingest_caller,
};
use bedrock_analytics::maintainer::{
    CompactionDispatcher, DatasetDirectory, DatasetOwnerCheck, Maintainer, MaintainerConfig,
};
use bedrock_analytics::quorum::{QuorumWriter, SlotClient, SlotEndpoint};
use bedrock_analytics::repair::{HOLD, Repair, RepairPeers, Source};
use bedrock_analytics::serve::{check_dc_analytics_caller, check_leader_caller};
use bedrock_analytics::store::{SlotKey, Store};

const TENANT: &str = "tenant-01";
const DATASET: &str = "eu_ds0000000000000000000001";
const REGION: &str = "eu";
const SOURCE: &str = "eu:0";

fn sample_dataset(home_region: &str, state: DatasetState) -> AnalyticsDataset {
    AnalyticsDataset {
        version: FORMAT_VERSION,
        tenant: TENANT.into(),
        name: "events".into(),
        home_region: home_region.into(),
        retention_days: 30,
        state: state as i32,
        created_at_ms: 1_700_000_000_000,
    }
}

async fn make_resolver(region: &str) -> Arc<AnalyticsKeyResolver> {
    let kek = KekRef::new(format!("sim://{region}/kek-1")).unwrap();
    let kms = Arc::new(SimKeyProvider::new("sim").with_region(region));
    let dek = Dek::generate();
    let wrapped = kms.wrap(&kek, &dek).await.unwrap();
    let providers = Arc::new(RegionKeyProviders::new().with_region(region, kms));
    let record = AnalyticsDatasetKeys {
        format_version: KEY_FORMAT_VERSION,
        tenant_id: TENANT.into(),
        dataset_id: DATASET.into(),
        home_region: region.into(),
        active_version: 1,
        versions: vec![AnalyticsKeyVersion {
            key_version: 1,
            wrapped_dek: wrapped.into_bytes(),
            kek_ref: kek.as_str().to_owned(),
            created_at_ms: 1_700_000_000_000,
        }],
        updated_at_ms: 1_700_000_000_000,
    };
    let datasets = Arc::new(Mutex::new(BTreeMap::from([(DATASET.to_owned(), record)])));
    let tenants = Arc::new(Mutex::new(BTreeMap::new()));
    Arc::new(AnalyticsKeyResolver::in_memory(
        Arc::new(DekCache::default()),
        providers,
        region,
        datasets,
        tenants,
    ))
}

fn slot_endpoints() -> [SlotEndpoint; 3] {
    [
        SlotEndpoint {
            cell: "eu-1a".into(),
            host: "slot-0".into(),
            address: "127.0.0.1:1000".into(),
            member: None,
        },
        SlotEndpoint {
            cell: "eu-1b".into(),
            host: "slot-1".into(),
            address: "127.0.0.1:1001".into(),
            member: None,
        },
        SlotEndpoint {
            cell: "eu-1c".into(),
            host: "slot-2".into(),
            address: "127.0.0.1:1002".into(),
            member: None,
        },
    ]
}

fn make_store() -> Arc<Store> {
    Arc::new(Store::new(Arc::new(MemoryEngine::new("analytics"))))
}

fn leader(host: &str) -> pb::SlotLeader {
    pb::SlotLeader {
        cell: "eu-1a".into(),
        host: host.into(),
    }
}

fn event_batch(ts_ns: i64, marker: &str, committed_at_ms: i64) -> RowBatch {
    RowBatch::Events(vec![EventRow {
        timestamp_ns: ts_ns,
        committed_at_ms,
        event_name: marker.into(),
        index_key: Some(format!("idx-{marker}")),
        value: Some(42.0),
        attributes_json: Some(format!(r#"{{"secret":"{marker}"}}"#)),
    }])
}

#[derive(Default)]
struct InMemoryCluster {
    stores: Mutex<BTreeMap<String, Arc<Store>>>,
    offline: Mutex<BTreeMap<String, bool>>,
    call_log: Mutex<Vec<String>>,
}

impl InMemoryCluster {
    fn new(stores: [Arc<Store>; 3]) -> Self {
        let mut map = BTreeMap::new();
        map.insert("slot-0".into(), stores[0].clone());
        map.insert("slot-1".into(), stores[1].clone());
        map.insert("slot-2".into(), stores[2].clone());
        Self {
            stores: Mutex::new(map),
            offline: Mutex::new(BTreeMap::new()),
            call_log: Mutex::new(Vec::new()),
        }
    }

    fn set_offline(&self, host: &str, down: bool) {
        self.offline.lock().unwrap().insert(host.into(), down);
    }

    fn store(&self, host: &str) -> Result<Arc<Store>, Status> {
        if self
            .offline
            .lock()
            .unwrap()
            .get(host)
            .copied()
            .unwrap_or(false)
        {
            return Err(Status::unavailable(format!("{host} offline")));
        }
        self.stores
            .lock()
            .unwrap()
            .get(host)
            .cloned()
            .ok_or_else(|| Status::not_found(host))
    }

    fn log(&self) -> Vec<String> {
        self.call_log.lock().unwrap().clone()
    }
}

#[async_trait]
impl SlotClient for InMemoryCluster {
    async fn reserve(
        &self,
        slot: &SlotEndpoint,
        req: pb::ReserveRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call_log
            .lock()
            .unwrap()
            .push(format!("reserve:{}", slot.host));
        let key = SlotKey::new(&req.dataset_id, &req.source_id).unwrap();
        self.store(&slot.host)?
            .reserve(&key, req.epoch)
            .map_err(|e| Status::internal(format!("{e:?}")))
    }

    async fn claim(
        &self,
        slot: &SlotEndpoint,
        req: pb::ClaimRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call_log
            .lock()
            .unwrap()
            .push(format!("claim:{}", slot.host));
        let key = SlotKey::new(&req.dataset_id, &req.source_id).unwrap();
        let l = req.leader.unwrap();
        self.store(&slot.host)?
            .claim(&key, &l, req.epoch)
            .map_err(|e| Status::internal(format!("{e:?}")))
    }

    async fn append(
        &self,
        slot: &SlotEndpoint,
        req: pb::AppendRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call_log
            .lock()
            .unwrap()
            .push(format!("append:{}:c={}", slot.host, req.commit_seq));
        let key = SlotKey::new(&req.dataset_id, &req.source_id).unwrap();
        self.store(&slot.host)?
            .append(&key, &req)
            .map_err(|e| Status::internal(format!("{e:?}")))
    }

    async fn log(&self, slot: &SlotEndpoint, req: pb::LogRequest) -> Result<pb::LogReply, Status> {
        let key = SlotKey::new(&req.dataset_id, &req.source_id).unwrap();
        let l = req.leader.unwrap();
        let (answer, entries, more) = self
            .store(&slot.host)?
            .log(&key, &l, req.epoch, req.from_seq, req.limit)
            .map_err(|e| Status::internal(format!("{e:?}")))?;
        Ok(pb::LogReply {
            answer: Some(answer),
            entries,
            more,
        })
    }

    async fn truncate(
        &self,
        slot: &SlotEndpoint,
        req: pb::TruncateRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call_log
            .lock()
            .unwrap()
            .push(format!("truncate:{}:{}", slot.host, req.through_seq));
        let key = SlotKey::new(&req.dataset_id, &req.source_id).unwrap();
        self.store(&slot.host)?
            .truncate(&key, req.through_seq)
            .map_err(|e| Status::internal(format!("{e:?}")))
    }
}

#[derive(Clone, Debug)]
struct RecordedRegister {
    start_seq: u64,
    end_seq: u64,
    files: Vec<pb::ManifestFileInput>,
}

struct StubCatalog {
    watermark: Mutex<u64>,
    mode: Mutex<StubOutcome>,
    response_watermark: Mutex<Option<u64>>,
    calls: Mutex<Vec<RecordedRegister>>,
    events: Mutex<Vec<String>>,
}

#[derive(Clone, Copy)]
enum StubOutcome {
    Registered,
    AlreadyRegistered,
    Gap,
}

impl StubCatalog {
    fn new(watermark: u64) -> Self {
        Self {
            watermark: Mutex::new(watermark),
            mode: Mutex::new(StubOutcome::Registered),
            response_watermark: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
            events: Mutex::new(Vec::new()),
        }
    }

    fn set_response(&self, mode: StubOutcome, wm: u64) {
        *self.mode.lock().unwrap() = mode;
        *self.response_watermark.lock().unwrap() = Some(wm);
    }

    fn register_calls(&self) -> Vec<RecordedRegister> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl CatalogClient for StubCatalog {
    async fn get_watermark(
        &self,
        _tenant_id: &str,
        _dataset_id: &str,
        _source_id: &str,
    ) -> Result<u64, Status> {
        Ok(*self.watermark.lock().unwrap())
    }

    async fn register_file(
        &self,
        _tenant_id: &str,
        _dataset_id: &str,
        _source_id: &str,
        start_seq: u64,
        end_seq: u64,
        files: Vec<pb::ManifestFileInput>,
    ) -> Result<(RegisterOutcome, u64), Status> {
        self.events
            .lock()
            .unwrap()
            .push(format!("register:{start_seq}-{end_seq}"));
        let mode = *self.mode.lock().unwrap();
        let wm = match *self.response_watermark.lock().unwrap() {
            Some(explicit) => {
                if matches!(
                    mode,
                    StubOutcome::Registered | StubOutcome::AlreadyRegistered
                ) {
                    let mut cur = self.watermark.lock().unwrap();
                    *cur = (*cur).max(explicit);
                }
                explicit
            }
            None => {
                if matches!(
                    mode,
                    StubOutcome::Registered | StubOutcome::AlreadyRegistered
                ) {
                    let mut cur = self.watermark.lock().unwrap();
                    *cur = (*cur).max(end_seq);
                    *cur
                } else {
                    *self.watermark.lock().unwrap()
                }
            }
        };
        let outcome = match mode {
            StubOutcome::Registered => RegisterOutcome::Registered {
                watermark: wm,
                manifest_ids: Vec::new(),
            },
            StubOutcome::AlreadyRegistered => RegisterOutcome::AlreadyRegistered { watermark: wm },
            StubOutcome::Gap => RegisterOutcome::Gap { watermark: wm },
        };
        self.calls.lock().unwrap().push(RecordedRegister {
            start_seq,
            end_seq,
            files,
        });
        Ok((outcome, wm))
    }
}

// Rule 1 (`ack_single_slot`): single-slot fsync does not ack or commit.
#[tokio::test]
async fn rule1_single_slot_fsync_does_not_ack() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1, s2]));
    let catalog = Arc::new(StubCatalog::new(0));
    let keys = make_resolver(REGION).await;
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        catalog,
        keys,
        0,
    );
    writer.claim_leadership().await.unwrap();
    let snap_before = writer.snapshot().await;

    // Leave only slot-0 reachable.
    cluster.set_offline("slot-1", true);
    cluster.set_offline("slot-2", true);
    let err = writer
        .append_batch(&event_batch(1_700_000_000_000_000_000, "ev-1", 1000), 1000)
        .await
        .expect_err("single slot must not ack");
    assert_eq!(err.code(), Code::Unavailable);

    let snap_after = writer.snapshot().await;
    assert_eq!(
        snap_after.committed, snap_before.committed,
        "committed must not advance on single-slot fsync"
    );
}

// Rule 1 (`commit_old_epoch`, Raft Figure 8) & Rule 2 (`recover_committed`):
// Old-epoch entry on 2 slots is NOT treated as committed until a new-epoch entry reaches 2 voting slots.
#[tokio::test]
async fn rule1_and_rule2_old_epoch_tail_waits_for_new_epoch_noop() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();

    // Seed an uncommitted epoch-1 entry at seq=1 on slot-0 and slot-1.
    let old_entry = pb::WalEntry {
        seq: 1,
        epoch: 1,
        committed_at_ms: 100,
        kind: pb::wal_entry::Kind::Noop as i32,
        ciphertext: Default::default(),
        key_version: 0,
    };
    for s in [&s0, &s1] {
        s.reserve(&key, 1).unwrap();
        s.claim(&key, &leader("old"), 1).unwrap();
        s.append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("old")),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries: vec![old_entry.clone()],
                commit_seq: 0,
            },
        )
        .unwrap();
    }

    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1.clone(), s2.clone()]));
    let catalog = Arc::new(StubCatalog::new(0));
    let keys = make_resolver(REGION).await;
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster,
        catalog,
        keys,
        0,
    );

    // Claim WITHOUT writing a NOOP first -> Rule 2: recovered committed MUST remain 0.
    let new_epoch = writer.claim_with_options(false).await.unwrap();
    assert!(new_epoch > 1);
    let snap = writer.snapshot().await;
    assert_eq!(snap.last_seq, 1);
    assert_eq!(snap.last_epoch, 1);
    assert_eq!(
        snap.committed, 0,
        "Rule 2: new leader must not assume recovered tail is committed"
    );

    // Rule 1 (Raft Figure 8): committing a new-epoch NOOP on 2 voting slots advances commit through seq=2.
    let noop_seq = writer.append_noop().await.unwrap();
    assert_eq!(noop_seq, 2);
    let snap = writer.snapshot().await;
    assert_eq!(snap.committed, 2);
}

// Rule 3 (`stale_watermark`): stale catalog watermark cannot rewind next sequence below slot flushed.
#[tokio::test]
async fn rule3_stale_catalog_watermark_cannot_rewind_below_flushed() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();

    // Slots already flushed through seq=5.
    for s in [&s0, &s1, &s2] {
        s.reserve(&key, 1).unwrap();
        s.claim(&key, &leader("old"), 1).unwrap();
        let entries: Vec<pb::WalEntry> = (1..=5)
            .map(|seq| pb::WalEntry {
                seq,
                epoch: 1,
                committed_at_ms: 100,
                kind: pb::wal_entry::Kind::Noop as i32,
                ciphertext: Default::default(),
                key_version: 0,
            })
            .collect();
        s.append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("old")),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries,
                commit_seq: 5,
            },
        )
        .unwrap();
        let trunc = s.truncate(&key, 5).unwrap();
        assert_eq!(trunc.refused, SlotRefusal::None as i32);
    }

    // Catalog reports a STALE watermark of 2 (< flushed 5).
    let cluster = Arc::new(InMemoryCluster::new([s0, s1, s2]));
    let catalog = Arc::new(StubCatalog::new(2));
    let keys = make_resolver(REGION).await;
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster,
        catalog,
        keys,
        0,
    );
    writer.claim_leadership().await.unwrap();
    let seq = writer
        .append_batch(
            &event_batch(1_700_000_000_000_000_000, "after-flush", 500),
            500,
        )
        .await
        .unwrap();
    assert!(
        seq > 5,
        "Rule 3: new batch seq ({seq}) must be strictly above slot flushed (5)"
    );
}

// Rule 4 (`repaired_votes`): repaired slot refuses Reserve (NotVoting), accepts Claim/Append
// without counting toward quorum, and resumes voting only once epoch > repaired_above commits.
#[tokio::test]
async fn rule4_repaired_slot_voting_lifecycle() {
    let source = make_store();
    let repaired = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();

    // Populate source with reserved=3, epoch=2.
    source.reserve(&key, 3).unwrap();
    source.claim(&key, &leader("slot-0"), 3).unwrap();
    let (recs, _) = source.records(0, 0, &[], 100).unwrap();
    repaired.install(&recs, true).unwrap();

    // Reserve must return NotVoting while repaired == true.
    let res = repaired.reserve(&key, 4).unwrap();
    assert_eq!(res.refused, SlotRefusal::NotVoting as i32);
    assert!(!res.slot.unwrap().voting);

    // Claim at epoch == repaired_above (3) is accepted? Use epoch=4 > repaired_above=3, wait test epoch=3 first via lower initial epoch.
    let source2 = make_store();
    let repaired2 = make_store();
    source2.reserve(&key, 3).unwrap();
    let (recs2, _) = source2.records(0, 0, &[], 100).unwrap();
    repaired2.install(&recs2, true).unwrap();

    // Claim at epoch 3 (== repaired_above) is accepted, does NOT flip voting even when committed.
    let claim3 = repaired2.claim(&key, &leader("slot-0"), 3).unwrap();
    assert_eq!(claim3.refused, SlotRefusal::None as i32);
    assert!(!claim3.slot.unwrap().voting);
    let app3 = repaired2
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("slot-0")),
                epoch: 3,
                prev_seq: 0,
                prev_epoch: 0,
                entries: vec![pb::WalEntry {
                    seq: 1,
                    epoch: 3,
                    committed_at_ms: 100,
                    kind: pb::wal_entry::Kind::Noop as i32,
                    ciphertext: Default::default(),
                    key_version: 0,
                }],
                commit_seq: 1,
            },
        )
        .unwrap();
    assert_eq!(app3.refused, SlotRefusal::None as i32);
    assert!(repaired2.read_slot(&key).unwrap().repaired);

    // Claim at epoch 4 (> repaired_above = 3) with uncommitted entry stays non-voting.
    let claim4 = repaired2.claim(&key, &leader("slot-0"), 4).unwrap();
    assert_eq!(claim4.refused, SlotRefusal::None as i32);
    let app4_uncommitted = repaired2
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("slot-0")),
                epoch: 4,
                prev_seq: 1,
                prev_epoch: 3,
                entries: vec![pb::WalEntry {
                    seq: 2,
                    epoch: 4,
                    committed_at_ms: 101,
                    kind: pb::wal_entry::Kind::Noop as i32,
                    ciphertext: Default::default(),
                    key_version: 0,
                }],
                commit_seq: 1, // still epoch-3 commit!
            },
        )
        .unwrap();
    assert_eq!(app4_uncommitted.refused, SlotRefusal::None as i32);
    assert!(repaired2.read_slot(&key).unwrap().repaired);

    // Committing epoch-4 entry (seq 2) flips repaired -> false (voting again!).
    let app4_commit = repaired2
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("slot-0")),
                epoch: 4,
                prev_seq: 2,
                prev_epoch: 4,
                entries: Vec::new(),
                commit_seq: 2,
            },
        )
        .unwrap();
    assert_eq!(app4_commit.refused, SlotRefusal::None as i32);
    assert!(!repaired2.read_slot(&key).unwrap().repaired);

    // Now Reserve succeeds with voting = true!
    let res5 = repaired2.reserve(&key, 5).unwrap();
    assert_eq!(res5.refused, SlotRefusal::None as i32);
    assert!(res5.slot.unwrap().voting);

    // Also verify QuorumWriter refuses to count a repaired slot as a quorum vote.
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    s2.mark_repaired(0, 0).unwrap(); // entire range marked repaired
    let cluster = Arc::new(InMemoryCluster::new([s0, s1, s2]));
    cluster.set_offline("slot-1", true); // only 1 voting slot + 1 repaired slot online
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster,
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    let err = writer
        .claim_leadership()
        .await
        .expect_err("1 voting + 1 repaired slot must not form a quorum");
    assert_eq!(err.code(), Code::Unavailable);
}

// Rules 5, 6, 10 & E-05 encryption:
// - Never flushes uncommitted entries (`seq > committed`)
// - Multi-hour batch writes 1 encrypted Parquet per hour and calls `register_file` ONCE
// - Truncates ONLY after `Registered`/`AlreadyRegistered`, never past catalog watermark
// - Zero plaintext markers in WAL entries OR encrypted Parquet files
#[tokio::test]
async fn rules_5_6_10_and_e05_encrypted_wal_and_parquet_flusher() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1.clone(), s2.clone()]));
    let catalog = Arc::new(StubCatalog::new(0));
    let keys = make_resolver(REGION).await;
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        catalog.clone(),
        keys.clone(),
        0,
    );
    writer.claim_leadership().await.unwrap(); // commits NOOP at seq=1

    let secret_h1 = "ULTRA_SECRET_HOUR_ONE_MARKER";
    let secret_h2 = "ULTRA_SECRET_HOUR_TWO_MARKER";
    let secret_uncommitted = "ULTRA_SECRET_UNCOMMITTED_MARKER";
    let h1_ns = 1_700_000_000_000_000_000i64;
    let h2_ns = h1_ns + 3_600 * 1_000_000_000i64;

    let multi_hour = RowBatch::Events(vec![
        EventRow {
            timestamp_ns: h1_ns,
            committed_at_ms: 1_700_000_000_123,
            event_name: secret_h1.into(),
            index_key: Some("k1".into()),
            value: Some(1.0),
            attributes_json: Some(format!(r#"{{"p":"{secret_h1}"}}"#)),
        },
        EventRow {
            timestamp_ns: h2_ns,
            committed_at_ms: 1_700_000_000_456,
            event_name: secret_h2.into(),
            index_key: Some("k2".into()),
            value: Some(2.0),
            attributes_json: Some(format!(r#"{{"p":"{secret_h2}"}}"#)),
        },
    ]);
    let seq2 = writer
        .append_batch(&multi_hour, 1_700_000_000_123)
        .await
        .unwrap();
    assert_eq!(seq2, 2);

    // Append seq=3 onto ONLY slot-0 so it stays uncommitted (`seq > committed`).
    cluster.set_offline("slot-1", true);
    cluster.set_offline("slot-2", true);
    let _ = writer
        .append_batch(&event_batch(h2_ns + 1000, secret_uncommitted, 9999), 9999)
        .await;
    cluster.set_offline("slot-1", false);
    cluster.set_offline("slot-2", false);

    // Verify zero plaintext markers in slot-0 WAL entries.
    let (record, _committed_entries, _) = s0.committed_entries(&key, 100).unwrap();
    assert_eq!(record.committed, 2);
    let (all_records, _) = s0.records(0, 0, &[], 100).unwrap();
    for rec in &all_records {
        let as_lossy = String::from_utf8_lossy(&rec.value);
        assert!(!as_lossy.contains(secret_h1), "plaintext leaked into WAL");
        assert!(!as_lossy.contains(secret_h2), "plaintext leaked into WAL");
        assert!(
            !as_lossy.contains(secret_uncommitted),
            "plaintext leaked into WAL"
        );
    }

    // Rule 10: slot refuses truncating past committed (seq=3 > committed=2).
    let refuse_trunc = s0.truncate(&key, 3).unwrap();
    assert_eq!(refuse_trunc.refused, SlotRefusal::Behind as i32);
    assert_eq!(s0.read_slot(&key).unwrap().flushed, 0);

    // Rule 5: feed BOTH committed and uncommitted entries to Flusher; only seq <= 2 may be flushed.
    let snap_entries = s0
        .log(
            &key,
            &leader("slot-0"),
            writer.snapshot().await.epoch,
            1,
            100,
        )
        .unwrap()
        .1;
    assert_eq!(snap_entries.len(), 3, "slot-0 holds seq 1..=3");

    // First test GAP response: must NOT truncate!
    catalog.set_response(StubOutcome::Gap, 0);
    let parquet_store = Arc::new(MemoryParquetStore::new());
    let flusher = Flusher::new(
        parquet_store.clone(),
        keys.clone(),
        cluster.clone(),
        None,
        0,
    );
    let dataset = sample_dataset(REGION, DatasetState::Active);
    let gap_out = flusher
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            0,
            2,
            &snap_entries,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gap_out.status, RegisterOutcome::Gap { watermark: 0 });
    assert_eq!(gap_out.truncated_to, None);
    assert_eq!(s0.read_slot(&key).unwrap().flushed, 0);

    // Now test Registered with watermark capped at 1 -> Rule 10 truncates ONLY through min(2, 1) = 1.
    catalog.set_response(StubOutcome::Registered, 1);
    let parquet_store2 = Arc::new(MemoryParquetStore::new());
    let flusher2 = Flusher::new(
        parquet_store2.clone(),
        keys.clone(),
        cluster.clone(),
        None,
        0,
    );
    let out = flusher2
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            0,
            2,
            &snap_entries,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out.start_seq, 1);
    assert_eq!(out.end_seq, 2);
    assert_eq!(
        out.files_written, 2,
        "multi-hour batch produces 2 Parquet files"
    );
    assert_eq!(
        out.truncated_to,
        Some(1),
        "Rule 10: capped at catalog watermark 1"
    );
    assert_eq!(s0.read_slot(&key).unwrap().flushed, 1);
    assert!(
        cluster.log().iter().any(|e| e == "truncate:slot-0:1"),
        "truncate should advance slot-0 to catalog watermark 1"
    );

    // Rule 6: RegisterFile called ONCE per flush with ALL hour-partition files.
    // `S3Catalog::register_file` uses half-open `(cur_flushed, end_seq]`.
    let reg_calls = catalog.register_calls();
    let last_reg = reg_calls.last().unwrap();
    assert_eq!(last_reg.files.len(), 2);
    assert_eq!(last_reg.start_seq, 0);
    assert_eq!(last_reg.end_seq, 2);
    assert_ne!(last_reg.files[0].hr, last_reg.files[1].hr);

    // AlreadyRegistered also allows truncating through min(end_seq, watermark).
    catalog.set_response(StubOutcome::AlreadyRegistered, 2);
    let already_out = flusher2
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            1,
            2,
            &snap_entries,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        already_out.status,
        RegisterOutcome::AlreadyRegistered { watermark: 2 }
    );
    assert_eq!(already_out.truncated_to, Some(2));
    assert_eq!(s0.read_slot(&key).unwrap().flushed, 2);

    // Verify encrypted Parquet files contain ZERO plaintext markers and decrypt cleanly.
    let (_, dek) = keys
        .resolve(DATASET, Some(KeyVersion::first()), 0)
        .await
        .unwrap();
    let pq_key = derive_parquet_key(&dek, DATASET, KeyVersion::first());
    let mut recovered_names = Vec::new();
    for file in &last_reg.files {
        let bytes = parquet_store2
            .get("bedrock-analytics-eu", &file.s3_path)
            .expect("uploaded parquet object missing");
        let lossy = String::from_utf8_lossy(&bytes);
        assert!(!lossy.contains(secret_h1), "plaintext leaked into Parquet");
        assert!(!lossy.contains(secret_h2), "plaintext leaked into Parquet");
        assert!(
            !lossy.contains(secret_uncommitted),
            "uncommitted row leaked into Parquet"
        );
        let decoded = read_encrypted_parquet(
            Bytes::from(bytes),
            TableKind::Events,
            &pq_key,
            Some(&file.file_id),
        )
        .unwrap();
        if let RowBatch::Events(rows) = decoded {
            for r in rows {
                recovered_names.push(r.event_name);
            }
        }
    }
    recovered_names.sort();
    assert_eq!(
        recovered_names,
        vec![secret_h1.to_owned(), secret_h2.to_owned()]
    );
}

struct StubDatasetReader {
    dataset: Option<AnalyticsDataset>,
}

#[async_trait]
impl DatasetReader for StubDatasetReader {
    async fn read_dataset(
        &self,
        _dataset_id: &str,
        _min_revision: u64,
    ) -> Result<Option<AnalyticsDataset>, Status> {
        Ok(self.dataset.clone())
    }
}

struct CountingRouter {
    calls: Mutex<u32>,
}

#[async_trait]
impl IngestRouter for CountingRouter {
    async fn ingest(
        &self,
        _dataset_id: &str,
        _dataset: &AnalyticsDataset,
        _batch: &RowBatch,
        _committed_at_ms: u64,
        _min_revision: u64,
    ) -> Result<IngestOutcome, Status> {
        *self.calls.lock().unwrap() += 1;
        Ok(IngestOutcome::Committed {
            seq: 1,
            source_id: SOURCE.into(),
        })
    }
}

// Residency & deleting dataset enforcement BEFORE touching WAL.
#[tokio::test]
async fn residency_rejects_foreign_pinned_and_deleting_before_wal() {
    use pb::analytics_ingest_server::AnalyticsIngest;

    let router = Arc::new(CountingRouter {
        calls: Mutex::new(0),
    });
    let svc_foreign = IngestService::new(
        "us",
        Arc::new(StubDatasetReader {
            dataset: Some(sample_dataset("eu", DatasetState::Active)),
        }),
        router.clone(),
        None,
    );
    let batch = event_batch(1_700_000_000_000_000_000, "eu-only", 0).to_proto();
    let err = svc_foreign
        .ingest(Request::new(pb::IngestRequest {
            dataset_id: DATASET.into(),
            table: pb::TableKind::Events as i32,
            rows: Some(batch.clone()),
            min_revision: 0,
        }))
        .await
        .expect_err("foreign pinned ingest must fail");
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(*router.calls.lock().unwrap(), 0, "WAL must not be touched");

    let svc_deleting = IngestService::new(
        "eu",
        Arc::new(StubDatasetReader {
            dataset: Some(sample_dataset("eu", DatasetState::Deleting)),
        }),
        router.clone(),
        None,
    );
    let err = svc_deleting
        .ingest(Request::new(pb::IngestRequest {
            dataset_id: DATASET.into(),
            table: pb::TableKind::Events as i32,
            rows: Some(batch),
            min_revision: 0,
        }))
        .await
        .expect_err("deleting dataset ingest must fail");
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(*router.calls.lock().unwrap(), 0, "WAL must not be touched");
}

// --- Round 1 review regression tests ---

#[tokio::test]
async fn store_install_repair_merge_guards_and_repaired_above_epoch() {
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let local = make_store();
    let lagging = make_store();
    let rep_peer = make_store();

    // Local holds epoch 2 up to seq 3 (unflushed).
    local.reserve(&key, 2).unwrap();
    local.claim(&key, &leader("slot-0"), 2).unwrap();
    let entries: Vec<pb::WalEntry> = (1..=3)
        .map(|seq| pb::WalEntry {
            seq,
            epoch: 2,
            committed_at_ms: 100 + seq,
            kind: pb::wal_entry::Kind::Noop as i32,
            ciphertext: Default::default(),
            key_version: 0,
        })
        .collect();
    local
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("slot-0")),
                epoch: 2,
                prev_seq: 0,
                prev_epoch: 0,
                entries,
                commit_seq: 2,
            },
        )
        .unwrap();

    // Lagging peer holds epoch 1, seq 1..=2 flushed through 2 (higher `flushed`, lower `end_epoch`).
    lagging.reserve(&key, 1).unwrap();
    lagging.claim(&key, &leader("old"), 1).unwrap();
    lagging
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("old")),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries: vec![
                    pb::WalEntry {
                        seq: 1,
                        epoch: 1,
                        committed_at_ms: 10,
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    },
                    pb::WalEntry {
                        seq: 2,
                        epoch: 1,
                        committed_at_ms: 11,
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    },
                ],
                commit_seq: 2,
            },
        )
        .unwrap();
    lagging.truncate(&key, 2).unwrap();

    let (lagging_recs, _) = lagging.records(0, 0, &[], 100).unwrap();
    local.install(&lagging_recs, true).unwrap();
    let merged = local.read_slot(&key).unwrap();
    assert_eq!(merged.end_epoch, 2, "must not clobber newer epoch log");
    assert_eq!(merged.end_seq, 3, "must not clobber newer end_seq");
    assert_eq!(
        merged.flushed, 0,
        "diverging old-epoch truncation must NOT advance flushed over epoch-2 entries"
    );
    assert!(merged.repaired);
    assert!(
        merged.repaired_above >= 2,
        "repaired_above must include epoch"
    );

    // Matching-epoch truncation (epoch 2, flushed 2, committed 2) DOES advance flushed & committed.
    let matching = make_store();
    matching.reserve(&key, 2).unwrap();
    matching.claim(&key, &leader("slot-0"), 2).unwrap();
    matching
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("slot-0")),
                epoch: 2,
                prev_seq: 0,
                prev_epoch: 0,
                entries: vec![
                    pb::WalEntry {
                        seq: 1,
                        epoch: 2,
                        committed_at_ms: 100,
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    },
                    pb::WalEntry {
                        seq: 2,
                        epoch: 2,
                        committed_at_ms: 101,
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    },
                ],
                commit_seq: 2,
            },
        )
        .unwrap();
    matching.truncate(&key, 2).unwrap();
    let (matching_recs, _) = matching.records(0, 0, &[], 100).unwrap();
    local.install(&matching_recs, true).unwrap();
    let merged_match = local.read_slot(&key).unwrap();
    assert_eq!(merged_match.flushed, 2);
    assert_eq!(merged_match.flushed_epoch, 2);
    assert!(merged_match.committed >= merged_match.flushed);

    // Repaired peer with higher epoch (5) must NOT replace local log, only raise floors.
    rep_peer.mark_repaired(0, 0).unwrap();
    rep_peer.claim(&key, &leader("other"), 5).unwrap();
    rep_peer
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("other")),
                epoch: 5,
                prev_seq: 0,
                prev_epoch: 0,
                entries: vec![pb::WalEntry {
                    seq: 1,
                    epoch: 5,
                    committed_at_ms: 500,
                    kind: pb::wal_entry::Kind::Noop as i32,
                    ciphertext: Default::default(),
                    key_version: 0,
                }],
                commit_seq: 0,
            },
        )
        .unwrap();
    assert!(
        rep_peer.read_slot(&key).unwrap().repaired,
        "peer must still be repaired before committing an entry of epoch 5"
    );
    let (rep_recs, _) = rep_peer.records(0, 0, &[], 100).unwrap();
    local.install(&rep_recs, true).unwrap();
    let after = local.read_slot(&key).unwrap();
    assert_eq!(after.end_epoch, 2, "must skip log from repaired peer");
    assert_eq!(after.end_seq, 3, "must skip log from repaired peer");
    assert!(after.repaired);
    assert_eq!(
        after.repaired_above, 5,
        "repaired_above must include incoming epoch"
    );
}

#[test]
fn store_clear_updates_marks_atomically_and_invalidates_trust() {
    let store = make_store();
    store.initialize(true).unwrap();
    assert!(store.trusts(0, 0));

    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    store.reserve(&key, 1).unwrap();
    store.finish_copy(0, 0, 1, 0, true).unwrap();
    store.seal(0, 0).unwrap();
    store.mark_repaired(0, 0).unwrap();
    assert!(store.holds(key.hash));
    assert!(store.sealed().contains(key.hash));
    assert!(store.repaired().contains(key.hash));

    store.clear(0, 0).unwrap();
    assert!(!store.holds(key.hash));
    assert!(!store.sealed().contains(key.hash));
    assert!(!store.repaired().contains(key.hash));
    assert!(
        !store.trusts(0, 0),
        "cleared span must no longer be trusted"
    );
    assert!(store.records(0, 0, &[], 10).unwrap().0.is_empty());
}

#[tokio::test]
async fn quorum_gap_fill_chunks_noop_and_stays_unclaimed_on_noop_failure() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1, s2]));
    // Large watermark triggers chunked gap-fill NOOPs (> 500 entries per AppendRequest).
    let catalog = Arc::new(StubCatalog::new(1200));
    let keys = make_resolver(REGION).await;
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        catalog,
        keys,
        0,
    );
    writer.claim_leadership().await.unwrap();
    let snap = writer.snapshot().await;
    assert!(snap.claimed);
    assert_eq!(snap.committed, 1201);
    assert_eq!(snap.next_seq, 1202);

    // Fail NOOP replication on re-claim -> `claimed` must stay false.
    let s0b = make_store();
    let s1b = make_store();
    let s2b = make_store();
    struct FailAppendOnNoop {
        inner: InMemoryCluster,
    }
    #[async_trait]
    impl SlotClient for FailAppendOnNoop {
        async fn reserve(
            &self,
            slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.reserve(slot, req).await
        }
        async fn claim(
            &self,
            slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.claim(slot, req).await
        }
        async fn append(
            &self,
            _slot: &SlotEndpoint,
            _req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            Err(Status::unavailable("append down"))
        }
        async fn log(
            &self,
            slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            SlotClient::log(&self.inner, slot, req).await
        }
        async fn truncate(
            &self,
            slot: &SlotEndpoint,
            req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.truncate(slot, req).await
        }
    }
    let fail_writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        Arc::new(FailAppendOnNoop {
            inner: InMemoryCluster::new([s0b, s1b, s2b]),
        }),
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    assert!(fail_writer.claim_leadership().await.is_err());
    assert!(
        !fail_writer.snapshot().await.claimed,
        "claimed must remain false when NOOP replication fails"
    );
}

#[tokio::test]
async fn quorum_not_promised_steps_down_and_log_gap_overwrites_conflicting_tail() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();

    // Seed slot-2 with a conflicting uncommitted epoch-1 entry at seq=1 while slot-0 and slot-1 are empty.
    s2.reserve(&key, 1).unwrap();
    s2.claim(&key, &leader("stale"), 1).unwrap();
    s2.append(
        &key,
        &pb::AppendRequest {
            dataset_id: DATASET.into(),
            source_id: SOURCE.into(),
            leader: Some(leader("stale")),
            epoch: 1,
            prev_seq: 0,
            prev_epoch: 0,
            entries: vec![pb::WalEntry {
                seq: 1,
                epoch: 1,
                committed_at_ms: 10,
                kind: pb::wal_entry::Kind::Noop as i32,
                ciphertext: Default::default(),
                key_version: 0,
            }],
            commit_seq: 0,
        },
    )
    .unwrap();

    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1.clone(), s2.clone()]));
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    // Reserve/claim retries past slot-2's epoch 1 cleanly and commits epoch-2 NOOP after slot-2's tail.
    let epoch = writer.claim_leadership().await.unwrap();
    assert!(epoch >= 2);
    let s2_entries = s2.log(&key, &leader("slot-0"), epoch, 1, 10).unwrap().1;
    assert_eq!(s2_entries.len(), 2);
    assert_eq!(s2_entries[0].seq, 1);
    assert_eq!(s2_entries[0].epoch, 1);
    assert_eq!(s2_entries[1].seq, 2);
    assert_eq!(s2_entries[1].epoch, epoch);

    // Now test LogGap conflicting uncommitted tail overwrite:
    // Seed b2 with conflicting uncommitted (seq=1, epoch=1), while leader wins epoch >= 2 on b0/b1
    // with NOOP at (seq=1, epoch=bepoch), then bring b2 online, claim it, and append seq=2.
    let b0 = make_store();
    let b1 = make_store();
    let b2 = make_store();
    b0.reserve(&key, 1).unwrap();
    b2.reserve(&key, 1).unwrap();
    b2.claim(&key, &leader("stale"), 1).unwrap();
    b2.append(
        &key,
        &pb::AppendRequest {
            dataset_id: DATASET.into(),
            source_id: SOURCE.into(),
            leader: Some(leader("stale")),
            epoch: 1,
            prev_seq: 0,
            prev_epoch: 0,
            entries: vec![pb::WalEntry {
                seq: 1,
                epoch: 1,
                committed_at_ms: 10,
                kind: pb::wal_entry::Kind::Noop as i32,
                ciphertext: Default::default(),
                key_version: 0,
            }],
            commit_seq: 0,
        },
    )
    .unwrap();
    let bcluster = Arc::new(InMemoryCluster::new([b0, b1, b2.clone()]));
    bcluster.set_offline("slot-2", true);
    let bwriter = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        bcluster.clone(),
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    let bepoch = bwriter.claim_leadership().await.unwrap();
    assert!(bepoch >= 2);
    bcluster.set_offline("slot-2", false);
    b2.claim(&key, &leader("slot-0"), bepoch).unwrap();
    bwriter.append_noop().await.unwrap();
    let b2_entries = b2.log(&key, &leader("slot-0"), bepoch, 1, 10).unwrap().1;
    assert_eq!(
        b2_entries.len(),
        2,
        "conflicting uncommitted tail on slot-2 must be overwritten"
    );
    assert_eq!(b2_entries[0].epoch, bepoch);
    assert_eq!(b2_entries[1].epoch, bepoch);

    // Bump epoch on slot-0 and slot-1 externally -> writer must step down on NotPromised.
    for s in [&s0, &s1, &s2] {
        s.reserve(&key, epoch + 1).unwrap();
        s.claim(&key, &leader("other"), epoch + 1).unwrap();
    }
    let err = writer
        .append_noop()
        .await
        .expect_err("writer must step down when fenced");
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(
        !writer.snapshot().await.claimed,
        "NotPromised with higher epoch must clear claimed"
    );
}

#[tokio::test]
async fn flusher_overwrites_client_committed_at_handles_key_rotation_noop_only_and_truncate_flag() {
    // Build resolver with two key versions (v1 and v2).
    let kek = KekRef::new(format!("sim://{REGION}/kek-1")).unwrap();
    let kms = Arc::new(SimKeyProvider::new("sim").with_region(REGION));
    let dek1 = Dek::generate();
    let dek2 = Dek::generate();
    let w1 = kms.wrap(&kek, &dek1).await.unwrap();
    let w2 = kms.wrap(&kek, &dek2).await.unwrap();
    let providers = Arc::new(RegionKeyProviders::new().with_region(REGION, kms));
    let record = AnalyticsDatasetKeys {
        format_version: KEY_FORMAT_VERSION,
        tenant_id: TENANT.into(),
        dataset_id: DATASET.into(),
        home_region: REGION.into(),
        active_version: 2,
        versions: vec![
            AnalyticsKeyVersion {
                key_version: 1,
                wrapped_dek: w1.into_bytes(),
                kek_ref: kek.as_str().to_owned(),
                created_at_ms: 100,
            },
            AnalyticsKeyVersion {
                key_version: 2,
                wrapped_dek: w2.into_bytes(),
                kek_ref: kek.as_str().to_owned(),
                created_at_ms: 200,
            },
        ],
        updated_at_ms: 200,
    };
    let keys = Arc::new(AnalyticsKeyResolver::in_memory(
        Arc::new(DekCache::default()),
        providers,
        REGION,
        Arc::new(Mutex::new(BTreeMap::from([(DATASET.to_owned(), record)]))),
        Arc::new(Mutex::new(BTreeMap::new())),
    ));

    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1, s2]));
    let catalog = Arc::new(StubCatalog::new(0));
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        catalog.clone(),
        keys.clone(),
        0,
    );
    writer.claim_leadership().await.unwrap(); // NOOP at seq=1

    let writer_ts_1 = 1_700_000_010_000u64;
    let writer_ts_2 = 1_700_000_020_000u64;
    let spoofed_client_ts = 9_999_999_999_999i64;
    writer
        .append_batch_with_version(
            &event_batch(1_700_000_000_000_000_000, "v1-row", spoofed_client_ts),
            writer_ts_1,
            KeyVersion::new(1).unwrap(),
        )
        .await
        .unwrap();
    writer
        .append_batch_with_version(
            &event_batch(1_700_000_000_000_001_000, "v2-row", spoofed_client_ts),
            writer_ts_2,
            KeyVersion::new(2).unwrap(),
        )
        .await
        .unwrap();

    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let entries = s0.committed_entries(&key, 100).unwrap().1;
    let parquet_store = Arc::new(MemoryParquetStore::new());
    let flusher = Flusher::new(
        parquet_store.clone(),
        keys.clone(),
        cluster.clone(),
        None,
        0,
    );
    let dataset = sample_dataset(REGION, DatasetState::Active);

    // Take all slots offline so truncate fails -> `truncated_to` must be None.
    cluster.set_offline("slot-0", true);
    cluster.set_offline("slot-1", true);
    cluster.set_offline("slot-2", true);
    let out = flusher
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            0,
            3,
            &entries,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        out.files_written, 2,
        "two key versions produce two Parquet files"
    );
    assert_eq!(
        out.truncated_to, None,
        "must be None when no slot truncated"
    );

    let reg = catalog.register_calls().pop().unwrap();
    let mut versions: Vec<u32> = reg.files.iter().map(|f| f.key_version).collect();
    versions.sort();
    assert_eq!(versions, vec![1, 2]);
    for file in &reg.files {
        let expected_ts = if file.key_version == 1 {
            writer_ts_1 as i64
        } else {
            writer_ts_2 as i64
        };
        assert_eq!(file.committed_at_min_ms, expected_ts);
        let (_, dek) = keys
            .resolve(DATASET, Some(KeyVersion::new(file.key_version).unwrap()), 0)
            .await
            .unwrap();
        let pq_key = derive_parquet_key(&dek, DATASET, KeyVersion::new(file.key_version).unwrap());
        let bytes = parquet_store
            .get("bedrock-analytics-eu", &file.s3_path)
            .unwrap();
        let decoded = read_encrypted_parquet(
            Bytes::from(bytes),
            TableKind::Events,
            &pq_key,
            Some(&file.file_id),
        )
        .unwrap();
        if let RowBatch::Events(rows) = decoded {
            assert_eq!(rows[0].committed_at_ms, expected_ts);
        }
    }

    // NOOP-only flush advances the catalog watermark via an empty `register_file` call (no child
    // manifest or Parquet uploaded) and truncates slots through `min(end_seq, watermark)`.
    cluster.set_offline("slot-0", false);
    cluster.set_offline("slot-1", false);
    cluster.set_offline("slot-2", false);
    assert_eq!(writer.append_noop().await.unwrap(), 4);
    let noop_only = s0.committed_entries_from(&key, 3, 100).unwrap().1;
    let noop_out = flusher
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            3,
            4,
            &noop_only,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .expect("NOOP-only prefix must advance catalog watermark");
    assert_eq!(
        noop_out.status,
        RegisterOutcome::Registered {
            watermark: 4,
            manifest_ids: Vec::new(),
        }
    );
    assert_eq!(noop_out.files_written, 0);
    assert_eq!(noop_out.catalog_watermark, 4);
    assert_eq!(noop_out.truncated_to, Some(4));
}

#[test]
fn mtls_caller_checks_and_ingest_validation() {
    let allowed = BTreeSet::from(["eu-1a".to_owned(), "eu-1b".to_owned()]);
    let good_leader = Caller {
        service: "analytics".into(),
        cell: "eu-1a".into(),
        node_id: "node-a".into(),
        hosts: Vec::new(),
    };
    let wrong_host = Caller {
        service: "analytics".into(),
        cell: "eu-1a".into(),
        node_id: "node-b".into(),
        hosts: Vec::new(),
    };
    let foreign_cell = Caller {
        service: "analytics".into(),
        cell: "us-1a".into(),
        node_id: "node-x".into(),
        hosts: Vec::new(),
    };
    let kv_caller = Caller {
        service: "kv".into(),
        cell: "eu-1a".into(),
        node_id: "kv-1".into(),
        hosts: Vec::new(),
    };
    let gw_caller = Caller {
        service: "gateway".into(),
        cell: "eu-1a".into(),
        node_id: "gw-1".into(),
        hosts: Vec::new(),
    };
    let l = pb::SlotLeader {
        cell: "eu-1a".into(),
        host: "node-a".into(),
    };
    let foreign_leader = pb::SlotLeader {
        cell: "us-1a".into(),
        host: "node-x".into(),
    };
    assert!(check_leader_caller(Some(&good_leader), &l, Some(&allowed)).is_ok());
    assert_eq!(
        check_leader_caller(Some(&wrong_host), &l, Some(&allowed))
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        check_leader_caller(Some(&foreign_cell), &foreign_leader, Some(&allowed))
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert!(check_dc_analytics_caller(Some(&good_leader), Some(&allowed)).is_ok());
    assert_eq!(
        check_dc_analytics_caller(Some(&foreign_cell), Some(&allowed))
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert!(check_ingest_caller(Some(&gw_caller)).is_ok());
    assert!(check_ingest_caller(Some(&good_leader)).is_ok());
    assert_eq!(
        check_ingest_caller(Some(&kv_caller)).unwrap_err().code(),
        Code::PermissionDenied
    );
}

#[tokio::test]
async fn ingest_table_mismatch_and_redirect() {
    use pb::analytics_ingest_server::AnalyticsIngest;

    struct RedirectRouter;
    #[async_trait]
    impl IngestRouter for RedirectRouter {
        async fn ingest(
            &self,
            _dataset_id: &str,
            _dataset: &AnalyticsDataset,
            _batch: &RowBatch,
            _committed_at_ms: u64,
            _min_revision: u64,
        ) -> Result<IngestOutcome, Status> {
            Ok(IngestOutcome::Redirect {
                leader_address: "10.0.0.2:7000".into(),
            })
        }
    }

    let svc = IngestService::new(
        "eu",
        Arc::new(StubDatasetReader {
            dataset: Some(sample_dataset("eu", DatasetState::Active)),
        }),
        Arc::new(RedirectRouter),
        None,
    );
    let batch = event_batch(1_700_000_000_000_000_000, "ev", 0).to_proto();
    let mismatch = svc
        .ingest(Request::new(pb::IngestRequest {
            dataset_id: DATASET.into(),
            table: pb::TableKind::Logs as i32,
            rows: Some(batch.clone()),
            min_revision: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(mismatch.code(), Code::InvalidArgument);

    let reply = svc
        .ingest(Request::new(pb::IngestRequest {
            dataset_id: DATASET.into(),
            table: pb::TableKind::Events as i32,
            rows: Some(batch),
            min_revision: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.leader_redirect, "10.0.0.2:7000");
}

#[tokio::test(start_paused = true)]
async fn repair_waits_for_hold_and_keeps_repaired_when_peer_meta_repaired() {
    struct StubRepairPeers {
        sources: Vec<Source>,
        records: Vec<pb::RepairRecord>,
    }
    #[async_trait]
    impl RepairPeers for StubRepairPeers {
        async fn sources(&self, _start: u64, _end: u64) -> Result<Vec<Source>, Status> {
            Ok(self.sources.clone())
        }
        async fn page(
            &self,
            source: &Source,
            _request: pb::RepairRequest,
        ) -> Result<pb::RepairReply, Status> {
            let records = if source.node == "peer-1" {
                self.records.clone()
            } else {
                Vec::new()
            };
            Ok(pb::RepairReply {
                records,
                more: false,
                repaired: Vec::new(),
            })
        }
    }

    let source_store = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    source_store.mark_repaired(0, 0).unwrap();
    source_store.claim(&key, &leader("peer-1"), 2).unwrap();
    let (recs, _) = source_store.records(0, 0, &[], 100).unwrap();

    let local = make_store();
    local.initialize(false).unwrap(); // lost disk -> must repair
    let peers = Arc::new(StubRepairPeers {
        sources: vec![
            Source {
                cell: "eu-1b".into(),
                node: "peer-1".into(),
                start: 0,
                end: 0,
            },
            Source {
                cell: "eu-1c".into(),
                node: "peer-2".into(),
                start: 0,
                end: 0,
            },
        ],
        records: recs,
    });
    let repair = Repair::new(local.clone(), peers, "node-a", "eu-1a");
    let mut dir = Directory::new();
    dir.insert(
        0,
        vec![
            Owner {
                node: "node-a".into(),
                state: State::Ready,
            },
            Owner {
                node: "peer-1".into(),
                state: State::Ready,
            },
            Owner {
                node: "peer-2".into(),
                state: State::Ready,
            },
        ],
    );
    let gens = BTreeMap::new();

    // First call starts HOLD wait -> does not hold yet.
    assert!(!repair.tick(&dir, &gens).await.unwrap());
    assert!(!local.holds(key.hash));

    // Advance past HOLD -> copies and holds range, but keeps repaired mark because peer-1 meta was repaired!
    tokio::time::sleep(HOLD + std::time::Duration::from_secs(1)).await;
    assert!(repair.tick(&dir, &gens).await.unwrap());
    assert!(local.holds(key.hash));
    assert!(
        local.repaired().contains(key.hash),
        "clean must be false when copied slot record is repaired == true"
    );
}

#[tokio::test]
async fn quorum_log_gap_steps_back_across_multiple_diverging_entries() {
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let b0 = make_store();
    let b1 = make_store();
    let b2 = make_store();

    // Seed b2 with 2 conflicting uncommitted epoch-1 entries (seq=1, seq=2).
    b0.reserve(&key, 1).unwrap();
    b2.reserve(&key, 1).unwrap();
    b2.claim(&key, &leader("stale"), 1).unwrap();
    b2.append(
        &key,
        &pb::AppendRequest {
            dataset_id: DATASET.into(),
            source_id: SOURCE.into(),
            leader: Some(leader("stale")),
            epoch: 1,
            prev_seq: 0,
            prev_epoch: 0,
            entries: vec![
                pb::WalEntry {
                    seq: 1,
                    epoch: 1,
                    committed_at_ms: 10,
                    kind: pb::wal_entry::Kind::Noop as i32,
                    ciphertext: Default::default(),
                    key_version: 0,
                },
                pb::WalEntry {
                    seq: 2,
                    epoch: 1,
                    committed_at_ms: 11,
                    kind: pb::wal_entry::Kind::Noop as i32,
                    ciphertext: Default::default(),
                    key_version: 0,
                },
            ],
            commit_seq: 0,
        },
    )
    .unwrap();

    let cluster = Arc::new(InMemoryCluster::new([b0, b1, b2.clone()]));
    cluster.set_offline("slot-2", true);
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    let epoch = writer.claim_leadership().await.unwrap(); // NOOP at seq=1
    writer.append_noop().await.unwrap(); // NOOP at seq=2
    // Bring b2 back online and claim to `epoch`; next append (seq=3) must step back across BOTH seq=2 and seq=1!
    cluster.set_offline("slot-2", false);
    b2.claim(&key, &leader("slot-0"), epoch).unwrap();
    writer.append_noop().await.unwrap(); // NOOP at seq=3

    let entries = b2.log(&key, &leader("slot-0"), epoch, 1, 10).unwrap().1;
    assert_eq!(entries.len(), 3);
    assert!(entries.iter().all(|e| e.epoch == epoch));
}

// --- CodeRabbit Major review regression tests ---

#[tokio::test]
async fn cancelled_append_future_resets_claimed_and_forces_new_epoch() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();

    struct CancelAfterSlot0 {
        inner: InMemoryCluster,
        notify_slot0_written: Arc<tokio::sync::Notify>,
        hang_slot1: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl SlotClient for CancelAfterSlot0 {
        async fn reserve(
            &self,
            slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.reserve(slot, req).await
        }
        async fn claim(
            &self,
            slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.claim(slot, req).await
        }
        async fn append(
            &self,
            slot: &SlotEndpoint,
            req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            if (slot.host == "slot-1" || slot.host == "slot-2")
                && self.hang_slot1.load(std::sync::atomic::Ordering::SeqCst)
            {
                self.notify_slot0_written.notify_waiters();
                std::future::pending::<()>().await;
            }
            self.inner.append(slot, req).await
        }
        async fn log(
            &self,
            slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            SlotClient::log(&self.inner, slot, req).await
        }
        async fn truncate(
            &self,
            slot: &SlotEndpoint,
            req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.truncate(slot, req).await
        }
    }

    let notify = Arc::new(tokio::sync::Notify::new());
    let hang = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let client = Arc::new(CancelAfterSlot0 {
        inner: InMemoryCluster::new([s0.clone(), s1, s2]),
        notify_slot0_written: notify.clone(),
        hang_slot1: hang.clone(),
    });
    let writer = Arc::new(QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        client,
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    ));
    let epoch1 = writer.claim_leadership().await.unwrap(); // NOOP at seq=1

    // Hang slot-1 AFTER slot-0 persists seq=2, then cancel/drop the append future!
    hang.store(true, std::sync::atomic::Ordering::SeqCst);
    let batch_a = event_batch(1_700_000_000_000_000_000, "batch-a", 100);
    let notified = notify.notified();
    tokio::select! { biased;
        _ = writer.append_batch(&batch_a, 100) => panic!("append should have been cancelled"),
        _ = notified => {}
    }
    hang.store(false, std::sync::atomic::Ordering::SeqCst);

    // slot-0 persisted seq=2 in epoch1; writer MUST have cleared `claimed` on drop.
    assert!(!writer.snapshot().await.claimed);
    assert_eq!(s0.read_slot(&key).unwrap().end_seq, 2);

    // Next append MUST fail until re-claim.
    let batch_b = event_batch(1_700_000_000_000_001_000, "batch-b", 200);
    assert_eq!(
        writer.append_batch(&batch_b, 200).await.unwrap_err().code(),
        Code::FailedPrecondition
    );

    // Re-claiming MUST pick a strictly newer epoch so (seq=2, epoch1) is never reused.
    let epoch2 = writer.claim_leadership().await.unwrap();
    assert!(epoch2 > epoch1);
    let seq_b = writer.append_batch(&batch_b, 200).await.unwrap();
    assert!(seq_b > 2);
}

#[tokio::test]
async fn flusher_reconciles_overlap_by_truncating_and_retrying_suffix() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1, s2]));
    let keys = make_resolver(REGION).await;

    struct OverlapOnceCatalog {
        watermark: Mutex<u64>,
        calls: Mutex<Vec<(u64, u64)>>,
    }
    #[async_trait]
    impl CatalogClient for OverlapOnceCatalog {
        async fn get_watermark(
            &self,
            _tenant_id: &str,
            _dataset_id: &str,
            _source_id: &str,
        ) -> Result<u64, Status> {
            Ok(*self.watermark.lock().unwrap())
        }
        async fn register_file(
            &self,
            _tenant_id: &str,
            _dataset_id: &str,
            _source_id: &str,
            start_seq: u64,
            end_seq: u64,
            _files: Vec<pb::ManifestFileInput>,
        ) -> Result<(RegisterOutcome, u64), Status> {
            let mut calls = self.calls.lock().unwrap();
            calls.push((start_seq, end_seq));
            if calls.len() == 1 {
                // Simulate lost reply for seq 1..=2: catalog reports Overlap with watermark=2.
                *self.watermark.lock().unwrap() = 2;
                Ok((RegisterOutcome::Overlap { watermark: 2 }, 2))
            } else {
                *self.watermark.lock().unwrap() = end_seq;
                Ok((
                    RegisterOutcome::Registered {
                        watermark: end_seq,
                        manifest_ids: Vec::new(),
                    },
                    end_seq,
                ))
            }
        }
    }

    let catalog = Arc::new(OverlapOnceCatalog {
        watermark: Mutex::new(0),
        calls: Mutex::new(Vec::new()),
    });
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        catalog.clone(),
        keys.clone(),
        0,
    );
    writer.claim_leadership().await.unwrap(); // seq=1 NOOP
    writer
        .append_batch(&event_batch(1_700_000_000_000_000_000, "e2", 100), 100)
        .await
        .unwrap(); // seq=2
    writer
        .append_batch(&event_batch(1_700_000_000_000_001_000, "e3", 200), 200)
        .await
        .unwrap(); // seq=3

    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let entries = s0.committed_entries(&key, 100).unwrap().1;
    let flusher = Flusher::new(Arc::new(MemoryParquetStore::new()), keys, cluster, None, 0);
    let dataset = sample_dataset(REGION, DatasetState::Active);

    let out = flusher
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            0,
            3,
            &entries,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        out.status,
        RegisterOutcome::Registered {
            watermark: 3,
            manifest_ids: Vec::new(),
        }
    );
    assert_eq!(out.start_seq, 3);
    assert_eq!(out.end_seq, 3);
    assert_eq!(out.truncated_to, Some(3));
    assert_eq!(s0.read_slot(&key).unwrap().flushed, 3);
    assert_eq!(*catalog.calls.lock().unwrap(), vec![(0, 3), (2, 3)]);
}

#[test]
fn dc_source_id_distinguishes_dcs_and_rejects_invalid() {
    let a = bedrock_analytics::dc_source_id("eu", "arn1", 0).unwrap();
    let b = bedrock_analytics::dc_source_id("eu", "fra1", 0).unwrap();
    assert_ne!(a, b);
    assert_eq!(a, "eu:arn1:0");
    assert_eq!(b, "eu:fra1:0");
    assert!(bedrock_analytics::dc_source_id("eu", "", 0).is_err());
    assert!(bedrock_analytics::dc_source_id("eu:1", "arn1", 0).is_err());
    assert!(bedrock_analytics::dc_source_id("", "arn1", 0).is_err());
    assert!(bedrock_analytics::dc_source_id("eu\0", "arn1", 0).is_err());
    assert!(bedrock_analytics::dc_source_id("eu", "arn1\0", 0).is_err());
}

#[test]
fn store_log_and_records_enforce_encoded_byte_budget_with_single_item_progress() {
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    // Tiny byte budget forces pagination while guaranteeing at least 1 item per page.
    let store = Store::new(Arc::new(MemoryEngine::new("analytics"))).with_max_page_bytes(32);
    store.reserve(&key, 1).unwrap();
    store.claim(&key, &leader("slot-0"), 1).unwrap();
    let entries: Vec<pb::WalEntry> = (1..=4)
        .map(|seq| pb::WalEntry {
            seq,
            epoch: 1,
            committed_at_ms: 100 + seq,
            kind: pb::wal_entry::Kind::Data as i32,
            ciphertext: vec![seq as u8; 24].into(),
            key_version: 1,
        })
        .collect();
    store
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("slot-0")),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries,
                commit_seq: 4,
            },
        )
        .unwrap();

    // `log` returns 1 entry with `more = true` even though limit is 100.
    let (_, page, more) = store.log(&key, &leader("slot-0"), 1, 1, 100).unwrap();
    assert_eq!(page.len(), 1);
    assert!(more, "log must stop when encoded-byte budget is exceeded");

    // `records` likewise emits 1 record with `more = true` and advances cleanly.
    let (recs, rmore) = store.records(0, 0, &[], 100).unwrap();
    assert_eq!(recs.len(), 1);
    assert!(
        rmore,
        "records must stop when encoded-byte budget is exceeded"
    );
}

#[tokio::test]
async fn quorum_catches_up_lagging_slot_after_history_eviction_via_durable_log() {
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();

    struct CountingLogClient {
        inner: InMemoryCluster,
        log_calls: Arc<Mutex<Vec<(String, u64)>>>,
    }
    #[async_trait]
    impl SlotClient for CountingLogClient {
        async fn reserve(
            &self,
            slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.reserve(slot, req).await
        }
        async fn claim(
            &self,
            slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.claim(slot, req).await
        }
        async fn append(
            &self,
            slot: &SlotEndpoint,
            req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.append(slot, req).await
        }
        async fn log(
            &self,
            slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            self.log_calls
                .lock()
                .unwrap()
                .push((slot.host.clone(), req.from_seq));
            SlotClient::log(&self.inner, slot, req).await
        }
        async fn truncate(
            &self,
            slot: &SlotEndpoint,
            req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.truncate(slot, req).await
        }
    }

    let log_calls = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(CountingLogClient {
        inner: InMemoryCluster::new([s0.clone(), s1, s2.clone()]),
        log_calls: log_calls.clone(),
    });
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        client.clone(),
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    let epoch = writer.claim_leadership().await.unwrap(); // NOOP at seq=1 on all 3 slots.

    // Take slot-2 offline while appending seq=2 and seq=3, then evict seq <= 3 from in-memory history.
    client.inner.set_offline("slot-2", true);
    writer.append_noop().await.unwrap(); // seq=2
    writer.append_noop().await.unwrap(); // seq=3
    writer.trim_history(4).await;
    log_calls.lock().unwrap().clear();

    // Bring slot-2 back online and append seq=4: leader must reload evicted seq 2..=3 via SlotClient::log!
    client.inner.set_offline("slot-2", false);
    writer.append_noop().await.unwrap(); // seq=4

    let fetches = log_calls.lock().unwrap().clone();
    assert!(
        fetches.iter().any(|(_, from)| *from == 2),
        "leader must fetch evicted seq 2..=3 via durable SlotClient::log; got {fetches:?}"
    );
    let s2_entries = s2.log(&key, &leader("slot-0"), epoch, 1, 10).unwrap().1;
    assert_eq!(s2_entries.len(), 4, "slot-2 must catch up seq 2..=4");
}

#[tokio::test]
async fn quorum_skips_oversized_catchup_beyond_max_history_entries() {
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();

    // Seed s0 and s1 with 4100 committed NOOP entries while s2 stays empty.
    for s in [&s0, &s1] {
        s.reserve(&key, 1).unwrap();
        s.claim(&key, &leader("old"), 1).unwrap();
        let entries: Vec<pb::WalEntry> = (1..=4100)
            .map(|seq| pb::WalEntry {
                seq,
                epoch: 1,
                committed_at_ms: 100,
                kind: pb::wal_entry::Kind::Noop as i32,
                ciphertext: Default::default(),
                key_version: 0,
            })
            .collect();
        s.append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(leader("old")),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries,
                commit_seq: 4100,
            },
        )
        .unwrap();
    }

    let log_calls = Arc::new(Mutex::new(0usize));
    struct CountingLogs {
        inner: InMemoryCluster,
        calls: Arc<Mutex<usize>>,
    }
    #[async_trait]
    impl SlotClient for CountingLogs {
        async fn reserve(
            &self,
            slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.reserve(slot, req).await
        }
        async fn claim(
            &self,
            slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.claim(slot, req).await
        }
        async fn append(
            &self,
            slot: &SlotEndpoint,
            req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.append(slot, req).await
        }
        async fn log(
            &self,
            slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            *self.calls.lock().unwrap() += 1;
            SlotClient::log(&self.inner, slot, req).await
        }
        async fn truncate(
            &self,
            slot: &SlotEndpoint,
            req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.truncate(slot, req).await
        }
    }

    let client = Arc::new(CountingLogs {
        inner: InMemoryCluster::new([s0, s1, s2.clone()]),
        calls: log_calls.clone(),
    });
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        client,
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    writer.claim_leadership().await.unwrap();
    // s2 is > MAX_HISTORY_ENTRIES behind; bounded catchup_entries returns None instead of OOMing.
    assert_eq!(s2.read_slot(&key).unwrap().end_seq, 0);
}

// --- Stage 2: S3Catalog, single-region pinning, and Maintainer tests ---

struct StubDirectory {
    datasets: Vec<(String, AnalyticsDataset)>,
    removed: Mutex<Vec<String>>,
    events: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl DatasetDirectory for StubDirectory {
    async fn list_all_datasets(&self) -> Result<Vec<(String, AnalyticsDataset)>, Status> {
        Ok(self.datasets.clone())
    }

    async fn remove_dataset(&self, dataset_id: &str) -> Result<(), Status> {
        self.events
            .lock()
            .unwrap()
            .push(format!("remove_dir:{dataset_id}"));
        self.removed.lock().unwrap().push(dataset_id.to_owned());
        Ok(())
    }
}

struct StubCompactor {
    calls: Mutex<Vec<pb::CompactRequest>>,
    tenant: String,
    dataset_id: String,
}

#[async_trait]
impl CompactionDispatcher for StubCompactor {
    async fn compact(&self, req: pb::CompactRequest) -> Result<pb::CompactReply, Status> {
        let out_id = format!("compacted-{}", self.calls.lock().unwrap().len());
        let ts_ns = 1_700_000_000_000_000_000i64;
        let path =
            bedrock_lib::analytics::object_path(&self.tenant, &self.dataset_id, ts_ns, &out_id)?;
        let stats_json = bedrock_lib::analytics::FileStats {
            row_count: req.input_files.len() as u64,
            min_ts_ns: ts_ns,
            max_ts_ns: ts_ns + 1000,
            committed_at_min_ms: 1_700_000_000_000,
            min_service: None,
            max_service: None,
            min_index_key: None,
            max_index_key: None,
            min_trace_id: None,
            max_trace_id: None,
        }
        .to_json();
        let out = pb::ManifestFileInput {
            file_id: out_id,
            table: req.table,
            dt: req.output_dt.clone(),
            hr: req.output_hr,
            s3_path: path,
            tier: req.target_tier,
            key_version: req.key_version.max(1),
            row_count: req.input_files.len() as u64,
            byte_size: req.input_files.iter().map(|f| f.byte_size).sum(),
            min_ts_ns: ts_ns,
            max_ts_ns: ts_ns + 1000,
            stats_json,
            committed_at_min_ms: 1_700_000_000_000,
            created_at_ms: 1_700_000_000_000,
        };
        self.calls.lock().unwrap().push(req);
        Ok(pb::CompactReply {
            output_files: vec![out],
        })
    }
}

struct StubOwner {
    owned: bool,
    calls: Mutex<usize>,
}

#[async_trait]
impl DatasetOwnerCheck for StubOwner {
    async fn owns_dataset(&self, _dataset_id: &str) -> Result<bool, Status> {
        *self.calls.lock().unwrap() += 1;
        Ok(self.owned)
    }
}

fn manifest_file_input(file_id: &str, ts_ns: i64, tier: u32) -> pb::ManifestFileInput {
    let (dt, hr) = bedrock_lib::analytics::hour_partition(ts_ns);
    let s3_path = bedrock_lib::analytics::object_path(TENANT, DATASET, ts_ns, file_id).unwrap();
    let stats_json = bedrock_lib::analytics::FileStats {
        row_count: 1,
        min_ts_ns: ts_ns,
        max_ts_ns: ts_ns,
        committed_at_min_ms: ts_ns / 1_000_000,
        min_service: None,
        max_service: None,
        min_index_key: None,
        max_index_key: None,
        min_trace_id: None,
        max_trace_id: None,
    }
    .to_json();
    pb::ManifestFileInput {
        file_id: file_id.to_owned(),
        table: pb::TableKind::Events as i32,
        dt,
        hr,
        s3_path,
        tier,
        key_version: 1,
        row_count: 1,
        byte_size: 1024,
        min_ts_ns: ts_ns,
        max_ts_ns: ts_ns,
        stats_json,
        committed_at_min_ms: ts_ns / 1_000_000,
        created_at_ms: ts_ns / 1_000_000,
    }
}

#[tokio::test]
async fn maintainer_active_cycle_retention_compaction_manifest_merge_and_delayed_gc() {
    let keys = make_resolver(REGION).await;
    let mem_store = Arc::new(MemoryCatalogStore::new());
    let catalog = Arc::new(S3Catalog::new(
        mem_store.clone(),
        keys,
        S3CatalogConfig::default(),
    ));
    let events = Arc::new(Mutex::new(Vec::new()));
    let dir = Arc::new(StubDirectory {
        datasets: Vec::new(),
        removed: Mutex::new(Vec::new()),
        events,
    });
    let compactor = Arc::new(StubCompactor {
        calls: Mutex::new(Vec::new()),
        tenant: TENANT.into(),
        dataset_id: DATASET.into(),
    });
    let owner = Arc::new(StubOwner {
        owned: true,
        calls: Mutex::new(0),
    });
    let now_ms: u64 = 1_710_000_000_000;
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(now_ms));
    let clock_fn = {
        let clock = clock.clone();
        Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst))
    };
    let cfg = MaintainerConfig::default();
    let maintainer = Maintainer::new(
        REGION,
        catalog.clone(),
        dir,
        compactor.clone(),
        owner,
        cfg.clone(),
        None,
    )
    .with_clock(clock_fn);

    let expired_ts_ns: i64 = ((now_ms - 40 * 86_400_000) as i64) * 1_000_000;
    let closed_ts_ns: i64 = ((now_ms - 3_600_000) as i64) * 1_000_000;
    let open_ts_ns: i64 = ((now_ms - 60_000) as i64) * 1_000_000;

    // Seed 1 expired Parquet object + manifest (seq 0..1).
    let expired_input = manifest_file_input("expired-0", expired_ts_ns, 0);
    mem_store.put_raw(&expired_input.s3_path, Bytes::from_static(b"old-parquet"));
    catalog
        .register_file(
            TENANT,
            DATASET,
            "eu:arn1:0",
            0,
            1,
            vec![expired_input.clone()],
        )
        .await
        .unwrap();

    // Seed 2 closed-hour manifests (eligible for tier 0 -> 1 compaction).
    let mut closed_paths = Vec::new();
    for i in 0..2u64 {
        let f = manifest_file_input(&format!("closed-{i:02}"), closed_ts_ns + i as i64, 0);
        mem_store.put_raw(&f.s3_path, Bytes::from_static(b"closed-parquet"));
        closed_paths.push(f.s3_path.clone());
        catalog
            .register_file(TENANT, DATASET, "eu:arn1:0", 1 + i, 2 + i, vec![f])
            .await
            .unwrap();
    }

    // Seed 33 small live manifests in an open hour (exceeds threshold 32, untouched by compaction).
    let mut live_paths = Vec::new();
    for i in 0..33u64 {
        let f = manifest_file_input(&format!("live-{i:02}"), open_ts_ns + i as i64, 0);
        mem_store.put_raw(&f.s3_path, Bytes::from_static(b"live-parquet"));
        live_paths.push(f.s3_path.clone());
        catalog
            .register_file(TENANT, DATASET, "eu:arn1:0", 3 + i, 4 + i, vec![f])
            .await
            .unwrap();
    }

    let dataset = sample_dataset(REGION, DatasetState::Active);
    let report = maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert!(!report.skipped);
    assert_eq!(report.expired_manifests, 1);
    assert_eq!(report.compactions_committed, 1);
    assert_eq!(report.manifests_compacted, 1);
    assert_eq!(
        report.gc_deleted_objects, 0,
        "Rule 12: objects must not be deleted before grace_ms elapses"
    );
    assert!(
        mem_store.contains(&expired_input.s3_path),
        "expired object must survive until grace_ms passes"
    );
    assert_eq!(compactor.calls.lock().unwrap().len(), 1);
    assert_eq!(compactor.calls.lock().unwrap()[0].input_files.len(), 2);

    // Advance past grace_ms -> delayed GC deletes expired Parquet/manifest, replaced closed-hour
    // Parquet files, and superseded manifests.
    let after_grace = now_ms + cfg.grace_ms as u64 + 1_000;
    clock.store(after_grace, std::sync::atomic::Ordering::SeqCst);
    let gc_report = maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert!(gc_report.gc_deleted_objects > 0);
    assert!(
        !mem_store.contains(&expired_input.s3_path),
        "expired Parquet object must be deleted after grace_ms"
    );
    for path in &closed_paths {
        assert!(
            !mem_store.contains(path),
            "replaced closed-hour Parquet object must be deleted after grace_ms"
        );
    }
    for (i, path) in live_paths.iter().enumerate() {
        assert!(
            mem_store.contains(path),
            "live Parquet object live-{i:02} must not be deleted by manifest merge GC"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn maintainer_deleting_purges_s3_first_and_keeps_directory_on_purge_failure() {
    struct RecordingStore {
        inner: Arc<MemoryCatalogStore>,
        fail_delete: Arc<std::sync::atomic::AtomicBool>,
        events: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl CatalogObjectStore for RecordingStore {
        async fn put_if(
            &self,
            path: &str,
            body: Bytes,
            mode: CatalogPutMode,
        ) -> Result<String, CatalogError> {
            self.inner.put_if(path, body, mode).await
        }
        async fn get_if_none_match(
            &self,
            path: &str,
            if_none_match: Option<&str>,
        ) -> Result<CatalogGet, CatalogError> {
            self.inner.get_if_none_match(path, if_none_match).await
        }
        async fn delete(&self, path: &str) -> Result<(), CatalogError> {
            if self.fail_delete.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(CatalogError::Unavailable(
                    "injected s3 delete failure".into(),
                ));
            }
            self.events
                .lock()
                .unwrap()
                .push(format!("s3_delete:{path}"));
            self.inner.delete(path).await
        }
        async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, CatalogError> {
            self.inner.list_prefix(prefix).await
        }
    }

    let keys = make_resolver(REGION).await;
    let mem = Arc::new(MemoryCatalogStore::new());
    let fail_delete = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let events = Arc::new(Mutex::new(Vec::new()));
    let recording = Arc::new(RecordingStore {
        inner: mem.clone(),
        fail_delete: fail_delete.clone(),
        events: events.clone(),
    });
    let catalog = Arc::new(S3Catalog::new(recording, keys, S3CatalogConfig::default()));
    let dir = Arc::new(StubDirectory {
        datasets: Vec::new(),
        removed: Mutex::new(Vec::new()),
        events: events.clone(),
    });
    let compactor = Arc::new(StubCompactor {
        calls: Mutex::new(Vec::new()),
        tenant: TENANT.into(),
        dataset_id: DATASET.into(),
    });
    let owner = Arc::new(StubOwner {
        owned: true,
        calls: Mutex::new(0),
    });
    let now_ms: u64 = 1_710_000_000_000;
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(now_ms));
    let clock_fn = {
        let clock = clock.clone();
        Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst))
    };
    let cfg = MaintainerConfig {
        deletion_drain_delay_ms: 60_000,
        ..MaintainerConfig::default()
    };
    let maintainer = Maintainer::new(
        REGION,
        catalog.clone(),
        dir.clone(),
        compactor,
        owner,
        cfg.clone(),
        None,
    )
    .with_clock(clock_fn);

    let f = manifest_file_input("del-0", 1_700_000_000_000_000_000, 0);
    mem.put_raw(&f.s3_path, Bytes::from_static(b"data"));
    catalog
        .register_file(TENANT, DATASET, "eu:arn1:0", 0, 1, vec![f.clone()])
        .await
        .unwrap();

    let deleting = sample_dataset(REGION, DatasetState::Deleting);

    // 1. First tick immediately fences `current.bin` (`purging = true`) but waits for drain delay.
    let drain_report = maintainer
        .maintain_dataset(DATASET, &deleting)
        .await
        .unwrap();
    assert!(!drain_report.directory_removed);
    assert_eq!(drain_report.purged_objects, 0);
    assert!(
        catalog
            .read_root(TENANT, DATASET)
            .await
            .unwrap()
            .unwrap()
            .purging,
        "dataset root must be fenced immediately on Deleting"
    );
    assert_eq!(
        catalog
            .register_file(
                TENANT,
                DATASET,
                "eu:arn1:0",
                1,
                2,
                vec![manifest_file_input("late", 1_700_000_000_000_000_000, 0)],
            )
            .await
            .unwrap_err(),
        CatalogError::Purging(format!("dataset {TENANT}/{DATASET} is purging"))
    );
    assert!(dir.removed.lock().unwrap().is_empty());

    // 2. Before drain delay completes, still holds off purging even if wall clock jumps forward.
    clock.store(
        now_ms + cfg.deletion_drain_delay_ms + 300_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    tokio::time::sleep(std::time::Duration::from_millis(
        cfg.deletion_drain_delay_ms - 1,
    ))
    .await;
    let still_draining = maintainer
        .maintain_dataset(DATASET, &deleting)
        .await
        .unwrap();
    assert!(!still_draining.directory_removed);
    assert!(dir.removed.lock().unwrap().is_empty());

    // 3. Past monotonic drain delay, purge fails -> directory record MUST NOT be removed!
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    let err = maintainer
        .maintain_dataset(DATASET, &deleting)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(
        dir.removed.lock().unwrap().is_empty(),
        "directory record must stay when S3 purge fails"
    );

    // 4. Purge succeeds -> S3 objects deleted FIRST, THEN directory record removed.
    fail_delete.store(false, std::sync::atomic::Ordering::SeqCst);
    let report = maintainer
        .maintain_dataset(DATASET, &deleting)
        .await
        .unwrap();
    assert!(report.directory_removed);
    assert!(report.purged_objects >= 3);
    assert_eq!(*dir.removed.lock().unwrap(), vec![DATASET.to_owned()]);
    let recorded = events.lock().unwrap().clone();
    assert_eq!(
        recorded.last().map(String::as_str),
        Some(&*format!("remove_dir:{DATASET}"))
    );
    assert!(
        recorded[..recorded.len() - 1]
            .iter()
            .all(|e| e.starts_with("s3_delete:"))
    );
    assert!(
        mem.list_prefix(&format!("{TENANT}/{DATASET}/"))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn maintainer_skips_foreign_region_and_non_owner() {
    let keys = make_resolver(REGION).await;
    let mem = Arc::new(MemoryCatalogStore::new());
    let catalog = Arc::new(S3Catalog::new(mem, keys, S3CatalogConfig::default()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let dir = Arc::new(StubDirectory {
        datasets: Vec::new(),
        removed: Mutex::new(Vec::new()),
        events,
    });
    let compactor = Arc::new(StubCompactor {
        calls: Mutex::new(Vec::new()),
        tenant: TENANT.into(),
        dataset_id: DATASET.into(),
    });
    let owner = Arc::new(StubOwner {
        owned: false,
        calls: Mutex::new(0),
    });
    let maintainer = Maintainer::new(
        REGION,
        catalog,
        dir.clone(),
        compactor,
        owner.clone(),
        MaintainerConfig::default(),
        None,
    );

    let foreign = sample_dataset("us", DatasetState::Deleting);
    let r1 = maintainer
        .maintain_dataset(DATASET, &foreign)
        .await
        .unwrap();
    assert!(r1.skipped);
    assert_eq!(
        *owner.calls.lock().unwrap(),
        0,
        "foreign region skips before owner check"
    );
    assert!(dir.removed.lock().unwrap().is_empty());

    let local = sample_dataset(REGION, DatasetState::Deleting);
    let r2 = maintainer.maintain_dataset(DATASET, &local).await.unwrap();
    assert!(r2.skipped);
    assert_eq!(*owner.calls.lock().unwrap(), 1);
    assert!(dir.removed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn flusher_rejects_foreign_home_region_and_s3_catalog_isolates_dc_source_ids() {
    let keys = make_resolver(REGION).await;
    let mem = Arc::new(MemoryCatalogStore::new());
    let s3_catalog = Arc::new(S3Catalog::new(
        mem,
        keys.clone(),
        S3CatalogConfig::default(),
    ));
    let catalog = Arc::new(S3CatalogClient::new(s3_catalog));

    // 1. Flusher rejects foreign home_region before touching ParquetStore or catalog.
    let cluster = Arc::new(InMemoryCluster::new([
        make_store(),
        make_store(),
        make_store(),
    ]));
    let parquet_store = Arc::new(MemoryParquetStore::new());
    let flusher = Flusher::new(parquet_store.clone(), keys.clone(), cluster, None, 0);
    let foreign_ds = sample_dataset("us", DatasetState::Active);
    let err = flusher
        .flush_entries(
            DATASET,
            &foreign_ds,
            "eu:arn1:0",
            0,
            1,
            &[],
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert!(parquet_store.list().is_empty());

    // 2. End-to-end S3CatalogClient isolates per-DC source_ids (`eu:arn1:0` vs `eu:fra1:0`).
    let f_arn = manifest_file_input("arn-0", 1_700_000_000_000_000_000, 0);
    let f_fra = manifest_file_input("fra-0", 1_700_000_000_000_000_000, 0);
    let (out_arn, wm_arn) = catalog
        .register_file(TENANT, DATASET, "eu:arn1:0", 0, 5, vec![f_arn])
        .await
        .unwrap();
    assert!(matches!(
        out_arn,
        RegisterOutcome::Registered { watermark: 5, .. }
    ));
    assert_eq!(wm_arn, 5);
    assert_eq!(
        catalog
            .get_watermark(TENANT, DATASET, "eu:fra1:0")
            .await
            .unwrap(),
        0
    );

    let (out_fra, wm_fra) = catalog
        .register_file(TENANT, DATASET, "eu:fra1:0", 0, 2, vec![f_fra])
        .await
        .unwrap();
    assert!(matches!(
        out_fra,
        RegisterOutcome::Registered { watermark: 2, .. }
    ));
    assert_eq!(wm_fra, 2);
    assert_eq!(
        catalog
            .get_watermark(TENANT, DATASET, "eu:arn1:0")
            .await
            .unwrap(),
        5
    );
    assert_eq!(
        catalog
            .get_watermark(TENANT, DATASET, "eu:fra1:0")
            .await
            .unwrap(),
        2
    );
}

// --- PR #312 review fix regression tests ---

#[tokio::test]
async fn flusher_refuses_deleting_dataset_without_uploading_or_registering() {
    let keys = make_resolver(REGION).await;
    let cluster = Arc::new(InMemoryCluster::new([
        make_store(),
        make_store(),
        make_store(),
    ]));
    let catalog = Arc::new(StubCatalog::new(0));
    let parquet_store = Arc::new(MemoryParquetStore::new());
    let flusher = Flusher::new(parquet_store.clone(), keys, cluster, None, 0);
    let deleting = sample_dataset(REGION, DatasetState::Deleting);

    let err = flusher
        .flush_entries(
            DATASET,
            &deleting,
            SOURCE,
            0,
            1,
            &[],
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(parquet_store.list().is_empty());
    assert!(catalog.register_calls().is_empty());
}

#[tokio::test]
async fn flusher_noop_only_prefix_truncates_when_catalog_ahead_and_overlap_trailing_noop() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1, s2]));
    let keys = make_resolver(REGION).await;
    let key = SlotKey::new(DATASET, SOURCE).unwrap();

    // 1. NOOP-only prefix with catalog watermark ahead (wm = 2) truncates through min(2, 2, 2) = 2.
    let catalog_ahead = Arc::new(StubCatalog::new(0));
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster.clone(),
        catalog_ahead.clone(),
        keys.clone(),
        0,
    );
    writer.claim_leadership().await.unwrap(); // seq=1 NOOP
    writer.append_noop().await.unwrap(); // seq=2 NOOP
    *catalog_ahead.watermark.lock().unwrap() = 2;

    let entries = s0.committed_entries(&key, 100).unwrap().1;
    assert_eq!(entries.len(), 2);
    let flusher = Flusher::new(
        Arc::new(MemoryParquetStore::new()),
        keys.clone(),
        cluster.clone(),
        None,
        0,
    );
    let dataset = sample_dataset(REGION, DatasetState::Active);
    let out = flusher
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            0,
            2,
            &entries,
            catalog_ahead.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        out.status,
        RegisterOutcome::AlreadyRegistered { watermark: 2 }
    );
    assert_eq!(out.truncated_to, Some(2));
    assert_eq!(s0.read_slot(&key).unwrap().flushed, 2);
    assert!(catalog_ahead.register_calls().is_empty());

    // 2. Overlap reconciliation with trailing NOOP ([NOOP(1), DATA(2), NOOP(3)], wm = 2)
    // must report `truncated_to = Some(2)` instead of returning Ok(None).
    let b0 = make_store();
    let b1 = make_store();
    let b2 = make_store();
    let cluster2 = Arc::new(InMemoryCluster::new([b0.clone(), b1, b2]));
    struct OverlapToTwoCatalog {
        wm: Mutex<u64>,
    }
    #[async_trait]
    impl CatalogClient for OverlapToTwoCatalog {
        async fn get_watermark(
            &self,
            _tenant_id: &str,
            _dataset_id: &str,
            _source_id: &str,
        ) -> Result<u64, Status> {
            Ok(*self.wm.lock().unwrap())
        }
        async fn register_file(
            &self,
            _tenant_id: &str,
            _dataset_id: &str,
            _source_id: &str,
            _start_seq: u64,
            _end_seq: u64,
            _files: Vec<pb::ManifestFileInput>,
        ) -> Result<(RegisterOutcome, u64), Status> {
            *self.wm.lock().unwrap() = 2;
            Ok((RegisterOutcome::Overlap { watermark: 2 }, 2))
        }
    }
    let ov_cat = Arc::new(OverlapToTwoCatalog { wm: Mutex::new(0) });
    let writer2 = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster2.clone(),
        ov_cat.clone(),
        keys.clone(),
        0,
    );
    writer2.claim_leadership().await.unwrap(); // seq=1 NOOP
    let data_seq = writer2
        .append_batch(&event_batch(1_700_000_000_000_000_000, "ev", 100), 100)
        .await
        .unwrap(); // seq=2 DATA
    let noop_seq = writer2.append_noop().await.unwrap(); // seq=3 NOOP
    assert_eq!((data_seq, noop_seq), (2, 3));

    let entries2 = b0.committed_entries(&key, 100).unwrap().1;
    let flusher2 = Flusher::new(Arc::new(MemoryParquetStore::new()), keys, cluster2, None, 0);
    let out2 = flusher2
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            0,
            3,
            &entries2,
            ov_cat.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .expect("must not return Ok(None) after overlap truncation");
    assert_eq!(out2.status, RegisterOutcome::Overlap { watermark: 2 });
    assert_eq!(out2.truncated_to, Some(2));
    assert_eq!(b0.read_slot(&key).unwrap().flushed, 2);
}

#[tokio::test]
async fn maintainer_config_rejects_zero_grace_and_does_not_merge_across_min_dt() {
    // 1. MaintainerConfig::validate() rejects grace_ms == 0 (Rule 12).
    let bad = MaintainerConfig {
        grace_ms: 0,
        ..MaintainerConfig::default()
    };
    assert!(bad.validate().is_err());

    // 2. Small manifests split across two different `min_dt` dates (20 each <= 32 per day,
    // 40 total > 32 overall) must NOT be merged together.
    let keys = make_resolver(REGION).await;
    let mem = Arc::new(MemoryCatalogStore::new());
    let catalog = Arc::new(S3Catalog::new(mem, keys, S3CatalogConfig::default()));
    let dir = Arc::new(StubDirectory {
        datasets: Vec::new(),
        removed: Mutex::new(Vec::new()),
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let compactor = Arc::new(StubCompactor {
        calls: Mutex::new(Vec::new()),
        tenant: TENANT.into(),
        dataset_id: DATASET.into(),
    });
    let owner = Arc::new(StubOwner {
        owned: true,
        calls: Mutex::new(0),
    });
    let now_ms: u64 = 1_710_000_000_000;
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(now_ms));
    let clock_fn = {
        let clock = clock.clone();
        Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst))
    };
    let maintainer = Maintainer::new(
        REGION,
        catalog.clone(),
        dir,
        compactor,
        owner,
        MaintainerConfig::default(),
        None,
    )
    .with_clock(clock_fn);

    let day1_ns: i64 = ((now_ms - 60_000) as i64) * 1_000_000;
    let day2_ns: i64 = ((now_ms - 86_400_000 - 60_000) as i64) * 1_000_000;
    for i in 0..20u64 {
        let f = manifest_file_input(&format!("d1-{i:02}"), day1_ns + i as i64, 0);
        catalog
            .register_file(TENANT, DATASET, "eu:arn1:0", i, i + 1, vec![f])
            .await
            .unwrap();
    }
    for i in 0..20u64 {
        let f = manifest_file_input(&format!("d2-{i:02}"), day2_ns + i as i64, 0);
        catalog
            .register_file(TENANT, DATASET, "eu:arn1:0", 20 + i, 21 + i, vec![f])
            .await
            .unwrap();
    }

    let dataset = sample_dataset(REGION, DatasetState::Active);
    let report = maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert_eq!(report.manifests_compacted, 0);
}

#[tokio::test]
async fn maintainer_continues_past_compaction_race_dispatch_error_and_missing_root() {
    struct FailingCompactor;
    #[async_trait]
    impl CompactionDispatcher for FailingCompactor {
        async fn compact(&self, _req: pb::CompactRequest) -> Result<pb::CompactReply, Status> {
            Err(Status::unavailable("compute offline"))
        }
    }

    let keys = make_resolver(REGION).await;
    let mem = Arc::new(MemoryCatalogStore::new());
    let catalog = Arc::new(S3Catalog::new(
        mem.clone(),
        keys,
        S3CatalogConfig::default(),
    ));
    let dir = Arc::new(StubDirectory {
        datasets: Vec::new(),
        removed: Mutex::new(Vec::new()),
        events: Arc::new(Mutex::new(Vec::new())),
    });
    let owner = Arc::new(StubOwner {
        owned: true,
        calls: Mutex::new(0),
    });
    let now_ms: u64 = 1_710_000_000_000;
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(now_ms));
    let clock_fn = {
        let clock = clock.clone();
        Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst))
    };
    let cfg = MaintainerConfig::default();
    let maintainer = Maintainer::new(
        REGION,
        catalog.clone(),
        dir,
        Arc::new(FailingCompactor),
        owner,
        cfg.clone(),
        None,
    )
    .with_clock(clock_fn.clone());

    let dataset = sample_dataset(REGION, DatasetState::Active);

    // 1. Missing root (`read_root` returns Ok(None)) succeeds cleanly.
    let empty_report = maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert!(!empty_report.skipped);
    assert_eq!(empty_report.manifests_compacted, 0);

    // 2. Compaction dispatch error does NOT block manifest compaction or GC.
    // Put closed-hour manifests on the previous UTC day so manifest compaction (today) leaves
    // them separate for the Rule-11 race test below.
    let closed_ts_ns: i64 = ((now_ms - 86_400_000 - 3_600_000) as i64) * 1_000_000;
    let open_ts_ns: i64 = ((now_ms - 60_000) as i64) * 1_000_000;
    for i in 0..2u64 {
        let f = manifest_file_input(&format!("c-{i:02}"), closed_ts_ns + i as i64, 0);
        catalog
            .register_file(TENANT, DATASET, "eu:arn1:0", i, i + 1, vec![f])
            .await
            .unwrap();
    }
    for i in 0..33u64 {
        let f = manifest_file_input(&format!("m-{i:02}"), open_ts_ns + i as i64, 0);
        catalog
            .register_file(TENANT, DATASET, "eu:arn1:0", 2 + i, 3 + i, vec![f])
            .await
            .unwrap();
    }
    let report = maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert_eq!(report.compactions_committed, 0);
    assert_eq!(
        report.manifests_compacted, 1,
        "manifest compaction must still run after compaction dispatch error"
    );

    // 3. After grace_ms, GC still runs and removes superseded manifests.
    clock.store(
        now_ms + cfg.grace_ms as u64 + 1_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    let gc_report = maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert!(gc_report.gc_deleted_objects > 0);

    // 4. Rule-11 race (`commit_compaction` returns Ok(false)) is logged and counted without failing.
    struct RacingCompactor {
        catalog: Arc<S3Catalog>,
        now_ms: i64,
    }
    #[async_trait]
    impl CompactionDispatcher for RacingCompactor {
        async fn compact(&self, req: pb::CompactRequest) -> Result<pb::CompactReply, Status> {
            // Merge the two closed-hour manifests behind the maintainer's back before returning.
            let root = self
                .catalog
                .read_root(TENANT, DATASET)
                .await
                .unwrap()
                .unwrap();
            let ids: Vec<String> = root
                .manifests
                .iter()
                .filter(|m| m.file_count == 1)
                .map(|m| m.manifest_id.clone())
                .collect();
            self.catalog
                .compact_manifests(TENANT, DATASET, ids, self.now_ms, 60_000)
                .await
                .unwrap();
            let out = manifest_file_input("race-out", 1_709_996_400_000_000_000, req.target_tier);
            Ok(pb::CompactReply {
                output_files: vec![out],
            })
        }
    }
    let race_maintainer = Maintainer::new(
        REGION,
        catalog.clone(),
        Arc::new(StubDirectory {
            datasets: Vec::new(),
            removed: Mutex::new(Vec::new()),
            events: Arc::new(Mutex::new(Vec::new())),
        }),
        Arc::new(RacingCompactor {
            catalog: catalog.clone(),
            now_ms: now_ms as i64,
        }),
        Arc::new(StubOwner {
            owned: true,
            calls: Mutex::new(0),
        }),
        cfg.clone(),
        None,
    )
    .with_clock(clock_fn);
    clock.store(
        now_ms + cfg.grace_ms as u64 + 2,
        std::sync::atomic::Ordering::SeqCst,
    );
    let race_report = race_maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert_eq!(race_report.compactions_committed, 0);
    assert_eq!(race_report.compactions_skipped_race, 1);
}

#[test]
fn catalog_error_purging_maps_to_failed_precondition() {
    let status = bedrock_analytics::flusher::catalog_error_to_status(CatalogError::Purging(
        "dataset purging".into(),
    ));
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains("dataset purging"));
}

#[tokio::test]
async fn quorum_catchup_rewinds_shorter_divergent_suffix() {
    // Trace:
    // - A has: NOOP(1, e1), DATA X(2, e2), NOOP(3, e2)
    // - B & C committed: NOOP(1, e1), NOOP(2, e3), DATA Y(3, e3), DATA Z(4, e3)
    // When leader in e3 appends W(5, e3), A must validate seq 3 against e3 (not A's own e2),
    // rewind to seq 1, and converge to the exact same committed prefix as B and C.
    let s_a = make_store();
    let s_b = make_store();
    let s_c = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();

    let l1 = leader("slot-1");
    let l2 = leader("slot-2");
    let l3 = leader("slot-0");

    // Seed NOOP(1, e1) committed on A, B, C.
    let noop1 = pb::WalEntry {
        seq: 1,
        epoch: 1,
        committed_at_ms: 10,
        kind: pb::wal_entry::Kind::Noop as i32,
        ciphertext: Default::default(),
        key_version: 0,
    };
    for s in [&s_a, &s_b, &s_c] {
        s.reserve(&key, 1).unwrap();
        s.claim(&key, &l1, 1).unwrap();
        s.append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(l1.clone()),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries: vec![noop1.clone()],
                commit_seq: 1,
            },
        )
        .unwrap();
    }

    // Seed uncommitted divergent suffix on A: DATA X(2, e2), NOOP(3, e2).
    s_a.reserve(&key, 2).unwrap();
    s_a.claim(&key, &l2, 2).unwrap();
    s_a.append(
        &key,
        &pb::AppendRequest {
            dataset_id: DATASET.into(),
            source_id: SOURCE.into(),
            leader: Some(l2.clone()),
            epoch: 2,
            prev_seq: 1,
            prev_epoch: 1,
            entries: vec![
                pb::WalEntry {
                    seq: 2,
                    epoch: 2,
                    committed_at_ms: 20,
                    kind: pb::wal_entry::Kind::Data as i32,
                    ciphertext: Bytes::from_static(b"divergent-x"),
                    key_version: 1,
                },
                pb::WalEntry {
                    seq: 3,
                    epoch: 2,
                    committed_at_ms: 21,
                    kind: pb::wal_entry::Kind::Noop as i32,
                    ciphertext: Default::default(),
                    key_version: 0,
                },
            ],
            commit_seq: 1,
        },
    )
    .unwrap();

    // Seed committed log on B & C in e3: NOOP(2, e3), DATA Y(3, e3), DATA Z(4, e3).
    let committed_e3 = vec![
        pb::WalEntry {
            seq: 2,
            epoch: 3,
            committed_at_ms: 30,
            kind: pb::wal_entry::Kind::Noop as i32,
            ciphertext: Default::default(),
            key_version: 0,
        },
        pb::WalEntry {
            seq: 3,
            epoch: 3,
            committed_at_ms: 31,
            kind: pb::wal_entry::Kind::Data as i32,
            ciphertext: Bytes::from_static(b"committed-y"),
            key_version: 1,
        },
        pb::WalEntry {
            seq: 4,
            epoch: 3,
            committed_at_ms: 32,
            kind: pb::wal_entry::Kind::Data as i32,
            ciphertext: Bytes::from_static(b"committed-z"),
            key_version: 1,
        },
    ];
    for s in [&s_b, &s_c] {
        s.reserve(&key, 3).unwrap();
        s.claim(&key, &l3, 3).unwrap();
        s.append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(l3.clone()),
                epoch: 3,
                prev_seq: 1,
                prev_epoch: 1,
                entries: committed_e3.clone(),
                commit_seq: 4,
            },
        )
        .unwrap();
    }

    let cluster = Arc::new(InMemoryCluster::new([
        s_a.clone(),
        s_b.clone(),
        s_c.clone(),
    ]));
    let keys = make_resolver(REGION).await;
    let catalog = Arc::new(StubCatalog::new(0));
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        l3.clone(),
        slot_endpoints(),
        cluster,
        catalog,
        keys,
        0,
    );
    // Claim epoch 4 (with NOOP at seq 5) so A catches up across the shorter divergent suffix.
    writer.claim_leadership().await.unwrap();
    writer
        .append_batch(&event_batch(1_700_000_000_000_000_000, "w", 50), 50)
        .await
        .unwrap();

    let entries_a = s_a.log(&key, &l3, 4, 1, 100).unwrap().1;
    let entries_b = s_b.log(&key, &l3, 4, 1, 100).unwrap().1;
    let entries_c = s_c.log(&key, &l3, 4, 1, 100).unwrap().1;
    assert_eq!(entries_a, entries_b, "A must converge to B's exact log");
    assert_eq!(entries_b, entries_c, "B and C logs must match");
    assert_eq!(entries_a[1].epoch, 3);
    assert_eq!(entries_a[2].ciphertext.as_ref(), b"committed-y");
    assert_eq!(entries_a[3].ciphertext.as_ref(), b"committed-z");
}

#[tokio::test]
async fn bootstrap_non_primary_ready_sibling_cannot_vote_or_drop_acked_rows() {
    struct NoopPeers;
    #[async_trait]
    impl RepairPeers for NoopPeers {
        async fn sources(&self, _start: u64, _end: u64) -> Result<Vec<Source>, Status> {
            Ok(Vec::new())
        }
        async fn page(
            &self,
            _source: &Source,
            _request: pb::RepairRequest,
        ) -> Result<pb::RepairReply, Status> {
            Err(Status::unavailable("unexpected repair page"))
        }
    }

    let primary = make_store();
    let sibling = make_store();
    let peer_b = make_store();
    let peer_c = make_store();
    primary.initialize(true).unwrap();
    sibling.initialize(true).unwrap();

    let mut dir = Directory::new();
    dir.insert(
        0,
        vec![
            Owner {
                node: "node-a".into(),
                state: State::Ready,
            },
            Owner {
                node: "node-b".into(),
                state: State::Ready,
            },
        ],
    );
    let gens = BTreeMap::from([(
        0u64,
        BTreeMap::from([("node-a".into(), 1u64), ("node-b".into(), 1u64)]),
    )]);

    Repair::new(primary.clone(), Arc::new(NoopPeers), "node-a", "eu-1a")
        .tick(&dir, &gens)
        .await
        .unwrap();
    Repair::new(sibling.clone(), Arc::new(NoopPeers), "node-b", "eu-1a")
        .tick(&dir, &gens)
        .await
        .unwrap();

    // Primary stays voting; non-primary Ready sibling is marked non-voting on bootstrap.
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    assert!(!primary.repaired().overlaps(0, 0));
    assert!(sibling.repaired().overlaps(0, 0));
    assert_eq!(
        sibling.reserve(&key, 1).unwrap().refused,
        SlotRefusal::NotVoting as i32
    );

    // Acknowledge a batch on primary + peer_b while peer_c lags at seq 0.
    let keys = make_resolver(REGION).await;
    let catalog = Arc::new(StubCatalog::new(0));
    let cluster = Arc::new(InMemoryCluster::new([
        primary.clone(),
        peer_b.clone(),
        peer_c.clone(),
    ]));
    cluster.set_offline("slot-2", true);
    let w1 = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster,
        catalog.clone(),
        keys.clone(),
        0,
    );
    w1.claim_leadership().await.unwrap();
    let acked_seq = w1
        .append_batch(&event_batch(1_700_000_000_000_000_000, "acked", 10), 10)
        .await
        .unwrap();
    assert_eq!(acked_seq, 2);

    // Now simulate primary + peer_b unreachable: promoted sibling + lagging peer_c MUST NOT
    // form a voting claim quorum of 2.
    let failover_cluster = Arc::new(InMemoryCluster::new([
        sibling.clone(),
        peer_b.clone(),
        peer_c.clone(),
    ]));
    failover_cluster.set_offline("slot-1", true);
    let w2 = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        failover_cluster,
        catalog,
        keys,
        0,
    );
    let err = w2.claim_leadership().await.unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert_eq!(peer_b.read_slot(&key).unwrap().committed, 2);
}

#[test]
fn store_committed_entries_from_enforces_byte_budget_and_single_entry_progress() {
    let store = Store::new(Arc::new(MemoryEngine::new("analytics"))).with_max_page_bytes(50);
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let l = leader("slot-0");
    store.reserve(&key, 1).unwrap();
    store.claim(&key, &l, 1).unwrap();
    let entries: Vec<pb::WalEntry> = (1..=3u64)
        .map(|seq| pb::WalEntry {
            seq,
            epoch: 1,
            committed_at_ms: 100,
            kind: pb::wal_entry::Kind::Data as i32,
            ciphertext: Bytes::from(vec![0xAB; 60]), // larger than 50-byte budget
            key_version: 1,
        })
        .collect();
    store
        .append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(l),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries,
                commit_seq: 3,
            },
        )
        .unwrap();

    // First entry exceeds budget, so it is still emitted alone with `more = true`.
    let (_, page1, more1) = store.committed_entries_from(&key, 0, 100).unwrap();
    assert_eq!(page1.len(), 1);
    assert_eq!(page1[0].seq, 1);
    assert!(more1);

    let (_, page2, more2) = store.committed_entries_from(&key, 1, 100).unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].seq, 2);
    assert!(more2);

    let (_, page3, more3) = store.committed_entries_from(&key, 2, 100).unwrap();
    assert_eq!(page3.len(), 1);
    assert_eq!(page3[0].seq, 3);
    assert!(!more3);
}

#[tokio::test]
async fn quorum_append_acks_on_two_voting_fsyncs_with_hung_third_replica() {
    struct HungThirdCluster {
        inner: Arc<InMemoryCluster>,
        hang_slot: String,
    }
    #[async_trait]
    impl SlotClient for HungThirdCluster {
        async fn reserve(
            &self,
            slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.reserve(slot, req).await
        }
        async fn claim(
            &self,
            slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.claim(slot, req).await
        }
        async fn append(
            &self,
            slot: &SlotEndpoint,
            req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            if slot.host == self.hang_slot {
                std::future::pending::<()>().await;
            }
            self.inner.append(slot, req).await
        }
        async fn log(
            &self,
            slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            SlotClient::log(&*self.inner, slot, req).await
        }
        async fn truncate(
            &self,
            slot: &SlotEndpoint,
            req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.truncate(slot, req).await
        }
    }

    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let inner = Arc::new(InMemoryCluster::new([s0.clone(), s1.clone(), s2.clone()]));
    let cluster = Arc::new(HungThirdCluster {
        inner,
        hang_slot: "slot-0".into(), // Hang slot-0 (first in array!) to prove true concurrency.
    });
    let keys = make_resolver(REGION).await;
    let catalog = Arc::new(StubCatalog::new(0));
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-1"),
        slot_endpoints(),
        cluster,
        catalog,
        keys,
        0,
    );
    let seq = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        writer.claim_leadership().await.unwrap();
        writer
            .append_batch(&event_batch(1_700_000_000_000_000_000, "fast", 10), 10)
            .await
            .unwrap()
    })
    .await
    .expect("append must ack promptly on 2 voting fsyncs despite hung slot-0");
    assert_eq!(seq, 2);
}

#[tokio::test]
async fn flusher_advances_over_thousand_plus_leading_noops_and_registers_trailing_data() {
    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let key = SlotKey::new(DATASET, SOURCE).unwrap();
    let l = leader("slot-0");
    for s in [&s0, &s1, &s2] {
        s.reserve(&key, 1).unwrap();
        s.claim(&key, &l, 1).unwrap();
    }

    // Seed 1,005 leading NOOPs (exceeds MAX_LIMIT = 1,000).
    let mut noop_entries = Vec::new();
    for seq in 1..=1_005u64 {
        noop_entries.push(pb::WalEntry {
            seq,
            epoch: 1,
            committed_at_ms: 100 + seq,
            kind: pb::wal_entry::Kind::Noop as i32,
            ciphertext: Default::default(),
            key_version: 0,
        });
    }
    for s in [&s0, &s1, &s2] {
        s.append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(l.clone()),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries: noop_entries.clone(),
                commit_seq: 1_005,
            },
        )
        .unwrap();
    }

    let keys = make_resolver(REGION).await;
    let (_, dek) = keys.resolve(DATASET, None, 0).await.unwrap();
    let batch = event_batch(1_700_000_000_000_000_000, "after-noops", 999);
    use prost::Message as _;
    let ct = bedrock_lib::crypto::analytics::encrypt_wal_batch(
        &dek,
        TENANT,
        DATASET,
        SOURCE,
        1,
        1_006,
        KeyVersion::new(1).unwrap(),
        &batch.to_proto().encode_to_vec(),
    )
    .unwrap();
    for s in [&s0, &s1, &s2] {
        s.append(
            &key,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(l.clone()),
                epoch: 1,
                prev_seq: 1_005,
                prev_epoch: 1,
                entries: vec![pb::WalEntry {
                    seq: 1_006,
                    epoch: 1,
                    committed_at_ms: 2_000,
                    kind: pb::wal_entry::Kind::Data as i32,
                    ciphertext: ct.clone().into(),
                    key_version: 1,
                }],
                commit_seq: 1_006,
            },
        )
        .unwrap();
    }

    let cluster = Arc::new(InMemoryCluster::new([s0.clone(), s1, s2]));
    let cat_store = Arc::new(MemoryCatalogStore::new());
    let s3_catalog = Arc::new(S3Catalog::new(
        cat_store,
        keys.clone(),
        S3CatalogConfig::default(),
    ));
    let catalog = Arc::new(S3CatalogClient::new(s3_catalog.clone()));
    let pq = Arc::new(MemoryParquetStore::new());
    let flusher = Flusher::new(pq, keys, cluster, None, 0);
    let dataset = sample_dataset(REGION, DatasetState::Active);

    // Page 1: 1,000 NOOPs -> advances watermark with 0 manifests and truncates to 1,000.
    let (rec1, page1, more1) = s0
        .committed_entries_from(&key, 0, bedrock_analytics::store::MAX_LIMIT)
        .unwrap();
    assert_eq!(page1.len(), 1_000);
    assert!(more1);
    let out1 = flusher
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            rec1.flushed,
            rec1.committed,
            &page1,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        out1.status,
        RegisterOutcome::Registered {
            watermark: 1_000,
            manifest_ids: Vec::new(),
        }
    );
    assert_eq!(out1.truncated_to, Some(1_000));

    // Page 2: 5 NOOPs + trailing DATA(1006) -> registers Parquet file and becomes queryable.
    let (rec2, page2, more2) = s0
        .committed_entries_from(&key, 0, bedrock_analytics::store::MAX_LIMIT)
        .unwrap();
    assert!(!more2);
    assert_eq!(page2.len(), 6);
    let out2 = flusher
        .flush_entries(
            DATASET,
            &dataset,
            SOURCE,
            rec2.flushed,
            rec2.committed,
            &page2,
            catalog.as_ref(),
            &slot_endpoints(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out2.files_written, 1);
    assert_eq!(out2.catalog_watermark, 1_006);
    assert_eq!(out2.truncated_to, Some(1_006));
    let root = s3_catalog
        .read_root(TENANT, DATASET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(root.manifests.len(), 1);
    assert_eq!(root.watermarks.get(SOURCE), Some(&1_006));
}

#[test]
fn store_delete_dataset_isolates_siblings_and_prefix_collisions() {
    let store = make_store();
    store.initialize(true).unwrap();
    let ds_target = "ds";
    let ds_prefix_sibling = "ds2";
    let k1 = SlotKey::new(ds_target, "eu:a:0").unwrap();
    let k2 = SlotKey::new(ds_target, "eu:b:0").unwrap();
    let k_other = SlotKey::new(ds_prefix_sibling, "eu:a:0").unwrap();
    let l = leader("slot-0");
    for k in [&k1, &k2, &k_other] {
        store.reserve(k, 1).unwrap();
        store.claim(k, &l, 1).unwrap();
        store
            .append(
                k,
                &pb::AppendRequest {
                    dataset_id: k.dataset_id.clone(),
                    source_id: k.source_id.clone(),
                    leader: Some(l.clone()),
                    epoch: 1,
                    prev_seq: 0,
                    prev_epoch: 0,
                    entries: vec![pb::WalEntry {
                        seq: 1,
                        epoch: 1,
                        committed_at_ms: 100,
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    }],
                    commit_seq: 1,
                },
            )
            .unwrap();
    }

    assert_eq!(store.dirty_slots().len(), 3);
    let deleted = store.delete_dataset(ds_target).unwrap();
    assert_eq!(deleted, 4, "2 meta + 2 log entries deleted for target");
    assert_eq!(
        store.dirty_slots(),
        vec![(ds_prefix_sibling.to_owned(), "eu:a:0".to_owned())]
    );
    assert_eq!(store.read_slot(&k1).unwrap().end_seq, 0);
    assert_eq!(store.read_slot(&k2).unwrap().end_seq, 0);
    assert_eq!(store.read_slot(&k_other).unwrap().end_seq, 1);
    assert!(
        store.trusts(0, 0),
        "delete_dataset must never mark the hash span stale"
    );
}

#[tokio::test]
async fn maintainer_refreshes_clock_after_compaction_rpc_before_commit() {
    struct ClockAdvancingCompactor {
        clock: Arc<std::sync::atomic::AtomicU64>,
        advance_ms: u64,
    }
    #[async_trait]
    impl CompactionDispatcher for ClockAdvancingCompactor {
        async fn compact(&self, req: pb::CompactRequest) -> Result<pb::CompactReply, Status> {
            self.clock
                .fetch_add(self.advance_ms, std::sync::atomic::Ordering::SeqCst);
            let out = manifest_file_input("slow-out", 1_709_996_400_000_000_000, req.target_tier);
            Ok(pb::CompactReply {
                output_files: vec![out],
            })
        }
    }

    let keys = make_resolver(REGION).await;
    let mem = Arc::new(MemoryCatalogStore::new());
    let catalog = Arc::new(S3Catalog::new(mem, keys, S3CatalogConfig::default()));
    let now_ms: u64 = 1_710_000_000_000;
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(now_ms));
    let clock_fn = {
        let clock = clock.clone();
        Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst))
    };
    let cfg = MaintainerConfig::default();
    let maintainer = Maintainer::new(
        REGION,
        catalog.clone(),
        Arc::new(StubDirectory {
            datasets: Vec::new(),
            removed: Mutex::new(Vec::new()),
            events: Arc::new(Mutex::new(Vec::new())),
        }),
        Arc::new(ClockAdvancingCompactor {
            clock: clock.clone(),
            advance_ms: 90_000,
        }),
        Arc::new(StubOwner {
            owned: true,
            calls: Mutex::new(0),
        }),
        cfg.clone(),
        None,
    )
    .with_clock(clock_fn);

    let closed_ts_ns: i64 = ((now_ms - 3_600_000) as i64) * 1_000_000;
    for i in 0..2u64 {
        let f = manifest_file_input(&format!("slow-{i:02}"), closed_ts_ns + i as i64, 0);
        catalog
            .register_file(TENANT, DATASET, "eu:arn1:0", i, i + 1, vec![f])
            .await
            .unwrap();
    }

    let dataset = sample_dataset(REGION, DatasetState::Active);
    let report = maintainer
        .maintain_dataset(DATASET, &dataset)
        .await
        .unwrap();
    assert_eq!(report.compactions_committed, 1);

    let root = catalog.read_root(TENANT, DATASET).await.unwrap().unwrap();
    let expected_gc_after = (now_ms + 90_000) as i64 + cfg.grace_ms;
    assert!(
        !root.gc_objects.is_empty()
            && root
                .gc_objects
                .iter()
                .all(|e| e.gc_after_ms >= expected_gc_after),
        "GC gc_after_ms must use post-RPC clock (>= {expected_gc_after}), got {:?}",
        root.gc_objects
            .iter()
            .map(|e| e.gc_after_ms)
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn quorum_short_circuits_when_two_errors_and_third_replica_hangs() {
    struct TwoErrorsHangThird {
        inner: Arc<InMemoryCluster>,
        fail_phase: Arc<std::sync::atomic::AtomicBool>,
    }
    #[async_trait]
    impl SlotClient for TwoErrorsHangThird {
        async fn reserve(
            &self,
            slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.reserve(slot, req).await
        }
        async fn claim(
            &self,
            slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.claim(slot, req).await
        }
        async fn append(
            &self,
            slot: &SlotEndpoint,
            req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            if self.fail_phase.load(std::sync::atomic::Ordering::SeqCst) {
                match slot.host.as_str() {
                    "slot-0" | "slot-1" => {
                        return Err(Status::unavailable("injected replica failure"));
                    }
                    _ => {
                        std::future::pending::<()>().await;
                    }
                }
            }
            self.inner.append(slot, req).await
        }
        async fn log(
            &self,
            slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            SlotClient::log(&*self.inner, slot, req).await
        }
        async fn truncate(
            &self,
            slot: &SlotEndpoint,
            req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.truncate(slot, req).await
        }
    }

    let s0 = make_store();
    let s1 = make_store();
    let s2 = make_store();
    let inner = Arc::new(InMemoryCluster::new([s0, s1, s2]));
    let fail_phase = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cluster = Arc::new(TwoErrorsHangThird {
        inner,
        fail_phase: fail_phase.clone(),
    });
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster,
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    writer.claim_leadership().await.unwrap();

    fail_phase.store(true, std::sync::atomic::Ordering::SeqCst);
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        writer.append_batch(&event_batch(1_700_000_000_000_000_000, "x", 10), 10),
    )
    .await
    .expect("must short-circuit promptly when quorum is unreachable")
    .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    let (count, bytes) = writer.history_stats().await;
    assert!(count <= 4096);
    assert!(bytes <= 32 * 1024 * 1024);
}

#[tokio::test]
async fn quorum_donor_selection_prefers_authoritative_voting_donor() {
    struct VotingPreferenceCluster {
        inner: Arc<InMemoryCluster>,
        log_hosts: Arc<Mutex<Vec<String>>>,
        record: Arc<std::sync::atomic::AtomicBool>,
    }
    #[async_trait]
    impl SlotClient for VotingPreferenceCluster {
        async fn reserve(
            &self,
            slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.reserve(slot, req).await
        }
        async fn claim(
            &self,
            slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            let mut ans = self.inner.claim(slot, req).await?;
            if slot.host == "slot-0"
                && let Some(s) = ans.slot.as_mut()
            {
                s.voting = false;
            }
            Ok(ans)
        }
        async fn append(
            &self,
            slot: &SlotEndpoint,
            req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            let mut ans = self.inner.append(slot, req).await?;
            if slot.host == "slot-0"
                && let Some(s) = ans.slot.as_mut()
            {
                s.voting = false;
            }
            Ok(ans)
        }
        async fn log(
            &self,
            slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            if self.record.load(std::sync::atomic::Ordering::SeqCst) {
                self.log_hosts.lock().unwrap().push(slot.host.clone());
            }
            SlotClient::log(&*self.inner, slot, req).await
        }
        async fn truncate(
            &self,
            slot: &SlotEndpoint,
            req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            self.inner.truncate(slot, req).await
        }
    }

    // slot-0 is non-voting with seq 1..=3, slot-1 is voting with seq 1..=3, slot-2 lags at seq 1.
    // Even though slot-0 is earlier in index order, donor selection must prefer voting slot-1.
    let d0 = make_store();
    let d1 = make_store();
    let d2 = make_store();
    let dk = SlotKey::new(DATASET, SOURCE).unwrap();
    let l1 = leader("slot-1");
    for s in [&d0, &d1, &d2] {
        s.reserve(&dk, 1).unwrap();
        s.claim(&dk, &l1, 1).unwrap();
        s.append(
            &dk,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(l1.clone()),
                epoch: 1,
                prev_seq: 0,
                prev_epoch: 0,
                entries: vec![pb::WalEntry {
                    seq: 1,
                    epoch: 1,
                    committed_at_ms: 10,
                    kind: pb::wal_entry::Kind::Noop as i32,
                    ciphertext: Default::default(),
                    key_version: 0,
                }],
                commit_seq: 1,
            },
        )
        .unwrap();
    }
    for s in [&d0, &d1] {
        s.append(
            &dk,
            &pb::AppendRequest {
                dataset_id: DATASET.into(),
                source_id: SOURCE.into(),
                leader: Some(l1.clone()),
                epoch: 1,
                prev_seq: 1,
                prev_epoch: 1,
                entries: vec![
                    pb::WalEntry {
                        seq: 2,
                        epoch: 1,
                        committed_at_ms: 20,
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    },
                    pb::WalEntry {
                        seq: 3,
                        epoch: 1,
                        committed_at_ms: 30,
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    },
                ],
                commit_seq: 3,
            },
        )
        .unwrap();
    }
    let d_inner = Arc::new(InMemoryCluster::new([d0, d1, d2]));
    let d_log_hosts = Arc::new(Mutex::new(Vec::new()));
    let d_record = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let d_cluster = Arc::new(VotingPreferenceCluster {
        inner: d_inner,
        log_hosts: d_log_hosts.clone(),
        record: d_record.clone(),
    });
    let w = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-1"),
        slot_endpoints(),
        d_cluster,
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    w.claim_with_options(false).await.unwrap();
    w.trim_history(10).await;
    d_record.store(true, std::sync::atomic::Ordering::SeqCst);
    w.append_noop().await.unwrap();
    let hosts = d_log_hosts.lock().unwrap().clone();
    assert!(
        !hosts.is_empty() && hosts.iter().all(|h| h == "slot-1"),
        "expected authoritative voting donor slot-1 only, got {hosts:?}"
    );
}

#[tokio::test]
async fn bootstrap_cell_quota_2_and_resolve_slots_matches_repair_with_leaving() {
    use bedrock_lib::replication::pb::Member;

    // 1. `select_slot_candidates` picks lowest-`node_id` non-`Populating` owner per cell
    //    (matching `Repair::fill`), even if the lowest `node_id` is `Leaving`.
    let mk_member = |id: &str, addr: &str| Member {
        node_id: id.into(),
        address: addr.into(),
        ..Default::default()
    };
    let chosen = bedrock_analytics::select_slot_candidates(vec![
        (
            "eu-1a".into(),
            "node-b".into(),
            mk_member("node-b", "10.0.0.2:7000"),
        ),
        (
            "eu-1a".into(),
            "node-a".into(),
            mk_member("node-a", "10.0.0.1:7000"),
        ),
        (
            "eu-1b".into(),
            "node-c".into(),
            mk_member("node-c", "10.0.0.3:7000"),
        ),
        (
            "eu-1c".into(),
            "node-d".into(),
            mk_member("node-d", "10.0.0.4:7000"),
        ),
    ])
    .unwrap();
    let hosts: Vec<&str> = chosen.iter().map(|s| s.host.as_str()).collect();
    assert_eq!(hosts, vec!["node-a", "node-c", "node-d"]);

    // 2. With `max_primary_per_cell = 2` (first cell of a 2-cell DC), the first 2 owners
    //    (including a `Leaving` owner) stay voting and the 3rd is marked non-voting.
    struct NoopPeers;
    #[async_trait]
    impl RepairPeers for NoopPeers {
        async fn sources(&self, _start: u64, _end: u64) -> Result<Vec<Source>, Status> {
            Ok(Vec::new())
        }
        async fn page(
            &self,
            _source: &Source,
            _request: pb::RepairRequest,
        ) -> Result<pb::RepairReply, Status> {
            Err(Status::unavailable("unexpected repair page"))
        }
    }
    let mut dir = Directory::new();
    dir.insert(
        0,
        vec![
            Owner {
                node: "node-a".into(),
                state: State::Leaving,
            },
            Owner {
                node: "node-b".into(),
                state: State::Ready,
            },
            Owner {
                node: "node-c".into(),
                state: State::Ready,
            },
        ],
    );
    let gens = BTreeMap::from([(
        0u64,
        BTreeMap::from([
            ("node-a".into(), 1u64),
            ("node-b".into(), 1u64),
            ("node-c".into(), 1u64),
        ]),
    )]);
    let s_b = make_store();
    let s_c = make_store();
    s_b.initialize(true).unwrap();
    s_c.initialize(true).unwrap();
    Repair::new(s_b.clone(), Arc::new(NoopPeers), "node-b", "eu-1a")
        .with_max_primary_per_cell(2)
        .tick(&dir, &gens)
        .await
        .unwrap();
    Repair::new(s_c.clone(), Arc::new(NoopPeers), "node-c", "eu-1a")
        .with_max_primary_per_cell(2)
        .tick(&dir, &gens)
        .await
        .unwrap();
    assert!(
        !s_b.repaired().overlaps(0, 0),
        "rank 1 with quota 2 stays voting"
    );
    assert!(
        s_c.repaired().overlaps(0, 0),
        "rank 2 with quota 2 is non-voting"
    );

    // And with default quota 1 in a 3-cell DC, `node-b` is non-voting when `node-a` is `Leaving`
    // (matching `select_slot_candidates` picking `node-a`).
    let s_b_3cell = make_store();
    s_b_3cell.initialize(true).unwrap();
    Repair::new(s_b_3cell.clone(), Arc::new(NoopPeers), "node-b", "eu-1a")
        .tick(&dir, &gens)
        .await
        .unwrap();
    assert!(
        s_b_3cell.repaired().overlaps(0, 0),
        "rank 1 with quota 1 must be non-voting when Leaving node-a precedes it"
    );
}

#[tokio::test]
async fn quorum_recovery_bounds_history_bytes_during_page_loop() {
    struct LargeRecoveryCluster {
        payload: Bytes,
    }
    #[async_trait]
    impl SlotClient for LargeRecoveryCluster {
        async fn reserve(
            &self,
            _slot: &SlotEndpoint,
            req: pb::ReserveRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            Ok(pb::SlotAnswer {
                refused: SlotRefusal::None as i32,
                slot: Some(pb::SlotState {
                    voting: true,
                    reserved: req.epoch,
                    epoch: 0,
                    leader: None,
                    end_seq: 40,
                    end_epoch: 1,
                    committed: 0,
                    flushed: 0,
                    flushed_epoch: 0,
                }),
            })
        }
        async fn claim(
            &self,
            _slot: &SlotEndpoint,
            req: pb::ClaimRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            Ok(pb::SlotAnswer {
                refused: SlotRefusal::None as i32,
                slot: Some(pb::SlotState {
                    voting: true,
                    reserved: req.epoch,
                    epoch: req.epoch,
                    leader: req.leader,
                    end_seq: 40,
                    end_epoch: 1,
                    committed: 0,
                    flushed: 0,
                    flushed_epoch: 0,
                }),
            })
        }
        async fn append(
            &self,
            _slot: &SlotEndpoint,
            req: pb::AppendRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            Ok(pb::SlotAnswer {
                refused: SlotRefusal::None as i32,
                slot: Some(pb::SlotState {
                    voting: true,
                    reserved: req.epoch,
                    epoch: req.epoch,
                    leader: req.leader,
                    end_seq: req.entries.last().map_or(req.prev_seq, |e| e.seq),
                    end_epoch: req.epoch,
                    committed: req.commit_seq,
                    flushed: 0,
                    flushed_epoch: 0,
                }),
            })
        }
        async fn log(
            &self,
            _slot: &SlotEndpoint,
            req: pb::LogRequest,
        ) -> Result<pb::LogReply, Status> {
            let end = (req.from_seq + 9).min(40);
            let entries: Vec<pb::WalEntry> = (req.from_seq..=end)
                .map(|seq| pb::WalEntry {
                    seq,
                    epoch: 1,
                    committed_at_ms: 100,
                    kind: pb::wal_entry::Kind::Data as i32,
                    ciphertext: self.payload.clone(),
                    key_version: 1,
                })
                .collect();
            Ok(pb::LogReply {
                answer: Some(pb::SlotAnswer {
                    refused: SlotRefusal::None as i32,
                    slot: None,
                }),
                entries,
                more: end < 40,
            })
        }
        async fn truncate(
            &self,
            _slot: &SlotEndpoint,
            _req: pb::TruncateRequest,
        ) -> Result<pb::SlotAnswer, Status> {
            Err(Status::unimplemented("unused"))
        }
    }

    let cluster = Arc::new(LargeRecoveryCluster {
        payload: Bytes::from(vec![0x55; 1024 * 1024]), // 1 MiB per entry * 40 = 40 MiB > 32 MiB cap
    });
    let writer = QuorumWriter::new(
        DATASET,
        TENANT,
        SOURCE,
        leader("slot-0"),
        slot_endpoints(),
        cluster,
        Arc::new(StubCatalog::new(0)),
        make_resolver(REGION).await,
        0,
    );
    writer.claim_with_options(false).await.unwrap();
    let (count, bytes) = writer.history_stats().await;
    assert!(
        bytes <= 32 * 1024 * 1024,
        "history_bytes ({bytes}) must stay <= MAX_HISTORY_BYTES (32 MiB)"
    );
    assert!(
        count < 40,
        "expected older entries to be evicted during recovery, kept {count}"
    );
}
