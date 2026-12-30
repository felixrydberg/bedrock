//! Protocol, residency, encryption, and flusher contract tests for `bedrock-analytics` (#232 / A-04).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Bytes;
use bedrock_lib::analytics::dataset::FORMAT_VERSION;
use bedrock_lib::analytics::pb::register_file_response::Status as RegisterStatus;
use bedrock_lib::analytics::pb::{self, SlotRefusal};
use bedrock_lib::analytics::{
    AnalyticsDataset, CatalogSharding, DatasetState, EventRow, RowBatch, TableKind,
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
use bedrock_lib::storage::memory::MemoryEngine;
use tonic::{Code, Request, Status};

use bedrock_analytics::flusher::{CatalogClient, Flusher, MemoryParquetStore};
use bedrock_analytics::ingest::{DatasetReader, IngestOutcome, IngestRouter, IngestService};
use bedrock_analytics::quorum::{QuorumWriter, SlotClient, SlotEndpoint};
use bedrock_analytics::store::{SlotKey, Store};

const TENANT: &str = "tenant-01";
const DATASET: &str = "eu_ds0000000000000000000001";
const REGION: &str = "eu";
const SOURCE: &str = "eu:0";

fn sample_dataset(home_region: &str, pinned: bool, state: DatasetState) -> AnalyticsDataset {
    AnalyticsDataset {
        version: FORMAT_VERSION,
        tenant: TENANT.into(),
        name: "events".into(),
        home_region: home_region.into(),
        jurisdiction_pinned: pinned,
        retention_days: 30,
        catalog_sharding: CatalogSharding::Single as i32,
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
    let mut wrapped_deks = BTreeMap::new();
    let mut kek_refs = BTreeMap::new();
    wrapped_deks.insert(region.to_owned(), wrapped.into_bytes());
    kek_refs.insert(region.to_owned(), kek.as_str().to_owned());
    let record = AnalyticsDatasetKeys {
        format_version: KEY_FORMAT_VERSION,
        tenant_id: TENANT.into(),
        dataset_id: DATASET.into(),
        home_region: region.into(),
        jurisdiction_pinned: true,
        active_version: 1,
        versions: vec![AnalyticsKeyVersion {
            key_version: 1,
            wrapped_deks,
            kek_refs,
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

struct StubCatalog {
    watermark: Mutex<u64>,
    status: Mutex<RegisterStatus>,
    response_watermark: Mutex<Option<u64>>,
    calls: Mutex<Vec<pb::RegisterFileRequest>>,
    events: Mutex<Vec<String>>,
}

impl StubCatalog {
    fn new(watermark: u64) -> Self {
        Self {
            watermark: Mutex::new(watermark),
            status: Mutex::new(RegisterStatus::Registered),
            response_watermark: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
            events: Mutex::new(Vec::new()),
        }
    }

    fn set_response(&self, status: RegisterStatus, wm: u64) {
        *self.status.lock().unwrap() = status;
        *self.response_watermark.lock().unwrap() = Some(wm);
    }

    fn register_calls(&self) -> Vec<pb::RegisterFileRequest> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl CatalogClient for StubCatalog {
    async fn get_watermark(&self, _source_id: &str) -> Result<u64, Status> {
        Ok(*self.watermark.lock().unwrap())
    }

    async fn register_file(
        &self,
        req: pb::RegisterFileRequest,
    ) -> Result<pb::RegisterFileResponse, Status> {
        self.events
            .lock()
            .unwrap()
            .push(format!("register:{}-{}", req.start_seq, req.end_seq));
        let status = *self.status.lock().unwrap();
        let wm = match *self.response_watermark.lock().unwrap() {
            Some(explicit) => explicit,
            None => {
                if matches!(
                    status,
                    RegisterStatus::Registered | RegisterStatus::AlreadyRegistered
                ) {
                    let mut cur = self.watermark.lock().unwrap();
                    *cur = (*cur).max(req.end_seq);
                    *cur
                } else {
                    *self.watermark.lock().unwrap()
                }
            }
        };
        self.calls.lock().unwrap().push(req);
        Ok(pb::RegisterFileResponse {
            status: status as i32,
            watermark: wm,
        })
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
    catalog.set_response(RegisterStatus::Gap, 0);
    let parquet_store = Arc::new(MemoryParquetStore::new());
    let flusher = Flusher::new(
        parquet_store.clone(),
        keys.clone(),
        cluster.clone(),
        None,
        0,
    );
    let dataset = sample_dataset(REGION, true, DatasetState::Active);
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
    assert_eq!(gap_out.status, RegisterStatus::Gap);
    assert_eq!(gap_out.truncated_to, None);
    assert_eq!(s0.read_slot(&key).unwrap().flushed, 0);

    // Now test Registered with watermark capped at 1 -> Rule 10 truncates ONLY through min(2, 1) = 1.
    catalog.set_response(RegisterStatus::Registered, 1);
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
    let reg_calls = catalog.register_calls();
    let last_reg = reg_calls.last().unwrap();
    assert_eq!(last_reg.files.len(), 2);
    assert_eq!(last_reg.start_seq, 1);
    assert_eq!(last_reg.end_seq, 2);
    assert_ne!(last_reg.files[0].hr, last_reg.files[1].hr);

    // AlreadyRegistered also allows truncating through min(end_seq, watermark).
    catalog.set_response(RegisterStatus::AlreadyRegistered, 2);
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
    assert_eq!(already_out.status, RegisterStatus::AlreadyRegistered);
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
            dataset: Some(sample_dataset("eu", true, DatasetState::Active)),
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
            dataset: Some(sample_dataset("eu", true, DatasetState::Deleting)),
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
