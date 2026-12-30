//! Adaptive encrypted Parquet flusher (#232 / A-04, `docs/spec/analytics.md`).
//!
//! Rules enforced:
//! - Rule 5 (`flush_uncommitted`): flush strictly entries with `seq > flushed && seq <= committed`.
//! - Rule 6 (`register_per_file`): register every hour-partition Parquet file of `[start_seq, end_seq]`
//!   in ONE `CatalogClient::register_file` call.
//! - Rule 10 (`truncate_before_register`): truncate WAL slots ONLY AFTER `register_file` returns
//!   `Registered` or `AlreadyRegistered`, and only through `min(end_seq, catalog_watermark)`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::Regions;
use bedrock_lib::analytics::pb::register_file_response::Status as RegisterStatus;
use bedrock_lib::analytics::pb::{self, CatalogRequest, CatalogResponse};
use bedrock_lib::analytics::{
    AnalyticsDataset, AnalyticsMetrics, EventRow, LogRow, MetricRow, RowBatch, SpanRow,
    bucket_name, catalog_actor, object_path, write_encrypted_parquet,
};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::KeyVersion;
use bedrock_lib::crypto::analytics::{AnalyticsKeyResolver, decrypt_wal_batch, derive_parquet_key};
use bedrock_lib::volume::InvokeRequest;
use prost::Message;
use tonic::Status;

use crate::quorum::{SlotClient, SlotEndpoint};

/// Adaptive flush thresholds.
#[derive(Clone, Debug)]
pub struct FlushPolicy {
    /// Flush immediately once buffered WAL bytes reach this target.
    pub target_bytes: u64,
    /// Interval while ingest is active (default ~30s).
    pub busy_interval: Duration,
    /// Interval while ingest is quiet (default ~120s).
    pub quiet_interval: Duration,
    /// Ingest rate threshold distinguishing busy from quiet (bytes/sec).
    pub busy_bytes_per_sec: f64,
}

impl Default for FlushPolicy {
    fn default() -> Self {
        Self {
            target_bytes: 8 * 1024 * 1024,
            busy_interval: Duration::from_secs(30),
            quiet_interval: Duration::from_secs(120),
            busy_bytes_per_sec: 64.0 * 1024.0,
        }
    }
}

impl FlushPolicy {
    pub fn should_flush(&self, buffered_bytes: u64, elapsed: Duration, ingest_bps: f64) -> bool {
        if buffered_bytes == 0 {
            return false;
        }
        if buffered_bytes >= self.target_bytes {
            return true;
        }
        let interval = if ingest_bps >= self.busy_bytes_per_sec {
            self.busy_interval
        } else {
            self.quiet_interval
        };
        elapsed >= interval
    }
}

/// Client seam for the `analytics_catalog` actor (stubbable in tests).
#[async_trait]
pub trait CatalogClient: Send + Sync {
    async fn get_watermark(&self, source_id: &str) -> Result<u64, Status>;
    async fn register_file(
        &self,
        req: pb::RegisterFileRequest,
    ) -> Result<pb::RegisterFileResponse, Status>;
}

/// Production [`CatalogClient`] invoking `analytics_catalog` via `Client::invoke_actor`.
pub struct ActorCatalogClient {
    client: Arc<Client>,
    dataset_id: String,
    sharding: bedrock_lib::analytics::CatalogSharding,
    month: Option<String>,
    regions: Regions,
}

impl ActorCatalogClient {
    pub fn new(
        client: Arc<Client>,
        dataset_id: impl Into<String>,
        sharding: bedrock_lib::analytics::CatalogSharding,
        month: Option<String>,
        regions: Regions,
    ) -> Self {
        Self {
            client,
            dataset_id: dataset_id.into(),
            sharding,
            month,
            regions,
        }
    }

    async fn call(&self, op: pb::catalog_request::Op) -> Result<pb::catalog_response::Op, Status> {
        let actor = catalog_actor(
            &self.dataset_id,
            self.sharding,
            self.month.as_deref(),
            &self.regions,
        )
        .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let payload = CatalogRequest { op: Some(op) }.encode_to_vec();
        let reply = self
            .client
            .invoke_actor(InvokeRequest {
                actor: Some(actor),
                payload,
                ..Default::default()
            })
            .await?;
        if reply.code != 0 {
            return Err(Status::new(
                tonic::Code::from_i32(reply.code),
                reply.message,
            ));
        }
        let decoded = CatalogResponse::decode(reply.payload.as_slice())
            .map_err(|e| Status::data_loss(format!("invalid catalog response: {e}")))?;
        decoded
            .op
            .ok_or_else(|| Status::data_loss("empty catalog response"))
    }
}

#[async_trait]
impl CatalogClient for ActorCatalogClient {
    async fn get_watermark(&self, source_id: &str) -> Result<u64, Status> {
        let op = pb::catalog_request::Op::GetWatermark(pb::GetWatermarkRequest {
            source_id: source_id.to_owned(),
        });
        match self.call(op).await? {
            pb::catalog_response::Op::GetWatermark(resp) => Ok(resp.watermark),
            _ => Err(Status::data_loss("unexpected catalog watermark response")),
        }
    }

    async fn register_file(
        &self,
        req: pb::RegisterFileRequest,
    ) -> Result<pb::RegisterFileResponse, Status> {
        let op = pb::catalog_request::Op::RegisterFile(req);
        match self.call(op).await? {
            pb::catalog_response::Op::RegisterFile(resp) => Ok(resp),
            _ => Err(Status::data_loss("unexpected catalog register response")),
        }
    }
}

/// Object-store seam for writing encrypted Parquet files.
#[async_trait]
pub trait ParquetStore: Send + Sync {
    async fn put_object(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), Status>;
}

type ObjectMap = BTreeMap<(String, String), Vec<u8>>;

/// In-memory [`ParquetStore`] used in simulation builds and tests.
#[derive(Clone, Default)]
pub struct MemoryParquetStore {
    objects: Arc<Mutex<ObjectMap>>,
}

impl MemoryParquetStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(bucket.to_owned(), key.to_owned()))
            .cloned()
    }

    pub fn list(&self) -> Vec<(String, String, Vec<u8>)> {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|((b, k), v)| (b.clone(), k.clone(), v.clone()))
            .collect()
    }
}

#[async_trait]
impl ParquetStore for MemoryParquetStore {
    async fn put_object(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), Status> {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((bucket.to_owned(), key.to_owned()), body);
        Ok(())
    }
}

/// Production S3-backed [`ParquetStore`] writing to per-region buckets.
#[cfg(not(madsim))]
pub struct S3ParquetStore {
    base: bedrock_lib::s3::S3Config,
    clients: Mutex<BTreeMap<String, Arc<dyn object_store::ObjectStore>>>,
}

#[cfg(not(madsim))]
impl S3ParquetStore {
    pub fn new(base: bedrock_lib::s3::S3Config) -> Self {
        Self {
            base,
            clients: Mutex::default(),
        }
    }

    fn client_for(&self, bucket: &str) -> Result<Arc<dyn object_store::ObjectStore>, Status> {
        let mut guard = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.get(bucket) {
            return Ok(Arc::clone(existing));
        }
        let mut cfg = self.base.clone();
        cfg.bucket = bucket.to_owned();
        let store =
            bedrock_lib::s3::object_store(&cfg).map_err(|e| Status::internal(e.to_string()))?;
        guard.insert(bucket.to_owned(), Arc::clone(&store));
        Ok(store)
    }
}

#[cfg(not(madsim))]
#[async_trait]
impl ParquetStore for S3ParquetStore {
    async fn put_object(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), Status> {
        let store = self.client_for(bucket)?;
        let path = object_store::path::Path::from(key);
        bedrock_lib::s3::put_checked(&*store, &path, body, object_store::PutMode::Create)
            .await
            .map(|_| ())
            .map_err(|err| match err {
                object_store::Error::NotSupported { .. }
                | object_store::Error::NotImplemented { .. } => {
                    Status::unimplemented("parquet upload operation unsupported")
                }
                object_store::Error::PermissionDenied { .. }
                | object_store::Error::Unauthenticated { .. } => {
                    Status::permission_denied("parquet upload permission denied")
                }
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. } => {
                    Status::already_exists("parquet object already exists")
                }
                _ => Status::unavailable("parquet upload unavailable"),
            })
    }
}

/// Outcome of one flush attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushOutcome {
    pub start_seq: u64,
    pub end_seq: u64,
    pub files_written: usize,
    pub bytes_written: u64,
    pub status: RegisterStatus,
    pub catalog_watermark: u64,
    pub truncated_to: Option<u64>,
}

/// Decrypts committed WAL entries, writes encrypted hourly Parquet files, registers atomically,
/// and truncates slots only after catalog confirmation.
pub struct Flusher {
    parquet: Arc<dyn ParquetStore>,
    keys: Arc<AnalyticsKeyResolver>,
    slot_client: Arc<dyn SlotClient>,
    metrics: Option<AnalyticsMetrics>,
    min_revision: u64,
}

impl Flusher {
    pub fn new(
        parquet: Arc<dyn ParquetStore>,
        keys: Arc<AnalyticsKeyResolver>,
        slot_client: Arc<dyn SlotClient>,
        metrics: Option<AnalyticsMetrics>,
        min_revision: u64,
    ) -> Self {
        Self {
            parquet,
            keys,
            slot_client,
            metrics,
            min_revision,
        }
    }

    /// Flushes committed entries in `(flushed, committed]` for `(dataset, source_id)`.
    #[allow(clippy::too_many_arguments)]
    pub async fn flush_entries(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
        source_id: &str,
        flushed: u64,
        committed: u64,
        entries: &[pb::WalEntry],
        catalog: &dyn CatalogClient,
        slots: &[SlotEndpoint],
    ) -> Result<Option<FlushOutcome>, Status> {
        self.flush_entries_inner(
            dataset_id,
            dataset,
            source_id,
            flushed,
            committed,
            entries,
            Some(catalog),
            |_| unreachable!(),
            slots,
        )
        .await
    }

    /// Like [`Self::flush_entries`], selecting the catalog shard from the validated row
    /// `timestamp_ns` month (for `CatalogSharding::Monthly`) before uploading Parquet objects.
    #[allow(clippy::too_many_arguments)]
    pub async fn flush_entries_with_catalog<F>(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
        source_id: &str,
        flushed: u64,
        committed: u64,
        entries: &[pb::WalEntry],
        catalog_for_month: F,
        slots: &[SlotEndpoint],
    ) -> Result<Option<FlushOutcome>, Status>
    where
        F: FnOnce(Option<&str>) -> Arc<dyn CatalogClient>,
    {
        self.flush_entries_inner(
            dataset_id,
            dataset,
            source_id,
            flushed,
            committed,
            entries,
            None,
            catalog_for_month,
            slots,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn flush_entries_inner<F>(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
        source_id: &str,
        flushed: u64,
        committed: u64,
        entries: &[pb::WalEntry],
        fixed_catalog: Option<&dyn CatalogClient>,
        catalog_for_month: F,
        slots: &[SlotEndpoint],
    ) -> Result<Option<FlushOutcome>, Status>
    where
        F: FnOnce(Option<&str>) -> Arc<dyn CatalogClient>,
    {
        const MAX_OVERLAP_RETRIES: usize = 4;
        let started = bedrock_lib::monotonic_now();
        let is_monthly = dataset.sharding()? == bedrock_lib::analytics::CatalogSharding::Monthly;
        let bucket = bucket_name(&dataset.home_region)?;
        let mut catalog_factory = Some(catalog_for_month);
        let mut cached_catalog: Option<Arc<dyn CatalogClient>> = None;
        let mut cur_flushed = flushed;
        let mut last_truncated_to: Option<u64> = None;

        for _attempt in 0..=MAX_OVERLAP_RETRIES {
            // Rule 5 (`flush_uncommitted`): strictly keep contiguous entries with cur_flushed < seq <= committed.
            let mut eligible: Vec<&pb::WalEntry> = entries
                .iter()
                .filter(|e| e.seq > cur_flushed && e.seq <= committed)
                .collect();
            eligible.sort_by_key(|e| e.seq);

            let mut contiguous = Vec::new();
            let mut expected = cur_flushed.saturating_add(1);
            for entry in eligible {
                if entry.seq == expected {
                    contiguous.push(entry);
                    expected = expected.saturating_add(1);
                } else if entry.seq > expected {
                    break;
                }
            }
            if contiguous.is_empty() {
                return Ok(None);
            }

            // Decrypt contiguous entries, grouping by (table, key_version). For monthly-sharded
            // datasets, split the flush at the first calendar-month boundary so combined
            // single-month batches flush in order without deadlocking.
            let mut events: BTreeMap<u32, Vec<EventRow>> = BTreeMap::new();
            let mut logs: BTreeMap<u32, Vec<LogRow>> = BTreeMap::new();
            let mut spans: BTreeMap<u32, Vec<SpanRow>> = BTreeMap::new();
            let mut metrics_rows: BTreeMap<u32, Vec<MetricRow>> = BTreeMap::new();
            let mut oldest_committed_at_ms: Option<u64> = None;
            let mut target_month: Option<String> = None;
            let mut prefix_end_seq = contiguous[0].seq;
            let mut prefix_epoch = contiguous[0].epoch;
            let mut included_any = false;

            for entry in &contiguous {
                let kind = pb::wal_entry::Kind::try_from(entry.kind)
                    .map_err(|_| Status::data_loss("unknown WAL entry kind"))?;
                if kind == pb::wal_entry::Kind::Noop {
                    prefix_end_seq = entry.seq;
                    prefix_epoch = entry.epoch;
                    included_any = true;
                    continue;
                }
                let version = KeyVersion::new(entry.key_version)
                    .map_err(|e| Status::data_loss(format!("invalid WAL key version: {e}")))?;
                let (_, dek) = self
                    .keys
                    .resolve(dataset_id, Some(version), self.min_revision)
                    .await
                    .map_err(|e| {
                        Status::failed_precondition(format!("analytics key resolve: {e}"))
                    })?;
                let plaintext = decrypt_wal_batch(
                    &dek,
                    &dataset.tenant,
                    dataset_id,
                    source_id,
                    entry.epoch,
                    entry.seq,
                    version,
                    &entry.ciphertext,
                )
                .map_err(|e| {
                    self.keys.record_aead_failure(&e);
                    Status::data_loss(format!("analytics WAL decryption failed: {e}"))
                })?;
                let proto = pb::RowBatchProto::decode(plaintext.as_slice())
                    .map_err(|e| Status::data_loss(format!("invalid WAL RowBatchProto: {e}")))?;
                let batch = RowBatch::from_proto(proto)?;

                if is_monthly {
                    let stats = batch.stats();
                    if stats.row_count > 0 {
                        let min_m = bedrock_lib::analytics::month_partition(stats.min_ts_ns);
                        let max_m = bedrock_lib::analytics::month_partition(stats.max_ts_ns);
                        if min_m != max_m {
                            return Err(Status::failed_precondition(
                                "flush spans multiple calendar months on a monthly-sharded dataset",
                            ));
                        }
                        match &target_month {
                            Some(expected_m) if expected_m != &min_m => {
                                // Stop before this entry so the earlier month prefix flushes first.
                                break;
                            }
                            None => target_month = Some(min_m),
                            _ => {}
                        }
                    }
                }

                // Always preserve the writer's `committed_at_ms`; never trust client-supplied values.
                let writer_committed_ms = entry.committed_at_ms as i64;
                let observe_committed = |oldest: &mut Option<u64>, val: u64| {
                    *oldest = Some(oldest.map_or(val, |c| c.min(val)));
                };
                match batch {
                    RowBatch::Events(mut rows) => {
                        for row in &mut rows {
                            row.committed_at_ms = writer_committed_ms;
                            observe_committed(&mut oldest_committed_at_ms, entry.committed_at_ms);
                        }
                        events.entry(version.get()).or_default().extend(rows);
                    }
                    RowBatch::Logs(mut rows) => {
                        for row in &mut rows {
                            row.committed_at_ms = writer_committed_ms;
                            observe_committed(&mut oldest_committed_at_ms, entry.committed_at_ms);
                        }
                        logs.entry(version.get()).or_default().extend(rows);
                    }
                    RowBatch::Spans(mut rows) => {
                        for row in &mut rows {
                            row.committed_at_ms = writer_committed_ms;
                            observe_committed(&mut oldest_committed_at_ms, entry.committed_at_ms);
                        }
                        spans.entry(version.get()).or_default().extend(rows);
                    }
                    RowBatch::Metrics(mut rows) => {
                        for row in &mut rows {
                            row.committed_at_ms = writer_committed_ms;
                            observe_committed(&mut oldest_committed_at_ms, entry.committed_at_ms);
                        }
                        metrics_rows.entry(version.get()).or_default().extend(rows);
                    }
                }
                prefix_end_seq = entry.seq;
                prefix_epoch = entry.epoch;
                included_any = true;
            }

            if !included_any {
                return Ok(None);
            }

            let start_seq = contiguous[0].seq;
            let end_seq = prefix_end_seq;
            let flush_epoch = prefix_epoch;

            if is_monthly && target_month.is_none() {
                let fallback_ms = contiguous[0].committed_at_ms as i64;
                target_month = Some(bedrock_lib::analytics::month_partition(
                    fallback_ms.saturating_mul(1_000_000),
                ));
            }

            let mut grouped: Vec<(u32, RowBatch)> = Vec::new();
            for (v, rows) in events {
                grouped.push((v, RowBatch::Events(rows)));
            }
            for (v, rows) in logs {
                grouped.push((v, RowBatch::Logs(rows)));
            }
            for (v, rows) in spans {
                grouped.push((v, RowBatch::Spans(rows)));
            }
            for (v, rows) in metrics_rows {
                grouped.push((v, RowBatch::Metrics(rows)));
            }

            let mut manifest_files = Vec::new();
            let mut total_bytes = 0u64;
            for (raw_version, batch) in grouped {
                let version = KeyVersion::new(raw_version)
                    .map_err(|e| Status::data_loss(format!("invalid key version: {e}")))?;
                let (_, dek) = self
                    .keys
                    .resolve(dataset_id, Some(version), self.min_revision)
                    .await
                    .map_err(|e| {
                        Status::failed_precondition(format!("analytics key resolve: {e}"))
                    })?;
                let parquet_key = derive_parquet_key(&dek, dataset_id, version);
                let table = batch.table();
                for ((dt, hr), hour_batch) in batch.partition_by_hour() {
                    let file_id = bedrock_lib::uuidv7();
                    let (ciphertext, stats) =
                        write_encrypted_parquet(&hour_batch, &parquet_key, &file_id).map_err(
                            |e| Status::internal(format!("parquet encryption failed: {e}")),
                        )?;
                    let s3_path =
                        object_path(&dataset.tenant, dataset_id, stats.min_ts_ns, &file_id)?;
                    let byte_size = ciphertext.len() as u64;
                    self.parquet
                        .put_object(&bucket, &s3_path, ciphertext)
                        .await?;
                    total_bytes += byte_size;
                    manifest_files.push(pb::ManifestFileInput {
                        file_id,
                        table: table.to_proto() as i32,
                        dt,
                        hr,
                        s3_path,
                        tier: 0,
                        key_version: version.get(),
                        row_count: stats.row_count,
                        byte_size,
                        min_ts_ns: stats.min_ts_ns,
                        max_ts_ns: stats.max_ts_ns,
                        stats_json: stats.to_json(),
                        committed_at_min_ms: stats.committed_at_min_ms,
                        created_at_ms: bedrock_lib::wall_ms() as i64,
                    });
                }
            }

            if fixed_catalog.is_none()
                && cached_catalog.is_none()
                && let Some(factory) = catalog_factory.take()
            {
                cached_catalog = Some(factory(target_month.as_deref()));
            }
            let catalog: &dyn CatalogClient = match (fixed_catalog, &cached_catalog) {
                (Some(c), _) => c,
                (None, Some(c)) => c.as_ref(),
                (None, None) => unreachable!(),
            };

            // Rule 6 (`register_per_file`): register ALL hour-partition files of [start_seq, end_seq]
            // in ONE catalog transaction.
            let files_written = manifest_files.len();
            let response = catalog
                .register_file(pb::RegisterFileRequest {
                    source_id: source_id.to_owned(),
                    start_seq,
                    end_seq,
                    epoch: flush_epoch,
                    files: manifest_files,
                })
                .await?;

            let status = RegisterStatus::try_from(response.status)
                .map_err(|_| Status::data_loss("unknown RegisterFile status"))?;

            // Reconcile lost-reply Overlap: truncate through `watermark.min(committed)` and retry
            // only the unregistered suffix `(watermark + 1..=end_seq)`.
            if status == RegisterStatus::Overlap && response.watermark > cur_flushed {
                let target = response.watermark.min(committed);
                let mut truncated_any = false;
                if target > cur_flushed {
                    for slot in slots {
                        let req = pb::TruncateRequest {
                            dataset_id: dataset_id.to_owned(),
                            source_id: source_id.to_owned(),
                            through_seq: target,
                        };
                        if let Ok(ans) = self.slot_client.truncate(slot, req).await
                            && ans.refused == pb::SlotRefusal::None as i32
                            && ans.slot.as_ref().is_some_and(|s| s.flushed >= target)
                        {
                            truncated_any = true;
                        }
                    }
                    if truncated_any {
                        last_truncated_to = Some(target);
                    }
                }
                if target < end_seq {
                    cur_flushed = target;
                    continue;
                }
                return Ok(Some(FlushOutcome {
                    start_seq,
                    end_seq,
                    files_written,
                    bytes_written: total_bytes,
                    status,
                    catalog_watermark: response.watermark,
                    truncated_to: last_truncated_to,
                }));
            }

            // Rule 10 (`truncate_before_register`): truncate ONLY after Registered/AlreadyRegistered,
            // and never past catalog_watermark. Report `truncated_to` only if at least one slot
            // actually accepted the truncation.
            let mut truncated_to = last_truncated_to;
            if matches!(
                status,
                RegisterStatus::Registered | RegisterStatus::AlreadyRegistered
            ) {
                let target = end_seq.min(response.watermark);
                if target > cur_flushed {
                    let mut truncated_any = false;
                    for slot in slots {
                        let req = pb::TruncateRequest {
                            dataset_id: dataset_id.to_owned(),
                            source_id: source_id.to_owned(),
                            through_seq: target,
                        };
                        match self.slot_client.truncate(slot, req).await {
                            Ok(ans)
                                if ans.refused == pb::SlotRefusal::None as i32
                                    && ans.slot.as_ref().is_some_and(|s| s.flushed >= target) =>
                            {
                                truncated_any = true;
                            }
                            Ok(ans) => {
                                tracing::debug!(
                                    host = %slot.host,
                                    refused = ans.refused,
                                    target,
                                    "analytics slot truncate did not reach target"
                                );
                            }
                            Err(err) => {
                                tracing::warn!(%err, host = %slot.host, target, "analytics slot truncate failed");
                            }
                        }
                    }
                    if truncated_any {
                        truncated_to = Some(target);
                    }
                }
            }

            if let Some(metrics) = &self.metrics {
                let outcome = match status {
                    RegisterStatus::Registered => "registered",
                    RegisterStatus::AlreadyRegistered => "already_registered",
                    RegisterStatus::Gap => "gap",
                    RegisterStatus::Overlap => "overlap",
                    RegisterStatus::Unspecified => "unspecified",
                };
                metrics.record_flush("l0", outcome, total_bytes, started.elapsed().as_secs_f64());
                if let Some(oldest) = oldest_committed_at_ms
                    && matches!(
                        status,
                        RegisterStatus::Registered | RegisterStatus::AlreadyRegistered
                    )
                {
                    let lag_secs = bedrock_lib::wall_ms().saturating_sub(oldest) as f64 / 1000.0;
                    metrics.record_queryable_lag("l0", outcome, lag_secs);
                }
            }

            return Ok(Some(FlushOutcome {
                start_seq,
                end_seq,
                files_written,
                bytes_written: total_bytes,
                status,
                catalog_watermark: response.watermark,
                truncated_to,
            }));
        }

        Err(Status::aborted(
            "analytics flush overlap reconciliation exceeded retry limit",
        ))
    }
}
