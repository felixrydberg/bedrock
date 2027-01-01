//! Adaptive encrypted Parquet flusher (#232 / A-04, `docs/spec/analytics.md`).
//!
//! Rules enforced:
//! - Rule 5 (`flush_uncommitted`): flush strictly entries with `seq > flushed && seq <= committed`.
//! - Rule 6 (`register_per_file`): register every hour-partition Parquet file of `(cur_flushed, end_seq]`
//!   in ONE `CatalogClient::register_file` call.
//! - Rule 10 (`truncate_before_register`): truncate WAL slots ONLY AFTER `register_file` returns
//!   `Registered` or `AlreadyRegistered`, and only through `min(end_seq, catalog_watermark)`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::analytics::pb;
use bedrock_lib::analytics::{
    AnalyticsDataset, AnalyticsMetrics, CatalogError, DatasetState, EventRow, LogRow, MetricRow,
    RegisterOutcome, RowBatch, S3Catalog, SpanRow, bucket_name, object_path,
    write_encrypted_parquet,
};
use bedrock_lib::crypto::analytics::{AnalyticsKeyResolver, decrypt_wal_batch, derive_parquet_key};
use bedrock_lib::crypto::{CryptoError, KeyVersion};
use prost::Message;
use tonic::Status;

use crate::quorum::{SlotClient, SlotEndpoint};

fn flush_outcome_label(status: &RegisterOutcome) -> &'static str {
    match status {
        RegisterOutcome::Registered { .. } => "registered",
        RegisterOutcome::AlreadyRegistered { .. } => "already_registered",
        RegisterOutcome::Gap { .. } => "gap",
        RegisterOutcome::Overlap { .. } => "overlap",
    }
}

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

/// Client seam for the 2-level encrypted S3 CAS manifest catalog (stubbable in tests).
#[async_trait]
pub trait CatalogClient: Send + Sync {
    async fn get_watermark(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        source_id: &str,
    ) -> Result<u64, Status>;
    async fn register_file(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        source_id: &str,
        start_seq: u64,
        end_seq: u64,
        files: Vec<pb::ManifestFileInput>,
    ) -> Result<(RegisterOutcome, u64), Status>;
}

/// Maps a [`CatalogError`] cleanly onto a [`tonic::Status`].
pub fn catalog_error_to_status(err: CatalogError) -> Status {
    match err {
        CatalogError::InvalidInput(msg) => Status::invalid_argument(msg),
        CatalogError::NotFound(msg) => Status::not_found(msg),
        CatalogError::Conflict(msg) => Status::aborted(msg),
        CatalogError::Purging(msg) => Status::failed_precondition(msg),
        CatalogError::Corruption(msg) => Status::data_loss(msg),
        CatalogError::Crypto(crypto) => match crypto {
            CryptoError::Revoked { .. } | CryptoError::RegionDenied { .. } => {
                Status::permission_denied(crypto.to_string())
            }
            CryptoError::NotFound(msg) => Status::not_found(msg),
            CryptoError::InvalidInput(msg) => Status::invalid_argument(msg),
            CryptoError::Corruption(msg) => Status::data_loss(msg),
            CryptoError::Unavailable(msg) => Status::unavailable(msg),
        },
        CatalogError::Unavailable(msg) => Status::unavailable(msg),
    }
}

/// Production [`CatalogClient`] backed by the regional [`S3Catalog`].
pub struct S3CatalogClient {
    catalog: Arc<S3Catalog>,
}

impl S3CatalogClient {
    pub fn new(catalog: Arc<S3Catalog>) -> Self {
        Self { catalog }
    }
}

#[async_trait]
impl CatalogClient for S3CatalogClient {
    async fn get_watermark(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        source_id: &str,
    ) -> Result<u64, Status> {
        self.catalog
            .get_watermark(tenant_id, dataset_id, source_id)
            .await
            .map_err(catalog_error_to_status)
    }

    async fn register_file(
        &self,
        tenant_id: &str,
        dataset_id: &str,
        source_id: &str,
        start_seq: u64,
        end_seq: u64,
        files: Vec<pb::ManifestFileInput>,
    ) -> Result<(RegisterOutcome, u64), Status> {
        let outcome = self
            .catalog
            .register_file(tenant_id, dataset_id, source_id, start_seq, end_seq, files)
            .await
            .map_err(catalog_error_to_status)?;
        let watermark = match &outcome {
            RegisterOutcome::Registered { watermark, .. }
            | RegisterOutcome::AlreadyRegistered { watermark }
            | RegisterOutcome::Gap { watermark }
            | RegisterOutcome::Overlap { watermark } => *watermark,
        };
        Ok((outcome, watermark))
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

/// Production S3-backed [`ParquetStore`] pinned to a single regional bucket.
///
/// Shares the exact same `Arc<dyn object_store::ObjectStore>` as `ObjectStoreCatalog` so no
/// cross-region bucket switching or credentials exist in a node process.
#[cfg(not(madsim))]
pub struct S3ParquetStore {
    bucket: String,
    store: Arc<dyn object_store::ObjectStore>,
}

#[cfg(not(madsim))]
impl S3ParquetStore {
    pub fn new(bucket: impl Into<String>, store: Arc<dyn object_store::ObjectStore>) -> Self {
        Self {
            bucket: bucket.into(),
            store,
        }
    }
}

#[cfg(not(madsim))]
#[async_trait]
impl ParquetStore for S3ParquetStore {
    async fn put_object(&self, bucket: &str, key: &str, body: Vec<u8>) -> Result<(), Status> {
        if bucket != self.bucket {
            return Err(Status::permission_denied(format!(
                "refusing Parquet upload to foreign bucket {bucket} (pinned to {})",
                self.bucket
            )));
        }
        let path = object_store::path::Path::parse(key).map_err(|err| {
            Status::invalid_argument(format!("invalid parquet object path {key:?}: {err}"))
        })?;
        bedrock_lib::s3::put_checked(&*self.store, &path, body, object_store::PutMode::Create)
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
    pub status: RegisterOutcome,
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
        const MAX_OVERLAP_RETRIES: usize = 4;
        let started = bedrock_lib::monotonic_now();
        if dataset.dataset_state()? != DatasetState::Active {
            return Err(Status::failed_precondition("analytics dataset is deleting"));
        }
        let local_region = self.keys.local_region();
        if dataset.home_region != local_region {
            return Err(Status::permission_denied(format!(
                "analytics dataset belongs to {}, refusing flush in {local_region}",
                dataset.home_region
            )));
        }
        let bucket = bucket_name(&dataset.home_region)?;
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

            let mut events: BTreeMap<u32, Vec<EventRow>> = BTreeMap::new();
            let mut logs: BTreeMap<u32, Vec<LogRow>> = BTreeMap::new();
            let mut spans: BTreeMap<u32, Vec<SpanRow>> = BTreeMap::new();
            let mut metrics_rows: BTreeMap<u32, Vec<MetricRow>> = BTreeMap::new();
            let mut oldest_committed_at_ms: Option<u64> = None;
            let mut prefix_end_seq = contiguous[0].seq;
            let mut included_any = false;

            for entry in &contiguous {
                let kind = pb::wal_entry::Kind::try_from(entry.kind)
                    .map_err(|_| Status::data_loss("unknown WAL entry kind"))?;
                if kind == pb::wal_entry::Kind::Noop {
                    prefix_end_seq = entry.seq;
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
                included_any = true;
            }

            if !included_any {
                return Ok(None);
            }

            let start_seq = contiguous[0].seq;
            let end_seq = prefix_end_seq;

            let has_data = !events.is_empty()
                || !logs.is_empty()
                || !spans.is_empty()
                || !metrics_rows.is_empty();

            // Pre-check the catalog watermark before encrypting/uploading Parquet so already
            // registered, gapped, or overlapping flushes do not leak orphan objects, and so
            // NOOP-only prefixes can truncate when the catalog is already ahead.
            let pre_wm = catalog
                .get_watermark(&dataset.tenant, dataset_id, source_id)
                .await?;
            if !has_data {
                if pre_wm > cur_flushed {
                    let target = end_seq.min(pre_wm).min(committed);
                    if target > cur_flushed
                        && self
                            .truncate_slots(dataset_id, source_id, target, slots)
                            .await
                    {
                        last_truncated_to = Some(target);
                    }
                    if end_seq <= pre_wm {
                        return Ok(Some(FlushOutcome {
                            start_seq,
                            end_seq,
                            files_written: 0,
                            bytes_written: 0,
                            status: RegisterOutcome::AlreadyRegistered { watermark: pre_wm },
                            catalog_watermark: pre_wm,
                            truncated_to: last_truncated_to,
                        }));
                    }
                    if target < end_seq {
                        cur_flushed = target;
                        continue;
                    }
                    return Ok(Some(FlushOutcome {
                        start_seq,
                        end_seq,
                        files_written: 0,
                        bytes_written: 0,
                        status: RegisterOutcome::Overlap { watermark: pre_wm },
                        catalog_watermark: pre_wm,
                        truncated_to: last_truncated_to,
                    }));
                }
                if cur_flushed > pre_wm {
                    return Ok(Some(FlushOutcome {
                        start_seq,
                        end_seq,
                        files_written: 0,
                        bytes_written: 0,
                        status: RegisterOutcome::Gap { watermark: pre_wm },
                        catalog_watermark: pre_wm,
                        truncated_to: last_truncated_to,
                    }));
                }
                let (status, watermark) = catalog
                    .register_file(
                        &dataset.tenant,
                        dataset_id,
                        source_id,
                        cur_flushed,
                        end_seq,
                        Vec::new(),
                    )
                    .await?;
                if matches!(status, RegisterOutcome::Overlap { .. }) && watermark > cur_flushed {
                    let target = watermark.min(committed);
                    if target > cur_flushed
                        && self
                            .truncate_slots(dataset_id, source_id, target, slots)
                            .await
                    {
                        last_truncated_to = Some(target);
                    }
                    if target < end_seq {
                        cur_flushed = target;
                        continue;
                    }
                    return Ok(Some(FlushOutcome {
                        start_seq,
                        end_seq,
                        files_written: 0,
                        bytes_written: 0,
                        status,
                        catalog_watermark: watermark,
                        truncated_to: last_truncated_to,
                    }));
                }
                let mut truncated_to = last_truncated_to;
                if matches!(
                    status,
                    RegisterOutcome::Registered { .. } | RegisterOutcome::AlreadyRegistered { .. }
                ) {
                    let target = end_seq.min(watermark).min(committed);
                    if target > cur_flushed
                        && self
                            .truncate_slots(dataset_id, source_id, target, slots)
                            .await
                    {
                        truncated_to = Some(target);
                    }
                }
                if let Some(metrics) = &self.metrics {
                    metrics.record_flush(
                        "l0",
                        flush_outcome_label(&status),
                        0,
                        started.elapsed().as_secs_f64(),
                    );
                }
                return Ok(Some(FlushOutcome {
                    start_seq,
                    end_seq,
                    files_written: 0,
                    bytes_written: 0,
                    status,
                    catalog_watermark: watermark,
                    truncated_to,
                }));
            }
            if end_seq <= pre_wm {
                let target = end_seq.min(pre_wm).min(committed);
                if target > cur_flushed
                    && self
                        .truncate_slots(dataset_id, source_id, target, slots)
                        .await
                {
                    last_truncated_to = Some(target);
                }
                return Ok(Some(FlushOutcome {
                    start_seq,
                    end_seq,
                    files_written: 0,
                    bytes_written: 0,
                    status: RegisterOutcome::AlreadyRegistered { watermark: pre_wm },
                    catalog_watermark: pre_wm,
                    truncated_to: last_truncated_to,
                }));
            }
            if cur_flushed > pre_wm {
                return Ok(Some(FlushOutcome {
                    start_seq,
                    end_seq,
                    files_written: 0,
                    bytes_written: 0,
                    status: RegisterOutcome::Gap { watermark: pre_wm },
                    catalog_watermark: pre_wm,
                    truncated_to: last_truncated_to,
                }));
            }
            if cur_flushed < pre_wm {
                let target = pre_wm.min(committed);
                if target > cur_flushed
                    && self
                        .truncate_slots(dataset_id, source_id, target, slots)
                        .await
                {
                    last_truncated_to = Some(target);
                }
                if target < end_seq {
                    cur_flushed = target;
                    continue;
                }
                return Ok(Some(FlushOutcome {
                    start_seq,
                    end_seq,
                    files_written: 0,
                    bytes_written: 0,
                    status: RegisterOutcome::Overlap { watermark: pre_wm },
                    catalog_watermark: pre_wm,
                    truncated_to: last_truncated_to,
                }));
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

            // Rule 6 (`register_per_file`): register ALL hour-partition files of `(cur_flushed, end_seq]`
            // in ONE catalog transaction. `S3Catalog::register_file` expects the previous watermark
            // (`cur_flushed`) as its exclusive lower bound `start_seq`.
            let files_written = manifest_files.len();
            let (status, watermark) = catalog
                .register_file(
                    &dataset.tenant,
                    dataset_id,
                    source_id,
                    cur_flushed,
                    end_seq,
                    manifest_files,
                )
                .await?;

            // Reconcile lost-reply Overlap: truncate through `watermark.min(committed)` and retry
            // only the unregistered suffix `(watermark, end_seq]`.
            if matches!(status, RegisterOutcome::Overlap { .. }) && watermark > cur_flushed {
                let target = watermark.min(committed);
                if target > cur_flushed
                    && self
                        .truncate_slots(dataset_id, source_id, target, slots)
                        .await
                {
                    last_truncated_to = Some(target);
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
                    catalog_watermark: watermark,
                    truncated_to: last_truncated_to,
                }));
            }

            // Rule 10 (`truncate_before_register`): truncate ONLY after Registered/AlreadyRegistered,
            // and never past catalog_watermark. Report `truncated_to` only if at least one slot
            // actually accepted the truncation.
            let mut truncated_to = last_truncated_to;
            let registered = matches!(
                status,
                RegisterOutcome::Registered { .. } | RegisterOutcome::AlreadyRegistered { .. }
            );
            if registered {
                let target = end_seq.min(watermark);
                if target > cur_flushed
                    && self
                        .truncate_slots(dataset_id, source_id, target, slots)
                        .await
                {
                    truncated_to = Some(target);
                }
            }

            if let Some(metrics) = &self.metrics {
                let outcome = flush_outcome_label(&status);
                metrics.record_flush("l0", outcome, total_bytes, started.elapsed().as_secs_f64());
                if let Some(oldest) = oldest_committed_at_ms
                    && registered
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
                catalog_watermark: watermark,
                truncated_to,
            }));
        }

        Err(Status::aborted(
            "analytics flush overlap reconciliation exceeded retry limit",
        ))
    }

    async fn truncate_slots(
        &self,
        dataset_id: &str,
        source_id: &str,
        target: u64,
        slots: &[SlotEndpoint],
    ) -> bool {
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
        truncated_any
    }
}
