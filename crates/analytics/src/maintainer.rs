//! Background dataset maintainer for `bedrock-analytics` (#232 / A-04, `docs/spec/analytics.md`).
//!
//! Runs strictly on each dataset's designated WAL leader (`slots[0]`) inside its `home_region`:
//! - For `DatasetState::Deleting`: purges every S3 object under `{tenant}/{dataset}/` FIRST, and
//!   only after purge succeeds removes the Quicksilver directory record.
//! - For `DatasetState::Active`:
//!   1. Retention expiry (`expire_retention`)
//!   2. Closed-hour / closed-day compaction dispatch (`plan_compactions` -> `Compute` -> `commit_compaction`)
//!   3. Small-manifest compaction (`compact_manifests`)
//!   4. Delayed S3 garbage collection (`run_gc`, Rule 12)

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors;
use bedrock_lib::analytics::{
    AnalyticsDataset, AnalyticsMetrics, CommitCompactionRequest, DatasetState, S3Catalog, pb,
};
use bedrock_lib::cdn::Bulks;
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::records::Record;
use bedrock_lib::replication::pb::member::Status as MemberStatus;
use bedrock_lib::transport::{Class, Peers, tls};
use serde::Deserialize;
use tonic::Status;

use crate::flusher::catalog_error_to_status;
use crate::repair;

const COMPACT_TIMEOUT: Duration = Duration::from_secs(120);

/// Tuning knobs for the background [`Maintainer`] loop.
#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct MaintainerConfig {
    /// Interval between full maintenance sweeps, in seconds.
    pub tick_interval_secs: u64,
    /// Grace window before GC deletes superseded/expired S3 objects, in milliseconds (Rule 12).
    pub grace_ms: i64,
    /// Age past the end of an hour/day before it is eligible for compaction, in milliseconds.
    pub close_after_ms: i64,
    /// Trigger manifest compaction when a `(table, tier)` group has more than this many small manifests.
    pub manifest_compaction_threshold: usize,
    /// A manifest with at most this many files is counted as small for manifest compaction.
    pub small_manifest_max_files: u64,
    /// Maximum small manifests merged in a single `compact_manifests` call.
    pub max_manifests_per_merge: usize,
    /// Maximum compaction plans dispatched per dataset per tick.
    pub max_compactions_per_tick: usize,
    /// Drain delay after marking a `Deleting` dataset `purging` before purging S3 and deleting
    /// its directory record, in milliseconds.
    pub deletion_drain_delay_ms: u64,
}

impl Default for MaintainerConfig {
    fn default() -> Self {
        Self {
            tick_interval_secs: 60,
            grace_ms: 5 * 60_000,
            close_after_ms: 10 * 60_000,
            manifest_compaction_threshold: 32,
            small_manifest_max_files: 16,
            max_manifests_per_merge: 64,
            max_compactions_per_tick: 4,
            deletion_drain_delay_ms: 60_000,
        }
    }
}

impl MaintainerConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.tick_interval_secs == 0 {
            return Err("maintenance.tick_interval_secs must be >= 1".into());
        }
        if self.grace_ms <= 0 {
            return Err("maintenance.grace_ms must be > 0".into());
        }
        if self.close_after_ms < 0 {
            return Err("maintenance.close_after_ms must be >= 0".into());
        }
        if self.max_manifests_per_merge < 2 {
            return Err("maintenance.max_manifests_per_merge must be >= 2".into());
        }
        Ok(())
    }
}

/// Directory listing and deletion seam over `quicksilver/infrastructure`.
#[async_trait]
pub trait DatasetDirectory: Send + Sync {
    async fn list_all_datasets(&self) -> Result<Vec<(String, AnalyticsDataset)>, Status>;
    async fn remove_dataset(&self, dataset_id: &str) -> Result<(), Status>;
}

/// Production [`DatasetDirectory`] scanning `quicksilver/infrastructure` via [`Client::list`].
pub struct QuicksilverDatasetDirectory {
    client: Arc<Client>,
    local_region: String,
    bulks: Option<Arc<dyn Bulks>>,
}

impl QuicksilverDatasetDirectory {
    pub fn new(
        client: Arc<Client>,
        local_region: impl Into<String>,
        bulks: Option<Arc<dyn Bulks>>,
    ) -> Self {
        Self {
            client,
            local_region: local_region.into(),
            bulks,
        }
    }
}

#[async_trait]
impl DatasetDirectory for QuicksilverDatasetDirectory {
    async fn list_all_datasets(&self) -> Result<Vec<(String, AnalyticsDataset)>, Status> {
        let prefix = AnalyticsDataset::PREFIX.as_bytes();
        let mut after = Vec::new();
        let mut datasets = Vec::new();
        loop {
            let page = self
                .client
                .list(
                    actors::SERVICE,
                    actors::DATASET,
                    actors::NAMESPACE,
                    prefix,
                    &after,
                    0,
                    0,
                )
                .await?;
            let entries = page.entries;
            if entries.is_empty() {
                break;
            }
            let prev_after = after.clone();
            for (key, value) in entries {
                after = key.clone();
                let Some(id_bytes) = key.strip_prefix(prefix) else {
                    tracing::warn!(
                        key = %String::from_utf8_lossy(&key),
                        "skipping unexpected key in analytics dataset scan"
                    );
                    continue;
                };
                let Ok(dataset_id) = String::from_utf8(id_bytes.to_vec()) else {
                    tracing::warn!(
                        key = %String::from_utf8_lossy(&key),
                        "skipping non-UTF-8 analytics dataset key"
                    );
                    continue;
                };
                let dataset = match AnalyticsDataset::decode_record(&value) {
                    Ok(ds) => ds,
                    Err(error) => {
                        tracing::warn!(%dataset_id, %error, "skipping malformed analytics dataset record");
                        continue;
                    }
                };
                if dataset.home_region == self.local_region {
                    datasets.push((dataset_id, dataset));
                }
            }
            if !page.more {
                break;
            }
            if after <= prev_after {
                return Err(Status::data_loss(
                    "analytics dataset listing cursor did not advance",
                ));
            }
        }
        Ok(datasets)
    }

    async fn remove_dataset(&self, dataset_id: &str) -> Result<(), Status> {
        let Some(bulks) = &self.bulks else {
            return Err(Status::failed_precondition(
                "write_api is not configured; cannot remove analytics dataset directory record",
            ));
        };
        bedrock_lib::analytics::dataset::remove(bulks.as_ref(), dataset_id)
            .await
            .map_err(|err| Status::unavailable(format!("removing analytics dataset record: {err}")))
    }
}

/// RPC seam dispatching Parquet compaction plans to regional `bedrock-compute` hosts.
#[async_trait]
pub trait CompactionDispatcher: Send + Sync {
    async fn compact(&self, req: pb::CompactRequest) -> Result<pb::CompactReply, Status>;
}

/// Production [`CompactionDispatcher`] picking a healthy `COMPUTE` host in `local_region`.
pub struct ComputeCompactionDispatcher {
    client: Arc<Client>,
    peers: Arc<Peers>,
    local_region: String,
}

impl ComputeCompactionDispatcher {
    pub fn new(client: Arc<Client>, peers: Arc<Peers>, local_region: impl Into<String>) -> Self {
        Self {
            client,
            peers,
            local_region: local_region.into(),
        }
    }
}

#[async_trait]
impl CompactionDispatcher for ComputeCompactionDispatcher {
    async fn compact(&self, req: pb::CompactRequest) -> Result<pb::CompactReply, Status> {
        let mut stale = None;
        let mut last_err = None;
        // Try the cached route table first; if every candidate fails as unavailable, refresh once.
        for attempt in 0..2 {
            let table = self.client.routes(COMPUTE, stale).await?;
            stale = Some(table.revision);
            let mut candidates: Vec<&bedrock_lib::replication::pb::Member> = table
                .members
                .values()
                .filter(|m| {
                    m.region == self.local_region
                        && m.status == MemberStatus::Ready as i32
                        && !m.address.is_empty()
                })
                .collect();
            candidates.sort_by(|a, b| a.node_id.cmp(&b.node_id));
            if candidates.is_empty() {
                last_err = Some(Status::unavailable(format!(
                    "no healthy compute hosts available for compaction in {}",
                    self.local_region
                )));
                continue;
            }
            let by_addr: BTreeMap<&str, &bedrock_lib::replication::pb::Member> = candidates
                .iter()
                .map(|m| (m.address.as_str(), *m))
                .collect();
            let addrs: Vec<&str> = candidates.iter().map(|m| m.address.as_str()).collect();
            let ordered_addrs = self.peers.health().route(&addrs);

            for addr in ordered_addrs {
                let member = by_addr[*addr];
                let channel = match self.peers.pinned(
                    &member.address,
                    Class::Bulk,
                    tls::Identity::from_member(member),
                ) {
                    Ok(ch) => ch,
                    Err(err) => {
                        last_err = Some(Status::unavailable(err.to_string()));
                        continue;
                    }
                };
                let mut client = pb::analytics_query_client::AnalyticsQueryClient::new(channel)
                    .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES);
                let call_req = req.clone();
                match self
                    .peers
                    .call(&member.address, Class::Bulk, COMPACT_TIMEOUT, async move {
                        client.compact(call_req).await
                    })
                    .await
                {
                    Ok(resp) => return Ok(resp.into_inner()),
                    Err(err)
                        if matches!(
                            err.code(),
                            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                        ) =>
                    {
                        tracing::warn!(
                            %err,
                            host = %member.node_id,
                            "analytics compaction RPC failed; trying next compute host"
                        );
                        last_err = Some(err);
                    }
                    Err(err) => return Err(err),
                }
            }
            if attempt == 0 {
                tracing::debug!(
                    revision = table.revision,
                    "all compute candidates failed compaction RPC; refreshing routes once"
                );
            }
        }
        Err(last_err
            .unwrap_or_else(|| Status::unavailable("all compute hosts failed compaction RPC")))
    }
}

/// Ownership check seam ensuring only `slots[0]` maintains a dataset.
#[async_trait]
pub trait DatasetOwnerCheck: Send + Sync {
    async fn owns_dataset(&self, dataset_id: &str) -> Result<bool, Status>;
}

/// Production [`DatasetOwnerCheck`] backed by [`crate::resolve_slots`].
pub struct SlotOwnerCheck {
    cells: Arc<repair::Cells>,
    region: String,
    dc: String,
    local_cell: String,
    local_node: String,
}

impl SlotOwnerCheck {
    pub fn new(
        cells: Arc<repair::Cells>,
        region: impl Into<String>,
        dc: impl Into<String>,
        local_cell: impl Into<String>,
        local_node: impl Into<String>,
    ) -> Self {
        Self {
            cells,
            region: region.into(),
            dc: dc.into(),
            local_cell: local_cell.into(),
            local_node: local_node.into(),
        }
    }
}

#[async_trait]
impl DatasetOwnerCheck for SlotOwnerCheck {
    async fn owns_dataset(&self, dataset_id: &str) -> Result<bool, Status> {
        let slots = crate::resolve_slots(&self.cells, &self.region, &self.dc, dataset_id).await?;
        Ok(slots[0].cell == self.local_cell && slots[0].host == self.local_node)
    }
}

/// Per-dataset maintenance summary returned by [`Maintainer::maintain_dataset`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MaintenanceReport {
    pub skipped: bool,
    pub purged_objects: u64,
    pub directory_removed: bool,
    pub expired_manifests: usize,
    pub compactions_committed: usize,
    pub compactions_skipped_race: usize,
    pub manifests_compacted: usize,
    pub gc_deleted_objects: u64,
}

/// Runs retention expiry, compaction dispatch, manifest compaction, delayed GC, and dataset purge.
pub struct Maintainer {
    local_region: String,
    catalog: Arc<S3Catalog>,
    directory: Arc<dyn DatasetDirectory>,
    dispatcher: Arc<dyn CompactionDispatcher>,
    owner_check: Arc<dyn DatasetOwnerCheck>,
    config: MaintainerConfig,
    metrics: Option<AnalyticsMetrics>,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    deleting_since: Mutex<BTreeMap<String, tokio::time::Instant>>,
}

impl Maintainer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local_region: impl Into<String>,
        catalog: Arc<S3Catalog>,
        directory: Arc<dyn DatasetDirectory>,
        dispatcher: Arc<dyn CompactionDispatcher>,
        owner_check: Arc<dyn DatasetOwnerCheck>,
        config: MaintainerConfig,
        metrics: Option<AnalyticsMetrics>,
    ) -> Self {
        Self {
            local_region: local_region.into(),
            catalog,
            directory,
            dispatcher,
            owner_check,
            config,
            metrics,
            clock: Arc::new(bedrock_lib::wall_ms),
            deleting_since: Mutex::default(),
        }
    }

    /// Overrides the wall-clock function used before each mutation that schedules GC or deletion
    /// draining (default: [`bedrock_lib::wall_ms`]).
    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    pub fn config(&self) -> &MaintainerConfig {
        &self.config
    }

    fn now_i64(&self) -> i64 {
        i64::try_from((self.clock)()).unwrap_or(i64::MAX)
    }

    /// Scans all datasets in `local_region` and maintains each owned dataset independently.
    pub async fn tick(&self) -> Result<(), Status> {
        let datasets = self.directory.list_all_datasets().await?;
        let deleting_ids: BTreeSet<String> = datasets
            .iter()
            .filter(|(_, ds)| ds.dataset_state().ok() == Some(DatasetState::Deleting))
            .map(|(id, _)| id.clone())
            .collect();
        self.deleting_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|id, _| deleting_ids.contains(id));
        for (dataset_id, dataset) in datasets {
            if let Err(error) = self.maintain_dataset(&dataset_id, &dataset).await {
                tracing::warn!(%error, %dataset_id, "analytics dataset maintenance failed");
            }
        }
        Ok(())
    }

    /// Maintains one dataset if it belongs to `local_region` and this node is its `slots[0]` owner.
    pub async fn maintain_dataset(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
    ) -> Result<MaintenanceReport, Status> {
        let mut report = MaintenanceReport::default();
        if dataset.home_region != self.local_region {
            report.skipped = true;
            return Ok(report);
        }
        if !self.owner_check.owns_dataset(dataset_id).await? {
            report.skipped = true;
            return Ok(report);
        }

        let state = dataset.dataset_state()?;
        if state == DatasetState::Deleting {
            // 1. Immediately fence `current.bin` against further mutations (idempotent CAS).
            self.catalog
                .mark_purging(&dataset.tenant, dataset_id)
                .await
                .map_err(catalog_error_to_status)?;
            // 2. Wait out `deletion_drain_delay_ms` using monotonic time so in-flight
            // writers/compactors drain even across wall-clock jumps.
            let now = bedrock_lib::monotonic_now();
            let first_seen = {
                let mut map = self
                    .deleting_since
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *map.entry(dataset_id.to_owned()).or_insert(now)
            };
            if now.duration_since(first_seen)
                < Duration::from_millis(self.config.deletion_drain_delay_ms)
            {
                return Ok(report);
            }
            // 3. Always purge S3 objects BEFORE removing the directory record so retries remain safe.
            let purged = self
                .catalog
                .purge_dataset(&dataset.tenant, dataset_id)
                .await
                .map_err(catalog_error_to_status)?;
            report.purged_objects = purged;
            if let Some(metrics) = &self.metrics
                && purged > 0
            {
                metrics.record_gc_deleted("all", "purged", purged);
            }
            self.directory.remove_dataset(dataset_id).await?;
            self.deleting_since
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(dataset_id);
            report.directory_removed = true;
            return Ok(report);
        }

        self.deleting_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(dataset_id);

        let grace_ms = self.config.grace_ms;

        // 1. Retention expiry (fresh clock immediately before scheduling GC).
        let now_i64 = self.now_i64();
        let cutoff_ns = now_i64
            .saturating_sub(i64::from(dataset.retention_days).saturating_mul(86_400_000))
            .saturating_mul(1_000_000);
        let expired = self
            .catalog
            .expire_retention(&dataset.tenant, dataset_id, cutoff_ns, now_i64, grace_ms)
            .await
            .map_err(catalog_error_to_status)?;
        report.expired_manifests = expired.len();

        // 2. Closed-hour / closed-day compaction dispatch.
        let plan_now_i64 = self.now_i64();
        let plans = self
            .catalog
            .plan_compactions(
                &dataset.tenant,
                dataset_id,
                plan_now_i64,
                self.config.close_after_ms,
            )
            .await
            .map_err(catalog_error_to_status)?;
        for plan in plans.into_iter().take(self.config.max_compactions_per_tick) {
            let tier_label = match plan.target_tier {
                1 => "l1",
                2 => "l2",
                _ => "other",
            };
            let key_version = plan
                .input_files
                .iter()
                .map(|f| f.key_version)
                .max()
                .unwrap_or(0);
            let replaced_file_ids: Vec<String> =
                plan.input_files.iter().map(|f| f.file_id.clone()).collect();
            let req = pb::CompactRequest {
                dataset_id: dataset_id.to_owned(),
                owner: dataset.tenant.clone(),
                table: plan.table,
                target_tier: plan.target_tier,
                input_files: plan.input_files,
                output_dt: plan.dt,
                output_hr: plan.hr,
                key_version,
            };
            let reply = match self.dispatcher.compact(req).await {
                Ok(reply) => reply,
                Err(error) => {
                    if let Some(metrics) = &self.metrics {
                        metrics.record_compaction(tier_label, "error");
                    }
                    tracing::warn!(%error, %dataset_id, job_id = %plan.job_id, "analytics compaction dispatch failed");
                    continue;
                }
            };
            if reply.output_files.is_empty() {
                if let Some(metrics) = &self.metrics {
                    metrics.record_compaction(tier_label, "error");
                }
                tracing::warn!(%dataset_id, job_id = %plan.job_id, "analytics compaction returned no output files");
                continue;
            }
            // Refresh clock right after the compaction RPC finishes so GC grace runs from commit time.
            let commit_now_i64 = self.now_i64();
            let commit_req = CommitCompactionRequest {
                input_manifest_ids: plan.input_manifest_ids,
                replaced_file_ids,
                output_files: reply.output_files,
                now_ms: commit_now_i64,
                grace_ms,
            };
            match self
                .catalog
                .commit_compaction(&dataset.tenant, dataset_id, commit_req)
                .await
            {
                Ok(true) => {
                    report.compactions_committed += 1;
                    if let Some(metrics) = &self.metrics {
                        metrics.record_compaction(tier_label, "ok");
                    }
                }
                Ok(false) => {
                    report.compactions_skipped_race += 1;
                    if let Some(metrics) = &self.metrics {
                        metrics.record_compaction(tier_label, "conflict");
                    }
                    tracing::info!(%dataset_id, job_id = %plan.job_id, "analytics compaction skipped due to Rule-11 race");
                }
                Err(error) => {
                    if let Some(metrics) = &self.metrics {
                        metrics.record_compaction(tier_label, "error");
                    }
                    tracing::warn!(%error, %dataset_id, job_id = %plan.job_id, "analytics compaction commit failed");
                }
            }
        }

        // 3. Manifest compaction for `(table, tier, min_dt)` groups exceeding `manifest_compaction_threshold`.
        // Grouping by `min_dt` keeps different days separated so merging never delays retention expiry.
        if let Some(root) = self
            .catalog
            .read_root(&dataset.tenant, dataset_id)
            .await
            .map_err(catalog_error_to_status)?
        {
            let mut small_groups: BTreeMap<(i32, u32, String), Vec<(i64, String)>> =
                BTreeMap::new();
            for summary in root.manifests {
                if summary.file_count <= self.config.small_manifest_max_files {
                    small_groups
                        .entry((summary.table, summary.tier, summary.min_dt))
                        .or_default()
                        .push((summary.min_ts_ns, summary.manifest_id));
                }
            }
            for ((table, tier, min_dt), mut small) in small_groups {
                if small.len() <= self.config.manifest_compaction_threshold {
                    continue;
                }
                small.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                let merge_ids: Vec<String> = small
                    .into_iter()
                    .take(self.config.max_manifests_per_merge)
                    .map(|(_, id)| id)
                    .collect();
                if merge_ids.len() < 2 {
                    continue;
                }
                let merge_now_i64 = self.now_i64();
                match self
                    .catalog
                    .compact_manifests(
                        &dataset.tenant,
                        dataset_id,
                        merge_ids,
                        merge_now_i64,
                        grace_ms,
                    )
                    .await
                {
                    Ok(Some(_)) => {
                        report.manifests_compacted += 1;
                    }
                    Ok(None) => {
                        tracing::info!(%dataset_id, table, tier, %min_dt, "analytics manifest compaction skipped due to concurrent update");
                    }
                    Err(error) => {
                        tracing::warn!(%error, %dataset_id, table, tier, %min_dt, "analytics manifest compaction failed");
                    }
                }
            }
        }

        // 4. Delayed S3 GC.
        let gc_now_i64 = self.now_i64();
        let gc = self
            .catalog
            .run_gc(&dataset.tenant, dataset_id, gc_now_i64)
            .await
            .map_err(catalog_error_to_status)?;
        let deleted = gc.deleted_parquet_objects + gc.deleted_manifest_objects;
        report.gc_deleted_objects = deleted;
        if let Some(metrics) = &self.metrics
            && deleted > 0
        {
            metrics.record_gc_deleted("all", "ok", deleted);
        }

        Ok(report)
    }
}
