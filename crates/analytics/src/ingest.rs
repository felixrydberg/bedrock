//! Tonic gRPC `AnalyticsIngest` server (#232 / A-04).
//!
//! Enforces dataset residency (`check_ingest_region`) BEFORE touching any WAL slot, validates
//! the `RowBatch`, stamps `committed_at_ms = wall_ms()`, and commits via the quorum writer.

use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::analytics::dataset::{self, check_ingest_region};
use bedrock_lib::analytics::{
    AnalyticsDataset, AnalyticsMetrics, CatalogSharding, RowBatch, TableKind, month_partition, pb,
};
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::{ANALYTICS, COMPUTE, GATEWAY};
use bedrock_lib::transport::Caller;
use tonic::{Request, Response, Status};

/// Lookup seam for `analytics/datasets/{id}` records in Quicksilver.
#[async_trait]
pub trait DatasetReader: Send + Sync {
    async fn read_dataset(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<Option<AnalyticsDataset>, Status>;
}

/// Production [`DatasetReader`] reading from Quicksilver `infrastructure`.
pub struct QuicksilverDatasetReader {
    client: Arc<Client>,
}

impl QuicksilverDatasetReader {
    pub fn new(client: Arc<Client>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl DatasetReader for QuicksilverDatasetReader {
    async fn read_dataset(
        &self,
        dataset_id: &str,
        min_revision: u64,
    ) -> Result<Option<AnalyticsDataset>, Status> {
        let (dataset, _) = dataset::read(&self.client, dataset_id, min_revision).await?;
        Ok(dataset)
    }
}

/// Result of routing an ingest batch to a dataset's quorum writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IngestOutcome {
    Committed { seq: u64, source_id: String },
    Redirect { leader_address: String },
}

/// Routes validated, residency-checked batches to a [`crate::quorum::QuorumWriter`].
#[async_trait]
pub trait IngestRouter: Send + Sync {
    async fn ingest(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
        batch: &RowBatch,
        committed_at_ms: u64,
        min_revision: u64,
    ) -> Result<IngestOutcome, Status>;
}

/// Restricts `AnalyticsIngest` mTLS callers to gateways, compute hosts, or peer analytics nodes.
pub fn check_ingest_caller(caller: Option<&Caller>) -> Result<(), Status> {
    if let Some(caller) = caller {
        caller.require(&[GATEWAY, COMPUTE, ANALYTICS], None)?;
    }
    Ok(())
}

pub struct IngestService {
    local_region: String,
    datasets: Arc<dyn DatasetReader>,
    router: Arc<dyn IngestRouter>,
    metrics: Option<AnalyticsMetrics>,
}

impl IngestService {
    pub fn new(
        local_region: impl Into<String>,
        datasets: Arc<dyn DatasetReader>,
        router: Arc<dyn IngestRouter>,
        metrics: Option<AnalyticsMetrics>,
    ) -> Self {
        Self {
            local_region: local_region.into(),
            datasets,
            router,
            metrics,
        }
    }
}

#[tonic::async_trait]
impl pb::analytics_ingest_server::AnalyticsIngest for IngestService {
    async fn ingest(
        &self,
        request: Request<pb::IngestRequest>,
    ) -> Result<Response<pb::IngestReply>, Status> {
        let started = bedrock_lib::monotonic_now();
        check_ingest_caller(Caller::of(&request))?;
        let req = request.into_inner();
        if req.dataset_id.is_empty() {
            return Err(Status::invalid_argument("dataset_id is required"));
        }
        let table = TableKind::from_proto(req.table)?;
        let rows_proto = req
            .rows
            .ok_or_else(|| Status::invalid_argument("rows batch is required"))?;
        if TableKind::from_proto(rows_proto.table)? != table {
            return Err(Status::invalid_argument(
                "request table does not match RowBatchProto table",
            ));
        }

        // Read dataset metadata at min_revision and enforce residency BEFORE touching WAL.
        let dataset = self
            .datasets
            .read_dataset(&req.dataset_id, req.min_revision)
            .await?
            .ok_or_else(|| {
                Status::not_found(format!("analytics dataset {} not found", req.dataset_id))
            })?;
        if let Err(status) = check_ingest_region(&dataset, &self.local_region) {
            if let Some(metrics) = &self.metrics {
                metrics.record_ingest("wal", "denied", started.elapsed().as_secs_f64());
            }
            return Err(status);
        }

        let batch = RowBatch::from_proto(rows_proto)?;
        // Reject multi-month batches on monthly-sharded datasets BEFORE touching WAL so the
        // flusher never deadlocks on an unflushable single entry.
        if dataset.sharding()? == CatalogSharding::Monthly {
            let stats = batch.stats();
            if stats.row_count > 0
                && month_partition(stats.min_ts_ns) != month_partition(stats.max_ts_ns)
            {
                if let Some(metrics) = &self.metrics {
                    metrics.record_ingest("wal", "denied", started.elapsed().as_secs_f64());
                }
                return Err(Status::invalid_argument(
                    "batch spans multiple calendar months on a monthly-sharded dataset",
                ));
            }
        }
        let committed_at_ms = bedrock_lib::wall_ms();
        let result = self
            .router
            .ingest(
                &req.dataset_id,
                &dataset,
                &batch,
                committed_at_ms,
                req.min_revision,
            )
            .await;
        match result {
            Ok(IngestOutcome::Committed { seq, source_id }) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record_ingest("wal", "ok", started.elapsed().as_secs_f64());
                }
                Ok(Response::new(pb::IngestReply {
                    committed_at_ms,
                    seq,
                    source_id,
                    leader_redirect: String::new(),
                }))
            }
            Ok(IngestOutcome::Redirect { leader_address }) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record_ingest("wal", "redirect", started.elapsed().as_secs_f64());
                }
                Ok(Response::new(pb::IngestReply {
                    committed_at_ms: 0,
                    seq: 0,
                    source_id: String::new(),
                    leader_redirect: leader_address,
                }))
            }
            Err(status) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record_ingest("wal", "error", started.elapsed().as_secs_f64());
                }
                Err(status)
            }
        }
    }
}
