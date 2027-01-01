//! Shared Bedrock Analytics types, dataset directory, S3 CAS catalog, schemas, encrypted Parquet codec, and metrics (#232 / A-01).

pub mod catalog;
pub mod dataset;
pub mod metrics;
pub mod parquet;
pub mod schema;

/// Generated protobuf and gRPC definitions from `proto/analytics.proto`.
pub mod pb {
    tonic::include_proto!("bedrock.analytics");
}

use chrono::{DateTime, Datelike, Timelike};
use tonic::Status;

pub use catalog::{
    CatalogError, CatalogGet, CatalogObjectStore, CatalogPutMode, CommitCompactionRequest,
    GcReport, QueryPlanRequest, RegisterOutcome, S3Catalog, S3CatalogConfig, catalog_manifest_path,
    catalog_root_path, dataset_prefix,
};
pub use dataset::{AnalyticsDataset, DatasetState, SYSTEM_TENANT};
pub use metrics::AnalyticsMetrics;
pub use parquet::{read_encrypted_parquet, write_encrypted_parquet};
pub use schema::{EventRow, FileStats, LogRow, MetricRow, RowBatch, SpanRow, TableKind};

/// Most input files one compaction job may name.
pub const MAX_COMPACTION_INPUT_FILES: usize = 1024;

fn validate_path_segment(label: &str, value: &str) -> Result<(), Status> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains('/')
        || value.contains('\\')
        || value.contains('%')
        || value.contains('\0')
        || value.chars().any(char::is_control)
    {
        return Err(Status::invalid_argument(format!(
            "invalid analytics {label}"
        )));
    }
    Ok(())
}

/// Returns the isolated per-region analytics bucket name `bedrock-analytics-{region}`.
pub fn bucket_name(region: &str) -> Result<String, Status> {
    validate_path_segment("region", region)?;
    Ok(format!("bedrock-analytics-{region}"))
}

/// Formats `(dt, hr)` (`YYYY-MM-DD`, `0..=23`) for a UTC nanosecond timestamp.
pub fn hour_partition(ts_ns: i64) -> (String, u32) {
    let dt = DateTime::from_timestamp_nanos(ts_ns);
    (
        format!("{:04}-{:02}-{:02}", dt.year(), dt.month(), dt.day()),
        dt.hour(),
    )
}

/// Returns the S3 object key `{tenant_id}/{dataset_id}/dt=YYYY-MM-DD/hr=HH/{file_id}.parquet`.
pub fn object_path(
    tenant_id: &str,
    dataset_id: &str,
    ts_ns: i64,
    file_id: &str,
) -> Result<String, Status> {
    let (dt, hr) = hour_partition(ts_ns);
    partition_object_path(tenant_id, dataset_id, &dt, hr, file_id)
}

/// Returns the only object key the catalog accepts for `file_id` in partition `(dt, hr)`.
pub fn partition_object_path(
    tenant_id: &str,
    dataset_id: &str,
    dt: &str,
    hr: u32,
    file_id: &str,
) -> Result<String, Status> {
    validate_path_segment("tenant_id", tenant_id)?;
    validate_path_segment("dataset_id", dataset_id)?;
    validate_path_segment("dt", dt)?;
    validate_path_segment("file_id", file_id)?;
    Ok(format!(
        "{tenant_id}/{dataset_id}/dt={dt}/hr={hr:02}/{file_id}.parquet"
    ))
}

/// Returns the per-DC WAL source identifier `{region}:{dc}:{shard_index}`.
pub fn source_id(region: &str, dc: &str, shard_index: u32) -> String {
    format!("{region}:{dc}:{shard_index}")
}
