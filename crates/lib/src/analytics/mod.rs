//! Shared Bedrock Analytics types, dataset directory, schemas, encrypted Parquet codec, and metrics (#232 / A-01).

pub mod compat;
pub mod dataset;
pub mod metrics;
pub mod parquet;
pub mod schema;
pub mod telemetry;

/// Generated protobuf and gRPC definitions from `proto/analytics.proto`.
pub mod pb {
    tonic::include_proto!("bedrock.analytics");
}

use chrono::{DateTime, Datelike, Timelike};
use tonic::Status;

use crate::actors::{self, ActorId, Kind, Regions};
use crate::volume as vpb;

pub use dataset::{AnalyticsDataset, CatalogSharding, DatasetState, SYSTEM_TENANT};
pub use metrics::AnalyticsMetrics;
pub use parquet::{read_encrypted_parquet, write_encrypted_parquet};
pub use schema::{EventRow, FileStats, LogRow, MetricRow, RowBatch, SpanRow, TableKind};

fn validate_path_segment(label: &str, value: &str) -> Result<(), Status> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains('/')
        || value.contains('\\')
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

/// Formats the `YYYY-MM` monthly catalog partition for a UTC nanosecond timestamp.
pub fn month_partition(ts_ns: i64) -> String {
    let dt = DateTime::from_timestamp_nanos(ts_ns);
    format!("{:04}-{:02}", dt.year(), dt.month())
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
    validate_path_segment("tenant_id", tenant_id)?;
    validate_path_segment("dataset_id", dataset_id)?;
    validate_path_segment("file_id", file_id)?;
    let (dt, hr) = hour_partition(ts_ns);
    Ok(format!(
        "{tenant_id}/{dataset_id}/dt={dt}/hr={hr:02}/{file_id}.parquet"
    ))
}

/// Returns the catalog actor identifier for `dataset_id`.
///
/// Always uses `namespace = dataset_id` and `kind = Kind::AnalyticsCatalog`.
/// For `CatalogSharding::Monthly`, derives a deterministic actor ID in `home_region`
/// from `(dataset_id, month)` where `month` is `YYYY-MM`.
pub fn catalog_actor(
    dataset_id: &str,
    sharding: CatalogSharding,
    month: Option<&str>,
    regions: &Regions,
) -> Result<vpb::Actor, actors::Error> {
    let parsed = ActorId::parse(regions, dataset_id)?;
    let id = match sharding {
        CatalogSharding::Single => dataset_id.to_owned(),
        CatalogSharding::Monthly => {
            let Some(month) = month else {
                return Err(actors::Error::Malformed(
                    "monthly catalog actor requires a YYYY-MM month".into(),
                ));
            };
            if !is_month(month) {
                return Err(actors::Error::Malformed(format!(
                    "invalid catalog month {month:?}"
                )));
            }
            ActorId::from_name(regions, parsed.region(), dataset_id, month)?.to_string()
        }
    };
    Ok(vpb::Actor {
        namespace: dataset_id.to_owned(),
        id,
        kind: Kind::AnalyticsCatalog as i32,
    })
}

/// Returns the per-region WAL source identifier `{region}:{shard_index}`.
pub fn source_id(region: &str, shard_index: u32) -> String {
    format!("{region}:{shard_index}")
}

fn is_month(month: &str) -> bool {
    let bytes = month.as_bytes();
    bytes.len() == 7
        && bytes[4] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && month[5..7]
            .parse::<u32>()
            .is_ok_and(|m| (1..=12).contains(&m))
}
