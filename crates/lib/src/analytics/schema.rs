//! Fixed generic analytics table schemas (`events`, `logs`, `spans`, `metrics`), row codecs, and file stats.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::hour_partition;
use super::pb;

/// Fixed table kinds supported by Bedrock Analytics (Option 1 generic schema).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TableKind {
    Events,
    Logs,
    Spans,
    Metrics,
}

impl TableKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Logs => "logs",
            Self::Spans => "spans",
            Self::Metrics => "metrics",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "events" => Some(Self::Events),
            "logs" => Some(Self::Logs),
            "spans" => Some(Self::Spans),
            "metrics" => Some(Self::Metrics),
            _ => None,
        }
    }

    pub fn to_proto(self) -> pb::TableKind {
        match self {
            Self::Events => pb::TableKind::Events,
            Self::Logs => pb::TableKind::Logs,
            Self::Spans => pb::TableKind::Spans,
            Self::Metrics => pb::TableKind::Metrics,
        }
    }

    pub fn from_proto(value: i32) -> Result<Self, Status> {
        match pb::TableKind::try_from(value) {
            Ok(pb::TableKind::Events) => Ok(Self::Events),
            Ok(pb::TableKind::Logs) => Ok(Self::Logs),
            Ok(pb::TableKind::Spans) => Ok(Self::Spans),
            Ok(pb::TableKind::Metrics) => Ok(Self::Metrics),
            _ => Err(Status::invalid_argument("unknown analytics table kind")),
        }
    }

    pub fn arrow_schema(self) -> Arc<Schema> {
        let ts = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let fields = match self {
            Self::Events => vec![
                Field::new("timestamp", ts, false),
                Field::new("committed_at", DataType::Int64, false),
                Field::new("event_name", DataType::Utf8, false),
                Field::new("index_key", DataType::Utf8, true),
                Field::new("value", DataType::Float64, true),
                Field::new("attributes", DataType::Utf8, true),
            ],
            Self::Logs => vec![
                Field::new("timestamp", ts, false),
                Field::new("committed_at", DataType::Int64, false),
                Field::new("severity_number", DataType::Int32, false),
                Field::new("severity_text", DataType::Utf8, false),
                Field::new("service_name", DataType::Utf8, false),
                Field::new("trace_id", DataType::Utf8, true),
                Field::new("span_id", DataType::Utf8, true),
                Field::new("body", DataType::Utf8, false),
                Field::new("attributes", DataType::Utf8, true),
            ],
            Self::Spans => vec![
                Field::new("timestamp", ts.clone(), false),
                Field::new("end_timestamp", ts, false),
                Field::new("duration_ns", DataType::Int64, false),
                Field::new("committed_at", DataType::Int64, false),
                Field::new("service_name", DataType::Utf8, false),
                Field::new("trace_id", DataType::Utf8, false),
                Field::new("span_id", DataType::Utf8, false),
                Field::new("parent_span_id", DataType::Utf8, true),
                Field::new("name", DataType::Utf8, false),
                Field::new("kind", DataType::Int32, false),
                Field::new("status_code", DataType::Int32, false),
                Field::new("status_message", DataType::Utf8, true),
                Field::new("attributes", DataType::Utf8, true),
            ],
            Self::Metrics => vec![
                Field::new("timestamp", ts, false),
                Field::new("committed_at", DataType::Int64, false),
                Field::new("service_name", DataType::Utf8, false),
                Field::new("metric_name", DataType::Utf8, false),
                Field::new("metric_type", DataType::Int32, false),
                Field::new("value_f64", DataType::Float64, true),
                Field::new("value_i64", DataType::Int64, true),
                Field::new("unit", DataType::Utf8, true),
                Field::new("attributes", DataType::Utf8, true),
            ],
        };
        Arc::new(Schema::new(fields))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct EventRow {
    pub timestamp_ns: i64,
    pub committed_at_ms: i64,
    pub event_name: String,
    pub index_key: Option<String>,
    pub value: Option<f64>,
    pub attributes_json: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LogRow {
    pub timestamp_ns: i64,
    pub committed_at_ms: i64,
    pub severity_number: i32,
    pub severity_text: String,
    pub service_name: String,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub body: String,
    pub attributes_json: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SpanRow {
    pub timestamp_ns: i64,
    pub end_timestamp_ns: i64,
    pub duration_ns: i64,
    pub committed_at_ms: i64,
    pub service_name: String,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub kind: i32,
    pub status_code: i32,
    pub status_message: Option<String>,
    pub attributes_json: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MetricRow {
    pub timestamp_ns: i64,
    pub committed_at_ms: i64,
    pub service_name: String,
    pub metric_name: String,
    pub metric_type: i32,
    pub value_f64: Option<f64>,
    pub value_i64: Option<i64>,
    pub unit: Option<String>,
    pub attributes_json: Option<String>,
}

/// Homogeneous batch of rows for one fixed [`TableKind`].
#[derive(Clone, Debug, PartialEq)]
pub enum RowBatch {
    Events(Vec<EventRow>),
    Logs(Vec<LogRow>),
    Spans(Vec<SpanRow>),
    Metrics(Vec<MetricRow>),
}

impl RowBatch {
    pub fn table(&self) -> TableKind {
        match self {
            Self::Events(_) => TableKind::Events,
            Self::Logs(_) => TableKind::Logs,
            Self::Spans(_) => TableKind::Spans,
            Self::Metrics(_) => TableKind::Metrics,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Events(r) => r.len(),
            Self::Logs(r) => r.len(),
            Self::Spans(r) => r.len(),
            Self::Metrics(r) => r.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Validates non-emptiness and JSON syntax for all populated `attributes_json` fields.
    pub fn validate(&self) -> Result<(), Status> {
        if self.is_empty() {
            return Err(Status::invalid_argument(
                "analytics batch must not be empty",
            ));
        }
        match self {
            Self::Events(rows) => {
                for r in rows {
                    validate_json(&r.attributes_json)?;
                }
            }
            Self::Logs(rows) => {
                for r in rows {
                    validate_json(&r.attributes_json)?;
                }
            }
            Self::Spans(rows) => {
                for r in rows {
                    validate_json(&r.attributes_json)?;
                }
            }
            Self::Metrics(rows) => {
                for r in rows {
                    validate_json(&r.attributes_json)?;
                }
            }
        }
        Ok(())
    }

    /// Sorts rows stably by `timestamp_ns` ascending.
    pub fn sort_by_timestamp(&mut self) {
        match self {
            Self::Events(r) => r.sort_by_key(|row| row.timestamp_ns),
            Self::Logs(r) => r.sort_by_key(|row| row.timestamp_ns),
            Self::Spans(r) => r.sort_by_key(|row| row.timestamp_ns),
            Self::Metrics(r) => r.sort_by_key(|row| row.timestamp_ns),
        }
    }

    /// Splits a batch into `(dt, hr) -> RowBatch` partitions so multi-hour flushes register atomically (Rule 6).
    pub fn partition_by_hour(self) -> BTreeMap<(String, u32), RowBatch> {
        let mut out = BTreeMap::new();
        match self {
            Self::Events(rows) => {
                for row in rows {
                    let key = hour_partition(row.timestamp_ns);
                    let entry = out.entry(key).or_insert_with(|| Self::Events(Vec::new()));
                    if let Self::Events(vec) = entry {
                        vec.push(row);
                    }
                }
            }
            Self::Logs(rows) => {
                for row in rows {
                    let key = hour_partition(row.timestamp_ns);
                    let entry = out.entry(key).or_insert_with(|| Self::Logs(Vec::new()));
                    if let Self::Logs(vec) = entry {
                        vec.push(row);
                    }
                }
            }
            Self::Spans(rows) => {
                for row in rows {
                    let key = hour_partition(row.timestamp_ns);
                    let entry = out.entry(key).or_insert_with(|| Self::Spans(Vec::new()));
                    if let Self::Spans(vec) = entry {
                        vec.push(row);
                    }
                }
            }
            Self::Metrics(rows) => {
                for row in rows {
                    let key = hour_partition(row.timestamp_ns);
                    let entry = out.entry(key).or_insert_with(|| Self::Metrics(Vec::new()));
                    if let Self::Metrics(vec) = entry {
                        vec.push(row);
                    }
                }
            }
        }
        out
    }

    /// Computes min/max pruning statistics for this batch.
    pub fn stats(&self) -> FileStats {
        let mut stats = FileStats {
            row_count: self.len() as u64,
            min_ts_ns: i64::MAX,
            max_ts_ns: i64::MIN,
            committed_at_min_ms: i64::MAX,
            min_service: None,
            max_service: None,
            min_index_key: None,
            max_index_key: None,
            min_trace_id: None,
            max_trace_id: None,
        };
        let observe_ts = |s: &mut FileStats, ts: i64, c: i64| {
            s.min_ts_ns = s.min_ts_ns.min(ts);
            s.max_ts_ns = s.max_ts_ns.max(ts);
            s.committed_at_min_ms = s.committed_at_min_ms.min(c);
        };
        match self {
            Self::Events(rows) => {
                for r in rows {
                    observe_ts(&mut stats, r.timestamp_ns, r.committed_at_ms);
                    if let Some(k) = r.index_key.as_deref() {
                        update_range(&mut stats.min_index_key, &mut stats.max_index_key, k);
                    }
                }
            }
            Self::Logs(rows) => {
                for r in rows {
                    observe_ts(&mut stats, r.timestamp_ns, r.committed_at_ms);
                    update_range(
                        &mut stats.min_service,
                        &mut stats.max_service,
                        &r.service_name,
                    );
                    if let Some(t) = r.trace_id.as_deref() {
                        update_range(&mut stats.min_trace_id, &mut stats.max_trace_id, t);
                    }
                }
            }
            Self::Spans(rows) => {
                for r in rows {
                    observe_ts(&mut stats, r.timestamp_ns, r.committed_at_ms);
                    update_range(
                        &mut stats.min_service,
                        &mut stats.max_service,
                        &r.service_name,
                    );
                    update_range(
                        &mut stats.min_trace_id,
                        &mut stats.max_trace_id,
                        &r.trace_id,
                    );
                }
            }
            Self::Metrics(rows) => {
                for r in rows {
                    observe_ts(&mut stats, r.timestamp_ns, r.committed_at_ms);
                    update_range(
                        &mut stats.min_service,
                        &mut stats.max_service,
                        &r.service_name,
                    );
                }
            }
        }
        if self.is_empty() {
            stats.min_ts_ns = 0;
            stats.max_ts_ns = 0;
            stats.committed_at_min_ms = 0;
        }
        stats
    }

    pub fn to_proto(&self) -> pb::RowBatchProto {
        match self {
            Self::Events(rows) => pb::RowBatchProto {
                table: pb::TableKind::Events as i32,
                events: rows
                    .iter()
                    .map(|r| pb::EventRowProto {
                        timestamp_ns: r.timestamp_ns,
                        committed_at_ms: r.committed_at_ms,
                        event_name: r.event_name.clone(),
                        index_key: r.index_key.clone(),
                        value: r.value,
                        attributes_json: r.attributes_json.clone(),
                    })
                    .collect(),
                ..Default::default()
            },
            Self::Logs(rows) => pb::RowBatchProto {
                table: pb::TableKind::Logs as i32,
                logs: rows
                    .iter()
                    .map(|r| pb::LogRowProto {
                        timestamp_ns: r.timestamp_ns,
                        committed_at_ms: r.committed_at_ms,
                        severity_number: r.severity_number,
                        severity_text: r.severity_text.clone(),
                        service_name: r.service_name.clone(),
                        trace_id: r.trace_id.clone(),
                        span_id: r.span_id.clone(),
                        body: r.body.clone(),
                        attributes_json: r.attributes_json.clone(),
                    })
                    .collect(),
                ..Default::default()
            },
            Self::Spans(rows) => pb::RowBatchProto {
                table: pb::TableKind::Spans as i32,
                spans: rows
                    .iter()
                    .map(|r| pb::SpanRowProto {
                        timestamp_ns: r.timestamp_ns,
                        end_timestamp_ns: r.end_timestamp_ns,
                        duration_ns: r.duration_ns,
                        committed_at_ms: r.committed_at_ms,
                        service_name: r.service_name.clone(),
                        trace_id: r.trace_id.clone(),
                        span_id: r.span_id.clone(),
                        parent_span_id: r.parent_span_id.clone(),
                        name: r.name.clone(),
                        kind: r.kind,
                        status_code: r.status_code,
                        status_message: r.status_message.clone(),
                        attributes_json: r.attributes_json.clone(),
                    })
                    .collect(),
                ..Default::default()
            },
            Self::Metrics(rows) => pb::RowBatchProto {
                table: pb::TableKind::Metrics as i32,
                metrics: rows
                    .iter()
                    .map(|r| pb::MetricRowProto {
                        timestamp_ns: r.timestamp_ns,
                        committed_at_ms: r.committed_at_ms,
                        service_name: r.service_name.clone(),
                        metric_name: r.metric_name.clone(),
                        metric_type: r.metric_type,
                        value_f64: r.value_f64,
                        value_i64: r.value_i64,
                        unit: r.unit.clone(),
                        attributes_json: r.attributes_json.clone(),
                    })
                    .collect(),
                ..Default::default()
            },
        }
    }

    pub fn from_proto(proto: pb::RowBatchProto) -> Result<Self, Status> {
        let table = TableKind::from_proto(proto.table)?;
        let rows = [
            (TableKind::Events, proto.events.len()),
            (TableKind::Logs, proto.logs.len()),
            (TableKind::Spans, proto.spans.len()),
            (TableKind::Metrics, proto.metrics.len()),
        ];
        if rows.iter().any(|&(other, len)| other != table && len > 0) {
            return Err(Status::invalid_argument(
                "row batch holds rows of another table",
            ));
        }
        let batch = match table {
            TableKind::Events => Self::Events(
                proto
                    .events
                    .into_iter()
                    .map(|r| EventRow {
                        timestamp_ns: r.timestamp_ns,
                        committed_at_ms: r.committed_at_ms,
                        event_name: r.event_name,
                        index_key: r.index_key,
                        value: r.value,
                        attributes_json: r.attributes_json,
                    })
                    .collect(),
            ),
            TableKind::Logs => Self::Logs(
                proto
                    .logs
                    .into_iter()
                    .map(|r| LogRow {
                        timestamp_ns: r.timestamp_ns,
                        committed_at_ms: r.committed_at_ms,
                        severity_number: r.severity_number,
                        severity_text: r.severity_text,
                        service_name: r.service_name,
                        trace_id: r.trace_id,
                        span_id: r.span_id,
                        body: r.body,
                        attributes_json: r.attributes_json,
                    })
                    .collect(),
            ),
            TableKind::Spans => Self::Spans(
                proto
                    .spans
                    .into_iter()
                    .map(|r| SpanRow {
                        timestamp_ns: r.timestamp_ns,
                        end_timestamp_ns: r.end_timestamp_ns,
                        duration_ns: r.duration_ns,
                        committed_at_ms: r.committed_at_ms,
                        service_name: r.service_name,
                        trace_id: r.trace_id,
                        span_id: r.span_id,
                        parent_span_id: r.parent_span_id,
                        name: r.name,
                        kind: r.kind,
                        status_code: r.status_code,
                        status_message: r.status_message,
                        attributes_json: r.attributes_json,
                    })
                    .collect(),
            ),
            TableKind::Metrics => Self::Metrics(
                proto
                    .metrics
                    .into_iter()
                    .map(|r| MetricRow {
                        timestamp_ns: r.timestamp_ns,
                        committed_at_ms: r.committed_at_ms,
                        service_name: r.service_name,
                        metric_name: r.metric_name,
                        metric_type: r.metric_type,
                        value_f64: r.value_f64,
                        value_i64: r.value_i64,
                        unit: r.unit,
                        attributes_json: r.attributes_json,
                    })
                    .collect(),
            ),
        };
        batch.validate()?;
        Ok(batch)
    }
}

/// Summary and pruning statistics stored alongside each file in the Catalog Actor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStats {
    pub row_count: u64,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub committed_at_min_ms: i64,
    pub min_service: Option<String>,
    pub max_service: Option<String>,
    pub min_index_key: Option<String>,
    pub max_index_key: Option<String>,
    pub min_trace_id: Option<String>,
    pub max_trace_id: Option<String>,
}

impl FileStats {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("FileStats serializes to JSON")
    }

    pub fn from_json(raw: &str) -> Result<Self, Status> {
        serde_json::from_str(raw)
            .map_err(|e| Status::data_loss(format!("invalid file stats json: {e}")))
    }
}

fn validate_json(value: &Option<String>) -> Result<(), Status> {
    if let Some(raw) = value {
        serde_json::from_str::<serde_json::Value>(raw)
            .map_err(|e| Status::invalid_argument(format!("invalid attributes JSON: {e}")))?;
    }
    Ok(())
}

fn update_range(min: &mut Option<String>, max: &mut Option<String>, value: &str) {
    match min {
        Some(cur) if value < cur.as_str() => *cur = value.to_owned(),
        None => *min = Some(value.to_owned()),
        _ => {}
    }
    match max {
        Some(cur) if value > cur.as_str() => *cur = value.to_owned(),
        None => *max = Some(value.to_owned()),
        _ => {}
    }
}
