//! Contract tests for A-06 `_system` telemetry sink, AE/OTLP compat layer, and deferred lib follow-ups (#232 / A-06).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::{Dc, Regions, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::analytics::compat::{
    AE_MAX_BLOB_BYTES, AE_MAX_BLOBS, AE_MAX_DOUBLES, AE_MAX_INDEX_BYTES, AE_MAX_SQL_BYTES,
    AeDataPoint, DEFAULT_SERVICE_NAME, OTLP_MAX_BODY_BYTES, OTLP_MAX_ROWS, parse_otlp_logs,
    parse_otlp_metrics, parse_otlp_traces, rewrite_ae_sql,
};
use bedrock_lib::analytics::dataset::system_dataset_id;
use bedrock_lib::analytics::pb::PurgeDatasetRequest;
use bedrock_lib::analytics::telemetry::{
    MemoryTelemetryTransport, TelemetryConfig, TelemetrySink, TelemetryTransport,
    system_dataset_id_for_region,
};
use bedrock_lib::analytics::{
    AnalyticsMetrics, EventRow, LogRow, MetricRow, RowBatch, SpanRow, TableKind,
};
use prost::Message;
use tokio::sync::Notify;
use tonic::{Code, Status};

fn test_regions() -> Regions {
    let mut regions = Regions::new();
    for region in ["eu", "us"] {
        regions.insert(
            region.into(),
            Topology {
                format_version: 1,
                region: region.into(),
                version: 1,
                dcs: vec![Dc {
                    name: format!("{region}-dc1"),
                    cells: vec![format!("{region}-c1")],
                }],
                previous_dcs: vec![],
            },
        );
    }
    regions
}

fn event(name: &str, committed_at_ms: i64) -> EventRow {
    EventRow {
        timestamp_ns: 1_767_000_000_000_000_000,
        committed_at_ms,
        event_name: name.into(),
        index_key: None,
        value: None,
        attributes_json: None,
    }
}

fn log_row(service_name: &str, body: &str) -> LogRow {
    LogRow {
        timestamp_ns: 1_767_000_000_000_000_000,
        committed_at_ms: 0,
        severity_number: 9,
        severity_text: "INFO".into(),
        service_name: service_name.into(),
        trace_id: None,
        span_id: None,
        body: body.into(),
        attributes_json: None,
    }
}

fn span_row(service_name: &str, name: &str) -> SpanRow {
    SpanRow {
        timestamp_ns: 1_767_000_000_000_000_000,
        end_timestamp_ns: 1_767_000_000_010_000_000,
        duration_ns: 10_000_000,
        committed_at_ms: 0,
        service_name: service_name.into(),
        trace_id: "trace-1".into(),
        span_id: "span-1".into(),
        parent_span_id: None,
        name: name.into(),
        kind: 2,
        status_code: 1,
        status_message: None,
        attributes_json: None,
    }
}

fn metric_row(service_name: &str, metric_name: &str) -> MetricRow {
    MetricRow {
        timestamp_ns: 1_767_000_000_000_000_000,
        committed_at_ms: 0,
        service_name: service_name.into(),
        metric_name: metric_name.into(),
        metric_type: 1,
        value_f64: Some(1.0),
        value_i64: None,
        unit: Some("1".into()),
        attributes_json: None,
    }
}

struct BlockingTransport {
    entered: Arc<Notify>,
    release: tokio::sync::watch::Receiver<bool>,
    sent: Arc<std::sync::Mutex<Vec<(String, RowBatch)>>>,
}

#[async_trait]
impl TelemetryTransport for BlockingTransport {
    async fn send(&self, dataset_id: &str, batch: RowBatch) -> Result<(), Status> {
        self.entered.notify_waiters();
        let mut release = self.release.clone();
        while !*release.borrow_and_update() {
            if release.changed().await.is_err() {
                break;
            }
        }
        self.sent
            .lock()
            .unwrap()
            .push((dataset_id.to_owned(), batch));
        Ok(())
    }
}

#[tokio::test]
async fn telemetry_sink_batches_by_table_stamps_defaults_and_drains_on_shutdown() {
    let regions = test_regions();
    let ds_id = system_dataset_id_for_region(&regions, "eu").unwrap();
    assert_eq!(ds_id, system_dataset_id(&regions, "eu").unwrap());

    let admin = Admin::new();
    let metrics = AnalyticsMetrics::register(&admin, "eu-c1", "eu-dc1");
    let transport = Arc::new(MemoryTelemetryTransport::new());

    let (sink, handle) = TelemetrySink::start(
        TelemetryConfig {
            region: "eu".into(),
            service_name: "gateway".into(),
            max_batch_rows: 100,
            max_queue_batches: 4,
            flush_interval: Duration::from_secs(60),
        },
        ds_id.clone(),
        transport.clone(),
        metrics,
    );
    assert_eq!(sink.region(), "eu");
    assert_eq!(sink.service_name(), "gateway");
    assert_eq!(sink.dataset_id(), ds_id);

    let clone = sink.clone();
    assert!(sink.emit_event(event("e1", 0)));
    assert!(clone.emit_event(event("e2", 123_456)));
    assert!(sink.emit_log(log_row("", "hello")));
    assert!(sink.emit_log(log_row("custom-svc", "world")));
    assert!(sink.emit_span(span_row("", "handle")));
    assert!(sink.emit_metric(metric_row("", "requests")));

    handle.shutdown().await;

    let batches = transport.take_all();
    assert_eq!(batches.len(), 4);
    for (id, batch) in batches {
        assert_eq!(id, ds_id);
        match batch {
            RowBatch::Events(rows) => {
                assert_eq!(rows.len(), 2);
                assert!(rows[0].committed_at_ms > 0);
                assert_eq!(rows[1].committed_at_ms, 123_456);
            }
            RowBatch::Logs(rows) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0].service_name, "gateway");
                assert_eq!(rows[1].service_name, "custom-svc");
                assert!(rows[0].committed_at_ms > 0);
            }
            RowBatch::Spans(rows) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].service_name, "gateway");
                assert!(rows[0].committed_at_ms > 0);
            }
            RowBatch::Metrics(rows) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].service_name, "gateway");
                assert!(rows[0].committed_at_ms > 0);
            }
        }
    }
}

#[tokio::test]
async fn telemetry_sink_flushes_on_size_and_on_interval() {
    let admin = Admin::new();
    let metrics = AnalyticsMetrics::register(&admin, "us-c1", "us-dc1");
    let transport = Arc::new(MemoryTelemetryTransport::new());

    let (sink, handle) = TelemetrySink::start(
        TelemetryConfig {
            region: "us".into(),
            service_name: "compute".into(),
            max_batch_rows: 3,
            max_queue_batches: 8,
            flush_interval: Duration::from_millis(30),
        },
        "us_sys",
        transport.clone(),
        metrics,
    );

    // 3 events flush immediately on batch size.
    assert!(sink.emit_event(event("a", 1)));
    assert!(sink.emit_event(event("b", 2)));
    assert!(sink.emit_event(event("c", 3)));
    // 1 trailing log flushes on interval without shutdown.
    assert!(sink.emit_log(log_row("", "trailing")));

    let mut flushed = false;
    for _ in 0..40 {
        if transport.total_rows() == 4 {
            flushed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(flushed, "expected size and interval flushes to emit 4 rows");
    let batches = transport.batches();
    assert!(
        batches
            .iter()
            .any(|(_, b)| b.table() == TableKind::Events && b.len() == 3)
    );
    assert!(
        batches
            .iter()
            .any(|(_, b)| b.table() == TableKind::Logs && b.len() == 1)
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn telemetry_sink_drops_non_blocking_when_full_and_handles_transport_errors() {
    let admin = Admin::new();
    let metrics = AnalyticsMetrics::register(&admin, "eu-c1", "eu-dc1");
    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = tokio::sync::watch::channel(false);
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let blocking = Arc::new(BlockingTransport {
        entered: entered.clone(),
        release: release_rx,
        sent: sent.clone(),
    });

    // capacity = max_batch_rows(1) * max_queue_batches(2) = 2
    let (sink, handle) = TelemetrySink::start(
        TelemetryConfig {
            region: "eu".into(),
            service_name: "kv".into(),
            max_batch_rows: 1,
            max_queue_batches: 2,
            flush_interval: Duration::from_secs(60),
        },
        "eu_sys",
        blocking,
        metrics.clone(),
    );

    // First item enters BlockingTransport::send and pauses the batcher.
    assert!(sink.emit_event(event("inflight", 1)));
    entered.notified().await;

    // Fill the 2-slot queue; subsequent sends must drop immediately without blocking.
    let mut dropped = 0u64;
    for i in 0..10 {
        if !sink.emit_event(event(&format!("burst-{i}"), 2)) {
            dropped += 1;
        }
    }
    assert!(dropped >= 8, "expected at least 8 drops, got {dropped}");

    let rendered = admin.render();
    assert!(rendered.contains("analytics_telemetry_dropped_total"));
    assert!(rendered.contains("tier=\"events\""));
    assert!(rendered.contains("outcome=\"dropped\""));
    assert!(!rendered.contains("tenant="));
    assert!(!rendered.contains("dataset="));
    assert!(!rendered.contains("service="));

    release_tx.send(true).unwrap();
    handle.shutdown().await;
    assert_eq!(sent.lock().unwrap().len(), 3);

    // Verify send errors increment metric with outcome="send_error" without killing the batcher.
    let err_transport = Arc::new(MemoryTelemetryTransport::new());
    err_transport.set_failure(Some(Status::unavailable("ingest down")));
    let (sink2, handle2) = TelemetrySink::start(
        TelemetryConfig {
            region: "eu".into(),
            service_name: "cdn".into(),
            max_batch_rows: 1,
            max_queue_batches: 4,
            flush_interval: Duration::from_secs(60),
        },
        "eu_sys",
        err_transport.clone(),
        metrics,
    );
    assert!(sink2.emit_log(log_row("", "will-fail")));
    for _ in 0..40 {
        if admin.render().contains("outcome=\"send_error\"") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    err_transport.set_failure(None);
    assert!(sink2.emit_log(log_row("", "will-succeed")));
    handle2.shutdown().await;

    let rendered = admin.render();
    assert!(rendered.contains("tier=\"logs\""));
    assert!(rendered.contains("outcome=\"send_error\""));
    assert_eq!(err_transport.total_rows(), 1);
}

#[test]
fn ae_data_point_validation_and_event_row_mapping() {
    let dp = AeDataPoint {
        blobs: vec!["GET".into(), "/api/v1".into()],
        doubles: vec![200.0, 12.5],
        indexes: vec!["tenant-idx".into()],
        timestamp_ns: Some(1_767_000_000_123_000_000),
        sample_interval: Some(10.0),
    };
    let row = dp.into_event_row(1_767_000_000_200).unwrap();
    assert_eq!(row.event_name, "data_point");
    assert_eq!(row.timestamp_ns, 1_767_000_000_123_000_000);
    assert_eq!(row.committed_at_ms, 1_767_000_000_200);
    assert_eq!(row.index_key.as_deref(), Some("tenant-idx"));
    assert_eq!(row.value, Some(200.0));
    let attrs: serde_json::Value = serde_json::from_str(row.attributes_json.as_deref().unwrap())
        .expect("valid attributes JSON");
    assert_eq!(attrs["blobs"], serde_json::json!(["GET", "/api/v1"]));
    assert_eq!(attrs["doubles"], serde_json::json!([200.0, 12.5]));
    assert_eq!(attrs["_sample_interval"], serde_json::json!(10.0));

    // Defaults.
    let default_row = AeDataPoint::default().into_event_row(99).unwrap();
    assert!(default_row.timestamp_ns > 0);
    assert_eq!(default_row.index_key, None);
    assert_eq!(default_row.value, None);
    let attrs: serde_json::Value =
        serde_json::from_str(default_row.attributes_json.as_deref().unwrap()).unwrap();
    assert_eq!(attrs["_sample_interval"], serde_json::json!(1.0));

    // Exact limits accepted.
    let max_ok = AeDataPoint {
        blobs: vec!["a".repeat(AE_MAX_BLOB_BYTES / AE_MAX_BLOBS); AE_MAX_BLOBS],
        doubles: vec![1.0; AE_MAX_DOUBLES],
        indexes: vec!["x".repeat(AE_MAX_INDEX_BYTES)],
        timestamp_ns: Some(1),
        sample_interval: Some(1.0),
    };
    assert!(max_ok.into_event_row(1).is_ok());

    // Violations rejected.
    let invalid_cases = [
        AeDataPoint {
            blobs: vec!["x".into(); AE_MAX_BLOBS + 1],
            ..Default::default()
        },
        AeDataPoint {
            blobs: vec!["a".repeat(AE_MAX_BLOB_BYTES), "b".into()],
            ..Default::default()
        },
        AeDataPoint {
            doubles: vec![1.0; AE_MAX_DOUBLES + 1],
            ..Default::default()
        },
        AeDataPoint {
            doubles: vec![f64::NAN],
            ..Default::default()
        },
        AeDataPoint {
            doubles: vec![f64::INFINITY],
            ..Default::default()
        },
        AeDataPoint {
            doubles: vec![f64::NEG_INFINITY],
            ..Default::default()
        },
        AeDataPoint {
            indexes: vec!["a".into(), "b".into()],
            ..Default::default()
        },
        AeDataPoint {
            indexes: vec!["a".repeat(AE_MAX_INDEX_BYTES + 1)],
            ..Default::default()
        },
        AeDataPoint {
            sample_interval: Some(0.0),
            ..Default::default()
        },
        AeDataPoint {
            sample_interval: Some(-2.0),
            ..Default::default()
        },
        AeDataPoint {
            sample_interval: Some(f64::NAN),
            ..Default::default()
        },
        AeDataPoint {
            sample_interval: Some(f64::INFINITY),
            ..Default::default()
        },
    ];
    for case in invalid_cases {
        assert_eq!(
            case.into_event_row(1).unwrap_err().code(),
            Code::InvalidArgument
        );
    }
}

#[test]
fn rewrite_ae_sql_rewrites_supported_syntax_and_preserves_literals() {
    let sql = "SELECT blob1, blob20, double1, double20, index1, _sample_interval, \
        toStartOfInterval(coalesce(timestamp, NOW()), INTERVAL '5' MINUTE) AS bucket, \
        intDiv(intDiv(double1, double2), 2) AS q, \
        formatDateTime(timestamp, '%Y-%m-%d') AS day, \
        'blob1 DROP; PRAGMA' AS lit \
        FROM my_dataset WHERE blob1 = 'double1'";
    let out = rewrite_ae_sql(sql, "my_dataset").unwrap();
    assert!(out.contains("COALESCE(json_extract_string(attributes, '$.blobs[0]'), '')"));
    assert!(out.contains("COALESCE(json_extract_string(attributes, '$.blobs[19]'), '')"));
    assert!(
        out.contains("COALESCE(CAST(json_extract(attributes, '$.doubles[0]') AS DOUBLE), 0.0)")
    );
    assert!(
        out.contains("COALESCE(CAST(json_extract(attributes, '$.doubles[19]') AS DOUBLE), 0.0)")
    );
    assert!(out.contains("COALESCE(index_key, '')"));
    assert!(
        out.contains(
            "COALESCE(CAST(json_extract(attributes, '$._sample_interval') AS DOUBLE), 1.0)"
        )
    );
    assert!(out.contains("time_bucket(INTERVAL '5' MINUTE, coalesce(timestamp, now()))"));
    assert!(out.contains(
        "CAST(FLOOR((CAST(FLOOR((COALESCE(CAST(json_extract(attributes, '$.doubles[0]') AS DOUBLE), 0.0)) / (COALESCE(CAST(json_extract(attributes, '$.doubles[1]') AS DOUBLE), 0.0))) AS BIGINT)) / (2)) AS BIGINT)"
    ));
    assert!(out.contains("strftime(timestamp, '%Y-%m-%d')"));
    assert!(out.contains("'blob1 DROP; PRAGMA'"));
    assert!(out.contains("= 'double1'"));
    assert!(out.contains("FROM events WHERE"));

    // Quoted/backticked dataset names and case-insensitive FROM.
    assert_eq!(
        rewrite_ae_sql("select blob2 from \"my_dataset\"", "my_dataset").unwrap(),
        "select COALESCE(json_extract_string(attributes, '$.blobs[1]'), '') from events"
    );
    assert_eq!(
        rewrite_ae_sql("SELECT index1 From `my_dataset` AS d", "my_dataset").unwrap(),
        "SELECT COALESCE(index_key, '') From events AS d"
    );

    // Must not rewrite prefix collisions, out-of-range blob/double names, or leading zeros.
    let unchanged = rewrite_ae_sql(
        "SELECT blob0, blob21, blob01, double0, double21 FROM my_dataset_2",
        "my_dataset",
    )
    .unwrap();
    assert_eq!(
        unchanged,
        "SELECT blob0, blob21, blob01, double0, double21 FROM my_dataset_2"
    );

    // WITH CTE allowed.
    let cte = rewrite_ae_sql(
        "WITH c AS (SELECT blob1 FROM my_dataset) SELECT * FROM c",
        "my_dataset",
    )
    .unwrap();
    assert!(cte.contains("FROM events"));
    assert!(cte.ends_with("FROM c"));
}

#[test]
fn rewrite_ae_sql_rejects_dangerous_and_malformed_queries() {
    let rejected = [
        "",
        "   -- just a comment",
        "SELECT 1; SELECT 2",
        "SELECT 1;",
        "/* leading */ DROP TABLE events",
        "UPDATE events SET x = 1",
        "SELECT 'unterminated",
        "SELECT \"unterminated",
        "SELECT `unterminated",
        "SELECT /* unterminated comment",
        "SELECT intDiv(1, 2",
        &format!("SELECT {}", "a".repeat(AE_MAX_SQL_BYTES)),
    ];
    for query in rejected {
        assert_eq!(
            rewrite_ae_sql(query, "ds").unwrap_err().code(),
            Code::InvalidArgument,
            "expected rejection for {query}"
        );
    }

    for kw in [
        "PRAGMA",
        "COPY",
        "ATTACH",
        "DETACH",
        "INSTALL",
        "LOAD",
        "SET",
        "RESET",
        "CALL",
        "CREATE",
        "ALTER",
        "DROP",
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "TRUNCATE",
        "EXPORT",
        "IMPORT",
        "CHECKPOINT",
        "VACUUM",
        "READ_CSV",
        "READ_PARQUET",
        "READ_JSON",
        "READ_TEXT",
        "READ_BLOB",
        "GLOB",
        "PARQUET_SCAN",
        "PARQUET_METADATA",
        "DUCKDB_SETTINGS",
        "DUCKDB_SECRETS",
        "CURRENT_SETTING",
        "GETENV",
    ] {
        let q = format!("SELECT * FROM ds WHERE {kw}(1)");
        assert_eq!(
            rewrite_ae_sql(&q, "ds").unwrap_err().code(),
            Code::InvalidArgument,
            "expected rejection for forbidden keyword {kw}"
        );
    }
}

#[test]
fn otlp_parsers_decode_logs_traces_metrics_and_enforce_limits() {
    // Logs (with missing service.name defaulting to unknown_service).
    let logs_json = br#"{
      "resourceLogs": [{
        "resource": { "attributes": [{ "key": "env", "value": { "stringValue": "prod" } }] },
        "scopeLogs": [{
          "scope": { "attributes": [{ "key": "lib", "value": { "stringValue": "sdk" } }] },
          "logRecords": [{
            "timeUnixNano": "1767000000000000123",
            "severityNumber": 17,
            "severityText": "ERROR",
            "traceId": "abc",
            "spanId": "def",
            "body": { "stringValue": "boom" },
            "attributes": [{ "key": "code", "value": { "intValue": "500" } }]
          }]
        }]
      }]
    }"#;
    let RowBatch::Logs(logs) = parse_otlp_logs(logs_json, 42).unwrap() else {
        panic!("expected logs batch");
    };
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].service_name, DEFAULT_SERVICE_NAME);
    assert_eq!(logs[0].timestamp_ns, 1_767_000_000_000_000_123);
    assert_eq!(logs[0].committed_at_ms, 42);
    assert_eq!(logs[0].body, "boom");
    assert_eq!(logs[0].severity_number, 17);
    let attrs: serde_json::Value =
        serde_json::from_str(logs[0].attributes_json.as_deref().unwrap()).unwrap();
    assert_eq!(attrs["env"], "prod");
    assert_eq!(attrs["lib"], "sdk");
    assert_eq!(attrs["code"], 500);

    // Traces (with service.name and string enums).
    let traces_json = br#"{
      "resourceSpans": [{
        "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "edge" } }] },
        "scopeSpans": [{
          "spans": [{
            "traceId": "t1",
            "spanId": "s2",
            "parentSpanId": "s1",
            "name": "GET /",
            "kind": "SPAN_KIND_SERVER",
            "startTimeUnixNano": 1000,
            "endTimeUnixNano": "3500",
            "status": { "code": "STATUS_CODE_ERROR", "message": "timeout" },
            "attributes": [{ "key": "retry", "value": { "boolValue": true } }]
          }]
        }]
      }]
    }"#;
    let RowBatch::Spans(spans) = parse_otlp_traces(traces_json, 77).unwrap() else {
        panic!("expected spans batch");
    };
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].service_name, "edge");
    assert_eq!(spans[0].duration_ns, 2500);
    assert_eq!(spans[0].kind, 2);
    assert_eq!(spans[0].status_code, 2);
    assert_eq!(spans[0].status_message.as_deref(), Some("timeout"));

    // Metrics (gauge asDouble + sum asInt).
    let metrics_json = br#"{
      "resourceMetrics": [{
        "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "worker" } }] },
        "scopeMetrics": [{
          "metrics": [
            {
              "name": "cpu_usage",
              "unit": "%",
              "gauge": { "dataPoints": [{ "timeUnixNano": "100", "asDouble": 42.5 }] }
            },
            {
              "name": "requests",
              "sum": { "dataPoints": [{ "timeUnixNano": 200, "asInt": "99" }] }
            }
          ]
        }]
      }]
    }"#;
    let RowBatch::Metrics(metrics) = parse_otlp_metrics(metrics_json, 88).unwrap() else {
        panic!("expected metrics batch");
    };
    assert_eq!(metrics.len(), 2);
    assert_eq!(metrics[0].metric_name, "cpu_usage");
    assert_eq!(metrics[0].metric_type, 1);
    assert_eq!(metrics[0].value_f64, Some(42.5));
    assert_eq!(metrics[0].value_i64, None);
    assert_eq!(metrics[1].metric_name, "requests");
    assert_eq!(metrics[1].metric_type, 2);
    assert_eq!(metrics[1].value_f64, None);
    assert_eq!(metrics[1].value_i64, Some(99));

    // Invalid JSON, empty batch, body cap, and row cap.
    assert!(parse_otlp_logs(b"{not json", 1).is_err());
    assert!(parse_otlp_logs(br#"{"resourceLogs":[]}"#, 1).is_err());
    assert!(parse_otlp_traces(br#"{"resourceSpans":[]}"#, 1).is_err());
    assert!(parse_otlp_metrics(br#"{"resourceMetrics":[]}"#, 1).is_err());

    let oversized = vec![b' '; OTLP_MAX_BODY_BYTES + 1];
    assert!(parse_otlp_logs(&oversized, 1).is_err());

    let mut items = Vec::with_capacity(OTLP_MAX_ROWS + 1);
    for i in 0..=OTLP_MAX_ROWS {
        items.push(format!(
            r#"{{"timeUnixNano":"{i}","body":{{"stringValue":"x"}}}}"#
        ));
    }
    let too_many = format!(
        r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{}]}}]}}]}}"#,
        items.join(",")
    );
    assert_eq!(
        parse_otlp_logs(too_many.as_bytes(), 1).unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn purge_dataset_request_month_round_trip() {
    let monthly = PurgeDatasetRequest {
        revision: 42,
        month: Some("2025-12".into()),
    };
    let decoded = PurgeDatasetRequest::decode(monthly.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded.revision, 42);
    assert_eq!(decoded.month.as_deref(), Some("2025-12"));

    let single = PurgeDatasetRequest {
        revision: 7,
        month: None,
    };
    let decoded = PurgeDatasetRequest::decode(single.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded.revision, 7);
    assert_eq!(decoded.month, None);
}

#[cfg(not(madsim))]
mod revision_checks {
    use std::collections::BTreeMap;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::cdn::{self, Bulks, Changes};
    use bedrock_lib::client::Client;
    use bedrock_lib::crypto::analytics::{
        AnalyticsKeyManager, AnalyticsKeyResolver, DatasetKeyProvisionRequest,
    };
    use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
    use bedrock_lib::crypto::providers::RegionKeyProviders;
    use bedrock_lib::crypto::records::{
        KeyVersionEntry, RecordState, TenantKeyRecord, tenant_key_path,
    };
    use bedrock_lib::crypto::sim::SimKeyProvider;
    use bedrock_lib::crypto::{CryptoError, KekRef};
    use bedrock_lib::datasets::capabilities::QUICKSILVER;
    use bedrock_lib::replication::pb;
    use bedrock_lib::transport::Peers;
    use prost::Message;
    use tokio_stream::Stream;
    use tonic::{Request, Response, Status, Streaming};

    #[derive(Default)]
    struct Store {
        revision: u64,
        entries: BTreeMap<Vec<u8>, Vec<u8>>,
        seen_min_revs: Vec<(Vec<u8>, u64)>,
    }

    struct Holder {
        store: Arc<Mutex<Store>>,
    }

    #[tonic::async_trait]
    impl pb::reads_server::Reads for Holder {
        async fn get(
            &self,
            request: Request<pb::GetRequest>,
        ) -> Result<Response<pb::GetReply>, Status> {
            let req = request.into_inner();
            let mut store = self.store.lock().unwrap();
            store
                .seen_min_revs
                .push((req.key.clone(), req.min_revision));
            if store.revision < req.min_revision {
                return Err(Status::aborted("behind"));
            }
            Ok(Response::new(pb::GetReply {
                revision: store.revision,
                value: store.entries.get(&req.key).cloned(),
            }))
        }

        async fn list(
            &self,
            _: Request<pb::ListRequest>,
        ) -> Result<Response<pb::ListReply>, Status> {
            Err(Status::unimplemented("unused"))
        }
    }

    type Frames = Pin<Box<dyn Stream<Item = Result<pb::RelayFrame, Status>> + Send>>;

    struct Relay {
        table: pb::RoutesReply,
    }

    #[tonic::async_trait]
    impl pb::relay_server::Relay for Relay {
        type SessionStream = Frames;

        async fn session(
            &self,
            _: Request<Streaming<pb::RelayRequest>>,
        ) -> Result<Response<Frames>, Status> {
            Err(Status::unimplemented("routes only"))
        }

        async fn routes(
            &self,
            _: Request<pb::RoutesRequest>,
        ) -> Result<Response<pb::RoutesReply>, Status> {
            Ok(Response::new(self.table.clone()))
        }

        async fn cells(
            &self,
            _: Request<pb::CellsRequest>,
        ) -> Result<Response<pb::CellsReply>, Status> {
            Err(Status::unimplemented("routes only"))
        }
    }

    #[derive(Clone)]
    struct MemBulks {
        store: Arc<Mutex<Store>>,
    }

    #[async_trait]
    impl Bulks for MemBulks {
        async fn commit(
            &self,
            _dataset: &str,
            _namespace: &str,
            changes: Changes,
            expected: Option<u64>,
        ) -> Result<u64, cdn::Error> {
            let mut store = self.store.lock().unwrap();
            if let Some(exp) = expected
                && store.revision != exp
            {
                return Err(cdn::Error::Conflict(store.revision));
            }
            store.revision += 1;
            for (k, v) in changes {
                match v {
                    Some(val) => {
                        store.entries.insert(k, val);
                    }
                    None => {
                        store.entries.remove(&k);
                    }
                }
            }
            Ok(store.revision)
        }

        async fn head(&self, _dataset: &str, _namespace: &str) -> Result<Option<u64>, cdn::Error> {
            Ok(Some(self.store.lock().unwrap().revision))
        }
    }

    async fn serve(router: tonic::transport::server::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(
            router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        address
    }

    #[tokio::test]
    async fn ensure_tenant_not_revoked_threads_min_revision() {
        let store = Arc::new(Mutex::new(Store {
            revision: 5,
            ..Default::default()
        }));
        let holder_addr = serve(tonic::transport::Server::builder().add_service(
            pb::reads_server::ReadsServer::new(Holder {
                store: store.clone(),
            }),
        ))
        .await;
        let range = pb::Range {
            owners: vec![pb::range::Owner {
                generation: 0,
                node_id: "qs-1".into(),
                state: pb::range::owner::State::Ready as i32,
            }],
        };
        let member = pb::Member {
            node_id: "qs-1".into(),
            service: QUICKSILVER.into(),
            cell: "c1".into(),
            address: holder_addr,
            datasets: vec![QUICKSILVER.into()],
            ..Default::default()
        };
        let table = pb::RoutesReply {
            current: true,
            revision: 1,
            entries: vec![
                pb::StateEntry {
                    key: format!("range/{QUICKSILVER}/{:016x}", 0u64).into_bytes(),
                    value: range.encode_to_vec(),
                },
                pb::StateEntry {
                    key: b"qs-1".to_vec(),
                    value: member.encode_to_vec(),
                },
            ],
            cell: "c1".into(),
        };
        let relay_addr = serve(
            tonic::transport::Server::builder()
                .add_service(pb::relay_server::RelayServer::new(Relay { table })),
        )
        .await;

        let admin = Admin::new();
        let client = Arc::new(Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![relay_addr],
            String::new(),
        ));
        let bulks = MemBulks {
            store: store.clone(),
        };
        let manager = AnalyticsKeyManager::new(client.clone(), bulks);
        let eu_kek = KekRef::new("sim://eu/kek-1").unwrap();
        let eu_kek2 = KekRef::new("sim://eu/kek-2").unwrap();
        let providers = Arc::new(
            RegionKeyProviders::new().with_region("eu", Arc::new(SimKeyProvider::new("sim-eu"))),
        );
        let keks = BTreeMap::from([("eu".into(), eu_kek.clone())]);

        // provision checks tenant revocation at head revision 5, then commits revision 6.
        manager
            .provision(
                &providers,
                DatasetKeyProvisionRequest {
                    tenant_id: "t1",
                    dataset_id: "eu-ds1",
                    home_region: "eu",
                    jurisdiction_pinned: true,
                    region_keks: &keks,
                },
            )
            .await
            .unwrap();
        let tenant_key = tenant_key_path("t1", "eu").unwrap().into_bytes();
        assert_eq!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .find(|(k, _)| k == &tenant_key)
                .map(|(_, r)| *r),
            Some(5)
        );

        // rotate_dek checks tenant revocation at dataset revision 6, then commits revision 7.
        store.lock().unwrap().seen_min_revs.clear();
        manager
            .rotate_dek("eu-ds1", &keks, &providers)
            .await
            .unwrap();
        assert_eq!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .find(|(k, _)| k == &tenant_key)
                .map(|(_, r)| *r),
            Some(6)
        );

        // rewrap_kek checks tenant revocation at dataset revision 7, then commits revision 8.
        store.lock().unwrap().seen_min_revs.clear();
        manager
            .rewrap_kek("eu-ds1", "eu", &eu_kek2, &providers)
            .await
            .unwrap();
        assert_eq!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .find(|(k, _)| k == &tenant_key)
                .map(|(_, r)| *r),
            Some(7)
        );

        // resolve checks tenant revocation at >= min_revision (8) and detects revocation.
        {
            let mut s = store.lock().unwrap();
            s.seen_min_revs.clear();
            let revoked = TenantKeyRecord {
                tenant_id: "t1".into(),
                region: "eu".into(),
                active_version: 1,
                state: RecordState::Revoked as i32,
                versions: vec![KeyVersionEntry {
                    key_version: 1,
                    kek_ref: eu_kek.as_str().into(),
                    wrapped_dek: vec![],
                    created_at_ms: 1,
                }],
                updated_at_ms: 2,
            };
            s.entries
                .insert(tenant_key.clone(), revoked.encode_to_vec());
        }
        let resolver = AnalyticsKeyResolver::new(
            client,
            Arc::new(DekCache::new(DekCacheConfig::default())),
            providers,
            "eu",
        );
        assert!(matches!(
            resolver.resolve("eu-ds1", None, 8).await,
            Err(CryptoError::Revoked { .. })
        ));
        assert_eq!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .find(|(k, _)| k == &tenant_key)
                .map(|(_, r)| *r),
            Some(8)
        );
    }
}
