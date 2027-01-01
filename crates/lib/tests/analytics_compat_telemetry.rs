//! Contract tests for A-06 `_system` telemetry sink, AE/OTLP compat layer, and deferred lib follow-ups (#232 / A-06).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::{Dc, Regions, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::analytics::compat::{
    AE_MAX_BLOB_BYTES, AE_MAX_BLOBS, AE_MAX_DOUBLES, AE_MAX_INDEX_BYTES, AE_MAX_SQL_BYTES,
    AE_MAX_SQL_DEPTH, AeDataPoint, DEFAULT_SERVICE_NAME, OTLP_MAX_ATTR_BYTES_PER_ROW,
    OTLP_MAX_BODY_BYTES, OTLP_MAX_OUTPUT_BYTES, OTLP_MAX_ROWS, parse_otlp_logs, parse_otlp_metrics,
    parse_otlp_traces, rewrite_ae_sql,
};
use bedrock_lib::analytics::dataset::system_dataset_id;
use bedrock_lib::analytics::telemetry::{
    DEFAULT_MAX_MESSAGE_BYTES, MAX_QUEUE_CAPACITY, MemoryTelemetryTransport, TelemetryConfig,
    TelemetrySink, TelemetryTransport, system_dataset_id_for_region,
};
use bedrock_lib::analytics::{
    AnalyticsMetrics, EventRow, LogRow, MetricRow, RowBatch, SpanRow, TableKind, pb as analytics_pb,
};
use prost::Message as _;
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

struct NotifyingTransport {
    sent: Arc<std::sync::Mutex<Vec<(String, RowBatch)>>>,
    rows: Arc<AtomicUsize>,
    target_rows: usize,
    reached: Arc<Notify>,
    fail_once: Arc<std::sync::atomic::AtomicBool>,
    failed_notify: Arc<Notify>,
}

#[async_trait]
impl TelemetryTransport for NotifyingTransport {
    async fn send(&self, dataset_id: &str, batch: RowBatch) -> Result<(), Status> {
        if self.fail_once.swap(false, Ordering::SeqCst) {
            self.failed_notify.notify_waiters();
            return Err(Status::unavailable("ingest down"));
        }
        let n = batch.len();
        self.sent
            .lock()
            .unwrap()
            .push((dataset_id.to_owned(), batch));
        let total = self.rows.fetch_add(n, Ordering::SeqCst) + n;
        if total >= self.target_rows {
            self.reached.notify_waiters();
        }
        Ok(())
    }
}

struct HangingTransport {
    entered: Arc<Notify>,
}

#[async_trait]
impl TelemetryTransport for HangingTransport {
    async fn send(&self, _dataset_id: &str, _batch: RowBatch) -> Result<(), Status> {
        self.entered.notify_waiters();
        std::future::pending::<()>().await;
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
            ..Default::default()
        },
        ds_id.clone(),
        transport.clone(),
        metrics.clone(),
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

    // Empty service_name defaults to DEFAULT_SERVICE_NAME and oversized queue config is capped cleanly.
    let (default_sink, default_handle) = TelemetrySink::start(
        TelemetryConfig {
            region: "eu".into(),
            service_name: String::new(),
            max_batch_rows: usize::MAX,
            max_queue_batches: usize::MAX,
            flush_interval: Duration::from_secs(60),
            ..Default::default()
        },
        ds_id,
        transport,
        metrics,
    );
    assert_eq!(default_sink.service_name(), DEFAULT_SERVICE_NAME);
    const { assert!(MAX_QUEUE_CAPACITY <= 65_536) };
    default_handle.shutdown().await;
}

#[tokio::test]
async fn telemetry_sink_flushes_on_size_and_on_interval() {
    let admin = Admin::new();
    let metrics = AnalyticsMetrics::register(&admin, "us-c1", "us-dc1");
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let reached = Arc::new(Notify::new());
    let transport = Arc::new(NotifyingTransport {
        sent: sent.clone(),
        rows: Arc::new(AtomicUsize::new(0)),
        target_rows: 4,
        reached: reached.clone(),
        fail_once: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        failed_notify: Arc::new(Notify::new()),
    });

    let (sink, handle) = TelemetrySink::start(
        TelemetryConfig {
            region: "us".into(),
            service_name: "compute".into(),
            max_batch_rows: 3,
            max_queue_batches: 8,
            flush_interval: Duration::from_millis(30),
            ..Default::default()
        },
        "us_sys",
        transport,
        metrics,
    );

    let notified = reached.notified();
    assert!(sink.emit_event(event("a", 1)));
    assert!(sink.emit_event(event("b", 2)));
    assert!(sink.emit_event(event("c", 3)));
    assert!(sink.emit_log(log_row("", "trailing")));

    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("expected size and interval flushes to emit 4 rows");

    let batches = sent.lock().unwrap().clone();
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
async fn telemetry_sink_drops_non_blocking_handles_errors_and_times_out_hung_send() {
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
            ..Default::default()
        },
        "eu_sys",
        blocking,
        metrics.clone(),
    );

    let entered_wait = entered.notified();
    assert!(sink.emit_event(event("inflight", 1)));
    entered_wait.await;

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

    // Deterministic send_error handling without polling loops.
    let err_sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let failed_notify = Arc::new(Notify::new());
    let err_transport = Arc::new(NotifyingTransport {
        sent: err_sent.clone(),
        rows: Arc::new(AtomicUsize::new(0)),
        target_rows: 1,
        reached: Arc::new(Notify::new()),
        fail_once: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        failed_notify: failed_notify.clone(),
    });
    let (sink2, handle2) = TelemetrySink::start(
        TelemetryConfig {
            region: "eu".into(),
            service_name: "cdn".into(),
            max_batch_rows: 1,
            max_queue_batches: 4,
            flush_interval: Duration::from_secs(60),
            ..Default::default()
        },
        "eu_sys",
        err_transport,
        metrics.clone(),
    );
    let failed_wait = failed_notify.notified();
    assert!(sink2.emit_log(log_row("", "will-fail")));
    tokio::time::timeout(Duration::from_secs(2), failed_wait)
        .await
        .expect("expected transport error");
    assert!(sink2.emit_log(log_row("", "will-succeed")));
    handle2.shutdown().await;

    let rendered = admin.render();
    assert!(rendered.contains("tier=\"logs\""));
    assert!(rendered.contains("outcome=\"send_error\""));
    assert_eq!(err_sent.lock().unwrap().len(), 1);

    // Hung transport send is bounded by send_timeout so shutdown returns promptly.
    let hang_entered = Arc::new(Notify::new());
    let (sink3, handle3) = TelemetrySink::start(
        TelemetryConfig {
            region: "eu".into(),
            service_name: "volume".into(),
            max_batch_rows: 1,
            max_queue_batches: 2,
            flush_interval: Duration::from_secs(60),
            send_timeout: Duration::from_millis(50),
        },
        "eu_sys",
        Arc::new(HangingTransport {
            entered: hang_entered.clone(),
        }),
        metrics,
    );
    let hang_wait = hang_entered.notified();
    assert!(sink3.emit_span(span_row("", "hang")));
    hang_wait.await;
    tokio::time::timeout(Duration::from_secs(2), handle3.shutdown())
        .await
        .expect("shutdown must not hang forever on stuck transport");
    let rendered = admin.render();
    assert!(rendered.contains("tier=\"spans\""));
    assert!(rendered.contains("outcome=\"send_error\""));
}

#[tokio::test]
async fn telemetry_sink_splits_oversized_batches_and_drops_single_oversized_row() {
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
            ..Default::default()
        },
        "eu_sys",
        transport.clone(),
        metrics.clone(),
    );

    // 6 rows x 1 MiB = 6 MiB > 4 MiB gRPC limit -> split into multiple valid sub-batches.
    let chunk = "x".repeat(1024 * 1024);
    for i in 0..6 {
        assert!(sink.emit_log(log_row("", &format!("{i}-{chunk}"))));
    }
    handle.shutdown().await;

    let batches = transport.take_all();
    assert!(
        batches.len() >= 2,
        "expected oversized batch to split, got {}",
        batches.len()
    );
    let mut seen_prefixes = Vec::new();
    for (ds_id, batch) in batches {
        let encoded = analytics_pb::IngestRequest {
            dataset_id: ds_id,
            table: batch.table().to_proto() as i32,
            rows: Some(batch.to_proto()),
            min_revision: 0,
        }
        .encoded_len();
        assert!(
            encoded + 5 <= DEFAULT_MAX_MESSAGE_BYTES,
            "encoded batch ({encoded} bytes + 5 frame) exceeds {DEFAULT_MAX_MESSAGE_BYTES}"
        );
        let RowBatch::Logs(rows) = batch else {
            panic!("expected logs batch");
        };
        for row in rows {
            seen_prefixes.push(row.body[..2].to_owned());
        }
    }
    assert_eq!(seen_prefixes, vec!["0-", "1-", "2-", "3-", "4-", "5-"]);

    // Single row exceeding DEFAULT_MAX_MESSAGE_BYTES is dropped alone without losing neighbors.
    let (sink2, handle2) = TelemetrySink::start(
        TelemetryConfig {
            region: "eu".into(),
            service_name: "gateway".into(),
            max_batch_rows: 100,
            max_queue_batches: 4,
            flush_interval: Duration::from_secs(60),
            ..Default::default()
        },
        "eu_sys",
        transport.clone(),
        metrics,
    );
    assert!(sink2.emit_log(log_row("", "before")));
    assert!(sink2.emit_log(log_row("", &"z".repeat(DEFAULT_MAX_MESSAGE_BYTES + 1024))));
    assert!(sink2.emit_log(log_row("", "after")));
    handle2.shutdown().await;

    let delivered: Vec<String> = transport
        .take_all()
        .into_iter()
        .flat_map(|(_, b)| match b {
            RowBatch::Logs(rows) => rows.into_iter().map(|r| r.body).collect::<Vec<_>>(),
            _ => panic!("expected logs batch"),
        })
        .collect();
    assert_eq!(delivered, vec!["before", "after"]);

    let rendered = admin.render();
    assert!(
        rendered.lines().any(|line| {
            line.starts_with("bedrock_analytics_telemetry_dropped_total{")
                && line.contains("tier=\"logs\"")
                && line.contains("outcome=\"oversized\"")
                && line.ends_with("} 1")
        }),
        "expected exact oversized drop count of 1 in metrics:\n{rendered}"
    );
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

    let default_row = AeDataPoint::default().into_event_row(99).unwrap();
    assert!(default_row.timestamp_ns > 0);
    assert_eq!(default_row.index_key, None);
    assert_eq!(default_row.value, None);
    let attrs: serde_json::Value =
        serde_json::from_str(default_row.attributes_json.as_deref().unwrap()).unwrap();
    assert_eq!(attrs["_sample_interval"], serde_json::json!(1.0));

    let max_ok = AeDataPoint {
        blobs: vec!["a".repeat(AE_MAX_BLOB_BYTES / AE_MAX_BLOBS); AE_MAX_BLOBS],
        doubles: vec![1.0; AE_MAX_DOUBLES],
        indexes: vec!["x".repeat(AE_MAX_INDEX_BYTES)],
        timestamp_ns: Some(1),
        sample_interval: Some(1.0),
    };
    assert!(max_ok.into_event_row(1).is_ok());

    // Multi-byte UTF-8 counts bytes, not chars (4 bytes per emoji).
    let utf8_blob_ok = AeDataPoint {
        blobs: vec!["🦀".repeat(AE_MAX_BLOB_BYTES / 4)],
        ..Default::default()
    };
    assert!(utf8_blob_ok.into_event_row(1).is_ok());
    let utf8_blob_bad = AeDataPoint {
        blobs: vec!["🦀".repeat(AE_MAX_BLOB_BYTES / 4 + 1)],
        ..Default::default()
    };
    assert_eq!(
        utf8_blob_bad.into_event_row(1).unwrap_err().code(),
        Code::InvalidArgument
    );
    let utf8_idx_bad = AeDataPoint {
        indexes: vec!["🦀".repeat(AE_MAX_INDEX_BYTES / 4 + 1)],
        ..Default::default()
    };
    assert_eq!(
        utf8_idx_bad.into_event_row(1).unwrap_err().code(),
        Code::InvalidArgument
    );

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
            timestamp_ns: Some(-1),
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
fn rewrite_ae_sql_rewrites_supported_syntax_and_preserves_context() {
    let sql = "SELECT blob1, blob20, double1, double20, index1, _sample_interval, \
        toStartOfInterval(coalesce(timestamp, NOW()), INTERVAL '5' MINUTE) AS bucket, \
        intDiv(intDiv(-7, 2), 2) AS q, \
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
    assert!(out.contains("CAST(TRUNC((CAST(TRUNC((-7) / (2)) AS BIGINT)) / (2)) AS BIGINT)"));
    assert!(!out.contains("FLOOR("));
    assert!(out.contains("strftime(timestamp, '%Y-%m-%d')"));
    assert!(out.contains("'blob1 DROP; PRAGMA'"));
    assert!(out.contains("= 'double1'"));
    assert!(out.contains("FROM events WHERE"));

    // Quoted/backticked dataset names, backticked column translation, JOIN, comma FROM.
    assert_eq!(
        rewrite_ae_sql("select blob2 from \"my_dataset\"", "my_dataset").unwrap(),
        "select COALESCE(json_extract_string(attributes, '$.blobs[1]'), '') from events"
    );
    assert_eq!(
        rewrite_ae_sql("SELECT `col` From `my_dataset` AS d", "my_dataset").unwrap(),
        "SELECT \"col\" From events AS d"
    );
    assert_eq!(
        rewrite_ae_sql(
            "SELECT d.blob1, 1 AS blob1, d.now() FROM other_tbl JOIN my_dataset d ON 1=1",
            "my_dataset"
        )
        .unwrap(),
        "SELECT d.blob1, 1 AS blob1, d.now() FROM other_tbl JOIN events d ON 1=1"
    );
    assert_eq!(
        rewrite_ae_sql("SELECT 1 FROM other_tbl, my_dataset", "my_dataset").unwrap(),
        "SELECT 1 FROM other_tbl, events"
    );

    // Prefix collisions, out-of-range blob/double names, leading zeros unchanged.
    assert_eq!(
        rewrite_ae_sql(
            "SELECT blob0, blob21, blob01, double0, double21 FROM my_dataset_2",
            "my_dataset",
        )
        .unwrap(),
        "SELECT blob0, blob21, blob01, double0, double21 FROM my_dataset_2"
    );

    // CTE shadowing prevents rewriting matching CTE name to events.
    let shadowed = rewrite_ae_sql("WITH ds AS (SELECT 1 AS a) SELECT * FROM ds", "ds").unwrap();
    assert_eq!(shadowed, "WITH ds AS (SELECT 1 AS a) SELECT * FROM ds");

    let non_shadowed = rewrite_ae_sql(
        "WITH c AS (SELECT blob1 FROM my_dataset) SELECT * FROM c",
        "my_dataset",
    )
    .unwrap();
    assert!(non_shadowed.contains("FROM events"));
    assert!(non_shadowed.ends_with("FROM c"));

    // Qualified column names matching SQL keywords (e.g. `d.table`) must not trigger FROM/JOIN/TABLE state.
    assert_eq!(
        rewrite_ae_sql("SELECT d.table FROM ds d", "ds").unwrap(),
        "SELECT d.table FROM events d"
    );

    // Expression FROM (IS [NOT] DISTINCT FROM and expression-FROM functions) must not enter table-clause state.
    let distinct_out = rewrite_ae_sql("SELECT blob1 IS DISTINCT FROM 'x' FROM ds", "ds").unwrap();
    assert!(distinct_out.contains("COALESCE(json_extract_string(attributes, '$.blobs[0]'), '')"));
    assert!(distinct_out.ends_with("FROM events"));

    let not_distinct_out =
        rewrite_ae_sql("SELECT blob1 IS NOT DISTINCT FROM blob2 FROM ds", "ds").unwrap();
    assert!(
        not_distinct_out.contains("COALESCE(json_extract_string(attributes, '$.blobs[0]'), '')")
    );
    assert!(
        not_distinct_out.contains("COALESCE(json_extract_string(attributes, '$.blobs[1]'), '')")
    );
    assert!(not_distinct_out.ends_with("FROM events"));

    let trim_out = rewrite_ae_sql("SELECT trim('x' FROM blob1) FROM ds", "ds").unwrap();
    assert!(
        trim_out
            .contains("trim('x' FROM COALESCE(json_extract_string(attributes, '$.blobs[0]'), ''))")
    );
    assert!(trim_out.ends_with("FROM events"));

    let substr_out = rewrite_ae_sql("SELECT substring(blob1 FROM 1 FOR 3) FROM ds", "ds").unwrap();
    assert!(substr_out.contains("COALESCE(json_extract_string(attributes, '$.blobs[0]'), '')"));
    assert!(substr_out.ends_with("FROM events"));

    let extract_out = rewrite_ae_sql("SELECT extract(epoch FROM timestamp) FROM ds", "ds").unwrap();
    assert_eq!(
        extract_out,
        "SELECT extract(epoch FROM timestamp) FROM events"
    );

    // GROUP BY comma list after FROM still expands all columns.
    let group_out =
        rewrite_ae_sql("SELECT blob1, blob2 FROM ds GROUP BY blob1, blob2", "ds").unwrap();
    assert_eq!(
        group_out
            .matches("COALESCE(json_extract_string(attributes, '$.blobs[1]'), '')")
            .count(),
        2
    );

    // Line-comment newline terminators are preserved when trimming rewritten function arguments.
    let intdiv_comment =
        rewrite_ae_sql("SELECT intDiv(double1 -- note\n, 2) FROM ds", "ds").unwrap();
    assert!(intdiv_comment.contains("$.doubles[0]"));
    assert!(intdiv_comment.contains("-- note\n) / (2)"));
    assert!(intdiv_comment.ends_with("FROM events"));

    let interval_comment = rewrite_ae_sql(
        "SELECT toStartOfInterval(timestamp -- ts\n, INTERVAL '5' MINUTE -- iv\n) FROM ds",
        "ds",
    )
    .unwrap();
    assert!(
        interval_comment.contains("time_bucket(INTERVAL '5' MINUTE -- iv\n, timestamp -- ts\n)")
    );

    let fmt_comment = rewrite_ae_sql(
        "SELECT formatDateTime(timestamp -- ts\n, '%Y-%m-%d' -- fmt\n) FROM ds",
        "ds",
    )
    .unwrap();
    assert!(fmt_comment.contains("strftime(timestamp -- ts\n, '%Y-%m-%d' -- fmt\n)"));

    // ClickHouse formatDateTime specifiers are translated to DuckDB strftime equivalents.
    let fmt_translated = rewrite_ae_sql(
        "SELECT formatDateTime(timestamp, '%M %d, %Y %H:%i:%S 100%%') FROM ds",
        "ds",
    )
    .unwrap();
    assert_eq!(
        fmt_translated,
        "SELECT strftime(timestamp, '%B %d, %Y %H:%M:%S 100%%') FROM events"
    );

    let fmt_shorthands =
        rewrite_ae_sql("SELECT formatDateTime(timestamp, '%F %T %R') FROM ds", "ds").unwrap();
    assert_eq!(
        fmt_shorthands,
        "SELECT strftime(timestamp, '%Y-%m-%d %H:%M:%S %H:%M') FROM events"
    );
}

#[test]
fn rewrite_ae_sql_rejects_dangerous_and_malformed_queries() {
    let mut deep_expr = "1".to_owned();
    for _ in 0..=AE_MAX_SQL_DEPTH {
        deep_expr = format!("intDiv({deep_expr}, 2)");
    }
    let deep_sql = format!("SELECT {deep_expr} FROM ds");

    let rejected = [
        "",
        "   -- just a comment",
        "SELECT 1; SELECT 2",
        "SELECT 1;",
        "SELECT $$'$$; COPY events TO '/tmp/x'",
        "SELECT $tag$'foo'$tag$ FROM ds",
        "SELECT E'abc\\'def' FROM ds",
        "SELECT \"read_parquet\"('x') FROM ds",
        "SELECT \"getenv\"('HOME') FROM ds",
        "SELECT \"duckdb_secrets\"() FROM ds",
        "SELECT `copy` FROM ds",
        "SELECT * FROM '/etc/passwd'",
        "SELECT * FROM \"/etc/passwd\"",
        "SELECT * FROM `/etc/passwd`",
        "SELECT * FROM ('http://example.com/x')",
        "SELECT * FROM (\"/etc/passwd\")",
        "SELECT * FROM (('http://example.com/x'))",
        "SELECT * FROM ds JOIN 's3://bucket/key' ON 1=1",
        "SELECT * FROM ds JOIN \"s3://bucket/key\" ON 1=1",
        "SELECT * FROM ds JOIN ds2 ON 1=1, '/etc/passwd'",
        "SELECT * FROM ds JOIN ds2 d2 ON d.group = d2.id, '/etc/passwd'",
        "SELECT * FROM ds, '/etc/passwd'",
        "SELECT * FROM (ds, '/etc/passwd')",
        "SELECT d.table FROM '/etc/passwd' d",
        "SELECT * FROM ds -- comment\rDROP TABLE ds",
        "SELECT U&\"read\\005ftext\"('x') FROM ds",
        "SELECT u&'abc' FROM ds",
        "SELECT * FROM (TABLE '/etc/passwd')",
        "SELECT * FROM (TABLE \"/etc/passwd\")",
        "SELECT * FROM parquet_bloom_probe('/tmp/x.parquet', 'c', 1)",
        "SELECT * FROM ds JOIN parquet_bloom_probe('/tmp/x.parquet', 'c', 1) ON 1=1",
        "SELECT * FROM main.parquet_bloom_probe('/tmp/x.parquet', 'c', 1)",
        "SELECT * FROM memory.main.parquet_bloom_probe('/tmp/x.parquet', 'c', 1)",
        "SELECT * FROM main.\"parquet_bloom_probe\"('/tmp/x.parquet', 'c', 1)",
        "SELECT * FROM (main.parquet_bloom_probe('/tmp/x.parquet', 'c', 1))",
        "SELECT * FROM main.\"ds\" format, '/tmp/x.csv'",
        "WITH parquet_bloom_probe AS (SELECT 1) SELECT * FROM \"parquet_bloom_probe\"('/tmp/x.parquet', 'c', 1)",
        "SELECT * FROM \"events\"('/tmp/x.parquet')",
        "SELECT * FROM `events`('/tmp/x.parquet')",
        "SELECT * FROM ds AS format, '/tmp/x.csv'",
        "SELECT * FROM ds format, '/tmp/x.csv'",
        "SELECT * FROM ds format(a), '/tmp/x.csv'",
        "SELECT * FROM (SELECT 1) format(a), '/tmp/x.csv'",
        "SELECT * FROM ds settings(a), '/tmp/x.csv'",
        "SELECT * FROM ds format TABLESAMPLE 10%, '/tmp/x.csv'",
        "SELECT * FROM ds AS settings, '/tmp/x.csv'",
        "SELECT * FROM ds settings, '/tmp/x.csv'",
        "SELECT trim('x' FROM (SELECT blob1 FROM '/tmp/x.csv')) FROM ds",
        "SELECT trim('x' FROM blob1) FROM '/tmp/x.csv'",
        "SELECT formatDateTime(timestamp, '%Q') FROM ds",
        "SELECT formatDateTime(timestamp, '%s') FROM ds",
        "SELECT formatDateTime(timestamp, '%W') FROM ds",
        "SELECT formatDateTime(timestamp, '%h') FROM ds",
        "SELECT formatDateTime(timestamp, '%n') FROM ds",
        "SELECT formatDateTime(timestamp, '%t') FROM ds",
        "SELECT formatDateTime(timestamp, '%Y%') FROM ds",
        "SELECT formatDateTime(timestamp, blob1) FROM ds",
        "/* leading */ DROP TABLE events",
        "UPDATE events SET x = 1",
        "SELECT 'unterminated",
        "SELECT \"unterminated",
        "SELECT `unterminated",
        "SELECT /* unterminated comment",
        "SELECT intDiv(1, 2",
        deep_sql.as_str(),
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
        "READ_CSV_AUTO",
        "READ_PARQUET",
        "READ_JSON",
        "READ_JSON_AUTO",
        "READ_JSON_OBJECTS",
        "READ_JSON_OBJECTS_AUTO",
        "READ_NDJSON",
        "READ_NDJSON_AUTO",
        "READ_NDJSON_OBJECTS",
        "READ_TEXT",
        "READ_BLOB",
        "SNIFF_CSV",
        "CSV_SCAN",
        "JSON_SCAN",
        "GLOB",
        "PARQUET_SCAN",
        "PARQUET_METADATA",
        "PARQUET_SCHEMA",
        "PARQUET_KV_METADATA",
        "PARQUET_FILE_METADATA",
        "SQLITE_SCAN",
        "SQLITE_ATTACH",
        "POSTGRES_SCAN",
        "MYSQL_SCAN",
        "QUERY",
        "QUERY_TABLE",
        "DUCKDB_SETTINGS",
        "DUCKDB_SECRETS",
        "DUCKDB_DATABASES",
        "DUCKDB_TABLES",
        "DUCKDB_VIEWS",
        "DUCKDB_COLUMNS",
        "DUCKDB_FUNCTIONS",
        "DUCKDB_EXTENSIONS",
        "DUCKDB_MEMORY",
        "DUCKDB_TEMPORARY_FILES",
        "PRAGMA_DATABASE_LIST",
        "PRAGMA_TABLE_INFO",
        "PRAGMA_VERSION",
        "WHICH_SECRET",
        "SQLITE_MASTER",
        "SQLITE_SCHEMA",
        "CURRENT_SETTING",
        "GETENV",
        "EXECUTE",
        "PREPARE",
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

    // timeUnixNano == "0" falls back to observedTimeUnixNano, then committed_at_ms * 1_000_000.
    let fallback_logs = br#"{
      "resourceLogs": [{
        "scopeLogs": [{
          "logRecords": [
            { "timeUnixNano": "0", "observedTimeUnixNano": "123456789" },
            { "timeUnixNano": "0", "observedTimeUnixNano": "0" }
          ]
        }]
      }]
    }"#;
    let RowBatch::Logs(fallback_rows) = parse_otlp_logs(fallback_logs, 42).unwrap() else {
        panic!("expected logs batch");
    };
    assert_eq!(fallback_rows[0].timestamp_ns, 123_456_789);
    assert_eq!(fallback_rows[1].timestamp_ns, 42_000_000);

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

    // OTLP DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK (bit 0) clears value but preserves the row.
    let flagged_only = br#"{
      "resourceMetrics": [{
        "scopeMetrics": [{
          "metrics": [{
            "name": "no_val",
            "sum": { "dataPoints": [{ "timeUnixNano": "300", "flags": 1, "asInt": "123" }] }
          }]
        }]
      }]
    }"#;
    let RowBatch::Metrics(flagged_rows) = parse_otlp_metrics(flagged_only, 99).unwrap() else {
        panic!("expected metrics batch for flagged no-recorded-value point");
    };
    assert_eq!(flagged_rows.len(), 1);
    assert_eq!(flagged_rows[0].value_i64, None);
    assert_eq!(flagged_rows[0].value_f64, None);
    assert_eq!(flagged_rows[0].timestamp_ns, 300);

    // Invalid JSON, empty batch, body cap.
    assert!(parse_otlp_logs(b"{not json", 1).is_err());
    assert!(parse_otlp_logs(br#"{"resourceLogs":[]}"#, 1).is_err());
    assert!(parse_otlp_traces(br#"{"resourceSpans":[]}"#, 1).is_err());
    assert!(parse_otlp_metrics(br#"{"resourceMetrics":[]}"#, 1).is_err());
    let oversized = vec![b' '; OTLP_MAX_BODY_BYTES + 1];
    assert!(parse_otlp_logs(&oversized, 1).is_err());

    // Timestamp overflow, negative timestamp, end < start, NaN/Inf, i32 overflow, non-object entries.
    assert_eq!(
        parse_otlp_logs(
            br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"18446744073709551615"}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_logs(
            br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":-5}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_logs(
            br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"-5"}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_logs(
            br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityNumber":3000000000}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_logs(
            br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":["not-an-object"]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_traces(
            br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"startTimeUnixNano":500,"endTimeUnixNano":100}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_traces(
            br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"kind":3000000000}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_traces(
            br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"status":{"code":3000000000}}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_traces(br#"{"resourceSpans":[{"scopeSpans":[{"spans":[42]}]}]}"#, 1)
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_metrics(
            br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asDouble":"NaN"}]}}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_metrics(
            br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asDouble":"inf"}]}}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_metrics(
            br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[true]}}]}]}]}"#,
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // Row caps on logs, traces, and metrics.
    let mut log_items = Vec::with_capacity(OTLP_MAX_ROWS + 1);
    let mut span_items = Vec::with_capacity(OTLP_MAX_ROWS + 1);
    let mut dp_items = Vec::with_capacity(OTLP_MAX_ROWS + 1);
    for i in 0..=OTLP_MAX_ROWS {
        log_items.push(format!(r#"{{"timeUnixNano":"{i}"}}"#));
        span_items.push(format!(r#"{{"startTimeUnixNano":"{i}"}}"#));
        dp_items.push(format!(r#"{{"timeUnixNano":"{i}","asInt":1}}"#));
    }
    assert_eq!(
        parse_otlp_logs(
            format!(
                r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{}]}}]}}]}}"#,
                log_items.join(",")
            )
            .as_bytes(),
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_traces(
            format!(
                r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{}]}}]}}]}}"#,
                span_items.join(",")
            )
            .as_bytes(),
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        parse_otlp_metrics(
            format!(
                r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"name":"m","sum":{{"dataPoints":[{}]}}}}]}}]}}]}}"#,
                dp_items.join(",")
            )
            .as_bytes(),
            1
        )
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );

    // Attribute amplification DoS caps (per-row and total expanded output).
    let huge_res_attr = "x".repeat(OTLP_MAX_ATTR_BYTES_PER_ROW + 1);
    let per_row_bomb = format!(
        r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"k","value":{{"stringValue":"{huge_res_attr}"}}}}]}},"scopeLogs":[{{"logRecords":[{{}}]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_logs(per_row_bomb.as_bytes(), 1)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );

    let shared_attr = "y".repeat(32 * 1024);
    let rows_needed = (OTLP_MAX_OUTPUT_BYTES / (32 * 1024)) + 2;
    let empty_recs = vec!["{}"; rows_needed].join(",");
    let amp_bomb = format!(
        r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"k","value":{{"stringValue":"{shared_attr}"}}}}]}},"scopeLogs":[{{"logRecords":[{empty_recs}]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_logs(amp_bomb.as_bytes(), 1).unwrap_err().code(),
        Code::ResourceExhausted
    );

    // service.name amplification when scope.attributes overrides a large resource service.name.
    let huge_service = "s".repeat(5 * 1024 * 1024);
    let svc_bomb = format!(
        r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"service.name","value":{{"stringValue":"{huge_service}"}}}}]}},"scopeLogs":[{{"scope":{{"attributes":[{{"key":"service.name","value":{{"stringValue":"a"}}}}]}},"logRecords":[{{}},{{}},{{}},{{}}]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_logs(svc_bomb.as_bytes(), 1).unwrap_err().code(),
        Code::ResourceExhausted
    );

    // Metric unit amplification across many data points.
    let huge_unit = "u".repeat(1024 * 1024);
    let unit_dps = vec!["{}"; 18].join(",");
    let unit_bomb = format!(
        r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"name":"m","unit":"{huge_unit}","gauge":{{"dataPoints":[{unit_dps}]}}}}]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_metrics(unit_bomb.as_bytes(), 1)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );

    // Empty scopes with oversized resource attributes are skipped without encoding BaseAttributes.
    let empty_scope_logs = format!(
        r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"k","value":{{"stringValue":"{huge_res_attr}"}}}}]}},"scopeLogs":[{{}},{{"logRecords":[]}},{{"logRecords":[{{}}]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_logs(empty_scope_logs.as_bytes(), 1)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    let only_empty_scopes = format!(
        r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"k","value":{{"stringValue":"{huge_res_attr}"}}}}]}},"scopeLogs":[{{}},{{"logRecords":[]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_logs(only_empty_scopes.as_bytes(), 1)
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    // Remaining row strings (severity_text, trace_id, span_id, status_message) count against output budget.
    let attr_60k = "a".repeat(60 * 1024);
    let sev_4k = "e".repeat(4 * 1024);
    let sev_recs = vec![format!(r#"{{"severityText":"{sev_4k}"}}"#); 260].join(",");
    let sev_bomb = format!(
        r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"k","value":{{"stringValue":"{attr_60k}"}}}}]}},"scopeLogs":[{{"logRecords":[{sev_recs}]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_logs(sev_bomb.as_bytes(), 1).unwrap_err().code(),
        Code::ResourceExhausted
    );
    let msg_4k = "m".repeat(4 * 1024);
    let msg_spans = vec![format!(r#"{{"status":{{"message":"{msg_4k}"}}}}"#); 260].join(",");
    let trace_msg_bomb = format!(
        r#"{{"resourceSpans":[{{"resource":{{"attributes":[{{"key":"k","value":{{"stringValue":"{attr_60k}"}}}}]}},"scopeSpans":[{{"spans":[{msg_spans}]}}]}}]}}"#
    );
    assert_eq!(
        parse_otlp_traces(trace_msg_bomb.as_bytes(), 1)
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
}

#[cfg(not(madsim))]
mod native_checks {
    use std::collections::BTreeMap;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bedrock_lib::admin::Admin;
    use bedrock_lib::analytics::pb::{
        IngestReply, IngestRequest, analytics_ingest_server::AnalyticsIngest,
        analytics_ingest_server::AnalyticsIngestServer,
    };
    use bedrock_lib::analytics::telemetry::{GrpcTelemetryTransport, TelemetryTransport};
    use bedrock_lib::analytics::{EventRow, RowBatch};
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
    use tonic::transport::Endpoint;
    use tonic::{Code, Request, Response, Status, Streaming};

    struct RedirectIngest {
        redirect: String,
    }

    #[tonic::async_trait]
    impl AnalyticsIngest for RedirectIngest {
        async fn ingest(
            &self,
            _request: Request<IngestRequest>,
        ) -> Result<Response<IngestReply>, Status> {
            Ok(Response::new(IngestReply {
                leader_redirect: self.redirect.clone(),
                ..Default::default()
            }))
        }
    }

    #[tokio::test]
    async fn grpc_telemetry_transport_rejects_leader_redirect() {
        let addr = serve(tonic::transport::Server::builder().add_service(
            AnalyticsIngestServer::new(RedirectIngest {
                redirect: "10.0.0.9:5000".into(),
            }),
        ))
        .await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let transport = GrpcTelemetryTransport::new(channel);
        let batch = RowBatch::Events(vec![EventRow {
            timestamp_ns: 1,
            committed_at_ms: 1,
            event_name: "e".into(),
            index_key: None,
            value: None,
            attributes_json: None,
        }]);
        let err = transport.send("eu_sys", batch).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("redirected"));
    }

    #[derive(Default)]
    struct Store {
        revision: u64,
        entries: BTreeMap<Vec<u8>, Vec<u8>>,
        seen_min_revs: Vec<(Vec<u8>, u64)>,
        stale_reply_count: AtomicUsize,
        always_stale_tenant: AtomicBool,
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
            if store.always_stale_tenant.load(Ordering::SeqCst) && req.key.starts_with(b"tenants/")
            {
                store.stale_reply_count.fetch_add(1, Ordering::SeqCst);
                return Ok(Response::new(pb::GetReply {
                    revision: req.min_revision.saturating_sub(1),
                    value: None,
                }));
            }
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
        revoke_on_conflict_once: Arc<Option<(Vec<u8>, Vec<u8>)>>,
        conflict_fired: Arc<AtomicBool>,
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
            if let Some((rev_key, rev_val)) = &*self.revoke_on_conflict_once
                && !self.conflict_fired.swap(true, Ordering::SeqCst)
            {
                store.revision += 1;
                store.entries.insert(rev_key.clone(), rev_val.clone());
                return Err(cdn::Error::Conflict(store.revision));
            }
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

    fn revoked_record(region: &str, kek: &str) -> Vec<u8> {
        TenantKeyRecord {
            tenant_id: "t1".into(),
            region: region.into(),
            active_version: 1,
            state: RecordState::Revoked as i32,
            versions: vec![KeyVersionEntry {
                key_version: 1,
                kek_ref: kek.into(),
                wrapped_dek: vec![],
                created_at_ms: 1,
            }],
            updated_at_ms: 2,
        }
        .encode_to_vec()
    }

    async fn make_client(store: Arc<Mutex<Store>>) -> Arc<Client> {
        let holder_addr = serve(
            tonic::transport::Server::builder()
                .add_service(pb::reads_server::ReadsServer::new(Holder { store })),
        )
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
        Arc::new(Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![relay_addr],
            String::new(),
        ))
    }

    #[tokio::test]
    async fn ensure_tenant_not_revoked_threads_min_revision_and_rechecks_conflicts() {
        let store = Arc::new(Mutex::new(Store {
            revision: 5,
            ..Default::default()
        }));
        let client = make_client(store.clone()).await;
        let bulks = MemBulks {
            store: store.clone(),
            revoke_on_conflict_once: Arc::new(None),
            conflict_fired: Arc::new(AtomicBool::new(false)),
        };
        let manager = AnalyticsKeyManager::new(client.clone(), bulks);
        let eu_kek = KekRef::new("sim://eu/kek-1").unwrap();
        let eu_kek2 = KekRef::new("sim://eu/kek-2").unwrap();
        let us_kek = KekRef::new("sim://us/kek-1").unwrap();
        let providers = Arc::new(
            RegionKeyProviders::new()
                .with_region("eu", Arc::new(SimKeyProvider::new("sim-eu")))
                .with_region("us", Arc::new(SimKeyProvider::new("sim-us"))),
        );

        // provision checks tenant revocation at revision 5, then commits 6.
        manager
            .provision(
                &providers,
                DatasetKeyProvisionRequest {
                    tenant_id: "t1",
                    dataset_id: "eu-ds1",
                    home_region: "eu",
                    kek_ref: &eu_kek,
                },
            )
            .await
            .unwrap();
        let eu_tenant_key = tenant_key_path("t1", "eu").unwrap().into_bytes();
        assert_eq!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .find(|(k, _)| k == &eu_tenant_key)
                .map(|(_, r)| *r),
            Some(5)
        );

        // rotate_dek checks tenant revocation at dataset revision 6, then commits 7.
        store.lock().unwrap().seen_min_revs.clear();
        manager
            .rotate_dek("eu-ds1", &eu_kek, &providers)
            .await
            .unwrap();
        assert_eq!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .find(|(k, _)| k == &eu_tenant_key)
                .map(|(_, r)| *r),
            Some(6)
        );

        // rewrap_kek in a foreign region is denied without cross-region calls.
        store.lock().unwrap().seen_min_revs.clear();
        assert!(matches!(
            manager
                .rewrap_kek("eu-ds1", "us", &us_kek, &providers)
                .await,
            Err(CryptoError::RegionDenied { region, .. }) if region == "us"
        ));
        assert!(
            !store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .any(|(k, _)| k.starts_with(b"tenants/"))
        );

        // rewrap_kek in home_region checks tenant revocation at dataset revision 7, then commits 8.
        store.lock().unwrap().seen_min_revs.clear();
        manager
            .rewrap_kek("eu-ds1", "eu", &eu_kek2, &providers)
            .await
            .unwrap();
        assert!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .contains(&(eu_tenant_key.clone(), 7))
        );

        // Revoking home_region blocks rewrap_kek in home_region.
        {
            let mut s = store.lock().unwrap();
            s.revision += 1;
            s.entries
                .insert(eu_tenant_key.clone(), revoked_record("eu", eu_kek.as_str()));
        }
        assert!(matches!(
            manager
                .rewrap_kek("eu-ds1", "eu", &eu_kek, &providers)
                .await,
            Err(CryptoError::Revoked { region, .. }) if region == "eu"
        ));

        // resolve checks tenant revocation at >= min_revision and detects revocation.
        store.lock().unwrap().seen_min_revs.clear();
        let resolver = AnalyticsKeyResolver::new(
            client.clone(),
            Arc::new(DekCache::new(DekCacheConfig::default())),
            providers.clone(),
            "eu",
        );
        let cur_rev = store.lock().unwrap().revision;
        assert!(matches!(
            resolver.resolve("eu-ds1", None, cur_rev).await,
            Err(CryptoError::Revoked { .. })
        ));
        assert_eq!(
            store
                .lock()
                .unwrap()
                .seen_min_revs
                .iter()
                .find(|(k, _)| k == &eu_tenant_key)
                .map(|(_, r)| *r),
            Some(cur_rev)
        );

        // Stale Ok(GetReply { revision < min_revision }) retries and fails closed as Unavailable.
        // Use a fresh resolver so sticky observed_revoked state from the prior call does not short-circuit.
        let stale_resolver = AnalyticsKeyResolver::new(
            client.clone(),
            Arc::new(DekCache::new(DekCacheConfig::default())),
            providers.clone(),
            "eu",
        );
        store
            .lock()
            .unwrap()
            .always_stale_tenant
            .store(true, Ordering::SeqCst);
        assert!(matches!(
            stale_resolver.resolve("eu-ds1", None, cur_rev).await,
            Err(CryptoError::Unavailable(_))
        ));
        assert!(
            store
                .lock()
                .unwrap()
                .stale_reply_count
                .load(Ordering::SeqCst)
                >= 4
        );
        store
            .lock()
            .unwrap()
            .always_stale_tenant
            .store(false, Ordering::SeqCst);

        // provision conflict retry re-checks revocation at the new head revision.
        let store2 = Arc::new(Mutex::new(Store {
            revision: 1,
            ..Default::default()
        }));
        let client2 = make_client(store2.clone()).await;
        let eu_key2 = tenant_key_path("t1", "eu").unwrap().into_bytes();
        let bulks2 = MemBulks {
            store: store2,
            revoke_on_conflict_once: Arc::new(Some((
                eu_key2,
                revoked_record("eu", eu_kek2.as_str()),
            ))),
            conflict_fired: Arc::new(AtomicBool::new(false)),
        };
        let manager2 = AnalyticsKeyManager::new(client2, bulks2);
        assert!(matches!(
            manager2
                .provision(
                    &providers,
                    DatasetKeyProvisionRequest {
                        tenant_id: "t1",
                        dataset_id: "eu-ds2",
                        home_region: "eu",
                        kek_ref: &eu_kek2,
                    },
                )
                .await,
            Err(CryptoError::Revoked { region, .. }) if region == "eu"
        ));
    }
}
