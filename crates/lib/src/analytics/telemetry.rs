//! Non-blocking `_system` telemetry sink and background batcher (#232 / A-06).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use prost::Message;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::Status;
use tonic::transport::Channel;

use crate::actors::{self, Regions};

use super::compat::DEFAULT_SERVICE_NAME;
use super::dataset;
use super::metrics::AnalyticsMetrics;
use super::pb;
use super::pb::analytics_ingest_client::AnalyticsIngestClient;
use super::schema::{EventRow, LogRow, MetricRow, RowBatch, SpanRow, TableKind};

pub const DEFAULT_MAX_BATCH_ROWS: usize = 1000;
pub const DEFAULT_MAX_QUEUE_BATCHES: usize = 64;
pub const MAX_QUEUE_CAPACITY: usize = 65_536;
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_secs(5);
pub const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
const REQUEST_SIZE_SLACK_BYTES: usize = 64;
const MAX_ENCODED_REQUEST_BYTES: usize = DEFAULT_MAX_MESSAGE_BYTES - REQUEST_SIZE_SLACK_BYTES;

/// Configuration for [`TelemetrySink`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelemetryConfig {
    pub region: String,
    pub service_name: String,
    pub max_batch_rows: usize,
    pub max_queue_batches: usize,
    pub flush_interval: Duration,
    pub send_timeout: Duration,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            region: String::new(),
            service_name: String::new(),
            max_batch_rows: DEFAULT_MAX_BATCH_ROWS,
            max_queue_batches: DEFAULT_MAX_QUEUE_BATCHES,
            flush_interval: DEFAULT_FLUSH_INTERVAL,
            send_timeout: DEFAULT_SEND_TIMEOUT,
        }
    }
}

/// Resolves the deterministic regional `_system` telemetry dataset ID for `region`.
pub fn system_dataset_id_for_region(
    regions: &Regions,
    region: &str,
) -> Result<String, actors::Error> {
    dataset::system_dataset_id(regions, region)
}

/// Transport boundary used by the telemetry background batcher to flush batches.
#[async_trait]
pub trait TelemetryTransport: Send + Sync {
    async fn send(&self, dataset_id: &str, batch: RowBatch) -> Result<(), Status>;
}

/// gRPC [`TelemetryTransport`] backed by `AnalyticsIngestClient`.
///
/// [`GrpcTelemetryTransport::new`] caps encoded requests at [`DEFAULT_MAX_MESSAGE_BYTES`].
/// Callers needing custom tonic limits can construct the client and pass it to
/// [`GrpcTelemetryTransport::from_client`].
#[derive(Clone)]
pub struct GrpcTelemetryTransport {
    client: AnalyticsIngestClient<Channel>,
}

impl GrpcTelemetryTransport {
    pub fn new(channel: Channel) -> Self {
        Self {
            client: AnalyticsIngestClient::new(channel)
                .max_encoding_message_size(DEFAULT_MAX_MESSAGE_BYTES),
        }
    }

    pub fn from_client(client: AnalyticsIngestClient<Channel>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl TelemetryTransport for GrpcTelemetryTransport {
    async fn send(&self, dataset_id: &str, batch: RowBatch) -> Result<(), Status> {
        let table = batch.table();
        let req = pb::IngestRequest {
            dataset_id: dataset_id.to_owned(),
            table: table.to_proto() as i32,
            rows: Some(batch.to_proto()),
            min_revision: 0,
        };
        let mut client = self.client.clone();
        let reply = client.ingest(req).await?.into_inner();
        if !reply.leader_redirect.is_empty() {
            return Err(Status::unavailable(format!(
                "telemetry ingest redirected to leader {}",
                reply.leader_redirect
            )));
        }
        Ok(())
    }
}

/// In-memory [`TelemetryTransport`] for tests and madsim simulations.
#[cfg(any(test, madsim, feature = "test-support"))]
#[derive(Clone, Default)]
pub struct MemoryTelemetryTransport {
    inner: Arc<std::sync::Mutex<MemoryTransportState>>,
}

#[cfg(any(test, madsim, feature = "test-support"))]
#[derive(Default)]
struct MemoryTransportState {
    sent: Vec<(String, RowBatch)>,
    fail_with: Option<Status>,
}

#[cfg(any(test, madsim, feature = "test-support"))]
impl MemoryTelemetryTransport {
    pub fn new() -> Self {
        Self::default()
    }

    /// Configures every subsequent `send` call to return `status` until cleared with `None`.
    pub fn set_failure(&self, status: Option<Status>) {
        self.inner.lock().unwrap().fail_with = status;
    }

    /// Returns a snapshot of all flushed `(dataset_id, RowBatch)` entries.
    pub fn batches(&self) -> Vec<(String, RowBatch)> {
        self.inner.lock().unwrap().sent.clone()
    }

    /// Drains and returns all flushed `(dataset_id, RowBatch)` entries.
    pub fn take_all(&self) -> Vec<(String, RowBatch)> {
        std::mem::take(&mut self.inner.lock().unwrap().sent)
    }

    /// Returns the total number of rows sent across all flushed batches.
    pub fn total_rows(&self) -> usize {
        self.inner
            .lock()
            .unwrap()
            .sent
            .iter()
            .map(|(_, batch)| batch.len())
            .sum()
    }
}

#[cfg(any(test, madsim, feature = "test-support"))]
#[async_trait]
impl TelemetryTransport for MemoryTelemetryTransport {
    async fn send(&self, dataset_id: &str, batch: RowBatch) -> Result<(), Status> {
        let mut guard = self.inner.lock().unwrap();
        if let Some(status) = guard.fail_with.clone() {
            return Err(status);
        }
        guard.sent.push((dataset_id.to_owned(), batch));
        Ok(())
    }
}

enum TelemetryItem {
    Event(EventRow),
    Log(LogRow),
    Span(SpanRow),
    Metric(MetricRow),
}

impl TelemetryItem {
    fn table(&self) -> TableKind {
        match self {
            Self::Event(_) => TableKind::Events,
            Self::Log(_) => TableKind::Logs,
            Self::Span(_) => TableKind::Spans,
            Self::Metric(_) => TableKind::Metrics,
        }
    }
}

/// Cheaply cloneable, non-blocking handle for emitting `_system` telemetry rows.
///
/// Calls never block or fail the hot path: when the bounded queue is full or closed,
/// the row is dropped and `analytics_telemetry_dropped` is incremented with low-cardinality labels.
#[derive(Clone)]
pub struct TelemetrySink {
    tx: mpsc::Sender<TelemetryItem>,
    region: Arc<str>,
    service_name: Arc<str>,
    dataset_id: Arc<str>,
    metrics: AnalyticsMetrics,
}

/// Background flush task handle returned by [`TelemetrySink::start`].
pub struct TelemetryHandle {
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl TelemetryHandle {
    /// Signals the batcher to stop accepting new items, drain all buffered rows, and finish.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for TelemetryHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

impl TelemetrySink {
    /// Spawns a madsim-compatible background batcher task and returns `(sink, handle)`.
    pub fn start(
        config: TelemetryConfig,
        dataset_id: impl Into<String>,
        transport: Arc<dyn TelemetryTransport>,
        metrics: AnalyticsMetrics,
    ) -> (Self, TelemetryHandle) {
        let max_batch_rows = config.max_batch_rows.max(1);
        let max_queue_batches = config.max_queue_batches.max(1);
        let capacity = max_queue_batches
            .saturating_mul(max_batch_rows)
            .clamp(1, MAX_QUEUE_CAPACITY);
        let flush_interval = config.flush_interval.max(Duration::from_millis(1));
        let send_timeout = config.send_timeout.max(Duration::from_millis(1));
        let dataset_id: Arc<str> = dataset_id.into().into();
        let region: Arc<str> = config.region.into();
        let service_name: Arc<str> = if config.service_name.is_empty() {
            DEFAULT_SERVICE_NAME.into()
        } else {
            config.service_name.into()
        };

        let (tx, rx) = mpsc::channel(capacity);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        let sink = Self {
            tx,
            region,
            service_name,
            dataset_id: dataset_id.clone(),
            metrics: metrics.clone(),
        };

        let task = tokio::spawn(run_batcher(
            rx,
            shutdown_rx,
            dataset_id,
            max_batch_rows,
            flush_interval,
            send_timeout,
            transport,
            metrics,
        ));

        let handle = TelemetryHandle {
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        };
        (sink, handle)
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    pub fn dataset_id(&self) -> &str {
        &self.dataset_id
    }

    /// Enqueues an event row without blocking. Returns `false` if dropped.
    pub fn emit_event(&self, mut row: EventRow) -> bool {
        if row.committed_at_ms <= 0 {
            row.committed_at_ms = crate::wall_ms() as i64;
        }
        self.enqueue(TelemetryItem::Event(row))
    }

    /// Enqueues a log row without blocking, defaulting empty `service_name` to config.
    /// Returns `false` if dropped.
    pub fn emit_log(&self, mut row: LogRow) -> bool {
        if row.service_name.is_empty() {
            row.service_name = self.service_name.to_string();
        }
        if row.committed_at_ms <= 0 {
            row.committed_at_ms = crate::wall_ms() as i64;
        }
        self.enqueue(TelemetryItem::Log(row))
    }

    /// Enqueues a span row without blocking, defaulting empty `service_name` to config.
    /// Returns `false` if dropped.
    pub fn emit_span(&self, mut row: SpanRow) -> bool {
        if row.service_name.is_empty() {
            row.service_name = self.service_name.to_string();
        }
        if row.committed_at_ms <= 0 {
            row.committed_at_ms = crate::wall_ms() as i64;
        }
        self.enqueue(TelemetryItem::Span(row))
    }

    /// Enqueues a metric row without blocking, defaulting empty `service_name` to config.
    /// Returns `false` if dropped.
    pub fn emit_metric(&self, mut row: MetricRow) -> bool {
        if row.service_name.is_empty() {
            row.service_name = self.service_name.to_string();
        }
        if row.committed_at_ms <= 0 {
            row.committed_at_ms = crate::wall_ms() as i64;
        }
        self.enqueue(TelemetryItem::Metric(row))
    }

    fn enqueue(&self, item: TelemetryItem) -> bool {
        let table = item.table();
        match self.tx.try_send(item) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_) | mpsc::error::TrySendError::Closed(_)) => {
                self.metrics
                    .record_telemetry_dropped(table.as_str(), "dropped", 1);
                false
            }
        }
    }
}

#[derive(Default)]
struct Buffers {
    events: Vec<EventRow>,
    logs: Vec<LogRow>,
    spans: Vec<SpanRow>,
    metrics: Vec<MetricRow>,
}

impl Buffers {
    fn push(&mut self, item: TelemetryItem) {
        match item {
            TelemetryItem::Event(r) => self.events.push(r),
            TelemetryItem::Log(r) => self.logs.push(r),
            TelemetryItem::Span(r) => self.spans.push(r),
            TelemetryItem::Metric(r) => self.metrics.push(r),
        }
    }

    fn len(&self, table: TableKind) -> usize {
        match table {
            TableKind::Events => self.events.len(),
            TableKind::Logs => self.logs.len(),
            TableKind::Spans => self.spans.len(),
            TableKind::Metrics => self.metrics.len(),
        }
    }

    fn take(&mut self, table: TableKind) -> Option<RowBatch> {
        match table {
            TableKind::Events if !self.events.is_empty() => {
                Some(RowBatch::Events(std::mem::take(&mut self.events)))
            }
            TableKind::Logs if !self.logs.is_empty() => {
                Some(RowBatch::Logs(std::mem::take(&mut self.logs)))
            }
            TableKind::Spans if !self.spans.is_empty() => {
                Some(RowBatch::Spans(std::mem::take(&mut self.spans)))
            }
            TableKind::Metrics if !self.metrics.is_empty() => {
                Some(RowBatch::Metrics(std::mem::take(&mut self.metrics)))
            }
            _ => None,
        }
    }

    async fn flush_table(
        &mut self,
        table: TableKind,
        dataset_id: &str,
        transport: &dyn TelemetryTransport,
        metrics: &AnalyticsMetrics,
        send_timeout: Duration,
    ) {
        let Some(batch) = self.take(table) else {
            return;
        };
        let (sub_batches, oversized_dropped) =
            split_batch_by_encoded_size(dataset_id, batch, MAX_ENCODED_REQUEST_BYTES);
        if oversized_dropped > 0 {
            metrics.record_telemetry_dropped(table.as_str(), "oversized", oversized_dropped);
            tracing::warn!(
                table = table.as_str(),
                rows = oversized_dropped,
                max_bytes = MAX_ENCODED_REQUEST_BYTES,
                "dropped oversized _system telemetry rows exceeding message limit"
            );
        }
        for sub_batch in sub_batches {
            let count = sub_batch.len() as u64;
            match tokio::time::timeout(send_timeout, transport.send(dataset_id, sub_batch)).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    metrics.record_telemetry_dropped(table.as_str(), "send_error", count);
                    tracing::warn!(
                        table = table.as_str(),
                        rows = count,
                        error = %err,
                        "failed to flush _system telemetry batch"
                    );
                }
                Err(_) => {
                    metrics.record_telemetry_dropped(table.as_str(), "send_error", count);
                    tracing::warn!(
                        table = table.as_str(),
                        rows = count,
                        timeout_ms = send_timeout.as_millis() as u64,
                        "timed out flushing _system telemetry batch"
                    );
                }
            }
        }
    }

    async fn flush_all(
        &mut self,
        dataset_id: &str,
        transport: &dyn TelemetryTransport,
        metrics: &AnalyticsMetrics,
        send_timeout: Duration,
    ) {
        for table in [
            TableKind::Events,
            TableKind::Logs,
            TableKind::Spans,
            TableKind::Metrics,
        ] {
            self.flush_table(table, dataset_id, transport, metrics, send_timeout)
                .await;
        }
    }
}

fn encoded_request_bytes(dataset_id: &str, batch: &RowBatch) -> usize {
    pb::IngestRequest {
        dataset_id: dataset_id.to_owned(),
        table: batch.table().to_proto() as i32,
        rows: Some(batch.to_proto()),
        min_revision: 0,
    }
    .encoded_len()
}

fn split_batch(batch: RowBatch) -> (RowBatch, RowBatch) {
    match batch {
        RowBatch::Events(mut rows) => {
            let right = rows.split_off(rows.len() / 2);
            (RowBatch::Events(rows), RowBatch::Events(right))
        }
        RowBatch::Logs(mut rows) => {
            let right = rows.split_off(rows.len() / 2);
            (RowBatch::Logs(rows), RowBatch::Logs(right))
        }
        RowBatch::Spans(mut rows) => {
            let right = rows.split_off(rows.len() / 2);
            (RowBatch::Spans(rows), RowBatch::Spans(right))
        }
        RowBatch::Metrics(mut rows) => {
            let right = rows.split_off(rows.len() / 2);
            (RowBatch::Metrics(rows), RowBatch::Metrics(right))
        }
    }
}

fn split_batch_by_encoded_size(
    dataset_id: &str,
    batch: RowBatch,
    max_bytes: usize,
) -> (Vec<RowBatch>, u64) {
    let mut ready = Vec::new();
    let mut dropped = 0u64;
    let mut stack = vec![batch];

    while let Some(current) = stack.pop() {
        if current.is_empty() {
            continue;
        }
        if encoded_request_bytes(dataset_id, &current) <= max_bytes {
            ready.push(current);
        } else if current.len() == 1 {
            dropped += 1;
        } else {
            let (left, right) = split_batch(current);
            // Push right first so left is emitted first, preserving row order.
            stack.push(right);
            stack.push(left);
        }
    }

    (ready, dropped)
}

#[allow(clippy::too_many_arguments)]
async fn run_batcher(
    mut rx: mpsc::Receiver<TelemetryItem>,
    mut shutdown_rx: oneshot::Receiver<()>,
    dataset_id: Arc<str>,
    max_batch_rows: usize,
    flush_interval: Duration,
    send_timeout: Duration,
    transport: Arc<dyn TelemetryTransport>,
    metrics: AnalyticsMetrics,
) {
    let mut buffers = Buffers::default();
    let mut interval = tokio::time::interval(flush_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate initial tick so periodic flushes wait one full interval.
    interval.tick().await;
    let mut next_flush = crate::monotonic_now() + flush_interval;

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown_rx => {
                rx.close();
                while let Some(item) = rx.recv().await {
                    let table = item.table();
                    buffers.push(item);
                    if buffers.len(table) >= max_batch_rows {
                        buffers
                            .flush_table(table, &dataset_id, transport.as_ref(), &metrics, send_timeout)
                            .await;
                    }
                }
                buffers
                    .flush_all(&dataset_id, transport.as_ref(), &metrics, send_timeout)
                    .await;
                break;
            }
            _ = interval.tick() => {
                buffers
                    .flush_all(&dataset_id, transport.as_ref(), &metrics, send_timeout)
                    .await;
                next_flush = crate::monotonic_now() + flush_interval;
            }
            maybe_item = rx.recv() => {
                match maybe_item {
                    Some(item) => {
                        let table = item.table();
                        buffers.push(item);
                        if buffers.len(table) >= max_batch_rows {
                            buffers
                                .flush_table(table, &dataset_id, transport.as_ref(), &metrics, send_timeout)
                                .await;
                        }
                        if crate::monotonic_now() >= next_flush {
                            buffers
                                .flush_all(&dataset_id, transport.as_ref(), &metrics, send_timeout)
                                .await;
                            next_flush = crate::monotonic_now() + flush_interval;
                        }
                    }
                    None => {
                        buffers
                            .flush_all(&dataset_id, transport.as_ref(), &metrics, send_timeout)
                            .await;
                        break;
                    }
                }
            }
        }
    }
}
