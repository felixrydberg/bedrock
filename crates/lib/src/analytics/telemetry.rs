//! Non-blocking `_system` telemetry sink and background batcher (#232 / A-06).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::Status;
use tonic::transport::Channel;

use crate::actors::{self, Regions};

use super::dataset;
use super::metrics::AnalyticsMetrics;
use super::pb;
use super::pb::analytics_ingest_client::AnalyticsIngestClient;
use super::schema::{EventRow, LogRow, MetricRow, RowBatch, SpanRow, TableKind};

pub const DEFAULT_MAX_BATCH_ROWS: usize = 1000;
pub const DEFAULT_MAX_QUEUE_BATCHES: usize = 64;
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_secs(5);

/// Configuration for [`TelemetrySink`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelemetryConfig {
    pub region: String,
    pub service_name: String,
    pub max_batch_rows: usize,
    pub max_queue_batches: usize,
    pub flush_interval: Duration,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            region: String::new(),
            service_name: String::new(),
            max_batch_rows: DEFAULT_MAX_BATCH_ROWS,
            max_queue_batches: DEFAULT_MAX_QUEUE_BATCHES,
            flush_interval: DEFAULT_FLUSH_INTERVAL,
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
#[derive(Clone)]
pub struct GrpcTelemetryTransport {
    client: AnalyticsIngestClient<Channel>,
}

impl GrpcTelemetryTransport {
    pub fn new(channel: Channel) -> Self {
        Self {
            client: AnalyticsIngestClient::new(channel),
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
        client.ingest(req).await.map(|_| ())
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
        let capacity = max_queue_batches.saturating_mul(max_batch_rows);
        let flush_interval = config.flush_interval.max(Duration::from_millis(1));
        let dataset_id: Arc<str> = dataset_id.into().into();
        let region: Arc<str> = config.region.into();
        let service_name: Arc<str> = config.service_name.into();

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
    ) {
        let Some(batch) = self.take(table) else {
            return;
        };
        let count = batch.len() as u64;
        if let Err(err) = transport.send(dataset_id, batch).await {
            metrics.record_telemetry_dropped(table.as_str(), "send_error", count);
            tracing::warn!(
                table = table.as_str(),
                rows = count,
                error = %err,
                "failed to flush _system telemetry batch"
            );
        }
    }

    async fn flush_all(
        &mut self,
        dataset_id: &str,
        transport: &dyn TelemetryTransport,
        metrics: &AnalyticsMetrics,
    ) {
        for table in [
            TableKind::Events,
            TableKind::Logs,
            TableKind::Spans,
            TableKind::Metrics,
        ] {
            self.flush_table(table, dataset_id, transport, metrics)
                .await;
        }
    }
}

async fn run_batcher(
    mut rx: mpsc::Receiver<TelemetryItem>,
    mut shutdown_rx: oneshot::Receiver<()>,
    dataset_id: Arc<str>,
    max_batch_rows: usize,
    flush_interval: Duration,
    transport: Arc<dyn TelemetryTransport>,
    metrics: AnalyticsMetrics,
) {
    let mut buffers = Buffers::default();
    let mut interval = tokio::time::interval(flush_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate initial tick so periodic flushes wait one full interval.
    interval.tick().await;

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
                            .flush_table(table, &dataset_id, transport.as_ref(), &metrics)
                            .await;
                    }
                }
                buffers
                    .flush_all(&dataset_id, transport.as_ref(), &metrics)
                    .await;
                break;
            }
            maybe_item = rx.recv() => {
                match maybe_item {
                    Some(item) => {
                        let table = item.table();
                        buffers.push(item);
                        if buffers.len(table) >= max_batch_rows {
                            buffers
                                .flush_table(table, &dataset_id, transport.as_ref(), &metrics)
                                .await;
                        }
                    }
                    None => {
                        buffers
                            .flush_all(&dataset_id, transport.as_ref(), &metrics)
                            .await;
                        break;
                    }
                }
            }
            _ = interval.tick() => {
                buffers
                    .flush_all(&dataset_id, transport.as_ref(), &metrics)
                    .await;
            }
        }
    }
}
