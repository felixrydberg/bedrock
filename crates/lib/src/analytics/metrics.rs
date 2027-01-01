//! Low-cardinality OpenMetrics counters and histograms for Bedrock Analytics.

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};

use crate::admin::Admin;

/// Low-cardinality labels shared by analytics metrics (never include tenant, dataset, or key IDs).
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct AnalyticsLabels {
    pub cell: String,
    pub dc: String,
    pub tier: &'static str,
    pub outcome: &'static str,
}

type DurationFamily = Family<AnalyticsLabels, Histogram, fn() -> Histogram>;

fn lag_histogram() -> Histogram {
    // 1 s to ~16,384 s (~4.5 h).
    Histogram::new(exponential_buckets(1.0, 2.0, 15))
}

fn latency_histogram() -> Histogram {
    // 1 ms to ~32.7 s.
    Histogram::new(exponential_buckets(0.001, 2.0, 16))
}

#[derive(Clone)]
pub struct AnalyticsMetrics {
    cell: String,
    dc: String,
    ingest_to_queryable_lag_seconds: DurationFamily,
    ingest_batches: Family<AnalyticsLabels, Counter>,
    ingest_duration_seconds: DurationFamily,
    flush_bytes: Family<AnalyticsLabels, Counter>,
    flush_duration_seconds: DurationFamily,
    query_duration_seconds: DurationFamily,
    compaction_jobs: Family<AnalyticsLabels, Counter>,
    gc_deleted_objects: Family<AnalyticsLabels, Counter>,
    telemetry_dropped_total: Family<AnalyticsLabels, Counter>,
}

impl AnalyticsMetrics {
    pub fn register(admin: &Admin, cell: impl Into<String>, dc: impl Into<String>) -> Self {
        let metrics = Self {
            cell: cell.into(),
            dc: dc.into(),
            ingest_to_queryable_lag_seconds: Family::new_with_constructor(lag_histogram),
            ingest_batches: Family::default(),
            ingest_duration_seconds: Family::new_with_constructor(latency_histogram),
            flush_bytes: Family::default(),
            flush_duration_seconds: Family::new_with_constructor(latency_histogram),
            query_duration_seconds: Family::new_with_constructor(latency_histogram),
            compaction_jobs: Family::default(),
            gc_deleted_objects: Family::default(),
            telemetry_dropped_total: Family::default(),
        };
        admin.register(
            "analytics_ingest_to_queryable_lag_seconds",
            "Lag from writer committed_at until Parquet registration",
            metrics.ingest_to_queryable_lag_seconds.clone(),
        );
        admin.register(
            "analytics_ingest_batches",
            "Total analytics ingest batches processed",
            metrics.ingest_batches.clone(),
        );
        admin.register(
            "analytics_ingest_duration_seconds",
            "Duration of analytics ingest commits in seconds",
            metrics.ingest_duration_seconds.clone(),
        );
        admin.register(
            "analytics_flush_bytes",
            "Total encrypted Parquet bytes flushed to object storage",
            metrics.flush_bytes.clone(),
        );
        admin.register(
            "analytics_flush_duration_seconds",
            "Duration of analytics flush cycles in seconds",
            metrics.flush_duration_seconds.clone(),
        );
        admin.register(
            "analytics_query_duration_seconds",
            "Duration of ephemeral DuckDB queries in seconds",
            metrics.query_duration_seconds.clone(),
        );
        admin.register(
            "analytics_compaction_jobs",
            "Total analytics compaction jobs",
            metrics.compaction_jobs.clone(),
        );
        admin.register(
            "analytics_gc_deleted_objects",
            "Total expired or replaced analytics objects deleted from S3",
            metrics.gc_deleted_objects.clone(),
        );
        admin.register(
            "analytics_telemetry_dropped",
            "Total _system telemetry rows dropped before or during ingest",
            metrics.telemetry_dropped_total.clone(),
        );
        metrics
    }

    fn labels(&self, tier: &'static str, outcome: &'static str) -> AnalyticsLabels {
        AnalyticsLabels {
            cell: self.cell.clone(),
            dc: self.dc.clone(),
            tier,
            outcome,
        }
    }

    pub fn record_queryable_lag(&self, tier: &'static str, outcome: &'static str, secs: f64) {
        self.ingest_to_queryable_lag_seconds
            .get_or_create(&self.labels(tier, outcome))
            .observe(secs.max(0.0));
    }

    pub fn record_ingest(&self, tier: &'static str, outcome: &'static str, duration_secs: f64) {
        let labels = self.labels(tier, outcome);
        self.ingest_batches.get_or_create(&labels).inc();
        self.ingest_duration_seconds
            .get_or_create(&labels)
            .observe(duration_secs.max(0.0));
    }

    pub fn record_flush(
        &self,
        tier: &'static str,
        outcome: &'static str,
        bytes: u64,
        duration_secs: f64,
    ) {
        let labels = self.labels(tier, outcome);
        self.flush_bytes.get_or_create(&labels).inc_by(bytes);
        self.flush_duration_seconds
            .get_or_create(&labels)
            .observe(duration_secs.max(0.0));
    }

    pub fn record_query(&self, tier: &'static str, outcome: &'static str, duration_secs: f64) {
        self.query_duration_seconds
            .get_or_create(&self.labels(tier, outcome))
            .observe(duration_secs.max(0.0));
    }

    pub fn record_compaction(&self, tier: &'static str, outcome: &'static str) {
        self.compaction_jobs
            .get_or_create(&self.labels(tier, outcome))
            .inc();
    }

    pub fn record_gc_deleted(&self, tier: &'static str, outcome: &'static str, count: u64) {
        self.gc_deleted_objects
            .get_or_create(&self.labels(tier, outcome))
            .inc_by(count);
    }

    pub fn record_telemetry_dropped(&self, tier: &'static str, outcome: &'static str, count: u64) {
        self.telemetry_dropped_total
            .get_or_create(&self.labels(tier, outcome))
            .inc_by(count);
    }
}
