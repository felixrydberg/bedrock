//! Low-cardinality OpenMetrics counters and histograms for envelope encryption.

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};

use crate::admin::Admin;

/// Low-cardinality labels shared by crypto metrics (never include tenant, worker, actor, or key IDs).
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct CryptoLabels {
    pub cell: String,
    pub dc: String,
    pub provider: &'static str,
    pub outcome: &'static str,
}

type UnwrapDuration = Family<CryptoLabels, Histogram, fn() -> Histogram>;

fn unwrap_duration_histogram() -> Histogram {
    // 0.5 ms to ~16.4 s.
    Histogram::new(exponential_buckets(0.0005, 2.0, 16))
}

#[derive(Clone)]
pub struct CryptoMetrics {
    cell: String,
    dc: String,
    kms_unwrap_duration_seconds: UnwrapDuration,
    kms_errors: Family<CryptoLabels, Counter>,
    dek_cache_hits: Family<CryptoLabels, Counter>,
    dek_cache_misses: Family<CryptoLabels, Counter>,
    aead_failures: Family<CryptoLabels, Counter>,
}

impl CryptoMetrics {
    /// Creates and registers all 5 crypto metrics on `admin`.
    pub fn register(admin: &Admin, cell: impl Into<String>, dc: impl Into<String>) -> Self {
        let metrics = Self {
            cell: cell.into(),
            dc: dc.into(),
            kms_unwrap_duration_seconds: Family::new_with_constructor(unwrap_duration_histogram),
            kms_errors: Family::default(),
            dek_cache_hits: Family::default(),
            dek_cache_misses: Family::default(),
            aead_failures: Family::default(),
        };
        admin.register(
            "crypto_kms_unwrap_duration_seconds",
            "Duration of KMS DEK unwrap operations in seconds",
            metrics.kms_unwrap_duration_seconds.clone(),
        );
        admin.register(
            "crypto_kms_errors",
            "Total KMS key provider errors",
            metrics.kms_errors.clone(),
        );
        admin.register(
            "crypto_dek_cache_hits",
            "Total DEK cache hits",
            metrics.dek_cache_hits.clone(),
        );
        admin.register(
            "crypto_dek_cache_misses",
            "Total DEK cache misses",
            metrics.dek_cache_misses.clone(),
        );
        admin.register(
            "crypto_aead_failures",
            "Total AEAD envelope validation or decryption failures",
            metrics.aead_failures.clone(),
        );
        metrics
    }

    fn labels(&self, provider: &'static str, outcome: &'static str) -> CryptoLabels {
        CryptoLabels {
            cell: self.cell.clone(),
            dc: self.dc.clone(),
            provider,
            outcome,
        }
    }

    pub fn record_unwrap(&self, provider: &'static str, outcome: &'static str, duration_secs: f64) {
        self.kms_unwrap_duration_seconds
            .get_or_create(&self.labels(provider, outcome))
            .observe(duration_secs);
    }

    pub fn record_kms_error(&self, provider: &'static str, outcome: &'static str) {
        self.kms_errors
            .get_or_create(&self.labels(provider, outcome))
            .inc();
    }

    pub fn record_cache_hit(&self, provider: &'static str) {
        self.dek_cache_hits
            .get_or_create(&self.labels(provider, "hit"))
            .inc();
    }

    pub fn record_cache_miss(&self, provider: &'static str) {
        self.dek_cache_misses
            .get_or_create(&self.labels(provider, "miss"))
            .inc();
    }

    pub fn record_aead_failure(&self, outcome: &'static str) {
        self.aead_failures
            .get_or_create(&self.labels("aead", outcome))
            .inc();
    }
}
