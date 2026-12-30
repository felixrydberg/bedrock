//! Low-cardinality relay metrics: events in/out, end-to-end lag and full-queue disconnects.

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;

use super::Hub;
use crate::admin::Admin;

/// The service of sessions without a member: downstream relays, recovery sessions and member-less clients.
const NONE: &str = "none";

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct Dataset {
    dataset: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct Service {
    service: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct ServiceDataset {
    service: String,
    dataset: String,
}

type Lag = Family<Dataset, Histogram, fn() -> Histogram>;

pub(super) struct Stats {
    events_in: Family<Dataset, Counter>,
    events_out: Family<Dataset, Counter>,
    lag: Lag,
    full: Family<Service, Counter>,
    follows_by_service: Family<ServiceDataset, Counter>,
    #[cfg(any(test, feature = "test-support"))]
    follows: Family<Dataset, Counter>,
    #[cfg(any(test, feature = "test-support"))]
    recoveries: Family<Dataset, Counter>,
}

fn lag_histogram() -> Histogram {
    // 1 ms to about 131 s.
    Histogram::new(exponential_buckets(0.001, 2.0, 18))
}

impl Default for Stats {
    fn default() -> Self {
        Stats {
            events_in: Family::default(),
            events_out: Family::default(),
            lag: Family::new_with_constructor(lag_histogram),
            full: Family::default(),
            follows_by_service: Family::default(),
            #[cfg(any(test, feature = "test-support"))]
            follows: Family::default(),
            #[cfg(any(test, feature = "test-support"))]
            recoveries: Family::default(),
        }
    }
}

impl Stats {
    /// An event arrived from upstream; `now_ms` is the hub's clock.
    pub(super) fn received(&self, dataset: &str, committed_at: u64, now_ms: Option<u64>) {
        let labels = Dataset {
            dataset: dataset.to_owned(),
        };
        self.events_in.get_or_create(&labels).inc();
        if let Some(now) = now_ms {
            let lag = now.saturating_sub(committed_at);
            self.lag.get_or_create(&labels).observe(lag as f64 / 1000.0);
        }
    }

    /// A delivery frame of `events` was queued for a subscriber.
    pub(super) fn sent(&self, dataset: String, events: usize) {
        let labels = Dataset { dataset };
        self.events_out.get_or_create(&labels).inc_by(events as u64);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn followed(&self, dataset: &str) {
        let dataset = dataset.to_owned();
        self.follows.get_or_create(&Dataset { dataset }).inc();
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn recovering(&self, dataset: &str) {
        let dataset = dataset.to_owned();
        self.recoveries.get_or_create(&Dataset { dataset }).inc();
    }
}

/// Clamps requested dataset names to a bounded label set so counting unfiltered subscription attempts
/// cannot introduce unbounded Prometheus cardinality.
fn dataset_label(dataset: &str) -> &'static str {
    match dataset {
        "membership" => "membership",
        "quicksilver" => "quicksilver",
        "cdn" => "cdn",
        "auth" => "auth",
        "kv" => "kv",
        "volume" => "volume",
        "analytics" => "analytics",
        _ => "other",
    }
}

/// Records a subscriber's `Follow` or leaf `Recover` subscription attempt by its authenticated
/// caller service (falling back to announced member service, or `"none"` for anonymous sessions)
/// and dataset, independently of admission filtering (`selectable`), so rejected attempts remain
/// observable.
impl Hub {
    fn subscriber_service(sub: &super::Subscriber) -> &str {
        sub.caller_service
            .as_deref()
            .or_else(|| sub.member.as_ref().map(|m| m.service.as_str()))
            .unwrap_or(NONE)
    }

    pub(super) fn followed(&self, id: u64, dataset: &str) {
        let service = self
            .0
            .subscribers
            .lock()
            .unwrap()
            .get(&id)
            .map_or(NONE, Self::subscriber_service)
            .to_owned();
        self.0
            .stats
            .follows_by_service
            .get_or_create(&ServiceDataset {
                service,
                dataset: dataset_label(dataset).into(),
            })
            .inc();
    }

    /// The live follow and recovery requests subscribers have made of this hub for `dataset`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn requests(&self, dataset: &str) -> (u64, u64) {
        let labels = Dataset {
            dataset: dataset.to_owned(),
        };
        let stats = &self.0.stats;
        (
            stats.follows.get_or_create(&labels).get(),
            stats.recoveries.get_or_create(&labels).get(),
        )
    }

    /// Disconnects a subscriber whose queue stayed full, counting it by service.
    pub(super) fn drop_full(&self, id: u64) {
        let service = self
            .0
            .subscribers
            .lock()
            .unwrap()
            .get(&id)
            .map(|sub| Self::subscriber_service(sub).to_owned());
        if let Some(service) = service {
            self.0.stats.full.get_or_create(&Service { service }).inc();
        }
        self.remove(id);
    }
}

/// Registers the relay's metrics, labelled with its `tier` and `cell`, on `admin`.
pub fn register(admin: &Admin, hub: &Hub, tier: &str, cell: &str) {
    let stats = &hub.0.stats;
    admin.register_labelled(
        vec![("tier", tier.into()), ("cell", cell.into())],
        |registry: &mut Registry| {
            registry.register(
                "relay_events_in",
                "Events received from upstream",
                stats.events_in.clone(),
            );
            registry.register(
                "relay_events_out",
                "Events queued to subscribers",
                stats.events_out.clone(),
            );
            registry.register(
                "relay_lag_seconds",
                "End-to-end lag, now - committed_at, as events reach this relay",
                stats.lag.clone(),
            );
            registry.register(
                "relay_full_queue_disconnects",
                "Subscribers disconnected because their queue stayed full",
                stats.full.clone(),
            );
            registry.register(
                "relay_follows",
                "Live follow requests received, by subscriber service and dataset",
                stats.follows_by_service.clone(),
            );
        },
    );
}

#[cfg(test)]
#[path = "../../tests/unit/relays/metrics.rs"]
mod tests;
