//! Customer request-rate limits shared by every service (#102 / B-56).
//!
//! A service owns one [`Limiter`] and asks it about each authenticated request under a scope key it chooses: the tenant
//! of the API key at the Gateway, `{dataset}/{namespace}` at the write API. Each scope has its own token bucket.
//!
//! - **Policy.** Static `rate_limits = [{ service, key, rate, burst }]` in the binary's TOML: `rate` requests a second,
//!   up to `burst` back to back. A policy for the exact key beats one for `*`, which gives every other key a bucket of
//!   its own; a key with no policy is unlimited. A bad policy fails at startup ([`validate`]).
//! - **Accounting is local to the process.** Nothing is coordinated, so the effective limit is about the per-node limit
//!   times the number of nodes enforcing it, and there is no protocol to specify.
//! - **Fail open.** When the scope table is full of buckets still in use, the request is allowed and counted in
//!   `rate_limit_failures{service}`, rather than evicting a live bucket or rejecting a caller who is within its limit.
//! - **Errors** are HTTP 429 with `Retry-After` ([`Limited::http`]) or gRPC `RESOURCE_EXHAUSTED` with `retry-after-ms`
//!   ([`Limited::status`]). Overload (a busy writer, a listener at its limit) shares those codes but never carries a
//!   retry-after.
//! - **Metrics** are `rate_limit_decisions{service,outcome}`; per-scope detail is [`Limiter::introspect`].
//!
//! Separate from overload protection ([`crate::health::protection`]) and storage quotas.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Mutex;
use std::time::Duration;

use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use serde::Deserialize;
use tokio::time::Instant;

use crate::admin::Admin;
use crate::monotonic_now;

/// Scopes one limiter tracks at most.
pub const MAX_SCOPES: usize = 100_000;
/// How often a full scope table is swept for idle buckets at most.
const SWEEP: Duration = Duration::from_secs(1);
/// Metadata naming how long a gRPC caller should wait, in whole milliseconds.
pub const RETRY_AFTER_MS: &str = "retry-after-ms";
/// Scopes [`Limiter::introspect`] lists.
pub const TOP: usize = 20;
/// Key of a policy that applies to every key without one of its own.
pub const ANY: &str = "*";

/// One entry of `rate_limits`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub service: String,
    /// An exact scope key, or [`ANY`].
    pub key: String,
    /// Requests a second.
    pub rate: u32,
    /// Requests allowed back to back.
    pub burst: u32,
}

/// Rejects a zero rate or burst, an empty key, a service other than `services`, and a repeated `{service, key}`.
pub fn validate(policies: &[Policy], services: &[&str]) -> Result<(), String> {
    let mut seen = std::collections::BTreeSet::new();
    for p in policies {
        if !services.contains(&p.service.as_str()) {
            return Err(format!(
                "rate_limits: unknown service {:?}; this binary enforces {services:?}",
                p.service
            ));
        }
        if p.key.is_empty() || p.rate == 0 || p.burst == 0 {
            return Err(format!(
                "rate_limits: {}/{:?} needs a nonempty key and positive rate and burst",
                p.service, p.key
            ));
        }
        if !seen.insert((&p.service, &p.key)) {
            return Err(format!(
                "rate_limits: {}/{:?} is listed twice",
                p.service, p.key
            ));
        }
    }
    Ok(())
}

/// A token bucket: `burst` tokens, refilled one every `refill`.
#[derive(Debug, Clone, Copy)]
pub struct Bucket {
    tokens: u32,
    refilled: Instant,
}

impl Bucket {
    pub fn full(burst: u32, now: Instant) -> Self {
        Bucket {
            tokens: burst,
            refilled: now,
        }
    }

    /// Takes a token, or returns how long until the next one is earned.
    pub fn take(&mut self, now: Instant, burst: u32, refill: Duration) -> Result<(), Duration> {
        let refill = refill.max(Duration::from_nanos(1));
        let earned = (now.duration_since(self.refilled).as_nanos() / refill.as_nanos())
            .min(u128::from(burst)) as u32;
        if self.tokens + earned >= burst {
            self.tokens = burst;
            self.refilled = now;
        } else {
            self.tokens += earned;
            self.refilled += refill * earned;
        }
        match self.tokens.checked_sub(1) {
            Some(left) => {
                self.tokens = left;
                Ok(())
            }
            None => Err((self.refilled + refill).saturating_duration_since(now)),
        }
    }

    /// Whether the bucket would be full by `now`, so forgetting it changes no decision.
    fn idle(&self, now: Instant, burst: u32, refill: Duration) -> bool {
        self.tokens >= burst || now.duration_since(self.refilled) >= refill.saturating_mul(burst)
    }
}

/// A request over its scope's limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limited {
    pub retry_after: Duration,
}

impl Limited {
    /// 429 with `Retry-After` in whole seconds, rounded up.
    pub fn http(&self) -> (StatusCode, HeaderMap, String) {
        let seconds = self.retry_after.as_millis().div_ceil(1000).max(1);
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, HeaderValue::from(seconds as u64));
        (
            StatusCode::TOO_MANY_REQUESTS,
            headers,
            "rate limit exceeded".into(),
        )
    }

    /// `RESOURCE_EXHAUSTED` with [`RETRY_AFTER_MS`], rounded up.
    pub fn status(&self) -> tonic::Status {
        let mut status = tonic::Status::resource_exhausted("rate limit exceeded");
        let ms = self.retry_after.as_nanos().div_ceil(1_000_000).max(1);
        status
            .metadata_mut()
            .insert(RETRY_AFTER_MS, ms.to_string().parse().expect("digits"));
        status
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DecisionLabels {
    service: &'static str,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ServiceLabels {
    service: &'static str,
}

/// One process's rate-limit metrics, shared by its limiters.
#[derive(Clone)]
pub struct Metrics {
    decisions: Family<DecisionLabels, Counter>,
    failures: Family<ServiceLabels, Counter>,
}

impl Metrics {
    pub fn new(admin: &Admin) -> Self {
        let metrics = Metrics {
            decisions: Family::default(),
            failures: Family::default(),
        };
        admin.register(
            "rate_limit_decisions",
            "Rate-limited requests by service and outcome (allowed or limited)",
            metrics.decisions.clone(),
        );
        admin.register(
            "rate_limit_failures",
            "Requests allowed without a decision because the scope table was full",
            metrics.failures.clone(),
        );
        metrics
    }
}

#[derive(Debug, Clone, Copy)]
struct Rule {
    burst: u32,
    refill: Duration,
}

struct Scope {
    rule: Rule,
    bucket: Bucket,
    allowed: u64,
    limited: u64,
}

/// One service's limits.
pub struct Limiter {
    service: &'static str,
    exact: BTreeMap<String, Rule>,
    any: Option<Rule>,
    max_scopes: usize,
    table: Mutex<Table>,
    metrics: Metrics,
}

#[derive(Default)]
struct Table {
    scopes: BTreeMap<String, Scope>,
    /// After a sweep of a full table freed nothing, the next waits until then, so a flood of new keys costs one sweep
    /// a [`SWEEP`] rather than one each.
    no_sweep_before: Option<Instant>,
}

impl Limiter {
    /// `service`'s entries of `policies`, which [`validate`] has accepted.
    pub fn new(metrics: &Metrics, service: &'static str, policies: &[Policy]) -> Self {
        Self::with_capacity(metrics, service, policies, MAX_SCOPES)
    }

    pub fn with_capacity(
        metrics: &Metrics,
        service: &'static str,
        policies: &[Policy],
        max_scopes: usize,
    ) -> Self {
        let mut exact = BTreeMap::new();
        let mut any = None;
        for p in policies.iter().filter(|p| p.service == service) {
            let rule = Rule {
                burst: p.burst,
                refill: Duration::from_secs(1) / p.rate.max(1),
            };
            if p.key == ANY {
                any = Some(rule);
            } else {
                exact.insert(p.key.clone(), rule);
            }
        }
        Limiter {
            service,
            exact,
            any,
            max_scopes,
            table: Mutex::default(),
            metrics: metrics.clone(),
        }
    }

    /// Admits one request in scope `key`, or says how long to wait. Scope by something a caller cannot choose freely:
    /// an authenticated identity, or a source address.
    pub fn check(&self, key: &str) -> Result<(), Limited> {
        let Some(rule) = self.exact.get(key).or(self.any.as_ref()).copied() else {
            return Ok(());
        };
        let now = monotonic_now();
        let mut table = self.table.lock().unwrap_or_else(|e| e.into_inner());
        if !table.scopes.contains_key(key) && table.scopes.len() >= self.max_scopes {
            if table.no_sweep_before.is_none_or(|at| now >= at) {
                table
                    .scopes
                    .retain(|_, s| !s.bucket.idle(now, s.rule.burst, s.rule.refill));
                table.no_sweep_before =
                    (table.scopes.len() >= self.max_scopes).then_some(now + SWEEP);
            }
            if table.scopes.len() >= self.max_scopes {
                drop(table);
                self.metrics
                    .failures
                    .get_or_create(&ServiceLabels {
                        service: self.service,
                    })
                    .inc();
                self.count("allowed");
                return Ok(());
            }
        }
        let scope = match table.scopes.entry(key.to_owned()) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => e.insert(Scope {
                rule,
                bucket: Bucket::full(rule.burst, now),
                allowed: 0,
                limited: 0,
            }),
        };
        let result = scope.bucket.take(now, rule.burst, rule.refill);
        match result {
            Ok(()) => scope.allowed += 1,
            Err(_) => scope.limited += 1,
        }
        drop(table);
        self.count(if result.is_ok() { "allowed" } else { "limited" });
        result.map_err(|retry_after| Limited { retry_after })
    }

    fn count(&self, outcome: &'static str) {
        self.metrics
            .decisions
            .get_or_create(&DecisionLabels {
                service: self.service,
                outcome,
            })
            .inc();
    }

    /// `/introspect/rate_limits`: the [`TOP`] scopes with the most limited requests, ties by key, and the scope count.
    /// Counts reset when an idle scope is forgotten.
    pub fn introspect(&self) -> serde_json::Value {
        let table = self.table.lock().unwrap_or_else(|e| e.into_inner());
        let scopes = &table.scopes;
        let mut ranked: Vec<_> = scopes.iter().collect();
        ranked.sort_by(|a, b| b.1.limited.cmp(&a.1.limited).then(a.0.cmp(b.0)));
        let top: Vec<_> = ranked
            .into_iter()
            .take(TOP)
            .map(|(key, s)| serde_json::json!({ "key": key, "allowed": s.allowed, "limited": s.limited }))
            .collect();
        serde_json::json!({ "service": self.service, "scopes": scopes.len(), "top": top })
    }
}

/// The contract every integration meets, run by each integration's tests.
#[cfg(any(test, feature = "test-support"))]
pub mod contract {
    use std::future::Future;
    use std::time::Duration;

    use super::{ANY, Policy};

    /// Two requests back to back and one a second for every key of `service`.
    pub fn policies(service: &str) -> Vec<Policy> {
        vec![Policy {
            service: service.into(),
            key: ANY.into(),
            rate: 1,
            burst: 2,
        }]
    }

    /// `send(key)` makes one authenticated request in scope `key` through an integration configured with
    /// [`policies`], answering `None` when it was served and the retry-after when it was rate-limited.
    pub async fn check<F, Fut>(mut send: F)
    where
        F: FnMut(&'static str) -> Fut,
        Fut: Future<Output = Option<Duration>>,
    {
        assert_eq!(send("a").await, None);
        assert_eq!(send("a").await, None);
        let wait = send("a").await.expect("a third request at once is limited");
        assert!(
            wait > Duration::ZERO && wait <= Duration::from_secs(1),
            "{wait:?}"
        );
        assert_eq!(send("b").await, None, "scopes are isolated");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(send("a").await, None, "a token is earned every second");
        assert!(send("a").await.is_some());
    }
}

#[cfg(test)]
#[path = "../tests/unit/ratelimit.rs"]
mod tests;
