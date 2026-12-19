//! Customer request-rate limits shared by every service (#102 / B-56).
//!
//! A service owns one [`Limiter`] and asks it about each authenticated request under a scope key it chooses: the tenant
//! of the API key at the Gateway, `{dataset}/{namespace}` at the write API. Each scope has its own token bucket.
//!
//! - **Policy.** Static `rate_limits = [{ service, key, rate, burst }]` in the binary's TOML: `rate` requests a second,
//!   up to `burst` back to back. A request is one call, whatever it carries: a bulk write counts once. A policy for the exact key beats one for `*`, which gives every other key a bucket of
//!   its own; a key with no policy is unlimited. A bad policy fails at startup ([`validate`]).
//! - **Accounting is local to the process.** Nothing is coordinated, so the effective limit is about the per-node limit
//!   times the number of nodes enforcing it, and there is no protocol to specify.
//! - **A full table.** The scope table forgets only buckets that would be full again. When it is full of buckets still
//!   in use, a new `*` scope's request is charged to one shared overflow bucket and counted in
//!   `rate_limit_failures{service}`: no live bucket is evicted, and filling the table never lifts the limit for new
//!   callers, which matters where strangers choose the key (a source address). A scope that later gets a bucket of its
//!   own starts from the overflow bucket's state rather than a full one. A key with a policy of its own always gets
//!   its own bucket.
//! - **Errors** are HTTP 429 with `Retry-After` ([`Limited::http`]) or gRPC `RESOURCE_EXHAUSTED` with `retry-after-ms`
//!   ([`Limited::status`]). Overload (a busy writer, a listener at its limit) shares those codes but never carries a
//!   retry-after.
//! - **Metrics** are `rate_limit_decisions{service,outcome}`. Which scope is limited goes to the log instead: a warning
//!   when a scope is limited, at most once a [`LOG_EVERY`] per scope.
//!
//! Separate from overload protection ([`crate::health::protection`]) and storage quotas.

use std::collections::BTreeMap;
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

/// `*` scopes one limiter tracks at most; keys with a policy of their own, bounded by the config, come on top.
pub const MAX_SCOPES: usize = 100_000;
/// How often a full scope table is swept for idle buckets at most.
const SWEEP: Duration = Duration::from_secs(1);
/// Metadata naming how long a gRPC caller should wait, in whole milliseconds.
pub const RETRY_AFTER_MS: &str = "retry-after-ms";
/// How often a scope's limiting is logged at most.
pub const LOG_EVERY: Duration = Duration::from_secs(60);
/// The largest `rate`: one token a nanosecond.
pub const MAX_RATE: u32 = 1_000_000_000;
/// The largest `burst`.
pub const MAX_BURST: u32 = 10_000_000;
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

/// Rejects a rate or burst of zero or above [`MAX_RATE`] or [`MAX_BURST`], an empty key, a service other than
/// `services`, and a repeated `{service, key}`.
pub fn validate(policies: &[Policy], services: &[&str]) -> Result<(), String> {
    let mut seen = std::collections::BTreeSet::new();
    for p in policies {
        if !services.contains(&p.service.as_str()) {
            return Err(format!(
                "rate_limits: unknown service {:?}; this binary enforces {services:?}",
                p.service
            ));
        }
        if p.key.is_empty()
            || !(1..=MAX_RATE).contains(&p.rate)
            || !(1..=MAX_BURST).contains(&p.burst)
        {
            return Err(format!(
                "rate_limits: {}/{:?} needs a nonempty key, a rate from 1 to {MAX_RATE} and a burst from 1 to \
                 {MAX_BURST}",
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
        if self.tokens.saturating_add(earned) >= burst {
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
        let seconds = self.retry_after.as_nanos().div_ceil(1_000_000_000).max(1);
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
            "Requests charged to the shared overflow bucket because the scope table was full",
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
    /// When this scope's limiting was last logged.
    logged: Option<Instant>,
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
    /// `*` scopes, at most `max_scopes` of them.
    scopes: BTreeMap<String, Scope>,
    /// Keys with a policy of their own, bounded by the config; never swept.
    exact: BTreeMap<String, Scope>,
    /// Shared by every new scope while the table is full; never forgotten.
    overflow: Option<Scope>,
    /// After a sweep of a full table the next waits until then, so a flood of new keys costs one sweep a [`SWEEP`]
    /// rather than one each.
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
        let exact = self.exact.get(key).copied();
        let Some(rule) = exact.or(self.any) else {
            return Ok(());
        };
        let now = monotonic_now();
        let mut table = self.table.lock().unwrap_or_else(|e| e.into_inner());
        let table = &mut *table;
        let full = exact.is_none()
            && !table.scopes.contains_key(key)
            && table.scopes.len() >= self.max_scopes
            && {
                if table.no_sweep_before.is_none_or(|at| now >= at) {
                    table
                        .scopes
                        .retain(|_, s| !s.bucket.idle(now, s.rule.burst, s.rule.refill));
                    table.no_sweep_before = Some(now + SWEEP);
                }
                table.scopes.len() >= self.max_scopes
            };
        // A `*` scope leaving the overflow keeps what it owes there.
        let start = table
            .overflow
            .as_ref()
            .filter(|_| exact.is_none())
            .map_or(Bucket::full(rule.burst, now), |o| o.bucket);
        let new = || Scope {
            rule,
            bucket: start,
            logged: None,
        };
        let scopes = if exact.is_some() {
            &mut table.exact
        } else {
            &mut table.scopes
        };
        let scope = if full {
            table.overflow.get_or_insert_with(new)
        } else if let Some(scope) = scopes.get_mut(key) {
            scope
        } else {
            scopes.entry(key.to_owned()).or_insert_with(new)
        };
        let result = scope.bucket.take(now, rule.burst, rule.refill);
        // ponytail: one line per limited scope a minute; a flood over many sources logs that many lines.
        let log = result.is_err() && scope.logged.is_none_or(|at| now >= at + LOG_EVERY);
        if log {
            scope.logged = Some(now);
        }
        if full {
            self.metrics
                .failures
                .get_or_create(&ServiceLabels {
                    service: self.service,
                })
                .inc();
        }
        self.count(if result.is_ok() { "allowed" } else { "limited" });
        if log {
            let scope = if full {
                "<overflow: scope table full>"
            } else {
                key
            };
            tracing::warn!(service = self.service, scope, "rate limit reached");
        }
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
