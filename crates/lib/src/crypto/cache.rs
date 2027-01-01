//! Bounded RAM-only LRU + TTL cache for unwrapped DEKs with single-flight coalescing.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::metrics::CryptoMetrics;
use super::{CryptoError, Dek, KeyVersion};

const DEFAULT_CAPACITY: usize = 4096;
const DEFAULT_TTL: Duration = Duration::from_secs(600);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DekCacheConfig {
    pub capacity: usize,
    pub ttl: Duration,
}

impl Default for DekCacheConfig {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_CAPACITY,
            ttl: DEFAULT_TTL,
        }
    }
}

/// Logical namespace separating cached DEKs that share `(tenant, region, version)` tuples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DekScope {
    Tenant,
    WorkerSecret,
    AnalyticsDataset,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct CacheKey {
    scope: DekScope,
    tenant: String,
    region: String,
    version: KeyVersion,
}

impl CacheKey {
    fn new(scope: DekScope, tenant: &str, region: &str, version: KeyVersion) -> Self {
        Self {
            scope,
            tenant: tenant.to_owned(),
            region: region.to_owned(),
            version,
        }
    }
}

struct CacheEntry {
    dek: Arc<Dek>,
    expires_at: Instant,
    inserted_tick: u64,
    last_used: u64,
}

type LoadResult = Result<Arc<Dek>, CryptoError>;
type LoadSender = Arc<watch::Sender<Option<LoadResult>>>;

struct InFlight {
    id: u64,
    tx: LoadSender,
}

#[derive(Default)]
struct CacheState {
    entries: BTreeMap<CacheKey, CacheEntry>,
    order: BTreeMap<u64, CacheKey>,
    expiry: BTreeMap<(Instant, u64), CacheKey>,
    next_tick: u64,
    next_load_id: u64,
    inflight: BTreeMap<CacheKey, InFlight>,
}

impl CacheState {
    fn take_tick(&mut self) -> u64 {
        let tick = self.next_tick;
        self.next_tick += 1;
        tick
    }

    fn take_load_id(&mut self) -> u64 {
        let id = self.next_load_id;
        self.next_load_id += 1;
        id
    }

    fn remove_key(&mut self, key: &CacheKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&entry.last_used);
            self.expiry.remove(&(entry.expires_at, entry.inserted_tick));
        }
    }

    fn purge_expired(&mut self, now: Instant) {
        while let Some((&(expires_at, _), _)) = self.expiry.first_key_value() {
            if expires_at > now {
                break;
            }
            let Some((_, key)) = self.expiry.pop_first() else {
                break;
            };
            if let Some(entry) = self.entries.remove(&key) {
                self.order.remove(&entry.last_used);
            }
        }
    }

    fn get_live(&mut self, key: &CacheKey, now: Instant) -> Option<Arc<Dek>> {
        self.purge_expired(now);
        let entry = self.entries.get_mut(key)?;
        let tick = self.next_tick;
        self.next_tick += 1;
        let old_tick = entry.last_used;
        entry.last_used = tick;
        let dek = entry.dek.clone();
        self.order.remove(&old_tick);
        self.order.insert(tick, key.clone());
        Some(dek)
    }

    fn insert_entry(&mut self, config: DekCacheConfig, key: CacheKey, dek: Arc<Dek>, now: Instant) {
        if config.capacity == 0 || config.ttl.is_zero() {
            return;
        }
        self.purge_expired(now);
        self.remove_key(&key);
        let Some(expires_at) = now.checked_add(config.ttl) else {
            return;
        };
        while self.entries.len() >= config.capacity {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            if let Some(entry) = self.entries.remove(&oldest) {
                self.expiry.remove(&(entry.expires_at, entry.inserted_tick));
            }
        }
        let tick = self.take_tick();
        self.order.insert(tick, key.clone());
        self.expiry.insert((expires_at, tick), key.clone());
        self.entries.insert(
            key,
            CacheEntry {
                dek,
                expires_at,
                inserted_tick: tick,
                last_used: tick,
            },
        );
    }
}

struct LeaderGuard<'a> {
    state: &'a Mutex<CacheState>,
    key: CacheKey,
    load_id: u64,
    completed: bool,
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .inflight
            .get(&self.key)
            .is_some_and(|slot| slot.id == self.load_id)
        {
            state.inflight.remove(&self.key);
        }
    }
}

enum Lookup {
    Hit(Arc<Dek>),
    Wait(watch::Receiver<Option<LoadResult>>),
    Lead { load_id: u64, tx: LoadSender },
}

/// Bounded in-memory cache of unwrapped [`Dek`]s keyed by `(scope, tenant, region, version)`.
///
/// Entries live only in RAM (never written to disk), expire after `config.ttl`, and are evicted
/// in LRU order when `config.capacity` is exceeded. Concurrent misses for the same key coalesce
/// onto a single `loader` call; eviction during an in-flight load prevents that stale generation
/// from populating the cache.
pub struct DekCache {
    config: DekCacheConfig,
    state: Mutex<CacheState>,
    metrics: Option<Arc<CryptoMetrics>>,
}

impl Default for DekCache {
    fn default() -> Self {
        Self::new(DekCacheConfig::default())
    }
}

impl DekCache {
    pub fn new(config: DekCacheConfig) -> Self {
        Self {
            config,
            state: Mutex::new(CacheState::default()),
            metrics: None,
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<CryptoMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn get(&self, tenant: &str, region: &str, version: KeyVersion) -> Option<Arc<Dek>> {
        self.get_scoped(DekScope::Tenant, tenant, region, version)
    }

    pub fn get_scoped(
        &self,
        scope: DekScope,
        tenant: &str,
        region: &str,
        version: KeyVersion,
    ) -> Option<Arc<Dek>> {
        let key = CacheKey::new(scope, tenant, region, version);
        let now = crate::monotonic_now();
        self.state.lock().unwrap().get_live(&key, now)
    }

    pub fn insert(&self, tenant: &str, region: &str, version: KeyVersion, dek: Dek) -> Arc<Dek> {
        self.insert_scoped(DekScope::Tenant, tenant, region, version, dek)
    }

    pub fn insert_scoped(
        &self,
        scope: DekScope,
        tenant: &str,
        region: &str,
        version: KeyVersion,
        dek: Dek,
    ) -> Arc<Dek> {
        let key = CacheKey::new(scope, tenant, region, version);
        let arc = Arc::new(dek);
        let now = crate::monotonic_now();
        self.state
            .lock()
            .unwrap()
            .insert_entry(self.config, key, arc.clone(), now);
        arc
    }

    /// Returns a cached DEK or runs `loader` once across concurrent misses for `(tenant, region, version)`.
    pub async fn get_or_load<F, Fut>(
        &self,
        tenant: &str,
        region: &str,
        version: KeyVersion,
        provider_label: &'static str,
        loader: F,
    ) -> Result<Arc<Dek>, CryptoError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Dek, CryptoError>>,
    {
        self.get_or_load_scoped(
            DekScope::Tenant,
            tenant,
            region,
            version,
            provider_label,
            loader,
        )
        .await
    }

    /// Returns a cached DEK or runs `loader` once across concurrent misses for `(scope, tenant, region, version)`.
    pub async fn get_or_load_scoped<F, Fut>(
        &self,
        scope: DekScope,
        tenant: &str,
        region: &str,
        version: KeyVersion,
        provider_label: &'static str,
        loader: F,
    ) -> Result<Arc<Dek>, CryptoError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Dek, CryptoError>>,
    {
        let key = CacheKey::new(scope, tenant, region, version);
        let mut loader = Some(loader);
        let mut counted_miss = false;

        loop {
            let lookup = {
                let mut state = self.state.lock().unwrap();
                let now = crate::monotonic_now();
                if let Some(dek) = state.get_live(&key, now) {
                    Lookup::Hit(dek)
                } else if let Some(slot) = state.inflight.get(&key) {
                    Lookup::Wait(slot.tx.subscribe())
                } else {
                    let load_id = state.take_load_id();
                    let (tx, _rx) = watch::channel(None);
                    let tx = Arc::new(tx);
                    state.inflight.insert(
                        key.clone(),
                        InFlight {
                            id: load_id,
                            tx: tx.clone(),
                        },
                    );
                    Lookup::Lead { load_id, tx }
                }
            };

            match lookup {
                Lookup::Hit(dek) => {
                    if !counted_miss && let Some(metrics) = &self.metrics {
                        metrics.record_cache_hit(provider_label);
                    }
                    return Ok(dek);
                }
                Lookup::Wait(mut rx) => {
                    if !counted_miss {
                        counted_miss = true;
                        if let Some(metrics) = &self.metrics {
                            metrics.record_cache_miss(provider_label);
                        }
                    }
                    loop {
                        match rx.changed().await {
                            Ok(()) => {
                                if let Some(res) = rx.borrow_and_update().clone() {
                                    return res;
                                }
                            }
                            // Leader was cancelled/dropped before publishing; retry to elect a new leader.
                            Err(_) => {
                                if loader.is_none() {
                                    return Err(CryptoError::Unavailable(
                                        "DEK load cancelled before completion".into(),
                                    ));
                                }
                                break;
                            }
                        }
                    }
                }
                Lookup::Lead { load_id, tx } => {
                    let mut guard = LeaderGuard {
                        state: &self.state,
                        key: key.clone(),
                        load_id,
                        completed: false,
                    };
                    if !counted_miss && let Some(metrics) = &self.metrics {
                        metrics.record_cache_miss(provider_label);
                    }
                    let run = loader.take().expect("leader runs loader at most once");
                    let started = crate::monotonic_now();
                    let loaded = run().await;
                    let elapsed = crate::monotonic_now()
                        .saturating_duration_since(started)
                        .as_secs_f64();

                    if let Some(metrics) = &self.metrics {
                        match &loaded {
                            Ok(_) => metrics.record_unwrap(provider_label, "ok", elapsed),
                            Err(err) => {
                                let outcome = err.outcome_label();
                                metrics.record_unwrap(provider_label, outcome, elapsed);
                                metrics.record_kms_error(provider_label, outcome);
                            }
                        }
                    }

                    let result = {
                        let mut state = self.state.lock().unwrap();
                        let still_current = state
                            .inflight
                            .get(&key)
                            .is_some_and(|slot| slot.id == load_id);
                        guard.completed = true;
                        if !still_current {
                            // Eviction invalidated this generation while the load was in flight;
                            // never repopulate the cache with a stale or revoked DEK.
                            tx.borrow().clone().unwrap_or_else(|| {
                                Err(CryptoError::Unavailable(
                                    "DEK cache evicted during load".into(),
                                ))
                            })
                        } else {
                            state.inflight.remove(&key);
                            let res = match loaded {
                                Ok(dek) => {
                                    let arc = Arc::new(dek);
                                    let now = crate::monotonic_now();
                                    state.insert_entry(self.config, key, arc.clone(), now);
                                    Ok(arc)
                                }
                                Err(err) => Err(err),
                            };
                            tx.send_replace(Some(res.clone()));
                            res
                        }
                    };
                    return result;
                }
            }
        }
    }

    /// Evicts all cached [`DekScope::Tenant`] entries for `(tenant, region)`, any
    /// [`DekScope::WorkerSecret`] or [`DekScope::AnalyticsDataset`] entries for that tenant and
    /// region, and invalidates in-flight loads.
    pub fn evict_tenant_region(&self, tenant: &str, region: &str) {
        self.evict_scoped(DekScope::Tenant, tenant, region);
        let worker_prefix = format!("worker:{}:{tenant}:", tenant.len());
        let analytics_prefix = format!("analytics:{}:{tenant}:", tenant.len());
        let matches = |k: &CacheKey| {
            k.region == region
                && ((k.scope == DekScope::WorkerSecret && k.tenant.starts_with(&worker_prefix))
                    || (k.scope == DekScope::AnalyticsDataset
                        && k.tenant.starts_with(&analytics_prefix)))
        };
        let mut state = self.state.lock().unwrap();
        let cached: Vec<CacheKey> = state
            .entries
            .keys()
            .filter(|k| matches(k))
            .cloned()
            .collect();
        for key in cached {
            state.remove_key(&key);
        }
        let inflight: Vec<CacheKey> = state
            .inflight
            .keys()
            .filter(|k| matches(k))
            .cloned()
            .collect();
        for key in inflight {
            if let Some(slot) = state.inflight.remove(&key) {
                slot.tx.send_replace(Some(Err(CryptoError::Revoked {
                    tenant: tenant.to_owned(),
                    region: region.to_owned(),
                })));
            }
        }
    }

    /// Evicts all cached entries for `(scope, tenant, region)` and invalidates any in-flight loads for it.
    pub fn evict_scoped(&self, scope: DekScope, tenant: &str, region: &str) {
        let mut state = self.state.lock().unwrap();
        let cached: Vec<CacheKey> = state
            .entries
            .keys()
            .filter(|k| k.scope == scope && k.tenant == tenant && k.region == region)
            .cloned()
            .collect();
        for key in cached {
            state.remove_key(&key);
        }
        let inflight: Vec<CacheKey> = state
            .inflight
            .keys()
            .filter(|k| k.scope == scope && k.tenant == tenant && k.region == region)
            .cloned()
            .collect();
        for key in inflight {
            if let Some(slot) = state.inflight.remove(&key) {
                slot.tx.send_replace(Some(Err(CryptoError::Revoked {
                    tenant: tenant.to_owned(),
                    region: region.to_owned(),
                })));
            }
        }
    }

    pub fn len(&self) -> usize {
        let mut state = self.state.lock().unwrap();
        state.purge_expired(crate::monotonic_now());
        state.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
