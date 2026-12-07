//! Customer-KV value caching (#126 / S-18) with frequency-gated admission (#86 / B-38). Cache misses read from the
//! namespace actor.
//!
//! Lifecycle (`kv.md` §16, memory only): a value is HOT while cached. Evicted or never admitted, it is WARM while the
//! frequency sketch still remembers its reads and COLD once decay forgets them. Under pressure a value is admitted only
//! if it has been read more often than the entry it would displace, so one-off reads and scans cannot flush the hot set.

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Mutex;
use std::time::Duration;

use bedrock_lib::admin::Admin;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use tokio::time::Instant;

use crate::namespaces::{self, CACHE_TTL_SECONDS};

/// A namespace may fill at most this fraction of the process value cache.
const SHARE: u64 = 8;
/// Counters in each of the sketch's four rows.
const ROW: usize = 1 << 14;
/// Reads between halvings of every sketch counter, so the sketch forgets old popularity.
// ponytail: fixed 64 KiB sketch for any budget; scale ROW with the entry count if large caches show worse admission.
const DECAY: u32 = (4 * ROW) as u32;

type Id = (String, Vec<u8>);

struct Cached {
    value: Vec<u8>,
    revision: u64,
    expires: Instant,
}

impl Cached {
    fn bytes(key: &Id, value: &[u8]) -> u64 {
        (key.0.len() + key.1.len() + value.len()) as u64
    }
}

/// Approximate read counts per key, kept after eviction and TTL expiry (a count-min sketch, as in TinyLFU).
struct Sketch {
    counts: Vec<u8>,
    reads: u32,
}

impl Sketch {
    fn slots(id: &Id) -> [usize; 4] {
        // `DefaultHasher::new` uses fixed keys, so admission is the same on every run.
        let mut hasher = DefaultHasher::new();
        id.hash(&mut hasher);
        let hash = hasher.finish();
        std::array::from_fn(|row| row * ROW + (hash >> (16 * row)) as usize % ROW)
    }

    fn touch(&mut self, id: &Id) {
        for slot in Self::slots(id) {
            self.counts[slot] = self.counts[slot].saturating_add(1);
        }
        self.reads += 1;
        if self.reads >= DECAY {
            self.reads = 0;
            for count in &mut self.counts {
                *count /= 2;
            }
        }
    }

    fn estimate(&self, id: &Id) -> u8 {
        Self::slots(id)
            .into_iter()
            .map(|slot| self.counts[slot])
            .min()
            .unwrap_or(0)
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Reason {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Lookup {
    result: &'static str,
}

/// Encoded values returned by the namespace actor, under one process-wide byte budget.
pub struct ValueCache {
    budget: u64,
    inner: Mutex<CacheState>,
    bytes: Gauge,
    lookups: Family<Lookup, Counter>,
    /// WARM or COLD → HOT.
    admitted: Counter,
    /// Stayed out: `frequency` (colder than the entry it would displace) or `share` (colder than its namespace's).
    rejected: Family<Reason, Counter>,
    /// HOT → WARM: `expired`, `pressure` (process budget) or `share` (namespace share).
    evicted: Family<Reason, Counter>,
}

struct CacheState {
    entries: lru::LruCache<Id, Cached>,
    total: u64,
    by_namespace: BTreeMap<String, u64>,
    sketch: Sketch,
}

impl CacheState {
    fn remove(&mut self, key: &Id) -> bool {
        let Some(cached) = self.entries.pop(key) else {
            return false;
        };
        let bytes = Cached::bytes(key, &cached.value);
        self.total -= bytes;
        let namespace = self
            .by_namespace
            .get_mut(&key.0)
            .expect("cached namespaces are counted");
        *namespace -= bytes;
        if *namespace == 0 {
            self.by_namespace.remove(&key.0);
        }
        true
    }
}

impl ValueCache {
    pub fn new(admin: &Admin, budget: u64) -> Self {
        let bytes = Gauge::default();
        admin.register(
            "kv_value_cache_bytes",
            "Bytes in the value cache",
            bytes.clone(),
        );
        let lookups = Family::default();
        admin.register(
            "kv_value_cache_lookups",
            "Value cache lookups by result",
            lookups.clone(),
        );
        let admitted = Counter::default();
        admin.register(
            "kv_value_cache_admitted",
            "Values admitted to the value cache",
            admitted.clone(),
        );
        let rejected = Family::default();
        admin.register(
            "kv_value_cache_rejected",
            "Values kept out of the value cache, by reason",
            rejected.clone(),
        );
        let evicted = Family::default();
        admin.register(
            "kv_value_cache_evicted",
            "Values evicted from the value cache, by reason",
            evicted.clone(),
        );
        ValueCache {
            budget,
            inner: Mutex::new(CacheState {
                entries: lru::LruCache::unbounded(),
                total: 0,
                by_namespace: BTreeMap::new(),
                sketch: Sketch {
                    counts: vec![0; 4 * ROW],
                    reads: 0,
                },
            }),
            bytes,
            lookups,
            admitted,
            rejected,
            evicted,
        }
    }

    fn evict(&self, state: &mut CacheState, key: &Id, reason: &'static str) {
        state.remove(key);
        self.evicted.get_or_create(&Reason { reason }).inc();
    }

    /// The cached value of `key` in `namespace` and its revision, if one is cached, unexpired and at least at
    /// `min_revision`. Absences are never cached, so a miss proves nothing. Every lookup counts as a read for admission.
    pub fn get(&self, namespace: &str, key: &[u8], min_revision: u64) -> Option<(Vec<u8>, u64)> {
        let mut state = self.inner.lock().unwrap();
        let id = (namespace.to_owned(), key.to_vec());
        state.sketch.touch(&id);
        let expired = state
            .entries
            .get(&id)
            .is_some_and(|cached| cached.expires <= bedrock_lib::monotonic_now());
        if expired {
            self.evict(&mut state, &id, "expired");
            self.bytes.set(state.total as i64);
        }
        let found = state
            .entries
            .peek(&id)
            .filter(|cached| cached.revision >= min_revision)
            .map(|cached| (cached.value.clone(), cached.revision));
        let result = if found.is_some() { "hit" } else { "miss" };
        self.lookups.get_or_create(&Lookup { result }).inc();
        found
    }

    /// TTL starts when the source fetch began, rather than when a delayed response arrives.
    /// Older revisions never replace newer ones. A newer revision replaces a cached key only when it fits its
    /// namespace's share of the byte budget and passes frequency checks for any additional eviction victims;
    /// otherwise, the resident revision remains.
    pub fn fill_at(
        &self,
        namespace: &str,
        key: &[u8],
        value: &[u8],
        revision: u64,
        started: Instant,
    ) {
        let now = bedrock_lib::monotonic_now();
        let mut expires = started + Duration::from_secs(CACHE_TTL_SECONDS.into());
        if let Ok(stored) = <bedrock_lib::kv::Stored as prost::Message>::decode(value)
            && stored.expiration != 0
        {
            let remaining = stored
                .expiration
                .saturating_mul(1000)
                .saturating_sub(namespaces::wall_ms());
            expires = expires.min(now + Duration::from_millis(remaining));
        }
        if expires <= now {
            return;
        }
        let id = (namespace.to_owned(), key.to_vec());
        let size = Cached::bytes(&id, value);
        let share = self.budget / SHARE;
        let mut state = self.inner.lock().unwrap();
        if state
            .entries
            .peek(&id)
            .is_some_and(|cached| cached.revision > revision)
        {
            return;
        }
        if size > share {
            self.rejected
                .get_or_create(&Reason { reason: "share" })
                .inc();
            return;
        }
        // Credit the resident's bytes during planning, but replace it only after admission succeeds.
        let resident_bytes = state
            .entries
            .peek(&id)
            .map_or(0, |cached| Cached::bytes(&id, &cached.value));
        let reads = state.sketch.estimate(&id);
        let admits = |state: &CacheState, victim: &Id| reads > state.sketch.estimate(victim);
        let used = |state: &CacheState| state.by_namespace.get(namespace).copied().unwrap_or(0);
        // Choose every victim first and evict only once the fill is admitted, so a rejected fill removes nothing.
        // Expired entries go first; the namespace's share frees its own least recently used entries, then the process
        // budget the least recently used of all.
        // ponytail: scans of the whole cache, only for a namespace at its share or a full cache; a per-namespace index
        // if it shows.
        let mut victims: Vec<(Id, &'static str)> = Vec::new();
        // Membership only; the victims vector determines eviction order.
        #[allow(clippy::disallowed_types)]
        let mut victim_ids = std::collections::HashSet::new();
        let (mut freed, mut freed_own) = (resident_bytes, resident_bytes);
        let mut reject = None;
        if used(&state) + size > share + freed_own {
            let own = |expired: bool| {
                state.entries.iter().rev().filter(move |(key, cached)| {
                    key.0 == namespace && (cached.expires <= now) == expired
                })
            };
            for (key, cached) in own(true).chain(own(false)) {
                if used(&state) + size <= share + freed_own {
                    break;
                }
                if key == &id {
                    continue;
                }
                let reason = if cached.expires <= now {
                    "expired"
                } else if admits(&state, key) {
                    "share"
                } else {
                    reject = Some("share");
                    break;
                };
                let bytes = Cached::bytes(key, &cached.value);
                (freed, freed_own) = (freed + bytes, freed_own + bytes);
                victim_ids.insert(key);
                victims.push((key.clone(), reason));
            }
        }
        if reject.is_none() {
            for (key, cached) in state.entries.iter().rev() {
                if state.total + size <= self.budget + freed {
                    break;
                }
                if key == &id || victim_ids.contains(key) {
                    continue;
                }
                let reason = if cached.expires <= now {
                    "expired"
                } else if admits(&state, key) {
                    "pressure"
                } else {
                    reject = Some("frequency");
                    break;
                };
                freed += Cached::bytes(key, &cached.value);
                victim_ids.insert(key);
                victims.push((key.clone(), reason));
            }
        }
        if let Some(reason) = reject {
            self.rejected.get_or_create(&Reason { reason }).inc();
            return;
        }
        state.remove(&id);
        for (victim, reason) in victims {
            self.evict(&mut state, &victim, reason);
        }
        state.total += size;
        *state.by_namespace.entry(namespace.to_owned()).or_default() += size;
        state.entries.put(
            id,
            Cached {
                value: value.to_vec(),
                revision,
                expires,
            },
        );
        self.admitted.inc();
        self.bytes.set(state.total as i64);
    }
}

#[cfg(test)]
#[path = "../tests/unit/storage.rs"]
mod tests;
