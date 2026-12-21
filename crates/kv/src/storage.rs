//! Customer-KV value caching (#126 / S-18) with frequency-gated admission (#86 / B-38). Cache misses read from the
//! namespace actor.
//!
//! Lifecycle (`kv.md` §16, memory only): a value is HOT while cached. Evicted or never admitted, it is WARM while the
//! frequency sketch still remembers its reads and COLD once decay forgets them. Under pressure a value is admitted only
//! if it has been read more often than the entry it would displace, so one-off reads and scans cannot flush the hot set.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use axum::body::Bytes;
use bedrock_lib::admin::Admin;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use tokio::time::Instant;

use crate::namespaces::CACHE_TTL_SECONDS;

/// A namespace may fill at most this fraction of the process value cache.
const SHARE: u64 = 8;
/// Counters in each of the sketch's four rows.
const ROW: usize = 1 << 14;
/// Reads between halvings of every sketch counter, so the sketch forgets old popularity.
// ponytail: fixed 64 KiB sketch for any budget; scale ROW with the entry count if large caches show worse admission.
const DECAY: u32 = (4 * ROW) as u32;

#[cfg(test)]
type Id = (String, Vec<u8>);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CacheKey {
    namespace: String,
    key: Vec<u8>,
}

trait Key {
    fn parts(&self) -> (&str, &[u8]);
}

impl Key for CacheKey {
    fn parts(&self) -> (&str, &[u8]) {
        (&self.namespace, &self.key)
    }
}

struct KeyRef<'a>(&'a str, &'a [u8]);

impl Key for KeyRef<'_> {
    fn parts(&self) -> (&str, &[u8]) {
        (self.0, self.1)
    }
}

impl<'a> Borrow<dyn Key + 'a> for CacheKey {
    fn borrow(&self) -> &(dyn Key + 'a) {
        self
    }
}

impl PartialEq for dyn Key + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn Key + '_ {}

impl Hash for dyn Key + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let (namespace, key) = self.parts();
        namespace.hash(state);
        key.hash(state);
    }
}

#[derive(Clone, Copy, Default)]
struct List {
    head: Option<usize>,
    tail: Option<usize>,
}

#[derive(Clone, Copy, Default)]
struct Links {
    prev: Option<usize>,
    next: Option<usize>,
}

struct Entry {
    key: CacheKey,
    value: Bytes,
    revision: u64,
    expiration: u64,
    expires: Instant,
    bytes: u64,
    ns_id: usize,
    global: Links,
    ns: Links,
    mark: u64,
}

#[derive(Default)]
struct NsSlot {
    lru: List,
    earliest_expires: Option<Instant>,
}

fn entry_bytes(namespace: &str, key: &[u8], value: &[u8]) -> u64 {
    (namespace.len() + key.len() + value.len()) as u64
}

/// Approximate read counts per key, kept after eviction and TTL expiry (a count-min sketch, as in TinyLFU).
struct Sketch {
    counts: Vec<u8>,
    reads: u32,
}

impl Sketch {
    fn slots(namespace: &str, key: &[u8]) -> [usize; 4] {
        // `DefaultHasher::new` uses fixed keys, so admission is the same on every run.
        let mut hasher = DefaultHasher::new();
        namespace.hash(&mut hasher);
        key.hash(&mut hasher);
        let hash = hasher.finish();
        std::array::from_fn(|row| row * ROW + (hash >> (16 * row)) as usize % ROW)
    }

    fn touch(&mut self, namespace: &str, key: &[u8]) {
        for slot in Self::slots(namespace, key) {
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

    fn estimate(&self, namespace: &str, key: &[u8]) -> u8 {
        Self::slots(namespace, key)
            .into_iter()
            .map(|slot| self.counts[slot])
            .min()
            .unwrap_or(0)
    }
}

#[cfg(test)]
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
    hits: Counter,
    misses: Counter,
    #[cfg(test)]
    admitted: Counter,
    #[cfg(test)]
    rejected: Family<Reason, Counter>,
    #[cfg(test)]
    evicted: Family<Reason, Counter>,
}

struct CacheState {
    // Point lookup only; iteration order never affects eviction or output.
    #[allow(clippy::disallowed_types)]
    index: std::collections::HashMap<CacheKey, usize>,
    nodes: Vec<Option<Entry>>,
    free: Vec<usize>,
    global_lru: List,
    ns_ids: BTreeMap<String, usize>,
    ns_slots: Vec<NsSlot>,
    ns_free: Vec<usize>,
    total: u64,
    by_namespace: BTreeMap<String, u64>,
    sketch: Sketch,
    plan_gen: u64,
}

impl CacheState {
    fn push_front_global(&mut self, idx: usize) {
        let old_head = self.global_lru.head;
        let node = self.nodes[idx].as_mut().unwrap();
        node.global = Links {
            prev: None,
            next: old_head,
        };
        if let Some(head) = old_head {
            self.nodes[head].as_mut().unwrap().global.prev = Some(idx);
        } else {
            self.global_lru.tail = Some(idx);
        }
        self.global_lru.head = Some(idx);
    }

    fn unlink_global(&mut self, idx: usize) {
        let links = self.nodes[idx].as_mut().unwrap().global;
        if let Some(prev) = links.prev {
            self.nodes[prev].as_mut().unwrap().global.next = links.next;
        } else {
            self.global_lru.head = links.next;
        }
        if let Some(next) = links.next {
            self.nodes[next].as_mut().unwrap().global.prev = links.prev;
        } else {
            self.global_lru.tail = links.prev;
        }
        self.nodes[idx].as_mut().unwrap().global = Links::default();
    }

    fn promote_global(&mut self, idx: usize) {
        if self.global_lru.head == Some(idx) {
            return;
        }
        self.unlink_global(idx);
        self.push_front_global(idx);
    }

    fn push_front_ns(&mut self, ns_id: usize, idx: usize) {
        let old_head = self.ns_slots[ns_id].lru.head;
        let node = self.nodes[idx].as_mut().unwrap();
        node.ns = Links {
            prev: None,
            next: old_head,
        };
        if let Some(head) = old_head {
            self.nodes[head].as_mut().unwrap().ns.prev = Some(idx);
        } else {
            self.ns_slots[ns_id].lru.tail = Some(idx);
        }
        self.ns_slots[ns_id].lru.head = Some(idx);
    }

    fn unlink_ns(&mut self, ns_id: usize, idx: usize) {
        let links = self.nodes[idx].as_mut().unwrap().ns;
        if let Some(prev) = links.prev {
            self.nodes[prev].as_mut().unwrap().ns.next = links.next;
        } else {
            self.ns_slots[ns_id].lru.head = links.next;
        }
        if let Some(next) = links.next {
            self.nodes[next].as_mut().unwrap().ns.prev = links.prev;
        } else {
            self.ns_slots[ns_id].lru.tail = links.prev;
        }
        self.nodes[idx].as_mut().unwrap().ns = Links::default();
    }

    fn promote_ns(&mut self, ns_id: usize, idx: usize) {
        if self.ns_slots[ns_id].lru.head == Some(idx) {
            return;
        }
        self.unlink_ns(ns_id, idx);
        self.push_front_ns(ns_id, idx);
    }

    fn ns_id_or_insert(&mut self, namespace: &str) -> usize {
        if let Some(&id) = self.ns_ids.get(namespace) {
            return id;
        }
        let id = if let Some(id) = self.ns_free.pop() {
            self.ns_slots[id] = NsSlot::default();
            id
        } else {
            let id = self.ns_slots.len();
            self.ns_slots.push(NsSlot::default());
            id
        };
        self.ns_ids.insert(namespace.to_owned(), id);
        id
    }

    fn remove_idx(&mut self, idx: usize) {
        let ns_id = self.nodes[idx].as_ref().unwrap().ns_id;
        self.unlink_global(idx);
        self.unlink_ns(ns_id, idx);
        let entry = self.nodes[idx].take().unwrap();
        self.free.push(idx);
        self.index.remove(&entry.key);
        self.total -= entry.bytes;
        let namespace = self
            .by_namespace
            .get_mut(&entry.key.namespace)
            .expect("cached namespaces are counted");
        *namespace -= entry.bytes;
        if *namespace == 0 {
            self.by_namespace.remove(&entry.key.namespace);
            self.ns_ids.remove(&entry.key.namespace);
            self.ns_slots[ns_id] = NsSlot::default();
            self.ns_free.push(ns_id);
        }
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
        let lookups: Family<Lookup, Counter> = Family::default();
        let hits = lookups.get_or_create(&Lookup { result: "hit" }).clone();
        let misses = lookups.get_or_create(&Lookup { result: "miss" }).clone();
        admin.register(
            "kv_value_cache_lookups",
            "Value cache lookups by result",
            lookups,
        );
        ValueCache {
            budget,
            inner: Mutex::new(CacheState {
                #[allow(clippy::disallowed_types)]
                index: std::collections::HashMap::new(),
                nodes: Vec::new(),
                free: Vec::new(),
                global_lru: List::default(),
                ns_ids: BTreeMap::new(),
                ns_slots: Vec::new(),
                ns_free: Vec::new(),
                total: 0,
                by_namespace: BTreeMap::new(),
                sketch: Sketch {
                    counts: vec![0; 4 * ROW],
                    reads: 0,
                },
                plan_gen: 0,
            }),
            bytes,
            hits,
            misses,
            #[cfg(test)]
            admitted: Counter::default(),
            #[cfg(test)]
            rejected: Family::default(),
            #[cfg(test)]
            evicted: Family::default(),
        }
    }

    fn evict_idx(&self, state: &mut CacheState, idx: usize, reason: &'static str) {
        state.remove_idx(idx);
        #[cfg(test)]
        self.evicted.get_or_create(&Reason { reason }).inc();
        #[cfg(not(test))]
        let _ = reason;
    }

    fn reject(&self, reason: &'static str) {
        #[cfg(test)]
        self.rejected.get_or_create(&Reason { reason }).inc();
        #[cfg(not(test))]
        let _ = reason;
    }

    /// The cached value of `key` in `namespace` and its revision, if one is cached, unexpired and at least at
    /// `min_revision`. Absences are never cached, so a miss proves nothing. Every lookup counts as a read for admission.
    pub fn get(&self, namespace: &str, key: &[u8], min_revision: u64) -> Option<(Bytes, u64)> {
        self.get_with_expiration(namespace, key, min_revision)
            .map(|(value, revision, _)| (value, revision))
    }

    /// Like [`ValueCache::get`], also returning the stored KV expiration timestamp (unix seconds, 0 = none).
    pub(crate) fn get_with_expiration(
        &self,
        namespace: &str,
        key: &[u8],
        min_revision: u64,
    ) -> Option<(Bytes, u64, u64)> {
        let found = {
            let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            state.sketch.touch(namespace, key);
            let key_ref: &dyn Key = &KeyRef(namespace, key);
            if let Some(&idx) = state.index.get(key_ref) {
                let expired =
                    state.nodes[idx].as_ref().unwrap().expires <= bedrock_lib::monotonic_now();
                if expired {
                    self.evict_idx(&mut state, idx, "expired");
                    self.bytes.set(state.total as i64);
                    None
                } else {
                    let ns_id = state.nodes[idx].as_ref().unwrap().ns_id;
                    state.promote_global(idx);
                    state.promote_ns(ns_id, idx);
                    let entry = state.nodes[idx].as_ref().unwrap();
                    (entry.revision >= min_revision)
                        .then(|| (entry.value.clone(), entry.revision, entry.expiration))
                }
            } else {
                None
            }
        };
        if found.is_some() {
            self.hits.inc();
        } else {
            self.misses.inc();
        }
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
        expiration: u64,
        revision: u64,
        started: Instant,
    ) {
        self.fill_at_bytes(
            namespace,
            key,
            Bytes::copy_from_slice(value),
            expiration,
            revision,
            started,
        );
    }

    pub(crate) fn fill_at_bytes(
        &self,
        namespace: &str,
        key: &[u8],
        value: Bytes,
        expiration: u64,
        revision: u64,
        started: Instant,
    ) {
        let now = bedrock_lib::monotonic_now();
        let mut expires = started + Duration::from_secs(CACHE_TTL_SECONDS.into());
        if expiration != 0 {
            let remaining = expiration
                .saturating_mul(1000)
                .saturating_sub(bedrock_lib::wall_ms());
            expires = expires.min(now + Duration::from_millis(remaining));
        }
        if expires <= now {
            return;
        }
        let size = entry_bytes(namespace, key, &value);
        let share = self.budget / SHARE;
        let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let key_ref: &dyn Key = &KeyRef(namespace, key);
        let resident_idx = state.index.get(key_ref).copied();
        if let Some(ridx) = resident_idx
            && state.nodes[ridx].as_ref().unwrap().revision > revision
        {
            return;
        }
        if size > share {
            drop(state);
            self.reject("share");
            return;
        }
        // Credit the resident's bytes during planning, but replace it only after admission succeeds.
        let resident_bytes =
            resident_idx.map_or(0, |ridx| state.nodes[ridx].as_ref().unwrap().bytes);
        let reads = state.sketch.estimate(namespace, key);
        let used = state.by_namespace.get(namespace).copied().unwrap_or(0);
        // Choose every victim first and evict only once the fill is admitted, so a rejected fill removes nothing.
        // Expired entries go first; the namespace's share frees its own least recently used entries, then the process
        // budget the least recently used of all.
        let mut victims: Vec<(usize, &'static str)> = Vec::new();
        state.plan_gen += 1;
        let plan_gen = state.plan_gen;
        if let Some(ridx) = resident_idx {
            state.nodes[ridx].as_mut().unwrap().mark = plan_gen;
        }
        let (mut freed, mut freed_own) = (resident_bytes, resident_bytes);
        let mut reject = None;
        if used + size > share + freed_own
            && let Some(&ns_id) = state.ns_ids.get(namespace)
        {
            if state.ns_slots[ns_id]
                .earliest_expires
                .is_some_and(|e| e <= now)
            {
                let mut cur = state.ns_slots[ns_id].lru.tail;
                let mut min_unexpired: Option<Instant> = None;
                let mut saw_expired = false;
                let mut finished_scan = true;
                while let Some(idx) = cur {
                    if used + size <= share + freed_own {
                        finished_scan = false;
                        break;
                    }
                    let node = state.nodes[idx].as_ref().unwrap();
                    cur = node.ns.prev;
                    if node.mark == plan_gen {
                        continue;
                    }
                    if node.expires <= now {
                        saw_expired = true;
                        let bytes = node.bytes;
                        state.nodes[idx].as_mut().unwrap().mark = plan_gen;
                        (freed, freed_own) = (freed + bytes, freed_own + bytes);
                        victims.push((idx, "expired"));
                    } else {
                        min_unexpired =
                            Some(min_unexpired.map_or(node.expires, |m| m.min(node.expires)));
                    }
                }
                if finished_scan && !saw_expired {
                    if let Some(ridx) = resident_idx {
                        let r_exp = state.nodes[ridx].as_ref().unwrap().expires;
                        min_unexpired = Some(min_unexpired.map_or(r_exp, |m| m.min(r_exp)));
                    }
                    state.ns_slots[ns_id].earliest_expires = min_unexpired;
                }
            }
            let mut cur = state.ns_slots[ns_id].lru.tail;
            while let Some(idx) = cur {
                if used + size <= share + freed_own {
                    break;
                }
                let node = state.nodes[idx].as_ref().unwrap();
                cur = node.ns.prev;
                if node.mark == plan_gen || node.expires <= now {
                    continue;
                }
                if reads > state.sketch.estimate(&node.key.namespace, &node.key.key) {
                    let bytes = node.bytes;
                    state.nodes[idx].as_mut().unwrap().mark = plan_gen;
                    (freed, freed_own) = (freed + bytes, freed_own + bytes);
                    victims.push((idx, "share"));
                } else {
                    reject = Some("share");
                    break;
                }
            }
        }
        if reject.is_none() {
            let mut cur = state.global_lru.tail;
            while let Some(idx) = cur {
                if state.total + size <= self.budget + freed {
                    break;
                }
                let node = state.nodes[idx].as_ref().unwrap();
                cur = node.global.prev;
                if node.mark == plan_gen {
                    continue;
                }
                let reason = if node.expires <= now {
                    "expired"
                } else if reads > state.sketch.estimate(&node.key.namespace, &node.key.key) {
                    "pressure"
                } else {
                    reject = Some("frequency");
                    break;
                };
                let bytes = node.bytes;
                state.nodes[idx].as_mut().unwrap().mark = plan_gen;
                freed += bytes;
                victims.push((idx, reason));
            }
        }
        if let Some(reason) = reject {
            drop(state);
            self.reject(reason);
            return;
        }
        if let Some(ridx) = resident_idx {
            state.remove_idx(ridx);
        }
        for (vidx, reason) in victims {
            self.evict_idx(&mut state, vidx, reason);
        }
        let ns_id = state.ns_id_or_insert(namespace);
        state.ns_slots[ns_id].earliest_expires = Some(
            state.ns_slots[ns_id]
                .earliest_expires
                .map_or(expires, |e| e.min(expires)),
        );
        let cache_key = CacheKey {
            namespace: namespace.to_owned(),
            key: key.to_vec(),
        };
        let entry = Entry {
            key: cache_key.clone(),
            value,
            revision,
            expiration,
            expires,
            bytes: size,
            ns_id,
            global: Links::default(),
            ns: Links::default(),
            mark: 0,
        };
        let idx = if let Some(idx) = state.free.pop() {
            state.nodes[idx] = Some(entry);
            idx
        } else {
            let idx = state.nodes.len();
            state.nodes.push(Some(entry));
            idx
        };
        state.index.insert(cache_key, idx);
        state.push_front_global(idx);
        state.push_front_ns(ns_id, idx);
        state.total += size;
        *state.by_namespace.entry(namespace.to_owned()).or_default() += size;
        #[cfg(test)]
        self.admitted.inc();
        self.bytes.set(state.total as i64);
    }
}

#[cfg(test)]
#[path = "../tests/unit/storage.rs"]
mod tests;
