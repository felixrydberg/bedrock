//! Source selection on a cache miss (#20 / B-19). Each node chooses from its own view of its cell: its service's members
//! and placement directory ([`crate::membership::View`]), its circuit breakers (#12 / B-13), the storage health members
//! announce (#13 / B-14) and the revisions holders
//! reported when they turned down a read. Relays stay off the read path.
//!
//! Freshness is checked by the holder when it serves. A holder behind the requested minimum revision rejects the read
//! with its applied revision; the caller reports it through [`Sources::behind`] and tries the next candidate. A report
//! only saves later callers that round trip and never proves a holder fresh. Customer KV has no ranges: [`readers`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use tokio::time::Instant;

use super::ranges::hits;
use crate::admin::Admin;
use crate::health::Health;
use crate::placement::{self, Directory, State};
use crate::replication::pb;

/// How long a holder's reported revision keeps it out of reads above that revision; then it is tried again.
pub const RECHECK: Duration = Duration::from_secs(1);

/// `(node, dataset, namespace, range start)` → applied revision the holder reported, and when.
type Behind = BTreeMap<(String, String, String, u64), (u64, Instant)>;
/// `(node, dataset, hash)` → when the holder said it lacks the item at `hash`.
type Missing = BTreeMap<(String, String, u64), Instant>;

/// Holders that recently turned down a read for being behind, or for lacking what was asked.
#[derive(Default)]
pub struct Sources {
    behind: Mutex<Behind>,
    missing: Mutex<Missing>,
}

impl Sources {
    /// `node` rejected a read of `dataset`/`namespace` in the range holding `hash` because it has only applied `applied`
    /// there. Its other ranges progress separately and stay untouched.
    pub fn behind(
        &self,
        directory: &Directory,
        node: &str,
        dataset: &str,
        namespace: &str,
        hash: u64,
        applied: u64,
    ) {
        let now = crate::monotonic_now();
        let mut behind = self.behind.lock().unwrap();
        behind.retain(|_, (_, at)| now.duration_since(*at) < RECHECK);
        behind.insert(
            (
                node.into(),
                dataset.into(),
                namespace.into(),
                placement::start_of(directory, hash),
            ),
            (applied, now),
        );
    }

    /// `node` owns the range holding `hash` but does not have its item locally: a CDN holder without the artifact's
    /// bytes, which tracks them apart from its ranges (#82 / B-34). Other hashes in the range are unaffected.
    pub fn missing(&self, node: &str, dataset: &str, hash: u64) {
        let now = crate::monotonic_now();
        let mut missing = self.missing.lock().unwrap();
        missing.retain(|_, at| now.duration_since(*at) < RECHECK);
        missing.insert((node.into(), dataset.into(), hash), now);
    }

    /// Holders of `hash` in a ranged service (`quicksilver`, `cdn`), best first: `ready` owners before `leaving` or
    /// draining ones, then those in the caller's failure `domain`. Never `populating` owners, owners that are no longer
    /// members, owners whose `dataset` storage is unhealthy, or holders that reported being behind `min_revision` or
    /// [`Sources::missing`] `hash` within [`RECHECK`]. Open breakers are skipped
    /// unless every candidate's is open ([`Health::route`] fails open). Keys hash with
    /// [`crate::placement::hash_of`]; CDN artifacts use their content hash and minimum revision 0.
    #[allow(clippy::too_many_arguments)]
    pub fn select<'a>(
        &self,
        members: &'a BTreeMap<String, pb::Member>,
        directory: &Directory,
        health: &Health,
        domain: &str,
        dataset: &str,
        namespace: &str,
        hash: u64,
        min_revision: u64,
    ) -> Vec<&'a pb::Member> {
        let now = crate::monotonic_now();
        let behind = self.behind.lock().unwrap();
        let missing = self.missing.lock().unwrap();
        let range = placement::start_of(directory, hash);
        let mut candidates: Vec<(&State, &pb::Member)> = placement::owners(directory, hash)
            .iter()
            .filter(|o| o.state != State::Populating)
            .filter(|o| {
                let key = (
                    o.node.clone(),
                    dataset.to_owned(),
                    namespace.to_owned(),
                    range,
                );
                behind.get(&key).is_none_or(|(applied, at)| {
                    *applied >= min_revision || now.duration_since(*at) >= RECHECK
                })
            })
            .filter(|o| {
                missing
                    .get(&(o.node.clone(), dataset.to_owned(), hash))
                    .is_none_or(|at| now.duration_since(*at) >= RECHECK)
            })
            .filter_map(|o| Some((&o.state, members.get(&o.node)?)))
            .filter(|(_, m)| {
                crate::membership::quarantined(m, dataset)
                    .is_none_or(|quarantined| !hits(&quarantined, (hash, hash.wrapping_add(1))))
            })
            .collect();
        drop((behind, missing));
        // Stable, so equal candidates keep directory order.
        candidates.sort_by_key(|(state, m)| {
            (
                **state == State::Leaving || m.status != pb::member::Status::Ready as i32,
                domain.is_empty() || m.failure_domain != domain,
            )
        });
        healthy(health, candidates.into_iter().map(|(_, m)| m).collect())
    }
}

/// Customer-KV readers for `hash` (`hash_of("kv", namespace, key)`), preferred first: rendezvous order over ready
/// members ([`placement::rank`]), skipping open breakers. Draining members get no new reads. Every reader may serve: it
/// proves freshness from its own namespace view when serving, so none is excluded by revision.
pub fn readers<'a>(
    members: impl IntoIterator<Item = &'a pb::Member>,
    health: &Health,
    hash: u64,
) -> Vec<&'a pb::Member> {
    let ready = members
        .into_iter()
        .filter(|m| m.status == pb::member::Status::Ready as i32);
    healthy(health, placement::rank(hash, ready))
}

/// `candidates` in order without open breakers, or all of them when every breaker is open.
fn healthy<'a>(health: &Health, candidates: Vec<&'a pb::Member>) -> Vec<&'a pb::Member> {
    let addresses: Vec<&str> = candidates.iter().map(|m| m.address.as_str()).collect();
    let usable: BTreeSet<&str> = health.route(&addresses).into_iter().copied().collect();
    candidates
        .into_iter()
        .filter(|m| usable.contains(m.address.as_str()))
        .collect()
}

/// Most cell value caches one hot customer-KV key is spread over (#88 / B-41).
pub const SPREAD_MAX: usize = 4;
/// Reads per second of one key, at one caller, that earn it one more cache.
pub const HOT_READS_PER_SECOND: u32 = 50;
/// Hot keys in the `kv_top_hot_key_reads_per_second` gauge.
pub const TOP: usize = 20;
const SECOND: Duration = Duration::from_secs(1);
/// Counters in each of the read-rate sketch's four rows.
const ROW: usize = 1 << 10;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HotKey {
    namespace: String,
    key: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Choice {
    cache: &'static str,
}

/// Hot-key promotion for customer-KV reads (#88 / B-41), from this caller's own traffic only: no heartbeat, no reply
/// field. A key read at least [`HOT_READS_PER_SECOND`] here is spread over its first `1 + rate / HOT_READS_PER_SECOND`
/// healthy rendezvous-ranked caches, at most [`SPREAD_MAX`], and each read goes to the one this caller has the fewest
/// calls in flight to. Each of those caches fills from the namespace actor on its own miss, coalesced and bounded there,
/// so the actor sees at most one fetch per spread cache per cache window. Caches never copy from each other, which
/// would restart the window; reads without a minimum revision may see an older live value after a newer one
/// (`kv_actor.tla` `SpreadAgree`). Spreading spreads reads, not the writer's capacity.
pub struct Spread {
    state: Mutex<Rates>,
    reads: Family<Choice, Counter>,
    extra: Gauge,
    top: Family<HotKey, Gauge<f64, AtomicU64>>,
}

struct Rates {
    started: Instant,
    /// Reads per key this second and last second, in count-min sketches of four rows.
    current: Vec<u32>,
    previous: Vec<u32>,
    /// Hot keys this second: (namespace, key) → (reads, caches), at most [`TOP`].
    hot: BTreeMap<(String, Vec<u8>), (u32, usize)>,
    /// Calls this caller has in flight, by peer address.
    busy: BTreeMap<String, u32>,
}

impl Rates {
    fn slots(hash: u64) -> [usize; 4] {
        std::array::from_fn(|row| {
            // SplitMix64 per row, so rows collide independently.
            let mut z = hash ^ (row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            row * ROW + (z ^ (z >> 31)) as usize % ROW
        })
    }

    fn estimate(counts: &[u32], slots: &[usize; 4]) -> u32 {
        slots.iter().map(|&s| counts[s]).min().unwrap_or(0)
    }
}

impl Default for Spread {
    fn default() -> Self {
        Self {
            state: Mutex::new(Rates {
                started: crate::monotonic_now(),
                current: vec![0; 4 * ROW],
                previous: vec![0; 4 * ROW],
                hot: BTreeMap::new(),
                busy: BTreeMap::new(),
            }),
            reads: Family::default(),
            extra: Gauge::default(),
            top: Family::default(),
        }
    }
}

impl Spread {
    pub fn new(admin: &Admin) -> Self {
        let spread = Self::default();
        admin.register(
            "kv_spread_reads",
            "Customer-KV reads by the cache chosen: the key's preferred one, or another its heat promoted it to",
            spread.reads.clone(),
        );
        admin.register(
            "kv_spread_extra_copies",
            "Cache copies of hot keys beyond their preferred cache, as last second's spreading would make them",
            spread.extra.clone(),
        );
        admin.register(
            "kv_top_hot_key_reads_per_second",
            "This caller's hottest customer-KV keys last second; the only per-key series",
            spread.top.clone(),
        );
        spread
    }

    /// Counts a read of `key` (`hash_of("kv", namespace, key)`) and returns `readers` ([`readers`], preferred first)
    /// with the cache to ask first in front and the rest in rank order behind it, for fallback.
    pub fn order<'a>(
        &self,
        namespace: &str,
        key: &[u8],
        hash: u64,
        mut readers: Vec<&'a pb::Member>,
    ) -> Vec<&'a pb::Member> {
        let mut state = self.state.lock().unwrap();
        let now = crate::monotonic_now();
        let elapsed = now.duration_since(state.started);
        if elapsed >= SECOND {
            self.roll(&mut state, elapsed >= 2 * SECOND);
            state.started = now;
        }
        let slots = Rates::slots(hash);
        for &slot in &slots {
            state.current[slot] = state.current[slot].saturating_add(1);
        }
        let now_reads = Rates::estimate(&state.current, &slots);
        let rate = now_reads.max(Rates::estimate(&state.previous, &slots));
        let caches = (1 + (rate / HOT_READS_PER_SECOND) as usize)
            .min(SPREAD_MAX)
            .min(readers.len());
        if caches > 1 {
            let id = (namespace.to_owned(), key.to_vec());
            if state.hot.len() < TOP || state.hot.contains_key(&id) {
                state.hot.insert(id, (rate, caches));
            } else if let Some(coolest) = state
                .hot
                .iter()
                .min_by_key(|(_, (reads, _))| *reads)
                .filter(|(_, (reads, _))| *reads < rate)
                .map(|(id, _)| id.clone())
            {
                state.hot.remove(&coolest);
                state.hot.insert(id, (rate, caches));
            }
        }
        // Least busy among the first `caches`; ties rotate with the read count, so idle caches share the key too.
        let start = now_reads as usize % caches.max(1);
        let chosen = (0..caches)
            .map(|i| (start + i) % caches)
            .min_by_key(|&i| state.busy.get(&readers[i].address).copied().unwrap_or(0))
            .unwrap_or(0);
        drop(state);
        if !readers.is_empty() {
            let cache = if chosen == 0 { "preferred" } else { "promoted" };
            self.reads.get_or_create(&Choice { cache }).inc();
        }
        if chosen > 0 {
            let first = readers.remove(chosen);
            readers.insert(0, first);
        }
        readers
    }

    /// A call to `address` is in flight until the returned guard drops.
    pub fn busy(&self, address: &str) -> Busy<'_> {
        *self
            .state
            .lock()
            .unwrap()
            .busy
            .entry(address.to_owned())
            .or_default() += 1;
        Busy {
            spread: self,
            address: address.to_owned(),
        }
    }

    /// Starts a new second; `idle` when the last one had no reads either.
    fn roll(&self, state: &mut Rates, idle: bool) {
        state.previous = if idle {
            vec![0; 4 * ROW]
        } else {
            std::mem::replace(&mut state.current, vec![0; 4 * ROW])
        };
        state.current.fill(0);
        let hot = std::mem::take(&mut state.hot);
        self.top.clear();
        let mut extra = 0;
        if !idle {
            for ((namespace, key), (reads, caches)) in hot {
                extra += caches as i64 - 1;
                self.top
                    .get_or_create(&HotKey {
                        namespace,
                        key: String::from_utf8_lossy(&key).chars().take(64).collect(),
                    })
                    .set(f64::from(reads));
            }
        }
        self.extra.set(extra);
    }
}

/// One call in flight to a peer, for [`Spread::order`]'s load balance.
pub struct Busy<'a> {
    spread: &'a Spread,
    address: String,
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        let mut state = self.spread.state.lock().unwrap();
        if let Some(count) = state.busy.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                state.busy.remove(&self.address);
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/relays/sources.rs"]
mod tests;
