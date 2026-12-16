//! Source selection on a cache miss (#20 / B-19). Each node chooses from its own view of its cell: its service's members
//! and placement directory ([`crate::membership::View`]), its circuit breakers (#12 / B-13), the storage health members
//! announce (#13 / B-14) and the revisions holders
//! reported when they turned down a read. Relays stay off the read path.
//!
//! Freshness is checked by the holder when it serves. A holder behind the requested minimum revision rejects the read
//! with its applied revision; the caller reports it through [`Sources::behind`] and tries the next candidate. A report
//! only saves later callers that round trip and never proves a holder fresh. Customer KV has no ranges: [`readers`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric};
use prometheus_client::metrics::MetricType;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::ConstGauge;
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
// ponytail: a starting value, not a measurement; raise it if real caches serve far more reads than this before they strain.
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
/// field. A key whose reads return a value ([`Spread::found`]) at least [`HOT_READS_PER_SECOND`] here is spread over its
/// first `1 + rate / HOT_READS_PER_SECOND` healthy rendezvous-ranked caches, at most [`SPREAD_MAX`], and each read goes
/// to the one this caller has the fewest calls in flight to. Missing keys earn no heat: caches do not hold absences, so
/// spreading one would only split the single cache that coalesces its actor fetches.
///
/// Each cache fills from the namespace actor on its own miss, coalesced and bounded there: one fetch per cache window
/// for a value the cache admits. Caches never copy from each other, which would restart the window; reads without a
/// minimum revision may see an older live value after a newer one (`kv_actor.tla` `SpreadAgree`). Spreading spreads
/// reads, not the writer's capacity.
#[derive(Default)]
pub struct Spread {
    state: Arc<Mutex<Rates>>,
    reads: Family<Choice, Counter>,
    extra: Counter,
}

/// (namespace, key) → reads that returned a value, at most [`TOP`].
type Hot = BTreeMap<(String, Vec<u8>), u32>;

#[derive(Debug)]
struct Rates {
    started: Instant,
    /// Reads per key this second and last second, in count-min sketches of four rows.
    current: Vec<u32>,
    previous: Vec<u32>,
    /// The hottest keys this second and last second.
    hot: Hot,
    last_hot: Hot,
    /// Calls this caller has in flight, by peer address.
    busy: BTreeMap<String, u32>,
    /// Most caches a key can have: [`SPREAD_MAX`], or fewer when fewer were ready at the last read.
    limit: usize,
}

impl Default for Rates {
    fn default() -> Self {
        Self {
            started: crate::monotonic_now(),
            current: vec![0; 4 * ROW],
            previous: vec![0; 4 * ROW],
            hot: Hot::new(),
            last_hot: Hot::new(),
            busy: BTreeMap::new(),
            limit: SPREAD_MAX,
        }
    }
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

    /// Starts a new second when the current one is over.
    fn roll(&mut self) {
        let now = crate::monotonic_now();
        let elapsed = now.duration_since(self.started);
        if elapsed < SECOND {
            return;
        }
        self.previous = std::mem::replace(&mut self.current, vec![0; 4 * ROW]);
        self.last_hot = std::mem::take(&mut self.hot);
        if elapsed >= 2 * SECOND {
            self.previous.fill(0);
            self.last_hot.clear();
        }
        self.started = now;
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
            "kv_spread_extra_copy_seconds",
            "Extra caches hot keys were spread over, added up every second; its rate is the extra copies in use",
            spread.extra.clone(),
        );
        let top = Top(spread.state.clone());
        admin.register_labelled(Vec::new(), |registry| {
            registry.register_collector(Box::new(top));
        });
        spread
    }

    /// Returns `readers` ([`readers`], preferred first) of `hash` (`hash_of("kv", namespace, key)`) with the cache to
    /// ask first in front and the rest in rank order behind it, for fallback.
    pub fn order<'a>(&self, hash: u64, mut readers: Vec<&'a pb::Member>) -> Vec<&'a pb::Member> {
        if readers.is_empty() {
            return readers;
        }
        let mut state = self.state.lock().unwrap();
        state.roll();
        state.limit = SPREAD_MAX.min(readers.len());
        let slots = Rates::slots(hash);
        let found = Rates::estimate(&state.current, &slots);
        let rate = found.max(Rates::estimate(&state.previous, &slots));
        let caches = (1 + (rate / HOT_READS_PER_SECOND) as usize).min(state.limit);
        // Least busy among the first `caches`; ties rotate with the read count, so idle caches share the key too.
        let chosen = (0..caches)
            .map(|i| (found as usize + i) % caches)
            .min_by_key(|&i| state.busy.get(&readers[i].address).copied().unwrap_or(0))
            .unwrap_or(0);
        drop(state);
        let cache = if chosen == 0 { "preferred" } else { "promoted" };
        self.reads.get_or_create(&Choice { cache }).inc();
        readers[..=chosen].rotate_right(1);
        readers
    }

    /// A read of `key` (`hash_of("kv", namespace, key)`) returned a value: the only thing that heats a key.
    pub fn found(&self, namespace: &str, key: &[u8], hash: u64) {
        let mut state = self.state.lock().unwrap();
        state.roll();
        let slots = Rates::slots(hash);
        for &slot in &slots {
            state.current[slot] = state.current[slot].saturating_add(1);
        }
        let rate = Rates::estimate(&state.current, &slots);
        if rate < HOT_READS_PER_SECOND {
            return;
        }
        // The read that earns the key another cache this second.
        if rate.is_multiple_of(HOT_READS_PER_SECOND)
            && ((rate / HOT_READS_PER_SECOND) as usize) < state.limit
        {
            self.extra.inc();
        }
        let id = (namespace.to_owned(), key.to_vec());
        if state.hot.len() >= TOP && !state.hot.contains_key(&id) {
            let coolest = state.hot.iter().min_by_key(|(_, reads)| **reads);
            let Some((coolest, _)) = coolest.filter(|(_, reads)| **reads < rate) else {
                return;
            };
            let coolest = coolest.clone();
            state.hot.remove(&coolest);
        }
        state.hot.insert(id, rate);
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
}

/// The hottest keys of the last full second, read at scrape time so they vanish once reads stop.
#[derive(Debug)]
struct Top(Arc<Mutex<Rates>>);

impl Collector for Top {
    fn encode(&self, mut encoder: DescriptorEncoder) -> std::fmt::Result {
        let mut state = self.0.lock().unwrap();
        state.roll();
        let mut metric = encoder.encode_descriptor(
            "kv_top_hot_key_reads_per_second",
            "This caller's hottest customer-KV keys last second; the only per-key series",
            None,
            MetricType::Gauge,
        )?;
        for ((namespace, key), reads) in &state.last_hot {
            let labels = HotKey {
                namespace: namespace.clone(),
                key: String::from_utf8_lossy(key).into_owned(),
            };
            ConstGauge::new(f64::from(*reads)).encode(metric.encode_family(&labels)?)?;
        }
        Ok(())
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
