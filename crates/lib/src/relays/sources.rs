//! Source selection on a cache miss (#20 / B-19). Each node chooses from its own view of its cell: its service's members
//! and placement directory ([`crate::membership::View`]), its circuit breakers (#12 / B-13), the storage health members
//! announce (#13 / B-14) and the revisions holders
//! reported when they turned down a read. Relays stay off the read path.
//!
//! Freshness is checked by the holder when it serves. A holder behind the requested minimum revision rejects the read
//! with its applied revision; the caller reports it through [`Sources::behind`] and tries the next candidate. A report
//! only saves later callers that round trip and never proves a holder fresh. Customer KV has no ranges: [`readers`].

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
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
    const INLINE: usize = 32;
    let mut ready = members
        .into_iter()
        .filter(|m| m.status == pb::member::Status::Ready as i32);
    let Some(first) = ready.next() else {
        return Vec::new();
    };
    let mut inline = [(0u64, Candidate(first)); INLINE];
    inline[0] = (placement::score(hash, &first.node_id), Candidate(first));
    let mut len = 1;
    let mut overflow: Option<Vec<(u64, Candidate<'a>)>> = None;
    for m in ready {
        let item = (placement::score(hash, &m.node_id), Candidate(m));
        if let Some(vec) = overflow.as_mut() {
            vec.push(item);
        } else if len < INLINE {
            inline[len] = item;
            len += 1;
        } else {
            let mut vec = Vec::with_capacity(INLINE * 2);
            vec.extend_from_slice(&inline);
            vec.push(item);
            overflow = Some(vec);
        }
    }
    if let Some(mut scored) = overflow {
        scored.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.1.0.node_id.cmp(&b.1.0.node_id))
        });
        let candidates: Vec<Candidate<'a>> = scored.into_iter().map(|(_, c)| c).collect();
        health.route(&candidates).into_iter().map(|c| c.0).collect()
    } else {
        inline[..len].sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.1.0.node_id.cmp(&b.1.0.node_id))
        });
        let mut candidates = [Candidate(first); INLINE];
        for i in 0..len {
            candidates[i] = inline[i].1;
        }
        health
            .route(&candidates[..len])
            .into_iter()
            .map(|c| c.0)
            .collect()
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
struct Candidate<'a>(&'a pb::Member);

impl AsRef<str> for Candidate<'_> {
    fn as_ref(&self) -> &str {
        self.0.address.as_str()
    }
}

/// `candidates` in order without open breakers, or all of them when every breaker is open.
fn healthy<'a>(health: &Health, candidates: Vec<&'a pb::Member>) -> Vec<&'a pb::Member> {
    let wrapped: Vec<Candidate<'a>> = candidates.into_iter().map(Candidate).collect();
    health.route(&wrapped).into_iter().map(|c| c.0).collect()
}

/// Most cell value caches one hot customer-KV key is spread over (#88 / B-41).
pub const SPREAD_MAX: usize = 4;
/// Reads per second of one key, at one caller, that earn it one more cache.
// ponytail: a starting value, not a measurement; raise it if real caches serve far more reads than this before they strain.
pub const HOT_READS_PER_SECOND: u32 = 50;
/// Most keys [`Spread::hottest`] lists, and so the most key names a caller holds.
pub const HOT_KEYS: usize = 100;
const SECOND: Duration = Duration::from_secs(1);
/// Counters in each of the read-rate sketch's four rows.
const ROW: usize = 1 << 14;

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
pub struct Spread {
    state: Mutex<Rates>,
    reads: Family<Choice, Counter>,
    preferred: Counter,
    promoted: Counter,
    promotions: Counter,
}

impl Default for Spread {
    fn default() -> Self {
        let reads: Family<Choice, Counter> = Family::default();
        let preferred = reads.get_or_create(&Choice { cache: "preferred" }).clone();
        let promoted = reads.get_or_create(&Choice { cache: "promoted" }).clone();
        Self {
            state: Mutex::default(),
            reads,
            preferred,
            promoted,
            promotions: Counter::default(),
        }
    }
}

/// One of the hottest keys this caller reads ([`Spread::hottest`]).
#[derive(Debug)]
pub struct HotKey {
    pub namespace: String,
    pub key: Vec<u8>,
    /// The sketch's estimate, which only overestimates: the higher of this second's reads so far and last second's.
    pub reads_per_second: u32,
    /// Caches the next read of the key is spread over.
    pub caches: usize,
}

/// Caches a key read `rate` times a second is spread over, at most `limit`.
fn spread_over(rate: u32, limit: usize) -> usize {
    (1 + (rate / HOT_READS_PER_SECOND) as usize).min(limit)
}

#[derive(Debug)]
struct Sketch {
    started: Instant,
    /// Reads per key this second and last second, in count-min sketches of four rows.
    current: Vec<u32>,
    previous: Vec<u32>,
    /// Names of the hottest keys, by hash, because the counters hold none. At most [`HOT_KEYS`].
    names: BTreeMap<u64, (String, Vec<u8>)>,
    /// The lowest rate in a full `names` when last scanned this second; keys no hotter skip the scan.
    floor: u32,
}

impl Sketch {
    fn new() -> Self {
        Self {
            started: crate::monotonic_now(),
            current: vec![0; 4 * ROW],
            previous: vec![0; 4 * ROW],
            names: BTreeMap::new(),
            floor: 0,
        }
    }

    fn slots(hash: u64) -> [usize; 4] {
        std::array::from_fn(|row| {
            // SplitMix64 per row, so rows collide independently.
            let z = placement::mix64(hash ^ (row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
            row * ROW + z as usize % ROW
        })
    }

    fn estimate(counts: &[u32], slots: &[usize; 4]) -> u32 {
        slots.iter().map(|&s| counts[s]).min().unwrap_or(0)
    }

    fn rate(&self, hash: u64) -> u32 {
        let slots = Self::slots(hash);
        Self::estimate(&self.current, &slots).max(Self::estimate(&self.previous, &slots))
    }

    /// Holds the name of the key hashed to `hash` while it is among the [`HOT_KEYS`] hottest.
    fn name(&mut self, hash: u64, namespace: &str, key: &[u8]) {
        if self.names.contains_key(&hash) {
            return;
        }
        if self.names.len() == HOT_KEYS {
            let rate = self.rate(hash);
            if rate <= self.floor {
                return;
            }
            let rates = self.names.keys().map(|&held| (self.rate(held), held));
            let Some((low, coldest)) = rates.min() else {
                return;
            };
            self.floor = low;
            if rate <= low {
                return;
            }
            self.names.remove(&coldest);
        }
        self.names
            .insert(hash, (namespace.to_owned(), key.to_vec()));
    }

    /// Starts a new second when the current one is over.
    fn roll(&mut self) {
        let now = crate::monotonic_now();
        let elapsed = now.duration_since(self.started);
        if elapsed < SECOND {
            return;
        }
        self.floor = 0;
        std::mem::swap(&mut self.previous, &mut self.current);
        self.current.fill(0);
        if elapsed >= 2 * SECOND {
            self.previous.fill(0);
        }
        // Whole seconds only, so heat never outlives the second after its own, however late this call comes.
        self.started += Duration::from_secs(elapsed.as_secs());
    }
}

#[derive(Debug)]
struct Rates {
    sketch: Option<Sketch>,
    /// Calls this caller has in flight, by peer address.
    busy: BTreeMap<String, u32>,
    /// Total calls in flight across all peers; lets `order()` skip `busy` lookups when idle.
    in_flight: u32,
    /// Most caches a key can have: [`SPREAD_MAX`], or fewer when fewer were ready at the last read.
    limit: usize,
}

impl Default for Rates {
    fn default() -> Self {
        Self {
            sketch: None,
            busy: BTreeMap::new(),
            in_flight: 0,
            limit: SPREAD_MAX,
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
            "kv_spread_promotions",
            "Times a key's reads within one second earned it one more cache; neither the caches in use nor copies held",
            spread.promotions.clone(),
        );
        spread
    }

    /// Returns `readers` ([`readers`], preferred first) of `hash` (`hash_of("kv", namespace, key)`) with the cache to
    /// ask first in front and the rest in rank order behind it, for fallback.
    pub fn order<'a>(&self, hash: u64, mut readers: Vec<&'a pb::Member>) -> Vec<&'a pb::Member> {
        if readers.is_empty() {
            return readers;
        }
        let mut state = self.state.lock().unwrap();
        state.limit = SPREAD_MAX.min(readers.len());
        let chosen = if let Some(sketch) = state.sketch.as_mut() {
            sketch.roll();
            let found = Sketch::estimate(&sketch.current, &Sketch::slots(hash));
            let caches = spread_over(sketch.rate(hash), state.limit);
            // Least busy among the first `caches`; ties rotate with the read count, so idle caches share the key too.
            if state.in_flight == 0 || caches == 1 {
                (found as usize) % caches
            } else {
                (0..caches)
                    .map(|i| (found as usize + i) % caches)
                    .min_by_key(|&i| state.busy.get(&readers[i].address).copied().unwrap_or(0))
                    .unwrap_or(0)
            }
        } else {
            0
        };
        drop(state);
        if chosen == 0 {
            self.preferred.inc();
        } else {
            self.promoted.inc();
            readers[..=chosen].rotate_right(1);
        }
        readers
    }

    /// A read of `key` of `namespace` returned a value: the only thing that heats a key.
    pub fn found(&self, namespace: &str, key: &[u8]) {
        let hash = placement::hash_of("kv", namespace, key);
        let mut state = self.state.lock().unwrap();
        let limit = state.limit;
        let sketch = state.sketch.get_or_insert_with(Sketch::new);
        sketch.roll();
        let slots = Sketch::slots(hash);
        for &slot in &slots {
            sketch.current[slot] = sketch.current[slot].saturating_add(1);
        }
        let rate = Sketch::estimate(&sketch.current, &slots);
        // The read that earns the key another cache this second.
        if rate.is_multiple_of(HOT_READS_PER_SECOND)
            && ((rate / HOT_READS_PER_SECOND) as usize) < limit
        {
            self.promotions.inc();
        }
        sketch.name(hash, namespace, key);
    }

    /// The hottest keys this caller has read in this second or the last, at most [`HOT_KEYS`], hottest first.
    pub fn hottest(&self) -> Vec<HotKey> {
        let mut state = self.state.lock().unwrap();
        let limit = state.limit;
        let Some(sketch) = state.sketch.as_mut() else {
            return Vec::new();
        };
        sketch.roll();
        let mut keys: Vec<HotKey> = sketch
            .names
            .iter()
            .filter_map(|(&hash, (namespace, key))| {
                let rate = sketch.rate(hash);
                (rate > 0).then(|| HotKey {
                    namespace: namespace.clone(),
                    key: key.clone(),
                    reads_per_second: rate,
                    caches: spread_over(rate, limit),
                })
            })
            .collect();
        drop(state);
        keys.sort_by(|a, b| {
            b.reads_per_second
                .cmp(&a.reads_per_second)
                .then_with(|| (&a.namespace, &a.key).cmp(&(&b.namespace, &b.key)))
        });
        keys
    }

    /// A call to `address` is in flight until the returned guard drops.
    pub fn busy<'a>(&'a self, address: &'a str) -> Busy<'a> {
        let mut state = self.state.lock().unwrap();
        state.in_flight += 1;
        if let Some(count) = state.busy.get_mut(address) {
            *count += 1;
        } else {
            state.busy.insert(address.to_owned(), 1);
        }
        Busy {
            spread: self,
            address,
        }
    }
}

/// One call in flight to a peer, for [`Spread::order`]'s load balance.
pub struct Busy<'a> {
    spread: &'a Spread,
    address: &'a str,
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        let mut state = self.spread.state.lock().unwrap();
        state.in_flight -= 1;
        if let Some(count) = state.busy.get_mut(self.address) {
            *count -= 1;
            if *count == 0 && state.busy.len() > 256 {
                state.busy.retain(|_, c| *c > 0);
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/relays/sources.rs"]
mod tests;
