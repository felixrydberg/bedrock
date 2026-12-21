//! Declarative retention (#80 / B-32, `cdn.md` §3, decision 14): an artifact is kept while any
//! `ref/{sha256}/{deployment_id}` key exists in any namespace. Ref keys are ordinary L2 range data, placed by the
//! artifact's content hash, so this is one scan of that hash in the hash-first layout: no counts and no derived state,
//! and range bootstrap rebuilds it like any other range.
//!
//! Regional L2 (#82 / B-34, `cdn.md` §3): the two owners of an artifact's range in the cell's placement directory hold
//! its bytes. [`Prewarm`] keeps them there: desired is every retained artifact in this node's ranges, actual is its
//! local inventory, and a repair fetches through B-31 from the owners ahead of this one ([`sources`]), then S3. The same
//! pass prewarms an artifact whose first ref key just arrived and repopulates a range this node was just given (B-21):
//! both show up as retained artifacts missing locally.
//!
//! Repair and range migration (#91 / B-43, `cdn.md` §3): a missing artifact is asked first of the range's other holders
//! for their verified copies only, then fetched as above, so a lost holder's replacement and a range's new owner copy
//! from peers and read S3 only when no peer has it. [`Holding`] reports which of this node's ranges it holds every
//! retained artifact of; its relay counts the node ready for a range only then (`docs/spec/handoff.tla` with `Bytes`),
//! so a leaving owner, a drained node's included (B-21b), goes only once another owner holds the bytes. An artifact S3
//! proves absent does not hold a range back (user decision 2026-12-04); S3 or peers being unavailable does. A repair
//! that meets backpressure (S3's limiter lane full, a peer's `ResourceExhausted`) ends the pass ([`Error::Busy`]).
//!
//! Readiness (#93 / B-45): [`Readiness`] answers whether a set of artifacts has both holders in this cell, the check a
//! publisher may wait on (`bedrock_lib::cdn::ready`, `wait_ready`) before sending traffic. Prewarming is the pass above.
//!
//! Eviction (#92 / B-44, `cdn.md` §3): the same pass evicts what is cached but not desired. An artifact whose last ref
//! key was deleted, or whose range this node no longer owns, is no longer desired; each holder sees that in its own
//! copy, so both evict without asking each other. A retained artifact is in use while some owner of its range used it
//! within the idle window ([`Usage`]: served it to a caller, or saw a new ref key for it while holding the range).
//! Before an idle artifact leaves, the holder asks the range's other holders when they last used it, so both agree; one
//! that cannot answer keeps it in use. An idle artifact is not desired: its holders evict it, a new owner does not fetch
//! it, and like one S3 proved absent it does not hold its range back (`docs/spec/handoff.tla`, Evict). Its next read
//! comes from S3, and a read or a new ref key makes it in use again. Under storage pressure the least popular in-use
//! artifacts are treated as idle on this node alone, down to [`LOW_WATER`] of the cache.
//!
//! Popularity (#94 / B-46): the pressure eviction order is callers' reads here, faded over time ([`Usage`]), then the
//! last use. It is local: no key, message or agreement changes, so a scan of cold artifacts, or a large publish nobody
//! has read yet, goes before hot ones. Reads that a non-holder's L1 or a Gateway's cache answers never
//! reach the holders.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::cdn::ref_prefix;
use bedrock_lib::datasets::capabilities::{CDN, COMPUTE, GATEWAY};
use bedrock_lib::placement::{self, Directory, State};
use bedrock_lib::reconciliation::Reconcile;
use bedrock_lib::relays::client::Holdings;
use bedrock_lib::replication::pb::{Member, Span};
use bedrock_lib::storage::{StorageEngine, StorageError, StorageResult, l2_parts, l2_span};
use bedrock_lib::transport::Caller;
use prometheus_client::metrics::gauge::Gauge;
use tokio::time::Instant;
use tonic::{Code, Request, Response, Status};

use crate::artifact_storage::{Artifacts, BUDGET, Hash};
use crate::artifact_transfer::{DEADLINE, Transfer, hashes_of, pb};

/// Whether `engine` holds a ref key of `sha256` in any namespace. Only meaningful on a holder of the artifact's range.
pub fn retained(engine: &dyn StorageEngine, sha256: &Hash) -> StorageResult<bool> {
    let hash = placement::content(&sha256.0);
    let prefix = ref_prefix(sha256);
    // The same 8 bytes may also place other artifacts' ref keys and path rows; only this artifact's ref keys count.
    for entry in engine.scan(&l2_span(hash, hash.wrapping_add(1)))? {
        let (physical, _) = entry?;
        if l2_parts(&physical).is_some_and(|(_, key)| key.starts_with(prefix.as_bytes())) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The artifact a well-formed `ref/{sha256}/{deployment_id}` key retains.
pub(crate) fn ref_hash(key: &[u8]) -> Option<Hash> {
    let rest = key.strip_prefix(b"ref/")?;
    (rest.get(64) == Some(&b'/'))
        .then(|| Hash::parse(std::str::from_utf8(&rest[..64]).ok()?))
        .flatten()
}

/// The members `me` fetches `sha256` from before S3: the owners ahead of it in its range's directory order, or
/// `None` when `me` does not own the range. The first owner names none and reads S3; each later one names those ahead,
/// so no two holders name each other and a cold artifact is read from S3 once per cell, the others joining that
/// fetch through B-31 (which never forwards a peer's request). Views differing between holders only cost a second S3
/// read. Owners missing from `members` are skipped.
pub fn sources(
    directory: &Directory,
    members: &BTreeMap<String, Member>,
    me: &str,
    sha256: &Hash,
) -> Option<Vec<Member>> {
    let owners = placement::owners(directory, placement::content(&sha256.0));
    let at = owners.iter().position(|owner| owner.node == me)?;
    Some(
        owners[..at]
            .iter()
            .filter_map(|owner| members.get(&owner.node).cloned())
            .collect(),
    )
}

/// The other owners of `sha256`'s range that hold their copy (`ready` or `leaving`), in directory order: those a
/// repair asks for a verified copy first (#91 / B-43). Owners missing from `members` cannot be asked; the second value
/// says whether there were any, since one may still hold the only copy.
pub fn holders(
    directory: &Directory,
    members: &BTreeMap<String, Member>,
    me: &str,
    sha256: &Hash,
) -> (Vec<Member>, bool) {
    let mut unresolved = false;
    let holders = placement::owners(directory, placement::content(&sha256.0))
        .iter()
        .filter(|owner| owner.node != me && placement::holds(owner))
        .filter_map(|owner| {
            let member = members.get(&owner.node).cloned();
            unresolved |= member.is_none();
            member
        })
        .collect();
    (holders, unresolved)
}

/// Retained artifacts S3 proved absent on this node's last try, each with the ref keys (physical) retaining it then:
/// they do not hold its ranges back while those ref keys are unchanged (#91 / B-43). A new ref key, as a publish writes
/// after its upload, makes the evidence stale until the next try.
pub type Absent = Arc<Mutex<BTreeMap<Hash, BTreeSet<Vec<u8>>>>>;

/// When this node last used each artifact (#92 / B-44, `docs/spec/cdn_idle.tla`): served it to a caller, or saw a new ref
/// key for it while holding its range. It is kept in memory, so a node up for less than a window cannot tell an artifact
/// nobody used from one it used before its restart.
///
/// Popularity (#94 / B-46): beside the last use, each artifact keeps a read score that only callers' reads raise, by one
/// per read, halving every [`POPULARITY_HALF_LIFE`]. Storage pressure evicts the least popular first; nothing else reads
/// it, and a restart forgets it.
pub struct Usage {
    started: Instant,
    /// Each artifact's read score, as of when it was last raised.
    scores: Mutex<BTreeMap<Hash, (f64, Instant)>>,
    /// `None`: the range's holders agreed that it is idle.
    uses: Mutex<BTreeMap<Hash, Option<Instant>>>,
}

impl Default for Usage {
    fn default() -> Self {
        Usage {
            started: bedrock_lib::monotonic_now(),
            scores: Mutex::default(),
            uses: Mutex::default(),
        }
    }
}

/// How fast an artifact's read score fades (#94 / B-46).
// ponytail: fixed; make it a setting if workloads need a different memory of past reads.
pub const POPULARITY_HALF_LIFE: Duration = Duration::from_secs(3600);

/// `score` at `then`, faded to `now`.
fn faded((score, then): (f64, Instant), now: Instant) -> f64 {
    if score == 0.0 || now <= then {
        return score;
    }
    let halvings =
        now.saturating_duration_since(then).as_secs_f64() / POPULARITY_HALF_LIFE.as_secs_f64();
    score * 0.5f64.powf(halvings)
}

/// What a holder answers about its last use of an artifact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Used {
    Ago(Duration),
    /// It has no record, and has been up for `uptime`.
    Unrecorded {
        uptime: Duration,
    },
}

impl Usage {
    pub fn used(&self, hash: &Hash) {
        let mut uses = self.uses.lock().unwrap();
        // Sampled under the lock, so a use that a check of `uses` missed is dated after that check began.
        uses.insert(*hash, Some(bedrock_lib::monotonic_now()));
    }

    /// A caller's read: a use that also raises the artifact's popularity.
    // ponytail: a range counts like a whole read, so an artifact read in many ranges scores high; weigh each by the share
    // of the artifact it reads if large ones crowd out small ones.
    pub fn read(&self, hash: &Hash) {
        let now = {
            let mut uses = self.uses.lock().unwrap();
            // Sampled under the lock, so a use that a check of `uses` missed is dated after that check began.
            let now = bedrock_lib::monotonic_now();
            uses.insert(*hash, Some(now));
            now
        };
        let mut scores = self.scores.lock().unwrap();
        let score = scores.entry(*hash).or_insert((0.0, now));
        *score = (faded(*score, now) + 1.0, now);
    }

    /// `hash`'s read score at `now`; 0 when callers never read it here.
    pub fn popularity(&self, hash: &Hash, now: Instant) -> f64 {
        let scores = self.scores.lock().unwrap();
        scores.get(hash).map_or(0.0, |score| faded(*score, now))
    }

    /// Takes a use `age` ago, as another owner reported it, unless this node used it later.
    fn used_ago(&self, hash: &Hash, age: Duration) {
        let Some(at) = bedrock_lib::monotonic_now().checked_sub(age) else {
            return self.used(hash);
        };
        let mut uses = self.uses.lock().unwrap();
        let last = uses.entry(*hash).or_default();
        *last = (*last).max(Some(at));
    }

    /// Records that the holders agreed `hash` is idle.
    fn idled(&self, hash: &Hash) {
        self.uses.lock().unwrap().entry(*hash).or_default();
    }

    /// Whether this node used `hash` after `at`.
    fn since(&self, hash: &Hash, at: Instant) -> bool {
        let uses = self.uses.lock().unwrap();
        uses.get(hash).is_some_and(|last| *last > Some(at))
    }

    /// How long ago this node last used `hash`, or `None` when it knows of no use.
    pub fn age(&self, hash: &Hash) -> Option<Duration> {
        let at = (*self.uses.lock().unwrap().get(hash)?)?;
        Some(bedrock_lib::monotonic_now().saturating_duration_since(at))
    }

    /// What it tells another holder: [`Usage::age`], or the largest age there is for an artifact found idle.
    pub fn reported(&self, hash: &Hash) -> Option<Duration> {
        let last = *self.uses.lock().unwrap().get(hash)?;
        Some(match last {
            Some(at) => bedrock_lib::monotonic_now().saturating_duration_since(at),
            None => Duration::from_millis(u64::MAX),
        })
    }

    pub fn uptime(&self) -> Duration {
        bedrock_lib::monotonic_now().saturating_duration_since(self.started)
    }

    /// Whether a use within `window` may have been lost to a restart.
    fn unsure(&self, hash: &Hash, window: Duration) -> bool {
        self.uptime() < window && !self.uses.lock().unwrap().contains_key(hash)
    }

    /// Forgets artifacts no longer retained in this node's ranges.
    fn keep(&self, retained: impl Fn(&Hash) -> bool) {
        self.uses.lock().unwrap().retain(|hash, _| retained(hash));
        self.scores.lock().unwrap().retain(|hash, _| retained(hash));
    }
}

/// What this node holds of the `cdn` ranges pushed to it (#91 / B-43), for its relay session's acknowledgements: a range
/// counts once every artifact a ref key in it retains is held, proven absent from S3, or idle (#92 / B-44). The session
/// counts only ranges whose streams are validated (`Session::join_holding`). Nothing is stored: each report is read
/// afresh.
pub struct Holding {
    pub engine: Arc<dyn StorageEngine>,
    pub artifacts: Arc<Artifacts>,
    pub absent: Absent,
    /// Retained artifacts [`Prewarm`] found idle on its last pass, with the ref keys retaining them then: shared with it.
    pub idle: Absent,
}

impl Holding {
    /// Whether every artifact retained in `[start, end)` is held, or absent or idle with the ref keys it has now;
    /// `false` when either is unreadable.
    fn holds(
        &self,
        held: &BTreeSet<Hash>,
        excused: &[BTreeMap<Hash, BTreeSet<Vec<u8>>>; 2],
        span: &Span,
    ) -> bool {
        let Ok(entries) = self.engine.scan(&l2_span(span.start, span.end)) else {
            return false;
        };
        let mut missing: BTreeMap<Hash, BTreeSet<Vec<u8>>> = BTreeMap::new();
        for entry in entries {
            let Ok((physical, _)) = entry else {
                return false;
            };
            if let Some(sha256) = l2_parts(&physical).and_then(|(_, key)| ref_hash(key))
                && !held.contains(&sha256)
            {
                missing.entry(sha256).or_default().insert(physical.to_vec());
            }
        }
        missing.iter().all(|(sha256, refs)| {
            excused
                .iter()
                .any(|excused| excused.get(sha256) == Some(refs))
        })
    }
}

impl Holdings for Holding {
    fn settle(
        &self,
        dataset: &str,
        spans: &[Span],
        generations: &[u64],
        _: &[Span],
    ) -> Result<Vec<(Span, u64)>, Status> {
        Ok(self.held(dataset, spans, generations))
    }

    // ponytail: scans the reported ranges and lists the cache on every report (each prewarm pass); keep a per-range count
    // of missing artifacts if that shows.
    fn held(&self, _: &str, spans: &[Span], generations: &[u64]) -> Vec<(Span, u64)> {
        let Ok(held) = self.artifacts.inventory() else {
            return Vec::new();
        };
        let excused = [
            self.absent.lock().unwrap().clone(),
            self.idle.lock().unwrap().clone(),
        ];
        spans
            .iter()
            .enumerate()
            .filter(|(_, span)| self.holds(&held, &excused, span))
            .map(|(i, span)| (*span, generations.get(i).copied().unwrap_or(0)))
            .collect()
    }

    /// `settle` forgets nothing here (artifacts stay cached and are checked again on each report), so no drop needs
    /// confirming.
    fn all(&self, _: &str) -> Vec<Span> {
        Vec::new()
    }
}

/// Why a prewarm pass or repair failed.
#[derive(Debug)]
pub enum Error {
    /// Backpressure: S3's limiter lane is full or a peer is overloaded. The pass stops; the reconciler backs off.
    Busy(String),
    Failed(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Busy(detail) => write!(f, "busy: {detail}"),
            Error::Failed(detail) => f.write_str(detail),
        }
    }
}

fn failed(error: impl fmt::Display) -> Error {
    Error::Failed(error.to_string())
}

/// A repair's sources: the holders asked for their copies, then the owners ahead of this one, then S3.
#[derive(Debug, Clone)]
pub struct Sources {
    pub holders: Vec<Member>,
    /// Some holder the directory lists is not a member this node can ask.
    pub unresolved: bool,
    pub ahead: Vec<Member>,
    /// The ref keys (physical) retaining the artifact when planned, which S3's absence is recorded against.
    pub refs: BTreeSet<Vec<u8>>,
}

/// This cell's members and the `cdn` placement directory, as the node's membership view has them.
pub type Placement =
    Box<dyn Fn() -> Result<(BTreeMap<String, Member>, Directory), String> + Send + Sync>;

/// Cache use above which in-use artifacts are evicted, least popular first, in percent of its capacity.
pub const HIGH_WATER: u64 = 90;
/// Cache use such an eviction stops at, in percent.
pub const LOW_WATER: u64 = 80;
/// How often, at most, a holder asks the other holders when they last used its idle candidates.
const ASK_EVERY: Duration = Duration::from_secs(60);

/// What a pass does about one artifact.
#[derive(Debug, Clone)]
pub enum Action {
    Fetch(Sources),
    Evict,
}

/// Prewarming, replica repair and eviction of the artifacts this node holds, run by a
/// [`bedrock_lib::reconciliation::Reconciler`].
pub struct Prewarm {
    /// The `cdn` engine holding this node's ranges.
    pub engine: Arc<dyn StorageEngine>,
    pub placement: Placement,
    /// This node's ID, as the directory names it.
    pub me: String,
    /// The limiter lane S3 fetches pay from, e.g. `{cell}/warm`, so prewarming never takes readers' share.
    pub lane: String,
    pub artifacts: Arc<Artifacts>,
    pub transfer: Arc<Transfer>,
    /// Set each pass to how many of the desired artifacts this node holds (#84 / B-36).
    pub replicas: Gauge,
    /// Shared with this node's [`Holding`].
    pub absent: Absent,
    /// Shared with this node's [`Holding`]: retained artifacts not in use (#92 / B-44).
    pub idle: Absent,
    /// How long an artifact stays in use after its last use.
    pub window: Duration,
    /// The cache's capacity in bytes, for storage pressure; 0 for none.
    pub capacity: u64,
    /// Asks the relay session to acknowledge again with a fresh [`Holding`] report (`Session::reporter`).
    pub report: Box<dyn Fn() + Send + Sync>,
    pub state: Mutex<PrewarmState>,
    /// Desired artifact hashes from the current pass, shared with [`Reconcile::actual`] to update [`Self::replicas`]
    /// without calling `artifacts.inventory()` twice per pass.
    desired: Mutex<BTreeSet<Hash>>,
}

impl Prewarm {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        engine: Arc<dyn StorageEngine>,
        placement: Placement,
        me: String,
        lane: String,
        artifacts: Arc<Artifacts>,
        transfer: Arc<Transfer>,
        replicas: Gauge,
        absent: Absent,
        idle: Absent,
        window: Duration,
        capacity: u64,
        report: Box<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            engine,
            placement,
            me,
            lane,
            artifacts,
            transfer,
            replicas,
            absent,
            idle,
            window,
            capacity,
            report,
            state: Mutex::default(),
            desired: Mutex::default(),
        }
    }
}

/// What a [`Prewarm`] remembers between passes.
#[derive(Default)]
pub struct PrewarmState {
    /// The ref keys (physical) of each artifact in this node's engine on the last pass; `None` before the first, which
    /// cannot tell new ones from those of before a restart.
    refs: Option<BTreeMap<Hash, BTreeSet<Vec<u8>>>>,
    /// When the other holders were last asked.
    asked: Option<Instant>,
    /// Artifacts every holder agreed are idle, and when: they stay out until a use after that.
    out: BTreeMap<Hash, Instant>,
    /// Artifacts evicted under storage pressure, and when: they stay out until a use after that.
    pressed: BTreeMap<Hash, Instant>,
}

impl Prewarm {
    /// The artifacts of `desired` no owner of their range used within the window (#92 / B-44,
    /// `docs/spec/cdn_idle.tla`). Those this node has no recent use of are candidates, and go idle once every other
    /// holder says the same; they are asked at most every [`ASK_EVERY`]. A holder that cannot answer, or restarted too
    /// recently to know, keeps a candidate from going idle but brings none back: an idle artifact stays out until a use
    /// here or a holder that reports one. A node that just started asks on every pass, as it may not know the others yet
    /// ([`Prewarm::waits`]).
    async fn idle(&self, desired: &BTreeMap<Hash, Sources>) -> BTreeSet<Hash> {
        let usage = &self.transfer.usage;
        let now = bedrock_lib::monotonic_now();
        let (mut out, asked): (BTreeSet<Hash>, _) = {
            let mut state = self.state.lock().unwrap();
            state
                .out
                .retain(|hash, at| desired.contains_key(hash) && !usage.since(hash, *at));
            (state.out.keys().copied().collect(), state.asked)
        };
        let wait = self.ask_every();
        let uptime = now.saturating_duration_since(usage.started);
        if uptime >= wait && asked.is_some_and(|at| now.saturating_duration_since(at) < wait) {
            return out;
        }
        if !self.artifacts.healthy() {
            return out;
        }
        let mut held: Option<Vec<(Hash, u64)>> = None;
        let mut asks: BTreeMap<&str, (&Member, Vec<Hash>)> = BTreeMap::new();
        let mut agreed = BTreeSet::new();
        let mut mark_used = Vec::new();
        {
            let uses = usage.uses.lock().unwrap();
            for (hash, sources) in desired {
                if sources.unresolved {
                    continue;
                }
                let entry = uses.get(hash).copied();
                if entry
                    .flatten()
                    .is_some_and(|at| now.saturating_duration_since(at) < self.window)
                {
                    continue;
                }
                // After a restart, what is still held stays a window; what is missing was idle if the others say so.
                if uptime < self.window && entry.is_none() {
                    let list = match &held {
                        Some(list) => list,
                        None => match self.artifacts.inventory_sorted() {
                            Ok(list) => held.insert(list),
                            Err(_) => return out,
                        },
                    };
                    if list.binary_search_by_key(hash, |(h, _)| *h).is_ok() {
                        continue;
                    }
                }
                // Without another holder to agree, only a use this node recorded can age out: its window starts now.
                if sources.holders.is_empty() && entry.flatten().is_none() {
                    if !out.contains(hash) {
                        mark_used.push(*hash);
                    }
                    continue;
                }
                agreed.insert(*hash);
                for holder in &sources.holders {
                    asks.entry(&holder.node_id)
                        .or_insert((holder, Vec::new()))
                        .1
                        .push(*hash);
                }
            }
        }
        for hash in mark_used {
            usage.used(&hash);
        }
        const MAX_IDLE_ASKS: usize = 16;
        let responses = if asks.len() <= 1 {
            let mut out_res = Vec::with_capacity(asks.len());
            for (node, (holder, hashes)) in asks {
                let res = self.transfer.used_of(holder, &hashes).await;
                out_res.push((node.to_owned(), hashes, res));
            }
            out_res
        } else {
            let limit = Arc::new(tokio::sync::Semaphore::new(MAX_IDLE_ASKS));
            let mut handles = Vec::with_capacity(asks.len());
            for (node, (holder, hashes)) in asks {
                let transfer = self.transfer.clone();
                let limit = limit.clone();
                let node = node.to_owned();
                let holder = holder.clone();
                handles.push(tokio::spawn(async move {
                    let _permit = limit.acquire_owned().await.unwrap();
                    let res = transfer.used_of(&holder, &hashes).await;
                    (node, hashes, res)
                }));
            }
            let mut out_res = Vec::with_capacity(handles.len());
            for handle in handles {
                if let Ok(item) = handle.await {
                    out_res.push(item);
                }
            }
            out_res
        };
        for (node, hashes, result) in responses {
            match result {
                Ok(uses) => {
                    for (hash, used) in hashes.iter().zip(uses) {
                        match used {
                            Used::Ago(age) if age < self.window => {
                                usage.used_ago(hash, age);
                                agreed.remove(hash);
                                out.remove(hash);
                            }
                            Used::Unrecorded { uptime } if uptime < self.window => {
                                agreed.remove(hash);
                            }
                            _ => {}
                        }
                    }
                }
                Err(status) => {
                    tracing::info!(node, %status, "idle check: holder unavailable");
                    for hash in &hashes {
                        agreed.remove(hash);
                    }
                }
            }
        }
        // A read here while the holders were asked keeps it in use.
        let recent = |hash: &Hash| usage.age(hash).is_some_and(|age| age < self.window);
        agreed.retain(|hash| !recent(hash));
        out.retain(|hash| !usage.since(hash, now));
        agreed.iter().for_each(|hash| usage.idled(hash));
        out.extend(agreed);
        let mut state = self.state.lock().unwrap();
        state.asked = Some(now);
        state.out = out.iter().map(|hash| (*hash, now)).collect();
        out
    }

    fn ask_every(&self) -> Duration {
        ASK_EVERY.min(self.window / 4)
    }

    /// Whether a missing artifact waits: this node just started, may have lost that it is idle, and membership does not
    /// name every other holder to ask yet. One that is named and does not answer is not waited on, so a node that lost
    /// its cache recovers at once while a peer is down.
    fn waits(&self, sha256: &Hash, sources: &Sources) -> bool {
        let usage = &self.transfer.usage;
        sources.unresolved && usage.uptime() < self.ask_every() && usage.unsure(sha256, self.window)
    }

    /// Under storage pressure, the in-use artifacts held here that go too, least popular first (#94 / B-46), until the
    /// rest fit under [`LOW_WATER`] (#92 / B-44). Artifacts not desired leave anyway and do not count.
    fn pressed(&self, in_use: impl Iterator<Item = Hash>) -> BTreeSet<Hash> {
        if self.capacity == 0 {
            return BTreeSet::new();
        }
        let high_water = self.capacity.saturating_mul(HIGH_WATER) / 100;
        if self.artifacts.usage().is_ok_and(|used| used <= high_water) {
            return BTreeSet::new();
        }
        let Ok(sizes) = self.artifacts.inventory_sorted() else {
            return BTreeSet::new();
        };
        let mut candidates: Vec<(Hash, u64)> = Vec::new();
        let mut total: u64 = 0;
        for hash in in_use {
            if let Ok(idx) = sizes.binary_search_by_key(&hash, |(h, _)| *h) {
                let size = sizes[idx].1;
                candidates.push((hash, size));
                total += size;
            }
        }
        if total <= high_water {
            return BTreeSet::new();
        }
        let usage = &self.transfer.usage;
        let now = bedrock_lib::monotonic_now();
        let mut held: Vec<(f64, Option<Duration>, Hash, u64)> = {
            let scores = usage.scores.lock().unwrap();
            let uses = usage.uses.lock().unwrap();
            candidates
                .into_iter()
                .map(|(hash, size)| {
                    let pop = scores.get(&hash).map_or(0.0, |score| faded(*score, now));
                    let age = uses
                        .get(&hash)
                        .copied()
                        .flatten()
                        .map(|at| now.saturating_duration_since(at));
                    (pop, age, hash, size)
                })
                .collect()
        };
        // Least read first (#94 / B-46), then oldest use, no record counting as oldest, then by hash.
        held.sort_by(|a, b| {
            a.0.total_cmp(&b.0)
                .then_with(|| {
                    b.1.unwrap_or(Duration::MAX)
                        .cmp(&a.1.unwrap_or(Duration::MAX))
                })
                .then_with(|| a.2.cmp(&b.2))
        });
        let mut pressed = BTreeSet::new();
        for (.., hash, size) in held {
            if total <= self.capacity.saturating_mul(LOW_WATER) / 100 {
                break;
            }
            pressed.insert(hash);
            total -= size;
        }
        tracing::info!(
            evicting = pressed.len(),
            "artifact cache over its high water mark"
        );
        pressed
    }
}

#[async_trait::async_trait]
impl Reconcile for Prewarm {
    type Key = Hash;
    type Desired = Sources;
    type Actual = ();
    type Repair = Action;
    type Error = Error;

    // ponytail: scans every key this node holds each pass. Track ref keys as they apply if scans grow slow.
    async fn desired(&self) -> Result<BTreeMap<Hash, Sources>, Error> {
        let (members, directory) = (self.placement)().map_err(Error::Failed)?;
        let usage = &self.transfer.usage;
        let mut refs: BTreeMap<Hash, BTreeSet<Vec<u8>>> = BTreeMap::new();
        let mut desired: BTreeMap<Hash, Sources> = BTreeMap::new();
        let mut ready_hashes: Vec<Hash> = Vec::new();
        for ((start, end), owners) in placement::ranges(&directory) {
            let Some(at) = owners.iter().position(|owner| owner.node == self.me) else {
                continue;
            };
            let ahead: Vec<Member> = owners[..at]
                .iter()
                .filter_map(|owner| members.get(&owner.node).cloned())
                .collect();
            let mut unresolved = false;
            let holders: Vec<Member> = owners
                .iter()
                .filter(|owner| owner.node != self.me && placement::holds(owner))
                .filter_map(|owner| {
                    let member = members.get(&owner.node).cloned();
                    unresolved |= member.is_none();
                    member
                })
                .collect();
            let ready = owners[at].state != State::Populating;
            let mut span_refs: BTreeMap<Hash, BTreeSet<Vec<u8>>> = BTreeMap::new();
            for entry in self.engine.scan(&l2_span(start, end)).map_err(failed)? {
                let (physical, _) = entry.map_err(failed)?;
                if let Some(sha256) = l2_parts(&physical).and_then(|(_, key)| ref_hash(key)) {
                    span_refs
                        .entry(sha256)
                        .or_default()
                        .insert(physical.to_vec());
                }
            }
            for (sha256, hash_refs) in span_refs {
                if ready {
                    ready_hashes.push(sha256);
                }
                desired.insert(
                    sha256,
                    Sources {
                        holders: holders.clone(),
                        unresolved,
                        ahead: ahead.clone(),
                        refs: hash_refs.clone(),
                    },
                );
                refs.insert(sha256, hash_refs);
            }
        }
        {
            let mut state = self.state.lock().unwrap();
            if let Some(old) = &state.refs {
                for sha256 in ready_hashes {
                    let hash_refs = &refs[&sha256];
                    if old.get(&sha256).is_none_or(|old| !hash_refs.is_subset(old)) {
                        // A ref key that arrived while this node held the range is a use (#92 / B-44): a new deployment retains
                        // the artifact, so it is prewarmed even if it was idle.
                        usage.used(&sha256);
                    }
                }
            }
            if !directory.is_empty() {
                state.refs = Some(refs);
            }
        }
        usage.keep(|sha256| desired.contains_key(sha256));
        let mut idle = self.idle(&desired).await;
        // A pressure eviction holds until a read or a new ref key after it, or until nothing retains the artifact.
        let earlier: BTreeSet<Hash> = {
            let mut state = self.state.lock().unwrap();
            state
                .pressed
                .retain(|sha256, at| desired.contains_key(sha256) && !usage.since(sha256, *at));
            state.pressed.keys().copied().collect()
        };
        // Sampled first, so a read while the cache is listed below counts as after the eviction.
        let now = bedrock_lib::monotonic_now();
        let pressed = self.pressed(
            desired
                .keys()
                .filter(|h| !idle.contains(h) && !earlier.contains(h))
                .copied(),
        );
        self.state
            .lock()
            .unwrap()
            .pressed
            .extend(pressed.iter().map(|sha256| (*sha256, now)));
        idle.extend(pressed);
        idle.extend(earlier);
        *self.idle.lock().unwrap() = idle
            .iter()
            .map(|sha256| (*sha256, desired[sha256].refs.clone()))
            .collect();
        desired.retain(|sha256, _| !idle.contains(sha256));
        // Evidence of an artifact no longer desired, or retained by other ref keys since, is dropped.
        self.absent
            .lock()
            .unwrap()
            .retain(|sha256, refs| desired.get(sha256).is_some_and(|s| s.refs == *refs));
        *self.desired.lock().unwrap() = desired.keys().copied().collect();
        Ok(desired)
    }

    async fn actual(&self) -> Result<BTreeMap<Hash, ()>, Error> {
        let held = match self.artifacts.inventory_sorted() {
            Ok(held) => held,
            Err(error) => {
                // An unavailable (quarantined) cache serves nothing, so it holds no replicas.
                self.replicas.set(0);
                (self.report)();
                return Err(failed(error));
            }
        };
        let replicas = self
            .desired
            .lock()
            .unwrap()
            .iter()
            .filter(|hash| held.binary_search_by_key(hash, |(h, _)| h).is_ok())
            .count();
        self.replicas.set(replicas as i64);
        (self.report)();
        Ok(held.into_iter().map(|(hash, _)| (hash, ())).collect())
    }

    /// Fetches what is missing, then evicts what is held but not desired: released, idle, or in a range this node does
    /// not own, such as one it handed off or an artifact a retrieval cached here (#92 / B-44).
    fn plan(
        &self,
        sha256: &Hash,
        desired: Option<&Sources>,
        actual: Option<&()>,
    ) -> Option<(u8, Action)> {
        match (desired, actual) {
            (Some(sources), None) if self.waits(sha256, sources) => None,
            (Some(sources), None) => Some((0, Action::Fetch(sources.clone()))),
            (None, Some(())) => Some((1, Action::Evict)),
            _ => None,
        }
    }

    async fn repair(&self, sha256: &Hash, action: &Action) -> Result<(), Error> {
        match action {
            Action::Fetch(sources) => self.fetch(sha256, sources).await,
            Action::Evict => self.artifacts.evict(sha256).await.map_err(failed),
        }
    }

    fn backpressure(&self, error: &Error) -> bool {
        matches!(error, Error::Busy(_))
    }
}

impl Prewarm {
    async fn fetch(&self, sha256: &Hash, sources: &Sources) -> Result<(), Error> {
        // Only this attempt's own answer counts: an S3 or holder error below leaves the artifact unheld. Dropped
        // evidence is reported before any of that can fail or be cancelled.
        if self.absent.lock().unwrap().remove(sha256).is_some() {
            (self.report)();
        }
        if self.artifacts.over_budget(sha256).await {
            return self.fill_chunked(sha256, sources, None, true).await;
        }
        // Held-only asks never read S3 nor wait on another fetch, so asking holders behind this one cannot loop. They
        // share one transfer deadline, however many there are, so the rest of the repair's time is left for S3.
        let mut down = Vec::new();
        let holders = async {
            for holder in &sources.holders {
                match self.transfer.held(holder, sha256, false).await {
                    Ok(Some(bytes)) => return Ok(Some(bytes)),
                    Ok(None) => {}
                    Err(status) if status.code() == Code::ResourceExhausted => {
                        return Err(Error::Busy(format!("{}: {status}", holder.node_id)));
                    }
                    Err(status) => {
                        tracing::warn!(peer = %holder.node_id, %sha256, %status, "held copy unavailable");
                        down.push(&holder.node_id);
                    }
                }
            }
            Ok(None)
        };
        let timed_out = match tokio::time::timeout(DEADLINE, holders).await {
            Ok(Ok(Some(bytes))) => {
                self.artifacts.fill(sha256, bytes).await;
                (self.report)();
                return Ok(());
            }
            Ok(Ok(None)) => false,
            Ok(Err(busy)) => return Err(busy),
            Err(_) => true,
        };
        // A peer that just failed is not waited on again, and after holders used up their deadline S3 is read at once.
        let ahead: Vec<Member> = sources
            .ahead
            .iter()
            .filter(|peer| !timed_out && !down.contains(&&peer.node_id))
            .cloned()
            .collect();
        let answered = down.is_empty() && !timed_out;
        match self.transfer.get(&self.lane, sha256, &ahead).await {
            Ok(Some(_)) => {
                (self.report)();
                Ok(())
            }
            Ok(None) => self.missing(sha256, sources, answered),
            Err(error @ StorageError::Overloaded(_)) => Err(Error::Busy(error.to_string())),
            // Over the budget, so read whole nowhere: it moves in chunks (#96 / B-49).
            Err(error) => {
                self.fill_chunked(sha256, sources, Some(error), answered)
                    .await
            }
        }
    }
}

impl Prewarm {
    /// S3 proved the artifact absent. Publishing uploads before it writes ref keys (B-33), so this is retried rather than
    /// trusted; meanwhile it does not hold the range back, unless some holder could not answer (`answered` false or an
    /// unresolved holder), which may still have it (user decision 2026-12-04: absent skips, outage blocks).
    fn missing(&self, sha256: &Hash, sources: &Sources, answered: bool) -> Result<(), Error> {
        if answered && !sources.unresolved {
            self.absent
                .lock()
                .unwrap()
                .insert(*sha256, sources.refs.clone());
            (self.report)();
        }
        Err(Error::Failed(format!(
            "retained artifact {sha256} is not in S3"
        )))
    }

    /// Fills the artifact chunk by chunk if its manifest puts it over the budget; otherwise fails with `whole`, the
    /// error of reading it whole. `answered` is whether every holder asked before answered.
    async fn fill_chunked(
        &self,
        sha256: &Hash,
        sources: &Sources,
        whole: Option<StorageError>,
        answered: bool,
    ) -> Result<(), Error> {
        let manifest = self.transfer.manifest(sha256, &sources.holders).await;
        let manifest = match (manifest, whole) {
            (Ok(Some(manifest)), _) if manifest.size > BUDGET => manifest,
            (_, Some(error)) | (Err(error), None) => return Err(failed(error)),
            (Ok(_), None) => return Err(Error::Failed(format!("{sha256} has no manifest"))),
        };
        match self
            .transfer
            .fill_chunked(&self.lane, manifest, &sources.holders)
            .await
        {
            Ok(Some(())) => {
                (self.report)();
                Ok(())
            }
            // Its holders were asked again, chunk by chunk.
            Ok(None) => self.missing(sha256, sources, answered),
            Err(error @ StorageError::Overloaded(_)) => Err(Error::Busy(error.to_string())),
            Err(error) => Err(failed(error)),
        }
    }
}

/// Readiness of a set of artifacts in this cell (#93 / B-45): every owner of each artifact's range in this node's
/// directory, at least two, holds it verified. Artifacts are grouped by owner and each owner is asked once
/// ([`Transfer::held_of`]); this node answers its own share itself. Populating and leaving owners are asked
/// like ready ones, so a range mid-handoff is ready only once its new owner prewarmed.
pub struct Readiness {
    pub placement: Placement,
    pub me: String,
    pub cell: String,
    pub artifacts: Arc<Artifacts>,
    pub transfer: Arc<Transfer>,
}

/// Owners a range needs before its artifacts count as ready: both L2 holders.
const HOLDERS: usize = 2;

impl Readiness {
    /// Whether every artifact of `hashes` is held by all its owners. Anything unknown counts as not ready.
    pub async fn ready(&self, hashes: &BTreeSet<Hash>) -> Result<bool, String> {
        let (members, directory) = (self.placement)()?;
        let mut asks: BTreeMap<&str, Vec<Hash>> = BTreeMap::new();
        for sha256 in hashes {
            let owners = placement::owners(&directory, placement::content(&sha256.0));
            if owners.len() < HOLDERS {
                return Ok(false);
            }
            for owner in owners {
                asks.entry(&owner.node).or_default().push(*sha256);
            }
        }
        // ponytail: owners are asked one at a time; ask them concurrently if large cells make this slow.
        for (node, wanted) in asks {
            let held = if node == self.me {
                self.artifacts
                    .held_verified(&wanted)
                    .await
                    .map_err(|e| e.to_string())
            } else if let Some(member) = members.get(node) {
                self.transfer
                    .held_of(member, &wanted)
                    .await
                    .map_err(|e| e.to_string())
            } else {
                Err(format!("owner {node} is not a member"))
            };
            match held {
                Ok(held) if wanted.iter().all(|h| held.contains(h)) => {}
                Ok(_) => return Ok(false),
                Err(error) => {
                    tracing::info!(node, %error, "readiness: owner unavailable");
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

#[tonic::async_trait]
impl pb::readiness_server::Readiness for Readiness {
    async fn ready(
        &self,
        request: Request<pb::Hashes>,
    ) -> Result<Response<pb::ReadyReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&[GATEWAY, COMPUTE, CDN], Some(&self.cell))?;
        }
        let hashes = hashes_of(request.get_ref())?;
        let ready = Readiness::ready(self, &hashes)
            .await
            .map_err(Status::unavailable)?;
        Ok(Response::new(pb::ReadyReply { ready }))
    }
}

#[cfg(test)]
#[path = "../tests/unit/retention.rs"]
mod tests;
