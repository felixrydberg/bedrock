//! Local storage health (#13 / B-14, `kv.md` §15.1–15.2). Each dataset's engine is [`StorageHealth::wrap`]ped, so every
//! I/O, corruption and unavailability error reaches the process's one manager.
//!
//! - **Quarantine.** `Corruption` marks the engine instance `Unhealthy` at once, as do [`CONSECUTIVE_FAILURES`] I/O or
//!   unavailability errors in a row, since the extent of the damage is unknown. `Fenced` and `Unsupported` are not
//!   storage failures. A failed write quarantines at once when the engine then reports itself unhealthy: one that takes no
//!   more writes until a restore (#270) could still serve reads, and each would reset the count.
//! - **Narrowing** (#103 / B-62). A rebuild first verifies the whole instance and discards the damage it finds
//!   ([`crate::reconciliation::rebuild`]). When every damaged span lies in L2 hash ranges, [`StorageHealth::narrow`] keeps
//!   only the ranges overlapping them quarantined, and the rest serve again. Calls are then refused by key: those touching
//!   a quarantined range, and those that cannot be confined to one, such as `restore`. Any new failure quarantines the
//!   whole instance again.
//!   The exception is damage confined to one content-addressed item, which [`StorageHealth::report_contained`] counts
//!   like an I/O error (the CDN artifact cache, B-30).
//! - **Isolation.** A quarantined instance answers every call with `Unavailable`, never a miss, so callers fall back to
//!   other sources. Other datasets keep running, and readiness ignores quarantined ones. The process announces
//!   [`StorageHealth::unhealthy`] datasets in its member updates, so relays assign it no new ranges and peers skip it as a
//!   source for those datasets (`docs/spec/membership.md`), or only for its [`StorageHealth::damaged`] ranges.
//! - **Recovery** is [`crate::reconciliation::rebuild`] (#23 / B-22). A `Rebuilding` source still refuses every
//!   [`StorageHealth::wrap`]ped call, so nothing is served from it, while its [`StorageHealth::wrap_replication`] handle
//!   restores it. Only a validated rebuild makes it [`StorageHealth::recovered`].
//! - **Detection.** Reads find damage, and [`super::scrub`] reads what nothing else does.
//! - **Restarts.** Quarantine is recorded in the engine itself, so a process that stops before its rebuild finishes starts
//!   quarantined rather than serving damage nothing would notice: the whole instance, or the ranges a narrowed record
//!   lists. A record that cannot be read as ranges means the whole instance. A rebuild removes it once it validated.
//!   Recording is best effort, since the failing disk may refuse it, except in an instance that was emptied: a full rebuild
//!   writes the record in the same commit that empties it ([`emptied`], #227).
//!
//! Processes are per service, so a broken CDN cache disk never marks the same machine's KV node unhealthy.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use prometheus_client::encoding::{EncodeLabelSet, EncodeLabelValue};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;

use super::CONSECUTIVE_FAILURES;
use crate::admin::Admin;
use crate::relays::ranges::Range;
use crate::storage::{
    ErrorContext, KeyRange, Scan, Snapshot, StorageEngine, StorageError, StorageResult, WriteBatch,
    WriteOp, l2_span, prefixed,
};

/// The revision that records a quarantine in the quarantined engine: [`WHOLE`], or [`NARROWED`] to the ranges listed
/// under [`LISTED`].
const QUARANTINED: &str = "health:quarantined";
const WHOLE: u64 = 1;
const NARROWED: u64 = 2;
/// `health:quarantined:{start:016x}-{end:016x}`, one per range holding discarded damage.
const LISTED: &str = "health:quarantined:";

/// `kv.md` §16: `Unhealthy` data cannot be trusted; `Rebuilding` is being restored and validated. Neither is served.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EncodeLabelValue)]
pub enum State {
    Healthy,
    Unhealthy,
    Rebuilding,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct ErrorLabels {
    dataset: String,
    kind: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct StateLabels {
    dataset: String,
    state: State,
}

struct Status {
    state: State,
    /// The L2 hash ranges still quarantined after narrowing, in order; empty means the whole instance.
    ranges: Vec<Range>,
}

/// One dataset's storage in one cache layer, e.g. its whole engine instance.
struct Source {
    dataset: String,
    healthy: AtomicBool,
    rebuilding: AtomicBool,
    consecutive: AtomicU32,
    status: Mutex<Status>,
    /// The keys of [`Status::ranges`], read on every call while the source is not healthy.
    refused: RwLock<Vec<KeyRange>>,
}

/// The process's storage-health manager.
pub struct StorageHealth {
    sources: Mutex<BTreeMap<(String, &'static str), Arc<Source>>>,
    errors: Family<ErrorLabels, Counter>,
    states: Family<StateLabels, Gauge>,
}

impl StorageHealth {
    pub fn new(admin: &Admin) -> Arc<Self> {
        let errors = Family::default();
        let states = Family::default();
        admin.register(
            "storage_errors",
            "Local storage failures by dataset and kind (io, corruption, unavailable)",
            errors.clone(),
        );
        admin.register(
            "storage_health",
            "Local storage sources by dataset and health state",
            states.clone(),
        );
        Arc::new(StorageHealth {
            sources: Mutex::default(),
            errors,
            states,
        })
    }

    /// `engine` reporting into this manager as `dataset`'s `layer`; once quarantined, it refuses every call.
    pub fn wrap(
        self: &Arc<Self>,
        dataset: &str,
        layer: &'static str,
        engine: Arc<dyn StorageEngine>,
    ) -> Arc<dyn StorageEngine> {
        self.monitored(dataset, layer, engine, false)
    }

    /// Like [`StorageHealth::wrap`], but it also works while the source is `Rebuilding`. Replication applies and
    /// rebuilds write through it; serving reads never do.
    pub fn wrap_replication(
        self: &Arc<Self>,
        dataset: &str,
        layer: &'static str,
        engine: Arc<dyn StorageEngine>,
    ) -> Arc<dyn StorageEngine> {
        self.monitored(dataset, layer, engine, true)
    }

    fn monitored(
        self: &Arc<Self>,
        dataset: &str,
        layer: &'static str,
        engine: Arc<dyn StorageEngine>,
        rebuilds: bool,
    ) -> Arc<dyn StorageEngine> {
        let monitored = Monitored {
            health: self.clone(),
            source: self.source(dataset, layer),
            layer,
            rebuilds,
            inner: engine,
        };
        match monitored.inner.revision(QUARANTINED) {
            Ok(Some(marker)) => {
                // A narrowed record whose ranges cannot be read means the whole instance.
                let ranges = (marker == NARROWED)
                    .then(|| {
                        let snapshot = monitored.inner.snapshot().ok()?;
                        listed(snapshot.as_ref()).ok()
                    })
                    .flatten()
                    .unwrap_or_default();
                let mut status = monitored.source.status.lock().unwrap();
                if status.state == State::Healthy {
                    tracing::error!(%dataset, ?ranges, "local storage was quarantined before this restart");
                    self.set(&monitored.source, &mut status, State::Unhealthy);
                    self.refuse(&monitored.source, &mut status, ranges);
                }
            }
            Ok(None) => {}
            // This read counts like any other: it may be the one that finds the damage.
            Err(error) => monitored.failed(&error),
        }
        Arc::new(monitored)
    }

    /// Reports a failure of storage that is not a wrapped engine; for one item the caller evicts and refetches, see
    /// [`StorageHealth::report_contained`].
    pub fn report(&self, dataset: &str, layer: &'static str, error: &StorageError) {
        self.failed(&self.source(dataset, layer), error, false, false);
    }

    /// Reports a failure confined to one item that the caller evicts and refetches, such as one CDN artifact whose hash
    /// mismatched (B-30). Corruption then counts toward [`CONSECUTIVE_FAILURES`] like I/O errors, instead of
    /// quarantining the whole source at once; [`StorageHealth::verified`] resets the count.
    pub fn report_contained(&self, dataset: &str, layer: &'static str, error: &StorageError) {
        self.failed(&self.source(dataset, layer), error, true, false);
    }

    /// A non-engine source served a verified read, so its earlier failures are no longer consecutive.
    pub fn verified(&self, dataset: &str, layer: &'static str) {
        self.succeeded(&self.source(dataset, layer));
    }

    /// The quarantined ranges of each unhealthy dataset whose unhealthy sources were all narrowed, for the member update.
    /// [`StorageHealth::unhealthy`] datasets missing here are quarantined whole.
    pub fn damaged(&self) -> BTreeMap<String, Vec<Range>> {
        let mut damaged: BTreeMap<String, Option<Vec<Range>>> = BTreeMap::new();
        for source in self.sources.lock().unwrap().values() {
            let status = source.status.lock().unwrap();
            if status.state == State::Healthy {
                continue;
            }
            let entry = damaged
                .entry(source.dataset.clone())
                .or_insert_with(|| Some(Vec::new()));
            match entry {
                Some(ranges) if !status.ranges.is_empty() => ranges.extend(&status.ranges),
                _ => *entry = None,
            }
        }
        damaged
            .into_iter()
            .filter_map(|(dataset, ranges)| Some((dataset, merged(ranges?))))
            .collect()
    }

    /// Datasets with a source that is not healthy, for the member update.
    pub fn unhealthy(&self) -> BTreeSet<String> {
        self.sources
            .lock()
            .unwrap()
            .values()
            .filter(|s| !s.healthy.load(Ordering::Relaxed))
            .map(|s| s.dataset.clone())
            .collect()
    }

    pub fn state(&self, dataset: &str, layer: &'static str) -> Option<State> {
        let sources = self.sources.lock().unwrap();
        let source = sources.get(&(dataset.to_owned(), layer))?;
        Some(source.status.lock().unwrap().state)
    }

    /// Quarantined L2 hash ranges for a narrowed source; empty if whole-instance or absent.
    pub fn ranges(&self, dataset: &str, layer: &'static str) -> Vec<Range> {
        let sources = self.sources.lock().unwrap();
        let Some(source) = sources.get(&(dataset.to_owned(), layer)) else {
            return Vec::new();
        };
        source.status.lock().unwrap().ranges.clone()
    }

    /// Every source's state, for the rebuild coordinator.
    pub fn states(&self) -> BTreeMap<(String, &'static str), State> {
        self.sources
            .lock()
            .unwrap()
            .iter()
            .map(|(key, source)| (key.clone(), source.status.lock().unwrap().state))
            .collect()
    }

    /// B-22 starts rebuilding an unhealthy source. Returns whether it was unhealthy.
    pub fn rebuilding(&self, dataset: &str, layer: &'static str) -> bool {
        self.transition(dataset, layer, State::Unhealthy, State::Rebuilding)
    }

    /// A rebuild verified the whole instance and discarded its damage, which lies in `ranges`: only those stay
    /// quarantined, and the rest serve again. The caller recorded them in the engine first. Returns whether the source was
    /// rebuilding the whole instance.
    pub fn narrow(&self, dataset: &str, layer: &'static str, ranges: Vec<Range>) -> bool {
        let source = self.source(dataset, layer);
        let mut status = source.status.lock().unwrap();
        if status.state != State::Rebuilding || !status.ranges.is_empty() || ranges.is_empty() {
            return false;
        }
        tracing::info!(%dataset, layer, ?ranges, "local storage quarantine narrowed");
        self.refuse(&source, &mut status, ranges);
        true
    }

    /// B-22 restored and validated a rebuilding source; it serves again. Returns whether it was rebuilding.
    pub fn recovered(&self, dataset: &str, layer: &'static str) -> bool {
        self.transition(dataset, layer, State::Rebuilding, State::Healthy)
    }

    /// B-22 could not rebuild the source; it is quarantined until the next attempt. Returns whether it was rebuilding.
    pub fn rebuild_failed(&self, dataset: &str, layer: &'static str) -> bool {
        self.transition(dataset, layer, State::Rebuilding, State::Unhealthy)
    }

    fn source(&self, dataset: &str, layer: &'static str) -> Arc<Source> {
        self.sources
            .lock()
            .unwrap()
            .entry((dataset.to_owned(), layer))
            .or_insert_with(|| {
                self.gauge(dataset, State::Healthy).inc();
                Arc::new(Source {
                    dataset: dataset.to_owned(),
                    healthy: AtomicBool::new(true),
                    rebuilding: AtomicBool::new(false),
                    consecutive: AtomicU32::new(0),
                    status: Mutex::new(Status {
                        state: State::Healthy,
                        ranges: Vec::new(),
                    }),
                    refused: RwLock::default(),
                })
            })
            .clone()
    }

    fn transition(&self, dataset: &str, layer: &'static str, from: State, to: State) -> bool {
        let source = self.source(dataset, layer);
        let mut status = source.status.lock().unwrap();
        if status.state != from {
            return false;
        }
        source.consecutive.store(0, Ordering::Relaxed);
        self.set(&source, &mut status, to);
        true
    }

    fn succeeded(&self, source: &Source) {
        if source.consecutive.load(Ordering::Relaxed) != 0 {
            source.consecutive.store(0, Ordering::Relaxed);
        }
    }

    /// Returns whether this failure quarantined the source; one that left it `broken` does so at once.
    fn failed(&self, source: &Source, error: &StorageError, contained: bool, broken: bool) -> bool {
        let (kind, quarantine) = match error {
            StorageError::Corruption(_) => ("corruption", !contained),
            StorageError::IoError(_) => ("io", false),
            StorageError::Unavailable(_) => ("unavailable", false),
            StorageError::Fenced(_)
            | StorageError::Unsupported(_)
            | StorageError::Overloaded(_) => {
                return false;
            }
        };
        let quarantine = quarantine
            || broken
            || source.consecutive.fetch_add(1, Ordering::Relaxed) + 1 >= CONSECUTIVE_FAILURES;
        self.errors
            .get_or_create(&ErrorLabels {
                dataset: source.dataset.clone(),
                kind,
            })
            .inc();
        let mut status = source.status.lock().unwrap();
        // A narrowed source is quarantined whole again: the new failure may lie anywhere.
        let newly = quarantine && (status.state != State::Unhealthy || !status.ranges.is_empty());
        if newly {
            tracing::error!(dataset = %source.dataset, %error, "local storage quarantined");
            if status.state != State::Unhealthy {
                self.set(source, &mut status, State::Unhealthy);
            }
            self.refuse(source, &mut status, Vec::new());
        }
        newly
    }

    /// Quarantines `ranges` only, or the whole source when empty.
    fn refuse(&self, source: &Source, status: &mut Status, ranges: Vec<Range>) {
        let ranges = merged(ranges);
        *source.refused.write().unwrap() = ranges.iter().map(|r| l2_span(r.0, r.1)).collect();
        status.ranges = ranges;
    }

    fn set(&self, source: &Source, status: &mut Status, to: State) {
        assert!(
            matches!(
                (status.state, to),
                (State::Healthy, State::Unhealthy)
                    | (State::Unhealthy, State::Rebuilding)
                    | (State::Rebuilding, State::Healthy | State::Unhealthy)
            ),
            "storage health cannot go from {:?} to {to:?}",
            status.state
        );
        self.gauge(&source.dataset, status.state).dec();
        self.gauge(&source.dataset, to).inc();
        status.state = to;
        source
            .healthy
            .store(to == State::Healthy, Ordering::Relaxed);
        source
            .rebuilding
            .store(to == State::Rebuilding, Ordering::Relaxed);
        if to == State::Healthy {
            self.refuse(source, status, Vec::new());
        }
    }

    fn gauge(&self, dataset: &str, state: State) -> Gauge {
        self.states
            .get_or_create(&StateLabels {
                dataset: dataset.to_owned(),
                state,
            })
            .clone()
    }
}

/// Records a quarantine in `engine` itself, so wrapping it quarantines it until a rebuild. Ranges listed by an earlier
/// narrowing stay listed: their damage was discarded, so they still need rebuilding.
pub fn quarantine(engine: &dyn StorageEngine) -> StorageResult<()> {
    let mut mark = WriteBatch::default();
    mark.set_revision(QUARANTINED, WHOLE);
    engine.write(mark)
}

/// Records in an empty `engine` that it replaces one that held data: quarantined whole until a rebuild validated it, with
/// the whole hash space listed as discarded, so new damage cannot narrow the quarantine to less.
pub fn emptied(engine: &dyn StorageEngine) -> StorageResult<()> {
    let mut mark = WriteBatch::default();
    mark.set_revision(QUARANTINED, WHOLE)
        .set_revision(format!("{LISTED}{:016x}-{:016x}", 0, 0), 1);
    engine.write(mark)
}

/// Records in `engine` that `ranges` hold discarded damage, while the whole instance stays quarantined; with `narrowed`,
/// that only the listed ranges stay quarantined.
pub fn list(engine: &dyn StorageEngine, ranges: &[Range], narrowed: bool) -> StorageResult<()> {
    let mut mark = WriteBatch::default();
    mark.set_revision(QUARANTINED, if narrowed { NARROWED } else { WHOLE });
    for (start, end) in ranges {
        mark.set_revision(format!("{LISTED}{start:016x}-{end:016x}"), 1);
    }
    engine.write(mark)
}

/// The ranges `snapshot`'s quarantine record lists; an error if a listing cannot be read as a range. Their data may
/// already be discarded while their subscriptions' progress remains, so they are no copy until the record is released.
pub fn listed(snapshot: &dyn Snapshot) -> StorageResult<Vec<Range>> {
    let names = snapshot.revisions_in(&[prefixed(LISTED)])?;
    names
        .keys()
        .map(|name| {
            let rest = &name[LISTED.len()..];
            let hex = |at: std::ops::Range<usize>| {
                rest.get(at).and_then(|h| u64::from_str_radix(h, 16).ok())
            };
            match (hex(0..16), rest.get(16..17), hex(17..33)) {
                (Some(start), Some("-"), Some(end)) if rest.len() == 33 => Ok((start, end)),
                _ => Err(StorageError::Corruption(ErrorContext {
                    engine: "health",
                    instance: String::new(),
                    file: None,
                    partition: Some(name.clone()),
                    detail: "unreadable quarantine listing".into(),
                })),
            }
        })
        .collect()
}

/// Removes `engine`'s quarantine record, once a rebuild validated everything it covered.
pub fn release(engine: &dyn StorageEngine) -> StorageResult<()> {
    let names = engine.snapshot()?.revisions_in(&[prefixed(LISTED)])?;
    let mut batch = WriteBatch::default();
    batch.delete_revision(QUARANTINED);
    for name in names.into_keys() {
        batch.delete_revision(name);
    }
    engine.write(batch)
}

/// `ranges` sorted, with overlapping and adjacent ones joined.
pub fn merged(mut ranges: Vec<Range>) -> Vec<Range> {
    ranges.sort_unstable();
    let mut out: Vec<Range> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match out.last_mut() {
            // A range ending at 2⁶⁴ covers everything after it.
            Some(last) if last.1 == 0 => {}
            Some(last) if range.0 <= last.1 => {
                if range.1 == 0 || range.1 > last.1 {
                    last.1 = range.1;
                }
            }
            _ => out.push(range),
        }
    }
    out
}

/// Whether `a` and `b` share a key.
fn overlap(a: &KeyRange, b: &KeyRange) -> bool {
    let ends_by = |end: &Option<Vec<u8>>, at: &[u8]| end.as_deref().is_some_and(|e| e <= at);
    a.bounds().is_some()
        && b.bounds().is_some()
        && !ends_by(&a.end, &b.start)
        && !ends_by(&b.end, &a.start)
}

/// Whether `key` lies inside `range`.
fn contains_key(range: &KeyRange, key: &[u8]) -> bool {
    range.bounds().is_some()
        && key >= range.start.as_slice()
        && range.end.as_deref().is_none_or(|end| key < end)
}

/// A wrapped engine: reports every outcome and refuses calls while its source is quarantined.
struct Monitored {
    health: Arc<StorageHealth>,
    source: Arc<Source>,
    layer: &'static str,
    /// A [`StorageHealth::wrap_replication`] handle, which also works while the source is rebuilding.
    rebuilds: bool,
    inner: Arc<dyn StorageEngine>,
}

impl Monitored {
    #[inline]
    fn is_open(&self) -> bool {
        self.source.healthy.load(Ordering::Relaxed)
            || (self.rebuilds && self.source.rebuilding.load(Ordering::Relaxed))
    }

    fn quarantined_error(&self) -> StorageError {
        StorageError::Unavailable(ErrorContext {
            engine: "health",
            instance: self.source.dataset.clone(),
            file: None,
            partition: None,
            detail: format!("{} storage is quarantined", self.layer),
        })
    }

    /// Refuses a call touching `keys` (`None`: no records, such as a revision read) always while the whole source is
    /// quarantined, and once narrowed only over a quarantined range.
    fn gate(&self, keys: Option<&KeyRange>) -> StorageResult<()> {
        if self.is_open() {
            return Ok(());
        }
        let refused = self.source.refused.read().unwrap();
        if !refused.is_empty() && !keys.is_some_and(|keys| refused.iter().any(|r| overlap(r, keys)))
        {
            return Ok(());
        }
        Err(self.quarantined_error())
    }

    /// Like [`Monitored::gate`] for a single key, avoiding `KeyRange` allocation on both healthy and narrowed paths.
    fn gate_key(&self, key: &[u8]) -> StorageResult<()> {
        if self.is_open() {
            return Ok(());
        }
        let refused = self.source.refused.read().unwrap();
        if !refused.is_empty() && !refused.iter().any(|r| contains_key(r, key)) {
            return Ok(());
        }
        Err(self.quarantined_error())
    }

    fn call<T>(&self, result: impl FnOnce() -> StorageResult<T>) -> StorageResult<T> {
        self.call_on(None, result)
    }

    fn call_key<T>(
        &self,
        key: &[u8],
        result: impl FnOnce() -> StorageResult<T>,
    ) -> StorageResult<T> {
        self.gate_key(key)?;
        let result = result();
        match &result {
            Ok(_) => self.health.succeeded(&self.source),
            Err(error) => self.failed(error),
        }
        result
    }

    /// A read of revisions, unreported when it reads only the quarantine record. Every reader of the record takes an
    /// unreadable one for the whole instance, and a whole rebuild replaces it; reporting its failure would quarantine a
    /// rebuilding source again before that restore, on every attempt (VOPR seed 163). Startup reports it itself.
    fn revisions_call<T>(
        &self,
        record: bool,
        result: impl FnOnce() -> StorageResult<T>,
    ) -> StorageResult<T> {
        if !record {
            return self.call(result);
        }
        self.gate(None)?;
        result()
    }

    fn call_on<T>(
        &self,
        keys: Option<&KeyRange>,
        result: impl FnOnce() -> StorageResult<T>,
    ) -> StorageResult<T> {
        self.gate(keys)?;
        let result = result();
        match &result {
            Ok(_) => self.health.succeeded(&self.source),
            Err(error) => self.failed(error),
        }
        result
    }

    /// Writes a batch that removes the quarantine record, unless new damage quarantined the source meanwhile. Such damage
    /// is recorded only after the state changed, which waits for this write: the removal never takes the newer record with
    /// it (#227).
    fn release(&self, batch: WriteBatch) -> StorageResult<()> {
        let written = {
            let status = self.source.status.lock().unwrap();
            if status.state == State::Unhealthy {
                return Err(self.quarantined_error());
            }
            self.inner.write(batch)
        };
        self.written(written)
    }

    /// Reports the outcome of a write.
    fn written(&self, result: StorageResult<()>) -> StorageResult<()> {
        match &result {
            Ok(()) => self.health.succeeded(&self.source),
            Err(error) => self.report(error, self.inner.health().is_err()),
        }
        result
    }

    fn failed(&self, error: &StorageError) {
        self.report(error, false);
    }

    fn report(&self, error: &StorageError, broken: bool) {
        if self.health.failed(&self.source, error, false, broken)
            && let Err(error) = quarantine(self.inner.as_ref())
        {
            tracing::warn!(%error, "could not record the quarantine; a restart will forget it");
        }
    }

    /// Reports errors met while iterating; entries already returned stay returned.
    fn reporting<'a>(&'a self, scan: Scan<'a>) -> Scan<'a> {
        Box::new(scan.inspect(move |entry| {
            if let Err(error) = entry {
                self.failed(error);
            }
        }))
    }
}

/// Whether revision `name`, or a range of names starting there, is the quarantine record.
fn record(name: &str) -> bool {
    name.starts_with(QUARANTINED)
}

impl StorageEngine for Monitored {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.call_key(key, || self.inner.get(key))
    }

    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        let scan = self.call_on(Some(range), || self.inner.scan(range))?;
        Ok(self.reporting(scan))
    }

    /// Revisions alone pass: they hold no records, and a quarantined range's are replaced when it rebuilds.
    fn write(&self, batch: WriteBatch) -> StorageResult<()> {
        if !self.is_open() {
            for op in &batch.ops {
                match op {
                    WriteOp::Put { key, .. } | WriteOp::Delete { key } => {
                        self.gate_key(key)?;
                    }
                    WriteOp::DeleteRange(range) => self.gate(Some(range))?,
                }
            }
        }
        if batch.revisions.get(QUARANTINED) == Some(&None) {
            return self.release(batch);
        }
        self.gate(None)?;
        self.written(self.inner.write(batch))
    }

    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.revisions_call(record(name), || self.inner.revision(name))
    }

    fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
        let inner = self.call(|| self.inner.snapshot())?;
        Ok(Box::new(MonitoredSnapshot { owner: self, inner }))
    }

    fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
        self.call_on(Some(&KeyRange::all()), || self.inner.restore(from))
    }

    fn disk_usage(&self) -> StorageResult<u64> {
        self.call(|| self.inner.disk_usage())
    }

    fn health(&self) -> StorageResult<()> {
        self.call(|| self.inner.health())
    }

    fn compact(&self, range: &KeyRange) -> StorageResult<()> {
        self.call_on(Some(range), || self.inner.compact(range))
    }

    fn approximate_size(&self, range: &KeyRange) -> StorageResult<u64> {
        self.call_on(Some(range), || self.inner.approximate_size(range))
    }

    /// Not reported: the rebuild verifying a quarantined instance expects to find its damage.
    fn verify(&self) -> StorageResult<()> {
        self.gate(Some(&KeyRange::all()))?;
        self.inner.verify()
    }

    fn damaged(&self, failure: &StorageError) -> Option<KeyRange> {
        self.inner.damaged(failure)
    }

    fn discard(&self, range: &KeyRange) -> StorageResult<()> {
        self.gate(Some(range))?;
        self.written(self.inner.discard(range))
    }
}

struct MonitoredSnapshot<'a> {
    owner: &'a Monitored,
    inner: Box<dyn Snapshot + 'a>,
}

impl Snapshot for MonitoredSnapshot<'_> {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.owner.call_key(key, || self.inner.get(key))
    }

    fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
        let scan = self.owner.call_on(Some(range), || self.inner.scan(range))?;
        Ok(self.owner.reporting(scan))
    }

    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.owner
            .revisions_call(record(name), || self.inner.revision(name))
    }

    fn revisions(&self) -> StorageResult<BTreeMap<String, u64>> {
        self.owner.call(|| self.inner.revisions())
    }

    fn revisions_in(
        &self,
        ranges: &[crate::storage::Names],
    ) -> StorageResult<BTreeMap<String, u64>> {
        let end = prefixed(QUARANTINED).1;
        let only_record =
            !ranges.is_empty() && ranges.iter().all(|(from, to)| record(from) && *to <= end);
        self.owner
            .revisions_call(only_record, || self.inner.revisions_in(ranges))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/health/storage.rs"]
mod tests;
