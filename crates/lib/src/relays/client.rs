//! One bounded relay session per process, with atomic, selector-scoped local progress.

mod consumer;
mod driver;
mod handoff;
mod intake;
mod markers;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use prost::Message;
#[cfg(test)]
use sha2::Digest;
#[cfg(test)]
use tokio::sync::mpsc;
use tonic::Status;

use super::ranges::{self, Range};
#[cfg(test)]
use crate::placement::hash_of;
use crate::placement::valid_span;
use crate::replication::log::Watched;
use crate::replication::pb;
#[cfg(test)]
use crate::storage::l2_key;
use crate::storage::{StorageEngine, StorageResult, WriteBatch, prefixed};
use crate::transport::Peers;

use consumer::Consumer;
use driver::{Driver, IDLE};
#[cfg(test)]
use handoff::{join, narrow, settle};
#[cfg(test)]
use intake::{Action, Intake};
#[cfg(test)]
use markers::marker_prefix;
use markers::{Names, held, marker_range};

pub(super) use consumer::bootstrap_digest;
pub use markers::{applied_at, applied_ranges};

#[derive(Clone, Debug)]
pub struct Selection {
    pub dataset: String,
    pub namespace: String,
}

/// A whole namespace stored under `prefix`. With an empty namespace and `span` set, instead a hash range `(start,
/// end)` (`end` 0 meaning 2⁶⁴) followed in every namespace of the dataset and stored in the hash-first L2 layout
/// ([`crate::storage::l2_key`]); `prefix` is then unused (#22 / B-21).
pub struct Target {
    pub selection: Selection,
    pub engine: Arc<dyn StorageEngine>,
    pub prefix: Vec<u8>,
    pub span: Option<(u64, u64)>,
}

/// `(dataset, namespace, range)`: the stream one consumer applies.
type Scope = (String, String, Option<(u64, u64)>);
/// A range followed in every namespace of a dataset, with the engine its namespaces' consumers write to.
type Groups = BTreeMap<(String, (u64, u64)), Arc<dyn StorageEngine>>;
/// The latest rebuild requested per dataset ([`Rebuilder`]): its generation, and the ranges it covers (all when empty).
type Rebuilds = Arc<Watched<BTreeMap<String, (u64, Vec<Range>)>>>;
/// This process's current entry; its status is `draining` once [`Session::drain`] starts.
type Membership = Arc<Watched<pb::Member>>;

/// The ranges this process follows, and those relays push to a member (#22 / B-21).
struct Pushed {
    groups: Groups,
    /// Dataset → the engine its pushed ranges are stored in; datasets the process does not carry are absent.
    ranged: BTreeMap<String, Arc<dyn StorageEngine>>,
    /// The member's node ID and the scope of its own membership view, which confirms revokes.
    me: Option<(String, Scope)>,
    /// The latest pushed set per dataset, applied once the member's view reaches its revision.
    pending: BTreeMap<String, pb::Ranges>,
    /// Ranges unfollowed on this connection; frames the relay sent before the unfollow are dropped.
    retired: BTreeSet<(String, Range)>,
    /// Per dataset, held ranges the latest applied set merged, joined once their consumers agree (#66 / B-61).
    merges: BTreeMap<String, Vec<ranges::Merge>>,
    /// What the member holds of each dataset no relay streams (#114 / S-06).
    holdings: BTreeMap<String, Arc<dyn Holdings>>,
    /// The last set of each such dataset applied on this connection, acknowledged again with each new report.
    applied: BTreeMap<String, pb::Ranges>,
    /// Bumped by [`Session::report`].
    reports: Arc<Watched<u64>>,
}

/// A member's own record of which ranges of a dataset no relay streams (`volume`) it holds a complete copy of (#114 /
/// S-06, `docs/spec/handoff.tla` with `Reported`). The relay counts the member ready for a range only from its report.
/// For a streamed dataset that reports holdings (`cdn`), what the streamed data names that the member fetches itself
/// (#91 / B-43, `Bytes`): the relay needs the report as well as the streams.
pub trait Holdings: Send + Sync {
    /// Called once the member's own view has reached the pushed set `spans`, with the member's generation of each, and
    /// confirms every held range the set drops, before the set is acknowledged. Forgets, durably, any held range outside `spans` or held for another generation, so a
    /// range revoked and assigned again is copied again. Returns the held ranges with their generations, which the
    /// acknowledgement reports. `confirmed` holds what [`Holdings::all`] returned when the drops were confirmed: a held
    /// range outside it (a copy that finished since) must not be forgotten unconfirmed, and the call then fails.
    fn settle(
        &self,
        dataset: &str,
        spans: &[pb::Span],
        generations: &[u64],
        confirmed: &[pb::Span],
    ) -> Result<Vec<(pb::Span, u64)>, Status>;
    /// The held ranges inside the set already settled, for a report after a copy. Forgets nothing: the member's view
    /// may already be ahead of that set, and a copy it made for the newer assignment must stay held.
    fn held(&self, dataset: &str, spans: &[pb::Span], generations: &[u64]) -> Vec<(pb::Span, u64)>;
    /// Every range held, of any generation, so a pushed set's drops can be confirmed before [`Holdings::settle`].
    fn all(&self, dataset: &str) -> Vec<pb::Span>;
}

fn span(range: Option<(u64, u64)>) -> Option<pb::Span> {
    range.map(|(start, end)| pb::Span { start, end })
}

fn range(span: Option<&pb::Span>) -> Option<(u64, u64)> {
    span.map(|s| (s.start, s.end))
}

/// Whether a rebuild of `ranges` (all when empty) covers a scope over `span` (a whole namespace when `None`).
fn covers(ranges: &[Range], span: Option<Range>) -> bool {
    ranges.is_empty() || span.is_some_and(|span| ranges.iter().any(|r| ranges::overlaps(*r, span)))
}

/// Whether `status` came from this process's own storage, as [`storage`] marks it.
fn local(status: &Status) -> bool {
    status.metadata().get("bedrock-local-error").is_some()
}

fn storage(error: crate::storage::StorageError) -> Status {
    let mut status = Status::internal(error.to_string());
    status
        .metadata_mut()
        .insert("bedrock-local-error", "true".parse().unwrap());
    status
}

fn changed(progress: &Mutex<Progress>, changes: &Watched<u64>, update: impl FnOnce(&mut Progress)) {
    update(&mut progress.lock().unwrap());
    changes.update(|version| *version = version.wrapping_add(1));
}

#[derive(Default)]
struct Progress {
    connected: bool,
    scopes: BTreeMap<Scope, (u64, Option<u64>, bool)>,
    error: Option<Status>,
    /// The latest rebuild generation each scope was validated after.
    rebuilt: BTreeMap<Scope, u64>,
    /// Freshness proofs of the namespaces this session proves (#140 / B-57b).
    fresh: super::fresh::Proofs,
}

/// Whether a session's proven namespaces are current, evaluated when asked (#140 / B-57b). The default proves nothing.
#[derive(Clone, Default)]
pub struct Proven(Arc<Mutex<Progress>>);

impl Proven {
    /// A proof, as of now, that the writer's head of the namespace is `head`, for the namespace's stream and a range
    /// stream that covers every point, which have applied `applied`, `validated` or not. For tests outside this crate.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with(dataset: &str, namespace: &str, head: u64, applied: u64, validated: bool) -> Self {
        let proven = Proven::default();
        {
            let mut state = proven.0.lock().unwrap();
            for range in [None, Some((0, 0))] {
                let scope = (dataset.to_owned(), namespace.to_owned(), range);
                state.scopes.insert(scope, (applied, None, validated));
            }
            state
                .fresh
                .prove((dataset.to_owned(), namespace.to_owned()));
            let now = crate::monotonic_now();
            for mut answer in state.fresh.asks(now) {
                answer.head = head;
                state.fresh.answer(&answer, now);
            }
        }
        proven
    }

    /// Whether the session has applied the writer's head of a proven namespace as of less than
    /// [`super::fresh::BOUND`] ago: false without such a proof, so callers that need freshness fail closed.
    pub fn fresh(&self, dataset: &str, namespace: &str) -> bool {
        let state = self.0.lock().unwrap();
        let applied = state
            .scopes
            .get(&(dataset.to_owned(), namespace.to_owned(), None))
            .filter(|(_, _, validated)| *validated)
            .map(|(applied, _, _)| *applied);
        state.fresh.fresh(
            &(dataset.to_owned(), namespace.to_owned()),
            applied,
            crate::monotonic_now(),
        )
    }

    /// [`Proven::fresh`] for a ranged follower (#92 / B-44): its validated range stream covering `point` has applied the
    /// writer's head of the namespace as of less than [`super::fresh::BOUND`] ago. A range's stream advances past writes
    /// outside it, so its applied revision is comparable with the namespace's head.
    pub fn fresh_at(&self, dataset: &str, namespace: &str, point: u64) -> bool {
        let state = self.0.lock().unwrap();
        let applied = state
            .scopes
            .iter()
            .find(|((d, n, range), (_, _, validated))| {
                *validated
                    && d == dataset
                    && n == namespace
                    && range.is_some_and(|(start, end)| start <= point && (end == 0 || point < end))
            })
            .map(|(_, (applied, _, _))| *applied);
        state.fresh.fresh(
            &(dataset.to_owned(), namespace.to_owned()),
            applied,
            crate::monotonic_now(),
        )
    }
}

/// Owns its reconnecting task. Drop aborts it; `stop` joins before storage reuse.
pub struct Session {
    progress: Arc<Mutex<Progress>>,
    changes: Arc<Watched<u64>>,
    rebuilds: Rebuilds,
    task: tokio::task::JoinHandle<()>,
    member: Option<Membership>,
    reports: Arc<Watched<u64>>,
}

impl Session {
    /// Starts a reconnecting relay session for `targets`. Returns an invalid-argument status for missing upstreams or
    /// invalid or duplicate selections, an internal status for local storage errors, and a data-loss status for
    /// corrupt persisted selector state during startup.
    pub fn start(
        peers: Arc<Peers>,
        upstreams: Vec<String>,
        targets: Vec<Target>,
    ) -> Result<Self, Status> {
        Self::open(
            peers,
            upstreams,
            targets,
            None,
            BTreeMap::new(),
            BTreeMap::new(),
        )
    }

    /// Like [`Session::start`], announcing `member` to the relays, which makes this process a cell member (B-12).
    /// Relays push the member the L2 ranges it owns per dataset; `ranged` maps each dataset it carries to the engine
    /// those ranges are stored in (#22 / B-21). `targets` must include the member's own membership view
    /// ([`crate::membership::View`]), which confirms revokes. The member announces only the ranged datasets in
    /// `ranged`, so placement never gives it ranges it would not follow.
    /// Returns an invalid-argument status if `member` is invalid or not ready, or if `ranged` is not empty and `targets`
    /// lack the membership view, and propagates startup errors as in [`Session::start`].
    pub fn join(
        peers: Arc<Peers>,
        upstreams: Vec<String>,
        targets: Vec<Target>,
        member: pb::Member,
        ranged: BTreeMap<String, Arc<dyn StorageEngine>>,
    ) -> Result<Self, Status> {
        Self::join_holding(peers, upstreams, targets, member, ranged, BTreeMap::new())
    }

    /// Like [`Session::join`], where every acknowledgement of a pushed set of a dataset that
    /// [`crate::datasets::capabilities::reports_holdings`] (`cdn`) also reports what `holdings` says it holds (#91 /
    /// B-43). Its relay keeps only spans whose streams this session had acknowledged through their target by then: a
    /// range whose copy is incomplete names nothing it lacks (`docs/spec/handoff.tla` with `Bytes`, bug `vacuous`). Call
    /// [`Session::report`] when that changes, and after the streams catch up.
    /// Returns an invalid-argument status for holdings of any other dataset, or of one not in `ranged`, and for a ranged
    /// dataset that reports holdings without them (so [`Session::join`] cannot range one).
    pub fn join_holding(
        peers: Arc<Peers>,
        upstreams: Vec<String>,
        targets: Vec<Target>,
        mut member: pb::Member,
        ranged: BTreeMap<String, Arc<dyn StorageEngine>>,
        holdings: BTreeMap<String, Arc<dyn Holdings>>,
    ) -> Result<Self, Status> {
        if holdings
            .keys()
            .any(|d| !crate::datasets::capabilities::reports_holdings(d) || !ranged.contains_key(d))
        {
            return Err(Status::invalid_argument(
                "only ranged datasets that report holdings take them",
            ));
        }
        // Without a report such a dataset would never be ready (#91 / B-43).
        if ranged.keys().any(|d| {
            crate::datasets::capabilities::reports_holdings(d) && !holdings.contains_key(d)
        }) {
            return Err(Status::invalid_argument(
                "a ranged dataset that reports holdings needs them",
            ));
        }
        member
            .datasets
            .retain(|d| !super::pushed(d) || ranged.contains_key(d));
        member.unhealthy.retain(|d| member.datasets.contains(d));
        crate::membership::validate(&member)?;
        if member.status != pb::member::Status::Ready as i32 {
            return Err(Status::invalid_argument("a joining member must be ready"));
        }
        Self::open(peers, upstreams, targets, Some(member), ranged, holdings)
    }

    /// Like [`Session::join`] for a member of datasets no relay streams (`volume`): it copies their ranges itself, and
    /// every acknowledgement of a pushed set reports what `holdings` says it holds (#114 / S-06). Call
    /// [`Session::report`] when that changes.
    pub fn join_reporting(
        peers: Arc<Peers>,
        upstreams: Vec<String>,
        targets: Vec<Target>,
        member: pb::Member,
        holdings: BTreeMap<String, Arc<dyn Holdings>>,
    ) -> Result<Self, Status> {
        if holdings.keys().any(|d| super::pushed(d)) {
            return Err(Status::invalid_argument(
                "only datasets no relay streams report their holdings",
            ));
        }
        crate::membership::validate(&member)?;
        if member.status != pb::member::Status::Ready as i32 {
            return Err(Status::invalid_argument("a joining member must be ready"));
        }
        Self::open(
            peers,
            upstreams,
            targets,
            Some(member),
            BTreeMap::new(),
            holdings,
        )
    }

    /// Acknowledges the latest applied sets again with fresh reports, after a copy finished.
    pub fn report(&self) {
        self.reports.update(|v| *v = v.wrapping_add(1));
    }

    /// [`Session::report`] for a task that does not own the session.
    pub fn reporter(&self) -> impl Fn() + Send + Sync + 'static {
        let reports = self.reports.clone();
        move || reports.update(|v| *v = v.wrapping_add(1))
    }

    fn open(
        peers: Arc<Peers>,
        upstreams: Vec<String>,
        mut targets: Vec<Target>,
        member: Option<pb::Member>,
        ranged: BTreeMap<String, Arc<dyn StorageEngine>>,
        holdings: BTreeMap<String, Arc<dyn Holdings>>,
    ) -> Result<Self, Status> {
        if upstreams.is_empty() {
            return Err(Status::invalid_argument("upstreams are required"));
        }
        // Ranges held before a restart resume where they left off until the relays push the current set. One that cannot
        // be read waits for that push: the session must start, because storage is rebuilt through it (#23 / B-22).
        for (dataset, engine) in &ranged {
            let ranges = match held(engine.as_ref(), dataset) {
                Err(error) if local(&error) => {
                    tracing::warn!(%dataset, %error, "held ranges unreadable; waiting for the relays");
                    continue;
                }
                ranges => ranges?,
            };
            for range in ranges {
                let target = Target {
                    selection: Selection {
                        dataset: dataset.clone(),
                        namespace: String::new(),
                    },
                    engine: engine.clone(),
                    prefix: Vec::new(),
                    span: Some(range),
                };
                match Consumer::resumed(&target, range) {
                    Err(error) if local(&error) => {
                        tracing::warn!(%dataset, %error, "held range unreadable; waiting for the relays");
                    }
                    resumed => {
                        resumed?;
                        targets.push(target);
                    }
                }
            }
        }
        let mut consumers = BTreeMap::new();
        let mut groups = Groups::new();
        let mut state = Progress::default();
        for target in targets {
            let resumed = match target.span {
                Some(range) => {
                    let dataset = target.selection.dataset.clone();
                    if !target.selection.namespace.is_empty()
                        || !super::pushed(&dataset)
                        || !valid_span(&pb::Span {
                            start: range.0,
                            end: range.1,
                        })
                    {
                        return Err(Status::invalid_argument("invalid relay range selection"));
                    }
                    // Read again: damage found in a later range quarantines the engine after the read above passed,
                    // and then this range waits for the relays too.
                    let mut resumed = match Consumer::resumed(&target, range) {
                        Err(error) if local(&error) => {
                            tracing::warn!(%dataset, %error, "held range unreadable; waiting for the relays");
                            continue;
                        }
                        resumed => resumed?,
                    };
                    let held: BTreeSet<Scope> = resumed.iter().map(Consumer::scope).collect();
                    let missing = match Consumer::missing(
                        &dataset,
                        range,
                        &target.engine,
                        |scope| held.contains(scope),
                    ) {
                        Err(error) if local(&error) => {
                            tracing::warn!(%dataset, %error, "held range unreadable; waiting for the relays");
                            continue;
                        }
                        missing => missing?,
                    };
                    resumed.extend(missing);
                    if groups.insert((dataset, range), target.engine).is_some() {
                        return Err(Status::invalid_argument("duplicate relay range"));
                    }
                    resumed
                }
                None => vec![Consumer::new(target)?],
            };
            for consumer in resumed {
                let scope = consumer.scope();
                state.scopes.insert(
                    scope.clone(),
                    (consumer.applied, None, consumer.validated()),
                );
                if consumers.insert(scope, consumer).is_some() {
                    return Err(Status::invalid_argument("duplicate relay scope"));
                }
            }
        }
        let pushed = Pushed {
            groups,
            ranged,
            me: member.as_ref().map(|m| {
                let view = crate::membership::namespace(&m.service, &m.cell);
                (
                    m.node_id.clone(),
                    (crate::membership::DATASET.to_owned(), view, None),
                )
            }),
            pending: BTreeMap::new(),
            retired: BTreeSet::new(),
            merges: BTreeMap::new(),
            holdings,
            applied: BTreeMap::new(),
            reports: Arc::new(Watched::new(0)),
        };
        let reports = pushed.reports.clone();
        // Without its own view a member could never confirm a revoke or acknowledge a pushed set.
        if !(pushed.ranged.is_empty() && pushed.holdings.is_empty())
            && !pushed
                .me
                .as_ref()
                .is_some_and(|(_, view)| consumers.contains_key(view))
        {
            return Err(Status::invalid_argument(
                "pushed ranges need the member's membership view",
            ));
        }
        let progress = Arc::new(Mutex::new(state));
        let changes = Arc::new(Watched::new(0));
        let rebuilds = Rebuilds::default();
        let member = member.map(|member| Arc::new(Watched::new(member)));
        let driver = Driver {
            peers,
            consumers,
            pushed,
            progress: progress.clone(),
            changes: changes.clone(),
            rebuilds: rebuilds.clone(),
            member: member.clone(),
        };
        let task = tokio::spawn(driver.run(upstreams));
        Ok(Self {
            progress,
            changes,
            rebuilds,
            task,
            member,
            reports,
        })
    }

    pub fn ready(&self) -> bool {
        self.ready_except(&BTreeSet::new())
    }

    /// Whether the session is connected and every scope outside `datasets` is validated and applied through its known
    /// head. A connected session with no remaining scopes is ready. Exclude quarantined datasets (B-14) as needed.
    pub fn ready_except(&self, datasets: &BTreeSet<String>) -> bool {
        let state = self.progress.lock().unwrap();
        state.connected
            && state
                .scopes
                .iter()
                .filter(|((dataset, _, _), _)| !datasets.contains(dataset))
                .all(|(_, (applied, head, validated))| {
                    *validated && head.is_some_and(|head| *applied >= head)
                })
    }

    /// Asks the relays every [`super::fresh::POLL`] how current the writer's head of a followed whole namespace is
    /// (#140 / B-57b). Only a pushed dataset's fixed namespaces can be proven.
    pub fn prove(&self, dataset: &str, namespace: &str) -> Result<(), Status> {
        if !super::fresh::askable(dataset, namespace) {
            return Err(Status::invalid_argument(
                "only a pushed dataset's fixed namespaces can be proven fresh",
            ));
        }
        self.progress
            .lock()
            .unwrap()
            .fresh
            .prove((dataset.to_owned(), namespace.to_owned()));
        Ok(())
    }

    /// A handle that tells whether this session's proven namespaces are current, for as long as the caller keeps it.
    pub fn proven(&self) -> Proven {
        Proven(self.progress.clone())
    }

    /// Most recent connection, protocol or local storage failure, for readiness diagnostics.
    pub fn error(&self) -> Option<Status> {
        self.progress.lock().unwrap().error.clone()
    }

    /// The validated revision applied for a whole-namespace scope, or `None` if it is absent or not validated.
    pub fn applied(&self, dataset: &str, namespace: &str) -> Option<u64> {
        self.progress
            .lock()
            .unwrap()
            .scopes
            .get(&(dataset.to_owned(), namespace.to_owned(), None))
            .filter(|(_, _, validated)| *validated)
            .map(|(applied, _, _)| *applied)
    }

    /// Graceful shutdown of a member: announces `draining`, closes the stream once the relay has it, then stops.
    /// Cell relays remove a drained member without waiting out the grace period (B-12).
    pub async fn drain(mut self) {
        if let Some(member) = &self.member {
            member.update(|m| m.status = pb::member::Status::Draining as i32);
            // A finished task must not be polled again.
            if tokio::time::timeout(IDLE, &mut self.task).await.is_ok() {
                return;
            }
        }
        self.stop().await;
    }

    /// Announces the datasets whose local storage is quarantined or rebuilding (#13 / B-14), and for those quarantined
    /// only in part, the ranges that are (#103 / B-62). The relays publish them with this member's entry. Datasets the
    /// member did not announce are dropped: the relays would refuse them.
    pub fn set_unhealthy(
        &self,
        unhealthy: &BTreeSet<String>,
        damaged: &BTreeMap<String, Vec<Range>>,
    ) {
        let Some(member) = &self.member else { return };
        let current = member.get();
        let announced = |d: &String| current.datasets.contains(d) && unhealthy.contains(d);
        let unhealthy: Vec<String> = unhealthy.iter().filter(|d| announced(d)).cloned().collect();
        let damaged: Vec<pb::Damaged> = damaged
            .iter()
            .filter(|(d, _)| announced(d))
            .map(|(dataset, ranges)| pb::Damaged {
                dataset: dataset.clone(),
                spans: ranges
                    .iter()
                    .map(|r| pb::Span {
                        start: r.0,
                        end: r.1,
                    })
                    .collect(),
            })
            .collect();
        if (&unhealthy, &damaged) != (&current.unhealthy, &current.damaged) {
            member.update(|m| {
                m.unhealthy = unhealthy;
                m.damaged = damaged;
            });
        }
    }

    /// Announces the approximate stored bytes of the ranges this member holds (#111 / S-03); the relays publish them with
    /// its entry for placement. Callers send only changes worth a membership write.
    pub fn set_sizes(&self, sizes: Vec<pb::RangeSize>) {
        let Some(member) = &self.member else { return };
        if member.get().sizes != sizes {
            member.update(|m| m.sizes = sizes);
        }
    }

    /// Stop and join the task before replacing or reusing its local storage.
    pub async fn stop(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }

    /// Waits for validated durable coverage of a whole-namespace scope through `revision`. The caller supplies its
    /// read deadline; an absent scope can wait indefinitely.
    pub async fn wait_for(&self, dataset: &str, namespace: &str, revision: u64) {
        let scope = (dataset.to_owned(), namespace.to_owned(), None);
        loop {
            let generation = self.changes.get();
            if self
                .progress
                .lock()
                .unwrap()
                .scopes
                .get(&scope)
                .is_some_and(|(applied, _, validated)| *validated && *applied >= revision)
            {
                return;
            }
            self.changes.wait_until(|now| *now != generation).await;
        }
    }

    /// Re-bootstraps `dataset`'s subscriptions on request, for rebuilding its local storage (#23 / B-22).
    pub fn rebuilder(&self, dataset: &str) -> Rebuilder {
        Rebuilder {
            dataset: dataset.to_owned(),
            progress: self.progress.clone(),
            changes: self.changes.clone(),
            rebuilds: self.rebuilds.clone(),
        }
    }
}

/// Makes one dataset's subscriptions, or those of some of its ranges, install fresh verified bootstraps, as after a local
/// storage failure.
#[derive(Clone)]
pub struct Rebuilder {
    dataset: String,
    progress: Arc<Mutex<Progress>>,
    changes: Arc<Watched<u64>>,
    rebuilds: Rebuilds,
}

impl Rebuilder {
    /// `ranges` together with every L2 range this dataset's subscriptions hold in `engine` that overlaps them: a range
    /// rebuilds through its whole subscription, so all of it must stay quarantined and be discarded (#103 / B-62).
    pub fn widen(&self, engine: &dyn StorageEngine, ranges: &[Range]) -> StorageResult<Vec<Range>> {
        let held = held(engine, &self.dataset).map_err(|status| {
            crate::storage::StorageError::Unavailable(crate::storage::ErrorContext {
                engine: "relay",
                instance: self.dataset.clone(),
                file: None,
                partition: None,
                detail: status.message().to_owned(),
            })
        })?;
        let mut widened = ranges.to_vec();
        widened.extend(
            held.into_iter()
                .filter(|h| ranges.iter().any(|r| ranges::overlaps(*r, *h))),
        );
        Ok(widened)
    }

    /// Removes the stored progress of the range subscriptions overlapping `ranges` from `engine`, whose records there were
    /// discarded (#103 / B-62): a subscription started later, after a restart say, then bootstraps instead of resuming
    /// from a position whose data is gone. The marks that the ranges are held stay, which tell them from new ones (#227).
    pub fn forget(&self, engine: &dyn StorageEngine, ranges: &[Range]) -> StorageResult<()> {
        let prefix = format!("relay:range:{}:", self.dataset);
        let markers = engine.snapshot()?.revisions_in(&[prefixed(&prefix)])?;
        let mut batch = WriteBatch::default();
        for name in markers.into_keys() {
            let rest = &name[prefix.len()..];
            let Some(range) = marker_range(rest) else {
                continue;
            };
            if !ranges.iter().any(|r| ranges::overlaps(*r, range)) {
                continue;
            }
            let names = Names::of(&self.dataset, &rest[34..], &[], Some(range));
            for name in [names.active, names.revision, names.pending] {
                batch.delete_revision(name);
            }
        }
        engine.write(batch)
    }

    /// Abandons each subscription's current coverage, recovers it from a new bootstrap, and returns once every one is
    /// validated again: bootstrap checksum verified, then confirmed through the relay's head. With `ranges`, only the
    /// range subscriptions overlapping them. The caller bounds the wait. A range no subscription covers waits for
    /// nothing: its data was discarded and its progress with it, so a later subscription bootstraps it (#103 / B-62): the
    /// range's marker says so after [`Rebuilder::forget`], and [`crate::health::storage::EMPTIED`] after a wipe (#227).
    pub async fn rebuild(&self, ranges: &[Range]) {
        let mut generation = 0;
        self.rebuilds.update(|requested| {
            let entry = requested.entry(self.dataset.clone()).or_default();
            *entry = (entry.0 + 1, ranges.to_vec());
            generation = entry.0;
        });
        loop {
            let seen = self.changes.get();
            {
                let state = self.progress.lock().unwrap();
                let rebuilt = state
                    .scopes
                    .iter()
                    .filter(|((dataset, _, span), _)| {
                        *dataset == self.dataset && covers(ranges, *span)
                    })
                    .all(|(scope, (_, _, validated))| {
                        *validated && state.rebuilt.get(scope) >= Some(&generation)
                    });
                if rebuilt {
                    return;
                }
            }
            self.changes.wait_until(|now| *now != seen).await;
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
#[path = "../../tests/unit/relays/client.rs"]
mod tests;
