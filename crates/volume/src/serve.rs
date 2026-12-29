//! The `Volume` gRPC service: owner checks, leases and metrics around [`Store`] (#111 / S-03).
//!
//! - **Owner check.** A node serves an actor only while its cell's `volume` directory lists it as a `ready` or
//!   `leaving` owner of the range holding the actor's hash, and, once [`Service::with_repair`] gates it, while it holds a
//!   complete copy of that range (#114 / S-06): a `populating` owner, or one that lost its disk, may lack the data.
//! - **Confirmation.** A node cut off from its relays goes on serving from its last directory, although another node may
//!   have its ranges by now. So it takes a new reservation, claim or import only while a majority of the relays
//!   confirmed the range within [`crate::repair::CONFIRMED`] (#268). Appends, reads and heartbeats need no confirmation.
//! - **Repair.** `Repair` serves a copy only of a range this node holds. With `seal` it must be the range's `leaving`
//!   owner, and it seals the span before the first record goes out.
//! - **Leases.** Each Compute host heartbeats once per second; an actor's lease is live while its holder's host was seen
//!   within [`LEASE`]. A restarted node has seen no one yet, so for its first [`LEASE`] it treats every holder as live.
//!   It does the same for a range it just received, whose holders heartbeat the old owner (#259). The reply counts the
//!   ranges this node sealed, so a host learns that its older proofs may be void.
//!   A heartbeat also names claims its host stopped running without a `RELEASE`; their leases end at once (#124 / S-16).
//! - **Deleted namespaces.** `Close` marks a Durable Object namespace as deleted on this node, whatever its ranges (#245).
//!   Heartbeat replies name it for a while, which stops the holders of its objects, and copies of ranges carry the mark.
//! - **Callers.** Over mutual TLS, holder calls must come from that holder's Compute host, and `Truncate` and `Repair`
//!   from a volume node. A claimant recovers its log through `Log`, which only the holder the slot promised may read.
//! - **Blocking.** Store calls wait on fsyncs and actor locks, so they run off the async workers.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use bedrock_lib::actors::Kind;
use bedrock_lib::admin::Admin;
use bedrock_lib::placement::{self, Directory};
use bedrock_lib::transport::Caller;
use bedrock_lib::volume as pb;
use futures_util::{StreamExt, stream};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prost::Message;
use tokio::time::Instant;
use tonic::{Request, Response, Status};

use crate::cold::{self, Cold};
use crate::store::{self, Actor, Store};

/// How long a holder's host stays live after its last heartbeat (§5 Lease).
pub const LEASE: Duration = Duration::from_secs(5);
/// How long an append past this slot's log end waits for its first slot cell's range database to hold what the slot
/// lacks (#124 / S-16): longer than a reader takes to see a flush (its manifest poll is 1 s), and short enough that
/// other cells are tried within [`GAP_LOOKUP`]. A holder that still has the entries then hears the gap and sends them,
/// rather than timing out and sending the same append.
pub const GAP_WAIT: Duration = Duration::from_millis(1200);
/// The whole S3 lookup of an append gap, under the holder's 2 s call. Past it the append answers `UNAVAILABLE`, which
/// the holder retries: S3 confirmed nothing, so the holder must not take it for a gap and drop the slot.
pub const GAP_LOOKUP: Duration = Duration::from_millis(1800);
/// How long one heartbeat spends recording ended claims, well under the host's 2 s call; the rest wait for the next.
pub const ENDING_BUDGET: Duration = Duration::from_millis(500);
/// Concurrent `end_lease` fsyncs per heartbeat so RocksDB group-commits across ended actors.
/// Kept sequential under `cfg(madsim)` for deterministic execution.
#[cfg(not(madsim))]
const END_LEASE_CONCURRENCY: usize = 16;
#[cfg(madsim)]
const END_LEASE_CONCURRENCY: usize = 1;
const COMPUTE: &str = "compute";
const VOLUME: &str = bedrock_lib::datasets::capabilities::VOLUME;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct KindLabel {
    kind: &'static str,
}

fn label(kind: i32) -> KindLabel {
    KindLabel {
        kind: Kind::try_from(kind).map_or("unknown", Kind::as_str),
    }
}

type Latency = Family<KindLabel, Histogram, fn() -> Histogram>;

/// Labelled only by `cell`, `dc` (on the sub-registry) and actor kind; per-actor detail is for introspection.
struct Metrics {
    fsync: Latency,
    overlay: Family<KindLabel, Gauge>,
    expiries: Family<KindLabel, Counter>,
    /// Holder heartbeats taken: one per second per Compute host with actors here (`statefull/v2.md` §12 question 7).
    heartbeats: Counter,
}

impl Metrics {
    fn new(admin: &Admin, cell: &str, dc: &str) -> Self {
        let metrics = Metrics {
            fsync: Family::new_with_constructor(|| {
                Histogram::new(exponential_buckets(0.000_05, 2.0, 16))
            }),
            overlay: Family::default(),
            expiries: Family::default(),
            heartbeats: Counter::default(),
        };
        admin.register_labelled(
            vec![("cell", cell.to_owned()), ("dc", dc.to_owned())],
            |registry| {
                registry.register(
                    "volume_commit_fsync_seconds",
                    "Synced batch time of appends and truncations",
                    metrics.fsync.clone(),
                );
                registry.register(
                    "volume_overlay_bytes",
                    "Keys and records in the overlay, not yet truncated after a flush",
                    metrics.overlay.clone(),
                );
                registry.register(
                    "volume_lease_expiries",
                    "Claims that took an actor over from a holder whose lease had expired",
                    metrics.expiries.clone(),
                );
                registry.register(
                    "volume_heartbeats",
                    "Holder heartbeats this node took",
                    metrics.heartbeats.clone(),
                );
            },
        );
        metrics
    }
}

pub struct Service {
    store: Arc<Store>,
    node: String,
    /// This cell's `volume` placement directory, refreshed by [`crate::run`].
    pub directory: Arc<RwLock<Directory>>,
    leases: Arc<Leases>,
    started: Instant,
    metrics: Metrics,
    cell: String,
    /// Reads of what S3 holds (S-05); without it a read that needs S3 is refused.
    cold: Option<Arc<Cold>>,
    /// Serve only ranges the store holds a complete copy of (S-06).
    gated: bool,
    /// Appends, reads and scans served, by range, for placement (#127 / S-19).
    pub load: Arc<bedrock_lib::ranges::Load>,
}

/// When each holder host was last seen, by (cell, host).
type Leases = Mutex<BTreeMap<(String, String), Instant>>;

/// Whether `holder`'s lease is live: its host was seen within [`LEASE`], or this node started less than [`LEASE`] ago.
fn live(leases: &Leases, started: Instant, holder: &pb::Holder) -> bool {
    let now = bedrock_lib::monotonic_now();
    now.duration_since(started) < LEASE
        || leases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(holder.cell.clone(), holder.host.clone()))
            .is_some_and(|seen| now.duration_since(*seen) < LEASE)
}

/// Runs a store call on the blocking pool. Simulation runs it inline, as `bedrock_lib::relays` does, so the seed
/// decides every step.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Status> {
    bedrock_lib::blocking(work)
        .await
        .map_err(|e| Status::internal(format!("a store call failed: {e}")))
}

pub(crate) fn status(error: store::Error) -> Status {
    match error {
        store::Error::Invalid(detail) => Status::invalid_argument(detail),
        store::Error::ReplyTooLarge => Status::out_of_range("read response exceeds the byte limit"),
        store::Error::Backpressure => {
            Status::resource_exhausted("too much is not yet flushed to S3; retry later")
        }
        store::Error::Sealed => Status::unavailable(
            "a range handoff sealed this slot; its new owner serves it once ready",
        ),
        // The host counts it as a slot that did not answer: it needs the other two, and tries again.
        store::Error::Unconfirmed => {
            Status::unavailable("the relays have not confirmed this slot's range lately")
        }
        store::Error::Storage(error) => match error {
            bedrock_lib::storage::StorageError::Corruption(_) => {
                Status::data_loss(error.to_string())
            }
            _ => Status::unavailable(error.to_string()),
        },
    }
}

fn holder(holder: Option<&pb::Holder>) -> Result<&pb::Holder, Status> {
    holder
        .filter(|h| !h.cell.is_empty() && !h.host.is_empty())
        .ok_or_else(|| Status::invalid_argument("a request names its holder's cell and host"))
}

impl Service {
    /// Shares the same host leases and startup grace with the alarm scanner.
    pub fn lease_live(&self) -> crate::alarms::LeaseLive {
        let (leases, started) = (self.leases.clone(), self.started);
        Arc::new(move |holder| live(&leases, started, holder))
    }

    /// Opens the service over `store`, as node `node`, with metrics labelled by `cell` and `dc`.
    pub fn new(
        admin: &Admin,
        store: Arc<Store>,
        node: &str,
        cell: &str,
        dc: &str,
    ) -> Result<Self, Status> {
        let metrics = Metrics::new(admin, cell, dc);
        for (kind, bytes) in store.recover().map_err(status)? {
            metrics.overlay.get_or_create(&label(kind)).set(bytes);
        }
        Ok(Service {
            store,
            node: node.to_owned(),
            directory: Arc::default(),
            leases: Arc::default(),
            started: bedrock_lib::monotonic_now(),
            metrics,
            cell: cell.to_owned(),
            cold: None,
            gated: false,
            load: Arc::default(),
        })
    }

    /// `volume_overlay_bytes` of Durable Objects, for what the erase pass removes (#245).
    pub(crate) fn object_overlay(&self) -> Gauge {
        (self.metrics.overlay)
            .get_or_create(&label(Kind::Do as i32))
            .clone()
    }

    /// Serves reads of what S3 holds through `cold`.
    pub fn with_cold(mut self, cold: Arc<Cold>) -> Self {
        self.cold = Some(cold);
        self
    }

    /// Serves only ranges the store holds a complete copy of, as [`crate::repair`] records them.
    pub fn with_repair(mut self) -> Self {
        self.gated = true;
        self
    }

    /// The `NOT_IMPORTED` refusal for an actor that a DC change moves into this DC, by a topology at `version` or newer,
    /// while this slot has not been imported (S-17). `None` lets the request through.
    async fn unimported(
        &self,
        actor: Option<&pb::Actor>,
        version: u64,
    ) -> Result<Option<pb::Answer>, Status> {
        let (Some(cold), Some(wire)) = (&self.cold, actor) else {
            return Ok(None);
        };
        if !cold.moving_in(wire, version).await? {
            return Ok(None);
        }
        let (store, actor) = (self.store.clone(), self.actor(Some(wire))?);
        blocking(move || store.unimported(&actor))
            .await?
            .map_err(status)
    }

    fn cold(&self) -> Result<&Cold, Status> {
        self.cold
            .as_deref()
            .ok_or_else(|| Status::unavailable("this node has no cold tier"))
    }

    /// The caller's cell, which bounds its share of S3 reads; this node's own without mutual TLS.
    fn cell_of<T>(&self, request: &Request<T>) -> String {
        Caller::of(request).map_or_else(|| self.cell.clone(), |c| c.cell.clone())
    }

    /// The actor, once this node serves the range holding it.
    fn actor(&self, actor: Option<&pb::Actor>) -> Result<Actor, Status> {
        let actor = actor.ok_or_else(|| Status::invalid_argument("a request names its actor"))?;
        let actor = Actor::new(actor).map_err(status)?;
        self.owns(actor.hash())?;
        Ok(actor)
    }

    fn owns(&self, hash: u64) -> Result<(), Status> {
        let directory = self
            .directory
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if placement::serves(&directory, &self.node, hash)
            && (!self.gated || self.store.holds(hash))
        {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "{} is not a ready or leaving owner of the range holding {hash:016x}",
            self.node
        )))
    }

    async fn append_once(
        &self,
        actor: Actor,
        request: &Arc<pb::AppendRequest>,
    ) -> Result<store::Outcome, Status> {
        let kind = actor.kind();
        let (store, request) = (self.store.clone(), request.clone());
        let outcome = blocking(move || store.append(&actor, &request))
            .await?
            .map_err(status)?;
        self.record(kind, &outcome);
        Ok(outcome)
    }

    fn record(&self, kind: i32, outcome: &store::Outcome) {
        let label = label(kind);
        if let Some(fsync) = outcome.fsync {
            self.metrics
                .fsync
                .get_or_create(&label)
                .observe(fsync.as_secs_f64());
        }
        if outcome.overlay != 0 {
            self.metrics
                .overlay
                .get_or_create(&label)
                .inc_by(outcome.overlay);
        }
    }
}

/// Over mutual TLS, fails unless the caller runs `service`, and, for a holder's call, is that holder's host.
fn check<T>(
    request: &Request<T>,
    service: &str,
    holder: Option<&pb::Holder>,
) -> Result<(), Status> {
    let Some(caller) = Caller::of(request) else {
        return Ok(());
    };
    caller.require(&[service], holder.map(|h| h.cell.as_str()))?;
    if holder.is_some_and(|h| h.host != caller.node_id) {
        return Err(Status::permission_denied(format!(
            "{} may not act for another holder",
            caller.node_id
        )));
    }
    Ok(())
}

#[tonic::async_trait]
impl pb::volume_server::Volume for Service {
    async fn reserve(
        &self,
        request: Request<pb::ReserveRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        check(&request, COMPUTE, None)?;
        let request = request.into_inner();
        let actor = self.actor(request.actor.as_ref())?;
        if let Some(refused) = self
            .unimported(request.actor.as_ref(), request.version)
            .await?
        {
            return Ok(Response::new(refused));
        }
        let store = self.store.clone();
        let answer = blocking(move || store.reserve(&actor, request.epoch, request.version))
            .await?
            .map_err(status)?;
        Ok(Response::new(answer))
    }

    async fn claim(
        &self,
        request: Request<pb::ClaimRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        let claimant = holder(request.get_ref().holder.as_ref())?.clone();
        check(&request, COMPUTE, Some(&claimant))?;
        let request = request.into_inner();
        let actor = self.actor(request.actor.as_ref())?;
        if let Some(refused) = self
            .unimported(request.actor.as_ref(), request.version)
            .await?
        {
            return Ok(Response::new(refused));
        }
        let kind = actor.kind();
        let (store, leases, started) = (self.store.clone(), self.leases.clone(), self.started);
        let (answer, expired) = blocking(move || {
            store.claim(&actor, &claimant, request.epoch, request.version, |h| {
                store.received(actor.hash()) || live(&leases, started, h)
            })
        })
        .await?
        .map_err(status)?;
        if expired {
            self.metrics.expiries.get_or_create(&label(kind)).inc();
        }
        Ok(Response::new(answer))
    }

    async fn append(
        &self,
        request: Request<pb::AppendRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        check(
            &request,
            COMPUTE,
            Some(holder(request.get_ref().holder.as_ref())?),
        )?;
        let request = Arc::new(request.into_inner());
        let actor = self.actor(request.actor.as_ref())?;
        let hash = actor.hash();
        let outcome = self.append_once(actor, &request).await?;
        let bytes: usize = request.entries.iter().map(Message::encoded_len).sum();
        self.load
            .record(hash, 1 + bytes as u64 / bedrock_lib::ranges::APPEND_BYTES);
        // A slot whose log ends below what S3 holds skips to it, so a holder that recovered from a slot that truncated
        // can append here (S-06, `Skip` in volume.tla). The answer then names the new end, from which the holder
        // resends.
        let prev = request
            .entries
            .first()
            .map_or(0, |e| e.seq.saturating_sub(1));
        let end = outcome
            .answer
            .slot
            .as_ref()
            .map_or(0, |s| s.end.unwrap_or_default().seq);
        let behind = outcome.answer.refused == pb::Refusal::LogGap as i32 && end < prev;
        if let (true, Some(cold)) = (behind, &self.cold) {
            let (Some(pb_actor), Some(holder)) = (request.actor.as_ref(), request.holder.clone())
            else {
                return Ok(Response::new(outcome.answer));
            };
            let lookup = cold.meta(&self.cell, pb_actor, end + 1, GAP_WAIT);
            let Ok(meta) = tokio::time::timeout(GAP_LOOKUP, lookup).await else {
                return Err(Status::unavailable(
                    "S3 did not answer whether it holds what this slot lacks",
                ));
            };
            match meta {
                Ok(meta) => {
                    let actor = self.actor(Some(pb_actor))?;
                    let kind = actor.kind();
                    let store = self.store.clone();
                    let epoch = request.epoch;
                    let skipped = blocking(move || {
                        store.skip(
                            &actor,
                            &holder,
                            epoch,
                            meta.seq,
                            meta.epoch,
                            meta.alarm,
                            meta.moved(),
                        )
                    })
                    .await?
                    .map_err(status)?;
                    if let Some(skipped) = skipped {
                        self.record(kind, &skipped);
                        let retry_actor = self.actor(Some(pb_actor))?;
                        return Ok(Response::new(
                            self.append_once(retry_actor, &request).await?.answer,
                        ));
                    }
                }
                Err(error) => tracing::debug!(%error, "S3 does not hold what this slot lacks yet"),
            }
        }
        Ok(Response::new(outcome.answer))
    }

    async fn release(
        &self,
        request: Request<pb::AppendRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        let release = pb::entry::Kind::Release as i32;
        if request
            .get_ref()
            .entries
            .last()
            .is_none_or(|e| e.kind != release)
        {
            return Err(Status::invalid_argument(
                "a release ends with a RELEASE entry",
            ));
        }
        self.append(request).await
    }

    async fn heartbeat(
        &self,
        request: Request<pb::HeartbeatRequest>,
    ) -> Result<Response<pb::HeartbeatReply>, Status> {
        let host = holder(request.get_ref().holder.as_ref())?.clone();
        check(&request, COMPUTE, Some(&host))?;
        self.metrics.heartbeats.inc();
        // Claims the host no longer runs, recorded before refreshing this host's lease timestamp so
        // endings persisted in this heartbeat cannot transiently look live again. Bounded by
        // ENDING_BUDGET so the heartbeat answers well inside the host's call; the reply names those
        // recorded or of no use here (another node's range), and the host resends the rest so one
        // that could not be written now (a sealed range, a storage error) is not lost.
        // ponytail: an ending recorded while its range is sealed for a handoff stays on the old owner; carry it in the
        // copy if that shows up.
        let deadline = bedrock_lib::monotonic_now() + ENDING_BUDGET;
        let mut recorded = Vec::new();
        let mut to_end = Vec::new();
        for ended in request.into_inner().ended {
            match self.actor(ended.actor.as_ref()) {
                Ok(actor) => to_end.push((ended, actor)),
                Err(_) => recorded.push(ended),
            }
        }
        let mut endings = stream::iter(to_end.into_iter().map(|(ended, actor)| {
            let (store, holder, epoch) = (self.store.clone(), host.clone(), ended.epoch);
            async move {
                let res = blocking(move || store.end_lease(&actor, &holder, epoch)).await;
                (ended, res)
            }
        }))
        .buffered(END_LEASE_CONCURRENCY);
        loop {
            // A write that misses the deadline goes unnamed; it may still land, and the host's resend is then a no-op.
            let left = deadline.saturating_duration_since(bedrock_lib::monotonic_now());
            let Ok(next) = tokio::time::timeout(left, endings.next()).await else {
                break;
            };
            let Some((ended, ended_lease)) = next else {
                break;
            };
            match ended_lease? {
                Ok(()) => recorded.push(ended),
                Err(error) => tracing::debug!(error = %status(error), "ending a lease failed"),
            }
        }
        drop(endings);
        let now = bedrock_lib::monotonic_now();
        {
            let mut leases = self.leases.lock().unwrap_or_else(PoisonError::into_inner);
            // Hosts seen long ago no longer hold a lease here.
            leases.retain(|_, seen| now.duration_since(*seen) < LEASE);
            leases.insert((host.cell, host.host), now);
        }
        Ok(Response::new(pb::HeartbeatReply {
            ended: recorded,
            seals: self.store.seals(),
            closed: self.store.recently_closed(),
        }))
    }

    async fn read(
        &self,
        request: Request<pb::ReadRequest>,
    ) -> Result<Response<pb::ReadReply>, Status> {
        check(&request, COMPUTE, None)?;
        let cell = self.cell_of(&request);
        let request = request.into_inner();
        let actor = self.actor(request.actor.as_ref())?;
        self.load.record(actor.hash(), 1);
        let store = self.store.clone();
        let keys = request.keys;
        let (answer, mut values, missing) =
            blocking(move || store.read(&actor, &keys, request.min_seq))
                .await?
                .map_err(status)?;
        if !missing.is_empty() {
            let flushed = answer.slot.as_ref().map_or(0, |s| s.flushed);
            let keys: Vec<_> = missing.iter().map(|&i| values[i].key.clone()).collect();
            let actor = request.actor.as_ref().expect("checked by `actor`");
            let mut hot_bytes: usize = values.iter().map(|v| v.encoded_len() + 10).sum();
            for &i in &missing {
                hot_bytes -= values[i].encoded_len() + 10;
            }
            let found = self
                .cold()?
                .get(&cell, actor, flushed, &keys, store::PAGE_BYTES - hot_bytes)
                .await?;
            for (i, value) in missing.into_iter().zip(found) {
                values[i].value = value;
            }
        }
        Ok(Response::new(pb::ReadReply {
            answer: Some(answer),
            values,
        }))
    }

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<pb::ScanReply>, Status> {
        check(&request, COMPUTE, None)?;
        let cell = self.cell_of(&request);
        let request = request.into_inner();
        let parsed = request.actor.as_ref();
        let limit = request.limit.clamp(1, store::MAX_LIMIT);
        let mut start = request.start;
        let mut first_actor = Some(self.actor(parsed)?);
        self.load.record(first_actor.as_ref().unwrap().hash(), 1);
        // A page of overlay deletes can hide every S3 key up to where it ends; scan on past it.
        loop {
            let actor = match first_actor.take() {
                Some(actor) => actor,
                None => self.actor(parsed)?,
            };
            let store = self.store.clone();
            let from = start.clone();
            let (answer, overlay, more) =
                blocking(move || store.scan(&actor, &from, limit, request.min_seq))
                    .await?
                    .map_err(status)?;
            let flushed = answer.slot.as_ref().map_or(0, |s| s.flushed);
            if answer.refused != pb::Refusal::None as i32 || flushed == 0 {
                return Ok(Response::new(pb::ScanReply {
                    answer: Some(answer),
                    values: overlay,
                    more,
                }));
            }
            let actor = parsed.expect("checked by `actor`");
            let (stored, stored_more) = self
                .cold()?
                .scan(&cell, actor, flushed, &start, limit as usize)
                .await?;
            let envelope = pb::ScanReply {
                answer: Some(answer.clone()),
                more: true,
                ..Default::default()
            }
            .encoded_len();
            let (values, more, next) = cold::merge(
                overlay,
                more,
                stored,
                stored_more,
                limit as usize,
                bedrock_lib::kv::MAX_MESSAGE_BYTES.saturating_sub(envelope),
            );
            if !values.is_empty() || !more {
                return Ok(Response::new(pb::ScanReply {
                    answer: Some(answer),
                    values,
                    more,
                }));
            }
            if next <= start {
                return Err(Status::out_of_range(
                    "scan value exceeds the reply byte limit",
                ));
            }
            start = next;
        }
    }

    async fn log(
        &self,
        request: Request<pb::LogRequest>,
    ) -> Result<Response<pb::LogReply>, Status> {
        let claimant = holder(request.get_ref().holder.as_ref())?.clone();
        check(&request, COMPUTE, Some(&claimant))?;
        let request = request.into_inner();
        let actor = self.actor(request.actor.as_ref())?;
        let store = self.store.clone();
        let (answer, entries, more) = blocking(move || {
            store.log(
                &actor,
                &claimant,
                request.epoch,
                request.from,
                request.limit,
            )
        })
        .await?
        .map_err(status)?;
        Ok(Response::new(pb::LogReply {
            answer: Some(answer),
            entries,
            more,
        }))
    }

    async fn truncate(
        &self,
        request: Request<pb::TruncateRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        check(&request, VOLUME, None)?;
        let request = request.into_inner();
        let actor = self.actor(request.actor.as_ref())?;
        let kind = actor.kind();
        let store = self.store.clone();
        let outcome = blocking(move || store.truncate(&actor, request.through))
            .await?
            .map_err(status)?;
        self.record(kind, &outcome);
        Ok(Response::new(outcome.answer))
    }

    async fn import(
        &self,
        request: Request<pb::ImportRequest>,
    ) -> Result<Response<pb::Answer>, Status> {
        check(&request, COMPUTE, None)?;
        let request = request.into_inner();
        let actor = self.actor(request.actor.as_ref())?;
        let store = self.store.clone();
        let answer = blocking(move || {
            store.import(
                &actor,
                request.epoch,
                request.seq,
                request.alarm_ms,
                request.version,
            )
        })
        .await?
        .map_err(status)?;
        Ok(Response::new(answer))
    }

    async fn repair(
        &self,
        request: Request<pb::RepairRequest>,
    ) -> Result<Response<pb::RepairReply>, Status> {
        check(&request, VOLUME, None)?;
        let request = request.into_inner();
        if !bedrock_lib::placement::valid_span(&bedrock_lib::replication::pb::Span {
            start: request.start,
            end: request.end,
        }) {
            return Err(Status::invalid_argument("an empty span"));
        }
        // The whole span must lie in one range this node serves.
        self.owns(request.start)?;
        let (within_range, leaving) = {
            let directory = self
                .directory
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            let start = placement::start_of(&directory, request.start);
            let within = bedrock_lib::relays::ranges::within(
                (request.start, request.end),
                (start, placement::end_of(&directory, start)),
            );
            let leaving = request.seal
                && placement::owners(&directory, request.start)
                    .iter()
                    .any(|o| o.node == self.node && o.state == placement::State::Leaving);
            (within, leaving)
        };
        if !within_range {
            return Err(Status::failed_precondition(
                "the span crosses a range boundary",
            ));
        }
        // A range handoff copies only from the sealed leaving owner (`docs/spec/volume.tla`, `Copy`).
        if request.seal {
            if !leaving {
                return Err(Status::failed_precondition(format!(
                    "{} is not the leaving owner of the range holding {:016x}",
                    self.node, request.start
                )));
            }
            // Only the span asked for: a view that applied half of a range split still has the leaving range running on
            // past it, over hashes this node keeps serving, and a seal is never lifted (#77 / B-58).
            let store = self.store.clone();
            blocking(move || store.seal(request.start, request.end))
                .await?
                .map_err(status)?;
        }
        let store = self.store.clone();
        let (records, more) = blocking(move || {
            store.records(request.start, request.end, &request.after, request.limit)
        })
        .await?
        .map_err(|e| status(e.into()))?;
        let repaired = bedrock_lib::ranges::hash_spans(
            &self.store.repaired().within(request.start, request.end),
        );
        let (closed, left) = (request.closed_after)
            .map(|after| self.store.closed_after(&after, request.limit))
            .unwrap_or_default();
        Ok(Response::new(pb::RepairReply {
            records,
            more: more || left,
            repaired,
            closed,
        }))
    }

    async fn close(
        &self,
        request: Request<pb::CloseRequest>,
    ) -> Result<Response<pb::CloseReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&[COMPUTE], Some(&self.cell))?;
        }
        let namespace = request.into_inner().namespace;
        let store = self.store.clone();
        let settled = blocking(move || {
            // Asked before the wait for writes in flight, so it speaks of the time the call arrived.
            let settled = store.settled(&namespace);
            store.close(&[pb::Closed {
                namespace,
                at_ms: bedrock_lib::wall_ms(),
            }])?;
            Ok::<_, store::Error>(settled)
        })
        .await?
        .map_err(status)?;
        Ok(Response::new(pb::CloseReply { settled }))
    }
}

#[cfg(test)]
#[path = "../tests/unit/serve.rs"]
mod tests;
