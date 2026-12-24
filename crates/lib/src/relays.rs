//! Pushed-data relay sessions, bounded fan-out and disposable replay (#14/B-17, #16/B-18).
pub mod client;
pub mod fresh;
pub mod metrics;
pub mod ranges;
pub mod replay;
pub mod siblings;
pub mod sources;

mod cache;
mod recovery;
mod server;
mod stream;
mod subscribers;
mod upstream;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use prost::Message;
#[cfg(test)]
use prost::bytes::Bytes;
use tokio::sync::mpsc;
use tokio_stream::{Stream, wrappers::ReceiverStream};
#[cfg(test)]
use tonic::Request;
use tonic::Status;

#[cfg(test)]
use crate::placement::hash_of;
use crate::placement::{in_span, valid_span};
use crate::replication::Event;
use crate::replication::log::Watched;
use crate::replication::pb;
use crate::replication::writer::Writer;
#[cfg(test)]
use crate::transport::Caller;
use crate::transport::Peers;

use cache::EncodedEvent;
use replay::Replay;

pub use server::{authorize, child};

pub const PROGRESS: Duration = Duration::from_secs(10);
pub const IDLE: Duration = Duration::from_secs(30);
/// How long a recovery waits for a slot before its subscriber has to retry.
const RECOVERY_WAIT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_EVENTS: usize = 1024;
type Key = (String, String);
/// A subscriber's stream: one namespace, optionally narrowed to a hash range `(start, end)`, `end` 0 meaning 2⁶⁴
/// (#22 / B-21).
pub type StreamKey = (Key, Option<(u64, u64)>);
/// The whole hash space: what a relay follows upstream for a dataset its subscribers follow by range.
const WHOLE: (u64, u64) = (0, 0);
/// The lowest cursor needed per namespace, and the datasets followed by range.
pub type Wanted = (BTreeMap<Key, u64>, BTreeSet<String>);
type Encoded = (u64, EncodedEvent);
type ReplayItem = (Event, u64, usize);

fn span(range: Option<(u64, u64)>) -> Option<pb::Span> {
    range.map(|(start, end)| pb::Span { start, end })
}

fn range(span: Option<&pb::Span>) -> Option<(u64, u64)> {
    span.map(|s| (s.start, s.end))
}

/// Whether a stream selects the key with `hash`.
fn selects(stream: &StreamKey, hash: u64) -> bool {
    span(stream.1).is_none_or(|s| in_span(&s, hash))
}

fn not_leader() -> Status {
    Status::unavailable("this write API voter is not the leader")
}

/// Customer KV persists through the writer but has no pushed delivery contract.
pub fn pushed(dataset: &str) -> bool {
    crate::datasets::capabilities::pushed(dataset)
}

/// Whether a follow, or a sibling's interest, selects a pushed namespace or hash range.
fn selectable(follow: &pb::Follow) -> bool {
    pushed(&follow.dataset)
        && !follow.namespace.contains('\0')
        && follow.span.as_ref().is_none_or(valid_span)
        && !(follow.namespace.is_empty() && follow.span.is_none())
}

/// The writer's tier rank, above every relay tier.
pub const WRITER: u32 = 4;

pub fn tier_rank(tier: crate::node::Tier) -> u32 {
    match tier {
        crate::node::Tier::Cell => 1,
        crate::node::Tier::Dc => 2,
        crate::node::Tier::Region => 3,
    }
}

/// A cell-local source of committed dataset history and coherent recovery views.
pub trait LocalControlSource: Send + Sync {
    fn validate_namespace(&self, cell: &str, namespace: &str) -> Result<(), Status>;
    fn identity(&self) -> pb::ControlAck;
    fn validate_peer(&self, peer: &pb::ControlAck) -> Result<(), Status>;
    fn changed(&self) -> Arc<Watched<u64>>;
    fn head(&self, namespace: &str) -> Result<u64, Status>;
    fn read(&self, namespace: &str, from: u64, limit: usize) -> Result<Vec<Event>, Status>;
    fn view(&self, namespace: &str) -> Result<crate::replication::materialized::View, Status>;
    /// Whether this relay applied its whole log, committed or not. A view read after this holds every write that
    /// committed with this relay's acknowledgement before the call.
    fn current(&self) -> bool;
}

#[derive(Clone)]
pub struct Hub(Arc<Inner>);

struct Inner {
    id: String,
    tier: u32,
    /// The relay's cell; with TLS, leaf callers must belong to it (B-55).
    cell: OnceLock<String>,
    /// The address this relay advertises, announced to its upstream for Relay.Cells (#89 / B-57).
    address: OnceLock<String>,
    control: OnceLock<Arc<dyn LocalControlSource>>,
    peers: Arc<Peers>,
    upstreams: Vec<String>,
    replay_peers: Vec<String>,
    writer: Option<Arc<Writer>>,
    replay: Option<Arc<Replay>>,
    subscribers: Mutex<BTreeMap<u64, Subscriber>>,
    heads: Mutex<BTreeMap<Key, Arc<Watched<Option<u64>>>>>,
    /// Namespaces whose head came from the writer over the current upstream follow; any other head is a lower bound,
    /// such as the end of the replay log (#224, `relays.tla`).
    known: Mutex<BTreeSet<Key>>,
    /// Counts what arrives from upstream per namespace, so only that namespace's streams wake for it (#66 / B-61).
    arrivals: Mutex<BTreeMap<Key, Arc<Watched<u64>>>>,
    recent: Mutex<Recent>,
    changed: Arc<Watched<u64>>,
    ids: AtomicU64,
    recoveries: Arc<tokio::sync::Semaphore>,
    clock: Mutex<Option<fn() -> u64>>,
    replay_queue: mpsc::Sender<ReplayItem>,
    replay_pending: Mutex<Option<mpsc::Receiver<ReplayItem>>>,
    replay_bytes: AtomicUsize,
    /// Draining members whose stream closed, kept as `LEFT` so cell relays remove them without grace (B-12).
    departed: Mutex<BTreeMap<MemberKey, (pb::Member, tokio::time::Instant)>>,
    members_changed: Arc<Watched<u64>>,
    /// What each sibling shares, by address (#41 / B-12b).
    shared: Mutex<BTreeMap<String, siblings::Shared>>,
    stats: metrics::Stats,
    /// Freshness asks from subscribers and upward (#140 / B-57b); `fresh_wanted` wakes the upstream session to send.
    fresh: Mutex<fresh::Asks>,
    fresh_wanted: Arc<Watched<u64>>,
}

/// `(service, node_id)`.
pub type MemberKey = (String, String);

#[derive(Default)]
struct Recent {
    records: BTreeMap<(Key, u64), EncodedEvent>,
    order: VecDeque<(Key, u64)>,
    bytes: usize,
}

/// A held span `(start, end, generation)` a member reported.
type Held = (u64, u64, u64);

struct Subscriber {
    tx: mpsc::Sender<Result<pb::RelayFrame, Status>>,
    bytes: Arc<AtomicUsize>,
    events: Arc<AtomicUsize>,
    closed: Arc<Watched<bool>>,
    follows: BTreeMap<StreamKey, Interest>,
    /// Range follows across every namespace of a dataset.
    ranges: BTreeSet<(String, (u64, u64))>,
    changed: Arc<Watched<u64>>,
    /// The mTLS-authenticated service name from [`crate::transport::Caller`], when present.
    caller_service: Option<String>,
    member: Option<pb::Member>,
    /// A child relay's announced cell and address, listed by Relay.Cells (#89 / B-57).
    child: Option<pb::Child>,
    /// The range set last pushed to this leaf member per dataset, and the latest one it acknowledged (#22 / B-21).
    pushed: BTreeMap<String, pb::Ranges>,
    ranges_acked: BTreeMap<String, u64>,
    /// For a dataset no relay streams (`volume`), the spans the member reported holding with its latest
    /// acknowledgement, each with the generation it was copied for, and that acknowledgement's revision (#114 / S-06).
    /// For a pushed dataset that [`crate::datasets::capabilities::reports_holdings`] (`cdn`), the spans whose artifact
    /// bytes it holds (#91 / B-43).
    reported: BTreeMap<String, (u64, Vec<Held>)>,
}

struct Interest {
    from: u64,
    acked: u64,
    generation: u64,
    /// The subscriber's number for the follow, stamped on its deliveries and bootstraps (follows.tla).
    follow: u64,
    baseline: u64,
    /// A bootstrap was sent and its recovered confirmation not yet.
    confirming: bool,
    /// Acknowledgement of the queued bootstrap end, including when the revision did not advance.
    bootstrap_acked: bool,
    /// The head this stream must be acknowledged through to count as ready, fixed when it first could.
    target: Option<u64>,
    /// Wakes this stream's pump: its acknowledgements and its end. A subscriber-wide signal would wake every stream the
    /// subscriber follows on each acknowledgement, a cost that grows with the square of its ranges (B-61).
    woken: Arc<Watched<u64>>,
}

/// Accounts serialized queue bytes when tonic drains a subscriber's bounded queue.
pub struct Frames {
    rx: ReceiverStream<Result<pb::RelayFrame, Status>>,
    bytes: Arc<AtomicUsize>,
    events: Arc<AtomicUsize>,
    changed: Arc<Watched<u64>>,
    owner: Option<(Hub, u64)>,
}

impl Drop for Frames {
    fn drop(&mut self) {
        if let Some((hub, id)) = self.owner.take() {
            hub.remove(id);
        }
    }
}

/// Gives back `amount` of a queue budget. Taking more than was added would wrap and hold backpressure on forever.
fn release(counter: &AtomicUsize, amount: usize) {
    let before = counter.fetch_sub(amount, Ordering::Relaxed);
    assert!(before >= amount, "queue accounting underflowed");
}

impl Stream for Frames {
    type Item = Result<pb::RelayFrame, Status>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = Pin::new(&mut self.rx).poll_next(cx);
        if let Poll::Ready(Some(Ok(ref frame))) = item {
            release(&self.bytes, frame.encoded_len());
            release(&self.events, queued_events(frame));
            self.changed.update(|v| *v = v.wrapping_add(1));
        }
        item
    }
}

fn queued_events(frame: &pb::RelayFrame) -> usize {
    match &frame.kind {
        Some(pb::relay_frame::Kind::Delivery(d)) => d.events.len(),
        Some(pb::relay_frame::Kind::Bootstrap(b)) => b.entries.len(),
        _ => 0,
    }
}

impl Hub {
    pub fn writer(id: String, writer: Arc<Writer>, peers: Arc<Peers>) -> Self {
        Self::new(
            id,
            WRITER,
            peers,
            Vec::new(),
            Vec::new(),
            Some(writer),
            None,
        )
    }

    pub fn relay(
        id: String,
        tier: u32,
        peers: Arc<Peers>,
        upstreams: Vec<String>,
        replay_peers: Vec<String>,
        replay: Option<Arc<Replay>>,
    ) -> Self {
        Self::new(id, tier, peers, upstreams, replay_peers, None, replay)
    }

    fn new(
        id: String,
        tier: u32,
        peers: Arc<Peers>,
        upstreams: Vec<String>,
        replay_peers: Vec<String>,
        writer: Option<Arc<Writer>>,
        replay: Option<Arc<Replay>>,
    ) -> Self {
        let (replay_queue, replay_pending) = mpsc::channel(MAX_EVENTS);
        Self(Arc::new(Inner {
            id,
            tier,
            cell: OnceLock::new(),
            address: OnceLock::new(),
            control: OnceLock::new(),
            peers,
            upstreams,
            replay_peers,
            writer,
            replay,
            subscribers: Mutex::default(),
            heads: Mutex::default(),
            known: Mutex::default(),
            arrivals: Mutex::default(),
            recent: Mutex::default(),
            changed: Arc::new(Watched::new(0)),
            ids: AtomicU64::new(1),
            recoveries: Arc::new(tokio::sync::Semaphore::new(4)),
            clock: Mutex::new(None),
            replay_queue,
            replay_pending: Mutex::new(Some(replay_pending)),
            replay_bytes: AtomicUsize::new(0),
            departed: Mutex::default(),
            members_changed: Arc::new(Watched::new(0)),
            shared: Mutex::default(),
            stats: Default::default(),
            fresh: Mutex::default(),
            fresh_wanted: Arc::new(Watched::new(0)),
        }))
    }

    pub fn with_clock(self, clock: fn() -> u64) -> Self {
        *self.0.clock.lock().unwrap() = Some(clock);
        self
    }

    pub fn with_cell(self, cell: String) -> Self {
        let _ = self.0.cell.set(cell);
        self
    }

    pub fn with_address(self, address: String) -> Self {
        let _ = self.0.address.set(address);
        self
    }

    pub fn with_control(self, control: Arc<dyn LocalControlSource>) -> Self {
        let _ = self.0.control.set(control);
        self
    }

    /// Cell control never follows membership through the product replication hierarchy.
    pub(super) fn external(&self, dataset: &str) -> bool {
        dataset != crate::membership::DATASET || self.0.control.get().is_none()
    }

    fn local_control(&self, key: &Key) -> Result<Option<&Arc<dyn LocalControlSource>>, Status> {
        if self.external(&key.0) {
            return Ok(None);
        }
        if let Some(control) = self.0.control.get() {
            control.validate_namespace(self.cell(), &key.1)?;
        }
        Ok(self.0.control.get())
    }

    fn cell(&self) -> &str {
        self.0.cell.get().map_or("", String::as_str)
    }

    /// Caller owns and aborts the upstream task on shutdown.
    pub fn start(&self) -> tokio::task::JoinHandle<()> {
        let hub = self.clone();
        let pending = self.0.replay_pending.lock().unwrap().take();
        tokio::spawn(async move {
            if let Some(pending) = pending {
                tokio::select! {biased;
                    () = hub.upstream() => {},
                    () = hub.persist_replay(pending) => {},
                }
            } else {
                hub.upstream().await
            }
        })
    }

    fn changed(&self) {
        self.0.changed.update(|v| *v = v.wrapping_add(1));
    }

    /// Bumped whenever [`Hub::members`] may have changed.
    pub fn member_version(&self) -> Arc<Watched<u64>> {
        self.0.members_changed.clone()
    }

    fn members_changed(&self) {
        self.0.members_changed.update(|v| *v = v.wrapping_add(1));
    }
}

#[cfg(test)]
#[path = "../tests/unit/relays/server.rs"]
mod tests;
