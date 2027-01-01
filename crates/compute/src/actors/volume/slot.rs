use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::actors::{self, ActorId, SLOTS, Topology};
use bedrock_lib::client::Table;
use bedrock_lib::placement;
use bedrock_lib::transport::{Class, Peers, tls};
use bedrock_lib::volume::volume_client::VolumeClient;
use bedrock_lib::volume::{self as pb, Refusal, entry::Kind};
use tokio::sync::mpsc;
use tonic::transport::Channel;
use tonic::{Code, Status};

/// Heartbeat period per volume node, and how long an idle slot may wait to learn the commit point.
pub const HEARTBEAT: Duration = Duration::from_secs(1);
/// A writer stops serving once fewer than two slots acknowledged a heartbeat sent within this; slots wait 5 s.
pub const FENCE: Duration = Duration::from_secs(4);
/// Uncommitted entries a writer keeps in flight.
pub const WINDOW_ENTRIES: u64 = 128;
/// Encoded bytes of uncommitted entries in flight.
pub const WINDOW_BYTES: usize = bedrock_lib::kv::MAX_MESSAGE_BYTES;
/// A 100 MiB atomic KV bulk, including envelopes. It also bounds an actor's SQL transaction.
pub const MAX_ENTRY_BYTES: usize = bedrock_lib::kv::MAX_ENTRY_BYTES;
/// Pages one SQLite read miss fetches, aligned (user decision 2026-11-15).
pub const CHUNK_PAGES: u32 = 64;
pub(super) const CALL: Duration = Duration::from_secs(2);
/// The slowest transfer a call carrying a large entry or log page is allowed: [`deadline`] adds the time to move its
/// bytes at this rate to [`CALL`], so a maximum entry gets about 16 s rather than timing out and being resent forever
/// (#126 / S-18). Heartbeats keep [`CALL`]; a writer still fences on them.
pub(super) const FLOOR_BYTES_PER_SEC: u64 = 16 << 20;
/// Ended claims one heartbeat carries, so it stays far below the message limit; the rest follow with later heartbeats.
pub(super) const ENDED_PER_BEAT: usize = 256;
pub(super) const RETRY: Duration = Duration::from_millis(100);
/// Committed entries, and their encoded bytes, kept for a lagging slot. A slot further behind waits for S-06's repair.
// The latest committed entry stays even when larger, so an idle slot can learn its commit point.
pub(super) const RETAIN: u64 = 4096;
pub(super) const RETAIN_BYTES: usize = 64 << 20;
/// Reserve and claim rounds before [`super::Writer::open`] gives up.
pub(super) const ATTEMPTS: usize = 8;
// A heartbeat call, then a reserve and a claim call and a pause per round.
const _: () = assert!(
    CALL.as_millis() + ATTEMPTS as u128 * (2 * CALL.as_millis() + RETRY.as_millis())
        <= bedrock_lib::volume::CLAIM_ATTEMPT.as_millis()
);
/// Log entries per recovery page; the server also bounds pages by encoded bytes (#126 / S-18).
pub(super) const LOG_PAGE: u32 = 64;
/// The most keys one `Scan` answer carries (`Store::scan` clamps to it).
pub(super) const SCAN_LIMIT: u32 = 1000;
pub(super) const LOG_PAGE_BYTES: usize = bedrock_lib::kv::MAX_MESSAGE_BYTES;
const VOLUME: &str = bedrock_lib::datasets::capabilities::VOLUME;

#[derive(Debug)]
pub enum Error {
    /// Another holder's lease is live on a slot; send the request there.
    Held(pb::Holder),
    /// The writer stopped serving, for the reason given: its slots did not acknowledge heartbeats, a slot promised a
    /// newer epoch, too few slots still vote, or it released. A commit that fails this way may still have committed.
    Fenced(String),
    /// A slot holds a newer topology version; read the topology again.
    StaleVersion,
    /// No quorum, or no slot caught up with the commit point, answered.
    Unavailable(String),
    /// A key version the actor needs cannot be read or unwrapped for now, so nothing was read or written.
    NoKey(String),
    /// A slot's explicit failure: corruption (`DataLoss`), an unsupported read (`Unimplemented`) or a refused request.
    Rpc(Status),
    /// The actor or the topology cannot be placed.
    Placement(actors::Error),
    /// An entry of this many encoded bytes is larger than [`MAX_ENTRY_BYTES`].
    TooLarge(usize),
    /// The actor moved to another DC (S-17): it is served there, never here again.
    Moved,
    /// The actor is deleted (S-05b): no claim serves it again.
    Deleted,
    /// The slots hold the actor as another kind (#243).
    WrongKind,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held(h) => write!(f, "held by {} in {}", h.host, h.cell),
            Self::Fenced(why) => write!(f, "the writer stopped serving: {why}"),
            Self::StaleVersion => write!(f, "a slot holds a newer topology version"),
            Self::Unavailable(detail) => write!(f, "unavailable: {detail}"),
            Self::NoKey(detail) => write!(f, "key unavailable: {detail}"),
            Self::Rpc(status) => write!(f, "slot failed: {status}"),
            Self::Placement(error) => write!(f, "placement: {error}"),
            Self::TooLarge(bytes) => {
                write!(f, "an entry of {bytes} bytes exceeds {MAX_ENTRY_BYTES}")
            }
            Self::Moved => write!(f, "the actor moved to another DC"),
            Self::Deleted => write!(f, "the actor is deleted"),
            Self::WrongKind => write!(f, "the actor is of another kind"),
        }
    }
}

impl std::error::Error for Error {}

/// One slot's node: its cell, address and the identity it must present.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Slot {
    pub cell: String,
    pub address: String,
    pub identity: tls::Identity,
}

/// The nodes of `id`'s three slots. `tables` holds each slot cell's `volume` routing table by cell. Slot `k` is the
/// owner, in directory order, at the number of earlier slots in the same cell (a DC with fewer than three cells wraps).
pub fn slot_nodes(
    id: &ActorId,
    topology: &Topology,
    tables: &BTreeMap<String, Arc<Table>>,
) -> Result<[Slot; SLOTS], Error> {
    slot_nodes_without(id, topology, tables, None)
}

/// [`slot_nodes`], with the slot of `lost`, a cell whose table could not be fetched, left unreachable: every call to it
/// fails, so a claim and its commits need the other two slots (`statefull/v2.md` §7, #148 / S-20b). A cell holding two
/// slots (a DC of fewer than three cells) is never left out: without it no quorum remains.
// ponytail: the writer keeps this slot unreachable until the actor sleeps, even after the cell returns.
pub fn slot_nodes_without(
    id: &ActorId,
    topology: &Topology,
    tables: &BTreeMap<String, Arc<Table>>,
    lost: Option<&str>,
) -> Result<[Slot; SLOTS], Error> {
    let cells = actors::slots(id, topology).map_err(Error::Placement)?;
    let hash = ActorId::hash_of(&id.to_string()).map_err(Error::Placement)?;
    let mut nodes = Vec::with_capacity(SLOTS);
    for (k, cell) in cells.iter().enumerate() {
        let n = cells[..k].iter().filter(|c| *c == cell).count();
        let missing =
            |what: &str| Error::Unavailable(format!("cell {cell} has no {what} for slot {k}"));
        if lost == Some(*cell) && cells.iter().filter(|c| *c == cell).count() == 1 {
            nodes.push(Slot {
                cell: (*cell).to_owned(),
                address: String::new(),
                identity: tls::Identity {
                    service: VOLUME.into(),
                    cell: (*cell).to_owned(),
                    node_id: String::new(),
                    host: String::new(),
                },
            });
            continue;
        }
        let table = tables.get(*cell).ok_or_else(|| missing("volume table"))?;
        let owner = table
            .directories
            .get(VOLUME)
            .and_then(|d| placement::owners(d, hash).get(n))
            .ok_or_else(|| missing("range owner"))?;
        let member = table
            .members
            .get(&owner.node)
            .ok_or_else(|| missing("member record"))?;
        nodes.push(Slot {
            cell: (*cell).to_owned(),
            address: member.address.clone(),
            identity: tls::Identity::from_member(member),
        });
    }
    Ok(nodes.try_into().expect("one node per slot"))
}

/// How long a call that moves up to `bytes` may take.
pub(super) fn deadline(bytes: usize) -> Duration {
    CALL + Duration::from_millis(bytes as u64 * 1000 / FLOOR_BYTES_PER_SEC)
}

pub(super) async fn call<T, Fut>(
    peers: &Peers,
    slot: &Slot,
    f: impl FnOnce(VolumeClient<Channel>) -> Fut,
) -> Result<T, Status>
where
    Fut: Future<Output = Result<tonic::Response<T>, Status>>,
{
    call_moving(peers, slot, 0, f).await
}

/// [`call`] for a request or reply of up to `bytes`, with a [`deadline`] that allows for moving them.
pub(super) async fn call_moving<T, Fut>(
    peers: &Peers,
    slot: &Slot,
    bytes: usize,
    f: impl FnOnce(VolumeClient<Channel>) -> Fut,
) -> Result<T, Status>
where
    Fut: Future<Output = Result<tonic::Response<T>, Status>>,
{
    let channel = peers
        .pinned(&slot.address, Class::Control, slot.identity.clone())
        .map_err(|e| Status::unavailable(e.to_string()))?;
    let reply = peers
        .call(
            &slot.address,
            Class::Control,
            deadline(bytes),
            f(VolumeClient::new(channel)
                .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)),
        )
        .await?;
    Ok(reply.into_inner())
}

/// Runs `calls` concurrently and returns `(index, output)` as they finish, until `enough` holds or all have.
pub(super) async fn gather<F>(
    calls: impl IntoIterator<Item = F>,
    enough: impl Fn(&[(usize, F::Output)]) -> bool,
) -> Vec<(usize, F::Output)>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (tx, mut rx) = mpsc::unbounded_channel();
    for (i, call) in calls.into_iter().enumerate() {
        let tx = tx.clone();
        tokio::spawn(async move {
            let _ = tx.send((i, call.await));
        });
    }
    drop(tx);
    let mut done = Vec::new();
    while !enough(&done) {
        match rx.recv().await {
            Some(output) => done.push(output),
            None => break,
        }
    }
    done
}

/// The reply exceeded the client's decode limit.
pub(super) fn too_large(status: &Status) -> bool {
    matches!(status.code(), Code::OutOfRange | Code::ResourceExhausted)
}

/// Why the slot refused, `Some(Refusal::None)` for an acceptance. A code this client does not know (a newer slot) is
/// `None`: never an acceptance, a grant or an acknowledgement.
pub(super) fn refused(answer: &pb::Answer) -> Option<Refusal> {
    Refusal::try_from(answer.refused).ok()
}

pub(super) fn slot_of(answer: &pb::Answer) -> pb::Slot {
    answer.slot.clone().unwrap_or_default()
}

/// A slot repaired with a floor at or above `epoch`: no entry of `epoch` lets it vote again (`Replicate` in
/// `volume.tla`). One a newer claim has not reserved past yet is still below the floor of that claim.
pub(super) fn repaired_above(slot: &pb::Slot, epoch: u64) -> bool {
    !slot.voting && slot.reserved >= epoch
}

/// Accepted by a voting slot.
pub(super) fn counts(answer: &Result<pb::Answer, Status>) -> bool {
    answer
        .as_ref()
        .is_ok_and(|a| refused(a) == Some(Refusal::None) && slot_of(a).voting)
}

pub(super) fn quorum(answers: &[(usize, Result<pb::Answer, Status>)]) -> usize {
    answers.iter().filter(|(_, a)| counts(a)).count()
}

/// The highest sequence two counted slots hold, once it reaches the claim's no-op: an older epoch's entry commits only
/// under one of this claim's (Raft's Figure 8 rule). A slot counts while it votes and still takes this writer's
/// appends.
pub(super) fn quorum_point(
    acked: &[u64; SLOTS],
    counted: &[bool; SLOTS],
    noop: u64,
) -> Option<u64> {
    let mut held: Vec<u64> = (0..SLOTS)
        .filter(|&i| counted[i])
        .map(|i| acked[i])
        .collect();
    held.sort_unstable_by(|a, b| b.cmp(a));
    held.get(1).copied().filter(|&seq| seq >= noop)
}

/// [`Error::Deleted`] for a claim the slots' tombstones refuse: any for a claim that does not delete, two for one that
/// does.
pub(super) fn buried(
    kind: Kind,
    answers: &[(usize, Result<pb::Answer, Status>)],
) -> Result<(), Error> {
    let tombstones = answers
        .iter()
        .filter(|(_, a)| {
            a.as_ref()
                .is_ok_and(|a| refused(a) == Some(Refusal::Deleted))
        })
        .count();
    let enough = if kind == Kind::Delete { 2 } else { 1 };
    if tombstones >= enough {
        return Err(Error::Deleted);
    }
    Ok(())
}

/// [`Error::WrongKind`] once two slots hold the actor as another kind (#243), as they do for a committed entry. One alone
/// may hold an entry that never committed, so the claim tries again without it.
pub(super) fn other_kind(answers: &[(usize, Result<pb::Answer, Status>)]) -> Result<(), Error> {
    let refusals = answers
        .iter()
        .filter_map(|(_, a)| refused(a.as_ref().ok()?))
        .filter(|r| *r == Refusal::WrongKind);
    if refusals.count() >= 2 {
        return Err(Error::WrongKind);
    }
    Ok(())
}

pub(super) fn not_imported() -> Error {
    Error::Unavailable("the actor is moving into this DC and is not imported yet".into())
}

/// A failure a retry may get past: the slot did not answer, or is not ready.
pub(super) fn transient(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::DeadlineExceeded | Code::FailedPrecondition
    )
}
