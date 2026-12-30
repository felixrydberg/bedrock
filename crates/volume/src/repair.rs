//! Range copies and slot repair (#114 / S-06, `statefull/v2.md` §5 "Slot repair and range handoff",
//! `docs/spec/volume.tla` `Copy` and `Ready`, `docs/spec/handoff.tla` with `Reported`).
//!
//! [`Repair::tick`] walks this node's view of its cell's `volume` directory:
//! - **Range handoff.** A `populating` owner whose range has a `leaving` owner copies the range from it with one scan
//!   that first seals it there, so the copy holds every promise the leaving owner gave. It then holds the range, and its
//!   relay counts it ready from its report ([`Held`]).
//! - **Repair.** A `populating` owner with no leaving owner (the last one was removed), or a `ready` or `leaving` owner
//!   whose store started empty (it lost its disk), copies the range from the actor's other slots: one scan of each
//!   owner of the range in every cell of the DC, keeping per actor the more advanced log and the higher promise and
//!   reservation. Every copied actor is then `repaired`: it takes claims and appends but counts towards no quorum until
//!   a claim above the reservation it copied commits (#131 / S-02b). An actor no source had a record of is repaired too,
//!   unless the copy read two slots of every part and none was repaired: then it votes (#77 / B-58). A copy starts only
//!   [`HOLD`] after the node first tried to repair the range.
//! - **Bootstrap.** A store that started empty while the node owned no range is `fresh`: a range it is then given
//!   `ready` (a cell's first owners, `crates/relay` placement) has nothing anywhere to copy. Only spans it later held,
//!   copied into or cleared lose that trust ([`Store::trusts`]): two bootstrap owners that each forgot another range
//!   once named each other as repair sources of a range neither ever held (seed 16, #85 / B-59).
//! - **Revoke.** A range the node no longer owns, once another owner is `ready`, is deleted with its marks.
//!
//! A copy holds the range only if no held span was forgotten meanwhile ([`Store::keep`]): a range revoked and given
//! back during the copy may have been written elsewhere, so it is copied again.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors;
use bedrock_lib::placement::{Directory, State, overlaps, ranges, span_end};
use bedrock_lib::relays::client::Holdings;
use bedrock_lib::replication::pb::Span;
use bedrock_lib::volume as pb;
use prost::Message;
use tonic::Status;

use crate::serve::{blocking, status};
use crate::store::{self, Store};

/// How long a node takes new reservations and claims after it asked a majority of its relays and they listed it as an
/// owner of the range (#268). The relays may replace a node they cannot reach while hosts still reach it. A relay outage
/// of up to about 8 s goes unnoticed, as the node asks every 5 s and a call may hang for 5 s; one longer than this stops
/// new claims, not awake actors.
pub const CONFIRMED: Duration = Duration::from_secs(20);

/// How long a repair waits after this node first tried it, which is after the data was lost or the relays replaced the
/// range's owner. First that owner's [`CONFIRMED`] runs out: no confirmation asked for after the replacement names it.
/// Then the longest claim attempt at the hosts does. A grant the lost copy gave an attempt still in flight is then at a
/// peer too, or that attempt never completes a quorum. Without the wait, two losses let two holders claim one epoch
/// (`volume.tla` `Held`, bug "unheld", #77 / B-58), and so does one replaced owner that still answers (`Replace`, bugs
/// "unconfirmed" and "early-copy", #268).
pub const HOLD: Duration = Duration::from_secs(60);
const _: () = assert!(HOLD.as_millis() >= CONFIRMED.as_millis() + pb::CLAIM_ATTEMPT.as_millis());

/// Where a copy reads from: one owner's part `[start, end)` of the range (`end` 0 meaning 2⁶⁴).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Source {
    pub cell: String,
    pub node: String,
    pub start: u64,
    pub end: u64,
}

/// The actor's other slots, across cells. Implemented over the topology record and sibling cells' routes
/// ([`crate::cold::placement::Cells`]); tests stub it.
#[async_trait]
pub trait Peers: Send + Sync {
    /// Every `ready` or `leaving` owner of a part of `[start, end)` in each cell of this DC, this node excepted, each
    /// with its part. Fails while a part of another cell has no such owner.
    async fn sources(&self, start: u64, end: u64) -> Result<Vec<Source>, Status>;
    /// The cells of the actor's three slots.
    async fn slots(&self, actor: &pb::Actor) -> Result<[String; actors::SLOTS], Status>;
    /// One page of a source's records.
    async fn page(
        &self,
        source: &Source,
        request: pb::RepairRequest,
    ) -> Result<pb::RepairReply, Status>;
}

pub struct Repair {
    store: Arc<Store>,
    peers: Arc<dyn Peers>,
    node: String,
    cell: String,
    /// The assignment (its generation) each range's repair is for, by start and end, and when this node first tried it
    /// ([`HOLD`]).
    // ponytail: an entry of a range that split before its repair landed stays until the range is revoked.
    holding: Mutex<BTreeMap<(u64, u64), (u64, tokio::time::Instant)>>,
}

impl Repair {
    pub fn new(store: Arc<Store>, peers: Arc<dyn Peers>, node: &str, cell: &str) -> Self {
        Repair {
            store,
            peers,
            node: node.to_owned(),
            cell: cell.to_owned(),
            holding: Mutex::default(),
        }
    }

    /// One pass over `directory`, which must be a validated view, and its assignment `generations` (start → owner →
    /// generation). Returns whether a range became held, which the relay learns from a new report. A range that fails is
    /// logged and tried again next pass. The store must have decided whether it started fresh ([`decide`]).
    pub async fn tick(
        &self,
        directory: &Directory,
        generations: &BTreeMap<u64, BTreeMap<String, u64>>,
    ) -> Result<bool, Status> {
        if self.store.fresh().is_none() {
            return Err(Status::failed_precondition(
                "the store has not decided whether it started fresh",
            ));
        }
        let mut held = false;
        for ((start, end), owners) in ranges(directory) {
            let generation = generations
                .get(&start)
                .and_then(|g| g.get(&self.node))
                .copied()
                .unwrap_or(0);
            match self.range(start, end, owners, generation).await {
                Ok(now) => held |= now,
                Err(error) => {
                    tracing::warn!(%error, start = %format!("{start:016x}"), "volume range copy failed; retrying");
                }
            }
        }
        Ok(held)
    }

    async fn range(
        &self,
        start: u64,
        end: u64,
        owners: &[bedrock_lib::placement::Owner],
        generation: u64,
    ) -> Result<bool, Status> {
        let held = self.store.held();
        let mine = owners.iter().find(|o| o.node == self.node).map(|o| o.state);
        match mine {
            None => {
                if !owners.iter().any(|o| o.state == State::Ready) {
                    return Ok(false);
                }
                // A later loss of the range starts its own hold.
                self.holding
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .retain(|(s, e), _| !overlaps((*s, *e), (start, end)));
                // Records left without a mark (a pushed set forgot the hold first, or a copy was cut short) go too.
                // ponytail: one seek per unowned range per pass; keep a cleanup mark if cells grow many ranges.
                let store = self.store.clone();
                let marked = held.overlaps(start, end) || store.sealed().overlaps(start, end);
                blocking(move || {
                    let leftover = !store.records(start, end, &[], 1)?.0.is_empty();
                    if marked || leftover {
                        store.clear(start, end)?;
                    }
                    Ok::<_, store::Error>(())
                })
                .await?
                .map_err(status)?;
                return Ok(false);
            }
            // A copy made for another assignment of the range is stale: others may have written since.
            // A seal is never lifted: a leaving owner never becomes ready again (`docs/spec/handoff.tla`, `Write`), and a
            // node whose view still says ready when sealed is only behind the copier that sealed it.
            Some(_) if held.generation(start, end) == Some(generation) => return Ok(false),
            _ => {}
        }
        let forgotten = self.store.start_copy(start, end, generation);
        let copied = self.fill(start, end, owners, mine, generation).await;
        let (store, ok) = (self.store.clone(), copied.is_ok());
        let held = blocking(move || store.finish_copy(start, end, generation, forgotten, ok))
            .await?
            .map_err(status)?;
        copied?;
        if !held {
            return Ok(false);
        }
        tracing::info!(start = %format!("{start:016x}"), "holding a volume range");
        Ok(true)
    }

    /// Fills a range this node owns but does not hold yet.
    async fn fill(
        &self,
        start: u64,
        end: u64,
        owners: &[bedrock_lib::placement::Owner],
        mine: Option<State>,
        generation: u64,
    ) -> Result<(), Status> {
        match mine {
            Some(State::Populating) => {
                let leaving = owners
                    .iter()
                    .find(|o| o.state == State::Leaving && o.node != self.node);
                match leaving {
                    Some(leaving) => {
                        let source = Source {
                            cell: self.cell.clone(),
                            node: leaving.node.clone(),
                            start,
                            end,
                        };
                        self.copy(&[source], false, start, end).await?;
                    }
                    None => self.repair(start, end, owners, generation).await?,
                }
            }
            _ => {
                // A fresh store trusts only what it never held: a copy of another assignment is stale.
                if !self.store.trusts(start, end)
                    || self.store.repaired().overlaps(start, end)
                    || self.store.held().overlaps(start, end)
                {
                    self.repair(start, end, owners, generation).await?;
                }
            }
        }
        Ok(())
    }

    /// Copies `[start, end)` from the actor's other slots and leaves it repaired.
    async fn repair(
        &self,
        start: u64,
        end: u64,
        owners: &[bedrock_lib::placement::Owner],
        generation: u64,
    ) -> Result<(), Status> {
        let sources = self.peers.sources(start, end).await?;
        // A copy from one source leaves the range marked `repaired`, and only a later clean repair lifts that. Where this
        // node's view lists two other owners, wait for routes that list them too: a lagging table gave one (soak seed 1,
        // #77 / B-58).
        let listed = owners
            .iter()
            .filter(|o| o.node != self.node && o.state != State::Populating)
            .count();
        let covered = coverage(&sources, start, end);
        if listed >= 2 && covered < 2 {
            return Err(Status::unavailable(
                "the routes list fewer sources than this node's view",
            ));
        }
        let now = bedrock_lib::monotonic_now();
        let first = {
            let mut holding = self.holding.lock().unwrap_or_else(PoisonError::into_inner);
            let first = holding.entry((start, end)).or_insert((generation, now));
            // Lost and given back between two passes: another owner was replaced since, so its claims count from now.
            if first.0 != generation {
                *first = (generation, now);
            }
            first.1
        };
        if now < first + HOLD {
            return Err(Status::unavailable(
                "waiting out the claims a lost or replaced owner may still take",
            ));
        }
        self.copy(&sources, true, start, end).await?;
        self.holding
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(start, end));
        Ok(())
    }

    /// Replaces what this node has of `[start, end)` with a copy of `sources`, one hash-ordered scan each.
    async fn copy(
        &self,
        sources: &[Source],
        repair: bool,
        start: u64,
        end: u64,
    ) -> Result<(), Status> {
        let store = self.store.clone();
        blocking(move || {
            store.clear(start, end)?;
            if repair {
                store.mark_repaired(start, end)?;
            }
            Ok::<_, store::Error>(())
        })
        .await?
        .map_err(status)?;
        // A repair that copies at least two slots of every part, none of them repaired, leaves no actor unseen that
        // could hold a promise, so it lifts the range mark (`volume.tla` `Blank`, #77 / B-58).
        let mut clean = repair && coverage(sources, start, end) >= 2;
        for source in sources {
            let mut after = Vec::new();
            let mut closed_after = String::new();
            let mut actor: Vec<pb::Record> = Vec::new();
            loop {
                let request = pb::RepairRequest {
                    start: source.start,
                    end: source.end,
                    after: after.clone(),
                    limit: store::MAX_LIMIT,
                    seal: !repair,
                    closed_after: Some(closed_after.clone()),
                };
                let reply = self.peers.page(source, request).await?;
                if !repair {
                    for span in &reply.repaired {
                        let (store, span) = (self.store.clone(), *span);
                        blocking(move || store.mark_repaired(span.start, span.end))
                            .await?
                            .map_err(status)?;
                    }
                }
                clean &= reply.repaired.is_empty();
                // Before the range is held, so its objects of a deleted namespace are never served (`Copy` in
                // `volume.tla`, #245). A mark set at the source meanwhile may be missed: this node is in the directory
                // by then, so the delete marks it as well.
                if let Some(last) = reply.closed.last() {
                    closed_after = last.namespace.clone();
                    let store = self.store.clone();
                    blocking(move || store.close(&reply.closed))
                        .await?
                        .map_err(status)?;
                }
                if let Some(last) = reply.records.last() {
                    after = last.key.clone();
                }
                for record in reply.records {
                    let same = match (actor.first(), store::prefix_len(&record.key)) {
                        (Some(first), Some(at)) => first.key.get(..at) == record.key.get(..at),
                        _ => actor.is_empty(),
                    };
                    if !same {
                        self.take(source, std::mem::take(&mut actor), repair)
                            .await?;
                    }
                    actor.push(record);
                }
                if !reply.more {
                    break;
                }
            }
            self.take(source, actor, repair).await?;
        }
        let store = self.store.clone();
        blocking(move || {
            store.adopt(start, end)?;
            if clean {
                store.unmark_repaired(start, end)?;
            }
            Ok::<_, store::Error>(())
        })
        .await?
        .map_err(status)?;
        Ok(())
    }

    /// Installs one actor's records, read again while they are torn: the source kept appending or truncating between
    /// the pages they came in. Gives up after a few tries; the range is copied again next pass.
    async fn take(
        &self,
        source: &Source,
        mut records: Vec<pb::Record>,
        repair: bool,
    ) -> Result<(), Status> {
        for _ in 0..8 {
            if consistent(&records)? {
                return self.install(source, records, repair).await;
            }
            records = self.reread(source, &records[0].key, repair).await?;
        }
        Err(Status::unavailable(
            "an actor kept changing while it was copied",
        ))
    }

    /// Every record of the actor whose key `first` is, from `source`.
    async fn reread(
        &self,
        source: &Source,
        first: &[u8],
        repair: bool,
    ) -> Result<Vec<pb::Record>, Status> {
        let at = store::prefix_len(first).expect("a copied record is an actor key");
        let prefix = first[..at].to_vec();
        let hash = u64::from_be_bytes(prefix[2..10].try_into().unwrap());
        let mut records = Vec::new();
        let mut after = prefix.clone();
        loop {
            let request = pb::RepairRequest {
                start: hash,
                end: hash.wrapping_add(1),
                after: after.clone(),
                limit: store::MAX_LIMIT,
                seal: !repair,
                closed_after: None,
            };
            let reply = self.peers.page(source, request).await?;
            let more = reply.more;
            for record in reply.records {
                if !record.key.starts_with(&prefix) {
                    return Ok(records);
                }
                after = record.key.clone();
                records.push(record);
            }
            if !more {
                return Ok(records);
            }
        }
    }

    /// Installs one actor's records from `source`. A repair takes only actors that have a slot both here and there.
    async fn install(
        &self,
        source: &Source,
        records: Vec<pb::Record>,
        repair: bool,
    ) -> Result<(), Status> {
        let Some(at) = records.first().and_then(|r| store::prefix_len(&r.key)) else {
            return Ok(());
        };
        if repair {
            let Some(actor) = store::Actor::parse(&records[0].key[..at], 0) else {
                return Ok(());
            };
            let slots = self.peers.slots(&actor).await?;
            if !slots.contains(&source.cell) || !slots.contains(&self.cell) {
                return Ok(());
            }
        }
        let store = self.store.clone();
        blocking(move || store.install(&records, repair))
            .await?
            .map_err(status)
    }
}

/// The fewest sources covering any hash of `[start, end)`: sources of different cells may split it differently.
fn coverage(sources: &[Source], start: u64, end: u64) -> usize {
    let (from, to) = (u128::from(start), span_end(end));
    let mut cuts: Vec<u128> = sources
        .iter()
        .flat_map(|s| [u128::from(s.start), span_end(s.end)])
        .filter(|c| from < *c && *c < to)
        .chain([from])
        .collect();
    cuts.sort_unstable();
    cuts.dedup();
    cuts.iter()
        .map(|&at| {
            let covers = |s: &&Source| u128::from(s.start) <= at && at < span_end(s.end);
            sources.iter().filter(covers).count()
        })
        .min()
        .unwrap_or(0)
}

/// Whether one actor's records agree with its claim: its log holds exactly the entries after the flushed point through
/// the log end, with nondecreasing epochs and the log end's epoch last, and no overlay record is newer than the log end.
fn consistent(records: &[pb::Record]) -> Result<bool, Status> {
    let Some(at) = records.first().and_then(|r| store::prefix_len(&r.key)) else {
        return Ok(true);
    };
    let corrupt =
        |e: prost::DecodeError| Status::data_loss(format!("a copied record does not decode: {e}"));
    let Some(claim) = records.iter().find(|r| r.key[at..] == *b"claim") else {
        return Ok(true);
    };
    let claim = pb::ClaimRecord::decode(claim.value.as_slice()).map_err(corrupt)?;
    let end = claim.end.map_or(claim.flushed, |e| e.seq);
    let mut seqs = Vec::new();
    let mut epoch = 0;
    for record in records {
        let name = &record.key[at..];
        if let Some(seq) = name.strip_prefix(b"log/") {
            let entry = pb::Entry::decode(record.value.as_slice()).map_err(corrupt)?;
            let seq = <[u8; 8]>::try_from(seq).ok().map(u64::from_be_bytes);
            if seq != Some(entry.seq) {
                return Err(Status::data_loss(
                    "a copied log record's key does not name its entry",
                ));
            }
            if entry.epoch < epoch {
                return Ok(false);
            }
            epoch = entry.epoch;
            seqs.push(entry.seq);
        } else if name.starts_with(b"data/") {
            let overlay = pb::OverlayRecord::decode(record.value.as_slice()).map_err(corrupt)?;
            if overlay.seq > end {
                return Ok(false);
            }
        }
    }
    // A log rewritten between pages can keep its seqs; the last entry then has another epoch than the copied claim's end.
    let last = claim.end.filter(|_| end > claim.flushed).map(|e| e.epoch);
    Ok(seqs.into_iter().eq(claim.flushed + 1..=end) && last.is_none_or(|e| e == epoch))
}

/// What this node holds of the `volume` dataset, for the reports its relay counts readiness from.
pub struct Held(pub Arc<Store>);

impl Holdings for Held {
    fn settle(
        &self,
        _dataset: &str,
        spans: &[Span],
        generations: &[u64],
        confirmed: &[Span],
    ) -> Result<Vec<(Span, u64)>, Status> {
        let held = self
            .0
            .keep(&kept(spans, generations), &kept(confirmed, &[]))
            .map_err(status)?;
        Ok(report(&held))
    }

    fn held(&self, _dataset: &str, spans: &[Span], generations: &[u64]) -> Vec<(Span, u64)> {
        report(&self.0.holding(&kept(spans, generations)))
    }

    fn all(&self, _dataset: &str) -> Vec<Span> {
        report(&self.0.held()).into_iter().map(|(s, _)| s).collect()
    }
}

fn kept(spans: &[Span], generations: &[u64]) -> Vec<(u64, u64, u64)> {
    spans
        .iter()
        .enumerate()
        .map(|(i, s)| (s.start, s.end, generations.get(i).copied().unwrap_or(0)))
        .collect()
}

fn report(held: &bedrock_lib::ranges::Spans) -> Vec<(Span, u64)> {
    held.entries()
        .into_iter()
        .map(|(start, end, generation)| (Span { start, end }, generation))
        .collect()
}

/// Decides, once, whether the store started fresh: empty while `directory` (its cell's `volume` directory, read before
/// this node joins, when nothing can be given to it) lists the node nowhere. A store that starts empty while the node
/// owns a range lost its disk, and repairs it.
pub fn decide(store: &Store, directory: &Directory, node: &str) -> Result<(), store::Error> {
    if store.fresh().is_some() {
        return Ok(());
    }
    let owns = directory.values().flatten().any(|o| o.node == node);
    store.initialize(!owns)
}

#[cfg(test)]
#[path = "../tests/unit/repair.rs"]
mod tests;
