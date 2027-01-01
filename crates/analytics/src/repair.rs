//! Range handoff and slot repair over `bedrock_lib::ranges` + `Cells::for_service(ANALYTICS)` (#232 / A-04).
//!
//! Mirrors `bedrock-volume`'s `CONFIRMED` / `HOLD` / `fresh` / `repaired` contract (`docs/spec/analytics.md`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::cells::Cells as Lookup;
use bedrock_lib::analytics::pb;
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::ANALYTICS;
use bedrock_lib::node::Location;
use bedrock_lib::placement::{self, Directory, State, overlaps, ranges, span_end};
use bedrock_lib::relays::client::Holdings;
use bedrock_lib::replication::pb::{Member, Span};
use bedrock_lib::transport::{Class, Peers, tls};
use prost::Message;
use tokio::time::Instant;
use tonic::Status;
use tonic::transport::Channel;

use crate::serve::{blocking, status};
use crate::store::{self, SlotKey, SlotRecord, Store};

/// How long a node takes new reservations and claims after a majority of cell relays confirmed the range.
pub const CONFIRMED: Duration = Duration::from_secs(20);
/// Wait before repairing a range so any replaced/lost owner's confirmation and in-flight claim attempt expire.
pub const HOLD: Duration = Duration::from_secs(60);
const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const REFRESH: Duration = Duration::from_secs(1);
/// Upper bound on buffered records for a single slot during repair.
const MAX_SLOT_REPAIR_BYTES: usize = 64 * 1024 * 1024;
const MAX_SLOT_REPAIR_RECORDS: usize = 50_000;

/// One owner's part `[start, end)` of a range (`end == 0` meaning 2⁶⁴).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Source {
    pub cell: String,
    pub node: String,
    pub start: u64,
    pub end: u64,
}

#[async_trait]
pub trait RepairPeers: Send + Sync {
    async fn sources(&self, start: u64, end: u64) -> Result<Vec<Source>, Status>;
    async fn page(
        &self,
        source: &Source,
        request: pb::RepairRequest,
    ) -> Result<pb::RepairReply, Status>;
}

/// [`RepairPeers`] implementation backed by `Cells::for_service(..., ANALYTICS)`.
pub struct Cells {
    lookup: Lookup,
    refreshed: Mutex<BTreeMap<String, Instant>>,
    peers: Arc<Peers>,
    region: String,
    dc: String,
    cell: String,
    node: String,
}

impl Cells {
    pub fn new(
        client: Arc<Client>,
        peers: Arc<Peers>,
        location: &Location,
        node: &str,
        siblings: BTreeSet<String>,
    ) -> Self {
        Self {
            lookup: Lookup::for_service(client, location, siblings, ANALYTICS),
            refreshed: Mutex::default(),
            peers,
            region: location.region.clone(),
            dc: location.dc.clone(),
            cell: location.cell.clone(),
            node: node.to_owned(),
        }
    }

    pub fn lookup(&self) -> &Lookup {
        &self.lookup
    }

    fn copy_failed(&self, cell: &str, revision: u64) {
        let mut refreshed = self
            .refreshed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let now = bedrock_lib::monotonic_now();
        let due = refreshed.get(cell).is_none_or(|at| now >= *at + REFRESH);
        if due {
            refreshed.insert(cell.to_owned(), now);
            self.lookup.stale(cell, revision);
        }
    }

    async fn call_slot<T, Fut>(
        &self,
        member: &Member,
        call: impl FnOnce(pb::analytics_slot_client::AnalyticsSlotClient<Channel>) -> Fut,
    ) -> Result<T, Status>
    where
        Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let channel = self
            .peers
            .pinned(
                &member.address,
                Class::Control,
                tls::Identity::from_member(member),
            )
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let client = pb::analytics_slot_client::AnalyticsSlotClient::new(channel)
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES);
        let reply = self
            .peers
            .call(&member.address, Class::Control, RPC_TIMEOUT, call(client))
            .await?;
        Ok(reply.into_inner())
    }
}

#[async_trait]
impl RepairPeers for Cells {
    async fn sources(&self, start: u64, end: u64) -> Result<Vec<Source>, Status> {
        let topology = self.lookup.topology(&self.region, 0).await?;
        let dc = topology
            .dcs
            .iter()
            .find(|d| d.name == self.dc)
            .ok_or_else(|| {
                Status::failed_precondition(format!("topology has no DC {}", self.dc))
            })?;
        let mut sources = Vec::new();
        for cell in &dc.cells {
            let table = self.lookup.routes(cell).await?;
            let directory = table
                .directories
                .get(ANALYTICS)
                .cloned()
                .unwrap_or_default();
            if directory.is_empty() && *cell != self.cell {
                self.lookup.stale(cell, table.revision);
                return Err(Status::unavailable(format!(
                    "cell {cell} has no analytics directory yet"
                )));
            }
            let first = placement::start_of(&directory, start);
            let stop = span_end(end);
            for (&from, owners) in directory
                .range(first..)
                .take_while(|(s, _)| u128::from(**s) < stop)
            {
                let (part_start, part_end) = placement::intersection(
                    (start, end),
                    (from, placement::end_of(&directory, from)),
                );
                let found: Vec<_> = owners
                    .iter()
                    .filter(|o| {
                        o.state != State::Populating && !(o.node == self.node && *cell == self.cell)
                    })
                    .map(|o| Source {
                        cell: cell.clone(),
                        node: o.node.clone(),
                        start: part_start,
                        end: part_end,
                    })
                    .collect();
                if found.is_empty() && *cell != self.cell {
                    self.lookup.stale(cell, table.revision);
                    return Err(Status::unavailable(format!(
                        "cell {cell} has no ready analytics owner of {part_start:016x}"
                    )));
                }
                sources.extend(found);
            }
        }
        Ok(sources)
    }

    async fn page(
        &self,
        source: &Source,
        request: pb::RepairRequest,
    ) -> Result<pb::RepairReply, Status> {
        let table = self.lookup.routes(&source.cell).await?;
        let Some(member) = table.members.get(&source.node) else {
            self.copy_failed(&source.cell, table.revision);
            return Err(Status::unavailable(format!(
                "{} is not in its cell's analytics routes",
                source.node
            )));
        };
        let reply = self
            .call_slot(member, |mut c| async move { c.repair(request).await })
            .await;
        if reply.is_err() {
            self.copy_failed(&source.cell, table.revision);
        }
        reply
    }
}

pub struct Repair {
    store: Arc<Store>,
    peers: Arc<dyn RepairPeers>,
    node: String,
    cell: String,
    max_primary_per_cell: usize,
    holding: Mutex<BTreeMap<(u64, u64), (u64, Instant)>>,
}

impl Repair {
    pub fn new(store: Arc<Store>, peers: Arc<dyn RepairPeers>, node: &str, cell: &str) -> Self {
        Self {
            store,
            peers,
            node: node.to_owned(),
            cell: cell.to_owned(),
            max_primary_per_cell: 1,
            holding: Mutex::default(),
        }
    }

    /// Sets how many lexicographically smallest non-`Populating` owners in this cell may vote on
    /// an empty-directory bootstrap range (1 for 3+-cell DCs, 2 for the first cell of a 2-cell
    /// DC, 3 for a 1-cell DC).
    pub fn with_max_primary_per_cell(mut self, max: usize) -> Self {
        self.max_primary_per_cell = max.max(1);
        self
    }

    pub async fn tick(
        &self,
        directory: &Directory,
        generations: &BTreeMap<u64, BTreeMap<String, u64>>,
    ) -> Result<bool, Status> {
        if self.store.fresh().is_none() {
            return Err(Status::failed_precondition(
                "analytics store has not decided whether it started fresh",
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
                    tracing::warn!(%error, start = %format!("{start:016x}"), "analytics range copy failed; retrying");
                }
            }
        }
        Ok(held)
    }

    async fn range(
        &self,
        start: u64,
        end: u64,
        owners: &[placement::Owner],
        generation: u64,
    ) -> Result<bool, Status> {
        let held = self.store.held();
        let mine = owners.iter().find(|o| o.node == self.node).map(|o| o.state);
        match mine {
            None => {
                if !owners.iter().any(|o| o.state == State::Ready) {
                    return Ok(false);
                }
                self.holding
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .retain(|(s, e), _| !overlaps((*s, *e), (start, end)));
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
        tracing::info!(start = %format!("{start:016x}"), "holding an analytics range");
        Ok(true)
    }

    async fn fill(
        &self,
        start: u64,
        end: u64,
        owners: &[placement::Owner],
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
                        self.copy(&[source], false, start, end).await
                    }
                    None => self.repair(start, end, owners, generation).await,
                }
            }
            _ => {
                if !self.store.trusts(start, end)
                    || self.store.repaired().overlaps(start, end)
                    || self.store.held().overlaps(start, end)
                {
                    self.repair(start, end, owners, generation).await?;
                } else if mine == Some(State::Ready)
                    && owners
                        .iter()
                        .filter(|o| o.state != State::Populating && o.node < self.node)
                        .count()
                        >= self.max_primary_per_cell
                {
                    // On empty-directory bootstrap, non-primary sibling Ready owners have no log
                    // for existing sources and must not vote until caught up (Rule 4).
                    let store = self.store.clone();
                    blocking(move || store.mark_repaired(start, end))
                        .await?
                        .map_err(status)?;
                }
                Ok(())
            }
        }
    }

    async fn repair(
        &self,
        start: u64,
        end: u64,
        owners: &[placement::Owner],
        generation: u64,
    ) -> Result<(), Status> {
        let sources = self.peers.sources(start, end).await?;
        let listed = owners
            .iter()
            .filter(|o| o.node != self.node && o.state != State::Populating)
            .count();
        if listed >= 2 && coverage(&sources, start, end) < 2 {
            return Err(Status::unavailable(
                "routes list fewer analytics sources than this node's view",
            ));
        }
        let now = bedrock_lib::monotonic_now();
        let first = {
            let mut holding = self.holding.lock().unwrap_or_else(PoisonError::into_inner);
            let entry = holding.entry((start, end)).or_insert((generation, now));
            if entry.0 != generation {
                *entry = (generation, now);
            }
            entry.1
        };
        if now < first + HOLD {
            return Err(Status::unavailable(
                "waiting out claims a lost or replaced analytics owner may still take",
            ));
        }
        self.copy(&sources, true, start, end).await?;
        self.holding
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(start, end));
        Ok(())
    }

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
        let mut clean = repair && coverage(sources, start, end) >= 2;
        for source in sources {
            let mut after = Vec::new();
            let mut slot_records: Vec<pb::RepairRecord> = Vec::new();
            let mut slot_bytes: usize = 0;
            loop {
                let request = pb::RepairRequest {
                    start: source.start,
                    end: source.end,
                    after: after.clone(),
                    limit: store::MAX_LIMIT,
                    seal: !repair,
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
                if let Some(last) = reply.records.last() {
                    after = last.key.clone();
                }
                for rec in reply.records {
                    let same = match (slot_records.first(), store::prefix_len(&rec.key)) {
                        (Some(first), Some(at)) => first.key.get(..at) == rec.key.get(..at),
                        _ => slot_records.is_empty(),
                    };
                    if !same {
                        clean &= !self
                            .take(source, std::mem::take(&mut slot_records), repair)
                            .await?;
                        slot_bytes = 0;
                    }
                    slot_bytes = slot_bytes.saturating_add(rec.key.len() + rec.value.len());
                    if slot_bytes > MAX_SLOT_REPAIR_BYTES
                        || slot_records.len() >= MAX_SLOT_REPAIR_RECORDS
                    {
                        return Err(Status::resource_exhausted(
                            "analytics slot repair buffer limit exceeded",
                        ));
                    }
                    slot_records.push(rec);
                }
                if !reply.more {
                    break;
                }
            }
            clean &= !self.take(source, slot_records, repair).await?;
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

    async fn take(
        &self,
        source: &Source,
        mut records: Vec<pb::RepairRecord>,
        repair: bool,
    ) -> Result<bool, Status> {
        for _ in 0..8 {
            if consistent(&records)? {
                let is_repaired = has_repaired_meta(&records)?;
                let store = self.store.clone();
                blocking(move || store.install(&records, repair))
                    .await?
                    .map_err(status)?;
                return Ok(is_repaired);
            }
            records = self.reread(source, &records[0].key, repair).await?;
        }
        Err(Status::unavailable(
            "an analytics slot kept changing while it was copied",
        ))
    }

    async fn reread(
        &self,
        source: &Source,
        first: &[u8],
        repair: bool,
    ) -> Result<Vec<pb::RepairRecord>, Status> {
        let slot = SlotKey::parse_prefix(first)
            .ok_or_else(|| Status::data_loss("copied analytics record has invalid key"))?;
        let mut out = Vec::new();
        let mut bytes = 0usize;
        let mut after = slot.prefix.clone();
        loop {
            let request = pb::RepairRequest {
                start: slot.hash,
                end: slot.hash.wrapping_add(1),
                after: after.clone(),
                limit: store::MAX_LIMIT,
                seal: !repair,
            };
            let reply = self.peers.page(source, request).await?;
            let more = reply.more;
            for rec in reply.records {
                if !rec.key.starts_with(&slot.prefix) {
                    return Ok(out);
                }
                bytes = bytes.saturating_add(rec.key.len() + rec.value.len());
                if bytes > MAX_SLOT_REPAIR_BYTES || out.len() >= MAX_SLOT_REPAIR_RECORDS {
                    return Err(Status::resource_exhausted(
                        "analytics slot repair buffer limit exceeded",
                    ));
                }
                after = rec.key.clone();
                out.push(rec);
            }
            if !more {
                return Ok(out);
            }
        }
    }
}

fn has_repaired_meta(records: &[pb::RepairRecord]) -> Result<bool, Status> {
    let Some(at) = records.first().and_then(|r| store::prefix_len(&r.key)) else {
        return Ok(false);
    };
    let Some(meta) = records.iter().find(|r| &r.key[at..] == b"meta") else {
        return Ok(false);
    };
    let record = SlotRecord::decode(meta.value.as_slice())
        .map_err(|e| Status::data_loss(format!("copied analytics record decode: {e}")))?;
    Ok(record.repaired)
}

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
            sources
                .iter()
                .filter(|s| u128::from(s.start) <= at && at < span_end(s.end))
                .count()
        })
        .min()
        .unwrap_or(0)
}

fn consistent(records: &[pb::RepairRecord]) -> Result<bool, Status> {
    let Some(at) = records.first().and_then(|r| store::prefix_len(&r.key)) else {
        return Ok(true);
    };
    let corrupt =
        |e: prost::DecodeError| Status::data_loss(format!("copied analytics record decode: {e}"));
    let Some(meta) = records.iter().find(|r| &r.key[at..] == b"meta") else {
        return Ok(true);
    };
    let record = SlotRecord::decode(meta.value.as_slice()).map_err(corrupt)?;
    let mut seqs = Vec::new();
    let mut epoch = 0;
    for rec in records {
        if let Some(seq_bytes) = rec.key[at..].strip_prefix(b"log/") {
            let entry = pb::WalEntry::decode(rec.value.as_slice()).map_err(corrupt)?;
            let seq = <[u8; 8]>::try_from(seq_bytes).ok().map(u64::from_be_bytes);
            if seq != Some(entry.seq) {
                return Err(Status::data_loss(
                    "copied analytics WAL key does not match entry seq",
                ));
            }
            if entry.epoch < epoch {
                return Ok(false);
            }
            epoch = entry.epoch;
            seqs.push(entry.seq);
        }
    }
    let last_ok = record.end_seq <= record.flushed || epoch == record.end_epoch;
    Ok(seqs.into_iter().eq(record.flushed + 1..=record.end_seq) && last_ok)
}

/// Reports held `analytics` spans to the cell relay.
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

/// Decides once whether an empty store started fresh or lost its disk.
pub fn decide(store: &Store, directory: &Directory, node: &str) -> Result<(), store::Error> {
    if store.fresh().is_some() {
        return Ok(());
    }
    let owns = directory.values().flatten().any(|o| o.node == node);
    store.initialize(!owns)
}
