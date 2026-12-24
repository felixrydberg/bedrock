//! [`Placement`] over the region's topology record and the `volume` routes of this cell and its siblings (#113 / S-05).
//!
//! An actor's slots are in the cells [`actors::slots`] names; in each, the range holding its hash has the owners. A
//! truncation goes to every owner of those ranges that is not populating: an owner that holds no slot of the actor
//! answers with an empty slot, which needs nothing truncated, so no slot index rule is needed here.
//!
//! Sibling cells are reached through the relays configured for them (`sibling_relays`). Each read of this node's own
//! region's topology checks that configuration against this DC's cells; while it does not match, calls to other cells
//! fail closed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::{self, ActorId, cells::Cells as Lookup};
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::placement::{self, State};
use bedrock_lib::replication::pb::Member;
use bedrock_lib::transport::{Class, Peers, tls};
use bedrock_lib::volume as pb;
use tokio::time::Instant;
use tonic::Status;
use tonic::transport::Channel;

use super::Placement;
use crate::repair::Source;

/// How long one slot truncation call may take.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(5);

/// How often failed copies may ask a cell's relays for newer routes.
const REFRESH: Duration = Duration::from_secs(1);

pub struct Cells {
    lookup: Lookup,
    /// When a failed copy last asked for each cell's newer routes ([`refresh`]).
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
        location: &bedrock_lib::node::Location,
        node: &str,
        siblings: BTreeSet<String>,
    ) -> Self {
        Self {
            lookup: Lookup::new(client, location, siblings),
            refreshed: Mutex::default(),
            peers,
            region: location.region.clone(),
            dc: location.dc.clone(),
            cell: location.cell.clone(),
            node: node.to_owned(),
        }
    }

    /// A copy from `cell` failed with its routes at `revision`: the source no longer serves the span, or the relays lost it
    /// and may have dropped it from a newer view (#282). The next fetch must be newer, since a view in use never expires
    /// and the retries would ask a lost source for good.
    fn copy_failed(&self, cell: &str, revision: u64) {
        let mut refreshed = self
            .refreshed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if refresh(&mut refreshed, cell, bedrock_lib::monotonic_now()) {
            self.lookup.stale(cell, revision);
        }
    }

    async fn call_volume<T, Fut>(
        &self,
        member: &Member,
        call: impl FnOnce(pb::volume_client::VolumeClient<Channel>) -> Fut,
    ) -> Result<T, Status>
    where
        Fut: Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let channel = self
            .peers
            .pinned(
                &member.address,
                Class::Control,
                tls::Identity::from_member(member),
            )
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let client = pb::volume_client::VolumeClient::new(channel)
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES);
        let reply = self
            .peers
            .call(&member.address, Class::Control, TIMEOUT, call(client))
            .await?;
        Ok(reply.into_inner())
    }
}

/// Whether a copy that failed at `now` may ask for `cell`'s newer routes, noting it if so. Without a newer table that
/// asks every relay for the whole one, so many ranges waiting for one lost source share it.
fn refresh(refreshed: &mut BTreeMap<String, Instant>, cell: &str, now: Instant) -> bool {
    let due = refreshed.get(cell).is_none_or(|at| now >= *at + REFRESH);
    if due {
        refreshed.insert(cell.to_owned(), now);
    }
    due
}

fn hash(actor: &pb::Actor) -> Result<u64, Status> {
    ActorId::hash_of(&actor.id).map_err(|e| Status::invalid_argument(format!("{e:?}")))
}

#[async_trait]
impl Placement for Cells {
    async fn first_here(&self, actor: &pb::Actor) -> Result<bool, Status> {
        Ok(self.lookup.slots(actor).await?[0] == self.cell)
    }

    async fn truncate_others(&self, actor: &pb::Actor, through: u64) -> Result<bool, Status> {
        let hash = hash(actor)?;
        let mut cells = self.lookup.slots(actor).await?.to_vec();
        cells.sort();
        cells.dedup();
        let mut done = true;
        let (mut reached, mut failure) = (false, None);
        for cell in cells {
            let table = match self.lookup.routes(&cell).await {
                Ok(table) => table,
                Err(error) => {
                    tracing::debug!(%error, %cell, "no routes for a slot cell");
                    done = false;
                    failure = Some(error);
                    continue;
                }
            };
            reached = true;
            // A slot cell always has an owner for the actor's range: a missing directory or owner is a table that is not
            // there yet, never a slot with nothing to truncate.
            let directory = table.directories.get(VOLUME).cloned().unwrap_or_default();
            let owners = placement::owners(&directory, hash);
            if !owners.iter().any(|o| o.state != State::Populating) {
                self.lookup.stale(&cell, table.revision);
                done = false;
                continue;
            }
            for owner in owners {
                if owner.state == State::Populating || owner.node == self.node {
                    continue;
                }
                let Some(member) = table.members.get(&owner.node) else {
                    self.lookup.stale(&cell, table.revision);
                    done = false;
                    continue;
                };
                let request = pb::TruncateRequest {
                    actor: Some(actor.clone()),
                    through,
                };
                let answered = self
                    .call_volume(member, |mut c| async move { c.truncate(request).await })
                    .await;
                let finished = match answered {
                    Ok(answer) => answer.slot.is_some_and(|slot| {
                        // A node holding no slot of the actor has nothing to truncate.
                        slot.flushed >= through || (slot.epoch == 0 && slot.end.is_none())
                    }),
                    Err(error) => {
                        tracing::debug!(%error, node = %owner.node, "a slot truncation failed");
                        self.lookup.stale(&cell, table.revision);
                        false
                    }
                };
                done &= finished;
            }
        }
        match failure {
            Some(error) if !reached => Err(error),
            _ => Ok(done),
        }
    }

    async fn first_cell(&self, actor: &pb::Actor) -> Result<String, Status> {
        Ok(self.lookup.slots(actor).await?[0].clone())
    }

    async fn moving_in(&self, actor: &pb::Actor, version: u64) -> Result<bool, Status> {
        let (id, topology) = self.lookup.placed(actor, version).await?;
        let placed = |e: actors::Error| Status::invalid_argument(format!("{e:?}"));
        let Some(before) = actors::dc_before(&id, &topology).map_err(placed)? else {
            return Ok(false);
        };
        let now = actors::dc_of(&id, &topology).map_err(placed)?;
        Ok(before.name != now.name && now.name == self.dc)
    }
}

#[async_trait]
impl crate::repair::Peers for Cells {
    async fn sources(&self, start: u64, end: u64) -> Result<Vec<Source>, Status> {
        let topology = self.lookup.topology(&self.region, 0).await?;
        let dc = topology
            .dcs
            .iter()
            .find(|d| d.name == self.dc)
            .ok_or_else(|| {
                Status::failed_precondition(format!("the topology has no DC {}", self.dc))
            })?;
        let mut sources = Vec::new();
        for cell in &dc.cells {
            let table = self.lookup.routes(cell).await?;
            let directory = table.directories.get(VOLUME).cloned().unwrap_or_default();
            let first = placement::start_of(&directory, start);
            let stop = placement::span_end(end);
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
                    // Node names are unique within a cell only: a sibling cell's owner may share this node's.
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
                // This cell's other owners matter only where the DC has fewer than three cells.
                if found.is_empty() && *cell != self.cell {
                    self.lookup.stale(cell, table.revision);
                    return Err(Status::unavailable(format!(
                        "cell {cell} has no ready owner of {part_start:016x}"
                    )));
                }
                sources.extend(found);
            }
            if directory.is_empty() && *cell != self.cell {
                self.lookup.stale(cell, table.revision);
                return Err(Status::unavailable(format!(
                    "cell {cell} has no volume directory yet"
                )));
            }
        }
        Ok(sources)
    }

    async fn slots(&self, actor: &pb::Actor) -> Result<[String; actors::SLOTS], Status> {
        self.lookup.slots(actor).await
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
                "{} is not in its cell's routes",
                source.node
            )));
        };
        let reply = self
            .call_volume(member, |mut c| async move { c.repair(request).await })
            .await;
        if reply.is_err() {
            self.copy_failed(&source.cell, table.revision);
        }
        reply
    }
}

#[cfg(test)]
#[path = "../../tests/unit/placement.rs"]
mod tests;
