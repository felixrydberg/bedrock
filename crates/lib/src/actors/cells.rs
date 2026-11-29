//! Topology and sibling-cell volume routes shared by Compute and Volume (#148 / S-20b).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use tonic::Status;

use super::{ActorId, Topology};
use crate::client::{Client, Table};
use crate::datasets::capabilities::VOLUME;
use crate::node::Location;
use crate::volume as pb;

const TOPOLOGY_TTL: Duration = Duration::from_secs(10 * 60);

pub struct Cells {
    client: Arc<Client>,
    location: Location,
    siblings: BTreeSet<String>,
    topology: Mutex<BTreeMap<String, (Arc<Topology>, Instant)>>,
    /// The newest views returned to callers, and the revisions a failed operation used.
    seen: Mutex<BTreeMap<String, u64>>,
    stale: Mutex<BTreeMap<String, u64>>,
}

impl Cells {
    pub fn new(client: Arc<Client>, location: &Location, siblings: BTreeSet<String>) -> Self {
        Self {
            client,
            location: location.clone(),
            siblings,
            topology: Mutex::default(),
            seen: Mutex::default(),
            stale: Mutex::default(),
        }
    }

    /// The region's topology, at `version` or newer. A storage revision is not a topology version.
    pub async fn topology(&self, region: &str, version: u64) -> Result<Arc<Topology>, Status> {
        let now = crate::monotonic_now();
        if let Some((topology, read)) = self
            .topology
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(region)
            && now.duration_since(*read) < TOPOLOGY_TTL
            && topology.version >= version
        {
            return Ok(topology.clone());
        }
        let (topology, _) = Topology::read(&self.client, region, 0)
            .await
            .map_err(|error| match error {
                super::Error::Read(code, message) => Status::new(code, message),
                super::Error::Malformed(message) => Status::data_loss(message),
                super::Error::UnknownRegion(region) => {
                    Status::failed_precondition(format!("unknown region {region}"))
                }
            })?;
        let mut cached = self.topology.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = cached
            .entry(region.to_owned())
            .or_insert_with(|| (Arc::new(topology.clone()), now));
        if topology.version >= entry.0.version {
            *entry = (Arc::new(topology), now);
        }
        if entry.0.version < version {
            return Err(Status::unavailable(format!(
                "topology of {region} is at version {}, below {version}",
                entry.0.version
            )));
        }
        Ok(entry.0.clone())
    }

    /// The actor's ID and its topology. Invalid IDs never become retryable storage failures.
    pub async fn placed(
        &self,
        actor: &pb::Actor,
        version: u64,
    ) -> Result<(ActorId, Arc<Topology>), Status> {
        let region = actor
            .id
            .rsplit_once('_')
            .map(|(region, _)| region)
            .ok_or_else(|| Status::invalid_argument("an actor ID names its region"))?;
        // Checked before the topology read, so a malformed ID is refused even while the topology is unavailable.
        ActorId::hash_of(&actor.id).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let topology = self.topology(region, version).await?;
        let regions = BTreeMap::from([(region.to_owned(), (*topology).clone())]);
        let id = ActorId::parse(&regions, &actor.id)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        Ok((id, topology))
    }

    pub async fn slots(&self, actor: &pb::Actor) -> Result<[String; super::SLOTS], Status> {
        let (id, topology) = self.placed(actor, 0).await?;
        super::slots(&id, &topology)
            .map(|slots| slots.map(str::to_owned))
            .map_err(|e| Status::invalid_argument(e.to_string()))
    }

    /// A cell's volume table. A retry asks relays again after the previous operation marked its view stale.
    pub async fn routes(&self, cell: &str) -> Result<Arc<Table>, Status> {
        if cell != self.location.cell {
            let topology = self.topology(&self.location.region, 0).await?;
            if let Some(mismatch) = sibling_mismatch(
                &topology,
                &self.location.dc,
                &self.location.cell,
                &self.siblings,
            ) {
                return Err(Status::failed_precondition(mismatch));
            }
        }
        let stale = self
            .stale
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(cell);
        let result = if cell == self.location.cell {
            self.client.routes(VOLUME, stale).await
        } else {
            self.client.routes_in(cell, VOLUME, stale).await
        };
        let table = match result {
            Ok(table) => table,
            Err(error) => {
                if let Some(revision) = stale {
                    self.stale(cell, revision);
                }
                return Err(error);
            }
        };
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(cell.to_owned())
            .and_modify(|revision| *revision = (*revision).max(table.revision))
            .or_insert(table.revision);
        // A failure marked while this request was in flight belongs to the next caller, even at the same revision.
        Ok(table)
    }

    /// The next attempt must try to fetch a table newer than this failed view; never evicts a newer cached table.
    pub fn stale(&self, cell: &str, revision: u64) {
        self.stale
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(cell.to_owned())
            .and_modify(|previous| *previous = (*previous).max(revision))
            .or_insert(revision);
    }

    /// A claim failed after selecting its slots. Refresh used cell tables on the next request, without retrying here.
    pub fn refresh_routes(&self) {
        let seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        for (cell, revision) in seen.iter() {
            self.stale(cell, *revision);
        }
    }

    /// A slot refused a topology version. An older failed claim must not evict a newer topology read meanwhile.
    pub fn stale_topology(&self, region: &str, version: u64) {
        let mut topology = self.topology.lock().unwrap_or_else(PoisonError::into_inner);
        if topology
            .get(region)
            .is_some_and(|(view, _)| view.version <= version)
        {
            topology.remove(region);
        }
    }
}

/// Configured siblings must name exactly the other cells of this node's DC.
fn sibling_mismatch(
    topology: &Topology,
    dc: &str,
    cell: &str,
    configured: &BTreeSet<String>,
) -> Option<String> {
    let Some(found) = topology.dcs.iter().find(|d| d.name == dc) else {
        return Some(format!("the topology has no DC {dc}"));
    };
    let expected: BTreeSet<&String> = found.cells.iter().filter(|c| *c != cell).collect();
    let configured: BTreeSet<&String> = configured.iter().collect();
    let unknown: Vec<_> = configured.difference(&expected).collect();
    let missing: Vec<_> = expected.difference(&configured).collect();
    (!unknown.is_empty() || !missing.is_empty()).then(|| {
        format!("sibling_relays of DC {dc}: not in the DC {unknown:?}, without relays {missing:?}")
    })
}

#[cfg(test)]
#[path = "../../tests/unit/actor_cells.rs"]
mod tests;
