//! Deleting a Durable Object namespace (#245, "Deleting the actor's namespace" in `docs/spec/volume.tla`).
//!
//! A delete runs in passes. A pass reads the topology and asks one Compute host in every cell of every region, DCs that are
//! leaving included, to close the namespace on every volume node of its cell. From its mark on, a node refuses every
//! object of the namespace, and names the namespace in its heartbeat replies, which stops the objects that are awake. A
//! node has settled once its mark is as old as a lease. The delete is confirmed by one pass, over all cells and shorter
//! than a lease, that finds every node settled: all of them were then marked before the pass began, so a node that
//! joined or lost its disk since copies the mark. Only then is the record removed. The volume erases the data later.
//!
//! A volume or Compute node that does not answer fails the delete with 503 until relays drop it. The namespace is then
//! partly closed, still listed by its record, and repeating the delete finishes it. Marks are never taken back.
//!
//! Nodes that join after the delete without copying a range have no mark: a whole new DC, or two new cells of one. There,
//! only the missing record refuses the namespace, so a host whose replica of the record still lags from before the
//! delete could create an object, which nobody can reach afterwards. The same holds for a DC added so shortly before the
//! delete that this Gateway's replica of the topology does not show it yet.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::actors::{self, ActorNamespace, Kind, Topology};
use bedrock_lib::client::Location;
use futures_util::FutureExt;
use futures_util::future::join_all;
use tonic::{Code, Status};

use crate::api::{Api, failed};

/// The API-key permission to delete Durable Object namespaces.
pub const WRITE: &str = "workers:write";
/// How long one pass may take: less than a volume lease (5 s), which a node's mark must be old to have settled.
const PASS: Duration = Duration::from_secs(4);
/// How long after a pass the next one starts.
const PAUSE: Duration = Duration::from_secs(1);
/// How long a delete keeps passing before it answers unavailable.
const DEADLINE: Duration = Duration::from_secs(30);

pub(crate) fn unreadable(error: actors::Error) -> Status {
    match error {
        actors::Error::Read(code, detail) => Status::new(code, detail),
        error => Status::data_loss(error.to_string()),
    }
}

/// Deletes `owner`'s namespace `id` and answers once no object of it answers anywhere.
pub(crate) async fn delete(api: &Arc<Api>, owner: String, id: &str) -> Result<(), Status> {
    let not_found = || Status::not_found("namespace not found");
    if id.is_empty() || id.contains('\0') {
        return Err(not_found());
    }
    let (record, revision) = ActorNamespace::read(&api.gateway.client, id, 0)
        .await
        .map_err(unreadable)?;
    record
        .filter(|r| r.owner == owner && r.kind == Kind::Do as i32)
        .ok_or_else(not_found)?;
    let (api, id) = (api.clone(), id.to_owned());
    // Its own task: a client that disconnects does not stop it halfway.
    bedrock_lib::ray::spawn(async move { finish(&api, &owner, &id, revision).await })
        .await
        .map_err(|e| Status::internal(format!("the delete stopped: {e}")))?
}

async fn finish(api: &Api, owner: &str, id: &str, revision: u64) -> Result<(), Status> {
    let writes = api.writes.as_ref();
    let writes = writes.ok_or_else(|| Status::unimplemented("management is off"))?;
    let deadline = bedrock_lib::monotonic_now() + DEADLINE;
    loop {
        let last = match tokio::time::timeout(PASS, pass(api, owner, id, revision).boxed()).await {
            Ok(Ok(true)) => break,
            Ok(Ok(false)) => Status::unavailable("the volume nodes have not settled"),
            // Another delete finished meanwhile.
            Ok(Err(status)) if status.code() == Code::NotFound => return Err(status),
            Ok(Err(status)) => status,
            Err(_) => Status::unavailable("a cell did not answer in time"),
        };
        if bedrock_lib::monotonic_now() + PAUSE >= deadline {
            return Err(Status::unavailable(last.message()));
        }
        tokio::time::sleep(PAUSE).await;
    }
    ActorNamespace::remove(writes, id).await.map_err(failed)
}

/// Closes the namespace once in every cell. Returns whether every volume node had settled.
async fn pass(api: &Api, owner: &str, id: &str, revision: u64) -> Result<bool, Status> {
    let router = api.gateway.router.as_ref();
    let router = router.ok_or_else(|| Status::unimplemented("no actor routing"))?;
    let regions = Topology::list(&api.gateway.client, revision)
        .await
        .map_err(unreadable)?;
    let mut cells = BTreeSet::new();
    for (region, topology) in &regions {
        for dc in topology.dcs.iter().chain(&topology.previous_dcs) {
            cells.extend(dc.cells.iter().map(|cell| (region, &dc.name, cell)));
        }
    }
    let closes = cells.into_iter().map(|(region, dc, cell)| {
        let cell = Location {
            region: region.clone(),
            dc: dc.clone(),
            cell: cell.clone(),
        };
        let regions = &regions;
        async move { router.close(id, owner, revision, regions, &cell).await }
    });
    // Every cell is asked whatever another answers, so an unreachable one does not keep the objects elsewhere alive.
    let mut settled = true;
    for answer in join_all(closes).await {
        settled &= answer?;
    }
    Ok(settled)
}
