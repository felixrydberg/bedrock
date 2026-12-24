use std::collections::BTreeSet;
use std::sync::Arc;

use bedrock_lib::client::newest_table;
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use tonic::Status;

use super::slot::{Slot, call, gather};

/// Closes Durable Object namespace `namespace` on every volume node that owns a range of `cell`, in any state, as a
/// majority of its `relays` list them now (one pass's `Mark`s in `docs/spec/volume.tla`, #245). Returns whether all of
/// them had settled: a node that joined since then copies the mark with its range. An owner that does not answer fails it.
pub async fn close(
    peers: &Arc<Peers>,
    relays: &[String],
    cell: &str,
    namespace: &str,
) -> Result<bool, Status> {
    if relays.iter().collect::<BTreeSet<_>>().len() < 3 {
        return Err(Status::failed_precondition(
            "closing a namespace needs all three of the cell's relays configured",
        ));
    }
    let table = newest_table(peers, relays, VOLUME).await;
    let table = table
        .ok_or_else(|| Status::unavailable("no current volume routes from a majority of relays"))?;
    let directory = table
        .directories
        .get(VOLUME)
        .ok_or_else(|| Status::unavailable("the cell has no volume directory"))?;
    let mut owners: Vec<&str> = (directory.values().flatten())
        .map(|o| o.node.as_str())
        .collect();
    owners.sort_unstable();
    owners.dedup();
    let mut calls = Vec::new();
    for owner in owners {
        let member = table.members.get(owner).ok_or_else(|| {
            Status::unavailable(format!("volume node {owner} of cell {cell} is gone"))
        })?;
        let slot = Slot {
            cell: cell.to_owned(),
            address: member.address.clone(),
            identity: tls::Identity::from_member(member),
        };
        let request = pb::CloseRequest {
            namespace: namespace.to_owned(),
        };
        let peers = peers.clone();
        calls.push(async move {
            call(&peers, &slot, |mut c| async move { c.close(request).await }).await
        });
    }
    let mut settled = true;
    for (_, answer) in gather(calls, |_| false).await {
        settled &= answer?.settled;
    }
    Ok(settled)
}
