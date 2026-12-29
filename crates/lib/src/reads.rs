//! Reads served by L2 range owners (#56 / B-25) of Quicksilver and of the CDN's path rows (#83 / B-35): the `Reads`
//! service the shared client calls ([`crate::client`]). A node answers only for ranges it serves in its own placement
//! view, and only when its applied revision of the range reaches the caller's minimum, so a stale caller is turned away
//! instead of served old data. The value and the revision come from one engine snapshot.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::client::{LIST_BYTES, LIST_LIMIT};
use crate::membership;
use crate::placement::{self, Directory};
use crate::relays::client::{applied_at, applied_ranges};
use crate::relays::ranges::Range;
use crate::replication::pb;
use crate::storage::{Snapshot, StorageEngine, l2_key, l2_parts, l2_span};
use crate::transport::Caller;
use prost::Message;
use tonic::{Request, Response, Status};

pub struct Reads {
    pub node_id: String,
    pub cell: String,
    pub members: Arc<membership::View>,
    /// Read handles of the hosted datasets.
    pub engines: BTreeMap<String, Arc<dyn StorageEngine>>,
}

impl Reads {
    /// Checks caller authorization and returns the dataset's engine, placement directory and engine snapshot.
    fn open(
        &self,
        caller: Option<&Caller>,
        dataset: &str,
    ) -> Result<(Directory, Arc<dyn StorageEngine>), Status> {
        if let Some(caller) = caller {
            if dataset == crate::datasets::capabilities::QUICKSILVER && caller.service == "api" {
                caller.require(&["api"], Some(&self.cell))?;
            } else {
                caller.require(&membership::SERVICES, Some(&self.cell))?;
            }
        }
        let engine = self
            .engines
            .get(dataset)
            .ok_or_else(|| Status::failed_precondition("dataset is not hosted here"))?;
        let directory = self.members.directory(dataset)?;
        Ok((directory, engine.clone()))
    }
}

#[tonic::async_trait]
impl pb::reads_server::Reads for Reads {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        let request_ref = request.get_ref();
        let (directory, engine) = self.open(Caller::of(&request), &request_ref.dataset)?;
        let hash = placement::hash_of(
            &request_ref.dataset,
            &request_ref.namespace,
            &request_ref.key,
        );
        if !placement::serves(&directory, &self.node_id, hash) {
            return Err(Status::failed_precondition("not an owner of the range"));
        }
        let snapshot = engine.snapshot().map_err(unavailable)?;
        let start = placement::start_of(&directory, hash);
        let placed = (start, placement::end_of(&directory, start));
        // Fast path: check the single placed range marker without scanning every range in the engine.
        let revision = match applied_at(
            &*snapshot,
            &request_ref.dataset,
            &request_ref.namespace,
            &[],
            Some(placed),
        )
        .map_err(unavailable)?
        {
            Some(revision) if revision >= request_ref.min_revision => Some(revision),
            // During a split or merge, the node may still hold a wider validated range covering `hash`.
            _ => applied_ranges(&*snapshot, &request_ref.dataset)
                .map_err(unavailable)?
                .into_iter()
                .find(|(ns, (s, e), _)| {
                    ns == &request_ref.namespace && hash >= *s && (*e == 0 || hash < *e)
                })
                .map(|(_, _, revision)| revision),
        };
        let Some(revision) = revision.filter(|revision| *revision >= request_ref.min_revision)
        else {
            return Err(Status::aborted("range is behind the requested revision"));
        };
        let value = snapshot
            .get(&l2_key(hash, &request_ref.namespace, &request_ref.key))
            .map_err(unavailable)?;
        Ok(Response::new(pb::GetReply { revision, value }))
    }

    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListReply>, Status> {
        let request_ref = request.get_ref();
        let (directory, engine) = self.open(Caller::of(&request), &request_ref.dataset)?;
        if !placement::serves(&directory, &self.node_id, request_ref.range_start) {
            return Err(Status::failed_precondition("not an owner of the range"));
        }
        if !directory.contains_key(&request_ref.range_start) {
            return Err(Status::failed_precondition("not a range start"));
        }
        let placed = (
            request_ref.range_start,
            placement::end_of(&directory, request_ref.range_start),
        );
        if placed.1 != request_ref.range_end {
            return Err(Status::failed_precondition(
                "the caller's placement ends the range elsewhere",
            ));
        }
        let snapshot = engine.snapshot().map_err(unavailable)?;
        let applied: Vec<Applied> = applied_at(
            &*snapshot,
            &request_ref.dataset,
            &request_ref.namespace,
            &[],
            Some(placed),
        )
        .map_err(unavailable)?
        .into_iter()
        .map(|revision| (request_ref.namespace.clone(), placed, revision))
        .collect();
        list(
            &View {
                snapshot: &*snapshot,
                applied: &applied,
                directory: &directory,
                node: &self.node_id,
            },
            request_ref,
        )
        .map(Response::new)
    }
}

/// The value of `request.key`, or its absence, at this node's applied revision of the key's range.
pub fn get(view: &View, request: &pb::GetRequest) -> Result<pb::GetReply, Status> {
    let hash = placement::hash_of(&request.dataset, &request.namespace, &request.key);
    let revision = view
        .serving(&request.namespace, hash, request.min_revision)?
        .1;
    let value = view
        .snapshot
        .get(&l2_key(hash, &request.namespace, &request.key))
        .map_err(unavailable)?;
    Ok(pb::GetReply { revision, value })
}

/// Keys of the range starting at `request.range_start` with the prefix, after `start_after`, in key order: at most
/// `request.limit`, capped at [`LIST_LIMIT`] and [`LIST_BYTES`].
pub fn list(view: &View, request: &pb::ListRequest) -> Result<pb::ListReply, Status> {
    let ((start, end), revision) = view.serving(
        &request.namespace,
        request.range_start,
        request.min_revision,
    )?;
    if start != request.range_start {
        return Err(Status::failed_precondition("not a range start"));
    }
    // Until its applied markers match the placement range (after a split or merge), a scan would miss keys or return
    // another range's.
    let placed = placement::end_of(view.directory, start);
    if placed != request.range_end {
        return Err(Status::failed_precondition(
            "the caller's placement ends the range elsewhere",
        ));
    }
    if end != placed {
        return Err(Status::aborted("applied range differs from its placement"));
    }
    let limit = match request.limit {
        0 => LIST_LIMIT,
        limit => limit.min(LIST_LIMIT),
    } as usize;
    let namespace = request.namespace.as_bytes();
    // The smallest `limit + 1` matches; one more than a page tells whether there is more.
    let mut entries = BTreeMap::new();
    // ponytail: the span is hash-ordered, so it is scanned whole; a key-ordered index would stop at `limit`.
    for entry in view
        .snapshot
        .scan(&l2_span(start, end))
        .map_err(unavailable)?
    {
        let (key, value) = entry.map_err(unavailable)?;
        let Some((ns, key)) = l2_parts(&key) else {
            continue;
        };
        if ns == namespace
            && key.starts_with(&request.prefix)
            && key > request.start_after.as_slice()
        {
            entries.insert(key.to_vec(), value);
            if entries.len() > limit + 1 {
                entries.pop_last();
            }
        }
    }
    let mut reply = pb::ListReply {
        revision,
        entries: Vec::new(),
        more: entries.len() > limit,
    };
    // A page also stops before its encoding would pass [`LIST_BYTES`], which the caller cannot decode.
    let mut size = pb::ListReply {
        more: true,
        ..reply.clone()
    }
    .encoded_len();
    for (key, value) in entries.into_iter().take(limit) {
        let entry = pb::StateEntry { key, value };
        size += prost::encoding::message::encoded_len(2, &entry);
        if size > LIST_BYTES {
            if reply.entries.is_empty() {
                return Err(Status::resource_exhausted(
                    "an entry does not fit in a list reply",
                ));
            }
            reply.more = true;
            break;
        }
        reply.entries.push(entry);
    }
    Ok(reply)
}

/// `(namespace, range, revision)` of every range this node has validated progress for ([`applied_ranges`]).
pub type Applied = (String, Range, u64);

/// What one read sees: an engine snapshot, the ranges applied in it, and this node's placement view.
pub struct View<'a> {
    pub snapshot: &'a dyn Snapshot,
    pub applied: &'a [Applied],
    pub directory: &'a Directory,
    pub node: &'a str,
}

impl View<'_> {
    /// The followed range holding `hash` and its applied revision, when this node serves it at `min_revision`:
    /// `FAILED_PRECONDITION` when its view does not let it serve the range, `ABORTED` when it is behind.
    fn serving(
        &self,
        namespace: &str,
        hash: u64,
        min_revision: u64,
    ) -> Result<(Range, u64), Status> {
        if !placement::serves(self.directory, self.node, hash) {
            return Err(Status::failed_precondition("not an owner of the range"));
        }
        let applied = self.applied.iter().find(|(ns, (start, end), _)| {
            ns == namespace && hash >= *start && (*end == 0 || hash < *end)
        });
        match applied {
            Some((_, range, revision)) if *revision >= min_revision => Ok((*range, *revision)),
            _ => Err(Status::aborted("range is behind the requested revision")),
        }
    }
}

fn unavailable(error: crate::storage::StorageError) -> Status {
    Status::unavailable(error.to_string())
}

#[cfg(test)]
#[path = "../tests/unit/reads.rs"]
mod tests;
