//! Shared replication event format (B-08, `kv.md` §8, §17).
//!
//! Every dataset, including `cdn` retention, replicates the same [`Event`]s. Operations are `SET`, `DELETE`, and
//! `Bulk`, so writers and relays stay generic. [`writer`] assigns sequences and commits events (B-09);
//! [`crate::relays`] provides the shared session transport.

pub mod log;
pub mod materialized;
pub mod quorum;
pub mod raft;
pub mod writer;

pub mod pb {
    tonic::include_proto!("bedrock.replication");
}
// The volume protocol imports the same generated Member, rather than a second routing-record type.
pub use pb::Member;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub dataset: String,
    pub namespace: String,
    /// The road the event travels on, see [`stream`]. Transport only: a node merges its streams, and ordering,
    /// gap detection and resume all use `sequence`.
    pub stream: String,
    /// Orders authoritative changes within the namespace, starting at 1. The only replication counter.
    pub sequence: u64,
    /// Writer epoch. Fencing belongs to the write path; relays and receivers pass it on unchanged.
    pub epoch: u64,
    /// Commit time in milliseconds since the Unix epoch. Set once by the authoritative writer (the API for product
    /// data, the cell Raft leader for local control); every hop passes it on unchanged
    /// and reports `now - committed_at` as end-to-end lag.
    pub committed_at: u64,
    pub key: Vec<u8>,
    pub operation: Operation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operation {
    Set(Vec<u8>),
    Delete,
    /// Many keys of the namespace in one revision, each with its new value or `None` for a delete (#76 / B-09c).
    /// The event's own `key` is empty. A range stream carries only the changes in its range.
    Bulk(Vec<(Vec<u8>, Option<Vec<u8>>)>),
}

impl Event {
    /// Every key the event changes, with its new value or `None` for a delete: one, or a bulk's many.
    pub fn changes(&self) -> Vec<(&[u8], Option<&[u8]>)> {
        match &self.operation {
            Operation::Set(value) => vec![(&self.key, Some(value))],
            Operation::Delete => vec![(&self.key, None)],
            Operation::Bulk(changes) => changes
                .iter()
                .map(|(key, value)| (key.as_slice(), value.as_deref()))
                .collect(),
        }
    }

    /// A single-key event has a key. A bulk has none and changes at least one key, none of them empty.
    pub fn well_formed(&self) -> bool {
        match &self.operation {
            Operation::Bulk(changes) => {
                self.key.is_empty()
                    && !changes.is_empty()
                    && changes.iter().all(|(key, _)| !key.is_empty())
            }
            _ => !self.key.is_empty(),
        }
    }
}

/// Road `partition` of `dataset`'s stream pool, e.g. `kv-0`. Datasets never share a stream.
pub fn stream(dataset: &str, partition: u32) -> String {
    format!("{dataset}-{partition}")
}

impl From<Event> for pb::Event {
    fn from(e: Event) -> Self {
        pb::Event {
            dataset: e.dataset,
            namespace: e.namespace,
            stream: e.stream,
            sequence: e.sequence,
            epoch: e.epoch,
            committed_at: e.committed_at,
            key: e.key,
            value: match &e.operation {
                Operation::Set(value) => Some(value.clone()),
                Operation::Delete | Operation::Bulk(_) => None,
            },
            changes: match e.operation {
                Operation::Bulk(changes) => changes
                    .into_iter()
                    .map(|(key, value)| pb::Change { key, value })
                    .collect(),
                Operation::Set(_) | Operation::Delete => Vec::new(),
            },
        }
    }
}

impl From<pb::Event> for Event {
    fn from(e: pb::Event) -> Self {
        Event {
            dataset: e.dataset,
            namespace: e.namespace,
            stream: e.stream,
            sequence: e.sequence,
            epoch: e.epoch,
            committed_at: e.committed_at,
            key: e.key,
            operation: if e.changes.is_empty() {
                e.value.map_or(Operation::Delete, Operation::Set)
            } else {
                Operation::Bulk(e.changes.into_iter().map(|c| (c.key, c.value)).collect())
            },
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/replication.rs"]
mod tests;
