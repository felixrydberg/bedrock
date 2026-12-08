use std::collections::BTreeSet;

use sha2::{Digest, Sha256};
use tonic::Status;

use super::storage;
use crate::relays::ranges::Range;
use crate::storage::{Snapshot, StorageEngine, StorageResult, named, prefixed};

/// Revision marking that a range consumer exists, so a restart resumes every namespace it held.
pub(super) fn marker_prefix(dataset: &str, (start, end): (u64, u64)) -> String {
    format!("relay:range:{dataset}:{start:016x}-{end:016x}:")
}

/// The ranges of `dataset` held in `engine` before a restart, from their consumers' markers. Returns an internal
/// status on storage failure and a data-loss status for malformed active markers.
pub(super) fn held(engine: &dyn StorageEngine, dataset: &str) -> Result<BTreeSet<Range>, Status> {
    let prefix = format!("relay:range:{dataset}:");
    let revisions = engine
        .snapshot()
        .map_err(storage)?
        .revisions_in(&[prefixed(&prefix)])
        .map_err(storage)?;
    revisions
        .iter()
        .filter(|(_, value)| **value == 1)
        .filter_map(|(name, _)| name.strip_prefix(&prefix))
        .map(|rest| {
            marker_range(rest).ok_or_else(|| Status::data_loss("invalid relay range marker"))
        })
        .collect()
}

/// The range at the start of a marker, after its `relay:range:{dataset}:` prefix.
pub(super) fn marker_range(rest: &str) -> Option<Range> {
    let start = u64::from_str_radix(rest.get(..16)?, 16).ok()?;
    let end = u64::from_str_radix(rest.get(17..33)?, 16).ok()?;
    (rest.get(16..17)? == "-" && rest.get(33..34)? == ":").then_some((start, end))
}

/// One consumer's validated position in `snapshot`: what the snapshot holds for this scope is the stream's state at that
/// revision. `None` until it has validated progress. For the checkers of #25 / B-23, simulated and real.
pub fn applied_at(
    snapshot: &dyn Snapshot,
    dataset: &str,
    namespace: &str,
    prefix: &[u8],
    span: Option<Range>,
) -> StorageResult<Option<u64>> {
    let names = Names::of(dataset, namespace, prefix, span);
    let revisions = snapshot.revisions_in(&[
        named(&names.active),
        named(&names.pending),
        named(&names.revision),
    ])?;
    let validated =
        revisions.get(&names.active) == Some(&1) && revisions.get(&names.pending) != Some(&1);
    Ok(validated
        .then(|| revisions.get(&names.revision).copied())
        .flatten())
}

/// `(namespace, range, revision)` of every range consumer of `dataset` with validated progress in `snapshot`.
pub fn applied_ranges(
    snapshot: &dyn Snapshot,
    dataset: &str,
) -> StorageResult<Vec<(String, Range, u64)>> {
    let prefix = format!("relay:range:{dataset}:");
    let mut applied = Vec::new();
    for (name, value) in snapshot.revisions_in(&[prefixed(&prefix)])? {
        let Some(rest) = name.strip_prefix(&prefix).filter(|_| value == 1) else {
            continue;
        };
        let (Some(range), Some(namespace)) = (marker_range(rest), rest.get(34..)) else {
            continue;
        };
        if let Some(revision) = applied_at(snapshot, dataset, namespace, &[], Some(range))? {
            applied.push((namespace.to_owned(), range, revision));
        }
    }
    Ok(applied)
}

/// The revision names of one consumer's progress.
pub(super) struct Names {
    pub(super) active_prefix: String,
    pub(super) active: String,
    pub(super) revision: String,
    pub(super) pending: String,
    pub(super) marker: Option<String>,
}

impl Names {
    pub(super) fn of(dataset: &str, namespace: &str, prefix: &[u8], span: Option<Range>) -> Self {
        let mut hash = Sha256::new();
        let range = span.map(|(start, end)| [start.to_be_bytes(), end.to_be_bytes()].concat());
        // A range is part of the identity, so one namespace can be held in several ranges.
        for part in [dataset.as_bytes(), namespace.as_bytes(), prefix]
            .into_iter()
            .chain(range.as_deref())
        {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        let scope = format!("{:x}", hash.finalize());
        let active_prefix = format!("relay:active:{scope}:");
        let selector = span
            .map(|(start, end)| format!("l2:{start:016x}-{end:016x}"))
            .unwrap_or_default();
        Names {
            active: format!("{active_prefix}{selector}"),
            active_prefix,
            revision: format!("relay:cursor:{scope}:{selector}"),
            pending: format!("relay:pending:{scope}:{selector}"),
            marker: span.map(|range| marker_prefix(dataset, range) + namespace),
        }
    }
}
