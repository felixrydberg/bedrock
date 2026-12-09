//! The cell membership publisher (#15 / B-12, `docs/spec/membership.md`): what a cell relay writes into the membership
//! dataset, and the placement directory beside it (#19 / B-16, §4 decision 13).
//!
//! Each cell relay watches its leaf members and its siblings' lists ([`bedrock_lib::relays::siblings`]); the cell's
//! embedded Raft leader ([`control`]) writes the union to `bedrock_lib::membership::DATASET`, namespace `{service}.{cell}`,
//! on a durable local quorum. A disconnected node stays a member for the grace period, so failover to another cell relay
//! changes nothing; a drained node leaves at once. Without a majority, or before the relay has caught up with the
//! published view, nothing is written and the view freezes. The publisher plans placement only once membership has
//! nothing left to write. Readers of the published namespace live in `bedrock_lib::membership`.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::Duration;

use bedrock_lib::datasets::capabilities::{pushed, ranged_datasets};
use bedrock_lib::membership::{Directories, Generations, SERVICES};
use bedrock_lib::placement::coverage;
use bedrock_lib::placement::{Directory, Owner, State, span_end};
use bedrock_lib::reconciliation::drain::{self, Drain};
use bedrock_lib::relays::MemberKey;
use bedrock_lib::relays::siblings::{self, Members};
use bedrock_lib::replication::pb;
use tokio::time::Instant;

use crate::placement;

mod cell;
pub mod control;

pub use cell::Cell;

#[derive(Debug, Clone, PartialEq)]
// ponytail: a pass plans a handful of changes, so boxing `Set` would save nothing measurable.
#[allow(clippy::large_enum_variant)]
pub enum Change {
    Set(pb::Member),
    Delete(MemberKey),
    Range {
        service: String,
        dataset: String,
        start: u64,
        owners: Vec<Owner>,
        /// Owner → the generation of its assignment, for a dataset no relay streams (#114 / S-06).
        generations: BTreeMap<String, u64>,
    },
    /// Deletes the range entry at `start`, joining its range to the one before (#66 / B-61, [`placement::merges`]).
    Merge {
        service: String,
        dataset: String,
        start: u64,
    },
    Drain {
        service: String,
        id: String,
        record: Drain,
    },
}

impl Change {
    fn service(&self) -> &str {
        match self {
            Change::Set(member) => &member.service,
            Change::Delete((service, _))
            | Change::Range { service, .. }
            | Change::Merge { service, .. }
            | Change::Drain { service, .. } => service,
        }
    }
}

/// Writes a plan in order from the revisions in `based`, each write building on the last, and returns the latest revision
/// written per service. Only a prefix of a plan may land: a later write alone can leave part of the hash space unowned. A
/// failed write may never have reached the API, so its base would still pass; it ends its service's plan, and the next pass
/// replans from the view.
async fn commit<F: Future<Output = Option<u64>>>(
    changes: Vec<Change>,
    mut based: BTreeMap<String, u64>,
    mut write: impl FnMut(Change, u64) -> F,
) -> BTreeMap<String, u64> {
    let mut written = BTreeMap::new();
    for change in changes {
        let service = change.service().to_owned();
        let Some(&base) = based.get(&service) else {
            continue;
        };
        match write(change, base).await {
            Some(revision) => {
                based.insert(service.clone(), revision);
                written.insert(service, revision);
            }
            None => {
                based.remove(&service);
            }
        }
    }
    written
}

/// What one cell relay sees: its own leaf members and each sibling's synced list, `None` while unreachable.
pub struct Observed<'a> {
    pub me: &'a str,
    /// Every relay in the cell: `me` and its siblings.
    pub relays: &'a [String],
    pub cell: &'a str,
    pub local: &'a Members,
    pub remote: &'a BTreeMap<String, Option<Members>>,
}

/// The desired-vs-published diff of `docs/spec/membership.tla`. Advances this relay's absence clocks, then returns the
/// writes only with a live majority of the cell's relays. The caller must hold Raft leadership before committing it.
pub fn plan(
    seen: &Observed,
    actual: &Members,
    absent: &mut BTreeMap<MemberKey, Instant>,
    now: Instant,
    grace: Duration,
) -> Option<Vec<Change>> {
    let mut held = Members::new();
    let mut left = BTreeSet::new();
    // Local first, then siblings by address: a duplicate identity resolves the same way on every pass.
    for list in std::iter::once(seen.local).chain(seen.remote.values().flatten()) {
        for (key, member) in list {
            if member.cell != seen.cell || !SERVICES.contains(&member.service.as_str()) {
                continue;
            }
            if member.status == pb::member::Status::Left as i32 {
                left.insert(key.clone());
            } else {
                held.entry(key.clone()).or_insert_with(|| member.clone());
            }
        }
    }
    absent.retain(|key, _| actual.contains_key(key) && !held.contains_key(key));
    for key in actual.keys().filter(|key| !held.contains_key(*key)) {
        absent.entry(key.clone()).or_insert(now);
    }
    if !majority(seen) {
        return None;
    }
    let mut changes: Vec<_> = held
        .iter()
        .filter(|(key, member)| actual.get(*key) != Some(*member))
        .map(|(_, member)| Change::Set(member.clone()))
        .collect();
    changes.extend(
        actual
            .keys()
            .filter(|key| {
                !held.contains_key(*key)
                    && (left.contains(*key) || now.duration_since(absent[*key]) >= grace)
            })
            .map(|key| Change::Delete(key.clone())),
    );
    Some(changes)
}

/// Followers still observe reconnects and restart absence clocks before they can publish again.
fn publication_plan(
    seen: &Observed,
    actual: &Members,
    absent: &mut BTreeMap<MemberKey, Instant>,
    now: Instant,
    grace: Duration,
    leader: bool,
) -> Option<Vec<Change>> {
    let changes = plan(seen, actual, absent, now, grace);
    if leader { changes } else { None }
}

/// This relay and its synced siblings.
fn live<'a>(seen: &Observed<'a>) -> impl Iterator<Item = &'a str> {
    std::iter::once(seen.me).chain(
        seen.remote
            .iter()
            .filter(|(_, list)| list.is_some())
            .map(|(relay, _)| relay.as_str()),
    )
}

/// A failed service view must not create changes from live observations or retain stale absence clocks.
fn retain_readable(
    readable: &BTreeSet<&str>,
    local: &mut Members,
    remote: &mut BTreeMap<String, Option<Members>>,
    absent: &mut BTreeMap<MemberKey, Instant>,
) {
    local.retain(|(service, _), _| readable.contains(service.as_str()));
    for members in remote.values_mut().flatten() {
        members.retain(|(service, _), _| readable.contains(service.as_str()));
    }
    absent.retain(|(service, _), _| readable.contains(service.as_str()));
}

/// The coverage of a `full_replica` dataset's directory (#87 / B-40). An owner holds a range only while it is connected
/// to a cell relay (this one or a synced sibling), still carries the dataset and its storage for it is healthy, so a
/// killed node is degraded at once, not after the grace period; members behind an unreachable sibling count as gone
/// until they reconnect. Each member is judged by one observation, local first as in [`plan`]. Redundancy wants as many
/// holders as placement can give each range: `replicas`, or fewer when fewer published members are `ready` `l2`
/// members carrying the dataset. Unlike placement, an unhealthy member still counts there: it keeps its ranges, so the
/// cell stays degraded until it recovers.
pub fn completeness(
    seen: &Observed,
    actual: &Members,
    service: &str,
    dataset: &str,
    directory: &Directory,
    replicas: usize,
) -> coverage::Coverage {
    let carries = |m: &pb::Member| m.datasets.iter().any(|d| d == dataset);
    let mut observed: BTreeMap<&str, &pb::Member> = BTreeMap::new();
    for list in std::iter::once(seen.local).chain(seen.remote.values().flatten()) {
        for member in list.values() {
            if member.cell == seen.cell && member.service == service {
                observed.entry(member.node_id.as_str()).or_insert(member);
            }
        }
    }
    // ponytail: B-62's per-range `damaged` spans would refine this; a partly quarantined dataset is already `unhealthy`,
    // so until then such a member counts as holding none of its ranges.
    let holders: BTreeSet<&str> = observed
        .into_iter()
        .filter(|(_, m)| {
            m.status != pb::member::Status::Left as i32
                && carries(m)
                && !m.unhealthy.iter().any(|d| d == dataset)
        })
        .map(|(id, _)| id)
        .collect();
    let placeable = actual
        .iter()
        .filter(|((s, _), m)| {
            s == service
                && m.status == pb::member::Status::Ready as i32
                && m.roles.iter().any(|r| r == "l2")
                && carries(m)
        })
        .count();
    coverage::coverage(directory, replicas.min(placeable), |node| {
        holders.contains(node)
    })
}

/// Keeps the owners of a dataset no relay streams (`volume`) that left `members` listed, as unhealthy members that get
/// nothing new, and releases at most one for replacement. A replacement repairs each range from its other owners and
/// stays `repaired` until a claim heals it, so it needs two whole voters there: present `ready` owners whose size reports
/// cover the range and show none of it healing. Nothing is released while a range copies. Replacing two owners of a
/// range together, or one while another heals, would leave its actors one voter (#77 / B-58, Rivet Depot's one
/// membership change at a time). A member that comes back keeps its ranges and copies nothing; two owners of a range
/// that never come back need an operator, as in Depot. Returns the members it kept.
fn keep_lost(
    directory: &Directory,
    members: &mut BTreeMap<String, pb::Member>,
    dataset: &str,
) -> BTreeSet<String> {
    let owners = || directory.values().flatten();
    // Only an owner with a whole copy (ready, or leaving and still the source) is worth waiting for.
    let lost: BTreeSet<String> = owners()
        .filter(|o| !members.contains_key(&o.node) && o.state != State::Populating)
        .map(|o| o.node.clone())
        .collect();
    // A whole voter: a present, healthy ready owner whose size reports cover the range and show none of it healing.
    let whole = |owner: &Owner, start: u64, end: u64| {
        members.get(&owner.node).is_some_and(|member| {
            owner.state == State::Ready
                && !member.unhealthy.iter().any(|d| d == dataset)
                && crate::placement::healed(&member.sizes, start.into(), span_end(end))
        })
    };
    let copying = owners().any(|o| o.state != State::Ready && members.contains_key(&o.node));
    // Replacing `node` repairs each of its ranges from the others, which needs two whole voters there.
    let replaceable = |node: &String| {
        let mut entries = directory.iter().peekable();
        while let Some((&start, owners)) = entries.next() {
            let end = entries.peek().map_or(0, |(next, _)| **next);
            if owners.iter().any(|o| &o.node == node)
                && owners.iter().filter(|o| whole(o, start, end)).count() < 2
            {
                return false;
            }
        }
        true
    };
    let released = if copying {
        None
    } else {
        lost.iter().find(|n| replaceable(n)).cloned()
    };
    let kept: BTreeSet<String> = lost
        .into_iter()
        .filter(|n| Some(n) != released.as_ref())
        .collect();
    for node in &kept {
        members.insert(
            node.clone(),
            pb::Member {
                node_id: node.clone(),
                datasets: vec![dataset.into()],
                unhealthy: vec![dataset.into()],
                ..Default::default()
            },
        );
    }
    kept
}

fn validated_revision(snapshot: Option<u64>, applied: Option<u64>, empty: bool) -> Option<u64> {
    match (snapshot, applied) {
        (Some(snapshot), Some(applied)) if snapshot <= applied => Some(snapshot),
        // A fresh validated empty stream has no persisted cursor until its first event or bootstrap.
        (None, Some(0)) if empty => Some(0),
        _ => None,
    }
}

/// Whether this relay's live side is a strict majority of the cell's relays; without one, nothing is written.
pub fn majority(seen: &Observed) -> bool {
    live(seen).count() * 2 > seen.relays.len()
}

/// One service's directory writes from the published `actual` members, per dataset it places, over the members
/// carrying that dataset: complete the handoffs `ready` reports, otherwise assign (`docs/spec/membership.tla` and
/// `handoff.tla`, `Write`).
/// For a dataset no relay streams (`volume`, #114 / S-06), each owner's assignment has a generation: an owner keeps
/// the one it has, and one new to a range gets `revision + 1`, above the revision this plan read and below any later
/// plan's. A populating owner counts as ready only for its current generation.
#[allow(clippy::too_many_arguments)]
pub fn place(
    service: &str,
    actual: &Members,
    directories: &Directories,
    generations: &Generations,
    revision: u64,
    ready: &siblings::Ready,
    drains: &[Drain],
    replicas: usize,
    max_moving: usize,
) -> Vec<Change> {
    let mut changes = Vec::new();
    for dataset in ranged_datasets(service) {
        let mut members: BTreeMap<_, _> = actual
            .iter()
            .filter(|((s, _), member)| s == service && member.datasets.iter().any(|d| d == dataset))
            .map(|((_, id), member)| (id.clone(), member.clone()))
            .collect();
        let empty = Directory::new();
        let directory = directories.get(dataset).unwrap_or(&empty);
        let kept = if pushed(dataset) {
            BTreeSet::new()
        } else {
            keep_lost(directory, &mut members, dataset)
        };
        let owned = generations.get(dataset);
        let generation = |start: u64, node: &str| {
            owned
                .and_then(|g| g.get(&start))
                .and_then(|g| g.get(node))
                .copied()
                .unwrap_or(0)
        };
        let ready: BTreeSet<(String, u64)> = ready
            .iter()
            .filter(|(((s, _), d), _)| s == service && d == dataset)
            .flat_map(|(((_, node), _), spans)| {
                spans
                    .iter()
                    .filter(|(start, _, copied)| *copied == generation(*start, node))
                    .map(|(start, _, _)| (node.clone(), *start))
            })
            .collect();
        // Storage trouble in a dataset takes no new ranges of it (B-14). Such members keep what they hold for B-22 to
        // rebuild; sources skip them meanwhile. Their copy may be damaged, so it also cannot release a healthy one.
        let unhealthy: BTreeSet<String> = members
            .iter()
            .filter(|(_, m)| m.unhealthy.iter().any(|d| d == dataset))
            .map(|(id, _)| id.clone())
            .chain(kept)
            .collect();
        let healthy = members
            .iter()
            .filter(|(id, _)| !unhealthy.contains(*id))
            .map(|(id, member)| (id.clone(), member.clone()))
            .collect();
        let mut entries = placement::handoff(directory, &healthy, &ready);
        if entries.is_empty() {
            // A drain's members are `draining`, and its rate bounds the handoffs (#68 / B-21b).
            let drained = drain::apply(&members, drains, dataset);
            // A cell's first owners of a dataset no relay streams (`volume`) have nothing anywhere to copy, so they start
            // `ready` (#114 / S-06), and the handoff limit does not bound that plan. Every later owner copies and reports.
            let bootstrap = directory.is_empty() && !pushed(dataset);
            let moving = if bootstrap {
                usize::MAX
            } else {
                drain::moving(drains, max_moving)
            };
            entries = placement::assign(directory, &drained, &unhealthy, replicas, moving);
            if bootstrap {
                // An ownerless initial write would consume this bootstrap before any node joins (#148 / S-20b).
                // Like handoff.tla's Write guard, keep the initial empty view until the plan has an owner. It waits for
                // `replicas` of them: an owner added later copies from fewer than a quorum of slots, which leaves the range
                // `repaired` and new actors there one voter (#77 / B-58).
                if entries.values().any(|owners| owners.len() < replicas) {
                    continue;
                }
                for owner in entries.values_mut().flatten() {
                    owner.state = State::Ready;
                }
            }
        }
        // Merges wait for a pass with nothing else to write, so they never share a plan with a split. The merged range
        // keeps the earlier entry's generations, so only ranges whose owners have the same generation in both merge:
        // otherwise an owner would forget its copy of the later part and copy it again.
        let merges = if entries.is_empty() {
            placement::merges(directory)
                .into_iter()
                .filter(|start| {
                    let before = bedrock_lib::placement::start_of(directory, start - 1);
                    directory[start]
                        .iter()
                        .all(|o| generation(before, &o.node) == generation(*start, &o.node))
                })
                .collect()
        } else {
            Vec::new()
        };
        let assigned = |start: u64, owners: &[Owner]| -> BTreeMap<String, u64> {
            if pushed(dataset) {
                return BTreeMap::new();
            }
            let before = bedrock_lib::placement::owners(directory, start);
            let cover = bedrock_lib::placement::start_of(directory, start);
            owners
                .iter()
                .map(|o| {
                    let kept = before.iter().any(|b| b.node == o.node);
                    let g = if kept {
                        generation(cover, &o.node)
                    } else {
                        revision + 1
                    };
                    (o.node.clone(), g)
                })
                .filter(|(_, g)| *g != 0)
                .collect()
        };
        // Each entry is its own write, and handoff.tla's `Write` checks each against the entry before it. Written from the
        // last start down, each one already has its final end, and the plan was made against the range it splits, which
        // has not been written yet. In ascending order, a view in between would show an entry's new owners over the
        // range's old, wider bounds. Its leaving owner would then seal the part a later entry hands back to it as ready
        // (soak seed 1, #77 / B-58). A first plan has no range to split and must start at 0, so it goes in order.
        let mut entries: Vec<_> = entries.into_iter().collect();
        if !directory.is_empty() {
            entries.reverse();
        }
        changes.extend(entries.into_iter().map(|(start, owners)| Change::Range {
            service: service.into(),
            dataset: dataset.into(),
            start,
            generations: assigned(start, &owners),
            owners,
        }));
        changes.extend(merges.into_iter().map(|start| Change::Merge {
            service: service.into(),
            dataset: dataset.into(),
            start,
        }));
    }
    changes
}

/// The ranges `node` is listed in, in any state.
fn owned(directory: &Directory, node: &str) -> Vec<pb::Span> {
    let mut entries = directory.iter().peekable();
    let mut spans = Vec::new();
    while let Some((&start, owners)) = entries.next() {
        if owners.iter().any(|o| o.node == node) {
            let end = entries.peek().map_or(0, |(next, _)| **next);
            spans.push(pb::Span { start, end });
        }
    }
    spans
}

/// A placement view, its assignment generations and the exact membership revision captured with them.
struct DirectoryAt {
    revision: u64,
    directories: Directories,
    generations: Generations,
}

impl DirectoryAt {
    fn ranges(&self, dataset: &str, node: &str) -> pb::Ranges {
        let spans = self
            .directories
            .get(dataset)
            .map(|directory| owned(directory, node))
            .unwrap_or_default();
        let generations = if pushed(dataset) {
            Vec::new()
        } else {
            let owned = self.generations.get(dataset);
            spans
                .iter()
                .map(|s| {
                    owned
                        .and_then(|g| g.get(&s.start))
                        .and_then(|g| g.get(node))
                        .copied()
                        .unwrap_or(0)
                })
                .collect()
        };
        pb::Ranges {
            dataset: dataset.into(),
            revision: self.revision,
            spans,
            generations,
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/membership.rs"]
mod tests;
