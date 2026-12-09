//! L2 range assignment (#18 / B-15, `feature-drafts.md` §4 decisions 12 and 13), run by the cell relays' membership publisher.
//!
//! Pure and deterministic, so every relay computes the same result from the same inputs.
//! - [`assign`] is run by the cell relays' majority membership publisher. From the published placement directory and
//!   membership it returns the directory entries to write: ranges of removed members get new owners, and members far from
//!   their capacity-weighted share take ranges from the most loaded, splitting where needed. [`handoff`] then marks
//!   owners `ready` as their relays report them so and removes `leaving` ones (#22 / B-21). [`merges`] joins neighbours
//!   whose owners are the same again (#66 / B-61).
//! - A range weighs its share of the hash space, or, once members report range sizes (`volume`, #111 / S-03), its stored
//!   bytes, or, once they report served load (#127 / S-19), its smoothed load: load replaces bytes. A range no holder has
//!   reported yet weighs its hash span at the reported ranges' average weight per hash. A split by bytes cuts where the
//!   estimated bytes divide as wanted, half on each side of the reported middle, spread evenly; a split by load cuts
//!   only at the edges of the reported sub-buckets, so a hot actor's load is never guessed to lie on both sides. A member
//!   is moved to within [`FILL`] of its target only once it is [`TRIGGER`] away, so weights must drift by the difference
//!   before a range moves again.
//! - A range whose maintainer reports its flush lag at [`FLUSH_LAG_MS`] or more is split near its middle and one part
//!   handed to another member, so each part gets its own database writer (#127 / S-19).
//!
//! The directory types and the read side ([`bedrock_lib::placement::owners`] and the rest) stay in `bedrock-lib`.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};

use bedrock_lib::placement::{
    Directory, FLUSH_LAG_MS, LOAD_BUCKETS, Owner, State, span_end, sub_bucket,
};
use bedrock_lib::replication::pb;

/// The hash space is `[0, 2⁶⁴)`.
const SPACE: u128 = 1 << 64;
/// A move fills a member to at most this far above its target and leaves a donor at least this far below its own.
const FILL: f64 = 0.1;
/// Members within this of their target are left alone, so a join or removal moves nothing else.
const TRIGGER: f64 = 0.15;
/// Donors tried for an under-loaded member before it waits for the next plan.
const TRIES: usize = 16;
/// Bytes the whole hash space weighs on top of what it stores, so an empty or new cell still spreads ranges by hash.
const EMPTY: u128 = 1 << 30;
/// Weight per unit of reported load, so small loads keep their resolution as integer weights.
const LOAD_SCALE: f64 = 1000.0;
/// By load, the whole hash space weighs this share of the reported load on top, so cold ranges still spread by hash.
const LOAD_FLOOR: f64 = 1.0 / 64.0;

/// What placement weighs ranges by.
#[derive(Clone, Copy, PartialEq)]
enum By {
    Hash,
    Bytes,
    Load,
}

/// A member's report of one span it holds, from `start` (its key) to `end`, as cumulative points `(hash, weight below
/// it)` from `(start, 0)` to `(end, total)`, linear between them.
struct Report {
    end: u128,
    points: Vec<(u128, f64)>,
}

/// The weight below `x` on the piecewise linear `points`, clamped to their ends.
fn below(points: &[(u128, f64)], x: u128) -> f64 {
    let (first, last) = (points[0], points[points.len() - 1]);
    let x = x.clamp(first.0, last.0);
    let i = points.partition_point(|p| p.0 < x);
    if i == 0 {
        return first.1;
    }
    let (a, b) = (points[i - 1], points[i]);
    a.1 + (b.1 - a.1) * (x - a.0) as f64 / (b.0 - a.0) as f64
}

/// A member's reports by start, of bytes, or of load: a span without a load report is left out.
fn reports_of(member: &pb::Member, by: By) -> BTreeMap<u128, Report> {
    member
        .sizes
        .iter()
        .filter_map(|size| {
            let span = size.span.as_ref()?;
            let start = u128::from(span.start);
            let end = span_end(span.end);
            let points = match by {
                By::Load if size.load.is_empty() => return None,
                By::Load if size.load.len() == 1 => vec![(start, 0.0), (end, size.load[0] as f64)],
                By::Load => {
                    let mut total = 0.0;
                    let mut points = vec![(start, 0.0)];
                    for (i, load) in size.load.iter().enumerate() {
                        total += *load as f64;
                        points.push((
                            sub_bucket(start, end, (i + 1) * LOAD_BUCKETS / size.load.len()),
                            total,
                        ));
                    }
                    points.dedup_by(|b, a| {
                        let same = a.0 == b.0;
                        if same {
                            a.1 = b.1;
                        }
                        same
                    });
                    points
                }
                _ => {
                    let bytes = size.bytes as f64;
                    match size.middle {
                        0 => vec![(start, 0.0), (end, bytes)],
                        m => vec![(start, 0.0), (u128::from(m), bytes / 2.0), (end, bytes)],
                    }
                }
            };
            Some((start, Report { end, points }))
        })
        .collect()
}

/// Whether `sizes` cover `[from, end)` and show none of it healing.
pub(crate) fn healed(sizes: &[pb::RangeSize], from: u128, end: u128) -> bool {
    let mut spans: Vec<(u128, u128, bool)> = sizes
        .iter()
        .filter_map(|s| {
            let span = s.span.as_ref()?;
            Some((u128::from(span.start), span_end(span.end), s.healing))
        })
        .filter(|(start, stop, _)| *start < end && *stop > from)
        .collect();
    spans.sort_unstable();
    let mut at = from;
    for (start, stop, healing) in spans {
        if healing || start > at {
            return false;
        }
        at = at.max(stop);
    }
    at >= end
}

/// Cumulative points `(hash, weight below it)`, as in [`Report`].
type Points = [(u128, f64)];

/// The estimated weight of `[start, end)` when `reports` cover all of it, with the points of a report of exactly it.
fn estimate(
    reports: &BTreeMap<u128, Report>,
    start: u128,
    end: u128,
) -> Option<(f64, Option<&Points>)> {
    let (mut weight, mut covered, mut points) = (0.0, 0, None);
    for (&from, report) in reports
        .range(..end)
        .rev()
        .take_while(|(_, r)| r.end > start)
    {
        weight += below(&report.points, end) - below(&report.points, start);
        covered += report.end.min(end) - from.max(start);
        if (from, report.end) == (start, end) {
            points = Some(report.points.as_slice());
        }
    }
    (covered == end - start).then_some((weight, points))
}

/// The entries to write so every range has `replicas` owners, in distinct failure domains when possible, and members
/// hold their capacity-weighted share. At most `max_moving` ranges are in handoff at once, counting those already moving.
/// Ranges of members missing from `members` (removed after the grace period) are reassigned; draining, unhealthy and
/// non-`l2` members get nothing new, and the ranges a draining member holds hand off like any `leaving` owner's
/// (#68 / B-21b). Decreasing `replicas` removes excess owners through bounded leaving handoffs. A range whose flush lag
/// stays over [`FLUSH_LAG_MS`] is split and part of it moved, within the same cap.
pub fn assign(
    directory: &Directory,
    members: &BTreeMap<String, pb::Member>,
    unhealthy: &BTreeSet<String>,
    replicas: usize,
    max_moving: usize,
) -> Directory {
    let mut plan = Plan::new(directory, members, unhealthy, replicas);
    plan.repair(replicas, max_moving);
    plan.relieve(max_moving);
    plan.rebalance(max_moving);
    for owners in plan.ranges.values() {
        let nodes: BTreeSet<&str> = owners.iter().map(|owner| owner.node.as_str()).collect();
        assert_eq!(nodes.len(), owners.len(), "a node owns a range twice");
    }
    plan.ranges
        .into_iter()
        .filter(|(start, owners)| directory.get(start) != Some(owners))
        .collect()
}

struct Plan<'a> {
    members: &'a BTreeMap<String, pb::Member>,
    ranges: Directory,
    /// Member → starts of the ranges it holds.
    held: BTreeMap<&'a str, BTreeSet<u64>>,
    load: BTreeMap<&'a str, u128>,
    /// Eligible members only.
    target: BTreeMap<&'a str, f64>,
    /// Eligible members by load / target, as `f64` bits: non-negative floats order like their bit patterns.
    order: BTreeSet<(u64, &'a str)>,
    /// Ranges with an owner not yet `ready`.
    moving: usize,
    /// Each range's weight: its hash span, its estimated bytes, or its estimated load.
    weights: BTreeMap<u64, u128>,
    /// By bytes or load, each range's weight below each of its points, as in [`Report`], which splits cut by.
    points: BTreeMap<u64, Vec<(u128, f64)>>,
    by: By,
    /// Ready ranges whose maintainer reports its flush lag over the bound, with that maintainer.
    lagging: Vec<(u64, String)>,
    /// Ranges an owner has not shown healed: a repaired slot there votes only after a claim, so moving another of
    /// their slots first could leave an actor one voter (#77 / B-58, Rivet Depot's learner gate).
    healing: BTreeSet<u64>,
}

impl<'a> Plan<'a> {
    fn new(
        directory: &Directory,
        members: &'a BTreeMap<String, pb::Member>,
        unhealthy: &BTreeSet<String>,
        replicas: usize,
    ) -> Self {
        let mut ranges = directory.clone();
        // An empty directory is one unowned range.
        ranges.entry(0).or_default();
        for owners in ranges.values_mut() {
            owners.retain(|o| members.contains_key(&o.node));
        }
        let by = measure_by(members);
        let reports: BTreeMap<&str, _> = members
            .iter()
            .filter(|(_, m)| !m.sizes.is_empty())
            .map(|(id, m)| (id.as_str(), reports_of(m, by)))
            .collect();
        let mut plan = Plan {
            members,
            ranges,
            held: BTreeMap::new(),
            load: BTreeMap::new(),
            target: BTreeMap::new(),
            order: BTreeSet::new(),
            moving: 0,
            weights: BTreeMap::new(),
            points: BTreeMap::new(),
            by,
            lagging: Vec::new(),
            healing: BTreeSet::new(),
        };
        plan.init_healing();
        let known = plan.collect_known_and_lagging(&reports);
        plan.init_weights(&known);
        plan.init_loads();
        plan.init_targets(unhealthy, replicas);
        plan
    }

    fn init_healing(&mut self) {
        // An owner that has not reported a range whole and unhealing has not shown it healed: a repair's report follows
        // its ready report by up to a measuring period. Where no member reports sizes, nothing heals.
        let sized = self.members.values().any(|m| !m.sizes.is_empty());
        if !sized {
            return;
        }
        for (&start, owners) in &self.ranges {
            let (from, end) = (u128::from(start), self.end(start));
            let healing = owners
                .iter()
                .filter(|o| o.state != State::Populating)
                .any(|o| !healed(&self.members[&o.node].sizes, from, end));
            if healing {
                self.healing.insert(start);
            }
        }
    }

    /// The largest estimate of any owner holding the whole range, and ready ranges whose maintainer's flush lag
    /// exceeds [`FLUSH_LAG_MS`].
    fn collect_known_and_lagging<'r>(
        &mut self,
        reports: &'r BTreeMap<&str, BTreeMap<u128, Report>>,
    ) -> BTreeMap<u64, (f64, Option<&'r Points>)> {
        let mut known = BTreeMap::new();
        for (&start, owners) in &self.ranges {
            let (from, end) = (u128::from(start), self.end(start));
            let estimates = owners
                .iter()
                .filter(|o| o.state != State::Populating)
                .filter_map(|o| estimate(reports.get(o.node.as_str())?, from, end));
            if let Some(best) = estimates.reduce(|a, b| if b.0 > a.0 { b } else { a }) {
                known.insert(start, best);
            }
            // The first owner not populating writes the range database (`bedrock-volume`'s `cold::maintainer`).
            let maintainer = owners.iter().find(|o| o.state != State::Populating);
            let lag = maintainer.and_then(|o| {
                let span = self.members.get(&o.node)?.sizes.iter().find(|s| {
                    s.span
                        .as_ref()
                        .is_some_and(|s| u128::from(s.start) == from && span_end(s.end) == end)
                })?;
                Some((span.lag_ms, o.node.clone()))
            });
            if let Some((lag, node)) = lag
                && lag >= FLUSH_LAG_MS
                && owners.iter().all(|o| o.state == State::Ready)
            {
                self.lagging.push((start, node));
            }
        }
        known
    }

    fn init_weights(&mut self, known: &BTreeMap<u64, (f64, Option<&Points>)>) {
        let (sum, span): (f64, u128) = known.keys().fold((0.0, 0), |(b, s), start| {
            (b + known[start].0, s + self.span(*start))
        });
        let density = if span > 0 { sum / span as f64 } else { 0.0 };
        // Weight per unit reported, and what the whole space weighs on top.
        let (scale, floor) = match self.by {
            By::Load => (LOAD_SCALE, (sum * LOAD_SCALE * LOAD_FLOOR).max(LOAD_SCALE)),
            _ => (1.0, EMPTY as f64),
        };
        for start in self.ranges.keys().copied().collect::<Vec<_>>() {
            let span = self.span(start);
            if self.by == By::Hash {
                self.weights.insert(start, span);
                continue;
            }
            let (from, end) = (u128::from(start), self.end(start));
            let unknown = [(from, 0.0), (end, span as f64 * density)];
            let (_, points) = known.get(&start).copied().unwrap_or((0.0, None));
            let points: Vec<(u128, f64)> = match points {
                Some(points) => points.to_vec(),
                None => match known.get(&start) {
                    Some((estimate, _)) => vec![(from, 0.0), (end, *estimate)],
                    None => unknown.to_vec(),
                },
            }
            .into_iter()
            .map(|(x, w)| (x, w * scale + (x - from) as f64 * floor / SPACE as f64))
            .collect();
            let weight = points[points.len() - 1].1.round() as u128;
            self.weights.insert(start, weight);
            self.points.insert(start, points);
        }
    }

    fn init_loads(&mut self) {
        let starts: Vec<u64> = self.ranges.keys().copied().collect();
        for start in starts {
            let size = self.size(start);
            let owners = &self.ranges[&start];
            self.moving += usize::from(owners.iter().any(|o| o.state != State::Ready));
            for owner in owners.iter().filter(|o| holds(o)) {
                let node = self.members.get_key_value(&owner.node).unwrap().0.as_str();
                *self.load.entry(node).or_default() += size;
                self.held.entry(node).or_default().insert(start);
            }
        }
    }

    fn init_targets(&mut self, unhealthy: &BTreeSet<String>, replicas: usize) {
        let eligible: Vec<(&'a str, &pb::Member)> = self
            .members
            .iter()
            .filter(|(id, m)| {
                m.status == pb::member::Status::Ready as i32
                    && m.roles.iter().any(|r| r == "l2")
                    && !unhealthy.contains(*id)
            })
            .map(|(id, m)| (id.as_str(), m))
            .collect();
        let eligible_ids: BTreeSet<&str> = eligible.iter().map(|(id, _)| *id).collect();
        // Ineligible members keep what they hold; the eligible ones share the rest.
        let kept: u128 = self
            .load
            .iter()
            .filter(|(n, _)| !eligible_ids.contains(*n))
            .map(|(_, l)| l)
            .sum();
        let total: u128 = self.weights.values().sum();
        let demand = replicas as f64 * total as f64 - kept as f64;
        // Each member's share of its scarcest resource. A resource some member leaves unset (0) is ignored.
        let mut weight = vec![f64::INFINITY; eligible.len()];
        let resources: [fn(&pb::Member) -> f64; 2] = [|m| m.cpus, |m| m.disk_mb as f64];
        for resource in resources {
            let values: Vec<f64> = eligible.iter().map(|(_, m)| resource(m)).collect();
            if values.iter().all(|v| *v > 0.0) {
                let total: f64 = values.iter().sum();
                for (w, v) in weight.iter_mut().zip(&values) {
                    *w = w.min(v / total);
                }
            }
        }
        let weight: Vec<f64> = weight
            .into_iter()
            .map(|w| if w.is_finite() { w } else { 1.0 })
            .collect();
        let total: f64 = weight.iter().sum();
        for ((node, _), w) in eligible.iter().zip(weight) {
            let target = (w / total * demand).max(1.0);
            let load = *self.load.entry(node).or_default();
            self.target.insert(node, target);
            self.order.insert((ratio(load, target), node));
        }
    }

    /// Gives every range missing owners new `populating` ones, fewest owners first. A ready range is split so the new
    /// owners take only what they have room for; a moving range is not split, since its handoff is already under way.
    fn repair(&mut self, replicas: usize, max_moving: usize) {
        let mut todo: Vec<(usize, u64)> = self
            .ranges
            .iter()
            .map(|(start, owners)| (owners.iter().filter(|o| holds(o)).count(), *start))
            .filter(|(have, _)| *have < replicas)
            .collect();
        todo.sort();
        for (_, start) in todo {
            loop {
                let owners = &self.ranges[&start];
                let have = owners.iter().filter(|o| holds(o)).count();
                let moving = owners.iter().any(|o| o.state != State::Ready);
                if have >= replicas || (!moving && self.moving >= max_moving) {
                    break;
                }
                let picks = self.pick(start, replicas - have);
                if picks.is_empty() {
                    break;
                }
                let size = self.size(start);
                let piece = if moving {
                    size
                } else {
                    // Redundancy comes before balance: with no room left anywhere, the whole range goes.
                    picks
                        .iter()
                        .map(|n| self.room(n))
                        .min()
                        .filter(|room| *room > 0)
                        .map_or(size, |room| room.min(size))
                };
                let at = self.split(start, piece).unwrap_or(start);
                for node in picks {
                    self.add(at, node);
                }
                if !moving {
                    self.moving += 1;
                }
                if at == start {
                    break;
                }
            }
        }

        for start in self.ranges.keys().copied().collect::<Vec<_>>() {
            if self.moving >= max_moving {
                break;
            }
            let owners = &self.ranges[&start];
            // A move hands off one of a healing range's voting slots, as a rebalance does ([`Plan::donor_range`]).
            if self.healing.contains(&start) || owners.iter().any(|o| o.state != State::Ready) {
                continue;
            }
            let held: Vec<_> = owners.iter().filter(|o| holds(o)).collect();
            // A drain (#68 / B-21b) hands each range of a draining owner to an eligible member. With none to take it
            // the owner stays, so a drain never costs a range its redundancy.
            let draining = held
                .iter()
                .find(|o| self.members[&o.node].status == pb::member::Status::Draining as i32)
                .map(|o| o.node.clone());
            if let Some(old) = draining {
                if let Some(new) = self.pick(start, 1).first().copied() {
                    self.mark_leaving(start, &old);
                    self.add(start, new);
                    self.moving += 1;
                }
                continue;
            }
            if held.len() > replicas {
                let old = held[0].node.clone();
                self.mark_leaving(start, &old);
                self.moving += 1;
                continue;
            }
            if held.len() != replicas {
                continue;
            }

            let mut domain_counts = BTreeMap::<&str, usize>::new();
            for owner in &held {
                if let Some(domain) = self.domain(&owner.node) {
                    *domain_counts.entry(domain).or_default() += 1;
                }
            }
            let Some(old) = held
                .iter()
                .find(|o| {
                    self.domain(&o.node)
                        .is_some_and(|domain| domain_counts[domain] > 1)
                })
                .map(|o| o.node.clone())
            else {
                continue;
            };
            let Some(new) = self.pick(start, 1).first().copied() else {
                continue;
            };
            let Some(domain) = self.domain(new) else {
                continue;
            };
            if domain_counts.contains_key(domain) {
                continue;
            }

            self.mark_leaving(start, &old);
            self.add(start, new);
            self.moving += 1;
        }
    }

    /// The `missing` least-loaded eligible members to add to a range, in failure domains its owners lack when possible.
    fn pick(&self, start: u64, missing: usize) -> Vec<&'a str> {
        let owners = &self.ranges[&start];
        let mut domains: Vec<Option<&str>> = owners
            .iter()
            .filter(|o| holds(o))
            .map(|o| self.domain(&o.node))
            .collect();
        let mut picks = Vec::new();
        // ponytail: scans every member when too few domains exist; index members by domain if large cells need it.
        for distinct in [true, false] {
            for &(_, node) in &self.order {
                if picks.len() == missing {
                    return picks;
                }
                let domain = self.domain(node);
                if owners.iter().any(|o| o.node == node)
                    || picks.contains(&node)
                    || (distinct && domain.is_some() && domains.contains(&domain))
                {
                    continue;
                }
                picks.push(node);
                domains.push(domain);
            }
        }
        picks
    }

    /// Moves ranges from the most to the least loaded until every member is within [`TRIGGER`] of its target, or nothing
    /// more can move.
    fn rebalance(&mut self, max_moving: usize) {
        let mut stuck = BTreeSet::new();
        while self.moving < max_moving {
            let Some(&(under, u)) = self.order.iter().find(|(_, n)| !stuck.contains(n)) else {
                return;
            };
            let under = f64::from_bits(under);
            let donors: Vec<&'a str> = self
                .order
                .iter()
                .rev()
                .take(TRIES)
                .map(|(r, d)| (f64::from_bits(*r), *d))
                .take_while(|(over, _)| {
                    *over > 1.0 && (under < 1.0 - TRIGGER || *over > 1.0 + TRIGGER)
                })
                .map(|(_, d)| d)
                .collect();
            if under >= 1.0 || donors.is_empty() {
                return;
            }
            match donors
                .into_iter()
                .find_map(|d| self.donor_range(d, u).map(|start| (d, start)))
            {
                Some((d, start)) => self.give(start, d, u),
                None => {
                    stuck.insert(u);
                }
            }
        }
    }

    /// `d`'s ready range for `u` to take without losing failure-domain spread, preferring ranges `u` spreads further,
    /// then the largest. A range one hash wide cannot be split, so it is taken only whole and only if it fits the piece:
    /// otherwise `u` would end as far over its target as `d` was, and the next plan would move it again.
    fn donor_range(&self, d: &str, u: &str) -> Option<u64> {
        let mut best: Option<((usize, u128), u64)> = None;
        let piece = self.piece(d, u);
        for &start in self.held.get(d)? {
            let owners = &self.ranges[&start];
            let indivisible = self.cut(start, piece).is_none();
            if self.size(start) == 0
                || indivisible
                || self.healing.contains(&start)
                || owners
                    .iter()
                    .any(|o| o.state != State::Ready || o.node == u)
            {
                continue;
            }
            let others = owners.iter().map(|o| o.node.as_str()).filter(|n| *n != d);
            let before = self.spread(others.clone().chain([d]));
            let after = self.spread(others.chain([u]));
            if after < before {
                continue;
            }
            let key = (after - before, self.size(start));
            if best.is_none_or(|(k, _)| key > k) {
                best = Some((key, start));
            }
        }
        best.map(|(_, start)| start)
    }

    /// As much as `u` has room for and `d` can spare.
    fn piece(&self, d: &str, u: &str) -> u128 {
        let need = (1.0 + FILL) * self.target[u] - self.load[u] as f64;
        let spare = self.load[d] as f64 - (1.0 - FILL) * self.target[d];
        need.min(spare).max(1.0) as u128
    }

    /// Hands the tail of `d`'s range to `u`, a [`Plan::piece`] of it.
    fn give(&mut self, start: u64, d: &'a str, u: &'a str) {
        let at = self
            .split(start, self.piece(d, u))
            .expect("donor ranges can be cut to the piece");
        self.mark_leaving(at, d);
        self.add(at, u);
        self.moving += 1;
    }

    fn mark_leaving(&mut self, start: u64, node: &str) {
        let node = self.members.get_key_value(node).unwrap().0.as_str();
        self.ranges
            .get_mut(&start)
            .unwrap()
            .iter_mut()
            .filter(|o| o.node == node)
            .for_each(|o| o.state = State::Leaving);
        self.held.get_mut(node).unwrap().remove(&start);
        self.set_load(node, self.load[node] - self.size(start));
    }

    /// Where to cut a range so a part weighing at most `piece` moves: `(start of the part, cut)`, the cut being the
    /// range's end when it moves whole. By hash and bytes the part is the tail weighing `piece`; by load it is the
    /// heaviest head or tail ending at a sub-bucket edge. `None` when no such part exists: the range is one hash wide,
    /// or, by load, every edge leaves more than `piece` on both sides.
    fn cut(&self, start: u64, piece: u128) -> Option<(u64, u128)> {
        let (size, from, end) = (self.size(start), u128::from(start), self.end(start));
        if piece >= size {
            return Some((start, end));
        }
        if self.by == By::Hash {
            let at = start + (size - piece) as u64;
            return Some((at, u128::from(at)));
        }
        if end - from < 2 {
            return None;
        }
        let points = &self.points[&start];
        if self.by == By::Bytes {
            // The hash below which the weight is `size - piece`.
            let want = (size - piece) as f64;
            let i = points
                .partition_point(|p| p.1 < want)
                .clamp(1, points.len() - 1);
            let ((x0, w0), (x1, w1)) = (points[i - 1], points[i]);
            let at = if w1 > w0 {
                x0 + ((x1 - x0) as f64 * (want - w0) / (w1 - w0)) as u128
            } else {
                x1
            };
            let at = at.clamp(from + 1, end - 1);
            return Some((at as u64, at));
        }
        let mut best: Option<(u128, u64, u128)> = None;
        for &(at, below) in &points[1..points.len() - 1] {
            let head = (below.round() as u128).min(size);
            for (part, moving) in [(size - head, at as u64), (head, start)] {
                if part > 0 && part <= piece && best.is_none_or(|(b, _, _)| part > b) {
                    best = Some((part, moving, at));
                }
            }
        }
        best.map(|(_, moving, at)| (moving, at))
    }

    /// Splits off a part of a range weighing at most `piece`, as [`Plan::cut`] finds it, and returns where the part
    /// starts: `start` itself when the whole range is the part; `None` when no part fits.
    fn split(&mut self, start: u64, piece: u128) -> Option<u64> {
        let (moving, at) = self.cut(start, piece)?;
        if at < self.end(start) {
            self.split_at(start, at);
        }
        Some(moving)
    }

    /// Splits a range at the hash `at` inside it; both parts keep its owners.
    fn split_at(&mut self, start: u64, at: u128) {
        let (size, from) = (self.size(start), u128::from(start));
        assert!(
            from < at && at < self.end(start),
            "a split must fall inside the range"
        );
        let at = at as u64;
        let head = match self.by {
            By::Hash => u128::from(at) - from,
            _ => {
                let points = self.points.remove(&start).expect("weighed by points");
                let cut = below(&points, u128::from(at));
                let mut head: Vec<_> = points
                    .iter()
                    .copied()
                    .filter(|p| p.0 < u128::from(at))
                    .collect();
                head.push((u128::from(at), cut));
                let mut tail = vec![(u128::from(at), 0.0)];
                tail.extend(
                    points
                        .iter()
                        .filter(|p| p.0 > u128::from(at))
                        .map(|&(x, w)| (x, w - cut)),
                );
                self.points.insert(start, head);
                self.points.insert(at, tail);
                (cut.round() as u128).min(size)
            }
        };
        self.weights.insert(start, head);
        self.weights.insert(at, size - head);
        // The tail heals no sooner than the range it came from.
        if self.healing.contains(&start) {
            self.healing.insert(at);
        }
        let owners = self.ranges[&start].clone();
        for owner in owners.iter().filter(|o| holds(o)) {
            let node = self.members.get_key_value(&owner.node).unwrap().0.as_str();
            self.held.get_mut(node).unwrap().insert(at);
        }
        self.ranges.insert(at, owners);
    }

    /// Splits each lagging range near the middle of its weight and hands the upper part from its maintainer to the
    /// least-loaded eligible member that does not own it and keeps the range's failure-domain spread, so each part gets
    /// a database writer of its own, the moved one on another node. The moved part fits the band as in `rebalance`: if
    /// the upper half does not, the heaviest part that does moves, and with none the range waits. Within the cap on
    /// moving ranges.
    fn relieve(&mut self, max_moving: usize) {
        for (start, maintainer) in std::mem::take(&mut self.lagging) {
            if self.moving >= max_moving {
                return;
            }
            // `repair` may have handed the range off already, a draining maintainer's included.
            let owners = &self.ranges[&start];
            if self.healing.contains(&start)
                || !owners.iter().all(|o| o.state == State::Ready)
                || !owners.iter().any(|o| o.node == maintainer)
            {
                continue;
            }
            // The least-loaded member that spreads the range furthest, never less than the maintainer does, as in
            // `donor_range`.
            let others = owners
                .iter()
                .map(|o| o.node.as_str())
                .filter(|n| *n != maintainer);
            let before = self.spread(others.clone().chain([maintainer.as_str()]));
            let Some((after, new)) = self
                .order
                .iter()
                .map(|&(_, n)| n)
                .filter(|n| !owners.iter().any(|o| o.node == *n))
                .map(|n| (self.spread(others.clone().chain([n])), n))
                .min_by_key(|(after, _)| std::cmp::Reverse(*after))
            else {
                continue;
            };
            if after < before {
                continue;
            }
            // The part above the cut closest to half the weight, if it fits the band as a `rebalance` move must;
            // otherwise the heaviest part that does. A part beyond the band could come straight back by the next plan,
            // and its lag with it (`docs/spec/placement.tla`, NoReturn). With none, the range waits.
            // An ineligible (unhealthy) maintainer has no target to keep within the band: it keeps the range.
            if !self.target.contains_key(maintainer.as_str()) {
                continue;
            }
            let piece = self.piece(&maintainer, new);
            let (size, from, end) = (self.size(start), u128::from(start), self.end(start));
            let middle = if end - from < 2 {
                None
            } else if self.by == By::Hash {
                Some(from + (end - from) / 2)
            } else {
                // Any point by load, anywhere by bytes.
                let points = &self.points[&start];
                let half = points[points.len() - 1].1 / 2.0;
                if self.by == By::Load {
                    points[1..points.len() - 1]
                        .iter()
                        .min_by(|a, b| (a.1 - half).abs().total_cmp(&(b.1 - half).abs()))
                        .map(|p| p.0)
                } else {
                    self.cut(start, (size / 2).max(1))
                        .map(|(_, at)| at)
                        .filter(|at| *at < end)
                }
            };
            let upper = |at: u128| match self.by {
                By::Hash => end - at,
                _ => size - (below(&self.points[&start], at).round() as u128).min(size),
            };
            // The part `cut` finds, weighed as `split_at` will weigh it: a cut by bytes may land past `piece`.
            let fallback = self.cut(start, piece).filter(|&(moving, at)| {
                let part = if at >= end {
                    size
                } else if moving == start {
                    size - upper(at)
                } else {
                    upper(at)
                };
                part <= piece
            });
            let at = match middle.filter(|at| upper(*at) <= piece) {
                Some(at) => {
                    self.split_at(start, at);
                    at as u64
                }
                None => match fallback {
                    Some((moving, at)) => {
                        if at < end {
                            self.split_at(start, at);
                        }
                        moving
                    }
                    None => continue,
                },
            };
            self.mark_leaving(at, &maintainer);
            self.add(at, new);
            self.moving += 1;
        }
    }

    fn add(&mut self, start: u64, node: &'a str) {
        self.ranges.get_mut(&start).unwrap().push(Owner {
            node: node.into(),
            state: State::Populating,
        });
        self.held.entry(node).or_default().insert(start);
        self.set_load(node, self.load[node] + self.size(start));
    }

    fn set_load(&mut self, node: &'a str, load: u128) {
        if let Some(&target) = self.target.get(node) {
            self.order.remove(&(ratio(self.load[node], target), node));
            self.order.insert((ratio(load, target), node));
        }
        self.load.insert(node, load);
    }

    /// How much more `node` may take before it is [`FILL`] over its target.
    fn room(&self, node: &str) -> u128 {
        ((1.0 + FILL) * self.target[node] - self.load[node] as f64).max(0.0) as u128
    }

    /// A range's weight.
    fn size(&self, start: u64) -> u128 {
        self.weights[&start]
    }

    fn end(&self, start: u64) -> u128 {
        self.ranges
            .range((Excluded(start), Unbounded))
            .next()
            .map_or(SPACE, |(next, _)| u128::from(*next))
    }

    fn span(&self, start: u64) -> u128 {
        self.end(start) - u128::from(start)
    }

    /// An empty failure domain is the node's own.
    fn domain(&self, node: &str) -> Option<&'a str> {
        let domain = self.members[node].failure_domain.as_str();
        (!domain.is_empty()).then_some(domain)
    }

    /// How many failure domains `nodes` span.
    fn spread<'b>(&self, nodes: impl Iterator<Item = &'b str>) -> usize {
        let mut named = BTreeSet::new();
        nodes
            .filter(|n| self.domain(n).is_none_or(|d| named.insert(d)))
            .count()
    }
}

fn measure_by(members: &BTreeMap<String, pb::Member>) -> By {
    if members
        .values()
        .any(|m| m.sizes.iter().any(|s| s.load.iter().any(|l| *l > 0)))
    {
        By::Load
    } else if members.values().any(|m| !m.sizes.is_empty()) {
        By::Bytes
    } else {
        By::Hash
    }
}

fn ratio(load: u128, target: f64) -> u64 {
    (load as f64 / target).to_bits()
}

/// The entries to write as handoffs complete (#22 / B-21, `docs/spec/handoff.tla`, `Write`): a `populating` owner whose
/// relay reports it ready for the entry (`ready` holds `(node, start)`) becomes `ready`. Once no owner of an entry is
/// populating and a `ready` one is still in `members`, its `leaving` owners go, so no range loses its last holder. Callers
/// leave out members whose copy cannot be trusted.
pub fn handoff(
    directory: &Directory,
    members: &BTreeMap<String, pb::Member>,
    ready: &BTreeSet<(String, u64)>,
) -> Directory {
    directory
        .iter()
        .filter_map(|(start, owners)| {
            let mut next = owners.clone();
            for owner in &mut next {
                if owner.state == State::Populating && ready.contains(&(owner.node.clone(), *start))
                {
                    owner.state = State::Ready;
                }
            }
            if next.iter().all(|o| o.state != State::Populating)
                && next
                    .iter()
                    .any(|o| o.state == State::Ready && members.contains_key(&o.node))
            {
                next.retain(|o| o.state != State::Leaving);
            }
            (next != *owners).then_some((*start, next))
        })
        .collect()
}

/// Starts to delete so neighbouring ranges with the same owners, all `ready`, become one (#66 / B-61,
/// `docs/spec/membership.tla`, `Merge`). Without it ranges only split, so with churn their count, and every write's fan-out
/// to their streams, grows without bound. No hash changes owners, so a merge needs no handoff; members join their range
/// consumers once those agree (`docs/spec/merge.tla`).
pub fn merges(directory: &Directory) -> Vec<u64> {
    directory
        .iter()
        .zip(directory.iter().skip(1))
        .filter(|((_, before), (_, owners))| {
            nodes_of(owners).is_some_and(|nodes| Some(nodes) == nodes_of(before))
        })
        .map(|(_, (start, _))| *start)
        .collect()
}

/// The nodes of an entry whose owners are all `ready`.
fn nodes_of(owners: &[Owner]) -> Option<BTreeSet<String>> {
    let ready = !owners.is_empty() && owners.iter().all(|o| o.state == State::Ready);
    ready.then(|| owners.iter().map(|o| o.node.clone()).collect())
}

/// Populating and ready owners count towards a range's replicas; a leaving one is on its way out.
fn holds(owner: &Owner) -> bool {
    owner.state != State::Leaving
}

#[cfg(test)]
#[path = "../tests/unit/placement.rs"]
mod tests;
