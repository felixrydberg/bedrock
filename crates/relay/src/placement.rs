//! L2 range assignment (#18 / B-15, `feature-drafts.md` §4 decisions 12 and 13), run by the cell relays' membership publisher.
//!
//! Pure and deterministic, so every relay computes the same result from the same inputs.
//! - [`assign`] is run by the cell relays' majority membership publisher. From the published placement directory and
//!   membership it returns the directory entries to write: ranges of removed members get new owners, and members far from
//!   their capacity-weighted share take ranges from the most loaded, splitting where needed. [`handoff`] then marks
//!   owners `ready` as their relays report them so and removes `leaving` ones (#22 / B-21). [`merges`] joins neighbours
//!   whose owners are the same again (#66 / B-61).
//! - A range weighs its share of the hash space, or, once members report range sizes (`volume`, #111 / S-03), its stored
//!   bytes. A range no holder has reported yet weighs its hash span at the reported ranges' average bytes per hash. A
//!   split cuts where the estimated bytes divide as wanted: half on each side of the reported middle, spread evenly. A
//!   member is moved to within [`FILL`] of its target only once it is [`TRIGGER`] away, so sizes must drift by the
//!   difference before a range moves again.
//!
//! The directory types and the read side ([`bedrock_lib::placement::owners`] and the rest) stay in `bedrock-lib`.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};

use bedrock_lib::placement::{Directory, Owner, State};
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

/// A member's report of one span it holds, from `start` (its key) to `end`.
struct Report {
    end: u128,
    bytes: f64,
    middle: Option<u128>,
    /// A repaired slot in the span still waits for a claim to vote (#77 / B-58).
    healing: bool,
}

impl Report {
    /// Estimated bytes from `start` to `x`: half of them on each side of the middle, spread evenly.
    fn below(&self, start: u128, x: u128) -> f64 {
        let x = x.clamp(start, self.end);
        let part =
            |from: u128, to: u128, bytes: f64| bytes * (x - from) as f64 / (to - from) as f64;
        match self.middle {
            Some(m) if x <= m => part(start, m, self.bytes / 2.0),
            Some(m) => self.bytes / 2.0 + part(m, self.end, self.bytes / 2.0),
            None => part(start, self.end, self.bytes),
        }
    }
}

/// A member's reports by start.
fn reports_of(member: &pb::Member) -> BTreeMap<u128, Report> {
    member
        .sizes
        .iter()
        .filter_map(|size| {
            let span = size.span.as_ref()?;
            let end = if span.end == 0 {
                SPACE
            } else {
                u128::from(span.end)
            };
            let report = Report {
                end,
                bytes: size.bytes as f64,
                middle: (size.middle != 0).then_some(u128::from(size.middle)),
                healing: size.healing,
            };
            Some((u128::from(span.start), report))
        })
        .collect()
}

/// The estimated bytes of `[start, end)` when `reports` cover all of it, with the middle of a report of exactly it.
fn estimate(
    reports: &BTreeMap<u128, Report>,
    start: u128,
    end: u128,
) -> Option<(f64, Option<u128>)> {
    let (mut bytes, mut covered, mut middle) = (0.0, 0, None);
    for (&from, report) in reports
        .range(..end)
        .rev()
        .take_while(|(_, r)| r.end > start)
    {
        bytes += report.below(from, end) - report.below(from, start);
        covered += report.end.min(end) - from.max(start);
        if (from, report.end) == (start, end) {
            middle = report.middle;
        }
    }
    (covered == end - start).then_some((bytes, middle))
}

/// The entries to write so every range has `replicas` owners, in distinct failure domains when possible, and members
/// hold their capacity-weighted share. At most `max_moving` ranges are in handoff at once, counting those already moving.
/// Ranges of members missing from `members` (removed after the grace period) are reassigned; draining, unhealthy and
/// non-`l2` members get nothing new, and the ranges a draining member holds hand off like any `leaving` owner's
/// (#68 / B-21b). Decreasing `replicas` removes excess owners through bounded leaving handoffs.
pub fn assign(
    directory: &Directory,
    members: &BTreeMap<String, pb::Member>,
    unhealthy: &BTreeSet<String>,
    replicas: usize,
    max_moving: usize,
) -> Directory {
    let mut plan = Plan::new(directory, members, unhealthy, replicas);
    plan.repair(replicas, max_moving);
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
    /// Each range's weight: its hash span, or its estimated bytes once members report sizes.
    weights: BTreeMap<u64, u128>,
    /// Reported byte middles of ranges as reported, which splits cut around.
    middles: BTreeMap<u64, u128>,
    bytes: bool,
    /// Ranges an owner reports still healing: a repaired slot there votes only after a claim, so moving another of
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
        let reports: BTreeMap<&str, _> = members
            .iter()
            .filter(|(_, m)| !m.sizes.is_empty())
            .map(|(id, m)| (id.as_str(), reports_of(m)))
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
            middles: BTreeMap::new(),
            bytes: !reports.is_empty(),
            healing: BTreeSet::new(),
        };
        // The largest estimate of any owner holding the whole range.
        let mut known = BTreeMap::new();
        let mut healing_starts = Vec::new();
        for (&start, owners) in &plan.ranges {
            let (from, end) = (u128::from(start), plan.end(start));
            let estimates = owners
                .iter()
                .filter(|o| o.state != State::Populating)
                .filter_map(|o| estimate(reports.get(o.node.as_str())?, from, end));
            if let Some(best) = estimates.reduce(|a, b| if b.0 > a.0 { b } else { a }) {
                known.insert(start, best);
            }
            // A holder that has not reported this range has not shown it healed: a repair's report follows its ready
            // report by up to a measuring period. Without any reports (a dataset that publishes no sizes) nothing heals.
            let healing = !reports.is_empty()
                && owners
                    .iter()
                    .filter(|o| o.state != State::Populating)
                    .any(|o| {
                        reports.get(o.node.as_str()).is_none_or(|reports| {
                            estimate(reports, from, end).is_none()
                                || reports
                                    .range(..end)
                                    .rev()
                                    .take_while(|(_, r)| r.end > from)
                                    .any(|(_, r)| r.healing)
                        })
                    });
            if healing {
                healing_starts.push(start);
            }
        }
        plan.healing.extend(healing_starts);
        let (bytes, span): (f64, u128) = known.keys().fold((0.0, 0), |(b, s), start| {
            (b + known[start].0, s + plan.span(*start))
        });
        let density = if span > 0 { bytes / span as f64 } else { 0.0 };
        for start in plan.ranges.keys().copied().collect::<Vec<_>>() {
            let span = plan.span(start);
            let weight = match known.get(&start) {
                _ if !plan.bytes => span,
                Some((bytes, middle)) => {
                    if let Some(middle) = middle {
                        plan.middles.insert(start, *middle);
                    }
                    bytes.round() as u128 + span * EMPTY / SPACE
                }
                None => (span as f64 * density).round() as u128 + span * EMPTY / SPACE,
            };
            plan.weights.insert(start, weight);
        }
        let starts: Vec<u64> = plan.ranges.keys().copied().collect();
        for start in starts {
            let size = plan.size(start);
            let owners = &plan.ranges[&start];
            plan.moving += usize::from(owners.iter().any(|o| o.state != State::Ready));
            for owner in owners.iter().filter(|o| holds(o)) {
                let node = members.get_key_value(&owner.node).unwrap().0.as_str();
                *plan.load.entry(node).or_default() += size;
                plan.held.entry(node).or_default().insert(start);
            }
        }

        let eligible: Vec<(&'a str, &pb::Member)> = members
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
        let kept: u128 = plan
            .load
            .iter()
            .filter(|(n, _)| !eligible_ids.contains(*n))
            .map(|(_, l)| l)
            .sum();
        let total: u128 = plan.weights.values().sum();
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
            let load = *plan.load.entry(node).or_default();
            plan.target.insert(node, target);
            plan.order.insert((ratio(load, target), node));
        }
        plan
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
                let at = self.split(start, piece);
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
            let indivisible = self.bytes && self.span(start) < 2 && self.size(start) > piece;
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
        let at = self.split(start, self.piece(d, u));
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

    /// Splits off the last `piece` of a range's weight and returns where it starts; the whole range if it is no larger,
    /// or if the range is one hash wide.
    fn split(&mut self, start: u64, piece: u128) -> u64 {
        let size = self.size(start);
        if piece >= size {
            return start;
        }
        let (from, end) = (u128::from(start), self.end(start));
        let at = if !self.bytes {
            start + (size - piece) as u64
        } else if end - from < 2 {
            return start;
        } else {
            let (w, p) = (size as f64, piece as f64);
            let share = |part: f64, of: f64, hashes: u128| (hashes as f64 * part / of) as u128;
            let at = match self.middles.get(&start) {
                Some(&m) if p <= w / 2.0 => end - share(p, w / 2.0, end - m),
                Some(&m) => m - share(p - w / 2.0, w / 2.0, m - from),
                None => end - share(p, w, end - from),
            };
            at.clamp(from + 1, end - 1) as u64
        };
        assert!(
            piece > 0 && at > start,
            "a split must fall inside the range"
        );
        self.weights.insert(start, size - piece);
        self.weights.insert(at, piece);
        self.middles.remove(&start);
        let owners = self.ranges[&start].clone();
        for owner in owners.iter().filter(|o| holds(o)) {
            let node = self.members.get_key_value(&owner.node).unwrap().0.as_str();
            self.held.get_mut(node).unwrap().insert(at);
        }
        self.ranges.insert(at, owners);
        at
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
