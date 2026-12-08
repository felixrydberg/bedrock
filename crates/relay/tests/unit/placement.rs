use super::*;
use bedrock_lib::placement::{owners, serves};

const R: usize = 3;

fn node(id: &str, domain: &str, cpus: f64, disk_mb: u64) -> pb::Member {
    pb::Member {
        node_id: id.into(),
        service: "quicksilver".into(),
        cell: "eu-1a".into(),
        roles: vec!["l2".into()],
        cpus,
        disk_mb,
        failure_domain: domain.into(),
        status: pb::member::Status::Ready as i32,
        ..Default::default()
    }
}

/// `n` equal members in `domains` failure domains of consecutive IDs, so ID order alone never spreads owners.
fn cell(n: usize, domains: usize) -> BTreeMap<String, pb::Member> {
    (0..n)
        .map(|i| {
            let id = format!("n{i:05}");
            let member = node(&id, &format!("d{}", i * domains / n), 4.0, 1000);
            (id, member)
        })
        .collect()
}

/// Completes every handoff, as the publisher's next pass does once every new owner's relay reports it ready.
fn settle(directory: &mut Directory, members: &BTreeMap<String, pb::Member>) {
    let ready = directory
        .iter()
        .flat_map(|(start, owners)| owners.iter().map(move |o| (o.node.clone(), *start)))
        .collect();
    let done = handoff(directory, members, &ready);
    directory.extend(done);
}

/// Plans, writes and completes handoffs until nothing changes.
fn converge(
    directory: &mut Directory,
    members: &BTreeMap<String, pb::Member>,
    unhealthy: &BTreeSet<String>,
) {
    for _ in 0..50 {
        let changes = assign(directory, members, unhealthy, R, usize::MAX);
        if changes.is_empty() {
            return;
        }
        directory.extend(changes);
        settle(directory, members);
    }
    panic!("placement did not converge");
}

fn size(directory: &Directory, start: u64) -> u128 {
    let end = directory
        .range((Excluded(start), Unbounded))
        .next()
        .map_or(SPACE, |(next, _)| u128::from(*next));
    end - u128::from(start)
}

fn loads(directory: &Directory) -> BTreeMap<String, u128> {
    let mut loads = BTreeMap::new();
    for (start, owners) in directory {
        for owner in owners.iter().filter(|o| holds(o)) {
            *loads.entry(owner.node.clone()).or_default() += size(directory, *start);
        }
    }
    loads
}

fn moving(directory: &Directory) -> usize {
    directory
        .values()
        .filter(|owners| owners.iter().any(|o| o.state != State::Ready))
        .count()
}

/// Every range has `R` ready owners in distinct domains, and every member holds within 15% of its scarcest-resource
/// share.
fn assert_placed(directory: &Directory, members: &BTreeMap<String, pb::Member>) {
    assert!(directory.contains_key(&0));
    for owners in directory.values() {
        assert_eq!(owners.len(), R);
        let domains: BTreeSet<_> = owners
            .iter()
            .map(|o| &members[&o.node].failure_domain)
            .collect();
        assert_eq!(domains.len(), R, "owners share a failure domain");
    }
    let (cpus, disk): (f64, f64) = members
        .values()
        .map(|m| (m.cpus, m.disk_mb as f64))
        .fold((0.0, 0.0), |a, b| (a.0 + b.0, a.1 + b.1));
    let weight = |m: &pb::Member| (m.cpus / cpus).min(m.disk_mb as f64 / disk);
    let total: f64 = members.values().map(weight).sum();
    let loads = loads(directory);
    for (id, member) in members {
        let target = weight(member) / total * R as f64 * SPACE as f64;
        let share = loads.get(id).copied().unwrap_or(0) as f64 / target;
        assert!(
            (0.85..=1.15).contains(&share),
            "{id} holds {share:.3} of its target"
        );
    }
}

/// The range of `before` that covers `start`.
fn covering(before: &Directory, start: u64) -> &Vec<Owner> {
    before.range(..=start).next_back().unwrap().1
}

#[test]
fn bootstraps_an_empty_directory() {
    let members = cell(12, 4);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    assert_placed(&directory, &members);
}

#[test]
fn the_same_inputs_give_the_same_changes() {
    let members = cell(40, 5);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let mut joined = members.clone();
    joined.insert("new".into(), node("new", "d9", 4.0, 1000));
    let first = assign(&directory, &joined, &BTreeSet::new(), R, 8);
    assert!(!first.is_empty());
    assert_eq!(first, assign(&directory, &joined, &BTreeSet::new(), R, 8));
}

#[test]
fn a_join_moves_only_ranges_the_joiner_takes() {
    let members = cell(40, 5);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let mut joined = members.clone();
    joined.insert("new".into(), node("new", "d2", 4.0, 1000));
    let changes = assign(&directory, &joined, &BTreeSet::new(), R, usize::MAX);
    assert!(!changes.is_empty());
    for (start, owners) in &changes {
        let before = covering(&directory, *start);
        let added: Vec<_> = owners.iter().filter(|o| !before.contains(o)).collect();
        let leaving = owners.iter().filter(|o| o.state == State::Leaving).count();
        // Either a plain split, or the joiner replacing one owner.
        assert!(added.is_empty() || leaving == 1, "{owners:?}");
        assert!(
            added
                .iter()
                .all(|o| o.node == "new" || o.state == State::Leaving)
        );
    }
    directory.extend(changes);
    settle(&mut directory, &joined);
    converge(&mut directory, &joined, &BTreeSet::new());
    assert_placed(&directory, &joined);
}

#[test]
fn a_removal_moves_only_the_removed_members_ranges() {
    let members = cell(40, 5);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let mut removed = members.clone();
    removed.remove("n00007");
    let changes = assign(&directory, &removed, &BTreeSet::new(), R, usize::MAX);
    assert!(!changes.is_empty());
    for (start, owners) in &changes {
        let before = covering(&directory, *start);
        assert!(before.iter().any(|o| o.node == "n00007"));
        let kept: Vec<_> = before.iter().filter(|o| o.node != "n00007").collect();
        assert!(kept.iter().all(|o| owners.contains(o)));
        assert_eq!(owners.len(), R);
        assert!(
            owners
                .iter()
                .all(|o| kept.contains(&o) || o.state == State::Populating)
        );
    }
    directory.extend(changes);
    settle(&mut directory, &removed);
    converge(&mut directory, &removed, &BTreeSet::new());
    assert_placed(&directory, &removed);
}

#[test]
fn draining_unhealthy_and_l1_members_get_nothing_new() {
    let mut members = cell(40, 5);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    members.get_mut("n00001").unwrap().status = pb::member::Status::Draining as i32;
    members.get_mut("n00002").unwrap().roles = vec!["l1".into()];
    let unhealthy = BTreeSet::from(["n00003".to_string()]);
    members.remove("n00004");
    members.insert("new".into(), node("new", "d1", 4.0, 1000));
    for _ in 0..10 {
        let changes = assign(&directory, &members, &unhealthy, R, usize::MAX);
        for owners in changes.values() {
            for owner in owners.iter().filter(|o| o.state == State::Populating) {
                assert!(!["n00001", "n00002", "n00003"].contains(&owner.node.as_str()));
            }
        }
        directory.extend(changes);
        settle(&mut directory, &members);
    }
    // What they held hands off (#68 / B-21b).
    assert_eq!(loads(&directory).get("n00001").copied().unwrap_or(0), 0);
}

#[test]
fn shares_a_failure_domain_only_when_there_are_too_few() {
    let members = cell(6, 2);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    for owners in directory.values() {
        assert_eq!(owners.len(), R);
        let domains: BTreeSet<_> = owners
            .iter()
            .map(|o| &members[&o.node].failure_domain)
            .collect();
        assert_eq!(domains.len(), 2);
    }
}

#[test]
fn replaces_a_co_located_owner_when_another_domain_is_available() {
    let members = (0..4)
        .map(|i| {
            let id = format!("n{i:05}");
            let domain = if i < 3 { "d0" } else { "d1" };
            (id.clone(), node(&id, domain, 4.0, 1000))
        })
        .collect();
    let directory = Directory::from([(
        0,
        (0..3)
            .map(|i| Owner {
                node: format!("n{i:05}"),
                state: State::Ready,
            })
            .collect(),
    )]);

    let changes = assign(&directory, &members, &BTreeSet::new(), R, 1);
    let owners = &changes[&0];
    let held: Vec<_> = owners.iter().filter(|o| holds(o)).collect();
    let domains: BTreeSet<_> = held
        .iter()
        .map(|o| members[&o.node].failure_domain.as_str())
        .collect();
    assert_eq!(held.len(), R);
    assert_eq!(domains.len(), 2);
    assert_eq!(moving(&changes), 1);
    assert_eq!(
        owners.iter().filter(|o| o.state == State::Leaving).count(),
        1
    );
    assert_eq!(
        owners
            .iter()
            .filter(|o| o.state == State::Populating)
            .count(),
        1
    );
}

#[test]
fn scales_down_with_a_bounded_leaving_handoff() {
    let members = cell(4, 2);
    let directory = Directory::from([(
        0,
        (0..4)
            .map(|i| Owner {
                node: format!("n{i:05}"),
                state: State::Ready,
            })
            .collect(),
    )]);

    let changes = assign(&directory, &members, &BTreeSet::new(), R, 1);
    let owners = &changes[&0];
    assert_eq!(owners.iter().filter(|o| holds(o)).count(), R);
    assert_eq!(
        owners.iter().filter(|o| o.state == State::Leaving).count(),
        1
    );
    assert_eq!(moving(&changes), 1);
    let mut settled = changes;
    settle(&mut settled, &members);
    assert_eq!(settled[&0].len(), R);
}

#[test]
fn bounds_the_ranges_moving_at_once() {
    let members = cell(40, 5);
    let mut directory = Directory::new();
    for _ in 0..3 {
        directory.extend(assign(&directory, &members, &BTreeSet::new(), R, 4));
        assert!(moving(&directory) <= 4, "{}", moving(&directory));
    }
    // A removal repairs within the bound too.
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let mut removed = members.clone();
    removed.remove("n00007");
    directory.extend(assign(&directory, &removed, &BTreeSet::new(), R, 2));
    assert_eq!(moving(&directory), 2);
}

#[test]
fn balances_ten_thousand_weighted_members() {
    let members: BTreeMap<String, pb::Member> = (0..10_000)
        .map(|i| {
            let id = format!("n{i:05}");
            let cpus = [2.0, 4.0, 8.0, 16.0][i % 4];
            let disk = [500_000, 1_000_000, 2_000_000][i % 3];
            (
                id.clone(),
                node(&id, &format!("rack{}", i % 50), cpus, disk),
            )
        })
        .collect();
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    assert_placed(&directory, &members);
    // A few ranges per member, not a ring of tokens.
    assert!(
        directory.len() < 5 * members.len(),
        "{} ranges",
        directory.len()
    );
}

#[test]
fn handoff_marks_only_reported_owners_ready_and_never_leaves_a_range_without_a_holder() {
    let owner = |node: &str, state| Owner {
        node: node.into(),
        state,
    };
    let directory = Directory::from([
        (0, vec![owner("a", State::Ready)]),
        (
            10,
            vec![owner("a", State::Leaving), owner("b", State::Populating)],
        ),
        (20, vec![owner("a", State::Leaving)]),
    ]);
    let members = BTreeMap::from([
        ("a".into(), node("a", "a", 4.0, 1000)),
        ("b".into(), node("b", "b", 4.0, 1000)),
    ]);
    let ready = BTreeSet::from([("b".to_string(), 10)]);
    assert_eq!(
        handoff(&directory, &members, &ready),
        Directory::from([(10, vec![owner("b", State::Ready)])])
    );
    // Until its relay reports it ready, nothing moves and the leaving owner keeps the range.
    assert!(handoff(&directory, &members, &BTreeSet::new()).is_empty());
    assert!(
        handoff(
            &directory,
            &members,
            &BTreeSet::from([("b".to_string(), 0)])
        )
        .is_empty(),
        "readiness is per range"
    );
    // A ready owner that left the membership does not release the leaving one.
    let gone = BTreeMap::from([("a".into(), members["a"].clone())]);
    assert_eq!(
        handoff(&directory, &gone, &ready),
        Directory::from([(
            10,
            vec![owner("a", State::Leaving), owner("b", State::Ready)]
        )])
    );
}

#[test]
fn a_stale_route_is_rejected_and_the_retry_succeeds() {
    let members = cell(40, 5);
    let mut stale = Directory::new();
    converge(&mut stale, &members, &BTreeSet::new());
    let mut joined = members.clone();
    joined.insert("new".into(), node("new", "d2", 4.0, 1000));
    let mut current = stale.clone();
    converge(&mut current, &joined, &BTreeSet::new());
    let (start, _) = current
        .iter()
        .find(|(_, owners)| owners.iter().any(|o| o.node == "new"))
        .unwrap();
    let hash = *start;
    // During the handoff the leaving owner still serves.
    let moving = assign(&stale, &joined, &BTreeSet::new(), R, usize::MAX);
    let mut during_handoff = stale.clone();
    during_handoff.extend(moving.clone());
    for start in moving.keys() {
        for owner in owners(&stale, *start) {
            assert!(serves(&during_handoff, &owner.node, *start));
        }
    }
    // A populating owner may not hold the data yet.
    for (start, owners) in &moving {
        for owner in owners.iter().filter(|o| o.state == State::Populating) {
            assert!(!serves(&during_handoff, &owner.node, *start));
        }
    }
    // Routed by the old view to the owner `new` replaced, the request is rejected; the next old owner serves it.
    let old = owners(&stale, hash);
    let gone = old
        .iter()
        .position(|o| !serves(&current, &o.node, hash))
        .expect("the join moved an owner");
    let retry = old.iter().skip(gone + 1).chain(&old[..gone]);
    assert!(retry.take(1).all(|o| serves(&current, &o.node, hash)));
    assert!(!serves(&current, "nobody", hash));
    assert!(owners(&Directory::new(), hash).is_empty());
}

#[test]
fn handoff_keeps_leaving_owner_until_all_replacements_are_ready() {
    let owner = |node: &str, state| Owner {
        node: node.into(),
        state,
    };
    let members = BTreeMap::from([
        ("old".into(), node("old", "a", 4.0, 1000)),
        ("new-1".into(), node("new-1", "b", 4.0, 1000)),
        ("new-2".into(), node("new-2", "c", 4.0, 1000)),
    ]);
    let mut directory = Directory::from([(
        10,
        vec![
            owner("old", State::Leaving),
            owner("new-1", State::Populating),
            owner("new-2", State::Populating),
        ],
    )]);
    let first = handoff(
        &directory,
        &members,
        &BTreeSet::from([("new-1".into(), 10)]),
    );
    assert_eq!(
        first[&10],
        vec![
            owner("old", State::Leaving),
            owner("new-1", State::Ready),
            owner("new-2", State::Populating),
        ]
    );
    directory.extend(first);
    assert!(serves(&directory, "old", 10));
    assert!(serves(&directory, "new-1", 10));
    assert!(!serves(&directory, "new-2", 10));

    let second = handoff(
        &directory,
        &members,
        &BTreeSet::from([("new-2".into(), 10)]),
    );
    assert_eq!(
        second[&10],
        vec![owner("new-1", State::Ready), owner("new-2", State::Ready)]
    );
    directory.extend(second);
    assert!(!serves(&directory, "old", 10));
    assert!(serves(&directory, "new-2", 10));
}

/// #66 / B-61: neighbours with the same ready owners merge, whatever order they are listed in, and a chain merges into its
/// first range; a range mid-handoff, or with different owners, stays apart.
#[test]
fn neighbours_with_the_same_ready_owners_merge() {
    let owners = |nodes: &[&str], state: State| -> Vec<Owner> {
        nodes
            .iter()
            .map(|node| Owner {
                node: (*node).into(),
                state,
            })
            .collect()
    };
    let directory: Directory = BTreeMap::from([
        (0, owners(&["a", "b"], State::Ready)),
        (10, owners(&["b", "a"], State::Ready)),
        (20, owners(&["a", "b"], State::Ready)),
        (30, owners(&["a", "c"], State::Ready)),
        (40, owners(&["a", "c"], State::Populating)),
        (50, owners(&["a", "c"], State::Ready)),
        (60, Vec::new()),
        (70, Vec::new()),
    ]);
    assert_eq!(merges(&directory), [10, 20]);
    assert!(merges(&BTreeMap::new()).is_empty());
}

#[test]
fn a_drained_node_hands_its_ranges_off_within_the_rate_and_cancelling_stops_it() {
    use bedrock_lib::reconciliation::drain::{self, Drain, Scope, State as Drained};
    let members = cell(12, 4);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let held = |directory: &Directory| {
        directory
            .values()
            .flatten()
            .filter(|o| o.node == "n00001")
            .count()
    };
    assert!(held(&directory) > 0);
    let record = Drain {
        scope: Scope::Node("n00001".into()),
        datasets: Vec::new(),
        namespace: None,
        state: Drained::Draining,
        rate: 2,
    };
    for _ in 0..200 {
        let drained = drain::apply(&members, std::slice::from_ref(&record), "quicksilver");
        let changes = assign(&directory, &drained, &BTreeSet::new(), R, 2);
        directory.extend(changes);
        assert!(moving(&directory) <= 2, "moves exceeded the drain rate");
        settle(&mut directory, &members);
        if held(&directory) == 0 {
            break;
        }
    }
    assert_eq!(held(&directory), 0, "the node still holds ranges");
    for owners in directory.values() {
        assert_eq!(owners.len(), R, "a drain cost a range its redundancy");
    }
    // Cancelled: the record is gone and the node takes ranges again.
    converge(&mut directory, &members, &BTreeSet::new());
    assert!(loads(&directory)["n00001"] > 0);
}

#[test]
fn a_drain_with_no_member_to_take_the_range_keeps_the_owner() {
    let mut members = cell(3, 3);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    members.get_mut("n00001").unwrap().status = pb::member::Status::Draining as i32;
    let changes = assign(&directory, &members, &BTreeSet::new(), R, usize::MAX);
    assert!(
        changes.is_empty(),
        "the only copy of a range left: {changes:?}"
    );
}

/// Stored bytes of the volume test: the first 4 of 64 equal hash buckets hold 64 GiB each, the rest 1 GiB, each spread
/// evenly within its bucket.
fn stored_below(x: u128) -> f64 {
    let (buckets, width) = (64, SPACE / 64);
    let bytes = |i: u128| {
        if i < 4 {
            64.0 * (1u64 << 30) as f64
        } else {
            (1u64 << 30) as f64
        }
    };
    let full = x / width;
    let part = if full < buckets {
        bytes(full) * (x % width) as f64 / width as f64
    } else {
        0.0
    };
    (0..full).map(bytes).sum::<f64>() + part
}

fn stored(start: u128, end: u128) -> f64 {
    stored_below(end) - stored_below(start)
}

/// What each volume node publishes: the size and byte middle of every range it holds ready or leaving.
fn measure(directory: &Directory, members: &mut BTreeMap<String, pb::Member>) {
    for member in members.values_mut() {
        member.sizes.clear();
    }
    for (&start, owners) in directory {
        let (from, end) = (
            u128::from(start),
            u128::from(start) + size(directory, start),
        );
        let bytes = stored(from, end);
        let (mut low, mut high) = (from, end);
        while high - low > 1 {
            let mid = (low + high) / 2;
            if stored(from, mid) * 2.0 < bytes {
                low = mid
            } else {
                high = mid
            }
        }
        for owner in owners.iter().filter(|o| o.state != State::Populating) {
            members
                .get_mut(&owner.node)
                .unwrap()
                .sizes
                .push(pb::RangeSize {
                    span: Some(pb::Span {
                        start,
                        end: end as u64,
                    }),
                    bytes: bytes as u64,
                    middle: if high < end { high as u64 } else { 0 },
                    ..Default::default()
                });
        }
    }
}

/// #77 / B-58: a range an owner reports healing gives nothing to a joiner until its repaired slots vote again, as Rivet
/// Depot's next membership change waits for its learner; the other ranges still move.
#[test]
fn a_healing_range_is_no_rebalance_donor() {
    let mut members = cell(12, 4);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    members.insert("new".into(), node("new", "d2", 4.0, 1000));
    measure(&directory, &mut members);
    let free = assign(&directory, &members, &BTreeSet::new(), R, usize::MAX);
    let taken: BTreeSet<u64> = free.keys().copied().collect();
    assert!(!taken.is_empty());
    let healing = *taken.first().unwrap();
    for size in members.values_mut().flat_map(|m| m.sizes.iter_mut()) {
        size.healing = size.span.as_ref().unwrap().start == healing;
    }
    let gated = assign(&directory, &members, &BTreeSet::new(), R, usize::MAX);
    assert!(
        !gated.contains_key(&healing),
        "a healing range moved: {gated:?}"
    );
    assert!(!gated.is_empty(), "other ranges still move");
    // A holder whose reports do not cover the range yet has not shown it healed either.
    for member in members.values_mut() {
        member.sizes.retain_mut(|size| {
            size.healing = false;
            size.span.as_ref().unwrap().start != healing
        });
    }
    let unreported = assign(&directory, &members, &BTreeSet::new(), R, usize::MAX);
    assert!(!unreported.contains_key(&healing), "{unreported:?}");
}

/// Measures, plans and completes handoffs until a plan changes nothing, checking each plan: the same inputs give the
/// same plan, at most 16 ranges move, and with the measured weights unchanged no pass moves hashes back to a member
/// that just gave them up or off one that just took them.
fn passes(
    directory: &mut Directory,
    members: &mut BTreeMap<String, pb::Member>,
    measure: impl Fn(&Directory, &mut BTreeMap<String, pb::Member>),
) {
    // Each move: the hashes, the owners leaving them and the owners taking them.
    type Move = (u128, u128, BTreeSet<String>, BTreeSet<String>);
    let mut moved_before: Vec<Move> = Vec::new();
    for pass in 0.. {
        assert!(pass < 200, "placement did not converge");
        measure(directory, members);
        let changes = assign(directory, members, &BTreeSet::new(), R, 16);
        assert_eq!(changes, assign(directory, members, &BTreeSet::new(), R, 16));
        if changes.is_empty() {
            return;
        }
        directory.extend(changes.clone());
        assert!(moving(directory) <= 16);
        let nodes = |owners: &[Owner], state| {
            owners
                .iter()
                .filter(|o| o.state == state)
                .map(|o| o.node.clone())
                .collect::<BTreeSet<_>>()
        };
        let moved: Vec<Move> = changes
            .iter()
            .map(|(start, owners)| {
                let from = u128::from(*start);
                (
                    from,
                    from + size(directory, *start),
                    nodes(owners, State::Leaving),
                    nodes(owners, State::Populating),
                )
            })
            .collect();
        // Pass 0 may stop at the cap of 16 moves, so other replicas of the same hashes may still move.
        for (a, b, leaving, taking) in &moved {
            for (c, d, gave, took) in &moved_before {
                let overlap = a < d && c < b;
                assert!(
                    !overlap || (took.is_disjoint(leaving) && gave.is_disjoint(taking)),
                    "pass {pass} moved [{a:x}, {b:x}) back and forth"
                );
            }
        }
        moved_before = moved;
        settle(directory, members);
    }
}

#[test]
fn volume_members_balance_on_skewed_stored_bytes() {
    let mut members = cell(12, 4);
    for member in members.values_mut() {
        member.service = "volume".into();
    }
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let count = members.len();
    // Placed by hash span, the members holding the hot buckets hold far more than their share of bytes.
    let shares = |directory: &Directory| {
        let mut held = BTreeMap::<String, f64>::new();
        for (&start, owners) in directory {
            let from = u128::from(start);
            for owner in owners.iter().filter(|o| holds(o)) {
                *held.entry(owner.node.clone()).or_default() +=
                    stored(from, from + size(directory, start));
            }
        }
        let target = R as f64 * stored(0, SPACE) / count as f64;
        held.into_values()
            .map(|bytes| bytes / target)
            .collect::<Vec<_>>()
    };
    assert!(shares(&directory).iter().any(|s| *s > 1.15));

    passes(&mut directory, &mut members, measure);
    for share in shares(&directory) {
        assert!(
            (0.85..=1.15).contains(&share),
            "a member holds {share:.3} of its byte share"
        );
    }
}

#[test]
fn ranges_without_a_reported_size_count_by_hash_span() {
    let mut members = cell(12, 4);
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    // Every range reports bytes in proportion to its span: the same plan as with no sizes at all, which moves nothing.
    measure(&directory, &mut members);
    for member in members.values_mut() {
        for size in &mut member.sizes {
            let span = size.span.unwrap();
            let end = if span.end == 0 {
                SPACE
            } else {
                u128::from(span.end)
            };
            size.bytes = ((end - u128::from(span.start)) >> 24) as u64;
            size.middle = 0;
        }
    }
    assert!(assign(&directory, &members, &BTreeSet::new(), R, 16).is_empty());
    // Dropping half of the reports changes nothing either: unreported ranges weigh their span at the same density.
    for member in members.values_mut().step_by(2) {
        member.sizes.clear();
    }
    assert!(assign(&directory, &members, &BTreeSet::new(), R, 16).is_empty());
}

#[test]
fn a_hot_range_one_hash_wide_is_not_moved_to_overfill_another_member() {
    // One hash holds 1000 GiB; the rest of the space holds 1 GiB. Each holder reports what it holds.
    let mut members = cell(6, 6);
    let mut directory = Directory::new();
    let owners = |nodes: &[&str]| {
        nodes
            .iter()
            .map(|n| Owner {
                node: (*n).into(),
                state: State::Ready,
            })
            .collect::<Vec<_>>()
    };
    directory.insert(0, owners(&["n00000", "n00001", "n00002"]));
    directory.insert(1, owners(&["n00003", "n00004", "n00005"]));
    for (i, member) in members.values_mut().enumerate() {
        let (span, bytes) = if i < 3 {
            ((0, 1), 1000u64 << 30)
        } else {
            ((1, 0), 1 << 30)
        };
        member.service = "volume".into();
        member.sizes = vec![pb::RangeSize {
            span: Some(pb::Span {
                start: span.0,
                end: span.1,
            }),
            bytes,
            middle: 0,
            ..Default::default()
        }];
    }
    // Moving the hot hash whole would leave its taker twice over target, and the next plan would move it on.
    let changes = assign(&directory, &members, &BTreeSet::new(), R, 16);
    assert!(
        !changes.contains_key(&0),
        "the indivisible hot range moved: {changes:?}"
    );
}

/// A load: `uniform` spread evenly over the hash space, plus `hot` actors at their hashes.
struct Served {
    uniform: f64,
    hot: Vec<(u128, f64)>,
}

impl Served {
    fn within(&self, start: u128, end: u128) -> f64 {
        let hot: f64 = self
            .hot
            .iter()
            .filter(|(at, _)| start <= *at && *at < end)
            .map(|(_, load)| load)
            .sum();
        self.uniform * (end - start) as f64 / SPACE as f64 + hot
    }

    /// What each volume node publishes: the load it served in each sub-bucket of every range it holds ready or
    /// leaving, and its stored bytes, even across the space.
    fn measure(&self, directory: &Directory, members: &mut BTreeMap<String, pb::Member>) {
        for member in members.values_mut() {
            member.sizes.clear();
        }
        for (&start, owners) in directory {
            let (from, end) = (
                u128::from(start),
                u128::from(start) + size(directory, start),
            );
            let edge = |i| sub_bucket(from, end, i);
            let load: Vec<u64> = (0..LOAD_BUCKETS)
                .map(|i| self.within(edge(i), edge(i + 1)).round() as u64)
                .collect();
            for owner in owners.iter().filter(|o| o.state != State::Populating) {
                members
                    .get_mut(&owner.node)
                    .unwrap()
                    .sizes
                    .push(pb::RangeSize {
                        span: Some(pb::Span {
                            start,
                            end: end as u64,
                        }),
                        bytes: ((end - from) >> 24) as u64,
                        load: load.clone(),
                        ..Default::default()
                    });
            }
        }
    }

    /// Each member's served load over its target: the cell's load times `R`, shared evenly.
    fn shares(&self, directory: &Directory, count: usize) -> BTreeMap<String, f64> {
        let mut held = BTreeMap::<String, f64>::new();
        for (&start, owners) in directory {
            let from = u128::from(start);
            for owner in owners.iter().filter(|o| holds(o)) {
                *held.entry(owner.node.clone()).or_default() +=
                    self.within(from, from + size(directory, start));
            }
        }
        let target = self.target(count);
        held.into_iter().map(|(n, l)| (n, l / target)).collect()
    }

    fn target(&self, count: usize) -> f64 {
        R as f64 * self.within(0, SPACE) / count as f64
    }
}

fn volume_cell() -> BTreeMap<String, pb::Member> {
    let mut members = cell(12, 4);
    for member in members.values_mut() {
        member.service = "volume".into();
    }
    members
}

#[test]
fn volume_members_balance_on_skewed_load_with_even_bytes() {
    let mut members = volume_cell();
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    // Bytes are even, but eight hot actors in the first range serve half as much as the rest of the cell, each a sixth
    // of a member's share. Actors much larger than that may not pack within the band: one larger than a share is only
    // isolated (below).
    let first = size(&directory, 0);
    let served = Served {
        uniform: 64_000.0,
        hot: (1..=8).map(|i| (first * i / 9, 4_000.0)).collect(),
    };
    let shares = served.shares(&directory, members.len());
    assert!(shares.values().any(|s| *s > 1.15), "{shares:?}");
    passes(&mut directory, &mut members, |d, m| served.measure(d, m));
    for (node, share) in served.shares(&directory, members.len()) {
        assert!(
            (0.85..=1.15).contains(&share),
            "{node} serves {share:.3} of its load share"
        );
    }
}

#[test]
fn a_hot_actor_is_isolated_but_never_split_or_moved() {
    let mut members = volume_cell();
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    // One actor serves as much as the rest of the cell: three times a member's share.
    let hot = size(&directory, 0) / 3;
    let served = Served {
        uniform: 12_000.0,
        hot: vec![(hot, 12_000.0)],
    };
    let holders = |directory: &Directory| {
        let mut nodes: Vec<String> = owners(directory, hot as u64)
            .iter()
            .filter(|o| holds(o))
            .map(|o| o.node.clone())
            .collect();
        nodes.sort();
        nodes
    };
    let before = holders(&directory);
    for pass in 0.. {
        assert!(pass < 100, "placement did not converge");
        served.measure(&directory, &mut members);
        let changes = assign(&directory, &members, &BTreeSet::new(), R, 16);
        if changes.is_empty() {
            break;
        }
        directory.extend(changes);
        // Moving the hot actor would only make its taker as hot: it stays where it is.
        assert_eq!(holders(&directory), before);
        settle(&mut directory, &members);
    }
    // Its range narrowed around it, and its holders gave away nearly all else they held.
    let (&start, _) = directory.range(..=hot as u64).next_back().unwrap();
    let span = size(&directory, start);
    assert!(span < SPACE >> 12, "the hot range still spans {span:x}");
    let alone = served.within(u128::from(start), u128::from(start) + span);
    let shares = served.shares(&directory, members.len());
    for node in &before {
        let held = shares[node] * served.target(members.len());
        assert!(held < alone * 1.05, "{node} kept {held} besides {alone}");
    }
}

#[test]
fn a_range_whose_flush_lag_stays_over_the_bound_is_split_and_part_moved() {
    let mut members = volume_cell();
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let served = Served {
        uniform: 64_000.0,
        hot: Vec::new(),
    };
    served.measure(&directory, &mut members);
    assert!(assign(&directory, &members, &BTreeSet::new(), R, 16).is_empty());
    // A maintainer holding the most has load to spare within the band; one under its target would wait.
    let held = loads(&directory);
    let (&start, owners) = directory
        .iter()
        .max_by_key(|(_, owners)| held[&owners[0].node])
        .unwrap();
    let (maintainer, other) = (owners[0].node.clone(), owners[1].node.clone());
    let lag = |members: &mut BTreeMap<String, pb::Member>, node: &str, lag_ms| {
        for size in &mut members.get_mut(node).unwrap().sizes {
            if size.span.unwrap().start == start {
                size.lag_ms = lag_ms;
            }
        }
    };
    // Behind, but not for long enough; and another holder writes no database, so its lag does not count.
    lag(&mut members, &maintainer, FLUSH_LAG_MS - 1);
    lag(&mut members, &other, FLUSH_LAG_MS);
    assert!(assign(&directory, &members, &BTreeSet::new(), R, 16).is_empty());
    lag(&mut members, &maintainer, FLUSH_LAG_MS);
    // The cap on moving ranges holds.
    assert!(assign(&directory, &members, &BTreeSet::new(), R, 0).is_empty());
    let changes = assign(&directory, &members, &BTreeSet::new(), R, 16);
    let end = u128::from(start) + size(&directory, start);
    let (&at, moved) = changes
        .iter()
        .find(|(at, owners)| {
            (start..end as u64).contains(*at)
                && owners
                    .iter()
                    .any(|o| o.node == maintainer && o.state == State::Leaving)
        })
        .unwrap();
    assert_eq!(
        moved
            .iter()
            .filter(|o| o.state == State::Populating)
            .count(),
        1
    );
    // Half of an evenly loaded cell's range is more than any member has room for, so a smaller part moves: split
    // inside the range, and the member taking it ends within the band.
    let next = changes
        .range(at + 1..)
        .next()
        .map_or(end, |(next, _)| u128::from(*next));
    assert!(at > start || next < end, "split inside the range");
    directory.extend(changes.clone());
    let shares = served.shares(&directory, members.len());
    let taker = &moved
        .iter()
        .find(|o| o.state == State::Populating)
        .unwrap()
        .node;
    assert!(shares[taker] <= 1.0 + FILL + 0.01, "{}", shares[taker]);
    // The member taking the part may now give something else up, within the same cap.
    assert!(moving(&directory) <= 16);
}

#[test]
fn a_lagging_range_whose_draining_maintainer_repair_hands_off_is_not_relieved_twice() {
    let mut members = volume_cell();
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let served = Served {
        uniform: 64_000.0,
        hot: Vec::new(),
    };
    served.measure(&directory, &mut members);
    let (&start, owners) = directory.iter().nth(1).unwrap();
    let maintainer = owners[0].node.clone();
    let member = members.get_mut(&maintainer).unwrap();
    member.status = pb::member::Status::Draining as i32;
    for size in &mut member.sizes {
        if size.span.unwrap().start == start {
            size.lag_ms = FLUSH_LAG_MS;
        }
    }
    // The drain hands the maintainer's ranges off first; relieving the same range again must not mark it leaving twice
    // or add a fourth holder.
    let changes = assign(&directory, &members, &BTreeSet::new(), R, 16);
    directory.extend(changes);
    for owners in directory.values() {
        assert!(
            owners.iter().filter(|o| holds(o)).count() <= R,
            "{owners:?}"
        );
    }
}

#[test]
fn an_unhealthy_lagging_maintainer_keeps_its_range() {
    let mut members = volume_cell();
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let served = Served {
        uniform: 64_000.0,
        hot: Vec::new(),
    };
    served.measure(&directory, &mut members);
    let (&start, owners) = directory.iter().nth(1).unwrap();
    let maintainer = owners[0].node.clone();
    let end = start + size(&directory, start) as u64;
    for size in &mut members.get_mut(&maintainer).unwrap().sizes {
        if size.span.unwrap().start == start {
            size.lag_ms = FLUSH_LAG_MS;
        }
    }
    // An unhealthy member has no target, so relief cannot weigh its band: the range stays, and nothing panics.
    let unhealthy = BTreeSet::from([maintainer.clone()]);
    let changes = assign(&directory, &members, &unhealthy, R, 16);
    assert!(
        changes.range(start..end).all(|(_, owners)| owners
            .iter()
            .all(|o| o.node != maintainer || o.state == State::Ready)),
        "{changes:?}"
    );
}

#[test]
fn a_lagging_range_is_not_relieved_onto_a_member_that_narrows_its_failure_domains() {
    let mut members = volume_cell();
    let mut directory = Directory::new();
    converge(&mut directory, &members, &BTreeSet::new());
    let served = Served {
        uniform: 64_000.0,
        hot: Vec::new(),
    };
    served.measure(&directory, &mut members);
    let (&start, owners) = directory.iter().nth(1).unwrap();
    let maintainer = owners[0].node.clone();
    let domains: BTreeSet<String> = owners
        .iter()
        .map(|o| members[&o.node].failure_domain.clone())
        .collect();
    assert_eq!(domains.len(), R);
    for size in &mut members.get_mut(&maintainer).unwrap().sizes {
        if size.span.unwrap().start == start {
            size.lag_ms = FLUSH_LAG_MS;
        }
    }
    // Only members in the other owners' domains are left to take a part: any of them would narrow the range to two
    // domains, so the lag waits instead.
    let maintainer_domain = members[&maintainer].failure_domain.clone();
    let unhealthy: BTreeSet<String> = members
        .iter()
        .filter(|(id, m)| {
            **id != maintainer
                && (m.failure_domain == maintainer_domain || !domains.contains(&m.failure_domain))
        })
        .map(|(id, _)| id.clone())
        .collect();
    let changes = assign(&directory, &members, &unhealthy, R, 16);
    assert!(
        changes
            .values()
            .flatten()
            .all(|o| !(o.node == maintainer && o.state == State::Leaving)),
        "{changes:?}"
    );
}

#[test]
fn a_lagging_hot_actor_moves_only_to_a_member_with_room_for_it() {
    // docs/spec/placement.tla's NoReturn counterexample: three members, one replica, each range one hot actor, and
    // relieve takes the only move. The next plan, with the same loads, must not hand the actor back to its maintainer.
    let mut members = cell(3, 3);
    for member in members.values_mut() {
        member.service = "volume".into();
    }
    let ids: Vec<String> = members.keys().cloned().collect();
    let third = (SPACE / 3) as u64;
    let mut directory: Directory = (0..3)
        .map(|i| {
            (
                third * i as u64,
                vec![Owner {
                    node: ids[i].clone(),
                    state: State::Ready,
                }],
            )
        })
        .collect();
    let hot = |i: u128| u128::from(third) * i + u128::from(third) * 3 / 4;
    let served = Served {
        uniform: 300.0,
        // The lagging range's actor is the cell's hottest, still within the band.
        hot: (0..3)
            .map(|i| (hot(i), if i == 0 { 11_000.0 } else { 10_000.0 }))
            .collect(),
    };
    let maintainer = ids[0].clone();
    let held = |directory: &Directory| {
        let (_, owners) = directory.range(..=hot(0) as u64).next_back().unwrap();
        owners
            .iter()
            .filter(|o| holds(o))
            .any(|o| o.node == maintainer)
    };
    served.measure(&directory, &mut members);
    assert!(assign(&directory, &members, &BTreeSet::new(), 1, 1).is_empty());
    for size in &mut members.get_mut(&maintainer).unwrap().sizes {
        if size.span.unwrap().start == 0 {
            size.lag_ms = FLUSH_LAG_MS;
        }
    }
    // No member has room for the hot actor, so it stays and only a part that fits moves; before the fix it moved and the
    // next plan handed it back.
    for round in 0..10 {
        directory.extend(assign(&directory, &members, &BTreeSet::new(), 1, 1));
        settle(&mut directory, &members);
        assert!(
            held(&directory),
            "round {round}: the hot actor left {maintainer}: {directory:?}"
        );
        served.measure(&directory, &mut members);
    }
}
