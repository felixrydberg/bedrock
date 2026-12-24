use super::*;
use bedrock_lib::datasets::capabilities::VOLUME;
use bedrock_lib::membership::{Generations, key};
use bedrock_lib::placement::State;
use std::sync::Mutex;

const GRACE: Duration = Duration::from_secs(15);
const REPLICAS: usize = 3;
const MAX_MOVING: usize = 16;

fn relays() -> Vec<String> {
    ["a", "b", "c"].map(String::from).to_vec()
}

fn entry(node_id: &str, status: pb::member::Status) -> pb::Member {
    pb::Member {
        node_id: node_id.into(),
        service: "kv".into(),
        cell: "eu-1a".into(),
        status: status as i32,
        address: format!("{node_id}:7000"),
        ..Default::default()
    }
}

fn members(entries: &[pb::Member]) -> Members {
    entries.iter().map(|m| (key(m), m.clone())).collect()
}

fn ready(node_id: &str) -> pb::Member {
    entry(node_id, pb::member::Status::Ready)
}

#[test]
fn unreadable_service_is_excluded_and_its_absence_clock_restarts() {
    let old = bedrock_lib::monotonic_now();
    let now = old + GRACE + GRACE;
    let mut bad = ready("bad");
    bad.service = "quicksilver".into();
    let mut healthy = ready("new");
    healthy.service = "cdn".into();
    let mut missing = ready("missing");
    missing.service = "cdn".into();
    let mut local = members(&[bad.clone(), healthy.clone()]);
    let mut remote = BTreeMap::from([("b".into(), Some(members(&[bad.clone()])))]);
    let mut absent = BTreeMap::from([(key(&bad), old), (key(&missing), old)]);
    retain_readable(
        &BTreeSet::from(["cdn"]),
        &mut local,
        &mut remote,
        &mut absent,
    );
    assert!(!local.contains_key(&key(&bad)));
    assert!(remote["b"].as_ref().unwrap().is_empty());
    assert!(!absent.contains_key(&key(&bad)));
    assert_eq!(absent[&key(&missing)], old);

    let relays = relays();
    let seen = Observed {
        me: "a",
        relays: &relays,
        cell: "eu-1a",
        local: &local,
        remote: &remote,
    };
    assert_eq!(
        plan(&seen, &members(&[missing.clone()]), &mut absent, now, GRACE),
        Some(vec![
            Change::Set(healthy.clone()),
            Change::Delete(key(&missing))
        ])
    );

    let recovered = members(&[bad.clone(), healthy]);
    assert_eq!(
        plan(&seen, &recovered, &mut absent, now, GRACE),
        Some(Vec::new())
    );
    assert_eq!(absent[&key(&bad)], now);
}

#[test]
fn snapshot_revision_requires_validated_progress_or_a_fresh_empty_stream() {
    assert_eq!(validated_revision(None, Some(0), true), Some(0));
    assert_eq!(validated_revision(None, Some(0), false), None);
    assert_eq!(validated_revision(None, None, true), None);
    assert_eq!(validated_revision(Some(2), Some(1), false), None);
    assert_eq!(validated_revision(Some(1), Some(2), false), Some(1));
}

#[test]
fn pushed_ranges_keep_the_revision_of_their_captured_directory() {
    let owner = Owner {
        node: "qs-1".into(),
        state: State::Ready,
    };
    let old = DirectoryAt {
        revision: 7,
        directories: Directories::from([(
            "quicksilver".into(),
            Directory::from([(0, vec![owner])]),
        )]),
        generations: Generations::new(),
    };
    let newer = DirectoryAt {
        revision: 8,
        directories: Directories::new(),
        generations: Generations::new(),
    };
    assert_eq!(
        old.ranges("quicksilver", "qs-1"),
        pb::Ranges {
            dataset: "quicksilver".into(),
            revision: 7,
            spans: vec![pb::Span { start: 0, end: 0 }],
            generations: Vec::new(),
        }
    );
    assert_eq!(newer.ranges("quicksilver", "qs-1").revision, 8);
    assert!(newer.ranges("quicksilver", "qs-1").spans.is_empty());
}

/// Relay `me`'s plan, given its own members and its siblings' lists (`None`: unreachable).
fn run(
    me: &str,
    local: &[pb::Member],
    remote: &[(&str, Option<&[pb::Member]>)],
    actual: &[pb::Member],
    absent: &mut BTreeMap<MemberKey, Instant>,
    now: Instant,
) -> Option<Vec<Change>> {
    let relays = relays();
    let remote = remote
        .iter()
        .map(|(relay, list)| (relay.to_string(), list.map(members)))
        .collect();
    let seen = Observed {
        me,
        relays: &relays,
        cell: "eu-1a",
        local: &members(local),
        remote: &remote,
    };
    plan(&seen, &members(actual), absent, now, GRACE)
}

#[tokio::test]
async fn planning_requires_a_majority_and_the_caller_supplies_raft_leadership() {
    let now = bedrock_lib::monotonic_now();
    let mut absent = BTreeMap::new();
    let node = [ready("kv-1")];
    // Alone of three: frozen.
    assert_eq!(
        run(
            "a",
            &node,
            &[("b", None), ("c", None)],
            &[],
            &mut absent,
            now
        ),
        None
    );
    // Raft chooses the publisher; a lower sibling address does not suppress the leader's plan.
    assert_eq!(
        run(
            "b",
            &node,
            &[("a", Some(&[])), ("c", None)],
            &[],
            &mut absent,
            now
        ),
        Some(vec![Change::Set(ready("kv-1"))])
    );
    // A majority can plan while a lower relay is unreachable.
    assert_eq!(
        run(
            "b",
            &node,
            &[("a", None), ("c", Some(&[]))],
            &[],
            &mut absent,
            now
        ),
        Some(vec![Change::Set(ready("kv-1"))])
    );
}

#[tokio::test]
async fn failover_between_relays_changes_nothing() {
    let now = bedrock_lib::monotonic_now();
    let mut absent = BTreeMap::new();
    let published = [ready("kv-1")];
    // The node moved from relay `a` to sibling `c`; the entry is identical, so nothing is written.
    assert_eq!(
        run(
            "a",
            &[],
            &[("b", Some(&[])), ("c", Some(&published))],
            &published,
            &mut absent,
            now
        ),
        Some(Vec::new())
    );
    assert!(absent.is_empty());
}

#[tokio::test]
async fn an_absent_member_is_removed_after_the_grace_period() {
    let start = bedrock_lib::monotonic_now();
    let mut absent = BTreeMap::new();
    let published = [ready("kv-1")];
    let siblings: &[(&str, Option<&[pb::Member]>)] = &[("b", Some(&[])), ("c", None)];
    assert_eq!(
        run("a", &[], siblings, &published, &mut absent, start),
        Some(Vec::new())
    );
    let almost = start + GRACE - Duration::from_millis(1);
    assert_eq!(
        run("a", &[], siblings, &published, &mut absent, almost),
        Some(Vec::new())
    );
    // Seen again: the clock restarts.
    assert_eq!(
        run("a", &published, siblings, &published, &mut absent, almost),
        Some(Vec::new())
    );
    assert!(absent.is_empty());
    assert_eq!(
        run("a", &[], siblings, &published, &mut absent, almost),
        Some(Vec::new())
    );
    let expired = almost + GRACE;
    assert_eq!(
        run("a", &[], siblings, &published, &mut absent, expired),
        Some(vec![Change::Delete(key(&ready("kv-1")))])
    );
}

#[tokio::test]
async fn follower_observations_restart_grace_before_leadership_returns() {
    let start = bedrock_lib::monotonic_now();
    let mut absent = BTreeMap::new();
    let published = members(&[ready("kv-1")]);
    let empty = Members::new();
    let relays = relays();
    let remote = BTreeMap::from([("b".into(), Some(Members::new())), ("c".into(), None)]);
    let mut observe = |leader, local: &Members, now| {
        publication_plan(
            &Observed {
                me: "a",
                relays: &relays,
                cell: "eu-1a",
                local,
                remote: &remote,
            },
            &published,
            &mut absent,
            now,
            GRACE,
            leader,
        )
    };
    assert_eq!(observe(true, &empty, start), Some(Vec::new()));
    // A follower may observe an expired absence, but cannot publish the deletion.
    assert_eq!(observe(false, &empty, start + GRACE), None);
    let reconnect = start + GRACE + Duration::from_secs(1);
    assert_eq!(observe(false, &published, reconnect), None);
    let disconnect = reconnect + Duration::from_secs(1);
    assert_eq!(observe(false, &empty, disconnect), None);
    // On re-election, only the latest continuous absence counts toward grace.
    assert_eq!(
        observe(true, &empty, disconnect + GRACE - Duration::from_millis(1)),
        Some(Vec::new())
    );
    assert_eq!(
        observe(true, &empty, disconnect + GRACE),
        Some(vec![Change::Delete(key(&ready("kv-1")))])
    );
}

#[tokio::test]
async fn clocks_run_without_quorum_and_a_drained_member_leaves_at_once() {
    let start = bedrock_lib::monotonic_now();
    let mut absent = BTreeMap::new();
    let published = [ready("kv-1"), entry("kv-2", pb::member::Status::Draining)];
    let left = [entry("kv-2", pb::member::Status::Left)];
    // Frozen, yet the absence of kv-1 is timed.
    assert_eq!(
        run(
            "a",
            &left,
            &[("b", None), ("c", None)],
            &published,
            &mut absent,
            start
        ),
        None
    );
    assert_eq!(absent.len(), 2);
    assert_eq!(
        run(
            "a",
            &left,
            &[("b", Some(&[])), ("c", None)],
            &published,
            &mut absent,
            start + GRACE
        ),
        Some(vec![
            Change::Delete(key(&ready("kv-1"))),
            Change::Delete(key(&left[0])),
        ])
    );
}

#[tokio::test]
async fn status_changes_publish_and_foreign_entries_are_ignored() {
    let now = bedrock_lib::monotonic_now();
    let mut absent = BTreeMap::new();
    let draining = entry("kv-1", pb::member::Status::Draining);
    let foreign = pb::Member {
        cell: "eu-1b".into(),
        ..ready("kv-9")
    };
    assert_eq!(
        run(
            "a",
            &[draining.clone(), foreign],
            &[("b", Some(&[])), ("c", Some(&[]))],
            &[ready("kv-1")],
            &mut absent,
            now
        ),
        Some(vec![Change::Set(draining)])
    );
}

/// Every owner in `directories` as its relay would report it once its handoff completed.
fn all_ready(service: &str, directories: &Directories) -> siblings::Ready {
    let mut ready = siblings::Ready::new();
    for (dataset, directory) in directories {
        for (start, owners) in directory {
            for owner in owners {
                ready
                    .entry(((service.into(), owner.node.clone()), dataset.clone()))
                    .or_default()
                    .push((*start, 0, 0));
            }
        }
    }
    ready
}

/// The publisher's directory passes for `service` until nothing changes, with every relay reporting its members
/// ready; returns the number of passes.
fn settle(service: &str, actual: &Members, directories: &mut Directories) -> usize {
    for pass in 0..100 {
        let ready = all_ready(service, directories);
        let changes = place(
            service,
            actual,
            directories,
            &Generations::new(),
            0,
            &ready,
            &[],
            REPLICAS,
            MAX_MOVING,
        );
        if changes.is_empty() {
            return pass;
        }
        for change in changes {
            match change {
                Change::Range {
                    dataset,
                    start,
                    owners,
                    ..
                } => {
                    let directory = directories.entry(dataset).or_default();
                    // Each write is applied on its own, so it must be a legal step from the one before. A leaving
                    // owner never becomes ready again (handoff.tla `Write`, soak seed 1 of #77 / B-58).
                    let before = bedrock_lib::placement::owners(directory, start);
                    for owner in owners.iter().filter(|o| o.state == State::Ready) {
                        assert!(
                            !before
                                .iter()
                                .any(|b| b.node == owner.node && b.state == State::Leaving),
                            "{} leaving at {start:x} becomes ready: {before:?} -> {owners:?} in {directory:x?}",
                            owner.node
                        );
                    }
                    directory.insert(start, owners);
                    assert!(
                        directory.contains_key(&0),
                        "no range starts at 0: {directory:x?}"
                    );
                }
                Change::Merge { dataset, start, .. } => {
                    directories.entry(dataset).or_default().remove(&start);
                }
                change => panic!("placement wrote {change:?}"),
            }
        }
    }
    panic!("placement did not settle");
}

#[test]
fn placement_completes_handoffs_then_assigns_only_its_own_service() {
    let node = |id: &str, service: &str, domain: &str| pb::Member {
        service: service.into(),
        roles: vec!["l2".into()],
        failure_domain: domain.into(),
        datasets: vec![service.into()],
        ..ready(id)
    };
    let actual = members(&[
        node("cdn-1", "cdn", "a"),
        node("cdn-2", "cdn", "b"),
        node("cdn-3", "cdn", "c"),
        node("cdn-4", "cdn", "a"),
        // Carries no dataset, so it owns nothing.
        pb::Member {
            datasets: Vec::new(),
            ..node("cdn-0", "cdn", "d")
        },
        node("qs-1", "quicksilver", "d"),
    ]);
    let mut directories = Directories::new();
    let first = place(
        "cdn",
        &actual,
        &directories,
        &Generations::new(),
        0,
        &siblings::Ready::new(),
        &[],
        REPLICAS,
        MAX_MOVING,
    );
    let Some(Change::Range {
        dataset, owners, ..
    }) = first.first()
    else {
        panic!("nothing assigned: {first:?}");
    };
    assert_eq!(dataset, "cdn");
    assert!(owners.iter().all(|o| o.state == State::Populating));
    assert!(settle("cdn", &actual, &mut directories) >= 2);
    assert_eq!(directories.len(), 1);
    for owners in directories["cdn"].values() {
        assert_eq!(owners.len(), REPLICAS);
        assert!(owners.iter().all(|o| o.state == State::Ready));
        assert!(
            owners
                .iter()
                .all(|o| o.node.starts_with("cdn-") && o.node != "cdn-0")
        );
    }
    // A member announcing unhealthy storage gets nothing new but keeps what it holds.
    let mut sick = actual.clone();
    sick.get_mut(&("cdn".to_string(), "cdn-4".to_string()))
        .unwrap()
        .unhealthy = vec!["cdn".into()];
    let mut joined = sick.clone();
    joined.insert(
        ("cdn".to_string(), "cdn-5".to_string()),
        node("cdn-5", "cdn", "b"),
    );
    let mut after = directories.clone();
    settle("cdn", &joined, &mut after);
    // Ranges may split, but every hash cdn-4 held stays with it and it gains none.
    for (start, owners) in &after["cdn"] {
        let before = bedrock_lib::placement::owners(&directories["cdn"], *start);
        let held = |owners: &[Owner]| owners.iter().any(|o| o.node == "cdn-4");
        assert_eq!(held(owners), held(before), "range {start:x}");
    }

    // A removed member's ranges are reassigned, still within the service.
    let mut removed = actual.clone();
    removed.remove(&("cdn".to_string(), "cdn-2".to_string()));
    settle("cdn", &removed, &mut directories);
    for owners in directories["cdn"].values() {
        assert_eq!(owners.len(), REPLICAS);
        assert!(
            owners
                .iter()
                .all(|o| o.node != "cdn-2" && o.state == State::Ready)
        );
    }
}

#[test]
fn a_growing_cell_writes_each_plan_from_its_last_start() {
    let node = |id: &str| pb::Member {
        service: "cdn".into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec!["cdn".into()],
        ..ready(id)
    };
    let mut actual = members(&[node("cdn-1"), node("cdn-2"), node("cdn-3")]);
    let mut directories = Directories::new();
    settle("cdn", &actual, &mut directories);
    // `settle` checks each write against the one before it.
    for n in 4..10 {
        let id = format!("cdn-{n}");
        actual.insert(("cdn".to_string(), id.clone()), node(&id));
        settle("cdn", &actual, &mut directories);
    }
}

#[test]
fn quicksilver_placement_ignores_auth_dataset_membership() {
    let node = |id: &str, datasets: &[&str], unhealthy: &[&str]| pb::Member {
        service: "quicksilver".into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: datasets.iter().map(|d| (*d).into()).collect(),
        unhealthy: unhealthy.iter().map(|d| (*d).into()).collect(),
        ..ready(id)
    };
    let actual = members(&[
        node("both-sick-auth", &["auth", "quicksilver"], &["auth"]),
        node("auth-only", &["auth"], &[]),
        node("qs-only", &["quicksilver"], &[]),
        node("both", &["auth", "quicksilver"], &[]),
        pb::Member {
            service: "cdn".into(),
            ..node("foreign", &["auth", "quicksilver"], &[])
        },
    ]);
    let changes = place(
        "quicksilver",
        &actual,
        &Directories::new(),
        &Generations::new(),
        0,
        &siblings::Ready::new(),
        &[],
        REPLICAS,
        MAX_MOVING,
    );
    let assigned = |dataset: &str| -> BTreeSet<String> {
        changes
            .iter()
            .filter_map(|change| match change {
                Change::Range {
                    dataset: d, owners, ..
                } if d == dataset => Some(owners),
                _ => None,
            })
            .flatten()
            .map(|owner| {
                assert_eq!(owner.state, State::Populating);
                owner.node.clone()
            })
            .collect()
    };
    assert_eq!(
        assigned("quicksilver"),
        ["both-sick-auth", "qs-only", "both"]
            .map(String::from)
            .into_iter()
            .collect()
    );
    assert!(assigned("auth").is_empty());
    assert!(
        place(
            "kv",
            &actual,
            &Directories::new(),
            &Generations::new(),
            0,
            &siblings::Ready::new(),
            &[],
            REPLICAS,
            MAX_MOVING
        )
        .is_empty()
    );
}

#[test]
fn handoff_readiness_is_scoped_to_the_service_dataset_and_range() {
    let owner = |node: &str, state| Owner {
        node: node.into(),
        state,
    };
    let node = |id: &str, status: pb::member::Status| pb::Member {
        service: "quicksilver".into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec!["quicksilver".into()],
        status: status as i32,
        ..ready(id)
    };
    let actual = members(&[
        node("old", pb::member::Status::Draining),
        node("a", pb::member::Status::Ready),
        node("b", pb::member::Status::Ready),
        node("c", pb::member::Status::Ready),
    ]);
    let initial = vec![
        owner("old", State::Leaving),
        owner("a", State::Populating),
        owner("b", State::Populating),
        owner("c", State::Populating),
    ];
    let directories = Directories::from([(
        "quicksilver".into(),
        Directory::from([(0, initial.clone())]),
    )]);
    let ready = siblings::Ready::from([
        (
            (("quicksilver".into(), "a".into()), "quicksilver".into()),
            vec![(0, 0, 0)],
        ),
        (
            (("cdn".into(), "b".into()), "quicksilver".into()),
            vec![(0, 0, 0)],
        ),
        (
            (("quicksilver".into(), "c".into()), "quicksilver".into()),
            vec![(1, 0, 0)],
        ),
    ]);
    assert_eq!(
        place(
            "quicksilver",
            &actual,
            &directories,
            &Generations::new(),
            0,
            &ready,
            &[],
            REPLICAS,
            MAX_MOVING
        ),
        vec![Change::Range {
            service: "quicksilver".into(),
            dataset: "quicksilver".into(),
            start: 0,
            owners: vec![
                owner("old", State::Leaving),
                owner("a", State::Ready),
                owner("b", State::Populating),
                owner("c", State::Populating),
            ],
            generations: BTreeMap::new(),
        }]
    );
}

/// Found reviewing #25 / B-23, and shown by `handoff.tla`: a ready owner reporting the dataset unhealthy may hold damage, so
/// it must not be what lets the last healthy copy go.
#[test]
fn a_leaving_owner_stays_while_the_only_ready_owner_is_unhealthy() {
    let node = |id: &str, unhealthy: &[&str]| pb::Member {
        service: "cdn".into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec!["cdn".into()],
        unhealthy: unhealthy.iter().map(|d| (*d).into()).collect(),
        ..ready(id)
    };
    let owners = vec![
        Owner {
            node: "good".into(),
            state: State::Leaving,
        },
        Owner {
            node: "sick".into(),
            state: State::Ready,
        },
    ];
    let directories = Directories::from([("cdn".into(), Directory::from([(0, owners)]))]);
    let actual = members(&[node("good", &[]), node("sick", &["cdn"])]);
    let leaves = |changes: Vec<Change>| {
        changes.iter().any(|change| {
            matches!(change, Change::Range { owners, .. }
                if !owners.iter().any(|owner| owner.node == "good"))
        })
    };
    let changes = place(
        "cdn",
        &actual,
        &directories,
        &Generations::new(),
        0,
        &siblings::Ready::new(),
        &[],
        REPLICAS,
        MAX_MOVING,
    );
    assert!(!leaves(changes), "the only healthy copy was let go");

    let actual = members(&[node("good", &[]), node("sick", &[])]);
    let changes = place(
        "cdn",
        &actual,
        &directories,
        &Generations::new(),
        0,
        &siblings::Ready::new(),
        &[],
        REPLICAS,
        MAX_MOVING,
    );
    assert!(leaves(changes), "a healthy ready owner lets it go");
}

/// Found by the simulation (#25 / B-23): a write that never reached the API left its base valid, so the plan's later writes
/// landed without it. With the range at 0 missing, part of the hash space had no owner.
#[tokio::test]
async fn a_failed_write_abandons_the_rest_of_its_services_plan() {
    let range = |service: &str, start| Change::Range {
        service: service.into(),
        dataset: service.into(),
        start,
        owners: Vec::new(),
        generations: BTreeMap::new(),
    };
    let plan = vec![
        range("a", 0),
        range("b", 0),
        range("a", 1),
        range("b", 1),
        range("a", 2),
    ];
    let based = BTreeMap::from([("a".to_string(), 5), ("b".to_string(), 7)]);
    let attempts = Mutex::new(Vec::new());
    let written = commit(plan, based, |change, base| {
        let Change::Range { service, start, .. } = change else {
            unreachable!()
        };
        let landed = !(service == "a" && start == 1);
        attempts.lock().unwrap().push((service, start, base));
        async move { landed.then_some(base + 1) }
    })
    .await;
    assert_eq!(
        *attempts.lock().unwrap(),
        [
            ("a".to_string(), 0, 5),
            ("b".to_string(), 0, 7),
            ("a".to_string(), 1, 6),
            ("b".to_string(), 1, 8),
        ]
    );
    assert_eq!(
        written,
        BTreeMap::from([("a".to_string(), 6), ("b".to_string(), 9)])
    );
}

#[test]
fn a_cells_first_volume_owners_start_ready_and_later_ones_populate() {
    let node = |id: &str| pb::Member {
        service: VOLUME.into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec![VOLUME.into()],
        ..ready(id)
    };
    let states = |changes: &[Change]| -> Vec<State> {
        changes
            .iter()
            .filter_map(|change| match change {
                Change::Range { owners, .. } => Some(owners),
                _ => None,
            })
            .flatten()
            .map(|owner| owner.state)
            .collect()
    };
    // Reconciliation before any node joins must not publish an ownerless range and consume fresh bootstrap.
    assert!(
        place(
            VOLUME,
            &Members::new(),
            &Directories::new(),
            &Generations::new(),
            0,
            &siblings::Ready::new(),
            &[],
            1,
            MAX_MOVING,
        )
        .is_empty()
    );
    let actual = members(&[node("v1")]);
    let first = place(
        VOLUME,
        &actual,
        &Directories::new(),
        &Generations::new(),
        0,
        &siblings::Ready::new(),
        &[],
        1,
        MAX_MOVING,
    );
    // No data exists anywhere yet, so there is nothing to copy (#114 / S-06).
    assert_eq!(states(&first), [State::Ready]);
    // VOPR seed 426: the first owners wait for `replicas` members. Owners added later would copy from one slot, and
    // their range would stay repaired (#77 / B-58).
    let bootstrap = |actual: &Members| {
        place(
            VOLUME,
            actual,
            &Directories::new(),
            &Generations::new(),
            0,
            &siblings::Ready::new(),
            &[],
            3,
            MAX_MOVING,
        )
    };
    assert!(bootstrap(&members(&[node("v1"), node("v2")])).is_empty());
    assert_eq!(
        states(&bootstrap(&members(&[node("v1"), node("v2"), node("v3")]))),
        [State::Ready; 3]
    );
    // The handoff limit does not cut a first plan short: one that splits gives every piece `replicas` owners.
    let four = members(&[node("v1"), node("v2"), node("v3"), node("v4")]);
    let split = place(
        VOLUME,
        &four,
        &Directories::new(),
        &Generations::new(),
        0,
        &siblings::Ready::new(),
        &[],
        3,
        1,
    );
    let ranges: Vec<_> = split
        .iter()
        .filter_map(|change| match change {
            Change::Range { owners, .. } => Some(owners.len()),
            _ => None,
        })
        .collect();
    assert!(ranges.len() > 1, "{split:?}");
    assert!(ranges.iter().all(|owners| *owners == 3), "{split:?}");
    // Once the directory has an entry, a new owner copies and reports before it is ready.
    let directory = Directory::from([(0, Vec::new())]);
    let later = place(
        VOLUME,
        &actual,
        &Directories::from([(VOLUME.to_owned(), directory)]),
        &Generations::new(),
        0,
        &siblings::Ready::new(),
        &[],
        1,
        MAX_MOVING,
    );
    assert_eq!(states(&later), [State::Populating]);
}

#[test]
fn a_volume_owner_is_ready_only_for_its_current_assignment() {
    let node = |id: &str| pb::Member {
        service: VOLUME.into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec![VOLUME.into()],
        ..ready(id)
    };
    let actual = members(&[node("v1"), node("v2")]);
    let populating = Directory::from([(
        0,
        vec![
            Owner {
                node: "v1".into(),
                state: State::Leaving,
            },
            Owner {
                node: "v2".into(),
                state: State::Populating,
            },
        ],
    )]);
    let directories = Directories::from([(VOLUME.to_owned(), populating)]);
    let generations = Generations::from([(
        VOLUME.to_owned(),
        BTreeMap::from([(
            0,
            BTreeMap::from([("v1".to_owned(), 2), ("v2".to_owned(), 5)]),
        )]),
    )]);
    let reported = |generation| {
        siblings::Ready::from([(
            ((VOLUME.into(), "v2".into()), VOLUME.into()),
            vec![(0, 0, generation)],
        )])
    };
    let plan = |ready| {
        place(
            VOLUME,
            &actual,
            &directories,
            &generations,
            9,
            &ready,
            &[],
            1,
            MAX_MOVING,
        )
    };
    // A copy made for an earlier assignment of the range does not count.
    assert!(plan(reported(4)).is_empty());
    let Some(Change::Range {
        owners,
        generations,
        ..
    }) = plan(reported(5)).into_iter().next()
    else {
        panic!("v2 becomes ready");
    };
    assert_eq!(
        owners,
        [Owner {
            node: "v2".into(),
            state: State::Ready
        }]
    );
    assert_eq!(generations, BTreeMap::from([("v2".to_owned(), 5)]), "kept");
    // An owner new to a range gets a generation above the revision the plan read.
    let first = place(
        VOLUME,
        &actual,
        &Directories::new(),
        &Generations::new(),
        9,
        &siblings::Ready::new(),
        &[],
        1,
        MAX_MOVING,
    );
    let Some(Change::Range {
        generations,
        owners,
        ..
    }) = first.into_iter().next()
    else {
        panic!("the first owners are placed");
    };
    let expected: BTreeMap<String, u64> = owners.iter().map(|o| (o.node.clone(), 10)).collect();
    assert_eq!(generations, expected);
}

#[test]
fn volume_ranges_merge_only_when_their_owners_generations_agree() {
    let node = |id: &str| pb::Member {
        service: VOLUME.into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec![VOLUME.into()],
        ..ready(id)
    };
    let actual = members(&[node("v1")]);
    let owners = vec![Owner {
        node: "v1".into(),
        state: State::Ready,
    }];
    let directories = Directories::from([(
        VOLUME.to_owned(),
        Directory::from([(0, owners.clone()), (1 << 63, owners)]),
    )]);
    let merges = |later: u64| {
        let generations = Generations::from([(
            VOLUME.to_owned(),
            BTreeMap::from([
                (0, BTreeMap::from([("v1".to_owned(), 3)])),
                (1 << 63, BTreeMap::from([("v1".to_owned(), later)])),
            ]),
        )]);
        place(
            VOLUME,
            &actual,
            &directories,
            &generations,
            9,
            &siblings::Ready::new(),
            &[],
            1,
            MAX_MOVING,
        )
        .into_iter()
        .filter(|c| matches!(c, Change::Merge { .. }))
        .count()
    };
    assert_eq!(merges(3), 1);
    assert_eq!(merges(5), 0, "v1 would forget its copy of the later range");
}

// VOPR seeds 302 and 204: volume members left the relay's view together, and placement replaced owners of a range
// together or while another healed; copies repaired from one voter, and new actors there never reached a quorum
// (#77 / B-58).
#[test]
fn lost_volume_owners_are_replaced_one_at_a_time() {
    let node = |id: &str| pb::Member {
        service: VOLUME.into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec![VOLUME.into()],
        ..ready(id)
    };
    let ready_owner = |id: &str| Owner {
        node: id.into(),
        state: State::Ready,
    };
    let directories = Directories::from([(
        VOLUME.to_owned(),
        Directory::from([(
            0,
            vec![ready_owner("v1"), ready_owner("v2"), ready_owner("v3")],
        )]),
    )]);
    // The owners after this pass; none when it changes nothing.
    let owners = |actual: &Members| -> Vec<String> {
        let changes = place(
            VOLUME,
            actual,
            &directories,
            &Generations::new(),
            9,
            &siblings::Ready::new(),
            &[],
            3,
            MAX_MOVING,
        );
        let Some(Change::Range { owners, .. }) = changes.into_iter().next() else {
            return Vec::new();
        };
        owners.into_iter().map(|o| o.node).collect()
    };
    let reporting = |id: &str, healing: bool| pb::Member {
        sizes: vec![pb::RangeSize {
            span: Some(pb::Span { start: 0, end: 0 }),
            healing,
            ..Default::default()
        }],
        ..node(id)
    };
    // v3 is gone and v1 and v2 are whole voters: v3 is replaced.
    let placed = owners(&members(&[
        reporting("v1", false),
        reporting("v2", false),
        node("v4"),
    ]));
    assert_eq!(placed.len(), 3);
    assert!(!placed.contains(&"v3".to_owned()));
    // Two of the range's owners are gone, or one while another heals or has not reported: the lost stay listed.
    let kept = |placed: Vec<String>, lost: &[&str]| {
        placed.is_empty() || lost.iter().all(|n| placed.contains(&(*n).to_owned()))
    };
    let two_lost = owners(&members(&[reporting("v1", false), node("v4"), node("v5")]));
    assert!(kept(two_lost, &["v2", "v3"]));
    let healing = owners(&members(&[
        reporting("v1", false),
        reporting("v2", true),
        node("v4"),
    ]));
    assert!(kept(healing, &["v3"]));
    let unreported = owners(&members(&[reporting("v1", false), node("v2"), node("v4")]));
    assert!(kept(unreported, &["v3"]));
    // A report covering only part of the range, or a quarantined copy, is no whole voter.
    let partial = owners(&members(&[
        reporting("v1", false),
        pb::Member {
            sizes: vec![pb::RangeSize {
                span: Some(pb::Span {
                    start: 0,
                    end: 1 << 63,
                }),
                ..Default::default()
            }],
            ..node("v2")
        },
        node("v4"),
    ]));
    assert!(kept(partial, &["v3"]));
    let quarantined = owners(&members(&[
        reporting("v1", false),
        pb::Member {
            unhealthy: vec![VOLUME.into()],
            ..reporting("v2", false)
        },
        node("v4"),
    ]));
    assert!(kept(quarantined, &["v3"]));
}

/// #282: an owner lost while it hands its range over is released to the node that was to get it, and a range that must
/// wait holds up no other. Before, any copy in the cell kept every lost owner listed, that one included.
#[test]
fn a_lost_owner_waits_only_for_the_other_owners_of_its_own_ranges() {
    const HALF: u64 = 1 << 63;
    let owner = |id: &str, state| Owner {
        node: id.into(),
        state,
    };
    let moving = vec![
        owner("v1", State::Ready),
        owner("v2", State::Ready),
        owner("v3", State::Leaving),
        owner("v4", State::Populating),
    ];
    let still = ["v5", "v6", "v7"]
        .map(|id| owner(id, State::Ready))
        .to_vec();
    let directories = Directories::from([(
        VOLUME.to_owned(),
        Directory::from([(0, moving), (HALF, still)]),
    )]);
    let node = |id: &str, start: u64, end: u64, healing: bool| pb::Member {
        service: VOLUME.into(),
        roles: vec!["l2".into()],
        failure_domain: id.into(),
        datasets: vec![VOLUME.into()],
        sizes: vec![pb::RangeSize {
            span: Some(pb::Span { start, end }),
            healing,
            ..Default::default()
        }],
        ..ready(id)
    };
    // The nodes of the entry at `start` after one pass, with `lost` gone and `v2` healing or not.
    let after = |start: u64, lost: &[&str], healing: bool| -> BTreeSet<String> {
        let present: Vec<_> = [
            node("v1", 0, HALF, false),
            node("v2", 0, HALF, healing),
            node("v3", 0, HALF, false),
            pb::Member {
                sizes: Vec::new(),
                ..node("v4", 0, 0, false)
            },
            node("v5", HALF, 0, false),
            node("v6", HALF, 0, false),
            node("v7", HALF, 0, false),
        ]
        .into_iter()
        .filter(|m| !lost.contains(&m.node_id.as_str()))
        .collect();
        let changes = place(
            VOLUME,
            &members(&present),
            &directories,
            &Generations::new(),
            9,
            &siblings::Ready::new(),
            &[],
            3,
            MAX_MOVING,
        );
        let written = changes.into_iter().find_map(|change| match change {
            Change::Range {
                start: at, owners, ..
            } if at == start => Some(owners),
            _ => None,
        });
        written
            .unwrap_or_else(|| directories[VOLUME][&start].clone())
            .into_iter()
            .map(|o| o.node)
            .collect()
    };
    let nodes = |ids: &[&str]| {
        ids.iter()
            .map(|id| (*id).to_owned())
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(after(0, &["v3"], false), nodes(&["v1", "v2", "v4"]));
    // With one whole voter the move waits for v3 or for the heal, and the other range's lost owner goes all the same.
    let both = ["v3", "v7"];
    assert_eq!(after(0, &both, true), nodes(&["v1", "v2", "v3", "v4"]));
    assert!(!after(HALF, &both, true).contains("v7"));
}

#[test]
fn completeness_counts_only_connected_healthy_holders_up_to_the_cells_size() {
    use bedrock_lib::placement::coverage::SPACE;
    let member = |id: &str| pb::Member {
        service: "quicksilver".into(),
        datasets: vec!["quicksilver".into()],
        roles: vec!["l2".into()],
        ..ready(id)
    };
    let mut sick = member("sick");
    sick.unhealthy = vec!["quicksilver".into()];
    let gone = pb::Member {
        status: pb::member::Status::Left as i32,
        ..member("gone")
    };
    let elsewhere = pb::Member {
        cell: "eu-1b".into(),
        ..member("elsewhere")
    };
    let dropped = pb::Member {
        datasets: Vec::new(),
        ..member("dropped")
    };
    let local = members(&[
        member("q1"),
        sick.clone(),
        gone.clone(),
        elsewhere,
        dropped.clone(),
    ]);
    // `b` is synced and lists q4, and `sick` as healthy: this relay's own observation wins. `c` is unreachable, so q5
    // behind it counts as gone.
    let remote = BTreeMap::from([
        (
            "b".to_owned(),
            Some(members(&[member("q4"), member("sick")])),
        ),
        ("c".to_owned(), None),
    ]);
    let relays = relays();
    let seen = Observed {
        me: "a",
        relays: &relays,
        cell: "eu-1a",
        local: &local,
        remote: &remote,
    };
    let owner = |node: &str, state| Owner {
        node: node.into(),
        state,
    };
    const QUARTER: u64 = 1 << 62;
    // Each range's only holder candidates are the ones under test.
    let directory = Directory::from([
        (0, vec![owner("q4", State::Leaving)]),
        (
            QUARTER,
            vec![owner("sick", State::Ready), owner("q1", State::Populating)],
        ),
        (
            2 * QUARTER,
            vec![
                owner("elsewhere", State::Ready),
                owner("dropped", State::Ready),
            ],
        ),
        (
            3 * QUARTER,
            vec![owner("gone", State::Ready), owner("q5", State::Ready)],
        ),
    ]);
    let all = members(&[
        member("q1"),
        sick,
        gone,
        member("q4"),
        member("q5"),
        dropped,
    ]);
    let coverage = completeness(
        &seen,
        &all,
        "quicksilver",
        "quicksilver",
        &directory,
        REPLICAS,
    );
    assert_eq!((coverage.complete, coverage.redundant), (SPACE / 4, 0));

    // Two `l2` members get two owners per range; an `l1`-only member gets none and is not expected to hold.
    let l1 = pb::Member {
        roles: vec!["l1".into()],
        ..member("l1-only")
    };
    let small = members(&[member("q1"), member("q4"), l1]);
    let two = Directory::from([(
        0,
        vec![owner("q1", State::Ready), owner("q4", State::Ready)],
    )]);
    let coverage = completeness(&seen, &small, "quicksilver", "quicksilver", &two, REPLICAS);
    assert!(!coverage.degraded() && coverage.complete == SPACE);
}
