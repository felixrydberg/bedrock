use std::collections::BTreeSet;

use tokio::time::sleep;

use super::*;
use crate::admin::Admin;
use crate::health::CONSECUTIVE_FAILURES;
use crate::placement::Owner;
use crate::placement::hash_of;

fn member(id: &str, domain: &str) -> pb::Member {
    pb::Member {
        node_id: id.into(),
        failure_domain: domain.into(),
        address: format!("{id}:7000"),
        status: pb::member::Status::Ready as i32,
        ..Default::default()
    }
}

fn members(ids: &[(&str, &str)]) -> BTreeMap<String, pb::Member> {
    ids.iter()
        .map(|(id, domain)| ((*id).into(), member(id, domain)))
        .collect()
}

fn owner(node: &str, state: State) -> Owner {
    Owner {
        node: node.into(),
        state,
    }
}

/// One range covering the whole hash space.
fn directory(owners: Vec<Owner>) -> Directory {
    Directory::from([(0, owners)])
}

fn ids(selected: &[&pb::Member]) -> Vec<String> {
    selected.iter().map(|m| m.node_id.clone()).collect()
}

fn open(health: &Health, node: &str) {
    health.trip(&format!("{node}:7000"));
}

const H: u64 = 42;

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn ranks_ready_before_leaving_and_never_returns_populating() {
    let health = Health::new(&Admin::new());
    let members = members(&[("a", "d1"), ("b", "d1"), ("c", "d1"), ("d", "d1")]);
    let mut dir = directory(vec![
        owner("a", State::Leaving),
        owner("b", State::Populating),
        owner("c", State::Ready),
        owner("d", State::Ready),
    ]);
    let sources = Sources::default();
    let pick = |dir: &Directory| {
        ids(&sources.select(&members, dir, &health, "", "quicksilver", "ns", H, 0))
    };
    assert_eq!(pick(&dir), ["c", "d", "a"]);

    // Revoked: the leaving owner is gone from the entry, and with it from the results.
    dir.insert(
        0,
        vec![
            owner("b", State::Ready),
            owner("c", State::Ready),
            owner("d", State::Ready),
        ],
    );
    assert_eq!(pick(&dir), ["b", "c", "d"]);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn prefers_the_callers_failure_domain_then_draining_last() {
    let health = Health::new(&Admin::new());
    let mut members = members(&[("a", "d1"), ("b", "d2"), ("c", "d2")]);
    let dir = directory(vec![
        owner("a", State::Ready),
        owner("b", State::Ready),
        owner("c", State::Ready),
    ]);
    let sources = Sources::default();
    let select = |members: &BTreeMap<String, pb::Member>, domain| {
        ids(&sources.select(members, &dir, &health, domain, "quicksilver", "ns", H, 0))
    };
    assert_eq!(select(&members, "d2"), ["b", "c", "a"]);
    // An unknown domain prefers nothing.
    assert_eq!(select(&members, ""), ["a", "b", "c"]);

    members.get_mut("b").unwrap().status = pb::member::Status::Draining as i32;
    assert_eq!(select(&members, "d2"), ["c", "a", "b"]);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn failed_holder_disappears() {
    let health = Health::new(&Admin::new());
    let mut members = members(&[("a", ""), ("b", ""), ("c", "")]);
    let dir = directory(vec![
        owner("a", State::Ready),
        owner("b", State::Ready),
        owner("c", State::Ready),
    ]);
    let sources = Sources::default();
    let select = |members: &BTreeMap<String, pb::Member>| {
        ids(&sources.select(members, &dir, &health, "", "quicksilver", "ns", H, 0))
    };

    // Its breaker opens on real traffic first.
    open(&health, "a");
    assert_eq!(select(&members), ["b", "c"]);
    // Removed from membership after the grace period, it is never returned, even before the directory moves its ranges.
    members.remove("a");
    sleep(crate::health::BASE_BACKOFF).await;
    assert_eq!(select(&members), ["b", "c"]);

    // With every breaker open, all are still tried.
    for node in ["b", "c"] {
        open(&health, node);
    }
    assert_eq!(select(&members), ["b", "c"]);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn stale_holder_is_skipped_for_newer_reads_until_recheck() {
    let health = Health::new(&Admin::new());
    let members = members(&[("a", ""), ("b", "")]);
    let dir = directory(vec![owner("a", State::Ready), owner("b", State::Ready)]);
    let sources = Sources::default();
    let select = |namespace, min| {
        ids(&sources.select(
            &members,
            &dir,
            &health,
            "",
            "quicksilver",
            namespace,
            H,
            min,
        ))
    };

    // Unknown revisions are tried: the holder checks freshness when it serves.
    assert_eq!(select("ns", 10), ["a", "b"]);
    sources.behind(&dir, "a", "quicksilver", "ns", H, 7);
    assert_eq!(select("ns", 10), ["b"]);
    // Reads it can serve, and other namespaces, still go to it.
    assert_eq!(select("ns", 7), ["a", "b"]);
    assert_eq!(select("other", 10), ["a", "b"]);

    // After RECHECK it is tried again, since it may have caught up.
    sleep(RECHECK).await;
    assert_eq!(select("ns", 10), ["a", "b"]);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_holder_behind_in_one_range_still_serves_its_others() {
    let health = Health::new(&Admin::new());
    let members = members(&[("a", ""), ("b", "")]);
    let split = 1 << 63;
    let both = || vec![owner("a", State::Ready), owner("b", State::Ready)];
    let dir = Directory::from([(0, both()), (split, both())]);
    let sources = Sources::default();
    let select =
        |hash| ids(&sources.select(&members, &dir, &health, "", "quicksilver", "ns", hash, 10));
    sources.behind(&dir, "a", "quicksilver", "ns", split - 1, 7);
    assert_eq!(select(H), ["b"]);
    assert_eq!(select(split), ["a", "b"]);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn cdn_artifacts_resolve_by_content_hash() {
    let health = Health::new(&Admin::new());
    let members = members(&[("a", ""), ("b", ""), ("c", "")]);
    let split = 1 << 63;
    let dir = Directory::from([
        (0, vec![owner("a", State::Ready), owner("b", State::Ready)]),
        (
            split,
            vec![owner("b", State::Ready), owner("c", State::Ready)],
        ),
    ]);
    let sources = Sources::default();
    let select = |hash| ids(&sources.select(&members, &dir, &health, "", "cdn", "", hash, 0));
    assert_eq!(select(split - 1), ["a", "b"]);
    assert_eq!(select(split), ["b", "c"]);
    // Before the directory's first write there are no holders.
    assert!(
        sources
            .select(&members, &Directory::new(), &health, "", "cdn", "", H, 0)
            .is_empty()
    );
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn holders_with_unhealthy_storage_are_skipped_for_that_dataset_only() {
    let health = Health::new(&Admin::new());
    let mut members = members(&[("a", ""), ("b", "")]);
    members.get_mut("a").unwrap().unhealthy = vec!["auth".into()];
    let dir = directory(vec![owner("a", State::Ready), owner("b", State::Ready)]);
    let sources = Sources::default();
    let pick = |dataset| ids(&sources.select(&members, &dir, &health, "", dataset, "ns", H, 0));
    assert_eq!(pick("auth"), ["b"]);
    assert_eq!(pick("quicksilver"), ["a", "b"]);
}

/// #103 / B-62: a holder quarantined in part is skipped only for hashes in its quarantined ranges.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn holders_quarantined_in_part_are_skipped_only_there() {
    let health = Health::new(&Admin::new());
    let mut members = members(&[("a", ""), ("b", "")]);
    let a = members.get_mut("a").unwrap();
    a.unhealthy = vec!["auth".into()];
    a.damaged = vec![pb::Damaged {
        dataset: "auth".into(),
        spans: vec![pb::Span {
            start: H,
            end: H + 1,
        }],
    }];
    let dir = directory(vec![owner("a", State::Ready), owner("b", State::Ready)]);
    let sources = Sources::default();
    let pick = |hash| ids(&sources.select(&members, &dir, &health, "", "auth", "ns", hash, 0));
    assert_eq!(pick(H), ["b"]);
    assert_eq!(pick(H + 1), ["a", "b"]);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn kv_readers_fail_over_to_the_next_ranked() {
    let health = Health::new(&Admin::new());
    let mut members = members(&[("a", ""), ("b", ""), ("c", ""), ("d", "")]);
    let hash = hash_of("kv", "ns", b"key");
    let ranked = ids(&placement::rank(hash, members.values()));
    assert_eq!(ids(&readers(members.values(), &health, hash)), ranked);

    // The preferred reader's breaker opens: the next-ranked reader serves.
    open(&health, &ranked[0]);
    assert_eq!(ids(&readers(members.values(), &health, hash)), ranked[1..]);

    // A draining reader gets no new reads.
    members.get_mut(&ranked[1]).unwrap().status = pb::member::Status::Draining as i32;
    assert_eq!(ids(&readers(members.values(), &health, hash)), ranked[2..]);

    // Repeated failures behave the same way as a trip.
    for _ in 0..CONSECUTIVE_FAILURES {
        let peer = format!("{}:7000", ranked[2]);
        let probe = health.begin(&peer, Duration::from_millis(100));
        health.record(&peer, probe, false);
    }
    assert_eq!(ids(&readers(members.values(), &health, hash)), ranked[3..]);
}

/// A CDN holder that answered a held-only fetch without the artifact is skipped for that artifact only, until
/// [`RECHECK`] passes (#82 / B-34).
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_holder_missing_an_artifact_is_skipped_for_that_artifact_until_rechecked() {
    let health = Health::new(&Admin::new());
    let members = members(&[("a", ""), ("b", "")]);
    let dir = directory(vec![owner("a", State::Ready), owner("b", State::Ready)]);
    let sources = Sources::default();
    let select = |hash| ids(&sources.select(&members, &dir, &health, "", "cdn", "", hash, 0));
    sources.missing("a", "cdn", H);
    assert_eq!(select(H), ["b"]);
    assert_eq!(select(H + 1), ["a", "b"], "other artifacts in the range");
    sources.missing("b", "quicksilver", H);
    assert_eq!(select(H), ["b"], "other datasets");
    tokio::time::sleep(RECHECK).await;
    assert_eq!(select(H), ["a", "b"]);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn hot_kv_keys_spread_over_their_first_ranked_caches_by_load() {
    let admin = Admin::new();
    let spread = Spread::new(&admin);
    let members = members(&[
        ("a", ""),
        ("b", ""),
        ("c", ""),
        ("d", ""),
        ("e", ""),
        ("f", ""),
    ]);
    let hash = hash_of("kv", "ns", b"hot");
    let ranked = placement::rank(hash, members.values());
    let first = || {
        let order = spread.order(hash, ranked.clone());
        assert_eq!(order.len(), members.len(), "every reader stays a fallback");
        order[0].node_id.clone()
    };
    let read = || {
        let chosen = first();
        spread.found("ns", b"hot");
        chosen
    };

    // Reads that find nothing never promote a key, however many there are: caches hold no absences.
    for _ in 0..10 * HOT_READS_PER_SECOND {
        assert_eq!(first(), ranked[0].node_id);
    }
    // A cold key keeps its preferred cache.
    for _ in 0..HOT_READS_PER_SECOND {
        assert_eq!(read(), ranked[0].node_id);
    }
    // Hot, it spreads evenly over its first SPREAD_MAX ranked caches and no further.
    for _ in 0..2 * HOT_READS_PER_SECOND {
        read();
    }
    let mut served = BTreeMap::<String, u32>::new();
    for _ in 0..4 * HOT_READS_PER_SECOND {
        *served.entry(read()).or_default() += 1;
    }
    let expected: BTreeSet<String> = ranked[..SPREAD_MAX]
        .iter()
        .map(|m| m.node_id.clone())
        .collect();
    assert_eq!(served.keys().cloned().collect::<BTreeSet<_>>(), expected);
    let (low, high) = (
        served.values().min().unwrap(),
        served.values().max().unwrap(),
    );
    assert!(high - low <= 1, "uneven spread: {served:?}");

    // A busy cache is skipped while others are idle.
    let busy: Vec<_> = ranked[..SPREAD_MAX - 1]
        .iter()
        .map(|m| spread.busy(&m.address))
        .collect();
    assert_eq!(first(), ranked[SPREAD_MAX - 1].node_id);
    drop(busy);

    // Every other hot key earns a promotion too: one extra cache each.
    for key in 0..40 {
        let key = format!("warm-{key}");
        for _ in 0..HOT_READS_PER_SECOND {
            spread.found("ns", key.as_bytes());
        }
    }
    let promotions = SPREAD_MAX - 1 + 40;
    assert!(
        admin
            .render()
            .contains(&format!("kv_spread_promotions_total {promotions}\n")),
        "{}",
        admin.render()
    );

    // The heat lasts into the next second, then decays.
    sleep(Duration::from_millis(1_500)).await;
    assert!(
        (0..SPREAD_MAX)
            .map(|_| read())
            .collect::<BTreeSet<_>>()
            .len()
            > 1
    );
    sleep(Duration::from_secs(3)).await;
    let metrics = admin.render();
    assert!(
        metrics.contains("kv_spread_reads_total{cache=\"promoted\"}"),
        "{metrics}"
    );
    assert_eq!(first(), ranked[0].node_id);
}

/// Heat ends two seconds after the key's last found read, even when a read that finds nothing comes in between
/// (#88 / B-41).
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_late_read_does_not_prolong_kv_heat() {
    let spread = Spread::new(&Admin::new());
    let members = members(&[("a", ""), ("b", ""), ("c", ""), ("d", "")]);
    let hash = hash_of("kv", "ns", b"deleted");
    let ranked = placement::rank(hash, members.values());
    let _busy = spread.busy(&ranked[0].address);
    let first = || spread.order(hash, ranked.clone())[0].node_id.clone();
    for _ in 0..3 * HOT_READS_PER_SECOND {
        spread.found("ns", b"deleted");
    }
    sleep(Duration::from_millis(1_900)).await;
    assert_ne!(first(), ranked[0].node_id);
    sleep(Duration::from_millis(200)).await;
    assert_eq!(first(), ranked[0].node_id);
}

/// Many keys read once each are not one hot key: the sketch must hold a busy caller's whole second (#88 / B-41).
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn reads_of_many_cold_kv_keys_heat_none() {
    let admin = Admin::new();
    let spread = Spread::new(&admin);
    let members = members(&[("a", ""), ("b", ""), ("c", ""), ("d", "")]);
    let hash = |key: u32| hash_of("kv", "ns", &key.to_be_bytes());
    let reads = 200_000u32;
    for key in 0..reads {
        spread.found("ns", &key.to_be_bytes());
    }
    let promoted = (reads..reads + 1_000)
        .filter(|&absent| {
            let ranked = placement::rank(hash(absent), members.values());
            spread.order(hash(absent), ranked.clone())[0].node_id != ranked[0].node_id
        })
        .count();
    assert_eq!(promoted, 0, "absent keys spread");
    let metrics = admin.render();
    assert!(
        metrics.contains("kv_spread_promotions_total 0\n"),
        "{metrics}"
    );
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn hottest_kv_keys_are_bounded_and_ordered_by_rate() {
    let spread = Spread::default();
    assert!(spread.hottest().is_empty());
    let read = |namespace: &str, key: &[u8], times: u32| {
        for _ in 0..times {
            spread.found(namespace, key);
        }
    };
    // Cold keys fill the table first; hotter keys arriving later displace them.
    for key in 0..10 * HOT_KEYS as u32 {
        read("ns", &key.to_be_bytes(), 1);
    }
    read("ns", b"warm", HOT_READS_PER_SECOND / 2);
    read("other", b"hottest", 4 * HOT_READS_PER_SECOND);
    read("ns", b"hot", HOT_READS_PER_SECOND);
    // Many more cold keys displace none of the hot ones.
    for key in 10 * HOT_KEYS as u32..20 * HOT_KEYS as u32 {
        read("ns", &key.to_be_bytes(), 1);
    }
    let keys = spread.hottest();
    assert_eq!(keys.len(), HOT_KEYS);
    let top: Vec<_> = keys[..3]
        .iter()
        .map(|k| (k.namespace.as_str(), k.key.as_slice(), k.caches))
        .collect();
    assert_eq!(
        top,
        [
            ("other", b"hottest".as_slice(), SPREAD_MAX),
            ("ns", b"hot".as_slice(), 2),
            ("ns", b"warm".as_slice(), 1),
        ]
    );
    assert!(keys.is_sorted_by(|a, b| a.reads_per_second >= b.reads_per_second));
    // Heat decays, and the list with it.
    sleep(Duration::from_secs(3)).await;
    assert!(spread.hottest().is_empty());
    // Names left from a hotter time hide no key read since.
    for key in 0..=HOT_KEYS as u32 {
        read("old", &key.to_be_bytes(), HOT_READS_PER_SECOND);
    }
    sleep(Duration::from_secs(3)).await;
    read("new", b"second", 1);
    read("new", b"first", 2);
    let keys = spread.hottest();
    let keys: Vec<_> = keys.iter().map(|k| k.key.as_slice()).collect();
    assert_eq!(keys, [b"first".as_slice(), b"second"]);
}

#[tokio::test]
async fn spread_allocates_sketch_lazily_on_first_found() {
    let spread = Spread::default();
    assert!(spread.state.lock().unwrap().sketch.is_none());
    let members = members(&[("a", ""), ("b", "")]);
    let hash = hash_of("kv", "ns", b"cold");
    let ranked = placement::rank(hash, members.values());
    let _busy = spread.busy(&ranked[0].address);
    let ordered = spread.order(hash, ranked.clone());
    assert_eq!(ordered[0].node_id, ranked[0].node_id);
    assert!(
        spread.state.lock().unwrap().sketch.is_none(),
        "order and busy do not allocate the sketch"
    );
    spread.found("ns", b"cold");
    assert!(spread.state.lock().unwrap().sketch.is_some());
}

#[test]
fn kv_readers_overflow_over_32_members_matches_placement_rank() {
    let health = Health::new(&Admin::new());
    let mut map = BTreeMap::new();
    for i in 0..48 {
        let id = format!("kv-{i:02}");
        map.insert(id.clone(), member(&id, "d1"));
    }
    let hash = hash_of("kv", "ns", b"many-nodes");
    let ranked = ids(&placement::rank(hash, map.values()));
    assert_eq!(ids(&readers(map.values(), &health, hash)), ranked);

    open(&health, &ranked[0]);
    assert_eq!(ids(&readers(map.values(), &health, hash)), ranked[1..]);
}
