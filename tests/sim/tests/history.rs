//! #25 / B-23: every invariant the simulation checks must be able to fire. Runs in the normal build.

use std::collections::{BTreeMap, BTreeSet};

use bedrock_sim::history::{
    History, KEPT, OwnerState, Placement, Stream, Violation, check_artifact, check_coverage,
    check_handoff, check_handoff_by, check_held, check_routing, check_served,
};

fn stream() -> Stream {
    ("cdn".into(), "deployments".into())
}

/// set a=1 at 1, set b=2 at 2, set a=3 at 3, delete b at 4.
fn history() -> History {
    let mut history = History::default();
    let s = stream();
    history.acknowledged(&s, 1, "w1", b"a", Some(b"1")).unwrap();
    history.acknowledged(&s, 2, "w2", b"b", Some(b"2")).unwrap();
    history.acknowledged(&s, 3, "w3", b"a", Some(b"3")).unwrap();
    history.acknowledged(&s, 4, "w4", b"b", None).unwrap();
    history
}

fn copy(entries: &[(&str, &str)]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    entries
        .iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), value.as_bytes().to_vec()))
        .collect()
}

fn invariant<T: std::fmt::Debug>(result: Result<T, Violation>) -> &'static str {
    result.unwrap_err().invariant
}

fn all(_: &[u8]) -> bool {
    true
}

#[test]
fn a_faithful_copy_passes_at_every_revision() {
    let history = history();
    let s = stream();
    for (revision, entries) in [
        (0, vec![]),
        (1, vec![("a", "1")]),
        (2, vec![("a", "1"), ("b", "2")]),
        (3, vec![("a", "3"), ("b", "2")]),
        (4, vec![("a", "3")]),
    ] {
        history
            .check_copy(&s, revision, all, &copy(&entries))
            .unwrap();
    }
    history.gap_free().unwrap();
    history.check_head(&s, 4).unwrap();
}

#[test]
fn a_bulk_changes_every_key_at_one_revision_and_half_of_it_is_caught() {
    let mut history = history();
    let s = stream();
    let changes = [(b"a".to_vec(), None), (b"c".to_vec(), Some(b"5".to_vec()))];
    history.acknowledged_changes(&s, 5, "w5", &changes).unwrap();
    history
        .check_copy(&s, 5, all, &copy(&[("c", "5")]))
        .unwrap();
    let half = history.check_copy(&s, 5, all, &copy(&[("a", "3"), ("c", "5")]));
    assert_eq!(invariant(half), "NoResurrection");
    let early = history.check_copy(&s, 4, all, &copy(&[("a", "3"), ("c", "5")]));
    assert_eq!(invariant(early), "GapFreeApply");
}

#[test]
fn selection_restricts_the_copy() {
    history()
        .check_copy(&stream(), 4, |key| key != b"a", &copy(&[]))
        .unwrap();
}

#[test]
fn the_same_answer_may_be_repeated() {
    let mut history = history();
    history
        .acknowledged(&stream(), 3, "w3", b"a", Some(b"3"))
        .unwrap();
}

#[test]
fn no_lost_ack_fires_on_a_reused_sequence() {
    // A writer that lost an acknowledged write gives its sequence to the next one.
    let result = history().acknowledged(&stream(), 3, "w9", b"a", Some(b"9"));
    assert_eq!(invariant(result), "NoLostAck");
}

#[test]
fn no_lost_ack_fires_when_the_durable_head_is_behind() {
    assert_eq!(invariant(history().check_head(&stream(), 3)), "NoLostAck");
}

#[test]
fn no_lost_ack_fires_on_a_copy_past_the_head() {
    let result = history().check_copy(&stream(), 5, all, &copy(&[("a", "3")]));
    assert_eq!(invariant(result), "NoLostAck");
}

#[test]
fn retry_protection_fires_when_a_retry_applies_twice() {
    let result = history().acknowledged(&stream(), 5, "w1", b"a", Some(b"1"));
    assert_eq!(invariant(result), "RetryProtection");
}

#[test]
fn no_resurrection_fires_on_a_deleted_key() {
    let result = history().check_copy(&stream(), 4, all, &copy(&[("a", "3"), ("b", "2")]));
    assert_eq!(invariant(result), "NoResurrection");
}

#[test]
fn no_stale_overwrite_fires_on_an_older_value() {
    let result = history().check_copy(&stream(), 3, all, &copy(&[("a", "1"), ("b", "2")]));
    assert_eq!(invariant(result), "NoStaleOverwrite");
}

#[test]
fn gap_free_apply_fires_on_missing_data() {
    let result = history().check_copy(&stream(), 3, all, &copy(&[("a", "3")]));
    assert_eq!(invariant(result), "GapFreeApply");
}

#[test]
fn gap_free_apply_fires_on_data_ahead_of_progress() {
    let result = history().check_copy(&stream(), 2, all, &copy(&[("a", "3"), ("b", "2")]));
    assert_eq!(invariant(result), "GapFreeApply");
}

#[test]
fn gap_free_apply_fires_on_a_missing_sequence() {
    let mut history = history();
    history
        .acknowledged(&stream(), 6, "w6", b"a", Some(b"6"))
        .unwrap();
    assert_eq!(invariant(history.gap_free()), "GapFreeApply");
}

/// [`history`], then `extra` more writes past what it keeps, all of key `c`.
fn outgrown(extra: u64) -> History {
    let mut history = history();
    let s = stream();
    for sequence in 5..=4 + KEPT + extra {
        let id = format!("w{sequence}");
        let value = sequence.to_string();
        let value = Some(value.as_bytes());
        history
            .acknowledged(&s, sequence, &id, b"c", value)
            .unwrap();
    }
    history
}

#[test]
fn a_forgotten_write_still_decides_its_keys_state() {
    let history = outgrown(10);
    let s = stream();
    let head = history.head(&s);
    let held = copy(&[("a", "3"), ("c", &head.to_string())]);
    history.check_copy(&s, head, all, &held).unwrap();
    history.gap_free().unwrap();
    history
        .check_read(&s, head, head, b"a", Some(b"3"))
        .unwrap();

    let stale = copy(&[("a", "1"), ("c", &head.to_string())]);
    let result = history.check_copy(&s, head, all, &stale);
    assert_eq!(invariant(result), "NoStaleOverwrite");
    let resurrected = copy(&[("a", "3"), ("b", "2"), ("c", &head.to_string())]);
    let result = history.check_copy(&s, head, all, &resurrected);
    assert_eq!(invariant(result), "NoResurrection");
}

#[test]
fn a_bootstrap_cannot_bring_back_a_key_whose_delete_was_forgotten() {
    let mut history = outgrown(10);
    let s = stream();
    let head = history.head(&s);
    let resurrected = copy(&[("a", "3"), ("b", "2"), ("c", &head.to_string())]);
    history.bootstrapped(&s, head + 2, resurrected).unwrap();
    assert_eq!(invariant(history.settle(&s)), "NoLostAck");
}

#[test]
fn the_oldest_kept_revision_still_checks_and_older_ones_fail() {
    let history = outgrown(10);
    let s = stream();
    let oldest = history.head(&s) - KEPT;
    let held = copy(&[("a", "3"), ("c", &oldest.to_string())]);
    history.check_copy(&s, oldest, all, &held).unwrap();

    let result = history.check_copy(&s, oldest - 1, all, &held);
    assert_eq!(invariant(result), "HistoryKept");
    let result = history.check_read(&s, 1, oldest - 1, b"a", Some(b"3"));
    assert_eq!(invariant(result), "HistoryKept");
}

#[test]
fn an_answer_at_a_forgotten_sequence_fails_but_a_kept_one_may_repeat() {
    let mut history = outgrown(10);
    let s = stream();
    let oldest = history.head(&s) - KEPT;
    let result = history.acknowledged(&s, oldest, "new", b"a", Some(b"9"));
    assert_eq!(invariant(result), "HistoryKept");

    let kept = oldest + 1;
    let value = kept.to_string();
    let id = format!("w{kept}");
    history
        .acknowledged(&s, kept, &id, b"c", Some(value.as_bytes()))
        .unwrap();
    let result = history.acknowledged(&s, kept, "new", b"c", Some(b"9"));
    assert_eq!(invariant(result), "NoLostAck");
}

#[test]
fn a_retry_within_what_is_kept_cannot_apply_twice() {
    let mut history = outgrown(10);
    let s = stream();
    let kept = history.head(&s) - KEPT + 1;
    let id = format!("w{kept}");
    let result = history.acknowledged(&s, kept + 5, &id, b"c", Some(b"9"));
    assert_eq!(invariant(result), "RetryProtection");
}

#[test]
fn only_the_contiguous_prefix_counts_as_known() {
    let mut history = history();
    let s = stream();
    assert_eq!(history.known_through(&s), 4);
    history.acknowledged(&s, 6, "w6", b"a", Some(b"6")).unwrap();
    assert_eq!(history.known_through(&s), 4);
    history.acknowledged(&s, 5, "w5", b"a", Some(b"5")).unwrap();
    assert_eq!(history.known_through(&s), 6);
}

#[test]
fn min_revision_reads_prove_values_and_absence() {
    let history = history();
    let s = stream();
    history.check_read(&s, 3, 4, b"a", Some(b"3")).unwrap();
    history.check_read(&s, 4, 4, b"b", None).unwrap();
    history.check_read(&s, 0, 4, b"never", None).unwrap();
}

#[test]
fn min_revision_reads_fire_below_the_minimum() {
    let result = history().check_read(&stream(), 4, 3, b"a", Some(b"3"));
    assert_eq!(invariant(result), "MinRevisionReads");
}

#[test]
fn min_revision_reads_fire_on_wrong_absence_and_wrong_value() {
    let history = history();
    let s = stream();
    assert_eq!(
        invariant(history.check_read(&s, 3, 3, b"a", None)),
        "MinRevisionReads"
    );
    assert_eq!(
        invariant(history.check_read(&s, 4, 4, b"b", Some(b"2"))),
        "MinRevisionReads"
    );
}

const HALF: u64 = 1 << 63;

fn owners(list: &[(&str, OwnerState)]) -> Vec<(String, OwnerState)> {
    list.iter()
        .map(|(node, state)| ((*node).to_owned(), *state))
        .collect()
}

fn placement(low: &[(&str, OwnerState)], high: &[(&str, OwnerState)]) -> Placement {
    vec![((0, HALF), owners(low)), ((HALF, 0), owners(high))]
}

fn members(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

use OwnerState::{Leaving, Populating, Ready};

#[test]
fn coverage_passes_a_full_tiling_and_an_empty_directory() {
    check_coverage(&placement(&[("a", Ready)], &[("a", Ready)])).unwrap();
    check_coverage(&vec![((0, 0), owners(&[("a", Ready)]))]).unwrap();
    check_coverage(&Vec::new()).unwrap();
}

#[test]
fn coverage_fires_on_a_gap_an_overlap_and_a_short_end() {
    let a = owners(&[("a", Ready)]);
    for placement in [
        vec![((0, 10), a.clone()), ((20, 0), a.clone())],
        vec![((0, 20), a.clone()), ((10, 0), a.clone())],
        vec![((5, 0), a.clone())],
        vec![((0, 10), a.clone())],
    ] {
        assert_eq!(invariant(check_coverage(&placement)), "DirectoryCoverage");
    }
}

#[test]
fn handoff_passes_while_a_leaving_owner_still_serves() {
    let before = placement(&[("a", Ready)], &[("a", Ready)]);
    let after = placement(&[("a", Leaving), ("b", Populating)], &[("a", Ready)]);
    check_handoff(&before, &after, &members(&["a", "b"])).unwrap();
}

#[test]
fn losing_the_only_owner_to_a_crash_is_not_a_handoff() {
    let before = placement(&[("a", Ready)], &[("b", Ready)]);
    let after = placement(&[("b", Populating)], &[("b", Ready)]);
    check_handoff(&before, &after, &members(&["b"])).unwrap();
}

#[test]
fn no_drop_before_ready_fires_when_only_populating_owners_remain() {
    let before = placement(&[("a", Ready)], &[("a", Ready)]);
    let after = placement(&[("b", Populating)], &[("a", Ready)]);
    assert_eq!(
        invariant(check_handoff(&before, &after, &members(&["a", "b"]))),
        "NoDropBeforeReady"
    );
}

/// An owner quarantined on part of its range still holds the rest, which must keep a serving owner (#103 / B-62).
#[test]
fn no_drop_before_ready_checks_the_healthy_part_of_a_partly_quarantined_owner() {
    let before = vec![((0, 0), owners(&[("a", Ready)]))];
    let quarantined = |owner: &str| {
        if owner == "a" {
            vec![(10, 20)]
        } else {
            Vec::new()
        }
    };
    let after = vec![
        ((0, HALF), owners(&[("a", Ready)])),
        ((HALF, 0), owners(&[("b", Populating)])),
    ];
    assert_eq!(
        invariant(check_handoff_by(&before, &after, quarantined)),
        "NoDropBeforeReady"
    );

    // Only the quarantined piece lost its serving owner.
    let after = vec![
        ((0, 10), owners(&[("a", Ready)])),
        ((10, 20), owners(&[("b", Populating)])),
        ((20, 0), owners(&[("a", Ready)])),
    ];
    check_handoff_by(&before, &after, quarantined).unwrap();
}

#[test]
fn no_drop_before_ready_checks_every_part_of_a_split() {
    let before = vec![((0, 0), owners(&[("a", Ready)]))];
    let healthy = members(&["a", "b"]);
    for split in [1, HALF, u64::MAX] {
        let mut after = vec![
            ((0, split), owners(&[("a", Ready)])),
            ((split, 0), owners(&[("b", Populating)])),
        ];
        assert_eq!(
            invariant(check_handoff(&before, &after, &healthy)),
            "NoDropBeforeReady"
        );

        after[1].1.push(("a".into(), Leaving));
        check_handoff(&before, &after, &healthy).unwrap();
    }
}

#[test]
fn owned_or_leaving_passes_for_any_listed_state() {
    let placement = placement(&[("a", Leaving)], &[("a", Populating)]);
    check_held(&placement, "a", [1, HALF + 1]).unwrap();
}

#[test]
fn owned_or_leaving_fires_outside_the_nodes_ranges() {
    let placement = placement(&[("a", Ready)], &[("b", Ready)]);
    assert_eq!(
        invariant(check_held(&placement, "a", [HALF + 1])),
        "OwnedOrLeaving"
    );
}

#[test]
fn routing_passes_for_ranges_an_unhealthy_member_already_had() {
    let unhealthy = BTreeSet::from(["a".to_owned()]);
    let before = placement(&[("a", Ready)], &[("b", Ready)]);
    check_routing(&before, &before, &unhealthy).unwrap();
}

#[test]
fn no_unhealthy_routing_fires_when_an_unhealthy_member_gains_a_range() {
    let unhealthy = BTreeSet::from(["a".to_owned()]);
    let before = placement(&[("a", Ready)], &[("b", Ready)]);
    let after = placement(&[("a", Ready)], &[("a", Populating), ("b", Ready)]);
    assert_eq!(
        invariant(check_routing(&before, &after, &unhealthy)),
        "NoUnhealthyRouting"
    );
}

#[test]
fn no_unhealthy_routing_checks_every_part_of_a_merge() {
    let unhealthy = members(&["a"]);
    for split in [1, HALF, u64::MAX] {
        let before = vec![
            ((0, split), owners(&[("a", Ready)])),
            ((split, 0), owners(&[("b", Ready)])),
        ];
        let after = vec![((0, 0), owners(&[("a", Populating), ("b", Ready)]))];
        assert_eq!(
            invariant(check_routing(&before, &after, &unhealthy)),
            "NoUnhealthyRouting"
        );
    }
}

/// An exact-cursor follower bootstrapped past sequences 2 and 3 (#77 / B-58): they stay unknown until acknowledgements name
/// them, the gap holds checks back until every client write that could sit in it is acknowledged, and checks at its
/// revisions are skipped and counted. A key no client wrote takes the snapshot's value at the boundary.
#[test]
fn a_bootstrap_leaves_its_gap_unknown_until_it_settles() {
    let s = stream();
    let mut history = History::default();
    history.acknowledged(&s, 1, "w1", b"a", Some(b"1")).unwrap();
    // 2 is a client write still in flight, 3 a service's write, 4 a client write acknowledged before the bootstrap.
    history.acknowledged(&s, 4, "w4", b"b", Some(b"4")).unwrap();
    history
        .bootstrapped(&s, 4, copy(&[("a", "2"), ("b", "4"), ("ns", "x")]))
        .unwrap();
    assert_eq!(history.known_through(&s), 1);
    history.acknowledged(&s, 2, "w2", b"a", Some(b"2")).unwrap();
    history.settle(&s).unwrap();
    assert_eq!(history.known_through(&s), 4);
    history.gap_free().unwrap();
    // 2 is known again, so a read at it is checked; 3 is still unknown.
    history.check_read(&s, 0, 2, b"a", Some(b"2")).unwrap();
    assert_eq!(
        invariant(history.check_read(&s, 0, 2, b"a", Some(b"1"))),
        "MinRevisionReads"
    );
    history.check_read(&s, 0, 3, b"ns", None).unwrap();
    assert_eq!(history.skipped(), 1);
    assert_eq!(
        invariant(history.check_read(&s, 0, 4, b"ns", None)),
        "MinRevisionReads"
    );
    history.check_read(&s, 0, 4, b"ns", Some(b"x")).unwrap();
}

/// A snapshot that disagrees with an acknowledged write lost that write: it is not adopted.
#[test]
fn a_bootstrap_cannot_overrule_an_acknowledged_write() {
    let s = stream();
    let mut history = History::default();
    history.acknowledged(&s, 1, "w1", b"a", Some(b"1")).unwrap();
    history.bootstrapped(&s, 2, copy(&[])).unwrap();
    assert_eq!(invariant(history.settle(&s)), "NoLostAck");
}

/// An answer with no revision of its own is explained only by the revisions it could have seen: a delete sent after it
/// cannot explain a key not found (#77 / B-58).
#[test]
fn an_answer_without_a_revision_is_bounded_by_the_writes_sent_before_it() {
    let s = stream();
    let mut history = History::default();
    history.acknowledged(&s, 1, "w1", b"a", Some(b"1")).unwrap();
    history.acknowledged(&s, 2, "w2", b"a", None).unwrap();
    assert!(!history.held_between(&s, 1, 1, b"a", None));
    assert!(history.held_between(&s, 1, 2, b"a", None));
    assert!(history.held_between(&s, 0, 1, b"a", None));
}

/// A path row is visible only while its artifact's ref key is: one released first breaks it (#85 / B-59).
#[test]
fn a_row_without_its_ref_key_is_caught() {
    let s = stream();
    let mut history = History::default();
    let changes = [(b"ref/h/d".to_vec(), Some(Vec::new()))];
    history
        .acknowledged_changes(&s, 1, "refs", &changes)
        .unwrap();
    history
        .acknowledged(&s, 2, "rows", b"path/d/p", Some(b"row"))
        .unwrap();
    history
        .acknowledged(&s, 3, "unref", b"ref/h/d", None)
        .unwrap();
    history
        .check_row_retained(&s, 2, b"path/d/p", b"ref/h/d")
        .unwrap();
    assert_eq!(
        invariant(history.check_row_retained(&s, 3, b"path/d/p", b"ref/h/d")),
        "RetainedWhileVisible"
    );
}

/// A referenced artifact comes back whole: missing or different bytes each fire (#85 / B-59).
#[test]
fn a_missing_or_changed_artifact_is_caught() {
    check_artifact("h", b"bytes", Some(b"bytes")).unwrap();
    assert_eq!(invariant(check_artifact("h", b"bytes", None)), "Retained");
    assert_eq!(
        invariant(check_artifact("h", b"bytes", Some(b"bytez"))),
        "ArtifactIntact"
    );
}

/// A published row reads back, and a released one is gone (#85 / B-59).
#[test]
fn a_served_row_matches_its_publish_or_release() {
    check_served(b"p", Some(b"row"), Some(b"row")).unwrap();
    check_served(b"p", None, None).unwrap();
    assert_eq!(
        invariant(check_served(b"p", Some(b"row"), None)),
        "Published"
    );
    assert_eq!(
        invariant(check_served(b"p", None, Some(b"row"))),
        "Released"
    );
}
