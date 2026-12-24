use bedrock_lib::storage::memory::MemoryEngine;

use super::*;
use crate::serve::LEASE;
use bedrock_lib::actors::Kind;

/// A valid ID: 26 base32 characters whose last two padding bits are zero.
fn id(c: char) -> String {
    format!("eu_{}a", c.to_string().repeat(25))
}

fn actor() -> Actor {
    Actor::new(&pb::Actor {
        namespace: "ns".into(),
        id: id('c'),
        kind: 0,
    })
    .unwrap()
}

fn store() -> Store {
    Store::new(Arc::new(MemoryEngine::new("volume")))
}

fn host(name: &str) -> pb::Holder {
    pb::Holder {
        cell: "cell-1".into(),
        host: name.into(),
    }
}

fn refused(answer: &pb::Answer) -> Refusal {
    Refusal::try_from(answer.refused).unwrap()
}

fn slot(answer: &pb::Answer) -> &pb::Slot {
    answer.slot.as_ref().unwrap()
}

fn entry(seq: u64, epoch: u64, changes: &[(&str, Option<&str>)]) -> pb::Entry {
    pb::Entry {
        seq,
        epoch,
        committed_at: 1000 + seq,
        kind: EntryKind::Data as i32,
        changes: changes
            .iter()
            .map(|(k, v)| pb::Change {
                key: k.as_bytes().to_vec(),
                value: v.map(|v| v.as_bytes().to_vec().into()),
            })
            .collect(),
        alarm: None,
    }
}

fn append(
    store: &Store,
    holder: &pb::Holder,
    epoch: u64,
    prev_epoch: u64,
    entries: Vec<pb::Entry>,
    commit: u64,
) -> pb::Answer {
    store
        .append(
            &actor(),
            &pb::AppendRequest {
                actor: None,
                holder: Some(holder.clone()),
                epoch,
                version: 0,
                prev_epoch,
                entries,
                commit,
            },
        )
        .unwrap()
        .answer
}

fn claimed(store: &Store, holder: &pb::Holder, epoch: u64) {
    let (answer, _) = store.claim(&actor(), holder, epoch, 0, |_| false).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
}

fn read(store: &Store, key: &str) -> Option<Vec<u8>> {
    let (answer, values, _) = store.read(&actor(), &[key.as_bytes().to_vec()], 0).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    values[0].value.clone()
}

#[test]
fn a_reservation_must_rise_and_a_refusal_names_the_highest() {
    let store = store();
    let actor = actor();
    assert_eq!(
        refused(&store.reserve(&actor, 2, 0).unwrap()),
        Refusal::None
    );
    for epoch in [1, 2] {
        let answer = store.reserve(&actor, epoch, 0).unwrap();
        assert_eq!(refused(&answer), Refusal::StaleEpoch);
        assert_eq!(slot(&answer).reserved, 2);
    }
    assert_eq!(
        refused(&store.reserve(&actor, 3, 1).unwrap()),
        Refusal::None
    );
    // The reservation adopted version 1: the slot refuses an older version, for reservations and claims.
    assert_eq!(
        refused(&store.reserve(&actor, 4, 0).unwrap()),
        Refusal::StaleVersion
    );
    let (answer, _) = store.claim(&actor, &host("a"), 3, 0, |_| false).unwrap();
    assert_eq!(refused(&answer), Refusal::StaleVersion);
    assert_eq!(slot(&answer).reserved, 3);
}

/// #243: the first entry fixes the actor's kind.
#[test]
fn a_reservation_or_claim_of_another_kind_changes_nothing_stored() {
    let store = store();
    let own = actor();
    let other = Actor {
        kind: bedrock_lib::actors::Kind::Cron as i32,
        ..actor()
    };
    let claim = |actor: &Actor, epoch| {
        let (answer, _) = store.claim(actor, &host("a"), epoch, 0, |_| false).unwrap();
        refused(&answer)
    };
    // A claim that wrote nothing leaves the slot to the actor's own kind.
    assert_eq!(
        refused(&store.reserve(&other, 1, 0).unwrap()),
        Refusal::None
    );
    assert_eq!(claim(&other, 1), Refusal::None);
    assert_eq!(refused(&store.reserve(&own, 2, 0).unwrap()), Refusal::None);
    assert_eq!(claim(&own, 2), Refusal::None);
    let mut first = entry(1, 2, &[]);
    first.alarm = Some(pb::Alarm { at_ms: Some(42) });
    // Refused before the slot knows that the entry committed.
    append(&store, &host("a"), 2, 0, vec![first], 0);
    let before = store.load(&own).unwrap();
    assert_eq!((before.kind, before.alarm_ms), (own.kind, Some(42)));
    let answer = store.reserve(&other, 3, 0).unwrap();
    assert_eq!(refused(&answer), Refusal::WrongKind);
    assert_eq!(claim(&other, 3), Refusal::WrongKind);
    assert_eq!(store.load(&own).unwrap(), before);
    assert_eq!(refused(&store.reserve(&own, 3, 0).unwrap()), Refusal::None);
    assert_eq!(claim(&own, 3), Refusal::None);
}

fn cron() -> Actor {
    Actor {
        kind: bedrock_lib::actors::Kind::Cron as i32,
        ..actor()
    }
}

/// #243: the Wake that heals a repaired slot can write the actor's first entry, which fixes its kind.
#[test]
fn a_repaired_slot_wakes_an_actor_it_only_reserved_as_its_own_kind() {
    let reserved = store();
    reserved.reserve(&cron(), 1, 0).unwrap();
    let target = store();
    target.install(&records(&reserved), true).unwrap();
    assert_eq!(target.due_alarms(0).unwrap()[0].actor.kind, cron().kind);
}

/// #243: a repair keeps an uncommitted log of one kind and takes the promise of another.
#[test]
fn an_append_after_a_repair_stores_its_writers_kind() {
    let (a, b) = (host("a"), host("b"));
    let logged = store();
    logged.claim(&cron(), &a, 1, 0, |_| false).unwrap();
    let first = pb::AppendRequest {
        holder: Some(a),
        epoch: 1,
        entries: vec![entry(1, 1, &[])],
        ..Default::default()
    };
    logged.append(&cron(), &first).unwrap();
    let promised = store();
    claimed(&promised, &b, 2);
    let target = store();
    target.install(&records(&logged), true).unwrap();
    target.install(&records(&promised), true).unwrap();
    let answer = append(&target, &b, 2, 0, vec![entry(1, 2, &[])], 0);
    assert_eq!(refused(&answer), Refusal::None);
    assert_eq!(target.load(&actor()).unwrap().kind, actor().kind);
}

/// #243: another kind may reserve on a slot without a log before its promised holder's append skips it to S3's state.
#[test]
fn a_skip_stores_its_holders_kind() {
    let (store, b) = (store(), host("b"));
    claimed(&store, &b, 2);
    store.reserve(&cron(), 3, 0).unwrap();
    let skipped = store.skip(&actor(), &b, 2, 5, 2, None, None).unwrap();
    assert!(skipped.is_some());
    assert_eq!(store.load(&actor()).unwrap().kind, actor().kind);
}

#[test]
fn claims_need_a_higher_epoch_a_current_version_and_no_other_live_lease() {
    let store = store();
    let actor = actor();
    let (a, b) = (host("a"), host("b"));
    let claim = |holder: &pb::Holder, epoch, version, live: bool| {
        store
            .claim(&actor, holder, epoch, version, |_| live)
            .unwrap()
    };
    assert_eq!(refused(&claim(&a, 1, 1, true).0), Refusal::None);
    let (answer, _) = claim(&b, 1, 1, false);
    assert_eq!(refused(&answer), Refusal::StaleEpoch);
    assert_eq!(refused(&claim(&b, 2, 0, false).0), Refusal::StaleVersion);
    let (answer, _) = claim(&b, 2, 1, true);
    assert_eq!(refused(&answer), Refusal::LeaseLive);
    assert_eq!(
        slot(&answer).holder,
        Some(a.clone()),
        "a refusal names the live holder"
    );
    // The same holder may claim again whatever its lease.
    assert_eq!(claim(&a, 2, 1, true), (answer_of(&store, &a, 2, 1), false));
    // Once a's lease expired, b takes over, and that counts as an expiry.
    let (answer, expired) = claim(&b, 3, 1, false);
    assert_eq!(refused(&answer), Refusal::None);
    assert!(expired);
}

/// #124 / S-16: a holder that stopped running the actor ends its lease, although its host still heartbeats; only its
/// current claim's lease ends, and a new claim starts a lease again.
#[test]
fn an_ended_claim_holds_no_lease() {
    let store = store();
    let actor = actor();
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 2);
    store.end_lease(&actor, &a, 1).unwrap();
    store.end_lease(&actor, &b, 2).unwrap();
    let (answer, _) = store.claim(&actor, &b, 3, 0, |_| true).unwrap();
    assert_eq!(
        refused(&answer),
        Refusal::LeaseLive,
        "another epoch or holder ends nothing"
    );
    store.end_lease(&actor, &a, 2).unwrap();
    let (answer, expired) = store.claim(&actor, &b, 3, 0, |_| true).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    assert!(!expired, "an ended lease did not expire");
    let (answer, _) = store.claim(&actor, &a, 4, 0, |_| true).unwrap();
    assert_eq!(
        refused(&answer),
        Refusal::LeaseLive,
        "b's new claim holds a lease"
    );

    // An ending can land before its claim: a's claim at 5 ends when it arrives, and an older ending changes nothing.
    store.end_lease(&actor, &a, 5).unwrap();
    store.end_lease(&actor, &a, 4).unwrap();
    let (answer, _) = store.claim(&actor, &a, 5, 0, |_| false).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    let (answer, _) = store.claim(&actor, &b, 6, 0, |_| true).unwrap();
    assert_eq!(
        refused(&answer),
        Refusal::None,
        "a's claim at 5 ended before it arrived"
    );

    // A future ending neither hides nor replaces the current promise's ending, in either order, and stays for its claim.
    store.end_lease(&actor, &b, 8).unwrap();
    store.end_lease(&actor, &b, 6).unwrap();
    let (answer, _) = store.claim(&actor, &a, 7, 0, |_| true).unwrap();
    assert_eq!(refused(&answer), Refusal::None, "b's claim at 6 ended");
    store.end_lease(&actor, &a, 7).unwrap();
    store.end_lease(&actor, &a, 9).unwrap();
    let (answer, _) = store.claim(&actor, &b, 8, 0, |_| true).unwrap();
    assert_eq!(refused(&answer), Refusal::None, "a's claim at 7 ended");
    let (answer, _) = store.claim(&actor, &a, 9, 0, |_| true).unwrap();
    assert_eq!(
        refused(&answer),
        Refusal::None,
        "b's claim at 8 ended early"
    );
    let (answer, _) = store.claim(&actor, &b, 10, 0, |_| true).unwrap();
    assert_eq!(
        refused(&answer),
        Refusal::None,
        "a's claim at 9 ended early"
    );
}

/// #124 / S-16: a slot never drops an ending it stored; a full list refuses another future one, so the heartbeat does
/// not acknowledge it, while the current promise's ending still fits.
#[test]
fn a_full_list_of_pending_endings_refuses_more_but_keeps_the_stored_ones() {
    let store = store();
    let actor = actor();
    let a = host("a");
    claimed(&store, &a, 1);
    for epoch in 2..10 {
        store.end_lease(&actor, &host("b"), epoch).unwrap();
    }
    assert!(matches!(
        store.end_lease(&actor, &host("b"), 10),
        Err(Error::Backpressure)
    ));
    store.end_lease(&actor, &a, 1).unwrap();
    let (answer, _) = store.claim(&actor, &host("b"), 9, 0, |_| true).unwrap();
    assert_eq!(refused(&answer), Refusal::None, "a's claim at 1 ended");
    let (answer, _) = store.claim(&actor, &a, 10, 0, |_| true).unwrap();
    assert_eq!(
        refused(&answer),
        Refusal::None,
        "b's stored ending at 9 holds"
    );
}

/// What the slot answers now, for comparing whole answers.
fn answer_of(store: &Store, holder: &pb::Holder, epoch: u64, version: u64) -> pb::Answer {
    let claim = store.load(&actor()).unwrap();
    assert_eq!((claim.epoch, claim.holder.as_ref()), (epoch, Some(holder)));
    assert_eq!(claim.version, version);
    answer(Refusal::None, &claim, true)
}

#[test]
fn a_release_lets_the_next_claim_skip_the_lease_wait() {
    let store = store();
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 1);
    let mut release = entry(1, 1, &[]);
    release.kind = EntryKind::Release as i32;
    release.alarm = Some(pb::Alarm { at_ms: Some(42) });
    assert!(slot(&append(&store, &a, 1, 0, vec![release], 1)).released);
    // The released actor's alarm is indexed by time.
    let index: Vec<_> = store
        .engine
        .scan(&KeyRange::prefix(*b"alarm/"))
        .unwrap()
        .map(|e| e.unwrap().0)
        .collect();
    assert_eq!(
        index,
        vec![
            [
                b"alarm/".as_slice(),
                &42u64.to_be_bytes(),
                &actor().prefix[2..]
            ]
            .concat()
        ]
    );
    let (answer, expired) = store.claim(&actor(), &b, 2, 0, |_| true).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    assert!(!expired && !slot(&answer).released);
    // Held again, so out of the index.
    assert_eq!(
        store
            .engine
            .scan(&KeyRange::prefix(*b"alarm/"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn due_alarms_include_held_claim_hints_without_changing_the_release_index() {
    let store = store();
    let holder = host("a");
    claimed(&store, &holder, 1);
    let mut event = entry(1, 1, &[]);
    event.alarm = Some(pb::Alarm { at_ms: Some(42) });
    append(&store, &holder, 1, 0, vec![event], 1);
    assert!(store.due_alarms(41).unwrap().is_empty());
    let due = store.due_alarms(42).unwrap();
    assert_eq!(due.len(), 1);
    assert!(!due[0].released);
    assert_eq!(due[0].holder.as_ref(), Some(&holder));
    assert_eq!(due[0].at_ms, 42);
    assert_eq!(
        store
            .engine
            .scan(&KeyRange::prefix(*b"alarm/"))
            .unwrap()
            .count(),
        0
    );
    let mut release = entry(2, 1, &[]);
    release.kind = EntryKind::Release as i32;
    append(&store, &holder, 1, 1, vec![release], 2);
    let due = store.due_alarms(42).unwrap();
    assert_eq!(due.len(), 1);
    assert!(due[0].released);
    assert!(store.alarms.lock().unwrap().is_empty());
    // Reading candidates never acknowledges or removes an alarm.
    assert_eq!(store.due_alarms(42).unwrap().len(), 1);
}

#[test]
fn an_alarm_in_an_uncommitted_tail_is_a_held_hint() {
    // The holder may have committed it by quorum and crashed before this slot learned the commit.
    let store = store();
    let holder = host("a");
    claimed(&store, &holder, 1);
    let mut event = entry(1, 1, &[]);
    event.alarm = Some(pb::Alarm { at_ms: Some(42) });
    assert_eq!(slot_end(&append(&store, &holder, 1, 0, vec![event], 0)), 1);
    assert!(store.due_alarms(41).unwrap().is_empty());
    let due = store.due_alarms(42).unwrap();
    assert_eq!((due.len(), due[0].at_ms, due[0].released), (1, 42, false));
}

#[test]
fn a_pending_alarm_change_does_not_suppress_the_committed_alarm() {
    let store = store();
    let holder = host("a");
    claimed(&store, &holder, 1);
    let mut event = entry(1, 1, &[]);
    event.alarm = Some(pb::Alarm { at_ms: Some(42) });
    assert_eq!(slot_end(&append(&store, &holder, 1, 0, vec![event], 1)), 1);

    // A clear above the commit point has not taken effect yet.
    let mut clear = entry(2, 1, &[]);
    clear.alarm = Some(pb::Alarm { at_ms: None });
    append(&store, &holder, 1, 1, vec![clear.clone()], 1);
    let due = store.due_alarms(42).unwrap();
    assert_eq!(
        (due.len(), due[0].at_ms),
        (1, 42),
        "a pending clear hid the committed alarm"
    );

    // Neither has a reschedule into the future.
    let mut later = entry(3, 1, &[]);
    later.alarm = Some(pb::Alarm { at_ms: Some(100) });
    append(&store, &holder, 1, 1, vec![later.clone()], 1);
    let due = store.due_alarms(42).unwrap();
    assert_eq!((due.len(), due[0].at_ms), (1, 42));

    // Once the clear commits, the pending reschedule is not an alarm yet.
    assert_eq!(slot_end(&append(&store, &holder, 1, 1, vec![clear], 2)), 3);
    assert!(store.due_alarms(99).unwrap().is_empty());

    // Committing the reschedule makes it the alarm.
    append(&store, &holder, 1, 1, vec![later], 3);
    assert_eq!(store.due_alarms(100).unwrap()[0].at_ms, 100);
}

#[test]
fn alarm_scans_read_only_newly_committed_entries_and_refresh_after_flush() {
    use bedrock_lib::storage::{Scan, Snapshot};
    use std::sync::atomic::AtomicUsize;

    struct Counted {
        inner: MemoryEngine,
        logs: AtomicUsize,
    }
    impl Counted {
        fn count(&self, key: &[u8]) {
            if prefix_len(key).is_some_and(|at| key[at..].starts_with(b"log/")) {
                self.logs.fetch_add(1, Ordering::Relaxed);
            }
        }
        fn take_reads(&self) -> usize {
            self.logs.swap(0, Ordering::Relaxed)
        }
    }
    impl StorageEngine for Counted {
        fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            self.count(key);
            self.inner.get(key)
        }
        fn scan(&self, range: &KeyRange) -> StorageResult<Scan<'_>> {
            Ok(Box::new(self.inner.scan(range)?.inspect(|row| {
                if let Ok((key, _)) = row {
                    self.count(key);
                }
            })))
        }
        fn write(&self, batch: WriteBatch) -> StorageResult<()> {
            self.inner.write(batch)
        }
        fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
            self.inner.revision(name)
        }
        fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
            self.inner.snapshot()
        }
        fn restore(&self, from: &dyn Snapshot) -> StorageResult<()> {
            self.inner.restore(from)
        }
        fn disk_usage(&self) -> StorageResult<u64> {
            self.inner.disk_usage()
        }
        fn health(&self) -> StorageResult<()> {
            self.inner.health()
        }
    }
    let engine = Arc::new(Counted {
        inner: MemoryEngine::new("counted"),
        logs: AtomicUsize::new(0),
    });
    let store = Store::new(engine.clone());
    let holder = host("a");
    claimed(&store, &holder, 1);
    let mut log: Vec<_> = (1..=66).map(|seq| entry(seq, 1, &[])).collect();
    log[0].alarm = Some(pb::Alarm { at_ms: Some(42) });
    log[64].alarm = Some(pb::Alarm { at_ms: None });
    let clear = log[64].clone();
    append(&store, &holder, 1, 0, log, 64);
    assert_eq!(store.due_alarms(42).unwrap()[0].at_ms, 42);
    engine.take_reads();
    assert_eq!(store.due_alarms(42).unwrap()[0].at_ms, 42);
    assert_eq!(
        engine.take_reads(),
        0,
        "unchanged commits must not reread the log"
    );
    append(&store, &holder, 1, 1, vec![clear], 65);
    engine.take_reads();
    assert!(store.due_alarms(42).unwrap().is_empty());
    assert_eq!(
        engine.take_reads(),
        1,
        "only the newly committed clear is read"
    );

    let mut set = entry(67, 1, &[]);
    set.alarm = Some(pb::Alarm { at_ms: Some(100) });
    let mut clear = entry(68, 1, &[]);
    clear.alarm = Some(pb::Alarm { at_ms: Some(200) });
    append(&store, &holder, 1, 1, vec![set, clear], 67);
    engine.take_reads();
    assert_eq!(store.due_alarms(100).unwrap()[0].at_ms, 100);
    assert_eq!(
        engine.take_reads(),
        2,
        "only entries beyond the cached commit are read"
    );
    store.truncate(&actor(), 66).unwrap();
    engine.take_reads();
    assert_eq!(store.due_alarms(100).unwrap()[0].at_ms, 100);
    assert_eq!(
        engine.take_reads(),
        1,
        "a flush rebuild starts at its new boundary"
    );
    assert_eq!(store.due_alarms(100).unwrap()[0].at_ms, 100);
    assert_eq!(engine.take_reads(), 0);

    let mut release = entry(69, 1, &[]);
    release.kind = EntryKind::Release as i32;
    append(&store, &holder, 1, 1, vec![release], 67);
    engine.take_reads();
    assert!(store.due_alarms(100).unwrap()[0].released);
    assert!(store.due_alarms(100).unwrap()[0].released);
    assert_eq!(
        engine.take_reads(),
        0,
        "released scans reuse the same summary"
    );
    assert!(
        !store.alarms.lock().unwrap().is_empty(),
        "a released pending tail keeps its hint"
    );

    let copy = records(&store);
    store.clear(0, 0).unwrap();
    assert!(store.due_alarms(100).unwrap().is_empty());
    store.install(&copy, false).unwrap();
    assert_eq!(store.due_alarms(100).unwrap()[0].at_ms, 100);
    let reopened = Store::new(engine);
    reopened.recover().unwrap();
    assert_eq!(reopened.due_alarms(100).unwrap()[0].at_ms, 100);
    assert!(!reopened.alarms.lock().unwrap().is_empty());
}

#[test]
fn an_uncommitted_tail_keeps_the_hint_until_its_alarm_commits() {
    let store = store();
    let holder = host("a");
    claimed(&store, &holder, 1);
    // The alarm and its clear are both above the commit point.
    let mut set = entry(1, 1, &[]);
    set.alarm = Some(pb::Alarm { at_ms: Some(42) });
    append(&store, &holder, 1, 0, vec![set], 0);
    let mut clear = entry(2, 1, &[]);
    clear.alarm = Some(pb::Alarm { at_ms: None });
    append(&store, &holder, 1, 1, vec![clear.clone()], 0);

    // Nothing is committed, so nothing is due, but the hint must stay for the alarm the tail may commit.
    assert!(store.due_alarms(42).unwrap().is_empty());
    assert!(!store.alarms.lock().unwrap().is_empty());

    // The commit point reaches the alarm while the clear is still pending: still no alarm, but still wakeable.
    append(&store, &holder, 1, 1, vec![clear], 1);
    assert_eq!(
        store.load(&actor()).unwrap().alarm_ms,
        None,
        "the pending clear is still the tail"
    );
    let due = store.due_alarms(42).unwrap();
    assert_eq!((due.len(), due[0].at_ms), (1, 42));
}

#[test]
fn an_uncommitted_delete_leaves_the_committed_alarm_wakeable() {
    let store = store();
    let holder = host("a");
    claimed(&store, &holder, 1);
    let mut event = entry(1, 1, &[]);
    event.alarm = Some(pb::Alarm { at_ms: Some(42) });
    append(&store, &holder, 1, 0, vec![event], 1);
    // A `DELETE` above the commit point ends the claim but has not deleted the actor: its alarm still fires.
    append(&store, &holder, 1, 1, vec![delete(2, 1)], 1);
    let claim = store.load(&actor()).unwrap();
    assert!(claim.deleting.is_some() && claim.deleted.is_none());
    let due = store.due_alarms(42).unwrap();
    assert_eq!((due.len(), due[0].at_ms, due[0].released), (1, 42, true));
}

#[test]
fn alarm_scans_and_recovery_report_corrupt_keys() {
    for key in [
        b"alarm/bad".to_vec(),
        [b"alarm/".as_slice(), &42u64.to_be_bytes(), b"bad"].concat(),
    ] {
        let store = store();
        let mut batch = WriteBatch::default();
        batch.put(key, Vec::new());
        store.commit(batch).unwrap();
        assert!(matches!(
            store.due_alarms(u64::MAX),
            Err(Error::Storage(StorageError::Corruption(_)))
        ));
        assert!(matches!(
            store.recover(),
            Err(Error::Storage(StorageError::Corruption(_)))
        ));
    }
}

#[test]
fn a_pending_alarm_change_keeps_a_released_alarm_indexed_until_commit_or_truncation() {
    for alarm_ms in [None, Some(100)] {
        for kind in [EntryKind::Release, EntryKind::Move, EntryKind::Delete] {
            for batched in [false, true] {
                for truncate in [false, true] {
                    let store = store();
                    let holder = host("a");
                    claimed(&store, &holder, 1);
                    let mut set = entry(1, 1, &[]);
                    set.alarm = Some(pb::Alarm { at_ms: Some(42) });
                    let mut clear = entry(2, 1, &[]);
                    clear.alarm = Some(pb::Alarm { at_ms: alarm_ms });
                    let mut finish = entry(3, 1, &[]);
                    finish.kind = kind as i32;
                    if batched {
                        append(&store, &holder, 1, 0, vec![set, clear, finish.clone()], 1);
                    } else {
                        append(&store, &holder, 1, 0, vec![set], 1);
                        append(&store, &holder, 1, 1, vec![clear, finish.clone()], 1);
                    }
                    let due = store.due_alarms(42).unwrap();
                    assert_eq!(
                        due.len(),
                        1,
                        "{kind:?}, batched={batched}, truncate={truncate}"
                    );
                    assert_eq!((due[0].at_ms, due[0].released), (42, true));
                    let indexed: Vec<_> = store
                        .engine
                        .scan(&KeyRange::prefix(*b"alarm/"))
                        .unwrap()
                        .map(|row| row.unwrap().0)
                        .collect();
                    assert_eq!(indexed.len(), 1);
                    assert_eq!(&indexed[0][6..14], &42u64.to_be_bytes());

                    let copied = Store::new(Arc::new(MemoryEngine::new("copied")));
                    copied.install(&records(&store), false).unwrap();
                    let copied_due = copied.due_alarms(42).unwrap();
                    assert_eq!(copied_due.len(), 1);
                    assert_eq!((copied_due[0].at_ms, copied_due[0].released), (42, true));

                    if truncate {
                        let next = host("b");
                        claimed(&store, &next, 2);
                        let mut noop = entry(2, 2, &[]);
                        noop.kind = EntryKind::Noop as i32;
                        append(&store, &next, 2, 1, vec![noop], 2);
                        let due = store.due_alarms(42).unwrap();
                        assert_eq!((due.len(), due[0].at_ms, due[0].released), (1, 42, false));
                    } else {
                        // Only the alarm change commits; the ending entry remains a pending tail.
                        append(&store, &holder, 1, 1, vec![finish], 2);
                        assert!(store.due_alarms(42).unwrap().is_empty());
                        if let Some(at) = alarm_ms {
                            assert_eq!(store.due_alarms(at).unwrap()[0].at_ms, at);
                        }
                    }
                    assert_eq!(
                        store
                            .engine
                            .scan(&KeyRange::prefix(*b"alarm/"))
                            .unwrap()
                            .count(),
                        usize::from(!truncate && alarm_ms.is_some())
                    );
                }
            }
        }
    }
}

#[test]
fn released_alarm_index_repairs_missing_and_stale_keys_on_recovery() {
    let at = |time: u64| {
        [
            b"alarm/".as_slice(),
            &time.to_be_bytes(),
            &actor().prefix[2..],
        ]
        .concat()
    };
    let indexed = |store: &Store| {
        store
            .engine
            .scan(&KeyRange::prefix(*b"alarm/"))
            .unwrap()
            .map(|row| row.unwrap().0)
            .collect::<Vec<_>>()
    };
    for stale_at in [None, Some(100)] {
        let original = store();
        let holder = host("a");
        claimed(&original, &holder, 1);
        let mut set = entry(1, 1, &[]);
        set.alarm = Some(pb::Alarm { at_ms: Some(42) });
        let mut later = entry(2, 1, &[]);
        later.alarm = Some(pb::Alarm { at_ms: Some(100) });
        let mut release = entry(3, 1, &[]);
        release.kind = EntryKind::Release as i32;
        append(&original, &holder, 1, 0, vec![set, later, release], 1);
        // Simulate a missing or stale durable index key before startup recovery.
        let mut corrupted = WriteBatch::default();
        corrupted.delete(at(42));
        if let Some(time) = stale_at {
            corrupted.put(at(time), Vec::new());
        }
        original.engine.write(corrupted).unwrap();
        let active = Store::new(original.engine.clone());
        active.recover().unwrap();
        assert_eq!(indexed(&active), vec![at(42)]);
        for now in [42, 100] {
            let due = active.due_alarms(now).unwrap();
            assert_eq!(due.len(), 1);
            assert_eq!((due[0].at_ms, due[0].released), (42, true));
        }

        // Appending an uncommitted alarm keeps the committed index key; committing moves it.
        let mut later = entry(4, 1, &[]);
        later.alarm = Some(pb::Alarm { at_ms: Some(200) });
        assert_eq!(
            refused(&append(&active, &holder, 1, 1, vec![later.clone()], 1)),
            Refusal::None
        );
        assert_eq!(indexed(&active), vec![at(42)]);
        append(&active, &holder, 1, 1, vec![later], 4);
        assert!(active.due_alarms(100).unwrap().is_empty());
        let due = active.due_alarms(200).unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].at_ms, due[0].released), (200, true));
        assert_eq!(indexed(&active), vec![at(200)]);

        let reopened = Store::new(active.engine.clone());
        reopened.recover().unwrap();
        let due = reopened.due_alarms(200).unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].at_ms, due[0].released), (200, true));
        assert_eq!(indexed(&reopened), vec![at(200)]);
    }
}

#[test]
fn appending_a_held_alarm_tail_keeps_it_discoverable_until_the_clear_commits() {
    for committed in 0..=2 {
        let store = store();
        let holder = host("a");
        claimed(&store, &holder, 1);
        let mut set = entry(1, 1, &[]);
        set.alarm = Some(pb::Alarm { at_ms: Some(42) });
        let mut clear = entry(2, 1, &[]);
        clear.alarm = Some(pb::Alarm { at_ms: None });
        append(&store, &holder, 1, 0, vec![set, clear.clone()], committed);
        if committed == 2 {
            assert!(store.alarms.lock().unwrap().is_empty());
            assert!(store.due_alarms(42).unwrap().is_empty());
            continue;
        }
        if committed == 0 {
            assert!(store.due_alarms(42).unwrap().is_empty());
            append(&store, &holder, 1, 1, vec![clear.clone()], 1);
        }
        let due = store.due_alarms(42).unwrap();
        assert_eq!(due.len(), 1, "committed={committed}");
        assert_eq!(due[0].at_ms, 42);
        append(&store, &holder, 1, 1, vec![clear], 2);
        assert!(store.due_alarms(42).unwrap().is_empty());
        assert!(store.alarms.lock().unwrap().is_empty());
    }
}

#[test]
fn recovery_restores_a_pending_alarm_hint_before_any_alarm_has_committed() {
    let original = store();
    let holder = host("a");
    claimed(&original, &holder, 1);
    let mut set = entry(1, 1, &[]);
    set.alarm = Some(pb::Alarm { at_ms: Some(42) });
    let mut clear = entry(2, 1, &[]);
    clear.alarm = Some(pb::Alarm { at_ms: None });
    append(&original, &holder, 1, 0, vec![set, clear.clone()], 0);
    let reopened = Store::new(original.engine.clone());
    reopened.recover().unwrap();
    assert!(reopened.due_alarms(42).unwrap().is_empty());
    append(&reopened, &holder, 1, 1, vec![clear.clone()], 1);
    let due = reopened.due_alarms(42).unwrap();
    assert_eq!(
        due.len(),
        1,
        "the restored tail's alarm became committed without a hint"
    );
    assert_eq!(due[0].at_ms, 42);
    append(&reopened, &holder, 1, 1, vec![clear], 2);
    let cleared = Store::new(original.engine.clone());
    cleared.recover().unwrap();
    assert!(cleared.alarms.lock().unwrap().is_empty());
    assert!(
        cleared.alarm_summaries.lock().unwrap().is_empty(),
        "fully committed alarm-free claims need no reconstructed summaries"
    );
}

#[test]
fn installing_a_held_alarm_tail_restores_discovery_without_registering_cleared_claims() {
    for repair in [false, true] {
        for committed in 0..=2 {
            let source = store();
            let holder = host("a");
            claimed(&source, &holder, 1);
            let mut set = entry(1, 1, &[]);
            set.alarm = Some(pb::Alarm { at_ms: Some(42) });
            let mut clear = entry(2, 1, &[]);
            clear.alarm = Some(pb::Alarm { at_ms: None });
            append(&source, &holder, 1, 0, vec![set, clear.clone()], committed);
            let target = store();
            target.install(&records(&source), repair).unwrap();
            // A repair also hints the repaired actor at 0, for its heal; only the alarm matters here.
            let alarms = || {
                let mut due = target.due_alarms(42).unwrap();
                due.retain(|c| c.at_ms != 0);
                due
            };
            if committed == 2 {
                assert_eq!(target.alarms.lock().unwrap().is_empty(), !repair);
                assert!(alarms().is_empty());
                continue;
            }
            if committed == 0 {
                assert!(alarms().is_empty());
                append(&target, &holder, 1, 1, vec![clear], 1);
            }
            let due = alarms();
            assert_eq!(due.len(), 1, "repair={repair}, committed={committed}");
            assert_eq!(due[0].at_ms, 42);
        }
    }
}

#[test]
fn held_alarm_hints_recover_after_reopen_and_prune_after_clear_delete_and_range_removal() {
    let original = store();
    let holder = host("a");
    claimed(&original, &holder, 1);
    let mut event = entry(1, 1, &[]);
    event.alarm = Some(pb::Alarm { at_ms: Some(42) });
    append(&original, &holder, 1, 0, vec![event], 1);
    let repaired = store();
    repaired.install(&records(&original), true).unwrap();
    assert_eq!(repaired.due_alarms(42).unwrap().len(), 1);
    let reopened = Store::new(original.engine.clone());
    reopened.recover().unwrap();
    assert_eq!(reopened.due_alarms(42).unwrap().len(), 1);
    let mut clear = entry(2, 1, &[]);
    clear.alarm = Some(pb::Alarm { at_ms: None });
    append(&reopened, &holder, 1, 1, vec![clear], 2);
    assert!(reopened.due_alarms(42).unwrap().is_empty());
    assert!(reopened.alarms.lock().unwrap().is_empty());

    let mut again = entry(3, 1, &[]);
    again.alarm = Some(pb::Alarm { at_ms: Some(42) });
    append(&reopened, &holder, 1, 1, vec![again], 3);
    assert_eq!(reopened.due_alarms(42).unwrap().len(), 1);
    let mut delete = entry(4, 1, &[]);
    delete.kind = EntryKind::Delete as i32;
    append(&reopened, &holder, 1, 1, vec![delete], 4);
    assert!(reopened.due_alarms(42).unwrap().is_empty());
    assert!(reopened.alarms.lock().unwrap().is_empty());

    // A removed range can later be copied again; a stale hint must not hide its new alarm.
    reopened.clear(0, 0).unwrap();
    assert!(reopened.due_alarms(42).unwrap().is_empty());
    reopened.import(&actor(), 2, 1, Some(42), 0).unwrap();
    assert_eq!(reopened.due_alarms(42).unwrap().len(), 1);
    reopened.claim(&actor(), &holder, 3, 0, |_| false).unwrap();
    reopened.clear(0, 0).unwrap();
    assert!(reopened.due_alarms(42).unwrap().is_empty());
    assert!(reopened.alarms.lock().unwrap().is_empty());
}

#[test]
fn appends_are_written_only_at_the_promise() {
    let store = store();
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 1);
    assert_eq!(
        refused(&append(
            &store,
            &a,
            1,
            0,
            vec![entry(1, 1, &[("k", Some("1"))])],
            0
        )),
        Refusal::None
    );
    claimed(&store, &b, 2);
    // a's epoch is stale now; neither its epoch nor b's epoch under a's name is the promise.
    for epoch in [1, 2] {
        let answer = append(
            &store,
            &a,
            epoch,
            1,
            vec![entry(2, epoch, &[("k", Some("2"))])],
            0,
        );
        assert_eq!(refused(&answer), Refusal::NotPromised);
    }
    assert_eq!(read(&store, "k"), Some(b"1".to_vec()));
}

#[test]
fn a_gap_or_a_different_previous_epoch_is_refused_with_the_log_end() {
    let store = store();
    let a = host("a");
    claimed(&store, &a, 2);
    assert_eq!(
        refused(&append(&store, &a, 2, 0, vec![entry(1, 2, &[])], 0)),
        Refusal::None
    );
    let gap = append(&store, &a, 2, 2, vec![entry(3, 2, &[])], 0);
    assert_eq!(refused(&gap), Refusal::LogGap);
    assert_eq!(slot(&gap).end, Some(pb::LogEnd { seq: 1, epoch: 2 }));
    assert_eq!(
        refused(&append(&store, &a, 2, 1, vec![entry(2, 2, &[])], 0)),
        Refusal::LogGap
    );
    // A duplicate is skipped, not refused.
    assert_eq!(
        refused(&append(
            &store,
            &a,
            2,
            0,
            vec![entry(1, 2, &[]), entry(2, 2, &[])],
            0
        )),
        Refusal::None
    );
    assert_eq!(
        slot(&append(&store, &a, 2, 2, vec![entry(2, 2, &[])], 0))
            .end
            .unwrap()
            .seq,
        2
    );
}

#[test]
fn a_new_epoch_truncates_an_old_uncommitted_tail_and_its_overlay() {
    let store = store();
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 1);
    let old = vec![
        entry(1, 1, &[("kept", Some("1")), ("both", Some("1"))]),
        entry(2, 1, &[("both", Some("2")), ("gone", Some("2"))]),
        entry(3, 1, &[("gone", None)]),
    ];
    append(&store, &a, 1, 0, old, 1);
    // b recovered a log with entry 1 only and writes its own entry 2.
    claimed(&store, &b, 2);
    let answer = append(
        &store,
        &b,
        2,
        1,
        vec![entry(2, 2, &[("new", Some("b"))])],
        0,
    );
    assert_eq!(refused(&answer), Refusal::None);
    assert_eq!(slot(&answer).end, Some(pb::LogEnd { seq: 2, epoch: 2 }));
    assert_eq!(read(&store, "kept"), Some(b"1".to_vec()));
    assert_eq!(
        read(&store, "both"),
        Some(b"1".to_vec()),
        "restored from entry 1"
    );
    assert_eq!(read(&store, "gone"), None);
    assert_eq!(read(&store, "new"), Some(b"b".to_vec()));
    let log = store.entries(&actor(), 1, 2).unwrap();
    assert_eq!(
        log.iter().map(|e| (e.seq, e.epoch)).collect::<Vec<_>>(),
        [(1, 1), (2, 2)]
    );
    // No entry left writes `gone`, so reads fall back to S3 for it.
    assert_eq!(
        store.engine.get(&data_key(&actor(), b"gone")).unwrap(),
        None
    );
}

#[test]
fn a_repaired_slot_takes_claims_and_appends_without_voting_until_a_newer_claim_commits() {
    let store = store();
    let actor = actor();
    let a = host("a");
    // What S-06 leaves after copying: the peers' highest reservation (3) as the floor.
    let repaired = pb::ClaimRecord {
        reserved: 3,
        repaired: true,
        ..Default::default()
    };
    store
        .engine
        .put(&claim_key(&actor), &repaired.encode_to_vec())
        .unwrap();
    assert_eq!(
        refused(&store.reserve(&actor, 4, 0).unwrap()),
        Refusal::NotVoting
    );
    // A claim at the floor or below commits nothing that re-enables the vote.
    let (answer, _) = store.claim(&actor, &a, 3, 0, |_| false).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    assert!(!slot(&answer).voting);
    let answer = append(&store, &a, 3, 0, vec![entry(1, 3, &[])], 1);
    assert!(!slot(&answer).voting);
    assert!(!slot(&append(&store, &a, 3, 3, vec![entry(2, 3, &[])], 2)).voting);
    claimed(&store, &a, 4);
    // The no-op at 4 is not committed yet. The append that learns it committed still answers as non-voting; the next
    // one votes.
    assert!(!slot(&append(&store, &a, 4, 3, vec![entry(3, 4, &[])], 2)).voting);
    assert!(!slot(&append(&store, &a, 4, 4, vec![entry(4, 4, &[])], 3)).voting);
    assert!(slot(&append(&store, &a, 4, 4, vec![entry(5, 4, &[])], 4)).voting);
    assert_eq!(
        refused(&store.reserve(&actor, 5, 0).unwrap()),
        Refusal::None
    );
}

#[test]
fn the_promised_holder_reads_the_log_and_a_missing_entry_is_corruption() {
    let store = store();
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 1);
    let log: Vec<_> = (1..=3).map(|seq| entry(seq, 1, &[])).collect();
    append(&store, &a, 1, 0, log.clone(), 0);
    let (answer, entries, more) = store.log(&actor(), &a, 1, 1, 2).unwrap();
    assert_eq!(
        (refused(&answer), entries.as_slice(), more),
        (Refusal::None, &log[..2], true)
    );
    let (_, entries, more) = store.log(&actor(), &a, 1, 3, 10).unwrap();
    assert_eq!((entries.as_slice(), more), (&log[2..], false));
    // Only the promise reads: another holder, or the right holder at another epoch, gets nothing.
    for (holder, epoch) in [(&b, 1), (&a, 2)] {
        let (answer, entries, _) = store.log(&actor(), holder, epoch, 1, 10).unwrap();
        assert_eq!((refused(&answer), entries.len()), (Refusal::NotPromised, 0));
    }
    // A hole below the log end fails as a point read of it does.
    store.engine.delete(&log_key(&actor(), 2)).unwrap();
    for result in [
        store.log(&actor(), &a, 1, 1, 10).map(|_| ()),
        store.entry(&actor(), 2).map(|_| ()),
    ] {
        let Err(Error::Storage(StorageError::Corruption(context))) = result else {
            panic!("a missing entry is corruption");
        };
        assert_eq!(context.partition.as_deref(), Some("log 2"));
    }
}

#[test]
fn reads_refuse_a_slot_behind_min_seq_and_a_flushed_miss_is_cold() {
    let store = store();
    let a = host("a");
    claimed(&store, &a, 1);
    append(&store, &a, 1, 0, vec![entry(1, 1, &[("k", Some("1"))])], 0);
    let (answer, _, _) = store.read(&actor(), &[b"k".to_vec()], 2).unwrap();
    assert_eq!(refused(&answer), Refusal::Behind);
    assert_eq!(read(&store, "missing"), None);
    // Truncation needs the commit point.
    assert_eq!(
        refused(&store.truncate(&actor(), 1).unwrap().answer),
        Refusal::Behind
    );
    append(&store, &a, 1, 1, vec![entry(2, 1, &[("j", Some("2"))])], 2);
    let truncated = store.truncate(&actor(), 1).unwrap();
    assert_eq!(slot(&truncated.answer).flushed, 1);
    assert!(truncated.overlay < 0);
    let (_, _, cold) = store
        .read(&actor(), &[b"k".to_vec(), b"j".to_vec()], 0)
        .unwrap();
    assert_eq!(cold, vec![0]);
    assert_eq!(read(&store, "j"), Some(b"2".to_vec()));
    // The log continues after the flushed point.
    assert_eq!(
        refused(&append(
            &store,
            &a,
            1,
            1,
            vec![entry(2, 1, &[]), entry(3, 1, &[])],
            2
        )),
        Refusal::None
    );
}

#[test]
fn a_slot_behind_s3_skips_to_it_and_keeps_its_vote() {
    let store = store();
    let a = host("a");
    claimed(&store, &a, 1);
    append(&store, &a, 1, 0, vec![entry(1, 1, &[("k", Some("1"))])], 0);
    // The holder recovered from a slot that flushed through 5, so it cannot resend 2..=5.
    let gap = append(&store, &a, 1, 1, vec![entry(6, 1, &[])], 6);
    assert_eq!(refused(&gap), Refusal::LogGap);
    // Not to a point a newer holder wrote: this slot's holder may not have it.
    assert!(
        store
            .skip(&actor(), &a, 1, 5, 2, None, None)
            .unwrap()
            .is_none()
    );
    // Not for another holder, or for an epoch the slot no longer promises.
    assert!(
        store
            .skip(&actor(), &host("b"), 1, 5, 1, None, None)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .skip(&actor(), &a, 2, 5, 1, None, None)
            .unwrap()
            .is_none()
    );
    let skipped = store
        .skip(&actor(), &a, 1, 5, 1, Some(42), None)
        .unwrap()
        .unwrap();
    let after = slot(&skipped.answer);
    assert!(after.voting);
    assert_eq!((after.flushed, after.committed), (5, 5));
    assert_eq!(after.end.unwrap().seq, 5);
    assert!(skipped.overlay < 0, "the overlay record of entry 1 is gone");
    // `k` is read from S3 now.
    let (_, _, cold) = store.read(&actor(), &[b"k".to_vec()], 0).unwrap();
    assert_eq!(cold, vec![0]);
    assert_eq!(
        refused(&append(&store, &a, 1, 1, vec![entry(6, 1, &[])], 6)),
        Refusal::None
    );
    // A log that already reaches S3's point stays.
    assert!(
        store
            .skip(&actor(), &a, 1, 5, 1, None, None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn scans_list_live_keys_in_order() {
    let store = store();
    let a = host("a");
    claimed(&store, &a, 1);
    let changes = [
        ("b", Some("2")),
        ("a", Some("1")),
        ("c", None),
        ("d", Some("4")),
    ];
    append(&store, &a, 1, 0, vec![entry(1, 1, &changes)], 0);
    let (_, values, more) = store.scan(&actor(), b"a", 2, 0).unwrap();
    let keys: Vec<_> = values.iter().map(|v| v.key.as_slice()).collect();
    assert_eq!((keys, more), (vec![b"a".as_slice(), b"b"], true));
    let (_, values, more) = store.scan(&actor(), b"b\0", 10, 0).unwrap();
    assert_eq!((values.len(), more), (1, false));
}

#[test]
fn repair_records_cover_one_hash_span() {
    let store = store();
    let other = Actor::new(&pb::Actor {
        namespace: "ns".into(),
        id: id('z'),
        kind: 0,
    })
    .unwrap();
    store.reserve(&actor(), 1, 0).unwrap();
    store.reserve(&other, 1, 0).unwrap();
    let (records, more) = store.records(0, actor().hash() + 1, b"", 10).unwrap();
    assert_eq!((records.len(), more), (1, false));
    // The reservation lives in the claim record, so a repair copy carries it.
    let claim = pb::ClaimRecord::decode(records[0].value.as_slice()).unwrap();
    assert_eq!(claim.reserved, 1);
    let (records, more) = store.records(0, 0, b"", 1).unwrap();
    assert_eq!((records.len(), more), (1, true));
    let (records, _) = store.records(0, 0, &records[0].key, 10).unwrap();
    assert_eq!(records[0].key, claim_key(&other));
}

/// A holder over three slots, enough of S-04's client to test the slot side: reserve and claim at a quorum, recover the
/// most advanced log, append a no-op, then commits, each acknowledged once two voting slots answered.
struct Holder {
    name: pb::Holder,
    epoch: u64,
    log: Vec<pb::Entry>,
    /// Per slot: the next sequence to send.
    next: [u64; 3],
    commit: u64,
}

fn send(store: &Store, holder: &mut Holder, slot: usize) -> Option<pb::Answer> {
    loop {
        let from = holder.next[slot].max(1);
        let entries = holder.log[from as usize - 1..].to_vec();
        if entries.is_empty() {
            return None;
        }
        let prev_epoch = if from > 1 {
            holder.log[from as usize - 2].epoch
        } else {
            0
        };
        let answer = append(
            store,
            &holder.name,
            holder.epoch,
            prev_epoch,
            entries,
            holder.commit,
        );
        match refused(&answer) {
            Refusal::LogGap => {
                let end = slot_end(&answer);
                holder.next[slot] = (from - 1).min(end + 1);
            }
            Refusal::None => {
                holder.next[slot] = holder.log.len() as u64 + 1;
                return Some(answer);
            }
            _ => return Some(answer),
        }
    }
}

fn slot_end(answer: &pb::Answer) -> u64 {
    slot(answer).end.unwrap_or_default().seq
}

/// Sends the holder's log to every slot `up` allows; returns whether two voting slots hold all of it.
fn replicate(slots: &[Store; 3], holder: &mut Holder, up: impl Fn(usize) -> bool) -> bool {
    let mut acks = 0;
    for (i, store) in slots.iter().enumerate() {
        if !up(i) {
            continue;
        }
        if let Some(answer) = send(store, holder, i)
            && refused(&answer) == Refusal::None
            && slot(&answer).voting
        {
            acks += 1;
        }
    }
    if acks >= 2 {
        holder.commit = holder.log.len() as u64;
    }
    acks >= 2
}

/// Reserve, claim, recover and commit a no-op, through the slots `up` allows.
fn open(slots: &[Store; 3], name: &str, up: impl Fn(usize) -> bool + Copy) -> Holder {
    let seen = slots
        .iter()
        .map(|s| s.load(&actor()).unwrap().reserved)
        .max()
        .unwrap();
    let epoch = seen + 1;
    let reserved = (0..3)
        .filter(|&i| {
            up(i) && refused(&slots[i].reserve(&actor(), epoch, 0).unwrap()) == Refusal::None
        })
        .count();
    assert!(reserved >= 2, "a quorum reserves {epoch}");
    let name = host(name);
    let mut best: Option<(u64, u64, usize)> = None;
    let mut granted = 0;
    for i in (0..3).filter(|&i| up(i)) {
        let (answer, _) = slots[i]
            .claim(&actor(), &name, epoch, 0, |_| false)
            .unwrap();
        if refused(&answer) == Refusal::None && slot(&answer).voting {
            granted += 1;
            let end = slot(&answer).end.unwrap_or_default();
            best = best.max(Some((end.epoch, end.seq, i)));
        }
    }
    assert!(granted >= 2, "a quorum grants {epoch}");
    let (_, end, from) = best.unwrap();
    let (_, mut log, more) = slots[from].log(&actor(), &name, epoch, 1, 1000).unwrap();
    assert!(!more && log.len() as u64 == end);
    let mut noop = entry(log.len() as u64 + 1, epoch, &[]);
    noop.kind = EntryKind::Noop as i32;
    log.push(noop);
    let mut holder = Holder {
        name,
        epoch,
        log,
        next: [1; 3],
        commit: 0,
    };
    assert!(replicate(slots, &mut holder, up), "the no-op commits");
    holder
}

/// #111 acceptance: killing any one slot at any append boundary, before or after its fsync, loses no acknowledged
/// commit, and each commit is acknowledged after two slots' synced writes with no S3 call. The next holder recovers
/// every acknowledged entry from any two slots.
#[test]
fn killing_one_slot_at_every_append_boundary_loses_no_acknowledged_commit() {
    const COMMITS: u64 = 4;
    // The holder commits while the victim dies at the boundary; returns the slots after the crash and the acked log.
    let crash = |victim: usize, boundary: u64, after_write: bool| {
        let slots = [store(), store(), store()];
        let mut holder = open(&slots, "h1", |_| true);
        let mut acked = holder.log.clone();
        for n in 0..COMMITS {
            let seq = holder.log.len() as u64 + 1;
            let key = format!("k{n}");
            holder
                .log
                .push(entry(seq, holder.epoch, &[(&key, Some(&key))]));
            let down = |i: usize| i == victim && n >= boundary;
            if after_write && n == boundary {
                // The victim fsyncs this append, then dies before answering.
                send(&slots[victim], &mut holder, victim);
            }
            if replicate(&slots, &mut holder, |i| !down(i)) {
                acked = holder.log.clone();
            }
        }
        (slots, acked)
    };
    for victim in 0..3 {
        for boundary in 0..=COMMITS {
            for after_write in [false, true] {
                // The holder dies too. The victim restarts with what it synced; the next holder may use it and
                // either survivor. Each quorum recovers from the same post-crash slots, rebuilt for it.
                for lost in 0..3 {
                    let (slots, acked) = crash(victim, boundary, after_write);
                    let up = |i: usize| i != lost;
                    let next = open(&slots, &format!("h2-{lost}"), up);
                    for (i, entry) in acked.iter().enumerate() {
                        assert_eq!(
                            next.log.get(i),
                            Some(entry),
                            "victim {victim}, boundary {boundary}, after write {after_write}, without slot {lost}"
                        );
                    }
                    for i in (0..3).filter(|&i| up(i)) {
                        assert_eq!(
                            read(&slots[i], "k0"),
                            Some(b"k0".to_vec()),
                            "slot {i} serves the recovered overlay"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn a_range_size_reports_its_bytes_and_a_middle_between_them() {
    let store = store();
    for hash in [1u64 << 60, 3 << 60] {
        let key = [b"s/".as_slice(), &hash.to_be_bytes(), b"ns\0x\0claim"].concat();
        store.engine.put(&key, &[0; 1000]).unwrap();
    }
    let size = store.size(0, 0).unwrap();
    assert!(size.bytes > 2000);
    assert!(
        size.middle > 1 << 60 && size.middle <= 3 << 60,
        "{:x}",
        size.middle
    );
    let empty = store.size(4 << 60, 5 << 60).unwrap();
    assert_eq!((empty.bytes, empty.middle), (0, 0));
}

#[test]
fn sizes_are_republished_only_for_new_ranges_or_large_changes() {
    let size = |start, bytes| RangeSize {
        span: Some(Span { start, end: 0 }),
        bytes,
        middle: 0,
        ..Default::default()
    };
    let published = [size(0, 100 << 20)];
    assert!(!worth_publishing(&published, &[size(0, 110 << 20)]));
    assert!(worth_publishing(&published, &[size(0, 120 << 20)]));
    assert!(worth_publishing(&published, &[size(1, 100 << 20)]));
    assert!(worth_publishing(&published, &[]));
    // Small ranges wait for a mebibyte of change.
    assert!(!worth_publishing(&[size(0, 1000)], &[size(0, 3000)]));
    // A range that starts or stops healing gates placement, so it is always published (#77 / B-58).
    let healing = RangeSize {
        healing: true,
        ..size(0, 100 << 20)
    };
    assert!(worth_publishing(&published, &[healing]));
    // Load (#127 / S-19): an eighth and 64 of total change, the first sub-buckets, or flush lag crossing the bound.
    let loaded = |load: Vec<u64>, lag_ms| RangeSize {
        load,
        lag_ms,
        ..size(0, 100 << 20)
    };
    let published = [loaded(vec![1000], 0)];
    assert!(!worth_publishing(&published, &[loaded(vec![1100], 0)]));
    assert!(worth_publishing(&published, &[loaded(vec![1200], 0)]));
    assert!(!worth_publishing(
        &[loaded(vec![10], 0)],
        &[loaded(vec![70], 0)]
    ));
    assert!(worth_publishing(
        &published,
        &[loaded([1000].into_iter().chain([0; 63]).collect(), 0)]
    ));
    assert!(!worth_publishing(
        &published,
        &[loaded(vec![1000], FLUSH_LAG_MS - 1)]
    ));
    assert!(worth_publishing(
        &published,
        &[loaded(vec![1000], FLUSH_LAG_MS)]
    ));
}

/// A full slot refuses new entries, but still learns the commit point for the log it holds, so a flush can truncate it
/// (seed 4 of `tests/sim/tests/volume_cold.rs`: otherwise a lagging slot stays full for good).
#[test]
fn a_full_slot_still_learns_the_commit_point_and_can_be_truncated() {
    let store = Store::new(Arc::new(MemoryEngine::new("volume"))).with_max_unflushed(100);
    let a = host("a");
    claimed(&store, &a, 1);
    let request = |entries: Vec<pb::Entry>, prev_epoch: u64, commit: u64| pb::AppendRequest {
        actor: None,
        holder: Some(a.clone()),
        epoch: 1,
        version: 0,
        prev_epoch,
        entries,
        commit,
    };
    let big = "v".repeat(200);
    store
        .append(
            &actor(),
            &request(vec![entry(1, 1, &[("k", Some(&big))])], 0, 0),
        )
        .unwrap();
    let full = store.append(
        &actor(),
        &request(
            vec![entry(1, 1, &[("k", Some(&big))]), entry(2, 1, &[])],
            0,
            1,
        ),
    );
    assert!(matches!(full, Err(Error::Backpressure)));
    // S3 holds more than this slot knows is committed: it truncates what it can and says it is behind.
    let truncated = store.truncate(&actor(), 5).unwrap();
    assert_eq!(refused(&truncated.answer), Refusal::Behind);
    assert_eq!(slot(&truncated.answer).flushed, 1);
    assert_eq!(store.unflushed(), 0);
    store
        .append(&actor(), &request(vec![entry(2, 1, &[])], 1, 1))
        .unwrap();
}

/// While the node is full, a new epoch may replace an old uncommitted tail with as much or less, but not grow the log.
#[test]
fn a_full_slot_takes_a_replaced_tail_only_if_the_log_does_not_grow() {
    let store = Store::new(Arc::new(MemoryEngine::new("volume"))).with_max_unflushed(100);
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 1);
    let big = "v".repeat(200);
    let tail = vec![entry(1, 1, &[("k", Some(&big))]), entry(2, 1, &[])];
    append(&store, &a, 1, 0, tail, 0);
    claimed(&store, &b, 2);
    let request = |entries: Vec<pb::Entry>| pb::AppendRequest {
        actor: None,
        holder: Some(b.clone()),
        epoch: 2,
        version: 0,
        prev_epoch: 1,
        entries,
        commit: 0,
    };
    let growing = vec![entry(2, 2, &[("k", Some(&big))]), entry(3, 2, &[])];
    let refused = store.append(&actor(), &request(growing));
    assert!(matches!(refused, Err(Error::Backpressure)));
    let same = store
        .append(&actor(), &request(vec![entry(2, 2, &[])]))
        .unwrap();
    assert_eq!(slot(&same.answer).end.unwrap().epoch, 2);
}

/// A maintainer's truncation records what the actor's other slots owe; the record survives a restart, and only the
/// obligation it was raised for settles it.
#[test]
fn owed_truncations_survive_a_restart_until_settled() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    let kept = engine.clone();
    let a = host("a");
    claimed(&store, &a, 1);
    append(&store, &a, 1, 0, vec![entry(1, 1, &[("k", Some("1"))])], 1);
    store.truncate_owing(&actor(), 1).unwrap();
    let restarted = Store::new(engine);
    restarted.recover().unwrap();
    let owed = restarted.owed();
    assert_eq!(owed.len(), 1);
    assert_eq!((owed[0].0.id.as_str(), owed[0].1), (id('c').as_str(), 1));
    // A settle for another point leaves the obligation.
    restarted.settle(&actor(), 7).unwrap();
    assert_eq!(restarted.owed().len(), 1);
    restarted.settle(&actor(), 1).unwrap();
    assert!(restarted.owed().is_empty());
    // The settle's deletion is durable: a second restart finds nothing owed.
    let again = Store::new(kept);
    again.recover().unwrap();
    assert!(again.owed().is_empty());
}

/// A lower truncation leaves a higher obligation in place, in memory and on disk, so settling the lower one keeps it.
#[test]
fn an_owed_truncation_only_rises() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    let a = host("a");
    claimed(&store, &a, 1);
    store.truncate_owing(&actor(), 10).unwrap();
    store.truncate_owing(&actor(), 5).unwrap();
    assert_eq!(store.owed()[0].1, 10);
    store.settle(&actor(), 5).unwrap();
    assert_eq!(store.owed()[0].1, 10);
    let restarted = Store::new(engine);
    restarted.recover().unwrap();
    assert_eq!(restarted.owed()[0].1, 10);
}

fn records(store: &Store) -> Vec<pb::Record> {
    store.records(0, 0, &[], MAX_LIMIT).unwrap().0
}

#[test]
fn a_sealed_range_refuses_reservations_claims_and_appends() {
    let store = store();
    let actor = actor();
    let a = host("a");
    claimed(&store, &a, 1);
    store.seal(0, 0).unwrap();
    assert!(matches!(store.reserve(&actor, 2, 0), Err(Error::Sealed)));
    assert!(matches!(
        store.claim(&actor, &a, 2, 0, |_| false),
        Err(Error::Sealed)
    ));
    let request = pb::AppendRequest {
        holder: Some(a.clone()),
        epoch: 1,
        entries: vec![entry(1, 1, &[])],
        ..Default::default()
    };
    assert!(matches!(store.append(&actor, &request), Err(Error::Sealed)));
    // The seal is durable.
    let reopened = Store::new(store.engine.clone());
    reopened.recover().unwrap();
    assert!(matches!(reopened.reserve(&actor, 2, 0), Err(Error::Sealed)));
}

/// An import keeps a repaired span's slot repaired, so it is woken at 0 until a claim lifts it, also after a restart,
/// though it has no alarm of its own.
#[test]
fn an_import_into_a_repaired_range_stays_due_until_a_claim_lifts_it() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    let actor = actor();
    store.mark_repaired(0, 0).unwrap();
    store.import(&actor, 3, 5, None, 0).unwrap();
    assert_eq!(store.due_alarms(100).unwrap()[0].at_ms, 0);
    let reopened = Store::new(engine);
    reopened.recover().unwrap();
    assert_eq!(reopened.due_alarms(100).unwrap()[0].at_ms, 0);
}

#[test]
fn an_actor_with_no_record_in_a_repaired_range_starts_repaired() {
    let store = store();
    let actor = actor();
    assert!(slot(&store.reserve(&actor, 1, 0).unwrap()).voting);
    store.mark_repaired(0, 0).unwrap();
    assert_eq!(
        refused(&store.reserve(&actor, 2, 0).unwrap()),
        Refusal::None,
        "a record written before the mark keeps its own state"
    );
    let other = Actor::new(&pb::Actor {
        namespace: "ns".into(),
        id: id('d'),
        kind: 0,
    })
    .unwrap();
    assert_eq!(
        refused(&store.reserve(&other, 1, 0).unwrap()),
        Refusal::NotVoting
    );
}

#[test]
fn a_repair_keeps_the_more_advanced_log_and_the_higher_promise_and_reservation() {
    let a = host("a");
    // One peer has the log; the other only a higher reservation.
    let logged = store();
    logged.reserve(&actor(), 1, 0).unwrap();
    claimed(&logged, &a, 1);
    append(
        &logged,
        &a,
        1,
        0,
        vec![entry(1, 1, &[("k", Some("v"))]), entry(2, 1, &[])],
        0,
    );
    let reserved = store();
    reserved.reserve(&actor(), 3, 0).unwrap();
    // A peer that is itself repaired is no voting copy, however far its log goes.
    let repaired = store();
    claimed(&repaired, &a, 5);
    append(&repaired, &a, 5, 0, vec![entry(1, 5, &[])], 0);
    repaired.mark_repaired(0, 0).unwrap();
    let marked = pb::ClaimRecord {
        repaired: true,
        ..repaired.load(&actor()).unwrap()
    };
    repaired
        .engine
        .put(&claim_key(&actor()), &marked.encode_to_vec())
        .unwrap();

    let target = store();
    for source in [&reserved, &logged, &repaired] {
        target.install(&records(source), true).unwrap();
    }
    let claim = target.load(&actor()).unwrap();
    assert_eq!((claim.epoch, claim.holder.as_ref()), (1, Some(&a)));
    // The repaired copy's claim at 5 is the floor: a claim must commit above it before the slot votes.
    assert_eq!(claim.reserved, 5);
    assert!(claim.repaired);
    assert_eq!(end(&claim), pb::LogEnd { seq: 2, epoch: 1 });
    assert_eq!(read(&target, "k"), Some(b"v".to_vec()));
    // A range handoff copies a slot as it is.
    let handed = store();
    handed.install(&records(&reserved), false).unwrap();
    assert!(!handed.load(&actor()).unwrap().repaired);
}

#[test]
fn a_repaired_actor_is_due_at_zero_until_a_newer_claim_lets_its_slot_vote() {
    // An idle actor would otherwise keep a non-voting slot until its next request, and a second lost slot in between
    // leaves it one voter (#77 / B-58).
    let a = host("a");
    let logged = store();
    claimed(&logged, &a, 1);
    append(&logged, &a, 1, 0, vec![entry(1, 1, &[])], 1);
    let target = store();
    target.install(&records(&logged), true).unwrap();
    target.hold(0, 0, 1).unwrap();
    let due = |store: &Store| -> Vec<u64> {
        store
            .due_alarms(1000)
            .unwrap()
            .iter()
            .map(|c| c.at_ms)
            .collect()
    };
    assert_eq!(due(&target), [0]);
    assert!(
        target.size(0, 0).unwrap().healing,
        "placement holds the range"
    );
    let reopened = Store::new(target.engine.clone());
    reopened.recover().unwrap();
    assert_eq!(due(&reopened), [0], "a restart keeps the hint");
    claimed(&reopened, &a, 2);
    let mut commit = 1;
    for seq in 2..=4 {
        commit = seq - 1;
        append(
            &reopened,
            &a,
            2,
            if seq == 2 { 1 } else { 2 },
            vec![entry(seq, 2, &[])],
            commit,
        );
    }
    assert!(
        !reopened.load(&actor()).unwrap().repaired,
        "commit {commit}"
    );
    assert!(due(&reopened).is_empty());
    assert!(!reopened.size(0, 0).unwrap().healing);
}

/// A deleted actor never takes the claim that would lift its repaired mark, so it leaves the alarm index (#77 / B-58).
#[test]
fn a_repaired_deleted_actor_is_not_due() {
    let a = host("a");
    let logged = store();
    claimed(&logged, &a, 1);
    let mut delete = entry(2, 1, &[]);
    delete.kind = EntryKind::Delete as i32;
    append(&logged, &a, 1, 0, vec![entry(1, 1, &[]), delete], 2);
    let target = store();
    target.install(&records(&logged), true).unwrap();
    let claim = target.load(&actor()).unwrap();
    assert!(claim.repaired && claim.deleted.is_some());
    assert!(target.due_alarms(1000).unwrap().is_empty());
    assert!(target.alarms.lock().unwrap().is_empty());
}

/// #282: an owner that lost its disk waits out `HOLD` before it copies. It holds nothing yet, so it is no whole voter
/// that lets the relays replace another owner of the range.
#[test]
fn a_range_without_a_complete_copy_counts_as_healing() {
    let store = store();
    assert!(store.size(0, 0).unwrap().healing);
    store.hold(0, 1 << 63, 1).unwrap();
    assert!(store.size(0, 0).unwrap().healing, "half of it is missing");
    assert!(!store.size(0, 1 << 63).unwrap().healing);
}

/// Sweep seed 133 (#77 / B-58): a range a repair left marked held no actor yet, so it reported nothing healing, and
/// placement replaced another of its owners. Actors first written there later started repaired on two slots.
#[test]
fn a_range_marked_repaired_heals_only_once_the_mark_is_lifted() {
    let store = store();
    store.hold(0, 0, 1).unwrap();
    store.mark_repaired(0, 0).unwrap();
    assert!(store.size(0, 0).unwrap().healing);
    store.unmark_repaired(0, 0).unwrap();
    assert!(!store.size(0, 0).unwrap().healing);
}

/// A copy that finished after the caller confirmed the drops is not forgotten unconfirmed (#77 / B-58).
#[test]
fn a_held_range_the_caller_did_not_confirm_is_not_forgotten() {
    let store = store();
    store.initialize(true).unwrap();
    store.hold(0, 1 << 63, 0).unwrap();
    assert!(store.keep(&[], &[]).is_err());
    assert_eq!(store.held().list(), [(0, 1 << 63)]);
    assert!(store.trusts(0, 0));
    assert_eq!(
        store.keep(&[], &[(0, 1 << 63, 0)]).unwrap(),
        Spans::default()
    );
}

/// Distrust of a forgotten or cleared span survives a restart, and stays on the spans it touched (#85 / B-59).
#[test]
fn untrusted_spans_survive_a_restart() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    store.initialize(true).unwrap();
    store.hold(0, 1 << 62, 0).unwrap();
    store.keep(&[], &[(0, 1 << 62, 0)]).unwrap();
    store.clear(1 << 63, 0).unwrap();
    let restarted = Store::new(engine);
    restarted.recover().unwrap();
    assert!(!restarted.trusts(0, 1 << 62));
    assert!(restarted.trusts(1 << 62, 1 << 63));
    assert!(!restarted.trusts(1 << 63, 0));
}

#[test]
fn a_pushed_set_without_a_held_range_forgets_it_and_clearing_drops_its_records() {
    let store = store();
    let a = host("a");
    claimed(&store, &a, 1);
    store.initialize(true).unwrap();
    store.hold(0, 0, 0).unwrap();
    let held = store.keep(&[(0, 1 << 63, 0)], &[(0, 0, 0)]).unwrap();
    assert_eq!(held.list(), [(0, 1 << 63)]);
    assert!(store.trusts(0, 1 << 63), "a kept span stays trusted");
    assert!(!store.trusts(1 << 63, 0), "a forgotten span is not");
    assert_eq!(store.forgotten(), 1);
    assert_eq!(
        store.keep(&[(0, 0, 0)], &[(0, 0, 0)]).unwrap(),
        held,
        "nothing new is held"
    );
    // A pushed set that gives the range anew, at another generation, forgets the copy.
    assert_eq!(
        store.keep(&[(0, 0, 7)], &[(0, 0, 0)]).unwrap(),
        Spans::default()
    );
    store.hold(0, 0, 7).unwrap();
    store.seal(0, 0).unwrap();
    store.clear(0, 0).unwrap();
    assert!(records(&store).is_empty());
    assert_eq!(store.held(), Spans::default());
    assert_eq!(store.sealed(), Spans::default());
}

/// #259: a host must hear of a seal whatever happened to the node since, so the count outlives the seal and a restart.
#[test]
fn the_seal_count_outlives_the_range_and_a_restart() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    store.seal(0, 10).unwrap();
    store.seal(0, 10).unwrap();
    assert_eq!(store.seals(), 1, "one span was sealed");
    store.clear(0, 10).unwrap();
    let store = Store::new(engine);
    store.recover().unwrap();
    assert_eq!(store.seals(), 1);
    store.seal(10, 20).unwrap();
    assert_eq!(store.seals(), 2);
}

/// #259: the holder may still count the range's old owner, so its new one takes no other claim yet. Other ranges do.
#[tokio::test(start_paused = true)]
async fn a_received_range_counts_as_received_for_one_lease() {
    let store = store();
    let forgotten = store.start_copy(10, 20, 1);
    assert!(store.finish_copy(10, 20, 1, forgotten, true).unwrap());
    assert!(store.received(10) && store.received(19));
    assert!(!store.received(9) && !store.received(20));
    tokio::time::sleep(LEASE).await;
    assert!(!store.received(10));
}

#[test]
fn spans_coalesce_and_cut() {
    let mut spans = Spans::default();
    spans.add(10, 20);
    spans.add(20, 30);
    spans.add(40, 0);
    assert_eq!(spans.list(), [(10, 30), (40, 0)]);
    assert!(spans.covers(12, 30) && !spans.covers(12, 31) && spans.covers(50, 0));
    assert!(spans.contains(u64::MAX) && !spans.contains(35));
    spans.remove(15, 45);
    assert_eq!(spans.list(), [(10, 15), (45, 0)]);
    assert!(spans.overlaps(0, 11) && !spans.overlaps(15, 45));
    assert_eq!(spans.within(12, 50).list(), [(12, 15), (45, 50)]);
}

#[test]
fn copied_log_bytes_count_once_and_a_copy_cut_short_clears_to_zero() {
    let a = host("a");
    let source = store();
    claimed(&source, &a, 1);
    append(
        &source,
        &a,
        1,
        0,
        vec![entry(1, 1, &[("k", Some("v"))]), entry(2, 1, &[])],
        0,
    );
    let logged = source.unflushed();
    assert!(logged > 0);
    let target = store();
    target.install(&records(&source), true).unwrap();
    assert_eq!(target.unflushed(), logged, "counted when installed");
    target.install(&records(&source), true).unwrap();
    assert_eq!(
        target.unflushed(),
        logged,
        "a log no more advanced is not taken"
    );
    target.adopt(0, 0).unwrap();
    assert_eq!(target.unflushed(), logged, "adopting counts nothing again");
    let cut = store();
    cut.install(&records(&source), true).unwrap();
    cut.clear(0, 0).unwrap();
    assert_eq!(
        cut.unflushed(),
        0,
        "a copy cut short and cleared leaves nothing counted"
    );
}

#[test]
fn a_copy_finished_after_a_set_forgot_it_is_not_held_and_reports_forget_nothing() {
    let store = store();
    store.initialize(true).unwrap();
    let forgotten = store.start_copy(0, 0, 3);
    store.keep(&[(0, 0, 4)], &[(0, 0, 0)]).unwrap();
    assert!(!store.finish_copy(0, 0, 3, forgotten, true).unwrap());
    assert!(store.held().list().is_empty());
    // A copy that failed is no longer being made, so a set without it forgets nothing.
    let forgotten = store.start_copy(0, 0, 4);
    assert!(!store.finish_copy(0, 0, 4, forgotten, false).unwrap());
    let before = store.forgotten();
    store.keep(&[], &[(0, 0, 0)]).unwrap();
    assert_eq!(store.forgotten(), before);
    let forgotten = store.start_copy(0, 0, 4);
    assert!(store.finish_copy(0, 0, 4, forgotten, true).unwrap());
    assert_eq!(store.holding(&[(0, 0, 4)]).list(), [(0, 0)]);
    assert!(store.holding(&[(0, 0, 5)]).list().is_empty());
    assert_eq!(
        store.held().list(),
        [(0, 0)],
        "reading a report forgets nothing"
    );
}

/// Two owners that both lost a range's trust this way waited for each other's repair pages for good (#85 / B-59).
#[test]
fn a_hold_that_did_not_go_through_keeps_the_span_trusted_unless_a_copy_began() {
    let store = store();
    store.initialize(true).unwrap();
    store.hold(0, 10, 1).unwrap();
    // A pushed set forgets another span while this one, which needs no copy, is about to be held.
    let forgotten = store.start_copy(10, 20, 1);
    store.keep(&[(10, 20, 1)], &[(0, 10, 0)]).unwrap();
    assert!(!store.finish_copy(10, 20, 1, forgotten, true).unwrap());
    assert!(store.trusts(10, 20));
    assert!(!store.trusts(0, 10), "the forgotten span needs a repair");

    let forgotten = store.start_copy(10, 20, 1);
    store.clear(10, 20).unwrap();
    assert!(!store.finish_copy(10, 20, 1, forgotten, false).unwrap());
    assert!(!store.trusts(10, 20), "a copy cut short is not trusted");
}

#[test]
fn a_span_copied_again_stays_untrusted_when_another_is_forgotten() {
    let store = store();
    store.initialize(true).unwrap();
    store.clear(0, 10).unwrap();
    store.hold(0, 10, 2).unwrap();
    store.hold(10, 20, 1).unwrap();
    store.keep(&[(0, 10, 2)], &[(10, 20, 1)]).unwrap();
    assert!(!store.trusts(0, 10) && !store.trusts(10, 20));
}

#[test]
fn a_sealed_slot_does_not_skip_to_s3() {
    let store = store();
    claimed(&store, &host("a"), 1);
    store.seal(0, 0).unwrap();
    // A second seal of the same span still waits for writes in flight, and the seal refuses the skip.
    store.seal(0, 0).unwrap();
    assert!(matches!(
        store.skip(&actor(), &host("a"), 1, 5, 1, None, None),
        Err(Error::Sealed)
    ));
}

#[test]
fn a_clear_waits_for_writes_already_admitted() {
    let store = store();
    // A write holds the last stripe; the clear takes the stripes in order, so it is waiting once it holds the first.
    let last = store.locks.len() - 1;
    let (done, cleared) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        // Taken inside the scope, so a failed assertion releases it before the clear's thread is joined.
        let admitted = store.locks[last].lock().unwrap();
        s.spawn(|| {
            store.clear(0, 0).unwrap();
            done.send(()).unwrap();
        });
        let mut tries = 0;
        while store.locks[0].try_lock().is_ok() {
            tries += 1;
            assert!(tries < 100_000_000, "the clear never started");
            std::thread::yield_now();
        }
        assert!(
            cleared.try_recv().is_err(),
            "the clear waits while a write holds its stripe"
        );
        drop(admitted);
        cleared
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the clear finishes once the write does");
    });
}

#[test]
fn a_range_mark_with_an_empty_span_is_corruption() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let bad = [5u64.to_be_bytes(), 3u64.to_be_bytes(), 0u64.to_be_bytes()].concat();
    engine.put(HELD, &bad).unwrap();
    assert!(matches!(
        Store::new(engine).recover(),
        Err(Error::Storage(StorageError::Corruption(_)))
    ));
}

#[test]
fn copies_of_the_same_log_keep_the_further_commit_point_in_either_order() {
    let a = host("a");
    let log = vec![entry(1, 1, &[("k", Some("v"))]), entry(2, 1, &[])];
    let at = |commit| {
        let store = store();
        claimed(&store, &a, 1);
        append(&store, &a, 1, 0, log.clone(), commit);
        store
    };
    let (behind, ahead) = (at(0), at(2));
    for order in [[&behind, &ahead], [&ahead, &behind]] {
        let target = store();
        for source in order {
            target.install(&records(source), true).unwrap();
        }
        assert_eq!(target.load(&actor()).unwrap().committed, 2);
        target.adopt(0, 0).unwrap();
        assert_eq!(
            target.dirty(0, 0).len(),
            1,
            "the committed entries wait for a flush"
        );
    }
    // A longer log is taken whole, with its own commit point.
    let longer = store();
    claimed(&longer, &a, 1);
    append(
        &longer,
        &a,
        1,
        0,
        [log.clone(), vec![entry(3, 1, &[])]].concat(),
        1,
    );
    let target = store();
    target.install(&records(&ahead), true).unwrap();
    target.install(&records(&longer), true).unwrap();
    assert_eq!(target.load(&actor()).unwrap().committed, 1);
}

/// S-17: a committed `MOVE` ends the claim like a release, and truncating it leaves `moved` set, so a claimant still
/// learns of it once the entry is gone from the log.
#[test]
fn a_truncated_move_stays_known_and_ends_the_claim() {
    let store = store();
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 1);
    let mut moving = entry(2, 1, &[]);
    moving.kind = EntryKind::Move as i32;
    let answer = append(
        &store,
        &a,
        1,
        0,
        vec![entry(1, 1, &[("k", Some("v"))]), moving],
        2,
    );
    assert_eq!(refused(&answer), Refusal::None);
    assert!(slot(&answer).released, "MOVE ends the claim like a release");
    assert_eq!(slot(&answer).moved, None, "not truncated yet");
    let first = Some(pb::LogEnd { seq: 2, epoch: 1 });
    assert_eq!(
        store.pending(&actor(), u64::MAX).unwrap().unwrap().moved,
        first,
        "a flush carries the MOVE to S3"
    );
    let answer = store.truncate(&actor(), 2).unwrap().answer;
    assert_eq!(slot(&answer).moved, first);
    // A new claimant needs no lease wait and sees where the actor moved; its own MOVE keeps the first one.
    let (answer, _) = store.claim(&actor(), &b, 2, 0, |_| true).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    assert_eq!(slot(&answer).moved, first);
    let mut again = entry(3, 2, &[]);
    again.kind = EntryKind::Move as i32;
    assert_eq!(
        refused(&append(&store, &b, 2, 1, vec![again], 3)),
        Refusal::None
    );
    let answer = store.truncate(&actor(), 3).unwrap().answer;
    assert_eq!(
        slot(&answer).moved,
        first,
        "the first MOVE stays the import point"
    );
}

#[test]
fn flush_budget_selects_complete_entries_and_only_their_alarm_and_move() {
    let store = store();
    let holder = host("a");
    claimed(&store, &holder, 1);
    let first = entry(1, 1, &[("a", Some("one")), ("b", Some("two"))]);
    let mut second = entry(2, 1, &[]);
    second.kind = EntryKind::Move as i32;
    second.alarm = Some(pb::Alarm { at_ms: Some(123) });
    append(&store, &holder, 1, 0, vec![first, second], 2);
    let pending = store.pending(&actor(), 1).unwrap().unwrap();
    assert_eq!(
        pending.through, 1,
        "one atomic entry may exceed the byte budget"
    );
    assert_eq!(
        pending.changes,
        vec![
            (b"a".to_vec(), Some(b"one".to_vec())),
            (b"b".to_vec(), Some(b"two".to_vec()))
        ]
    );
    assert_eq!(pending.alarm, None);
    assert_eq!(pending.moved, None);
    assert!(pending.more);
    store.truncate(&actor(), 1).unwrap();
    let remaining = store.pending(&actor(), 1).unwrap().unwrap();
    assert_eq!(remaining.through, 2);
    assert!(!remaining.more);
    assert_eq!(remaining.alarm, Some(123));
    assert_eq!(remaining.moved, Some(pb::LogEnd { seq: 2, epoch: 1 }));
}

/// S-17: an import starts the actor at the given point on a slot that holds nothing of it, is idempotent, and is
/// refused on a slot holding other state; a claim then goes above its epoch.
#[test]
fn an_import_starts_an_empty_slot_at_the_moved_point() {
    let store = store();
    assert_eq!(
        refused(&store.unimported(&actor()).unwrap().unwrap()),
        Refusal::NotImported
    );
    // An ending of a claim still in flight leaves the slot importable (#124 / S-16).
    store.end_lease(&actor(), &host("a"), 4).unwrap();
    let answer = store.import(&actor(), 3, 7, Some(99), 1).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    let s = slot(&answer);
    assert_eq!(
        (s.epoch, s.flushed, s.committed, s.flushed_epoch),
        (3, 7, 7, 3)
    );
    assert_eq!(s.end, Some(pb::LogEnd { seq: 7, epoch: 3 }));
    assert_eq!(s.flushed_alarm_ms, Some(99));
    assert!(store.unimported(&actor()).unwrap().is_none());
    // The same import again is a no-op; another one is refused.
    assert_eq!(
        refused(&store.import(&actor(), 3, 7, Some(99), 1).unwrap()),
        Refusal::None
    );
    assert_eq!(
        refused(&store.import(&actor(), 3, 8, None, 1).unwrap()),
        Refusal::StaleEpoch
    );
    let (answer, _) = store.claim(&actor(), &host("a"), 3, 1, |_| true).unwrap();
    assert_eq!(
        refused(&answer),
        Refusal::StaleEpoch,
        "a claim goes above the MOVE's epoch"
    );
    let (answer, _) = store.claim(&actor(), &host("a"), 4, 1, |_| true).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    // After the claim moved the slot on, the same import is still acknowledged and changes nothing; the same point with
    // another alarm is refused.
    let answer = store.import(&actor(), 3, 7, Some(99), 1).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    assert_eq!(
        slot(&answer).epoch,
        4,
        "a repeated import leaves the live state"
    );
    assert_eq!(
        refused(&store.import(&actor(), 3, 7, None, 1).unwrap()),
        Refusal::StaleEpoch
    );

    let other = Store::new(Arc::new(MemoryEngine::new("volume")));
    claimed(&other, &host("a"), 1);
    assert_eq!(
        refused(&other.import(&actor(), 3, 7, None, 1).unwrap()),
        Refusal::StaleEpoch,
        "a slot holding a claim is never imported"
    );
}

/// S-17: a slot that skips to S3 past the first `MOVE` keeps it from S3's meta, so a later `MOVE` truncated there never
/// becomes its import point.
#[test]
fn a_skip_past_the_first_move_keeps_it() {
    let store = store();
    let a = host("a");
    claimed(&store, &a, 2);
    let first = Some(pb::LogEnd { seq: 4, epoch: 1 });
    let skipped = store
        .skip(&actor(), &a, 2, 5, 2, None, first)
        .unwrap()
        .unwrap();
    assert_eq!(slot(&skipped.answer).moved, first);
    let mut again = entry(6, 2, &[]);
    again.kind = EntryKind::Move as i32;
    assert_eq!(
        refused(&append(&store, &a, 2, 2, vec![again], 6)),
        Refusal::None
    );
    let answer = store.truncate(&actor(), 6).unwrap().answer;
    assert_eq!(slot(&answer).moved, first);
}

fn delete(seq: u64, epoch: u64) -> pb::Entry {
    pb::Entry {
        kind: EntryKind::Delete as i32,
        ..entry(seq, epoch, &[])
    }
}

/// Every refusal a tombstone gives: reservations, claims, appends, reads, scans and the recovery log.
fn assert_buried(store: &Store, holder: &pb::Holder) {
    let actor = actor();
    assert_eq!(
        refused(&store.reserve(&actor, 9, 0).unwrap()),
        Refusal::Deleted
    );
    let (answer, _) = store.claim(&actor, holder, 9, 0, |_| false).unwrap();
    assert_eq!(refused(&answer), Refusal::Deleted);
    assert_eq!(
        refused(&append(store, holder, 1, 0, vec![entry(1, 1, &[])], 0)),
        Refusal::Deleted
    );
    let (answer, values, _) = store.read(&actor, &[b"k".to_vec()], 0).unwrap();
    assert_eq!((refused(&answer), values.len()), (Refusal::Deleted, 0));
    assert_eq!(
        refused(&store.scan(&actor, b"", 10, 0).unwrap().0),
        Refusal::Deleted
    );
    assert_eq!(
        refused(&store.log(&actor, holder, 1, 0, 10).unwrap().0),
        Refusal::Deleted
    );
    assert_eq!(
        refused(&store.import(&actor, 1, 1, None, 0).unwrap()),
        Refusal::Deleted
    );
}

/// S-05b: a slot that learns its DELETE committed keeps only the claim as a tombstone, in one batch: no log, overlay,
/// alarm or flush state is left, and every later request is refused.
#[test]
fn a_committed_delete_leaves_only_a_tombstone_that_refuses_everything() {
    let store = store();
    let a = host("a");
    claimed(&store, &a, 1);
    let mut first = entry(1, 1, &[("k", Some("v"))]);
    first.alarm = Some(pb::Alarm { at_ms: Some(5000) });
    let answer = append(&store, &a, 1, 0, vec![first, delete(2, 1)], 1);
    assert_eq!(refused(&answer), Refusal::None);
    assert!(
        slot(&answer).released,
        "DELETE ends the claim like a release"
    );
    assert_eq!(slot(&answer).deleted, None, "not known committed yet");
    assert_eq!(read(&store, "k"), Some(b"v".to_vec()));
    assert!(
        store
            .engine
            .scan(&KeyRange::prefix(*b"alarm/"))
            .unwrap()
            .next()
            .is_some()
    );
    assert!(store.unflushed() > 0);

    // The commit point reaches the DELETE with the next append.
    let answer = append(&store, &a, 1, 1, vec![delete(2, 1)], 2);
    assert_eq!(refused(&answer), Refusal::Deleted);
    assert_eq!(slot(&answer).deleted, Some(pb::LogEnd { seq: 2, epoch: 1 }));
    let claim = store.load(&actor()).unwrap();
    assert_eq!(
        claim.deleted_at_ms, 1002,
        "the grace period starts at the DELETE's committed_at"
    );
    assert_eq!((claim.alarm_ms, claim.deleting), (None, None));
    let kept: Vec<_> = records(&store).into_iter().map(|r| r.key).collect();
    assert_eq!(kept, vec![claim_key(&actor())], "only the tombstone stays");
    assert!(
        store
            .engine
            .scan(&KeyRange::prefix(*b"alarm/"))
            .unwrap()
            .next()
            .is_none()
    );
    assert_eq!(store.unflushed(), 0);
    assert!(store.dirty(0, 0).is_empty());
    assert_eq!(store.pending(&actor(), u64::MAX).unwrap(), None);
    assert_buried(&store, &a);
    // A restart finds no flush work in a tombstone.
    let engine = store.engine.clone();
    let restarted = Store::new(engine);
    restarted.recover().unwrap();
    assert!(restarted.dirty(0, 0).is_empty());
    assert_buried(&restarted, &host("b"));
}

/// A DELETE that never committed is an old epoch's tail like any other: a newer claim truncates it.
#[test]
fn an_uncommitted_delete_is_truncated_with_an_old_tail() {
    let store = store();
    let (a, b) = (host("a"), host("b"));
    claimed(&store, &a, 1);
    append(
        &store,
        &a,
        1,
        0,
        vec![entry(1, 1, &[("k", Some("v"))]), delete(2, 1)],
        1,
    );
    claimed(&store, &b, 2);
    let answer = append(&store, &b, 2, 1, vec![entry(2, 2, &[])], 2);
    assert_eq!(refused(&answer), Refusal::None);
    let claim = store.load(&actor()).unwrap();
    assert_eq!((claim.deleting, claim.deleted), (None, None));
    assert_eq!(read(&store, "k"), Some(b"v".to_vec()));
}

/// S-05b with S-06: a repair or a handoff copies a tombstone over any log, even from a repaired slot, keeping the higher
/// promise; and a copy whose commit point reaches the kept log's DELETE buries it.
#[test]
fn a_repair_copies_a_tombstone_and_a_copied_commit_point_can_bury() {
    let a = host("a");
    let buried = store();
    claimed(&buried, &a, 1);
    append(&buried, &a, 1, 0, vec![delete(1, 1)], 0);
    append(&buried, &a, 1, 0, vec![delete(1, 1)], 1);
    buried.mark_repaired(0, 0).unwrap();
    let marked = pb::ClaimRecord {
        repaired: true,
        ..buried.load(&actor()).unwrap()
    };
    buried
        .engine
        .put(&claim_key(&actor()), &marked.encode_to_vec())
        .unwrap();

    for repair in [true, false] {
        // A slot with a longer log and a higher promise of its own.
        let target = store();
        claimed(&target, &a, 3);
        append(
            &target,
            &a,
            3,
            0,
            vec![entry(1, 3, &[("k", Some("v"))]), entry(2, 3, &[])],
            2,
        );
        target.install(&records(&buried), repair).unwrap();
        let claim = target.load(&actor()).unwrap();
        assert_eq!(claim.deleted, Some(pb::LogEnd { seq: 1, epoch: 1 }));
        assert_eq!(claim.epoch, 3, "the higher promise stays");
        assert_eq!(records(&target).len(), 1);
        assert_eq!(target.unflushed(), 0);
        assert_buried(&target, &a);
    }

    // The same log on both slots: the copy knows the DELETE committed, the slot here does not.
    let knows = store();
    claimed(&knows, &a, 1);
    append(&knows, &a, 1, 0, vec![entry(1, 1, &[]), delete(2, 1)], 1);
    let target = store();
    claimed(&target, &a, 1);
    append(&target, &a, 1, 0, vec![entry(1, 1, &[]), delete(2, 1)], 1);
    let committed = pb::ClaimRecord {
        committed: 2,
        ..knows.load(&actor()).unwrap()
    };
    knows
        .engine
        .put(&claim_key(&actor()), &committed.encode_to_vec())
        .unwrap();
    target.install(&records(&knows), true).unwrap();
    assert_eq!(
        target.load(&actor()).unwrap().deleted,
        Some(pb::LogEnd { seq: 2, epoch: 1 })
    );
    assert_buried(&target, &a);
}

fn close(store: &Store, namespace: &str) {
    let namespace = namespace.to_owned();
    store
        .close(&[pb::Closed {
            namespace,
            at_ms: 5000,
        }])
        .unwrap();
}

/// Every page of a pass, two actors at a time. Returns the change in overlay bytes.
fn erase_all(store: &Store) -> i64 {
    let (overlay, failed) = erase_most(store);
    assert!(!failed);
    overlay
}

/// [`erase_all`], and whether an object failed.
fn erase_most(store: &Store) -> (i64, bool) {
    let (mut overlay, mut failed) = (0, false);
    let mut from = Some(Vec::new());
    while let Some(at) = from {
        let page = store.erase(&at, 2);
        overlay += page.overlay;
        failed |= page.failed.is_some();
        from = page.next;
    }
    (overlay, failed)
}

fn of(namespace: &str, c: char, kind: Kind) -> Actor {
    let wire = pb::Actor {
        namespace: namespace.into(),
        id: id(c),
        kind: kind as i32,
    };
    Actor::new(&wire).unwrap()
}

/// Claims `actor` at epoch 1 and commits one entry with an alarm.
fn written(store: &Store, actor: &Actor) {
    let (answer, _) = store.claim(actor, &host("h1"), 1, 0, |_| false).unwrap();
    assert_eq!(refused(&answer), Refusal::None);
    let entry = pb::Entry {
        alarm: Some(pb::Alarm { at_ms: Some(1) }),
        ..entry(1, 1, &[("k", Some("v"))])
    };
    let request = pb::AppendRequest {
        holder: Some(host("h1")),
        epoch: 1,
        entries: vec![entry],
        commit: 1,
        ..Default::default()
    };
    let answer = store.append(actor, &request).unwrap().answer;
    assert_eq!(refused(&answer), Refusal::None);
}

/// #245: from its mark on, every object of a closed namespace is refused everywhere, one never seen included, also after
/// a restart. The erase pass leaves an ordinary tombstone of each, and touches no other namespace.
#[test]
fn a_closed_namespace_refuses_and_erases_only_its_objects() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    let other = of("other", 'd', Kind::Do);
    written(&store, &actor());
    written(&store, &other);
    store
        .import(&of("ns", 'e', Kind::Do), 1, 3, Some(1), 0)
        .unwrap();
    assert!(!store.erase_due());
    assert_eq!(store.due_alarms(10).unwrap().len(), 3);
    close(&store, "ns");

    for store in [&store, &{
        let restarted = Store::new(engine.clone());
        restarted.recover().unwrap();
        restarted
    }] {
        assert_buried(store, &host("h1"));
        let unseen = of("ns", 'f', Kind::Do);
        assert_eq!(
            refused(&store.reserve(&unseen, 9, 0).unwrap()),
            Refusal::Deleted
        );
        let imported = store.import(&unseen, 1, 1, None, 0).unwrap();
        assert_eq!(refused(&imported), Refusal::Deleted);
        let due = store.due_alarms(10).unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].actor.namespace, "other");
        assert!(store.erase_due(), "a pass is due");
        assert!(!store.erase_due());
    }

    erase_all(&store);
    // A tombstone alone is left of each, and it expires from when the namespace was closed.
    let left = store
        .engine
        .scan(&KeyRange::prefix(actor().prefix))
        .unwrap();
    assert_eq!(left.count(), 1);
    assert!(store.expired(0, 0, 5000, 9).unwrap().is_empty());
    assert_eq!(store.expired(0, 0, 5001, 9).unwrap().len(), 2);
    assert_eq!(store.expired(0, 0, 5001, 1).unwrap().len(), 1);
    assert_eq!(
        refused(&store.reserve(&other, 2, 0).unwrap()),
        Refusal::None
    );
    let (_, values, _) = store.read(&other, &[b"k".to_vec()], 1).unwrap();
    assert_eq!(values[0].value.as_deref(), Some(b"v".as_slice()));
}

/// Slot keys carry no kind, so a D1 database, KV namespace, queue or cron actor may have a closed namespace's ID. It keeps
/// its data, and a slot that only took a refused call to it as a Durable Object keeps serving it.
#[test]
fn closing_a_namespace_spares_actors_of_other_kinds_with_its_id() {
    let store = store();
    let kinds = [Kind::D1, Kind::Queue, Kind::Cron, Kind::Workflow, Kind::Kv];
    for (kind, c) in kinds.into_iter().zip('g'..) {
        written(&store, &of("ns", c, kind));
    }
    let misnamed = of("ns", 'c', Kind::Do);
    store.reserve(&misnamed, 1, 0).unwrap();
    store
        .end_lease(&of("ns", 'f', Kind::Kv), &host("h1"), 3)
        .unwrap();
    close(&store, "ns");
    erase_all(&store);
    assert!(store.expired(0, 0, u64::MAX, 99).unwrap().is_empty());
    assert_eq!(store.due_alarms(10).unwrap().len(), kinds.len());
    for (kind, c) in kinds.into_iter().zip('g'..) {
        let actor = of("ns", c, kind);
        assert_eq!(
            refused(&store.reserve(&actor, 2, 0).unwrap()),
            Refusal::None
        );
    }
    assert_eq!(
        refused(&store.reserve(&misnamed, 2, 0).unwrap()),
        Refusal::Deleted
    );
    let kv = of("ns", 'c', Kind::Kv);
    assert_eq!(refused(&store.reserve(&kv, 2, 0).unwrap()), Refusal::None);
}

/// A flush that was under way when the namespace closed truncates the object's log without writing the mark into its
/// claim: the erase pass still finds the object, and S3's copy of it is purged.
#[test]
fn a_flush_across_a_close_hides_no_object_from_the_erase_pass() {
    let store = store();
    written(&store, &actor());
    close(&store, "ns");
    assert_eq!(
        store.pending(&actor(), 1 << 20).unwrap().unwrap().through,
        1
    );
    store.truncate_owing(&actor(), 1).unwrap();
    assert!(store.expired(0, 0, u64::MAX, 9).unwrap().is_empty());
    erase_all(&store);
    // The flush can also end after the pass: the tombstone then owes the other slots nothing.
    store.truncate_owing(&actor(), 1).unwrap();
    assert_eq!(records(&store).len(), 1);
    assert_eq!(store.expired(0, 0, u64::MAX, 9).unwrap().len(), 1);
    assert_eq!(store.unflushed(), 0);
    assert!(store.dirty(0, 0).is_empty() && store.owed().is_empty());
}

/// A claim that does not decode stops neither the erasure of the objects after it nor, in an open namespace, the pass.
/// What was erased is off the overlay.
#[test]
fn an_object_that_fails_does_not_hold_up_the_others() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    let damage = |actor: &Actor| {
        let mut batch = WriteBatch::default();
        batch.put(claim_key(actor), vec![0xff]);
        engine.write(batch).unwrap();
    };
    damage(&of("open", 'b', Kind::Do));
    for c in ['c', 'd', 'e'] {
        written(&store, &of("ns", c, Kind::Do));
    }
    assert_eq!(erase_all(&store), 0);
    close(&store, "ns");
    let size = |c| {
        let data = [of("ns", c, Kind::Do).prefix, b"data/".to_vec()].concat();
        let records = engine.scan(&KeyRange::prefix(data)).unwrap();
        let sizes = records.map(|r| r.map(|(key, value)| (key.len() + value.len()) as i64));
        sizes.sum::<Result<i64, _>>().unwrap()
    };
    assert!(size('d') > 0);
    damage(&of("ns", 'c', Kind::Do));
    // A record the engine cannot read ends the pass, but what the page erased before it still counts.
    let first = size('d');
    engine.corrupt(&claim_key(&of("ns", 'e', Kind::Do)));
    let page = store.erase(&[], 9);
    assert_eq!((page.overlay, page.next), (-first, None));
    assert!(page.failed.is_some());
    damage(&of("ns", 'e', Kind::Do));
    assert_eq!(erase_most(&store), (0, true));
    assert_eq!(store.expired(0, 0, u64::MAX, 9).unwrap().len(), 1);
}

/// Marks outlive the clearing of a range, and a range copied later has its objects erased too.
#[test]
fn a_range_copied_after_a_close_is_erased_too() {
    let source = store();
    written(&source, &actor());
    let store = store();
    close(&store, "ns");
    assert!(store.erase_due());
    erase_all(&store);
    store.clear(0, 0).unwrap();
    let forgotten = store.start_copy(0, 0, 1);
    store.install(&records(&source), false).unwrap();
    store.adopt(0, 0).unwrap();
    assert!(store.finish_copy(0, 0, 1, forgotten, true).unwrap());
    assert_buried(&store, &host("h1"));
    assert!(store.erase_due());
    erase_all(&store);
    assert_eq!(store.expired(0, 0, u64::MAX, 9).unwrap().len(), 1);
    assert_eq!(
        store.closed_after("", 9),
        (
            vec![pb::Closed {
                namespace: "ns".into(),
                at_ms: 5000
            }],
            false
        )
    );
}

/// A node has settled one lease after its mark, and names it to hosts for two. A second close changes neither, so two
/// deletes at once both wait; a restart starts both over, as the node cannot know what it told whom.
#[tokio::test(start_paused = true)]
async fn a_closed_namespace_settles_after_a_lease() {
    let engine = Arc::new(MemoryEngine::new("volume"));
    let store = Store::new(engine.clone());
    assert!(!store.settled("ns"));
    close(&store, "ns");
    tokio::time::sleep(LEASE / 2).await;
    close(&store, "ns");
    assert!(!store.settled("ns"));
    tokio::time::sleep(LEASE / 2).await;
    assert!(store.settled("ns"));
    assert_eq!(store.recently_closed(), ["ns"]);
    tokio::time::sleep(LEASE).await;
    assert!(store.settled("ns") && store.recently_closed().is_empty());
    let restarted = Store::new(engine);
    restarted.recover().unwrap();
    assert!(!restarted.settled("ns"));
    assert_eq!(restarted.recently_closed(), ["ns"]);
}

/// Objects of one namespace expire at one time: a range finds its own among them, in order, a page at a time.
#[test]
fn a_range_finds_its_expired_objects_among_those_of_others() {
    let store = store();
    for c in 'b'..='m' {
        written(&store, &of("ns", c, Kind::Do));
    }
    close(&store, "ns");
    erase_all(&store);
    let hash = |c| of("ns", c, Kind::Do).hash;
    let found: Vec<_> = store.expired(hash('e'), hash('h'), 5001, 9).unwrap();
    let ids: Vec<_> = found.into_iter().map(|(actor, _)| actor.id).collect();
    assert_eq!(ids, [id('e'), id('f'), id('g')]);
    assert_eq!(store.expired(hash('e'), 0, 5001, 2).unwrap().len(), 2);
}

/// How long an erase pass takes on RocksDB, and what it does to other tenants' appends (#245). `SETTINGS` is
/// `{objects of the deleted namespace} {of others} {others with a log of 5000 entries}`. Run with `--release --ignored
/// --nocapture`.
#[cfg(not(madsim))]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement, not a check"]
#[allow(clippy::disallowed_methods)] // Real threads, time and files are what it measures.
async fn measure_an_erase_pass() {
    const LONG: u64 = 5000;
    let settings = std::env::var("SETTINGS").unwrap_or("100000 100000 100".into());
    let settings: Vec<usize> = (settings.split(' ')).map(|n| n.parse().unwrap()).collect();
    let [closed, open, long] = settings[..] else {
        panic!("three numbers");
    };
    let nth = |namespace: &str, i: usize| {
        let digits: String = (0..5)
            .map(|d| b"abcdefghijklmnopqrstuvwxyz234567"[(i >> (5 * d)) & 31] as char)
            .collect();
        let wire = pb::Actor {
            namespace: namespace.into(),
            id: format!("eu_{digits}{}a", "c".repeat(20)),
            kind: Kind::Do as i32,
        };
        Actor::new(&wire).unwrap()
    };
    let value = "v".repeat(100);
    let append = |store: &Store, actor: &Actor, first: u64, last: u64| {
        let request = pb::AppendRequest {
            holder: Some(host("h1")),
            epoch: 1,
            prev_epoch: u64::from(first > 1),
            entries: (first..=last)
                .map(|seq| entry(seq, 1, &[("k", Some(&value))]))
                .collect(),
            commit: last,
            ..Default::default()
        };
        let answer = store.append(actor, &request).unwrap().answer;
        assert_eq!(refused(&answer), Refusal::None);
    };
    let dir = std::env::temp_dir().join(format!("bedrock-erase-{}", bedrock_lib::uuid()));
    let engine = bedrock_lib::storage::open_local(&dir, "volume").unwrap();
    let store = Arc::new(Store::new(engine).with_max_unflushed(u64::MAX));
    // Built in memory and copied a thousand actors at a time, as each append would wait for the disk.
    let actors: Vec<(Actor, u64)> = (0..closed)
        .map(|i| (nth("closed", i), 1))
        .chain((0..open).map(|i| (nth("open", i), if i < long { LONG } else { 1 })))
        .collect();
    for some in actors.chunks(1000) {
        let memory = self::store();
        for (actor, entries) in some {
            memory.claim(actor, &host("h1"), 1, 0, |_| false).unwrap();
            append(&memory, actor, 1, *entries);
        }
        let mut batch = WriteBatch::default();
        for item in memory.engine.scan(&span(0, 0)).unwrap() {
            let (key, value) = item.unwrap();
            batch.put(key, value);
        }
        store.commit(batch).unwrap();
    }
    store.recover().unwrap();
    println!("{closed} objects to erase, {open} others, {long} of them with {LONG} entries");

    // Eight other actors append an entry every 10 ms.
    let writers = |until: Arc<std::sync::atomic::AtomicBool>, first: usize| {
        let tasks: Vec<_> = (first..first + 8)
            .map(|i| {
                let (store, actor, until) = (store.clone(), nth("open", long + i), until.clone());
                let value = value.clone();
                std::thread::spawn(move || {
                    let mut took = Vec::new();
                    for seq in 2.. {
                        if until.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        let request = pb::AppendRequest {
                            holder: Some(host("h1")),
                            epoch: 1,
                            prev_epoch: 1,
                            entries: vec![entry(seq, 1, &[("k", Some(&value))])],
                            commit: seq,
                            ..Default::default()
                        };
                        let began = std::time::Instant::now();
                        let answer = store.append(&actor, &request).unwrap().answer;
                        assert_eq!(refused(&answer), Refusal::None);
                        took.push(began.elapsed());
                        // Or a long pass outlasts the entries an actor may have unflushed.
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    took
                })
            })
            .collect();
        move |label: &str| {
            until.store(true, std::sync::atomic::Ordering::Relaxed);
            let mut took: Vec<_> = tasks.into_iter().flat_map(|t| t.join().unwrap()).collect();
            took.sort();
            let at = |share: f64| took[((took.len() - 1) as f64 * share) as usize];
            println!(
                "{label}: {} appends, p50 {:?}, p99 {:?}, p99.9 {:?}, max {:?}",
                took.len(),
                at(0.5),
                at(0.99),
                at(0.999),
                at(1.0)
            );
        }
    };
    let finish = writers(Arc::default(), 0);
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    finish("without a pass");
    let mut first = 8;
    // The second pass finds nothing left to erase: what a delete costs a node that holds few of its objects.
    for label in ["erasing", "finding nothing"] {
        let finish = writers(Arc::default(), first);
        first += 8;
        let began = std::time::Instant::now();
        close(
            &store,
            if label == "erasing" {
                "closed"
            } else {
                "empty"
            },
        );
        assert!(store.erase_due());
        assert!(crate::erase_pass(&store, &Default::default()).await);
        let took = began.elapsed();
        finish(label);
        println!("{label}: the pass took {took:?}");
    }
    assert_eq!(
        store.expired(0, 0, u64::MAX, closed + 1).unwrap().len(),
        closed
    );
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
