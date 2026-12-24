use super::*;
use crate::placement::{Owner, State};
use crate::storage::memory::MemoryEngine;

#[tokio::test]
async fn stop_joins_the_task_before_local_storage_can_be_replaced() {
    let (started, ready) = tokio::sync::oneshot::channel();
    let (held, mut released) = tokio::sync::oneshot::channel::<()>();
    let session = Session {
        progress: Arc::default(),
        changes: Arc::new(Watched::new(0)),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(async move {
            let _held = held;
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        }),
        member: None,
        reports: Default::default(),
    };
    ready.await.unwrap();
    session.stop().await;
    assert_eq!(
        released.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    );
}

#[tokio::test]
async fn drain_returns_once_the_draining_task_has_finished() {
    let session = Session {
        progress: Arc::default(),
        changes: Arc::new(Watched::new(0)),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(async {}),
        member: Some(Arc::new(Watched::new(pb::Member::default()))),
        reports: Default::default(),
    };
    // Polling the finished task again would panic.
    session.drain().await;
}

#[tokio::test]
async fn storage_health_is_announced_and_quarantined_scopes_do_not_block_readiness() {
    let member = Arc::new(Watched::new(pb::Member {
        datasets: vec!["auth".into(), "quicksilver".into()],
        ..Default::default()
    }));
    let progress = Progress {
        connected: true,
        scopes: BTreeMap::from([
            (("auth".into(), "users".into(), None), (0, None, false)),
            (
                ("quicksilver".into(), "routes".into(), None),
                (5, Some(5), true),
            ),
        ]),
        error: None,
        ..Default::default()
    };
    let session = Session {
        progress: Arc::new(Mutex::new(progress)),
        changes: Arc::new(Watched::new(0)),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(async {}),
        member: Some(member.clone()),
        reports: Default::default(),
    };
    let quarantined = BTreeSet::from(["auth".to_string(), "cdn".to_string()]);
    // A dataset the member never announced is dropped, or the relay would refuse the update.
    session.set_unhealthy(&quarantined, &BTreeMap::new());
    assert_eq!(member.get().unhealthy, ["auth"]);
    assert!(!session.ready());
    assert!(session.ready_except(&quarantined));
    session.set_unhealthy(&BTreeSet::new(), &BTreeMap::new());
    assert!(member.get().unhealthy.is_empty());
}

fn target(engine: Arc<MemoryEngine>) -> Target {
    Target {
        selection: Selection {
            dataset: "auth".into(),
            namespace: "users".into(),
        },
        engine,
        prefix: b"users\0".to_vec(),
        span: None,
    }
}

/// The consumer of namespace `users` in a range of `auth`.
fn ranged(engine: Arc<dyn StorageEngine>, range: (u64, u64)) -> Consumer {
    let group = Target {
        selection: Selection {
            dataset: "auth".into(),
            namespace: String::new(),
        },
        engine,
        prefix: Vec::new(),
        span: Some(range),
    };
    Consumer::in_range(&group, "users", range).unwrap()
}

/// [`ranged`] once it recovered the namespace while nothing was written to it.
fn recovered(engine: Arc<dyn StorageEngine>, range: (u64, u64)) -> Consumer {
    let mut consumer = ranged(engine, range);
    recover_empty(&mut consumer);
    consumer
}

fn recover_empty(consumer: &mut Consumer) {
    let (dataset, namespace, range) = consumer.scope();
    let mut baseline = bootstrap(0, vec![]);
    baseline.checksum = bootstrap_digest(&dataset, &namespace, 0, baseline.committed_at)
        .finalize()
        .to_vec();
    let mut confirmed = self::range(0, true);
    (baseline.span, confirmed.span) = (span(range), span(range));
    (baseline.dataset, confirmed.dataset) = (dataset.clone(), dataset);
    (baseline.namespace, confirmed.namespace) = (namespace.clone(), namespace);
    assert!(consumer.bootstrap(baseline).unwrap());
    consumer.range(&confirmed).unwrap();
    assert!(consumer.validated());
}

/// Exactly the hash of `key` in `users`.
fn only(key: &[u8]) -> (u64, u64) {
    let hash = hash_of("auth", "users", key);
    (hash, hash + 1)
}

fn stored_at(key: &[u8]) -> Vec<u8> {
    l2_key(hash_of("auth", "users", key), "users", key)
}

fn in_range<T>(mut frame: T, range: (u64, u64), set: impl FnOnce(&mut T, Option<pb::Span>)) -> T {
    set(&mut frame, span(Some(range)));
    frame
}

fn event(sequence: u64, key: &[u8], value: Option<&[u8]>) -> pb::Event {
    pb::Event {
        dataset: "auth".into(),
        namespace: "users".into(),
        stream: "auth-0".into(),
        sequence,
        epoch: 1,
        committed_at: 700,
        key: key.to_vec(),
        value: value.map(<[u8]>::to_vec),
        changes: Vec::new(),
    }
}

fn delivery(from: u64, through: u64, events: Vec<pb::Event>) -> pb::Delivery {
    pb::Delivery {
        dataset: "auth".into(),
        namespace: "users".into(),
        from,
        through,
        events: events
            .into_iter()
            .map(|event| event.encode_to_vec().into())
            .collect(),
        span: None,
        ..Default::default()
    }
}

fn bootstrap(boundary: u64, entries: Vec<(&[u8], &[u8])>) -> pb::Bootstrap {
    let mut digest = bootstrap_digest("auth", "users", boundary, 700);
    let entries = entries
        .into_iter()
        .map(|(key, value)| {
            for part in [key, value] {
                digest.update((part.len() as u64).to_be_bytes());
                digest.update(part);
            }
            pb::StateEntry {
                key: key.to_vec(),
                value: value.to_vec(),
            }
        })
        .collect();
    pb::Bootstrap {
        dataset: "auth".into(),
        namespace: "users".into(),
        boundary,
        committed_at: 700,
        begin: true,
        end: true,
        entries,
        checksum: digest.finalize().to_vec(),
        span: None,
        ..Default::default()
    }
}

#[test]
fn range_coverage_commits_empty_intervals_and_resumes_only_its_scope() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let range = only(b"k");
    let set = |d: &mut pb::Delivery, s| d.span = s;
    let mut consumer = recovered(engine.clone(), range);
    assert!(
        consumer
            .delivery(in_range(
                delivery(1, 5, vec![event(3, b"k", Some(b"v"))]),
                range,
                set
            ))
            .unwrap()
    );
    assert_eq!(consumer.applied, 5);
    assert_eq!(engine.get(&stored_at(b"k")).unwrap(), Some(b"v".to_vec()));
    assert!(
        consumer
            .delivery(in_range(delivery(6, 9, vec![]), range, set))
            .unwrap()
    );
    assert_eq!(engine.revision(&consumer.revision).unwrap(), Some(9));
    let resumed = ranged(engine.clone(), range);
    assert_eq!(resumed.applied, 9);
    assert!(!resumed.recover);
    let widened = ranged(engine, (range.0, 0));
    assert_eq!(widened.applied, 0);
    assert!(widened.recover);
}

#[test]
fn a_range_consumer_marks_its_namespace_so_a_restart_resumes_it() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let range = only(b"k");
    let mut consumer = recovered(engine.clone(), range);
    consumer
        .delivery(in_range(delivery(1, 2, vec![]), range, |d, s| d.span = s))
        .unwrap();
    let group = Target {
        selection: Selection {
            dataset: "auth".into(),
            namespace: String::new(),
        },
        engine,
        prefix: Vec::new(),
        span: Some(range),
    };
    let resumed = Consumer::resumed(&group, range).unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(
        resumed[0].scope(),
        ("auth".into(), "users".into(), Some(range))
    );
    assert_eq!(resumed[0].applied, 2);
    assert_eq!(resumed[0].resume(), 3);
    assert!(Consumer::resumed(&group, (range.0, 0)).unwrap().is_empty());
}

#[test]
fn restart_ignores_inactive_and_other_dataset_markers_but_rejects_corrupt_active_markers() {
    let engine = MemoryEngine::new("ranges");
    let mut batch = WriteBatch::default();
    batch
        .set_revision(marker_prefix("auth", (10, 20)) + "users", 1)
        .set_revision(marker_prefix("auth", (10, 20)) + "admins", 1)
        .set_revision(marker_prefix("auth", (20, 0)) + "retired", 0)
        .set_revision("relay:range:cdn:malformed", 1)
        .set_revision("relay:range:auth:malformed", 0);
    engine.write(batch).unwrap();
    assert_eq!(held(&engine, "auth").unwrap(), BTreeSet::from([(10, 20)]));

    let mut batch = WriteBatch::default();
    batch.set_revision("relay:range:auth:malformed", 1);
    engine.write(batch).unwrap();
    assert_eq!(
        held(&engine, "auth").unwrap_err().code(),
        tonic::Code::DataLoss
    );
}

#[test]
fn gap_and_malformed_delivery_never_advance_or_partially_apply() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    assert!(
        !consumer
            .delivery(delivery(2, 2, vec![event(2, b"gap", Some(b"v"))]))
            .unwrap()
    );
    assert!(engine.get(b"users\0gap").unwrap().is_none());
    let mut wrong = event(2, b"wrong", Some(b"v"));
    wrong.namespace = "other".into();
    assert!(
        consumer
            .delivery(delivery(1, 2, vec![event(1, b"k", Some(b"v")), wrong]))
            .is_err()
    );
    assert!(engine.get(b"users\0k").unwrap().is_none());
    assert_eq!(consumer.applied, 0);
    assert!(
        consumer
            .delivery(delivery(1, 2, vec![event(1, b"k", Some(b"v"))]))
            .is_err()
    );
    assert!(
        consumer
            .delivery(delivery(1, 1, vec![event(1, b"k", Some(b"v"))]))
            .unwrap()
    );
    assert!(
        consumer
            .delivery(delivery(2, 2, vec![event(2, b"k", None)]))
            .unwrap()
    );
    assert!(engine.get(b"users\0k").unwrap().is_none());
    assert_eq!(engine.revision(&consumer.revision).unwrap(), Some(2));
}

#[test]
fn duplicate_coverage_does_not_reapply_old_values() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    consumer
        .delivery(delivery(1, 1, vec![event(1, b"k", Some(b"first"))]))
        .unwrap();
    consumer
        .delivery(delivery(2, 2, vec![event(2, b"k", Some(b"second"))]))
        .unwrap();
    consumer
        .delivery(delivery(1, 1, vec![event(1, b"k", Some(b"first"))]))
        .unwrap();
    assert_eq!(engine.get(b"users\0k").unwrap(), Some(b"second".to_vec()));
}

#[test]
fn range_delivery_rejects_keys_outside_it_even_in_an_old_interval() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let range = only(b"k");
    let set = |d: &mut pb::Delivery, s| d.span = s;
    let mut consumer = recovered(engine, range);
    consumer
        .delivery(in_range(delivery(1, 1, vec![]), range, set))
        .unwrap();
    assert!(
        consumer
            .delivery(in_range(
                delivery(1, 1, vec![event(1, b"other", Some(b"v"))]),
                range,
                set
            ))
            .is_err()
    );
    assert!(
        consumer.delivery(delivery(2, 2, vec![])).is_err(),
        "a whole-namespace frame is another stream"
    );
    assert_eq!(consumer.applied, 1);
}

#[test]
fn customer_kv_is_not_a_pushed_selection() {
    let mut kv = target(Arc::new(MemoryEngine::new("auth")));
    kv.selection.dataset = "kv".into();
    assert!(Consumer::new(kv).is_err());
}

#[test]
fn corrupt_or_unsorted_bootstrap_leaves_data_and_revision_untouched() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    consumer
        .delivery(delivery(1, 1, vec![event(1, b"old", Some(b"value"))]))
        .unwrap();
    let mut corrupt = bootstrap(9, vec![(b"new", b"value")]);
    corrupt.checksum[0] ^= 1;
    assert!(consumer.bootstrap(corrupt).is_err());
    assert_eq!(engine.get(b"users\0old").unwrap(), Some(b"value".to_vec()));
    assert_eq!(engine.revision(&consumer.revision).unwrap(), Some(1));
    assert!(engine.get(b"users\0new").unwrap().is_none());
    assert!(
        consumer
            .bootstrap(bootstrap(9, vec![(b"z", b"v"), (b"a", b"v")]))
            .is_err()
    );
    assert_eq!(engine.revision(&consumer.revision).unwrap(), Some(1));
}

#[test]
fn bootstrap_replaces_only_selected_scope_and_commits_its_boundary() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    engine.put(b"users\0old", b"stale").unwrap();
    engine.put(b"elsewhere\0old", b"unrelated").unwrap();
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    assert!(consumer.recover);
    assert!(
        consumer
            .bootstrap(bootstrap(9, vec![(b"new", b"value")]))
            .unwrap()
    );
    assert!(engine.get(b"users\0old").unwrap().is_none());
    assert_eq!(engine.get(b"users\0new").unwrap(), Some(b"value".to_vec()));
    assert_eq!(
        engine.get(b"elsewhere\0old").unwrap(),
        Some(b"unrelated".to_vec())
    );
    assert_eq!(engine.revision(&consumer.revision).unwrap(), Some(9));
    assert!(!consumer.recover);
    assert!(
        consumer
            .delivery(delivery(10, 10, vec![event(10, b"new", None)]))
            .unwrap()
    );
}

#[test]
fn bootstrap_header_is_checksummed_and_chunks_are_invisible_until_end() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    let complete = bootstrap(9, vec![(b"k", b"v")]);
    let begin = pb::Bootstrap {
        end: false,
        checksum: vec![],
        ..complete.clone()
    };
    assert!(!consumer.bootstrap(begin).unwrap());
    assert!(engine.get(b"users\0k").unwrap().is_none());
    assert_eq!(engine.revision(&consumer.revision).unwrap(), None);
    let end = pb::Bootstrap {
        begin: false,
        entries: vec![],
        ..complete
    };
    assert!(consumer.bootstrap(end).unwrap());
    assert_eq!(engine.get(b"users\0k").unwrap(), Some(b"v".to_vec()));
    let mut changed = bootstrap(10, vec![(b"k", b"changed")]);
    changed.committed_at += 1;
    assert!(consumer.bootstrap(changed).is_err());
    assert_eq!(engine.get(b"users\0k").unwrap(), Some(b"v".to_vec()));
}

#[test]
fn range_change_bootstraps_before_reusing_progress_and_preserves_keys_outside_it() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let whole = (0, 0);
    let first = only(b"first");
    assert_ne!(first, only(b"second"));
    let mut original = recovered(engine.clone(), whole);
    original
        .delivery(in_range(
            delivery(
                1,
                2,
                vec![
                    event(1, b"first", Some(b"old")),
                    event(2, b"second", Some(b"keep")),
                ],
            ),
            whole,
            |d, s| d.span = s,
        ))
        .unwrap();
    let mut narrowed = ranged(engine.clone(), first);
    assert!(narrowed.recover);
    assert_eq!(narrowed.resume(), 0);
    assert!(matches!(
        narrowed.request().kind,
        Some(pb::relay_request::Kind::Recover(pb::Recover {
            follow: Some(pb::Follow {
                from: 0,
                span: Some(_),
                ..
            }),
            ..
        }))
    ));
    assert!(
        narrowed
            .delivery(in_range(delivery(1, 5, vec![]), first, |d, s| d.span = s))
            .is_err()
    );
    narrowed
        .bootstrap(in_range(
            bootstrap(9, vec![(b"first", b"new")]),
            first,
            |b, s| b.span = s,
        ))
        .unwrap();
    assert_eq!(
        engine.get(&stored_at(b"first")).unwrap(),
        Some(b"new".to_vec())
    );
    assert_eq!(
        engine.get(&stored_at(b"second")).unwrap(),
        Some(b"keep".to_vec())
    );
}

#[test]
fn range_bootstrap_preserves_other_namespaces_in_the_same_span() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let whole = (0, 0);
    let users_old = stored_at(b"old");
    let admins_old = l2_key(hash_of("auth", "admins", b"old"), "admins", b"old");
    engine.put(&users_old, b"stale").unwrap();
    engine.put(&admins_old, b"keep").unwrap();
    let mut consumer = ranged(engine.clone(), whole);
    assert!(consumer.recover);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"new", b"value")]),
            whole,
            |b, s| b.span = s,
        ))
        .unwrap();
    assert_eq!(engine.get(&users_old).unwrap(), None);
    assert_eq!(
        engine.get(&stored_at(b"new")).unwrap(),
        Some(b"value".to_vec())
    );
    assert_eq!(engine.get(&admins_old).unwrap(), Some(b"keep".to_vec()));
    assert_eq!(engine.revision(&consumer.revision).unwrap(), Some(9));
}

#[test]
fn splitting_unconfirmed_coverage_requires_the_kept_range_to_recover() {
    let data = Arc::new(MemoryEngine::new("auth"));
    let whole = (0, 0);
    let kept = only(b"k");
    let mut consumer = ranged(data.clone(), whole);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            whole,
            |b, s| b.span = s,
        ))
        .unwrap();
    assert!(!consumer.validated());

    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut consumers = BTreeMap::from([(consumer.scope(), consumer)]);
    let mut pushed = Pushed {
        groups: Groups::from([(("auth".into(), whole), engine.clone())]),
        ranged: BTreeMap::from([("auth".into(), engine.clone())]),
        me: None,
        pending: BTreeMap::new(),
        retired: BTreeSet::new(),
        merges: BTreeMap::new(),
        holdings: BTreeMap::new(),
        applied: BTreeMap::new(),
        reports: Default::default(),
    };
    let progress = Mutex::new(Progress::default());
    let changes = Watched::new(0);
    let change = ranges::Change {
        held: whole,
        kept: vec![kept],
        dropped: vec![(0, kept.0), (kept.1, 0)],
    };
    let owners = vec![Owner {
        node: "other".into(),
        state: State::Ready,
    }];
    let directory = BTreeMap::from([(0, owners)]);
    let requests = narrow(
        "auth",
        &engine,
        ranges::confirm(Some(&directory), "me", &change, &Default::default()).unwrap(),
        &mut consumers,
        &mut pushed,
        &progress,
        &changes,
    )
    .unwrap();
    match requests.as_slice() {
        [
            pb::relay_request::Kind::Unfollow(_),
            pb::relay_request::Kind::Follow(follow),
        ] => {
            assert_eq!(
                follow.from_namespaces,
                BTreeMap::from([("keys".into(), 0), ("users".into(), 0)])
            );
        }
        other => panic!("expected unfollow and recovery follow, got {other:?}"),
    }
    let replacement = &consumers[&("auth".into(), "users".into(), Some(kept))];
    assert!(!replacement.validated());
    assert_eq!(replacement.resume(), 0);
    assert_eq!(data.get(&stored_at(b"k")).unwrap(), Some(b"value".to_vec()));
    // Found by the simulation (#25 / B-23): the data stays, so a restart has to know the part is held or a revoke misses it.
    assert_eq!(held(data.as_ref(), "auth").unwrap(), BTreeSet::from([kept]));
    let mut resumed = Consumer::resumed(&replacement.target, kept).unwrap();
    // The split opened the dataset's own namespace in the part too.
    resumed.retain(|consumer| consumer.target.selection.namespace == "users");
    assert!(!resumed[0].validated());
    assert_eq!(resumed[0].resume(), 0);
}

fn range(head: u64, recovered: bool) -> pb::ReplayRange {
    pb::ReplayRange {
        dataset: "auth".into(),
        namespace: "users".into(),
        first: 0,
        last: 0,
        head,
        recovered,
        span: None,
        ..Default::default()
    }
}

#[tokio::test]
async fn installed_bootstrap_and_tail_wait_for_source_confirmation_before_reads_are_ready() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    assert!(
        consumer
            .bootstrap(bootstrap(9, vec![(b"k", b"v")]))
            .unwrap()
    );
    assert_eq!(engine.get(b"users\0k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(engine.revision(&consumer.revision).unwrap(), Some(9));
    assert_eq!(
        engine.revision(&consumer.pending_confirmation).unwrap(),
        Some(1)
    );
    assert!(consumer.awaiting_confirmation);
    assert!(!consumer.validated());
    consumer.range(&range(9, false)).unwrap();
    assert!(
        !consumer.validated(),
        "ordinary range cannot confirm recovery"
    );
    consumer.range(&range(10, true)).unwrap();
    assert!(
        !consumer.validated(),
        "confirmation beyond committed coverage cannot satisfy readiness"
    );
    let scope = consumer.scope();
    let progress = Arc::new(Mutex::new(Progress {
        connected: true,
        scopes: BTreeMap::from([(scope.clone(), (9, Some(10), consumer.validated()))]),
        error: None,
        ..Default::default()
    }));
    let changes = Arc::new(Watched::new(0));
    let session = Session {
        progress: progress.clone(),
        changes: changes.clone(),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(std::future::pending()),
        member: None,
        reports: Default::default(),
    };
    assert!(!session.ready());
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            session.wait_for("auth", "users", 9)
        )
        .await
        .is_err()
    );
    consumer
        .delivery(delivery(10, 10, vec![event(10, b"k", Some(b"tail"))]))
        .unwrap();
    assert!(!consumer.validated());
    consumer.range(&range(10, true)).unwrap();
    assert!(consumer.validated());
    assert_eq!(
        engine.revision(&consumer.pending_confirmation).unwrap(),
        None
    );
    changed(&progress, &changes, |state| {
        state
            .scopes
            .insert(scope, (10, Some(10), consumer.validated()));
    });
    assert!(session.ready());
    tokio::time::timeout(
        Duration::from_millis(1),
        session.wait_for("auth", "users", 10),
    )
    .await
    .unwrap();
    let reopened = Consumer::new(target(engine)).unwrap();
    assert!(reopened.validated());
}

#[test]
fn missing_confirmation_forces_fresh_recovery_after_disconnect_or_process_restart() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    consumer
        .bootstrap(bootstrap(9, vec![(b"k", b"v")]))
        .unwrap();
    consumer.reconnect();
    assert!(!consumer.validated());
    assert!(matches!(
        consumer.request().kind,
        Some(pb::relay_request::Kind::Recover(pb::Recover {
            follow: Some(pb::Follow { from: 0, .. }),
            ..
        }))
    ));
    consumer.range(&range(9, false)).unwrap();
    consumer.range(&range(9, true)).unwrap();
    assert!(
        !consumer.validated(),
        "reconnect requires a fresh bootstrap before confirming"
    );
    let mut reopened = Consumer::new(target(engine)).unwrap();
    assert!(reopened.awaiting_confirmation);
    assert!(reopened.recover);
    assert!(!reopened.validated());
    reopened.range(&range(9, true)).unwrap();
    assert!(!reopened.validated());
    reopened
        .bootstrap(bootstrap(9, vec![(b"k", b"fresh")]))
        .unwrap();
    reopened.range(&range(9, true)).unwrap();
    assert!(reopened.validated());
}

#[test]
fn early_confirmation_never_confirms_an_incomplete_bootstrap() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine)).unwrap();
    let complete = bootstrap(0, vec![]);
    consumer
        .bootstrap(pb::Bootstrap {
            end: false,
            checksum: vec![],
            ..complete.clone()
        })
        .unwrap();
    consumer.range(&range(0, true)).unwrap();
    assert!(!consumer.validated());
    consumer
        .bootstrap(pb::Bootstrap {
            begin: false,
            ..complete
        })
        .unwrap();
    assert!(!consumer.validated());
    consumer.range(&range(0, false)).unwrap();
    assert!(!consumer.validated());
    consumer.range(&range(0, true)).unwrap();
    assert!(consumer.validated());
}

#[tokio::test]
async fn scoped_remote_error_keeps_other_dataset_delivering_and_minimum_reads_available() {
    let mut auth = Consumer::new(target(Arc::new(MemoryEngine::new("auth")))).unwrap();
    let healthy_engine = Arc::new(MemoryEngine::new("quicksilver"));
    let mut healthy_target = target(healthy_engine.clone());
    healthy_target.selection.dataset = "quicksilver".into();
    let mut healthy = Consumer::new(healthy_target).unwrap();
    let mut intake = Intake::default();
    let auth_scope = auth.scope();
    let healthy_scope = healthy.scope();
    let failed = intake
        .apply(
            &auth_scope,
            &mut auth,
            Action::Error(pb::RelayError {
                dataset: "auth".into(),
                namespace: "users".into(),
                code: tonic::Code::Unavailable as u32,
                detail: "auth storage unavailable".into(),
                span: None,
            }),
        )
        .unwrap();
    assert!(failed.error.is_some());
    assert!(!auth.validated());
    let mut event = event(1, b"k", Some(b"configuration"));
    event.dataset = "quicksilver".into();
    let mut batch = delivery(1, 1, vec![event]);
    batch.dataset = "quicksilver".into();
    assert!(
        intake
            .apply(&healthy_scope, &mut healthy, Action::Delivery(batch))
            .unwrap()
            .acknowledge
    );
    assert_eq!(
        healthy_engine.get(b"users\0k").unwrap(),
        Some(b"configuration".to_vec())
    );
    let progress = Arc::new(Mutex::new(Progress {
        connected: true,
        scopes: BTreeMap::from([
            (auth_scope.clone(), (0, Some(1), auth.validated())),
            (healthy_scope, (1, Some(1), healthy.validated())),
        ]),
        error: failed.error,
        ..Default::default()
    }));
    let session = Session {
        progress,
        changes: Arc::new(Watched::new(0)),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(std::future::pending()),
        member: None,
        reports: Default::default(),
    };
    assert!(!session.ready());
    assert!(session.error().is_some());
    tokio::time::timeout(
        Duration::from_millis(1),
        session.wait_for("quicksilver", "users", 1),
    )
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1),
            session.wait_for("auth", "users", 0)
        )
        .await
        .is_err()
    );

    // Each queued recovery is sent once: nothing restarts it while its bootstrap is in progress.
    let consumers = BTreeMap::from([(auth_scope.clone(), auth)]);
    assert_eq!(
        intake.due(&consumers, later()),
        std::slice::from_ref(&auth_scope)
    );
    let mut auth = consumers.into_values().next().unwrap();
    assert!(matches!(
        auth.request().kind,
        Some(pb::relay_request::Kind::Recover(pb::Recover {
            follow: Some(pb::Follow { from: 0, .. }),
            ..
        }))
    ));
    let complete = bootstrap(1, vec![(b"k", b"recovered")]);
    intake
        .apply(
            &auth_scope,
            &mut auth,
            Action::Bootstrap(pb::Bootstrap {
                end: false,
                checksum: vec![],
                ..complete.clone()
            }),
        )
        .unwrap();
    assert!(intake.next_retry().is_none());
    assert!(auth.bootstrap.is_some());
    assert!(
        intake
            .apply(
                &auth_scope,
                &mut auth,
                Action::Bootstrap(pb::Bootstrap {
                    begin: false,
                    entries: vec![],
                    ..complete
                })
            )
            .unwrap()
            .acknowledge
    );
    intake
        .apply(&auth_scope, &mut auth, Action::Range(range(1, true)))
        .unwrap();
    assert!(auth.validated());
    assert!(intake.failed.is_empty());
    assert!(
        intake.retries.is_empty(),
        "the next failure starts at the shortest delay"
    );
}

#[tokio::test]
async fn a_quarantined_scope_asks_for_no_recovery_until_its_rebuild() {
    let health = crate::health::storage::StorageHealth::new(&crate::admin::Admin::new());
    let engine = health.wrap_replication("auth", "engine", Arc::new(MemoryEngine::new("auth")));
    let mut consumer = Consumer::new(Target {
        engine,
        ..target(Arc::new(MemoryEngine::new("unused")))
    })
    .unwrap();
    let scope = consumer.scope();
    let mut intake = Intake::default();
    intake.fail(&scope, &mut consumer, Status::unavailable("busy"));
    let mut consumers = BTreeMap::from([(scope.clone(), consumer)]);
    assert_eq!(
        intake.due(&consumers, later()),
        std::slice::from_ref(&scope),
        "a healthy engine retries"
    );

    let damage = crate::storage::StorageError::Corruption(crate::storage::ErrorContext {
        engine: "memory",
        instance: "auth".into(),
        file: None,
        partition: None,
        detail: "damaged".into(),
    });
    health.report("auth", "engine", &damage);
    let failed = consumers.get_mut(&scope).unwrap();
    intake.fail(&scope, failed, Status::internal("quarantined"));
    assert!(intake.due(&consumers, later()).is_empty());
    assert!(
        intake.due(&consumers, later()).is_empty(),
        "it keeps waiting"
    );

    // Starting the rebuild requests again by itself; a request that then fails retries as usual.
    assert!(health.rebuilding("auth", "engine"));
    assert_eq!(intake.due(&consumers, later() + intake::RETRY), [scope]);
}

/// A range revoked and assigned again at once still gets frames of its first stream. They must not end the session (#225).
#[test]
fn a_new_range_drains_the_frames_of_its_earlier_stream() {
    let range = (0, 0);
    let mut consumer = ranged(Arc::new(MemoryEngine::new("auth")), range);
    let late = in_range(delivery(5, 5, vec![]), range, |d, s| d.span = s);
    let effect = Intake::default()
        .apply(&consumer.scope(), &mut consumer, Action::Delivery(late))
        .unwrap();
    assert!(!effect.acknowledge && !effect.refollow && effect.error.is_none());
    assert_eq!((consumer.validated(), consumer.resume()), (false, 0));
    recover_empty(&mut consumer);
}

/// #103 / B-62: once a quarantine is narrowed, a range scope outside it retries at once and one inside it waits.
#[tokio::test]
async fn only_scopes_in_a_narrowed_quarantine_wait_to_retry() {
    const HALF: u64 = 1 << 63;
    let health = crate::health::storage::StorageHealth::new(&crate::admin::Admin::new());
    let engine = health.wrap_replication("auth", "engine", Arc::new(MemoryEngine::new("auth")));
    let mut intake = Intake::default();
    let mut consumers = BTreeMap::new();
    for range in [(0, HALF), (HALF, 0)] {
        let mut consumer = ranged(engine.clone(), range);
        let scope = consumer.scope();
        intake.fail(&scope, &mut consumer, Status::unavailable("busy"));
        consumers.insert(scope, consumer);
    }
    let damage = crate::storage::StorageError::Corruption(crate::storage::ErrorContext {
        engine: "memory",
        instance: "auth".into(),
        file: None,
        partition: None,
        detail: "damaged".into(),
    });
    health.report("auth", "engine", &damage);
    assert!(health.rebuilding("auth", "engine"));
    assert!(health.narrow("auth", "engine", vec![(0, HALF)]));
    assert!(health.rebuild_failed("auth", "engine"));
    let due = intake.due(&consumers, later());
    assert_eq!(due.len(), 1);
    assert!(
        due.iter().all(|scope| scope.2 == Some((HALF, 0))),
        "{due:?}"
    );
}

#[tokio::test]
async fn local_storage_error_is_scoped_but_malformed_drain_coverage_is_still_fatal() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let whole = (0, 0);
    engine.put(&stored_at(b"broken"), b"old").unwrap();
    let mut consumer = ranged(engine.clone(), whole);
    engine.corrupt(&stored_at(b"broken"));
    let scope = consumer.scope();
    let mut intake = Intake::default();
    let effect = intake
        .apply(
            &scope,
            &mut consumer,
            Action::Bootstrap(in_range(bootstrap(9, vec![(b"k", b"v")]), whole, |b, s| {
                b.span = s
            })),
        )
        .unwrap();
    assert!(
        effect
            .error
            .unwrap()
            .metadata()
            .get("bedrock-local-error")
            .is_some()
    );
    assert!(!consumer.validated());
    assert!(intake.retries.contains_key(&scope));
    assert!(
        intake
            .apply(
                &scope,
                &mut consumer,
                Action::Delivery(in_range(
                    delivery(1, 1, vec![event(1, b"k", Some(b"old-stream"))]),
                    whole,
                    |d, s| d.span = s
                ))
            )
            .is_ok()
    );
    assert_eq!(
        consumer.applied, 0,
        "drained data must not advance a failed scope"
    );
    let malformed = in_range(delivery(2, 1, vec![]), whole, |d, s| d.span = s);
    assert!(
        intake
            .apply(&scope, &mut consumer, Action::Delivery(malformed))
            .is_err()
    );
}

/// Node `n1`'s membership view in cell `c1`, with `quicksilver` directory entries `(start, [(node, state)])`.
fn view(applied: u64, entries: &[(u64, &[(&str, pb::range::owner::State)])]) -> Consumer {
    let engine = Arc::new(MemoryEngine::new("membership"));
    for (start, owners) in entries {
        let range = pb::Range {
            owners: owners
                .iter()
                .map(|(node, state)| pb::range::Owner {
                    generation: 0,
                    node_id: (*node).into(),
                    state: *state as i32,
                })
                .collect(),
        };
        let key = format!("quicksilver.c1\0range/quicksilver/{start:016x}");
        engine.put(key.as_bytes(), &range.encode_to_vec()).unwrap();
    }
    let mut consumer = Consumer::new(Target {
        selection: Selection {
            dataset: "membership".into(),
            namespace: "quicksilver.c1".into(),
        },
        engine,
        prefix: b"quicksilver.c1\0".to_vec(),
        span: None,
    })
    .unwrap();
    // A validated view at `applied`, as if its subscription had installed these entries.
    consumer.recover = false;
    consumer.applied = applied;
    consumer
}

fn pushed_ranges(revision: u64, spans: &[(u64, u64)]) -> pb::Ranges {
    pb::Ranges {
        generations: Vec::new(),
        dataset: "quicksilver".into(),
        revision,
        spans: spans
            .iter()
            .map(|&(start, end)| pb::Span { start, end })
            .collect(),
    }
}

#[tokio::test]
async fn unreadable_held_ranges_refuse_the_set_without_stopping_other_datasets() {
    use crate::storage::sim::{Access, Fault, SimEngine};
    use pb::relay_request::Kind;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let whole = (0, 0);
    let marker = marker_prefix("auth", whole) + "users";
    // Quarantine and both narrowing reads are isolated; malformed persisted state remains fatal.
    for (fail_at, marker, expected_error, spans, range) in [
        (None, marker.clone(), None, Vec::new(), whole),
        (Some(1), marker.clone(), None, Vec::new(), whole),
        (Some(2), marker.clone(), None, Vec::new(), whole),
        (
            Some(1),
            marker,
            None,
            vec![(0, 1 << 63), (1 << 63, 0)],
            whole,
        ),
        // A refused cut also blocks a merged range's bootstrap over the unreadable part.
        (
            Some(0),
            marker_prefix("auth", (0, 1 << 62)) + "users",
            None,
            vec![(1, 0)],
            (0, 1 << 62),
        ),
        (
            Some(1),
            marker_prefix("auth", (0, 1 << 62)) + "users",
            None,
            vec![(1, 0)],
            (0, 1 << 62),
        ),
        (
            Some(usize::MAX),
            "relay:range:auth:broken".into(),
            Some(tonic::Code::DataLoss),
            Vec::new(),
            whole,
        ),
        (
            Some(usize::MAX),
            marker_prefix("auth", whole) + "bad\0name",
            Some(tonic::Code::InvalidArgument),
            Vec::new(),
            whole,
        ),
    ] {
        let reads = Arc::new(AtomicUsize::new(usize::MAX / 2));
        let observed = reads.clone();
        let data = Arc::new(SimEngine::new(
            "auth",
            Arc::new(move |access| {
                (access == Access::Read && Some(observed.fetch_add(1, Ordering::SeqCst)) == fail_at)
                    .then_some(Fault::Unavailable)
            }),
            None,
            false,
        ));
        data.put(&stored_at(b"k"), b"value").unwrap();
        let mut batch = WriteBatch::default();
        batch.set_revision(marker, 1);
        data.write(batch).unwrap();
        let health = crate::health::storage::StorageHealth::new(&crate::admin::Admin::new());
        let engine = health.wrap_replication("auth", "engine", data.clone());
        let me: Scope = ("membership".into(), "quicksilver.c1".into(), None);
        let membership = view(7, &[]);
        let moved = pb::Range {
            owners: vec![pb::range::Owner {
                generation: 0,
                node_id: "other".into(),
                state: pb::range::owner::State::Ready as i32,
            }],
        };
        membership
            .target
            .engine
            .put(
                b"quicksilver.c1\0range/auth/0000000000000000",
                &moved.encode_to_vec(),
            )
            .unwrap();
        let mut consumers = BTreeMap::from([(me.clone(), membership)]);
        let mut pushed = revoke_state(&engine, range);
        if range != whole {
            let other = (range.1, 1 << 63);
            pushed.groups.insert(("auth".into(), other), engine.clone());
            pushed.merges.insert(
                "auth".into(),
                vec![ranges::Merge {
                    into: (range.0, other.1),
                    parts: vec![range, other],
                }],
            );
        }
        pushed.me = Some(("n1".into(), me));
        pushed.ranged.insert(
            "quicksilver".into(),
            Arc::new(MemoryEngine::new("quicksilver")),
        );
        pushed.pending.insert(
            "auth".into(),
            pb::Ranges {
                generations: Vec::new(),
                dataset: "auth".into(),
                ..pushed_ranges(7, &spans)
            },
        );
        pushed
            .pending
            .insert("quicksilver".into(), pushed_ranges(7, &[whole]));
        if fail_at.is_none() {
            health.report(
                "auth",
                "engine",
                &crate::storage::StorageError::Corruption(crate::storage::ErrorContext {
                    engine: "memory",
                    instance: "auth".into(),
                    file: None,
                    partition: None,
                    detail: "damaged".into(),
                }),
            );
        }
        reads.store(0, Ordering::SeqCst);
        let (tx, mut rx) = mpsc::channel(8);
        let result = settle(
            &tx,
            &mut consumers,
            &mut pushed,
            &Mutex::new(Progress::default()),
            &Watched::new(0),
        )
        .await;
        if let Some(code) = expected_error {
            assert_eq!(result.unwrap_err().code(), code);
            assert!(rx.try_recv().is_err());
            continue;
        }
        result.unwrap();

        match rx.try_recv().unwrap().kind.unwrap() {
            Kind::Ranges(ack) => {
                assert_eq!(ack.dataset, "auth");
                let dropped = if range == whole || fail_at == Some(0) {
                    whole
                } else {
                    (0, 1)
                };
                assert_eq!(ack.refused, [span(Some(dropped)).unwrap()]);
                assert!(!ack.reason.is_empty());
            }
            other => panic!("expected a refusing acknowledgement, got {other:?}"),
        }
        assert!(matches!(
            rx.try_recv().unwrap().kind,
            Some(Kind::Follow(follow)) if follow.dataset == "quicksilver"
        ));
        assert!(matches!(
            rx.try_recv().unwrap().kind,
            Some(Kind::Ranges(ack)) if ack.dataset == "quicksilver" && ack.refused.is_empty()
        ));
        assert!(rx.try_recv().is_err());
        assert!(pushed.groups.contains_key(&("auth".into(), range)));
        assert!(!pushed.retired.contains(&("auth".into(), range)));
        assert!(pushed.merges.get("auth").is_none_or(Vec::is_empty));
        assert_eq!(data.get(&stored_at(b"k")).unwrap(), Some(b"value".to_vec()));
        assert_eq!(
            held(data.as_ref(), "auth").unwrap(),
            BTreeSet::from([range])
        );
    }
}

#[tokio::test]
async fn pushed_revokes_wait_for_the_view_are_refused_unless_it_confirms_then_drop_and_keep_coverage()
 {
    use pb::range::owner::State::{Leaving, Ready};
    use pb::relay_request::Kind;
    const HALF: u64 = 1 << 63;
    let whole = (0, 0);
    let data = Arc::new(MemoryEngine::new("quicksilver"));
    let group = Target {
        selection: Selection {
            dataset: "quicksilver".into(),
            namespace: String::new(),
        },
        engine: data.clone(),
        prefix: Vec::new(),
        span: Some(whole),
    };
    let mut site = Consumer::in_range(&group, "site", whole).unwrap();
    recover_empty(&mut site);
    let key = |high: bool| {
        (0u8..)
            .map(|i| vec![b'k', i])
            .find(|k| (hash_of("quicksilver", "site", k) >= HALF) == high)
            .unwrap()
    };
    let (low, high) = (key(false), key(true));
    let mut low_event = event(7, &low, Some(b"low"));
    let mut high_event = event(6, &high, Some(b"high"));
    for e in [&mut high_event, &mut low_event] {
        e.dataset = "quicksilver".into();
        e.namespace = "site".into();
    }
    let mut batch = in_range(
        delivery(1, 7, vec![high_event, low_event]),
        whole,
        |d, s| d.span = s,
    );
    batch.dataset = "quicksilver".into();
    batch.namespace = "site".into();
    site.delivery(batch).unwrap();
    let stored = |key: &[u8]| {
        data.get(&l2_key(hash_of("quicksilver", "site", key), "site", key))
            .unwrap()
    };

    let me: Scope = ("membership".into(), "quicksilver.c1".into(), None);
    let mut consumers = BTreeMap::from([(site.scope(), site)]);
    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut pushed = Pushed {
        groups: Groups::from([(("quicksilver".into(), whole), engine.clone())]),
        ranged: BTreeMap::from([("quicksilver".into(), engine)]),
        me: Some(("n1".into(), me.clone())),
        pending: BTreeMap::new(),
        retired: BTreeSet::new(),
        merges: BTreeMap::new(),
        holdings: BTreeMap::new(),
        applied: BTreeMap::new(),
        reports: Default::default(),
    };
    let progress = Mutex::new(Progress::default());
    let changes = Watched::new(0);
    let (tx, mut rx) = mpsc::channel::<pb::RelayRequest>(16);
    let mut sent = || {
        let mut out = Vec::new();
        while let Ok(request) = rx.try_recv() {
            out.push(request.kind.unwrap());
        }
        out
    };

    // The view has not reached the pushed revision: nothing happens yet.
    consumers.insert(me.clone(), view(5, &[(0, &[("n1", Ready)])]));
    pushed
        .pending
        .insert("quicksilver".into(), pushed_ranges(6, &[(0, HALF)]));
    settle(&tx, &mut consumers, &mut pushed, &progress, &changes)
        .await
        .unwrap();
    assert!(sent().is_empty());
    assert_eq!(pushed.pending.len(), 1);

    // The view lists the node as leaving the dropped half: refused, reported, data kept.
    let leaving: &[(&str, pb::range::owner::State)] = &[("n1", Leaving), ("n2", Ready)];
    consumers.insert(
        me.clone(),
        view(6, &[(0, &[("n1", Ready)]), (HALF, leaving)]),
    );
    settle(&tx, &mut consumers, &mut pushed, &progress, &changes)
        .await
        .unwrap();
    match sent().as_slice() {
        [Kind::Ranges(ack)] => {
            assert_eq!(ack.revision, 6);
            assert_eq!(
                ack.refused,
                [pb::Span {
                    start: HALF,
                    end: 0
                }]
            );
            assert!(ack.reason.contains("still an owner"), "{}", ack.reason);
        }
        other => panic!("expected a refusing acknowledgement, got {other:?}"),
    }
    assert_eq!(stored(&high), Some(b"high".to_vec()));
    assert!(pushed.groups.contains_key(&("quicksilver".into(), whole)));

    // Once the view confirms it, the dropped half is deleted and the kept half keeps its coverage.
    let moved: &[(&str, pb::range::owner::State)] = &[("n2", Ready)];
    consumers.insert(me.clone(), view(7, &[(0, &[("n1", Ready)]), (HALF, moved)]));
    pushed
        .pending
        .insert("quicksilver".into(), pushed_ranges(7, &[(0, HALF)]));
    settle(&tx, &mut consumers, &mut pushed, &progress, &changes)
        .await
        .unwrap();
    match sent().as_slice() {
        [
            Kind::Unfollow(unfollow),
            Kind::Follow(follow),
            Kind::Ranges(ack),
        ] => {
            assert_eq!(unfollow.span, Some(pb::Span { start: 0, end: 0 }));
            assert_eq!(
                follow.span,
                Some(pb::Span {
                    start: 0,
                    end: HALF
                })
            );
            assert_eq!(
                follow.from_namespaces,
                BTreeMap::from([
                    ("deployments".into(), 0),
                    ("infrastructure".into(), 0),
                    ("site".into(), 8)
                ])
            );
            assert_eq!((ack.revision, ack.refused.len()), (7, 0));
        }
        other => panic!("expected the narrowing requests, got {other:?}"),
    }
    assert_eq!(stored(&high), None);
    assert_eq!(stored(&low), Some(b"low".to_vec()));
    // Frames of the unfollowed range still in flight are dropped, not fatal.
    assert!(pushed.retired.contains(&("quicksilver".into(), whole)));
    let kept = &consumers[&("quicksilver".into(), "site".into(), Some((0, HALF)))];
    assert_eq!((kept.applied, kept.validated()), (7, true));
    assert_eq!(
        held(data.as_ref(), "quicksilver").unwrap(),
        BTreeSet::from([(0, HALF)])
    );

    // A new range starts with a recovery (#225); a dataset this process does not carry is only acknowledged.
    consumers.insert(me.clone(), view(8, &[(0, &[("n1", Ready)])]));
    pushed.pending.insert(
        "quicksilver".into(),
        pushed_ranges(8, &[(0, HALF), (HALF, 0)]),
    );
    pushed.pending.insert(
        "auth".into(),
        pb::Ranges {
            generations: Vec::new(),
            dataset: "auth".into(),
            ..pushed_ranges(8, &[(0, 0)])
        },
    );
    settle(&tx, &mut consumers, &mut pushed, &progress, &changes)
        .await
        .unwrap();
    match sent().as_slice() {
        [Kind::Ranges(auth), Kind::Follow(follow), Kind::Ranges(qs)] => {
            assert_eq!((auth.dataset.as_str(), auth.refused.len()), ("auth", 0));
            assert_eq!(
                follow.span,
                Some(pb::Span {
                    start: HALF,
                    end: 0
                })
            );
            assert_eq!(
                follow.from_namespaces,
                BTreeMap::from([("deployments".into(), 0), ("infrastructure".into(), 0)])
            );
            assert_eq!(qs.dataset, "quicksilver");
        }
        other => panic!("expected a follow and two acknowledgements, got {other:?}"),
    }
}

/// Holds its spans until a settled set leaves them out.
struct Holding(Mutex<Vec<pb::Span>>);

impl Holdings for Holding {
    fn settle(
        &self,
        _: &str,
        spans: &[pb::Span],
        _: &[u64],
        _: &[pb::Span],
    ) -> Result<Vec<(pb::Span, u64)>, Status> {
        self.0.lock().unwrap().retain(|held| spans.contains(held));
        Ok(self.held("", spans, &[]))
    }

    fn held(&self, _: &str, spans: &[pb::Span], _: &[u64]) -> Vec<(pb::Span, u64)> {
        let held = self.0.lock().unwrap();
        held.iter()
            .filter(|h| spans.contains(h))
            .map(|h| (*h, 1))
            .collect()
    }

    fn all(&self, _: &str) -> Vec<pb::Span> {
        self.0.lock().unwrap().clone()
    }
}

/// A relay that lost its directory view pushes an empty set. Forgetting on it sent every volume owner to repair at
/// once, from no held copy, and lost what they acknowledged (#77 / B-58, VOPR seed 279).
#[tokio::test]
async fn a_held_range_is_forgotten_only_once_the_view_confirms_the_drop() {
    use pb::range::owner::State::Ready;
    use pb::relay_request::Kind;
    let whole = pb::Span { start: 0, end: 0 };
    let holding = Arc::new(Holding(Mutex::new(vec![whole])));
    let me: Scope = ("membership".into(), "quicksilver.c1".into(), None);
    let mut pushed = Pushed {
        groups: Groups::new(),
        ranged: BTreeMap::new(),
        me: Some(("n1".into(), me.clone())),
        pending: BTreeMap::new(),
        retired: BTreeSet::new(),
        merges: BTreeMap::new(),
        holdings: BTreeMap::from([("quicksilver".into(), holding.clone() as Arc<dyn Holdings>)]),
        applied: BTreeMap::new(),
        reports: Default::default(),
    };
    let progress = Mutex::new(Progress::default());
    let changes = Watched::new(0);
    let (tx, mut rx) = mpsc::channel::<pb::RelayRequest>(16);
    // The view still lists the node: refused, and still held.
    let mut ack = async |view: Consumer, revision| {
        let mut consumers = BTreeMap::from([(me.clone(), view)]);
        pushed
            .pending
            .insert("quicksilver".into(), pushed_ranges(revision, &[]));
        settle(&tx, &mut consumers, &mut pushed, &progress, &changes)
            .await
            .unwrap();
        match rx.try_recv().map(|r| r.kind) {
            Ok(Some(Kind::Ranges(ack))) => ack,
            other => panic!("expected an acknowledgement, got {other:?}"),
        }
    };
    let refused = ack(view(6, &[(0, &[("n1", Ready)])]), 6).await;
    assert_eq!(refused.refused, [whole]);
    assert!(
        refused.reason.contains("still an owner"),
        "{}",
        refused.reason
    );
    assert_eq!(holding.all(""), [whole]);

    // Once it confirms the range moved to a ready owner, the hold goes.
    let confirmed = ack(view(7, &[(0, &[("n2", Ready)])]), 7).await;
    assert!(confirmed.refused.is_empty());
    assert!(holding.all("").is_empty());
}

#[tokio::test]
async fn rebuild_counts_only_after_a_fresh_verified_bootstrap() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    consumer
        .bootstrap(bootstrap(5, vec![(b"k", b"v")]))
        .unwrap();
    consumer.range(&range(5, true)).unwrap();
    assert!(consumer.validated());
    let scope = consumer.scope();
    let progress = Arc::new(Mutex::new(Progress {
        connected: true,
        scopes: BTreeMap::from([(scope.clone(), (5, Some(5), true))]),
        ..Default::default()
    }));
    let changes = Arc::new(Watched::new(0));
    let session = Session {
        progress: progress.clone(),
        changes: changes.clone(),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(std::future::pending()),
        member: None,
        reports: Default::default(),
    };
    let rebuilder = session.rebuilder("auth");
    let rebuilding = tokio::spawn(async move { rebuilder.rebuild(&[]).await });
    let requested = session
        .rebuilds
        .wait_until(|requested| requested.get("auth").map(|r| r.0) == Some(1))
        .await;
    assert!(consumer.start_rebuild(&requested));
    assert!(
        !consumer.start_rebuild(&requested),
        "one request starts one recovery"
    );
    assert!(matches!(
        consumer.request().kind,
        Some(pb::relay_request::Kind::Recover(pb::Recover {
            follow: Some(pb::Follow { from: 0, .. }),
            ..
        }))
    ));
    tokio::task::yield_now().await;
    assert!(!rebuilding.is_finished(), "the old coverage does not count");

    // The instance was recreated empty; the old subscription's tail cannot rebuild it.
    engine
        .restore(&*MemoryEngine::new("empty").snapshot().unwrap())
        .unwrap();
    assert!(
        consumer
            .delivery(delivery(6, 6, vec![event(6, b"k", Some(b"tail"))]))
            .is_err()
    );
    consumer
        .bootstrap(bootstrap(6, vec![(b"k", b"fresh")]))
        .unwrap();
    assert!(
        !consumer.validated(),
        "a bootstrap still needs confirmation"
    );
    consumer.range(&range(6, true)).unwrap();
    assert!(consumer.validated());
    changed(&progress, &changes, |state| {
        state.scopes.insert(scope.clone(), (6, Some(6), true));
        state.rebuilt.insert(scope, consumer.rebuild);
    });
    tokio::time::timeout(Duration::from_secs(1), rebuilding)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(engine.get(b"users\0k").unwrap(), Some(b"fresh".to_vec()));
}

#[tokio::test]
async fn a_member_announces_only_the_ranged_datasets_it_follows() {
    let peers = Arc::new(Peers::new(&crate::admin::Admin::new()));
    let member = pb::Member {
        node_id: "q1".into(),
        service: "quicksilver".into(),
        cell: "c1".into(),
        status: pb::member::Status::Ready as i32,
        datasets: vec!["auth".into(), "quicksilver".into()],
        ..Default::default()
    };
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("quicksilver"));
    let ranged = BTreeMap::from([("quicksilver".to_string(), engine)]);
    let relays = vec!["10.0.0.1:7000".to_string()];
    // Without its own membership view the member could never confirm a revoke.
    let refused = Session::join(
        peers.clone(),
        relays.clone(),
        Vec::new(),
        member.clone(),
        ranged.clone(),
    )
    .err()
    .unwrap();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    // `auth` did not open, so placement must not give this member its ranges.
    let (_, view) = crate::membership::View::new("quicksilver", "c1");
    let session = Session::join(peers, relays, vec![view], member, ranged).unwrap();
    assert_eq!(
        session.member.as_ref().unwrap().get().datasets,
        ["quicksilver"]
    );
}

/// A ranged `cdn` member without a holdings report would never be ready (#91 / B-43).
#[tokio::test]
async fn a_ranged_dataset_that_reports_holdings_needs_them() {
    let member = pb::Member {
        node_id: "c1".into(),
        service: "cdn".into(),
        cell: "c1".into(),
        status: pb::member::Status::Ready as i32,
        datasets: vec!["cdn".into()],
        ..Default::default()
    };
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("cdn"));
    let (_, view) = crate::membership::View::new("cdn", "c1");
    let refused = Session::join(
        Arc::new(Peers::new(&crate::admin::Admin::new())),
        vec!["10.0.0.1:7000".to_string()],
        vec![view],
        member,
        BTreeMap::from([("cdn".to_string(), engine)]),
    )
    .err()
    .unwrap();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
}

/// Found by the simulation (#25 / B-23): the session refused to start on a damaged record, so the process exited on every
/// restart before the rebuild that repairs it could run.
#[tokio::test]
async fn a_damaged_engine_does_not_stop_the_session_starting() {
    let engine = Arc::new(crate::storage::sim::SimEngine::new(
        "quicksilver",
        Arc::new(|_| None),
        None,
        false,
    ));
    let key = l2_key(1, "infrastructure", b"k");
    let mut batch = WriteBatch::default();
    batch
        .put(key.clone(), "v")
        .set_revision(marker_prefix("quicksilver", (0, 0)) + "infrastructure", 1);
    engine.write(batch).unwrap();
    engine.damage(&key);
    let member = pb::Member {
        node_id: "q1".into(),
        service: "quicksilver".into(),
        cell: "c1".into(),
        status: pb::member::Status::Ready as i32,
        datasets: vec!["quicksilver".into()],
        ..Default::default()
    };
    let engine: Arc<dyn StorageEngine> = engine;
    let ranged = BTreeMap::from([("quicksilver".to_string(), engine)]);
    let (_, view) = crate::membership::View::new("quicksilver", "c1");
    let peers = Arc::new(Peers::new(&crate::admin::Admin::new()));
    let relays = vec!["10.0.0.1:7000".to_string()];
    Session::join(peers, relays, vec![view], member, ranged).unwrap();
}

/// Found by the crash tests (#25 / B-23 Layer 3): damage in a later range quarantined the engine, and the earlier range's
/// second read then failed and ended the session, so the process exited once before running quarantined.
#[tokio::test]
async fn damage_in_a_later_range_does_not_stop_the_session_starting() {
    let sim = Arc::new(crate::storage::sim::SimEngine::new(
        "quicksilver",
        Arc::new(|_| None),
        None,
        false,
    ));
    let middle = u64::MAX / 2;
    let late = l2_key(middle + 1, "infrastructure", b"k");
    let mut batch = WriteBatch::default();
    batch
        .put(l2_key(1, "infrastructure", b"k"), "v")
        .put(late.clone(), "v")
        .set_revision(
            marker_prefix("quicksilver", (0, middle)) + "infrastructure",
            1,
        )
        // Every namespace of the early range is marked, so only its second read can find the quarantine.
        .set_revision(marker_prefix("quicksilver", (0, middle)) + "deployments", 1)
        .set_revision(
            marker_prefix("quicksilver", (middle, 0)) + "infrastructure",
            1,
        );
    sim.write(batch).unwrap();
    sim.damage(&late);
    let health = crate::health::storage::StorageHealth::new(&crate::admin::Admin::new());
    let engine = health.wrap_replication("quicksilver", "engine", sim);
    let member = pb::Member {
        node_id: "q1".into(),
        service: "quicksilver".into(),
        cell: "c1".into(),
        status: pb::member::Status::Ready as i32,
        datasets: vec!["quicksilver".into()],
        ..Default::default()
    };
    let ranged = BTreeMap::from([("quicksilver".to_string(), engine)]);
    let (_, view) = crate::membership::View::new("quicksilver", "c1");
    let peers = Arc::new(Peers::new(&crate::admin::Admin::new()));
    let relays = vec!["10.0.0.1:7000".to_string()];
    let session = Session::join(peers, relays, vec![view], member, ranged).unwrap();
    assert!(health.unhealthy().contains("quicksilver"));
    let scopes = session.progress.lock().unwrap().scopes.clone();
    assert!(
        scopes.keys().all(|(_, _, span)| span.is_none()),
        "the quarantined engine's ranges wait for the relays: {scopes:?}"
    );
}

/// `narrow`'s other arguments, for a member holding `whole` of `auth`, with `engine` as its storage.
fn revoke_state(engine: &Arc<dyn StorageEngine>, whole: Range) -> Pushed {
    Pushed {
        groups: Groups::from([(("auth".into(), whole), engine.clone())]),
        ranged: BTreeMap::from([("auth".into(), engine.clone())]),
        me: None,
        pending: BTreeMap::new(),
        retired: BTreeSet::new(),
        merges: BTreeMap::new(),
        holdings: BTreeMap::new(),
        applied: BTreeMap::new(),
        reports: Default::default(),
    }
}

/// A directory in which another node holds everything, so a revoke is allowed.
fn replaced() -> crate::placement::Directory {
    let owner = Owner {
        node: "other".into(),
        state: State::Ready,
    };
    BTreeMap::from([(0, vec![owner])])
}

/// Found by the simulation (#25 / B-23): a revoke's write can commit and still report failure. The consumer must not keep
/// trusting a cursor whose data may be gone, or it applies deliveries over the hole and claims full coverage.
#[test]
fn a_revoke_with_an_unknown_outcome_stops_trusting_the_consumer() {
    use crate::storage::sim::{Access, Fault, SimEngine};
    use std::sync::atomic::{AtomicBool, Ordering};

    let failing = Arc::new(AtomicBool::new(false));
    let write_fails = failing.clone();
    let data = Arc::new(SimEngine::new(
        "auth",
        Arc::new(move |access| {
            (access == Access::Write && write_fails.load(Ordering::SeqCst))
                .then_some(Fault::Ambiguous)
        }),
        None,
        false,
    ));
    let whole = (0, 0);
    let mut consumer = ranged(data.clone(), whole);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            whole,
            |b, s| b.span = s,
        ))
        .unwrap();
    consumer.awaiting_confirmation = false;
    assert!(consumer.validated());
    let scope = consumer.scope();
    let mut consumers = BTreeMap::from([(scope.clone(), consumer)]);
    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut pushed = revoke_state(&engine, whole);
    let change = ranges::Change {
        held: whole,
        kept: Vec::new(),
        dropped: vec![whole],
    };
    failing.store(true, Ordering::SeqCst);
    let revoked = narrow(
        "auth",
        &engine,
        ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
        &mut consumers,
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    );
    assert!(revoked.is_err());
    assert!(!consumers[&scope].validated());
}

/// A range can be revoked before its consumer exists, when its progress could not be read at startup. Deleting the data
/// must retire that stored progress too, or a later push resumes the cursor over nothing.
#[test]
fn a_revoke_retires_stored_progress_no_consumer_holds() {
    let data = Arc::new(MemoryEngine::new("auth"));
    let whole = (0, 0);
    let mut consumer = ranged(data.clone(), whole);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            whole,
            |b, s| b.span = s,
        ))
        .unwrap();
    let active = consumer.active.clone();
    assert_eq!(data.revision(&active).unwrap(), Some(1));
    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut pushed = revoke_state(&engine, whole);
    let change = ranges::Change {
        held: whole,
        kept: Vec::new(),
        dropped: vec![whole],
    };
    narrow(
        "auth",
        &engine,
        ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
        &mut BTreeMap::new(),
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .unwrap();
    assert_eq!(data.revision(&active).unwrap(), None);
    assert!(held(data.as_ref(), "auth").unwrap().is_empty());
    // B-61: retiring deletes the names, so a node's revisions do not grow with its range history.
    let left: Vec<_> = data
        .snapshot()
        .unwrap()
        .revisions()
        .unwrap()
        .into_keys()
        .collect();
    assert!(
        left.iter().all(|name| !name.starts_with("relay:")),
        "{left:?}"
    );
}

/// Found by the simulation (#25 / B-23): a split whose write committed but reported failure left progress on the parts. A
/// later revoke of one part deleted its data and retired only the whole range, so a later push resumed the part's cursor
/// over nothing.
#[test]
fn a_revoke_retires_progress_stored_for_part_of_the_range() {
    let data = Arc::new(MemoryEngine::new("auth"));
    let (whole, part) = ((0, 0), only(b"k"));
    let mut consumer = ranged(data.clone(), part);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            part,
            |b, s| b.span = s,
        ))
        .unwrap();
    let active = consumer.active.clone();
    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut pushed = revoke_state(&engine, whole);
    let change = ranges::Change {
        held: whole,
        kept: Vec::new(),
        dropped: vec![whole],
    };
    narrow(
        "auth",
        &engine,
        ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
        &mut BTreeMap::new(),
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .unwrap();
    assert_eq!(data.revision(&active).unwrap(), None);
    assert!(held(data.as_ref(), "auth").unwrap().is_empty());
}

/// Splits an unvalidated copy at revision 9 so that the kept part has none of its data.
fn split_untrusted_to_an_empty_part(kept: Range) -> (Arc<MemoryEngine>, BTreeMap<Scope, Consumer>) {
    let data = Arc::new(MemoryEngine::new("auth"));
    let whole = (0, 0);
    let mut consumer = ranged(data.clone(), whole);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            whole,
            |b, s| b.span = s,
        ))
        .unwrap();
    assert!(!consumer.validated());
    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut consumers = BTreeMap::from([(consumer.scope(), consumer)]);
    let mut pushed = revoke_state(&engine, whole);
    let change = ranges::Change {
        held: whole,
        kept: vec![kept],
        dropped: vec![(0, kept.0), (kept.1, 0)],
    };
    narrow(
        "auth",
        &engine,
        ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
        &mut consumers,
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .unwrap();
    (data, consumers)
}

/// Found by the simulation (#219, VOPR seed 188): an untrusted copy's kept part without data was taken for a new range,
/// valid at revision 0, so an owner still listed ready answered that old keys are absent.
#[test]
fn splitting_an_untrusted_copy_never_serves_a_kept_part_without_data() {
    let kept = only(b"other");
    let (data, consumers) = split_untrusted_to_an_empty_part(kept);
    let applied = || {
        let snapshot = data.snapshot().unwrap();
        applied_at(&*snapshot, "auth", "users", &[], Some(kept)).unwrap()
    };
    let part = &consumers[&("auth".into(), "users".into(), Some(kept))];
    assert_eq!((part.validated(), part.resume()), (false, 0));
    assert_eq!(applied(), None);

    // A restart finds only the mark that the part is held.
    let mut resumed = Consumer::resumed(&part.target, kept).unwrap();
    resumed.retain(|consumer| consumer.target.selection.namespace == "users");
    assert_eq!((resumed[0].validated(), resumed[0].resume()), (false, 0));
    assert_eq!(applied(), None);

    // Its bootstrap counts once confirmed.
    let part = &mut resumed[0];
    part.bootstrap(in_range(bootstrap(9, vec![]), kept, |b, s| b.span = s))
        .unwrap();
    assert_eq!(applied(), None);
    part.range(&in_range(range(9, true), kept, |r, s| r.span = s))
        .unwrap();
    assert_eq!(applied(), Some(9));
}

/// #219: a held part with no consumer follows from a fresh baseline. Followed from revision 1, the relay's first delivery
/// came before the baseline and ended the session.
#[tokio::test]
async fn a_held_part_without_a_cursor_is_followed_from_a_fresh_baseline() {
    use pb::range::owner::State::Ready;
    use pb::relay_request::Kind;
    let range = (1 << 63, 0);
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("quicksilver"));
    let mut mark = WriteBatch::default();
    mark.set_revision(marker_prefix("quicksilver", range) + "deployments", 1);
    engine.write(mark).unwrap();
    let mut pushed = revoke_state(&engine, range);
    pushed.groups.clear();
    pushed.ranged = BTreeMap::from([("quicksilver".into(), engine.clone())]);
    let membership = view(8, &[(0, &[("me", Ready)])]);
    let me = membership.scope();
    pushed.me = Some(("me".into(), me.clone()));
    pushed
        .pending
        .insert("quicksilver".into(), pushed_ranges(8, &[range]));
    let mut consumers = BTreeMap::from([(me, membership)]);
    let (tx, mut rx) = mpsc::channel(8);
    settle(
        &tx,
        &mut consumers,
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .await
    .unwrap();
    let Some(Kind::Follow(follow)) = rx.recv().await.unwrap().kind else {
        panic!("expected a follow");
    };
    // So does the never held namespace: nothing here proves that it is new (#225).
    assert_eq!(
        follow.from_namespaces,
        BTreeMap::from([("deployments".into(), 0), ("infrastructure".into(), 0)])
    );
    let of_range = |scope: &Scope| scope.2 == Some(range);
    assert!(
        consumers
            .iter()
            .all(|(scope, consumer)| !of_range(scope) || !consumer.validated())
    );
}

/// #219: splitting a held range that has no consumer opens the kept part's too. Without them the relay started every
/// namespace at revision 1, and each held one ended the session with a delivery before its baseline.
#[test]
fn splitting_a_range_without_a_consumer_follows_its_part_from_a_fresh_baseline() {
    use pb::relay_request::Kind;
    let kept = only(b"k");
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("quicksilver"));
    let mut mark = WriteBatch::default();
    mark.set_revision(marker_prefix("quicksilver", (0, 0)) + "deployments", 1);
    engine.write(mark).unwrap();
    let mut pushed = revoke_state(&engine, (0, 0));
    pushed.groups.clear();
    let change = ranges::Change {
        held: (0, 0),
        kept: vec![kept],
        dropped: vec![(0, kept.0), (kept.1, 0)],
    };
    let mut consumers = BTreeMap::new();
    let requests = narrow(
        "quicksilver",
        &engine,
        ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
        &mut consumers,
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .unwrap();
    let Some(Kind::Follow(follow)) = requests.last() else {
        panic!("expected a follow");
    };
    assert_eq!(
        follow.from_namespaces,
        BTreeMap::from([("deployments".into(), 0), ("infrastructure".into(), 0)])
    );
    assert!(consumers.values().all(|consumer| !consumer.validated()));
}

/// A held range without a consumer that stored a confirmed position keeps it through a split, as it would through a restart.
/// If the parts cannot be read back after the split committed, no group is left without its consumers: a reconnect would
/// follow it from revision 1. The next pushed set adds the part again, and it still has its position.
#[test]
fn splitting_a_range_without_a_consumer_keeps_its_confirmed_position() {
    use crate::storage::sim::{Access, Fault, SimEngine};
    use pb::relay_request::Kind;
    use std::sync::atomic::{AtomicBool, Ordering};

    let kept = only(b"k");
    for unreadable in [false, true] {
        let armed = Arc::new(AtomicBool::new(false));
        let written = Arc::new(AtomicBool::new(false));
        let (fails, wrote) = (armed.clone(), written.clone());
        let engine: Arc<dyn StorageEngine> = Arc::new(SimEngine::new(
            "quicksilver",
            Arc::new(move |access| {
                if access == Access::Write {
                    wrote.store(true, Ordering::SeqCst);
                    return None;
                }
                (fails.load(Ordering::SeqCst) && wrote.load(Ordering::SeqCst))
                    .then_some(Fault::Unavailable)
            }),
            None,
            false,
        ));
        let names = Names::of("quicksilver", "deployments", &[], Some((0, 0)));
        let mut stored = WriteBatch::default();
        stored
            .set_revision(names.marker.unwrap(), 1)
            .set_revision(names.active, 1)
            .set_revision(names.revision, 7);
        engine.write(stored).unwrap();
        written.store(false, Ordering::SeqCst);
        armed.store(unreadable, Ordering::SeqCst);
        let mut pushed = revoke_state(&engine, (0, 0));
        pushed.groups.clear();
        let change = ranges::Change {
            held: (0, 0),
            kept: vec![kept],
            dropped: vec![(0, kept.0), (kept.1, 0)],
        };
        let requests = narrow(
            "quicksilver",
            &engine,
            ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
            &mut BTreeMap::new(),
            &mut pushed,
            &Mutex::new(Progress::default()),
            &Watched::new(0),
        );
        armed.store(false, Ordering::SeqCst);
        let group = ("quicksilver".to_owned(), kept);
        assert_eq!(pushed.groups.contains_key(&group), !unreadable);
        assert_eq!(requests.is_err(), unreadable);
        if let Ok(requests) = requests {
            let Some(Kind::Follow(follow)) = requests.last() else {
                panic!("expected a follow");
            };
            assert_eq!(
                follow.from_namespaces,
                BTreeMap::from([("deployments".into(), 8), ("infrastructure".into(), 0)])
            );
        }
        let part = Consumer::missing("quicksilver", kept, &engine, |(_, namespace, _)| {
            namespace != "deployments"
        })
        .unwrap();
        assert_eq!((part[0].validated(), part[0].resume()), (true, 8));
    }
}

/// A held range that could not be read at start has no consumer. Followed again, it resumes after its stored position.
#[tokio::test]
async fn a_held_range_without_a_consumer_resumes_after_its_position() {
    use pb::range::owner::State::Ready;
    use pb::relay_request::Kind;
    let range = (1 << 63, 0);
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("quicksilver"));
    let names = Names::of("quicksilver", "deployments", &[], Some(range));
    let mut stored = WriteBatch::default();
    stored
        .set_revision(names.marker.unwrap(), 1)
        .set_revision(names.active, 1)
        .set_revision(names.revision, 7);
    engine.write(stored).unwrap();
    let mut pushed = revoke_state(&engine, range);
    pushed.groups.clear();
    pushed.ranged = BTreeMap::from([("quicksilver".into(), engine.clone())]);
    let membership = view(8, &[(0, &[("me", Ready)])]);
    let me = membership.scope();
    pushed.me = Some(("me".into(), me.clone()));
    pushed
        .pending
        .insert("quicksilver".into(), pushed_ranges(8, &[range]));
    let (tx, mut rx) = mpsc::channel(8);
    settle(
        &tx,
        &mut BTreeMap::from([(me, membership)]),
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .await
    .unwrap();
    let Some(Kind::Follow(follow)) = rx.recv().await.unwrap().kind else {
        panic!("expected a follow");
    };
    assert_eq!(
        follow.from_namespaces,
        BTreeMap::from([("deployments".into(), 8), ("infrastructure".into(), 0)])
    );
}

/// Found by the simulation (#25 / B-23): a read failure while creating a split part's consumer left a group with none. A
/// further split then retired the stored marker and left the parts it kept unmarked, so a restart or revoke missed them.
#[test]
fn a_split_without_a_consumer_still_marks_what_it_keeps() {
    let data = Arc::new(MemoryEngine::new("auth"));
    let (whole, kept) = ((0, 0), only(b"k"));
    let mut consumer = ranged(data.clone(), whole);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            whole,
            |b, s| b.span = s,
        ))
        .unwrap();
    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut pushed = revoke_state(&engine, whole);
    let change = ranges::Change {
        held: whole,
        kept: vec![kept],
        dropped: vec![(0, kept.0), (kept.1, 0)],
    };
    narrow(
        "auth",
        &engine,
        ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
        &mut BTreeMap::new(),
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .unwrap();
    assert_eq!(held(data.as_ref(), "auth").unwrap(), BTreeSet::from([kept]));
}

/// Found by the simulation (#25 / B-23): a split that committed but reported failure left a trusted cursor on a part. The
/// retry dropped nothing, so that cursor stayed active over data newer bootstraps replaced.
#[test]
fn a_retried_split_retires_progress_an_earlier_attempt_left_on_a_part() {
    let data = Arc::new(MemoryEngine::new("auth"));
    let whole = (0, 0);
    let (first, part) = ((0, 1 << 63), (1 << 63, 0));
    let parts = [(1 << 63, 3 << 62), (3 << 62, 0)];
    let mut consumer = ranged(data.clone(), whole);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            whole,
            |b, s| b.span = s,
        ))
        .unwrap();
    consumer
        .range(&in_range(range(9, true), whole, |r, s| r.span = s))
        .unwrap();
    assert!(consumer.validated());
    let mut left = WriteBatch::default();
    consumer.carry(&mut left, part);
    data.write(left).unwrap();
    consumer.distrust();

    let engine: Arc<dyn StorageEngine> = data.clone();
    let mut consumers = BTreeMap::from([(consumer.scope(), consumer)]);
    let mut pushed = revoke_state(&engine, whole);
    let change = ranges::Change {
        held: whole,
        kept: vec![first, parts[0], parts[1]],
        dropped: Vec::new(),
    };
    narrow(
        "auth",
        &engine,
        ranges::confirm(Some(&replaced()), "me", &change, &Default::default()).unwrap(),
        &mut consumers,
        &mut pushed,
        &Mutex::new(Progress::default()),
        &Watched::new(0),
    )
    .unwrap();
    assert_eq!(
        held(data.as_ref(), "auth").unwrap(),
        BTreeSet::from([first, parts[0], parts[1]])
    );
}

/// Found by the simulation (#25 / B-23): after a split that committed but reported failure, the whole range's consumer
/// installed newer data while the cursors left on its parts still claimed the old revision.
#[test]
fn a_commit_retires_cursors_an_unknown_split_left_on_parts_of_its_range() {
    let data = Arc::new(MemoryEngine::new("auth"));
    let (whole, part) = ((0, 0), (1 << 63, 0));
    let mut consumer = ranged(data.clone(), whole);
    let baseline = |boundary| {
        in_range(
            bootstrap(boundary, vec![(b"k", b"value")]),
            whole,
            |b, s| b.span = s,
        )
    };
    consumer.bootstrap(baseline(9)).unwrap();
    consumer
        .range(&in_range(range(9, true), whole, |r, s| r.span = s))
        .unwrap();
    let mut left = WriteBatch::default();
    consumer.carry(&mut left, part);
    data.write(left).unwrap();
    consumer.distrust();
    assert!(held(data.as_ref(), "auth").unwrap().contains(&part));

    consumer.bootstrap(baseline(12)).unwrap();
    assert_eq!(
        held(data.as_ref(), "auth").unwrap(),
        BTreeSet::from([whole])
    );
}

/// #66 / B-61: a member joins the consumers of merged ranges only once they are at one revision, and then in one batch
/// that leaves the merged range holding that coverage (`docs/spec/merge.tla`).
#[test]
fn merged_ranges_join_only_at_one_revision() {
    const HALF: u64 = 1 << 63;
    let data = Arc::new(MemoryEngine::new("auth"));
    let engine: Arc<dyn StorageEngine> = data.clone();
    let group = Target {
        selection: Selection {
            dataset: "auth".into(),
            namespace: String::new(),
        },
        engine: engine.clone(),
        prefix: Vec::new(),
        span: None,
    };
    let (low, high, whole) = ((0, HALF), (HALF, 0), (0, 0));
    let at = |range: Range, applied: u64| {
        let names = Names::of("auth", "keys", &[], Some(range));
        let mut batch = WriteBatch::default();
        batch
            .set_revision(names.marker.as_ref().unwrap(), 1)
            .set_revision(&names.active, 1)
            .set_revision(&names.revision, applied);
        data.write(batch).unwrap();
        Consumer::in_range(&group, "keys", range).unwrap()
    };
    let mut consumers = BTreeMap::new();
    for consumer in [at(low, 5), at(high, 4)] {
        consumers.insert(consumer.scope(), consumer);
    }
    let merge = ranges::Merge {
        into: whole,
        parts: vec![low, high],
    };
    let mut pushed = Pushed {
        groups: Groups::from([
            (("auth".into(), low), engine.clone()),
            (("auth".into(), high), engine.clone()),
        ]),
        ranged: BTreeMap::from([("auth".into(), engine.clone())]),
        me: None,
        pending: BTreeMap::new(),
        retired: BTreeSet::new(),
        merges: BTreeMap::from([("auth".into(), vec![merge])]),
        holdings: BTreeMap::new(),
        applied: BTreeMap::new(),
        reports: Default::default(),
    };
    let progress = Mutex::new(Progress::default());
    let changes = Watched::new(0);

    // One part behind: joining at either revision would roll a part back or skip its events.
    assert!(
        join(&mut consumers, &mut pushed, &progress, &changes)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        held(data.as_ref(), "auth").unwrap(),
        BTreeSet::from([low, high])
    );

    let caught_up = at(high, 5);
    consumers.insert(caught_up.scope(), caught_up);
    match join(&mut consumers, &mut pushed, &progress, &changes)
        .unwrap()
        .as_slice()
    {
        [
            pb::relay_request::Kind::Unfollow(a),
            pb::relay_request::Kind::Unfollow(b),
            pb::relay_request::Kind::Follow(follow),
        ] => {
            assert_eq!((a.span, b.span), (span(Some(low)), span(Some(high))));
            assert_eq!(follow.span, span(Some(whole)));
            assert_eq!(follow.from_namespaces, BTreeMap::from([("keys".into(), 6)]));
        }
        other => panic!("expected the joining requests, got {other:?}"),
    }
    assert_eq!(
        held(data.as_ref(), "auth").unwrap(),
        BTreeSet::from([whole])
    );
    let joined = &consumers[&("auth".into(), "keys".into(), Some(whole))];
    assert_eq!((joined.applied, joined.validated()), (5, true));
    assert_eq!(consumers.len(), 1);
    assert!(pushed.retired.contains(&("auth".into(), low)) && pushed.merges.is_empty());
    assert_eq!(
        pushed.groups.keys().collect::<Vec<_>>(),
        [&("auth".into(), whole)]
    );
}

/// #225: a range without a stored position may be one the directory already lists this node as ready for, on a new disk,
/// so it holds nothing until recovered. Recovered, a namespace nothing was written to is held at revision 0, or its owners
/// would answer every read as behind (#56 / B-25).
#[test]
fn a_range_holds_a_never_written_namespace_at_revision_zero() {
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("quicksilver"));
    let range = (0, 1 << 63);
    let mut opened = Consumer::missing("quicksilver", range, &engine, |_| false).unwrap();
    let scopes: Vec<_> = opened.iter().map(Consumer::scope).collect();
    assert_eq!(
        scopes,
        [
            ("quicksilver".into(), "infrastructure".into(), Some(range)),
            ("quicksilver".into(), "deployments".into(), Some(range)),
        ]
    );
    assert!(opened.iter().all(|c| !c.validated() && c.resume() == 0));
    let snapshot = engine.snapshot().unwrap();
    assert!(
        applied_ranges(&*snapshot, "quicksilver")
            .unwrap()
            .is_empty()
    );
    for consumer in &mut opened {
        recover_empty(consumer);
    }
    let snapshot = engine.snapshot().unwrap();
    assert_eq!(
        applied_ranges(&*snapshot, "quicksilver").unwrap(),
        [
            ("deployments".to_owned(), range, 0),
            ("infrastructure".to_owned(), range, 0)
        ]
    );
    // A restart resumes it from the first revision; a namespace already open is not opened twice.
    let group = Target {
        selection: Selection {
            dataset: "quicksilver".into(),
            namespace: String::new(),
        },
        engine: engine.clone(),
        prefix: Vec::new(),
        span: Some(range),
    };
    let resumed = Consumer::resumed(&group, range).unwrap();
    assert_eq!(
        (resumed.len(), resumed[0].applied, resumed[0].resume()),
        (2, 0, 1)
    );
    let held: BTreeSet<Scope> = resumed.iter().map(Consumer::scope).collect();
    assert!(
        Consumer::missing("quicksilver", range, &engine, |s| held.contains(s))
            .unwrap()
            .is_empty()
    );
}

/// Data in a range without stored progress may be anything, so it is never claimed as revision 0.
#[test]
fn unexplained_range_data_is_never_held_at_revision_zero() {
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("auth"));
    let range = only(b"k");
    let mut batch = WriteBatch::default();
    batch.put(stored_at(b"k"), b"v".to_vec());
    engine.write(batch).unwrap();
    let consumer = ranged(engine.clone(), range);
    assert!(!consumer.validated());
    assert!(
        applied_ranges(&*engine.snapshot().unwrap(), "auth")
            .unwrap()
            .is_empty()
    );
}

fn bulk(sequence: u64, changes: &[(&[u8], Option<&[u8]>)]) -> pb::Event {
    pb::Event {
        key: Vec::new(),
        value: None,
        changes: changes
            .iter()
            .map(|(key, value)| pb::Change {
                key: key.to_vec(),
                value: value.map(<[u8]>::to_vec),
            })
            .collect(),
        ..event(sequence, b"", None)
    }
}

#[test]
fn a_replayed_bulk_never_brings_back_keys_a_later_revision_deleted() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut consumer = Consumer::new(target(engine.clone())).unwrap();
    let first = bulk(1, &[(b"a", Some(b"1")), (b"b", Some(b"2"))]);
    consumer
        .delivery(delivery(1, 1, vec![first.clone()]))
        .unwrap();
    assert_eq!(engine.get(b"users\0b").unwrap(), Some(b"2".to_vec()));
    consumer
        .delivery(delivery(2, 2, vec![event(2, b"b", None)]))
        .unwrap();
    consumer.delivery(delivery(1, 1, vec![first])).unwrap();
    assert_eq!(engine.get(b"users\0a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(engine.get(b"users\0b").unwrap(), None);
    assert_eq!(consumer.applied, 2);
}

#[test]
fn a_range_takes_its_share_of_a_bulk_and_refuses_one_holding_other_keys() {
    let engine = Arc::new(MemoryEngine::new("auth"));
    let range = only(b"k");
    let set = |d: &mut pb::Delivery, s| d.span = s;
    let mut consumer = recovered(engine.clone(), range);
    consumer
        .delivery(in_range(
            delivery(1, 1, vec![bulk(1, &[(b"k", Some(b"v"))])]),
            range,
            set,
        ))
        .unwrap();
    assert_eq!(engine.get(&stored_at(b"k")).unwrap(), Some(b"v".to_vec()));
    let mixed = bulk(2, &[(b"k", None), (b"other", Some(b"v"))]);
    assert!(
        consumer
            .delivery(in_range(delivery(2, 2, vec![mixed]), range, set))
            .is_err()
    );
    assert_eq!(engine.get(&stored_at(b"k")).unwrap(), Some(b"v".to_vec()));
    assert_eq!(consumer.applied, 1);
}

/// #103 / B-62: rebuilding some ranges re-bootstraps only the scopes overlapping them and waits only for those; the others
/// keep their coverage and are never distrusted.
#[tokio::test]
async fn a_range_rebuild_recovers_only_the_overlapping_scopes() {
    const HALF: u64 = 1 << 63;
    let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("auth"));
    let mut low = recovered(engine.clone(), (0, HALF));
    let mut high = recovered(engine, (HALF, 0));
    let progress = Arc::new(Mutex::new(Progress {
        connected: true,
        scopes: BTreeMap::from([
            (low.scope(), (5, Some(5), true)),
            (high.scope(), (5, Some(5), true)),
        ]),
        ..Default::default()
    }));
    let changes = Arc::new(Watched::new(0));
    let session = Session {
        progress: progress.clone(),
        changes: changes.clone(),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(std::future::pending()),
        member: None,
        reports: Default::default(),
    };
    let rebuilder = session.rebuilder("auth");
    let rebuilding = tokio::spawn(async move { rebuilder.rebuild(&[(10, 20)]).await });
    let requested = session
        .rebuilds
        .wait_until(|requested| requested.get("auth").map(|r| r.0) == Some(1))
        .await;
    assert!(!high.rebuild_requested(&requested));
    assert!(
        !high.start_rebuild(&requested),
        "a scope outside the ranges keeps its coverage"
    );
    assert!(low.start_rebuild(&requested));
    tokio::task::yield_now().await;
    assert!(
        !rebuilding.is_finished(),
        "the overlapping scope has not rebuilt"
    );

    // Only the overlapping scope has to validate again.
    changed(&progress, &changes, |state| {
        state.rebuilt.insert(low.scope(), low.rebuild);
    });
    tokio::time::timeout(Duration::from_secs(1), rebuilding)
        .await
        .unwrap()
        .unwrap();
}

/// Found by the simulation (#103 / B-62, seed 67): a node restarted with a narrowed quarantine, its rebuild discarded the
/// range before the session had a consumer for it, and the consumer then resumed from a position whose data was gone.
/// Forgetting the range's progress makes it bootstrap; other ranges keep theirs.
#[tokio::test]
async fn forgetting_a_range_leaves_nothing_of_it() {
    const HALF: u64 = 1 << 63;
    let engine = Arc::new(MemoryEngine::new("auth"));
    let mut batch = WriteBatch::default();
    for range in [(0, HALF), (HALF, 0)] {
        let names = Names::of("auth", "users", &[], Some(range));
        for name in [
            names.active,
            names.revision,
            names.pending,
            names.marker.unwrap(),
        ] {
            batch.set_revision(name, 1);
        }
    }
    engine.write(batch).unwrap();
    let session = Session {
        progress: Default::default(),
        changes: Arc::new(Watched::new(0)),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(std::future::pending()),
        member: None,
        reports: Default::default(),
    };
    // Damage in a held range quarantines and rebuilds that whole range (found by seeds 35 and 328).
    let rebuilder = session.rebuilder("auth");
    assert_eq!(
        rebuilder.widen(engine.as_ref(), &[(10, 20)]).unwrap(),
        vec![(10, 20), (0, HALF)]
    );
    rebuilder.forget(engine.as_ref(), &[(10, 20)]).unwrap();
    let low = Names::of("auth", "users", &[], Some((0, HALF)));
    let high = Names::of("auth", "users", &[], Some((HALF, 0)));
    for name in [
        &low.active,
        &low.revision,
        &low.pending,
        low.marker.as_ref().unwrap(),
    ] {
        assert_eq!(engine.revision(name).unwrap(), None, "{name}");
    }
    for name in [
        &high.active,
        &high.revision,
        &high.pending,
        high.marker.as_ref().unwrap(),
    ] {
        assert_eq!(engine.revision(name).unwrap(), Some(1), "{name}");
    }
    let opened = ranged(engine, (0, HALF));
    assert_eq!((opened.validated(), opened.resume()), (false, 0));
}

/// A session whose task does nothing, following `scopes` that are not validated yet.
fn idle_session(scopes: &[Scope]) -> Session {
    let progress = Progress {
        scopes: scopes
            .iter()
            .map(|scope| (scope.clone(), (0, None, false)))
            .collect(),
        ..Default::default()
    };
    Session {
        progress: Arc::new(Mutex::new(progress)),
        changes: Arc::new(Watched::new(0)),
        rebuilds: Rebuilds::default(),
        task: tokio::spawn(std::future::pending()),
        member: None,
        reports: Default::default(),
    }
}

/// #227: a full rebuild of a copy at revision 9 stops right after it emptied the engine. Returns the emptied disk, and
/// the health manager and rebuild of the process that stopped waiting.
async fn abandoned_after_the_wipe(
    range: Range,
) -> (
    Arc<crate::storage::sim::SimEngine>,
    Arc<crate::health::storage::StorageHealth>,
    crate::reconciliation::rebuild::Reinitialise,
    Consumer,
) {
    use crate::health::storage::StorageHealth;
    use crate::reconciliation::rebuild::{Reinitialise, Restore};
    let disk = Arc::new(crate::storage::sim::SimEngine::new(
        "auth",
        Arc::new(|_| None),
        None,
        false,
    ));
    let health = StorageHealth::new(&crate::admin::Admin::new());
    let engine = health.wrap_replication("auth", "engine", disk.clone());
    let mut consumer = ranged(engine.clone(), range);
    consumer
        .bootstrap(in_range(
            bootstrap(9, vec![(b"k", b"value")]),
            range,
            |b, s| b.span = s,
        ))
        .unwrap();
    consumer
        .range(&in_range(self::range(9, true), range, |r, s| r.span = s))
        .unwrap();
    assert!(consumer.validated());

    // Damage outside the ranges, so the whole instance is rebuilt.
    disk.put(b"meta", b"m").unwrap();
    disk.damage(b"meta");
    assert!(engine.get(b"meta").is_err());
    assert!(health.rebuilding("auth", "engine"));
    let session = idle_session(&[consumer.scope()]);
    let restore = Reinitialise::new(engine, Some(session.rebuilder("auth")));
    assert_eq!(restore.narrow().await.unwrap(), None);
    tokio::select! {
        biased;
        _ = restore.restore(&[]) => panic!("nothing was validated again"),
        () = tokio::task::yield_now() => {}
    }
    assert_eq!(disk.get(&stored_at(b"k")).unwrap(), None, "wiped");
    (disk, health, restore, consumer)
}

/// #227: the wipe erased the record that the copy is incomplete. After a restart the emptied range counted as a new one,
/// valid at revision 0, or after its first commit if the failed recovery had left a "pending" marker.
#[tokio::test]
async fn a_restart_after_an_abandoned_full_rebuild_serves_nothing_until_validated() {
    use crate::health::storage::{State, StorageHealth};
    use crate::reconciliation::rebuild::{Rebuild, Reinitialise, Restore};
    let whole = (0, 0);
    // The marker is missing if the process stopped before it was written, or if its write failed.
    for marked in [true, false] {
        let (disk, _, _, mut consumer) = abandoned_after_the_wipe(whole).await;
        if marked {
            let scope = consumer.scope();
            Intake::default().fail(&scope, &mut consumer, Status::aborted("recovery failed"));
        }
        drop(consumer);

        let health = StorageHealth::new(&crate::admin::Admin::new());
        let engine = health.wrap_replication("auth", "engine", disk.clone());
        let serving = health.wrap("auth", "engine", disk.clone());
        assert_eq!(health.state("auth", "engine"), Some(State::Unhealthy));
        assert!(serving.get(&stored_at(b"k")).is_err());

        // The session could not read which ranges it held, so nothing is followed and the rebuild has nothing to wait for.
        let session = idle_session(&[]);
        let restore: Arc<dyn Restore> = Arc::new(Reinitialise::new(
            engine.clone(),
            Some(session.rebuilder("auth")),
        ));
        let source = ("auth".to_owned(), "engine");
        let rebuild = Rebuild::new(health.clone(), BTreeMap::from([(source.clone(), restore)]));
        crate::reconciliation::Reconcile::repair(&rebuild, &source, &())
            .await
            .unwrap();
        assert_eq!(health.state("auth", "engine"), Some(State::Healthy));

        // The relays then push the range, which the directory still lists this node as ready for.
        let applied = || {
            let snapshot = serving.snapshot().unwrap();
            applied_at(&*snapshot, "auth", "users", &[], Some(whole)).unwrap()
        };
        let mut consumer = ranged(engine, whole);
        assert_eq!((consumer.validated(), consumer.resume()), (false, 0));
        assert_eq!(applied(), None);
        consumer
            .bootstrap(in_range(
                bootstrap(9, vec![(b"k", b"value")]),
                whole,
                |b, s| b.span = s,
            ))
            .unwrap();
        assert_eq!(applied(), None, "installed but not confirmed");
        consumer
            .range(&in_range(range(9, true), whole, |r, s| r.span = s))
            .unwrap();
        assert_eq!(applied(), Some(9));
        assert_eq!(
            serving.get(&stored_at(b"k")).unwrap(),
            Some(b"value".to_vec())
        );
    }
}

/// #227 (seed 1 of #101's load): new damage in the emptied engine let the retry narrow the quarantine to that damage and
/// release every other range, all still empty.
#[tokio::test]
async fn a_retry_after_an_abandoned_full_rebuild_does_not_narrow_it() {
    use crate::reconciliation::rebuild::Restore;
    let (disk, health, restore, _) = abandoned_after_the_wipe((1 << 63, 0)).await;
    let key = l2_key(5, "users", b"new");
    disk.put(&key, b"v").unwrap();
    disk.damage(&key);
    assert!(health.rebuild_failed("auth", "engine"));
    assert!(health.rebuilding("auth", "engine"));
    assert_eq!(restore.narrow().await.unwrap(), None);
}

/// Past every delay a first request can have.
fn later() -> tokio::time::Instant {
    crate::monotonic_now() + intake::RETRY
}

/// #228: a failed recovery is asked for again within a second, then ever later, up to the old 10 s.
#[tokio::test]
async fn a_failing_recovery_is_retried_quickly_then_backs_off() {
    let mut consumer = Consumer::new(target(Arc::new(MemoryEngine::new("auth")))).unwrap();
    let scope = consumer.scope();
    let mut intake = Intake::default();
    for full in [1, 2, 4, 8, 10, 10].map(Duration::from_secs) {
        let before = crate::monotonic_now();
        intake.fail(&scope, &mut consumer, Status::unavailable("busy"));
        let at = intake.next_retry().unwrap();
        // Another failure while it waits does not push it back.
        intake.fail(&scope, &mut consumer, Status::unavailable("busy"));
        assert_eq!(intake.next_retry(), Some(at));
        let wait = at - before;
        assert!(
            wait > full / 2 && wait <= full + Duration::from_millis(100),
            "{wait:?}"
        );
        let consumers = BTreeMap::from([(scope.clone(), consumer)]);
        assert!(intake.due(&consumers, before).is_empty());
        assert_eq!(intake.due(&consumers, at), std::slice::from_ref(&scope));
        consumer = consumers.into_values().next().unwrap();
    }
}
