use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use super::tests::Factory;
use crate::storage::StorageError;
use crate::storage::sim::{MemoryFactory, SimFactory, StoreAccess, StoreFault};

fn early() -> u64 {
    1_000
}
fn later() -> u64 {
    1_100
}
fn expired() -> u64 {
    2_000
}

fn write(value: Option<&str>, retry: Option<&str>) -> Write {
    Write {
        dataset: "kv".into(),
        namespace: "one".into(),
        key: b"key".to_vec(),
        operation: value.map_or(Operation::Delete, |value| {
            Operation::Set(value.as_bytes().to_vec())
        }),
        idempotency_key: retry.map(str::to_owned),
        expected: None,
    }
}

fn config(
    factory: Arc<dyn NamespaceFactory>,
    retention: Retention,
    metrics: PersistenceMetrics,
) -> Persistence {
    Persistence {
        factory,
        retention,
        metrics,
    }
}

/// The leader's state for a namespace it has loaded.
pub(super) fn namespace(writer: &Writer, dataset: &str, namespace: &str) -> Arc<Namespace> {
    writer
        .current()
        .expect("leading")
        .namespaces
        .lock()
        .unwrap()[&(dataset.to_owned(), namespace.to_owned())]
        .clone()
}

async fn idle(writer: &Writer) {
    idle_after(writer, 0).await
}
/// Waits until at least `n` cleanups were requested and none is running.
async fn idle_after(writer: &Writer, n: u64) {
    let namespace = namespace(writer, "kv", "one");
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::task::yield_now().await;
        while {
            let flow = namespace.flow.lock().unwrap();
            flow.requested < n || flow.running
        } {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cleanup flow must finish");
}

#[tokio::test]
async fn retry_keeps_original_result_through_overwrite_delete_and_crash() {
    let factory = Arc::new(MemoryFactory::default());
    let writer = Writer::open(
        early,
        config(
            factory.clone(),
            Retention::default(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        writer.commit(write(Some("first"), Some("original"))).await,
        Ok(1)
    );
    assert_eq!(writer.commit(write(Some("overwrite"), None)).await, Ok(2));
    assert_eq!(writer.commit(write(None, Some("delete"))).await, Ok(3));
    idle(&writer).await;
    factory.crash().unwrap();
    let reopened = Writer::open(
        early,
        config(factory, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened
            .commit(write(Some("wrong"), Some("original")))
            .await,
        Ok(1)
    );
    assert_eq!(
        reopened.commit(write(Some("wrong"), Some("delete"))).await,
        Ok(3)
    );
    assert!(
        reopened
            .bootstrap("kv", "one")
            .await
            .unwrap()
            .values
            .is_empty()
    );
    assert_eq!(
        reopened
            .log()
            .read("kv", "one", 1, usize::MAX)
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn retry_expiry_stays_fixed_and_expired_identity_becomes_a_new_write() {
    let factory = Arc::new(MemoryFactory::default());
    let retention = Retention {
        event_retention_ms: 5_000,
        retry_retention_ms: 500,
    };
    let writer = Writer::open(
        early,
        config(
            factory.clone(),
            retention.clone(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    writer
        .commit(write(Some("original"), Some("retry")))
        .await
        .unwrap();
    idle(&writer).await;
    factory.crash().unwrap();
    let writer = Writer::open(
        later,
        config(
            factory.clone(),
            retention.clone(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        writer.commit(write(Some("wrong"), Some("retry"))).await,
        Ok(1)
    );
    assert_eq!(
        writer.bootstrap("kv", "one").await.unwrap().retries["retry"].expires_at,
        1_500
    );
    idle(&writer).await;
    factory.crash().unwrap();
    let writer = Writer::open(
        expired,
        config(factory, retention, PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    assert_eq!(
        writer.commit(write(Some("new"), Some("retry"))).await,
        Ok(2)
    );
    let view = writer.bootstrap("kv", "one").await.unwrap();
    assert_eq!(view.values[b"key".as_slice()], b"new");
    assert_eq!(view.retries["retry"].expires_at, 2_500);
}

#[tokio::test]
async fn event_and_retry_retention_windows_are_independent_and_survive_crash() {
    for (event_ms, retry_ms, expected_pruned, expected_retry) in
        [(50, 500, 1, true), (500, 50, 0, false)]
    {
        let factory = Arc::new(MemoryFactory::default());
        let retention = Retention {
            event_retention_ms: event_ms,
            retry_retention_ms: retry_ms,
        };
        let writer = Writer::open(
            early,
            config(
                factory.clone(),
                retention.clone(),
                PersistenceMetrics::default(),
            ),
        )
        .await
        .unwrap();
        writer
            .commit(write(Some("value"), Some("retry")))
            .await
            .unwrap();
        idle(&writer).await;
        factory.crash().unwrap();
        let writer = Writer::open(
            later,
            config(
                factory.clone(),
                retention.clone(),
                PersistenceMetrics::default(),
            ),
        )
        .await
        .unwrap();
        // Retry records expire at revisions: one at `later` expires a short-lived one.
        let other = Write {
            key: b"other".to_vec(),
            ..write(Some("x"), None)
        };
        assert_eq!(writer.commit(other).await, Ok(2));
        writer.cleanup("kv", "one").await.unwrap();
        let view = writer.bootstrap("kv", "one").await.unwrap();
        assert_eq!(view.pruned_through, expected_pruned);
        assert_eq!(view.retries.contains_key("retry"), expected_retry);
        assert_eq!(view.values[b"key".as_slice()], b"value");
        factory.crash().unwrap();
        let reopened = Writer::open(
            later,
            config(factory, retention, PersistenceMetrics::default()),
        )
        .await
        .unwrap();
        assert_eq!(reopened.bootstrap("kv", "one").await.unwrap(), view);
    }
}

#[tokio::test]
async fn expiry_cleanup_failure_does_not_affect_durable_acknowledgement() {
    static NOW: AtomicU64 = AtomicU64::new(1_000);
    fn now() -> u64 {
        NOW.load(Ordering::SeqCst)
    }
    let factory = Factory::default();
    let writer = Writer::open(
        now,
        config(
            Arc::new(factory.clone()),
            Retention {
                event_retention_ms: 10,
                retry_retention_ms: 5_000,
            },
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    writer
        .commit(write(Some("old"), Some("first")))
        .await
        .unwrap();
    idle(&writer).await;
    factory.controls.fail_cleanup.store(true, Ordering::SeqCst);
    NOW.store(2_000, Ordering::SeqCst);
    assert_eq!(
        writer.commit(write(Some("durable"), Some("second"))).await,
        Ok(2)
    );
    idle(&writer).await;
    factory.inner.crash().unwrap();
    factory.controls.fail_cleanup.store(false, Ordering::SeqCst);
    let reopened = Writer::open(
        now,
        config(
            Arc::new(factory),
            Retention {
                event_retention_ms: 10,
                retry_retention_ms: 5_000,
            },
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    let view = reopened.bootstrap("kv", "one").await.unwrap();
    assert_eq!(view.sequence, 2);
    assert_eq!(view.values[b"key".as_slice()], b"durable");
    assert_eq!(view.retries["second"].sequence, 2);
}

#[tokio::test]
async fn missing_or_corrupt_retained_event_prevents_startup() {
    for value in [None, Some(vec![255])] {
        let factory = Arc::new(MemoryFactory::default());
        let writer = Writer::open(
            early,
            config(
                factory.clone(),
                Retention::default(),
                PersistenceMetrics::default(),
            ),
        )
        .await
        .unwrap();
        writer.commit(write(Some("value"), None)).await.unwrap();
        idle(&writer).await;
        let raw = factory.open("kv", "one").await.unwrap();
        let event_key = [b"e".as_slice(), &1_u64.to_be_bytes()].concat();
        raw.write(vec![(event_key, value)]).await.unwrap();
        raw.flush().await.unwrap();
        let result = Writer::open(
            early,
            config(factory, Retention::default(), PersistenceMetrics::default()),
        )
        .await;
        assert!(matches!(result, Err(StorageError::Corruption(_))));
    }
}

#[cfg(not(madsim))]
#[tokio::test]
async fn real_engine_recovers_encoded_namespace_identity() {
    let factory = Arc::new(crate::storage::slate::SlateFactory::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let writer = Writer::open(
        early,
        config(
            factory.clone(),
            Retention::default(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    let mut entry = write(Some("value"), None);
    entry.namespace = "space and % sign".into();
    assert_eq!(writer.commit(entry).await, Ok(1));
    writer.close().await.unwrap();

    let reopened = Writer::open(
        early,
        config(factory, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened
            .log()
            .read("kv", "space and % sign", 1, usize::MAX)
            .await
            .unwrap()
            .len(),
        1
    );
    let view = reopened.bootstrap("kv", "space and % sign").await.unwrap();
    assert_eq!(view.sequence, 1);
    assert_eq!(view.values.get(b"key".as_slice()), Some(&b"value".to_vec()));
    reopened.close().await.unwrap();
}

#[cfg(not(madsim))]
#[tokio::test]
async fn real_engine_recovers_atomic_state_retries_and_retained_events() {
    let factory = Arc::new(crate::storage::slate::SlateFactory::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let retention = Retention {
        event_retention_ms: 50,
        retry_retention_ms: 500,
    };
    let writer = Writer::open(
        early,
        config(
            factory.clone(),
            retention.clone(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    writer
        .commit(write(Some("first"), Some("first")))
        .await
        .unwrap();
    writer.commit(write(None, Some("delete"))).await.unwrap();
    writer.close().await.unwrap();
    let writer = Writer::open(
        later,
        config(
            factory.clone(),
            retention.clone(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        writer.commit(write(Some("wrong"), Some("first"))).await,
        Ok(1)
    );
    writer.cleanup("kv", "one").await.unwrap();
    let view = writer.bootstrap("kv", "one").await.unwrap();
    assert_eq!(view.sequence, 2);
    assert_eq!(view.pruned_through, 2);
    assert!(view.values.is_empty());
    assert_eq!(view.retries["first"].expires_at, 1_500);
    writer.close().await.unwrap();
    let reopened = Writer::open(
        later,
        config(factory, retention, PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    assert_eq!(reopened.bootstrap("kv", "one").await.unwrap(), view);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn idle_stream_expiry_is_immediate_and_live_retry_triggers_physical_cleanup() {
    static NOW: AtomicU64 = AtomicU64::new(1_000);
    fn now() -> u64 {
        NOW.load(Ordering::SeqCst)
    }
    let writer = Writer::open(
        now,
        config(
            Arc::new(MemoryFactory::default()),
            Retention {
                event_retention_ms: 50,
                retry_retention_ms: 500,
            },
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        writer.commit(write(Some("value"), Some("retry"))).await,
        Ok(1)
    );
    idle(&writer).await;
    let source = namespace(&writer, "kv", "one")
        .source
        .lock()
        .await
        .as_ref()
        .unwrap()
        .clone();
    assert_eq!(source.events().await.unwrap().len(), 1);
    NOW.store(1_100, Ordering::SeqCst);
    let result = writer.log().read("kv", "one", 1, 1).await;
    assert_eq!(result.unwrap_err().code(), tonic::Code::OutOfRange);
    // Stream expiry is enforced before any physical database cleanup is requested.
    assert_eq!(source.events().await.unwrap().len(), 1);
    assert_eq!(source.progress().await.unwrap().pruned_through, 0);
    assert_eq!(
        writer.commit(write(Some("wrong"), Some("retry"))).await,
        Ok(1)
    );
    idle_after(&writer, 2).await;
    assert!(source.events().await.unwrap().is_empty());
    assert_eq!(source.progress().await.unwrap().pruned_through, 1);
    let view = writer.bootstrap("kv", "one").await.unwrap();
    assert_eq!(view.values[b"key".as_slice()], b"value");
    assert_eq!(view.retries["retry"].expires_at, 1_500);
}

/// A store whose flushes fail while `failing` is set.
fn flaky_store(failing: &Arc<AtomicBool>) -> Arc<SimFactory> {
    let failing = failing.clone();
    Arc::new(SimFactory::new(Arc::new(move |access| {
        (access == StoreAccess::Flush && failing.load(Ordering::SeqCst))
            .then_some(StoreFault::Unavailable)
    })))
}

/// Found by the crash tests (#25 / B-23 Layer 3): SlateDB closes a database for good when one S3 request fails, and the
/// writer kept the closed handle, so the namespace refused every write until a restart.
#[tokio::test]
async fn a_handle_closed_by_a_failed_flush_is_reopened() {
    let failing = Arc::new(AtomicBool::new(false));
    let broken = Arc::new(AtomicBool::new(false));
    let store = {
        let (failing, broken) = (failing.clone(), broken.clone());
        Arc::new(SimFactory::new(Arc::new(move |access| {
            let down = failing.load(Ordering::SeqCst);
            match access {
                StoreAccess::Open | StoreAccess::Flush if down => {
                    broken.store(access == StoreAccess::Flush, Ordering::SeqCst);
                    Some(StoreFault::Unavailable)
                }
                StoreAccess::Open => {
                    broken.store(false, Ordering::SeqCst);
                    None
                }
                _ => broken
                    .load(Ordering::SeqCst)
                    .then_some(StoreFault::Unavailable),
            }
        })))
    };
    let writer = Writer::open(
        early,
        config(store, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    assert_eq!(writer.commit(write(Some("first"), Some("a"))).await, Ok(1));
    failing.store(true, Ordering::SeqCst);
    assert!(writer.commit(write(Some("lost"), Some("b"))).await.is_err());
    failing.store(false, Ordering::SeqCst);
    assert_eq!(writer.commit(write(Some("lost"), Some("b"))).await, Ok(2));
    assert_eq!(writer.commit(write(Some("third"), None)).await, Ok(3));
    let view = writer.bootstrap("kv", "one").await.unwrap();
    assert_eq!(view.sequence, 3);
    assert_eq!(writer.log().head("kv", "one").get(), 3);
}

/// A store whose handles break on a read while `failing` is set, and stay broken until reopened.
fn flaky_reads(failing: &Arc<AtomicBool>) -> Arc<SimFactory> {
    let failing = failing.clone();
    let broken = Arc::new(AtomicBool::new(false));
    Arc::new(SimFactory::new(Arc::new(move |access| {
        if access == StoreAccess::Open {
            broken.store(false, Ordering::SeqCst);
            return None;
        }
        if access == StoreAccess::Read && failing.load(Ordering::SeqCst) {
            broken.store(true, Ordering::SeqCst);
        }
        broken
            .load(Ordering::SeqCst)
            .then_some(StoreFault::Unavailable)
    })))
}

/// A freshness read that closes the handle discards it, so the next ask reopens the namespace instead of failing until
/// a commit happens to reopen it (#140 / B-57b).
#[tokio::test]
async fn a_handle_closed_by_a_failed_freshness_read_is_reopened() {
    let failing = Arc::new(AtomicBool::new(false));
    let store = flaky_reads(&failing);
    let writer = Writer::open(
        early,
        config(store, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    assert_eq!(writer.commit(write(Some("first"), None)).await, Ok(1));
    assert_eq!(writer.fresh_head("kv", "one").await, Some(1));
    failing.store(true, Ordering::SeqCst);
    assert_eq!(writer.fresh_head("kv", "one").await, None);
    failing.store(false, Ordering::SeqCst);
    assert_eq!(writer.fresh_head("kv", "one").await, Some(1));
    assert_eq!(writer.fresh_head("kv", "unheld").await, None);
    // A held namespace with no writes yet recovers the same way.
    writer.bootstrap("kv", "empty").await.unwrap();
    assert_eq!(writer.fresh_head("kv", "empty").await, Some(0));
    failing.store(true, Ordering::SeqCst);
    assert_eq!(writer.fresh_head("kv", "empty").await, None);
    failing.store(false, Ordering::SeqCst);
    assert_eq!(writer.fresh_head("kv", "empty").await, Some(0));
}

/// A writer that held a namespace empty, lost its handle, and reopens it on a freshness ask after another writer
/// committed there fences itself instead of proving the other writer's head (#140 / B-57b).
#[tokio::test]
async fn a_writer_that_held_a_namespace_empty_fences_itself_on_reopen() {
    let failing = Arc::new(AtomicBool::new(false));
    let store = flaky_reads(&failing);
    let open = || {
        Writer::open(
            early,
            config(
                store.clone(),
                Retention::default(),
                PersistenceMetrics::default(),
            ),
        )
    };
    let stale = open().await.unwrap();
    stale.bootstrap("kv", "one").await.unwrap();
    failing.store(true, Ordering::SeqCst);
    assert_eq!(stale.fresh_head("kv", "one").await, None);
    failing.store(false, Ordering::SeqCst);
    let current = open().await.unwrap();
    assert_eq!(current.commit(write(Some("current"), None)).await, Ok(1));
    assert_eq!(stale.fresh_head("kv", "one").await, None);
    assert!(!stale.serving(), "a fenced writer still serves");
    assert_eq!(
        stale.commit(write(Some("late"), None)).await,
        Err(CommitError::Fenced)
    );
    // The stale writer saw the foreign head before opening the store, so the current writer keeps it.
    assert_eq!(current.commit(write(Some("after"), None)).await, Ok(2));
    assert_eq!(current.fresh_head("kv", "one").await, Some(2));
}

/// Only another writer can fence a store while this one reopens it, as a leader opens one handle at a time (#205).
#[tokio::test]
async fn a_takeover_during_a_reopen_makes_the_writer_unready() {
    let failing = Arc::new(AtomicBool::new(false));
    let taken = Arc::new(AtomicBool::new(false));
    let store = {
        let (failing, taken) = (failing.clone(), taken.clone());
        Arc::new(SimFactory::new(Arc::new(move |access| {
            if access != StoreAccess::Read {
                return None;
            }
            if taken.swap(false, Ordering::SeqCst) {
                return Some(StoreFault::Fenced { landed: false });
            }
            failing
                .load(Ordering::SeqCst)
                .then_some(StoreFault::Unavailable)
        })))
    };
    let writer = Writer::open(
        early,
        config(store, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    assert_eq!(writer.commit(write(Some("first"), None)).await, Ok(1));
    idle_after(&writer, 1).await;
    failing.store(true, Ordering::SeqCst);
    assert!(writer.bootstrap("kv", "one").await.is_err());
    failing.store(false, Ordering::SeqCst);
    assert!(writer.serving(), "a lost handle is no takeover");
    taken.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer.bootstrap("kv", "one").await,
        Err(StorageError::Fenced(_))
    ));
    assert!(!writer.serving(), "a fenced writer still serves");
}

/// Another writer's commits are found even after cleanup pruned them all: the stale writer's reopen sees the durable
/// head past its own with nothing retained to account for it (#140 / B-57b).
#[tokio::test]
async fn a_writer_that_held_a_namespace_fences_itself_after_the_other_writers_commits_are_pruned() {
    static NOW: AtomicU64 = AtomicU64::new(1_000);
    fn now() -> u64 {
        NOW.load(Ordering::SeqCst)
    }
    let failing = Arc::new(AtomicBool::new(false));
    let store = flaky_reads(&failing);
    let open = || {
        Writer::open(
            now,
            config(
                store.clone(),
                Retention {
                    event_retention_ms: 50,
                    retry_retention_ms: 500,
                },
                PersistenceMetrics::default(),
            ),
        )
    };
    let stale = open().await.unwrap();
    stale.bootstrap("kv", "one").await.unwrap();
    failing.store(true, Ordering::SeqCst);
    assert_eq!(stale.fresh_head("kv", "one").await, None);
    failing.store(false, Ordering::SeqCst);
    let current = open().await.unwrap();
    assert_eq!(
        current.commit(write(Some("current"), Some("r"))).await,
        Ok(1)
    );
    idle_after(&current, 1).await;
    NOW.store(1_100, Ordering::SeqCst);
    // A retry triggers the cleanup that prunes revision 1.
    assert_eq!(
        current.commit(write(Some("current"), Some("r"))).await,
        Ok(1)
    );
    idle_after(&current, 2).await;
    assert_eq!(
        current.bootstrap("kv", "one").await.unwrap().pruned_through,
        1
    );
    assert_eq!(stale.fresh_head("kv", "one").await, None);
    assert_eq!(
        stale.commit(write(Some("late"), None)).await,
        Err(CommitError::Fenced)
    );
    assert_eq!(current.commit(write(Some("after"), None)).await, Ok(2));
}

/// Found by the simulation (#25 / B-23): a membership publisher waits for a bootstrap before it writes, so waiting for a
/// later commit to settle a failed flush deadlocked them.
#[tokio::test]
async fn bootstrap_settles_a_failed_flush_without_a_later_commit() {
    let failing = Arc::new(AtomicBool::new(true));
    let writer = Writer::open(
        early,
        config(
            flaky_store(&failing),
            Retention::default(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    assert!(writer.commit(write(Some("v"), Some("r"))).await.is_err());
    assert!(writer.bootstrap("kv", "one").await.is_err());
    failing.store(false, Ordering::SeqCst);
    let view = writer.bootstrap("kv", "one").await.unwrap();
    assert_eq!(view.sequence, 1);
    assert_eq!(view.values[b"key".as_slice()], b"v");
    // The retry finds what the settled flush committed.
    assert_eq!(writer.commit(write(Some("v"), Some("r"))).await.unwrap(), 1);
}

/// Found by the simulation (#89 / B-57, seed 36029): a stale publisher whose flush failed reopened the store after another
/// writer had committed, and retried its batch on top of their events. It must fence itself instead. Each case: what the
/// failed flush did, how many writes the other writer commits, and whether the stale one held the namespace before.
#[tokio::test]
async fn a_stale_writer_that_finds_another_writers_commits_fences_itself() {
    for (fault, commits, held) in [
        // Landed, then passed: the seed.
        ((StoreAccess::Flush, StoreFault::Ambiguous), 1, true),
        // Never landed, and as many writes took its place.
        ((StoreAccess::Write, StoreFault::Unavailable), 1, true),
        // The stale writer's first write to the namespace.
        ((StoreAccess::Write, StoreFault::Unavailable), 2, false),
    ] {
        let next = Arc::new(std::sync::Mutex::new(None));
        let store = {
            let next = next.clone();
            Arc::new(SimFactory::new(Arc::new(move |access| {
                let mut next = next.lock().unwrap();
                match *next {
                    Some((at, fault)) if at == access => next.take().map(|_| fault),
                    _ => None,
                }
            })))
        };
        let open = || {
            Writer::open(
                early,
                config(
                    store.clone(),
                    Retention::default(),
                    PersistenceMetrics::default(),
                ),
            )
        };
        let stale = open().await.unwrap();
        if held {
            assert_eq!(stale.commit(write(Some("first"), None)).await, Ok(1));
            idle_after(&stale, 1).await;
        }
        *next.lock().unwrap() = Some(fault);
        assert!(stale.commit(write(Some("stale"), None)).await.is_err());
        let current = open().await.unwrap();
        for _ in 0..commits {
            current.commit(write(Some("current"), None)).await.unwrap();
        }
        let looked = stale.bootstrap("kv", "one").await;
        assert!(
            matches!(looked, Err(StorageError::Fenced(_))),
            "{fault:?}: {looked:?}"
        );
        assert_eq!(stale.fresh_head("kv", "one").await, None);
        // The stale writer's reopen took the store, so the current one can no longer prove freshness.
        assert_eq!(current.fresh_head("kv", "one").await, None);
        assert_eq!(
            stale.commit(write(Some("late"), None)).await,
            Err(CommitError::Fenced)
        );
        // Opening the store to look fenced the current writer too; a restart returns the namespace to service.
        assert_eq!(
            current.commit(write(Some("after"), None)).await,
            Err(CommitError::Fenced)
        );
        let restarted = open().await.unwrap();
        let head = commits + u64::from(held) + 1 + u64::from(fault.1 == StoreFault::Ambiguous);
        assert_eq!(restarted.commit(write(Some("after"), None)).await, Ok(head));
        assert_eq!(
            restarted.fresh_head("kv", "one").await,
            Some(head),
            "the owner proves its head"
        );
    }
}

/// A subscriber must not apply an event that a crash could still erase.
#[tokio::test]
async fn recovery_never_serves_past_the_durable_head() {
    let failing = Arc::new(AtomicBool::new(false));
    let writer = Writer::open(
        early,
        config(
            flaky_store(&failing),
            Retention::default(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        writer.commit(write(Some("durable"), None)).await.unwrap(),
        1
    );
    let (view, lease) = writer.begin_recovery("kv", "one").await.unwrap();
    assert_eq!(view.sequence, 1);
    failing.store(true, Ordering::SeqCst);
    assert!(writer.commit(write(Some("buffered"), None)).await.is_err());
    let events = writer
        .recovery_events("kv", "one", 2, &lease)
        .await
        .unwrap();
    assert!(events.is_empty());
}

/// Found by the simulation (#25 / B-23): a publisher's delayed write landed after newer ones and undid them.
#[tokio::test]
async fn a_write_planned_from_an_old_revision_is_refused() {
    let writer = Writer::open(
        early,
        config(
            Arc::new(MemoryFactory::default()),
            Retention::default(),
            PersistenceMetrics::default(),
        ),
    )
    .await
    .unwrap();
    let planned = |value, expected| Write {
        expected: Some(expected),
        ..write(Some(value), None)
    };
    assert_eq!(writer.commit(planned("first", 0)).await, Ok(1));
    assert_eq!(writer.commit(planned("second", 1)).await, Ok(2));
    assert_eq!(
        writer.commit(planned("late", 1)).await,
        Err(CommitError::Conflict { head: 2 })
    );
    let view = writer.bootstrap("kv", "one").await.unwrap();
    assert_eq!(view.sequence, 2);
    assert_eq!(view.values[b"key".as_slice()], b"second");
    assert_eq!(writer.commit(planned("third", 2)).await, Ok(3));
}

/// A paged baseline must not mix in later writes, including changes before its scan cursor.
#[tokio::test]
async fn recovery_pages_keep_their_boundary_while_writes_continue() {
    let factories: Vec<Arc<dyn NamespaceFactory>> = vec![Arc::new(MemoryFactory::default())];
    #[cfg(not(madsim))]
    let factories = {
        let mut factories = factories;
        factories.push(Arc::new(crate::storage::slate::SlateFactory::new(
            Arc::new(object_store::memory::InMemory::new()),
        )));
        factories
    };
    for factory in factories {
        let original = |i| {
            if i == 300 {
                vec![42; 64 * 1024]
            } else {
                b"original".to_vec()
            }
        };
        let initial = Materialized::open(factory.as_ref(), "kv", "one")
            .await
            .unwrap();
        let entries: Vec<_> = (0..600)
            .map(|i| Committed {
                event: Event {
                    dataset: "kv".into(),
                    namespace: "one".into(),
                    stream: stream("kv", 0),
                    sequence: i + 1,
                    epoch: 1,
                    committed_at: 1000,
                    key: format!("{i:04}").into_bytes(),
                    operation: Operation::Set(original(i)),
                },
                retry_key: None,
                retry_expires_at: 0,
            })
            .collect();
        initial.persist(&entries, None).await.unwrap();
        initial.close().await.unwrap();
        let writer = Writer::open(
            early,
            config(factory, Retention::default(), PersistenceMetrics::default()),
        )
        .await
        .unwrap();
        let (mut snapshot, lease) = writer.begin_recovery("kv", "one").await.unwrap();
        assert_eq!((snapshot.sequence, snapshot.committed_at), (600, 1000));
        let mut baseline = snapshot.next_page().await.unwrap();
        assert_eq!(baseline.len(), 256);
        for (key, value) in [
            ("0000", Some("changed")),
            ("0300", Some("changed")),
            ("0500", None),
            ("0050a", Some("inserted")),
            ("0700", Some("inserted")),
        ] {
            writer
                .commit(Write {
                    key: key.as_bytes().to_vec(),
                    ..write(value, None)
                })
                .await
                .unwrap();
        }
        loop {
            let page = snapshot.next_page().await.unwrap();
            assert!(page.len() <= 256);
            assert!(
                page.iter()
                    .take(page.len().saturating_sub(1))
                    .map(|(key, value)| key.len() + value.len())
                    .sum::<usize>()
                    < 64 * 1024
            );
            if page.is_empty() {
                break;
            }
            baseline.extend(page);
        }
        let expected: Vec<_> = (0..600)
            .map(|i| (format!("{i:04}").into_bytes(), original(i)))
            .collect();
        assert_eq!(baseline, expected);
        let tail = writer
            .recovery_events("kv", "one", 601, &lease)
            .await
            .unwrap();
        assert_eq!(
            tail.iter()
                .map(|event| (
                    event.sequence,
                    event.key.as_slice(),
                    event.operation.clone()
                ))
                .collect::<Vec<_>>(),
            vec![
                (601, b"0000".as_slice(), Operation::Set(b"changed".to_vec())),
                (602, b"0300".as_slice(), Operation::Set(b"changed".to_vec())),
                (603, b"0500".as_slice(), Operation::Delete),
                (
                    604,
                    b"0050a".as_slice(),
                    Operation::Set(b"inserted".to_vec())
                ),
                (
                    605,
                    b"0700".as_slice(),
                    Operation::Set(b"inserted".to_vec())
                ),
            ]
        );
        writer.close().await.unwrap();
    }
}

#[tokio::test]
async fn recovery_scan_errors_abort_export() {
    let failed = Arc::new(AtomicBool::new(false));
    let factory = Arc::new(SimFactory::new({
        let failed = failed.clone();
        Arc::new(move |access| {
            (access == StoreAccess::Read && failed.load(Ordering::SeqCst))
                .then_some(StoreFault::Unavailable)
        })
    }));
    let writer = Writer::open(
        early,
        config(factory, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    writer.commit(write(Some("value"), None)).await.unwrap();
    let (mut snapshot, _lease) = writer.begin_recovery("kv", "one").await.unwrap();
    failed.store(true, Ordering::SeqCst);
    assert!(matches!(
        snapshot.next_page().await,
        Err(StorageError::Unavailable(_))
    ));
    failed.store(false, Ordering::SeqCst);
    writer.close().await.unwrap();
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn recovery_capture_is_bounded_before_the_tail_lease_starts() {
    let delayed = Arc::new(AtomicBool::new(false));
    let factory = Arc::new(SimFactory::new({
        let delayed = delayed.clone();
        Arc::new(move |access| {
            (access == StoreAccess::Read && delayed.load(Ordering::SeqCst))
                .then_some(StoreFault::Delay(RECOVERY_LEASE + Duration::from_secs(1)))
        })
    }));
    let writer = Writer::open(
        early,
        config(factory, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    writer.commit(write(Some("value"), None)).await.unwrap();
    idle(&writer).await;
    delayed.store(true, Ordering::SeqCst);
    let result = writer.begin_recovery("kv", "one").await;
    assert!(matches!(result, Err(StorageError::Unavailable(_))));
    delayed.store(false, Ordering::SeqCst);
    writer.close().await.unwrap();
}

fn group(log: Arc<dyn crate::storage::StorageEngine>, settings: Settings) -> Group {
    Group {
        id: 1,
        voters: vec!["local".into()],
        writes: Vec::new(),
        domain: String::new(),
        group: 0,
        engine: log,
        peers: None,
        bootstrap: false,
        settings,
    }
}

/// #75 / B-09b: a retry answered from its record changes nothing, but its log entry stays after the record expires and
/// cleanup removes it. A replay must not decide it again as a new write.
#[tokio::test]
async fn a_replayed_retry_keeps_its_original_revision_after_cleanup() {
    static NOW: AtomicU64 = AtomicU64::new(1_000);
    fn now() -> u64 {
        NOW.load(Ordering::SeqCst)
    }
    let factory = Arc::new(MemoryFactory::default());
    let log: Arc<dyn crate::storage::StorageEngine> =
        Arc::new(crate::storage::memory::MemoryEngine::new("raft"));
    let retention = Retention {
        event_retention_ms: 100,
        retry_retention_ms: 100,
    };
    let settings = Settings {
        ack: Ack::Quorum,
        persist_interval_ms: 0,
        ..Settings::default()
    };
    let start = || {
        Writer::start(
            now,
            config(
                factory.clone(),
                retention.clone(),
                PersistenceMetrics::default(),
            ),
            group(log.clone(), settings.clone()),
        )
    };
    let writer = start().await.unwrap();
    assert_eq!(writer.commit(write(Some("v"), Some("k"))).await, Ok(1));
    assert_eq!(writer.commit(write(Some("v"), Some("k"))).await, Ok(1));
    tokio::time::timeout(Duration::from_secs(5), async {
        while writer.positions().tail > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    // A conflict past the record's expiry changes no revision, so cleanup keeps the record.
    NOW.store(1_200, Ordering::SeqCst);
    let conflict = Write {
        expected: Some(9),
        ..write(Some("x"), None)
    };
    assert_eq!(
        writer.commit(conflict).await,
        Err(CommitError::Conflict { head: 1 })
    );
    writer.cleanup("kv", "one").await.unwrap();
    assert!(
        writer
            .bootstrap("kv", "one")
            .await
            .unwrap()
            .retries
            .contains_key("k")
    );
    factory.crash().unwrap();
    super::tests::crash(writer);

    let restarted = start().await.unwrap();
    assert_eq!(restarted.bootstrap("kv", "one").await.unwrap().sequence, 1);
    assert_eq!(restarted.commit(write(Some("w"), None)).await, Ok(2));
}

/// #75 / B-09b over real SlateDB: truncation takes native checkpoints, and each verifies.
#[cfg(not(madsim))]
#[tokio::test]
async fn real_engine_truncation_takes_verified_checkpoints() {
    let factory = Arc::new(crate::storage::slate::SlateFactory::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    let settings = Settings {
        truncate_entries: 3,
        ..Settings::default()
    };
    let writer = Writer::start(
        early,
        config(
            factory.clone(),
            Retention::default(),
            PersistenceMetrics::default(),
        ),
        group(
            Arc::new(crate::storage::memory::MemoryEngine::new("raft")),
            settings,
        ),
    )
    .await
    .unwrap();
    for i in 1..=10 {
        let mut entry = write(Some(&i.to_string()), None);
        entry.namespace = if i % 2 == 0 { "even" } else { "odd" }.into();
        writer.commit(entry).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        while writer.positions().truncated == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the log is truncated");
    let cut = writer.store.0.read().unwrap().disk.cut.clone().unwrap();
    assert!(!cut.checkpoints.is_empty());
    for checkpoint in &cut.checkpoints {
        let position = checkpoint_position(
            factory.as_ref(),
            &checkpoint.dataset,
            &checkpoint.namespace,
            &checkpoint.id,
        )
        .await
        .unwrap()
        .expect("a checkpoint holds the progress record");
        assert_eq!(position.index, checkpoint.index);
    }
    writer.close().await.unwrap();
}

/// A single voter's start waits until it serves, which a leadership fenced while it replays its log never does (#205).
#[tokio::test]
async fn a_writer_fenced_while_it_starts_returns_unready() {
    let fault = Arc::new(std::sync::Mutex::new(None));
    let store = {
        let fault = fault.clone();
        Arc::new(SimFactory::new(Arc::new(move |access| {
            (access == StoreAccess::Write)
                .then(|| *fault.lock().unwrap())
                .flatten()
        })))
    };
    let log: Arc<dyn crate::storage::StorageEngine> =
        Arc::new(crate::storage::memory::MemoryEngine::new("raft"));
    let start = || {
        Writer::start(
            early,
            config(
                store.clone(),
                Retention::default(),
                PersistenceMetrics::default(),
            ),
            Group {
                id: 1,
                voters: vec!["local".into()],
                writes: Vec::new(),
                domain: String::new(),
                group: 0,
                engine: log.clone(),
                peers: None,
                bootstrap: false,
                settings: Settings::default(),
            },
        )
    };
    let writer = start().await.unwrap();
    *fault.lock().unwrap() = Some(StoreFault::Unavailable);
    assert!(writer.commit(write(Some("logged"), None)).await.is_err());
    super::tests::crash(writer);
    *fault.lock().unwrap() = Some(StoreFault::Fenced { landed: false });
    let writer = tokio::time::timeout(Duration::from_secs(10), start())
        .await
        .expect("a fenced start waited to serve")
        .unwrap();
    writer.fenced_is(true).await;
    assert!(!writer.serving());
}

/// A takeover while a namespace first loads is reported too: retrying would take the store back from its new owner.
#[tokio::test]
async fn a_takeover_during_a_first_load_makes_the_writer_unready() {
    let taken = Arc::new(AtomicBool::new(false));
    let store = {
        let taken = taken.clone();
        Arc::new(SimFactory::new(Arc::new(move |access| {
            (access == StoreAccess::Read && taken.swap(false, Ordering::SeqCst))
                .then_some(StoreFault::Fenced { landed: false })
        })))
    };
    let writer = Writer::open(
        early,
        config(store, Retention::default(), PersistenceMetrics::default()),
    )
    .await
    .unwrap();
    taken.store(true, Ordering::SeqCst);
    assert!(writer.commit(write(Some("first"), None)).await.is_err());
    assert!(writer.fenced() && !writer.serving());
}
