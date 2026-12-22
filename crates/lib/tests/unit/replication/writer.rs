use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::*;
use crate::storage::namespace::NamespaceReader;
use crate::storage::namespace::{Changes, NamespaceDatabase, NamespaceFactory};
use crate::storage::sim::MemoryFactory;
use crate::storage::{Entry, ErrorContext, StorageEngine, StorageError, StorageResult};
use async_trait::async_trait;

#[derive(Clone, Default)]
pub(super) struct Factory {
    pub(super) inner: MemoryFactory,
    pub(super) controls: Arc<Controls>,
}

#[derive(Default)]
pub(super) struct Controls {
    pub(super) flush_fault: AtomicUsize,
    pub(super) block_flush: AtomicBool,
    pub(super) entered: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
    pub(super) writes: Mutex<Vec<Changes>>,
    pub(super) fail_cleanup: AtomicBool,
    block_open: AtomicBool,
    block_checkpoint_read: AtomicBool,
}

impl Controls {
    /// Holds the first call after `block` was set, until released.
    async fn hold(&self, block: &AtomicBool) {
        if block.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

struct Database {
    inner: Arc<dyn NamespaceDatabase>,
    controls: Arc<Controls>,
}

fn failed() -> StorageError {
    StorageError::Unavailable(ErrorContext {
        engine: "fault-test",
        instance: "namespace".into(),
        file: None,
        partition: None,
        detail: "injected storage failure".into(),
    })
}

#[async_trait]
impl NamespaceFactory for Factory {
    async fn namespaces(&self) -> StorageResult<Vec<(String, String)>> {
        self.inner.namespaces().await
    }
    async fn open(
        &self,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Arc<dyn NamespaceDatabase>> {
        self.controls.hold(&self.controls.block_open).await;
        Ok(Arc::new(Database {
            inner: self.inner.open(dataset, namespace).await?,
            controls: self.controls.clone(),
        }))
    }
    async fn open_reader(
        &self,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Option<Arc<dyn NamespaceReader>>> {
        self.inner.open_reader(dataset, namespace).await
    }
    async fn open_checkpoint(
        &self,
        dataset: &str,
        namespace: &str,
        id: &str,
    ) -> StorageResult<Arc<dyn NamespaceReader>> {
        self.controls
            .hold(&self.controls.block_checkpoint_read)
            .await;
        self.inner.open_checkpoint(dataset, namespace, id).await
    }
    async fn delete_checkpoint(
        &self,
        dataset: &str,
        namespace: &str,
        id: &str,
    ) -> StorageResult<()> {
        self.inner.delete_checkpoint(dataset, namespace, id).await
    }
}

#[async_trait]
impl NamespaceDatabase for Database {
    async fn snapshot(
        &self,
        prefix: &[u8],
        lifetime: std::time::Duration,
    ) -> StorageResult<Box<dyn crate::storage::namespace::NamespaceScan>> {
        self.inner.snapshot(prefix, lifetime).await
    }

    async fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.inner.get(key).await
    }
    async fn scan(&self, prefix: &[u8]) -> StorageResult<Vec<Entry>> {
        self.inner.scan(prefix).await
    }
    async fn write(&self, changes: Changes) -> StorageResult<()> {
        tokio::time::sleep(Duration::from_millis(1)).await;
        if changes
            .iter()
            .any(|(key, value)| key.starts_with(b"e") && value.is_none())
            && self.controls.fail_cleanup.load(Ordering::SeqCst)
        {
            return Err(failed());
        }
        self.controls.writes.lock().unwrap().push(changes.clone());
        self.inner.write(changes).await
    }
    async fn flush(&self) -> StorageResult<()> {
        self.controls.hold(&self.controls.block_flush).await;
        let fault = self.controls.flush_fault.swap(0, Ordering::SeqCst);
        if fault == 1 {
            return Err(failed());
        }
        self.inner.flush().await?;
        if fault == 2 {
            return Err(failed());
        }
        Ok(())
    }
    async fn close(&self) -> StorageResult<()> {
        self.inner.close().await
    }
    async fn checkpoint(&self) -> StorageResult<String> {
        self.inner.checkpoint().await
    }
}

fn clock() -> u64 {
    1_700_000_000_000
}

pub(super) async fn open(factory: Factory) -> Arc<Writer> {
    Writer::open(
        clock,
        Persistence {
            factory: Arc::new(factory),
            retention: Retention::default(),
            metrics: PersistenceMetrics::default(),
        },
    )
    .await
    .unwrap()
}

/// A single voter with `settings`.
pub(super) async fn start(factory: Factory, settings: Settings) -> Arc<Writer> {
    start_on(
        factory,
        settings,
        Arc::new(crate::storage::memory::MemoryEngine::new("raft")),
    )
    .await
}

/// A single voter whose Raft log is `log`, so a restart on the same log replays it.
pub(super) async fn start_on(
    factory: Factory,
    settings: Settings,
    log: Arc<dyn StorageEngine>,
) -> Arc<Writer> {
    Writer::start(
        clock,
        Persistence {
            factory: Arc::new(factory),
            retention: Retention::default(),
            metrics: PersistenceMetrics::default(),
        },
        Group {
            id: 1,
            voters: vec!["local".into()],
            writes: Vec::new(),
            domain: String::new(),
            engine: log,
            peers: None,
            bootstrap: false,
            settings,
        },
    )
    .await
    .unwrap()
}

/// A learner of a one-voter group never leads, so its start returns at once instead of waiting to lead.
#[tokio::test]
async fn a_learner_of_a_one_voter_group_starts_without_leading() {
    let voters = vec!["local".to_owned()];
    let log: Arc<dyn StorageEngine> = Arc::new(crate::storage::memory::MemoryEngine::new("raft"));
    super::quorum::join(&*log, &voters, 2).unwrap();
    let start = Writer::start(
        clock,
        Persistence {
            factory: Arc::new(Factory::default()),
            retention: Retention::default(),
            metrics: PersistenceMetrics::default(),
        },
        Group {
            id: 0,
            voters,
            writes: Vec::new(),
            domain: String::new(),
            engine: log,
            peers: None,
            bootstrap: false,
            settings: Settings::default(),
        },
    );
    let writer = tokio::time::timeout(Duration::from_secs(10), start)
        .await
        .expect("a learner waited to lead")
        .unwrap();
    assert!(!writer.serving());
    writer.close().await.unwrap();
}

/// Stops `writer` as a crash would: its tasks end and nothing it buffered is flushed. The storage stays as it is.
pub(super) fn crash(writer: Arc<Writer>) {
    writer.closed.store(true, Ordering::SeqCst);
    if let Some(leader) = writer.leader.write().unwrap().take() {
        leader.stopped.update(|stopped| *stopped = true);
    }
    for task in writer.tasks.lock().unwrap().drain(..) {
        task.abort();
    }
}

fn set(namespace: &str, key: &str, value: &str, idempotency_key: Option<&str>) -> Write {
    Write {
        dataset: "kv".into(),
        namespace: namespace.into(),
        key: key.into(),
        operation: Operation::Set(value.into()),
        idempotency_key: idempotency_key.map(Into::into),
        expected: None,
    }
}

async fn events(writer: &Writer, namespace: &str) -> Vec<Event> {
    writer
        .log()
        .read("kv", namespace, 1, usize::MAX)
        .await
        .unwrap()
}

fn sequences(events: &[Event]) -> Vec<u64> {
    events.iter().map(|e| e.sequence).collect()
}

#[tokio::test]
async fn concurrent_writes_get_gap_free_sequences_in_batches() {
    let store = Factory::default();
    let writer = open(store.clone()).await;
    let tasks: Vec<_> = (0..300)
        .map(|i| {
            let writer = writer.clone();
            let namespace = ["a", "b", "c"][i % 3];
            tokio::spawn(async move {
                let sequence = writer
                    .commit(set(namespace, "k", &i.to_string(), None))
                    .await;
                (namespace, i, sequence.unwrap())
            })
        })
        .collect();
    let mut committed = BTreeMap::<&str, Vec<(u64, usize)>>::new();
    for task in tasks {
        let (namespace, i, sequence) = task.await.unwrap();
        committed.entry(namespace).or_default().push((sequence, i));
    }

    for (namespace, mut acked) in committed {
        acked.sort();
        let logged = events(&writer, namespace).await;
        assert_eq!(
            sequences(&logged),
            (1..=100).collect::<Vec<_>>(),
            "{namespace}"
        );
        for ((sequence, i), event) in acked.iter().zip(&logged) {
            assert_eq!(event.sequence, *sequence);
            assert_eq!(event.operation, Operation::Set(i.to_string().into()));
        }
    }
    let batches = store
        .controls
        .writes
        .lock()
        .unwrap()
        .iter()
        .filter(|changes| {
            changes
                .iter()
                .any(|(key, value)| key.starts_with(b"e") && value.is_some())
        })
        .count();
    assert!(batches < 300, "{batches} batches for 300 writes");
}

#[tokio::test]
async fn acknowledged_writes_and_keys_survive_a_restart() {
    let store = Factory::default();
    let writer = open(store.clone()).await;
    writer.commit(set("a", "x", "1", Some("w1"))).await.unwrap();
    writer.commit(set("b", "x", "1", None)).await.unwrap();
    writer.commit(set("a", "y", "2", None)).await.unwrap();
    let before = events(&writer, "a").await;
    store.inner.crash().unwrap();
    crash(writer);

    let writer = open(store).await;
    assert_eq!(events(&writer, "a").await, before);
    assert_eq!(writer.commit(set("a", "x", "1", Some("w1"))).await, Ok(1));
    assert_eq!(writer.commit(set("a", "z", "3", None)).await, Ok(3));
    assert_eq!(writer.commit(set("b", "z", "3", None)).await, Ok(2));
}

#[tokio::test]
async fn a_new_engine_handle_fences_the_old_writer_without_duplicate_acknowledgements() {
    let factory = Factory::default();
    let old = open(factory.clone()).await;
    assert_eq!(old.commit(set("a", "x", "old", None)).await, Ok(1));
    let new = open(factory.clone()).await;
    assert_eq!(
        old.commit(set("a", "x", "wrong", None)).await,
        Err(CommitError::Fenced)
    );
    assert_eq!(new.commit(set("a", "x", "new", None)).await, Ok(2));
    factory.inner.crash().unwrap();
    let reopened = open(factory).await;
    assert_eq!(sequences(&events(&reopened, "a").await), [1, 2]);
    assert_eq!(
        reopened.bootstrap("kv", "a").await.unwrap().values[b"x".as_slice()],
        b"new"
    );
}

#[tokio::test]
async fn retries_with_the_same_key_apply_once() {
    let writer = open(Factory::default()).await;
    let (a, b) = tokio::join!(
        writer.commit(set("a", "x", "1", Some("k"))),
        writer.commit(set("a", "x", "1", Some("k"))),
    );
    assert_eq!((a, b), (Ok(1), Ok(1)));
    assert_eq!(writer.commit(set("a", "x", "1", Some("k"))).await, Ok(1));
    // Keys are per namespace.
    assert_eq!(writer.commit(set("b", "x", "1", Some("k"))).await, Ok(1));
    assert_eq!(sequences(&events(&writer, "a").await), [1]);
}

#[tokio::test]
async fn flush_failures_before_and_after_durability_preserve_the_original_batch() {
    static NOW: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1_000);
    fn now() -> u64 {
        NOW.load(Ordering::SeqCst)
    }
    for fault in [1, 2] {
        let factory = Factory::default();
        NOW.store(1_000, Ordering::SeqCst);
        let writer = Writer::open(
            now,
            Persistence {
                factory: Arc::new(factory.clone()),
                retention: Retention::default(),
                metrics: PersistenceMetrics::default(),
            },
        )
        .await
        .unwrap();
        factory.controls.flush_fault.store(fault, Ordering::SeqCst);
        let result = writer
            .commit(set("a", "x", "original", Some("retry")))
            .await;
        assert!(matches!(result, Err(CommitError::Unavailable(_))));
        assert!(events(&writer, "a").await.is_empty());
        let writes = factory.controls.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 1);
        NOW.store(2_000, Ordering::SeqCst);
        assert_eq!(
            writer
                .commit(set("a", "x", "replacement", Some("retry")))
                .await,
            Ok(1)
        );
        // Retrying an uncertain flush reuses exactly the buffered event and fixed expiry, on a reopened handle when the
        // first never became durable. Only the represented Raft position in the progress record moves on: the retry's
        // own log entry is persisted with it.
        let rows = |batch: &Changes| -> Changes {
            batch
                .iter()
                .filter(|(key, _)| key != b"m")
                .cloned()
                .collect()
        };
        let retried = factory.controls.writes.lock().unwrap().clone();
        assert!(
            retried
                .iter()
                .all(|batch| rows(batch) == rows(&writes[0]) || rows(batch).is_empty()),
            "{retried:?}"
        );
        let before = writer.bootstrap("kv", "a").await.unwrap();
        assert_eq!(before.values[b"x".as_slice()], b"original");
        assert_eq!(
            before.retries["retry"].expires_at,
            1_000 + Retention::default().retry_retention_ms
        );
        factory.inner.crash().unwrap();
        let reopened = Writer::open(
            now,
            Persistence {
                factory: Arc::new(factory),
                retention: Retention::default(),
                metrics: PersistenceMetrics::default(),
            },
        )
        .await
        .unwrap();
        assert_eq!(reopened.bootstrap("kv", "a").await.unwrap(), before);
        assert_eq!(sequences(&events(&reopened, "a").await), [1]);
    }
}

/// A conflict's head may count earlier writes of its batch, so it is reported only once they are durable.
#[tokio::test]
async fn a_conflict_waits_for_its_batch_to_be_durable() {
    let factory = Factory::default();
    let writer = open(factory.clone()).await;
    let planned = Write {
        expected: Some(0),
        ..set("a", "x", "late", None)
    };
    factory.controls.flush_fault.store(1, Ordering::SeqCst);
    let (first, late) = tokio::join!(
        writer.commit(set("a", "x", "first", None)),
        writer.commit(planned.clone())
    );
    assert!(matches!(first, Err(CommitError::Unavailable(_))));
    assert!(matches!(late, Err(CommitError::Unavailable(_))));
    let (second, late) = tokio::join!(
        writer.commit(set("a", "y", "second", None)),
        writer.commit(planned)
    );
    assert_eq!(second, Ok(2));
    assert_eq!(late, Err(CommitError::Conflict { head: 2 }));
}

#[tokio::test]
async fn acknowledgement_waits_for_flush_of_one_atomic_event_state_retry_batch() {
    let factory = Factory::default();
    let writer = open(factory.clone()).await;
    factory.controls.block_flush.store(true, Ordering::SeqCst);
    let task = tokio::spawn({
        let writer = writer.clone();
        async move { writer.commit(set("a", "x", "value", Some("retry"))).await }
    });
    tokio::time::timeout(Duration::from_secs(5), factory.controls.entered.notified())
        .await
        .unwrap();
    assert!(!task.is_finished());
    assert!(events(&writer, "a").await.is_empty());
    let changes = factory.controls.writes.lock().unwrap().clone();
    assert_eq!(changes.len(), 1);
    let keys: Vec<_> = changes[0].iter().map(|(key, _)| key.as_slice()).collect();
    assert_eq!(keys.len(), 4);
    assert!(keys.contains(&b"vx".as_slice()));
    assert!(keys.contains(&b"rretry".as_slice()));
    assert!(keys.contains(&b"m".as_slice()));
    assert!(keys.iter().any(|key| key.len() == 9 && key[0] == b'e'));
    factory.controls.release.notify_one();
    assert_eq!(task.await.unwrap(), Ok(1));
    factory.inner.crash().unwrap();
    let reopened = open(factory).await;
    let view = reopened.bootstrap("kv", "a").await.unwrap();
    assert_eq!(view.sequence, 1);
    assert_eq!(view.values[b"x".as_slice()], b"value");
    assert_eq!(view.retries["retry"].sequence, 1);
}

#[tokio::test]
async fn full_queues_and_malformed_writes_are_refused() {
    // In quorum mode a write is answered before persistence, so a held flush fills the retained tail.
    let factory = Factory::default();
    factory.controls.block_flush.store(true, Ordering::SeqCst);
    let writer = start(
        factory.clone(),
        Settings {
            ack: Ack::Quorum,
            max_tail_entries: 3,
            persist_interval_ms: 0,
            ..Settings::default()
        },
    )
    .await;
    for i in 1..=3 {
        assert_eq!(
            writer.commit(set("a", "k", &i.to_string(), None)).await,
            Ok(i)
        );
    }
    assert_eq!(
        writer.commit(set("a", "k", "v", None)).await,
        Err(CommitError::Busy)
    );
    factory.controls.entered.notified().await;
    factory.controls.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while writer.positions().tail > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the tail drains once persistence resumes");
    assert_eq!(writer.commit(set("a", "k", "v", None)).await, Ok(4));

    // A ranged dataset accepts only its fixed namespaces (#22 / B-21).
    let auth = |namespace: &str| Write {
        dataset: "auth".into(),
        ..set(namespace, "k", "v", None)
    };
    for write in [
        set("a/b", "k", "v", None),
        set("", "k", "v", None),
        set("a", "", "v", None),
        auth("users"),
    ] {
        assert!(matches!(
            writer.commit(write).await,
            Err(CommitError::Invalid(_))
        ));
    }
    assert_eq!(writer.commit(auth("keys")).await, Ok(1));
}

#[tokio::test]
async fn crashing_after_unknown_flush_outcome_recovers_only_remotely_durable_batches() {
    for fault in [1, 2] {
        let factory = Factory::default();
        let writer = open(factory.clone()).await;
        factory.controls.flush_fault.store(fault, Ordering::SeqCst);
        assert!(matches!(
            writer
                .commit(set("a", "x", "original", Some("retry")))
                .await,
            Err(CommitError::Unavailable(_))
        ));
        factory.inner.crash().unwrap();
        let reopened = open(factory).await;
        let view = reopened.bootstrap("kv", "a").await.unwrap();
        assert_eq!(view.sequence, if fault == 1 { 0 } else { 1 });
        assert_eq!(view.retries.contains_key("retry"), fault == 2);
        assert_eq!(
            reopened
                .commit(set("a", "x", "replacement", Some("retry")))
                .await,
            Ok(1)
        );
        let expected = if fault == 1 {
            b"replacement".as_slice()
        } else {
            b"original".as_slice()
        };
        assert_eq!(
            reopened.bootstrap("kv", "a").await.unwrap().values[b"x".as_slice()],
            expected
        );
        assert_eq!(sequences(&events(&reopened, "a").await), [1]);
    }
}

fn bulk(namespace: &str, changes: &[(&str, Option<&str>)]) -> Write {
    let changes = changes
        .iter()
        .map(|(key, value)| {
            (
                key.as_bytes().to_vec(),
                value.map(|v| v.as_bytes().to_vec()),
            )
        })
        .collect();
    Write {
        dataset: "kv".into(),
        namespace: namespace.into(),
        key: Vec::new(),
        operation: Operation::Bulk(changes),
        idempotency_key: None,
        expected: None,
    }
}

#[tokio::test]
async fn a_bulk_commits_every_key_as_one_revision_that_survives_a_restart() {
    let factory = Factory::default();
    let writer = open(factory.clone()).await;
    assert_eq!(writer.commit(set("a", "x", "old", None)).await, Ok(1));
    let changes = [("x", None), ("y", Some("1")), ("z", Some("2"))];
    assert_eq!(writer.commit(bulk("a", &changes)).await, Ok(2));
    writer.close().await.unwrap();

    // Reopening validates the retained bulk event against the stored values.
    let reopened = open(factory).await;
    let view = reopened.bootstrap("kv", "a").await.unwrap();
    assert_eq!(view.sequence, 2);
    assert!(!view.values.contains_key(b"x".as_slice()));
    assert_eq!(view.values[b"y".as_slice()], b"1");
    assert_eq!(view.values[b"z".as_slice()], b"2");
    let events = events(&reopened, "a").await;
    assert_eq!(sequences(&events), [1, 2]);
    assert_eq!(events[1].changes().len(), 3);
}

#[tokio::test]
async fn a_bulk_that_never_became_durable_leaves_none_of_its_keys_after_a_crash() {
    let factory = Factory::default();
    let writer = open(factory.clone()).await;
    factory.controls.flush_fault.store(1, Ordering::SeqCst);
    let changes = [("x", Some("1")), ("y", Some("2"))];
    assert!(matches!(
        writer.commit(bulk("a", &changes)).await,
        Err(CommitError::Unavailable(_))
    ));
    factory.inner.crash().unwrap();
    let view = open(factory).await.bootstrap("kv", "a").await.unwrap();
    assert_eq!(view.sequence, 0);
    assert!(view.values.is_empty());
}

#[tokio::test]
async fn malformed_and_oversized_bulks_are_refused() {
    let writer = open(Factory::default()).await;
    let big = "v".repeat(MAX_BULK_BYTES);
    let keyed = Write {
        key: b"k".to_vec(),
        ..bulk("a", &[("x", None)])
    };
    for write in [
        bulk("a", &[]),
        bulk("a", &[("", Some("1"))]),
        bulk("a", &[("x", Some("1")), ("x", None)]),
        bulk("a", &[("x", Some(&big))]),
        keyed,
    ] {
        assert!(matches!(
            writer.commit(write).await,
            Err(CommitError::Invalid(_))
        ));
    }
    assert!(events(&writer, "a").await.is_empty());
}

#[test]
fn a_bulks_counted_size_is_its_protobuf_size() {
    use prost::Message;
    for (key, value) in [(vec![1], None), (vec![2; 300], Some(vec![3; 70_000]))] {
        let change = crate::replication::pb::Change {
            key: key.clone(),
            value: value.clone(),
        };
        let body = crate::replication::pb::Bulk {
            changes: vec![change],
        };
        assert_eq!(
            encoded_change_len(&key, value.as_deref()),
            body.encoded_len()
        );
    }
}

#[test]
fn event_encoded_len_matches_protobuf() {
    use prost::Message;
    let cases = [
        Event {
            stream: stream("kv", 0),
            dataset: "kv".into(),
            namespace: "ns".into(),
            sequence: 1,
            epoch: 2,
            committed_at: 1_700_000_000_000,
            key: b"k".to_vec(),
            operation: Operation::Set(vec![0xAB; 1024]),
        },
        Event {
            stream: String::new(),
            dataset: String::new(),
            namespace: String::new(),
            sequence: 0,
            epoch: 0,
            committed_at: 0,
            key: Vec::new(),
            operation: Operation::Set(Vec::new()),
        },
        Event {
            stream: stream("cdn", 3),
            dataset: "cdn".into(),
            namespace: "deployments".into(),
            sequence: 42,
            epoch: 7,
            committed_at: 99,
            key: b"del".to_vec(),
            operation: Operation::Delete,
        },
        Event {
            stream: stream("kv", 1),
            dataset: "kv".into(),
            namespace: "bulk".into(),
            sequence: 100,
            epoch: 5,
            committed_at: 12345,
            key: Vec::new(),
            operation: Operation::Bulk(vec![
                (b"a".to_vec(), Some(vec![1; 300])),
                (b"b".to_vec(), None),
                (b"c".to_vec(), Some(Vec::new())),
            ]),
        },
    ];
    for event in cases {
        assert_eq!(
            leader::event_encoded_len(&event),
            pb::Event::from(event).encoded_len()
        );
    }
}

fn quorum() -> Settings {
    Settings {
        ack: Ack::Quorum,
        persist_interval_ms: 0,
        ..Settings::default()
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

/// #75 / B-09b: a quorum-mode acknowledgement precedes S3, so a crash before publication must lose nothing: the restarted
/// leader replays the committed log over the durable database, and retries keep their original revisions.
#[tokio::test]
async fn a_write_acknowledged_before_publication_survives_a_crash() {
    let factory = Factory::default();
    let log: Arc<dyn StorageEngine> = Arc::new(crate::storage::memory::MemoryEngine::new("raft"));
    let writer = start_on(factory.clone(), quorum(), log.clone()).await;
    assert_eq!(
        writer.commit(set("a", "x", "1", Some("first"))).await,
        Ok(1)
    );
    until("persisted", || writer.positions().tail == 0).await;
    factory.controls.block_flush.store(true, Ordering::SeqCst);
    assert_eq!(
        writer.commit(set("a", "x", "2", Some("second"))).await,
        Ok(2)
    );
    // The retained tail answers a retry before persistence; it does not apply again.
    assert_eq!(
        writer.commit(set("a", "x", "2", Some("second"))).await,
        Ok(2)
    );
    assert_eq!(sequences(&events(&writer, "a").await), [1, 2]);
    factory.controls.entered.notified().await;
    // The leader dies with the flush in flight: S3 holds revision 1 only.
    factory.inner.crash().unwrap();
    crash(writer);

    let restarted = start_on(factory.clone(), quorum(), log.clone()).await;
    assert_eq!(sequences(&events(&restarted, "a").await), [1, 2]);
    assert_eq!(
        restarted.commit(set("a", "x", "2", Some("second"))).await,
        Ok(2)
    );
    assert_eq!(
        restarted.commit(set("a", "x", "1", Some("first"))).await,
        Ok(1)
    );
    assert_eq!(restarted.commit(set("a", "y", "3", None)).await, Ok(3));
    until("replayed tail persisted", || {
        restarted.positions().tail == 0
    })
    .await;
    let view = restarted.bootstrap("kv", "a").await.unwrap();
    assert_eq!(view.sequence, 3);
    assert_eq!(view.values[b"x".as_slice()], b"2");

    // A replay over a database that already has everything applies nothing twice.
    factory.inner.crash().unwrap();
    crash(restarted);
    let again = start_on(factory, quorum(), log).await;
    assert_eq!(sequences(&events(&again, "a").await), [1, 2, 3]);
    assert_eq!(again.commit(set("a", "z", "4", None)).await, Ok(4));
}

/// #75 / B-09b: truncation checkpoints every namespace the truncated prefix touched, including one idle since, so a
/// restart from the truncated log still has it.
#[tokio::test]
async fn truncation_checkpoints_an_idle_namespace_and_keeps_it_recoverable() {
    let factory = Factory::default();
    let log: Arc<dyn StorageEngine> = Arc::new(crate::storage::memory::MemoryEngine::new("raft"));
    let settings = Settings {
        truncate_entries: 4,
        ..Settings::default()
    };
    let writer = start_on(factory.clone(), settings.clone(), log.clone()).await;
    assert_eq!(writer.commit(set("idle", "k", "kept", None)).await, Ok(1));
    // Truncation records are log entries too; this makes two, so the first is still kept.
    for i in 1..=5 {
        assert_eq!(
            writer.commit(set("busy", "k", &i.to_string(), None)).await,
            Ok(i)
        );
    }
    // The first record covers the idle namespace; a later one need not, as nothing touched it since.
    let covering = || {
        writer
            .current()
            .unwrap()
            .records
            .lock()
            .unwrap()
            .iter()
            .flat_map(|record| record.checkpoints.clone())
            .find(|checkpoint| checkpoint.namespace == "idle")
    };
    until("a truncation record covers the idle namespace", || {
        covering().is_some()
    })
    .await;
    let idle = covering().unwrap();
    // Two more truncations release the first record; the idle namespace's checkpoint stays, as nothing newer covers it.
    let first = writer.positions().truncated;
    for i in 6..=20 {
        assert_eq!(
            writer.commit(set("busy", "k", &i.to_string(), None)).await,
            Ok(i)
        );
    }
    until("three truncations", || {
        writer.current().unwrap().records.lock().unwrap().len() >= 2
            && writer.positions().truncated > first + 8
    })
    .await;
    assert_eq!(
        covering().map(|checkpoint| checkpoint.id),
        Some(idle.id.clone())
    );
    let position = checkpoint_position(&factory, "kv", "idle", &idle.id)
        .await
        .unwrap()
        .unwrap();
    assert!(position.index >= idle.index && idle.index >= 2);
    factory.inner.crash().unwrap();
    crash(writer);

    let restarted = start_on(factory, settings, log).await;
    let view = restarted.bootstrap("kv", "idle").await.unwrap();
    assert_eq!(view.values[b"k".as_slice()], b"kept");
    assert_eq!(
        restarted.commit(set("idle", "k", "next", None)).await,
        Ok(2)
    );
    assert_eq!(restarted.commit(set("busy", "k", "21", None)).await, Ok(21));
}

/// The first truncation record covers every namespace written since the start, open or idle.
#[tokio::test]
async fn the_first_truncation_record_names_every_touched_namespace() {
    let factory = Factory::default();
    let writer = start(
        factory.clone(),
        Settings {
            // The leader's empty entry and the three writes.
            truncate_entries: 4,
            ..Settings::default()
        },
    )
    .await;
    writer.commit(set("one", "k", "v", None)).await.unwrap();
    writer.commit(set("two", "k", "v", None)).await.unwrap();
    writer.commit(set("three", "k", "v", None)).await.unwrap();
    until("truncated", || writer.positions().truncated > 0).await;
    let cut = writer.store.0.read().unwrap().disk.cut.clone().unwrap();
    let mut named: Vec<_> = cut
        .checkpoints
        .iter()
        .map(|c| c.namespace.as_str())
        .collect();
    named.sort();
    assert_eq!(named, ["one", "three", "two"]);
    // The snapshot carries the membership with the record.
    let snapshot = writer.store.0.read().unwrap().snapshot.clone();
    let record = pb::Truncation::decode(snapshot.data.as_ref()).unwrap();
    let members: Vec<_> = record.members.iter().map(|m| m.address.as_str()).collect();
    assert_eq!((members, record.next_id), (vec!["local"], 2));
    assert!(cut.index >= 1 && cut.term >= 1);
}

/// A committed write entry stamped `at` by whichever leader proposed it.
fn stamped(index: u64, term: u64, write: Write, at: u64) -> raft::eraftpb::Entry {
    let Operation::Set(value) = write.operation else {
        unreachable!()
    };
    let proposal = pb::Proposal {
        dataset: write.dataset,
        namespace: write.namespace,
        key: write.key,
        value: Some(value),
        changes: Vec::new(),
        bulk: false,
        idempotency_key: write.idempotency_key.unwrap_or_default(),
        expected: write.expected,
        at,
        retry_retention_ms: Retention::default().retry_retention_ms,
    };
    raft::eraftpb::Entry {
        index,
        term,
        data: pb::LogEntry {
            kind: Some(pb::log_entry::Kind::Write(proposal)),
        }
        .encode_to_vec()
        .into(),
        ..Default::default()
    }
}

/// #75 / B-09b: a conflict past a retry's expiry persists only its log position. An entry stamped earlier by another
/// leader's clock is decided the same by the live leader and by one rebuilt from that store.
#[tokio::test]
async fn a_rebuilt_leader_decides_a_retry_as_the_live_one_did() {
    let factory = Factory::default();
    let log: Arc<dyn StorageEngine> = Arc::new(crate::storage::memory::MemoryEngine::new("raft"));
    let writer = start_on(factory.clone(), quorum(), log.clone()).await;
    assert_eq!(writer.commit(set("a", "x", "1", Some("k"))).await, Ok(1));
    let past = clock() + Retention::default().retry_retention_ms + 10;
    let mut conflict = set("a", "x", "2", None);
    conflict.expected = Some(9);
    let leader = writer.current().unwrap();
    leader
        .apply(
            &writer,
            &stamped(1_000, leader.term, conflict, past),
            None,
            None,
        )
        .await;
    until("marker persisted", || writer.positions().tail == 0).await;
    let retry = || {
        stamped(
            1_001,
            leader.term,
            set("a", "x", "1", Some("k")),
            clock() + 1,
        )
    };
    // The live decision never reaches the store, so the rebuilt leader replays it.
    factory.controls.block_flush.store(true, Ordering::SeqCst);
    leader.apply(&writer, &retry(), None, None).await;
    let live = sequences(&events(&writer, "a").await);
    factory.controls.entered.notified().await;
    factory.inner.crash().unwrap();
    crash(writer);

    let restarted = start_on(factory, quorum(), log).await;
    let rebuilt = restarted.current().unwrap();
    rebuilt.apply(&restarted, &retry(), None, None).await;
    assert_eq!(sequences(&events(&restarted, "a").await), live);
    assert_eq!(live, [1], "the key was still live at the retry's stamp");
    // Stamped past its expiry, the retry is a new revision.
    let late = stamped(1_002, rebuilt.term, set("a", "x", "1", Some("k")), past);
    rebuilt.apply(&restarted, &late, None, None).await;
    assert_eq!(sequences(&events(&restarted, "a").await), [1, 2]);
}

/// A memory log whose writes fail while `failing` is set, as after a failed fsync.
struct FailingLog {
    inner: crate::storage::memory::MemoryEngine,
    failing: AtomicBool,
}

impl StorageEngine for FailingLog {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn scan(&self, range: &crate::storage::KeyRange) -> StorageResult<crate::storage::Scan<'_>> {
        self.inner.scan(range)
    }
    fn write(&self, batch: crate::storage::WriteBatch) -> StorageResult<()> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(failed());
        }
        self.inner.write(batch)
    }
    fn revision(&self, name: &str) -> StorageResult<Option<u64>> {
        self.inner.revision(name)
    }
    fn snapshot(&self) -> StorageResult<Box<dyn crate::storage::Snapshot + '_>> {
        self.inner.snapshot()
    }
    fn restore(&self, from: &dyn crate::storage::Snapshot) -> StorageResult<()> {
        self.inner.restore(from)
    }
    fn disk_usage(&self) -> StorageResult<u64> {
        self.inner.disk_usage()
    }
    fn health(&self) -> StorageResult<()> {
        self.inner.health()
    }
}

// The API exits on `stopped` so its supervisor reopens the log; a log that stays stopped never leads again.
#[tokio::test]
async fn a_failed_write_log_write_stops_the_writer() {
    let log = Arc::new(FailingLog {
        inner: crate::storage::memory::MemoryEngine::new("raft"),
        failing: AtomicBool::new(false),
    });
    let writer = start_on(Factory::default(), Settings::default(), log.clone()).await;
    assert_eq!(writer.commit(set("a", "x", "1", None)).await, Ok(1));
    log.failing.store(true, Ordering::SeqCst);
    assert!(writer.commit(set("a", "x", "2", None)).await.is_err());
    tokio::time::timeout(Duration::from_secs(5), writer.stopped())
        .await
        .expect("the writer reports its stopped log");
    assert!(!writer.serving());
}

// Reopening a failed handle fences an operation still in flight on it. That fence is this leader's own doing, not
// another writer's, so a single voter keeps leading; a fence on its current handle still stops it.
#[tokio::test]
async fn a_fence_from_its_own_reopen_does_not_stop_a_single_voter() {
    let writer = open(Factory::default()).await;
    assert_eq!(writer.commit(set("a", "x", "1", None)).await, Ok(1));
    let leader = writer.current().unwrap();
    let ns = leader.namespaces.lock().unwrap()[&("kv".to_owned(), "a".to_owned())].clone();
    let old = ns.source(&writer, &leader).await.unwrap();
    ns.discard(&writer, &leader, &old, &failed()).await;
    let new = ns.source(&writer, &leader).await.unwrap();
    let late = fenced("kv", "a", "newer writer or crash".into());
    ns.discard(&writer, &leader, &old, &late).await;
    assert!(!ns.state.lock().unwrap().fenced);
    assert!(writer.serving());

    // The reopened handle may be gone too by the time that fence arrives (#85 / B-59, VOPR seed 161).
    ns.discard(&writer, &leader, &new, &failed()).await;
    ns.discard(&writer, &leader, &old, &late).await;
    assert!(!ns.state.lock().unwrap().fenced);
    assert!(writer.serving());
    let new = ns.source(&writer, &leader).await.unwrap();
    assert_eq!(writer.commit(set("a", "x", "2", None)).await, Ok(2));

    ns.discard(&writer, &leader, &new, &late).await;
    assert!(ns.state.lock().unwrap().fenced);
    assert!(!writer.serving());
}

// Another writer's open fences the last handle this one opened, and stops it even where a storage error dropped that
// handle first: reopening would displace the replacement (#85 / B-59).
#[tokio::test]
async fn a_takeover_seen_on_a_dropped_handle_stops_a_single_voter() {
    let writer = open(Factory::default()).await;
    assert_eq!(writer.commit(set("a", "x", "1", None)).await, Ok(1));
    let leader = writer.current().unwrap();
    let ns = leader.namespaces.lock().unwrap()[&("kv".to_owned(), "a".to_owned())].clone();
    let old = ns.source(&writer, &leader).await.unwrap();
    ns.discard(&writer, &leader, &old, &failed()).await;
    let late = fenced("kv", "a", "newer writer or crash".into());
    ns.discard(&writer, &leader, &old, &late).await;
    assert!(ns.source(&writer, &leader).await.is_err());
}

// With no fence to see, the old writer's reopen displaces its replacement, but in durable mode everything the
// replacement acknowledged is in the store, so the old one finds it and neither loses nor contradicts it (#85 / B-59).
#[tokio::test]
async fn an_old_writer_that_reopens_finds_what_its_replacement_acknowledged() {
    let factory = Factory::default();
    let old = open(factory.clone()).await;
    assert_eq!(old.commit(set("a", "x", "1", None)).await, Ok(1));
    let leader = old.current().unwrap();
    let ns = leader.namespaces.lock().unwrap()[&("kv".to_owned(), "a".to_owned())].clone();
    // The commit's cleanup would reopen the store in the background and displace `new` before it commits.
    cleaned(&ns).await;
    let handle = ns.source(&old, &leader).await.unwrap();
    ns.discard(&old, &leader, &handle, &failed()).await;

    let new = open(factory.clone()).await;
    assert_eq!(new.commit(set("a", "x", "new", None)).await, Ok(2));
    assert_eq!(
        old.commit(set("a", "x", "old", None)).await,
        Err(CommitError::Fenced)
    );
    let store = Materialized::open(&factory, "kv", "a").await.unwrap();
    let events = store.events().await.unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].event.operation, Operation::Set(b"new".to_vec()));
}

/// Waits until a cleanup was requested and none is running.
async fn cleaned(ns: &Namespace) {
    while {
        let flow = ns.flow.lock().unwrap();
        flow.requested == 0 || flow.running
    } {
        tokio::task::yield_now().await;
    }
}

/// A writer that committed `writes` revisions of `kv/a` and has nothing left to do in the background, so whatever a
/// test calls next is the first to use the handle after a takeover.
async fn settled(factory: &Factory, writes: u64) -> Arc<Writer> {
    let writer = open(factory.clone()).await;
    for i in 1..=writes {
        assert_eq!(writer.commit(set("a", "x", "old", None)).await, Ok(i));
    }
    cleaned(&super::materialized_tests::namespace(&writer, "kv", "a")).await;
    assert!(writer.serving());
    writer
}

/// The whole write API is unready, not only the namespace that was taken (#205).
async fn assert_unready(old: &Arc<Writer>) {
    assert!(!old.serving(), "a fenced writer still serves");
    assert!(old.fenced());
    assert_eq!(
        old.commit(set("untouched", "x", "late", None)).await,
        Err(CommitError::Fenced)
    );
}

#[tokio::test]
async fn a_takeover_found_by_persisting_makes_the_writer_unready() {
    let factory = Factory::default();
    let old = settled(&factory, 1).await;
    let _new = open(factory).await;
    assert_eq!(
        old.commit(set("a", "x", "late", None)).await,
        Err(CommitError::Fenced)
    );
    assert_unready(&old).await;
}

#[tokio::test]
async fn a_takeover_found_by_a_freshness_read_makes_the_writer_unready() {
    let factory = Factory::default();
    let old = settled(&factory, 1).await;
    let _new = open(factory).await;
    assert_eq!(old.fresh_head("kv", "a").await, None);
    assert_unready(&old).await;
}

#[tokio::test]
async fn a_takeover_found_by_cleanup_makes_the_writer_unready() {
    let factory = Factory::default();
    let old = settled(&factory, 1).await;
    let _new = open(factory).await;
    assert!(old.cleanup("kv", "a").await.is_err());
    assert_unready(&old).await;
}

#[tokio::test]
async fn a_takeover_found_by_a_bootstrap_makes_the_writer_unready() {
    let factory = Factory::default();
    let old = settled(&factory, 1).await;
    let _new = open(factory).await;
    assert!(old.bootstrap("kv", "a").await.is_err());
    assert_unready(&old).await;
}

#[tokio::test]
async fn a_takeover_found_by_starting_a_recovery_makes_the_writer_unready() {
    let factory = Factory::default();
    let old = settled(&factory, 1).await;
    let _new = open(factory).await;
    assert!(old.begin_recovery("kv", "a").await.is_err());
    assert_unready(&old).await;
}

#[tokio::test]
async fn a_takeover_found_by_reading_a_recovery_tail_makes_the_writer_unready() {
    let factory = Factory::default();
    let old = settled(&factory, 1).await;
    let (_view, lease) = old.begin_recovery("kv", "a").await.unwrap();
    assert_eq!(old.commit(set("a", "x", "tail", None)).await, Ok(2));
    cleaned(&super::materialized_tests::namespace(&old, "kv", "a")).await;
    let _new = open(factory).await;
    assert!(old.recovery_events("kv", "a", 2, &lease).await.is_err());
    assert_unready(&old).await;
}

/// Only `kv/a` is taken, so the writes that make the log long enough to truncate still succeed.
#[tokio::test]
async fn a_takeover_found_by_a_truncation_checkpoint_makes_the_writer_unready() {
    let factory = Factory::default();
    let old = start(
        factory.clone(),
        Settings {
            truncate_entries: 4,
            ..Settings::default()
        },
    )
    .await;
    assert_eq!(old.commit(set("a", "x", "old", None)).await, Ok(1));
    cleaned(&super::materialized_tests::namespace(&old, "kv", "a")).await;
    let _new = Materialized::open(&factory, "kv", "a").await.unwrap();
    for _ in 0..4 {
        let _ = old.commit(set("b", "x", "busy", None)).await;
    }
    until("the checkpoint finds the takeover", || !old.serving()).await;
    assert_unready(&old).await;
}

/// A write already committed to the log when the takeover is found is refused, not acknowledged, whether or not its
/// namespace is open. It stays in the log for the next start, so no truncation may pass it.
#[tokio::test]
async fn a_fenced_leader_refuses_queued_writes_and_keeps_them_in_the_log() {
    let factory = Factory::default();
    let old = start(
        factory.clone(),
        Settings {
            ack: Ack::Quorum,
            persist_interval_ms: 1,
            truncate_entries: 2,
            ..Settings::default()
        },
    )
    .await;
    for namespace in ["a", "b"] {
        assert_eq!(old.commit(set(namespace, "x", "old", None)).await, Ok(1));
        cleaned(&super::materialized_tests::namespace(&old, "kv", namespace)).await;
    }
    until("the log is truncated", || {
        let at = old.positions();
        at.applied == at.committed && at.committed - at.truncated < 2
    })
    .await;
    let before = old.positions().committed;

    let leader = old.current().unwrap();
    let loading = leader.loading.lock().await;
    let queued = ["new", "b"].map(|namespace| {
        let old = old.clone();
        tokio::spawn(async move { old.commit(set(namespace, "x", "late", None)).await })
    });
    until("both writes commit", || {
        old.positions().committed == before + 2
    })
    .await;
    let _new = Materialized::open(&factory, "kv", "a").await.unwrap();
    assert_eq!(old.fresh_head("kv", "a").await, None);
    assert_unready(&old).await;
    drop(loading);
    for write in queued {
        let answer = write.await.unwrap();
        assert!(answer.is_err(), "a fenced leader acknowledged {answer:?}");
    }
    until("the queued writes are handled", || {
        old.positions().applied >= before + 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        old.positions().truncated <= before,
        "refused writes left the log"
    );
    let stored = factory.namespaces().await.unwrap();
    assert!(!stored.contains(&("kv".into(), "new".into())));
}

/// Reopening a namespace would fence the replacement, which then turns unready too.
#[tokio::test]
async fn a_fenced_leader_reopens_no_other_namespace() {
    let factory = Factory::default();
    let old = settled(&factory, 1).await;
    assert_eq!(old.commit(set("b", "x", "old", None)).await, Ok(1));
    cleaned(&super::materialized_tests::namespace(&old, "kv", "b")).await;
    // `b` loses its handle with a write still to persist, which its persist loop retries.
    factory.controls.flush_fault.store(1, Ordering::SeqCst);
    assert!(old.commit(set("b", "x", "retained", None)).await.is_err());
    let _a = Materialized::open(&factory, "kv", "a").await.unwrap();
    assert_eq!(old.fresh_head("kv", "a").await, None);
    assert_unready(&old).await;
    let b = Materialized::open(&factory, "kv", "b").await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    b.owned().await.expect("the fenced leader took `b` back");
}

/// A single voter that wrote `kv/a` and `kv/b` and is idle.
async fn wrote_two(factory: &Factory, settings: Settings) -> Arc<Writer> {
    let old = start(factory.clone(), settings).await;
    for namespace in ["a", "b"] {
        assert_eq!(old.commit(set(namespace, "x", "old", None)).await, Ok(1));
        cleaned(&super::materialized_tests::namespace(&old, "kv", namespace)).await;
    }
    old
}

/// Another writer takes `kv/a`, and `old` finds out.
async fn take_a(factory: &Factory, old: &Arc<Writer>) {
    let _a = Materialized::open(factory, "kv", "a").await.unwrap();
    assert_eq!(old.fresh_head("kv", "a").await, None);
    assert_unready(old).await;
}

/// An open already under way when the leadership is fenced, a reopen (`b`) or a first load (`new`), is given up.
#[tokio::test]
async fn a_fence_cancels_an_open_under_way() {
    for namespace in ["b", "new"] {
        let factory = Factory::default();
        let controls = &factory.controls;
        let old = wrote_two(&factory, Settings::default()).await;
        controls.block_open.store(true, Ordering::SeqCst);
        if namespace == "b" {
            controls.flush_fault.store(1, Ordering::SeqCst);
        }
        let late = tokio::spawn({
            let old = old.clone();
            async move { old.commit(set(namespace, "x", "late", None)).await }
        });
        controls.entered.notified().await;
        take_a(&factory, &old).await;
        let new = Materialized::open(&factory, "kv", namespace).await.unwrap();
        controls.release.notify_one();
        assert!(late.await.unwrap().is_err());
        tokio::time::sleep(Duration::from_millis(100)).await;
        new.owned()
            .await
            .unwrap_or_else(|_| panic!("the fenced leader took `{namespace}` back"));
    }
}

/// Writes applied before the fence, to a namespace nobody took, still reach its store and are answered: the store
/// accepts them only while this leader owns it, so its next owner finds them. Dropping them would lose what quorum mode
/// already acknowledged.
#[tokio::test]
async fn a_fenced_leader_still_persists_what_it_applied_to_a_store_it_owns() {
    for ack in [Ack::Quorum, Ack::Durable] {
        let factory = Factory::default();
        let old = wrote_two(
            &factory,
            Settings {
                ack,
                persist_interval_ms: 0,
                ..Settings::default()
            },
        )
        .await;
        factory.controls.block_flush.store(true, Ordering::SeqCst);
        let commit = |value: &'static str| {
            let old = old.clone();
            tokio::spawn(async move { old.commit(set("b", "x", value, None)).await })
        };
        let first = commit("2");
        factory.controls.entered.notified().await;
        let second = commit("3");
        until("both writes apply", || old.positions().tail == 2).await;
        take_a(&factory, &old).await;
        factory.controls.release.notify_one();
        assert_eq!(first.await.unwrap(), Ok(2));
        assert_eq!(second.await.unwrap(), Ok(3));
        until("both writes persist", || old.positions().tail == 0).await;
        let next = Materialized::open(&factory, "kv", "b").await.unwrap();
        assert_eq!(next.progress().await.unwrap().sequence, 3);
    }
}

/// A truncation pass already reading its checkpoints when the leadership is fenced cuts nothing.
#[tokio::test]
async fn a_fence_stops_a_truncation_under_way() {
    let factory = Factory::default();
    let controls = &factory.controls;
    let old = wrote_two(
        &factory,
        Settings {
            truncate_entries: 4,
            ..Settings::default()
        },
    )
    .await;
    let truncated = old.positions().truncated;
    controls.block_checkpoint_read.store(true, Ordering::SeqCst);
    for _ in 0..4 {
        old.commit(set("b", "x", "busy", None)).await.unwrap();
    }
    controls.entered.notified().await;
    take_a(&factory, &old).await;
    controls.release.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(old.positions().truncated, truncated);
}

/// The fence belongs to one leadership. A voter that steps down holds no database, so like any follower it is ready,
/// and it may lead again.
#[tokio::test]
async fn a_fence_ends_with_its_leadership() {
    let factory = Factory::default();
    let old = wrote_two(&factory, Settings::default()).await;
    take_a(&factory, &old).await;
    let term = old.current().unwrap().term;
    let (roles, events) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(old.clone().apply_events(events, old.positions().committed));
    let role = |leader| {
        let event = super::super::quorum::Event::Role { leader, term };
        assert!(roles.send(event).is_ok());
    };
    role(false);
    old.fenced_is(false).await;
    assert!(!old.serving());
    assert_eq!(
        old.commit(set("b", "x", "follower", None)).await,
        Err(CommitError::NotLeader)
    );
    role(true);
    until("it leads again", || old.serving()).await;
    assert!(!old.fenced());
}
