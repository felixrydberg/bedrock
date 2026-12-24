use super::*;
use rusqlite::Connection;

fn record(dlq: &str) -> Queue {
    Queue {
        version: queue::FORMAT_VERSION,
        owner: "tenant".into(),
        name: "jobs".into(),
        delivery_delay_s: 0,
        retention_s: 3600,
        consumer: Some(queue::Consumer {
            max_batch_size: 2,
            max_retries: 1,
            dead_letter_queue: dlq.into(),
            ..queue::Consumer::new("worker")
        }),
        created_at: 0,
    }
}

fn message(id: &str) -> Message {
    Message {
        id: id.into(),
        content_type: 0,
        delay_s: None,
        body: b"{}".to_vec(),
    }
}

fn run<R>(db: &mut Connection, f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<R>) -> R {
    let tx = db.transaction().unwrap();
    schema(&tx).unwrap();
    let out = f(&tx).unwrap();
    tx.commit().unwrap();
    out
}

fn held(db: &mut Connection) -> (u32, u64) {
    run(db, |tx| {
        tx.query_row(
            "SELECT (SELECT count(*) FROM messages), bytes FROM state",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
    })
}

/// A full batch is leased once; acknowledged messages go, the rest come back until their attempts are spent.
#[test]
fn a_message_is_delivered_until_acknowledged_or_out_of_attempts() {
    let record = record("");
    let mut db = Connection::open_in_memory().unwrap();
    let messages = [message("a"), message("b")];
    let full = 2 * (2 + ROW_BYTES);
    assert!(run(&mut db, |tx| send(tx, &messages, 0, 1000, full)));
    assert!(!run(&mut db, |tx| send(tx, &messages[..1], 0, 1000, full)));
    let first = run(&mut db, |tx| pick(tx, &record, 1000)).unwrap();
    assert_eq!(first.messages.len(), 2);
    assert!(run(&mut db, |tx| pick(tx, &record, 1000)).is_none());
    let outcome = Report {
        lease: first.lease,
        acked: vec!["a".into()],
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &outcome, &record, 1000));
    assert_eq!(held(&mut db), (1, 2 + ROW_BYTES));
    // Not a full batch: it waits out the batch timeout, which the alarm follows.
    assert!(run(&mut db, |tx| pick(tx, &record, 1000)).is_none());
    let alarm = run(&mut db, |tx| next_alarm(tx, &record, 1000)).unwrap();
    assert_eq!(alarm, 6000);
    let second = run(&mut db, |tx| pick(tx, &record, alarm)).unwrap();
    assert_eq!(second.messages[0].attempts, 2);
    // A stale report changes nothing, and the last attempt failing deletes.
    let stale = Report {
        lease: first.lease,
        acked: vec!["b".into()],
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &stale, &record, alarm));
    assert_eq!(held(&mut db).0, 1);
    let failed = Report {
        lease: second.lease,
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &failed, &record, alarm));
    assert_eq!(held(&mut db), (0, 0));
    assert_eq!(run(&mut db, |tx| next_alarm(tx, &record, alarm)), None);
}

/// An expired lease counts as a failed attempt, a refused delivery does not, and a spent message is kept until the
/// dead-letter queue has it.
#[test]
fn a_spent_message_waits_for_the_dead_letter_queue() {
    let record = record("dlq");
    let mut db = Connection::open_in_memory().unwrap();
    let messages = [message("a"), message("b")];
    assert!(run(&mut db, |tx| send(tx, &messages, 0, 0, u64::MAX)));
    let first = run(&mut db, |tx| pick(tx, &record, 0)).unwrap();
    let refused = Report {
        lease: first.lease,
        refused: true,
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &refused, &record, 0));
    // Deliveries wait, and nothing spins until then.
    assert!(run(&mut db, |tx| pick(tx, &record, 0)).is_none());
    let alarm = run(&mut db, |tx| next_alarm(tx, &record, 0));
    assert_eq!(alarm, Some(REFUSED_BACKOFF_MS));
    let mut now = REFUSED_BACKOFF_MS;
    for attempt in 1..=2 {
        let batch = run(&mut db, |tx| pick(tx, &record, now)).unwrap();
        assert_eq!(batch.messages[0].attempts, attempt);
        now = run(&mut db, |tx| next_alarm(tx, &record, now)).unwrap();
        run(&mut db, |tx| expire(tx, &record, now));
    }
    let dead = run(&mut db, |tx| pick(tx, &record, now)).unwrap();
    assert!(dead.dead);
    assert_eq!(dead.messages.len(), 2);
    let moved = Report {
        lease: dead.lease,
        acked: vec!["a".into(), "b".into()],
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &moved, &record, now));
    assert_eq!(held(&mut db), (0, 0));
}

/// The alarm follows the message that fills a batch, not only the timeout of the first.
#[test]
fn delayed_messages_that_fill_a_batch_do_not_wait_out_the_timeout() {
    let mut record = record("");
    record.consumer.as_mut().unwrap().max_batch_timeout_s = 60;
    let mut db = Connection::open_in_memory().unwrap();
    let delayed = [message("a"), message("b"), message("c")].map(|mut m| {
        m.delay_s = Some(30);
        m
    });
    run(&mut db, |tx| send(tx, &delayed[..1], 0, 0, u64::MAX >> 1));
    let alarm = run(&mut db, |tx| next_alarm(tx, &record, 0));
    assert_eq!(alarm, Some(90_000), "a partial batch waits out the timeout");
    run(&mut db, |tx| send(tx, &delayed[1..], 0, 0, u64::MAX >> 1));
    let alarm = run(&mut db, |tx| next_alarm(tx, &record, 0));
    assert_eq!(alarm, Some(30_000));
    let leased = run(&mut db, |tx| pick(tx, &record, 30_000)).unwrap();
    assert_eq!(leased.messages.len(), 2);
}

#[test]
fn retention_drops_what_nobody_consumes() {
    let mut record = record("");
    record.consumer = None;
    let mut db = Connection::open_in_memory().unwrap();
    assert!(run(&mut db, |tx| send(tx, &[message("a")], 0, 0, u64::MAX)));
    assert_eq!(
        run(&mut db, |tx| next_alarm(tx, &record, 0)),
        Some(RECHECK_MS)
    );
    run(&mut db, |tx| expire(tx, &record, 3_600_000));
    assert_eq!(held(&mut db), (0, 0));
}

/// Two messages delivered until they are spent, and the lease of their move.
fn dead(db: &mut Connection, record: &Queue) -> Leased {
    let messages = [message("a"), message("b")];
    assert!(run(db, |tx| send(tx, &messages, 0, 0, u64::MAX)));
    for _ in 0..2 {
        let lease = run(db, |tx| pick(tx, record, 0)).unwrap().lease;
        let failed = Report {
            lease,
            ..Default::default()
        };
        run(db, |tx| report(tx, &failed, record, 0));
    }
    let moving = run(db, |tx| pick(tx, record, 0)).unwrap();
    assert!(moving.dead);
    moving
}

/// A dead-letter queue that fails its moves keeps the messages, and does not hold up the others.
#[test]
fn a_failed_move_waits_while_deliveries_go_on() {
    let record = record("dlq");
    let mut db = Connection::open_in_memory().unwrap();
    let failed = Report {
        lease: dead(&mut db, &record).lease,
        refused: true,
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &failed, &record, 0));
    let alarm = run(&mut db, |tx| next_alarm(tx, &record, 0));
    assert_eq!(alarm, Some(RECHECK_MS));
    let more = [message("c"), message("d")];
    assert!(run(&mut db, |tx| send(tx, &more, 0, 0, u64::MAX)));
    let live = run(&mut db, |tx| pick(tx, &record, 0)).unwrap();
    assert!(!live.dead);
    let acked = Report {
        lease: live.lease,
        acked: vec!["c".into(), "d".into()],
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &acked, &record, 0));
    let again = run(&mut db, |tx| pick(tx, &record, RECHECK_MS)).unwrap();
    assert!(again.dead);
    assert_eq!(again.messages.len(), 2);
}

/// Two queues that are each other's dead-letter queue: a message sent back before its move's report arrives stays.
#[test]
fn a_message_that_comes_back_survives_the_report_of_its_move() {
    let record = record("dlq");
    let mut db = Connection::open_in_memory().unwrap();
    let moved = Report {
        lease: dead(&mut db, &record).lease,
        acked: vec!["a".into(), "b".into()],
        ..Default::default()
    };
    assert!(run(&mut db, |tx| send(tx, &[message("a")], 0, 0, u64::MAX)));
    run(&mut db, |tx| report(tx, &moved, &record, 0));
    assert_eq!(held(&mut db), (1, 2 + ROW_BYTES));
    let back = run(&mut db, |tx| pick(tx, &record, 5000)).unwrap();
    assert!(!back.dead);
    assert_eq!(back.messages[0].attempts, 1);
}

/// Retention goes on while a delivery runs, and never drops what is leased.
#[test]
fn retention_does_not_wait_for_a_delivery() {
    let record = record("");
    let mut db = Connection::open_in_memory().unwrap();
    let messages = [message("a"), message("b"), message("c")];
    assert!(run(&mut db, |tx| send(tx, &messages, 0, 0, u64::MAX)));
    let now = 3_600_000 - 1;
    assert!(run(&mut db, |tx| pick(tx, &record, now)).is_some());
    let alarm = run(&mut db, |tx| next_alarm(tx, &record, now)).unwrap();
    assert_eq!(alarm, now + 1);
    run(&mut db, |tx| expire(tx, &record, alarm));
    assert_eq!(held(&mut db).0, 2);
    let lease = run(&mut db, |tx| next_alarm(tx, &record, alarm)).unwrap();
    assert!(lease > alarm);
}

/// Whose Workers fail to start with what it answers.
struct Failing(fn() -> Error);

#[async_trait]
impl Executor for Failing {
    async fn start(&self, _: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        Err((self.0)())
    }
}

/// A Worker stopped by a limit while loading failed its batch, once; any other failed start ran nothing.
#[tokio::test]
async fn only_a_limit_stop_while_loading_costs_an_attempt() {
    let batch = Batch {
        queue: "jobs".into(),
        messages: Vec::new(),
    };
    let limit = Failing(|| Error::Limit(bedrock_lib::deploy::Limit::Cpu));
    let stopped = consume(&limit, "worker", "tenant", &batch).await;
    assert!(matches!(stopped, Err(Error::Limit(_))));
    let missing = Failing(|| Error::Unsupported("no active deployment".into()));
    let refused = consume(&missing, "worker", "tenant", &batch).await;
    assert!(matches!(refused, Err(Error::Refused(_))));
}
