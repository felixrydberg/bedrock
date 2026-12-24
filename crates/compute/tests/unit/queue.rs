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
    assert!(run(&mut db, |tx| send(tx, &messages, 0, 1000, 4)));
    assert!(!run(&mut db, |tx| send(tx, &messages[..1], 0, 1000, 4)));
    let first = run(&mut db, |tx| pick(tx, &record, 1000)).unwrap();
    assert_eq!(first.messages.len(), 2);
    assert!(run(&mut db, |tx| pick(tx, &record, 1000)).is_none());
    let outcome = Report {
        lease: first.lease,
        acked: vec!["a".into()],
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &outcome, &record, 1000));
    assert_eq!(held(&mut db), (1, 2));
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
    assert!(run(&mut db, |tx| send(tx, &messages, 0, 0, 100)));
    let first = run(&mut db, |tx| pick(tx, &record, 0)).unwrap();
    let refused = Report {
        lease: first.lease,
        refused: true,
        ..Default::default()
    };
    run(&mut db, |tx| report(tx, &refused, &record, 0));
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

#[test]
fn retention_drops_what_nobody_consumes() {
    let mut record = record("");
    record.consumer = None;
    let mut db = Connection::open_in_memory().unwrap();
    assert!(run(&mut db, |tx| send(tx, &[message("a")], 0, 0, 100)));
    assert_eq!(
        run(&mut db, |tx| next_alarm(tx, &record, 0)),
        Some(RECHECK_MS)
    );
    run(&mut db, |tx| expire(tx, &record, 3_600_000));
    assert_eq!(held(&mut db), (0, 0));
}
