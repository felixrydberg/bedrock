use rusqlite::Connection;

use super::*;

fn entry(id: &str, created_ms: u64) -> Entry {
    Entry {
        id: id.into(),
        created_ms,
    }
}

fn run<R>(db: &mut Connection, f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>) -> R {
    let tx = db.transaction().unwrap();
    tx.execute_batch(SCHEMA).unwrap();
    let out = f(&tx).unwrap();
    tx.commit().unwrap();
    out
}

fn page(db: &mut Connection, after: Option<Entry>) -> (Vec<String>, bool) {
    let page = run(db, |tx| {
        list(
            tx,
            &List {
                after: after.clone(),
                limit: 2,
            },
        )
    });
    let ids = page.entries.into_iter().map(|e| e.id).collect();
    (ids, page.more)
}

/// Pages go by creation, then ID, also when entries come and go between them. A second add changes nothing.
#[test]
fn pages_follow_creation_while_instances_come_and_go() {
    let mut db = Connection::open_in_memory().unwrap();
    for e in [
        entry("b", 1),
        entry("a", 1),
        entry("c", 2),
        entry("d", 3),
        entry("a", 9),
    ] {
        run(&mut db, |tx| add(tx, &e));
    }
    assert_eq!(page(&mut db, None), (vec!["a".into(), "b".into()], true));
    run(&mut db, |tx| remove(tx, "b"));
    run(&mut db, |tx| remove(tx, "b"));
    run(&mut db, |tx| add(tx, &entry("e", 4)));
    let after = Some(entry("b", 1));
    assert_eq!(page(&mut db, after), (vec!["c".into(), "d".into()], true));
    let after = Some(entry("d", 3));
    assert_eq!(page(&mut db, after), (vec!["e".into()], false));
}

#[test]
fn an_add_is_late_after_its_limit() {
    let limit = ADD_LIMIT.as_millis() as u64;
    assert!(!late(1_000, 1_000 + limit));
    assert!(late(1_000, 1_001 + limit));
    // A sender whose clock is ahead.
    assert!(!late(2_000, 1_000));
}
