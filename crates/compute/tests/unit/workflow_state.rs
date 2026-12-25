//! The transactions of a workflow instance (#281), without its engine. Model: `docs/spec/workflow.tla`.

use bedrock_lib::workflow::index::Entry;
use rusqlite::Connection;

use super::*;

/// An instance's rows and alarm.
struct Instance {
    db: Connection,
    alarm: Option<u64>,
}

impl Instance {
    fn new() -> Self {
        let mut db = Connection::open_in_memory().unwrap();
        crate::actors::storage::restrict(&mut db).unwrap();
        let mut instance = Instance { db, alarm: None };
        let create = Request::Create {
            id: "one".into(),
            params: "1".into(),
            success_retention_ms: None,
            error_retention_ms: None,
        };
        assert_eq!(instance.call(create, 100), Reply::Done);
        assert_eq!(instance.alarm, Some(100));
        instance
    }

    fn commit<R>(&mut self, f: impl FnOnce(&Transaction<'_>) -> Result<(R, Alarm)>) -> R {
        let tx = self.db.transaction().unwrap();
        let (reply, alarm) = f(&tx).unwrap();
        tx.commit().unwrap();
        self.alarm = alarm.unwrap_or(self.alarm);
        reply
    }

    fn call(&mut self, request: Request, now: u64) -> Reply {
        self.commit(|tx| call(tx, &request, now))
    }

    fn engine(&mut self, op: Json, now: u64) -> Json {
        let op: Engine = serde_json::from_value(op).unwrap();
        self.commit(|tx| engine(tx, &op, now))
    }

    fn send(&mut self, payload: &str, now: u64) -> Reply {
        let event = Request::SendEvent {
            kind: "x".into(),
            payload: payload.into(),
        };
        self.call(event, now)
    }

    fn due(&mut self, now: u64) -> Due {
        self.commit(|tx| due(tx, now))
    }

    fn status(&mut self) -> String {
        match self.call(Request::Status, 0) {
            Reply::Status { status, .. } => status,
            other => panic!("{other:?}"),
        }
    }
}

fn start(key: &str) -> Json {
    json!({"do": "start", "key": key, "attempts": 1, "wake": 500})
}

fn record(key: &str) -> Json {
    json!({"do": "record", "key": key, "attempts": 1, "wake": null, "output": "7"})
}

fn take(wake: u64) -> Json {
    json!({"do": "take", "key": "w", "type": "x", "wake": wake, "late": "late"})
}

fn wait(wake: u64) -> Json {
    json!({"do": "wait", "wake": wake, "types": ["x"]})
}

#[test]
fn an_event_before_during_and_after_its_wait_is_taken_once() {
    let mut i = Instance::new();
    // Before its wait, and two of a type in their order.
    i.send("1", 110);
    i.send("2", 120);
    assert_eq!(i.engine(json!({"do": "begin"}), 130)["steps"], json!([]));
    assert_eq!(
        i.engine(take(900), 140),
        json!({"output": r#"["o",[["payload",1],["timestamp",["d",110]],["type","x"]]]"#})
    );
    let steps = i.engine(json!({"do": "begin"}), 150)["steps"].clone();
    assert_eq!(steps[0]["done"], true);
    let second = i.engine(take(900), 160).to_string();
    assert!(second.contains(r#"[\"payload\",2]"#), "{second}");
    // After the wait looked and before the event ends.
    assert_eq!(i.engine(take(900), 170), json!({}));
    i.send("3", 180);
    i.engine(wait(900), 190);
    assert_eq!(i.alarm, Some(190), "the event would wait for the timeout");
    // While it waits. An event comes first even when the time is up.
    i.engine(json!({"do": "begin"}), 200);
    i.engine(take(900), 200);
    i.engine(wait(900), 210);
    assert_eq!((i.alarm, i.status()), (Some(900), "waiting".into()));
    i.send("4", 220);
    assert_eq!(i.alarm, Some(220));
    i.engine(json!({"do": "begin"}), 950);
    assert!(i.engine(take(900), 950)["output"].is_string());
    // None came: the wait fails for good, and a later event stays for the next one.
    let late = json!({"error": r#"["e","Error","late",""]"#});
    assert_eq!(i.engine(take(900), 960), late);
    i.send("5", 970);
    assert!(i.engine(take(900), 980)["output"].is_string());
}

#[test]
fn a_paused_ended_or_restarted_instance_starts_and_records_nothing_wrong() {
    // Paused during a step, which is still recorded; no other starts.
    let mut i = Instance::new();
    i.engine(json!({"do": "begin"}), 100);
    assert_eq!(i.engine(start("a"), 100), true);
    i.call(Request::Pause, 110);
    assert_eq!(i.status(), "waitingForPause");
    assert_eq!(i.engine(record("a"), 120), true);
    assert_eq!(i.engine(start("b"), 120), false);
    assert_eq!(i.engine(take(900), 120), Json::Null);
    i.engine(wait(120), 130);
    assert_eq!((i.status(), i.alarm), ("paused".into(), None));
    // An event does not wake it, and is there when it goes on.
    i.send("1", 140);
    assert_eq!(i.alarm, None);
    i.call(Request::Resume, 150);
    assert_eq!((i.status(), i.alarm), ("queued".into(), Some(150)));
    i.engine(json!({"do": "begin"}), 160);
    assert!(i.engine(take(900), 160)["output"].is_string());

    // Its host died during the step: the next event completes the pause. So does one on its way to a sleeping one.
    i.call(Request::Pause, 170);
    assert_eq!(i.engine(json!({"do": "begin"}), 180), Json::Null);
    assert_eq!((i.status(), i.alarm), ("paused".into(), None));

    // An engine from before a restart, whatever is called meanwhile.
    for meanwhile in [
        vec![],
        vec![Request::Pause],
        vec![Request::Pause, Request::Resume],
    ] {
        let mut i = Instance::new();
        i.engine(json!({"do": "begin"}), 100);
        i.engine(start("a"), 100);
        i.call(Request::Restart, 110);
        for request in meanwhile {
            i.call(request, 120);
        }
        let (status, alarm) = (i.status(), i.alarm);
        assert_eq!(i.engine(record("a"), 130), false);
        assert_eq!(i.engine(start("b"), 130), false);
        i.engine(wait(900), 130);
        i.engine(json!({"do": "finish", "output": "1"}), 130);
        assert_eq!((i.status(), i.alarm), (status, alarm));
        i.call(Request::Resume, 140);
        assert_eq!(i.engine(json!({"do": "begin"}), 150)["steps"], json!([]));
    }

    // An ended one takes no event and no pause, and starts over.
    let ends: [fn(&mut Instance); 2] = [
        |i| {
            i.call(Request::Terminate, 100);
        },
        |i| {
            i.engine(json!({"do": "begin"}), 100);
            i.engine(json!({"do": "finish", "output": "1"}), 100);
        },
    ];
    for end in ends {
        let mut i = Instance::new();
        end(&mut i);
        // Not listed: it comes back to add itself.
        assert_eq!(i.alarm, Some(100 + 60_000));
        for reply in [
            i.send("1", 110),
            i.call(Request::Pause, 110),
            i.call(Request::Terminate, 110),
        ] {
            let ended = matches!(
                reply,
                Reply::Refused {
                    code: Refusal::Ended,
                    ..
                }
            );
            assert!(ended, "{reply:?}");
        }
        assert_eq!(i.engine(json!({"do": "begin"}), 120), Json::Null);
        i.call(Request::Restart, 130);
        assert_eq!((i.status(), i.alarm), ("queued".into(), Some(130)));
    }
}

#[test]
fn bad_calls_change_nothing() {
    let mut i = Instance::new();
    let mut refused = |request| match i.call(request, 100) {
        Reply::Refused { code, .. } => code,
        other => panic!("{other:?}"),
    };
    let event = |kind: &str, payload: String| Request::SendEvent {
        kind: kind.into(),
        payload,
    };
    let create = |id: &str| Request::Create {
        id: id.into(),
        params: "1".into(),
        success_retention_ms: None,
        error_retention_ms: None,
    };
    assert_eq!(refused(create("one")), Refusal::Exists);
    assert_eq!(refused(create("")), Refusal::Invalid);
    assert_eq!(refused(event("a b", "1".into())), Refusal::Invalid);
    let large = format!("\"{}\"", "x".repeat(MAX_VALUE));
    assert_eq!(refused(event("x", large)), Refusal::Invalid);
    for _ in 0..MAX_EVENTS {
        i.send("1", 100);
    }
    assert!(matches!(i.send("1", 100), Reply::Refused { .. }));

    let mut db = Connection::open_in_memory().unwrap();
    let tx = db.transaction().unwrap();
    let (reply, alarm) = call(&tx, &Request::Pause, 0).unwrap();
    let missing = matches!(
        reply,
        Reply::Refused {
            code: Refusal::Missing,
            ..
        }
    );
    assert!(missing && alarm.is_none(), "{reply:?}");
}

#[test]
fn an_instance_adds_itself_and_is_gone_after_its_retention() {
    const WEEK: u64 = 7 * 86_400_000;
    let entry = || Entry {
        id: "one".into(),
        created_ms: 100,
    };
    let mut i = Instance::new();
    assert_eq!(i.due(100), Due::Run(Some(entry())));
    i.engine(json!({"do": "begin"}), 100);
    i.engine(json!({"do": "finish", "output": "1"}), 200);
    assert_eq!(i.alarm, Some(60_200));
    // Ended and not listed: past its retention it goes all the same.
    let mut unlisted = Instance::new();
    unlisted.engine(json!({"do": "begin"}), 100);
    unlisted.engine(json!({"do": "finish", "output": "1"}), 200);
    // An add shortly before its end still has a minute to arrive or be refused.
    assert_eq!(unlisted.due(199 + WEEK), Due::Add(entry()));
    assert_eq!(unlisted.alarm, Some(60_199 + WEEK));
    assert_eq!(unlisted.due(60_199 + WEEK), Due::Remove("one".into()));
    // Until then it adds itself, also while the index does not answer.
    assert_eq!(i.due(60_200), Due::Add(entry()));
    assert_eq!(i.alarm, Some(120_200));
    i.commit(|tx| listed(tx, 120_200));
    assert_eq!(i.alarm, Some(200 + WEEK));
    assert_eq!(i.due(130_000), Due::Wait);
    assert_eq!(i.alarm, Some(200 + WEEK));

    // A restart that commits first keeps it, listed.
    i.call(Request::Restart, 200 + WEEK);
    assert_eq!(i.due(200 + WEEK), Due::Run(None));
    i.engine(json!({"do": "begin"}), 200 + WEEK);
    i.engine(json!({"do": "finish", "error": "1"}), 300 + WEEK);
    assert_eq!(i.alarm, Some(300 + 2 * WEEK));

    // Once retention has begun nothing brings it back, and it tries until its entry is gone.
    for now in [300 + 2 * WEEK, 400 + 2 * WEEK] {
        assert_eq!(i.due(now), Due::Remove("one".into()));
        assert_eq!(i.alarm, Some(now + 60_000));
    }
    for call in [Request::Status, Request::Restart] {
        let reply = i.call(call, 500 + 2 * WEEK);
        let missing = matches!(
            reply,
            Reply::Refused {
                code: Refusal::Missing,
                ..
            }
        );
        assert!(missing, "{reply:?}");
    }
}

#[test]
fn retention_is_a_minute_to_thirty_days_and_one_each_for_success_and_error() {
    let create = |ms: u64| Request::Create {
        id: "two".into(),
        params: "1".into(),
        success_retention_ms: Some(ms),
        error_retention_ms: Some(120_000),
    };
    let mut db = Connection::open_in_memory().unwrap();
    for ms in [59_999, 30 * 86_400_000 + 1] {
        let tx = db.transaction().unwrap();
        let (reply, _) = call(&tx, &create(ms), 0).unwrap();
        assert!(matches!(reply, Reply::Refused { .. }), "{ms}");
    }
    for (end, ends) in [
        (json!({"output": "1"}), 60_000),
        (json!({"error": "1"}), 120_000),
    ] {
        let mut i = Instance::new();
        i.db = Connection::open_in_memory().unwrap();
        assert_eq!(i.call(create(60_000), 100), Reply::Done);
        i.commit(|tx| listed(tx, 100));
        i.engine(json!({"do": "begin"}), 100);
        let mut finish = end;
        finish["do"] = "finish".into();
        i.engine(finish, 200);
        assert_eq!(i.alarm, Some(200 + ends));
    }
}

#[test]
fn an_add_answered_late_leaves_it_a_minute_before_retention() {
    const DONE: u64 = 7 * 86_400_000 + 200;
    let mut i = Instance::new();
    i.engine(json!({"do": "begin"}), 100);
    i.engine(json!({"do": "finish", "output": "1"}), 200);
    i.commit(|tx| listed(tx, DONE));
    assert_eq!(i.alarm, Some(DONE + 60_000));
}
