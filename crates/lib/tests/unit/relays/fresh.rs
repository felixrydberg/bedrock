use super::*;

const SECOND: Duration = Duration::from_secs(1);

fn key() -> Key {
    ("auth".into(), "keys".into())
}

fn answer(ask: &pb::Fresh, head: u64, age: Duration) -> pb::Fresh {
    pb::Fresh {
        head,
        age_ms: millis(age),
        ..ask.clone()
    }
}

#[test]
fn only_fixed_namespaces_of_pushed_datasets_are_askable() {
    assert!(askable("auth", "keys"));
    assert!(askable("quicksilver", "infrastructure"));
    assert!(!askable("auth", "other"));
    assert!(!askable("kv", "keys"));
    assert!(!askable("membership", "gateway.eu-1a"));
}

/// Each tier adds the time it held an answer and its own round trip, so the proof is dated no later than the writer's
/// read, and it stops counting `BOUND` after that.
#[test]
fn every_tier_adds_its_age_and_round_trip() {
    let t0 = crate::monotonic_now();
    let mut relay = Asks::default();
    let mut gateway = Proofs::default();
    gateway.prove(key());
    // The Gateway asks; the relay has no answer, so the ask waits on one upward.
    let ask = gateway.asks(t0).pop().unwrap();
    assert_eq!(relay.ask(7, &ask, t0 + SECOND), None);
    let up = relay.send(t0 + SECOND).pop().unwrap();
    // The writer read head 5 at some point of the relay's 2-second round trip.
    let down = relay.answered(&answer(&up, 5, Duration::ZERO), t0 + 3 * SECOND);
    assert_eq!(down.len(), 1);
    let (subscriber, down) = &down[0];
    assert_eq!((*subscriber, down.id, down.head), (7, ask.id, 5));
    assert_eq!(down.age_ms, 2000);
    // Its 4-second round trip on top: dated t0 - 2 s, before the relay even asked.
    gateway.answer(down, t0 + 4 * SECOND);
    let proven = t0 + 4 * SECOND;
    assert!(gateway.fresh(&key(), Some(5), proven));
    assert!(!gateway.fresh(&key(), Some(4), proven), "head not applied");
    assert!(!gateway.fresh(&key(), None, proven), "scope not validated");
    let expiry = t0 + BOUND - 2 * SECOND;
    assert!(gateway.fresh(&key(), Some(5), expiry - Duration::from_millis(1)));
    assert!(!gateway.fresh(&key(), Some(5), expiry));
}

/// A relay reuses an answer for `REUSE` with the time it held it added; then the next ask waits on a new upward one.
#[test]
fn a_relay_reuses_an_answer_with_its_held_time() {
    let t0 = crate::monotonic_now();
    let mut relay = Asks::default();
    let first = pb::Fresh {
        dataset: "auth".into(),
        namespace: "keys".into(),
        id: 1,
        ..Default::default()
    };
    assert_eq!(relay.ask(1, &first, t0), None);
    let up = relay.send(t0).pop().unwrap();
    relay.answered(&answer(&up, 9, 3 * SECOND), t0 + SECOND);
    let reused = relay.ask(2, &first, t0 + 5 * SECOND).unwrap();
    assert_eq!((reused.head, reused.age_ms), (9, 8000));
    assert!(!relay.wanted());
    assert_eq!(relay.ask(2, &first, t0 + 6 * SECOND), None);
    assert!(relay.wanted(), "a held answer past REUSE asks upward again");
}

/// Asks waiting on one upward ask are merged; another goes up only after `REUSE`, in case the first was lost.
#[test]
fn waiting_asks_merge_into_one_upward_ask() {
    let t0 = crate::monotonic_now();
    let mut relay = Asks::default();
    let ask = |id| pb::Fresh {
        dataset: "auth".into(),
        namespace: "keys".into(),
        id,
        ..Default::default()
    };
    relay.ask(1, &ask(1), t0);
    assert_eq!(relay.send(t0).len(), 1);
    relay.ask(2, &ask(2), t0 + SECOND);
    relay.ask(1, &ask(3), t0 + 2 * SECOND);
    assert!(relay.send(t0 + 2 * SECOND).is_empty());
    relay.ask(2, &ask(4), t0 + REUSE);
    let up = relay.send(t0 + REUSE).pop().unwrap();
    // Each subscriber gets one answer, to its newest ask.
    let mut down = relay.answered(&answer(&up, 1, Duration::ZERO), t0 + REUSE);
    down.sort_by_key(|(subscriber, _)| *subscriber);
    let ids: Vec<_> = down.iter().map(|(s, a)| (*s, a.id)).collect();
    assert_eq!(ids, [(1, 3), (2, 4)]);
}

/// An answer counts only for an ask of this session, and only for the namespace it asked about.
#[test]
fn stray_answers_prove_nothing() {
    let t0 = crate::monotonic_now();
    let mut gateway = Proofs::default();
    gateway.prove(key());
    let ask = gateway.asks(t0).pop().unwrap();
    gateway.answer(
        &pb::Fresh {
            namespace: "other".into(),
            ..answer(&ask, 0, Duration::ZERO)
        },
        t0,
    );
    gateway.answer(
        &pb::Fresh {
            id: ask.id + 1,
            ..answer(&ask, 0, Duration::ZERO)
        },
        t0,
    );
    assert!(!gateway.fresh(&key(), Some(0), t0));
    let ask = gateway.asks(t0).pop().unwrap();
    gateway.reconnect();
    gateway.answer(&answer(&ask, 0, Duration::ZERO), t0);
    assert!(
        !gateway.fresh(&key(), Some(0), t0),
        "answer from an old session"
    );

    let mut relay = Asks::default();
    relay.ask(1, &ask, t0);
    let up = relay.send(t0).pop().unwrap();
    relay.reconnect();
    assert!(
        relay
            .answered(&answer(&up, 0, Duration::ZERO), t0)
            .is_empty()
    );
    assert_eq!(
        relay.send(t0).len(),
        1,
        "waiting asks go up the new session"
    );
    relay.remove(1);
    relay.reconnect();
    assert!(
        relay.send(t0).is_empty(),
        "nothing waits once the subscriber left"
    );
}
