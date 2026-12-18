use super::*;
use crate::relays::Subscriber;
use crate::replication::log::Watched;
use crate::replication::{Event, Operation, pb};
use crate::transport::Peers;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use tokio::sync::mpsc;

const COMMITTED: u64 = 1_700_000_000_000;

fn clock() -> u64 {
    COMMITTED + 250
}

fn relay() -> Hub {
    Hub::relay(
        "cell".into(),
        1,
        Arc::new(Peers::new(&Admin::new())),
        Vec::new(),
        Vec::new(),
        None,
    )
    .with_clock(clock)
}

fn event(namespace: &str, sequence: u64) -> Event {
    Event {
        dataset: "auth".into(),
        namespace: namespace.into(),
        stream: "auth-0".into(),
        sequence,
        epoch: 1,
        committed_at: COMMITTED,
        key: b"key".to_vec(),
        operation: Operation::Set(vec![7; 32]),
    }
}

/// Series, not descriptor lines, in the `/metrics` body.
fn series(admin: &Admin) -> usize {
    admin
        .render()
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .count()
}

#[test]
fn series_count_stays_low_cardinality_across_namespaces() {
    let hub = relay();
    let admin = Admin::new();
    register(&admin, &hub, "cell", "c1");

    for n in 0..10 {
        hub.publish(event(&format!("ns-{n}"), 1));
    }
    let small = series(&admin);

    for n in 10..1_001 {
        hub.publish(event(&format!("ns-{n}"), 1));
    }
    let rendered = admin.render();
    assert_eq!(series(&admin), small, "{rendered}");
    assert!(
        rendered.contains(
            r#"bedrock_relay_events_in_total{tier="cell",cell="c1",dataset="auth"} 1001"#
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"bedrock_relay_lag_seconds_count{tier="cell",cell="c1",dataset="auth"} 1001"#
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"bedrock_relay_lag_seconds_sum{tier="cell",cell="c1",dataset="auth"} 250.25"#
        ),
        "{rendered}"
    );
}

#[test]
fn full_queue_disconnects_are_counted_by_service() {
    let hub = relay();
    let admin = Admin::new();
    register(&admin, &hub, "cell", "c1");
    let (tx, _rx) = mpsc::channel(1);
    hub.0.subscribers.lock().unwrap().insert(
        1,
        Subscriber {
            tx,
            bytes: Arc::new(AtomicUsize::new(0)),
            events: Arc::new(AtomicUsize::new(0)),
            closed: Arc::new(Watched::new(false)),
            follows: BTreeMap::new(),
            ranges: Default::default(),
            changed: Arc::new(Watched::new(0)),
            caller_service: None,
            member: Some(pb::Member {
                service: "cdn".into(),
                node_id: "cdn-1".into(),
                ..Default::default()
            }),
            child: None,
            pushed: BTreeMap::new(),
            ranges_acked: BTreeMap::new(),
            reported: BTreeMap::new(),
        },
    );
    hub.followed(1, "cdn");
    hub.followed(1, "kv");
    hub.followed(1, "unrecognized-custom");
    hub.drop_full(1);
    let rendered = admin.render();
    assert!(
        rendered.contains(
            r#"bedrock_relay_follows_total{tier="cell",cell="c1",service="cdn",dataset="cdn"} 1"#
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"bedrock_relay_follows_total{tier="cell",cell="c1",service="cdn",dataset="kv"} 1"#
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"bedrock_relay_follows_total{tier="cell",cell="c1",service="cdn",dataset="other"} 1"#
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"bedrock_relay_full_queue_disconnects_total{tier="cell",cell="c1",service="cdn"} 1"#
        ),
        "{rendered}"
    );
}

#[test]
fn follow_metrics_attribute_authenticated_caller_without_member() {
    let hub = relay();
    let admin = Admin::new();
    register(&admin, &hub, "cell", "c1");
    let (tx_auth, _rx_auth) = mpsc::channel(1);
    let (tx_anon, _rx_anon) = mpsc::channel(1);
    {
        let mut subs = hub.0.subscribers.lock().unwrap();
        subs.insert(
            1,
            Subscriber {
                tx: tx_auth,
                bytes: Arc::new(AtomicUsize::new(0)),
                events: Arc::new(AtomicUsize::new(0)),
                closed: Arc::new(Watched::new(false)),
                follows: BTreeMap::new(),
                ranges: Default::default(),
                changed: Arc::new(Watched::new(0)),
                caller_service: Some("kv".into()),
                member: None,
                child: None,
                pushed: BTreeMap::new(),
                ranges_acked: BTreeMap::new(),
                reported: BTreeMap::new(),
            },
        );
        subs.insert(
            2,
            Subscriber {
                tx: tx_anon,
                bytes: Arc::new(AtomicUsize::new(0)),
                events: Arc::new(AtomicUsize::new(0)),
                closed: Arc::new(Watched::new(false)),
                follows: BTreeMap::new(),
                ranges: Default::default(),
                changed: Arc::new(Watched::new(0)),
                caller_service: None,
                member: None,
                child: None,
                pushed: BTreeMap::new(),
                ranges_acked: BTreeMap::new(),
                reported: BTreeMap::new(),
            },
        );
    }
    hub.followed(1, "quicksilver");
    hub.followed(2, "quicksilver");
    let rendered = admin.render();
    assert!(
        rendered.contains(
            r#"bedrock_relay_follows_total{tier="cell",cell="c1",service="kv",dataset="quicksilver"} 1"#
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"bedrock_relay_follows_total{tier="cell",cell="c1",service="none",dataset="quicksilver"} 1"#
        ),
        "{rendered}"
    );
}
