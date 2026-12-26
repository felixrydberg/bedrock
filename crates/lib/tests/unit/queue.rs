use prost::Message as _;

use super::*;

#[test]
fn settings_outside_cloudflares_limits_are_refused() {
    let record = Queue {
        version: FORMAT_VERSION,
        owner: "tenant".into(),
        name: "jobs".into(),
        delivery_delay_s: 0,
        retention_s: DEFAULT_RETENTION_S,
        consumer: Some(Consumer::new("worker")),
        created_at: 0,
    };
    assert_eq!(
        Queue::decode_record(&record.encode_to_vec()).unwrap(),
        record
    );
    let mut bad = record.clone();
    bad.retention_s = MIN_RETENTION_S - 1;
    assert!(Queue::decode_record(&bad.encode_to_vec()).is_err());
    for worker in ["w".repeat(records::MAX_NAME + 1), "a/b".into()] {
        let mut bad = record.clone();
        bad.consumer = Some(Consumer::new(&worker));
        assert!(Queue::decode_record(&bad.encode_to_vec()).is_err());
    }
    let mut bad = record;
    bad.consumer.as_mut().unwrap().max_batch_size = MAX_BATCH + 1;
    assert!(Queue::decode_record(&bad.encode_to_vec()).is_err());
}

#[test]
fn an_update_replaces_only_the_record_it_was_planned_from() {
    let consumed_by = |worker: &str| Queue {
        name: "jobs".into(),
        consumer: Some(Consumer::new(worker)),
        ..Default::default()
    };
    let (free, mine, theirs) = (Queue::default(), consumed_by("mine"), consumed_by("theirs"));
    let update = |now: &Queue, was| unchanged(&[("q".into(), now.clone())], "q", &mine, was);
    assert!(update(&free, Some(&free)).is_ok());
    assert!(update(&theirs, Some(&free)).is_err());
    // Its own commit, whose acknowledgment was lost.
    assert!(update(&mine, Some(&free)).is_ok());
    assert!(update(&theirs, None).is_ok());
}
