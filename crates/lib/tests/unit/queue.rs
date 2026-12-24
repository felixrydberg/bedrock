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
