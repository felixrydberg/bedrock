use super::*;

fn event(key: &[u8], operation: Operation) -> Event {
    Event {
        dataset: "quicksilver".into(),
        namespace: "infrastructure".into(),
        stream: stream("quicksilver", 0),
        sequence: 1,
        epoch: 2,
        committed_at: 1_700_000_000_000,
        key: key.to_vec(),
        operation,
    }
}

#[test]
fn events_round_trip_through_protobuf_and_validate_shape() {
    let set = event(b"k", Operation::Set(b"v".to_vec()));
    let delete = event(b"k", Operation::Delete);
    let bulk = event(
        b"",
        Operation::Bulk(vec![
            (b"a".to_vec(), Some(b"1".to_vec())),
            (b"b".to_vec(), None),
        ]),
    );
    for original in [&set, &delete, &bulk] {
        assert!(original.well_formed());
        assert_eq!(Event::from(pb::Event::from(original.clone())), *original);
    }
    assert_eq!(
        bulk.changes(),
        vec![
            (b"a".as_slice(), Some(b"1".as_slice())),
            (b"b".as_slice(), None),
        ]
    );
    assert!(!event(b"", Operation::Delete).well_formed());
    assert!(!event(b"k", Operation::Bulk(vec![(b"a".to_vec(), None)])).well_formed());
    assert!(!event(b"", Operation::Bulk(Vec::new())).well_formed());
    assert!(!event(b"", Operation::Bulk(vec![(Vec::new(), None)])).well_formed());
}
