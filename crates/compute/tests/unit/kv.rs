use super::*;
use bedrock_lib::kv::Mutation;

fn value(bytes: usize, expiration: u64) -> Stored {
    Stored {
        value: vec![7; bytes],
        metadata: Some("{\"kind\":\"test\"}".into()),
        expiration,
    }
}

fn write(changes: Vec<(&[u8], Option<Stored>)>) -> Write {
    Write {
        changes: changes
            .into_iter()
            .map(|(key, value)| Mutation {
                key: key.to_vec(),
                value,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

#[test]
fn bulk_validates_every_mutation_before_resolving_duplicate_keys() {
    let valid = write(vec![
        (b"key", Some(value(8, 0))),
        (b"key", None),
        (b"other", Some(value(4, 0))),
    ]);
    let resolved = validate_write(&valid, 1000).unwrap();
    assert_eq!(resolved.len(), 2);
    assert_eq!(resolved[b"key".as_slice()], None);
    assert_eq!(resolved[b"other".as_slice()], Some(value(4, 0)));

    let invalid = write(vec![(b"key", Some(value(1, 2))), (b"key", None)]);
    assert_eq!(
        validate_write(&invalid, 1000).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    for key in [b"".as_slice(), b".", b"..", &[0xff]] {
        assert!(validate_write(&write(vec![(key, None)]), 0).is_err());
    }
    assert!(validate_write(&write(Vec::new()), 0).is_err());
}

#[test]
fn relative_ttl_is_resolved_at_holder_admission_after_routing_delay() {
    let mut request = write(vec![(b"key", Some(value(3, 0)))]);
    request.changes[0].expiration_ttl = Some(60);
    let resolved = validate_write(&request, 25_000).unwrap();
    assert_eq!(resolved[b"key".as_slice()].as_ref().unwrap().expiration, 85);
    assert_eq!(request.changes[0].value.as_ref().unwrap().expiration, 0);
    request.changes[0].expiration_ttl = Some(59);
    assert!(validate_write(&request, 25_000).is_err());
    request.changes[0].expiration_ttl = Some(u64::MAX);
    assert!(validate_write(&request, 25_000).is_err());
    request.changes[0].expiration_ttl = Some(60);
    request.changes[0].value.as_mut().unwrap().expiration = 90;
    assert!(validate_write(&request, 25_000).is_err());
}

#[test]
fn quota_replaces_old_bytes_and_deletes_charge_even_if_value_expired() {
    let old = value(30, 1);
    let smaller = value(3, 0);
    let other = value(12, 0);
    let initial = replace_bytes(0, b"key", None, Some(&old)).unwrap();
    let initial = replace_bytes(initial, b"other", None, Some(&other)).unwrap();
    assert!(old.expired(2));
    let replaced = replace_bytes(initial, b"key", Some(&old), Some(&smaller)).unwrap();
    assert_eq!(
        replaced,
        (b"key".len() + smaller.encoded_len() + b"other".len() + other.encoded_len()) as u64
    );
    let deleted = replace_bytes(replaced, b"key", Some(&smaller), None).unwrap();
    assert_eq!(deleted, (b"other".len() + other.encoded_len()) as u64);
    assert!(replace_bytes(0, b"key", Some(&old), None).is_err());
    assert!(replace_bytes(u64::MAX, b"key", None, Some(&old)).is_err());
}

#[test]
fn stored_value_validation_checks_metadata_and_expiration_at_admission_only() {
    let mut valid = value(0, 61);
    assert!(validate_value(&valid, Some(1000)).is_ok());
    assert!(validate_value(&valid, Some(2000)).is_err());
    assert!(
        validate_value(&valid, None).is_ok(),
        "expired physical rows remain decodable"
    );
    valid.metadata = Some("{".into());
    assert!(validate_value(&valid, None).is_err());
    valid.metadata = Some(format!("\"{}\"", "a".repeat(kv::MAX_METADATA)));
    assert!(validate_value(&valid, None).is_err());
    valid.metadata = Some("null".into());
    valid.expiration = 0;
    assert!(validate_value(&valid, Some(u64::MAX)).is_ok());
}

#[test]
fn corrupt_and_future_value_envelopes_are_data_loss() {
    let meta = Meta {
        version: 1,
        revision: 4,
        ..Default::default()
    };
    let mut row = Row {
        version: 1,
        revision: 3,
        value: Some(value(2, 10)),
    };
    assert_eq!(
        decode_row(&row.encode_to_vec(), &meta).unwrap(),
        value(2, 10)
    );
    for bytes in [vec![0xff], Vec::new()] {
        assert_eq!(
            decode_row(&bytes, &meta).unwrap_err().code(),
            tonic::Code::DataLoss
        );
    }
    row.revision = 5;
    assert_eq!(
        decode_row(&row.encode_to_vec(), &meta).unwrap_err().code(),
        tonic::Code::DataLoss
    );
    row.revision = 4;
    row.value = None;
    assert_eq!(
        decode_row(&row.encode_to_vec(), &meta).unwrap_err().code(),
        tonic::Code::DataLoss
    );
}

#[test]
fn retry_decodes_original_revision_and_commit_time_without_renewal() {
    let meta = Meta {
        version: 1,
        revision: 7,
        committed_at: 500,
        ..Default::default()
    };
    let original = Retained {
        version: 1,
        revision: 2,
        committed_at: 100,
        expires_at: 100 + kv::RETRY_MS,
        write: None,
        written_keys: 3,
    };
    let recovered = decode_retained(&original.encode_to_vec(), &meta, kv::RETRY_MS, false).unwrap();
    assert_eq!(recovered.revision, 2);
    assert_eq!(recovered.committed_at, 100);
    assert_eq!(recovered.expires_at, 100 + kv::RETRY_MS);
    assert_eq!(recovered.written_keys, 3);
    let mut renewed = original;
    renewed.expires_at += 1;
    assert_eq!(
        decode_retained(&renewed.encode_to_vec(), &meta, kv::RETRY_MS, false)
            .unwrap_err()
            .code(),
        tonic::Code::DataLoss
    );
}

#[test]
fn retained_event_keeps_original_bulk_with_duplicates_and_deletes() {
    let meta = Meta {
        version: 1,
        revision: 3,
        ..Default::default()
    };
    let original = write(vec![
        (b"one", Some(value(4, 0))),
        (b"one", None),
        (b"two", Some(value(7, 0))),
    ]);
    let row = Retained {
        version: 1,
        revision: 3,
        committed_at: 55,
        expires_at: 55 + kv::EVENT_MS,
        write: Some(original.clone()),
        written_keys: 3,
    };
    let recovered = decode_retained(&row.encode_to_vec(), &meta, kv::EVENT_MS, true).unwrap();
    assert_eq!(recovered.write, Some(original));
    assert!(decode_retained(&row.encode_to_vec(), &meta, kv::RETRY_MS, false).is_err());
}

#[test]
fn absent_values_use_namespace_progress_and_key_prefixes_cannot_alias_metadata() {
    let meta = Meta {
        version: 1,
        revision: 8,
        committed_at: 9,
        bytes: 0,
    };
    let reply = answer(&meta);
    assert_eq!(reply.revision, 8);
    assert_eq!(reply.committed_at, 9);
    assert!(minimum(&meta, 8).is_ok());
    assert_eq!(
        minimum(&meta, 9).unwrap_err().code(),
        tonic::Code::Unavailable
    );
    for customer in [META, DATA, RETRY, EVENT, b"\0m"] {
        assert_ne!(prefixed(DATA, customer), META);
        assert!(!prefixed(DATA, customer).starts_with(RETRY));
        assert!(!prefixed(DATA, customer).starts_with(EVENT));
    }
    let after = exclusive(prefixed(DATA, b"a"));
    assert!(prefixed(DATA, b"a") < after);
    assert!(after <= prefixed(DATA, b"a\0"));
    assert!(after < prefixed(DATA, b"aa"));
}

#[test]
fn previous_values_match_keys_and_reject_incomplete_or_duplicate_replies() {
    let meta = Meta {
        version: 1,
        revision: 1,
        ..Default::default()
    };
    let keys = vec![b"d/a".to_vec(), b"d/b".to_vec()];
    let row = Row {
        version: 1,
        revision: 1,
        value: Some(value(3, 0)),
    }
    .encode_to_vec();
    let a = pb::Value {
        key: keys[0].clone(),
        value: Some(row),
    };
    let b = pb::Value {
        key: keys[1].clone(),
        value: None,
    };
    let matched = previous_rows(&keys, vec![b.clone(), a.clone()], &meta).unwrap();
    assert_eq!(matched[&keys[0]], Some(value(3, 0)));
    assert_eq!(matched[&keys[1]], None);
    for reply in [
        vec![a.clone()],
        vec![a.clone(), a],
        vec![
            b,
            pb::Value {
                key: b"d/unknown".to_vec(),
                value: None,
            },
        ],
    ] {
        assert_eq!(
            previous_rows(&keys, reply, &meta).unwrap_err().code(),
            tonic::Code::DataLoss
        );
    }
}

#[test]
fn get_enforces_duplicate_weighted_size_limit_and_preserves_order() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let meta = Meta {
        version: 1,
        revision: 4,
        committed_at: 2_000,
        bytes: 0,
    };
    let encode = |stored: Stored| {
        Row {
            version: 1,
            revision: 4,
            value: Some(stored),
        }
        .encode_to_vec()
    };

    // 3 MiB value requested 33 times fits under 100 MiB; 34 times exceeds MAX_REQUEST.
    let three_mib = Stored {
        value: vec![5; 3 * 1024 * 1024],
        metadata: None,
        expiration: 0,
    };
    let encoded_large = encode(three_mib.clone());
    let fetch_large = |keys: Vec<Vec<u8>>| {
        let encoded_large = encoded_large.clone();
        async move {
            Ok(keys
                .into_iter()
                .map(|key| pb::Value {
                    value: (key == prefixed(DATA, b"big")).then(|| encoded_large.clone()),
                    key,
                })
                .collect())
        }
    };

    let ok_reply = runtime
        .block_on(get_items(
            kv::Get {
                keys: vec![b"big".to_vec(); 33],
                min_revision: 4,
            },
            &meta,
            2_000,
            fetch_large,
        ))
        .unwrap();
    assert_eq!(ok_reply.items.len(), 33);
    assert!(
        ok_reply
            .items
            .iter()
            .all(|item| item.key == b"big" && item.value.as_ref() == Some(&three_mib))
    );

    let err = runtime
        .block_on(get_items(
            kv::Get {
                keys: vec![b"big".to_vec(); 34],
                min_revision: 4,
            },
            &meta,
            2_000,
            fetch_large,
        ))
        .unwrap_err();
    assert!(
        matches!(&err, Failure::Application(s) if s.code() == tonic::Code::ResourceExhausted),
        "expected RESOURCE_EXHAUSTED for 34x 3 MiB, got {err:?}"
    );

    // Order, duplicates, expiration, and missing keys: [b, a (expired), b, missing].
    let val_b = value(16, 0);
    let val_a_expired = value(12, 1);
    let store = BTreeMap::from([
        (prefixed(DATA, b"b"), encode(val_b.clone())),
        (prefixed(DATA, b"a"), encode(val_a_expired)),
    ]);
    let ordered = runtime
        .block_on(get_items(
            kv::Get {
                keys: vec![
                    b"b".to_vec(),
                    b"a".to_vec(),
                    b"b".to_vec(),
                    b"missing".to_vec(),
                ],
                min_revision: 4,
            },
            &meta,
            2_000,
            |keys| {
                let store = store.clone();
                async move {
                    Ok(keys
                        .into_iter()
                        .map(|key| pb::Value {
                            value: store.get(&key).cloned(),
                            key,
                        })
                        .collect())
                }
            },
        ))
        .unwrap();
    let keys: Vec<&[u8]> = ordered.items.iter().map(|i| i.key.as_slice()).collect();
    assert_eq!(
        keys,
        vec![
            b"b".as_slice(),
            b"a".as_slice(),
            b"b".as_slice(),
            b"missing".as_slice()
        ]
    );
    assert_eq!(ordered.items[0].value.as_ref(), Some(&val_b));
    assert_eq!(ordered.items[1].value, None, "expired key a must be absent");
    assert_eq!(ordered.items[2].value.as_ref(), Some(&val_b));
    assert_eq!(ordered.items[3].value, None, "missing key must be absent");
}
