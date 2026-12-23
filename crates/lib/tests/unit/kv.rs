use super::*;

#[test]
fn namespace_actor_identity_uses_only_the_first_128_sha256_bits() {
    let regions =
        std::collections::BTreeMap::from([("eu".into(), crate::actors::Topology::default())]);
    let id = "11111111111111111111111111111111";
    let writer = actor(&regions, "eu", id).unwrap();
    // Independent Python hashlib.sha256 + RFC4648 base32 vector, not this module's encoder.
    assert_eq!(writer.id, "eu_rkbwmxzxtbzh6fhzflionsm73i");
    assert_eq!(writer.namespace, id);
    assert_eq!(writer.kind, Kind::Kv as i32);
}

#[test]
fn a_lagging_directory_is_unavailable_and_other_errors_pass_through() {
    for status in [
        tonic::Status::aborted("range is behind the requested revision"),
        tonic::Status::failed_precondition("not an owner of the range"),
    ] {
        assert_eq!(lagging(status).code(), tonic::Code::Unavailable);
    }
    assert_eq!(
        lagging(tonic::Status::not_found("x")).code(),
        tonic::Code::NotFound
    );
}

#[test]
fn validators_accept_valid_inputs_and_reject_bad_ones() {
    assert!(valid_hex_id("0123456789abcdef0123456789abcdef"));
    assert!(!valid_hex_id("0123456789ABCDEF0123456789abcdef"));
    assert!(!valid_hex_id("0123456789abcdef"));

    assert!(valid_key(b"hello").is_ok());
    assert!(valid_key(b"").is_err());
    assert!(valid_key(b".").is_err());
    assert!(valid_key(b"..").is_err());
    assert!(valid_key(&[0xff]).is_err());
    assert!(valid_key(&vec![b'a'; MAX_KEY + 1]).is_err());

    assert!(valid_value(b"ok").is_ok());
    assert_eq!(
        valid_metadata("{bad").unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert!(valid_metadata(r#"{"a":1}"#).is_ok());
    assert_eq!(
        valid_metadata(&format!("\"{}\"", "a".repeat(MAX_METADATA)))
            .unwrap_err()
            .code(),
        tonic::Code::ResourceExhausted
    );
}

#[test]
fn decode_record_checked_validates_all_fields() {
    let id = "0123456789abcdef0123456789abcdef";
    assert_eq!(namespace_key(id), format!("kv/namespaces/{id}").as_bytes());
    assert_eq!(storage_id(id), format!("kv/{id}"));
    let valid = Record {
        format_version: FORMAT_VERSION,
        id: id.into(),
        storage: storage_id(id),
        cache_ttl_seconds: CACHE_TTL_SECONDS,
        state: Lifecycle::Active as i32,
        ..Default::default()
    };
    assert_eq!(
        decode_record_checked(id, &valid.encode_to_vec()),
        Ok(valid.clone())
    );
    for bad in [
        Record {
            format_version: 2,
            ..valid.clone()
        },
        Record {
            id: "ffffffffffffffffffffffffffffffff".into(),
            ..valid.clone()
        },
        Record {
            storage: "kv/other".into(),
            ..valid.clone()
        },
        Record {
            cache_ttl_seconds: 30,
            ..valid.clone()
        },
        Record {
            state: 99,
            ..valid.clone()
        },
    ] {
        assert!(decode_record_checked(id, &bad.encode_to_vec()).is_err());
    }
    assert!(decode_record_checked("not-hex", &valid.encode_to_vec()).is_err());
    assert!(decode_record_checked(id, &[0xff]).is_err());
}

/// #191 / S-24: the REST API and the Worker binding share these.
#[test]
fn metadata_and_expiration_limits_are_validated_before_routing() {
    assert!(stored(vec![], Some("not JSON".into()), 0).is_err());
    assert!(stored(vec![], Some(format!("\"{}\"", "x".repeat(MAX_METADATA))), 0).is_err());
    assert!(expiration(None, Some(59)).is_err());
    assert!(expiration(Some(u64::MAX), Some(60)).is_err());
    assert!(expiration(None, Some(u64::MAX)).is_err());
    assert!(expiration(None, Some(60)).is_ok());
}
