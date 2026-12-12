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
