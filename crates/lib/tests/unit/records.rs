use super::*;

#[test]
fn a_name_has_a_length_and_no_control_characters() {
    assert!(is_name("jobs") && is_name(&"a".repeat(MAX_NAME)));
    for name in ["", "a\nb", &"a".repeat(MAX_NAME + 1)] {
        assert!(!is_name(name), "{name:?}");
    }
}

#[test]
fn only_retryable_topology_reads_are_unavailable() {
    for code in [Code::Unavailable, Code::DeadlineExceeded] {
        let error = topology_error(actors::Error::Read(code, "later".into()));
        assert!(matches!(error, cdn::Error::Unavailable(_)), "{error}");
    }
    for error in [
        actors::Error::Read(Code::DataLoss, "corrupt".into()),
        actors::Error::UnknownRegion("xx".into()),
        actors::Error::Malformed("bad".into()),
    ] {
        let error = topology_error(error);
        assert!(matches!(error, cdn::Error::Invalid(_)), "{error}");
    }
}
