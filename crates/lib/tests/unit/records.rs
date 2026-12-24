use super::*;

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
