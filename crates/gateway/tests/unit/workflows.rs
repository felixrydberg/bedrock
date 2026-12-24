use super::*;

#[test]
fn a_cursor_the_index_cannot_compare_is_refused() {
    let largest = format!("{}.a", i64::MAX);
    assert_eq!(entry(&largest).unwrap().created_ms, i64::MAX as u64);
    for cursor in ["9223372036854775808.a", "-1.a", "1", "a.b"] {
        let refused = entry(cursor).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{cursor}");
    }
}
