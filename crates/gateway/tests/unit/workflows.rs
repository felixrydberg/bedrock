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

#[test]
fn an_output_nested_too_deeply_to_read_is_null() {
    let deep = |levels| {
        let mut text = "1".to_owned();
        for _ in 0..levels {
            text = format!(r#"["a",[{text}]]"#);
        }
        Some(text)
    };
    assert_eq!(decoded(deep(2)), serde_json::json!([[1]]));
    assert_eq!(decoded(deep(100)), serde_json::Value::Null);
}
