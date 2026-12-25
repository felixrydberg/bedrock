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

#[test]
fn the_shims_encoding_reads_back_as_json() {
    let value = json!({ "a": [1, "x", null, { "b": true }] });
    assert_eq!(to_json(&from_json(&value)).unwrap(), value);
    let rich = r#"["o",[["at",["d",5]],["none",["u"]],["m",["m",[["k",1]]]],["e",["e","Error","no",""]]]]"#;
    let read = json!({ "at": 5, "none": null, "m": [["k", 1]], "e": { "name": "Error", "message": "no" } });
    assert_eq!(to_json(rich).unwrap(), read);
}

#[test]
fn null_params_are_not_left_out_params() {
    let params = |body: &str| serde_json::from_str::<Spec>(body).unwrap().params;
    assert_eq!(params(r#"{"params":null}"#), Some(Value::Null));
    assert_eq!(params("{}"), None);
}
