use super::*;

#[test]
fn json_becomes_the_shims_encoding() {
    let value = json!({"n": [1, null, "x"], "o": {}});
    assert_eq!(
        from_json(&value),
        r#"["o",[["n",["a",[1,null,"x"]]],["o",["o",[]]]]]"#
    );
}

#[test]
fn ids_and_event_types_are_checked() {
    let long = "x".repeat(101);
    for (text, id, kind) in [
        ("a-b_1", true, true),
        (&long[1..], true, true),
        ("-a", false, true),
        ("", false, false),
        ("a.b", false, false),
        ("é", false, false),
        (&long, false, false),
    ] {
        assert_eq!((valid_id(text), valid_type(text)), (id, kind), "{text}");
    }
}

#[test]
fn the_shims_encoding_reads_back_as_json() {
    let value = json!({ "a": [1, "x", null, { "b": true }] });
    assert_eq!(to_json(&from_json(&value)).unwrap(), value);
    let rich = r#"["o",[["at",["d",5]],["none",["u"]],["m",["m",[["k",1]]]],["e",["e","Error","no",""]]]]"#;
    let read = json!({ "at": 5, "none": null, "m": [["k", 1]], "e": { "name": "Error", "message": "no" } });
    assert_eq!(to_json(rich).unwrap(), read);
}
