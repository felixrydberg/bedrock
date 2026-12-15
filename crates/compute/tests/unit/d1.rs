use rusqlite::Connection;

use super::*;

fn connection() -> Connection {
    let mut connection = Connection::open_in_memory().unwrap();
    storage::restrict(&mut connection).unwrap();
    connection
        .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v)")
        .unwrap();
    connection
}

fn query(sql: &str, params: Json) -> Query {
    Query {
        sql: sql.into(),
        params: serde_json::from_value(params).unwrap(),
    }
}

/// Runs `queries` in one transaction, committing only when all succeed, as `Storage::sql` does.
fn exec(connection: &mut Connection, queries: &[Query], raw: bool) -> Result<Vec<Json>, Refused> {
    let tx = connection.transaction().unwrap();
    let results = run(&tx, queries, raw).map_err(|e| refusal(&e))?;
    tx.commit().unwrap();
    Ok(results)
}

fn rows(connection: &Connection) -> i64 {
    connection
        .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap()
}

fn request(method: &str, url: &str) -> pb::HttpRequest {
    pb::HttpRequest {
        method: method.into(),
        url: url.into(),
        ..Default::default()
    }
}

#[test]
fn routes_take_cloudflares_paths_and_refuse_others() {
    assert_eq!(route(&request("POST", "/query")), Ok(false));
    assert_eq!(route(&request("post", "/raw/")), Ok(true));
    let public = "https://api/client/v4/accounts/a/d1/database/eu_x/query?x=1";
    assert_eq!(route(&request("POST", public)), Ok(false));
    assert_eq!(route(&request("GET", "/query")).unwrap_err().0, 405);
    assert_eq!(
        route(&request("POST", "/export")),
        Err(Refused(404, 7003, "No route for the URI".into()))
    );
}

#[test]
fn bodies_are_one_query_or_a_batch() {
    assert_eq!(
        parse(br#"{"sql":"SELECT ?","params":[1]}"#).unwrap()[0].params,
        [json!(1)]
    );
    assert_eq!(
        parse(br#"{"batch":[{"sql":"SELECT 1"},{"sql":"SELECT 2"}]}"#)
            .unwrap()
            .len(),
        2
    );
    for (body, code) in [
        (&br#"{"sql":"SELECT 1","batch":[]}"#[..], 7400),
        (br#"{"batch":[{"sql":"SELECT 1"}],"params":[1]}"#, 7400),
        (br#"not json"#, 7400),
        (br#"{"batch":[]}"#, 7500),
        (br#"{"sql":"  "}"#, 7500),
    ] {
        assert_eq!(
            parse(body).unwrap_err().1,
            code,
            "{}",
            String::from_utf8_lossy(body)
        );
    }
    assert_eq!(
        parse(br#"{"batch":[]}"#).unwrap_err().2,
        "D1_ERROR: No SQL statements detected."
    );
}

#[test]
fn a_batch_is_one_transaction_and_a_failure_rolls_it_back() {
    let mut connection = connection();
    let ok = exec(
        &mut connection,
        &[
            query("INSERT INTO t (id, v) VALUES (?, ?)", json!([1, "a"])),
            query("INSERT INTO t (id, v) VALUES (2, 'b')", json!([])),
        ],
        false,
    )
    .unwrap();
    assert_eq!(ok.len(), 2);
    let failed = exec(
        &mut connection,
        &[
            query("INSERT INTO t (id, v) VALUES (3, 'c')", json!([])),
            query("INSERT INTO t (id, v) VALUES (1, 'dup')", json!([])),
        ],
        false,
    )
    .unwrap_err();
    assert_eq!(
        failed,
        Refused(
            400,
            7500,
            "D1_ERROR: UNIQUE constraint failed: t.id: SQLITE_CONSTRAINT".into()
        )
    );
    assert_eq!(rows(&connection), 2);
}

#[test]
fn results_and_meta_have_cloudflares_shape() {
    let mut connection = connection();
    let inserted = exec(
        &mut connection,
        &[query(
            "INSERT INTO t (v) VALUES (?), (?)",
            json!(["x", [1, 255]]),
        )],
        false,
    )
    .unwrap();
    let meta = &inserted[0]["meta"];
    assert_eq!(
        (
            &meta["changes"],
            &meta["rows_written"],
            &meta["last_row_id"]
        ),
        (&json!(2), &json!(2), &json!(2))
    );
    assert_eq!(meta["changed_db"], json!(true));
    assert!(meta["size_after"].is_u64() && meta["duration"].is_f64());
    // An UPDATE keeps the earlier insert's row ID in SQLite, but reports none.
    let updated = exec(
        &mut connection,
        &[query("UPDATE t SET v = 'y' WHERE id = 1", json!([]))],
        false,
    )
    .unwrap();
    assert_eq!(
        (
            &updated[0]["meta"]["changes"],
            &updated[0]["meta"]["last_row_id"]
        ),
        (&json!(1), &json!(0))
    );
    let selected = exec(
        &mut connection,
        &[query("SELECT id, v FROM t ORDER BY id", json!([]))],
        false,
    )
    .unwrap();
    assert_eq!(
        selected[0]["results"],
        json!([{"id": 1, "v": "y"}, {"id": 2, "v": [1, 255]}])
    );
    assert_eq!(selected[0]["meta"]["rows_read"], json!(2));
    assert_eq!(selected[0]["meta"]["changed_db"], json!(false));
    let raw = exec(
        &mut connection,
        &[query("SELECT id FROM t ORDER BY id", json!([]))],
        true,
    )
    .unwrap();
    assert_eq!(
        raw[0]["results"],
        json!({"columns": ["id"], "rows": [[1], [2]]})
    );
    // One query may hold several statements, each answered.
    let several = exec(
        &mut connection,
        &[query("SELECT 1; SELECT 2;", json!([]))],
        false,
    )
    .unwrap();
    assert_eq!(several.len(), 2);
}

/// `last_row_id` is the last inserted row's, also when an earlier insert had the same one; other statements report
/// none, even when their triggers insert.
#[test]
fn only_inserts_report_their_row_id() {
    let mut connection = connection();
    let batch: Vec<Query> = [
        "INSERT INTO t (id) VALUES (7)",
        "CREATE TABLE u (id INTEGER PRIMARY KEY)",
        "INSERT INTO u VALUES (7)",
        "CREATE TABLE copy AS SELECT * FROM u",
        "CREATE TRIGGER audit AFTER UPDATE ON t BEGIN INSERT INTO u VALUES (NULL); END",
        "UPDATE t SET v = 1",
        "INSERT OR IGNORE INTO u VALUES (7)",
        "WITH n(i) AS (SELECT 9) INSERT INTO u SELECT i FROM n",
        "DELETE FROM u",
    ]
    .into_iter()
    .map(|sql| query(sql, json!([])))
    .collect();
    let ids: Vec<Json> = exec(&mut connection, &batch, false)
        .unwrap()
        .into_iter()
        .map(|r| r["meta"]["last_row_id"].clone())
        .collect();
    assert_eq!(json!(ids), json!([7, 0, 7, 0, 0, 0, 0, 9, 0]));
}

/// Rows a full scan visits count as read although they are not returned.
#[test]
fn rows_read_counts_scanned_rows() {
    let mut connection = connection();
    let results = exec(
        &mut connection,
        &[
            query("INSERT INTO t (v) VALUES (1), (2), (3)", json!([])),
            query("SELECT sum(v) FROM t", json!([])),
            query("SELECT * FROM t WHERE v = 2", json!([])),
            query("SELECT * FROM t WHERE id = 2", json!([])),
        ],
        false,
    )
    .unwrap();
    let read: Vec<&Json> = results[1..]
        .iter()
        .map(|r| &r["meta"]["rows_read"])
        .collect();
    assert_eq!(read, [&json!(3), &json!(3), &json!(1)]);
    assert_eq!(results[1]["results"], json!([{"sum(v)": 6}]));
}

/// Each statement has its own duration, so a fast one does not report a slow one's.
#[test]
fn durations_are_per_statement() {
    let mut connection = connection();
    let slow = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 300000) SELECT count(*) FROM c";
    let results = exec(
        &mut connection,
        &[query(slow, json!([])), query("SELECT 1", json!([]))],
        false,
    )
    .unwrap();
    let duration = |i: usize| results[i]["meta"]["duration"].as_f64().unwrap();
    assert!(duration(1) < duration(0) / 2.0, "{results:?}");
}

/// The 50 MB limit is per statement and counts the JSON that is sent; a request's results together must fit a message.
#[test]
fn result_sizes_are_limited_per_statement_and_in_total() {
    let mut connection = connection();
    // `rows` rows of a 2 MB string.
    let mut sizes = |rows: &[u32]| {
        let batch: Vec<Query> = rows
            .iter()
            .map(|n| {
                let sql = format!(
                    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT {n}) \
                     SELECT hex(zeroblob(999000)) AS v FROM c"
                );
                query(&sql, json!([]))
            })
            .collect();
        exec(&mut connection, &batch, false).map(|r| r.len())
    };
    let too_large = "D1_ERROR: D1 query result exceeded the maximum response size limit of 50 MB";
    assert_eq!(sizes(&[20, 20]), Ok(2));
    assert_eq!(sizes(&[26]).unwrap_err().2, too_large);
    assert!(
        sizes(&[24; 6])
            .unwrap_err()
            .2
            .contains("together exceed the maximum response size")
    );
    // Short values under a long column name: the names are most of the answer, except in `/raw`.
    let sql = format!(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 1000) SELECT x AS {} FROM c",
        "n".repeat(60_000)
    );
    assert_eq!(
        exec(&mut connection, &[query(&sql, json!([]))], false)
            .unwrap_err()
            .2,
        too_large
    );
    assert!(exec(&mut connection, &[query(&sql, json!([]))], true).is_ok());
}

#[test]
fn json_lengths_match_the_text_sent() {
    for value in [
        ValueRef::Null,
        ValueRef::Integer(-12),
        ValueRef::Real(1.5),
        ValueRef::Text("a\"\n\u{1}å".as_bytes()),
        ValueRef::Blob(&[]),
        ValueRef::Blob(&[0, 9, 10, 99, 100, 255]),
    ] {
        assert_eq!(
            json_len(value),
            to_json(value).to_string().len(),
            "{value:?}"
        );
    }
}

#[test]
fn parameters_must_match_and_have_d1_types() {
    let mut connection = connection();
    for (sql, params, message) in [
        (
            "SELECT ?",
            json!([]),
            "D1_ERROR: Wrong number of parameter bindings for SQL query.",
        ),
        (
            "SELECT ?; SELECT 2",
            json!([1]),
            "D1_ERROR: Wrong number of parameter bindings for SQL query.",
        ),
        (
            "SELECT ?",
            json!([{"a": 1}]),
            "D1_TYPE_ERROR: Type 'object' not supported for value '{\"a\":1}'",
        ),
        (
            "SELECT ?",
            json!([[256]]),
            "D1_TYPE_ERROR: Type 'array' not supported for value '[256]'",
        ),
    ] {
        assert_eq!(
            exec(&mut connection, &[query(sql, params)], false)
                .unwrap_err()
                .2,
            message
        );
    }
}

#[test]
fn cloudflares_limits_raise_sqlites_errors() {
    let mut connection = connection();
    let variables: Vec<String> = (0..101).map(|_| "?".to_owned()).collect();
    let cases = [
        (
            "SELECT zeroblob(2000001)".to_owned(),
            "D1_ERROR: string or blob too big: SQLITE_TOOBIG",
        ),
        (
            format!("SELECT '{}'", "x".repeat(100_000)),
            "D1_ERROR: statement too long: SQLITE_TOOBIG",
        ),
        (
            format!("SELECT {}", variables.join(",")),
            "D1_ERROR: too many SQL variables at offset 207: SQLITE_ERROR",
        ),
        (
            "SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6"
                .to_owned(),
            "D1_ERROR: too many terms in compound SELECT: SQLITE_ERROR",
        ),
        (
            format!("SELECT 'a' LIKE '{}'", "%".repeat(51)),
            "D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR",
        ),
        (
            "PRAGMA writable_schema = 1".to_owned(),
            "D1_ERROR: not authorized: SQLITE_AUTH",
        ),
    ];
    for (sql, message) in cases {
        let refused = exec(&mut connection, &[query(&sql, json!([]))], false).unwrap_err();
        assert_eq!(refused.2, message, "{}", &sql[..sql.len().min(60)]);
    }
}

#[test]
fn interruptions_and_full_databases_answer_cloudflares_messages() {
    let error = |code| rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None);
    assert_eq!(
        refusal(&error(rusqlite::ffi::SQLITE_INTERRUPT)).2,
        "D1_ERROR: D1 DB exceeded its CPU time limit and was reset."
    );
    assert_eq!(
        refusal(&error(rusqlite::ffi::SQLITE_FULL)).2,
        "D1_ERROR: Exceeded maximum DB size."
    );
    assert_eq!(code_name(rusqlite::ffi::SQLITE_CONSTRAINT), "CONSTRAINT");
}

#[test]
fn envelopes_carry_the_result_or_the_error() {
    assert_eq!(
        envelope(Ok(json!([1]))),
        json!({"result": [1], "success": true, "errors": [], "messages": []})
    );
    assert_eq!(
        envelope(Err(Refused(404, 7404, "gone".into()))),
        json!({"result": null, "success": false, "errors": [{"code": 7404, "message": "gone"}], "messages": []})
    );
}

#[test]
fn the_owner_header_is_single_and_non_empty() {
    let with = |headers: &[(&str, &str)]| pb::HttpRequest {
        headers: headers
            .iter()
            .map(|(n, v)| pb::Header {
                name: (*n).into(),
                value: (*v).into(),
            })
            .collect(),
        ..Default::default()
    };
    assert_eq!(owner(&with(&[])), Ok(None));
    assert_eq!(
        owner(&with(&[("Bedrock-Owner", "t1")])),
        Ok(Some("t1".into()))
    );
    assert!(owner(&with(&[(OWNER, "")])).is_err());
    assert!(owner(&with(&[(OWNER, "t1"), (OWNER, "t1")])).is_err());
}
