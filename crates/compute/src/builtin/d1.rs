//! D1 (#119 / S-11, `statefull/v2.md` §8): one actor of kind `d1` per database, whose built-in handler runs statement
//! batches on the actor's SQLite.
//!
//! - **Requests** are encoded [`pb::HttpRequest`]s of Cloudflare's query API: `POST …/query` or `POST …/raw` with
//!   `{"sql", "params"}` or `{"batch": [{"sql", "params"}, …]}`. A Worker binding sends the same requests through the
//!   cell Gateway; the public route (API key → `bedrock-owner`) is a follow-up on the Gateway.
//! - **Atomicity.** Every statement of a request runs in one [`Storage::sql_until`] transaction, so one failure rolls them all
//!   back, and the transaction is one volume entry that commits whole or not at all, also across a holder kill.
//! - **Answers** use Cloudflare's v4 envelope (`result`, `success`, `errors`, `messages`). A statement's error is
//!   `D1_ERROR: <SQLite message>: SQLITE_<CODE>` with code 7500; Cloudflare's documented limits (Workers Paid) are set on
//!   the connection, so SQLite raises them itself.
//! - **Record.** Each request reads `d1/{id}`: a missing or deleting database answers 404, and a request whose
//!   `bedrock-owner` is not the database's owner answers 403.

use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::client::Client;
use bedrock_lib::d1;
use bedrock_lib::volume as pb;
use prost::Message;
use rusqlite::fallible_iterator::FallibleIterator;
use rusqlite::limits::Limit;
use rusqlite::types::{Value, ValueRef};
use rusqlite::{Batch, StatementStatus, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use tokio::time::Instant;

use crate::actors::storage::{self, PAGE, Storage};
use crate::actors::volume;
use crate::runtime::{self, Instance};

/// The header a request's owner travels in: the tenant of a binding's deployment, or of a public request's API key.
pub const OWNER: &str = "bedrock-owner";
/// Cloudflare's D1 limits (Workers Paid), from its D1 limits page.
const LIMITS: [(Limit, i32); 7] = [
    (Limit::SQLITE_LIMIT_LENGTH, 2_000_000),
    (Limit::SQLITE_LIMIT_SQL_LENGTH, 100_000),
    (Limit::SQLITE_LIMIT_COLUMN, 100),
    (Limit::SQLITE_LIMIT_VARIABLE_NUMBER, 100),
    (Limit::SQLITE_LIMIT_COMPOUND_SELECT, 5),
    (Limit::SQLITE_LIMIT_FUNCTION_ARG, 127),
    (Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 50),
];
/// 10 GB.
const MAX_PAGES: u64 = 10_000_000_000 / PAGE as u64;
/// One statement's result size limit, as JSON.
pub const MAX_RESULT: usize = 50_000_000;
/// All results of a request together, so that the answer still fits one message once its batch committed.
const MAX_RESPONSE: usize = bedrock_lib::kv::MAX_MESSAGE_BYTES - (1 << 20);
/// Room for a statement's `success`, `meta` and punctuation in the answer.
const STATEMENT_BYTES: usize = 256;

/// Built-in handler for `Kind::D1`, registered on [`runtime::RustExecutor`].
pub fn d1_handler(client: Arc<Client>) -> runtime::Handler {
    Arc::new(move |actor, storage| {
        Box::new(D1 {
            client: client.clone(),
            actor,
            storage,
            record_at: 0,
        })
    })
}

struct D1 {
    client: Arc<Client>,
    actor: pb::Actor,
    storage: Storage,
    /// The newest revision the database's record was read at: a replica further behind must not bring back a database
    /// already seen deleted.
    record_at: u64,
}

/// A refusal: the HTTP status, Cloudflare's error code and its message.
#[derive(Debug, PartialEq)]
pub(crate) struct Refused(pub u16, pub u32, pub String);

pub(crate) fn sql_error(message: impl Into<String>) -> Refused {
    Refused(400, 7500, message.into())
}

pub(crate) fn json_response(status: u16, body: Vec<u8>) -> pb::HttpResponse {
    pb::HttpResponse {
        status: u32::from(status),
        headers: vec![pb::Header {
            name: "content-type".into(),
            value: "application/json".into(),
        }],
        body,
    }
}

pub(crate) fn refused_response(refused: Refused) -> pb::HttpResponse {
    let status = refused.0;
    json_response(status, envelope(Err(refused)))
}

enum Failure {
    Refused(Refused),
    Volume(volume::Error),
}

impl From<Refused> for Failure {
    fn from(value: Refused) -> Self {
        Self::Refused(value)
    }
}

#[async_trait]
impl Instance for D1 {
    async fn invoke(&mut self, payload: Vec<u8>) -> Result<Vec<u8>, runtime::Error> {
        let response = match self.handle(&payload).await {
            Ok(result) => json_response(200, envelope(Ok(result))),
            Err(Failure::Refused(refused)) => refused_response(refused),
            Err(Failure::Volume(error)) => return Err(error.into()),
        };
        Ok(response.encode_to_vec())
    }
}

/// Cloudflare's v4 envelope.
pub(crate) fn envelope(result: Result<Vec<Statement>, Refused>) -> Vec<u8> {
    let mut out = Vec::new();
    match result {
        Ok(statements) => {
            out.extend_from_slice(br#"{"result":["#);
            for (i, statement) in statements.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(br#"{"results":"#);
                out.extend_from_slice(&statement.results);
                out.extend_from_slice(br#","success":true,"meta":"#);
                write_json(&mut out, &statement.meta);
                out.push(b'}');
            }
            out.extend_from_slice(br#"],"success":true,"errors":[],"messages":[]}"#);
        }
        Err(Refused(_, code, message)) => write_json(
            &mut out,
            &json!({
                "result": null,
                "success": false,
                "errors": [{ "code": code, "message": message }],
                "messages": [],
            }),
        ),
    }
    out
}

/// One statement's answer. Its rows are kept as the JSON text that is sent, as a BLOB's array of bytes takes many times
/// its size as values.
#[derive(Debug)]
pub(crate) struct Statement {
    results: Vec<u8>,
    meta: Json,
}

fn write_json(out: &mut Vec<u8>, value: &(impl Serialize + ?Sized)) {
    serde_json::to_writer(out, value).expect("JSON text into memory");
}

/// One statement's text and parameters.
#[derive(Debug, Deserialize)]
pub(crate) struct Query {
    #[serde(default)]
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Json>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    sql: Option<String>,
    #[serde(default)]
    params: Vec<Json>,
    batch: Option<Vec<Query>>,
}

impl D1 {
    async fn handle(&mut self, payload: &[u8]) -> Result<Vec<Statement>, Failure> {
        let request = pb::HttpRequest::decode(payload)
            .map_err(|e| Refused(400, 7500, format!("not an HTTP request: {e}")))?;
        if self.actor.namespace != d1::NAMESPACE_ID {
            return Err(Refused(404, 7404, "not a D1 database actor".into()).into());
        }
        let raw = route(&request)?;
        let queries = parse(&request.body)?;
        let owner = owner(&request)?;
        self.check(&owner).await?;
        let deadline = bedrock_lib::monotonic_now() + d1::TIMEOUT;
        let ran = self
            .storage
            .sql_until(deadline, |tx| {
                run(tx, &queries, raw, &bedrock_lib::monotonic_now)
            })
            .await;
        match ran {
            Ok(Ok((statements, size))) => Ok(sized(statements, size)),
            Ok(Err(error)) => Err(refusal(&error).into()),
            // Nothing was appended: the writer still serves, so the batch is refused like any other.
            Err(volume::Error::TooLarge(bytes)) => Err(sql_error(format!(
                "D1_ERROR: the batch's changes ({bytes} bytes) exceed the maximum transaction size: SQLITE_TOOBIG"
            ))
            .into()),
            Err(error) => Err(Failure::Volume(error)),
        }
    }

    /// The database exists, is active and belongs to `owner`.
    async fn check(&mut self, owner: &str) -> Result<(), Refused> {
        let record = match d1::read(&self.client, &self.actor.id, self.record_at).await {
            Ok((record, revision)) => {
                self.record_at = revision;
                record
            }
            Err(status) => {
                return Err(match status.code() {
                    tonic::Code::InvalidArgument => Refused(404, 7404, status.message().into()),
                    tonic::Code::DataLoss | tonic::Code::Internal => Refused(
                        500,
                        7500,
                        format!("D1_ERROR: unreadable database record: {}", status.message()),
                    ),
                    _ => Refused(
                        503,
                        7500,
                        "D1_ERROR: Cannot resolve D1 DB due to transient issue on remote node."
                            .into(),
                    ),
                });
            }
        };
        let record = record
            .filter(d1::Database::active)
            .ok_or_else(|| Refused(404, 7404, "D1_ERROR: database not found".into()))?;
        if owner != record.owner {
            return Err(Refused(
                403,
                7403,
                "Not authorized to access this database".into(),
            ));
        }
        Ok(())
    }
}

/// `true` for `…/raw`, `false` for `…/query`.
pub(crate) fn route(request: &pb::HttpRequest) -> Result<bool, Refused> {
    let path = request
        .url
        .split(['?', '#'])
        .next()
        .unwrap_or_default()
        .trim_end_matches('/');
    let raw = match path.rsplit('/').next() {
        Some("query") => false,
        Some("raw") => true,
        _ => return Err(Refused(404, 7003, "No route for the URI".into())),
    };
    if !request.method.eq_ignore_ascii_case("POST") {
        return Err(Refused(405, 7001, "Method not allowed".into()));
    }
    Ok(raw)
}

/// The request body's queries.
pub(crate) fn parse(body: &[u8]) -> Result<Vec<Query>, Refused> {
    let body: Body = serde_json::from_slice(body)
        .map_err(|e| Refused(400, 7400, format!("invalid request body: {e}")))?;
    let queries = match (body.sql, body.batch) {
        (Some(sql), None) => vec![Query {
            sql,
            params: body.params,
        }],
        (None, Some(batch)) if body.params.is_empty() => batch,
        _ => {
            return Err(Refused(
                400,
                7400,
                "the body needs either `sql` (with `params`) or `batch`".into(),
            ));
        }
    };
    if queries.is_empty() || queries.iter().any(|q| q.sql.trim().is_empty()) {
        return Err(sql_error("D1_ERROR: No SQL statements detected."));
    }
    Ok(queries)
}

/// The request's owner: exactly one non-empty `bedrock-owner` header.
pub(crate) fn owner(request: &pb::HttpRequest) -> Result<String, Refused> {
    let mut owners = request
        .headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case(OWNER));
    match (owners.next(), owners.next()) {
        (Some(owner), None) if !owner.value.is_empty() => Ok(owner.value.clone()),
        _ => Err(Refused(
            400,
            7400,
            format!("missing or invalid {OWNER} header"),
        )),
    }
}

/// A refusal raised inside the transaction, so that it rolls back.
#[derive(Debug)]
struct Fail(String);

impl std::fmt::Display for Fail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Fail {}

fn fail(message: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(Fail(message.into())))
}

/// Runs every query in the open transaction; any error rolls them all back. `now` times the statements.
pub(crate) fn run(
    tx: &Transaction<'_>,
    queries: &[Query],
    raw: bool,
    now: &dyn Fn() -> Instant,
) -> rusqlite::Result<Vec<Statement>> {
    for (limit, value) in LIMITS {
        tx.set_limit(limit, value)?;
    }
    tx.query_row(&format!("PRAGMA max_page_count = {MAX_PAGES}"), [], |_| {
        Ok(())
    })?;
    let mut results = Vec::new();
    let mut total = 0;
    for query in queries {
        storage::guarded(tx, || {
            let mut statements = Batch::new(tx, &query.sql);
            let mut count = 0;
            loop {
                storage::in_time()?;
                let started = now();
                let Some(mut statement) = storage::inserting(|| statements.next())? else {
                    break;
                };
                count += 1;
                // Parameters belong to a query of one statement.
                let params: &[Json] = if count == 1 { &query.params } else { &[] };
                let mut result = statement_result(tx, &mut statement, params, raw, &mut total)?;
                result.meta["duration"] = json!((now() - started).as_secs_f64() * 1000.0);
                results.push(result);
            }
            if count == 0 {
                return Err(fail("D1_ERROR: No SQL statements detected."));
            }
            if count > 1 && !query.params.is_empty() {
                return Err(fail(
                    "D1_ERROR: Wrong number of parameter bindings for SQL query.",
                ));
            }
            Ok(())
        })?;
    }
    // The last statement may have ended past the deadline without reaching a check.
    storage::in_time()?;
    Ok(results)
}

/// The statements with the database's committed size: FTS5 writes part of its index only as SQLite commits.
pub(crate) fn sized(mut statements: Vec<Statement>, size: u64) -> Vec<Statement> {
    for statement in &mut statements {
        statement.meta["size_after"] = json!(size);
    }
    statements
}

fn statement_result(
    tx: &Transaction<'_>,
    statement: &mut rusqlite::Statement<'_>,
    params: &[Json],
    raw: bool,
    total: &mut usize,
) -> rusqlite::Result<Statement> {
    if params.len() != statement.parameter_count() {
        return Err(fail(
            "D1_ERROR: Wrong number of parameter bindings for SQL query.",
        ));
    }
    let values = params
        .iter()
        .map(to_sql)
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let columns: Vec<String> = statement.column_names().map(String::from).collect();
    let readonly = statement.readonly();
    let changes = tx.total_changes();
    // A `/query` row is an object, so of the columns with one name only the last is answered.
    let shown: Vec<usize> = (0..columns.len())
        .filter(|&i| raw || !columns[i + 1..].contains(&columns[i]))
        .collect();
    let mut out = Vec::new();
    if raw {
        out.extend_from_slice(br#"{"columns":"#);
        write_json(&mut out, &columns);
        out.extend_from_slice(br#","rows":"#);
    }
    let mut counted = 0;
    let mut grow = |size: usize| {
        *total += size - counted;
        counted = size;
        if size > MAX_RESULT {
            return Err(fail(
                "D1_ERROR: D1 query result exceeded the maximum response size limit of 50 MB",
            ));
        }
        if *total > MAX_RESPONSE {
            return Err(fail(format!(
                "D1_ERROR: the query results together exceed the maximum response size of {MAX_RESPONSE} bytes"
            )));
        }
        Ok(())
    };
    let (open, close) = if raw { (b'[', b']') } else { (b'{', b'}') };
    let before = storage::before_inserting(tx);
    let mut rows = statement.query(rusqlite::params_from_iter(values))?;
    let mut returned = 0;
    out.push(b'[');
    while let Some(row) = rows.next()? {
        if returned > 0 {
            out.push(b',');
        }
        returned += 1;
        out.push(open);
        for (n, &i) in shown.iter().enumerate() {
            if n > 0 {
                out.push(b',');
            }
            if !raw {
                write_json(&mut out, &columns[i]);
                out.push(b':');
            }
            write_value(&mut out, row.get_ref(i)?);
            // One value is at most `SQLITE_LIMIT_LENGTH`, so the text never grows far past the limit.
            grow(STATEMENT_BYTES + out.len())?;
        }
        out.push(close);
    }
    drop(rows);
    out.push(b']');
    if raw {
        out.push(b'}');
    }
    grow(STATEMENT_BYTES + out.len())?;
    let changes = tx.total_changes() - changes;
    let last_row_id = storage::inserted(tx, before)?.unwrap_or(0);
    // SQLite counts the steps of full table scans, one fewer than the rows visited. Rows visited through an index are
    // counted only when returned: the bundled SQLite is built without per-loop scan statistics. So `rows_read` is an
    // estimate: zero steps cannot tell a scan of one row from one of none, and counts as none.
    let steps = statement.get_status(StatementStatus::FullscanStep);
    let scanned = usize::try_from(steps).map_or(0, |n| if n > 0 { n + 1 } else { 0 });
    Ok(Statement {
        results: out,
        meta: json!({
            "changes": changes,
            "last_row_id": last_row_id,
            "changed_db": !readonly,
            "rows_read": scanned.max(returned),
            "rows_written": changes,
        }),
    })
}

pub(crate) fn scalar_to_sql(value: &Json) -> Option<Value> {
    Some(match value {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Integer(i64::from(*b)),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Integer(i),
            None => Value::Real(n.as_f64().unwrap_or(f64::NAN)),
        },
        Json::String(s) => Value::Text(s.clone()),
        Json::Array(_) | Json::Object(_) => return None,
    })
}

/// JSON to SQL, as Cloudflare binds: a BLOB is an array of bytes; objects and other arrays are refused.
pub(crate) fn to_sql(value: &Json) -> rusqlite::Result<Value> {
    if let Some(scalar) = scalar_to_sql(value) {
        return Ok(scalar);
    }
    match value {
        Json::Array(items) => Ok(Value::Blob(
            items
                .iter()
                .map(|b| b.as_u64().and_then(|b| u8::try_from(b).ok()))
                .collect::<Option<_>>()
                .ok_or_else(|| type_error(value))?,
        )),
        _ => Err(type_error(value)),
    }
}

fn type_error(value: &Json) -> rusqlite::Error {
    fail(format!(
        "D1_TYPE_ERROR: Type '{}' not supported for value '{value}'",
        if value.is_array() { "array" } else { "object" }
    ))
}

/// Writes a value as Cloudflare answers it: a BLOB is an array of bytes.
fn write_value(out: &mut Vec<u8>, value: ValueRef<'_>) {
    match value {
        ValueRef::Null => write_json(out, &()),
        ValueRef::Integer(i) => write_json(out, &i),
        ValueRef::Real(f) => write_json(out, &f),
        ValueRef::Text(t) => write_json(out, &String::from_utf8_lossy(t)),
        ValueRef::Blob(b) => write_json(out, b),
    }
}

/// A failed statement as Cloudflare answers it.
pub(crate) fn refusal(error: &rusqlite::Error) -> Refused {
    if let rusqlite::Error::ToSqlConversionFailure(inner) = error
        && let Some(Fail(message)) = inner.downcast_ref::<Fail>()
    {
        return sql_error(message.clone());
    }
    let message = match error {
        rusqlite::Error::SqliteFailure(e, detail) => match e.extended_code & 0xff {
            rusqlite::ffi::SQLITE_FULL => "D1_ERROR: Exceeded maximum DB size.".into(),
            rusqlite::ffi::SQLITE_INTERRUPT => {
                "D1_ERROR: D1 DB exceeded its CPU time limit and was reset.".into()
            }
            code => format!(
                "D1_ERROR: {}: SQLITE_{}",
                detail.clone().unwrap_or_else(|| e.to_string()),
                code_name(code)
            ),
        },
        // An error SQLite places in the statement text, as Cloudflare shows it.
        rusqlite::Error::SqlInputError {
            error, msg, offset, ..
        } => format!(
            "D1_ERROR: {msg} at offset {offset}: SQLITE_{}",
            code_name(error.extended_code & 0xff)
        ),
        other => format!("D1_ERROR: {other}"),
    };
    sql_error(message)
}

/// SQLite's primary result code names.
fn code_name(code: i32) -> &'static str {
    const NAMES: [&str; 27] = [
        "OK",
        "ERROR",
        "INTERNAL",
        "PERM",
        "ABORT",
        "BUSY",
        "LOCKED",
        "NOMEM",
        "READONLY",
        "INTERRUPT",
        "IOERR",
        "CORRUPT",
        "NOTFOUND",
        "FULL",
        "CANTOPEN",
        "PROTOCOL",
        "EMPTY",
        "SCHEMA",
        "TOOBIG",
        "CONSTRAINT",
        "MISMATCH",
        "MISUSE",
        "NOLFS",
        "AUTH",
        "FORMAT",
        "RANGE",
        "NOTADB",
    ];
    usize::try_from(code)
        .ok()
        .and_then(|i| NAMES.get(i))
        .copied()
        .unwrap_or("ERROR")
}

#[cfg(test)]
#[path = "../../tests/unit/d1.rs"]
mod tests;
