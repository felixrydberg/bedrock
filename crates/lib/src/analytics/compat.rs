//! Cloudflare Analytics Engine write/SQL compatibility and OTLP JSON ingest parsers (#232 / A-06).

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tonic::Status;

use super::schema::{EventRow, LogRow, MetricRow, RowBatch, SpanRow};

pub const AE_MAX_BLOBS: usize = 20;
pub const AE_MAX_BLOB_BYTES: usize = 16 * 1024;
pub const AE_MAX_DOUBLES: usize = 20;
pub const AE_MAX_INDEXES: usize = 1;
pub const AE_MAX_INDEX_BYTES: usize = 96;
pub const AE_MAX_SQL_BYTES: usize = 32 * 1024;

pub const OTLP_MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
pub const OTLP_MAX_ROWS: usize = 10_000;
pub const DEFAULT_SERVICE_NAME: &str = "unknown_service";

const FORBIDDEN_SQL_KEYWORDS: &[&str] = &[
    "PRAGMA",
    "COPY",
    "ATTACH",
    "DETACH",
    "INSTALL",
    "LOAD",
    "SET",
    "RESET",
    "CALL",
    "CREATE",
    "ALTER",
    "DROP",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "TRUNCATE",
    "EXPORT",
    "IMPORT",
    "CHECKPOINT",
    "VACUUM",
    "READ_CSV",
    "READ_PARQUET",
    "READ_JSON",
    "READ_TEXT",
    "READ_BLOB",
    "GLOB",
    "PARQUET_SCAN",
    "PARQUET_METADATA",
    "DUCKDB_SETTINGS",
    "DUCKDB_SECRETS",
    "CURRENT_SETTING",
    "GETENV",
];

/// Cloudflare Workers Analytics Engine write payload mapped onto Bedrock `events`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AeDataPoint {
    #[serde(default)]
    pub blobs: Vec<String>,
    #[serde(default)]
    pub doubles: Vec<f64>,
    #[serde(default)]
    pub indexes: Vec<String>,
    #[serde(default)]
    pub timestamp_ns: Option<i64>,
    #[serde(default)]
    pub sample_interval: Option<f64>,
}

#[derive(Serialize)]
struct AeAttributes<'a> {
    blobs: &'a [String],
    doubles: &'a [f64],
    #[serde(rename = "_sample_interval")]
    sample_interval: f64,
}

impl AeDataPoint {
    /// Validates AE limits and converts this data point into an [`EventRow`].
    pub fn into_event_row(self, committed_at_ms: i64) -> Result<EventRow, Status> {
        if self.blobs.len() > AE_MAX_BLOBS {
            return Err(Status::invalid_argument(format!(
                "AE data point has {} blobs (max {AE_MAX_BLOBS})",
                self.blobs.len()
            )));
        }
        let mut blob_bytes = 0usize;
        for blob in &self.blobs {
            blob_bytes = blob_bytes.saturating_add(blob.len());
            if blob_bytes > AE_MAX_BLOB_BYTES {
                return Err(Status::invalid_argument(format!(
                    "AE data point blobs exceed {AE_MAX_BLOB_BYTES} bytes"
                )));
            }
        }
        if self.doubles.len() > AE_MAX_DOUBLES {
            return Err(Status::invalid_argument(format!(
                "AE data point has {} doubles (max {AE_MAX_DOUBLES})",
                self.doubles.len()
            )));
        }
        if self.doubles.iter().any(|v| !v.is_finite()) {
            return Err(Status::invalid_argument(
                "AE data point doubles must be finite numbers",
            ));
        }
        if self.indexes.len() > AE_MAX_INDEXES {
            return Err(Status::invalid_argument(format!(
                "AE data point has {} indexes (max {AE_MAX_INDEXES})",
                self.indexes.len()
            )));
        }
        if let Some(index) = self.indexes.first()
            && index.len() > AE_MAX_INDEX_BYTES
        {
            return Err(Status::invalid_argument(format!(
                "AE data point index exceeds {AE_MAX_INDEX_BYTES} bytes"
            )));
        }

        let sample_interval = self.sample_interval.unwrap_or(1.0);
        if !sample_interval.is_finite() || sample_interval <= 0.0 {
            return Err(Status::invalid_argument(
                "AE sample_interval must be a finite positive number",
            ));
        }

        let timestamp_ns = self
            .timestamp_ns
            .unwrap_or_else(|| (crate::wall_ms() as i64).saturating_mul(1_000_000));
        let attributes_json = serde_json::to_string(&AeAttributes {
            blobs: &self.blobs,
            doubles: &self.doubles,
            sample_interval,
        })
        .map_err(|e| Status::internal(format!("failed to encode AE attributes JSON: {e}")))?;

        Ok(EventRow {
            timestamp_ns,
            committed_at_ms,
            event_name: "data_point".into(),
            index_key: self.indexes.into_iter().next(),
            value: self.doubles.first().copied(),
            attributes_json: Some(attributes_json),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenKind {
    Word,
    Number,
    SingleQuoted,
    DoubleQuoted,
    BacktickQuoted,
    LParen,
    RParen,
    Comma,
    Semicolon,
    Dot,
    Whitespace,
    Comment,
    Other,
}

#[derive(Clone, Copy, Debug)]
struct Token<'a> {
    kind: TokenKind,
    text: &'a str,
}

fn lex_sql(sql: &str) -> Result<Vec<Token<'_>>, Status> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;

    while i < bytes.len() {
        let start = i;
        let b = bytes[i];
        match b {
            b'\'' => {
                i += 1;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    i += 1;
                }
                if !closed {
                    return Err(Status::invalid_argument(
                        "unterminated single-quoted SQL literal",
                    ));
                }
                tokens.push(Token {
                    kind: TokenKind::SingleQuoted,
                    text: &sql[start..i],
                });
            }
            b'"' => {
                i += 1;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    i += 1;
                }
                if !closed {
                    return Err(Status::invalid_argument(
                        "unterminated double-quoted SQL identifier",
                    ));
                }
                tokens.push(Token {
                    kind: TokenKind::DoubleQuoted,
                    text: &sql[start..i],
                });
            }
            b'`' => {
                i += 1;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'`' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    i += 1;
                }
                if !closed {
                    return Err(Status::invalid_argument(
                        "unterminated backtick-quoted SQL identifier",
                    ));
                }
                tokens.push(Token {
                    kind: TokenKind::BacktickQuoted,
                    text: &sql[start..i],
                });
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                tokens.push(Token {
                    kind: TokenKind::Comment,
                    text: &sql[start..i],
                });
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                if depth > 0 {
                    return Err(Status::invalid_argument("unterminated SQL block comment"));
                }
                tokens.push(Token {
                    kind: TokenKind::Comment,
                    text: &sql[start..i],
                });
            }
            b'(' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::LParen,
                    text: &sql[start..i],
                });
            }
            b')' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::RParen,
                    text: &sql[start..i],
                });
            }
            b',' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Comma,
                    text: &sql[start..i],
                });
            }
            b';' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Semicolon,
                    text: &sql[start..i],
                });
            }
            b'.' => {
                i += 1;
                tokens.push(Token {
                    kind: TokenKind::Dot,
                    text: &sql[start..i],
                });
            }
            _ if b.is_ascii_whitespace() => {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                tokens.push(Token {
                    kind: TokenKind::Whitespace,
                    text: &sql[start..i],
                });
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(Token {
                    kind: TokenKind::Word,
                    text: &sql[start..i],
                });
            }
            _ if b.is_ascii_digit() => {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                tokens.push(Token {
                    kind: TokenKind::Number,
                    text: &sql[start..i],
                });
            }
            _ => {
                let ch = sql[i..].chars().next().expect("non-empty UTF-8 slice");
                i += ch.len_utf8();
                tokens.push(Token {
                    kind: TokenKind::Other,
                    text: &sql[start..i],
                });
            }
        }
    }

    Ok(tokens)
}

/// Validates and rewrites a Cloudflare Analytics Engine SQL query into DuckDB SQL against `events`.
pub fn rewrite_ae_sql(sql: &str, dataset_name: &str) -> Result<String, Status> {
    if sql.len() > AE_MAX_SQL_BYTES {
        return Err(Status::invalid_argument(format!(
            "AE SQL query exceeds {AE_MAX_SQL_BYTES} bytes"
        )));
    }

    let tokens = lex_sql(sql)?;
    if tokens.iter().any(|t| t.kind == TokenKind::Semicolon) {
        return Err(Status::invalid_argument(
            "semicolons and multi-statement queries are not allowed",
        ));
    }

    let Some(first_sig) = tokens
        .iter()
        .find(|t| !matches!(t.kind, TokenKind::Whitespace | TokenKind::Comment))
    else {
        return Err(Status::invalid_argument("SQL query must not be empty"));
    };
    if first_sig.kind != TokenKind::Word
        || !(first_sig.text.eq_ignore_ascii_case("SELECT")
            || first_sig.text.eq_ignore_ascii_case("WITH"))
    {
        return Err(Status::invalid_argument(
            "only SELECT and WITH queries are allowed",
        ));
    }

    for tok in &tokens {
        if tok.kind == TokenKind::Word
            && FORBIDDEN_SQL_KEYWORDS
                .iter()
                .any(|kw| tok.text.eq_ignore_ascii_case(kw))
        {
            return Err(Status::invalid_argument(format!(
                "forbidden SQL keyword: {}",
                tok.text
            )));
        }
    }

    rewrite_tokens(&tokens, dataset_name)
}

fn next_sig(tokens: &[Token<'_>], mut idx: usize) -> Option<usize> {
    while idx < tokens.len() {
        if !matches!(tokens[idx].kind, TokenKind::Whitespace | TokenKind::Comment) {
            return Some(idx);
        }
        idx += 1;
    }
    None
}

fn matches_dataset_ident(tok: Token<'_>, dataset_name: &str) -> bool {
    if dataset_name.is_empty() {
        return false;
    }
    match tok.kind {
        TokenKind::Word => tok.text.eq_ignore_ascii_case(dataset_name),
        TokenKind::DoubleQuoted => unescape_quoted(tok.text, '"') == dataset_name,
        TokenKind::BacktickQuoted => unescape_quoted(tok.text, '`') == dataset_name,
        _ => false,
    }
}

fn unescape_quoted(raw: &str, quote: char) -> String {
    let inner = &raw[1..raw.len() - 1];
    let mut doubled = String::with_capacity(2);
    doubled.push(quote);
    doubled.push(quote);
    let mut single = String::with_capacity(1);
    single.push(quote);
    inner.replace(&doubled, &single)
}

fn parse_paren_args<'a>(
    tokens: &'a [Token<'a>],
    lparen_idx: usize,
) -> Result<(Vec<&'a [Token<'a>]>, usize), Status> {
    let mut args = Vec::new();
    let mut depth = 1usize;
    let mut arg_start = lparen_idx + 1;
    let mut i = lparen_idx + 1;
    let mut seen_sig_in_arg = false;

    while i < tokens.len() {
        match tokens[i].kind {
            TokenKind::LParen => {
                depth += 1;
                seen_sig_in_arg = true;
            }
            TokenKind::RParen => {
                depth -= 1;
                if depth == 0 {
                    if seen_sig_in_arg || !args.is_empty() {
                        args.push(&tokens[arg_start..i]);
                    }
                    return Ok((args, i + 1));
                }
            }
            TokenKind::Comma if depth == 1 => {
                args.push(&tokens[arg_start..i]);
                arg_start = i + 1;
                seen_sig_in_arg = false;
            }
            TokenKind::Whitespace | TokenKind::Comment => {}
            _ => {
                seen_sig_in_arg = true;
            }
        }
        i += 1;
    }

    Err(Status::invalid_argument(
        "unbalanced parentheses in SQL function call",
    ))
}

fn parse_ae_index(word: &str, prefix: &str) -> Option<usize> {
    if word.len() <= prefix.len() || !word[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return None;
    }
    let suffix = &word[prefix.len()..];
    if suffix.starts_with('0') || !suffix.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let idx: usize = suffix.parse().ok()?;
    (1..=20).contains(&idx).then_some(idx - 1)
}

fn rewrite_ae_column(word: &str) -> Option<String> {
    if let Some(idx) = parse_ae_index(word, "blob") {
        return Some(format!(
            "COALESCE(json_extract_string(attributes, '$.blobs[{idx}]'), '')"
        ));
    }
    if let Some(idx) = parse_ae_index(word, "double") {
        return Some(format!(
            "COALESCE(CAST(json_extract(attributes, '$.doubles[{idx}]') AS DOUBLE), 0.0)"
        ));
    }
    if word.eq_ignore_ascii_case("index1") {
        return Some("COALESCE(index_key, '')".into());
    }
    if word.eq_ignore_ascii_case("_sample_interval") {
        return Some(
            "COALESCE(CAST(json_extract(attributes, '$._sample_interval') AS DOUBLE), 1.0)".into(),
        );
    }
    None
}

fn rewrite_tokens(tokens: &[Token<'_>], dataset_name: &str) -> Result<String, Status> {
    let mut out = String::new();
    let mut i = 0;

    while i < tokens.len() {
        let tok = tokens[i];
        if tok.kind == TokenKind::Word {
            if tok.text.eq_ignore_ascii_case("FROM") {
                out.push_str(tok.text);
                if let Some(target_idx) = next_sig(tokens, i + 1) {
                    let followed_by_dot = next_sig(tokens, target_idx + 1)
                        .is_some_and(|n| tokens[n].kind == TokenKind::Dot);
                    if !followed_by_dot && matches_dataset_ident(tokens[target_idx], dataset_name) {
                        for gap in &tokens[i + 1..target_idx] {
                            out.push_str(gap.text);
                        }
                        out.push_str("events");
                        i = target_idx + 1;
                        continue;
                    }
                }
                i += 1;
                continue;
            }

            if let Some(paren_idx) = next_sig(tokens, i + 1)
                && tokens[paren_idx].kind == TokenKind::LParen
            {
                if tok.text.eq_ignore_ascii_case("toStartOfInterval") {
                    let (args, next_i) = parse_paren_args(tokens, paren_idx)?;
                    if args.len() != 2 {
                        return Err(Status::invalid_argument(
                            "toStartOfInterval expects 2 arguments",
                        ));
                    }
                    let expr = rewrite_tokens(args[0], dataset_name)?;
                    let interval = rewrite_tokens(args[1], dataset_name)?;
                    out.push_str("time_bucket(");
                    out.push_str(interval.trim());
                    out.push_str(", ");
                    out.push_str(expr.trim());
                    out.push(')');
                    i = next_i;
                    continue;
                }
                if tok.text.eq_ignore_ascii_case("intDiv") {
                    let (args, next_i) = parse_paren_args(tokens, paren_idx)?;
                    if args.len() != 2 {
                        return Err(Status::invalid_argument("intDiv expects 2 arguments"));
                    }
                    let a = rewrite_tokens(args[0], dataset_name)?;
                    let b = rewrite_tokens(args[1], dataset_name)?;
                    out.push_str("CAST(FLOOR((");
                    out.push_str(a.trim());
                    out.push_str(") / (");
                    out.push_str(b.trim());
                    out.push_str(")) AS BIGINT)");
                    i = next_i;
                    continue;
                }
                if tok.text.eq_ignore_ascii_case("formatDateTime") {
                    let (args, next_i) = parse_paren_args(tokens, paren_idx)?;
                    if args.len() != 2 {
                        return Err(Status::invalid_argument(
                            "formatDateTime expects 2 arguments",
                        ));
                    }
                    let ts = rewrite_tokens(args[0], dataset_name)?;
                    let fmt = rewrite_tokens(args[1], dataset_name)?;
                    out.push_str("strftime(");
                    out.push_str(ts.trim());
                    out.push_str(", ");
                    out.push_str(fmt.trim());
                    out.push(')');
                    i = next_i;
                    continue;
                }
                if tok.text.eq_ignore_ascii_case("NOW") {
                    let (args, next_i) = parse_paren_args(tokens, paren_idx)?;
                    if !args.is_empty() {
                        return Err(Status::invalid_argument("NOW expects 0 arguments"));
                    }
                    out.push_str("now()");
                    i = next_i;
                    continue;
                }
            }

            if let Some(rewritten) = rewrite_ae_column(tok.text) {
                out.push_str(&rewritten);
                i += 1;
                continue;
            }
        }

        out.push_str(tok.text);
        i += 1;
    }

    Ok(out)
}

/// Parses an OTLP/JSON `ExportLogsServiceRequest` payload into a [`RowBatch::Logs`].
pub fn parse_otlp_logs(body: &[u8], committed_at_ms: i64) -> Result<RowBatch, Status> {
    let root = parse_otlp_root(body)?;
    let mut rows = Vec::new();

    if let Some(resource_logs) = root.get("resourceLogs").and_then(Value::as_array) {
        for rl in resource_logs {
            let res_attrs =
                extract_attributes(rl.get("resource").and_then(|r| r.get("attributes")));
            let service_name = extract_service_name(&res_attrs);
            if let Some(scope_logs) = rl.get("scopeLogs").and_then(Value::as_array) {
                for sl in scope_logs {
                    let scope_attrs =
                        extract_attributes(sl.get("scope").and_then(|s| s.get("attributes")));
                    if let Some(log_records) = sl.get("logRecords").and_then(Value::as_array) {
                        for lr in log_records {
                            check_row_limit(rows.len())?;
                            let timestamp_ns = parse_ts_ns(
                                lr.get("timeUnixNano")
                                    .or_else(|| lr.get("observedTimeUnixNano")),
                            )?;
                            let severity_number =
                                lr.get("severityNumber")
                                    .and_then(Value::as_i64)
                                    .unwrap_or(0) as i32;
                            let severity_text = lr
                                .get("severityText")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let trace_id = non_empty_str(lr.get("traceId"));
                            let span_id = non_empty_str(lr.get("spanId"));
                            let body = extract_body_string(lr.get("body"));
                            let item_attrs = extract_attributes(lr.get("attributes"));
                            let attributes_json =
                                merge_attributes_json(&res_attrs, &scope_attrs, &item_attrs)?;
                            rows.push(LogRow {
                                timestamp_ns,
                                committed_at_ms,
                                severity_number,
                                severity_text,
                                service_name: service_name.clone(),
                                trace_id,
                                span_id,
                                body,
                                attributes_json,
                            });
                        }
                    }
                }
            }
        }
    }

    if rows.is_empty() {
        return Err(Status::invalid_argument(
            "OTLP logs batch contains no log records",
        ));
    }
    Ok(RowBatch::Logs(rows))
}

/// Parses an OTLP/JSON `ExportTraceServiceRequest` payload into a [`RowBatch::Spans`].
pub fn parse_otlp_traces(body: &[u8], committed_at_ms: i64) -> Result<RowBatch, Status> {
    let root = parse_otlp_root(body)?;
    let mut rows = Vec::new();

    if let Some(resource_spans) = root.get("resourceSpans").and_then(Value::as_array) {
        for rs in resource_spans {
            let res_attrs =
                extract_attributes(rs.get("resource").and_then(|r| r.get("attributes")));
            let service_name = extract_service_name(&res_attrs);
            if let Some(scope_spans) = rs.get("scopeSpans").and_then(Value::as_array) {
                for ss in scope_spans {
                    let scope_attrs =
                        extract_attributes(ss.get("scope").and_then(|s| s.get("attributes")));
                    if let Some(spans) = ss.get("spans").and_then(Value::as_array) {
                        for sp in spans {
                            check_row_limit(rows.len())?;
                            let timestamp_ns = parse_ts_ns(sp.get("startTimeUnixNano"))?;
                            let end_timestamp_ns = parse_ts_ns(sp.get("endTimeUnixNano"))?;
                            let duration_ns = end_timestamp_ns.saturating_sub(timestamp_ns).max(0);
                            let trace_id = sp
                                .get("traceId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let span_id = sp
                                .get("spanId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let parent_span_id = non_empty_str(sp.get("parentSpanId"));
                            let name = sp
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let kind = parse_span_kind(sp.get("kind"));
                            let status = sp.get("status");
                            let status_code = parse_status_code(status.and_then(|s| s.get("code")));
                            let status_message =
                                non_empty_str(status.and_then(|s| s.get("message")));
                            let item_attrs = extract_attributes(sp.get("attributes"));
                            let attributes_json =
                                merge_attributes_json(&res_attrs, &scope_attrs, &item_attrs)?;
                            rows.push(SpanRow {
                                timestamp_ns,
                                end_timestamp_ns,
                                duration_ns,
                                committed_at_ms,
                                service_name: service_name.clone(),
                                trace_id,
                                span_id,
                                parent_span_id,
                                name,
                                kind,
                                status_code,
                                status_message,
                                attributes_json,
                            });
                        }
                    }
                }
            }
        }
    }

    if rows.is_empty() {
        return Err(Status::invalid_argument(
            "OTLP traces batch contains no spans",
        ));
    }
    Ok(RowBatch::Spans(rows))
}

/// Parses an OTLP/JSON `ExportMetricsServiceRequest` payload (`gauge` and `sum`) into a [`RowBatch::Metrics`].
pub fn parse_otlp_metrics(body: &[u8], committed_at_ms: i64) -> Result<RowBatch, Status> {
    let root = parse_otlp_root(body)?;
    let mut rows = Vec::new();

    if let Some(resource_metrics) = root.get("resourceMetrics").and_then(Value::as_array) {
        for rm in resource_metrics {
            let res_attrs =
                extract_attributes(rm.get("resource").and_then(|r| r.get("attributes")));
            let service_name = extract_service_name(&res_attrs);
            if let Some(scope_metrics) = rm.get("scopeMetrics").and_then(Value::as_array) {
                for sm in scope_metrics {
                    let scope_attrs =
                        extract_attributes(sm.get("scope").and_then(|s| s.get("attributes")));
                    if let Some(metrics) = sm.get("metrics").and_then(Value::as_array) {
                        for m in metrics {
                            let metric_name = m
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let unit = non_empty_str(m.get("unit"));
                            for (field, metric_type) in [("gauge", 1i32), ("sum", 2i32)] {
                                let Some(dps) = m
                                    .get(field)
                                    .and_then(|s| s.get("dataPoints"))
                                    .and_then(Value::as_array)
                                else {
                                    continue;
                                };
                                for dp in dps {
                                    check_row_limit(rows.len())?;
                                    let timestamp_ns = parse_ts_ns(
                                        dp.get("timeUnixNano")
                                            .or_else(|| dp.get("startTimeUnixNano")),
                                    )?;
                                    let (value_f64, value_i64) = parse_dp_value(dp)?;
                                    let item_attrs = extract_attributes(dp.get("attributes"));
                                    let attributes_json = merge_attributes_json(
                                        &res_attrs,
                                        &scope_attrs,
                                        &item_attrs,
                                    )?;
                                    rows.push(MetricRow {
                                        timestamp_ns,
                                        committed_at_ms,
                                        service_name: service_name.clone(),
                                        metric_name: metric_name.clone(),
                                        metric_type,
                                        value_f64,
                                        value_i64,
                                        unit: unit.clone(),
                                        attributes_json,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    if rows.is_empty() {
        return Err(Status::invalid_argument(
            "OTLP metrics batch contains no data points",
        ));
    }
    Ok(RowBatch::Metrics(rows))
}

fn parse_otlp_root(body: &[u8]) -> Result<Value, Status> {
    if body.len() > OTLP_MAX_BODY_BYTES {
        return Err(Status::invalid_argument(format!(
            "OTLP payload exceeds {OTLP_MAX_BODY_BYTES} bytes"
        )));
    }
    serde_json::from_slice(body)
        .map_err(|e| Status::invalid_argument(format!("invalid OTLP JSON: {e}")))
}

fn check_row_limit(current_len: usize) -> Result<(), Status> {
    if current_len >= OTLP_MAX_ROWS {
        return Err(Status::invalid_argument(format!(
            "OTLP batch exceeds {OTLP_MAX_ROWS} rows"
        )));
    }
    Ok(())
}

fn parse_ts_ns(value: Option<&Value>) -> Result<i64, Status> {
    match value {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok()))
            .ok_or_else(|| Status::invalid_argument("invalid OTLP nanosecond timestamp")),
        Some(Value::String(s)) if s.is_empty() => Ok(0),
        Some(Value::String(s)) => s
            .parse::<i64>()
            .or_else(|_| {
                s.parse::<u64>()
                    .map_err(|_| ())
                    .and_then(|u| i64::try_from(u).map_err(|_| ()))
            })
            .map_err(|_| Status::invalid_argument("invalid OTLP nanosecond timestamp string")),
        Some(_) => Err(Status::invalid_argument(
            "OTLP nanosecond timestamp must be a string or integer",
        )),
    }
}

fn parse_dp_value(dp: &Value) -> Result<(Option<f64>, Option<i64>), Status> {
    if let Some(v) = dp.get("asDouble") {
        let f = match v {
            Value::Number(n) => n.as_f64(),
            Value::String(s) => s.parse::<f64>().ok(),
            _ => None,
        }
        .ok_or_else(|| Status::invalid_argument("invalid OTLP asDouble value"))?;
        if !f.is_finite() {
            return Err(Status::invalid_argument(
                "OTLP asDouble value must be finite",
            ));
        }
        return Ok((Some(f), None));
    }
    if let Some(v) = dp.get("asInt") {
        let i = match v {
            Value::Number(n) => n.as_i64(),
            Value::String(s) => s.parse::<i64>().ok(),
            _ => None,
        }
        .ok_or_else(|| Status::invalid_argument("invalid OTLP asInt value"))?;
        return Ok((None, Some(i)));
    }
    Ok((None, None))
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn parse_span_kind(value: Option<&Value>) -> i32 {
    match value {
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) as i32,
        Some(Value::String(s)) => match s.as_str() {
            "SPAN_KIND_INTERNAL" => 1,
            "SPAN_KIND_SERVER" => 2,
            "SPAN_KIND_CLIENT" => 3,
            "SPAN_KIND_PRODUCER" => 4,
            "SPAN_KIND_CONSUMER" => 5,
            _ => 0,
        },
        _ => 0,
    }
}

fn parse_status_code(value: Option<&Value>) -> i32 {
    match value {
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) as i32,
        Some(Value::String(s)) => match s.as_str() {
            "STATUS_CODE_OK" => 1,
            "STATUS_CODE_ERROR" => 2,
            _ => 0,
        },
        _ => 0,
    }
}

fn otlp_any_value(value: &Value) -> Value {
    let Some(obj) = value.as_object() else {
        return value.clone();
    };
    if let Some(s) = obj.get("stringValue") {
        return s.clone();
    }
    if let Some(b) = obj.get("boolValue") {
        return b.clone();
    }
    if let Some(n) = obj.get("intValue") {
        if let Some(i) = n.as_i64() {
            return Value::from(i);
        }
        if let Some(s) = n.as_str()
            && let Ok(i) = s.parse::<i64>()
        {
            return Value::from(i);
        }
        return n.clone();
    }
    if let Some(d) = obj.get("doubleValue") {
        return d.clone();
    }
    if let Some(b) = obj.get("bytesValue") {
        return b.clone();
    }
    if let Some(arr) = obj
        .get("arrayValue")
        .and_then(|v| v.get("values"))
        .and_then(Value::as_array)
    {
        return Value::Array(arr.iter().map(otlp_any_value).collect());
    }
    if let Some(kv) = obj
        .get("kvlistValue")
        .and_then(|v| v.get("values"))
        .and_then(Value::as_array)
    {
        let mut map = Map::new();
        for entry in kv {
            if let (Some(k), Some(v)) =
                (entry.get("key").and_then(Value::as_str), entry.get("value"))
            {
                map.insert(k.to_owned(), otlp_any_value(v));
            }
        }
        return Value::Object(map);
    }
    value.clone()
}

fn extract_attributes(value: Option<&Value>) -> Map<String, Value> {
    let mut map = Map::new();
    let Some(items) = value.and_then(Value::as_array) else {
        return map;
    };
    for item in items {
        if let (Some(k), Some(v)) = (item.get("key").and_then(Value::as_str), item.get("value")) {
            map.insert(k.to_owned(), otlp_any_value(v));
        }
    }
    map
}

fn extract_service_name(res_attrs: &Map<String, Value>) -> String {
    res_attrs
        .get("service.name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map_or_else(|| DEFAULT_SERVICE_NAME.to_owned(), ToOwned::to_owned)
}

fn extract_body_string(value: Option<&Value>) -> String {
    let Some(v) = value else {
        return String::new();
    };
    match otlp_any_value(v) {
        Value::String(s) => s,
        Value::Null => String::new(),
        other => serde_json::to_string(&other).unwrap_or_default(),
    }
}

fn merge_attributes_json(
    res_attrs: &Map<String, Value>,
    scope_attrs: &Map<String, Value>,
    item_attrs: &Map<String, Value>,
) -> Result<Option<String>, Status> {
    if res_attrs.is_empty() && scope_attrs.is_empty() && item_attrs.is_empty() {
        return Ok(None);
    }
    let mut merged = Map::new();
    for (k, v) in res_attrs {
        merged.insert(k.clone(), v.clone());
    }
    for (k, v) in scope_attrs {
        merged.insert(k.clone(), v.clone());
    }
    for (k, v) in item_attrs {
        merged.insert(k.clone(), v.clone());
    }
    serde_json::to_string(&merged)
        .map(Some)
        .map_err(|e| Status::internal(format!("failed to encode OTLP attributes JSON: {e}")))
}
