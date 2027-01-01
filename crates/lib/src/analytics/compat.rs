//! Cloudflare Analytics Engine write/SQL compatibility and OTLP JSON ingest parsers (#232 / A-06).

use std::collections::BTreeSet;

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
pub const AE_MAX_SQL_DEPTH: usize = 64;

pub const OTLP_MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
pub const OTLP_MAX_ROWS: usize = 10_000;
pub const OTLP_MAX_ATTR_BYTES_PER_ROW: usize = 64 * 1024;
pub const OTLP_MAX_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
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
    "READ_CSV_AUTO",
    "READ_PARQUET",
    "READ_JSON",
    "READ_JSON_AUTO",
    "READ_JSON_OBJECTS",
    "READ_JSON_OBJECTS_AUTO",
    "READ_NDJSON",
    "READ_NDJSON_AUTO",
    "READ_NDJSON_OBJECTS",
    "READ_TEXT",
    "READ_BLOB",
    "SNIFF_CSV",
    "CSV_SCAN",
    "JSON_SCAN",
    "GLOB",
    "PARQUET_SCAN",
    "PARQUET_METADATA",
    "PARQUET_SCHEMA",
    "PARQUET_KV_METADATA",
    "PARQUET_FILE_METADATA",
    "SQLITE_SCAN",
    "SQLITE_ATTACH",
    "POSTGRES_SCAN",
    "MYSQL_SCAN",
    "QUERY",
    "QUERY_TABLE",
    "DUCKDB_SETTINGS",
    "DUCKDB_SECRETS",
    "DUCKDB_DATABASES",
    "DUCKDB_TABLES",
    "DUCKDB_VIEWS",
    "DUCKDB_COLUMNS",
    "DUCKDB_FUNCTIONS",
    "DUCKDB_EXTENSIONS",
    "DUCKDB_MEMORY",
    "DUCKDB_TEMPORARY_FILES",
    "PRAGMA_DATABASE_LIST",
    "PRAGMA_TABLE_INFO",
    "PRAGMA_VERSION",
    "WHICH_SECRET",
    "SQLITE_MASTER",
    "SQLITE_SCHEMA",
    "CURRENT_SETTING",
    "GETENV",
    "EXECUTE",
    "PREPARE",
];

const FROM_CLAUSE_END_KEYWORDS: &[&str] = &[
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "QUALIFY",
    "WINDOW",
    "SETTINGS",
    "FORMAT",
    "FETCH",
    "INTO",
];

const EXPR_FROM_FUNCTIONS: &[&str] = &[
    "TRIM",
    "LTRIM",
    "RTRIM",
    "BTRIM",
    "EXTRACT",
    "SUBSTRING",
    "SUBSTR",
    "OVERLAY",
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

        let timestamp_ns = match self.timestamp_ns {
            Some(ts) if ts < 0 => {
                return Err(Status::invalid_argument(
                    "AE timestamp_ns must be non-negative",
                ));
            }
            Some(ts) => ts,
            None => i64::try_from(crate::wall_ms())
                .unwrap_or(i64::MAX)
                .saturating_mul(1_000_000),
        };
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
            b'$' => {
                return Err(Status::invalid_argument(
                    "dollar-quoted strings and '$' tokens are not allowed in AE SQL",
                ));
            }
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
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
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
            b'e' | b'E' if i + 1 < bytes.len() && bytes[i + 1] == b'\'' => {
                return Err(Status::invalid_argument(
                    "escape string literals (E'...') are not allowed in AE SQL",
                ));
            }
            b'u' | b'U'
                if i + 2 < bytes.len()
                    && bytes[i + 1] == b'&'
                    && (bytes[i + 2] == b'"' || bytes[i + 2] == b'\'') =>
            {
                return Err(Status::invalid_argument(
                    "unicode-escaped literals and identifiers (U&...) are not allowed in AE SQL",
                ));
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

fn is_forbidden_keyword(ident: &str) -> bool {
    FORBIDDEN_SQL_KEYWORDS
        .iter()
        .any(|kw| ident.eq_ignore_ascii_case(kw))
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
        match tok.kind {
            TokenKind::Word if is_forbidden_keyword(tok.text) => {
                return Err(Status::invalid_argument(format!(
                    "forbidden SQL keyword: {}",
                    tok.text
                )));
            }
            TokenKind::DoubleQuoted => {
                let ident = unescape_quoted(tok.text, '"');
                if is_forbidden_keyword(&ident) {
                    return Err(Status::invalid_argument(format!(
                        "forbidden SQL keyword: {ident}"
                    )));
                }
            }
            TokenKind::BacktickQuoted => {
                let ident = unescape_quoted(tok.text, '`');
                if is_forbidden_keyword(&ident) {
                    return Err(Status::invalid_argument(format!(
                        "forbidden SQL keyword: {ident}"
                    )));
                }
            }
            _ => {}
        }
    }

    let ctes = collect_cte_names(&tokens);
    rewrite_tokens(&tokens, dataset_name, &ctes, 0)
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

fn ident_text(tok: Token<'_>) -> Option<String> {
    match tok.kind {
        TokenKind::Word => Some(tok.text.to_owned()),
        TokenKind::DoubleQuoted => Some(unescape_quoted(tok.text, '"')),
        TokenKind::BacktickQuoted => Some(unescape_quoted(tok.text, '`')),
        _ => None,
    }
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

fn backtick_to_double_quoted(raw: &str) -> String {
    let unescaped = unescape_quoted(raw, '`');
    let escaped = unescaped.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

fn find_matching_rparen(tokens: &[Token<'_>], lparen_idx: usize) -> Result<usize, Status> {
    let mut depth = 1usize;
    let mut i = lparen_idx + 1;
    while i < tokens.len() {
        match tokens[i].kind {
            TokenKind::LParen => depth += 1,
            TokenKind::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Ok(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    Err(Status::invalid_argument("unbalanced parentheses in SQL"))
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

fn collect_cte_names(tokens: &[Token<'_>]) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let Some(mut idx) = next_sig(tokens, 0) else {
        return names;
    };
    if tokens[idx].kind != TokenKind::Word || !tokens[idx].text.eq_ignore_ascii_case("WITH") {
        return names;
    }
    let Some(mut cur) = next_sig(tokens, idx + 1) else {
        return names;
    };
    if tokens[cur].kind == TokenKind::Word && tokens[cur].text.eq_ignore_ascii_case("RECURSIVE") {
        let Some(next) = next_sig(tokens, cur + 1) else {
            return names;
        };
        cur = next;
    }

    while let Some(name) = ident_text(tokens[cur]) {
        idx = cur + 1;
        let Some(mut after_name) = next_sig(tokens, idx) else {
            break;
        };
        // Skip optional column list: cte(a, b) AS (...)
        if tokens[after_name].kind == TokenKind::LParen {
            let Ok(rparen) = find_matching_rparen(tokens, after_name) else {
                break;
            };
            let Some(next) = next_sig(tokens, rparen + 1) else {
                break;
            };
            after_name = next;
        }
        if tokens[after_name].kind != TokenKind::Word
            || !tokens[after_name].text.eq_ignore_ascii_case("AS")
        {
            break;
        }
        let Some(mut after_as) = next_sig(tokens, after_name + 1) else {
            break;
        };
        // Skip optional MATERIALIZED / NOT MATERIALIZED.
        if tokens[after_as].kind == TokenKind::Word
            && tokens[after_as].text.eq_ignore_ascii_case("NOT")
        {
            let Some(next) = next_sig(tokens, after_as + 1) else {
                break;
            };
            after_as = next;
        }
        if tokens[after_as].kind == TokenKind::Word
            && tokens[after_as].text.eq_ignore_ascii_case("MATERIALIZED")
        {
            let Some(next) = next_sig(tokens, after_as + 1) else {
                break;
            };
            after_as = next;
        }
        if tokens[after_as].kind != TokenKind::LParen {
            break;
        }
        let Ok(body_end) = find_matching_rparen(tokens, after_as) else {
            break;
        };
        names.insert(name.to_ascii_lowercase());
        let Some(next) = next_sig(tokens, body_end + 1) else {
            break;
        };
        if tokens[next].kind != TokenKind::Comma {
            break;
        }
        let Some(next_cte) = next_sig(tokens, next + 1) else {
            break;
        };
        cur = next_cte;
    }

    names
}

fn is_shadowed_by_cte(tok: Token<'_>, ctes: &BTreeSet<String>) -> bool {
    if ctes.is_empty() {
        return false;
    }
    ident_text(tok).is_some_and(|name| ctes.contains(&name.to_ascii_lowercase()))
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

fn is_from_clause_end(word: &str) -> bool {
    FROM_CLAUSE_END_KEYWORDS
        .iter()
        .any(|kw| word.eq_ignore_ascii_case(kw))
}

fn is_expr_from_function(word: &str) -> bool {
    EXPR_FROM_FUNCTIONS
        .iter()
        .any(|kw| word.eq_ignore_ascii_case(kw))
}

fn is_word(tok: Option<Token<'_>>, kw: &str) -> bool {
    tok.is_some_and(|t| t.kind == TokenKind::Word && t.text.eq_ignore_ascii_case(kw))
}

fn push_sig<'a>(history: &mut [Option<Token<'a>>; 3], tok: Token<'a>) {
    history[2] = history[1];
    history[1] = history[0];
    history[0] = Some(tok);
}

fn trim_arg(s: &str) -> &str {
    s.trim_start().trim_end_matches([' ', '\t'])
}

fn translate_format_datetime(raw_literal: &str) -> Result<String, Status> {
    let unescaped = unescape_quoted(raw_literal, '\'');
    let mut out = String::with_capacity(unescaped.len() + 2);
    out.push('\'');
    let mut chars = unescaped.chars();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            out.push_str("''");
            continue;
        }
        if ch != '%' {
            out.push(ch);
            continue;
        }
        let Some(spec) = chars.next() else {
            return Err(Status::invalid_argument(
                "dangling '%' in formatDateTime format string",
            ));
        };
        match spec {
            '%' => out.push_str("%%"),
            'i' => out.push_str("%M"),
            'M' => out.push_str("%B"),
            'F' => out.push_str("%Y-%m-%d"),
            'T' => out.push_str("%H:%M:%S"),
            'R' => out.push_str("%H:%M"),
            'Y' | 'y' | 'm' | 'd' | 'H' | 'I' | 'S' | 'p' | 'j' | 'a' | 'b' | 'w' | 'U' => {
                out.push('%');
                out.push(spec);
            }
            other => {
                return Err(Status::invalid_argument(format!(
                    "unsupported formatDateTime specifier: %{other}"
                )));
            }
        }
    }
    out.push('\'');
    Ok(out)
}

fn rewrite_format_datetime_arg(tokens: &[Token<'_>]) -> Result<String, Status> {
    let mut sig_idx = None;
    for (idx, tok) in tokens.iter().enumerate() {
        if !matches!(tok.kind, TokenKind::Whitespace | TokenKind::Comment) {
            if sig_idx.is_some() {
                return Err(Status::invalid_argument(
                    "formatDateTime format must be a single string literal",
                ));
            }
            sig_idx = Some(idx);
        }
    }
    let Some(idx) = sig_idx else {
        return Err(Status::invalid_argument(
            "formatDateTime format must be a string literal",
        ));
    };
    if tokens[idx].kind != TokenKind::SingleQuoted {
        return Err(Status::invalid_argument(
            "formatDateTime format must be a string literal",
        ));
    }
    let mut out = String::new();
    for tok in &tokens[..idx] {
        out.push_str(tok.text);
    }
    out.push_str(&translate_format_datetime(tokens[idx].text)?);
    for tok in &tokens[idx + 1..] {
        out.push_str(tok.text);
    }
    Ok(out)
}

fn emit_token(out: &mut String, tok: Token<'_>) {
    if tok.kind == TokenKind::BacktickQuoted {
        out.push_str(&backtick_to_double_quoted(tok.text));
    } else {
        out.push_str(tok.text);
    }
}

fn rewrite_tokens(
    tokens: &[Token<'_>],
    dataset_name: &str,
    ctes: &BTreeSet<String>,
    depth: usize,
) -> Result<String, Status> {
    rewrite_tokens_inner(tokens, dataset_name, ctes, depth, false, false)
}

fn starts_subquery(tokens: &[Token<'_>]) -> bool {
    let Some(first) = next_sig(tokens, 0) else {
        return false;
    };
    tokens[first].kind == TokenKind::Word
        && (tokens[first].text.eq_ignore_ascii_case("SELECT")
            || tokens[first].text.eq_ignore_ascii_case("WITH")
            || tokens[first].text.eq_ignore_ascii_case("VALUES")
            || tokens[first].text.eq_ignore_ascii_case("FROM")
            || tokens[first].text.eq_ignore_ascii_case("TABLE"))
}

fn rewrite_tokens_inner(
    tokens: &[Token<'_>],
    dataset_name: &str,
    ctes: &BTreeSet<String>,
    depth: usize,
    initial_expect_table: bool,
    allow_expr_from: bool,
) -> Result<String, Status> {
    if depth > AE_MAX_SQL_DEPTH {
        return Err(Status::invalid_argument(format!(
            "AE SQL query nesting exceeds max depth {AE_MAX_SQL_DEPTH}"
        )));
    }

    let mut out = String::new();
    let mut i = 0;
    let mut sig_history = [None::<Token<'_>>; 3];
    let mut in_from_clause = initial_expect_table;
    let mut expect_table = initial_expect_table;
    let mut after_table_operand = false;
    let mut allow_expr_from_remaining = allow_expr_from;

    while i < tokens.len() {
        let tok = tokens[i];
        if matches!(tok.kind, TokenKind::Whitespace | TokenKind::Comment) {
            out.push_str(tok.text);
            i += 1;
            continue;
        }

        let prev_sig = sig_history[0];
        let prev_is_dot = prev_sig.is_some_and(|t| t.kind == TokenKind::Dot);
        let prev2_is_dot = sig_history[1].is_some_and(|t| t.kind == TokenKind::Dot);
        let prev_is_as = is_word(prev_sig, "AS");
        let is_distinct_from = is_word(sig_history[0], "DISTINCT")
            && (is_word(sig_history[1], "IS")
                || (is_word(sig_history[1], "NOT") && is_word(sig_history[2], "IS")));

        if expect_table {
            match tok.kind {
                TokenKind::SingleQuoted => {
                    return Err(Status::invalid_argument(
                        "string literals are not allowed in FROM or JOIN clauses",
                    ));
                }
                TokenKind::LParen => {
                    let rparen = find_matching_rparen(tokens, i)?;
                    let inner = &tokens[i + 1..rparen];
                    let mut child_ctes = ctes.clone();
                    child_ctes.extend(collect_cte_names(inner));
                    let nested_expect_table = !starts_subquery(inner);
                    out.push('(');
                    out.push_str(&rewrite_tokens_inner(
                        inner,
                        dataset_name,
                        &child_ctes,
                        depth + 1,
                        nested_expect_table,
                        false,
                    )?);
                    out.push(')');
                    push_sig(&mut sig_history, tokens[rparen]);
                    expect_table = false;
                    after_table_operand = true;
                    i = rparen + 1;
                    continue;
                }
                TokenKind::Word
                    if tok.text.eq_ignore_ascii_case("LATERAL")
                        || tok.text.eq_ignore_ascii_case("ONLY") =>
                {
                    out.push_str(tok.text);
                    push_sig(&mut sig_history, tok);
                    after_table_operand = false;
                    i += 1;
                    continue;
                }
                TokenKind::Dot if prev_sig.is_some() => {
                    out.push('.');
                    push_sig(&mut sig_history, tok);
                    after_table_operand = false;
                    i += 1;
                    continue;
                }
                TokenKind::Word => {
                    if next_sig(tokens, i + 1).is_some_and(|n| tokens[n].kind == TokenKind::LParen)
                    {
                        return Err(Status::invalid_argument(
                            "table functions are not allowed in FROM or JOIN clauses",
                        ));
                    }
                    let followed_by_dot =
                        next_sig(tokens, i + 1).is_some_and(|n| tokens[n].kind == TokenKind::Dot);
                    if !prev_is_dot
                        && !followed_by_dot
                        && !is_shadowed_by_cte(tok, ctes)
                        && matches_dataset_ident(tok, dataset_name)
                    {
                        out.push_str("events");
                    } else {
                        emit_token(&mut out, tok);
                    }
                    push_sig(&mut sig_history, tok);
                    expect_table = followed_by_dot;
                    after_table_operand = !followed_by_dot;
                    i += 1;
                    continue;
                }
                TokenKind::DoubleQuoted | TokenKind::BacktickQuoted => {
                    if next_sig(tokens, i + 1).is_some_and(|n| tokens[n].kind == TokenKind::LParen)
                    {
                        return Err(Status::invalid_argument(
                            "table functions are not allowed in FROM or JOIN clauses",
                        ));
                    }
                    let followed_by_dot =
                        next_sig(tokens, i + 1).is_some_and(|n| tokens[n].kind == TokenKind::Dot);
                    let unescaped = if tok.kind == TokenKind::DoubleQuoted {
                        unescape_quoted(tok.text, '"')
                    } else {
                        unescape_quoted(tok.text, '`')
                    };
                    if prev_is_dot || followed_by_dot {
                        return Err(Status::invalid_argument(
                            "quoted table names are not allowed in FROM or JOIN clauses",
                        ));
                    }
                    if !is_shadowed_by_cte(tok, ctes) && matches_dataset_ident(tok, dataset_name) {
                        out.push_str("events");
                    } else if is_shadowed_by_cte(tok, ctes)
                        || unescaped.eq_ignore_ascii_case("events")
                    {
                        emit_token(&mut out, tok);
                    } else {
                        return Err(Status::invalid_argument(
                            "quoted table name is not allowed in FROM or JOIN clauses",
                        ));
                    }
                    push_sig(&mut sig_history, tok);
                    expect_table = false;
                    after_table_operand = true;
                    i += 1;
                    continue;
                }
                _ => {
                    expect_table = false;
                    after_table_operand = false;
                }
            }
        }

        if tok.kind == TokenKind::Comma && in_from_clause {
            out.push(',');
            expect_table = true;
            after_table_operand = false;
            push_sig(&mut sig_history, tok);
            i += 1;
            continue;
        }

        if tok.kind == TokenKind::LParen {
            let expr_from_fn = prev_sig.is_some_and(|t| {
                t.kind == TokenKind::Word && !prev2_is_dot && is_expr_from_function(t.text)
            });
            let rparen = find_matching_rparen(tokens, i)?;
            let inner = &tokens[i + 1..rparen];
            let mut child_ctes = ctes.clone();
            child_ctes.extend(collect_cte_names(inner));
            let child_allow_expr_from = expr_from_fn && !starts_subquery(inner);
            out.push('(');
            out.push_str(&rewrite_tokens_inner(
                inner,
                dataset_name,
                &child_ctes,
                depth + 1,
                false,
                child_allow_expr_from,
            )?);
            out.push(')');
            push_sig(&mut sig_history, tokens[rparen]);
            after_table_operand = false;
            i = rparen + 1;
            continue;
        }

        let was_after_table_operand = after_table_operand;
        after_table_operand = false;

        if tok.kind == TokenKind::Word {
            if !prev_is_dot && !prev_is_as && tok.text.eq_ignore_ascii_case("FROM") {
                out.push_str(tok.text);
                if !is_distinct_from {
                    if allow_expr_from_remaining {
                        allow_expr_from_remaining = false;
                    } else {
                        in_from_clause = true;
                        expect_table = true;
                    }
                }
                push_sig(&mut sig_history, tok);
                i += 1;
                continue;
            }
            if !prev_is_dot && !prev_is_as && tok.text.eq_ignore_ascii_case("JOIN") {
                out.push_str(tok.text);
                in_from_clause = true;
                expect_table = true;
                push_sig(&mut sig_history, tok);
                i += 1;
                continue;
            }
            if !prev_is_dot && !prev_is_as && tok.text.eq_ignore_ascii_case("TABLE") {
                out.push_str(tok.text);
                expect_table = true;
                push_sig(&mut sig_history, tok);
                i += 1;
                continue;
            }
            let bare_alias = was_after_table_operand
                && next_sig(tokens, i + 1).is_some_and(|n| {
                    matches!(tokens[n].kind, TokenKind::Comma | TokenKind::LParen)
                        || (tokens[n].kind == TokenKind::Word
                            && (tokens[n].text.eq_ignore_ascii_case("JOIN")
                                || tokens[n].text.eq_ignore_ascii_case("ON")
                                || tokens[n].text.eq_ignore_ascii_case("USING")
                                || tokens[n].text.eq_ignore_ascii_case("TABLESAMPLE")
                                || tokens[n].text.eq_ignore_ascii_case("SAMPLE")
                                || tokens[n].text.eq_ignore_ascii_case("PIVOT")
                                || tokens[n].text.eq_ignore_ascii_case("UNPIVOT")
                                || is_from_clause_end(tokens[n].text)))
                });
            if !prev_is_dot
                && in_from_clause
                && !prev_is_as
                && !bare_alias
                && is_from_clause_end(tok.text)
            {
                in_from_clause = false;
            }

            if !prev_is_dot
                && let Some(paren_idx) = next_sig(tokens, i + 1)
                && tokens[paren_idx].kind == TokenKind::LParen
            {
                if tok.text.eq_ignore_ascii_case("toStartOfInterval") {
                    let (args, next_i) = parse_paren_args(tokens, paren_idx)?;
                    if args.len() != 2 {
                        return Err(Status::invalid_argument(
                            "toStartOfInterval expects 2 arguments",
                        ));
                    }
                    let expr = rewrite_tokens(args[0], dataset_name, ctes, depth + 1)?;
                    let interval = rewrite_tokens(args[1], dataset_name, ctes, depth + 1)?;
                    out.push_str("time_bucket(");
                    out.push_str(trim_arg(&interval));
                    out.push_str(", ");
                    out.push_str(trim_arg(&expr));
                    out.push(')');
                    push_sig(&mut sig_history, tokens[next_i - 1]);
                    i = next_i;
                    continue;
                }
                if tok.text.eq_ignore_ascii_case("intDiv") {
                    let (args, next_i) = parse_paren_args(tokens, paren_idx)?;
                    if args.len() != 2 {
                        return Err(Status::invalid_argument("intDiv expects 2 arguments"));
                    }
                    let a = rewrite_tokens(args[0], dataset_name, ctes, depth + 1)?;
                    let b = rewrite_tokens(args[1], dataset_name, ctes, depth + 1)?;
                    out.push_str("CAST(TRUNC((");
                    out.push_str(trim_arg(&a));
                    out.push_str(") / (");
                    out.push_str(trim_arg(&b));
                    out.push_str(")) AS BIGINT)");
                    push_sig(&mut sig_history, tokens[next_i - 1]);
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
                    let ts = rewrite_tokens(args[0], dataset_name, ctes, depth + 1)?;
                    let fmt = rewrite_format_datetime_arg(args[1])?;
                    out.push_str("strftime(");
                    out.push_str(trim_arg(&ts));
                    out.push_str(", ");
                    out.push_str(trim_arg(&fmt));
                    out.push(')');
                    push_sig(&mut sig_history, tokens[next_i - 1]);
                    i = next_i;
                    continue;
                }
                if tok.text.eq_ignore_ascii_case("NOW") {
                    let (args, next_i) = parse_paren_args(tokens, paren_idx)?;
                    if !args.is_empty() {
                        return Err(Status::invalid_argument("NOW expects 0 arguments"));
                    }
                    out.push_str("now()");
                    push_sig(&mut sig_history, tokens[next_i - 1]);
                    i = next_i;
                    continue;
                }
            }

            if !prev_is_dot
                && !prev_is_as
                && let Some(rewritten) = rewrite_ae_column(tok.text)
            {
                out.push_str(&rewritten);
                push_sig(&mut sig_history, tok);
                i += 1;
                continue;
            }
        }

        emit_token(&mut out, tok);
        push_sig(&mut sig_history, tok);
        i += 1;
    }

    Ok(out)
}

/// Parses an OTLP/JSON `ExportLogsServiceRequest` payload into a [`RowBatch::Logs`].
pub fn parse_otlp_logs(body: &[u8], committed_at_ms: i64) -> Result<RowBatch, Status> {
    let root = parse_otlp_root(body)?;
    let mut rows = Vec::new();
    let mut total_output_bytes = 0usize;

    if let Some(resource_logs) = root.get("resourceLogs").and_then(Value::as_array) {
        for rl in resource_logs {
            let rl_obj = expect_object(rl, "resourceLogs entry")?;
            let res_attrs =
                extract_attributes(rl_obj.get("resource").and_then(|r| r.get("attributes")));
            let service_name = extract_service_name(&res_attrs);
            if let Some(scope_logs) = rl_obj.get("scopeLogs").and_then(Value::as_array) {
                for sl in scope_logs {
                    let sl_obj = expect_object(sl, "scopeLogs entry")?;
                    let Some(log_records) = sl_obj
                        .get("logRecords")
                        .and_then(Value::as_array)
                        .filter(|recs| !recs.is_empty())
                    else {
                        continue;
                    };
                    let scope_attrs =
                        extract_attributes(sl_obj.get("scope").and_then(|s| s.get("attributes")));
                    let base_attrs = BaseAttributes::new(&res_attrs, &scope_attrs)?;
                    for lr in log_records {
                        let lr_obj = expect_object(lr, "logRecords entry")?;
                        check_row_limit(rows.len())?;
                        let time_unix_nano = parse_ts_ns(lr_obj.get("timeUnixNano"))?;
                        let timestamp_ns = if time_unix_nano != 0 {
                            time_unix_nano
                        } else {
                            let observed = parse_ts_ns(lr_obj.get("observedTimeUnixNano"))?;
                            if observed != 0 {
                                observed
                            } else {
                                committed_at_ms.saturating_mul(1_000_000)
                            }
                        };
                        let severity_number =
                            parse_i32_field(lr_obj.get("severityNumber"), "severityNumber")?;
                        let severity_text = lr_obj
                            .get("severityText")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        let trace_id = non_empty_str(lr_obj.get("traceId"));
                        let span_id = non_empty_str(lr_obj.get("spanId"));
                        let body = extract_body_string(lr_obj.get("body"));
                        let row_fixed_bytes = service_name
                            .len()
                            .saturating_add(severity_text.len())
                            .saturating_add(trace_id.as_deref().map_or(0, str::len))
                            .saturating_add(span_id.as_deref().map_or(0, str::len))
                            .saturating_add(body.len());
                        add_output_budget(&mut total_output_bytes, row_fixed_bytes)?;
                        let item_attrs = extract_attributes(lr_obj.get("attributes"));
                        let attributes_json =
                            base_attrs.merge_with_budget(&item_attrs, &mut total_output_bytes)?;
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
    let mut total_output_bytes = 0usize;

    if let Some(resource_spans) = root.get("resourceSpans").and_then(Value::as_array) {
        for rs in resource_spans {
            let rs_obj = expect_object(rs, "resourceSpans entry")?;
            let res_attrs =
                extract_attributes(rs_obj.get("resource").and_then(|r| r.get("attributes")));
            let service_name = extract_service_name(&res_attrs);
            if let Some(scope_spans) = rs_obj.get("scopeSpans").and_then(Value::as_array) {
                for ss in scope_spans {
                    let ss_obj = expect_object(ss, "scopeSpans entry")?;
                    let Some(spans) = ss_obj
                        .get("spans")
                        .and_then(Value::as_array)
                        .filter(|items| !items.is_empty())
                    else {
                        continue;
                    };
                    let scope_attrs =
                        extract_attributes(ss_obj.get("scope").and_then(|s| s.get("attributes")));
                    let base_attrs = BaseAttributes::new(&res_attrs, &scope_attrs)?;
                    for sp in spans {
                        let sp_obj = expect_object(sp, "spans entry")?;
                        check_row_limit(rows.len())?;
                        let timestamp_ns = parse_ts_ns(sp_obj.get("startTimeUnixNano"))?;
                        let end_val = sp_obj.get("endTimeUnixNano");
                        let end_timestamp_ns = parse_ts_ns(end_val)?;
                        if end_val.is_some_and(|v| !v.is_null()) && end_timestamp_ns < timestamp_ns
                        {
                            return Err(Status::invalid_argument(
                                "OTLP span endTimeUnixNano precedes startTimeUnixNano",
                            ));
                        }
                        let duration_ns = end_timestamp_ns.saturating_sub(timestamp_ns).max(0);
                        let trace_id = sp_obj
                            .get("traceId")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        let span_id = sp_obj
                            .get("spanId")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        let parent_span_id = non_empty_str(sp_obj.get("parentSpanId"));
                        let name = sp_obj
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        let kind = parse_span_kind(sp_obj.get("kind"))?;
                        let status = sp_obj.get("status");
                        let status_code = parse_status_code(status.and_then(|s| s.get("code")))?;
                        let status_message = non_empty_str(status.and_then(|s| s.get("message")));
                        let row_fixed_bytes = service_name
                            .len()
                            .saturating_add(trace_id.len())
                            .saturating_add(span_id.len())
                            .saturating_add(parent_span_id.as_deref().map_or(0, str::len))
                            .saturating_add(name.len())
                            .saturating_add(status_message.as_deref().map_or(0, str::len));
                        add_output_budget(&mut total_output_bytes, row_fixed_bytes)?;
                        let item_attrs = extract_attributes(sp_obj.get("attributes"));
                        let attributes_json =
                            base_attrs.merge_with_budget(&item_attrs, &mut total_output_bytes)?;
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
    let mut total_output_bytes = 0usize;

    if let Some(resource_metrics) = root.get("resourceMetrics").and_then(Value::as_array) {
        for rm in resource_metrics {
            let rm_obj = expect_object(rm, "resourceMetrics entry")?;
            let res_attrs =
                extract_attributes(rm_obj.get("resource").and_then(|r| r.get("attributes")));
            let service_name = extract_service_name(&res_attrs);
            if let Some(scope_metrics) = rm_obj.get("scopeMetrics").and_then(Value::as_array) {
                for sm in scope_metrics {
                    let sm_obj = expect_object(sm, "scopeMetrics entry")?;
                    let Some(metrics) = sm_obj
                        .get("metrics")
                        .and_then(Value::as_array)
                        .filter(|items| !items.is_empty())
                    else {
                        continue;
                    };
                    let scope_attrs =
                        extract_attributes(sm_obj.get("scope").and_then(|s| s.get("attributes")));
                    let base_attrs = BaseAttributes::new(&res_attrs, &scope_attrs)?;
                    for m in metrics {
                        let m_obj = expect_object(m, "metrics entry")?;
                        let metric_name = m_obj
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        let unit = non_empty_str(m_obj.get("unit"));
                        for (field, metric_type) in [("gauge", 1i32), ("sum", 2i32)] {
                            let Some(dps) = m_obj
                                .get(field)
                                .and_then(|s| s.get("dataPoints"))
                                .and_then(Value::as_array)
                            else {
                                continue;
                            };
                            for dp in dps {
                                let dp_obj = expect_object(dp, "dataPoints entry")?;
                                check_row_limit(rows.len())?;
                                let timestamp_ns = parse_ts_ns(
                                    dp_obj
                                        .get("timeUnixNano")
                                        .or_else(|| dp_obj.get("startTimeUnixNano")),
                                )?;
                                let (value_f64, value_i64) = parse_dp_value(dp)?;
                                let item_attrs = extract_attributes(dp_obj.get("attributes"));
                                let row_fixed_bytes = service_name
                                    .len()
                                    .saturating_add(metric_name.len())
                                    .saturating_add(unit.as_deref().map_or(0, str::len));
                                add_output_budget(&mut total_output_bytes, row_fixed_bytes)?;
                                let attributes_json = base_attrs
                                    .merge_with_budget(&item_attrs, &mut total_output_bytes)?;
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

fn expect_object<'a>(value: &'a Value, label: &str) -> Result<&'a Map<String, Value>, Status> {
    value
        .as_object()
        .ok_or_else(|| Status::invalid_argument(format!("OTLP {label} must be a JSON object")))
}

fn check_row_limit(current_len: usize) -> Result<(), Status> {
    if current_len >= OTLP_MAX_ROWS {
        return Err(Status::invalid_argument(format!(
            "OTLP batch exceeds {OTLP_MAX_ROWS} rows"
        )));
    }
    Ok(())
}

fn add_output_budget(total: &mut usize, bytes: usize) -> Result<(), Status> {
    let next = total
        .checked_add(bytes)
        .ok_or_else(|| Status::resource_exhausted("OTLP output size overflow"))?;
    if next > OTLP_MAX_OUTPUT_BYTES {
        return Err(Status::resource_exhausted(format!(
            "OTLP batch exceeds {OTLP_MAX_OUTPUT_BYTES} byte expanded output limit"
        )));
    }
    *total = next;
    Ok(())
}

struct BaseAttributes {
    merged: Map<String, Value>,
    encoded: Option<String>,
}

impl BaseAttributes {
    fn new(
        res_attrs: &Map<String, Value>,
        scope_attrs: &Map<String, Value>,
    ) -> Result<Self, Status> {
        let mut merged = Map::new();
        for (k, v) in res_attrs {
            merged.insert(k.clone(), v.clone());
        }
        for (k, v) in scope_attrs {
            merged.insert(k.clone(), v.clone());
        }
        let encoded = if merged.is_empty() {
            None
        } else {
            let json = serde_json::to_string(&merged).map_err(|e| {
                Status::internal(format!("failed to encode OTLP attributes JSON: {e}"))
            })?;
            if json.len() > OTLP_MAX_ATTR_BYTES_PER_ROW {
                return Err(Status::resource_exhausted(format!(
                    "OTLP resource/scope attributes exceed {OTLP_MAX_ATTR_BYTES_PER_ROW} bytes per row"
                )));
            }
            Some(json)
        };
        Ok(Self { merged, encoded })
    }

    fn merge_with_budget(
        &self,
        item_attrs: &Map<String, Value>,
        total_output_bytes: &mut usize,
    ) -> Result<Option<String>, Status> {
        if item_attrs.is_empty() {
            if let Some(encoded) = &self.encoded {
                add_output_budget(total_output_bytes, encoded.len())?;
                return Ok(Some(encoded.clone()));
            }
            return Ok(None);
        }

        if *total_output_bytes >= OTLP_MAX_OUTPUT_BYTES {
            return Err(Status::resource_exhausted(format!(
                "OTLP batch exceeds {OTLP_MAX_OUTPUT_BYTES} byte expanded output limit"
            )));
        }

        let mut merged = self.merged.clone();
        for (k, v) in item_attrs {
            merged.insert(k.clone(), v.clone());
        }
        let encoded = serde_json::to_string(&merged)
            .map_err(|e| Status::internal(format!("failed to encode OTLP attributes JSON: {e}")))?;
        if encoded.len() > OTLP_MAX_ATTR_BYTES_PER_ROW {
            return Err(Status::resource_exhausted(format!(
                "OTLP row attributes exceed {OTLP_MAX_ATTR_BYTES_PER_ROW} bytes"
            )));
        }
        add_output_budget(total_output_bytes, encoded.len())?;
        Ok(Some(encoded))
    }
}

fn parse_ts_ns(value: Option<&Value>) -> Result<i64, Status> {
    let ts = match value {
        None | Some(Value::Null) => return Ok(0),
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok()))
            .ok_or_else(|| Status::invalid_argument("invalid OTLP nanosecond timestamp"))?,
        Some(Value::String(s)) if s.is_empty() => return Ok(0),
        Some(Value::String(s)) => s
            .parse::<i64>()
            .or_else(|_| {
                s.parse::<u64>()
                    .map_err(|_| ())
                    .and_then(|u| i64::try_from(u).map_err(|_| ()))
            })
            .map_err(|_| Status::invalid_argument("invalid OTLP nanosecond timestamp string"))?,
        Some(_) => {
            return Err(Status::invalid_argument(
                "OTLP nanosecond timestamp must be a string or integer",
            ));
        }
    };
    if ts < 0 {
        return Err(Status::invalid_argument(
            "OTLP nanosecond timestamp must be non-negative",
        ));
    }
    Ok(ts)
}

fn parse_i32_field(value: Option<&Value>, field: &str) -> Result<i32, Status> {
    match value {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(n)) => {
            let v = n
                .as_i64()
                .ok_or_else(|| Status::invalid_argument(format!("invalid OTLP {field} integer")))?;
            i32::try_from(v)
                .map_err(|_| Status::invalid_argument(format!("OTLP {field} out of i32 range")))
        }
        Some(_) => Err(Status::invalid_argument(format!(
            "OTLP {field} must be an integer"
        ))),
    }
}

fn parse_dp_value(dp: &Value) -> Result<(Option<f64>, Option<i64>), Status> {
    if dp
        .get("flags")
        .and_then(Value::as_u64)
        .is_some_and(|f| (f & 1) == 1)
    {
        return Ok((None, None));
    }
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

fn parse_span_kind(value: Option<&Value>) -> Result<i32, Status> {
    match value {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(n)) => {
            let v = n
                .as_i64()
                .ok_or_else(|| Status::invalid_argument("invalid OTLP span kind integer"))?;
            i32::try_from(v)
                .map_err(|_| Status::invalid_argument("OTLP span kind out of i32 range"))
        }
        Some(Value::String(s)) => Ok(match s.as_str() {
            "SPAN_KIND_INTERNAL" => 1,
            "SPAN_KIND_SERVER" => 2,
            "SPAN_KIND_CLIENT" => 3,
            "SPAN_KIND_PRODUCER" => 4,
            "SPAN_KIND_CONSUMER" => 5,
            _ => 0,
        }),
        Some(_) => Err(Status::invalid_argument(
            "OTLP span kind must be an integer or enum string",
        )),
    }
}

fn parse_status_code(value: Option<&Value>) -> Result<i32, Status> {
    match value {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(n)) => {
            let v = n
                .as_i64()
                .ok_or_else(|| Status::invalid_argument("invalid OTLP status code integer"))?;
            i32::try_from(v)
                .map_err(|_| Status::invalid_argument("OTLP status code out of i32 range"))
        }
        Some(Value::String(s)) => Ok(match s.as_str() {
            "STATUS_CODE_OK" => 1,
            "STATUS_CODE_ERROR" => 2,
            _ => 0,
        }),
        Some(_) => Err(Status::invalid_argument(
            "OTLP status code must be an integer or enum string",
        )),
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
