//! The `analytics_catalog` built-in SQLite actor (#232 / A-03, `docs/spec/analytics.md`):
//! tracks per-source WAL watermarks, active/replaced Parquet manifest files, compaction
//! commits, retention expiry with grace period, GC confirmation, and query file pruning.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::analytics::pb::catalog_request::Op as ReqOp;
use bedrock_lib::analytics::pb::catalog_response::Op as RespOp;
use bedrock_lib::analytics::pb::register_file_response::Status as RegStatus;
use bedrock_lib::analytics::pb::{
    CatalogRequest, CatalogResponse, CommitCompactionRequest, CommitCompactionResponse,
    CompactFileInput, CompactionPlan, ConfirmGcRequest, ConfirmGcResponse, GcFile,
    GetWatermarkRequest, GetWatermarkResponse, ManifestFile, ManifestFileInput,
    PlanMaintenanceRequest, PlanMaintenanceResponse, PlanQueryRequest, PlanQueryResponse,
    RegisterFileRequest, RegisterFileResponse,
};
use bedrock_lib::analytics::{FileStats, TableKind, hour_partition};
use bedrock_lib::client::Client;
use prost::Message;
use rusqlite::{OptionalExtension, Transaction, params};

use crate::actors::storage::Storage;
use crate::runtime::{self, Error, Instance};

const STATE_ACTIVE: u32 = 0;
const STATE_REPLACED: u32 = 1;
const MAX_TIER: u32 = 2;
const MIN_COMPACTION_FILES: usize = 4;
const MAX_COMPACTION_INPUTS: usize = 64;
const MAX_COMPACTION_BYTES: u64 = 256 * 1024 * 1024;
const MAX_BATCH_FILES: usize = 4096;
const MAX_EXPIRY_PER_TICK: usize = 1000;
const MAX_STATS_JSON_BYTES: usize = 64 * 1024;
const MS_PER_DAY: i64 = 86_400_000;
const NS_PER_MS: i64 = 1_000_000;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS watermarks (
    source_id TEXT PRIMARY KEY,
    watermark INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS files (
    file_id TEXT PRIMARY KEY,
    table_kind INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    start_seq INTEGER NOT NULL,
    end_seq INTEGER NOT NULL,
    dt TEXT NOT NULL,
    hr INTEGER NOT NULL,
    s3_path TEXT NOT NULL,
    tier INTEGER NOT NULL,
    state INTEGER NOT NULL,
    key_version INTEGER NOT NULL,
    row_count INTEGER NOT NULL,
    byte_size INTEGER NOT NULL,
    min_ts_ns INTEGER NOT NULL,
    max_ts_ns INTEGER NOT NULL,
    stats_json TEXT NOT NULL,
    committed_at_min_ms INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    replaced_at_ms INTEGER,
    gc_after_ms INTEGER
);
CREATE INDEX IF NOT EXISTS files_query_idx ON files (table_kind, state, min_ts_ns, max_ts_ns);
CREATE INDEX IF NOT EXISTS files_gc_idx ON files (state, gc_after_ms);
CREATE INDEX IF NOT EXISTS files_compact_idx ON files (table_kind, state, tier, dt, hr);
";

const SELECT_FILE_COLS: &str = "
    file_id, table_kind, source_id, start_seq, end_seq, dt, hr, s3_path,
    tier, state, key_version, row_count, byte_size, min_ts_ns, max_ts_ns,
    stats_json, committed_at_min_ms, created_at_ms, replaced_at_ms, gc_after_ms
";

/// Built-in handler for `Kind::AnalyticsCatalog`, registered on [`runtime::RustExecutor`].
pub fn analytics_catalog_handler(client: Arc<Client>) -> runtime::Handler {
    let _ = client;
    Arc::new(move |_actor, storage| Box::new(Catalog { storage }))
}

struct Catalog {
    storage: Storage,
}

impl Catalog {
    async fn run<R>(
        &self,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
    ) -> Result<R, Error> {
        self.storage
            .sql(|tx| {
                tx.execute_batch(SCHEMA)?;
                f(tx)
            })
            .await?
            .map_err(|e| Error::Handler(format!("SQL: {e}")))
    }
}

enum PreparedOp {
    RegisterFile(RegisterFileRequest),
    GetWatermark(GetWatermarkRequest),
    PlanQuery(PlanQueryRequest),
    PlanMaintenance(PlanMaintenanceRequest, MaintenanceParams),
    CommitCompaction(CommitCompactionRequest, i64),
    ConfirmGc(Vec<String>),
}

impl PreparedOp {
    fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<RespOp> {
        Ok(match self {
            Self::RegisterFile(r) => RespOp::RegisterFile(register_file(tx, r)?),
            Self::GetWatermark(r) => RespOp::GetWatermark(get_watermark_response(tx, r)?),
            Self::PlanQuery(r) => RespOp::PlanQuery(plan_query(tx, r)?),
            Self::PlanMaintenance(r, p) => RespOp::PlanMaintenance(plan_maintenance(tx, r, p)?),
            Self::CommitCompaction(r, gc_after_ms) => {
                RespOp::CommitCompaction(commit_compaction(tx, r, *gc_after_ms)?)
            }
            Self::ConfirmGc(ids) => RespOp::ConfirmGc(confirm_gc(tx, ids)?),
        })
    }
}

fn prepare_request(request: &[u8]) -> Result<PreparedOp, Error> {
    let req = CatalogRequest::decode(request)
        .map_err(|e| Error::Handler(format!("not an analytics catalog request: {e}")))?;
    match req.op {
        Some(ReqOp::RegisterFile(r)) => {
            validate_register_request(&r).map_err(Error::Handler)?;
            Ok(PreparedOp::RegisterFile(r))
        }
        Some(ReqOp::GetWatermark(r)) => {
            validate_id("source_id", &r.source_id).map_err(Error::Handler)?;
            Ok(PreparedOp::GetWatermark(r))
        }
        Some(ReqOp::PlanQuery(r)) => {
            validate_plan_query_request(&r).map_err(Error::Handler)?;
            Ok(PreparedOp::PlanQuery(r))
        }
        Some(ReqOp::PlanMaintenance(r)) => {
            let params = validate_maintenance_request(&r).map_err(Error::Handler)?;
            Ok(PreparedOp::PlanMaintenance(r, params))
        }
        Some(ReqOp::CommitCompaction(r)) => {
            let gc_after_ms = validate_commit_compaction_request(&r).map_err(Error::Handler)?;
            Ok(PreparedOp::CommitCompaction(r, gc_after_ms))
        }
        Some(ReqOp::ConfirmGc(r)) => {
            let ids = validate_confirm_gc_request(&r).map_err(Error::Handler)?;
            Ok(PreparedOp::ConfirmGc(ids))
        }
        Some(ReqOp::PurgeDataset(_)) => Err(Error::Unsupported(
            "purge is handled by Compute admission".into(),
        )),
        None => Err(Error::Handler("empty analytics catalog request".into())),
    }
}

#[async_trait]
impl Instance for Catalog {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        let op = prepare_request(&request)?;
        let resp = self.run(|tx| op.apply(tx)).await?;
        Ok(CatalogResponse { op: Some(resp) }.encode_to_vec())
    }

    async fn alarm(&mut self, _at_ms: u64) -> Result<(), Error> {
        Ok(())
    }
}

fn check_i64(value: u64, label: &str) -> Result<(), String> {
    i64::try_from(value)
        .map(drop)
        .map_err(|_| format!("{label} exceeds SQLite signed 64-bit integer range"))
}

fn validate_id(label: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.contains('\0') || value.chars().any(char::is_control) {
        return Err(format!("invalid {label}"));
    }
    Ok(())
}

fn validate_s3_path(path: &str) -> Result<(), String> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path.chars().any(char::is_control)
        || !path.ends_with(".parquet")
    {
        return Err(format!("invalid s3_path {path:?}"));
    }
    let mut segments = path.split('/').peekable();
    while let Some(seg) = segments.next() {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(format!("invalid s3_path segment {seg:?}"));
        }
        if segments.peek().is_none() && seg == ".parquet" {
            return Err(format!("invalid s3_path filename {seg:?}"));
        }
    }
    Ok(())
}

fn is_leap_year(year: u32) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

fn days_in_month(year: u32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn validate_dt(dt: &str) -> Result<(), String> {
    let bytes = dt.as_bytes();
    let valid = bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[0..4].iter().all(u8::is_ascii_digit)
        && bytes[5..7].iter().all(u8::is_ascii_digit)
        && bytes[8..10].iter().all(u8::is_ascii_digit)
        && {
            let year = dt[0..4].parse::<u32>().unwrap_or(0);
            let month = dt[5..7].parse::<u32>().unwrap_or(0);
            let day = dt[8..10].parse::<u32>().unwrap_or(0);
            year >= 1
                && (1..=12).contains(&month)
                && (1..=days_in_month(year, month)).contains(&day)
        };
    if !valid {
        return Err(format!(
            "invalid partition date {dt:?}, expected valid YYYY-MM-DD"
        ));
    }
    Ok(())
}

fn validate_stat_range(label: &str, min: Option<&str>, max: Option<&str>) -> Result<(), String> {
    if let (Some(min), Some(max)) = (min, max)
        && min > max
    {
        return Err(format!("inverted {label} stat range: {min:?} > {max:?}"));
    }
    Ok(())
}

fn validate_file_input(file: &ManifestFileInput) -> Result<TableKind, String> {
    validate_id("file_id", &file.file_id)?;
    let table = TableKind::from_proto(file.table).map_err(|e| e.message().to_owned())?;
    validate_dt(&file.dt)?;
    if file.hr > 23 {
        return Err(format!("hr {} out of range 0..=23", file.hr));
    }
    if file.tier > MAX_TIER {
        return Err(format!("tier {} out of range 0..={MAX_TIER}", file.tier));
    }
    validate_s3_path(&file.s3_path)?;
    check_i64(file.row_count, "row_count")?;
    check_i64(file.byte_size, "byte_size")?;
    if file.max_ts_ns < file.min_ts_ns {
        return Err("max_ts_ns must be >= min_ts_ns".into());
    }
    if file.stats_json.len() > MAX_STATS_JSON_BYTES {
        return Err(format!(
            "stats_json exceeds maximum size of {MAX_STATS_JSON_BYTES} bytes"
        ));
    }
    let stats = FileStats::from_json(&file.stats_json).map_err(|e| e.message().to_owned())?;
    validate_stat_range(
        "service",
        stats.min_service.as_deref(),
        stats.max_service.as_deref(),
    )?;
    validate_stat_range(
        "index_key",
        stats.min_index_key.as_deref(),
        stats.max_index_key.as_deref(),
    )?;
    validate_stat_range(
        "trace_id",
        stats.min_trace_id.as_deref(),
        stats.max_trace_id.as_deref(),
    )?;
    Ok(table)
}

fn validate_register_request(req: &RegisterFileRequest) -> Result<(), String> {
    validate_id("source_id", &req.source_id)?;
    if req.start_seq == 0 {
        return Err("start_seq must be >= 1".into());
    }
    if req.end_seq < req.start_seq {
        return Err("end_seq must be >= start_seq".into());
    }
    check_i64(req.start_seq, "start_seq")?;
    check_i64(req.end_seq, "end_seq")?;
    if req.files.is_empty() {
        return Err("register batch must contain at least one file".into());
    }
    if req.files.len() > MAX_BATCH_FILES {
        return Err(format!(
            "register batch exceeds maximum of {MAX_BATCH_FILES} files"
        ));
    }
    let mut seen = BTreeSet::new();
    for file in &req.files {
        validate_file_input(file)?;
        if file.tier != 0 {
            return Err(format!(
                "register batch file {:?} must enter tier 0, got {}",
                file.file_id, file.tier
            ));
        }
        if !seen.insert(file.file_id.as_str()) {
            return Err(format!(
                "duplicate file_id {:?} in register batch",
                file.file_id
            ));
        }
    }
    Ok(())
}

fn validate_plan_query_request(req: &PlanQueryRequest) -> Result<(), String> {
    TableKind::from_proto(req.table)
        .map(drop)
        .map_err(|e| e.message().to_owned())?;
    if req.start_ts_ns != 0 && req.end_ts_ns != 0 && req.start_ts_ns > req.end_ts_ns {
        return Err("start_ts_ns must be <= end_ts_ns".into());
    }
    Ok(())
}

struct MaintenanceParams {
    gc_after_ms: i64,
    current_dt: String,
    current_hr: u32,
    retention_cutoff_ns: Option<i64>,
}

fn validate_maintenance_request(req: &PlanMaintenanceRequest) -> Result<MaintenanceParams, String> {
    if req.grace_ms <= 0 {
        return Err("grace_ms must be > 0".into());
    }
    let gc_after_ms = req
        .now_ms
        .checked_add(req.grace_ms)
        .ok_or_else(|| "now_ms + grace_ms overflow".to_owned())?;
    let now_ns = req
        .now_ms
        .checked_mul(NS_PER_MS)
        .ok_or_else(|| "now_ms overflow converting to nanoseconds".to_owned())?;
    let (current_dt, current_hr) = hour_partition(now_ns);
    let retention_cutoff_ns = if req.retention_days > 0 {
        let retention_ms = i64::from(req.retention_days)
            .checked_mul(MS_PER_DAY)
            .ok_or_else(|| "retention_days overflow".to_owned())?;
        let cutoff_ms = req
            .now_ms
            .checked_sub(retention_ms)
            .ok_or_else(|| "retention cutoff underflow".to_owned())?;
        let cutoff_ns = cutoff_ms
            .checked_mul(NS_PER_MS)
            .ok_or_else(|| "retention cutoff overflow converting to nanoseconds".to_owned())?;
        Some(cutoff_ns)
    } else {
        None
    };
    Ok(MaintenanceParams {
        gc_after_ms,
        current_dt,
        current_hr,
        retention_cutoff_ns,
    })
}

fn validate_commit_compaction_request(req: &CommitCompactionRequest) -> Result<i64, String> {
    if req.grace_ms <= 0 {
        return Err("grace_ms must be > 0".into());
    }
    let gc_after_ms = req
        .now_ms
        .checked_add(req.grace_ms)
        .ok_or_else(|| "now_ms + grace_ms overflow".to_owned())?;
    if req.input_file_ids.is_empty() {
        return Err("input_file_ids must not be empty".into());
    }
    if req.input_file_ids.len() > MAX_BATCH_FILES {
        return Err(format!(
            "input_file_ids exceeds maximum of {MAX_BATCH_FILES} files"
        ));
    }
    let mut input_ids = BTreeSet::new();
    for id in &req.input_file_ids {
        validate_id("input file_id", id)?;
        if !input_ids.insert(id.as_str()) {
            return Err(format!("duplicate input file_id {id:?}"));
        }
    }
    if req.output_files.is_empty() {
        return Err("output_files must not be empty".into());
    }
    if req.output_files.len() > MAX_BATCH_FILES {
        return Err(format!(
            "output_files exceeds maximum of {MAX_BATCH_FILES} files"
        ));
    }
    let mut output_ids = BTreeSet::new();
    for file in &req.output_files {
        validate_file_input(file)?;
        if !(1..=MAX_TIER).contains(&file.tier) {
            return Err(format!(
                "compaction output file {:?} tier must be in 1..={MAX_TIER}, got {}",
                file.file_id, file.tier
            ));
        }
        if !output_ids.insert(file.file_id.as_str()) {
            return Err(format!("duplicate output file_id {:?}", file.file_id));
        }
        if input_ids.contains(file.file_id.as_str()) {
            return Err(format!(
                "output file_id {:?} collides with input file_id",
                file.file_id
            ));
        }
    }
    Ok(gc_after_ms)
}

fn validate_confirm_gc_request(req: &ConfirmGcRequest) -> Result<Vec<String>, String> {
    if req.file_ids.len() > MAX_BATCH_FILES {
        return Err(format!(
            "confirm_gc file_ids exceeds maximum of {MAX_BATCH_FILES} files"
        ));
    }
    let mut unique = BTreeSet::new();
    for id in &req.file_ids {
        validate_id("gc file_id", id)?;
        unique.insert(id.clone());
    }
    Ok(unique.into_iter().collect())
}

fn sql_err(message: String) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(message)))
}

fn read_watermark(tx: &Transaction<'_>, source_id: &str) -> rusqlite::Result<u64> {
    Ok(tx
        .query_row(
            "SELECT watermark FROM watermarks WHERE source_id = ?1",
            [source_id],
            |row| row.get::<_, u64>(0),
        )
        .optional()?
        .unwrap_or(0))
}

fn get_watermark_response(
    tx: &Transaction<'_>,
    req: &GetWatermarkRequest,
) -> rusqlite::Result<GetWatermarkResponse> {
    let watermark = read_watermark(tx, &req.source_id)?;
    Ok(GetWatermarkResponse { watermark })
}

fn insert_file(
    tx: &Transaction<'_>,
    file: &ManifestFileInput,
    source_id: &str,
    start_seq: u64,
    end_seq: u64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO files (
            file_id, table_kind, source_id, start_seq, end_seq, dt, hr, s3_path,
            tier, state, key_version, row_count, byte_size, min_ts_ns, max_ts_ns,
            stats_json, committed_at_min_ms, created_at_ms, replaced_at_ms, gc_after_ms
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, NULL, NULL)",
        params![
            file.file_id,
            file.table,
            source_id,
            start_seq,
            end_seq,
            file.dt,
            file.hr,
            file.s3_path,
            file.tier,
            STATE_ACTIVE,
            file.key_version,
            file.row_count,
            file.byte_size,
            file.min_ts_ns,
            file.max_ts_ns,
            file.stats_json,
            file.committed_at_min_ms,
            file.created_at_ms,
        ],
    )?;
    Ok(())
}

/// Rules 6, 7, 8, 9: atomic multi-file registration with per-source watermark CAS.
fn register_file(
    tx: &Transaction<'_>,
    req: &RegisterFileRequest,
) -> rusqlite::Result<RegisterFileResponse> {
    let wm = read_watermark(tx, &req.source_id)?;
    if req.end_seq <= wm {
        return Ok(RegisterFileResponse {
            status: RegStatus::AlreadyRegistered as i32,
            watermark: wm,
        });
    }
    if req.start_seq > wm.saturating_add(1) {
        return Ok(RegisterFileResponse {
            status: RegStatus::Gap as i32,
            watermark: wm,
        });
    }
    if req.start_seq <= wm && req.end_seq > wm {
        return Ok(RegisterFileResponse {
            status: RegStatus::Overlap as i32,
            watermark: wm,
        });
    }
    // req.start_seq == wm + 1
    for file in &req.files {
        insert_file(tx, file, &req.source_id, req.start_seq, req.end_seq)?;
    }
    tx.execute(
        "INSERT INTO watermarks (source_id, watermark) VALUES (?1, ?2)
         ON CONFLICT(source_id) DO UPDATE SET watermark = excluded.watermark",
        params![req.source_id, req.end_seq],
    )?;
    Ok(RegisterFileResponse {
        status: RegStatus::Registered as i32,
        watermark: req.end_seq,
    })
}

/// Rule 11: replace inputs only if every input exists, is ACTIVE, shares one table_kind,
/// and every output matches that table_kind with tier strictly greater than each input's tier.
fn commit_compaction(
    tx: &Transaction<'_>,
    req: &CommitCompactionRequest,
    gc_after_ms: i64,
) -> rusqlite::Result<CommitCompactionResponse> {
    let mut input_table: Option<i32> = None;
    let mut max_input_tier: u32 = 0;
    for id in &req.input_file_ids {
        let row: Option<(u32, i32, u32)> = tx
            .query_row(
                "SELECT state, table_kind, tier FROM files WHERE file_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((STATE_ACTIVE, table_kind, tier)) = row else {
            return Ok(CommitCompactionResponse { committed: false });
        };
        match input_table {
            None => input_table = Some(table_kind),
            Some(expected) if expected != table_kind => {
                return Err(sql_err(format!(
                    "compaction input {id:?} table_kind {table_kind} does not match {expected}"
                )));
            }
            Some(_) => {}
        }
        max_input_tier = max_input_tier.max(tier);
    }
    let expected_table =
        input_table.ok_or_else(|| sql_err("compaction has no input files".into()))?;
    for file in &req.output_files {
        if file.table != expected_table {
            return Err(sql_err(format!(
                "compaction output {:?} table_kind {} does not match input table_kind {expected_table}",
                file.file_id, file.table
            )));
        }
        if file.tier <= max_input_tier {
            return Err(sql_err(format!(
                "compaction output {:?} tier {} must exceed max input tier {max_input_tier}",
                file.file_id, file.tier
            )));
        }
        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM files WHERE file_id = ?1",
                [&file.file_id],
                |row| row.get(0),
            )
            .optional()?;
        if exists.is_some() {
            return Err(sql_err(format!(
                "output file_id {:?} already exists",
                file.file_id
            )));
        }
    }
    for id in &req.input_file_ids {
        let changed = tx.execute(
            "UPDATE files SET state = ?1, replaced_at_ms = ?2, gc_after_ms = ?3
             WHERE file_id = ?4 AND state = ?5",
            params![STATE_REPLACED, req.now_ms, gc_after_ms, id, STATE_ACTIVE],
        )?;
        if changed != 1 {
            return Err(sql_err(format!(
                "compaction input {id:?} was not active during update"
            )));
        }
    }
    for file in &req.output_files {
        insert_file(tx, file, "", 0, 0)?;
    }
    Ok(CommitCompactionResponse { committed: true })
}

fn pack_compaction_batches(files: Vec<CompactFileInput>) -> Vec<Vec<CompactFileInput>> {
    let mut jobs = Vec::new();
    let mut current = Vec::new();
    let mut current_bytes = 0u64;
    for file in files {
        if file.byte_size > MAX_COMPACTION_BYTES {
            continue;
        }
        let fits_count = current.len() < MAX_COMPACTION_INPUTS;
        let fits_bytes = current_bytes.saturating_add(file.byte_size) <= MAX_COMPACTION_BYTES;
        if !fits_count || !fits_bytes {
            if current.len() >= MIN_COMPACTION_FILES {
                jobs.push(std::mem::take(&mut current));
            } else {
                current.clear();
            }
            current_bytes = 0;
        }
        current_bytes = current_bytes.saturating_add(file.byte_size);
        current.push(file);
    }
    if current.len() >= MIN_COMPACTION_FILES {
        jobs.push(current);
    }
    jobs
}

/// Rule 12: expire old files with grace period, return due GC files, and plan closed-partition compactions.
fn plan_maintenance(
    tx: &Transaction<'_>,
    req: &PlanMaintenanceRequest,
    params: &MaintenanceParams,
) -> rusqlite::Result<PlanMaintenanceResponse> {
    if let Some(cutoff_ns) = params.retention_cutoff_ns {
        tx.execute(
            "UPDATE files SET state = ?1, replaced_at_ms = ?2, gc_after_ms = ?3
             WHERE file_id IN (
                 SELECT file_id FROM files
                 WHERE state = ?4 AND max_ts_ns < ?5
                 ORDER BY max_ts_ns ASC, file_id ASC
                 LIMIT ?6
             )",
            params![
                STATE_REPLACED,
                req.now_ms,
                params.gc_after_ms,
                STATE_ACTIVE,
                cutoff_ns,
                MAX_EXPIRY_PER_TICK as i64
            ],
        )?;
    }

    let gc_files = tx
        .prepare(
            "SELECT file_id, s3_path FROM files
             WHERE state = ?1 AND gc_after_ms IS NOT NULL AND gc_after_ms <= ?2
             ORDER BY gc_after_ms ASC, file_id ASC",
        )?
        .query_map(params![STATE_REPLACED, req.now_ms], |row| {
            Ok(GcFile {
                file_id: row.get(0)?,
                s3_path: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut compactions = Vec::new();

    // Tier 0 -> Tier 1 hourly compactions for closed (dt, hr) partitions.
    let mut hourly: BTreeMap<(i32, String, u32), Vec<CompactFileInput>> = BTreeMap::new();
    {
        let mut stmt = tx.prepare(
            "SELECT table_kind, dt, hr, file_id, s3_path, key_version, byte_size
             FROM files
             WHERE state = ?1 AND tier = 0
             ORDER BY table_kind ASC, dt ASC, hr ASC, min_ts_ns ASC, file_id ASC",
        )?;
        let rows = stmt.query_map([STATE_ACTIVE], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, u32>(2)?,
                CompactFileInput {
                    file_id: row.get(3)?,
                    s3_path: row.get(4)?,
                    key_version: row.get(5)?,
                    byte_size: row.get(6)?,
                },
            ))
        })?;
        for row in rows {
            let (table_raw, dt, hr, input) = row?;
            if (dt.as_str(), hr) < (params.current_dt.as_str(), params.current_hr) {
                hourly.entry((table_raw, dt, hr)).or_default().push(input);
            }
        }
    }
    for ((table_raw, dt, hr), files) in hourly {
        if files.len() < MIN_COMPACTION_FILES {
            continue;
        }
        let table = TableKind::from_proto(table_raw)
            .map_err(|e| sql_err(format!("invalid stored table_kind {table_raw}: {e}")))?;
        for batch in pack_compaction_batches(files) {
            let job_id = format!(
                "compact-{}-t1-{}-h{:02}-{}",
                table.as_str(),
                dt,
                hr,
                batch[0].file_id
            );
            compactions.push(CompactionPlan {
                job_id,
                table: table_raw,
                target_tier: 1,
                dt: dt.clone(),
                hr,
                input_files: batch,
            });
        }
    }

    // Tier 1 -> Tier 2 daily compactions for closed dt partitions.
    let mut daily: BTreeMap<(i32, String), Vec<CompactFileInput>> = BTreeMap::new();
    {
        let mut stmt = tx.prepare(
            "SELECT table_kind, dt, file_id, s3_path, key_version, byte_size
             FROM files
             WHERE state = ?1 AND tier = 1
             ORDER BY table_kind ASC, dt ASC, hr ASC, min_ts_ns ASC, file_id ASC",
        )?;
        let rows = stmt.query_map([STATE_ACTIVE], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, String>(1)?,
                CompactFileInput {
                    file_id: row.get(2)?,
                    s3_path: row.get(3)?,
                    key_version: row.get(4)?,
                    byte_size: row.get(5)?,
                },
            ))
        })?;
        for row in rows {
            let (table_raw, dt, input) = row?;
            if dt.as_str() < params.current_dt.as_str() {
                daily.entry((table_raw, dt)).or_default().push(input);
            }
        }
    }
    for ((table_raw, dt), files) in daily {
        if files.len() < MIN_COMPACTION_FILES {
            continue;
        }
        let table = TableKind::from_proto(table_raw)
            .map_err(|e| sql_err(format!("invalid stored table_kind {table_raw}: {e}")))?;
        for batch in pack_compaction_batches(files) {
            let job_id = format!(
                "compact-{}-t2-{}-h00-{}",
                table.as_str(),
                dt,
                batch[0].file_id
            );
            compactions.push(CompactionPlan {
                job_id,
                table: table_raw,
                target_tier: 2,
                dt: dt.clone(),
                hr: 0,
                input_files: batch,
            });
        }
    }

    Ok(PlanMaintenanceResponse {
        compactions,
        gc_files,
    })
}

fn confirm_gc(tx: &Transaction<'_>, file_ids: &[String]) -> rusqlite::Result<ConfirmGcResponse> {
    let mut removed = 0u64;
    for id in file_ids {
        let deleted = tx.execute(
            "DELETE FROM files WHERE file_id = ?1 AND state = ?2",
            params![id, STATE_REPLACED],
        )?;
        removed += deleted as u64;
    }
    Ok(ConfirmGcResponse { removed })
}

fn matches_stat_range(filter: Option<&str>, min: Option<&str>, max: Option<&str>) -> bool {
    let Some(value) = filter else {
        return true;
    };
    match (min, max) {
        (Some(min), Some(max)) if min <= max => !(value < min || value > max),
        _ => true,
    }
}

fn matches_filters(stats: &FileStats, req: &PlanQueryRequest) -> bool {
    matches_stat_range(
        req.service_name.as_deref(),
        stats.min_service.as_deref(),
        stats.max_service.as_deref(),
    ) && matches_stat_range(
        req.index_key.as_deref(),
        stats.min_index_key.as_deref(),
        stats.max_index_key.as_deref(),
    ) && matches_stat_range(
        req.trace_id.as_deref(),
        stats.min_trace_id.as_deref(),
        stats.max_trace_id.as_deref(),
    )
}

fn row_to_manifest(row: &rusqlite::Row<'_>) -> rusqlite::Result<ManifestFile> {
    Ok(ManifestFile {
        file_id: row.get(0)?,
        table: row.get(1)?,
        source_id: row.get(2)?,
        start_seq: row.get(3)?,
        end_seq: row.get(4)?,
        dt: row.get(5)?,
        hr: row.get(6)?,
        s3_path: row.get(7)?,
        tier: row.get(8)?,
        state: row.get(9)?,
        key_version: row.get(10)?,
        row_count: row.get(11)?,
        byte_size: row.get(12)?,
        min_ts_ns: row.get(13)?,
        max_ts_ns: row.get(14)?,
        stats_json: row.get(15)?,
        committed_at_min_ms: row.get(16)?,
        created_at_ms: row.get(17)?,
        replaced_at_ms: row.get(18)?,
        gc_after_ms: row.get(19)?,
    })
}

fn plan_query(tx: &Transaction<'_>, req: &PlanQueryRequest) -> rusqlite::Result<PlanQueryResponse> {
    let rows = match (req.start_ts_ns != 0, req.end_ts_ns != 0) {
        (false, false) => {
            let sql = format!(
                "SELECT {SELECT_FILE_COLS} FROM files
                 WHERE table_kind = ?1 AND state = ?2
                 ORDER BY min_ts_ns ASC, file_id ASC"
            );
            tx.prepare(&sql)?
                .query_map(params![req.table, STATE_ACTIVE], row_to_manifest)?
                .collect::<rusqlite::Result<Vec<_>>>()?
        }
        (true, false) => {
            let sql = format!(
                "SELECT {SELECT_FILE_COLS} FROM files
                 WHERE table_kind = ?1 AND state = ?2 AND max_ts_ns >= ?3
                 ORDER BY min_ts_ns ASC, file_id ASC"
            );
            tx.prepare(&sql)?
                .query_map(
                    params![req.table, STATE_ACTIVE, req.start_ts_ns],
                    row_to_manifest,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?
        }
        (false, true) => {
            let sql = format!(
                "SELECT {SELECT_FILE_COLS} FROM files
                 WHERE table_kind = ?1 AND state = ?2 AND min_ts_ns <= ?3
                 ORDER BY min_ts_ns ASC, file_id ASC"
            );
            tx.prepare(&sql)?
                .query_map(
                    params![req.table, STATE_ACTIVE, req.end_ts_ns],
                    row_to_manifest,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?
        }
        (true, true) => {
            let sql = format!(
                "SELECT {SELECT_FILE_COLS} FROM files
                 WHERE table_kind = ?1 AND state = ?2 AND max_ts_ns >= ?3 AND min_ts_ns <= ?4
                 ORDER BY min_ts_ns ASC, file_id ASC"
            );
            tx.prepare(&sql)?
                .query_map(
                    params![req.table, STATE_ACTIVE, req.start_ts_ns, req.end_ts_ns],
                    row_to_manifest,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?
        }
    };

    let mut files = Vec::with_capacity(rows.len());
    for file in rows {
        let stats = FileStats::from_json(&file.stats_json)
            .map_err(|e| sql_err(format!("corrupt stats_json for {}: {e}", file.file_id)))?;
        if matches_filters(&stats, req) {
            files.push(file);
        }
    }
    Ok(PlanQueryResponse { files })
}

#[cfg(test)]
#[path = "../../tests/unit/analytics_catalog.rs"]
mod tests;
