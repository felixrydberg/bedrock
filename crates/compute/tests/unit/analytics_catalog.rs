use rusqlite::Connection;

use super::*;

fn stats_json(
    service: Option<(&str, &str)>,
    index_key: Option<(&str, &str)>,
    trace_id: Option<(&str, &str)>,
) -> String {
    FileStats {
        row_count: 10,
        min_ts_ns: 0,
        max_ts_ns: 0,
        committed_at_min_ms: 0,
        min_service: service.map(|(a, _)| a.into()),
        max_service: service.map(|(_, b)| b.into()),
        min_index_key: index_key.map(|(a, _)| a.into()),
        max_index_key: index_key.map(|(_, b)| b.into()),
        min_trace_id: trace_id.map(|(a, _)| a.into()),
        max_trace_id: trace_id.map(|(_, b)| b.into()),
    }
    .to_json()
}

fn file_input(
    file_id: &str,
    table: TableKind,
    dt: &str,
    hr: u32,
    tier: u32,
    ts_range: (i64, i64),
    stats_json: String,
) -> ManifestFileInput {
    ManifestFileInput {
        file_id: file_id.into(),
        table: table.to_proto() as i32,
        dt: dt.into(),
        hr,
        s3_path: format!("tenant/ds/dt={dt}/hr={hr:02}/{file_id}.parquet"),
        tier,
        key_version: 1,
        row_count: 10,
        byte_size: 1024,
        min_ts_ns: ts_range.0,
        max_ts_ns: ts_range.1,
        stats_json,
        committed_at_min_ms: 1_000,
        created_at_ms: 1_000,
    }
}

fn plain_file(
    file_id: &str,
    dt: &str,
    hr: u32,
    min_ts_ns: i64,
    max_ts_ns: i64,
) -> ManifestFileInput {
    file_input(
        file_id,
        TableKind::Events,
        dt,
        hr,
        0,
        (min_ts_ns, max_ts_ns),
        stats_json(None, None, None),
    )
}

fn open_db() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db
}

fn run<R>(
    db: &mut Connection,
    f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
) -> rusqlite::Result<R> {
    let tx = db.transaction()?;
    let out = f(&tx)?;
    tx.commit()?;
    Ok(out)
}

fn row_state(db: &Connection, file_id: &str) -> Option<(u32, Option<i64>, Option<i64>)> {
    db.query_row(
        "SELECT state, replaced_at_ms, gc_after_ms FROM files WHERE file_id = ?1",
        [file_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .optional()
    .unwrap()
}

fn ms_to_ns(ms: i64) -> i64 {
    ms * NS_PER_MS
}

#[test]
fn rule6_multi_hour_atomic_register_and_validation() {
    let mut db = open_db();
    let f1 = plain_file("f1", "2026-01-01", 10, 100, 200);
    let f2 = plain_file("f2", "2026-01-01", 11, 300, 400);

    let batch = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 5,
        epoch: 1,
        files: vec![f1.clone(), f2.clone()],
    };
    validate_register_request(&batch).unwrap();
    let resp = run(&mut db, |tx| register_file(tx, &batch)).unwrap();
    assert_eq!(resp.status, RegStatus::Registered as i32);
    assert_eq!(resp.watermark, 5);
    assert_eq!(row_state(&db, "f1"), Some((STATE_ACTIVE, None, None)));
    assert_eq!(row_state(&db, "f2"), Some((STATE_ACTIVE, None, None)));

    // Duplicate file_id in existing DB must roll back entire batch including f3 and watermark.
    let colliding = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 6,
        end_seq: 8,
        epoch: 1,
        files: vec![plain_file("f3", "2026-01-01", 12, 500, 600), f1.clone()],
    };
    validate_register_request(&colliding).unwrap();
    assert!(run(&mut db, |tx| register_file(tx, &colliding)).is_err());
    assert_eq!(row_state(&db, "f3"), None);
    let wm = run(&mut db, |tx| read_watermark(tx, "eu:0")).unwrap();
    assert_eq!(wm, 5);

    // Invalid register requests are rejected.
    let mut bad = batch.clone();
    bad.files.clear();
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.source_id.clear();
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.start_seq = 0;
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.start_seq = 6;
    bad.end_seq = 5;
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files = vec![f1.clone(), f1.clone()];
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files[0].table = 0;
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files[0].stats_json = "{not json".into();
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files[0].hr = 24;
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files[0].file_id.clear();
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files[0].dt = "bad-date".into();
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files[0].s3_path.clear();
    assert!(validate_register_request(&bad).is_err());

    let mut bad = batch.clone();
    bad.files[0].min_ts_ns = 500;
    bad.files[0].max_ts_ns = 400;
    assert!(validate_register_request(&bad).is_err());
}

#[test]
fn rule7_gap_overlap_and_exact_next_seq() {
    let mut db = open_db();

    // Gap from 0 -> starting at 2 rejected with no mutation.
    let gap = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 2,
        end_seq: 3,
        epoch: 1,
        files: vec![plain_file("g1", "2026-01-01", 0, 10, 20)],
    };
    let resp = run(&mut db, |tx| register_file(tx, &gap)).unwrap();
    assert_eq!(resp.status, RegStatus::Gap as i32);
    assert_eq!(resp.watermark, 0);
    assert_eq!(row_state(&db, "g1"), None);

    // Exact start at 1 succeeds.
    let first = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 4,
        epoch: 1,
        files: vec![plain_file("a1", "2026-01-01", 0, 10, 20)],
    };
    let resp = run(&mut db, |tx| register_file(tx, &first)).unwrap();
    assert_eq!(resp.status, RegStatus::Registered as i32);
    assert_eq!(resp.watermark, 4);

    // Overlap: start <= 4 && end > 4 rejected with no mutation.
    let overlap = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 3,
        end_seq: 6,
        epoch: 1,
        files: vec![plain_file("o1", "2026-01-01", 0, 30, 40)],
    };
    let resp = run(&mut db, |tx| register_file(tx, &overlap)).unwrap();
    assert_eq!(resp.status, RegStatus::Overlap as i32);
    assert_eq!(resp.watermark, 4);
    assert_eq!(row_state(&db, "o1"), None);

    // AlreadyRegistered: end <= 4 rejected with no mutation.
    let dup = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 4,
        epoch: 1,
        files: vec![plain_file("d1", "2026-01-01", 0, 10, 20)],
    };
    let resp = run(&mut db, |tx| register_file(tx, &dup)).unwrap();
    assert_eq!(resp.status, RegStatus::AlreadyRegistered as i32);
    assert_eq!(resp.watermark, 4);
    assert_eq!(row_state(&db, "d1"), None);

    // Next exact sequence 5..=5 succeeds.
    let next = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 5,
        end_seq: 5,
        epoch: 1,
        files: vec![plain_file("a2", "2026-01-01", 0, 50, 60)],
    };
    let resp = run(&mut db, |tx| register_file(tx, &next)).unwrap();
    assert_eq!(resp.status, RegStatus::Registered as i32);
    assert_eq!(resp.watermark, 5);
}

#[test]
fn rule8_duplicate_register_after_compaction_and_gc_does_not_reactivate() {
    let mut db = open_db();
    let reg = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 2,
        epoch: 1,
        files: vec![plain_file("raw1", "2026-01-01", 0, 10, 20)],
    };
    assert_eq!(
        run(&mut db, |tx| register_file(tx, &reg)).unwrap().status,
        RegStatus::Registered as i32
    );

    let compact = CommitCompactionRequest {
        input_file_ids: vec!["raw1".into()],
        output_files: vec![file_input(
            "t1",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        )],
        now_ms: 1_000,
        grace_ms: 500,
    };
    let gc_after = validate_commit_compaction_request(&compact).unwrap();
    assert!(
        run(&mut db, |tx| commit_compaction(tx, &compact, gc_after))
            .unwrap()
            .committed
    );
    assert_eq!(
        row_state(&db, "raw1"),
        Some((STATE_REPLACED, Some(1_000), Some(1_500)))
    );

    // Retrying after compaction replacement must not reactivate raw1.
    let retry = run(&mut db, |tx| register_file(tx, &reg)).unwrap();
    assert_eq!(retry.status, RegStatus::AlreadyRegistered as i32);
    assert_eq!(retry.watermark, 2);
    assert_eq!(
        row_state(&db, "raw1"),
        Some((STATE_REPLACED, Some(1_000), Some(1_500)))
    );
    assert_eq!(row_state(&db, "t1"), Some((STATE_ACTIVE, None, None)));

    // Confirm GC removes raw1 while keeping watermark intact.
    let removed = run(&mut db, |tx| confirm_gc(tx, &["raw1".into()])).unwrap();
    assert_eq!(removed.removed, 1);
    assert_eq!(row_state(&db, "raw1"), None);

    // Retrying after GC deletion still returns AlreadyRegistered and does not recreate raw1.
    let retry = run(&mut db, |tx| register_file(tx, &reg)).unwrap();
    assert_eq!(retry.status, RegStatus::AlreadyRegistered as i32);
    assert_eq!(retry.watermark, 2);
    assert_eq!(row_state(&db, "raw1"), None);
}

#[test]
fn rule9_independent_watermarks_per_source() {
    let mut db = open_db();
    let eu = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 10,
        epoch: 1,
        files: vec![plain_file("eu-f1", "2026-01-01", 0, 10, 20)],
    };
    let us = RegisterFileRequest {
        source_id: "us:0".into(),
        start_seq: 1,
        end_seq: 3,
        epoch: 1,
        files: vec![plain_file("us-f1", "2026-01-01", 0, 10, 20)],
    };
    assert_eq!(
        run(&mut db, |tx| register_file(tx, &eu)).unwrap().watermark,
        10
    );
    assert_eq!(run(&mut db, |tx| read_watermark(tx, "us:0")).unwrap(), 0);
    assert_eq!(
        run(&mut db, |tx| register_file(tx, &us)).unwrap().watermark,
        3
    );
    assert_eq!(run(&mut db, |tx| read_watermark(tx, "eu:0")).unwrap(), 10);
    assert_eq!(run(&mut db, |tx| read_watermark(tx, "ap:0")).unwrap(), 0);
}

#[test]
fn rule11_racing_compactions_and_validation() {
    let mut db = open_db();
    for (i, id) in ["c1", "c2", "c3"].iter().enumerate() {
        let req = RegisterFileRequest {
            source_id: "eu:0".into(),
            start_seq: i as u64 + 1,
            end_seq: i as u64 + 1,
            epoch: 1,
            files: vec![plain_file(id, "2026-01-01", 0, 10, 20)],
        };
        run(&mut db, |tx| register_file(tx, &req)).unwrap();
    }

    // Winner compacts c1 + c2 -> out1.
    let winner = CommitCompactionRequest {
        input_file_ids: vec!["c1".into(), "c2".into()],
        output_files: vec![plain_file("out1", "2026-01-01", 0, 10, 20)],
        now_ms: 2_000,
        grace_ms: 1_000,
    };
    let gc = validate_commit_compaction_request(&winner).unwrap();
    assert!(
        run(&mut db, |tx| commit_compaction(tx, &winner, gc))
            .unwrap()
            .committed
    );
    assert_eq!(
        row_state(&db, "c1"),
        Some((STATE_REPLACED, Some(2_000), Some(3_000)))
    );
    assert_eq!(
        row_state(&db, "c2"),
        Some((STATE_REPLACED, Some(2_000), Some(3_000)))
    );
    assert_eq!(row_state(&db, "c3"), Some((STATE_ACTIVE, None, None)));
    assert_eq!(row_state(&db, "out1"), Some((STATE_ACTIVE, None, None)));

    // Loser tries c2 + c3 -> out2. Must fail cleanly and leave c3 ACTIVE and out2 absent.
    let loser = CommitCompactionRequest {
        input_file_ids: vec!["c2".into(), "c3".into()],
        output_files: vec![plain_file("out2", "2026-01-01", 0, 10, 20)],
        now_ms: 2_500,
        grace_ms: 1_000,
    };
    let gc = validate_commit_compaction_request(&loser).unwrap();
    assert!(
        !run(&mut db, |tx| commit_compaction(tx, &loser, gc))
            .unwrap()
            .committed
    );
    assert_eq!(row_state(&db, "c3"), Some((STATE_ACTIVE, None, None)));
    assert_eq!(row_state(&db, "out2"), None);

    // Missing input returns committed = false.
    let missing = CommitCompactionRequest {
        input_file_ids: vec!["nope".into()],
        output_files: vec![plain_file("out3", "2026-01-01", 0, 10, 20)],
        now_ms: 2_500,
        grace_ms: 1_000,
    };
    let gc = validate_commit_compaction_request(&missing).unwrap();
    assert!(
        !run(&mut db, |tx| commit_compaction(tx, &missing, gc))
            .unwrap()
            .committed
    );

    // Output ID colliding with an existing DB row rolls back c3 update.
    let collide = CommitCompactionRequest {
        input_file_ids: vec!["c3".into()],
        output_files: vec![plain_file("out1", "2026-01-01", 0, 10, 20)],
        now_ms: 2_500,
        grace_ms: 1_000,
    };
    let gc = validate_commit_compaction_request(&collide).unwrap();
    assert!(run(&mut db, |tx| commit_compaction(tx, &collide, gc)).is_err());
    assert_eq!(row_state(&db, "c3"), Some((STATE_ACTIVE, None, None)));

    // Validation failures.
    let mut bad = winner.clone();
    bad.input_file_ids.clear();
    assert!(validate_commit_compaction_request(&bad).is_err());

    let mut bad = winner.clone();
    bad.input_file_ids = vec!["c1".into(), "c1".into()];
    assert!(validate_commit_compaction_request(&bad).is_err());

    let mut bad = winner.clone();
    bad.grace_ms = 0;
    assert!(validate_commit_compaction_request(&bad).is_err());

    let mut bad = winner.clone();
    bad.output_files.clear();
    assert!(validate_commit_compaction_request(&bad).is_err());

    let mut bad = winner.clone();
    bad.output_files = vec![
        plain_file("dup", "2026-01-01", 0, 10, 20),
        plain_file("dup", "2026-01-01", 0, 10, 20),
    ];
    assert!(validate_commit_compaction_request(&bad).is_err());

    let mut bad = winner.clone();
    bad.output_files = vec![plain_file("c1", "2026-01-01", 0, 10, 20)];
    assert!(validate_commit_compaction_request(&bad).is_err());
}

#[test]
fn rule12_retention_grace_confirm_gc_and_compaction_planning() {
    let mut db = open_db();
    // Day 2026-01-01 00:00:00 UTC = 1767225600_000 ms
    let day1_ms: i64 = 1_767_225_600_000;
    let day3_ms: i64 = day1_ms + 2 * MS_PER_DAY;
    let now_ms: i64 = day3_ms + 3 * 3_600_000; // 2026-01-03 03:00 UTC

    let old = plain_file(
        "old",
        "2025-12-20",
        0,
        ms_to_ns(day1_ms - 10 * MS_PER_DAY),
        ms_to_ns(day1_ms - 9 * MS_PER_DAY),
    );
    // 4 tier-0 files in closed hour (2026-01-03 02:00 UTC).
    let closed_hr_files: Vec<_> = (0..4)
        .map(|i| {
            plain_file(
                &format!("h{i}"),
                "2026-01-03",
                2,
                ms_to_ns(day3_ms + 2 * 3_600_000 + i),
                ms_to_ns(day3_ms + 2 * 3_600_000 + i + 1),
            )
        })
        .collect();
    // 4 tier-0 files in OPEN current hour (2026-01-03 03:00 UTC) -> must NOT compact.
    let open_hr_files: Vec<_> = (0..4)
        .map(|i| {
            plain_file(
                &format!("open{i}"),
                "2026-01-03",
                3,
                ms_to_ns(day3_ms + 3 * 3_600_000 + i),
                ms_to_ns(day3_ms + 3 * 3_600_000 + i + 1),
            )
        })
        .collect();
    // 4 tier-1 files in closed day (2026-01-02) -> must compact to tier 2.
    let closed_day_t1: Vec<_> = (0..4)
        .map(|i| {
            file_input(
                &format!("d{i}"),
                TableKind::Events,
                "2026-01-02",
                i as u32,
                1,
                (
                    ms_to_ns(day1_ms + MS_PER_DAY + i),
                    ms_to_ns(day1_ms + MS_PER_DAY + i + 1),
                ),
                stats_json(None, None, None),
            )
        })
        .collect();
    // 4 tier-1 files in OPEN current day (2026-01-03) -> must NOT daily-compact.
    let open_day_t1: Vec<_> = (0..4)
        .map(|i| {
            file_input(
                &format!("od{i}"),
                TableKind::Events,
                "2026-01-03",
                0,
                1,
                (ms_to_ns(day3_ms + i), ms_to_ns(day3_ms + i + 1)),
                stats_json(None, None, None),
            )
        })
        .collect();
    // 3 tier-0 files in another closed hour (below threshold of 4).
    let small_hr_files: Vec<_> = (0..3)
        .map(|i| {
            plain_file(
                &format!("s{i}"),
                "2026-01-03",
                1,
                ms_to_ns(day3_ms + 3_600_000 + i),
                ms_to_ns(day3_ms + 3_600_000 + i + 1),
            )
        })
        .collect();

    let mut all_files = vec![old];
    all_files.extend(closed_hr_files);
    all_files.extend(open_hr_files);
    all_files.extend(closed_day_t1);
    all_files.extend(open_day_t1);
    all_files.extend(small_hr_files);

    let reg = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 1,
        epoch: 1,
        files: all_files,
    };
    run(&mut db, |tx| register_file(tx, &reg)).unwrap();

    // grace_ms <= 0 rejected.
    assert!(
        validate_maintenance_request(&PlanMaintenanceRequest {
            now_ms,
            grace_ms: 0,
            retention_days: 5,
        })
        .is_err()
    );

    let maint = PlanMaintenanceRequest {
        now_ms,
        grace_ms: 60_000,
        retention_days: 5,
    };
    let params = validate_maintenance_request(&maint).unwrap();
    let plan = run(&mut db, |tx| plan_maintenance(tx, &maint, &params)).unwrap();

    // old was marked REPLACED with grace period, NOT returned in gc_files yet.
    assert_eq!(
        row_state(&db, "old"),
        Some((STATE_REPLACED, Some(now_ms), Some(now_ms + 60_000)))
    );
    assert!(plan.gc_files.is_empty());

    // Exactly two compactions: closed hour t0->t1 and closed day t1->t2.
    assert_eq!(plan.compactions.len(), 2);
    assert_eq!(plan.compactions[0].target_tier, 1);
    assert_eq!(plan.compactions[0].dt, "2026-01-03");
    assert_eq!(plan.compactions[0].hr, 2);
    assert_eq!(plan.compactions[0].input_files.len(), 4);
    assert_eq!(
        plan.compactions[0].job_id,
        "compact-events-t1-2026-01-03-h02-h0"
    );

    assert_eq!(plan.compactions[1].target_tier, 2);
    assert_eq!(plan.compactions[1].dt, "2026-01-02");
    assert_eq!(plan.compactions[1].hr, 0);
    assert_eq!(plan.compactions[1].input_files.len(), 4);
    assert_eq!(
        plan.compactions[1].job_id,
        "compact-events-t2-2026-01-02-h00-d0"
    );

    // Once grace passes, old is returned in gc_files.
    let later = PlanMaintenanceRequest {
        now_ms: now_ms + 60_000,
        grace_ms: 60_000,
        retention_days: 0,
    };
    let params_later = validate_maintenance_request(&later).unwrap();
    let plan_later = run(&mut db, |tx| plan_maintenance(tx, &later, &params_later)).unwrap();
    assert_eq!(plan_later.gc_files.len(), 1);
    assert_eq!(plan_later.gc_files[0].file_id, "old");

    // ConfirmGc refuses to delete ACTIVE files and deletes only REPLACED ones.
    let ids = validate_confirm_gc_request(&ConfirmGcRequest {
        file_ids: vec!["old".into(), "old".into(), "h0".into(), "missing".into()],
    })
    .unwrap();
    let resp = run(&mut db, |tx| confirm_gc(tx, &ids)).unwrap();
    assert_eq!(resp.removed, 1);
    assert_eq!(row_state(&db, "old"), None);
    assert_eq!(row_state(&db, "h0"), Some((STATE_ACTIVE, None, None)));
    assert_eq!(run(&mut db, |tx| read_watermark(tx, "eu:0")).unwrap(), 1);
}

#[test]
fn compaction_packing_caps_count_and_bytes() {
    let tiny: Vec<_> = (0..70)
        .map(|i| CompactFileInput {
            file_id: format!("f{i:02}"),
            s3_path: format!("p/{i}"),
            key_version: 1,
            byte_size: 1024,
        })
        .collect();
    let batches = pack_compaction_batches(tiny);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].len(), 64);
    assert_eq!(batches[1].len(), 6);

    let big: Vec<_> = (0..10)
        .map(|i| CompactFileInput {
            file_id: format!("b{i}"),
            s3_path: format!("p/{i}"),
            key_version: 1,
            byte_size: 64 * 1024 * 1024,
        })
        .collect();
    let batches = pack_compaction_batches(big);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].len(), 4);
    assert_eq!(batches[1].len(), 4);
}

#[test]
fn plan_query_time_range_and_stats_pruning() {
    let mut db = open_db();
    let files = vec![
        file_input(
            "l1",
            TableKind::Logs,
            "2026-01-01",
            0,
            0,
            (100, 200),
            stats_json(Some(("alpha", "gamma")), None, Some(("t1", "t3"))),
        ),
        file_input(
            "l2",
            TableKind::Logs,
            "2026-01-01",
            0,
            0,
            (150, 300),
            stats_json(Some(("delta", "zeta")), None, Some(("t5", "t9"))),
        ),
        file_input(
            "l3",
            TableKind::Logs,
            "2026-01-01",
            0,
            0,
            (250, 350),
            stats_json(None, None, None), // Missing stats -> must be retained.
        ),
        file_input(
            "e1",
            TableKind::Events,
            "2026-01-01",
            0,
            0,
            (100, 200),
            stats_json(None, Some(("k1", "k5")), None),
        ),
    ];
    let reg = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 1,
        epoch: 1,
        files,
    };
    run(&mut db, |tx| register_file(tx, &reg)).unwrap();

    let ids = |db: &mut Connection, req: PlanQueryRequest| -> Vec<String> {
        validate_plan_query_request(&req).unwrap();
        run(db, |tx| plan_query(tx, &req))
            .unwrap()
            .files
            .into_iter()
            .map(|f| f.file_id)
            .collect()
    };

    // (0, 0) returns all active files for table ordered by (min_ts_ns, file_id).
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Logs.to_proto() as i32,
                start_ts_ns: 0,
                end_ts_ns: 0,
                ..Default::default()
            }
        ),
        vec!["l1", "l2", "l3"]
    );

    // Time range overlap.
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Logs.to_proto() as i32,
                start_ts_ns: 200,
                end_ts_ns: 240,
                ..Default::default()
            }
        ),
        vec!["l1", "l2"]
    );

    // service_name prunes l2 ("beta" < "delta"), retains l1 and missing-stats l3.
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Logs.to_proto() as i32,
                start_ts_ns: 0,
                end_ts_ns: 0,
                service_name: Some("beta".into()),
                ..Default::default()
            }
        ),
        vec!["l1", "l3"]
    );

    // trace_id prunes l1 ("t7" > "t3"), retains l2 and missing-stats l3.
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Logs.to_proto() as i32,
                start_ts_ns: 0,
                end_ts_ns: 0,
                trace_id: Some("t7".into()),
                ..Default::default()
            }
        ),
        vec!["l2", "l3"]
    );

    // index_key pruning on Events.
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Events.to_proto() as i32,
                start_ts_ns: 0,
                end_ts_ns: 0,
                index_key: Some("k9".into()),
                ..Default::default()
            }
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Events.to_proto() as i32,
                start_ts_ns: 0,
                end_ts_ns: 0,
                index_key: Some("k3".into()),
                ..Default::default()
            }
        ),
        vec!["e1"]
    );

    // Replaced files excluded from PlanQuery.
    let compact = CommitCompactionRequest {
        input_file_ids: vec!["l1".into()],
        output_files: vec![file_input(
            "l1c",
            TableKind::Logs,
            "2026-01-01",
            0,
            1,
            (100, 200),
            stats_json(Some(("alpha", "gamma")), None, Some(("t1", "t3"))),
        )],
        now_ms: 1_000,
        grace_ms: 500,
    };
    let gc = validate_commit_compaction_request(&compact).unwrap();
    assert!(
        run(&mut db, |tx| commit_compaction(tx, &compact, gc))
            .unwrap()
            .committed
    );
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Logs.to_proto() as i32,
                start_ts_ns: 0,
                end_ts_ns: 0,
                ..Default::default()
            }
        ),
        vec!["l1c", "l2", "l3"]
    );
}
