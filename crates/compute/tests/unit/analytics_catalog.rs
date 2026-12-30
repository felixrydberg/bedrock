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

    // Winner compacts c1 + c2 -> out1 (tier 1).
    let winner = CommitCompactionRequest {
        input_file_ids: vec!["c1".into(), "c2".into()],
        output_files: vec![file_input(
            "out1",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        )],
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
        output_files: vec![file_input(
            "out2",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        )],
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
        output_files: vec![file_input(
            "out3",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        )],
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
        output_files: vec![file_input(
            "out1",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        )],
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

    // Output tier 0 rejected on validation.
    let mut bad = winner.clone();
    bad.output_files = vec![plain_file("t0out", "2026-01-01", 0, 10, 20)];
    assert!(validate_commit_compaction_request(&bad).is_err());

    let mut bad = winner.clone();
    bad.output_files = vec![
        file_input(
            "dup",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        ),
        file_input(
            "dup",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        ),
    ];
    assert!(validate_commit_compaction_request(&bad).is_err());

    let mut bad = winner.clone();
    bad.output_files = vec![file_input(
        "c1",
        TableKind::Events,
        "2026-01-01",
        0,
        1,
        (10, 20),
        stats_json(None, None, None),
    )];
    assert!(validate_commit_compaction_request(&bad).is_err());
}

#[test]
fn commit_compaction_enforces_table_kind_and_tier_progression() {
    let mut db = open_db();
    let reg = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 1,
        epoch: 1,
        files: vec![
            file_input(
                "ev1",
                TableKind::Events,
                "2026-01-01",
                0,
                0,
                (10, 20),
                stats_json(None, None, None),
            ),
            file_input(
                "lg1",
                TableKind::Logs,
                "2026-01-01",
                0,
                0,
                (10, 20),
                stats_json(None, None, None),
            ),
        ],
    };
    run(&mut db, |tx| register_file(tx, &reg)).unwrap();

    // Mixed table_kind inputs rejected and rolled back.
    let mixed = CommitCompactionRequest {
        input_file_ids: vec!["ev1".into(), "lg1".into()],
        output_files: vec![file_input(
            "mixout",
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
    let gc = validate_commit_compaction_request(&mixed).unwrap();
    assert!(run(&mut db, |tx| commit_compaction(tx, &mixed, gc)).is_err());
    assert_eq!(row_state(&db, "ev1"), Some((STATE_ACTIVE, None, None)));
    assert_eq!(row_state(&db, "lg1"), Some((STATE_ACTIVE, None, None)));

    // Output table_kind mismatch rejected and rolled back.
    let wrong_table = CommitCompactionRequest {
        input_file_ids: vec!["ev1".into()],
        output_files: vec![file_input(
            "wrongout",
            TableKind::Logs,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        )],
        now_ms: 1_000,
        grace_ms: 500,
    };
    let gc = validate_commit_compaction_request(&wrong_table).unwrap();
    assert!(run(&mut db, |tx| commit_compaction(tx, &wrong_table, gc)).is_err());
    assert_eq!(row_state(&db, "ev1"), Some((STATE_ACTIVE, None, None)));

    // Valid tier 0 -> tier 1 succeeds.
    let t1 = CommitCompactionRequest {
        input_file_ids: vec!["ev1".into()],
        output_files: vec![file_input(
            "ev-t1",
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
    let gc = validate_commit_compaction_request(&t1).unwrap();
    assert!(
        run(&mut db, |tx| commit_compaction(tx, &t1, gc))
            .unwrap()
            .committed
    );

    // Compacting tier 1 -> tier 1 rejected because output tier must exceed input tier.
    let flat_tier = CommitCompactionRequest {
        input_file_ids: vec!["ev-t1".into()],
        output_files: vec![file_input(
            "ev-t1b",
            TableKind::Events,
            "2026-01-01",
            0,
            1,
            (10, 20),
            stats_json(None, None, None),
        )],
        now_ms: 2_000,
        grace_ms: 500,
    };
    let gc = validate_commit_compaction_request(&flat_tier).unwrap();
    assert!(run(&mut db, |tx| commit_compaction(tx, &flat_tier, gc)).is_err());
    assert_eq!(row_state(&db, "ev-t1"), Some((STATE_ACTIVE, None, None)));

    // Compacting tier 1 -> tier 2 succeeds.
    let t2 = CommitCompactionRequest {
        input_file_ids: vec!["ev-t1".into()],
        output_files: vec![file_input(
            "ev-t2",
            TableKind::Events,
            "2026-01-01",
            0,
            2,
            (10, 20),
            stats_json(None, None, None),
        )],
        now_ms: 2_000,
        grace_ms: 500,
    };
    let gc = validate_commit_compaction_request(&t2).unwrap();
    assert!(
        run(&mut db, |tx| commit_compaction(tx, &t2, gc))
            .unwrap()
            .committed
    );
    assert_eq!(row_state(&db, "ev-t2"), Some((STATE_ACTIVE, None, None)));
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

    // Oversized file is skipped without discarding smaller accumulated files.
    let mixed = vec![
        CompactFileInput {
            file_id: "s0".into(),
            s3_path: "p/s0.parquet".into(),
            key_version: 1,
            byte_size: 1024,
        },
        CompactFileInput {
            file_id: "s1".into(),
            s3_path: "p/s1.parquet".into(),
            key_version: 1,
            byte_size: 1024,
        },
        CompactFileInput {
            file_id: "huge".into(),
            s3_path: "p/huge.parquet".into(),
            key_version: 1,
            byte_size: MAX_COMPACTION_BYTES + 1,
        },
        CompactFileInput {
            file_id: "s2".into(),
            s3_path: "p/s2.parquet".into(),
            key_version: 1,
            byte_size: 1024,
        },
        CompactFileInput {
            file_id: "s3".into(),
            s3_path: "p/s3.parquet".into(),
            key_version: 1,
            byte_size: 1024,
        },
    ];
    let batches = pack_compaction_batches(mixed);
    assert_eq!(batches.len(), 1);
    let ids: Vec<_> = batches[0].iter().map(|f| f.file_id.as_str()).collect();
    assert_eq!(ids, vec!["s0", "s1", "s2", "s3"]);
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

    // Partial bounds: start-only and end-only act independently.
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Logs.to_proto() as i32,
                start_ts_ns: 250,
                end_ts_ns: 0,
                ..Default::default()
            }
        ),
        vec!["l2", "l3"]
    );
    assert_eq!(
        ids(
            &mut db,
            PlanQueryRequest {
                table: TableKind::Logs.to_proto() as i32,
                start_ts_ns: 0,
                end_ts_ns: 200,
                ..Default::default()
            }
        ),
        vec!["l1c", "l2"]
    );

    // Inverted non-zero time range is rejected explicitly.
    assert!(
        validate_plan_query_request(&PlanQueryRequest {
            table: TableKind::Logs.to_proto() as i32,
            start_ts_ns: 300,
            end_ts_ns: 200,
            ..Default::default()
        })
        .is_err()
    );
}

#[test]
fn prepare_request_and_response_encoding_edge_cases() {
    let mut db = open_db();

    // Decode failure.
    assert!(matches!(
        prepare_request(b"not-proto"),
        Err(Error::Handler(_))
    ));

    // Empty op.
    let empty = CatalogRequest { op: None }.encode_to_vec();
    assert!(matches!(prepare_request(&empty), Err(Error::Handler(_))));

    // Empty and control-char GetWatermark source_id.
    for bad in ["", "eu:0\0bad", "eu:\n0"] {
        let req = CatalogRequest {
            op: Some(ReqOp::GetWatermark(GetWatermarkRequest {
                source_id: bad.into(),
            })),
        }
        .encode_to_vec();
        assert!(matches!(prepare_request(&req), Err(Error::Handler(_))));
    }

    // PurgeDataset is refused inside invoke.
    let purge = CatalogRequest {
        op: Some(ReqOp::PurgeDataset(
            bedrock_lib::analytics::pb::PurgeDatasetRequest { revision: 1 },
        )),
    }
    .encode_to_vec();
    assert!(matches!(
        prepare_request(&purge),
        Err(Error::Unsupported(_))
    ));

    // Unknown TableKind in PlanQuery.
    let bad_table = CatalogRequest {
        op: Some(ReqOp::PlanQuery(PlanQueryRequest {
            table: 99,
            ..Default::default()
        })),
    }
    .encode_to_vec();
    assert!(matches!(
        prepare_request(&bad_table),
        Err(Error::Handler(_))
    ));

    // Valid round-trip for RegisterFile and GetWatermark.
    let reg_bytes = CatalogRequest {
        op: Some(ReqOp::RegisterFile(RegisterFileRequest {
            source_id: "eu:0".into(),
            start_seq: 1,
            end_seq: 2,
            epoch: 1,
            files: vec![plain_file("rt1", "2024-02-29", 0, 10, 20)],
        })),
    }
    .encode_to_vec();
    let op = prepare_request(&reg_bytes).unwrap();
    let resp_bytes = CatalogResponse {
        op: Some(run(&mut db, |tx| op.apply(tx)).unwrap()),
    }
    .encode_to_vec();
    let decoded = CatalogResponse::decode(resp_bytes.as_slice()).unwrap();
    assert_eq!(
        decoded.op,
        Some(RespOp::RegisterFile(RegisterFileResponse {
            status: RegStatus::Registered as i32,
            watermark: 2,
        }))
    );

    let wm_bytes = CatalogRequest {
        op: Some(ReqOp::GetWatermark(GetWatermarkRequest {
            source_id: "eu:0".into(),
        })),
    }
    .encode_to_vec();
    let op = prepare_request(&wm_bytes).unwrap();
    let resp_bytes = CatalogResponse {
        op: Some(run(&mut db, |tx| op.apply(tx)).unwrap()),
    }
    .encode_to_vec();
    let decoded = CatalogResponse::decode(resp_bytes.as_slice()).unwrap();
    assert_eq!(
        decoded.op,
        Some(RespOp::GetWatermark(GetWatermarkResponse { watermark: 2 }))
    );
}

#[test]
fn validation_edge_cases_dates_paths_stats_and_caps() {
    // Real calendar dates.
    assert!(validate_dt("2024-02-29").is_ok());
    assert!(validate_dt("2000-02-29").is_ok());
    for bad in [
        "0000-01-01",
        "2026-02-29",
        "2026-02-31",
        "2026-04-31",
        "1900-02-29",
        "2026-13-01",
        "2026-00-10",
    ] {
        assert!(validate_dt(bad).is_err(), "expected {bad} to fail");
    }

    // s3_path validation.
    assert!(validate_s3_path("t/ds/dt=2026-01-01/hr=00/f1.parquet").is_ok());
    for bad in [
        "",
        "/abs/f.parquet",
        "a/../f.parquet",
        "a/./f.parquet",
        "a//f.parquet",
        "a\\f.parquet",
        "a/f.json",
        "a/.parquet",
        "a/f\0.parquet",
        "a/f\n.parquet",
    ] {
        assert!(validate_s3_path(bad).is_err(), "expected {bad:?} to fail");
    }

    // Register requires tier 0.
    let mut bad_tier = plain_file("t1", "2026-01-01", 0, 10, 20);
    bad_tier.tier = 1;
    assert!(
        validate_register_request(&RegisterFileRequest {
            source_id: "eu:0".into(),
            start_seq: 1,
            end_seq: 1,
            epoch: 1,
            files: vec![bad_tier],
        })
        .is_err()
    );

    // Control characters rejected in IDs.
    assert!(validate_id("file_id", "bad\0id").is_err());
    assert!(validate_id("source_id", "bad\nid").is_err());

    // Inverted FileStats rejected on validation; stats_json cap enforced.
    let mut inverted = plain_file("inv", "2026-01-01", 0, 10, 20);
    inverted.stats_json = stats_json(Some(("zeta", "alpha")), None, None);
    assert!(validate_file_input(&inverted).is_err());

    let mut huge_stats = plain_file("big", "2026-01-01", 0, 10, 20);
    huge_stats.stats_json = "x".repeat(MAX_STATS_JSON_BYTES + 1);
    assert!(validate_file_input(&huge_stats).is_err());

    // Partial stats, empty strings, Unicode, and defensive inverted range handling.
    assert!(matches_stat_range(Some("b"), Some("a"), None));
    assert!(matches_stat_range(Some("b"), None, Some("c")));
    assert!(matches_stat_range(Some("b"), Some("zeta"), Some("alpha")));
    assert!(matches_stat_range(Some(""), Some(""), Some("z")));
    assert!(!matches_stat_range(Some("é"), Some("a"), Some("z")));
    assert!(matches_stat_range(Some("é"), Some("a"), Some("ü")));

    // Batch size cap.
    let too_many: Vec<_> = (0..=MAX_BATCH_FILES).map(|i| format!("f{i}")).collect();
    assert!(validate_confirm_gc_request(&ConfirmGcRequest { file_ids: too_many }).is_err());
}

#[test]
fn retention_boundary_keeps_overlapping_and_equal_cutoff_active() {
    let mut db = open_db();
    let day10_ms: i64 = 1_768_003_200_000; // 2026-01-10 00:00:00 UTC
    let retention_days = 5u32;
    let cutoff_ns = (day10_ms - i64::from(retention_days) * MS_PER_DAY) * NS_PER_MS;

    let files = vec![
        plain_file("before", "2026-01-04", 0, cutoff_ns - 10, cutoff_ns - 1),
        plain_file("equal", "2026-01-05", 0, cutoff_ns - 10, cutoff_ns),
        plain_file("spans", "2026-01-05", 0, cutoff_ns - 10, cutoff_ns + 10),
    ];
    let reg = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 1,
        epoch: 1,
        files,
    };
    run(&mut db, |tx| register_file(tx, &reg)).unwrap();

    let maint = PlanMaintenanceRequest {
        now_ms: day10_ms,
        grace_ms: 1_000,
        retention_days,
    };
    let params = validate_maintenance_request(&maint).unwrap();
    run(&mut db, |tx| plan_maintenance(tx, &maint, &params)).unwrap();

    assert_eq!(
        row_state(&db, "before"),
        Some((STATE_REPLACED, Some(day10_ms), Some(day10_ms + 1_000)))
    );
    assert_eq!(row_state(&db, "equal"), Some((STATE_ACTIVE, None, None)));
    assert_eq!(row_state(&db, "spans"), Some((STATE_ACTIVE, None, None)));
}

#[test]
fn retention_expiry_is_bounded_oldest_first_per_tick() {
    let mut db = open_db();
    let day10_ms: i64 = 1_768_003_200_000; // 2026-01-10 00:00:00 UTC
    let retention_days = 5u32;
    let cutoff_ns = (day10_ms - i64::from(retention_days) * MS_PER_DAY) * NS_PER_MS;

    let extra = 5usize;
    let total_expired = MAX_EXPIRY_PER_TICK + extra;
    let mut files: Vec<_> = (0..total_expired)
        .rev()
        .map(|i| {
            let max_ts = cutoff_ns - (total_expired - i) as i64;
            plain_file(&format!("exp-{i:04}"), "2026-01-04", 0, max_ts - 1, max_ts)
        })
        .collect();
    files.push(plain_file(
        "fresh",
        "2026-01-05",
        0,
        cutoff_ns,
        cutoff_ns + 10,
    ));

    let reg = RegisterFileRequest {
        source_id: "eu:0".into(),
        start_seq: 1,
        end_seq: 1,
        epoch: 1,
        files,
    };
    run(&mut db, |tx| register_file(tx, &reg)).unwrap();

    let count_state = |db: &Connection, state: u32| -> i64 {
        db.query_row(
            "SELECT count(*) FROM files WHERE state = ?1",
            [state],
            |r| r.get(0),
        )
        .unwrap()
    };

    let maint = PlanMaintenanceRequest {
        now_ms: day10_ms,
        grace_ms: 1_000,
        retention_days,
    };
    let params = validate_maintenance_request(&maint).unwrap();

    // Tick 1 expires exactly MAX_EXPIRY_PER_TICK oldest files; newest expired and fresh remain ACTIVE.
    run(&mut db, |tx| plan_maintenance(tx, &maint, &params)).unwrap();
    assert_eq!(count_state(&db, STATE_REPLACED), MAX_EXPIRY_PER_TICK as i64);
    assert_eq!(count_state(&db, STATE_ACTIVE), (extra + 1) as i64);
    assert_eq!(
        row_state(&db, "exp-0000"),
        Some((STATE_REPLACED, Some(day10_ms), Some(day10_ms + 1_000)))
    );
    assert_eq!(
        row_state(&db, &format!("exp-{:04}", MAX_EXPIRY_PER_TICK - 1)),
        Some((STATE_REPLACED, Some(day10_ms), Some(day10_ms + 1_000)))
    );
    assert_eq!(
        row_state(&db, &format!("exp-{MAX_EXPIRY_PER_TICK:04}")),
        Some((STATE_ACTIVE, None, None))
    );
    assert_eq!(row_state(&db, "fresh"), Some((STATE_ACTIVE, None, None)));

    // Tick 2 expires the remaining expired files; fresh stays ACTIVE.
    run(&mut db, |tx| plan_maintenance(tx, &maint, &params)).unwrap();
    assert_eq!(count_state(&db, STATE_REPLACED), total_expired as i64);
    assert_eq!(count_state(&db, STATE_ACTIVE), 1);
    assert_eq!(row_state(&db, "fresh"), Some((STATE_ACTIVE, None, None)));
}
