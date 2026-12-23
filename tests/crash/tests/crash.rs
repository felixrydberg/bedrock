//! The real-binary run (#25 / B-23 Layer 3). It needs release binaries and an S3 service, so plain `cargo test` skips
//! it; `scripts/crash.sh` provides both.
#![cfg(not(madsim))]

#[test]
#[allow(clippy::disallowed_types)] // separate processes isolate environment-based options
fn fault_selection() {
    for (names, expected) in [
        ("all", Some("[Kill, Disk, Network, S3]")),
        ("none", Some("[]")),
        ("none,kill", Some("[]")),
        ("kill,s3", Some("[Kill, S3]")),
        ("network,typo", None),
        ("all,typo", None),
        ("none,typo", None),
        ("", None),
    ] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "fault_selection_child", "--nocapture"])
            .env("BEDROCK_CRASH_OPTIONS_CHILD", "1")
            .env("BEDROCK_CRASH_FAULTS", names)
            .env("BEDROCK_CRASH_SEED", "1")
            .env("BEDROCK_CRASH_SECONDS", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if let Some(expected) = expected {
            assert!(output.status.success(), "{names}: {stdout}{stderr}");
            assert!(
                stdout.contains(&format!("selected faults: {expected}")),
                "{names}: {stdout}"
            );
        } else {
            assert!(!output.status.success(), "{names}: {stdout}{stderr}");
            assert!(stderr.contains("unknown fault class"), "{names}: {stderr}");
        }
    }
}

#[test]
fn fault_selection_child() {
    if std::env::var_os("BEDROCK_CRASH_OPTIONS_CHILD").is_some() {
        println!(
            "selected faults: {:?}",
            bedrock_crash::Options::from_env().faults
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the release binaries and an S3 service: scripts/crash.sh"]
async fn real_binaries_hold_every_invariant() {
    let options = bedrock_crash::Options::from_env();
    let (seed, dir) = (options.seed, options.dir.clone());
    match bedrock_crash::run(options).await {
        Ok(outcome) => println!("CRASH seed={seed} {outcome:?}"),
        Err(violation) => panic!(
            "seed {seed} broke {violation}\nFaults and logs: {}\nRerun: BEDROCK_CRASH_SEED={seed} scripts/crash.sh run",
            dir.display()
        ),
    }
}

/// #124 / S-16: real volume processes killed at every append delivery boundary keep every acknowledged commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the release binaries and an S3 service: scripts/crash.sh volume"]
async fn volume_slots_keep_every_acknowledged_commit_across_kills() {
    let options = bedrock_crash::Options::from_env();
    let (seed, dir) = (options.seed, options.dir.clone());
    match bedrock_crash::volume::run(options).await {
        Ok(outcome) => println!("CRASH volume seed={seed} {outcome:?}"),
        Err(violation) => panic!(
            "seed {seed} broke {violation}\nLogs: {}\nRerun: BEDROCK_CRASH_SEED={seed} scripts/crash.sh volume",
            dir.display()
        ),
    }
}

/// #104 / B-63: a scale-out, an operator drain and removal, and a rolling restart of real processes under writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the release binaries and an S3 service: scripts/crash.sh operations"]
async fn operations_keep_every_invariant() {
    let options = bedrock_crash::Options::from_env();
    let (seed, dir) = (options.seed, options.dir.clone());
    match bedrock_crash::operations::run(options).await {
        Ok(outcome) => println!("CRASH operations seed={seed} {outcome:?}"),
        Err(violation) => panic!(
            "seed {seed} broke {violation}\nLogs: {}\nRerun: BEDROCK_CRASH_SEED={seed} scripts/crash.sh operations",
            dir.display()
        ),
    }
}

/// #84 / B-36: the CDN end to end in two regions, through relay, holder and process kills and cache damage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the release binaries and an S3 service: scripts/crash.sh cdn"]
async fn cdn_scenarios_pass_in_two_regions() {
    let options = bedrock_crash::Options::from_env();
    let (seed, dir) = (options.seed, options.dir.clone());
    match bedrock_crash::cdn::run(options).await {
        Ok(outcome) => println!("CRASH cdn seed={seed} {outcome:?}"),
        Err(violation) => panic!(
            "seed {seed} broke {violation}\nLogs: {}\nRerun: BEDROCK_CRASH_SEED={seed} scripts/crash.sh cdn",
            dir.display()
        ),
    }
}

/// #61 / B-29: customer KV through real Compute, Gateway, volume and KV processes, under kills.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the release binaries and an S3 service: scripts/crash.sh kv"]
async fn kv_serves_every_acknowledged_write_across_kills() {
    let options = bedrock_crash::Options::from_env();
    let (seed, dir) = (options.seed, options.dir.clone());
    match bedrock_crash::kv::run(options).await {
        Ok(outcome) => println!("CRASH kv seed={seed} {outcome:?}"),
        Err(violation) => panic!(
            "seed {seed} broke {violation}\nLogs: {}\nRerun: BEDROCK_CRASH_SEED={seed} scripts/crash.sh kv",
            dir.display()
        ),
    }
}

/// #100 / B-52: deploys of every shape served in two regions, through rollback, delete, a killed control plane and
/// relay and Quicksilver kills.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the release binaries, workerd and an S3 service: scripts/crash.sh deploy"]
async fn deploy_scenarios_pass_in_two_regions() {
    let options = bedrock_crash::Options::from_env();
    let (seed, dir) = (options.seed, options.dir.clone());
    match bedrock_crash::deploy::run(options).await {
        Ok(outcome) => println!("CRASH deploy seed={seed} {outcome:?}"),
        Err(violation) => panic!(
            "seed {seed} broke {violation}\nLogs: {}\nRerun: BEDROCK_CRASH_SEED={seed} scripts/crash.sh deploy",
            dir.display()
        ),
    }
}

/// #231 / E-07: real OS SIGKILL RocksDB crash test over real Volume Store/Service + ActorHost + SQLite/KV paths.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encryption_rocksdb_crash_and_tamper() {
    bedrock_crash::encryption::rocksdb_encryption_crash_and_tamper().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encryption_rocksdb_crash_and_tamper_child() {
    if std::env::var_os("BEDROCK_ENCRYPTION_CRASH_CHILD").is_some() {
        bedrock_crash::encryption::rocksdb_encryption_crash_child().await;
    }
}
