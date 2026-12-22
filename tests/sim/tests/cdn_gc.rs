//! #92 / B-44 acceptance over the real relay, API and CDN entry points, in one designated cell whose four `bedrock-cdn`
//! nodes collect garbage:
//!
//! - a released artifact leaves both its holders and, within the grace, S3, with its chunk manifest;
//! - one released by a deployment and retained by another during the grace is kept;
//! - a publish that uploads after a release keeps its versions of the artifact and its manifest when the old ones are
//!   collected, and retains them after;
//! - an artifact uploaded by a publish that has not written its ref keys yet is kept until it does;
//! - an orphan nothing ever retained leaves S3 only after the orphan grace, as does the manifest of a publish that died
//!   before its artifact;
//! - an idle retained artifact leaves both holders after the idle window and is served from S3 on the next request;
//! - an artifact that went idle stays out of every cache through a rolling restart of the holders;
//! - a publish that outlasts the grace, whose first upload is collected meanwhile, still ends with its artifact in S3;
//! - with a relay down, a release and a new retention still converge;
//! - a release while every collector is down is still collected within the grace of their restart, not the orphan
//!   grace;
//! - and every artifact still retained at the end is still in S3.
//!
//! Replay one seed with `BEDROCK_CDN_GC_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::sync::Arc;
use std::time::Duration;

use bedrock_cdn::CdnConfig;
use bedrock_cdn::artifact_storage::{Artifacts, Hash, Memory, Object, Origin};
use bedrock_cdn::artifact_transfer::Transfer;
use bedrock_cdn::gc::{self, GcConfig};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{File, Publisher, RETAIN_WITHIN, WriteApi, ref_key};
use bedrock_lib::client::Client;
use bedrock_lib::health::protection;
use bedrock_lib::health::storage::StorageHealth;
use bedrock_lib::relays::fresh::BOUND;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::storage::{StorageEngine, StorageResult};
use bedrock_lib::transport::Peers;
use bedrock_sim::harness;
use hyper::body::Bytes;
use madsim::runtime::Handle;
use madsim::task::NodeId;
use tokio::time::{Instant, sleep};

const API: &str = "10.0.7.1";
const S3: &str = "http://10.0.7.99:9000";
const RELAYS: [&str; 3] = ["10.0.7.11", "10.0.7.12", "10.0.7.13"];
const HOLDERS: [&str; 4] = ["10.0.7.21", "10.0.7.22", "10.0.7.23", "10.0.7.24"];
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const MEMBER_GRACE: Duration = Duration::from_secs(20);
const GRACE: Duration = Duration::from_secs(20);
const ORPHAN_GRACE: Duration = Duration::from_secs(400);
const IDLE: Duration = Duration::from_secs(60);
/// How long after a release its version must be gone: the grace, the freshness bound and a few passes.
const RECLAIMED: Duration =
    Duration::from_secs(GRACE.as_secs() + BOUND.as_secs() + 4 * gc::PASS.as_secs());

/// The shared bucket, whose every upload answers only after two graces: long enough for the collector to take it.
struct Slow(Arc<Memory>);

#[async_trait::async_trait]
impl Origin for Slow {
    async fn put(&self, hash: &Hash, size: u64, body: bedrock_lib::cdn::Body) -> StorageResult<()> {
        Origin::put(&*self.0, hash, size, body).await?;
        sleep(RECLAIMED * 2 + Duration::from_secs(10)).await;
        Ok(())
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        Origin::get(&*self.0, hash).await
    }
}

fn artifact(name: &str) -> Bytes {
    format!("artifact {name}").repeat(1000).into()
}

/// Writes (`PUT`) or deletes the ref key of `sha256` for `deployment` through the API, retried until it commits.
async fn reference(sha256: &Hash, deployment: &str, retain: bool) {
    let key = String::from_utf8(ref_key(sha256, deployment).unwrap()).unwrap();
    let path = format!("/v1/cdn/deployments/{key}");
    let method = if retain { "PUT" } else { "DELETE" };
    let idempotency = format!("cdn-gc-{method}-{key}");
    harness::until_some(
        &format!("{method} {key}"),
        Duration::from_secs(60),
        Duration::from_millis(200),
        || async {
            harness::http_send(
                &format!("{API}:7002"),
                method,
                &path,
                Some(TOKEN),
                Some(&idempotency),
                Vec::new(),
                Duration::from_secs(5),
            )
            .await
            .ok()
            .filter(|(status, _)| (200..300).contains(status))
            .map(|_| ())
        },
    )
    .await;
}

fn peer(ip: &str) -> bedrock_lib::replication::pb::Member {
    bedrock_lib::replication::pb::Member {
        node_id: ip.into(),
        address: format!("{ip}:7000"),
        ..Default::default()
    }
}

async fn scenario() -> Vec<String> {
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let namespaces = Arc::new(MemoryFactory::default());
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || namespaces.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|_| Box::pin(async { Ok(None) })),
    });
    let handle = Handle::current();
    harness::spawn("api", API, || {
        bedrock_api::run(harness::api(API, TOKEN, S3))
    });
    let mut relays = Vec::new();
    for ip in RELAYS {
        let relay = harness::spawn(ip, ip, move || {
            bedrock_relay::run(harness::cell_relay(
                ip,
                CELL,
                &[API],
                &RELAYS,
                TOKEN,
                MEMBER_GRACE,
            ))
        });
        relays.push(relay.id());
    }
    let mut holders = Vec::new();
    for (i, ip) in HOLDERS.iter().enumerate() {
        let name = format!("cdn-{}", i + 1);
        let config = CdnConfig {
            idle_window_s: IDLE.as_secs(),
            gc: Some(GcConfig {
                grace_s: GRACE.as_secs(),
                orphan_grace_s: ORPHAN_GRACE.as_secs(),
            }),
            ..CdnConfig::from(harness::service(&name, ip, CELL, &RELAYS, API, &["cdn"]))
        };
        let holder = harness::spawn(&name, ip, move || bedrock_cdn::run(config.clone()));
        holders.push(holder.id());
    }
    handle
        .create_node()
        .name("client")
        .ip("10.0.7.90".parse().unwrap())
        .build()
        .spawn(check(relays, holders))
        .await
        .unwrap()
}

struct Check {
    started: tokio::time::Instant,
    asker: Transfer,
    client: Client,
    s3: Arc<Memory>,
    trace: Vec<String>,
}

impl Check {
    /// The holders with a verified copy of `sha256`; a held-only ask reads no S3. Only a poll every holder answered
    /// counts: one that fails is retried, so an unreachable holder never counts as having evicted.
    async fn holders(&self, sha256: &Hash) -> usize {
        harness::until_some(
            "every holder answers",
            Duration::from_secs(60),
            Duration::from_millis(200),
            || async {
                let mut held = 0;
                for ip in HOLDERS {
                    match self.asker.held(&peer(ip), sha256, false).await {
                        Ok(Some(bytes)) => {
                            assert_eq!(Hash::of(&bytes), *sha256);
                            held += 1;
                        }
                        Ok(None) => {}
                        Err(_) => return None,
                    }
                }
                Some(held)
            },
        )
        .await
    }

    async fn held_by(&self, sha256: &Hash, want: usize, what: &str) {
        let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(180);
        while self.holders(sha256).await != want {
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "{what} within 180 s"
            );
            sleep(Duration::from_millis(500)).await;
        }
        self.note(what);
    }

    /// Waits for `sha256` and its manifest to have `want` versions each in S3, observed by `deadline`: a match seen after it fails too, so the
    /// caller polls this alongside any other wait.
    async fn versions_become(&self, sha256: &Hash, want: usize, deadline: Instant, what: &str) {
        loop {
            let matched = self.s3.versions(sha256) == [want; 2];
            assert!(
                bedrock_lib::monotonic_now() < deadline,
                "{what} by its deadline ({:?} late; {:?} versions)",
                bedrock_lib::monotonic_now() - deadline,
                self.s3.versions(sha256)
            );
            if matched {
                break;
            }
            sleep(Duration::from_millis(500)).await;
        }
        self.note(what);
    }

    fn note(&self, what: &str) {
        let at = self.started.elapsed().as_secs();
        println!("{at} s: {what}");
    }

    fn mark(&mut self, what: &str) {
        let at = self.started.elapsed().as_secs();
        self.trace.push(format!("{at} {what}"));
    }

    async fn read(&self, sha256: &Hash) -> Option<Bytes> {
        bedrock_lib::cdn::get_artifact(&self.client, sha256)
            .await
            .ok()
            .flatten()
    }
}

async fn check(relays: Vec<NodeId>, holders: Vec<NodeId>) -> Vec<String> {
    let admin = Admin::new();
    let peers = Arc::new(Peers::new(&admin));
    let mut check = Check {
        started: bedrock_lib::monotonic_now(),
        asker: Transfer::new(
            Arc::new(Artifacts::new(
                Arc::new(Memory::default()),
                Arc::new(Memory::default()),
                StorageHealth::new(&admin),
            )),
            peers.clone(),
            &protection::Metrics::new(&admin),
            &Default::default(),
        ),
        client: Client::new(
            &admin,
            peers,
            harness::addresses(&RELAYS, 7000),
            String::new(),
        ),
        s3: Memory::shared(),
        trace: Vec::new(),
    };
    let s3 = check.s3.clone();
    let [
        released,
        shared,
        raced,
        pending,
        orphan,
        idle,
        outage,
        late,
        cold,
        slow,
    ] = [
        "released", "shared", "raced", "pending", "orphan", "idle", "outage", "late", "cold",
        "slow",
    ]
    .map(|name| (name, Hash::of(&artifact(name))));
    // Publishes upload first (B-33). `pending` and `orphan` are uploaded and not retained yet.
    for (name, sha256) in [
        released, shared, raced, pending, orphan, idle, outage, cold, slow,
    ] {
        s3.put_bytes(&sha256, artifact(name)).await.unwrap();
    }
    // And a publish died after its manifest.
    let stranded = Hash::of(&artifact("stranded"));
    s3.put_manifest(&stranded);
    // Both are watched from here on, as the orphan grace ends long before the steps below do. The deadline leaves room
    // for a grace that the collectors' restart begins again.
    let uploaded = bedrock_lib::monotonic_now();
    let bucket = s3.clone();
    let orphans = tokio::spawn(async move {
        let versions = || (bucket.versions(&orphan.1), bucket.versions(&stranded));
        sleep(ORPHAN_GRACE - Duration::from_secs(5)).await;
        assert_eq!(
            versions(),
            ([1; 2], [0, 1]),
            "orphan deleted before its grace"
        );
        let within = Duration::from_secs(200);
        harness::until_ok("orphans swept", within, gc::PASS, || {
            versions() == ([0; 2], [0; 2])
        })
        .await;
        assert!(
            uploaded.elapsed() >= ORPHAN_GRACE + GRACE,
            "orphan swept without a grace"
        );
    });
    for (_, sha256) in [released, shared, raced, idle, outage, cold, slow] {
        reference(&sha256, "d1", true).await;
    }
    for (name, sha256) in [released, shared, raced, idle, outage, cold, slow] {
        check
            .held_by(&sha256, 2, &format!("{name} held by both owners"))
            .await;
    }
    check.mark("retained");

    // The idle artifact, alongside the releases: read once, it stays while in use, then leaves both holders; the next
    // request reads S3, and that read makes it in use again on both.
    let idling = async {
        assert_eq!(check.read(&idle.1).await, Some(artifact("idle")));
        let read = bedrock_lib::monotonic_now();
        sleep(IDLE - Duration::from_secs(5)).await;
        assert_eq!(
            check.holders(&idle.1).await,
            2,
            "idle left before its window"
        );
        check.held_by(&idle.1, 0, "idle evicted").await;
        assert!(read.elapsed() >= IDLE, "idle evicted within its window");
        assert_eq!(s3.versions(&idle.1), [1; 2], "an idle artifact stays in S3");
        assert_eq!(check.read(&idle.1).await, Some(artifact("idle")));
        check.held_by(&idle.1, 2, "idle in use again").await;
    };
    let releasing = async {
        // A release: both holders evict, and S3 drops it within the grace.
        reference(&released.1, "d1", false).await;
        let at = bedrock_lib::monotonic_now();
        tokio::join!(
            check.held_by(&released.1, 0, "released evicted"),
            check.versions_become(&released.1, 0, at + RECLAIMED, "released reclaimed"),
        );
        assert!(at.elapsed() >= GRACE, "released reclaimed before its grace");

        // Released by d1 and retained by d2 within the grace (a publish uploads, then writes its ref key): kept.
        reference(&shared.1, "d1", false).await;
        s3.put_bytes(&shared.1, artifact("shared")).await.unwrap();
        reference(&shared.1, "d2", true).await;
        // Released, then a publish that uploads after the release and writes its ref key only once the old version went.
        reference(&raced.1, "d1", false).await;
        let at = bedrock_lib::monotonic_now();
        check.held_by(&raced.1, 0, "raced evicted").await;
        sleep(2 * gc::PASS).await;
        s3.put_bytes(&raced.1, artifact("raced")).await.unwrap();
        assert_eq!(s3.versions(&raced.1), [2; 2]);
        let mut newer = Vec::new();
        for object in Object::of(raced.1) {
            newer.push((object, s3.head(&object).await.unwrap()));
        }
        check
            .versions_become(
                &raced.1,
                1,
                at + RECLAIMED,
                "raced: the released version alone is deleted",
            )
            .await;
        for (object, newer) in newer {
            assert_eq!(
                s3.head(&object).await.unwrap().unwrap().id,
                newer.unwrap().id,
                "{object} lost the version uploaded after its release"
            );
        }
        reference(&raced.1, "d2", true).await;
        check.held_by(&raced.1, 2, "raced retained again").await;
        assert_eq!(
            s3.versions(&shared.1),
            [2; 2],
            "shared lost a version it still needs"
        );
        check.held_by(&shared.1, 2, "shared still held").await;
    };
    tokio::join!(idling, releasing);
    check.mark("released reclaimed, re-retained kept, idle evicted and read from s3");

    // The in-progress publish writes its ref keys at last: its upload is still there.
    assert_eq!(
        s3.versions(&pending.1),
        [1; 2],
        "an in-progress publish lost its upload"
    );
    reference(&pending.1, "d3", true).await;
    check.held_by(&pending.1, 2, "pending retained").await;
    check.mark("pending kept");

    // Nothing ever read `cold`, so it is idle. A holder that restarts has lost what it knew of its uses: neither it nor its
    // peers fetch the artifact again.
    check.held_by(&cold.1, 0, "cold evicted").await;
    for node in &holders {
        Handle::current().kill(*node);
        sleep(Duration::from_secs(2)).await;
        Handle::current().restart(*node);
        // Longer than holders wait between asks, a quarter of the window.
        let until = bedrock_lib::monotonic_now() + IDLE / 3;
        while bedrock_lib::monotonic_now() < until {
            assert_eq!(check.holders(&cold.1).await, 0, "cold was fetched again");
            sleep(Duration::from_millis(500)).await;
        }
    }
    check.mark("cold stayed out through a rolling restart");

    // A publish uploads, then its artifact is released and collected before the publish writes its ref key.
    const { assert!(RECLAIMED.as_secs() > RETAIN_WITHIN.as_secs()) };
    let publisher = Publisher {
        origin: Arc::new(Slow(s3.clone())),
        bulks: Arc::new(WriteApi {
            addresses: vec![format!("{API}:7002")],
            token: TOKEN.into(),
            tls: None,
        }),
        bulk_max_bytes: 1 << 20,
    };
    let files = [File::new(None, "text/plain", artifact("slow"))];
    let (published, ()) = tokio::join!(publisher.publish("deployments", "d5", &files), async {
        sleep(Duration::from_secs(1)).await;
        assert_eq!(s3.versions(&slow.1), [2; 2]);
        reference(&slow.1, "d1", false).await;
        let at = bedrock_lib::monotonic_now();
        check
            .versions_become(&slow.1, 0, at + RECLAIMED * 2, "slow publish outlasted")
            .await;
    });
    published.unwrap();
    assert_eq!(
        s3.versions(&slow.1),
        [1; 2],
        "a slow publish lost its upload"
    );
    check.mark("slow publish kept its artifact");

    // A relay goes down; a release and a new retention still converge, before and after it returns.
    Handle::current().kill(relays[0]);
    reference(&outage.1, "d1", false).await;
    s3.put_bytes(&late.1, artifact("late")).await.unwrap();
    reference(&late.1, "d4", true).await;
    let released = bedrock_lib::monotonic_now();
    let converging = async {
        check
            .held_by(&outage.1, 0, "outage evicted with a relay down")
            .await;
        check
            .held_by(&late.1, 2, "late held with a relay down")
            .await;
        Handle::current().restart(relays[0]);
    };
    tokio::join!(
        converging,
        check.versions_become(&outage.1, 0, released + RECLAIMED * 2, "outage reclaimed"),
    );
    check.mark("converged after a relay failure");

    // Every collector goes down, the artifact is released meanwhile, and they restart well within the membership grace:
    // their stores still name it retained, so it is collected within the grace, long before the orphan grace.
    let restarted = ("restarted", Hash::of(&artifact("restarted")));
    s3.put_bytes(&restarted.1, artifact("restarted"))
        .await
        .unwrap();
    let uploaded = bedrock_lib::monotonic_now();
    reference(&restarted.1, "d1", true).await;
    check
        .held_by(&restarted.1, 2, "restarted held by both owners")
        .await;
    // A collector records a retention on its next pass; one retained and released between two passes is the orphan
    // sweep's.
    sleep(2 * gc::PASS).await;
    for node in &holders {
        Handle::current().kill(*node);
    }
    reference(&restarted.1, "d1", false).await;
    sleep(Duration::from_secs(5)).await;
    for node in &holders {
        Handle::current().restart(*node);
    }
    check
        .versions_become(
            &restarted.1,
            0,
            // Recorded once membership bootstrap gives the restarted nodes their directory: within the grace of that,
            // and well before the orphan sweep could take it.
            uploaded + ORPHAN_GRACE / 2,
            "restarted: released while down, reclaimed after the restart",
        )
        .await;
    check.mark("released while down, reclaimed within the grace");

    // The orphans, never retained, go once they are older than the orphan grace.
    orphans.await.unwrap();
    check.mark("orphans swept");

    // Nothing still retained left S3.
    for (name, sha256) in [shared, raced, pending, idle, late, cold, slow] {
        assert!(
            s3.versions(&sha256).iter().all(|versions| *versions >= 1),
            "{name} is retained and gone from S3"
        );
    }
    check.trace
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::spawn(move || harness::run(seed, scenario()))
        .join()
        .unwrap_or_else(|failure| {
            eprintln!(
                "Replay: BEDROCK_CDN_GC_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test cdn_gc -- --nocapture"
            );
            std::panic::resume_unwind(failure)
        })
}

#[test]
fn released_artifacts_are_collected_and_retained_ones_kept_per_seed() {
    let seeds = std::env::var("BEDROCK_CDN_GC_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 42]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("cdn_gc seed {seed}: {first:?}");
    }
}
