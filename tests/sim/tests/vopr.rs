//! #25 / B-23 Layer 2, after TigerBeetle's VOPR: one seed drives the real `bedrock-api`, `bedrock-relay`,
//! `bedrock-quicksilver`, `bedrock-cdn`, `bedrock-kv`, `bedrock-volume`, `bedrock-compute` and `bedrock-gateway` run
//! functions through storage, network and process faults while clients write and read, and the history checker tries to
//! catch an invariant breaking.
//!
//! The load writes Quicksilver and CDN keys through the API and reads them back through the shared client, and drives
//! customer KV through `bedrock-kv` ([`kv`], #77 / B-58). It publishes, reads, retrieves and releases CDN deployments
//! through the write API and `bedrock-cdn`, with faults in S3 and the artifact caches ([`cdn`], #85 / B-59). It deploys,
//! requests, rolls back and deletes Workers and their assets through the Gateway ([`deploy`], #101 / B-60). An observer follows `quicksilver/infrastructure` event by event
//! into the history, which so also knows the namespace records `bedrock-kv` commits there.
//!
//! Each run has two phases. Safety: faults run continuously. Liveness: faults stop and everything must converge within
//! [`LIVENESS_BOUND`]. The seed picks the fault classes and rates, leaving whole classes out so rare combinations come up
//! (swarm testing), and how the load arrives. The load itself is the same for every seed, because the point is to find
//! what breaks under real traffic, and long runs (`scripts/vopr.sh soak`) find what only appears over time. Adding to
//! either changes what every seed does: a seed reproduces a failure only at the commit and length that found it, so each
//! bug also gets a directed regression test.
//!
//! Replay one seed with `scripts/vopr.sh replay 42`, or sweep with `scripts/vopr.sh sweep 500`. Any seed that fails goes in
//! [`OPEN`]. `BEDROCK_VOPR_FAULTS=storage,rpc` restricts the classes a seed may pick.
#![cfg(madsim)]

#[path = "vopr/cdn.rs"]
mod cdn;
#[path = "vopr/deploy.rs"]
mod deploy;
#[path = "vopr/kv.rs"]
mod kv;

// B-61: allocation is a large share of a run. Memory figures from long runs are therefore mimalloc's, not glibc's.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::health::storage::listed;
use bedrock_lib::membership::{self, View};
use bedrock_lib::node::{
    ApiConfig, ConfigError, MembershipSettings, NodeConfig, RelayConfig, ReplaySettings,
    ServiceConfig, Tier,
};
use bedrock_lib::placement::{Directory, Owner, State, hash_of};
use bedrock_lib::relays::client::{Selection, Session, Target, applied_at, applied_ranges};
use bedrock_lib::relays::ranges::overlaps;
use bedrock_lib::replication::materialized::Retention;
use bedrock_lib::replication::pb;
use bedrock_lib::sim::{Hooks, install, install_artifacts};
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{
    Access, ArtifactAccess, ArtifactFault, ArtifactFaults, Bug, Disks, Fault, Faults, Fingerprint,
    Frozen, SimEngine, SimFactory, StoreAccess, StoreFault, StoreFaults,
};
use bedrock_lib::storage::{KeyRange, Snapshot, StorageEngine, l2_parts, l2_span};
use bedrock_lib::transport::Peers;
use bedrock_sim::harness;
use bedrock_sim::history::{
    Change, History, Key, OwnerState, Placement, Range, Stream, Value, Violation, check_coverage,
    check_handoff_by, check_held, check_routing, within,
};
use bedrock_sim::rpc;
use hyper::body::Bytes;
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::{Handle, NodeHandle, Runtime};
use madsim::task::NodeId;
use prost::Message;
use tokio::time::{Instant, sleep};

/// Seeds that still fail: the bugs left to fix. The check fails until this is empty. A failing seed goes here first, with what
/// it found and where the fix belongs, then moves to [`REGRESSIONS`] with its fix. A failure that turns out to be a harness
/// mistake is fixed in the harness, and its seed leaves the list.
const OPEN: &[(u64, &str)] = &[];

/// Representative seeds that found a product or harness bug, now fixed, under the bug and the directed regression test
/// that holds the fix without the seed. Harness changes move what a seed does, so that test is the lasting proof.
///
/// History the trimmed list (#182) no longer shows; each fix keeps its directed test:
/// - 279 and 427, fixed earlier, failed again under the KV load (#77 / B-58): an empty pushed set made owners forget
///   their ranges (`a_held_range_is_forgotten_only_once_the_view_confirms_the_drop`), and a leaving owner sealed past
///   the span it copied (`a_handoff_seals_only_the_span_it_copies`).
/// - Soak seeds 1 and 2 at `BEDROCK_VOPR_SECONDS=3600` were traced but never listed: seed 1 to
///   `a_repaired_actor_is_due_at_zero_until_a_newer_claim_lets_its_slot_vote`,
///   `a_writer_stops_for_a_slot_repaired_at_or_above_its_epoch`, `a_healing_range_is_no_rebalance_donor`,
///   `a_lagging_directory_is_unavailable_and_other_errors_pass_through`,
///   `a_growing_cell_writes_each_plan_from_its_last_start` and `a_repair_waits_for_routes_that_list_every_other_owner`;
///   seed 2 to `a_fence_from_its_own_reopen_does_not_stop_a_single_voter`.
/// - 90003 was traced only at `BEDROCK_VOPR_SECONDS=86400` (`only_the_relay_a_recovery_entered_needs_a_slot`). It
///   passes at 43200 with the fix; the full day was never rerun.
/// - Soak seed 1 (#219) and soak seed 9 (the #222 run) at `BEDROCK_VOPR_SECONDS=3600`, under the deployment load
///   (#101 / B-60).
const REGRESSIONS: &[(u64, &str)] = &[
    // relays/client (#219): a split turned an untrusted copy into an empty one that answered "absent" at revision 0, so a
    // Gateway answered 404 for an active Worker. `splitting_an_untrusted_copy_never_serves_a_kept_part_without_data`.
    (188, ALL),
    // cdn/artifact_storage (#222): a quarantined artifact cache was not rebuilt until the node restarted.
    // `a_quarantined_cache_is_rebuilt_without_a_restart`.
    (27, ALL),
    (219, ALL),
    (404, ALL),
    // relays.rs (#77 / B-58): recovery confirmed only at live head stalled slots under steady KV writes.
    // `a_recovery_under_steady_writes_is_confirmed_at_its_target`.
    (229, ALL),
    // volume/repair.rs (#77 / B-58): replacement repairs left unseen actors repaired on two slots.
    // `a_repair_from_two_unrepaired_slots_lets_unseen_actors_vote`.
    (92, ALL),
    // volume/store.rs (#77 / B-58): range marked repaired healed only once mark was lifted.
    // `a_range_marked_repaired_heals_only_once_the_mark_is_lifted`.
    (133, ALL),
    // volume/store (#85 / B-59): two bootstrap owners of a range whose first hold failed each forgot another range, and
    // that made their whole store untrusted. Each then repaired the never-held range with the other as a required
    // source, so the range had one holder and KV actors there no quorum. Trust is now per span.
    // `a_forgotten_range_leaves_a_never_held_range_trusted`.
    (16, ALL),
    // replication/writer (#85 / B-59): the writer reopened a namespace and lost the new handle too, so a late fence on the
    // first handle passed for another writer's. The namespace then refused every write while the API stayed ready.
    // `a_fence_from_its_own_reopen_does_not_stop_a_single_voter`.
    (161, ALL),
    // replication/quorum.rs (#169 / B-09b): failed write log write stopped writer without exiting.
    // `a_failed_write_log_write_stops_the_writer`.
    (5, ALL),
    // replication/writer.rs (#169 / B-09b): reopening a failed handle fenced an in-flight persist on a single voter.
    // `a_fence_from_its_own_reopen_does_not_stop_a_single_voter`.
    (154, ALL),
    // Convergence campaign must preserve a durable cell quorum.
    (198, ALL),
    // reconciliation/rebuild.rs: second corruption during rebuild stalled until repair timeout.
    // `storage_failing_again_abandons_a_blocked_rebuild_at_once`.
    (43, "corruption"),
    // replication/writer.rs: failed flush nobody retried blocked bootstraps.
    // `bootstrap_settles_a_failed_flush_without_a_later_commit`.
    (317, ALL),
    // relays/client.rs: damaged record stopped session startup before rebuild.
    // `a_damaged_engine_does_not_stop_the_session_starting`.
    (389, ALL),
    // relays/client.rs: revoke with unknown outcome kept trusting consumer over deleted data.
    // `a_revoke_with_an_unknown_outcome_stops_trusting_the_consumer`.
    (1593, ALL),
    // membership.rs: failed directory write let later writes land with no range at 0.
    // `a_failed_write_abandons_the_rest_of_its_services_plan`.
    (132, ALL),
    // relays/client.rs: failed split left progress on parts missed by later revoke.
    // `a_revoke_retires_progress_stored_for_part_of_the_range`.
    (182, ALL),
    // relays/client.rs: unreadable range had no consumer, so nothing dropped it after revoke.
    // `a_stored_range_without_a_consumer_is_dropped_where_the_set_no_longer_has_it`.
    (146, ALL),
    // relays/client.rs: split by unvalidated consumer left kept data unmarked across restart.
    // `splitting_unconfirmed_coverage_requires_the_kept_range_to_recover`.
    (186, ALL),
    // relays/ranges.rs: refused drop left stored whole beside followed part.
    // `a_stored_range_around_a_held_part_still_drops_the_rest`.
    (823, ALL),
    // relays/client.rs: read failure creating split part's consumer left kept parts unmarked.
    // `a_split_without_a_consumer_still_marks_what_it_keeps`.
    (158, ALL),
    // relays.rs: stream started past relay history kept reporting old head.
    // `a_stream_started_past_this_relays_history_moves_its_head_to_the_cursor`.
    (2718, ALL),
    // relays/client.rs: unknown split left trusted cursor on a part over replaced data.
    // `a_retried_split_retires_progress_an_earlier_attempt_left_on_a_part`.
    (7209, ALL),
    // relays.rs: lost recovery source after bootstrap before confirmation fell back to plain catch-up.
    // `a_bootstrap_still_unconfirmed_makes_the_next_source_a_full_recovery`.
    (36029, ALL),
    // transport.rs: cancelled wait on idle stream kept breaker probe.
    // `a_cancelled_call_gives_back_its_probe`.
    (10825, ALL),
    // reconciliation/rebuild.rs (#103 / B-62): range rebuild discarded range before restarted session had consumer.
    // `forgetting_a_range_removes_only_its_subscriptions_revisions`.
    (67, ALL),
    // reconciliation/rebuild.rs (#103 / B-62): narrowed quarantine left rest of held range unmarked after rebuild.
    // `forgetting_a_range_removes_only_its_subscriptions_revisions` (its `widen` step).
    (35, ALL),
    // health/scrub.rs (#103 / B-62): damaged revision stayed hidden after faults stopped.
    // `the_walk_reads_revisions_so_hidden_damage_there_quarantines`.
    (481, ALL),
    // health/storage.rs (#148 / S-20b): rebuild read of damaged quarantine listing re-quarantined before restore.
    // `a_damaged_quarantine_listing_does_not_stop_its_rebuild`.
    (163, ALL),
];

/// Seeds that never failed: a quick sample of every fault class.
const SAMPLE: &[(u64, &str)] = &[(1, ALL), (2, ALL), (3, ALL)];

/// What the check always runs.
const SEEDS: [&[(u64, &str)]; 3] = [OPEN, REGRESSIONS, SAMPLE];
const ALL: &str = "all";

const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const API: &str = "10.0.5.1";
const STALE_API: &str = "10.0.5.2";
/// The relays above the cell, between it and the API.
const REGION_RELAYS: [&str; 2] = ["10.0.5.61", "10.0.5.62"];
const RELAYS: [&str; 3] = ["10.0.5.11", "10.0.5.12", "10.0.5.13"];
/// More of each than replicas (3 for Quicksilver, 2 for the CDN), as a real cell has: nodes then differ in what they own, and ranges split and move.
const QUICKSILVERS: [&str; 4] = ["10.0.5.21", "10.0.5.22", "10.0.5.23", "10.0.5.24"];
const CDNS: [&str; 4] = ["10.0.5.31", "10.0.5.32", "10.0.5.33", "10.0.5.34"];
const KVS: [&str; 2] = ["10.0.5.41", "10.0.5.42"];
/// Customer KV's holders and slots (#77 / B-58): the namespace actors run on Compute, behind a cell Gateway, with their
/// three slots on the volume nodes of this one-cell DC, one more than a range's owners.
const VOLUMES: [&str; 4] = ["10.0.5.71", "10.0.5.72", "10.0.5.73", "10.0.5.74"];
const COMPUTES: [&str; 2] = ["10.0.5.81", "10.0.5.82"];
const GATEWAY: &str = "10.0.5.91";
/// The volume node [`Class::SlotLoss`] wipes.
const VOLUME_LOST: &str = "volume-4";
/// `bedrock-kv`'s management and customer REST port.
const KV_PORT: u16 = 7003;
const DC: &str = "eu-1";
const SUBSCRIBER: &str = "10.0.5.50";
const OBSERVER: &str = "10.0.5.51";
const CLIENT: &str = "10.0.5.52";

/// The workload's streams: every pushed dataset's namespaces.
const STREAMS: [(&str, &str); 2] = [("quicksilver", "infrastructure"), ("cdn", "deployments")];
/// Streams the external subscriber follows whole.
const FOLLOWED: [(&str, &str); 2] = [("quicksilver", "infrastructure"), ("cdn", "deployments")];
const GRACE: Duration = Duration::from_secs(5);
/// How long the safety phase runs unless `BEDROCK_VOPR_SECONDS` says otherwise.
const SAFETY: Duration = Duration::from_secs(60);
/// How often a long run says how far it has got.
const PROGRESS: Duration = Duration::from_secs(600);
/// The load every seed sends: all of [`STREAMS`], from this many writers, over this many keys.
const WRITERS: usize = 4;
const KEYS: u32 = 64;
const DELETES: f64 = 0.2;
/// Writes sent as one bulk of several keys (#76 / B-09c), and how many keys a bulk draws.
const BULKS: f64 = 0.1;
const BULK_KEYS: std::ops::RangeInclusive<usize> = 2..=8;
const PADDING: usize = 256;
const WRITE_SPACING_MS: std::ops::Range<u64> = 10..200;
/// How long everything has to converge after faults stop.
const LIVENESS_BOUND: Duration = Duration::from_secs(300);
// Damage is only found by the scrubber's walk, so a full pass of the largest process has to fit with room for the rebuild.
const _: () = assert!(bedrock_lib::health::scrub::pass(2).as_secs() * 2 < LIVENESS_BOUND.as_secs());
/// Events expire quickly, so cleanup and obsolete-cursor bootstraps happen during a run.
const EVENT_RETENTION_MS: u64 = 20_000;
/// Retry records expire within a soak, but only after a client's retries of one write have finished, or a retry would rightly
/// apply again. A client retries through an outage that can last until the liveness bound (seed 97 retried for 146 s
/// after the CDN load moved its schedule, #85 / B-59).
const RETRY_RETENTION_MS: u64 = 600_000;
const _: () = assert!(RETRY_RETENTION_MS >= 2 * LIVENESS_BOUND.as_secs() * 1000);
/// Replay history ages out during a run. The default windows outlast any run.
const REPLAY_WINDOW_MS: u64 = 30_000;
/// A process unready this long is restarted, as a supervisor would. A dataset that fails to open stays unready until then.
const SUPERVISOR_PATIENCE: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Storage,
    Corruption,
    Namespace,
    Rpc,
    Crash,
    LostTail,
    Partition,
    Pause,
    Fencing,
    /// A volume node loses its disk and comes back empty, so its slots repair before they vote (#77 / B-58).
    SlotLoss,
}

const CLASSES: [(&str, Class); 10] = [
    ("storage", Class::Storage),
    ("corruption", Class::Corruption),
    ("namespace", Class::Namespace),
    ("rpc", Class::Rpc),
    ("crash", Class::Crash),
    ("lost-tail", Class::LostTail),
    ("partition", Class::Partition),
    ("pause", Class::Pause),
    ("fencing", Class::Fencing),
    ("slot-loss", Class::SlotLoss),
];

/// A deliberate bug: its invariant must fire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Deliberate {
    Engine(Bug),
    LostFlush,
    /// Retry records never reach the store.
    LostRetries,
    /// Synthetic invalid directory observations proving the oracle detects planner failures.
    Rogue(Rogue),
    /// A process's disks stop answering for good.
    Wedged(&'static str),
    /// One answer of a request type is misreported to its checker, proving the checker reads it (#77 / B-58).
    Garble(Garble),
    /// S3 acknowledges artifact uploads it never stores (#85 / B-59).
    LostArtifact,
}

/// The request type whose answer [`Deliberate::Garble`] misreports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Garble {
    /// A bulk KV put's revision.
    KvPut,
    /// A bulk KV delete's revision.
    KvDelete,
    /// The key count a bulk KV write answers.
    KvCount,
    /// A present value of a single KV read.
    KvValue,
    /// A single KV read's key not found, reported as a value.
    KvNotFound,
    /// An absence in a bulk KV read.
    KvAbsence,
    /// A KV listing page.
    KvList,
    /// The title a namespace create answers.
    NamespaceCreate,
    /// The title a namespace read answers.
    NamespaceGet,
    /// A namespace listing.
    NamespaceList,
    /// The revision a namespace delete answers.
    NamespaceDelete,
    /// A write refused after its namespace's deletion, reported as accepted.
    Deleted,
    /// A read refused after its namespace's deletion, reported as answered.
    DeletedRead,
    /// A Quicksilver or CDN read's value, reported missing.
    Get,
    /// A CDN publish leaves out one file's path row (#85 / B-59).
    Publish,
    /// A CDN release leaves one path row and its ref key behind.
    Release,
    /// A CDN release deletes ref keys before path rows.
    Unreferenced,
    /// A CDN path row's value.
    Path,
    /// A retrieved artifact's bytes.
    Artifact,
    /// #85 / B-59: a retrieved artifact range arrives changed.
    Range,
    /// An owner's copy of a referenced artifact, once faults stop, reported missing.
    Held,
    /// Answers to artifact retrievals, once faults stop, reported failed.
    Served,
    /// #101 / B-60: one answer of a deployment request or control step, by its type.
    Deploy(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rogue {
    /// Removes the range at 0.
    Gap,
    /// Marks every owner of a range as still populating.
    Unready,
    /// Gives a range to a member with a dead disk.
    Unhealthy,
}

/// What a run may do; the seed picks within it.
#[derive(Debug, Clone, Default)]
struct Options {
    /// Fault classes a seed may pick from.
    allowed: BTreeSet<Class>,
    bug: Option<Deliberate>,
    /// Kill and restart every process once, mid-run.
    restart_all: bool,
    /// Damage a record once writes have stopped, so no write or delivery ever touches it again.
    cold_damage: bool,
}

impl Options {
    /// `names` is `all`, `none`, or a comma-separated list of [`CLASSES`].
    fn with_faults(names: &str) -> Self {
        let allowed = match names {
            ALL => CLASSES.iter().map(|(_, class)| *class).collect(),
            "none" => BTreeSet::new(),
            names => names
                .split(',')
                .map(|name| {
                    let found = CLASSES.iter().find(|(known, _)| *known == name);
                    found
                        .unwrap_or_else(|| panic!("unknown fault class {name}"))
                        .1
                })
                .collect(),
        };
        Options {
            allowed,
            ..Options::default()
        }
    }
}

/// How the fixed load arrives, which is all a seed decides about traffic: it never changes how much is sent or what kind.
/// New request types join the load for every seed, each with its own check in the history.
#[derive(Debug)]
struct Arrival {
    /// Chance that a write goes to the first two keys, concentrating overwrites and deletes.
    hot: f64,
    /// Writes sent back to back before a pause as long as they would otherwise have spaced out; 1 is steady.
    burst: u64,
}

impl Arrival {
    fn draw(rng: &mut impl Rng) -> Self {
        Arrival {
            hot: [0.0, 0.0, 0.5, 0.9][rng.gen_range(0..4)],
            burst: [1, 1, 5, 20][rng.gen_range(0..4)],
        }
    }

    fn stream(&self) -> Stream {
        let (dataset, namespace) = STREAMS[thread_rng().gen_range(0..STREAMS.len())];
        (dataset.to_owned(), namespace.to_owned())
    }

    fn key(&self) -> Key {
        let mut rng = thread_rng();
        let hot = rng.gen_bool(self.hot);
        key_of(rng.gen_range(0..if hot { 2 } else { KEYS }))
    }

    /// A value that names `operation`, so the checker can tell any two apart.
    fn value(&self, operation: &str) -> Value {
        let mut value = operation.as_bytes().to_vec();
        value.resize(value.len() + thread_rng().gen_range(0..=PADDING), b'.');
        value
    }

    /// The pause after write number `n`. Bursts keep the same average rate as steady traffic.
    fn pause(&self, n: u64) -> Option<Duration> {
        n.is_multiple_of(self.burst).then(|| {
            let spacing = thread_rng().gen_range(WRITE_SPACING_MS);
            Duration::from_millis(spacing * self.burst)
        })
    }
}

/// What this seed does: its fault classes, the rates of the per-call ones, how traffic arrives, and how long it runs.
#[derive(Debug)]
struct Profile {
    classes: BTreeSet<Class>,
    /// Chance that one storage, namespace or RPC call fails.
    rate: f64,
    arrival: Arrival,
    safety: Duration,
    /// Concurrent fault drivers.
    drivers: usize,
    replay_max_bytes: Option<u64>,
    /// What `bedrock-kv` does through liveness, proving nothing else waits for it.
    kv: Kv,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kv {
    Serving,
    Dead,
    /// Overloaded: it holds its connections and answers nothing.
    Stalled,
}

/// The safety phase's length.
fn safety() -> Duration {
    std::env::var("BEDROCK_VOPR_SECONDS").map_or(SAFETY, |seconds| {
        Duration::from_secs(seconds.parse().expect("BEDROCK_VOPR_SECONDS is a number"))
    })
}

impl Profile {
    fn draw(options: &Options) -> Self {
        let mut rng = thread_rng();
        Profile {
            classes: options
                .allowed
                .iter()
                .copied()
                .filter(|_| rng.gen_bool(0.6))
                .collect(),
            rate: [0.001, 0.01, 0.05][rng.gen_range(0..3)],
            arrival: Arrival::draw(&mut rng),
            safety: safety(),
            drivers: rng.gen_range(1..=3),
            replay_max_bytes: rng.gen_bool(0.5).then_some(16 * 1024),
            kv: [Kv::Serving, Kv::Dead, Kv::Stalled][rng.gen_range(0..3)],
        }
    }
}

/// The seed's fault policy, shared with the storage and RPC hooks.
struct Chaos {
    profile: Profile,
    /// Faults are on.
    active: AtomicBool,
    /// Faults injected per class, so a sweep shows it exercised what it claims to.
    injected: Mutex<BTreeMap<Class, u64>>,
    /// Every fault decision and write, which is what makes a replay comparison mean something.
    fingerprint: Fingerprint,
    /// The writer was told it is fenced and stays out of service until replaced.
    fenced: AtomicBool,
    cell: Mutex<Cell>,
}

/// Directory invariants checked on every committed relay event in namespace order. A sampled view can skip a member's
/// whole departure or recovery, so the independent observer retains exact cursors and refuses gaps.
#[derive(Default)]
struct Cell {
    members: BTreeMap<String, pb::Member>,
    directories: BTreeMap<String, Directory>,
    violation: Option<Violation>,
}

impl Cell {
    fn range(&mut self, dataset: &str, start: u64, owners: Option<Vec<Owner>>) {
        let directory = self.directories.entry(dataset.to_owned()).or_default();
        let before = placement(directory);
        match owners {
            Some(owners) => directory.insert(start, owners),
            None => directory.remove(&start),
        };
        // Volume ranges are placed but never streamed: the fault budget reads them, these checks do not apply.
        if dataset == bedrock_lib::datasets::capabilities::VOLUME {
            return;
        }
        let after = placement(directory);
        let sick = |member: &&pb::Member| member.unhealthy.iter().any(|d| d == dataset);
        let carries = |member: &&pb::Member| member.datasets.iter().any(|d| d == dataset);
        let members = || self.members.values();
        let id = |member: &pb::Member| member.node_id.clone();
        let unhealthy = members().filter(sick).map(id).collect();
        let quarantined = |owner: &str| {
            let member = members().find(|member| member.node_id == owner && carries(member));
            match member.map(|member| membership::quarantined(member, dataset)) {
                Some(None) => Vec::new(),
                Some(Some(spans)) if !spans.is_empty() => spans,
                // Gone, not carrying the dataset, or quarantined whole.
                _ => vec![(0, 0)],
            }
        };
        let checked = check_coverage(&after)
            .and_then(|()| check_handoff_by(&before, &after, quarantined))
            .and_then(|()| check_routing(&before, &after, &unhealthy));
        if let Err(violation) = checked {
            self.violation.get_or_insert(violation);
        }
    }
}

impl Chaos {
    fn on(&self, class: Class) -> bool {
        self.active.load(Ordering::SeqCst) && self.profile.classes.contains(&class)
    }

    /// Whether to inject a `class` fault into this call, drawn at the seed's rate.
    fn strikes(&self, class: Class) -> bool {
        let struck = self.on(class) && thread_rng().gen_bool(self.profile.rate);
        if struck {
            self.count(class);
        }
        struck
    }

    fn count(&self, class: Class) {
        *self.injected.lock().unwrap().entry(class).or_default() += 1;
    }
}

fn storage_faults(chaos: &Arc<Chaos>) -> Faults {
    let chaos = chaos.clone();
    Arc::new(move |access| {
        let fault = chaos.strikes(Class::Storage).then(|| {
            let mut rng = thread_rng();
            match (access, rng.gen_range(0..3)) {
                (Access::Read, 0) => Fault::PartialScan(rng.gen_range(0..4)),
                (Access::Write, 0) => Fault::Ambiguous,
                (_, 1) => Fault::Unavailable,
                _ => Fault::Io,
            }
        });
        chaos.fingerprint.mix((access, fault));
        fault
    })
}

fn store_faults(chaos: &Arc<Chaos>, bug: Option<Deliberate>) -> StoreFaults {
    let chaos = chaos.clone();
    Arc::new(move |access| {
        match (bug, access) {
            (Some(Deliberate::LostFlush), StoreAccess::Flush) => {
                return Some(StoreFault::LostFlush);
            }
            (Some(Deliberate::LostRetries), StoreAccess::Write) => {
                return Some(StoreFault::DropRetries);
            }
            _ => {}
        }
        let fault = chaos.strikes(Class::Namespace).then(|| {
            let mut rng = thread_rng();
            let conditional = matches!(access, StoreAccess::Write | StoreAccess::Flush);
            match rng.gen_range(0..if conditional { 4 } else { 3 }) {
                0 => StoreFault::Ambiguous,
                1 => StoreFault::Unavailable,
                2 => StoreFault::Delay(Duration::from_millis(rng.gen_range(10..3_000))),
                _ => {
                    chaos.fenced.store(true, Ordering::SeqCst);
                    StoreFault::Fenced {
                        landed: rng.gen_bool(0.5),
                    }
                }
            }
        });
        chaos.fingerprint.mix((access, fault));
        fault
    })
}

/// Checks every committed membership transition through the public relay stream, in namespace order.
/// The observer is outside the fault driver; losing history is an explicit harness failure, never a skipped check.
async fn watch_membership(chaos: Arc<Chaos>, peers: Arc<Peers>) {
    let next = ["quicksilver", "cdn", "kv", "volume"]
        .into_iter()
        .map(|service| (format!("{service}.{CELL}"), 1))
        .collect();
    let observe = |event| observe_membership(&chaos, event);
    let lost = follow(
        peers,
        "membership",
        next,
        "MembershipHistory",
        observe,
        |_, _| false,
    )
    .await;
    chaos.cell.lock().unwrap().violation.get_or_insert(lost);
}

/// Feeds every event `quicksilver/infrastructure` commits into the history, so it also knows the namespace records
/// `bedrock-kv` writes there, which no client of the harness can name after a lost reply (#77 / B-58). Events expire
/// after [`EVENT_RETENTION_MS`], so a follower that falls that far behind is bootstrapped, as any subscriber is.
async fn watch_infrastructure(run: Arc<Run>, peers: Arc<Peers>) {
    let stream: Stream = ("quicksilver".into(), "infrastructure".into());
    let next = BTreeMap::from([(stream.1.clone(), 1)]);
    let observe = |event: pb::Event| {
        let changes: Vec<Change> = if event.changes.is_empty() {
            vec![(event.key, event.value)]
        } else {
            event
                .changes
                .into_iter()
                .map(|c| (c.key, c.value))
                .collect()
        };
        let committed = run
            .history
            .lock()
            .unwrap()
            .committed(&stream, event.sequence, &changes);
        run.check(committed);
    };
    let absorb = |boundary, snapshot| {
        run.bootstrapped(boundary, snapshot);
        true
    };
    let lost = follow(peers, "quicksilver", next, "HistoryKept", observe, absorb).await;
    run.check(Err(lost));
}

/// Follows `next`'s namespaces of `dataset` from their cursors through the cell relays, handing `observe` every
/// committed event in sequence order. A bootstrap's boundary and live keys go to `absorb`, which says whether the
/// follower may take one. Returns only when history is lost, named `invariant`: a gap, or a bootstrap it may not take.
async fn follow(
    peers: Arc<Peers>,
    dataset: &'static str,
    mut next: BTreeMap<String, u64>,
    invariant: &'static str,
    observe: impl Fn(pb::Event),
    absorb: impl Fn(u64, BTreeMap<Key, Value>) -> bool,
) -> Violation {
    let lost = |detail: String| Violation { invariant, detail };
    loop {
        for address in relay_addresses() {
            let attempt = async {
                let (tx, rx) = tokio::sync::mpsc::channel(32);
                tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Hello(pb::Hello {
                    version: 1, tier: 0, member: None, moved: false, ..Default::default()
                })) }).await.unwrap();
                let channel = peers.channel(&address, bedrock_lib::transport::Class::Control)
                    .map_err(|error| tonic::Status::unavailable(error.to_string()))?;
                let mut client = pb::relay_client::RelayClient::new(channel);
                let mut frames = client.session(tokio_stream::wrappers::ReceiverStream::new(rx)).await?.into_inner();
                for (n, (namespace, from)) in next.iter().enumerate() {
                    tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Follow(pb::Follow {
                        dataset: dataset.into(), namespace: namespace.clone(), from: *from,
                        follow: n as u64 + 1, ..Default::default()
                    })) }).await.map_err(|_| tonic::Status::unavailable("observer requests closed"))?;
                }
                let mut progress = tokio::time::interval(bedrock_lib::relays::PROGRESS);
                let mut snapshot: Option<(u64, BTreeMap<Key, Value>)> = None;
                loop {
                    let frame = tokio::select! {
                        biased;
                        _ = progress.tick() => {
                            tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Progress(true)) })
                                .await.map_err(|_| tonic::Status::unavailable("observer requests closed"))?;
                            continue;
                        }
                        frame = tokio::time::timeout(bedrock_lib::relays::IDLE, frames.message()) =>
                            frame.map_err(|_| tonic::Status::deadline_exceeded("observer idle"))??,
                    }.ok_or_else(|| tonic::Status::unavailable("observer closed"))?;
                    match frame.kind {
                        Some(pb::relay_frame::Kind::Delivery(delivery)) => {
                            let cursor = next.get_mut(&delivery.namespace).expect("a followed namespace");
                            if delivery.from != *cursor {
                                return Ok(lost(format!("{dataset}/{} delivered from {}, not {cursor}", delivery.namespace, delivery.from)));
                            }
                            for bytes in delivery.events {
                                let event = pb::Event::decode(bytes).expect("an event");
                                assert_eq!(event.dataset, dataset);
                                assert_eq!(event.namespace, delivery.namespace);
                                if event.sequence != *cursor {
                                    return Ok(lost(format!("{dataset}/{} skipped to {}, not {cursor}", delivery.namespace, event.sequence)));
                                }
                                observe(event);
                                *cursor += 1;
                            }
                            if *cursor != delivery.through + 1 {
                                return Ok(lost(format!("{dataset}/{} delivered through {} without its events", delivery.namespace, delivery.through)));
                            }
                            tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                                dataset: delivery.dataset, namespace: delivery.namespace,
                                applied: delivery.through, span: None,
                            })) }).await.map_err(|_| tonic::Status::unavailable("observer requests closed"))?;
                        }
                        Some(pb::relay_frame::Kind::Bootstrap(bootstrap)) => {
                            if bootstrap.begin {
                                snapshot = Some((bootstrap.boundary, BTreeMap::new()));
                            }
                            let Some((boundary, entries)) = snapshot.as_mut() else {
                                return Ok(lost(format!("{dataset}/{} bootstrapped without a beginning", bootstrap.namespace)));
                            };
                            entries.extend(bootstrap.entries.into_iter().map(|e| (e.key, e.value)));
                            if !bootstrap.end {
                                continue;
                            }
                            let boundary = *boundary;
                            if !absorb(boundary, snapshot.take().unwrap().1) {
                                return Ok(lost(format!("{dataset}/{} needed a bootstrap: committed history was lost", bootstrap.namespace)));
                            }
                            *next.get_mut(&bootstrap.namespace).expect("a followed namespace") = boundary + 1;
                            tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                                dataset: bootstrap.dataset, namespace: bootstrap.namespace,
                                applied: boundary, span: None,
                            })) }).await.map_err(|_| tonic::Status::unavailable("observer requests closed"))?;
                        }
                        Some(pb::relay_frame::Kind::Error(error)) => return Err(tonic::Status::new(
                            tonic::Code::from_i32(error.code as i32), error.detail)),
                        _ => {}
                    }
                }
            }.await;
            if let Ok(lost) = attempt {
                return lost;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
}

fn observe_membership(chaos: &Chaos, event: pb::Event) {
    use pb::range::owner::State as Pb;
    let id = String::from_utf8(event.key).expect("membership key");
    let value = event.value;
    let mut cell = chaos.cell.lock().unwrap();
    if let Some(range) = id.strip_prefix("range/") {
        let (dataset, start) = range.rsplit_once('/').expect("a directory key");
        let start = u64::from_str_radix(start, 16).expect("a directory key");
        let owners = value.map(|value| {
            let range = pb::Range::decode(value.as_slice()).expect("a directory record");
            range
                .owners
                .into_iter()
                .map(|owner| Owner {
                    state: match Pb::try_from(owner.state) {
                        Ok(Pb::Ready) => State::Ready,
                        Ok(Pb::Leaving) => State::Leaving,
                        _ => State::Populating,
                    },
                    node: owner.node_id,
                })
                .collect()
        });
        cell.range(dataset, start, owners);
    } else if !id.starts_with("drain/") {
        if let Some(value) = value {
            cell.members.insert(
                id,
                pb::Member::decode(value.as_slice()).expect("a member record"),
            );
        } else {
            cell.members.remove(&id);
        }
    }
}
/// A copy of one stream's selected keys, sampled during the run and checked against the finished history.
struct Sample {
    node: String,
    stream: Stream,
    revision: u64,
    span: Option<Range>,
    held: BTreeMap<Key, Value>,
}

impl Sample {
    fn check(&self, history: &History) -> Result<(), Violation> {
        let (dataset, namespace) = &self.stream;
        let selected = |key: &[u8]| {
            self.span
                .is_none_or(|span| within(span, hash_of(dataset, namespace, key)))
        };
        let located = |mut violation: Violation| {
            violation.detail = format!("{}: {}", self.node, violation.detail);
            violation
        };
        history
            .check_copy(&self.stream, self.revision, selected, &self.held)
            .map_err(located)?;
        // A read at this copy's revision proves values and absence alike.
        for n in 0..KEYS {
            let key = key_of(n);
            if selected(&key) {
                let observed = self.held.get(&key).map(Vec::as_slice);
                history
                    .check_read(&self.stream, self.revision, self.revision, &key, observed)
                    .map_err(located)?;
            }
        }
        Ok(())
    }
}

fn key_of(n: u32) -> Key {
    format!("k{n:02}").into_bytes()
}

/// The membership views the observer keeps, one per service.
struct Views {
    quicksilver: Arc<View>,
    cdn: Arc<View>,
    kv: Arc<View>,
}

impl Views {
    fn of(&self, dataset: &str) -> &View {
        match dataset {
            "cdn" => &self.cdn,
            _ => &self.quicksilver,
        }
    }
}

struct Run {
    chaos: Arc<Chaos>,
    disks: Arc<Disks>,
    store: SimFactory,
    writing: AtomicBool,
    writers: AtomicUsize,
    history: Mutex<History>,
    samples: Mutex<Vec<Sample>>,
    failure: Mutex<Option<Violation>>,
    /// Every recorded event, hashed as it happens: a long run would otherwise hold them all.
    trace: Fingerprint,
    /// The last events besides acknowledgements, for a failure's report.
    recent: Mutex<VecDeque<(u128, String)>>,
    started: Instant,
    /// Processes that exited with an error, waiting for the supervisor.
    exited: Mutex<BTreeSet<String>>,
    /// Processes a fault driver is working on.
    busy: Mutex<BTreeSet<String>>,
    views: Mutex<Option<Arc<Views>>>,
    /// The second API process of the stale-publisher fault, once started.
    stale: Mutex<Option<NodeHandle>>,
    /// The latest acknowledged write, which a client can always send again.
    last_ack: Mutex<Option<Acknowledged>>,
    /// Served answers waiting for the history to know their revision, as [`Sample`]s do.
    pending: Mutex<Vec<Pending>>,
    /// The customer-KV load (#77 / B-58).
    kv: kv::Load,
    /// The CDN load (#85 / B-59).
    cdn: cdn::Load,
    /// The deploy load (#101 / B-60).
    deploy: deploy::Load,
    /// S3's artifacts and the CDN nodes' caches.
    artifacts: Arc<cdn::Artifacts>,
    bug: Option<Deliberate>,
    writes: Mutex<Writes>,
    sim_provider: Arc<bedrock_lib::crypto::sim::SimKeyProvider>,
    providers: Arc<bedrock_lib::crypto::RegionKeyProviders>,
}

/// Client writes not acknowledged yet, and the ones a bootstrap of `quicksilver/infrastructure` waits for: any of them may
/// sit in the gap it skipped, and only their acknowledgements say where (#77 / B-58).
#[derive(Default)]
struct Writes {
    next: u64,
    open: BTreeSet<u64>,
    awaited: BTreeSet<u64>,
}

/// One client write until it is acknowledged or given up.
struct Write<'a> {
    run: &'a Run,
    id: u64,
}

impl Drop for Write<'_> {
    fn drop(&mut self) {
        let settled = {
            let mut writes = self.run.writes.lock().unwrap();
            writes.open.remove(&self.id);
            writes.awaited.remove(&self.id) && writes.awaited.is_empty()
        };
        if settled {
            self.run.settle();
        }
    }
}

/// A check of one served answer, run once the history knows `stream` through `revision`.
struct Pending {
    stream: Stream,
    revision: u64,
    check: Check,
}

type Check = Box<dyn FnOnce(&History) -> Result<(), Violation> + Send>;

type Acknowledged = (Stream, String, Vec<Change>);

impl Run {
    /// Starts tracking a client write; hold it until the write is acknowledged.
    fn write(&self) -> Write<'_> {
        let mut writes = self.writes.lock().unwrap();
        writes.next += 1;
        let id = writes.next;
        writes.open.insert(id);
        Write { run: self, id }
    }

    /// Takes a bootstrap of `quicksilver/infrastructure` into the history; it settles once every write open now is done.
    fn bootstrapped(&self, boundary: u64, snapshot: BTreeMap<Key, Value>) {
        let stream = kv::infrastructure();
        let bootstrapped = self
            .history
            .lock()
            .unwrap()
            .bootstrapped(&stream, boundary, snapshot);
        self.record(format!("follower bootstrapped at {boundary}"));
        self.check(bootstrapped);
        let settled = {
            let mut writes = self.writes.lock().unwrap();
            let open = writes.open.clone();
            writes.awaited.extend(open);
            writes.awaited.is_empty()
        };
        if settled {
            self.settle();
        }
    }

    fn settle(&self) {
        let settled = self.history.lock().unwrap().settle(&kv::infrastructure());
        self.check(settled);
    }

    fn record(&self, event: String) {
        self.trace.mix(&event);
        if !event.starts_with("ack ") {
            let mut recent = self.recent.lock().unwrap();
            if recent.len() == 25 {
                recent.pop_front();
            }
            recent.push_back((self.started.elapsed().as_nanos(), event));
        }
    }

    /// Keeps the first violation, which ends the run.
    fn check(&self, result: Result<(), Violation>) {
        if let Err(violation) = result {
            self.failure.lock().unwrap().get_or_insert(violation);
        }
    }

    fn failed(&self) -> bool {
        self.failure.lock().unwrap().is_some()
    }

    fn views(&self) -> Option<Arc<Views>> {
        self.views.lock().unwrap().clone()
    }

    /// Checks an answer served from `stream` at `revision` once the history can explain it.
    fn pend(&self, stream: &Stream, revision: u64, check: Check) {
        self.pending.lock().unwrap().push(Pending {
            stream: stream.clone(),
            revision,
            check,
        });
    }

    /// Whether `garble` is this run's deliberate bug.
    fn garbles(&self, garble: Garble) -> bool {
        self.bug == Some(Deliberate::Garble(garble))
    }
}

fn data_dir(name: &str) -> PathBuf {
    format!("/data/{name}").into()
}

fn node(name: &str, ip: &str) -> NodeConfig {
    let mut cfg = harness::node(name, ip, CELL);
    cfg.location.dc = DC.into();
    cfg.data_dir = data_dir(name);
    cfg
}

fn api(name: &str, ip: &str) -> ApiConfig {
    let mut cfg = harness::api(ip, TOKEN, "http://10.0.5.99:9000");
    cfg.node = node(name, ip);
    // A run writes a few thousand entries: the default cutoff would never truncate, so the log would replay every
    // namespace flush and a lost one would go unseen (#77 / B-58).
    cfg.raft = bedrock_lib::node::RaftConfig {
        settings: bedrock_lib::replication::writer::Settings {
            truncate_entries: 64,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.retention = Retention {
        event_retention_ms: EVENT_RETENTION_MS,
        retry_retention_ms: RETRY_RETENTION_MS,
    };
    cfg
}

fn relay(name: &str, ip: &str, replay_max_bytes: Option<u64>) -> RelayConfig {
    RelayConfig {
        node: node(name, ip),
        tier: Tier::Cell,
        upstreams: REGION_RELAYS.map(|ip| format!("{ip}:7000")).to_vec(),
        replay_peers: RELAYS
            .iter()
            .filter(|peer| **peer != ip)
            .map(|peer| format!("{peer}:7000"))
            .collect(),
        replay: ReplaySettings {
            max_bytes: replay_max_bytes,
            window_ms: Some(REPLAY_WINDOW_MS),
            ..ReplaySettings::default()
        },
        membership: Some(MembershipSettings {
            voter_ids: RELAYS
                .iter()
                .enumerate()
                .map(|(id, peer)| (format!("{peer}:7000"), format!("relay-{}", id + 1)))
                .collect(),
            bootstrap: true,
            grace_ms: GRACE.as_millis() as u64,
            replicas: Default::default(),
            max_moving: Default::default(),
        }),
        write_token: Some(TOKEN.into()),
    }
}

fn region_relay(name: &str, ip: &str, replay_max_bytes: Option<u64>) -> RelayConfig {
    RelayConfig {
        node: node(name, ip),
        tier: Tier::Region,
        upstreams: vec![format!("{API}:7000")],
        replay_peers: REGION_RELAYS
            .iter()
            .filter(|peer| **peer != ip)
            .map(|peer| format!("{peer}:7000"))
            .collect(),
        replay: ReplaySettings {
            max_bytes: replay_max_bytes,
            window_ms: Some(REPLAY_WINDOW_MS),
            ..ReplaySettings::default()
        },
        membership: None,
        write_token: None,
    }
}

fn relay_addresses() -> Vec<String> {
    harness::addresses(&RELAYS, 7000)
}

fn service(name: &str, ip: &str, datasets: &[&str]) -> ServiceConfig {
    let mut cfg = harness::service(name, ip, CELL, &RELAYS, API, datasets);
    cfg.node.location.dc = DC.into();
    cfg.node.data_dir = data_dir(name);
    cfg
}

/// A process the fault drivers may hit.
#[derive(Clone)]
struct Process {
    name: String,
    ip: String,
    id: NodeId,
    dir: PathBuf,
    /// Datasets it stores in hash ranges.
    datasets: &'static [&'static str],
    /// Whether it has an admin endpoint and a health manager, so damage gets noticed and rebuilt.
    probed: bool,
}

/// Starts a process that reports an error exit to the supervisor, instead of failing the run.
fn spawn<F>(
    run: &Arc<Run>,
    name: &str,
    ip: &str,
    start: impl Fn() -> F + Send + Sync + 'static,
) -> NodeId
where
    F: Future<Output = Result<(), ConfigError>> + 'static,
{
    let (run, owned) = (run.clone(), name.to_owned());
    let node = Arc::new(std::sync::OnceLock::new());
    let id = node.clone();
    let built = Handle::current()
        .create_node()
        .name(name)
        .ip(ip.parse().unwrap())
        .init(move || {
            let (run, owned, running, id) =
                (run.clone(), owned.clone(), Box::pin(start()), id.clone());
            async move {
                if let Err(error) = running.await {
                    run.record(format!("{owned} exited: {error}"));
                    run.exited.lock().unwrap().insert(owned);
                    // An exited process keeps no tasks running, such as a writer still persisting (#77 / B-58).
                    Handle::current().kill(*id.get().expect("the node was built"));
                }
            }
        })
        .build()
        .id();
    node.set(built).unwrap();
    built
}

fn start_cluster(run: &Arc<Run>) -> Vec<Process> {
    let mut processes = Vec::new();
    let mut add = |name: String, ip: &str, datasets, probed, id: NodeId| {
        processes.push(Process {
            dir: data_dir(&name),
            name,
            ip: ip.to_owned(),
            id,
            datasets,
            probed,
        });
    };
    let config = api("api", API);
    let id = spawn(run, "api", API, move || bedrock_api::run(config.clone()));
    add("api".into(), API, &[], true, id);
    for (i, ip) in REGION_RELAYS.iter().enumerate() {
        let name = format!("region-{}", i + 1);
        let config = region_relay(&name, ip, run.chaos.profile.replay_max_bytes);
        let id = spawn(run, &name, ip, move || bedrock_relay::run(config.clone()));
        add(name, ip, &[], true, id);
    }
    for (i, ip) in RELAYS.iter().enumerate() {
        let name = format!("relay-{}", i + 1);
        let config = relay(&name, ip, run.chaos.profile.replay_max_bytes);
        let id = spawn(run, &name, ip, move || bedrock_relay::run(config.clone()));
        add(name, ip, &[], true, id);
    }
    for (i, ip) in QUICKSILVERS.iter().enumerate() {
        let name = format!("quicksilver-{}", i + 1);
        let config = service(&name, ip, &["quicksilver"]);
        let id = spawn(run, &name, ip, move || {
            bedrock_quicksilver::run(config.clone())
        });
        add(name, ip, &["quicksilver"], true, id);
    }
    for (i, ip) in CDNS.iter().enumerate() {
        let name = format!("cdn-{}", i + 1);
        let config = service(&name, ip, &["cdn"]);
        let id = spawn(run, &name, ip, move || bedrock_cdn::run(config.clone()));
        add(name, ip, &["cdn"], true, id);
    }
    for (i, ip) in KVS.iter().enumerate() {
        let name = format!("kv-{}", i + 1);
        let mut service = service(&name, ip, &[]);
        // A 1 MiB budget gives each namespace a 64 KiB share of the value cache, which the load's values outgrow.
        service.node.budget.memory_mb = Some(1);
        let config = bedrock_kv::KvConfig {
            manage_listen: Some(format!("{ip}:{KV_PORT}").parse().unwrap()),
            write_token: Some(TOKEN.into()),
            ..service.into()
        };
        let id = spawn(run, &name, ip, move || bedrock_kv::run(config.clone()));
        add(name, ip, &[], true, id);
    }
    for (i, ip) in VOLUMES.iter().enumerate() {
        let name = format!("volume-{}", i + 1);
        let config = bedrock_volume::VolumeConfig {
            service: service(&name, ip, &[]),
            s3: None,
            sibling_relays: BTreeMap::new(),
            cache_mb: 64,
        };
        let id = spawn(run, &name, ip, move || bedrock_volume::run(config.clone()));
        add(name, ip, &[], true, id);
    }
    for (i, ip) in COMPUTES.iter().enumerate() {
        let name = format!("compute-{}", i + 1);
        let config = bedrock_compute::ComputeConfig {
            node: node(&name, ip),
            relays: relay_addresses(),
            sockets: Default::default(),
            sibling_relays: BTreeMap::new(),
            workerd: None,
            compiled: None,
            crypto: bedrock_lib::crypto::CryptoConfig::from_providers(run.providers.clone()),
            analytics: None,
            tenant_resolver: None,
        };
        let id = spawn(run, &name, ip, move || {
            bedrock_compute::run_with_workers(config.clone(), deploy::workers())
        });
        add(name, ip, &[], true, id);
    }
    let config = bedrock_gateway::GatewayConfig {
        node: node("gateway", GATEWAY),
        relays: relay_addresses(),
        internal_limit: bedrock_gateway::INTERNAL_LIMIT,
        public_listen: format!("{GATEWAY}:7080").parse().unwrap(),
        public_limit: bedrock_gateway::PUBLIC_LIMIT,
        rate_limits: Vec::new(),
        actor_cache: bedrock_gateway::actors::CACHE,
        sockets: Default::default(),
        deployments_domain: Some(deploy::DOMAIN.into()),
        asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
        api_host: None,
        api: Vec::new(),
        write_token: None,
    };
    let id = spawn(run, "gateway", GATEWAY, move || {
        bedrock_gateway::run(config.clone())
    });
    add("gateway".into(), GATEWAY, &[], true, id);
    add("subscriber".into(), SUBSCRIBER, &[], false, subscriber(run));
    processes
}

fn followed_prefix(namespace: &str) -> Vec<u8> {
    format!("sub/{namespace}/").into_bytes()
}

/// The external subscriber: whole namespaces followed through the relays, resuming from its own disk.
fn subscriber(run: &Arc<Run>) -> NodeId {
    let disks = run.disks.clone();
    spawn(run, "subscriber", SUBSCRIBER, move || {
        let disks = disks.clone();
        async move {
            let engine = disks.open(&data_dir("subscriber"), "subscribed");
            let targets = FOLLOWED
                .iter()
                .map(|(dataset, namespace)| Target {
                    selection: Selection {
                        dataset: (*dataset).into(),
                        namespace: (*namespace).into(),
                    },
                    engine: engine.clone(),
                    prefix: followed_prefix(namespace),
                    span: None,
                })
                .collect();
            let peers = Arc::new(Peers::new(&Admin::new()));
            let session = Session::start(peers, relay_addresses(), targets)
                .map_err(|error| ConfigError(error.to_string()))?;
            // Runs until killed; the session task does the work.
            std::future::pending::<()>().await;
            drop(session);
            Ok(())
        }
    })
}

/// Keeps membership views for the checkers, as an operator's dashboard would.
fn start_observer(run: &Arc<Run>) {
    let run = run.clone();
    let node = Handle::current()
        .create_node()
        .name("observer")
        .ip(OBSERVER.parse().unwrap())
        .build();
    node.spawn(async move {
        let (quicksilver, quicksilver_target) = View::new("quicksilver", CELL);
        let (cdn, cdn_target) = View::new("cdn", CELL);
        let (kv, kv_target) = View::new("kv", CELL);
        let views = Arc::new(Views {
            quicksilver: Arc::new(quicksilver),
            cdn: Arc::new(cdn),
            kv: Arc::new(kv),
        });
        *run.views.lock().unwrap() = Some(views.clone());
        let peers = Arc::new(Peers::new(&Admin::new()));
        let targets = vec![quicksilver_target, cdn_target, kv_target];
        let session = Session::start(peers.clone(), relay_addresses(), targets).unwrap();
        tokio::spawn(watch_membership(run.chaos.clone(), peers.clone()));
        tokio::spawn(watch_infrastructure(run.clone(), peers.clone()));
        loop {
            sleep(Duration::from_millis(200)).await;
            for view in [&views.quicksilver, &views.cdn, &views.kv] {
                let _ = view.refresh(&session, &peers);
            }
        }
    });
}

/// One write through `address`, returning its sequence: a PUT or DELETE for one change, a bulk for more. `None` means
/// the outcome is unknown.
async fn submit(address: &str, stream: &Stream, id: &str, changes: &[Change]) -> Option<u64> {
    let (dataset, namespace) = stream;
    let (method, uri, body) = match changes {
        [(key, value)] => (
            if value.is_some() { "PUT" } else { "DELETE" },
            format!(
                "/v1/{dataset}/{namespace}/{}",
                std::str::from_utf8(key).unwrap()
            ),
            value.clone().unwrap_or_default(),
        ),
        _ => {
            let changes = changes
                .iter()
                .cloned()
                .map(|(key, value)| pb::Change { key, value })
                .collect();
            let body = pb::Bulk { changes }.encode_to_vec();
            ("POST", format!("/v1/{dataset}/{namespace}"), body)
        }
    };
    let (status, body) = harness::http_send(
        address,
        method,
        &uri,
        Some(TOKEN),
        Some(id),
        body,
        Duration::from_secs(5),
    )
    .await
    .ok()?;
    assert_ne!(status, 400, "the workload sent an invalid write");
    (200..300).contains(&status).then(|| {
        std::str::from_utf8(&body)
            .unwrap()
            .parse()
            .expect("the response body is the sequence")
    })
}

/// Writes until told to stop. A write with an unknown outcome is retried with the same idempotency key until it is
/// acknowledged, so a finished run knows every sequence. Sometimes it retries even after success, as a client that lost
/// the response would, and the retry must return the same sequence.
async fn writer(run: Arc<Run>, id: usize) {
    let arrival = &run.chaos.profile.arrival;
    let mut n = 0u64;
    while run.writing.load(Ordering::SeqCst) && !run.failed() {
        n += 1;
        let operation = format!("w{id}-{n}");
        let stream = arrival.stream();
        let keys = if thread_rng().gen_bool(BULKS) {
            thread_rng().gen_range(BULK_KEYS)
        } else {
            1
        };
        // Distinct keys, as a bulk requires; hot draws may leave fewer than drawn.
        let changes: BTreeMap<Key, Option<Value>> = (0..keys)
            .map(|_| {
                let delete = thread_rng().gen_bool(DELETES);
                (arrival.key(), (!delete).then(|| arrival.value(&operation)))
            })
            .collect();
        let changes: Vec<Change> = changes.into_iter().collect();
        let _write = run.write();
        loop {
            let address = format!("{API}:7002");
            let answer = submit(&address, &stream, &operation, &changes).await;
            if let Some(sequence) = answer {
                let mut history = run.history.lock().unwrap();
                let acknowledged =
                    history.acknowledged_changes(&stream, sequence, &operation, &changes);
                drop(history);
                run.check(acknowledged);
                run.record(format!("ack {operation} {stream:?} {sequence}"));
                *run.last_ack.lock().unwrap() =
                    Some((stream.clone(), operation.clone(), changes.clone()));
                if !run.chaos.strikes(Class::Rpc) {
                    break;
                }
            }
            if run.failed() {
                break;
            }
            sleep(Duration::from_millis(thread_rng().gen_range(50..500))).await;
        }
        if let Some(pause) = arrival.pause(n) {
            sleep(pause).await;
        }
    }
    run.writers.fetch_sub(1, Ordering::SeqCst);
}

/// Reads the workload's keys through the shared client at the reader's floor, the head it saw acknowledged, so served
/// reads prove MinRevisionReads, absence included, beside the sampled copies (#77 / B-58). It reads as a writer writes.
async fn reader(run: Arc<Run>) {
    let admin = Admin::new();
    let peers = Arc::new(Peers::new(&admin));
    let client = bedrock_lib::client::Client::new(&admin, peers, relay_addresses(), String::new());
    let arrival = &run.chaos.profile.arrival;
    let mut n = 0u64;
    while run.writing.load(Ordering::SeqCst) && !run.failed() {
        n += 1;
        let stream = arrival.stream();
        let key = arrival.key();
        let minimum = run.history.lock().unwrap().head(&stream);
        let (dataset, namespace) = &stream;
        if let Ok(found) = client.get(dataset, dataset, namespace, &key, minimum).await {
            let mut value = found.value;
            if run.garbles(Garble::Get) {
                value = None;
            }
            let (revision, checked) = (found.revision, stream.clone());
            run.pend(
                &stream,
                revision,
                Box::new(move |history| {
                    history.check_read(&checked, minimum, revision, &key, value.as_deref())
                }),
            );
        }
        if let Some(pause) = arrival.pause(n) {
            sleep(pause).await;
        }
    }
}

/// Every validated copy `process` holds now. An engine with a damaged record is skipped: it cannot pass as healthy, since
/// reads of the record fail. So is a range its quarantine record lists: a crash between discarding its data and
/// forgetting its progress leaves both on disk, and the record keeps it quarantined until a rebuild releases it.
fn copies(run: &Run, process: &Process) -> Vec<Sample> {
    let mut samples = Vec::new();
    for dataset in process.datasets {
        let Some(frozen) = readable(run, &process.dir, dataset) else {
            continue;
        };
        let Ok(quarantined) = listed(&frozen) else {
            continue;
        };
        for (namespace, span, revision) in applied_ranges(&frozen, dataset).unwrap() {
            if quarantined.iter().any(|listed| overlaps(*listed, span)) {
                continue;
            }
            let entries = frozen.scan(&l2_span(span.0, span.1)).unwrap();
            let held = entries
                .map(Result::unwrap)
                .filter_map(|(key, value)| {
                    let (stored, key) = l2_parts(&key)?;
                    (stored == namespace.as_bytes()).then(|| (key.to_vec(), value))
                })
                .collect();
            samples.push(Sample {
                node: process.name.clone(),
                stream: ((*dataset).to_owned(), namespace.clone()),
                revision,
                span: Some(span),
                held,
            });
        }
    }
    if let Some(frozen) = readable(run, &process.dir, "subscribed") {
        for (dataset, namespace) in FOLLOWED {
            let prefix = followed_prefix(namespace);
            let Some(revision) = applied_at(&frozen, dataset, namespace, &prefix, None).unwrap()
            else {
                continue;
            };
            let entries = frozen.scan(&KeyRange::prefix(prefix.clone())).unwrap();
            samples.push(Sample {
                node: process.name.clone(),
                stream: (dataset.to_owned(), namespace.to_owned()),
                revision,
                span: None,
                held: entries
                    .map(Result::unwrap)
                    .map(|(key, value)| (key[prefix.len()..].to_vec(), value))
                    .collect(),
            });
        }
    }
    samples
}

fn readable(run: &Run, dir: &Path, name: &str) -> Option<Frozen> {
    let frozen = run.disks.get(dir, name)?.frozen();
    (!frozen.damaged()).then_some(frozen)
}

fn placement(directory: &Directory) -> Placement {
    let mut entries = directory.iter().peekable();
    let mut placement = Vec::new();
    while let Some((&start, owners)) = entries.next() {
        let end = entries.peek().map_or(0, |(next, _)| **next);
        let owners = owners
            .iter()
            .map(|owner| {
                let state = match owner.state {
                    State::Populating => OwnerState::Populating,
                    State::Ready => OwnerState::Ready,
                    State::Leaving => OwnerState::Leaving,
                };
                (owner.node.clone(), state)
            })
            .collect();
        placement.push(((start, end), owners));
    }
    placement
}

/// Checks every sample whose revision the history can already explain, so memory stays flat over a long run and a
/// violation ends it when it happens. The rest wait for writes with unknown outcomes to resolve.
fn check_samples(run: &Run) {
    if let Some(violation) = run.chaos.cell.lock().unwrap().violation.take() {
        run.check(Err(violation));
    }
    let history = run.history.lock().unwrap();
    run.samples.lock().unwrap().retain(|sample| {
        let waiting = sample.revision > history.known_through(&sample.stream);
        if !waiting {
            run.check(sample.check(&history));
        }
        waiting
    });
    let pending = std::mem::take(&mut *run.pending.lock().unwrap());
    let (ready, waiting): (Vec<_>, Vec<_>) = pending
        .into_iter()
        .partition(|p| p.revision <= history.known_through(&p.stream));
    run.pending.lock().unwrap().extend(waiting);
    for pending in ready {
        run.check((pending.check)(&history));
    }
}

/// Runs every pending check of `stream`, which the history must now know whole.
fn check_pending(run: &Run, history: &History, stream: &Stream) {
    let pending = std::mem::take(&mut *run.pending.lock().unwrap());
    let (mine, others): (Vec<_>, Vec<_>) = pending.into_iter().partition(|p| p.stream == *stream);
    run.pending.lock().unwrap().extend(others);
    for pending in mine {
        run.check(explained(history, pending));
    }
}

/// Runs a pending check, which the history must be able to explain: an answer at a revision past everything the stream
/// holds named a state no write made.
fn explained(history: &History, pending: Pending) -> Result<(), Violation> {
    let known = history.known_through(&pending.stream);
    if pending.revision > known {
        return Err(Violation {
            invariant: "NoLostAck",
            detail: format!(
                "{:?} answered at {}, past everything it holds ({known})",
                pending.stream, pending.revision
            ),
        });
    }
    (pending.check)(history)
}

/// Samples copies throughout the run.
async fn sampler(run: Arc<Run>, processes: Vec<Process>) {
    while !run.failed() {
        sleep(Duration::from_millis(thread_rng().gen_range(500..2_000))).await;
        let process = &processes[thread_rng().gen_range(0..processes.len())];
        run.samples.lock().unwrap().extend(copies(&run, process));
        check_samples(&run);
    }
}

fn claim(run: &Run, process: &Process) -> bool {
    run.busy.lock().unwrap().insert(process.name.clone())
}

fn release(run: &Run, process: &Process) {
    run.busy.lock().unwrap().remove(&process.name);
}

/// Damages `engine` and describes what: one random record, a block of it and its neighbours, or a revision. A real disk
/// damages a block of many keys and sometimes metadata, so one record alone would overstate what a range rebuild saves
/// (#103 / B-62). Without `wide`, always one record.
fn damage(engine: &SimEngine, wide: bool) -> Option<String> {
    let frozen = engine.frozen();
    let keys: Vec<Key> = frozen
        .scan(&KeyRange::all())
        .unwrap()
        .map(|entry| entry.unwrap().0)
        .collect();
    if keys.is_empty() {
        return None;
    }
    let at = thread_rng().gen_range(0..keys.len());
    let key = &keys[at];
    match if wide {
        thread_rng().gen_range(0..20)
    } else {
        0
    } {
        0..10 => {
            engine.damage(key);
            Some(format!("record {}", key.escape_ascii()))
        }
        10..17 => {
            // The block ends past up to 8 neighbours, or with the key space.
            let end = keys.get(at + thread_rng().gen_range(1..=8)).cloned();
            engine.damage_block(KeyRange {
                start: key.clone(),
                end: end.clone(),
            });
            let end = end.map_or("end".into(), |end| end.escape_ascii().to_string());
            Some(format!("block {}..{end}", key.escape_ascii()))
        }
        _ => {
            let revisions = frozen.revisions().unwrap();
            let name = revisions
                .keys()
                .nth(thread_rng().gen_range(0..revisions.len().max(1)))?;
            engine.damage_revision(name);
            Some(format!("revision {name}"))
        }
    }
}

fn is_volume(process: &Process) -> bool {
    process.name.starts_with("volume-")
}

/// Whether another volume node is under a fault, a volume range is still copying, or a slot or range is still repaired: one more
/// volume node out past the removal grace could then leave an actor one voting slot. Rivet's Depot accepts losing two
/// in-sync copies, and this campaign keeps to one volume loss at a time, its recovery included (#77 / B-58).
fn volumes_unsettled(run: &Run, processes: &[Process], targets: &[&Process]) -> bool {
    let busy = run.busy.lock().unwrap().clone();
    let mut others = processes
        .iter()
        .filter(|p| is_volume(p) && !targets.iter().any(|t| t.name == p.name));
    // A range still copying has not recovered from the last loss: losing another of its owners leaves one source.
    let recovering = run
        .chaos
        .cell
        .lock()
        .unwrap()
        .directories
        .get(bedrock_lib::datasets::capabilities::VOLUME)
        .is_some_and(|d| d.values().flatten().any(|o| o.state != State::Ready));
    recovering
        || others.any(|p| busy.contains(&p.name))
        || processes.iter().filter(|p| is_volume(p)).any(|p| {
            run.disks.of(&p.dir).iter().any(|engine| {
                // One view for both scans, so a write between them is seen by neither or both.
                let frozen = engine.frozen();
                // A range marked repaired gives every actor first written there a repaired slot.
                let marked = frozen
                    .scan(&KeyRange::prefix(*b"m/repaired"))
                    .unwrap()
                    .filter_map(Result::ok)
                    .any(|(_, spans)| !spans.is_empty());
                marked
                    || frozen
                        .scan(&KeyRange::prefix(*b"s/"))
                        .unwrap()
                        .filter_map(Result::ok)
                        .filter(|(key, _)| key.ends_with(b"\0claim"))
                        .filter_map(|(_, value)| {
                            bedrock_lib::volume::ClaimRecord::decode(value.as_slice()).ok()
                        })
                        .any(|c| c.repaired && c.deleted.is_none() && c.moved.is_none())
            })
        })
}

/// Kills `process`, loses what a power failure may take, and restarts it.
async fn crash(run: &Run, process: &Process, down: Duration) {
    let handle = Handle::current();
    handle.kill(process.id);
    if process.name == "api" {
        run.store.crash().unwrap();
    }
    if run.chaos.on(Class::LostTail) {
        for engine in run.disks.of(&process.dir) {
            let lost = engine.crash(thread_rng().gen_range(0..4));
            if lost > 0 {
                run.chaos.count(Class::LostTail);
            }
            // A torn write: the log truncated, and the record at its end fails verification. Volume slots have no repair
            // for a damaged store, as for the corruption fault.
            if lost > 0 && process.probed && !is_volume(process) && thread_rng().gen_bool(0.25) {
                damage(&engine, false);
            }
            run.record(format!("{} lost {lost} batches", process.name));
        }
    }
    sleep(down).await;
    handle.restart(process.id);
}

/// A stale publisher: the writer stalls, a second API process takes the namespace and commits, and the first must fence
/// itself when it wakes. Only a restart returns it to service.
async fn stale_publisher(run: &Arc<Run>, primary: &Process, processes: &[Process]) {
    let handle = Handle::current();
    handle.pause(primary.id);
    let started = run.stale.lock().unwrap().as_ref().map(NodeHandle::id);
    let stale = match started {
        Some(id) => {
            handle.restart(id);
            id
        }
        None => {
            let config = api("api-stale", STALE_API);
            let node = handle
                .create_node()
                .name("api-stale")
                .ip(STALE_API.parse().unwrap())
                .init(move || Box::pin(bedrock_api::run(config.clone())))
                .build();
            let id = node.id();
            *run.stale.lock().unwrap() = Some(node);
            id
        }
    };
    sleep(Duration::from_secs(1)).await;
    let arrival = &run.chaos.profile.arrival;
    let stream = arrival.stream();
    let operation = format!("stale-{}", run.started.elapsed().as_nanos());
    let key = arrival.key();
    let value = arrival.value(&operation);
    let address = format!("{STALE_API}:7002");
    let changes = [(key.clone(), Some(value.clone()))];
    let _write = run.write();
    let mut answer = submit(&address, &stream, &operation, &changes).await;
    handle.kill(stale);
    handle.resume(primary.id);
    sleep(Duration::from_secs(2)).await;
    crash(run, primary, Duration::from_millis(100)).await;
    // An unknown outcome is resolved like any client's: retry the same key, here through the restarted writer.
    let address = format!("{API}:7002");
    while answer.is_none() && !run.failed() {
        answer = submit(&address, &stream, &operation, &changes).await;
        sleep(Duration::from_millis(200)).await;
        // This driver may be the only one, and the writer may have exited. It also holds the writer, so nothing else can
        // replace it if a write gets it fenced.
        restart_exited(run, processes).await;
        if run.chaos.fenced.swap(false, Ordering::SeqCst) {
            crash(run, primary, Duration::from_millis(500)).await;
        }
    }
    if let Some(sequence) = answer {
        let mut history = run.history.lock().unwrap();
        let acknowledged = history.acknowledged(&stream, sequence, &operation, &key, Some(&value));
        drop(history);
        run.check(acknowledged);
    }
}

/// Sends an acknowledged write again, as a client that lost the answer would.
async fn retry(run: &Run, (stream, id, changes): Acknowledged) {
    while !run.failed() {
        let address = format!("{API}:7002");
        if let Some(sequence) = submit(&address, &stream, &id, &changes).await {
            let mut history = run.history.lock().unwrap();
            let acknowledged = history.acknowledged_changes(&stream, sequence, &id, &changes);
            drop(history);
            run.check(acknowledged);
            return;
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// Oracle sentinel: injects invalid observations until a checker notices; never writes to the product authority.
async fn rogue(run: Arc<Run>, kind: Rogue) {
    use pb::range::owner::State as Pb;
    const FIRST: &str = "range/quicksilver/0000000000000000";
    let (owners, members) = loop {
        sleep(Duration::from_secs(1)).await;
        if run.failed() {
            return;
        }
        let Some(views) = run.views() else {
            continue;
        };
        let view = views.of("quicksilver");
        let (Ok(directory), Ok(members)) = (view.directory("quicksilver"), view.members()) else {
            continue;
        };
        let ready = directory
            .get(&0)
            .is_some_and(|owners| owners.iter().all(|o| o.state == State::Ready));
        if directory.len() > 1 && ready && members.len() == QUICKSILVERS.len() {
            break (directory[&0].clone(), members);
        }
    };
    let owner = |node: &str, state: Pb| pb::range::Owner {
        node_id: node.to_owned(),
        state: state as i32,
        generation: 0,
    };
    let range = |owners: Vec<pb::range::Owner>| pb::Range { owners }.encode_to_vec();
    let sick = members
        .values()
        .find(|member| !owners.iter().any(|o| o.node == member.node_id))
        .unwrap()
        .node_id
        .clone();
    if kind == Rogue::Unhealthy {
        for engine in run.disks.of(&data_dir(&sick)) {
            engine.wedge();
        }
    }
    let began = run.started.elapsed();
    while !run.failed() {
        let writes = match kind {
            Rogue::Gap => vec![(FIRST.to_owned(), None)],
            Rogue::Unready => {
                let owners = owners.iter().map(|o| owner(&o.node, Pb::Populating));
                vec![(FIRST.to_owned(), Some(range(owners.collect())))]
            }
            Rogue::Unhealthy => {
                // Long enough for the sampler to see it unhealthy first.
                if run.started.elapsed() < began + Duration::from_secs(10) {
                    Vec::new()
                } else {
                    let nodes = owners.iter().map(|o| o.node.as_str());
                    let owners = nodes.chain([sick.as_str()]).map(|n| owner(n, Pb::Ready));
                    vec![(FIRST.to_owned(), Some(range(owners.collect())))]
                }
            }
        };
        for (key, value) in writes {
            // Oracle sentinel only: operators cannot write membership or directory records.
            // Feed the same committed-event checker an invalid transition without mutating the product.
            observe_membership(
                &run.chaos,
                pb::Event {
                    dataset: "membership".into(),
                    namespace: format!("quicksilver.{CELL}"),
                    key: key.into_bytes(),
                    value,
                    ..Default::default()
                },
            );
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// Injects process and network faults until `deadline`. Each action undoes itself, so the network is whole on return.
async fn driver(run: Arc<Run>, processes: Vec<Process>, deadline: Instant) {
    let chaos = run.chaos.clone();
    let mut reported = bedrock_lib::monotonic_now();
    while bedrock_lib::monotonic_now() < deadline && !run.failed() {
        sleep(Duration::from_millis(thread_rng().gen_range(200..3_000))).await;
        if reported.elapsed() >= PROGRESS {
            reported = bedrock_lib::monotonic_now();
            eprintln!("progress: {:?} simulated", run.started.elapsed());
            // madsim holds a finished task's memory until a node dies or its tasks are counted, so a soak would keep them all.
            Handle::current().metrics().num_tasks();
        }
        let a = &processes[thread_rng().gen_range(0..processes.len())];
        let b = &processes[thread_rng().gen_range(0..processes.len())];
        let pick = thread_rng().gen_range(0..6);
        // A partition takes out both ends; every other fault only `a`.
        let targets: &[&Process] = if pick == 1 { &[a, b] } else { &[a] };
        if a.name == b.name || !claim(&run, a) {
            continue;
        }
        if pick == 1 && !claim(&run, b) {
            release(&run, a);
            continue;
        }
        let unsettled =
            targets.iter().any(|t| is_volume(t)) && volumes_unsettled(&run, &processes, targets);
        if unsettled {
            targets.iter().for_each(|t| release(&run, t));
            continue;
        }
        // Now and then long enough to outlast recovery leases, the longest breaker backoff and every idle timeout.
        let longest = if thread_rng().gen_bool(0.05) {
            90_000
        } else {
            10_000
        };
        let time = Duration::from_millis(thread_rng().gen_range(100..longest));
        match pick {
            0 if chaos.on(Class::Crash) => {
                run.record(format!("crash {} for {time:?}", a.name));
                chaos.count(Class::Crash);
                crash(&run, a, time).await;
            }
            1 if chaos.on(Class::Partition) => {
                let one_way = thread_rng().gen_bool(0.3);
                run.record(format!(
                    "partition {} {} {one_way} {time:?}",
                    a.name, b.name
                ));
                chaos.count(Class::Partition);
                rpc::partition(a.id, b.id, one_way, time).await;
            }
            2 if chaos.on(Class::Pause) => {
                run.record(format!("pause {} {time:?}", a.name));
                chaos.count(Class::Pause);
                rpc::pause(a.id, time).await;
            }
            // External subscribers own their recovery; they have no health manager to notice. Volume slots have no
            // scrubber: a slot's lost disk is [`Class::SlotLoss`].
            3 if chaos.on(Class::Corruption) && a.probed && !is_volume(a) => {
                for engine in run.disks.of(&a.dir) {
                    // The write API is a single Raft voter here: its log is the whole majority (#77 / B-58).
                    if run
                        .disks
                        .get(&a.dir, "raft")
                        .is_some_and(|raft| Arc::ptr_eq(&raft, &engine))
                    {
                        continue;
                    }
                    if run
                        .disks
                        .get(&a.dir, "control")
                        .is_some_and(|control| Arc::ptr_eq(&control, &engine))
                    {
                        let damaged = processes
                            .iter()
                            .filter_map(|process| run.disks.get(&process.dir, "control"))
                            .filter(|control| control.frozen().damaged())
                            .count();
                        // This campaign checks convergence after faults stop. A permanently damaged majority has no
                        // recoverable authority; separate control tests check that it fails closed.
                        if engine.frozen().damaged()
                            || damaged >= RELAYS.len() - (RELAYS.len() / 2 + 1)
                        {
                            continue;
                        }
                    }
                    if let Some(what) = damage(&engine, true) {
                        run.record(format!("corrupt {} {what}", a.name));
                        chaos.count(Class::Corruption);
                    }
                }
            }
            4 if chaos.on(Class::Fencing) && a.name == "api" => {
                run.record("stale publisher".into());
                chaos.count(Class::Fencing);
                stale_publisher(&run, a, &processes).await;
            }
            // Only one volume node ever loses its disk, so two of every actor's three slots always keep what they
            // acknowledged: losing a second before the first repairs is a disaster, not a fault to survive.
            5 if chaos.on(Class::SlotLoss) && a.name == VOLUME_LOST => {
                run.record(format!("{} loses its disk", a.name));
                chaos.count(Class::SlotLoss);
                Handle::current().kill(a.id);
                run.disks.wipe(&a.dir);
                sleep(time).await;
                Handle::current().restart(a.id);
                // The node stays out until its repair copied: it waits out claim attempts first, and until then nothing
                // on disk shows the loss to the other faults' check.
                sleep(bedrock_volume::repair::HOLD + Duration::from_secs(30)).await;
            }
            _ => {}
        }
        targets.iter().for_each(|t| release(&run, t));
        restart_exited(&run, &processes).await;
        replace_fenced(&run, &processes).await;
    }
}

/// A fenced writer never recovers by itself: the deployment replaces it.
async fn replace_fenced(run: &Run, processes: &[Process]) {
    let api = processes.iter().find(|p| p.name == "api").unwrap();
    if run.chaos.fenced.load(Ordering::SeqCst) && claim(run, api) {
        run.chaos.fenced.store(false, Ordering::SeqCst);
        run.record("replacing the fenced writer".into());
        crash(run, api, Duration::from_millis(500)).await;
        release(run, api);
    }
}

async fn restart_exited(run: &Run, processes: &[Process]) {
    let exited = std::mem::take(&mut *run.exited.lock().unwrap());
    for process in processes.iter().filter(|p| exited.contains(&p.name)) {
        run.record(format!("supervisor restarts {}", process.name));
        rpc::bounce(process.id).await;
    }
}

/// Whether the process's admin endpoint answers ready.
async fn ready(ip: &str) -> bool {
    matches!(
        harness::http_send(
            &format!("{ip}:7001"),
            "GET",
            "/ready",
            None,
            None,
            Bytes::new(),
            Duration::from_secs(2),
        )
        .await,
        Ok((200..300, _))
    )
}

/// Why the cluster has not converged, naming the invariant it would break if this lasts past the bound.
fn unconverged(run: &Run, processes: &[Process]) -> Option<Violation> {
    let waiting = |invariant, detail: String| Some(Violation { invariant, detail });
    if run.writers.load(Ordering::SeqCst) > 0 {
        return waiting("Converged", "writes are still outstanding".into());
    }
    let Some(views) = run.views() else {
        return waiting("Converged", "no observer yet".into());
    };
    let history = run.history.lock().unwrap();
    // `bedrock-kv`'s namespace records reach the history only through the infrastructure follower (#77 / B-58).
    let infrastructure: Stream = ("quicksilver".into(), "infrastructure".into());
    let known = history.known_through(&infrastructure);
    // Management answers name directory revisions that no client acknowledgement may reach.
    let answered = run
        .pending
        .lock()
        .unwrap()
        .iter()
        .any(|p| p.stream == infrastructure && p.revision > known);
    if known < history.head(&infrastructure) || answered {
        return waiting("Converged", "the infrastructure follower is behind".into());
    }
    for dataset in ["quicksilver", "cdn"] {
        let view = views.of(dataset);
        let (Ok(directory), Ok(members)) = (view.directory(dataset), view.members()) else {
            return waiting("RedundancyRestored", format!("no {dataset} view"));
        };
        if let Some(sick) = members
            .values()
            .find(|member| member.unhealthy.iter().any(|d| d == dataset))
        {
            let detail = format!("{} is still unhealthy for {dataset}", sick.node_id);
            return waiting("RedundancyRestored", detail);
        }
        let hosts = processes
            .iter()
            .filter(|process| process.datasets.contains(&dataset))
            .count();
        let placed = placement(&directory);
        if placed.is_empty() {
            return waiting("RedundancyRestored", format!("no {dataset} directory"));
        }
        for (range, owners) in &placed {
            let settled = owners.iter().all(|(_, s)| *s == OwnerState::Ready);
            if !settled || owners.len() != hosts.min(bedrock_lib::node::default_replicas(dataset)) {
                let detail = format!("{dataset} range {range:x?} has owners {owners:?}");
                return waiting("RedundancyRestored", detail);
            }
            for (owner, _) in owners {
                let Some(process) = processes.iter().find(|p| p.name == *owner) else {
                    return waiting("RedundancyRestored", format!("unknown owner {owner}"));
                };
                let copies = copies(run, process);
                for stream in history.streams().filter(|(d, _)| d == dataset) {
                    let head = history.head(stream);
                    let caught_up = copies.iter().any(|copy| {
                        copy.stream == *stream
                            && copy.revision == head
                            && copy.span.is_some_and(|span| covers(span, *range))
                    });
                    if !caught_up {
                        let detail = format!("{owner} has not reached {head} of {stream:?}");
                        return waiting("Converged", detail);
                    }
                }
            }
        }
        // A node acts on a revoke after the directory shows it, so this has to come true rather than hold at every moment.
        for process in processes.iter().filter(|p| p.datasets.contains(&dataset)) {
            let held = held_hashes(run, process, dataset);
            if let Err(violation) = check_held(&placed, &process.name, held) {
                return Some(violation);
            }
        }
    }
    let subscriber = processes.iter().find(|p| p.name == "subscriber")?;
    let copies = copies(run, subscriber);
    for (dataset, namespace) in FOLLOWED {
        let stream = (dataset.to_owned(), namespace.to_owned());
        let head = history.head(&stream);
        if head > 0
            && !copies
                .iter()
                .any(|c| c.stream == stream && c.revision == head)
        {
            let detail = format!("the subscriber has not reached {head} of {stream:?}");
            return waiting("Converged", detail);
        }
    }
    None
}

fn covers(outer: Range, inner: Range) -> bool {
    within(outer, inner.0) && (outer.1 == 0 || (inner.1 != 0 && inner.1 <= outer.1))
}

fn stays_down(run: &Run, process: &Process) -> bool {
    run.chaos.profile.kv != Kv::Serving && process.name.starts_with("kv-")
}

/// What a failing run leaves behind for debugging.
async fn report(run: &Run, processes: &[Process]) {
    eprintln!("profile: {:?}", run.chaos.profile);
    for process in processes {
        let copies = copies(run, process);
        let progress: Vec<_> = copies
            .iter()
            .map(|c| (c.stream.1.as_str(), c.span, c.revision))
            .collect();
        let up = !process.probed || ready(&process.ip).await;
        eprintln!("{} ready={up} {progress:x?}", process.name);
    }
    if let Some(views) = run.views() {
        for (service, view) in [
            ("quicksilver", &views.quicksilver),
            ("cdn", &views.cdn),
            ("kv", &views.kv),
        ] {
            let members = view.members().unwrap_or_default();
            let members: Vec<_> = members
                .values()
                .map(|member| (member.node_id.as_str(), &member.unhealthy))
                .collect();
            eprintln!("{service} members: {members:?}");
        }
    }
    for (at, event) in run.recent.lock().unwrap().iter() {
        eprintln!("{:>10.3}s {event}", *at as f64 / 1e9);
    }
    let history = run.history.lock().unwrap();
    for stream in history.streams() {
        eprintln!("head {stream:?} {}", history.head(stream));
    }
}

/// Stops faults and waits for convergence, restarting what a supervisor would.
async fn liveness(run: &Arc<Run>, processes: &[Process]) -> Result<(), Violation> {
    run.chaos.active.store(false, Ordering::SeqCst);
    run.writing.store(false, Ordering::SeqCst);
    run.record("healed".into());
    let deadline = bedrock_lib::monotonic_now() + LIVENESS_BOUND;
    let mut unready: BTreeMap<String, Instant> = BTreeMap::new();
    loop {
        if run.failed() {
            return Ok(());
        }
        let Some(why) = unconverged(run, processes) else {
            return Ok(());
        };
        if bedrock_lib::monotonic_now() >= deadline {
            return Err(why);
        }
        supervise(run, processes, &mut unready).await;
        sleep(Duration::from_secs(1)).await;
    }
}

/// What a supervisor does once a second: restarts what exited, replaces a fenced writer, and restarts what stayed
/// unready past [`SUPERVISOR_PATIENCE`], tracked in `unready`.
async fn supervise(run: &Run, processes: &[Process], unready: &mut BTreeMap<String, Instant>) {
    restart_exited(run, processes).await;
    replace_fenced(run, processes).await;
    let now = bedrock_lib::monotonic_now();
    for process in processes.iter().filter(|p| p.probed && !stays_down(run, p)) {
        if ready(&process.ip).await {
            unready.remove(&process.name);
        } else {
            let since = *unready.entry(process.name.clone()).or_insert(now);
            if now.duration_since(since) >= SUPERVISOR_PATIENCE {
                run.record(format!("supervisor restarts unready {}", process.name));
                rpc::bounce(process.id).await;
                unready.remove(&process.name);
            }
        }
    }
}

/// The finished history must explain everything observed.
fn verify(run: &Run, processes: &[Process]) -> Result<(), Violation> {
    if let Some(violation) = run.chaos.cell.lock().unwrap().violation.take() {
        return Err(violation);
    }
    let history = run.history.lock().unwrap();
    history.gap_free()?;
    for sample in run.samples.lock().unwrap().iter() {
        sample.check(&history)?;
    }
    for pending in std::mem::take(&mut *run.pending.lock().unwrap()) {
        explained(&history, pending)?;
    }
    for process in processes {
        for sample in copies(run, process) {
            sample.check(&history)?;
        }
    }
    Ok(())
}

/// The hash of every L2 record `process` stores for `dataset`.
fn held_hashes(run: &Run, process: &Process, dataset: &str) -> Vec<u64> {
    let Some(frozen) = readable(run, &process.dir, dataset) else {
        return Vec::new();
    };
    let entries = frozen.scan(&KeyRange::prefix(*b"l2/")).unwrap();
    entries
        .map(Result::unwrap)
        .map(|(key, _)| u64::from_be_bytes(key[3..11].try_into().unwrap()))
        .collect()
}

/// The whole run so far: what the harness did, and every decision and write underneath it.
fn trace(run: &Run) -> u64 {
    let mut hasher = DefaultHasher::new();
    run.trace.value().hash(&mut hasher);
    run.chaos.fingerprint.value().hash(&mut hasher);
    hasher.finish()
}

/// What a finished seed reports.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Outcome {
    trace: u64,
    acknowledged: u64,
    simulated: Duration,
    injected: BTreeMap<Class, u64>,
    arrival: String,
    /// Customer-KV answers by request type.
    kv: BTreeMap<&'static str, u64>,
    /// CDN answers by request type (#85 / B-59).
    cdn: BTreeMap<&'static str, u64>,
    /// Deployment answers by request type (#101 / B-60).
    deploy: BTreeMap<&'static str, u64>,
    /// Checks skipped because a bootstrap left their revision unknown (#77 / B-58).
    blind: u64,
}

async fn scenario(options: Options) -> Result<Outcome, Violation> {
    let chaos = Arc::new(Chaos {
        profile: Profile::draw(&options),
        active: AtomicBool::new(true),
        fenced: AtomicBool::new(false),
        injected: Mutex::default(),
        fingerprint: Fingerprint::new(),
        cell: Mutex::default(),
    });
    let bug = match options.bug {
        Some(Deliberate::Engine(bug)) => Some(bug),
        _ => None,
    };
    let losable = chaos.profile.classes.contains(&Class::LostTail);
    let fingerprint = chaos.fingerprint.clone();
    let disks = Arc::new(Disks::new(
        storage_faults(&chaos),
        bug,
        losable,
        fingerprint.clone(),
    ));
    let store = SimFactory::new(store_faults(&chaos, options.bug)).recorded(fingerprint.clone());
    install(Hooks {
        engine: {
            let disks = disks.clone();
            Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>)
        },
        namespaces: {
            let store = store.clone();
            Box::new(move || Arc::new(store.clone()) as Arc<dyn NamespaceFactory>)
        },
        rpc: {
            let chaos = chaos.clone();
            let strikes = Arc::new(move || chaos.strikes(Class::Rpc));
            Box::new(rpc::hook(strikes, fingerprint))
        },
    });
    let artifacts = cdn::Artifacts::new(&chaos, options.bug);
    install_artifacts({
        let artifacts = artifacts.clone();
        Box::new(move |dir| artifacts.open(dir))
    });
    let (sim_provider, providers) = harness::sim_providers("eu");
    let run = Arc::new(Run {
        chaos,
        disks,
        store,
        writing: AtomicBool::new(true),
        writers: AtomicUsize::new(0),
        history: Mutex::default(),
        samples: Mutex::default(),
        failure: Mutex::default(),
        trace: Fingerprint::new(),
        recent: Mutex::default(),
        started: bedrock_lib::monotonic_now(),
        exited: Mutex::default(),
        busy: Mutex::default(),
        views: Mutex::default(),
        stale: Mutex::default(),
        last_ack: Mutex::default(),
        pending: Mutex::default(),
        kv: kv::Load::default(),
        cdn: cdn::Load::default(),
        deploy: deploy::Load::default(),
        artifacts,
        bug: options.bug,
        writes: Mutex::default(),
        sim_provider,
        providers,
    });
    run.record(format!("{:?}", run.chaos.profile));
    let processes = start_cluster(&run);
    start_observer(&run);
    let client = Handle::current()
        .create_node()
        .name("client")
        .ip(CLIENT.parse().unwrap())
        .build();
    // Everything from here runs on the client, which has an address to reach the processes from.
    client
        .spawn(Box::pin(drive(run, processes, options)))
        .await
        .expect("the client does not crash")
}

async fn drive(
    run: Arc<Run>,
    processes: Vec<Process>,
    options: Options,
) -> Result<Outcome, Violation> {
    let profile = &run.chaos.profile;
    run.writers.store(WRITERS, Ordering::SeqCst);
    for id in 0..WRITERS {
        tokio::spawn(writer(run.clone(), id));
    }
    tokio::spawn(sampler(run.clone(), processes.clone()));
    let reader = tokio::spawn(reader(run.clone()));
    kv::start(&run);
    cdn::start(&run);
    deploy::start(&run, &processes);
    let deadline = bedrock_lib::monotonic_now() + profile.safety;
    let drivers: Vec<_> = (0..profile.drivers)
        .map(|_| tokio::spawn(driver(run.clone(), processes.clone(), deadline)))
        .collect();
    if let Some(Deliberate::Rogue(rogue_write)) = options.bug {
        tokio::spawn(rogue(run.clone(), rogue_write));
    }
    let lossy = matches!(
        options.bug,
        Some(Deliberate::LostFlush | Deliberate::LostRetries)
    );
    if options.restart_all || lossy {
        sleep(profile.safety / 2).await;
        // Acknowledged before the restart, so only what the store kept can recognise it afterwards.
        let last = run.last_ack.lock().unwrap().clone();
        for process in &processes {
            run.record(format!("restart {}", process.name));
            crash(&run, process, Duration::from_millis(500)).await;
        }
        if options.bug == Some(Deliberate::LostRetries) {
            retry(&run, last.expect("a write was acknowledged by now")).await;
        }
    }
    if let Some(Deliberate::Wedged(name)) = options.bug {
        sleep(profile.safety / 2).await;
        let process = processes.iter().find(|p| p.name == name).unwrap();
        for engine in run.disks.of(&process.dir) {
            engine.wedge();
        }
    }
    for driver in drivers {
        driver.await.unwrap();
    }
    // Faults stop, and the KV load finishes before `bedrock-kv` stops serving, so every write it sent has an answer.
    run.chaos.active.store(false, Ordering::SeqCst);
    if let Err(violation) = kv::drain(&run, &processes).await {
        run.check(Err(violation));
    }
    if let Err(violation) = cdn::drain(&run, &processes).await {
        run.check(Err(violation));
    }
    if let Err(violation) = deploy::drain(&run, &processes).await {
        run.check(Err(violation));
    }
    let kv = || processes.iter().filter(|p| stays_down(&run, p));
    if options.cold_damage {
        run.writing.store(false, Ordering::SeqCst);
        while run.writers.load(Ordering::SeqCst) > 0 {
            sleep(Duration::from_millis(100)).await;
        }
        let process = processes.iter().find(|p| !p.datasets.is_empty()).unwrap();
        for engine in run.disks.of(&process.dir) {
            damage(&engine, false);
        }
    }
    for process in kv() {
        match profile.kv {
            Kv::Stalled => Handle::current().pause(process.id),
            _ => Handle::current().kill(process.id),
        }
    }
    let converged = liveness(&run, &processes).await;
    // A read still on its way would pend its check after `verify` drained them; a read not answered yet proves nothing.
    reader.abort();
    let _ = reader.await;
    let failure = run.failure.lock().unwrap().clone();
    let checked = match failure {
        Some(violation) => Err(violation),
        None => converged.and_then(|()| verify(&run, &processes)),
    };
    if let Err(violation) = &checked {
        // Failures replay too: the same seed must reach the same violation through the same run.
        eprintln!("VOPR failed trace={:016x} {violation}", trace(&run));
        report(&run, &processes).await;
    }
    checked?;
    if profile.kv != Kv::Serving {
        for process in kv() {
            match profile.kv {
                Kv::Stalled => Handle::current().resume(process.id),
                _ => rpc::bounce(process.id).await,
            }
        }
        let views = run.views().unwrap();
        let joined = async {
            while views.kv.members().map_or(0, |members| members.len()) < KVS.len() {
                sleep(Duration::from_millis(200)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), joined)
            .await
            .map_err(|_| Violation {
                invariant: "Converged",
                detail: "bedrock-kv did not rejoin".into(),
            })?;
    }
    let converged = match kv::converge(&run).await {
        Ok(()) => match deploy::converge(&run).await {
            Ok(()) => cdn::converge(&run).await,
            failed => failed,
        },
        failed => failed,
    };
    if let Err(violation) = &converged {
        eprintln!("VOPR failed trace={:016x} {violation}", trace(&run));
        report(&run, &processes).await;
    }
    converged?;
    let trace = trace(&run);
    let history = run.history.lock().unwrap();
    let acknowledged = history.streams().map(|stream| history.head(stream)).sum();
    Ok(Outcome {
        trace,
        acknowledged,
        simulated: run.started.elapsed(),
        injected: run.chaos.injected.lock().unwrap().clone(),
        arrival: format!("{:?}", profile.arrival),
        kv: run.kv.answered.lock().unwrap().clone(),
        cdn: run.cdn.answered.lock().unwrap().clone(),
        deploy: run.deploy.answered.lock().unwrap().clone(),
        blind: history.skipped(),
    })
}

#[allow(clippy::disallowed_methods)] // A fresh OS thread resets madsim's seeded std map hashing.
fn simulate(seed: u64, options: Options) -> Result<Outcome, Violation> {
    if std::env::var_os("RUST_LOG").is_some() {
        bedrock_lib::node::init_tracing();
    }
    std::thread::spawn(move || {
        let mut runtime = Runtime::with_seed_and_config(seed, madsim::Config::default());
        runtime.set_time_limit(safety() + LIVENESS_BOUND + Duration::from_secs(300));
        runtime.block_on(scenario(options))
    })
    .join()
    .unwrap_or_else(|panic| {
        let faults = std::env::var("BEDROCK_VOPR_FAULTS");
        eprintln!("{}", replay(seed, faults.as_deref().unwrap_or(ALL)));
        std::panic::resume_unwind(panic)
    })
}

/// The command that reruns `seed`. A seed only reproduces at the same length.
fn replay(seed: u64, faults: &str) -> String {
    let seconds = safety().as_secs();
    format!(
        "Replay: BEDROCK_VOPR_SECONDS={seconds} BEDROCK_VOPR_FAULTS={faults} scripts/vopr.sh replay {seed}"
    )
}

/// Runs `seed`, failing with its replay command.
fn run_seed(seed: u64, faults: &str) -> Outcome {
    let outcome = simulate(seed, Options::with_faults(faults)).unwrap_or_else(|violation| {
        panic!("seed {seed} broke {violation}\n{}", replay(seed, faults))
    });
    println!(
        "VOPR seed={seed} trace={:016x} acknowledged={} injected={:?} arrival={} kv={:?} cdn={:?} deploy={:?} blind={} simulated={:?}",
        outcome.trace,
        outcome.acknowledged,
        outcome.injected,
        outcome.arrival,
        outcome.kv,
        outcome.cdn,
        outcome.deploy,
        outcome.blind,
        outcome.simulated
    );
    outcome
}

/// madsim's maps and task IDs keep state across a process, so a seed run after others can take a different path. Separate
/// processes make these runs the ones a sweep and `scripts/vopr.sh replay` see.
#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // This launcher isolates seeds before simulation starts.
fn run_each_in_its_own_process() {
    let test = std::env::current_exe().unwrap();
    let jobs = std::env::var("VOPR_JOBS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map_or(1, usize::from)
                .min(4)
        });
    for batch in SEEDS.concat().chunks(jobs) {
        let running: Vec<_> = batch
            .iter()
            .map(|(seed, faults)| {
                let child = std::process::Command::new(&test)
                    .args(["--exact", "seeds_hold_every_invariant", "--nocapture"])
                    .env("BEDROCK_VOPR_SEED", seed.to_string())
                    .env("BEDROCK_VOPR_FAULTS", faults)
                    .spawn();
                (seed, child.unwrap())
            })
            .collect();
        for (seed, mut child) in running {
            assert!(child.wait().unwrap().success(), "seed {seed} failed");
        }
    }
}

#[test]
fn seeds_hold_every_invariant() {
    match std::env::var("BEDROCK_VOPR_SEED") {
        Ok(seed) => {
            let faults = std::env::var("BEDROCK_VOPR_FAULTS");
            run_seed(
                seed.parse().expect("BEDROCK_VOPR_SEED is a u64"),
                faults.as_deref().unwrap_or(ALL),
            );
        }
        Err(_) => run_each_in_its_own_process(),
    }
}

#[test]
fn same_seed_replays_the_same_schedule() {
    // Compares every random draw of two runs, which also covers the HTTP write and subscriber session paths.
    let run = || scenario(Options::with_faults(ALL));
    Runtime::check_determinism(SAMPLE[0].0, madsim::Config::default(), run).unwrap();
}

#[test]
fn different_seeds_take_different_paths() {
    let run = |seed| simulate(seed, Options::with_faults(ALL)).map(|outcome| outcome.trace);
    assert_ne!(run(1), run(2), "the run must depend on the seed");
}

#[test]
fn a_restart_keeps_acknowledged_data() {
    let options = Options {
        restart_all: true,
        ..Options::default()
    };
    let outcome = simulate(7, options).unwrap_or_else(|violation| panic!("{violation}"));
    assert!(outcome.acknowledged > 0);
    // Every CDN request type was answered, so none of the load only fails (#85 / B-59).
    for request in [
        "bulk",
        "publish",
        "cold",
        "path",
        "artifact",
        "range",
        "large-range",
        "release",
    ] {
        assert!(
            outcome.cdn.contains_key(request),
            "no {request} answered: {:?}",
            outcome.cdn
        );
    }
    // Every deployment request type was answered (#101 / B-60).
    for request in [
        "deploy",
        "rollback",
        "activate",
        "delete",
        "delete-active",
        "asset",
        "not-modified",
        "fallback",
        "not-found",
        "worker",
        "worker-first",
        "worker-miss",
        "post",
        "not-allowed",
    ] {
        assert!(
            outcome.deploy.contains_key(request),
            "no {request} answered: {:?}",
            outcome.deploy
        );
    }
}

/// Found by seed 21641 (#25 / B-23): damage only shows when something reads the record, and a cold record is read by
/// nothing but the scrubber.
#[test]
fn damage_in_a_cold_key_is_found() {
    let options = Options {
        cold_damage: true,
        ..Options::default()
    };
    simulate(7, options).unwrap_or_else(|violation| panic!("{violation}"));
}

#[test]
fn deliberate_bugs_break_their_invariants() {
    for (bug, invariant) in [
        (Deliberate::Engine(Bug::SwallowDelete), "NoResurrection"),
        (Deliberate::Engine(Bug::StaleValue), "NoStaleOverwrite"),
        (Deliberate::Engine(Bug::DropData), "GapFreeApply"),
        (Deliberate::LostFlush, "NoLostAck"),
        (Deliberate::Engine(Bug::KeepRange), "OwnedOrLeaving"),
        (Deliberate::LostRetries, "RetryProtection"),
        (Deliberate::Rogue(Rogue::Gap), "DirectoryCoverage"),
        (Deliberate::Rogue(Rogue::Unready), "NoDropBeforeReady"),
        (Deliberate::Rogue(Rogue::Unhealthy), "NoUnhealthyRouting"),
        (Deliberate::Wedged("subscriber"), "Converged"),
        (Deliberate::Wedged("quicksilver-1"), "RedundancyRestored"),
        (Deliberate::Garble(Garble::KvPut), "GapFreeApply"),
        (Deliberate::Garble(Garble::KvDelete), "GapFreeApply"),
        (Deliberate::Garble(Garble::KvCount), "NoLostAck"),
        (Deliberate::Garble(Garble::KvValue), "MinRevisionReads"),
        (Deliberate::Garble(Garble::KvNotFound), "MinRevisionReads"),
        (Deliberate::Garble(Garble::KvAbsence), "MinRevisionReads"),
        (Deliberate::Garble(Garble::KvList), "MinRevisionReads"),
        (
            Deliberate::Garble(Garble::NamespaceCreate),
            "NamespaceLifecycle",
        ),
        (
            Deliberate::Garble(Garble::NamespaceGet),
            "NamespaceLifecycle",
        ),
        (
            Deliberate::Garble(Garble::NamespaceList),
            "NamespaceLifecycle",
        ),
        (
            Deliberate::Garble(Garble::NamespaceDelete),
            "NamespaceLifecycle",
        ),
        (Deliberate::Garble(Garble::Deleted), "DeletedRejects"),
        (Deliberate::Garble(Garble::DeletedRead), "DeletedRejects"),
        (Deliberate::Garble(Garble::Get), "MinRevisionReads"),
        (Deliberate::Garble(Garble::Publish), "Published"),
        (Deliberate::Garble(Garble::Release), "Released"),
        (
            Deliberate::Garble(Garble::Unreferenced),
            "RetainedWhileVisible",
        ),
        (Deliberate::Garble(Garble::Path), "MinRevisionReads"),
        (Deliberate::Garble(Garble::Artifact), "ArtifactIntact"),
        (Deliberate::Garble(Garble::Range), "ArtifactIntact"),
        (Deliberate::Garble(Garble::Held), "Retained"),
        (Deliberate::Garble(Garble::Served), "Converged"),
        (Deliberate::LostArtifact, "Retained"),
        (Deliberate::Garble(Garble::Deploy("deploy")), "Activated"),
        (Deliberate::Garble(Garble::Deploy("activate")), "Activated"),
        (Deliberate::Garble(Garble::Deploy("rollback")), "Restored"),
        (Deliberate::Garble(Garble::Deploy("delete")), "Deleted"),
        (
            Deliberate::Garble(Garble::Deploy("delete-active")),
            "Deleted",
        ),
        (Deliberate::Garble(Garble::Deploy("asset")), "OneDeployment"),
        (
            Deliberate::Garble(Garble::Deploy("not-modified")),
            "OneDeployment",
        ),
        (
            Deliberate::Garble(Garble::Deploy("fallback")),
            "OneDeployment",
        ),
        (
            Deliberate::Garble(Garble::Deploy("not-found")),
            "OneDeployment",
        ),
        (
            Deliberate::Garble(Garble::Deploy("worker")),
            "OneDeployment",
        ),
        (
            Deliberate::Garble(Garble::Deploy("worker-first")),
            "OneDeployment",
        ),
        (
            Deliberate::Garble(Garble::Deploy("worker-miss")),
            "OneDeployment",
        ),
        (Deliberate::Garble(Garble::Deploy("post")), "OneDeployment"),
        (
            Deliberate::Garble(Garble::Deploy("not-allowed")),
            "OneDeployment",
        ),
        (Deliberate::Garble(Garble::Deploy("final")), "Restored"),
        (
            Deliberate::Garble(Garble::Deploy("restored-worker")),
            "Restored",
        ),
        (
            Deliberate::Garble(Garble::Deploy("restored-miss")),
            "Restored",
        ),
    ] {
        let options = Options {
            bug: Some(bug),
            ..Options::default()
        };
        // A served read can meet an engine bug before the sampled copies do, whichever the schedule gives first (#77 /
        // B-58, user decision 2026-12-05).
        let served: &[&str] = match bug {
            // A listing of namespaces is a served read as well.
            Deliberate::Engine(_) => &["MinRevisionReads", "NamespaceLifecycle"],
            // A shifted revision lands on another write's sequence, or on none.
            Deliberate::Garble(Garble::KvPut | Garble::KvDelete) => &["NoLostAck"],
            _ => &[],
        };
        match simulate(11, options) {
            Err(violation) => assert!(
                violation.invariant == invariant || served.contains(&violation.invariant),
                "{bug:?}: {violation}"
            ),
            Ok(_) => panic!("{bug:?} went unnoticed"),
        }
    }
}
