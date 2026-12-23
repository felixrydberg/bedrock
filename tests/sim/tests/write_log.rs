//! #106 / B-65 acceptance: several one-voter writer groups share one simulated log store. Each round the seed fails one
//! write of the store under load from every group: its batch is either lost or durable but unanswered. As after a failed
//! sync on a strict log, the store then refuses everything until the node restarts. Every group must come back with each
//! write it acknowledged at its original revision, gap-free, whichever group's batch failed, while each group also
//! truncates its own log. The last test takes back batches the store did acknowledge and expects this check to notice.
//! Replay one seed with `BEDROCK_WRITE_LOG_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_lib::replication::Operation;
use bedrock_lib::replication::writer::{
    Ack, Group, Persistence, PersistenceMetrics, Settings, Write, Writer,
};
use bedrock_lib::storage::sim::{Access, Fault, MemoryFactory, SimEngine};
use bedrock_sim::harness;
use madsim::rand::{Rng, thread_rng};
use madsim::runtime::Handle;
use tokio::time::sleep;

const GROUPS: usize = 3;
const CLIENTS: usize = 3;
const ROUNDS: usize = 6;
/// No write fails.
const NEVER: u64 = u64::MAX;

/// The disk under the log store: `left` writes succeed, the next one fails with `fault`, then every call does.
struct Disk {
    left: AtomicU64,
    fault: Mutex<Fault>,
}

impl Disk {
    fn decide(&self, access: Access) -> Option<Fault> {
        match (self.left.load(Ordering::SeqCst), access) {
            (NEVER, _) => None,
            (0, _) => Some(Fault::Unavailable),
            (1, Access::Write) => {
                self.left.store(0, Ordering::SeqCst);
                Some(*self.fault.lock().unwrap())
            }
            (left, Access::Write) => {
                self.left.store(left - 1, Ordering::SeqCst);
                None
            }
            _ => None,
        }
    }
}

/// One group's namespace databases, and the writes it issued with the revision of each one it acknowledged.
#[derive(Default)]
struct Member {
    databases: MemoryFactory,
    writes: Mutex<BTreeMap<String, Option<u64>>>,
}

async fn start(
    group: usize,
    member: &Member,
    store: Arc<SimEngine>,
) -> Result<Arc<Writer>, String> {
    Writer::start(
        bedrock_lib::wall_ms,
        Persistence {
            factory: Arc::new(member.databases.clone()),
            retention: Default::default(),
            metrics: PersistenceMetrics::default(),
        },
        Group {
            id: 1,
            voters: vec![format!("group-{group}:7000")],
            writes: Vec::new(),
            domain: String::new(),
            group: group as u64,
            engine: store,
            peers: None,
            bootstrap: false,
            settings: Settings {
                // Acknowledged before the databases hold it, so only the log can bring it back.
                ack: Ack::Quorum,
                persist_interval_ms: 300,
                truncate_entries: 8,
                ..Settings::default()
            },
        },
    )
    .await
    .map_err(|error| format!("group {group} did not start: {error}"))
}

/// Issues `key`, recording the revision it was acknowledged at.
async fn put(writer: &Arc<Writer>, member: &Member, key: &str) -> Result<u64, String> {
    member
        .writes
        .lock()
        .unwrap()
        .entry(key.to_owned())
        .or_default();
    let write = Write {
        dataset: "quicksilver".into(),
        namespace: "infrastructure".into(),
        key: key.as_bytes().to_vec(),
        operation: Operation::Set(b"v".to_vec()),
        idempotency_key: Some(key.to_owned()),
        expected: None,
    };
    let revision = writer
        .commit(write)
        .await
        .map_err(|error| error.to_string())?;
    let mut writes = member.writes.lock().unwrap();
    match writes.insert(key.to_owned(), Some(revision)).flatten() {
        Some(acked) if acked != revision => Err(format!(
            "lost {key}: acknowledged as {acked}, now {revision}"
        )),
        _ => Ok(revision),
    }
}

/// After a restart: a new write must land after every acknowledged one, and every retry answer its first revision.
async fn check(
    group: usize,
    writer: &Arc<Writer>,
    member: &Member,
    round: usize,
) -> Result<u64, String> {
    let broken = |error| format!("group {group}, round {round}: {error}");
    put(writer, member, &format!("probe-{round}"))
        .await
        .map_err(broken)?;
    let keys: Vec<String> = member.writes.lock().unwrap().keys().cloned().collect();
    for key in keys {
        put(writer, member, &key).await.map_err(broken)?;
    }
    let mut revisions: Vec<u64> = member
        .writes
        .lock()
        .unwrap()
        .values()
        .flatten()
        .copied()
        .collect();
    revisions.sort_unstable();
    let count = revisions.len() as u64;
    if !revisions.iter().copied().eq(1..=count) {
        return Err(broken(format!("revisions are not gap-free: {revisions:?}")));
    }
    Ok(count)
}

/// Runs every round, and takes `lose` acknowledged batches back from the store at each crash.
async fn scenario(lose: usize) -> Result<Vec<String>, String> {
    let disk = Arc::new(Disk {
        left: AtomicU64::new(NEVER),
        fault: Mutex::new(Fault::Io),
    });
    let faults = disk.clone();
    let store = Arc::new(SimEngine::new(
        "raft",
        Arc::new(move |access| faults.decide(access)),
        None,
        lose > 0,
    ));
    let members: Arc<Vec<Member>> = Arc::new((0..GROUPS).map(|_| Member::default()).collect());
    let mut trace = Vec::new();
    for round in 0..ROUNDS {
        let node = Handle::current()
            .create_node()
            .name(format!("api-{round}"))
            .build();
        let (left, fault) = {
            let mut rng = thread_rng();
            let fault = if rng.gen_bool(0.5) {
                Fault::Io
            } else {
                Fault::Ambiguous
            };
            (rng.gen_range(10..80u64), fault)
        };
        let (disk_, store_, members_) = (disk.clone(), store.clone(), members.clone());
        let counts = node
            .spawn(async move {
                let mut writers = Vec::new();
                let mut counts = Vec::new();
                for (group, member) in members_.iter().enumerate() {
                    let writer = start(group, member, store_.clone()).await?;
                    counts.push(check(group, &writer, member, round).await?);
                    writers.push(writer);
                }
                *disk_.fault.lock().unwrap() = fault;
                disk_.left.store(left, Ordering::SeqCst);
                let mut clients = Vec::new();
                for (group, writer) in writers.iter().enumerate() {
                    for client in 0..CLIENTS {
                        let (writer, members) = (writer.clone(), members_.clone());
                        clients.push(tokio::spawn(async move {
                            for n in 0.. {
                                let key = format!("r{round}-c{client}-{n}");
                                if put(&writer, &members[group], &key).await.is_err() {
                                    return;
                                }
                                let pause = thread_rng().gen_range(0..20);
                                sleep(Duration::from_millis(pause)).await;
                            }
                        }));
                    }
                }
                for client in clients {
                    client.await.unwrap();
                }
                Ok::<_, String>(counts)
            })
            .await
            .unwrap()?;
        trace.push(format!("{counts:?} then {fault:?} after {left}"));
        Handle::current().kill(node.id());
        for member in members.iter() {
            member.databases.crash().unwrap();
        }
        store.crash(lose);
        disk.left.store(NEVER, Ordering::SeqCst);
    }
    Ok(trace)
}

#[allow(clippy::disallowed_methods)] // A fresh test thread resets the simulator's seeded std map hashing.
fn run(seed: u64, lose: usize) -> Result<Vec<String>, String> {
    std::thread::spawn(move || harness::run(seed, scenario(lose)))
        .join()
        .unwrap_or_else(|failure| std::panic::resume_unwind(failure))
}

fn seeds() -> Vec<u64> {
    std::env::var("BEDROCK_WRITE_LOG_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| (1..=20).collect())
}

#[test]
fn groups_sharing_a_log_keep_every_acknowledged_write_across_crashes() {
    for seed in seeds() {
        let first = run(seed, 0).unwrap_or_else(|error| {
            panic!(
                "{error}\nReplay: BEDROCK_WRITE_LOG_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test write_log -- --nocapture"
            )
        });
        assert_eq!(
            Ok(&first),
            run(seed, 0).as_ref(),
            "seed {seed} changed its trace"
        );
        println!("write_log seed {seed}: {first:?}");
    }
}

/// The harness must notice a store that loses batches it acknowledged.
#[test]
fn a_log_that_loses_synced_batches_is_caught() {
    for seed in seeds() {
        let error = run(seed, 3).expect_err("lost acknowledged batches went unnoticed");
        println!("write_log seed {seed}: {error}");
    }
}
