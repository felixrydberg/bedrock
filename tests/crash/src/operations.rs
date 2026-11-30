//! #104 / B-63: operating a real cluster while writes run. The harness starts a spare `bedrock-quicksilver` and
//! `bedrock-cdn` (scale out), drains one original node of each through the operator path (`CellControl.Write` over
//! mutual TLS with the operator token), checks that each drained node's disk holds nothing, removes it, and then restarts
//! every remaining process in turn. Through the scale-out and drains, the directory must keep each range held by its
//! dataset's replica count of owners (`node::default_replicas`: 3 for Quicksilver, 2 for the CDN), and no handoff may
//! leave one without a serving owner. The run then ends as a crash run does: convergence, every node's disk checked
//! against the history, and the damage checks. The operations are the faults, so no fault drivers run.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bedrock_lib::admin::Admin;
use bedrock_lib::reconciliation::drain::{Drain, Scope, State};
use bedrock_lib::replication::pb;
use bedrock_lib::transport::{Class, Peers};
use bedrock_sim::history::{OwnerState, Placement, Violation, check_handoff};
use tokio::time::sleep;

use super::{
    CELL, Cluster, Kind, LIVENESS_BOUND, Node, Options, Outcome, Run, TOKEN, WRITERS, checks_fire,
    inspect, liveness, placement, ready, run_with, sampler, supervisor, unplaced, verify, writer,
};

/// Started only for the scale-out.
const SPARES: [&str; 2] = ["quicksilver-4", "cdn-4"];
/// Drained through the operator path, then removed.
const DRAINED: [&str; 2] = ["quicksilver-3", "cdn-3"];

pub async fn run(options: Options) -> Result<Outcome, Violation> {
    let cluster = Cluster::with(
        options,
        &[
            (Kind::Relay, "relay", 3),
            (Kind::Quicksilver, "quicksilver", 4),
            (Kind::Cdn, "cdn", 4),
        ],
    )
    .await;
    run_with(cluster, &SPARES, drive).await
}

fn broke(invariant: &'static str, detail: String) -> Violation {
    Violation { invariant, detail }
}

/// Waits until `done` holds, or fails with what `waiting` last said.
async fn until(
    run: &Run,
    mut done: impl AsyncFnMut() -> Result<(), Violation>,
) -> Result<(), Violation> {
    let deadline = Instant::now() + LIVENESS_BOUND;
    loop {
        if let Some(violation) = run.failure.lock().unwrap().clone() {
            return Err(violation);
        }
        match done().await {
            Ok(()) => return Ok(()),
            Err(why) if Instant::now() >= deadline => return Err(why),
            Err(_) => sleep(Duration::from_millis(500)).await,
        }
    }
}

fn settled(run: &Run) -> Result<(), Violation> {
    unplaced(run).map_or(Ok(()), Err)
}

/// Whether `dataset`'s directory lists `node` anywhere.
fn listed(run: &Run, dataset: &str, node: &str) -> Result<bool, Violation> {
    run.views
        .read(dataset, |view| view.directory(dataset))
        .map(|directory| directory.values().flatten().any(|o| o.node == node))
        .map_err(|error| broke("RedundancyRestored", format!("no {dataset} view: {error}")))
}

/// Runs through the scale-out and the drains, while no process is down: each range keeps its dataset's replica count of
/// owners holding its data (`ready` or `leaving`), and no change of the directory leaves a range without a serving owner.
async fn redundancy(run: Arc<Run>) {
    let mut before: [Option<Placement>; 2] = [None, None];
    let healthy: BTreeSet<String> = run.cluster.nodes.iter().map(|n| n.name.clone()).collect();
    while !run.failed() {
        sleep(Duration::from_millis(500)).await;
        for (i, dataset) in ["quicksilver", "cdn"].into_iter().enumerate() {
            let Ok(directory) = run.views.read(dataset, |view| view.directory(dataset)) else {
                continue;
            };
            let placed = placement(&directory);
            for (range, owners) in &placed {
                let holding = owners
                    .iter()
                    .filter(|(_, state)| *state != OwnerState::Populating)
                    .count();
                if holding < bedrock_lib::node::default_replicas(dataset) {
                    run.check(Err(broke(
                        "DrainKeepsRedundancy",
                        format!("{dataset} range {range:x?} fell to {owners:?}"),
                    )));
                }
            }
            if let Some(earlier) = &before[i] {
                run.check(check_handoff(earlier, &placed, &healthy));
            }
            before[i] = Some(placed);
        }
    }
}

/// One operator write of drain record `id` into `service`'s namespace, through any cell relay; `None` cancels.
async fn order(run: &Run, service: &str, id: &str, record: Option<Drain>) -> Result<(), Violation> {
    let peers = Peers::new(&Admin::new()).with_tls(Some(run.cluster.tls.clone()));
    let issued = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let request = pb::ControlWrite {
        namespace: bedrock_lib::membership::namespace(service, CELL),
        key: Drain::key(id).into_bytes(),
        value: record.as_ref().map(Drain::encode),
        expected: None,
        expected_term: 0,
        idempotency_key: format!("{issued}:crash-drain-{id}"),
    };
    let mut last = String::new();
    for relay in run.cluster.addresses(Kind::Relay).iter().cycle().take(30) {
        let mut call = tonic::Request::new(request.clone());
        call.metadata_mut()
            .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
        let channel = peers
            .channel(relay, Class::Control)
            .map_err(|e| broke("OperatorWrite", e.to_string()))?;
        let mut control = pb::cell_control_client::CellControlClient::new(channel);
        match tokio::time::timeout(Duration::from_secs(12), control.write(call)).await {
            Ok(Ok(written)) => {
                run.record(format!(
                    "drain {id} {} at revision {}",
                    if record.is_some() {
                        "ordered"
                    } else {
                        "cancelled"
                    },
                    written.into_inner().revision
                ));
                return Ok(());
            }
            Ok(Err(status)) => last = status.to_string(),
            Err(_) => last = "timed out".into(),
        }
        sleep(Duration::from_millis(500)).await;
    }
    Err(broke(
        "OperatorWrite",
        format!("drain {id} write failed: {last}"),
    ))
}

/// Kills `node` and checks that each of its datasets opens and holds no record. While one still does, the node is
/// restarted and given time to rejoin and apply its revokes before the next look.
async fn emptied(run: &Run, node: &Node) -> Result<(), Violation> {
    let deadline = Instant::now() + LIVENESS_BOUND;
    loop {
        run.cluster.kill(node);
        let (_, hashes) = inspect(node);
        let left: Vec<_> = node
            .kind
            .datasets()
            .iter()
            .filter(|dataset| hashes.get(*dataset).is_none_or(|held| !held.is_empty()))
            .collect();
        if left.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(broke(
                "DrainLeavesNothing",
                format!(
                    "drained {} still holds, or cannot show, {left:?}",
                    node.name
                ),
            ));
        }
        run.cluster.start(node);
        sleep(Duration::from_secs(2)).await;
        while !ready(node).await && Instant::now() < deadline {
            sleep(Duration::from_millis(500)).await;
        }
    }
}

fn node<'a>(run: &'a Run, name: &str) -> &'a Arc<Node> {
    run.cluster.nodes.iter().find(|n| n.name == name).unwrap()
}

async fn drive(run: &Arc<Run>) -> Result<Outcome, Violation> {
    tokio::spawn(supervisor(run.clone()));
    tokio::spawn(sampler(run.clone()));
    for id in 0..WRITERS {
        tokio::spawn(writer(run.clone(), id));
    }
    until(run, async || settled(run)).await?;
    let watcher = tokio::spawn(redundancy(run.clone()));
    run.record("placed".into());

    // Scale out: the spares join and take ranges.
    for name in SPARES {
        run.out.lock().unwrap().remove(name);
        run.cluster.start(node(run, name));
    }
    until(run, async || {
        for (name, dataset) in SPARES.iter().zip(["quicksilver", "cdn"]) {
            if !listed(run, dataset, name)? {
                return Err(broke("RedundancyRestored", format!("{name} has no range")));
            }
        }
        settled(run)
    })
    .await?;
    run.record("scaled out".into());

    // Drain one original node of each dataset through the operator path, then remove it.
    for (name, service) in DRAINED.iter().zip(["quicksilver", "cdn"]) {
        let record = Drain {
            scope: Scope::Node((*name).into()),
            datasets: Vec::new(),
            namespace: None,
            state: State::Draining,
            rate: 2,
        };
        order(run, service, name, Some(record)).await?;
    }
    until(run, async || {
        for (name, dataset) in DRAINED.iter().zip(["quicksilver", "cdn"]) {
            if listed(run, dataset, name)? {
                return Err(broke(
                    "DrainCompletes",
                    format!("{name} still holds ranges"),
                ));
            }
        }
        settled(run)
    })
    .await?;
    for name in DRAINED {
        let drained = node(run, name);
        run.busy.lock().unwrap().push(name.into());
        emptied(run, drained).await?;
        run.out.lock().unwrap().insert(name.into());
        run.busy.lock().unwrap().retain(|busy| busy != name);
    }
    run.record("drained and removed".into());
    // Kills may outlast the grace period, which moves ranges like a crash does; the drain criteria end here.
    watcher.abort();

    // Rolling restart: every process in turn, each back and placement settled before the next.
    for node in run.active() {
        run.busy.lock().unwrap().push(node.name.clone());
        run.record(format!("restart: kill {}", node.name));
        run.cluster.kill(&node);
        sleep(Duration::from_secs(1)).await;
        run.cluster.start(&node);
        run.busy.lock().unwrap().retain(|busy| *busy != node.name);
        until(run, async || {
            if !ready(&node).await {
                return Err(broke(
                    "RedundancyRestored",
                    format!("{} is not ready", node.name),
                ));
            }
            settled(run)
        })
        .await?;
    }
    run.record("rolling restart".into());

    liveness(run).await?;
    verify(run).await?;
    checks_fire(run)?;
    let history = run.history.lock().unwrap();
    Ok(Outcome {
        acknowledged: history.streams().map(|s| history.head(s) as usize).sum(),
        kills: run
            .log
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains(" kill "))
            .count(),
    })
}
