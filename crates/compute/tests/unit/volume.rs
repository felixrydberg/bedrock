use std::collections::BTreeMap;
use std::sync::Arc;

use bedrock_lib::actors::{ActorId, Dc, Regions, Topology};
use bedrock_lib::client::Table;
use bedrock_lib::placement::{Owner, State as OwnerState};
use bedrock_lib::replication::pb::Member;
use bedrock_lib::transport::Peers;

use super::*;

#[test]
fn an_entry_commits_on_two_voting_slots_once_the_noop_does() {
    let voting = [true; 3];
    assert_eq!(quorum_point(&[5, 3, 0], &voting, 3), Some(3));
    assert_eq!(quorum_point(&[7, 6, 5], &voting, 3), Some(6));
    // Two slots hold only entries before the no-op: an older epoch's entry never counts on its own.
    assert_eq!(quorum_point(&[5, 2, 2], &voting, 3), None);
    // A repaired slot's acknowledgement counts towards no quorum.
    assert_eq!(quorum_point(&[5, 5, 0], &[true, false, true], 3), None);
}

/// #245: two relays, one of them listed twice, are no majority of a cell's three.
#[tokio::test]
async fn closing_a_namespace_needs_three_different_relays() {
    let peers = Arc::new(Peers::new(&bedrock_lib::admin::Admin::new()));
    let relays = ["a:1", "a:1", "b:1"].map(str::to_owned);
    let error = close(&peers, &relays, "cell", "ns").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

/// #126 / S-18: a maximum entry moved at the floor rate still makes its deadline, so it is not resent forever on a slow
/// link or host; a heartbeat keeps the short one.
#[test]
fn a_call_deadline_allows_moving_its_bytes_at_the_floor_rate() {
    assert_eq!(deadline(0), CALL);
    let transfer = Duration::from_secs_f64(MAX_ENTRY_BYTES as f64 / FLOOR_BYTES_PER_SEC as f64);
    assert!(deadline(MAX_ENTRY_BYTES) >= CALL + transfer - Duration::from_millis(1));
    assert!(deadline(LOG_PAGE_BYTES) > deadline(MAX_ENTRY_BYTES));
}

fn topology(cells: &[&str]) -> (Regions, Topology) {
    let topology = Topology {
        format_version: 1,
        region: "eu".into(),
        version: 1,
        dcs: vec![Dc {
            name: "dc1".into(),
            cells: cells.iter().map(|c| (*c).into()).collect(),
        }],
        ..Default::default()
    };
    (BTreeMap::from([("eu".into(), topology.clone())]), topology)
}

/// A cell's `volume` table with one range whose owners are `nodes`, in order.
fn table(cell: &str, nodes: &[&str]) -> Arc<Table> {
    let members = nodes
        .iter()
        .map(|n| {
            let member = Member {
                node_id: (*n).into(),
                service: "volume".into(),
                cell: cell.into(),
                address: format!("{n}.{cell}:7000"),
                ..Default::default()
            };
            ((*n).to_string(), member)
        })
        .collect();
    let owners = nodes
        .iter()
        .map(|n| Owner {
            node: (*n).into(),
            state: OwnerState::Ready,
        })
        .collect();
    Arc::new(Table {
        revision: 1,
        current: true,
        members,
        directories: BTreeMap::from([("volume".into(), BTreeMap::from([(0, owners)]))]),
    })
}

#[test]
fn slots_map_to_the_owner_at_their_occurrence_in_the_cell() {
    // Two cells: one of them holds two slots, which take its first and second owner.
    let (regions, topology) = topology(&["a", "b"]);
    let id = ActorId::from_name(&regions, "eu", "ns", "x").unwrap();
    let tables = BTreeMap::from([
        ("a".into(), table("a", &["a1", "a2"])),
        ("b".into(), table("b", &["b1", "b2"])),
    ]);
    let slots = slot_nodes(&id, &topology, &tables).unwrap();
    let cells = bedrock_lib::actors::slots(&id, &topology).unwrap();
    let twice = cells[0];
    assert_eq!(cells[2], twice, "the third slot wraps to the first cell");
    assert_eq!(slots[0].address, format!("{twice}1.{twice}:7000"));
    assert_eq!(slots[2].address, format!("{twice}2.{twice}:7000"));
    assert_eq!(slots[1].identity.node_id, format!("{}1", cells[1]));
    assert_eq!(
        slots[1].identity.host,
        format!("{}1.{}", cells[1], cells[1])
    );

    // A missing sibling table is unavailable, not a guess.
    let tables = BTreeMap::from([("a".into(), table("a", &["a1", "a2"]))]);
    let missing = slot_nodes(&id, &topology, &tables);
    assert!(matches!(missing, Err(Error::Unavailable(_))));
}

#[test]
fn an_unreachable_cell_with_one_slot_is_placed_as_a_slot_that_fails() {
    let (regions, three) = topology(&["a", "b", "c"]);
    let id = ActorId::from_name(&regions, "eu", "ns", "x").unwrap();
    let cells = bedrock_lib::actors::slots(&id, &three).unwrap();
    let lost = cells[1];
    let tables: BTreeMap<String, Arc<Table>> = cells
        .iter()
        .filter(|c| **c != lost)
        .map(|c| ((*c).to_string(), table(c, &[&format!("{c}1")])))
        .collect();
    let slots = slot_nodes_without(&id, &three, &tables, Some(lost)).unwrap();
    assert_eq!(slots[1].cell, lost);
    assert!(slots[1].address.is_empty(), "nothing to dial");
    assert_eq!(slots[0].address, format!("{0}1.{0}:7000", cells[0]));

    // A cell holding two slots of a two-cell DC is never left out: the remaining slot is no quorum.
    let (regions, two) = topology(&["a", "b"]);
    let id = ActorId::from_name(&regions, "eu", "ns", "x").unwrap();
    let cells = bedrock_lib::actors::slots(&id, &two).unwrap();
    let other = cells[1];
    let tables = BTreeMap::from([(other.to_string(), table(other, &[&format!("{other}1")]))]);
    let missing = slot_nodes_without(&id, &two, &tables, Some(cells[0]));
    assert!(matches!(missing, Err(Error::Unavailable(_))));
}

/// A state whose log holds entries 1 ..= `n` of `bytes` each at epoch 1, the first being the claim's no-op.
fn state(n: u64, bytes: usize) -> State {
    let mut state = State {
        noop: 1,
        ..State::empty()
    };
    for seq in 1..=n {
        let entry = pb::Entry {
            seq,
            epoch: 1,
            changes: vec![pb::Change {
                key: Vec::new(),
                value: Some(vec![0; bytes].into()),
            }],
            ..Default::default()
        };
        state.pending += entry.encoded_len();
        state.log.push_back(entry);
    }
    state
}

#[test]
fn pruning_keeps_the_entry_each_slot_holds_last() {
    let mut state = state(3, 0);
    for i in 0..SLOTS {
        state.ack(i, 3, true, 0);
    }
    assert_eq!(state.commit, 3);
    // A commit-only append resends entry 3, so it stays.
    assert_eq!(state.base, 2);
    assert!(state.entry(3).is_some());
    assert_eq!(state.pending, 0);
}

#[test]
fn alarms_follow_the_commit_point_and_survive_log_pruning() {
    let mut state = state(8, 0);
    for (seq, at_ms) in [
        (2, Some(100)),
        (3, None),
        (4, Some(200)),
        (6, None),
        (7, Some(300)),
    ] {
        let entry = &mut state.log[seq - 1];
        entry.kind = Kind::Data as i32;
        entry.alarm = Some(pb::Alarm { at_ms });
    }
    state.pending = state.log.iter().map(Message::encoded_len).sum();

    state.ack(0, 2, true, 0);
    state.ack(1, 1, true, 0);
    assert_eq!(state.commit, 1);
    assert_eq!(state.alarm_ms, None, "the pending set is not committed");
    state.ack(1, 2, true, 0);
    assert_eq!(state.alarm_ms, Some(100));

    for i in 0..SLOTS {
        state.ack(i, 3, true, 0);
    }
    assert_eq!(
        state.alarm_ms, None,
        "the clear precedes a pending reschedule"
    );
    for i in 0..SLOTS {
        state.ack(i, 5, true, 0);
    }
    assert!(state.entry(4).is_none(), "the reschedule was pruned");
    assert_eq!(state.alarm_ms, Some(200));

    // A quorum commits both a clear and a reschedule in one advance; the later entry wins.
    for i in 0..SLOTS {
        state.ack(i, 8, true, 0);
    }
    assert_eq!(state.commit, 8);
    assert!(state.entry(7).is_none(), "the final reschedule was pruned");
    assert_eq!(state.alarm_ms, Some(300));
}

#[test]
fn committed_entries_kept_for_a_lagging_slot_stay_within_the_byte_budget() {
    let mut state = state(30, 3 << 20);
    for i in 0..2 {
        state.ack(i, 30, true, 0);
    }
    assert_eq!(state.commit, 30);
    assert!(state.retained <= RETAIN_BYTES, "{}", state.retained);
    assert!(
        state.base > 0,
        "slot 2 holds nothing, but the budget drops entries"
    );
}

/// A 200 MiB entry goes to three slots. Copying it for each held the state lock, or the memory of three copies, for so
/// long that the host sent no heartbeat and fenced a healthy writer (#208).
#[tokio::test]
async fn appends_share_the_logs_values_instead_of_copying_them() {
    let shared = writer(state(1, 1 << 20)).shared.clone();
    let state = shared.lock();
    let value = |entry: &pb::Entry| entry.changes[0].value.as_ref().unwrap().as_ptr();
    let logged = value(state.entry(1).unwrap());
    for i in 0..SLOTS {
        let Next::Send(request) = state.request(&shared, i, false) else {
            panic!("slot {i} lacks entry 1");
        };
        assert_eq!(value(&request.entries[0]), logged);
    }
}

/// A decoded value is a slice of the whole page: one small entry kept for a lagging slot must not keep the page (#208).
#[test]
fn a_recovered_entry_does_not_keep_its_page_in_memory() {
    let entries = state(1, 1 << 20).log.into();
    let page = prost::bytes::Bytes::from(
        pb::LogReply {
            entries,
            ..Default::default()
        }
        .encode_to_vec(),
    );
    let reply = pb::LogReply::decode(page.clone()).unwrap();
    let mut log = Vec::new();
    extend(&mut log, reply.entries).unwrap();
    assert_eq!(log[0].changes[0].value.as_ref().unwrap().len(), 1 << 20);
    assert!(page.is_unique());
}

#[test]
fn the_largest_committed_entry_stays_available_to_announce_its_commit() {
    let mut state = state(1, RETAIN_BYTES + 1);
    state.ack(0, 1, true, 0);
    state.ack(1, 1, true, 0);
    assert_eq!(state.commit, 1);
    assert!(
        state.entry(1).is_some(),
        "an idle commit-only append must still name entry 1"
    );
    assert_eq!(state.base, 0);
}

#[test]
fn a_join_guard_leaves_the_heartbeat_set_when_dropped() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let peers = Arc::new(bedrock_lib::transport::Peers::new(
            &bedrock_lib::admin::Admin::new(),
        ));
        let host = Host::start(peers, pb::Holder::default());
        let slot = |i: usize| Slot {
            cell: format!("c{i}"),
            address: format!("10.0.0.{i}:7000"),
            identity: tls::Identity {
                service: "volume".into(),
                cell: format!("c{i}"),
                node_id: format!("v{i}"),
                host: format!("10.0.0.{i}"),
            },
        };
        let slots = [slot(0), slot(1), slot(2)];
        // Registration is owned by the guard before any heartbeat await, so a cancelled open cannot leak it.
        let first = host.join(&slots, &pb::Actor::default());
        let second = host.join(&slots, &pb::Actor::default());
        assert_eq!(host.lock().len(), 3);
        drop(first);
        assert_eq!(host.lock().len(), 3, "another writer still uses the nodes");
        drop(second);
        assert!(host.lock().is_empty());

        // A guard that claimed ends those claims' leases: the nodes stay until a heartbeat carries them.
        let mut third = host.join(&slots, &pb::Actor::default());
        third.claimed.extend([4, 7]);
        drop(third);
        let nodes = host.lock();
        assert_eq!(nodes.len(), 3);
        for node in nodes.values() {
            assert_eq!(node.users, 0);
            let epochs: Vec<u64> = node.ended.iter().map(|e| e.epoch).collect();
            assert_eq!(epochs, [4, 7]);
        }
        drop(nodes);

        // An unreachable slot's placeholder can never record an ending, so none is queued for it.
        let mut lost = slots.clone();
        lost[2].address = String::new();
        let mut fourth = host.join(&lost, &pb::Actor::default());
        fourth.claimed.push(9);
        drop(fourth);
        assert!(!host.lock().contains_key(""));

        // Retiring an unreachable idle node past DEAD_NODE stops active polling, but preserves its
        // unacknowledged endings so the first heartbeat after a later join still delivers them.
        let now = bedrock_lib::monotonic_now();
        assert_eq!(
            host.active_slots(now + Duration::from_secs(1)).len(),
            3,
            "freshly queued endings still get a DEAD_NODE retry window"
        );
        assert!(
            host.active_slots(now + Duration::from_secs(7)).is_empty(),
            "idle dead nodes leave the active heartbeat set past DEAD_NODE"
        );
        assert!(host.lock().is_empty());

        let fifth = host.join(&slots, &pb::Actor::default());
        let restored = host.lock();
        for slot in &slots {
            let epochs: Vec<u64> = restored[&slot.address]
                .restored_ended
                .iter()
                .map(|e| e.epoch)
                .collect();
            assert!(
                epochs.contains(&4) && epochs.contains(&7),
                "rejoining {} must restore stashed endings, got {epochs:?}",
                slot.address
            );
        }
        drop(restored);
        drop(fifth);
    });
}

#[test]
fn fresh_endings_share_heartbeat_capacity_with_a_restored_backlog() {
    let ended = |epoch| pb::Ended { actor: None, epoch };
    let restored: Vec<pb::Ended> = (1..=300).map(ended).collect();
    let fresh: Vec<pb::Ended> = (1001..=1004).map(ended).collect();
    let batch = select_ended(&fresh, &restored, 10);
    let epochs: Vec<u64> = batch.iter().map(|e| e.epoch).collect();
    assert_eq!(epochs, [1001, 1002, 1003, 1004, 1, 2, 3, 4, 5, 6]);

    // When both queues exceed half the batch, fresh claims get half and restored gets the other half.
    let many_fresh: Vec<pb::Ended> = (2001..=2020).map(ended).collect();
    let split = select_ended(&many_fresh, &restored, 10);
    let split_epochs: Vec<u64> = split.iter().map(|e| e.epoch).collect();
    assert_eq!(split_epochs, [2001, 2002, 2003, 2004, 2005, 1, 2, 3, 4, 5]);
}

/// #124 / S-16: a heartbeat drops the endings the slot recorded and moves the refused ones behind those not yet sent.
#[test]
fn refused_endings_wait_behind_the_unsent_ones() {
    let ended = |epoch| pb::Ended { actor: None, epoch };
    let mut queue: Vec<pb::Ended> = (1..=5).map(ended).collect();
    let sent: Vec<pb::Ended> = (1..=3).map(ended).collect();
    requeue(&mut queue, &sent, &[ended(2)]);
    let epochs: Vec<u64> = queue.iter().map(|e| e.epoch).collect();
    assert_eq!(epochs, [4, 5, 1, 3]);
}

#[test]
fn the_lease_deadline_follows_the_second_newest_acknowledged_heartbeat() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let peers = Arc::new(bedrock_lib::transport::Peers::new(
            &bedrock_lib::admin::Admin::new(),
        ));
        let host = Host::start(peers, pb::Holder::default());
        let slot = |i: usize| Slot {
            cell: format!("c{i}"),
            address: format!("10.0.0.{i}:7000"),
            identity: tls::Identity {
                service: "volume".into(),
                cell: format!("c{i}"),
                node_id: format!("v{i}"),
                host: format!("10.0.0.{i}"),
            },
        };
        let slots = [slot(0), slot(1), slot(2)];
        let _joined = host.join(&slots, &pb::Actor::default());
        let now = bedrock_lib::monotonic_now();
        let slots = slots.map(|slot| (slot, now));
        assert_eq!(host.deadline(&slots), None, "no acknowledgement yet");
        let sent = [
            now,
            now + Duration::from_secs(1),
            now + Duration::from_secs(2),
        ];
        for ((slot, _), sent) in slots.iter().zip(sent) {
            let mut nodes = host.lock();
            let node = nodes.get_mut(&slot.address).unwrap();
            node.runs = vec![(now, sent)];
        }
        // Two slots must have acknowledged within FENCE: the lease ends FENCE after the second newest.
        assert_eq!(host.deadline(&slots), Some(sent[1] + FENCE));
    });
}

/// A writer over unreachable slots whose heartbeats all count as just acknowledged, with no slot tasks.
fn writer(mut state: State) -> Writer {
    let peers = Arc::new(bedrock_lib::transport::Peers::new(
        &bedrock_lib::admin::Admin::new(),
    ));
    let host = Host::start(peers, pb::Holder::default());
    let slots: [Slot; SLOTS] = std::array::from_fn(|i| Slot {
        cell: format!("c{i}"),
        address: format!("10.0.0.{i}:7000"),
        identity: tls::Identity {
            service: "volume".into(),
            cell: format!("c{i}"),
            node_id: format!("v{i}"),
            host: format!("10.0.0.{i}"),
        },
    });
    let joined = host.join(&slots, &pb::Actor::default());
    let now = bedrock_lib::monotonic_now();
    for node in host.lock().values_mut() {
        node.runs = vec![(now, now)];
    }
    state.proof = [Some(now); SLOTS];
    Writer {
        shared: Arc::new(Shared {
            joined,
            actor: pb::Actor::default(),
            epoch: 1,
            version: 0,
            deleting: false,
            state: Mutex::new(state),
            changed: Arc::new(Notify::new()),
        }),
        tasks: Vec::new(),
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn a_waiter_woken_by_a_late_acknowledgement_after_the_fence_fails() {
    runtime().block_on(async {
        let writer = writer(state(3, 0));
        let waiter = writer.wait(|s| (s.commit >= 3).then_some(3));
        let fence_then_ack = async {
            tokio::task::yield_now().await;
            let mut state = writer.shared.lock();
            writer.shared.fence(&mut state, "test");
            for i in 0..2 {
                state.ack(i, 3, true, 0);
            }
            drop(state);
            writer.shared.changed.notify_waiters();
        };
        let (result, ()) = tokio::join!(waiter, fence_then_ack);
        assert!(matches!(result, Err(Error::Fenced(_))), "{result:?}");
        assert_eq!(writer.committed(), 3, "the late acknowledgement did commit");
    });
}

#[test]
fn a_writer_with_fewer_than_two_slots_taking_appends_stops_serving() {
    runtime().block_on(async {
        let writer = writer(state(1, 0));
        assert!(writer.serving());
        writer.shared.lose(0, "test");
        assert!(writer.serving(), "two slots still take appends");
        writer.shared.lose(2, "corrupt");
        assert!(!writer.serving());
        let pending = writer.wait(|s| (s.commit >= 1).then_some(()));
        // The error says why: the first reason, which a later fence does not replace.
        writer.shared.fence(&mut writer.shared.lock(), "later");
        let error = pending.await.unwrap_err().to_string();
        assert!(
            error.starts_with(
                "the writer stopped serving: slot 2 dropped: corrupt; fewer than two voting slots"
            ),
            "{error}"
        );
    });
}

/// #259: a node that seals any range voids the proofs of every actor on it. A writer with only two slots left keeps the
/// lease its last heartbeats gave it while it proves them again, but no later heartbeat extends it.
#[tokio::test(start_paused = true)]
async fn a_seal_leaves_a_writer_the_lease_it_had() {
    let writer = writer(state(1, 0));
    let host = &writer.shared.joined.host;
    let slots = &writer.shared.joined.slots;
    writer.shared.lock().proof[2] = None;
    let proof = bedrock_lib::monotonic_now();
    let answered = |i: usize, sent, seals| {
        let mut nodes = host.lock();
        let node = nodes.get_mut(&slots[i].address).unwrap();
        node.answered(sent, bedrock_lib::monotonic_now(), seals);
    };
    // The node seals one range after another, faster than the writer proves its slots.
    for seals in 1..=3 {
        tokio::time::sleep(HEARTBEAT).await;
        let now = bedrock_lib::monotonic_now();
        answered(0, now, 0);
        answered(1, now, seals);
        assert!(host.unproven(&slots[1], Some(proof)));
        assert!(writer.serving(), "the lease outlives the seal");
    }
    // An answer that a later one overtook starts no run.
    let runs = host.lock()[&slots[1].address].runs.clone();
    answered(1, proof, 0);
    assert_eq!(host.lock()[&slots[1].address].runs, runs);
    tokio::time::sleep(FENCE - 3 * HEARTBEAT).await;
    answered(0, bedrock_lib::monotonic_now(), 0);
    assert!(
        !writer.serving(),
        "a heartbeat after the seal extended the lease"
    );
}

/// #245: a volume node that names the actor's namespace as closed stops its writer for good, although its heartbeats
/// still hold the lease. An actor of another kind with the same namespace ID goes on.
#[tokio::test(start_paused = true)]
async fn a_closed_namespace_stops_its_writers() {
    let writer = writer(state(1, 0));
    let host = &writer.shared.joined.host;
    let mut actor = writer.shared.actor.clone();
    let close = |namespace: &str| host.closed.lock().unwrap().insert(namespace.into());
    close("another");
    assert!(writer.serving());
    close(&actor.namespace);
    assert!(!writer.serving());
    host.closed.lock().unwrap().clear();
    assert!(!writer.serving(), "a stopped writer serves again");
    close(&actor.namespace);
    assert!(host.closed(&actor));
    actor.kind = bedrock_lib::actors::Kind::Kv as i32;
    assert!(!host.closed(&actor));
}

/// #217: a slot that has not taken the claim would let another host claim, and so would one whose heartbeats paused since
/// it last showed its promise. Neither holds the lease.
#[test]
fn a_slot_without_a_proof_from_this_run_of_heartbeats_holds_no_lease() {
    runtime().block_on(async {
        let writer = writer(state(1, 0));
        let host = &writer.shared.joined.host;
        let slots = &writer.shared.joined.slots;
        let sent = writer.shared.lock().proof[2].take();
        assert!(host.unproven(&slots[2], None));
        assert!(!host.unproven(&slots[1], sent));
        assert!(writer.serving(), "slots 0 and 1 hold the lease");
        let later = sent.unwrap() + Duration::from_millis(1);
        host.lock().get_mut(&slots[1].address).unwrap().runs = vec![(later, later)];
        assert!(host.unproven(&slots[1], sent));
        assert!(
            !writer.serving(),
            "only slot 0 refuses another host's claim"
        );
    });
}

/// #124 / S-16 seeds 1–3: one slot lost and another repaired leave one voter, so nothing commits again; the writer
/// fences, so a new claim can take the actor, rather than holding it unavailable while its lease lives.
#[test]
fn a_writer_left_with_one_voting_slot_stops_serving() {
    runtime().block_on(async {
        let writer = writer(state(1, 0));
        {
            let mut state = writer.shared.lock();
            state.ack(1, 1, false, 0);
            assert!(!writer.shared.fence_without_quorum(&mut state, "test"));
        }
        assert!(writer.serving(), "slots 0 and 2 still vote");
        writer.shared.lose(0, "test");
        assert!(!writer.serving(), "only slot 2 votes");
    });
}

/// #77 / B-58: a slot repaired while this writer held the actor keeps a floor at or above its epoch, so the writer stops
/// and the next claim lifts it; a claim above the floor waits for its own commit instead.
#[test]
fn a_writer_stops_for_a_slot_repaired_at_or_above_its_epoch() {
    let slot = |voting, reserved| pb::Slot {
        voting,
        reserved,
        ..Default::default()
    };
    assert!(repaired_above(&slot(false, 4), 4));
    assert!(!repaired_above(&slot(false, 3), 4), "this claim lifts it");
    assert!(!repaired_above(&slot(true, 9), 4));
}

#[test]
fn a_lost_slots_stale_acknowledgement_commits_nothing() {
    let mut state = state(10, 0);
    for i in 0..SLOTS {
        state.ack(i, 1, true, 0);
    }
    state.ack(2, 10, true, 0);
    assert_eq!(state.commit, 1);
    // Slot 2 stops taking appends (wiped, say); its 10 may be gone.
    state.lost[2] = true;
    state.ack(0, 5, true, 0);
    state.ack(1, 3, true, 0);
    assert_eq!(state.commit, 3, "only slots 0 and 1 count");
}

#[test]
fn an_unknown_refusal_code_counts_for_no_quorum() {
    let answer = |refused| {
        Ok(pb::Answer {
            refused,
            slot: Some(pb::Slot {
                voting: true,
                ..Default::default()
            }),
        })
    };
    assert!(counts(&answer(Refusal::None as i32)));
    let unknown = answer(99);
    assert!(!counts(&unknown));
    assert_eq!(refused(unknown.as_ref().unwrap()), None);
}

#[test]
fn one_tombstone_stops_a_claim_but_a_deletion_claims_past_it_until_two() {
    let answer = |refusal: Refusal| {
        Ok(pb::Answer {
            refused: refusal as i32,
            slot: Some(pb::Slot::default()),
        })
    };
    let one = vec![(0, answer(Refusal::Deleted)), (1, answer(Refusal::None))];
    assert!(matches!(buried(Kind::Noop, &one), Err(Error::Deleted)));
    assert!(matches!(buried(Kind::Move, &one), Err(Error::Deleted)));
    assert!(buried(Kind::Delete, &one).is_ok());
    let two = vec![(0, answer(Refusal::Deleted)), (2, answer(Refusal::Deleted))];
    assert!(matches!(buried(Kind::Delete, &two), Err(Error::Deleted)));
}
