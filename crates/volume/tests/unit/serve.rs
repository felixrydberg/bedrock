use std::collections::BTreeMap;

use bedrock_lib::placement::{Owner, State};
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::volume::volume_server::Volume;
use tonic::Code;

use super::*;

fn actor() -> pb::Actor {
    pb::Actor {
        namespace: "ns".into(),
        id: format!("eu_{}a", "c".repeat(25)),
        kind: 0,
    }
}

fn service(state: State) -> Service {
    let store = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    let service = Service::new(&Admin::new(), store, "volume-1", "cell-1", "dc1").unwrap();
    let owner = Owner {
        node: "volume-1".into(),
        state,
    };
    *service.directory.write().unwrap() = BTreeMap::from([(0, vec![owner])]);
    service
}

/// A populating owner refuses reservations, claims and appends outright (`Voting` and `Takes` in `volume.tla`); a ready
/// or leaving owner serves them.
#[tokio::test]
async fn only_ready_or_leaving_owners_serve_slot_requests() {
    let holder = pb::Holder {
        cell: "cell-1".into(),
        host: "h".into(),
    };
    let reserve = || {
        Request::new(pb::ReserveRequest {
            actor: Some(actor()),
            epoch: 1,
            version: 0,
        })
    };
    let claim = || {
        Request::new(pb::ClaimRequest {
            actor: Some(actor()),
            holder: Some(holder.clone()),
            epoch: 1,
            version: 0,
        })
    };
    let append = || {
        Request::new(pb::AppendRequest {
            actor: Some(actor()),
            holder: Some(holder.clone()),
            epoch: 1,
            entries: vec![pb::Entry {
                seq: 1,
                epoch: 1,
                ..Default::default()
            }],
            ..Default::default()
        })
    };
    let populating = service(State::Populating);
    for code in [
        populating.reserve(reserve()).await.unwrap_err().code(),
        populating.claim(claim()).await.unwrap_err().code(),
        populating.append(append()).await.unwrap_err().code(),
    ] {
        assert_eq!(code, Code::FailedPrecondition);
    }
    for state in [State::Ready, State::Leaving] {
        let owner = service(state);
        assert!(owner.reserve(reserve()).await.is_ok());
        assert!(owner.claim(claim()).await.is_ok());
        assert!(owner.append(append()).await.is_ok());
    }
}

/// #259: the holder may still count the node its range came from, so the new owner takes no other host's claim for one
/// lease, although the holder never heartbeats it.
#[tokio::test(start_paused = true)]
async fn a_received_range_refuses_another_hosts_claim_for_one_lease() {
    let service = service(State::Ready);
    let claim = |host: &str, epoch| {
        Request::new(pb::ClaimRequest {
            actor: Some(actor()),
            holder: Some(pb::Holder {
                cell: "cell-1".into(),
                host: host.into(),
            }),
            epoch,
            version: 0,
        })
    };
    let refused = async |epoch| {
        let answer = service.claim(claim("other", epoch)).await.unwrap();
        pb::Refusal::try_from(answer.into_inner().refused).unwrap()
    };
    service.claim(claim("holder", 1)).await.unwrap();
    // Past the wait after a start.
    tokio::time::sleep(LEASE).await;
    let forgotten = service.store.start_copy(0, 0, 1);
    assert!(service.store.finish_copy(0, 0, 1, forgotten, true).unwrap());
    assert_eq!(refused(2).await, pb::Refusal::LeaseLive);
    tokio::time::sleep(LEASE).await;
    assert_eq!(refused(2).await, pb::Refusal::None);
}

/// #268: without a recent confirmation from the relays, another node may have the range, so a slot promises nothing new.
/// Its holder goes on: it appends, and a repeated claim still answers what the slot promised it.
#[tokio::test(start_paused = true)]
async fn an_unconfirmed_range_takes_no_new_reservation_or_claim() {
    use crate::repair::CONFIRMED;
    let service = service(State::Ready);
    let holder = pb::Holder {
        cell: "cell-1".into(),
        host: "h".into(),
    };
    let reserve = async |epoch| {
        let request = pb::ReserveRequest {
            actor: Some(actor()),
            epoch,
            version: 0,
        };
        let answer = service.reserve(Request::new(request)).await;
        answer.map(|a| a.into_inner().refused).map_err(|e| e.code())
    };
    let claim = async |epoch| {
        let request = pb::ClaimRequest {
            actor: Some(actor()),
            holder: Some(holder.clone()),
            epoch,
            version: 0,
        };
        let answer = service.claim(Request::new(request)).await;
        answer.map(|a| a.into_inner().refused).map_err(|e| e.code())
    };
    let import = async || {
        let moved = pb::Actor {
            id: format!("eu_d{}a", "c".repeat(24)),
            ..actor()
        };
        let request = pb::ImportRequest {
            actor: Some(moved),
            epoch: 3,
            seq: 7,
            ..Default::default()
        };
        let answer = service.import(Request::new(request)).await;
        answer.map(|a| a.into_inner().refused).map_err(|e| e.code())
    };
    let none = Ok(pb::Refusal::None as i32);
    let now = bedrock_lib::monotonic_now;
    let hash = Actor::new(&actor()).unwrap().hash();

    service.store.confirm(now(), Vec::new());
    assert_eq!(reserve(1).await, Err(Code::Unavailable), "never confirmed");
    assert_eq!(import().await, Err(Code::Unavailable), "never confirmed");
    // The time counts from the question, not from its answer.
    let asked = now();
    tokio::time::sleep(CONFIRMED - Duration::from_millis(1)).await;
    service.store.confirm(asked, vec![(0, 0)]);
    assert_eq!(reserve(1).await, none);
    assert_eq!(claim(1).await, none);
    assert_eq!(import().await, none);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(reserve(2).await, Err(Code::Unavailable));
    assert_eq!(claim(2).await, Err(Code::Unavailable));
    assert_eq!(import().await, none, "a repeated import adds nothing");
    // It still takes the mark of a deleted namespace (#245).
    let namespace = "deleted".to_owned();
    let close = pb::CloseRequest { namespace };
    service.close(Request::new(close)).await.unwrap();
    assert_eq!(service.store.recently_closed(), ["deleted"]);
    let stale = Ok(pb::Refusal::StaleEpoch as i32);
    assert_eq!(
        claim(1).await,
        stale,
        "a repeated claim promises nothing new"
    );
    let append = pb::AppendRequest {
        actor: Some(actor()),
        holder: Some(holder.clone()),
        epoch: 1,
        entries: vec![pb::Entry {
            seq: 1,
            epoch: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    let answer = service.append(Request::new(append)).await.unwrap();
    assert_eq!(answer.into_inner().refused, pb::Refusal::None as i32);
    // Another range of this node is confirmed, this one is not.
    service.store.confirm(now(), vec![(hash + 1, 0), (0, hash)]);
    assert_eq!(reserve(2).await, Err(Code::Unavailable));
    service.store.confirm(now(), vec![(hash, hash + 1)]);
    assert_eq!(reserve(2).await, none);
    assert_eq!(claim(2).await, none);
}

/// #124 / S-16: a heartbeat acknowledges the endings it recorded or has no use for, and leaves one it could not write
/// with the host, which resends it.
#[tokio::test]
async fn a_heartbeat_acknowledges_only_the_endings_it_recorded() {
    let holder = pb::Holder {
        cell: "cell-1".into(),
        host: "h".into(),
    };
    let ended = pb::Ended {
        actor: Some(actor()),
        epoch: 1,
    };
    let beat = || {
        Request::new(pb::HeartbeatRequest {
            holder: Some(holder.clone()),
            ended: vec![ended.clone()],
        })
    };
    let acked = |service: Service| async move {
        service.heartbeat(beat()).await.unwrap().into_inner().ended
    };
    assert_eq!(
        acked(service(State::Ready)).await,
        std::slice::from_ref(&ended)
    );
    // Another node's range: nothing to record here.
    assert_eq!(
        acked(service(State::Populating)).await,
        std::slice::from_ref(&ended)
    );
    let sealed = service(State::Ready);
    sealed.store.seal(0, u64::MAX).unwrap();
    assert!(
        acked(sealed).await.is_empty(),
        "a sealed range records nothing now"
    );
}

/// Over mutual TLS the caller is checked: only the claimant's own Compute host reads its log, and only a volume node
/// copies a range's raw records.
#[tokio::test]
async fn the_log_is_read_only_by_the_promised_holder_and_repair_only_by_a_volume_node() {
    let owner = service(State::Ready);
    let holder = pb::Holder {
        cell: "cell-1".into(),
        host: "h".into(),
    };
    let caller = |service: &str, node: &str| Caller {
        service: service.into(),
        cell: "cell-1".into(),
        node_id: node.into(),
        hosts: Vec::new(),
    };
    fn from<T>(caller: Caller, mut request: Request<T>) -> Request<T> {
        request.extensions_mut().insert(caller);
        request
    }
    let claim = Request::new(pb::ClaimRequest {
        actor: Some(actor()),
        holder: Some(holder.clone()),
        epoch: 1,
        version: 0,
    });
    owner
        .claim(from(caller("compute", "h"), claim))
        .await
        .unwrap();
    let append = Request::new(pb::AppendRequest {
        actor: Some(actor()),
        holder: Some(holder.clone()),
        epoch: 1,
        entries: vec![pb::Entry {
            seq: 1,
            epoch: 1,
            ..Default::default()
        }],
        ..Default::default()
    });
    owner
        .append(from(caller("compute", "h"), append))
        .await
        .unwrap();
    let log = |holder: &pb::Holder| {
        Request::new(pb::LogRequest {
            actor: Some(actor()),
            holder: Some(holder.clone()),
            epoch: 1,
            from: 1,
            limit: 10,
        })
    };
    let reply = owner
        .log(from(caller("compute", "h"), log(&holder)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.entries.len(), 1);
    // Another host may not read as the holder, and a host the slot did not promise reads nothing.
    let denied = owner
        .log(from(caller("compute", "other"), log(&holder)))
        .await;
    assert_eq!(denied.unwrap_err().code(), Code::PermissionDenied);
    let other = pb::Holder {
        host: "other".into(),
        ..holder.clone()
    };
    let reply = owner
        .log(from(caller("compute", "other"), log(&other)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        reply.answer.unwrap().refused,
        pb::Refusal::NotPromised as i32
    );
    assert!(reply.entries.is_empty());
    // A range's raw records hold every actor in it, so a Compute host may not copy them.
    let repair = || {
        Request::new(pb::RepairRequest {
            limit: 10,
            ..Default::default()
        })
    };
    let denied = owner.repair(from(caller("compute", "h"), repair())).await;
    assert_eq!(denied.unwrap_err().code(), Code::PermissionDenied);
    assert!(
        owner
            .repair(from(caller("volume", "volume-2"), repair()))
            .await
            .is_ok()
    );
}

/// A copy gets the closed namespaces page by page, and `more` until the last one, also when no record is left (#245).
#[tokio::test]
async fn a_copy_is_told_of_every_closed_namespace() {
    let owner = service(State::Ready);
    let marks = ["a", "b", "c"].map(|namespace| pb::Closed {
        namespace: namespace.into(),
        at_ms: 1,
    });
    owner.store.close(&marks).unwrap();
    for (after, expected, more) in [
        (None, &marks[..0], false),
        (Some(""), &marks[..2], true),
        (Some("b"), &marks[2..], false),
    ] {
        let request = pb::RepairRequest {
            limit: 2,
            closed_after: after.map(str::to_owned),
            ..Default::default()
        };
        let reply = owner.repair(Request::new(request)).await.unwrap();
        let reply = reply.into_inner();
        assert_eq!((&reply.closed[..], reply.more), (expected, more));
    }
}

/// A handoff copy seals only the span it asks for. A view that applied half of a split still shows the leaving range
/// running past it, over hashes this node keeps serving, and a seal is never lifted (#77 / B-58, VOPR seed 427).
#[tokio::test]
async fn a_handoff_seals_only_the_span_it_copies() {
    let leaving = service(State::Leaving);
    let mut request = Request::new(pb::RepairRequest {
        start: 0,
        end: 1 << 63,
        after: Vec::new(),
        limit: 10,
        seal: true,
        closed_after: None,
    });
    request.extensions_mut().insert(Caller {
        service: "volume".into(),
        cell: "cell-1".into(),
        node_id: "volume-2".into(),
        hosts: Vec::new(),
    });
    leaving.repair(request).await.unwrap();
    let sealed = leaving.store.sealed();
    assert!(sealed.covers(0, 1 << 63));
    assert!(
        !sealed.overlaps(1 << 63, 0),
        "the rest of the range still serves"
    );
}
