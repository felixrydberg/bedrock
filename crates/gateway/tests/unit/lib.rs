use super::*;
use bedrock_lib::storage::memory::MemoryEngine;

fn damaged() -> Status {
    let mut status = Status::internal("corruption");
    status
        .metadata_mut()
        .insert("bedrock-local-error", "true".parse().unwrap());
    status
}

/// #90 / B-42: an unreadable `auth/keys` copy is replaced by an empty one and the join retried, so the Gateway rebuilds
/// it instead of exiting; any other join error is returned with the copy untouched.
#[test]
fn an_unreadable_keys_copy_is_replaced_and_other_join_errors_are_returned() {
    let keys = MemoryEngine::new(AUTH);
    keys.put(b"old", b"record").unwrap();
    let tries = std::cell::Cell::new(0);
    let joined = join_keys(&keys, || {
        tries.set(tries.get() + 1);
        if tries.get() == 1 {
            Err(damaged())
        } else {
            Ok(())
        }
    });
    assert!(joined.is_ok() && tries.get() == 2);
    assert_eq!(
        keys.get(b"old").unwrap(),
        None,
        "the damaged copy was replaced"
    );

    keys.put(b"kept", b"record").unwrap();
    let joined = join_keys(&keys, || -> Result<(), Status> {
        Err(Status::invalid_argument("bad member"))
    });
    assert!(joined.is_err());
    assert!(
        keys.get(b"kept").unwrap().is_some(),
        "an unrelated error leaves the copy"
    );
    assert!(join_keys(&keys, || -> Result<(), Status> { Err(damaged()) }).is_err());
}

/// D1 events hold at most half the internal limit, so slow queries leave room for every other request (#119 / S-11).
#[tokio::test]
async fn d1_events_leave_room_for_other_requests() {
    use bedrock_lib::volume::actors_server::Actors;
    let admin = bedrock_lib::admin::Admin::new();
    let peers = Arc::new(bedrock_lib::transport::Peers::new(&admin));
    let client = Arc::new(Client::new(&admin, peers, Vec::new(), String::new()));
    let gateway = Gateway::new(&admin, Role::Cell("c1".into()), client.clone(), 4);
    let invoke = async |gateway: &Gateway, kind: Kind| {
        let actor = bedrock_lib::volume::Actor {
            namespace: "ns".into(),
            id: "eu_x".into(),
            kind: kind as i32,
        };
        let request = bedrock_lib::volume::InvokeRequest {
            actor: Some(actor),
            ..Default::default()
        };
        let request = targeted(request, COMPUTE, "c1").unwrap();
        gateway.invoke(request).await.unwrap_err().code()
    };
    // Admitted, then refused as this Gateway routes no actors; the permit is given back.
    assert_eq!(invoke(&gateway, Kind::D1).await, tonic::Code::Unimplemented);
    let held = gateway.d1.try_acquire_many(2).unwrap();
    assert!(gateway.d1.try_acquire().is_err(), "half of the limit");
    assert_eq!(
        invoke(&gateway, Kind::D1).await,
        tonic::Code::ResourceExhausted
    );
    assert_eq!(invoke(&gateway, Kind::Do).await, tonic::Code::Unimplemented);
    drop(held);
    assert_eq!(invoke(&gateway, Kind::D1).await, tonic::Code::Unimplemented);
    // Odd limits round D1's share down, so even a limit of 1 keeps its one slot for other requests.
    let one = Gateway::new(&admin, Role::Cell("c1".into()), client, 1);
    assert_eq!(invoke(&one, Kind::D1).await, tonic::Code::ResourceExhausted);
    assert_eq!(invoke(&one, Kind::Do).await, tonic::Code::Unimplemented);
}
