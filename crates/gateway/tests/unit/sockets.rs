//! Registry contract tests and the real transport boundary, included by the owner to access private lifecycle state.
#![cfg(not(madsim))]

use super::*;
use bedrock_lib::admin::Admin;
use bedrock_lib::client::{Client, Location};
use bedrock_lib::transport::Peers;
use pb::sockets_server::Sockets as _;

fn owner(limits: Limits) -> Arc<Sockets> {
    let admin = Admin::new();
    let peers = Arc::new(Peers::new(&admin));
    let client = Arc::new(Client::new(
        &admin,
        peers.clone(),
        Vec::new(),
        String::new(),
    ));
    let home = Location {
        region: "eu".into(),
        dc: "arn".into(),
        cell: "c1".into(),
    };
    let router = Arc::new(Router::new(&admin, client, peers, home, 16));
    Arc::new(
        Sockets::new(
            Member {
                node_id: "gateway".into(),
                service: "gateway".into(),
                address: "127.0.0.1:1".into(),
                region: "eu".into(),
                dc: "arn".into(),
                cell: "c1".into(),
                ..Default::default()
            },
            router,
            limits,
        )
        .unwrap(),
    )
}

fn actor() -> pb::Actor {
    pb::Actor {
        namespace: "ns".into(),
        id: "eu_actor".into(),
        kind: 0,
    }
}

fn register(owner: &Sockets, digit: char) -> (String, Arc<Notify>, watch::Receiver<bool>) {
    let id = digit.to_string().repeat(32);
    let (stop, stopped) = watch::channel(false);
    let notify = Arc::new(Notify::new());
    owner.state().connections.insert(
        id.clone(),
        Connection {
            actor: (actor().namespace, actor().id),
            attachment: Vec::new(),
            last: (0, 0),
            closing: false,
            draining: false,
            flush: false,
            outgoing: VecDeque::new(),
            bytes: 0,
            messages: 0,
            notify: notify.clone(),
            stop,
        },
    );
    (id, notify, stopped)
}

fn effect(id: &str, action: pb::socket_effect::Action) -> pb::SocketEffect {
    pb::SocketEffect {
        id: id.into(),
        action: Some(action),
    }
}

async fn apply(
    owner: &Sockets,
    epoch: u64,
    event: u64,
    effects: Vec<pb::SocketEffect>,
) -> Vec<pb::SocketResult> {
    owner
        .apply(Request::new(pb::SocketApply {
            actor: Some(actor()),
            epoch,
            event,
            effects,
        }))
        .await
        .unwrap()
        .into_inner()
        .results
}

async fn lookup(owner: &Sockets, id: &str) -> pb::SocketSnapshot {
    owner
        .lookup(Request::new(pb::SocketLookup {
            actor: Some(actor()),
            ids: vec![id.into()],
            presence_only: false,
        }))
        .await
        .unwrap()
        .into_inner()
        .sockets
        .remove(0)
}

#[tokio::test]
async fn callbacks_are_actor_bound_ordered_and_attachments_end_with_the_connection() {
    let owner = owner(Limits::default());
    let (id, _, _) = register(&owner, 'a');
    let attachment =
        |bytes: &[u8]| effect(&id, pb::socket_effect::Action::Attachment(bytes.to_vec()));
    assert_eq!(
        apply(&owner, 2, 3, vec![attachment(b"current")]).await[0].outcome,
        pb::SocketOutcome::Accepted as i32
    );
    for (epoch, event) in [(2, 3), (1, 99), (2, 2)] {
        assert_eq!(
            apply(&owner, epoch, event, vec![attachment(b"stale")]).await[0].outcome,
            pb::SocketOutcome::Stale as i32
        );
    }
    let mut wrong_actor = actor();
    wrong_actor.namespace = "other".into();
    let answer = owner
        .apply(Request::new(pb::SocketApply {
            actor: Some(wrong_actor),
            epoch: 3,
            event: 1,
            effects: vec![attachment(b"wrong")],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(answer.results[0].outcome, pb::SocketOutcome::Missing as i32);
    assert_eq!(lookup(&owner, &id).await.attachment, b"current");
    owner.remove(&id);
    let absent = lookup(&owner, &id).await;
    assert_eq!(absent.outcome, pb::SocketOutcome::Missing as i32);
    assert!(absent.attachment.is_empty());
}

#[tokio::test]
async fn effects_validate_before_mutation_and_overflow_only_closes_the_full_connection() {
    let limits = Limits {
        queue_messages: 1,
        ..Limits::default()
    };
    let owner = owner(limits);
    let (full, _, mut stopped) = register(&owner, 'a');
    let (healthy, _, _) = register(&owner, 'b');
    let send = |id: &str| {
        effect(
            id,
            pb::socket_effect::Action::Send(pb::SocketFrame {
                data: b"hello".to_vec(),
                text: true,
            }),
        )
    };
    let invalid = owner
        .apply(Request::new(pb::SocketApply {
            actor: Some(actor()),
            epoch: 1,
            event: 1,
            effects: vec![
                send(&full),
                effect(
                    &healthy,
                    pb::socket_effect::Action::Close(pb::SocketClose {
                        code: 1005,
                        reason: String::new(),
                    }),
                ),
            ],
        }))
        .await
        .unwrap_err();
    assert_eq!(invalid.code(), tonic::Code::InvalidArgument);
    let after_close = owner
        .apply(Request::new(pb::SocketApply {
            actor: Some(actor()),
            epoch: 1,
            event: 1,
            effects: vec![
                effect(
                    &full,
                    pb::socket_effect::Action::Close(pb::SocketClose {
                        code: 1000,
                        reason: String::new(),
                    }),
                ),
                send(&full),
            ],
        }))
        .await
        .unwrap_err();
    assert_eq!(after_close.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        apply(&owner, 1, 1, vec![send(&full)]).await[0].outcome,
        pb::SocketOutcome::Accepted as i32
    );
    let results = apply(&owner, 1, 2, vec![send(&full), send(&healthy)]).await;
    assert_eq!(results[0].outcome, pb::SocketOutcome::Overloaded as i32);
    assert_eq!(results[1].outcome, pb::SocketOutcome::Accepted as i32);
    assert_eq!(
        owner.state().connections.len(),
        2,
        "closing transports still consume admission slots"
    );
    assert_eq!(
        owner.state().bytes,
        10,
        "overflow cannot free the five bytes still owned by its transport"
    );
    owner.consumed(&full, 5);
    assert_eq!(
        owner.state().bytes,
        10,
        "cancelled work remains charged until owner cleanup"
    );
    stopped.changed().await.unwrap();
    assert!(*stopped.borrow());
    assert_eq!(
        lookup(&owner, &full).await.outcome,
        pb::SocketOutcome::Missing as i32
    );
    assert_eq!(
        lookup(&owner, &healthy).await.outcome,
        pb::SocketOutcome::Accepted as i32
    );
    owner.remove(&full);
    assert_eq!(owner.state().connections.len(), 1);
    assert_eq!(owner.state().bytes, 5);
}

#[tokio::test]
async fn authenticated_callbacks_reject_other_services_and_requests_are_bounded() {
    let owner = owner(Limits {
        roster: 4096,
        attachment_bytes: 64 * 1024,
        callback_ms: 2000,
        ..Limits::default()
    });
    let mut request = Request::new(pb::SocketLookup {
        actor: Some(actor()),
        ids: vec![],
        presence_only: false,
    });
    request.extensions_mut().insert(Caller {
        service: "gateway".into(),
        cell: "c1".into(),
        node_id: "other".into(),
        hosts: vec![],
    });
    assert_eq!(
        owner.lookup(request).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let excessive = Request::new(pb::SocketLookup {
        actor: Some(actor()),
        ids: vec!["a".repeat(32); owner.limits.roster + 1],
        presence_only: false,
    });
    assert_eq!(
        owner.lookup(excessive).await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    let (id, _, _) = register(&owner, 'd');
    let _ = apply(
        &owner,
        1,
        1,
        vec![effect(
            &id,
            pb::socket_effect::Action::Attachment(vec![0; 64 * 1024]),
        )],
    )
    .await;
    let amplified = Request::new(pb::SocketLookup {
        actor: Some(actor()),
        ids: vec![id; owner.limits.roster],
        presence_only: false,
    });
    assert_eq!(
        owner.lookup(amplified).await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
}

#[tokio::test]
async fn real_socket_receives_queued_frames_and_close_releases_the_transport() {
    let owner = owner(Limits::default());
    let (id, notify, stopped) = register(&owner, 'c');
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connecting = tokio::net::TcpStream::connect(listener.local_addr().unwrap());
    let (accepted, connected) = tokio::join!(listener.accept(), connecting);
    let (server, _) = accepted.unwrap();
    let mut client = WebSocketStream::from_raw_socket(connected.unwrap(), Role::Client, None).await;
    let connection = pb::SocketConnection {
        id: id.clone(),
        gateway: Some(owner.owner.clone()),
    };
    let running_owner = owner.clone();
    let task = tokio::spawn(async move {
        let _ = running_owner
            .run(actor(), connection, server, notify, stopped)
            .await;
        running_owner.remove(&id);
    });
    let id = "c".repeat(32);
    let results = apply(
        &owner,
        1,
        1,
        vec![
            effect(
                &id,
                pb::socket_effect::Action::Send(pb::SocketFrame {
                    data: b"awake output".to_vec(),
                    text: true,
                }),
            ),
            effect(
                &id,
                pb::socket_effect::Action::Close(pb::SocketClose {
                    code: 1000,
                    reason: "done".into(),
                }),
            ),
        ],
    )
    .await;
    assert!(
        results
            .iter()
            .all(|r| r.outcome == pb::SocketOutcome::Accepted as i32)
    );
    let received = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(received, Message::Text("awake output".into()));
    assert!(
        tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .is_close()
    );
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        lookup(&owner, &id).await.outcome,
        pb::SocketOutcome::Missing as i32
    );
}

async fn wire(
    owner: &Arc<Sockets>,
    digit: char,
) -> (
    String,
    WebSocketStream<tokio::net::TcpStream>,
    tokio::task::JoinHandle<()>,
) {
    let (id, notify, stopped) = register(owner, digit);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (accepted, connected) = tokio::join!(
        listener.accept(),
        tokio::net::TcpStream::connect(listener.local_addr().unwrap())
    );
    let (server, _) = accepted.unwrap();
    let client = WebSocketStream::from_raw_socket(connected.unwrap(), Role::Client, None).await;
    let connection = pb::SocketConnection {
        id: id.clone(),
        gateway: Some(owner.owner.clone()),
    };
    let running = owner.clone();
    let task_id = id.clone();
    let task = tokio::spawn(async move {
        let _ = running
            .run(actor(), connection, server, notify, stopped)
            .await;
        running.remove(&task_id);
    });
    (id, client, task)
}

#[tokio::test]
async fn automatic_pong_accepts_full_control_payload_with_a_tiny_application_limit() {
    let owner = owner(Limits {
        frame_bytes: 1,
        ..Limits::default()
    });
    let (id, mut client, task) = wire(&owner, 'e').await;
    let payload = vec![b'P'; 125];
    client
        .send(Message::Ping(payload.clone().into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(pong, Message::Pong(payload.into()));
    owner.state().connections[&id].stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn automatic_pong_is_sent_once_without_using_a_full_application_budget() {
    let owner = owner(Limits {
        queue_messages: 1,
        queue_bytes: 1,
        total_queue_bytes: 1,
        ..Limits::default()
    });
    let (id, mut client, task) = wire(&owner, 'f').await;
    assert!(owner.reserve(&id, 1));
    client
        .send(Message::Ping(b"ping".as_slice().into()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(2), client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(pong, Message::Pong(b"ping".as_slice().into()));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), client.next())
            .await
            .is_err(),
        "one Ping produced more than one reply"
    );
    assert_eq!(owner.state().bytes, 1);
    assert_eq!(owner.state().connections[&id].messages, 1);
    owner.state().connections[&id].stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.state().bytes, 0);
}

#[tokio::test]
async fn overflow_does_not_admit_a_replacement_until_the_physical_owner_cleans_up() {
    let owner = owner(Limits {
        connections: 1,
        queue_messages: 1,
        ..Limits::default()
    });
    let (id, notify, stopped) = register(&owner, '1');
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (accepted, connected) = tokio::join!(
        listener.accept(),
        tokio::net::TcpStream::connect(listener.local_addr().unwrap())
    );
    let (server, _) = accepted.unwrap();
    let _client = connected.unwrap();
    let release = Arc::new(Notify::new());
    let held = release.clone();
    let running = owner.clone();
    let held_id = id.clone();
    let task = tokio::spawn(async move {
        // Delay the transport owner, as if it had not yet been scheduled after an overflow.
        held.notified().await;
        let connection = pb::SocketConnection {
            id: held_id.clone(),
            gateway: Some(running.owner.clone()),
        };
        let _ = running
            .run(actor(), connection, server, notify, stopped)
            .await;
        running.remove(&held_id);
    });
    let send = || {
        effect(
            &id,
            pb::socket_effect::Action::Send(pb::SocketFrame {
                data: vec![1],
                text: false,
            }),
        )
    };
    let result = apply(&owner, 1, 1, vec![send(), send()]).await;
    assert_eq!(result[1].outcome, pb::SocketOutcome::Overloaded as i32);
    assert_eq!(
        lookup(&owner, &id).await.outcome,
        pb::SocketOutcome::Missing as i32
    );
    let request = hyper::Request::builder()
        .method("GET")
        .uri("/")
        .header("Host", "localhost")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(())
        .unwrap();
    assert_eq!(
        owner.upgrade(actor(), request).await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    assert_eq!(owner.state().bytes, 1);
    assert!(!task.is_finished());
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(owner.state().connections.is_empty());
    assert_eq!(owner.state().bytes, 0);
}

/// A terminal event tells the actor who left (#190 / S-23): the attachment outlasts the transport until then, but no
/// lookup sees it.
#[tokio::test]
async fn a_closing_connection_keeps_its_attachment_for_the_terminal_event() {
    let owner = owner(Limits {
        queue_messages: 1,
        ..Limits::default()
    });
    let (id, _, _) = register(&owner, 'd');
    let send = || {
        effect(
            &id,
            pb::socket_effect::Action::Send(pb::SocketFrame {
                data: b"x".to_vec(),
                text: true,
            }),
        )
    };
    let attachment = effect(&id, pb::socket_effect::Action::Attachment(b"ann".to_vec()));
    apply(&owner, 1, 1, vec![attachment]).await;
    assert_eq!(owner.attachment(&id), b"ann");
    // The overflow closes it.
    apply(&owner, 1, 2, vec![send(), send()]).await;
    let seen = lookup(&owner, &id).await;
    assert_eq!(seen.outcome, pb::SocketOutcome::Missing as i32);
    assert!(seen.attachment.is_empty());
    assert_eq!(owner.remove(&id), b"ann");
}
