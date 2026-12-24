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
    register_for(owner, "tenant", digit)
}

/// An open connection of `tenant`, accepted by [`actor`].
fn register_for(
    owner: &Sockets,
    tenant: &str,
    digit: char,
) -> (String, Arc<Notify>, watch::Receiver<bool>) {
    let id = digit.to_string().repeat(32);
    let (stop, stopped) = watch::channel(false);
    let notify = Arc::new(Notify::new());
    owner.state().insert(
        id.clone(),
        Connection {
            actor: Some(actor()),
            tenant: tenant.into(),
            open: true,
            heard: bedrock_lib::monotonic_now(),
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
        tags: Vec::new(),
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
        tags: Vec::new(),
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
            tags: Vec::new(),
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
    assert_eq!(
        refused(&owner, "other", handshake()).await,
        tonic::Code::Unavailable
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

fn handshake() -> hyper::Request<()> {
    hyper::Request::builder()
        .method("GET")
        .uri("/")
        .header("Host", "localhost")
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("Sec-WebSocket-Protocol", "chat, other")
        .body(())
        .unwrap()
}

/// Why `request` is refused before its Worker runs.
async fn refused(owner: &Arc<Sockets>, tenant: &str, request: hyper::Request<()>) -> tonic::Code {
    let serve = |_, _| async { panic!("the Worker ran") };
    let answer = owner.upgrade(tenant, request, serve).await;
    answer.unwrap_err().code()
}

fn text(id: &str, bytes: usize) -> pb::SocketEffect {
    let frame = pb::SocketFrame {
        data: vec![b'x'; bytes],
        text: true,
    };
    effect(id, pb::socket_effect::Action::Send(frame))
}

/// One tenant at its limits leaves another's sockets and upgrades alone (#267).
#[tokio::test]
async fn a_full_tenant_leaves_other_tenants_their_share() {
    let owner = owner(Limits {
        tenant_connections: 1,
        queue_bytes: 8,
        tenant_queue_bytes: 8,
        total_queue_bytes: 16,
        ..Limits::default()
    });
    let (full, _, _) = register_for(&owner, "full", '1');
    let (other, _, _) = register_for(&owner, "other", '2');
    assert_eq!(
        refused(&owner, "full", handshake()).await,
        tonic::Code::ResourceExhausted
    );
    // A second socket of the tenant, from before the limit was lowered, shares its bytes.
    let (second, _, _) = register_for(&owner, "full", '3');
    let sent = apply(
        &owner,
        1,
        1,
        vec![text(&full, 8), text(&second, 1), text(&other, 8)],
    )
    .await;
    let outcomes: Vec<_> = sent.iter().map(|r| r.outcome).collect();
    assert_eq!(
        outcomes,
        [
            pb::SocketOutcome::Accepted as i32,
            pb::SocketOutcome::Overloaded as i32,
            pb::SocketOutcome::Accepted as i32,
        ]
    );
    for id in [full, second, other] {
        owner.remove(&id);
    }
    assert!(owner.state().tenants.is_empty());
    assert_eq!(owner.state().bytes, 0);
}

/// An unfinished handshake, a connection nothing accepted and a stopping Gateway hold no place.
#[tokio::test]
async fn an_upgrade_without_an_object_leaves_nothing_behind() {
    let owner = owner(Limits::default());
    let mut unfinished = handshake();
    unfinished.headers_mut().remove("sec-websocket-key");
    assert_eq!(
        refused(&owner, "tenant", unfinished).await,
        tonic::Code::InvalidArgument
    );
    // An answer the host vouches for, though no object bound the connection.
    let serve = |_, _| async { Ok((hyper::Response::default(), true)) };
    let answer = owner.upgrade("tenant", handshake(), serve).await;
    assert_eq!(answer.unwrap_err().code(), tonic::Code::Unavailable);
    owner.drain().await;
    assert!(owner.state().connections.is_empty());
    assert_eq!(
        refused(&owner, "tenant", handshake()).await,
        tonic::Code::Unavailable
    );
}

/// Only the first object to bind a connection holds it, and until its client has the 101 a lookup neither lists it as
/// gone nor lets another object see it.
#[tokio::test]
async fn a_connection_is_bound_once_and_not_missing_before_its_answer() {
    let owner = owner(Limits::default());
    let id = owner.open("tenant").unwrap().connection.id;
    let bind = async |object: &str| {
        let actor = pb::Actor {
            id: object.into(),
            ..actor()
        };
        let request = pb::SocketBind {
            actor: Some(actor),
            id: id.clone(),
        };
        owner.bind(Request::new(request)).await.map(drop)
    };
    bind(&actor().id).await.unwrap();
    assert_eq!(
        bind("eu_other").await.unwrap_err().code(),
        tonic::Code::AlreadyExists
    );
    assert_eq!(
        lookup(&owner, &id).await.outcome,
        pb::SocketOutcome::Accepted as i32
    );
    owner.state().connections.get_mut(&id).unwrap().closing = true;
    assert_eq!(
        lookup(&owner, &id).await.outcome,
        pb::SocketOutcome::Unavailable as i32
    );
    owner.remove(&id);
    assert_eq!(
        bind(&actor().id).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
}

/// A Gateway that stops while the 101 is on its way does not call the connection missing: the object would forget it, and
/// never hear that its client left.
#[tokio::test]
async fn a_connection_is_not_missing_while_its_101_is_on_its_way() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let owner = owner(Limits::default());
    // Too small for the 101, so that it waits for the client to read.
    let (mut client, server) = tokio::io::duplex(16);
    let gateway = owner.clone();
    let service = hyper::service::service_fn(move |request| {
        let gateway = gateway.clone();
        async move {
            let bound = gateway.clone();
            let serve = move |_, connection: pb::SocketConnection| async move {
                let bind = pb::SocketBind {
                    actor: Some(actor()),
                    id: connection.id,
                };
                bound.bind(Request::new(bind)).await?;
                Ok((hyper::Response::default(), true))
            };
            gateway.upgrade("tenant", request, serve).await
        }
    });
    tokio::spawn(
        hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(server), service)
            .with_upgrades(),
    );
    client
        .write_all(
            b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
              Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        )
        .await
        .unwrap();
    let mut answer = vec![client.read_u8().await.unwrap()];
    let id = {
        let mut state = owner.state();
        let (id, entry) = state.connections.iter_mut().next().unwrap();
        entry.closing = true;
        id.clone()
    };
    let unavailable = pb::SocketOutcome::Unavailable as i32;
    assert_eq!(lookup(&owner, &id).await.outcome, unavailable);
    while !answer.ends_with(b"\r\n\r\n") {
        answer.push(client.read_u8().await.unwrap());
    }
    assert!(answer.starts_with(b"HTTP/1.1 101"));
    tokio::time::timeout(Duration::from_secs(3), async {
        while lookup(&owner, &id).await.outcome == unavailable {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the client has its 101");
}

/// A client that is gone without a FIN is dropped after two silent periods; one that only answers pings stays.
#[tokio::test]
async fn silent_clients_are_dropped_and_idle_ones_kept() {
    let owner = owner(Limits {
        ping_ms: 200,
        ..Limits::default()
    });
    // Never read, so it never answers a ping.
    let (_, _gone, dropped) = wire(&owner, 'a').await;
    let (id, mut idle, kept) = wire(&owner, 'b').await;
    let answering = tokio::spawn(async move { while idle.next().await.is_some() {} });
    tokio::time::timeout(Duration::from_secs(5), dropped)
        .await
        .expect("a vanished client kept its place")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(!kept.is_finished(), "an idle client was dropped");
    owner.state().connections[&id].stop.send(true).unwrap();
    kept.await.unwrap();
    answering.await.unwrap();
}

#[test]
fn the_101_keeps_the_workers_headers_but_not_its_framing() {
    let answer = |protocol: &'static str| {
        let request = handshake();
        let ours = tungstenite::handshake::server::create_response(&request).unwrap();
        let response = hyper::Response::builder()
            .header("set-cookie", "a=1")
            .header("sec-websocket-protocol", protocol)
            .header("sec-websocket-accept", "forged")
            .header("sec-websocket-extensions", "permessage-deflate")
            .header("content-length", "5")
            .body(Body::empty())
            .unwrap();
        switching(ours, response, request.headers())
    };
    let response = answer("other").unwrap();
    assert_eq!(response.status(), 101);
    let headers = response.headers();
    assert_eq!(headers["set-cookie"], "a=1");
    assert_eq!(headers["sec-websocket-protocol"], "other");
    // RFC 6455's example.
    assert_eq!(
        headers["sec-websocket-accept"],
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );
    for name in ["sec-websocket-extensions", "content-length"] {
        assert!(!headers.contains_key(name), "{name}");
    }
    // A client would close a socket whose subprotocol it did not offer.
    assert_eq!(answer("none").unwrap_err().code(), tonic::Code::Internal);
}
