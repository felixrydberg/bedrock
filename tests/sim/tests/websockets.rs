//! #123 / S-15: real sockets, Gateway routing/callbacks and quorum-backed actor recovery.
//! A test executor exercises the production Instance seam; `handlers` runs customer handlers through the sandbox (#190).
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::sockets::Context;
use bedrock_compute::actors::storage::Storage;
use bedrock_compute::runtime::{Error, Event, ExecutionSpec, Executor, Instance};
use bedrock_lib::volume as pb;
use bedrock_lib::websockets::Limits;
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use tokio::sync::Notify;
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

#[path = "support/websockets.rs"]
#[allow(dead_code)] // Shared fixture controls are exercised by sibling contract tests.
mod support;
use support::{Fixture, actor, offered, switching};

type Socket = WebSocketStream<tokio::net::TcpStream>;
#[derive(Default)]
struct Backend {
    gate_open: AtomicBool,
    entered: Notify,
    resume: Notify,
    hangs: AtomicUsize,
    messages: AtomicUsize,
    hold_message: AtomicBool,
    opened: Mutex<Vec<String>>,
    trace: Mutex<Vec<String>>,
}
struct Object {
    storage: Storage,
    backend: Arc<Backend>,
}
struct ExecutorAdapter(Arc<Backend>);
#[async_trait]
impl Executor for ExecutorAdapter {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        let ExecutionSpec::Actor {
            storage,
            actor: target,
        } = spec
        else {
            panic!("socket created a stateless Worker")
        };
        assert_eq!(target, actor());
        self.0
            .trace
            .lock()
            .unwrap()
            .push(format!("start:{}", target.id));
        Ok(Box::new(Object {
            storage,
            backend: self.0.clone(),
        }))
    }
}
#[async_trait]
impl Instance for Object {
    async fn invoke(&mut self, _: Vec<u8>) -> Result<Vec<u8>, Error> {
        unreachable!("typed event seam")
    }
    async fn event(&mut self, event: Event, sockets: &mut Context<'_>) -> Result<Vec<u8>, Error> {
        let observed = match &event {
            Event::Socket(event) => format!(
                "socket:{}:{}:{:?}",
                event.kind,
                event.connection.as_ref().unwrap().id,
                event.frame.as_ref().map(|frame| &frame.data)
            ),
            Event::Alarm(_) => "alarm".to_owned(),
            Event::Request(request) if request.payload.starts_with(b"alarm:") => {
                "schedule-alarm".to_owned()
            }
            Event::Request(request) => format!("request:{:?}", request.payload),
        };
        self.backend.trace.lock().unwrap().push(observed);
        if let Event::Socket(event) = &event {
            let connection = event.connection.as_ref().unwrap();
            match pb::socket_event::Kind::try_from(event.kind).unwrap() {
                pb::socket_event::Kind::Message => {
                    let data = &event.frame.as_ref().unwrap().data;
                    self.backend.messages.fetch_add(1, Ordering::SeqCst);
                    if self.backend.hold_message.swap(false, Ordering::SeqCst) {
                        self.backend.entered.notify_one();
                        self.backend.resume.notified().await;
                        return Ok(Vec::new());
                    }
                    sockets.attachment(&connection.id, data.clone())?;
                    sockets.send(&connection.id, [b"set:".as_slice(), data].concat(), true)?;
                    return Ok(Vec::new());
                }
                _ => return Ok(Vec::new()),
            }
        }
        if let Event::Request(request) = &event
            && let Some(connection) = offered(&request.payload)
        {
            let id = connection.id.clone();
            sockets.accept(connection).await?;
            self.backend.opened.lock().unwrap().push(id);
            if self.backend.gate_open.swap(false, Ordering::SeqCst) {
                self.backend.entered.notify_one();
                self.backend.resume.notified().await;
            }
            return Ok(switching());
        }
        let connections = sockets.connections().await?;
        self.backend.trace.lock().unwrap().push(format!(
            "owners:{:?}",
            connections
                .iter()
                .map(|connection| (
                    &connection.reference.id,
                    connection.outcome as i32,
                    &connection.attachment
                ))
                .collect::<Vec<_>>()
        ));
        match event {
            Event::Alarm(_) => {
                self.storage.commit_with_alarm(Vec::new(), None).await?;
                for connection in connections.iter() {
                    sockets.send(
                        &connection.reference.id,
                        [b"alarm:".as_slice(), &connection.attachment].concat(),
                        true,
                    )?;
                }
            }
            Event::Request(request) if request.payload == b"snapshot" => {
                return Ok(pb::SocketSnapshots {
                    sockets: connections
                        .iter()
                        .map(|connection| pb::SocketSnapshot {
                            id: connection.reference.id.clone(),
                            outcome: connection.outcome as i32,
                            attachment: connection.attachment.clone(),
                        })
                        .collect(),
                }
                .encode_to_vec());
            }
            Event::Request(request) if request.payload.starts_with(b"alarm:") => {
                let at = u64::from_be_bytes(request.payload[6..].try_into().unwrap());
                self.storage.commit_with_alarm(Vec::new(), Some(at)).await?;
            }
            Event::Request(request) => {
                let command = request.payload;
                for connection in connections.iter() {
                    let data = if command == b"fail" || command == b"fence" || command == b"stop" {
                        b"poison".as_slice()
                    } else {
                        &command
                    };
                    if command == b"overflow" && connection.attachment == b"B" {
                        // One actual callback batch exceeds B's queue before its writer can drain it.
                        for _ in 0..3 {
                            sockets.send(&connection.reference.id, b"slow".to_vec(), true)?;
                        }
                    } else {
                        sockets.send(&connection.reference.id, data.to_vec(), true)?;
                    }
                }
                if command == b"fail" {
                    return Err(Error::Handler("rejected after staging".into()));
                }
                if command == b"hang" {
                    self.backend.hangs.fetch_add(1, Ordering::SeqCst);
                    self.backend.entered.notify_one();
                    self.backend.resume.notified().await;
                }
                if command == b"fence" {
                    self.backend.entered.notify_one();
                    self.backend.resume.notified().await;
                    self.storage
                        .commit(vec![pb::Change {
                            key: b"fenced-commit".to_vec(),
                            value: Some(vec![1].into()),
                        }])
                        .await?;
                }
                if command == b"stop" {
                    self.backend.entered.notify_one();
                    self.backend.resume.notified().await;
                }
            }
            Event::Socket(_) => unreachable!(),
        }
        Ok(Vec::new())
    }
}

async fn connect(address: &str) -> Socket {
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    // A literal RFC 6455 example nonce keeps the upgrade transcript seed-independent.
    let request = hyper::Request::builder()
        .uri(format!("ws://{address}/object"))
        .header("Host", address)
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Version", "13")
        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
        .body(())
        .unwrap();
    let (socket, response) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap();
    assert_eq!(response.status(), 101);
    socket
}
async fn receive(socket: &mut Socket, expected: &str) {
    let message = tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .expect("Gateway did not deliver a frame")
        .expect("socket closed")
        .unwrap();
    assert_eq!(message, Message::Text(expected.into()));
}
async fn set(socket: &mut Socket, value: &str) {
    socket.send(Message::Text(value.into())).await.unwrap();
    receive(socket, &format!("set:{value}")).await;
}
async fn snapshot(fixture: &Fixture, holder: usize) -> Vec<pb::SocketSnapshot> {
    let payload = fixture.hosts[holder]
        .acquire(&actor())
        .await
        .unwrap()
        .invoke(b"snapshot".to_vec())
        .await
        .unwrap();
    pb::SocketSnapshots::decode(payload.as_slice())
        .unwrap()
        .sockets
}
async fn invoke(fixture: &Fixture, holder: usize, command: &[u8]) -> Result<Vec<u8>, Error> {
    fixture.hosts[holder]
        .acquire(&actor())
        .await
        .unwrap()
        .invoke(command.to_vec())
        .await
}
async fn wait_asleep(fixture: &Fixture, holder: usize) {
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(12);
    while fixture.hosts[holder].awake().await != 0 && bedrock_lib::monotonic_now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        fixture.hosts[holder].awake().await,
        0,
        "hibernatable sockets pinned the actor"
    );
}
fn accepted(sockets: &[pb::SocketSnapshot]) -> usize {
    sockets
        .iter()
        .filter(|s| s.outcome == pb::SocketOutcome::Accepted as i32)
        .count()
}

async fn scenario() -> Vec<String> {
    let backend = Arc::new(Backend::default());
    backend.gate_open.store(true, Ordering::SeqCst);
    let limits = Limits {
        queue_messages: 2,
        callback_ms: 200,
        roster: 16,
        ..Limits::default()
    };
    let fixture = Fixture::new(Arc::new(ExecutorAdapter(backend.clone())), limits).await;
    let truncated_id = fixture.replace_uncommitted_socket_tail();
    let first_address = fixture.gateways[0].address.clone();
    let mut opening = tokio::spawn(async move { connect(&first_address).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            biased;
            _ = &mut opening => panic!("upgrade completed before the blocked accepting event entered"),
            () = backend.entered.notified() => {},
        }
    })
    .await
    .expect("neither the accepting event nor the upgrade completed");
    backend.resume.notify_one();
    let mut a = tokio::time::timeout(Duration::from_secs(3), opening)
        .await
        .expect("upgrade did not finish after the accepting event was released")
        .unwrap();
    let first_id = backend.opened.lock().unwrap()[0].clone();
    assert!(
        fixture.durability.copies_before_first_upgrade(&first_id) >= 2,
        "HTTP 101 preceded a quorum's durable connection reference"
    );
    assert_eq!(
        fixture
            .durability
            .copies_before_first_upgrade(&truncated_id),
        0,
        "HTTP 101 durability snapshot counted a truncated uncommitted log"
    );
    let mut b = connect(&fixture.gateways[1].address).await;
    set(&mut a, "A").await;
    set(&mut b, "B").await;

    // No input frames arrive after this schedule. The alarm Wake acquires a NEW holder from volume.
    let at = bedrock_lib::wall_ms() + 12_500;
    invoke(
        &fixture,
        0,
        &[b"alarm:".as_slice(), &at.to_be_bytes()].concat(),
    )
    .await
    .unwrap();
    wait_asleep(&fixture, 0).await;
    fixture.publish_second_holder();
    tokio::time::sleep(Duration::from_millis(
        at.saturating_sub(bedrock_lib::wall_ms()),
    ))
    .await;
    let reply = pb::actors_client::ActorsClient::connect(format!("http://{}", fixture.computes[1]))
        .await
        .unwrap()
        .invoke(pb::InvokeRequest {
            actor: Some(actor()),
            alarm_ms: Some(at),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.code, 0, "alarm Wake failed: {}", reply.message);
    receive(&mut a, "alarm:A").await;
    receive(&mut b, "alarm:B").await;
    assert_eq!(accepted(&snapshot(&fixture, 1).await), 2);
    // Its cached old holder must redirect the next real socket input to the new holder.
    set(&mut a, "A").await;

    assert!(invoke(&fixture, 1, b"fail").await.is_err());
    invoke(&fixture, 1, b"after-failure").await.unwrap();
    receive(&mut a, "after-failure").await;
    receive(&mut b, "after-failure").await;
    let awake = fixture.hosts[1].acquire(&actor()).await.unwrap();
    let hanging = tokio::spawn(async move { awake.invoke(b"hang".to_vec()).await });
    backend.entered.notified().await;
    hanging.abort();
    assert!(hanging.await.unwrap_err().is_cancelled());
    // The event outlives its caller, and so does what it sends (#286).
    backend.resume.notify_one();
    receive(&mut a, "hang").await;
    receive(&mut b, "hang").await;
    invoke(&fixture, 1, b"after-cancel").await.unwrap();
    receive(&mut a, "after-cancel").await;
    receive(&mut b, "after-cancel").await;
    assert_eq!(
        backend.hangs.load(Ordering::SeqCst),
        1,
        "input whose caller left was replayed"
    );
    let awake = fixture.hosts[1].acquire(&actor()).await.unwrap();
    let fenced = tokio::spawn(async move { awake.invoke(b"fence".to_vec()).await });
    backend.entered.notified().await;
    for slot in &fixture.volumes_online[..2] {
        slot.store(false, Ordering::SeqCst);
    }
    backend.resume.notify_one();
    let outcome = tokio::time::timeout(Duration::from_secs(7), fenced)
        .await
        .expect("holder kept serving without a slot quorum")
        .unwrap();
    assert!(
        matches!(outcome, Err(Error::Volume(_))),
        "fenced handler answered successfully"
    );
    for slot in &fixture.volumes_online[..2] {
        slot.store(true, Ordering::SeqCst);
    }
    invoke(&fixture, 1, b"after-fence").await.unwrap();
    receive(&mut a, "after-fence").await;
    receive(&mut b, "after-fence").await;

    // Host stop precedes the gate drain: the retained Storage writer can still have a valid lease.
    let awake = fixture.hosts[1].acquire(&actor()).await.unwrap();
    let stopped = tokio::spawn(async move { awake.invoke(b"stop".to_vec()).await });
    backend.entered.notified().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(10), fixture.hosts[1].delete(&actor()))
            .await
            .is_err(),
        "deletion bypassed the active request gate"
    );
    backend.resume.notify_one();
    assert!(
        stopped.await.unwrap().is_err(),
        "stopped host returned a successful invocation"
    );
    invoke(&fixture, 1, b"after-stop").await.unwrap();
    receive(&mut a, "after-stop").await;
    receive(&mut b, "after-stop").await;

    fixture.gateways[1]
        .endpoint
        .unavailable
        .store(true, Ordering::SeqCst);
    let candidates = snapshot(&fixture, 1).await;
    assert_eq!(candidates.len(), 2, "unknown owner was pruned");
    assert_eq!(accepted(&candidates), 1);
    assert!(
        candidates
            .iter()
            .any(|s| s.outcome == pb::SocketOutcome::Unavailable as i32)
    );
    invoke(&fixture, 1, b"lost").await.unwrap();
    receive(&mut a, "lost").await;
    fixture.gateways[1]
        .endpoint
        .unavailable
        .store(false, Ordering::SeqCst);
    invoke(&fixture, 1, b"recovered").await.unwrap();
    receive(&mut a, "recovered").await;
    receive(&mut b, "recovered").await; // A replay would deliver "lost" first.
    assert_eq!(accepted(&snapshot(&fixture, 1).await), 2);

    invoke(&fixture, 1, b"overflow").await.unwrap();
    receive(&mut a, "overflow").await;
    let ended = tokio::time::timeout(Duration::from_secs(3), b.next())
        .await
        .expect("slow socket remained open");
    assert!(
        matches!(ended, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
        "overflow did not terminate the slow socket"
    );
    invoke(&fixture, 1, b"healthy").await.unwrap();
    receive(&mut a, "healthy").await;

    // Lose A's Close notification during a Compute transport outage, then replace its owning Gateway registry.
    fixture.compute_online.store(false, Ordering::SeqCst);
    let refused = fixture.compute_refused.load(Ordering::SeqCst);
    drop(a);
    let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(3);
    loop {
        use pb::sockets_server::Sockets as _;
        let owner = fixture.gateways[0].endpoint.current.lock().unwrap().clone();
        let answer = owner
            .lookup(tonic::Request::new(pb::SocketLookup {
                actor: Some(actor()),
                ids: vec![first_id.clone()],
                presence_only: false,
            }))
            .await
            .unwrap()
            .into_inner();
        if answer.sockets[0].outcome == pb::SocketOutcome::Missing as i32
            && fixture.compute_refused.load(Ordering::SeqCst) > refused
        {
            break;
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "disconnected socket was retained at Gateway"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    fixture.gateways[0].restart_registry();
    fixture.compute_online.store(true, Ordering::SeqCst);
    let missing = snapshot(&fixture, 1).await;
    assert!(
        missing
            .iter()
            .any(|socket| socket.id == first_id
                && socket.outcome == pb::SocketOutcome::Missing as i32),
        "lost Close did not leave a recoverable candidate"
    );
    assert!(
        missing
            .iter()
            .all(|socket| socket.outcome == pb::SocketOutcome::Missing as i32)
    );
    assert!(
        snapshot(&fixture, 1).await.is_empty(),
        "definitive Missing refs survived cleanup"
    );
    let mut fresh = connect(&fixture.gateways[0].address).await;
    set(&mut fresh, "fresh").await;
    assert_ne!(backend.opened.lock().unwrap().last().unwrap(), &first_id);
    let remaining = snapshot(&fixture, 1).await;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].attachment, b"fresh");
    // The handler really executes; only its reply is lost at the Compute transport boundary.
    let before = backend.messages.load(Ordering::SeqCst);
    fixture.lose_message_reply.store(true, Ordering::SeqCst);
    fresh
        .send(Message::Text("lost-reply".into()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(message) = fresh.next().await {
            match message {
                Ok(Message::Text(value)) => assert_eq!(value.as_str(), "set:lost-reply"),
                Ok(Message::Close(_)) | Err(_) => break,
                other => panic!("unexpected message after lost Invoke reply: {other:?}"),
            }
        }
    })
    .await
    .expect("ambiguous actor dispatch did not close its socket");
    assert_eq!(
        backend.messages.load(Ordering::SeqCst),
        before + 1,
        "socket input replayed after its reply was lost"
    );
    backend.trace.lock().unwrap().clone()
}

async fn in_flight_input_budget() {
    let backend = Arc::new(Backend::default());
    let limits = Limits {
        frame_bytes: 64,
        queue_bytes: 64,
        total_queue_bytes: 64,
        callback_ms: 200,
        roster: 16,
        ..Limits::default()
    };
    let fixture = Fixture::new(Arc::new(ExecutorAdapter(backend.clone())), limits).await;
    // Each frame fits its own connection's budget, but together they exceed this Gateway's total.
    let mut held = connect(&fixture.gateways[0].address).await;
    let mut overflow = connect(&fixture.gateways[0].address).await;
    backend.hold_message.store(true, Ordering::SeqCst);
    held.send(Message::Binary(vec![b'H'; 48].into()))
        .await
        .unwrap();
    backend.entered.notified().await;
    overflow
        .send(Message::Binary(vec![b'S'; 32].into()))
        .await
        .unwrap();
    let terminal = tokio::time::timeout(Duration::from_secs(3), overflow.next())
        .await
        .expect("in-flight input escaped the global queue budget");
    assert!(
        matches!(terminal, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
        "over-budget socket delivered application data"
    );
    assert_eq!(
        backend.messages.load(Ordering::SeqCst),
        1,
        "over-budget frame reached the blocked actor"
    );
    // Release only after closure: timing out the first handler cannot explain the observed close.
    backend.resume.notify_one();
    set(&mut held, "ok").await;
    assert_eq!(
        backend.messages.load(Ordering::SeqCst),
        2,
        "cancelled socket reservation leaked or replayed"
    );
    // The acknowledgement above settles the first dispatch. This next 48-byte
    // reservation cannot fit if the earlier 48/32-byte reservations leaked;
    // unlike the tiny "ok" exchange, it tests the actual remaining budget.
    backend.hold_message.store(true, Ordering::SeqCst);
    held.send(Message::Binary(vec![b'P'; 48].into()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            biased;
            terminal = held.next() => panic!("settled queue reservation was not released: {terminal:?}"),
            () = backend.entered.notified() => {},
        }
    }).await.expect("follow-up budget probe neither entered the handler nor terminated");
    backend.resume.notify_one();
    set(&mut held, "ok").await;
    assert_eq!(backend.messages.load(Ordering::SeqCst), 4);
}

async fn stalled_owner_does_not_block_other_gateways() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let backend = Arc::new(Backend::default());
        let limits = Limits {
            callback_concurrency: 2,
            callback_ms: 1000,
            ..Limits::default()
        };
        let fixture =
            Fixture::new_with_gateways(Arc::new(ExecutorAdapter(backend)), limits, 3).await;
        let _slow = connect(&fixture.gateways[0].address).await;
        let mut fast = connect(&fixture.gateways[1].address).await;
        let mut later = connect(&fixture.gateways[2].address).await;
        // Owners are visited in Gateway name order: slow first, fast second, later third.
        // Lookup stays real and responsive; only the first owner's Apply has no result.
        fixture.gateways[0]
            .endpoint
            .stall_apply
            .store(true, Ordering::SeqCst);
        let holder = fixture.hosts[0].clone();
        let mut broadcast = tokio::spawn(async move {
            holder
                .acquire(&actor())
                .await
                .unwrap()
                .invoke(b"isolated".to_vec())
                .await
        });
        tokio::select! {
            biased;
            _ = &mut broadcast => panic!("broadcast completed before the stalled Apply began"),
            () = fixture.gateways[0].endpoint.apply_started.notified() => {},
        }
        let uncertain = || {
            fixture.compute_admins[0]
                .render()
                .lines()
                .find_map(|line| {
                    line.strip_prefix(
                        "bedrock_compute_socket_outputs_total{outcome=\"uncertain\"} ",
                    )
                })
                .map_or(0, |value| value.parse::<u64>().unwrap())
        };
        assert_eq!(uncertain(), 0);
        receive(&mut fast, "isolated").await;
        receive(&mut later, "isolated").await;
        // Compute records this outcome only after its stalled Apply future completes.
        // A server-side active RPC can survive the client's timeout and proves no ordering.
        assert_eq!(
            uncertain(),
            0,
            "healthy deliveries waited for the stalled Apply completion"
        );
        broadcast.await.unwrap().unwrap();
        assert_eq!(uncertain(), 1, "stalled Apply did not complete on Compute");
    })
    .await
    .expect("stalled-owner scenario exceeded its setup/overall deadline");
}

#[cfg(not(madsim))]
#[tokio::test]
async fn a_stalled_callback_owner_does_not_block_other_gateways() {
    stalled_owner_does_not_block_other_gateways().await;
}

#[cfg(madsim)]
#[madsim::test]
async fn a_stalled_callback_owner_does_not_block_other_gateways() {
    madsim::runtime::Handle::current()
        .create_node()
        .ip("10.8.0.1".parse().unwrap())
        .build()
        .spawn(stalled_owner_does_not_block_other_gateways())
        .await
        .unwrap();
}

#[cfg(not(madsim))]
#[tokio::test]
async fn in_flight_input_remains_charged_to_the_gateway_budget() {
    in_flight_input_budget().await;
}

#[cfg(madsim)]
#[madsim::test]
async fn in_flight_input_remains_charged_to_the_gateway_budget() {
    madsim::runtime::Handle::current()
        .create_node()
        .ip("10.8.0.1".parse().unwrap())
        .build()
        .spawn(in_flight_input_budget())
        .await
        .unwrap();
}

/// A host that fails a call may be gone: the Gateway asks for a newer table, and does not send the event again (#288).
#[cfg(not(madsim))]
#[tokio::test]
async fn a_failed_actor_call_fetches_a_newer_host_table() {
    let backend = Arc::new(Backend::default());
    let fixture = Fixture::new(Arc::new(ExecutorAdapter(backend)), Limits::default()).await;
    let gateway = &fixture.gateways[0];
    let cached = gateway.client.routes("compute", None).await.unwrap();
    assert_eq!(cached.members.len(), 1);
    fixture.publish_second_holder();
    fixture.compute_online.store(false, Ordering::SeqCst);
    let request = pb::InvokeRequest {
        actor: Some(actor()),
        ..Default::default()
    };
    gateway.router.route(request).await.unwrap_err();
    assert_eq!(fixture.compute_refused.load(Ordering::SeqCst), 1);
    let fetched = gateway.client.routes("compute", None).await.unwrap();
    assert_eq!(fetched.members.len(), 2);
}

/// An event for a host that is gone was never sent (#288): the next host gets it, or the caller hears that the host it
/// named did not. Neither waits for a relay that hangs.
#[cfg(not(madsim))]
#[tokio::test]
async fn an_actor_call_goes_past_a_host_that_is_gone() {
    let backend = Arc::new(Backend::default());
    let fixture = Fixture::new(Arc::new(ExecutorAdapter(backend)), Limits::default()).await;
    let names = ["compute-0", "compute-1"];
    // Each host is gone once, so one of them is the wake host.
    for (gone, gateway) in fixture.gateways.iter().enumerate() {
        let mut hosts = [0, 1].map(|i| (names[i], fixture.computes[i].clone()));
        hosts[gone].1 = "127.0.0.1:1".to_owned();
        fixture.relay_offline(false);
        fixture.publish(&hosts);
        let table = gateway.client.routes("compute", None).await.unwrap();
        assert_eq!(table.members.len(), 2);
        fixture.relay_offline(true);
        for host in ["", names[gone]] {
            let request = pb::InvokeRequest {
                actor: Some(actor()),
                host: host.into(),
                ..Default::default()
            };
            let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(5);
            let delivered = gateway.router.deliver(request, deadline);
            let delivered = tokio::time::timeout(Duration::from_secs(3), delivered)
                .await
                .expect("it waited for the relay");
            match host {
                "" => drop(delivered.unwrap()),
                _ => assert_eq!(
                    delivered.unwrap_err().code(),
                    tonic::Code::FailedPrecondition
                ),
            }
        }
    }
}

/// An event whose actor is released before it reaches the gate never ran: it goes to another host (#288).
#[cfg(not(madsim))]
#[tokio::test]
async fn a_stopping_host_redirects_what_it_did_not_run() {
    let fixture = Fixture::new(Arc::new(Recorder::default()), Limits::default()).await;
    let host = &fixture.hosts[0];
    let awake = host.acquire(&actor()).await.unwrap();

    // Until the release other hosts redirect here, so an event is not turned away yet.
    let unreleased = awake.pause_watcher().await;
    let stop = tokio::spawn({
        let host = host.clone();
        async move { host.stop().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let still = host.acquire(&actor()).await.unwrap();
    still.invoke(Vec::new()).await.unwrap();
    drop(unreleased);
    stop.await.unwrap();

    let elsewhere = |error| matches!(error, Error::Redirect(holder) if holder.host.is_empty());
    assert!(elsewhere(awake.invoke(Vec::new()).await.unwrap_err()));
    assert!(elsewhere(host.acquire(&actor()).await.err().unwrap()));
    assert!(elsewhere(host.delete(&actor()).await.unwrap_err()));
    // None of these leaves something to wait for.
    tokio::time::timeout(Duration::from_secs(1), host.stop())
        .await
        .unwrap();
}

/// Holds its event until it is told to go on: started, go on, finished.
#[cfg(not(madsim))]
#[derive(Clone, Default)]
struct Held(Arc<(Notify, Notify, AtomicUsize)>);

#[cfg(not(madsim))]
#[async_trait]
impl Executor for Held {
    async fn start(&self, _: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        Ok(Box::new(self.clone()))
    }
}

#[cfg(not(madsim))]
#[async_trait]
impl Instance for Held {
    async fn invoke(&mut self, _: Vec<u8>) -> Result<Vec<u8>, Error> {
        self.0.0.notify_one();
        self.0.1.notified().await;
        self.0.2.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }
}

/// An event goes on without its caller (#286), so a stopping host waits for it before it releases the actor (#288).
#[cfg(not(madsim))]
#[tokio::test]
async fn a_stopping_host_waits_for_an_event_whose_caller_left() {
    let held = Held::default();
    let fixture = Fixture::new(Arc::new(held.clone()), Limits::default()).await;
    let host = fixture.hosts[0].clone();
    let awake = host.acquire(&actor()).await.unwrap();
    let caller = tokio::spawn(async move { awake.invoke(Vec::new()).await.map(drop) });
    held.0.0.notified().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());

    let mut stop = tokio::spawn(async move { host.stop().await });
    let early = tokio::time::timeout(Duration::from_millis(500), &mut stop).await;
    assert!(early.is_err(), "it did not wait");
    assert!(
        fixture.hosts[1].acquire(&actor()).await.is_err(),
        "released"
    );
    held.0.1.notify_one();
    tokio::time::timeout(Duration::from_secs(1), stop)
        .await
        .expect("it waited for more than the event")
        .unwrap();
    assert_eq!(held.0.2.load(Ordering::SeqCst), 1);
    fixture.hosts[1].acquire(&actor()).await.unwrap();
}

/// Records the payload of each event it runs.
#[cfg(not(madsim))]
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<Vec<u8>>>>);

#[cfg(not(madsim))]
#[async_trait]
impl Executor for Recorder {
    async fn start(&self, _: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        Ok(Box::new(self.clone()))
    }
}

#[cfg(not(madsim))]
#[async_trait]
impl Instance for Recorder {
    async fn invoke(&mut self, payload: Vec<u8>) -> Result<Vec<u8>, Error> {
        self.0.lock().unwrap().push(payload);
        Ok(Vec::new())
    }
}

/// A real listener that closes fails calls in flight that never ran. So a stopping host first turns its callers away, and
/// none is left when it closes (#288). `compute_stop` simulates whole processes, but not HTTP/2 connections.
#[cfg(not(madsim))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_host_fails_no_actor_call_over_real_connections() {
    let mut failed = Vec::new();
    for _ in 0..5 {
        let recorder = Recorder::default();
        let fixture = Fixture::new(Arc::new(recorder.clone()), Limits::default()).await;
        let holder = pb::Holder {
            cell: "cell".into(),
            host: "compute-0".into(),
        };
        let service = bedrock_compute::actors::serve::Actors::new(fixture.hosts[0].clone(), holder);
        let address = support::listen(0).await.local_addr().unwrap();
        let router = tonic::transport::Server::builder()
            .add_service(pb::actors_server::ActorsServer::new(service));
        let mut server = bedrock_lib::transport::serve(router, address, None);
        fixture.publish(&[("compute-0", address.to_string())]);
        let done = Arc::new(AtomicBool::new(false));
        let callers: Vec<_> = (0..8)
            .map(|caller| {
                let (router, done) = (fixture.gateways[0].router.clone(), done.clone());
                let mut actor = actor();
                actor.id = actor.id.replacen('b', &"cdefghij"[caller..=caller], 1);
                tokio::spawn(async move {
                    let mut failed = Vec::new();
                    for n in 0.. {
                        if done.load(Ordering::SeqCst) {
                            break;
                        }
                        let payload = format!("{caller}/{n}").into_bytes();
                        let request = pb::InvokeRequest {
                            actor: Some(actor.clone()),
                            payload: payload.clone(),
                            ..Default::default()
                        };
                        if let Err(status) = router.route(request).await {
                            failed.push((payload, status));
                        }
                        // Some are calling all the time, and others when the host is about to close.
                        tokio::time::sleep(Duration::from_millis(2 * caller as u64)).await;
                    }
                    failed
                })
            })
            .collect();
        let load = tokio::time::sleep(Duration::from_millis(500));
        server.serve_while(load).await;
        assert_eq!(fixture.hosts[0].awake().await, 8);
        // As `bedrock_compute::run` stops.
        let stop = async {
            fixture.publish(&[
                ("compute-0", address.to_string()),
                ("compute-1", fixture.computes[1].clone()),
            ]);
            fixture.hosts[0].stop().await;
            fixture.publish(&[("compute-1", fixture.computes[1].clone())]);
            tokio::time::sleep(bedrock_compute::LINGER).await;
        };
        server.serve_while(stop).await;
        server.close().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        done.store(true, Ordering::SeqCst);
        for caller in callers {
            failed.extend(caller.await.unwrap());
        }
        let mut ran = recorder.0.lock().unwrap().clone();
        let events = ran.len();
        ran.sort();
        ran.dedup();
        assert_eq!(ran.len(), events, "an event ran twice");
        println!("{events} ran, {} failed so far", failed.len());
    }
    assert!(failed.is_empty(), "{failed:?}");
}

#[cfg(not(madsim))]
#[tokio::test]
async fn sockets_survive_hibernation_move_and_owner_faults_without_replay() {
    scenario().await;
}

#[cfg(madsim)]
#[test]
#[allow(clippy::disallowed_methods)]
fn sockets_survive_hibernation_move_and_owner_faults_and_replay() {
    use std::hash::{Hash, Hasher};

    let run = |seed| {
        std::thread::spawn(move || {
            let mut runtime =
                madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(90));
            runtime.block_on(async {
                madsim::runtime::Handle::current()
                    .create_node()
                    .ip("10.8.0.1".parse().unwrap())
                    .build()
                    .spawn(scenario())
                    .await
                    .unwrap()
            })
        })
        .join()
        .unwrap_or_else(|failure| {
            eprintln!("Replay: BEDROCK_WEBSOCKETS_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test websockets -- --nocapture");
            std::panic::resume_unwind(failure)
        })
    };
    let seeds = std::env::var("BEDROCK_WEBSOCKETS_SEED")
        .map(|s| vec![s.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2]);
    for seed in seeds {
        let trace = run(seed);
        assert_eq!(trace, run(seed), "seed {seed} changed the socket trace");
        let mut fingerprint = std::hash::DefaultHasher::new();
        trace.hash(&mut fingerprint);
        println!(
            "websockets seed {seed}: {} observed trace entries matched; fingerprint {:016x}",
            trace.len(),
            fingerprint.finish()
        );
    }
}

/// Customer handlers (#190 / S-23) over the same real sockets, Gateways and volume slots: the sandbox executor with a
/// Rust closure as the object's code.
mod handlers {
    use super::*;
    use bedrock_compute::bindings::KvOp;
    use bedrock_compute::sandbox::test::TestSandbox;
    use bedrock_compute::sandbox::{
        Call, HostChannel, HostOp, HostReply, SandboxExecutor, Services, SocketEffect, Statement,
        Target,
    };
    use bedrock_lib::actors::ActorNamespace;
    use bedrock_lib::cdn::Hash;
    use bedrock_lib::deploy::{self, Binding, Deployment, Settings, State};
    use prost::bytes::Bytes;

    const BUNDLES: [&[u8]; 3] = [b"v1", b"v2", b"v3"];

    /// Live deployments of `w` that [`previews`] opens by ID: one Compute can run, one it finds deleted, and one that
    /// starts on no host.
    const SOUND: &str = "00000000000000000000000000000000";
    const GONE: &str = "00000000000000000000000000000001";
    const BROKEN: &str = "00000000000000000000000000000002";

    /// The active deployment, by its index in [`BUNDLES`], and the Gateway of its objects' stubs.
    #[derive(Default)]
    struct Platform(
        AtomicUsize,
        std::sync::OnceLock<Arc<bedrock_gateway::actors::Router>>,
    );

    #[async_trait]
    impl Services for Platform {
        async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
            Ok(ActorNamespace {
                format_version: 1,
                worker: "w".into(),
                class: "Room".into(),
                kind: actor().kind,
                owner: "tenant".into(),
                region: String::new(),
            })
        }
        async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
            let at = self.0.load(Ordering::SeqCst);
            Ok((at.to_string(), at as u64 + 1))
        }
        async fn deployment(
            &self,
            worker: &str,
            id: &str,
            _: u64,
        ) -> Result<(Deployment, u64), Error> {
            match id {
                GONE => Err(Error::Unsupported("deleted".into())),
                BROKEN => Err(Error::Refused("cannot start".into())),
                _ => Ok((deployment(worker, id), 0)),
            }
        }
        async fn bundle(&self, hash: &Hash) -> Result<Bytes, Error> {
            let bundle = BUNDLES.into_iter().find(|code| Hash::of(code) == *hash);
            Ok(Bytes::from_static(bundle.unwrap()))
        }
        async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
            let gateway = self.1.get().expect("a Gateway for stubs");
            let sent = gateway.route(request).await;
            sent.map_err(|status| Error::Handler(status.to_string()))
        }
        async fn kv(&self, _: &str, _: &str, _: KvOp, _: &[u8]) -> Result<Vec<u8>, Error> {
            unreachable!("no KV")
        }
    }

    /// Worker `w` of `tenant` and Worker `intruder` of `other`, both bound to the one namespace.
    fn deployment(worker: &str, id: &str) -> Deployment {
        let settings = Settings {
            bindings: vec![Binding {
                name: "ROOM".into(),
                durable_object: actor().namespace,
                region: "eu".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        Deployment {
            worker_id: worker.into(),
            state: State::Live as i32,
            worker_first: vec!["/*".into()],
            bundle: Hash::of(BUNDLES[id.parse::<usize>().unwrap()]).0.to_vec(),
            settings: settings.encode_to_vec(),
            owner: if worker == "w" { "tenant" } else { "other" }.into(),
            ..Default::default()
        }
    }

    /// Worker code: passes the client's request to the object, or forges an answer.
    async fn worker(call: Call, host: Arc<dyn HostChannel>) -> Result<pb::HttpResponse, Error> {
        let Call::Fetch(request) = call else {
            panic!("{call:?}")
        };
        if request.url.ends_with("/forge") {
            return Ok(pb::HttpResponse {
                status: 101,
                accepted: true,
                ..Default::default()
            });
        }
        let fetch = HostOp::Fetch {
            binding: "ROOM".into(),
            id: actor().id,
            method: request.method,
            url: request.url,
            headers: vec![("upgrade".into(), "websocket".into())],
            socket: None,
        };
        match host.handle(fetch, Bytes::new()).await? {
            HostReply::Response(response) => Ok(response),
            other => panic!("{other:?}"),
        }
    }

    async fn sql(host: &dyn HostChannel, sql: &str) -> Result<serde_json::Value, Error> {
        let statements = vec![Statement {
            sql: sql.into(),
            params: vec![],
        }];
        let op = HostOp::Sql { statements };
        match host.handle(op, Bytes::new()).await? {
            HostReply::Json(results) => Ok(results[0]["rows"].clone()),
            other => panic!("{other:?}"),
        }
    }

    async fn effects(
        host: &dyn HostChannel,
        effects: Vec<(String, SocketEffect)>,
    ) -> Result<(), Error> {
        let op = HostOp::SocketEffects {
            effects,
            accept: None,
            socket: None,
        };
        host.handle(op, Bytes::new()).await.map(drop)
    }

    /// Accepts `request`'s WebSocket as the shim does: with what the event did to it, in one last op.
    async fn accept(
        host: &dyn HostChannel,
        request: pb::HttpRequest,
    ) -> Result<pb::HttpResponse, Error> {
        let id = request.socket.unwrap().id;
        let effects = match request.url.ends_with("/hello") {
            true => vec![
                (id.clone(), SocketEffect::Attachment("ann".into())),
                (id, SocketEffect::Text("welcome".into())),
            ],
            false => vec![],
        };
        let op = HostOp::SocketEffects {
            effects,
            accept: Some(vec!["tag".into()]),
            socket: None,
        };
        host.handle(op, Bytes::new()).await?;
        if request.url.ends_with("/fail") {
            return Err(Error::Handler("failed after it accepted".into()));
        }
        Ok(pb::HttpResponse {
            status: 101,
            headers: vec![
                header("x-room", "1"),
                // The Gateway's own, whatever a Worker says.
                header("sec-websocket-accept", "forged"),
                header("transfer-encoding", "chunked"),
            ],
            ..Default::default()
        })
    }

    fn header(name: &str, value: &str) -> pb::Header {
        pb::Header {
            name: name.into(),
            value: value.into(),
        }
    }

    /// Tells every socket `from` and its attachment.
    async fn tell(host: &dyn HostChannel, from: &str) -> Result<(), Error> {
        let HostReply::Json(sockets) = host.handle(HostOp::WebSockets, Bytes::new()).await? else {
            panic!("no list")
        };
        let staged = sockets.as_array().unwrap().iter().map(|socket| {
            let text = |at: usize| socket[at].as_str().unwrap().to_owned();
            (text(0), SocketEffect::Text(format!("{from}:{}", text(1))))
        });
        effects(host, staged.collect()).await
    }

    /// Stores each message, then answers with the bundle's version, the count and the socket's earlier attachment,
    /// which it replaces with the message.
    async fn room(
        version: &'static [u8],
        call: Call,
        host: Arc<dyn HostChannel>,
        hung: Arc<Notify>,
    ) -> Result<pb::HttpResponse, Error> {
        let version = String::from_utf8_lossy(version);
        const CREATE: &str = "CREATE TABLE IF NOT EXISTS log (text TEXT)";
        match call {
            Call::Socket(event) => {
                let connection = event.connection.unwrap();
                let (id, whole) = (connection.id.clone(), connection.encode_to_vec());
                let before = String::from_utf8(event.attachment).unwrap();
                let text = match event.frame {
                    Some(frame) => String::from_utf8(frame.data).unwrap(),
                    None => format!("left:{before}"),
                };
                if text == "who" {
                    let staged = [SocketEffect::Blob(whole), SocketEffect::Text(before)];
                    effects(&*host, staged.map(|e| (id.clone(), e)).into()).await?;
                    return Ok(pb::HttpResponse::default());
                }
                if text == "unwritten" {
                    // The failed write is ignored: only the output gate holds it back.
                    let early = SocketEffect::Text("early".into());
                    effects(&*host, vec![(id.clone(), early)]).await?;
                    let _ = sql(&*host, "INSERT INTO log VALUES ('unwritten')").await;
                    return Ok(pb::HttpResponse::default());
                }
                sql(&*host, CREATE).await?;
                sql(&*host, &format!("INSERT INTO log VALUES ('{text}')")).await?;
                if text.starts_with("left:") {
                    return Ok(pb::HttpResponse::default());
                }
                if text == "flood" {
                    // Refused while the handler runs, which then answers all the same.
                    let flood = vec![(id.clone(), SocketEffect::Text("x".into())); 1025];
                    assert!(effects(&*host, flood).await.is_err());
                    let large = SocketEffect::Blob(vec![0; 64 * 1024 + 1]);
                    assert!(effects(&*host, vec![(id, large)]).await.is_err());
                    // The alarm floods too, the first time.
                    let at = Some(bedrock_lib::wall_ms());
                    host.handle(HostOp::SetAlarm { at }, Bytes::new()).await?;
                    return Ok(pb::HttpResponse::default());
                }
                if text == "mark" {
                    let HostReply::Json(sockets) =
                        host.handle(HostOp::WebSockets, Bytes::new()).await?
                    else {
                        panic!("no list")
                    };
                    hung.notify_one();
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let marks = sockets.as_array().unwrap().iter().map(|socket| {
                        let id = socket[0].as_str().unwrap().to_owned();
                        (id, SocketEffect::Attachment("marked".into()))
                    });
                    effects(&*host, marks.collect()).await?;
                    return Ok(pb::HttpResponse::default());
                }
                if text == "hang" {
                    hung.notify_one();
                    std::future::pending::<()>().await;
                }
                let count = &sql(&*host, "SELECT count(*) FROM log").await?[0][0];
                let reply = SocketEffect::Text(format!("{version}:{count}:{before}"));
                let staged = vec![
                    (id.clone(), SocketEffect::Attachment(text.clone())),
                    (id, reply),
                ];
                effects(&*host, staged).await?;
                if text == "throw" {
                    return Err(Error::Handler("boom".into()));
                }
                Ok(pb::HttpResponse::default())
            }
            Call::Alarm(_) => {
                let log = sql(&*host, "SELECT text FROM log").await?.to_string();
                if log.contains("flood") && !log.contains("again") {
                    sql(&*host, "INSERT INTO log VALUES ('again')").await?;
                    let HostReply::Json(sockets) =
                        host.handle(HostOp::WebSockets, Bytes::new()).await?
                    else {
                        panic!("no list")
                    };
                    let id = sockets[0][0].as_str().unwrap().to_owned();
                    effects(&*host, vec![(id, SocketEffect::Text("x".into())); 1025]).await?;
                    return Ok(pb::HttpResponse::default());
                }
                tell(&*host, "alarm").await?;
                Ok(pb::HttpResponse::default())
            }
            Call::Rpc { .. } => {
                tell(&*host, "rpc").await?;
                Ok(pb::HttpResponse::default())
            }
            Call::Fetch(request) if request.url.ends_with("/plain") => Ok(pb::HttpResponse {
                status: 200,
                ..Default::default()
            }),
            Call::Fetch(request) if request.socket.is_some() => accept(&*host, request).await,
            // Answers the log; a POST also tells every socket its attachment and sets an alarm.
            Call::Fetch(request) => {
                sql(&*host, CREATE).await?;
                if request.method == "POST" {
                    tell(&*host, "all").await?;
                    let at = Some(bedrock_lib::wall_ms() + 500);
                    host.handle(HostOp::SetAlarm { at }, Bytes::new()).await?;
                }
                Ok(pb::HttpResponse {
                    status: 200,
                    body: sql(&*host, "SELECT text FROM log")
                        .await?
                        .to_string()
                        .into(),
                    ..Default::default()
                })
            }
            call => panic!("{call:?}"),
        }
    }

    async fn say(socket: &mut Socket, text: &str) {
        socket.send(Message::Text(text.into())).await.unwrap();
    }

    /// The log, read through `holder`.
    async fn log(fixture: &Fixture, holder: usize) -> Result<String, Error> {
        fetch(fixture, holder, "GET").await
    }

    async fn fetch(fixture: &Fixture, holder: usize, method: &str) -> Result<String, Error> {
        let request = pb::InvokeRequest {
            owner: "tenant".into(),
            payload: pb::HttpRequest {
                method: method.into(),
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        };
        let awake = fixture.hosts[holder].acquire(&actor()).await?;
        let reply = awake.request(request).await?;
        let reply = pb::HttpResponse::decode(reply.as_slice()).unwrap();
        Ok(String::from_utf8(reply.body).unwrap())
    }

    /// The socket ends without another frame.
    async fn ends(socket: &mut Socket) {
        let ended = tokio::time::timeout(Duration::from_secs(20), socket.next())
            .await
            .expect("the socket stayed open");
        assert!(
            matches!(ended, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
            "{ended:?}"
        );
    }

    /// Waits for `text` in the log: a terminal event is not answered to the client, and a new holder may have to wait
    /// for the old one's lease.
    async fn logged(fixture: &Fixture, holder: usize, text: &str) -> String {
        let deadline = bedrock_lib::monotonic_now() + Duration::from_secs(15);
        loop {
            let log = log(fixture, holder).await;
            match log {
                Ok(log) if log.contains(text) => return log,
                log => assert!(
                    bedrock_lib::monotonic_now() < deadline,
                    "no {text}: {log:?}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The objects, whose `hang` and `mark` messages notify, and their Workers.
    async fn start(limits: Limits) -> (Fixture, Arc<Platform>, Arc<Notify>) {
        let platform = Arc::new(Platform::default());
        let hung = Arc::new(Notify::new());
        let mut sandbox = TestSandbox::default();
        for bundle in BUNDLES {
            let hung = hung.clone();
            sandbox.code.insert(
                bundle.to_vec(),
                Arc::new(move |target, call, host| match target {
                    Target::Worker => Box::pin(worker(call, host)),
                    _ => Box::pin(room(bundle, call, host, hung.clone())),
                }),
            );
        }
        let executor = SandboxExecutor::new(Arc::new(sandbox), platform.clone(), {
            let admin = bedrock_lib::admin::Admin::new();
            let client = Arc::new(bedrock_lib::client::Client::new(
                &admin,
                Arc::new(bedrock_lib::transport::Peers::new(&admin)),
                Vec::new(),
                String::new(),
            ));
            let provider =
                Arc::new(bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu"));
            let providers = Arc::new(
                bedrock_lib::crypto::RegionKeyProviders::new().with_region("eu", provider),
            );
            let cache = Arc::new(bedrock_lib::crypto::cache::DekCache::new(
                bedrock_lib::crypto::cache::DekCacheConfig::default(),
            ));
            Arc::new(bedrock_lib::crypto::secrets::WorkerSecretResolver::new(
                client, cache, providers, "eu",
            ))
        });
        let fixture = Fixture::new(Arc::new(executor), limits).await;
        let _ = platform.1.set(fixture.gateways[0].router.clone());
        (fixture, platform, hung)
    }

    /// Opens a WebSocket to `worker` through the public listener, or answers the status it got instead.
    async fn open(address: &str, worker: &str, path: &str) -> Result<Socket, u16> {
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = hyper::Request::builder()
            .uri(format!("ws://{address}{path}"))
            .header("Host", format!("{worker}.workers.test"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
            .body(())
            .unwrap();
        match tokio_tungstenite::client_async(request, stream).await {
            Ok((socket, response)) => {
                assert_eq!(response.headers()["x-room"], "1");
                assert!(!response.headers().contains_key("transfer-encoding"));
                Ok(socket)
            }
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                Err(response.status().as_u16())
            }
            Err(error) => panic!("{error}"),
        }
    }

    /// #267's acceptance: a client reaches an object of a deployed Worker through the public listener, also after the
    /// object slept, and no Worker opens a socket on another tenant's object or without one.
    pub async fn public() {
        let (fixture, _platform, _) = start(Limits::default()).await;
        for (worker, id) in [("w", "0"), ("intruder", "1")] {
            fixture.record(deploy::active_key(worker).unwrap(), id.into());
            let record = deployment(worker, id).encode_to_vec();
            fixture.record(deploy::deployment_key(id).unwrap(), record);
        }
        // Far shorter than the socket's life: only a connection that is still HTTP ends with it.
        let lifetime = Duration::from_secs(5);
        let address = fixture.gateways[0].public("workers.test", lifetime).await;

        // What the accepting event sent and attached reaches the socket.
        let mut client = open(&address, "w", "/hello").await.unwrap();
        receive(&mut client, "welcome").await;
        say(&mut client, "one").await;
        receive(&mut client, "v1:1:ann").await;
        wait_asleep(&fixture, 0).await;
        say(&mut client, "two").await;
        receive(&mut client, "v1:2:one").await;

        // Another tenant's Worker, a forged 101 and an event that fails after it accepted open nothing. An object may
        // also answer without accepting.
        for (worker, path, status) in [
            ("intruder", "/hello", 502),
            ("w", "/forge", 502),
            ("w", "/fail", 502),
            ("w", "/plain", 200),
        ] {
            let refused = open(&address, worker, path).await.map(drop);
            assert_eq!(refused, Err(status), "{worker} {path}");
        }
        assert_eq!(
            fetch(&fixture, 0, "POST").await.unwrap(),
            r#"[["one"],["two"]]"#
        );
        receive(&mut client, "all:two").await;
    }

    /// Previews (#301) while Compute, the relay or a Quicksilver replica is at another point than the Gateway.
    pub async fn previews() {
        let (fixture, ..) = start(Limits::default()).await;
        let active = deploy::active_key("w").unwrap();
        let live = |revision, id: &str, preview_urls| {
            let record = Deployment {
                preview_urls,
                ..deployment("w", id)
            };
            let key = deploy::deployment_key(id).unwrap();
            fixture.record_at(revision, key, record.encode_to_vec());
        };
        fixture.record(active.clone(), "0".into());
        live(1, "0", true);
        live(1, GONE, false);
        live(1, BROKEN, false);
        let lifetime = Duration::from_secs(60);
        let address = fixture.gateways[0].public("workers.test", lifetime).await;
        // 502 is the Worker's forged answer.
        let ask = async |label: &str| open(&address, label, "/forge").await.map(drop);
        assert_eq!(ask("w").await, Err(502));
        // Deleted between the Gateway's read and Compute's.
        assert_eq!(ask(GONE).await, Err(404));
        // It starts nowhere, but the active deployment still runs on the hosts this Gateway knows.
        fixture.relay_offline(true);
        assert_eq!(ask(BROKEN).await, Err(503));
        assert_eq!(ask("w").await, Err(502));
        assert_eq!(ask(SOUND).await, Err(404), "it is not deployed yet");
        // Another deployment, without previews, is active before this one is live. A replica that lacks the activation
        // does not open it.
        live(1, "1", false);
        fixture.record_at(2, active, "1".into());
        live(3, SOUND, false);
        assert_eq!(ask(SOUND).await, Err(404));
        assert_eq!(ask("w").await, Err(502));
    }

    /// A host that left refuses a Worker request once per Gateway: it then has a newer table (#288). Without one, the
    /// other hosts of its old table still serve.
    #[cfg(not(madsim))]
    pub async fn leaving() {
        use bedrock_compute::sandbox::Workers;
        let (fixture, ..) = start(Limits::default()).await;
        let workers: Vec<_> = (0..8).map(|n| format!("w-{n}")).collect();
        for worker in &workers {
            fixture.record(deploy::active_key(worker).unwrap(), "0".into());
            let record = deployment(worker, "0").encode_to_vec();
            fixture.record(deploy::deployment_key("0").unwrap(), record);
        }
        let refused = Arc::new(AtomicUsize::new(0));
        let count = refused.clone();
        let left = Workers::new(
            Arc::new(bedrock_compute::runtime::RustExecutor::new([])),
            "cell".into(),
        )
        .until(Arc::new(AtomicBool::new(true)));
        let left = pb::workers_server::WorkersServer::with_interceptor(
            left,
            move |request: tonic::Request<()>| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(request)
            },
        );
        let listener = support::listen(0).await;
        let address = listener.local_addr().unwrap().to_string();
        let router = tonic::transport::Server::builder().add_service(left);
        tokio::spawn(
            router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );

        let other = ("compute-1", fixture.computes[1].clone());
        for (gateway, offline) in fixture.gateways.iter().zip([true, false]) {
            fixture.relay_offline(false);
            fixture.publish(&[("compute-0", address.clone()), other.clone()]);
            gateway.client.routes("compute", None).await.unwrap();
            fixture.publish(std::slice::from_ref(&other));
            fixture.relay_offline(offline);
            refused.store(0, Ordering::SeqCst);
            let public = gateway.public("workers.test", Duration::from_secs(5)).await;
            // Twice, so that a Worker whose first host left comes back to it.
            for worker in workers.iter().chain(&workers) {
                // 502 is the Worker's forged answer; without a host it is 503.
                let answer = open(&public, worker, "/forge").await.map(drop);
                assert_eq!(answer, Err(502), "{worker}, relay offline: {offline}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let refused = refused.load(Ordering::SeqCst);
            assert!(refused > 0 && (offline || refused == 1), "{refused}");
        }
    }

    /// Between the commit and the client's 101 (#267): a broadcast already reaches the new socket, and a client that
    /// leaves is one `webSocketError` for the object, which then no longer holds it.
    pub async fn before_the_answer() {
        let (fixture, _platform, _) = start(Limits::default()).await;
        let gateway = &fixture.gateways[0];
        let mut other = connect(&fixture.gateways[1].address).await;
        gateway.endpoint.hold_answers.store(true, Ordering::SeqCst);

        let address = gateway.address.clone();
        let opening = tokio::spawn(async move { connect(&address).await });
        gateway.endpoint.answer_held.notified().await;
        fetch(&fixture, 0, "POST").await.unwrap();
        gateway.endpoint.release_answer.notify_one();
        let mut client = opening.await.unwrap();
        receive(&mut client, "all:").await;
        receive(&mut other, "all:").await;
        receive(&mut client, "alarm:").await;
        receive(&mut other, "alarm:").await;

        let address = gateway.address.clone();
        let leaving = tokio::spawn(async move { connect(&address).await });
        gateway.endpoint.answer_held.notified().await;
        leaving.abort();
        let _ = leaving.await;
        gateway.endpoint.release_answer.notify_one();
        logged(&fixture, 0, "left:").await;

        // Stopping tells the clients and their objects before it returns.
        gateway.endpoint.hold_answers.store(false, Ordering::SeqCst);
        let sockets = gateway.endpoint.current.lock().unwrap().clone();
        let (_, closed) = tokio::join!(sockets.drain(), client.next());
        match closed {
            Some(Ok(Message::Close(Some(frame)))) => assert_eq!(u16::from(frame.code), 1001),
            other => panic!("{other:?}"),
        }
        let log = log(&fixture, 0).await.unwrap();
        assert_eq!(
            log, r#"[["left:"],["left:"]]"#,
            "the lost client, then the closed one"
        );
        fetch(&fixture, 0, "POST").await.unwrap();
        receive(&mut other, "all:").await;
    }

    pub async fn scenario() {
        let (fixture, platform, hung) = start(Limits::default()).await;
        let mut a = connect(&fixture.gateways[0].address).await;
        let mut b = connect(&fixture.gateways[1].address).await;
        say(&mut a, "one").await;
        receive(&mut a, "v1:1:").await;

        // A message wakes the hibernated object: its handler runs once, and its write and the socket's attachment
        // are there.
        wait_asleep(&fixture, 0).await;
        say(&mut a, "two").await;
        receive(&mut a, "v1:2:one").await;
        assert_eq!(
            fetch(&fixture, 0, "POST").await.unwrap(),
            r#"[["one"],["two"]]"#
        );
        receive(&mut a, "all:two").await;
        receive(&mut b, "all:").await;
        // So can an alarm and a method call.
        receive(&mut a, "alarm:two").await;
        receive(&mut b, "alarm:").await;
        let call = pb::InvokeRequest {
            owner: "tenant".into(),
            rpc: "tell".into(),
            ..Default::default()
        };
        let awake = fixture.hosts[0].acquire(&actor()).await.unwrap();
        awake.request(call).await.unwrap();
        receive(&mut a, "rpc:two").await;
        receive(&mut b, "rpc:").await;

        // The method call read `b`'s attachment, so an event with an older one shows the handler what it read.
        say(&mut b, "who").await;
        let Some(Ok(Message::Binary(connection))) = b.next().await else {
            panic!("no connection")
        };
        receive(&mut b, "").await;
        let connection = pb::SocketConnection::decode(connection.as_ref()).unwrap();
        let older = pb::SocketEvent {
            connection: Some(connection),
            kind: pb::socket_event::Kind::Message as i32,
            frame: Some(pb::SocketFrame {
                data: b"who".to_vec(),
                text: true,
            }),
            attachment: b"older".to_vec(),
            ..Default::default()
        };
        awake.socket(older).await.unwrap();
        drop(awake);
        assert!(matches!(b.next().await, Some(Ok(Message::Binary(_)))));
        receive(&mut b, "").await;

        // A new deployment runs the next message; the sockets stay.
        platform.0.store(1, Ordering::SeqCst);
        say(&mut b, "three").await;
        receive(&mut b, "v2:3:").await;

        // A message that waits behind an event that changes its socket's attachment sees the change, also if the object
        // restarts on a new deployment in between.
        say(&mut b, "mark").await;
        hung.notified().await;
        say(&mut a, "four").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        platform.0.store(2, Ordering::SeqCst);
        receive(&mut a, "v3:5:marked").await;

        // Effects over the event's limits fail while the handler still runs, so an alarm that has them stays set and
        // fires again.
        say(&mut a, "flood").await;
        receive(&mut a, "alarm:four").await;
        receive(&mut b, "alarm:marked").await;
        say(&mut a, "five").await;
        receive(&mut a, "v3:8:four").await;

        // A handler that throws sends nothing, and its socket closes. Its write stays.
        let mut c = connect(&fixture.gateways[0].address).await;
        say(&mut c, "throw").await;
        ends(&mut c).await;
        logged(&fixture, 0, "left:").await;

        // The holder loses its lease in the middle of a handler: the message is not replayed, and the write it had
        // acknowledged is in the volume, where another holder finds it once.
        say(&mut b, "hang").await;
        hung.notified().await;
        for slot in &fixture.volumes_online[..2] {
            slot.store(false, Ordering::SeqCst);
        }
        ends(&mut b).await;
        for slot in &fixture.volumes_online[..2] {
            slot.store(true, Ordering::SeqCst);
        }
        fixture.publish_second_holder();
        let found = logged(&fixture, 1, "hang").await;
        assert_eq!(found.matches("hang").count(), 1, "{found}");

        // A reply whose event's write finds no quorum never leaves, though the handler ignores the failure.
        let mut d = connect(&fixture.gateways[1].address).await;
        for slot in &fixture.volumes_online[..2] {
            slot.store(false, Ordering::SeqCst);
        }
        say(&mut d, "unwritten").await;
        ends(&mut d).await;
    }
}

#[cfg(not(madsim))]
#[tokio::test]
async fn customer_handlers_run_once_and_reply_after_their_writes() {
    handlers::scenario().await;
}

#[cfg(not(madsim))]
#[tokio::test]
async fn a_client_reaches_an_object_through_the_public_listener() {
    handlers::public().await;
}

#[cfg(not(madsim))]
#[tokio::test]
async fn previews_leave_the_active_deployment_alone_while_others_are_behind() {
    handlers::previews().await;
}

#[cfg(not(madsim))]
#[tokio::test]
async fn worker_requests_leave_a_host_that_left() {
    handlers::leaving().await;
}

#[cfg(not(madsim))]
#[tokio::test]
async fn a_socket_belongs_to_its_object_before_the_client_has_its_answer() {
    handlers::before_the_answer().await;
}

#[cfg(madsim)]
#[test]
fn customer_handlers_run_once_and_reply_after_their_writes() {
    simulate(handlers::scenario);
}

#[cfg(madsim)]
#[test]
fn a_client_reaches_an_object_through_the_public_listener() {
    simulate(handlers::public);
}

#[cfg(madsim)]
#[test]
fn previews_leave_the_active_deployment_alone_while_others_are_behind() {
    simulate(handlers::previews);
}

#[cfg(madsim)]
#[test]
fn a_socket_belongs_to_its_object_before_the_client_has_its_answer() {
    simulate(handlers::before_the_answer);
}

#[cfg(madsim)]
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
fn simulate<F: Future<Output = ()> + Send + 'static>(scenario: fn() -> F) {
    for seed in 1..=3 {
        // Debug builds of the nested futures need more than a test thread's stack.
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn(move || {
                let mut runtime =
                    madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
                runtime.set_time_limit(Duration::from_secs(120));
                runtime.block_on(async {
                    madsim::runtime::Handle::current()
                        .create_node()
                        .ip("10.8.0.1".parse().unwrap())
                        .build()
                        .spawn(scenario())
                        .await
                        .unwrap();
                });
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
