//! #123 / S-15: callback paging, fair deadlines and durable roster recovery through real services.
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::sockets::Context;
use bedrock_compute::runtime::{Error, Event, ExecutionSpec, Executor, Instance};
use bedrock_lib::volume as pb;
use bedrock_lib::websockets::Limits;
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use tokio::sync::Notify;
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

#[allow(dead_code)] // The shared fixture also serves the sibling lifecycle contract.
#[path = "support/websockets.rs"]
mod support;
use support::{Fixture, actor, offered, switching};

type Socket = WebSocketStream<tokio::net::TcpStream>;
#[derive(Default)]
struct Backend {
    attachment_bytes: usize,
    opened: Mutex<Vec<pb::SocketConnection>>,
    terminal: Mutex<Vec<(String, i32)>>,
    changed: Notify,
    message_entered: Notify,
    resume_message: Notify,
    events: Mutex<Vec<i32>>,
}
struct Adapter(Arc<Backend>);
struct Object(Arc<Backend>);
#[async_trait]
impl Executor for Adapter {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        assert!(matches!(spec, ExecutionSpec::Actor { .. }));
        Ok(Box::new(Object(self.0.clone())))
    }
}
#[async_trait]
impl Instance for Object {
    async fn invoke(&mut self, _: Vec<u8>) -> Result<Vec<u8>, Error> {
        unreachable!("typed actor event")
    }

    async fn event(&mut self, event: Event, sockets: &mut Context<'_>) -> Result<Vec<u8>, Error> {
        match event {
            Event::Socket(event) => {
                self.0.events.lock().unwrap().push(event.kind);
                let reference = event.connection.unwrap();
                match pb::socket_event::Kind::try_from(event.kind).unwrap() {
                    pb::socket_event::Kind::Abandoned
                    | pb::socket_event::Kind::Close
                    | pb::socket_event::Kind::Error => {
                        self.0
                            .terminal
                            .lock()
                            .unwrap()
                            .push((reference.id, event.kind));
                        self.0.changed.notify_one();
                    }
                    pb::socket_event::Kind::Message => {
                        self.0.message_entered.notify_one();
                        self.0.resume_message.notified().await;
                    }
                }
                Ok(Vec::new())
            }
            Event::Request(request) => {
                let command = request.payload;
                if let Some(reference) = offered(&command) {
                    sockets.accept(reference.clone()).await?;
                    if self.0.attachment_bytes != 0 {
                        sockets.attachment(&reference.id, vec![7; self.0.attachment_bytes])?;
                    }
                    self.0.opened.lock().unwrap().push(reference);
                    return Ok(switching());
                }
                if command == b"hold" {
                    self.0.message_entered.notify_one();
                    self.0.resume_message.notified().await;
                    return Ok(Vec::new());
                }
                let connections = sockets.connections().await?;
                if let Some(text) = command.strip_prefix(b"broadcast") {
                    let text = if text.is_empty() { &b"wave"[..] } else { text };
                    for connection in connections.iter() {
                        sockets.send(&connection.reference.id, text.to_vec(), true)?;
                    }
                    Ok(Vec::new())
                } else {
                    assert_eq!(command, b"snapshot");
                    Ok(pb::SocketReport {
                        results: connections
                            .iter()
                            .map(|connection| pb::SocketResult {
                                id: connection.reference.id.clone(),
                                outcome: connection.outcome as i32,
                                detail: connection.attachment.len().to_string(),
                            })
                            .collect(),
                    }
                    .encode_to_vec())
                }
            }
            _ => unreachable!("no alarm in this contract"),
        }
    }
}

#[cfg(not(madsim))]
#[tokio::test]
async fn text_and_close_in_one_write_dispatch_message_before_close() {
    use pb::sockets_server::Sockets as _;
    use tokio::io::AsyncWriteExt;

    let backend = Arc::new(Backend::default());
    let fixture = Fixture::new(Arc::new(Adapter(backend.clone())), Limits::default()).await;
    let mut client = connect(&fixture.gateways[0].address).await;
    // Masked Text("x") and Close(1000), deliberately in a single transport write.
    client
        .get_mut()
        .write_all(&[
            0x81,
            0x81,
            1,
            2,
            3,
            4,
            b'x' ^ 1,
            0x88,
            0x82,
            5,
            6,
            7,
            8,
            3 ^ 5,
            232 ^ 6,
        ])
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), backend.message_entered.notified())
        .await
        .expect("peer Close discarded the accepted Message");
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), client.next())
                .await
                .expect("Gateway did not read the peer Close")
                .unwrap()
                .unwrap(),
            Message::Close(_)
        ),
        "Gateway did not acknowledge the peer Close while Message was blocked"
    );
    assert!(
        backend.terminal.lock().unwrap().is_empty(),
        "Close overtook a pending Message"
    );
    let reference = backend.opened.lock().unwrap()[0].clone();
    let owner = fixture.gateways[0].endpoint.current.lock().unwrap().clone();
    let answer = owner
        .lookup(tonic::Request::new(pb::SocketLookup {
            actor: Some(actor()),
            ids: vec![reference.id.clone()],
            presence_only: false,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.sockets[0].outcome,
        pb::SocketOutcome::Accepted as i32
    );
    let report = owner
        .apply(tonic::Request::new(pb::SocketApply {
            actor: Some(actor()),
            epoch: 100,
            event: 1,
            effects: vec![pb::SocketEffect {
                id: reference.id.clone(),
                action: Some(pb::socket_effect::Action::Attachment(vec![1])),
            }],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        report.results[0].outcome,
        pb::SocketOutcome::Unavailable as i32
    );
    backend.resume_message.notify_one();
    wait_terminal(&backend, &reference.id, pb::socket_event::Kind::Close).await;
    assert_eq!(
        *backend.events.lock().unwrap(),
        vec![
            pb::socket_event::Kind::Message as i32,
            pb::socket_event::Kind::Close as i32,
        ]
    );
}

async fn in_node(future: impl Future<Output = ()> + Send + 'static) {
    #[cfg(madsim)]
    madsim::runtime::Handle::current()
        .create_node()
        .ip("10.8.0.1".parse().unwrap())
        .build()
        .spawn(future)
        .await
        .unwrap();
    #[cfg(not(madsim))]
    future.await;
}
async fn connect(address: &str) -> Socket {
    tokio::time::timeout(Duration::from_secs(60), try_connect(address))
        .await
        .expect("socket handshake deadline")
        .unwrap()
}
async fn try_connect(address: &str) -> Result<Socket, tokio_tungstenite::tungstenite::Error> {
    let transport = tokio::net::TcpStream::connect(address).await?;
    tokio_tungstenite::client_async(format!("ws://{address}/"), transport)
        .await
        .map(|(socket, _)| socket)
}
async fn snapshot(fixture: &Fixture, host: usize) -> Vec<pb::SocketResult> {
    let result = fixture.hosts[host]
        .acquire(&actor())
        .await
        .unwrap()
        .invoke(b"snapshot".to_vec())
        .await
        .unwrap();
    pb::SocketReport::decode(result.as_slice()).unwrap().results
}
async fn wait_terminal(backend: &Backend, id: &str, kind: pb::socket_event::Kind) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let changed = backend.changed.notified();
            if backend
                .terminal
                .lock()
                .unwrap()
                .iter()
                .any(|(seen, event)| seen == id && *event == kind as i32)
            {
                return;
            }
            changed.await;
        }
    })
    .await
    .expect("terminal event was blocked by the lowered roster cap");
}

/// A message that waits for a busy object until its Gateway gives up never runs (#190), also if the host does not hear
/// that the Gateway did.
#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn a_message_that_outwaits_its_gateway_never_runs() {
    in_node(async {
        let backend = Arc::new(Backend::default());
        let limits = Limits {
            recovery_ms: 1000,
            ..Limits::default()
        };
        let fixture = Fixture::new(Arc::new(Adapter(backend.clone())), limits).await;
        let mut client = connect(&fixture.gateways[0].address).await;
        let connection = backend.opened.lock().unwrap()[0].clone();
        let awake = fixture.hosts[0].acquire(&actor()).await.unwrap();
        let busy = tokio::spawn(async move { awake.invoke(b"hold".to_vec()).await });
        backend.message_entered.notified().await;
        client.send(Message::Text("late".into())).await.unwrap();
        // This caller never gives up.
        let awake = fixture.hosts[0].acquire(&actor()).await.unwrap();
        let unheard = awake.socket(pb::SocketEvent {
            connection: Some(connection),
            kind: pb::socket_event::Kind::Message as i32,
            frame: Some(pb::SocketFrame {
                data: b"unheard".to_vec(),
                text: true,
            }),
            ..Default::default()
        });
        let unheard = tokio::time::timeout(Duration::from_secs(3), unheard).await;
        assert!(matches!(unheard, Ok(Err(Error::Handler(_)))), "{unheard:?}");
        let ended = tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .expect("the Gateway kept the socket");
        assert!(
            matches!(ended, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
            "{ended:?}"
        );
        // The host counts from the message's arrival, later than its Gateway, and the simulator cancels no call.
        tokio::time::sleep(Duration::from_secs(1)).await;
        backend.resume_message.notify_one();
        busy.await.unwrap().unwrap();
        // Queued behind every event that still waits.
        tokio::time::timeout(Duration::from_secs(3), snapshot(&fixture, 0))
            .await
            .expect("the late message runs");
        let message = pb::socket_event::Kind::Message as i32;
        assert!(!backend.events.lock().unwrap().contains(&message));
    })
    .await;
}

/// A Gateway that gives up on a message whose handler already runs leaves the object running, and so the calls queued
/// behind that message (#286).
#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn a_message_its_gateway_gave_up_on_keeps_the_object() {
    in_node(async {
        let backend = Arc::new(Backend::default());
        let limits = Limits {
            recovery_ms: 1000,
            ..Limits::default()
        };
        let fixture = Fixture::new(Arc::new(Adapter(backend.clone())), limits).await;
        let mut client = connect(&fixture.gateways[0].address).await;
        client.send(Message::Text("slow".into())).await.unwrap();
        backend.message_entered.notified().await;
        let awake = fixture.hosts[0].acquire(&actor()).await.unwrap();
        let mut queued = tokio::spawn(async move { awake.invoke(b"snapshot".to_vec()).await });
        // The Gateway closes the socket once it has given up.
        let ended = tokio::time::timeout(Duration::from_secs(3), client.next())
            .await
            .expect("the Gateway kept the socket");
        assert!(
            matches!(ended, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
            "{ended:?}"
        );
        // Time for the cancelled call to reach the host, where it must not end the message.
        let early = tokio::time::timeout(Duration::from_millis(500), &mut queued).await;
        assert!(early.is_err(), "the message was cut off: {early:?}");
        backend.resume_message.notify_one();
        queued.await.unwrap().unwrap();
    })
    .await;
}

/// One event reaches a full roster (#190): 1,024 sockets of two Gateways, with the largest message that fits 1 MiB for
/// all of them.
#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
#[cfg_attr(not(madsim), ignore = "opens over 2,048 files: needs `ulimit -n 4096`")]
async fn one_event_broadcasts_to_a_full_roster_over_two_gateways() {
    in_node(async {
        let limits = Limits::default();
        let roster = limits.roster;
        // What an effect takes beside its text.
        let largest = limits.effect_bytes / roster - 42;
        let fixture = Fixture::new(Arc::new(Adapter(Arc::new(Backend::default()))), limits).await;
        let addresses = [0, 1].map(|at| fixture.gateways[at].address.clone());
        let mut clients: Vec<Socket> = futures_util::stream::iter(0..roster)
            .map(|at| {
                let address = addresses[at % 2].clone();
                async move { connect(&address).await }
            })
            .buffer_unordered(16)
            .collect()
            .await;
        let awake = fixture.hosts[0].acquire(&actor()).await.unwrap();
        let broadcast =
            |bytes: usize| awake.invoke([&b"broadcast"[..], &vec![b'x'; bytes]].concat());
        // A byte more for each is refused as a whole: nobody receives it.
        assert!(broadcast(largest + 1).await.is_err());
        broadcast(largest).await.unwrap();
        for client in &mut clients {
            let message = tokio::time::timeout(Duration::from_secs(3), client.next())
                .await
                .expect("a socket missed the broadcast")
                .unwrap()
                .unwrap();
            assert_eq!(message, Message::Text("x".repeat(largest).into()));
        }
    })
    .await;
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn capacity_reconciliation_reclaims_only_confirmed_missing_connections() {
    in_node(async {
        let backend = Arc::new(Backend {
            attachment_bytes: 16,
            ..Backend::default()
        });
        let limits = Limits {
            roster: 1,
            ..Limits::default()
        };
        let fixture = Fixture::new(Arc::new(Adapter(backend.clone())), limits).await;
        let old = connect(&fixture.gateways[0].address).await;
        let reference = backend.opened.lock().unwrap()[0].clone();
        let refused = fixture.compute_refused.load(Ordering::SeqCst);
        fixture.compute_online.store(false, Ordering::SeqCst);
        drop(old);
        tokio::time::timeout(Duration::from_secs(3), async {
            use pb::sockets_server::Sockets as _;
            loop {
                let owner = fixture.gateways[0].endpoint.current.lock().unwrap().clone();
                let answer = owner
                    .lookup(tonic::Request::new(pb::SocketLookup {
                        actor: Some(actor()),
                        ids: vec![reference.id.clone()],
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
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("old transport/Close attempt did not settle");
        fixture.compute_online.store(true, Ordering::SeqCst);
        let _replacement = connect(&fixture.gateways[0].address).await;
        assert_eq!(
            backend.opened.lock().unwrap().len(),
            2,
            "missing candidate kept the only registration slot"
        );
        let current = snapshot(&fixture, 0).await;
        assert_eq!(current.len(), 1);
        assert_ne!(current[0].id, reference.id);
        let endpoint = &fixture.gateways[0].endpoint;
        let presence_before = endpoint.presence_only_calls.load(Ordering::SeqCst);
        let bytes_before = endpoint.lookup_attachment_bytes.load(Ordering::SeqCst);
        assert!(try_connect(&fixture.gateways[0].address).await.is_err());
        assert_eq!(
            endpoint.presence_only_calls.load(Ordering::SeqCst),
            presence_before + 1
        );
        assert_eq!(
            endpoint.lookup_attachment_bytes.load(Ordering::SeqCst),
            bytes_before
        );
        assert_eq!(
            backend.opened.lock().unwrap().len(),
            2,
            "a full roster accepted a socket despite a live candidate"
        );
        fixture.gateways[0]
            .endpoint
            .unavailable
            .store(true, Ordering::SeqCst);
        let rejected = tokio::time::timeout(
            Duration::from_secs(3),
            try_connect(&fixture.gateways[0].address),
        )
        .await
        .unwrap();
        assert!(
            rejected.is_err(),
            "unavailable candidate stopped counting toward capacity"
        );
        let unknown = snapshot(&fixture, 0).await;
        assert_eq!(unknown.len(), 1);
        assert_eq!(unknown[0].outcome, pb::SocketOutcome::Unavailable as i32);
        fixture.gateways[0]
            .endpoint
            .unavailable
            .store(false, Ordering::SeqCst);
        assert_eq!(
            snapshot(&fixture, 0).await[0].outcome,
            pb::SocketOutcome::Accepted as i32
        );
    })
    .await;
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn lowering_the_registration_cap_preserves_lookup_and_terminal_cleanup() {
    in_node(async {
        let backend = Arc::new(Backend::default());
        let original = Limits {
            roster: 2,
            callback_concurrency: 1,
            callback_ms: 32,
            ..Limits::default()
        };
        let lower = Limits {
            roster: 1,
            callback_ms: 2,
            ..original.clone()
        };
        let fixture = Fixture::new_with_compute_limits(
            Arc::new(Adapter(backend.clone())),
            original.clone(),
            [original, lower],
            2,
        )
        .await;
        let mut first = connect(&fixture.gateways[0].address).await;
        let second = connect(&fixture.gateways[1].address).await;
        let references = backend.opened.lock().unwrap().clone();
        tokio::time::timeout(
            bedrock_compute::actors::host::IDLE + Duration::from_secs(3),
            async {
                while fixture.hosts[0].awake().await != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            },
        )
        .await
        .unwrap();
        fixture.publish_second_holder();
        fixture.hosts[1].acquire(&actor()).await.unwrap();
        let recovered = snapshot(&fixture, 1).await;
        assert_eq!(recovered.len(), references.len());
        for reference in &references {
            assert!(
                recovered.iter().any(|result| result.id == reference.id
                    && result.outcome == pb::SocketOutcome::Accepted as i32),
                "lowering the cap starved an existing owner's Lookup"
            );
        }
        let presence_before: Vec<_> = fixture
            .gateways
            .iter()
            .map(|gateway| gateway.endpoint.presence_only_calls.load(Ordering::SeqCst))
            .collect();
        assert!(try_connect(&fixture.gateways[0].address).await.is_err());
        for (gateway, before) in fixture.gateways.iter().zip(presence_before) {
            assert_eq!(
                gateway.endpoint.presence_only_calls.load(Ordering::SeqCst),
                before + 1,
                "admission did not reconcile an existing owner after lowering the cap"
            );
        }
        first.close(None).await.unwrap();
        wait_terminal(&backend, &references[0].id, pb::socket_event::Kind::Close).await;
        let remaining = snapshot(&fixture, 1).await;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, references[1].id);
        drop(second);
        wait_terminal(&backend, &references[1].id, pb::socket_event::Kind::Error).await;
        assert!(snapshot(&fixture, 1).await.is_empty());
        let _new = connect(&fixture.gateways[0].address).await;
        assert_eq!(snapshot(&fixture, 1).await.len(), 1);
    })
    .await;
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn later_lookup_pages_failing_preserves_successful_pages_and_unknown_references() {
    in_node(async {
        let limits = Limits {
            attachment_bytes: 64 * 1024 * 1024,
            effect_bytes: 65 * 1024 * 1024,
            ..Limits::default()
        };
        let fixture = Fixture::new(Arc::new(Adapter(Arc::new(Backend::default()))), limits).await;
        let _first = connect(&fixture.gateways[0].address).await;
        let _second = connect(&fixture.gateways[0].address).await;
        fixture.gateways[0]
            .endpoint
            .lookups_before_unavailable
            .store(1, Ordering::SeqCst);
        let partial = snapshot(&fixture, 0).await;
        assert_eq!(partial.len(), 2);
        assert_eq!(
            partial
                .iter()
                .filter(|result| result.outcome == pb::SocketOutcome::Accepted as i32)
                .count(),
            1
        );
        assert_eq!(
            partial
                .iter()
                .filter(|result| result.outcome == pb::SocketOutcome::Unavailable as i32)
                .count(),
            1
        );
        fixture.gateways[0]
            .endpoint
            .lookups_before_unavailable
            .store(usize::MAX, Ordering::SeqCst);
        let recovered = snapshot(&fixture, 0).await;
        let mut expected_ids: Vec<_> = partial.iter().map(|result| result.id.clone()).collect();
        let mut recovered_ids: Vec<_> = recovered.iter().map(|result| result.id.clone()).collect();
        expected_ids.sort();
        recovered_ids.sort();
        assert_eq!(recovered_ids, expected_ids);
        assert!(
            recovered
                .iter()
                .all(|result| result.outcome == pb::SocketOutcome::Accepted as i32)
        );
    })
    .await;
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn smaller_gateway_limits_split_lookup_without_losing_single_connection_results() {
    in_node(async {
        let backend = Arc::new(Backend {
            attachment_bytes: 16,
            ..Backend::default()
        });
        let gateway = Limits {
            roster: 1,
            attachment_bytes: 16,
            ..Limits::default()
        };
        let compute = Limits {
            roster: 2,
            attachment_bytes: 32,
            ..gateway.clone()
        };
        let fixture = Fixture::new_with_compute_limits(
            Arc::new(Adapter(backend.clone())),
            gateway,
            [compute.clone(), compute],
            1,
        )
        .await;
        let _first = connect(&fixture.gateways[0].address).await;
        let _second = connect(&fixture.gateways[0].address).await;
        let results = snapshot(&fixture, 0).await;
        let expected = backend.opened.lock().unwrap().clone();
        assert_eq!(results.len(), expected.len());
        for reference in expected {
            let result = results
                .iter()
                .find(|result| result.id == reference.id)
                .unwrap();
            assert_eq!(result.outcome, pb::SocketOutcome::Accepted as i32);
            assert_eq!(result.detail, "16");
        }
    })
    .await;
}

#[cfg(not(madsim))]
#[tokio::test]
async fn valid_large_attachments_are_enumerated_without_exceeding_a_gateway_reply() {
    let attachment_bytes = 64 * 1024 * 1024;
    let backend = Arc::new(Backend {
        attachment_bytes,
        ..Backend::default()
    });
    let limits = Limits {
        attachment_bytes,
        effect_bytes: 65 * 1024 * 1024,
        callback_ms: 30_000,
        recovery_ms: 60_000,
        ..Limits::default()
    };
    let fixture = Fixture::new(Arc::new(Adapter(backend.clone())), limits).await;
    let _first = connect(&fixture.gateways[0].address).await;
    let _second = connect(&fixture.gateways[0].address).await;
    let results = snapshot(&fixture, 0).await;
    assert_eq!(results.len(), 2);
    for result in &results {
        assert_eq!(
            result.outcome,
            pb::SocketOutcome::Accepted as i32,
            "two valid attachments exceeded an unpaged reply"
        );
        assert_eq!(result.detail, attachment_bytes.to_string());
    }
    // The first owner already fills the shared payload budget exactly. A second owner
    // must not obtain another budget, and an excess result must keep its durable reference.
    let _third = connect(&fixture.gateways[1].address).await;
    let bounded = snapshot(&fixture, 0).await;
    assert_eq!(bounded.len(), 3);
    assert_eq!(
        bounded
            .iter()
            .filter(|result| result.outcome == pb::SocketOutcome::Accepted as i32)
            .count(),
        2
    );
    let unavailable = bounded
        .iter()
        .find(|result| result.outcome == pb::SocketOutcome::Unavailable as i32)
        .unwrap();
    assert_eq!(unavailable.detail, "0");
    let unavailable_owner = backend
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|reference| reference.id == unavailable.id)
        .unwrap()
        .gateway
        .clone()
        .unwrap()
        .node_id;
    for (index, gateway) in fixture.gateways.iter().enumerate() {
        gateway.endpoint.unavailable.store(
            format!("gateway-{index}") != unavailable_owner,
            Ordering::SeqCst,
        );
    }
    let retried = snapshot(&fixture, 0).await;
    assert_eq!(
        retried.len(),
        3,
        "excess attachment pruned a live reference"
    );
    let recovered = retried
        .iter()
        .find(|result| result.id == unavailable.id)
        .unwrap();
    assert_eq!(recovered.outcome, pb::SocketOutcome::Accepted as i32);
    assert_eq!(recovered.detail, attachment_bytes.to_string());
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn stalled_first_waves_leave_time_for_later_lookup_and_apply_owners_without_replay() {
    in_node(async {
        let limits = Limits {
            callback_concurrency: 1,
            callback_ms: 1200,
            ..Limits::default()
        };
        let fixture =
            Fixture::new_with_gateways(Arc::new(Adapter(Arc::new(Backend::default()))), limits, 3)
                .await;
        let _slow = connect(&fixture.gateways[0].address).await;
        let mut second = connect(&fixture.gateways[1].address).await;
        let mut third = connect(&fixture.gateways[2].address).await;
        fixture.gateways[0]
            .endpoint
            .stall_lookup
            .store(true, Ordering::SeqCst);
        let results = snapshot(&fixture, 0).await;
        assert_eq!(
            results
                .iter()
                .filter(|result| result.outcome == pb::SocketOutcome::Accepted as i32)
                .count(),
            2,
            "first Lookup wave consumed the total deadline"
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| result.outcome == pb::SocketOutcome::Unavailable as i32)
                .count(),
            1
        );
        fixture.gateways[0]
            .endpoint
            .stall_lookup
            .store(false, Ordering::SeqCst);
        fixture.gateways[0]
            .endpoint
            .stall_apply
            .store(true, Ordering::SeqCst);
        let awake = fixture.hosts[0].acquire(&actor()).await.unwrap();
        let broadcast = tokio::spawn(async move { awake.invoke(b"broadcast".to_vec()).await });
        tokio::time::timeout(
            Duration::from_secs(2),
            fixture.gateways[0].endpoint.apply_started.notified(),
        )
        .await
        .unwrap();
        tokio::time::timeout(
            Duration::from_millis(1200) + Duration::from_secs(1),
            async {
                assert_eq!(
                    second.next().await.unwrap().unwrap(),
                    Message::Text("wave".into())
                );
                assert_eq!(
                    third.next().await.unwrap().unwrap(),
                    Message::Text("wave".into())
                );
            },
        )
        .await
        .expect("first Apply wave consumed every later owner's deadline");
        tokio::time::timeout(Duration::from_secs(2), broadcast)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            fixture.gateways[0]
                .endpoint
                .apply_calls
                .load(Ordering::SeqCst),
            1,
            "ambiguous Apply was replayed"
        );
    })
    .await;
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn small_callback_budget_reserves_time_for_a_later_apply_owner() {
    in_node(async {
        let limits = Limits {
            roster: 2,
            callback_concurrency: 1,
            callback_ms: 32,
            ..Limits::default()
        };
        let fixture = Fixture::new(Arc::new(Adapter(Arc::new(Backend::default()))), limits).await;
        let _first = connect(&fixture.gateways[0].address).await;
        let mut second = connect(&fixture.gateways[1].address).await;
        fixture.gateways[0]
            .endpoint
            .stall_apply
            .store(true, Ordering::SeqCst);
        fixture.hosts[0]
            .acquire(&actor())
            .await
            .unwrap()
            .invoke(b"broadcast".to_vec())
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), second.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Message::Text("wave".into()),
            "the stalled first owner exhausted the later Apply owner's budget"
        );
        assert_eq!(
            fixture.gateways[0]
                .endpoint
                .apply_calls
                .load(Ordering::SeqCst),
            1
        );
    })
    .await;
}

async fn pending_apply_stops(lease_loss: bool) {
    let limits = Limits {
        callback_concurrency: 1,
        callback_ms: 20_000,
        recovery_ms: 30_000,
        ..Limits::default()
    };
    let fixture = Fixture::new(Arc::new(Adapter(Arc::new(Backend::default()))), limits).await;
    let _first = connect(&fixture.gateways[0].address).await;
    let _second = connect(&fixture.gateways[1].address).await;
    fixture.gateways[0]
        .endpoint
        .stall_apply
        .store(true, Ordering::SeqCst);
    let awake = fixture.hosts[0].acquire(&actor()).await.unwrap();
    let broadcast = tokio::spawn(async move { awake.invoke(b"broadcast".to_vec()).await });
    tokio::time::timeout(
        Duration::from_secs(2),
        fixture.gateways[0].endpoint.apply_started.notified(),
    )
    .await
    .unwrap();
    let deadline = if lease_loss {
        for volume in &fixture.volumes_online[..2] {
            volume.store(false, Ordering::SeqCst);
        }
        // The client's independent RPC timeout is 5 s; it cannot explain completion by this deadline.
        bedrock_compute::actors::volume::FENCE + Duration::from_millis(500)
    } else {
        let _ = tokio::time::timeout(Duration::from_millis(10), fixture.hosts[0].delete(&actor()))
            .await;
        Duration::from_secs(1)
    };
    assert!(
        tokio::time::timeout(deadline, broadcast)
            .await
            .expect("fenced holder kept a pending Apply alive until callback timeout")
            .unwrap()
            .is_err()
    );
    assert_eq!(
        fixture.gateways[0]
            .endpoint
            .apply_calls
            .load(Ordering::SeqCst),
        1
    );
    assert_eq!(
        fixture.gateways[1]
            .endpoint
            .apply_calls
            .load(Ordering::SeqCst),
        0,
        "a later Apply started after serving stopped"
    );
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn pending_applies_are_cancelled_when_the_host_stops() {
    in_node(pending_apply_stops(false)).await;
}

#[cfg_attr(madsim, madsim::test)]
#[cfg_attr(not(madsim), tokio::test)]
async fn pending_applies_are_cancelled_when_the_writer_loses_its_lease() {
    in_node(pending_apply_stops(true)).await;
}
