//! #112 / S-04: the volume client against three real `bedrock-volume` services over loopback HTTP/2, where tonic's 4 MiB
//! default decode limit applies (the simulated transport has none). Values that each fit an entry, but together exceed
//! the limit, still come back from `read` and `scan`.
#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bedrock_compute::actors::volume::{Host, Slot, Writer};
use bedrock_lib::admin::Admin;
use bedrock_lib::placement::{Owner, State};
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume::{self as pb, volume_server::VolumeServer};
use bedrock_volume::serve::Service;
use bedrock_volume::store::Store;
use prost::Message;
use tokio::runtime::Runtime;
use tonic::codegen::{Body, BoxFuture, Service as HttpService, http};
use tonic::server::NamedService;

/// The volume nodes' runtime, apart from the Compute host's as in production, where they are other processes: moving large
/// entries through the nodes must not hold up the host's heartbeats (#208). Dropping it stops them and frees their stores.
struct Volumes(Option<Runtime>);

impl Volumes {
    fn start() -> Self {
        Volumes(Some(Runtime::new().unwrap()))
    }

    async fn slot(&self, i: usize, message_bytes: usize) -> Slot {
        self.slot_with_slow_reads(i, message_bytes, Duration::ZERO)
            .await
    }

    async fn slot_with_slow_reads(&self, i: usize, message_bytes: usize, delay: Duration) -> Slot {
        let runtime = self.0.as_ref().expect("taken on drop");
        runtime
            .spawn(serve(i, message_bytes, delay))
            .await
            .expect("the volume node starts")
    }
}

impl Drop for Volumes {
    fn drop(&mut self) {
        // A test is async, where dropping a runtime itself would panic.
        self.0.take().expect("dropped once").shutdown_background();
    }
}

/// A volume node that answers each `Read` only after `delay`, and everything else at once.
#[derive(Clone)]
struct SlowReads<S> {
    node: S,
    delay: Duration,
}

impl<S: NamedService> NamedService for SlowReads<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> HttpService<http::Request<B>> for SlowReads<S>
where
    S: HttpService<http::Request<B>, Future: Send + 'static>,
    B: Body,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<S::Response, S::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.node.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let read = request.uri().path().ends_with("/Read");
        let delay = if read { self.delay } else { Duration::ZERO };
        let reply = self.node.call(request);
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            reply.await
        })
    }
}

async fn serve(i: usize, message_bytes: usize, delay: Duration) -> Slot {
    let name = format!("volume-{i}");
    let cell = format!("cell-{i}");
    let store = Arc::new(Store::new(Arc::new(MemoryEngine::new("volume"))));
    let service = Service::new(&Admin::new(), store, &name, &cell, "dc1").unwrap();
    *service.directory.write().unwrap() = BTreeMap::from([(
        0,
        vec![Owner {
            node: name.clone(),
            state: State::Ready,
        }],
    )]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SlowReads {
                node: VolumeServer::new(service)
                    .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(message_bytes),
                delay,
            })
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    Slot {
        cell: cell.clone(),
        address,
        identity: tls::Identity {
            service: "volume".into(),
            cell,
            node_id: name,
            host: "127.0.0.1".into(),
        },
    }
}

/// #126 / S-18: one maximum-size value and a nearly 100 MiB atomic bulk, including its retained event,
/// traverse real tonic rather than the simulation's unlimited message transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_kv_bulk_and_its_retained_event_fit_one_quorum_entry() {
    use bedrock_lib::kv;
    let volumes = Volumes::start();
    let slots = [
        volumes.slot(0, kv::MAX_MESSAGE_BYTES).await,
        volumes.slot(1, kv::MAX_MESSAGE_BYTES).await,
        volumes.slot(2, kv::MAX_MESSAGE_BYTES).await,
    ];
    let recovery_slots = slots.clone();
    let holder = pb::Holder {
        cell: "cell-0".into(),
        host: "compute-large".into(),
    };
    let host = Host::start(Arc::new(Peers::new(&Admin::new())), holder.clone());
    let actor = pb::Actor {
        namespace: "large".into(),
        id: format!("eu_{}a", "d".repeat(25)),
        kind: 5,
    };
    let writer = Writer::open(host, actor.clone(), slots, 0).await.unwrap();
    let mut changes = Vec::new();
    let mut original = kv::Write::default();
    for n in 0..4u8 {
        let key = vec![b'd', b'/', b'a' + n];
        let size = kv::MAX_VALUE - if n == 0 { 0 } else { 1024 };
        let value = vec![n + 1; size];
        original.changes.push(kv::Mutation {
            key: key.clone(),
            value: Some(kv::Stored {
                value: value.clone(),
                ..Default::default()
            }),
            ..Default::default()
        });
        changes.push(pb::Change {
            key,
            value: Some(value.into()),
        });
    }
    changes.push(pb::Change {
        key: b"e/1".to_vec(),
        value: Some(original.encode_to_vec().into()),
    });
    drop(original);
    let entry = pb::Entry {
        changes,
        ..Default::default()
    };
    let entry_bytes = entry.encoded_len();
    assert!(entry_bytes < kv::MAX_ENTRY_BYTES);
    let started = bedrock_lib::monotonic_now();
    let changes = entry.changes;
    let sequence = writer.commit(changes.clone(), None, 1234).await.unwrap();
    let commit = started.elapsed();
    writer.commit(changes, None, 1235).await.unwrap();
    let assert_bulk = |entry: &pb::Entry, expected_seq| {
        assert_eq!(entry.seq, expected_seq);
        assert_eq!(entry.changes.len(), 5);
        for n in 0..4u8 {
            let key = [b'd', b'/', b'a' + n];
            let value = entry
                .changes
                .iter()
                .find(|change| change.key == key)
                .unwrap()
                .value
                .as_ref()
                .unwrap();
            assert_eq!(value.len(), kv::MAX_VALUE - if n == 0 { 0 } else { 1024 });
            assert!(value.iter().all(|byte| *byte == n + 1));
        }
        let event = entry
            .changes
            .iter()
            .find(|change| change.key == b"e/1")
            .unwrap();
        let retained = kv::Write::decode(event.value.as_deref().unwrap()).unwrap();
        assert_eq!(retained.changes.len(), 4);
        for (n, change) in retained.changes.into_iter().enumerate() {
            assert_eq!(change.key, [b'd', b'/', b'a' + n as u8]);
            let stored = change.value.unwrap();
            let value = entry
                .changes
                .iter()
                .find(|value| value.key == change.key)
                .unwrap();
            assert_eq!(Some(stored.value.as_slice()), value.value.as_deref());
        }
    };
    let mut caught_up = None;
    for slot in recovery_slots {
        let mut client =
            pb::volume_client::VolumeClient::connect(format!("http://{}", slot.address))
                .await
                .unwrap()
                .max_decoding_message_size(kv::MAX_MESSAGE_BYTES);
        let head = client
            .log(pb::LogRequest {
                actor: Some(actor.clone()),
                holder: Some(holder.clone()),
                epoch: writer.epoch(),
                from: 0,
                limit: 1,
            })
            .await
            .unwrap()
            .into_inner();
        if head
            .answer
            .and_then(|answer| answer.slot)
            .and_then(|slot| slot.end)
            .is_some_and(|end| end.seq > sequence)
        {
            caught_up = Some(client);
            break;
        }
    }
    let mut volume = caught_up.expect("an acknowledged quorum holds the entire second entry");
    let page = volume
        .log(pb::LogRequest {
            actor: Some(actor.clone()),
            holder: Some(holder.clone()),
            epoch: writer.epoch(),
            from: 0,
            limit: 64,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        page.more,
        "two complete maximum bulks cannot share a recovery page"
    );
    let recovery_page_bytes = page.encoded_len();
    assert!(recovery_page_bytes < kv::MAX_MESSAGE_BYTES);
    assert_bulk(
        page.entries
            .iter()
            .find(|entry| entry.seq == sequence)
            .unwrap(),
        sequence,
    );
    let next = page.entries.last().unwrap().seq + 1;
    drop(page);
    let final_page = volume
        .log(pb::LogRequest {
            actor: Some(actor),
            holder: Some(holder),
            epoch: writer.epoch(),
            from: next,
            limit: 64,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!final_page.more);
    assert_eq!(final_page.entries.last().unwrap().seq, sequence + 1);
    assert_bulk(final_page.entries.last().unwrap(), sequence + 1);
    drop(final_page);
    let keys: Vec<_> = (0..4u8).map(|n| vec![b'd', b'/', b'a' + n]).collect();
    let read_started = bedrock_lib::monotonic_now();
    let read = writer.read(keys.clone()).await.unwrap();
    let read_duration = read_started.elapsed();
    assert_eq!(read.len(), 4);
    for (n, value) in read.iter().enumerate() {
        assert_eq!(value.key, keys[n]);
        let bytes = value.value.as_ref().unwrap();
        assert_eq!(bytes.len(), kv::MAX_VALUE - if n == 0 { 0 } else { 1024 });
        assert!(bytes.iter().all(|byte| *byte == n as u8 + 1));
    }
    eprintln!(
        "S-18 real HTTP/2: entry_bytes={entry_bytes}, recovery_page_bytes={recovery_page_bytes}, quorum_sequence={sequence}, commit_ms={}, read_ms={}",
        commit.as_millis(),
        read_duration.as_millis()
    );
}

/// #215: when memory is short, a slot can take longer than an ordinary call's 2 s to send a large value. Every slot being
/// that slow must not fail the read, nor stop the writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_slower_than_an_ordinary_call_completes() {
    let delay = Duration::from_secs(3);
    let volumes = Volumes::start();
    let slots = [
        volumes.slot_with_slow_reads(0, 4 << 20, delay).await,
        volumes.slot_with_slow_reads(1, 4 << 20, delay).await,
        volumes.slot_with_slow_reads(2, 4 << 20, delay).await,
    ];
    let holder = pb::Holder {
        cell: "cell-0".into(),
        host: "compute-slow".into(),
    };
    let host = Host::start(Arc::new(Peers::new(&Admin::new())), holder);
    let actor = pb::Actor {
        namespace: "slow".into(),
        id: format!("eu_{}a", "e".repeat(25)),
        kind: 0,
    };
    let writer = Writer::open(host, actor, slots, 0).await.unwrap();
    let change = pb::Change {
        key: b"k".to_vec(),
        value: Some(vec![1; 1 << 20].into()),
    };
    writer.commit(vec![change], None, 0).await.unwrap();
    let read = writer.read(vec![b"k".to_vec()]).await.unwrap();
    assert_eq!(read[0].value.as_ref().unwrap(), &vec![1; 1 << 20]);
    assert!(writer.serving());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn values_that_together_exceed_the_decode_limit_are_read_in_parts() {
    let volumes = Volumes::start();
    let slots = [
        volumes.slot(0, 4 << 20).await,
        volumes.slot(1, 4 << 20).await,
        volumes.slot(2, 4 << 20).await,
    ];
    let holder = pb::Holder {
        cell: "cell-0".into(),
        host: "compute-0".into(),
    };
    let host = Host::start(Arc::new(Peers::new(&Admin::new())), holder);
    let actor = pb::Actor {
        namespace: "ns".into(),
        id: format!("eu_{}a", "c".repeat(25)),
        kind: 0,
    };
    let writer = Writer::open(host, actor, slots, 0).await.unwrap();
    // Each value fits an entry; three of them are well over the 4 MiB default.
    let value = |n: u8| vec![n; 2 << 20];
    let keys: Vec<Vec<u8>> = (0..3u8).map(|n| vec![b'k', n]).collect();
    for (n, key) in keys.iter().enumerate() {
        let change = pb::Change {
            key: key.clone(),
            value: Some(value(n as u8).into()),
        };
        writer.commit(vec![change], None, 0).await.unwrap();
    }

    let values = writer.read(keys.clone()).await.unwrap();
    assert_eq!(values.len(), 3);
    for (n, read) in values.iter().enumerate() {
        assert_eq!(read.key, keys[n]);
        assert_eq!(read.value.as_deref(), Some(value(n as u8).as_slice()));
    }

    let mut scanned = Vec::new();
    let mut start = Vec::new();
    loop {
        let (page, more) = writer.scan(start.clone(), 10).await.unwrap();
        assert!(!page.is_empty());
        start = [page.last().unwrap().key.as_slice(), &[0]].concat();
        scanned.extend(page.into_iter().map(|v| v.key));
        if !more {
            break;
        }
    }
    assert_eq!(scanned, keys);
}
