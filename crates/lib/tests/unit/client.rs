//! The shared client against fake relays and holders on loopback: stale tables, behind holders, bounded retries,
//! idle expiry and merged listing.
#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use super::*;
use crate::replication::pb;

const DATASET: &str = "quicksilver";
const NS: &str = "infrastructure";

#[derive(Clone)]
enum Mode {
    Serve,
    /// Serves one entry and reports more, as when the next would pass the reply size limit.
    Short,
    NotOwner,
    Behind,
}

/// A holder answering every read the same way, with `entries` as its data.
struct Holder {
    mode: Mode,
    revision: u64,
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

#[tonic::async_trait]
impl pb::reads_server::Reads for Holder {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        self.check()?;
        Ok(Response::new(pb::GetReply {
            revision: self.revision,
            value: self.entries.get(&request.get_ref().key).cloned(),
        }))
    }
    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListReply>, Status> {
        self.check()?;
        let request = request.into_inner();
        let mut entries: Vec<pb::StateEntry> = self
            .entries
            .iter()
            .filter(|(key, _)| key.starts_with(&request.prefix) && **key > request.start_after)
            .map(|(key, value)| pb::StateEntry {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        let limit = match self.mode {
            Mode::Short => 1,
            _ => request.limit as usize,
        };
        let more = entries.len() > limit;
        entries.truncate(limit);
        Ok(Response::new(pb::ListReply {
            revision: self.revision,
            entries,
            more,
        }))
    }
}

impl Holder {
    fn check(&self) -> Result<(), Status> {
        match self.mode {
            Mode::Serve | Mode::Short => Ok(()),
            Mode::NotOwner => Err(Status::failed_precondition("not an owner")),
            Mode::Behind => Err(Status::aborted("behind")),
        }
    }
}

/// A relay serving whatever table is current, counting fetches.
#[derive(Clone, Default)]
struct Relay {
    table: Arc<Mutex<pb::RoutesReply>>,
    fetches: Arc<AtomicUsize>,
}

type Frames = Pin<Box<dyn Stream<Item = Result<pb::RelayFrame, Status>> + Send>>;

#[tonic::async_trait]
impl pb::relay_server::Relay for Relay {
    type SessionStream = Frames;
    async fn session(
        &self,
        _: Request<Streaming<pb::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        Err(Status::unimplemented("routes only"))
    }
    async fn routes(
        &self,
        _: Request<pb::RoutesRequest>,
    ) -> Result<Response<pb::RoutesReply>, Status> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(self.table.lock().unwrap().clone()))
    }
    async fn cells(
        &self,
        _: Request<pb::CellsRequest>,
    ) -> Result<Response<pb::CellsReply>, Status> {
        Err(Status::unimplemented("routes only"))
    }
}

async fn serve(router: tonic::transport::server::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(
        router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    address
}

async fn holder(mode: Mode, revision: u64, entries: &[(&str, &str)]) -> String {
    let entries = entries
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect();
    serve(
        tonic::transport::Server::builder().add_service(pb::reads_server::ReadsServer::new(
            Holder {
                mode,
                revision,
                entries,
            },
        )),
    )
    .await
}

/// A table at `revision` whose ranges (by start) are owned, ready, by the named holders at their addresses.
fn table(revision: u64, ranges: &[(u64, &[(&str, &str)])]) -> pb::RoutesReply {
    table_in("c1", revision, ranges)
}

/// [`table`] with members of `cell`.
fn table_in(cell: &str, revision: u64, ranges: &[(u64, &[(&str, &str)])]) -> pb::RoutesReply {
    table_of(DATASET, cell, revision, ranges)
}

/// [`table_in`] for `dataset`, whose service has the same name.
fn table_of(
    dataset: &str,
    cell: &str,
    revision: u64,
    ranges: &[(u64, &[(&str, &str)])],
) -> pb::RoutesReply {
    let mut entries = Vec::new();
    let mut members = BTreeMap::new();
    for (start, owners) in ranges {
        for (node, address) in *owners {
            members.insert(node.to_string(), address.to_string());
        }
        let range = pb::Range {
            owners: owners
                .iter()
                .map(|(node, _)| pb::range::Owner {
                    generation: 0,
                    node_id: node.to_string(),
                    state: pb::range::owner::State::Ready as i32,
                })
                .collect(),
        };
        entries.push(pb::StateEntry {
            key: format!("range/{dataset}/{start:016x}").into_bytes(),
            value: range.encode_to_vec(),
        });
    }
    for (node, address) in members {
        let member = pb::Member {
            node_id: node.clone(),
            service: dataset.into(),
            cell: cell.into(),
            address,
            datasets: vec![dataset.into()],
            ..Default::default()
        };
        entries.push(pb::StateEntry {
            key: node.into_bytes(),
            value: member.encode_to_vec(),
        });
    }
    pb::RoutesReply {
        current: true,
        revision,
        entries,
        cell: cell.into(),
    }
}

async fn client(relay: &Relay) -> Client {
    let address = serve(
        tonic::transport::Server::builder()
            .add_service(pb::relay_server::RelayServer::new(relay.clone())),
    )
    .await;
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        vec![address],
        String::new(),
    )
}

#[tokio::test]
async fn a_stale_table_is_refetched_after_its_owner_turns_the_read_away() {
    let gone = holder(Mode::NotOwner, 0, &[]).await;
    let owner = holder(Mode::Serve, 7, &[("k", "v")]).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(1, &[(0, &[("old", &gone)])]);
    let client = client(&relay).await;
    assert!(client.routes("quicksilver", None).await.is_ok());
    *relay.table.lock().unwrap() = table(2, &[(0, &[("new", &owner)])]);
    let found = client
        .get("quicksilver", DATASET, NS, b"k", 0)
        .await
        .unwrap();
    assert_eq!(
        found,
        Found {
            value: Some(b"v".to_vec()),
            revision: 7
        }
    );
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 2);
}

/// Many calls that fail at once ask the relay for a newer table once (#288).
#[tokio::test]
async fn callers_with_the_same_stale_table_share_one_fetch() {
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(1, &[]);
    let client = client(&relay).await;
    client.routes("compute", None).await.unwrap();
    let asked = (0..20).map(|_| client.routes("compute", Some(1)));
    for answer in futures_util::future::join_all(asked).await {
        assert_eq!(answer.unwrap().revision, 1);
    }
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 2);
    client.routes("compute", Some(1)).await.unwrap();
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 3, "a later one asks");
}

/// The newest table of a majority, although one relay takes connections and never answers. Below a majority of current
/// answers there is none.
#[tokio::test]
async fn a_silent_relay_does_not_hold_up_the_newest_table() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut relays = vec![silent.local_addr().unwrap().to_string()];
    for (revision, current) in [(1, true), (2, true), (3, false)] {
        let relay = Relay::default();
        *relay.table.lock().unwrap() = pb::RoutesReply {
            current,
            ..table(revision, &[])
        };
        relays.push(
            serve(
                tonic::transport::Server::builder()
                    .add_service(pb::relay_server::RelayServer::new(relay)),
            )
            .await,
        );
    }
    let peers = Arc::new(Peers::new(&Admin::new()));
    let found = newest_table(&peers, &relays[..3], "volume");
    let found = tokio::time::timeout(TIMEOUT / 2, found).await;
    assert_eq!(
        found
            .expect("waited for the silent relay")
            .unwrap()
            .revision,
        2
    );
    assert!(newest_table(&peers, &relays[2..], "volume").await.is_none());
    let twice = [relays[1].clone(), relays[1].clone(), relays[3].clone()];
    assert!(newest_table(&peers, &twice, "volume").await.is_none());
}

/// Cell relays apply the view separately; a caller that needs a newer table asks past one that lags.
#[tokio::test]
async fn a_stale_caller_skips_a_relay_that_lags() {
    let owner = holder(Mode::Serve, 7, &[("k", "v")]).await;
    let (lagging, current) = (Relay::default(), Relay::default());
    *lagging.table.lock().unwrap() = table(1, &[(0, &[("a", &owner)])]);
    *current.table.lock().unwrap() = table(2, &[(0, &[("a", &owner)])]);
    let mut relays = Vec::new();
    for relay in [&lagging, &current] {
        relays.push(
            serve(
                tonic::transport::Server::builder()
                    .add_service(pb::relay_server::RelayServer::new(relay.clone())),
            )
            .await,
        );
    }
    let admin = Admin::new();
    let client = Client::new(&admin, Arc::new(Peers::new(&admin)), relays, String::new());
    assert_eq!(
        client.routes("quicksilver", None).await.unwrap().revision,
        1
    );
    assert_eq!(
        client
            .routes("quicksilver", Some(1))
            .await
            .unwrap()
            .revision,
        2
    );
    // With no newer table anywhere, the newest one is used rather than failing.
    assert_eq!(
        client
            .routes("quicksilver", Some(2))
            .await
            .unwrap()
            .revision,
        2
    );
}

#[tokio::test]
async fn a_behind_holder_passes_the_read_to_the_next_owner() {
    let behind = holder(Mode::Behind, 0, &[]).await;
    let fresh = holder(Mode::Serve, 9, &[]).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(1, &[(0, &[("a", &behind), ("b", &fresh)])]);
    let client = client(&relay).await;
    let found = client
        .get("quicksilver", DATASET, NS, b"absent", 5)
        .await
        .unwrap();
    assert_eq!(
        found,
        Found {
            value: None,
            revision: 9
        }
    );
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 1);
}

/// `bedrock-cli` tries again on this code. The holder is left out for [`sources::RECHECK`] after its first answer.
#[tokio::test]
async fn a_range_whose_holders_are_all_behind_is_unavailable() {
    let behind = holder(Mode::Behind, 0, &[]).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(1, &[(0, &[("a", &behind)])]);
    let client = client(&relay).await;
    let error = client
        .list("quicksilver", DATASET, NS, b"", b"", 0, 5)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
}

#[tokio::test]
async fn retries_are_bounded_when_no_holder_serves() {
    let gone = holder(Mode::NotOwner, 0, &[]).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(1, &[(0, &[("old", &gone)])]);
    let client = client(&relay).await;
    let error = client
        .get("quicksilver", DATASET, NS, b"k", 0)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(relay.fetches.load(Ordering::Relaxed), REFRESHES + 1);
}

#[tokio::test]
async fn an_idle_table_is_dropped_and_a_used_one_kept() {
    let owner = holder(Mode::Serve, 1, &[("k", "v")]).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(1, &[(0, &[("a", &owner)])]);
    let client = client(&relay).await;
    let read = || client.get("quicksilver", DATASET, NS, b"k", 0);
    let idle = |by| async move {
        tokio::time::pause();
        tokio::time::advance(by).await;
        tokio::time::resume();
    };
    read().await.unwrap();
    // Used again before the deadline: kept, and its idle time starts over.
    idle(IDLE_TTL / 2).await;
    read().await.unwrap();
    idle(IDLE_TTL / 2 + Duration::from_secs(1)).await;
    read().await.unwrap();
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 1);
    idle(IDLE_TTL).await;
    read().await.unwrap();
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn a_list_merges_ranges_in_key_order_and_pages() {
    let low = holder(Mode::Serve, 4, &[("p/b", "2"), ("p/d", "4"), ("q/x", "-")]).await;
    let high = holder(Mode::Serve, 3, &[("p/a", "1"), ("p/c", "3")]).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() =
        table(1, &[(0, &[("low", &low)]), (1 << 63, &[("high", &high)])]);
    let client = client(&relay).await;
    let page = client
        .list("quicksilver", DATASET, NS, b"p/", b"", 3, 0)
        .await
        .unwrap();
    let keys: Vec<_> = page.entries.iter().map(|(k, _)| k.as_slice()).collect();
    assert_eq!(keys, [b"p/a".as_slice(), b"p/b", b"p/c"]);
    assert!(page.more);
    assert_eq!(page.revision, 3);
    let rest = client
        .list("quicksilver", DATASET, NS, b"p/", b"p/c", 3, 0)
        .await
        .unwrap();
    assert_eq!(rest.entries, vec![(b"p/d".to_vec(), b"4".to_vec())]);
    assert!(!rest.more);
}

/// A range that stopped early, for its byte limit, has keys after its last one; none of another range's may pass them.
#[tokio::test]
async fn a_list_page_ends_where_a_range_stopped_early() {
    let short = holder(Mode::Short, 4, &[("p/b", "2"), ("p/d", "4")]).await;
    let full = holder(Mode::Serve, 3, &[("p/a", "1"), ("p/c", "3")]).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(
        1,
        &[(0, &[("short", &short)]), (1 << 63, &[("full", &full)])],
    );
    let client = client(&relay).await;
    let page = client
        .list("quicksilver", DATASET, NS, b"p/", b"", 3, 0)
        .await
        .unwrap();
    let keys: Vec<_> = page.entries.iter().map(|(k, _)| k.as_slice()).collect();
    assert_eq!(keys, [b"p/a".as_slice(), b"p/b"]);
    assert!(page.more);
}

/// A sibling cell's routes come from that cell's relays and are cached apart from this cell's (#113 / S-05).
#[tokio::test]
async fn sibling_routes_come_from_that_cells_relays() {
    let owner = holder(Mode::Serve, 7, &[]).await;
    let (own, sibling, unnamed) = (Relay::default(), Relay::default(), Relay::default());
    *own.table.lock().unwrap() = table(1, &[(0, &[("a", &owner)])]);
    *sibling.table.lock().unwrap() = table_in("cell-2", 9, &[(0, &[("b", &owner)])]);
    let mut addresses = Vec::new();
    for relay in [&own, &sibling, &unnamed] {
        addresses.push(
            serve(
                tonic::transport::Server::builder()
                    .add_service(pb::relay_server::RelayServer::new(relay.clone())),
            )
            .await,
        );
    }
    let admin = Admin::new();
    let client = Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        vec![addresses[0].clone()],
        String::new(),
    )
    .with_siblings(BTreeMap::from([
        ("cell-2".to_owned(), vec![addresses[1].clone()]),
        // A relay reprovisioned for c1 that is still listed as cell-4's.
        ("cell-4".to_owned(), vec![addresses[0].clone()]),
        // A relay whose empty reply names no cell.
        ("cell-5".to_owned(), vec![addresses[2].clone()]),
    ]));
    assert_eq!(client.routes("volume", None).await.unwrap().revision, 1);
    assert_eq!(
        client
            .routes_in("cell-2", "volume", None)
            .await
            .unwrap()
            .revision,
        9
    );
    assert_eq!(
        client
            .routes_in("cell-2", "volume", None)
            .await
            .unwrap()
            .revision,
        9
    );
    assert_eq!(
        sibling.fetches.load(Ordering::Relaxed),
        1,
        "cached after the first fetch"
    );
    let Err(unknown) = client.routes_in("cell-3", "volume", None).await else {
        panic!("a cell without relays has no routes");
    };
    assert_eq!(unknown.code(), tonic::Code::FailedPrecondition);
    // Another cell's table, or an empty one naming no cell, is refused and never cached.
    let before = own.fetches.load(Ordering::Relaxed);
    for cell in ["cell-4", "cell-4", "cell-5", "cell-5"] {
        let Err(foreign) = client.routes_in(cell, "volume", None).await else {
            panic!("a table not attributed to {cell} is refused");
        };
        assert_eq!(foreign.code(), tonic::Code::FailedPrecondition);
    }
    assert_eq!(own.fetches.load(Ordering::Relaxed), before + 2);
    assert_eq!(unnamed.fetches.load(Ordering::Relaxed), 2);
}

/// A Gateway that answers every read itself, recording the service and cell each one was for.
#[derive(Clone, Default)]
struct Gateway {
    seen: Arc<Mutex<Vec<(String, String)>>>,
}

#[tonic::async_trait]
impl pb::reads_server::Reads for Gateway {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        self.seen.lock().unwrap().push(target_of(&request)?);
        Ok(Response::new(pb::GetReply {
            revision: 9,
            value: Some(b"remote".to_vec()),
        }))
    }
    async fn list(&self, _: Request<pb::ListRequest>) -> Result<Response<pb::ListReply>, Status> {
        Err(Status::unimplemented("get only"))
    }
}

fn gateways(addresses: &[&str]) -> Vec<u8> {
    pb::Gateways {
        members: addresses
            .iter()
            .enumerate()
            .map(|(i, address)| pb::Member {
                node_id: format!("gw{i}"),
                service: "gateway".into(),
                address: address.to_string(),
                ..Default::default()
            })
            .collect(),
    }
    .encode_to_vec()
}

/// #89 / B-57: a read of another cell holds no table of it; it goes to the target DC's Gateways, then the region's,
/// with the target in its metadata. A read in the caller's own cell goes to the holder directly.
#[tokio::test]
async fn a_read_of_another_cell_falls_back_through_the_tiers_gateways() {
    let gateway = Gateway::default();
    let region = serve(
        tonic::transport::Server::builder()
            .add_service(pb::reads_server::ReadsServer::new(gateway.clone())),
    )
    .await;
    let dead = holder(Mode::NotOwner, 0, &[]).await;
    let entries = BTreeMap::from([
        (b"k".to_vec(), b"local".to_vec()),
        (gateways_key("eu", "arn2"), gateways(&[&dead])),
        (gateways_key("eu", ""), gateways(&[&region])),
    ]);
    let owner = serve(tonic::transport::Server::builder().add_service(
        pb::reads_server::ReadsServer::new(Holder {
            mode: Mode::Serve,
            revision: 3,
            entries,
        }),
    ))
    .await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table(1, &[(0, &[("qs", &owner)])]);
    let location = |dc: &str, cell: &str| Location {
        region: "eu".into(),
        dc: dc.into(),
        cell: cell.into(),
    };
    let client = client(&relay).await.with_home(location("arn1", "c1"));
    let remote = client
        .get_in(&location("arn2", "c9"), "quicksilver", DATASET, NS, b"k", 0)
        .await
        .unwrap();
    assert_eq!(remote.value.as_deref(), Some(&b"remote"[..]));
    assert_eq!(
        *gateway.seen.lock().unwrap(),
        [("quicksilver".to_owned(), "c9".to_owned())]
    );
    let tables: Vec<String> = client.tables.lock().unwrap().keys().cloned().collect();
    assert_eq!(tables, ["quicksilver"], "no table of the target cell");
    let local = client
        .get_in(&location("arn1", "c1"), "quicksilver", DATASET, NS, b"k", 0)
        .await
        .unwrap();
    assert_eq!(local.value.as_deref(), Some(&b"local"[..]));
    assert_eq!(
        gateway.seen.lock().unwrap().len(),
        1,
        "no Gateway in the cell"
    );
}

/// A `cdn` owner serving binary values, as `Reads` does on a `bedrock-cdn` node.
async fn cdn_owner(mode: Mode, revision: u64, entries: &[(Vec<u8>, Vec<u8>)]) -> String {
    let holder = Holder {
        mode,
        revision,
        entries: entries.iter().cloned().collect(),
    };
    serve(
        tonic::transport::Server::builder().add_service(pb::reads_server::ReadsServer::new(holder)),
    )
    .await
}

/// #83 / B-35 acceptance through the shared client: a row decodes, a missing row is `None`, and a row behind
/// `min_revision` is never returned, whether owners turn the read away or one answers below it.
#[tokio::test]
async fn get_path_reads_rows_at_or_after_the_minimum_revision() {
    use crate::cdn::{Hash, PathRow, get_path, path_key};
    let row = PathRow {
        sha256: Hash::of(b"<html>"),
        content_type: "text/html".into(),
        size: 6,
    };
    let entries = [(
        path_key("d1", "/index.html").unwrap(),
        row.encode().unwrap(),
    )];
    let owner = cdn_owner(Mode::Serve, 9, &entries).await;
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table_of("cdn", "c1", 1, &[(0, &[("cdn-1", &owner)])]);
    let client = client(&relay).await;
    let got = get_path(&client, "deployments", "d1", "/index.html", 9).await;
    assert_eq!(got.unwrap(), Some(row.clone()));
    let got = get_path(&client, "deployments", "d1", "/missing", 9).await;
    assert_eq!(got.unwrap(), None);
    // An owner answering below the minimum is refused rather than trusted.
    assert!(
        get_path(&client, "deployments", "d1", "/index.html", 10)
            .await
            .is_err()
    );
    assert!(
        get_path(&client, "deployments", "d/1", "/index.html", 0)
            .await
            .is_err()
    );

    let behind = cdn_owner(Mode::Behind, 0, &entries).await;
    *relay.table.lock().unwrap() = table_of("cdn", "c1", 2, &[(0, &[("cdn-1", &behind)])]);
    let client = self::client(&relay).await;
    let got = get_path(&client, "deployments", "d1", "/index.html", 9).await;
    assert!(got.is_err(), "{got:?}");
}

/// A CDN node's `Retrieve`: the artifact in chunks, or not found.
struct Retriever(Option<axum::body::Bytes>);

type Chunks = Pin<Box<dyn Stream<Item = Result<crate::cdn::pb::Chunk, Status>> + Send>>;

#[tonic::async_trait]
impl crate::cdn::pb::retrieval_server::Retrieval for Retriever {
    type RetrieveStream = Chunks;

    async fn retrieve(
        &self,
        _: Request<crate::cdn::pb::RetrieveRequest>,
    ) -> Result<Response<Chunks>, Status> {
        let bytes = self
            .0
            .clone()
            .ok_or_else(|| Status::not_found("no artifact"))?;
        // Ranges ignored, as by a node from before #96 / B-49; in two messages, or 1 MiB ones, under gRPC's limit.
        let size = (bytes.len() / 2).clamp(1, 1 << 20);
        let chunks: Vec<_> = (0..bytes.len())
            .step_by(size)
            .map(|at| {
                let data = bytes.slice(at..bytes.len().min(at + size));
                Ok(crate::cdn::pb::Chunk {
                    data,
                    offset: at as u64,
                })
            })
            .collect();
        Ok(Response::new(Box::pin(tokio_stream::iter(chunks))))
    }
}

async fn retriever(bytes: Option<&[u8]>) -> String {
    let service = Retriever(bytes.map(axum::body::Bytes::copy_from_slice));
    serve(tonic::transport::Server::builder().add_service(
        crate::cdn::pb::retrieval_server::RetrievalServer::new(service),
    ))
    .await
}

/// #83 / B-35 acceptance through the shared client: with both holders down a non-holder CDN node serves the artifact,
/// damaged bytes are never returned, and a node's not-found (S3 proved it absent) is `None`.
#[tokio::test]
async fn get_artifact_falls_through_holders_to_any_cdn_node_and_verifies() {
    use crate::cdn::{Hash, get_artifact};
    let artifact = b"artifact bytes".as_slice();
    let sha256 = Hash::of(artifact);
    let down = "127.0.0.1:1";
    let damaged = retriever(Some(b"damaged bytes")).await;
    let good = retriever(Some(artifact)).await;
    let relay = Relay::default();
    let mut routes = table_of("cdn", "c1", 1, &[(0, &[("h1", down), ("h2", &damaged)])]);
    let other = pb::Member {
        node_id: "n3".into(),
        service: "cdn".into(),
        cell: "c1".into(),
        address: good.clone(),
        datasets: vec!["cdn".into()],
        ..Default::default()
    };
    routes.entries.push(pb::StateEntry {
        key: b"n3".to_vec(),
        value: other.encode_to_vec(),
    });
    *relay.table.lock().unwrap() = routes;
    let client = client(&relay).await;
    let got = get_artifact(&client, &sha256).await.unwrap();
    assert_eq!(got.as_deref(), Some(artifact));
    // Nodes that ignore ranges answer from the first byte, which is never taken for the range (#96 / B-49).
    let range = crate::cdn::get_artifact_range(&client, &sha256, 2..5).await;
    assert_eq!(range.unwrap_err().code(), tonic::Code::DataLoss);
    let range = crate::cdn::get_artifact_range(&client, &sha256, 0..crate::cdn::BUDGET + 1).await;
    assert_eq!(range.unwrap_err().code(), tonic::Code::InvalidArgument);
    // Nor is a whole artifact over the budget, sent for a range from the start: that node failed, not the read, so the
    // other nodes are asked rather than the read refused as too large.
    let large = vec![1u8; crate::cdn::BUDGET as usize + 1];
    let large_node = retriever(Some(&large)).await;
    *relay.table.lock().unwrap() = table_of("cdn", "c1", 3, &[(0, &[("h1", &large_node)])]);
    let client = self::client(&relay).await;
    let range = crate::cdn::get_artifact_range(&client, &sha256, 0..3).await;
    assert_eq!(range.unwrap_err().code(), tonic::Code::DataLoss);

    let absent = retriever(None).await;
    *relay.table.lock().unwrap() = table_of("cdn", "c1", 2, &[(0, &[("h1", &absent)])]);
    let client = self::client(&relay).await;
    assert_eq!(get_artifact(&client, &sha256).await.unwrap(), None);
}

/// When every CDN node in the cached table fails, `get_artifact` fetches a newer table, a bounded number of times.
#[tokio::test]
async fn get_artifact_refetches_a_stale_table_a_bounded_number_of_times() {
    use crate::cdn::{Hash, get_artifact};
    let artifact = b"artifact bytes".as_slice();
    let sha256 = Hash::of(artifact);
    let relay = Relay::default();
    *relay.table.lock().unwrap() = table_of("cdn", "c1", 1, &[(0, &[("gone", "127.0.0.1:1")])]);
    let client = client(&relay).await;
    assert!(get_artifact(&client, &sha256).await.is_err());
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 1 + REFRESHES);

    let good = retriever(Some(artifact)).await;
    *relay.table.lock().unwrap() = table_of("cdn", "c1", 2, &[(0, &[("new", &good)])]);
    let got = get_artifact(&client, &sha256).await.unwrap();
    assert_eq!(got.as_deref(), Some(artifact));
    assert_eq!(relay.fetches.load(Ordering::Relaxed), 2 + REFRESHES);
}

/// A D1 query may run for its whole limit and still commit before a caller gives up (#119 / S-11).
#[test]
fn only_d1_events_outlast_the_control_deadline() {
    assert!(event_timeout(Kind::D1 as i32) > crate::d1::TIMEOUT + TIMEOUT);
    // A host stops an object's event at its wall-time limit, which must reach the caller first.
    assert!(
        event_timeout(Kind::Do as i32) > Duration::from_millis(crate::deploy::MAX_WALL_MS.into())
    );
}
