use super::*;

/// Configured sibling relays must name exactly the other cells of this node's DC.
#[test]
fn sibling_relays_must_match_the_dc() {
    use crate::actors::Dc;
    let topology = Topology {
        dcs: vec![Dc {
            name: "dc-1".into(),
            cells: vec!["cell-1".into(), "cell-2".into(), "cell-3".into()],
        }],
        ..Default::default()
    };
    let check = |dc: &str, cells: &[&str]| {
        let configured = cells.iter().map(|c| c.to_string()).collect();
        sibling_mismatch(&topology, dc, "cell-1", &configured)
    };
    assert_eq!(check("dc-1", &["cell-2", "cell-3"]), None);
    assert!(check("dc-1", &["cell-2"]).unwrap().contains("cell-3"));
    assert!(
        check("dc-1", &["cell-2", "cell-3", "cell-9"])
            .unwrap()
            .contains("cell-9")
    );
    assert!(check("dc-2", &[]).is_some());
}

#[cfg(not(madsim))]
mod lookup {
    use super::*;
    use crate::actors::{Dc, FORMAT_VERSION};
    use crate::admin::Admin;
    use crate::replication::pb;
    use crate::transport::Peers;
    use prost::Message;
    use std::pin::Pin;
    use tokio::sync::Notify;
    use tokio_stream::Stream;
    use tonic::{Code, Request, Response, Streaming};

    struct State {
        topology: Result<Option<Vec<u8>>, Status>,
        routes: Result<u64, Status>,
        fetches: BTreeMap<String, usize>,
        reads: usize,
        route_gate: Option<Arc<RouteGate>>,
    }

    #[derive(Default)]
    struct RouteGate {
        started: Notify,
        release: Notify,
    }

    #[derive(Clone)]
    struct Relay {
        state: Arc<Mutex<State>>,
        address: String,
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

        async fn cells(
            &self,
            _: Request<pb::CellsRequest>,
        ) -> Result<Response<pb::CellsReply>, Status> {
            Err(Status::unimplemented("routes only"))
        }

        async fn routes(
            &self,
            request: Request<pb::RoutesRequest>,
        ) -> Result<Response<pb::RoutesReply>, Status> {
            let service = request.into_inner().service;
            let (cell, revision, gate) = {
                let mut state = self.state.lock().unwrap();
                *state.fetches.entry(service.clone()).or_default() += 1;
                if matches!(service.as_str(), "volume" | "analytics") {
                    ("c2", state.routes.clone()?, state.route_gate.take())
                } else {
                    assert_eq!(service, "quicksilver");
                    ("c1", 1, None)
                }
            };
            if let Some(gate) = gate {
                gate.started.notify_one();
                gate.release.notified().await;
            }
            let member = pb::Member {
                node_id: "holder".into(),
                service: service.clone(),
                cell: cell.into(),
                address: self.address.clone(),
                datasets: vec![service.clone()],
                ..Default::default()
            };
            let range = pb::Range {
                owners: vec![pb::range::Owner {
                    node_id: "holder".into(),
                    state: pb::range::owner::State::Ready as i32,
                    ..Default::default()
                }],
            };
            Ok(Response::new(pb::RoutesReply {
                current: true,
                cell: cell.into(),
                revision,
                entries: vec![
                    pb::StateEntry {
                        key: b"holder".to_vec(),
                        value: member.encode_to_vec(),
                    },
                    pb::StateEntry {
                        key: format!("range/{service}/0000000000000000").into_bytes(),
                        value: range.encode_to_vec(),
                    },
                ],
            }))
        }
    }

    #[tonic::async_trait]
    impl pb::reads_server::Reads for Relay {
        async fn get(
            &self,
            request: Request<pb::GetRequest>,
        ) -> Result<Response<pb::GetReply>, Status> {
            assert_eq!(request.get_ref().key, crate::actors::topology_key("eu"));
            let mut state = self.state.lock().unwrap();
            state.reads += 1;
            Ok(Response::new(pb::GetReply {
                revision: 100,
                value: state.topology.clone()?,
            }))
        }

        async fn list(
            &self,
            _: Request<pb::ListRequest>,
        ) -> Result<Response<pb::ListReply>, Status> {
            Err(Status::unimplemented("topology get only"))
        }
    }

    fn topology(version: u64) -> Topology {
        Topology {
            format_version: FORMAT_VERSION,
            region: "eu".into(),
            version,
            dcs: vec![Dc {
                name: "dc".into(),
                cells: vec!["c1".into(), "c2".into(), "c3".into()],
            }],
            ..Default::default()
        }
    }

    fn location() -> Location {
        Location {
            region: "eu".into(),
            dc: "dc".into(),
            cell: "c1".into(),
            failure_domain: String::new(),
        }
    }

    impl Relay {
        async fn start() -> (Self, Arc<Client>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let relay = Self {
                address: address.clone(),
                state: Arc::new(Mutex::new(State {
                    topology: Ok(Some(topology(1).encode_to_vec())),
                    routes: Ok(1),
                    fetches: BTreeMap::new(),
                    reads: 0,
                    route_gate: None,
                })),
            };
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(pb::relay_server::RelayServer::new(relay.clone()))
                    .add_service(pb::reads_server::ReadsServer::new(relay.clone()))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
            );
            let admin = Admin::new();
            let client = Client::new(
                &admin,
                Arc::new(Peers::new(&admin)),
                vec![address.clone()],
                String::new(),
            )
            .with_siblings(BTreeMap::from([
                ("c2".into(), vec![address.clone()]),
                ("c3".into(), vec![address]),
            ]));
            (relay, Arc::new(client))
        }

        fn fetches(&self) -> usize {
            self.state
                .lock()
                .unwrap()
                .fetches
                .get("volume")
                .copied()
                .unwrap_or(0)
        }
    }

    fn cells(client: Arc<Client>) -> Cells {
        Cells::new(
            client,
            &location(),
            BTreeSet::from(["c2".into(), "c3".into()]),
        )
    }

    #[tokio::test]
    async fn route_refresh_consumes_successful_markers_but_preserves_failed_fetches() {
        let (relay, client) = Relay::start().await;
        let cells = cells(client);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 1);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 1);
        assert_eq!(relay.fetches(), 1);
        assert_eq!(relay.state.lock().unwrap().reads, 1);

        cells.stale("c2", 1);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 1);
        assert_eq!(relay.fetches(), 2);
        // A recovered logical operation can continue using an unchanged table without fetching on every wake.
        assert_eq!(cells.routes("c2").await.unwrap().revision, 1);
        assert_eq!(relay.fetches(), 2);
        cells.stale("c2", 1);
        relay.state.lock().unwrap().routes = Err(Status::unavailable("relay recovering"));
        assert_eq!(
            cells.routes("c2").await.err().unwrap().code(),
            Code::Unavailable
        );
        assert_eq!(relay.fetches(), 3);
        relay.state.lock().unwrap().routes = Ok(2);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 2);
        assert_eq!(relay.fetches(), 4);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 2);
        assert_eq!(relay.fetches(), 4);

        // A delayed failure from revision 1 must neither evict revision 2 nor force another fetch.
        cells.stale("c2", 1);
        relay.state.lock().unwrap().routes = Ok(1);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 2);
        assert_eq!(relay.fetches(), 4);

        cells.refresh_routes();
        // Even an explicitly requested refresh must not replace the cached view with a lagging reply.
        assert_eq!(cells.routes("c2").await.unwrap().revision, 2);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 2);
        assert_eq!(relay.fetches(), 5);
        // Another failed operation using revision 2 requests another refresh.
        cells.stale("c2", 2);
        relay.state.lock().unwrap().routes = Ok(3);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 3);
        assert_eq!(relay.fetches(), 6);
    }

    #[tokio::test]
    async fn a_claim_failure_during_an_unchanged_refresh_requires_another_fetch() {
        let (relay, client) = Relay::start().await;
        let cells = Arc::new(cells(client));
        assert_eq!(cells.routes("c2").await.unwrap().revision, 1);
        cells.stale("c2", 1);
        let gate = Arc::new(RouteGate::default());
        relay.state.lock().unwrap().route_gate = Some(gate.clone());
        let refreshing = {
            let cells = cells.clone();
            tokio::spawn(async move { cells.routes("c2").await })
        };
        tokio::time::timeout(Duration::from_secs(2), gate.started.notified())
            .await
            .expect("the refresh reached the relay");
        // Another claim using the same view fails while the first refresh is in flight.
        cells.stale("c2", 1);
        gate.release.notify_one();
        assert_eq!(refreshing.await.unwrap().unwrap().revision, 1);
        relay.state.lock().unwrap().routes = Ok(2);
        assert_eq!(cells.routes("c2").await.unwrap().revision, 2);
        assert_eq!(relay.fetches(), 3);
    }

    #[tokio::test]
    async fn topology_invalidation_rereads_but_an_old_failure_preserves_a_newer_view() {
        let (relay, client) = Relay::start().await;
        let cells = cells(client);
        assert_eq!(cells.topology("eu", 0).await.unwrap().version, 1);
        let actor = crate::volume::Actor {
            id: "eu_s7ocd7xj2wtai3s6qd4asuivty".into(),
            ..Default::default()
        };
        let (id, placed) = cells.placed(&actor, 0).await.unwrap();
        assert_eq!(id.to_string(), actor.id);
        assert_eq!(placed.version, 1);
        assert_eq!(
            BTreeSet::from(cells.slots(&actor).await.unwrap()),
            BTreeSet::from(["c1".into(), "c2".into(), "c3".into()])
        );
        relay.state.lock().unwrap().topology = Ok(Some(topology(2).encode_to_vec()));
        assert_eq!(cells.topology("eu", 0).await.unwrap().version, 1);
        assert_eq!(relay.state.lock().unwrap().reads, 1);
        cells.stale_topology("eu", 1);
        assert_eq!(cells.topology("eu", 0).await.unwrap().version, 2);
        assert_eq!(relay.state.lock().unwrap().reads, 2);
        cells.stale_topology("eu", 1);
        relay.state.lock().unwrap().topology = Ok(Some(topology(1).encode_to_vec()));
        assert_eq!(cells.topology("eu", 0).await.unwrap().version, 2);
        assert_eq!(relay.state.lock().unwrap().reads, 2);
        // A storage revision of 100 cannot satisfy a requested topology version of 3.
        assert_eq!(
            cells.topology("eu", 3).await.unwrap_err().code(),
            Code::Unavailable
        );
        assert_eq!(cells.topology("eu", 0).await.unwrap().version, 2);
        relay.state.lock().unwrap().topology = Ok(Some(topology(3).encode_to_vec()));
        assert_eq!(cells.topology("eu", 3).await.unwrap().version, 3);
    }

    #[tokio::test]
    async fn sibling_lookup_rejects_missing_or_mismatched_configuration() {
        let (relay, client) = Relay::start().await;
        for configured in [BTreeSet::new(), BTreeSet::from(["elsewhere".into()])] {
            let cells = Cells::new(client.clone(), &location(), configured);
            assert_eq!(
                cells.routes("c2").await.err().unwrap().code(),
                Code::FailedPrecondition
            );
        }
        // Matching topology names cannot hide the shared client's missing relay addresses.
        let admin = Admin::new();
        let unconfigured = Arc::new(Client::new(
            &admin,
            Arc::new(Peers::new(&admin)),
            vec![relay.address.clone()],
            String::new(),
        ));
        assert_eq!(
            cells(unconfigured).routes("c2").await.err().unwrap().code(),
            Code::FailedPrecondition
        );
        assert_eq!(relay.fetches(), 0);
    }

    #[tokio::test]
    async fn topology_read_preserves_corruption_and_absence_errors() {
        let (relay, client) = Relay::start().await;
        relay.state.lock().unwrap().topology = Err(Status::data_loss("topology checksum mismatch"));
        let error = cells(client.clone()).topology("eu", 0).await.unwrap_err();
        assert_eq!(error.code(), Code::DataLoss);
        assert_eq!(error.message(), "topology checksum mismatch");
        relay.state.lock().unwrap().topology = Ok(None);
        assert_eq!(
            cells(client).topology("eu", 0).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn a_malformed_actor_id_is_refused_while_the_topology_is_unavailable() {
        let (relay, client) = Relay::start().await;
        relay.state.lock().unwrap().topology = Err(Status::unavailable("no topology"));
        let actor = crate::volume::Actor {
            id: "eu_not-an-id".into(),
            ..Default::default()
        };
        let error = cells(client).placed(&actor, 0).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    }

    #[tokio::test]
    async fn for_service_queries_the_configured_service_routes() {
        let (relay, client) = Relay::start().await;
        let analytics = Cells::for_service(
            client,
            &location(),
            BTreeSet::from(["c2".into(), "c3".into()]),
            crate::datasets::capabilities::ANALYTICS,
        );
        let table = analytics.routes("c2").await.unwrap();
        assert_eq!(table.revision, 1);
        let fetches = relay.state.lock().unwrap().fetches.clone();
        assert_eq!(fetches.get("analytics").copied(), Some(1));
        assert_eq!(fetches.get("volume").copied(), None);
    }
}
