use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use protobuf::Message as RaftMessage;
use raft::RawNode;
use raft::eraftpb::{Message, MessageType};
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

use bedrock_lib::membership::{DATASET, SERVICES, token, validate_voter_ids};
use bedrock_lib::replication::log::Watched;
use bedrock_lib::replication::materialized::{RaftPosition, View};
use bedrock_lib::replication::raft::{self as raft_core, Store};
use bedrock_lib::replication::{Event, pb};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::transport::{Caller, Class, Peers, host_of};

use super::Config;
use super::actor::{Actor, Input};
use super::disk::{ControlSaved, Disk, MAX_PACKET, Saved, validate_operator};

const RPC_TIMEOUT: Duration = Duration::from_secs(3);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

impl bedrock_lib::relays::LocalControlSource for Control {
    fn validate_namespace(&self, cell: &str, namespace: &str) -> Result<(), Status> {
        if cell.is_empty()
            || cell != self.config.cell
            || !SERVICES
                .iter()
                .any(|service| namespace == bedrock_lib::membership::namespace(service, cell))
        {
            return Err(Status::invalid_argument(
                "membership namespace is outside this cell",
            ));
        }
        Ok(())
    }

    fn identity(&self) -> pb::ControlAck {
        Control::identity(self)
    }

    fn validate_peer(&self, peer: &pb::ControlAck) -> Result<(), Status> {
        Control::validate_peer(self, peer)
    }

    fn changed(&self) -> Arc<Watched<u64>> {
        Control::changed(self)
    }

    fn head(&self, namespace: &str) -> Result<u64, Status> {
        Control::head(self, namespace)
    }

    fn read(&self, namespace: &str, from: u64, limit: usize) -> Result<Vec<Event>, Status> {
        Control::read(self, namespace, from, limit)
    }

    fn view(&self, namespace: &str) -> Result<View, Status> {
        Control::view(self, namespace)
    }
}

pub(super) struct Leadership {
    pub(super) leader: u64,
    pub(super) term: u64,
    pub(super) ready: bool,
    pub(super) failed: Option<String>,
}

pub struct Control {
    pub(super) config: Config,
    pub(super) id: u64,
    pub(super) store: Store<Disk>,
    pub(super) peers: Arc<Peers>,
    pub(super) input: mpsc::Sender<Input>,
    pub(super) leadership: RwLock<Leadership>,
    pub(super) changed: Arc<Watched<u64>>,
}

impl Control {
    pub fn start(
        engine: Arc<dyn StorageEngine>,
        peers: Arc<Peers>,
        mut config: Config,
    ) -> Result<(Arc<Self>, tokio::task::JoinHandle<()>), String> {
        config.voters.sort();
        validate_voter_ids(&config.voters, &config.voter_ids)?;
        if !token(&config.region)
            || !token(&config.dc)
            || !token(&config.cell)
            || config.voters.len() < 3
            || config.voters.windows(2).any(|p| p[0] == p[1])
            || config.voters.iter().any(|v| v.is_empty())
        {
            return Err(
                "cell control requires a cell and at least three distinct configured voters".into(),
            );
        }
        let id = config
            .voters
            .iter()
            .position(|v| v == &config.me)
            .ok_or("local relay is not a configured control voter")? as u64
            + 1;
        let saved = Saved::open(&*engine, &config)?;
        let applied = saved.state().applied;
        let term = saved.hard.term;
        let store = Store(Arc::new(RwLock::new(saved)));
        // A singleton election range removes raft-rs's unseeded random timeout choice.
        let election = 10 + id as usize * 3;
        let raft_config = raft::Config {
            id,
            election_tick: 10,
            heartbeat_tick: 2,
            min_election_tick: election,
            max_election_tick: election + 1,
            applied,
            check_quorum: true,
            pre_vote: true,
            max_size_per_msg: 128 * 1024,
            max_uncommitted_size: 1024 * 1024,
            max_inflight_msgs: 16,
            max_committed_size_per_ready: 256 * 1024,
            ..raft::Config::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let raw = RawNode::new(&raft_config, store.clone(), &logger).map_err(|e| e.to_string())?;
        let (input, receiver) = mpsc::channel(256);
        let control = Arc::new(Self {
            config,
            id,
            store,
            peers,
            input,
            leadership: RwLock::new(Leadership {
                leader: 0,
                term,
                ready: false,
                failed: None,
            }),
            changed: Arc::new(Watched::new(0)),
        });
        let actor = Actor {
            control: control.clone(),
            engine,
            raw,
            pending: BTreeMap::new(),
            serial: 0,
            proposal_time: 0,
            outbound: raft_core::Outbound::default(),
        };
        let task = tokio::spawn(actor.run(receiver));
        Ok((control, task))
    }

    pub fn changed(&self) -> Arc<Watched<u64>> {
        self.changed.clone()
    }
    pub fn identity(&self) -> pb::ControlAck {
        pb::ControlAck {
            cell: self.config.cell.clone(),
            region: self.config.region.clone(),
            dc: self.config.dc.clone(),
            voters: self.config.voters.clone(),
            voter_ids: self.config.voter_ids.clone(),
        }
    }
    pub fn validate_peer(&self, peer: &pb::ControlAck) -> Result<(), Status> {
        if peer != &self.identity() {
            return Err(Status::permission_denied(
                "cell peer location/voter configuration mismatch",
            ));
        }
        Ok(())
    }
    pub(super) async fn send(&self, to: u64, message: Message) -> Result<(), Status> {
        let address = &self.config.voters[to as usize - 1];
        let channel = self
            .peers
            .channel(address, Class::Control)
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let mut client = pb::cell_control_client::CellControlClient::new(channel)
            .max_decoding_message_size(MAX_PACKET)
            .max_encoding_message_size(MAX_PACKET);
        let payload = message
            .write_to_bytes()
            .map_err(|error| Status::internal(error.to_string()))?;
        let ack = self
            .peers
            .call(
                address,
                Class::Control,
                RPC_TIMEOUT,
                client.step(pb::ControlPacket {
                    cell: self.config.cell.clone(),
                    region: self.config.region.clone(),
                    dc: self.config.dc.clone(),
                    voters: self.config.voters.clone(),
                    voter_ids: self.config.voter_ids.clone(),
                    payload,
                }),
            )
            .await?
            .into_inner();
        self.validate_peer(&ack)
    }
    pub fn is_leader(&self) -> bool {
        let l = self.leadership.read().unwrap();
        l.failed.is_none() && l.ready && l.leader == self.id
    }
    pub fn term(&self) -> u64 {
        self.leadership.read().unwrap().term
    }
    fn healthy(&self) -> Result<(), Status> {
        if let Some(error) = &self.leadership.read().unwrap().failed {
            return Err(Status::unavailable(error.clone()));
        }
        Ok(())
    }
    pub fn head(&self, namespace: &str) -> Result<u64, Status> {
        self.healthy()?;
        self.store
            .0
            .read()
            .unwrap()
            .state()
            .namespaces
            .get(namespace)
            .map(|n| n.head)
            .ok_or_else(|| Status::invalid_argument("unknown cell control namespace"))
    }
    pub fn view(&self, namespace: &str) -> Result<View, Status> {
        self.healthy()?;
        let saved = self.store.0.read().unwrap();
        let state = saved.state();
        let ns = state
            .namespaces
            .get(namespace)
            .ok_or_else(|| Status::invalid_argument("unknown cell control namespace"))?;
        Ok(View {
            dataset: DATASET.into(),
            namespace: namespace.into(),
            sequence: ns.head,
            committed_at: ns.at,
            retries: BTreeMap::new(),
            values: ns
                .values
                .iter()
                .map(|p| (p.key.clone(), p.value.clone()))
                .collect(),
            pruned_through: ns.pruned,
            raft: (state.applied > 0).then_some(RaftPosition {
                index: state.applied,
                term: state.term,
            }),
        })
    }
    pub fn read(&self, namespace: &str, from: u64, limit: usize) -> Result<Vec<Event>, Status> {
        self.healthy()?;
        let saved = self.store.0.read().unwrap();
        let ns = saved
            .state()
            .namespaces
            .get(namespace)
            .ok_or_else(|| Status::invalid_argument("unknown cell control namespace"))?;
        if from <= ns.pruned {
            return Err(Status::out_of_range(
                "cell control cursor predates retained history",
            ));
        }
        Ok(ns
            .events
            .iter()
            .filter(|e| e.sequence >= from)
            .take(limit)
            .cloned()
            .map(Event::from)
            .collect())
    }
    pub async fn write(&self, request: pb::ControlWrite) -> Result<u64, Status> {
        self.healthy()?;
        if !self.is_leader() {
            if request.expected_term != 0 {
                return Err(Status::failed_precondition(
                    "cell planner is not the current leader",
                ));
            }
            validate_operator(&self.config, &request)?;
            let leader = self.leadership.read().unwrap().leader;
            let address = self
                .config
                .voters
                .get(leader.wrapping_sub(1) as usize)
                .ok_or_else(|| Status::unavailable("cell has no known leader"))?;
            if leader == self.id {
                return Err(Status::unavailable("cell leadership is changing"));
            }
            let channel = self
                .peers
                .channel(address, Class::Control)
                .map_err(|e| Status::unavailable(e.to_string()))?;
            let mut client = pb::cell_control_client::CellControlClient::new(channel)
                .max_decoding_message_size(MAX_PACKET)
                .max_encoding_message_size(MAX_PACKET);
            let mut rpc = Request::new(request);
            let token = self
                .config
                .operator_token
                .as_deref()
                .ok_or_else(|| Status::permission_denied("operator writes disabled"))?;
            rpc.metadata_mut().insert(
                "authorization",
                format!("Bearer {token}")
                    .parse()
                    .map_err(|_| Status::internal("invalid configured operator token"))?,
            );
            rpc.metadata_mut().insert(
                "bedrock-cell-forwarded",
                "1".parse().expect("static metadata"),
            );
            return self
                .peers
                .call(address, Class::Control, WRITE_TIMEOUT, client.write(rpc))
                .await
                .map(|r| r.into_inner().revision);
        }
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout(WRITE_TIMEOUT, async {
            self.input
                .send(Input::Command((request, tx)))
                .await
                .map_err(|_| Status::unavailable("cell control stopped"))?;
            rx.await
                .map_err(|_| Status::unavailable("cell control stopped"))?
        })
        .await
        .map_err(|_| Status::deadline_exceeded("cell control write did not commit"))?
    }
}

pub(super) fn validate_step(
    control: &Control,
    request: &Request<pb::ControlPacket>,
) -> Result<Message, Status> {
    control.healthy()?;
    #[cfg(not(madsim))]
    let caller = Some(
        Caller::of(request)
            .ok_or_else(|| Status::unauthenticated("cell Raft traffic requires mutual TLS"))?,
    );
    #[cfg(madsim)]
    let caller = Caller::of(request);
    if let Some(caller) = caller {
        caller.require(&["relay"], Some(&control.config.cell))?;
    }
    let packet = request.get_ref();
    if packet.cell != control.config.cell
        || packet.region != control.config.region
        || packet.dc != control.config.dc
        || packet.voters != control.config.voters
        || packet.voter_ids != control.config.voter_ids
    {
        return Err(Status::permission_denied(
            "cell peer location/voter configuration mismatch",
        ));
    }
    if packet.payload.len() > MAX_PACKET {
        return Err(Status::invalid_argument("invalid cell Raft packet"));
    }
    let message = Message::parse_from_bytes(&packet.payload)
        .map_err(|_| Status::invalid_argument("malformed Raft packet"))?;
    if message.to != control.id
        || message.from == control.id
        || message.from == 0
        || message.from > control.config.voters.len() as u64
        || raft::raw_node::is_local_msg(message.get_msg_type())
        || message.get_msg_type() == MessageType::MsgPropose
    {
        return Err(Status::permission_denied(
            "Raft packet is not between configured voters",
        ));
    }
    if let Some(caller) = caller {
        let address = &control.config.voters[message.from as usize - 1];
        if !caller.has_host(host_of(address))
            || control.config.voter_ids.get(address) != Some(&caller.node_id)
        {
            return Err(Status::permission_denied(
                "Raft sender differs from verified relay",
            ));
        }
    }
    Ok(message)
}

pub struct Server(pub Option<Arc<Control>>);

#[tonic::async_trait]
impl pb::cell_control_server::CellControl for Server {
    async fn step(
        &self,
        request: Request<pb::ControlPacket>,
    ) -> Result<Response<pb::ControlAck>, Status> {
        let control = self
            .0
            .as_ref()
            .ok_or_else(|| Status::unavailable("cell control disabled"))?;
        let message = validate_step(control, &request)?;
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout(RPC_TIMEOUT, async {
            control
                .input
                .send(Input::Step(message, tx))
                .await
                .map_err(|_| Status::unavailable("cell control stopped"))?;
            rx.await
                .map_err(|_| Status::unavailable("cell control stopped"))?
                .map_err(Status::invalid_argument)
        })
        .await
        .map_err(|_| Status::deadline_exceeded("cell Raft step timed out"))??;
        Ok(Response::new(control.identity()))
    }

    async fn write(
        &self,
        request: Request<pb::ControlWrite>,
    ) -> Result<Response<pb::ControlWritten>, Status> {
        #[cfg(not(madsim))]
        if Caller::of(&request).is_none() {
            return Err(Status::unauthenticated(
                "cell operator traffic requires mutual TLS",
            ));
        }
        let control = self
            .0
            .as_ref()
            .ok_or_else(|| Status::unavailable("cell control disabled"))?;
        let token = control
            .config
            .operator_token
            .as_deref()
            .ok_or_else(|| Status::permission_denied("operator writes disabled"))?;
        let authorized = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .is_some_and(|(scheme, supplied)| {
                scheme.eq_ignore_ascii_case("Bearer")
                    && !token.is_empty()
                    && bool::from(supplied.as_bytes().ct_eq(token.as_bytes()))
            });
        if !authorized {
            return Err(Status::unauthenticated("invalid cell operator credential"));
        }
        validate_operator(&control.config, request.get_ref())?;
        if request.metadata().contains_key("bedrock-cell-forwarded") && !control.is_leader() {
            return Err(Status::unavailable(
                "forwarded cell write reached a relay without current leadership",
            ));
        }
        let revision = control.write(request.into_inner()).await?;
        Ok(Response::new(pb::ControlWritten { revision }))
    }
}
