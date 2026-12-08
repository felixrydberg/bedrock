use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use prost::Message as ProstMessage;
use raft::{RawNode, StateRole};
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

use bedrock_lib::replication::pb;
use bedrock_lib::replication::raft::{self as raft_core, Store};
use bedrock_lib::storage::StorageEngine;

use super::disk::{
    Command, ControlSaved, Disk, MAX_RETRIES, request_digest, retry_result, validate_drain_target,
    validate_request,
};
use super::server::Control;

const MAX_PENDING: usize = 128;

pub(super) type Waiter = oneshot::Sender<Result<u64, Status>>;
pub(super) type Input = raft_core::Input<(pb::ControlWrite, Waiter)>;

pub(super) struct Actor {
    pub(super) control: Arc<Control>,
    pub(super) engine: Arc<dyn StorageEngine>,
    pub(super) raw: RawNode<Store<Disk>>,
    pub(super) pending: BTreeMap<String, (Vec<u8>, Vec<Waiter>)>,
    pub(super) serial: u64,
    pub(super) proposal_time: u64,
    pub(super) outbound: raft_core::Outbound,
}

impl Actor {
    pub(super) async fn run(mut self, receiver: mpsc::Receiver<Input>) {
        let control = self.control.clone();
        self.outbound = raft_core::Outbound::start(
            (1..=control.config.voters.len() as u64).filter(|to| *to != control.id),
            control.input.clone(),
            {
                let control = control.clone();
                move |to, message| {
                    let control = control.clone();
                    async move { control.send(to, message).await.is_ok() }
                }
            },
        );
        let result = raft_core::run(&mut self, receiver, Duration::from_millis(100)).await;
        let error = result
            .err()
            .unwrap_or_else(|| "cell control stopped".into());
        tracing::error!(%error, "cell control authority stopped");
        {
            let mut l = self.control.leadership.write().unwrap();
            l.failed = Some(error.clone());
            l.leader = 0;
        }
        self.control.changed.update(|v| *v += 1);
        for (_, (_, waiting)) in self.pending {
            for reply in waiting {
                let _ = reply.send(Err(Status::unavailable(error.clone())));
            }
        }
    }

    pub(super) fn propose(&mut self, mut request: pb::ControlWrite, reply: Waiter) {
        let result = (|| {
            if self.raw.raft.state != StateRole::Leader {
                return Err(Status::failed_precondition(
                    "cell planner is not the current leader",
                ));
            }
            if request.expected_term != 0 && request.expected_term != self.raw.raft.term {
                return Err(Status::aborted("cell planner leadership term changed"));
            }
            if request.expected_term != 0 && request.expected.is_none() {
                return Err(Status::invalid_argument(
                    "cell planner requires an expected namespace revision",
                ));
            }
            let saved = self.control.store.0.read().unwrap();
            let state = saved.state();
            if state.term != self.raw.raft.term {
                return Err(Status::unavailable(
                    "cell leader is recovering its committed prefix",
                ));
            }
            let now = (self.control.config.clock)()
                .max(state.time)
                .max(self.proposal_time);
            if request.idempotency_key.is_empty() {
                if request.expected_term == 0 {
                    return Err(Status::invalid_argument(
                        "operator write requires an idempotency key",
                    ));
                }
                self.serial = self
                    .serial
                    .checked_add(1)
                    .ok_or_else(|| Status::internal("cell request counter exhausted"))?;
                request.idempotency_key = format!(
                    "{now}:{}-{}-{}",
                    self.control.id, self.raw.raft.term, self.serial
                );
            }
            validate_request(&self.control.config, state, &request, now)?;
            let digest = request_digest(&request);
            if request.expected_term == 0
                && let Some(old) = state.retries.get(&request.idempotency_key)
            {
                return Ok(Some(retry_result(old, &digest)));
            }
            if let Some((prior, _)) = self.pending.get(&request.idempotency_key) {
                if *prior != digest {
                    return Err(Status::already_exists(
                        "idempotency identity reused with different mutation",
                    ));
                }
                if self.pending[&request.idempotency_key].1.len() >= MAX_PENDING {
                    return Err(Status::resource_exhausted(
                        "cell duplicate request waiters full",
                    ));
                }
                return Ok(None);
            }
            if self.pending.len() >= MAX_PENDING {
                return Err(Status::resource_exhausted("cell proposal queue full"));
            }
            if request.expected_term == 0 {
                validate_drain_target(&self.control.config, state, &request)?;
            }
            if request.expected_term == 0
                && state.retries.values().filter(|r| r.expires > now).count() + self.pending.len()
                    >= MAX_RETRIES
            {
                return Err(Status::resource_exhausted("cell retry window full"));
            }
            drop(saved);
            self.raw
                .propose(
                    Vec::new(),
                    Command {
                        request: Some(request.clone()),
                        at: now,
                    }
                    .encode_to_vec(),
                )
                .map_err(|e| Status::unavailable(e.to_string()))?;
            self.proposal_time = now;
            Ok(None)
        })();
        match result {
            Err(error) => {
                let _ = reply.send(Err(error));
            }
            Ok(Some(result)) => {
                let _ = reply.send(result);
            }
            Ok(None) => {
                self.pending
                    .entry(request.idempotency_key.clone())
                    .or_insert_with(|| (request_digest(&request), Vec::new()))
                    .1
                    .push(reply);
            }
        }
    }

    pub(super) fn ready(&mut self) -> Result<(), String> {
        while self.raw.has_ready() {
            let (before_applied, index, applied) = raft_core::advance(
                &mut self.raw,
                &self.control.store,
                &*self.engine,
                |messages| self.outbound.send(messages),
            )?;
            for (id, result) in applied {
                if let Some((_, waiting)) = self.pending.remove(&id) {
                    for reply in waiting {
                        let _ = reply.send(result.clone());
                    }
                }
            }
            let mut leadership = self.control.leadership.write().unwrap();
            let changed = leadership.leader != self.raw.raft.leader_id
                || leadership.term != self.raw.raft.term;
            leadership.leader = self.raw.raft.leader_id;
            leadership.term = self.raw.raft.term;
            leadership.ready =
                self.control.store.0.read().unwrap().state().term == self.raw.raft.term;
            drop(leadership);
            if changed || index != before_applied {
                self.control.changed.update(|v| *v += 1);
            }
            if self.raw.raft.state != StateRole::Leader {
                let pending = std::mem::take(&mut self.pending);
                for (_, (_, waiting)) in pending {
                    for reply in waiting {
                        let _ = reply.send(Err(Status::aborted(
                            "cell leadership changed before write acknowledgement",
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

impl raft_core::Policy for Actor {
    type Machine = Disk;
    type Command = (pb::ControlWrite, Waiter);

    fn raw(&mut self) -> &mut RawNode<Store<Disk>> {
        &mut self.raw
    }

    fn command(&mut self, (request, reply): Self::Command) {
        self.propose(request, reply);
    }

    fn ready(&mut self) -> Result<(), String> {
        Actor::ready(self)
    }
}
