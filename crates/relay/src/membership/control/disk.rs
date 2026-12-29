use std::collections::BTreeMap;

use prost::Message as ProstMessage;
use protobuf::Message as RaftMessage;
use raft::eraftpb::{ConfState, Entry, EntryType, HardState, Snapshot};
use sha2::{Digest, Sha256};
use tonic::Status;

use bedrock_lib::membership::{DATASET, SERVICES, namespace, token, validate_drain};
use bedrock_lib::reconciliation::drain::{Drain, Scope};
use bedrock_lib::replication::raft::{self as raft_core, Machine};
use bedrock_lib::replication::{Event, Operation, pb};
use bedrock_lib::storage::{KeyRange, StorageEngine, WriteBatch};

use super::Config;

pub(super) type Saved = raft_core::Saved<Disk>;

pub(super) const KEY: &[u8] = b"cell-control-v1";
pub(super) const RETRY_MS: u64 = 86_400_000;
pub(super) const CLOCK_SKEW_MS: u64 = 30_000;
pub(super) const MAX_RETRIES: usize = 65_536;
pub(super) const MAX_WRITE: usize = 64 * 1024;
// Explicit cell control budgets, independent of the disposable product replay cache.
const MAX_VALUES: usize = 16 * 1024 * 1024;
const MAX_TAIL_BYTES: usize = 512 * 1024;
pub(super) const MAX_TAIL: usize = 256;
pub const MAX_PACKET: usize = 64 * 1024 * 1024;

#[derive(Clone, PartialEq, ProstMessage)]
struct Checked {
    #[prost(bytes = "vec", tag = "1")]
    payload: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    digest: Vec<u8>,
}

pub(super) fn checked(payload: Vec<u8>) -> Vec<u8> {
    Checked {
        digest: Sha256::digest(&payload).to_vec(),
        payload,
    }
    .encode_to_vec()
}

pub(super) fn unchecked(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let record = Checked::decode(bytes).map_err(|e| e.to_string())?;
    if record.digest != Sha256::digest(&record.payload).as_slice() {
        return Err("cell control checksum mismatch".into());
    }
    Ok(record.payload)
}

#[derive(Clone, PartialEq, ProstMessage)]
pub(super) struct Pair {
    #[prost(bytes = "vec", tag = "1")]
    pub(super) key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub(super) value: Vec<u8>,
}

#[derive(Clone, PartialEq, ProstMessage)]
pub(super) struct Namespace {
    #[prost(uint64, tag = "1")]
    pub(super) head: u64,
    #[prost(uint64, tag = "2")]
    pub(super) at: u64,
    #[prost(uint64, tag = "3")]
    pub(super) pruned: u64,
    #[prost(message, repeated, tag = "4")]
    pub(super) values: Vec<Pair>,
    #[prost(message, repeated, tag = "5")]
    pub(super) events: Vec<pb::Event>,
}

#[derive(Clone, PartialEq, ProstMessage)]
pub(super) struct Retry {
    #[prost(bytes = "vec", tag = "1")]
    pub(super) digest: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub(super) revision: u64,
    #[prost(uint64, tag = "3")]
    pub(super) expires: u64,
    #[prost(uint32, tag = "4")]
    pub(super) failure: u32,
}

#[derive(Clone, PartialEq, ProstMessage)]
pub(super) struct State {
    #[prost(uint64, tag = "1")]
    pub(super) applied: u64,
    #[prost(uint64, tag = "2")]
    pub(super) term: u64,
    #[prost(uint64, tag = "3")]
    pub(super) time: u64,
    #[prost(btree_map = "string, message", tag = "4")]
    pub(super) namespaces: BTreeMap<String, Namespace>,
    #[prost(btree_map = "string, message", tag = "5")]
    pub(super) retries: BTreeMap<String, Retry>,
}

#[derive(Clone, PartialEq, ProstMessage)]
pub(super) struct Disk {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(string, tag = "2")]
    cell: String,
    #[prost(string, repeated, tag = "3")]
    voters: Vec<String>,
    #[prost(bytes = "vec", tag = "4")]
    hard: Vec<u8>,
    #[prost(bytes = "vec", repeated, tag = "5")]
    entries: Vec<Vec<u8>>,
    #[prost(bytes = "vec", tag = "6")]
    snapshot: Vec<u8>,
    #[prost(uint64, tag = "7")]
    pub(super) truncated: u64,
    #[prost(uint64, tag = "8")]
    truncated_term: u64,
    #[prost(message, optional, tag = "9")]
    pub(super) state: Option<State>,
    #[prost(string, tag = "10")]
    region: String,
    #[prost(string, tag = "11")]
    dc: String,
    #[prost(string, tag = "12")]
    me: String,
    #[prost(btree_map = "string, string", tag = "13")]
    voter_ids: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, ProstMessage)]
pub(super) struct Command {
    #[prost(message, optional, tag = "1")]
    pub(super) request: Option<pb::ControlWrite>,
    #[prost(uint64, tag = "2")]
    pub(super) at: u64,
}

/// The cell control's view of the shared Raft runtime's saved state.
pub(super) trait ControlSaved {
    fn state(&self) -> &State;
    fn open(engine: &dyn StorageEngine, config: &Config) -> Result<Self, String>
    where
        Self: Sized;
    fn validate(&self) -> Result<(), String>;
}

impl ControlSaved for Saved {
    fn state(&self) -> &State {
        self.disk.state.as_ref().expect("validated control state")
    }
    fn open(engine: &dyn StorageEngine, config: &Config) -> Result<Self, String> {
        engine.health().map_err(|e| e.to_string())?;
        let bytes = engine.get(KEY).map_err(|e| e.to_string())?;
        let Some(bytes) = bytes else {
            if !config.bootstrap {
                return Err("empty control disk requires explicit cell bootstrap".into());
            }
            if engine
                .scan(&KeyRange::prefix(Vec::new()))
                .map_err(|e| e.to_string())?
                .next()
                .is_some()
            {
                return Err("control disk contains data without its identity record".into());
            }
            let mut snapshot = Snapshot::default();
            snapshot
                .mut_metadata()
                .set_conf_state(conf(config.voters.len()));
            let mut saved = Self {
                disk: Disk {
                    version: 1,
                    region: config.region.clone(),
                    dc: config.dc.clone(),
                    me: config.me.clone(),
                    cell: config.cell.clone(),
                    voters: config.voters.clone(),
                    voter_ids: config.voter_ids.clone(),
                    state: Some(State {
                        namespaces: SERVICES
                            .iter()
                            .map(|service| (namespace(service, &config.cell), Namespace::default()))
                            .collect(),
                        ..State::default()
                    }),
                    ..Disk::default()
                },
                hard: HardState::default(),
                entries: Vec::new(),
                snapshot,
            };
            saved.persist(engine)?;
            return Ok(saved);
        };
        let mut disk = Disk::decode(unchecked(&bytes)?.as_slice()).map_err(|e| e.to_string())?;
        if disk.version != 1
            || disk.region != config.region
            || disk.dc != config.dc
            || disk.me != config.me
            || disk.cell != config.cell
            || disk.voters != config.voters
            || disk.voter_ids != config.voter_ids
        {
            return Err("control disk format/cell/voter configuration mismatch".into());
        }
        if let Some(state) = &mut disk.state {
            upgrade_missing_services(state, &disk.cell);
        }
        let saved = Self {
            hard: HardState::parse_from_bytes(&disk.hard).map_err(|e| e.to_string())?,
            entries: disk
                .entries
                .iter()
                .map(|e| Entry::parse_from_bytes(e).map_err(|e| e.to_string()))
                .collect::<Result<_, _>>()?,
            snapshot: Snapshot::parse_from_bytes(&disk.snapshot).map_err(|e| e.to_string())?,
            disk,
        };
        saved.validate()?;
        Ok(saved)
    }

    fn validate(&self) -> Result<(), String> {
        let state = self.disk.state.as_ref().ok_or("missing control state")?;
        validate_state(state, &self.disk.cell)?;
        self.validate_raft()?;
        if state.applied > 0 {
            let mut snapshot = State::decode(unchecked(&self.snapshot.data)?.as_slice())
                .map_err(|e| e.to_string())?;
            upgrade_missing_services(&mut snapshot, &self.disk.cell);
            if snapshot != *state {
                return Err("control snapshot differs from applied state".into());
            }
        }
        Ok(())
    }
}

fn conf(count: usize) -> ConfState {
    let mut state = ConfState::default();
    state.set_voters((1..=count as u64).collect());
    state
}

/// Adds empty namespaces for services added after this state was written, leaving unknown namespaces
/// untouched so validation still rejects them.
fn upgrade_missing_services(state: &mut State, cell: &str) {
    for service in SERVICES {
        state
            .namespaces
            .entry(namespace(service, cell))
            .or_default();
    }
}

fn validate_state(state: &State, cell: &str) -> Result<(), String> {
    if state.namespaces.len() != SERVICES.len() || state.retries.len() > MAX_RETRIES {
        return Err("invalid control state cardinality".into());
    }
    for service in SERVICES {
        let name = namespace(service, cell);
        let ns = state
            .namespaces
            .get(&name)
            .ok_or("missing control namespace")?;
        if ns.pruned > ns.head
            || ns.at > state.time
            || !ns.values.is_sorted_by(|a, b| a.key < b.key)
            || ns.events.len() > MAX_TAIL
        {
            return Err("invalid control namespace state".into());
        }
        if ns.events.len() as u64 != ns.head - ns.pruned {
            return Err("control event tail gap".into());
        }
        for (offset, event) in ns.events.iter().enumerate() {
            if event.sequence != ns.pruned + offset as u64 + 1
                || event.dataset != DATASET
                || event.namespace != name
                || event.committed_at > ns.at
            {
                return Err("invalid control event tail".into());
            }
        }
    }
    if state
        .namespaces
        .values()
        .flat_map(|n| &n.values)
        .map(|p| p.key.len() + p.value.len())
        .sum::<usize>()
        > MAX_VALUES
        || state.retries.iter().any(|(identity, retry)| {
            expiry(identity).ok() != Some(retry.expires)
                || retry.digest.len() != 32
                || !matches!(retry.failure, 0 | 8 | 10)
        })
    {
        return Err("invalid cell control value/retry state".into());
    }
    Ok(())
}

pub(super) fn request_digest(request: &pb::ControlWrite) -> Vec<u8> {
    let mut request = request.clone();
    request.expected_term = 0;
    Sha256::digest(request.encode_to_vec()).to_vec()
}

fn expiry(identity: &str) -> Result<u64, Status> {
    let (issued, unique) = identity.split_once(':').ok_or_else(|| {
        Status::invalid_argument("idempotency key must be <issued_unix_ms>:<unique>")
    })?;
    if unique.is_empty() || identity.len() > 256 {
        return Err(Status::invalid_argument("invalid idempotency identity"));
    }
    issued
        .parse::<u64>()
        .ok()
        .and_then(|at| at.checked_add(RETRY_MS))
        .ok_or_else(|| Status::invalid_argument("invalid idempotency timestamp"))
}

fn find_pair<'a>(values: &'a [Pair], key: &[u8]) -> Option<&'a Pair> {
    values
        .binary_search_by(|pair| pair.key.as_slice().cmp(key))
        .ok()
        .map(|index| &values[index])
}

pub(super) fn validate_request(
    config: &Config,
    state: &State,
    request: &pb::ControlWrite,
    now: u64,
) -> Result<(), Status> {
    if !state.namespaces.contains_key(&request.namespace)
        || request.key.is_empty()
        || request.key.len() > 4096
        || request.value.as_ref().is_some_and(|v| v.len() > MAX_WRITE)
    {
        return Err(Status::invalid_argument("invalid cell control mutation"));
    }
    let expires = expiry(&request.idempotency_key)?;
    if expires <= now {
        return Err(Status::failed_precondition("idempotency identity expired"));
    }
    if expires - RETRY_MS > now.saturating_add(CLOCK_SKEW_MS) {
        return Err(Status::invalid_argument(
            "idempotency timestamp is in the future",
        ));
    }
    if request.expected_term == 0 {
        validate_operator(config, request)?;
    }
    let live: usize = state
        .namespaces
        .values()
        .flat_map(|n| &n.values)
        .map(|p| p.key.len() + p.value.len())
        .sum();
    let old = find_pair(&state.namespaces[&request.namespace].values, &request.key)
        .map_or(0, |p| p.key.len() + p.value.len());
    if !state.retries.contains_key(&request.idempotency_key)
        && live - old
            + request
                .value
                .as_ref()
                .map_or(0, |v| v.len() + request.key.len())
            > MAX_VALUES
    {
        return Err(Status::resource_exhausted(
            "cell control live-state budget exceeded",
        ));
    }
    Ok(())
}

pub(super) fn retry_result(retry: &Retry, digest: &[u8]) -> Result<u64, Status> {
    if retry.digest != digest {
        return Err(Status::already_exists(
            "idempotency identity reused with different mutation",
        ));
    }
    match retry.failure {
        0 => Ok(retry.revision),
        8 => Err(Status::resource_exhausted(
            "cell control live-state budget exceeded",
        )),
        _ => Err(Status::aborted(
            "cell namespace moved past the expected revision",
        )),
    }
}

fn apply_entry(
    state: &mut State,
    entry: &Entry,
    results: &mut Vec<(String, Result<u64, Status>)>,
) -> Result<(), String> {
    if entry.index <= state.applied {
        return Ok(());
    }
    if entry.index != state.applied + 1 || entry.get_entry_type() != EntryType::EntryNormal {
        return Err("invalid committed cell log entry".into());
    }
    if !entry.data.is_empty() {
        let command = Command::decode(entry.data.as_ref()).map_err(|e| e.to_string())?;
        let request = command.request.ok_or("cell command missing mutation")?;
        if command.at < state.time {
            return Err("cell command time regressed".into());
        }
        state.time = command.at;
        state.retries.retain(|_, retry| retry.expires > command.at);
        let digest = request_digest(&request);
        let result = if request.expected_term == 0
            && let Some(retry) = state.retries.get(&request.idempotency_key)
        {
            retry_result(retry, &digest)
        } else {
            let expires = expiry(&request.idempotency_key).map_err(|e| e.to_string())?;
            if expires <= command.at {
                return Err("committed cell request already expired".into());
            }
            let live: usize = state
                .namespaces
                .values()
                .flat_map(|n| &n.values)
                .map(|p| p.key.len() + p.value.len())
                .sum();
            let ns = state
                .namespaces
                .get_mut(&request.namespace)
                .ok_or("committed cell request has unknown namespace")?;
            let conflict = request.expected.is_some_and(|base| base != ns.head);
            let old =
                find_pair(&ns.values, &request.key).map_or(0, |p| p.key.len() + p.value.len());
            let full = live - old
                + request
                    .value
                    .as_ref()
                    .map_or(0, |v| v.len() + request.key.len())
                > MAX_VALUES;
            if !conflict && !full {
                ns.head = ns
                    .head
                    .checked_add(1)
                    .ok_or("cell namespace revision exhausted")?;
                ns.at = command.at;
                match ns
                    .values
                    .binary_search_by(|pair| pair.key.cmp(&request.key))
                {
                    Ok(index) => {
                        if let Some(value) = &request.value {
                            ns.values[index].value = value.clone();
                        } else {
                            ns.values.remove(index);
                        }
                    }
                    Err(index) => {
                        if let Some(value) = &request.value {
                            ns.values.insert(
                                index,
                                Pair {
                                    key: request.key.clone(),
                                    value: value.clone(),
                                },
                            );
                        }
                    }
                }
                let event = Event {
                    dataset: DATASET.into(),
                    namespace: request.namespace.clone(),
                    stream: bedrock_lib::replication::stream(DATASET, 0),
                    sequence: ns.head,
                    epoch: 0,
                    committed_at: command.at,
                    key: request.key.clone(),
                    operation: request
                        .value
                        .clone()
                        .map_or(Operation::Delete, Operation::Set),
                };
                ns.events.push(event.into());
                let mut bytes: usize = ns.events.iter().map(ProstMessage::encoded_len).sum();
                while ns.events.len() > MAX_TAIL || bytes > MAX_TAIL_BYTES {
                    let removed = ns.events.remove(0);
                    bytes -= removed.encoded_len();
                    ns.pruned = removed.sequence;
                }
            }
            let retry = Retry {
                digest: digest.clone(),
                revision: ns.head,
                expires,
                failure: if conflict {
                    10
                } else if full {
                    8
                } else {
                    0
                },
            };
            let result = retry_result(&retry, &digest);
            if request.expected_term == 0 {
                state.retries.insert(request.idempotency_key.clone(), retry);
            }
            result
        };
        results.push((request.idempotency_key, result));
    }
    state.applied = entry.index;
    state.term = entry.term;
    Ok(())
}

impl Machine for Disk {
    type Applied = (String, Result<u64, Status>);

    fn conf(&self) -> ConfState {
        conf(self.voters.len())
    }

    fn position(&self) -> (u64, u64) {
        let state = self.state.as_ref().expect("validated control state");
        (state.applied, state.term)
    }

    fn truncated(&self) -> (u64, u64) {
        (self.truncated, self.truncated_term)
    }

    fn truncate(&mut self, index: u64, term: u64) {
        self.truncated = index;
        self.truncated_term = term;
    }

    fn restore(&mut self, snapshot: &Snapshot) -> Result<(), String> {
        let mut state =
            State::decode(unchecked(&snapshot.data)?.as_slice()).map_err(|e| e.to_string())?;
        upgrade_missing_services(&mut state, &self.cell);
        validate_state(&state, &self.cell)?;
        if state.applied != snapshot.get_metadata().index
            || state.term != snapshot.get_metadata().term
            || state.applied < self.position().0
        {
            return Err("snapshot applied position mismatch".into());
        }
        self.state = Some(state);
        Ok(())
    }

    fn apply(&mut self, entry: &Entry, results: &mut Vec<Self::Applied>) -> Result<(), String> {
        apply_entry(
            self.state.as_mut().expect("validated control state"),
            entry,
            results,
        )
    }

    fn snapshot(&self) -> Result<Vec<u8>, String> {
        let payload = checked(
            self.state
                .as_ref()
                .expect("validated control state")
                .encode_to_vec(),
        );
        if payload.len() > MAX_PACKET - 1024 {
            return Err("cell snapshot exceeds transport budget".into());
        }
        Ok(payload)
    }

    fn persist(
        &mut self,
        hard: &HardState,
        entries: &[Entry],
        snapshot: &Snapshot,
        engine: &dyn StorageEngine,
    ) -> Result<(), String> {
        self.hard = hard.write_to_bytes().map_err(|e| e.to_string())?;
        self.entries = entries
            .iter()
            .map(|e| e.write_to_bytes().map_err(|e| e.to_string()))
            .collect::<Result<_, _>>()?;
        self.snapshot = snapshot.write_to_bytes().map_err(|e| e.to_string())?;
        let mut batch = WriteBatch::default();
        batch.put(KEY, checked(self.encode_to_vec()));
        engine.write(batch).map_err(|e| e.to_string())
    }
}

pub(super) fn validate_operator(config: &Config, request: &pb::ControlWrite) -> Result<(), Status> {
    if request.expected_term != 0 {
        return Err(Status::permission_denied(
            "operator may write only this cell's drain records",
        ));
    }
    let Some(service) = SERVICES
        .iter()
        .copied()
        .find(|service| request.namespace == namespace(service, &config.cell))
    else {
        return Err(Status::permission_denied(
            "operator may write only this cell's drain records",
        ));
    };
    let key = std::str::from_utf8(&request.key)
        .map_err(|_| Status::invalid_argument("drain key is not UTF-8"))?;
    let id = key
        .strip_prefix("drain/")
        .filter(|id| token(id))
        .ok_or_else(|| Status::permission_denied("operator may write only drain/<id>"))?;
    if id.len() > 128 {
        return Err(Status::invalid_argument("drain identity too long"));
    }
    if let Some(bytes) = &request.value {
        let drain = Drain::decode(bytes).map_err(|e| Status::invalid_argument(e.to_string()))?;
        if drain.state != bedrock_lib::reconciliation::drain::State::Draining {
            return Err(Status::invalid_argument(
                "operators may create only draining records",
            ));
        }
        validate_drain(&config.cell, service, id, &drain)?;
    }
    Ok(())
}

pub(super) fn validate_drain_target(
    config: &Config,
    state: &State,
    request: &pb::ControlWrite,
) -> Result<(), Status> {
    let Some(bytes) = &request.value else {
        return Ok(());
    };
    let drain = Drain::decode(bytes).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let Scope::Node(node) = drain.scope else {
        return Ok(());
    };
    let service = SERVICES
        .iter()
        .copied()
        .find(|service| request.namespace == namespace(service, &config.cell))
        .ok_or_else(|| {
            Status::permission_denied("operator may write only this cell's drain records")
        })?;
    let ns = state
        .namespaces
        .get(&request.namespace)
        .ok_or_else(|| Status::invalid_argument("unknown cell control namespace"))?;
    let pair = find_pair(&ns.values, node.as_bytes())
        .ok_or_else(|| Status::failed_precondition("drain target is not a member in this cell"))?;
    let member = pb::Member::decode(pair.value.as_slice())
        .map_err(|_| Status::data_loss("drain target membership is corrupt"))?;
    if member.node_id != node || member.service != service || member.cell != config.cell {
        return Err(Status::failed_precondition(
            "drain target is not a member in this cell",
        ));
    }
    Ok(())
}
