//! Cell-local, fixed-voter Raft authority. Only durable committed entries reach subscribers.
//!
//! Operator retry identities are `<issued_unix_ms>:<unique>`, valid for 24 hours. Expired
//! identities are rejected rather than becoming fresh mutations after retry-record collection.

use std::collections::BTreeMap;

mod actor;
mod disk;
mod server;

pub use disk::MAX_PACKET;
pub use server::{Control, Server};

pub struct Config {
    pub region: String,
    pub dc: String,
    pub cell: String,
    pub me: String,
    pub voters: Vec<String>,
    pub voter_ids: BTreeMap<String, String>,
    pub clock: fn() -> u64,
    pub operator_token: Option<String>,
    pub bootstrap: bool,
}

#[cfg(test)]
use std::sync::{Arc, RwLock};
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use bedrock_lib::membership::{SERVICES, namespace};
#[cfg(test)]
use bedrock_lib::reconciliation::drain::{Drain, Scope};
#[cfg(test)]
use bedrock_lib::replication::log::Watched;
#[cfg(test)]
use bedrock_lib::replication::pb;
#[cfg(test)]
use bedrock_lib::replication::raft::{self as raft_core, Machine, Store};
#[cfg(test)]
use bedrock_lib::storage::StorageEngine;
#[cfg(test)]
use bedrock_lib::transport::{Caller, Peers};
#[cfg(test)]
use prost::Message as ProstMessage;
#[cfg(test)]
use protobuf::Message as RaftMessage;
#[cfg(test)]
use raft::RawNode;
#[cfg(test)]
use raft::eraftpb::{Entry, Message, MessageType};
#[cfg(test)]
use tokio::sync::{mpsc, oneshot};
#[cfg(test)]
use tonic::{Request, Status};

#[cfg(test)]
use actor::{Actor, Input};
#[cfg(all(test, not(madsim)))]
use disk::MAX_WRITE;
#[cfg(test)]
use disk::{
    CLOCK_SKEW_MS, Command, ControlSaved, KEY, MAX_TAIL, Namespace, RETRY_MS, Saved, State,
    unchecked, validate_operator, validate_request,
};
#[cfg(test)]
use server::{Leadership, validate_step};

#[cfg(test)]
#[path = "../../tests/unit/membership/control.rs"]
mod tests;
