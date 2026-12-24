//! Calls to a workflow instance (#281): an `InvokeRequest` to its actor with `rpc` = [`RPC`] and a JSON [`Request`] as its
//! payload, answered by an `HttpResponse` whose body is a JSON [`Reply`]. The instance's host runs each as one
//! transaction beside the actor's input gate, so none waits for a running step.
//!
//! Parameters, event payloads, results and errors are texts in the encoding of `compute`'s `shim.js`, which keeps what
//! JSON cannot, such as dates. [`from_json`] encodes a JSON value.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// `InvokeRequest::rpc` of these calls.
pub const RPC: &str = "workflow";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "call", rename_all = "snake_case")]
pub enum Request {
    Create {
        id: String,
        params: String,
    },
    Status,
    SendEvent {
        #[serde(rename = "type")]
        kind: String,
        payload: String,
    },
    Pause,
    Resume,
    Terminate,
    Restart,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reply {
    Done,
    /// `status` is one of Cloudflare's names.
    Status {
        status: String,
        output: Option<String>,
        error: Option<String>,
    },
    /// Nothing was changed.
    Refused {
        code: Refusal,
        message: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Refusal {
    /// There is no such instance.
    Missing,
    /// `Create` of an ID in use.
    Exists,
    /// The instance is complete, errored or terminated.
    Ended,
    Invalid,
}

/// Whether `id` is 1 to 100 ASCII letters, digits, `_` or `-`, not starting with `-`: a workflow instance's ID.
pub fn valid_id(id: &str) -> bool {
    valid_type(id) && !id.starts_with('-')
}

/// Whether `kind` is 1 to 100 ASCII letters, digits, `_` or `-`: an event's type.
pub fn valid_type(kind: &str) -> bool {
    (1..=100).contains(&kind.len())
        && (kind.bytes()).all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// `value` in the shim's encoding, where an array is a tagged value.
pub fn from_json(value: &Value) -> String {
    fn walk(value: &Value) -> Value {
        match value {
            Value::Array(items) => json!(["a", items.iter().map(walk).collect::<Vec<_>>()]),
            Value::Object(fields) => {
                let fields: Vec<_> = fields.iter().map(|(k, v)| json!([k, walk(v)])).collect();
                json!(["o", fields])
            }
            plain => plain.clone(),
        }
    }
    walk(value).to_string()
}

/// The list of a workflow's instances (#294).
///
/// An instance's address is a hash of its ID, so a list needs an index: one actor of kind `workflow_index` in the
/// workflow's actor namespace, named by the empty string, which no instance has. It holds only IDs and creation times,
/// so a list may lag behind its instances. No customer code reaches it: a binding calls only objects and instances.
pub mod index {
    use std::time::Duration;

    use crate::actors::{ActorId, Error, Kind, Regions};
    use crate::volume as pb;

    /// An add older than this is refused: one still on its way when its host died could else arrive after the remove.
    /// Assumes clocks less than this far apart.
    pub const ADD_LIMIT: Duration = Duration::from_secs(30);
    /// The largest page.
    pub const MAX_PAGE: u32 = 100;

    /// The index of the workflow whose actor namespace is `namespace`, in that record's `region`.
    pub fn actor(regions: &Regions, region: &str, namespace: &str) -> Result<pb::Actor, Error> {
        Ok(pb::Actor {
            namespace: namespace.into(),
            id: ActorId::from_name(regions, region, namespace, "")?.to_string(),
            kind: Kind::WorkflowIndex as i32,
        })
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Request {
        /// The namespace's owner, who it must be.
        #[prost(string, tag = "1")]
        pub owner: String,
        /// The namespace record's revision the sender read.
        #[prost(uint64, tag = "2")]
        pub revision: u64,
        #[prost(oneof = "Op", tags = "3, 4, 5")]
        pub op: Option<Op>,
    }

    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Op {
        /// Adding an instance that is listed changes nothing.
        #[prost(message, tag = "3")]
        Add(Add),
        #[prost(string, tag = "4")]
        Remove(String),
        #[prost(message, tag = "5")]
        List(List),
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Add {
        #[prost(message, optional, tag = "1")]
        pub instance: Option<Entry>,
        /// Wall-clock milliseconds since the Unix epoch.
        #[prost(uint64, tag = "2")]
        pub sent_ms: u64,
    }

    /// A page in the order of creation, then ID.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct List {
        /// The last entry of the page before.
        #[prost(message, optional, tag = "1")]
        pub after: Option<Entry>,
        /// 1 to [`MAX_PAGE`].
        #[prost(uint32, tag = "2")]
        pub limit: u32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Entry {
        #[prost(string, tag = "1")]
        pub id: String,
        #[prost(uint64, tag = "2")]
        pub created_ms: u64,
    }

    /// The answer to a [`Op::List`].
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Page {
        #[prost(message, repeated, tag = "1")]
        pub entries: Vec<Entry>,
        #[prost(bool, tag = "2")]
        pub more: bool,
    }
}

#[cfg(test)]
#[path = "../tests/unit/workflow.rs"]
mod tests;
