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

#[cfg(test)]
#[path = "../tests/unit/workflow.rs"]
mod tests;
