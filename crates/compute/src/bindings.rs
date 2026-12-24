//! Bindings, checked outside the sandbox (`statefull/v2.md` §8). A Worker's call to an actor leaves this host for one of
//! its own cell's Gateways on the internal listener, which routes it to the holder (#116 / S-08, §6 step 1). A KV
//! binding's reads (#191 / S-24) go to the cell's value cache instead.

use bedrock_lib::client::Client;
use bedrock_lib::kv::{self, Lifecycle, Stored, Write, request::Operation};
use bedrock_lib::volume as pb;
use serde::Deserialize;
use serde_json::json;
use tonic::Status;

/// One call of a KV binding.
#[derive(Debug, Deserialize)]
#[serde(tag = "kv", rename_all = "snake_case")]
pub enum KvOp {
    /// Answers [`kv_value`].
    Get {
        key: String,
    },
    /// The value is the op's body.
    Put {
        key: String,
        /// JSON text.
        metadata: Option<String>,
        expiration: Option<u64>,
        expiration_ttl: Option<u64>,
    },
    Delete {
        key: String,
    },
    List {
        #[serde(default)]
        prefix: String,
        cursor: Option<String>,
        limit: Option<u32>,
    },
}

/// Runs `op` on `namespace` for `owner`, the deployment's, which must be the namespace's tenant: another tenant's is as
/// absent as a missing one. A get reads the cell's value cache; the rest go to the namespace's actor, and a write that
/// failed is not sent again.
pub async fn kv(
    directory: &kv::DirectoryView,
    owner: &str,
    namespace: &str,
    op: KvOp,
    body: &[u8],
) -> Result<Vec<u8>, Status> {
    let operation = match op {
        KvOp::Get { key } => {
            kv::valid_key(key.as_bytes())?;
            let (value, _) = kv::get(directory, owner, namespace, key.as_bytes(), 0).await?;
            return kv_value(value);
        }
        KvOp::Put {
            key,
            metadata,
            expiration,
            expiration_ttl,
        } => write(kv::put(
            &key,
            body.to_vec(),
            metadata,
            expiration,
            expiration_ttl,
        )?),
        KvOp::Delete { key } => {
            kv::valid_key(key.as_bytes())?;
            write(kv::Mutation {
                key: key.into_bytes(),
                value: None,
                expiration_ttl: None,
            })
        }
        KvOp::List {
            prefix,
            cursor,
            limit,
        } => Operation::List(kv::list(prefix, cursor.as_deref(), limit, 0)?),
    };
    let record = directory.record(namespace, 0).await?;
    if record.tenant != owner || record.state != Lifecycle::Active as i32 {
        return Err(Status::not_found("namespace not found"));
    }
    let listing = matches!(operation, Operation::List(_));
    let request = kv::Request {
        tenant: owner.into(),
        operation: Some(operation),
        ..Default::default()
    };
    let reply = kv::call(directory, &record, request).await?;
    let answer = if listing {
        let (keys, cursor) = kv::listed(reply)?;
        json!({"keys": keys, "list_complete": cursor.is_empty(), "cursor": cursor})
    } else {
        json!({})
    };
    Ok(answer.to_string().into_bytes())
}

fn write(change: kv::Mutation) -> Operation {
    Operation::Write(Write {
        changes: vec![change],
        retry: None,
        expected: None,
    })
}

/// A get's answer: a line of JSON `{found, metadata}`, then the value's bytes.
pub(crate) fn kv_value(value: Option<Stored>) -> Result<Vec<u8>, Status> {
    let (head, value) = match value {
        Some(stored) => {
            let metadata = kv::metadata(&stored.metadata)?;
            (json!({"found": true, "metadata": metadata}), stored.value)
        }
        None => (json!({"found": false}), Vec::new()),
    };
    // Compact JSON holds no newline.
    let mut out = head.to_string().into_bytes();
    out.push(b'\n');
    out.extend(value);
    Ok(out)
}

/// Sends `payload` to `actor` through this cell's Gateway and returns the actor's answer. A failed call is not sent again:
/// the event may have run. It fetches a newer Gateway table for the caller's retry, which also skips a Gateway whose
/// breaker opened.
pub async fn call(client: &Client, actor: pb::Actor, payload: Vec<u8>) -> Result<Vec<u8>, Status> {
    let request = pb::InvokeRequest {
        actor: Some(actor),
        payload,
        ..Default::default()
    };
    send(client, request).await
}

/// [`call`] with the owner and callers set.
pub async fn send(client: &Client, request: pb::InvokeRequest) -> Result<Vec<u8>, Status> {
    let reply = client.invoke_actor(request).await?;
    if reply.code != 0 {
        return Err(Status::new(reply.code.into(), reply.message));
    }
    Ok(reply.payload)
}
