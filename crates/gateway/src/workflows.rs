//! Cloudflare's Workflows HTTP API (#294, `statefull/v2.md` §8), on [`crate::api`].
//!
//! | Route under `/client/v4/accounts/{account}/workflows/{namespace}/instances` | Permission |
//! |---|---|
//! | `GET /` (`cursor`, `per_page` up to 100), `GET /{id}` | `workflows:read` |
//! | `POST /`, `PATCH /{id}/status`, `POST /{id}/events/{type}` | `workflows:write` |
//!
//! `{namespace}` is the workflow's actor namespace ID. The list comes from [`bedrock_lib::workflow::index`], so it may
//! lag behind the instances; every other route asks the instance itself ([`bedrock_lib::workflow`]).

use std::collections::BTreeMap;

use axum::body::Body;
use axum::extract::Query;
use axum::http::Uri;
use axum::response::Response;
use bedrock_lib::actors::{ActorId, ActorNamespace, Kind, Regions, Topology};
use bedrock_lib::volume as pb;
use bedrock_lib::workflow::index::{self, Entry, List, MAX_PAGE, Op, Page};
use bedrock_lib::workflow::{self, Refusal, Reply, Request, valid_id, valid_type};
use prost::Message;
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::Status;

use crate::api::{Admit, Api, parse, read_body, rfc3339, success, too_large};
use crate::namespaces::unreadable;

/// The API-key permission to list and show instances.
pub const READ: &str = "workflows:read";
/// The API-key permission to create and control instances.
pub const WRITE: &str = "workflows:write";

#[derive(Deserialize)]
struct Paging {
    cursor: Option<String>,
    per_page: Option<u32>,
}

/// A create request. A field this does not know is refused rather than ignored.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    instance_id: Option<String>,
    /// `null` is a value: only one left out is `undefined`.
    #[serde(default, deserialize_with = "present")]
    params: Option<Value>,
    #[serde(default)]
    retention: Retention,
}

fn present<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(value).map(Some)
}

/// In milliseconds.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Retention {
    success_retention: Option<u64>,
    error_retention: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    status: Action,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Pause,
    Resume,
    Terminate,
    Restart,
}

/// A workflow namespace of the caller's account, and where its instances live.
struct Workflow {
    owner: String,
    namespace: String,
    region: String,
    revision: u64,
    regions: Regions,
}

/// A cursor is the last entry of the page before, as `{created_ms}.{id}`.
fn entry(cursor: &str) -> Result<Entry, Status> {
    cursor
        .split_once('.')
        .and_then(|(created, id)| {
            Some(Entry {
                id: id.into(),
                // SQLite's integers are signed: the index could not compare with a larger one.
                created_ms: u64::try_from(created.parse::<i64>().ok()?).ok()?,
            })
        })
        .ok_or_else(|| Status::invalid_argument("invalid cursor"))
}

fn missing_instance() -> Status {
    Status::not_found("instance not found")
}

/// `output` or `error` of an instance, from the shim's encoding. One nested too deeply for a JSON reader is null, so
/// that its status can still be read.
fn decoded(text: Option<String>) -> Value {
    text.and_then(|text| to_json(&text).ok())
        .unwrap_or_default()
}

/// A text in the shim's encoding as JSON. What JSON has no form for becomes the nearest one: a date its milliseconds, a
/// map its pairs, a set its items, bytes their base64 text, and `undefined` null.
fn to_json(text: &str) -> Result<Value, serde_json::Error> {
    fn walk(value: Value) -> Value {
        let Value::Array(parts) = value else {
            return value;
        };
        let mut parts = parts.into_iter();
        let tag = parts.next().unwrap_or_default();
        let first = parts.next().unwrap_or_default();
        let items = |value: Value| match value {
            Value::Array(items) => items,
            _ => Vec::new(),
        };
        let pair = |value: Value| {
            let mut pair = items(value).into_iter().map(walk);
            (
                pair.next().unwrap_or_default(),
                pair.next().unwrap_or_default(),
            )
        };
        match tag.as_str().unwrap_or_default() {
            "a" | "s" => items(first).into_iter().map(walk).collect(),
            "o" => Value::Object(
                items(first)
                    .into_iter()
                    .map(|field| {
                        let (key, value) = pair(field);
                        (key.as_str().unwrap_or_default().to_owned(), value)
                    })
                    .collect(),
            ),
            "m" => (items(first).into_iter().map(pair))
                .map(|(key, value)| json!([key, value]))
                .collect(),
            "d" | "n" | "i" => walk(first),
            "e" => {
                json!({ "name": walk(first), "message": walk(parts.next().unwrap_or_default()) })
            }
            "b" => parts.next().unwrap_or_default(),
            _ => Value::Null,
        }
    }
    serde_json::from_str(text).map(walk)
}

/// `value` in the shim's encoding, where an array is a tagged value.
fn from_json(value: &Value) -> String {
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

impl Api {
    pub(crate) async fn workflows(
        &self,
        method: &str,
        route: &[&str],
        uri: &Uri,
        body: Body,
        admit: &Admit<'_>,
    ) -> Result<Response, Status> {
        match (method, route) {
            ("GET", [namespace, "instances"]) => {
                let workflow = self.workflow(admit(READ)?, namespace).await?;
                self.instances(workflow, uri).await
            }
            ("GET", [namespace, "instances", id]) => {
                let workflow = self.workflow(admit(READ)?, namespace).await?;
                self.show(workflow, id).await
            }
            ("POST", [namespace, "instances"]) => {
                let owner = admit(WRITE)?;
                let Some(body) = read_body(body).await else {
                    return Ok(too_large());
                };
                let spec = if body.is_empty() {
                    Spec::default()
                } else {
                    parse::<Spec>(&body)?
                };
                let workflow = self.workflow(owner, namespace).await?;
                let id = spec.instance_id.unwrap_or_else(bedrock_lib::uuid);
                if !valid_id(&id) {
                    return Err(Status::invalid_argument("invalid workflow instance ID"));
                }
                let create = Request::Create {
                    id: id.clone(),
                    // The shim's `undefined`.
                    params: (spec.params.as_ref()).map_or_else(|| r#"["u"]"#.into(), from_json),
                    success_retention_ms: spec.retention.success_retention,
                    error_retention_ms: spec.retention.error_retention,
                };
                self.instance(&workflow, &id, &create).await?;
                Ok(success(json!({ "id": id, "status": "queued" }), None))
            }
            ("PATCH", [namespace, "instances", id, "status"]) => {
                let owner = admit(WRITE)?;
                let Some(body) = read_body(body).await else {
                    return Ok(too_large());
                };
                let call = match parse::<Change>(&body)?.status {
                    Action::Pause => Request::Pause,
                    Action::Resume => Request::Resume,
                    Action::Terminate => Request::Terminate,
                    Action::Restart => Request::Restart,
                };
                let workflow = self.workflow(owner, namespace).await?;
                self.instance(&workflow, id, &call).await?;
                Ok(success(Value::Null, None))
            }
            ("POST", [namespace, "instances", id, "events", kind]) => {
                let owner = admit(WRITE)?;
                let Some(body) = read_body(body).await else {
                    return Ok(too_large());
                };
                if !valid_type(kind) {
                    return Err(Status::invalid_argument("invalid event type"));
                }
                let payload = if body.is_empty() {
                    r#"["u"]"#.into()
                } else {
                    from_json(&parse::<Value>(&body)?)
                };
                let workflow = self.workflow(owner, namespace).await?;
                let send = Request::SendEvent {
                    kind: (*kind).into(),
                    payload,
                };
                self.instance(&workflow, id, &send).await?;
                Ok(success(Value::Null, None))
            }
            _ => Err(Status::not_found("no route for the URI")),
        }
    }

    /// `owner`'s workflow `namespace`. Another tenant's, and one of another kind, answer like none, before any actor is
    /// woken.
    async fn workflow(&self, owner: String, namespace: &str) -> Result<Workflow, Status> {
        let missing = || Status::not_found("workflow not found");
        if namespace.is_empty() || namespace.contains('\0') {
            return Err(missing());
        }
        let client = &self.gateway.client;
        let (record, revision) = ActorNamespace::read(client, namespace, 0)
            .await
            .map_err(unreadable)?;
        let record = record
            .filter(|r| r.owner == owner && r.kind == Kind::Workflow as i32)
            .ok_or_else(missing)?;
        let (topology, _) = Topology::read(client, &record.region, 0)
            .await
            .map_err(unreadable)?;
        let regions = BTreeMap::from([(record.region.clone(), topology)]);
        Ok(Workflow {
            owner,
            namespace: namespace.into(),
            region: record.region,
            revision,
            regions,
        })
    }

    /// Runs `call` on instance `id`. What the instance refuses becomes the request's error.
    async fn instance(
        &self,
        workflow: &Workflow,
        id: &str,
        call: &Request,
    ) -> Result<Reply, Status> {
        if !valid_id(id) {
            return Err(missing_instance());
        }
        let address =
            ActorId::from_name(&workflow.regions, &workflow.region, &workflow.namespace, id)
                .map_err(unreadable)?;
        let actor = pb::Actor {
            namespace: workflow.namespace.clone(),
            id: address.to_string(),
            kind: Kind::Workflow as i32,
        };
        let payload = serde_json::to_vec(call).expect("a call is JSON");
        let owner = workflow.owner.clone();
        let answer = self.route(actor, payload, owner, workflow::RPC).await?;
        let reply = pb::HttpResponse::decode(answer.as_slice())
            .ok()
            .and_then(|response| serde_json::from_slice::<Reply>(&response.body).ok())
            .ok_or_else(|| Status::internal("not an instance's answer"))?;
        match reply {
            Reply::Refused { code, message } => Err(match code {
                Refusal::Missing => missing_instance(),
                Refusal::Exists | Refusal::Ended => Status::already_exists(message),
                Refusal::Invalid => Status::invalid_argument(message),
            }),
            reply => Ok(reply),
        }
    }

    async fn show(&self, workflow: Workflow, id: &str) -> Result<Response, Status> {
        let reply = self.instance(&workflow, id, &Request::Status).await?;
        let Reply::Status {
            status,
            output,
            error,
        } = reply
        else {
            return Err(Status::internal("not an instance's status"));
        };
        let shown = json!({
            "id": id,
            "status": status,
            "output": decoded(output),
            "error": decoded(error),
        });
        Ok(success(shown, None))
    }

    async fn instances(&self, workflow: Workflow, uri: &Uri) -> Result<Response, Status> {
        let Query(paging) = Query::<Paging>::try_from_uri(uri)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let limit = paging.per_page.unwrap_or(MAX_PAGE);
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Status::invalid_argument(format!(
                "per_page is 1 to {MAX_PAGE}"
            )));
        }
        let after = paging.cursor.as_deref().map(entry).transpose()?;
        let actor = index::actor(&workflow.regions, &workflow.region, &workflow.namespace)
            .map_err(unreadable)?;
        let request = index::Request {
            owner: workflow.owner.clone(),
            revision: workflow.revision,
            op: Some(Op::List(List { after, limit })),
        };
        let answer = self
            .route(actor, request.encode_to_vec(), workflow.owner, "")
            .await?;
        let page = Page::decode(answer.as_slice())
            .map_err(|e| Status::internal(format!("not a page of instances: {e}")))?;
        let cursor = (page.entries.last())
            .filter(|_| page.more)
            .map(|e| format!("{}.{}", e.created_ms, e.id));
        let shown: Vec<Value> = (page.entries.iter())
            .map(|e| json!({ "id": e.id, "created_on": rfc3339(e.created_ms) }))
            .collect();
        let mut info = json!({ "per_page": limit, "count": shown.len() });
        if let Some(cursor) = cursor {
            info["cursor"] = cursor.into();
        }
        Ok(success(shown.into(), Some(info)))
    }
}

#[cfg(test)]
#[path = "../tests/unit/workflows.rs"]
mod tests;
