//! Cloudflare's Workflows HTTP API (#294, `statefull/v2.md` §8), on [`crate::api`]. So far only the list:
//! `GET /client/v4/accounts/{account}/workflows/{namespace}/instances` (`cursor`, `per_page` up to 100), with the
//! permission `workflows:read`. `{namespace}` is the workflow's actor namespace ID. The list comes from
//! [`bedrock_lib::workflow`]'s index, so it may lag behind the instances.

use std::collections::BTreeMap;

use axum::extract::Query;
use axum::http::Uri;
use axum::response::Response;
use bedrock_lib::actors::{self, ActorNamespace, Kind, Topology};
use bedrock_lib::workflow::{self, Entry, List, MAX_PAGE, Op, Page, Request};
use prost::Message;
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::Status;

use crate::api::{Admit, Api, rfc3339, success};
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

impl Api {
    pub(crate) async fn workflows(
        &self,
        method: &str,
        route: &[&str],
        uri: &Uri,
        admit: &Admit<'_>,
    ) -> Result<Response, Status> {
        match (method, route) {
            ("GET", [namespace, "instances"]) => self.instances(admit(READ)?, namespace, uri).await,
            _ => Err(Status::not_found("no route for the URI")),
        }
    }

    async fn instances(
        &self,
        owner: String,
        namespace: &str,
        uri: &Uri,
    ) -> Result<Response, Status> {
        let Query(paging) = Query::<Paging>::try_from_uri(uri)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let limit = paging.per_page.unwrap_or(MAX_PAGE);
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Status::invalid_argument(format!(
                "per_page is 1 to {MAX_PAGE}"
            )));
        }
        let after = paging.cursor.as_deref().map(entry).transpose()?;
        let missing = || Status::not_found("workflow not found");
        if namespace.is_empty() || namespace.contains('\0') {
            return Err(missing());
        }
        let client = &self.gateway.client;
        let (record, revision) = ActorNamespace::read(client, namespace, 0)
            .await
            .map_err(unreadable)?;
        // Another tenant's namespace, and one of another kind, answer like none before any actor is woken.
        let record = record
            .filter(|r| r.owner == owner && r.kind == Kind::Workflow as i32)
            .ok_or_else(missing)?;
        let (topology, _) = Topology::read(client, &record.region, 0)
            .await
            .map_err(unreadable)?;
        let regions = BTreeMap::from([(record.region.clone(), topology)]);
        let actor =
            workflow::index_actor(&regions, &record.region, namespace).map_err(unreadable)?;
        let request = Request {
            owner: owner.clone(),
            revision,
            op: Some(Op::List(List { after, limit })),
        };
        let answer = self.route(actor, request.encode_to_vec(), owner).await?;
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
