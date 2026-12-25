//! Cloudflare's D1 HTTP API (#203 / S-11b, `statefull/v2.md` §8), on [`crate::api`].
//!
//! | Route under `/client/v4/accounts/{account}/d1/database` | Permission |
//! |---|---|
//! | `POST /{id}/query`, `POST /{id}/raw` | `d1:write`, as SQL can write |
//! | `GET /`, `GET /{id}` | `d1:read` |
//! | `POST /`, `DELETE /{id}` | `d1:write` |
//!
//! Queries go to the database's actor as a new request: no header of the client's is in it, and its `owner` is the
//! key's tenant. They need no `write_token`.

use std::sync::Arc;

use axum::body::Body;
use axum::http::Uri;
use axum::response::Response;
use bedrock_lib::d1::{self, Database};
use bedrock_lib::volume as pb;
use prost::Message;
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::Status;

use crate::api::{Admit, Api, failed, parse, read_body, rfc3339, success, too_large};
use crate::deployments::http_response;

/// The API-key permission to list and read databases.
pub const READ: &str = "d1:read";
/// The API-key permission to create, delete and query databases.
pub const WRITE: &str = "d1:write";

/// Cloudflare's create request. A field this does not know, such as `jurisdiction`, is refused rather than ignored.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    name: String,
    /// Only a hint: a database is created in this Gateway's region.
    #[serde(rename = "primary_location_hint")]
    _hint: Option<String>,
}

impl Api {
    pub(crate) async fn d1(
        self: &Arc<Self>,
        method: &str,
        route: &[&str],
        uri: &Uri,
        body: Body,
        admit: &Admit<'_>,
    ) -> Result<Response, Status> {
        match (method, route, &self.writes) {
            ("POST", [id, action @ ("query" | "raw")], _) => {
                let owner = admit(WRITE)?;
                self.query(owner, id, action, body).await
            }
            ("POST", [], Some(writes)) => {
                let owner = admit(WRITE)?;
                let Some(body) = read_body(body).await else {
                    return Ok(too_large());
                };
                let create: Create = parse(&body)?;
                let client = &self.gateway.client;
                let (id, record) = d1::create(client, writes, &self.region, &owner, &create.name)
                    .await
                    .map_err(failed)?;
                Ok(success(database(&id, &record), None))
            }
            ("GET", [], Some(_)) => self.list(&admit(READ)?, uri, database).await,
            ("GET", [id], Some(_)) => {
                let (record, _) = self.owned::<Database>(&admit(READ)?, id).await?;
                Ok(success(database(id, &record), None))
            }
            ("DELETE", [id], Some(_)) => {
                let owner = admit(WRITE)?;
                let (_, revision) = self.owned::<Database>(&owner, id).await?;
                let purge = d1::purge_event(revision);
                self.delete::<Database>(owner, id, d1::actor(id), purge, purged)
                    .await
            }
            _ => Err(Status::not_found("no route for the URI")),
        }
    }

    async fn query(
        &self,
        owner: String,
        id: &str,
        action: &str,
        body: Body,
    ) -> Result<Response, Status> {
        let Some(body) = read_body(body).await else {
            return Ok(too_large());
        };
        // Before the actor is asked, so an ID that names no database wakes none.
        self.owned::<Database>(&owner, id).await?;
        let header = |name: &str, value: String| pb::Header {
            name: name.into(),
            value,
        };
        let request = pb::HttpRequest {
            method: "POST".into(),
            url: format!("/{action}"),
            headers: vec![header("content-type", "application/json".into())],
            body: body.into(),
            ..Default::default()
        };
        let answer = self
            .route(d1::actor(id), request.encode_to_vec(), owner, "")
            .await?;
        Ok(http_response(decode(&answer)?))
    }
}

fn decode(answer: &[u8]) -> Result<pb::HttpResponse, Status> {
    pb::HttpResponse::decode(answer)
        .map_err(|e| Status::internal(format!("the database answered no HTTP response: {e}")))
}

/// Whether the answer to a purge says it was done. A host from before purges refuses the event as a query.
fn purged(answer: &[u8]) -> Result<(), Status> {
    match decode(answer)?.status {
        200 => Ok(()),
        status => Err(Status::unavailable(format!(
            "the compute host answered a purge with {status}"
        ))),
    }
}

/// A database as Cloudflare shows it.
fn database(id: &str, record: &Database) -> Value {
    json!({
        "uuid": id,
        "name": record.name,
        "version": "production",
        "created_at": rfc3339(record.created_at),
    })
}
