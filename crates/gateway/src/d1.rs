//! Cloudflare's D1 HTTP API at a cell Gateway (#203 / S-11b, `statefull/v2.md` §8), on the public listener under the Host
//! `api_host`. Any other Host is deployment traffic ([`crate::deployments`]), whose paths these routes never shadow.
//!
//! | Route under `/client/v4/accounts/{account}/d1/database` | Permission |
//! |---|---|
//! | `POST /{id}/query`, `POST /{id}/raw` | `d1:write`, as SQL can write |
//! | `GET /`, `GET /{id}` | `d1:read` |
//! | `POST /`, `DELETE /{id}` | `d1:write` |
//!
//! - **Admission.** Every request carries an API key (`Authorization: Bearer`), which [`Gateway::admit`] checks before the
//!   body is read. `{account}` must be the key's tenant. Another tenant's database answers 404, like one that does not
//!   exist. The listener is plain HTTP, so keys are readable on the way unless TLS ends in front of it.
//!   A key's `allowed_ips` is checked against the TCP peer, so behind a proxy that hides the client's address it admits
//!   or refuses the proxy, and only the proxy can restrict clients by address.
//! - **Queries** go to the database's actor as a new request: no header of the client's is in it, and its `bedrock-owner`
//!   is the key's tenant.
//! - **Management** writes the `d1/{id}` records through the write API, so it needs `write_token`; without one only
//!   queries are served. That token grants every write `bedrock-api` takes, to a process that faces the public.
//! - **Delete** answers success only once the actor is deleted and the record removed ([`bedrock_lib::d1`]). There is no
//!   grace period and no undelete. After a failure, the same request finishes it.
//! - **Abandoned deletes** (#218). A Gateway with management on looks about once a minute for deletes that began over
//!   five minutes ago and takes their remaining steps, whoever started them. Several doing so at once only repeat work.
//!   `gateway_d1_unfinished_deletes` and `gateway_d1_oldest_unfinished_delete_seconds` count every delete still marked,
//!   on each such Gateway alike.
//!
//! Errors use Cloudflare's v4 envelope; only the per-source limit in front of every public route answers plain text.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::{Extension, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, WriteApi};
use bedrock_lib::d1::{self, Database};
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::deploy::decode_path;
use bedrock_lib::http::{Peer, bearer_token};
use bedrock_lib::ratelimit::RETRY_AFTER_MS;
use bedrock_lib::volume as pb;
use prometheus_client::metrics::gauge::Gauge;
use prost::Message;
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::{Code, Status};

use crate::Gateway;
use crate::deployments::{host_of, http_response};

/// The API-key permission to list and read databases.
pub const READ: &str = "d1:read";
/// The API-key permission to create, delete and query databases.
pub const WRITE: &str = "d1:write";
/// The largest request body.
pub const BODY_LIMIT: usize = 10 << 20;
/// Cloudflare's default and largest page of databases.
const PER_PAGE: usize = 1000;
const MAX_PER_PAGE: usize = 10_000;
/// The mean wait between looks for abandoned deletes.
const SWEEP: Duration = Duration::from_secs(60);
/// A delete that began this long ago is no longer one a request is still working on.
const ABANDONED: Duration = Duration::from_secs(300);
/// The most abandoned deletes one look finishes.
const PER_SWEEP: usize = 16;

/// The D1 API of a cell Gateway.
pub struct Api {
    gateway: Arc<Gateway>,
    host: String,
    /// Where databases are created.
    region: String,
    /// `None` leaves management off.
    writes: Option<WriteApi>,
}

/// Cloudflare's create request. A field this does not know, such as `jurisdiction`, is refused rather than ignored.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    name: String,
    /// Only a hint: a database is created in this Gateway's region.
    #[serde(rename = "primary_location_hint")]
    _hint: Option<String>,
}

#[derive(Deserialize)]
struct List {
    name: Option<String>,
    page: Option<usize>,
    per_page: Option<usize>,
}

impl Api {
    /// The API under the hostname `host`, creating databases in `region`.
    pub fn new(
        gateway: Arc<Gateway>,
        host: String,
        region: String,
        writes: Option<WriteApi>,
    ) -> Self {
        Self {
            gateway,
            host,
            region,
            writes,
        }
    }

    /// `app`, with every request for this API's Host answered here.
    /// With management on, this also starts the task that finishes abandoned deletes.
    pub fn over(self, admin: &Admin, app: axum::Router) -> axum::Router {
        let api = Arc::new(self);
        if api.writes.is_some() {
            let unfinished = Gauge::<i64>::default();
            admin.register(
                "gateway_d1_unfinished_deletes",
                "D1 databases marked deleting",
                unfinished.clone(),
            );
            let oldest = Gauge::<i64>::default();
            admin.register(
                "gateway_d1_oldest_unfinished_delete_seconds",
                "Age of the oldest delete of a D1 database still marked",
                oldest.clone(),
            );
            tokio::spawn(api.clone().sweep(unfinished, oldest));
        }
        app.layer(axum::middleware::from_fn_with_state(api, serve))
    }

    /// Finishes the deletes nobody did, one at a time, so they take one of the Gateway's internal requests at most.
    async fn sweep(self: Arc<Self>, unfinished: Gauge, oldest: Gauge) {
        let Some(writes) = &self.writes else { return };
        let mut after = String::new();
        loop {
            // Jittered, so Gateways started together drift apart.
            let jitter = u64::from_str_radix(&bedrock_lib::uuid()[..8], 16).unwrap_or(0);
            let wait = SWEEP / 2 + Duration::from_millis(jitter % SWEEP.as_millis() as u64);
            tokio::time::sleep(wait).await;
            let (mut pending, revision) = match d1::deleting(&self.gateway.client, 0).await {
                Ok(found) => found,
                Err(status) => {
                    tracing::warn!(%status, "D1 deletes in progress unreadable");
                    continue;
                }
            };
            let now = bedrock_lib::wall_ms();
            // How far away, not how long ago: a mark from a clock far ahead would otherwise wait until it is reached.
            // Neither clock matters for safety, as a purge is admitted by the record alone.
            let age = |began: u64| Duration::from_millis(now.abs_diff(began));
            // By ID, for the rotation below.
            pending.sort_by(|a, b| a.id.cmp(&b.id));
            unfinished.set(pending.len() as i64);
            oldest.set(
                pending
                    .iter()
                    .map(|entry| age(entry.began_ms).as_secs() as i64)
                    .max()
                    .unwrap_or(0),
            );
            pending.retain(|entry| age(entry.began_ms) >= ABANDONED);
            // From the one after the last tried, so deletes that keep failing do not starve the rest.
            let next = pending.partition_point(|entry| entry.id <= after);
            pending.rotate_left(next);
            for d1::Delete { id, .. } in pending.into_iter().take(PER_SWEEP) {
                if let Err(status) = self.finish(writes, &id, revision).await {
                    tracing::warn!(%status, database = %id, "abandoned D1 delete not finished");
                }
                after = id;
            }
        }
    }

    async fn answer(&self, peer: IpAddr, request: Request) -> Result<Response, Status> {
        let (parts, body) = request.into_parts();
        let admit = |account: &str, permission| {
            let key = bearer_token(&parts.headers)
                .ok_or_else(|| Status::unauthenticated("missing API key"))?;
            let tenant = self.gateway.admit(key, peer, permission)?.tenant;
            if tenant != account {
                return Err(Status::permission_denied(
                    "the API key belongs to another account",
                ));
            }
            Ok(tenant)
        };
        let no_route = || Status::not_found("no route for the URI");
        let path = decode_path(parts.uri.path()).ok_or_else(no_route)?;
        let path: Vec<&str> = path.split('/').collect();
        let [
            "",
            "client",
            "v4",
            "accounts",
            account,
            "d1",
            "database",
            route @ ..,
        ] = &path[..]
        else {
            return Err(no_route());
        };
        match (parts.method.as_str(), route, &self.writes) {
            ("POST", [id, action @ ("query" | "raw")], _) => {
                let owner = admit(account, WRITE)?;
                self.query(owner, id, action, body).await
            }
            ("POST", [], Some(writes)) => {
                let owner = admit(account, WRITE)?;
                let Some(body) = read_body(body).await else {
                    return Ok(too_large());
                };
                let create: Create = serde_json::from_slice(&body)
                    .map_err(|e| Status::invalid_argument(format!("invalid request body: {e}")))?;
                let client = &self.gateway.client;
                let (id, record) = d1::create(client, writes, &self.region, &owner, &create.name)
                    .await
                    .map_err(failed)?;
                Ok(success(database(&id, &record), None))
            }
            ("GET", [], Some(_)) => {
                let owner = admit(account, READ)?;
                let Query(list) = Query::try_from_uri(&parts.uri)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?;
                self.list(&owner, list).await
            }
            ("GET", [id], Some(_)) => {
                let owner = admit(account, READ)?;
                let record = self.owned(&owner, id).await?;
                Ok(success(database(id, &record), None))
            }
            ("DELETE", [id], Some(writes)) => {
                let owner = admit(account, WRITE)?;
                self.delete(writes, &owner, id).await
            }
            _ => Err(no_route()),
        }
    }

    /// `owner`'s active database `id`.
    async fn owned(&self, owner: &str, id: &str) -> Result<Database, Status> {
        if d1::key(id).is_err() {
            return Err(no_database());
        }
        let (record, _) = d1::read(&self.gateway.client, id, 0).await?;
        record
            .filter(|record| record.active() && record.owner == owner)
            .ok_or_else(no_database)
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
        self.owned(&owner, id).await?;
        let header = |name: &str, value: String| pb::Header {
            name: name.into(),
            value,
        };
        let request = pb::HttpRequest {
            method: "POST".into(),
            url: format!("/{action}"),
            headers: vec![
                header("content-type", "application/json".into()),
                header(d1::OWNER, owner),
            ],
            body: body.into(),
        };
        Ok(http_response(
            self.route(id, request.encode_to_vec()).await?,
        ))
    }

    async fn list(&self, owner: &str, list: List) -> Result<Response, Status> {
        let (page, per_page) = (list.page.unwrap_or(1), list.per_page.unwrap_or(PER_PAGE));
        if page == 0 || !(1..=MAX_PER_PAGE).contains(&per_page) {
            return Err(Status::invalid_argument(format!(
                "page starts at 1 and per_page is 1 to {MAX_PER_PAGE}"
            )));
        }
        let (mut databases, _) = d1::list(&self.gateway.client, owner, 0).await?;
        databases.retain(|(_, record)| list.name.as_ref().is_none_or(|name| record.name == *name));
        let shown: Vec<_> = databases
            .iter()
            .skip((page - 1).saturating_mul(per_page))
            .take(per_page)
            .map(|(id, record)| database(id, record))
            .collect();
        let info = json!({
            "page": page,
            "per_page": per_page,
            "count": shown.len(),
            "total_count": databases.len(),
        });
        Ok(success(shown.into(), Some(info)))
    }

    async fn delete(&self, writes: &WriteApi, owner: &str, id: &str) -> Result<Response, Status> {
        let revision = d1::delete(&self.gateway.client, writes, owner, id)
            .await
            .map_err(failed)?
            .ok_or_else(no_database)?;
        self.finish(writes, id, revision).await?;
        Ok(success(Value::Null, None))
    }

    /// The steps of a delete after the mark, which is readable from `revision`. Each is safe to repeat.
    async fn finish(&self, writes: &WriteApi, id: &str, revision: u64) -> Result<(), Status> {
        let purged = self.route(id, d1::purge_event(revision)).await?;
        // A host from before purges refuses the event as a query.
        if purged.status != 200 {
            return Err(Status::unavailable(format!(
                "the compute host answered a purge with {}",
                purged.status
            )));
        }
        d1::remove(&self.gateway.client, writes, id)
            .await
            .map_err(failed)
    }

    /// Sends `payload` to database `id`'s actor and returns its answer.
    async fn route(&self, id: &str, payload: Vec<u8>) -> Result<pb::HttpResponse, Status> {
        let router = self.gateway.router.as_ref();
        let router = router.ok_or_else(|| Status::unimplemented("no actor routing"))?;
        let answer = router.route(d1::actor(id), payload).await;
        self.gateway
            .count(COMPUTE, if answer.is_ok() { "served" } else { "failed" });
        pb::HttpResponse::decode(answer?.as_slice())
            .map_err(|e| Status::internal(format!("the database answered no HTTP response: {e}")))
    }
}

async fn serve(
    State(api): State<Arc<Api>>,
    Extension(Peer(peer)): Extension<Peer>,
    request: Request,
    next: Next,
) -> Response {
    if host_of(&request) != api.host {
        return next.run(request).await;
    }
    api.answer(peer.ip(), request).await.unwrap_or_else(refused)
}

/// The whole body, or `None` over [`BODY_LIMIT`].
async fn read_body(body: Body) -> Option<axum::body::Bytes> {
    axum::body::to_bytes(body, BODY_LIMIT).await.ok()
}

fn no_database() -> Status {
    Status::not_found("database not found")
}

fn failed(error: cdn::Error) -> Status {
    match error {
        cdn::Error::Invalid(reason) => Status::invalid_argument(reason),
        // Answered 429 with its reason, unlike an outage.
        cdn::Error::Unavailable(reason) if reason == d1::FULL => Status::resource_exhausted(reason),
        error => Status::unavailable(error.to_string()),
    }
}

/// A database as Cloudflare shows it.
fn database(id: &str, record: &Database) -> Value {
    let created_at = UNIX_EPOCH + Duration::from_millis(record.created_at);
    json!({
        "uuid": id,
        "name": record.name,
        "version": "production",
        "created_at": humantime::format_rfc3339_millis(created_at).to_string(),
    })
}

/// Cloudflare's v4 envelope of a result.
fn success(result: Value, info: Option<Value>) -> Response {
    let mut body = json!({ "success": true, "errors": [], "messages": [], "result": result });
    if let Some(info) = info {
        body["result_info"] = info;
    }
    envelope(StatusCode::OK, &body)
}

/// Cloudflare's v4 envelope of an error, with Cloudflare's `code`.
fn error(status: StatusCode, code: u32, message: &str) -> Response {
    let body = json!({
        "success": false,
        "errors": [{ "code": code, "message": message }],
        "messages": [],
        "result": null,
    });
    envelope(status, &body)
}

fn envelope(status: StatusCode, body: &Value) -> Response {
    let headers = [(header::CONTENT_TYPE, "application/json")];
    (status, headers, body.to_string()).into_response()
}

fn too_large() -> Response {
    error(
        StatusCode::PAYLOAD_TOO_LARGE,
        7400,
        "the request body is too large",
    )
}

/// What stopped a request. What failed inside the platform is logged, not shown.
fn refused(status: Status) -> Response {
    let (http, code) = match status.code() {
        Code::InvalidArgument => (StatusCode::BAD_REQUEST, 7400),
        Code::Unauthenticated => (StatusCode::UNAUTHORIZED, 10000),
        Code::PermissionDenied => (StatusCode::FORBIDDEN, 10000),
        Code::NotFound => (StatusCode::NOT_FOUND, 7404),
        Code::ResourceExhausted => (StatusCode::TOO_MANY_REQUESTS, 10000),
        Code::DataLoss | Code::Internal => (StatusCode::INTERNAL_SERVER_ERROR, 7500),
        _ => (StatusCode::SERVICE_UNAVAILABLE, 7500),
    };
    let mut response = if http.is_server_error() {
        tracing::warn!(%status, "D1 API request failed");
        error(
            http,
            code,
            "D1 is unavailable; a request that was already sent may still have run",
        )
    } else {
        error(http, code, status.message())
    };
    let wait = status.metadata().get(RETRY_AFTER_MS);
    if let Some(ms) = wait.and_then(|ms| ms.to_str().ok()?.parse::<u64>().ok()) {
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, ms.div_ceil(1000).into());
    }
    if http == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            header::HeaderValue::from_static("Bearer"),
        );
    }
    response
}
