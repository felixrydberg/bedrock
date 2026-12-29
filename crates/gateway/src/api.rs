//! The management and data APIs of a cell Gateway, under the Cloudflare paths, on the public listener under the Host
//! `api_host`: D1 ([`crate::d1`]), Queues ([`crate::queues`]), Workflows ([`crate::workflows`]) and
//! `DELETE workers/durable_objects/namespaces/{id}` with permission `workers:write` ([`crate::namespaces`], #245). Any
//! other Host is deployment traffic ([`crate::deployments`]), whose paths these routes never shadow.
//!
//! - **Admission.** Every request carries an API key (`Authorization: Bearer`), which [`Gateway::admit`] checks before the
//!   body is read. `{account}` must be the key's tenant. Another tenant's database, queue or workflow answers 404, like
//!   one that does not exist. The listener is plain HTTP, so keys are readable on the way unless TLS ends in front of it.
//!   A key's `allowed_ips` is checked against the TCP peer, so behind a proxy that hides the client's address it admits
//!   or refuses the proxy, and only the proxy can restrict clients by address.
//! - **Management** writes the records ([`bedrock_lib::records`]) through the write API, so it needs `write_token`;
//!   without one only D1 queries and Workflows ([`crate::workflows`]) are served. That token grants every write
//!   `bedrock-api` takes, to a process that faces the public.
//! - **Delete** of a database or queue deletes the actor, then removes the record, and answers success once both are done. Both run even if the
//!   client disconnects. There is no grace period and no undelete. A delete that is not confirmed leaves the record
//!   listed and its name taken, and repeating it finishes it.
//!
//! Errors use Cloudflare's v4 envelope; only the per-source limit in front of every public route answers plain text.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use axum::body::{Body, Bytes};
use axum::extract::{Extension, Query, Request, State};
use axum::http::{StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use bedrock_lib::cdn::{self, WriteApi};
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::deploy::decode_path;
use bedrock_lib::http::{Peer, bearer_token};
use bedrock_lib::ratelimit::RETRY_AFTER_MS;
use bedrock_lib::records::{self, Record};
use bedrock_lib::volume as pb;
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::{Code, Status};

use crate::Gateway;
use crate::deployments::host_of;
use crate::namespaces;

/// The largest request body.
pub const BODY_LIMIT: usize = 10 << 20;
/// Cloudflare's default and largest page.
const PER_PAGE: usize = 1000;
const MAX_PER_PAGE: usize = 10_000;

/// The APIs of a cell Gateway.
pub struct Api {
    pub(crate) gateway: Arc<Gateway>,
    host: String,
    /// Where databases and queues are created.
    pub(crate) region: String,
    /// `None` leaves management off.
    pub(crate) writes: Option<WriteApi>,
}

#[derive(Deserialize)]
struct List {
    name: Option<String>,
    page: Option<usize>,
    per_page: Option<usize>,
}

/// The key check of one request, for the permission its route needs: the tenant, who is `{account}`.
pub(crate) type Admit<'a> = dyn Fn(&str) -> Result<String, Status> + Send + Sync + 'a;

impl Api {
    /// The APIs under the hostname `host`, creating in `region`.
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
    pub fn over(self, app: axum::Router) -> axum::Router {
        app.layer(axum::middleware::from_fn_with_state(Arc::new(self), serve))
    }

    async fn answer(self: &Arc<Self>, peer: IpAddr, request: Request) -> Response {
        let (parts, body) = request.into_parts();
        let path = decode_path(parts.uri.path()).unwrap_or_default();
        let path: Vec<&str> = path.split('/').collect();
        let no_route = || Status::not_found("no route for the URI");
        let ["", "client", "v4", "accounts", account, product @ ..] = &path[..] else {
            return refused("the API", no_route());
        };
        let admit = |permission: &str| {
            let key = bearer_token(&parts.headers)
                .ok_or_else(|| Status::unauthenticated("missing API key"))?;
            let tenant = self.gateway.admit(key, peer, permission)?.tenant;
            if tenant != *account {
                return Err(Status::permission_denied(
                    "the API key belongs to another account",
                ));
            }
            Ok(tenant)
        };
        let method = parts.method.as_str();
        let (name, answer) = match product {
            ["d1", "database", route @ ..] => {
                ("D1", self.d1(method, route, &parts.uri, body, &admit).await)
            }
            ["queues", route @ ..] => (
                "Queues",
                self.queues(method, route, &parts.uri, body, &admit).await,
            ),
            ["workflows", route @ ..] => (
                "Workflows",
                self.workflows(method, route, &parts.uri, body, &admit)
                    .await,
            ),
            ["workers", "durable_objects", "namespaces", id]
                if method == "DELETE" && self.writes.is_some() =>
            {
                let deleted = async {
                    let owner = admit(namespaces::WRITE)?;
                    namespaces::delete(self, owner, id).await?;
                    Ok(success(Value::Null, None))
                };
                ("Durable Objects", deleted.await)
            }
            _ => ("the API", Err(no_route())),
        };
        answer.unwrap_or_else(|status| refused(name, status))
    }

    /// `owner`'s record `id` and the revision it was read at.
    pub(crate) async fn owned<R: Record>(&self, owner: &str, id: &str) -> Result<(R, u64), Status> {
        let missing = || Status::not_found(format!("{} not found", R::KIND));
        if records::key::<R>(id).is_err() {
            return Err(missing());
        }
        let (record, revision) = records::read::<R>(&self.gateway.client, id, 0).await?;
        record
            .filter(|record| record.owner() == owner)
            .map(|record| (record, revision))
            .ok_or_else(missing)
    }

    /// A page of `owner`'s records, those of one `name` if the query names one.
    pub(crate) async fn list<R: Record>(
        &self,
        owner: &str,
        uri: &Uri,
        show: fn(&str, &R) -> Value,
    ) -> Result<Response, Status> {
        let Query(list) = Query::<List>::try_from_uri(uri)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let (page, per_page) = (list.page.unwrap_or(1), list.per_page.unwrap_or(PER_PAGE));
        if page == 0 || !(1..=MAX_PER_PAGE).contains(&per_page) {
            return Err(Status::invalid_argument(format!(
                "page starts at 1 and per_page is 1 to {MAX_PER_PAGE}"
            )));
        }
        let (mut found, _) = records::list::<R>(&self.gateway.client, owner, 0).await?;
        found.retain(|(_, r)| list.name.as_ref().is_none_or(|name| r.name() == name));
        let shown: Vec<_> = found
            .iter()
            .skip((page - 1).saturating_mul(per_page))
            .take(per_page)
            .map(|(id, record)| show(id, record))
            .collect();
        let info = json!({
            "page": page,
            "per_page": per_page,
            "count": shown.len(),
            "total_count": found.len(),
        });
        Ok(success(shown.into(), Some(info)))
    }

    /// Deletes record `id`: its `actor` with `purge`, whose answer `purged` checks, then the record. Both are safe to
    /// repeat. The order matters: a record removed first would leave an actor nobody can name.
    pub(crate) async fn delete<R: Record>(
        self: &Arc<Self>,
        owner: String,
        id: &str,
        actor: pb::Actor,
        purge: Vec<u8>,
        purged: fn(&[u8]) -> Result<(), Status>,
    ) -> Result<Response, Status> {
        let (api, id) = (self.clone(), id.to_owned());
        let finish = async move {
            let writes = api.writes.as_ref();
            let writes = writes.ok_or_else(|| Status::unimplemented("management is off"))?;
            purged(&api.route(actor, purge, owner, "").await?)?;
            records::remove::<R>(writes, &id).await.map_err(failed)
        };
        // Its own task: a client that disconnects does not stop it between the two steps.
        bedrock_lib::ray::spawn(finish)
            .await
            .map_err(|e| Status::internal(format!("the delete stopped: {e}")))??;
        Ok(success(Value::Null, None))
    }

    /// Sends `payload` to `actor` as `owner`'s, with `rpc` as its method, and returns its answer.
    pub(crate) async fn route(
        &self,
        actor: pb::Actor,
        payload: Vec<u8>,
        owner: String,
        rpc: &str,
    ) -> Result<Vec<u8>, Status> {
        let router = self.gateway.router.as_ref();
        let router = router.ok_or_else(|| Status::unimplemented("no actor routing"))?;
        let request = pb::InvokeRequest {
            actor: Some(actor),
            payload,
            owner,
            rpc: rpc.into(),
            ..Default::default()
        };
        let answer = router.route(request).await;
        self.gateway
            .count(COMPUTE, if answer.is_ok() { "served" } else { "failed" });
        answer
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
    api.answer(peer.ip(), request).await
}

/// The whole body, or `None` over [`BODY_LIMIT`].
pub(crate) async fn read_body(body: Body) -> Option<Bytes> {
    axum::body::to_bytes(body, BODY_LIMIT).await.ok()
}

/// A request body that is JSON of `T`.
pub(crate) fn parse<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, Status> {
    serde_json::from_slice(body)
        .map_err(|e| Status::invalid_argument(format!("invalid request body: {e}")))
}

pub(crate) fn failed(error: cdn::Error) -> Status {
    match error {
        cdn::Error::Invalid(reason) => Status::invalid_argument(reason),
        error => Status::unavailable(error.to_string()),
    }
}

pub(crate) fn rfc3339(ms: u64) -> String {
    humantime::format_rfc3339_millis(UNIX_EPOCH + Duration::from_millis(ms)).to_string()
}

/// Cloudflare's v4 envelope of a result.
pub(crate) fn success(result: Value, info: Option<Value>) -> Response {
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

pub(crate) fn too_large() -> Response {
    error(
        StatusCode::PAYLOAD_TOO_LARGE,
        7400,
        "the request body is too large",
    )
}

/// What stopped a request. What failed inside the platform is logged, not shown.
fn refused(name: &str, status: Status) -> Response {
    let (http, code) = match status.code() {
        Code::InvalidArgument => (StatusCode::BAD_REQUEST, 7400),
        Code::Unauthenticated => (StatusCode::UNAUTHORIZED, 10000),
        Code::PermissionDenied => (StatusCode::FORBIDDEN, 10000),
        Code::NotFound => (StatusCode::NOT_FOUND, 7404),
        Code::AlreadyExists => (StatusCode::CONFLICT, 10000),
        Code::ResourceExhausted => (StatusCode::TOO_MANY_REQUESTS, 10000),
        Code::DataLoss | Code::Internal => (StatusCode::INTERNAL_SERVER_ERROR, 7500),
        _ => (StatusCode::SERVICE_UNAVAILABLE, 7500),
    };
    let mut response = if http.is_server_error() {
        tracing::warn!(%status, "{name} API request failed");
        error(
            http,
            code,
            &format!("{name} is unavailable; a request that was already sent may still have run"),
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
