//! Public deployment traffic at a cell Gateway (#98 / B-51, `feature-drafts.md` §4 decisions 14 and 17).
//!
//! A request's Host names a Worker: `{worker_id}.{deployments_domain}`, or any other hostname through its
//! `host/{hostname}` record in Quicksilver; or it names one deployment (previews, below). The Worker's active pointer is
//! read on every request, so activating another deployment changes what is served once Quicksilver has it. Everything it
//! leads to is immutable and cached without invalidation: the live record by deployment ID, path rows (and their absence)
//! by deployment and path, artifacts by SHA-256. A warm asset request makes one Quicksilver read per lookup and no CDN
//! read.
//!
//! - **Previews** (#301). `{deployment_id}.{deployments_domain}`, with an ID of 32 hex digits ([`deploy::is_id`]), serves
//!   that live deployment to anyone who has the ID, while its Worker's active one has `preview_urls` and the same owner. So
//!   a rollback brings back the earlier deployment's setting, and a Worker without an active deployment has no previews.
//!   The previewed record is read on every request and never cached here: a deleted deployment is a 404 once Quicksilver
//!   has the delete. A preview uses its own record's bindings, usually the same D1, KV and queues as the active deployment; Durable
//!   Objects, cron and queue consumers run the active one's code.
//! - **Assets** are served here, never through compute: `path/{id}/{path}` read at the record's `cdn_revision`, then
//!   the artifact from its holders. A published path is the file's name; the request path is its percent-encoding,
//!   decoded once. A path ending in `/` serves its `index.html`.
//! - **The Worker** runs for a `worker_first` route, for a method other than GET or HEAD, and on an asset miss when the
//!   record says so (`Missing::Worker`), through `Workers.Invoke` on a `compute` host of this cell, pinned to the
//!   deployment resolved here. Hosts are tried in rendezvous order of the Worker, so its bundle stays warm on one.
//!   Only a refusal that proves nothing ran moves on to the next host.
//! - **Errors.** Only a missing record or row is a 404. Anything unavailable is a 503 and is never cached.
//!
//! - **WebSockets** (#267, `docs/spec/websockets.md`). An upgrade is a request to the Worker like any other: a GET reaches
//!   it by the rules above. The client's connection goes with it, the Worker passes the request to an object, and that
//!   object's 101 opens the socket. Any other answer is an ordinary response. The Worker checks `Origin`, as on
//!   Cloudflare.
//!
//! Public traffic needs no API key (decision 15), so nothing here waits on `auth/keys` being fresh.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bedrock_lib::cdn::{self, Hash, PathRow};
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::deploy::{self, ASSETS, Deployment, Limit, Missing, asset_path, decode_path};
use bedrock_lib::transport::{Class, Peers, unsent};
use bedrock_lib::volume as pb;
use futures_util::future::BoxFuture;
use lru::LruCache;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use tonic::{Code, Status};

use crate::sockets::Sockets;

/// Megabytes of artifact bytes a Gateway caches by default.
pub const ASSET_CACHE_MB: usize = 256;
/// Live records cached by deployment ID.
const RECORDS: usize = 10_000;
/// Path rows, present or absent, cached by deployment and path.
const ROWS: usize = 100_000;
/// The largest request body passed to a Worker, well under the gRPC message limit.
pub const BODY_LIMIT: usize = 100 << 20;
/// The longest path whose row, or absence, is cached: request paths are the caller's choice.
const CACHED_PATH: usize = 1024;
/// How long one Worker invocation may take, a cold bundle load included.
const INVOKE: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Labels {
    /// `asset`, `not_modified`, `worker`, `socket`, `not_found`, `rejected`, `limit`, `unavailable` or `failed`.
    outcome: &'static str,
}

type Answer = (&'static str, Response);

/// The deployment a request is served from.
struct Resolved {
    worker: String,
    id: String,
    record: Arc<Deployment>,
    /// The deployments namespace's, at which the deployment was live.
    revision: u64,
    /// Whether it is not its Worker's active deployment.
    preview: bool,
}

/// An answer's outcome, kept with the response while [`Sockets::upgrade`] has it.
#[derive(Clone, Copy)]
struct Outcome(&'static str);

/// Artifact bytes by SHA-256, bounded in bytes.
struct Artifacts {
    entries: LruCache<[u8; 32], Bytes>,
    bytes: usize,
    capacity: usize,
}

impl Artifacts {
    fn get(&mut self, sha256: &Hash) -> Option<Bytes> {
        self.entries.get(&sha256.0).cloned()
    }

    /// Keeps `body` unless it is over a sixteenth of the capacity, so one large file cannot flush the rest.
    fn insert(&mut self, sha256: Hash, body: Bytes) {
        if body.len() > self.capacity / 16 || self.entries.contains(&sha256.0) {
            return;
        }
        self.bytes += body.len();
        self.entries.put(sha256.0, body);
        while self.bytes > self.capacity {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                break;
            };
            self.bytes -= evicted.len();
        }
    }
}

/// A cell Gateway's public deployment router.
pub struct Deployments {
    client: Arc<Client>,
    peers: Arc<Peers>,
    /// Lowercase, without a leading dot.
    domain: Option<String>,
    records: Mutex<LruCache<String, Arc<Deployment>>>,
    rows: Mutex<LruCache<(String, String), Option<PathRow>>>,
    artifacts: Mutex<Artifacts>,
    /// A compute table revision whose hosts all failed a request, so the next request fetches a newer one; 0 is none.
    stale: AtomicU64,
    /// Holds the clients' WebSockets.
    sockets: Arc<Sockets>,
    requests: Family<Labels, Counter>,
}

impl Deployments {
    pub fn new(
        admin: &bedrock_lib::admin::Admin,
        client: Arc<Client>,
        peers: Arc<Peers>,
        sockets: Arc<Sockets>,
        domain: Option<&str>,
        cache_mb: usize,
    ) -> Self {
        let requests = Family::default();
        admin.register(
            "gateway_deployment_requests",
            "Public deployment requests by outcome",
            requests.clone(),
        );
        let capacity = |n| NonZeroUsize::new(n).expect("positive");
        Self {
            client,
            peers,
            domain: domain.map(|d| d.trim_start_matches('.').to_ascii_lowercase()),
            records: Mutex::new(LruCache::new(capacity(RECORDS))),
            rows: Mutex::new(LruCache::new(capacity(ROWS))),
            artifacts: Mutex::new(Artifacts {
                entries: LruCache::unbounded(),
                bytes: 0,
                capacity: cache_mb << 20,
            }),
            stale: AtomicU64::new(0),
            sockets,
            requests,
        }
    }

    /// The public listener's routes.
    pub fn router(self: Arc<Self>) -> axum::Router {
        axum::Router::new().fallback(move |request: Request| {
            let this = self.clone();
            async move { this.serve(request).await }
        })
    }

    /// Answers one public request.
    async fn serve(self: &Arc<Self>, request: Request) -> Response {
        let (outcome, response) = match self.answer(request).await {
            Ok(answer) => answer,
            Err(status) => {
                tracing::warn!(%status, "deployment request unavailable");
                (
                    "unavailable",
                    plain(StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
                )
            }
        };
        self.requests.get_or_create(&Labels { outcome }).inc();
        response
    }

    async fn answer(self: &Arc<Self>, request: Request) -> Result<Answer, Status> {
        // Owned before any await: a borrowed request would make this future not `Send`, as its body is not `Sync`.
        let hostname = host_of(&request);
        // Decoded once, for routes and rows alike, so an encoded alias of a route reaches the Worker too.
        let Some(path) = decode_path(request.uri().path()) else {
            return Ok((
                "rejected",
                plain(StatusCode::BAD_REQUEST, "path is not UTF-8"),
            ));
        };
        let readable = matches!(request.method().as_str(), "GET" | "HEAD");
        let head = request.method() == axum::http::Method::HEAD;
        let if_none_match = request
            .headers()
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let Some(resolved) = self.resolve(&hostname).await? else {
            return Ok(not_found());
        };
        let (id, record) = (&resolved.id, &resolved.record);
        let has_worker = record.bundle().is_some();
        let first = record.worker_first.iter().any(|p| route_matches(p, &path));
        if has_worker && (first || !readable) {
            return self.run(resolved, request).await;
        }
        if !readable {
            return Ok((
                "rejected",
                plain(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
            ));
        }
        if let Some(row) = self
            .row(id, &asset_path(&path), record.cdn_revision)
            .await?
        {
            return self.asset(&row, if_none_match.as_deref(), head).await;
        }
        if let Some(fallback) = record.fallback_path() {
            if let Some(row) = self.row(id, fallback, record.cdn_revision).await? {
                return self.asset(&row, if_none_match.as_deref(), head).await;
            }
        } else if record.missing == Missing::Worker as i32 && has_worker {
            return self.run(resolved, request).await;
        }
        Ok(not_found())
    }

    /// The deployment `hostname` serves: the one it names, or its Worker's active one.
    async fn resolve(&self, hostname: &str) -> Result<Option<Resolved>, Status> {
        let worker = match subdomain(hostname, self.domain.as_deref()) {
            Some(id) if deploy::is_id(id) => return self.preview(id).await,
            Some(worker) => Some(worker.to_owned()),
            // An IP literal names no deployment, so a probe by address costs no lookup.
            None if !hostname.starts_with('[')
                && hostname.parse::<std::net::IpAddr>().is_err()
                && deploy::host_key(hostname).is_ok() =>
            {
                deploy::host(&self.client, hostname).await?
            }
            None => None,
        };
        match worker {
            Some(worker) => self.active(worker, 0).await,
            None => Ok(None),
        }
    }

    /// `worker`'s active deployment at `min_revision` or later.
    async fn active(&self, worker: String, min_revision: u64) -> Result<Option<Resolved>, Status> {
        let Some((id, revision)) = deploy::active_at(&self.client, &worker, min_revision).await?
        else {
            return Ok(None);
        };
        let record = self.record(&id, revision).await?;
        Ok(record.map(|record| Resolved {
            worker,
            id,
            record,
            revision,
            preview: false,
        }))
    }

    /// The live deployment `id`, if its Worker's active one has `preview_urls` and the same owner. Not through
    /// [`Self::record`], whose cache would keep a deployment that is deleted later.
    async fn preview(&self, id: &str) -> Result<Option<Resolved>, Status> {
        let Some((record, revision)) = deploy::get_at(&self.client, id, 0).await? else {
            return Ok(None);
        };
        let active = self.active(record.worker_id.clone(), revision).await?;
        let Some(active) =
            active.filter(|a| a.record.preview_urls && a.record.owner == record.owner)
        else {
            return Ok(None);
        };
        // It may have been deleted before this one became active. Deleted is final, so live now is live then too.
        if active.revision > revision
            && deploy::get(&self.client, id, active.revision)
                .await?
                .is_none()
        {
            return Ok(None);
        }
        Ok(Some(Resolved {
            preview: active.id != id,
            id: id.to_owned(),
            record: Arc::new(record),
            ..active
        }))
    }

    /// The live record of `id`, readable from `revision`, where its Worker's active pointer named it.
    async fn record(&self, id: &str, revision: u64) -> Result<Option<Arc<Deployment>>, Status> {
        if let Some(record) = lock(&self.records).get(id) {
            return Ok(Some(record.clone()));
        }
        // A live record changes only to deleted, which is refused while it is active.
        let Some(record) = deploy::get(&self.client, id, revision).await? else {
            return Ok(None);
        };
        let record = Arc::new(record);
        lock(&self.records).put(id.to_owned(), record.clone());
        Ok(Some(record))
    }

    /// `path`'s row in deployment `id`. Every row exists from `cdn_revision` until the deployment is deleted, so an
    /// answer, absence included, holds for as long as the deployment can be served.
    async fn row(
        &self,
        id: &str,
        path: &str,
        cdn_revision: u64,
    ) -> Result<Option<PathRow>, Status> {
        let key = (id.to_owned(), path.to_owned());
        if let Some(row) = lock(&self.rows).get(&key) {
            return Ok(row.clone());
        }
        let row = cdn::get_path(&self.client, ASSETS, id, path, cdn_revision).await?;
        if path.len() <= CACHED_PATH {
            lock(&self.rows).put(key, row.clone());
        }
        Ok(row)
    }

    /// `row`'s asset; for `head`, its headers alone, without reading the artifact.
    async fn asset(
        &self,
        row: &PathRow,
        if_none_match: Option<&str>,
        head: bool,
    ) -> Result<Answer, Status> {
        let etag = etag(row);
        let matched = if_none_match.is_some_and(|v| none_match(v, &etag));
        let headers = |status: StatusCode, body: Body| {
            let mut response = Response::new(body);
            *response.status_mut() = status;
            let h = response.headers_mut();
            if let Ok(etag) = HeaderValue::from_str(&etag) {
                h.insert(header::ETAG, etag);
            }
            // The same URL serves another file once another deployment is active.
            h.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=0, must-revalidate"),
            );
            response
        };
        if matched {
            return Ok((
                "not_modified",
                headers(StatusCode::NOT_MODIFIED, Body::empty()),
            ));
        }
        let cached = lock(&self.artifacts).get(&row.sha256);
        let body = match cached {
            Some(_) if head => Body::empty(),
            Some(body) => Body::from(body),
            None => match if head {
                self.held(row).await?.then(Body::empty)
            } else {
                self.read(row).await?
            } {
                Some(body) => body,
                None => {
                    tracing::error!(sha256 = %row.sha256, "a path row names an artifact S3 does not hold");
                    return Ok((
                        "failed",
                        plain(StatusCode::BAD_GATEWAY, "asset unavailable"),
                    ));
                }
            },
        };
        let mut response = headers(StatusCode::OK, body);
        response
            .headers_mut()
            .insert(header::CONTENT_LENGTH, HeaderValue::from(row.size));
        if let Ok(content_type) = HeaderValue::from_str(&row.content_type) {
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, content_type);
        }
        Ok(("asset", response))
    }

    /// Whether the CDN holds `row`'s artifact, by reading at most its first byte.
    async fn held(&self, row: &PathRow) -> Result<bool, Status> {
        let probe = if row.size == 0 {
            cdn::get_artifact(&self.client, &row.sha256).await?
        } else {
            cdn::get_artifact_range(&self.client, &row.sha256, 0..1).await?
        };
        Ok(probe.is_some())
    }

    /// `row`'s artifact from the CDN. One over [`cdn::BUDGET`] is never held whole or cached here: it is streamed in
    /// ranges of that size, the first read before the answer starts.
    async fn read(&self, row: &PathRow) -> Result<Option<Body>, Status> {
        let (sha256, size) = (row.sha256, row.size);
        if size <= cdn::BUDGET {
            let body = cdn::get_artifact(&self.client, &sha256).await?;
            return Ok(body.map(|body| {
                lock(&self.artifacts).insert(sha256, body.clone());
                Body::from(body)
            }));
        }
        // Boxed as `dyn`, so the handler's `Send` check does not recurse into it (it overflows under madsim).
        let stream: BoxFuture<'_, _> = Box::pin(cdn::get_artifact_stream(
            self.client.clone(),
            sha256,
            size,
            cdn::BUDGET,
        ));
        Ok(stream.await?.map(Body::from_stream))
    }

    /// Runs `resolved`'s Worker, whose object may open a WebSocket if `request` asks for one.
    async fn run(self: &Arc<Self>, resolved: Resolved, request: Request) -> Result<Answer, Status> {
        if !upgrades(&request) {
            return Ok(self.invoke(&resolved, request, None).await?.0);
        }
        // A deployment without an owner reaches no object, but still has a share of its own.
        let mut tenant = match resolved.record.owner.as_str() {
            "" => resolved.worker.clone(),
            owner => owner.to_owned(),
        };
        // So do its previews (#301): whoever opens them cannot take the connections of the active deployments.
        if resolved.preview {
            tenant.insert_str(0, "preview/");
        }
        let this = self.clone();
        let served = self.sockets.upgrade(&tenant, request, |request, socket| {
            // Boxed as `dyn`, as for `read`.
            let served: BoxFuture<'static, Result<(Response, bool), Status>> =
                Box::pin(async move {
                    let served = this.invoke(&resolved, request, Some(socket));
                    let ((outcome, mut response), accepted) = served.await?;
                    response.extensions_mut().insert(Outcome(outcome));
                    Ok((response, accepted))
                });
            served
        });
        Ok(match served.await {
            Ok(response) => {
                let outcome = response.extensions().get::<Outcome>();
                (outcome.map_or("socket", |o| o.0), response)
            }
            Err(status) => {
                let (outcome, code) = match status.code() {
                    Code::InvalidArgument => ("rejected", StatusCode::BAD_REQUEST),
                    Code::ResourceExhausted => ("limit", StatusCode::TOO_MANY_REQUESTS),
                    Code::Internal => ("failed", StatusCode::BAD_GATEWAY),
                    _ => ("unavailable", StatusCode::SERVICE_UNAVAILABLE),
                };
                tracing::warn!(%status, "WebSocket upgrade refused");
                (outcome, plain(code, status.message().to_owned()))
            }
        })
    }

    /// Runs `resolved`'s Worker on a compute host of this cell. Also answers whether an object accepted `socket` and the
    /// client is to get its 101.
    async fn invoke(
        &self,
        resolved: &Resolved,
        request: Request,
        socket: Option<pb::SocketConnection>,
    ) -> Result<(Answer, bool), Status> {
        let (parts, body) = request.into_parts();
        let Ok(body) = axum::body::to_bytes(body, BODY_LIMIT).await else {
            let refused = plain(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
            return Ok((("rejected", refused), false));
        };
        let host = parts
            .headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .unwrap_or_default();
        let target = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let request = pb::WorkerRequest {
            worker: resolved.worker.clone(),
            deployment_id: resolved.id.clone(),
            min_revision: resolved.revision,
            preview: resolved.preview,
            request: Some(pb::HttpRequest {
                method: parts.method.as_str().into(),
                url: format!("http://{host}{target}"),
                headers: parts
                    .headers
                    .iter()
                    .filter_map(|(name, value)| {
                        Some(pb::Header {
                            name: name.as_str().into(),
                            value: value.to_str().ok()?.into(),
                        })
                    })
                    .collect(),
                body: body.to_vec(),
                socket: socket.map(Box::new),
            }),
        };
        let hash = bedrock_lib::placement::hash_of(COMPUTE, "workers", resolved.worker.as_bytes());
        let dispatch = crate::actors::Dispatch::default();
        let mut last = Status::failed_precondition("no healthy compute host in this cell");
        // After every host failed a request, the next one fetches a newer table: a host may have joined. A hint is kept
        // until a fetch succeeds; the newest of concurrent hints wins.
        let hint = self.stale.swap(0, Ordering::Relaxed);
        let mut stale = Some(hint).filter(|r| *r != 0);
        // ponytail: one rendezvous host per Worker per cell takes all its traffic; spread hot Workers over the next
        // hosts once one host's load shows.
        // A cached table may lack a host that joined: only an empty one is fetched again, so a bundle that fails to
        // start costs one launch per host, not two.
        'tables: for _ in 0..2 {
            let table = match self.client.routes(COMPUTE, stale).await {
                Ok(table) => table,
                Err(status) => {
                    self.stale.fetch_max(hint, Ordering::Relaxed);
                    return Err(status);
                }
            };
            stale = Some(table.revision);
            let hosts: Vec<_> = bedrock_lib::relays::sources::readers(
                table.members.values(),
                self.peers.health(),
                hash,
            )
            .into_iter()
            .cloned()
            .collect();
            let tried = !hosts.is_empty();
            for host in hosts {
                let request = request.clone();
                let sent = dispatch
                    .send(self.client.call_member_on(
                        &host,
                        Class::Bulk,
                        INVOKE,
                        |channel| async move {
                            pb::workers_client::WorkersClient::new(channel)
                                .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                                .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                                .invoke(request)
                                .await
                                // A host without `Workers`, of an older version, ran nothing: try the next.
                                .map_err(|status| match status.code() {
                                    Code::Unimplemented => {
                                        Status::failed_precondition(status.message())
                                    }
                                    _ => status,
                                })
                        },
                    ))
                    .await;
                match sent {
                    Ok(reply) => return Ok(worker_reply(reply)),
                    Err(status) if crate::actors::Dispatch::undispatched(&status) => {
                        // A host that is leaving or gone: a later request to it may meet its close (#288). Fetched aside,
                        // since this table still names other hosts.
                        if status.code() == Code::ResourceExhausted || unsent(&status) {
                            self.client.refresh(COMPUTE, table.revision);
                        }
                        last = status;
                    }
                    Err(status) => {
                        last = status;
                        break 'tables;
                    }
                }
            }
            if tried {
                break;
            }
        }
        if let Some(revision) = stale {
            // Anyone who has its ID can open a preview that cannot start (#301): no other request waits for the relay
            // because of it.
            if resolved.preview {
                self.client.refresh(COMPUTE, revision);
            } else {
                self.stale.fetch_max(revision, Ordering::Relaxed);
            }
        }
        let status = dispatch.finish::<()>(Err(last)).unwrap_err();
        tracing::warn!(%status, "worker request failed");
        let answer = match status.code() {
            Code::FailedPrecondition | Code::ResourceExhausted | Code::Unavailable => (
                "unavailable",
                plain(StatusCode::SERVICE_UNAVAILABLE, "no compute host available"),
            ),
            // Deleted since its record was read. For the active deployment this only says that the pointer came from a
            // replica that is behind: its Worker still exists.
            Code::NotFound if resolved.preview => not_found(),
            _ => ("failed", plain(StatusCode::BAD_GATEWAY, "worker failed")),
        };
        Ok((answer, false))
    }
}

/// Whether `request` asks for a WebSocket.
fn upgrades(request: &Request) -> bool {
    let upgrade = request.headers().get_all(header::UPGRADE).iter();
    request.method() == axum::http::Method::GET
        && upgrade
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().eq_ignore_ascii_case("websocket"))
}

/// A host's answer: the Worker's response, or the host's failure after the request may have run. Also answers whether it
/// is an object's 101.
fn worker_reply(reply: pb::WorkerReply) -> (Answer, bool) {
    if reply.code != 0 {
        tracing::warn!(code = reply.code, message = %reply.message, "worker failed");
        if let Some(limit) = Limit::of(reply.code, &reply.message) {
            let status = match limit {
                Limit::Cpu | Limit::Memory => StatusCode::SERVICE_UNAVAILABLE,
                Limit::Wall => StatusCode::GATEWAY_TIMEOUT,
            };
            let refused = plain(status, format!("worker {}", limit.message()));
            return (("limit", refused), false);
        }
        let failed = plain(StatusCode::BAD_GATEWAY, "worker failed");
        return (("failed", failed), false);
    }
    let mut response = reply.response.unwrap_or_default();
    let accepted = response.accepted;
    if accepted {
        // [`Sockets::upgrade`] writes the 101 itself.
        response.status = 200;
    }
    (("worker", http_response(response)), accepted)
}

/// What a Worker or an actor answered, as this Gateway's response. An informational status would leave the client waiting.
pub(crate) fn http_response(answer: pb::HttpResponse) -> Response {
    let mut response = Response::new(Body::from(answer.body));
    *response.status_mut() = StatusCode::from_u16(u16::try_from(answer.status).unwrap_or(0))
        .ok()
        .filter(|status| !status.is_informational())
        .unwrap_or(StatusCode::BAD_GATEWAY);
    for h in answer.headers {
        if let (Ok(name), Ok(value)) = (
            header::HeaderName::from_bytes(h.name.as_bytes()),
            HeaderValue::from_str(&h.value),
        ) {
            response.headers_mut().append(name, value);
        }
    }
    response
}

/// An asset's validator: its bytes and its content type, so a new type with the same bytes is a new response.
pub fn etag(row: &PathRow) -> String {
    let mut validated = row.sha256.0.to_vec();
    validated.extend_from_slice(row.content_type.as_bytes());
    format!("\"{}\"", Hash::of(&validated))
}

fn plain(status: StatusCode, body: impl IntoResponse) -> Response {
    (status, body).into_response()
}

fn not_found() -> Answer {
    ("not_found", plain(StatusCode::NOT_FOUND, "not found"))
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The [`hostname`] a request is for.
pub(crate) fn host_of(request: &Request) -> String {
    let host = request.headers().get(header::HOST);
    let host = host.and_then(|h| h.to_str().ok()).or(request.uri().host());
    hostname(host.unwrap_or_default())
}

/// A Host header's hostname: lowercase, without its port or a trailing dot. An IP literal names no deployment.
pub fn hostname(host: &str) -> String {
    let name = host.split(':').next().unwrap_or_default();
    name.trim_end_matches('.').to_ascii_lowercase()
}

/// The Worker, or the deployment ID ([`deploy::is_id`]), a hostname names directly: the single label before `.{domain}`.
pub fn subdomain<'a>(hostname: &'a str, domain: Option<&str>) -> Option<&'a str> {
    let label = hostname.strip_suffix(domain?)?.strip_suffix('.')?;
    (!label.is_empty() && !label.contains('.')).then_some(label)
}

/// Whether `pattern` from `worker_first` covers `path`: exactly, or as a prefix when it ends in `*`.
pub fn route_matches(pattern: &str, path: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => path.starts_with(prefix),
        None => pattern == path,
    }
}

/// Whether an `If-None-Match` value matches `etag`: `*`, or a listed entity tag by weak comparison (RFC 9110
/// §13.1.2), where a `W/` prefix is ignored. Quoted tags may hold commas; empty list elements are skipped (RFC 9110
/// §5.6.1), and a malformed list, such as tags with no comma between them, matches nothing from there on.
pub fn none_match(value: &str, etag: &str) -> bool {
    if value.trim() == "*" {
        return true;
    }
    let mut rest = skip_separators(value);
    while !rest.is_empty() {
        let tag = rest.strip_prefix("W/").unwrap_or(rest);
        let Some(end) = tag
            .strip_prefix('"')
            .and_then(|t| t.find('"'))
            .map(|i| i + 2)
        else {
            return false;
        };
        let after = tag[end..].trim_start_matches(|c: char| c.is_ascii_whitespace());
        if !after.is_empty() && !after.starts_with(',') {
            return false;
        }
        if &tag[..end] == etag {
            return true;
        }
        rest = skip_separators(after);
    }
    false
}

/// `s` without its leading commas and whitespace: empty list elements.
fn skip_separators(s: &str) -> &str {
    s.trim_start_matches(|c: char| c == ',' || c.is_ascii_whitespace())
}
