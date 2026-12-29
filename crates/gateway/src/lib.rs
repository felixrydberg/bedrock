//! `bedrock-gateway` (#89 / B-57 and #140 / B-57b, §4 decision 15): routing between cells on an internal mTLS listener,
//! and the public entry point on a listener of its own.
//!
//! The Gateway subscribes to a relay like any other process, and its role follows the tier in that relay's `Welcome`:
//! - **Cell tier:** a member of its cell (`gateway.{cell}`). It serves forwarded reads for its own cell only, from the
//!   cell's holders through the shared client, and turns away requests for any other cell (`docs/spec/cells.tla`).
//! - **DC or region tier:** it picks the cell. It learns the cells below it from `Relay.Cells` ([`cells::Cells`]),
//!   resolves the cell's Gateways with `Relay.Routes("gateway")` at that cell's relays and forwards to one of them.
//!
//! Reads inside a cell never pass a Gateway: the shared client reads holders directly, and sends a read of another
//! cell to the target DC's or region's Gateways ([`bedrock_lib::client::Client::get_in`]).
//!
//! The public listener (`public_listen`, plain HTTP) has its own connection limit, so a public flood cannot starve the
//! internal listener. Public deployment traffic needs no API key: a cell Gateway serves a deployment's assets and
//! forwards to its Worker ([`deployments`], #98 / B-51, decision 17); an upper-tier Gateway answers 404. Requests for
//! `api_host` do need one: they are Cloudflare's D1 API ([`d1`], #203 / S-11b; [`queues`], #264; [`workflows`], #294).
//!
//! **Freshness.** A cell Gateway follows `auth/keys` and asks its relays every 5 seconds how current the writer's head
//! is ([`bedrock_lib::relays::fresh`], `docs/spec/freshness.tla`). Without a proof younger than 30 seconds whose head
//! it has applied, it reports itself not fresh (`gateway_fresh` 0), and [`Gateway::fresh`] fails closed for callers that
//! need it, such as [`Gateway::check`].
//!
//! **API keys** (#90 / B-42). The cell Gateway keeps `auth/keys` in local durable storage (`data_dir/auth`) and is not
//! ready until it has caught up. [`Gateway::check`] rejects a malformed key without a lookup, fails closed while not
//! fresh, and evaluates the key's record ([`bedrock_lib::auth`]) locally: status, expiry, allowed addresses and
//! permission. A restart keeps the copy but not the proof, so a restarted Gateway rejects keys until a new proof arrives.
//!
//! **Rate limits** (#102 / B-56). [`Gateway::admit`] checks a key and then limits its tenant under the `gateway`
//! entries of `rate_limits`, answering `RESOURCE_EXHAUSTED` with `retry-after-ms`; the internal listener's own limit
//! answers the same code without one. Only the APIs under `api_host` take keys, so without `api_host` a `gateway` policy would limit
//! nothing and the config refuses one.
//! Every public request, keyed or not, is first limited by source under the `gateway-public` entries: the TCP peer's
//! address, or its /64 for IPv6, answering 429 with `Retry-After`. Behind a proxy that hides the client's address,
//! every caller shares the proxy's bucket, so leave `gateway-public` unset there.
//!
//! **Ray IDs** (#253, [`bedrock_lib::ray`]). Every response to a public request, an error or a 429 too, carries
//! `x-bedrock-ray`: a new ID and this Gateway's DC, `{32 hex}-{dc}`. Only malformed HTTP, which reaches no handler, is
//! answered without one. A Worker sees the header on its request. Neither the client nor the Worker can choose it. The
//! request's log lines, here and on Compute, carry it as `request{ray=…}`. Compute logs a line for each request at debug,
//! which `RUST_LOG=info,bedrock_compute=debug` shows; without the `info`, it has no ID.
//!
//! Actor requests (`Actors.Invoke`, #116 / S-08) are routed by [`actors::Router`] at the cell Gateway they enter and
//! forwarded through the upper tiers like reads.

// Proving the API's handler futures `Send` under madsim passes the default of 128.
#![recursion_limit = "256"]

pub mod actors;
pub mod api;
pub mod cells;
pub mod d1;
pub mod deployments;
pub mod namespaces;
pub mod queues;
pub mod sockets;
pub mod workflows;

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::actors::Kind;
use bedrock_lib::client::{
    CELL_HEADER, Client, Location, TIMEOUT, event_timeout, target_of, targeted,
};
use bedrock_lib::datasets::capabilities::{AUTH, CDN, COMPUTE, GATEWAY, SERVICES};
use bedrock_lib::membership;
use bedrock_lib::node::{self, ConfigError, NodeConfig};
use bedrock_lib::replication::pb;
use bedrock_lib::storage::StorageEngine;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use serde::Deserialize;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

/// Requests the internal listener serves at once by default.
pub const INTERNAL_LIMIT: usize = 1024;
/// Connections the public listener holds open at once by default.
pub const PUBLIC_LIMIT: usize = 4096;
/// How long a public connection may stay open, so idle ones cannot hold the listener's limit.
pub const PUBLIC_LIFETIME: Duration = Duration::from_secs(60);
/// The service name of this binary's `rate_limits`.
pub const SERVICE: &str = "gateway";
/// The service name of this binary's per-source limits on the public listener.
pub const PUBLIC_SERVICE: &str = "gateway-public";
/// The namespace a cell Gateway proves fresh: the API keys it checks (decision 15).
pub const KEYS: &str = "keys";
const RETRY: Duration = Duration::from_secs(1);
const WELCOME: Duration = Duration::from_secs(5);

/// Not `Debug`: `write_token` is a credential.
#[derive(Clone, Deserialize)]
pub struct GatewayConfig {
    /// `listen` is the internal mTLS listener.
    #[serde(flatten)]
    pub node: NodeConfig,
    /// Relays of this Gateway's tier, tried in order: cell relays for a cell Gateway, DC or region relays above.
    pub relays: Vec<String>,
    /// Requests the internal listener serves at once, at least 2, at most half of them D1 events; more are refused with
    /// `RESOURCE_EXHAUSTED`. Its own limit, so the public listener cannot starve internal reads.
    #[serde(default = "internal_limit")]
    pub internal_limit: usize,
    /// The public listener, plain HTTP.
    pub public_listen: SocketAddr,
    /// Connections the public listener holds open at once; more are closed on accept. Each closes after
    /// [`PUBLIC_LIFETIME`].
    #[serde(default = "public_limit")]
    pub public_limit: usize,
    /// Request rate limits for the public listener (#102 / B-56): `gateway-public` / [`PUBLIC_SERVICE`], scoped by
    /// source IP, and with `api_host` also `gateway` / [`SERVICE`], scoped by the API key's tenant.
    #[serde(default)]
    pub rate_limits: Vec<bedrock_lib::ratelimit::Policy>,
    /// Actor locations a cell Gateway caches.
    #[serde(default = "actor_cache")]
    pub actor_cache: usize,
    /// Limits for live WebSocket transport and callbacks.
    #[serde(default)]
    pub sockets: bedrock_lib::websockets::Limits,
    /// A Host `{worker_id}.{deployments_domain}` names its Worker directly, `{deployment_id}.{deployments_domain}` one
    /// deployment (#301); any other Host is looked up in its `host/{hostname}` record (#98 / B-51).
    #[serde(default)]
    pub deployments_domain: Option<String>,
    /// Megabytes of deployment assets a cell Gateway caches in memory.
    #[serde(default = "asset_cache_mb")]
    pub asset_cache_mb: usize,
    /// The Host under which a cell Gateway's public listener serves Cloudflare's D1 API ([`d1`]); without it, none does.
    /// It hides a deployment of the same hostname.
    #[serde(default)]
    pub api_host: Option<String>,
    /// The write API's addresses, tried in turn; required with `write_token`.
    #[serde(default)]
    pub api: Vec<String>,
    /// The write API's bearer token, which grants every write. It turns on creating, listing and deleting databases.
    #[serde(default)]
    pub write_token: Option<String>,
}

impl GatewayConfig {
    /// Checks `api_host`, `api`, `write_token` and `rate_limits` against each other.
    fn validate_api(&self) -> Result<(), String> {
        let host = self.api_host.as_deref().map(deployments::hostname);
        if host.as_ref().is_some_and(String::is_empty) {
            return Err("api_host must name a host".into());
        }
        if let Some(token) = &self.write_token
            && (host.is_none() || self.api.is_empty() || token.is_empty())
        {
            return Err("write_token must not be empty, and needs api_host and api".into());
        }
        let services: &[&str] = match host {
            Some(_) => &[PUBLIC_SERVICE, SERVICE],
            None => &[PUBLIC_SERVICE],
        };
        bedrock_lib::ratelimit::validate(&self.rate_limits, services)?;
        validate_sources(&self.rate_limits)
    }
}

fn asset_cache_mb() -> usize {
    deployments::ASSET_CACHE_MB
}

fn internal_limit() -> usize {
    INTERNAL_LIMIT
}

fn public_limit() -> usize {
    PUBLIC_LIMIT
}

fn actor_cache() -> usize {
    actors::CACHE
}

impl AsRef<NodeConfig> for GatewayConfig {
    fn as_ref(&self) -> &NodeConfig {
        &self.node
    }
}

/// What the Gateway does, from its relay's tier.
pub enum Role {
    /// Serves its own cell.
    Cell(String),
    /// Picks a cell below a DC or region relay.
    Upper(cells::Cells),
}

impl Role {
    fn label(&self) -> &'static str {
        match self {
            Role::Cell(_) => "cell",
            Role::Upper(cells) if cells.tier() == 2 => "dc",
            Role::Upper(_) => "region",
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct Labels {
    role: &'static str,
    /// One of [`SERVICES`], or "invalid".
    service: &'static str,
    outcome: &'static str,
}

/// The internal listener's `Reads` and `Actors` services.
pub struct Gateway {
    role: Role,
    client: Arc<Client>,
    limit: Semaphore,
    /// The part of `limit` D1 events may hold: one may wait 45 s where others wait 5 s, so without it slow queries could
    /// refuse every other request.
    d1: Semaphore,
    requests: Family<Labels, Counter>,
    /// A cell Gateway's actor routing.
    router: Option<Arc<actors::Router>>,
    sockets: Option<Arc<sockets::Sockets>>,
    /// A cell Gateway's proofs of `auth/keys`, and its copy.
    keys: Option<(bedrock_lib::relays::client::Proven, Arc<dyn StorageEngine>)>,
    /// Per-tenant request rates.
    limits: Option<bedrock_lib::ratelimit::Limiter>,
}

impl Gateway {
    pub fn new(
        admin: &bedrock_lib::admin::Admin,
        role: Role,
        client: Arc<Client>,
        limit: usize,
    ) -> Self {
        let requests = Family::default();
        admin.register(
            "gateway_requests",
            "Forwarded reads by role, service and outcome",
            requests.clone(),
        );
        Self {
            role,
            client,
            limit: Semaphore::new(limit),
            d1: Semaphore::new(limit / 2),
            requests,
            router: None,
            sockets: None,
            keys: None,
            limits: None,
        }
    }

    /// Checks keys against `keys`, the copy of `auth/keys` the relay session follows, while `proven` shows it current.
    pub fn with_keys(
        mut self,
        proven: bedrock_lib::relays::client::Proven,
        keys: Arc<dyn StorageEngine>,
    ) -> Self {
        self.keys = Some((proven, keys));
        self
    }

    /// Fails closed unless this is a cell Gateway whose `auth/keys` is proven current within 30 seconds (decision 15).
    pub fn fresh(&self) -> Result<(), Status> {
        if self.keys.as_ref().is_some_and(|(p, _)| p.fresh(AUTH, KEYS)) {
            Ok(())
        } else {
            Err(Status::unavailable(
                "gateway has no proof of currency from the last 30 seconds",
            ))
        }
    }

    /// Admits `key` for `permission` from `peer`, returning its record, whose tenant goes on with the request. A revoked
    /// key is rejected once the revocation is applied, and every key once the copy has gone 30 seconds unproven.
    pub fn check(
        &self,
        key: &str,
        peer: IpAddr,
        permission: &str,
    ) -> Result<bedrock_lib::auth::ApiKey, Status> {
        use bedrock_lib::auth::{self, Rejected};
        if !auth::well_formed(key) {
            return Err(Status::unauthenticated("malformed API key"));
        }
        self.fresh()?;
        let (_, keys) = self.keys.as_ref().expect("fresh only with keys");
        auth::check(&**keys, key, peer, permission, bedrock_lib::wall_ms()).map_err(|rejected| {
            match rejected {
                Rejected::Malformed | Rejected::Unknown | Rejected::Revoked | Rejected::Expired => {
                    Status::unauthenticated("invalid API key")
                }
                Rejected::Address | Rejected::Permission => {
                    Status::permission_denied("API key not allowed")
                }
                Rejected::Storage(error) => {
                    Status::unavailable(format!("auth/keys unreadable: {error}"))
                }
            }
        })
    }

    /// Limits each tenant [`Gateway::admit`] admits.
    pub fn with_rate_limits(mut self, limits: bedrock_lib::ratelimit::Limiter) -> Self {
        self.limits = Some(limits);
        self
    }

    /// [`Gateway::check`]s `key`, then counts the request against its tenant's rate limit. Only an admitted key reaches
    /// the limiter, and its tenant comes from the record, so a caller can neither drain nor create another's scope.
    pub fn admit(
        &self,
        key: &str,
        peer: IpAddr,
        permission: &str,
    ) -> Result<bedrock_lib::auth::ApiKey, Status> {
        let record = self.check(key, peer, permission)?;
        self.limit(&record.tenant)?;
        Ok(record)
    }

    fn limit(&self, tenant: &str) -> Result<(), Status> {
        match &self.limits {
            Some(limits) => limits.check(tenant).map_err(|limited| limited.status()),
            None => Ok(()),
        }
    }

    /// Routes actor requests that enter or reach this cell Gateway.
    pub fn with_actors(mut self, router: actors::Router) -> Self {
        self.router = Some(Arc::new(router));
        self
    }

    /// Holds the WebSockets of the public listener's clients.
    pub fn sockets(&self) -> Option<Arc<sockets::Sockets>> {
        self.sockets.clone()
    }

    fn count(&self, service: &str, outcome: &'static str) {
        let service = SERVICES
            .iter()
            .copied()
            .find(|s| *s == service)
            .unwrap_or("invalid");
        self.requests
            .get_or_create(&Labels {
                role: self.role.label(),
                service,
                outcome,
            })
            .inc();
    }

    /// Admits a forwarded request, whose next hop is bounded by `timeout`: under the limit, for a known service, and at a cell Gateway for its own cell.
    async fn serve<M, T, Local, LocalFut, Forward, ForwardFut>(
        &self,
        request: Request<M>,
        timeout: Duration,
        local: Local,
        forward: Forward,
    ) -> Result<Response<T>, Status>
    where
        M: Clone,
        Local: FnOnce(String, M) -> LocalFut,
        LocalFut: Future<Output = Result<T, Status>>,
        Forward: Fn(tonic::transport::Channel, Request<M>) -> ForwardFut,
        ForwardFut: Future<Output = Result<Response<T>, Status>>,
    {
        let (service, cell) = target_of(&request)?;
        let Ok(_permit) = self.limit.try_acquire() else {
            self.count(&service, "limited");
            return Err(Status::resource_exhausted("internal listener at its limit"));
        };
        if !SERVICES.contains(&service.as_str()) {
            self.count(&service, "rejected");
            return Err(Status::invalid_argument("unknown service"));
        }
        let message = request.into_inner();
        let result = match &self.role {
            Role::Cell(own) if *own != cell => {
                self.count(&service, "rejected");
                return Err(Status::failed_precondition(format!(
                    "this Gateway serves cell {own}, not {cell}"
                )));
            }
            Role::Cell(_) => local(service.clone(), message).await,
            Role::Upper(cells) => {
                cells
                    .forward(&cell, timeout, |channel| {
                        let request = targeted(message.clone(), &service, &cell);
                        let forward = &forward;
                        async move { forward(channel, request?).await }
                    })
                    .await
            }
        };
        self.count(&service, if result.is_ok() { "served" } else { "failed" });
        result.map(Response::new)
    }
}

#[tonic::async_trait]
impl pb::reads_server::Reads for Gateway {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetReply>, Status> {
        let client = self.client.clone();
        self.serve(
            request,
            TIMEOUT,
            |service, r: pb::GetRequest| async move {
                let found = client
                    .get(&service, &r.dataset, &r.namespace, &r.key, r.min_revision)
                    .await?;
                Ok(pb::GetReply {
                    revision: found.revision,
                    value: found.value,
                })
            },
            |channel, request| async move {
                pb::reads_client::ReadsClient::new(channel)
                    .get(request)
                    .await
            },
        )
        .await
    }

    /// The whole cell's page: the cell Gateway merges its ranges, so `range_start` and `range_end` are ignored.
    async fn list(
        &self,
        request: Request<pb::ListRequest>,
    ) -> Result<Response<pb::ListReply>, Status> {
        let client = self.client.clone();
        self.serve(
            request,
            TIMEOUT,
            |service, r: pb::ListRequest| async move {
                let page = client
                    .list(
                        &service,
                        &r.dataset,
                        &r.namespace,
                        &r.prefix,
                        &r.start_after,
                        r.limit,
                        r.min_revision,
                    )
                    .await?;
                Ok(pb::ListReply {
                    revision: page.revision,
                    more: page.more,
                    entries: page
                        .entries
                        .into_iter()
                        .map(|(key, value)| pb::StateEntry { key, value })
                        .collect(),
                })
            },
            |channel, request| async move {
                pb::reads_client::ReadsClient::new(channel)
                    .list(request)
                    .await
            },
        )
        .await
    }
}

/// A cell's readiness for a set of CDN artifacts (#93 / B-45), forwarded like a read.
#[tonic::async_trait]
impl bedrock_lib::cdn::pb::readiness_server::Readiness for Gateway {
    async fn ready(
        &self,
        request: Request<bedrock_lib::cdn::pb::Hashes>,
    ) -> Result<Response<bedrock_lib::cdn::pb::ReadyReply>, Status> {
        use bedrock_lib::cdn::pb::readiness_client::ReadinessClient;
        let client = self.client.clone();
        self.serve(
            request,
            TIMEOUT,
            |service, r: bedrock_lib::cdn::pb::Hashes| async move {
                if service != CDN {
                    return Err(Status::invalid_argument("readiness requests are for cdn"));
                }
                let hashes = r
                    .hashes
                    .iter()
                    .map(|h| bedrock_lib::cdn::Hash::from_proto(h))
                    .collect::<Result<Vec<_>, _>>()?;
                let ready = bedrock_lib::cdn::ready(&client, &hashes).await?;
                Ok(bedrock_lib::cdn::pb::ReadyReply { ready })
            },
            |channel, request| async move { ReadinessClient::new(channel).ready(request).await },
        )
        .await
    }
}

#[tonic::async_trait]
impl bedrock_lib::volume::actors_server::Actors for Gateway {
    /// Without a target cell the request enters here and is routed; with one it was forwarded, and is delivered in that
    /// cell or forwarded further down like a read.
    async fn invoke(
        &self,
        request: Request<bedrock_lib::volume::InvokeRequest>,
    ) -> Result<Response<bedrock_lib::volume::InvokeReply>, Status> {
        use bedrock_lib::volume::actors_client::ActorsClient;
        let body = request.get_ref();
        bedrock_lib::actors::validate_event(body)?;
        let kind = body.actor.as_ref().map_or(0, |a| a.kind);
        let _d1 = if kind == Kind::D1 as i32 {
            let Ok(permit) = self.d1.try_acquire() else {
                self.count(COMPUTE, "limited");
                return Err(Status::resource_exhausted(
                    "internal listener at its D1 limit",
                ));
            };
            Some(permit)
        } else {
            None
        };
        let router = self.router.as_ref();
        if request.metadata().get(CELL_HEADER).is_some() {
            let timeout = event_timeout(kind);
            let dispatch = actors::Dispatch::default();
            let dispatch = &dispatch;
            let result = self
                .serve(
                    request,
                    timeout,
                    |service, r| async move {
                        if service != COMPUTE {
                            return Err(Status::invalid_argument("actor requests are for compute"));
                        }
                        let router =
                            router.ok_or_else(|| Status::unimplemented("no actor routing"))?;
                        router
                            .deliver(r, bedrock_lib::monotonic_now() + timeout)
                            .await
                    },
                    |channel, request| {
                        dispatch.send(async move {
                            ActorsClient::new(channel)
                                .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                                .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                                .invoke(request)
                                .await
                        })
                    },
                )
                .await;
            return dispatch.finish(result);
        }
        let Some(router) = router else {
            return Err(Status::invalid_argument(format!("missing {CELL_HEADER}")));
        };
        let Ok(_permit) = self.limit.try_acquire() else {
            self.count(COMPUTE, "limited");
            return Err(Status::resource_exhausted("internal listener at its limit"));
        };
        let result = router.route(request.into_inner()).await;
        self.count(COMPUTE, if result.is_ok() { "served" } else { "failed" });
        Ok(Response::new(bedrock_lib::volume::InvokeReply {
            payload: result?,
            ..Default::default()
        }))
    }
}

/// The public listener's routes `app` (deployments and the APIs at a cell Gateway, 404 above), every request first
/// limited by its source. Outside of all that, each gets its ray ID, which names `dc`.
fn public_router(
    app: axum::Router,
    limits: Arc<bedrock_lib::ratelimit::Limiter>,
    dc: String,
) -> axum::Router {
    app.layer(axum::middleware::from_fn_with_state(limits, limit_source))
        .layer(axum::middleware::from_fn_with_state(dc, ray))
}

/// Replaces the header of the client on the request, and that of the Worker on the response.
async fn ray(
    axum::extract::State(dc): axum::extract::State<String>,
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use bedrock_lib::ray::{HEADER, scope};
    let ray = format!("{}-{dc}", bedrock_lib::uuid());
    let value = axum::http::HeaderValue::from_str(&ray).expect("a DC is letters and digits");
    request.headers_mut().insert(HEADER, value.clone());
    let mut response = scope(ray, next.run(request)).await;
    response.headers_mut().insert(HEADER, value);
    response
}

async fn limit_source(
    axum::extract::State(limits): axum::extract::State<Arc<bedrock_lib::ratelimit::Limiter>>,
    axum::Extension(bedrock_lib::http::Peer(peer)): axum::Extension<bedrock_lib::http::Peer>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match limits.check(&source(peer.ip())) {
        Ok(()) => next.run(request).await,
        Err(limited) => limited.http().into_response(),
    }
}

/// The scope of a public caller: its IPv4 address, or its IPv6 /64, which one subscriber usually holds whole.
/// Rejects a `gateway-public` key that [`source`] never produces, such as a compressed IPv6 prefix, which would
/// otherwise fall through to `*`.
pub fn validate_sources(policies: &[bedrock_lib::ratelimit::Policy]) -> Result<(), String> {
    for p in policies
        .iter()
        .filter(|p| p.service == PUBLIC_SERVICE && p.key != bedrock_lib::ratelimit::ANY)
    {
        let ip = p.key.parse::<IpAddr>().ok();
        let ip = ip.or_else(|| p.key.strip_suffix("/64")?.parse().ok());
        if ip.map(source).as_ref() != Some(&p.key) {
            return Err(format!(
                "rate_limits: {PUBLIC_SERVICE}/{:?} must be an IPv4 address or an IPv6 /64 written as {:?}",
                p.key,
                ip.map_or("a:b:c:d::/64".into(), source)
            ));
        }
    }
    Ok(())
}

fn source(ip: IpAddr) -> String {
    match ip.to_canonical() {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => {
            let s = v6.segments();
            format!("{:x}:{:x}:{:x}:{:x}::/64", s[0], s[1], s[2], s[3])
        }
    }
}

/// The tier of the first of `relays` that welcomes a leaf session without a member.
pub async fn tier_of(client: &Client, relays: &[String]) -> Result<u32, Status> {
    let mut last = Status::unavailable("no relays configured");
    for relay in relays {
        let hello = pb::RelayRequest {
            kind: Some(pb::relay_request::Kind::Hello(pb::Hello {
                version: 1,
                ..Default::default()
            })),
        };
        let welcome = async {
            let mut frames = client
                .call_relay(relay, |channel| async move {
                    pb::relay_client::RelayClient::new(channel)
                        .session(futures_util::stream::once(async move { hello }))
                        .await
                })
                .await?;
            match tokio::time::timeout(WELCOME, frames.message()).await {
                Ok(Ok(Some(pb::RelayFrame {
                    kind: Some(pb::relay_frame::Kind::Welcome(welcome)),
                }))) if welcome.version == 1 => Ok(welcome.tier),
                Ok(Err(status)) => Err(status),
                _ => Err(Status::unavailable("relay sent no welcome")),
            }
        };
        match welcome.await {
            Ok(tier) => return Ok(tier),
            Err(status) => last = status,
        }
    }
    Err(last)
}

/// `auth/keys`, followed into `engine`.
fn keys(engine: Arc<dyn StorageEngine>) -> bedrock_lib::relays::client::Target {
    bedrock_lib::relays::client::Target {
        selection: bedrock_lib::relays::client::Selection {
            dataset: AUTH.into(),
            namespace: KEYS.into(),
        },
        engine,
        prefix: Vec::new(),
        span: None,
    }
}

/// The cell Gateway's durable `auth/keys` copy in `data_dir/auth`; an instance too damaged to open starts empty and
/// quarantined, so the Gateway is neither ready nor fresh until it has caught up again.
fn auth_engine(node: &NodeConfig) -> Result<Arc<dyn StorageEngine>, ConfigError> {
    bedrock_lib::datasets::open_engine(&node.data_dir, AUTH)
        .map_err(|e| ConfigError(format!("opening auth/keys: {e}")))
}

/// Runs `join` over the durable `auth/keys` copy. A copy too damaged to read is replaced by an empty one, which the
/// session fills from the relays: the Gateway stays unready and fails closed until it has caught up, instead of exiting
/// on every start. Any other error is returned.
fn join_keys<S>(
    keys: &dyn StorageEngine,
    join: impl Fn() -> Result<S, Status>,
) -> Result<S, ConfigError> {
    let joined = match join() {
        // The marker the relay session puts on local storage errors.
        Err(status) if status.metadata().get("bedrock-local-error").is_some() => {
            tracing::error!(%status, "auth/keys copy unreadable; replacing it to rebuild from the relays");
            // `restore` replaces the whole instance, so a damaged file leaves with it.
            let empty = bedrock_lib::storage::memory::MemoryEngine::new(AUTH);
            empty
                .snapshot()
                .and_then(|snapshot| keys.restore(&*snapshot))
                .map_err(|e| ConfigError(format!("replacing auth/keys: {e}")))?;
            join()
        }
        joined => joined,
    };
    joined.map_err(|e| ConfigError(e.to_string()))
}

/// This Gateway as a member of its cell.
fn member(node: &NodeConfig) -> pb::Member {
    membership::node_member(node, GATEWAY, Vec::new(), Vec::new())
}

/// Runs the node until Ctrl-C or SIGTERM. `main` and the simulation both start here.
pub async fn run(config: GatewayConfig) -> Result<(), ConfigError> {
    if config.relays.is_empty() {
        return Err(ConfigError("relays must not be empty".into()));
    }
    // An internal limit of 1 would leave D1 events no room.
    if config.internal_limit < 2 || config.public_limit == 0 {
        return Err(ConfigError(
            "internal_limit must be at least 2 and public_limit positive".into(),
        ));
    }
    if config.public_listen == config.node.listen {
        return Err(ConfigError(
            "public_listen must differ from the internal listen".into(),
        ));
    }
    config
        .sockets
        .validate()
        .map_err(|e| ConfigError(e.to_string()))?;
    config.validate_api().map_err(ConfigError)?;
    tracing::info!(node_id = %config.node.node_id, relays = ?config.relays, "starting bedrock-gateway");
    let admin = node::start_admin(&config.node).await?;
    let tls = bedrock_lib::transport::tls::start(&config.node, GATEWAY, &admin).await?;
    let peers = Arc::new(bedrock_lib::transport::Peers::new(&admin).with_tls(tls.clone()));
    let client = Arc::new(Client::new(
        &admin,
        peers.clone(),
        config.relays.clone(),
        config.node.location.failure_domain.clone(),
    ));
    let mut shutdown = std::pin::pin!(node::shutdown_signal());
    // The role never changes, so it is learned once; relays may start after the Gateway.
    let tier = loop {
        tokio::select! {biased;
            () = &mut shutdown => return Ok(()),
            tier = tier_of(&client, &config.relays) => match tier {
                Ok(tier) => break tier,
                Err(status) => {
                    tracing::warn!(%status, "no relay welcomed the gateway; retrying");
                    tokio::time::sleep(RETRY).await;
                }
            },
        }
    };
    if tier != 1 && config.api_host.is_some() {
        return Err(ConfigError("api_host is only for a cell gateway".into()));
    }
    let (role, session, members, keys_engine) = match tier {
        1 => {
            let engine = auth_engine(&config.node)?;
            let cell = config.node.location.cell.clone();
            let (session, members) = join_keys(&*engine, || {
                let (members, target) = membership::View::new(GATEWAY, &cell);
                bedrock_lib::relays::client::Session::join(
                    peers.clone(),
                    config.relays.clone(),
                    vec![target, keys(engine.clone())],
                    member(&config.node),
                    Default::default(),
                )
                .map(|session| (session, members))
            })?;
            session
                .prove(AUTH, KEYS)
                .map_err(|e| ConfigError(e.to_string()))?;
            (Role::Cell(cell), Some(session), Some(members), Some(engine))
        }
        2 | 3 => (
            Role::Upper(cells::Cells::new(
                client.clone(),
                config.relays.clone(),
                tier,
            )),
            None,
            None,
            None,
        ),
        tier => {
            return Err(ConfigError(format!(
                "a gateway cannot follow a tier {tier} relay"
            )));
        }
    };
    tracing::info!(role = role.label(), "gateway role");
    let limits = bedrock_lib::ratelimit::Metrics::new(&admin);
    let limiter =
        |service| bedrock_lib::ratelimit::Limiter::new(&limits, service, &config.rate_limits);
    let public_limits = Arc::new(limiter(PUBLIC_SERVICE));
    let mut gateway = Gateway::new(&admin, role, client.clone(), config.internal_limit)
        .with_rate_limits(limiter(SERVICE));
    let mut public_app =
        axum::Router::new().fallback(|| async { axum::http::StatusCode::NOT_FOUND });
    if let Role::Cell(cell) = &gateway.role {
        let home = Location {
            region: config.node.location.region.clone(),
            dc: config.node.location.dc.clone(),
            cell: cell.clone(),
        };
        let router = actors::Router::new(
            &admin,
            client.clone(),
            peers.clone(),
            home,
            config.actor_cache,
        );
        gateway = gateway.with_actors(router);
        let sockets = Arc::new(
            sockets::Sockets::new(
                member(&config.node),
                gateway.router.as_ref().unwrap().clone(),
                config.sockets.clone(),
            )
            .map_err(|e| ConfigError(e.to_string()))?,
        );
        gateway.sockets = Some(sockets.clone());
        let deployments = Arc::new(deployments::Deployments::new(
            &admin,
            client,
            peers.clone(),
            sockets,
            config.deployments_domain.as_deref(),
            config.asset_cache_mb,
        ));
        public_app = deployments.router();
    }
    if let (Some(session), Some(engine)) = (&session, keys_engine) {
        gateway = gateway.with_keys(session.proven(), engine);
    }
    let gateway = Arc::new(gateway);
    if let (Role::Cell(_), Some(host)) = (&gateway.role, &config.api_host) {
        let writes = config.write_token.map(|token| bedrock_lib::cdn::WriteApi {
            addresses: config.api,
            token,
            tls: tls.clone(),
        });
        let region = config.node.location.region.clone();
        let host = deployments::hostname(host);
        public_app = api::Api::new(gateway.clone(), host, region, writes).over(public_app);
    }
    let fresh = Gauge::<i64>::default();
    admin.register(
        "gateway_fresh",
        "1 while a cell Gateway holds auth/keys proven current within 30 seconds",
        fresh.clone(),
    );
    let refused = Counter::default();
    admin.register(
        "gateway_public_refused",
        "Public connections closed on accept at the public listener's limit",
        refused.clone(),
    );
    let public = tokio::net::TcpListener::bind(config.public_listen)
        .await
        .map_err(|e| ConfigError(format!("public_listen {}: {e}", config.public_listen)))?;
    let public = tokio::spawn(bedrock_lib::http::serve(
        public,
        public_router(public_app, public_limits, config.node.location.dc.clone()),
        None,
        Some(bedrock_lib::http::Limit {
            permits: Arc::new(Semaphore::new(config.public_limit)),
            lifetime: PUBLIC_LIFETIME,
            refused,
        }),
    ));
    let router = bedrock_lib::transport::server(tls.as_ref())
        .add_service(pb::reads_server::ReadsServer::from_arc(gateway.clone()))
        .add_service(
            bedrock_lib::cdn::pb::readiness_server::ReadinessServer::from_arc(gateway.clone()),
        )
        .add_service(
            bedrock_lib::volume::actors_server::ActorsServer::from_arc(gateway.clone())
                .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        );
    let router = router.add_optional_service(gateway.sockets().map(|sockets| {
        bedrock_lib::volume::sockets_server::SocketsServer::from_arc(sockets)
            // One event's effects, and room for the framing or a lookup's IDs.
            .max_decoding_message_size(config.sockets.effect_bytes + (256 << 10))
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
    }));
    let mut server = bedrock_lib::transport::serve(router, config.node.listen, tls);
    let mut readiness = tokio::time::interval(Duration::from_millis(100));
    let mut was_fresh = false;
    let result = loop {
        tokio::select! {biased;
            () = &mut shutdown => break Ok(()),
            result = &mut server => break result.map_err(|e| ConfigError(format!("listen: {e}"))),
            _ = readiness.tick() => {
                admin.set_ready(session.as_ref().is_none_or(|s| s.ready()));
                let now = gateway.fresh().is_ok();
                if now != was_fresh {
                    was_fresh = now;
                    if now {
                        tracing::info!("auth/keys proven current");
                    } else {
                        tracing::warn!("no proof of currency for auth/keys within 30 s; failing closed");
                    }
                }
                fresh.set(i64::from(now));
                if let (Some(session), Some(members)) = (&session, &members)
                    && let Err(error) = members.refresh(session, &peers)
                {
                    tracing::warn!(%error, "membership view unreadable");
                }
            },
        }
    };
    admin.set_ready(false);
    let sockets = gateway.sockets();
    let drained = async {
        tokio::join!(
            async {
                if let Some(sockets) = sockets {
                    sockets.drain().await;
                }
            },
            async {
                if let Some(session) = session {
                    session.drain().await;
                }
            },
        );
    };
    // The objects' callbacks may still need a new connection.
    server.serve_while(drained).await;
    server.close().await;
    public.abort();
    tracing::info!("shutting down");
    result
}

#[cfg(test)]
#[path = "../tests/unit/lib.rs"]
mod tests;
