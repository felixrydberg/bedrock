//! Node-to-node RPC over tonic (B-03). Modules define their own gRPC services, wrap [`Peers::channel`] in the generated
//! client and bound every unary call and stream read with [`Peers::call`], which also feeds the peer's circuit breaker
//! ([`Peers::health`], B-13).
//!
//! Under madsim, tonic's own timeouts, limits and keepalive do nothing, so timeouts and traffic separation live here
//! where the simulation can test them.
//!
//! With `tls` configured, connections use mutual TLS ([`tls`], B-55) and servers learn each verified [`Caller`].

pub mod tls;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prometheus_client::encoding::{EncodeLabelSet, EncodeLabelValue};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use tokio::io::{AsyncRead, AsyncWrite};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Status};

use crate::admin::Admin;
use crate::health::Health;
use tls::Tls;

/// HTTP/2 pings on idle connections, so a dead peer behind a quiet persistent stream is noticed (B-13).
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);
/// TLS servers begin a graceful close of older connections, so peers whose calls finish handshake again with current
/// certificates. Without a grace limit, long-lived streams such as relay sessions keep running.
const MAX_CONNECTION_AGE: Duration = Duration::from_secs(24 * 3600);
/// Cached channels neither looked up nor called through for this long are evicted, at most once per this interval, so
/// pod/IP churn cannot leak channels indefinitely.
const CHANNEL_IDLE_TTL: Duration = Duration::from_secs(15 * 60);

/// Traffic class. Each class has its own connection per peer, so bulk transfers fill their own HTTP/2 flow-control
/// windows instead of delaying control and replication messages (`cdn.md`, Artifact Transfer).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, EncodeLabelValue)]
pub enum Class {
    Control,
    Bulk,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct CallLabels {
    class: Class,
    outcome: Outcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EncodeLabelValue)]
enum Outcome {
    Ok,
    Error,
    Timeout,
}

type Pinned = (Channel, Option<tls::Identity>, tokio::time::Instant);

struct ChannelCache {
    entries: BTreeMap<(String, Class), Pinned>,
    swept: tokio::time::Instant,
}

/// Outbound connections, one per `(peer, class)`, shared by every caller on the node.
pub struct Peers {
    /// Departed cell members are dropped through [`Peers::forget`] (B-12).
    /// Each with the identity its peer must present, if pinned.
    channels: Mutex<ChannelCache>,
    calls: Family<CallLabels, Counter>,
    health: Health,
    tls: Option<Arc<Tls>>,
    identities: BTreeMap<String, tls::Identity>,
}

impl Peers {
    pub fn new(admin: &Admin) -> Self {
        let calls = Family::default();
        admin.register(
            "transport_calls",
            "Outbound unary calls and stream reads by traffic class and outcome",
            calls.clone(),
        );
        Peers {
            channels: Mutex::new(ChannelCache {
                entries: BTreeMap::new(),
                swept: crate::monotonic_now(),
            }),
            calls,
            health: Health::new(admin),
            tls: None,
            identities: BTreeMap::new(),
        }
    }

    /// Dials peers over mutual TLS when `tls` is set (B-55).
    pub fn with_tls(mut self, tls: Option<Arc<Tls>>) -> Self {
        self.tls = tls;
        self
    }

    /// Pins configured control peers to their certificate identities, including across reconnects.
    pub fn with_identities(mut self, identities: BTreeMap<String, tls::Identity>) -> Self {
        self.channels.get_mut().unwrap().entries.clear();
        self.identities = identities;
        self
    }

    /// Per-peer circuit breakers fed by [`Peers::call`]; route through [`Health::route`].
    pub fn health(&self) -> &Health {
        &self.health
    }

    /// The connection to `addr` (`host:port`) for `class`. It connects on first use, reconnects after failures and is
    /// reused by every later caller.
    pub fn channel(&self, addr: &str, class: Class) -> Result<Channel, tonic::transport::Error> {
        self.open(addr, class, self.identities.get(addr).cloned())
    }

    /// [`Peers::channel`] to a peer that must present `identity`, such as a holder a routing table names. A holder
    /// replaced at the same address gets a new connection.
    pub fn pinned(
        &self,
        addr: &str,
        class: Class,
        identity: tls::Identity,
    ) -> Result<Channel, tonic::transport::Error> {
        self.open(addr, class, Some(identity))
    }

    fn open(
        &self,
        addr: &str,
        class: Class,
        expected: Option<tls::Identity>,
    ) -> Result<Channel, tonic::transport::Error> {
        let now = crate::monotonic_now();
        let mut cache = self.channels.lock().unwrap();
        if now.duration_since(cache.swept) >= CHANNEL_IDLE_TTL {
            cache.swept = now;
            cache
                .entries
                .retain(|_, (_, _, used)| now.duration_since(*used) < CHANNEL_IDLE_TTL);
        }
        if let Some((channel, pinned, used)) = cache.entries.get_mut(&(addr.to_owned(), class))
            && *pinned == expected
        {
            *used = now;
            return Ok(channel.clone());
        }
        // The scheme only labels requests; with TLS the connector encrypts.
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))?
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true);
        let channel = match &self.tls {
            Some(tls) => tls.channel(endpoint, expected.clone()),
            None => endpoint.connect_lazy(),
        };
        cache
            .entries
            .insert((addr.to_owned(), class), (channel.clone(), expected, now));
        Ok(channel)
    }

    /// Drops `addr`'s connections and breaker, e.g. once it left the cell's membership. Later use starts afresh.
    pub fn forget(&self, addr: &str) {
        self.channels
            .lock()
            .unwrap()
            .entries
            .retain(|(peer, _), _| peer != addr);
        self.health.forget(addr);
    }

    /// Fails `fut` (a unary call or one `Streaming::message` to `addr`) with `DEADLINE_EXCEEDED` after `timeout`, counts
    /// it and reports it to `addr`'s breaker.
    pub async fn call<T>(
        &self,
        addr: &str,
        class: Class,
        timeout: Duration,
        fut: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let mut probe = Probe {
            health: &self.health,
            peer: addr,
            owned: self.health.begin(addr, timeout),
        };
        #[cfg(madsim)]
        let fut = crate::sim::around(addr, fut);
        let (outcome, result) = match tokio::time::timeout(timeout, fut).await {
            Ok(Ok(v)) => (Outcome::Ok, Ok(v)),
            Ok(Err(status)) => (Outcome::Error, Err(status)),
            Err(_) => (
                Outcome::Timeout,
                Err(Status::deadline_exceeded(format!(
                    "no response within {timeout:?}"
                ))),
            ),
        };
        self.calls
            .get_or_create(&CallLabels { class, outcome })
            .inc();
        // A call or stream read is use: long-lived holders such as relay sessions keep their channel cached.
        // ponytail: a single read idle past the TTL can still lose its entry; the next lookup reconnects.
        if let Some((_, _, used)) = self
            .channels
            .lock()
            .unwrap()
            .entries
            .get_mut(&(addr.to_owned(), class))
        {
            *used = crate::monotonic_now();
        }
        self.health.record(
            addr,
            probe.owned.take(),
            !result.as_ref().is_err_and(peer_failed),
        );
        result
    }
}

/// A call's claim on its peer's probe, given back if the call is dropped before it has an outcome.
struct Probe<'a> {
    health: &'a Health,
    peer: &'a str,
    owned: Option<Arc<()>>,
}

impl Drop for Probe<'_> {
    fn drop(&mut self) {
        if let Some(probe) = &self.owned {
            self.health.abandon(self.peer, probe);
        }
    }
}

/// A byte stream from [`Peers::dial`].
pub trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// A gRPC server builder; with TLS, connections start a graceful close after [`MAX_CONNECTION_AGE`]. Serve it with
/// [`serve`].
pub fn server(tls: Option<&Arc<Tls>>) -> Server {
    let server = Server::builder();
    match tls {
        Some(_) => server.max_connection_age(MAX_CONNECTION_AGE),
        None => server,
    }
}

/// How long [`Listener::close`] lets accepted RPCs finish: below the 5 s slot lease, so a Compute host's events finish
/// while it still holds their actors.
pub const DRAIN: Duration = Duration::from_secs(4);

/// Serves `router` on `addr`, over mutual TLS when `tls` is set. Await the listener for a listen failure, and
/// [`Listener::close`] it at shutdown.
pub fn serve(
    router: tonic::transport::server::Router,
    addr: std::net::SocketAddr,
    tls: Option<Arc<Tls>>,
) -> Listener {
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let stopped = async {
        let _ = stopped.await;
    };
    let serving = Box::pin(async move {
        match tls {
            Some(tls) => tls.serve(router, addr, stopped).await,
            None => router
                .serve_with_shutdown(addr, stopped)
                .await
                .map_err(|e| e.to_string()),
        }
    });
    Listener {
        stop: Some(stop),
        serving: Some(serving),
    }
}

type Serving = std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// A gRPC listener from [`serve`]. As a future it ends only if serving fails.
pub struct Listener {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    serving: Option<Serving>,
}

impl Future for Listener {
    type Output = Result<(), String>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let Some(serving) = self.serving.as_mut() else {
            return std::task::Poll::Pending;
        };
        let served = std::task::ready!(serving.as_mut().poll(cx));
        self.serving = None;
        std::task::Poll::Ready(served)
    }
}

impl Listener {
    /// Runs `work` while this listener still takes new connections. A listener that fails does not end `work`.
    pub async fn serve_while<T>(&mut self, work: impl Future<Output = T>) -> T {
        let mut work = std::pin::pin!(work);
        loop {
            tokio::select! {biased;
                done = &mut work => return done,
                result = &mut *self => tracing::warn!(?result, "listener failed while draining"),
            }
        }
    }

    /// Stops accepting connections and lets accepted RPCs finish for up to [`DRAIN`]; a streaming RPC holds it for all
    /// of that. RPCs still running then are cut off when the process exits, as in a crash: their callers see the call
    /// fail, and a write one made may have committed. Simulation builds stop at once and leave handlers running.
    pub async fn close(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let Some(serving) = self.serving.take() else {
            return;
        };
        match tokio::time::timeout(DRAIN, serving).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%error, "listener failed while closing"),
            Err(_) => tracing::warn!(drain = ?DRAIN, "RPCs still running at shutdown are cut off"),
        }
    }
}

/// The node a verified client certificate names (B-55). TLS servers put it in every request's extensions; plaintext
/// servers have none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    pub service: String,
    pub cell: String,
    pub node_id: String,
    /// The certificate's DNS and IP SANs.
    pub hosts: Vec<String>,
}

impl Caller {
    pub fn of<T>(request: &tonic::Request<T>) -> Option<&Caller> {
        request.extensions().get::<Caller>()
    }

    /// Returns the verified mTLS caller, failing with `UNAUTHENTICATED` when absent outside simulation.
    pub fn require_mtls<T>(request: &tonic::Request<T>) -> Result<Option<Caller>, Status> {
        #[cfg(not(madsim))]
        {
            Self::of(request)
                .cloned()
                .map(Some)
                .ok_or_else(|| Status::unauthenticated("mutual TLS required"))
        }
        #[cfg(madsim)]
        {
            Ok(Self::of(request).cloned())
        }
    }

    /// Fails unless the caller runs one of `services`, in `cell` when given.
    pub fn require(&self, services: &[&str], cell: Option<&str>) -> Result<(), Status> {
        if !services.contains(&self.service.as_str()) || cell.is_some_and(|cell| cell != self.cell)
        {
            return Err(Status::permission_denied(format!(
                "{} {} in cell {} may not call this",
                self.service, self.node_id, self.cell
            )));
        }
        Ok(())
    }

    /// Whether `host` (a DNS name or IP address) is one of the certificate's SANs.
    pub fn has_host(&self, host: &str) -> bool {
        match host.parse::<std::net::IpAddr>() {
            Ok(ip) => self.hosts.iter().any(|h| h.parse() == Ok(ip)),
            Err(_) => self.hosts.iter().any(|h| h.eq_ignore_ascii_case(host)),
        }
    }
}

/// `bedrock://{service}/{cell}/{node_id}`, the URI SAN that names a node, as `(service, cell, node_id)`.
pub fn parse_identity(uri: &str) -> Option<(&str, &str, &str)> {
    let mut parts = uri.strip_prefix("bedrock://")?.split('/');
    let identity = (parts.next()?, parts.next()?, parts.next()?);
    (parts.next().is_none()
        && crate::membership::token(identity.0)
        && crate::membership::token(identity.1)
        && crate::membership::token(identity.2))
    .then_some(identity)
}

/// The host of `host:port`, without IPv6 brackets.
pub fn host_of(addr: &str) -> &str {
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
    host.strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
}

/// Whether `status` proves that the peer did not take the call, so that it may be sent elsewhere: connecting failed, the
/// TLS handshake included, or the peer closed the connection with a GOAWAY that leaves the call out (RFC 9113 §6.8; h2
/// fails only calls it had not sent yet, or that came after the last one the peer took, with the peer's GOAWAY). A
/// connection that broke proves nothing, nor does hyper's `Canceled`: from 1.13 on it also covers a call whose headers
/// may just have gone out. The proof is lost once a peer passes the status on.
pub fn unsent(status: &Status) -> bool {
    #[cfg(not(madsim))]
    {
        let mut source = std::error::Error::source(status);
        while let Some(error) = source {
            let left_out = |e: &h2::Error| e.is_go_away() && e.is_remote();
            if error.is::<tonic::ConnectError>()
                || error.downcast_ref::<h2::Error>().is_some_and(left_out)
            {
                return true;
            }
            source = error.source();
        }
        false
    }
    // madsim's channel connects twice for each call before it sends anything, and these are the errors of the two.
    #[cfg(madsim)]
    {
        status.code() == Code::Unavailable
            && ["transport error", "connection refused"].contains(&status.message())
    }
}

/// Whether `status` means the peer failed, rather than answered the request with an error (`NOT_FOUND`, a rejected
/// bucket, ...).
fn peer_failed(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable
            | Code::DeadlineExceeded
            | Code::Unknown
            | Code::Internal
            | Code::ResourceExhausted
            | Code::DataLoss
    )
}

#[cfg(test)]
#[path = "../tests/unit/transport.rs"]
mod tests;
