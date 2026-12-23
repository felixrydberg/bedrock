//! HTTP listeners for token-authenticated APIs: `bedrock-api` writes and `bedrock-kv` namespace management (#56 / B-25).
//! Served through hyper because `axum::serve` does not run under madsim (#9).

use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;

use crate::node::ConfigError;
use crate::transport::tls::Tls;

/// `router` restricted to callers sending `Authorization: Bearer <token>`.
pub fn bearer(router: Router, token: &str) -> Result<Router, ConfigError> {
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(ConfigError(
            "token must be nonempty printable ASCII without spaces".into(),
        ));
    }
    Ok(router.route_layer(middleware::from_fn_with_state(
        Arc::<str>::from(token),
        authorize,
    )))
}

/// The token of `headers`' single `Authorization: Bearer <token>`; `None` without one or with several.
pub fn bearer_token(headers: &axum::http::HeaderMap) -> Option<&str> {
    let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
    let (Some(value), None) = (credentials.next(), credentials.next()) else {
        return None;
    };
    let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
    scheme.eq_ignore_ascii_case("Bearer").then_some(token)
}

/// Whether `headers` carries a single `Authorization: Bearer <token>` matching `token` in constant time.
pub fn verify_bearer(headers: &axum::http::HeaderMap, token: &str) -> bool {
    !token.is_empty()
        && bearer_token(headers)
            .is_some_and(|presented| bool::from(presented.as_bytes().ct_eq(token.as_bytes())))
}

async fn authorize(State(token): State<Arc<str>>, request: Request, next: Next) -> Response {
    if !verify_bearer(request.headers(), &token) {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response();
    }
    next.run(request).await
}

/// The address of the connection a request arrived on, as an `axum::Extension`. axum's `ConnectInfo` needs its `tokio`
/// feature, which simulation builds leave out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Peer(pub std::net::SocketAddr);

/// At most `permits` open connections, each closed after `lifetime` so idle ones cannot hold them; one more is closed
/// at once and counted in `refused`.
pub struct Limit {
    pub permits: Arc<tokio::sync::Semaphore>,
    pub lifetime: std::time::Duration,
    pub refused: prometheus_client::metrics::counter::Counter,
}

/// Serves `app` over HTTP/1 through hyper, over TLS when `tls` is set, within `limit` when set. Each request carries
/// its connection's [`Peer`].
pub async fn serve(
    listener: TcpListener,
    app: Router,
    tls: Option<Arc<Tls>>,
    limit: Option<Limit>,
) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                // As in `Tls::accept` (#249); it fails only on a connection that is already gone.
                let _ = stream.set_nodelay(true);
                let permit = match &limit {
                    None => None,
                    Some(limit) => match limit.permits.clone().try_acquire_owned() {
                        Ok(permit) => Some((permit, limit.lifetime)),
                        Err(_) => {
                            limit.refused.inc();
                            continue;
                        }
                    },
                };
                let app = TowerToHyperService::new(app.clone());
                let service = hyper::service::service_fn(
                    move |mut request: hyper::Request<hyper::body::Incoming>| {
                        request.extensions_mut().insert(Peer(peer));
                        hyper::service::Service::call(&app, request)
                    },
                );
                let tls = tls.clone();
                let connection = async move {
                    let Some(tls) = tls else {
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .with_upgrades()
                            .await;
                        return;
                    };
                    match tls.accept_optional(stream).await {
                        Ok(stream) => {
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .with_upgrades()
                                .await;
                        }
                        Err(error) => tracing::debug!(%error, "http tls handshake rejected"),
                    }
                };
                tokio::spawn(async move {
                    match permit {
                        // The permit is held until the connection ends or its lifetime runs out.
                        Some((_permit, lifetime)) => {
                            let _ = tokio::time::timeout(lifetime, connection).await;
                        }
                        None => connection.await,
                    }
                });
            }
            Err(error) => {
                tracing::warn!(%error, "accepting an http connection failed");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

/// Sends one HTTP/1 request to `addr` (`host:port`), over TLS when `tls` is set, and returns the status and body.
/// Fails after `timeout` without an answer.
pub async fn send(
    addr: &str,
    tls: Option<&Tls>,
    request: hyper::Request<http_body_util::Full<axum::body::Bytes>>,
    timeout: std::time::Duration,
) -> Result<(StatusCode, axum::body::Bytes), String> {
    use http_body_util::BodyExt;
    let exchange = async {
        let stream: Box<dyn crate::transport::Io> = match tls {
            Some(tls) => tls.dial(addr).await.map_err(|e| e.to_string())?,
            None => Box::new(
                tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(|e| e.to_string())?,
            ),
        };
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| e.to_string())?;
        tokio::spawn(connection);
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| e.to_string())?;
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        Ok((status, body))
    };
    tokio::time::timeout(timeout, exchange)
        .await
        .map_err(|_| format!("{addr} did not answer within {timeout:?}"))?
}

/// Sends `request(address)` to each of the write API's `addresses` in turn, until one answers other than 503 (a Raft
/// follower, or a leader that cannot take writes now) and is reachable (#75 / B-09b). Returns the last answer or error.
pub async fn send_first(
    addresses: &[String],
    tls: Option<&Tls>,
    request: impl Fn(&str) -> Result<hyper::Request<http_body_util::Full<axum::body::Bytes>>, String>,
    timeout: std::time::Duration,
) -> Result<(StatusCode, axum::body::Bytes), String> {
    let mut last = Err("no write API address configured".to_owned());
    for address in addresses {
        last = send(address, tls, request(address)?, timeout).await;
        if last
            .as_ref()
            .is_ok_and(|(status, _)| *status != StatusCode::SERVICE_UNAVAILABLE)
        {
            break;
        }
    }
    last
}

#[cfg(test)]
#[path = "../tests/unit/http.rs"]
mod tests;
