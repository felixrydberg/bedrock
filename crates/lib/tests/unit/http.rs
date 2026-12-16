use std::time::Duration;

use axum::http::StatusCode;
use http_body_util::Full;

use super::*;

async fn get(addr: &str) -> Result<StatusCode, String> {
    let request = hyper::Request::get("/")
        .header("host", "test")
        .body(Full::new(axum::body::Bytes::new()))
        .unwrap();
    send(addr, None, request, Duration::from_secs(2))
        .await
        .map(|(status, _)| status)
}

/// A full listener closes new connections on accept, and a connection gives its permit back once its lifetime runs out,
/// so idle connections cannot hold the limit.
#[tokio::test]
async fn a_limited_listener_refuses_over_its_limit_and_frees_idle_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let refused = prometheus_client::metrics::counter::Counter::default();
    tokio::spawn(serve(
        listener,
        Router::new().fallback(|| async { StatusCode::NOT_FOUND }),
        None,
        Some(Limit {
            permits: Arc::new(tokio::sync::Semaphore::new(1)),
            lifetime: Duration::from_millis(300),
            refused: refused.clone(),
        }),
    ));
    let idle = tokio::net::TcpStream::connect(&addr).await.unwrap();
    assert!(
        get(&addr).await.is_err(),
        "refused while the idle one is open"
    );
    assert_eq!(refused.get(), 1);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(get(&addr).await, Ok(StatusCode::NOT_FOUND));
    drop(idle);
}

#[test]
fn verify_bearer_requires_single_matching_bearer_header() {
    let mut headers = axum::http::HeaderMap::new();
    assert!(!verify_bearer(&headers, "secret"));
    headers.insert(header::AUTHORIZATION, "bearer secret".parse().unwrap());
    assert!(verify_bearer(&headers, "secret"));
    assert!(!verify_bearer(&headers, "wrong"));
    assert!(!verify_bearer(&headers, ""));
    headers.append(header::AUTHORIZATION, "Bearer secret".parse().unwrap());
    assert!(!verify_bearer(&headers, "secret"));
}
