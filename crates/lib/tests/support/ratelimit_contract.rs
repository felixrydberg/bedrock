//! #102 / B-56 contract for every rate-limit integration.

use std::future::Future;
use std::time::Duration;

use crate::ratelimit::{ANY, Policy};

/// Two requests back to back and one a second for every key of `service`.
pub fn policies(service: &str) -> Vec<Policy> {
    vec![Policy {
        service: service.into(),
        key: ANY.into(),
        rate: 1,
        burst: 2,
    }]
}

/// `send(key)` makes one authenticated request in scope `key` through an integration configured with
/// [`policies`], answering `None` when it was served and the retry-after when it was rate-limited.
pub async fn check<F, Fut>(mut send: F)
where
    F: FnMut(&'static str) -> Fut,
    Fut: Future<Output = Option<Duration>>,
{
    assert_eq!(send("a").await, None);
    assert_eq!(send("a").await, None);
    let wait = send("a").await.expect("a third request at once is limited");
    assert!(
        wait > Duration::ZERO && wait <= Duration::from_secs(1),
        "{wait:?}"
    );
    assert_eq!(send("b").await, None, "scopes are isolated");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(send("a").await, None, "a token is earned every second");
    assert!(send("a").await.is_some());
}
