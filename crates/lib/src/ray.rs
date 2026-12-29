//! The ray ID of a public request (#253): the Gateway mints it, answers it in [`HEADER`] and sends it on to Compute, so
//! that a client's error can be tied to the log lines of both. It never labels a metric.

use futures_util::future::Either;
use tokio::task::JoinHandle;
use tracing::Instrument;

/// The header that carries the ID, on the response and on the request a Worker sees.
pub const HEADER: &str = "x-bedrock-ray";

tokio::task_local! {
    static RAY: String;
}

/// Runs `future` with `ray` as [`current`] and in a span that puts it on every log line. An empty `ray` adds neither.
pub fn scope<F: Future>(ray: String, future: F) -> impl Future<Output = F::Output> {
    if ray.is_empty() {
        return Either::Left(future);
    }
    // The highest level, so that no `RUST_LOG` level drops the ID from the lines it keeps.
    let span = tracing::error_span!("request", ray = %ray);
    Either::Right(RAY.scope(ray, future.instrument(span)))
}

/// The ID in scope, or an empty string.
pub fn current() -> String {
    RAY.try_with(String::clone).unwrap_or_default()
}

/// `tokio::spawn` for work that continues a request: a plain spawn leaves the scope.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future<Output: Send + 'static> + Send + 'static,
{
    let ray = current();
    if ray.is_empty() {
        return tokio::spawn(future);
    }
    tokio::spawn(RAY.scope(ray, future.in_current_span()))
}

#[cfg(test)]
#[path = "../tests/unit/ray.rs"]
mod tests;
