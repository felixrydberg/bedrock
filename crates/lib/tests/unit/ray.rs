use std::sync::Mutex;

use tracing_subscriber::fmt::MakeWriter;

use super::*;

/// A log line carries the ID in its scope and in a task that continues it, and nothing without one.
#[tokio::test]
async fn log_lines_carry_the_ray_in_scope_and_in_spawned_tasks() {
    static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    let subscriber = tracing_subscriber::fmt()
        .with_writer(|| LOG.make_writer())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let logged = async |ray: &str| {
        LOG.lock().unwrap().clear();
        let work = async {
            tracing::warn!("in scope");
            let spawned = spawn(async {
                tracing::warn!("spawned");
                current()
            });
            (current(), spawned.await.unwrap())
        };
        assert_eq!(scope(ray.into(), work).await, (ray.into(), ray.into()));
        String::from_utf8(LOG.lock().unwrap().clone()).unwrap()
    };

    let log = logged("5f0c-arn1").await;
    assert_eq!(log.lines().count(), 2, "{log}");
    assert!(
        log.lines().all(|line| line.contains("ray=5f0c-arn1")),
        "{log}"
    );
    let log = logged("").await;
    assert_eq!(log.lines().count(), 2, "{log}");
    assert!(!log.contains("request"), "{log}");
    assert_eq!(current(), "", "the ID left its scope");
}
