//! B-23a: the real `bedrock-quicksilver`, `bedrock-kv`, `bedrock-cdn`, `bedrock-relay` and `bedrock-api` entry points boot
//! as simulated nodes, keep running, and each stops cleanly on a simulated Ctrl-C.
#![cfg(madsim)]

use std::time::Duration;

use bedrock_lib::datasets::Dataset;
use bedrock_lib::node::{Role, ServiceConfig, Tier};
use bedrock_sim::harness;
use madsim::runtime::Handle;
use tokio::time::sleep;

const S3: &str = "http://10.0.1.9:9000";

fn service_config(name: &str, ip: &str, datasets: &[Dataset]) -> ServiceConfig {
    let names: Vec<&str> = datasets.iter().map(|d| d.name).collect();
    let mut config = harness::service(name, ip, "eu-1a", &["10.0.1.3"], "10.0.1.4", &names);
    config.roles = vec![Role::L1];
    config
}

#[madsim::test]
async fn every_binary_boots_and_stops_on_ctrl_c() {
    let handle = Handle::current();
    let services = [
        ("kv", "10.0.1.1"),
        ("cdn", "10.0.1.2"),
        ("relay", "10.0.1.3"),
        ("api", "10.0.1.4"),
        ("quicksilver", "10.0.1.5"),
    ];
    let running: Vec<_> = services
        .iter()
        .map(|&(name, ip)| {
            let fut: std::pin::Pin<Box<dyn Future<Output = _> + Send>> = match name {
                "kv" => Box::pin(bedrock_kv::run(service_config(name, ip, &[]).into())),
                "quicksilver" => Box::pin(bedrock_quicksilver::run(service_config(
                    name,
                    ip,
                    bedrock_quicksilver::DATASETS,
                ))),
                "cdn" => Box::pin(bedrock_cdn::run(service_config(
                    name,
                    ip,
                    bedrock_cdn::DATASETS,
                ))),
                "relay" => Box::pin(bedrock_relay::run(harness::upper_relay(
                    ip,
                    Tier::Cell,
                    &["10.0.1.4"],
                    &[],
                ))),
                _ => Box::pin(bedrock_api::run(harness::api(
                    ip,
                    "simulation-writer-token",
                    S3,
                ))),
            };
            let node = handle
                .create_node()
                .name(name)
                .ip(ip.parse().unwrap())
                .build();
            node.spawn(async move { fut.await.unwrap() })
        })
        .collect();

    sleep(Duration::from_secs(5)).await;
    // A `run` that returned early must fail here, not pass as a clean shutdown.
    for (task, (name, _)) in running.iter().zip(services) {
        assert!(!task.is_finished(), "{name} stopped before Ctrl-C");
    }
    for (name, _) in services {
        handle.send_ctrl_c(name);
    }
    for (task, (name, _)) in running.into_iter().zip(services) {
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .unwrap_or_else(|_| panic!("{name} did not stop on Ctrl-C"))
            .unwrap();
    }
}
