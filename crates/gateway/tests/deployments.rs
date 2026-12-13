//! #98 / B-51: how a public request's Host and path map to a Worker, a `worker_first` route and a path row.
#![cfg(not(madsim))]

use bedrock_gateway::deployments::{asset_path, hostname, route_matches, subdomain};

#[test]
fn a_host_names_its_worker_by_subdomain_or_leaves_it_to_a_host_record() {
    assert_eq!(hostname("Shop.Example.COM:8080"), "shop.example.com");
    assert_eq!(hostname("shop.example.com."), "shop.example.com");
    let domain = Some("workers.test");
    assert_eq!(subdomain("w1.workers.test", domain), Some("w1"));
    // Anything else is a custom hostname, looked up in its record.
    for other in [
        "workers.test",
        "a.b.workers.test",
        "w1.otherworkers.test",
        "shop.example.com",
    ] {
        assert_eq!(subdomain(other, domain), None, "{other}");
    }
    assert_eq!(subdomain("w1.workers.test", None), None);
}

#[test]
fn routes_and_paths_map_to_rows() {
    assert!(route_matches("/api/*", "/api/users"));
    assert!(route_matches("/api/*", "/api/"));
    assert!(!route_matches("/api/*", "/apix"));
    assert!(route_matches("/login", "/login"));
    assert!(!route_matches("/login", "/login/x"));
    assert_eq!(asset_path("/"), "index.html");
    assert_eq!(asset_path("/docs/"), "docs/index.html");
    assert_eq!(asset_path("/img/logo.svg"), "img/logo.svg");
}
