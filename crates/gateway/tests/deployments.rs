//! #98 / B-51: how a public request's Host and path map to a Worker, a `worker_first` route and a path row.
#![cfg(not(madsim))]

use bedrock_gateway::deployments::{hostname, none_match, route_matches, subdomain};
use bedrock_lib::deploy::{asset_path, decode_path, is_id};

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
fn a_host_names_one_deployment_by_an_id_of_32_hex_digits() {
    let id = "0123456789abcdef0123456789abcdef";
    let preview = |host: &str| {
        let hostname = hostname(host);
        subdomain(&hostname, Some("workers.test"))
            .filter(|label| is_id(label))
            .map(str::to_owned)
    };
    for host in [
        format!("{id}.workers.test"),
        format!("{}.Workers.Test:8080", id.to_uppercase()),
    ] {
        assert_eq!(preview(&host).as_deref(), Some(id), "{host}");
    }
    for host in [
        format!("{}.workers.test", &id[1..]),
        format!("{id}0.workers.test"),
        format!("{}.workers.test", id.replace('f', "g")),
        format!("a.{id}.workers.test"),
        format!("{id}.example.com"),
        id.to_owned(),
    ] {
        assert_eq!(preview(&host), None, "{host}");
    }
}

#[test]
fn routes_and_paths_map_to_rows() {
    assert!(route_matches("/api/*", "/api/users"));
    assert!(route_matches("/api/*", "/api/"));
    assert!(!route_matches("/api/*", "/apix"));
    assert!(route_matches("/login", "/login"));
    assert!(!route_matches("/login", "/login/x"));
    let path = |p| asset_path(&decode_path(p).unwrap());
    assert_eq!(path("/"), "index.html");
    assert_eq!(path("/docs/"), "docs/index.html");
    assert_eq!(path("/img/logo.svg"), "img/logo.svg");
    // Decoded exactly once; a malformed escape stays as written.
    assert_eq!(path("/my%20file.html"), "my file.html");
    assert_eq!(path("/a%2520b"), "a%20b");
    assert_eq!(path("/100%zz"), "100%zz");
    assert_eq!(decode_path("/%ff"), None);
    // Routes see the decoded path, so an encoded alias is still the route.
    assert!(route_matches(
        "/api/*",
        &decode_path("/%61pi/private.html").unwrap()
    ));
}

#[test]
fn etags_cover_the_content_type() {
    use bedrock_gateway::deployments::etag;
    use bedrock_lib::cdn::{Hash, PathRow};
    let row = |content_type: &str| PathRow {
        sha256: Hash::of(b"x"),
        content_type: content_type.into(),
        size: 1,
    };
    assert_eq!(etag(&row("text/plain")), etag(&row("text/plain")));
    assert_ne!(etag(&row("text/plain")), etag(&row("text/html")));
}

#[test]
fn if_none_match_parses_entity_tags() {
    let etag = "\"abc\"";
    assert!(none_match("*", etag));
    assert!(none_match("\"abc\"", etag));
    assert!(none_match("W/\"abc\"", etag));
    assert!(none_match("\"x\", W/\"abc\"", etag));
    // A comma or `*` inside a quoted tag is part of that tag.
    assert!(!none_match("\"a,*,b\"", etag));
    assert!(!none_match("\"a,\"abc\"", etag));
    assert!(!none_match("\"abcd\"", etag));
    // Tags need a comma between them.
    assert!(!none_match("\"x\"\"abc\"", etag));
    assert!(!none_match("\"x\" \"abc\"", etag));
    assert!(none_match("\"x\" , \"abc\"", etag));
    assert!(!none_match("abc", etag));
    // Empty list elements are skipped, leading and interior.
    assert!(none_match(", \"abc\"", etag));
    assert!(none_match("\"x\",, ,W/\"abc\"", etag));
    assert!(!none_match(",,", etag));
}
