use super::*;
use bedrock_lib::storage::memory::MemoryEngine;

fn damaged() -> Status {
    let mut status = Status::internal("corruption");
    status
        .metadata_mut()
        .insert("bedrock-local-error", "true".parse().unwrap());
    status
}

/// #90 / B-42: an unreadable `auth/keys` copy is replaced by an empty one and the join retried, so the Gateway rebuilds
/// it instead of exiting; any other join error is returned with the copy untouched.
#[test]
fn an_unreadable_keys_copy_is_replaced_and_other_join_errors_are_returned() {
    let keys = MemoryEngine::new(AUTH);
    keys.put(b"old", b"record").unwrap();
    let tries = std::cell::Cell::new(0);
    let joined = join_keys(&keys, || {
        tries.set(tries.get() + 1);
        if tries.get() == 1 {
            Err(damaged())
        } else {
            Ok(())
        }
    });
    assert!(joined.is_ok() && tries.get() == 2);
    assert_eq!(
        keys.get(b"old").unwrap(),
        None,
        "the damaged copy was replaced"
    );

    keys.put(b"kept", b"record").unwrap();
    let joined = join_keys(&keys, || -> Result<(), Status> {
        Err(Status::invalid_argument("bad member"))
    });
    assert!(joined.is_err());
    assert!(
        keys.get(b"kept").unwrap().is_some(),
        "an unrelated error leaves the copy"
    );
    assert!(join_keys(&keys, || -> Result<(), Status> { Err(damaged()) }).is_err());
}

fn limited_gateway(admin: &Arc<bedrock_lib::admin::Admin>) -> Gateway {
    use bedrock_lib::ratelimit::{Limiter, Metrics, contract};
    let client = Arc::new(Client::new(
        admin,
        Arc::new(bedrock_lib::transport::Peers::new(admin)),
        Vec::new(),
        String::new(),
    ));
    Gateway::new(admin, Role::Cell("c1".into()), client, 4).with_rate_limits(Limiter::new(
        &Metrics::new(admin),
        SERVICE,
        &contract::policies(SERVICE),
    ))
}

/// #102 / B-56: tenants are limited with `retry-after-ms`, and only keys that pass the check reach the limiter.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn tenants_meet_the_rate_limit_contract_after_the_key_check() {
    let admin = bedrock_lib::admin::Admin::new();
    let gateway = limited_gateway(&admin);
    bedrock_lib::ratelimit::contract::check(|tenant| {
        let decided = gateway.limit(tenant).err().map(|status| {
            assert_eq!(status.code(), tonic::Code::ResourceExhausted);
            let ms = status
                .metadata()
                .get(bedrock_lib::ratelimit::RETRY_AFTER_MS)
                .unwrap()
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            Duration::from_millis(ms)
        });
        async move { decided }
    })
    .await;

    let admin = bedrock_lib::admin::Admin::new();
    let fresh = limited_gateway(&admin);
    let peer = "192.0.2.1".parse().unwrap();
    for key in ["bdrk_short".to_owned(), bedrock_lib::auth::generate()] {
        assert!(fresh.admit(&key, peer, "kv:read").is_err());
    }
    let rendered = admin.render();
    assert!(
        !rendered.contains("rate_limit_decisions_total{"),
        "rejected keys never reached the limiter: {rendered}"
    );
}

fn not_found() -> axum::Router {
    axum::Router::new().fallback(|| async { axum::http::StatusCode::NOT_FOUND })
}

fn public_limits(
    policies: &[bedrock_lib::ratelimit::Policy],
) -> Arc<bedrock_lib::ratelimit::Limiter> {
    let admin = bedrock_lib::admin::Admin::new();
    Arc::new(bedrock_lib::ratelimit::Limiter::new(
        &bedrock_lib::ratelimit::Metrics::new(&admin),
        PUBLIC_SERVICE,
        policies,
    ))
}

#[test]
fn public_callers_are_scoped_by_ipv4_address_or_ipv6_64() {
    let source = |ip: &str| source(ip.parse().unwrap());
    assert_eq!(source("192.0.2.7"), "192.0.2.7");
    assert_eq!(source("::ffff:192.0.2.7"), "192.0.2.7");
    assert_eq!(source("2001:db8:0:1::1"), "2001:db8:0:1::/64");
    assert_eq!(source("2001:db8:0:1:ffff::9"), "2001:db8:0:1::/64");
    assert_ne!(source("2001:db8:0:2::1"), source("2001:db8:0:1::1"));
}

/// An exact public key must be spelled as `source` spells it, or it would never match.
#[test]
fn public_keys_must_match_how_sources_are_written() {
    let check = |key: &str| {
        validate_sources(&[bedrock_lib::ratelimit::Policy {
            service: PUBLIC_SERVICE.into(),
            key: key.into(),
            rate: 1,
            burst: 1,
        }])
    };
    for key in ["*", "192.0.2.7", "2001:db8:0:1::/64", "2001:db8:0:0::/64"] {
        assert_eq!(check(key), Ok(()), "{key}");
    }
    for key in [
        "2001:db8::/64",
        "2001:db8:0:1::1",
        "::ffff:192.0.2.7",
        "host",
        "192.0.2.7/64",
    ] {
        assert!(check(key).is_err(), "{key}");
    }
}

/// #203 / S-11b: the write token needs the API it serves, and a tenant limit needs a route that takes keys.
#[test]
fn the_write_token_and_tenant_limits_need_the_d1_api() {
    let check = |extra: serde_json::Value| {
        let mut config = serde_json::json!({
            "node_id": "g", "location": {"region": "eu", "dc": "arn1", "cell": "c1"}, "listen": "127.0.0.1:1",
            "admin_listen": "127.0.0.1:2", "data_dir": "/data", "relays": ["r"], "public_listen": "127.0.0.1:3",
        });
        let fields = extra.as_object().unwrap().clone();
        config.as_object_mut().unwrap().extend(fields);
        let config: GatewayConfig = serde_json::from_value(config).unwrap();
        config.validate_api().is_ok()
    };
    use serde_json::json;
    let tenant = json!([{"service": "gateway", "key": "t1", "rate": 1, "burst": 1}]);
    assert!(check(json!({})));
    assert!(check(
        json!({"api_host": "api.test", "rate_limits": tenant})
    ));
    assert!(check(
        json!({"api_host": "api.test", "api": ["a"], "write_token": "t"})
    ));
    for bad in [
        json!({"rate_limits": tenant}),
        json!({"api_host": ""}),
        json!({"api": ["a"], "write_token": "t"}),
        json!({"api_host": "api.test", "write_token": "t"}),
        json!({"api_host": "api.test", "api": ["a"], "write_token": ""}),
    ] {
        assert!(!check(bad.clone()), "{bad}");
    }
}

/// #102 / B-56: every public request is limited by its source before routing, keyed or not.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn public_sources_meet_the_rate_limit_contract() {
    use hyper::service::Service;
    let router = hyper_util::service::TowerToHyperService::new(public_router(
        not_found(),
        public_limits(&bedrock_lib::ratelimit::contract::policies(PUBLIC_SERVICE)),
        "arn1".into(),
    ));
    bedrock_lib::ratelimit::contract::check(|scope| {
        let peer: SocketAddr = if scope == "a" {
            "192.0.2.1:5000"
        } else {
            "192.0.2.2:5000"
        }
        .parse()
        .unwrap();
        let mut request = axum::http::Request::new(axum::body::Body::empty());
        request
            .extensions_mut()
            .insert(bedrock_lib::http::Peer(peer));
        let response = router.call(request);
        async move {
            let response = response.await.unwrap();
            if response.status() == axum::http::StatusCode::NOT_FOUND {
                return None;
            }
            assert_eq!(response.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
            let seconds = response.headers()[axum::http::header::RETRY_AFTER]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            Some(Duration::from_secs(seconds))
        }
    })
    .await;
}

/// #253: whatever answers, the response has one ray ID, new and of this Gateway, which the handler saw too. No metric
/// has it.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn every_public_response_carries_the_ray_its_handler_saw() {
    use axum::http::{HeaderMap, StatusCode};
    use bedrock_lib::ratelimit::{ANY, Limiter, Metrics, Policy};
    use bedrock_lib::ray::HEADER;
    use hyper::service::Service;
    let admin = bedrock_lib::admin::Admin::new();
    let policy = Policy {
        service: PUBLIC_SERVICE.into(),
        key: ANY.into(),
        rate: 1,
        burst: 2,
    };
    let limits = Limiter::new(&Metrics::new(&admin), PUBLIC_SERVICE, &[policy]);
    // Answers the ID it saw, under one of its own.
    let echo = |headers: HeaderMap| async move {
        let seen = headers[HEADER].to_str().unwrap().to_owned();
        ([(HEADER, "worker")], seen)
    };
    let app = not_found().route("/echo", axum::routing::get(echo));
    let router = public_router(app, Arc::new(limits), "arn1".into());
    let router = hyper_util::service::TowerToHyperService::new(router);
    let mut rays = std::collections::BTreeSet::new();
    for (path, expected) in [
        ("/echo", StatusCode::OK),
        ("/none", StatusCode::NOT_FOUND),
        ("/echo", StatusCode::TOO_MANY_REQUESTS),
    ] {
        let peer: SocketAddr = "192.0.2.1:5000".parse().unwrap();
        let request = axum::http::Request::get(path)
            .header(HEADER, "client")
            .extension(bedrock_lib::http::Peer(peer))
            .body(axum::body::Body::empty())
            .unwrap();
        let response = router.call(request).await.unwrap();
        assert_eq!(response.status(), expected);
        let sent: Vec<_> = response.headers().get_all(HEADER).iter().collect();
        assert_eq!(sent.len(), 1, "{sent:?}");
        let ray = sent[0].to_str().unwrap().to_owned();
        let id = ray.strip_suffix("-arn1").unwrap();
        assert!(id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(!admin.render().contains(id));
        if expected == StatusCode::OK {
            let body = axum::body::to_bytes(response.into_body(), 64).await;
            assert_eq!(body.unwrap(), ray);
        }
        assert!(rays.insert(ray), "an ID of its own");
    }
}

/// The shared HTTP listener hands the public router each connection's peer.
#[cfg(not(madsim))]
#[tokio::test]
async fn the_public_listener_limits_the_connecting_address() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let limits = public_limits(&[bedrock_lib::ratelimit::Policy {
        service: PUBLIC_SERVICE.into(),
        key: "127.0.0.1".into(),
        rate: 1,
        burst: 1,
    }]);
    tokio::spawn(bedrock_lib::http::serve(
        listener,
        public_router(not_found(), limits, "arn1".into()),
        None,
        None,
    ));
    let get = || {
        let request = axum::http::Request::get("/")
            .header(axum::http::header::HOST, &address)
            .body(http_body_util::Full::default())
            .unwrap();
        bedrock_lib::http::send(&address, None, request, Duration::from_secs(5))
    };
    assert_eq!(get().await.unwrap().0, axum::http::StatusCode::NOT_FOUND);
    assert_eq!(
        get().await.unwrap().0,
        axum::http::StatusCode::TOO_MANY_REQUESTS
    );
}

/// D1 events hold at most half the internal limit, so slow queries leave room for every other request (#119 / S-11).
#[tokio::test]
async fn d1_events_leave_room_for_other_requests() {
    use bedrock_lib::volume::actors_server::Actors;
    let admin = bedrock_lib::admin::Admin::new();
    let peers = Arc::new(bedrock_lib::transport::Peers::new(&admin));
    let client = Arc::new(Client::new(&admin, peers, Vec::new(), String::new()));
    let gateway = Gateway::new(&admin, Role::Cell("c1".into()), client.clone(), 4);
    let invoke = async |gateway: &Gateway, kind: Kind| {
        let actor = bedrock_lib::volume::Actor {
            namespace: "ns".into(),
            id: "eu_x".into(),
            kind: kind as i32,
        };
        let request = bedrock_lib::volume::InvokeRequest {
            actor: Some(actor),
            ..Default::default()
        };
        let request = targeted(request, COMPUTE, "c1").unwrap();
        gateway.invoke(request).await.unwrap_err().code()
    };
    // Admitted, then refused as this Gateway routes no actors; the permit is given back.
    assert_eq!(invoke(&gateway, Kind::D1).await, tonic::Code::Unimplemented);
    let held = gateway.d1.try_acquire_many(2).unwrap();
    assert!(gateway.d1.try_acquire().is_err(), "half of the limit");
    assert_eq!(
        invoke(&gateway, Kind::D1).await,
        tonic::Code::ResourceExhausted
    );
    assert_eq!(invoke(&gateway, Kind::Do).await, tonic::Code::Unimplemented);
    drop(held);
    assert_eq!(invoke(&gateway, Kind::D1).await, tonic::Code::Unimplemented);
    // Odd limits round D1's share down, so even a limit of 1 keeps its one slot for other requests.
    let one = Gateway::new(&admin, Role::Cell("c1".into()), client, 1);
    assert_eq!(invoke(&one, Kind::D1).await, tonic::Code::ResourceExhausted);
    assert_eq!(invoke(&one, Kind::Do).await, tonic::Code::Unimplemented);
}
