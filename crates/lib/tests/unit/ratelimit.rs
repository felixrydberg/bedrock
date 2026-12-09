use super::*;

fn policy(service: &str, key: &str, rate: u32, burst: u32) -> Policy {
    Policy {
        service: service.into(),
        key: key.into(),
        rate,
        burst,
    }
}

fn limiter(admin: &Admin, service: &'static str, policies: &[Policy]) -> Limiter {
    Limiter::new(&Metrics::new(admin), service, policies)
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_bare_limiter_meets_the_contract() {
    let limiter = limiter(&Admin::new(), "api", &contract::policies("api"));
    contract::check(|key| {
        let decided = limiter.check(key).err().map(|l| l.retry_after);
        async move { decided }
    })
    .await;
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn an_exact_key_beats_any_and_a_key_without_a_policy_is_unlimited() {
    let admin = Admin::new();
    let metrics = Metrics::new(&admin);
    let policies = [
        policy("api", ANY, 1, 1),
        policy("api", "big", 1, 3),
        policy("gateway", "t1", 1, 1),
    ];
    let api = Limiter::new(&metrics, "api", &policies);
    let gateway = Limiter::new(&metrics, "gateway", &policies);
    let allowed =
        |l: &Limiter, key: &str, n: usize| (0..n).filter(|_| l.check(key).is_ok()).count();
    assert_eq!(allowed(&api, "big", 5), 3);
    assert_eq!(allowed(&api, "small", 5), 1);
    // The same key under another service has its own policy and bucket.
    assert_eq!(allowed(&gateway, "small", 5), 5, "no gateway policy for it");
    assert_eq!(allowed(&gateway, "t1", 5), 1);
    assert_eq!(allowed(&api, "t1", 5), 1);
    let rendered = admin.render();
    assert!(
        rendered.contains(r#"rate_limit_decisions_total{service="api",outcome="limited"} 10"#),
        "{rendered}"
    );
    assert!(
        !rendered.contains("small"),
        "scope keys stay out of metrics"
    );
    let view = api.introspect();
    assert_eq!(view["scopes"], 3);
    assert_eq!(view["top"][0]["key"], "small");
    assert_eq!(view["top"][0]["limited"], 4);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_full_scope_table_fails_open_and_forgets_only_idle_buckets() {
    let admin = Admin::new();
    let limiter =
        Limiter::with_capacity(&Metrics::new(&admin), "api", &[policy("api", ANY, 1, 1)], 1);
    assert!(limiter.check("a").is_ok());
    // `a` still has a bucket in use, so `b` is allowed without one, however often.
    for _ in 0..3 {
        assert!(limiter.check("b").is_ok());
    }
    assert!(limiter.check("a").is_err(), "a's bucket was not forgotten");
    assert!(
        admin
            .render()
            .contains(r#"rate_limit_failures_total{service="api"} 3"#)
    );
    // Once `a` would be full again, forgetting it changes nothing, and `b` is limited normally.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(limiter.check("b").is_ok());
    assert!(limiter.check("b").is_err());
    assert_eq!(limiter.introspect()["scopes"], 1);
}

#[test]
fn bad_policies_fail_validation() {
    let services = ["api"];
    assert!(
        validate(
            &[policy("api", ANY, 1, 1), policy("api", "k", 2, 2)],
            &services
        )
        .is_ok()
    );
    for bad in [
        vec![policy("kv", ANY, 1, 1)],
        vec![policy("api", "", 1, 1)],
        vec![policy("api", ANY, 0, 1)],
        vec![policy("api", ANY, 1, 0)],
        vec![policy("api", "k", 1, 1), policy("api", "k", 2, 2)],
    ] {
        assert!(validate(&bad, &services).is_err(), "{bad:?}");
    }
}

#[test]
fn limited_requests_carry_a_retry_after_rounded_up() {
    let limited = Limited {
        retry_after: Duration::from_millis(1500),
    };
    let (status, headers, _) = limited.http();
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(headers[header::RETRY_AFTER], "2");
    let status = Limited {
        retry_after: Duration::from_micros(1),
    }
    .status();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert_eq!(status.metadata().get(RETRY_AFTER_MS).unwrap(), "1");
}
