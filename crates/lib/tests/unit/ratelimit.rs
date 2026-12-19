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
    assert_eq!(scopes(&api), ["big", "small", "t1"]);
}

fn scopes(limiter: &Limiter) -> Vec<String> {
    let table = limiter.table.lock().unwrap();
    let mut keys: Vec<_> = table
        .scopes
        .keys()
        .chain(table.exact.keys())
        .cloned()
        .collect();
    keys.sort();
    keys
}

fn failures(admin: &Admin) -> String {
    let rendered = admin.render();
    rendered
        .lines()
        .find(|l| l.contains("rate_limit_failures_total"))
        .unwrap_or("none")
        .to_owned()
}

/// A drained bucket keeps partial progress: at 3 a second, 500 ms earns one token and leaves a third of the next.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn refill_keeps_partial_progress_and_names_the_exact_wait() {
    let limiter = Limiter::new(
        &Metrics::new(&Admin::new()),
        "api",
        &[policy("api", ANY, 3, 3)],
    );
    for _ in 0..3 {
        assert!(limiter.check("k").is_ok());
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(limiter.check("k").is_ok());
    let limited = limiter.check("k").unwrap_err();
    // Two thirds of a second less the half second slept; madsim may oversleep by a few nanoseconds.
    let wait = limited.retry_after;
    assert!(
        (Duration::from_nanos(166_665_666)..=Duration::from_nanos(166_666_666)).contains(&wait),
        "{wait:?}"
    );
}

/// #102 review H1: filling the table never lifts the limit; new scopes share one overflow bucket.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_full_scope_table_charges_new_scopes_to_one_overflow_bucket() {
    let admin = Admin::new();
    let limiter =
        Limiter::with_capacity(&Metrics::new(&admin), "api", &[policy("api", ANY, 1, 1)], 1);
    assert!(limiter.check("a").is_ok());
    // `a` still has a bucket in use, so `b` and `c` share the overflow bucket's one token.
    assert!(limiter.check("b").is_ok());
    assert!(limiter.check("b").is_err());
    assert!(limiter.check("c").is_err(), "the overflow bucket is shared");
    assert!(limiter.check("a").is_err(), "a's bucket was not forgotten");
    assert!(failures(&admin).ends_with(" 3"), "{}", failures(&admin));
    // Once `a` would be full again and its log cooldown is over, forgetting it changes nothing, and `b` gets a bucket
    // of its own.
    tokio::time::sleep(LOG_EVERY).await;
    assert!(limiter.check("b").is_ok());
    assert!(limiter.check("b").is_err());
    assert_eq!(scopes(&limiter), ["b"]);
}

/// A key with a policy of its own gets its own bucket even when the table is full.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn exact_keys_skip_the_overflow() {
    let limiter = Limiter::with_capacity(
        &Metrics::new(&Admin::new()),
        "api",
        &[policy("api", ANY, 1, 1), policy("api", "own", 1, 3)],
        1,
    );
    assert!(limiter.check("a").is_ok());
    assert!(limiter.check("b").is_ok());
    assert!(limiter.check("b").is_err(), "b drained the overflow");
    for _ in 0..3 {
        assert!(limiter.check("own").is_ok(), "own has its full burst");
    }
    assert_eq!(scopes(&limiter), ["a", "own"]);
    // `own` takes no `*` slot: once `a` is idle, the one slot goes to a new `*` scope.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(limiter.check("c").is_ok());
    assert!(limiter.check("c").is_err(), "c has a bucket of its own");
    assert_eq!(scopes(&limiter), ["c", "own"]);
}

/// A scope promoted out of a drained overflow bucket starts drained.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_scope_promoted_from_the_overflow_keeps_its_debt() {
    let limiter = Limiter::with_capacity(
        &Metrics::new(&Admin::new()),
        "api",
        &[policy("api", ANY, 1, 2)],
        1,
    );
    assert!(limiter.check("a").is_ok());
    // `a` is not idle until 2 s, so `c` drains the overflow bucket, and no sweep runs again for a second.
    tokio::time::sleep(Duration::from_millis(1900)).await;
    assert!(limiter.check("c").is_ok());
    assert!(limiter.check("c").is_ok());
    tokio::time::sleep(Duration::from_secs(1)).await;
    // `a` is swept, so `d` gets a bucket: the overflow's one earned token, not a full two.
    assert!(limiter.check("d").is_ok());
    assert!(limiter.check("d").is_err());
    assert_eq!(scopes(&limiter), ["d"]);
}

/// A swept bucket would lose its log cooldown, so a recently logged scope is kept until it ends.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_recently_logged_scope_outlives_the_sweep() {
    let limiter = Limiter::with_capacity(
        &Metrics::new(&Admin::new()),
        "api",
        &[policy("api", ANY, 1, 1)],
        1,
    );
    assert!(limiter.check("a").is_ok());
    assert!(limiter.check("a").is_err(), "logged");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(limiter.check("b").is_ok(), "b goes to the overflow");
    assert_eq!(scopes(&limiter), ["a"]);
    tokio::time::sleep(LOG_EVERY).await;
    assert!(limiter.check("c").is_ok());
    assert_eq!(scopes(&limiter), ["c"]);
}

/// A partly refilled bucket is still in use: it is forgotten only once `burst` refills have passed.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_sweep_keeps_partly_refilled_buckets() {
    let limiter = Limiter::with_capacity(
        &Metrics::new(&Admin::new()),
        "api",
        &[policy("api", ANY, 1, 4)],
        1,
    );
    assert!(limiter.check("a").is_ok());
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(limiter.check("b").is_ok());
    assert_eq!(scopes(&limiter), ["a"]);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(limiter.check("b").is_ok());
    assert_eq!(scopes(&limiter), ["b"]);
}

/// #102 review H1b: a sweep that freed room still holds off the next for a second.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_full_table_is_swept_at_most_once_a_second() {
    let admin = Admin::new();
    let limiter =
        Limiter::with_capacity(&Metrics::new(&admin), "api", &[policy("api", ANY, 2, 1)], 1);
    assert!(limiter.check("a").is_ok());
    tokio::time::sleep(Duration::from_millis(500)).await;
    // `a` is idle: the sweep forgets it and `b` takes its place.
    assert!(limiter.check("b").is_ok());
    assert_eq!(scopes(&limiter), ["b"]);
    tokio::time::sleep(Duration::from_millis(500)).await;
    // `b` is idle too, but the last sweep was half a second ago, so `c` goes to the overflow bucket.
    assert!(limiter.check("c").is_ok());
    assert_eq!(scopes(&limiter), ["b"]);
    assert!(failures(&admin).ends_with(" 1"), "{}", failures(&admin));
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
        vec![policy("api", ANY, MAX_RATE + 1, 1)],
        vec![policy("api", ANY, 1, MAX_BURST + 1)],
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
    let (_, headers, _) = Limited {
        retry_after: Duration::from_micros(1_000_001),
    }
    .http();
    assert_eq!(headers[header::RETRY_AFTER], "2");
    let status = Limited {
        retry_after: Duration::from_micros(1),
    }
    .status();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert_eq!(status.metadata().get(RETRY_AFTER_MS).unwrap(), "1");
}
