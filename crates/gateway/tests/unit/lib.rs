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

    let fresh = limited_gateway(&admin);
    let peer = "192.0.2.1".parse().unwrap();
    for key in ["bdrk_short".to_owned(), bedrock_lib::auth::generate()] {
        assert!(fresh.admit(&key, peer, "kv:read").is_err());
    }
    let view = fresh.limits.as_ref().unwrap().introspect();
    assert_eq!(view["scopes"], 0, "rejected keys created no scope");
}
