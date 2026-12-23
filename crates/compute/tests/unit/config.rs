use super::*;

/// The write token is refused on a host whose sandbox could never publish with it (#99 / B-48).
#[test]
fn compiled_needs_a_sandbox_with_a_compiled_form() {
    let mut config: CompiledConfig = serde_json::from_value(serde_json::json!({
        "s3": { "endpoint": "http://s3", "bucket": "b", "access_key_id": "a", "secret_access_key": "s" },
        "write_api": ["api:7002"],
        "token": "hidden",
    }))
    .unwrap();
    let runtime = || {
        Some(sandbox::Runtime {
            id: "test-1".into(),
            compatibility_date: String::new(),
        })
    };
    assert!(config.validate(runtime()).is_ok());
    assert!(config.validate(None).is_err());
    assert!(!format!("{config:?}").contains("hidden"));
    config.write_api.clear();
    assert!(config.validate(runtime()).is_err());
}

#[test]
fn worker_secrets_resolver_region_must_match_node_region() {
    assert!(validate_worker_secrets_region("eu", None).is_ok());
    assert!(validate_worker_secrets_region("", Some("eu")).is_ok());
    assert!(validate_worker_secrets_region("eu", Some("eu")).is_ok());
    let err = validate_worker_secrets_region("eu", Some("us")).unwrap_err();
    assert!(err.0.contains("us") && err.0.contains("eu"), "{err:?}");
}
