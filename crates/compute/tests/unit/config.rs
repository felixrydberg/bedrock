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
fn crypto_config_requires_provider_for_node_region_and_redacts_secrets() {
    let empty = bedrock_lib::crypto::CryptoConfig::default();
    assert!(empty.build_for_region("eu").is_err());

    let providers = Arc::new(bedrock_lib::crypto::RegionKeyProviders::new().with_region(
        "eu",
        Arc::new(bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu")),
    ));
    let configured = bedrock_lib::crypto::CryptoConfig::from_providers(providers);
    assert!(configured.build_for_region("eu").is_ok());
    assert!(configured.build_for_region("").is_err());
    assert!(configured.build_for_region("us").is_err());

    let parsed: bedrock_lib::crypto::CryptoConfig = serde_json::from_value(serde_json::json!({
        "openbao": {
            "eu": {
                "addr": "https://bao.eu.internal",
                "token": "super-secret-bao-token"
            }
        },
        "aws_kms": {
            "eu": {
                "access_key_id": "AKIA_SECRET_ID",
                "secret_access_key": "AWS_SECRET_KEY",
                "session_token": "AWS_SESSION_TOKEN"
            }
        }
    }))
    .unwrap();
    let dbg = format!("{parsed:?}");
    assert!(!dbg.contains("super-secret-bao-token"));
    assert!(!dbg.contains("AKIA_SECRET_ID"));
    assert!(!dbg.contains("AWS_SECRET_KEY"));
    assert!(!dbg.contains("AWS_SESSION_TOKEN"));
}
