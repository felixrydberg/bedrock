use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bedrock_lib::crypto::aws_kms::{
    AwsKmsConfig, decode_ciphertext_blob_response,
    decode_plaintext_response as aws_decode_plaintext_response,
    encode_decrypt_body as aws_encode_decrypt_body, encode_encrypt_body as aws_encode_encrypt_body,
    encode_reencrypt_body, format_amz_date_ms, map_aws_kms_error, parse_kms_arn, sign_kms_request,
};
use bedrock_lib::crypto::openbao::{
    OpenBaoTransitConfig, decode_ciphertext_response, decode_plaintext_response,
    encode_decrypt_body, encode_encrypt_body, encode_rewrap_body, map_openbao_status,
    parse_openbao_kek_ref,
};
use bedrock_lib::crypto::providers::{RegionKeyProviders, kek_ref_region};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[test]
fn kek_ref_region_extracts_supported_schemes() {
    let cases = [
        (
            "openbao://eu-central-1/transit/bedrock-kek",
            Some("eu-central-1"),
        ),
        ("openbao://us-east-1/transit/keys/t1", Some("us-east-1")),
        (
            "arn:aws:kms:ap-southeast-1:123456789012:key/abc",
            Some("ap-southeast-1"),
        ),
        ("sim://eu-west-1/tenant-a", Some("eu-west-1")),
        ("openbao:///transit/k", None),
        ("openbao://eu-central-1", None),
        ("arn:aws:kms::123456789012:key/abc", None),
        ("gcp://eu-west1/key", None),
    ];
    for (raw, expected) in cases {
        let kek = KekRef::new(raw).unwrap();
        assert_eq!(kek_ref_region(&kek), expected, "kek_ref={raw}");
    }
}

#[test]
fn region_key_providers_routes_and_enforces_pinning() {
    let eu_default: Arc<dyn KeyProvider> = Arc::new(SimKeyProvider::new("eu-default"));
    let eu_aws: Arc<dyn KeyProvider> = Arc::new(SimKeyProvider::new("eu-aws"));
    let eu_aws_special: Arc<dyn KeyProvider> = Arc::new(SimKeyProvider::new("eu-aws-special"));
    let us_default: Arc<dyn KeyProvider> = Arc::new(SimKeyProvider::new("us-default"));

    let router = RegionKeyProviders::new()
        .with_region("eu-central-1", eu_default)
        .with_prefix("eu-central-1", "arn:aws:kms:eu-central-1:", eu_aws)
        .with_prefix(
            "eu-central-1",
            "arn:aws:kms:eu-central-1:999999999999:",
            eu_aws_special,
        )
        .with_prefix("eu-central-1", "", Arc::new(SimKeyProvider::new("ignored")))
        .with_region("us-east-1", us_default);

    let kek_eu_bao = KekRef::new("openbao://eu-central-1/transit/k1").unwrap();
    let kek_eu_aws = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/k1").unwrap();
    let kek_eu_aws_special = KekRef::new("arn:aws:kms:eu-central-1:999999999999:key/k1").unwrap();
    let kek_us_sim = KekRef::new("sim://us-east-1/t1").unwrap();
    let kek_opaque = KekRef::new("custom-opaque-key").unwrap();

    assert_eq!(
        router
            .resolve("eu-central-1", &kek_eu_bao)
            .unwrap()
            .provider_name(),
        "eu-default"
    );
    assert_eq!(
        router
            .resolve("eu-central-1", &kek_eu_aws)
            .unwrap()
            .provider_name(),
        "eu-aws"
    );
    assert_eq!(
        router
            .resolve("eu-central-1", &kek_eu_aws_special)
            .unwrap()
            .provider_name(),
        "eu-aws-special"
    );
    assert_eq!(
        router
            .resolve("us-east-1", &kek_us_sim)
            .unwrap()
            .provider_name(),
        "us-default"
    );
    assert_eq!(
        router
            .resolve("eu-central-1", &kek_opaque)
            .unwrap()
            .provider_name(),
        "eu-default"
    );

    // Empty region fails closed.
    assert!(matches!(
        router.resolve("", &kek_eu_bao),
        Err(CryptoError::InvalidInput(_))
    ));

    // Cross-region mismatch fails closed with RegionDenied even for unregistered local regions.
    assert!(matches!(
        router.resolve("us-east-1", &kek_eu_bao),
        Err(CryptoError::RegionDenied { .. })
    ));
    assert!(matches!(
        router.resolve("ap-northeast-1", &kek_eu_aws),
        Err(CryptoError::RegionDenied { .. })
    ));

    // Missing provider for matching region fails closed with NotFound.
    let kek_ap = KekRef::new("openbao://ap-northeast-1/transit/k1").unwrap();
    assert!(matches!(
        router.resolve("ap-northeast-1", &kek_ap),
        Err(CryptoError::NotFound(_))
    ));
}

#[test]
fn parse_openbao_kek_ref_validates_format_and_region() {
    let ok = KekRef::new("openbao://eu-central-1/transit/bedrock-kek").unwrap();
    let parsed = parse_openbao_kek_ref(&ok, "eu-central-1").unwrap();
    assert_eq!(parsed.region, "eu-central-1");
    assert_eq!(parsed.mount, "transit");
    assert_eq!(parsed.key_name, "bedrock-kek");

    let ok_keys = KekRef::new("openbao://us-east-1/transit/keys/t1").unwrap();
    let parsed_keys = parse_openbao_kek_ref(&ok_keys, "us-east-1").unwrap();
    assert_eq!(parsed_keys.mount, "transit");
    assert_eq!(parsed_keys.key_name, "t1");

    assert!(matches!(
        parse_openbao_kek_ref(&ok, "us-east-1"),
        Err(CryptoError::RegionDenied { .. })
    ));
    assert!(matches!(
        parse_openbao_kek_ref(&ok, ""),
        Err(CryptoError::InvalidInput(_))
    ));

    for bad in [
        "sim://eu-central-1/t1",
        "openbao://eu-central-1//bedrock-kek",
        "openbao://eu-central-1/transit/",
        "openbao://eu-central-1/transit/../other",
        "openbao://eu-central-1/transit/./key",
        "openbao://eu-central-1/transit/key?foo=bar",
        "openbao://eu-central-1/transit/key#frag",
        "openbao://eu-central-1/transit/key%2fother",
        "openbao://eu-central-1/transit/a/b",
        "openbao://eu-central-1/transit",
    ] {
        let kek = KekRef::new(bad).unwrap();
        assert!(
            matches!(
                parse_openbao_kek_ref(&kek, "eu-central-1"),
                Err(CryptoError::InvalidInput(_))
            ),
            "expected InvalidInput for {bad}"
        );
    }
}

#[test]
fn parse_kms_arn_validates_format_and_region() {
    let ok = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/abc-123").unwrap();
    let parsed = parse_kms_arn(&ok, "eu-central-1").unwrap();
    assert_eq!(parsed.region, "eu-central-1");
    assert_eq!(parsed.account_id, "123456789012");
    assert_eq!(parsed.resource, "key/abc-123");

    let ok_alias = KekRef::new("arn:aws:kms:us-east-1:123456789012:alias/bedrock-kek").unwrap();
    assert_eq!(
        parse_kms_arn(&ok_alias, "us-east-1").unwrap().resource,
        "alias/bedrock-kek"
    );

    assert!(matches!(
        parse_kms_arn(&ok, "us-east-1"),
        Err(CryptoError::RegionDenied { .. })
    ));

    for bad in [
        "arn:aws-us-gov:kms:eu-central-1:123456789012:key/abc",
        "arn:aws:kms:eu-central-1:12345:key/abc",
        "arn:aws:kms:eu-central-1:12345678901a:key/abc",
        "arn:aws:kms:eu-central-1:123456789012:key/",
        "arn:aws:kms:eu-central-1:123456789012:key/a/b",
        "arn:aws:kms:eu-central-1:123456789012:alias/",
        "arn:aws:kms:eu-central-1:123456789012:alias/a..b",
        "arn:aws:kms:eu-central-1:123456789012:grant/abc",
        "openbao://eu-central-1/transit/k1",
    ] {
        let kek = KekRef::new(bad).unwrap();
        assert!(
            matches!(
                parse_kms_arn(&kek, "eu-central-1"),
                Err(CryptoError::InvalidInput(_))
            ),
            "expected InvalidInput for {bad}"
        );
    }
}

#[test]
fn openbao_json_helpers_and_status_mapping() {
    let dek = Dek::from_bytes([0x42; 32]);
    let enc_body = encode_encrypt_body(&dek);
    let expected_b64 = STANDARD.encode(dek.as_bytes());
    assert_eq!(
        enc_body.as_str(),
        format!("{{\"plaintext\":\"{expected_b64}\"}}")
    );

    let wrapped =
        decode_ciphertext_response(br#"{"data":{"ciphertext":"vault:v1:abc123"}}"#).unwrap();
    assert_eq!(wrapped.as_bytes(), b"vault:v1:abc123");
    assert_eq!(
        encode_decrypt_body(&wrapped),
        r#"{"ciphertext":"vault:v1:abc123"}"#
    );
    assert_eq!(
        encode_rewrap_body(&wrapped),
        r#"{"ciphertext":"vault:v1:abc123"}"#
    );

    for bad in [
        br#"{"data":{"ciphertext":""}}"#.as_slice(),
        br#"{"data":{"ciphertext":"notvault:v1:abc"}}"#.as_slice(),
        br#"{"data":{"ciphertext":"vault:v:abc"}}"#.as_slice(),
        br#"{"data":{"ciphertext":"vault:v1:"}}"#.as_slice(),
        br#"{"data":{}}"#.as_slice(),
        br#"not json"#.as_slice(),
    ] {
        assert!(
            matches!(
                decode_ciphertext_response(bad),
                Err(CryptoError::Corruption(_))
            ),
            "expected Corruption for {}",
            String::from_utf8_lossy(bad)
        );
    }

    let ok_pt = format!(r#"{{"data":{{"plaintext":"{expected_b64}"}}}}"#);
    assert_eq!(
        decode_plaintext_response(ok_pt.as_bytes())
            .unwrap()
            .as_bytes(),
        dek.as_bytes()
    );

    let short_b64 = STANDARD.encode([0x42; 31]);
    let long_b64 = STANDARD.encode([0x42; 33]);
    for bad in [
        r#"{"data":{"plaintext":"%%%bad-base64%%%"}}"#.to_owned(),
        format!(r#"{{"data":{{"plaintext":"{short_b64}"}}}}"#),
        format!(r#"{{"data":{{"plaintext":"{long_b64}"}}}}"#),
        r#"{"data":{}}"#.to_owned(),
    ] {
        assert!(
            matches!(
                decode_plaintext_response(bad.as_bytes()),
                Err(CryptoError::Corruption(_))
            ),
            "expected Corruption for {bad}"
        );
    }

    assert!(matches!(
        map_openbao_status(403, r#"{"errors":["permission denied"]}"#),
        CryptoError::Revoked { .. }
    ));
    assert!(matches!(
        map_openbao_status(404, r#"{"errors":["key not found"]}"#),
        CryptoError::NotFound(_)
    ));
    assert!(matches!(
        map_openbao_status(
            400,
            r#"{"errors":["invalid ciphertext: version not found"]}"#
        ),
        CryptoError::Corruption(_)
    ));
    assert!(matches!(
        map_openbao_status(400, r#"{"errors":["missing plaintext"]}"#),
        CryptoError::InvalidInput(_)
    ));
    assert!(matches!(
        map_openbao_status(429, "rate limited"),
        CryptoError::Unavailable(_)
    ));
    assert!(matches!(
        map_openbao_status(503, "sealed"),
        CryptoError::Unavailable(_)
    ));
    assert!(matches!(
        map_openbao_status(418, "teapot"),
        CryptoError::InvalidInput(_)
    ));
}

#[test]
fn aws_kms_json_helpers_and_error_mapping() {
    let kek = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/k1").unwrap();
    let arn = parse_kms_arn(&kek, "eu-central-1").unwrap();
    let dek = Dek::from_bytes([0x24; 32]);
    let dek_b64 = STANDARD.encode(dek.as_bytes());
    let wrapped = WrappedDek::new(vec![1, 2, 3, 4]).unwrap();
    let wrapped_b64 = STANDARD.encode(wrapped.as_bytes());

    assert_eq!(
        aws_encode_encrypt_body(&arn, &dek).as_str(),
        format!(r#"{{"KeyId":"{}","Plaintext":"{dek_b64}"}}"#, arn.raw)
    );
    assert_eq!(
        aws_encode_decrypt_body(&arn, &wrapped),
        format!(
            r#"{{"KeyId":"{}","CiphertextBlob":"{wrapped_b64}"}}"#,
            arn.raw
        )
    );
    assert_eq!(
        encode_reencrypt_body(&arn, &wrapped),
        format!(
            r#"{{"CiphertextBlob":"{wrapped_b64}","SourceKeyId":"{}","DestinationKeyId":"{}"}}"#,
            arn.raw, arn.raw
        )
    );

    let ct_resp = format!(r#"{{"CiphertextBlob":"{wrapped_b64}"}}"#);
    assert_eq!(
        decode_ciphertext_blob_response(ct_resp.as_bytes())
            .unwrap()
            .as_bytes(),
        wrapped.as_bytes()
    );
    for bad in [
        br#"{"CiphertextBlob":""}"#.as_slice(),
        br#"{"CiphertextBlob":"@@@"}"#.as_slice(),
        br#"{}"#.as_slice(),
    ] {
        assert!(matches!(
            decode_ciphertext_blob_response(bad),
            Err(CryptoError::Corruption(_))
        ));
    }

    let pt_resp = format!(r#"{{"Plaintext":"{dek_b64}"}}"#);
    assert_eq!(
        aws_decode_plaintext_response(pt_resp.as_bytes())
            .unwrap()
            .as_bytes(),
        dek.as_bytes()
    );
    let short_b64 = STANDARD.encode([0x24; 31]);
    for bad in [
        r#"{"Plaintext":"@@@"}"#.to_owned(),
        format!(r#"{{"Plaintext":"{short_b64}"}}"#),
    ] {
        assert!(matches!(
            aws_decode_plaintext_response(bad.as_bytes()),
            Err(CryptoError::Corruption(_))
        ));
    }

    for code in [
        "DisabledException",
        "com.amazonaws.kms#KMSInvalidStateException",
        "AccessDeniedException",
    ] {
        let body = format!(r#"{{"__type":"{code}","message":"blocked"}}"#);
        assert!(matches!(
            map_aws_kms_error(400, body.as_bytes()),
            CryptoError::Revoked { .. }
        ));
    }
    assert!(matches!(
        map_aws_kms_error(
            400,
            br#"{"__type":"NotFoundException","message":"missing"}"#
        ),
        CryptoError::NotFound(_)
    ));
    for code in ["InvalidCiphertextException", "IncorrectKeyException"] {
        let body = format!(r#"{{"__type":"{code}","message":"bad"}}"#);
        assert!(matches!(
            map_aws_kms_error(400, body.as_bytes()),
            CryptoError::Corruption(_)
        ));
    }
    for code in [
        "ThrottlingException",
        "DependencyTimeoutException",
        "KMSInternalException",
    ] {
        let body = format!(r#"{{"__type":"{code}","message":"retry"}}"#);
        assert!(matches!(
            map_aws_kms_error(400, body.as_bytes()),
            CryptoError::Unavailable(_)
        ));
    }
    assert!(matches!(
        map_aws_kms_error(503, b"service unavailable"),
        CryptoError::Unavailable(_)
    ));
}

#[test]
fn sigv4_signing_is_deterministic_and_matches_canonical_hmac() {
    assert_eq!(format_amz_date_ms(0), "19700101T000000Z");
    // 2026-12-23T11:45:00Z = 1_798_026_300 seconds.
    assert_eq!(format_amz_date_ms(1_798_026_300_000), "20261223T114500Z");

    let cfg = AwsKmsConfig {
        region: "eu-central-1".into(),
        endpoint_override: None,
        access_key_id: Zeroizing::new("AKIAEXAMPLE".into()),
        secret_access_key: Zeroizing::new("secret-example-key".into()),
        session_token: Some(Zeroizing::new("tok-123".into())),
        timeout: Duration::from_secs(5),
    };
    let body = br#"{"KeyId":"arn:aws:kms:eu-central-1:123456789012:key/k1"}"#;
    let headers_a = sign_kms_request(
        &cfg,
        "kms.eu-central-1.amazonaws.com",
        "/",
        "TrentService.Encrypt",
        body,
        "20261223T114500Z",
    )
    .unwrap();
    let headers_b = sign_kms_request(
        &cfg,
        "kms.eu-central-1.amazonaws.com",
        "/",
        "TrentService.Encrypt",
        body,
        "20261223T114500Z",
    )
    .unwrap();
    assert_eq!(headers_a, headers_b);

    // Independently compute expected signature from AWS SigV4 spec.
    let payload_hash = hex_lower(&Sha256::digest(body));
    let canonical_headers = format!(
        "content-type:application/x-amz-json-1.1\n\
         host:kms.eu-central-1.amazonaws.com\n\
         x-amz-content-sha256:{payload_hash}\n\
         x-amz-date:20261223T114500Z\n\
         x-amz-security-token:tok-123\n\
         x-amz-target:TrentService.Encrypt\n"
    );
    let signed_headers =
        "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target";
    let canonical_request =
        format!("POST\n/\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = "20261223/eu-central-1/kms/aws4_request";
    let sts = format!(
        "AWS4-HMAC-SHA256\n20261223T114500Z\n{scope}\n{}",
        hex_lower(&Sha256::digest(canonical_request.as_bytes()))
    );
    let hmac = |k: &[u8], m: &[u8]| {
        let mut mac = Hmac::<Sha256>::new_from_slice(k).unwrap();
        mac.update(m);
        mac.finalize().into_bytes().to_vec()
    };
    let k_date = hmac(b"AWS4secret-example-key", b"20261223");
    let k_region = hmac(&k_date, b"eu-central-1");
    let k_service = hmac(&k_region, b"kms");
    let k_signing = hmac(&k_service, b"aws4_request");
    let expected_sig = hex_lower(&hmac(&k_signing, sts.as_bytes()));
    let expected_auth = format!(
        "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/{scope}, SignedHeaders={signed_headers}, Signature={expected_sig}"
    );

    assert_eq!(headers_a.get("authorization"), Some(&expected_auth));
    assert_eq!(
        headers_a.get("x-amz-security-token"),
        Some(&"tok-123".into())
    );
    assert_eq!(headers_a.get("x-amz-content-sha256"), Some(&payload_hash));
    assert!(!headers_a.contains_key("host"));

    assert!(matches!(
        sign_kms_request(
            &cfg,
            "kms.eu-central-1.amazonaws.com",
            "/",
            "TrentService.Encrypt",
            body,
            "bad-date"
        ),
        Err(CryptoError::InvalidInput(_))
    ));
}

#[test]
fn configs_redact_secrets_in_debug() {
    let bao_cfg = OpenBaoTransitConfig {
        region: "eu-central-1".into(),
        addr: "https://bao.eu.internal".into(),
        mount: "transit".into(),
        token: Some(Zeroizing::new("s.super-secret-token".into())),
        token_file: None,
        tls_ca_pem: Some(b"ca-cert-bytes".to_vec()),
        tls_client_cert_pem: Some(b"client-cert-bytes".to_vec()),
        tls_client_key_pem: Some(b"PRIVATE-KEY-SECRET".to_vec()),
        timeout: Duration::from_secs(5),
    };
    let bao_dbg = format!("{bao_cfg:?}");
    assert!(!bao_dbg.contains("super-secret-token"));
    assert!(!bao_dbg.contains("PRIVATE-KEY-SECRET"));
    assert!(bao_dbg.contains("[REDACTED]"));

    let aws_cfg = AwsKmsConfig {
        region: "eu-central-1".into(),
        endpoint_override: None,
        access_key_id: Zeroizing::new("AKIASECRETKEYID".into()),
        secret_access_key: Zeroizing::new("AWSSECRETACCESSKEY".into()),
        session_token: Some(Zeroizing::new("AWSSESSIONTOKEN".into())),
        timeout: Duration::from_secs(5),
    };
    let aws_dbg = format!("{aws_cfg:?}");
    assert!(!aws_dbg.contains("AKIASECRETKEYID"));
    assert!(!aws_dbg.contains("AWSSECRETACCESSKEY"));
    assert!(!aws_dbg.contains("AWSSESSIONTOKEN"));
    assert!(aws_dbg.contains("[REDACTED]"));
}

#[cfg(not(madsim))]
mod http_tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::{Path, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response};
    use axum::routing::post;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use bedrock_lib::crypto::aws_kms::{AwsKmsConfig, AwsKmsProvider};
    use bedrock_lib::crypto::openbao::{OpenBaoTransit, OpenBaoTransitConfig};
    use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};
    use tokio::net::TcpListener;
    use zeroize::Zeroizing;

    #[derive(Clone)]
    struct MockState {
        last_token: Arc<Mutex<Option<String>>>,
        last_target: Arc<Mutex<Option<String>>>,
        last_auth: Arc<Mutex<Option<String>>>,
        last_sec_token: Arc<Mutex<Option<String>>>,
        stored_dek_b64: Arc<Mutex<Option<String>>>,
        mode: Arc<Mutex<&'static str>>,
    }

    impl MockState {
        fn new() -> Self {
            Self {
                last_token: Arc::new(Mutex::new(None)),
                last_target: Arc::new(Mutex::new(None)),
                last_auth: Arc::new(Mutex::new(None)),
                last_sec_token: Arc::new(Mutex::new(None)),
                stored_dek_b64: Arc::new(Mutex::new(None)),
                mode: Arc::new(Mutex::new("ok")),
            }
        }
    }

    async fn spawn_mock(app: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(bedrock_lib::http::serve(listener, app, None, None));
        (format!("http://{addr}"), handle)
    }

    async fn bao_handler(
        State(state): State<MockState>,
        Path((mount, op, key)): Path<(String, String, String)>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        assert_eq!(mount, "transit");
        assert_eq!(key, "bedrock-kek");
        *state.last_token.lock().unwrap() = headers
            .get("x-vault-token")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        match *state.mode.lock().unwrap() {
            "403" => (StatusCode::FORBIDDEN, r#"{"errors":["permission denied"]}"#).into_response(),
            "404" => (StatusCode::NOT_FOUND, r#"{"errors":["missing"]}"#).into_response(),
            "503" => (StatusCode::SERVICE_UNAVAILABLE, "sealed").into_response(),
            "bad_b64" => (StatusCode::OK, r#"{"data":{"plaintext":"@@@"}}"#).into_response(),
            _ => {
                let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
                match op.as_str() {
                    "encrypt" => {
                        *state.stored_dek_b64.lock().unwrap() =
                            Some(json["plaintext"].as_str().unwrap().to_owned());
                        (
                            StatusCode::OK,
                            r#"{"data":{"ciphertext":"vault:v1:wrapped"}}"#,
                        )
                            .into_response()
                    }
                    "decrypt" => {
                        assert!(matches!(
                            json["ciphertext"].as_str(),
                            Some("vault:v1:wrapped" | "vault:v2:rewrapped")
                        ));
                        let pt = state.stored_dek_b64.lock().unwrap().clone().unwrap();
                        (
                            StatusCode::OK,
                            format!(r#"{{"data":{{"plaintext":"{pt}"}}}}"#),
                        )
                            .into_response()
                    }
                    "rewrap" => {
                        assert_eq!(json["ciphertext"].as_str(), Some("vault:v1:wrapped"));
                        (
                            StatusCode::OK,
                            r#"{"data":{"ciphertext":"vault:v2:rewrapped"}}"#,
                        )
                            .into_response()
                    }
                    other => panic!("unexpected op {other}"),
                }
            }
        }
    }

    #[tokio::test]
    async fn openbao_transit_http_round_trip_and_errors() {
        let state = MockState::new();
        let app = Router::new()
            .route("/v1/{mount}/{op}/{key}", post(bao_handler))
            .with_state(state.clone());
        let (addr, server) = spawn_mock(app).await;

        let token_file = tempfile::NamedTempFile::new().unwrap();
        // Test setup: write a temporary OpenBao token file to verify live reload.
        #[allow(clippy::disallowed_methods)]
        std::fs::write(token_file.path(), "  s.token-v1\n").unwrap();

        let provider = OpenBaoTransit::new(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr,
            mount: "transit".into(),
            token: None,
            token_file: Some(token_file.path().to_path_buf()),
            tls_ca_pem: None,
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();

        let kek = KekRef::new("openbao://eu-central-1/transit/bedrock-kek").unwrap();
        let wrong_kek = KekRef::new("openbao://us-east-1/transit/bedrock-kek").unwrap();
        let dek = Dek::from_bytes([0x5a; 32]);

        assert!(matches!(
            provider.wrap(&wrong_kek, &dek).await,
            Err(CryptoError::RegionDenied { .. })
        ));

        let wrapped = provider.wrap(&kek, &dek).await.unwrap();
        assert_eq!(wrapped.as_bytes(), b"vault:v1:wrapped");
        assert_eq!(
            state.last_token.lock().unwrap().as_deref(),
            Some("s.token-v1")
        );

        // Rotate token on disk and confirm the next call picks it up.
        #[allow(clippy::disallowed_methods)]
        std::fs::write(token_file.path(), "s.token-v2").unwrap();
        let unwrapped = provider.unwrap(&kek, &wrapped).await.unwrap();
        assert_eq!(unwrapped.as_bytes(), dek.as_bytes());
        assert_eq!(
            state.last_token.lock().unwrap().as_deref(),
            Some("s.token-v2")
        );

        let rewrapped = provider.rewrap(&kek, &wrapped).await.unwrap();
        assert_eq!(rewrapped.as_bytes(), b"vault:v2:rewrapped");
        assert_eq!(
            provider.unwrap(&kek, &rewrapped).await.unwrap().as_bytes(),
            dek.as_bytes()
        );

        *state.mode.lock().unwrap() = "403";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::Revoked { ref tenant, ref region })
                if tenant == "bedrock-kek" && region == "eu-central-1"
        ));

        *state.mode.lock().unwrap() = "404";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::NotFound(_))
        ));

        *state.mode.lock().unwrap() = "503";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::Unavailable(_))
        ));

        *state.mode.lock().unwrap() = "bad_b64";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::Corruption(_))
        ));

        server.abort();
    }

    async fn kms_handler(
        State(state): State<MockState>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        assert_eq!(
            headers.get("content-type").and_then(|v| v.to_str().ok()),
            Some("application/x-amz-json-1.1")
        );
        let target = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .unwrap()
            .to_owned();
        *state.last_target.lock().unwrap() = Some(target.clone());
        *state.last_auth.lock().unwrap() = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        *state.last_sec_token.lock().unwrap() = headers
            .get("x-amz-security-token")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);

        match *state.mode.lock().unwrap() {
            "disabled" => (
                StatusCode::BAD_REQUEST,
                r#"{"__type":"DisabledException","message":"key disabled"}"#,
            )
                .into_response(),
            "not_found" => (
                StatusCode::BAD_REQUEST,
                r#"{"__type":"NotFoundException","message":"no such key"}"#,
            )
                .into_response(),
            "invalid_ct" => (
                StatusCode::BAD_REQUEST,
                r#"{"__type":"InvalidCiphertextException","message":"corrupt"}"#,
            )
                .into_response(),
            "throttle" => (
                StatusCode::BAD_REQUEST,
                r#"{"__type":"ThrottlingException","message":"slow down"}"#,
            )
                .into_response(),
            _ => {
                let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
                match target.as_str() {
                    "TrentService.Encrypt" => {
                        *state.stored_dek_b64.lock().unwrap() =
                            Some(json["Plaintext"].as_str().unwrap().to_owned());
                        let blob = STANDARD.encode(b"kms-blob-v1");
                        (StatusCode::OK, format!(r#"{{"CiphertextBlob":"{blob}"}}"#))
                            .into_response()
                    }
                    "TrentService.Decrypt" => {
                        let pt = state.stored_dek_b64.lock().unwrap().clone().unwrap();
                        (StatusCode::OK, format!(r#"{{"Plaintext":"{pt}"}}"#)).into_response()
                    }
                    "TrentService.ReEncrypt" => {
                        let blob = STANDARD.encode(b"kms-blob-v2");
                        (StatusCode::OK, format!(r#"{{"CiphertextBlob":"{blob}"}}"#))
                            .into_response()
                    }
                    other => panic!("unexpected target {other}"),
                }
            }
        }
    }

    #[tokio::test]
    async fn aws_kms_http_round_trip_and_errors() {
        let state = MockState::new();
        let app = Router::new()
            .route("/", post(kms_handler))
            .with_state(state.clone());
        let (addr, server) = spawn_mock(app).await;

        let provider = AwsKmsProvider::new(AwsKmsConfig {
            region: "eu-central-1".into(),
            endpoint_override: Some(addr),
            access_key_id: Zeroizing::new("AKIATEST".into()),
            secret_access_key: Zeroizing::new("SECRETTEST".into()),
            session_token: Some(Zeroizing::new("SESSIONTEST".into())),
            timeout: Duration::from_secs(5),
        })
        .unwrap();

        let kek = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/k1").unwrap();
        let wrong_kek = KekRef::new("arn:aws:kms:us-east-1:123456789012:key/k1").unwrap();
        let dek = Dek::from_bytes([0x3c; 32]);

        assert!(matches!(
            provider.wrap(&wrong_kek, &dek).await,
            Err(CryptoError::RegionDenied { .. })
        ));

        let wrapped = provider.wrap(&kek, &dek).await.unwrap();
        assert_eq!(wrapped.as_bytes(), b"kms-blob-v1");
        assert_eq!(
            state.last_target.lock().unwrap().as_deref(),
            Some("TrentService.Encrypt")
        );
        assert!(
            state
                .last_auth
                .lock()
                .unwrap()
                .as_deref()
                .unwrap()
                .starts_with("AWS4-HMAC-SHA256 ")
        );
        assert_eq!(
            state.last_sec_token.lock().unwrap().as_deref(),
            Some("SESSIONTEST")
        );

        let unwrapped = provider.unwrap(&kek, &wrapped).await.unwrap();
        assert_eq!(unwrapped.as_bytes(), dek.as_bytes());
        assert_eq!(
            state.last_target.lock().unwrap().as_deref(),
            Some("TrentService.Decrypt")
        );

        let rewrapped = provider.rewrap(&kek, &wrapped).await.unwrap();
        assert_eq!(rewrapped.as_bytes(), b"kms-blob-v2");
        assert_eq!(
            state.last_target.lock().unwrap().as_deref(),
            Some("TrentService.ReEncrypt")
        );

        *state.mode.lock().unwrap() = "disabled";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::Revoked { ref tenant, ref region })
                if tenant == kek.as_str() && region == "eu-central-1"
        ));

        *state.mode.lock().unwrap() = "not_found";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::NotFound(_))
        ));

        *state.mode.lock().unwrap() = "invalid_ct";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::Corruption(_))
        ));

        *state.mode.lock().unwrap() = "throttle";
        assert!(matches!(
            provider
                .unwrap(&kek, &WrappedDek::new(b"x".to_vec()).unwrap())
                .await,
            Err(CryptoError::Unavailable(_))
        ));

        server.abort();
    }
}
