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
fn region_key_providers_rejects_malformed_regional_kek_refs() {
    let eu_default: Arc<dyn KeyProvider> = Arc::new(SimKeyProvider::new("eu-default"));
    let router = RegionKeyProviders::new().with_region("eu-central-1", eu_default);

    for bad in [
        "openbao:///transit/k",
        "openbao://eu-central-1",
        "openbao://eu central/transit/k",
        "openbao://eu?x/transit/k",
        "sim://",
        "sim://eu-central-1",
        "arn:aws:kms::123456789012:key/abc",
        "arn:aws:kms:eu-central-1",
        "arn:aws-us-gov:kms:us-gov-west-1:123456789012:key/abc",
        "arn:aws-cn:kms:cn-north-1:123456789012:key/abc",
    ] {
        let kek = KekRef::new(bad).unwrap();
        assert!(
            matches!(
                router.resolve("eu-central-1", &kek),
                Err(CryptoError::InvalidInput(_))
            ),
            "expected InvalidInput for malformed regional kek_ref={bad}"
        );
    }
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
        encode_decrypt_body(&wrapped).unwrap(),
        r#"{"ciphertext":"vault:v1:abc123"}"#
    );
    assert_eq!(
        encode_rewrap_body(&wrapped).unwrap(),
        r#"{"ciphertext":"vault:v1:abc123"}"#
    );
    let bad_utf8 = WrappedDek::new(vec![0xff, 0xfe, 0x00]).unwrap();
    assert!(matches!(
        encode_decrypt_body(&bad_utf8),
        Err(CryptoError::Corruption(_))
    ));
    assert!(matches!(
        encode_rewrap_body(&bad_utf8),
        Err(CryptoError::Corruption(_))
    ));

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
        CryptoError::Unavailable(_)
    ));
    assert!(matches!(
        map_openbao_status(404, r#"{"errors":["key not found"]}"#),
        CryptoError::NotFound(_)
    ));
    assert!(matches!(
        map_openbao_status(400, r#"{"errors":["encryption key not found"]}"#),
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
        map_openbao_status(472, "dr secondary"),
        CryptoError::Unavailable(_)
    ));
    assert!(matches!(
        map_openbao_status(473, "performance standby"),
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
    // One code for a disconnected custom key store, which is retried, and for a key that is going away.
    let invalid_state = |state: &str| {
        let body = format!(
            r#"{{"__type":"KMSInvalidStateException","message":"arn:aws:kms:eu-central-1:1:key/k is {state}."}}"#
        );
        map_aws_kms_error(400, body.as_bytes())
    };
    assert!(matches!(
        invalid_state("unavailable"),
        CryptoError::Unavailable(_)
    ));
    assert!(matches!(
        invalid_state("pending deletion"),
        CryptoError::Revoked { .. }
    ));
    assert!(matches!(
        map_aws_kms_error(
            400,
            br#"{"__type":"NotFoundException","message":"missing"}"#
        ),
        CryptoError::NotFound(_)
    ));
    assert!(matches!(
        map_aws_kms_error(
            400,
            br#"{"__type":"NotFoundException","Message":"capitalized detail"}"#
        ),
        CryptoError::NotFound(ref msg) if msg.contains("capitalized detail")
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
        "KeyUnavailableException",
        "TooManyRequestsException",
        "RequestLimitExceeded",
        "ExpiredTokenException",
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
    // Only AWS's own codes revoke a key: a proxy's 403 and refused node credentials pass.
    for body in [
        "<html>Forbidden</html>",
        r#"{"__type":"InvalidClientTokenId","message":"invalid token"}"#,
    ] {
        assert!(matches!(
            map_aws_kms_error(403, body.as_bytes()),
            CryptoError::Unavailable(_)
        ));
    }
    assert!(matches!(
        map_aws_kms_error(
            403,
            br#"{"__type":"AccessDeniedException","message":"denied"}"#
        ),
        CryptoError::Revoked { .. }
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
        tls_client_key_pem: Some(Zeroizing::new(b"PRIVATE-KEY-SECRET".to_vec())),
        tls_ca_file: None,
        tls_client_cert_file: None,
        tls_client_key_file: None,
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
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::{Path, State};
    use axum::http::{HeaderMap, StatusCode, Uri, header};
    use axum::response::{IntoResponse, Response};
    use axum::routing::post;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use bedrock_lib::crypto::aws_kms::{AwsKmsConfig, AwsKmsProvider, sign_kms_request};
    use bedrock_lib::crypto::openbao::{OpenBaoTransit, OpenBaoTransitConfig};
    use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};
    use hmac::{Hmac, Mac};
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        KeyUsagePurpose, SanType,
    };
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use rustls::server::WebPkiClientVerifier;
    use rustls::{RootCertStore, ServerConfig};
    use sha2::{Digest, Sha256};
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;
    use zeroize::Zeroizing;

    use super::hex_lower;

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

    fn make_ca() -> (Issuer<'static, KeyPair>, String) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let pem = params.self_signed(&key).unwrap().pem();
        (Issuer::new(params, key), pem)
    }

    fn issue_cert(
        issuer: &Issuer<'static, KeyPair>,
        eku: ExtendedKeyUsagePurpose,
    ) -> (String, String) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.subject_alt_names = vec![SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST))];
        params.extended_key_usages = vec![eku];
        let cert = params.signed_by(&key, issuer).unwrap();
        (cert.pem(), key.serialize_pem())
    }

    fn make_mtls_acceptor(
        ca_pem: &str,
        server_cert_pem: &str,
        server_key_pem: &str,
    ) -> TlsAcceptor {
        let chain = CertificateDer::pem_slice_iter(server_cert_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_slice(server_key_pem.as_bytes()).unwrap();
        let mut roots = RootCertStore::empty();
        for root in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            roots.add(root.unwrap()).unwrap();
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .unwrap();
        let server_cfg = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)
            .unwrap();
        TlsAcceptor::from(Arc::new(server_cfg))
    }

    async fn spawn_mtls_mock(
        app: Router,
        acceptor: TlsAcceptor,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let app = app.clone();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    if let Ok(tls_stream) = acceptor.accept(stream).await {
                        let svc = hyper_util::service::TowerToHyperService::new(app);
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(hyper_util::rt::TokioIo::new(tls_stream), svc)
                            .await;
                    }
                });
            }
        });
        (format!("https://{addr}"), handle)
    }

    #[allow(clippy::too_many_arguments)]
    fn expected_sigv4_auth(
        access_key_id: &str,
        secret_access_key: &str,
        region: &str,
        host: &str,
        canonical_uri: &str,
        target: &str,
        amz_date: &str,
        session_token: Option<&str>,
        body: &[u8],
    ) -> String {
        let date_stamp = &amz_date[..8];
        let payload_hash = hex_lower(&Sha256::digest(body));
        let (canonical_headers, signed_headers) = match session_token {
            Some(tok) => (
                format!(
                    "content-type:application/x-amz-json-1.1\n\
                     host:{host}\n\
                     x-amz-content-sha256:{payload_hash}\n\
                     x-amz-date:{amz_date}\n\
                     x-amz-security-token:{tok}\n\
                     x-amz-target:{target}\n"
                ),
                "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target",
            ),
            None => (
                format!(
                    "content-type:application/x-amz-json-1.1\n\
                     host:{host}\n\
                     x-amz-content-sha256:{payload_hash}\n\
                     x-amz-date:{amz_date}\n\
                     x-amz-target:{target}\n"
                ),
                "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-target",
            ),
        };
        let canonical_request = format!(
            "POST\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let scope = format!("{date_stamp}/{region}/kms/aws4_request");
        let sts = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex_lower(&Sha256::digest(canonical_request.as_bytes()))
        );
        let hmac = |k: &[u8], m: &[u8]| {
            let mut mac = Hmac::<Sha256>::new_from_slice(k).unwrap();
            mac.update(m);
            mac.finalize().into_bytes().to_vec()
        };
        let k_date = hmac(
            format!("AWS4{secret_access_key}").as_bytes(),
            date_stamp.as_bytes(),
        );
        let k_region = hmac(&k_date, region.as_bytes());
        let k_service = hmac(&k_region, b"kms");
        let k_signing = hmac(&k_service, b"aws4_request");
        let sig = hex_lower(&hmac(&k_signing, sts.as_bytes()));
        format!(
            "AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
        )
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
            "400_missing_key" => (
                StatusCode::BAD_REQUEST,
                r#"{"errors":["encryption key not found"]}"#,
            )
                .into_response(),
            "472" => (StatusCode::from_u16(472).unwrap(), "dr secondary").into_response(),
            "473" => (StatusCode::from_u16(473).unwrap(), "perf standby").into_response(),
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

        let provider = OpenBaoTransit::new_insecure_for_tests(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr,
            mount: "transit".into(),
            token: None,
            token_file: Some(token_file.path().to_path_buf()),
            tls_ca_pem: None,
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();

        let kek = KekRef::new("openbao://eu-central-1/transit/bedrock-kek").unwrap();
        let wrong_kek = KekRef::new("openbao://us-east-1/transit/bedrock-kek").unwrap();
        let wrong_mount_kek = KekRef::new("openbao://eu-central-1/other/bedrock-kek").unwrap();
        let dek = Dek::from_bytes([0x5a; 32]);

        assert!(matches!(
            provider.wrap(&wrong_kek, &dek).await,
            Err(CryptoError::RegionDenied { .. })
        ));
        assert!(matches!(
            provider.wrap(&wrong_mount_kek, &dek).await,
            Err(CryptoError::InvalidInput(_))
        ));

        let bad_utf8 = WrappedDek::new(vec![0xff, 0xfe, 0x00]).unwrap();
        assert!(matches!(
            provider.unwrap(&kek, &bad_utf8).await,
            Err(CryptoError::Corruption(_))
        ));
        assert!(matches!(
            provider.rewrap(&kek, &bad_utf8).await,
            Err(CryptoError::Corruption(_))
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
            Err(CryptoError::Unavailable(_))
        ));

        *state.mode.lock().unwrap() = "404";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::NotFound(_))
        ));

        *state.mode.lock().unwrap() = "400_missing_key";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::NotFound(_))
        ));

        *state.mode.lock().unwrap() = "472";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::Unavailable(_))
        ));

        *state.mode.lock().unwrap() = "473";
        assert!(matches!(
            provider.unwrap(&kek, &wrapped).await,
            Err(CryptoError::Unavailable(_))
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
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        assert_eq!(
            headers.get("content-type").and_then(|v| v.to_str().ok()),
            Some("application/x-amz-json-1.1")
        );
        let host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap();
        assert_eq!(host, host.to_ascii_lowercase());
        let amz_date = headers
            .get("x-amz-date")
            .and_then(|v| v.to_str().ok())
            .unwrap();
        let payload_hash = headers
            .get("x-amz-content-sha256")
            .and_then(|v| v.to_str().ok())
            .unwrap();
        assert_eq!(payload_hash, hex_lower(&Sha256::digest(&body)));

        let target = headers
            .get("x-amz-target")
            .and_then(|v| v.to_str().ok())
            .unwrap()
            .to_owned();
        let sec_token = headers
            .get("x-amz-security-token")
            .and_then(|v| v.to_str().ok());
        let auth = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap();
        let expected_auth = expected_sigv4_auth(
            "AKIATEST",
            "SECRETTEST",
            "eu-central-1",
            host,
            uri.path(),
            &target,
            amz_date,
            sec_token,
            &body,
        );
        assert_eq!(auth, expected_auth, "SigV4 signature mismatch on wire");

        *state.last_target.lock().unwrap() = Some(target.clone());
        *state.last_auth.lock().unwrap() = Some(auth.to_owned());
        *state.last_sec_token.lock().unwrap() = sec_token.map(str::to_owned);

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

        let provider = AwsKmsProvider::new_insecure_for_tests(AwsKmsConfig {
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

    #[tokio::test]
    async fn aws_kms_sigv4_endpoint_normalization_and_custom_path() {
        // Explicit default port (:443 / :80) is stripped and host is lowercased for SigV4.
        let cfg_443 = AwsKmsConfig {
            region: "eu-central-1".into(),
            endpoint_override: Some("https://KMS.EU-CENTRAL-1.AMAZONAWS.COM:443/v1".into()),
            access_key_id: Zeroizing::new("AKIATEST".into()),
            secret_access_key: Zeroizing::new("SECRETTEST".into()),
            session_token: None,
            timeout: Duration::from_secs(5),
        };
        let provider_443 = AwsKmsProvider::new(cfg_443.clone()).unwrap();
        assert_eq!(provider_443.host(), "kms.eu-central-1.amazonaws.com");
        assert_eq!(provider_443.canonical_uri(), "/v1");

        let body = br#"{"KeyId":"arn:aws:kms:eu-central-1:123456789012:key/k1"}"#;
        let signed = sign_kms_request(
            &cfg_443,
            provider_443.host(),
            provider_443.canonical_uri(),
            "TrentService.Encrypt",
            body,
            "20261223T114500Z",
        )
        .unwrap();
        assert_eq!(
            signed.get("authorization").map(String::as_str),
            Some(
                expected_sigv4_auth(
                    "AKIATEST",
                    "SECRETTEST",
                    "eu-central-1",
                    "kms.eu-central-1.amazonaws.com",
                    "/v1",
                    "TrentService.Encrypt",
                    "20261223T114500Z",
                    None,
                    body,
                )
                .as_str()
            )
        );

        let provider_80 = AwsKmsProvider::new_insecure_for_tests(AwsKmsConfig {
            endpoint_override: Some("http://KMS.LOCAL:80".into()),
            ..cfg_443.clone()
        })
        .unwrap();
        assert_eq!(provider_80.host(), "kms.local");
        assert_eq!(provider_80.canonical_uri(), "/");

        let provider_custom_port = AwsKmsProvider::new(AwsKmsConfig {
            endpoint_override: Some("https://KMS.LOCAL:8443/proxy".into()),
            ..cfg_443
        })
        .unwrap();
        assert_eq!(provider_custom_port.host(), "kms.local:8443");
        assert_eq!(provider_custom_port.canonical_uri(), "/proxy");

        // Live wire verification against a non-root endpoint path without session token.
        let state = MockState::new();
        let app = Router::new()
            .route("/custom/kms", post(kms_handler))
            .with_state(state.clone());
        let (addr, server) = spawn_mock(app).await;
        let provider = AwsKmsProvider::new_insecure_for_tests(AwsKmsConfig {
            region: "eu-central-1".into(),
            endpoint_override: Some(format!("{addr}/custom/kms")),
            access_key_id: Zeroizing::new("AKIATEST".into()),
            secret_access_key: Zeroizing::new("SECRETTEST".into()),
            session_token: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let kek = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/k1").unwrap();
        let dek = Dek::from_bytes([0x19; 32]);
        let wrapped = provider.wrap(&kek, &dek).await.unwrap();
        assert_eq!(
            provider.unwrap(&kek, &wrapped).await.unwrap().as_bytes(),
            dek.as_bytes()
        );
        assert_eq!(state.last_sec_token.lock().unwrap().as_deref(), None);
        server.abort();
    }

    #[tokio::test]
    async fn providers_fail_closed_on_http_redirects() {
        let followed = Arc::new(AtomicBool::new(false));
        let target_app = Router::new().fallback({
            let followed = Arc::clone(&followed);
            move || {
                let followed = Arc::clone(&followed);
                async move {
                    followed.store(true, Ordering::SeqCst);
                    StatusCode::OK
                }
            }
        });
        let (target_addr, target_server) = spawn_mock(target_app).await;

        let bao_location = format!("{target_addr}/v1/transit/encrypt/bedrock-kek");
        let bao_redirect_app = Router::new().route(
            "/v1/{mount}/{op}/{key}",
            post(move || {
                let loc = bao_location.clone();
                async move { (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, loc)]) }
            }),
        );
        let (bao_addr, bao_server) = spawn_mock(bao_redirect_app).await;

        let bao = OpenBaoTransit::new_insecure_for_tests(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr: bao_addr,
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.do-not-leak".into())),
            token_file: None,
            tls_ca_pem: None,
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let bao_kek = KekRef::new("openbao://eu-central-1/transit/bedrock-kek").unwrap();
        let dek = Dek::from_bytes([0x77; 32]);
        assert!(matches!(
            bao.wrap(&bao_kek, &dek).await,
            Err(CryptoError::Unavailable(_))
        ));
        assert!(
            !followed.load(Ordering::SeqCst),
            "OpenBao client must never follow redirects"
        );

        let kms_location = format!("{target_addr}/");
        let kms_redirect_app = Router::new().route(
            "/",
            post(move || {
                let loc = kms_location.clone();
                async move { (StatusCode::FOUND, [(header::LOCATION, loc)]) }
            }),
        );
        let (kms_addr, kms_server) = spawn_mock(kms_redirect_app).await;

        let kms = AwsKmsProvider::new_insecure_for_tests(AwsKmsConfig {
            region: "eu-central-1".into(),
            endpoint_override: Some(kms_addr),
            access_key_id: Zeroizing::new("AKIATEST".into()),
            secret_access_key: Zeroizing::new("SECRETTEST".into()),
            session_token: Some(Zeroizing::new("SESSIONTEST".into())),
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let kms_kek = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/k1").unwrap();
        assert!(matches!(
            kms.wrap(&kms_kek, &dek).await,
            Err(CryptoError::Unavailable(_))
        ));
        assert!(
            !followed.load(Ordering::SeqCst),
            "AWS KMS client must never follow redirects"
        );

        bao_server.abort();
        kms_server.abort();
        target_server.abort();
    }

    #[tokio::test]
    async fn openbao_mtls_handshake_and_private_ca_pinning() {
        let (ca_a, ca_a_pem) = make_ca();
        let (ca_b, ca_b_pem) = make_ca();
        let (server_cert_a, server_key_a) = issue_cert(&ca_a, ExtendedKeyUsagePurpose::ServerAuth);
        let (client_cert_a, client_key_a) = issue_cert(&ca_a, ExtendedKeyUsagePurpose::ClientAuth);
        let (client_cert_b, client_key_b) = issue_cert(&ca_b, ExtendedKeyUsagePurpose::ClientAuth);

        let state = MockState::new();
        let app = Router::new()
            .route("/v1/{mount}/{op}/{key}", post(bao_handler))
            .with_state(state);
        let acceptor = make_mtls_acceptor(&ca_a_pem, &server_cert_a, &server_key_a);
        let (addr, server) = spawn_mtls_mock(app, acceptor).await;

        let kek = KekRef::new("openbao://eu-central-1/transit/bedrock-kek").unwrap();
        let dek = Dek::from_bytes([0xa5; 32]);

        // Matching private CA + valid client certificate succeeds end-to-end.
        let ok_client = OpenBaoTransit::new(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr: addr.clone(),
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.mtls-token".into())),
            token_file: None,
            tls_ca_pem: Some(ca_a_pem.as_bytes().to_vec()),
            tls_client_cert_pem: Some(client_cert_a.as_bytes().to_vec()),
            tls_client_key_pem: Some(Zeroizing::new(client_key_a.as_bytes().to_vec())),
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let wrapped = ok_client.wrap(&kek, &dek).await.unwrap();
        assert_eq!(
            ok_client.unwrap(&kek, &wrapped).await.unwrap().as_bytes(),
            dek.as_bytes()
        );

        // Pinning a different CA fails server certificate verification.
        let wrong_ca = OpenBaoTransit::new(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr: addr.clone(),
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.mtls-token".into())),
            token_file: None,
            tls_ca_pem: Some(ca_b_pem.as_bytes().to_vec()),
            tls_client_cert_pem: Some(client_cert_a.as_bytes().to_vec()),
            tls_client_key_pem: Some(Zeroizing::new(client_key_a.as_bytes().to_vec())),
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        assert!(matches!(
            wrong_ca.wrap(&kek, &dek).await,
            Err(CryptoError::Unavailable(_))
        ));

        // Omitting client certificate fails mTLS server verification.
        let no_client_cert = OpenBaoTransit::new(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr: addr.clone(),
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.mtls-token".into())),
            token_file: None,
            tls_ca_pem: Some(ca_a_pem.as_bytes().to_vec()),
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        assert!(matches!(
            no_client_cert.wrap(&kek, &dek).await,
            Err(CryptoError::Unavailable(_))
        ));

        // Client certificate signed by an untrusted CA fails mTLS server verification.
        let wrong_client_cert = OpenBaoTransit::new(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr,
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.mtls-token".into())),
            token_file: None,
            tls_ca_pem: Some(ca_a_pem.as_bytes().to_vec()),
            tls_client_cert_pem: Some(client_cert_b.as_bytes().to_vec()),
            tls_client_key_pem: Some(Zeroizing::new(client_key_b.as_bytes().to_vec())),
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        assert!(matches!(
            wrong_client_cert.wrap(&kek, &dek).await,
            Err(CryptoError::Unavailable(_))
        ));

        server.abort();
    }

    #[test]
    fn constructors_reject_invalid_configs() {
        let base_bao = || OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr: "https://bao.eu.internal".into(),
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.valid".into())),
            token_file: None,
            tls_ca_pem: None,
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        };

        for bad_region in ["", ".", "..", "eu%2f1", "eu central", "eu\n1", "eu/1"] {
            let mut cfg = base_bao();
            cfg.region = bad_region.into();
            assert!(
                matches!(OpenBaoTransit::new(cfg), Err(CryptoError::InvalidInput(_))),
                "expected InvalidInput for bao region={bad_region:?}"
            );
        }
        for bad_mount in ["", ".", "..", "a/b", "transit%2f", "tr ansit", "transit\r"] {
            let mut cfg = base_bao();
            cfg.mount = bad_mount.into();
            assert!(
                matches!(OpenBaoTransit::new(cfg), Err(CryptoError::InvalidInput(_))),
                "expected InvalidInput for bao mount={bad_mount:?}"
            );
        }
        for bad_addr in [
            "http://bao.eu.internal",
            "ftp://bao.eu.internal",
            "bao.eu.internal",
            "https://",
            "https://bao.eu.internal?q=1",
            "https://bao.eu.internal#frag",
            "https://user:pass@bao.eu.internal",
            "https://user@bao.eu.internal",
            "https://bao.eu.internal /v1",
            "https://bao.eu.internal\n",
        ] {
            let mut cfg = base_bao();
            cfg.addr = bad_addr.into();
            assert!(
                matches!(OpenBaoTransit::new(cfg), Err(CryptoError::InvalidInput(_))),
                "expected InvalidInput for bao addr={bad_addr:?}"
            );
        }
        for bad_token in ["", "   ", "\t\n"] {
            let mut cfg = base_bao();
            cfg.token = Some(Zeroizing::new(bad_token.into()));
            assert!(
                matches!(OpenBaoTransit::new(cfg), Err(CryptoError::InvalidInput(_))),
                "expected InvalidInput for bao token={bad_token:?}"
            );
        }
        {
            let mut cfg = base_bao();
            cfg.timeout = Duration::ZERO;
            assert!(matches!(
                OpenBaoTransit::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));
        }
        {
            let mut cfg = base_bao();
            cfg.tls_client_cert_pem = Some(b"cert".to_vec());
            assert!(matches!(
                OpenBaoTransit::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));
        }
        {
            let mut cfg = base_bao();
            cfg.tls_client_key_pem = Some(Zeroizing::new(b"key".to_vec()));
            assert!(matches!(
                OpenBaoTransit::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));
        }
        {
            let mut cfg = base_bao();
            cfg.tls_ca_pem = Some(Vec::new());
            assert!(matches!(
                OpenBaoTransit::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));
        }

        let base_aws = || AwsKmsConfig {
            region: "eu-central-1".into(),
            endpoint_override: None,
            access_key_id: Zeroizing::new("AKIATEST".into()),
            secret_access_key: Zeroizing::new("SECRETTEST".into()),
            session_token: Some(Zeroizing::new("SESSIONTEST".into())),
            timeout: Duration::from_secs(5),
        };
        for bad_region in ["", "eu central", "eu\n1"] {
            let mut cfg = base_aws();
            cfg.region = bad_region.into();
            assert!(
                matches!(AwsKmsProvider::new(cfg), Err(CryptoError::InvalidInput(_))),
                "expected InvalidInput for aws region={bad_region:?}"
            );
        }
        for bad_cred in ["", "   "] {
            let mut cfg = base_aws();
            cfg.access_key_id = Zeroizing::new(bad_cred.into());
            assert!(matches!(
                AwsKmsProvider::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));

            let mut cfg = base_aws();
            cfg.secret_access_key = Zeroizing::new(bad_cred.into());
            assert!(matches!(
                AwsKmsProvider::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));

            let mut cfg = base_aws();
            cfg.session_token = Some(Zeroizing::new(bad_cred.into()));
            assert!(matches!(
                AwsKmsProvider::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));
        }
        {
            let mut cfg = base_aws();
            cfg.timeout = Duration::ZERO;
            assert!(matches!(
                AwsKmsProvider::new(cfg),
                Err(CryptoError::InvalidInput(_))
            ));
        }
        for bad_ep in [
            "http://kms.local",
            "ftp://kms.local",
            "https://",
            "https://user:pass@kms.local",
            "https://user@kms.local",
            "https://kms.local/?a=1",
            "https://kms.local/#frag",
            "https://kms.local /",
            "https://kms.local\n",
        ] {
            let mut cfg = base_aws();
            cfg.endpoint_override = Some(bad_ep.into());
            assert!(
                matches!(AwsKmsProvider::new(cfg), Err(CryptoError::InvalidInput(_))),
                "expected InvalidInput for aws endpoint={bad_ep:?}"
            );
        }
    }

    #[tokio::test]
    async fn oversized_ok_and_error_responses_are_rejected() {
        let big = "x".repeat(64 * 1024 + 1);
        let big_ok = big.clone();
        let big_err = big.clone();
        let app = Router::new()
            .route(
                "/v1/{mount}/{op}/{key}",
                post(
                    move |axum::extract::Path((_, _, key)): axum::extract::Path<(
                        String,
                        String,
                        String,
                    )>| {
                        let ok_body = big_ok.clone();
                        let err_body = big_err.clone();
                        async move {
                            if key == "err" {
                                (StatusCode::BAD_GATEWAY, err_body)
                            } else {
                                (StatusCode::OK, ok_body)
                            }
                        }
                    },
                ),
            )
            .route(
                "/kms-ok",
                post({
                    let body = big.clone();
                    move || {
                        let body = body.clone();
                        async move { (StatusCode::OK, body) }
                    }
                }),
            )
            .route(
                "/kms-err",
                post({
                    let body = big.clone();
                    move || {
                        let body = body.clone();
                        async move { (StatusCode::BAD_REQUEST, body) }
                    }
                }),
            );
        let (addr, server) = spawn_mock(app).await;
        let dek = Dek::from_bytes([0x42; 32]);

        let bao = OpenBaoTransit::new_insecure_for_tests(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr: addr.clone(),
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.test".into())),
            token_file: None,
            tls_ca_pem: None,
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let bao_ok_kek = KekRef::new("openbao://eu-central-1/transit/ok").unwrap();
        let bao_err_kek = KekRef::new("openbao://eu-central-1/transit/err").unwrap();
        assert!(matches!(
            bao.wrap(&bao_ok_kek, &dek).await,
            Err(CryptoError::Unavailable(msg)) if msg.contains("exceeded")
        ));
        assert!(matches!(
            bao.wrap(&bao_err_kek, &dek).await,
            Err(CryptoError::Unavailable(msg)) if msg.contains("exceeded")
        ));

        let kms_kek = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/k1").unwrap();
        for path in ["/kms-ok", "/kms-err"] {
            let kms = AwsKmsProvider::new_insecure_for_tests(AwsKmsConfig {
                region: "eu-central-1".into(),
                endpoint_override: Some(format!("{addr}{path}")),
                access_key_id: Zeroizing::new("AKIATEST".into()),
                secret_access_key: Zeroizing::new("SECRETTEST".into()),
                session_token: None,
                timeout: Duration::from_secs(5),
            })
            .unwrap();
            assert!(
                matches!(
                    kms.wrap(&kms_kek, &dek).await,
                    Err(CryptoError::Unavailable(msg)) if msg.contains("exceeded")
                ),
                "expected oversized response rejection for {path}"
            );
        }

        server.abort();
    }

    #[tokio::test]
    async fn openbao_reloads_renewed_mtls_client_certificate() {
        let (ca_a, ca_a_pem) = make_ca();
        let (ca_b, _ca_b_pem) = make_ca();
        let (server_cert_a, server_key_a) = issue_cert(&ca_a, ExtendedKeyUsagePurpose::ServerAuth);
        let (client_cert_a, client_key_a) = issue_cert(&ca_a, ExtendedKeyUsagePurpose::ClientAuth);
        let (client_cert_b, client_key_b) = issue_cert(&ca_b, ExtendedKeyUsagePurpose::ClientAuth);

        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("client.crt");
        let key_path = dir.path().join("client.key");
        // Test setup: write temporary mTLS files to exercise live certificate reload.
        #[allow(clippy::disallowed_methods)]
        {
            std::fs::write(&ca_path, &ca_a_pem).unwrap();
            std::fs::write(&cert_path, &client_cert_b).unwrap();
            std::fs::write(&key_path, &client_key_b).unwrap();
        }

        let state = MockState::new();
        let app = Router::new()
            .route("/v1/{mount}/{op}/{key}", post(bao_handler))
            .with_state(state);
        let acceptor = make_mtls_acceptor(&ca_a_pem, &server_cert_a, &server_key_a);
        let (addr, server) = spawn_mtls_mock(app, acceptor).await;

        let provider = OpenBaoTransit::new(OpenBaoTransitConfig {
            region: "eu-central-1".into(),
            addr,
            mount: "transit".into(),
            token: Some(Zeroizing::new("s.mtls-reload".into())),
            token_file: None,
            tls_ca_pem: None,
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            tls_ca_file: Some(ca_path),
            tls_client_cert_file: Some(cert_path.clone()),
            tls_client_key_file: Some(key_path.clone()),
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let kek = KekRef::new("openbao://eu-central-1/transit/bedrock-kek").unwrap();
        let dek = Dek::from_bytes([0xb4; 32]);

        assert!(matches!(
            provider.wrap(&kek, &dek).await,
            Err(CryptoError::Unavailable(_))
        ));

        // Replace client cert/key on disk with trusted credentials; next call reloads live.
        #[allow(clippy::disallowed_methods)]
        {
            std::fs::write(&cert_path, &client_cert_a).unwrap();
            std::fs::write(&key_path, &client_key_a).unwrap();
        }
        let wrapped = provider.wrap(&kek, &dek).await.unwrap();
        assert_eq!(
            provider.unwrap(&kek, &wrapped).await.unwrap().as_bytes(),
            dek.as_bytes()
        );
        server.abort();
    }

    #[test]
    fn crypto_config_maps_bedrock_region_to_aws_region() {
        let cfg: bedrock_lib::crypto::CryptoConfig = serde_json::from_value(serde_json::json!({
            "openbao": {
                "eu": {
                    "addr": "https://bao.eu.internal",
                    "token": "s.valid"
                }
            },
            "aws_kms": {
                "eu": {
                    "aws_region": "eu-central-1",
                    "access_key_id": "AKIA",
                    "secret_access_key": "SECRET"
                }
            }
        }))
        .unwrap();
        let providers = cfg.build_for_region("eu").unwrap();
        let eu_aws = KekRef::new("arn:aws:kms:eu-central-1:123456789012:key/k1").unwrap();
        let eu_bao = KekRef::new("openbao://eu/transit/bedrock-kek").unwrap();
        let us_aws = KekRef::new("arn:aws:kms:us-east-1:123456789012:key/k1").unwrap();
        assert_eq!(
            providers.resolve("eu", &eu_aws).unwrap().provider_name(),
            "aws-kms"
        );
        assert_eq!(
            providers.resolve("eu", &eu_bao).unwrap().provider_name(),
            "openbao"
        );
        assert!(matches!(
            providers.resolve("eu", &us_aws),
            Err(CryptoError::RegionDenied { .. })
        ));
    }
}
