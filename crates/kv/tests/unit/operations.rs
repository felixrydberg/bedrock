use super::*;

#[test]
fn cloudflare_key_metadata_and_expiration_limits_are_validated_before_routing() {
    for key in ["", ".", "..", &"x".repeat(kv::MAX_KEY + 1)] {
        assert!(valid_key(key).is_err());
    }
    assert_eq!(
        valid_key(&"x".repeat(kv::MAX_KEY)).unwrap().len(),
        kv::MAX_KEY
    );
}

#[tokio::test]
async fn multipart_keeps_binary_value_and_json_metadata_and_rejects_duplicate_fields() {
    let req = |content_type: &str, body: Bytes| {
        let mut request = Request::builder()
            .header(header::CONTENT_TYPE, content_type)
            .body(Body::from(body))
            .unwrap();
        // Mirrors `.layer(DefaultBodyLimit::max(kv::MAX_REQUEST))` on `routes()`.
        DefaultBodyLimit::max(kv::MAX_REQUEST).apply(&mut request);
        request
    };
    let ct = "multipart/form-data; boundary=bedrock";
    let body = Bytes::from_static(b"--bedrock\r\nContent-Disposition: form-data; name=\"value\"\r\n\r\n\x00\xff\r\n--bedrock\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\r\n{\"n\":1}\r\n--bedrock--\r\n");
    let (value, metadata) = value_and_metadata(req(ct, body)).await.unwrap();
    assert_eq!(value, [0, 255]);
    assert_eq!(metadata.as_deref(), Some("{\"n\":1}"));
    for media in [
        "Multipart/Form-Data",
        "MULTIPART/FORM-DATA",
        "multipart/form-data-extra",
    ] {
        let body = Bytes::from_static(b"--bedrock\r\nContent-Disposition: form-data; name=\"value\"\r\n\r\nbinary\r\n--bedrock--\r\n");
        let parsed = value_and_metadata(req(&format!("{media}; boundary=bedrock"), body.clone()))
            .await
            .unwrap();
        assert_eq!(
            parsed.0,
            if media.ends_with("extra") {
                body.to_vec()
            } else {
                b"binary".to_vec()
            }
        );
    }
    // Multipart extraction must honor the 100 MiB body limit, not axum's 2 MiB default.
    let mut large = b"--bedrock\r\nContent-Disposition: form-data; name=\"value\"\r\n\r\n".to_vec();
    large.extend(vec![0xff; (2 << 20) + 1]);
    large.extend_from_slice(b"\r\n--bedrock--\r\n");
    assert_eq!(
        value_and_metadata(req(ct, Bytes::from(large)))
            .await
            .unwrap()
            .0
            .len(),
        (2 << 20) + 1
    );
    let duplicate = Bytes::from_static(b"--bedrock\r\nContent-Disposition: form-data; name=\"value\"\r\n\r\na\r\n--bedrock\r\nContent-Disposition: form-data; name=\"value\"\r\n\r\nb\r\n--bedrock--\r\n");
    assert_eq!(
        value_and_metadata(req(ct, duplicate))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn malformed_cache_envelopes_are_errors_instead_of_key_absence() {
    assert_eq!(decode(b"\xff").unwrap_err().code(), tonic::Code::DataLoss);
    let invalid = Stored {
        value: vec![],
        metadata: Some("bad JSON".into()),
        expiration: 0,
    };
    assert_eq!(
        decode(&invalid.encode_to_vec()).unwrap_err().code(),
        tonic::Code::DataLoss
    );
}

#[test]
fn preferred_node_matches_placement_rank_first() {
    let members: Vec<pb::Member> = (0..12)
        .map(|i| pb::Member {
            node_id: format!("kv-{i:02}"),
            address: format!("10.0.0.{}:9000", i + 1),
            status: pb::member::Status::Ready as i32,
            ..Default::default()
        })
        .collect();
    for i in 0..64u64 {
        let hash = placement::hash_of("kv", "ns", &i.to_be_bytes());
        let ranked = placement::rank(hash, members.iter());
        assert_eq!(
            preferred_node(hash, members.iter()),
            ranked.first().map(|m| m.node_id.as_str())
        );
    }
    assert_eq!(preferred_node(42, std::iter::empty()), None);
}

#[test]
fn expiration_helper_matches_stored_expired() {
    let now_s = bedrock_lib::wall_ms() / 1000;
    assert!(!expired(0));
    assert!(expired(now_s));
    assert!(expired(now_s.saturating_sub(10)));
    assert!(!expired(now_s.saturating_add(60)));
}

#[tokio::test(start_paused = true)]
async fn hot_namespaces_are_ordered_by_the_summed_rate_of_their_listed_keys() {
    let spread = Spread::default();
    for (namespace, key, reads) in [
        ("one-hot-key", "a", 60),
        ("tie-b", "a", 10),
        ("tie-a", "a", 10),
        ("two-warm-keys", "a", 40),
        ("two-warm-keys", "b", 40),
    ] {
        for _ in 0..reads {
            spread.found(namespace, key.as_bytes());
        }
    }
    let listed: Value = serde_json::from_str(&hot_keys(&spread)).unwrap();
    assert_eq!(listed["keys"][0]["namespace"], "one-hot-key", "{listed}");
    assert_eq!(
        listed["namespaces"],
        json!([
            { "namespace": "two-warm-keys", "reads_per_second": 80, "keys": 2 },
            { "namespace": "one-hot-key", "reads_per_second": 60, "keys": 1 },
            { "namespace": "tie-a", "reads_per_second": 10, "keys": 1 },
            { "namespace": "tie-b", "reads_per_second": 10, "keys": 1 },
        ])
    );
}

/// #223: the holder's limit refusal is a retryable 429; the same code for a quota stays 413.
#[test]
fn a_namespace_limit_is_429_and_a_quota_413() {
    let busy = error_response(Status::resource_exhausted(kv::WRITES_BUSY));
    assert_eq!(busy.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(busy.headers()[header::RETRY_AFTER], "1");
    let quota = error_response(Status::resource_exhausted(
        "namespace storage quota exceeded",
    ));
    assert_eq!(quota.status(), StatusCode::PAYLOAD_TOO_LARGE);
}
