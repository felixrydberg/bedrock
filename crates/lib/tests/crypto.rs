use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::crypto::aead::{
    Aad, HEADER_LEN, MIN_CIPHERTEXT_LEN, NONCE_LEN, decrypt, derive_subkey, encrypt,
    peek_key_version,
};
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig, DekScope};
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{
    CryptoError, Dek, DerivedKey, KekRef, KeyProvider, KeyState, KeyVersion, WrappedDek,
};
use bedrock_lib::storage::StorageError;
use tokio::sync::Notify;

#[test]
fn branded_types_validate_and_redact_debug() {
    assert!(KeyVersion::new(0).is_err());
    assert_eq!(KeyVersion::first().get(), 1);
    assert_eq!(KeyVersion::new(7).unwrap().get(), 7);

    assert!(WrappedDek::new(Vec::new()).is_err());
    let wrapped = WrappedDek::new(vec![1, 2, 3]).unwrap();
    assert_eq!(wrapped.as_bytes(), &[1, 2, 3]);
    assert_eq!(wrapped.into_bytes(), vec![1, 2, 3]);

    assert!(KekRef::new("").is_err());
    assert!(KekRef::new("bad\nref").is_err());
    assert!(KekRef::new("bad\0ref").is_err());
    let kek = KekRef::new("sim://us-east-1/tenant-a").unwrap();
    assert_eq!(kek.as_str(), "sim://us-east-1/tenant-a");

    assert_ne!(KeyState::Active, KeyState::Revoked);

    let dek = Dek::from_bytes([0xab; 32]);
    assert_eq!(format!("{dek:?}"), "Dek([REDACTED])");
    assert!(!format!("{dek:?}").contains("ab"));

    let derived = DerivedKey::from_bytes([0xcd; 32]);
    assert_eq!(format!("{derived:?}"), "DerivedKey([REDACTED])");
    assert!(!format!("{derived:?}").contains("cd"));
}

#[tokio::test]
async fn aead_round_trip_and_nonce_uniqueness() {
    let dek = Dek::from_bytes([0x42; 32]);
    let key = derive_subkey(&dek, "actor_page", "actor-1");
    let ver = KeyVersion::new(3).unwrap();
    let aad = Aad::actor_page("actor-1", 9, ver);

    let payloads = [vec![], vec![0x5a; 4096], vec![0x33; 65 * 1024]];
    for plaintext in payloads {
        let ct = encrypt(&key, ver, &aad, &plaintext).unwrap();
        assert_eq!(ct.len(), HEADER_LEN + plaintext.len() + 16);
        assert_eq!(peek_key_version(&ct).unwrap(), ver);
        let (got_ver, got_pt) = decrypt(&key, Some(ver), &aad, &ct).unwrap();
        assert_eq!(got_ver, ver);
        assert_eq!(got_pt.as_slice(), plaintext.as_slice());
        let (got_ver_none, got_pt_none) = decrypt(&key, None, &aad, &ct).unwrap();
        assert_eq!(got_ver_none, ver);
        assert_eq!(got_pt_none.as_slice(), plaintext.as_slice());
    }

    let mut nonces = BTreeSet::new();
    for _ in 0..64 {
        let ct = encrypt(&key, ver, &aad, b"identical").unwrap();
        nonces.insert(ct[10..10 + NONCE_LEN].to_vec());
    }
    assert_eq!(nonces.len(), 64);
}

#[tokio::test]
async fn aead_rejects_bit_flips_in_every_region_and_truncations() {
    let dek = Dek::from_bytes([0x11; 32]);
    let key = derive_subkey(&dek, "worker_secret", "w-1");
    let ver = KeyVersion::first();
    let aad = Aad::worker_secret("t-1", "w-1", 1, "us-east-1", false);
    let ct = encrypt(&key, ver, &aad, b"secret-payload-value").unwrap();

    // Regions: magic (0..4), format_version (4), cipher (5), key_version (6..10),
    // nonce (10..34), ciphertext (34..len-16), tag (len-16..len).
    for idx in 0..ct.len() {
        let mut flipped = ct.clone();
        flipped[idx] ^= 0x01;
        assert!(
            matches!(
                decrypt(&key, Some(ver), &aad, &flipped),
                Err(CryptoError::Corruption(_))
            ),
            "bit flip at byte {idx} must fail with expected_version"
        );
        assert!(
            matches!(
                decrypt(&key, None, &aad, &flipped),
                Err(CryptoError::Corruption(_))
            ),
            "bit flip at byte {idx} must fail even without expected_version"
        );
    }

    for len in [0, 3, 4, 5, 9, 10, 33, HEADER_LEN, MIN_CIPHERTEXT_LEN - 1] {
        assert!(matches!(
            decrypt(&key, Some(ver), &aad, &ct[..len]),
            Err(CryptoError::Corruption(_))
        ));
        assert!(matches!(
            peek_key_version(&ct[..len]),
            Err(CryptoError::Corruption(_))
        ));
    }

    let mut bad_magic = ct.clone();
    bad_magic[0] ^= 0xff;
    assert!(matches!(
        peek_key_version(&bad_magic),
        Err(CryptoError::Corruption(_))
    ));

    let mut bad_version = ct.clone();
    bad_version[4] = 2;
    assert!(matches!(
        peek_key_version(&bad_version),
        Err(CryptoError::Corruption(_))
    ));

    let mut bad_cipher = ct.clone();
    bad_cipher[5] = 2;
    assert!(matches!(
        peek_key_version(&bad_cipher),
        Err(CryptoError::Corruption(_))
    ));

    let mut zero_kv = ct;
    zero_kv[6..10].copy_from_slice(&0u32.to_be_bytes());
    assert!(matches!(
        peek_key_version(&zero_kv),
        Err(CryptoError::Corruption(_))
    ));
}

#[tokio::test]
async fn aead_rejects_aad_mismatches() {
    let dek = Dek::from_bytes([0x22; 32]);
    let key = derive_subkey(&dek, "aad_test", "scope");
    let v1 = KeyVersion::first();
    let v2 = KeyVersion::new(2).unwrap();

    let cases = [
        (
            Aad::actor_page("a1", 1, v1),
            vec![
                Aad::actor_page("a2", 1, v1),
                Aad::actor_page("a1", 2, v1),
                Aad::actor_page("a1", 1, v2),
            ],
        ),
        (
            Aad::actor_meta("a1", b"k1", v1),
            vec![
                Aad::actor_meta("a2", b"k1", v1),
                Aad::actor_meta("a1", b"k2", v1),
                Aad::actor_meta("a1", b"k1", v2),
            ],
        ),
        (
            Aad::kv_value("ns1", b"k1", v1),
            vec![
                Aad::kv_value("ns2", b"k1", v1),
                Aad::kv_value("ns1", b"k2", v1),
                Aad::kv_value("ns1", b"k1", v2),
            ],
        ),
        (
            Aad::kv_event("ns1", 10, v1),
            vec![
                Aad::kv_event("ns2", 10, v1),
                Aad::kv_event("ns1", 11, v1),
                Aad::kv_event("ns1", 10, v2),
            ],
        ),
        (
            Aad::worker_secret("t1", "w1", 5, "us-east-1", false),
            vec![
                Aad::worker_secret("t2", "w1", 5, "us-east-1", false),
                Aad::worker_secret("t1", "w2", 5, "us-east-1", false),
                Aad::worker_secret("t1", "w1", 6, "us-east-1", false),
                Aad::worker_secret("t1", "w1", 5, "eu-central-1", false),
                Aad::worker_secret("t1", "w1", 5, "us-east-1", true),
            ],
        ),
        (
            Aad::worker_secret("t1", "w1", 5, "eu-central-1", true),
            vec![
                Aad::worker_secret("t1", "w1", 5, "eu-central-1", false),
                Aad::worker_secret("t1", "w1", 5, "us-east-1", true),
            ],
        ),
        (
            Aad::worker_secret("ab", "c", 1, "us-east-1", false),
            vec![Aad::worker_secret("a", "bc", 1, "us-east-1", false)],
        ),
        (
            Aad::actor_meta("id", b"k", v1),
            vec![Aad::kv_value("id", b"k", v1)],
        ),
        (
            Aad::analytics_wal("t1", "d1", 1, 7, v1),
            vec![
                Aad::analytics_wal("t2", "d1", 1, 7, v1),
                Aad::analytics_wal("t1", "d2", 1, 7, v1),
                Aad::analytics_wal("t1", "d1", 2, 7, v1),
                Aad::analytics_wal("t1", "d1", 1, 8, v1),
                Aad::analytics_wal("t1", "d1", 1, 7, v2),
            ],
        ),
    ];

    for (good, bad_list) in cases {
        let ct = encrypt(&key, v1, &good, b"value").unwrap();
        assert!(decrypt(&key, Some(v1), &good, &ct).is_ok());
        for bad in bad_list {
            assert!(matches!(
                decrypt(&key, Some(v1), &bad, &ct),
                Err(CryptoError::Corruption(_))
            ));
        }
    }
}

#[test]
fn derive_subkey_is_deterministic_and_separated() {
    let dek = Dek::from_bytes([0x77; 32]);
    let other_dek = Dek::from_bytes([0x78; 32]);

    let a1 = derive_subkey(&dek, "actor_page", "actor-1");
    let a2 = derive_subkey(&dek, "actor_page", "actor-1");
    let b = derive_subkey(&dek, "actor_meta", "actor-1");
    let c = derive_subkey(&dek, "actor_page", "actor-2");
    let d = derive_subkey(&other_dek, "actor_page", "actor-1");

    let boundary_a = derive_subkey(&dek, "ab", "c");
    let boundary_b = derive_subkey(&dek, "a", "bc");

    assert_eq!(a1.as_bytes(), a2.as_bytes());
    assert_ne!(a1.as_bytes(), b.as_bytes());
    assert_ne!(a1.as_bytes(), c.as_bytes());
    assert_ne!(a1.as_bytes(), d.as_bytes());
    assert_ne!(boundary_a.as_bytes(), boundary_b.as_bytes());
}

#[tokio::test]
async fn dek_generate_produces_nonzero_distinct_keys() {
    let k1 = Dek::generate();
    let k2 = Dek::generate();
    assert_ne!(k1.as_bytes(), &[0u8; 32]);
    assert_ne!(k2.as_bytes(), &[0u8; 32]);
    assert_ne!(k1.as_bytes(), k2.as_bytes());
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn dek_cache_ttl_and_lru_eviction() {
    let cache = DekCache::new(DekCacheConfig {
        capacity: 2,
        ttl: Duration::from_secs(60),
    });
    let v1 = KeyVersion::first();
    cache.insert("t1", "us", v1, Dek::from_bytes([1; 32]));
    cache.insert("t2", "us", v1, Dek::from_bytes([2; 32]));
    assert_eq!(cache.len(), 2);

    // Touch t1 so t2 becomes the least recently used entry.
    assert!(cache.get("t1", "us", v1).is_some());
    cache.insert("t3", "us", v1, Dek::from_bytes([3; 32]));
    assert_eq!(cache.len(), 2);
    assert!(cache.get("t1", "us", v1).is_some());
    assert!(cache.get("t2", "us", v1).is_none());
    assert!(cache.get("t3", "us", v1).is_some());

    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(cache.get("t1", "us", v1).is_none());
    assert!(cache.is_empty());

    // Overflowing TTL does not panic.
    let huge_ttl = DekCache::new(DekCacheConfig {
        capacity: 2,
        ttl: Duration::MAX,
    });
    let _ = huge_ttl.insert("t1", "us", v1, Dek::from_bytes([9; 32]));
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn dek_cache_purges_expired_mru_before_evicting_live_lru() {
    let cache = DekCache::new(DekCacheConfig {
        capacity: 2,
        ttl: Duration::from_secs(60),
    });
    let v1 = KeyVersion::first();

    // Insert t1 at t = 0 (expires at t = 60).
    cache.insert("t1", "us", v1, Dek::from_bytes([1; 32]));
    // Advance 30s and insert t2 at t = 30 (expires at t = 90).
    tokio::time::sleep(Duration::from_secs(30)).await;
    cache.insert("t2", "us", v1, Dek::from_bytes([2; 32]));

    // Touch t1 so it is MRU while t2 is LRU, even though t1 expires first.
    assert!(cache.get("t1", "us", v1).is_some());

    // Advance 30s to t = 60: t1 (MRU) is expired, t2 (LRU) is still live until t = 90.
    tokio::time::sleep(Duration::from_secs(30)).await;
    cache.insert("t3", "us", v1, Dek::from_bytes([3; 32]));

    assert_eq!(cache.len(), 2);
    assert!(cache.get("t1", "us", v1).is_none());
    assert_eq!(cache.get("t2", "us", v1).unwrap().as_bytes(), &[2; 32]);
    assert_eq!(cache.get("t3", "us", v1).unwrap().as_bytes(), &[3; 32]);
}

#[tokio::test]
async fn dek_cache_leader_cancellation_wakes_waiter_as_new_leader() {
    let provider = Arc::new(SimKeyProvider::default());
    let kek = KekRef::new("sim://us-east-1/tenant-cancel").unwrap();
    let expected = Dek::from_bytes([0xaa; 32]);
    let wrapped = provider.wrap(&kek, &expected).await.unwrap();
    provider.reset_counts();

    let cache = Arc::new(DekCache::default());
    let ver = KeyVersion::first();
    let leader_started = Arc::new(Notify::new());
    let waiter_entered = Arc::new(Notify::new());

    let leader_cache = cache.clone();
    let leader_provider = provider.clone();
    let leader_kek = kek.clone();
    let leader_wrapped = wrapped.clone();
    let leader_started_tx = leader_started.clone();
    let leader = tokio::spawn(async move {
        leader_cache
            .get_or_load("tenant-cancel", "us-east-1", ver, "sim", || async move {
                leader_provider.set_latency(Duration::from_secs(60));
                leader_started_tx.notify_one();
                leader_provider.unwrap(&leader_kek, &leader_wrapped).await
            })
            .await
    });

    leader_started.notified().await;
    while provider.unwrap_count() == 0 {
        tokio::task::yield_now().await;
    }

    let waiter_cache = cache.clone();
    let waiter_provider = provider.clone();
    let waiter_kek = kek.clone();
    let waiter_wrapped = wrapped.clone();
    let waiter_entered_tx = waiter_entered.clone();
    let waiter = tokio::spawn(async move {
        waiter_entered_tx.notify_one();
        waiter_cache
            .get_or_load("tenant-cancel", "us-east-1", ver, "sim", || async move {
                waiter_provider.unwrap(&waiter_kek, &waiter_wrapped).await
            })
            .await
    });

    waiter_entered.notified().await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    provider.set_latency(Duration::ZERO);
    leader.abort();
    let _ = leader.await;

    let dek = waiter.await.unwrap().unwrap();
    assert_eq!(dek.as_bytes(), expected.as_bytes());
    assert_eq!(provider.unwrap_count(), 2);
}

#[tokio::test]
async fn dek_cache_eviction_notifies_coalesced_waiter_as_revoked() {
    let cache = Arc::new(DekCache::default());
    let ver = KeyVersion::first();
    let leader_started = Arc::new(Notify::new());
    let waiter_entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let leader_cache = cache.clone();
    let leader_started_tx = leader_started.clone();
    let release_rx = release.clone();
    let leader = tokio::spawn(async move {
        leader_cache
            .get_or_load("t1", "us", ver, "sim", || async move {
                leader_started_tx.notify_one();
                release_rx.notified().await;
                Ok(Dek::from_bytes([0xee; 32]))
            })
            .await
    });

    leader_started.notified().await;

    let waiter_cache = cache.clone();
    let waiter_entered_tx = waiter_entered.clone();
    let waiter = tokio::spawn(async move {
        waiter_entered_tx.notify_one();
        waiter_cache
            .get_or_load("t1", "us", ver, "sim", || async {
                panic!("coalesced waiter must not run loader while leader is active");
            })
            .await
    });

    waiter_entered.notified().await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    cache.evict_tenant_region("t1", "us");
    release.notify_one();

    assert_eq!(
        leader.await.unwrap().unwrap_err(),
        CryptoError::Revoked {
            tenant: "t1".into(),
            region: "us".into(),
        }
    );
    assert_eq!(
        waiter.await.unwrap().unwrap_err(),
        CryptoError::Revoked {
            tenant: "t1".into(),
            region: "us".into(),
        }
    );
    assert!(cache.get("t1", "us", ver).is_none());
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn dek_cache_unavailable_is_not_negatively_cached_and_propagates_to_waiters() {
    let provider = Arc::new(SimKeyProvider::default());
    let kek = KekRef::new("sim://us-east-1/tenant-outage").unwrap();
    let expected = Dek::from_bytes([0x7b; 32]);
    let wrapped = provider.wrap(&kek, &expected).await.unwrap();
    provider.reset_counts();
    provider.set_unavailable(true);
    provider.set_latency(Duration::from_millis(20));

    let cache = Arc::new(DekCache::default());
    let ver = KeyVersion::first();

    let mut handles = Vec::new();
    for _ in 0..4 {
        let cache = cache.clone();
        let provider = provider.clone();
        let kek = kek.clone();
        let wrapped = wrapped.clone();
        handles.push(tokio::spawn(async move {
            cache
                .get_or_load("tenant-outage", "us-east-1", ver, "sim", || async move {
                    provider.unwrap(&kek, &wrapped).await
                })
                .await
        }));
    }

    for handle in handles {
        assert!(matches!(
            handle.await.unwrap(),
            Err(CryptoError::Unavailable(_))
        ));
    }
    assert_eq!(provider.unwrap_count(), 1);
    assert!(cache.is_empty());

    provider.set_unavailable(false);
    provider.set_latency(Duration::ZERO);

    let recovered = cache
        .get_or_load("tenant-outage", "us-east-1", ver, "sim", || {
            let provider = provider.clone();
            let kek = kek.clone();
            let wrapped = wrapped.clone();
            async move { provider.unwrap(&kek, &wrapped).await }
        })
        .await
        .unwrap();
    assert_eq!(recovered.as_bytes(), expected.as_bytes());
    assert_eq!(provider.unwrap_count(), 2);

    // Subsequent call hits the populated cache without calling KMS again.
    let cached = cache
        .get_or_load("tenant-outage", "us-east-1", ver, "sim", || async {
            panic!("recovered DEK should be served from cache");
        })
        .await
        .unwrap();
    assert_eq!(cached.as_bytes(), expected.as_bytes());
    assert_eq!(provider.unwrap_count(), 2);
}

#[tokio::test]
async fn dek_cache_with_metrics_records_hits_misses_durations_and_errors() {
    let admin = Admin::new();
    let metrics = Arc::new(CryptoMetrics::register(&admin, "cell-1", "dc-a"));
    let cache = DekCache::default().with_metrics(metrics);
    let ver = KeyVersion::first();

    let err = cache
        .get_or_load("t1", "us", ver, "sim", || async {
            Err(CryptoError::Unavailable("kms down".into()))
        })
        .await
        .unwrap_err();
    assert!(matches!(err, CryptoError::Unavailable(_)));

    let dek = cache
        .get_or_load("t1", "us", ver, "sim", || async {
            Ok(Dek::from_bytes([0x44; 32]))
        })
        .await
        .unwrap();
    assert_eq!(dek.as_bytes(), &[0x44; 32]);

    let hit = cache
        .get_or_load("t1", "us", ver, "sim", || async {
            panic!("cached DEK should not invoke loader");
        })
        .await
        .unwrap();
    assert_eq!(hit.as_bytes(), &[0x44; 32]);

    let rendered = admin.render();
    for expected in [
        r#"bedrock_crypto_dek_cache_hits_total{cell="cell-1",dc="dc-a",provider="sim",outcome="hit"} 1"#,
        r#"bedrock_crypto_dek_cache_misses_total{cell="cell-1",dc="dc-a",provider="sim",outcome="miss"} 2"#,
        r#"bedrock_crypto_kms_errors_total{cell="cell-1",dc="dc-a",provider="sim",outcome="unavailable"} 1"#,
        r#"bedrock_crypto_kms_unwrap_duration_seconds_count{cell="cell-1",dc="dc-a",provider="sim",outcome="ok"} 1"#,
        r#"bedrock_crypto_kms_unwrap_duration_seconds_count{cell="cell-1",dc="dc-a",provider="sim",outcome="unavailable"} 1"#,
    ] {
        assert!(
            rendered.contains(expected),
            "missing metric line `{expected}` in:\n{rendered}"
        );
    }
}

#[tokio::test]
async fn dek_cache_scopes_isolate_identical_tenant_region_version_keys() {
    let cache = DekCache::default();
    let ver = KeyVersion::first();
    let tenant = "tenant:with:colons";

    cache.insert(tenant, "us-east-1", ver, Dek::from_bytes([0x11; 32]));
    cache.insert_scoped(
        DekScope::WorkerSecret,
        tenant,
        "us-east-1",
        ver,
        Dek::from_bytes([0x22; 32]),
    );
    assert_eq!(cache.len(), 2);

    assert_eq!(
        cache.get(tenant, "us-east-1", ver).unwrap().as_bytes(),
        &[0x11; 32]
    );
    assert_eq!(
        cache
            .get_scoped(DekScope::WorkerSecret, tenant, "us-east-1", ver)
            .unwrap()
            .as_bytes(),
        &[0x22; 32]
    );

    let ws_loaded = cache
        .get_or_load_scoped(
            DekScope::WorkerSecret,
            tenant,
            "us-east-1",
            ver,
            "sim",
            || async { panic!("WorkerSecret entry should be cached") },
        )
        .await
        .unwrap();
    assert_eq!(ws_loaded.as_bytes(), &[0x22; 32]);

    // Evicting Tenant scope leaves WorkerSecret intact.
    cache.evict_scoped(DekScope::Tenant, tenant, "us-east-1");
    assert!(cache.get(tenant, "us-east-1", ver).is_none());
    assert_eq!(
        cache
            .get_scoped(DekScope::WorkerSecret, tenant, "us-east-1", ver)
            .unwrap()
            .as_bytes(),
        &[0x22; 32]
    );

    // Re-insert Tenant and evict WorkerSecret; Tenant stays intact.
    cache.insert(tenant, "us-east-1", ver, Dek::from_bytes([0x11; 32]));
    cache.evict_scoped(DekScope::WorkerSecret, tenant, "us-east-1");
    assert!(
        cache
            .get_scoped(DekScope::WorkerSecret, tenant, "us-east-1", ver)
            .is_none()
    );
    assert_eq!(
        cache.get(tenant, "us-east-1", ver).unwrap().as_bytes(),
        &[0x11; 32]
    );

    // In-flight eviction is also isolated by scope: evicting Tenant leaves an in-flight
    // WorkerSecret load unaffected.
    let cache = Arc::new(cache);
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let started_tx = started.clone();
    let release_rx = release.clone();
    let cache_task = cache.clone();
    let ws_inflight = tokio::spawn(async move {
        cache_task
            .get_or_load_scoped(
                DekScope::WorkerSecret,
                tenant,
                "us-east-1",
                ver,
                "sim",
                || async move {
                    started_tx.notify_one();
                    release_rx.notified().await;
                    Ok(Dek::from_bytes([0x33; 32]))
                },
            )
            .await
    });
    started.notified().await;
    cache.evict_tenant_region(tenant, "us-east-1");
    release.notify_one();
    assert_eq!(ws_inflight.await.unwrap().unwrap().as_bytes(), &[0x33; 32]);
    assert!(cache.get(tenant, "us-east-1", ver).is_none());

    // evict_all clears both scopes.
    cache.insert(tenant, "us-east-1", ver, Dek::from_bytes([0x11; 32]));
    cache.evict_all();
    assert!(cache.is_empty());
}

#[tokio::test]
async fn dek_cache_single_flight_coalesces_concurrent_misses() {
    let provider = Arc::new(SimKeyProvider::default());
    provider.set_latency(Duration::from_millis(20));
    let kek = KekRef::new("sim://us-east-1/tenant-a").unwrap();
    let original = Dek::from_bytes([0x99; 32]);
    let wrapped = provider.wrap(&kek, &original).await.unwrap();
    provider.reset_counts();

    let cache = Arc::new(DekCache::default());
    let ver = KeyVersion::first();

    let mut handles = Vec::new();
    for _ in 0..8 {
        let cache = cache.clone();
        let provider = provider.clone();
        let kek = kek.clone();
        let wrapped = wrapped.clone();
        handles.push(tokio::spawn(async move {
            cache
                .get_or_load("tenant-a", "us-east-1", ver, "sim", || {
                    let provider = provider.clone();
                    async move { provider.unwrap(&kek, &wrapped).await }
                })
                .await
        }));
    }

    for handle in handles {
        let dek = handle.await.unwrap().unwrap();
        assert_eq!(dek.as_bytes(), original.as_bytes());
    }
    assert_eq!(provider.unwrap_count(), 1);
}

#[tokio::test]
async fn dek_cache_eviction_prevents_stale_inflight_repopulation() {
    let cache = Arc::new(DekCache::default());
    let ver = KeyVersion::first();

    // Cached eviction only removes matching (tenant, region).
    cache.insert("t1", "us", ver, Dek::from_bytes([1; 32]));
    cache.insert("t2", "us", ver, Dek::from_bytes([2; 32]));
    cache.evict_tenant_region("t1", "us");
    assert!(cache.get("t1", "us", ver).is_none());
    assert!(cache.get("t2", "us", ver).is_some());

    // In-flight eviction race: block leader until after evict_tenant_region runs.
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let started_tx = started.clone();
    let release_rx = release.clone();
    let cache_task = cache.clone();
    let leader = tokio::spawn(async move {
        cache_task
            .get_or_load("t1", "us", ver, "sim", || async move {
                started_tx.notify_one();
                release_rx.notified().await;
                Ok(Dek::from_bytes([0xee; 32]))
            })
            .await
    });

    started.notified().await;
    cache.evict_tenant_region("t1", "us");
    release.notify_one();

    let result = leader.await.unwrap();
    assert!(matches!(result, Err(CryptoError::Revoked { .. })));
    assert!(cache.get("t1", "us", ver).is_none());

    // evict_all clears cached entries and rejects in-flight loads.
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let started_tx = started.clone();
    let release_rx = release.clone();
    let cache_task = cache.clone();
    let leader = tokio::spawn(async move {
        cache_task
            .get_or_load("t2", "eu", ver, "sim", || async move {
                started_tx.notify_one();
                release_rx.notified().await;
                Ok(Dek::from_bytes([0xdd; 32]))
            })
            .await
    });
    started.notified().await;
    cache.evict_all();
    release.notify_one();
    assert!(matches!(
        leader.await.unwrap(),
        Err(CryptoError::Unavailable(_))
    ));
    assert!(cache.is_empty());
}

#[tokio::test]
async fn sim_key_provider_lifecycle_and_isolation() {
    let provider = SimKeyProvider::new("sim").with_region("us-east-1");
    let kek_a = KekRef::new("sim://us-east-1/tenant-a").unwrap();
    let kek_b = KekRef::new("sim://us-east-1/tenant-b").unwrap();
    let kek_eu = KekRef::new("sim://eu-central-1/tenant-a").unwrap();
    let dek = Dek::from_bytes([0x55; 32]);

    assert_eq!(
        provider.wrap(&kek_eu, &dek).await,
        Err(CryptoError::RegionDenied {
            worker: "sim".into(),
            region: "eu-central-1".into(),
        })
    );
    let kek_openbao = KekRef::new("openbao://us-east-1/transit/keys/t1").unwrap();
    let kek_aws = KekRef::new("arn:aws:kms:us-east-1:123456789012:key/abc").unwrap();
    assert!(provider.wrap(&kek_openbao, &dek).await.is_ok());
    assert!(provider.wrap(&kek_aws, &dek).await.is_ok());
    let kek_openbao_wrong = KekRef::new("openbao://eu-west-1/transit/keys/t1").unwrap();
    assert_eq!(
        provider.wrap(&kek_openbao_wrong, &dek).await,
        Err(CryptoError::RegionDenied {
            worker: "sim".into(),
            region: "eu-west-1".into(),
        })
    );
    let kek_aws_wrong = KekRef::new("arn:aws:kms:ap-south-1:123456789012:key/abc").unwrap();
    assert_eq!(
        provider.wrap(&kek_aws_wrong, &dek).await,
        Err(CryptoError::RegionDenied {
            worker: "sim".into(),
            region: "ap-south-1".into(),
        })
    );
    let kek_unknown = KekRef::new("custom://no-region-scheme").unwrap();
    assert_eq!(
        provider.wrap(&kek_unknown, &dek).await,
        Err(CryptoError::RegionDenied {
            worker: "sim".into(),
            region: "unknown".into(),
        })
    );

    let wrapped_v1 = provider.wrap(&kek_a, &dek).await.unwrap();
    let unwrapped = provider.unwrap(&kek_a, &wrapped_v1).await.unwrap();
    assert_eq!(unwrapped.as_bytes(), dek.as_bytes());
    assert_eq!(provider.wrap_count(), 7);
    assert_eq!(provider.unwrap_count(), 1);

    // Cross-KEK unwrap fails both when target KEK is unknown and when it exists.
    assert!(matches!(
        provider.unwrap(&kek_b, &wrapped_v1).await,
        Err(CryptoError::Corruption(_))
    ));
    let _ = provider.wrap(&kek_b, &dek).await.unwrap();
    assert!(matches!(
        provider.unwrap(&kek_b, &wrapped_v1).await,
        Err(CryptoError::Corruption(_))
    ));

    // Rotate KEK: old wrapped DEK stays decryptable; rewrap updates version prefix.
    let v2 = provider.rotate_kek(&kek_a);
    assert_eq!(v2, 2);
    assert_eq!(
        provider
            .unwrap(&kek_a, &wrapped_v1)
            .await
            .unwrap()
            .as_bytes(),
        dek.as_bytes()
    );
    let wrapped_v2 = provider.rewrap(&kek_a, &wrapped_v1).await.unwrap();
    assert_eq!(provider.rewrap_count(), 1);
    assert_eq!(
        u32::from_be_bytes(wrapped_v2.as_bytes()[4..8].try_into().unwrap()),
        2
    );
    assert_eq!(
        provider
            .unwrap(&kek_a, &wrapped_v2)
            .await
            .unwrap()
            .as_bytes(),
        dek.as_bytes()
    );

    // Outage returns Unavailable.
    provider.set_unavailable(true);
    assert!(matches!(
        provider.unwrap(&kek_a, &wrapped_v2).await,
        Err(CryptoError::Unavailable(_))
    ));
    provider.set_unavailable(false);

    // Destroy returns Revoked for both unwrap and wrap, and rotate_kek does not resurrect it.
    provider.destroy_kek(&kek_a);
    assert_eq!(provider.rotate_kek(&kek_a), 2);
    assert!(matches!(
        provider.unwrap(&kek_a, &wrapped_v2).await,
        Err(CryptoError::Revoked { .. })
    ));
    assert!(matches!(
        provider.wrap(&kek_a, &dek).await,
        Err(CryptoError::Revoked { .. })
    ));

    // Destroying an unknown KEK marks it revoked without generating live key material.
    let kek_never_used = KekRef::new("sim://us-east-1/never-used").unwrap();
    provider.destroy_kek(&kek_never_used);
    assert_eq!(provider.rotate_kek(&kek_never_used), 0);
    assert!(matches!(
        provider.wrap(&kek_never_used, &dek).await,
        Err(CryptoError::Revoked { .. })
    ));
}

#[test]
fn crypto_metrics_names_and_low_cardinality_labels() {
    let admin = Admin::new();
    let metrics = CryptoMetrics::register(&admin, "cell-1", "dc-a");
    metrics.record_unwrap("openbao", "ok", 0.004);
    metrics.record_kms_error("openbao", "unavailable");
    metrics.record_cache_hit("openbao");
    metrics.record_cache_miss("openbao");
    metrics.record_aead_failure("corruption");

    let rendered = admin.render();
    for name in [
        "bedrock_crypto_kms_unwrap_duration_seconds",
        "bedrock_crypto_kms_errors_total",
        "bedrock_crypto_dek_cache_hits_total",
        "bedrock_crypto_dek_cache_misses_total",
        "bedrock_crypto_aead_failures_total",
    ] {
        assert!(
            rendered.contains(name),
            "missing metric {name}:\n{rendered}"
        );
    }

    let allowed: BTreeSet<&str> = ["cell", "dc", "provider", "outcome", "le"]
        .into_iter()
        .collect();
    for line in rendered.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        if let (Some(start), Some(end)) = (line.find('{'), line.find('}')) {
            for pair in line[start + 1..end].split(',') {
                let key = pair.split('=').next().unwrap();
                assert!(
                    allowed.contains(key),
                    "unexpected label {key} in series line: {line}"
                );
            }
        }
    }
}

#[test]
fn crypto_error_maps_explicitly_to_storage_error() {
    let cases = [
        (CryptoError::Corruption("bad tag".into()), "corruption"),
        (CryptoError::Unavailable("down".into()), "unavailable"),
        (
            CryptoError::Revoked {
                tenant: "t1".into(),
                region: "us".into(),
            },
            "unavailable",
        ),
        (
            CryptoError::RegionDenied {
                worker: "w1".into(),
                region: "eu".into(),
            },
            "unavailable",
        ),
        (CryptoError::NotFound("missing".into()), "unavailable"),
        (CryptoError::InvalidInput("empty".into()), "unsupported"),
    ];

    for (err, expected) in cases {
        let storage_err = err.to_storage_error("memory", "ns-1");
        let matches = match expected {
            "corruption" => matches!(storage_err, StorageError::Corruption(_)),
            "unavailable" => matches!(storage_err, StorageError::Unavailable(_)),
            "unsupported" => matches!(storage_err, StorageError::Unsupported(_)),
            _ => unreachable!(),
        };
        assert!(matches, "{err:?} mapped unexpectedly to {storage_err:?}");
        assert!(storage_err.context().detail.contains(&err.to_string()));
    }
}
