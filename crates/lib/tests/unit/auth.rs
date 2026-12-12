use super::*;
use crate::storage::WriteBatch;
use crate::storage::memory::MemoryEngine;

fn store(engine: &MemoryEngine, key: &str, record: &ApiKey) {
    let mut batch = WriteBatch::default();
    batch.put(hash(key), record.encode_to_vec());
    engine.write(batch).unwrap();
}

fn record() -> ApiKey {
    ApiKey {
        tenant: "t1".into(),
        permissions: vec!["kv:read".into()],
        status: Status::Active as i32,
        allowed_ips: vec!["10.1.0.0/16".into(), "2001:db8::/32".into()],
        expires_at_ms: 2_000,
    }
}

// `generate` draws from the runtime RNG, which needs a runtime under madsim.
#[tokio::test]
async fn checksum_is_crc32_and_keys_round_trip() {
    // The CRC-32 check value, 0xCBF43926, in base62.
    assert_eq!(checksum("123456789"), "3jZRME");
    let key = generate();
    assert!(
        key.starts_with(PREFIX) && key.len() == 43 && well_formed(&key),
        "{key}"
    );
    let mut typo = key.clone().into_bytes();
    typo[10] = if typo[10] == b'a' { b'b' } else { b'a' };
    assert!(!well_formed(std::str::from_utf8(&typo).unwrap()));
    assert!(!well_formed(&key.replacen(PREFIX, "bdrX_", 1)));
    assert!(!well_formed(&key[..42]));
}

#[tokio::test]
async fn records_admit_only_active_unexpired_permitted_keys_from_allowed_addresses() {
    let engine = MemoryEngine::new("auth");
    let key = generate();
    let ip = |s: &str| s.parse::<IpAddr>().unwrap();
    let check = |peer: &str, permission: &str, now: u64| {
        super::check(&engine, &key, ip(peer), permission, now).map(|r| r.tenant)
    };
    assert_eq!(check("10.1.2.3", "kv:read", 1_000), Err(Rejected::Unknown));
    assert_eq!(
        super::check(&engine, "bdrk_nope", ip("10.1.2.3"), "kv:read", 0),
        Err(Rejected::Malformed)
    );

    store(&engine, &key, &record());
    assert_eq!(check("10.1.2.3", "kv:read", 1_000), Ok("t1".into()));
    assert_eq!(check("::ffff:10.1.2.3", "kv:read", 1_000), Ok("t1".into()));
    assert_eq!(check("2001:db8::1", "kv:read", 1_000), Ok("t1".into()));
    assert_eq!(check("10.2.0.1", "kv:read", 1_000), Err(Rejected::Address));
    assert_eq!(
        check("10.1.2.3", "kv:write", 1_000),
        Err(Rejected::Permission)
    );
    assert_eq!(check("10.1.2.3", "kv:read", 2_000), Err(Rejected::Expired));

    // Unparsable ranges match nothing rather than widening or narrowing to an address.
    store(
        &engine,
        &key,
        &ApiKey {
            allowed_ips: vec!["10.1.2.3/x".into(), "10.1.2.3/33".into(), "nonsense".into()],
            ..record()
        },
    );
    assert_eq!(check("10.1.2.3", "kv:read", 1_000), Err(Rejected::Address));
    // An IPv4-mapped range keeps its prefix: /120 is the IPv4 /24, and below /96 is no IPv4 range.
    store(
        &engine,
        &key,
        &ApiKey {
            allowed_ips: vec!["::ffff:10.1.2.0/120".into(), "::ffff:10.9.0.0/95".into()],
            ..record()
        },
    );
    assert_eq!(check("::ffff:10.1.2.3", "kv:read", 1_000), Ok("t1".into()));
    assert_eq!(check("10.1.2.3", "kv:read", 1_000), Ok("t1".into()));
    assert_eq!(check("10.1.3.1", "kv:read", 1_000), Err(Rejected::Address));
    assert_eq!(check("10.9.0.1", "kv:read", 1_000), Err(Rejected::Address));
    store(
        &engine,
        &key,
        &ApiKey {
            allowed_ips: vec!["0.0.0.0/0".into()],
            expires_at_ms: 0,
            ..record()
        },
    );
    assert_eq!(check("192.0.2.1", "kv:read", u64::MAX), Ok("t1".into()));

    store(
        &engine,
        &key,
        &ApiKey {
            status: Status::Revoked as i32,
            ..record()
        },
    );
    assert_eq!(check("10.1.2.3", "kv:read", 1_000), Err(Rejected::Revoked));
    let mut batch = WriteBatch::default();
    batch.delete(hash(&key));
    engine.write(batch).unwrap();
    assert_eq!(check("10.1.2.3", "kv:read", 1_000), Err(Rejected::Unknown));

    let mut batch = WriteBatch::default();
    batch.put(hash(&key), b"\xff\xff".to_vec());
    engine.write(batch).unwrap();
    assert!(matches!(
        check("10.1.2.3", "kv:read", 1_000),
        Err(Rejected::Storage(_))
    ));
}
