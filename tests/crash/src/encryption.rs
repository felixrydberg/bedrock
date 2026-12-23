//! #231 / E-07: real RocksDB encryption opacity, abrupt drop/reopen recovery, nonce uniqueness,
//! and ciphertext tamper detection without requiring Docker or S3.

use std::fs;
use std::path::Path;

use bedrock_lib::crypto::aead::{self, Aad, HEADER_LEN, MAGIC, NONCE_LEN};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{CryptoError, Dek, KekRef, KeyProvider, KeyVersion};
use bedrock_lib::storage::rocksdb::{RocksDbAdapter, RocksDbOptions};
use bedrock_lib::storage::{KeyRange, StorageEngine, StorageError, WriteBatch};

const SQLITE_SECRET_MARKER: &[u8] = b"PLAINTEXT_SQLITE_SECRET_MARKER_231";
const KV_SECRET_MARKER: &[u8] = b"PLAINTEXT_KV_SECRET_MARKER_231";

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn make_sqlite_page(tag: &[u8]) -> Vec<u8> {
    let mut page = vec![0x5Au8; 4096];
    page[..tag.len()].copy_from_slice(tag);
    page[512..512 + SQLITE_SECRET_MARKER.len()].copy_from_slice(SQLITE_SECRET_MARKER);
    page
}

fn make_kv_value(tag: &[u8]) -> Vec<u8> {
    let mut value = Vec::with_capacity(tag.len() + 1 + KV_SECRET_MARKER.len());
    value.extend_from_slice(tag);
    value.push(b':');
    value.extend_from_slice(KV_SECRET_MARKER);
    value
}

fn scan_directory_for_markers(dir: &Path) -> (usize, usize, usize) {
    let mut sst_count = 0usize;
    let mut wal_count = 0usize;
    let mut manifest_count = 0usize;

    let mut paths: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    paths.sort();

    for path in paths {
        if !path.is_file() {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if name.ends_with(".sst") {
            sst_count += 1;
        } else if name.ends_with(".log") {
            wal_count += 1;
        } else if name.starts_with("MANIFEST-") {
            manifest_count += 1;
        }

        let bytes = fs::read(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
        assert!(
            !contains_bytes(&bytes, SQLITE_SECRET_MARKER),
            "plaintext SQLite marker leaked in RocksDB file {}",
            path.display()
        );
        assert!(
            !contains_bytes(&bytes, KV_SECRET_MARKER),
            "plaintext KV marker leaked in RocksDB file {}",
            path.display()
        );
    }

    (sst_count, wal_count, manifest_count)
}

/// Exercises real-RocksDB encrypted storage opacity, drop/reopen durability, nonce freshness,
/// and bit-flip tamper detection.
pub async fn rocksdb_encryption_crash_and_tamper() {
    let dir = tempfile::tempdir().unwrap();
    let actor_id = "eu_aaaaaaaaaaaaaaaaaaaaaaaaaa";
    let ns_id = "0123456789abcdef0123456789abcdef";
    let v1 = KeyVersion::first();

    // 1. Provision a tenant DEK via SimKeyProvider and derive an actor subkey.
    let sim = SimKeyProvider::new("sim").with_region("eu");
    let kek = KekRef::new("sim://eu/kek-crash-1").unwrap();
    let dek = Dek::generate();
    let wrapped = sim.wrap(&kek, &dek).await.unwrap();
    let unwrapped = sim.unwrap(&kek, &wrapped).await.unwrap();
    assert_eq!(dek.as_bytes(), unwrapped.as_bytes());
    let subkey = aead::derive_subkey(&unwrapped, "actor", actor_id);

    let page0_key = 0u32.to_be_bytes();
    let page1_key = 1u32.to_be_bytes();
    let kv1_key = b"d/alpha";
    let kv2_key = b"d/beta";

    let page0_plain = make_sqlite_page(b"page-0-v1");
    let page1_plain = make_sqlite_page(b"page-1-v1");
    let kv1_plain = make_kv_value(b"kv-1");
    let kv2_plain = make_kv_value(b"kv-2");

    let page0_ct =
        aead::encrypt(&subkey, v1, &Aad::actor_page(actor_id, 0, v1), &page0_plain).unwrap();
    let page1_ct =
        aead::encrypt(&subkey, v1, &Aad::actor_page(actor_id, 1, v1), &page1_plain).unwrap();
    let kv1_ct =
        aead::encrypt(&subkey, v1, &Aad::kv_value(ns_id, kv1_key, v1), &kv1_plain).unwrap();
    let kv2_ct =
        aead::encrypt(&subkey, v1, &Aad::kv_value(ns_id, kv2_key, v1), &kv2_plain).unwrap();

    for ct in [&page0_ct, &page1_ct, &kv1_ct, &kv2_ct] {
        assert!(ct.starts_with(MAGIC));
        assert!(!contains_bytes(ct, SQLITE_SECRET_MARKER));
        assert!(!contains_bytes(ct, KV_SECRET_MARKER));
    }

    // 2. Write encrypted records to RocksDB and flush/compact to SSTs plus live WAL records.
    let engine =
        RocksDbAdapter::open(dir.path(), "encryption-crash", &RocksDbOptions::default()).unwrap();
    let mut batch1 = WriteBatch::default();
    batch1
        .put(page0_key, page0_ct.clone())
        .put(kv1_key.to_vec(), kv1_ct.clone());
    engine.write(batch1).unwrap();
    engine.compact(&KeyRange::all()).unwrap();

    let mut batch2 = WriteBatch::default();
    batch2
        .put(page1_key, page1_ct.clone())
        .put(kv2_key.to_vec(), kv2_ct.clone());
    engine.write(batch2).unwrap();

    // 3. Scan every raw file on disk (SSTs, WAL/log files, MANIFEST) for plaintext markers.
    let (ssts, wals, manifests) = scan_directory_for_markers(dir.path());
    assert!(
        ssts >= 1,
        "expected at least 1 SST file on disk, got {ssts}"
    );
    assert!(
        wals >= 1,
        "expected at least 1 WAL .log file on disk, got {wals}"
    );
    assert!(
        manifests >= 1,
        "expected at least 1 MANIFEST file on disk, got {manifests}"
    );

    // 4. Simulate abrupt drop/reopen without a shutdown hook and verify all records decrypt.
    drop(engine);
    let reopened =
        RocksDbAdapter::open(dir.path(), "encryption-crash", &RocksDbOptions::default()).unwrap();

    let got_page0 = reopened.get(&page0_key).unwrap().unwrap();
    let got_page1 = reopened.get(&page1_key).unwrap().unwrap();
    let got_kv1 = reopened.get(kv1_key).unwrap().unwrap();
    let got_kv2 = reopened.get(kv2_key).unwrap().unwrap();

    assert_eq!(
        aead::decrypt(
            &subkey,
            Some(v1),
            &Aad::actor_page(actor_id, 0, v1),
            &got_page0
        )
        .unwrap()
        .1
        .as_slice(),
        page0_plain.as_slice()
    );
    assert_eq!(
        aead::decrypt(
            &subkey,
            Some(v1),
            &Aad::actor_page(actor_id, 1, v1),
            &got_page1
        )
        .unwrap()
        .1
        .as_slice(),
        page1_plain.as_slice()
    );
    assert_eq!(
        aead::decrypt(
            &subkey,
            Some(v1),
            &Aad::kv_value(ns_id, kv1_key, v1),
            &got_kv1
        )
        .unwrap()
        .1
        .as_slice(),
        kv1_plain.as_slice()
    );
    assert_eq!(
        aead::decrypt(
            &subkey,
            Some(v1),
            &Aad::kv_value(ns_id, kv2_key, v1),
            &got_kv2
        )
        .unwrap()
        .1
        .as_slice(),
        kv2_plain.as_slice()
    );

    // 5. Write a new version of page 0 and verify unique 24-byte nonce.
    let page0_v2_plain = make_sqlite_page(b"page-0-v2");
    let page0_v2_ct = aead::encrypt(
        &subkey,
        v1,
        &Aad::actor_page(actor_id, 0, v1),
        &page0_v2_plain,
    )
    .unwrap();
    let nonce_offset = HEADER_LEN - NONCE_LEN;
    assert_ne!(
        &got_page0[nonce_offset..HEADER_LEN],
        &page0_v2_ct[nonce_offset..HEADER_LEN],
        "rewritten encrypted page must use a fresh 24-byte nonce"
    );
    reopened.put(&page0_key, &page0_v2_ct).unwrap();
    let stored_v2 = reopened.get(&page0_key).unwrap().unwrap();
    assert_eq!(
        aead::decrypt(
            &subkey,
            Some(v1),
            &Aad::actor_page(actor_id, 0, v1),
            &stored_v2
        )
        .unwrap()
        .1
        .as_slice(),
        page0_v2_plain.as_slice()
    );

    // 6. Flip a bit inside the stored encrypted value and verify explicit Corruption error.
    let mut tampered = stored_v2;
    let last = tampered.len() - 1;
    tampered[last] ^= 0x01;
    reopened.put(&page0_key, &tampered).unwrap();
    let read_tampered = reopened.get(&page0_key).unwrap().unwrap();
    let crypto_err = aead::decrypt(
        &subkey,
        Some(v1),
        &Aad::actor_page(actor_id, 0, v1),
        &read_tampered,
    )
    .unwrap_err();
    assert!(
        matches!(crypto_err, CryptoError::Corruption(_)),
        "expected CryptoError::Corruption, got {crypto_err:?}"
    );
    let storage_err = crypto_err.to_storage_error("rocksdb", "encryption-crash");
    assert!(
        matches!(storage_err, StorageError::Corruption(_)),
        "expected StorageError::Corruption, got {storage_err:?}"
    );
}
