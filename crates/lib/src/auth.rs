//! API keys and their `auth/keys` records (#90 / B-42, §4 decision 15).
//!
//! A key is `bdrk_`, 32 random base62 characters and 6 base62 characters of the CRC-32 of everything before them, so
//! secret scanners can find leaked keys and a malformed key is rejected without a lookup. `auth/keys` stores each record
//! under [`hash`] of its key; the key itself is never stored. Revocation is a `Revoked` status write or a `DELETE`, and
//! both reject. Cell Gateways evaluate records locally and fail closed without a fresh copy (`Gateway::check`).

use std::net::IpAddr;

use prost::Message;
use sha2::{Digest, Sha256};

use crate::storage::StorageEngine;

pub const PREFIX: &str = "bdrk_";
const SECRET: usize = 32;
const CHECK: usize = 6;
const ALPHABET: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Status {
    Active = 0,
    Revoked = 1,
}

/// The value at `auth/keys/{hash(key)}`.
#[derive(Clone, PartialEq, Message)]
pub struct ApiKey {
    /// Passed on with every request the key admits (decision 15).
    #[prost(string, tag = "1")]
    pub tenant: String,
    /// Opaque grants, matched exactly.
    #[prost(string, repeated, tag = "2")]
    pub permissions: Vec<String>,
    #[prost(enumeration = "Status", tag = "3")]
    pub status: i32,
    /// Addresses or CIDR ranges the key may be used from; empty allows any. An unparsable entry matches nothing.
    #[prost(string, repeated, tag = "4")]
    pub allowed_ips: Vec<String>,
    /// Wall-clock milliseconds since the Unix epoch; 0 never expires.
    #[prost(uint64, tag = "5")]
    pub expires_at_ms: u64,
}

#[derive(Debug, PartialEq)]
pub enum Rejected {
    /// Not a key: wrong prefix, length, alphabet or checksum. Never looked up.
    Malformed,
    /// No record: never issued, or deleted.
    Unknown,
    Revoked,
    Expired,
    Address,
    Permission,
    /// The record could not be read or decoded; never treated as a missing key.
    Storage(String),
}

/// A new random key.
// The runtime RNG, seeded under madsim, like `crate::uuid`.
#[allow(clippy::disallowed_methods)]
pub fn generate() -> String {
    let mut key = String::from(PREFIX);
    while key.len() < PREFIX.len() + SECRET {
        // Rejection sampling keeps characters uniform: 248 is the largest multiple of 62 below 256.
        let byte: u8 = madsim::rand::random();
        if byte < 248 {
            key.push(ALPHABET[usize::from(byte % 62)] as char);
        }
    }
    let check = checksum(&key);
    key + &check
}

/// Whether `key` has the prefix, length, alphabet and checksum of a key.
pub fn well_formed(key: &str) -> bool {
    key.len() == PREFIX.len() + SECRET + CHECK
        && key.starts_with(PREFIX)
        && key[PREFIX.len()..].bytes().all(|b| ALPHABET.contains(&b))
        && checksum(&key[..PREFIX.len() + SECRET]) == key[PREFIX.len() + SECRET..]
}

/// The record key of `key` in `auth/keys`: SHA-256 as lowercase hex.
pub fn hash(key: &str) -> String {
    format!("{:x}", Sha256::digest(key.as_bytes()))
}

/// Looks `key` up in an `auth/keys` copy and admits it for `permission` from `peer` at `now_ms`. Callers prove the copy
/// fresh first.
pub fn check(
    keys: &dyn StorageEngine,
    key: &str,
    peer: IpAddr,
    permission: &str,
    now_ms: u64,
) -> Result<ApiKey, Rejected> {
    if !well_formed(key) {
        return Err(Rejected::Malformed);
    }
    let bytes = keys
        .get(hash(key).as_bytes())
        .map_err(|e| Rejected::Storage(e.to_string()))?
        .ok_or(Rejected::Unknown)?;
    let record = ApiKey::decode(bytes.as_slice()).map_err(|e| Rejected::Storage(e.to_string()))?;
    if record.status != Status::Active as i32 {
        return Err(Rejected::Revoked);
    }
    if record.expires_at_ms != 0 && record.expires_at_ms <= now_ms {
        return Err(Rejected::Expired);
    }
    let peer = peer.to_canonical();
    if !record.allowed_ips.is_empty() && !record.allowed_ips.iter().any(|r| contains(r, peer)) {
        return Err(Rejected::Address);
    }
    if !record.permissions.iter().any(|p| p == permission) {
        return Err(Rejected::Permission);
    }
    Ok(record)
}

/// Whether `range`, an address or CIDR range, contains `ip`.
fn contains(range: &str, ip: IpAddr) -> bool {
    let matches = || {
        let (net, len) = match range.split_once('/') {
            Some((net, len)) => (net, Some(len.parse::<u32>().ok()?)),
            None => (range, None),
        };
        let parsed = net.parse::<IpAddr>().ok()?;
        let net = parsed.to_canonical();
        // An IPv4-mapped range's prefix counts the 96 mapping bits: `::ffff:a.b.c.0/120` is `a.b.c.0/24`.
        let len = match (parsed, len) {
            (IpAddr::V6(_), Some(len)) if net.is_ipv4() => Some(len.checked_sub(96)?),
            _ => len,
        };
        match (net, ip) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let len = len.unwrap_or(32);
                let mask = u32::MAX.checked_shl(32u32.checked_sub(len)?).unwrap_or(0);
                Some(u32::from(net) & mask == u32::from(ip) & mask)
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let len = len.unwrap_or(128);
                let mask = u128::MAX.checked_shl(128u32.checked_sub(len)?).unwrap_or(0);
                Some(u128::from(net) & mask == u128::from(ip) & mask)
            }
            _ => None,
        }
    };
    matches() == Some(true)
}

/// Six base62 characters of the CRC-32 (IEEE) of `body`.
fn checksum(body: &str) -> String {
    let mut crc = !0u32;
    for &byte in body.as_bytes() {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
        }
    }
    let mut n = u64::from(!crc);
    let mut out = [b'0'; CHECK];
    for slot in out.iter_mut().rev() {
        *slot = ALPHABET[(n % 62) as usize];
        n /= 62;
    }
    String::from_utf8(out.to_vec()).unwrap()
}

#[cfg(test)]
#[path = "../tests/unit/auth.rs"]
mod tests;
