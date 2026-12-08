//! Quicksilver namespaces (B-24, `kv.md` §4). `infrastructure` holds generic routing/ownership/config metadata; typed
//! schemas belong to their consumers.

use bedrock_lib::datasets::PolicyOverrides;

pub const INFRASTRUCTURE: &str = "infrastructure";
/// Kept in L1; L2 never evicts the namespace (`full_replica`).
pub const PINNED_PREFIXES: [&str; 2] = ["critical/ownership/", "critical/routing/"];

/// Policy overrides for the `infrastructure` namespace with its pinned prefixes.
pub fn infrastructure() -> PolicyOverrides {
    PolicyOverrides {
        pinned_prefixes: Some(PINNED_PREFIXES.map(String::from).to_vec()),
        ..PolicyOverrides::default()
    }
}

#[cfg(test)]
#[path = "../tests/unit/namespaces.rs"]
mod tests;
