//! Relay-visible dataset capabilities. Service identity and local storage policy are separate.

pub const QUICKSILVER: &str = "quicksilver";
pub const AUTH: &str = "auth";
pub const CDN: &str = "cdn";
pub const KV: &str = "kv";
pub const MEMBERSHIP: &str = "membership";
pub const VOLUME: &str = "volume";
/// `bedrock-gateway`: cell Gateways are members of their cell (#89 / B-57) and follow all of `auth/keys` (#90 / B-42).
pub const GATEWAY: &str = "gateway";
/// `bedrock-compute`: actor hosts are members of their cell (#116 / S-08), with no datasets.
pub const COMPUTE: &str = "compute";
/// `bedrock-analytics`: analytics storage hosts (#232 / Track P), placed in unpushed hash ranges per cell.
pub const ANALYTICS: &str = "analytics";

/// Services with a membership namespace in each cell, including services without ranged datasets.
pub const SERVICES: [&str; 7] = [QUICKSILVER, KV, CDN, VOLUME, GATEWAY, COMPUTE, ANALYTICS];

struct Capability {
    dataset: &'static str,
    pushed: bool,
    /// Every cell must hold the complete dataset, and reports when it does not (#87 / B-40).
    full_replica: bool,
    namespaces: &'static [&'static str],
    ranged_service: Option<&'static str>,
}

const CAPABILITIES: &[Capability] = &[
    Capability {
        dataset: QUICKSILVER,
        pushed: true,
        full_replica: true,
        // `deployments`: the deploy control plane's records (#97 / B-50).
        namespaces: &["infrastructure", "deployments"],
        ranged_service: Some(QUICKSILVER),
    },
    Capability {
        dataset: AUTH,
        pushed: true,
        full_replica: true,
        namespaces: &["keys"],
        ranged_service: None,
    },
    Capability {
        dataset: CDN,
        pushed: true,
        full_replica: false,
        namespaces: &["deployments"],
        ranged_service: Some(CDN),
    },
    Capability {
        dataset: KV,
        pushed: false,
        full_replica: false,
        namespaces: &[],
        ranged_service: None,
    },
    // Actor slots (#111 / S-03): relay-assigned hash ranges with no relay data. The owner copies a range itself and
    // reports holding it, which its relay checks before it counts the owner ready (#114 / S-06).
    Capability {
        dataset: VOLUME,
        pushed: false,
        full_replica: false,
        namespaces: &[],
        ranged_service: Some(VOLUME),
    },
    Capability {
        dataset: ANALYTICS,
        pushed: false,
        full_replica: false,
        namespaces: &[],
        ranged_service: Some(ANALYTICS),
    },
    Capability {
        dataset: MEMBERSHIP,
        pushed: true,
        full_replica: false,
        namespaces: &[],
        ranged_service: None,
    },
];

pub fn pushed(dataset: &str) -> bool {
    CAPABILITIES
        .iter()
        .any(|capability| capability.dataset == dataset && capability.pushed)
}

/// Pushed datasets whose members also report holding what the streamed data names: a `cdn` range's artifact bytes
/// (#91 / B-43, `docs/spec/handoff.tla` with `Bytes`). Their relays count a member ready for a range only once its
/// streams are done and its latest acknowledgement reports the range held.
pub fn reports_holdings(dataset: &str) -> bool {
    dataset == CDN
}

/// `full_replica` datasets: the Quicksilver binary's policy (`bedrock_quicksilver::DATASETS`), visible to relays.
pub fn full_replica(dataset: &str) -> bool {
    CAPABILITIES
        .iter()
        .any(|capability| capability.dataset == dataset && capability.full_replica)
}

pub fn namespaces(dataset: &str) -> &'static [&'static str] {
    CAPABILITIES
        .iter()
        .find(|capability| capability.dataset == dataset)
        .map_or(&[], |capability| capability.namespaces)
}

pub fn ranged_datasets(service: &str) -> impl Iterator<Item = &'static str> + '_ {
    CAPABILITIES.iter().filter_map(move |capability| {
        (capability.ranged_service == Some(service)).then_some(capability.dataset)
    })
}

#[cfg(test)]
#[path = "../../tests/unit/datasets/capabilities.rs"]
mod tests;
