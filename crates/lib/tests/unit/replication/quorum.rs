use super::*;

fn caller(hosts: &[&str]) -> Caller {
    Caller {
        service: "api".into(),
        cell: "core-1a".into(),
        node_id: "api-1".into(),
        hosts: hosts.iter().map(|host| (*host).into()).collect(),
    }
}

/// A Raft packet's certificate must name the voter it claims to come from, however the address spells that host.
#[test]
fn a_sender_matches_its_voter_by_equivalent_host_only() {
    let dns = caller(&["API-1.core"]);
    assert!(sent_by(&dns, "api-1.core:7000"));
    assert!(!sent_by(&dns, "api-2.core:7000"));
    let ipv6 = caller(&["2001:db8:0:0:0:0:0:1"]);
    assert!(sent_by(&ipv6, "[2001:db8::1]:7000"));
    assert!(!sent_by(&ipv6, "[2001:db8::2]:7000"));
    let ipv4 = caller(&["10.0.7.1"]);
    assert!(sent_by(&ipv4, "10.0.7.1:7000"));
    assert!(!sent_by(&ipv4, "10.0.7.2:7000"));
}
