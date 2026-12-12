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

fn change(kind: ConfChangeType, id: u64) -> ConfChange {
    let mut change = ConfChange::default();
    change.set_change_type(kind);
    change.node_id = id;
    change
}

fn learner(id: u64) -> Vec<u8> {
    pb::RaftMember {
        id,
        address: format!("10.0.0.{id}:7000"),
        ..Default::default()
    }
    .encode_to_vec()
}

fn founding() -> Membership {
    let voters: Vec<String> = (1..=3).map(|id| format!("10.0.0.{id}:7000")).collect();
    Membership::founding(&voters, &[])
}

/// #108 / B-67: each ID goes learner, voter, removed. Replaying after a snapshot that already reflects a change skips it,
/// so Raft applies every change once; an ID out of order is corruption.
#[test]
fn membership_changes_apply_once_in_id_order() {
    let mut members = founding();
    assert_eq!(members.next_id, 4);
    assert!(
        members
            .change(&change(ConfChangeType::AddLearnerNode, 5), &learner(5))
            .is_err()
    );
    assert!(
        members
            .change(&change(ConfChangeType::AddNode, 4), &[])
            .is_err()
    );
    assert!(
        members
            .change(&change(ConfChangeType::AddLearnerNode, 4), &learner(4))
            .unwrap()
    );
    let added = members.clone();
    assert!(
        members
            .change(&change(ConfChangeType::AddNode, 4), &[])
            .unwrap()
    );
    assert!(
        members
            .change(&change(ConfChangeType::RemoveNode, 2), &[])
            .unwrap()
    );
    assert_eq!(members.conf().voters, [1, 3, 4]);
    // A member that installed the snapshot taken now replays the log from before the add.
    let snapshot = members.clone();
    for (kind, id) in [
        (ConfChangeType::AddLearnerNode, 4),
        (ConfChangeType::AddNode, 4),
        (ConfChangeType::RemoveNode, 2),
    ] {
        assert!(!members.change(&change(kind, id), &learner(id)).unwrap());
    }
    assert_eq!(members, snapshot);
    assert_ne!(added, snapshot);
}

/// A removed member's packets are refused; a member added since this node last applied is let in; a known member must
/// send from its own host.
#[test]
fn packets_come_from_current_or_newer_members_only() {
    let mut members = founding();
    members
        .change(&change(ConfChangeType::RemoveNode, 2), &[])
        .unwrap();
    assert!(admit(&members, 1, Some(&caller(&["10.0.0.1"]))).is_ok());
    assert!(admit(&members, 1, Some(&caller(&["10.0.0.3"]))).is_err());
    assert!(admit(&members, 2, Some(&caller(&["10.0.0.2"]))).is_err());
    assert!(admit(&members, 4, Some(&caller(&["10.0.0.9"]))).is_ok());
}

fn local() -> Local {
    Local {
        id: 1,
        voters: Vec::new(),
        domain: "a".into(),
        min_voters: 3,
    }
}

fn heard(domains: &[(u64, &str)], ago: Duration) -> BTreeMap<u64, (tokio::time::Instant, String)> {
    let at = crate::monotonic_now() - ago;
    domains
        .iter()
        .map(|(id, domain)| (*id, (at, (*domain).to_owned())))
        .collect()
}

fn refused(result: Result<(), MemberError>, reason: &str) {
    match result {
        Err(MemberError::Refused(detail)) => assert!(detail.contains(reason), "{detail}"),
        other => panic!("expected a refusal for {reason}, got {other:?}"),
    }
}

/// Voters 1 (a, the leader), 2 (b), 3 (c) and 4 (a). Every refusal the issue lists, and what `force` overrides.
#[tokio::test(start_paused = true)]
async fn removals_are_refused_unless_safe() {
    let local = local();
    let fresh = heard(&[(2, "b"), (3, "c"), (4, "a")], Duration::ZERO);
    let stale = heard(&[(2, "b"), (3, "c"), (4, "a")], 2 * REACHABLE);
    // Never below the minimum, even forced.
    refused(minimum(&local, &[1, 2], 3), "minimum");
    assert!(minimum(&local, &[1, 2, 4], 3).is_ok());
    // Reachable and not drained; nor may a new leader that has not heard everyone call a voter unreachable.
    refused(
        removable(&local, &[1, 2, 3], 4, false, false, true, &fresh),
        "reachable",
    );
    refused(
        removable(&local, &[1, 2, 3], 4, false, false, false, &stale),
        "reachable",
    );
    assert!(removable(&local, &[1, 2, 3], 4, true, false, true, &fresh).is_ok());
    assert!(removable(&local, &[1, 2, 3], 4, false, false, true, &stale).is_ok());
    // Removing 2 leaves domain a with two of three voters, where it had two of four.
    let lopsided = removable(&local, &[1, 3, 4], 2, true, false, true, &fresh);
    refused(lopsided, "failure domain");
    let unknown = heard(&[(2, "b"), (3, "c")], Duration::ZERO);
    refused(
        removable(&local, &[1, 3, 4], 2, true, false, true, &unknown),
        "not known",
    );
    // Force overrides reachability and domains for a lost node.
    assert!(removable(&local, &[1, 3, 4], 2, false, true, false, &fresh).is_ok());
}

/// A forced removal is logged.
#[tokio::test(start_paused = true)]
async fn a_forced_removal_is_logged() {
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buffer = Buffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    removable(
        &local(),
        &[1, 3, 4],
        2,
        false,
        true,
        false,
        &BTreeMap::new(),
    )
    .unwrap();
    let logged = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(
        logged.contains("forced removal") && logged.contains("id=2"),
        "{logged}"
    );
}

#[test]
fn a_domain_majority_is_lopsided() {
    assert!(lopsided([Some("a"), Some("a"), Some("b")].into_iter()));
    assert!(!lopsided(
        [Some("a"), Some("a"), Some("b"), Some("c")].into_iter()
    ));
    assert!(!lopsided([Some("a"), None, Some("b")].into_iter()));
    assert!(!lopsided([None, None, None].into_iter()));
    // An empty domain means none, so voters without one are not one domain.
    assert!(!lopsided([Some(""), Some(""), Some("a")].into_iter()));
}

fn packet(to: u64, invite: bool) -> Request<pb::WriterPacket> {
    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgHeartbeat);
    message.from = 1;
    message.to = to;
    let mut request = Request::new(pb::WriterPacket {
        voters: founding_voters(),
        payload: message.write_to_bytes().unwrap(),
        invite,
    });
    request.extensions_mut().insert(caller(&["10.0.0.1"]));
    request
}

fn founding_voters() -> Vec<String> {
    (1..=3).map(|id| format!("10.0.0.{id}:7000")).collect()
}

/// A blank node takes a member ID only from an invitation, and never a founding voter's: a replacement disk at a
/// current voter's address cannot become that voter with no memory of its votes.
#[tokio::test]
async fn a_blank_node_joins_only_by_invitation() {
    use pb::writer_raft_server::WriterRaft as _;
    let engine: Arc<dyn StorageEngine> =
        Arc::new(crate::storage::memory::MemoryEngine::new("raft"));
    let (joining, mut joined) = Joining::new(founding_voters(), engine.clone());
    assert!(joining.step(packet(4, false)).await.is_err());
    assert!(joining.step(packet(2, true)).await.is_err());
    assert!(joined.try_recv().is_err() && fresh(&*engine).unwrap());
    assert!(joining.step(packet(4, true)).await.is_err());
    assert_eq!(joined.try_recv().unwrap(), 4);
    let (id, saved) = open(&*engine, &founding_voters(), &[], 0, (0, 0), false).unwrap();
    assert_eq!((id, saved.disk.conf().voters), (4, vec![1, 2, 3]));
}

/// A founder is alone only if no change in its log, applied or not, added another member.
#[test]
fn a_founder_with_later_changes_in_its_log_is_not_alone() {
    let voters = vec!["10.0.0.1:7000".to_owned()];
    let engine = crate::storage::memory::MemoryEngine::new("raft");
    let (id, mut saved) = open(&engine, &voters, &[], 1, (0, 0), false).unwrap();
    assert!(alone(&saved, id));
    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryConfChange);
    entry.index = 1;
    entry.term = 1;
    saved.entries.push(entry);
    assert!(!alone(&saved, id));
    assert!(!alone(&saved, 2));
}
