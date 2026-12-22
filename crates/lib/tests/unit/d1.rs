use super::*;

const ID: &str = "eu_aaaaaaaaaaaaaaaaaaaaaaaaaa";

#[test]
fn keys_need_an_actor_id() {
    assert_eq!(key(ID).unwrap(), format!("d1/{ID}").into_bytes());
    for bad in ["", "eu", "eu_short", "d1/x"] {
        assert!(key(bad).is_err(), "{bad}");
    }
    let actor = actor(ID);
    assert_eq!(
        (actor.namespace.as_str(), actor.kind),
        (NAMESPACE_ID, Kind::D1 as i32)
    );
}

#[test]
fn records_round_trip_and_invalid_ones_are_refused() {
    let record = Database {
        version: FORMAT_VERSION,
        owner: "t1".into(),
        name: "db".into(),
        state: State::Active as i32,
        created_at: 1,
    };
    assert_eq!(
        Database::decode_record(&record.encode_to_vec()).unwrap(),
        record
    );
    assert!(record.active());
    for bad in [
        Database {
            version: 2,
            ..record.clone()
        },
        Database {
            owner: String::new(),
            ..record.clone()
        },
        Database {
            name: String::new(),
            ..record.clone()
        },
        Database {
            state: 7,
            ..record.clone()
        },
        Database {
            created_at: YEAR_10000_MS,
            ..record.clone()
        },
    ] {
        assert_eq!(
            Database::decode_record(&bad.encode_to_vec())
                .unwrap_err()
                .code(),
            tonic::Code::DataLoss
        );
    }
}

/// A host must tell a purge from every query a client could send, and an alarm's or socket event's empty payload.
#[test]
fn only_a_purge_event_reads_as_one() {
    assert_eq!(purge_revision(&purge_event(7)), Some(7));
    let request = |method: &str, body: &str| {
        let request = pb::HttpRequest {
            method: method.into(),
            url: "/query".into(),
            body: body.into(),
            ..Default::default()
        };
        purge_revision(&request.encode_to_vec())
    };
    assert_eq!(request("POST", "7"), None);
    assert_eq!(request("DELETE", ""), None);
    assert_eq!(purge_revision(b""), None);
}

/// The changes of each commit.
#[derive(Default)]
struct Commits(std::sync::Mutex<Vec<cdn::Changes>>);

#[async_trait::async_trait]
impl Bulks for Commits {
    async fn commit(
        &self,
        _: &str,
        _: &str,
        changes: cdn::Changes,
        _: Option<u64>,
    ) -> Result<u64, cdn::Error> {
        self.0.lock().unwrap().push(changes);
        Ok(1)
    }
}

/// A marker written or removed apart from its record would leave an unfinished delete unseen, or finish it forever.
#[tokio::test]
async fn a_marker_changes_in_the_same_commit_as_its_record() {
    let commits = Commits::default();
    let marker = format!("d1-delete/{ID}").into_bytes();
    commit(&commits, ID, None, Some(Some(7)), None)
        .await
        .unwrap();
    remove(&commits, ID).await.unwrap();
    let record = key(ID).unwrap();
    assert_eq!(
        *commits.0.lock().unwrap(),
        [
            vec![
                (record.clone(), None),
                (marker.clone(), Some(7u64.to_be_bytes().to_vec()))
            ],
            vec![(record, None), (marker, None)],
        ]
    );
}

#[test]
fn only_retryable_topology_reads_are_unavailable() {
    for code in [Code::Unavailable, Code::DeadlineExceeded] {
        let error = topology_error(actors::Error::Read(code, "later".into()));
        assert!(matches!(error, cdn::Error::Unavailable(_)), "{error}");
    }
    for error in [
        actors::Error::Read(Code::DataLoss, "corrupt".into()),
        actors::Error::UnknownRegion("xx".into()),
        actors::Error::Malformed("bad".into()),
    ] {
        let error = topology_error(error);
        assert!(matches!(error, cdn::Error::Invalid(_)), "{error}");
    }
}
