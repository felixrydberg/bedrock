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
    ] {
        assert_eq!(
            Database::decode_record(&bad.encode_to_vec())
                .unwrap_err()
                .code(),
            tonic::Code::DataLoss
        );
    }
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
