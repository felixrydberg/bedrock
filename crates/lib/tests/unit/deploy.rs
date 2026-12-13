use super::*;

#[test]
fn keys_have_one_parse() {
    assert_eq!(deployment_key("d1").unwrap(), b"deployment/d1");
    assert_eq!(active_key("w1").unwrap(), b"worker/w1/active");
    assert_eq!(
        host_key("shop.example.com").unwrap(),
        b"host/shop.example.com"
    );
    assert!(matches!(
        host_key("Shop.example.com"),
        Err(Error::Invalid(_))
    ));
    for bad in ["", "a/b"] {
        assert!(matches!(host_key(bad), Err(Error::Invalid(_))));
        assert!(matches!(deployment_key(bad), Err(Error::Invalid(_))));
        assert!(matches!(active_key(bad), Err(Error::Invalid(_))));
    }
    // A compiled-cache entry's ID (#99 / B-48) is never a deployment's.
    let reserved = cdn::compiled_id(&Hash::of(b"key"));
    assert!(matches!(deployment_key(&reserved), Err(Error::Invalid(_))));
    assert!(deployment_key(&reserved[..64]).is_ok());
}

#[test]
fn a_record_round_trips_and_names_its_bundle() {
    let bundle = Hash::of(b"worker");
    let record = Deployment {
        worker_id: "w1".into(),
        bundle: bundle.0.to_vec(),
        cdn_revision: 9,
        worker_first: vec!["/api/*".into()],
        missing: Missing::Fallback as i32,
        fallback: "index.html".into(),
        settings: b"opaque".to_vec(),
        state: State::Live as i32,
        assets: Hash::of(b"assets").0.to_vec(),
    };
    let decoded = decode(Some(record.encode_to_vec())).unwrap().unwrap();
    assert_eq!(decoded, record);
    assert_eq!(decoded.bundle(), Some(bundle));
    assert_eq!(Deployment::default().bundle(), None);
    // A rerun's publish answers a newer revision; the request is the same.
    let rerun = Deployment {
        cdn_revision: 12,
        ..record.clone()
    };
    assert_eq!(rerun.requested(), record.requested());
    // What a deploy writes first is pending, and so is a record without a state.
    assert!(record.requested().is(State::Pending));
    assert!(Deployment::default().is(State::Pending));
    assert!(decode(Some(vec![0xff])).is_err());
    let unknown = Deployment { state: 7, ..record };
    assert!(decode(Some(unknown.encode_to_vec())).is_err());
}

#[test]
fn a_repeated_cell_counts_once() {
    let cell = |name: &str| Location {
        region: "eu".into(),
        dc: "arn1".into(),
        cell: name.into(),
    };
    let wait = |cells: Vec<Location>, threshold| Wait {
        cells,
        threshold,
        timeout: Duration::from_secs(1),
    };
    let once = distinct(wait(vec![cell("a"), cell("a"), cell("b")], 2)).unwrap();
    assert_eq!(once.cells, vec![cell("a"), cell("b")]);
    assert!(matches!(
        distinct(wait(vec![cell("a"), cell("a")], 2)),
        Err(Error::Invalid(_))
    ));
}
