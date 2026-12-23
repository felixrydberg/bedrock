use super::*;

#[test]
fn keys_have_one_parse() {
    assert_eq!(deployment_key("d1").unwrap(), b"deployment/d1");
    assert_eq!(active_key("w1").unwrap(), b"worker/w1/active");
    assert_eq!(
        host_key("shop.example.com").unwrap(),
        b"host/shop.example.com"
    );
    for noncanonical in [
        "Shop.example.com",
        "shop.example.com.",
        "shop.example.com:443",
    ] {
        assert!(matches!(host_key(noncanonical), Err(Error::Invalid(_))));
    }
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
        settings: Settings::default().encode_to_vec(),
        state: State::Live as i32,
        assets: Hash::of(b"assets").0.to_vec(),
        owner: "tenant".into(),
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

/// A binding names one target, so the host and the shim cannot disagree on what it is (#119 / S-11).
#[test]
fn a_binding_names_one_target() {
    let with = |durable_object: &str, d1: &str| Deployment {
        settings: Settings {
            bindings: vec![Binding {
                name: "B".into(),
                durable_object: durable_object.into(),
                d1: d1.into(),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec(),
        owner: "tenant".into(),
        ..Default::default()
    };
    assert!(with("ns", "").settings().is_ok());
    assert!(with("", "db").settings().is_ok());
    assert!(with("ns", "db").settings().is_err());
    let mut both = with("ns", "");
    let mut settings = Settings::decode(both.settings.as_slice()).unwrap();
    settings.bindings[0].assets = true;
    both.settings = settings.encode_to_vec();
    assert!(both.settings().is_err());
    let kv = |durable_object: &str| {
        let mut deployment = with(durable_object, "");
        let mut settings = Settings::decode(deployment.settings.as_slice()).unwrap();
        settings.bindings[0].kv = "namespace".into();
        deployment.settings = settings.encode_to_vec();
        deployment
    };
    assert!(kv("").settings().is_ok());
    assert!(kv("ns").settings().is_err());
    // Assets and a KV namespace are two targets on one binding, and fine on two.
    let mixed = |names: [&str; 2]| {
        let mut deployment = kv("");
        let mut settings = Settings::decode(deployment.settings.as_slice()).unwrap();
        settings.bindings.push(Binding {
            name: names[1].into(),
            assets: true,
            ..Default::default()
        });
        if names[0] == names[1] {
            settings.bindings.pop();
            settings.bindings[0].assets = true;
        }
        deployment.settings = settings.encode_to_vec();
        deployment
    };
    assert!(mixed(["B", "ASSETS"]).settings().is_ok());
    assert!(mixed(["B", "B"]).settings().is_err());
    // Without an owner, a D1 or KV binding could reach any tenant's data.
    let unowned = |deployment| Deployment {
        owner: String::new(),
        ..deployment
    };
    assert!(unowned(with("ns", "")).settings().is_ok());
    assert!(unowned(with("", "db")).settings().is_err());
    assert!(unowned(kv("")).settings().is_err());
    assert!(unowned(mixed(["B", "ASSETS"])).settings().is_err());
}

/// A name binds once, so the host and the shim resolve it alike, and only a date reaches the sandbox's config.
#[test]
fn binding_names_are_unique_and_the_date_is_a_date() {
    let deployment = |names: &[&str], date: &str| Deployment {
        settings: Settings {
            bindings: names
                .iter()
                .map(|name| Binding {
                    name: (*name).into(),
                    durable_object: "ns".into(),
                    ..Default::default()
                })
                .collect(),
            compatibility_date: date.into(),
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };
    assert!(deployment(&["A", "B"], "").settings().is_ok());
    assert!(deployment(&["A", "A"], "").settings().is_err());
    assert!(deployment(&[], "2025-09-01").settings().is_ok());
    for date in ["2025-9-01", "2025-09-01\"", "2025/09/01", "2025-09-011"] {
        assert!(deployment(&[], date).settings().is_err(), "{date}");
    }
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

#[test]
fn a_bundle_is_refused_over_the_limit_and_only_one_is_taken() {
    let file = |path: Option<&str>, len: usize| {
        File::new(
            path.map(Into::into),
            "application/javascript",
            vec![b'/'; len],
        )
    };
    let at_limit = [
        file(None, MAX_BUNDLE),
        file(Some("big.bin"), MAX_BUNDLE + 1),
    ];
    assert_eq!(
        bundle_of(&at_limit).unwrap().map(|f| f.size as usize),
        Some(MAX_BUNDLE)
    );
    assert!(bundle_of(&at_limit[1..]).unwrap().is_none());
    let over = [file(None, MAX_BUNDLE + 1)];
    assert!(matches!(bundle_of(&over), Err(Error::Invalid(m)) if m.contains("limit")));
    let two = [file(None, 1), file(None, 1)];
    assert!(matches!(bundle_of(&two), Err(Error::Invalid(_))));
}
