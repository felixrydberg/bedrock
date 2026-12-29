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
        preview_urls: true,
        replaces: "0a".into(),
    };
    let decoded = decode(Some(record.encode_to_vec())).unwrap().unwrap();
    assert_eq!(decoded, record);
    assert_eq!(decoded.bundle(), Some(bundle));
    assert_eq!(Deployment::default().bundle(), None);
    // A rerun's publish answers a newer revision, and it finds a later activation; the request is the same.
    let rerun = Deployment {
        cdn_revision: 12,
        replaces: "0b".into(),
        ..record.clone()
    };
    assert_eq!(rerun.requested(), record.requested());
    // A record from before `preview_urls` (#301), here of Worker `w1` alone, has previews off.
    let old = decode(Some(b"\x0a\x02w1".to_vec())).unwrap().unwrap();
    assert!(old.worker_id == "w1" && !old.preview_urls);
    let closed = Deployment {
        preview_urls: false,
        ..record.clone()
    };
    assert_ne!(closed.requested(), record.requested());
    // What a deploy writes first is pending, and so is a record without a state.
    assert!(record.requested().is(State::Pending));
    assert!(Deployment::default().is(State::Pending));
    assert!(decode(Some(vec![0xff])).is_err());
    let unknown = Deployment { state: 7, ..record };
    assert!(decode(Some(unknown.encode_to_vec())).is_err());
}

/// Every tenant's name for a Worker fits one hostname label and stays the same (#305).
#[test]
fn a_unique_name_is_one_label_of_its_tenant() {
    assert_eq!(unique("one", "shop"), unique("one", "shop"));
    assert_ne!(unique("one", "shop"), unique("two", "shop"));
    // The owner and the name are kept apart.
    assert_ne!(unique("on", "eshop"), unique("one", "shop"));
    assert!(unique("one", "shop").starts_with("shop-"));
    let long = "a".repeat(63);
    for name in ["shop", "a", "my-app_2", &long, &long[..62], &long[..32]] {
        let unique = unique("one", name);
        assert!(is_label(name) && is_label(&unique), "{unique}");
        assert_eq!(unique.len(), (name.len() + 7).min(63));
    }
    // Cut to the same start, they still differ.
    assert_ne!(unique("one", &long), unique("one", &long[..62]));
    let id = "0123456789abcdef0123456789abcdef";
    for name in ["", "-a", "MyApp", "a.b", "é", id, &"a".repeat(64)] {
        assert!(!is_label(name), "{name}");
    }
    // Any name can be looked up, also one that no Worker can have.
    assert_eq!(unique("one", &"é".repeat(80)).chars().count(), 63);
}

/// A Worker ID that a Gateway would take for a deployment ID (#301) is refused before anything is read or written.
#[cfg(not(madsim))]
#[tokio::test]
async fn a_worker_id_in_the_form_of_a_deployment_id_is_refused() {
    let id = "0123456789abcdef0123456789abcdef";
    assert!(is_id(id) && is_id(&crate::uuid()));
    for other in [
        &id[1..],
        &format!("{id}0"),
        &id.to_uppercase(),
        &id.replace('f', "g"),
    ] {
        assert!(!is_id(other), "{other}");
    }
    let admin = crate::admin::Admin::new();
    let peers = std::sync::Arc::new(crate::transport::Peers::new(&admin));
    let deployer = Deployer {
        client: Client::new(&admin, peers, Vec::new(), String::new()),
        publisher: Publisher {
            origin: std::sync::Arc::new(cdn::S3::new(
                std::sync::Arc::new(object_store::memory::InMemory::new()),
                None,
            )),
            bulks: std::sync::Arc::new(cdn::WriteApi {
                addresses: Vec::new(),
                token: String::new(),
                tls: None,
            }),
            bulk_max_bytes: 1 << 20,
        },
    };
    let deploy = async |worker: &str| {
        let deploy = Deploy {
            deployment_id: "d1",
            record: Deployment {
                worker_id: worker.into(),
                ..Default::default()
            },
            files: &[],
            wait: None,
            activate: false,
        };
        deployer.deploy(deploy).await
    };
    assert!(matches!(deploy(id).await, Err(Error::Invalid(_))));
    // Any other goes on to Quicksilver, which this client cannot reach.
    assert!(matches!(deploy("w1").await, Err(Error::Unavailable(_))));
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
    let workflow = |durable_object: &str| {
        let mut deployment = with(durable_object, "");
        let mut settings = Settings::decode(deployment.settings.as_slice()).unwrap();
        settings.bindings[0].workflow = "flow".into();
        deployment.settings = settings.encode_to_vec();
        deployment
    };
    assert!(workflow("").settings().is_ok());
    assert!(workflow("ns").settings().is_err());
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
    // A Durable Object, D1, KV, queue or workflow binding reaches its owner's data, so it needs one.
    let unowned = |deployment| Deployment {
        owner: String::new(),
        ..deployment
    };
    assert!(unowned(with("ns", "")).settings().is_err());
    assert!(unowned(with("", "db")).settings().is_err());
    assert!(unowned(kv("")).settings().is_err());
    assert!(unowned(workflow("")).settings().is_err());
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
        owner: "tenant".into(),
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

#[test]
fn the_cron_marker_names_one_actor_in_one_region() {
    let settings = |crons: &[&str], region: &str| Settings {
        crons: crons.iter().map(|c| c.to_string()).collect(),
        cron_region: region.into(),
        ..Default::default()
    };
    let (with, without) = (settings(&["* * * * *"], "eu"), settings(&[], ""));
    let elsewhere = settings(&["* * * * *"], "us");
    let actor = |marker: Option<&str>, settings, armed| {
        cron_actor(marker.map(str::as_bytes), settings, armed)
    };
    let armed = |id: &str, arming| CronActor::Armed {
        id: id.into(),
        arming,
    };
    // Schedules activate only with an actor that set its alarm: one seen now, or a marker that says so.
    assert_eq!(actor(None, &without, None).unwrap(), CronActor::Unneeded);
    for (marker, seen, recorded) in [
        (None, None, None),
        (None, Some("eu_a"), None),
        (Some("arming/eu_a"), None, Some("eu_a")),
        (Some("arming/eu_b"), Some("eu_a"), Some("eu_b")),
    ] {
        assert_eq!(
            actor(marker, &with, seen).unwrap(),
            CronActor::Unarmed(recorded.map(str::to_owned))
        );
    }
    assert_eq!(
        actor(Some("arming/eu_a"), &with, Some("eu_a")).unwrap(),
        armed("eu_a", true)
    );
    assert_eq!(
        actor(Some("arming/eu_a"), &without, None).unwrap(),
        CronActor::Unneeded
    );
    // Later activations ask it to read again, also to stop its schedules.
    for settings in [&with, &without] {
        assert_eq!(
            actor(Some("eu_a"), settings, None).unwrap(),
            armed("eu_a", false)
        );
    }
    // Refused before anything waits for an actor in the wrong region.
    assert!(actor(Some("arming/eu_a"), &elsewhere, None).is_err());
    assert!(actor(Some("eu_a"), &elsewhere, None).is_err());
    assert!(actor(Some("deleting/eu_a"), &without, None).is_err());
}

#[test]
fn settings_refuse_bad_schedules() {
    let settings = |crons: Vec<String>, region: &str| Deployment {
        settings: Settings {
            crons,
            cron_region: region.into(),
            ..Default::default()
        }
        .encode_to_vec(),
        ..Default::default()
    };
    let every = "* * * * *".to_owned();
    assert!(settings(vec![every.clone()], "eu").settings().is_ok());
    assert!(settings(vec![every.clone()], "").settings().is_err());
    assert!(settings(vec!["* * *".into()], "eu").settings().is_err());
    assert!(
        settings(vec![every; cron::MAX_CRONS + 1], "eu")
            .settings()
            .is_err()
    );
}

#[test]
fn limits_are_checked_and_their_replies_read_back() {
    let with = |limits| {
        Deployment {
            settings: Settings {
                limits: Some(limits),
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        }
        .settings()
    };
    let unset = Limits::default();
    assert!(with(unset).is_ok());
    assert_eq!(
        (unset.wall(), unset.cpu_stall(), unset.memory_mb()),
        (Duration::from_secs(30), Duration::from_secs(10), 256)
    );
    for (wall_ms, cpu_stall_ms, memory_mb, ok) in [
        (MAX_WALL_MS, 50, 64, true),
        (1, 30_000, 1024, true),
        (MAX_WALL_MS + 1, 0, 0, false),
        (0, 49, 0, false),
        (0, 30_001, 0, false),
        (0, 0, 63, false),
        (0, 0, 1025, false),
    ] {
        let limits = Limits {
            wall_ms,
            cpu_stall_ms,
            memory_mb,
        };
        assert_eq!(with(limits).is_ok(), ok, "{limits:?}");
    }
    for limit in [Limit::Cpu, Limit::Wall, Limit::Memory] {
        let code = limit.code() as i32;
        assert_eq!(Limit::of(code, limit.message()), Some(limit));
        assert_eq!(Limit::of(code, "something else"), None);
    }
}
