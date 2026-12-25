use bedrock_lib::actors::{
    ActorNamespace, Dc, FORMAT_VERSION, Kind, SQLITE_PAGE, SQLITE_SIZE_KEY, Topology,
};
use bedrock_lib::auth::{ApiKey, Status};
use bedrock_lib::cdn::{Hash, PathRow};
use bedrock_lib::d1::Database;
use bedrock_lib::deploy::{Binding, Deployment, Settings, State};
use bedrock_lib::volume;
use prost::Message;
use serde_json::json;

use super::decode::{Row, row};
use super::*;

#[test]
fn arguments_are_consistent() {
    parser().debug_assert();
}

#[test]
fn a_worker_deploys_an_earlier_deployment_or_an_upload() {
    let parse = |arguments: &str| {
        let line = format!("bedrock-cli worker deploy site {arguments}");
        parser().try_get_matches_from(line.split_whitespace())
    };
    assert!(parse("d1").is_ok());
    assert!(parse("--assets public --upload-only").is_ok());
    assert!(parse("d1 --assets public").is_err());
}

#[test]
fn help_lists_the_commands_of_every_group() {
    let help = parser().render_help().to_string();
    for command in [
        "\n  status\n",
        "\n  admin <NODE> [PATH]\n",
        "\n  worker deploy <WORKER> [DEPLOYMENT]\n",
        "\n  worker route <WORKER> <HOSTNAME>\n",
        "\n  record get <DATASET> <NAMESPACE> <KEY>\n",
    ] {
        assert!(help.contains(command), "{command} in {help}");
    }
    assert!(
        !help.contains("\n      \n"),
        "a command without a description: {help}"
    );
}

fn quicksilver(namespace: &str, key: &str, value: &[u8]) -> Row {
    row("quicksilver", namespace, key.as_bytes(), value)
}

fn deployment(state: State) -> Vec<u8> {
    let settings = Settings {
        bindings: vec![Binding {
            name: "KV".into(),
            kv: "abc".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    Deployment {
        worker_id: "site".into(),
        owner: "acme".into(),
        state: state as i32,
        settings: settings.encode_to_vec(),
        ..Default::default()
    }
    .encode_to_vec()
}

#[test]
fn records_decode_by_their_key() {
    let key = ApiKey {
        tenant: "acme".into(),
        permissions: vec!["d1:read".into()],
        status: Status::Revoked as i32,
        ..Default::default()
    };
    let key = row("auth", "keys", b"ab12", &key.encode_to_vec());
    assert_eq!((key.kind, key.tenant.as_deref()), ("key", Some("acme")));
    assert_eq!(key.value["status"], "revoked");

    let topology = Topology {
        format_version: FORMAT_VERSION,
        region: "eu".into(),
        version: 3,
        dcs: vec![Dc {
            name: "arn1".into(),
            cells: vec!["eu-1a".into()],
        }],
        previous_dcs: Vec::new(),
    };
    let bytes = topology.encode_to_vec();
    let topology = quicksilver("infrastructure", "topology/region/eu", &bytes);
    assert_eq!(topology.value["dcs"], json!({ "arn1": ["eu-1a"] }));
    // Its readers check the record against its key.
    let elsewhere = quicksilver("infrastructure", "topology/region/us", &bytes);
    assert!(elsewhere.value["error"].is_string());

    let namespace = ActorNamespace {
        format_version: FORMAT_VERSION,
        worker: "site".into(),
        class: "Counter".into(),
        kind: Kind::Do as i32,
        owner: "acme".into(),
        region: String::new(),
    };
    let namespace = quicksilver("infrastructure", "actor_ns/ns1", &namespace.encode_to_vec());
    assert_eq!((namespace.kind, namespace.id()), ("actor_ns", "ns1"));
    assert_eq!(namespace.value["kind"], "do");

    let live = quicksilver("deployments", "deployment/d1", &deployment(State::Live));
    assert_eq!(live.value["state"], "live");
    let bindings = &live.value["settings"]["bindings"];
    assert_eq!(*bindings, json!([{ "name": "KV", "kv": "abc" }]));
    assert!(!live.deleted());

    let path = PathRow {
        sha256: Hash::of(b"page"),
        content_type: "text/html".into(),
        size: 4,
    };
    let path = row(
        "cdn",
        "deployments",
        b"path/d1/a/b.html",
        &path.encode().unwrap(),
    );
    assert_eq!((path.kind, &path.value["size"]), ("path", &json!(4)));

    let raw = quicksilver("infrastructure", "smoke", b"v1");
    assert_eq!((raw.kind, raw.value), ("unknown", json!("v1")));
    let raw = quicksilver("infrastructure", "smoke", &[0, 255]);
    assert_eq!(raw.value, json!({ "hex": "00ff" }));
}

#[test]
fn a_record_its_readers_refuse_shows_an_error() {
    for (key, value) in [
        ("actor_ns/x", &b"\xff"[..]),
        ("d1/x", b""),
        ("queue/x", b""),
        ("kv/namespaces/x", b""),
        ("topology/region/eu", b""),
    ] {
        let row = quicksilver("infrastructure", key, value);
        assert!(row.value["error"].is_string(), "{key}: {}", row.value);
    }
}

#[test]
fn workers_gather_what_names_them() {
    let rows = [
        quicksilver("deployments", "deployment/d1", &deployment(State::Live)),
        quicksilver("deployments", "deployment/d2", &deployment(State::Deleted)),
        quicksilver("deployments", "worker/site/active", b"d1"),
        quicksilver("deployments", "host/www.example.com", b"site"),
        quicksilver("deployments", "host/other.example.com", b"other"),
    ];
    let workers = worker::summaries(&rows);
    let site = json!({
        "tenant": "acme",
        "active": "d1",
        "cron": null,
        "hostnames": ["www.example.com"],
        "deployments": ["d1"],
    });
    assert_eq!(workers["site"], site);
    assert_eq!(workers["other"]["hostnames"], json!(["other.example.com"]));
}

#[test]
fn a_workers_deployments_are_oldest_first() {
    let published = |id: &str, cdn_revision| {
        let record = Deployment {
            worker_id: "site".into(),
            cdn_revision,
            ..Default::default()
        };
        quicksilver(
            "deployments",
            &format!("deployment/{id}"),
            &record.encode_to_vec(),
        )
    };
    let rows = vec![published("a", 0), published("b", 10), published("c", 2)];
    let workers = worker::summaries(&worker::oldest_first(rows));
    assert_eq!(workers["site"]["deployments"], json!(["c", "b", "a"]));
}

#[test]
fn a_deployments_files_are_its_assets_and_its_script() {
    let (page, script) = (Hash::of(b"page"), Hash::of(b"script"));
    let row_of_page = PathRow {
        sha256: page,
        content_type: "text/html".into(),
        size: 4,
    };
    let kept = |key: String, value: &[u8]| row("cdn", "deployments", key.as_bytes(), value);
    let kept = [
        kept("path/d1/a/b.html".into(), &row_of_page.encode().unwrap()),
        kept(format!("ref/{page}/d1"), b""),
        kept(format!("ref/{script}/d1"), b""),
    ];
    let deployments = [quicksilver(
        "deployments",
        "deployment/d1",
        &deployment(State::Live),
    )];
    let files = worker::files(&kept, &deployments);
    assert_eq!(files.len(), 2, "{files:?}");
    assert_eq!(files[0]["path"], "a/b.html");
    assert_eq!(files[0]["sha256"], page.to_string());
    assert_eq!(files[1]["path"], json!(null));
    assert_eq!(files[1]["sha256"], script.to_string());
    assert!(files.iter().all(|file| file["worker"] == "site"));
}

#[test]
fn the_examples_wrangler_configurations_deploy() {
    let examples = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples");
    for name in ["site", "counter", "guestbook", "jobs", "workflow"] {
        let dir = std::path::Path::new(examples).join(name);
        let upload = wrangler::upload(&dir, None).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(upload.worker, name);
    }
}

fn wrangler(text: &str) -> Result<worker::Upload> {
    wrangler::convert(text, false, std::path::Path::new("app"), None)
}

#[test]
fn a_wrangler_configuration_becomes_a_deploy() {
    let upload = wrangler(
        r#"{
            // A comment, and trailing commas.
            "name": "app", "main": "dist/index.js", "compatibility_flags": ["nodejs_compat"],
            "assets": { "directory": "public", "not_found_handling": "single-page-application", "run_worker_first": ["/api/*"] },
            "kv_namespaces": [{ "binding": "MY_CACHE", "preview_id": "x" }, { "binding": "K", "id": "0f2a" }],
            "d1_databases": [{ "binding": "DB", "database_name": "main", "database_id": "11111111-2222-3333-4444-555555555555" }],
            "queues": { "producers": [{ "binding": "Q", "queue": "jobs" }], "consumers": [{ "queue": "jobs", "max_retries": 7 }] },
            "routes": ["example.com/*"],
        }"#,
    )
    .unwrap();
    let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    assert_eq!(upload.script, Some("app/dist/index.js".into()));
    assert_eq!(
        upload.kv,
        [pair("MY_CACHE", "app-my-cache"), pair("K", "0f2a")]
    );
    assert_eq!(upload.d1, [pair("DB", "main")]);
    assert_eq!(upload.queue, [pair("Q", "jobs")]);
    let extra = upload.wrangler.unwrap();
    assert!(extra.spa);
    assert_eq!(extra.worker_first, ["/api/*"]);
    assert_eq!(extra.consumers[0].max_retries, Some(7));
    assert_eq!(extra.ignored, ["routes", "kv_namespaces.preview_id"]);

    let toml = "name = 'app'\nmain = 'a.js'\n[[d1_databases]]\nbinding = 'DB'\n";
    let upload = wrangler::convert(toml, true, std::path::Path::new("app"), None).unwrap();
    assert_eq!(upload.d1, [pair("DB", "app-db")]);
}

#[test]
fn a_wrangler_setting_bedrock_lacks_is_refused() {
    for (setting, named) in [
        (
            r#""r2_buckets": [{ "binding": "B", "bucket_name": "b" }]"#,
            "r2_buckets",
        ),
        (r#""main": "src/index.ts""#, "--script"),
        (r#""vars": { "LIMIT": 5 }"#, "LIMIT"),
        (r#""compatibility_flags": ["experimental"]"#, "experimental"),
        (
            r#""main": "a.js", "assets": { "not_found_handling": "single-page-application" }"#,
            "run_worker_first",
        ),
        (
            r#""assets": { "run_worker_first": ["/*", "!/public/*"] }"#,
            "!/public/*",
        ),
        (
            r#""durable_objects": { "bindings": [{ "name": "A", "class_name": "A", "script_name": "other" }] }"#,
            "script_name",
        ),
    ] {
        let error = wrangler(&format!(r#"{{ "name": "app", {setting} }}"#)).err();
        let error = error
            .unwrap_or_else(|| panic!("{setting} was accepted"))
            .to_string();
        assert!(error.contains(named), "{setting}: {error}");
    }
}

#[test]
fn an_export_reads_only_what_two_slots_hold() {
    let slot = |epoch, seq| {
        let end = Some(volume::LogEnd { seq, epoch });
        let slot = volume::Slot {
            end,
            ..Default::default()
        };
        (Default::default(), slot)
    };
    let agreed = |slots: &[_]| actor::agreed(slots).map(|(_, end)| end);
    assert_eq!(agreed(&[slot(2, 9), slot(2, 8), slot(2, 8)]), Some((2, 8)));
    assert_eq!(agreed(&[slot(2, 9), slot(2, 9), slot(2, 8)]), Some((2, 9)));
    assert_eq!(agreed(&[slot(1, 9), slot(2, 9), slot(2, 8)]), None);
}

#[test]
fn an_export_is_the_databases_pages_up_to_its_size() {
    let value = |key: &[u8], value: Vec<u8>| volume::Value {
        key: key.into(),
        value: Some(value),
    };
    let page = |n: u32| value(&n.to_be_bytes(), vec![n as u8 + 1; SQLITE_PAGE]);
    let size = |pages: usize| {
        let bytes = (pages * SQLITE_PAGE) as u64;
        value(SQLITE_SIZE_KEY, bytes.to_be_bytes().into())
    };
    let export = |batches: &[&[volume::Value]]| {
        let mut database = actor::Database::new(tempfile::NamedTempFile::new().unwrap());
        for values in batches {
            database.add(values).unwrap();
        }
        database.finish().map(|(file, size)| {
            let bytes = std::fs::read(file.path()).unwrap();
            assert_eq!(bytes.len() as u64, size);
            bytes
        })
    };
    let whole = [[1; SQLITE_PAGE], [2; SQLITE_PAGE]].concat();
    let shrunk = export(&[&[page(0)], &[page(1), page(2), page(4), size(2)]]);
    assert_eq!(shrunk.unwrap(), whole);
    assert!(export(&[&[page(0), page(2), size(3)]]).is_err());
    assert!(export(&[&[page(0), size(2)]]).is_err());
    assert!(export(&[&[value(b"job/1", b"x".into())]]).is_err());
}

#[test]
fn a_binding_names_its_tenants_resource() {
    let database = |id: &str, owner: &str, name: &str| {
        let record = Database {
            version: bedrock_lib::d1::FORMAT_VERSION,
            owner: owner.into(),
            name: name.into(),
            created_at: 1,
        };
        quicksilver(
            "infrastructure",
            &format!("d1/{id}"),
            &record.encode_to_vec(),
        )
    };
    let rows = [
        database("eu_a", "acme", "notes"),
        database("eu_b", "acme", "twice"),
        database("eu_c", "acme", "twice"),
        database("eu_d", "other", "theirs"),
    ];
    let named = |wanted| worker::named(&rows, "d1", "acme", wanted);
    assert_eq!(named("notes"), Ok(Some("eu_a".into())));
    assert_eq!(named("eu_b"), Ok(Some("eu_b".into())));
    assert!(named("twice").is_err());
    for missing in ["theirs", "eu_d", "nothing"] {
        assert_eq!(named(missing), Ok(None), "{missing}");
    }
}

#[test]
fn an_address_range_no_gateway_could_match_is_refused() {
    let create = |range| {
        Cli::try_parse_from(["bedrock-cli", "key", "create", "--allowed-ip", range]).is_ok()
    };
    for range in ["any", "10.0.0.1", "10.0.0.0/8", "2001:db8::/32"] {
        assert!(create(range), "{range}");
    }
    for range in ["10.0.0.0/33", "10.0.0", "10.0.0.0/x", ""] {
        assert!(!create(range), "{range}");
    }
}
