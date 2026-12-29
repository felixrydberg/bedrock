use bedrock_lib::actors::{
    ActorNamespace, Dc, FORMAT_VERSION, Kind, SQLITE_PAGE, SQLITE_SIZE_KEY, Topology,
};
use bedrock_lib::auth::{ApiKey, Status};
use bedrock_lib::cdn::{Hash, PathRow};
use bedrock_lib::client::Table;
use bedrock_lib::d1::Database;
use bedrock_lib::deploy::{Binding, Deployment, Settings, State};
use bedrock_lib::queue::{self, Queue};
use bedrock_lib::replication::pb;
use bedrock_lib::volume;
use prost::Message;
use serde_json::json;

use super::decode::{Row, row};
use super::wrangler::Consumer;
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
fn arguments_that_could_not_work_are_refused() {
    let parse = |line: &str| Cli::try_parse_from(line.split_whitespace()).is_ok();
    assert!(parse("bedrock-cli key create --permission d1:read"));
    assert!(!parse("bedrock-cli key create --permission d1:raed"));
    assert!(parse("bedrock-cli actor scan d1 --id x --limit 1"));
    assert!(!parse("bedrock-cli actor scan d1 --id x --limit 0"));
}

#[tokio::test]
async fn the_current_folder_does_not_choose_the_cluster() {
    // Not by parsing a command, which reads BEDROCK_CONFIG.
    let command = Cli::command();
    let config = command.get_arguments().find(|arg| arg.get_id() == "config");
    assert!(config.unwrap().get_default_values().is_empty());
    let cli = Cli {
        config: None,
        tenant: None,
        command: Command::Status,
    };
    let error = run(cli).await.err().unwrap().to_string();
    assert!(error.contains("pass --config"), "{error}");
}

#[tokio::test]
async fn a_config_error_does_not_show_the_write_token() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), "node_id = 'cli'\nwrite_token = 'hunter2\n").unwrap();
    let error = Cluster::connect(file.path())
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("line 2"), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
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
    deployment_of("acme", state)
}

fn deployment_of(tenant: &str, state: State) -> Vec<u8> {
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
        owner: tenant.into(),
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
    // A name whose last deployment is gone does not pass its hostnames on.
    assert_eq!(worker::abandoned(&workers["site"]), None);
    let left = json!(["other.example.com"]);
    assert_eq!(worker::abandoned(&workers["other"]), Some(&left));
}

#[test]
fn a_repeated_delete_finds_what_was_not_released() {
    let deployments = [
        quicksilver("deployments", "deployment/d1", &deployment(State::Live)),
        quicksilver("deployments", "deployment/d2", &deployment(State::Deleted)),
        quicksilver("deployments", "deployment/d3", &deployment(State::Deleted)),
    ];
    let key = format!("ref/{}/d2", Hash::of(b"script"));
    let kept = [row("cdn", "deployments", key.as_bytes(), b"")];
    assert_eq!(worker::listed("site", &deployments, &kept), ["d1", "d2"]);
    assert!(worker::listed("other", &deployments, &kept).is_empty());
}

#[test]
fn a_deployment_made_during_a_delete_is_left() {
    let rows = [
        quicksilver("deployments", "deployment/d1", &deployment(State::Live)),
        quicksilver("deployments", "deployment/d2", &deployment(State::Deleted)),
        quicksilver("deployments", "deployment/d3", &deployment(State::Live)),
    ];
    assert_eq!(worker::unlisted(&rows, "site", &["d1".into()]), ["d3"]);
    assert!(worker::unlisted(&rows, "other", &[]).is_empty());
}

#[test]
fn a_table_of_a_relay_that_is_behind_is_not_healthy() {
    let member = pb::Member {
        status: pb::member::Status::Ready as i32,
        ..Default::default()
    };
    let healthy = |current| {
        let table = Table {
            revision: 1,
            current,
            members: [("a".into(), member.clone())].into(),
            directories: Default::default(),
        };
        decode::healthy("kv", &table)
    };
    assert!(healthy(true));
    assert!(!healthy(false));
}

#[test]
fn only_analytics_is_healthy_without_members() {
    let healthy = |service, current| {
        let table = Table {
            revision: 0,
            current,
            members: Default::default(),
            directories: Default::default(),
        };
        decode::healthy(service, &table)
    };
    for service in capabilities::SERVICES {
        assert_eq!(healthy(service, true), service == "analytics", "{service}");
    }
    assert!(!healthy("analytics", false));
}

#[test]
fn a_worker_is_its_active_deployments_tenants() {
    let of = |id: &str, tenant| {
        let record = deployment_of(tenant, State::Live);
        quicksilver("deployments", &format!("deployment/{id}"), &record)
    };
    let active = quicksilver("deployments", "worker/site/active", b"d1");
    let rows = [active, of("d1", "acme"), of("d2", "other")];
    assert_eq!(worker::summaries(&rows)["site"]["tenant"], "acme");
}

#[test]
fn a_repeated_deploy_replaces_no_later_one_and_undoes_no_delete() {
    let rows = [
        quicksilver("deployments", "deployment/d1", &deployment(State::Live)),
        quicksilver("deployments", "deployment/d2", &deployment(State::Pending)),
    ];
    let activates = |serving, id| worker::activates(&rows, "site", serving, id);
    assert_eq!(activates(Some("d3"), None), Ok(true));
    assert!(activates(None, Some("d1")).is_err());
    // It failed before it was live, or after.
    assert_eq!(activates(None, Some("new")), Ok(true));
    assert_eq!(activates(None, Some("d2")), Ok(true));
    assert!(activates(Some("d3"), Some("d2")).is_err());
    assert_eq!(activates(Some("d1"), Some("d1")), Ok(false));
    assert!(activates(Some("d3"), Some("d1")).is_err());
}

#[test]
fn a_workflow_deployed_from_another_region_keeps_its_own() {
    let workflow = |class: &str, region: &str| ActorNamespace {
        format_version: FORMAT_VERSION,
        worker: "site".into(),
        class: class.into(),
        kind: Kind::Workflow as i32,
        owner: "acme".into(),
        region: region.into(),
    };
    let rows = [(
        b"actor_ns/w".to_vec(),
        workflow("Flow", "eu").encode_to_vec(),
    )];
    let existing = |record: &ActorNamespace| actor::existing(&rows, record);
    let found = Some((&b"actor_ns/w"[..], "eu".to_owned()));
    assert_eq!(existing(&workflow("Flow", "eu")), found);
    assert_eq!(existing(&workflow("Flow", "us")), found);
    assert_eq!(existing(&workflow("Other", "eu")), None);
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

#[test]
fn a_script_that_could_not_start_is_refused() {
    for script in [
        "export default {};",
        "import fs from 'fs'; import 'node:path'; import { DurableObject } from 'cloudflare:workers'; export default {};",
        "import { readFile } from 'fs/promises'; export default {};",
        // Neither is an import, and one that runs later does not keep the script from starting.
        "const text = `\nimport x from './x.js';\n`; // import y from 'y'\nexport default { later: () => import('./y.js') };",
    ] {
        assert_eq!(worker::startable(script.as_bytes()), Ok(()), "{script}");
    }
    for (script, named) in [
        ("import { Hono } from 'hono'; export default {};", "hono"),
        (
            "import page from './1f-page.txt'; export default {};",
            "./1f-page.txt",
        ),
        ("export * from './y.js'; export default {};", "./y.js"),
        ("const a = 1;\nexport default {", "line 2"),
        ("export default { a: string = };", "line 1"),
    ] {
        let error = worker::startable(script.as_bytes()).expect_err(script);
        assert!(error.contains(named), "{script}: {error}");
    }
}

#[test]
fn a_deploy_is_checked_before_it_creates_anything() {
    let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
    let check = |upload: worker::Upload, settings: Settings| {
        worker::check(&upload, &settings, "acme", "2026-12-26")
            .map_err(|error| error.to_lowercase())
    };
    let settings = |date: &str, crons: &[&str]| Settings {
        compatibility_date: date.into(),
        cron_region: "eu".into(),
        crons: crons.iter().map(|cron| String::from(*cron)).collect(),
        ..Default::default()
    };
    let upload = || worker::Upload {
        script: Some("worker.js".into()),
        kv: vec![pair("A", "a")],
        var: vec![pair("B", "b")],
        ..Default::default()
    };
    assert_eq!(
        check(upload(), settings("2026-12-26", &["*/5 * * * *"])),
        Ok(())
    );
    let mut clash = upload();
    clash.var.push(pair("A", "text"));
    let assets_only = || worker::Upload {
        script: None,
        ..upload()
    };
    assert_eq!(check(assets_only(), settings("", &[])), Ok(()));
    for (upload, settings, named) in [
        (clash, settings("", &[]), "a is the name of two"),
        (upload(), settings("2099-01-01", &[]), "future"),
        (upload(), settings("yesterday", &[]), "yyyy-mm-dd"),
        (upload(), settings("", &["every day"]), "cron"),
        (assets_only(), settings("", &["* * * * *"]), "script"),
    ] {
        let error = check(upload, settings).unwrap_err();
        assert!(error.contains(named), "{named}: {error}");
    }
    for (worker, reachable) in [
        ("my-app_2", true),
        ("MyApp", false),
        ("a.b", false),
        ("0123456789abcdef0123456789abcdef", false),
        ("", false),
    ] {
        assert_eq!(worker::reachable(worker), reachable, "{worker}");
    }
}

#[test]
fn only_an_owner_changes_its_worker() {
    let site = json!({ "tenant": "acme" });
    assert_eq!(worker::belongs("site", Some(&site), "acme"), Ok(()));
    assert!(worker::belongs("site", Some(&site), "local").is_err());
    let unowned = json!({ "tenant": null });
    assert_eq!(worker::belongs("site", Some(&unowned), "local"), Ok(()));
}

#[test]
fn assets_that_should_not_be_public_are_refused() {
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path().join("public");
    std::fs::create_dir_all(root.join("a")).unwrap();
    std::fs::write(root.join("a/b.wasm"), "x").unwrap();
    let assets = || {
        let mut files = Vec::new();
        worker::assets(&root, &mut files).map(|()| files)
    };
    let files = assets().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path.as_deref(), Some("a/b.wasm"));
    assert_eq!(files[0].content_type, "application/wasm");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.join("a"), root.join("inside")).unwrap();
        assert_eq!(assets().unwrap().len(), 2);
        std::os::unix::fs::symlink(folder.path(), root.join("outside")).unwrap();
        assert!(assets().is_err());
        std::fs::remove_file(root.join("outside")).unwrap();
    }
    for name in ["_worker.js", ".assetsignore"] {
        std::fs::write(root.join(name), "x").unwrap();
        assert!(assets().is_err(), "{name}");
        std::fs::remove_file(root.join(name)).unwrap();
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
            "preview_urls": true,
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
    assert!(extra.spa && extra.preview_urls);
    assert_eq!(extra.worker_first, ["/api/*"]);
    assert_eq!(extra.consumers[0].max_retries, Some(7));
    assert_eq!(extra.ignored, ["routes", "kv_namespaces.preview_id"]);

    let toml = "name = 'app'\nmain = 'a.js'\n[[d1_databases]]\nbinding = 'DB'\n";
    let upload = wrangler::convert(toml, true, std::path::Path::new("app"), None).unwrap();
    assert_eq!(upload.d1, [pair("DB", "app-db")]);

    let upload = wrangler(
        r#"{
            "name": "app", "main": "a.js", "limits": { "cpu_ms": 30000, "subrequests": 50 },
            "assets": { "directory": "public", "run_worker_first": ["/café"] },
            "workflows": [{ "binding": "A", "name": "a", "class_name": "A" }, { "binding": "B", "name": "b", "class_name": "B" }],
        }"#,
    );
    let extra = upload.unwrap().wrangler.unwrap();
    assert_eq!(extra.worker_first, ["/café"]);
    assert_eq!(extra.limits.unwrap().cpu_stall_ms, 30_000);
    assert_eq!(extra.ignored, ["workflows.name", "limits.subrequests"]);
    let upload = wrangler(r#"{ "name": "app", "main": "a.js", "limits": { "cpu_ms": 10 } }"#);
    let extra = upload.unwrap().wrangler.unwrap();
    assert_eq!(
        (extra.limits, extra.ignored),
        (None, vec!["limits.cpu_ms".into()])
    );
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
            r#""main": "a.js", "assets": { "directory": "a", "not_found_handling": "single-page-application" }"#,
            "run_worker_first",
        ),
        (
            r#""assets": { "directory": "a", "run_worker_first": ["/*", "!/public/*"] }"#,
            "!/public/*",
        ),
        (r#""assets": { "binding": "ASSETS" }"#, "directory"),
        (
            r#""assets": { "directory": "a" }, "queues": { "consumers": [{ "queue": "q" }] }"#,
            "needs a script",
        ),
        (
            r#""main": "a.js", "queues": { "consumers": [{ "queue": "q", "max_batch_size": 101 }] }"#,
            "max_batch_size",
        ),
        (
            r#""main": "a.js", "queues": { "consumers": [{ "queue": "q", "dead_letter_queue": "q" }] }"#,
            "dead_letter_queue",
        ),
        (r#""keep_vars": true"#, "keep_vars"),
        (
            r#""workflows": [{ "binding": "A", "name": "a", "class_name": "W" }, { "binding": "B", "name": "b", "class_name": "W" }]"#,
            "its own class",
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

    // Free pages: page 2 lists page 3, which SQLite then need not write. It counts from 1.
    let words = |n: u32, words: &[(usize, u32)]| {
        let mut page = vec![0; SQLITE_PAGE];
        for (at, word) in words {
            page[at * 4..][..4].copy_from_slice(&word.to_be_bytes());
        }
        value(&n.to_be_bytes(), page)
    };
    let (first, list) = (words(0, &[(8, 2)]), words(1, &[(1, 1), (2, 3)]));
    let bytes = export(&[&[first.clone(), list.clone(), page(3), size(4)]]).unwrap();
    assert_eq!(bytes[2 * SQLITE_PAGE..3 * SQLITE_PAGE], [0; SQLITE_PAGE]);
    assert_eq!(bytes[3 * SQLITE_PAGE..], [4; SQLITE_PAGE]);
    // Not when the list does not name the page, nor for one that it does not.
    assert!(export(&[&[first.clone(), words(1, &[]), page(3), size(4)]]).is_err());
    assert!(export(&[&[first, list, size(4)]]).is_err());
}

#[test]
fn an_export_replaces_only_a_regular_file() {
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("db.sqlite");
    let (to, permissions) = actor::destination(&file).unwrap();
    assert_eq!((to, permissions.is_none()), (file.clone(), true));
    assert!(actor::destination(folder.path()).is_err());
    std::fs::write(&file, "old").unwrap();
    assert!(actor::destination(&file).unwrap().1.is_some());
    #[cfg(unix)]
    {
        assert!(actor::destination("/dev/null".as_ref()).is_err());
        let link = folder.path().join("link");
        std::os::unix::fs::symlink(&file, &link).unwrap();
        let real = std::fs::canonicalize(&file).unwrap();
        assert_eq!(actor::destination(&link).unwrap().0, real);
    }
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
fn a_queue_is_consumed_by_one_worker_and_is_not_its_own_dead_letter_queue() {
    let queue = |id: &str, name: &str, worker: Option<&str>| {
        let record = Queue {
            version: queue::FORMAT_VERSION,
            owner: "acme".into(),
            name: name.into(),
            retention_s: queue::DEFAULT_RETENTION_S,
            consumer: worker.map(queue::Consumer::new),
            ..Default::default()
        };
        let key = format!("queue/{id}");
        quicksilver("infrastructure", &key, &record.encode_to_vec())
    };
    let rows = [
        queue("eu_a", "jobs", Some("site")),
        queue("eu_b", "dead", None),
        queue("eu_c", "taken", Some("other")),
    ];
    let consumer = |queue: &str, dead: Option<&str>| Consumer {
        queue: queue.into(),
        max_batch_size: None,
        max_batch_timeout: None,
        max_retries: None,
        retry_delay: None,
        dead_letter_queue: dead.map(String::from),
    };
    let check =
        |consumers: &[Consumer]| worker::consumable(&rows, consumers, "site", "acme").is_ok();
    let consumable = |queue: &str, dead: Option<&str>| check(&[consumer(queue, dead)]);
    let both = |a: &str, b: &str| check(&[consumer(a, None), consumer(b, None)]);
    assert!(consumable("jobs", None));
    assert!(consumable("jobs", Some("eu_b")));
    assert!(consumable("new", Some("new-dead")));
    assert!(!consumable("jobs", Some("eu_a")));
    assert!(!consumable("eu_a", Some("jobs")));
    assert!(!consumable("taken", None));
    assert!(both("jobs", "eu_b"));
    assert!(!both("jobs", "eu_a"));
    assert!(!both("new", "new"));
}

#[test]
fn an_address_range_no_gateway_could_match_is_refused() {
    let create = |range| {
        Cli::try_parse_from(["bedrock-cli", "key", "create", "--allowed-ip", range]).is_ok()
    };
    for range in [
        "any",
        "10.0.0.1",
        "10.0.0.0/8",
        "2001:db8::/32",
        "::ffff:10.0.0.1",
        "::ffff:10.0.0.0/96",
        "::ffff:10.0.0.0/128",
    ] {
        assert!(create(range), "{range}");
    }
    for range in [
        "10.0.0.0/33",
        "10.0.0",
        "10.0.0.0/x",
        "",
        "::ffff:10.0.0.0/95",
        "::ffff:10.0.0.0/129",
    ] {
        assert!(!create(range), "{range}");
    }
}
