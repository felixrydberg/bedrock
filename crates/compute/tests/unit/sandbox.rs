use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bedrock_lib::deploy::Binding;
use futures_util::FutureExt;
use rusqlite::Connection;

use super::test::TestSandbox;
use super::*;

fn test_secret_resolver() -> Arc<WorkerSecretResolver> {
    let admin = Admin::new();
    let client = Arc::new(Client::new(
        &admin,
        Arc::new(bedrock_lib::transport::Peers::new(&admin)),
        Vec::new(),
        String::new(),
    ));
    let provider = Arc::new(bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(bedrock_lib::crypto::RegionKeyProviders::new().with_region("eu", provider));
    let cache = Arc::new(bedrock_lib::crypto::cache::DekCache::new(
        bedrock_lib::crypto::cache::DekCacheConfig::default(),
    ));
    Arc::new(WorkerSecretResolver::new(client, cache, providers, "eu"))
}

fn with_tx<R>(f: impl FnOnce(&Transaction<'_>) -> R) -> R {
    let mut connection = Connection::open_in_memory().unwrap();
    storage::restrict(&mut connection).unwrap();
    let tx = connection.transaction().unwrap();
    f(&tx)
}

fn statements(sql: &[&str]) -> Vec<Statement> {
    sql.iter()
        .map(|s| Statement {
            sql: (*s).into(),
            params: Vec::new(),
        })
        .collect()
}

/// Customer SQL runs with its rows and counts, round-trips blobs, and can name neither the hidden KV table nor another
/// database nor the host's transaction.
#[test]
fn customer_sql_runs_but_cannot_reach_hidden_tables_databases_or_transactions() {
    with_tx(|tx| {
        kv(
            tx,
            &HostOp::Put {
                entries: [("k".into(), "1".into())].into(),
            },
        )
        .unwrap();
        let results = execute(
            tx,
            &[
                Statement {
                    sql: "CREATE TABLE t (n INTEGER, b BLOB)".into(),
                    params: vec![],
                },
                Statement {
                    sql: "INSERT INTO t VALUES (?1, ?2), (?1 + 1, NULL)".into(),
                    params: vec![json!(41), json!({ "blob": [0, 255] })],
                },
                Statement {
                    sql: "SELECT n, b FROM t ORDER BY n".into(),
                    params: vec![],
                },
            ],
        )
        .unwrap();
        assert_eq!(results[1]["rows_written"], 2);
        assert_eq!(results[2]["columns"], json!(["n", "b"]));
        assert_eq!(
            results[2]["rows"],
            json!([[41, { "blob": [0, 255] }], [42, null]])
        );
        assert_eq!(results[2]["rows_written"], 0);
        // DDL writes no rows, even right after an insert.
        let ddl = execute(
            tx,
            &statements(&["INSERT INTO t VALUES (1, NULL)", "CREATE TABLE u (n)"]),
        )
        .unwrap();
        assert_eq!(
            (
                ddl[0]["rows_written"].clone(),
                ddl[1]["rows_written"].clone()
            ),
            (json!(1), json!(0))
        );
        // Cloudflare's pragmas run; others do not.
        execute(
            tx,
            &statements(&["PRAGMA foreign_keys = ON", "PRAGMA table_info(t)"]),
        )
        .unwrap();
        for refused in [
            "PRAGMA writable_schema = ON",
            "PRAGMA journal_mode = WAL",
            "DELETE FROM sqlite_master",
            "UPDATE sqlite_schema SET sql = ''",
            "SELECT * FROM _cf_KV",
            "select * from _CF_kv",
            "DELETE FROM _cf_KV",
            "DROP TABLE _cf_KV",
            "CREATE TABLE _cf_other (n)",
            "PRAGMA table_info(_cf_KV)",
            "ALTER TABLE t RENAME TO _cf_a",
            "ALTER TABLE u RENAME TO _CF_b",
            "ATTACH ':memory:' AS other",
            "BEGIN",
            "SAVEPOINT s",
            "COMMIT",
        ] {
            assert!(
                execute(tx, &statements(&[refused])).is_err(),
                "{refused} ran"
            );
        }
        // Renames between other names still run, and only tables, not columns, are reserved.
        execute(
            tx,
            &statements(&[
                "CREATE TABLE w (n)",
                "ALTER TABLE w RENAME TO x",
                "CREATE TABLE m (_cf_amount)",
                "SELECT _cf_amount FROM m",
            ]),
        )
        .unwrap();
        // The host's own KV access is unaffected once the customer's statements are done.
        let found = kv(
            tx,
            &HostOp::Get {
                keys: vec!["k".into()],
            },
        )
        .unwrap();
        assert_eq!(found, json!({ "k": "1" }));
    });
}

/// The KV API: get, put, delete counts, and list's prefix, range, limit and order.
#[test]
fn kv_api_reads_writes_deletes_and_lists_in_order() {
    with_tx(|tx| {
        let put = HostOp::Put {
            entries: ["a", "b/1", "b/2", "b/3", "c"]
                .into_iter()
                .map(|k| (k.to_owned(), format!("\"{k}\"")))
                .collect(),
        };
        kv(tx, &put).unwrap();
        let get = HostOp::Get {
            keys: vec!["a".into(), "missing".into()],
        };
        assert_eq!(kv(tx, &get).unwrap(), json!({ "a": "\"a\"" }));
        let list = |prefix: &str, start: Option<&str>, limit, reverse| HostOp::List {
            prefix: prefix.into(),
            start: start.map(Into::into),
            end: None,
            limit,
            reverse,
        };
        let keys = |op| -> Vec<String> {
            kv(tx, &op)
                .unwrap()
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row[0].as_str().unwrap().to_owned())
                .collect()
        };
        assert_eq!(keys(list("b/", None, None, false)), ["b/1", "b/2", "b/3"]);
        assert_eq!(keys(list("b/", Some("b/2"), Some(1), false)), ["b/2"]);
        assert_eq!(keys(list("", None, Some(2), true)), ["c", "b/3"]);
        // Prefixes compare bytes, including NULs.
        let nul = HostOp::Put {
            entries: [("a\0x".to_owned(), "1".to_owned())].into(),
        };
        kv(tx, &nul).unwrap();
        assert_eq!(keys(list("a\0", None, None, false)), ["a\0x"]);
        let delete = HostOp::Delete {
            keys: vec!["a".into(), "a".into(), "missing".into()],
        };
        assert_eq!(kv(tx, &delete).unwrap(), json!(1));
        kv(tx, &HostOp::DeleteAll).unwrap();
        assert_eq!(keys(list("", None, None, false)), Vec::<String>::new());
    });
    assert!(
        check(&HostOp::Get {
            keys: vec!["k".repeat(MAX_KEY + 1)]
        })
        .is_err()
    );
    assert!(
        check(&HostOp::Put {
            entries: [("k".into(), "v".repeat(MAX_VALUE + 1))].into()
        })
        .is_err()
    );
}

/// A stub fetch that never leaves the host: tells it started, answers after a delay and records that it finished. Each
/// deployment has a bundle of its own.
#[derive(Default)]
struct Slow {
    finished: Arc<AtomicBool>,
    started: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl Services for Slow {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        Ok(ActorNamespace {
            kind: Kind::Do as i32,
            owner: "tenant".into(),
            ..Default::default()
        })
    }
    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        Ok(("d".into(), 0))
    }
    async fn deployment(&self, _: &str, id: &str, _: u64) -> Result<(Deployment, u64), Error> {
        let settings = Settings {
            bindings: vec![Binding {
                name: "OBJ".into(),
                durable_object: "ns".into(),
                region: "eu".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let record = Deployment {
            bundle: Hash::of(id.as_bytes()).0.to_vec(),
            settings: settings.encode_to_vec(),
            owner: "tenant".into(),
            ..Default::default()
        };
        Ok((record, 0))
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(b"fire"))
    }
    async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        let actor = request.actor.unwrap();
        assert_eq!(actor.namespace, "ns");
        assert_eq!(actor.kind, Kind::Do as i32);
        self.started.notify_one();
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.finished.store(true, Ordering::SeqCst);
        Ok(pb::HttpResponse::default().encode_to_vec())
    }
}

/// The output gate: a Worker that starts a binding call without awaiting it and answers at once still answers only
/// after the call finished; an op sent after the answer is refused. Warm Workers launch their bundle once, and a
/// Worker has no storage.
#[tokio::test]
async fn replies_wait_for_every_op_of_their_call_and_later_ops_are_refused() {
    let slow = Slow::default();
    let (finished, started) = (slow.finished.clone(), slow.started.clone());
    let kept: Arc<Mutex<Option<Arc<dyn HostChannel>>>> = Arc::default();
    let k = kept.clone();
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        b"fire".to_vec(),
        Arc::new(move |target, _call, host: Arc<dyn HostChannel>| {
            assert_eq!(target, Target::Worker);
            *k.lock().unwrap() = Some(host.clone());
            let started = started.clone();
            async move {
                let fetch = HostOp::Fetch {
                    binding: "OBJ".into(),
                    id: format!("eu_{}", "a".repeat(26)),
                    method: "GET".into(),
                    url: "http://object/".into(),
                    headers: vec![],
                    socket: None,
                };
                tokio::spawn(async move { host.handle(fetch, Bytes::new()).await.unwrap() });
                // The op is inside the gate before the answer.
                started.notified().await;
                Ok(pb::HttpResponse {
                    status: 200,
                    ..Default::default()
                })
            }
            .boxed()
        }),
    );
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(sandbox.clone(), Arc::new(slow), test_secret_resolver());
    for _ in 0..2 {
        finished.store(false, Ordering::SeqCst);
        let spec = ExecutionSpec::Worker {
            worker: "w".into(),
            deployment: String::new(),
            min_revision: 0,
            preview: false,
            owner: None,
        };
        let mut instance = executor.start(spec).await.unwrap();
        let reply = instance
            .invoke(pb::HttpRequest::default().encode_to_vec())
            .await
            .unwrap();
        assert_eq!(
            pb::HttpResponse::decode(reply.as_slice()).unwrap().status,
            200
        );
        assert!(
            finished.load(Ordering::SeqCst),
            "the reply left before its op finished"
        );
        let late = kept.lock().unwrap().take().unwrap();
        match late.handle(HostOp::GetAlarm, Bytes::new()).await {
            Err(Error::Handler(detail)) => assert!(detail.contains("finished"), "{detail}"),
            other => panic!("a late op ran: {other:?}"),
        }
    }
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 1);
}

/// A start for one owner, such as a queue's consumer (#264), loads nothing of another's Worker.
#[tokio::test]
async fn another_owners_worker_is_never_launched() {
    let sandbox = Arc::new(TestSandbox::default());
    let executor = SandboxExecutor::new(
        sandbox.clone(),
        Arc::new(Slow::default()),
        test_secret_resolver(),
    );
    let spec = ExecutionSpec::Worker {
        worker: "w".into(),
        deployment: String::new(),
        min_revision: 0,
        preview: false,
        owner: Some("other".into()),
    };
    assert!(matches!(
        executor.start(spec).await,
        Err(Error::Unsupported(_))
    ));
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 0);
}

/// The check before an activation (#303): deployment `throws` cannot start, `spins` passes a limit while it does, and
/// `unread` has a bundle this host cannot read. None of their handlers is ever called.
struct Checked(Slow, Arc<AtomicBool>);

#[async_trait]
impl Services for Checked {
    async fn namespace(&self, id: &str) -> Result<ActorNamespace, Error> {
        self.0.namespace(id).await
    }
    async fn active(&self, worker: &str, at: u64) -> Result<(String, u64), Error> {
        self.0.active(worker, at).await
    }
    async fn deployment(&self, worker: &str, id: &str, at: u64) -> Result<(Deployment, u64), Error> {
        self.1.store(id == "spins", Ordering::SeqCst);
        let (record, rev) = self.0.deployment(worker, id, at).await?;
        Ok((
            Deployment {
                bundle: Hash::of(id.as_bytes()).0.to_vec(),
                ..record
            },
            rev,
        ))
    }
    async fn bundle(&self, hash: &Hash) -> Result<Bytes, Error> {
        match *hash {
            hash if hash == Hash::of(b"throws") => Ok(Bytes::from_static(b"throws")),
            hash if hash == Hash::of(b"unread") => Err(Error::Handler("no CDN node".into())),
            _ => Ok(Bytes::from_static(b"fire")),
        }
    }
    async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        self.0.call(request).await
    }
}

#[tokio::test]
async fn a_checked_deployment_is_started_without_a_call_or_the_active_one_starting_cold() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut sandbox = TestSandbox::default();
    let counted = calls.clone();
    sandbox.code.insert(
        b"fire".to_vec(),
        Arc::new(move |_, _, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(pb::HttpResponse {
                    status: 200,
                    ..Default::default()
                })
            }
            .boxed()
        }),
    );
    let services = Checked(Slow::default(), sandbox.over_limit.clone());
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(
        sandbox.clone(),
        Arc::new(services),
        test_secret_resolver(),
    );
    let launches = || sandbox.launches.load(Ordering::SeqCst);
    request(&executor).await;
    assert_eq!((launches(), calls.load(Ordering::SeqCst)), (1, 1));

    let workers = Workers::new(Arc::new(executor.clone()), "eu-1a".into());
    let check = async |deployment: &str| {
        let request = pb::StartRequest {
            worker: "w".into(),
            deployment_id: deployment.into(),
            min_revision: 0,
        };
        let reply = pb::workers_server::Workers::start(&workers, Request::new(request)).await;
        reply.map(|r| r.into_inner().error).map_err(|s| s.code())
    };
    assert_eq!(check("next").await, Ok(String::new()));
    assert_eq!(launches(), 2);
    assert_eq!(check("throws").await, Ok("unknown test bundle".into()));
    assert_eq!(check("unread").await, Err(tonic::Code::FailedPrecondition));
    assert_eq!(
        check("spins").await,
        Ok(Limit::Memory.message().to_owned()),
        "loading ran the code, so any host would stop it"
    );
    // The active deployment is still warm.
    let before = launches();
    request(&executor).await;
    assert_eq!((launches(), calls.load(Ordering::SeqCst)), (before, 2));
}

/// Whoever deploys may ask for a start (#303); only a Gateway may send a request.
#[tokio::test]
async fn a_start_admits_gateway_and_compute_callers_of_its_cell() {
    use pb::workers_server::Workers as _;
    let sandbox = Arc::new(TestSandbox::default());
    let executor = SandboxExecutor::new(
        sandbox,
        Arc::new(Slow::default()),
        test_secret_resolver(),
    );
    let workers = Workers::new(Arc::new(executor), "eu-1a".into());
    fn from<T>(service: &str, cell: &str, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request
            .extensions_mut()
            .insert(bedrock_lib::transport::Caller {
                service: service.into(),
                cell: cell.into(),
                node_id: "n".into(),
                hosts: Vec::new(),
            });
        request
    }
    for (service, cell, admitted) in [
        ("gateway", "eu-1a", true),
        ("compute", "eu-1a", true),
        ("compute", "us-1a", false),
        ("kv", "eu-1a", false),
    ] {
        let start = from(service, cell, pb::StartRequest::default());
        let refused = workers.start(start).await.err().map(|s| s.code());
        let expected = (!admitted).then_some(tonic::Code::PermissionDenied);
        assert_eq!(refused, expected, "{service} in {cell}");
    }
    let invoke = from("compute", "eu-1a", pb::WorkerRequest::default());
    let refused = workers.invoke(invoke).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
}

/// Previews (#301) never make their Worker's active deployment start cold, and a Worker has [`PREVIEW_LOADS`] of them
/// loaded at most: one more takes the place of an idle one, or is refused while calls use them all.
#[tokio::test]
async fn previews_have_a_bounded_number_of_loads_beside_the_active_deployments() {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        b"fire".to_vec(),
        Arc::new(|_, _, _| async { Ok(pb::HttpResponse::default()) }.boxed()),
    );
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(
        sandbox.clone(),
        Arc::new(Slow::default()),
        test_secret_resolver(),
    );
    let start = async |deployment: &str, preview: bool, launches: usize| {
        let spec = ExecutionSpec::Worker {
            worker: "w".into(),
            deployment: deployment.into(),
            min_revision: 0,
            preview,
            owner: None,
        };
        let started = executor.start(spec).await;
        let launched = sandbox.launches.load(Ordering::SeqCst);
        assert_eq!(launched, launches, "{deployment:?}");
        started
    };
    // The active deployment is `d`.
    start("d", false, 1).await.unwrap();
    let older = start("older", true, 2).await.unwrap();
    start("d", false, 2).await.unwrap();
    let oldest = start("oldest", true, 3).await.unwrap();
    // Both are in use.
    let refused = start("other", true, 3).await;
    assert!(matches!(refused, Err(Error::Refused(_))));
    start("older", true, 3).await.unwrap();
    start("", false, 3).await.unwrap();
    drop(oldest);
    start("other", true, 4).await.unwrap();
    start("older", true, 4).await.unwrap();
    start("", false, 4).await.unwrap();
    drop(older);
}

/// Storage ops of a Worker fail as the code's exception; a stub of an unknown binding or a malformed ID never leaves.
#[tokio::test]
async fn workers_have_no_storage_and_bindings_are_checked_by_name_and_id() {
    let host = Host {
        storage: None,
        settings: Arc::new(Settings::default()),
        deployment_id: String::new(),
        record: Deployment::default(),
        services: Arc::new(Slow::default()),
        worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
        alarm_written: AtomicBool::new(false),
        listing: Default::default(),
        object: None,
    };
    for op in [
        HostOp::GetAlarm,
        HostOp::Sql {
            statements: statements(&["SELECT 1"]),
        },
        HostOp::Get { keys: vec![] },
    ] {
        assert!(matches!(
            host.handle(op, Bytes::new(), &Bodies::new(0), later(), &[], None)
                .await,
            Err(Error::Handler(_))
        ));
    }
    let fetch = |binding: &str, id: &str| HostOp::Fetch {
        binding: binding.into(),
        id: id.into(),
        method: "GET".into(),
        url: "http://x/".into(),
        headers: vec![],
        socket: None,
    };
    let host = Host {
        settings: Arc::new(
            Slow::default()
                .deployment("w", "", 0)
                .await
                .unwrap()
                .0
                .settings()
                .unwrap(),
        ),
        ..host
    };
    for op in [
        fetch("OTHER", &format!("eu_{}", "a".repeat(26))),
        fetch("OBJ", "not-an-id"),
    ] {
        assert!(matches!(
            host.handle(op, Bytes::new(), &Bodies::new(0), later(), &[], None)
                .await,
            Err(Error::Handler(_))
        ));
    }
}

/// A call that fails because the process died fails as a volume error, so the actor host drops the wake, and the next
/// start launches the bundle again.
#[tokio::test]
async fn a_dead_process_fails_its_call_as_lost_and_is_launched_again() {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        b"fire".to_vec(),
        Arc::new(|_, _, _| async { Err(Error::Handler("connection reset".into())) }.boxed()),
    );
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(
        sandbox.clone(),
        Arc::new(Slow::default()),
        test_secret_resolver(),
    );
    let spec = || ExecutionSpec::Worker {
        worker: "w".into(),
        deployment: String::new(),
        min_revision: 0,
        preview: false,
        owner: None,
    };
    let request = pb::HttpRequest::default().encode_to_vec();
    let mut instance = executor.start(spec()).await.unwrap();
    assert!(matches!(
        instance.invoke(request.clone()).await,
        Err(Error::Handler(_))
    ));
    sandbox.dead.store(true, Ordering::SeqCst);
    assert!(matches!(
        instance.invoke(request).await,
        Err(Error::Volume(_))
    ));
    sandbox.dead.store(false, Ordering::SeqCst);
    executor.start(spec()).await.unwrap();
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 1);
    sandbox.dead.store(true, Ordering::SeqCst);
    executor.start(spec()).await.unwrap();
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 2);
}

/// One deployment, `d`, whose assets are 6 bytes in two pieces, except `huge`, of 1 GiB.
#[derive(Default)]
struct Assets {
    /// Pieces read.
    pieces: Arc<AtomicUsize>,
}

#[async_trait]
impl Services for Assets {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        Ok(("d".into(), 0))
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
        let record = Deployment {
            bundle: Hash::of(b"keep").0.to_vec(),
            settings: assets_settings().encode_to_vec(),
            ..Default::default()
        };
        Ok((record, 0))
    }
    async fn path_row(&self, id: &str, path: &str, _: u64) -> Result<Option<PathRow>, Error> {
        assert_eq!(id, "d");
        Ok(Some(PathRow {
            sha256: Hash::of(path.as_bytes()),
            content_type: "text/plain".into(),
            size: if path == "huge" { 1 << 30 } else { 6 },
        }))
    }
    async fn asset(&self, _: &Hash, _: u64) -> Result<AssetBody, Error> {
        let pieces = self.pieces.clone();
        let body = futures_util::stream::iter(["ass", "et!"]).map(move |piece| {
            pieces.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from(piece))
        });
        Ok(AssetBody(Box::pin(body)))
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(b"keep"))
    }
    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!()
    }
}

/// An asset is read as its body is polled. A call's unfinished bodies share its budget, freed as each ends or is
/// dropped, and they fail once the call has ended. A HEAD reads nothing.
#[tokio::test]
async fn asset_bodies_are_read_on_demand_within_the_calls_budget() {
    let services = Arc::new(Assets::default());
    let pieces = services.pieces.clone();
    let host = Host {
        storage: None,
        settings: Arc::new(Settings {
            bindings: vec![Binding {
                name: "ASSETS".into(),
                assets: true,
                ..Default::default()
            }],
            ..Default::default()
        }),
        deployment_id: "d".into(),
        record: Deployment::default(),
        services,
        worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
        alarm_written: AtomicBool::new(false),
        listing: Default::default(),
        object: None,
    };
    // Room for two of the small bodies, each charged the floor.
    let bodies = Bodies::new(2 * ASSET_FLOOR as u32);
    let fetch = |path: &str, head| {
        let op = HostOp::Asset {
            binding: "ASSETS".into(),
            path: path.into(),
            head,
        };
        host.handle(op, Bytes::new(), &bodies, later(), &[], None)
    };
    let body = |reply| match reply {
        Ok(HostReply::Asset { body, .. }) => body.0,
        other => panic!("{other:?}"),
    };
    let mut first = body(fetch("/a", false).await);
    let second = body(fetch("/b", false).await);
    assert_eq!(pieces.load(Ordering::SeqCst), 0);
    assert!(matches!(fetch("/c", false).await, Err(Error::Handler(_))));
    match fetch("/huge", true).await {
        Ok(HostReply::Response(response)) => {
            assert_eq!((response.status, response.body.len()), (200, 0));
            let size = response.headers.iter().find(|h| h.name == ASSET_SIZE);
            assert_eq!(size.unwrap().value, (1u64 << 30).to_string());
        }
        other => panic!("{other:?}"),
    }
    drop(second);
    let third = body(fetch("/c", false).await);
    assert_eq!(first.next().await.unwrap().unwrap(), "ass");
    assert_eq!(pieces.load(Ordering::SeqCst), 1);
    assert_eq!(first.next().await.unwrap().unwrap(), "et!");
    assert!(first.next().await.is_none());
    let mut fourth = body(fetch("/d", false).await);
    bodies.ended.store(true, Ordering::SeqCst);
    assert!(matches!(fourth.next().await, Some(Err(Error::Handler(_)))));
    assert!(fourth.next().await.is_none());
    drop(third);
}

/// A body an adapter kept fails once its call has ended.
#[tokio::test]
async fn a_call_ends_its_asset_bodies() {
    let kept = Arc::new(Mutex::new(None));
    let keep = kept.clone();
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        b"keep".to_vec(),
        Arc::new(move |_, _, host| {
            let keep = keep.clone();
            Box::pin(async move {
                let op = HostOp::Asset {
                    binding: "ASSETS".into(),
                    path: "/a".into(),
                    head: false,
                };
                let HostReply::Asset { body, .. } = host.handle(op, Bytes::new()).await? else {
                    panic!("no asset");
                };
                *keep.lock().unwrap() = Some(body);
                Ok(pb::HttpResponse::default())
            })
        }),
    );
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(b"keep"),
            code: Bytes::from_static(b"keep"),
            settings: Settings::default(),
            compiled: None,
            secrets: ResolvedSecrets::default(),
        }))
        .await
        .unwrap();
    let running = Running {
        arrived: None,
        restart: None,
        revision: 0,
        owner: String::new(),
        callers: Vec::new(),
        rpc: String::new(),
        sockets: None,
        attachments: Default::default(),
        loaded,
        target: Target::Worker,
        host: Arc::new(Host {
            storage: None,
            settings: Arc::new(Settings {
                bindings: vec![Binding {
                    name: "ASSETS".into(),
                    assets: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            deployment_id: "d".into(),
            record: Deployment::default(),
            services: Arc::new(Assets::default()),
            worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
            alarm_written: AtomicBool::new(false),
            listing: Default::default(),
            object: None,
        }),
    };
    running
        .run(Call::Fetch(pb::HttpRequest::default()), Vec::new())
        .await
        .unwrap();
    let mut body = kept.lock().unwrap().take().unwrap().0;
    assert!(matches!(body.next().await, Some(Err(Error::Handler(_)))));
}

fn assets_settings() -> Settings {
    Settings {
        bindings: vec![Binding {
            name: "ASSETS".into(),
            assets: true,
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// A Worker's calls share its budget, however many run at once, and another Worker's is its own. Dropped bodies give it
/// back, and an idle Worker leaves no entry behind.
#[tokio::test]
async fn a_workers_concurrent_calls_share_its_asset_budget() {
    let kept: Arc<Mutex<Vec<AssetBody>>> = Arc::default();
    let keep = kept.clone();
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        b"keep".to_vec(),
        // Asks for as many bodies as one call may hold, and keeps those it gets.
        Arc::new(move |_, _, host| {
            let keep = keep.clone();
            Box::pin(async move {
                for _ in 0..ASSET_BUDGET / ASSET_FLOOR as u32 {
                    let op = HostOp::Asset {
                        binding: "ASSETS".into(),
                        path: "/a".into(),
                        head: false,
                    };
                    tokio::task::yield_now().await;
                    match host.handle(op, Bytes::new()).await {
                        Ok(HostReply::Asset { body, .. }) => keep.lock().unwrap().push(body),
                        Err(Error::Handler(e)) if e.contains("this Worker's calls") => break,
                        other => panic!("{other:?}"),
                    }
                }
                Ok(pb::HttpResponse::default())
            })
        }),
    );
    let executor = SandboxExecutor::new(
        Arc::new(sandbox),
        Arc::new(Assets::default()),
        test_secret_resolver(),
    );
    let call = async |worker: &str, preview: bool| {
        let spec = ExecutionSpec::Worker {
            worker: worker.into(),
            deployment: String::new(),
            min_revision: 0,
            preview,
            owner: None,
        };
        let mut instance = executor.start(spec).await.unwrap();
        let request = pb::HttpRequest::default().encode_to_vec();
        instance.invoke(request).await.unwrap();
    };
    let held = || kept.lock().unwrap().len() as u64;
    let whole = u64::from(WORKER_ASSET_BUDGET) / ASSET_FLOOR;
    futures_util::future::join_all((0..100).map(|_| call("a", true))).await;
    assert_eq!(held(), whole);
    // Neither the Worker's active deployment (#301) nor another Worker misses them.
    for (calls, worker) in [(1, "a"), (2, "b")] {
        call(worker, false).await;
        assert_eq!(
            held(),
            whole + calls * u64::from(ASSET_BUDGET) / ASSET_FLOOR
        );
    }
    assert_eq!(
        executor.asset_budgets.of("a", true).available_permits(),
        0,
        "the bodies hold it"
    );
    kept.lock().unwrap().clear();
    assert_eq!(
        executor.asset_budgets.of("a", true).available_permits(),
        WORKER_ASSET_BUDGET as usize
    );
    call("c", false).await;
    let entries: Vec<(String, bool)> = executor
        .asset_budgets
        .0
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(entries, [("c".to_owned(), false)]);
}

/// Records the owner and namespace of every KV call (#191 / S-24).
#[derive(Default)]
struct Namespaces(Mutex<Vec<(String, String)>>);

#[async_trait]
impl Services for Namespaces {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        unreachable!()
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
        unreachable!()
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        unreachable!()
    }
    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!()
    }
    async fn kv(&self, owner: &str, namespace: &str, _: KvOp, _: &[u8]) -> Result<Vec<u8>, Error> {
        let mut sent = self.0.lock().unwrap();
        sent.push((owner.into(), namespace.into()));
        Ok(Vec::new())
    }
}

/// A KV binding sends its deployment's owner, only a KV binding's name resolves, and a call makes at most 1000 ops.
#[tokio::test]
async fn kv_bindings_carry_the_owner_and_a_call_has_at_most_1000() {
    let services = Arc::new(Namespaces::default());
    let gate = Gate {
        host: Arc::new(Host {
            storage: None,
            settings: Arc::new(Settings {
                bindings: vec![
                    Binding {
                        name: "KV".into(),
                        kv: "namespace".into(),
                        ..Default::default()
                    },
                    Binding {
                        name: "DB".into(),
                        d1: "database".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            deployment_id: "d".into(),
            record: Deployment {
                owner: "tenant".into(),
                ..Default::default()
            },
            worker_assets: Semaphore::new(0).into(),
            services: services.clone(),
            alarm_written: AtomicBool::new(false),
            listing: Default::default(),
            object: None,
        }),
        ops: RwLock::new(()),
        failed: Mutex::new(None),
        d1_queries: Default::default(),
        kv_ops: Default::default(),
        bodies: Bodies::new(0),
        deadline: later(),
        callers: Vec::new(),
        sockets: None,
        upgrade: Mutex::default(),
        accepted: AtomicBool::new(false),
    };
    let op = |binding: &str| {
        serde_json::from_value::<HostOp>(
            json!({"op": "kv", "binding": binding, "kv": "get", "key": "k"}),
        )
        .unwrap()
    };
    for name in ["DB", "OTHER"] {
        assert!(matches!(
            gate.handle(op(name), Bytes::new()).await,
            Err(Error::Handler(_))
        ));
    }
    assert!(services.0.lock().unwrap().is_empty());
    for _ in 2..KV_OPS {
        gate.handle(op("KV"), Bytes::new()).await.unwrap();
    }
    assert!(gate.handle(op("KV"), Bytes::new()).await.is_err());
    let sent = services.0.lock().unwrap();
    assert_eq!(sent.len(), KV_OPS as usize - 2);
    assert_eq!(sent[0], ("tenant".to_owned(), "namespace".to_owned()));
}

/// Answers every D1 query with an empty result and counts them (#119 / S-11).
#[derive(Default)]
struct Databases(Mutex<Vec<(pb::Actor, pb::HttpRequest)>>);

#[async_trait]
impl Services for Databases {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        unreachable!()
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
        unreachable!()
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        unreachable!()
    }
    async fn call(&self, sent: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        assert_eq!(sent.owner, "tenant");
        let request = pb::HttpRequest::decode(sent.payload.as_slice()).unwrap();
        self.0.lock().unwrap().push((sent.actor.unwrap(), request));
        Ok(pb::HttpResponse {
            status: 200,
            body: br#"{"result":[],"success":true,"errors":[],"messages":[]}"#.to_vec(),
            ..Default::default()
        }
        .encode_to_vec())
    }
}

/// A D1 binding's query goes to its database's actor as a query API request; an unknown binding or a malformed
/// database ID never leaves, and a call's 1001st query is refused with Cloudflare's message.
#[tokio::test]
async fn d1_bindings_send_query_requests_and_a_call_has_at_most_1000() {
    let id = format!("eu_{}", "a".repeat(26));
    let services = Arc::new(Databases::default());
    let binding = |name: &str, d1: &str| Binding {
        name: name.into(),
        d1: d1.into(),
        ..Default::default()
    };
    let gate = Gate {
        host: Arc::new(Host {
            storage: None,
            settings: Arc::new(Settings {
                bindings: vec![binding("DB", &id), binding("BAD", "not-an-id")],
                ..Default::default()
            }),
            deployment_id: String::new(),
            record: Deployment {
                owner: "tenant".into(),
                ..Default::default()
            },
            services: services.clone(),
            worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
            alarm_written: AtomicBool::new(false),
            listing: Default::default(),
            object: None,
        }),
        ops: RwLock::new(()),
        bodies: Bodies::new(0),
        deadline: later(),
        callers: Vec::new(),
        sockets: None,
        upgrade: Mutex::default(),
        accepted: AtomicBool::new(false),
        failed: Mutex::new(None),
        d1_queries: Default::default(),
        kv_ops: Default::default(),
    };
    let op = |binding: &str, path| HostOp::D1 {
        binding: binding.into(),
        path,
    };
    let body = Bytes::from_static(br#"{"sql":"SELECT 1"}"#);
    match gate.handle(op("DB", D1Path::Raw), body.clone()).await {
        Ok(HostReply::Response(response)) => assert_eq!(response.status, 200),
        other => panic!("{other:?}"),
    }
    {
        let sent = services.0.lock().unwrap();
        let (actor, request) = &sent[0];
        assert_eq!(actor, &bedrock_lib::d1::actor(&id));
        assert_eq!(
            (request.method.as_str(), request.url.as_str()),
            ("POST", "/raw")
        );
        assert_eq!(request.body, body.to_vec());
        // Nothing a Worker sends deletes a database.
        assert_eq!(bedrock_lib::d1::purge_of(&request.encode_to_vec()), None);
    }
    for name in ["OTHER", "BAD"] {
        assert!(matches!(
            gate.handle(op(name, D1Path::Query), body.clone()).await,
            Err(Error::Handler(_))
        ));
    }
    // Refused attempts count too: three so far, and the call may make 1000 in all.
    for _ in 3..D1_QUERIES {
        gate.handle(op("DB", D1Path::Query), body.clone())
            .await
            .unwrap();
    }
    match gate.handle(op("DB", D1Path::Query), body).await {
        Ok(HostReply::Response(response)) => {
            assert_eq!(response.status, 400);
            let envelope: Json = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(
                envelope["errors"][0]["message"],
                "Too many API requests by single Worker invocation"
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(services.0.lock().unwrap().len(), D1_QUERIES as usize - 2);
}

/// Ops name D1 paths as the shim sends them.
#[test]
fn op_json_names_d1_paths() {
    let op: HostOp = serde_json::from_str(r#"{"op":"d1","binding":"DB","path":"raw"}"#).unwrap();
    assert!(matches!(
        op,
        HostOp::D1 {
            path: D1Path::Raw,
            ..
        }
    ));
}

/// One Worker `w` whose bundle is `code`, and an in-memory compiled cache shared by every host built on it (#99 / B-48).
#[derive(Default)]
struct Cache {
    entries: Mutex<BTreeMap<Hash, Bytes>>,
    date: Mutex<String>,
    unreadable: AtomicBool,
    corrupt: AtomicBool,
    stalled: AtomicBool,
    publish_fails: AtomicBool,
    reads: AtomicUsize,
    published: tokio::sync::Notify,
}

const CODE: &[u8] = b"cached";

#[async_trait]
impl Services for Cache {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        Ok(("d".into(), 0))
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
        let settings = Settings {
            compatibility_date: self.date.lock().unwrap().clone(),
            ..Default::default()
        };
        let record = Deployment {
            bundle: Hash::of(CODE).0.to_vec(),
            settings: settings.encode_to_vec(),
            ..Default::default()
        };
        Ok((record, 0))
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(CODE))
    }
    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!()
    }
    async fn compiled(&self, key: &Hash) -> Result<Option<Bytes>, Error> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.stalled.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.unreadable.load(Ordering::SeqCst) {
            return Err(Error::Handler("the CDN is unavailable".into()));
        }
        if self.corrupt.load(Ordering::SeqCst) {
            return Err(Error::Refused("corrupt entry".into()));
        }
        Ok(self.entries.lock().unwrap().get(key).cloned())
    }
    async fn publish_compiled(&self, key: &Hash, compiled: Bytes) -> Result<u64, Error> {
        if self.publish_fails.load(Ordering::SeqCst) {
            return Err(Error::Handler("the write API is unavailable".into()));
        }
        self.entries.lock().unwrap().insert(*key, compiled);
        self.published.notify_one();
        Ok(1)
    }
}

impl Cache {
    /// Waits for a background publish, and fails instead of hanging when none comes.
    async fn wait_published(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.published.notified())
            .await
            .expect("nothing was published");
    }
}

/// A new host: its own sandbox on `runtime`, changed by `with`, and its own warm set, on the shared cache.
fn host(
    cache: &Arc<Cache>,
    runtime: &str,
    with: impl FnOnce(&mut TestSandbox),
) -> (Arc<TestSandbox>, SandboxExecutor) {
    let mut sandbox = TestSandbox {
        runtime: Some(runtime.into()),
        ..Default::default()
    };
    sandbox.code.insert(
        CODE.to_vec(),
        Arc::new(|_, _, _| {
            async {
                Ok(pb::HttpResponse {
                    status: 200,
                    ..Default::default()
                })
            }
            .boxed()
        }),
    );
    with(&mut sandbox);
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(sandbox.clone(), cache.clone(), test_secret_resolver());
    (sandbox, executor)
}

async fn request(executor: &SandboxExecutor) {
    let spec = ExecutionSpec::Worker {
        worker: "w".into(),
        deployment: String::new(),
        min_revision: 0,
        preview: false,
        owner: None,
    };
    let reply = executor
        .start(spec)
        .await
        .unwrap()
        .invoke(pb::HttpRequest::default().encode_to_vec())
        .await
        .unwrap();
    assert_eq!(
        pb::HttpResponse::decode(reply.as_slice()).unwrap().status,
        200
    );
}

fn compiles(sandbox: &TestSandbox) -> usize {
    sandbox.compiles.load(Ordering::SeqCst)
}

fn outcome(executor: &SandboxExecutor, outcome: &'static str) -> u64 {
    executor.cache.get_or_create(&Outcome { outcome }).get()
}

/// Waits for a background compile to count `name`.
async fn counted(executor: &SandboxExecutor, name: &'static str) {
    tokio::time::timeout(COMPILE_LIMIT * 2, async {
        while outcome(executor, name) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {name}"));
}

/// The acceptance of #99 / B-48: a cold host whose sandbox has a compiled form compiles once and publishes; a new host
/// then loads the cached output without compiling; another runtime version, or another compatibility date, misses.
#[tokio::test]
async fn a_cached_compile_is_skipped_and_a_new_runtime_or_date_misses() {
    let cache = Arc::new(Cache::default());
    let (first, a) = host(&cache, "test-1/x86_64", |_| {});
    request(&a).await;
    request(&a).await;
    cache.wait_published().await;
    assert_eq!(compiles(&first), 1, "a warm host compiled again");
    assert_eq!(outcome(&a, "miss"), 1);

    let (second, b) = host(&cache, "test-1/x86_64", |_| {});
    request(&b).await;
    assert_eq!(second.compiled_launches.load(Ordering::SeqCst), 1);
    assert_eq!(second.launches.load(Ordering::SeqCst), 1);
    assert_eq!(outcome(&b, "hit"), 1);

    let (upgraded, c) = host(&cache, "test-2/x86_64", |_| {});
    request(&c).await;
    cache.wait_published().await;
    assert_eq!(compiles(&upgraded), 1, "another runtime used the entry");

    *cache.date.lock().unwrap() = "2026-01-01".into();
    let (dated, d) = host(&cache, "test-1/x86_64", |_| {});
    request(&d).await;
    cache.wait_published().await;
    assert_eq!(compiles(&dated), 1, "another date used the entry");
    assert_eq!(compiles(&second), 0, "a cache hit compiled");
    assert_eq!(cache.entries.lock().unwrap().len(), 3);
}

/// A deployment without a compatibility date runs on its host's default, so hosts with different defaults never share
/// an entry, and one with that date set does.
#[tokio::test]
async fn hosts_with_different_default_dates_do_not_share_an_entry() {
    let cache = Arc::new(Cache::default());
    let on = |date: &'static str| host(&cache, "test-1", move |s| s.default_date = date.into());
    let (_, old) = on("2025-09-01");
    request(&old).await;
    cache.wait_published().await;

    let (_, new) = on("2026-06-01");
    request(&new).await;
    cache.wait_published().await;
    assert_eq!(outcome(&new, "miss"), 1, "the key left out the date");
    let expected: BTreeMap<_, _> = ["2025-09-01", "2026-06-01"]
        .map(|date| {
            let key = compiled_key(&Hash::of(CODE), "test-1", date);
            (key, super::test::compiled(CODE, date))
        })
        .into();
    assert_eq!(*cache.entries.lock().unwrap(), expected);

    *cache.date.lock().unwrap() = "2025-09-01".into();
    let (_, named) = on("2026-06-01");
    request(&named).await;
    assert_eq!(outcome(&named, "hit"), 1);
}

/// Every part of the key changes it, and bytes cannot move from one part to the next.
#[test]
fn every_part_of_the_compiled_key_counts() {
    let (a, b) = (Hash::of(b"a"), Hash::of(b"b"));
    let keys = [
        compiled_key(&a, "r1", "d1"),
        compiled_key(&b, "r1", "d1"),
        compiled_key(&a, "r2", "d1"),
        compiled_key(&a, "r1", "d2"),
        compiled_key(&a, "r1d", "1"),
    ];
    let distinct: std::collections::BTreeSet<_> = keys.iter().collect();
    assert_eq!(distinct.len(), keys.len());
}

/// A hung compiler never holds a request, which runs from source meanwhile, and is stopped at the limit. Only
/// [`COMPILES`] run at once.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_hung_compile_holds_no_request() {
    let cache = Arc::new(Cache::default());
    let (sandbox, executor) = host(&cache, "test-1", |s| s.compile_hangs = true.into());
    tokio::time::timeout(Duration::from_secs(60), request(&executor))
        .await
        .expect("a hung compile held the request");
    assert_eq!(sandbox.compiled_launches.load(Ordering::SeqCst), 0);

    let source = Arc::new(Bundle {
        hash: Hash::of(CODE),
        code: Bytes::from_static(CODE),
        settings: Settings::default(),
        compiled: None,
        secrets: ResolvedSecrets::default(),
    });
    for _ in 0..COMPILES {
        executor.compile(Hash::of(CODE), source.clone());
    }
    assert_eq!(outcome(&executor, "skipped"), 1);
    counted(&executor, "timed_out").await;
    assert!(cache.entries.lock().unwrap().is_empty());
}

/// None of the cache's failures fails a request: a refused entry is replaced, an unreadable or stalled cache launches
/// from source and compiles nothing, and output that fails to compile, launch or publish leaves the source running. A
/// Worker that cannot start is never compiled, and a sandbox without a compiled form never reads the cache.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn refused_entries_unreadable_caches_and_failed_compiles_still_serve() {
    let cache = Arc::new(Cache::default());
    let key = compiled_key(&Hash::of(CODE), "test-1", "");
    let junk = || Bytes::from_static(b"junk");
    cache.entries.lock().unwrap().insert(key, junk());
    let (sandbox, executor) = host(&cache, "test-1", |_| {});
    request(&executor).await;
    cache.wait_published().await;
    assert_eq!(compiles(&sandbox), 1);
    assert_eq!(outcome(&executor, "rejected"), 1);
    assert_eq!(
        cache.entries.lock().unwrap()[&key],
        super::test::compiled(CODE, ""),
        "the refused entry was not replaced"
    );

    for fault in [&cache.unreadable, &cache.stalled] {
        fault.store(true, Ordering::SeqCst);
        let (sandbox, executor) = host(&cache, "test-1", |_| {});
        tokio::time::timeout(COMPILED_BUDGET * 2, request(&executor))
            .await
            .expect("the cache held the request");
        assert_eq!(outcome(&executor, "unreadable"), 1);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(compiles(&sandbox), 0);
        fault.store(false, Ordering::SeqCst);
    }

    // A corrupt entry is compiled and published again.
    cache.corrupt.store(true, Ordering::SeqCst);
    let (sandbox, executor) = host(&cache, "test-7", |_| {});
    request(&executor).await;
    cache.wait_published().await;
    assert_eq!(outcome(&executor, "rejected"), 1);
    assert_eq!(compiles(&sandbox), 1);
    cache.corrupt.store(false, Ordering::SeqCst);

    let (_, executor) = host(&cache, "test-8", |s| s.refuses_compiled = true.into());
    request(&executor).await;
    counted(&executor, "compile_failed").await;

    let (_, executor) = host(&cache, "test-9", |s| s.compile_fails = true);
    request(&executor).await;
    counted(&executor, "compile_failed").await;

    cache.publish_fails.store(true, Ordering::SeqCst);
    let (_, executor) = host(&cache, "test-10", |_| {});
    request(&executor).await;
    counted(&executor, "publish_failed").await;
    cache.publish_fails.store(false, Ordering::SeqCst);

    let (sandbox, executor) = host(&cache, "test-11", |s| s.code.clear());
    let spec = ExecutionSpec::Worker {
        worker: "w".into(),
        deployment: String::new(),
        min_revision: 0,
        preview: false,
        owner: None,
    };
    assert!(executor.start(spec).await.is_err());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(compiles(&sandbox), 0, "a Worker that cannot start compiled");

    let reads = cache.reads.load(Ordering::SeqCst);
    for runtime in [None, Some(String::new())] {
        let (sandbox, executor) = host(&cache, "", |s| s.runtime = runtime);
        request(&executor).await;
        assert_eq!(compiles(&sandbox), 0);
    }
    assert_eq!(
        cache.reads.load(Ordering::SeqCst),
        reads,
        "no compiled form read the cache"
    );
    assert_eq!(cache.entries.lock().unwrap().len(), 2);
}

/// Customer SQL stops at its deadline, and an op's results are bounded before they are held.
#[tokio::test]
async fn customer_sql_has_a_deadline_and_a_result_budget() {
    with_tx(|tx| {
        let past = bedrock_lib::monotonic_now();
        let late = storage::deadline(past, || execute(tx, &statements(&["SELECT 1"])));
        assert!(
            matches!(late, Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted))
        );
        let blob = format!("SELECT zeroblob({})", MAX_RESULTS / 4);
        let large = execute(tx, &statements(&[&blob]));
        assert!(
            matches!(large, Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::TooBig))
        );
        execute(tx, &statements(&["SELECT zeroblob(1000)"])).unwrap();
        // The KV API's answers too.
        let list = || HostOp::List {
            prefix: String::new(),
            start: None,
            end: None,
            limit: None,
            reverse: false,
        };
        kv(tx, &list()).unwrap();
        // Values each within the limit, together over the budget.
        tx.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 600) \
             INSERT INTO _cf_KV SELECT 'k' || i, '\"' || hex(zeroblob(50000)) || '\"' FROM n",
        )
        .unwrap();
        assert!(
            check(&HostOp::Put {
                entries: [("k".into(), format!("\"{}\"", "0".repeat(100_000)))].into()
            })
            .is_ok()
        );
        for op in [
            list(),
            HostOp::Get {
                keys: (1..=600).map(|i| format!("k{i}")).collect(),
            },
        ] {
            let large = kv(tx, &op);
            assert!(
                matches!(large, Err(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::TooBig))
            );
        }
    });
}

/// An event that waited past its wall time runs nothing, and is no limit stop, which would end a sound object's wake.
/// One with less than a second left can still call an object.
#[tokio::test]
async fn an_event_out_of_time_never_starts_and_a_short_one_calls_out() {
    let services = Arc::new(Slow::default());
    let (record, _) = services.deployment("", "", 0).await.unwrap();
    let settings = Settings {
        limits: Some(deploy::Limits {
            wall_ms: 900,
            ..Default::default()
        }),
        ..record.settings().unwrap()
    };
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        b"call".to_vec(),
        Arc::new(|_, _, host| {
            Box::pin(async move {
                let op = HostOp::Fetch {
                    binding: "OBJ".into(),
                    id: format!("eu_{}", "a".repeat(26)),
                    method: "GET".into(),
                    url: "https://object/".into(),
                    headers: Vec::new(),
                    socket: None,
                };
                match host.handle(op, Bytes::new()).await? {
                    HostReply::Response(response) => Ok(response),
                    other => panic!("{other:?}"),
                }
            })
        }),
    );
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(b"call"),
            code: Bytes::from_static(b"call"),
            settings: settings.clone(),
            compiled: None,
            secrets: Default::default(),
        }))
        .await
        .unwrap();
    let mut running = Running {
        arrived: Some(bedrock_lib::monotonic_now()),
        restart: None,
        revision: 0,
        owner: String::new(),
        callers: Vec::new(),
        rpc: String::new(),
        sockets: None,
        attachments: Default::default(),
        loaded,
        target: Target::Worker,
        host: Arc::new(Host {
            storage: None,
            settings: Arc::new(settings),
            deployment_id: String::new(),
            record,
            services: services.clone(),
            worker_assets: Semaphore::new(0).into(),
            alarm_written: AtomicBool::new(false),
            listing: Default::default(),
            object: None,
        }),
    };
    let fetch = || Call::Fetch(pb::HttpRequest::default());
    tokio::time::sleep(Duration::from_secs(1)).await;
    match running.run(fetch(), Vec::new()).await {
        Err(Error::Handler(detail)) => assert!(detail.contains("waited"), "{detail}"),
        other => panic!("{other:?}"),
    }
    assert!(!services.finished.load(Ordering::SeqCst), "it ran");
    running.arrived = None;
    running.run(fetch(), Vec::new()).await.unwrap();
}

/// A deadline no test reaches.
fn later() -> tokio::time::Instant {
    bedrock_lib::monotonic_now() + Duration::from_secs(3600)
}
