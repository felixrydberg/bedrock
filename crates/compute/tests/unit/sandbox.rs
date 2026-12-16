use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bedrock_lib::deploy::Binding;
use futures_util::FutureExt;
use rusqlite::Connection;

use super::test::TestSandbox;
use super::*;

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

/// A stub fetch that never leaves the host: answers after a delay and records that it finished.
struct Slow(Arc<AtomicBool>);

#[async_trait]
impl Services for Slow {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<Deployment, Error> {
        let settings = Settings {
            bindings: vec![Binding {
                name: "OBJ".into(),
                durable_object: "ns".into(),
                region: "eu".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        Ok(Deployment {
            bundle: Hash::of(b"fire").0.to_vec(),
            settings: settings.encode_to_vec(),
            ..Default::default()
        })
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(b"fire"))
    }
    async fn call(&self, actor: pb::Actor, _: Vec<u8>) -> Result<Vec<u8>, Error> {
        assert_eq!(actor.namespace, "ns");
        assert_eq!(actor.kind, Kind::Do as i32);
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.0.store(true, Ordering::SeqCst);
        Ok(pb::HttpResponse::default().encode_to_vec())
    }
}

/// The output gate: a Worker that starts a binding call without awaiting it and answers at once still answers only
/// after the call finished; an op sent after the answer is refused. Warm Workers launch their bundle once, and a
/// Worker has no storage.
#[tokio::test]
async fn replies_wait_for_every_op_of_their_call_and_later_ops_are_refused() {
    let finished = Arc::new(AtomicBool::new(false));
    let kept: Arc<Mutex<Option<Arc<dyn HostChannel>>>> = Arc::default();
    let k = kept.clone();
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        b"fire".to_vec(),
        Arc::new(move |target, _call, host: Arc<dyn HostChannel>| {
            assert_eq!(target, Target::Worker);
            *k.lock().unwrap() = Some(host.clone());
            async move {
                let fetch = HostOp::Fetch {
                    binding: "OBJ".into(),
                    id: format!("eu_{}", "a".repeat(26)),
                    method: "GET".into(),
                    url: "http://object/".into(),
                    headers: vec![],
                };
                tokio::spawn(async move { host.handle(fetch, Bytes::new()).await.unwrap() });
                // Let the op enter the gate before answering.
                tokio::time::sleep(Duration::from_millis(1)).await;
                Ok(pb::HttpResponse {
                    status: 200,
                    ..Default::default()
                })
            }
            .boxed()
        }),
    );
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(sandbox.clone(), Arc::new(Slow(finished.clone())));
    for _ in 0..2 {
        finished.store(false, Ordering::SeqCst);
        let spec = ExecutionSpec::Worker {
            worker: "w".into(),
            deployment: String::new(),
            min_revision: 0,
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

/// Storage ops of a Worker fail as the code's exception; a stub of an unknown binding or a malformed ID never leaves.
#[tokio::test]
async fn workers_have_no_storage_and_bindings_are_checked_by_name_and_id() {
    let host = Host {
        storage: None,
        settings: Arc::new(Settings::default()),
        owner: String::new(),
        services: Arc::new(Slow(Arc::default())),
        alarm_written: AtomicBool::new(false),
    };
    for op in [
        HostOp::GetAlarm,
        HostOp::Sql {
            statements: statements(&["SELECT 1"]),
        },
        HostOp::Get { keys: vec![] },
    ] {
        assert!(matches!(
            host.handle(op, Bytes::new()).await,
            Err(Error::Handler(_))
        ));
    }
    let fetch = |binding: &str, id: &str| HostOp::Fetch {
        binding: binding.into(),
        id: id.into(),
        method: "GET".into(),
        url: "http://x/".into(),
        headers: vec![],
    };
    let host = Host {
        settings: Arc::new(
            Slow(Arc::default())
                .deployment("w", "", 0)
                .await
                .unwrap()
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
            host.handle(op, Bytes::new()).await,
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
    let executor = SandboxExecutor::new(sandbox.clone(), Arc::new(Slow(Arc::default())));
    let spec = || ExecutionSpec::Worker {
        worker: "w".into(),
        deployment: String::new(),
        min_revision: 0,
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

/// Answers every D1 query with an empty result and counts them (#119 / S-11).
#[derive(Default)]
struct Databases(Mutex<Vec<(pb::Actor, pb::HttpRequest)>>);

#[async_trait]
impl Services for Databases {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<Deployment, Error> {
        unreachable!()
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        unreachable!()
    }
    async fn call(&self, actor: pb::Actor, payload: Vec<u8>) -> Result<Vec<u8>, Error> {
        let request = pb::HttpRequest::decode(payload.as_slice()).unwrap();
        self.0.lock().unwrap().push((actor, request));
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
            owner: "tenant".into(),
            services: services.clone(),
            alarm_written: AtomicBool::new(false),
        }),
        open: RwLock::new(true),
        failed: Mutex::new(None),
        d1_queries: Default::default(),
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
        // The database refuses a binding to another tenant's by the owner it carries.
        let owner = |h: &&pb::Header| h.name == crate::builtin::d1::OWNER;
        let owners: Vec<_> = request.headers.iter().filter(owner).collect();
        assert_eq!((owners.len(), owners[0].value.as_str()), (1, "tenant"));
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
    stalled: AtomicBool,
    reads: AtomicUsize,
    published: tokio::sync::Notify,
}

const CODE: &[u8] = b"cached";

#[async_trait]
impl Services for Cache {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<Deployment, Error> {
        let settings = Settings {
            compatibility_date: self.date.lock().unwrap().clone(),
            ..Default::default()
        };
        Ok(Deployment {
            bundle: Hash::of(CODE).0.to_vec(),
            settings: settings.encode_to_vec(),
            ..Default::default()
        })
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(CODE))
    }
    async fn call(&self, _: pb::Actor, _: Vec<u8>) -> Result<Vec<u8>, Error> {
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
        Ok(self.entries.lock().unwrap().get(key).cloned())
    }
    async fn publish_compiled(&self, key: &Hash, compiled: Bytes) -> Result<u64, Error> {
        self.entries.lock().unwrap().insert(*key, compiled);
        self.published.notify_one();
        Ok(1)
    }
}

/// A new host: its own sandbox and warm set, the shared cache.
fn host(
    cache: &Arc<Cache>,
    runtime: Option<&str>,
    compile_fails: bool,
) -> (Arc<TestSandbox>, SandboxExecutor) {
    let mut sandbox = TestSandbox {
        runtime: runtime.map(String::from),
        compile_fails,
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
    let sandbox = Arc::new(sandbox);
    let executor = SandboxExecutor::new(sandbox.clone(), cache.clone());
    (sandbox, executor)
}

async fn request(executor: &SandboxExecutor) {
    let spec = ExecutionSpec::Worker {
        worker: "w".into(),
        deployment: String::new(),
        min_revision: 0,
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

/// The acceptance of #99 / B-48: a cold host whose sandbox has a compiled form compiles once and publishes; a new host
/// then loads the cached output without compiling; another runtime version, or another compatibility date, misses.
#[tokio::test]
async fn a_cached_compile_is_skipped_and_a_new_runtime_or_date_misses() {
    let cache = Arc::new(Cache::default());
    let (first, a) = host(&cache, Some("test-1/x86_64"), false);
    request(&a).await;
    request(&a).await;
    cache.published.notified().await;
    assert_eq!(compiles(&first), 1, "a warm host compiled again");
    assert_eq!(outcome(&a, "miss"), 1);

    let (second, b) = host(&cache, Some("test-1/x86_64"), false);
    request(&b).await;
    assert_eq!(compiles(&second), 0, "a cache hit compiled");
    assert_eq!(second.launches.load(Ordering::SeqCst), 1);
    assert_eq!(outcome(&b, "hit"), 1);

    let (upgraded, c) = host(&cache, Some("test-2/x86_64"), false);
    request(&c).await;
    cache.published.notified().await;
    assert_eq!(
        compiles(&upgraded),
        1,
        "another runtime version used the entry"
    );

    *cache.date.lock().unwrap() = "2026-01-01".into();
    let (dated, d) = host(&cache, Some("test-1/x86_64"), false);
    request(&d).await;
    cache.published.notified().await;
    assert_eq!(
        compiles(&dated),
        1,
        "another compatibility date used the entry"
    );
    assert_eq!(cache.entries.lock().unwrap().len(), 3);
}

/// None of the cache's failures fails a request: an entry the sandbox refuses is compiled again and replaced, an
/// unreadable or stalled cache compiles, a failed compile or a refused fresh output launches from source, and a sandbox
/// without a compiled form never reads the cache.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn refused_entries_unreadable_caches_and_failed_compiles_still_serve() {
    let cache = Arc::new(Cache::default());
    let key = compiled_key(&Hash::of(CODE), "test-1", "");
    cache
        .entries
        .lock()
        .unwrap()
        .insert(key, Bytes::from_static(b"junk"));
    let (sandbox, executor) = host(&cache, Some("test-1"), false);
    request(&executor).await;
    cache.published.notified().await;
    assert_eq!(compiles(&sandbox), 1);
    assert_eq!(outcome(&executor, "rejected"), 1);
    assert_eq!(
        cache.entries.lock().unwrap()[&key],
        super::test::compiled(CODE),
        "the refused entry was not replaced"
    );

    cache.unreadable.store(true, Ordering::SeqCst);
    let (sandbox, executor) = host(&cache, Some("test-1"), false);
    request(&executor).await;
    cache.published.notified().await;
    assert_eq!(compiles(&sandbox), 1);
    cache.unreadable.store(false, Ordering::SeqCst);

    cache.stalled.store(true, Ordering::SeqCst);
    let (sandbox, executor) = host(&cache, Some("test-1"), false);
    tokio::time::timeout(COMPILED_BUDGET * 2, request(&executor))
        .await
        .expect("a stalled cache held the request");
    cache.published.notified().await;
    assert_eq!(compiles(&sandbox), 1);
    assert_eq!(outcome(&executor, "miss"), 1);
    cache.stalled.store(false, Ordering::SeqCst);

    let (sandbox, executor) = host(&cache, Some("test-8"), false);
    sandbox.refuses_compiled.store(true, Ordering::SeqCst);
    request(&executor).await;
    assert_eq!(compiles(&sandbox), 1);
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 1);
    assert_eq!(outcome(&executor, "compile_failed"), 1);

    let (sandbox, executor) = host(&cache, Some("test-9"), true);
    request(&executor).await;
    assert_eq!(compiles(&sandbox), 0);
    assert_eq!(outcome(&executor, "compile_failed"), 1);

    let reads = cache.reads.load(Ordering::SeqCst);
    for runtime in [None, Some("")] {
        let (sandbox, executor) = host(&cache, runtime, false);
        request(&executor).await;
        assert_eq!(compiles(&sandbox), 0);
    }
    assert_eq!(
        cache.reads.load(Ordering::SeqCst),
        reads,
        "no compiled form read the cache"
    );
    assert_eq!(cache.entries.lock().unwrap().len(), 1);
}
