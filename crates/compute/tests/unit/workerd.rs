//! The workerd adapter and its shim against a real workerd, over an in-memory host. Skipped, with a note, when no
//! workerd binary is found (`BEDROCK_WORKERD`, else `workerd` on `PATH`).

use bedrock_lib::cdn::Hash;
use bedrock_lib::deploy::{Binding, Settings};
use rusqlite::Connection;

use super::*;
use crate::builtin::d1;
use crate::sandbox::{execute, kv};

const BUNDLE: &str = r#"
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/stub") {
      const id = env.OBJ.idFromName("x");
      const reply = await env.OBJ.get(id).fetch("http://object/hi", { method: "POST", body: "ping" });
      return new Response(`${id}|${reply.status}|${reply.headers.get("x-object")}|${await reply.text()}`);
    }
    if (url.pathname === "/throw") throw new Error("boom");
    if (url.pathname === "/asset-unread") {
      const unread = await env.ASSETS.fetch("/large");
      await env.ASSETS.fetch("/large-held");
      return new Response(String((await unread.arrayBuffer()).byteLength));
    }
    if (url.pathname === "/asset-head") return env.ASSETS.fetch("/a%20b.js", { method: "HEAD" });
    if (url.pathname === "/assets") {
      const seen = async (reply) => [
        reply.status,
        reply.headers.get("content-type"),
        reply.headers.get("content-length"),
        await reply.text(),
      ];
      return Response.json([
        await seen(await env.ASSETS.fetch("/a%20b.js?v=1")),
        await seen(await env.ASSETS.fetch(new Request("https://example.com/missing"))),
        await seen(await env.ASSETS.fetch("/a%20b.js", { method: "HEAD" })),
        await seen(await env.ASSETS.fetch("/a%20b.js", { method: "POST" })),
      ]);
    }
    if (url.pathname === "/d1") {
      await env.DB.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v)");
      const insert = env.DB.prepare("INSERT INTO t (v) VALUES (?)");
      const [a, b] = await env.DB.batch([insert.bind("x"), insert.bind(new Uint8Array([1, 2]))]);
      const first = await env.DB.prepare("SELECT v FROM t WHERE id = ?").bind(1).first("v");
      const raw = await env.DB.prepare("SELECT id FROM t ORDER BY id").raw({ columnNames: true });
      const none = await env.DB.prepare("SELECT v FROM t WHERE id = 9").first();
      const blob = (await env.DB.prepare("SELECT v FROM t WHERE id = 2").all()).results[0].v;
      let error;
      try { await env.DB.prepare("SELECT * FROM missing").all(); } catch (e) { error = e.message; }
      let type;
      try { insert.bind({}); } catch (e) { type = e.message.split(":")[0]; }
      return Response.json([a.meta.last_row_id, b.meta.last_row_id, first, raw, none, blob, error, type]);
    }
    return new Response(`${request.method} ${url.pathname} ${env.GREETING} ${await request.text()}`, {
      status: 201, headers: { "x-worker": "yes" },
    });
  },
};

export class Counter {
  constructor(state, env) { this.state = state; this.env = env; }
  async fetch(request) {
    await this.state.storage.sql.exec("CREATE TABLE IF NOT EXISTS c (n INTEGER)");
    await this.state.storage.sql.exec("INSERT INTO c VALUES (?)", 1);
    const { n } = (await this.state.storage.sql.exec("SELECT count(*) AS n FROM c")).one();
    // Not awaited: the output gate still waits for it.
    this.state.storage.put("last", { n });
    if (new URL(request.url).pathname === "/alarm") await this.state.storage.setAlarm(1234);
    this.seen = (this.seen ?? 0) + 1;
    return new Response(`${n}:${this.seen}`);
  }
  async alarm() {
    const last = await this.state.storage.get("last");
    await this.state.storage.put("alarmed", last.n);
  }
}

// Initializes with nested blockConcurrencyWhile calls, one awaited and one not, failing the first time.
let failures = 1;
export class Init {
  constructor(state) {
    this.ready = false;
    state.blockConcurrencyWhile(async () => {
      await state.blockConcurrencyWhile(async () => {});
      state.blockConcurrencyWhile(async () => {
        await new Promise((resolve) => setTimeout(resolve, 50));
        this.nested = true;
      });
      if (failures-- > 0) throw new Error("init failed");
      this.ready = true;
    });
  }
  async fetch() {
    return new Response(`${this.ready} ${this.nested}`);
  }
}

// A callback the handler does not await still writes before the answer leaves.
export class Later {
  constructor(state) { this.state = state; }
  async fetch() {
    this.state.blockConcurrencyWhile(async () => {
      await new Promise((resolve) => setTimeout(resolve, 50));
      await this.state.storage.put("later", 1);
    });
    return new Response("ok");
  }
}

// A callback that fails after its event answered fails that event and resets the object; once.
let failOnce = true;
export class Fails {
  constructor(state) { this.state = state; this.calls = 0; }
  async fetch() {
    this.calls++;
    if (failOnce) {
      failOnce = false;
      this.state.blockConcurrencyWhile(async () => { throw new Error("callback failed"); });
    }
    return new Response(String(this.calls));
  }
}

// Invalid alarm times and values are refused before anything is written.
export class Checks {
  constructor(state) { this.state = state; }
  async fetch() {
    const refused = async (f) => { try { await f(); return false; } catch { return true; } };
    return Response.json([
      await refused(() => this.state.storage.setAlarm(NaN)),
      await refused(() => this.state.storage.setAlarm(new Date("x"))),
      await refused(() => this.state.storage.put({ checked: 1, bad: undefined })),
      (await this.state.storage.get("checked")) ?? null,
      await this.state.storage.getAlarm(),
    ]);
  }
}

// Work an event left behind acts as that event, never as the next one. workerd itself holds such a continuation back,
// so the test checks only that nothing was written.
export class Stale {
  constructor(state) { this.state = state; }
  async fetch(request) {
    if (new URL(request.url).pathname === "/start") {
      // Continues only once the next event resolves it.
      new Promise((resolve) => { this.resume = resolve; })
        .then(() => this.state.storage.put("stale", 1))
        .catch((e) => { this.error = e.message; });
      return new Response("started");
    }
    this.resume();
    await new Promise((resolve) => setTimeout(resolve, 200));
    return new Response(String(this.error));
  }
}

// Three levels: the second, not awaited, starts the third after the first has ended.
export class Deep {
  constructor(state) {
    state.blockConcurrencyWhile(async () => {
      state.blockConcurrencyWhile(async () => {
        await new Promise((resolve) => setTimeout(resolve, 20));
        await state.blockConcurrencyWhile(async () => {
          this.deep = true;
        });
      });
    });
  }
  async fetch() {
    return new Response(String(this.deep));
  }
}
"#;

/// The host as an in-memory database; a stub fetch answers with its own request.
#[derive(Default)]
struct Memory {
    db: Mutex<Option<Connection>>,
    d1: Mutex<Option<Connection>>,
    alarm: Mutex<Option<u64>>,
}

#[async_trait]
impl HostChannel for Memory {
    async fn handle(&self, op: HostOp, body: Bytes) -> Result<HostReply, Error> {
        // Slow enough that an unawaited op is still running when the code answers.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let json = match op {
            // A D1 binding: the database's own handler over a second in-memory database.
            HostOp::D1 { binding, path } => {
                assert_eq!(binding, "DB");
                let queries = d1::parse(&body).unwrap();
                let mut db = self.d1.lock().unwrap();
                let connection = db.get_or_insert_with(|| {
                    let mut connection = Connection::open_in_memory().unwrap();
                    crate::actors::storage::restrict(&mut connection).unwrap();
                    connection
                });
                let tx = connection.transaction().unwrap();
                let raw = matches!(path, crate::sandbox::D1Path::Raw);
                let (status, envelope) =
                    match d1::run(&tx, &queries, raw, &bedrock_lib::monotonic_now) {
                        Ok(results) => {
                            tx.commit().unwrap();
                            (200, d1::envelope(Ok(results)))
                        }
                        Err(error) => (400, d1::envelope(Err(d1::refusal(&error)))),
                    };
                return Ok(HostReply::Response(pb::HttpResponse {
                    status,
                    headers: Vec::new(),
                    body: envelope,
                }));
            }
            HostOp::Fetch {
                binding,
                id,
                method,
                url,
                ..
            } => {
                // A framing header from another hop must not reach the shim's connection.
                let header = |name: &str, value: &str| pb::Header {
                    name: name.into(),
                    value: value.into(),
                };
                return Ok(HostReply::Response(pb::HttpResponse {
                    status: 202,
                    headers: vec![header("x-object", "1"), header("content-length", "999")],
                    body: format!(
                        "{binding} {id} {method} {url} {}",
                        String::from_utf8_lossy(&body)
                    )
                    .into_bytes(),
                }));
            }
            // The path arrives still encoded, without the query.
            HostOp::Asset {
                binding,
                path,
                head,
            } => {
                assert_eq!(binding, "ASSETS");
                let header = |name: &str, value: &str| pb::Header {
                    name: name.into(),
                    value: value.into(),
                };
                let (status, headers, body) = match (path.as_str(), head) {
                    ("/a%20b.js", false) => {
                        return Ok(HostReply::Asset {
                            content_type: "text/javascript".into(),
                            body: Bytes::from_static(b"js"),
                        });
                    }
                    ("/large", false) => {
                        return Ok(HostReply::Asset {
                            content_type: "text/plain".into(),
                            body: Bytes::from_owner(Large(vec![0; LARGE])),
                        });
                    }
                    // Time for the transport to take what it will of the body nobody reads.
                    ("/large-held", false) => {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        assert!(!LARGE_DROPPED.load(Ordering::SeqCst), "freed unread");
                        (200, vec![], "")
                    }
                    ("/a%20b.js", true) => (
                        200,
                        vec![
                            header("content-type", "text/javascript"),
                            header(crate::sandbox::ASSET_SIZE, "2"),
                        ],
                        "",
                    ),
                    _ => (404, vec![header("content-type", "text/plain")], "not found"),
                };
                return Ok(HostReply::Response(pb::HttpResponse {
                    status,
                    headers,
                    body: body.into(),
                }));
            }
            HostOp::GetAlarm => json!(*self.alarm.lock().unwrap()),
            HostOp::SetAlarm { at } => {
                *self.alarm.lock().unwrap() = at;
                json!(null)
            }
            op => {
                let mut db = self.db.lock().unwrap();
                let connection = db.get_or_insert_with(|| {
                    let mut connection = Connection::open_in_memory().unwrap();
                    crate::actors::storage::restrict(&mut connection).unwrap();
                    connection
                });
                let tx = connection.transaction().unwrap();
                let result = match &op {
                    HostOp::Sql { statements } => execute(&tx, statements).map(Json::Array),
                    op => kv(&tx, op),
                }
                .map_err(|e| Error::Handler(e.to_string()))?;
                tx.commit().unwrap();
                result
            }
        };
        Ok(HostReply::Json(json))
    }
}

use serde_json::{Value as Json, json};

const LARGE: usize = 32 << 20;
static LARGE_DROPPED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// An asset's bytes that say when they are freed.
struct Large(Vec<u8>);

impl AsRef<[u8]> for Large {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for Large {
    fn drop(&mut self) {
        LARGE_DROPPED.store(true, Ordering::SeqCst);
    }
}

/// `BEDROCK_WORKERD`, which must name a file, else `workerd` on `PATH`, else none.
fn binary() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("BEDROCK_WORKERD") {
        let path = PathBuf::from(path);
        assert!(path.is_file(), "BEDROCK_WORKERD={path:?} is not a file");
        return Some(path);
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("workerd"))
        .find(|p| p.is_file())
}

fn request(method: &str, url: &str, body: &str) -> Call {
    Call::Fetch(pb::HttpRequest {
        method: method.into(),
        url: url.into(),
        headers: vec![pb::Header {
            name: "content-type".into(),
            value: "text/plain".into(),
        }],
        body: body.as_bytes().to_vec(),
    })
}

fn text(response: &pb::HttpResponse) -> String {
    String::from_utf8(response.body.clone()).unwrap()
}

/// A Worker and a Durable Object run through one workerd process and one transport: the Worker's request, env vars,
/// a stub fetch with an `idFromName` ID matching `ActorId::from_name`, and an exception; the object's SQL, KV and alarm
/// ops, with an unawaited put finished before the answer, and its state kept between calls.
#[tokio::test]
async fn workers_and_durable_objects_run_in_one_workerd() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bw-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let settings = Settings {
        bindings: vec![
            Binding {
                name: "OBJ".into(),
                durable_object: "ns1".into(),
                region: "eu".into(),
                ..Default::default()
            },
            Binding {
                name: "DB".into(),
                d1: format!("eu_{}", "a".repeat(26)),
                ..Default::default()
            },
            Binding {
                name: "ASSETS".into(),
                assets: true,
                ..Default::default()
            },
        ],
        vars: [("GREETING".to_owned(), "hello".to_owned())].into(),
        compatibility_date: String::new(),
    };
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(BUNDLE.as_bytes()),
            code: Bytes::from_static(BUNDLE.as_bytes()),
            settings,
            compiled: None,
        }))
        .await
        .unwrap();
    let host = Arc::new(Memory::default());
    let channel: Arc<dyn HostChannel> = host.clone();

    let reply = loaded
        .call(
            &Target::Worker,
            request("PUT", "https://example.com/path", "body"),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(reply.status, 201);
    assert_eq!(text(&reply), "PUT /path hello body");
    assert!(
        reply
            .headers
            .iter()
            .any(|h| h.name == "x-worker" && h.value == "yes")
    );

    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/stub", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    let regions = [("eu".to_owned(), bedrock_lib::actors::Topology::default())].into();
    let id = bedrock_lib::actors::ActorId::from_name(&regions, "eu", "ns1", "x").unwrap();
    assert_eq!(
        text(&reply),
        format!("{id}|202|1|OBJ {id} POST http://object/hi ping")
    );

    // The ASSETS binding through the shim: a path or a Request, HEAD without a body, and reads only.
    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/assets", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Json>(&reply.body).unwrap(),
        json!([
            [200, "text/javascript", "2", "js"],
            [404, "text/plain", "9", "not found"],
            [200, "text/javascript", "2", ""],
            [405, "text/plain;charset=UTF-8", null, "method not allowed"]
        ])
    );
    // The host's share of an asset is held while the code has not read it, and freed once it has.
    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/asset-unread", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(text(&reply), LARGE.to_string());
    assert!(LARGE_DROPPED.load(Ordering::SeqCst));
    // A Worker may answer with that HEAD as it is, though its length is not its body's.
    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/asset-head", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!((reply.status, reply.body.len()), (200, 0));
    assert!(
        reply
            .headers
            .iter()
            .all(|h| h.name != crate::sandbox::ASSET_SIZE)
    );

    // The D1 binding through the shim: batches, bound blobs, `first`, `raw`, and Cloudflare's errors.
    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/d1", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Json>(&reply.body).unwrap(),
        json!([
            1,
            2,
            "x",
            [["id"], [1], [2]],
            null,
            [1, 2],
            "D1_ERROR: no such table: missing: SQLITE_ERROR",
            "D1_TYPE_ERROR"
        ])
    );

    match loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/throw", ""),
            channel.clone(),
        )
        .await
    {
        Err(Error::Handler(detail)) => assert!(detail.contains("boom"), "{detail}"),
        other => panic!("an exception answered {other:?}"),
    }

    let object = |instance| Target::Object {
        class: "Counter".into(),
        id: id.to_string(),
        instance,
    };
    for (n, path) in [(1, "/"), (2, "/alarm")] {
        let reply = loaded
            .call(
                &object(0),
                request("GET", &format!("https://do{path}"), ""),
                channel.clone(),
            )
            .await
            .unwrap();
        assert_eq!(text(&reply), format!("{n}:{n}"));
        // The unawaited put committed before the answer: read it straight from the database, with no await between.
        let last: String = host
            .db
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .query_row("SELECT value FROM _cf_KV WHERE key = 'last'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(last, format!("{{\"n\":{n}}}"));
    }
    assert_eq!(*host.alarm.lock().unwrap(), Some(1234));
    loaded
        .call(&object(0), Call::Alarm(1234), channel.clone())
        .await
        .unwrap();
    let alarmed = host
        .handle(
            HostOp::Get {
                keys: vec!["alarmed".into()],
            },
            Bytes::new(),
        )
        .await
        .unwrap();
    assert!(matches!(alarmed, HostReply::Json(ref v) if *v == json!({ "alarmed": "2" })));

    // A failed initialization fails its event, and the next event constructs the object again; a nested
    // blockConcurrencyWhile does not wait for its outer callback, and events wait for it.
    let init = Target::Object {
        class: "Init".into(),
        id: id.to_string(),
        instance: 0,
    };
    let bounded = |future| async {
        tokio::time::timeout(Duration::from_secs(10), future)
            .await
            .expect("a blockConcurrencyWhile deadlocked")
    };
    match bounded(loaded.call(&init, request("GET", "https://do/", ""), channel.clone())).await {
        Err(Error::Handler(detail)) => assert!(detail.contains("init failed"), "{detail}"),
        other => panic!("a failed initialization answered {other:?}"),
    }
    let reply = bounded(loaded.call(&init, request("GET", "https://do/", ""), channel.clone()))
        .await
        .unwrap();
    assert_eq!(text(&reply), "true true");
    let deep = Target::Object {
        class: "Deep".into(),
        id: id.to_string(),
        instance: 0,
    };
    let reply = tokio::time::timeout(
        Duration::from_secs(10),
        loaded.call(&deep, request("GET", "https://do/", ""), channel.clone()),
    )
    .await
    .expect("a nested blockConcurrencyWhile deadlocked")
    .unwrap();
    assert_eq!(text(&reply), "true");
    let later = Target::Object {
        class: "Later".into(),
        id: id.to_string(),
        instance: 0,
    };
    let reply = loaded
        .call(&later, request("GET", "https://do/", ""), channel.clone())
        .await
        .unwrap();
    assert_eq!(text(&reply), "ok");
    let written = host.db.lock().unwrap().as_ref().unwrap().query_row(
        "SELECT value FROM _cf_KV WHERE key = 'later'",
        [],
        |row| row.get::<_, String>(0),
    );
    assert_eq!(
        written.unwrap(),
        "1",
        "the answer left before its callback wrote"
    );

    let object_of = |class: &str| Target::Object {
        class: class.into(),
        id: id.to_string(),
        instance: 0,
    };
    match loaded
        .call(
            &object_of("Fails"),
            request("GET", "https://do/", ""),
            channel.clone(),
        )
        .await
    {
        Err(Error::Handler(detail)) => assert!(detail.contains("callback failed"), "{detail}"),
        other => panic!("a failed callback answered {other:?}"),
    }
    let reply = loaded
        .call(
            &object_of("Fails"),
            request("GET", "https://do/", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(text(&reply), "1", "the object was not reset");
    let alarm = *host.alarm.lock().unwrap();
    let reply = loaded
        .call(
            &object_of("Checks"),
            request("GET", "https://do/", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Json>(&reply.body).unwrap(),
        json!([true, true, true, null, alarm])
    );
    assert_eq!(
        *host.alarm.lock().unwrap(),
        alarm,
        "a refused alarm changed it"
    );
    for (path, expected) in [("/start", "started"), ("/wait", "")] {
        let reply = loaded
            .call(
                &object_of("Stale"),
                request("GET", &format!("https://do{path}"), ""),
                channel.clone(),
            )
            .await
            .unwrap();
        assert!(text(&reply).contains(expected), "{path}: {}", text(&reply));
    }
    let stale = host.db.lock().unwrap().as_ref().unwrap().query_row(
        "SELECT count(*) FROM _cf_KV WHERE key = 'stale'",
        [],
        |row| row.get::<_, i64>(0),
    );
    assert_eq!(
        stale.unwrap(),
        0,
        "an earlier event's work wrote as the next one"
    );

    // A new wake starts from storage alone: the released instance's memory is gone.
    loaded.release(&object(0)).await;
    let reply = loaded
        .call(
            &object(0),
            request("GET", "https://do/", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(text(&reply), "3:1", "a released instance kept its memory");
    let reply = loaded
        .call(
            &object(1),
            request("GET", "https://do/", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(text(&reply), "4:1");
    assert!(loaded.alive());

    drop(loaded);
    assert!(
        std::fs::read_dir(&dir).unwrap().next().is_none(),
        "a stopped bundle left its files"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A workerd child dies with the thread that launched it, as with its host on SIGKILL, when no `Drop` runs.
#[cfg(target_os = "linux")]
#[test]
fn workerd_dies_with_its_host() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwd-{}", std::process::id()));
    let running = || {
        std::fs::read_dir("/proc").unwrap().flatten().any(|entry| {
            std::fs::read(entry.path().join("cmdline")).is_ok_and(|cmdline| {
                String::from_utf8_lossy(&cmdline).contains(&*dir.to_string_lossy())
            })
        })
    };
    let launcher = dir.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let sandbox = Workerd::new(WorkerdConfig {
                binary,
                dir: launcher,
                compatibility_date: "2025-09-01".into(),
            });
            let bundle = Arc::new(Bundle {
                hash: Hash::of(BUNDLE.as_bytes()),
                code: Bytes::from_static(BUNDLE.as_bytes()),
                settings: Settings::default(),
                compiled: None,
            });
            // Never dropped: only the kernel can stop it.
            std::mem::forget(sandbox.launch(bundle).await.unwrap());
        });
    })
    .join()
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while running() {
        assert!(
            std::time::Instant::now() < deadline,
            "workerd outlived its host"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = std::fs::remove_dir_all(&dir);
}
