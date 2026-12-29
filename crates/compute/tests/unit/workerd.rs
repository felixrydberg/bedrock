//! The workerd adapter and its shim against a real workerd, over an in-memory host. Skipped, with a note, when no
//! workerd binary is found (`BEDROCK_WORKERD`, else `workerd` on `PATH`).

use std::collections::BTreeMap;

use bedrock_lib::cdn::{Hash, PathRow};
use bedrock_lib::deploy::{Binding, Deployment, Limit, Limits, Settings};
use rusqlite::Connection;

use std::sync::atomic::{AtomicUsize, Ordering};

use bedrock_lib::actors::{ActorNamespace, Kind};
use futures_util::stream;

use super::*;
use crate::bindings::{KvOp, kv_value};
use crate::builtin::d1;
use crate::runtime::{Batch, Delivered, Instance};
use crate::sandbox::{
    AssetBody, Host, Running, Services, WORKER_ASSET_BUDGET, execute, kv, unavailable,
};
use bedrock_lib::queue;
use prost::Message as _;
use tokio::sync::Semaphore;

const BUNDLE: &str = r#"
export default {
  async scheduled(controller, env, ctx) {
    if (controller.cron === "reads") {
      const asset = await (await env.ASSETS.fetch("/a%20b.js")).text();
      await env.KV.put("cron", asset + (await env.KV.get("late")));
      return;
    }
    ctx.waitUntil(env.DB.exec("SELECT 1"));
    if (controller.scheduledTime !== 5) throw new Error(`cron ${controller.cron} at ${controller.scheduledTime}`);
  },
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/stub") {
      const id = env.OBJ.idFromName("x");
      const reply = await env.OBJ.get(id).fetch("http://object/hi", { method: "POST", body: "ping" });
      return new Response(`${id}|${reply.status}|${reply.headers.get("x-object")}|${await reply.text()}`);
    }
    if (url.pathname === "/throw") throw new Error("boom");
    if (url.pathname === "/kv") {
      await env.KV.put("t", "héllo", { metadata: { a: 1 }, expirationTtl: 60 });
      await env.KV.put("b", new Uint8Array([0, 10, 255]), { metadata: { b: 1 }, expiration: 4000000000 });
      await env.KV.put("j", new Blob(['{"n":2}']).stream());
      const bytes = [...new Uint8Array(await env.KV.get("b", "arrayBuffer"))];
      const many = await env.KV.get(["t", "none"]);
      let refused = 0;
      try { await env.KV.put("x", { not: "a value" }); } catch { refused++; }
      try { await env.KV.get("t", "xml"); } catch { refused++; }
      // JSON would write these as null, which is no expiry and the default limit.
      for (const options of [{ expirationTtl: NaN }, { expiration: Infinity }]) {
        try { await env.KV.put("x", "forever", options); } catch { refused++; }
      }
      try { await env.KV.list({ limit: NaN }); } catch (e) { if (e instanceof TypeError) refused++; }
      const out = [await env.KV.get("t"), await env.KV.getWithMetadata("t"), await env.KV.get("j", { type: "json" }),
        bytes, await new Response(await env.KV.get("j", "stream")).text(), [...many], refused,
        await env.KV.list({ limit: 2 })];
      await env.KV.delete("t");
      out.push(await env.KV.get("t"), await env.KV.getWithMetadata("t"));
      // Not awaited: the output gate still waits for it.
      env.KV.put("late", "1");
      return Response.json(out);
    }
    if (url.pathname === "/kv-stream") {
      // `size` MiB, then the end, or nothing more ever.
      let cancelled = false;
      const megabytes = (size, ends) => new ReadableStream({
        pull(controller) {
          if (size-- > 0) return controller.enqueue(new Uint8Array(1 << 20));
          if (ends) return controller.close();
          return new Promise(() => {});
        },
        cancel() { cancelled = true; },
      });
      const refused = async (stream) => {
        try { await env.KV.put("over", stream); } catch (e) { return e.message; }
      };
      await env.KV.put("whole", megabytes(25, true));
      const over = await refused(megabytes(26, false));
      const used = new Blob(["x"]).stream();
      await new Response(used).text();
      return Response.json([over, cancelled, (await refused(used)) !== undefined]);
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

// A KV binding inside an object, kept from its constructor: a failed write is an exception, not a storage failure.
export class Bound {
  constructor(state, env) { this.state = state; this.kv = env.KV; this.calls = 0; }
  async fetch() {
    this.calls++;
    const seen = await this.kv.get("object");
    await this.state.storage.put("bound", this.calls);
    let error = null;
    try { await this.kv.put("refused", "1"); } catch (e) { error = e.message; }
    // Neither is awaited: the output gate waits for both, and the failure fails nothing.
    this.kv.put("object", String(this.calls));
    this.kv.put("refused", "2");
    return Response.json([this.calls, seen, error]);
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
    kv: Mutex<BTreeMap<String, bedrock_lib::kv::Stored>>,
}

impl Memory {
    /// Runs a workflow's transaction and sets the alarm it answers.
    fn workflow<R>(
        &self,
        f: impl FnOnce(
            &rusqlite::Transaction<'_>,
        ) -> rusqlite::Result<(R, crate::sandbox::workflow::Alarm)>,
    ) -> R {
        let mut db = self.db.lock().unwrap();
        let connection = db.get_or_insert_with(|| Connection::open_in_memory().unwrap());
        let tx = connection.transaction().unwrap();
        let (reply, alarm) = f(&tx).unwrap();
        tx.commit().unwrap();
        if let Some(at) = alarm {
            *self.alarm.lock().unwrap() = at;
        }
        reply
    }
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
                    ..Default::default()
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
                    ..Default::default()
                }));
            }
            HostOp::Kv { binding, call } => {
                assert_eq!(binding, "KV");
                let mut kv = self.kv.lock().unwrap();
                let answer = match call {
                    KvOp::Put { key, .. } if key == "refused" => {
                        // As a namespace over its limit (#223) refuses it.
                        return Err(unavailable(tonic::Status::resource_exhausted(
                            bedrock_lib::kv::WRITES_BUSY,
                        )));
                    }
                    KvOp::Get { key } => kv_value(kv.get(&key).cloned()).unwrap(),
                    KvOp::Put {
                        key,
                        metadata,
                        expiration,
                        ..
                    } => {
                        let stored = bedrock_lib::kv::Stored {
                            value: body.to_vec(),
                            metadata,
                            expiration: expiration.unwrap_or(0),
                        };
                        kv.insert(key, stored);
                        b"{}".to_vec()
                    }
                    KvOp::Delete { key } => {
                        kv.remove(&key);
                        b"{}".to_vec()
                    }
                    KvOp::List { limit, .. } => {
                        // The entries as the holder's answer becomes them.
                        let items = kv.iter().take(limit.unwrap() as usize);
                        let reply = bedrock_lib::kv::Reply {
                            items: items
                                .map(|(key, value)| bedrock_lib::kv::Item {
                                    key: key.clone().into_bytes(),
                                    value: Some(value.clone()),
                                })
                                .collect(),
                            ..Default::default()
                        };
                        let (keys, _) = bedrock_lib::kv::listed(reply).unwrap();
                        json!({"keys": keys, "list_complete": false, "cursor": "c"})
                            .to_string()
                            .into_bytes()
                    }
                };
                return Ok(HostReply::Response(pb::HttpResponse {
                    status: 200,
                    headers: Vec::new(),
                    body: answer,
                    ..Default::default()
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
                        let piece = Ok(Bytes::from_static(b"js"));
                        return Ok(HostReply::Asset {
                            content_type: "text/javascript".into(),
                            size: 2,
                            body: AssetBody(Box::pin(futures_util::stream::iter([piece]))),
                        });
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
                    ..Default::default()
                }));
            }
            HostOp::Workflow { step } => self
                .workflow(|tx| crate::sandbox::workflow::engine(tx, &step, bedrock_lib::wall_ms())),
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

#[path = "workflow.rs"]
mod workflow;

use serde_json::{Value as Json, json};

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
        ..Default::default()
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
                name: "KV".into(),
                kv: "namespace".into(),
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
        ..Default::default()
    };
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(BUNDLE.as_bytes()),
            code: Bytes::from_static(BUNDLE.as_bytes()),
            settings,
            compiled: None,
            secrets: Default::default(),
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

    // A KV binding through the shim: every value type, metadata, a bulk get, a list and an unawaited put.
    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/kv", ""),
            channel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Json>(&reply.body).unwrap(),
        json!([
            "héllo",
            {"value": "héllo", "metadata": {"a": 1}},
            {"n": 2},
            [0, 10, 255],
            "{\"n\":2}",
            [["t", "héllo"], ["none", null]],
            5,
            {
                "keys": [
                    {"name": "b", "metadata": {"b": 1}, "expiration": 4_000_000_000_u64},
                    {"name": "j", "metadata": null}
                ],
                "list_complete": false,
                "cursor": "c"
            },
            null,
            {"value": null, "metadata": null}
        ])
    );
    assert!(host.kv.lock().unwrap().contains_key("late"));

    // A streamed value is refused once it is over the limit, not at its end, which may never come; so is a used one.
    let reply = tokio::time::timeout(
        Duration::from_secs(30),
        loaded.call(
            &Target::Worker,
            request("GET", "https://example.com/kv-stream", ""),
            channel.clone(),
        ),
    )
    .await
    .expect("an oversized stream that stalls is refused")
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Json>(&reply.body).unwrap(),
        json!(["the KV value exceeds the 25 MiB size limit", true, true])
    );
    {
        let kv = host.kv.lock().unwrap();
        assert_eq!(kv["whole"].value.len(), bedrock_lib::kv::MAX_VALUE);
        assert!(!kv.contains_key("over"));
    }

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

    // A Cron Trigger reaches `scheduled()` with its expression and due time.
    let scheduled = |at| Call::Scheduled {
        cron: "*/5 * * * *".into(),
        at,
    };
    loaded
        .call(&Target::Worker, scheduled(5), channel.clone())
        .await
        .unwrap();
    match loaded
        .call(&Target::Worker, scheduled(6), channel.clone())
        .await
    {
        Err(Error::Handler(detail)) => {
            assert!(detail.contains("cron */5 * * * * at 6"), "{detail}")
        }
        other => panic!("an exception answered {other:?}"),
    }
    // It has the same asset and KV bindings as `fetch`; `late` is left by the KV request above.
    let reads = Call::Scheduled {
        cron: "reads".into(),
        at: 5,
    };
    loaded
        .call(&Target::Worker, reads, channel.clone())
        .await
        .unwrap();
    assert_eq!(host.kv.lock().unwrap()["cron"].value, b"js1");

    // A call that cannot connect never reached the code, and says so.
    let socket = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path().join("worker.sock"))
        .find(|path| path.exists())
        .unwrap();
    let moved = socket.with_extension("moved");
    std::fs::rename(&socket, &moved).unwrap();
    let unreachable = loaded
        .call(&Target::Worker, scheduled(5), channel.clone())
        .await;
    assert!(
        matches!(unreachable, Err(Error::Refused(_))),
        "{unreachable:?}"
    );
    std::fs::rename(&moved, &socket).unwrap();

    let object = |instance| Target::Object {
        class: "Counter".into(),
        id: id.to_string(),
        instance,
        workflow: false,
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
        workflow: false,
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
        workflow: false,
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
        workflow: false,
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
        workflow: false,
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
    // Each event's KV calls are its own, and the object keeps its memory and its storage write past a failed KV write.
    for (calls, seen) in [(1, None), (2, Some("1"))] {
        let reply = loaded
            .call(
                &object_of("Bound"),
                request("GET", "https://do/", ""),
                channel.clone(),
            )
            .await
            .unwrap();
        let answer: Json = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!((&answer[0], &answer[1]), (&json!(calls), &json!(seen)));
        let error = answer[2].as_str().expect("the failed write did not throw");
        assert!(error.contains(bedrock_lib::kv::WRITES_BUSY), "{error}");
        assert_eq!(
            host.kv.lock().unwrap()["object"].value,
            calls.to_string().into_bytes(),
            "the answer left before its KV write"
        );
        let stored = host.db.lock().unwrap().as_ref().unwrap().query_row(
            "SELECT value FROM _cf_KV WHERE key = 'bound'",
            [],
            |row| row.get::<_, String>(0),
        );
        assert_eq!(stored.unwrap(), calls.to_string());
    }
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
                secrets: Default::default(),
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

const ASSET_BUNDLE: &str = r#"
import { waitUntil } from "cloudflare:workers";
const get = (env, name) => env.ASSETS.fetch(`/${name}`);
// Reads a body piece by piece: its length and whether every byte is its megabyte's number, or how it failed.
async function drain(reply) {
  let length = 0;
  let intact = true;
  try {
    for await (const chunk of reply.body) {
      for (let i = 0; i < chunk.length; i += 4093) intact &&= chunk[i] === ((length + i) >> 20) % 251;
      length += chunk.length;
    }
  } catch {
    return { length, failed: true };
  }
  return { length, intact };
}
export default {
  async fetch(request, env) {
    const name = new URL(request.url).pathname.slice(1);
    if (name === "read") return Response.json(await drain(await get(env, "big")));
    if (name === "unread") {
      const open = (globalThis.kept = []);
      let refused;
      try {
        for (let i = 0; i < 100; i++) open.push(await get(env, "big"));
      } catch (error) {
        refused = error.message;
      }
      // A cancelled body gives its share back, once the host has seen the connection close.
      await open[0].body.cancel();
      let again = false;
      for (let i = 0; i < 100 && !again; i++) {
        try {
          open.push(await get(env, "big"));
          again = true;
        } catch {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
      }
      return Response.json({ opened: open.length - (again ? 1 : 0), refused, again });
    }
    if (name === "lingering") {
      // Keeps the event's I/O alive past the response, behind the shim's back.
      waitUntil(new Promise((resolve) => setTimeout(resolve, 20000)));
      const open = (globalThis.lingering = []);
      for (let i = 0; i < 4; i++) open.push(await get(env, "big"));
      return Response.json(open.length);
    }
    if (name === "broken") {
      let whole;
      try {
        await (await get(env, "broken")).arrayBuffer();
        whole = "complete";
      } catch {
        whole = "failed";
      }
      return Response.json({ whole, pieces: await drain(await get(env, "broken")) });
    }
    // The body in a new response, without the asset's headers.
    if (name === "rewrapped-broken") return new Response((await get(env, "broken")).body);
    if (name === "rewrapped-huge") return new Response((await get(env, "huge")).body);
    if (name === "used") {
      const used = new Response("used");
      await used.text();
      return used;
    }
    if (name === "text-chunks") {
      return new Response(new ReadableStream({ start(c) { c.enqueue("text"); c.close(); } }));
    }
    if (name === "piped-broken") {
      return new Response((await get(env, "broken")).body.pipeThrough(new TransformStream()));
    }
    if (name === "huge-headers") {
      const huge = await get(env, "huge");
      await huge.body.cancel();
      return new Response("part", huge);
    }
    return get(env, name.replace("through-", ""));
  }
};
"#;

/// `big` is over the budget of a call, `broken` fails after its first piece, `huge` is over any response.
#[derive(Default)]
struct Streamed {
    /// Bodies alive.
    live: Arc<AtomicUsize>,
    /// Pieces read, of all bodies.
    pieces: Arc<AtomicUsize>,
}

const MIB: usize = 1 << 20;
const BIG: usize = 80 * MIB;

struct Live(Arc<AtomicUsize>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl Services for Streamed {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }
    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        unreachable!()
    }
    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
        unreachable!()
    }
    async fn path_row(&self, _: &str, path: &str, _: u64) -> Result<Option<PathRow>, Error> {
        let size = match path {
            "big" => BIG,
            "broken" => 4 * MIB,
            "huge" => 300 * MIB,
            _ => return Ok(None),
        };
        Ok(Some(PathRow {
            sha256: Hash::of(path.as_bytes()),
            content_type: "application/octet-stream".into(),
            size: size as u64,
        }))
    }
    async fn asset(&self, hash: &Hash, size: u64) -> Result<AssetBody, Error> {
        self.live.fetch_add(1, Ordering::SeqCst);
        let held = (Live(self.live.clone()), self.pieces.clone());
        let broken = *hash == Hash::of(b"broken");
        let body = stream::unfold((0, held), move |(at, held)| async move {
            if at == size as usize / MIB {
                return None;
            }
            held.1.fetch_add(1, Ordering::SeqCst);
            let piece = if broken && at > 0 {
                // After the headers and the first piece have gone.
                tokio::time::sleep(Duration::from_millis(100)).await;
                Err(Error::Handler("the read failed".into()))
            } else {
                Ok(Bytes::from(vec![(at % 251) as u8; MIB]))
            };
            Some((piece, (at + 1, held)))
        });
        Ok(AssetBody(Box::pin(body)))
    }
    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        unreachable!()
    }
    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!()
    }
}

/// Written as classes extending Cloudflare's bases, the object's through one of its own.
const OWNER_BUNDLE: &str = r#"
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
export default class extends WorkerEntrypoint {
  async fetch(request) {
    const env = this.env;
    const stub = env.OBJ.get(env.OBJ.idFromName("x"));
    const forged = { "Bedrock-Owner": "forged", "x-kept": "1" };
    const seen = { env: JSON.stringify(env), inbound: [...request.headers] };
    try {
      seen.object = await (await stub.fetch("http://object/", { headers: forged })).json();
      seen.forwarded = await (await stub.fetch(new Request(request, { headers: forged }))).json();
    } catch (e) { seen.error = e.message; }
    seen.entrypoint = this instanceof WorkerEntrypoint;
    return Response.json(seen);
  }
}
class Named extends DurableObject {
  name() { return this.ctx.id.toString(); }
}
export class Counter extends Named {
  async fetch(request) {
    return Response.json({
      headers: [...request.headers],
      env: JSON.stringify(this.env),
      durable: this instanceof DurableObject && this.name().length > 0,
    });
  }
}
"#;

/// Delivers a stub's call to the object, as its host does once it is awake.
struct Objects(tokio::sync::Mutex<Running>);

#[async_trait]
impl Services for Objects {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        Ok(ActorNamespace {
            kind: Kind::Do as i32,
            owner: "tenant".into(),
            ..Default::default()
        })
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
    async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        let mut object = self.0.lock().await;
        object.arrived(bedrock_lib::monotonic_now(), &request);
        object.invoke(request.payload).await
    }
}

const QUEUE_BUNDLE: &str = r#"
export default {
  async fetch(request, env) {
    await env.Q.sendBatch([{ body: { n: 1 } }, { body: "two", contentType: "text" }], { delaySeconds: 2 });
    return new Response("sent");
  },
  async queue(batch, env, ctx) {
    const [first, second, third] = batch.messages;
    if (first.body.n !== 1 || second.body !== "two" || batch.queue !== "jobs") throw new Error("wrong batch");
    first.ack();
    second.retry({ delaySeconds: 7 });
    if (third.body === "throw") throw new Error("asked to");
    if (third.body === "late") {
      ctx.waitUntil(scheduler.wait(50).then(() => third.ack()));
      throw new Error("asked to");
    }
    if (third.body === "rpc" && (await env.OBJ.get(env.OBJ.idFromName("a")).add(1, 2)) === 3) third.ack();
    if (third.body === "odd") third.retry({ delaySeconds: -1.5 });
    batch.retryAll();
  },
};
"#;

/// Keeps what the bindings sent.
#[derive(Default)]
struct Sent(std::sync::Mutex<Vec<pb::InvokeRequest>>);

#[async_trait]
impl Services for Sent {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        Ok(ActorNamespace {
            kind: Kind::Do as i32,
            owner: "tenant".into(),
            ..Default::default()
        })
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
    async fn call(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        // An object's answer to a method call; a queue's send ignores it.
        let reply = pb::HttpResponse {
            status: 200,
            body: br#"["o",[["value",3]]]"#.to_vec(),
            ..Default::default()
        };
        self.0.lock().unwrap().push(request);
        Ok(reply.encode_to_vec())
    }
}

/// The producer binding and the `queue()` handler under a real workerd: content types, delays, and one outcome per
/// message, also when the handler throws.
#[tokio::test]
async fn a_queue_sends_and_consumes_in_workerd() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwq-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let queue_id = format!("eu_{}", "a".repeat(26));
    let settings = Settings {
        bindings: vec![
            Binding {
                name: "Q".into(),
                queue: queue_id.clone(),
                ..Default::default()
            },
            Binding {
                name: "OBJ".into(),
                durable_object: "ns".into(),
                region: "eu".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(QUEUE_BUNDLE.as_bytes()),
            code: Bytes::from_static(QUEUE_BUNDLE.as_bytes()),
            settings: settings.clone(),
            compiled: None,
            secrets: Default::default(),
        }))
        .await
        .unwrap();
    let services = Arc::new(Sent::default());
    let worker = || Running {
        arrived: None,
        restart: None,
        revision: 0,
        owner: String::new(),
        callers: Vec::new(),
        rpc: String::new(),
        sockets: None,
        attachments: Default::default(),
        loaded: loaded.clone(),
        target: Target::Worker,
        host: Arc::new(Host {
            storage: None,
            settings: Arc::new(settings.clone()),
            deployment_id: "d".into(),
            record: Deployment {
                owner: "tenant".into(),
                ..Default::default()
            },
            services: services.clone(),
            worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
            alarm_written: false.into(),
            listing: Default::default(),
            object: None,
        }),
    };

    let reply = worker()
        .run(request("GET", "https://example.com/", ""), Vec::new())
        .await
        .unwrap();
    assert_eq!(text(&reply), "sent");
    let request = services.0.lock().unwrap().remove(0);
    assert_eq!(request.actor, Some(queue::actor(&queue_id)));
    let request = queue::Request::decode(request.payload.as_slice()).unwrap();
    let Some(queue::Op::Send(sent)) = request.op else {
        panic!("not a send");
    };
    assert_eq!(sent.owner, "tenant");
    let bodies: Vec<_> = sent
        .messages
        .iter()
        .map(|m| (&m.body[..], m.content_type, m.delay_s))
        .collect();
    assert_eq!(
        bodies,
        [(&br#"{"n":1}"#[..], 0, Some(2)), (&b"two"[..], 1, Some(2))]
    );

    let consume = async |third: &str| {
        let message = |id: &str, content_type, body: &str| Delivered {
            id: id.into(),
            content_type,
            sent_ms: 1,
            attempts: 1,
            body: body.into(),
        };
        let batch = Batch {
            queue: "jobs".into(),
            messages: vec![
                message("a", queue::ContentType::Json, r#"{"n":1}"#),
                message("b", queue::ContentType::Text, "two"),
                message("c", queue::ContentType::Text, third),
            ],
        };
        let reply = worker()
            .run(Call::Queue(Arc::new(batch)), Vec::new())
            .await
            .unwrap();
        serde_json::from_str::<Json>(&text(&reply)).unwrap()
    };
    let ack = json!({ "ack": true, "delay_s": null });
    let later = json!({ "ack": false, "delay_s": 7 });
    let retry = json!({ "ack": false, "delay_s": null });
    assert_eq!(consume("fine").await, json!([ack, later, retry]));
    assert_eq!(consume("throw").await, json!([ack, later, retry]));
    // What `waitUntil` decides counts also when the handler throws.
    assert_eq!(consume("late").await, json!([ack, later, ack]));
    let at_once = json!({ "ack": false, "delay_s": 0 });
    assert_eq!(consume("odd").await, json!([ack, later, at_once]));
    // The handler calls an object's method through its stub (#192 / S-25).
    assert_eq!(consume("rpc").await, json!([ack, later, ack]));
    let called = services.0.lock().unwrap().remove(0);
    assert_eq!((&*called.rpc, &*called.owner), ("add", "tenant"));

    drop(loaded);
    drop(sandbox);
    let _ = std::fs::remove_dir_all(dir);
}

/// Code under a real workerd neither sees the owner nor sets it (#206): it travels outside the request, so a header of
/// the old name is an ordinary one, and another tenant's Worker that claims the owner with it is refused.
#[tokio::test]
async fn customer_code_neither_sees_nor_sets_the_owner() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwo-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let settings = Settings {
        bindings: vec![Binding {
            name: "OBJ".into(),
            durable_object: "ns".into(),
            region: "eu".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(OWNER_BUNDLE.as_bytes()),
            code: Bytes::from_static(OWNER_BUNDLE.as_bytes()),
            settings: settings.clone(),
            compiled: None,
            secrets: Default::default(),
        }))
        .await
        .unwrap();
    let running = |target, namespace: &str, owner: &str, services: Arc<dyn Services>| Running {
        arrived: None,
        restart: None,
        revision: 0,
        owner: String::new(),
        callers: Vec::new(),
        rpc: String::new(),
        sockets: None,
        attachments: Default::default(),
        loaded: loaded.clone(),
        target,
        host: Arc::new(Host {
            storage: None,
            settings: Arc::new(settings.clone()),
            deployment_id: "d".into(),
            record: Deployment {
                owner: owner.into(),
                ..Default::default()
            },
            services,
            worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
            alarm_written: false.into(),
            listing: Default::default(),
            object: (!namespace.is_empty()).then(|| (namespace.into(), String::new())),
        }),
    };
    let target = Target::Object {
        class: "Counter".into(),
        id: format!("eu_{}", "a".repeat(26)),
        instance: 0,
        workflow: false,
    };
    let object = running(target, "ns", "tenant", Arc::new(Streamed::default()));
    let services = Arc::new(Objects(tokio::sync::Mutex::new(object)));
    let ask = async |owner: &str| {
        let worker = running(Target::Worker, "", owner, services.clone());
        let reply = worker
            .run(request("GET", "https://example.com/", ""), Vec::new())
            .await
            .unwrap();
        text(&reply)
    };

    let own = ask("tenant").await;
    let seen: Json = serde_json::from_str(&own).unwrap();
    assert_eq!(seen["error"], Json::Null, "{own}");
    assert_eq!(seen["entrypoint"], true, "{own}");
    assert_eq!(seen["object"]["durable"], true, "{own}");
    for call in ["object", "forwarded"] {
        let headers = seen[call]["headers"].as_array().unwrap();
        assert!(headers.contains(&json!(["x-kept", "1"])), "{own}");
    }
    // Not in any header or `env`, of the Worker or the object.
    assert!(!own.contains("tenant"), "{own}");

    let foreign = ask("other").await;
    let seen: Json = serde_json::from_str(&foreign).unwrap();
    assert_eq!(seen["object"], Json::Null, "{foreign}");
    let error = seen["error"].as_str().unwrap();
    assert!(error.contains("no actor namespace ns"), "{foreign}");

    drop(services);
    drop(loaded);
    drop(sandbox);
    let _ = std::fs::remove_dir_all(dir);
}

const RPC_BUNDLE: &str = r#"
import { DurableObject } from "cloudflare:workers";
export default {
  async fetch(request, env) {
    const stub = env.OBJ.get(env.OBJ.idFromName("x"));
    const sent = {
      scalars: [undefined, null, NaN, -0, -Infinity, 10n, "s", true],
      date: new Date(5),
      map: new Map([[{ k: 1 }, new Set([2])]]),
      bytes: [new Uint8Array([1, 2]), new Float16Array([1.5]), new Float64Array([1.5]), new Uint8Array([3]).buffer],
      keys: JSON.parse('{"__proto__": {"own": 1}, "o": ["u"]}'),
    };
    const got = await stub.echo(sent);
    const scalars = got.scalars.map((v) => (Object.is(v, -0) ? "-0" : `${typeof v}:${v}`));
    const seen = {
      awaited: (await stub) === stub,
      scalars,
      date: got.date instanceof Date && got.date.getTime(),
      map: [...got.map].map(([k, v]) => [k, [...v]]),
      bytes: got.bytes.map((b) => [b.constructor.name, [...new Uint8Array(b.buffer ?? b)].length]),
      own: Object.keys(got.keys),
      tag: got.keys.o,
      polluted: ({}).own === 1 || Object.getPrototypeOf(got.keys) !== Object.prototype,
      two: await stub.add(1, 1),
    };
    const fails = async (name, call) => {
      try { await call(); seen[name] = "answered"; } catch (e) { seen[name] = `${e.name}: ${e.message}`; }
    };
    const cycle = {};
    cycle.cycle = cycle;
    let deep = 1;
    for (let i = 0; i < 100; i++) deep = [deep];
    await fails("thrown", () => stub.boom());
    await fails("missing", () => stub.nope());
    await fails("field", () => stub.field());
    await fails("handler", () => stub.alarm());
    await fails("fn", () => stub.echo(() => 1));
    await fails("stream", () => stub.echo(new ReadableStream()));
    await fails("stubArg", () => stub.echo(stub));
    await fails("instance", () => stub.echo(new (class Thing {})()));
    await fails("cycle", () => stub.echo(cycle));
    await fails("deep", () => stub.echo(deep));
    await fails("returned", () => stub.gives());
    // Under 32 MiB of UTF-16 units, which the shim counts, and over it in bytes, which the host does.
    const wide = () => "\u0800".repeat(12 * 1024 * 1024);
    await fails("wideArgument", () => stub.echo(wide()));
    await fails("wideResult", () => stub.wide());
    return Response.json(seen);
  },
};
export class Counter extends DurableObject {
  field = () => 1;
  echo(value) { return value; }
  add(a, b) { return a + b; }
  async boom() { throw new RangeError("kaboom"); }
  gives() { return () => 1; }
  wide() { return "\u0800".repeat(12 * 1024 * 1024); }
  alarm() {}
}
export class Plain { echo(value) { return value; } }
"#;

/// A stub's method calls under a real workerd (#192 / S-25): values arrive as sent, what cannot be sent is refused by
/// name, a thrown error reaches the caller, and an object takes no malformed arguments.
#[tokio::test]
async fn stubs_call_an_objects_methods() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwr-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let settings = Settings {
        // Room for the values over the size limit, which both isolates hold at once.
        limits: Some(bedrock_lib::deploy::Limits {
            memory_mb: 1024,
            ..Default::default()
        }),
        bindings: vec![Binding {
            name: "OBJ".into(),
            durable_object: "ns".into(),
            region: "eu".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(RPC_BUNDLE.as_bytes()),
            code: Bytes::from_static(RPC_BUNDLE.as_bytes()),
            settings: settings.clone(),
            compiled: None,
            secrets: Default::default(),
        }))
        .await
        .unwrap();
    let running = |target, namespace: &str, services: Arc<dyn Services>| Running {
        arrived: None,
        restart: None,
        revision: 0,
        owner: "tenant".into(),
        callers: Vec::new(),
        rpc: String::new(),
        sockets: None,
        attachments: Default::default(),
        loaded: loaded.clone(),
        target,
        host: Arc::new(Host {
            storage: None,
            settings: Arc::new(settings.clone()),
            deployment_id: "d".into(),
            record: Deployment {
                owner: "tenant".into(),
                ..Default::default()
            },
            services,
            worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
            alarm_written: false.into(),
            listing: Default::default(),
            object: (!namespace.is_empty()).then(|| (namespace.into(), String::new())),
        }),
    };
    let object = |class: &str| {
        let target = Target::Object {
            class: class.into(),
            id: format!("eu_{}", "a".repeat(26)),
            instance: 0,
            workflow: false,
        };
        running(target, "ns", Arc::new(Streamed::default()))
    };
    let services = Arc::new(Objects(tokio::sync::Mutex::new(object("Counter"))));
    let worker = running(Target::Worker, "", services.clone());
    let reply = worker
        .run(request("GET", "https://example.com/", ""), Vec::new())
        .await
        .unwrap();
    let seen: Json = serde_json::from_str(&text(&reply)).unwrap();
    assert_eq!(
        seen["scalars"],
        json!([
            "undefined:undefined",
            "object:null",
            "number:NaN",
            "-0",
            "number:-Infinity",
            "bigint:10",
            "string:s",
            "boolean:true"
        ]),
        "{seen}"
    );
    assert_eq!(seen["awaited"], true, "{seen}");
    assert_eq!(seen["date"], 5, "{seen}");
    assert_eq!(seen["map"], json!([[{ "k": 1 }, [2]]]), "{seen}");
    assert_eq!(
        seen["bytes"],
        json!([
            ["Uint8Array", 2],
            ["Float16Array", 2],
            ["Float64Array", 8],
            ["ArrayBuffer", 1]
        ]),
        "{seen}"
    );
    assert_eq!(seen["own"], json!(["__proto__", "o"]), "{seen}");
    assert_eq!(seen["tag"], json!(["u"]), "{seen}");
    assert_eq!(seen["polluted"], false, "{seen}");
    assert_eq!(seen["two"], 2, "{seen}");
    assert_eq!(seen["thrown"], "RangeError: kaboom", "{seen}");
    for (name, says) in [
        ("missing", "no method \"nope\""),
        ("field", "no method \"field\""),
        ("handler", "no method \"alarm\""),
        ("fn", "DataCloneError: a function"),
        ("stream", "DataCloneError: an instance of ReadableStream"),
        ("stubArg", "DataCloneError: an instance of Id"),
        ("instance", "DataCloneError: an instance of Thing"),
        ("cycle", "DataCloneError: a cycle"),
        ("deep", "DataCloneError: a method call nests"),
        ("returned", "DataCloneError: a function"),
        (
            "wideArgument",
            "DataCloneError: a method call carries at most",
        ),
        (
            "wideResult",
            "DataCloneError: a method call carries at most",
        ),
    ] {
        assert!(
            seen[name].as_str().unwrap().contains(says),
            "{name}: {seen}"
        );
    }

    // What another isolate's code could send in the shim's place.
    let nested = "[\"a\",[".repeat(100) + &"]]".repeat(100);
    for (class, payload, says) in [
        ("Counter", r#"["z"]"#, "not a method call's encoding"),
        ("Counter", r#"{"a":1}"#, "not a method call's encoding"),
        ("Counter", "1", "not a method call's arguments"),
        ("Counter", &nested, "nests at most"),
        ("Plain", r#"["a",[1]]"#, "does not extend DurableObject"),
    ] {
        let mut object = object(class);
        let request = pb::InvokeRequest {
            owner: "tenant".into(),
            rpc: "echo".into(),
            ..Default::default()
        };
        object.arrived(bedrock_lib::monotonic_now(), &request);
        let reply = object.invoke(payload.as_bytes().to_vec()).await.unwrap();
        let reply = text(&<pb::HttpResponse as prost::Message>::decode(reply.as_slice()).unwrap());
        assert!(reply.contains(says), "{payload}: {reply}");
    }

    drop((worker, services, loaded, sandbox));
    let _ = std::fs::remove_dir_all(dir);
}

/// The host's `ASSETS` streaming under a real workerd: an asset over a call's budget arrives intact, unread bodies are
/// bounded and go with their call, and a body whose read fails never looks complete.
#[tokio::test]
async fn assets_stream_through_workerd() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bws-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let settings = Settings {
        bindings: vec![Binding {
            name: "ASSETS".into(),
            assets: true,
            ..Default::default()
        }],
        // A response up to the message size limit is held in the process (S-26).
        limits: Some(Limits {
            memory_mb: 1024,
            ..Default::default()
        }),
        ..Default::default()
    };
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(ASSET_BUNDLE.as_bytes()),
            code: Bytes::from_static(ASSET_BUNDLE.as_bytes()),
            settings: settings.clone(),
            compiled: None,
            secrets: Default::default(),
        }))
        .await
        .unwrap();
    let services = Arc::new(Streamed::default());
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
            settings: Arc::new(settings),
            deployment_id: "d".into(),
            record: Deployment::default(),
            services: services.clone(),
            worker_assets: Semaphore::new(WORKER_ASSET_BUDGET as usize).into(),
            alarm_written: false.into(),
            listing: Default::default(),
            object: None,
        }),
    };
    let get = async |path: &str| {
        let url = format!("https://example.com/{path}");
        tokio::time::timeout(
            Duration::from_secs(60),
            running.run(request("GET", &url, ""), Vec::new()),
        )
        .await
        .expect("an answer")
    };
    let json =
        async |path: &str| serde_json::from_slice::<Json>(&get(path).await.unwrap().body).unwrap();
    let freed = async || {
        for _ in 0..500 {
            if services.live.load(Ordering::SeqCst) == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("bodies outlive their call: {:?}", services.live);
    };

    assert_eq!(json("read").await, json!({ "length": BIG, "intact": true }));
    freed().await;

    services.pieces.store(0, Ordering::SeqCst);
    let unread = json("unread").await;
    assert_eq!(
        (&unread["opened"], &unread["again"]),
        (&json!(64), &json!(true))
    );
    assert!(
        unread["refused"]
            .as_str()
            .unwrap()
            .contains("too many unread assets"),
        "{unread}"
    );
    freed().await;
    // Backpressure: what nobody reads is not fetched.
    let pieces = services.pieces.load(Ordering::SeqCst);
    assert!(pieces < 65 * 8, "{pieces} pieces");

    assert_eq!(json("lingering").await, json!(4));
    freed().await;

    let broken = json("broken").await;
    assert_eq!(broken["whole"], "failed");
    assert_eq!(broken["pieces"]["failed"], true, "{broken}");
    // Passed through or wrapped anew as the response, a failed read fails the call.
    for path in ["through-broken", "rewrapped-broken", "piped-broken"] {
        assert!(get(path).await.is_err(), "{path}");
    }
    freed().await;

    let error = get("through-huge").await.unwrap_err().to_string();
    assert!(
        error.contains("the response exceeds the 256 MiB size limit"),
        "{error}"
    );
    // Without the asset's length, reading still stops at the limit.
    services.pieces.store(0, Ordering::SeqCst);
    let error = get("rewrapped-huge").await.unwrap_err().to_string();
    assert!(
        error.contains("the response exceeds the 256 MiB size limit"),
        "{error}"
    );
    let pieces = services.pieces.load(Ordering::SeqCst);
    assert!(pieces < 280, "{pieces} pieces");
    // A body already read, or not of bytes, is an error, not an empty or converted response.
    for path in ["used", "text-chunks"] {
        assert!(get(path).await.is_err(), "{path}");
    }
    // Another body under a huge asset's headers is judged by its own bytes.
    assert_eq!(get("huge-headers").await.unwrap().body, b"part");
    freed().await;

    drop(running);
    drop(sandbox);
    let _ = std::fs::remove_dir_all(dir);
}

const LIMIT_BUNDLE: &str = r#"
import { waitUntil } from "cloudflare:workers";
const kept = [];
export default {
  async fetch(request) {
    const [, kind] = new URL(request.url).pathname.split("/");
    if (kind === "spin") for (;;) {}
    if (kind === "yield") {
      for (const end = Date.now() + 2000; Date.now() < end; await new Promise((r) => setTimeout(r, 0))) {
        for (const slice = Date.now() + 20; Date.now() < slice; ) {}
      }
    }
    if (kind === "leave") waitUntil((async () => {
      for (;; await new Promise((r) => setTimeout(r, 0))) for (const slice = Date.now() + 20; Date.now() < slice; ) {}
    })());
    if (kind === "sleep") await new Promise((r) => setTimeout(r, 3000));
    if (kind === "hang") await new Promise(() => {});
    if (kind === "buffers") for (;;) kept.push(new Uint8Array(1 << 20).fill(1));
    if (kind === "wasm") for (const m = new WebAssembly.Memory({ initial: 1 }); ; ) {
      m.grow(16);
      new Uint8Array(m.buffer).fill(1, m.buffer.byteLength - (1 << 20));
    }
    if (kind === "heap") for (;;) kept.push(new Array(1 << 17).fill(1.5));
    if (kind === "churn") {
      // Bodies read and dropped, between yields and not: 2 GiB of garbage each.
      for (let i = 0; i < 1024; i++) {
        await new Response(new Uint8Array(4 << 20)).arrayBuffer();
        if (i >= 512) await new Promise((r) => setTimeout(r, 0));
      }
    }
    return new Response("ok");
  },
};
"#;

/// A stalled process whose queue is full refuses the ping: that is no answer, so it is killed all the same.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_refused_ping_does_not_hide_a_stall() {
    let dir = std::env::temp_dir().join(format!("bwp-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("worker.sock"), "").unwrap();
    let spinning = Command::new("sh")
        .args(["-c", "while :; do :; done"])
        .spawn()
        .unwrap();
    let pid = spinning.id();
    let child = Arc::new(Mutex::new(Some(spinning)));
    let stopped = Arc::default();
    let watch = watchdog(
        pid,
        child.clone(),
        Arc::clone(&stopped),
        dir.clone(),
        Arc::default(),
        Arc::default(),
        1 << 20,
        Duration::from_millis(300),
    );
    let ended = tokio::time::timeout(Duration::from_secs(20), watch).await;
    let mut child = child.lock().unwrap().take().unwrap();
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(dir);
    assert!(ended.is_ok(), "never killed");
    assert_eq!(stopped.get(), Some(&Limit::Cpu));
}

/// What workerd cannot start is the deployment's failure, in workerd's own words (#303); a workerd that is killed, or is
/// not there, says nothing about the deployment.
#[tokio::test]
async fn a_bundle_workerd_cannot_start_is_told_from_a_host_that_cannot_run_it() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwx-{}", std::process::id()));
    let sandbox = |binary| {
        Workerd::new(WorkerdConfig {
            binary,
            dir: dir.clone(),
            compatibility_date: "2025-09-01".into(),
        })
    };
    let failure = async |sandbox: Workerd, code: &'static str, date: &str| {
        let bundle = Bundle {
            hash: Hash::of(code.as_bytes()),
            code: Bytes::from_static(code.as_bytes()),
            settings: Settings {
                compatibility_date: date.into(),
                ..Default::default()
            },
            compiled: None,
            secrets: Default::default(),
        };
        sandbox.launch(Arc::new(bundle)).await.err()
    };
    const EMPTY: &str = "export default {}";
    let boom = "console.log('hi'); throw new Error('boom at startup'); export default {}";
    let real = || sandbox(binary.clone());
    let started = failure(real(), EMPTY, "").await;
    assert!(started.is_none(), "{started:?}");
    for (code, date, reason) in [
        (boom, "", "boom at startup"),
        ("await new Promise(() => {});", "", "unsettled"),
        (EMPTY, "2099-01-01", "newest date supported"),
    ] {
        match failure(real(), code, date).await {
            Some(Error::Start(log)) => assert!(log.contains(reason), "{log}"),
            other => panic!("{code} at {date:?}: {other:?}"),
        }
    }
    let missing = failure(sandbox(dir.join("none")), EMPTY, "").await;
    assert!(matches!(missing, Some(Error::Handler(_))), "{missing:?}");
    // Also when it has warned about the bundle's service before.
    let killed = dir.join("killed");
    let script = "printf '#!/bin/sh\\necho \"service main: a warning\"\\nkill -9 $$\\n' > \"$0\" && chmod 700 \"$0\"";
    let written = Command::new("sh")
        .args(["-c", script])
        .arg(&killed)
        .status();
    assert!(written.unwrap().success());
    let killed = failure(sandbox(killed), EMPTY, "").await;
    assert!(matches!(killed, Some(Error::Handler(_))), "{killed:?}");
    let _ = std::fs::remove_dir_all(dir);
}

/// V8's message when the backstop refuses it memory is a memory limit stop, not a failure to start.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn an_allocation_v8_cannot_make_is_the_memory_limit() {
    let dir = std::env::temp_dir().join(format!("bwm-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let binary = dir.join("fake");
    // Written by another process, so none forked by this one can hold it open for writing.
    let script = "printf '#!/bin/sh\\necho \"# Fatal JavaScript out of memory: MemoryChunk allocation failed\"\\nexit 1\\n' \
                  > \"$0\" && chmod 700 \"$0\"";
    let written = Command::new("sh")
        .args(["-c", script])
        .arg(&binary)
        .status()
        .unwrap();
    assert!(written.success());
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let launched = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(b""),
            code: Bytes::new(),
            settings: Settings::default(),
            compiled: None,
            secrets: Default::default(),
        }))
        .await;
    let _ = std::fs::remove_dir_all(dir);
    match launched {
        Err(Error::Limit(Limit::Memory)) => {}
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("launched"),
    }
}

/// A real workerd under the host's watchdog (S-26): a stall, or memory past the limit, kills the process with every
/// call in it, and no other; code that yields, and garbage, are left alone.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn limits_kill_the_process_that_passes_them() {
    // Shows why a process died, when an assertion below fails.
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwl-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let launch = async |code: &'static str, memory_mb, cpu_stall_ms| {
        sandbox
            .launch(Arc::new(Bundle {
                hash: Hash::of(code.as_bytes()),
                code: Bytes::from_static(code.as_bytes()),
                settings: Settings {
                    limits: Some(Limits {
                        cpu_stall_ms,
                        memory_mb,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                compiled: None,
                secrets: Default::default(),
            }))
            .await
    };
    let call = async |loaded: &Arc<dyn Loaded>, path: &str| {
        let url = format!("https://example.com/{path}");
        let host = Arc::new(Memory::default());
        loaded
            .call(&Target::Worker, request("GET", &url, ""), host)
            .await
    };

    let other = launch(LIMIT_BUNDLE, 64, 500).await.unwrap();
    let loaded = launch(LIMIT_BUNDLE, 64, 500).await.unwrap();
    assert_eq!(text(&call(&loaded, "yield").await.unwrap()), "ok");
    // Nor is the bundle blamed when its host is held up, longer than the limits, with an answered ping still unread.
    let held_up = async {
        tokio::time::sleep(Duration::from_millis(250)).await;
        std::thread::sleep(Duration::from_millis(2500));
    };
    let (yielded, ()) = tokio::join!(call(&loaded, "yield"), held_up);
    assert_eq!(text(&yielded.unwrap()), "ok");
    tokio::time::sleep(3 * WATCH).await;
    assert_eq!(loaded.limit_hit().await, None);
    // Not a limit: workerd answers a promise nothing can settle.
    let hung = call(&loaded, "hang").await;
    assert!(
        hung.as_ref().map_or(true, |r| r.status == 500),
        "a hung promise answered {hung:?}"
    );
    assert_eq!(loaded.limit_hit().await, None);
    let (sibling, spun) = tokio::join!(call(&loaded, "sleep"), call(&loaded, "spin"));
    assert!(sibling.is_err() && spun.is_err(), "{sibling:?} {spun:?}");
    assert_eq!(loaded.limit_hit().await, Some(Limit::Cpu));
    assert!(!loaded.alive());

    // workerd's own `waitUntil` outlives the event, and yields: nothing waits for it and no ping fails.
    let left = launch(LIMIT_BUNDLE, 64, 0).await.unwrap();
    assert_eq!(text(&call(&left, "leave").await.unwrap()), "ok");
    for _ in 0..100 {
        if !left.alive() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(left.limit_hit().await, Some(Limit::Cpu));
    // The shortest stall limit still lets a bundle start.
    drop(launch(LIMIT_BUNDLE, 64, 50).await.unwrap());

    for path in ["buffers", "wasm", "heap"] {
        let loaded = launch(LIMIT_BUNDLE, 64, 500).await.unwrap();
        let answer = call(&loaded, path).await;
        assert!(answer.is_err(), "{path}: {answer:?}");
        assert_eq!(loaded.limit_hit().await, Some(Limit::Memory), "{path}");
    }
    const AT_LOAD: &str =
        "const kept = []; for (;;) kept.push(new Uint8Array(1 << 20).fill(1)); export default {};";
    assert!(matches!(
        launch("for (;;) {}", 64, 500).await,
        Err(Error::Limit(Limit::Cpu))
    ));
    // Killed by the watchdog, and by V8 itself at its heap cap.
    const HEAP_AT_LOAD: &str =
        "const kept = []; for (;;) kept.push(new Array(1 << 17).fill(1.5)); export default {};";
    for (code, cpu_stall_ms) in [(AT_LOAD, 500), (HEAP_AT_LOAD, 0)] {
        match launch(code, 64, cpu_stall_ms).await {
            Err(Error::Limit(Limit::Memory)) => {}
            Err(other) => panic!("loading over the limit: {other}"),
            Ok(_) => panic!("loaded over the limit"),
        }
    }
    // Several starts: the backstop must not depend on how far a process was when it first listened.
    for memory_mb in [64, 64, 64, 64, 256] {
        // Half of the churn never yields: the default stall limit, not this test's short one.
        let loaded = launch(LIMIT_BUNDLE, memory_mb, 0).await.unwrap();
        let answer = call(&loaded, "churn").await;
        assert!(answer.is_ok(), "{memory_mb} MiB: {answer:?}");
        assert_eq!(loaded.limit_hit().await, None);
    }
    assert_eq!(text(&call(&other, "ok").await.unwrap()), "ok");

    drop((other, loaded));
    drop(sandbox);
    let _ = std::fs::remove_dir_all(dir);
}

/// Answers `getWebSockets` with one socket and keeps the effects of each event.
#[derive(Default)]
struct SocketHost(Mutex<Vec<String>>);

#[async_trait]
impl HostChannel for SocketHost {
    async fn handle(&self, op: HostOp, _: Bytes) -> Result<HostReply, Error> {
        Ok(HostReply::Json(match op {
            HostOp::WebSockets => json!([["b", "[\"o\",[[\"n\",7]]]", ["red", "big"]]]),
            HostOp::SocketEffects { effects, .. } if format!("{effects:?}").contains("refused") => {
                return Err(Error::Handler("socket event output limit".into()));
            }
            HostOp::SocketEffects {
                effects, accept, ..
            } => {
                let accept = accept.map_or(String::new(), |tags| format!("{tags:?} "));
                self.0.lock().unwrap().push(format!("{accept}{effects:?}"));
                Json::Null
            }
            // The object the Worker's stub reaches: it accepts at `/ws`.
            HostOp::Fetch { url, headers, .. } => {
                let upgrade = headers.contains(&("upgrade".into(), "websocket".into()));
                let status = if url.ends_with("/ws") && upgrade {
                    101
                } else {
                    200
                };
                return Ok(HostReply::Response(pb::HttpResponse {
                    status,
                    headers: vec![pb::Header {
                        name: "x-object".into(),
                        value: "1".into(),
                    }],
                    ..Default::default()
                }));
            }
            op => panic!("{op:?}"),
        }))
    }
}

const SOCKET_BUNDLE: &str = r#"
import { DurableObject } from "cloudflare:workers";
export class Room extends DurableObject {
  seen = new Map();
  async webSocketMessage(ws, message) {
    if (typeof message !== "string") return ws.send(new Uint8Array(message).reverse());
    if (message === "tags") return ws.send(this.ctx.getTags(ws).join());
    if (message === "throw") { ws.close(); throw new Error("boom"); }
    if (message === "undo") { ws.serializeAttachment("changed"); throw new Error("boom"); }
    if (message === "all") {
      for (const other of await this.ctx.getWebSockets()) other.send(JSON.stringify(other.deserializeAttachment()));
      return;
    }
    if (message === "values") {
      const value = { at: new Date(5), map: new Map([[1, undefined]]), nan: NaN, bytes: new Uint8Array([1, 2]) };
      ws.serializeAttachment(value);
      const back = ws.deserializeAttachment();
      const same = back.at.getTime() === 5 && back.map.has(1) && Number.isNaN(back.nan) && back.bytes[1] === 2;
      let refused = 0;
      for (const bad of [() => {}, new (class Named {})(), "x".repeat(2048)]) {
        try { ws.serializeAttachment(bad); } catch { refused++; }
      }
      return ws.send(`${same} ${refused}`);
    }
    if (message === "bye") {
      ws.close(4000, "done");
      ws.close(4000, "twice");
      try { ws.send("late"); } catch (e) { this.late = e instanceof TypeError; }
      return;
    }
    this.seen.set(ws, (this.seen.get(ws) ?? 0) + 1);
    const before = ws.deserializeAttachment();
    ws.serializeAttachment({ name: message });
    ws.send(`${JSON.stringify(before)} ${this.seen.get(ws)} ${this.late}`);
  }
  async tell(text) {
    for (const ws of await this.ctx.getWebSockets()) ws.send(text);
  }
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === "/") { await this.tell("fetch"); return new Response(); }
    const [client, server] = Object.values(new WebSocketPair());
    const tries = [];
    const refused = (act) => { try { act(); tries.push("done"); } catch (e) { tries.push(e.constructor.name); } };
    if (path === "/refused") {
      refused(() => server.accept());
      refused(() => this.ctx.acceptWebSocket({}));
      refused(() => this.ctx.acceptWebSocket(server, Array(11).fill("t")));
      refused(() => this.ctx.acceptWebSocket(server, ["t".repeat(257)]));
      if (request.headers.get("upgrade") !== "websocket") refused(() => this.ctx.acceptWebSocket(server));
      return new Response(tries.join());
    }
    this.ctx.acceptWebSocket(server, ["red", "red", "new"]);
    if (path === "/other") return new Response("no socket");
    if (path === "/throw") throw new Error("after it accepted");
    server.serializeAttachment({ name: "new" });
    server.send(this.ctx.getTags(server).join());
    refused(() => this.ctx.acceptWebSocket(new WebSocketPair()[1]));
    for (const tag of ["red", "big", "none"]) server.send(`${tag} ${(await this.ctx.getWebSockets(tag)).length}`);
    server.send(`${tries} ${(await this.ctx.getWebSockets()).length} ${server.readyState}`);
    return new Response(null, { status: 101, webSocket: client, headers: { "x-room": "1", connection: "x-hop", "x-hop": "1" } });
  }
  async alarm() { await this.tell("alarm"); }
  async webSocketClose(ws, code, reason, wasClean) {
    ws.close(code, reason);
    for (const other of await this.ctx.getWebSockets()) {
      other.send(`${JSON.stringify(ws.deserializeAttachment())} ${code} ${reason} ${wasClean}`);
    }
  }
  async webSocketError(ws, error) {
    for (const other of await this.ctx.getWebSockets()) other.send(`${error instanceof Error}`);
  }
}
export class Silent extends DurableObject {}
export default {
  async fetch(request, env) {
    const answer = await env.ROOM.get(env.ROOM.idFromName("r")).fetch(request);
    // A Worker may wrap the answer, as long as it keeps the socket.
    if (!answer.webSocket) return new Response(`${answer.status}`);
    if (request.headers.get("x-own")) return new Response(null, { status: 101, webSocket: new WebSocketPair()[0] });
    return new Response(null, { status: 101, webSocket: answer.webSocket, headers: { ...Object.fromEntries(answer.headers), "x-worker": "1" } });
  },
};
"#;

/// The three WebSocket handlers through the shim (#190 / S-23): text and binary, effects in order, one socket object per
/// wake, attachments, a close inside `webSocketClose`, and nothing sent by a handler that throws.
#[tokio::test]
async fn socket_handlers_run_through_workerd() {
    use pb::socket_event::Kind;
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwh-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(SOCKET_BUNDLE.as_bytes()),
            code: Bytes::from_static(SOCKET_BUNDLE.as_bytes()),
            settings: Settings {
                bindings: vec![Binding {
                    name: "ROOM".into(),
                    durable_object: "ns".into(),
                    region: "eu".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            compiled: None,
            secrets: Default::default(),
        }))
        .await
        .unwrap();
    let host = Arc::new(SocketHost::default());
    let send = async |class: &str, id: &str, kind: Kind, data: &[u8], text: bool| {
        let target = Target::Object {
            class: class.into(),
            id: "o".into(),
            instance: 0,
            workflow: false,
        };
        let event = pb::SocketEvent {
            connection: Some(pb::SocketConnection {
                id: id.into(),
                gateway: None,
                tags: vec!["mine".into()],
            }),
            kind: kind as i32,
            frame: (kind == Kind::Message).then(|| pb::SocketFrame {
                data: data.to_vec(),
                text,
            }),
            close: (kind == Kind::Close).then(|| pb::SocketClose {
                code: 1001,
                reason: "gone".into(),
            }),
            // The largest attachment, whose characters all take an escape in the header that carries it.
            attachment: match id {
                "large" => format!("\"{}\"", "é".repeat(1023)).into_bytes(),
                _ => b"\"old\"".to_vec(),
            },
        };
        let ran = loaded
            .call(&target, Call::Socket(Box::new(event)), host.clone())
            .await;
        (
            ran.map(|_| ()),
            std::mem::take(&mut *host.0.lock().unwrap()),
        )
    };
    let message = async |text: &str| {
        let (ran, effects) = send("Room", "a", Kind::Message, text.as_bytes(), true).await;
        ran.unwrap();
        effects
    };

    assert_eq!(
        message("ann").await,
        [
            r#"[("a", Attachment("[\"o\",[[\"name\",\"ann\"]]]")), ("a", Text("\"old\" 1 undefined"))]"#
        ]
    );
    // The same socket object, whose own attachment is newer than the one the event brings.
    assert_eq!(
        message("bob").await,
        [
            r#"[("a", Attachment("[\"o\",[[\"name\",\"bob\"]]]")), ("a", Text("{\"name\":\"ann\"} 2 undefined"))]"#
        ]
    );
    let (ran, effects) = send("Room", "a", Kind::Message, &[1, 0, 255], false).await;
    ran.unwrap();
    assert_eq!(effects, [r#"[("a", Blob([255, 0, 1]))]"#]);
    assert_eq!(message("all").await, [r#"[("b", Text("{\"n\":7}"))]"#]);
    let (ran, effects) = send("Room", "a", Kind::Message, b"throw", true).await;
    assert!(
        matches!(ran, Err(Error::Handler(ref e)) if e.contains("boom")),
        "{ran:?}"
    );
    assert!(effects.is_empty(), "{effects:?}");
    // So does one whose effects the host refuses.
    let (ran, effects) = send("Room", "a", Kind::Message, b"refused", true).await;
    assert!(
        matches!(ran, Err(Error::Handler(ref e)) if e.contains("output limit")),
        "{ran:?}"
    );
    assert!(effects.is_empty(), "{effects:?}");
    // What they did to the socket is undone, and it is the same object: it is open, with the attachment from before.
    assert_eq!(
        message("bob").await,
        [
            r#"[("a", Attachment("[\"o\",[[\"name\",\"bob\"]]]")), ("a", Text("{\"name\":\"bob\"} 4 undefined"))]"#
        ]
    );

    let (ran, effects) = send("Room", "a", Kind::Close, b"", false).await;
    ran.unwrap();
    assert_eq!(
        effects,
        [r#"[("b", Text("{\"name\":\"bob\"} 1001 gone true"))]"#]
    );
    // This wake never saw `c`: its attachment is the event's.
    let (ran, effects) = send("Room", "c", Kind::Close, b"", false).await;
    ran.unwrap();
    assert_eq!(effects, [r#"[("b", Text("\"old\" 1001 gone true"))]"#]);
    // Also for one whose client never got its 101.
    for kind in [Kind::Error, Kind::Abandoned] {
        let (ran, effects) = send("Room", "d", kind, b"", false).await;
        ran.unwrap();
        assert_eq!(effects, [r#"[("b", Text("true"))]"#]);
    }
    assert_eq!(message("tags").await, [r#"[("a", Text("mine"))]"#]);

    // `a` again is a new object; its close goes out once, and a send after it is refused.
    assert_eq!(
        message("bye").await,
        [r#"[("a", Close { code: 4000, reason: "done" })]"#]
    );
    // A failed event's attachment is undone on a closed socket too.
    let (ran, effects) = send("Room", "a", Kind::Message, b"undo", true).await;
    assert!(
        matches!(ran, Err(Error::Handler(ref e)) if e.contains("boom")),
        "{ran:?}"
    );
    assert!(effects.is_empty(), "{effects:?}");
    let (ran, effects) = send("Room", "a", Kind::Close, b"", false).await;
    ran.unwrap();
    assert_eq!(effects, [r#"[("b", Text("\"old\" 1001 gone true"))]"#]);
    let (ran, effects) = send("Room", "e", Kind::Message, b"x", true).await;
    ran.unwrap();
    assert!(effects[0].ends_with(r#"1 true"))]"#), "{effects:?}");

    // Every other event reaches the sockets the same way.
    let rpc = Call::Rpc {
        method: "tell".into(),
        args: br#"["a",["rpc"]]"#.to_vec(),
    };
    let calls = [
        ("fetch", request("GET", "https://do/", "")),
        ("alarm", Call::Alarm(1)),
        ("rpc", rpc),
    ];
    for (name, call) in calls {
        let target = Target::Object {
            class: "Room".into(),
            id: "o".into(),
            instance: 0,
            workflow: false,
        };
        loaded.call(&target, call, host.clone()).await.unwrap();
        let effects = std::mem::take(&mut *host.0.lock().unwrap());
        assert_eq!(effects, [format!(r#"[("b", Text("{name}"))]"#)]);
    }

    // A client's WebSocket (#267): what the accepting event sent, attached and tagged goes out as one last op, and the
    // answer is a 101. It is an object's socket only then.
    let upgrade = async |target: &Target, path: &str, id: Option<&str>| {
        let Call::Fetch(mut request) = request("GET", &format!("https://do{path}"), "") else {
            unreachable!()
        };
        request.socket = id.map(|id| {
            Box::new(pb::SocketConnection {
                id: id.into(),
                ..Default::default()
            })
        });
        let ran = loaded
            .call(target, Call::Fetch(request), host.clone())
            .await;
        (ran, std::mem::take(&mut *host.0.lock().unwrap()))
    };
    let room = Target::Object {
        class: "Room".into(),
        id: "o".into(),
        instance: 0,
        workflow: false,
    };
    let (ran, effects) = upgrade(&room, "/ws", Some("new")).await;
    let response = ran.unwrap();
    assert_eq!(response.status, 101);
    let names: Vec<_> = response.headers.iter().map(|h| &h.name[..]).collect();
    assert!(
        names.contains(&"x-room") && !names.contains(&UPGRADED) && !names.contains(&"x-hop"),
        "{names:?}"
    );
    assert_eq!(
        effects,
        [
            r#"["red", "new"] [("new", Attachment("[\"o\",[[\"name\",\"new\"]]]")), ("new", Text("red,new")), ("new", Text("red 2")), ("new", Text("big 1")), ("new", Text("none 0")), ("new", Text("Error 2 1"))]"#
        ]
    );
    let (ran, effects) = send("Room", "new", Kind::Message, b"tags", true).await;
    ran.unwrap();
    assert_eq!(effects, [r#"[("new", Text("red,new"))]"#]);
    // Another answer, or a failure, accepts nothing.
    let (ran, effects) = upgrade(&room, "/other", Some("other")).await;
    assert_eq!(ran.unwrap().status, 200);
    assert!(effects.is_empty(), "{effects:?}");
    let (ran, effects) = upgrade(&room, "/throw", Some("thrown")).await;
    assert!(matches!(ran, Err(Error::Handler(_))), "{ran:?}");
    assert!(effects.is_empty(), "{effects:?}");
    for (id, expected) in [
        (Some("refused"), "Error,TypeError,TypeError,TypeError"),
        (None, "Error,TypeError,Error,Error,Error"),
    ] {
        let (ran, _) = upgrade(&room, "/refused", id).await;
        assert_eq!(String::from_utf8(ran.unwrap().body).unwrap(), expected);
    }
    // A Worker passes the object's 101 on with headers of its own, or sees that there is none.
    let (ran, _) = upgrade(&Target::Worker, "/ws", Some("stub")).await;
    let response = ran.unwrap();
    assert_eq!(response.status, 101);
    let names: Vec<_> = response.headers.iter().map(|h| &h.name[..]).collect();
    assert!(
        names.contains(&"x-object") && names.contains(&"x-worker"),
        "{names:?}"
    );
    // Not with a socket of its own.
    let Call::Fetch(mut own) = request("GET", "https://do/ws", "") else {
        unreachable!()
    };
    own.headers.push(pb::Header {
        name: "x-own".into(),
        value: "1".into(),
    });
    own.socket = Some(Box::new(pb::SocketConnection {
        id: "own".into(),
        ..Default::default()
    }));
    let ran = loaded
        .call(&Target::Worker, Call::Fetch(own), host.clone())
        .await;
    assert!(
        matches!(ran, Err(Error::Handler(ref e)) if e.contains("a 101 answer needs")),
        "{ran:?}"
    );
    for (path, id) in [("/ws", None), ("/plain", Some("stub"))] {
        let (ran, _) = upgrade(&Target::Worker, path, id).await;
        let response = ran.unwrap();
        assert_eq!((response.status, &response.body[..]), (200, &b"200"[..]));
    }

    let (ran, effects) = send("Room", "large", Kind::Message, b"x", true).await;
    ran.unwrap();
    assert!(effects[0].contains(&"é".repeat(1023)), "{effects:?}");

    // An attachment keeps what JSON would change, and refuses what it cannot hold.
    let (ran, effects) = send("Room", "f", Kind::Message, b"values", true).await;
    ran.unwrap();
    assert!(effects[0].ends_with(r#"Text("true 3"))]"#), "{effects:?}");

    for kind in [Kind::Message, Kind::Close, Kind::Error] {
        let (ran, effects) = send("Silent", "a", kind, b"x", true).await;
        ran.unwrap();
        assert!(effects.is_empty());
    }
    drop(loaded);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn config_embeds_ram_only_settings_fd() {
    let rendered = config(Path::new("/tmp/b1-0"), "2025-09-01", 128);
    assert!(
        rendered.contains(&format!(
            r#"(name = "BEDROCK", json = embed "/{SETTINGS_FD}"),"#
        )),
        "{rendered}"
    );
    assert!(!rendered.contains("settings.json"), "{rendered}");
}

#[test]
fn settings_fd_is_rewound_and_scrubbed_on_drop() {
    use std::io::{Read, Seek, SeekFrom};
    use std::os::fd::FromRawFd;

    let payload = b"{\"vars\":{\"API_TOKEN\":\"super-secret-ram-only-token-9f8e7d\"}}";
    let settings_fd = SettingsFd::new(payload).unwrap();
    // SAFETY: `settings_fd` owns a valid open descriptor; `dup` returns a new owned fd or -1.
    let dup_fd = unsafe { libc::dup(settings_fd.as_raw_fd()) };
    assert!(
        dup_fd >= 0,
        "dup failed: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: `dup_fd` is a newly created, open, exclusively owned descriptor returned by `dup`.
    let mut probe = unsafe { std::fs::File::from_raw_fd(dup_fd) };

    // `SettingsFd::new` leaves the descriptor rewound to offset 0.
    let mut read_back = Vec::new();
    probe.read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, payload);

    // Dropping `SettingsFd` scrubs the backing RAM object with zeros and truncates it.
    drop(settings_fd);
    probe.seek(SeekFrom::Start(0)).unwrap();
    let mut after = Vec::new();
    probe.read_to_end(&mut after).unwrap();
    if cfg!(target_os = "linux") {
        assert!(after.is_empty(), "expected truncated memfd, got {after:?}");
    } else {
        assert!(
            after.iter().all(|b| *b == 0),
            "expected scrubbed shm object, got {after:?}"
        );
    }
}

/// Recursively checks `root`: fails if any entry is named `settings.json` or any regular file contains any needle.
/// Returns `true` if `config.capnp` was seen anywhere under `root`.
fn assert_no_secrets_on_disk(root: &Path, needles: &[&[u8]]) -> bool {
    let mut saw_config = false;
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    for entry in entries {
        let entry = entry.unwrap();
        let path = entry.path();
        assert_ne!(
            entry.file_name(),
            "settings.json",
            "settings.json must never be written to disk: {}",
            path.display()
        );
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            saw_config |= assert_no_secrets_on_disk(&path, needles);
        } else if file_type.is_file() {
            if entry.file_name() == "config.capnp" {
                saw_config = true;
            }
            let bytes = std::fs::read(&path).unwrap();
            for needle in needles {
                assert!(
                    !bytes.windows(needle.len()).any(|window| window == *needle),
                    "secret bytes leaked into {}",
                    path.display()
                );
            }
        }
    }
    saw_config
}

const SECRETS_BUNDLE: &str = r#"
export default {
  async fetch(request, env) {
    return Response.json({
      plain: env.PLAIN,
      secret: env.API_TOKEN,
      overridden: env.SHARED,
    });
  },
};
"#;

/// Merged `vars` and decrypted `secrets` reach a real workerd through the RAM-only descriptor without ever writing
/// `settings.json` or secret bytes anywhere under `workerd.dir`.
#[tokio::test]
async fn secrets_reach_workerd_without_touching_disk() {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return;
    };
    let dir = std::env::temp_dir().join(format!("bwk-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let secret_value = "super-secret-ram-only-token-9f8e7d";
    let override_secret = "override-secret-ram-only-4c2b1a";
    let needles = [secret_value.as_bytes(), override_secret.as_bytes()];
    let settings = Settings {
        vars: [
            ("PLAIN".to_owned(), "visible-var".to_owned()),
            ("SHARED".to_owned(), "plain-value".to_owned()),
        ]
        .into(),
        ..Default::default()
    };
    let secrets = bedrock_lib::crypto::secrets::ResolvedSecrets::new(
        [
            ("API_TOKEN".to_owned(), secret_value.to_owned()),
            ("SHARED".to_owned(), override_secret.to_owned()),
        ]
        .into(),
    );
    let loaded = sandbox
        .launch(Arc::new(Bundle {
            hash: Hash::of(SECRETS_BUNDLE.as_bytes()),
            code: Bytes::from_static(SECRETS_BUNDLE.as_bytes()),
            settings,
            compiled: None,
            secrets,
        }))
        .await
        .unwrap();

    // While the Worker is running: bundle files exist, `settings.json` does not, and no file holds secret bytes.
    assert!(
        assert_no_secrets_on_disk(&dir, &needles),
        "expected active bundle config.capnp under {}",
        dir.display()
    );

    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/", ""),
            Arc::new(Memory::default()),
        )
        .await
        .unwrap();
    assert_eq!(reply.status, 200);
    assert_eq!(
        serde_json::from_slice::<Json>(&reply.body).unwrap(),
        json!({
            "plain": "visible-var",
            "secret": secret_value,
            "overridden": override_secret,
        })
    );

    assert!(assert_no_secrets_on_disk(&dir, &needles));

    drop(loaded);
    assert!(
        std::fs::read_dir(&dir).unwrap().next().is_none(),
        "a stopped bundle left its files"
    );
    assert!(!assert_no_secrets_on_disk(&dir, &needles));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn apply_clean_env_strips_host_kms_credentials() {
    let mut command = Command::new("/usr/bin/env");
    command.env("BEDROCK_CRYPTO__OPENBAO__EU__TOKEN", "secret-token-value");
    command.env("UNRELATED_HOST_SECRET", "do-not-inherit");
    apply_clean_env(&mut command);
    let output = command.output().expect("spawn /usr/bin/env");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("BEDROCK_CRYPTO__"), "leaked env: {stdout}");
    assert!(
        !stdout.contains("UNRELATED_HOST_SECRET"),
        "leaked env: {stdout}"
    );
    assert!(!stdout.contains("secret-token-value"));
}
