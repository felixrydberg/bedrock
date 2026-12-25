//! Workflows (#122 / S-14) in a real workerd. The host's storage survives a stopped event, and the next event runs in a new
//! instance of the object, as after a holder's death.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bedrock_lib::workflow::{RPC, Reply, Request};

use super::*;

const BUNDLE: &str = r#"
import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";
import { NonRetryableError } from "cloudflare:workflows";

export default {
  async fetch(request, env) {
    const seen = {};
    const path = new URL(request.url).pathname;
    const fails = async (name, call) => {
      try { await call(); seen[name] = "answered"; } catch (e) { seen[name] = e.message; }
    };
    if (path === "/control") {
      const i = await env.WF.create({ id: "one", params: new Date(5) });
      const after = [];
      for (const [name, ...args] of [["pause"], ["resume"], ["terminate"], ["restart"], ["sendEvent", { type: "x", payload: new Date(7) }]]) {
        await i[name](...args);
        after.push((await i.status()).status);
      }
      await fails("rollback", () => i.terminate({ rollback: true }));
      await fails("from", () => i.restart({ from: { name: "a" } }));
      await fails("type", () => i.sendEvent({ type: "a b" }));
      await i.terminate();
      await fails("ended", () => i.sendEvent({ type: "x" }));
      return Response.json({ after, ...seen });
    }
    if (path === "/batch") {
      const some = (result) => ({ created: result.created.map((i) => i.id), errors: result.errors });
      await env.WF.create({ id: "old" });
      await fails("both", () => env.WF.createBatch({ count: 1, instances: [] }));
      await fails("none", () => env.WF.createBatch({ count: 0 }));
      await fails("invalid", () => env.WF.createBatch({ instances: [{ id: "new" }, { id: "-" }] }));
      await fails("untouched", () => env.WF.get("new"));
      seen.batch = some(await env.WF.createBatch({ instances: [{ id: "new" }, { id: "new" }, { id: "f", params: () => 1 }, { id: "old" }] }));
      seen.array = (await env.WF.createBatch([{ id: "old" }, { id: "g", params: () => 1 }, { id: "a" }, { id: "a" }])).map((i) => i.id);
      seen.count = some(await env.WF.createBatch({ count: 3, params: 1 })).created.length;
      return Response.json(seen);
    }
    await fails("missing", () => env.WF.get("one"));
    const made = await env.WF.create({ id: "one", params: { n: 2, nap: 5000 } });
    seen.id = made.id;
    seen.queued = await made.status();
    await fails("twice", () => env.WF.create({ id: "one" }));
    await fails("name", () => env.WF.create({ id: "-" }));
    seen.got = (await env.WF.get("one")).id;
    return Response.json(seen);
  },
};

// Every run of a step leaves its own key.
const ran = (env, step) => env.KV.put(`${step}/${crypto.randomUUID()}`, "");
const instant = { retries: { limit: 2, delay: 0 } };

export class Main extends WorkflowEntrypoint {
  async run(event, step) {
    const first = await step.do("first", instant, async () => {
      await ran(this.env, "do:first:1");
      return { at: new Date(5), n: event.payload.n, pad: "x".repeat(5000) };
    });
    const pair = await Promise.all([
      step.do("pair", instant, async () => { await ran(this.env, "do:pair:1"); return 1n; }),
      step.do("pair", instant, async () => { await ran(this.env, "do:pair:2"); }),
    ]);
    await step.sleep("nap", event.payload.nap ?? 300);
    const third = await step.do("last", instant, async () => { await ran(this.env, "do:last:1"); return first.n + first.pad.length; });
    return { at: first.at.getTime(), pair: [typeof pair[0], typeof pair[1]], third, id: event.instanceId };
  }
}

// `Main` as a later deployment has it: "pair" and "nap" are gone, and "last" has another name.
export class Renamed extends WorkflowEntrypoint {
  async run(event, step) {
    const first = await step.do("first", async () => ran(this.env, "do:first:1"));
    return step.do("final", async () => { await ran(this.env, "do:final:1"); return first.n; });
  }
}

export class Failing extends WorkflowEntrypoint {
  async run(event, step) {
    const out = { attempts: [] };
    out.retried = await step.do("flaky", instant, async ({ attempt }) => {
      await ran(this.env, "flaky");
      if (attempt < 3) throw new Error("not yet");
      return attempt;
    });
    const fails = async (name, ...step) => {
      try { await step[0](); out[name] = "answered"; } catch (e) { out[name] = `${e.name}: ${e.message}`; }
    };
    await fails("exhausted", () => step.do("bad", instant, async () => { await ran(this.env, "bad"); throw new RangeError("no"); }));
    await fails("final", () => step.do("final", async () => { await ran(this.env, "final"); throw new NonRetryableError("never"); }));
    await fails("timeout", () => step.do("slow", { retries: { limit: 0, delay: 0 }, timeout: 50 }, () => new Promise(() => {})));
    await fails("large", () => step.do("large", { retries: { limit: 0, delay: 0 } }, async () => "x".repeat(2 << 20)));
    await step.do("named", { retries: { limit: 0 } }, () => { throw Object.assign(new Error(), { name: "N".repeat(5000) }); })
      .catch((e) => { out.named = e.name.length; });
    await fails("long", () => step.do("long", { timeout: "15 minutes" }, async () => 1));
    await fails("past", () => step.sleepUntil("past", new Date(5)));
    // The sleep that lost the race does not hold the instance.
    out.race = await Promise.race([step.sleep("day", "1 day"), step.do("quick", async () => "quick")]);
    await new Promise((done) => setTimeout(done, 200));
    await fails("nested", () => step.do("outer", () => step.do("quick", async () => "inner")));
    class Own extends Error {}
    await step.do("own", { retries: { limit: 0 } }, () => { throw new Own(); }).catch((e) => { out.own = e instanceof Own; });
    if (event.payload) throw new TypeError(JSON.stringify(out));
  }
}

// Reaches its step only after the time in which an event starts further ones.
export class Late extends WorkflowEntrypoint {
  async run(event, step) {
    await new Promise((done) => setTimeout(done, 10_500));
    return step.do("late", async () => "done");
  }
}

// Two last steps side by side, with room for one.
export class Full extends WorkflowEntrypoint {
  async run(event, step) {
    for (let i = 0; i < 1023; i++) await step.sleep(`${i}`, 0);
    const last = await Promise.allSettled([step.sleep("a", 0), step.sleep("b", 0)]);
    return last.map((step) => step.reason?.message ?? "slept").join();
  }
}

export class Plain extends DurableObject {
  alarm() {}
}

// Two events of one type, and none of another in time.
export class Waits extends WorkflowEntrypoint {
  async run(event, step) {
    const a = await step.waitForEvent("a", { type: "x" });
    await step.do("between", instant, () => ran(this.env, "do:between:1"));
    const b = await step.waitForEvent("b", { type: "x", timeout: "1 hour" });
    const c = await step.waitForEvent("c", { type: "y", timeout: "1 second" }).catch((e) => e.message);
    const bad = await step.waitForEvent("d", { type: "a b" }).catch((e) => e.name);
    return [a.payload, b.payload, a.type, a.timestamp instanceof Date, c, bad].join("|");
  }
}

// Its event ends outside a step, every time.
export class Stopped extends WorkflowEntrypoint {
  async run() { await new Promise(() => {}); }
}
"#;

/// An instance's storage, and where its event stops: after `left` ops, with that op done or not.
struct Actor {
    memory: Memory,
    /// A call that commits before the op with this number, counted from 0.
    meets: Option<(usize, Request)>,
    ops: AtomicUsize,
    /// The steps started when it did.
    started: Mutex<Option<Vec<String>>>,
    left: AtomicUsize,
    applied: bool,
    stopped: tokio::sync::Notify,
}

impl Actor {
    fn new(left: usize, applied: bool) -> Arc<Self> {
        Self::meeting(left, applied, None)
    }

    fn meeting(left: usize, applied: bool, meets: Option<(usize, Request)>) -> Arc<Self> {
        Arc::new(Self {
            memory: Memory::default(),
            meets,
            ops: 0.into(),
            started: Mutex::default(),
            left: left.into(),
            applied,
            stopped: Default::default(),
        })
    }

    /// Without the alarm of an ended instance's retention, days away (#294).
    fn alarm(&self) -> Option<u64> {
        (*self.memory.alarm.lock().unwrap()).filter(|at| *at < bedrock_lib::wall_ms() + 86_400_000)
    }

    /// A call as the instance's host runs it.
    fn call(&self, request: &Request) -> Reply {
        let now = bedrock_lib::wall_ms();
        (self.memory).workflow(|tx| crate::sandbox::workflow::call(tx, request, now))
    }

    fn create(&self, id: &str, params: &str) {
        let (id, params) = (id.into(), params.into());
        assert_eq!(
            self.call(&Request::Create {
                id,
                params,
                success_retention_ms: None,
                error_retention_ms: None,
            }),
            Reply::Done
        );
        // As if its add to the index was answered.
        let now = bedrock_lib::wall_ms();
        (self.memory).workflow(|tx| crate::sandbox::workflow::listed(tx, now));
    }

    /// The status, output and error.
    fn status(&self) -> String {
        match self.call(&Request::Status) {
            Reply::Status {
                status,
                output,
                error,
            } => format!(
                "{status:?} {} {}",
                output.unwrap_or_default(),
                error.unwrap_or_default()
            ),
            other => panic!("{other:?}"),
        }
    }

    /// How often each step ran.
    fn runs(&self) -> BTreeMap<String, usize> {
        let mut runs = BTreeMap::new();
        for key in self.memory.kv.lock().unwrap().keys() {
            *runs
                .entry(key.split_once('/').unwrap().0.to_owned())
                .or_default() += 1;
        }
        runs
    }

    /// The steps with a recorded result.
    fn recorded(&self) -> Vec<String> {
        self.steps("output IS NOT NULL")
    }

    fn steps(&self, which: &str) -> Vec<String> {
        let db = self.memory.db.lock().unwrap();
        let sql = format!("SELECT key FROM steps WHERE {which}");
        let mut statement = db.as_ref().unwrap().prepare(&sql).unwrap();
        let keys = statement.query_map([], |row| row.get(0)).unwrap();
        keys.map(Result::unwrap).collect()
    }
}

#[async_trait]
impl HostChannel for Actor {
    async fn handle(&self, op: HostOp, body: Bytes) -> Result<HostReply, Error> {
        let op_number = self.ops.fetch_add(1, Ordering::SeqCst);
        if let Some((at, request)) = &self.meets
            && *at == op_number
        {
            *self.started.lock().unwrap() = Some(self.steps("true"));
            self.call(request);
        }
        let stops = self.left.fetch_sub(1, Ordering::SeqCst) == 0;
        if stops {
            if self.applied {
                // Failed or not, nobody hears of it.
                let _ = self.memory.handle(op, body).await;
            }
            self.stopped.notify_one();
            return std::future::pending().await;
        }
        self.memory.handle(op, body).await
    }
}

/// The Worker's event: its workflow binding reaches `actor` as the first instance, and others by their IDs.
struct Caller {
    actor: Arc<Actor>,
    instances: Mutex<BTreeMap<String, Arc<Actor>>>,
}

#[async_trait]
impl HostChannel for Caller {
    async fn handle(&self, op: HostOp, body: Bytes) -> Result<HostReply, Error> {
        let HostOp::Rpc {
            binding,
            id,
            method,
        } = op
        else {
            panic!("a workflow binding sent {op:?}");
        };
        assert_eq!((binding.as_str(), method.as_str()), ("WF", RPC));
        let mut instances = self.instances.lock().unwrap();
        let first = instances.is_empty().then(|| self.actor.clone());
        let actor = instances
            .entry(id)
            .or_insert_with(|| first.unwrap_or_else(|| Actor::new(usize::MAX, false)));
        let reply = actor.call(&serde_json::from_slice(&body).unwrap());
        Ok(HostReply::Response(pb::HttpResponse {
            status: 200,
            body: serde_json::to_vec(&reply).unwrap(),
            ..Default::default()
        }))
    }
}

/// What the Worker answers for `path`.
async fn ask(loaded: &Arc<dyn Loaded>, actor: &Arc<Actor>, path: &str) -> Json {
    let worker = Arc::new(Caller {
        actor: actor.clone(),
        instances: Mutex::default(),
    });
    let event = request("GET", &format!("https://example.com{path}"), "");
    let reply = loaded.call(&Target::Worker, event, worker).await.unwrap();
    serde_json::from_str(&text(&reply)).unwrap()
}

/// `class`'s one instance, in a new wake.
fn target(class: &str) -> Target {
    static WAKES: AtomicU64 = AtomicU64::new(0);
    Target::Object {
        class: class.into(),
        id: "id".into(),
        instance: WAKES.fetch_add(1, Ordering::Relaxed),
        workflow: true,
    }
}

async fn launch(dir: &str) -> Option<(Workerd, Arc<Bundle>, PathBuf)> {
    let Some(binary) = binary() else {
        eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
        return None;
    };
    let dir = std::env::temp_dir().join(format!("{dir}-{}", std::process::id()));
    let sandbox = Workerd::new(WorkerdConfig {
        binary,
        dir: dir.clone(),
        compatibility_date: "2025-09-01".into(),
    });
    let settings = Settings {
        bindings: vec![
            Binding {
                name: "WF".into(),
                workflow: "wf".into(),
                region: "eu".into(),
                ..Default::default()
            },
            Binding {
                name: "KV".into(),
                kv: "kv".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let bundle = Bundle {
        hash: Hash::of(BUNDLE.as_bytes()),
        code: Bytes::from_static(BUNDLE.as_bytes()),
        settings,
        compiled: None,
        secrets: Default::default(),
    };
    Some((sandbox, Arc::new(bundle), dir))
}

/// Runs one due alarm as the object's host does; `false` once there is none, or when the event was stopped.
async fn alarm(loaded: &Arc<dyn Loaded>, class: &str, actor: &Arc<Actor>) -> Result<bool, ()> {
    let Some(at) = actor.alarm() else {
        return Ok(false);
    };
    tokio::time::sleep(Duration::from_millis(
        at.saturating_sub(bedrock_lib::wall_ms()),
    ))
    .await;
    let target = target(class);
    tokio::select! {
        ran = loaded.call(&target, Call::Alarm(at), actor.clone()) => {
            ran.unwrap();
            let mut alarm = actor.memory.alarm.lock().unwrap();
            if *alarm == Some(at) {
                *alarm = None;
            }
            Ok(true)
        }
        () = actor.stopped.notified() => Err(()),
    }
}

const PARAMS: &str = r#"["o",[["n",2]]]"#;

/// workerd killed at every op of an instance's life, before and after the op took effect, so also between a step's or a sleep's
/// record and the next alarm: the instance still completes with the same result, and no step whose result was recorded runs again.
#[tokio::test]
async fn a_recorded_step_never_runs_again_wherever_its_event_stops() {
    let Some((sandbox, bundle, dir)) = launch("bww").await else {
        return;
    };
    let run = async |left: usize, applied: bool| {
        let actor = Actor::new(left, applied);
        let mut loaded = sandbox.launch(bundle.clone()).await.unwrap();
        actor.create("one", PARAMS);
        let mut stopped = false;
        let mut before = (actor.recorded(), actor.runs());
        loop {
            match alarm(&loaded, "Main", &actor).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(()) => {
                    stopped = true;
                    drop(loaded);
                    loaded = sandbox.launch(bundle.clone()).await.unwrap();
                    before = (actor.recorded(), actor.runs());
                }
            }
        }
        actor.left.store(usize::MAX, Ordering::SeqCst);
        let status = actor.status();
        for says in [
            "\"complete\"",
            r#"[["at",5],["pair",["a",["bigint","undefined"]]],["third",5002],["id","one"]]"#,
        ] {
            assert!(status.contains(says), "stop {left} {applied}: {status}");
        }
        let (recorded, runs) = (&before.0, &before.1);
        let after = actor.runs();
        for step in recorded {
            assert_eq!(
                runs.get(step),
                after.get(step),
                "stop {left} {applied}: {step}"
            );
        }
        assert!(
            after.values().all(|n| *n <= 2) && after.len() == 4,
            "{after:?}"
        );
        // One stop repeats at most the steps it cut off, and those only: without one, nothing.
        assert!(stopped || after.values().all(|n| *n == 1), "{after:?}");
        stopped
    };
    let run = &run;
    let mut next = 0;
    loop {
        let stops = futures_util::future::join_all(
            (next..next + 4).flat_map(|left| [run(left, false), run(left, true)]),
        )
        .await;
        next += 4;
        if stops.iter().any(|stopped| !stopped) {
            break;
        }
    }
    assert!(next > 16, "the workflow has only {next} ops");
    let _ = std::fs::remove_dir_all(dir);
}

/// A deployment whose class is of the wrong kind fails the event, so the host keeps the alarm, and a rollback goes on.
#[tokio::test]
async fn a_class_of_the_wrong_kind_runs_nothing() {
    let Some((sandbox, bundle, dir)) = launch("bwk").await else {
        return;
    };
    let loaded = sandbox.launch(bundle).await.unwrap();
    let actor = Actor::new(usize::MAX, false);
    actor.create("one", PARAMS);
    let at = actor.alarm();
    let mut object = target("Main");
    if let Target::Object { workflow, .. } = &mut object {
        *workflow = false;
    }
    for (target, says) in [
        (target("Plain"), "the class Plain is not a workflow"),
        (object, "the class Main is a workflow"),
    ] {
        match loaded.call(&target, Call::Alarm(0), actor.clone()).await {
            Err(Error::Handler(detail)) => assert!(detail.contains(says), "{detail}"),
            other => panic!("{target:?} answered {other:?}"),
        }
        assert_eq!((actor.alarm(), actor.runs().len()), (at, 0));
    }
    while alarm(&loaded, "Main", &actor).await == Ok(true) {}
    let status = actor.status();
    assert!(status.contains("\"complete\""), "{status}");
    drop(loaded);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_workflow_slow_to_reach_a_step_still_runs_it() {
    let Some((sandbox, bundle, dir)) = launch("bwt").await else {
        return;
    };
    let loaded = sandbox.launch(bundle).await.unwrap();
    let actor = Actor::new(usize::MAX, false);
    actor.create("t", "1");
    assert_eq!(alarm(&loaded, "Late", &actor).await, Ok(true));
    let status = actor.status();
    assert!(status.contains("\"complete\""), "{status}");
    drop(loaded);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn workflows_retry_time_out_and_fail() {
    let Some((sandbox, bundle, dir)) = launch("bwf").await else {
        return;
    };
    let loaded = sandbox.launch(bundle).await.unwrap();
    // The binding.
    let actor = Actor::new(usize::MAX, false);
    let seen = ask(&loaded, &actor, "/").await;
    assert_eq!(seen["missing"], "the workflow instance does not exist");
    assert_eq!(
        (&seen["id"], &seen["got"]),
        (&json!("one"), &json!("one")),
        "{seen}"
    );
    assert_eq!(seen["queued"], json!({"status": "queued"}));
    assert_eq!(
        seen["twice"],
        "(instance.already_exists) the workflow instance one already exists"
    );
    assert!(
        seen["name"].as_str().unwrap().contains("instance ID"),
        "{seen}"
    );

    // As if the add of the instance the binding made was answered: it has no index here.
    let now = bedrock_lib::wall_ms();
    (actor.memory).workflow(|tx| crate::sandbox::workflow::listed(tx, now));

    // A sleeping instance waits, and wakes no earlier than its time.
    while actor
        .recorded()
        .iter()
        .filter(|step| step.starts_with("do:"))
        .count()
        < 3
    {
        assert_eq!(alarm(&loaded, "Main", &actor).await, Ok(true));
    }
    let status = actor.status();
    assert!(status.contains("\"waiting\""), "{status}");
    assert!(actor.alarm().unwrap() > bedrock_lib::wall_ms());
    assert_eq!(actor.runs().get("do:last:1"), None);
    // An alarm before the sleep ends runs nothing, and leaves the instance its alarm.
    let fire = async |class: &str, actor: &Arc<Actor>| {
        let target = target(class);
        let ran = loaded.call(&target, Call::Alarm(0), actor.clone());
        ran.await.unwrap();
    };
    let at = actor.alarm();
    fire("Main", &actor).await;
    assert_eq!((actor.alarm(), actor.runs().get("do:last:1")), (at, None));
    // The sleep's alarm, twice.
    let left = at.unwrap().saturating_sub(bedrock_lib::wall_ms());
    tokio::time::sleep(Duration::from_millis(left + 10)).await;
    for _ in 0..2 {
        fire("Main", &actor).await;
        assert_eq!(actor.runs()["do:last:1"], 1);
        assert_eq!(actor.alarm(), None);
        let status = actor.status();
        assert!(status.contains("\"complete\""), "{status}");
    }

    // A deployment that renamed and removed steps goes on: the renamed one runs, no recorded one does.
    let actor = Actor::new(usize::MAX, false);
    actor.create("one", PARAMS);
    while actor.recorded().len() < 3 {
        assert_eq!(alarm(&loaded, "Main", &actor).await, Ok(true));
    }
    while alarm(&loaded, "Renamed", &actor).await == Ok(true) {}
    let status = actor.status();
    assert!(status.contains(r#""complete" 2 "#), "{status}");
    let runs = actor.runs();
    assert_eq!(
        (runs["do:first:1"], runs["do:final:1"], runs.len()),
        (1, 1, 4)
    );

    let actor = Actor::new(usize::MAX, false);
    actor.create("f", "true");
    while alarm(&loaded, "Failing", &actor).await == Ok(true) {}
    let status = actor.status();
    assert!(status.contains("\"errored\""), "{status}");
    for says in [
        r#"\"retried\":3"#,
        r#"\"exhausted\":\"RangeError: no\""#,
        r#"\"final\":\"NonRetryableError: never\""#,
        r#"\"timeout\":\"Error: the step ran past its timeout"#,
        r#"\"large\":\"RangeError: "#,
        r#"\"named\":4096"#,
        r#"\"long\":\"TypeError: invalid duration 15 minutes"#,
        r#"\"past\":\"RangeError: cannot sleep until"#,
        r#"\"race\":\"quick\""#,
        r#"\"nested\":\"NonRetryableError: a step cannot start another step\""#,
        r#"\"own\":false"#,
    ] {
        assert!(status.contains(says), "{says}: {status}");
    }
    let runs = actor.runs();
    assert_eq!(
        (runs["flaky"], runs["bad"], runs["final"]),
        (3, 3, 1),
        "{runs:?}"
    );

    let actor = Actor::new(usize::MAX, false);
    actor.create("u", "1");
    while alarm(&loaded, "Full", &actor).await == Ok(true) {}
    let status = actor.status();
    assert!(
        status.contains("slept,a workflow has at most 1024 steps"),
        "{status}"
    );

    // Stopped outside its steps each time, as by a memory limit: it fails, instead of running for ever.
    let actor = Actor::new(usize::MAX, false);
    actor.create("s", "1");
    // workerd ends an event that waits for nothing.
    assert_eq!(alarm(&loaded, "Stopped", &actor).await, Ok(true));
    assert!(actor.alarm().is_some(), "it would never run again");
    // The other stops, without waiting for them.
    let counted = {
        let db = actor.memory.db.lock().unwrap();
        let sql = "UPDATE instance SET stops = stops + 5 RETURNING stops";
        db.as_ref()
            .unwrap()
            .query_row(sql, [], |row| row.get::<_, i64>(0))
    };
    assert_eq!(counted.unwrap(), 6);
    assert_eq!(alarm(&loaded, "Stopped", &actor).await, Ok(true));
    let status = actor.status();
    assert!(status.contains("too many times"), "{status}");
    assert_eq!(actor.alarm(), None);
    drop(loaded);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_binding_controls_its_instances_and_creates_batches() {
    let Some((sandbox, bundle, dir)) = launch("bwb").await else {
        return;
    };
    let loaded = sandbox.launch(bundle).await.unwrap();
    let actor = Actor::new(usize::MAX, false);
    assert_eq!(
        ask(&loaded, &actor, "/control").await,
        json!({
            "after": ["paused", "queued", "terminated", "queued", "queued"],
            "rollback": "terminate({ rollback }) is not supported",
            "from": "restart({ from }) is not supported",
            "type": "an event's type is 1 to 100 letters, digits, `_` or `-`",
            "ended": "the workflow instance has ended: it is terminated",
        })
    );
    let seen = ask(&loaded, &Actor::new(usize::MAX, false), "/batch").await;
    assert_eq!(seen["batch"]["created"], json!(["new"]), "{seen}");
    assert_eq!(seen["array"], json!(["a"]), "{seen}");
    let codes: Vec<_> = (seen["batch"]["errors"].as_array().unwrap().iter())
        .map(|e| (e["index"].clone(), e["id"].clone(), e["code"].clone()))
        .collect();
    let expected = [(1, "new", 10415), (2, "f", 10002), (3, "old", 10405)];
    assert_eq!(
        codes,
        expected.map(|(i, id, code)| (json!(i), json!(id), json!(code)))
    );
    assert_eq!(seen["count"], 3);
    assert_eq!(seen["untouched"], "the workflow instance does not exist");
    for refused in ["both", "none", "invalid"] {
        assert_ne!(seen[refused], "answered", "{seen}");
    }
    drop(loaded);
    let _ = std::fs::remove_dir_all(dir);
}

/// The second of two events is sent before every op of the instance, and with it sent late, workerd is killed at every op:
/// each event reaches one wait, once and in order.
#[tokio::test]
async fn an_event_reaches_its_wait_once_wherever_it_is_sent_and_the_host_stops() {
    let Some((sandbox, bundle, dir)) = launch("bwe").await else {
        return;
    };
    let send = |payload: &str| Request::SendEvent {
        kind: "x".into(),
        payload: payload.into(),
    };
    // Whether the op it is about was reached.
    let run = async |sent: Option<usize>, left: usize, applied: bool| {
        let actor = Actor::meeting(left, applied, sent.map(|at| (at, send("\"second\""))));
        let mut loaded = sandbox.launch(bundle.clone()).await.unwrap();
        actor.create("one", "1");
        actor.call(&send("\"first\""));
        let (mut stopped, mut late) = (false, false);
        while let Some(at) = actor.alarm() {
            if at > bedrock_lib::wall_ms() + 60_000 {
                let lost = late || actor.started.lock().unwrap().is_some();
                assert!(!lost, "{sent:?} {left} {applied}: an event was lost");
                late = true;
                actor.call(&send("\"second\""));
            }
            if alarm(&loaded, "Waits", &actor).await.is_err() {
                stopped = true;
                drop(loaded);
                loaded = sandbox.launch(bundle.clone()).await.unwrap();
            }
        }
        let status = actor.status();
        let says = "\"first|second|x|true|no event of type y came for the step c within its timeout|TypeError\"";
        assert!(status.contains(says), "{sent:?} {left} {applied}: {status}");
        let met = actor.started.lock().unwrap().is_some();
        assert!(met || late, "{sent:?}: never sent");
        assert!(actor.runs()["do:between:1"] <= 1 + usize::from(stopped));
        if sent.is_some() { met } else { stopped }
    };
    let run = &run;
    for (send, kill) in [(true, false), (false, true)] {
        let mut next = 0;
        loop {
            let reached = futures_util::future::join_all((next..next + 4).flat_map(|at| {
                [false, true].map(|applied| match send {
                    true => run(Some(at), usize::MAX, applied),
                    false => run(None, at, applied),
                })
            }))
            .await;
            next += 4;
            if reached.iter().any(|reached| !reached) {
                break;
            }
        }
        assert!(next > 8, "only {next} ops, {kill}");
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A pause, an end and a restart before every op of an instance's events: none starts a step after it, a paused one goes on
/// where it was, and a restarted one runs from the start.
#[tokio::test]
async fn a_call_at_any_op_stops_every_further_step() {
    let Some((sandbox, bundle, dir)) = launch("bwc").await else {
        return;
    };
    let loaded = sandbox.launch(bundle).await.unwrap();
    let run = async |at: usize, request: Request| {
        let actor = Actor::meeting(usize::MAX, false, Some((at, request.clone())));
        actor.create("one", PARAMS);
        while alarm(&loaded, "Main", &actor).await == Ok(true) {}
        let Some(started) = actor.started.lock().unwrap().clone() else {
            return false;
        };
        let status = actor.status();
        let says = format!("{request:?} at {at}: {status}");
        if request != Request::Restart {
            for step in actor.runs().keys() {
                assert!(started.contains(step), "{says}: {step} ran");
            }
        }
        // One paused while its last step ran has completed: no step was left.
        if request == Request::Pause && !status.contains("\"complete\"") {
            assert!(status.contains("\"paused\""), "{says}");
            actor.call(&Request::Resume);
            while alarm(&loaded, "Main", &actor).await == Ok(true) {}
            assert!(actor.runs().values().all(|n| *n == 1), "{says}");
        }
        let status = actor.status();
        if request == Request::Terminate {
            assert!(status.contains("\"terminated\""), "{says}");
        } else {
            assert!(
                status.contains(r#"["third",5002],["id","one"]"#),
                "{says}: {status}"
            );
            assert_eq!(actor.runs().len(), 4);
        }
        true
    };
    let run = &run;
    let mut next = 0;
    loop {
        let met = futures_util::future::join_all((next..next + 4).flat_map(|at| {
            [Request::Pause, Request::Terminate, Request::Restart].map(|request| run(at, request))
        }))
        .await;
        next += 4;
        if met.iter().any(|met| !met) {
            break;
        }
    }
    assert!(next > 16, "the workflow has only {next} ops");
    drop(loaded);
    let _ = std::fs::remove_dir_all(dir);
}
