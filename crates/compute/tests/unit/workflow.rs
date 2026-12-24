//! Workflows (#122 / S-14) in a real workerd. The host's storage survives a stopped event, and the next event runs in a new
//! instance of the object, as after a holder's death.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use super::*;

const BUNDLE: &str = r#"
import { DurableObject, WorkflowEntrypoint } from "cloudflare:workers";
import { NonRetryableError } from "cloudflare:workflows";

export default {
  async fetch(request, env) {
    if (request.url.endsWith("/status")) {
      const instance = { status: () => env.WF.get("one").then((i) => i.status()) };
      return Response.json(await instance.status().catch((e) => e.message));
    }
    const seen = {};
    const fails = async (name, call) => {
      try { await call(); seen[name] = "answered"; } catch (e) { seen[name] = e.message; }
    };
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

// Its event ends outside a step, every time.
export class Stopped extends WorkflowEntrypoint {
  async run() { await new Promise(() => {}); }
}
"#;

/// An instance's storage, and where its event stops: after `left` ops, with that op done or not.
struct Actor {
    memory: Memory,
    left: AtomicUsize,
    applied: bool,
    stopped: tokio::sync::Notify,
}

impl Actor {
    fn new(left: usize, applied: bool) -> Arc<Self> {
        Arc::new(Self {
            memory: Memory::default(),
            left: left.into(),
            applied,
            stopped: Default::default(),
        })
    }

    fn alarm(&self) -> Option<u64> {
        *self.memory.alarm.lock().unwrap()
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
        let db = self.memory.db.lock().unwrap();
        let Some(mut statement) = db.as_ref().and_then(|db| {
            db.prepare("SELECT key FROM steps WHERE output IS NOT NULL")
                .ok()
        }) else {
            return Vec::new();
        };
        let keys = statement.query_map([], |row| row.get(0)).unwrap();
        keys.map(Result::unwrap).collect()
    }
}

#[async_trait]
impl HostChannel for Actor {
    async fn handle(&self, op: HostOp, body: Bytes) -> Result<HostReply, Error> {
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

/// The Worker's event, whose workflow binding reaches the one instance.
struct Caller {
    loaded: Arc<dyn Loaded>,
    actor: Arc<Actor>,
    /// What the instance's host answers instead of calling it.
    refusal: Option<String>,
}

#[async_trait]
impl HostChannel for Caller {
    async fn handle(&self, op: HostOp, body: Bytes) -> Result<HostReply, Error> {
        let HostOp::Rpc {
            binding, method, ..
        } = op
        else {
            panic!("a workflow binding sent {op:?}");
        };
        assert_eq!(binding, "WF");
        if let Some(refusal) = &self.refusal {
            return Err(Error::Handler(refusal.clone()));
        }
        let args = body.to_vec();
        let reply = self
            .loaded
            .call(
                &target("Main"),
                Call::Rpc { method, args },
                self.actor.clone(),
            )
            .await?;
        Ok(HostReply::Response(reply))
    }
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

async fn method(
    loaded: &Arc<dyn Loaded>,
    class: &str,
    actor: &Arc<Actor>,
    method: &str,
    args: &str,
) -> Json {
    let call = Call::Rpc {
        method: method.into(),
        args: args.into(),
    };
    let reply = loaded
        .call(&target(class), call, actor.clone())
        .await
        .unwrap();
    serde_json::from_str(&text(&reply)).unwrap()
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

const CREATE: &str = r#"["a",["one",["o",[["n",2]]]]]"#;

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
        let created = tokio::select! {
            created = method(&loaded, "Main", &actor, "create", CREATE) => Some(created),
            () = actor.stopped.notified() => None,
        };
        let mut stopped = created.is_none();
        let mut before = (actor.recorded(), actor.runs());
        if stopped {
            drop(loaded);
            loaded = sandbox.launch(bundle.clone()).await.unwrap();
            // Its caller got no answer: created or not, and a second call makes sure.
            method(&loaded, "Main", &actor, "create", CREATE).await;
        }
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
        let status = method(&loaded, "Main", &actor, "status", r#"["a",[]]"#)
            .await
            .to_string();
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
    method(&loaded, "Main", &actor, "create", CREATE).await;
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
    let status = method(&loaded, "Main", &actor, "status", r#"["a",[]]"#).await;
    assert!(status.to_string().contains("\"complete\""), "{status}");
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
    method(&loaded, "Late", &actor, "create", r#"["a",["t"]]"#).await;
    assert_eq!(alarm(&loaded, "Late", &actor).await, Ok(true));
    let status = method(&loaded, "Late", &actor, "status", r#"["a",[]]"#).await;
    assert!(status.to_string().contains("\"complete\""), "{status}");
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
    let worker = Arc::new(Caller {
        loaded: loaded.clone(),
        actor: actor.clone(),
        refusal: None,
    });
    let reply = loaded
        .call(
            &Target::Worker,
            request("GET", "https://example.com/", ""),
            worker,
        )
        .await
        .unwrap();
    let seen: Json = serde_json::from_str(&text(&reply)).unwrap();
    assert_eq!(seen["missing"], "the workflow instance does not exist");
    assert_eq!(
        (&seen["id"], &seen["got"]),
        (&json!("one"), &json!("one")),
        "{seen}"
    );
    assert_eq!(seen["queued"], json!({"status": "queued"}));
    assert_eq!(seen["twice"], "the workflow instance one already exists");
    assert!(
        seen["name"].as_str().unwrap().contains("instance ID"),
        "{seen}"
    );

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
    let status = method(&loaded, "Main", &actor, "status", r#"["a",[]]"#).await;
    assert!(status.to_string().contains("\"waiting\""), "{status}");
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
        let status = method(&loaded, "Main", &actor, "status", r#"["a",[]]"#).await;
        assert!(status.to_string().contains("\"complete\""), "{status}");
    }

    // A status that waited behind a running event, and one that failed otherwise.
    for (refusal, says) in [
        (crate::sandbox::BUSY, json!({"status": "running"})),
        (
            crate::sandbox::WAITED,
            json!(format!(
                "handler failed: aborted: {}",
                crate::sandbox::WAITED
            )),
        ),
        ("KV is down", json!("handler failed: aborted: KV is down")),
    ] {
        let worker = Arc::new(Caller {
            loaded: loaded.clone(),
            actor: actor.clone(),
            refusal: Some(format!("aborted: {refusal}")),
        });
        let status = request("GET", "https://example.com/status", "");
        let reply = loaded.call(&Target::Worker, status, worker).await.unwrap();
        assert_eq!(serde_json::from_str::<Json>(&text(&reply)).unwrap(), says);
    }

    // A deployment that renamed and removed steps goes on: the renamed one runs, no recorded one does.
    let actor = Actor::new(usize::MAX, false);
    method(&loaded, "Main", &actor, "create", CREATE).await;
    while actor.recorded().len() < 3 {
        assert_eq!(alarm(&loaded, "Main", &actor).await, Ok(true));
    }
    while alarm(&loaded, "Renamed", &actor).await == Ok(true) {}
    let status = method(&loaded, "Renamed", &actor, "status", r#"["a",[]]"#).await;
    assert!(status.to_string().contains(r#"["output",2]"#), "{status}");
    let runs = actor.runs();
    assert_eq!(
        (runs["do:first:1"], runs["do:final:1"], runs.len()),
        (1, 1, 4)
    );

    let actor = Actor::new(usize::MAX, false);
    method(&loaded, "Failing", &actor, "create", r#"["a",["f",true]]"#).await;
    while alarm(&loaded, "Failing", &actor).await == Ok(true) {}
    let status = method(&loaded, "Failing", &actor, "status", r#"["a",[]]"#)
        .await
        .to_string();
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
    method(&loaded, "Full", &actor, "create", r#"["a",["u"]]"#).await;
    while alarm(&loaded, "Full", &actor).await == Ok(true) {}
    let status = method(&loaded, "Full", &actor, "status", r#"["a",[]]"#).await;
    let status = status.to_string();
    assert!(
        status.contains("slept,a workflow has at most 1024 steps"),
        "{status}"
    );

    // Stopped outside its steps each time, as by a memory limit: it fails, instead of running for ever.
    let actor = Actor::new(usize::MAX, false);
    method(&loaded, "Stopped", &actor, "create", r#"["a",["s"]]"#).await;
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
    let status = method(&loaded, "Stopped", &actor, "status", r#"["a",[]]"#).await;
    assert!(status.to_string().contains("too many times"), "{status}");
    assert_eq!(actor.alarm(), None);
    drop(loaded);
    let _ = std::fs::remove_dir_all(dir);
}
