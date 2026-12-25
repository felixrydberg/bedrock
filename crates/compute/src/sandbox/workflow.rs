//! A workflow instance's state (#122 / S-14, #281) and every transaction on it. Model: `docs/spec/workflow.tla`.
//!
//! The engine in `shim.js` replays the customer's `run()` inside alarm events, behind the actor's input gate, and commits
//! through [`Engine`]. Calls from outside ([`Request`]) commit beside the gate at any moment, also while a step runs. Both
//! go through [`Storage`], which runs one transaction at a time, and each commits its rows and the alarm together.
//!
//! `status` alone decides what the engine may still do. Starting a step or taking an event needs `running`; recording a
//! result or ending the event also accepts `waitingForPause`. Only [`Engine::Begin`] takes an instance from `queued` or
//! `waiting` to `running`, and it runs once the event before it has left the gate or lost its claim. So an engine that
//! outlives a `restart` never finds `running` and records nothing in the new run.

use bedrock_lib::workflow::index::Entry;
use bedrock_lib::workflow::{
    DEFAULT_RETENTION_MS, RETENTION_MS, Refusal, Reply, Request, valid_id, valid_type,
};
use rusqlite::{OptionalExtension, Result, Transaction, params};
use serde::Deserialize;
use serde_json::{Value as Json, json};

/// The alarm to commit with a transaction's rows; `None` leaves it as it is.
pub(crate) type Alarm = Option<Option<u64>>;

/// The most a parameter, payload or result holds, in the encoding's UTF-16 units as the shim counts them.
const MAX_VALUE: usize = 1 << 20;
/// Events an instance holds that no step has taken: nothing else bounds them.
const MAX_EVENTS: u64 = 1024;
/// Stops in a row, with no step started, after which the instance fails: code outside steps ends its process each time.
const MAX_STOPS: u32 = 6;
/// How long until an instance that is not listed, or whose entry or actor is not gone, tries again. At most the shortest
/// retention, so that no add it sent is still on the way when retention begins.
const RETRY_MS: u64 = 60_000;

const TABLES: &str = "
    CREATE TABLE instance (id TEXT, params TEXT, created INTEGER, status TEXT, output TEXT, error TEXT, stops INTEGER,
        listed INTEGER, ends INTEGER, done_ms INTEGER, failed_ms INTEGER);
    CREATE TABLE steps (key TEXT PRIMARY KEY, attempts INTEGER, wake INTEGER, output TEXT, error TEXT) WITHOUT ROWID;
    CREATE TABLE events (id INTEGER PRIMARY KEY, type TEXT, payload TEXT, at INTEGER);";

/// What the engine commits.
#[derive(Debug, Deserialize)]
#[serde(tag = "do", rename_all = "snake_case")]
pub enum Engine {
    /// Starts the alarm's event. Answers the instance and its steps, or `null` when nothing may run. The alarm it sets runs
    /// the instance again if this event is stopped.
    Begin,
    /// Starts a step or one more attempt, due again at `wake` if it is stopped. Answers whether it may run.
    Start {
        key: String,
        attempts: u32,
        wake: u64,
        error: Option<String>,
    },
    /// Records how an attempt ended. Without `wake` that is the step's result. Answers whether it was recorded.
    Record {
        key: String,
        attempts: u32,
        wake: Option<u64>,
        output: Option<String>,
        error: Option<String>,
    },
    /// Records the oldest event of `type` as the result of the wait `key`, or `late` as its error once `wake` has passed.
    /// Answers `{output}`, `{error}`, `{}` to go on waiting, or `null` when it may not run.
    Take {
        key: String,
        #[serde(rename = "type")]
        kind: String,
        wake: u64,
        late: String,
    },
    /// A recorded result that [`Engine::Begin`] left out for its size, or `null` when a restart erased it.
    Output { key: String },
    /// Ends the event: `run()` waits until `wake`, or for an event of `types`.
    Wait { wake: u64, types: Vec<String> },
    /// Ends the instance, with an `error` as errored.
    Finish {
        output: Option<String>,
        error: Option<String>,
    },
}

fn status(tx: &Transaction<'_>) -> Result<Option<String>> {
    let created = "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'instance'";
    if tx.query_row(created, [], |row| row.get::<_, u32>(0))? == 0 {
        return Ok(None);
    }
    tx.query_row("SELECT status FROM instance", [], |row| row.get(0))
        .optional()
}

fn ended(status: &str) -> bool {
    matches!(status, "complete" | "errored" | "terminated")
}

/// Ends the instance: the one place that writes its final status and alarm. The alarm is its retention's end, or sooner
/// for one that is not listed yet.
fn end(
    tx: &Transaction<'_>,
    status: &str,
    output: Option<&str>,
    error: Option<&str>,
    now: u64,
) -> Result<Alarm> {
    let retention = if status == "errored" {
        "failed_ms"
    } else {
        "done_ms"
    };
    tx.execute(
        &format!(
            "UPDATE instance SET status = ?1, output = ?2, error = ?3, ends = ?4 + {retention}"
        ),
        params![status, output, error, now],
    )?;
    let (listed, ends): (bool, u64) =
        tx.query_row("SELECT listed, ends FROM instance", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    Ok(Some(Some(if listed { ends } else { now + RETRY_MS })))
}

/// What an alarm event of the instance is for, decided before any of the Worker's code runs (#294).
#[derive(Debug, PartialEq)]
pub(crate) enum Due {
    /// `run()`, or what [`Engine::Begin`] makes of the status. With an entry it also adds itself to the index.
    Run(Option<Entry>),
    /// It has ended and is not listed: add it.
    Add(Entry),
    /// Retention has begun: remove its entry, then delete the actor.
    Remove(String),
    /// Nothing yet.
    Wait,
}

/// The alarm fired at `now`. Past its retention, an ended instance moves to `deleting` here, listed or not, against a
/// `restart`: whichever commits first wins.
pub(crate) fn due(tx: &Transaction<'_>, now: u64) -> Result<(Due, Alarm)> {
    let Some(status) = status(tx)? else {
        return Ok((Due::Run(None), None));
    };
    let (entry, listed, ends) = tx.query_row(
        "SELECT id, created, listed, ends FROM instance",
        [],
        |row| {
            let entry = Entry {
                id: row.get(0)?,
                created_ms: row.get(1)?,
            };
            Ok((entry, row.get::<_, bool>(2)?, row.get::<_, Option<u64>>(3)?))
        },
    )?;
    let retry = Some(Some(now + RETRY_MS));
    Ok(match status.as_str() {
        "queued" | "waiting" | "running" => (Due::Run((!listed).then_some(entry)), None),
        "deleting" => (Due::Remove(entry.id), retry),
        status if ended(status) => match ends {
            Some(ends) if ends > now && listed => (Due::Wait, Some(Some(ends))),
            Some(ends) if ends > now => (Due::Add(entry), retry),
            _ => {
                tx.execute("UPDATE instance SET status = 'deleting'", [])?;
                (Due::Remove(entry.id), retry)
            }
        },
        _ => (Due::Run(None), None),
    })
}

/// The index has the instance. For an ended one that was all it waited for: its alarm moves to its retention's end.
pub(crate) fn listed(tx: &Transaction<'_>, now: u64) -> Result<((), Alarm)> {
    tx.execute("UPDATE instance SET listed = 1", [])?;
    let Some(status) = status(tx)? else {
        return Ok(((), None));
    };
    let ends: Option<u64> = tx.query_row("SELECT ends FROM instance", [], |row| row.get(0))?;
    // Not sooner than the add can still be on its way.
    let alarm = ends
        .filter(|_| ended(&status))
        .map(|ends| Some(ends.max(now + RETRY_MS)));
    Ok(((), alarm))
}

/// An `Error` in the shim's encoding.
fn error(message: &str) -> String {
    json!(["e", "Error", message, ""]).to_string()
}

/// Runs `request` at `now`; answers its reply and the alarm.
pub(crate) fn call(tx: &Transaction<'_>, request: &Request, now: u64) -> Result<(Reply, Alarm)> {
    let refused = |code, message: &str| {
        let message = message.to_owned();
        Ok((Reply::Refused { code, message }, None))
    };
    let large = |text: &str| text.len() > MAX_VALUE && text.encode_utf16().count() > MAX_VALUE;
    const LARGE: &str = "a workflow's parameters, events and results hold at most 1 MiB each";
    let status = status(tx)?;
    if let Request::Create {
        id,
        params,
        success_retention_ms,
        error_retention_ms,
    } = request
    {
        if !valid_id(id) {
            return refused(Refusal::Invalid, "invalid workflow instance ID");
        }
        if status.is_some() {
            let message =
                format!("(instance.already_exists) the workflow instance {id} already exists");
            return refused(Refusal::Exists, &message);
        }
        if large(params) {
            return refused(Refusal::Invalid, LARGE);
        }
        let done = success_retention_ms.unwrap_or(DEFAULT_RETENTION_MS);
        let failed = error_retention_ms.unwrap_or(DEFAULT_RETENTION_MS);
        if !RETENTION_MS.contains(&done) || !RETENTION_MS.contains(&failed) {
            return refused(Refusal::Invalid, "retention is 1 minute to 30 days");
        }
        tx.execute_batch(TABLES)?;
        tx.execute(
            "INSERT INTO instance VALUES (?1, ?2, ?3, 'queued', NULL, NULL, 0, 0, NULL, ?4, ?5)",
            params![id, params, now, done, failed],
        )?;
        return Ok((Reply::Done, Some(Some(now))));
    }
    // One whose retention has begun is gone for every call but `create`.
    let Some(status) = status.filter(|status| status != "deleting") else {
        return refused(Refusal::Missing, "the workflow instance does not exist");
    };
    let status = status.as_str();
    if ended(status)
        && matches!(
            request,
            Request::SendEvent { .. } | Request::Pause | Request::Terminate
        )
    {
        let message = format!("the workflow instance has ended: it is {status}");
        return refused(Refusal::Ended, &message);
    }
    let set = |status: &str| tx.execute("UPDATE instance SET status = ?1", [status]);
    let alarm = match request {
        Request::Create { .. } => unreachable!("answered above"),
        Request::Status => {
            let reply = tx.query_row("SELECT output, error FROM instance", [], |row| {
                Ok(Reply::Status {
                    status: status.to_owned(),
                    output: row.get(0)?,
                    error: row.get(1)?,
                })
            })?;
            return Ok((reply, None));
        }
        Request::SendEvent { kind, payload } => {
            if !valid_type(kind) {
                return refused(
                    Refusal::Invalid,
                    "an event's type is 1 to 100 letters, digits, `_` or `-`",
                );
            }
            if large(payload) {
                return refused(Refusal::Invalid, LARGE);
            }
            let held: u64 = tx.query_row("SELECT count(*) FROM events", [], |row| row.get(0))?;
            if held >= MAX_EVENTS {
                let message =
                    format!("a workflow instance holds at most {MAX_EVENTS} events not yet taken");
                return refused(Refusal::Invalid, &message);
            }
            tx.execute(
                "INSERT INTO events (type, payload, at) VALUES (?1, ?2, ?3)",
                params![kind, payload, now],
            )?;
            // `Resume` sets the alarm of a paused one.
            (!matches!(status, "paused" | "waitingForPause")).then_some(Some(now))
        }
        Request::Pause => {
            match status {
                // The end of its event writes `paused`, or the next event does if that one is stopped.
                "running" => set("waitingForPause")?,
                "queued" | "waiting" => set("paused")?,
                _ => 0,
            };
            None
        }
        Request::Resume => match status {
            // Not `running`: an engine from before a restart may still be there.
            "paused" => {
                set("queued")?;
                Some(Some(now))
            }
            "waitingForPause" => {
                set("running")?;
                Some(Some(now))
            }
            _ => None,
        },
        Request::Terminate => end(tx, "terminated", None, None, now)?,
        Request::Restart => {
            tx.execute_batch(
                "UPDATE instance SET status = 'queued', output = NULL, error = NULL, stops = 0, ends = NULL;
                 DELETE FROM steps;
                 DELETE FROM events;",
            )?;
            Some(Some(now))
        }
    };
    Ok((Reply::Done, alarm))
}

/// Runs the engine's `op` at `now`; answers what the engine reads and the alarm.
pub(crate) fn engine(tx: &Transaction<'_>, op: &Engine, now: u64) -> Result<(Json, Alarm)> {
    let status = status(tx)?;
    let status = status.as_deref().unwrap_or_default();
    let running = status == "running";
    let recordable = running || status == "waitingForPause";
    let record =
        |key: &str, attempts: u32, wake: Option<u64>, output: Option<&str>, error: Option<&str>| {
            tx.execute(
                "INSERT OR REPLACE INTO steps VALUES (?1, ?2, ?3, ?4, ?5)",
                params![key, attempts, wake, output, error],
            )?;
            tx.execute("UPDATE instance SET stops = 0 WHERE stops > 0", [])
        };
    match op {
        Engine::Begin => match status {
            "queued" | "waiting" | "running" => begin(tx, now),
            "paused" | "waitingForPause" => {
                tx.execute("UPDATE instance SET status = 'paused'", [])?;
                Ok((Json::Null, Some(None)))
            }
            // A call ended it since the alarm fired, and set the alarm it needs.
            "complete" | "errored" | "terminated" | "deleting" => Ok((Json::Null, None)),
            _ => Ok((Json::Null, Some(None))),
        },
        Engine::Start {
            key,
            attempts,
            wake,
            error,
        } => {
            if running {
                record(key, *attempts, Some(*wake), None, error.as_deref())?;
            }
            Ok((running.into(), None))
        }
        Engine::Record {
            key,
            attempts,
            wake,
            output,
            error,
        } => {
            if recordable {
                record(key, *attempts, *wake, output.as_deref(), error.as_deref())?;
            }
            Ok((recordable.into(), None))
        }
        Engine::Take {
            key,
            kind,
            wake,
            late,
        } => {
            if !running {
                return Ok((Json::Null, None));
            }
            let oldest = "SELECT id, payload, at FROM events WHERE type = ?1 ORDER BY id LIMIT 1";
            let event = tx
                .query_row(oldest, [kind], |row| {
                    let (id, payload, at): (i64, String, u64) =
                        (row.get(0)?, row.get(1)?, row.get(2)?);
                    // `payload` is encoded already; a type needs no escapes.
                    let output = format!(
                        r#"["o",[["payload",{payload}],["timestamp",["d",{at}]],["type","{kind}"]]]"#
                    );
                    Ok((id, output))
                })
                .optional()?;
            let answer = if let Some((id, output)) = event {
                tx.execute("DELETE FROM events WHERE id = ?1", [id])?;
                record(key, 0, None, Some(&output), None)?;
                json!({ "output": output })
            } else if *wake <= now {
                let error = error(late);
                record(key, 0, None, None, Some(&error))?;
                json!({ "error": error })
            } else {
                record(key, 0, Some(*wake), None, None)?;
                json!({})
            };
            Ok((answer, None))
        }
        Engine::Output { key } => {
            let output = "SELECT output FROM steps WHERE key = ?1";
            let output: Option<String> =
                tx.query_row(output, [key], |row| row.get(0)).optional()?;
            Ok((json!(output), None))
        }
        Engine::Wait { wake, types } => {
            if !recordable {
                return Ok((Json::Null, None));
            }
            if !running {
                tx.execute("UPDATE instance SET status = 'paused', stops = 0", [])?;
                return Ok((Json::Null, Some(None)));
            }
            // One may have come after its wait looked.
            let mut unread = tx.prepare("SELECT 1 FROM events WHERE type = ?1 LIMIT 1")?;
            let mut wake = *wake;
            for kind in types {
                if unread.exists([kind])? {
                    wake = now;
                }
            }
            let status = if wake > now { "waiting" } else { "running" };
            tx.execute("UPDATE instance SET status = ?1, stops = 0", [status])?;
            let listed: bool = tx.query_row("SELECT listed FROM instance", [], |row| row.get(0))?;
            if !listed {
                wake = wake.min(now + RETRY_MS);
            }
            Ok((Json::Null, Some(Some(wake))))
        }
        Engine::Finish { output, error } => {
            if !recordable {
                return Ok((Json::Null, None));
            }
            let status = if error.is_some() {
                "errored"
            } else {
                "complete"
            };
            let alarm = end(tx, status, output.as_deref(), error.as_deref(), now)?;
            Ok((Json::Null, alarm))
        }
    }
}

fn begin(tx: &Transaction<'_>, now: u64) -> Result<(Json, Alarm)> {
    let (mut instance, stops) = tx.query_row(
        "SELECT id, params, created, stops FROM instance",
        [],
        |row| {
            let instance = json!({
                "id": row.get::<_, String>(0)?,
                "params": row.get::<_, String>(1)?,
                "created": row.get::<_, u64>(2)?,
            });
            Ok((instance, row.get::<_, u32>(3)?))
        },
    )?;
    if stops >= MAX_STOPS {
        let error = error("the workflow was stopped outside its steps too many times");
        return Ok((Json::Null, end(tx, "errored", None, Some(&error), now)?));
    }
    tx.execute(
        "UPDATE instance SET status = 'running', stops = stops + 1",
        [],
    )?;
    // Small results at once, so a replay is not one read per step.
    let mut steps = tx.prepare(
        "SELECT key, attempts, wake, output IS NOT NULL, error, CASE WHEN length(output) <= 4096 THEN output END
         FROM steps",
    )?;
    let steps = steps.query_map([], |row| {
        Ok(json!({
            "key": row.get::<_, String>(0)?,
            "attempts": row.get::<_, u32>(1)?,
            "wake": row.get::<_, Option<u64>>(2)?,
            "done": row.get::<_, bool>(3)?,
            "error": row.get::<_, Option<String>>(4)?,
            "output": row.get::<_, Option<String>>(5)?,
        }))
    })?;
    instance["steps"] = steps.collect::<Result<Vec<_>>>()?.into();
    Ok((instance, Some(Some(now + (1000 << stops)))))
}

#[cfg(test)]
#[path = "../../tests/unit/workflow_state.rs"]
mod tests;
