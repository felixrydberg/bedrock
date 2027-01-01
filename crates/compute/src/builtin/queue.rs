//! Queues (S-12, #120, `statefull/v2.md` §8): one actor of kind `queue` holds its messages as SQLite rows, with its
//! alarm (S-09) at the next thing due.
//!
//! - **Send** is acknowledged on commit.
//! - **Delivery** leases one batch at a time, counting an attempt, and only after that commit runs the consumer's
//!   `queue()` in its own task, outside the actor's gate, so `send` never waits for a consumer. The task answers with a
//!   [`Report`]. A lease nobody reports expires, and its messages have then failed.
//! - **Dead letters.** A message out of attempts is deleted, or kept and sent to the dead-letter queue under its ID
//!   until that queue has committed it. A failed move is tried again after [`RECHECK_MS`]; deliveries go on meanwhile.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::client::Client;
use bedrock_lib::deploy;
use bedrock_lib::queue::{self, ContentType, Message, Op, Queue, Report, Request, Retry};
use bedrock_lib::volume as pb;
use prost::Message as _;
use rusqlite::{OptionalExtension, Transaction, params};

use crate::actors::storage::Storage;
use crate::bindings;
use crate::runtime::{self, Batch, Delivered, Error, ExecutionSpec, Executor, Instance};

/// How long a delivery's lease outlasts its run, for its report.
const REPORT_MARGIN: Duration = Duration::from_secs(60);
/// The lease of a dead-letter move, which runs no code.
const MOVE_LEASE: Duration = Duration::from_secs(60);
/// How long deliveries wait after one that ran nothing.
const REFUSED_BACKOFF_MS: u64 = 10_000;
/// How often a queue with a backlog and no consumer looks for one, and dead letters try a queue that failed them.
const RECHECK_MS: u64 = 300_000;
/// The bodies of one delivered batch.
const BATCH_BYTES: u64 = 4 << 20;
/// What a message adds to the backlog besides its body, about its row and indexes: empty messages are not free.
const ROW_BYTES: u64 = 256;
/// Messages one alarm deletes at most: reading 128 kB bodies' pages makes a larger transaction slow.
const DELETES: u32 = 100;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS messages (seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, type INTEGER NOT NULL,
    sent INTEGER NOT NULL, visible INTEGER NOT NULL, size INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
    leased INTEGER NOT NULL DEFAULT 0, dead INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS ready ON messages (dead, visible);
CREATE INDEX IF NOT EXISTS age ON messages (sent);
CREATE INDEX IF NOT EXISTS held ON messages (seq) WHERE leased = 1;
CREATE TABLE IF NOT EXISTS bodies (seq INTEGER PRIMARY KEY, body BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS state (one INTEGER PRIMARY KEY, lease INTEGER NOT NULL, until INTEGER NOT NULL,
    bytes INTEGER NOT NULL, run_after INTEGER NOT NULL, move_after INTEGER NOT NULL);
INSERT OR IGNORE INTO state VALUES (0, 0, 0, 0, 0, 0);
";

/// The batch leased by [`pick`].
struct Leased {
    lease: u64,
    /// Bound for the dead-letter queue instead of the consumer.
    dead: bool,
    messages: Vec<Delivered>,
}

fn schema(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(SCHEMA)
}

/// `(lease, until)`; `until` is 0 while nothing is leased.
fn lease(tx: &Transaction<'_>) -> rusqlite::Result<(u64, u64)> {
    tx.query_row("SELECT lease, until FROM state", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
}

fn delete(tx: &Transaction<'_>, seq: i64) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE state SET bytes = bytes - (SELECT size FROM messages WHERE seq = ?1)",
        [seq],
    )?;
    tx.execute("DELETE FROM messages WHERE seq = ?1", [seq])?;
    tx.execute("DELETE FROM bodies WHERE seq = ?1", [seq])?;
    Ok(())
}

fn seqs(
    tx: &Transaction<'_>,
    sql: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<Vec<i64>> {
    tx.prepare(sql)?.query_map(params, |r| r.get(0))?.collect()
}

/// When a delivery and a dead-letter move may next run, after one that failed.
fn backoffs(tx: &Transaction<'_>) -> rusqlite::Result<(u64, u64)> {
    tx.query_row("SELECT run_after, move_after FROM state", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
}

fn any_dead(tx: &Transaction<'_>) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM messages WHERE dead = 1)",
        [],
        |r| r.get(0),
    )
}

/// How many live messages are visible, counted up to `limit`, and since when the first is.
fn ready(tx: &Transaction<'_>, now: u64, limit: u32) -> rusqlite::Result<(u32, Option<u64>)> {
    tx.query_row(
        "SELECT count(*), min(visible) FROM
         (SELECT visible FROM messages WHERE dead = 0 AND visible <= ?1 ORDER BY visible LIMIT ?2)",
        params![now, limit],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
}

/// Adds `messages`; `false` and nothing added when they would pass `limit` bytes of backlog.
fn send(
    tx: &Transaction<'_>,
    messages: &[Message],
    delivery_delay_s: u32,
    now: u64,
    limit: u64,
) -> rusqlite::Result<bool> {
    let held: u64 = tx.query_row("SELECT bytes FROM state", [], |r| r.get(0))?;
    let size = |m: &Message| m.body.len() as u64 + ROW_BYTES;
    let adding: u64 = messages.iter().map(size).sum();
    if held + adding > limit {
        return Ok(false);
    }
    for m in messages {
        let delay = u64::from(m.delay_s.unwrap_or(delivery_delay_s)) * 1000;
        let size = size(m);
        // Two queues that are each other's dead-letter queue: this message came back before the report of its move here
        // from this queue did. That report must no longer delete it.
        let back = tx.execute(
            "UPDATE messages SET sent = ?2, visible = ?3, attempts = 0, leased = 0, dead = 0 WHERE id = ?1 AND dead = 1",
            params![m.id, now, now + delay],
        )?;
        if back > 0 {
            continue;
        }
        let added = tx.execute(
            "INSERT OR IGNORE INTO messages (id, type, sent, visible, size) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![m.id, m.content_type, now, now + delay, size],
        )?;
        if added > 0 {
            tx.execute(
                "INSERT INTO bodies VALUES (?1, ?2)",
                params![tx.last_insert_rowid(), m.body],
            )?;
            tx.execute("UPDATE state SET bytes = bytes + ?1", [size])?;
        }
    }
    Ok(true)
}

/// A leased message that was not acknowledged: tried again after `delay_ms`, or dead once out of attempts.
fn fail(
    tx: &Transaction<'_>,
    seq: i64,
    delay_ms: u64,
    record: &Queue,
    now: u64,
) -> rusqlite::Result<()> {
    let attempts: u32 =
        tx.query_row("SELECT attempts FROM messages WHERE seq = ?1", [seq], |r| {
            r.get(0)
        })?;
    let consumer = record.consumer.as_ref();
    if consumer.is_some_and(|c| attempts > c.max_retries) {
        if consumer.is_some_and(|c| c.dead_letter_queue.is_empty()) {
            return delete(tx, seq);
        }
        tx.execute(
            "UPDATE messages SET leased = 0, dead = 1, visible = ?2 WHERE seq = ?1",
            params![seq, now],
        )?;
    } else {
        tx.execute(
            "UPDATE messages SET leased = 0, visible = ?2 WHERE seq = ?1",
            params![seq, now + delay_ms],
        )?;
    }
    Ok(())
}

fn retry_delay_ms(record: &Queue) -> u64 {
    record
        .consumer
        .as_ref()
        .map_or(0, |c| u64::from(c.retry_delay_s) * 1000)
}

/// Settles the leased batch as `report` says, if it is still the one leased.
fn report(tx: &Transaction<'_>, report: &Report, record: &Queue, now: u64) -> rusqlite::Result<()> {
    let (current, until) = lease(tx)?;
    if until == 0 || current != report.lease {
        return Ok(());
    }
    for id in &report.acked {
        let seq = tx
            .query_row(
                "SELECT seq FROM messages WHERE id = ?1 AND leased = 1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(seq) = seq {
            delete(tx, seq)?;
        }
    }
    for Retry { id, delay_s } in &report.retried {
        let seq: Option<i64> = tx
            .query_row(
                "SELECT seq FROM messages WHERE id = ?1 AND leased = 1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(seq) = seq {
            let delay = delay_s.map_or_else(
                || retry_delay_ms(record),
                |s| u64::from(s.min(queue::MAX_DELAY_S)) * 1000,
            );
            fail(tx, seq, delay, record, now)?;
        }
    }
    if report.refused {
        let live = tx.execute(
            "UPDATE messages SET leased = 0, attempts = attempts - 1 WHERE leased = 1 AND dead = 0",
            [],
        )?;
        if live > 0 {
            tx.execute(
                "UPDATE state SET run_after = ?1",
                [now + REFUSED_BACKOFF_MS],
            )?;
        } else {
            tx.execute("UPDATE state SET move_after = ?1", [now + RECHECK_MS])?;
        }
    }
    release(tx, record, now)
}

/// Fails whatever is still leased and ends the lease.
fn release(tx: &Transaction<'_>, record: &Queue, now: u64) -> rusqlite::Result<()> {
    for seq in seqs(tx, "SELECT seq FROM messages WHERE leased = 1", [])? {
        fail(tx, seq, retry_delay_ms(record), record, now)?;
    }
    tx.execute("UPDATE state SET until = 0", [])?;
    Ok(())
}

/// Ends an expired lease and drops what outlived the retention.
fn expire(tx: &Transaction<'_>, record: &Queue, now: u64) -> rusqlite::Result<()> {
    let (_, until) = lease(tx)?;
    if until != 0 && until <= now {
        release(tx, record, now)?;
    }
    if let Some(oldest) = now.checked_sub(u64::from(record.retention_s) * 1000) {
        let expired =
            "SELECT seq FROM messages WHERE sent <= ?1 AND leased = 0 ORDER BY sent LIMIT ?2";
        for seq in seqs(tx, expired, params![oldest, DELETES])? {
            delete(tx, seq)?;
        }
    }
    Ok(())
}

/// Leases the next batch, if nothing is leased and one is due.
fn pick(tx: &Transaction<'_>, record: &Queue, now: u64) -> rusqlite::Result<Option<Leased>> {
    let Some(consumer) = &record.consumer else {
        return Ok(None);
    };
    let (current, until) = lease(tx)?;
    if until != 0 {
        return Ok(None);
    }
    let dlq = !consumer.dead_letter_queue.is_empty();
    let (run_after, move_after) = backoffs(tx)?;
    let mut dead = any_dead(tx)?;
    // The dead-letter queue was taken off the consumer: nowhere to move them.
    if dead && !dlq {
        let spent = "SELECT seq FROM messages WHERE dead = 1 LIMIT ?1";
        for seq in seqs(tx, spent, [DELETES])? {
            delete(tx, seq)?;
        }
        dead = false;
    }
    dead &= move_after <= now;
    if !dead && run_after > now {
        return Ok(None);
    }
    let (count, max_bytes) = if dead {
        (queue::MAX_SEND_MESSAGES, queue::MAX_SEND_BYTES as u64)
    } else {
        let (ready, oldest) = ready(tx, now, consumer.max_batch_size)?;
        let waited =
            oldest.is_some_and(|at| at + u64::from(consumer.max_batch_timeout_s) * 1000 <= now);
        if ready < consumer.max_batch_size && !waited {
            return Ok(None);
        }
        (consumer.max_batch_size as usize, BATCH_BYTES)
    };
    let mut statement = tx.prepare(
        "SELECT seq, id, type, sent, attempts, size, body FROM messages JOIN bodies USING (seq)
         WHERE dead = ?1 AND visible <= ?2 ORDER BY visible, seq LIMIT ?3",
    )?;
    let mut rows = statement.query(params![dead, now, count])?;
    let (mut messages, mut seqs, mut bytes) = (Vec::new(), Vec::new(), 0);
    while let Some(row) = rows.next()? {
        bytes += row.get::<_, u64>(5)?;
        if bytes > max_bytes && !messages.is_empty() {
            break;
        }
        seqs.push(row.get::<_, i64>(0)?);
        messages.push(Delivered {
            id: row.get(1)?,
            content_type: ContentType::try_from(row.get::<_, i32>(2)?)
                .unwrap_or(ContentType::Bytes),
            sent_ms: row.get(3)?,
            attempts: row.get::<_, u32>(4)? + 1,
            body: row.get(6)?,
        });
    }
    drop(rows);
    drop(statement);
    if messages.is_empty() {
        return Ok(None);
    }
    for seq in seqs {
        tx.execute(
            "UPDATE messages SET leased = 1, attempts = attempts + ?2 WHERE seq = ?1",
            params![seq, u32::from(!dead)],
        )?;
    }
    let lasts = if dead {
        MOVE_LEASE
    } else {
        queue::RUN_LIMIT + REPORT_MARGIN
    };
    tx.execute(
        "UPDATE state SET lease = ?1, until = ?2",
        params![current + 1, now + lasts.as_millis() as u64],
    )?;
    Ok(Some(Leased {
        lease: current + 1,
        dead,
        messages,
    }))
}

/// When the queue next has something to do; `None` when it holds nothing.
fn next_alarm(tx: &Transaction<'_>, record: &Queue, now: u64) -> rusqlite::Result<Option<u64>> {
    let (_, until) = lease(tx)?;
    let oldest: Option<u64> =
        tx.query_row("SELECT min(sent) FROM messages WHERE leased = 0", [], |r| {
            r.get(0)
        })?;
    let expiry = oldest.map(|at| at + u64::from(record.retention_s) * 1000);
    if until != 0 {
        return Ok(Some(expiry.map_or(until, |at| at.min(until))));
    }
    let Some(mut next) = expiry else {
        return Ok(None);
    };
    let Some(consumer) = &record.consumer else {
        return Ok(Some(next.min(now + RECHECK_MS)));
    };
    let (run_after, move_after) = backoffs(tx)?;
    if any_dead(tx)? {
        // Without a dead-letter queue they are deleted, which waits for nothing.
        let wait = !consumer.dead_letter_queue.is_empty();
        next = next.min(if wait { move_after.max(now) } else { now });
    }
    // A batch is due when the message that fills it is visible, or the first has waited out the timeout: two index
    // lookups, however many delays the backlog has.
    let visible = |skip: u32| {
        tx.query_row(
            "SELECT visible FROM messages WHERE dead = 0 ORDER BY visible LIMIT 1 OFFSET ?1",
            [skip],
            |r| r.get::<_, u64>(0),
        )
        .optional()
    };
    if let Some(first) = visible(0)? {
        let mut due = first + u64::from(consumer.max_batch_timeout_s) * 1000;
        if let Some(full) = visible(consumer.max_batch_size - 1)? {
            due = due.min(full);
        }
        next = next.min(due.max(run_after).max(now));
    }
    Ok(Some(next))
}

/// Built-in handler for `Kind::Queue`, registered on [`runtime::RustExecutor`]. `workers` runs `queue()`.
pub fn queue_handler(client: Arc<Client>, workers: Arc<dyn Executor>) -> runtime::Handler {
    Arc::new(move |actor, storage| {
        Box::new(Actor {
            client: client.clone(),
            workers: workers.clone(),
            actor,
            storage,
        })
    })
}

struct Actor {
    client: Arc<Client>,
    workers: Arc<dyn Executor>,
    actor: pb::Actor,
    storage: Storage,
}

impl Actor {
    /// `None` when this host's directory does not have the queue.
    async fn record(&self) -> Result<Option<Queue>, Error> {
        Ok(queue::read(&self.client, &self.actor.id, 0)
            .await
            .map_err(|e| Error::Handler(format!("reading the queue: {e}")))?
            .0)
    }

    /// Runs `f` on the rows and sets the alarm to what is then next, in one entry.
    async fn apply<R>(
        &self,
        record: &Queue,
        now: u64,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
    ) -> Result<R, Error> {
        self.storage
            .sql_then_alarm(|tx| {
                schema(tx)?;
                let out = f(tx)?;
                Ok((out, next_alarm(tx, record, now)?))
            })
            .await?
            .map_err(|e| Error::Handler(format!("SQL: {e}")))
    }
}

#[async_trait]
impl Instance for Actor {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        let op = Request::decode(request.as_slice())
            .map_err(|e| Error::Handler(format!("not a queue request: {e}")))?
            .op;
        let record = self.record().await?;
        let record = record.ok_or_else(|| Error::Handler("queue not found".into()))?;
        let now = bedrock_lib::wall_ms();
        match op {
            Some(Op::Send(sent)) => {
                if sent.owner != record.owner {
                    return Err(Error::Handler("queue not found".into()));
                }
                let delay = record.delivery_delay_s;
                let added = self
                    .apply(&record, now, |tx| {
                        send(tx, &sent.messages, delay, now, queue::MAX_BACKLOG_BYTES)
                    })
                    .await?;
                if !added {
                    return Err(Error::Handler("Storage Limit Exceeded".into()));
                }
            }
            Some(Op::Report(outcome)) => {
                self.apply(&record, now, |tx| report(tx, &outcome, &record, now))
                    .await?;
            }
            // Compute's admission takes it before the actor wakes.
            Some(Op::Purge(_)) | None => {
                return Err(Error::Handler("an empty queue request".into()));
            }
        }
        Ok(Vec::new())
    }

    async fn alarm(&mut self, _at_ms: u64) -> Result<(), Error> {
        let now = bedrock_lib::wall_ms();
        // A queue with messages has a record, so a missing one is a directory that is behind: look again later, rather
        // than spend the alarm's retries.
        let Some(record) = self.record().await? else {
            self.storage
                .sql_with_alarm(|_| Ok(()), Some(now + RECHECK_MS))
                .await?
                .map_err(|e| Error::Handler(format!("SQL: {e}")))?;
            return Ok(());
        };
        let leased = self
            .apply(&record, now, |tx| {
                expire(tx, &record, now)?;
                pick(tx, &record, now)
            })
            .await?;
        if let Some(leased) = leased {
            let delivery = Delivery {
                client: self.client.clone(),
                workers: self.workers.clone(),
                actor: self.actor.clone(),
                record,
            };
            tokio::spawn(delivery.run(leased));
        }
        Ok(())
    }
}

/// One leased batch's run, outside the actor: it holds no storage.
struct Delivery {
    client: Arc<Client>,
    workers: Arc<dyn Executor>,
    actor: pb::Actor,
    record: Queue,
}

impl Delivery {
    async fn run(self, leased: Leased) {
        let Some(consumer) = &self.record.consumer else {
            return;
        };
        let mut report = Report {
            lease: leased.lease,
            ..Default::default()
        };
        if leased.dead {
            let messages = leased
                .messages
                .iter()
                .map(|m| Message {
                    id: m.id.clone(),
                    content_type: m.content_type as i32,
                    delay_s: None,
                    body: m.body.clone(),
                })
                .collect();
            let send = Op::Send(queue::Send {
                owner: self.record.owner.clone(),
                messages,
            });
            let target = queue::actor(&consumer.dead_letter_queue);
            let request = Request { op: Some(send) }.encode_to_vec();
            match bindings::call(&self.client, target, request).await {
                Ok(_) => report.acked = leased.messages.into_iter().map(|m| m.id).collect(),
                // Kept, and moved again later.
                Err(error) => {
                    tracing::warn!(%error, "a dead-letter move failed");
                    report.refused = true;
                }
            }
        } else {
            let batch = Batch {
                queue: self.record.name.clone(),
                messages: leased.messages,
            };
            let owner = &self.record.owner;
            // The tenant's own name for it, which may have been taken when the Worker was first deployed (#305).
            let delivered = match deploy::resolve(&self.client, owner, &consumer.worker).await {
                Ok(held) => {
                    let worker = held.as_deref().unwrap_or(&consumer.worker);
                    consume(&*self.workers, worker, owner, &batch).await
                }
                Err(status) => Err(Error::Refused(status.to_string())),
            };
            match delivered {
                Ok(outcomes) => {
                    for (message, outcome) in batch.messages.iter().zip(outcomes) {
                        let id = message.id.clone();
                        if outcome.ack {
                            report.acked.push(id);
                        } else {
                            report.retried.push(Retry {
                                id,
                                delay_s: outcome.delay_s,
                            });
                        }
                    }
                }
                Err(Error::Refused(error)) => {
                    tracing::warn!(worker = %consumer.worker, %error, "queue() was not delivered");
                    report.refused = true;
                }
                // Every message named in neither list failed.
                Err(error) => tracing::warn!(worker = %consumer.worker, %error, "queue() failed"),
            }
        }
        let request = Request {
            op: Some(Op::Report(report)),
        }
        .encode_to_vec();
        for attempt in 1..=3 {
            match bindings::call(&self.client, self.actor.clone(), request.clone()).await {
                Ok(_) => return,
                Err(error) => tracing::warn!(%error, attempt, "a queue report failed"),
            }
            tokio::time::sleep(Duration::from_secs(attempt)).await;
        }
    }
}

/// Runs `worker`'s `queue()`, only if it is `owner`'s. [`Error::Refused`] when nothing ran.
async fn consume(
    workers: &dyn Executor,
    worker: &str,
    owner: &str,
    batch: &Batch,
) -> Result<Vec<runtime::MessageOutcome>, Error> {
    let started = workers
        .start(ExecutionSpec::Worker {
            worker: worker.into(),
            deployment: String::new(),
            min_revision: 0,
            preview: false,
            owner: Some(owner.into()),
        })
        .await;
    let mut instance = started.map_err(|error| match error {
        // Its code ran into a limit while loading: a failed attempt, as for a cron run, or it would spin until the
        // messages pass their retention.
        Error::Limit(_) => error,
        // Whatever else kept it from starting: its messages keep their attempts.
        error => Error::Refused(error.to_string()),
    })?;
    instance.queue(batch).await
}

#[cfg(test)]
#[path = "../../tests/unit/queue.rs"]
mod tests;
