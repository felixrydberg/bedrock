//! The index of a workflow's instances (#294, [`bedrock_lib::workflow::index`]): one SQLite table of IDs and creation times.

use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::actors::{ActorNamespace, Kind};
use bedrock_lib::client::Client;
use bedrock_lib::workflow::index::{ADD_LIMIT, Entry, List, MAX_PAGE, Op, Page, Request};
use prost::Message;
use rusqlite::{Transaction, params};

use crate::actors::storage::Storage;
use crate::runtime::{self, Error, Instance};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS instances (id TEXT PRIMARY KEY, created INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS page ON instances (created, id);
";

/// Built-in handler for `Kind::WorkflowIndex`, registered on [`runtime::RustExecutor`].
pub fn workflow_index_handler(client: Arc<Client>) -> runtime::Handler {
    Arc::new(move |actor, storage| {
        Box::new(Index {
            client: client.clone(),
            namespace: actor.namespace,
            storage,
        })
    })
}

struct Index {
    client: Arc<Client>,
    namespace: String,
    storage: Storage,
}

fn add(tx: &Transaction<'_>, entry: &Entry) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO instances VALUES (?1, ?2)",
        params![entry.id, entry.created_ms],
    )
    .map(drop)
}

fn remove(tx: &Transaction<'_>, id: &str) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM instances WHERE id = ?1", [id])
        .map(drop)
}

fn list(tx: &Transaction<'_>, list: &List) -> rusqlite::Result<Page> {
    let limit = list.limit.clamp(1, MAX_PAGE) as usize;
    // Every ID is after the empty one.
    let (created, id) = (list.after.as_ref()).map_or((0, ""), |a| (a.created_ms, a.id.as_str()));
    let mut entries = tx
        .prepare(
            "SELECT id, created FROM instances WHERE (created, id) > (?1, ?2)
             ORDER BY created, id LIMIT ?3",
        )?
        .query_map(params![created, id, limit + 1], |row| {
            Ok(Entry {
                id: row.get(0)?,
                created_ms: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let more = entries.len() > limit;
    entries.truncate(limit);
    Ok(Page { entries, more })
}

/// Whether an add sent at `sent_ms` is too old to take.
fn late(sent_ms: u64, now_ms: u64) -> bool {
    now_ms.saturating_sub(sent_ms) > ADD_LIMIT.as_millis() as u64
}

impl Index {
    /// Refuses anyone but the owner of this workflow.
    async fn admit(&self, owner: &str, revision: u64) -> Result<(), Error> {
        let (record, _) = ActorNamespace::read(&self.client, &self.namespace, revision)
            .await
            .map_err(|e| Error::Handler(format!("reading the namespace's record: {e}")))?;
        if record.is_none_or(|r| r.owner != owner || r.kind != Kind::Workflow as i32) {
            return Err(Error::Refused("workflow not found".into()));
        }
        Ok(())
    }

    async fn run<R>(
        &self,
        f: impl Fn(&Transaction<'_>) -> rusqlite::Result<R>,
    ) -> Result<R, Error> {
        self.storage
            .sql(|tx| {
                tx.execute_batch(SCHEMA)?;
                f(tx)
            })
            .await?
            .map_err(|e| Error::Handler(format!("SQL: {e}")))
    }
}

#[async_trait]
impl Instance for Index {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        let request = Request::decode(request.as_slice())
            .map_err(|e| Error::Handler(format!("not a workflow index request: {e}")))?;
        self.admit(&request.owner, request.revision).await?;
        match request.op {
            Some(Op::Add(sent)) => {
                if late(sent.sent_ms, bedrock_lib::wall_ms()) {
                    return Err(Error::Refused("the add is too old".into()));
                }
                let entry = sent
                    .instance
                    .ok_or_else(|| Error::Handler("an add names no instance".into()))?;
                self.run(|tx| add(tx, &entry)).await?;
            }
            Some(Op::Remove(id)) => self.run(|tx| remove(tx, &id)).await?,
            Some(Op::List(page)) => {
                return Ok(self.run(|tx| list(tx, &page)).await?.encode_to_vec());
            }
            None => return Err(Error::Handler("an empty workflow index request".into())),
        }
        Ok(Vec::new())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/workflow_index.rs"]
mod tests;
