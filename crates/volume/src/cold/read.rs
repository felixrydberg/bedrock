//! Cold-tier reads, scans, meta lookups and overlay/cold page merging.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use bedrock_lib::placement::span_end;
use bedrock_lib::storage::KeyRange;
use bedrock_lib::volume as pb;
use futures_util::{StreamExt, stream};
use prost::Message;
use tonic::Status;

use super::db::Database;
use super::meta::{Meta, data_key, meta_key};
use super::{BEHIND_WAIT, Cold, status, storage};
use crate::store::Actor;

/// Keys one read fetches at a time, each its own S3 request when cold. Up to this many values are held before the byte
/// limit is checked.
const READS: usize = 8;

impl Cold {
    /// The database handle of `first`'s range database for `actor`'s reads: this node's writer when it maintains it, a
    /// reader otherwise, along with whether the handle is a local writer. While the database is not created yet, the
    /// cached catalog is dropped, so a retry reads it again.
    async fn handle(
        &self,
        cell: &str,
        first: &str,
        hash: u64,
    ) -> Result<(String, Arc<dyn Database>, bool), Status> {
        if first == self.cell {
            let maintained = self
                .writers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .range(..=(hash, u64::MAX))
                .next_back()
                .filter(|((_, end), _)| u128::from(hash) < span_end(*end))
                .map(|(_, maintained)| maintained.clone());
            if let Some(maintained) = maintained {
                return Ok((
                    maintained.name.clone(),
                    maintained.db.clone() as Arc<dyn Database>,
                    true,
                ));
            }
        }
        let opened = match self.serving(first, hash).await.map_err(storage)? {
            Some(name) => self
                .readers
                .get(cell, &name)
                .await
                .map_err(storage)?
                .map(|db| (name, db, false)),
            None => None,
        };
        opened.ok_or_else(|| {
            self.catalogs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(first);
            Status::unavailable("the range database is not created yet")
        })
    }

    /// Waits up to `wait` for `db` to hold the actor at `flushed` or later.
    async fn caught_up(
        &self,
        db: &dyn Database,
        actor: &[u8],
        flushed: u64,
        wait: Duration,
    ) -> Result<(), Status> {
        let deadline = bedrock_lib::monotonic_now() + wait;
        loop {
            if seq_in(db, actor).await?.unwrap_or(0) >= flushed {
                return Ok(());
            }
            if bedrock_lib::monotonic_now() >= deadline {
                return Err(Status::unavailable(
                    "the range database reader is behind this slot",
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// A database holding the actor at `flushed` or later, for a caller in `cell`, with its cell and name: its first slot
    /// cell's, waited for up to `wait` while it holds an older point. After a first-slot move, until the
    /// actor's next flush copies it, that database lacks it: then another cell's that holds it is read instead. A cached
    /// catalog may name a database that a split or merge retired, so an older point is read again before it is waited
    /// for: only the database the catalog names now is polled, never the one it replaced.
    async fn holding(
        &self,
        cell: &str,
        actor: &pb::Actor,
        parsed: &Actor,
        flushed: u64,
        wait: Duration,
    ) -> Result<(String, String, Arc<dyn Database>), Status> {
        let first = self.placement.first_cell(actor).await?;
        let opened = self.handle(cell, &first, parsed.hash()).await;
        if let Ok((name, db, is_writer)) = &opened {
            let held = match seq_in(db.as_ref(), parsed.name()).await {
                Ok(held) => held,
                Err(error) => {
                    self.forget(&first, name, db);
                    return Err(error);
                }
            };
            if held.is_some_and(|seq| seq >= flushed) {
                return Ok((first, name.clone(), db.clone()));
            }
            self.forget_catalog(&first);
            if held.is_some()
                && let Ok(Some(fresh)) = self.serving(&first, parsed.hash()).await
            {
                // An older point on the database the catalog still names is most likely a reader that has not seen the
                // last flush yet: reuse an open reader instead of reopening it (a behind local writer may have been
                // fenced and does not poll S3, so open a reader for it).
                if fresh == *name && !*is_writer {
                    if self
                        .caught_up(db.as_ref(), parsed.name(), flushed, wait)
                        .await
                        .is_ok()
                    {
                        return Ok((first, fresh, db.clone()));
                    }
                    self.forget(&first, name, db);
                } else {
                    self.readers.discard(name, db);
                    if let Ok(Some(reopened)) = self.readers.get(cell, &fresh).await {
                        if fresh == *name {
                            if self
                                .caught_up(reopened.as_ref(), parsed.name(), flushed, wait)
                                .await
                                .is_ok()
                            {
                                return Ok((first, fresh, reopened));
                            }
                            self.forget(&first, &fresh, &reopened);
                        } else {
                            // The catalog moved: the database it replaced is never written again, but this one may hold it.
                            match seq_in(reopened.as_ref(), parsed.name()).await {
                                Ok(Some(seq)) if seq >= flushed => {
                                    return Ok((first, fresh, reopened));
                                }
                                Ok(_) => self.forget(&first, &fresh, &reopened),
                                Err(error) => {
                                    self.forget(&first, &fresh, &reopened);
                                    return Err(error);
                                }
                            }
                        }
                    }
                }
            } else {
                self.readers.discard(name, db);
            }
        }
        if let Some(found) = self.elsewhere(cell, &first, parsed, flushed).await? {
            return Ok(found);
        }
        opened?;
        Err(Status::unavailable(
            "the range database reader is behind this slot",
        ))
    }

    /// A database of a cell other than `skip` holding the actor at `flushed` or later, with its cell and name. A cell
    /// that cannot be read is logged and forgotten, and does not hide the later ones; only when no cell qualified at
    /// all does a failure make the caller retry instead of concluding that none holds it, as in [`Cold::adopt`]. A
    /// cached catalog may name a database a split or merge retired, which never catches up: before a cell is passed
    /// over, its catalog is read again and the database it names now is checked for the sequence.
    async fn elsewhere(
        &self,
        cell: &str,
        skip: &str,
        actor: &Actor,
        flushed: u64,
    ) -> Result<Option<(String, String, Arc<dyn Database>)>, Status> {
        let mut failed: Option<Status> = None;
        for other in self.databases.cells().await.map_err(storage)? {
            if other == skip {
                continue;
            }
            let mut refreshed = false;
            loop {
                let name = match self.serving(&other, actor.hash()).await {
                    Ok(Some(name)) => name,
                    Ok(None) => break,
                    Err(error) => {
                        tracing::debug!(%error, %other, "reading a moved actor's catalog failed");
                        self.forget_catalog(&other);
                        failed = Some(storage(error));
                        break;
                    }
                };
                let db = match self.readers.get(cell, &name).await {
                    Ok(Some(db)) => db,
                    Ok(None) => break,
                    Err(error) => {
                        tracing::debug!(%error, database = %name, "opening a moved actor's database failed");
                        self.forget_catalog(&other);
                        failed = Some(storage(error));
                        break;
                    }
                };
                match seq_in(db.as_ref(), actor.name()).await {
                    Ok(Some(seq)) if seq >= flushed => return Ok(Some((other, name, db))),
                    Ok(_) if refreshed => break,
                    Ok(_) => {
                        // It may be only the catalog that is behind: read the cell's current one before counting
                        // this cell out.
                        self.forget(&other, &name, &db);
                        refreshed = true;
                    }
                    Err(error) => {
                        tracing::debug!(%error, database = %name, "reading a moved actor failed");
                        self.forget(&other, &name, &db);
                        break;
                    }
                }
            }
        }
        if let Some(failed) = failed {
            return Err(failed);
        }
        Ok(None)
    }

    /// Values of `keys` from the range database, at the slot's flushed point or later, for a caller in `cell`.
    /// `max_bytes` is the response-page budget left after the overlay's values.
    pub async fn get(
        &self,
        cell: &str,
        actor: &pb::Actor,
        flushed: u64,
        keys: &[Vec<u8>],
        max_bytes: usize,
    ) -> Result<Vec<Option<Vec<u8>>>, Status> {
        let parsed = Actor::new(actor).map_err(status)?;
        let (first, name, db) = self
            .holding(cell, actor, &parsed, flushed, BEHIND_WAIT)
            .await?;
        let read = async {
            let mut values = Vec::with_capacity(keys.len());
            let mut bytes = 0;
            let reader = &db;
            let stored: Vec<_> = keys.iter().map(|k| data_key(parsed.name(), k)).collect();
            let mut found = stream::iter(stored)
                .map(|key| async move { reader.get(&key).await })
                .buffered(READS);
            for key in keys {
                let value = found.next().await.expect("one result per key");
                let value = pb::Value {
                    key: key.clone(),
                    value: value.map_err(storage)?,
                };
                bytes += value.encoded_len() + 10;
                if bytes > max_bytes.min(crate::store::PAGE_BYTES) {
                    return Err(Status::out_of_range("read response exceeds the byte limit"));
                }
                values.push(value.value);
            }
            Ok(values)
        };
        let result = read.await;
        // A reply over the byte limit is the caller's to split: the database is healthy, and other actors share it.
        if result
            .as_ref()
            .is_err_and(|status| status.code() != tonic::Code::OutOfRange)
        {
            self.forget(&first, &name, &db);
        }
        result
    }

    /// Up to `limit` live entries of the actor from `start` in the range database, and whether more follow.
    pub async fn scan(
        &self,
        cell: &str,
        actor: &pb::Actor,
        flushed: u64,
        start: &[u8],
        limit: usize,
    ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, bool), Status> {
        let parsed = Actor::new(actor).map_err(status)?;
        let (first, name, db) = self
            .holding(cell, actor, &parsed, flushed, BEHIND_WAIT)
            .await?;
        let prefix = data_key(parsed.name(), b"");
        let read = async {
            let end = KeyRange::prefix(prefix.clone())
                .end
                .expect("an actor prefix ends in NUL, so it has an end");
            let (page, more) = db
                .page(&data_key(parsed.name(), start), &end, limit)
                .await
                .map_err(storage)?;
            Ok((
                page.into_iter()
                    .take(limit)
                    .map(|(k, v)| (k[prefix.len()..].to_vec(), v))
                    .collect(),
                more,
            ))
        };
        let result = read.await;
        if result.is_err() {
            self.forget(&first, &name, &db);
        }
        result
    }

    /// The actor's [`Meta`] from a range database that holds it at `at_least` or later: where a slot left behind skips
    /// to (S-06). `wait` bounds the wait for the first slot cell's reader, before other cells are tried.
    pub async fn meta(
        &self,
        cell: &str,
        actor: &pb::Actor,
        at_least: u64,
        wait: Duration,
    ) -> Result<Meta, Status> {
        let parsed = Actor::new(actor).map_err(status)?;
        let (first, name, db) = self.holding(cell, actor, &parsed, at_least, wait).await?;
        let read = async {
            let bytes = db
                .get(&meta_key(parsed.name()))
                .await
                .map_err(storage)?
                .ok_or_else(|| Status::unavailable("the range database does not hold the actor"))?;
            Meta::decode(&bytes).ok_or_else(|| Status::data_loss("an actor meta does not decode"))
        };
        let result = read.await;
        if result.is_err() {
            self.forget(&first, &name, &db);
        }
        result
    }
}

/// The sequence `db` holds the actor at, or `None` when it does not hold it.
async fn seq_in(db: &dyn Database, actor: &[u8]) -> Result<Option<u64>, Status> {
    match db.get(&meta_key(actor)).await.map_err(storage)? {
        Some(bytes) => Ok(Some(
            Meta::decode(&bytes)
                .ok_or_else(|| Status::data_loss("an actor meta does not decode"))?
                .seq,
        )),
        None => Ok(None),
    }
}

/// Merges a page of overlay records (deletes included) over a page of range database entries, both from the same start:
/// the overlay wins. Only keys up to the end of a page with more after it are certain, so the answer stops there.
/// Returns up to `limit` live values within `max_bytes` of encoded repeated `ScanReply.values`, whether more follow,
/// and where the next page starts. The caller reserves the answer envelope from the transport budget.
pub fn merge(
    overlay: Vec<pb::Value>,
    overlay_more: bool,
    stored: Vec<(Vec<u8>, Vec<u8>)>,
    stored_more: bool,
    limit: usize,
    max_bytes: usize,
) -> (Vec<pb::Value>, bool, Vec<u8>) {
    let cutoff = [
        overlay
            .last()
            .filter(|_| overlay_more)
            .map(|v| v.key.clone()),
        stored
            .last()
            .filter(|_| stored_more)
            .map(|(k, _)| k.clone()),
    ]
    .into_iter()
    .flatten()
    .min();
    let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> =
        stored.into_iter().map(|(k, v)| (k, Some(v))).collect();
    merged.extend(overlay.into_iter().map(|v| (v.key, v.value)));
    let mut more = cutoff.is_some();
    let mut values = Vec::new();
    // The last key consumed, deletes included: where the next page starts when the limit stops this one.
    let mut consumed = None;
    let mut bytes = 0;
    let mut stopped = false;
    for (key, value) in merged {
        if cutoff.as_ref().is_some_and(|c| key > *c) {
            break;
        }
        if let Some(value) = value {
            let value = pb::Value {
                key,
                value: Some(value),
            };
            let size = prost::encoding::message::encoded_len(2, &value);
            if values.len() == limit || bytes + size > max_bytes {
                more = true;
                stopped = true;
                break;
            }
            consumed = Some(value.key.clone());
            bytes += size;
            values.push(value);
        } else {
            consumed = Some(key);
        }
    }
    let after = |key: Vec<u8>| [key.as_slice(), &[0]].concat();
    let next = if stopped {
        consumed.map_or_else(Vec::new, after)
    } else {
        cutoff.map_or_else(Vec::new, after)
    };
    (values, more, next)
}
