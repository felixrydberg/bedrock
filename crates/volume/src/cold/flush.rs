//! Cold-tier writer lifecycle, flushing, deletion purging, first-slot adoption and owed truncation settlement.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};

use bedrock_lib::placement::{self, Directory};
use bedrock_lib::storage::namespace::Changes;
use bedrock_lib::storage::{Entry, KeyRange, StorageError};
use bedrock_lib::volume as pb;
use futures_util::{StreamExt, stream};
use tonic::Status;

use super::catalog::{Plan, maintainer, plan};
use super::db::{Database, Generation, RETIRED, Writer, database};
use super::meta::{Meta, data_key, meta_key, undecodable};
use super::{
    COPY_ATTEMPTS, Cold, FLUSH_BYTES, FLUSH_ROUNDS, KNOWN, Maintained, OPEN_ATTEMPTS, PURGE_ACTORS,
    PURGE_PAGE, SETTLE_ACTORS, SETTLE_CONCURRENCY, SETTLE_WAIT, close, status, storage,
};
use crate::store::{Actor, Pending};

/// Concurrent local slot fsyncs during flush truncation, purge unindexing, and owed settlement so RocksDB
/// group-commits across actors. Kept sequential under `cfg(madsim)` for deterministic execution.
#[cfg(not(madsim))]
const TRUNCATE_CONCURRENCY: usize = 16;
#[cfg(madsim)]
const TRUNCATE_CONCURRENCY: usize = 1;

impl Cold {
    /// One flush round: every range this node maintains, then the truncations other slots still owe. Ranges it no
    /// longer maintains are closed. Errors are logged per range; one range's trouble does not hold up the others.
    pub async fn tick(&self, directory: &Directory) {
        *self.mark.lock().unwrap_or_else(PoisonError::into_inner) = self.store.unflushed();
        let ranges: Vec<(u64, u64)> = placement::ranges(directory)
            .filter(|&(_, owners)| maintainer(owners) == Some(self.node.as_str()))
            .map(|(span, _)| span)
            .collect();
        let stale: Vec<Arc<Maintained>> = {
            let mut writers = self.writers.lock().unwrap_or_else(PoisonError::into_inner);
            let gone: Vec<(u64, u64)> = writers
                .keys()
                .filter(|span| !ranges.contains(span))
                .copied()
                .collect();
            gone.iter()
                .filter_map(|span| writers.remove(span))
                .collect()
        };
        for maintained in stale {
            close(&maintained.name, maintained.db.as_ref()).await;
        }
        self.behind
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|span, _| ranges.contains(span));
        let now = bedrock_lib::monotonic_now();
        self.fenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|span, until| ranges.contains(span) && now < *until);
        for &(start, end) in &ranges {
            // Whether the last round left slot logs unflushed; purge work left over does not count. Unknown while the
            // writer waits out a fence, which keeps the lag as it was.
            let mut caught_up = Some(false);
            for _ in 0..FLUSH_ROUNDS {
                match self.flush(start, end).await {
                    Ok(Some((more, backlog))) => {
                        caught_up = Some(!backlog);
                        if !more {
                            break;
                        }
                    }
                    Ok(None) => {
                        caught_up = None;
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(%error, start, end, "range flush failed");
                        caught_up = Some(false);
                        break;
                    }
                }
            }
            let mut behind = self.behind.lock().unwrap_or_else(PoisonError::into_inner);
            match caught_up {
                Some(true) => {
                    behind.remove(&(start, end));
                }
                Some(false) => {
                    behind
                        .entry((start, end))
                        .or_insert_with(bedrock_lib::monotonic_now);
                }
                None => {}
            }
        }
        self.settle().await;
        self.readers.sweep().await;
    }

    /// Opens the database of span `[start, end)` as writer, unless it was fenced less than [`super::FENCED_WAIT`] ago.
    /// When the span has no database of its own, creates one from the databases serving it now (a split or merge).
    async fn open(&self, start: u64, end: u64) -> Result<Option<Maintained>, StorageError> {
        let now = bedrock_lib::monotonic_now();
        if self
            .fenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(start, end))
            .is_some_and(|until| now < *until)
        {
            return Ok(None);
        }
        let mut retired = false;
        for _ in 0..OPEN_ATTEMPTS {
            let (catalog, version) = self.databases.catalog(&self.cell).await?;
            let db = match plan(&catalog, start, end, retired) {
                Plan::Open(db) => db,
                Plan::Create {
                    catalog,
                    db,
                    sources,
                    rest,
                } => {
                    let name = database(&self.cell, &db);
                    self.retire(&name, &sources).await?;
                    let named = |sources: &[(Generation, u64, u64)]| -> Vec<(String, u64, u64)> {
                        sources
                            .iter()
                            .map(|(source, s, e)| (database(&self.cell, source), *s, *e))
                            .collect()
                    };
                    if !sources.is_empty() {
                        self.databases.create_clone(&name, &named(&sources)).await?;
                    }
                    if let Some((above, source)) = rest {
                        // Its source is among `sources`, so it is retired already.
                        self.databases
                            .create_clone(&database(&self.cell, &above), &named(&[source]))
                            .await?;
                    }
                    if !self
                        .databases
                        .put_catalog(&self.cell, &catalog, version)
                        .await?
                    {
                        // Another change won; this clone is never written.
                        continue;
                    }
                    db
                }
            };
            let name = database(&self.cell, &db);
            let writer = self.databases.open(&name).await?;
            if writer.get(RETIRED).await?.is_some() {
                // A clone that took it never replaced the catalog: take it over with a clone of its own.
                close(&name, writer.as_ref()).await;
                retired = true;
                continue;
            }
            return Ok(Some(Maintained {
                name,
                db: writer,
                known: tokio::sync::Mutex::default(),
            }));
        }
        Err(StorageError::Unavailable(
            bedrock_lib::storage::ErrorContext {
                engine: "volume",
                instance: format!("{}/{start:016x}-{end:016x}", self.cell),
                file: None,
                partition: None,
                detail: "the catalog kept changing while opening".into(),
            },
        ))
    }

    /// Fences every source and marks it retired, so nothing written to it after this point can be missing from a clone:
    /// a writer that opened before the mark makes the mark fail, and one that opens after it finds it.
    async fn retire(
        &self,
        clone: &str,
        sources: &[(Generation, u64, u64)],
    ) -> Result<(), StorageError> {
        for (source, _, _) in sources {
            let name = database(&self.cell, source);
            let writer = self.databases.open(&name).await?;
            let marked = writer
                .commit(vec![(RETIRED.to_vec(), Some(clone.as_bytes().to_vec()))])
                .await;
            close(&name, writer.as_ref()).await;
            marked?;
        }
        Ok(())
    }

    /// The actor's flushed point in `maintained`'s database, read once.
    async fn known(
        db: &dyn Writer,
        known: &mut BTreeMap<Vec<u8>, Meta>,
        actor: &[u8],
    ) -> Result<Meta, StorageError> {
        if let Some(meta) = known.get(actor) {
            return Ok(*meta);
        }
        let meta = match db.get(&meta_key(actor)).await? {
            Some(bytes) => Meta::decode(&bytes).ok_or_else(undecodable)?,
            None => Meta::default(),
        };
        if known.len() >= KNOWN {
            // The cache only saves a read per actor; starting it over costs that read, not unbounded memory.
            known.clear();
        }
        known.insert(actor.to_vec(), meta);
        Ok(meta)
    }

    /// The actor's meta and keys from the database of another cell that holds it at `flushed` or later. `None` when no
    /// cell holds it that far. A cell that cannot be read is logged and forgotten, and does not hide the others; only
    /// when no cell qualified at all does a failure make the caller retry instead of concluding that none holds it.
    pub(super) async fn adopt(
        &self,
        actor: &Actor,
        flushed: u64,
    ) -> Result<Option<(Meta, Vec<Entry>)>, Status> {
        let mut best: Option<(Meta, Vec<Entry>)> = None;
        let mut failed: Option<Status> = None;
        for cell in self.databases.cells().await.map_err(storage)? {
            if cell == self.cell {
                continue;
            }
            let name = match self.serving(&cell, actor.hash()).await {
                Ok(Some(name)) => name,
                Ok(None) => continue,
                Err(error) => {
                    tracing::debug!(%error, %cell, "reading a moved actor's catalog failed");
                    self.forget_catalog(&cell);
                    failed = Some(storage(error));
                    continue;
                }
            };
            let db = match self.readers.get(&self.cell, &name).await {
                Ok(Some(db)) => db,
                Ok(None) => continue,
                Err(error) => {
                    tracing::debug!(%error, database = %name, "opening a moved actor's database failed");
                    self.forget_catalog(&cell);
                    failed = Some(storage(error));
                    continue;
                }
            };
            let copied = copy(db.as_ref(), actor.name()).await;
            match copied {
                Ok(Some((meta, keys)))
                    if meta.seq >= flushed
                        && best.as_ref().is_none_or(|(b, _)| meta.seq > b.seq) =>
                {
                    best = Some((meta, keys));
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::debug!(%error, database = %name, "reading a moved actor failed");
                    self.forget(&cell, &name, &db);
                }
            }
        }
        if let Some(found) = best {
            return Ok(Some(found));
        }
        if let Some(failed) = failed {
            return Err(failed);
        }
        // A catalog read before the move may name a database the actor has left: read them again next time.
        self.catalogs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        Ok(None)
    }

    /// Flushes one batch of range `[start, end)` into `name` and truncates what it holds. Returns whether more work
    /// waits than one batch took, and whether that includes slot logs left unflushed (#127 / S-19's flush lag), not only
    /// purges; `None` while the writer waits out a fence.
    pub(super) async fn flush(&self, start: u64, end: u64) -> Result<Option<(bool, bool)>, Status> {
        let span = (start, end);
        // Only the flush loop opens writers, so no other open of the span races this one.
        let maintained = match self.writer(span) {
            Some(maintained) => maintained,
            None => match self.open(start, end).await.map_err(storage)? {
                Some(opened) => {
                    let opened = Arc::new(opened);
                    self.writers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(span, opened.clone());
                    opened
                }
                None => return Ok(None),
            },
        };
        let mut known_points = maintained.known.lock().await;
        let mut batch: Changes = Vec::new();
        let mut bytes = 0;
        let mut written = Vec::new();
        let mut truncate = Vec::new();
        let mut more = false;
        let mut backlog = false;
        // Deleted actors whose grace period ended (S-05b): point deletes of their keys join this batch, so deletion
        // adds no commit of its own. Once they are durable the tombstone leaves the expiry index; it stays itself.
        let before = bedrock_lib::wall_ms().saturating_sub(self.grace.as_millis() as u64);
        let store = self.store.clone();
        let expired =
            crate::serve::blocking(move || store.expired(start, end, before, PURGE_ACTORS))
                .await?
                .map_err(status)?;
        more |= expired.len() == PURGE_ACTORS;
        let mut purged = Vec::new();
        for (actor, deleted) in expired {
            if bytes >= FLUSH_BYTES {
                more = true;
                break;
            }
            let parsed = Actor::new(&actor).map_err(status)?;
            if !self.placement.first_here(&actor).await? {
                // Its first slot's cell purges it; this node never will.
                let store = self.store.clone();
                crate::serve::blocking(move || store.unindex(&parsed, deleted))
                    .await?
                    .map_err(status)?;
                continue;
            }
            // One page per batch: what this batch deletes is gone from the next scan, so a later batch takes the next
            // page. Only the batch that empties the prefix unindexes the tombstone.
            let end = KeyRange::prefix(parsed.name().to_vec())
                .end
                .expect("an actor prefix ends in NUL, so it has an end");
            let keys = maintained
                .db
                .scan(parsed.name(), &end, PURGE_PAGE)
                .await
                .map_err(|e| self.failed(span, e))?;
            bytes += keys.iter().map(|(k, _)| k.len() as u64).sum::<u64>();
            let full = keys.len() == PURGE_PAGE;
            batch.extend(keys.into_iter().map(|(key, _)| (key, None)));
            if full {
                more = true;
                break;
            }
            purged.push((parsed, deleted));
        }
        for actor in self.store.dirty(start, end) {
            if bytes >= FLUSH_BYTES {
                more = true;
                backlog = true;
                break;
            }
            if !self.placement.first_here(&actor).await? {
                continue;
            }
            let parsed = Actor::new(&actor).map_err(status)?;
            let store = self.store.clone();
            let pending = {
                let parsed = parsed.clone();
                crate::serve::blocking(move || store.pending(&parsed, FLUSH_BYTES))
                    .await?
                    .map_err(status)?
            };
            let Some(pending) = pending else { continue };
            let mut known = Self::known(maintained.db.as_ref(), &mut known_points, parsed.name())
                .await
                .map_err(|e| self.failed(span, e))?;
            if pending.flushed > known.seq {
                // Flushed in another cell's database: its first slot moved here. Copy it from there first.
                match self.adopt(&parsed, pending.flushed).await? {
                    Some((meta, keys)) => {
                        let held = all(maintained.db.as_ref(), parsed.name())
                            .await
                            .map_err(|e| self.failed(span, e))?;
                        let copied = replace(held, keys, meta, parsed.name());
                        bytes += copied
                            .iter()
                            .map(|(k, v)| (k.len() + v.as_ref().map_or(0, Vec::len)) as u64)
                            .sum::<u64>();
                        batch.extend(copied);
                        known = meta;
                        written.push((
                            parsed.name().to_vec(),
                            meta,
                            actor.clone(),
                            meta.seq.min(pending.through),
                        ));
                    }
                    None => {
                        // The slot dropped entries no database holds: never write over that gap.
                        tracing::error!(database = %maintained.name, "a slot is flushed beyond its range database");
                        // Its slot log stays unflushed: that is flush lag.
                        backlog = true;
                        continue;
                    }
                }
            }
            more |= pending.more;
            backlog |= pending.more;
            if pending.through <= known.seq {
                truncate.push((actor, pending.through));
                continue;
            }
            bytes += pending.bytes();
            // Later writes of a key in one batch win, so these go over a copy.
            add(&mut batch, parsed.name(), &pending);
            written.push((
                parsed.name().to_vec(),
                meta(&pending),
                actor,
                pending.through,
            ));
        }
        if !batch.is_empty() {
            if let Err(error) = maintained.db.commit(batch).await {
                return Err(self.failed(span, error));
            }
            for (key, meta, actor, through) in written {
                known_points.insert(key, meta);
                truncate.push((actor, through));
            }
            // An adopted actor is listed twice when its pending changes went over the copy: truncate once, the furthest.
            truncate.sort_by(|a, b| a.0.id.cmp(&b.0.id).then(b.1.cmp(&a.1)));
            truncate.dedup_by(|a, b| a.0 == b.0);
        }
        for (parsed, _) in &purged {
            known_points.remove(parsed.name());
        }
        drop(known_points);
        let mut truncations = stream::iter(
            truncate
                .into_iter()
                .map(|(actor, through)| self.truncate(actor, through)),
        )
        .buffered(TRUNCATE_CONCURRENCY);
        while let Some(result) = truncations.next().await {
            result?;
        }
        // The deletes are durable (or there were none): the tombstone leaves the expiry index.
        let mut unindexes = stream::iter(purged.into_iter().map(|(parsed, deleted)| {
            let store = self.store.clone();
            async move {
                crate::serve::blocking(move || store.unindex(&parsed, deleted))
                    .await?
                    .map_err(status)
            }
        }))
        .buffered(TRUNCATE_CONCURRENCY);
        while let Some(result) = unindexes.next().await {
            result?;
        }
        Ok(Some((more, backlog)))
    }

    /// Truncates the actor's own slot here and records that its other slots owe the same, which [`Cold::settle`] asks of
    /// them. The record is stored with the truncation, so a restart or a range handoff keeps it.
    async fn truncate(&self, actor: pb::Actor, through: u64) -> Result<(), Status> {
        let parsed = Actor::new(&actor).map_err(status)?;
        let store = self.store.clone();
        crate::serve::blocking(move || store.truncate_owing(&parsed, through))
            .await?
            .map_err(status)?;
        Ok(())
    }

    /// Retries the truncations other slots still owe. One tick asks at most [`SETTLE_ACTORS`] of them,
    /// [`SETTLE_CONCURRENCY`] at a time and for at most [`SETTLE_WAIT`], so a slow or hanging slot holds up the flush for
    /// at most one call's worth of time. The next tick starts after the last actor asked, so an actor that keeps failing
    /// does not starve the ones after it; one that succeeded is settled unless a newer flush raised the obligation
    /// meanwhile.
    async fn settle(&self) {
        let mut owed = self.store.owed();
        if owed.is_empty() {
            return;
        }
        let cursor = self
            .settle_cursor
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let start = cursor.as_deref().map_or(0, |cursor| {
            owed.partition_point(|(actor, _)| {
                owed_key(actor).is_some_and(|key| key.as_slice() <= cursor)
            })
        });
        let len = owed.len();
        owed.rotate_left(start % len);
        let mut owed = owed.into_iter().take(SETTLE_ACTORS);
        let deadline = bedrock_lib::monotonic_now() + SETTLE_WAIT;
        let mut tried = None;
        loop {
            let remaining = deadline.saturating_duration_since(bedrock_lib::monotonic_now());
            if remaining.is_zero() {
                break;
            }
            let chunk: Vec<(pb::Actor, u64)> = owed.by_ref().take(SETTLE_CONCURRENCY).collect();
            let Some(last) = chunk.last() else {
                break;
            };
            // These actors count as tried even when a call hangs: the cursor moves past them, so later ones are served.
            tried = owed_key(&last.0);
            let joined = stream::iter(chunk.into_iter().map(|(actor, through)| async move {
                let asked = self.placement.truncate_others(&actor, through).await;
                (actor, through, asked)
            }))
            .buffer_unordered(SETTLE_CONCURRENCY)
            .collect::<Vec<_>>();
            match tokio::time::timeout(remaining, joined).await {
                Ok(results) => {
                    stream::iter(
                        results.into_iter().map(|(actor, through, asked)| {
                            self.settle_actor(actor, through, asked)
                        }),
                    )
                    .buffered(TRUNCATE_CONCURRENCY)
                    .for_each(|()| async {})
                    .await;
                }
                Err(_) => {
                    tracing::debug!("owed slot truncations did not finish within the tick");
                    break;
                }
            }
        }
        if let Some(tried) = tried {
            *self
                .settle_cursor
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(tried);
        }
    }

    /// Settles an owed truncation once the actor's other slots reported it done; otherwise it stays owed.
    async fn settle_actor(&self, actor: pb::Actor, through: u64, asked: Result<bool, Status>) {
        match asked {
            Ok(true) => {
                let Ok(parsed) = Actor::new(&actor) else {
                    return;
                };
                let store = self.store.clone();
                let settled = crate::serve::blocking(move || store.settle(&parsed, through)).await;
                if let Ok(Err(error)) = settled {
                    tracing::warn!(error = ?error, "settling a slot truncation failed");
                }
            }
            Ok(false) => {}
            Err(error) => tracing::debug!(%error, "a slot truncation is still owed"),
        }
    }
}

/// The key [`crate::store::Store::owed`] orders an actor by, as its range database keys it.
fn owed_key(actor: &pb::Actor) -> Option<Vec<u8>> {
    Actor::new(actor).ok().map(|actor| actor.name().to_vec())
}

fn meta(pending: &Pending) -> Meta {
    Meta {
        seq: pending.through,
        epoch: pending.epoch,
        alarm: pending.alarm,
        moved: pending.moved.map(|m| (m.seq, m.epoch)),
    }
}

fn add(batch: &mut Changes, actor: &[u8], pending: &Pending) {
    for (key, value) in &pending.changes {
        batch.push((data_key(actor, key), value.clone()));
    }
    batch.push((meta_key(actor), Some(meta(pending).encode())));
}

/// Changes that make the actor's keys in a database, `held`, equal to `keys` at `meta`: keys the source no longer has
/// are deleted.
fn replace(held: Vec<Entry>, keys: Vec<Entry>, meta: Meta, actor: &[u8]) -> Changes {
    let mut changes: BTreeMap<Vec<u8>, Option<Vec<u8>>> =
        held.into_iter().map(|(key, _)| (key, None)).collect();
    changes.extend(keys.into_iter().map(|(key, value)| (key, Some(value))));
    changes.insert(meta_key(actor), Some(meta.encode()));
    changes.into_iter().collect()
}

/// Every key of `actor` in `db`.
async fn all(db: &dyn Database, actor: &[u8]) -> Result<Vec<Entry>, StorageError> {
    let end = KeyRange::prefix(actor.to_vec())
        .end
        .expect("an actor prefix ends in NUL, so it has an end");
    let mut from = actor.to_vec();
    let mut entries = Vec::new();
    loop {
        let page = db.scan(&from, &end, 1000).await?;
        let Some((last, _)) = page.last() else {
            return Ok(entries);
        };
        from = [last.as_slice(), &[0]].concat();
        entries.extend(page);
    }
}

/// The actor's meta and other keys in `db`, as of one flush: the meta read before and after the keys agree, and every
/// flush of the actor changes it.
async fn copy(db: &dyn Database, actor: &[u8]) -> Result<Option<(Meta, Vec<Entry>)>, StorageError> {
    let meta = meta_key(actor);
    for _ in 0..COPY_ATTEMPTS {
        let Some(before) = db.get(&meta).await? else {
            return Ok(None);
        };
        let keys = all(db, actor).await?;
        if db.get(&meta).await?.as_ref() == Some(&before) {
            let decoded = Meta::decode(&before).ok_or_else(undecodable)?;
            return Ok(Some((
                decoded,
                keys.into_iter().filter(|(k, _)| *k != meta).collect(),
            )));
        }
    }
    Err(StorageError::Unavailable(
        bedrock_lib::storage::ErrorContext {
            engine: "volume",
            instance: String::new(),
            file: None,
            partition: None,
            detail: "the actor kept changing while it was copied".into(),
        },
    ))
}
