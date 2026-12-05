//! Atomic event/state persistence (#11 / B-11). The Raft writer (#75 / B-09b) persists committed batches with the Raft
//! position they represent; its durable mode acknowledges after remote durability.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use serde::Deserialize;
use tokio::sync::Mutex;

use super::Event;
use super::pb;
use crate::storage::namespace::{
    Changes, NamespaceDatabase, NamespaceFactory, NamespaceReader, NamespaceScan, valid_identity,
};
use crate::storage::{
    Entry, ErrorContext, KeyRange, StorageEngine, StorageError, StorageResult, WriteBatch,
};

pub const DEFAULT_RETENTION_MS: u64 = 86_400_000;
/// The layout of namespace databases this code writes; customer-KV directory records note it (#56 / B-25).
pub const FORMAT_VERSION: u32 = 2;
const META_KEY: &[u8] = b"m";

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Retention {
    pub event_retention_ms: u64,
    pub retry_retention_ms: u64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            event_retention_ms: DEFAULT_RETENTION_MS,
            retry_retention_ms: DEFAULT_RETENTION_MS,
        }
    }
}

impl Retention {
    pub fn validate(&self) -> StorageResult<()> {
        if self.event_retention_ms == 0 || self.retry_retention_ms == 0 {
            return Err(StorageError::Unsupported(context(
                "retention",
                "event and retry retention must be positive",
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Committed {
    pub event: Event,
    pub retry_key: Option<String>,
    pub retry_expires_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryRecord {
    pub sequence: u64,
    pub expires_at: u64,
}

/// Live retry records. They are kept for a whole retention period, so nothing per-commit may walk them: this indexes them
/// by expiry, and ending them costs only what expires.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Retries {
    records: BTreeMap<String, RetryRecord>,
    expiries: BTreeSet<(u64, String)>,
}

impl Retries {
    pub fn get(&self, key: &str) -> Option<&RetryRecord> {
        self.records.get(key)
    }

    pub fn insert(&mut self, key: String, record: RetryRecord) {
        self.expiries.insert((record.expires_at, key.clone()));
        if let Some(old) = self.records.insert(key.clone(), record.clone())
            && old.expires_at != record.expires_at
        {
            self.expiries.remove(&(old.expires_at, key));
        }
    }

    /// Removes every record expired by `now` and returns their keys.
    pub fn expire(&mut self, now: u64) -> Vec<String> {
        let mut expired = Vec::new();
        while self.expiries.first().is_some_and(|(at, _)| *at <= now) {
            if let Some((_, key)) = self.expiries.pop_first() {
                self.records.remove(&key);
                expired.push(key);
            }
        }
        expired
    }
}

impl From<BTreeMap<String, RetryRecord>> for Retries {
    fn from(records: BTreeMap<String, RetryRecord>) -> Self {
        let mut retries = Retries::default();
        for (key, record) in records {
            retries.insert(key, record);
        }
        retries
    }
}

#[derive(Clone, Debug)]
pub struct Progress {
    pub sequence: u64,
    pub committed_at: u64,
    pub retries: BTreeMap<String, RetryRecord>,
    pub pruned_through: u64,
    pub raft: Option<RaftPosition>,
}

/// What [`Materialized::persist`] made durable. It leaves out the retries, because copying them costs a commit as much as
/// they number: the caller knows which ones it just added.
#[derive(Clone, Copy, Debug)]
pub struct Persisted {
    pub sequence: u64,
    pub committed_at: u64,
    pub pruned_through: u64,
    pub raft: Option<RaftPosition>,
}

/// The namespace's progress as this handle last wrote or read it. Taken out while a change is under way and put back only
/// after the write succeeded, so an error leaves nothing to trust and the next call reads the store.
struct Tracked {
    sequence: u64,
    committed_at: u64,
    retries: Retries,
    pruned_through: u64,
    raft: Option<RaftPosition>,
}

impl From<View> for Tracked {
    fn from(view: View) -> Self {
        Tracked {
            sequence: view.sequence,
            committed_at: view.committed_at,
            retries: view.retries.into(),
            pruned_through: view.pruned_through,
            raft: view.raft,
        }
    }
}

/// Covered committed Raft log position, independent of namespace/engine sequences.
/// A native recovery checkpoint must also retain Raft membership before log purge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftPosition {
    pub index: u64,
    pub term: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct View {
    pub dataset: String,
    pub namespace: String,
    pub sequence: u64,
    pub committed_at: u64,
    pub retries: BTreeMap<String, RetryRecord>,
    pub values: BTreeMap<Vec<u8>, Vec<u8>>,
    pub pruned_through: u64,
    pub raft: Option<RaftPosition>,
}

impl View {
    /// Installs a coherent view into one physical namespace range in a pushed dataset's engine.
    pub fn install(
        &self,
        engine: &(impl StorageEngine + ?Sized),
        namespace: &str,
        prefix: KeyRange,
    ) -> StorageResult<()> {
        let invalid = |detail: &str| {
            StorageError::Unavailable(ErrorContext {
                engine: "materialized",
                instance: format!("{}/{}", self.dataset, self.namespace),
                file: None,
                partition: None,
                detail: detail.into(),
            })
        };
        if namespace != self.namespace
            || engine
                .revision(namespace)?
                .is_some_and(|revision| revision > self.sequence)
        {
            return Err(invalid(
                "namespace mismatch or target older than installed state",
            ));
        }
        let mut batch = WriteBatch::default();
        batch.delete_range(prefix.clone());
        for (key, value) in &self.values {
            let physical = [prefix.start.as_slice(), key.as_slice()].concat();
            if !prefix.contains(&physical) {
                return Err(invalid(
                    "namespace key is outside supplied installation range",
                ));
            }
            batch.put(physical, value.clone());
        }
        batch.set_revision(namespace, self.sequence);
        engine.write(batch)
    }
}

#[derive(Clone, PartialEq, Message)]
struct StateRecord {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(string, tag = "2")]
    dataset: String,
    #[prost(string, tag = "3")]
    namespace: String,
    #[prost(uint64, tag = "4")]
    sequence: u64,
    #[prost(uint64, tag = "5")]
    committed_at: u64,
    #[prost(uint64, optional, tag = "6")]
    raft_index: Option<u64>,
    #[prost(uint64, optional, tag = "7")]
    raft_term: Option<u64>,
    #[prost(uint64, tag = "8")]
    pruned_through: u64,
}

#[derive(Clone, PartialEq, Message)]
struct StoredEvent {
    #[prost(message, optional, tag = "1")]
    event: Option<pb::Event>,
    #[prost(string, optional, tag = "2")]
    retry_key: Option<String>,
    #[prost(uint64, tag = "3")]
    retry_expires_at: u64,
}

#[derive(Clone, PartialEq, Message)]
struct StoredRetry {
    #[prost(uint64, tag = "1")]
    sequence: u64,
    #[prost(uint64, tag = "2")]
    expires_at: u64,
}

pub struct Materialized {
    db: Arc<dyn NamespaceDatabase>,
    dataset: String,
    namespace: String,
    tracked: Mutex<Option<Tracked>>,
}

/// A coherent live-key export. Its pages retain the original boundary while writes continue.
pub struct Snapshot {
    pub sequence: u64,
    pub committed_at: u64,
    entries: Box<dyn NamespaceScan>,
    last: Option<Vec<u8>>,
    instance: String,
}

impl Snapshot {
    /// At most 256 rows, stopping after 64 KiB of key/value data (or one larger row).
    /// An empty page marks the end; no event history or retry records are exported.
    /// A read error or cancelled page invalidates the export; discard this snapshot.
    pub async fn next_page(&mut self) -> StorageResult<Vec<Entry>> {
        let mut page = Vec::new();
        let mut bytes = 0;
        while page.len() < 256 && bytes < 64 * 1024 {
            let Some((key, value)) = self.entries.next().await? else {
                break;
            };
            let raw = key.strip_prefix(b"v").filter(|raw| !raw.is_empty());
            if self.sequence == 0
                || raw.is_none()
                || self.last.as_ref().is_some_and(|last| *last >= key)
            {
                return Err(StorageError::Corruption(context(
                    &self.instance,
                    "invalid snapshot value key or revision",
                )));
            }
            let raw = raw.unwrap().to_vec();
            self.last = Some(key);
            bytes += raw.len() + value.len();
            page.push((raw, value));
        }
        Ok(page)
    }
}

fn context(instance: &str, detail: impl Into<String>) -> ErrorContext {
    ErrorContext {
        engine: "namespace",
        instance: instance.into(),
        file: None,
        partition: None,
        detail: detail.into(),
    }
}

pub(crate) fn validate_scope(dataset: &str, namespace: &str) -> StorageResult<()> {
    if !valid_identity(dataset) || !valid_identity(namespace) {
        return Err(StorageError::Unsupported(context(
            "namespace",
            "invalid dataset or namespace identity",
        )));
    }
    let fixed = crate::placement::namespaces(dataset);
    if !fixed.is_empty() && !fixed.contains(&namespace) {
        // Named, since a persisted one stops `Writer::open` until it is removed.
        return Err(StorageError::Unsupported(context(
            "namespace",
            format!("{dataset}/{namespace} is not one of the dataset's fixed namespaces"),
        )));
    }
    Ok(())
}

/// The validated `m` record: what a namespace's stored state represents.
struct State {
    sequence: u64,
    committed_at: u64,
    pruned_through: u64,
    raft: Option<RaftPosition>,
}

fn decode_state(dataset: &str, namespace: &str, value: &[u8]) -> StorageResult<State> {
    let corrupt =
        |detail: &str| StorageError::Corruption(context(&format!("{dataset}/{namespace}"), detail));
    let record = StateRecord::decode(value)
        .map_err(|_| corrupt("namespace metadata is not valid protobuf"))?;
    if record.version != FORMAT_VERSION
        || record.dataset != dataset
        || record.namespace != namespace
        || record.sequence == 0
    {
        return Err(corrupt(
            "invalid namespace metadata version, scope or revision",
        ));
    }
    let raft = match (record.raft_index, record.raft_term) {
        (None, None) => None,
        (Some(index), Some(term)) if index > 0 => Some(RaftPosition { index, term }),
        _ => return Err(corrupt("invalid represented Raft position")),
    };
    if record.pruned_through > record.sequence {
        return Err(corrupt("retained-event boundary exceeds revision"));
    }
    Ok(State {
        sequence: record.sequence,
        committed_at: record.committed_at,
        pruned_through: record.pruned_through,
        raft,
    })
}

fn key(prefix: u8, raw: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(raw.len() + 1);
    encoded.push(prefix);
    encoded.extend_from_slice(raw);
    encoded
}

impl Materialized {
    pub async fn open(
        factory: &dyn NamespaceFactory,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Self> {
        let materialized = Self {
            db: factory.open(dataset, namespace).await?,
            dataset: dataset.into(),
            namespace: namespace.into(),
            tracked: Mutex::new(None),
        };
        match materialized.read_progress().await {
            Ok(view) => *materialized.tracked.lock().await = Some(view.into()),
            Err(error) => {
                let _ = materialized.db.close().await;
                return Err(error);
            }
        }
        Ok(materialized)
    }

    /// The tracked progress, read from the store if a failure dropped it.
    async fn take_tracked(&self, tracked: &mut Option<Tracked>) -> StorageResult<Tracked> {
        match tracked.take() {
            Some(tracked) => Ok(tracked),
            None => Ok(self.read_progress().await?.into()),
        }
    }

    fn corrupt(&self, detail: impl Into<String>) -> StorageError {
        StorageError::Corruption(context(
            &format!("{}/{}", self.dataset, self.namespace),
            detail,
        ))
    }

    async fn read_view(&self) -> StorageResult<View> {
        let entries = self.db.scan(b"").await?;
        let view = self.decode_view(entries)?;
        self.events_locked(&view).await?;
        Ok(view)
    }

    // Applying/publishing need revision and retry metadata, not all namespace values.
    async fn read_progress(&self) -> StorageResult<View> {
        let Some(metadata) = self.db.get(META_KEY).await? else {
            // A genuinely new database is empty; data without atomic metadata is corruption.
            return self.read_view().await;
        };
        let mut entries = self.db.scan(b"r").await?;
        entries.push((META_KEY.to_vec(), metadata));
        self.decode_view(entries)
    }

    fn decode_view(&self, entries: Vec<Entry>) -> StorageResult<View> {
        let mut has_events = false;
        let mut view = View {
            dataset: self.dataset.clone(),
            namespace: self.namespace.clone(),
            sequence: 0,
            committed_at: 0,
            retries: BTreeMap::new(),
            values: BTreeMap::new(),
            pruned_through: 0,
            raft: None,
        };
        let mut metadata = None;
        for (encoded, value) in entries {
            match encoded.as_slice() {
                [b'm'] => {
                    if metadata.is_some() {
                        return Err(self.corrupt("duplicate namespace metadata"));
                    }
                    metadata = Some(decode_state(&self.dataset, &self.namespace, &value)?);
                }
                [b'v', raw @ ..] if !raw.is_empty() => {
                    if view.values.insert(raw.to_vec(), value).is_some() {
                        return Err(self.corrupt("duplicate value key"));
                    }
                }
                [b'e', raw @ ..] if raw.len() == 8 => {
                    has_events = true;
                    self.decode_event(&encoded, &value)?;
                }
                [b'r', raw @ ..] => {
                    let retry_key = String::from_utf8(raw.to_vec())
                        .map_err(|_| self.corrupt("retry key is not UTF-8"))?;
                    let retry = StoredRetry::decode(value.as_slice())
                        .map_err(|_| self.corrupt("retry record is not valid protobuf"))?;
                    if view
                        .retries
                        .insert(
                            retry_key,
                            RetryRecord {
                                sequence: retry.sequence,
                                expires_at: retry.expires_at,
                            },
                        )
                        .is_some()
                    {
                        return Err(self.corrupt("duplicate retry key"));
                    }
                }
                _ => return Err(self.corrupt("invalid materialized record key")),
            }
        }
        match metadata {
            Some(state) => {
                view.sequence = state.sequence;
                view.committed_at = state.committed_at;
                view.pruned_through = state.pruned_through;
                view.raft = state.raft;
            }
            None if has_events || !view.values.is_empty() || !view.retries.is_empty() => {
                return Err(self.corrupt("namespace data has no atomic revision metadata"));
            }
            None => {}
        }
        if (view.sequence == 0 && (!view.values.is_empty() || !view.retries.is_empty()))
            || view.retries.values().any(|retry| {
                retry.sequence == 0
                    || retry.sequence > view.sequence
                    || retry.expires_at <= view.committed_at
            })
        {
            return Err(self.corrupt("invalid retry revision/expiry or zero-revision data"));
        }
        Ok(view)
    }

    /// Reads through this handle, which fails `Fenced` once another writer has taken the store; never reopens it.
    pub async fn owned(&self) -> StorageResult<()> {
        self.db.get(META_KEY).await.map(|_| ())
    }

    pub async fn view(&self) -> StorageResult<View> {
        let _guard = self.tracked.lock().await;
        self.read_view().await
    }

    pub async fn snapshot(&self, lifetime: Duration) -> StorageResult<Snapshot> {
        let mut slot = self.tracked.lock().await;
        let progress = self.take_tracked(&mut slot).await?;
        let (sequence, committed_at) = (progress.sequence, progress.committed_at);
        *slot = Some(progress);
        // Hold the mutation gate until both the boundary and native snapshot are captured.
        let entries = self.db.snapshot(b"v", lifetime).await?;
        Ok(Snapshot {
            sequence,
            committed_at,
            entries,
            last: None,
            instance: format!("{}/{}", self.dataset, self.namespace),
        })
    }

    pub async fn progress(&self) -> StorageResult<Progress> {
        let mut slot = self.tracked.lock().await;
        let view = self.take_tracked(&mut slot).await?;
        let progress = Progress {
            sequence: view.sequence,
            committed_at: view.committed_at,
            retries: view.retries.records.clone(),
            pruned_through: view.pruned_through,
            raft: view.raft,
        };
        *slot = Some(view);
        Ok(progress)
    }

    /// Buffers `entries` without flushing: not durable, so nothing may acknowledge it. [`Self::persist`] is the write
    /// path (it applies and flushes, and with no entries flushes what is buffered); this stages a batch for the
    /// buffered-versus-durable storage tests.
    pub async fn apply(&self, entries: &[Committed]) -> StorageResult<()> {
        let mut slot = self.tracked.lock().await;
        self.apply_locked(&mut slot, entries, None).await
    }

    /// The writer's persistence operation. All events, values,
    /// retry results and progress enter ONE atomic write, followed by remote durability.
    /// A returned position is not a native checkpoint or permission to purge Raft.
    pub async fn persist(
        &self,
        entries: &[Committed],
        raft: Option<RaftPosition>,
    ) -> StorageResult<Persisted> {
        let mut slot = self.tracked.lock().await;
        self.apply_locked(&mut slot, entries, raft).await?;
        self.db.flush().await?;
        let view = self.take_tracked(&mut slot).await?;
        let persisted = Persisted {
            sequence: view.sequence,
            committed_at: view.committed_at,
            pruned_through: view.pruned_through,
            raft: view.raft,
        };
        *slot = Some(view);
        Ok(persisted)
    }

    async fn apply_locked(
        &self,
        slot: &mut Option<Tracked>,
        entries: &[Committed],
        raft: Option<RaftPosition>,
    ) -> StorageResult<()> {
        let mut view = self.take_tracked(slot).await?;
        if view.sequence == 0 && entries.is_empty() && raft.is_some() {
            return Err(StorageError::Unsupported(context(
                "namespace",
                "cannot advance Raft position without namespace events",
            )));
        }
        if let Some(position) = raft {
            if position.index == 0
                || view.raft.is_some_and(|old| {
                    position.index < old.index
                        || position.term < old.term
                        || (position.index == old.index && position.term != old.term)
                })
            {
                return Err(self.corrupt("represented Raft position regressed"));
            }
        } else if view.raft.is_some()
            && entries
                .iter()
                .any(|entry| entry.event.sequence > view.sequence)
        {
            return Err(self.corrupt("Raft-backed state requires a committed Raft position"));
        }
        let mut retries: BTreeMap<String, Option<RetryRecord>> = BTreeMap::new();
        let original_sequence = view.sequence;
        let mut changes: Changes = Vec::new();
        for entry in entries {
            let event = &entry.event;
            if event.dataset != self.dataset
                || event.namespace != self.namespace
                || event.sequence == 0
                || !event.well_formed()
            {
                return Err(self.corrupt("committed event has invalid scope, sequence or key"));
            }
            if event.sequence <= view.sequence {
                if event.sequence > view.pruned_through {
                    let encoded = key(b'e', &event.sequence.to_be_bytes());
                    let stored = self
                        .db
                        .get(&encoded)
                        .await?
                        .ok_or_else(|| self.corrupt("retained event is missing"))?;
                    if self.decode_event(&encoded, &stored)? != *entry {
                        return Err(self.corrupt("duplicate revision has different contents"));
                    }
                }
                continue;
            }
            if view.sequence.checked_add(1) != Some(event.sequence) {
                return Err(self.corrupt("gap in committed materialization events"));
            }
            if event.committed_at < view.committed_at {
                return Err(self.corrupt("commit timestamp regressed"));
            }
            if (entry.retry_key.is_some() && entry.retry_expires_at <= event.committed_at)
                || (entry.retry_key.is_none() && entry.retry_expires_at != 0)
            {
                return Err(
                    self.corrupt("committed retry expiry must follow its fixed commit time")
                );
            }
            for (changed, value) in event.changes() {
                changes.push((key(b'v', changed), value.map(<[u8]>::to_vec)));
            }
            changes.push((
                key(b'e', &event.sequence.to_be_bytes()),
                Some(
                    StoredEvent {
                        event: Some(event.clone().into()),
                        retry_key: entry.retry_key.clone(),
                        retry_expires_at: entry.retry_expires_at,
                    }
                    .encode_to_vec(),
                ),
            ));
            view.sequence = event.sequence;
            view.committed_at = event.committed_at;
            for expired in view.retries.expire(event.committed_at) {
                retries.insert(expired, None);
            }
            if let Some(retry_key) = &entry.retry_key {
                let retry = RetryRecord {
                    sequence: event.sequence,
                    expires_at: entry.retry_expires_at,
                };
                view.retries.insert(retry_key.clone(), retry.clone());
                retries.insert(retry_key.clone(), Some(retry));
            }
        }
        if view.sequence == original_sequence && (raft.is_none() || view.raft == raft) {
            *slot = Some(view);
            return Ok(());
        }
        view.raft = raft.or(view.raft);
        for (retry_key, retry) in retries {
            let stored = retry.map(|retry| {
                StoredRetry {
                    sequence: retry.sequence,
                    expires_at: retry.expires_at,
                }
                .encode_to_vec()
            });
            changes.push((key(b'r', retry_key.as_bytes()), stored));
        }
        changes.push((
            META_KEY.to_vec(),
            Some(
                StateRecord {
                    version: FORMAT_VERSION,
                    dataset: self.dataset.clone(),
                    namespace: self.namespace.clone(),
                    sequence: view.sequence,
                    committed_at: view.committed_at,
                    raft_index: view.raft.map(|position| position.index),
                    raft_term: view.raft.map(|position| position.term),
                    pruned_through: view.pruned_through,
                }
                .encode_to_vec(),
            ),
        ));
        self.db.write(changes).await?;
        *slot = Some(view);
        Ok(())
    }

    fn decode_event(&self, encoded: &[u8], value: &[u8]) -> StorageResult<Committed> {
        let raw = encoded
            .strip_prefix(b"e")
            .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
            .ok_or_else(|| self.corrupt("invalid retained event key"))?;
        let stored = StoredEvent::decode(value)
            .map_err(|_| self.corrupt("invalid retained event protobuf"))?;
        let event = Event::from(
            stored
                .event
                .ok_or_else(|| self.corrupt("missing retained event"))?,
        );
        if event.sequence == 0
            || event.sequence != u64::from_be_bytes(raw)
            || event.dataset != self.dataset
            || event.namespace != self.namespace
            || !event.well_formed()
            || (stored.retry_key.is_some() && stored.retry_expires_at <= event.committed_at)
            || (stored.retry_key.is_none() && stored.retry_expires_at != 0)
        {
            return Err(self.corrupt("invalid retained event scope, revision or expiry"));
        }
        Ok(Committed {
            event,
            retry_key: stored.retry_key,
            retry_expires_at: stored.retry_expires_at,
        })
    }

    async fn events_locked(&self, view: &View) -> StorageResult<Vec<Committed>> {
        let mut events = Vec::new();
        let mut expected = view.pruned_through;
        let mut timestamp = 0;
        for (encoded, value) in self.db.scan(b"e").await? {
            let entry = self.decode_event(&encoded, &value)?;
            if expected.checked_add(1) != Some(entry.event.sequence)
                || entry.event.sequence > view.sequence
                || entry.event.committed_at < timestamp
                || entry.event.committed_at > view.committed_at
            {
                return Err(self.corrupt("retained event history has a gap or invalid timestamp"));
            }
            expected = entry.event.sequence;
            timestamp = entry.event.committed_at;
            events.push(entry);
        }
        if expected != view.sequence {
            return Err(self.corrupt("retained event history does not reach namespace revision"));
        }
        Ok(events)
    }

    pub async fn events(&self) -> StorageResult<Vec<Committed>> {
        let _guard = self.tracked.lock().await;
        self.events_locked(&self.read_progress().await?).await
    }

    /// Reads at most `limit` retained events from `from` by sequence key, never the whole history.
    pub async fn events_from(&self, from: u64, limit: u64) -> StorageResult<Vec<Committed>> {
        let mut slot = self.tracked.lock().await;
        let view = self.take_tracked(&mut slot).await?;
        let (sequence, pruned_through) = (view.sequence, view.pruned_through);
        *slot = Some(view);
        if from <= pruned_through {
            return Err(StorageError::Unavailable(context(
                &format!("{}/{}", self.dataset, self.namespace),
                "requested events were pruned",
            )));
        }
        let through = sequence.min(from.saturating_add(limit).saturating_sub(1));
        let mut events = Vec::new();
        for sequence in from..=through {
            let encoded = key(b'e', &sequence.to_be_bytes());
            let stored = self
                .db
                .get(&encoded)
                .await?
                .ok_or_else(|| self.corrupt("retained event is missing"))?;
            events.push(self.decode_event(&encoded, &stored)?);
        }
        Ok(events)
    }

    /// Event-triggered expiry cleanup. Progress and event removals are atomic;
    /// pinned native views remain protected by the engine's own MVCC/checkpoint GC.
    pub async fn cleanup(&self, now: u64, retention: &Retention) -> StorageResult<u64> {
        self.cleanup_through(now, retention, u64::MAX).await
    }

    /// A recovery lease protects events after its coherent bootstrap boundary.
    pub async fn cleanup_through(
        &self,
        now: u64,
        retention: &Retention,
        through: u64,
    ) -> StorageResult<u64> {
        retention.validate()?;
        let mut slot = self.tracked.lock().await;
        let mut view = self.take_tracked(&mut slot).await?;
        let mut changes = Vec::new();
        // Read only the expired prefix, not the whole retained history on every write.
        // Bound one pass; further namespace activity can continue physical reclamation.
        let limit = view
            .sequence
            .min(view.pruned_through.saturating_add(1024))
            .min(through);
        while view.pruned_through < limit {
            let sequence = view.pruned_through + 1;
            let encoded = key(b'e', &sequence.to_be_bytes());
            let stored = self
                .db
                .get(&encoded)
                .await?
                .ok_or_else(|| self.corrupt("retained event is missing during cleanup"))?;
            let entry = self.decode_event(&encoded, &stored)?;
            if entry.event.committed_at > view.committed_at {
                return Err(self.corrupt("retained event timestamp exceeds namespace progress"));
            }
            if now.saturating_sub(entry.event.committed_at) < retention.event_retention_ms {
                break;
            }
            view.pruned_through = entry.event.sequence;
            changes.push((encoded, None));
        }
        // Retries expire no later than the last revision, as committing does, so a writer that decides retries from
        // what is stored decides them the same before and after cleanup.
        for retry_key in view.retries.expire(now.min(view.committed_at)) {
            changes.push((key(b'r', retry_key.as_bytes()), None));
        }
        if changes.is_empty() {
            let pruned_through = view.pruned_through;
            *slot = Some(view);
            return Ok(pruned_through);
        }
        changes.push((
            META_KEY.to_vec(),
            Some(
                StateRecord {
                    version: FORMAT_VERSION,
                    dataset: self.dataset.clone(),
                    namespace: self.namespace.clone(),
                    sequence: view.sequence,
                    committed_at: view.committed_at,
                    raft_index: view.raft.map(|p| p.index),
                    raft_term: view.raft.map(|p| p.term),
                    pruned_through: view.pruned_through,
                }
                .encode_to_vec(),
            ),
        ));
        self.db.write(changes).await?;
        let pruned_through = view.pruned_through;
        *slot = Some(view);
        self.db.flush().await?;
        Ok(pruned_through)
    }

    pub async fn close(&self) -> StorageResult<()> {
        let _guard = self.tracked.lock().await;
        self.db.close().await
    }

    /// A native checkpoint of everything persisted (#75 / B-09b). It is separate from the progress record: it stays
    /// readable as it is while the live database moves on, so it can cover a truncated Raft log prefix.
    pub async fn checkpoint(&self) -> StorageResult<String> {
        let _guard = self.tracked.lock().await;
        self.db.checkpoint().await
    }
}

/// The Raft position a namespace's durable database represents, read without opening it for writing (which would fence
/// its writer). `None` without a database or a represented position.
pub async fn represented(
    factory: &dyn NamespaceFactory,
    dataset: &str,
    namespace: &str,
) -> StorageResult<Option<RaftPosition>> {
    let Some(reader) = factory.open_reader(dataset, namespace).await? else {
        return Ok(None);
    };
    let record = async {
        if let Some(record) = reader.get(META_KEY).await? {
            return Ok(Some(record));
        }
        // An empty database has no record; data without one is corruption. The first commit may land between the two
        // reads, and it writes the record with its data.
        if reader.scan(b"", None, 1).await?.is_empty() {
            return Ok(None);
        }
        match reader.get(META_KEY).await? {
            Some(record) => Ok(Some(record)),
            None => Err(StorageError::Corruption(context(
                &format!("{dataset}/{namespace}"),
                "namespace data has no atomic revision metadata",
            ))),
        }
    }
    .await;
    let _ = reader.close().await;
    match record? {
        None => Ok(None),
        Some(record) => Ok(decode_state(dataset, namespace, &record)?.raft),
    }
}

/// The Raft position checkpoint `id` of a namespace represents, read and validated from the checkpoint itself.
pub async fn checkpoint_position(
    factory: &dyn NamespaceFactory,
    dataset: &str,
    namespace: &str,
    id: &str,
) -> StorageResult<Option<RaftPosition>> {
    let reader = factory.open_checkpoint(dataset, namespace, id).await?;
    let record = reader.get(META_KEY).await;
    let _ = reader.close().await;
    match record? {
        None => Ok(None),
        Some(record) => Ok(decode_state(dataset, namespace, &record)?.raft),
    }
}

/// How often a minimum-revision read rechecks its reader's view, which follows publications on its own. A recheck reads
/// one key the reader already holds.
const RECHECK: Duration = Duration::from_millis(100);

/// What a [`Reader`]'s view represents: the namespace revision and its writer's commit time. Revision 0 is a namespace no
/// write has reached. Engine sequence numbers never appear here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Position {
    pub sequence: u64,
    pub committed_at: u64,
}

/// Read-only access to a namespace as its writer published it, for customer-KV readers (#57 / B-39). It never writes
/// namespace data, so it never fences the writer, and it trails the writer by the engine's publication polling.
pub struct Reader {
    db: Arc<dyn NamespaceReader>,
    dataset: String,
    namespace: String,
}

impl Reader {
    /// `None` while no writer has created the namespace's database: every key is absent at revision 0, and the caller
    /// opens again later rather than keeping an empty view.
    pub async fn open(
        factory: &dyn NamespaceFactory,
        dataset: &str,
        namespace: &str,
    ) -> StorageResult<Option<Self>> {
        validate_scope(dataset, namespace)?;
        let Some(db) = factory.open_reader(dataset, namespace).await? else {
            return Ok(None);
        };
        let reader = Reader {
            db,
            dataset: dataset.into(),
            namespace: namespace.into(),
        };
        if let Err(error) = reader.position().await {
            let _ = reader.db.close().await;
            return Err(error);
        }
        Ok(Some(reader))
    }

    fn instance(&self) -> String {
        format!("{}/{}", self.dataset, self.namespace)
    }

    /// The revision the view currently represents.
    pub async fn position(&self) -> StorageResult<Position> {
        let mut metadata = self.db.get(META_KEY).await?;
        if metadata.is_none() {
            // A created database that no commit reached is empty; data without atomic metadata is corruption.
            if self.db.scan(b"", None, 1).await?.is_empty() {
                return Ok(Position::default());
            }
            // The first commit may have been published between the two reads. It wrote `m` in the same batch as its
            // data, so any view that shows the data shows `m` too.
            metadata = self.db.get(META_KEY).await?;
        }
        let Some(metadata) = metadata else {
            return Err(StorageError::Corruption(context(
                &self.instance(),
                "namespace data has no atomic revision metadata",
            )));
        };
        let state = decode_state(&self.dataset, &self.namespace, &metadata)?;
        Ok(Position {
            sequence: state.sequence,
            committed_at: state.committed_at,
        })
    }

    /// The view's position once it reaches `min_revision`, rechecking for up to `wait` while publication catches up.
    async fn reach(&self, min_revision: u64, wait: Duration) -> StorageResult<Position> {
        let deadline = crate::monotonic_now() + wait;
        loop {
            let position = self.position().await?;
            if position.sequence >= min_revision {
                return Ok(position);
            }
            if crate::monotonic_now() >= deadline {
                return Err(StorageError::Unavailable(context(
                    &self.instance(),
                    format!(
                        "reader view at revision {} has not reached revision {min_revision}",
                        position.sequence
                    ),
                )));
            }
            tokio::time::sleep(RECHECK.min(deadline - crate::monotonic_now())).await;
        }
    }

    /// `key`'s value (or proven absence) and the position it was read at.
    ///
    // ponytail: the engine reader has no snapshot, so the position is read first and the value after it. The value comes
    // from that view or a later one, so the position is a lower bound: safe for minimum revisions and cache fills. A
    // pinned snapshot would give exact revisions if a caller ever needs them.
    pub async fn get(
        &self,
        key: &[u8],
        min_revision: u64,
        wait: Duration,
    ) -> StorageResult<(Option<Vec<u8>>, Position)> {
        let position = self.reach(min_revision, wait).await?;
        let value = self.db.get(&self::key(b'v', key)).await?;
        Ok((value, position))
    }

    /// Up to `limit` live keys under `prefix` after `after`, in key order, and a lower bound on their position as for
    /// [`Reader::get`]. Each page is one consistent engine view.
    pub async fn list(
        &self,
        prefix: &[u8],
        after: Option<&[u8]>,
        limit: usize,
        min_revision: u64,
        wait: Duration,
    ) -> StorageResult<(Vec<Entry>, Position)> {
        let position = self.reach(min_revision, wait).await?;
        let after = after.map(|after| key(b'v', after));
        let entries = self
            .db
            .scan(&key(b'v', prefix), after.as_deref(), limit)
            .await?;
        let mut page = Vec::with_capacity(entries.len());
        for (encoded, value) in entries {
            match encoded.strip_prefix(b"v") {
                Some(raw) if !raw.is_empty() => page.push((raw.to_vec(), value)),
                _ => {
                    return Err(StorageError::Corruption(context(
                        &self.instance(),
                        "invalid value key",
                    )));
                }
            }
        }
        Ok((page, position))
    }

    pub async fn close(&self) -> StorageResult<()> {
        self.db.close().await
    }
}

#[cfg(test)]
#[path = "../../tests/unit/replication/materialized.rs"]
mod tests;
