//! Durable WAL slot store backed by [`StorageEngine`] (#232 / A-04, `docs/spec/analytics.md`).
//!
//! Key layout:
//! - Slot metadata: `w/{hash:016x}{dataset_id}\0{source_id}\0meta`
//! - Slot WAL entry: `w/{hash:016x}{dataset_id}\0{source_id}\0log/{seq:016x}`
//! - Range marks: `m/held`, `m/sealed`, `m/seals`, `m/repaired`, `m/stale`, `m/fresh`
//!
//! `hash` is `bedrock_lib::placement::hash_of(ANALYTICS, "", dataset_id.as_bytes())`, so every
//! slot belonging to a dataset sits inside one contiguous hash span for repair and revocation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bedrock_lib::analytics::pb::{self, SlotRefusal};
use bedrock_lib::datasets::capabilities::ANALYTICS;
use bedrock_lib::placement::{self, span_end};
use bedrock_lib::ranges::{Spans, bisect_range_size, kept_of, spans_of};
use bedrock_lib::replication::pb::{RangeSize, Span};
use bedrock_lib::storage::{
    ErrorContext, KeyRange, StorageEngine, StorageError, StorageResult, WriteBatch,
};
use prost::Message;
use tokio::time::Instant;

use crate::repair::CONFIRMED;

const STRIPES: usize = 64;
/// Maximum entries returned by one `Log` or `Repair` page.
pub const MAX_LIMIT: u32 = 1000;
/// Maximum encoded bytes returned by one `Log` or `Repair` page (always emits at least 1 item).
pub const MAX_PAGE_BYTES: usize = 16 * 1024 * 1024;

const HELD: &[u8] = b"m/held";
const SEALED: &[u8] = b"m/sealed";
const SEALS: &[u8] = b"m/seals";
const REPAIRED: &[u8] = b"m/repaired";
const STALE: &[u8] = b"m/stale";
const FRESH: &[u8] = b"m/fresh";

/// Durable per-`(dataset_id, source_id)` WAL slot state.
#[derive(Clone, PartialEq, Message)]
pub struct SlotRecord {
    #[prost(bool, tag = "1")]
    pub repaired: bool,
    #[prost(uint64, tag = "2")]
    pub repaired_above: u64,
    #[prost(uint64, tag = "3")]
    pub reserved: u64,
    #[prost(uint64, tag = "4")]
    pub epoch: u64,
    #[prost(message, optional, tag = "5")]
    pub leader: Option<pb::SlotLeader>,
    #[prost(uint64, tag = "6")]
    pub end_seq: u64,
    #[prost(uint64, tag = "7")]
    pub end_epoch: u64,
    #[prost(uint64, tag = "8")]
    pub committed: u64,
    #[prost(uint64, tag = "9")]
    pub flushed: u64,
    #[prost(uint64, tag = "10")]
    pub flushed_epoch: u64,
}

impl SlotRecord {
    pub fn to_state(&self) -> pb::SlotState {
        pb::SlotState {
            voting: !self.repaired,
            reserved: self.reserved,
            epoch: self.epoch,
            leader: self.leader.clone(),
            end_seq: self.end_seq,
            end_epoch: self.end_epoch,
            committed: self.committed,
            flushed: self.flushed,
            flushed_epoch: self.flushed_epoch,
        }
    }
}

/// Identifies one WAL slot.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SlotKey {
    pub hash: u64,
    pub dataset_id: String,
    pub source_id: String,
    pub prefix: Vec<u8>,
}

impl SlotKey {
    pub fn new(dataset_id: &str, source_id: &str) -> Result<Self, Error> {
        validate_part("dataset_id", dataset_id)?;
        validate_part("source_id", source_id)?;
        let hash = slot_hash(dataset_id);
        let prefix = slot_prefix(hash, dataset_id, source_id);
        Ok(Self {
            hash,
            dataset_id: dataset_id.to_owned(),
            source_id: source_id.to_owned(),
            prefix,
        })
    }

    pub fn parse_prefix(key: &[u8]) -> Option<Self> {
        let len = prefix_len(key)?;
        let prefix = key[..len].to_vec();
        let rest = &prefix[2..];
        let hash = u64::from_be_bytes(rest[..8].try_into().ok()?);
        let mut parts = rest[8..].split(|b| *b == 0);
        let dataset_id = String::from_utf8(parts.next()?.to_vec()).ok()?;
        let source_id = String::from_utf8(parts.next()?.to_vec()).ok()?;
        if dataset_id.is_empty() || source_id.is_empty() {
            return None;
        }
        Some(Self {
            hash,
            dataset_id,
            source_id,
            prefix,
        })
    }

    fn meta_key(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.prefix.len() + 4);
        out.extend_from_slice(&self.prefix);
        out.extend_from_slice(b"meta");
        out
    }

    fn log_range(&self, start_seq: u64, end_seq_inclusive: u64) -> KeyRange {
        KeyRange {
            start: self.log_key(start_seq),
            end: end_seq_inclusive
                .checked_add(1)
                .map(|n| self.log_key(n))
                .or_else(|| KeyRange::prefix([self.prefix.as_slice(), b"log/"].concat()).end),
        }
    }

    fn log_prefix_range(&self) -> KeyRange {
        KeyRange::prefix([self.prefix.as_slice(), b"log/"].concat())
    }

    fn log_key(&self, seq: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.prefix.len() + 4 + 8);
        out.extend_from_slice(&self.prefix);
        out.extend_from_slice(b"log/");
        out.extend_from_slice(&seq.to_be_bytes());
        out
    }
}

/// Deterministic placement hash for an analytics dataset.
pub fn slot_hash(dataset_id: &str) -> u64 {
    placement::hash_of(ANALYTICS, "", dataset_id.as_bytes())
}

fn validate_part(label: &str, value: &str) -> Result<(), Error> {
    if value.is_empty() || value.contains('\0') {
        return Err(Error::Invalid(format!(
            "{label} must be non-empty and contain no NUL bytes"
        )));
    }
    Ok(())
}

fn slot_prefix(hash: u64, dataset_id: &str, source_id: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + dataset_id.len() + source_id.len());
    out.extend_from_slice(b"w/");
    out.extend_from_slice(&hash.to_be_bytes());
    out.extend_from_slice(dataset_id.as_bytes());
    out.push(0);
    out.extend_from_slice(source_id.as_bytes());
    out.push(0);
    out
}

/// Length of a slot key's prefix `w/{hash:8}{dataset_id}\0{source_id}\0`.
pub fn prefix_len(key: &[u8]) -> Option<usize> {
    let rest = key.strip_prefix(b"w/")?.get(8..)?;
    let first = rest.iter().position(|b| *b == 0)?;
    let second = rest[first + 1..].iter().position(|b| *b == 0)?;
    Some(10 + first + second + 2)
}

/// Key range covering all slot records whose hash lies in `[start, end)` (`end == 0` means 2⁶⁴).
pub fn span(start: u64, end: u64) -> KeyRange {
    let at = |hash: u64| [b"w/".as_slice(), &hash.to_be_bytes()].concat();
    match end {
        0 => KeyRange {
            start: at(start),
            end: KeyRange::prefix(*b"w/").end,
        },
        end => KeyRange::new(at(start), at(end)),
    }
}

#[derive(Debug)]
pub enum Error {
    Storage(StorageError),
    Invalid(String),
    Sealed,
    Unconfirmed,
}

impl From<StorageError> for Error {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

fn corrupt(detail: impl Into<String>) -> Error {
    Error::Storage(StorageError::Corruption(ErrorContext {
        engine: "analytics",
        instance: "analytics".into(),
        file: None,
        partition: None,
        detail: detail.into(),
    }))
}

fn answer(refused: SlotRefusal, record: &SlotRecord) -> pb::SlotAnswer {
    pb::SlotAnswer {
        refused: refused as i32,
        slot: Some(record.to_state()),
    }
}

fn answer_with_voting(refused: SlotRefusal, record: &SlotRecord, voting: bool) -> pb::SlotAnswer {
    let mut state = record.to_state();
    state.voting = voting;
    pb::SlotAnswer {
        refused: refused as i32,
        slot: Some(state),
    }
}

#[derive(Clone, Default)]
struct Marks {
    held: Spans,
    sealed: Spans,
    repaired: Spans,
    stale: Spans,
    initialized: bool,
    fresh: bool,
    forgotten: u64,
    copying: Spans,
    seals: u64,
}

type Confirmed = (Instant, Vec<(u64, u64)>);

/// Summary of a slot with committed entries waiting to be flushed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirtySlot {
    pub dataset_id: String,
    pub source_id: String,
    pub flushed: u64,
    pub committed: u64,
}

/// Thread-safe durable WAL slot store.
pub struct Store {
    engine: std::sync::Arc<dyn StorageEngine>,
    locks: Vec<Mutex<()>>,
    marks: RwLock<Marks>,
    confirmed: RwLock<Option<Confirmed>>,
    dirty: Mutex<BTreeSet<(String, String)>>,
    max_page_bytes: usize,
}

impl Store {
    pub fn new(engine: std::sync::Arc<dyn StorageEngine>) -> Self {
        Self {
            engine,
            locks: (0..STRIPES).map(|_| Mutex::new(())).collect(),
            marks: RwLock::default(),
            confirmed: RwLock::default(),
            dirty: Mutex::default(),
            max_page_bytes: MAX_PAGE_BYTES,
        }
    }

    /// Overrides the encoded-byte page budget used by `log` and `records`.
    pub fn with_max_page_bytes(mut self, max_page_bytes: usize) -> Self {
        self.max_page_bytes = max_page_bytes;
        self
    }

    pub fn health(&self) -> StorageResult<()> {
        self.engine.health()
    }

    fn lock(&self, key: &SlotKey) -> MutexGuard<'_, ()> {
        let idx = (key.hash as usize) % self.locks.len();
        self.locks[idx]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn marks(&self) -> RwLockReadGuard<'_, Marks> {
        self.marks.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn marks_mut(&self) -> RwLockWriteGuard<'_, Marks> {
        self.marks.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Loads durable range marks and rebuilds the in-memory dirty-slot index.
    pub fn recover(&self) -> Result<(), Error> {
        let mut marks = Marks::default();
        let decode_spans = |key: &[u8]| -> Result<Spans, Error> {
            match self.engine.get(key)? {
                Some(bytes) => Ok(Spans::decode(&bytes, "analytics")?),
                None => Ok(Spans::default()),
            }
        };
        marks.held = decode_spans(HELD)?;
        marks.sealed = decode_spans(SEALED)?;
        marks.repaired = decode_spans(REPAIRED)?;
        marks.stale = decode_spans(STALE)?;
        if let Some(bytes) = self.engine.get(FRESH)? {
            marks.initialized = true;
            marks.fresh = bytes.first().copied() == Some(1);
        }
        if let Some(bytes) = self.engine.get(SEALS)? {
            marks.seals = u64::decode(bytes.as_slice())
                .map_err(|e| corrupt(format!("seals mark decode: {e}")))?;
        }
        *self.marks_mut() = marks;

        let mut dirty = BTreeSet::new();
        for item in self.engine.scan(&KeyRange::prefix(*b"w/"))? {
            let (key, value) = item?;
            let Some(slot) = SlotKey::parse_prefix(&key) else {
                continue;
            };
            if &key[slot.prefix.len()..] != b"meta" {
                continue;
            }
            let record = SlotRecord::decode(value.as_slice())
                .map_err(|e| corrupt(format!("slot record decode: {e}")))?;
            if record.committed > record.flushed {
                dirty.insert((slot.dataset_id, slot.source_id));
            }
        }
        *self.dirty.lock().unwrap_or_else(PoisonError::into_inner) = dirty;
        Ok(())
    }

    /// Records that a majority of cell relays confirmed `spans` when asked at `asked`.
    pub fn confirm(&self, asked: Instant, spans: Vec<(u64, u64)>) {
        *self
            .confirmed
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some((asked, spans));
    }

    fn check_confirmed(&self, hash: u64) -> Result<(), Error> {
        let confirmed = self
            .confirmed
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let Some((asked, spans)) = &*confirmed else {
            return Ok(());
        };
        let serves = |&(start, end): &(u64, u64)| start <= hash && (end == 0 || hash < end);
        if asked.elapsed() < CONFIRMED && spans.iter().any(serves) {
            return Ok(());
        }
        Err(Error::Unconfirmed)
    }

    fn check_sealed(&self, hash: u64) -> Result<(), Error> {
        if self.marks().sealed.contains(hash) {
            return Err(Error::Sealed);
        }
        Ok(())
    }

    fn load_record(&self, key: &SlotKey) -> Result<SlotRecord, Error> {
        match self.engine.get(&key.meta_key())? {
            Some(bytes) => SlotRecord::decode(bytes.as_slice())
                .map_err(|e| corrupt(format!("slot record decode: {e}"))),
            None => Ok(SlotRecord {
                repaired: self.marks().repaired.contains(key.hash),
                repaired_above: 0,
                ..SlotRecord::default()
            }),
        }
    }

    fn update_dirty(&self, key: &SlotKey, record: &SlotRecord) {
        let mut dirty = self.dirty.lock().unwrap_or_else(PoisonError::into_inner);
        if record.committed > record.flushed {
            dirty.insert((key.dataset_id.clone(), key.source_id.clone()));
        } else {
            dirty.remove(&(key.dataset_id.clone(), key.source_id.clone()));
        }
    }

    fn entry_epoch(&self, key: &SlotKey, record: &SlotRecord, seq: u64) -> Result<u64, Error> {
        if seq == 0 {
            return Ok(0);
        }
        if seq == record.flushed {
            return Ok(record.flushed_epoch);
        }
        let Some(bytes) = self.engine.get(&key.log_key(seq))? else {
            return Err(corrupt(format!("missing WAL entry at seq {seq}")));
        };
        let entry = pb::WalEntry::decode(bytes.as_slice())
            .map_err(|e| corrupt(format!("WAL entry decode: {e}")))?;
        Ok(entry.epoch)
    }

    /// Reads the current slot record without mutating state.
    pub fn read_slot(&self, key: &SlotKey) -> Result<SlotRecord, Error> {
        let _lock = self.lock(key);
        self.load_record(key)
    }

    /// Reserves `epoch` for a claim. Refuses repaired slots (`NotVoting`) and stale epochs.
    pub fn reserve(&self, key: &SlotKey, epoch: u64) -> Result<pb::SlotAnswer, Error> {
        let _lock = self.lock(key);
        self.check_sealed(key.hash)?;
        let old = self.load_record(key)?;
        if old.repaired {
            return Ok(answer(SlotRefusal::NotVoting, &old));
        }
        if epoch <= old.reserved {
            return Ok(answer(SlotRefusal::StaleEpoch, &old));
        }
        self.check_confirmed(key.hash)?;
        let new = SlotRecord {
            reserved: epoch,
            ..old
        };
        let mut batch = WriteBatch::default();
        batch.put(key.meta_key(), new.encode_to_vec());
        self.engine.write(batch)?;
        Ok(answer(SlotRefusal::None, &new))
    }

    /// Grants `epoch` to `leader`. Accepted on repaired slots without voting.
    pub fn claim(
        &self,
        key: &SlotKey,
        leader: &pb::SlotLeader,
        epoch: u64,
    ) -> Result<pb::SlotAnswer, Error> {
        if leader.cell.is_empty() || leader.host.is_empty() {
            return Err(Error::Invalid("leader cell and host are required".into()));
        }
        let _lock = self.lock(key);
        self.check_sealed(key.hash)?;
        let old = self.load_record(key)?;
        if epoch < old.reserved || epoch <= old.epoch {
            return Ok(answer(SlotRefusal::StaleEpoch, &old));
        }
        self.check_confirmed(key.hash)?;
        let new = SlotRecord {
            epoch,
            leader: Some(leader.clone()),
            ..old
        };
        let mut batch = WriteBatch::default();
        batch.put(key.meta_key(), new.encode_to_vec());
        self.engine.write(batch)?;
        Ok(answer(SlotRefusal::None, &new))
    }

    /// Atomically persists WAL entries and updates the slot record.
    ///
    /// Enforces Rule 4: a repaired slot resumes voting only once a claim with
    /// `epoch > repaired_above` commits an entry of that epoch.
    pub fn append(&self, key: &SlotKey, req: &pb::AppendRequest) -> Result<pb::SlotAnswer, Error> {
        let Some(leader) = req
            .leader
            .as_ref()
            .filter(|l| !l.cell.is_empty() && !l.host.is_empty())
        else {
            return Err(Error::Invalid("leader cell and host are required".into()));
        };
        if let Some(first) = req.entries.first() {
            let expected_first = req
                .prev_seq
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("prev_seq overflow".into()))?;
            if first.seq != expected_first || first.seq == 0 {
                return Err(Error::Invalid(
                    "entries must be contiguous starting at prev_seq + 1".into(),
                ));
            }
            let mut prev_ep = req.prev_epoch;
            for (i, entry) in req.entries.iter().enumerate() {
                if first.seq.checked_add(i as u64) != Some(entry.seq) {
                    return Err(Error::Invalid("entry sequences must be contiguous".into()));
                }
                if entry.epoch < prev_ep || entry.epoch > req.epoch {
                    return Err(Error::Invalid(
                        "entry epochs must be monotonic and <= request epoch".into(),
                    ));
                }
                prev_ep = entry.epoch;
            }
        }
        let last_seq = req.entries.last().map_or(req.prev_seq, |entry| entry.seq);
        if req.commit_seq > last_seq {
            return Err(Error::Invalid(
                "commit_seq must not exceed the request's end sequence".into(),
            ));
        }

        let _lock = self.lock(key);
        self.check_sealed(key.hash)?;
        let old = self.load_record(key)?;
        let was_voting = !old.repaired;
        if old.epoch != req.epoch || old.leader.as_ref() != Some(leader) {
            return Ok(answer_with_voting(
                SlotRefusal::NotPromised,
                &old,
                was_voting,
            ));
        }

        if req.prev_seq > old.end_seq {
            return Ok(answer_with_voting(SlotRefusal::LogGap, &old, was_voting));
        }
        if req.prev_seq < old.flushed {
            // Allow idempotent re-append overlapping an already-flushed prefix only if the entry
            // at `old.flushed` agrees on epoch (skipping entries <= `old.flushed`).
            let matches_flushed = req
                .entries
                .iter()
                .find(|e| e.seq == old.flushed)
                .is_some_and(|e| e.epoch == old.flushed_epoch);
            let all_below_flushed = req.entries.last().is_some_and(|e| e.seq < old.flushed);
            if !matches_flushed && !all_below_flushed {
                return Ok(answer_with_voting(SlotRefusal::LogGap, &old, was_voting));
            }
        } else if self.entry_epoch(key, &old, req.prev_seq)? != req.prev_epoch {
            return Ok(answer_with_voting(SlotRefusal::LogGap, &old, was_voting));
        }

        let mut fresh = Vec::new();
        let mut conflict_from = None;
        for entry in &req.entries {
            if entry.seq <= old.flushed {
                continue;
            }
            if entry.seq > old.end_seq {
                fresh.push(entry);
                continue;
            }
            let existing_epoch = self.entry_epoch(key, &old, entry.seq)?;
            if existing_epoch == entry.epoch {
                continue;
            }
            // Never truncate committed entries.
            if entry.seq <= old.committed {
                return Ok(answer_with_voting(SlotRefusal::LogGap, &old, was_voting));
            }
            conflict_from.get_or_insert(entry.seq);
            fresh.push(entry);
        }

        let mut batch = WriteBatch::default();
        let mut new = old.clone();
        if let Some(from) = conflict_from {
            batch.delete_range(key.log_range(from, old.end_seq));
            let prev = from - 1;
            new.end_seq = prev;
            new.end_epoch = self.entry_epoch(key, &old, prev)?;
        }
        for entry in &fresh {
            batch.put(key.log_key(entry.seq), entry.encode_to_vec());
            new.end_seq = entry.seq;
            new.end_epoch = entry.epoch;
        }

        let commit = req.commit_seq.min(new.end_seq);
        new.committed = old.committed.max(commit);

        // Rule 4 (`repaired_votes`): resume voting only once a claim with `epoch > repaired_above`
        // commits an entry of that epoch.
        if new.repaired && req.epoch > new.repaired_above && new.committed > new.flushed {
            let committed_epoch = match fresh.iter().find(|e| e.seq == new.committed) {
                Some(entry) => entry.epoch,
                None => self.entry_epoch(key, &new, new.committed)?,
            };
            if committed_epoch == req.epoch {
                new.repaired = false;
            }
        }

        batch.put(key.meta_key(), new.encode_to_vec());
        self.engine.write(batch)?;
        self.update_dirty(key, &new);
        Ok(answer_with_voting(SlotRefusal::None, &new, was_voting))
    }

    /// Reads WAL entries with `seq >= from_seq`, up to `limit`.
    pub fn log(
        &self,
        key: &SlotKey,
        leader: &pb::SlotLeader,
        epoch: u64,
        from_seq: u64,
        limit: u32,
    ) -> Result<(pb::SlotAnswer, Vec<pb::WalEntry>, bool), Error> {
        let _lock = self.lock(key);
        self.check_sealed(key.hash)?;
        let record = self.load_record(key)?;
        if record.epoch != epoch || record.leader.as_ref() != Some(leader) {
            return Ok((answer(SlotRefusal::NotPromised, &record), Vec::new(), false));
        }
        let (entries, more) = self.read_entries_locked(key, &record, from_seq, limit)?;
        Ok((answer(SlotRefusal::None, &record), entries, more))
    }

    /// Reads committed entries in `(flushed, committed]` for the flusher without requiring a claim.
    pub fn committed_entries(
        &self,
        key: &SlotKey,
        limit: u32,
    ) -> Result<(SlotRecord, Vec<pb::WalEntry>, bool), Error> {
        self.committed_entries_from(key, 0, limit)
    }

    /// Reads up to `limit` contiguous committed entries with `seq > max(record.flushed, after_seq)`.
    pub fn committed_entries_from(
        &self,
        key: &SlotKey,
        after_seq: u64,
        limit: u32,
    ) -> Result<(SlotRecord, Vec<pb::WalEntry>, bool), Error> {
        let _lock = self.lock(key);
        let record = self.load_record(key)?;
        let floor = record.flushed.max(after_seq);
        if record.committed <= floor {
            return Ok((record, Vec::new(), false));
        }
        let limit = limit.clamp(1, MAX_LIMIT) as usize;
        let start = floor.saturating_add(1);
        let end = record.committed;
        let range = key.log_range(start, end);
        let mut entries = Vec::new();
        let mut page_bytes = 0usize;
        let mut more = false;
        for item in self.engine.scan(&range)? {
            let (_, bytes) = item?;
            let entry = pb::WalEntry::decode(bytes.as_slice())
                .map_err(|e| corrupt(format!("WAL entry decode: {e}")))?;
            let entry_bytes = entry.encoded_len();
            if !entries.is_empty()
                && (entries.len() >= limit
                    || page_bytes.saturating_add(entry_bytes) > self.max_page_bytes)
            {
                more = true;
                break;
            }
            page_bytes = page_bytes.saturating_add(entry_bytes);
            entries.push(entry);
        }
        Ok((record, entries, more))
    }

    fn read_entries_locked(
        &self,
        key: &SlotKey,
        record: &SlotRecord,
        from_seq: u64,
        limit: u32,
    ) -> Result<(Vec<pb::WalEntry>, bool), Error> {
        let Some(min_start) = record.flushed.checked_add(1) else {
            return Ok((Vec::new(), false));
        };
        let start = from_seq.max(min_start);
        if start > record.end_seq {
            return Ok((Vec::new(), false));
        }
        let limit = limit.clamp(1, MAX_LIMIT) as usize;
        let range = key.log_range(start, record.end_seq);
        let mut entries = Vec::new();
        let mut page_bytes = 0usize;
        let mut more = false;
        for item in self.engine.scan(&range)? {
            let (_, bytes) = item?;
            let entry = pb::WalEntry::decode(bytes.as_slice())
                .map_err(|e| corrupt(format!("WAL entry decode: {e}")))?;
            let entry_bytes = entry.encoded_len();
            if !entries.is_empty()
                && (entries.len() >= limit
                    || page_bytes.saturating_add(entry_bytes) > self.max_page_bytes)
            {
                more = true;
                break;
            }
            page_bytes = page_bytes.saturating_add(entry_bytes);
            entries.push(entry);
        }
        Ok((entries, more))
    }

    /// Monotonically truncates WAL entries with `seq <= through_seq`, never past `committed`.
    ///
    /// Rule 10: returns `SlotRefusal::Behind` without modifying state if `through_seq > committed`.
    pub fn truncate(&self, key: &SlotKey, through_seq: u64) -> Result<pb::SlotAnswer, Error> {
        let _lock = self.lock(key);
        let old = self.load_record(key)?;
        if through_seq > old.committed {
            return Ok(answer(SlotRefusal::Behind, &old));
        }
        if through_seq <= old.flushed {
            return Ok(answer(SlotRefusal::None, &old));
        }
        let flushed_epoch = self.entry_epoch(key, &old, through_seq)?;
        let new = SlotRecord {
            flushed: through_seq,
            flushed_epoch,
            ..old
        };
        let mut batch = WriteBatch::default();
        batch.delete_range(key.log_range(0, through_seq));
        batch.put(key.meta_key(), new.encode_to_vec());
        self.engine.write(batch)?;
        self.update_dirty(key, &new);
        Ok(answer(SlotRefusal::None, &new))
    }

    /// Deletes all slot metadata, WAL entries, and dirty entries belonging exclusively to
    /// `dataset_id`, without touching any other dataset in the same hash span or marking the span
    /// `stale`.
    pub fn delete_dataset(&self, dataset_id: &str) -> Result<usize, Error> {
        validate_part("dataset_id", dataset_id)?;
        let hash = slot_hash(dataset_id);
        let mut prefix = Vec::with_capacity(11 + dataset_id.len());
        prefix.extend_from_slice(b"w/");
        prefix.extend_from_slice(&hash.to_be_bytes());
        prefix.extend_from_slice(dataset_id.as_bytes());
        // Trailing NUL guarantees `dataset_id` never prefix-matches another dataset (e.g. "ds" vs "ds2").
        prefix.push(0);

        let idx = (hash as usize) % self.locks.len();
        let _lock = self.locks[idx]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let range = KeyRange::prefix(prefix);
        let mut batch = WriteBatch::default();
        let mut deleted = 0usize;
        for item in self.engine.scan(&range)? {
            let (key, _) = item?;
            batch.delete(key);
            deleted += 1;
        }
        if deleted > 0 {
            self.engine.write(batch)?;
        }
        self.dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(ds, _)| ds != dataset_id);
        Ok(deleted)
    }

    /// Lists all slots with committed entries waiting to be flushed.
    pub fn dirty_slots(&self) -> Vec<(String, String)> {
        self.dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }

    /// Lists dirty slots inside `[start, end)` (`end == 0` means 2⁶⁴).
    pub fn dirty_in_span(&self, start: u64, end: u64) -> Vec<(String, String)> {
        let stop = span_end(end);
        self.dirty_slots()
            .into_iter()
            .filter(|(dataset_id, _)| {
                let h = slot_hash(dataset_id);
                h >= start && u128::from(h) < stop
            })
            .collect()
    }

    /// Reads one page of raw records in `[start, end)` after `after`, for range repair.
    pub fn records(
        &self,
        start: u64,
        end: u64,
        after: &[u8],
        limit: u32,
    ) -> Result<(Vec<pb::RepairRecord>, bool), Error> {
        let range = span(start, end);
        let Some((lo, hi)) = range.bounds_after((!after.is_empty()).then_some(after)) else {
            return Ok((Vec::new(), false));
        };
        let scan_range = KeyRange {
            start: match lo {
                std::ops::Bound::Included(b) => b.to_vec(),
                std::ops::Bound::Excluded(b) => [b, &[0]].concat(),
                std::ops::Bound::Unbounded => Vec::new(),
            },
            end: match hi {
                std::ops::Bound::Excluded(b) => Some(b.to_vec()),
                std::ops::Bound::Included(b) => Some([b, &[0]].concat()),
                std::ops::Bound::Unbounded => None,
            },
        };
        let limit = limit.clamp(1, MAX_LIMIT) as usize;
        let mut records = Vec::new();
        let mut page_bytes = 0usize;
        let mut more = false;
        for item in self.engine.scan(&scan_range)? {
            let (key, value) = item?;
            let rec_bytes = key.len().saturating_add(value.len());
            if !records.is_empty()
                && (records.len() >= limit
                    || page_bytes.saturating_add(rec_bytes) > self.max_page_bytes)
            {
                more = true;
                break;
            }
            page_bytes = page_bytes.saturating_add(rec_bytes);
            records.push(pb::RepairRecord { key, value });
        }
        Ok((records, more))
    }

    /// Installs one slot's copied records during handoff or repair.
    pub fn install(&self, records: &[pb::RepairRecord], repair: bool) -> Result<(), Error> {
        let Some(first) = records.first() else {
            return Ok(());
        };
        let slot = SlotKey::parse_prefix(&first.key)
            .ok_or_else(|| corrupt("repair record has invalid slot key"))?;
        let _lock = self.lock(&slot);
        let old = self.load_record(&slot)?;
        let mut incoming_meta = None;
        let mut incoming_entries = BTreeMap::new();
        for rec in records {
            if !rec.key.starts_with(&slot.prefix) {
                return Err(Error::Invalid(
                    "repair install batch mixes multiple slots".into(),
                ));
            }
            let suffix = &rec.key[slot.prefix.len()..];
            if suffix == b"meta" {
                incoming_meta = Some(
                    SlotRecord::decode(rec.value.as_slice())
                        .map_err(|e| corrupt(format!("copied slot record decode: {e}")))?,
                );
            } else if let Some(seq_bytes) = suffix.strip_prefix(b"log/") {
                let seq = <[u8; 8]>::try_from(seq_bytes)
                    .map(u64::from_be_bytes)
                    .map_err(|_| corrupt("copied WAL key has invalid seq"))?;
                let entry = pb::WalEntry::decode(rec.value.as_slice())
                    .map_err(|e| corrupt(format!("copied WAL entry decode: {e}")))?;
                if entry.seq != seq {
                    return Err(corrupt("copied WAL entry seq does not match key"));
                }
                incoming_entries.insert(seq, entry);
            }
        }
        let Some(incoming) = incoming_meta else {
            return Ok(());
        };

        let mut batch = WriteBatch::default();
        let new = if repair {
            let mut merged = old.clone();
            merged.reserved = old.reserved.max(incoming.reserved);
            merged.repaired = true;
            merged.repaired_above = old
                .repaired_above
                .max(incoming.repaired_above)
                .max(old.reserved)
                .max(incoming.reserved)
                .max(old.epoch)
                .max(incoming.epoch);
            if incoming.epoch > old.epoch {
                merged.epoch = incoming.epoch;
                merged.leader = incoming.leader.clone();
            }
            // Rule 4: never install a log copied from an already-repaired peer; keep only its
            // repaired/reservation/epoch floors.
            if !incoming.repaired {
                let incoming_pos = (incoming.end_epoch, incoming.end_seq);
                let old_pos = (old.end_epoch, old.end_seq);
                let take_log = incoming_pos > old_pos;
                if take_log || incoming_pos == old_pos {
                    merged.committed = old.committed.max(incoming.committed);
                }
                if take_log {
                    let next_flushed = old.flushed.max(incoming.flushed);
                    let next_flushed_epoch = if next_flushed == incoming.flushed {
                        incoming.flushed_epoch
                    } else {
                        old.flushed_epoch
                    };
                    batch.delete_range(slot.log_prefix_range());
                    for (seq, entry) in incoming_entries {
                        if seq > next_flushed {
                            batch.put(slot.log_key(seq), entry.encode_to_vec());
                        }
                    }
                    merged.end_seq = incoming.end_seq;
                    merged.end_epoch = incoming.end_epoch;
                    merged.flushed = next_flushed;
                    merged.flushed_epoch = next_flushed_epoch;
                } else if incoming.flushed > merged.flushed && incoming.flushed <= merged.end_seq {
                    // Verify the local entry at `incoming.flushed` matches `incoming.flushed_epoch`
                    // before advancing so an older epoch's truncation cannot drop newer entries.
                    let local_matches = self.engine.get(&slot.log_key(incoming.flushed))?.is_some()
                        && self.entry_epoch(&slot, &old, incoming.flushed)?
                            == incoming.flushed_epoch;
                    if local_matches {
                        merged.flushed = incoming.flushed;
                        merged.flushed_epoch = incoming.flushed_epoch;
                        merged.committed = merged.committed.max(merged.flushed);
                        batch.delete_range(slot.log_range(0, merged.flushed));
                    }
                }
            }
            merged
        } else {
            batch.delete_range(slot.log_prefix_range());
            for (seq, entry) in incoming_entries {
                if seq > incoming.flushed {
                    batch.put(slot.log_key(seq), entry.encode_to_vec());
                }
            }
            incoming
        };
        batch.put(slot.meta_key(), new.encode_to_vec());
        self.engine.write(batch)?;
        self.update_dirty(&slot, &new);
        Ok(())
    }

    /// Removes all slot records and range marks in `[start, end)` atomically in one `WriteBatch`.
    ///
    /// Mirrors `bedrock-volume`'s `Store::clear`: holds every stripe lock so no in-flight write
    /// lands after the delete, removes `[start, end)` from `held`/`sealed`/`repaired`, and marks
    /// the span `stale` so future assignments cannot trust it without copying.
    pub fn clear(&self, start: u64, end: u64) -> Result<(), Error> {
        let _stripes: Vec<_> = self
            .locks
            .iter()
            .map(|l| l.lock().unwrap_or_else(PoisonError::into_inner))
            .collect();
        let mut marks = self.marks_mut();
        let mut next = marks.clone();
        next.held.remove(start, end);
        next.sealed.remove(start, end);
        next.repaired.remove(start, end);
        next.stale.add(start, end);

        let mut batch = WriteBatch::default();
        batch.delete_range(span(start, end));
        for (key, old, new) in [
            (HELD, &marks.held, &next.held),
            (SEALED, &marks.sealed, &next.sealed),
            (REPAIRED, &marks.repaired, &next.repaired),
            (STALE, &marks.stale, &next.stale),
        ] {
            if old != new {
                batch.put(key.to_vec(), new.encode());
            }
        }
        self.engine.write(batch)?;
        *marks = next;
        drop(marks);

        let stop = span_end(end);
        self.dirty
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(dataset_id, _)| {
                let h = slot_hash(dataset_id);
                h < start || u128::from(h) >= stop
            });
        Ok(())
    }

    /// Marks `[start, end)` as stale so future assignments cannot trust it without copying.
    pub fn adopt(&self, start: u64, end: u64) -> Result<(), Error> {
        self.remark(|m| m.stale.add(start, end))
    }

    pub fn held(&self) -> Spans {
        self.marks().held.clone()
    }

    pub fn holds(&self, hash: u64) -> bool {
        self.marks().held.contains(hash)
    }

    pub fn sealed(&self) -> Spans {
        self.marks().sealed.clone()
    }

    pub fn repaired(&self) -> Spans {
        self.marks().repaired.clone()
    }

    pub fn fresh(&self) -> Option<bool> {
        let marks = self.marks();
        marks.initialized.then_some(marks.fresh)
    }

    pub fn trusts(&self, start: u64, end: u64) -> bool {
        let marks = self.marks();
        marks.initialized && marks.fresh && !marks.stale.overlaps(start, end)
    }

    pub fn initialize(&self, fresh: bool) -> Result<(), Error> {
        self.remark(|m| {
            m.initialized = true;
            m.fresh = fresh;
        })
    }

    pub fn start_copy(&self, start: u64, end: u64, generation: u64) -> u64 {
        let mut marks = self.marks_mut();
        marks.copying.add_generation(start, end, generation);
        marks.forgotten
    }

    pub fn finish_copy(
        &self,
        start: u64,
        end: u64,
        generation: u64,
        forgotten: u64,
        copied: bool,
    ) -> Result<bool, Error> {
        let mut held = false;
        self.remark(|m| {
            m.copying.remove(start, end);
            if copied && m.forgotten == forgotten {
                m.held.add_generation(start, end, generation);
                held = true;
            }
        })?;
        Ok(held)
    }

    pub fn holding(&self, kept: &[(u64, u64, u64)]) -> Spans {
        kept_of(&self.marks().held, &spans_of(kept))
    }

    pub fn keep(
        &self,
        kept: &[(u64, u64, u64)],
        confirmed: &[(u64, u64, u64)],
    ) -> Result<Spans, Error> {
        let inside = spans_of(kept);
        let confirmed = spans_of(confirmed);
        let mut stays = Spans::default();
        let mut unconfirmed = false;
        self.remark(|m| {
            stays = kept_of(&m.held, &inside);
            unconfirmed =
                m.held.entries().iter().any(|(s, e, g)| {
                    stays.generation(*s, *e) != Some(*g) && !confirmed.covers(*s, *e)
                });
            if unconfirmed {
                return;
            }
            if m.copying
                .entries()
                .iter()
                .any(|(s, e, g)| inside.generation(*s, *e) != Some(*g))
            {
                m.forgotten += 1;
            }
            if stays != m.held {
                let mut lost = m.held.clone();
                for (s, e) in stays.list() {
                    lost.remove(s, e);
                }
                for (s, e) in lost.list() {
                    m.stale.add(s, e);
                }
                m.held = stays.clone();
                m.forgotten += 1;
            }
        })?;
        if unconfirmed {
            return Err(Error::Invalid(
                "a held range was not confirmed for forgetting".into(),
            ));
        }
        Ok(stays)
    }

    pub fn seal(&self, start: u64, end: u64) -> Result<(), Error> {
        if !self.marks().sealed.covers(start, end) {
            self.remark(|m| {
                m.sealed.add(start, end);
                m.seals += 1;
            })?;
        }
        for lock in &self.locks {
            drop(lock.lock().unwrap_or_else(PoisonError::into_inner));
        }
        Ok(())
    }

    pub fn mark_repaired(&self, start: u64, end: u64) -> Result<(), Error> {
        self.remark(|m| m.repaired.add(start, end))
    }

    pub fn unmark_repaired(&self, start: u64, end: u64) -> Result<(), Error> {
        self.remark(|m| m.repaired.remove(start, end))
    }

    pub fn size(&self, start: u64, end: u64) -> StorageResult<RangeSize> {
        let (bytes, middle) = bisect_range_size(self.engine.as_ref(), span, start, end)?;
        let marks = self.marks();
        let healing = !marks.held.covers(start, end) || marks.repaired.overlaps(start, end);
        Ok(RangeSize {
            span: Some(Span { start, end }),
            bytes,
            middle,
            healing,
            ..Default::default()
        })
    }

    fn remark(&self, change: impl FnOnce(&mut Marks)) -> Result<(), Error> {
        let mut marks = self.marks_mut();
        let mut next = marks.clone();
        change(&mut next);
        let mut batch = WriteBatch::default();
        let mut written = false;
        for (key, old, new) in [
            (HELD, &marks.held, &next.held),
            (SEALED, &marks.sealed, &next.sealed),
            (REPAIRED, &marks.repaired, &next.repaired),
            (STALE, &marks.stale, &next.stale),
        ] {
            if old != new {
                batch.put(key.to_vec(), new.encode());
                written = true;
            }
        }
        if (marks.initialized, marks.fresh) != (next.initialized, next.fresh) {
            batch.put(FRESH.to_vec(), vec![u8::from(next.fresh)]);
            written = true;
        }
        if marks.seals != next.seals {
            batch.put(SEALS.to_vec(), next.seals.encode_to_vec());
            written = true;
        }
        if written {
            self.engine.write(batch)?;
        }
        *marks = next;
        Ok(())
    }
}
