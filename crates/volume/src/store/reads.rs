//! Hot-tier overlay reads, scans, holder recovery log reads and raw repair record scans.

use bedrock_lib::storage::{KeyRange, StorageResult};
use bedrock_lib::volume as pb;
use pb::Refusal;
use prost::Message;

use super::keys::{data_key, log_key};
use super::{
    Actor, Error, MAX_LIMIT, PAGE_BYTES, Store, answer, buried, corrupt, end, missing, span,
};

impl Store {
    /// The slot can answer for `min_seq` when it knows that far is committed, or its log ends in the promise's epoch
    /// (so it matches the holder's) at `min_seq` or later.
    fn caught_up(claim: &pb::ClaimRecord, min_seq: u64) -> bool {
        let end = end(claim);
        claim.committed >= min_seq || (end.epoch == claim.epoch && end.seq >= min_seq)
    }

    /// Values from the overlay, and the positions of keys it lacks while S3 holds the actor (`answer.slot.flushed` > 0):
    /// those are read from the range database at the flushed point or later. Without S3 state a missing key is `None`.
    pub fn read(
        &self,
        actor: &Actor,
        keys: &[Vec<u8>],
        min_seq: u64,
    ) -> Result<(pb::Answer, Vec<pb::Value>, Vec<usize>), Error> {
        let _lock = self.lock(actor);
        let claim = self.load(actor)?;
        if let Some(refused) = buried(&claim) {
            return Ok((refused, Vec::new(), Vec::new()));
        }
        let voting = !claim.repaired;
        if !Self::caught_up(&claim, min_seq) {
            return Ok((
                answer(Refusal::Behind, &claim, voting),
                Vec::new(),
                Vec::new(),
            ));
        }
        let mut values = Vec::with_capacity(keys.len());
        let mut cold = Vec::new();
        let mut bytes = 0;
        let mut key_buf = Vec::with_capacity(actor.prefix.len() + 5 + 32);
        key_buf.extend_from_slice(&actor.prefix);
        key_buf.extend_from_slice(b"data/");
        let base = key_buf.len();
        for key in keys {
            key_buf.truncate(base);
            key_buf.extend_from_slice(key);
            let value = match self.overlay(&key_buf)? {
                Some(record) => record.value,
                None if claim.flushed == 0 => None,
                None => {
                    cold.push(values.len());
                    None
                }
            };
            let value = pb::Value {
                key: key.clone(),
                value,
            };
            bytes += value.encoded_len() + 10;
            if bytes > PAGE_BYTES {
                return Err(Error::ReplyTooLarge);
            }
            values.push(value);
        }
        Ok((answer(Refusal::None, &claim, voting), values, cold))
    }

    /// Up to `limit` live keys from `start`, in order, and whether more follow. While S3 holds the actor
    /// (`answer.slot.flushed` > 0) the overlay is only part of the answer, so its records come back with deletes
    /// (`value` absent) for the caller to merge over the range database, `limit` counting both.
    pub fn scan(
        &self,
        actor: &Actor,
        start: &[u8],
        limit: u32,
        min_seq: u64,
    ) -> Result<(pb::Answer, Vec<pb::Value>, bool), Error> {
        let _lock = self.lock(actor);
        let claim = self.load(actor)?;
        if let Some(refused) = buried(&claim) {
            return Ok((refused, Vec::new(), false));
        }
        let voting = !claim.repaired;
        if !Self::caught_up(&claim, min_seq) {
            return Ok((answer(Refusal::Behind, &claim, voting), Vec::new(), false));
        }
        let cold = claim.flushed > 0;
        let limit = limit.clamp(1, MAX_LIMIT) as usize;
        let prefix = data_key(actor, b"");
        let range = KeyRange {
            start: data_key(actor, start),
            end: KeyRange::prefix(prefix.clone()).end,
        };
        let mut values = Vec::new();
        let mut page_bytes = 0;
        for item in self.engine.scan(&range)? {
            let (key, bytes) = item?;
            let record = pb::OverlayRecord::decode(bytes.as_slice())
                .map_err(|e| corrupt("an overlay record", e))?;
            if record.value.is_none() && !cold {
                continue;
            }
            let value = pb::Value {
                key: key[prefix.len()..].to_vec(),
                value: record.value,
            };
            let size = value.encoded_len() + 10;
            if values.len() == limit || (!values.is_empty() && page_bytes + size > PAGE_BYTES) {
                return Ok((answer(Refusal::None, &claim, voting), values, true));
            }
            page_bytes += size;
            values.push(value);
        }
        Ok((answer(Refusal::None, &claim, voting), values, false))
    }

    /// The claimant's recovery read: up to `limit` log entries from `from`, or from the first after the flushed point,
    /// and whether more follow. Only the holder the slot promised at `epoch` may read; S3 holds the rest.
    pub fn log(
        &self,
        actor: &Actor,
        holder: &pb::Holder,
        epoch: u64,
        from: u64,
        limit: u32,
    ) -> Result<(pb::Answer, Vec<pb::Entry>, bool), Error> {
        let _lock = self.lock(actor);
        let claim = self.load(actor)?;
        if let Some(refused) = buried(&claim) {
            return Ok((refused, Vec::new(), false));
        }
        let voting = !claim.repaired;
        if claim.epoch != epoch || claim.holder.as_ref() != Some(holder) {
            return Ok((
                answer(Refusal::NotPromised, &claim, voting),
                Vec::new(),
                false,
            ));
        }
        let from = from.max(claim.flushed + 1);
        let end = end(&claim).seq;
        let through = end.min(from.saturating_add(u64::from(limit.clamp(1, MAX_LIMIT)) - 1));
        let mut entries = Vec::new();
        let mut bytes = 0;
        if from <= through {
            let range = KeyRange::new(log_key(actor, from), log_key(actor, through + 1));
            let mut page_full = false;
            for item in self.engine.scan(&range)? {
                let (_, raw) = item?;
                let entry =
                    pb::Entry::decode(raw.as_slice()).map_err(|e| corrupt("a log entry", e))?;
                let expected = from + entries.len() as u64;
                if entry.seq != expected {
                    return Err(missing(expected));
                }
                let size = entry.encoded_len() + 10;
                if !entries.is_empty() && bytes + size > PAGE_BYTES {
                    page_full = true;
                    break;
                }
                bytes += size;
                entries.push(entry);
            }
            if !page_full {
                let next = from + entries.len() as u64;
                if next <= through {
                    return Err(missing(next));
                }
            }
        }
        let last = from + entries.len() as u64 - 1;
        Ok((answer(Refusal::None, &claim, voting), entries, last < end))
    }

    /// Up to `limit` raw records of `[start, end)` after `after`, for a peer's repair copy (S-06), and whether more
    /// follow.
    pub fn records(
        &self,
        start: u64,
        end: u64,
        after: &[u8],
        limit: u32,
    ) -> StorageResult<(Vec<pb::Record>, bool)> {
        let range = span(start, end);
        let after = (!after.is_empty()).then_some(after);
        let Some(bounds) = range.bounds_after(after) else {
            return Ok((Vec::new(), false));
        };
        let range = KeyRange {
            start: match bounds.0 {
                std::ops::Bound::Included(k) => k.to_vec(),
                // The first key after `after`.
                _ => [after.unwrap_or_default(), &[0]].concat(),
            },
            end: range.end.clone(),
        };
        let limit = limit.clamp(1, MAX_LIMIT) as usize;
        let mut records = Vec::new();
        let mut bytes = 0;
        for item in self.engine.scan(&range)? {
            let (key, value) = item?;
            let record = pb::Record { key, value };
            let size = record.encoded_len() + 10;
            if records.len() == limit || (!records.is_empty() && bytes + size > PAGE_BYTES) {
                return Ok((records, true));
            }
            bytes += size;
            records.push(record);
        }
        Ok((records, false))
    }
}
