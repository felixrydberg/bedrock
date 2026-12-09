//! Cold-tier actor metadata encoding and range-database key helpers.

use bedrock_lib::storage::StorageError;
use bedrock_lib::volume as pb;

/// What a range database holds for an actor besides its keys: the sequence they are at, its epoch, the alarm, and the
/// log's first `MOVE` as (sequence, epoch) once it is flushed (S-17), which a slot skipping to S3 keeps.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Meta {
    pub seq: u64,
    pub epoch: u64,
    pub alarm: Option<u64>,
    pub moved: Option<(u64, u64)>,
}

impl Meta {
    /// Two words, then the alarm and the `MOVE`'s two words when present: 16, 24, 32 or 40 bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = [self.seq.to_be_bytes(), self.epoch.to_be_bytes()].concat();
        if let Some(alarm) = self.alarm {
            bytes.extend_from_slice(&alarm.to_be_bytes());
        }
        if let Some((seq, epoch)) = self.moved {
            bytes.extend_from_slice(&[seq.to_be_bytes(), epoch.to_be_bytes()].concat());
        }
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let word = |at: usize| Some(u64::from_be_bytes(bytes.get(at..at + 8)?.try_into().ok()?));
        let (alarm, moved) = match bytes.len() {
            16 => (None, None),
            24 => (Some(word(16)?), None),
            32 => (None, Some((word(16)?, word(24)?))),
            40 => (Some(word(16)?), Some((word(24)?, word(32)?))),
            _ => return None,
        };
        Some(Meta {
            seq: word(0)?,
            epoch: word(8)?,
            alarm,
            moved,
        })
    }

    /// The first `MOVE`, as a log position.
    pub fn moved(&self) -> Option<pb::LogEnd> {
        self.moved.map(|(seq, epoch)| pb::LogEnd { seq, epoch })
    }
}

pub fn data_key(actor: &[u8], key: &[u8]) -> Vec<u8> {
    [actor, b"d", key].concat()
}

pub fn meta_key(actor: &[u8]) -> Vec<u8> {
    [actor, b"m"].concat()
}

pub(super) fn undecodable() -> StorageError {
    StorageError::Corruption(bedrock_lib::storage::ErrorContext {
        engine: "volume",
        instance: String::new(),
        file: None,
        partition: None,
        detail: "an actor meta does not decode".into(),
    })
}
