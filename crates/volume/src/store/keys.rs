//! Actor identity and slot-store key encoding.

use bedrock_lib::actors::ActorId;
use bedrock_lib::storage::KeyRange;
use bedrock_lib::volume as pb;
use prost::Message;

use super::{Error, bad_alarm_key, invalid};

/// An actor's key prefix, hash and metrics kind.
#[derive(Clone)]
pub struct Actor {
    pub(super) hash: u64,
    pub(super) prefix: Vec<u8>,
    pub(super) kind: i32,
}

impl Actor {
    /// Checks the ID's format (not its region, which the holder checked) and the namespace.
    pub fn new(actor: &pb::Actor) -> Result<Self, Error> {
        let hash = ActorId::hash_of(&actor.id).map_err(|e| Error::Invalid(e.to_string()))?;
        if actor.namespace.is_empty() || actor.namespace.contains('\0') {
            return invalid("an actor namespace is not empty and has no NUL");
        }
        let mut prefix = Vec::with_capacity(12 + actor.namespace.len() + actor.id.len());
        prefix.extend_from_slice(b"s/");
        prefix.extend_from_slice(&hash.to_be_bytes());
        for part in [&actor.namespace, &actor.id] {
            prefix.extend_from_slice(part.as_bytes());
            prefix.push(0);
        }
        Ok(Actor {
            hash,
            prefix,
            kind: actor.kind,
        })
    }

    pub fn hash(&self) -> u64 {
        self.hash
    }

    pub fn kind(&self) -> i32 {
        self.kind
    }

    pub(super) fn namespace(&self) -> &str {
        let name = &self.prefix[10..];
        let end = name.iter().position(|b| *b == 0).unwrap_or(name.len());
        std::str::from_utf8(&name[..end]).expect("built from a str")
    }

    /// `{hash}{namespace}\0{id}\0`: the actor's key prefix without the slot store's `s/`, as the range database keys it.
    pub fn name(&self) -> &[u8] {
        &self.prefix[2..]
    }

    /// The actor whose slot-store prefix `prefix` is, back from its bytes.
    pub fn parse(prefix: &[u8], kind: i32) -> Option<pb::Actor> {
        let rest = prefix.strip_prefix(b"s/")?.get(8..)?;
        let mut parts = rest.split(|b| *b == 0);
        let namespace = String::from_utf8(parts.next()?.to_vec()).ok()?;
        let id = String::from_utf8(parts.next()?.to_vec()).ok()?;
        Some(pb::Actor {
            namespace,
            id,
            kind,
        })
    }

    /// Parses a range-database key `{hash}{namespace}\0{id}\0...` into its actor and prefix length.
    pub fn parse_name(key: &[u8], kind: i32) -> Option<(pb::Actor, usize)> {
        let mut parts = key.get(8..)?.splitn(3, |b| *b == 0);
        let namespace = std::str::from_utf8(parts.next()?).ok()?;
        let id = std::str::from_utf8(parts.next()?).ok()?;
        parts.next()?;
        let actor = pb::Actor {
            namespace: namespace.into(),
            id: id.into(),
            kind,
        };
        let parsed = Actor::new(&actor).ok()?;
        (parsed.hash.to_be_bytes() == key[..8]).then_some((actor, parsed.name().len()))
    }

    fn key(&self, suffix: &[u8]) -> Vec<u8> {
        [self.prefix.as_slice(), suffix].concat()
    }
}

pub fn claim_key(actor: &Actor) -> Vec<u8> {
    actor.key(b"claim")
}

pub(super) fn alarm_actor(prefix: &[u8]) -> Result<pb::Actor, Error> {
    let wire = Actor::parse(prefix, 0).ok_or_else(bad_alarm_key)?;
    let actor = Actor::new(&wire).map_err(|_| bad_alarm_key())?;
    if actor.prefix != prefix {
        return Err(bad_alarm_key());
    }
    Ok(wire)
}

pub(super) fn log_key(actor: &Actor, seq: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(actor.prefix.len() + 4 + 8);
    out.extend_from_slice(&actor.prefix);
    out.extend_from_slice(b"log/");
    out.extend_from_slice(&seq.to_be_bytes());
    out
}

pub(super) fn data_key(actor: &Actor, key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(actor.prefix.len() + 5 + key.len());
    out.extend_from_slice(&actor.prefix);
    out.extend_from_slice(b"data/");
    out.extend_from_slice(key);
    out
}

pub(super) fn owed_key(actor: &Actor) -> Vec<u8> {
    actor.key(b"owed")
}

/// The tombstone index entry of a deleted actor (S-05b).
pub(super) fn gone_key(actor: &Actor, claim: &pb::ClaimRecord) -> Option<Vec<u8>> {
    claim.deleted?;
    Some(
        [
            b"gone/".as_slice(),
            &claim.deleted_at_ms.to_be_bytes(),
            &actor.prefix[2..],
        ]
        .concat(),
    )
}

/// Every actor key whose hash lies in `[start, end)`, `end` 0 meaning 2⁶⁴.
pub fn span(start: u64, end: u64) -> KeyRange {
    let at = |hash: u64| [b"s/".as_slice(), &hash.to_be_bytes()].concat();
    match end {
        0 => KeyRange {
            start: at(start),
            end: KeyRange::prefix(*b"s/").end,
        },
        end => KeyRange::new(at(start), at(end)),
    }
}

/// The length of an actor key's prefix, `s/{hash}{namespace}\0{id}\0`, or `None` for another key.
pub fn prefix_len(key: &[u8]) -> Option<usize> {
    let rest = key.strip_prefix(b"s/")?.get(8..)?;
    let first = rest.iter().position(|b| *b == 0)?;
    let second = rest[first + 1..].iter().position(|b| *b == 0)?;
    Some(10 + first + second + 2)
}

pub(super) fn log_bytes(actor: &Actor, entry: &pb::Entry) -> i64 {
    (actor.prefix.len() + 12 + entry.encoded_len()) as i64
}

pub(super) fn overlay_size(key: &[u8], record: Option<&pb::OverlayRecord>) -> i64 {
    record.map_or(0, |r| (key.len() + r.encoded_len()) as i64)
}
