//! D1 database records (#119 / S-11, `statefull/v2.md` §8, §9). A database is one actor of kind `d1` in the actor
//! namespace [`NAMESPACE_ID`], whose ID is the database ID. Its record is `d1/{id}` in Quicksilver's `infrastructure`
//! namespace and holds the owner and name; read replicas and other settings come later.
//!
//! [`create`] writes a new record; [`delete`] marks it [`State::Deleting`], after which the actor refuses every request
//! once its Quicksilver replica has that record. Purging a deleted database's storage, and the management REST API, are
//! follow-ups.

use std::time::Duration;

use prost::Message;
use tonic::{Code, Status};

use crate::actors::{self, ActorId, Kind, Topology};
use crate::cdn::{self, Bulks, retry};
use crate::client::Client;
use crate::volume as pb;

/// The actor namespace every D1 database's actor is in.
pub const NAMESPACE_ID: &str = "d1";
const PREFIX: &str = "d1/";
/// Records this code writes; any other version is refused rather than misread.
pub const FORMAT_VERSION: u32 = 1;
/// Cloudflare's SQL query duration limit; it covers the whole batch.
pub const TIMEOUT: Duration = Duration::from_secs(30);
/// Conflicting writes tolerated before [`delete`] gives up.
const PLANS: u32 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum State {
    Active = 0,
    /// Final: the database refuses every request.
    Deleting = 1,
}

/// The value at `d1/{id}`.
#[derive(Clone, PartialEq, Message)]
pub struct Database {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    /// The tenant the database belongs to; a public request must carry it.
    #[prost(string, tag = "2")]
    pub owner: String,
    #[prost(string, tag = "3")]
    pub name: String,
    #[prost(enumeration = "State", tag = "4")]
    pub state: i32,
}

impl Database {
    /// Decodes and validates a stored record.
    pub fn decode_record(bytes: &[u8]) -> Result<Self, Status> {
        let record = Self::decode(bytes).map_err(|e| Status::data_loss(e.to_string()))?;
        if record.version != FORMAT_VERSION
            || State::try_from(record.state).is_err()
            || record.owner.is_empty()
            || record.name.is_empty()
        {
            return Err(Status::data_loss("invalid D1 database record"));
        }
        Ok(record)
    }

    pub fn active(&self) -> bool {
        self.state == State::Active as i32
    }
}

/// `d1/{id}`, for a well-formed actor ID.
pub fn key(id: &str) -> Result<Vec<u8>, Status> {
    ActorId::hash_of(id).map_err(|e| Status::invalid_argument(format!("D1 database ID: {e}")))?;
    Ok(format!("{PREFIX}{id}").into_bytes())
}

/// The actor that holds database `id`.
pub fn actor(id: &str) -> pb::Actor {
    pb::Actor {
        namespace: NAMESPACE_ID.into(),
        id: id.into(),
        kind: Kind::D1 as i32,
    }
}

/// Database `id`'s record and the revision that proves it; `None` when it does not exist.
pub async fn read(
    client: &Client,
    id: &str,
    min_revision: u64,
) -> Result<(Option<Database>, u64), Status> {
    let found = client
        .get(
            actors::SERVICE,
            actors::DATASET,
            actors::NAMESPACE,
            &key(id)?,
            min_revision,
        )
        .await?;
    let record = found
        .value
        .map(|bytes| Database::decode_record(&bytes))
        .transpose()?;
    Ok((record, found.revision))
}

/// Creates a database in `region` for `owner`; returns its ID and the revision from which its record is readable.
pub async fn create(
    client: &Client,
    bulks: &dyn Bulks,
    region: &str,
    owner: &str,
    name: &str,
) -> Result<(String, u64), cdn::Error> {
    if owner.is_empty() || name.is_empty() {
        return Err(cdn::Error::Invalid(
            "a D1 database needs an owner and a name".into(),
        ));
    }
    let (topology, _) = Topology::read(client, region, 0)
        .await
        .map_err(topology_error)?;
    let regions = [(region.to_owned(), topology)].into();
    let id = ActorId::unique(&regions, region)
        .map_err(|e| cdn::Error::Invalid(e.to_string()))?
        .to_string();
    let record = Database {
        version: FORMAT_VERSION,
        owner: owner.into(),
        name: name.into(),
        state: State::Active as i32,
    };
    // A fresh 128-bit random ID: no existing record to check against.
    let change = vec![(key(&id).expect("valid ID"), Some(record.encode_to_vec()))];
    let revision =
        retry(|| bulks.commit(actors::DATASET, actors::NAMESPACE, change.clone(), None)).await?;
    Ok((id, revision))
}

/// A failed topology read: a retryable one is unavailable, an unknown region or unreadable record is refused.
fn topology_error(error: actors::Error) -> cdn::Error {
    match error {
        actors::Error::Read(Code::Unavailable | Code::DeadlineExceeded, _) => {
            cdn::Error::Unavailable(error.to_string())
        }
        _ => cdn::Error::Invalid(error.to_string()),
    }
}

/// Marks database `id` deleting; `Ok(None)` when there is no such database. Returns the revision from which the
/// deleting record is readable. `None` may come from a replica still behind the database's creation: the management
/// endpoint must pass [`create`]'s revision, or read from the writer, before it answers "not found".
///
/// The record alone is no fence: until the holder's replica has it, the database still runs SQL. The endpoint must also
/// delete the actor, as a KV purge does, before it answers success: its tombstone in the slots refuses every later claim
/// and append.
pub async fn delete(
    client: &Client,
    bulks: &dyn Bulks,
    id: &str,
) -> Result<Option<u64>, cdn::Error> {
    let key = key(id).map_err(|e| cdn::Error::Invalid(e.message().to_owned()))?;
    let mut at = 0;
    for _ in 0..PLANS {
        let (record, revision) = read(client, id, at)
            .await
            .map_err(|e| cdn::Error::Unavailable(e.to_string()))?;
        let Some(mut record) = record else {
            return Ok(None);
        };
        if !record.active() {
            return Ok(Some(revision));
        }
        record.state = State::Deleting as i32;
        let change = vec![(key.clone(), Some(record.encode_to_vec()))];
        match retry(|| {
            bulks.commit(
                actors::DATASET,
                actors::NAMESPACE,
                change.clone(),
                Some(revision),
            )
        })
        .await
        {
            Err(cdn::Error::Conflict(head)) => at = head,
            Ok(committed) => return Ok(Some(committed)),
            Err(error) => return Err(error),
        }
    }
    Err(cdn::Error::Unavailable(format!(
        "infrastructure changed under {PLANS} plans in a row"
    )))
}

#[cfg(test)]
#[path = "../tests/unit/d1.rs"]
mod tests;
