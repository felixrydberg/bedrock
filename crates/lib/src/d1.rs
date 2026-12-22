//! D1 database records (#119 / S-11, #203 / S-11b, `statefull/v2.md` §8, §9). A database is one actor of kind `d1` in
//! the actor namespace [`NAMESPACE_ID`], whose ID is the database ID. Its record is `d1/{id}` in Quicksilver's
//! `infrastructure` namespace and holds the owner and name; read replicas and other settings come later.
//!
//! The cell Gateway's management API calls these. [`create`] writes a new record. A delete is four steps, each safe to
//! repeat, so an interrupted one is retried from the start:
//! 1. [`delete`] marks the record [`State::Deleting`], which is final, and writes a marker at `d1-delete/{id}`.
//! 2. [`purge_event`] goes to the actor like a query, so the router finds a live holder.
//! 3. The host that takes it checks the record ([`admit_purge`]) and deletes the actor (S-05b). Its tombstone in the
//!    slots refuses every later claim, also one by a host whose Quicksilver replica still has the record active.
//! 4. [`remove`] deletes the record and its marker.
//!
//! A marker that stays is a delete nobody finished: cell Gateways read [`deleting`] and take the steps again (#218).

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
/// Deletes in progress, valued with the big-endian Unix milliseconds each began. Outside [`PREFIX`], which lists scan.
const DELETING: &str = "d1-delete/";
/// Records this code writes; any other version is refused rather than misread.
pub const FORMAT_VERSION: u32 = 1;
/// Cloudflare's SQL query duration limit; it covers the whole batch.
pub const TIMEOUT: Duration = Duration::from_secs(30);
/// The header a request's owner travels in: the tenant of a binding's deployment, or of a public request's API key.
pub const OWNER: &str = "bedrock-owner";
/// The year 10000 in Unix milliseconds, which RFC 3339 cannot represent.
const YEAR_10000_MS: u64 = 253_402_300_800_000;
/// The longest database name, in bytes.
const MAX_NAME: usize = 512;
/// Conflicting writes tolerated before a write gives up.
const PLANS: u32 = 16;
/// The method of a [`purge_event`]. Public and binding requests are always `POST`.
const PURGE: &str = "DELETE";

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
    /// Wall-clock milliseconds since the Unix epoch.
    #[prost(uint64, tag = "5")]
    pub created_at: u64,
}

impl Database {
    /// Decodes and validates a stored record.
    pub fn decode_record(bytes: &[u8]) -> Result<Self, Status> {
        let record = Self::decode(bytes).map_err(|e| Status::data_loss(e.to_string()))?;
        if record.version != FORMAT_VERSION
            || State::try_from(record.state).is_err()
            || record.owner.is_empty()
            || record.name.is_empty()
            || record.created_at >= YEAR_10000_MS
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

/// `owner`'s active databases with their IDs, in ID order, and the lowest revision among the ranges read, each at least
/// at `min_revision`. A commit expecting that revision succeeds only if nothing read has changed.
// ponytail: reads every tenant's records; an index by owner when that gets slow.
pub async fn list(
    client: &Client,
    owner: &str,
    min_revision: u64,
) -> Result<(Vec<(String, Database)>, u64), Status> {
    let (mut databases, mut revision, mut after) = (Vec::new(), u64::MAX, Vec::new());
    loop {
        let page = client
            .list(
                actors::SERVICE,
                actors::DATASET,
                actors::NAMESPACE,
                PREFIX.as_bytes(),
                &after,
                0,
                min_revision,
            )
            .await?;
        revision = revision.min(page.revision);
        for (key, value) in page.entries {
            let record = match Database::decode_record(&value) {
                Ok(record) => record,
                // Another tenant's record, invalid or of a newer version, must not fail this tenant's listing.
                Err(error)
                    if Database::decode(value.as_slice())
                        .is_ok_and(|r| !r.owner.is_empty() && r.owner != owner) =>
                {
                    tracing::warn!(key = %String::from_utf8_lossy(&key), %error, "skipped another tenant's record");
                    after = key;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if record.owner == owner && record.active() {
                let id = String::from_utf8(key[PREFIX.len()..].to_vec())
                    .map_err(|_| Status::data_loss("a D1 database key is not UTF-8"))?;
                databases.push((id, record));
            }
            after = key;
        }
        if !page.more {
            return Ok((databases, revision));
        }
    }
}

/// The IDs of the databases being deleted with the wall-clock milliseconds each delete began, in ID order, and the
/// lowest revision among the ranges read.
pub async fn deleting(client: &Client) -> Result<(Vec<(String, u64)>, u64), Status> {
    let (mut pending, mut revision, mut after) = (Vec::new(), u64::MAX, Vec::new());
    loop {
        let page = client
            .list(
                actors::SERVICE,
                actors::DATASET,
                actors::NAMESPACE,
                DELETING.as_bytes(),
                &after,
                0,
                0,
            )
            .await?;
        revision = revision.min(page.revision);
        for (key, value) in page.entries {
            if let Ok(id) = std::str::from_utf8(&key[DELETING.len()..]) {
                // An unreadable time counts as long ago: the delete itself is still checked at every step.
                let at = value.try_into().map_or(0, u64::from_be_bytes);
                pending.push((id.to_owned(), at));
            }
            after = key;
        }
        if !page.more {
            return Ok((pending, revision));
        }
    }
}

/// Creates a database in `region` for `owner`, whose active databases must have other names, and returns its ID and
/// record. Once it fails as unavailable, the database may still exist.
pub async fn create(
    client: &Client,
    bulks: &dyn Bulks,
    region: &str,
    owner: &str,
    name: &str,
) -> Result<(String, Database), cdn::Error> {
    if owner.is_empty()
        || name.is_empty()
        || name.len() > MAX_NAME
        || name.chars().any(char::is_control)
    {
        return Err(cdn::Error::Invalid(format!(
            "a D1 database needs an owner and a name of 1 to {MAX_NAME} bytes without control characters"
        )));
    }
    let (topology, _) = Topology::read(client, region, 0)
        .await
        .map_err(topology_error)?;
    let regions = [(region.to_owned(), topology)].into();
    let (mut at, mut tried) = (0, None);
    for _ in 0..PLANS {
        let (databases, revision) =
            retry(|| async { list(client, owner, at).await.map_err(unavailable) }).await?;
        // The conflict was this create's own commit, whose acknowledgment was lost.
        if let Some(created) = databases.iter().find(|(id, _)| tried.as_ref() == Some(id)) {
            return Ok(created.clone());
        }
        if databases.iter().any(|(_, database)| database.name == name) {
            return Err(cdn::Error::Invalid(
                "a database with this name already exists".into(),
            ));
        }
        // Another ID for every plan: the last one may have been created and deleted since.
        let id = ActorId::unique(&regions, region)
            .map_err(|e| cdn::Error::Invalid(e.to_string()))?
            .to_string();
        let record = Database {
            version: FORMAT_VERSION,
            owner: owner.into(),
            name: name.into(),
            state: State::Active as i32,
            created_at: crate::wall_ms(),
        };
        match commit(bulks, &id, Some(&record), None, Some(revision)).await {
            Err(cdn::Error::Conflict(head)) => (at, tried) = (head, Some(id)),
            Err(error) => return Err(error),
            Ok(_) => return Ok((id, record)),
        }
    }
    Err(contended())
}

/// Commits database `id`'s record, or its removal, while the namespace's head is `expected`. `marker` also writes
/// (`Some(Some(began))`) or removes (`Some(None)`) its [`DELETING`] key in the same revision.
async fn commit(
    bulks: &dyn Bulks,
    id: &str,
    record: Option<&Database>,
    marker: Option<Option<u64>>,
    expected: Option<u64>,
) -> Result<u64, cdn::Error> {
    let key = key(id).map_err(|e| cdn::Error::Invalid(e.message().to_owned()))?;
    let mut change = vec![(key, record.map(Message::encode_to_vec))];
    if let Some(began) = marker {
        let value = began.map(|at| at.to_be_bytes().to_vec());
        change.push((format!("{DELETING}{id}").into_bytes(), value));
    }
    retry(|| bulks.commit(actors::DATASET, actors::NAMESPACE, change.clone(), expected)).await
}

fn contended() -> cdn::Error {
    cdn::Error::Unavailable(format!(
        "infrastructure changed under {PLANS} plans in a row"
    ))
}

fn unavailable(status: Status) -> cdn::Error {
    cdn::Error::Unavailable(status.to_string())
}

/// [`read`], tried again while the replicas are behind `min_revision` or out of reach.
async fn read_at(
    client: &Client,
    id: &str,
    min_revision: u64,
) -> Result<(Option<Database>, u64), cdn::Error> {
    retry(|| async { read(client, id, min_revision).await.map_err(unavailable) }).await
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

/// Marks `owner`'s database `id` deleting and returns the revision from which that is readable; `Ok(None)` when `owner`
/// has no such database. A replica may be behind the database's creation, so an absent record is committed as absent:
/// success proves it was so at the writer's head.
///
/// The record alone is no fence: until the holder's replica has it, the database still runs SQL. Only a deleted actor
/// never does again.
pub async fn delete(
    client: &Client,
    bulks: &dyn Bulks,
    owner: &str,
    id: &str,
) -> Result<Option<u64>, cdn::Error> {
    if key(id).is_err() {
        return Ok(None);
    }
    let mut at = 0;
    for _ in 0..PLANS {
        let (mut record, revision) = read_at(client, id, at).await?;
        match &mut record {
            Some(record) if record.owner != owner => return Ok(None),
            Some(record) if !record.active() => return Ok(Some(revision)),
            Some(record) => record.state = State::Deleting as i32,
            None => {}
        }
        let marker = record.as_ref().map(|_| Some(crate::wall_ms()));
        match commit(bulks, id, record.as_ref(), marker, Some(revision)).await {
            Err(cdn::Error::Conflict(head)) => at = head,
            Ok(committed) => return Ok(record.map(|_| committed)),
            Err(error) => return Err(error),
        }
    }
    Err(contended())
}

/// The event that deletes a database's actor: an HTTP `DELETE` whose body is the `revision` its record is deleting at.
/// It needs no credential, since it only finishes what the record already says. A host that did it answers status 200.
pub fn purge_event(revision: u64) -> Vec<u8> {
    pb::HttpRequest {
        method: PURGE.into(),
        body: revision.to_string().into_bytes(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The revision of a [`purge_event`]; `None` for any other payload.
pub fn purge_revision(payload: &[u8]) -> Option<u64> {
    let request = pb::HttpRequest::decode(payload).ok()?;
    (request.method == PURGE).then_some(())?;
    std::str::from_utf8(&request.body).ok()?.parse().ok()
}

/// Whether the host may delete database `id`'s actor: only while its record at `revision` or later is deleting.
pub async fn admit_purge(client: &Client, id: &str, revision: u64) -> Result<(), Status> {
    let (record, _) = read_at(client, id, revision)
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    if record.is_none_or(|record| record.active()) {
        return Err(Status::failed_precondition(
            "only a deleting D1 database can be purged",
        ));
    }
    Ok(())
}

/// Removes database `id`'s record and marker, once its actor is deleted. Nothing writes a deleting record and no ID is used twice,
/// so this expects no revision.
pub async fn remove(bulks: &dyn Bulks, id: &str) -> Result<(), cdn::Error> {
    commit(bulks, id, None, Some(None), None).await.map(|_| ())
}

#[cfg(test)]
#[path = "../tests/unit/d1.rs"]
mod tests;
