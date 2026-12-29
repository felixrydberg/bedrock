//! Records a management API writes (D1 databases, queues): `{PREFIX}{id}` in Quicksilver's `infrastructure` namespace,
//! owned by a tenant, under a name no other of that tenant's records of the kind has. The record names one actor.
//!
//! A delete is two steps, each safe to repeat, so an interrupted one is retried from the start:
//! 1. The host that holds the actor checks the owner against the record ([`admit_purge`]) and deletes the actor (S-05b).
//!    Once two slots hold its tombstone it is gone: no claim serves it again, also one by a host whose Quicksilver
//!    replica still has the record.
//! 2. [`remove`] deletes the record.
//!
//! The data goes first, so a delete that stops partway leaves the record listed, and repeating it finishes it.

use tonic::{Code, Status};

use crate::actors::{self, ActorId, Topology};
use crate::cdn::{self, Bulks, retry};
use crate::client::Client;

/// The longest name, in bytes.
pub const MAX_NAME: usize = 512;
/// Conflicting writes tolerated before a write gives up.
const PLANS: u32 = 16;

pub trait Record: prost::Message + Default + Clone {
    const PREFIX: &'static str;
    /// What errors call it, such as `queue`.
    const KIND: &'static str;
    /// Whether a stored record can be read.
    fn valid(&self) -> bool;
    fn owner(&self) -> &str;
    fn name(&self) -> &str;
}

/// Decodes and validates a stored record.
pub fn decode<R: Record>(bytes: &[u8]) -> Result<R, Status> {
    let record = R::decode(bytes).map_err(|e| Status::data_loss(e.to_string()))?;
    if !record.valid() {
        return Err(Status::data_loss(format!("invalid {} record", R::KIND)));
    }
    Ok(record)
}

/// `{PREFIX}{id}`, for a well-formed actor ID.
pub fn key<R: Record>(id: &str) -> Result<Vec<u8>, Status> {
    ActorId::hash_of(id).map_err(|e| Status::invalid_argument(format!("{} ID: {e}", R::KIND)))?;
    Ok(format!("{}{id}", R::PREFIX).into_bytes())
}

/// Record `id` and the revision that proves it; `None` when it does not exist.
pub async fn read<R: Record>(
    client: &Client,
    id: &str,
    min_revision: u64,
) -> Result<(Option<R>, u64), Status> {
    let found = client
        .get(
            actors::SERVICE,
            actors::DATASET,
            actors::NAMESPACE,
            &key::<R>(id)?,
            min_revision,
        )
        .await?;
    let record = found.value.map(|bytes| decode(&bytes)).transpose()?;
    Ok((record, found.revision))
}

/// `owner`'s records with their IDs, in ID order, and the lowest revision among the ranges read, each at least at
/// `min_revision`. A commit expecting that revision succeeds only if nothing read has changed.
// ponytail: reads every tenant's records; an index by owner when that gets slow.
pub async fn list<R: Record>(
    client: &Client,
    owner: &str,
    min_revision: u64,
) -> Result<(Vec<(String, R)>, u64), Status> {
    let (mut records, mut revision, mut after) = (Vec::new(), u64::MAX, Vec::new());
    loop {
        let page = client
            .list(
                actors::SERVICE,
                actors::DATASET,
                actors::NAMESPACE,
                R::PREFIX.as_bytes(),
                &after,
                0,
                min_revision,
            )
            .await?;
        revision = revision.min(page.revision);
        for (key, value) in page.entries {
            let record = match decode::<R>(&value) {
                Ok(record) => record,
                // Another tenant's record, invalid or of a newer version, must not fail this tenant's listing.
                Err(error)
                    if R::decode(value.as_slice())
                        .is_ok_and(|r| !r.owner().is_empty() && r.owner() != owner) =>
                {
                    tracing::warn!(key = %String::from_utf8_lossy(&key), %error, "skipped another tenant's record");
                    after = key;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if record.owner() == owner {
                let id = String::from_utf8(key[R::PREFIX.len()..].to_vec())
                    .map_err(|_| Status::data_loss(format!("a {} key is not UTF-8", R::KIND)))?;
                records.push((id, record));
            }
            after = key;
        }
        if !page.more {
            return Ok((records, revision));
        }
    }
}

/// Whether [`create`] takes `name`.
pub fn is_name(name: &str) -> bool {
    (1..=MAX_NAME).contains(&name.len()) && !name.chars().any(char::is_control)
}

/// Refuses a record that [`create`] and [`update`] would not write.
fn check_new<R: Record>(record: &R) -> Result<(), cdn::Error> {
    if !record.valid() || !is_name(record.name()) {
        return Err(cdn::Error::Invalid(format!(
            "a {} needs an owner, settings within their limits and a name of 1 to {MAX_NAME} bytes without control characters",
            R::KIND
        )));
    }
    Ok(())
}

fn taken<R: Record>() -> cdn::Error {
    cdn::Error::Invalid(format!("a {} with this name already exists", R::KIND))
}

/// Creates `record` in `region`, under a name its owner does not use yet, and returns its ID. `check` sees the owner's
/// other records at the revision the commit expects. Once it fails as unavailable, the record may still exist.
pub async fn create<R: Record>(
    client: &Client,
    bulks: &dyn Bulks,
    region: &str,
    record: &R,
    check: impl Fn(&[(String, R)]) -> Result<(), cdn::Error>,
) -> Result<(String, R), cdn::Error> {
    check_new(record)?;
    let (topology, _) = Topology::read(client, region, 0)
        .await
        .map_err(topology_error)?;
    let regions = [(region.to_owned(), topology)].into();
    let (mut at, mut tried) = (0, None);
    for _ in 0..PLANS {
        let (records, revision) = retry(|| async {
            list::<R>(client, record.owner(), at)
                .await
                .map_err(unavailable)
        })
        .await?;
        // The conflict was this create's own commit, whose acknowledgment was lost.
        if let Some(created) = records.iter().find(|(id, _)| tried.as_ref() == Some(id)) {
            return Ok(created.clone());
        }
        if records.iter().any(|(_, r)| r.name() == record.name()) {
            return Err(taken::<R>());
        }
        check(&records)?;
        // Another ID for every plan: the last one may have been created and deleted since.
        let id = ActorId::unique(&regions, region)
            .map_err(|e| cdn::Error::Invalid(e.to_string()))?
            .to_string();
        match commit::<R>(bulks, &id, Some(record), Some(revision)).await {
            Err(cdn::Error::Conflict(head)) => (at, tried) = (head, Some(id)),
            Err(error) => return Err(error),
            Ok(_) => return Ok((id, record.clone())),
        }
    }
    Err(contended())
}

/// Replaces record `id`, which `record`'s owner must have, as [`create`] writes one. A deleted record stays deleted.
pub async fn update<R: Record>(
    client: &Client,
    bulks: &dyn Bulks,
    id: &str,
    record: &R,
    check: impl Fn(&[(String, R)]) -> Result<(), cdn::Error>,
) -> Result<(), cdn::Error> {
    check_new(record)?;
    let mut at = 0;
    for _ in 0..PLANS {
        let (records, revision) = retry(|| async {
            list::<R>(client, record.owner(), at)
                .await
                .map_err(unavailable)
        })
        .await?;
        if !records.iter().any(|(other, _)| other == id) {
            return Err(cdn::Error::Invalid(format!("{} not found", R::KIND)));
        }
        if records
            .iter()
            .any(|(other, r)| other != id && r.name() == record.name())
        {
            return Err(taken::<R>());
        }
        check(&records)?;
        match commit::<R>(bulks, id, Some(record), Some(revision)).await {
            Err(cdn::Error::Conflict(head)) => at = head,
            result => return result.map(|_| ()),
        }
    }
    Err(contended())
}

/// Commits record `id`, or its removal, while the namespace's head is `expected`.
async fn commit<R: Record>(
    bulks: &dyn Bulks,
    id: &str,
    record: Option<&R>,
    expected: Option<u64>,
) -> Result<u64, cdn::Error> {
    let key = key::<R>(id).map_err(|e| cdn::Error::Invalid(e.message().to_owned()))?;
    let change = vec![(key, record.map(prost::Message::encode_to_vec))];
    retry(|| bulks.commit(actors::DATASET, actors::NAMESPACE, change.clone(), expected)).await
}

/// Whether the host may delete record `id`'s actor: only while the record at `revision` or later is `owner`'s.
pub async fn admit_purge<R: Record>(
    client: &Client,
    id: &str,
    owner: &str,
    revision: u64,
) -> Result<(), Status> {
    // Tried again while the replicas are behind `revision` or out of reach.
    let (record, _) =
        retry(|| async { read::<R>(client, id, revision).await.map_err(unavailable) })
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
    match record {
        Some(record) if record.owner() == owner => Ok(()),
        Some(_) => Err(Status::permission_denied(format!(
            "the {} belongs to another owner",
            R::KIND
        ))),
        // Another delete finished since the caller read the record.
        None => Err(Status::not_found(format!("{} not found", R::KIND))),
    }
}

/// Removes record `id`, once its actor is deleted. Removing it again does no harm and no ID is used twice, so this
/// expects no revision.
pub async fn remove<R: Record>(bulks: &dyn Bulks, id: &str) -> Result<(), cdn::Error> {
    commit::<R>(bulks, id, None, None).await.map(|_| ())
}

fn contended() -> cdn::Error {
    cdn::Error::Unavailable(format!(
        "infrastructure changed under {PLANS} plans in a row"
    ))
}

fn unavailable(status: Status) -> cdn::Error {
    cdn::Error::Unavailable(status.to_string())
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

#[cfg(test)]
#[path = "../tests/unit/records.rs"]
mod tests;
