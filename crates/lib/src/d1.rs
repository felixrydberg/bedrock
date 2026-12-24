//! D1 database records (#119 / S-11, #203 / S-11b, `statefull/v2.md` §8, §9). A database is one actor of kind `d1` in
//! the actor namespace [`NAMESPACE_ID`], whose ID is the database ID. Its record is `d1/{id}` in Quicksilver's
//! `infrastructure` namespace and holds the owner and name; read replicas and other settings come later.
//!
//! The cell Gateway's management API calls these. The record, its names and its two-step delete are [`records`]'s; the
//! purge goes to the actor like a query ([`purge_event`]), so the router finds a live holder.

use std::time::Duration;

use prost::Message;
use tonic::Status;

use crate::actors::Kind;
use crate::cdn::{self, Bulks};
use crate::client::Client;
use crate::records::{self, Record};
use crate::volume as pb;

/// The actor namespace every D1 database's actor is in.
pub const NAMESPACE_ID: &str = "d1";
/// Records this code writes; any other version is refused rather than misread.
pub const FORMAT_VERSION: u32 = 1;
/// Cloudflare's SQL query duration limit; it covers the whole batch.
pub const TIMEOUT: Duration = Duration::from_secs(30);
/// The year 10000 in Unix milliseconds, which RFC 3339 cannot represent.
const YEAR_10000_MS: u64 = 253_402_300_800_000;
/// The method of a [`purge_event`]. Public and binding requests are always `POST`.
const PURGE: &str = "DELETE";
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
    /// Wall-clock milliseconds since the Unix epoch.
    #[prost(uint64, tag = "5")]
    pub created_at: u64,
}

impl Database {
    /// Decodes and validates a stored record.
    pub fn decode_record(bytes: &[u8]) -> Result<Self, Status> {
        records::decode(bytes)
    }
}

impl Record for Database {
    const PREFIX: &'static str = "d1/";
    const KIND: &'static str = "D1 database";

    fn valid(&self) -> bool {
        self.version == FORMAT_VERSION
            && !self.owner.is_empty()
            && !self.name.is_empty()
            && self.created_at < YEAR_10000_MS
    }

    fn owner(&self) -> &str {
        &self.owner
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// `d1/{id}`, for a well-formed actor ID.
pub fn key(id: &str) -> Result<Vec<u8>, Status> {
    records::key::<Database>(id)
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
    records::read(client, id, min_revision).await
}

/// `owner`'s databases ([`records::list`]).
pub async fn list(
    client: &Client,
    owner: &str,
    min_revision: u64,
) -> Result<(Vec<(String, Database)>, u64), Status> {
    records::list(client, owner, min_revision).await
}

/// Creates a database in `region` ([`records::create`]).
pub async fn create(
    client: &Client,
    bulks: &dyn Bulks,
    region: &str,
    owner: &str,
    name: &str,
) -> Result<(String, Database), cdn::Error> {
    let record = Database {
        version: FORMAT_VERSION,
        owner: owner.into(),
        name: name.into(),
        created_at: crate::wall_ms(),
    };
    records::create(client, bulks, region, &record, |_| Ok(())).await
}

/// The event that deletes a database: an HTTP `DELETE` whose body is the `revision` its record was read at, sent with its
/// owner as a query is. Only platform code builds one: public and binding requests are `POST`, and the host takes events
/// from its own cell's Gateways. A host that did it answers status 200.
pub fn purge_event(revision: u64) -> Vec<u8> {
    pb::HttpRequest {
        method: PURGE.into(),
        body: revision.to_string().into_bytes(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The revision of a [`purge_event`]; `None` for any other payload.
pub fn purge_of(payload: &[u8]) -> Option<u64> {
    let request = pb::HttpRequest::decode(payload).ok()?;
    (request.method == PURGE).then_some(())?;
    std::str::from_utf8(&request.body).ok()?.parse().ok()
}

/// [`records::admit_purge`] for a database.
pub async fn admit_purge(
    client: &Client,
    id: &str,
    owner: &str,
    revision: u64,
) -> Result<(), Status> {
    records::admit_purge::<Database>(client, id, owner, revision).await
}

/// [`records::remove`] for a database.
pub async fn remove(bulks: &dyn Bulks, id: &str) -> Result<(), cdn::Error> {
    records::remove::<Database>(bulks, id).await
}

#[cfg(test)]
#[path = "../tests/unit/d1.rs"]
mod tests;
