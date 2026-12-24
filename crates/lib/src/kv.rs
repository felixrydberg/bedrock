//! Customer-KV binding and built-in actor wire contract (#126 / S-18).
//! Requests use the existing Gateway `Actors.Invoke` path; the REST API and the Worker's `env` KV binding (#191 / S-24)
//! share the input rules and LIST shapes here.

use crate::actors::{ActorId, Kind, Regions};
use crate::volume;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use prost::Message;
use sha2::{Digest, Sha256};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

pub const MAX_KEY: usize = 512;
pub const MAX_VALUE: usize = 25 << 20;
pub const MAX_METADATA: usize = 1024;
pub const MAX_BULK: usize = 10_000;
pub const MAX_REQUEST: usize = 100 << 20;
/// A holder's refusal, as `RESOURCE_EXHAUSTED`, of a LIST or write over its namespace's limit (#223): nothing ran.
pub const LISTS_BUSY: &str = "429 Too Many Requests: too many LISTs on this namespace; retry";
pub const WRITES_BUSY: &str = "429 Too Many Requests: too many writes on this namespace; retry";

/// Whether `status` is [`LISTS_BUSY`] or [`WRITES_BUSY`], not a quota or size refusal of the same code.
pub fn busy(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::ResourceExhausted
        && [LISTS_BUSY, WRITES_BUSY].contains(&status.message())
}
/// Room for protobuf envelopes, keys, metadata, quota/revision, retry and retention records.
// Each atomic entry includes both current values and the original retained event payload.
pub const MAX_ENTRY_BYTES: usize = 224 << 20;
pub const MAX_MESSAGE_BYTES: usize = 256 << 20;
pub const RETRY_MS: u64 = 24 * 60 * 60 * 1000;
pub const EVENT_MS: u64 = 60 * 1000;
pub const PURGE_GRACE: std::time::Duration = std::time::Duration::from_secs(20 * 60);
pub const DIRECTORY_REVISION: &str = "bedrock-kv-directory-revision";
pub const NAMESPACE_PREFIX: &str = "kv/namespaces/";
/// Namespace directory record version written by this code; any other version is refused rather than misread.
pub const FORMAT_VERSION: u32 = 1;
/// Per-cell caches keep holder answers for at most this long (fixed, S-18).
pub const CACHE_TTL_SECONDS: u32 = 60;

/// The directory key of namespace `id`.
pub fn namespace_key(id: &str) -> Vec<u8> {
    [NAMESPACE_PREFIX.as_bytes(), id.as_bytes()].concat()
}

/// The stable logical storage identity; S-18 stores the actor's bytes in volume range databases.
pub fn storage_id(id: &str) -> String {
    format!("kv/{id}")
}

/// Whether `value` is a 32-character lowercase hexadecimal identifier.
pub fn valid_hex_id(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn valid_key(key: &[u8]) -> Result<(), tonic::Status> {
    if key.is_empty()
        || key == b"."
        || key == b".."
        || key.len() > MAX_KEY
        || std::str::from_utf8(key).is_err()
    {
        Err(tonic::Status::invalid_argument(
            "key must be 1 to 512 UTF-8 bytes, other than . or ..",
        ))
    } else {
        Ok(())
    }
}

pub fn valid_value(value: &[u8]) -> Result<(), tonic::Status> {
    if value.len() > MAX_VALUE {
        Err(tonic::Status::resource_exhausted(
            "value exceeds 25 MiB KV limit",
        ))
    } else {
        Ok(())
    }
}

pub fn valid_metadata(metadata: &str) -> Result<(), tonic::Status> {
    if metadata.len() > MAX_METADATA {
        return Err(tonic::Status::resource_exhausted(
            "metadata exceeds 1 KiB KV limit",
        ));
    }
    serde_json::from_str::<serde_json::Value>(metadata)
        .map_err(|_| tonic::Status::invalid_argument("metadata must be JSON"))?;
    Ok(())
}

/// Unix seconds for an absolute or relative expiry, zero for none; at least 60 s ahead.
pub fn expiration(at: Option<u64>, ttl: Option<u64>) -> Result<u64, tonic::Status> {
    let now = crate::wall_ms() / 1000;
    let at = match (at, ttl) {
        (None, None) => return Ok(0),
        (Some(at), None) => at,
        (None, Some(ttl)) => now
            .checked_add(ttl)
            .ok_or_else(|| tonic::Status::invalid_argument("expiration overflow"))?,
        _ => {
            return Err(tonic::Status::invalid_argument(
                "give expiration or expiration_ttl, not both",
            ));
        }
    };
    if at < now.saturating_add(60) {
        return Err(tonic::Status::invalid_argument(
            "expiration must be at least 60 seconds in the future",
        ));
    }
    Ok(at)
}

/// A value within its limits.
pub fn stored(
    value: Vec<u8>,
    metadata: Option<String>,
    expiration: u64,
) -> Result<Stored, tonic::Status> {
    let limit = |_| tonic::Status::resource_exhausted("value or metadata exceeds KV limit");
    valid_value(&value).map_err(limit)?;
    if let Some(metadata) = &metadata {
        valid_metadata(metadata).map_err(|error| {
            if error.code() == tonic::Code::ResourceExhausted {
                limit(error)
            } else {
                error
            }
        })?;
    }
    Ok(Stored {
        value,
        metadata,
        expiration,
    })
}

/// A PUT of a valid `key`. A relative expiry is left to the holder.
pub fn put(
    key: &str,
    value: Vec<u8>,
    metadata: Option<String>,
    expiration_at: Option<u64>,
    expiration_ttl: Option<u64>,
) -> Result<Mutation, tonic::Status> {
    valid_key(key.as_bytes())?;
    let at = expiration(expiration_at, expiration_ttl)?;
    let at = if expiration_ttl.is_some() { 0 } else { at };
    Ok(Mutation {
        key: key.as_bytes().to_vec(),
        value: Some(stored(value, metadata, at)?),
        expiration_ttl,
    })
}

/// A LIST page after `cursor`, of at most 1000 keys, its default.
pub fn list(
    prefix: String,
    cursor: Option<&str>,
    limit: Option<u32>,
    min_revision: u64,
) -> Result<List, tonic::Status> {
    let limit = limit.unwrap_or(1000);
    if !(1..=1000).contains(&limit) || prefix.len() > MAX_KEY {
        return Err(tonic::Status::invalid_argument(
            "limit must be 1 to 1000 and prefix at most 512 bytes",
        ));
    }
    let after = cursor
        .filter(|c| !c.is_empty())
        .map(|c| {
            URL_SAFE_NO_PAD
                .decode(c)
                .map_err(|_| tonic::Status::invalid_argument("invalid cursor"))
        })
        .transpose()?;
    if let Some(after) = &after {
        valid_key(after)?;
    }
    Ok(List {
        prefix: prefix.into_bytes(),
        after,
        limit,
        min_revision,
    })
}

/// A LIST reply as the API's `keys` and next cursor, empty when complete.
pub fn listed(reply: Reply) -> Result<(Vec<serde_json::Value>, String), tonic::Status> {
    let cursor = reply
        .cursor
        .map(|c| URL_SAFE_NO_PAD.encode(c))
        .unwrap_or_default();
    let keys = reply
        .items
        .into_iter()
        .map(|item| {
            let name = String::from_utf8(item.key)
                .map_err(|_| tonic::Status::data_loss("key is not UTF-8"))?;
            let stored = item
                .value
                .ok_or_else(|| tonic::Status::data_loss("LIST returned an absent item"))?;
            let mut key =
                serde_json::json!({"name": name, "metadata": metadata(&stored.metadata)?});
            if stored.expiration != 0 {
                key["expiration"] = serde_json::json!(stored.expiration);
            }
            Ok(key)
        })
        .collect::<Result<_, tonic::Status>>()?;
    Ok((keys, cursor))
}

/// Stored metadata as JSON, `null` for none.
pub fn metadata(value: &Option<String>) -> Result<serde_json::Value, tonic::Status> {
    value
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map(Option::unwrap_or_default)
        .map_err(|_| tonic::Status::data_loss("stored metadata is not JSON"))
}

/// One process's observed infrastructure progress, shared by management, caches and holders.
/// A caller floor is enforced before it can raise this observed floor.
pub struct DirectoryView {
    pub client: Arc<crate::client::Client>,
    minimum: AtomicU64,
}

impl DirectoryView {
    pub fn new(client: Arc<crate::client::Client>) -> Self {
        Self {
            client,
            minimum: AtomicU64::new(0),
        }
    }
    pub fn minimum(&self) -> u64 {
        self.minimum.load(Ordering::Relaxed)
    }
    pub fn observe(&self, revision: u64) {
        self.minimum.fetch_max(revision, Ordering::Relaxed);
    }

    pub async fn record(&self, id: &str, minimum: u64) -> Result<Record, tonic::Status> {
        for _ in 0..3 {
            let found = self
                .client
                .get(
                    "quicksilver",
                    "quicksilver",
                    "infrastructure",
                    &namespace_key(id),
                    minimum.max(self.minimum()),
                )
                .await
                .map_err(lagging)?;
            if found.revision < minimum.max(self.minimum()) {
                continue;
            }
            self.observe(found.revision);
            return decode_record_checked(
                id,
                found
                    .value
                    .as_deref()
                    .ok_or_else(|| tonic::Status::not_found("namespace not found"))?,
            )
            .map_err(tonic::Status::data_loss);
        }
        Err(tonic::Status::unavailable(
            "namespace directory advanced during lookup",
        ))
    }
}

/// A directory replica behind the minimum (`ABORTED`) or not serving the range (`FAILED_PRECONDITION`) is a lagging
/// directory, so the caller retries; it is no conflict for the customer (#77 / B-58).
fn lagging(error: tonic::Status) -> tonic::Status {
    match error.code() {
        tonic::Code::Aborted | tonic::Code::FailedPrecondition => {
            tonic::Status::unavailable(error.message())
        }
        _ => error,
    }
}

pub fn directory_revision(metadata: &tonic::metadata::MetadataMap) -> Result<u64, tonic::Status> {
    metadata
        .get(DIRECTORY_REVISION)
        .map(|v| {
            v.to_str().ok().and_then(|v| v.parse().ok()).ok_or_else(|| {
                tonic::Status::invalid_argument("invalid directory minimum revision")
            })
        })
        .transpose()
        .map(|v| v.unwrap_or(0))
}

pub fn purge_grant_hash(grant: &str) -> String {
    format!("{:x}", Sha256::digest(grant.as_bytes()))
}

/// Worker binding read contract: select this cell's KV value cache by HRW; misses reach the actor through that cache.
/// A namespace of another tenant is not found: this is the binding's ownership check, as the cache checks only the
/// caller's service. The KV service rechecks directory deletion on every read.
pub async fn get(
    directory: &DirectoryView,
    tenant: &str,
    id: &str,
    key: &[u8],
    min_revision: u64,
) -> Result<(Option<Stored>, u64), tonic::Status> {
    let record = directory.record(id, 0).await?;
    if record.tenant != tenant || record.state != Lifecycle::Active as i32 {
        return Err(tonic::Status::not_found("namespace not found"));
    }
    let client = &directory.client;
    let mut last = tonic::Status::unavailable("no KV cache answered");
    let mut seen = None;
    for _ in 0..2 {
        let table = client.routes("kv", seen).await?;
        seen = Some(table.revision);
        for member in client.kv_caches(table.members.values(), &record.id, key) {
            let mut request = tonic::Request::new(crate::replication::pb::GetRequest {
                dataset: "kv".into(),
                namespace: record.id.clone(),
                key: key.to_vec(),
                min_revision,
            });
            request
                .metadata_mut()
                .insert(DIRECTORY_REVISION, directory.minimum().into());
            let _busy = client.spread().busy(&member.address);
            match client
                .call_member(member, |channel| async move {
                    let response = crate::replication::pb::reads_client::ReadsClient::new(channel)
                        .max_decoding_message_size(MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(MAX_MESSAGE_BYTES)
                        .get(request)
                        .await?;
                    let observed = directory_revision(response.metadata())?;
                    Ok(tonic::Response::new((response.into_inner(), observed)))
                })
                .await
            {
                Ok((reply, observed)) => {
                    directory.observe(observed);
                    if reply.revision < min_revision {
                        return Err(tonic::Status::data_loss(
                            "KV cache returned an old revision",
                        ));
                    }
                    let value = reply
                        .value
                        .map(|bytes| {
                            Stored::decode(bytes.as_slice())
                                .map_err(|e| tonic::Status::data_loss(e.to_string()))
                        })
                        .transpose()?
                        .filter(|value: &Stored| !value.expired(crate::wall_ms() / 1000));
                    if value.is_some() {
                        client.kv_found(&record.id, key);
                    }
                    return Ok((value, reply.revision));
                }
                Err(error) if terminal_read_error(&error) => return Err(error),
                Err(error) => last = error,
            }
        }
    }
    Err(last)
}

/// A newer deletion or an explicit validation/corruption failure must not fall back to another cached answer.
pub fn terminal_read_error(error: &tonic::Status) -> bool {
    matches!(
        error.code(),
        tonic::Code::NotFound
            | tonic::Code::PermissionDenied
            | tonic::Code::InvalidArgument
            | tonic::Code::DataLoss
            | tonic::Code::FailedPrecondition
    )
}

/// Delete a retired namespace actor through its normal Gateway route.
pub async fn purge(
    directory: &DirectoryView,
    record: &Record,
    grant: &str,
) -> Result<(), tonic::Status> {
    call(
        directory,
        record,
        Request {
            tenant: record.tenant.clone(),
            operation: Some(request::Operation::Purge(true)),
            purge_grant: grant.into(),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// Shared binding transport. No write is automatically retried after an ambiguous outcome.
pub async fn call(
    directory: &DirectoryView,
    record: &Record,
    mut request: Request,
) -> Result<Reply, tonic::Status> {
    request.directory_min_revision = request.directory_min_revision.max(directory.minimum());
    let client = &directory.client;
    let (topology, _) = crate::actors::Topology::read(client, &record.home_region, 0)
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    let regions = std::collections::BTreeMap::from([(record.home_region.clone(), topology)]);
    let actor = actor(&regions, &record.home_region, &record.id)
        .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
    let reply = client
        .invoke_actor(volume::InvokeRequest {
            actor: Some(actor),
            payload: request.encode_to_vec(),
            ..Default::default()
        })
        .await?;
    if reply.code != 0 {
        return Err(tonic::Status::new(reply.code.into(), reply.message));
    }
    let reply = Reply::decode(reply.payload.as_slice())
        .map_err(|e| tonic::Status::data_loss(e.to_string()))?;
    directory.observe(reply.directory_revision);
    if reply.code != 0 {
        return Err(tonic::Status::new(reply.code.into(), reply.message));
    }
    Ok(reply)
}

/// Decodes and validates a namespace directory record against its key `id`.
pub fn decode_record_checked(id: &str, bytes: &[u8]) -> Result<Record, String> {
    let record = Record::decode(bytes).map_err(|e| e.to_string())?;
    let problem = if record.format_version != FORMAT_VERSION {
        Some("unknown format version")
    } else if record.id != id || !valid_hex_id(id) {
        Some("record ID does not match its key")
    } else if record.storage != storage_id(id) {
        Some("storage identity is not derived from the ID")
    } else if record.cache_ttl_seconds != CACHE_TTL_SECONDS {
        Some("unsupported cache policy")
    } else if Lifecycle::try_from(record.state).is_err() {
        Some("unknown lifecycle state")
    } else {
        None
    };
    match problem {
        Some(problem) => Err(format!("{id}: {problem}")),
        None => Ok(record),
    }
}

/// Namespace identity is also the actor namespace; only the ID's hash supplies placement.
pub fn actor(
    regions: &Regions,
    region: &str,
    namespace: &str,
) -> Result<volume::Actor, crate::actors::Error> {
    Ok(volume::Actor {
        namespace: namespace.into(),
        id: ActorId::from_name(regions, region, namespace, "")?.to_string(),
        kind: Kind::Kv as i32,
    })
}

#[derive(Clone, PartialEq, Message)]
pub struct Stored {
    #[prost(bytes = "vec", tag = "1")]
    pub value: Vec<u8>,
    #[prost(string, optional, tag = "2")]
    pub metadata: Option<String>,
    /// Unix seconds, zero for no expiration.
    #[prost(uint64, tag = "3")]
    pub expiration: u64,
}

impl Stored {
    pub fn expired(&self, now_s: u64) -> bool {
        self.expiration != 0 && self.expiration <= now_s
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct Mutation {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub value: Option<Stored>,
    /// Relative expiry is resolved once by the holder, after routing and queueing, never on replay or retry.
    #[prost(uint64, optional, tag = "3")]
    pub expiration_ttl: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Write {
    #[prost(message, repeated, tag = "1")]
    pub changes: Vec<Mutation>,
    #[prost(string, optional, tag = "2")]
    pub retry: Option<String>,
    #[prost(uint64, optional, tag = "3")]
    pub expected: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Get {
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub keys: Vec<Vec<u8>>,
    #[prost(uint64, tag = "2")]
    pub min_revision: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct List {
    #[prost(bytes = "vec", tag = "1")]
    pub prefix: Vec<u8>,
    /// Exclusive last key; the next page reads a current view at least at `min_revision`.
    #[prost(bytes = "vec", optional, tag = "2")]
    pub after: Option<Vec<u8>>,
    #[prost(uint32, tag = "3")]
    pub limit: u32,
    #[prost(uint64, tag = "4")]
    pub min_revision: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct Request {
    /// Checked against the authoritative directory by the holder on every event.
    #[prost(string, tag = "1")]
    pub tenant: String,
    #[prost(oneof = "request::Operation", tags = "2, 3, 4, 5, 6")]
    pub operation: Option<request::Operation>,
    #[prost(uint64, tag = "7")]
    pub directory_min_revision: u64,
    /// Secret preimage of the management workflow's published grant hash.
    #[prost(string, tag = "8")]
    pub purge_grant: String,
}

pub mod request {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Operation {
        #[prost(message, tag = "2")]
        Write(super::Write),
        #[prost(message, tag = "3")]
        Get(super::Get),
        #[prost(message, tag = "4")]
        List(super::List),
        /// Event-triggered expiry/retry/event reclamation, without changing the namespace revision.
        #[prost(bool, tag = "5")]
        Compact(bool),
        /// Administrative lifecycle operation; Compute authorizes it before acquiring an instance.
        #[prost(bool, tag = "6")]
        Purge(bool),
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct Item {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub value: Option<Stored>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Reply {
    #[prost(uint64, tag = "1")]
    pub revision: u64,
    #[prost(uint64, tag = "2")]
    pub committed_at: u64,
    #[prost(message, repeated, tag = "3")]
    pub items: Vec<Item>,
    #[prost(bytes = "vec", optional, tag = "4")]
    pub cursor: Option<Vec<u8>>,
    /// gRPC code, zero on success; application errors stay answers so Gateways never resend a write.
    #[prost(int32, tag = "5")]
    pub code: i32,
    #[prost(string, tag = "6")]
    pub message: String,
    /// Original successful write count, retained with the retry result.
    #[prost(uint32, tag = "7")]
    pub written_keys: u32,
    #[prost(uint64, tag = "8")]
    pub directory_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Lifecycle {
    Active = 0,
    /// Closed to new reads and writes; namespace purge later tombstones its actor.
    Deleting = 1,
}

#[derive(Clone, PartialEq, Message)]
pub struct Record {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(string, tag = "2")]
    pub id: String,
    #[prost(string, tag = "3")]
    pub tenant: String,
    #[prost(string, tag = "4")]
    pub title: String,
    /// The built-in actor's home region, Cloudflare's `jurisdiction`.
    #[prost(string, tag = "5")]
    pub home_region: String,
    /// The stable logical storage identity, `kv/{id}`; actor bytes live in volume range databases.
    #[prost(string, tag = "6")]
    pub storage: String,
    // Tag 7 was `storage_format` (removed; actor metadata and value envelopes carry their own format versions).
    /// Customer key and encoded-value bytes, excluding internal retention and replicas; unset means no limit.
    #[prost(uint64, optional, tag = "8")]
    pub storage_bytes: Option<u64>,
    // ponytail: opaque grants, matched exactly like `auth::ApiKey::permissions` (B-42).
    #[prost(string, repeated, tag = "9")]
    pub permissions: Vec<String>,
    #[prost(uint32, tag = "10")]
    pub cache_ttl_seconds: u32,
    #[prost(enumeration = "Lifecycle", tag = "11")]
    pub state: i32,
    /// Wall-clock milliseconds since the Unix epoch.
    #[prost(uint64, tag = "12")]
    pub created_at: u64,
    /// When the namespace became `Deleting`, in wall-clock milliseconds; 0 while active, and for namespaces deleted
    /// before this was recorded.
    #[prost(uint64, tag = "13")]
    pub deleting_at: u64,
    /// Only the authorized namespace-management CAS publishes this hash; the secret is never stored here.
    #[prost(string, tag = "14")]
    pub purge_grant_hash: String,
}

#[cfg(test)]
#[path = "../tests/unit/kv.rs"]
mod tests;
