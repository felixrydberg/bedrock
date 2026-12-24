//! Queues (S-12, #120, `statefull/v2.md` §8): what producers, a queue's actor and the platform share. A queue is one
//! actor of kind `queue` in the actor namespace [`NAMESPACE_ID`], whose ID is the queue ID. Its record is `queue/{id}`
//! in Quicksilver's `infrastructure` namespace and holds the owner, the settings and the consumer.
//!
//! There is no management API yet, so only tests and operators' tools call [`create`] and [`update`]; a delete comes
//! with that API.

use std::time::Duration;

use prost::Message as _;
use tonic::Status;

use crate::actors::{self, ActorId, Kind, Topology};
use crate::cdn::{self, Bulks, retry};
use crate::client::Client;
use crate::volume as pb;

/// The actor namespace every queue's actor is in.
pub const NAMESPACE_ID: &str = "queue";
const PREFIX: &str = "queue/";
pub const FORMAT_VERSION: u32 = 1;

/// Cloudflare's limits.
pub const MAX_MESSAGE_BYTES: usize = 128_000;
pub const MAX_SEND_MESSAGES: usize = 100;
pub const MAX_SEND_BYTES: usize = 256_000;
pub const MAX_DELAY_S: u32 = 24 * 60 * 60;
pub const MAX_BATCH: u32 = 100;
pub const MAX_BATCH_TIMEOUT_S: u32 = 60;
pub const MAX_RETRIES: u32 = 100;
pub const MIN_RETENTION_S: u32 = 60;
pub const MAX_RETENTION_S: u32 = 14 * 24 * 60 * 60;
pub const DEFAULT_RETENTION_S: u32 = 4 * 24 * 60 * 60;
/// Bodies, and a little for each message.
pub const MAX_BACKLOG_BYTES: u64 = 25_000_000_000;
/// How long one `queue()` call may run.
pub const RUN_LIMIT: Duration = Duration::from_secs(15 * 60);

/// The value at `queue/{id}`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Queue {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub owner: String,
    #[prost(string, tag = "3")]
    pub name: String,
    /// The delay of a message sent without one.
    #[prost(uint32, tag = "4")]
    pub delivery_delay_s: u32,
    #[prost(uint32, tag = "5")]
    pub retention_s: u32,
    #[prost(message, optional, tag = "6")]
    pub consumer: Option<Consumer>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Consumer {
    #[prost(string, tag = "1")]
    pub worker: String,
    #[prost(uint32, tag = "2")]
    pub max_batch_size: u32,
    #[prost(uint32, tag = "3")]
    pub max_batch_timeout_s: u32,
    #[prost(uint32, tag = "4")]
    pub max_retries: u32,
    #[prost(uint32, tag = "5")]
    pub retry_delay_s: u32,
    /// The ID of a queue of the same owner, or empty.
    #[prost(string, tag = "6")]
    pub dead_letter_queue: String,
}

impl Consumer {
    /// `worker` with Cloudflare's defaults.
    pub fn new(worker: &str) -> Self {
        Self {
            worker: worker.into(),
            max_batch_size: 10,
            max_batch_timeout_s: 5,
            max_retries: 3,
            retry_delay_s: 0,
            dead_letter_queue: String::new(),
        }
    }
}

impl Queue {
    fn valid(&self) -> bool {
        self.version == FORMAT_VERSION
            && !self.owner.is_empty()
            && !self.name.is_empty()
            && self.delivery_delay_s <= MAX_DELAY_S
            && (MIN_RETENTION_S..=MAX_RETENTION_S).contains(&self.retention_s)
            && self.consumer.as_ref().is_none_or(|c| {
                !c.worker.is_empty()
                    && (1..=MAX_BATCH).contains(&c.max_batch_size)
                    && c.max_batch_timeout_s <= MAX_BATCH_TIMEOUT_S
                    && c.max_retries <= MAX_RETRIES
                    && c.retry_delay_s <= MAX_DELAY_S
            })
    }

    pub fn decode_record(bytes: &[u8]) -> Result<Self, Status> {
        let record = Self::decode(bytes).map_err(|e| Status::data_loss(e.to_string()))?;
        if !record.valid() {
            return Err(Status::data_loss("invalid queue record"));
        }
        Ok(record)
    }
}

/// A queue actor's request. `Send` comes from a producer binding or a dead-letter move, `Report` from a delivery.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Request {
    #[prost(oneof = "Op", tags = "1, 2")]
    pub op: Option<Op>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Op {
    #[prost(message, tag = "1")]
    Send(Send),
    #[prost(message, tag = "2")]
    Report(Report),
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Send {
    /// Must be the queue's.
    #[prost(string, tag = "1")]
    pub owner: String,
    #[prost(message, repeated, tag = "2")]
    pub messages: Vec<Message>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Message {
    /// A queue that holds this ID already keeps the message it has, so a repeated dead-letter move adds nothing.
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(enumeration = "ContentType", tag = "2")]
    pub content_type: i32,
    #[prost(uint32, optional, tag = "3")]
    pub delay_s: Option<u32>,
    #[prost(bytes = "vec", tag = "4")]
    pub body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
pub enum ContentType {
    Json = 0,
    Text = 1,
    Bytes = 2,
}

impl ContentType {
    /// `json`, `text` or `bytes`, as Cloudflare names them.
    pub fn name(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Text => "text",
            Self::Bytes => "bytes",
        }
    }
}

/// What became of the batch leased as `lease`. A message named in neither list failed.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Report {
    #[prost(uint64, tag = "1")]
    pub lease: u64,
    /// Nothing ran, or the dead-letter move failed: the attempt does not count, and the next one waits.
    #[prost(bool, tag = "2")]
    pub refused: bool,
    #[prost(string, repeated, tag = "3")]
    pub acked: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    pub retried: Vec<Retry>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Retry {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(uint32, optional, tag = "2")]
    pub delay_s: Option<u32>,
}

/// `queue/{id}`, for a well-formed actor ID.
pub fn key(id: &str) -> Result<Vec<u8>, Status> {
    ActorId::hash_of(id).map_err(|e| Status::invalid_argument(format!("queue ID: {e}")))?;
    Ok(format!("{PREFIX}{id}").into_bytes())
}

/// The actor that holds queue `id`.
pub fn actor(id: &str) -> pb::Actor {
    pb::Actor {
        namespace: NAMESPACE_ID.into(),
        id: id.into(),
        kind: Kind::Queue as i32,
    }
}

/// Queue `id`'s record and the revision that proves it; `None` when it does not exist.
pub async fn read(
    client: &Client,
    id: &str,
    min_revision: u64,
) -> Result<(Option<Queue>, u64), Status> {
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
        .map(|bytes| Queue::decode_record(&bytes))
        .transpose()?;
    Ok((record, found.revision))
}

/// Creates a queue in `region` and returns its ID, which is its identity; names need not be unique.
pub async fn create(
    client: &Client,
    bulks: &dyn Bulks,
    region: &str,
    record: &Queue,
) -> Result<String, cdn::Error> {
    let unavailable = |e: actors::Error| cdn::Error::Unavailable(e.to_string());
    let (topology, _) = Topology::read(client, region, 0)
        .await
        .map_err(unavailable)?;
    let regions = [(region.to_owned(), topology)].into();
    let id = ActorId::unique(&regions, region)
        .map_err(|e| cdn::Error::Invalid(e.to_string()))?
        .to_string();
    update(client, bulks, &id, record).await?;
    Ok(id)
}

/// Writes queue `id`'s record. Its dead-letter queue must be another queue of the same owner.
// ponytail: last write wins; the management API brings the revision check.
pub async fn update(
    client: &Client,
    bulks: &dyn Bulks,
    id: &str,
    record: &Queue,
) -> Result<(), cdn::Error> {
    if !record.valid() {
        return Err(cdn::Error::Invalid("invalid queue settings".into()));
    }
    if let Some(dlq) = record
        .consumer
        .as_ref()
        .map(|c| c.dead_letter_queue.as_str())
        .filter(|dlq| !dlq.is_empty())
    {
        let (found, _) = read(client, dlq, 0)
            .await
            .map_err(|e| cdn::Error::Unavailable(e.to_string()))?;
        if dlq == id || found.is_none_or(|q| q.owner != record.owner) {
            return Err(cdn::Error::Invalid(
                "the dead-letter queue must be another queue of the same owner".into(),
            ));
        }
    }
    let key = key(id).map_err(|e| cdn::Error::Invalid(e.message().to_owned()))?;
    let change = vec![(key, Some(prost::Message::encode_to_vec(record)))];
    retry(|| bulks.commit(actors::DATASET, actors::NAMESPACE, change.clone(), None))
        .await
        .map(|_| ())
}

#[cfg(test)]
#[path = "../tests/unit/queue.rs"]
mod tests;
