//! Queues (S-12, #120, `statefull/v2.md` §8): what producers, a queue's actor and the platform share. A queue is one
//! actor of kind `queue` in the actor namespace [`NAMESPACE_ID`], whose ID is the queue ID. Its record is `queue/{id}`
//! in Quicksilver's `infrastructure` namespace and holds the owner, the settings and the consumer.
//!
//! The cell Gateway's management API calls these. The record, its names and its two-step delete are [`records`]'s; the
//! purge is a [`Op::Purge`], which no tenant code can send.

use std::time::Duration;

use tonic::Status;

use crate::actors::Kind;
use crate::cdn::{self, Bulks};
use crate::client::Client;
use crate::records::{self, Record};
use crate::volume as pb;

/// The actor namespace every queue's actor is in.
pub const NAMESPACE_ID: &str = "queue";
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
    /// Wall-clock milliseconds since the Unix epoch.
    #[prost(uint64, tag = "7")]
    pub created_at: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Consumer {
    /// The name the queue's owner chose for the Worker, which each delivery resolves ([`crate::deploy::resolve`]).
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
    pub fn decode_record(bytes: &[u8]) -> Result<Self, Status> {
        records::decode(bytes)
    }
}

impl Record for Queue {
    const PREFIX: &'static str = "queue/";
    const KIND: &'static str = "queue";

    fn valid(&self) -> bool {
        self.version == FORMAT_VERSION
            && !self.owner.is_empty()
            && !self.name.is_empty()
            && self.delivery_delay_s <= MAX_DELAY_S
            && (MIN_RETENTION_S..=MAX_RETENTION_S).contains(&self.retention_s)
            // The year 10000, which RFC 3339 cannot represent.
            && self.created_at < 253_402_300_800_000
            && self.consumer.as_ref().is_none_or(|c| {
                // The Gateway's customers name it; a Worker ID has no `/` ([`crate::deploy`]).
                !c.worker.is_empty()
                    && c.worker.len() <= records::MAX_NAME
                    && !c.worker.contains('/')
                    && (1..=MAX_BATCH).contains(&c.max_batch_size)
                    && c.max_batch_timeout_s <= MAX_BATCH_TIMEOUT_S
                    && c.max_retries <= MAX_RETRIES
                    && c.retry_delay_s <= MAX_DELAY_S
            })
    }

    fn owner(&self) -> &str {
        &self.owner
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// A queue actor's request. `Send` comes from a producer binding or a dead-letter move, `Report` from a delivery.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Request {
    #[prost(oneof = "Op", tags = "1, 2, 3")]
    pub op: Option<Op>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Op {
    #[prost(message, tag = "1")]
    Send(Send),
    #[prost(message, tag = "2")]
    Report(Report),
    /// Deletes the actor. The revision the queue's record was read at, sent with its owner as `owner`.
    #[prost(uint64, tag = "3")]
    Purge(u64),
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

/// The actor that holds queue `id`.
pub fn actor(id: &str) -> pb::Actor {
    pb::Actor {
        namespace: NAMESPACE_ID.into(),
        id: id.into(),
        kind: Kind::Queue as i32,
    }
}

/// The event that deletes a queue's actor.
pub fn purge_event(revision: u64) -> Vec<u8> {
    let op = Some(Op::Purge(revision));
    prost::Message::encode_to_vec(&Request { op })
}

/// The revision of a [`purge_event`]; `None` for any other payload.
pub fn purge_of(payload: &[u8]) -> Option<u64> {
    match <Request as prost::Message>::decode(payload).ok()?.op? {
        Op::Purge(revision) => Some(revision),
        _ => None,
    }
}

/// Queue `id`'s record and the revision that proves it; `None` when it does not exist.
pub async fn read(
    client: &Client,
    id: &str,
    min_revision: u64,
) -> Result<(Option<Queue>, u64), Status> {
    records::read(client, id, min_revision).await
}

/// The dead-letter queue must be another of the owner's queues, at the revision the write expects.
fn dead_letters_exist(
    record: &Queue,
    id: Option<&str>,
) -> impl Fn(&[(String, Queue)]) -> Result<(), cdn::Error> {
    let dlq = record.consumer.as_ref().map(|c| &c.dead_letter_queue);
    move |queues| match dlq {
        Some(dlq)
            if !dlq.is_empty()
                && (id == Some(dlq) || !queues.iter().any(|(other, _)| other == dlq)) =>
        {
            Err(cdn::Error::Invalid(
                "the dead-letter queue must be another queue of the same owner".into(),
            ))
        }
        _ => Ok(()),
    }
}

/// Creates a queue in `region` and returns its ID ([`records::create`]).
pub async fn create(
    client: &Client,
    bulks: &dyn Bulks,
    region: &str,
    record: &Queue,
) -> Result<String, cdn::Error> {
    let check = dead_letters_exist(record, None);
    let (id, _) = records::create(client, bulks, region, record, check).await?;
    Ok(id)
}

/// Replaces queue `id`'s record ([`records::update`]), with `was` only while it is still that one.
pub async fn update(
    client: &Client,
    bulks: &dyn Bulks,
    id: &str,
    record: &Queue,
    was: Option<&Queue>,
) -> Result<(), cdn::Error> {
    let dead_letters = dead_letters_exist(record, Some(id));
    let check = |queues: &[(String, Queue)]| {
        unchanged(queues, id, record, was)?;
        dead_letters(queues)
    };
    records::update(client, bulks, id, record, check).await
}

fn unchanged(
    queues: &[(String, Queue)],
    id: &str,
    record: &Queue,
    was: Option<&Queue>,
) -> Result<(), cdn::Error> {
    let now = queues.iter().find(|(other, _)| other == id);
    let now = now.map(|(_, queue)| queue);
    // `record` itself is there when the acknowledgment of its commit was lost.
    if was.is_some() && now != was && now != Some(record) {
        return Err(cdn::Error::Invalid(
            "the queue changed since it was read".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/queue.rs"]
mod tests;
