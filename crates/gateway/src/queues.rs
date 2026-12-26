//! Cloudflare's Queues HTTP API (#264, `statefull/v2.md` §8), on [`crate::api`].
//!
//! | Route under `/client/v4/accounts/{account}/queues` | Permission |
//! |---|---|
//! | `GET /`, `GET /{id}` | `queues:read` |
//! | `POST /`, `PUT /{id}`, `DELETE /{id}` | `queues:write` |
//!
//! A queue's consumer is part of it, not a resource of its own: `PUT` replaces the name, the settings and the consumer,
//! and leaving the consumer out removes it. A dead-letter queue is named by its ID. Deleting one is allowed: the queues
//! that use it try again to move their dead letters there, each only within the queue's retention time ([`bedrock_lib::queue`]).

use std::sync::Arc;

use axum::body::Body;
use axum::http::Uri;
use axum::response::Response;
use bedrock_lib::queue::{self, Consumer, DEFAULT_RETENTION_S, FORMAT_VERSION, Queue};
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::Status;

use crate::api::{Admit, Api, failed, parse, read_body, rfc3339, success, too_large};

/// The API-key permission to list and read queues.
pub const READ: &str = "queues:read";
/// The API-key permission to create, change and delete queues.
pub const WRITE: &str = "queues:write";

/// A create or replace request. A field this does not know is refused rather than ignored.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    queue_name: String,
    #[serde(default)]
    settings: Settings,
    consumer: Option<ConsumerBody>,
}

/// In seconds.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    delivery_delay: Option<u32>,
    message_retention_period: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsumerBody {
    script_name: String,
    #[serde(default)]
    dead_letter_queue: String,
    #[serde(default)]
    settings: ConsumerSettings,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsumerSettings {
    batch_size: Option<u32>,
    /// Rounded up to whole seconds.
    max_wait_time_ms: Option<u32>,
    max_retries: Option<u32>,
    retry_delay: Option<u32>,
}

impl Spec {
    fn record(self, owner: String, created_at: u64) -> Queue {
        let consumer = self.consumer.map(|c| {
            let default = Consumer::new(&c.script_name);
            let s = c.settings;
            Consumer {
                max_batch_size: s.batch_size.unwrap_or(default.max_batch_size),
                max_batch_timeout_s: s
                    .max_wait_time_ms
                    .map_or(default.max_batch_timeout_s, |ms| ms.div_ceil(1000)),
                max_retries: s.max_retries.unwrap_or(default.max_retries),
                retry_delay_s: s.retry_delay.unwrap_or(default.retry_delay_s),
                dead_letter_queue: c.dead_letter_queue,
                ..default
            }
        });
        Queue {
            version: FORMAT_VERSION,
            owner,
            name: self.queue_name,
            delivery_delay_s: self.settings.delivery_delay.unwrap_or(0),
            retention_s: self
                .settings
                .message_retention_period
                .unwrap_or(DEFAULT_RETENTION_S),
            consumer,
            created_at,
        }
    }
}

impl Api {
    pub(crate) async fn queues(
        self: &Arc<Self>,
        method: &str,
        route: &[&str],
        uri: &Uri,
        body: Body,
        admit: &Admit<'_>,
    ) -> Result<Response, Status> {
        let Some(writes) = &self.writes else {
            return Err(Status::not_found("no route for the URI"));
        };
        let client = &self.gateway.client;
        match (method, route) {
            ("POST", []) => {
                let owner = admit(WRITE)?;
                let Some(body) = read_body(body).await else {
                    return Ok(too_large());
                };
                let record = parse::<Spec>(&body)?.record(owner, bedrock_lib::wall_ms());
                let id = queue::create(client, writes, &self.region, &record)
                    .await
                    .map_err(failed)?;
                Ok(success(show(&id, &record), None))
            }
            ("GET", []) => self.list(&admit(READ)?, uri, show).await,
            ("GET", [id]) => {
                let (record, _) = self.owned::<Queue>(&admit(READ)?, id).await?;
                Ok(success(show(id, &record), None))
            }
            ("PUT", [id]) => {
                let owner = admit(WRITE)?;
                let Some(body) = read_body(body).await else {
                    return Ok(too_large());
                };
                let (old, _) = self.owned::<Queue>(&owner, id).await?;
                let record = parse::<Spec>(&body)?.record(owner, old.created_at);
                if let Err(error) = queue::update(client, writes, id, &record, None).await {
                    // A delete that won the race answers 404, as it does from then on.
                    self.owned::<Queue>(&record.owner, id).await?;
                    return Err(failed(error));
                }
                Ok(success(show(id, &record), None))
            }
            ("DELETE", [id]) => {
                let owner = admit(WRITE)?;
                let (_, revision) = self.owned::<Queue>(&owner, id).await?;
                let purge = queue::purge_event(revision);
                // A host from before purges refuses the event, so any answer means it was done.
                self.delete::<Queue>(owner, id, queue::actor(id), purge, |_| Ok(()))
                    .await
            }
            _ => Err(Status::not_found("no route for the URI")),
        }
    }
}

/// A queue as the API shows it, in the shape `PUT` takes.
fn show(id: &str, record: &Queue) -> Value {
    let consumer = record.consumer.as_ref().map(|c| {
        json!({
            "script_name": c.worker,
            "dead_letter_queue": c.dead_letter_queue,
            "settings": {
                "batch_size": c.max_batch_size,
                "max_wait_time_ms": c.max_batch_timeout_s * 1000,
                "max_retries": c.max_retries,
                "retry_delay": c.retry_delay_s,
            },
        })
    });
    json!({
        "queue_id": id,
        "queue_name": record.name,
        "created_on": rfc3339(record.created_at),
        "settings": {
            "delivery_delay": record.delivery_delay_s,
            "message_retention_period": record.retention_s,
        },
        "consumer": consumer,
    })
}
