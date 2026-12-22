//! Cron Triggers (S-13, #121, `statefull/v2.md` §8): what the deploy control plane and a Worker's cron actor share.
//! Expressions are Cloudflare's five fields in UTC, with 1 = Sunday in the day-of-week field.

use std::time::Duration;

use chrono::{DateTime, Utc};
use croner::parser::{CronParser, Seconds};

use crate::actors::Kind;
use crate::volume as pb;

/// The actor namespace of every cron actor.
pub const NAMESPACE_ID: &str = "cron";
/// Cloudflare's Cron Triggers per account (Workers Paid), here per Worker.
pub const MAX_CRONS: usize = 250;
/// The longest one `scheduled()` run may take. A schedule update waits behind a run, so callers wait this long too.
pub const RUN_LIMIT: Duration = Duration::from_secs(30);

/// A cron actor's request: the Worker's whole schedule set as of one activation, or its deletion.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Request {
    #[prost(string, tag = "1")]
    pub worker: String,
    /// The `deployments` namespace revision of the change. A set that is not newer than the stored one is ignored, so
    /// sends may repeat and arrive in any order.
    #[prost(uint64, tag = "2")]
    pub revision: u64,
    #[prost(string, repeated, tag = "3")]
    pub crons: Vec<String>,
    /// Destroys the actor; Compute admits it only while the Worker's record says it is being deleted.
    #[prost(bool, tag = "4")]
    pub delete: bool,
}

/// The actor with ID `id`.
pub fn actor(id: &str) -> pb::Actor {
    pb::Actor {
        namespace: NAMESPACE_ID.into(),
        id: id.into(),
        kind: Kind::Cron as i32,
    }
}

fn parse(expression: &str) -> Result<croner::Cron, String> {
    if expression.len() > 256 || expression.split_whitespace().count() != 5 {
        return Err(format!("cron {expression:?} is not five fields"));
    }
    CronParser::builder()
        .seconds(Seconds::Disallowed)
        .alternative_weekdays(true)
        .build()
        .parse(expression)
        .map_err(|e| format!("cron {expression:?}: {e}"))
}

/// The first time after `after_ms` (Unix milliseconds) that `expression` fires.
pub fn next_after(expression: &str, after_ms: u64) -> Result<u64, String> {
    let after = i64::try_from(after_ms)
        .ok()
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .ok_or("time out of range")?;
    let next = parse(expression)?
        .find_next_occurrence(&after, false)
        .map_err(|e| format!("cron {expression:?} never fires: {e}"))?;
    u64::try_from(next.timestamp_millis()).map_err(|e| e.to_string())
}

#[cfg(test)]
#[path = "../tests/unit/cron.rs"]
mod tests;
