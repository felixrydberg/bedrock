//! Shared distributed core linked by every Bedrock binary.

pub mod actors;
pub mod admin;
pub mod analytics;
pub mod auth;
pub mod cdn;
pub mod client;
pub mod cron;
pub mod crypto;
pub mod d1;
pub mod datasets;
pub mod deploy;
pub mod health;
pub mod http;
pub mod kv;
pub mod membership;
pub mod node;
pub mod placement;
pub mod queue;
pub mod ranges;
pub mod ratelimit;
pub mod ray;
pub mod reads;
pub mod reconciliation;
pub mod records;
pub mod relays;
pub mod replication;
pub mod s3;
#[cfg(madsim)]
pub mod sim;
pub mod storage;
pub mod transport;
pub mod websockets;
pub mod workflow;
/// The `bedrock-volume` protocol (`proto/volume.proto`, #111 / S-03).
pub mod volume {
    tonic::include_proto!("bedrock.volume");

    /// The longest a claim attempt runs at a host, from its first call to its last. A volume node that replaces a lost
    /// one waits it out before it copies (`bedrock-volume` `repair::HOLD`); `bedrock-compute` checks it against its calls.
    pub const CLAIM_ATTEMPT: std::time::Duration = std::time::Duration::from_secs(35);
}

// madsim's Tokio clock uses `std::time::Instant`; scope the lint exception to this adapter.
#[cfg_attr(madsim, allow(clippy::disallowed_methods))]
/// Returns the runtime's monotonic clock, including simulated time under madsim.
pub fn monotonic_now() -> tokio::time::Instant {
    tokio::time::Instant::now()
}

/// Unix milliseconds for durable timestamps and expiry. madsim simulates the system clock.
#[allow(clippy::disallowed_methods)]
pub fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

/// A random version 4 UUID as 32 lowercase hex digits without dashes, the shape of a Cloudflare namespace ID. The
/// runtime's RNG draws it: seeded under madsim, so a seed replays the same IDs.
// madsim's `rand` re-exports the real crate in normal builds; this is the one place that reads it.
#[allow(clippy::disallowed_methods)]
pub fn uuid() -> String {
    let bits: u128 = madsim::rand::random();
    // RFC 9562: version 4 in bits 76..80, variant `10` in bits 62..64.
    let bits = (bits & !(0xf << 76) & !(0x3 << 62)) | (0x4 << 76) | (0x2 << 62);
    format!("{bits:032x}")
}

/// A random version 7 UUID (RFC 9562) as 36 lowercase hyphenated characters, ordered by [`wall_ms`].
/// Draws random bits from the runtime RNG (seeded under madsim) for deterministic replay.
#[allow(clippy::disallowed_methods)]
pub fn uuidv7() -> String {
    let ts_ms = u128::from(wall_ms()) & 0xffff_ffff_ffff;
    let rand: u128 = madsim::rand::random();
    let bits = (ts_ms << 80)
        | (0x7 << 76)
        | (rand & 0x0fff_0000_0000_0000_0000)
        | (0x2 << 62)
        | (rand & 0x3fff_ffff_ffff_ffff);
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        (bits >> 96) as u32,
        (bits >> 80) as u16,
        (bits >> 64) as u16,
        (bits >> 48) as u16,
        (bits & 0xffff_ffff_ffff) as u64,
    )
}

/// Runs blocking work on Tokio's blocking pool, or inline under madsim where worker threads are absent.
pub async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    #[cfg(not(madsim))]
    {
        tokio::task::spawn_blocking(work).await
    }
    #[cfg(madsim)]
    {
        Ok(work())
    }
}

#[cfg(test)]
#[path = "../tests/unit/lib.rs"]
mod tests;
