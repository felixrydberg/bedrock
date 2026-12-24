//! Gateway-owned hibernatable sockets (#123 / S-15). Protocol: `docs/spec/websockets.md`.

use serde::Deserialize;
use tonic::Status;

use crate::datasets::capabilities::GATEWAY;
use crate::volume as pb;

pub const MAX_ROSTER: usize = 4096;
pub const SNAPSHOT_BYTES: usize = crate::kv::MAX_MESSAGE_BYTES / 2;
// A 32-byte ID plus protobuf fields and the repeated-message envelope.
pub const SNAPSHOT_OVERHEAD: usize = 48;

/// Resource limits shared by the Gateway transport and the actor's event scope.
#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Limits {
    pub frame_bytes: usize,
    pub attachment_bytes: usize,
    pub queue_messages: usize,
    pub queue_bytes: usize,
    pub total_queue_bytes: usize,
    pub connections: usize,
    /// What one tenant may hold of a Gateway's `connections` and `total_queue_bytes` (#267).
    pub tenant_connections: usize,
    pub tenant_queue_bytes: usize,
    pub roster: usize,
    pub effects: usize,
    pub effect_bytes: usize,
    pub callback_concurrency: usize,
    pub callback_ms: u64,
    pub recovery_ms: u64,
    /// The Gateway pings a client it has not heard for this long, and drops it after twice that.
    pub ping_ms: u64,
}

/// Cloudflare's limits for the tags of one socket, in UTF-16 units each.
pub const MAX_TAGS: usize = 10;
pub const MAX_TAG: usize = 256;

pub fn tags(tags: &[String]) -> Result<(), Status> {
    if tags.len() > MAX_TAGS || tags.iter().any(|t| t.encode_utf16().count() > MAX_TAG) {
        return Err(Status::invalid_argument(
            "a WebSocket has at most 10 tags of at most 256 characters",
        ));
    }
    Ok(())
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            frame_bytes: 64 * 1024,
            attachment_bytes: 2048,
            queue_messages: 64,
            queue_bytes: 1024 * 1024,
            total_queue_bytes: 64 * 1024 * 1024,
            connections: 4096,
            tenant_connections: 1024,
            tenant_queue_bytes: 16 * 1024 * 1024,
            roster: 1024,
            effects: 1024,
            effect_bytes: 1024 * 1024,
            callback_concurrency: 4,
            callback_ms: 1000,
            recovery_ms: 15_000,
            ping_ms: 30_000,
        }
    }
}

impl Limits {
    pub fn validate(&self) -> Result<(), Status> {
        if [
            self.frame_bytes,
            self.attachment_bytes,
            self.queue_messages,
            self.queue_bytes,
            self.total_queue_bytes,
            self.connections,
            self.tenant_connections,
            self.tenant_queue_bytes,
            self.roster,
            self.effects,
            self.effect_bytes,
            self.callback_concurrency,
        ]
        .contains(&0)
            || self.callback_ms == 0
            || self.recovery_ms == 0
            || self.ping_ms == 0
            || self.callback_ms > 60_000
            || self.recovery_ms > 300_000
            || self.queue_messages > tokio::sync::Semaphore::MAX_PERMITS
            || self.frame_bytes > self.effect_bytes
            || self.attachment_bytes > self.effect_bytes
            || self.attachment_bytes > SNAPSHOT_BYTES - SNAPSHOT_OVERHEAD
            || self.effect_bytes > crate::kv::MAX_MESSAGE_BYTES / 2
            || self.queue_bytes > self.total_queue_bytes
            || self.queue_bytes > self.tenant_queue_bytes
            || self.total_queue_bytes > u32::MAX as usize
            || self.roster > MAX_ROSTER
            || self.effects > 4096
            || self.callback_concurrency > 16
            || self.callback_ms <= self.roster.div_ceil(self.callback_concurrency) as u64
        {
            return Err(Status::invalid_argument(
                "invalid WebSocket resource limits",
            ));
        }
        Ok(())
    }

    pub fn frame(&self, frame: &pb::SocketFrame) -> Result<(), Status> {
        if frame.data.len() > self.frame_bytes {
            return Err(Status::resource_exhausted(
                "WebSocket message exceeds frame_bytes",
            ));
        }
        if frame.text && std::str::from_utf8(&frame.data).is_err() {
            return Err(Status::invalid_argument("WebSocket text is not UTF-8"));
        }
        Ok(())
    }

    pub fn effect(&self, effect: &pb::SocketEffect) -> Result<(), Status> {
        id(&effect.id)?;
        match &effect.action {
            Some(pb::socket_effect::Action::Send(frame)) => self.frame(frame),
            Some(pb::socket_effect::Action::Attachment(bytes))
                if bytes.len() <= self.attachment_bytes =>
            {
                Ok(())
            }
            Some(pb::socket_effect::Action::Attachment(_)) => Err(Status::resource_exhausted(
                "WebSocket attachment exceeds attachment_bytes",
            )),
            Some(pb::socket_effect::Action::Close(value)) => close(value),
            None => Err(Status::invalid_argument("missing WebSocket effect")),
        }
    }
}

pub fn id(value: &str) -> Result<(), Status> {
    if !crate::kv::valid_hex_id(value) {
        return Err(Status::invalid_argument("invalid WebSocket connection ID"));
    }
    Ok(())
}

pub fn connection(value: &pb::SocketConnection) -> Result<(), Status> {
    id(&value.id)?;
    let gateway = value
        .gateway
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("missing socket owner"))?;
    if gateway.service != GATEWAY
        || gateway.node_id.is_empty()
        || gateway.cell.is_empty()
        || gateway.address.is_empty()
        || gateway.region.is_empty()
        || gateway.dc.is_empty()
    {
        return Err(Status::invalid_argument("invalid socket owner"));
    }
    Ok(())
}

pub fn close(value: &pb::SocketClose) -> Result<(), Status> {
    if !matches!(value.code, 1000..=1003 | 1007..=1014 | 3000..=4999) || value.reason.len() > 123 {
        return Err(Status::invalid_argument(
            "invalid WebSocket close code or reason",
        ));
    }
    Ok(())
}

pub fn event(value: &pb::SocketEvent, limits: &Limits) -> Result<(), Status> {
    connection(
        value
            .connection
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing socket connection"))?,
    )?;
    // Not on Close or Error: the actor must hear of them also after the limit was lowered.
    if value.kind == pb::socket_event::Kind::Message as i32
        && value.attachment.len() > limits.attachment_bytes
    {
        return Err(Status::resource_exhausted(
            "WebSocket attachment exceeds attachment_bytes",
        ));
    }
    match pb::socket_event::Kind::try_from(value.kind) {
        Ok(pb::socket_event::Kind::Message) if value.close.is_none() => limits.frame(
            value
                .frame
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("missing socket message"))?,
        ),
        Ok(pb::socket_event::Kind::Abandoned) if value.frame.is_none() && value.close.is_none() => {
            Ok(())
        }
        Ok(pb::socket_event::Kind::Close | pb::socket_event::Kind::Error)
            if value.frame.is_none() =>
        {
            value.close.as_ref().map_or(Ok(()), close)
        }
        _ => Err(Status::invalid_argument("invalid WebSocket event fields")),
    }
}

#[cfg(test)]
#[path = "../tests/unit/websockets.rs"]
mod tests;
