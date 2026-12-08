use std::time::Duration;

use prost::Message;
use sha2::Digest;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

use super::{Hub, IDLE, MAX_BYTES, PROGRESS, RECOVERY_WAIT, StreamKey, client, selects, span};
use crate::placement::hash_of;
use crate::replication::pb;
use crate::transport::Class;

impl Hub {
    /// A coherent cell snapshot needs no writer recovery lease: a trimmed tail restarts here.
    pub(super) async fn control_bootstrap(
        &self,
        id: u64,
        key: &StreamKey,
        generation: u64,
        view: crate::replication::materialized::View,
    ) -> Result<bool, Status> {
        let mut hash =
            client::bootstrap_digest(&key.0.0, &key.0.1, view.sequence, view.committed_at);
        let base = pb::Bootstrap {
            dataset: key.0.0.clone(),
            namespace: key.0.1.clone(),
            boundary: view.sequence,
            committed_at: view.committed_at,
            span: span(key.1),
            ..Default::default()
        };
        if !self
            .send_scoped(
                id,
                key,
                generation,
                pb::relay_frame::Kind::Bootstrap(pb::Bootstrap {
                    begin: true,
                    ..base.clone()
                }),
            )
            .await
        {
            return Ok(false);
        }
        let mut entries = Vec::new();
        let mut bytes = base.encoded_len() + 128;
        for (k, v) in view.values {
            if !selects(key, hash_of(&key.0.0, &key.0.1, &k)) {
                continue;
            }
            let entry = pb::StateEntry { key: k, value: v };
            let size = entry.encoded_len() + 16;
            if base.encoded_len().saturating_add(128).saturating_add(size) > MAX_BYTES {
                return Err(Status::resource_exhausted(
                    "cell state entry cannot fit bounded bootstrap frame",
                ));
            }
            if !entries.is_empty()
                && (entries.len() >= 256 || bytes.saturating_add(size) > 64 * 1024)
            {
                if !self
                    .send_scoped(
                        id,
                        key,
                        generation,
                        pb::relay_frame::Kind::Bootstrap(pb::Bootstrap {
                            entries: std::mem::take(&mut entries),
                            ..base.clone()
                        }),
                    )
                    .await
                {
                    return Ok(false);
                }
                bytes = base.encoded_len() + 128;
                tokio::task::yield_now().await;
            }
            for part in [&entry.key, &entry.value] {
                hash.update((part.len() as u64).to_be_bytes());
                hash.update(part);
            }
            bytes = bytes.saturating_add(size);
            entries.push(entry);
        }
        if !entries.is_empty()
            && !self
                .send_scoped(
                    id,
                    key,
                    generation,
                    pb::relay_frame::Kind::Bootstrap(pb::Bootstrap {
                        entries,
                        ..base.clone()
                    }),
                )
                .await
        {
            return Ok(false);
        }
        Ok(self
            .send_scoped(
                id,
                key,
                generation,
                pb::relay_frame::Kind::Bootstrap(pb::Bootstrap {
                    end: true,
                    checksum: hash.finalize().to_vec(),
                    ..base
                }),
            )
            .await)
    }

    /// A slot among this relay's concurrent recoveries. Waiting keeps them moving: a refusal costs the subscriber its next
    /// retry, however soon a slot frees.
    pub(super) async fn recovery_permit(
        &self,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, Status> {
        let refused = || Status::resource_exhausted("relay recovery capacity exhausted");
        let permit = self.0.recoveries.clone().acquire_owned();
        tokio::time::timeout(RECOVERY_WAIT, permit)
            .await
            .map_err(|_| refused())?
            .map_err(|_| refused())
    }

    pub(super) async fn proxy(
        &self,
        id: u64,
        key: &StreamKey,
        generation: u64,
        visited: &[String],
        force: bool,
    ) -> Result<(), Status> {
        // Only the relay a recovery entered takes a slot: relays forwarding to each other would otherwise wait on each other's.
        let _permit = if visited.is_empty() {
            Some(self.recovery_permit().await?)
        } else {
            None
        };
        if visited.contains(&self.0.id) || visited.len() >= 8 {
            return Err(Status::failed_precondition("recovery forwarding loop"));
        }
        let mut visited = visited.to_vec();
        visited.push(self.0.id.clone());
        let candidates: Vec<_> = self
            .0
            .replay_peers
            .iter()
            .chain(&self.0.upstreams)
            .cloned()
            .collect();
        let mut last = Status::unavailable("no recovery source");
        for peer in self.0.peers.health().route(&candidates) {
            let result = async {
                let (tx, rx) = mpsc::channel(16);
                tx.send(pb::RelayRequest {
                    kind: Some(pb::relay_request::Kind::Hello(pb::Hello {
                        version: 1,
                        tier: 0,
                        member: None,
                        moved: false,
                        ..Default::default()
                    })),
                })
                .await
                .unwrap();
                let Some((from, force)) = self.recovery_start(id, key, generation, force) else {
                    return Ok(());
                };
                let request = pb::Follow {
                    dataset: key.0.0.clone(),
                    namespace: key.0.1.clone(),
                    from,
                    span: span(key.1),
                    from_namespaces: Default::default(),
                    ..Default::default()
                };
                let requested_from = request.from;
                tx.send(pb::RelayRequest {
                    kind: Some(pb::relay_request::Kind::Recover(pb::Recover {
                        follow: Some(request),
                        visited: visited.clone(),
                    })),
                })
                .await
                .unwrap();
                let channel = self
                    .0
                    .peers
                    .channel(peer, Class::Control)
                    .map_err(|e| Status::unavailable(e.to_string()))?;
                let mut client = pb::relay_client::RelayClient::new(channel);
                let mut stream = self
                    .0
                    .peers
                    .call(
                        peer,
                        Class::Control,
                        Duration::from_secs(5),
                        client.session(ReceiverStream::new(rx)),
                    )
                    .await?
                    .into_inner();
                let welcome = tokio::time::timeout(IDLE, stream.message())
                    .await
                    .map_err(|_| Status::deadline_exceeded("recovery handshake timeout"))??;
                if !matches!(welcome.and_then(|f| f.kind), Some(pb::relay_frame::Kind::Welcome(w)) if w.version == 1 && w.tier > 0 && w.tier <= 4)
                {
                    return Err(Status::failed_precondition("invalid recovery handshake"));
                }
                let mut target = None;
                let mut recovering = force;
                let mut progress = tokio::time::interval(PROGRESS);
                loop {
                    if self.current(id, key, generation).is_none() {
                        return Ok(());
                    }
                    let frame = {
                        let mut read =
                            std::pin::pin!(tokio::time::timeout(IDLE, stream.message()));
                        loop {
                            tokio::select! {biased;
                                result = &mut read => break result.map_err(|_| Status::deadline_exceeded("recovery source idle"))??.ok_or_else(|| Status::unavailable("recovery source closed"))?,
                                _ = progress.tick() => tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Progress(true)) }).await.map_err(|_| Status::unavailable("recovery requests closed"))?,
                            }
                        }
                    };
                    match frame.kind {
                        Some(pb::relay_frame::Kind::Welcome(_)) => {
                            return Err(Status::failed_precondition("invalid recovery handshake"));
                        }
                        Some(pb::relay_frame::Kind::Range(range)) => {
                            if !force && range.head < requested_from {
                                return Err(Status::unavailable(
                                    "recovery source is behind requested cursor",
                                ));
                            }
                            target = Some(range.head);
                            if range.recovered {
                                recovering = false;
                                if !self
                                    .send_scoped(
                                        id,
                                        key,
                                        generation,
                                        pb::relay_frame::Kind::Range(range.clone()),
                                    )
                                    .await
                                {
                                    return Ok(());
                                }
                            }
                            if !recovering
                                && self
                                    .current(id, key, generation)
                                    .is_some_and(|(from, acked, _)| {
                                        from > range.head && acked >= range.head
                                    })
                            {
                                return Ok(());
                            }
                        }
                        Some(pb::relay_frame::Kind::Delivery(ref d)) => {
                            let through = d.through;
                            if !self
                                .send_scoped(id, key, generation, frame.kind.unwrap())
                                .await
                            {
                                return Ok(());
                            }
                            self.advance(id, key, generation, through);
                            tokio::time::timeout(IDLE, async {
                                loop {
                                    let Some((_, acked, _)) = self.current(id, key, generation)
                                    else {
                                        return Err(Status::cancelled("subscription closed"));
                                    };
                                    if acked >= through {
                                        return Ok(());
                                    }
                                    tokio::select! {biased;
                                        _ = tokio::time::sleep(Duration::from_millis(10)) => {},
                                        _ = progress.tick() => tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Progress(true)) }).await.map_err(|_| Status::unavailable("recovery requests closed"))?,
                                    }
                                }
                            })
                            .await
                            .map_err(|_| {
                                Status::deadline_exceeded("recovery acknowledgement stalled")
                            })??;
                            tx.send(pb::RelayRequest {
                                kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                                    dataset: key.0.0.clone(),
                                    namespace: key.0.1.clone(),
                                    applied: through,
                                    span: span(key.1),
                                })),
                            })
                            .await
                            .map_err(|_| Status::unavailable("recovery requests closed"))?;
                            if !recovering && target.is_some_and(|t| through >= t) {
                                return Ok(());
                            }
                        }
                        Some(pb::relay_frame::Kind::Bootstrap(ref b)) => {
                            recovering = true;
                            let end = b.end;
                            let boundary = b.boundary;
                            if !self
                                .send_scoped(id, key, generation, frame.kind.unwrap())
                                .await
                            {
                                return Ok(());
                            }
                            if end {
                                self.advance(id, key, generation, boundary);
                                self.baseline(id, key, generation, boundary);
                                // Keep this connection (and its lease) until downstream install is acknowledged.
                                tokio::time::timeout(IDLE, async {
                                    loop {
                                        let Some((_, acked, _)) = self.current(id, key, generation)
                                        else {
                                            return Ok(());
                                        };
                                        if acked >= boundary {
                                            break;
                                        }
                                        tokio::select! {biased;
                                            _ = tokio::time::sleep(Duration::from_millis(10)) => {},
                                            _ = progress.tick() => tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Progress(true)) }).await.map_err(|_| Status::unavailable("recovery requests closed"))?,
                                        }
                                    }
                                    Ok::<(), Status>(())
                                })
                                .await
                                .map_err(|_| {
                                    Status::deadline_exceeded("bootstrap acknowledgement stalled")
                                })??;
                                tx.send(pb::RelayRequest {
                                    kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                                        dataset: key.0.0.clone(),
                                        namespace: key.0.1.clone(),
                                        applied: boundary,
                                        span: span(key.1),
                                    })),
                                })
                                .await
                                .map_err(|_| Status::unavailable("recovery requests closed"))?;
                            }
                        }
                        Some(pb::relay_frame::Kind::Error(e)) => {
                            return Err(Status::new(tonic::Code::from_i32(e.code as i32), e.detail));
                        }
                        _ => {}
                    }
                }
            }
            .await;
            match result {
                Ok(()) => return Ok(()),
                Err(error) => {
                    self.0.peers.health().trip(peer);
                    last = error;
                }
            }
        }
        Err(last)
    }
}
