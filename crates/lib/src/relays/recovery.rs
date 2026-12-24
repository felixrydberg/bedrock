use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use sha2::Digest;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

use super::{Hub, IDLE, MAX_BYTES, PROGRESS, RECOVERY_WAIT, StreamKey, client, selects, span};
use crate::placement::hash_of;
use crate::replication::log::Watched;
use crate::replication::pb;
use crate::replication::writer::{RecoveryLease, Writer};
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

    /// Streams a consistent snapshot from the local write API's `writer` to subscriber `id`,
    /// returning `Ok(Some((target, pin)))` on completion or `Ok(None)` if the subscription closed.
    pub(super) async fn writer_bootstrap(
        &self,
        id: u64,
        key: &StreamKey,
        generation: u64,
        writer: &Arc<Writer>,
    ) -> Result<Option<(u64, Arc<RecoveryLease>)>, Status> {
        let (mut view, pin) = writer
            .begin_recovery(&key.0.0, &key.0.1)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let mut hash =
            client::bootstrap_digest(&key.0.0, &key.0.1, view.sequence, view.committed_at);
        let base = pb::Bootstrap {
            dataset: key.0.0.clone(),
            namespace: key.0.1.clone(),
            boundary: view.sequence,
            committed_at: view.committed_at,
            begin: false,
            end: false,
            entries: Vec::new(),
            checksum: Vec::new(),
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
            return Ok(None);
        }
        loop {
            if self.current(id, key, generation).is_none() {
                return Ok(None);
            }
            if !pin.valid() {
                return Err(Status::deadline_exceeded(
                    "bootstrap lease expired during transfer",
                ));
            }
            let page = tokio::time::timeout(IDLE, view.next_page())
                .await
                .map_err(|_| Status::deadline_exceeded("bootstrap scan stalled"))?
                .map_err(|e| Status::unavailable(e.to_string()))?;
            if !pin.valid() {
                return Err(Status::deadline_exceeded(
                    "bootstrap lease expired during transfer",
                ));
            }
            if page.is_empty() {
                break;
            }
            let mut entries = Vec::new();
            for (k, v) in page {
                if !selects(key, hash_of(&key.0.0, &key.0.1, &k)) {
                    continue;
                }
                for part in [&k, &v] {
                    hash.update((part.len() as u64).to_be_bytes());
                    hash.update(part);
                }
                entries.push(pb::StateEntry { key: k, value: v });
            }
            // Empty filtered pages still make scan progress visible downstream.
            let chunk = pb::Bootstrap {
                entries,
                ..base.clone()
            };
            if chunk.encoded_len().saturating_add(16) > MAX_BYTES {
                return Err(Status::resource_exhausted(
                    "state entry cannot fit bounded bootstrap frame",
                ));
            }
            if !self
                .send_scoped(id, key, generation, pb::relay_frame::Kind::Bootstrap(chunk))
                .await
            {
                return Ok(None);
            }
            pin.renew();
            tokio::task::yield_now().await;
        }
        if !pin.valid() {
            return Err(Status::deadline_exceeded(
                "bootstrap lease expired during transfer",
            ));
        }
        if !self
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
            .await
        {
            return Ok(None);
        }
        let target = self
            .source_head(&key.0)
            .unwrap_or(view.sequence)
            .max(view.sequence);
        self.send_scoped(
            id,
            key,
            generation,
            pb::relay_frame::Kind::Range(pb::ReplayRange {
                dataset: key.0.0.clone(),
                namespace: key.0.1.clone(),
                head: target,
                span: span(key.1),
                ..Default::default()
            }),
        )
        .await;
        self.advance(id, key, generation, view.sequence);
        self.baseline(id, key, generation, view.sequence);
        Ok(Some((target, pin)))
    }

    /// Waits up to `IDLE` for the downstream subscriber to acknowledge through `applied`,
    /// sending keepalive `Progress` ticks upstream meanwhile, then forwards the `Ack` upstream.
    /// Returns `Ok(false)` if the subscription closed while waiting.
    #[allow(clippy::too_many_arguments)]
    async fn wait_acked_and_forward(
        &self,
        id: u64,
        key: &StreamKey,
        generation: u64,
        woken: &Arc<Watched<u64>>,
        applied: u64,
        tx: &mpsc::Sender<pb::RelayRequest>,
        progress: &mut tokio::time::Interval,
        stalled: &'static str,
    ) -> Result<bool, Status> {
        let acked = tokio::time::timeout(IDLE, async {
            loop {
                let version = woken.get();
                let Some((_, acked, _)) = self.current(id, key, generation) else {
                    return Ok::<bool, Status>(false);
                };
                if acked >= applied {
                    return Ok(true);
                }
                tokio::select! {
                    biased;
                    _ = woken.wait_until(|v| *v != version) => {},
                    _ = progress.tick() => {
                        tx.send(pb::RelayRequest {
                            kind: Some(pb::relay_request::Kind::Progress(true)),
                        })
                        .await
                        .map_err(|_| Status::unavailable("recovery requests closed"))?;
                    }
                }
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded(stalled))??;
        if !acked {
            return Ok(false);
        }
        tx.send(pb::RelayRequest {
            kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                dataset: key.0.0.clone(),
                namespace: key.0.1.clone(),
                applied,
                span: span(key.1),
            })),
        })
        .await
        .map_err(|_| Status::unavailable("recovery requests closed"))?;
        Ok(true)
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
        forwarded: bool,
        force: bool,
    ) -> Result<(), Status> {
        // Only the relay a recovery entered takes a slot: relays forwarding to each other would otherwise wait on each other's.
        // Only it asks its siblings, too: every later hop goes up a tier, so no path comes back (#278).
        let (_permit, siblings) = if forwarded {
            (None, &[][..])
        } else {
            (
                Some(self.recovery_permit().await?),
                &self.0.replay_peers[..],
            )
        };
        let candidates: Vec<_> = siblings.iter().chain(&self.0.upstreams).cloned().collect();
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
                let Some(woken) = self
                    .0
                    .subscribers
                    .lock()
                    .unwrap()
                    .get(&id)
                    .and_then(|s| s.follows.get(key).filter(|i| i.generation == generation))
                    .map(|i| i.woken.clone())
                else {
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
                let lowest = self.0.tier + u32::from(!siblings.contains(peer));
                let welcome = tokio::time::timeout(IDLE, stream.message())
                    .await
                    .map_err(|_| Status::deadline_exceeded("recovery handshake timeout"))??;
                if !matches!(welcome.and_then(|f| f.kind), Some(pb::relay_frame::Kind::Welcome(w)) if w.version == 1 && w.tier >= lowest && w.tier <= 4)
                {
                    return Err(Status::failed_precondition("invalid recovery handshake"));
                }
                // Not before its tier is known: upstreams configured in a circle would pass it on forever.
                tx.send(pb::RelayRequest {
                    kind: Some(pb::relay_request::Kind::Recover(pb::Recover {
                        follow: Some(request),
                        forwarded: true,
                    })),
                })
                .await
                .map_err(|_| Status::unavailable("recovery requests closed"))?;
                let mut target = None;
                let mut recovering = force;
                let mut progress = tokio::time::interval(PROGRESS);
                // When the source last sent more than a tick (#228).
                let mut heard = crate::monotonic_now();
                loop {
                    if self.current(id, key, generation).is_none() {
                        return Ok(());
                    }
                    // Only ticks from a source that knows no head would keep the slot for good. One that has a baseline or
                    // history to send may tick while it waits for its slot (5 s) and captures the snapshot (60 s).
                    let quiet = if force || target.is_some() {
                        3 * IDLE
                    } else {
                        IDLE
                    };
                    let wait = quiet.saturating_sub(heard.elapsed()).min(IDLE);
                    let frame = {
                        let mut read =
                            std::pin::pin!(tokio::time::timeout(wait, stream.message()));
                        loop {
                            tokio::select! {biased;
                                result = &mut read => break result.map_err(|_| Status::deadline_exceeded("recovery source idle"))??.ok_or_else(|| Status::unavailable("recovery source closed"))?,
                                _ = progress.tick() => tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Progress(true)) }).await.map_err(|_| Status::unavailable("recovery requests closed"))?,
                            }
                        }
                    };
                    let tick = matches!(frame.kind, Some(pb::relay_frame::Kind::Tick(_)));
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
                            if !self
                                .wait_acked_and_forward(
                                    id,
                                    key,
                                    generation,
                                    &woken,
                                    through,
                                    &tx,
                                    &mut progress,
                                    "recovery acknowledgement stalled",
                                )
                                .await?
                            {
                                return Ok(());
                            }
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
                                if !self
                                    .wait_acked_and_forward(
                                        id,
                                        key,
                                        generation,
                                        &woken,
                                        boundary,
                                        &tx,
                                        &mut progress,
                                        "bootstrap acknowledgement stalled",
                                    )
                                    .await?
                                {
                                    return Ok(());
                                }
                            }
                        }
                        Some(pb::relay_frame::Kind::Error(e)) => {
                            return Err(Status::new(tonic::Code::from_i32(e.code as i32), e.detail));
                        }
                        _ => {}
                    }
                    if !tick {
                        heard = crate::monotonic_now();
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
