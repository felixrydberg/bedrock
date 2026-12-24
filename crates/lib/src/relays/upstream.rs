use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

use super::{Hub, IDLE, Key, PROGRESS, WHOLE, Wanted, span};
use crate::replication::{Event, pb};
use crate::transport::Class;

impl Hub {
    /// What this relay's own subscribers need upstream: their lowest cursor per namespace, and the datasets some
    /// subscriber follows by range. The relay follows such a dataset whole, in every namespace, and never also by
    /// namespace.
    pub(super) fn own(&self) -> Wanted {
        let mut namespaces = BTreeMap::new();
        let mut datasets = BTreeSet::new();
        for sub in self.0.subscribers.lock().unwrap().values() {
            datasets.extend(
                sub.ranges
                    .iter()
                    .filter(|(dataset, _)| self.external(dataset))
                    .map(|(dataset, _)| dataset.clone()),
            );
            for ((key, _), interest) in &sub.follows {
                if !self.external(&key.0) {
                    continue;
                }
                namespaces
                    .entry(key.clone())
                    .and_modify(|from: &mut u64| *from = (*from).min(interest.from))
                    .or_insert(interest.from);
            }
        }
        (namespaces, datasets)
    }

    /// What to follow upstream: [`Hub::own`] plus the interests siblings share, which behave like one more subscriber
    /// (#41 / B-12b). Such a stream starts after this relay's history, or at the sibling's cursor if that is later.
    // ponytail: rebuilds the union, like `own`, though the upstream loop calls it only when the hub-wide version moved.
    pub fn desired(&self) -> Wanted {
        let (mut namespaces, mut datasets) = self.own();
        let (followed, _) = self.derived(&namespaces, &datasets);
        for follow in followed {
            if !self.external(&follow.dataset) {
                continue;
            }
            let ranged = follow.namespace.is_empty();
            let scopes = if ranged {
                self.namespaces(&follow.dataset)
            } else {
                vec![follow.namespace.clone()]
            };
            for namespace in scopes {
                let cursor = if ranged {
                    follow.from_namespaces.get(&namespace).copied()
                } else {
                    Some(follow.from)
                };
                let key = (follow.dataset.clone(), namespace);
                let next = self.source_head(&key).unwrap_or(0).saturating_add(1);
                namespaces
                    .entry(key)
                    .or_insert(next.max(cursor.unwrap_or(1)));
            }
            if ranged {
                datasets.insert(follow.dataset);
            }
        }
        (namespaces, datasets)
    }

    /// A relay with upstreams that advertises an address is never idle: its session is how upper Gateways walk down to
    /// its cells, even quiet ones (#89 / B-57).
    pub(super) fn idle(&self) -> bool {
        if !self.0.upstreams.is_empty() && self.0.address.get().is_some() {
            return false;
        }
        let (namespaces, datasets) = self.desired();
        namespaces.is_empty() && datasets.is_empty()
    }

    pub(super) async fn upstream(&self) {
        let mut last = None;
        loop {
            if self.idle() {
                let version = self.0.changed.get();
                if self.idle() {
                    self.0.changed.wait_until(|v| *v != version).await;
                    continue;
                }
            }
            for peer in self.0.peers.health().route(&self.0.upstreams) {
                let result = self.upstream_session(peer, &mut last).await;
                let known = self.0.known.lock().unwrap().clone();
                for key in known {
                    self.set_known(&key, false);
                }
                if let Err(error) = result {
                    tracing::warn!(%peer, %error, "relay upstream failed");
                    self.0.peers.health().trip(peer);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// `last` is the upstream of the latest session that got through its handshake.
    async fn upstream_session(&self, peer: &str, last: &mut Option<String>) -> Result<(), Status> {
        let (tx, rx) = mpsc::channel(1024);
        tx.send(pb::RelayRequest {
            kind: Some(pb::relay_request::Kind::Hello(pb::Hello {
                version: 1,
                tier: self.0.tier,
                member: None,
                moved: last.as_deref().is_some_and(|last| last != peer),
                cell: if self.0.tier == 1 {
                    self.cell().into()
                } else {
                    String::new()
                },
                address: self.0.address.get().cloned().unwrap_or_default(),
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
            .map_err(|_| Status::deadline_exceeded("upstream handshake timeout"))??;
        if !matches!(welcome.and_then(|f| f.kind), Some(pb::relay_frame::Kind::Welcome(w)) if w.version == 1 && w.tier > self.0.tier && w.tier <= 4)
        {
            return Err(Status::failed_precondition(
                "upstream must be a higher tier",
            ));
        }
        *last = Some(peer.to_owned());
        self.0.fresh.lock().unwrap().reconnect();
        // Next expected revision per namespace, from namespace follows and whole-dataset follows alike.
        let mut sent = BTreeMap::<Key, u64>::new();
        let mut sent_datasets = BTreeSet::<String>::new();
        // The number of the follow each namespace is in. Frames of a follow this session ended can arrive after the next
        // one began, and are dropped (follows.tla).
        let mut follows = BTreeMap::<Key, u64>::new();
        let mut numbered = 0;
        let mut progress = tokio::time::interval(PROGRESS);
        let mut received = crate::monotonic_now();
        // Re-armed when it fires rather than per message, which would leave a timer behind for each one (B-61).
        let mut idle = std::pin::pin!(tokio::time::sleep_until(received + IDLE));
        // The hub-wide version the follows were last planned at. Everything `desired` reads moves it, so a frame that
        // left it alone needs no new plan: planning walks every subscriber's follows (#66 / B-61).
        let mut planned = None;
        loop {
            let fresh_version = self.0.fresh_wanted.get();
            let asks = self.0.fresh.lock().unwrap().send(crate::monotonic_now());
            for ask in asks {
                tx.send(pb::RelayRequest {
                    kind: Some(pb::relay_request::Kind::Fresh(ask)),
                })
                .await
                .map_err(|_| Status::unavailable("upstream request queue closed"))?;
            }
            let version = self.0.changed.get();
            if planned != Some(version) {
                planned = Some(version);
                let (namespaces, datasets) = self.desired();
                let mut requests = Vec::new();
                for key in sent
                    .keys()
                    .filter(|key| {
                        !sent_datasets.contains(&key.0)
                            && (datasets.contains(&key.0) || !namespaces.contains_key(*key))
                    })
                    .cloned()
                    .collect::<Vec<_>>()
                {
                    requests.push(pb::relay_request::Kind::Unfollow(pb::Unfollow {
                        dataset: key.0.clone(),
                        namespace: key.1.clone(),
                        span: None,
                    }));
                    sent.remove(&key);
                    follows.remove(&key);
                    self.set_known(&key, false);
                }
                for dataset in sent_datasets
                    .difference(&datasets)
                    .cloned()
                    .collect::<Vec<_>>()
                {
                    requests.push(pb::relay_request::Kind::Unfollow(pb::Unfollow {
                        dataset: dataset.clone(),
                        namespace: String::new(),
                        span: span(Some(WHOLE)),
                    }));
                    sent.retain(|key, _| key.0 != dataset);
                    follows.retain(|key, _| key.0 != dataset);
                    for namespace in self.namespaces(&dataset) {
                        self.set_known(&(dataset.clone(), namespace), false);
                    }
                    sent_datasets.remove(&dataset);
                }
                for (key, from) in namespaces
                    .iter()
                    .filter(|(key, _)| !datasets.contains(&key.0))
                {
                    if !sent.contains_key(key) {
                        let from = self.resume_from(key, *from);
                        numbered += 1;
                        requests.push(pb::relay_request::Kind::Follow(pb::Follow {
                            dataset: key.0.clone(),
                            namespace: key.1.clone(),
                            from,
                            span: None,
                            from_namespaces: Default::default(),
                            follow: numbered,
                        }));
                        sent.insert(key.clone(), from);
                        follows.insert(key.clone(), numbered);
                    }
                }
                for dataset in &datasets {
                    if sent_datasets.insert(dataset.clone()) {
                        numbered += 1;
                        let mut from_namespaces = BTreeMap::new();
                        for namespace in self.namespaces(dataset) {
                            let key = (dataset.clone(), namespace);
                            let from = namespaces.get(&key).copied().unwrap_or_else(|| {
                                self.source_head(&key).unwrap_or(0).saturating_add(1)
                            });
                            let from = self.resume_from(&key, from);
                            sent.insert(key.clone(), from);
                            follows.insert(key.clone(), numbered);
                            from_namespaces.insert(key.1, from);
                        }
                        requests.push(pb::relay_request::Kind::Follow(pb::Follow {
                            dataset: dataset.clone(),
                            namespace: String::new(),
                            from: 0,
                            span: span(Some(WHOLE)),
                            from_namespaces,
                            follow: numbered,
                        }));
                    }
                }
                for kind in requests {
                    tx.send(pb::RelayRequest { kind: Some(kind) })
                        .await
                        .map_err(|_| Status::unavailable("upstream request queue closed"))?;
                }
            }
            let message = tokio::select! {biased;
                _ = self.0.changed.wait_until(|v| *v != version) => continue,
                _ = self.0.fresh_wanted.wait_until(|v| *v != fresh_version) => continue,
                _ = idle.as_mut() => {
                    if received + IDLE > crate::monotonic_now() {
                        idle.as_mut().reset(received + IDLE);
                        continue;
                    }
                    return Err(Status::deadline_exceeded("upstream idle"));
                },
                _ = progress.tick() => {
                    tx.send(pb::RelayRequest { kind: Some(pb::relay_request::Kind::Progress(true)) }).await.map_err(|_| Status::unavailable("upstream requests closed"))?;
                    continue;
                },
                message = self.0.peers.call(peer, Class::Control, IDLE, stream.message()) => message?,
            };
            let Some(frame) = message else {
                return Err(Status::unavailable("upstream closed"));
            };
            received = crate::monotonic_now();
            match frame.kind {
                Some(pb::relay_frame::Kind::Range(range)) => {
                    let key = (range.dataset, range.namespace);
                    self.observe_head(&key, range.head);
                    // A recovery's confirmation names an older target.
                    if !range.recovered && follows.get(&key) == Some(&range.follow) {
                        self.set_known(&key, !range.floor);
                    }
                    self.arrived(&key);
                }
                Some(pb::relay_frame::Kind::Delivery(d)) => {
                    let key = (d.dataset.clone(), d.namespace.clone());
                    if follows.get(&key) != Some(&d.follow) {
                        continue;
                    }
                    if sent.get(&key) != Some(&d.from) {
                        return Err(Status::data_loss("upstream coverage gap"));
                    }
                    let mut next = d.from;
                    for bytes in d.events {
                        let event: Event = pb::Event::decode(bytes)
                            .map_err(|e| Status::data_loss(e.to_string()))?
                            .into();
                        if event.dataset != key.0
                            || event.namespace != key.1
                            || event.sequence != next
                        {
                            return Err(Status::data_loss("upstream event gap/scope"));
                        }
                        next = next
                            .checked_add(1)
                            .ok_or_else(|| Status::out_of_range("sequence overflow"))?;
                        self.publish(event);
                    }
                    if next != d.through.saturating_add(1) {
                        return Err(Status::data_loss("upstream incomplete coverage"));
                    }
                    self.arrived(&key);
                    sent.insert(key, d.through.saturating_add(1));
                    tx.send(pb::RelayRequest {
                        kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                            dataset: d.dataset,
                            namespace: d.namespace,
                            applied: d.through,
                            span: d.span,
                        })),
                    })
                    .await
                    .map_err(|_| Status::unavailable("upstream request queue closed"))?;
                }
                Some(pb::relay_frame::Kind::Bootstrap(b)) if b.end => {
                    let key = (b.dataset.clone(), b.namespace.clone());
                    if follows.get(&key) != Some(&b.follow) {
                        continue;
                    }
                    self.observe_head(&key, b.boundary);
                    self.arrived(&key);
                    sent.insert(key, b.boundary.saturating_add(1));
                    tx.send(pb::RelayRequest {
                        kind: Some(pb::relay_request::Kind::Ack(pb::Ack {
                            dataset: b.dataset,
                            namespace: b.namespace,
                            applied: b.boundary,
                            span: b.span,
                        })),
                    })
                    .await
                    .map_err(|_| Status::unavailable("upstream request queue closed"))?;
                }
                Some(pb::relay_frame::Kind::Fresh(answer)) => {
                    let answers = self
                        .0
                        .fresh
                        .lock()
                        .unwrap()
                        .answered(&answer, crate::monotonic_now());
                    for (id, answer) in answers {
                        let _ = self.enqueue(
                            id,
                            pb::RelayFrame {
                                kind: Some(pb::relay_frame::Kind::Fresh(answer)),
                            },
                            None,
                        );
                    }
                }
                Some(pb::relay_frame::Kind::Error(e)) => {
                    return Err(Status::new(tonic::Code::from_i32(e.code as i32), e.detail));
                }
                _ => {}
            }
        }
    }
}
