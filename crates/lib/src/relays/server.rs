use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

#[cfg(any(test, feature = "test-support"))]
use super::selectable;
use super::{Frames, Hub, IDLE, MAX_EVENTS, PROGRESS, Subscriber, WRITER};
use crate::replication::log::Watched;
use crate::replication::pb;
use crate::transport::{Caller, host_of};

/// The child relay a non-leaf `hello` announces, for Relay.Cells (#89 / B-57). With TLS the address must be one of the
/// certificate's hosts and a cell relay's cell its certificate's cell, so a relay cannot list itself under another
/// cell (`docs/spec/cells.tla`, `ListedLive`). A leaf, or a relay that announces no address, is no child. Above the cell
/// tier the certificate names no DC, so a DC relay is listed by address only.
pub fn child(caller: Option<&Caller>, hello: &pb::Hello) -> Result<Option<pb::Child>, Status> {
    // A cell relay configured without a cell names no cell to route to.
    if hello.tier == 0 || hello.address.is_empty() || (hello.tier == 1 && hello.cell.is_empty()) {
        return Ok(None);
    }
    if hello.tier > 1 && !hello.cell.is_empty() {
        return Err(Status::invalid_argument(
            "only a cell relay announces a cell",
        ));
    }
    if let Some(caller) = caller
        && (!caller.has_host(host_of(&hello.address))
            || (hello.tier == 1 && hello.cell != caller.cell))
    {
        return Err(Status::permission_denied(
            "announced relay does not match the caller's certificate",
        ));
    }
    Ok(Some(pb::Child {
        tier: hello.tier,
        cell: hello.cell.clone(),
        address: hello.address.clone(),
        node_id: caller.map(|c| c.node_id.clone()).unwrap_or_default(),
    }))
}

/// Who may open a session with tier `tier` to a relay of tier `own_tier` (B-55): relays reach the writer and upper
/// tiers, and any relay as a leaf without a member; Quicksilver, KV and CDN processes are leaves of their own cell's
/// relays, and a leaf's announced member must be the caller itself.
pub fn authorize(
    caller: &Caller,
    own_tier: u32,
    own_cell: &str,
    tier: u32,
    member: Option<&pb::Member>,
) -> Result<(), Status> {
    // A Gateway learns its tier from an upper-tier relay's Welcome on a leaf session without a member (#89 / B-57); at
    // a cell relay it is a leaf of its own cell like any service.
    if caller.service == crate::datasets::capabilities::GATEWAY
        && member.is_none()
        && tier == 0
        && (2..WRITER).contains(&own_tier)
    {
        return Ok(());
    }
    // A relay also reads published views through its upstreams as a leaf without a member (B-12).
    if own_tier == WRITER || tier > 0 || (caller.service == "relay" && member.is_none()) {
        return caller.require(&["relay"], None);
    }
    if own_cell.is_empty() {
        return Err(Status::permission_denied(
            "this relay has no cell for leaves",
        ));
    }
    caller.require(&crate::membership::SERVICES, Some(own_cell))?;
    match member {
        Some(m)
            if (m.service.as_str(), m.cell.as_str(), m.node_id.as_str())
                != (
                    caller.service.as_str(),
                    caller.cell.as_str(),
                    caller.node_id.as_str(),
                )
                || !caller.has_host(host_of(&m.address)) =>
        {
            Err(Status::permission_denied(
                "announced member does not match the caller's certificate",
            ))
        }
        _ => Ok(()),
    }
}

#[tonic::async_trait]
impl pb::relay_server::Relay for Hub {
    async fn routes(
        &self,
        request: Request<pb::RoutesRequest>,
    ) -> Result<Response<pb::RoutesReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            // Volume routes also serve sibling cells' volume and compute nodes, which reach an actor's slots
            // directly (§10 decision 15, #148 / S-20b). The certificate names no DC; sibling relay addresses are
            // configured per DC.
            // Upper-tier Gateways resolve any cell's Gateways the same way (#89 / B-57).
            let wanted = request.get_ref().service.as_str();
            let across = match wanted {
                crate::datasets::capabilities::VOLUME => [
                    crate::datasets::capabilities::VOLUME,
                    crate::datasets::capabilities::COMPUTE,
                ]
                .contains(&caller.service.as_str()),
                crate::datasets::capabilities::ANALYTICS => [
                    crate::datasets::capabilities::ANALYTICS,
                    crate::datasets::capabilities::COMPUTE,
                    crate::datasets::capabilities::GATEWAY,
                ]
                .contains(&caller.service.as_str()),
                crate::datasets::capabilities::GATEWAY => caller.service == wanted,
                _ => false,
            };
            let cell = (!across).then(|| self.cell());
            if wanted == crate::datasets::capabilities::QUICKSILVER && caller.service == "api" {
                caller.require(&["api"], Some(self.cell()))?;
            } else {
                caller.require(&crate::membership::SERVICES, cell)?;
            }
        }
        let Some(control) = self.0.control.get() else {
            return Err(Status::unavailable("only a cell relay serves routes"));
        };
        let service = &request.get_ref().service;
        if !crate::membership::SERVICES.contains(&service.as_str()) {
            return Err(Status::invalid_argument("unknown service"));
        }
        let namespace = crate::membership::namespace(service, self.cell());
        control.validate_namespace(self.cell(), &namespace)?;
        // Before the view: an entry applied in between must not make an older view pass for a current one.
        let current = control.current();
        let view = control.view(&namespace)?;
        Ok(Response::new(pb::RoutesReply {
            current,
            cell: self.cell().to_owned(),
            revision: view.sequence,
            entries: view
                .values
                .into_iter()
                .map(|(key, value)| pb::StateEntry { key, value })
                .collect(),
        }))
    }

    /// The live child relay sessions, in order (#89 / B-57).
    async fn cells(
        &self,
        request: Request<pb::CellsRequest>,
    ) -> Result<Response<pb::CellsReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&["relay", crate::datasets::capabilities::GATEWAY], None)?;
        }
        let mut children: Vec<pb::Child> = self
            .0
            .subscribers
            .lock()
            .unwrap()
            .values()
            .filter_map(|s| s.child.clone())
            .collect();
        children.sort_by(|a, b| (&a.cell, &a.address).cmp(&(&b.cell, &b.address)));
        children.dedup();
        Ok(Response::new(pb::CellsReply { children }))
    }

    type SessionStream = Frames;
    async fn session(
        &self,
        request: Request<Streaming<pb::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        let caller = Caller::of(&request).cloned();
        let mut requests = request.into_inner();
        let first = tokio::time::timeout(Duration::from_secs(5), requests.message())
            .await
            .map_err(|_| Status::deadline_exceeded("hello timeout"))??;
        let (tier, member, child) = match first.and_then(|r| r.kind) {
            Some(pb::relay_request::Kind::Hello(hello))
                if hello.version == 1
                    && hello.tier < self.0.tier
                    && hello.member.as_ref().is_none_or(|member| {
                        hello.tier == 0 && crate::membership::validate(member).is_ok()
                    }) =>
            {
                let child = child(caller.as_ref(), &hello).inspect_err(
                    |status| tracing::warn!(?caller, %status, "relay session rejected"),
                )?;
                (hello.tier, hello.member, child)
            }
            _ => {
                return Err(Status::failed_precondition(
                    "v1 hello must identify a lower downstream tier; only a leaf may carry a valid member",
                ));
            }
        };
        if let Some(caller) = &caller {
            authorize(caller, self.0.tier, self.cell(), tier, member.as_ref())
                .inspect_err(|status| tracing::warn!(?caller, %status, "relay session rejected"))?;
        }
        // A follower of the write API's Raft group has nothing to stream: relays try their next upstream.
        if self
            .0
            .writer
            .as_ref()
            .is_some_and(|writer| !writer.serving())
        {
            return Err(super::not_leader());
        }
        let (tx, rx) = mpsc::channel(MAX_EVENTS);
        let bytes = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(Watched::new(false));
        let changed = Arc::new(Watched::new(0));
        let id = self.0.ids.fetch_add(1, Ordering::Relaxed);
        if let Some(member) = &member {
            self.0
                .departed
                .lock()
                .unwrap()
                .remove(&crate::membership::key(member));
        }
        self.0.subscribers.lock().unwrap().insert(
            id,
            Subscriber {
                tx,
                bytes: bytes.clone(),
                events: events.clone(),
                closed: closed.clone(),
                follows: BTreeMap::new(),
                ranges: BTreeSet::new(),
                changed: changed.clone(),
                caller_service: caller.map(|c| c.service),
                member,
                child,
                pushed: BTreeMap::new(),
                ranges_acked: BTreeMap::new(),
                reported: BTreeMap::new(),
            },
        );
        self.members_changed();
        self.send(
            id,
            pb::relay_frame::Kind::Welcome(pb::Welcome {
                version: 1,
                tier: self.0.tier,
            }),
        );
        let hub = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(PROGRESS);
            tick.tick().await;
            let mut received = crate::monotonic_now();
            // Re-armed when it fires rather than per message, which would leave a timer behind for each one (B-61).
            let mut idle = std::pin::pin!(tokio::time::sleep_until(received + IDLE));
            loop {
                tokio::select! {biased;
                    _ = closed.wait_until(|v| *v) => break,
                    _ = idle.as_mut() => if received + IDLE > crate::monotonic_now() {
                        idle.as_mut().reset(received + IDLE)
                    } else {
                        break
                    },
                    // A full queue skips the tick; stalled readers are disconnected by scoped sends after IDLE.
                    _ = tick.tick() => if matches!(hub.enqueue(id, pb::RelayFrame { kind: Some(pb::relay_frame::Kind::Tick(true)) }, None), Ok(false)) { break },
                    request = requests.message() => match request {
                        Ok(Some(request)) => {
                            received = crate::monotonic_now();
                            match request.kind {
                                Some(pb::relay_request::Kind::Follow(f)) => {
                                    hub.followed(id, &f.dataset);
                                    #[cfg(any(test, feature = "test-support"))]
                                    if selectable(&f) {
                                        hub.0.stats.followed(&f.dataset);
                                    }
                                    hub.follow(id, f, false, false).await
                                }
                                Some(pb::relay_request::Kind::Recover(r)) => {
                                    if tier != 0 { break }
                                    if let Some(f) = r.follow {
                                        hub.followed(id, &f.dataset);
                                        #[cfg(any(test, feature = "test-support"))]
                                        if selectable(&f) {
                                            hub.0.stats.recovering(&f.dataset);
                                        }
                                        let force = f.from == 0 && !f.namespace.is_empty();
                                        hub.follow(id, f, r.forwarded, force).await
                                    }
                                }
                                Some(pb::relay_request::Kind::Unfollow(f)) => {
                                    hub.unfollow(id, f);
                                }
                                Some(pb::relay_request::Kind::Ack(a)) => {
                                    hub.acknowledge(id, a);
                                }
                                Some(pb::relay_request::Kind::Progress(true)) => {},
                                Some(pb::relay_request::Kind::Member(m)) => if !hub.member(id, m) { break },
                                Some(pb::relay_request::Kind::Ranges(a)) => hub.ranges_acked(id, a),
                                Some(pb::relay_request::Kind::Fresh(f)) => hub.fresh(id, f).await,
                                _ => break,
                            }
                        }
                        _ => break,
                    }
                }
            }
            hub.remove(id);
        });
        Ok(Response::new(Frames {
            rx: ReceiverStream::new(rx),
            bytes,
            events,
            changed,
            owner: Some((self.clone(), id)),
        }))
    }
}
