//! Actor routing (#116 / S-08, `statefull/v2.md` §6). Every location here is a hint: the volume's epochs and leases keep
//! one writer whatever a cache says (B-66), so a stale entry costs a redirect or a retry, never a second writer.
//!
//! - **Entry.** A request enters a cell Gateway: a Worker binding from a Compute host of the cell, or (with B-51's
//!   Worker forwarding) a public request. That Gateway reads `topology/region/{code}` (decision 15 keeps upper tiers
//!   free of Quicksilver), computes `dc_of(id)` and `cells_of(id)` and keeps a bounded LRU location cache (actor → DC,
//!   cell, host), learned from answers and redirects and dropped on failure.
//! - **Forwarding.** A request for another cell goes through the target DC's Gateways, then the region's, with the
//!   target cell in `bedrock-cell` metadata ([`Client::through_gateways`]); they pick the cell as for reads.
//! - **Delivery.** The target cell's Gateway hands it to the named host, or on a miss to the wake host among its own
//!   cell's healthy `compute` members ([`actors::host_in`]). A miss tries `cells_of(id)` in order, skipping a cell with
//!   no healthy host; with none, it answers `UNAVAILABLE`. A host that cannot be connected to, or that is stopping and
//!   redirects to no host by name, ran nothing (#288). On a miss the event then goes to the cell's next wake host. A
//!   named host that left or ran nothing is `FAILED_PRECONDITION`: the entry Gateway drops the cached place and wakes the
//!   actor afresh, so that it returns to its first cell. [`REDIRECTS`] and the event's deadline bound how often.
//! - **Redirects.** The host's `Acquire` serves, wakes, or redirects to the live holder. The entry Gateway follows at most
//!   [`REDIRECTS`], then answers `UNAVAILABLE` (a retryable 503).
//! - **At most once per request.** A host that took the event answers with its outcome, failures included. A forwarding
//!   hop tries another Gateway only after a failure that proves the event was not dispatched ([`Dispatch`]); after any
//!   other failure, a timeout included, it stops. The entry Gateway then drops the cached place and returns the error
//!   rather than send the event again. The caller retries.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use bedrock_lib::actors::{self, ActorId, Kind, KindLabel, Regions, Topology};
use bedrock_lib::admin::Admin;
use bedrock_lib::client::{Client, Location, event_timeout, targeted};
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::transport::{Class, Peers, unsent};
use bedrock_lib::volume as pb;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prost::Message;
use tokio::time::Instant;
use tonic::{Code, Status};

/// Locations the cache keeps by default.
pub const CACHE: usize = 100_000;
/// Redirects one request follows before it is answered with a retryable 503.
pub const REDIRECTS: usize = 2;

/// One actor event's sends through a forwarding loop built for reads (`Cells::forward`, `Client::through_gateways`),
/// which tries the next Gateway after any failure. Once a send fails in a way that may have reached a host (a timeout,
/// a broken connection, or a send cancelled mid-flight), every later send is refused without being made, so the event
/// runs at most once, and [`Dispatch::finish`] keeps that failure as the result.
#[derive(Default)]
pub struct Dispatch {
    failed: Mutex<Option<Status>>,
}

impl Dispatch {
    /// Failures a Gateway answers before it hands the event on: a cell it does not serve or has no healthy host for
    /// (`FAILED_PRECONDITION`), and its own limit (`RESOURCE_EXHAUSTED`). Host failures travel inside the reply. A call
    /// that never had a connection was not dispatched either.
    pub fn undispatched(status: &Status) -> bool {
        matches!(
            status.code(),
            Code::FailedPrecondition | Code::ResourceExhausted
        ) || unsent(status)
    }

    /// Sends with `send` unless an earlier send may have dispatched the event.
    pub async fn send<T>(
        &self,
        send: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        {
            let mut failed = self.lock();
            if let Some(status) = failed.clone() {
                return Err(status);
            }
            // Marked before the send, so one cancelled mid-flight (an outer timeout) still counts as dispatched.
            *failed = Some(Status::unavailable(
                "an earlier send of this actor event may have reached a host",
            ));
        }
        let result = send.await;
        let mut failed = self.lock();
        match &result {
            Err(status) if !Self::undispatched(status) => *failed = Some(status.clone()),
            _ => *failed = None,
        }
        result
    }

    /// The forwarding loop's result, or the failure that may have dispatched the event: a later routing error must not
    /// replace it, since a refusal would let the caller send the event elsewhere.
    pub fn finish<T>(&self, result: Result<T, Status>) -> Result<T, Status> {
        match (result, self.lock().clone()) {
            (Err(_), Some(status)) => Err(status),
            (result, _) => result,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Status>> {
        self.failed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Where an actor was last seen.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Place {
    dc: String,
    /// The holder; `host` is empty for a wake on a miss.
    holder: pb::Holder,
}

/// A cell Gateway's actor routing.
pub struct Router {
    client: Arc<Client>,
    peers: Arc<Peers>,
    home: Location,
    /// (namespace, ID) → place; `None` when capacity is 0.
    cache: Mutex<Option<lru::LruCache<(String, String), Place>>>,
    redirects: Family<KindLabel, Counter>,
}

/// The ID's region: its prefix, checked by [`ActorId::parse`] against the topology on a miss.
fn region(id: &str) -> Result<&str, Status> {
    id.rsplit_once('_')
        .map(|(region, _)| region)
        .ok_or_else(|| Status::invalid_argument("malformed actor ID"))
}

fn placement(error: actors::Error) -> Status {
    match error {
        actors::Error::Read(code, detail) => Status::new(code, detail),
        other => Status::invalid_argument(other.to_string()),
    }
}

/// Whether a redirect names no host: the one that answered is stopping.
fn stopping(answer: &pb::InvokeReply) -> bool {
    answer.holder.as_ref().is_some_and(|h| h.host.is_empty())
}

/// The event was for `host`, which did not take it.
fn left(host: &str) -> Status {
    Status::failed_precondition(format!("compute host {host} left or is stopping"))
}

impl Router {
    /// Routing for the cell Gateway at `home`, caching up to `capacity` locations.
    pub fn new(
        admin: &Admin,
        client: Arc<Client>,
        peers: Arc<Peers>,
        home: Location,
        capacity: usize,
    ) -> Self {
        let redirects = Family::default();
        admin.register_labelled(
            vec![("cell", home.cell.clone()), ("dc", home.dc.clone())],
            |registry| {
                registry.register(
                    "gateway_actor_redirects",
                    "Redirect answers to actor requests routed from this Gateway, by actor kind",
                    redirects.clone(),
                )
            },
        );
        Self {
            client,
            peers,
            home,
            cache: Mutex::new(NonZeroUsize::new(capacity).map(lru::LruCache::new)),
            redirects,
        }
    }

    fn cache(&self) -> std::sync::MutexGuard<'_, Option<lru::LruCache<(String, String), Place>>> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Routes an entering request to the actor's holder and returns its answer.
    pub async fn route(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Status> {
        self.event(request).await
    }

    /// Routes an alarm Wake through the same location cache, redirects and Gateway tiers.
    pub async fn alarm(&self, actor: pb::Actor, at_ms: u64) -> Result<(), Status> {
        self.event(pb::InvokeRequest {
            actor: Some(actor),
            alarm_ms: Some(at_ms),
            ..Default::default()
        })
        .await
        .map(|_| ())
    }

    /// Routes socket inputs through the normal actor path, without replay after a handler outcome.
    pub fn socket(
        &self,
        actor: pb::Actor,
        socket: pb::SocketEvent,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, Status>> + Send + '_>> {
        Box::pin(self.event(pb::InvokeRequest {
            actor: Some(actor),
            socket: Some(Box::new(socket)),
            ..Default::default()
        }))
    }

    async fn event(&self, request: pb::InvokeRequest) -> Result<Vec<u8>, Status> {
        let actor = request
            .actor
            .clone()
            .ok_or_else(|| Status::invalid_argument("missing actor"))?;
        let key = (actor.namespace.clone(), actor.id.clone());
        // One for all hosts tried: a host that stops may hold the event for seconds before it turns it away.
        let deadline = bedrock_lib::monotonic_now() + event_timeout(actor.kind);
        let mut place = self.cache().as_mut().and_then(|c| c.get(&key).cloned());
        // Never reset, also not by a fresh wake: only this and the deadline end the loop when each host found refuses.
        let mut redirects = 0;
        loop {
            let result = match &place {
                Some(place) => self
                    .send(&request, &actor, place, deadline)
                    .await
                    .map(|reply| (place.dc.clone(), reply)),
                None => self.wake(&request, &actor, deadline).await,
            };
            let (dc, reply) = match result {
                Ok(answer) => answer,
                Err(status) => {
                    // Another event may have cached a newer place meanwhile.
                    if let Some(cache) = self.cache().as_mut()
                        && cache.peek(&key) == place.as_ref()
                    {
                        cache.pop(&key);
                    }
                    if status.code() != Code::FailedPrecondition || place.is_none() {
                        return Err(status);
                    }
                    // The place's host did not take the event.
                    if bedrock_lib::monotonic_now() >= deadline {
                        return Err(Status::unavailable(format!("{}; retry", status.message())));
                    }
                    place = None;
                    continue;
                }
            };
            let holder = reply
                .holder
                .ok_or_else(|| Status::internal("compute answered without a holder"))?;
            let seen = Place { dc, holder };
            if let Some(cache) = self.cache().as_mut() {
                cache.put(key.clone(), seen.clone());
            }
            if reply.code != 0 {
                // A handler refusal is an outcome, even when its code resembles a pre-dispatch refusal.
                let code = if request.socket.is_some() {
                    Code::Unknown
                } else {
                    reply.code.into()
                };
                return Err(Status::new(code, reply.message));
            }
            if !reply.redirect {
                return Ok(reply.payload);
            }
            self.redirects
                .get_or_create(&KindLabel::of(actor.kind))
                .inc();
            if redirects == REDIRECTS {
                return Err(Status::unavailable(
                    "the actor moved while it was routed; retry",
                ));
            }
            redirects += 1;
            place = Some(seen);
        }
    }

    /// A miss: the wake host in the first of `cells_of(id)` that has a healthy host.
    async fn wake(
        &self,
        request: &pb::InvokeRequest,
        actor: &pb::Actor,
        deadline: Instant,
    ) -> Result<(String, pb::InvokeReply), Status> {
        // ponytail: one Quicksilver read in this cell per miss; cache the topology by revision if misses get hot.
        let code = region(&actor.id)?;
        let (topology, _) = Topology::read(&self.client, code, 0)
            .await
            .map_err(placement)?;
        let regions: Regions = BTreeMap::from([(code.to_owned(), topology)]);
        let topology = &regions[code];
        let id = ActorId::parse(&regions, &actor.id).map_err(placement)?;
        let dc = actors::dc_of(&id, topology)
            .map_err(placement)?
            .name
            .clone();
        for cell in actors::cells_of(&id, topology).map_err(placement)? {
            let place = Place {
                dc: dc.clone(),
                holder: pb::Holder {
                    cell: cell.to_owned(),
                    host: String::new(),
                },
            };
            match self.send(request, actor, &place, deadline).await {
                Ok(reply) => return Ok((dc, reply)),
                Err(status) if status.code() == Code::FailedPrecondition => {}
                Err(status) => return Err(status),
            }
        }
        // Every cell refused before dispatch, e.g. while its hosts' breakers back off: safe to retry.
        Err(Status::unavailable(format!(
            "no healthy compute host in any cell of {}; retry",
            actor.id
        )))
    }

    /// Closes `owner`'s Durable Object namespace `namespace`, whose record was read at `revision`, once on every volume
    /// node of `cell` (#245). Returns whether all of them had settled.
    pub async fn close(
        &self,
        namespace: &str,
        owner: &str,
        revision: u64,
        regions: &Regions,
        cell: &Location,
    ) -> Result<bool, Status> {
        // Any object's ID will do: it only picks one of the cell's hosts, another in each pass.
        let id = ActorId::unique(regions, &cell.region).map_err(placement)?;
        let actor = pb::Actor {
            namespace: namespace.to_owned(),
            id: id.to_string(),
            kind: Kind::Do as i32,
        };
        let request = pb::InvokeRequest {
            actor: Some(actor.clone()),
            owner: owner.to_owned(),
            close: Some(revision),
            ..Default::default()
        };
        let place = Place {
            dc: cell.dc.clone(),
            holder: pb::Holder {
                cell: cell.cell.clone(),
                host: String::new(),
            },
        };
        let deadline = bedrock_lib::monotonic_now() + event_timeout(actor.kind);
        let reply = self.send(&request, &actor, &place, deadline).await?;
        if reply.code != 0 {
            return Err(Status::new(reply.code.into(), reply.message));
        }
        pb::CloseReply::decode(reply.payload.as_slice())
            .map(|reply| reply.settled)
            .map_err(|e| Status::internal(format!("the host answered no close reply: {e}")))
    }

    /// Sends to `place`: delivered here in this cell, otherwise through the target DC's Gateways.
    async fn send(
        &self,
        request: &pb::InvokeRequest,
        actor: &pb::Actor,
        place: &Place,
        deadline: Instant,
    ) -> Result<pb::InvokeReply, Status> {
        let target = Location {
            region: region(&actor.id)?.to_owned(),
            dc: place.dc.clone(),
            cell: place.holder.cell.clone(),
        };
        let mut request = pb::InvokeRequest {
            host: place.holder.host.clone(),
            ..request.clone()
        };
        if request.ray.is_empty() {
            request.ray = bedrock_lib::ray::current();
        }
        if target == self.home {
            return self.deliver(request, deadline).await;
        }
        let dispatch = Dispatch::default();
        let timeout = deadline.saturating_duration_since(bedrock_lib::monotonic_now());
        let result = self
            .client
            .through_gateways_within(&target, timeout, |channel| {
                let request = targeted(request.clone(), COMPUTE, &target.cell);
                dispatch.send(async move {
                    pb::actors_client::ActorsClient::new(channel)
                        .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                        .invoke(request?)
                        .await
                })
            })
            .await;
        dispatch.finish(result)
    }

    /// Delivers to a Compute host of this cell: the named one, or else the wake host, leaving out hosts that certainly did
    /// not take the event. `FAILED_PRECONDITION` when no host took it: the named one left or refused, or the cell has no
    /// healthy one.
    pub async fn deliver(
        &self,
        request: pb::InvokeRequest,
        deadline: Instant,
    ) -> Result<pb::InvokeReply, Status> {
        let actor = request
            .actor
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing actor"))?;
        let hash = ActorId::hash_of(&actor.id).map_err(placement)?;
        // A cached table may predate a host that joined or name one that left: a miss fetches a newer one once.
        let mut table = self.client.routes(COMPUTE, None).await?;
        let mut fetched = false;
        let mut refused = Vec::new();
        loop {
            let members: Vec<_> = (table.members.values())
                .filter(|m| !refused.contains(&m.node_id))
                .cloned()
                .collect();
            // An open breaker whose backoff has passed is usable, so the next event is its probe: excluding every open
            // breaker kept a host that came back out of service forever, since no traffic could close it (#61 / B-29).
            // No fail-open: a cell with none usable refuses, so a miss tries the next cell.
            let addresses: Vec<&str> = members.iter().map(|m| m.address.as_str()).collect();
            let usable = self.peers.health().usable(&addresses);
            let healthy = |node: &str| {
                members
                    .iter()
                    .any(|m| m.node_id == node && usable.contains(&&m.address.as_str()))
            };
            let found = if request.host.is_empty() {
                actors::host_in(hash, &self.home.cell, &members, healthy)
            } else {
                members
                    .iter()
                    .find(|m| m.node_id == request.host && m.cell == self.home.cell)
            };
            let member = match found {
                Some(member) => member,
                None if !fetched => {
                    table = self.client.routes(COMPUTE, Some(table.revision)).await?;
                    fetched = true;
                    continue;
                }
                None if request.host.is_empty() => {
                    return Err(Status::failed_precondition(format!(
                        "no healthy compute host in cell {}",
                        self.home.cell
                    )));
                }
                None => return Err(left(&request.host)),
            };
            let event = pb::InvokeRequest {
                host: String::new(),
                ..request.clone()
            };
            let timeout = deadline.saturating_duration_since(bedrock_lib::monotonic_now());
            let reply = self
                .client
                .call_member_on(member, Class::Control, timeout, |channel| async move {
                    pb::actors_client::ActorsClient::new(channel)
                        .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                        .invoke(event)
                        .await
                })
                .await;
            match &reply {
                Ok(answer) if answer.redirect && stopping(answer) => {}
                Err(status) if unsent(status) => {}
                Err(status) => {
                    self.client.failed(COMPUTE, &table, status).await;
                    return reply;
                }
                Ok(_) => return reply,
            }
            // Fetched aside: a relay that hangs would use up the deadline.
            self.client.refresh(COMPUTE, table.revision);
            if !request.host.is_empty() {
                return Err(left(&request.host));
            }
            refused.push(member.node_id.clone());
        }
    }
}
