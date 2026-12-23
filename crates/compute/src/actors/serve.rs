//! The host's `Actors` service (#116 / S-08, `statefull/v2.md` §6 step 4): a cell Gateway delivers an event here, and
//! [`ActorHost::acquire`] serves the running actor, claims and wakes it, or names the live holder in a redirect.

use bedrock_lib::admin::Admin;
use bedrock_lib::datasets::capabilities::GATEWAY;
use bedrock_lib::kv::{self, request::Operation};
use bedrock_lib::transport::Caller;
use bedrock_lib::volume as pb;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prost::Message;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};
use tonic::{Request, Response, Status};

use super::host::ActorHost;
use crate::runtime::Error;

/// How many LISTs and writes one KV namespace may have at its holder, running or waiting for its event lock (#223).
/// The next is refused at once. Gets and compaction are not limited.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KvLimits {
    pub lists: NonZeroUsize,
    pub writes: NonZeroUsize,
}

impl Default for KvLimits {
    /// A LIST took up to 1.2 s and a write 0.9 s (p99, one host), so a full namespace answers within a caller's 5 s.
    fn default() -> Self {
        let two = NonZeroUsize::MIN.saturating_add(1);
        Self {
            lists: two,
            writes: two,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct RefusalLabels {
    op: &'static str,
}

/// Places taken, by namespace and whether they are writes. An idle namespace has no entry.
type Taken = Mutex<BTreeMap<(String, bool), usize>>;

/// Admission of KV events to their namespace's actor.
#[derive(Default)]
struct Admission {
    limits: KvLimits,
    taken: Taken,
    refusals: Family<RefusalLabels, Counter>,
}

/// A place in a namespace's limit, held until its reply.
struct Place<'a> {
    taken: &'a Taken,
    key: (String, bool),
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = taken.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                taken.remove(&self.key);
            }
        }
    }
}

impl Admission {
    /// Takes a LIST's or write's place in `namespace`'s limit; other operations need none. `Err` is the refusal.
    fn place(
        &self,
        namespace: &str,
        operation: Option<&Operation>,
    ) -> Result<Option<Place<'_>>, &'static str> {
        let (write, limit, op, busy) = match operation {
            Some(Operation::List(_)) => (false, self.limits.lists, "list", kv::LISTS_BUSY),
            Some(Operation::Write(_)) => (true, self.limits.writes, "write", kv::WRITES_BUSY),
            _ => return Ok(None),
        };
        let key = (namespace.to_owned(), write);
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let n = taken.entry(key.clone()).or_default();
        // A limit is at least 1, so a refusal leaves no empty entry.
        if *n >= limit.get() {
            self.refusals.get_or_create(&RefusalLabels { op }).inc();
            return Err(busy);
        }
        *n += 1;
        Ok(Some(Place {
            taken: &self.taken,
            key,
        }))
    }
}

pub struct Actors {
    host: ActorHost,
    admission: Admission,
    /// This host, as its claims name it.
    holder: pb::Holder,
    kv: Option<Arc<bedrock_lib::kv::DirectoryView>>,
}

impl Actors {
    pub fn new(host: ActorHost, holder: pb::Holder) -> Self {
        Self {
            host,
            holder,
            kv: None,
            admission: Admission::default(),
        }
    }

    pub fn with_kv_limits(mut self, limits: KvLimits, admin: &Admin) -> Self {
        self.admission.limits = limits;
        admin.register(
            "compute_kv_limit_refusals",
            "KV LISTs and writes refused at their namespace's limit",
            self.admission.refusals.clone(),
        );
        self
    }

    /// Enables namespace administrative lifecycle admission against the authoritative directory.
    pub fn with_kv(mut self, directory: Arc<bedrock_lib::kv::DirectoryView>) -> Self {
        self.kv = Some(directory);
        self
    }

    async fn admit_purge(
        &self,
        actor: &pb::Actor,
        request: &bedrock_lib::kv::Request,
    ) -> Result<(), Status> {
        use bedrock_lib::kv;
        let directory = self
            .kv
            .as_ref()
            .ok_or_else(|| Status::unimplemented("KV lifecycle admission is not configured"))?;
        if request.operation != Some(kv::request::Operation::Purge(true)) {
            return Err(Status::invalid_argument("invalid purge request"));
        }
        let record = directory
            .record(&actor.namespace, request.directory_min_revision)
            .await?;
        if request.tenant != record.tenant {
            return Err(Status::permission_denied(
                "namespace belongs to another tenant",
            ));
        }
        if request.purge_grant.len() != 32
            || record.purge_grant_hash.is_empty()
            || kv::purge_grant_hash(&request.purge_grant) != record.purge_grant_hash
        {
            return Err(Status::permission_denied(
                "namespace-management purge grant required",
            ));
        }
        if record.state != kv::Lifecycle::Deleting as i32
            || record.deleting_at == 0
            || record
                .deleting_at
                .saturating_add(kv::PURGE_GRACE.as_millis() as u64)
                > bedrock_lib::wall_ms()
        {
            return Err(Status::failed_precondition(
                "namespace purge grace has not elapsed",
            ));
        }
        crate::builtin::verify_kv_actor(&directory.client, actor, &record).await
    }
}

/// A failure once this host took the event, carried in the reply so no Gateway re-sends it. A volume failure or lost
/// lease is retryable by the caller; the event may have committed.
fn failed(holder: &pb::Holder, error: Error) -> pb::InvokeReply {
    let status = match error {
        Error::Redirect(_) => unreachable!("redirects are answers"),
        Error::Volume(error) => Status::unavailable(format!("volume: {error}")),
        Error::Unsupported(detail) => Status::unimplemented(detail),
        Error::Refused(detail) => Status::failed_precondition(detail),
        Error::Handler(detail) => Status::aborted(detail),
    };
    pb::InvokeReply {
        holder: Some(holder.clone()),
        code: status.code() as i32,
        message: status.message().to_owned(),
        ..Default::default()
    }
}

#[tonic::async_trait]
impl pb::actors_server::Actors for Actors {
    async fn invoke(
        &self,
        request: Request<pb::InvokeRequest>,
    ) -> Result<Response<pb::InvokeReply>, Status> {
        // Only its own cell's Gateways deliver events here.
        if let Some(caller) = Caller::of(&request) {
            caller.require(&[GATEWAY], Some(&self.holder.cell))?;
        }
        let request = request.into_inner();
        bedrock_lib::actors::validate_event(&request)?;
        let actor = request
            .actor
            .ok_or_else(|| Status::invalid_argument("missing actor"))?;
        // A KV event's operation, for admission. One that does not decode is the actor's to refuse.
        let event = (actor.kind == bedrock_lib::actors::Kind::Kv as i32
            && request.socket.is_none()
            && request.alarm_ms.is_none())
        .then(|| kv::Request::decode(request.payload.as_slice()).ok())
        .flatten();
        if let Some(kv) = &event
            && matches!(kv.operation, Some(Operation::Purge(_)))
        {
            if let Err(error) = self.admit_purge(&actor, kv).await {
                return Ok(Response::new(pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    code: error.code() as i32,
                    message: error.message().into(),
                    ..Default::default()
                }));
            }
            let reply = match self.host.delete(&actor).await {
                Ok(()) => pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    payload: bedrock_lib::kv::Reply::default().encode_to_vec(),
                    ..Default::default()
                },
                Err(Error::Redirect(holder)) => pb::InvokeReply {
                    holder: Some(holder),
                    redirect: true,
                    ..Default::default()
                },
                Err(error) => failed(&self.holder, error),
            };
            return Ok(Response::new(reply));
        }
        let operation = event.as_ref().and_then(|kv| kv.operation.as_ref());
        // Taken before the wake and event locks, and held until the event is over.
        let _place = match self.admission.place(&actor.namespace, operation) {
            Ok(place) => place,
            Err(busy) => {
                return Ok(Response::new(pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    code: tonic::Code::ResourceExhausted as i32,
                    message: busy.into(),
                    ..Default::default()
                }));
            }
        };
        // Its bytes need not stay in memory while the event waits.
        drop(event);
        let reply = match self.host.acquire(&actor).await {
            Ok(awake) => match match request.alarm_ms {
                Some(at_ms) => awake.alarm(at_ms).await.map(|()| Vec::new()),
                None => match request.socket {
                    Some(event) => awake.socket(*event).await,
                    None => awake.invoke(request.payload).await,
                },
            } {
                Ok(payload) => pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    payload,
                    ..Default::default()
                },
                Err(error) => failed(&self.holder, error),
            },
            Err(Error::Redirect(holder)) => pb::InvokeReply {
                holder: Some(holder),
                redirect: true,
                ..Default::default()
            },
            Err(error) => failed(&self.holder, error),
        };
        Ok(Response::new(reply))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/serve.rs"]
mod tests;
