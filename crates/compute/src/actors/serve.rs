//! The host's `Actors` service (#116 / S-08, `statefull/v2.md` §6 step 4): a cell Gateway delivers an event here, and
//! [`ActorHost::acquire`] serves the running actor, claims and wakes it, or names the live holder in a redirect. A purge
//! of a KV namespace or a D1 database deletes the actor instead, once its record admits that. Deleting a Durable Object
//! namespace is no event of one actor: this host closes it on its cell's volume nodes ([`volume::close`], #245).

use bedrock_lib::actors::{ActorNamespace, Error as RecordError, Kind};
use bedrock_lib::admin::Admin;
use bedrock_lib::d1;
use bedrock_lib::datasets::capabilities::GATEWAY;
use bedrock_lib::kv::{self, request::Operation};
use bedrock_lib::queue::{self, Queue};
use bedrock_lib::records::{self, Record};
use bedrock_lib::transport::{Caller, Peers};
use bedrock_lib::volume as pb;
use bedrock_lib::workflow::{self, Refusal};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prost::Message;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use tonic::{Request, Response, Status};

use super::host::ActorHost;
use super::volume;
use crate::builtin::d1::{not_found, refused_response};
use crate::runtime::Error;
use crate::sandbox::no_namespace;

/// How many LISTs one KV namespace may have at its holder, running or waiting for its event lock (#223); the next is
/// refused at once. Low, since a LIST reads the values it passes. Gets and compaction are not limited.
const LISTS: usize = 2;
/// The same for writes: ten small ones at once finish well within a caller's 5 s.
const WRITES: usize = 10;

#[derive(Debug, Clone, PartialEq, Eq, Hash, EncodeLabelSet)]
struct RefusalLabels {
    op: &'static str,
}

/// Places taken, by namespace and whether they are writes. An idle namespace has no entry.
type Taken = Mutex<BTreeMap<(String, bool), usize>>;

/// Admission of KV events to their namespace's actor.
#[derive(Default)]
struct Admission {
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
            Some(Operation::List(_)) => (false, LISTS, "list", kv::LISTS_BUSY),
            Some(Operation::Write(_)) => (true, WRITES, "write", kv::WRITES_BUSY),
            _ => return Ok(None),
        };
        let key = (namespace.to_owned(), write);
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let n = taken.entry(key.clone()).or_default();
        if *n >= limit {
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
    /// Reads the records that admit a purge, a D1 database's included.
    kv: Option<Arc<bedrock_lib::kv::DirectoryView>>,
    /// The connections and this cell's relays, to close a namespace on its volume nodes.
    volume: Option<(Arc<Peers>, Vec<String>)>,
}

impl Actors {
    pub fn new(host: ActorHost, holder: pb::Holder) -> Self {
        Self {
            host,
            holder,
            kv: None,
            volume: None,
            admission: Admission::default(),
        }
    }

    /// Exports the refusals at a KV namespace's limits.
    pub fn with_metrics(self, admin: &Admin) -> Self {
        admin.register(
            "compute_kv_limit_refusals",
            "KV LISTs and writes refused at their namespace's limit",
            self.admission.refusals.clone(),
        );
        self
    }

    /// Lets this host delete KV, D1 and cron actors, once the record read through `directory` admits it.
    pub fn with_kv(mut self, directory: Arc<bedrock_lib::kv::DirectoryView>) -> Self {
        self.kv = Some(directory);
        self
    }

    /// Lets this host close Durable Object namespaces in its cell, whose relays are `relays`.
    pub fn with_volume(mut self, peers: Arc<Peers>, relays: Vec<String>) -> Self {
        self.volume = Some((peers, relays));
        self
    }

    /// Closes `actor`'s namespace in this cell, only for its `owner` and only while its record at `revision` or later
    /// exists. Returns whether every volume node had settled.
    async fn close(&self, actor: &pb::Actor, owner: &str, revision: u64) -> Result<bool, Status> {
        let (Some(directory), Some((peers, relays))) = (&self.kv, &self.volume) else {
            return Err(Status::unimplemented(
                "closing namespaces is not configured",
            ));
        };
        let id = &actor.namespace;
        let (record, _) = ActorNamespace::read(&directory.client, id, revision)
            .await
            .map_err(|e| match e {
                RecordError::Read(code, detail) => Status::new(code, detail),
                e => Status::data_loss(e.to_string()),
            })?;
        let kind = Kind::Do as i32;
        // Another tenant's namespace, or one of another kind, answers like none.
        if actor.kind != kind || record.is_none_or(|r| r.owner != owner || r.kind != kind) {
            return Err(Status::not_found("namespace not found"));
        }
        volume::close(peers, relays, &self.holder.cell, id).await
    }

    /// The answer to a call for a deleted workflow instance, whose ID stays taken. Only its owner learns that: anyone
    /// else is told what a live instance would tell them.
    async fn gone(&self, actor: &pb::Actor, owner: &str, call: &[u8]) -> pb::InvokeReply {
        let Some(directory) = &self.kv else {
            return failed(&self.holder, no_namespace(&actor.namespace));
        };
        match ActorNamespace::read(&directory.client, &actor.namespace, 0).await {
            Ok((record, _)) if record.as_ref().is_some_and(|r| r.owner == owner) => {
                pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    payload: gone_reply(call),
                    ..Default::default()
                }
            }
            Ok(_) => failed(&self.holder, no_namespace(&actor.namespace)),
            Err(error) => refused(&self.holder, Status::unavailable(error.to_string())),
        }
    }

    /// A cron actor is destroyed only while its Worker's record says so (S-13): no schedule update can ask for it.
    async fn admit_cron_delete(
        &self,
        actor: &pb::Actor,
        request: &bedrock_lib::cron::Request,
    ) -> Result<(), Status> {
        use bedrock_lib::datasets::capabilities::QUICKSILVER;
        use bedrock_lib::deploy;
        let client = &self
            .kv
            .as_ref()
            .ok_or_else(|| Status::unimplemented("cron deletion is not configured"))?
            .client;
        let key = deploy::cron_key(&request.worker)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let found = client
            .get(
                QUICKSILVER,
                QUICKSILVER,
                deploy::NAMESPACE,
                &key,
                request.revision,
            )
            .await?;
        let deleting = format!("{}{}", deploy::DELETING, actor.id).into_bytes();
        if found.revision < request.revision || found.value != Some(deleting) {
            return Err(Status::failed_precondition(
                "the Worker's cron actor is not being deleted",
            ));
        }
        Ok(())
    }

    /// A KV actor is deleted only for its tenant, and only while its record exists at the revision management read or
    /// later.
    async fn admit_purge(
        &self,
        actor: &pb::Actor,
        request: &bedrock_lib::kv::Request,
    ) -> Result<(), Status> {
        let directory = self
            .kv
            .as_ref()
            .ok_or_else(|| Status::unimplemented("KV purges are not configured"))?;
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
        crate::builtin::verify_kv_actor(&directory.client, actor, &record).await
    }

    async fn admit_analytics_purge(
        &self,
        actor: &pb::Actor,
        owner: &str,
        revision: u64,
    ) -> Result<(), Status> {
        use bedrock_lib::actors::Topology;
        use bedrock_lib::analytics;

        let directory = self
            .kv
            .as_ref()
            .ok_or_else(|| Status::unimplemented("analytics purges are not configured"))?;
        let (record, found_rev) =
            analytics::dataset::read(&directory.client, &actor.namespace, revision).await?;
        let dataset = check_analytics_purge_record(owner, revision, found_rev, record.as_ref())?;
        let (topology, _) = Topology::read(&directory.client, &dataset.home_region, 0)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        verify_analytics_catalog_actor(actor, dataset, &topology)
    }

    async fn admit_record_purge<R: Record>(
        &self,
        actor: &pb::Actor,
        owner: &str,
        revision: u64,
    ) -> Result<(), Status> {
        let directory = self
            .kv
            .as_ref()
            .ok_or_else(|| Status::unimplemented("purges are not configured"))?;
        records::admit_purge::<R>(&directory.client, &actor.id, owner, revision).await
    }

    /// Deletes `actor` once `admitted`, answering `payload`, or names the live holder that must do it.
    async fn purge(
        &self,
        actor: &pb::Actor,
        admitted: Result<(), Status>,
        payload: Vec<u8>,
    ) -> pb::InvokeReply {
        if let Err(error) = admitted {
            return refused(&self.holder, error);
        }
        match self.host.delete(actor).await {
            Ok(()) => pb::InvokeReply {
                holder: Some(self.holder.clone()),
                payload,
                ..Default::default()
            },
            Err(Error::Redirect(holder)) => pb::InvokeReply {
                holder: Some(holder),
                redirect: true,
                ..Default::default()
            },
            Err(error) => failed(&self.holder, error),
        }
    }
}

fn check_analytics_purge_record<'a>(
    owner: &str,
    revision: u64,
    found_rev: u64,
    record: Option<&'a bedrock_lib::analytics::AnalyticsDataset>,
) -> Result<&'a bedrock_lib::analytics::AnalyticsDataset, Status> {
    use bedrock_lib::analytics::DatasetState;

    if found_rev < revision {
        return Err(Status::failed_precondition(
            "analytics dataset record is behind requested revision",
        ));
    }
    let Some(dataset) = record else {
        return Err(Status::not_found("analytics dataset not found"));
    };
    if dataset.tenant != owner {
        return Err(Status::permission_denied(
            "analytics dataset belongs to another tenant",
        ));
    }
    if dataset.dataset_state()? != DatasetState::Deleting {
        return Err(Status::failed_precondition(
            "analytics dataset is not deleting",
        ));
    }
    Ok(dataset)
}

/// Verifies that `actor` is a valid canonical `analytics_catalog` actor for `dataset` in `dataset.home_region`.
///
/// For `CatalogSharding::Monthly`, this checks region, actor ID format, and that `actor.id != actor.namespace`;
/// exact monthly hash-name verification awaits adding `optional string month` to `PurgeDatasetRequest`.
fn verify_analytics_catalog_actor(
    actor: &pb::Actor,
    dataset: &bedrock_lib::analytics::AnalyticsDataset,
    topology: &bedrock_lib::actors::Topology,
) -> Result<(), Status> {
    use bedrock_lib::actors::ActorId;
    use bedrock_lib::analytics::CatalogSharding;

    if actor.kind != Kind::AnalyticsCatalog as i32 {
        return Err(Status::invalid_argument(
            "actor is not an analytics catalog",
        ));
    }
    let regions = BTreeMap::from([(dataset.home_region.clone(), topology.clone())]);
    let dataset_id = ActorId::parse(&regions, &actor.namespace)
        .map_err(|e| Status::permission_denied(format!("invalid analytics dataset actor: {e}")))?;
    if dataset_id.region() != dataset.home_region {
        return Err(Status::permission_denied(
            "analytics dataset region mismatch",
        ));
    }
    match dataset.sharding()? {
        CatalogSharding::Single => {
            if actor.id != actor.namespace {
                return Err(Status::permission_denied(
                    "noncanonical single-shard analytics catalog actor ID",
                ));
            }
        }
        CatalogSharding::Monthly => {
            if actor.id == actor.namespace {
                return Err(Status::permission_denied(
                    "monthly analytics catalog actor ID must not equal dataset ID",
                ));
            }
            let shard_id = ActorId::parse(&regions, &actor.id).map_err(|e| {
                Status::permission_denied(format!(
                    "invalid monthly analytics catalog actor ID: {e}"
                ))
            })?;
            if shard_id.region() != dataset.home_region {
                return Err(Status::permission_denied(
                    "monthly analytics catalog actor region mismatch",
                ));
            }
        }
    }
    Ok(())
}

/// A failure once this host took the event, carried in the reply so no Gateway re-sends it. A volume failure or lost
/// lease is retryable by the caller; the event may have committed.
fn failed(holder: &pb::Holder, error: Error) -> pb::InvokeReply {
    let status = match error {
        Error::Redirect(_) => unreachable!("redirects are answers"),
        Error::Volume(volume::Error::Rpc(status))
            if matches!(
                status.code(),
                tonic::Code::DataLoss
                    | tonic::Code::PermissionDenied
                    | tonic::Code::InvalidArgument
                    | tonic::Code::NotFound
            ) =>
        {
            status
        }
        Error::Volume(error) => Status::unavailable(format!("volume: {error}")),
        Error::Unsupported(detail) => Status::unimplemented(detail),
        Error::Refused(detail) => Status::failed_precondition(detail),
        Error::Start(detail) | Error::Handler(detail) => Status::aborted(detail),
        Error::Limit(limit) => Status::new(limit.code(), limit.message()),
    };
    refused(holder, status)
}

fn refused(holder: &pb::Holder, status: Status) -> pb::InvokeReply {
    pb::InvokeReply {
        holder: Some(holder.clone()),
        code: status.code() as i32,
        message: status.message().to_owned(),
        ..Default::default()
    }
}

/// The answer to the call `payload` for an instance that is deleted: its ID stays taken.
fn gone_reply(payload: &[u8]) -> Vec<u8> {
    let (code, message) = match serde_json::from_slice(payload) {
        Ok(workflow::Request::Create { id, .. }) => (
            Refusal::Exists,
            format!("(instance.already_exists) the workflow instance {id} already exists"),
        ),
        _ => (
            Refusal::Missing,
            "the workflow instance does not exist".into(),
        ),
    };
    pb::HttpResponse {
        status: 200,
        body: serde_json::to_vec(&workflow::Reply::Refused { code, message })
            .expect("a reply is JSON"),
        ..Default::default()
    }
    .encode_to_vec()
}

impl Actors {
    async fn run(
        &self,
        request: Request<pb::InvokeRequest>,
    ) -> Result<Response<pb::InvokeReply>, Status> {
        // Only its own cell's Gateways deliver events here.
        if let Some(caller) = Caller::of(&request) {
            caller.require(&[GATEWAY], Some(&self.holder.cell))?;
        }
        let mut request = request.into_inner();
        bedrock_lib::actors::validate_event(&request)?;
        let actor = request
            .actor
            .take()
            .ok_or_else(|| Status::invalid_argument("missing actor"))?;
        tracing::debug!(namespace = %actor.namespace, id = %actor.id, "running an actor event");
        if let Some(revision) = request.close {
            let reply = match self.close(&actor, &request.owner, revision).await {
                Ok(settled) => pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    payload: pb::CloseReply { settled }.encode_to_vec(),
                    ..Default::default()
                },
                Err(error) => refused(&self.holder, error),
            };
            return Ok(Response::new(reply));
        }
        if actor == d1::actor(&actor.id)
            && let Some(revision) = d1::purge_of(&request.payload)
        {
            let admitted = self
                .admit_record_purge::<d1::Database>(&actor, &request.owner, revision)
                .await;
            let done = pb::HttpResponse {
                status: 200,
                ..Default::default()
            };
            let reply = self.purge(&actor, admitted, done.encode_to_vec()).await;
            return Ok(Response::new(reply));
        }
        if actor == queue::actor(&actor.id)
            && request.socket.is_none()
            && request.alarm_ms.is_none()
            && let Some(revision) = queue::purge_of(&request.payload)
        {
            let admitted = self
                .admit_record_purge::<Queue>(&actor, &request.owner, revision)
                .await;
            let reply = self.purge(&actor, admitted, Vec::new()).await;
            return Ok(Response::new(reply));
        }
        // A KV event's operation, for admission. One that does not decode is the actor's to refuse.
        let event = (actor.kind == Kind::Kv as i32
            && request.socket.is_none()
            && request.alarm_ms.is_none())
        .then(|| kv::Request::decode(request.payload.as_slice()).ok())
        .flatten();
        if let Some(kv) = &event
            && matches!(kv.operation, Some(Operation::Purge(_)))
        {
            let admitted = self.admit_purge(&actor, kv).await;
            let payload = bedrock_lib::kv::Reply::default().encode_to_vec();
            return Ok(Response::new(self.purge(&actor, admitted, payload).await));
        }
        let mut min_revision = event.as_ref().map_or(0, |kv| kv.directory_min_revision);
        if actor.kind == bedrock_lib::actors::Kind::Cron as i32
            && request.socket.is_none()
            && request.alarm_ms.is_none()
            && let Ok(cron) = bedrock_lib::cron::Request::decode(request.payload.as_slice())
        {
            if cron.delete {
                let admitted = self.admit_cron_delete(&actor, &cron).await;
                return Ok(Response::new(
                    self.purge(&actor, admitted, Vec::new()).await,
                ));
            }
            min_revision = cron.revision;
        } else if actor.kind == Kind::WorkflowIndex as i32
            && request.socket.is_none()
            && request.alarm_ms.is_none()
            && let Ok(idx) =
                bedrock_lib::workflow::index::Request::decode(request.payload.as_slice())
        {
            min_revision = idx.revision;
        } else if actor.kind == Kind::AnalyticsCatalog as i32
            && request.socket.is_none()
            && request.alarm_ms.is_none()
            && let Ok(cat) =
                bedrock_lib::analytics::pb::CatalogRequest::decode(request.payload.as_slice())
            && let Some(bedrock_lib::analytics::pb::catalog_request::Op::PurgeDataset(purge)) =
                cat.op
        {
            let admitted = self
                .admit_analytics_purge(&actor, &request.owner, purge.revision)
                .await;
            let payload = bedrock_lib::analytics::pb::CatalogResponse {
                op: Some(
                    bedrock_lib::analytics::pb::catalog_response::Op::PurgeDataset(
                        bedrock_lib::analytics::pb::PurgeDatasetResponse {},
                    ),
                ),
            }
            .encode_to_vec();
            return Ok(Response::new(self.purge(&actor, admitted, payload).await));
        }
        let operation = event.as_ref().and_then(|kv| kv.operation.as_ref());
        // Taken before the wake and event locks, and held until the event is over.
        let _place = match self.admission.place(&actor.namespace, operation) {
            Ok(place) => place,
            Err(busy) => {
                let busy = Status::resource_exhausted(busy);
                return Ok(Response::new(refused(&self.holder, busy)));
            }
        };
        // Its bytes need not stay in memory while the event waits.
        drop(event);
        let reply = match self.host.acquire_at(&actor, min_revision).await {
            Ok(awake) => match match request.alarm_ms {
                Some(at_ms) => awake.alarm(at_ms).await.map(|()| Vec::new()),
                None => match request.socket.take() {
                    Some(event) => awake.socket(*event).await,
                    None => awake.request(request).await,
                },
            } {
                Ok(payload) => pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    payload,
                    ..Default::default()
                },
                // Released before the event ran.
                Err(Error::Redirect(holder)) => pb::InvokeReply {
                    holder: Some(holder),
                    redirect: true,
                    ..Default::default()
                },
                Err(error) => failed(&self.holder, error),
            },
            Err(Error::Redirect(holder)) => pb::InvokeReply {
                holder: Some(holder),
                redirect: true,
                ..Default::default()
            },
            // A purged namespace's, database's or queue's actor. Its record may remain, or still be in a replica that lags.
            Err(Error::Volume(volume::Error::Deleted)) if actor.kind == Kind::Kv as i32 => {
                refused(&self.holder, Status::not_found("namespace not found"))
            }
            Err(Error::Volume(volume::Error::Deleted)) if actor.kind == Kind::Queue as i32 => {
                refused(&self.holder, Status::not_found("queue not found"))
            }
            Err(Error::Volume(volume::Error::Deleted))
                if actor.kind == Kind::AnalyticsCatalog as i32 =>
            {
                refused(
                    &self.holder,
                    Status::not_found("analytics dataset not found"),
                )
            }
            Err(Error::Volume(volume::Error::Deleted)) if actor.kind == Kind::D1 as i32 => {
                pb::InvokeReply {
                    holder: Some(self.holder.clone()),
                    payload: refused_response(not_found()).encode_to_vec(),
                    ..Default::default()
                }
            }
            // A workflow instance is deleted only at the end of its retention (#294). Its alarm still firing means that
            // delete was interrupted: slots without the tombstone go on waking it, so finish it.
            Err(Error::Volume(volume::Error::Deleted))
                if actor.kind == Kind::Workflow as i32 && request.alarm_ms.is_some() =>
            {
                self.purge(&actor, Ok(()), Vec::new()).await
            }
            Err(Error::Volume(volume::Error::Deleted))
                if actor.kind == Kind::Workflow as i32 && request.rpc == workflow::RPC =>
            {
                self.gone(&actor, &request.owner, &request.payload).await
            }
            // A deleted namespace's object (#245), as when the record is gone.
            Err(Error::Volume(volume::Error::Deleted)) if actor.kind == Kind::Do as i32 => {
                failed(&self.holder, no_namespace(&actor.namespace))
            }
            Err(error) => failed(&self.holder, error),
        };
        Ok(Response::new(reply))
    }
}

#[tonic::async_trait]
impl pb::actors_server::Actors for Actors {
    async fn invoke(
        &self,
        request: Request<pb::InvokeRequest>,
    ) -> Result<Response<pb::InvokeReply>, Status> {
        let ray = request.get_ref().ray.clone();
        bedrock_lib::ray::scope(ray, self.run(request)).await
    }
}

#[cfg(test)]
#[path = "../../tests/unit/serve.rs"]
mod tests;
