//! Deployments and the deploy control plane (#97 / B-50, `feature-drafts.md` §4 decision 17).
//!
//! A deployment is one immutable revision of a Worker: an optional Worker bundle, an optional asset set (path rows in the
//! CDN's `deployments` namespace) and a routing config. Its records live in Quicksilver's `deployments` namespace:
//!
//! | Key | Value |
//! |---|---|
//! | `deployment/{deployment_id}` | [`Deployment`] |
//! | `worker/{worker_id}/active` | the active `deployment_id` |
//! | `worker/{worker_id}/secrets/{version}` | [`WorkerSecretsBundle`] |
//! | `host/{hostname}` | the `worker_id` a custom hostname serves (#98 / B-51) |
//! | `worker/{worker_id}/cron` | the ID of the Worker's cron actor (S-13), `arming/{id}` before its first activation, `deleting/{id}` while the Worker is deleted |
//!
//! A record is [`State::Pending`] while its files may be publishing, [`State::Live`] once they all are, and
//! [`State::Deleted`] before any of them is released. [`Deployer::deploy`] writes it pending, publishes to the CDN
//! (B-33), optionally waits for readiness (B-45), then makes it live and, when asked, activates it. Delete marks it deleted,
//! refused while it is active, then releases its CDN keys. Deleted is final: the ID is never deployed again, so no
//! release can run under a later deploy. Only a live record is served or activated, so the active pointer only names
//! a deployment whose rows and ref keys exist. `docs/spec/deploy.tla` checks this protocol. A live deployment that is not
//! active is served only as a preview, at its ID's own address, while the active one has [`Deployment::preview_urls`] (#301).
//! Every Quicksilver change is a transaction: it reads its keys at one revision of the namespace and commits them only
//! while the namespace is still at that revision (`If-Match`), also when it changes nothing or refuses, so no outcome
//! rests on an owner that was behind. Every step is keyed by `deployment_id` and converges when rerun after a failure
//! or a kill. A publish still landing after its caller gave up only adds rows; deleting again releases them.
//!
//! An activation, a rollback included, first has a Compute host of the caller's cell start the deployment's Worker,
//! without a request (#303). One that cannot start is refused with the runtime's error ([`Error::Invalid`]), and the
//! active deployment stays; without a host that can tell, the activation is [`Error::Unavailable`]. The first host that
//! can tell decides, for every cell: a compatibility date that only another host's older runtime refuses is not caught.
//! A deployment that was refused stays live, not active, until it is deleted.
//!
//! A Worker's cron actor (S-13, #121) reads its schedules from the active deployment, when asked and at least every
//! [`cron::RECHECK`]. The first activation with schedules records a new actor as `arming`, waits until it has set its
//! alarm, and only then activates, so the schedules follow even when the caller stops there. Later activations only ask
//! it to read now, and succeed without its answer. `docs/spec/cron.tla` checks this protocol.

use std::pin::Pin;
use std::time::Duration;

use prost::Message;
use tonic::Status;

use crate::actors::{ActorId, Topology};
use crate::cdn::{self, Changes, Error, File, Hash, Publisher, retry};
use crate::client::{Client, Found, Location, TIMEOUT};
use crate::cron;
use crate::datasets::capabilities::{COMPUTE, QUICKSILVER};
use crate::replication::writer::encoded_change_len;
use crate::transport::Class;

/// Quicksilver's namespace for deployment records. Deploys conflict only with each other, not with other metadata.
pub const NAMESPACE: &str = "deployments";
/// The CDN retention namespace of every deployment's artifacts (decision 17).
pub const ASSETS: &str = "deployments";

/// What a request for a path without an asset gets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Missing {
    NotFound = 0,
    /// The asset at [`Deployment::fallback`], such as an SPA's `index.html` or a 404 page.
    Fallback = 1,
    /// The Worker.
    Worker = 2,
}

/// Where a deployment is in its lifetime. An unset state is pending, so a record is never live by default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum State {
    /// Its files may be publishing.
    Pending = 0,
    /// Its files are published; it may be served and activated.
    Live = 1,
    /// Its files may be releasing. Final.
    Deleted = 2,
}

/// The value at `deployment/{deployment_id}`.
#[derive(Clone, PartialEq, Message)]
pub struct Deployment {
    #[prost(string, tag = "1")]
    pub worker_id: String,
    /// The Worker bundle's SHA-256; empty for a deployment of assets only. Filled in by [`Deployer::deploy`].
    #[prost(bytes = "vec", tag = "2")]
    pub bundle: Vec<u8>,
    /// The CDN revision from which every path row is readable: reads pass it as their minimum. Filled in by
    /// [`Deployer::deploy`].
    #[prost(uint64, tag = "3")]
    pub cdn_revision: u64,
    /// Route patterns that run the Worker before any asset.
    #[prost(string, repeated, tag = "4")]
    pub worker_first: Vec<String>,
    #[prost(enumeration = "Missing", tag = "5")]
    pub missing: i32,
    /// The asset path served when `missing` is [`Missing::Fallback`].
    #[prost(string, tag = "6")]
    pub fallback: String,
    /// An encoded [`Settings`] (#118 / S-10); empty is no bindings and no vars.
    #[prost(bytes = "vec", tag = "7")]
    pub settings: Vec<u8>,
    /// Set by [`Deployer`].
    #[prost(enumeration = "State", tag = "8")]
    pub state: i32,
    /// The SHA-256 of the asset set (each path, content type and SHA-256), so a reused ID with other assets is
    /// refused. Filled in by [`Deployer::deploy`].
    #[prost(bytes = "vec", tag = "9")]
    pub assets: Vec<u8>,
    /// The tenant the Worker runs for (#119 / S-11), needed for a Durable Object, D1 or KV binding, which reaches only
    /// this tenant's namespaces and databases, and for a Worker whose Durable Objects run (#206). The publisher sets it from the caller it authenticated, never from the caller's settings.
    #[prost(string, tag = "10")]
    pub owner: String,
    /// While this deployment is active, anyone may open each live deployment of its Worker and owner by ID at a Gateway
    /// (#301). It goes with the active pointer, so a rollback brings back the earlier deployment's setting.
    #[prost(bool, tag = "11")]
    pub preview_urls: bool,
}

/// A Worker's runtime settings (#118 / S-10): what its `env` holds. Bindings are checked by the host, outside the
/// sandbox (decision 15).
#[derive(Clone, PartialEq, Message)]
pub struct Settings {
    #[prost(message, repeated, tag = "1")]
    pub bindings: Vec<Binding>,
    /// Plain-text `env` vars.
    #[prost(btree_map = "string, string", tag = "2")]
    pub vars: std::collections::BTreeMap<String, String>,
    /// workerd's compatibility date, `YYYY-MM-DD`; empty takes the sandbox's default.
    #[prost(string, tag = "3")]
    pub compatibility_date: String,
    /// Cron Triggers (S-13): when the Worker's `scheduled()` runs.
    #[prost(string, repeated, tag = "4")]
    pub crons: Vec<String>,
    /// The region of the Worker's cron actor, needed with `crons` and fixed while the actor exists.
    #[prost(string, tag = "5")]
    pub cron_region: String,
    /// The bundle's resource limits (S-26); unset fields take the defaults.
    #[prost(message, optional, tag = "6")]
    pub limits: Option<Limits>,
    /// Version of the Worker's encrypted secret bundle at `worker/{worker_id}/secrets/{version}`; 0 means no secrets.
    #[prost(uint64, tag = "7")]
    pub secrets_version: u64,
    /// Optional explicit allowlist of regions where this Worker may run; empty imposes no extra allowlist.
    #[prost(string, repeated, tag = "8")]
    pub allowed_regions: Vec<String>,
}

/// Plaintext Worker `env` secrets map, serialized only inside an AEAD envelope.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct SecretMap {
    #[prost(btree_map = "string, string", tag = "1")]
    pub entries: std::collections::BTreeMap<String, String>,
}

/// Encrypted Worker secrets bundle stored in `quicksilver/deployments` at `worker/{worker_id}/secrets/{version}`.
///
/// Never stores plaintext secret values or a plaintext DEK.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct WorkerSecretsBundle {
    #[prost(string, tag = "1")]
    pub tenant_id: String,
    #[prost(string, tag = "2")]
    pub worker_id: String,
    #[prost(uint64, tag = "3")]
    pub version: u64,
    #[prost(bytes = "vec", tag = "4")]
    pub ciphertext: Vec<u8>,
    #[prost(btree_map = "string, bytes", tag = "5")]
    pub wrapped_deks: std::collections::BTreeMap<String, Vec<u8>>,
    #[prost(btree_map = "string, string", tag = "6")]
    pub kek_refs: std::collections::BTreeMap<String, String>,
    #[prost(string, tag = "7")]
    pub home_region: String,
    #[prost(bool, tag = "8")]
    pub pinned: bool,
    #[prost(uint64, tag = "9")]
    pub created_at_ms: u64,
}

impl WorkerSecretsBundle {
    /// Validates structural invariants of a stored [`WorkerSecretsBundle`].
    pub fn validate(&self) -> Result<(), Status> {
        if self.tenant_id.is_empty() {
            return Err(Status::data_loss(
                "secret bundle tenant_id must not be empty",
            ));
        }
        if self.worker_id.is_empty() {
            return Err(Status::data_loss(
                "secret bundle worker_id must not be empty",
            ));
        }
        if self.home_region.is_empty() {
            return Err(Status::data_loss(
                "secret bundle home_region must not be empty",
            ));
        }
        if self.version == 0 {
            return Err(Status::data_loss("secret bundle version must be >= 1"));
        }
        if self.ciphertext.is_empty() {
            return Err(Status::data_loss(
                "secret bundle ciphertext must not be empty",
            ));
        }
        if self.wrapped_deks.is_empty() {
            return Err(Status::data_loss(
                "secret bundle wrapped_deks must not be empty",
            ));
        }
        if self.wrapped_deks.len() != self.kek_refs.len() {
            return Err(Status::data_loss(
                "secret bundle wrapped_deks and kek_refs keys must match",
            ));
        }
        for (region, wrapped) in &self.wrapped_deks {
            if region.is_empty() {
                return Err(Status::data_loss("secret bundle region must not be empty"));
            }
            if wrapped.is_empty() {
                return Err(Status::data_loss(format!(
                    "secret bundle wrapped_dek for region {region} must not be empty"
                )));
            }
            let Some(kek_ref) = self.kek_refs.get(region) else {
                return Err(Status::data_loss(format!(
                    "secret bundle missing kek_ref for region {region}"
                )));
            };
            if kek_ref.is_empty() {
                return Err(Status::data_loss(format!(
                    "secret bundle kek_ref for region {region} must not be empty"
                )));
            }
        }
        Ok(())
    }
}

/// A bundle's limits, 0 meaning the default.
#[derive(Clone, Copy, PartialEq, Eq, Message)]
pub struct Limits {
    /// How long one event may run, `waitUntil` included. Cron runs are bounded by [`cron::RUN_LIMIT`] too, and an
    /// alarm handler has [`ALARM_WALL`] instead.
    #[prost(uint32, tag = "1")]
    pub wall_ms: u32,
    /// How long the bundle's process may run code without going idle or answering its host: one event that never yields,
    /// or events whose code is ready at once, together.
    #[prost(uint32, tag = "2")]
    pub cpu_stall_ms: u32,
    /// The resident memory of the Worker's process on one host, in MiB.
    #[prost(uint32, tag = "3")]
    pub memory_mb: u32,
}

const WALL_MS: u32 = 30_000;
pub const MAX_WALL_MS: u32 = 55_000;
const CPU_STALL_MS: (u32, u32, u32) = (50, 10_000, 30_000);
const MEMORY_MB: (u32, u32, u32) = (64, 256, 1024);
/// An alarm handler's wall-time limit.
pub const ALARM_WALL: Duration = Duration::from_secs(15 * 60);

impl Limits {
    pub fn wall(self) -> Duration {
        Duration::from_millis(or(self.wall_ms, WALL_MS).into())
    }

    pub fn cpu_stall(self) -> Duration {
        Duration::from_millis(or(self.cpu_stall_ms, CPU_STALL_MS.1).into())
    }

    pub fn memory_mb(self) -> u32 {
        or(self.memory_mb, MEMORY_MB.1)
    }

    fn validate(self) -> Result<(), Status> {
        let within =
            |value: u32, (min, max): (u32, u32)| value == 0 || (min..=max).contains(&value);
        if !within(self.wall_ms, (1, MAX_WALL_MS))
            || !within(self.cpu_stall_ms, (CPU_STALL_MS.0, CPU_STALL_MS.2))
            || !within(self.memory_mb, (MEMORY_MB.0, MEMORY_MB.2))
        {
            return Err(Status::data_loss(format!(
                "limits out of range: wall 1 to {MAX_WALL_MS} ms, CPU stall {} to {} ms, memory {} to {} MiB",
                CPU_STALL_MS.0, CPU_STALL_MS.2, MEMORY_MB.0, MEMORY_MB.2
            )));
        }
        Ok(())
    }
}

/// An unset (0) limit's default; [`Deployment::settings`] checks the range of a set one.
fn or(set: u32, default: u32) -> u32 {
    if set == 0 { default } else { set }
}

/// A limit that stopped an event. Its code and message are what the caller gets, and it is never re-sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Limit {
    Cpu,
    Wall,
    Memory,
}

impl Limit {
    pub fn message(self) -> &'static str {
        match self {
            Self::Cpu => "exceeded the CPU time limit",
            Self::Wall => "exceeded the wall-time limit",
            Self::Memory => "exceeded the memory limit",
        }
    }

    pub fn code(self) -> tonic::Code {
        match self {
            Self::Cpu | Self::Memory => tonic::Code::ResourceExhausted,
            Self::Wall => tonic::Code::DeadlineExceeded,
        }
    }

    /// The limit a reply's code and message name.
    pub fn of(code: i32, message: &str) -> Option<Self> {
        [Self::Cpu, Self::Wall, Self::Memory]
            .into_iter()
            .find(|limit| limit.code() as i32 == code && limit.message() == message)
    }
}

/// An `env` binding: a Durable Object namespace, a D1 database, a KV namespace, a workflow or the deployment's assets.
#[derive(Clone, PartialEq, Message)]
pub struct Binding {
    #[prost(string, tag = "1")]
    pub name: String,
    /// The actor namespace (`actor_ns/{id}`) of a Durable Object binding.
    #[prost(string, tag = "2")]
    pub durable_object: String,
    /// The region the binding's `idFromName` and `newUniqueId` IDs, or its workflow instances, are in.
    #[prost(string, tag = "3")]
    pub region: String,
    /// The bare database ID of a D1 binding (#119 / S-11), whose record is at `d1/{id}` in Quicksilver.
    #[prost(string, tag = "4")]
    pub d1: String,
    /// The `ASSETS` binding (#188 / S-21): the deployment's own path rows and artifacts.
    #[prost(bool, tag = "5")]
    pub assets: bool,
    /// The namespace ID of a KV binding (#191 / S-24), whose record is at `kv/namespaces/{id}` in Quicksilver.
    #[prost(string, tag = "6")]
    pub kv: String,
    /// The queue ID of a producer binding (S-12, #120), whose record is at `queue/{id}` in Quicksilver.
    #[prost(string, tag = "7")]
    pub queue: String,
    /// The actor namespace (`actor_ns/{id}`) of a workflow binding (#122 / S-14).
    #[prost(string, tag = "8")]
    pub workflow: String,
}

impl Binding {
    /// What the binding names that belongs to a tenant: at most one is set.
    fn targets(&self) -> impl Iterator<Item = &String> {
        [
            &self.durable_object,
            &self.d1,
            &self.kv,
            &self.queue,
            &self.workflow,
        ]
        .into_iter()
        .filter(|target| !target.is_empty())
    }
}

impl Deployment {
    /// The decoded [`Settings`]: a compatibility date that is empty or `YYYY-MM-DD`, binding names used once, and
    /// every binding naming at most one target, with an owner for any but the assets.
    pub fn settings(&self) -> Result<Settings, Status> {
        let settings = Settings::decode(self.settings.as_slice())
            .map_err(|e| Status::data_loss(e.to_string()))?;
        // The sandbox writes the date into its own config.
        if !settings.compatibility_date.is_empty() && !is_date(&settings.compatibility_date) {
            return Err(Status::data_loss(
                "the compatibility date is not YYYY-MM-DD",
            ));
        }
        if settings.crons.len() > cron::MAX_CRONS {
            return Err(Status::data_loss("too many cron schedules"));
        }
        if !settings.crons.is_empty() && settings.cron_region.is_empty() {
            return Err(Status::data_loss("cron schedules need a cron region"));
        }
        for expression in &settings.crons {
            cron::next_after(expression, 0).map_err(Status::data_loss)?;
        }
        settings.limits.unwrap_or_default().validate()?;
        let mut names = std::collections::BTreeSet::new();
        if let Some(b) = settings.bindings.iter().find(|b| !names.insert(&b.name)) {
            return Err(Status::data_loss(format!(
                "binding {} is named twice",
                b.name
            )));
        }
        if self.owner.is_empty()
            && settings
                .bindings
                .iter()
                .any(|b| b.targets().next().is_some())
        {
            return Err(Status::data_loss(
                "a Durable Object, D1, KV, queue or workflow binding needs the deployment's owner",
            ));
        }
        if settings.secrets_version > 0 && self.owner.is_empty() {
            return Err(Status::data_loss(
                "Worker secrets need the deployment's owner",
            ));
        }
        if !settings.crons.is_empty() && self.owner.is_empty() {
            return Err(Status::data_loss(
                "Cron Triggers need the deployment's owner",
            ));
        }
        let mut regions = std::collections::BTreeSet::new();
        for region in &settings.allowed_regions {
            if region.is_empty() {
                return Err(Status::data_loss(
                    "allowed_regions must not contain an empty region",
                ));
            }
            if !regions.insert(region) {
                return Err(Status::data_loss(format!(
                    "allowed region {region} is named twice"
                )));
            }
        }
        if !settings.crons.is_empty()
            && !regions.is_empty()
            && !regions.contains(&settings.cron_region)
        {
            return Err(Status::data_loss(format!(
                "cron region {} is not in allowed_regions",
                settings.cron_region
            )));
        }
        let targets = |b: &Binding| b.targets().count() + usize::from(b.assets);
        match settings.bindings.iter().find(|b| targets(b) > 1) {
            Some(b) => Err(Status::data_loss(format!(
                "binding {} names more than one target",
                b.name
            ))),
            None => Ok(settings),
        }
    }

    /// The asset path served for a path with no asset, when `missing` is [`Missing::Fallback`].
    pub fn fallback_path(&self) -> Option<&str> {
        (self.missing == Missing::Fallback as i32).then_some(&self.fallback)
    }

    pub fn bundle(&self) -> Option<Hash> {
        Some(Hash(self.bundle.as_slice().try_into().ok()?))
    }

    /// The record without what [`Deployer`] fills in, to compare a rerun with what an earlier run stored.
    fn requested(&self) -> Self {
        Deployment {
            cdn_revision: 0,
            state: 0,
            ..self.clone()
        }
    }

    fn is(&self, state: State) -> bool {
        self.state == state as i32
    }
}

/// A request path percent-decoded once; an escape that is not one stays as written. `None` when it is not UTF-8.
pub fn decode_path(path: &str) -> Option<String> {
    percent_encoding::percent_decode_str(path)
        .decode_utf8()
        .ok()
        .map(Into::into)
}

/// The path row a decoded request path is served from: without its leading `/`, and a directory's `index.html`.
pub fn asset_path(path: &str) -> String {
    let path = path.strip_prefix('/').unwrap_or(path);
    if path.is_empty() || path.ends_with('/') {
        format!("{path}index.html")
    } else {
        path.to_owned()
    }
}

/// Whether `date` is `YYYY-MM-DD`: ten ASCII digits and dashes, and nothing else.
pub fn is_date(date: &str) -> bool {
    date.len() == 10
        && date.bytes().enumerate().all(|(i, b)| match i {
            4 | 7 => b == b'-',
            _ => b.is_ascii_digit(),
        })
}

/// Whether `label` has the form of a [`crate::uuid`]: 32 lowercase hex digits. Below a Gateway's deployments domain such a
/// label names a deployment, not a Worker (#301).
pub fn is_id(label: &str) -> bool {
    label.len() == 32
        && label
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// `deployment/{deployment_id}`.
pub fn deployment_key(deployment_id: &str) -> Result<Vec<u8>, Error> {
    id("deployment", deployment_id)?;
    if cdn::is_compiled_id(deployment_id) {
        return Err(Error::Invalid(format!(
            "deployment ID {deployment_id} is reserved for compiled Worker output"
        )));
    }
    Ok(format!("deployment/{deployment_id}").into_bytes())
}

/// `worker/{worker_id}/active`.
pub fn active_key(worker_id: &str) -> Result<Vec<u8>, Error> {
    id("worker", worker_id)?;
    Ok(format!("worker/{worker_id}/active").into_bytes())
}

/// `worker/{worker_id}/secrets/{version}`.
pub fn secrets_key(worker_id: &str, version: u64) -> Result<Vec<u8>, Error> {
    id("worker", worker_id)?;
    if version == 0 {
        return Err(Error::Invalid("secret version must be >= 1".into()));
    }
    Ok(format!("worker/{worker_id}/secrets/{version}").into_bytes())
}

/// Prefix matching all versioned secret bundles for `worker_id`.
pub fn secrets_prefix(worker_id: &str) -> Result<Vec<u8>, Error> {
    id("worker", worker_id)?;
    Ok(format!("worker/{worker_id}/secrets/").into_bytes())
}

/// `worker/{worker_id}/cron`.
pub fn cron_key(worker_id: &str) -> Result<Vec<u8>, Error> {
    id("worker", worker_id)?;
    Ok(format!("worker/{worker_id}/cron").into_bytes())
}

/// `cron/{actor_id}`: stores the owning tenant ID for a Worker's cron actor.
pub fn cron_owner_key(actor_id: &str) -> Result<Vec<u8>, Error> {
    id("cron", actor_id)?;
    Ok(format!("cron/{actor_id}").into_bytes())
}

/// Before the actor ID in `worker/{worker_id}/cron` while the Worker is being deleted.
pub const DELETING: &str = "deleting/";

/// Before the actor ID while no activation has seen the actor set its alarm.
pub const ARMING: &str = "arming/";

/// What an activation needs of the Worker's cron actor.
#[derive(Debug, PartialEq)]
enum CronActor {
    /// Nothing: no schedules, and no actor that may hold some.
    Unneeded,
    /// To see an actor set its alarm, before it can commit: the one the marker names as `arming`, or a new one.
    Unarmed(Option<String>),
    /// To ask `id` to read, and to drop its `arming` prefix when the marker still has one.
    Armed { id: String, arming: bool },
}

/// What an activation with `settings` needs, given the stored marker. `armed` is the actor this activation saw set its
/// alarm.
fn cron_actor(
    marker: Option<&[u8]>,
    settings: &Settings,
    armed: Option<&str>,
) -> Result<CronActor, Error> {
    let scheduled = !settings.crons.is_empty();
    let Some(marker) = marker else {
        return Ok(if scheduled {
            CronActor::Unarmed(None)
        } else {
            CronActor::Unneeded
        });
    };
    let marker = std::str::from_utf8(marker).map_err(|e| Error::Unavailable(e.to_string()))?;
    if marker.starts_with(DELETING) {
        return Err(Error::Invalid(
            "the Worker is being deleted; finish deleting it first".into(),
        ));
    }
    let (id, arming) = match marker.strip_prefix(ARMING) {
        Some(id) => (id, true),
        None => (marker, false),
    };
    if !scheduled && arming {
        return Ok(CronActor::Unneeded);
    }
    if scheduled && id.rsplit_once('_').map(|(region, _)| region) != Some(&settings.cron_region) {
        return Err(Error::Invalid(format!(
            "the Worker's cron actor is not in region {}",
            settings.cron_region
        )));
    }
    if arming && armed != Some(id) {
        return Ok(CronActor::Unarmed(Some(id.to_owned())));
    }
    Ok(CronActor::Armed {
        id: id.to_owned(),
        arming,
    })
}

/// `host/{hostname}`. A hostname is canonical, as the Gateway looks it up: lowercase, without a port or a trailing dot.
pub fn host_key(hostname: &str) -> Result<Vec<u8>, Error> {
    id("host", hostname)?;
    if hostname
        .bytes()
        .any(|b| b.is_ascii_uppercase() || b == b':')
        || hostname.ends_with('.')
    {
        return Err(Error::Invalid(
            "hostname is not lowercase, or has a port or a trailing dot".into(),
        ));
    }
    Ok(format!("host/{hostname}").into_bytes())
}

fn id(kind: &str, id: &str) -> Result<(), Error> {
    if id.is_empty() || id.contains('/') {
        return Err(Error::Invalid(format!(
            "{kind} ID is empty or contains '/'"
        )));
    }
    Ok(())
}

/// The live record at `deployment/{deployment_id}` at `min_revision` or later, or `None` when there is none.
pub async fn get(
    client: &Client,
    deployment_id: &str,
    min_revision: u64,
) -> Result<Option<Deployment>, Status> {
    Ok(get_at(client, deployment_id, min_revision)
        .await?
        .map(|(record, _)| record))
}

/// [`get`] with the revision it was read at, so callers can read related records (such as Worker secrets) at least
/// as fresh as the deployment record.
pub async fn get_at(
    client: &Client,
    deployment_id: &str,
    min_revision: u64,
) -> Result<Option<(Deployment, u64)>, Status> {
    let key = deployment_key(deployment_id).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let found = read(client, &key, min_revision).await?;
    let record = decode(found.value)?.filter(|r| r.is(State::Live));
    Ok(record.map(|record| (record, found.revision)))
}

/// The `deployment_id` active for `worker_id` at `min_revision` or later, or `None` when there is none.
pub async fn active(
    client: &Client,
    worker_id: &str,
    min_revision: u64,
) -> Result<Option<String>, Status> {
    Ok(active_at(client, worker_id, min_revision)
        .await?
        .map(|(id, _)| id))
}

/// [`active`] with the revision it was read at: the deployment record read at that revision or later is the one the
/// pointer was activated with, not an older `Pending` version.
pub async fn active_at(
    client: &Client,
    worker_id: &str,
    min_revision: u64,
) -> Result<Option<(String, u64)>, Status> {
    let key = active_key(worker_id).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let found = read(client, &key, min_revision).await?;
    Ok(utf8(found.value)?.map(|id| (id, found.revision)))
}

/// `worker_id`'s active deployment at `min_revision` or later (empty without one), its cron schedules, and the revision
/// it was active at.
pub async fn crons(
    client: &Client,
    worker_id: &str,
    min_revision: u64,
) -> Result<(String, Vec<String>, u64), Status> {
    let key = active_key(worker_id).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let found = read(client, &key, min_revision).await?;
    let Some(id) = utf8(found.value)? else {
        return Ok((String::new(), Vec::new(), found.revision));
    };
    let record = get(client, &id, found.revision)
        .await?
        .ok_or_else(|| Status::aborted(format!("deployment {id} was replaced; read again")))?;
    let crons = record.settings()?.crons;
    Ok((id, crons, found.revision))
}

/// Whether `actor_id` is `worker_id`'s cron actor at `min_revision` or later, and not being deleted.
pub async fn is_cron_actor(
    client: &Client,
    worker_id: &str,
    actor_id: &str,
    min_revision: u64,
) -> Result<bool, Status> {
    let key = cron_key(worker_id).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let marker = utf8(read(client, &key, min_revision).await?.value)?;
    Ok(marker.is_some_and(|m| m.strip_prefix(ARMING).unwrap_or(&m) == actor_id))
}

/// The `worker_id` that `hostname` serves, or `None` when no Worker claimed it.
pub async fn host(client: &Client, hostname: &str) -> Result<Option<String>, Status> {
    let key = host_key(hostname).map_err(|e| Status::invalid_argument(e.to_string()))?;
    utf8(read(client, &key, 0).await?.value)
}

async fn read(client: &Client, key: &[u8], min_revision: u64) -> Result<Found, Status> {
    // Type-erased, as the client's future type is deep enough to exceed callers' recursion limit.
    let found: Pin<Box<dyn Future<Output = Result<Found, Status>> + Send + '_>> =
        Box::pin(client.get(QUICKSILVER, QUICKSILVER, NAMESPACE, key, min_revision));
    let found = found.await?;
    // Owners check this themselves; a record behind the caller's minimum must never be returned.
    if found.revision < min_revision {
        return Err(Status::aborted(format!(
            "answered at revision {}, below {min_revision}",
            found.revision
        )));
    }
    Ok(found)
}

fn decode(value: Option<Vec<u8>>) -> Result<Option<Deployment>, Status> {
    let Some(value) = value else {
        return Ok(None);
    };
    let record =
        Deployment::decode(value.as_slice()).map_err(|e| Status::data_loss(e.to_string()))?;
    // An unknown state is neither served nor overwritten.
    State::try_from(record.state)
        .map_err(|_| Status::data_loss(format!("unknown deployment state {}", record.state)))?;
    Ok(Some(record))
}

fn utf8(value: Option<Vec<u8>>) -> Result<Option<String>, Status> {
    value
        .map(|v| String::from_utf8(v).map_err(|e| Status::data_loss(e.to_string())))
        .transpose()
}

/// Waits for the deployment's artifacts to be ready in `threshold` of `cells` (B-45) before its record is written.
pub struct Wait {
    pub cells: Vec<Location>,
    pub threshold: usize,
    pub timeout: Duration,
}

/// The largest Worker bundle, uncompressed: Cloudflare's Worker size limit. Compute holds a bundle whole to load it.
pub const MAX_BUNDLE: usize = 64 << 20;

/// The Worker bundle among `files`, the one without a path: at most one, of at most [`MAX_BUNDLE`] bytes.
pub fn bundle_of(files: &[File]) -> Result<Option<&File>, Error> {
    let mut bundles = files.iter().filter(|f| f.path.is_none());
    let bundle = bundles.next();
    if bundles.next().is_some() {
        return Err(Error::Invalid(
            "a deployment has at most one Worker bundle".into(),
        ));
    }
    match bundle {
        Some(f) if f.size > MAX_BUNDLE as u64 => Err(Error::Invalid(format!(
            "the Worker bundle is {} bytes, over the {MAX_BUNDLE}-byte limit",
            f.size
        ))),
        bundle => Ok(bundle),
    }
}

/// One deploy.
pub struct Deploy<'a> {
    /// A new UUID per deployment; a rerun passes the same one. Files with other hashes are another deployment, also when
    /// they correct a wrong hash that made this one fail: its pending record stays until [`Deployer::delete`].
    pub deployment_id: &'a str,
    /// The record to write; [`Deployer::deploy`] fills in `bundle`, `assets`, `cdn_revision` and `state`.
    pub record: Deployment,
    /// The assets, each with its path, and at most one Worker bundle, without one.
    pub files: &'a [File],
    pub wait: Option<Wait>,
    /// Then activates the deployment, as [`Deployer::activate`].
    pub activate: bool,
}

/// Transactions planned again after a conflict before a step fails as unavailable.
const PLANS: u32 = 16;

/// Cron actors one activation arms before it fails as unavailable: more than one only when `delete_worker` took the last.
const ARMS: u32 = 3;

/// How long one Compute host may take to start a deployment, its bundle's read included: as long as a Gateway gives a
/// request that starts one.
const START: Duration = Duration::from_secs(60);

/// Publishes, activates, rolls back and deletes deployments. Any of these may run concurrently, from any number of
/// callers, also on the same deployment.
///
/// A binding reaches only databases and namespaces of [`Deployment::owner`]. That is checked on every call, not here: a
/// deployment may name another tenant's, and its calls are refused.
pub struct Deployer {
    pub client: Client,
    /// Its bulks also commit the Quicksilver transactions.
    pub publisher: Publisher,
}

impl Deployer {
    /// Writes the record pending, or checks that an earlier run's names the same request, publishes `deploy.files`,
    /// waits for them when asked, then makes the record live and, with `activate`, activates it. A rerun after the record
    /// went live only activates. Refused once the deployment is deleted, also when that happens during the deploy, and for
    /// a Worker ID in the form of a deployment's ([`is_id`]).
    /// Returns the Quicksilver revision from which the live record (and the active pointer, when asked) is readable.
    pub async fn deploy(&self, deploy: Deploy<'_>) -> Result<u64, Error> {
        let Deploy {
            deployment_id,
            mut record,
            files,
            wait,
            activate,
        } = deploy;
        if is_id(&record.worker_id) {
            return Err(Error::Invalid(
                "a Worker ID of 32 hex digits has the form of a deployment ID".into(),
            ));
        }
        let settings = record
            .settings()
            .map_err(|e| Error::Invalid(format!("settings: {}", e.message())))?;
        record.bundle = bundle_of(files)?.map_or_else(Vec::new, |b| b.sha256.0.to_vec());
        let mut assets: Vec<_> = files
            .iter()
            .filter_map(|f| Some((f.path.as_deref()?, &f.content_type, f.sha256)))
            .collect();
        assets.sort();
        let mut digest = Vec::new();
        for (path, content_type, sha256) in assets {
            for part in [path.as_bytes(), content_type.as_bytes(), &sha256.0] {
                digest.extend_from_slice(&(part.len() as u64).to_be_bytes());
                digest.extend_from_slice(part);
            }
        }
        record.assets = Hash::of(&digest).0.to_vec();
        if !settings.crons.is_empty() && record.bundle.is_empty() {
            return Err(Error::Invalid("cron schedules need a Worker bundle".into()));
        }
        let cron_key = cron_key(&record.worker_id)?;
        // The marker the activation may write, and the arming + owner bulk when the Worker has no cron actor yet. A
        // Worker without one gets a new actor, whose region is checked before anything is published; only its ID's
        // length counts here.
        let (marker, arming) = if activate && !settings.crons.is_empty() {
            let (_, mut found) = self.snapshot(std::slice::from_ref(&cron_key), 0).await?;
            match found.pop().flatten() {
                Some(marker) => (Some(marker), None),
                None => {
                    let id = self.new_cron_actor(&settings.cron_region).await?;
                    let owner_key = cron_owner_key(&id)?;
                    let arming =
                        encoded_change_len(&cron_key, Some(format!("{ARMING}{id}").as_bytes()))
                            + encoded_change_len(&owner_key, Some(record.owner.as_bytes()));
                    (Some(id.into_bytes()), Some(arming))
                }
            }
        } else {
            (None, None)
        };
        let wait = wait.map(distinct).transpose()?;
        let record_key = deployment_key(deployment_id)?;
        let active_key = active_key(&record.worker_id)?;
        // The finalize, at its largest `cdn_revision`, the cron arming bulk, and the activation must each fit one bulk,
        // or the claim would stay pending or never become active.
        let largest = Deployment {
            cdn_revision: u64::MAX,
            state: State::Deleted as i32,
            ..record.clone()
        };
        let mut largest = encoded_change_len(&record_key, Some(&largest.encode_to_vec()));
        if activate {
            let mut activation = encoded_change_len(&active_key, Some(deployment_id.as_bytes()));
            if let Some(marker) = &marker {
                activation += encoded_change_len(&cron_key, Some(marker));
            }
            largest = largest.max(activation);
            if let Some(arming) = arming {
                largest = largest.max(arming);
            }
        }
        if largest > self.publisher.bulk_max_bytes {
            return Err(Error::Invalid(format!(
                "a record of {largest} bytes exceeds the {}-byte bulk cap",
                self.publisher.bulk_max_bytes
            )));
        }
        // Records are immutable: an earlier run's stands, its rows readable from its own revision. A reused ID with
        // another request is refused before its publish could overwrite the live deployment's path rows.
        let requested = record.requested();
        let stored = |found: &Option<Vec<u8>>| match decode(found.clone()).map_err(unavailable)? {
            Some(stored) if stored.is(State::Deleted) => Err(Error::Invalid(format!(
                "deployment {deployment_id} is deleted"
            ))),
            Some(stored) if stored.requested() != requested => Err(Error::Invalid(format!(
                "deployment {deployment_id} exists with another record"
            ))),
            stored => Ok(stored),
        };
        let pending = requested.encode_to_vec();
        let mut live = false;
        self.transact(std::slice::from_ref(&record_key), |found| {
            Ok(match stored(&found[0])? {
                None => vec![(record_key.clone(), Some(pending.clone()))],
                Some(stored) => {
                    live = stored.is(State::Live);
                    Vec::new()
                }
            })
        })
        .await?;
        if !live {
            self.publish(deployment_id, &mut record, files, wait)
                .await?;
        }
        record.state = State::Live as i32;
        let value = record.encode_to_vec();
        let finalized = self
            .transact(std::slice::from_ref(&record_key), |found| {
                match stored(&found[0])? {
                    Some(stored) if stored.is(State::Live) => Ok(Vec::new()),
                    Some(_) => Ok(vec![(record_key.clone(), Some(value.clone()))]),
                    None => Err(Error::Invalid(format!(
                        "deployment {deployment_id} has no record"
                    ))),
                }
            })
            .await?;
        // Compute starts only a live deployment, so it is activated once it is one.
        if activate {
            self.activate(&record.worker_id, deployment_id).await
        } else {
            Ok(finalized)
        }
    }

    async fn publish(
        &self,
        deployment_id: &str,
        record: &mut Deployment,
        files: &[File],
        wait: Option<Wait>,
    ) -> Result<(), Error> {
        record.cdn_revision = self.publisher.publish(ASSETS, deployment_id, files).await?;
        if let Some(wait) = wait {
            let hashes: Vec<Hash> = files.iter().map(|f| f.sha256).collect();
            // Type-erased: the readiness chain's future type is deep enough to exceed callers' recursion limit when
            // they check it is `Send`.
            let ready: Pin<Box<dyn Future<Output = Vec<bool>> + Send + '_>> =
                Box::pin(cdn::wait_ready(
                    &self.client,
                    &wait.cells,
                    &hashes,
                    wait.threshold,
                    wait.timeout,
                ));
            let ready = ready.await;
            if ready.iter().filter(|r| **r).count() < wait.threshold {
                return Err(Error::Unavailable(format!(
                    "artifacts ready in {ready:?} of the cells, below {}",
                    wait.threshold
                )));
            }
        }
        Ok(())
    }

    /// Makes live `deployment_id` the active deployment of `worker_id`, once a Compute host has started its Worker;
    /// activating an earlier one is a rollback. Its other artifacts are as warm as their last request left them (B-44,
    /// B-45). Returns the revision from which the pointer is readable.
    pub async fn activate(&self, worker_id: &str, deployment_id: &str) -> Result<u64, Error> {
        // Type-erased for the same reason as `read`.
        let committed: Pin<Box<dyn Future<Output = _> + Send + '_>> =
            Box::pin(self.commit_active(worker_id, deployment_id));
        committed.await
    }

    /// [`Deployer::activate`]. The Worker is started, and then a cron actor armed, only once a plan confirmed at the
    /// namespace's head needs it, so a refused activation does neither. After each it plans again: the deployment may
    /// have been deleted meanwhile, or `delete_worker` may have taken the actor, and then it arms another. Secrets
    /// replaced since the start, by `delete_worker` and a new publish of their version, fail it as unavailable.
    async fn commit_active(&self, worker_id: &str, deployment_id: &str) -> Result<u64, Error> {
        let base_keys = [
            deployment_key(deployment_id)?,
            active_key(worker_id)?,
            cron_key(worker_id)?,
        ];
        // The ciphertext of the secret bundle the Worker was started with, empty without one. A re-wrap keeps it.
        let mut started: Option<Vec<u8>> = None;
        let mut armed: Option<String> = None;
        let mut checked_cron_actor: Option<String> = None;
        let mut checked_secrets_version: Option<u64> = None;
        let mut arms = 0;
        let mut expansions = 0;
        loop {
            let mut keys = base_keys.to_vec();
            let cron_owner_idx = if let Some(id) = &checked_cron_actor {
                let idx = keys.len();
                keys.push(cron_owner_key(id)?);
                Some((idx, id.clone()))
            } else {
                None
            };
            let secret_idx = checked_secrets_version
                .map(|version| {
                    let idx = keys.len();
                    keys.push(secrets_key(worker_id, version)?);
                    Ok::<_, Error>((idx, version))
                })
                .transpose()?;

            let (mut unstarted, mut unarmed, mut actor) = (None, None, None);
            let mut expand_to: Option<(Option<String>, Option<u64>)> = None;
            let revision = self
                .transact(&keys, |found| {
                    (unstarted, unarmed, actor, expand_to) = (None, None, None, None);
                    let mut secrets = Vec::new();
                    let record = match decode(found[0].clone()).map_err(unavailable)? {
                        Some(record) if record.worker_id != worker_id => {
                            return Err(Error::Invalid(format!(
                                "deployment {deployment_id} belongs to another Worker"
                            )));
                        }
                        Some(record) if record.is(State::Live) => record,
                        _ => {
                            return Err(Error::Invalid(format!(
                                "no live deployment {deployment_id}"
                            )));
                        }
                    };
                    // A record from before its settings were checked could not start.
                    let settings = record.settings().map_err(|e| {
                        Error::Invalid(format!(
                            "deployment {deployment_id}: settings: {}",
                            e.message()
                        ))
                    })?;
                    let owner = record.owner.clone();
                    if settings.secrets_version > 0 {
                        match &secret_idx {
                            Some((idx, version)) if *version == settings.secrets_version => {
                                let Some(raw) = found[*idx].as_deref() else {
                                    return Err(Error::Invalid(format!(
                                        "deployment {deployment_id}: secret bundle version {version} is missing for Worker {worker_id}"
                                    )));
                                };
                                let bundle = WorkerSecretsBundle::decode(raw).map_err(|err| {
                                    Error::Invalid(format!(
                                        "deployment {deployment_id}: invalid secret bundle version {version}: {err}"
                                    ))
                                })?;
                                bundle.validate().map_err(|status| {
                                    Error::Invalid(format!(
                                        "deployment {deployment_id}: invalid secret bundle version {version}: {}",
                                        status.message()
                                    ))
                                })?;
                                if bundle.tenant_id != owner
                                    || bundle.worker_id != worker_id
                                    || bundle.version != *version
                                {
                                    return Err(Error::Invalid(format!(
                                        "deployment {deployment_id}: secret bundle identity mismatch for Worker {worker_id} version {version}"
                                    )));
                                }
                                if !bundle.pinned
                                    && !bundle.wrapped_deks.contains_key(&bundle.home_region)
                                {
                                    return Err(Error::Invalid(format!(
                                        "deployment {deployment_id}: unpinned secret bundle version {version} is missing home_region {}",
                                        bundle.home_region
                                    )));
                                }
                                if bundle.pinned {
                                    for region in &settings.allowed_regions {
                                        if !bundle.wrapped_deks.contains_key(region) {
                                            return Err(Error::Invalid(format!(
                                                "deployment {deployment_id}: pinned secret bundle version {version} is missing allowed region {region}"
                                            )));
                                        }
                                    }
                                    if !settings.crons.is_empty()
                                        && !bundle.wrapped_deks.contains_key(&settings.cron_region)
                                    {
                                        return Err(Error::Invalid(format!(
                                            "deployment {deployment_id}: pinned secret bundle version {version} is missing cron region {}",
                                            settings.cron_region
                                        )));
                                    }
                                }
                                secrets = bundle.ciphertext;
                            }
                            _ => {
                                expand_to = Some((
                                    checked_cron_actor.clone(),
                                    Some(settings.secrets_version),
                                ));
                                return Ok(Vec::new());
                            }
                        }
                    }
                    let cron = cron_actor(found[2].as_deref(), &settings, armed.as_deref())?;
                    match &started {
                        None if record.bundle().is_some() => {
                            unstarted = Some(secrets);
                            return Ok(Vec::new());
                        }
                        Some(tested) if *tested != secrets => {
                            return Err(Error::Unavailable(format!(
                                "the secrets of Worker {worker_id} were replaced while deployment {deployment_id} started"
                            )));
                        }
                        _ => {}
                    }
                    let mut changes = Vec::new();
                    match cron {
                        CronActor::Unneeded => {}
                        CronActor::Unarmed(recorded) => {
                            if let Some(id) = &recorded {
                                match &cron_owner_idx {
                                    Some((idx, expected_id)) if expected_id == id => {
                                        if found[*idx].as_deref() != Some(owner.as_bytes()) {
                                            return Err(Error::Invalid(format!(
                                                "the Worker's cron actor {id} belongs to another owner"
                                            )));
                                        }
                                    }
                                    _ => {
                                        expand_to =
                                            Some((Some(id.clone()), checked_secrets_version));
                                        return Ok(Vec::new());
                                    }
                                }
                            }
                            unarmed = Some((recorded, settings.cron_region, owner));
                            return Ok(Vec::new());
                        }
                        CronActor::Armed { id, arming } => {
                            let allow_ownerless_unscheduled =
                                settings.crons.is_empty() && owner.is_empty();
                            if !allow_ownerless_unscheduled {
                                match &cron_owner_idx {
                                    Some((idx, expected_id)) if expected_id == &id => {
                                        if found[*idx].as_deref() != Some(owner.as_bytes()) {
                                            return Err(Error::Invalid(format!(
                                                "the Worker's cron actor {id} belongs to another owner"
                                            )));
                                        }
                                    }
                                    _ => {
                                        expand_to = Some((Some(id), checked_secrets_version));
                                        return Ok(Vec::new());
                                    }
                                }
                            }
                            if arming {
                                changes.push((base_keys[2].clone(), Some(id.clone().into_bytes())));
                            }
                            actor = Some(id);
                        }
                    }
                    changes.push((base_keys[1].clone(), Some(deployment_id.into())));
                    Ok(changes)
                })
                .await?;
            if let Some((next_cron, next_secret)) = expand_to {
                if expansions >= PLANS {
                    return Err(Error::Unavailable(format!(
                        "deployment prerequisites changed during activation {PLANS} times in a row"
                    )));
                }
                checked_cron_actor = next_cron;
                checked_secrets_version = next_secret;
                expansions += 1;
                continue;
            }
            if let Some(secrets) = unstarted {
                self.start(worker_id, deployment_id, revision).await?;
                started = Some(secrets);
                continue;
            }
            let Some((recorded, region, owner)) = unarmed else {
                if let Some(id) = actor {
                    self.reread_crons(&id, worker_id, revision).await;
                }
                return Ok(revision);
            };
            if arms == ARMS {
                return Err(Error::Unavailable(format!(
                    "the Worker's cron actor changed during activation {ARMS} times in a row"
                )));
            }
            arms += 1;
            armed = self
                .arm_cron_actor(worker_id, &region, &owner, recorded, revision)
                .await?;
        }
    }

    /// Has a Compute host of this cell start `deployment_id`, live at `revision`, without a request (#303). The hosts are
    /// asked in the order a Gateway sends them the Worker's requests, each only when no earlier one could tell.
    async fn start(
        &self,
        worker_id: &str,
        deployment_id: &str,
        revision: u64,
    ) -> Result<(), Error> {
        let hash = crate::placement::hash_of(COMPUTE, "workers", worker_id.as_bytes());
        let request = crate::volume::StartRequest {
            worker: worker_id.into(),
            deployment_id: deployment_id.into(),
            min_revision: revision,
        };
        let mut last = Status::unavailable("no healthy compute host in this cell");
        let mut stale = None;
        // A cached table may lack a host that joined, so an empty one is fetched again.
        for _ in 0..2 {
            let table = self.client.routes(COMPUTE, stale).await;
            let table = table.map_err(unavailable)?;
            let hosts = self.client.holders_first(&table, COMPUTE, hash);
            if hosts.is_empty() {
                stale = Some(table.revision);
                continue;
            }
            for host in hosts {
                let request = request.clone();
                let started = self
                    .client
                    .call_member_on(&host, Class::Bulk, START, |channel| async move {
                        crate::volume::workers_client::WorkersClient::new(channel)
                            .start(request)
                            .await
                    })
                    .await;
                match started {
                    Ok(reply) if reply.error.is_empty() => return Ok(()),
                    Ok(reply) => {
                        return Err(Error::Invalid(format!(
                            "deployment {deployment_id} cannot start: {}",
                            reply.error
                        )));
                    }
                    Err(status) => {
                        tracing::warn!(host = %host.node_id, %status, "a host could not try the deployment");
                        last = status;
                    }
                }
            }
            // For a rerun: these hosts may be gone.
            self.client.failed(COMPUTE, &table, &last).await;
            break;
        }
        Err(Error::Unavailable(format!(
            "no compute host could try deployment {deployment_id}: {last}"
        )))
    }

    /// Removes `worker_id`'s active deployment, destroys its cron actor, and deletes its secret bundles.
    /// Its deployments stay until deleted, and it may be activated again, with a new cron actor. A rerun finishes what
    /// an earlier one started.
    pub async fn delete_worker(&self, worker_id: &str) -> Result<u64, Error> {
        let active_key = active_key(worker_id)?;
        let cron_key = cron_key(worker_id)?;
        let secrets_prefix = secrets_prefix(worker_id)?;
        let mut actor = None;
        let mut revision = self
            .transact(&[active_key.clone(), cron_key.clone()], |found| {
                let mut changes = Vec::new();
                if found[0].is_some() {
                    changes.push((active_key.clone(), None));
                }
                actor = None;
                if let Some(marker) = &found[1] {
                    let marker = std::str::from_utf8(marker)
                        .map_err(|e| Error::Unavailable(e.to_string()))?;
                    let id = marker.strip_prefix(DELETING).unwrap_or_else(|| {
                        let id = marker.strip_prefix(ARMING).unwrap_or(marker);
                        let deleting = format!("{DELETING}{id}");
                        changes.push((cron_key.clone(), Some(deleting.into_bytes())));
                        id
                    });
                    actor = Some(id.to_owned());
                }
                Ok(changes)
            })
            .await?;
        if let Some(id) = actor {
            let request = cron::Request {
                worker: worker_id.into(),
                revision,
                delete: true,
            };
            self.send(&id, request).await?;
            let deleting = format!("{DELETING}{id}").into_bytes();
            let owner_key = cron_owner_key(&id)?;
            revision = self
                .transact(std::slice::from_ref(&cron_key), |found| {
                    Ok(if found[0].as_ref() == Some(&deleting) {
                        vec![(cron_key.clone(), None), (owner_key.clone(), None)]
                    } else {
                        Vec::new()
                    })
                })
                .await?;
        }
        let mut secret_keys = Vec::new();
        let mut start_after = Vec::new();
        loop {
            // Retried, as `revision` was committed just now: its owners may still be behind it.
            let page = retry(|| async {
                self.client
                    .list(
                        QUICKSILVER,
                        QUICKSILVER,
                        NAMESPACE,
                        &secrets_prefix,
                        &start_after,
                        0,
                        revision,
                    )
                    .await
                    .map_err(unavailable)
            })
            .await?;
            if let Some((last, _)) = page.entries.last() {
                start_after = last.clone();
            }
            for (key, _) in page.entries {
                secret_keys.push(key);
            }
            if !page.more {
                break;
            }
        }
        let mut batches: Vec<Vec<Vec<u8>>> = Vec::new();
        let mut bytes = 0usize;
        for key in secret_keys {
            let size = encoded_change_len(&key, None);
            if size > self.publisher.bulk_max_bytes {
                return Err(Error::Invalid(format!(
                    "a secret tombstone of {size} bytes exceeds the {}-byte bulk cap",
                    self.publisher.bulk_max_bytes
                )));
            }
            match batches.last_mut() {
                Some(batch) if bytes + size <= self.publisher.bulk_max_bytes => {
                    batch.push(key);
                }
                _ => {
                    batches.push(vec![key]);
                    bytes = 0;
                }
            }
            bytes += size;
        }
        for batch in batches {
            revision = self
                .transact(&batch, |found| {
                    Ok(batch
                        .iter()
                        .zip(found)
                        .filter(|(_, value)| value.is_some())
                        .map(|(key, _)| (key.clone(), None))
                        .collect())
                })
                .await?;
        }
        Ok(revision)
    }

    /// A new cron actor's ID in `region`.
    async fn new_cron_actor(&self, region: &str) -> Result<String, Error> {
        let (topology, _) = Topology::read(&self.client, region, 0)
            .await
            .map_err(|e| Error::Unavailable(format!("region {region}: {e}")))?;
        let regions = std::collections::BTreeMap::from([(region.to_owned(), topology)]);
        ActorId::unique(&regions, region)
            .map(|id| id.to_string())
            .map_err(|e| Error::Invalid(e.to_string()))
    }

    /// Before the first activation with schedules: waits until the Worker's cron actor has set its alarm. That is
    /// `recorded`, seen `arming` at `revision`, or else a new one in `region`. `None` when another was recorded meanwhile.
    async fn arm_cron_actor(
        &self,
        worker: &str,
        region: &str,
        owner: &str,
        recorded: Option<String>,
        revision: u64,
    ) -> Result<Option<String>, Error> {
        let (id, revision) = match recorded {
            Some(id) => {
                let owner_key = cron_owner_key(&id)?;
                self.transact(std::slice::from_ref(&owner_key), |found| {
                    if found[0].as_deref() != Some(owner.as_bytes()) {
                        return Err(Error::Invalid(format!(
                            "the Worker's cron actor {id} belongs to another owner"
                        )));
                    }
                    Ok(Vec::new())
                })
                .await?;
                (id, revision)
            }
            None => {
                let id = self.new_cron_actor(region).await?;
                let key = cron_key(worker)?;
                let owner_key = cron_owner_key(&id)?;
                let arming = format!("{ARMING}{id}").into_bytes();
                let mut taken = false;
                let revision = self
                    .transact(std::slice::from_ref(&key), |found| {
                        // Its own write, when an acknowledgment was lost, is not another's.
                        taken = found[0].as_ref().is_some_and(|m| *m != arming);
                        Ok(match &found[0] {
                            Some(_) => Vec::new(),
                            None => vec![
                                (key.clone(), Some(arming.clone())),
                                (owner_key.clone(), Some(owner.as_bytes().to_vec())),
                            ],
                        })
                    })
                    .await?;
                if taken {
                    return Ok(None);
                }
                (id, revision)
            }
        };
        let request = cron::Request {
            worker: worker.into(),
            revision,
            delete: false,
        };
        self.send(&id, request).await?;
        Ok(Some(id))
    }

    /// Asks the cron actor `id` to read the activation at `revision` now. It reads on its own too, so a failure only
    /// delays the schedules, by at most [`cron::RECHECK`] once the actor can run.
    async fn reread_crons(&self, id: &str, worker: &str, revision: u64) {
        let request = cron::Request {
            worker: worker.into(),
            revision,
            delete: false,
        };
        let sent = tokio::time::timeout(TIMEOUT, self.send(id, request)).await;
        if let Err(error) = sent.unwrap_or_else(|_| Err(Error::Unavailable("no answer".into()))) {
            tracing::warn!(%worker, %error, "the new cron schedules apply at the actor's next recheck");
        }
    }

    /// One request to the cron actor `id`; the caller reruns after a failure.
    async fn send(&self, id: &str, request: cron::Request) -> Result<(), Error> {
        let request = crate::volume::InvokeRequest {
            actor: Some(cron::actor(id)),
            payload: request.encode_to_vec(),
            ..Default::default()
        };
        // Type-erased for the same reason as `read`.
        let reply: Pin<Box<dyn Future<Output = _> + Send + '_>> =
            Box::pin(self.client.invoke_actor(request));
        let reply = reply.await.map_err(unavailable)?;
        if reply.code != 0 {
            return Err(Error::Unavailable(format!(
                "cron actor {id}: {}",
                reply.message
            )));
        }
        Ok(())
    }

    /// Marks `deployment_id` of `worker_id` deleted, refused while it is active, then releases `files`, the same files
    /// its deploy published. A rerun releases again. Returns the release's CDN revision.
    ///
    /// A call or an awake Durable Object that started on the deployment keeps running it, but its `ASSETS` reads miss
    /// (404) once the release applies: delete a deployment only when nothing should still be running it.
    pub async fn delete(
        &self,
        worker_id: &str,
        deployment_id: &str,
        files: &[File],
    ) -> Result<u64, Error> {
        let record_key = deployment_key(deployment_id)?;
        let active_key = active_key(worker_id)?;
        self.transact(&[record_key.clone(), active_key], |found| {
            // Without a record yet, a deleted one still fences off a deploy that could start and be released.
            let mut record = decode(found[0].clone())
                .map_err(unavailable)?
                .unwrap_or_else(|| Deployment {
                    worker_id: worker_id.into(),
                    ..Default::default()
                });
            if record.worker_id != worker_id {
                return Err(Error::Invalid(format!(
                    "deployment {deployment_id} belongs to another Worker"
                )));
            }
            if found[1].as_deref() == Some(deployment_id.as_bytes()) {
                return Err(Error::Invalid(format!(
                    "deployment {deployment_id} is active"
                )));
            }
            if record.is(State::Deleted) {
                return Ok(Vec::new());
            }
            record.state = State::Deleted as i32;
            Ok(vec![(record_key.clone(), Some(record.encode_to_vec()))])
        })
        .await?;
        let paths: Vec<String> = files.iter().filter_map(|f| f.path.clone()).collect();
        let artifacts: Vec<Hash> = files.iter().map(|f| f.sha256).collect();
        self.publisher
            .release(ASSETS, deployment_id, &paths, &artifacts)
            .await
    }

    /// Makes `hostname` serve `worker_id`, refused while it serves another Worker, or while `worker_id` has no active
    /// deployment: nobody owns that name yet, and whoever deploys it first would get the hostname. Returns the revision
    /// from which the record is readable.
    pub async fn route(&self, hostname: &str, worker_id: &str) -> Result<u64, Error> {
        let key = host_key(hostname)?;
        self.transact(
            &[key.clone(), active_key(worker_id)?],
            |found| match found[0].as_deref() {
                Some(other) if other != worker_id.as_bytes() => Err(Error::Invalid(format!(
                    "host {hostname} serves another Worker"
                ))),
                Some(_) => Ok(Vec::new()),
                None if found[1].is_none() => Err(Error::Invalid(format!(
                    "Worker {worker_id} has no active deployment"
                ))),
                None => Ok(vec![(key.clone(), Some(worker_id.into()))]),
            },
        )
        .await
    }

    /// Stops `hostname` serving `worker_id`; a no-op when it serves none, refused when it serves another Worker.
    pub async fn unroute(&self, hostname: &str, worker_id: &str) -> Result<u64, Error> {
        let key = host_key(hostname)?;
        self.transact(std::slice::from_ref(&key), |found| {
            match found[0].as_deref() {
                Some(other) if other != worker_id.as_bytes() => Err(Error::Invalid(format!(
                    "host {hostname} serves another Worker"
                ))),
                Some(_) => Ok(vec![(key.clone(), None)]),
                None => Ok(Vec::new()),
            }
        })
        .await
    }

    /// Reads `keys` at one revision of the namespace and has `plan` decide from their values: changes to them, or an
    /// error. It commits the planned changes only while the namespace is still at that revision
    /// (`If-Match` covers every key read), and plans again from the newer head otherwise. An error or a plan that
    /// changes nothing commits the first key as read, since a bulk needs a change, so every outcome rests on the
    /// namespace's state at the commit, never on an owner that was behind. Returns the commit's revision, from which
    /// the planned state is readable.
    async fn transact(
        &self,
        keys: &[Vec<u8>],
        mut plan: impl FnMut(&[Option<Vec<u8>>]) -> Result<Changes, Error>,
    ) -> Result<u64, Error> {
        let mut at = 0;
        for _ in 0..PLANS {
            let (revision, found) = self.snapshot(keys, at).await?;
            let planned = plan(&found);
            let changes: Changes = match &planned {
                Ok(planned) if !planned.is_empty() => planned.clone(),
                Ok(_) | Err(_) => vec![(keys[0].clone(), found[0].clone())],
            };
            // A lost acknowledgment retries with the same expectation, finds the namespace moved on, and plans again
            // from a state that holds its own write.
            match retry(|| {
                self.publisher
                    .bulks
                    .commit(QUICKSILVER, NAMESPACE, changes.clone(), Some(revision))
            })
            .await
            {
                Err(Error::Conflict(head)) => at = head,
                Ok(committed) => return planned.map(|_| committed),
                Err(error) => return Err(error),
            }
        }
        Err(Error::Unavailable(format!(
            "deployment records changed under {PLANS} plans in a row"
        )))
    }

    /// `keys`, each read at the same revision, the lowest at least `at` that the owners answered.
    async fn snapshot(
        &self,
        keys: &[Vec<u8>],
        mut at: u64,
    ) -> Result<(u64, Vec<Option<Vec<u8>>>), Error> {
        'plan: for _ in 0..PLANS {
            let mut found = Vec::with_capacity(keys.len());
            for key in keys {
                let read =
                    retry(|| async { read(&self.client, key, at).await.map_err(unavailable) })
                        .await?;
                if read.revision != at && !found.is_empty() {
                    // A later key answered at a newer revision: read every key there.
                    at = read.revision;
                    continue 'plan;
                }
                at = read.revision;
                found.push(read.value);
            }
            return Ok((at, found));
        }
        Err(Error::Unavailable(format!(
            "deployment records changed under {PLANS} reads in a row"
        )))
    }
}

/// `wait` with each cell once, so a repeated cell cannot count twice toward the threshold.
fn distinct(mut wait: Wait) -> Result<Wait, Error> {
    let mut cells = Vec::with_capacity(wait.cells.len());
    for cell in wait.cells {
        if !cells.contains(&cell) {
            cells.push(cell);
        }
    }
    if wait.threshold > cells.len() {
        return Err(Error::Invalid(format!(
            "a threshold of {} exceeds the {} distinct cells",
            wait.threshold,
            cells.len()
        )));
    }
    wait.cells = cells;
    Ok(wait)
}

fn unavailable(status: Status) -> Error {
    Error::Unavailable(status.to_string())
}

#[cfg(test)]
#[path = "../tests/unit/deploy.rs"]
mod tests;
