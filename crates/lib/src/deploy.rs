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
//!
//! A record is [`State::Pending`] while its files may be publishing, [`State::Live`] once they all are, and
//! [`State::Deleted`] before any of them is released. [`Deployer::deploy`] writes it pending, publishes to the CDN
//! (B-33), optionally waits for readiness (B-45), then makes it live and, when asked, active. Delete marks it deleted,
//! refused while it is active, then releases its CDN keys. Deleted is final: the ID is never deployed again, so no
//! release can run under a later deploy. Only a live record is served or activated, so the active pointer only names
//! a deployment whose rows and ref keys exist. `docs/spec/deploy.tla` checks this protocol.
//! Every Quicksilver change is a transaction: it reads its keys at one revision of the namespace and commits them only
//! while the namespace is still at that revision (`If-Match`), also when it changes nothing or refuses, so no outcome
//! rests on an owner that was behind. Every step is keyed by `deployment_id` and converges when rerun after a failure
//! or a kill. A publish still landing after its caller gave up only adds rows; deleting again releases them.
//!
//! Sending a deployment's cron schedules to its Worker's cron actor on activation is added with that actor (S-13, #121).

use std::pin::Pin;
use std::time::Duration;

use prost::Message;
use tonic::Status;

use crate::cdn::{self, Changes, Error, File, Hash, Publisher, retry};
use crate::client::{Client, Found, Location};
use crate::datasets::capabilities::QUICKSILVER;
use crate::replication::writer::encoded_change_len;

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
    /// The tenant the Worker runs for (#119 / S-11), needed for a D1 or KV binding: it reaches only this tenant's
    /// databases and namespaces. The publisher sets it from the caller it authenticated, never from the caller's settings.
    #[prost(string, tag = "10")]
    pub owner: String,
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
    /// Version of the Worker's encrypted secret bundle at `worker/{worker_id}/secrets/{version}`; 0 means no secrets.
    #[prost(uint64, tag = "4")]
    pub secrets_version: u64,
    /// Optional explicit allowlist of regions where this Worker may run; empty imposes no extra allowlist.
    #[prost(string, repeated, tag = "5")]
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

/// An `env` binding: a Durable Object namespace, a D1 database, a KV namespace or the deployment's assets.
#[derive(Clone, PartialEq, Message)]
pub struct Binding {
    #[prost(string, tag = "1")]
    pub name: String,
    /// The actor namespace (`actor_ns/{id}`) of a Durable Object binding.
    #[prost(string, tag = "2")]
    pub durable_object: String,
    /// The region the binding's `idFromName` and `newUniqueId` IDs are in.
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
}

impl Deployment {
    /// The decoded [`Settings`]: a compatibility date that is empty or `YYYY-MM-DD`, binding names used once, and
    /// every binding naming at most one target, with an owner for a D1 or KV one.
    pub fn settings(&self) -> Result<Settings, Status> {
        let settings = Settings::decode(self.settings.as_slice())
            .map_err(|e| Status::data_loss(e.to_string()))?;
        // The sandbox writes the date into its own config.
        if !settings.compatibility_date.is_empty() && !is_date(&settings.compatibility_date) {
            return Err(Status::data_loss(
                "the compatibility date is not YYYY-MM-DD",
            ));
        }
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
                .any(|b| !b.d1.is_empty() || !b.kv.is_empty())
        {
            return Err(Status::data_loss(
                "a D1 or KV binding needs the deployment's owner",
            ));
        }
        if settings.secrets_version > 0 && self.owner.is_empty() {
            return Err(Status::data_loss(
                "Worker secrets need the deployment's owner",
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
        let targets = |b: &&Binding| {
            [&b.durable_object, &b.d1, &b.kv]
                .iter()
                .filter(|target| !target.is_empty())
                .count()
                + usize::from(b.assets)
        };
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
    let record = decode(found.value)?;
    Ok(record
        .filter(|r| r.is(State::Live))
        .map(|r| (r, found.revision)))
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
pub fn bundle_of(files: &[File]) -> Result<Option<&[u8]>, Error> {
    let mut bundles = files.iter().filter(|f| f.path.is_none());
    let bundle = bundles.next();
    if bundles.next().is_some() {
        return Err(Error::Invalid(
            "a deployment has at most one Worker bundle".into(),
        ));
    }
    match bundle {
        Some(f) if f.bytes.len() > MAX_BUNDLE => Err(Error::Invalid(format!(
            "the Worker bundle is {} bytes, over the {MAX_BUNDLE}-byte limit",
            f.bytes.len()
        ))),
        bundle => Ok(bundle.map(|f| &f.bytes[..])),
    }
}

/// One deploy.
pub struct Deploy<'a> {
    /// A new UUID per deployment; a rerun passes the same one.
    pub deployment_id: &'a str,
    /// The record to write; [`Deployer::deploy`] fills in `bundle`, `assets`, `cdn_revision` and `state`.
    pub record: Deployment,
    /// The assets, each with its path, and at most one Worker bundle, without one.
    pub files: &'a [File],
    pub wait: Option<Wait>,
    /// Makes the deployment active in the same transaction as its record.
    pub activate: bool,
}

/// Transactions planned again after a conflict before a step fails as unavailable.
const PLANS: u32 = 16;

/// Publishes, activates, rolls back and deletes deployments. Any of these may run concurrently, from any number of
/// callers, also on the same deployment.
///
/// A D1 binding reaches only databases of [`Deployment::owner`], checked by the database on every query. A Durable Object
/// namespace has no owner to check: a caller that takes [`Settings`] from a tenant must check those bindings itself.
pub struct Deployer {
    pub client: Client,
    /// Its bulks also commit the Quicksilver transactions.
    pub publisher: Publisher,
}

impl Deployer {
    /// Writes the record pending, or checks that an earlier run's names the same request, publishes `deploy.files`,
    /// waits for them when asked, then makes the record live and, with `activate`, active. A rerun after the record
    /// went live only activates. Refused once the deployment is deleted, also when that happens during the deploy.
    /// Returns the Quicksilver revision from which the live record (and the active pointer, when asked) is readable.
    pub async fn deploy(&self, deploy: Deploy<'_>) -> Result<u64, Error> {
        let Deploy {
            deployment_id,
            mut record,
            files,
            wait,
            activate,
        } = deploy;
        record
            .settings()
            .map_err(|e| Error::Invalid(format!("settings: {}", e.message())))?;
        record.bundle = bundle_of(files)?.map_or_else(Vec::new, |b| Hash::of(b).0.to_vec());
        let mut assets: Vec<_> = files
            .iter()
            .filter_map(|f| Some((f.path.as_deref()?, &f.content_type, Hash::of(&f.bytes))))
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
        let wait = wait.map(distinct).transpose()?;
        let record_key = deployment_key(deployment_id)?;
        let active_key = active_key(&record.worker_id)?;
        // The finalize must fit one bulk, at its largest `cdn_revision`, or the claim would stay pending. It reads, and
        // so rewrites, the active pointer only when it sets it.
        let finalize_keys = if activate {
            vec![record_key.clone(), active_key.clone()]
        } else {
            vec![record_key.clone()]
        };
        let largest = Deployment {
            cdn_revision: u64::MAX,
            state: State::Deleted as i32,
            ..record.clone()
        };
        let mut finalize = encoded_change_len(&record_key, Some(&largest.encode_to_vec()));
        if activate {
            finalize += encoded_change_len(&active_key, Some(deployment_id.as_bytes()));
        }
        if finalize > self.publisher.bulk_max_bytes {
            return Err(Error::Invalid(format!(
                "a record of {finalize} bytes exceeds the {}-byte bulk cap",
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
        self.transact(&finalize_keys, |found| {
            let mut changes = Vec::new();
            match stored(&found[0])? {
                Some(stored) if stored.is(State::Live) => {}
                Some(_) => changes.push((record_key.clone(), Some(value.clone()))),
                None => {
                    return Err(Error::Invalid(format!(
                        "deployment {deployment_id} has no record"
                    )));
                }
            }
            if activate {
                changes.push((active_key.clone(), Some(deployment_id.into())));
            }
            Ok(changes)
        })
        .await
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
            let hashes: Vec<Hash> = files.iter().map(|f| Hash::of(&f.bytes)).collect();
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

    /// Makes live `deployment_id` the active deployment of `worker_id`; activating an earlier one is a rollback. Only
    /// the record is read: its artifacts are as warm as their last request left them (B-44, B-45). Returns the revision
    /// from which the pointer is readable.
    pub async fn activate(&self, worker_id: &str, deployment_id: &str) -> Result<u64, Error> {
        let record_key = deployment_key(deployment_id)?;
        let active_key = active_key(worker_id)?;
        self.transact(&[record_key, active_key.clone()], |found| {
            match decode(found[0].clone()).map_err(unavailable)? {
                Some(record) if record.worker_id != worker_id => Err(Error::Invalid(format!(
                    "deployment {deployment_id} belongs to another Worker"
                ))),
                // A record from before its settings were checked could not start.
                Some(record) if record.is(State::Live) => match record.settings() {
                    Ok(_) => Ok(vec![(active_key.clone(), Some(deployment_id.into()))]),
                    Err(e) => Err(Error::Invalid(format!(
                        "deployment {deployment_id}: settings: {}",
                        e.message()
                    ))),
                },
                _ => Err(Error::Invalid(format!(
                    "no live deployment {deployment_id}"
                ))),
            }
        })
        .await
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
        let artifacts: Vec<Hash> = files.iter().map(|f| Hash::of(&f.bytes)).collect();
        self.publisher
            .release(ASSETS, deployment_id, &paths, &artifacts)
            .await
    }

    /// Makes `hostname` serve `worker_id`, refused while it serves another Worker. Returns the revision from which the
    /// record is readable.
    pub async fn route(&self, hostname: &str, worker_id: &str) -> Result<u64, Error> {
        let key = host_key(hostname)?;
        active_key(worker_id)?;
        self.transact(std::slice::from_ref(&key), |found| {
            match found[0].as_deref() {
                Some(other) if other != worker_id.as_bytes() => Err(Error::Invalid(format!(
                    "host {hostname} serves another Worker"
                ))),
                Some(_) => Ok(Vec::new()),
                None => Ok(vec![(key.clone(), Some(worker_id.into()))]),
            }
        })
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
    /// [`Error::Invalid`] refusal. It commits the planned changes only while the namespace is still at that revision
    /// (`If-Match` covers every key read), and plans again from the newer head otherwise. A refusal or a plan that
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
                Ok(_) | Err(Error::Invalid(_)) => vec![(keys[0].clone(), found[0].clone())],
                Err(error) => return Err(error.clone()),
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
