//! Deployments and the deploy control plane (#97 / B-50, `feature-drafts.md` §4 decision 17).
//!
//! A deployment is one immutable revision of a Worker: an optional Worker bundle, an optional asset set (path rows in the
//! CDN's `deployments` namespace) and a routing config. Its records live in Quicksilver's `deployments` namespace:
//!
//! | Key | Value |
//! |---|---|
//! | `deployment/{deployment_id}` | [`Deployment`] |
//! | `worker/{worker_id}/active` | the active `deployment_id` |
//!
//! [`Deployer::deploy`] publishes to the CDN (B-33), optionally waits for readiness (B-45), then writes the record and,
//! when asked, the active pointer. Quicksilver therefore only names deployments whose rows and ref keys exist.
//! [`Deployer::activate`] (also rollback) and [`Deployer::delete`] change Quicksilver in transactions: each reads its keys
//! at one revision of the namespace and commits only while the namespace is still at that revision (`If-Match`), so a
//! rollback to a deployment and its delete never both succeed. Delete removes the record, then releases its CDN keys.
//! Every step is keyed by `deployment_id` and converges when rerun after a failure or a kill.
//!
//! Sending a deployment's cron schedules to its Worker's cron actor on activation is added with that actor (S-13, #121).

use std::pin::Pin;
use std::time::Duration;

use prost::Message;
use tonic::Status;

use crate::cdn::{self, Changes, Error, File, Hash, Publisher, retry};
use crate::client::{Client, Found, Location};
use crate::datasets::capabilities::QUICKSILVER;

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
    /// Runtime settings, bindings and env and secret references, opaque until S-10 (#118) defines them.
    #[prost(bytes = "vec", tag = "7")]
    pub settings: Vec<u8>,
}

impl Deployment {
    pub fn bundle(&self) -> Option<Hash> {
        Some(Hash(self.bundle.as_slice().try_into().ok()?))
    }

    /// The record without what a publish fills in, to compare a rerun with what an earlier run stored.
    fn requested(&self) -> Self {
        Deployment {
            cdn_revision: 0,
            ..self.clone()
        }
    }
}

/// `deployment/{deployment_id}`.
pub fn deployment_key(deployment_id: &str) -> Result<Vec<u8>, Error> {
    id("deployment", deployment_id)?;
    Ok(format!("deployment/{deployment_id}").into_bytes())
}

/// `worker/{worker_id}/active`.
pub fn active_key(worker_id: &str) -> Result<Vec<u8>, Error> {
    id("worker", worker_id)?;
    Ok(format!("worker/{worker_id}/active").into_bytes())
}

fn id(kind: &str, id: &str) -> Result<(), Error> {
    if id.is_empty() || id.contains('/') {
        return Err(Error::Invalid(format!(
            "{kind} ID is empty or contains '/'"
        )));
    }
    Ok(())
}

/// `deployment/{deployment_id}` at `min_revision` or later, or `None` when there is none.
pub async fn get(
    client: &Client,
    deployment_id: &str,
    min_revision: u64,
) -> Result<Option<Deployment>, Status> {
    let key = deployment_key(deployment_id).map_err(|e| Status::invalid_argument(e.to_string()))?;
    decode(read(client, &key, min_revision).await?.value)
}

/// The `deployment_id` active for `worker_id` at `min_revision` or later, or `None` when there is none.
pub async fn active(
    client: &Client,
    worker_id: &str,
    min_revision: u64,
) -> Result<Option<String>, Status> {
    let key = active_key(worker_id).map_err(|e| Status::invalid_argument(e.to_string()))?;
    utf8(read(client, &key, min_revision).await?.value)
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
    value
        .map(|v| Deployment::decode(v.as_slice()).map_err(|e| Status::data_loss(e.to_string())))
        .transpose()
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

/// One deploy.
pub struct Deploy<'a> {
    /// A new UUID per deployment; a rerun passes the same one.
    pub deployment_id: &'a str,
    /// The record to write; [`Deployer::deploy`] fills in `bundle` and `cdn_revision`.
    pub record: Deployment,
    /// The assets, each with its path, and at most one Worker bundle, without one.
    pub files: &'a [File],
    pub wait: Option<Wait>,
    /// Makes the deployment active in the same transaction as its record.
    pub activate: bool,
}

/// Transactions planned again after a conflict before a step fails as unavailable.
const PLANS: u32 = 16;

/// Publishes, activates, rolls back and deletes deployments.
///
/// Callers never run a delete of a deployment while a deploy of the same `deployment_id` can still be running: the
/// deploy could write its record after the delete released its artifacts. Deploys and activations of any deployments
/// and deletes of other deployments may run concurrently, from any number of callers.
pub struct Deployer {
    pub client: Client,
    /// Its bulks also commit the Quicksilver transactions.
    pub publisher: Publisher,
}

impl Deployer {
    /// Publishes `deploy.files`, waits for them when asked, then writes the record and, with `activate`, makes it active.
    /// A rerun publishes again and keeps the record an earlier run stored. Returns the Quicksilver revision from which
    /// the record (and the active pointer, when asked) is readable.
    pub async fn deploy(&self, deploy: Deploy<'_>) -> Result<u64, Error> {
        let Deploy {
            deployment_id,
            mut record,
            files,
            wait,
            activate,
        } = deploy;
        let mut bundles = files.iter().filter(|f| f.path.is_none());
        record.bundle = bundles
            .next()
            .map_or_else(Vec::new, |f| Hash::of(&f.bytes).0.to_vec());
        if bundles.next().is_some() {
            return Err(Error::Invalid(
                "a deployment has at most one Worker bundle".into(),
            ));
        }
        let record_key = deployment_key(deployment_id)?;
        let active_key = active_key(&record.worker_id)?;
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
        let value = record.encode_to_vec();
        self.transact(&[record_key.clone(), active_key.clone()], |found| {
            let mut changes = Vec::new();
            match decode(found[0].clone()).map_err(unavailable)? {
                // Records are immutable: an earlier run's stands, its rows readable from its own revision.
                Some(stored) if stored.requested() == record.requested() => {}
                Some(_) => {
                    return Err(Error::Invalid(format!(
                        "deployment {deployment_id} exists with another record"
                    )));
                }
                None => changes.push((record_key.clone(), Some(value.clone()))),
            }
            if activate && found[1].as_deref() != Some(deployment_id.as_bytes()) {
                changes.push((active_key.clone(), Some(deployment_id.into())));
            }
            Ok(changes)
        })
        .await
    }

    /// Makes `deployment_id` the active deployment of its Worker; activating an earlier one is a rollback. Only the
    /// record is read: its artifacts are as warm as their last request left them (B-44, B-45). Returns the revision
    /// from which the pointer is readable.
    pub async fn activate(&self, worker_id: &str, deployment_id: &str) -> Result<u64, Error> {
        let record_key = deployment_key(deployment_id)?;
        let active_key = active_key(worker_id)?;
        self.transact(&[record_key, active_key.clone()], |found| {
            match decode(found[0].clone()).map_err(unavailable)? {
                Some(record) if record.worker_id == worker_id => {}
                Some(_) => {
                    return Err(Error::Invalid(format!(
                        "deployment {deployment_id} belongs to another Worker"
                    )));
                }
                None => return Err(Error::Invalid(format!("no deployment {deployment_id}"))),
            }
            Ok(if found[1].as_deref() == Some(deployment_id.as_bytes()) {
                Vec::new()
            } else {
                vec![(active_key.clone(), Some(deployment_id.into()))]
            })
        })
        .await
    }

    /// Removes the record of `deployment_id`, refused while it is active, then releases `files`, the same files its
    /// deploy published. Returns the release's CDN revision.
    pub async fn delete(&self, deployment_id: &str, files: &[File]) -> Result<u64, Error> {
        let record_key = deployment_key(deployment_id)?;
        let stored = retry(|| async {
            let found = read(&self.client, &record_key, 0)
                .await
                .map_err(unavailable)?;
            decode(found.value).map_err(unavailable)
        })
        .await?;
        // A rerun after the record went finds none and only releases.
        if let Some(stored) = stored {
            let active_key = active_key(&stored.worker_id)?;
            self.transact(&[record_key.clone(), active_key], |found| {
                if found[0].is_none() {
                    return Ok(Vec::new());
                }
                if found[1].as_deref() == Some(deployment_id.as_bytes()) {
                    return Err(Error::Invalid(format!(
                        "deployment {deployment_id} is active"
                    )));
                }
                Ok(vec![(record_key.clone(), None)])
            })
            .await?;
        }
        let paths: Vec<String> = files.iter().filter_map(|f| f.path.clone()).collect();
        let artifacts: Vec<Hash> = files.iter().map(|f| Hash::of(&f.bytes)).collect();
        self.publisher
            .release(ASSETS, deployment_id, &paths, &artifacts)
            .await
    }

    /// Reads `keys` at one revision of the namespace, has `plan` turn their values into changes, and commits those
    /// only while the namespace is still at that revision; planned again from the newer head otherwise. No changes
    /// commit nothing. Returns the revision from which the planned state is readable.
    async fn transact(
        &self,
        keys: &[Vec<u8>],
        mut plan: impl FnMut(&[Option<Vec<u8>>]) -> Result<Changes, Error>,
    ) -> Result<u64, Error> {
        let mut at = 0;
        for _ in 0..PLANS {
            let (revision, found) = self.snapshot(keys, at).await?;
            let changes = plan(&found)?;
            if changes.is_empty() {
                return Ok(revision);
            }
            // A lost acknowledgment retries with the same expectation, finds the namespace moved on, and plans again:
            // the second plan sees its own write and changes nothing.
            match retry(|| {
                self.publisher
                    .bulks
                    .commit(QUICKSILVER, NAMESPACE, changes.clone(), Some(revision))
            })
            .await
            {
                Err(Error::Conflict(head)) => at = head,
                result => return result,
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

fn unavailable(status: Status) -> Error {
    Error::Unavailable(status.to_string())
}

#[cfg(test)]
#[path = "../tests/unit/deploy.rs"]
mod tests;
