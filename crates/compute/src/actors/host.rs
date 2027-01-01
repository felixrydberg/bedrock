//! The actor host (#115 / S-07, `statefull/v2.md` §5 "Inside one host", §6, §8): one instance per actor on this host.
//!
//! - **Acquire.** [`ActorHost::acquire`] returns the awake actor, or claims it through the volume client and starts its
//!   instance, or fails with [`Error::Redirect`] naming the live holder. Each actor has one wake lock, so an `Acquire`
//!   during a wake joins it and a second wake never starts.
//! - **Execution.** A built-in kind starts in the Rust executor and customer code in the sandbox executor, through the
//!   one [`Executor`]/[`Instance`] seam; a built-in kind never calls the sandbox.
//! - **Gates.** [`Awake::invoke`] runs one event at a time across storage awaits (the input gate). Storage calls return
//!   only after their commit's quorum, so a response never precedes its commits (the output gate); a response is also
//!   withheld once the holder stops serving, so an answer from memory never outlives the lease.
//! - **Leases.** The volume client's lease fences a holder cut off from its slots within 4 s; the host then drops the
//!   instance and counts a lease expiry. A volume error drops the instance too, so pages of a commit that failed are
//!   never read again. A key the KMS cannot unwrap for now fails only its event.
//! - **Sleep.** An actor with no event for [`IDLE`] appends `Release` and stops. Neither sleep nor wake touches S3.
//! - **Stop.** A host that stops releases its awake actors ([`ActorHost::stop`]) and redirects to no host in particular,
//!   so their next event wakes them elsewhere without a lease wait (#288).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::{KindLabel, SLOTS};
use bedrock_lib::admin::Admin;
use bedrock_lib::client::event_timeout;
use bedrock_lib::crypto::CryptoError;
use bedrock_lib::replication::log::Watched;
use bedrock_lib::volume as pb;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prost::Message;
use tokio::time::{Instant, sleep};

use super::crypto::{ActorCrypto, crypto_error_to_runtime};
use super::sockets::{Context, Settings};
use super::storage::Storage;
use super::volume::{self, HEARTBEAT, Slot, Writer};
use crate::runtime::{Error, Event, ExecutionSpec, Executor, Instance};

/// An actor with no event for this long sleeps.
pub const IDLE: Duration = Duration::from_secs(10);
/// Bounds KMS unwrap during wake below Gateway's 5 s control deadline so one tenant's hanging KMS
/// fails only that tenant instead of tripping the Compute host's circuit breaker.
const WAKE_CRYPTO_TIMEOUT: Duration = Duration::from_secs(3);
/// Bounds wake-time writer release below Gateway's 5 s control deadline (`client::TIMEOUT`).
const WAKE_CLEANUP_BUDGET: Duration = Duration::from_secs(4);

/// Where an actor's slots are.
#[async_trait]
pub trait Placement: Send + Sync {
    /// The actor's three slot nodes and the topology version they come from.
    async fn slots(&self, actor: &pb::Actor) -> Result<([Slot; SLOTS], u64), Error>;

    /// A claim could not use the selected slots. Refresh obsolete views on the next request, never retry here.
    fn failed(&self, _actor: &pb::Actor, _version: u64, _error: &volume::Error) {}
}

type Latency = Family<KindLabel, Histogram, fn() -> Histogram>;

/// Labelled only by `cell`, `dc` (on the sub-registry) and actor kind.
struct Metrics {
    claim: Latency,
    wake: Latency,
    lateness: Latency,
    expiries: Family<KindLabel, Counter>,
}

impl Metrics {
    fn new(admin: &Admin, cell: &str, dc: &str) -> Self {
        let latency = || Histogram::new(exponential_buckets(0.000_5, 2.0, 16));
        let metrics = Metrics {
            claim: Family::new_with_constructor(latency),
            wake: Family::new_with_constructor(latency),
            lateness: Family::new_with_constructor(latency),
            expiries: Family::default(),
        };
        admin.register_labelled(
            vec![("cell", cell.to_owned()), ("dc", dc.to_owned())],
            |registry| {
                registry.register(
                    "compute_actor_claim_seconds",
                    "Time to reserve, claim and recover an actor's slots",
                    metrics.claim.clone(),
                );
                registry.register(
                    "compute_actor_wake_seconds",
                    "Time from a wake's start until its instance runs",
                    metrics.wake.clone(),
                );
                registry.register(
                    "compute_actor_alarm_lateness_seconds",
                    "Time from the scheduled alarm until its handler starts, including wake time",
                    metrics.lateness.clone(),
                );
                registry.register(
                    "compute_actor_lease_expiries",
                    "Awake actors dropped because their holder stopped serving or their storage failed",
                    metrics.expiries.clone(),
                );
            },
        );
        metrics
    }
}

/// How often a host asks whether the keys of its awake actors were revoked.
pub const REVOCATION_POLL: Duration = Duration::from_millis(250);

/// An actor's wake lock and its awake instance, if any.
type Cell = Arc<tokio::sync::Mutex<Option<Arc<Awake>>>>;
type Key = (String, String);

/// A Compute host's actors.
#[derive(Clone)]
pub struct ActorHost(Arc<Inner>);

struct Inner {
    volume: Arc<volume::Host>,
    placement: Arc<dyn Placement>,
    rust: Arc<dyn Executor>,
    sandbox: Arc<dyn Executor>,
    actors: Mutex<BTreeMap<Key, Cell>>,
    metrics: Metrics,
    sockets: Option<Arc<Settings>>,
    crypto: Arc<ActorCrypto>,
    cell: String,
    stopping: Arc<Watched<bool>>,
}

impl ActorHost {
    /// A host heartbeating through `volume`; built-in kinds run in `rust`, customer code in `sandbox`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        admin: &Admin,
        cell: &str,
        dc: &str,
        volume: Arc<volume::Host>,
        placement: Arc<dyn Placement>,
        rust: Arc<dyn Executor>,
        sandbox: Arc<dyn Executor>,
        crypto: Arc<ActorCrypto>,
    ) -> Self {
        ActorHost(Arc::new(Inner {
            volume,
            placement,
            rust,
            sandbox,
            actors: Mutex::default(),
            metrics: Metrics::new(admin, cell, dc),
            sockets: None,
            crypto,
            cell: cell.to_owned(),
            stopping: Arc::default(),
        }))
    }

    /// Enables Gateway callbacks for this host's event-scoped WebSocket effects.
    pub fn with_sockets(
        mut self,
        admin: &Admin,
        client: Arc<bedrock_lib::client::Client>,
        limits: bedrock_lib::websockets::Limits,
    ) -> Result<Self, tonic::Status> {
        let settings = Settings::new(admin, client, limits)?;
        Arc::get_mut(&mut self.0)
            .ok_or_else(|| {
                tonic::Status::failed_precondition("configure sockets before sharing the host")
            })?
            .sockets = Some(Arc::new(settings));
        Ok(self)
    }

    /// The awake actor: the one already running here, or one claimed and woken now.
    pub async fn acquire(&self, actor: &pb::Actor) -> Result<Arc<Awake>, Error> {
        self.acquire_at(actor, 0).await
    }

    /// Like [`Self::acquire`], ensuring tenant-key ownership lookups observe at least `min_revision`.
    pub async fn acquire_at(
        &self,
        actor: &pb::Actor,
        min_revision: u64,
    ) -> Result<Arc<Awake>, Error> {
        let key = (actor.namespace.clone(), actor.id.clone());
        let cell = self.0.lock().entry(key.clone()).or_default().clone();
        let result = {
            let mut awake = cell.clone().lock_owned().await;
            match awake.as_ref() {
                // The key has no kind: a Durable Object binding that names a built-in actor must not reach it (#206).
                // Answered as when it sleeps, so the caller does not learn that it is awake.
                Some(running) if running.kind != actor.kind => {
                    Err(crate::sandbox::no_namespace(&actor.namespace))
                }
                Some(running) if running.serving() => {
                    // Under the wake lock, so the watcher sees it before it can sleep the actor.
                    running.touch();
                    Ok(running.clone())
                }
                _ if self.0.stopping.get() => Err(Error::Redirect(self.0.elsewhere())),
                _ => {
                    let (host, actor, key, cell) =
                        (self.clone(), actor.clone(), key.clone(), cell.clone());
                    // A cancelled Gateway Wake must not leave a live held claim without an instance/timer.
                    bedrock_lib::ray::spawn(async move {
                        if let Some(stopped) = awake.take() {
                            host.0.expired(&stopped).await;
                        }
                        let woken = host.0.wake(&actor, min_revision).await;
                        if let Ok(woken) = &woken {
                            let cleanup = woken.storage().expect("a newly woken actor has storage");
                            let (writer_changed, storage_fenced) = cleanup.notifiers();
                            let timer = AlarmTimer(tokio::spawn(alarms(
                                Arc::downgrade(&host.0),
                                woken.clone(),
                                writer_changed,
                                storage_fenced,
                            )));
                            // Register before publishing: an expired Acquire can stop a hung alarm under the wake lock.
                            assert!(woken.timer.set(timer.0.abort_handle()).is_ok());
                            *awake = Some(woken.clone());
                            tokio::spawn(watch(
                                Arc::downgrade(&host.0),
                                key.clone(),
                                woken.clone(),
                                cleanup,
                                timer,
                            ));
                        }
                        drop(awake);
                        drop(cell);
                        host.0.forget(&key);
                        woken
                    })
                    .await
                    .map_err(|error| Error::Handler(format!("actor wake failed: {error}")))?
                }
            }
        };
        drop(cell);
        self.0.forget(&key);
        result
    }

    /// Administrative deletion shares the wake lock and input gate with normal events.
    pub async fn delete(&self, actor: &pb::Actor) -> Result<(), Error> {
        let key = (actor.namespace.clone(), actor.id.clone());
        let cell = self.0.lock().entry(key.clone()).or_default().clone();
        let result = {
            let mut current = cell.lock().await;
            let elsewhere = self.0.stopping.get() && current.is_none();
            if let Some(awake) = current.as_ref() {
                let held = awake.storage();
                let storage = awake.unless_revoked(held.as_ref(), awake.stop()).await;
                drop(held);
                *current = None;
                if let Some(storage) = storage {
                    release(storage).await;
                }
            }
            let slots = match elsewhere {
                true => Err(Error::Redirect(self.0.elsewhere())),
                false => self.0.placement.slots(actor).await,
            };
            match slots {
                Ok((slots, version)) => Writer::delete(
                    self.0.volume.clone(),
                    actor.clone(),
                    slots,
                    version,
                    bedrock_lib::wall_ms(),
                )
                .await
                .map_err(|error| {
                    self.0.placement.failed(actor, version, &error);
                    Error::from(error)
                }),
                Err(error) => Err(error),
            }
        };
        drop(cell);
        self.0.forget(&key);
        result
    }

    /// For shutdown: wakes no more actors, lets each awake one finish the events it has and releases it. An event that
    /// arrives meanwhile runs before the release, or waits for it and is then redirected. So the cell's tables must name
    /// this host until then: other hosts redirect to it. An actor still busy after [`bedrock_lib::transport::DRAIN`] is
    /// left to its lease.
    pub async fn stop(&self) {
        self.0.stopping.update(|stopping| *stopping = true);
        let released = async {
            while !self.0.lock().is_empty() {
                sleep(Duration::from_millis(10)).await;
            }
        };
        let drain = bedrock_lib::transport::DRAIN;
        if tokio::time::timeout(drain, released).await.is_err() {
            tracing::warn!(?drain, "actors still running at shutdown keep their leases");
        }
    }

    /// How many actors are awake here.
    pub async fn awake(&self) -> usize {
        let cells: Vec<Cell> = self.0.lock().values().cloned().collect();
        let mut n = 0;
        for cell in cells {
            n += usize::from(cell.lock().await.is_some());
        }
        n
    }

    /// Evicts `(tenant_id, region)` from `DekCache` and stops all awake actors belonging to it.
    pub async fn evict_tenant_region(&self, tenant_id: &str, region: &str) -> usize {
        self.0
            .crypto
            .key_resolver()
            .cache()
            .evict_tenant_region(tenant_id, region);
        let entries: Vec<(Key, Cell)> = self
            .0
            .lock()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let evicted =
            futures_util::future::join_all(entries.into_iter().map(|(key, cell)| async move {
                let mut count = 0usize;
                let storage = {
                    let mut current = cell.lock().await;
                    let matches = current.as_ref().is_some_and(|awake| {
                        awake.actor_keys.tenant_id() == tenant_id
                            && awake.actor_keys.region() == region
                    });
                    if matches {
                        let awake = current.take().expect("matched awake actor");
                        awake.actor_keys.clear_subkeys();
                        if let Some(storage) = awake.storage() {
                            storage.evict_crypto_state();
                        }
                        count = 1;
                        let storage = awake.stop().await;
                        if let Some(storage) = &storage {
                            storage.evict_crypto_state();
                        }
                        storage
                    } else {
                        None
                    }
                };
                if let Some(storage) = storage {
                    release(storage).await;
                }
                drop(cell);
                self.0.forget(&key);
                count
            }))
            .await;
        evicted.into_iter().sum()
    }

    /// Polls revocation status for unique `(tenant_id, region)` pairs of currently awake actors.
    pub async fn poll_revocations(&self) -> usize {
        let cells: Vec<Cell> = self.0.lock().values().cloned().collect();
        let mut pairs = BTreeSet::new();
        for cell in cells {
            // Skip locked cells (e.g. a cold wake in progress); a waking actor fails
            // `unwrap_for_actor` on revocation or is polled on the next tick.
            let Ok(current) = cell.try_lock() else {
                continue;
            };
            if let Some(awake) = current.as_ref() {
                pairs.insert((
                    awake.actor_keys.tenant_id().to_owned(),
                    awake.actor_keys.region().to_owned(),
                ));
            }
        }
        let checks = pairs.into_iter().map(|(tenant_id, region)| async move {
            match self.0.crypto.is_revoked(&tenant_id, &region).await {
                Ok(true) | Err(CryptoError::Revoked { .. }) => {
                    self.evict_tenant_region(&tenant_id, &region).await
                }
                Ok(false) => 0,
                Err(error) => {
                    tracing::warn!(%error, tenant = %tenant_id, region = %region, "revocation poll failed");
                    0
                }
            }
        });
        futures_util::future::join_all(checks)
            .await
            .into_iter()
            .sum()
    }

    /// Spawns a background task polling revocations every `interval` until aborted or the host drops.
    pub fn spawn_revocation_watch(&self, interval: Duration) -> tokio::task::JoinHandle<()> {
        let weak = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            loop {
                sleep(interval).await;
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                ActorHost(inner).poll_revocations().await;
            }
        })
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Key, Cell>> {
        self.actors.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The answer of a host that is stopping: any other host of the cell.
    fn elsewhere(&self) -> pb::Holder {
        pb::Holder {
            cell: self.cell.clone(),
            host: String::new(),
        }
    }

    /// Drops `key`'s wake lock when nobody holds or waits for it and no actor is awake.
    fn forget(&self, key: &Key) {
        let mut actors = self.lock();
        if actors.get(key).is_some_and(|cell| {
            Arc::strong_count(cell) == 1 && cell.try_lock().is_ok_and(|awake| awake.is_none())
        }) {
            actors.remove(key);
        }
    }

    async fn wake(
        self: &Arc<Self>,
        actor: &pb::Actor,
        min_revision: u64,
    ) -> Result<Arc<Awake>, Error> {
        let started = bedrock_lib::monotonic_now();
        let (slots, version) = self.placement.slots(actor).await?;
        let writer_fut = Writer::open(self.volume.clone(), actor.clone(), slots, version);
        let crypto_fut = async {
            tokio::time::timeout(
                WAKE_CRYPTO_TIMEOUT,
                self.crypto.unwrap_for_actor_at(actor, min_revision),
            )
            .await
            .unwrap_or_else(|_| Err(CryptoError::Unavailable("KMS unwrap timed out".into())))
        };
        tokio::pin!(writer_fut, crypto_fut);
        let (writer_res, keys_res) = tokio::select! {
            biased;
            writer_res = &mut writer_fut => match writer_res {
                Err(vol_err) => {
                    self.placement.failed(actor, version, &vol_err);
                    return Err(match vol_err {
                        // As when the actor is awake (#243).
                        volume::Error::WrongKind => crate::sandbox::no_namespace(&actor.namespace),
                        error => error.into(),
                    });
                }
                Ok(writer) => (Ok(writer), crypto_fut.await),
            },
            keys_res = &mut crypto_fut => (writer_fut.await, keys_res),
        };
        let storage = match (writer_res, keys_res) {
            (Ok(writer), Ok(keys)) => Storage::new(writer, keys),
            (Ok(writer), Err(crypto_err)) => {
                let remaining = WAKE_CLEANUP_BUDGET.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    drop(writer);
                } else if tokio::time::timeout(remaining, release_writer(writer))
                    .await
                    .is_err()
                {
                    tracing::debug!("releasing an actor timed out during wake cleanup");
                }
                return Err(crypto_error_to_runtime(crypto_err));
            }
            (Err(vol_err), Ok(_keys)) => {
                self.placement.failed(actor, version, &vol_err);
                return Err(match vol_err {
                    // As when the actor is awake (#243).
                    volume::Error::WrongKind => crate::sandbox::no_namespace(&actor.namespace),
                    error => error.into(),
                });
            }
            (Err(vol_err), Err(crypto_err)) => {
                self.placement.failed(actor, version, &vol_err);
                if matches!(
                    crypto_err,
                    CryptoError::Revoked { .. }
                        | CryptoError::RegionDenied { .. }
                        | CryptoError::Corruption(_)
                ) {
                    return Err(crypto_error_to_runtime(crypto_err));
                }
                return Err(match vol_err {
                    volume::Error::WrongKind => crate::sandbox::no_namespace(&actor.namespace),
                    error => error.into(),
                });
            }
        };
        let kind = KindLabel::of(actor.kind);
        self.metrics
            .claim
            .get_or_create(&kind)
            .observe(started.elapsed().as_secs_f64());
        let spec = ExecutionSpec::Actor {
            actor: actor.clone(),
            storage: storage.clone(),
        };
        let executor = if spec.builtin().is_some() {
            &self.rust
        } else {
            &self.sandbox
        };
        let instance = match executor.start(spec).await {
            Ok(instance) => instance,
            Err(error) => {
                release(storage).await;
                return Err(error);
            }
        };
        self.metrics
            .wake
            .get_or_create(&kind)
            .observe(started.elapsed().as_secs_f64());
        let actor_keys = storage.actor_keys().clone();
        Ok(Arc::new(Awake {
            actor: actor.clone(),
            sockets: self.sockets.clone(),
            socket_event: AtomicU64::new(0),
            kind: actor.kind,
            lateness: self.metrics.lateness.get_or_create(&kind).clone(),
            actor_keys,
            storage: Mutex::new(Some(storage)),
            wall: Mutex::new(instance.wall()),
            workflow: instance.workflow(),
            host: Arc::downgrade(self),
            instance: Arc::new(tokio::sync::Mutex::new(Some(instance))),
            last: Mutex::new(bedrock_lib::monotonic_now()),
            busy: AtomicUsize::new(0),
            timer: OnceLock::new(),
            moved: OnceLock::new(),
            stopped: tokio::sync::Notify::new(),
            #[cfg(feature = "test-support")]
            watch_gate: tokio::sync::Mutex::new(()),
            #[cfg(feature = "test-support")]
            watch_locked: Watched::default(),
        }))
    }

    async fn expired(&self, awake: &Awake) {
        self.metrics
            .expiries
            .get_or_create(&KindLabel::of(awake.kind))
            .inc();
        awake.stop().await;
    }
}

/// Appends `Release` once no other clone of `storage` is left; a fenced writer has nothing to release.
async fn release(storage: Storage) {
    if let Some(writer) = storage.into_writer() {
        release_writer(writer).await;
    }
}

async fn release_writer(writer: Writer) {
    if let Err(error) = writer.release(bedrock_lib::wall_ms()).await {
        tracing::debug!(%error, "releasing an actor failed");
    }
}

/// Sleeps `awake` once idle, and drops it once its holder stops serving.
async fn watch(
    host: Weak<Inner>,
    key: Key,
    awake: Arc<Awake>,
    storage: Storage,
    timer: AlarmTimer,
) {
    // Keep cleanup ownership even if a cancelled or panicked event removes Awake's storage.
    loop {
        if let Some(stopping) = host.upgrade().map(|host| host.stopping.clone()) {
            let stop = stopping.wait_until(|stopping| *stopping);
            let _ = tokio::time::timeout(HEARTBEAT, stop).await;
        }
        #[cfg(feature = "test-support")]
        let _watch = awake.watch_gate.lock().await;
        let Some(host) = host.upgrade() else {
            cleanup(&awake, storage, timer).await;
            return;
        };
        let stop = host.stopping.get();
        let serving = awake.serving();
        if serving && !awake.idle() && !stop {
            continue;
        }
        let cell = { host.lock().get(&key).cloned() };
        let Some(cell) = cell else {
            cleanup(&awake, storage, timer).await;
            return;
        };
        {
            let mut current = cell.lock().await;
            if !current.as_ref().is_some_and(|a| Arc::ptr_eq(a, &awake)) {
                drop(current);
                cleanup(&awake, storage, timer).await;
                return;
            }
            if !awake.serving() {
                timer.0.abort();
                *current = None;
                host.expired(&awake).await;
            } else if stop || awake.idle() {
                #[cfg(feature = "test-support")]
                awake.watch_locked.update(|locked| *locked = true);
                if stop {
                    // The gate is first come, first served: the events already waiting run first. It opens again only
                    // once the actor no longer serves, so that every later event is redirected.
                    let _gate = awake
                        .unless_revoked(Some(&storage), awake.instance.lock())
                        .await;
                    let _ = awake.moved.set(host.elsewhere());
                    drop(awake.take());
                }
                *current = None;
                // Under the wake lock, so a new wake waits for the release and then needs no lease wait.
                drop(awake.stop().await);
            } else {
                continue;
            }
            cleanup(&awake, storage, timer).await;
        }
        drop(cell);
        host.forget(&key);
        return;
    }
}

struct AlarmTimer(tokio::task::JoinHandle<()>);

impl AlarmTimer {
    async fn stop(mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }
}

impl Drop for AlarmTimer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn cleanup(awake: &Awake, storage: Storage, timer: AlarmTimer) {
    timer.stop().await;
    drop(awake.stop().await);
    // A workflow's calls beside the gate hold the storage until they are answered (#281). Every other event is refused at
    // the gate by now.
    let answered = async {
        while awake.busy.load(Ordering::Relaxed) > 0 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    awake.unless_revoked(Some(&storage), answered).await;
    storage.evict_crypto_state();
    // A healthy writer releases even after a local handler failed. A fenced writer refuses.
    release(storage).await;
}

/// A per-instance event-driven alarm timer; parks on `Notify` when no alarm is set and wakes at the alarm deadline
/// (or on any alarm/stop change). Holds only `Notify` handles (never a `Storage` clone) so `release()` can unwrap the
/// writer immediately on hibernation or deletion.
async fn alarms(
    host: Weak<Inner>,
    awake: Arc<Awake>,
    writer_changed: Arc<tokio::sync::Notify>,
    storage_fenced: Arc<tokio::sync::Notify>,
) {
    const RETRY: Duration = Duration::from_millis(100);
    const MAX_SLEEP: Duration = Duration::from_secs(5);
    let mut previous = None;
    let mut backoff = RETRY;
    let mut retry = bedrock_lib::monotonic_now();
    loop {
        if host.upgrade().is_none() || !awake.serving() {
            return;
        }
        let at = awake.alarm_ms();
        if at != previous {
            previous = at;
            backoff = RETRY;
            retry = bedrock_lib::monotonic_now();
        }
        let Some(at) = at else {
            let stopped = awake.stopped.notified();
            let changed = writer_changed.notified();
            let fenced = storage_fenced.notified();
            tokio::pin!(stopped, changed, fenced);
            stopped.as_mut().enable();
            changed.as_mut().enable();
            fenced.as_mut().enable();
            if !awake.serving() {
                return;
            }
            if awake.alarm_ms().is_some() {
                continue;
            }
            tokio::select! {
                biased;
                () = stopped => return,
                () = fenced => return,
                () = changed => continue,
            }
        };
        let now_wall = bedrock_lib::wall_ms();
        let now_mono = bedrock_lib::monotonic_now();
        let wait_wall = Duration::from_millis(at.saturating_sub(now_wall));
        let wait_retry = retry.saturating_duration_since(now_mono);
        let delay = wait_wall.max(wait_retry);
        if !delay.is_zero() {
            let wake_at = now_mono + delay.min(MAX_SLEEP);
            let stopped = awake.stopped.notified();
            let changed = writer_changed.notified();
            let fenced = storage_fenced.notified();
            tokio::pin!(stopped, changed, fenced);
            stopped.as_mut().enable();
            changed.as_mut().enable();
            fenced.as_mut().enable();
            if !awake.serving() {
                return;
            }
            if awake.alarm_ms() != Some(at) {
                continue;
            }
            tokio::select! {
                biased;
                () = stopped => return,
                () = fenced => return,
                () = changed => continue,
                () = tokio::time::sleep_until(wake_at) => continue,
            }
        }
        if let Err(error) = awake.alarm(at).await {
            tracing::debug!(%error, "actor alarm attempt failed");
        }
        // Even an Ok handler that forgot its clear must not hot-loop.
        retry = bedrock_lib::monotonic_now() + backoff;
        backoff = (backoff * 2).min(MAX_SLEEP);
    }
}

/// An awake actor on this host.
pub struct Awake {
    actor: pb::Actor,
    sockets: Option<Arc<Settings>>,
    socket_event: AtomicU64,
    kind: i32,
    lateness: Histogram,
    /// Retained independently of `storage` so revocation still matches while cleanup runs.
    actor_keys: Arc<super::crypto::ActorKeyRing>,
    /// `None` once stopped.
    storage: Mutex<Option<Storage>>,
    /// [`Instance::wall`] as of the last event, readable while the next one holds the gate.
    wall: Mutex<Option<std::time::Duration>>,
    /// [`Instance::workflow`].
    workflow: Option<String>,
    /// The host it is awake on, to delete an actor that is [`Instance::finished`].
    host: Weak<Inner>,
    /// The input gate: one event at a time. `None` once stopped.
    instance: Arc<tokio::sync::Mutex<Option<Box<dyn Instance>>>>,
    last: Mutex<Instant>,
    busy: AtomicUsize,
    timer: OnceLock<tokio::task::AbortHandle>,
    /// Where an event goes that this host acquired the actor for, but released it before the event reached the gate.
    moved: OnceLock<pb::Holder>,
    stopped: tokio::sync::Notify,
    #[cfg(feature = "test-support")]
    watch_gate: tokio::sync::Mutex<()>,
    #[cfg(feature = "test-support")]
    watch_locked: Watched<bool>,
}

impl Awake {
    /// Holds the lifecycle watcher before it can take the wake lock.
    #[cfg(feature = "test-support")]
    pub async fn pause_watcher(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.watch_gate.lock().await
    }

    /// Waits until the lifecycle watcher holds the wake lock.
    #[cfg(feature = "test-support")]
    pub async fn wait_watcher_locked(&self) {
        self.watch_locked.wait_until(|locked| *locked).await;
    }

    fn alarm_ms(&self) -> Option<u64> {
        self.storage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(Storage::alarm_ms)
    }

    fn storage(&self) -> Option<Storage> {
        self.storage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
    /// The answer to an event that finds no storage.
    fn gone(&self) -> Error {
        match self.moved.get() {
            Some(holder) => Error::Redirect(holder.clone()),
            None => Error::Volume(volume::Error::Fenced(
                "the instance no longer serves".into(),
            )),
        }
    }
    /// Stops serving.
    fn take(&self) -> Option<Storage> {
        self.storage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
    /// Whether this holder may still answer: not stopped, and its writer still serving.
    pub fn serving(&self) -> bool {
        self.storage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(Storage::serving)
    }

    pub(crate) async fn wait_stopped(&self, storage: &Storage) {
        let stopped = self.stopped.notified();
        tokio::pin!(stopped);
        stopped.as_mut().enable();
        if !self.serving() {
            return;
        }
        tokio::select! {
            biased;
            () = stopped => {},
            () = storage.wait_stopped() => {},
        }
    }

    fn touch(&self) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = bedrock_lib::monotonic_now();
    }

    fn idle(&self) -> bool {
        self.busy.load(Ordering::Relaxed) == 0
            && self
                .last
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .elapsed()
                >= IDLE
    }

    /// Runs one event; its response leaves only after its commits and while this holder serves. A caller that goes away
    /// takes its event along only while that waits for the input gate: one that runs finishes, as stopping it would stop
    /// the actor under every other caller (#286). A handler that panics, or runs longer than any caller waits, may leave
    /// the instance's memory ahead of or behind its commits, so the actor stops and the next `Acquire` wakes it again
    /// from its slots.
    pub async fn invoke(self: &Arc<Self>, payload: Vec<u8>) -> Result<Vec<u8>, Error> {
        self.request(pb::InvokeRequest {
            payload,
            ..Default::default()
        })
        .await
    }

    /// [`Awake::invoke`] with the owner and callers the request carries.
    pub async fn request(self: &Arc<Self>, request: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        self.event(Event::Request(Box::new(request))).await
    }

    /// A Wake hint: stale, duplicate and future alarms do nothing. Validation shares the request input gate.
    pub async fn alarm(self: &Arc<Self>, at_ms: u64) -> Result<(), Error> {
        self.event(Event::Alarm(at_ms)).await.map(|_| ())
    }

    pub fn socket(
        self: &Arc<Self>,
        event: pb::SocketEvent,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, Error>> {
        self.event(Event::Socket(Box::new(event)))
    }

    fn event(
        self: &Arc<Self>,
        event: Event,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, Error>> {
        // Bound the future type exposed to simulated callers with nested task/time adapters.
        Box::pin(async move {
            self.busy.fetch_add(1, Ordering::Relaxed);
            let busy = Busy {
                awake: self.clone(),
                armed: false,
            };
            if let (Event::Request(request), Some(tenant)) = (&event, &self.workflow)
                && request.rpc == bedrock_lib::workflow::RPC
            {
                // Its own task: a commit that is dropped fences the storage, under a running step.
                let call = self.clone().beside(request.clone(), tenant.clone(), busy);
                return bedrock_lib::ray::spawn(call).await.unwrap_or_else(|error| {
                    Err(Error::Handler(format!("the call failed: {error}")))
                });
            }
            let arrived = bedrock_lib::monotonic_now();
            let gate = self.instance.clone().lock_owned();
            let wall = *self.wall.lock().unwrap_or_else(PoisonError::into_inner);
            // A queued event is refused at its own deadline; the event ahead of it keeps the gate.
            let wait = match &event {
                Event::Request(_) => wall,
                // Its Gateway has given up by then and closed the socket. Its cancelled call drops the event sooner,
                // unless their connection broke without a word.
                Event::Socket(_) => self
                    .sockets
                    .as_ref()
                    .map(|settings| Duration::from_millis(settings.limits.recovery_ms)),
                Event::Alarm(_) => None,
            };
            let instance = match wait {
                Some(wait) => tokio::time::timeout(
                    (arrived + wait).saturating_duration_since(bedrock_lib::monotonic_now()),
                    gate,
                )
                .await
                .map_err(|_| Error::Handler(crate::sandbox::BUSY.into()))?,
                None => gate.await,
            };
            // Its own task, so that only the wait above ends with the caller.
            bedrock_lib::ray::spawn(Box::pin(self.clone().run(event, arrived, instance, busy)))
                .await
                .unwrap_or_else(|error| Err(Error::Handler(format!("the event failed: {error}"))))
        })
    }

    /// Runs a workflow instance's call as one transaction beside the input gate (#281). One that ends the current run
    /// stops the event that is at it.
    async fn beside(
        self: Arc<Self>,
        request: Box<pb::InvokeRequest>,
        tenant: String,
        _busy: Busy,
    ) -> Result<Vec<u8>, Error> {
        let fenced = |why: &str| Error::Volume(volume::Error::Fenced(why.into()));
        if request.owner != tenant {
            return Err(crate::sandbox::no_namespace(&self.actor.namespace));
        }
        let call = serde_json::from_slice(&request.payload)
            .map_err(|e| Error::Handler(format!("not a workflow call: {e}")))?;
        let storage = self.storage().ok_or_else(|| self.gone())?;
        // An event that takes the gate only after this transaction belongs to the run that it starts.
        let run = storage.sql_moving_alarm(None, |tx| {
            // Read here, after the wait for the storage: a retention counts from its commit.
            let now = bedrock_lib::wall_ms();
            let (reply, alarm) = crate::sandbox::workflow::call(tx, &call, now)?;
            Ok(((reply, self.instance.try_lock().is_err()), alarm))
        });
        let (reply, held) = tokio::time::timeout(event_timeout(self.kind), run)
            .await
            .map_err(|_| fenced("the call ran longer than any caller waits"))??
            .map_err(|e| Error::Handler(format!("SQL: {e}")))?;
        // Not `self.serving()`: the call is committed also if another one has stopped the actor since.
        if !storage.serving() {
            return Err(fenced("the writer stopped serving during the call"));
        }
        // Before the stop: the writer is released only once no clone is left.
        drop(storage);
        use bedrock_lib::workflow::{Reply, Request};
        if matches!(call, Request::Terminate | Request::Restart)
            && reply == Reply::Done
            && held
            && self.instance.try_lock().is_err()
        {
            drop(self.stop().await);
        }
        Ok(pb::HttpResponse {
            status: 200,
            body: serde_json::to_vec(&reply).expect("a reply is JSON"),
            ..Default::default()
        }
        .encode_to_vec())
    }

    /// Runs `event` behind the input gate, which `instance` holds.
    async fn run(
        self: Arc<Self>,
        event: Event,
        arrived: Instant,
        instance: tokio::sync::OwnedMutexGuard<Option<Box<dyn Instance>>>,
        mut busy: Busy,
    ) -> Result<Vec<u8>, Error> {
        let finished;
        let result = {
            let mut instance = instance;
            // Register before checking serving, so stop cannot miss an alarm entering its handler.
            let stopped = self.stopped.notified();
            tokio::pin!(stopped);
            stopped.as_mut().enable();
            let result = match instance.as_mut() {
                Some(instance) if self.serving() => {
                    // Only once the event runs: a caller cancelled while queued at the gate leaves the actor alone.
                    match event {
                        Event::Alarm(at)
                            if at > bedrock_lib::wall_ms() || self.alarm_ms() != Some(at) =>
                        {
                            Ok(Vec::new())
                        }
                        event => {
                            busy.armed = true;
                            if let Event::Alarm(at) = &event {
                                self.lateness.observe(
                                    bedrock_lib::wall_ms().saturating_sub(*at) as f64 / 1000.0,
                                );
                            }
                            // Ordinary requests drain across administrative stop, as before S-15.
                            let cancellable = !matches!(event, Event::Request(_));
                            // A built-in actor has no limit of its own, e.g. on a write stuck in its quorum.
                            let limit = (!matches!(event, Event::Alarm(_)))
                                .then(|| event_timeout(self.kind));
                            // Boxed: it is large, and each layer below would copy it on the stack.
                            let execute = Box::pin(async {
                                let storage = self.storage().ok_or_else(|| {
                                    Error::Volume(volume::Error::Fenced(
                                        "the instance no longer serves".into(),
                                    ))
                                })?;
                                // The instance mutex serializes event numbers, including across storage awaits.
                                let number = self
                                    .socket_event
                                    .load(Ordering::Relaxed)
                                    .checked_add(1)
                                    .ok_or_else(|| {
                                        Error::Handler("actor event number exhausted".into())
                                    })?;
                                self.socket_event.store(number, Ordering::Relaxed);
                                let socket_event = matches!(event, Event::Socket(_));
                                let mut context = Context::new(
                                    &self.actor,
                                    &storage,
                                    self.sockets.as_deref(),
                                    number,
                                    &self,
                                );
                                let result = async {
                                    context.prepare(&event).await?;
                                    instance.refresh().await?;
                                    // Before the event, which others may queue behind.
                                    *self.wall.lock().unwrap_or_else(PoisonError::into_inner) =
                                        instance.wall();
                                    match &event {
                                        Event::Request(request) => {
                                            instance.arrived(arrived, request)
                                        }
                                        _ => instance.arrived(arrived, &Default::default()),
                                    }
                                    instance.event(event, &mut context).await
                                }
                                .await;
                                context.finish(result, socket_event).await
                            });
                            let execute = async {
                                match limit {
                                    Some(limit) => tokio::time::timeout(limit, execute)
                                        .await
                                        .unwrap_or_else(|_| {
                                            Err(Error::Volume(volume::Error::Fenced(
                                                "the event ran longer than any caller waits".into(),
                                            )))
                                        }),
                                    None => execute.await,
                                }
                            };
                            if cancellable {
                                tokio::select! {
                                    biased;
                                    () = &mut stopped => Err(Error::Volume(volume::Error::Fenced(
                                        "the host stopped the actor during its event".into(),
                                    ))),
                                    result = execute => result,
                                }
                            } else {
                                execute.await
                            }
                        }
                    }
                }
                _ => Err(self.gone()),
            };
            finished = result.is_ok() && instance.as_ref().is_some_and(|i| i.finished());
            // Before the gate opens: a queued event must not run on an instance a stopped handler may still change.
            if stops(&result) {
                drop(self.take());
            }
            match result {
                Ok(_) if !self.serving() => Err(Error::Volume(volume::Error::Fenced(
                    "the writer stopped serving during the call".into(),
                ))),
                other => other,
            }
        };
        busy.armed = false;
        drop(busy);
        // A handler stopped by a limit may still be changing the instance, so its wake ends too.
        if stops(&result) {
            self.stop().await;
        }
        // Its own task: the delete stops this actor, which waits for its timer. Nothing leaves that state, so whoever
        // holds the actor may delete it; after a failure or a redirect its alarm comes here again.
        if finished && let Some(host) = self.host.upgrade() {
            let actor = self.actor.clone();
            tokio::spawn(async move {
                if let Err(error) = ActorHost(host).delete(&actor).await {
                    tracing::warn!(%error, "a finished workflow instance was not deleted");
                }
            });
        }
        result
    }

    /// Waits for `done`, polling meanwhile whether the actor's key was revoked, as the host's own poll skips an actor
    /// whose wake lock is held. A revoked actor loses its keys and storage at once, under the event still running.
    async fn unless_revoked<T>(
        &self,
        storage: Option<&Storage>,
        done: impl Future<Output = T>,
    ) -> T {
        tokio::pin!(done);
        let revoked = async {
            loop {
                sleep(REVOCATION_POLL).await;
                let Some(host) = self.host.upgrade() else {
                    continue;
                };
                let (tenant, region) = (self.actor_keys.tenant_id(), self.actor_keys.region());
                if let Ok(true) | Err(CryptoError::Revoked { .. }) =
                    host.crypto.is_revoked(tenant, region).await
                {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            out = &mut done => return out,
            () = revoked => {}
        }
        drop(self.take());
        self.actor_keys.clear_subkeys();
        if let Some(storage) = storage {
            storage.evict_crypto_state();
        }
        self.stopped.notify_waiters();
        done.await
    }

    /// Drops the instance and returns the storage, once no event runs.
    async fn stop(&self) -> Option<Storage> {
        // Stop serving before cancellation: a timer finishing its own failed event may abort itself at the gate.
        let storage = self.take();
        // Wake hints can run outside the holder timer; cancel their handler before waiting for the gate.
        self.stopped.notify_waiters();
        if let Some(timer) = self.timer.get() {
            timer.abort();
        }
        let instance = self.instance.lock().await.take();
        drop(instance);
        storage
    }
}

/// Whether an event that ended with `result` ends the actor's wake: its instance may be ahead of or behind its commits.
/// Not for want of a key: nothing was read or written then, and another wake needs the same KMS.
fn stops<T>(result: &Result<T, Error>) -> bool {
    match result {
        Err(Error::Volume(error)) => !matches!(error, volume::Error::NoKey(_)),
        Err(Error::Limit(_)) => true,
        _ => false,
    }
}

/// One event: on every exit it leaves the busy count and marks the actor used. An event dropped while armed (its
/// handler panicked) takes the storage, so the actor stops serving.
struct Busy {
    awake: Arc<Awake>,
    armed: bool,
}

impl Drop for Busy {
    fn drop(&mut self) {
        if self.armed {
            drop(self.awake.take());
        }
        self.awake.touch();
        self.awake.busy.fetch_sub(1, Ordering::Relaxed);
    }
}
