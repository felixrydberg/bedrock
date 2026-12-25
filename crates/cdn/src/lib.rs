//! `bedrock-cdn`: hosts the `cdn` dataset (retention metadata) and artifact bytes.

pub mod artifact_storage;
pub mod artifact_transfer;
pub mod gc;
pub mod retention;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::datasets::{self, Registry};
use bedrock_lib::health::storage::StorageHealth;
use bedrock_lib::health::{fallback, protection};
use bedrock_lib::membership;
use bedrock_lib::node::{self, ConfigError, NodeConfig, ServiceConfig};
use bedrock_lib::reconciliation::{self, Reconciler};
use bedrock_lib::s3::S3Config;
use serde::Deserialize;

use crate::artifact_storage::{Artifacts, CacheStorage, Origin};
use crate::artifact_transfer::{
    ArtifactTransferServer, ReadinessServer, Retrieval, RetrievalServer, Transfer,
};

pub const DATASETS: &[&str] = &[datasets::capabilities::CDN];

#[derive(Clone, Deserialize)]
pub struct CdnConfig {
    #[serde(flatten)]
    pub service: ServiceConfig,
    /// The bucket artifacts live in, under `artifacts/{sha256}`. Required outside simulation.
    #[serde(default)]
    pub s3: Option<S3Config>,
    /// The local artifact cache on disk, in MiB, in `data_dir/cdn-artifacts`.
    #[serde(default = "default_cache_mb")]
    pub cache_mb: u64,
    /// Which [`CacheStorage`] holds the local artifact cache.
    #[serde(default)]
    pub cache_engine: CacheEngine,
    /// How long a retained artifact stays in L2 after its last use (#92 / B-44).
    #[serde(default = "default_idle_window_s")]
    pub idle_window_s: u64,
    /// S3 garbage collection, set only on the designated cell's nodes (#92 / B-44).
    #[serde(default)]
    pub gc: Option<gc::GcConfig>,
    /// The optional in-memory L1 that retrieval reads first, in MiB; 0 leaves it out (#94 / B-46).
    #[serde(default)]
    pub l1_mb: u64,
}

/// The artifact cache's engine (#95 / B-47); both store under `data_dir/cdn-artifacts`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheEngine {
    /// Foyer's memory and disk tiers.
    #[default]
    Foyer,
    /// One plain file per artifact.
    Filesystem,
}

fn default_cache_mb() -> u64 {
    10 * 1024
}

fn default_idle_window_s() -> u64 {
    24 * 3600
}

impl From<ServiceConfig> for CdnConfig {
    fn from(service: ServiceConfig) -> Self {
        CdnConfig {
            service,
            s3: None,
            cache_mb: default_cache_mb(),
            cache_engine: CacheEngine::default(),
            idle_window_s: default_idle_window_s(),
            gc: None,
            l1_mb: 0,
        }
    }
}

impl AsRef<NodeConfig> for CdnConfig {
    fn as_ref(&self) -> &NodeConfig {
        &self.service.node
    }
}

impl fmt::Debug for CdnConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CdnConfig")
            .field("service", &self.service)
            .field("s3", &self.s3)
            .field("cache_mb", &self.cache_mb)
            .field("cache_engine", &self.cache_engine)
            .field("idle_window_s", &self.idle_window_s)
            .field("gc", &self.gc)
            .field("l1_mb", &self.l1_mb)
            .finish()
    }
}

/// How often the holders' prewarming and repair pass runs (#82 / B-34).
const PREWARM: Duration = Duration::from_secs(1);
/// The artifact cache's memory tier, in MiB.
// ponytail: fixed; make it a setting when a deployment needs another size.
#[cfg(not(madsim))]
const CACHE_MEMORY_MB: u64 = 256;

/// Artifacts in the configured bucket through the configured cache, or in the shared in-memory model in simulation
/// builds.
async fn artifacts(
    node: &NodeConfig,
    s3: Option<&S3Config>,
    cache_mb: u64,
    cache_engine: CacheEngine,
    health: Arc<StorageHealth>,
) -> Result<Artifacts, ConfigError> {
    #[cfg(not(madsim))]
    let (origin, cache): (Arc<dyn Origin>, Arc<dyn CacheStorage>) = {
        let s3 = s3.ok_or_else(|| ConfigError("bedrock-cdn needs [s3] for artifacts".into()))?;
        let store = bedrock_lib::s3::amazon_s3(s3).map_err(|e| ConfigError(e.to_string()))?;
        let dir = node.data_dir.join("cdn-artifacts");
        // ponytail: switching engines leaves the other engine's files in `dir`; delete them by hand.
        let cache: Arc<dyn CacheStorage> = match cache_engine {
            CacheEngine::Foyer => Arc::new(
                artifact_storage::Foyer::open(&dir, CACHE_MEMORY_MB, cache_mb)
                    .await
                    .map_err(|e| ConfigError(format!("opening the artifact cache: {e}")))?,
            ),
            CacheEngine::Filesystem => Arc::new(
                artifact_storage::Filesystem::open(&dir, cache_mb)
                    .map_err(|e| ConfigError(format!("opening the artifact cache: {e}")))?,
            ),
        };
        (
            Arc::new(artifact_storage::S3::new(store.clone(), Some(store))),
            cache,
        )
    };
    #[cfg(madsim)]
    let (origin, cache): (Arc<dyn Origin>, Arc<dyn CacheStorage>) = {
        let _ = (s3, cache_mb, cache_engine);
        // A harness's faulty S3 and cache (#85 / B-59), or a fault-free shared bucket and a fresh cache.
        use bedrock_lib::sim::artifacts as sim;
        match (sim(None), sim(Some(&node.data_dir))) {
            (Some(origin), Some(cache)) => (origin, cache),
            _ => (
                artifact_storage::Memory::shared(),
                Arc::new(artifact_storage::Memory::default()),
            ),
        }
    };
    Ok(Artifacts::new(origin, cache, health))
}

/// This cell's members and the `cdn` placement directory, as `view` has them.
fn placement(view: Arc<membership::View>) -> retention::Placement {
    Box::new(move || {
        let members = view.members().map_err(|e| e.to_string())?;
        let directory = view
            .directory(datasets::capabilities::CDN)
            .map_err(|e| e.to_string())?;
        Ok((members, directory))
    })
}

/// Runs the node until Ctrl-C or SIGTERM. `main` and the simulation both start here.
/// If the enabled CDN engine cannot open or is unhealthy at startup, its ranges are not followed and the node stays
/// unready until restart; one that damage stopped opening starts empty and quarantined instead, and rebuilds. Configuration, admin startup, registry and relay session initialization errors are returned.
pub async fn run(config: impl Into<CdnConfig>) -> Result<(), ConfigError> {
    let CdnConfig {
        service: config,
        s3,
        cache_mb,
        cache_engine,
        idle_window_s,
        gc,
        l1_mb,
    } = config.into();
    config.validate()?;
    if let Some(gc) = &gc {
        gc.validate().map_err(ConfigError)?;
    }
    if idle_window_s == 0 {
        return Err(ConfigError("idle_window_s must be positive".into()));
    }
    tracing::info!(node_id = %config.node.node_id, datasets = ?config.datasets, "starting bedrock-cdn");
    let admin = node::start_admin(&config.node).await?;
    let storage = StorageHealth::new(&admin);
    // Pushed ranges apply through the replication handles, which keep working while B-22 rebuilds a dataset.
    let mut replication = std::collections::BTreeMap::new();
    let datasets = Registry::open(DATASETS, &config.datasets, |dataset| {
        let engine = datasets::open_engine(&config.node.data_dir, dataset)?;
        replication.insert(
            dataset,
            storage.wrap_replication(dataset, "engine", engine.clone()),
        );
        Ok(storage.wrap(dataset, "engine", engine))
    })?;
    // Relays push the `cdn` ranges this node owns, like Quicksilver's (§4 decision 14).
    let mut ranged = std::collections::BTreeMap::new();
    for instance in datasets.iter() {
        let name = instance.dataset;
        match &instance.engine {
            // A quarantined dataset still joins: its rebuild refills it through this session.
            Ok(engine) if engine.health().is_ok() || storage.unhealthy().contains(name) => {
                ranged.insert(name.to_owned(), replication[name].clone());
            }
            _ => tracing::warn!(
                dataset = name,
                "dataset unavailable; its ranges are not followed"
            ),
        }
    }
    // ponytail: a dataset unavailable at startup keeps the node unready until restart; rebuild the Session if hot
    // recovery matters.
    let skipped = ranged.len() != datasets.iter().count();
    let (members, target) = membership::View::new("cdn", &config.node.location.cell);
    let members = Arc::new(members);
    let tls = bedrock_lib::transport::tls::start(&config.node, "cdn", &admin).await?;
    let peers = Arc::new(bedrock_lib::transport::Peers::new(&admin).with_tls(tls.clone()));
    let artifacts = Arc::new(
        artifacts(
            &config.node,
            s3.as_ref(),
            cache_mb,
            cache_engine,
            storage.clone(),
        )
        .await?,
    );
    // The relays count this node ready for a `cdn` range only once it holds the range's artifacts (#91 / B-43).
    let absent = retention::Absent::default();
    let idle = retention::Absent::default();
    let cdn_engine = datasets
        .get(datasets::capabilities::CDN)
        .and_then(|instance| instance.engine.clone().ok());
    let mut holdings = std::collections::BTreeMap::new();
    if let Some(engine) = &cdn_engine
        && ranged.contains_key(datasets::capabilities::CDN)
    {
        let holding = retention::Holding {
            engine: engine.clone(),
            artifacts: artifacts.clone(),
            absent: absent.clone(),
            idle: idle.clone(),
        };
        holdings.insert(
            datasets::capabilities::CDN.to_owned(),
            Arc::new(holding) as Arc<dyn bedrock_lib::relays::client::Holdings>,
        );
    }
    let session = bedrock_lib::relays::client::Session::join_holding(
        peers.clone(),
        config.relays.clone(),
        vec![target],
        membership::member(&config, "cdn"),
        ranged,
        holdings,
    )
    .map_err(|e| ConfigError(e.to_string()))?;
    // The collector deletes only while its copy of a range is proven current (#92 / B-44).
    if gc.is_some() {
        session
            .prove(datasets::capabilities::CDN, "deployments")
            .map_err(|e| ConfigError(e.to_string()))?;
    }
    let metrics = reconciliation::Metrics::new(&admin);
    let rebuilding = bedrock_lib::reconciliation::rebuild::start(
        &metrics,
        &storage,
        &session,
        "engine",
        &replication,
        bedrock_lib::placement::hash_of("rebuild", &config.node.node_id, b""),
    );
    let rebuilding_artifacts = artifacts.clone().rebuild(
        &metrics,
        bedrock_lib::placement::hash_of("rebuild-artifacts", &config.node.node_id, b""),
    );
    let scrubbing = bedrock_lib::health::scrub::start(
        datasets
            .iter()
            .filter_map(|instance| {
                let engine = instance.engine.as_ref().ok()?.clone();
                Some((instance.dataset.to_owned(), engine))
            })
            .collect(),
    );
    // Peers fetch artifacts on the bulk class; holders prewarm and repair what their ranges retain (#82 / B-34).
    let protection = protection::Metrics::new(&admin);
    let cdn_metrics = artifact_transfer::Metrics::new(&admin);
    let transfer = Arc::new(Transfer::new(
        artifacts.clone(),
        peers.clone(),
        &protection,
        &cdn_metrics,
    ));
    // Callers retrieve artifacts through the L1 (#94 / B-46), the cache, L2 holders, peers and S3, and path rows from their owners (#83 / B-35).
    let l1 = (l1_mb > 0).then(|| {
        Arc::new(artifact_storage::L1::new(l1_mb.saturating_mul(1 << 20))) as Arc<dyn CacheStorage>
    });
    let retrieval = Retrieval::new(
        transfer.clone(),
        l1,
        placement(members.clone()),
        config.node.node_id.clone(),
        config.node.location.failure_domain.clone(),
        config.node.location.cell.clone(),
        &fallback::Metrics::new(&admin),
        &protection,
    );
    // Callers ask whether a set of artifacts has both holders in this cell (#93 / B-45).
    let readiness = retention::Readiness {
        placement: placement(members.clone()),
        me: config.node.node_id.clone(),
        cell: config.node.location.cell.clone(),
        artifacts: artifacts.clone(),
        transfer: transfer.clone(),
    };
    let reads = bedrock_lib::reads::Reads {
        node_id: config.node.node_id.clone(),
        cell: config.node.location.cell.clone(),
        members: members.clone(),
        engines: datasets
            .iter()
            .filter_map(|instance| {
                let engine = instance.engine.as_ref().ok()?.clone();
                Some((instance.dataset.to_owned(), engine))
            })
            .collect(),
    };
    let collecting = match (&gc, &cdn_engine) {
        (Some(gc), Some(engine)) => {
            let collector = gc_store(&config.node)
                .map_err(|e| e.to_string())
                .and_then(|store| {
                    gc::Collector::open(
                        engine.clone(),
                        store,
                        placement(members.clone()),
                        config.node.node_id.clone(),
                        artifacts.origin().clone(),
                        session.proven(),
                        gc,
                    )
                });
            // The store is only bookkeeping: without it nothing is collected here, and the node serves on.
            match collector {
                Ok(collector) => Some(tokio::spawn(collector.run())),
                Err(error) => {
                    tracing::error!(%error, "gc store unusable; not collecting until it is removed or repaired");
                    None
                }
            }
        }
        _ => None,
    };
    let prewarming = cdn_engine.map(|engine| {
        let prewarm = retention::Prewarm::new(
            engine,
            placement(members.clone()),
            config.node.node_id.clone(),
            format!("{}/warm", config.node.location.cell),
            artifacts.clone(),
            transfer.clone(),
            cdn_metrics.replicas.clone(),
            absent,
            idle,
            Duration::from_secs(idle_window_s),
            cache_mb << 20,
            Box::new(session.reporter()),
        );
        let settings = reconciliation::Config {
            burst: 64,
            refill: Duration::from_millis(10),
            // Two of B-31's whole-transfer deadlines: the held copies of the range's other holders share the first, and a
            // repair whose holders used it up reads S3 at once, so a slow or hung holder falls back to S3 within one
            // repair. Otherwise an owner ahead and then S3 have the rest. A chunked fill of an artifact over the
            // budget has its own deadline by size, up to the largest artifact's (#96 / B-49).
            repair_timeout: artifact_transfer::DEADLINE * 2
                + bedrock_lib::cdn::deadline(bedrock_lib::cdn::LARGEST),
            base_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            seed: bedrock_lib::placement::hash_of("prewarm", &config.node.node_id, b""),
        };
        tokio::spawn(Reconciler::new("prewarm", Arc::new(prewarm), settings, &metrics).run(PREWARM))
    });
    let router = bedrock_lib::transport::server(tls.as_ref())
        .add_service(ArtifactTransferServer::from_arc(transfer))
        .add_service(RetrievalServer::new(retrieval))
        .add_service(ReadinessServer::new(readiness))
        .add_service(bedrock_lib::replication::pb::reads_server::ReadsServer::new(reads));
    let mut serving = bedrock_lib::transport::serve(router, config.node.listen, tls);
    let mut readiness = tokio::time::interval(Duration::from_millis(100));
    let mut shutdown = std::pin::pin!(node::shutdown_signal());
    let mut result = Ok(());
    loop {
        tokio::select! {biased;
            ()=&mut shutdown=>break,
            served=&mut serving=>{
                result = served.map_err(|e| ConfigError(format!("listen {}: {e}", config.node.listen)));
                break;
            },
            _=readiness.tick()=>{
                // Quarantined datasets are routed around (B-14); they do not hold back the others.
                let unhealthy = storage.unhealthy();
                admin.set_ready(!skipped && datasets.is_healthy(&unhealthy) && session.ready_except(&unhealthy));
                session.set_unhealthy(&unhealthy, &storage.damaged());
                if let Err(error)=members.refresh(&session,&peers){
                    tracing::warn!(%error,"membership view unreadable");
                }
            },
        }
    }
    admin.set_ready(false);
    rebuilding.abort();
    rebuilding_artifacts.abort();
    scrubbing.abort();
    for task in prewarming.into_iter().chain(collecting) {
        task.abort();
    }
    serving.serve_while(session.drain()).await;
    serving.close().await;
    if let Err(error) = artifacts.close().await {
        tracing::warn!(%error, "closing the artifact cache");
    }
    tracing::info!("shutting down");
    result
}

/// The garbage collector's local store (#92 / B-44), beside this node's other state.
fn gc_store(
    node: &NodeConfig,
) -> bedrock_lib::storage::StorageResult<Arc<dyn bedrock_lib::storage::StorageEngine>> {
    #[cfg(not(madsim))]
    {
        bedrock_lib::storage::rocksdb::RocksDbAdapter::open(
            &node.data_dir.join("cdn-gc"),
            "cdn-gc",
            &Default::default(),
        )
        .map(|engine| Arc::new(engine) as Arc<dyn bedrock_lib::storage::StorageEngine>)
    }
    #[cfg(madsim)]
    {
        Ok(bedrock_lib::sim::engine(&node.data_dir, "cdn-gc"))
    }
}

#[cfg(test)]
#[path = "../tests/unit/startup.rs"]
mod tests;
