//! `bedrock-analytics`: 3-slot quorum WAL, range repair, adaptive encrypted Parquet flusher,
//! and gRPC ingest service (#232 / A-04, `docs/spec/analytics.md`).

pub mod flusher;
pub mod ingest;
pub mod maintainer;
pub mod quorum;
pub mod repair;
pub mod serve;
pub mod store;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::analytics::{
    AnalyticsDataset, AnalyticsMetrics, CatalogObjectStore, RegisterOutcome, RowBatch, S3Catalog,
    S3CatalogConfig, pb,
};
use bedrock_lib::cdn::{Bulks, WriteApi};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::CryptoConfig;
use bedrock_lib::crypto::analytics::AnalyticsKeyResolver;
use bedrock_lib::crypto::cache::DekCache;
use bedrock_lib::datasets::capabilities::ANALYTICS;
use bedrock_lib::membership;
use bedrock_lib::node::{self, ConfigError, NodeConfig, Role, ServiceConfig};
use bedrock_lib::placement::{self, Directory, State, ranges};
use bedrock_lib::s3::S3Config;
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::transport::Peers;
use serde::Deserialize;
use tokio::sync::Mutex;
use tonic::Status;

use crate::flusher::{CatalogClient, FlushPolicy, Flusher, ParquetStore, S3CatalogClient};
use crate::ingest::{IngestOutcome, IngestRouter, IngestService, QuicksilverDatasetReader};
use crate::maintainer::{
    ComputeCompactionDispatcher, Maintainer, MaintainerConfig, QuicksilverDatasetDirectory,
    SlotOwnerCheck,
};
use crate::quorum::{GrpcSlotClient, QuorumWriter, SlotClient, SlotEndpoint};
use crate::store::SlotKey;

const CONFIRM: Duration = Duration::from_secs(5);
const FLUSH_TICK: Duration = Duration::from_secs(5);
/// Hard maximum age for cached `resolve_slots` routes before forcing a relay refresh.
const ROUTE_MAX_AGE: Duration = Duration::from_secs(30);
/// Wait before deleting local WAL state for a dataset whose directory record reads `Ok(None)`
/// so a brand-new dataset waiting for Quicksilver replication is never prematurely purged.
const MISSING_DATASET_GRACE: Duration = Duration::from_secs(60);

/// Optional write-API credentials allowing the dataset maintainer to delete
/// `quicksilver/infrastructure` directory records after S3 purge completes.
#[derive(Clone, Deserialize)]
pub struct WriteApiConfig {
    /// `bedrock-api` addresses, tried in turn.
    pub addresses: Vec<String>,
    /// Bearer token for the write API.
    pub token: String,
}

impl fmt::Debug for WriteApiConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteApiConfig")
            .field("addresses", &self.addresses)
            .field("token", &"<redacted>")
            .finish()
    }
}

impl WriteApiConfig {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.addresses.is_empty() || self.token.is_empty() {
            return Err(ConfigError(
                "write_api needs non-empty addresses and token".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize)]
pub struct AnalyticsConfig {
    #[serde(flatten)]
    pub service: ServiceConfig,
    /// Object storage settings for encrypted Parquet output and S3 CAS catalog. Required outside simulation.
    #[serde(default)]
    pub s3: Option<S3Config>,
    /// Relays of sibling cells in this DC, by cell name.
    #[serde(default)]
    pub sibling_relays: BTreeMap<String, Vec<String>>,
    /// Regional KMS configuration for E-05 WAL, Parquet, and catalog envelope encryption.
    #[serde(default)]
    pub crypto: CryptoConfig,
    /// WAL source shard index for this node's region/DC (`{region}:{dc}:{shard_index}`).
    #[serde(default)]
    pub shard_index: u32,
    /// Optional `bedrock-api` credentials for deleting `Deleting` dataset directory records.
    #[serde(default)]
    pub write_api: Option<WriteApiConfig>,
    /// Background dataset maintainer settings (retention, compaction, manifest merge, GC).
    #[serde(default)]
    pub maintenance: MaintainerConfig,
}

impl From<ServiceConfig> for AnalyticsConfig {
    fn from(service: ServiceConfig) -> Self {
        Self {
            service,
            s3: None,
            sibling_relays: BTreeMap::new(),
            crypto: CryptoConfig::default(),
            shard_index: 0,
            write_api: None,
            maintenance: MaintainerConfig::default(),
        }
    }
}

impl AsRef<NodeConfig> for AnalyticsConfig {
    fn as_ref(&self) -> &NodeConfig {
        &self.service.node
    }
}

impl fmt::Debug for AnalyticsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnalyticsConfig")
            .field("service", &self.service)
            .field("s3", &self.s3)
            .field("sibling_relays", &self.sibling_relays)
            .field("crypto", &self.crypto)
            .field("shard_index", &self.shard_index)
            .field("write_api", &self.write_api)
            .field("maintenance", &self.maintenance)
            .finish()
    }
}

/// Builds a DC-scoped WAL `source_id` (`{region}:{dc}:{shard_index}`) so multiple DCs in one
/// region never collide on the same catalog watermark.
pub fn dc_source_id(region: &str, dc: &str, shard_index: u32) -> Result<String, ConfigError> {
    if region.is_empty() || region.contains(':') || region.contains('\0') {
        return Err(ConfigError(
            "location.region must be non-empty and must not contain ':' or NUL".into(),
        ));
    }
    if dc.is_empty() || dc.contains(':') || dc.contains('\0') {
        return Err(ConfigError(
            "location.dc must be non-empty and must not contain ':' or NUL".into(),
        ));
    }
    Ok(format!("{region}:{dc}:{shard_index}"))
}

/// Runs the `bedrock-analytics` node until Ctrl-C or SIGTERM.
pub async fn run(config: impl Into<AnalyticsConfig>) -> Result<(), ConfigError> {
    let AnalyticsConfig {
        service: config,
        s3,
        sibling_relays,
        crypto,
        shard_index,
        write_api,
        maintenance,
    } = config.into();
    config.validate()?;
    if let Some(ref wa) = write_api {
        wa.validate()?;
    }
    maintenance.validate().map_err(ConfigError)?;
    if !config.roles.contains(&Role::L2) || !config.datasets.is_empty() {
        return Err(ConfigError(
            "bedrock-analytics takes ranges as role l2 and hosts no relay-fed datasets".into(),
        ));
    }
    if config.relays.len() < 3 {
        return Err(ConfigError(
            "bedrock-analytics needs at least its cell's three relays".into(),
        ));
    }
    let node = &config.node;
    tracing::info!(node_id = %node.node_id, "starting bedrock-analytics");
    let admin = node::start_admin(node).await?;
    let metrics = AnalyticsMetrics::register(&admin, &node.location.cell, &node.location.dc);
    let store = Arc::new(store::Store::new(open(node)?));
    store
        .recover()
        .map_err(|e| ConfigError(format!("recovering analytics store: {e:?}")))?;
    store.confirm(bedrock_lib::monotonic_now(), Vec::new());

    let mut allowed_cells = BTreeSet::new();
    allowed_cells.insert(node.location.cell.clone());
    for cell in sibling_relays.keys() {
        allowed_cells.insert(cell.clone());
    }
    let slot_service = serve::SlotService::new(store.clone(), &node.node_id)
        .with_repair()
        .with_allowed_cells(allowed_cells);
    let directory = slot_service.directory.clone();
    let (members, target) = membership::View::new(ANALYTICS, &node.location.cell);

    let tls = bedrock_lib::transport::tls::start(node, ANALYTICS, &admin).await?;
    let peers = Arc::new(Peers::new(&admin).with_tls(tls.clone()));
    let cell_quota = match sibling_relays.len() {
        0 => 3,
        1 => {
            // Static 2-cell quota assumes the lexicographically smallest cell carries the
            // deferred 3rd slot, matching `resolve_slots`'s `(cell, node)` ordering.
            let mut cells = vec![node.location.cell.as_str()];
            cells.extend(sibling_relays.keys().map(String::as_str));
            cells.sort_unstable();
            if cells.first() == Some(&node.location.cell.as_str()) {
                2
            } else {
                1
            }
        }
        _ => 1,
    };
    let siblings = sibling_relays.keys().cloned().collect();
    let client = Arc::new(
        Client::new(
            &admin,
            peers.clone(),
            config.relays.clone(),
            node.location.failure_domain.clone(),
        )
        .with_siblings(sibling_relays)
        .with_home(bedrock_lib::client::Location {
            region: node.location.region.clone(),
            dc: node.location.dc.clone(),
            cell: node.location.cell.clone(),
        }),
    );

    // Decide fresh vs lost disk before joining relays.
    while store.fresh().is_none() {
        match bedrock_lib::client::newest_table(&peers, &config.relays, ANALYTICS).await {
            Some(table) => {
                let current = table
                    .directories
                    .get(ANALYTICS)
                    .cloned()
                    .unwrap_or_default();
                repair::decide(&store, &current, &node.node_id)
                    .map_err(|e| ConfigError(format!("recording analytics store start: {e:?}")))?;
            }
            None => {
                tracing::warn!(
                    "no current analytics routes from a majority of relays; retrying before joining"
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }

    let providers = crypto.build_for_region(&node.location.region)?;
    let key_cache = Arc::new(DekCache::default());
    let keys = Arc::new(AnalyticsKeyResolver::new(
        client.clone(),
        key_cache,
        providers,
        &node.location.region,
    ));
    let (parquet, catalog_store) = regional_stores(&node.location.region, s3.as_ref())?;
    let catalog = Arc::new(S3Catalog::new(
        catalog_store,
        keys.clone(),
        S3CatalogConfig::default(),
    ));
    let catalog_client: Arc<dyn CatalogClient> = Arc::new(S3CatalogClient::new(catalog.clone()));
    let slot_client: Arc<dyn SlotClient> = Arc::new(GrpcSlotClient::new(peers.clone()));
    let repair_cells = Arc::new(repair::Cells::new(
        client.clone(),
        peers.clone(),
        &node.location,
        &node.node_id,
        siblings,
    ));
    let repairer = repair::Repair::new(
        store.clone(),
        repair_cells.clone(),
        &node.node_id,
        &node.location.cell,
    )
    .with_max_primary_per_cell(cell_quota);
    let flusher = Arc::new(Flusher::new(
        parquet,
        keys.clone(),
        slot_client.clone(),
        Some(metrics.clone()),
        0,
    ));

    let local_source = dc_source_id(&node.location.region, &node.location.dc, shard_index)?;
    let router = Arc::new(RuntimeIngestRouter {
        repair_cells: repair_cells.clone(),
        slot_client: slot_client.clone(),
        catalog: catalog_client.clone(),
        keys,
        leader: pb::SlotLeader {
            cell: node.location.cell.clone(),
            host: node.node_id.clone(),
        },
        source_id: local_source.clone(),
        local_region: node.location.region.clone(),
        local_dc: node.location.dc.clone(),
        writers: std::sync::Mutex::default(),
        last_route_refresh: std::sync::Mutex::new(bedrock_lib::monotonic_now()),
    });
    let datasets = Arc::new(QuicksilverDatasetReader::new(client.clone()));
    let ingest_service = IngestService::new(
        &node.location.region,
        datasets,
        router,
        Some(metrics.clone()),
    );

    let bulks: Option<Arc<dyn Bulks>> = write_api.map(|wa| {
        Arc::new(WriteApi {
            addresses: wa.addresses,
            token: wa.token,
            tls: tls.clone(),
        }) as Arc<dyn Bulks>
    });
    let dataset_directory = Arc::new(QuicksilverDatasetDirectory::new(
        client.clone(),
        &node.location.region,
        bulks,
    ));
    let dispatcher = Arc::new(ComputeCompactionDispatcher::new(
        client.clone(),
        peers.clone(),
        &node.location.region,
    ));
    let owner_check = Arc::new(SlotOwnerCheck::new(
        repair_cells.clone(),
        &node.location.region,
        &node.location.dc,
        &node.location.cell,
        &node.node_id,
    ));
    let maintainer = Arc::new(Maintainer::new(
        &node.location.region,
        catalog,
        dataset_directory,
        dispatcher,
        owner_check,
        maintenance,
        Some(metrics),
    ));

    let mut member = membership::member(&config, ANALYTICS);
    member.datasets = vec![ANALYTICS.into()];
    let held: Arc<dyn bedrock_lib::relays::client::Holdings> =
        Arc::new(repair::Held(store.clone()));
    let session = bedrock_lib::relays::client::Session::join_reporting(
        peers.clone(),
        config.relays.clone(),
        vec![target],
        member,
        BTreeMap::from([(ANALYTICS.to_owned(), held)]),
    )
    .map_err(|e| ConfigError(e.to_string()))?;

    let grpc = bedrock_lib::transport::server(tls.as_ref())
        .add_service(
            pb::analytics_slot_server::AnalyticsSlotServer::new(slot_service)
                .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        )
        .add_service(
            pb::analytics_ingest_server::AnalyticsIngestServer::new(ingest_service)
                .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        );
    let mut serving = bedrock_lib::transport::serve(grpc, node.listen, tls);

    let assignments = Arc::new(std::sync::RwLock::new(None));
    let (held_tx, mut held_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut readiness = tokio::time::interval(Duration::from_millis(100));
    let mut confirming = std::pin::pin!(confirmations(
        &store,
        &peers,
        &config.relays,
        &directory,
        &node.node_id,
    ));
    let mut repairing = std::pin::pin!(repairs(repairer, assignments.clone(), held_tx));
    let mut flushing = std::pin::pin!(flush_loop(
        store.clone(),
        flusher,
        catalog_client,
        client,
        repair_cells,
        node.location.region.clone(),
        node.location.dc.clone(),
        node.location.cell.clone(),
        node.node_id.clone(),
    ));
    let mut maintaining = std::pin::pin!(maintain_loop(maintainer));
    let mut shutdown = std::pin::pin!(node::shutdown_signal());

    loop {
        tokio::select! { biased;
            () = &mut shutdown => break,
            () = &mut confirming => unreachable!("confirmation loop runs until shutdown"),
            () = &mut repairing => unreachable!("repair loop runs until shutdown"),
            () = &mut flushing => unreachable!("flush loop runs until shutdown"),
            () = &mut maintaining => unreachable!("maintainer loop runs until shutdown"),
            Some(()) = held_rx.recv() => session.report(),
            served = &mut serving => {
                served.map_err(|e| ConfigError(format!("listen {}: {e}", node.listen)))?;
                break;
            }
            _ = readiness.tick() => {
                admin.set_ready(store.health().is_ok() && session.ready());
                if let Err(error) = members.refresh(&session, &peers) {
                    tracing::warn!(%error, "analytics membership view unreadable");
                }
                match members.assignments(ANALYTICS) {
                    Ok(current) => {
                        *directory.write().unwrap_or_else(PoisonError::into_inner) =
                            current.0.clone();
                        *assignments.write().unwrap_or_else(PoisonError::into_inner) =
                            session.ready().then_some(current);
                    }
                    Err(error) => {
                        *assignments.write().unwrap_or_else(PoisonError::into_inner) = None;
                        tracing::warn!(%error, "analytics directory unreadable");
                    }
                }
            }
        }
    }
    admin.set_ready(false);
    serving.serve_while(session.drain()).await;
    serving.close().await;
    tracing::info!("shutting down bedrock-analytics");
    Ok(())
}

fn open(node: &NodeConfig) -> Result<Arc<dyn StorageEngine>, ConfigError> {
    bedrock_lib::storage::open_local(&node.data_dir, ANALYTICS)
        .map_err(|e| ConfigError(format!("opening analytics store: {e}")))
}

type RegionalStores = (Arc<dyn ParquetStore>, Arc<dyn CatalogObjectStore>);

fn regional_stores(region: &str, s3: Option<&S3Config>) -> Result<RegionalStores, ConfigError> {
    let expected_bucket = bedrock_lib::analytics::bucket_name(region)
        .map_err(|e| ConfigError(e.message().to_owned()))?;
    #[cfg(not(madsim))]
    {
        let s3 = s3.ok_or_else(|| {
            ConfigError("bedrock-analytics needs [s3] for Parquet and catalog storage".into())
        })?;
        if s3.bucket != expected_bucket {
            return Err(ConfigError(format!(
                "bedrock-analytics s3.bucket must be {expected_bucket} for region {region}"
            )));
        }
        let store =
            bedrock_lib::s3::object_store(s3).map_err(|e| ConfigError(format!("open s3: {e}")))?;
        let parquet = Arc::new(flusher::S3ParquetStore::new(
            expected_bucket,
            Arc::clone(&store),
        )) as Arc<dyn ParquetStore>;
        let catalog = Arc::new(bedrock_lib::analytics::catalog::ObjectStoreCatalog::new(
            store,
        )) as Arc<dyn CatalogObjectStore>;
        Ok((parquet, catalog))
    }
    #[cfg(madsim)]
    {
        let _ = (s3, expected_bucket);
        let parquet = Arc::new(flusher::MemoryParquetStore::new()) as Arc<dyn ParquetStore>;
        let catalog = Arc::new(bedrock_lib::analytics::catalog::MemoryCatalogStore::new())
            as Arc<dyn CatalogObjectStore>;
        Ok((parquet, catalog))
    }
}

async fn maintain_loop(maintainer: Arc<Maintainer>) {
    let mut interval =
        tokio::time::interval(Duration::from_secs(maintainer.config().tick_interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Wait one full tick before the first sweep so startup settles before querying routes.
    interval.tick().await;
    loop {
        interval.tick().await;
        if let Err(error) = maintainer.tick().await {
            tracing::warn!(%error, "analytics maintenance sweep failed");
        }
    }
}

fn served(directory: &Directory, node: &str) -> Vec<(u64, u64)> {
    ranges(directory)
        .filter(|(_, owners)| {
            owners
                .iter()
                .any(|o| o.node == node && o.state != State::Populating)
        })
        .map(|(span, _)| span)
        .collect()
}

async fn confirmations(
    store: &store::Store,
    peers: &Arc<Peers>,
    relays: &[String],
    directory: &std::sync::RwLock<Directory>,
    node: &str,
) {
    let mut last: Option<(tokio::time::Instant, Vec<(u64, u64)>)> = None;
    loop {
        let view = served(
            &directory.read().unwrap_or_else(PoisonError::into_inner),
            node,
        );
        let due = last
            .as_ref()
            .is_none_or(|(asked, spans)| asked.elapsed() >= CONFIRM || *spans != view);
        if due {
            let asked = bedrock_lib::monotonic_now();
            if let Some(table) = bedrock_lib::client::newest_table(peers, relays, ANALYTICS).await {
                let spans = table
                    .directories
                    .get(ANALYTICS)
                    .map(|current| served(current, node))
                    .unwrap_or_default();
                store.confirm(asked, spans.clone());
                last = Some((asked, spans));
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn repairs(
    repair: repair::Repair,
    assignments: Arc<std::sync::RwLock<Option<membership::Assignments>>>,
    held: tokio::sync::mpsc::UnboundedSender<()>,
) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let current = assignments
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some((directory, generations)) = current else {
            continue;
        };
        match repair.tick(&directory, &generations).await {
            Ok(true) => {
                let _ = held.send(());
            }
            Ok(false) => {}
            Err(error) => tracing::warn!(%error, "analytics range repair failed"),
        }
    }
}

/// Selects 3 analytics WAL slot endpoints deterministically from `(cell, node, member)`
/// candidates, picking the lowest-`node_id` non-`Populating` owner per distinct cell first
/// (matching `Repair::fill`'s bootstrap primary rule) and filling remaining slots from deferred
/// sorted owners when the DC has fewer than 3 cells.
pub fn select_slot_candidates(
    mut candidates: Vec<(String, String, bedrock_lib::replication::pb::Member)>,
) -> Result<[SlotEndpoint; 3], Status> {
    candidates.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));

    let mut chosen = Vec::with_capacity(3);
    let mut used_cells = BTreeSet::new();
    let mut deferred = Vec::new();
    for (cell, node, member) in candidates {
        if chosen.len() < 3 && used_cells.insert(cell.clone()) {
            chosen.push(SlotEndpoint {
                cell,
                host: node,
                address: member.address.clone(),
                member: Some(member),
            });
        } else {
            deferred.push((cell, node, member));
        }
    }
    for (cell, node, member) in deferred {
        if chosen.len() == 3 {
            break;
        }
        chosen.push(SlotEndpoint {
            cell,
            host: node,
            address: member.address.clone(),
            member: Some(member),
        });
    }
    <[SlotEndpoint; 3]>::try_from(chosen)
        .map_err(|v| Status::unavailable(format!("need 3 analytics WAL slots, found {}", v.len())))
}

/// Resolves 3 analytics WAL slot endpoints deterministically: picks the lowest-`node_id`
/// non-`Populating` owner per distinct cell first (matching `Repair::fill`'s bootstrap primary
/// rule), and fills remaining slots from remaining sorted owners if the DC has fewer than 3 cells.
pub async fn resolve_slots(
    cells: &repair::Cells,
    region: &str,
    dc: &str,
    dataset_id: &str,
) -> Result<[SlotEndpoint; 3], Status> {
    let hash = store::slot_hash(dataset_id);
    let topology = cells.lookup().topology(region, 0).await?;
    let dc_info = topology
        .dcs
        .iter()
        .find(|d| d.name == dc)
        .ok_or_else(|| Status::failed_precondition(format!("topology has no DC {dc}")))?;
    let mut candidates = Vec::new();
    for cell in &dc_info.cells {
        let table = cells.lookup().routes(cell).await?;
        let directory = table
            .directories
            .get(ANALYTICS)
            .cloned()
            .unwrap_or_default();
        for owner in placement::owners(&directory, hash) {
            if owner.state == State::Populating {
                continue;
            }
            let Some(member) = table.members.get(&owner.node) else {
                continue;
            };
            candidates.push((cell.clone(), owner.node.clone(), member.clone()));
        }
    }
    select_slot_candidates(candidates)
}

#[allow(clippy::too_many_arguments)]
async fn flush_loop(
    store: Arc<store::Store>,
    flusher: Arc<Flusher>,
    catalog: Arc<dyn CatalogClient>,
    client: Arc<Client>,
    cells: Arc<repair::Cells>,
    region: String,
    dc: String,
    cell: String,
    node: String,
) {
    use prost::Message as _;

    let policy = FlushPolicy::default();
    let mut last_flush: BTreeMap<(String, String), tokio::time::Instant> = BTreeMap::new();
    // Tracks `(last_seen_flushed, stall_since)` so followers only take over when `flushed` makes
    // no progress for `busy_interval * rank`.
    let mut stall_state: BTreeMap<(String, String), (u64, tokio::time::Instant)> = BTreeMap::new();
    let mut missing_since: BTreeMap<String, tokio::time::Instant> = BTreeMap::new();
    let mut last_route_refresh = bedrock_lib::monotonic_now();
    let mut interval = tokio::time::interval(FLUSH_TICK);
    loop {
        interval.tick().await;
        let now = bedrock_lib::monotonic_now();
        // Hard route cache max age (never extended by reads).
        if now.duration_since(last_route_refresh) >= ROUTE_MAX_AGE {
            cells.lookup().refresh_routes();
            last_route_refresh = now;
        }
        let dirty_store = store.clone();
        let Ok(dirty) = serve::blocking(move || dirty_store.dirty_slots()).await else {
            continue;
        };
        let dirty_set: BTreeSet<(String, String)> = dirty.iter().cloned().collect();
        let dirty_datasets: BTreeSet<String> = dirty.iter().map(|(ds, _)| ds.clone()).collect();
        last_flush.retain(|k, _| dirty_set.contains(k));
        stall_state.retain(|k, _| dirty_set.contains(k));
        missing_since.retain(|ds, _| dirty_datasets.contains(ds));
        let mut dataset_cache: BTreeMap<String, Option<AnalyticsDataset>> = BTreeMap::new();
        let mut deleted_this_tick: BTreeSet<String> = BTreeSet::new();
        const MAX_DRAIN_BATCHES: usize = 8;
        for (dataset_id, src_id) in dirty {
            if deleted_this_tick.contains(&dataset_id) {
                continue;
            }
            // Check dataset state and clean up `Deleting` or persistently missing datasets on
            // EVERY replica before gating on `slots[0]` leadership. Never delete on transient Err.
            let dataset = if let Some(cached) = dataset_cache.get(&dataset_id) {
                cached.clone()
            } else {
                match bedrock_lib::analytics::dataset::read(&client, &dataset_id, 0).await {
                    Ok((Some(ds), _)) => {
                        missing_since.remove(&dataset_id);
                        dataset_cache.insert(dataset_id.clone(), Some(ds.clone()));
                        Some(ds)
                    }
                    Ok((None, _)) => {
                        let first_missing = *missing_since.entry(dataset_id.clone()).or_insert(now);
                        if now.duration_since(first_missing) >= MISSING_DATASET_GRACE {
                            let del_store = store.clone();
                            let del_id = dataset_id.clone();
                            match serve::blocking(move || del_store.delete_dataset(&del_id)).await {
                                Ok(Ok(deleted)) => {
                                    if deleted > 0 {
                                        tracing::info!(%dataset_id, deleted, "removed local WAL for missing analytics dataset");
                                    }
                                    last_flush.retain(|(ds, _), _| ds != &dataset_id);
                                    stall_state.retain(|(ds, _), _| ds != &dataset_id);
                                    missing_since.remove(&dataset_id);
                                    deleted_this_tick.insert(dataset_id.clone());
                                }
                                Ok(Err(error)) => {
                                    tracing::warn!(?error, %dataset_id, "failed to delete local WAL for missing analytics dataset");
                                }
                                Err(error) => {
                                    tracing::warn!(%error, %dataset_id, "delete_dataset task failed for missing analytics dataset");
                                }
                            }
                        }
                        continue;
                    }
                    Err(error) => {
                        missing_since.remove(&dataset_id);
                        tracing::debug!(%error, %dataset_id, "transient error reading analytics dataset metadata");
                        continue;
                    }
                }
            };
            let Some(dataset) = dataset else {
                continue;
            };
            if dataset.dataset_state().ok() == Some(bedrock_lib::analytics::DatasetState::Deleting)
            {
                let del_store = store.clone();
                let del_id = dataset_id.clone();
                match serve::blocking(move || del_store.delete_dataset(&del_id)).await {
                    Ok(Ok(deleted)) => {
                        if deleted > 0 {
                            tracing::info!(%dataset_id, deleted, "removed local WAL for deleting analytics dataset");
                        }
                        last_flush.retain(|(ds, _), _| ds != &dataset_id);
                        stall_state.retain(|(ds, _), _| ds != &dataset_id);
                        missing_since.remove(&dataset_id);
                        deleted_this_tick.insert(dataset_id.clone());
                    }
                    Ok(Err(error)) => {
                        tracing::warn!(?error, %dataset_id, "failed to delete local WAL for deleting analytics dataset");
                    }
                    Err(error) => {
                        tracing::warn!(%error, %dataset_id, "delete_dataset task failed for deleting analytics dataset");
                    }
                }
                continue;
            }
            if dataset.dataset_state().ok() != Some(bedrock_lib::analytics::DatasetState::Active) {
                continue;
            }

            let key_pair = (dataset_id.clone(), src_id.clone());
            let Ok(key) = SlotKey::new(&dataset_id, &src_id) else {
                continue;
            };
            // Read current `flushed` before the rank gate so stall tracking resets whenever the
            // leader (or another follower) advances truncation.
            let read_store = store.clone();
            let read_key = key.clone();
            let Ok(Ok(initial_page)) = serve::blocking(move || {
                read_store.committed_entries_from(&read_key, 0, store::MAX_LIMIT)
            })
            .await
            else {
                continue;
            };
            let stall_entry = stall_state
                .entry(key_pair.clone())
                .or_insert((initial_page.0.flushed, now));
            if stall_entry.0 != initial_page.0.flushed {
                *stall_entry = (initial_page.0.flushed, now);
            }
            let stall_age = now.duration_since(stall_entry.1);
            let mut next_page = Some(initial_page);

            let mut draining = false;
            let mut prev_flushed: Option<u64> = None;
            for _batch in 0..MAX_DRAIN_BATCHES {
                // `slots[0]` flushes immediately per `FlushPolicy`; caught-up followers take over
                // after `busy_interval` (`slots[1]`) or `2 * busy_interval` (`slots[2]`) with no
                // `flushed` progress. `S3Catalog` Rules 6-9 keep concurrent flushes duplicate-free.
                let Ok(slots) = resolve_slots(&cells, &region, &dc, &dataset_id).await else {
                    break;
                };
                let Some(rank) = slots.iter().position(|s| s.cell == cell && s.host == node) else {
                    break;
                };
                if rank > 0 && stall_age < policy.busy_interval.saturating_mul(rank as u32) {
                    break;
                }
                let (record, entries, more) = match next_page.take() {
                    Some(page) => page,
                    None => {
                        let read_store = store.clone();
                        let read_key = key.clone();
                        let Ok(Ok(page)) = serve::blocking(move || {
                            read_store.committed_entries_from(&read_key, 0, store::MAX_LIMIT)
                        })
                        .await
                        else {
                            break;
                        };
                        page
                    }
                };
                if prev_flushed == Some(record.flushed) {
                    break;
                }
                prev_flushed = Some(record.flushed);
                let buffered_bytes: u64 = entries
                    .iter()
                    .map(|e| (e.encoded_len() as u64).max(1))
                    .sum();
                let should_flush = if draining {
                    true
                } else if rank == 0 {
                    let elapsed = last_flush
                        .get(&key_pair)
                        .map_or(policy.quiet_interval, |t| now.duration_since(*t));
                    policy.should_flush(buffered_bytes, elapsed, 0.0)
                } else {
                    // Follower already observed `stall_age >= busy_interval * rank`; retry at
                    // `busy_interval` instead of defaulting to `quiet_interval`.
                    last_flush
                        .get(&key_pair)
                        .is_none_or(|t| now.duration_since(*t) >= policy.busy_interval)
                };
                if !should_flush {
                    break;
                }
                match flusher
                    .flush_entries(
                        &dataset_id,
                        &dataset,
                        &src_id,
                        record.flushed,
                        record.committed,
                        &entries,
                        catalog.as_ref(),
                        &slots,
                    )
                    .await
                {
                    Ok(Some(out))
                        if matches!(
                            out.status,
                            RegisterOutcome::Registered { .. }
                                | RegisterOutcome::AlreadyRegistered { .. }
                        ) =>
                    {
                        if let Some(truncated_to) = out.truncated_to {
                            stall_state.insert(
                                key_pair.clone(),
                                (truncated_to, bedrock_lib::monotonic_now()),
                            );
                        }
                        // Clear cooldown while more committed pages remain so the next tick
                        // resumes immediately even when `MAX_DRAIN_BATCHES` is reached.
                        if more && out.truncated_to.is_some() {
                            last_flush.remove(&key_pair);
                            draining = true;
                            tokio::task::yield_now().await;
                            continue;
                        }
                        last_flush.insert(key_pair, bedrock_lib::monotonic_now());
                        break;
                    }
                    Ok(Some(_)) => {
                        last_flush.insert(key_pair, bedrock_lib::monotonic_now());
                        break;
                    }
                    Ok(None) => {
                        last_flush.insert(key_pair, bedrock_lib::monotonic_now());
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(%error, %dataset_id, %src_id, "analytics flush failed");
                        break;
                    }
                }
            }
        }
    }
}

const WRITER_IDLE_TTL: Duration = Duration::from_secs(15 * 60);

struct CachedWriter {
    writer: Arc<QuorumWriter>,
    slot_addrs: [(String, String, String); 3],
    last_used: tokio::time::Instant,
}

type WriterSlot = Arc<Mutex<Option<CachedWriter>>>;

struct RuntimeIngestRouter {
    repair_cells: Arc<repair::Cells>,
    slot_client: Arc<dyn SlotClient>,
    catalog: Arc<dyn CatalogClient>,
    keys: Arc<AnalyticsKeyResolver>,
    leader: pb::SlotLeader,
    source_id: String,
    local_region: String,
    local_dc: String,
    writers: std::sync::Mutex<BTreeMap<String, (tokio::time::Instant, WriterSlot)>>,
    last_route_refresh: std::sync::Mutex<tokio::time::Instant>,
}

impl RuntimeIngestRouter {
    fn maybe_refresh_routes(&self) {
        let now = bedrock_lib::monotonic_now();
        let due = {
            let mut last = self
                .last_route_refresh
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if now.duration_since(*last) >= ROUTE_MAX_AGE {
                *last = now;
                true
            } else {
                false
            }
        };
        if due {
            self.repair_cells.lookup().refresh_routes();
        }
    }

    fn slot_for(&self, dataset_id: &str) -> WriterSlot {
        let now = bedrock_lib::monotonic_now();
        let mut map = self.writers.lock().unwrap_or_else(PoisonError::into_inner);
        map.retain(|_, (seen, _)| now.duration_since(*seen) < WRITER_IDLE_TTL);
        let entry = map
            .entry(dataset_id.to_owned())
            .or_insert_with(|| (now, Arc::new(Mutex::new(None))));
        entry.0 = now;
        Arc::clone(&entry.1)
    }
}

#[async_trait]
impl IngestRouter for RuntimeIngestRouter {
    async fn ingest(
        &self,
        dataset_id: &str,
        dataset: &AnalyticsDataset,
        batch: &RowBatch,
        committed_at_ms: u64,
        min_revision: u64,
    ) -> Result<IngestOutcome, Status> {
        self.maybe_refresh_routes();
        let slots = resolve_slots(
            &self.repair_cells,
            &self.local_region,
            &self.local_dc,
            dataset_id,
        )
        .await?;
        let is_leader = slots[0].cell == self.leader.cell && slots[0].host == self.leader.host;
        if !is_leader {
            self.repair_cells.lookup().refresh_routes();
            return Ok(IngestOutcome::Redirect {
                leader_address: slots[0].address.clone(),
            });
        }
        let slot_addrs = [
            (
                slots[0].cell.clone(),
                slots[0].host.clone(),
                slots[0].address.clone(),
            ),
            (
                slots[1].cell.clone(),
                slots[1].host.clone(),
                slots[1].address.clone(),
            ),
            (
                slots[2].cell.clone(),
                slots[2].host.clone(),
                slots[2].address.clone(),
            ),
        ];

        // Lock only the per-dataset slot across RPCs so unrelated datasets never block each other.
        let writer_slot = self.slot_for(dataset_id);
        let mut guard = writer_slot.lock().await;
        let now = bedrock_lib::monotonic_now();
        let reuse = guard.as_ref().is_some_and(|c| c.slot_addrs == slot_addrs);
        let writer = if reuse {
            let cached = guard.as_mut().unwrap();
            cached.last_used = now;
            Arc::clone(&cached.writer)
        } else {
            let writer = Arc::new(QuorumWriter::new(
                dataset_id,
                &dataset.tenant,
                &self.source_id,
                self.leader.clone(),
                slots,
                self.slot_client.clone(),
                self.catalog.clone(),
                self.keys.clone(),
                min_revision,
            ));
            if let Err(err) = writer.claim_leadership().await {
                *guard = None;
                self.repair_cells.lookup().refresh_routes();
                return Err(err);
            }
            *guard = Some(CachedWriter {
                writer: Arc::clone(&writer),
                slot_addrs,
                last_used: now,
            });
            writer
        };

        // Evict the cached writer if this future is dropped/cancelled mid-append so the next
        // request re-claims a new epoch instead of reusing `(seq, epoch)`.
        struct EvictOnDrop<'a, 'g> {
            guard: &'a mut tokio::sync::MutexGuard<'g, Option<CachedWriter>>,
            disarm: bool,
        }
        impl Drop for EvictOnDrop<'_, '_> {
            fn drop(&mut self) {
                if !self.disarm {
                    **self.guard = None;
                }
            }
        }
        let mut evict_guard = EvictOnDrop {
            guard: &mut guard,
            disarm: false,
        };
        let result = writer
            .append_batch_at(batch, committed_at_ms, min_revision)
            .await;
        match result {
            Ok(seq) => {
                evict_guard.disarm = true;
                Ok(IngestOutcome::Committed {
                    seq,
                    source_id: self.source_id.clone(),
                })
            }
            Err(err) if err.code() == tonic::Code::InvalidArgument => {
                evict_guard.disarm = true;
                Err(err)
            }
            Err(err) => {
                if matches!(
                    err.code(),
                    tonic::Code::Unavailable
                        | tonic::Code::FailedPrecondition
                        | tonic::Code::Aborted
                ) {
                    self.repair_cells.lookup().refresh_routes();
                }
                Err(err)
            }
        }
    }
}
