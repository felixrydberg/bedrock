//! `bedrock-compute`: Compute hosts (`statefull/v2.md` §3, §9). It depends only on `bedrock-lib`. It holds the actor
//! host and the volume client of stateful actors (#112 / S-04, #115 / S-07) and the one execution seam ([`runtime`]).
//! [`bindings`] sends a Worker's actor calls to the cell Gateway, and [`actors::serve`] takes them from it (#116 / S-08).
//!
//! [`run`] is the `bedrock-compute` binary (#147 / S-20): it joins its cell relay as a `compute` member with no datasets,
//! so the cell's Gateways route actor events to it, and serves `Actors` on the internal mTLS listener. It places an
//! actor's slots through the shared lookup of its DC's `volume` tables (#148 / S-20b). Customer code, Durable Objects
//! and stateless Workers (the `Workers` service), runs in [`sandbox`] (#118 / S-10) when `workerd` is configured.

// madsim's timer futures nest deeper than tokio's, past the default when the sandbox's host ops check `Send`.
#![recursion_limit = "256"]

pub mod actors;
pub mod analytics_query;
pub mod bindings;
pub mod builtin;
pub mod runtime;
pub mod sandbox;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::actors::{Kind, SLOTS, cells::Cells};
use bedrock_lib::client::Client;
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::membership;
use bedrock_lib::node::{self, ConfigError, NodeConfig};
use bedrock_lib::volume as pb;
use serde::Deserialize;

use actors::host::{ActorHost, Placement};
use actors::volume::{self, Slot};
use runtime::{Error, Executor, RustExecutor};

#[derive(Clone, Deserialize)]
pub struct ComputeConfig {
    /// `listen` is the internal mTLS listener.
    #[serde(flatten)]
    pub node: NodeConfig,
    /// This cell's relays, tried in order.
    pub relays: Vec<String>,
    #[serde(default)]
    pub sockets: bedrock_lib::websockets::Limits,
    /// Relays of the other cells in this DC, as on Volume hosts.
    #[serde(default)]
    pub sibling_relays: BTreeMap<String, Vec<String>>,
    /// The workerd sandbox; without it, customer code is refused as unsupported.
    #[serde(default)]
    pub workerd: Option<sandbox::WorkerdConfig>,
    /// Publishing compiled Worker output to the CDN (#99 / B-48); without it the host only reads that cache.
    #[serde(default)]
    pub compiled: Option<CompiledConfig>,
    /// Mandatory regional KMS configuration for actor state and Worker secrets envelope encryption (#231).
    pub crypto: bedrock_lib::crypto::CryptoConfig,
    /// Optional ephemeral DuckDB query and compaction service (`AnalyticsQuery`, #232 / A-05).
    #[serde(default)]
    pub analytics: Option<analytics_query::AnalyticsQueryConfig>,
    /// Optional tenant resolver override for tests running custom built-in actor kinds without directory records.
    #[cfg(any(test, madsim, feature = "test-support"))]
    #[serde(skip)]
    pub tenant_resolver: Option<Arc<dyn actors::crypto::ActorTenantResolver>>,
}

impl std::fmt::Debug for ComputeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("ComputeConfig");
        s.field("node", &self.node)
            .field("relays", &self.relays)
            .field("sockets", &self.sockets)
            .field("sibling_relays", &self.sibling_relays)
            .field("workerd", &self.workerd)
            .field("compiled", &self.compiled)
            .field("crypto", &self.crypto)
            .field("analytics", &self.analytics);
        #[cfg(any(test, madsim, feature = "test-support"))]
        s.field("tenant_resolver_override", &self.tenant_resolver.is_some());
        s.finish()
    }
}

/// Where compiled Worker output is published: the artifacts' S3 bucket and the write API.
#[derive(Clone, Deserialize)]
pub struct CompiledConfig {
    pub s3: bedrock_lib::s3::S3Config,
    /// The write API's addresses, tried in turn.
    pub write_api: Vec<String>,
    /// The write API's bearer token. It writes every dataset, so a host holding it is trusted as a writer.
    pub token: String,
}

impl std::fmt::Debug for CompiledConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledConfig")
            .field("s3", &self.s3)
            .field("write_api", &self.write_api)
            .field("token", &"<redacted>")
            .finish()
    }
}

impl CompiledConfig {
    /// `runtime` is the configured sandbox's: without one nothing is ever published, and the host would hold the token
    /// for nothing.
    fn validate(&self, runtime: Option<sandbox::Runtime>) -> Result<(), ConfigError> {
        if runtime.is_none() {
            return Err(ConfigError(
                "compiled is set, but this host's sandbox has no compiled form; remove it".into(),
            ));
        }
        if self.write_api.is_empty() || self.token.is_empty() {
            return Err(ConfigError(
                "compiled needs write_api addresses and a token".into(),
            ));
        }
        Ok(())
    }
}

impl AsRef<NodeConfig> for ComputeConfig {
    fn as_ref(&self) -> &NodeConfig {
        &self.node
    }
}

#[async_trait]
impl Placement for Cells {
    async fn slots(&self, actor: &pb::Actor) -> Result<([Slot; SLOTS], u64), Error> {
        let (id, topology) = self.placed(actor, 0).await.map_err(placement_error)?;
        let cells = bedrock_lib::actors::slots(&id, &topology).map_err(volume::Error::Placement)?;
        let (mut tables, mut lost) = (BTreeMap::new(), None);
        for cell in cells {
            if tables.contains_key(cell) || lost == Some(cell) {
                continue;
            }
            match self.routes(cell).await {
                Ok(table) => {
                    tables.insert(cell.to_owned(), table);
                }
                // One unreachable cell costs its slot, not the actor (`statefull/v2.md` §7).
                Err(status) if lost.is_none() && unreachable(&status) => {
                    tracing::debug!(%status, %cell, "placing without an unreachable slot cell");
                    lost = Some(cell);
                }
                Err(status) => return Err(placement_error(status)),
            }
        }
        let slots = match volume::slot_nodes_without(&id, &topology, &tables, lost) {
            Ok(slots) => slots,
            Err(error) => {
                self.refresh_routes();
                return Err(error.into());
            }
        };
        Ok((slots, topology.version))
    }

    fn failed(&self, actor: &pb::Actor, version: u64, error: &volume::Error) {
        match error {
            volume::Error::StaleVersion => {
                if let Some((region, _)) = actor.id.rsplit_once('_') {
                    self.stale_topology(region, version);
                }
                self.refresh_routes();
            }
            volume::Error::Unavailable(_) | volume::Error::Fenced(..) => self.refresh_routes(),
            volume::Error::Rpc(status)
                if matches!(
                    status.code(),
                    tonic::Code::Unavailable
                        | tonic::Code::DeadlineExceeded
                        | tonic::Code::FailedPrecondition
                ) =>
            {
                self.refresh_routes()
            }
            _ => {}
        }
    }
}

fn unreachable(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
    )
}

fn placement_error(status: tonic::Status) -> Error {
    if status.code() == tonic::Code::InvalidArgument {
        Error::Unsupported(status.message().to_owned())
    } else if unreachable(&status) {
        volume::Error::Unavailable(format!("placement: {}", status.message())).into()
    } else {
        volume::Error::Rpc(status).into()
    }
}

/// Customer code's executor: workerd when configured, otherwise one that refuses every spec.
fn sandbox_executor(
    config: &ComputeConfig,
    directory: &Arc<bedrock_lib::kv::DirectoryView>,
    tls: Option<Arc<bedrock_lib::transport::tls::Tls>>,
    admin: &bedrock_lib::admin::Admin,
    worker_secrets: Arc<bedrock_lib::crypto::secrets::WorkerSecretResolver>,
) -> Result<Arc<dyn Executor>, ConfigError> {
    #[cfg(all(unix, not(madsim)))]
    if let Some(workerd) = config.workerd.clone() {
        if !bedrock_lib::deploy::is_date(&workerd.compatibility_date) {
            return Err(ConfigError(format!(
                "workerd.compatibility_date {:?} is not a YYYY-MM-DD date",
                workerd.compatibility_date
            )));
        }
        let workerd = sandbox::workerd::Workerd::new(workerd);
        if let Some(compiled) = &config.compiled {
            compiled.validate(sandbox::Sandbox::runtime(&workerd))?;
        }
        let publisher = match &config.compiled {
            Some(compiled) => Some(Arc::new(bedrock_lib::cdn::Publisher {
                // Publishing deletes nothing, so it needs no presigning signer.
                origin: Arc::new(bedrock_lib::cdn::S3::new(
                    bedrock_lib::s3::object_store(&compiled.s3)
                        .map_err(|e| ConfigError(format!("compiled.s3: {e}")))?,
                    None,
                )),
                bulks: Arc::new(bedrock_lib::cdn::WriteApi {
                    addresses: compiled.write_api.clone(),
                    token: compiled.token.clone(),
                    tls,
                }),
                bulk_max_bytes: node::DEFAULT_BULK_MAX_BYTES,
            })),
            None => None,
        };
        let client = &directory.client;
        let executor = sandbox::SandboxExecutor::new(
            Arc::new(workerd),
            Arc::new(sandbox::ClientServices {
                client: client.clone(),
                directory: directory.clone(),
                publisher,
            }),
            worker_secrets,
        );
        executor.register(admin, &config.node.location.cell);
        return Ok(Arc::new(executor));
    }
    let _ = (directory, tls, admin, worker_secrets);
    if let Some(compiled) = &config.compiled {
        compiled.validate(None)?;
    }
    Ok(Arc::new(RustExecutor::new([])))
}

/// How long a stopping host still answers once it left the cell's tables, so that no Gateway still calls it when its
/// listener closes: a call in flight then can fail without having run (#288).
pub const LINGER: Duration = Duration::from_secs(1);

/// Runs the host until Ctrl-C or SIGTERM. KV, D1, cron and queue actors run here. `main` and the simulation both start
/// here. Per-tenant envelope encryption is mandatory for every actor and Worker secret (#231). A host that stops
/// releases its actors, leaves the cell and closes its listener, in that order, so that callers find each actor on
/// this host or on another at any time (#288).
pub async fn run(config: ComputeConfig) -> Result<(), ConfigError> {
    serve(config, None).await
}

/// [`run`] with `workers` running customer code, for simulation, which has no sandbox.
#[cfg(feature = "test-support")]
pub async fn run_with_workers(
    config: ComputeConfig,
    workers: Arc<dyn Executor>,
) -> Result<(), ConfigError> {
    serve(config, Some(workers)).await
}

async fn serve(
    config: ComputeConfig,
    workers: Option<Arc<dyn Executor>>,
) -> Result<(), ConfigError> {
    if config.relays.is_empty() {
        return Err(ConfigError("relays must not be empty".into()));
    }
    let providers = config
        .crypto
        .build_for_region(&config.node.location.region)?;
    let node = &config.node;
    let (cell, dc) = (&node.location.cell, &node.location.dc);
    tracing::info!(node_id = %node.node_id, relays = ?config.relays, "starting bedrock-compute");
    let admin = node::start_admin(node).await?;
    let tls = bedrock_lib::transport::tls::start(node, COMPUTE, &admin).await?;
    let peers = Arc::new(bedrock_lib::transport::Peers::new(&admin).with_tls(tls.clone()));
    let siblings = config.sibling_relays.keys().cloned().collect();
    let client = Arc::new(
        Client::new(
            &admin,
            peers.clone(),
            config.relays.clone(),
            node.location.failure_domain.clone(),
        )
        .with_siblings(config.sibling_relays.clone()),
    );
    let crypto_metrics = Arc::new(bedrock_lib::crypto::metrics::CryptoMetrics::register(
        &admin, cell, dc,
    ));
    let dek_cache = Arc::new(
        bedrock_lib::crypto::cache::DekCache::new(
            bedrock_lib::crypto::cache::DekCacheConfig::default(),
        )
        .with_metrics(crypto_metrics.clone()),
    );
    let key_resolver = Arc::new(
        bedrock_lib::crypto::directory::TenantKeyResolver::new(
            client.clone(),
            dek_cache.clone(),
            providers.clone(),
        )
        .with_metrics(crypto_metrics.clone()),
    );
    #[cfg(any(test, madsim, feature = "test-support"))]
    let tenant_resolver: Arc<dyn actors::crypto::ActorTenantResolver> =
        config.tenant_resolver.clone().unwrap_or_else(|| {
            Arc::new(actors::crypto::QuicksilverTenantResolver::new(
                client.clone(),
            ))
        });
    #[cfg(not(any(test, madsim, feature = "test-support")))]
    let tenant_resolver: Arc<dyn actors::crypto::ActorTenantResolver> = Arc::new(
        actors::crypto::QuicksilverTenantResolver::new(client.clone()),
    );
    let actor_crypto = Arc::new(
        actors::crypto::ActorCrypto::new(key_resolver, tenant_resolver)
            .with_metrics(crypto_metrics.clone()),
    );
    let worker_secrets = Arc::new(
        bedrock_lib::crypto::secrets::WorkerSecretResolver::new(
            client.clone(),
            dek_cache.clone(),
            providers.clone(),
            &node.location.region,
        )
        .with_metrics(crypto_metrics.clone()),
    );
    let directory = Arc::new(bedrock_lib::kv::DirectoryView::new(client.clone()));
    // Volume slots accept a holder only as the node its certificate names.
    let holder = pb::Holder {
        cell: cell.clone(),
        host: node.node_id.clone(),
    };
    let placement = Cells::new(client.clone(), &node.location, siblings);
    let customer = match workers {
        Some(workers) => workers,
        None => sandbox_executor(&config, &directory, tls.clone(), &admin, worker_secrets)?,
    };
    let host = ActorHost::new(
        &admin,
        cell,
        dc,
        volume::Host::start(peers.clone(), holder.clone()),
        Arc::new(placement),
        Arc::new(RustExecutor::new([
            (Kind::Kv, builtin::kv_handler(&admin, directory.clone())),
            (Kind::D1, builtin::d1_handler(client.clone())),
            (
                Kind::Cron,
                builtin::cron_handler(client.clone(), customer.clone()),
            ),
            (
                Kind::Queue,
                builtin::queue_handler(client.clone(), customer.clone()),
            ),
            (
                Kind::WorkflowIndex,
                builtin::workflow_index_handler(client.clone()),
            ),
        ])),
        customer.clone(),
        actor_crypto,
    )
    .with_sockets(&admin, client.clone(), config.sockets.clone())
    .map_err(|e| ConfigError(e.to_string()))?;
    let revocation_watch = host.spawn_revocation_watch(Duration::from_millis(250));
    let (members, target) = membership::View::new(COMPUTE, cell);
    let session = bedrock_lib::relays::client::Session::join(
        peers.clone(),
        config.relays.clone(),
        vec![target],
        membership::node_member(node, COMPUTE, vec![COMPUTE.into()], Vec::new()),
        BTreeMap::new(),
    )
    .map_err(|e| ConfigError(e.to_string()))?;
    let actors = host.clone();
    let left = Arc::new(AtomicBool::new(false));
    let mut router = bedrock_lib::transport::server(tls.as_ref())
        .add_service(
            pb::actors_server::ActorsServer::new(
                actors::serve::Actors::new(host, holder)
                    .with_kv(directory)
                    .with_volume(peers.clone(), config.relays.clone())
                    .with_metrics(&admin),
            )
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        )
        .add_service(
            pb::workers_server::WorkersServer::new(
                sandbox::Workers::new(customer, cell.clone()).until(left.clone()),
            )
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        );
    if let Some(analytics_cfg) = &config.analytics {
        let analytics_service = analytics_query::build_service(
            analytics_cfg,
            &node.location,
            &admin,
            client.clone(),
            dek_cache,
            providers,
            crypto_metrics,
        )?;
        router = router.add_service(
            bedrock_lib::analytics::pb::analytics_query_server::AnalyticsQueryServer::new(
                analytics_service,
            )
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        );
    }
    let mut server = bedrock_lib::transport::serve(router, node.listen, tls);
    let mut shutdown = std::pin::pin!(node::shutdown_signal());
    let mut readiness = tokio::time::interval(Duration::from_millis(100));
    let result = loop {
        tokio::select! {biased;
            () = &mut shutdown => break Ok(()),
            result = &mut server => break result.map_err(|e| ConfigError(format!("listen {}: {e}", node.listen))),
            _ = readiness.tick() => {
                admin.set_ready(session.ready());
                if let Err(error) = members.refresh(&session, &peers) {
                    tracing::warn!(%error, "membership view unreadable");
                }
            },
        }
    };
    admin.set_ready(false);
    revocation_watch.abort();
    let leave = async {
        actors.stop().await;
        session.drain().await;
        left.store(true, Ordering::Relaxed);
        tokio::time::sleep(LINGER).await;
    };
    server.serve_while(leave).await;
    server.close().await;
    tracing::info!("shutting down");
    result
}

#[cfg(test)]
#[path = "../tests/unit/config.rs"]
mod tests;
