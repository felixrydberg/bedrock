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
pub mod bindings;
pub mod builtin;
pub mod runtime;
pub mod sandbox;

use std::collections::BTreeMap;
use std::sync::Arc;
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

#[derive(Debug, Clone, Deserialize)]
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

/// Ensures a configured Worker secret resolver matches the host's configured region.
fn validate_worker_secrets_region(
    node_region: &str,
    resolver_region: Option<&str>,
) -> Result<(), ConfigError> {
    if let Some(resolver_region) = resolver_region
        && !node_region.is_empty()
        && resolver_region != node_region
    {
        return Err(ConfigError(format!(
            "worker_secrets local_region {resolver_region:?} does not match node region {node_region:?}"
        )));
    }
    Ok(())
}

/// Customer code's executor: workerd when configured, otherwise one that refuses every spec.
fn sandbox_executor(
    config: &ComputeConfig,
    directory: &Arc<bedrock_lib::kv::DirectoryView>,
    tls: Option<Arc<bedrock_lib::transport::tls::Tls>>,
    admin: &bedrock_lib::admin::Admin,
    worker_secrets: Option<Arc<bedrock_lib::crypto::secrets::WorkerSecretResolver>>,
) -> Result<Arc<dyn Executor>, ConfigError> {
    validate_worker_secrets_region(
        &config.node.location.region,
        worker_secrets
            .as_deref()
            .map(bedrock_lib::crypto::secrets::WorkerSecretResolver::local_region),
    )?;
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
        let mut executor = sandbox::SandboxExecutor::new(
            Arc::new(workerd),
            Arc::new(sandbox::ClientServices {
                client: client.clone(),
                directory: directory.clone(),
                publisher,
            }),
        );
        if let Some(resolver) = worker_secrets {
            executor = executor.with_secret_resolver(resolver);
        }
        executor.register(admin, &config.node.location.cell);
        return Ok(Arc::new(executor));
    }
    let _ = (directory, tls, admin, worker_secrets);
    if let Some(compiled) = &config.compiled {
        compiled.validate(None)?;
    }
    Ok(Arc::new(RustExecutor::new([])))
}

/// Runs the host until Ctrl-C or SIGTERM. KV and D1 actors run here; other built-in kinds run in `builtin`. `main` and the simulation both start
/// here.
// ponytail: awake actors are not released on shutdown; their slots' 5 s lease lets another host claim them. Events
// accepted before shutdown get [`bedrock_lib::transport::DRAIN`] to finish.
pub async fn run(config: ComputeConfig, builtin: Arc<dyn Executor>) -> Result<(), ConfigError> {
    run_with_crypto(config, builtin, None, None).await
}

/// Runs the host with optional per-actor envelope encryption, background revocation polling, and Worker secret resolution.
pub async fn run_with_crypto(
    config: ComputeConfig,
    builtin: Arc<dyn Executor>,
    actor_crypto: Option<Arc<actors::crypto::ActorCrypto>>,
    worker_secrets: Option<Arc<bedrock_lib::crypto::secrets::WorkerSecretResolver>>,
) -> Result<(), ConfigError> {
    if config.relays.is_empty() {
        return Err(ConfigError("relays must not be empty".into()));
    }
    validate_worker_secrets_region(
        &config.node.location.region,
        worker_secrets
            .as_deref()
            .map(bedrock_lib::crypto::secrets::WorkerSecretResolver::local_region),
    )?;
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
    let directory = Arc::new(bedrock_lib::kv::DirectoryView::new(client.clone()));
    // Volume slots accept a holder only as the node its certificate names.
    let holder = pb::Holder {
        cell: cell.clone(),
        host: node.node_id.clone(),
    };
    let placement = Cells::new(client.clone(), &node.location, siblings);
    let customer = sandbox_executor(&config, &directory, tls.clone(), &admin, worker_secrets)?;
    let mut host = ActorHost::new(
        &admin,
        cell,
        dc,
        volume::Host::start(peers.clone(), holder.clone()),
        Arc::new(placement),
        Arc::new(
            RustExecutor::new([
                (Kind::Kv, builtin::kv_handler(&admin, directory.clone())),
                (Kind::D1, builtin::d1_handler(client.clone())),
            ])
            .with_fallback(builtin),
        ),
        customer.clone(),
    )
    .with_sockets(&admin, client.clone(), config.sockets.clone())
    .map_err(|e| ConfigError(e.to_string()))?;
    let revocation_watch = if let Some(crypto) = actor_crypto {
        host = host.with_crypto(crypto);
        Some(host.spawn_revocation_watch(Duration::from_millis(250)))
    } else {
        None
    };
    let (members, target) = membership::View::new(COMPUTE, cell);
    let session = bedrock_lib::relays::client::Session::join(
        peers.clone(),
        config.relays.clone(),
        vec![target],
        membership::node_member(node, COMPUTE, vec![COMPUTE.into()], Vec::new()),
        BTreeMap::new(),
    )
    .map_err(|e| ConfigError(e.to_string()))?;
    let router = bedrock_lib::transport::server(tls.as_ref())
        .add_service(
            pb::actors_server::ActorsServer::new(
                actors::serve::Actors::new(host, holder).with_kv(directory),
            )
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        )
        .add_service(
            pb::workers_server::WorkersServer::new(sandbox::Workers::new(customer, cell.clone()))
                .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
        );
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
    if let Some(watch) = revocation_watch {
        watch.abort();
    }
    session.drain().await;
    server.close().await;
    tracing::info!("shutting down");
    result
}

#[cfg(test)]
#[path = "../tests/unit/config.rs"]
mod tests;
