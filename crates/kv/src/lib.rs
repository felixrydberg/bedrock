//! `bedrock-kv`: customer KV. It hosts no relay-fed datasets; it only joins the cell membership as service `kv`.
//! It reads the namespace directory from Quicksilver through the shared client and, with `manage_listen` set, serves
//! namespace management and values. Cache misses route through the Gateway to the namespace actor; this service
//! never reads a namespace database from S3 or subscribes to its data. `GET /hot-keys` on `admin_listen` lists the hot
//! keys this node's readers see ([`operations::hot_keys`]).

// The madsim build's tonic and axum handler types nest past the default limit (`operations::routes`).
#![recursion_limit = "256"]

pub mod namespaces;
pub mod operations;
pub mod storage;

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use bedrock_lib::membership;
use bedrock_lib::node::{self, ConfigError, NodeConfig, ServiceConfig};
use serde::Deserialize;

#[derive(Clone, Deserialize)]
pub struct KvConfig {
    #[serde(flatten)]
    pub service: ServiceConfig,
    /// Serves namespace management when set. Callers send `Authorization: Bearer <write_token>`: the credential that
    /// already lets them write the directory through `bedrock-api`.
    #[serde(default)]
    pub manage_listen: Option<SocketAddr>,
    /// `bedrock-api`'s write credential, required with `manage_listen`.
    #[serde(default)]
    pub write_token: Option<String>,
}

impl From<ServiceConfig> for KvConfig {
    fn from(service: ServiceConfig) -> Self {
        Self {
            service,
            manage_listen: None,
            write_token: None,
        }
    }
}

impl AsRef<NodeConfig> for KvConfig {
    fn as_ref(&self) -> &NodeConfig {
        &self.service.node
    }
}

impl fmt::Debug for KvConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KvConfig")
            .field("service", &self.service)
            .field("manage_listen", &self.manage_listen)
            .field(
                "write_token",
                &self.write_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Runs the node until Ctrl-C or SIGTERM. `main` and the simulation both start here.
/// Returns configuration, admin startup, or relay session initialization errors.
pub async fn run(config: KvConfig) -> Result<(), ConfigError> {
    let KvConfig {
        service: config,
        manage_listen,
        write_token,
    } = config;
    config.validate()?;
    check_hosts_nothing_pushed(&config)?;
    if manage_listen.is_some() && write_token.is_none() {
        return Err(ConfigError("manage_listen requires write_token".into()));
    }
    tracing::info!(node_id = %config.node.node_id, "starting bedrock-kv");
    let memory_mb = config.node.budget.memory_mb.unwrap_or(1024);
    let admin = node::start_admin(&config.node).await?;
    let (members, target) = membership::View::new("kv", &config.node.location.cell);
    let members = Arc::new(members);
    let tls = bedrock_lib::transport::tls::start(&config.node, "kv", &admin).await?;
    let peers = Arc::new(bedrock_lib::transport::Peers::new(&admin).with_tls(tls.clone()));
    let session = bedrock_lib::relays::client::Session::join(
        peers.clone(),
        config.relays.clone(),
        vec![target],
        membership::member(&config, "kv"),
        // Customer KV has no ranges.
        Default::default(),
    )
    .map_err(|e| ConfigError(e.to_string()))?;
    // The directory is read from Quicksilver holders found through the cell relays, not from a local copy.
    let client = Arc::new(bedrock_lib::client::Client::new(
        &admin,
        peers.clone(),
        config.relays.clone(),
        config.node.location.failure_domain.clone(),
    ));
    let directory_view = Arc::new(bedrock_lib::kv::DirectoryView::new(client));
    let values = Arc::new(operations::Values::new(
        &admin,
        directory_view.clone(),
        members.clone(),
        config.node.node_id.clone(),
        config.node.location.cell.clone(),
        memory_mb.saturating_mul(1024 * 1024) / 2,
    ));
    let hot = directory_view.client.clone();
    admin.route("/hot-keys", move || operations::hot_keys(hot.spread()));
    let router = bedrock_lib::transport::server(tls.as_ref()).add_service(
        bedrock_lib::replication::pb::reads_server::ReadsServer::new((*values).clone())
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES),
    );
    let mut serving = bedrock_lib::transport::serve(router, config.node.listen, tls.clone());
    let manage = match (manage_listen, write_token) {
        (Some(listen), Some(token)) => {
            let directory = Arc::new(namespaces::Directory::new(
                &admin,
                directory_view,
                namespaces::Api {
                    addresses: config.api.clone(),
                    token: token.clone(),
                    tls: tls.clone(),
                },
                config.node.location.region.clone(),
            ));
            let app = bedrock_lib::http::bearer(
                namespaces::routes(directory).merge(operations::routes(values)),
                &token,
            )?;
            let listener = tokio::net::TcpListener::bind(listen)
                .await
                .map_err(|e| ConfigError(format!("manage_listen {listen}: {e}")))?;
            Some(tokio::spawn(bedrock_lib::http::serve(
                listener, app, tls, None,
            )))
        }
        _ => None,
    };
    let mut readiness = tokio::time::interval(std::time::Duration::from_millis(100));
    let mut shutdown = std::pin::pin!(node::shutdown_signal());
    loop {
        tokio::select! {biased;
            ()=&mut shutdown=>break,
            served=&mut serving=>{
                served.map_err(|e| ConfigError(format!("listen {}: {e}", config.node.listen)))?;
                break;
            },
            _=readiness.tick()=>{
                admin.set_ready(session.ready());
                if let Err(error)=members.refresh(&session,&peers){
                    tracing::warn!(%error,"membership view unreadable");
                }
            },
        }
    }
    admin.set_ready(false);
    if let Some(manage) = manage {
        manage.abort();
    }
    serving.serve_while(session.drain()).await;
    serving.close().await;
    tracing::info!("shutting down");
    Ok(())
}

/// Customer KV has no pushed data; Quicksilver and CDN have separate binaries.
fn check_hosts_nothing_pushed(config: &ServiceConfig) -> Result<(), ConfigError> {
    if config.datasets.is_empty() {
        return Ok(());
    }
    Err(ConfigError(
        "bedrock-kv hosts no relay-fed datasets; datasets must be empty".into(),
    ))
}

#[cfg(test)]
#[path = "../tests/unit/startup.rs"]
mod tests;
