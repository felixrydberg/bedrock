//! The connection to one cluster: its config, and reads and writes over the services' own APIs.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes, Publisher, S3, WriteApi};
use bedrock_lib::client::{Client, Location};
use bedrock_lib::datasets::capabilities::{AUTH, COMPUTE, QUICKSILVER};
use bedrock_lib::deploy::{self, Deployer};
use bedrock_lib::node::{self, DEFAULT_BULK_MAX_BYTES, TlsConfig};
use bedrock_lib::relays::client::{Selection, Session, Target, applied_at};
use bedrock_lib::s3::S3Config;
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::storage::{Entry, KeyRange, StorageEngine};
use bedrock_lib::transport::Peers;
use bedrock_lib::transport::tls::{Identity, Tls};
use figment::Figment;
use figment::providers::{Format, Toml};
use serde::Deserialize;

use super::Result;
use super::decode::{self, Row};

/// Tries, a second apart, for a record that may not have reached the replica that answers.
pub const TRIES: u32 = 5;

/// How long to wait for a relay to stream a whole namespace.
const FOLLOW: Duration = Duration::from_secs(15);
/// Longer than any request the Gateway waits for.
const HTTP: Duration = Duration::from_secs(90);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The node ID and a host that `tls`'s certificate names, of service `compute` in `location`'s cell.
    pub node_id: String,
    pub host: String,
    /// The cell to talk to.
    pub location: node::Location,
    /// Unset for a cluster without node TLS.
    pub tls: Option<TlsConfig>,
    /// The cell's relays.
    pub relays: Vec<String>,
    /// The relays of the DC's other cells, by cell, to reach actor slots there.
    #[serde(default)]
    pub siblings: BTreeMap<String, Vec<String>>,
    /// The write API's addresses.
    pub api: Vec<String>,
    pub write_token: String,
    /// The write API's `control_token`, for `raft`.
    pub control_token: Option<String>,
    /// `bedrock-kv`'s `manage_listen`.
    pub kv: String,
    /// The URL of the Gateway's public listener, and its `api_host`. API keys go there, and the listener itself is plain
    /// HTTP: across a network, name what ends TLS in front of it, with `https://` and a publicly trusted certificate.
    pub gateway: String,
    pub api_host: String,
    /// Where a browser reaches the Gateway's `deployments_domain`, with `*` for the first label, such as
    /// `https://*.example.com`.
    pub deployments_url: Option<String>,
    /// An API key of `tenant`.
    pub api_key: Option<String>,
    /// The tenant commands act for by default.
    pub tenant: String,
    /// The bucket artifacts are published to.
    pub s3: S3Config,
    /// Every process's admin address, by name.
    pub nodes: BTreeMap<String, String>,
}

pub struct Cluster {
    pub config: Config,
    pub client: Client,
    pub http: reqwest::Client,
    /// For `gateway`, whose certificate is not of the nodes' CA.
    pub public: reqwest::Client,
    peers: Arc<Peers>,
    tls: Option<Arc<Tls>>,
}

impl Cluster {
    pub async fn connect(path: &Path) -> Result<Self> {
        let config: Config = Figment::new()
            .merge(Toml::file_exact(path))
            .extract()
            .map_err(|e| {
                // Of a syntax error, the position: the lines after it quote the file, and it holds the write token.
                let error = e.to_string();
                let error = error.lines().next().unwrap_or_default();
                format!("config {}: {error}", path.display())
            })?;
        let admin = Admin::new();
        let http = || {
            reqwest::Client::builder()
                .timeout(HTTP)
                .redirect(reqwest::redirect::Policy::none())
        };
        let public = http().build()?;
        let mut http = http();
        let mut tls = None;
        if let Some(files) = &config.tls {
            let ca =
                std::fs::read(&files.ca).map_err(|e| format!("{}: {e}", files.ca.display()))?;
            http = http.tls_certs_only(reqwest::Certificate::from_pem_bundle(&ca)?);
            // The one service whose certificate may both read a cell's tables and records, and volume slots.
            let identity = Identity {
                service: COMPUTE.into(),
                cell: config.location.cell.clone(),
                node_id: config.node_id.clone(),
                host: config.host.clone(),
            };
            tls = Some(Tls::start(files, identity, &admin).await?);
        }
        let peers = Arc::new(Peers::new(&admin).with_tls(tls.clone()));
        Ok(Self {
            client: client(&config, &peers),
            http: http.build()?,
            public,
            config,
            peers,
            tls,
        })
    }

    /// Of the listeners that use TLS when the nodes do.
    pub fn scheme(&self) -> &'static str {
        if self.tls.is_some() { "https" } else { "http" }
    }

    pub async fn send(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<(reqwest::StatusCode, Vec<u8>)> {
        let response = request.send().await?;
        Ok((response.status(), response.bytes().await?.into()))
    }

    pub async fn admin(&self, address: &str, path: &str) -> Result<(reqwest::StatusCode, Vec<u8>)> {
        let path = path.trim_start_matches('/');
        let url = format!("http://{address}/{path}");
        self.send(self.http.get(url).timeout(Duration::from_secs(5)))
            .await
    }

    /// `key`'s value and the revision that proves it, or its absence.
    pub async fn get(
        &self,
        dataset: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        if dataset == AUTH {
            let (revision, rows) = self.follow(dataset, namespace).await?;
            let row = rows.into_iter().find(|(k, _)| k == key.as_bytes());
            return Ok((revision, row.map(|(_, value)| value)));
        }
        let key = key.as_bytes();
        let found = self.client.get(dataset, dataset, namespace, key, 0).await?;
        Ok((found.revision, found.value))
    }

    /// The records under `prefix`, decoded, and the lowest revision they were read at.
    pub async fn rows(
        &self,
        dataset: &str,
        namespace: &str,
        prefix: &str,
    ) -> Result<(u64, Vec<Row>)> {
        let (revision, mut entries) = if dataset == AUTH {
            self.follow(dataset, namespace).await?
        } else {
            self.list(dataset, namespace, prefix, 0).await?
        };
        entries.retain(|(key, _)| key.starts_with(prefix.as_bytes()));
        let rows = entries
            .iter()
            .map(|(key, value)| decode::row(dataset, namespace, key, value))
            .collect();
        Ok((revision, rows))
    }

    /// Every record but an API key that can name a tenant or a Worker.
    pub async fn resources(&self) -> Result<Vec<Row>> {
        let (infrastructure, deployments) = tokio::try_join!(
            self.rows(QUICKSILVER, "infrastructure", ""),
            self.rows(QUICKSILVER, deploy::NAMESPACE, ""),
        )?;
        Ok([infrastructure.1, deployments.1].concat())
    }

    /// The raw entries under `prefix` of a dataset with range owners, each read at `min_revision` or later.
    pub async fn list(
        &self,
        dataset: &str,
        namespace: &str,
        prefix: &str,
        min_revision: u64,
    ) -> Result<(u64, Vec<Entry>)> {
        let mut entries: Vec<Entry> = Vec::new();
        let mut revision = u64::MAX;
        let mut tries = 1;
        loop {
            let after = entries.last().map(|(key, _)| key.clone());
            let after = after.unwrap_or_default();
            let page = self
                .client
                .list(
                    dataset,
                    dataset,
                    namespace,
                    prefix.as_bytes(),
                    &after,
                    0,
                    min_revision,
                )
                .await;
            let page = match page {
                // While every holder is behind `min_revision`: the client leaves one out for a second after it said so.
                Err(status)
                    if min_revision > 0
                        && tries < TRIES
                        && matches!(
                            status.code(),
                            tonic::Code::Aborted | tonic::Code::Unavailable
                        ) =>
                {
                    tries += 1;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                page => page?,
            };
            revision = revision.min(page.revision);
            entries.extend(page.entries);
            if !page.more {
                return Ok((revision, entries));
            }
        }
    }

    /// A whole namespace from a relay, as a Gateway gets `auth/keys`: no service answers reads of it.
    async fn follow(&self, dataset: &str, namespace: &str) -> Result<(u64, Vec<Entry>)> {
        // Apart from the session's own markers in the engine.
        const ROWS: &[u8] = b"row/";
        let engine: Arc<dyn StorageEngine> = Arc::new(MemoryEngine::new("cli"));
        let target = Target {
            selection: Selection {
                dataset: dataset.into(),
                namespace: namespace.into(),
            },
            engine: engine.clone(),
            prefix: ROWS.into(),
            span: None,
        };
        let session = Session::start(self.peers.clone(), self.config.relays.clone(), vec![target])?;
        let ready = async {
            while !session.ready() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        if tokio::time::timeout(FOLLOW, ready).await.is_err() {
            let cause = session.error().map_or(String::new(), |e| format!(": {e}"));
            return Err(
                format!("no relay streamed {dataset}/{namespace} in {FOLLOW:?}{cause}").into(),
            );
        }
        session.stop().await;
        // One snapshot of both, as the session may have applied more since it was ready.
        let snapshot = engine.snapshot()?;
        let mut entries = Vec::new();
        for entry in snapshot.scan(&KeyRange::prefix(ROWS))? {
            let (key, value) = entry?;
            entries.push((key[ROWS.len()..].to_vec(), value));
        }
        let revision = match applied_at(&*snapshot, dataset, namespace, ROWS, None)? {
            Some(revision) => revision,
            // Nothing was ever committed to it.
            None if entries.is_empty() => 0,
            None => {
                return Err(format!("{dataset}/{namespace} was being replaced; try again").into());
            }
        };
        Ok((revision, entries))
    }

    /// Commits `changes` in one revision, with `expected` only while the namespace is still at it.
    pub async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> std::result::Result<u64, cdn::Error> {
        let writes = self.writes();
        writes.commit(dataset, namespace, changes, expected).await
    }

    pub fn writes(&self) -> WriteApi {
        WriteApi {
            addresses: self.config.api.clone(),
            token: self.config.write_token.clone(),
            tls: self.tls.clone(),
        }
    }

    pub fn deployer(&self) -> Result<Deployer> {
        let store = bedrock_lib::s3::object_store(&self.config.s3)?;
        Ok(Deployer {
            client: client(&self.config, &self.peers),
            publisher: Publisher {
                origin: Arc::new(S3::new(store, None)),
                bulks: Arc::new(self.writes()),
                bulk_max_bytes: DEFAULT_BULK_MAX_BYTES,
            },
        })
    }
}

fn client(config: &Config, peers: &Arc<Peers>) -> Client {
    Client::ephemeral(peers.clone(), config.relays.clone())
        .with_siblings(config.siblings.clone())
        .with_home(Location {
            region: config.location.region.clone(),
            dc: config.location.dc.clone(),
            cell: config.location.cell.clone(),
        })
}
