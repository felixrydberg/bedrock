//! `bedrock-api`: authoritative writes and revision ordering (B-09, #75 / B-09b).
//!
//! Writes arrive over HTTP on `write_listen` and commit through [`Writer`], a fixed-voter Raft group configured under
//! `[raft]` (a group of one without it); relays subscribe to the leader's committed log on `listen` (B-10), where the
//! voters also exchange Raft traffic. A follower answers writes and relay sessions with 503; for a write, its
//! `bedrock-leader` header names the leader's write endpoint when `raft.writes` lists it.
//!
//! `PUT /v1/{dataset}/{namespace}/{key}` sets the key to the request body and `DELETE` deletes it. The response body is
//! the committed sequence. An `Idempotency-Key` retry returns the original sequence while it remains
//! within the configured retry duration (24 hours by default). An expired retry is a new write. An `If-Match` header
//! holding a revision commits only if that is still the namespace's head, otherwise it answers 412 with the head
//! as the body and writes nothing.
//! `POST /v1/{dataset}/{namespace}` is a bulk (#76 / B-09c): its body is a protobuf `bedrock.replication.Bulk` of
//! distinct keys, which commit together as one revision with the same headers and response. A body over
//! `bulk_max_bytes` is rejected with 413; the caller splits a larger write and records the last revision.
//! Every write requires `Authorization: Bearer <write_token>`; the configured token grants access to all writes.
//! With `tls` configured, both listeners use TLS (B-55): relays need a node certificate, while write callers may
//! present one but still authenticate with the token.
//! Writes are rate-limited per `{dataset}/{namespace}` under the `api` entries of `rate_limits` (#102 / B-56): over
//! its limit a write answers 429 with `Retry-After`, while a writer too busy to take it answers 429 without one.

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::routing::{post, put};
use bedrock_lib::node::{self, ApiConfig, ConfigError};
use bedrock_lib::ratelimit::{self, Limiter};
use bedrock_lib::replication::writer::{
    CommitError, Group, MAX_BULK_BYTES, Persistence, PersistenceMetrics, Write, Writer,
};
use bedrock_lib::replication::{Operation, pb};
use bedrock_lib::transport;
use prost::Message;
use tokio::net::TcpListener;

/// On a follower's 503: the leader's write endpoint, from `raft.writes`.
pub const LEADER: &str = "bedrock-leader";
/// The service name of this binary's `rate_limits`.
pub const SERVICE: &str = "api";

/// Runs the node until Ctrl-C or SIGTERM. `main` and the simulation both start here.
pub async fn run(config: ApiConfig) -> Result<(), ConfigError> {
    tracing::info!(node_id = %config.node.node_id, "starting bedrock-api");
    let admin = node::start_admin(&config.node).await?;
    let tls = transport::tls::start(&config.node, "api", &admin).await?;
    config
        .retention
        .validate()
        .map_err(|error| ConfigError(error.to_string()))?;
    if config.bulk_max_bytes == 0 || config.bulk_max_bytes > MAX_BULK_BYTES {
        return Err(ConfigError(format!(
            "bulk_max_bytes must be between 1 and {MAX_BULK_BYTES}"
        )));
    }
    ratelimit::validate(&config.rate_limits, &[SERVICE]).map_err(ConfigError)?;
    let limits = Arc::new(Limiter::new(
        &ratelimit::Metrics::new(&admin),
        SERVICE,
        &config.rate_limits,
    ));
    let (id, voters) = config.raft.group(&config.node.advertised())?;
    // Voters accept Raft traffic only over mutual TLS.
    #[cfg(not(madsim))]
    if voters.len() > 1 && config.node.tls.is_none() {
        return Err(ConfigError(
            "a write API group of more than one voter requires tls".into(),
        ));
    }
    #[cfg(not(madsim))]
    let factory = Arc::new(bedrock_lib::storage::slate::SlateFactory::new(
        bedrock_lib::s3::object_store(&config.s3)
            .map_err(|error| ConfigError(error.to_string()))?,
    ));
    #[cfg(madsim)]
    let factory = bedrock_lib::sim::namespaces();
    let peers = Arc::new(transport::Peers::new(&admin).with_tls(tls.clone()));
    let group = Group {
        id,
        peers: (voters.len() > 1).then(|| peers.clone()),
        voters,
        writes: config.raft.writes.clone(),
        bootstrap: config.raft.bootstrap,
        engine: raft_log(&config.node)
            .map_err(|e| ConfigError(format!("opening the Raft log: {e}")))?,
        settings: config.raft.settings.clone(),
    };
    let writer = Writer::start(
        bedrock_lib::wall_ms,
        Persistence {
            factory,
            retention: config.retention,
            metrics: PersistenceMetrics::new(&admin),
        },
        group,
    )
    .await
    .map_err(|e| ConfigError(format!("opening durable state: {e}")))?;
    let introspected = Arc::downgrade(&writer);
    let limited = Arc::downgrade(&limits);
    admin.introspect(move |view, _| -> Option<String> {
        match view {
            "writer" => Some(introspection(&*introspected.upgrade()?)),
            "rate_limits" => Some(limited.upgrade()?.introspect().to_string()),
            _ => None,
        }
    });
    let app = app(
        writer.clone(),
        config.write_token,
        config.bulk_max_bytes,
        limits,
    )?;
    let writes = TcpListener::bind(config.write_listen)
        .await
        .map_err(|e| ConfigError(format!("write_listen {}: {e}", config.write_listen)))?;
    let writes = tokio::spawn(bedrock_lib::http::serve(writes, app, tls.clone(), None));
    let router = transport::server(tls.as_ref())
        .add_service(
            bedrock_lib::replication::pb::relay_server::RelayServer::new(
                bedrock_lib::relays::Hub::writer(
                    config.node.node_id.clone(),
                    writer.clone(),
                    peers,
                ),
            ),
        )
        .add_service(
            bedrock_lib::replication::pb::writer_raft_server::WriterRaftServer::new(
                writer.raft_service(),
            )
            .max_decoding_message_size(bedrock_lib::replication::quorum::MAX_PACKET)
            .max_encoding_message_size(bedrock_lib::replication::quorum::MAX_PACKET),
        );
    let mut replication = transport::serve(router, config.node.listen, tls);

    admin.set_ready(true);
    let result = tokio::select! {
        biased;
        () = node::shutdown_signal() => Ok(()),
        () = writer.stopped() => Err(ConfigError("write log stopped; the API must restart to reopen it".into())),
        served = &mut replication => {
            served.map_err(|e| ConfigError(format!("listen {}: {e}", config.node.listen)))
        }
    };
    admin.set_ready(false);
    writes.abort();
    replication.close().await;
    result?;
    writer
        .close()
        .await
        .map_err(|e| ConfigError(format!("closing durable state: {e}")))?;
    tracing::info!("shutting down");
    Ok(())
}

/// The write routes over `writer`, restricted to holders of `write_token`, taking bulks of up to `bulk_max_bytes`
/// within `limits`.
pub fn app(
    writer: Arc<Writer>,
    write_token: String,
    bulk_max_bytes: usize,
    limits: Arc<Limiter>,
) -> Result<Router, ConfigError> {
    let routes = Router::new()
        .route("/v1/{dataset}/{namespace}/{*key}", put(write).delete(write))
        .route(
            "/v1/{dataset}/{namespace}",
            post(bulk).layer(DefaultBodyLimit::max(bulk_max_bytes)),
        )
        .with_state(Arc::new(Api { writer, limits }));
    bedrock_lib::http::bearer(routes, &write_token)
}

struct Api {
    writer: Arc<Writer>,
    limits: Arc<Limiter>,
}

type Answer = (StatusCode, HeaderMap, String);

fn answer(status: StatusCode, body: String) -> Answer {
    (status, HeaderMap::new(), body)
}

async fn write(
    State(api): State<Arc<Api>>,
    Path((dataset, namespace, key)): Path<(String, String, String)>,
    method: Method,
    headers: HeaderMap,
    value: Bytes,
) -> Answer {
    let operation = match method {
        Method::DELETE => Operation::Delete,
        _ => Operation::Set(value.to_vec()),
    };
    commit(
        &api,
        dataset,
        namespace,
        key.into_bytes(),
        operation,
        &headers,
    )
    .await
}

async fn bulk(
    State(api): State<Arc<Api>>,
    Path((dataset, namespace)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Answer {
    let Ok(bulk) = pb::Bulk::decode(body) else {
        return answer(StatusCode::BAD_REQUEST, "invalid bulk protobuf".into());
    };
    let changes = bulk.changes.into_iter().map(|c| (c.key, c.value)).collect();
    commit(
        &api,
        dataset,
        namespace,
        Vec::new(),
        Operation::Bulk(changes),
        &headers,
    )
    .await
}

async fn commit(
    api: &Api,
    dataset: String,
    namespace: String,
    key: Vec<u8>,
    operation: Operation,
    headers: &HeaderMap,
) -> Answer {
    if dataset == "kv" {
        return answer(
            StatusCode::BAD_REQUEST,
            "customer KV writes go through the KV actor API".into(),
        );
    }
    if let Err(limited) = api.limits.check(&format!("{dataset}/{namespace}")) {
        return limited.http();
    }
    let writer = &api.writer;
    let idempotency_key = match headers.get("idempotency-key").map(|k| k.to_str()) {
        None => None,
        Some(Ok(key)) if !key.is_empty() => Some(key.to_owned()),
        Some(_) => return answer(StatusCode::BAD_REQUEST, "invalid Idempotency-Key".into()),
    };
    let expected = match headers.get(header::IF_MATCH).map(|revision| {
        let revision = revision.to_str().ok();
        revision.and_then(|revision| revision.parse::<u64>().ok())
    }) {
        None => None,
        Some(Some(revision)) => Some(revision),
        Some(None) => return answer(StatusCode::BAD_REQUEST, "invalid If-Match".into()),
    };
    let write = Write {
        dataset,
        namespace,
        key,
        operation,
        idempotency_key,
        expected,
    };
    match writer.commit(write).await {
        Ok(sequence) => answer(StatusCode::OK, sequence.to_string()),
        Err(error) => {
            let status = match error {
                CommitError::Invalid(_) => StatusCode::BAD_REQUEST,
                CommitError::Busy => StatusCode::TOO_MANY_REQUESTS,
                // The body is the head, so the caller can re-read at it and plan again.
                CommitError::Conflict { head } => {
                    return answer(StatusCode::PRECONDITION_FAILED, head.to_string());
                }
                CommitError::NotLeader => {
                    let mut headers = HeaderMap::new();
                    if let Some(leader) = writer.leader().and_then(|l| l.parse().ok()) {
                        headers.insert(LEADER, leader);
                    }
                    return (StatusCode::SERVICE_UNAVAILABLE, headers, error.to_string());
                }
                CommitError::Fenced | CommitError::Unavailable(_) => {
                    StatusCode::SERVICE_UNAVAILABLE
                }
            };
            answer(status, error.to_string())
        }
    }
}

/// `/introspect/writer`: the Raft positions and every namespace's retained tail.
fn introspection(writer: &Writer) -> String {
    let positions = writer.positions();
    let namespaces: Vec<_> = writer
        .tails()
        .into_iter()
        .map(|t| {
            serde_json::json!({
                "dataset": t.dataset,
                "namespace": t.namespace,
                "head": t.head,
                "durable": t.durable,
                "tail": t.tail,
            })
        })
        .collect();
    serde_json::json!({
        "serving": writer.serving(),
        "committed": positions.committed,
        "applied": positions.applied,
        "truncated": positions.truncated,
        "tail": positions.tail,
        "namespaces": namespaces,
    })
    .to_string()
}

/// The local Raft log, beside this node's other state.
fn raft_log(
    node: &node::NodeConfig,
) -> bedrock_lib::storage::StorageResult<Arc<dyn bedrock_lib::storage::StorageEngine>> {
    #[cfg(not(madsim))]
    {
        bedrock_lib::storage::rocksdb::RocksDbAdapter::open(
            &node.data_dir.join("raft"),
            "raft",
            &Default::default(),
        )
        .map(|engine| Arc::new(engine) as Arc<dyn bedrock_lib::storage::StorageEngine>)
    }
    #[cfg(madsim)]
    {
        Ok(bedrock_lib::sim::engine(&node.data_dir, "raft"))
    }
}

#[cfg(test)]
#[path = "../tests/unit/startup.rs"]
mod tests;
