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
//! Writes are rate-limited per `{dataset}/{namespace}` under the `api` entries of `rate_limits` (#102 / B-56), a bulk
//! counting as one request: over its limit a write answers 429 with `Retry-After`, while a writer too busy to take it
//! answers 429 without one. Only the serving leader charges a write, and only a valid one: a follower's 503 and any 400
//! spend no token. An `Idempotency-Key` retry is charged like any write, so a limited caller recovers its original
//! sequence once it may write again, within the retry duration.
//!
//! The group's voters change only by operator command (#108 / B-67), on `write_listen` under `control_token`:
//! `GET /control/raft` lists the members; `POST /control/raft/members` with a JSON body `{"address", "write"}` adds a
//! node as a learner; `POST /control/raft/members/{id}/promote` makes a caught-up learner a voter;
//! `POST /control/raft/members/{id}/drain` marks a voter drained; `DELETE /control/raft/members/{id}` removes a member,
//! and `?force=true` skips the reachability and failure-domain checks for a lost node. Each answers the members as JSON
//! once the change applied, 409 when a safety check refuses it, and 503 (with `bedrock-leader`) to retry elsewhere or
//! later. A node not among the founding voters starts with `raft.join`: it serves only Raft traffic until the leader
//! names its member ID.

pub mod keys;

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, RawQuery, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::routing::{delete, get, post, put};
use bedrock_lib::admin::Admin;
use bedrock_lib::node::{self, ApiConfig, ConfigError};
use bedrock_lib::ratelimit::{self, Limiter};
use bedrock_lib::replication::writer::{
    CommitError, Group, MAX_BULK_BYTES, MemberCommand, MemberError, Persistence,
    PersistenceMetrics, Write, Writer,
};
use bedrock_lib::replication::{Operation, pb, quorum};
use bedrock_lib::transport;
use prost::Message;
use tokio::net::TcpListener;

/// On a follower's 503: the leader's write endpoint, from `raft.writes`.
pub const LEADER: &str = "bedrock-leader";
/// The service name of this binary's `rate_limits`.
pub const SERVICE: &str = "api";
/// The one writer group this node runs in its log store (#106 / B-65).
const GROUP: u64 = 0;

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
    ratelimit::validate(&config.rate_limits, &[SERVICE])
        .and_then(|()| validate_scopes(&config.rate_limits))
        .map_err(ConfigError)?;
    let limits = Arc::new(Limiter::new(
        &ratelimit::Metrics::new(&admin),
        SERVICE,
        &config.rate_limits,
    ));
    let (id, voters) = config.raft.group(&config.node.advertised())?;
    // Members accept Raft traffic only over mutual TLS.
    #[cfg(not(madsim))]
    if (voters.len() > 1 || config.raft.join || config.control_token.is_some())
        && config.node.tls.is_none()
    {
        return Err(ConfigError(
            "a write API group of more than one member, or one that may grow, requires tls".into(),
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
    let engine = bedrock_lib::storage::open_log(&config.node.data_dir, "raft")
        .map_err(|e| {
            ConfigError(format!(
                "opening the Raft log in {}: {e}; if it is damaged, follow \"A refused log\" in docs/spec/raft_writer.md",
                config.node.data_dir.join("raft").display()
            ))
        })?;
    if config.raft.join
        && quorum::fresh(&*engine, GROUP)
            .map_err(|e| ConfigError(format!("reading the Raft log: {e}")))?
        && !join(&config, voters.clone(), engine.clone(), tls.clone()).await?
    {
        return Ok(());
    }
    let group = Group {
        id,
        peers: Some(peers.clone()),
        voters,
        writes: config.raft.writes.clone(),
        domain: config.node.location.failure_domain.clone(),
        bootstrap: config.raft.bootstrap,
        group: GROUP,
        engine,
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
    let mut app = app(
        writer.clone(),
        config.write_token,
        config.bulk_max_bytes,
        limits,
    )?;
    if let Some(token) = &config.control_token {
        let keys = match config.keys.clone() {
            Some(keys) => keys,
            None => {
                if config.relays.is_empty() || config.crypto.is_empty() {
                    return Err(ConfigError(
                        "control_token requires keys or crypto + relays configuration".into(),
                    ));
                }
                let providers = config.crypto.build()?;
                let client = Arc::new(bedrock_lib::client::Client::new(
                    &admin,
                    peers.clone(),
                    config.relays.clone(),
                    config.node.location.failure_domain.clone(),
                ));
                bedrock_lib::node::KeysConfig { client, providers }
            }
        };
        app = app.merge(control(writer.clone(), token, keys)?);
    }
    let writes = TcpListener::bind(config.write_listen)
        .await
        .map_err(|e| ConfigError(format!("write_listen {}: {e}", config.write_listen)))?;
    let writes = tokio::spawn(bedrock_lib::http::serve(writes, app, tls.clone(), None));
    let router = transport::server(tls.as_ref())
        .add_service(
            bedrock_lib::replication::pb::relay_server::RelayServer::new(
                bedrock_lib::relays::Hub::writer(writer.clone(), peers),
            ),
        )
        .add_service(
            bedrock_lib::replication::pb::writer_raft_server::WriterRaftServer::new(
                writer.raft_service(),
            )
            .max_decoding_message_size(quorum::MAX_PACKET)
            .max_encoding_message_size(quorum::MAX_PACKET),
        );
    let mut replication = transport::serve(router, config.node.listen, tls);

    let result = tokio::select! {
        biased;
        () = follow_fence(&admin, &writer) => unreachable!("it never ends"),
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

/// Keeps `/ready` false while another writer holds the store of this node's leadership (#205). A follower stays ready.
async fn follow_fence(admin: &Admin, writer: &Writer) {
    loop {
        let fenced = writer.fenced();
        admin.set_ready(!fenced);
        writer.fenced_is(!fenced).await;
    }
}

/// Rejects an exact key no write can match: anything but a `{dataset}/{namespace}` the writer accepts, or customer
/// `kv`, which this API refuses.
pub fn validate_scopes(policies: &[ratelimit::Policy]) -> Result<(), String> {
    for p in policies.iter().filter(|p| p.key != ratelimit::ANY) {
        let reachable = p.key.split_once('/').is_some_and(|(dataset, namespace)| {
            dataset != "kv"
                && bedrock_lib::replication::materialized::validate_scope(dataset, namespace)
                    .is_ok()
        });
        if !reachable {
            return Err(format!(
                "rate_limits: {SERVICE}/{:?} must be a {{dataset}}/{{namespace}} this API writes",
                p.key
            ));
        }
    }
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
    let write = match write.validated() {
        Ok(write) => write,
        Err(error) => return answer(StatusCode::BAD_REQUEST, error.to_string()),
    };
    // Charged last, so a rejected write leaves no bucket. A leadership change between the check and the commit may
    // charge or spare one write; it still gets the writer's answer.
    if writer.serving()
        && let Err(limited) = api.limits.check(&format!(
            "{}/{}",
            write.write().dataset,
            write.write().namespace
        ))
    {
        return limited.http();
    }
    match writer.commit_validated(write).await {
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

/// Serves only Raft traffic until the leader names this node's member ID, which creates its log. False on shutdown.
async fn join(
    config: &ApiConfig,
    voters: Vec<String>,
    engine: Arc<dyn bedrock_lib::storage::StorageEngine>,
    tls: Option<Arc<transport::tls::Tls>>,
) -> Result<bool, ConfigError> {
    let (joining, joined) = quorum::Joining::new(GROUP, voters, engine);
    let router = transport::server(tls.as_ref()).add_service(
        pb::writer_raft_server::WriterRaftServer::new(joining)
            .max_decoding_message_size(quorum::MAX_PACKET)
            .max_encoding_message_size(quorum::MAX_PACKET),
    );
    let mut listener = transport::serve(router, config.node.listen, tls);
    tracing::info!("waiting to be added to the write API group");
    let id = tokio::select! {
        biased;
        () = node::shutdown_signal() => None,
        id = joined => id.ok(),
        served = &mut listener => {
            served.map_err(|e| ConfigError(format!("listen {}: {e}", config.node.listen)))?;
            None
        }
    };
    listener.close().await;
    Ok(id.is_some())
}

/// The membership and mandatory tenant-key control routes over `writer`, restricted to holders of `token`.
pub fn control(
    writer: Arc<Writer>,
    token: &str,
    keys: bedrock_lib::node::KeysConfig,
) -> Result<Router, ConfigError> {
    let routes = Router::new()
        .route("/control/raft", get(members))
        .route("/control/raft/members", post(add))
        .route("/control/raft/members/{id}", delete(remove))
        .route("/control/raft/members/{id}/{action}", post(change))
        .with_state(writer.clone())
        .merge(keys::routes(writer, keys));
    bedrock_lib::http::bearer(routes, token)
}

async fn members(State(writer): State<Arc<Writer>>) -> Answer {
    let leader = writer.leader();
    let body = serde_json::json!({
        "leader": leader,
        "members": listed(&writer.members()),
    });
    answer(StatusCode::OK, body.to_string())
}

async fn add(State(writer): State<Arc<Writer>>, body: Bytes) -> Answer {
    let added = serde_json::from_slice::<serde_json::Value>(&body).unwrap_or_default();
    let field = |name: &str| added.get(name).and_then(|v| v.as_str()).map(str::to_owned);
    let (Some(address), write) = (field("address"), field("write").unwrap_or_default()) else {
        return answer(
            StatusCode::BAD_REQUEST,
            "expected {\"address\": ..., \"write\": ...}".into(),
        );
    };
    let command = MemberCommand::Add { address, write };
    membership(&writer, command).await
}

async fn change(
    State(writer): State<Arc<Writer>>,
    Path((id, action)): Path<(u64, String)>,
) -> Answer {
    let command = match action.as_str() {
        "promote" => MemberCommand::Promote(id),
        "drain" => MemberCommand::Drain(id),
        _ => return answer(StatusCode::NOT_FOUND, "unknown membership action".into()),
    };
    membership(&writer, command).await
}

async fn remove(
    State(writer): State<Arc<Writer>>,
    Path(id): Path<u64>,
    RawQuery(query): RawQuery,
) -> Answer {
    let force = match query.as_deref() {
        None | Some("") => false,
        Some("force=true") => true,
        Some(_) => {
            return answer(
                StatusCode::BAD_REQUEST,
                "the only option is force=true".into(),
            );
        }
    };
    let command = MemberCommand::Remove { id, force };
    membership(&writer, command).await
}

async fn membership(writer: &Writer, command: MemberCommand) -> Answer {
    match writer.member(command).await {
        Ok(members) => answer(StatusCode::OK, listed(&members).to_string()),
        Err(MemberError::Refused(reason)) => answer(StatusCode::CONFLICT, reason),
        Err(error) => {
            let mut headers = HeaderMap::new();
            if let Some(leader) = writer.leader().and_then(|l| l.parse().ok()) {
                headers.insert(LEADER, leader);
            }
            (StatusCode::SERVICE_UNAVAILABLE, headers, error.to_string())
        }
    }
}

fn listed(members: &[pb::RaftMember]) -> serde_json::Value {
    members
        .iter()
        .map(|m| {
            serde_json::json!({
                "id": m.id,
                "address": m.address,
                "write": m.write,
                "voter": m.voter,
                "drained": m.drained,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "../tests/unit/startup.rs"]
mod tests;
