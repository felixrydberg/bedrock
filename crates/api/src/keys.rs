//! Control-plane HTTP routes for regional tenant encryption keys (#231 / E-02).
//!
//! All routes require `control_token` via `bedrock_lib::http::bearer`:
//! - `GET  /control/tenants/{tenant_id}/keys/{region}`
//! - `POST /control/tenants/{tenant_id}/keys/{region}` -> `200 OK` with metadata (idempotent for active keys)
//! - `POST /control/tenants/{tenant_id}/keys/{region}/rotate-kek`
//! - `POST /control/tenants/{tenant_id}/keys/{region}/rotate-dek`
//! - `POST /control/tenants/{tenant_id}/keys/{region}/revoke`

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::{get, post};
use bedrock_lib::crypto::directory::TenantKeyManager;
use bedrock_lib::crypto::records::{TenantKeyRecord, tenant_key_path};
use bedrock_lib::crypto::{CryptoError, KekRef, KeyProvider, KeyState};
use bedrock_lib::node::KeysConfig;
use bedrock_lib::replication::writer::Writer;

use crate::Answer;

#[derive(Clone)]
struct KeyStateHandle {
    keys: Option<ConfiguredKeys>,
}

#[derive(Clone)]
struct ConfiguredKeys {
    writer: Arc<Writer>,
    manager: Arc<TenantKeyManager<Arc<Writer>>>,
    providers: BTreeMap<String, Arc<dyn KeyProvider>>,
}

/// Builds the `/control/tenants/...` router; returns `501 Not Implemented` when `keys` is `None`.
pub(crate) fn routes(writer: Arc<Writer>, keys: Option<KeysConfig>) -> Router {
    let keys = keys.map(|cfg| ConfiguredKeys {
        writer: writer.clone(),
        manager: Arc::new(TenantKeyManager::new(cfg.client, writer)),
        providers: cfg.providers,
    });
    Router::new()
        .route(
            "/control/tenants/{tenant_id}/keys/{region}",
            get(get_key).post(provision_key),
        )
        .route(
            "/control/tenants/{tenant_id}/keys/{region}/rotate-kek",
            post(rotate_kek),
        )
        .route(
            "/control/tenants/{tenant_id}/keys/{region}/rotate-dek",
            post(rotate_dek),
        )
        .route(
            "/control/tenants/{tenant_id}/keys/{region}/revoke",
            post(revoke_key),
        )
        .with_state(Arc::new(KeyStateHandle { keys }))
}

async fn get_key(
    State(state): State<Arc<KeyStateHandle>>,
    Path((tenant_id, region)): Path<(String, String)>,
) -> Answer {
    let Some(keys) = &state.keys else {
        return not_configured();
    };
    match keys.manager.read(&tenant_id, &region, 0).await {
        Ok(Some((record, _))) => json_ok(&record),
        Ok(None) => crypto_error(
            &keys.writer,
            &CryptoError::NotFound(format!("tenants/{tenant_id}/keys/{region}")),
        ),
        Err(err) => crypto_error(&keys.writer, &err),
    }
}

async fn provision_key(
    State(state): State<Arc<KeyStateHandle>>,
    Path((tenant_id, region)): Path<(String, String)>,
    body: Bytes,
) -> Answer {
    let Some(keys) = &state.keys else {
        return not_configured();
    };
    if !keys.writer.serving() {
        return not_leader(&keys.writer);
    }
    let (kek_ref, provider) = match prepare_mutation(keys, &tenant_id, &region, &body) {
        Ok(ready) => ready,
        Err((status, msg)) => return json_error(status, &msg),
    };
    match keys
        .manager
        .provision(&tenant_id, &region, &kek_ref, provider.as_ref())
        .await
    {
        Ok(record) => json_ok(&record),
        Err(err) => crypto_error(&keys.writer, &err),
    }
}

async fn rotate_kek(
    State(state): State<Arc<KeyStateHandle>>,
    Path((tenant_id, region)): Path<(String, String)>,
    body: Bytes,
) -> Answer {
    let Some(keys) = &state.keys else {
        return not_configured();
    };
    if !keys.writer.serving() {
        return not_leader(&keys.writer);
    }
    let (kek_ref, provider) = match prepare_mutation(keys, &tenant_id, &region, &body) {
        Ok(ready) => ready,
        Err((status, msg)) => return json_error(status, &msg),
    };
    match keys
        .manager
        .rotate_kek(&tenant_id, &region, &kek_ref, provider.as_ref())
        .await
    {
        Ok(record) => json_ok(&record),
        Err(err) => crypto_error(&keys.writer, &err),
    }
}

async fn rotate_dek(
    State(state): State<Arc<KeyStateHandle>>,
    Path((tenant_id, region)): Path<(String, String)>,
    body: Bytes,
) -> Answer {
    let Some(keys) = &state.keys else {
        return not_configured();
    };
    if !keys.writer.serving() {
        return not_leader(&keys.writer);
    }
    let (kek_ref, provider) = match prepare_mutation(keys, &tenant_id, &region, &body) {
        Ok(ready) => ready,
        Err((status, msg)) => return json_error(status, &msg),
    };
    match keys
        .manager
        .rotate_dek(&tenant_id, &region, &kek_ref, provider.as_ref())
        .await
    {
        Ok(record) => json_ok(&record),
        Err(err) => crypto_error(&keys.writer, &err),
    }
}

async fn revoke_key(
    State(state): State<Arc<KeyStateHandle>>,
    Path((tenant_id, region)): Path<(String, String)>,
) -> Answer {
    let Some(keys) = &state.keys else {
        return not_configured();
    };
    if !keys.writer.serving() {
        return not_leader(&keys.writer);
    }
    match keys.manager.revoke(&tenant_id, &region).await {
        Ok(record) => json_ok(&record),
        Err(err) => crypto_error(&keys.writer, &err),
    }
}

fn prepare_mutation(
    keys: &ConfiguredKeys,
    tenant_id: &str,
    region: &str,
    body: &[u8],
) -> Result<(KekRef, Arc<dyn KeyProvider>), (StatusCode, String)> {
    tenant_key_path(tenant_id, region).map_err(|err| error_response(&err))?;
    let kek_ref = parse_kek_ref(body).map_err(|err| error_response(&err))?;
    let provider = keys.providers.get(region).cloned().ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            format!("no key provider configured for region {region}"),
        )
    })?;
    Ok((kek_ref, provider))
}

fn parse_kek_ref(body: &[u8]) -> Result<KekRef, CryptoError> {
    let value: serde_json::Value = serde_json::from_slice(body)
        .map_err(|err| CryptoError::InvalidInput(format!("invalid JSON body: {err}")))?;
    let raw = value
        .get("kek_ref")
        .and_then(|v| v.as_str())
        .ok_or_else(|| CryptoError::InvalidInput("expected JSON field \"kek_ref\"".into()))?;
    KekRef::new(raw)
}

fn json_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    headers
}

fn json_ok(record: &TenantKeyRecord) -> Answer {
    (
        StatusCode::OK,
        json_headers(),
        record_json(record).to_string(),
    )
}

fn json_error(status: StatusCode, message: &str) -> Answer {
    (
        status,
        json_headers(),
        serde_json::json!({ "error": message }).to_string(),
    )
}

fn not_configured() -> Answer {
    json_error(
        StatusCode::NOT_IMPLEMENTED,
        "tenant key control is not configured",
    )
}

fn error_response(err: &CryptoError) -> (StatusCode, String) {
    let status = match err {
        CryptoError::InvalidInput(_) => StatusCode::BAD_REQUEST,
        CryptoError::NotFound(_) => StatusCode::NOT_FOUND,
        CryptoError::Revoked { .. } => StatusCode::CONFLICT,
        CryptoError::RegionDenied { .. } => StatusCode::FORBIDDEN,
        CryptoError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        CryptoError::Corruption(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, err.to_string())
}

fn leader_headers(writer: &Writer) -> HeaderMap {
    let mut headers = json_headers();
    if let Some(leader) = writer.leader().and_then(|l| l.parse().ok()) {
        headers.insert(crate::LEADER, leader);
    }
    headers
}

fn not_leader(writer: &Writer) -> Answer {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        leader_headers(writer),
        serde_json::json!({ "error": "this write API voter is not the leader" }).to_string(),
    )
}

fn crypto_error(writer: &Writer, err: &CryptoError) -> Answer {
    let (status, msg) = error_response(err);
    let headers = if matches!(err, CryptoError::Unavailable(_)) && !writer.serving() {
        leader_headers(writer)
    } else {
        json_headers()
    };
    (
        status,
        headers,
        serde_json::json!({ "error": msg }).to_string(),
    )
}

fn record_json(record: &TenantKeyRecord) -> serde_json::Value {
    let state = match record.key_state() {
        Ok(KeyState::Active) => "active",
        Ok(KeyState::Revoked) => "revoked",
        Err(_) => "unknown",
    };
    let versions: Vec<serde_json::Value> = record
        .versions
        .iter()
        .map(|entry| {
            serde_json::json!({
                "key_version": entry.key_version,
                "kek_ref": entry.kek_ref,
                "wrapped_dek_len": entry.wrapped_dek.len(),
                "created_at_ms": entry.created_at_ms,
            })
        })
        .collect();
    serde_json::json!({
        "tenant_id": record.tenant_id,
        "region": record.region,
        "active_version": record.active_version,
        "state": state,
        "versions": versions,
        "updated_at_ms": record.updated_at_ms,
    })
}
