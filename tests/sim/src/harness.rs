//! Shared deterministic simulation test harness (#25 / B-23).
//!
//! Provides runtime runners, node/service config builders, node spawning, polling loops, and HTTP
//! helpers used across `tests/sim/tests/*.rs`.

use std::time::Duration;

use bedrock_lib::node::{
    ApiConfig, Budget, ConfigError, DEFAULT_BULK_MAX_BYTES, Location, MembershipSettings,
    NodeConfig, RelayConfig, Role, ServiceConfig, Tier,
};
use bedrock_lib::s3::S3Config;
use http_body_util::Full;
use hyper::body::Bytes;
use madsim::Config;
use madsim::runtime::{Handle, NodeHandle, Runtime};
use serde_json::Value;
use tokio::time::sleep;

/// Runs `future` to completion in a fresh deterministic madsim runtime with default config.
pub fn run<F: Future>(seed: u64, future: F) -> F::Output {
    Runtime::with_seed_and_config(seed, Config::default()).block_on(future)
}

/// Formats each IP in `ips` as `"{ip}:{port}"`.
pub fn addresses(ips: &[&str], port: u16) -> Vec<String> {
    ips.iter().map(|ip| format!("{ip}:{port}")).collect()
}

/// Builds a `NodeConfig` on standard ports (`7000` listen, `7001` admin) in region `"eu"`, DC
/// `"arn1"`, with data directory `"/data/{name}"`.
pub fn node(name: &str, ip: &str, cell: &str) -> NodeConfig {
    NodeConfig {
        node_id: name.into(),
        location: Location {
            region: "eu".into(),
            dc: "arn1".into(),
            cell: cell.into(),
            failure_domain: String::new(),
        },
        listen: format!("{ip}:7000").parse().unwrap(),
        advertise: None,
        admin_listen: format!("{ip}:7001").parse().unwrap(),
        data_dir: format!("/data/{name}").into(),
        budget: Budget::default(),
        tls: None,
    }
}

/// Builds a simulated `S3Config` pointing at `endpoint`.
pub fn s3(endpoint: &str) -> S3Config {
    S3Config {
        endpoint: endpoint.into(),
        bucket: "bedrock".into(),
        region: "us-east-1".into(),
        access_key_id: "sim".into(),
        secret_access_key: "sim".into(),
        max_attempts: 3,
        attempt_timeout_ms: 30_000,
    }
}

/// Builds an `ApiConfig` named `"api"` in cell `"eu-1a"` with write listener on `{ip}:7002`.
pub fn api(ip: &str, token: &str, s3_endpoint: &str) -> ApiConfig {
    ApiConfig {
        node: node("api", ip, "eu-1a"),
        write_listen: format!("{ip}:7002").parse().unwrap(),
        write_token: token.into(),
        control_token: None,
        retention: Default::default(),
        bulk_max_bytes: DEFAULT_BULK_MAX_BYTES,
        rate_limits: Vec::new(),
        raft: Default::default(),
        relays: Vec::new(),
        crypto: Default::default(),
        keys: None,
        s3: s3(s3_endpoint),
    }
}

/// Builds a cell-tier `RelayConfig` with membership enabled and bootstrapped.
///
/// `upstreams` and `relays` are IP addresses (port `7000` is appended). `relays` lists all cell
/// relays including `ip`; `ip` is excluded from `replay_peers` and all entries are registered in
/// `voter_ids`. Pass an empty `token` to leave `write_token` unset.
pub fn cell_relay(
    ip: &str,
    cell: &str,
    upstreams: &[&str],
    relays: &[&str],
    token: &str,
    grace: Duration,
) -> RelayConfig {
    let peers: Vec<&str> = relays.iter().copied().filter(|peer| *peer != ip).collect();
    RelayConfig {
        node: node(ip, ip, cell),
        tier: Tier::Cell,
        upstreams: addresses(upstreams, 7000),
        replay_peers: addresses(&peers, 7000),
        replay: Default::default(),
        membership: Some(MembershipSettings {
            voter_ids: relays
                .iter()
                .map(|peer| (format!("{peer}:7000"), (*peer).into()))
                .collect(),
            bootstrap: true,
            grace_ms: grace.as_millis() as u64,
            replicas: Default::default(),
            max_moving: Default::default(),
        }),
        write_token: (!token.is_empty()).then(|| token.into()),
    }
}

/// Builds a Region- or DC-tier `RelayConfig` without cell membership or a write token.
///
/// `upstreams` and `relays` are IP addresses (port `7000` is appended). `relays` lists all
/// same-tier relays (including `ip`, which is excluded from `replay_peers`).
pub fn upper_relay(ip: &str, tier: Tier, upstreams: &[&str], relays: &[&str]) -> RelayConfig {
    let peers: Vec<&str> = relays.iter().copied().filter(|peer| *peer != ip).collect();
    RelayConfig {
        node: node(ip, ip, ""),
        tier,
        upstreams: addresses(upstreams, 7000),
        replay_peers: addresses(&peers, 7000),
        replay: Default::default(),
        membership: None,
        write_token: None,
    }
}

/// Builds an L2 `ServiceConfig` subscribed to `datasets` through `relays` (port `7000`) and
/// writing to `api` (port `7002`).
pub fn service(
    name: &str,
    ip: &str,
    cell: &str,
    relays: &[&str],
    api: &str,
    datasets: &[&str],
) -> ServiceConfig {
    ServiceConfig {
        node: node(name, ip, cell),
        roles: vec![Role::L2],
        datasets: datasets.iter().map(|d| (*d).into()).collect(),
        relays: addresses(relays, 7000),
        api: vec![format!("{api}:7002")],
    }
}

/// Spawns a simulated node running `start`. The future is boxed so large binary `run` futures do
/// not overflow the stack in debug builds.
pub fn spawn<F>(name: &str, ip: &str, start: impl Fn() -> F + Send + Sync + 'static) -> NodeHandle
where
    F: Future<Output = Result<(), ConfigError>> + 'static,
{
    Handle::current()
        .create_node()
        .name(name)
        .ip(ip.parse().unwrap())
        .init(move || {
            let run = Box::pin(start());
            async move { run.await.unwrap() }
        })
        .build()
}

/// Polls `f` every `step` until it returns `Some(value)`, panicking with `what` if `within`
/// elapses first.
pub async fn until_some<T, F>(
    what: &str,
    within: Duration,
    step: Duration,
    mut f: impl FnMut() -> F,
) -> T
where
    F: Future<Output = Option<T>>,
{
    let deadline = bedrock_lib::monotonic_now() + within;
    loop {
        if let Some(value) = f().await {
            return value;
        }
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "{what} within {within:?}"
        );
        sleep(step).await;
    }
}

/// Polls `f` every `step` until it returns `true`, panicking with `what` if `within` elapses
/// first.
pub async fn until_ok(what: &str, within: Duration, step: Duration, mut f: impl FnMut() -> bool) {
    let deadline = bedrock_lib::monotonic_now() + within;
    while !f() {
        assert!(
            bedrock_lib::monotonic_now() < deadline,
            "{what} within {within:?}"
        );
        sleep(step).await;
    }
}

/// Sends one HTTP/1 request to `addr` (`host:port`) with optional bearer `token` and
/// `idempotency_key`, returning `(status_code, body_bytes)` or `Err(detail)` on transport/timeout
/// failure.
pub async fn http_send(
    addr: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    idempotency_key: Option<&str>,
    body: impl Into<Bytes>,
    timeout: Duration,
) -> Result<(u16, Bytes), String> {
    let mut builder = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", addr);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    if let Some(key) = idempotency_key {
        builder = builder.header("idempotency-key", key);
    }
    let request = builder
        .body(Full::new(body.into()))
        .map_err(|error| error.to_string())?;
    let (status, bytes) = bedrock_lib::http::send(addr, None, request, timeout).await?;
    Ok((status.as_u16(), bytes))
}

/// Sends one HTTP/1 request to `addr` (`host:port`) with optional bearer `token` (30 s timeout)
/// and parses the response as JSON, falling back to `Value::String` on non-JSON bodies or
/// `(0, Value::String(error))` on transport/timeout failure.
pub async fn http_json(
    addr: &str,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> (u16, Value) {
    match http_send(
        addr,
        method,
        path,
        token,
        None,
        body.to_owned(),
        Duration::from_secs(30),
    )
    .await
    {
        Ok((status, bytes)) => (
            status,
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned())),
        ),
        Err(error) => (0, Value::String(error)),
    }
}

/// Builds a shared `SimKeyProvider` and matching `RegionKeyProviders` router for `region`.
pub fn sim_providers(
    region: &str,
) -> (
    std::sync::Arc<bedrock_lib::crypto::sim::SimKeyProvider>,
    std::sync::Arc<bedrock_lib::crypto::RegionKeyProviders>,
) {
    let provider = std::sync::Arc::new(
        bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region(region),
    );
    let providers = std::sync::Arc::new(
        bedrock_lib::crypto::RegionKeyProviders::new().with_region(region, provider.clone()),
    );
    (provider, providers)
}

/// Builds a `WorkerSecretResolver` for `region` backed by a fresh `SimKeyProvider`.
pub fn test_secret_resolver(
    region: &str,
) -> std::sync::Arc<bedrock_lib::crypto::secrets::WorkerSecretResolver> {
    let admin = bedrock_lib::admin::Admin::new();
    let client = std::sync::Arc::new(bedrock_lib::client::Client::new(
        &admin,
        std::sync::Arc::new(bedrock_lib::transport::Peers::new(&admin)),
        Vec::new(),
        String::new(),
    ));
    let (_, providers) = sim_providers(region);
    let cache = std::sync::Arc::new(bedrock_lib::crypto::cache::DekCache::new(
        bedrock_lib::crypto::cache::DekCacheConfig::default(),
    ));
    std::sync::Arc::new(bedrock_lib::crypto::secrets::WorkerSecretResolver::new(
        client, cache, providers, region,
    ))
}

/// Builds an in-memory [`bedrock_lib::crypto::directory::TenantKeyResolver`] pre-provisioned with
/// an active v1 wrapped DEK for `(tenant, region)`. Must be called inside the async runtime.
pub async fn in_memory_key_resolver(
    tenant: &str,
    region: &str,
) -> std::sync::Arc<bedrock_lib::crypto::directory::TenantKeyResolver> {
    use bedrock_lib::crypto::KeyProvider;
    use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
    use bedrock_lib::crypto::directory::TenantKeyResolver;
    use bedrock_lib::crypto::records::{KeyVersionEntry, RecordState, TenantKeyRecord};
    use bedrock_lib::crypto::{Dek, KekRef, KeyVersion};
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    let (provider, providers) = sim_providers(region);
    let kek_ref = KekRef::new(format!("sim://{region}/k1")).unwrap();
    let dek = Dek::generate();
    let wrapped = provider.wrap(&kek_ref, &dek).await.unwrap();
    let record = TenantKeyRecord {
        tenant_id: tenant.to_owned(),
        region: region.to_owned(),
        active_version: KeyVersion::first().get(),
        state: RecordState::Active as i32,
        versions: vec![KeyVersionEntry {
            key_version: KeyVersion::first().get(),
            kek_ref: kek_ref.as_str().to_owned(),
            wrapped_dek: wrapped.into_bytes(),
            created_at_ms: bedrock_lib::wall_ms(),
        }],
        updated_at_ms: bedrock_lib::wall_ms(),
    };
    let records = Arc::new(Mutex::new(BTreeMap::from([(
        (tenant.to_owned(), region.to_owned()),
        record,
    )])));
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    Arc::new(TenantKeyResolver::in_memory(cache, providers, records))
}

/// Wraps an active v1 [`bedrock_lib::crypto::records::TenantKeyRecord`] for `(tenant, region)`
/// and returns its `quicksilver/infrastructure` `(key, encoded_record)` pair.
pub async fn wrapped_tenant_key_entry(
    tenant: &str,
    region: &str,
    provider: &bedrock_lib::crypto::sim::SimKeyProvider,
) -> (Vec<u8>, Vec<u8>) {
    use bedrock_lib::crypto::KeyProvider;
    use bedrock_lib::crypto::records::{
        KeyVersionEntry, RecordState, TenantKeyRecord, tenant_key_path,
    };
    use bedrock_lib::crypto::{Dek, KekRef, KeyVersion};

    let kek_ref = KekRef::new(format!("sim://{region}/k1")).unwrap();
    let dek = Dek::generate();
    let wrapped = provider.wrap(&kek_ref, &dek).await.unwrap();
    let record = TenantKeyRecord {
        tenant_id: tenant.to_owned(),
        region: region.to_owned(),
        active_version: KeyVersion::first().get(),
        state: RecordState::Active as i32,
        versions: vec![KeyVersionEntry {
            key_version: KeyVersion::first().get(),
            kek_ref: kek_ref.as_str().to_owned(),
            wrapped_dek: wrapped.into_bytes(),
            created_at_ms: bedrock_lib::wall_ms(),
        }],
        updated_at_ms: bedrock_lib::wall_ms(),
    };
    let path = tenant_key_path(tenant, region).unwrap();
    (path.into_bytes(), record.encode_record())
}

/// Provisions a wrapped active v1 [`bedrock_lib::crypto::records::TenantKeyRecord`] for
/// `(tenant, region)` into `quicksilver/infrastructure` via the write API HTTP endpoint.
pub async fn provision_tenant_key_http(
    api_addr: &str,
    token: &str,
    tenant: &str,
    region: &str,
    provider: &bedrock_lib::crypto::sim::SimKeyProvider,
) -> u64 {
    let (key, body) = wrapped_tenant_key_entry(tenant, region, provider).await;
    let path = String::from_utf8(key).unwrap();
    until_some(
        &format!("provision tenant key {path}"),
        Duration::from_secs(30),
        Duration::from_millis(200),
        || {
            let body = body.clone();
            let path = path.clone();
            async move {
                match http_send(
                    api_addr,
                    "PUT",
                    &format!("/v1/quicksilver/infrastructure/{path}"),
                    Some(token),
                    Some(&path),
                    body,
                    Duration::from_secs(30),
                )
                .await
                {
                    Ok((status, reply)) if (200..300).contains(&status) => {
                        std::str::from_utf8(&reply).ok()?.trim().parse().ok()
                    }
                    _ => None,
                }
            }
        },
    )
    .await
}
