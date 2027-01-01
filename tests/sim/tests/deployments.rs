//! #98 / B-51 acceptance: public deployment traffic through two cell Gateways over the real relay, API, Quicksilver and
//! CDN entry points, with a compute host serving `Workers.Invoke` from the test sandbox (the compute binary runs no
//! customer code under madsim).
//!
//! - An asset request resolves to the active deployment's file without reaching compute, by `{worker}.{domain}` and
//!   by a `host/{hostname}` record; a matching ETag answers 304.
//! - An asset and a bundle over the CDN's 8 MiB whole-read budget (#96 / B-49) are served and run.
//! - An asset miss on a deployment whose missing assets go to its Worker, and a `worker_first` route, reach `Invoke`.
//! - Activating another deployment changes what both Gateways serve; its misses serve its fallback page, not the
//!   Worker. `Invoke` pinned to the earlier deployment still runs its bundle, and refuses another Worker's.
//! - Previews (#301): `{deployment_id}.{domain}` is a 404 while the active deployment has previews off. With them on it
//!   serves that deployment's assets and Worker, also when it was never active, while the Worker's address serves the
//!   active one, whose WebSocket upgrades have a share of their own. An unknown, a pending and a deleted
//!   deployment are 404s, the deleted one also at Gateways that cached it while it was active. So are another owner's deployment, and one deleted before previews were turned on, also for a
//!   request that read it while it was live. Without Quicksilver the answer is 503, which nothing caches.
//! - The `ASSETS` binding (#188 / S-21) answers a path as the Gateway does, in bytes and content type, from the
//!   pinned deployment's assets only; a miss is that deployment's fallback page, or else 404.
//! - Every response has a ray ID (#253), the same per seed. The Worker sees its request's, and Compute logs it.
//! - With no compute host a Worker request answers 503 while assets are still served.
//! - A warm asset is served with every CDN node down: the Gateway makes no CDN lookup for it.
//!
//! Replay one seed with `BEDROCK_DEPLOYMENTS_SEED=42` and the documented simulation flags.
#![cfg(madsim)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bedrock_cdn::artifact_storage::Memory;
use bedrock_compute::sandbox::test::TestSandbox;
use bedrock_compute::sandbox::{Call, ClientServices, HostOp, HostReply, SandboxExecutor, Workers};
use bedrock_gateway::GatewayConfig;
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, File, Hash, PathRow, Publisher, WriteApi};
use bedrock_lib::client::{Client, Location};
use bedrock_lib::datasets::capabilities::COMPUTE;
use bedrock_lib::deploy::{Binding, Deploy, Deployer, Deployment, Missing, Settings, Wait};
use bedrock_lib::ray;
use bedrock_lib::replication::pb as rpb;
use bedrock_lib::sim::{Hooks, install};
use bedrock_lib::storage::StorageEngine;
use bedrock_lib::storage::namespace::NamespaceFactory;
use bedrock_lib::storage::sim::{Disks, Fingerprint, MemoryFactory};
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use bedrock_sim::harness::{self, spawn};
use futures_util::{FutureExt, TryStreamExt};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use madsim::runtime::Handle;
use prost::Message;
use tracing_subscriber::fmt::MakeWriter;

const API: &str = "10.0.9.1";
const S3: &str = "http://10.0.9.99:9000";
const RELAYS: [&str; 3] = ["10.0.9.11", "10.0.9.12", "10.0.9.13"];
const QUICKSILVER: [&str; 2] = ["10.0.9.21", "10.0.9.22"];
const CDN_NODES: [&str; 2] = ["10.0.9.31", "10.0.9.32"];
const GATEWAYS: [&str; 2] = ["10.0.9.41", "10.0.9.42"];
const COMPUTE_IP: &str = "10.0.9.51";
const TOKEN: &str = "simulation-writer-token";
const CELL: &str = "eu-1a";
const GRACE: Duration = Duration::from_secs(20);
const WORKER: &str = "w1";
const OWNER: &str = "tenant";
const DOMAIN: &str = "workers.test";
const CUSTOM: &str = "shop.example.com";
/// The deployments of versions `a`, `b` and `c`.
const A: &str = "0000000000000000000000000000000a";
const B: &str = "0000000000000000000000000000000b";
const C: &str = "0000000000000000000000000000000c";

/// Never activated, of another owner.
const D: &str = "0000000000000000000000000000000d";

/// Calls to Quicksilver until one is held, that one included; 0 holds none.
static HOLD: AtomicUsize = AtomicUsize::new(0);
/// Whether that call is waiting.
static HELD: AtomicBool = AtomicBool::new(false);

/// A WebSocket upgrade, which the Worker answers without one after [`SLOW`]. It has a connection reserved until then.
const UPGRADE: &str = "/api/upgrade";
const SLOW: Duration = Duration::from_secs(5);

/// The compute host's sandbox.
static SANDBOX: Mutex<Option<Arc<TestSandbox>>> = Mutex::new(None);
/// Worker invocations it ran.
static INVOKED: AtomicUsize = AtomicUsize::new(0);

/// Answered with the ray ID the Worker saw, under one of its own.
const RAY: &str = "/api/ray";
/// What Compute logged, from debug up.
static LOG: Mutex<Vec<u8>> = Mutex::new(Vec::new());

fn home() -> Location {
    Location {
        region: "eu".into(),
        dc: "arn1".into(),
        cell: CELL.into(),
    }
}

fn client() -> Client {
    let admin = Admin::new();
    Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        harness::addresses(&RELAYS, 7000),
        String::new(),
    )
    .with_home(home())
}

/// `version`'s text, over the CDN's whole-read budget (#96 / B-49): a bundle or asset this large is read in ranges.
fn large(version: &str) -> Bytes {
    Bytes::from(version.repeat(cdn::BUDGET as usize + 1))
}

/// Version `a`'s bundle is over the budget.
fn bundle(version: &str) -> Bytes {
    match version {
        "a" => large("/"),
        _ => Bytes::from(format!("export default {{}} // {version}")),
    }
}

/// A deployment's files: its bundle first, then assets distinct per `version`.
fn files(version: &str) -> Vec<File> {
    let asset = |path: &str, content_type: &str| {
        File::new(
            Some(path.into()),
            content_type,
            Bytes::from(format!("{version} {path}")),
        )
    };
    vec![
        File::new(None, "application/javascript", bundle(version)),
        asset("index.html", "text/html"),
        asset("app.js", "text/javascript"),
        asset("docs/index.html", "text/html; charset=utf-8"),
        asset("a b.txt", "text/plain"),
        File::new(Some("empty.txt".into()), "text/plain", Bytes::new()),
        asset(&format!("only-{version}.txt"), "text/plain"),
        File::new(
            Some("large.bin".into()),
            "application/octet-stream",
            large(version),
        ),
    ]
}

/// The compute host: a `compute` member of the cell serving `Workers` with the test sandbox and the platform's reads.
async fn compute() {
    let admin = Admin::new();
    let peers = Arc::new(Peers::new(&admin));
    let node = harness::node("compute-0", COMPUTE_IP, CELL);
    let mut sandbox = TestSandbox::default();
    for version in ["a", "b", "c"] {
        let answer = format!("worker {version}");
        sandbox.code.insert(
            bundle(version).to_vec(),
            // `/api/assets{path}` answers what the `ASSETS` binding gives `{path}`; anything else names the bundle.
            Arc::new(move |_, call, host| {
                INVOKED.fetch_add(1, Ordering::SeqCst);
                let body = answer.clone().into_bytes();
                async move {
                    if let Call::Fetch(request) = &call
                        && request.url.ends_with(UPGRADE)
                    {
                        tokio::time::sleep(SLOW).await;
                    }
                    if let Call::Fetch(request) = &call
                        && request.url.ends_with(RAY)
                    {
                        let mut headers = request.headers.iter();
                        let seen = headers.find(|h| h.name == ray::HEADER).unwrap();
                        return Ok(pb::HttpResponse {
                            status: 200,
                            headers: vec![pb::Header {
                                name: ray::HEADER.into(),
                                value: "worker".into(),
                            }],
                            body: seen.value.clone().into_bytes(),
                            ..Default::default()
                        });
                    }
                    if let Call::Fetch(request) = call
                        && let Some((_, path)) = request.url.split_once("/api/assets")
                    {
                        let op = HostOp::Asset {
                            binding: "ASSETS".into(),
                            path: path.into(),
                            head: false,
                        };
                        return match host.handle(op, Default::default()).await? {
                            HostReply::Response(response) => Ok(response),
                            HostReply::Asset {
                                content_type, body, ..
                            } => Ok(pb::HttpResponse {
                                status: 200,
                                headers: vec![pb::Header {
                                    name: "content-type".into(),
                                    value: content_type,
                                }],
                                body: body.0.try_collect::<Vec<_>>().await?.concat(),
                                ..Default::default()
                            }),
                            HostReply::Json(json) => panic!("an asset answered {json}"),
                        };
                    }
                    Ok(pb::HttpResponse {
                        status: 200,
                        body,
                        ..Default::default()
                    })
                }
                .boxed()
            }),
        );
    }
    let sandbox = Arc::new(sandbox);
    *SANDBOX.lock().unwrap() = Some(sandbox.clone());
    let executor = SandboxExecutor::new(
        sandbox,
        Arc::new(ClientServices {
            client: Arc::new(client()),
            directory: Arc::new(bedrock_lib::kv::DirectoryView::new(Arc::new(client()))),
            publisher: None,
        }),
    );
    let member = rpb::Member {
        node_id: node.node_id.clone(),
        service: COMPUTE.into(),
        region: node.location.region.clone(),
        dc: node.location.dc.clone(),
        cell: CELL.into(),
        roles: vec![COMPUTE.into()],
        status: rpb::member::Status::Ready as i32,
        address: node.advertised(),
        ..Default::default()
    };
    let _session = bedrock_lib::relays::client::Session::join(
        peers,
        harness::addresses(&RELAYS, 7000),
        Vec::new(),
        member,
        Default::default(),
    )
    .unwrap();
    let router = bedrock_lib::transport::server(None).add_service(
        pb::workers_server::WorkersServer::new(Workers::new(Arc::new(executor), CELL.into())),
    );
    bedrock_lib::transport::serve(router, node.listen, None)
        .await
        .unwrap();
}

fn gateway(i: usize, ip: &str) -> GatewayConfig {
    GatewayConfig {
        node: harness::node(&format!("gateway-{i}"), ip, CELL),
        relays: harness::addresses(&RELAYS, 7000),
        internal_limit: bedrock_gateway::INTERNAL_LIMIT,
        rate_limits: Vec::new(),
        public_listen: format!("{ip}:7080").parse().unwrap(),
        public_limit: bedrock_gateway::PUBLIC_LIMIT,
        actor_cache: bedrock_gateway::actors::CACHE,
        sockets: bedrock_lib::websockets::Limits {
            tenant_connections: 1,
            ..Default::default()
        },
        deployments_domain: Some(DOMAIN.into()),
        asset_cache_mb: bedrock_gateway::deployments::ASSET_CACHE_MB,
        api_host: None,
        api: Vec::new(),
        write_token: None,
    }
}

/// One public request to `gateway` for `host` and `path`: its status and body, or `None` on a transport failure.
async fn get(
    gateway: &str,
    method: &str,
    host: &str,
    path: &str,
    etag: Option<&str>,
) -> Option<(u16, Bytes)> {
    let (status, _, body) = answer(gateway, method, host, path, etag).await?;
    Some((status, body))
}

/// [`get`], with the answer's content type.
async fn answer(
    gateway: &str,
    method: &str,
    host: &str,
    path: &str,
    etag: Option<&str>,
) -> Option<(u16, String, Bytes)> {
    let response = send(gateway, method, host, path, etag).await?;
    let content_type = response.headers().get("content-type");
    let content_type = content_type
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let content_type = content_type.to_owned();
    let status = response.status().as_u16();
    Some((status, content_type, response.into_body()))
}

/// [`get`], with the whole answer.
async fn send(
    gateway: &str,
    method: &str,
    host: &str,
    path: &str,
    etag: Option<&str>,
) -> Option<hyper::Response<Bytes>> {
    let mut builder = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", host);
    if let Some(etag) = etag {
        builder = builder.header("if-none-match", etag);
    }
    if path == UPGRADE {
        builder = builder
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
    }
    let request = builder.body(Full::new(Bytes::new())).unwrap();
    let exchange = async {
        let stream = tokio::net::TcpStream::connect(format!("{gateway}:7080"))
            .await
            .ok()?;
        let io = hyper_util::rt::TokioIo::new(stream);
        let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await.ok()?;
        tokio::spawn(connection);
        let response = sender.send_request(request).await.ok()?;
        let status = response.status().as_u16();
        for name in ["cache-control", "expires"] {
            let cacheable = response.headers().contains_key(name);
            assert!(status != 503 || !cacheable, "a 503 with {name}");
        }
        let rays = response.headers().get_all(ray::HEADER);
        assert_eq!(rays.iter().count(), 1, "{method} {host}{path}: {status}");
        let (parts, body) = response.into_parts();
        let body = body.collect().await.ok()?.to_bytes();
        Some(hyper::Response::from_parts(parts, body))
    };
    tokio::time::timeout(Duration::from_secs(30), exchange)
        .await
        .ok()?
}

/// The answer once `gateway` gives `status` and `body` for the request, while the services start and Quicksilver
/// propagates.
async fn until(gateway: &str, method: &str, host: &str, path: &str, status: u16, body: &str) {
    harness::until_some(
        &format!("{method} {host}{path} at {gateway} answering {status} {body}"),
        Duration::from_secs(120),
        Duration::from_secs(1),
        || async {
            let (got, bytes) = get(gateway, method, host, path, None).await?;
            (got == status && bytes == body.as_bytes()).then_some(())
        },
    )
    .await
}

fn deployer() -> Deployer {
    Deployer {
        client: client(),
        publisher: Publisher {
            origin: Memory::shared(),
            bulks: Arc::new(WriteApi {
                addresses: vec![format!("{API}:7002")],
                token: TOKEN.into(),
                tls: None,
            }),
            bulk_max_bytes: 1 << 20,
        },
    }
}

fn record(missing: Missing, preview_urls: bool) -> Deployment {
    Deployment {
        worker_id: WORKER.into(),
        owner: OWNER.into(),
        worker_first: vec!["/api/*".into()],
        missing: missing as i32,
        fallback: "index.html".into(),
        settings: Settings {
            bindings: vec![Binding {
                name: "ASSETS".into(),
                assets: true,
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec(),
        preview_urls,
        ..Default::default()
    }
}

/// Claims the Worker for the record's owner and deploys `id`, activating it for [`OWNER`] only.
async fn deploy(deployer: &Deployer, id: &str, record: Deployment, files: &[File]) -> u64 {
    harness::until_some(
        &format!("deploy {id}"),
        Duration::from_secs(120),
        Duration::from_secs(1),
        || async {
            let (worker, _) = deployer.claim(&record.owner, WORKER).await.ok()?;
            assert_eq!(worker, WORKER);
            deployer
                .deploy(Deploy {
                    deployment_id: id,
                    record: record.clone(),
                    files,
                    wait: None,
                    activate: record.owner == OWNER,
                })
                .await
                .ok()
        },
    )
    .await
}

/// `Invoke` on the compute host directly, pinned to `deployment` of `worker`.
async fn pinned(worker: &str, deployment: &str, revision: u64) -> Result<String, tonic::Code> {
    let response = invoke(worker, deployment, revision, "").await?;
    Ok(String::from_utf8(response.body).unwrap())
}

async fn invoke(
    worker: &str,
    deployment: &str,
    revision: u64,
    url: &str,
) -> Result<pb::HttpResponse, tonic::Code> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{COMPUTE_IP}:7000"))
        .unwrap()
        .connect()
        .await
        .map_err(|_| tonic::Code::Unavailable)?;
    let reply = pb::workers_client::WorkersClient::new(channel)
        .invoke(pb::WorkerRequest {
            worker: worker.into(),
            deployment_id: deployment.into(),
            min_revision: revision,
            preview: false,
            request: Some(pb::HttpRequest {
                url: url.into(),
                ..Default::default()
            }),
        })
        .await
        .map_err(|status| status.code())?
        .into_inner();
    Ok(reply.response.unwrap_or_default())
}

async fn scenario() -> Vec<String> {
    LOG.lock().unwrap().clear();
    // In the runtime, which seeds the filter's hash maps. `error` keeps the span of the ray ID, which is `bedrock_lib`'s.
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("error,bedrock_compute=debug")
        .with_writer(|| LOG.make_writer())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let disks = Arc::new(Disks::new(
        Arc::new(|_| None),
        None,
        false,
        Fingerprint::new(),
    ));
    let databases = Arc::new(MemoryFactory::default());
    install(Hooks {
        engine: Box::new(move |dir, name| disks.open(dir, name) as Arc<dyn StorageEngine>),
        namespaces: Box::new(move || databases.clone() as Arc<dyn NamespaceFactory>),
        rpc: Box::new(|addr| {
            let counted = QUICKSILVER.iter().any(|ip| addr == format!("{ip}:7000"));
            let calls = HOLD.load(Ordering::SeqCst);
            if counted && calls > 0 {
                HOLD.store(calls - 1, Ordering::SeqCst);
                HELD.store(calls == 1, Ordering::SeqCst);
            }
            Box::pin(async move {
                while counted && calls == 1 && HELD.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Ok(None)
            })
        }),
    });
    INVOKED.store(0, Ordering::SeqCst);
    HOLD.store(0, Ordering::SeqCst);
    HELD.store(false, Ordering::SeqCst);
    spawn("api", API, || {
        bedrock_api::run(harness::api(API, TOKEN, S3))
    });
    for ip in RELAYS {
        spawn(ip, ip, move || {
            bedrock_relay::run(harness::cell_relay(ip, CELL, &[API], &RELAYS, TOKEN, GRACE))
        });
    }
    let quicksilver: Vec<_> = QUICKSILVER
        .iter()
        .enumerate()
        .map(|(i, ip)| {
            let name = format!("qs-{i}");
            let config = harness::service(&name, ip, CELL, &RELAYS, API, &["quicksilver"]);
            spawn(&name, ip, move || bedrock_quicksilver::run(config.clone()))
        })
        .collect();
    let cdn: Vec<_> = CDN_NODES
        .iter()
        .enumerate()
        .map(|(i, ip)| {
            let config = harness::service(&format!("cdn-{i}"), ip, CELL, &RELAYS, API, &["cdn"]);
            spawn(&format!("cdn-{i}"), ip, move || {
                bedrock_cdn::run(config.clone())
            })
        })
        .collect();
    for (i, ip) in GATEWAYS.iter().enumerate() {
        let config = gateway(i, ip);
        spawn(&format!("gateway-{i}"), ip, move || {
            bedrock_gateway::run(config.clone())
        });
    }
    let compute = spawn("compute-0", COMPUTE_IP, || async {
        compute().await;
        Ok::<(), bedrock_lib::node::ConfigError>(())
    });
    let cdn = Arc::new(cdn);
    Handle::current()
        .create_node()
        .name("caller")
        .ip("10.0.9.90".parse().unwrap())
        .build()
        .spawn(Box::pin(check(quicksilver, cdn, compute)))
        .await
        .unwrap()
}

async fn check(
    quicksilver: Vec<madsim::runtime::NodeHandle>,
    cdn: Arc<Vec<madsim::runtime::NodeHandle>>,
    compute: madsim::runtime::NodeHandle,
) -> Vec<String> {
    let mut trace = Vec::new();
    let deployer = deployer();
    let (a, b) = (files("a"), files("b"));
    let subdomain = format!("{WORKER}.{DOMAIN}");
    let preview = |id: &str| format!("{id}.{DOMAIN}");
    let [first, second] = GATEWAYS;

    // Live before b and c are, but of an owner that gave up the name.
    let c = files("c");
    let foreign = Deployment {
        owner: "other".into(),
        ..record(Missing::Worker, false)
    };
    let at = deploy(&deployer, D, foreign, &c[..2]).await;
    deployer.free(WORKER, "other", at).await.unwrap();

    // Assets by subdomain and by a host record, without compute.
    let revision_a = deploy(&deployer, A, record(Missing::Worker, false), &a).await;
    deployer.route(CUSTOM, WORKER, OWNER).await.unwrap();
    assert!(matches!(
        deployer.route(CUSTOM, "w2", OWNER).await,
        Err(bedrock_lib::cdn::Error::Invalid(_))
    ));
    // Nobody has deployed `w2`, so its first deployment would get the hostname.
    assert!(matches!(
        deployer.route("free.example.com", "w2", OWNER).await,
        Err(bedrock_lib::cdn::Error::Invalid(_))
    ));
    until(first, "GET", &subdomain, "/", 200, "a index.html").await;
    until(first, "GET", CUSTOM, "/app.js", 200, "a app.js").await;
    until(
        second,
        "GET",
        &format!("{subdomain}:7080"),
        "/app.js",
        200,
        "a app.js",
    )
    .await;
    assert_eq!(
        INVOKED.load(Ordering::SeqCst),
        0,
        "an asset reached compute"
    );
    let etag = bedrock_gateway::deployments::etag(&PathRow {
        sha256: Hash::of(b"a app.js"),
        content_type: "text/javascript".into(),
        size: 8,
    });
    for etag in [etag.clone(), format!("W/{etag}")] {
        let (status, _) = get(first, "GET", CUSTOM, "/app.js", Some(&etag))
            .await
            .unwrap();
        assert_eq!(status, 304);
    }
    let (status, body) = get(first, "GET", CUSTOM, "/large.bin", None).await.unwrap();
    assert!(status == 200 && body == large("a"), "{status}");
    let (status, _) = get(first, "GET", "nobody.example.com", "/", None)
        .await
        .unwrap();
    assert_eq!(status, 404);
    trace.push("assets served without compute".to_owned());

    // A miss and a worker-first route run the Worker.
    until(first, "GET", &subdomain, "/missing", 200, "worker a").await;
    until(first, "POST", CUSTOM, "/api/users", 200, "worker a").await;
    assert!(INVOKED.load(Ordering::SeqCst) >= 2);
    trace.push("misses and worker routes reach Invoke".to_owned());

    // An asset, a Worker and an error: only the Worker's request reaches Compute, whose log line has its ray ID.
    for (host, path, status) in [
        (CUSTOM, "/app.js", 200),
        (CUSTOM, RAY, 200),
        ("nobody.example.com", "/", 404),
    ] {
        let response = send(first, "GET", host, path, None).await.unwrap();
        assert_eq!(response.status(), status);
        let ray = response.headers()[ray::HEADER].to_str().unwrap();
        assert!(ray.ends_with("-arn1"), "{ray}");
        if path == RAY {
            assert_eq!(response.body(), ray);
        }
        let log = String::from_utf8(LOG.lock().unwrap().clone()).unwrap();
        let logged = |line: &str| line.contains("bedrock_compute") && line.contains(ray);
        assert_eq!(log.lines().any(logged), path == RAY, "{ray} in {log}");
        trace.push(format!("{path} has ray {ray}"));
    }

    // The binding answers as the Gateway does.
    for path in [
        "/",
        "/app.js",
        "/docs/",
        "/a%20b.txt",
        "/large.bin",
        "/empty.txt",
    ] {
        let direct = answer(first, "GET", CUSTOM, path, None).await.unwrap();
        let bound = format!("/api/assets{path}");
        let bound = answer(first, "GET", CUSTOM, &bound, None).await.unwrap();
        assert!(direct.0 == 200 && !direct.1.is_empty(), "{path}");
        assert!(direct == bound, "{path}: {} {}", bound.0, bound.1);
    }
    // No such asset: 404 from the binding, though the Gateway would run the Worker.
    for path in ["/missing", "/only-b.txt", "/..%2Fapp.js"] {
        let (status, _) = get(first, "GET", CUSTOM, &format!("/api/assets{path}"), None)
            .await
            .unwrap();
        assert_eq!(status, 404, "{path}");
    }
    trace.push("the assets binding answers as the gateway".to_owned());

    // Both Gateways serve a at its Worker's address, but a has previews off.
    for gateway in GATEWAYS {
        until(gateway, "GET", &subdomain, "/", 200, "a index.html").await;
        let (status, body) = get(gateway, "GET", &preview(A), "/", None).await.unwrap();
        assert_eq!((status, &body[..]), (404, &b"not found"[..]));
    }
    trace.push("no previews while they are off".to_owned());

    // Activating b changes what both Gateways serve; b's misses serve its fallback page.
    let revision_b = deploy(&deployer, B, record(Missing::Fallback, true), &b).await;
    for gateway in GATEWAYS {
        until(gateway, "GET", &subdomain, "/", 200, "b index.html").await;
        until(gateway, "GET", CUSTOM, "/app.js", 200, "b app.js").await;
    }
    let invoked = INVOKED.load(Ordering::SeqCst);
    until(first, "GET", &subdomain, "/missing", 200, "b index.html").await;
    assert_eq!(
        INVOKED.load(Ordering::SeqCst),
        invoked,
        "a fallback reached compute"
    );
    // A GET of a route that is no asset reaches the Worker only through `worker_first`; b's misses serve the fallback.
    until(first, "GET", &subdomain, "/api/x", 200, "worker b").await;
    trace.push("activation switched both gateways".to_owned());

    // b has previews on, for each live deployment of its Worker: a's address serves a, whose misses run a's Worker, while
    // the Worker's address goes on serving b. Compute launches a once more, and b, by either address, never again.
    let launches = || {
        SANDBOX
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .launches
            .load(Ordering::SeqCst)
    };
    let launched = launches();
    for gateway in GATEWAYS {
        until(gateway, "GET", &preview(A), "/", 200, "a index.html").await;
        until(gateway, "GET", &preview(A), "/missing", 200, "worker a").await;
        until(gateway, "GET", &preview(B), "/api/x", 200, "worker b").await;
        until(gateway, "GET", &subdomain, "/", 200, "b index.html").await;
        until(gateway, "GET", &subdomain, "/api/x", 200, "worker b").await;
    }
    assert_eq!(
        launches() - launched,
        1,
        "a preview made a Worker start cold"
    );
    let shouted = preview(A).to_uppercase();
    until(first, "GET", &shouted, "/app.js", 200, "a app.js").await;
    let unknown = preview(&"f".repeat(32));
    let (status, body) = get(first, "GET", &unknown, "/", None).await.unwrap();
    assert_eq!((status, &body[..]), (404, &b"not found"[..]));
    trace.push("previews serve their own deployment".to_owned());

    // A preview holds the one connection its tenant's previews may have, so another preview gets none. The active
    // deployment still gets its own.
    let held = preview(A);
    let others = async {
        tokio::time::sleep(SLOW / 5).await;
        let refused = get(first, "GET", &held, UPGRADE, None).await.unwrap();
        (
            refused.0,
            get(first, "GET", &subdomain, UPGRADE, None).await.unwrap(),
        )
    };
    let (holding, (refused, active)) =
        tokio::join!(get(first, "GET", &held, UPGRADE, None), others);
    assert_eq!(holding.unwrap(), (200, Bytes::from("worker a")));
    assert_eq!((refused, active), (429, (200, Bytes::from("worker b"))));
    trace.push("previews take no WebSocket of the active deployment".to_owned());

    // c stops at a readiness wait for a cell that does not exist, so it stays pending. Its rerun makes it live, never
    // active.
    let deploy_c = async |wait| {
        let deploy = Deploy {
            deployment_id: C,
            record: record(Missing::Worker, false),
            files: &c[..2],
            wait,
            activate: false,
        };
        deployer.deploy(deploy).await
    };
    let wait = Wait {
        cells: vec![Location {
            cell: "eu-1b".into(),
            ..home()
        }],
        threshold: 1,
        timeout: Duration::from_secs(5),
    };
    let stopped = deploy_c(Some(wait)).await.unwrap_err().to_string();
    assert!(stopped.contains("artifacts ready in [false]"), "{stopped}");
    let (status, body) = get(first, "GET", &preview(C), "/", None).await.unwrap();
    assert_eq!((status, &body[..]), (404, &b"not found"[..]));
    deploy_c(None).await.unwrap();
    until(first, "GET", &preview(C), "/", 200, "c index.html").await;
    until(first, "GET", &preview(C), "/missing", 200, "worker c").await;
    until(first, "GET", &subdomain, "/", 200, "b index.html").await;
    trace.push("a deployment is previewed once live, without an activation".to_owned());
    let (status, body) = get(first, "GET", &preview(D), "/", None).await.unwrap();
    assert_eq!((status, &body[..]), (404, &b"not found"[..]));
    trace.push("another owner's deployment is not previewed".to_owned());

    // A pinned invocation runs its own deployment's bundle, and only for its own Worker.
    assert_eq!(
        pinned(WORKER, A, revision_a).await.as_deref(),
        Ok("worker a")
    );
    assert_eq!(
        pinned(WORKER, "", revision_b).await.as_deref(),
        Ok("worker b")
    );
    assert_eq!(
        pinned("w2", A, revision_b).await,
        Err(tonic::Code::NotFound)
    );
    trace.push("invocations run the pinned deployment".to_owned());

    // b's binding misses serve b's fallback page, never a's file; pinned to a, it still reads a's assets alone.
    let fallback = answer(first, "GET", CUSTOM, "/index.html", None)
        .await
        .unwrap();
    let missed = answer(first, "GET", CUSTOM, "/api/assets/only-a.txt", None)
        .await
        .unwrap();
    assert_eq!((fallback.0, &fallback.2[..]), (200, &b"b index.html"[..]));
    assert_eq!(fallback, missed);
    let asset = |path: &str| format!("http://{CUSTOM}/api/assets{path}");
    assert_eq!(
        invoke(WORKER, A, revision_b, &asset("/only-a.txt"))
            .await
            .map(|r| (r.status, r.body)),
        Ok((200, b"a only-a.txt".to_vec()))
    );
    assert_eq!(
        invoke(WORKER, A, revision_b, &asset("/only-b.txt"))
            .await
            .map(|r| r.status),
        Ok(404)
    );
    trace.push("the assets binding reads its own deployment".to_owned());

    // A rollback to a turns previews off. A request reads c while it is live, and is held before it reads the active
    // pointer until c is deleted and b, with previews on, is active again. The two were never true together, so it is a
    // 404, though the Gateway has c's page cached.
    harness::activate(&deployer, OWNER, WORKER, A)
        .await
        .unwrap();
    until(first, "GET", &preview(C), "/", 404, "not found").await;
    HOLD.store(2, Ordering::SeqCst);
    let host = preview(C);
    let race = async {
        while !HELD.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        deployer.delete(WORKER, C, &c[..2]).await.unwrap();
        harness::activate(&deployer, OWNER, WORKER, B)
            .await
            .unwrap();
        HELD.store(false, Ordering::SeqCst);
    };
    let (answered, ()) = tokio::join!(get(first, "GET", &host, "/", None), race);
    let (status, body) = answered.unwrap();
    assert_eq!((status, &body[..]), (404, &b"not found"[..]));
    trace.push("a deployment deleted before previews are on is not previewed".to_owned());

    // Both Gateways hold a's record from when it was active, and its rows and bytes, but its delete ends its preview.
    for gateway in GATEWAYS {
        until(gateway, "GET", &preview(A), "/app.js", 200, "a app.js").await;
    }
    deployer.delete(WORKER, A, &a).await.unwrap();
    for gateway in GATEWAYS {
        until(gateway, "GET", &preview(A), "/app.js", 404, "not found").await;
    }
    trace.push("a deleted deployment is not previewed".to_owned());

    // Without Quicksilver a preview is unavailable, and served again once it is back.
    for node in &quicksilver {
        Handle::current().kill(node.id());
    }
    until(first, "GET", &preview(B), "/", 503, "unavailable").await;
    for node in &quicksilver {
        Handle::current().restart(node.id());
    }
    until(first, "GET", &preview(B), "/", 200, "b index.html").await;
    trace.push("a preview is unavailable only while Quicksilver is".to_owned());

    // Without a compute host a Worker request is unavailable, while assets are still served.
    Handle::current().kill(compute.id());
    harness::until_some(
        "a Worker request unavailable without compute",
        Duration::from_secs(60),
        Duration::from_secs(1),
        || async {
            let (status, _) = get(first, "PUT", &subdomain, "/api/x", None).await?;
            (status == 503).then_some(())
        },
    )
    .await;
    until(first, "GET", CUSTOM, "/app.js", 200, "b app.js").await;
    trace.push("no compute host answers 503".to_owned());

    // Warm assets need no CDN.
    for node in cdn.iter() {
        Handle::current().kill(node.id());
    }
    let (status, body) = get(first, "GET", CUSTOM, "/app.js", None).await.unwrap();
    assert_eq!((status, &body[..]), (200, &b"b app.js"[..]));
    trace.push("warm assets served without the CDN".to_owned());
    deployer.unroute(CUSTOM, WORKER, OWNER).await.unwrap();
    harness::until_some(
        "the host record removed",
        Duration::from_secs(60),
        Duration::from_secs(1),
        || async {
            let (status, _) = get(first, "GET", CUSTOM, "/app.js", None).await?;
            (status == 404).then_some(())
        },
    )
    .await;
    trace
}

#[allow(clippy::disallowed_methods, clippy::disallowed_types)] // A fresh test thread, with room for the scenario's futures, resets the simulator's seeded std map hashing.
fn run(seed: u64) -> Vec<String> {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(move || harness::run(seed, Box::pin(scenario())))
        .unwrap()
        .join()
        .unwrap_or_else(|failure| {
            eprintln!(
                "Replay: BEDROCK_DEPLOYMENTS_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test deployments -- --nocapture"
            );
            std::panic::resume_unwind(failure)
        })
}

#[test]
fn gateways_serve_assets_and_forward_misses_to_the_pinned_worker_per_seed() {
    let seeds = std::env::var("BEDROCK_DEPLOYMENTS_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 42]);
    for seed in seeds {
        let first = run(seed);
        assert_eq!(first, run(seed), "seed {seed} changed its trace");
        println!("deployments seed {seed}: {first:?}");
    }
}
