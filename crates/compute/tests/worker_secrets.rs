#![cfg(not(madsim))]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor};
use bedrock_compute::sandbox::test::TestSandbox;
use bedrock_compute::sandbox::{SandboxExecutor, Services};
use bedrock_lib::actors::ActorNamespace;
use bedrock_lib::admin::Admin;
use bedrock_lib::cdn::{self, Bulks, Changes, Hash};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::providers::RegionKeyProviders;
use bedrock_lib::crypto::secrets::{
    SecretWriteRequest, WorkerSecretResolver, publish_worker_secrets,
};
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::crypto::{KekRef, KeyProvider};
use bedrock_lib::datasets::capabilities::QUICKSILVER;
use bedrock_lib::deploy::{self, Binding, Deployment, Settings};
use bedrock_lib::replication::pb as rep_pb;
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;
use prost::Message;
use prost::bytes::Bytes;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

const WORKER_CODE: &[u8] = b"secret-worker";

#[derive(Default)]
struct StoreState {
    revision: u64,
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

struct TestHolder {
    state: Arc<Mutex<StoreState>>,
}

#[tonic::async_trait]
impl rep_pb::reads_server::Reads for TestHolder {
    async fn get(
        &self,
        request: Request<rep_pb::GetRequest>,
    ) -> Result<Response<rep_pb::GetReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        if state.revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        Ok(Response::new(rep_pb::GetReply {
            revision: state.revision,
            value: state.entries.get(&req.key).cloned(),
        }))
    }

    async fn list(
        &self,
        request: Request<rep_pb::ListRequest>,
    ) -> Result<Response<rep_pb::ListReply>, Status> {
        let req = request.into_inner();
        let state = self.state.lock().unwrap();
        if state.revision < req.min_revision {
            return Err(Status::aborted("behind"));
        }
        let entries = state
            .entries
            .iter()
            .filter(|(k, _)| k.starts_with(&req.prefix) && **k > req.start_after)
            .take(req.limit as usize)
            .map(|(k, v)| rep_pb::StateEntry {
                key: k.clone(),
                value: v.clone(),
            })
            .collect();
        Ok(Response::new(rep_pb::ListReply {
            revision: state.revision,
            entries,
            more: false,
        }))
    }
}

type Frames = Pin<Box<dyn Stream<Item = Result<rep_pb::RelayFrame, Status>> + Send>>;

#[derive(Clone)]
struct TestRelay {
    table: rep_pb::RoutesReply,
}

#[tonic::async_trait]
impl rep_pb::relay_server::Relay for TestRelay {
    type SessionStream = Frames;

    async fn session(
        &self,
        _: Request<Streaming<rep_pb::RelayRequest>>,
    ) -> Result<Response<Frames>, Status> {
        Err(Status::unimplemented("routes only"))
    }

    async fn routes(
        &self,
        _: Request<rep_pb::RoutesRequest>,
    ) -> Result<Response<rep_pb::RoutesReply>, Status> {
        Ok(Response::new(self.table.clone()))
    }

    async fn cells(
        &self,
        _: Request<rep_pb::CellsRequest>,
    ) -> Result<Response<rep_pb::CellsReply>, Status> {
        Err(Status::unimplemented("routes only"))
    }
}

#[derive(Clone)]
struct MemoryBulks(Arc<Mutex<StoreState>>);

#[async_trait]
impl Bulks for MemoryBulks {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, cdn::Error> {
        assert_eq!(dataset, QUICKSILVER);
        assert_eq!(namespace, deploy::NAMESPACE);
        let mut state = self.0.lock().unwrap();
        if let Some(expected) = expected
            && expected != state.revision
        {
            return Err(cdn::Error::Conflict(state.revision));
        }
        state.revision += 1;
        for (k, v) in changes {
            match v {
                Some(val) => {
                    state.entries.insert(k, val);
                }
                None => {
                    state.entries.remove(&k);
                }
            }
        }
        Ok(state.revision)
    }
}

async fn serve(router: tonic::transport::server::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(
        router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    address
}

fn routes_reply(holder_addr: &str) -> rep_pb::RoutesReply {
    let range = rep_pb::Range {
        owners: vec![rep_pb::range::Owner {
            generation: 0,
            node_id: "qs-1".into(),
            state: rep_pb::range::owner::State::Ready as i32,
        }],
    };
    let member = rep_pb::Member {
        node_id: "qs-1".into(),
        service: QUICKSILVER.into(),
        cell: "c1".into(),
        address: holder_addr.into(),
        datasets: vec![QUICKSILVER.into()],
        ..Default::default()
    };
    rep_pb::RoutesReply {
        current: true,
        revision: 1,
        entries: vec![
            rep_pb::StateEntry {
                key: format!("range/{QUICKSILVER}/{:016x}", 0u64).into_bytes(),
                value: range.encode_to_vec(),
            },
            rep_pb::StateEntry {
                key: b"qs-1".to_vec(),
                value: member.encode_to_vec(),
            },
        ],
        cell: "c1".into(),
    }
}

async fn setup_store() -> (Arc<Client>, MemoryBulks, Arc<RegionKeyProviders>) {
    let state = Arc::new(Mutex::new(StoreState::default()));
    let holder_addr = serve(tonic::transport::Server::builder().add_service(
        rep_pb::reads_server::ReadsServer::new(TestHolder {
            state: state.clone(),
        }),
    ))
    .await;
    let relay_addr = serve(tonic::transport::Server::builder().add_service(
        rep_pb::relay_server::RelayServer::new(TestRelay {
            table: routes_reply(&holder_addr),
        }),
    ))
    .await;

    let admin = Admin::new();
    let client = Arc::new(Client::new(
        &admin,
        Arc::new(Peers::new(&admin)),
        vec![relay_addr],
        String::new(),
    ));
    let eu = Arc::new(SimKeyProvider::new("sim-eu").with_region("eu"));
    let us = Arc::new(SimKeyProvider::new("sim-us").with_region("us"));
    let providers = Arc::new(
        RegionKeyProviders::new()
            .with_region("eu", eu as Arc<dyn KeyProvider>)
            .with_region("us", us as Arc<dyn KeyProvider>),
    );
    (client, MemoryBulks(state), providers)
}

#[derive(Default)]
struct TestServices {
    deployment: Mutex<Deployment>,
    deployment_revision: AtomicU64,
}

#[async_trait]
impl Services for TestServices {
    async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
        unreachable!()
    }

    async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
        Ok((
            "dep-1".into(),
            self.deployment_revision.load(Ordering::SeqCst),
        ))
    }

    async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
        Ok((
            self.deployment.lock().unwrap().clone(),
            self.deployment_revision.load(Ordering::SeqCst),
        ))
    }

    async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
        Ok(Bytes::from_static(WORKER_CODE))
    }

    async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
        unreachable!()
    }
}

fn test_sandbox() -> Arc<TestSandbox> {
    let mut sandbox = TestSandbox::default();
    sandbox.code.insert(
        WORKER_CODE.to_vec(),
        Arc::new(|_, _, _| Box::pin(async { Ok(pb::HttpResponse::default()) })),
    );
    Arc::new(sandbox)
}

fn deployment_with(settings: &Settings) -> Deployment {
    Deployment {
        worker_id: "w1".into(),
        bundle: Hash::of(WORKER_CODE).0.to_vec(),
        owner: "t1".into(),
        settings: settings.encode_to_vec(),
        ..Default::default()
    }
}

fn worker_spec() -> ExecutionSpec {
    ExecutionSpec::Worker {
        worker: "w1".into(),
        deployment: String::new(),
        min_revision: 0,
        preview: false,
        owner: None,
    }
}

#[tokio::test]
async fn injects_secrets_without_leaking_key_material_and_rotates_cleanly() {
    let (client, bulks, providers) = setup_store().await;
    let eu_keks = BTreeMap::from([("eu".into(), KekRef::new("sim://eu/k1").unwrap())]);

    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "secret-v1".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();
    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 2,
            secrets: &BTreeMap::from([("API_SECRET".into(), "secret-v2".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let v1_settings = Settings {
        vars: [("PLAIN_VAR".into(), "hello".into())].into(),
        secrets_version: 1,
        allowed_regions: vec!["eu".into()],
        ..Default::default()
    };
    let services = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&v1_settings)),
        ..Default::default()
    });
    let sandbox = test_sandbox();
    let resolver = Arc::new(WorkerSecretResolver::new(
        client,
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    ));
    let executor = SandboxExecutor::new(sandbox.clone(), services.clone(), resolver);

    executor.start(worker_spec()).await.unwrap();
    let env_v1 = sandbox.last_env().unwrap();
    assert_eq!(
        env_v1.get("API_SECRET").map(String::as_str),
        Some("secret-v1")
    );
    assert_eq!(env_v1.get("PLAIN_VAR").map(String::as_str), Some("hello"));
    for forbidden in ["dek", "secret_dek", "kek_ref", "kms"] {
        assert!(
            !env_v1
                .keys()
                .any(|k| k.to_ascii_lowercase().contains(forbidden)),
            "unexpected key material field {forbidden} in env: {env_v1:?}"
        );
    }
    // Persisted settings must stay unmutated.
    let persisted = services.deployment.lock().unwrap().settings().unwrap();
    assert!(!persisted.vars.contains_key("API_SECRET"));
    assert_eq!(
        sandbox.launches.load(std::sync::atomic::Ordering::SeqCst),
        1
    );

    // Rotate v1 -> v2 without changing bundle hash: triggers a clean relaunch with new secret.
    let v2_settings = Settings {
        secrets_version: 2,
        ..v1_settings
    };
    *services.deployment.lock().unwrap() = deployment_with(&v2_settings);
    executor.start(worker_spec()).await.unwrap();
    let env_v2 = sandbox.last_env().unwrap();
    assert_eq!(
        env_v2.get("API_SECRET").map(String::as_str),
        Some("secret-v2")
    );
    assert_eq!(env_v2.get("PLAIN_VAR").map(String::as_str), Some("hello"));
    assert_eq!(
        sandbox.launches.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
}

#[tokio::test]
async fn us_host_refuses_eu_pinned_worker_and_binding_collision() {
    let (client, bulks, providers) = setup_store().await;
    let eu_keks = BTreeMap::from([("eu".into(), KekRef::new("sim://eu/k1").unwrap())]);
    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "eu-only".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    // US host fails closed via crypto-enforced pinning even without allowed_regions set.
    let services = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&Settings {
            secrets_version: 1,
            ..Default::default()
        })),
        ..Default::default()
    });
    let us_resolver = Arc::new(WorkerSecretResolver::new(
        client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "us",
    ));
    let us_executor = SandboxExecutor::new(test_sandbox(), services.clone(), us_resolver.clone());
    assert!(matches!(
        us_executor.start(worker_spec()).await,
        Err(Error::Refused(msg)) if msg.contains("denied access to region us")
    ));

    // Explicit allowed_regions also refuses US before touching KMS.
    *services.deployment.lock().unwrap() = deployment_with(&Settings {
        allowed_regions: vec!["eu".into()],
        ..Default::default()
    });
    assert!(matches!(
        us_executor.start(worker_spec()).await,
        Err(Error::Refused(msg)) if msg.contains("not allowed in region us")
    ));

    // Secret key colliding with a binding name is refused.
    *services.deployment.lock().unwrap() = deployment_with(&Settings {
        bindings: vec![Binding {
            name: "API_SECRET".into(),
            assets: true,
            ..Default::default()
        }],
        secrets_version: 1,
        ..Default::default()
    });
    let eu_resolver = Arc::new(WorkerSecretResolver::new(
        client,
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    ));
    let eu_executor = SandboxExecutor::new(test_sandbox(), services, eu_resolver);
    assert!(matches!(
        eu_executor.start(worker_spec()).await,
        Err(Error::Refused(msg)) if msg.contains("collides with binding API_SECRET")
    ));
}

#[tokio::test]
async fn secret_overrides_plain_var_with_same_name() {
    let (client, bulks, providers) = setup_store().await;
    let eu_keks = BTreeMap::from([("eu".into(), KekRef::new("sim://eu/k1").unwrap())]);
    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("SHARED_KEY".into(), "from-secret".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let settings = Settings {
        vars: BTreeMap::from([
            ("SHARED_KEY".into(), "from-var".into()),
            ("PLAIN_ONLY".into(), "plain".into()),
        ]),
        secrets_version: 1,
        ..Default::default()
    };
    let services = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&settings)),
        ..Default::default()
    });
    let sandbox = test_sandbox();
    let resolver = Arc::new(WorkerSecretResolver::new(
        client,
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    ));
    let executor = SandboxExecutor::new(sandbox.clone(), services.clone(), resolver);

    executor.start(worker_spec()).await.unwrap();
    let env = sandbox.last_env().unwrap();
    assert_eq!(
        env.get("SHARED_KEY").map(String::as_str),
        Some("from-secret")
    );
    assert_eq!(env.get("PLAIN_ONLY").map(String::as_str), Some("plain"));
    let persisted = services.deployment.lock().unwrap().settings().unwrap();
    assert_eq!(
        persisted.vars.get("SHARED_KEY").map(String::as_str),
        Some("from-var")
    );
}

#[tokio::test]
async fn deployment_revision_passed_to_secret_resolver_on_zero_min_revision() {
    let (client, bulks, providers) = setup_store().await;
    let eu_keks = BTreeMap::from([("eu".into(), KekRef::new("sim://eu/k1").unwrap())]);
    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "fresh-secret".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    // Simulate a deployment observed at revision 5 while the secret replica is still at revision 1.
    let services = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&Settings {
            secrets_version: 1,
            ..Default::default()
        })),
        deployment_revision: AtomicU64::new(5),
    });
    let sandbox = test_sandbox();
    let resolver = Arc::new(WorkerSecretResolver::new(
        client,
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    ));
    let executor = SandboxExecutor::new(sandbox.clone(), services, resolver);

    // min_revision == 0 (as on Durable Object wakes) still requires revision >= 5 from the secret store.
    assert!(matches!(
        executor.start(worker_spec()).await,
        Err(Error::Handler(_))
    ));

    // Once the secret replica catches up to revision 5, resolution succeeds on a fresh client
    // (the first call tripped the single-holder health breaker while the replica was behind).
    bulks.0.lock().unwrap().revision = 5;
    let fresh_admin = Admin::new();
    let fresh_holder_addr = serve(tonic::transport::Server::builder().add_service(
        rep_pb::reads_server::ReadsServer::new(TestHolder {
            state: bulks.0.clone(),
        }),
    ))
    .await;
    let fresh_relay_addr = serve(tonic::transport::Server::builder().add_service(
        rep_pb::relay_server::RelayServer::new(TestRelay {
            table: routes_reply(&fresh_holder_addr),
        }),
    ))
    .await;
    let caught_up = Arc::new(Client::new(
        &fresh_admin,
        Arc::new(Peers::new(&fresh_admin)),
        vec![fresh_relay_addr],
        "fd-1".into(),
    ));
    let resolver = Arc::new(WorkerSecretResolver::new(
        caught_up,
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    ));
    let services = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&Settings {
            secrets_version: 1,
            ..Default::default()
        })),
        deployment_revision: AtomicU64::new(5),
    });
    let executor = SandboxExecutor::new(sandbox.clone(), services, resolver);
    executor.start(worker_spec()).await.unwrap();
    assert_eq!(
        sandbox
            .last_env()
            .unwrap()
            .get("API_SECRET")
            .map(String::as_str),
        Some("fresh-secret")
    );

    // Pinned deployment ID with request revision 0 also uses the deployment's read revision.
    bulks.0.lock().unwrap().revision = 1;
    let fresh_admin2 = Admin::new();
    let fresh_holder_addr2 = serve(tonic::transport::Server::builder().add_service(
        rep_pb::reads_server::ReadsServer::new(TestHolder {
            state: bulks.0.clone(),
        }),
    ))
    .await;
    let fresh_relay_addr2 = serve(tonic::transport::Server::builder().add_service(
        rep_pb::relay_server::RelayServer::new(TestRelay {
            table: routes_reply(&fresh_holder_addr2),
        }),
    ))
    .await;
    let behind_client = Arc::new(Client::new(
        &fresh_admin2,
        Arc::new(Peers::new(&fresh_admin2)),
        vec![fresh_relay_addr2],
        "fd-1".into(),
    ));
    let resolver2 = Arc::new(WorkerSecretResolver::new(
        behind_client,
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        "eu",
    ));
    let services2 = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&Settings {
            secrets_version: 1,
            ..Default::default()
        })),
        deployment_revision: AtomicU64::new(5),
    });
    let executor2 = SandboxExecutor::new(sandbox, services2, resolver2);
    let pinned_spec = ExecutionSpec::Worker {
        worker: "w1".into(),
        deployment: "dep-1".into(),
        min_revision: 0,
        preview: false,
        owner: None,
    };
    assert!(matches!(
        executor2.start(pinned_spec).await,
        Err(Error::Handler(_))
    ));
}

#[tokio::test]
async fn background_compile_strips_plaintext_secrets_before_verification_launch() {
    let (client, bulks, providers) = setup_store().await;
    let eu_keks = BTreeMap::from([("eu".into(), KekRef::new("sim://eu/k1").unwrap())]);
    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "do-not-retain".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let services = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&Settings {
            vars: BTreeMap::from([("PLAIN_VAR".into(), "visible".into())]),
            secrets_version: 1,
            ..Default::default()
        })),
        ..Default::default()
    });
    let mut sandbox = TestSandbox {
        runtime: Some("test-1".into()),
        ..Default::default()
    };
    sandbox.code.insert(
        WORKER_CODE.to_vec(),
        Arc::new(|_, _, _| Box::pin(async { Ok(pb::HttpResponse::default()) })),
    );
    let sandbox = Arc::new(sandbox);
    let resolver = Arc::new(WorkerSecretResolver::new(
        client,
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    ));
    let executor = SandboxExecutor::new(sandbox.clone(), services, resolver);

    executor.start(worker_spec()).await.unwrap();

    // Wait for background compilation and its verification launch to complete.
    tokio::time::timeout(Duration::from_secs(5), async {
        while sandbox.compiled_launches.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("background compile did not run verification launch");

    assert_eq!(sandbox.compiles.load(Ordering::SeqCst), 1);
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 2);
    let verify_env = sandbox.last_env().unwrap();
    assert_eq!(
        verify_env.get("PLAIN_VAR").map(String::as_str),
        Some("visible")
    );
    assert!(!verify_env.contains_key("API_SECRET"));
}

#[tokio::test]
async fn recreated_worker_with_same_code_and_settings_resolves_replacement_secrets() {
    let (client, bulks, providers) = setup_store().await;
    let eu_keks = BTreeMap::from([("eu".into(), KekRef::new("sim://eu/k1").unwrap())]);
    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "first-generation".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    let settings = Settings {
        secrets_version: 1,
        ..Default::default()
    };
    let services = Arc::new(TestServices {
        deployment: Mutex::new(deployment_with(&settings)),
        ..Default::default()
    });
    let sandbox = test_sandbox();
    let resolver = Arc::new(WorkerSecretResolver::new(
        client.clone(),
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers.clone(),
        "eu",
    ));
    let executor = SandboxExecutor::new(sandbox.clone(), services, resolver);

    executor.start(worker_spec()).await.unwrap();
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 1);
    assert_eq!(
        sandbox
            .last_env()
            .unwrap()
            .get("API_SECRET")
            .map(String::as_str),
        Some("first-generation")
    );

    // Unchanged bundle hits the warm load.
    executor.start(worker_spec()).await.unwrap();
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 1);

    // Delete and recreate version 1 with identical owner, code, and settings.
    let key = bedrock_lib::deploy::secrets_key("w1", 1).unwrap();
    bulks
        .commit(
            QUICKSILVER,
            bedrock_lib::deploy::NAMESPACE,
            vec![(key, None)],
            None,
        )
        .await
        .unwrap();
    publish_worker_secrets(
        &client,
        &bulks,
        &providers,
        SecretWriteRequest {
            tenant_id: "t1",
            worker_id: "w1",
            version: 1,
            secrets: &BTreeMap::from([("API_SECRET".into(), "second-generation".into())]),
            region_keks: &eu_keks,
            home_region: "eu",
            pinned: true,
        },
    )
    .await
    .unwrap();

    executor.start(worker_spec()).await.unwrap();
    assert_eq!(sandbox.launches.load(Ordering::SeqCst), 2);
    assert_eq!(
        sandbox
            .last_env()
            .unwrap()
            .get("API_SECRET")
            .map(String::as_str),
        Some("second-generation")
    );
}
