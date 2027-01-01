//! Acquisition failures must leave the host ready to retry without starting an executor.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bedrock_compute::actors::crypto::{ActorCrypto, ActorTenant, ActorTenantResolver};
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::volume::{Host, Slot};
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, Instance};
use bedrock_lib::admin::Admin;
use bedrock_lib::crypto::RegionKeyProviders;
use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
use bedrock_lib::crypto::directory::TenantKeyResolver;
use bedrock_lib::crypto::sim::SimKeyProvider;
use bedrock_lib::transport::Peers;
use bedrock_lib::volume as pb;

struct StaticTenant;

#[async_trait]
impl ActorTenantResolver for StaticTenant {
    async fn resolve(
        &self,
        _actor: &pb::Actor,
    ) -> Result<ActorTenant, bedrock_lib::crypto::CryptoError> {
        Ok(ActorTenant {
            tenant_id: "t1".into(),
            region: "eu".into(),
        })
    }
}

fn test_actor_crypto() -> Arc<ActorCrypto> {
    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers = Arc::new(RegionKeyProviders::new().with_region("eu", provider));
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = Arc::new(TenantKeyResolver::in_memory(
        cache,
        providers,
        Arc::default(),
    ));
    Arc::new(ActorCrypto::new(resolver, Arc::new(StaticTenant)))
}

struct RejectPlacement(AtomicUsize);

#[async_trait]
impl Placement for RejectPlacement {
    async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(Error::Unsupported("actor cannot be placed".into()))
    }
}

struct MustNotStart;

#[async_trait]
impl Executor for MustNotStart {
    async fn start(&self, _spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        panic!("placement failed but an executor was started");
    }
}

#[cfg(not(madsim))]
#[tokio::test]
async fn a_failed_claim_notifies_placement_and_leaves_the_next_request_to_retry() {
    use bedrock_compute::actors::volume;
    use bedrock_lib::transport::tls;

    struct Unreachable(AtomicUsize, AtomicUsize);
    #[async_trait]
    impl Placement for Unreachable {
        async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok((
                std::array::from_fn(|i| Slot {
                    cell: format!("cell-{i}"),
                    address: "127.0.0.1:0".into(),
                    identity: tls::Identity {
                        service: "volume".into(),
                        cell: format!("cell-{i}"),
                        node_id: format!("v-{i}"),
                        host: "127.0.0.1".into(),
                    },
                }),
                7,
            ))
        }

        fn failed(&self, _actor: &pb::Actor, version: u64, error: &volume::Error) {
            assert_eq!(version, 7);
            assert!(matches!(error, volume::Error::Unavailable(_)));
            self.1.fetch_add(1, Ordering::SeqCst);
        }
    }

    let admin = Admin::new();
    let placement = Arc::new(Unreachable(AtomicUsize::new(0), AtomicUsize::new(0)));
    let host = ActorHost::new(
        &admin,
        "cell-1",
        "dc1",
        Host::start(Arc::new(Peers::new(&admin)), pb::Holder::default()),
        placement.clone(),
        Arc::new(MustNotStart),
        Arc::new(MustNotStart),
        test_actor_crypto(),
    );
    for attempt in 1..=2 {
        assert!(matches!(
            host.acquire(&pb::Actor::default()).await,
            Err(Error::Volume(volume::Error::Unavailable(_)))
        ));
        assert_eq!(
            placement.0.load(Ordering::SeqCst),
            attempt,
            "one placement per caller request"
        );
        assert_eq!(
            placement.1.load(Ordering::SeqCst),
            attempt,
            "the failed view can be invalidated before returning"
        );
        assert_eq!(host.awake().await, 0);
    }
    // Administrative deletion also claims the actor and must refresh the same cached placement on failure.
    assert!(matches!(
        host.delete(&pb::Actor::default()).await,
        Err(Error::Volume(volume::Error::Unavailable(_)))
    ));
    assert_eq!(placement.0.load(Ordering::SeqCst), 3);
    assert_eq!(placement.1.load(Ordering::SeqCst), 3);
}

#[test]
fn failed_acquisitions_propagate_errors_and_retry_placement() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let admin = Admin::new();
        let volume = Host::start(Arc::new(Peers::new(&admin)), pb::Holder::default());
        let placement = Arc::new(RejectPlacement(AtomicUsize::new(0)));
        let host = ActorHost::new(
            &admin,
            "cell-1",
            "dc1",
            volume,
            placement.clone(),
            Arc::new(MustNotStart),
            Arc::new(MustNotStart),
            test_actor_crypto(),
        );
        let actor = pb::Actor {
            namespace: "ns".into(),
            id: "unplaceable".into(),
            ..Default::default()
        };
        assert_eq!(host.awake().await, 0);
        for attempt in 1..=3 {
            match host.acquire(&actor).await {
                Err(Error::Unsupported(detail)) => assert_eq!(detail, "actor cannot be placed"),
                _ => panic!("placement error was not propagated"),
            }
            assert_eq!(placement.0.load(Ordering::SeqCst), attempt);
            assert_eq!(host.awake().await, 0);
        }
    });
}
