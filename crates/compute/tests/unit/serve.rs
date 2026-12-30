use bedrock_lib::kv::{Get, List, Write};

use super::*;

/// #223: a namespace's LISTs and writes are limited apart from each other and from other namespaces', a place is freed
/// when its holder drops it, and other operations take none.
#[test]
fn each_namespace_admits_its_own_lists_and_writes() {
    let admission = Admission::default();
    let list = Operation::List(List::default());
    let write = Operation::Write(Write::default());
    let get = Operation::Get(Get::default());
    let take = |namespace, operation| admission.place(namespace, Some(operation));

    let lists = [(); LISTS].map(|()| take("a", &list).unwrap());
    assert_eq!(take("a", &list).err(), Some(kv::LISTS_BUSY));
    let writes = [(); WRITES].map(|()| take("a", &write).unwrap());
    assert_eq!(take("a", &write).err(), Some(kv::WRITES_BUSY));
    assert!(take("b", &list).unwrap().is_some());
    assert!(take("b", &write).unwrap().is_some());
    assert!(take("a", &get).unwrap().is_none());

    drop(lists);
    assert!(take("a", &list).unwrap().is_some());
    drop(writes);
    assert!(admission.taken.lock().unwrap().is_empty());
}

/// #223: a call's place is freed when its caller gives up while it waits, and when it fails.
#[cfg(not(madsim))]
#[tokio::test]
async fn a_cancelled_or_failed_call_frees_its_place() {
    use crate::actors::host::Placement;
    use crate::actors::volume::{Host, Slot};
    use crate::runtime::RustExecutor;
    use bedrock_lib::transport::Peers;
    use pb::actors_server::Actors as _;

    /// Namespace "hangs" never wakes, and every other fails to.
    struct Nowhere;
    #[async_trait::async_trait]
    impl Placement for Nowhere {
        async fn slots(&self, actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
            if actor.namespace == "hangs" {
                std::future::pending::<()>().await;
            }
            Err(Error::Unsupported("no slots".into()))
        }
    }

    let admin = Admin::new();
    let rust = Arc::new(RustExecutor::new([]));
    let cache = Arc::new(bedrock_lib::crypto::cache::DekCache::new(
        bedrock_lib::crypto::cache::DekCacheConfig::default(),
    ));
    let provider = Arc::new(bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(bedrock_lib::crypto::RegionKeyProviders::new().with_region("eu", provider));
    let resolver = Arc::new(
        bedrock_lib::crypto::directory::TenantKeyResolver::in_memory(
            cache,
            providers,
            Default::default(),
        ),
    );
    struct StaticTenant;
    #[async_trait::async_trait]
    impl crate::actors::crypto::ActorTenantResolver for StaticTenant {
        async fn resolve(
            &self,
            _actor: &pb::Actor,
        ) -> Result<crate::actors::crypto::ActorTenant, bedrock_lib::crypto::CryptoError> {
            Ok(crate::actors::crypto::ActorTenant {
                tenant_id: "tenant".into(),
                region: "eu".into(),
            })
        }
    }
    let crypto = Arc::new(crate::actors::crypto::ActorCrypto::new(
        resolver,
        Arc::new(StaticTenant),
    ));
    let host = ActorHost::new(
        &admin,
        "cell",
        "dc",
        Host::start(Arc::new(Peers::new(&admin)), pb::Holder::default()),
        Arc::new(Nowhere),
        rust.clone(),
        rust,
        crypto,
    );
    let actors = Actors::new(host, pb::Holder::default());
    let write = |namespace: &str| {
        actors.invoke(Request::new(pb::InvokeRequest {
            actor: Some(pb::Actor {
                namespace: namespace.into(),
                id: "id".into(),
                kind: Kind::Kv as i32,
            }),
            payload: kv::Request {
                operation: Some(Operation::Write(Write::default())),
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        }))
    };
    let taken = || actors.admission.taken.lock().unwrap().len();

    let failed = write("fails").await.unwrap().into_inner();
    assert_eq!(failed.code, tonic::Code::Unimplemented as i32);
    assert_eq!(taken(), 0);

    let mut waiting = Vec::new();
    for _ in 0..WRITES {
        let mut call = write("hangs");
        assert!(futures_util::poll!(&mut call).is_pending());
        waiting.push(call);
    }
    let refused = write("hangs").await.unwrap().into_inner();
    assert_eq!(refused.message, kv::WRITES_BUSY);
    drop(waiting.pop());
    let mut next = write("hangs");
    assert!(futures_util::poll!(&mut next).is_pending());
    drop((waiting, next));
    assert_eq!(taken(), 0);
}

#[cfg(not(madsim))]
#[tokio::test]
async fn kv_directory_min_revision_reaches_tenant_resolver() {
    use crate::actors::host::Placement;
    use crate::actors::volume::{Host, Slot};
    use crate::runtime::RustExecutor;
    use bedrock_lib::transport::Peers;
    use pb::actors_server::Actors as _;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct DummySlots;
    #[async_trait::async_trait]
    impl Placement for DummySlots {
        async fn slots(&self, _actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
            let slot = |n: u8| Slot {
                cell: "cell".into(),
                address: "127.0.0.1:1".into(),
                identity: bedrock_lib::transport::tls::Identity {
                    service: "volume".into(),
                    cell: "cell".into(),
                    node_id: format!("v{n}"),
                    host: "127.0.0.1".into(),
                },
            };
            Ok(([slot(1), slot(2), slot(3)], 1))
        }
    }

    struct RecordingTenant(Arc<AtomicU64>);
    #[async_trait::async_trait]
    impl crate::actors::crypto::ActorTenantResolver for RecordingTenant {
        async fn resolve(
            &self,
            _actor: &pb::Actor,
        ) -> Result<crate::actors::crypto::ActorTenant, bedrock_lib::crypto::CryptoError> {
            self.resolve_at(_actor, 0).await
        }
        async fn resolve_at(
            &self,
            _actor: &pb::Actor,
            min_revision: u64,
        ) -> Result<crate::actors::crypto::ActorTenant, bedrock_lib::crypto::CryptoError> {
            self.0.store(min_revision, Ordering::SeqCst);
            Err(bedrock_lib::crypto::CryptoError::Unavailable("stop".into()))
        }
    }

    let seen = Arc::new(AtomicU64::new(0));
    let admin = Admin::new();
    let rust = Arc::new(RustExecutor::new([]));
    let cache = Arc::new(bedrock_lib::crypto::cache::DekCache::new(
        bedrock_lib::crypto::cache::DekCacheConfig::default(),
    ));
    let provider = Arc::new(bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu"));
    let providers =
        Arc::new(bedrock_lib::crypto::RegionKeyProviders::new().with_region("eu", provider));
    let resolver = Arc::new(
        bedrock_lib::crypto::directory::TenantKeyResolver::in_memory(
            cache,
            providers,
            Default::default(),
        ),
    );
    let crypto = Arc::new(crate::actors::crypto::ActorCrypto::new(
        resolver,
        Arc::new(RecordingTenant(seen.clone())),
    ));
    let host = ActorHost::new(
        &admin,
        "cell",
        "dc",
        Host::start(Arc::new(Peers::new(&admin)), pb::Holder::default()),
        Arc::new(DummySlots),
        rust.clone(),
        rust,
        crypto,
    );
    let actors = Actors::new(host, pb::Holder::default());
    let _ = actors
        .invoke(Request::new(pb::InvokeRequest {
            actor: Some(pb::Actor {
                namespace: "ns".into(),
                id: "id".into(),
                kind: Kind::Kv as i32,
            }),
            payload: kv::Request {
                operation: Some(Operation::Get(Get::default())),
                directory_min_revision: 42,
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        }))
        .await
        .unwrap();
    assert_eq!(seen.load(Ordering::SeqCst), 42);
}

#[test]
fn verify_analytics_catalog_actor_checks_sharding_and_region() {
    use bedrock_lib::actors::{ActorId, Topology};
    use bedrock_lib::analytics::{AnalyticsDataset, CatalogSharding, DatasetState, catalog_actor};

    let topo = Topology::default();
    let regions = BTreeMap::from([
        ("eu".to_owned(), topo.clone()),
        ("us".to_owned(), topo.clone()),
    ]);
    let ds_id = ActorId::from_name(&regions, "eu", "analytics", "ds1")
        .unwrap()
        .to_string();
    let foreign_id = ActorId::from_name(&regions, "us", "analytics", "ds2")
        .unwrap()
        .to_string();

    let single_ds = AnalyticsDataset {
        version: 1,
        tenant: "tenant".into(),
        name: "events".into(),
        home_region: "eu".into(),
        jurisdiction_pinned: true,
        retention_days: 30,
        catalog_sharding: CatalogSharding::Single as i32,
        state: DatasetState::Deleting as i32,
        created_at_ms: 1_000,
    };
    let single_actor = catalog_actor(&ds_id, CatalogSharding::Single, None, &regions).unwrap();
    assert!(verify_analytics_catalog_actor(&single_actor, &single_ds, &topo).is_ok());

    let monthly_actor =
        catalog_actor(&ds_id, CatalogSharding::Monthly, Some("2026-01"), &regions).unwrap();
    assert!(verify_analytics_catalog_actor(&monthly_actor, &single_ds, &topo).is_err());

    let mut wrong_kind = single_actor.clone();
    wrong_kind.kind = Kind::Kv as i32;
    assert!(verify_analytics_catalog_actor(&wrong_kind, &single_ds, &topo).is_err());

    let mut wrong_region = single_actor.clone();
    wrong_region.namespace = foreign_id.clone();
    wrong_region.id = foreign_id.clone();
    assert!(verify_analytics_catalog_actor(&wrong_region, &single_ds, &topo).is_err());

    let monthly_ds = AnalyticsDataset {
        catalog_sharding: CatalogSharding::Monthly as i32,
        ..single_ds
    };
    assert!(verify_analytics_catalog_actor(&monthly_actor, &monthly_ds, &topo).is_ok());

    let mut bad_monthly = monthly_actor.clone();
    bad_monthly.id = foreign_id;
    assert!(verify_analytics_catalog_actor(&bad_monthly, &monthly_ds, &topo).is_err());

    // Monthly shard must not reuse the dataset ID itself as actor.id.
    let mut same_as_ns = monthly_actor;
    same_as_ns.id = ds_id;
    assert!(verify_analytics_catalog_actor(&same_as_ns, &monthly_ds, &topo).is_err());
}

#[test]
fn check_analytics_purge_record_enforces_revision_owner_and_state() {
    use bedrock_lib::analytics::{AnalyticsDataset, CatalogSharding, DatasetState};

    let deleting = AnalyticsDataset {
        version: 1,
        tenant: "owner-a".into(),
        name: "events".into(),
        home_region: "eu".into(),
        jurisdiction_pinned: true,
        retention_days: 30,
        catalog_sharding: CatalogSharding::Single as i32,
        state: DatasetState::Deleting as i32,
        created_at_ms: 1_000,
    };
    let active = AnalyticsDataset {
        state: DatasetState::Active as i32,
        ..deleting.clone()
    };

    assert!(check_analytics_purge_record("owner-a", 5, 5, Some(&deleting)).is_ok());
    assert!(check_analytics_purge_record("owner-a", 5, 6, Some(&deleting)).is_ok());
    assert_eq!(
        check_analytics_purge_record("owner-a", 5, 4, Some(&deleting))
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        check_analytics_purge_record("owner-a", 5, 5, None)
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    assert_eq!(
        check_analytics_purge_record("owner-b", 5, 5, Some(&deleting))
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(
        check_analytics_purge_record("owner-a", 5, 5, Some(&active))
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
}
