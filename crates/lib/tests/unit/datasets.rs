use super::*;
use crate::admin::Admin;
use crate::health::storage::StorageHealth;
use crate::storage::memory::MemoryEngine;
use crate::storage::{ErrorContext, KeyRange, Scan, Snapshot, StorageError, WriteBatch};

#[test]
fn relay_capabilities_keep_delivery_placement_and_fixed_namespaces_distinct() {
    use capabilities::{
        AUTH, CDN, KV, MEMBERSHIP, QUICKSILVER, full_replica, namespaces, pushed, ranged_datasets,
    };

    assert!(pushed(QUICKSILVER) && pushed(AUTH) && pushed(CDN) && pushed(MEMBERSHIP));
    assert!(!pushed(KV) && !pushed("unknown"));
    assert_eq!(namespaces(AUTH), ["keys"]);
    assert_eq!(
        ranged_datasets("quicksilver").collect::<Vec<_>>(),
        [QUICKSILVER]
    );
    assert_eq!(ranged_datasets("cdn").collect::<Vec<_>>(), [CDN]);
    assert_eq!(ranged_datasets("kv").count(), 0);
    assert!(full_replica(QUICKSILVER) && full_replica(AUTH));
    assert!(!full_replica(CDN) && !full_replica(KV));
}

fn memory(dataset: &'static str) -> StorageResult<Arc<dyn StorageEngine>> {
    Ok(Arc::new(MemoryEngine::new(dataset)))
}

#[test]
fn opens_one_isolated_instance_per_enabled_dataset() {
    let hosted = ["auth", "kv", "quicksilver"];
    let enabled = ["quicksilver".to_string(), "kv".into(), "kv".into()];
    let r = Registry::open(&hosted, &enabled, memory).unwrap();
    let names: Vec<_> = r.iter().map(|i| i.dataset).collect();
    assert_eq!(names, ["kv", "quicksilver"]);
    assert!(r.get("auth").is_none());
    assert!(r.is_healthy(&BTreeSet::new()));

    let engine = |name| r.get(name).unwrap().engine.as_ref().unwrap();
    engine("kv").put(b"k", b"v").unwrap();
    assert_eq!(engine("quicksilver").get(b"k").unwrap(), None);
}

#[test]
fn failing_instance_does_not_stop_others() {
    let hosted = ["kv", "quicksilver"];
    let enabled = ["kv".to_string(), "quicksilver".into()];
    let r = Registry::open(&hosted, &enabled, |dataset| {
        if dataset == "kv" {
            return Err(StorageError::IoError(ErrorContext {
                engine: "test",
                instance: dataset.into(),
                file: None,
                partition: None,
                detail: "disk gone".into(),
            }));
        }
        memory(dataset)
    })
    .unwrap();
    assert!(r.get("kv").unwrap().engine.is_err());
    assert!(r.get("quicksilver").unwrap().engine.is_ok());
    assert!(!r.is_healthy(&BTreeSet::new()));
    let healthy = r.get("quicksilver").unwrap().engine.as_ref().unwrap();
    healthy.put(b"k", b"v").unwrap();
    assert_eq!(healthy.get(b"k").unwrap(), Some(b"v".to_vec()));
}

#[test]
fn opened_but_unhealthy_engine_prevents_readiness() {
    struct Unhealthy;

    impl StorageEngine for Unhealthy {
        fn get(&self, _: &[u8]) -> StorageResult<Option<Vec<u8>>> {
            unreachable!()
        }
        fn scan(&self, _: &KeyRange) -> StorageResult<Scan<'_>> {
            unreachable!()
        }
        fn write(&self, _: WriteBatch) -> StorageResult<()> {
            unreachable!()
        }
        fn revision(&self, _: &str) -> StorageResult<Option<u64>> {
            unreachable!()
        }
        fn snapshot(&self) -> StorageResult<Box<dyn Snapshot + '_>> {
            unreachable!()
        }
        fn restore(&self, _: &dyn Snapshot) -> StorageResult<()> {
            unreachable!()
        }
        fn disk_usage(&self) -> StorageResult<u64> {
            unreachable!()
        }
        fn health(&self) -> StorageResult<()> {
            Err(StorageError::Unavailable(ErrorContext {
                engine: "test",
                instance: "cdn".into(),
                file: None,
                partition: None,
                detail: "unhealthy after opening".into(),
            }))
        }
    }

    let r = Registry::open(&["cdn"], &["cdn".into()], |_| Ok(Arc::new(Unhealthy))).unwrap();
    assert!(r.get("cdn").unwrap().engine.is_ok());
    assert!(!r.is_healthy(&BTreeSet::new()));
}

#[test]
fn quarantined_dataset_does_not_block_readiness() {
    let storage = StorageHealth::new(&Admin::new());
    let hosted = ["auth", "quicksilver"];
    let enabled = ["auth".to_string(), "quicksilver".into()];
    let engines = std::sync::Mutex::new(Vec::new());
    let r = Registry::open(&hosted, &enabled, |dataset| {
        let engine = Arc::new(MemoryEngine::new(dataset));
        engines.lock().unwrap().push(engine.clone());
        Ok(storage.wrap(dataset, "engine", engine))
    })
    .unwrap();
    let auth = engines.lock().unwrap()[0].clone();
    auth.put(b"k", b"v").unwrap();
    auth.corrupt(b"k");
    let engine = |name| r.get(name).unwrap().engine.as_ref().unwrap();
    assert!(engine("auth").get(b"k").is_err());
    assert!(engine("auth").health().is_err());
    assert!(!r.is_healthy(&BTreeSet::new()));
    assert!(r.is_healthy(&storage.unhealthy()));
    engine("quicksilver").put(b"k", b"v").unwrap();
}

#[test]
fn rejects_dataset_hosted_elsewhere() {
    let mut opened = 0;
    let err = Registry::open(&["kv"], &["kv".to_string(), "cdn".into()], |dataset| {
        opened += 1;
        memory(dataset)
    });
    assert!(err.is_err());
    assert_eq!(opened, 0);
}

#[test]
fn rejects_empty_dataset_list() {
    assert!(Registry::open(&["kv"], &[], |_| unreachable!()).is_err());
}

/// Found by the crash tests (#25 / B-23 Layer 3): damage read while opening kept the dataset unfollowed and the node
/// unready, with no rebuild, until someone deleted the instance.
#[test]
#[cfg(not(madsim))]
#[allow(clippy::disallowed_methods)] // test fault injection rewrites the instance's files
fn an_instance_that_cannot_open_starts_empty_and_quarantined() {
    let dir = tempfile::tempdir().unwrap();
    open_engine(dir.path(), "cdn")
        .unwrap()
        .put(b"k", b"v")
        .unwrap();
    // Damaged table files open and fail when read; damaged metadata stops the open.
    std::fs::write(dir.path().join("cdn/CURRENT"), "damaged").unwrap();

    let engine = open_engine(dir.path(), "cdn").unwrap();

    assert_eq!(engine.get(b"k"), Ok(None));
    // Its ranges are not taken for new ones either (#227).
    assert_eq!(engine.revision("health:emptied"), Ok(Some(1)));
    let health = StorageHealth::new(&Admin::new());
    health.wrap("cdn", "engine", engine);
    assert!(health.unhealthy().contains("cdn"));
}

#[test]
#[cfg(not(madsim))]
fn engines_persist_in_separate_dataset_directories() {
    let dir = tempfile::tempdir().unwrap();
    open_engine(dir.path(), "kv")
        .unwrap()
        .put(b"k", b"v")
        .unwrap();
    assert_eq!(
        open_engine(dir.path(), "kv").unwrap().get(b"k").unwrap(),
        Some(b"v".to_vec())
    );
    assert_eq!(
        open_engine(dir.path(), "quicksilver")
            .unwrap()
            .get(b"k")
            .unwrap(),
        None
    );
}
