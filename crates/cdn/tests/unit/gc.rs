use super::*;
use crate::artifact_storage::Memory;
use bedrock_lib::placement::Owner;
use bedrock_lib::storage::memory::MemoryEngine;

/// #92 / B-44: a pending release, of the artifact and of its manifest, restored after a restart survives passes made before membership bootstrap, while the
/// directory is still empty, and is dropped only once the directory shows this node no longer owns the range.
#[tokio::test]
async fn a_restored_release_survives_passes_before_bootstrap() {
    let hash = Hash([7; 32]);
    let store = Arc::new(MemoryEngine::new("cdn-gc"));
    for object in Object::of(hash) {
        store.put(&release_key(&object), b"v1").unwrap();
    }
    let directory = Arc::new(Mutex::new(Directory::new()));
    let view = directory.clone();
    let collector = Collector::open(
        Arc::new(MemoryEngine::new("cdn")),
        store,
        Box::new(move || Ok((BTreeMap::new(), view.lock().unwrap().clone()))),
        "a".into(),
        Arc::new(Memory::default()),
        Proven::default(),
        &GcConfig {
            grace_s: 60,
            orphan_grace_s: 600,
        },
    )
    .unwrap();
    let stored = || {
        Object::of(hash).map(|object| {
            collector
                .store
                .get(&release_key(&object))
                .unwrap()
                .is_some()
        })
    };
    let owned = |node: &str| {
        Directory::from([(
            0,
            vec![Owner {
                node: node.into(),
                state: State::Ready,
            }],
        )])
    };

    collector.pass().await.unwrap();
    assert_eq!(stored(), [true; 2], "kept before bootstrap");
    *directory.lock().unwrap() = owned("a");
    collector.pass().await.unwrap();
    assert_eq!(stored(), [true; 2], "kept while this node owns the range");
    *directory.lock().unwrap() = owned("b");
    collector.pass().await.unwrap();
    assert_eq!(stored(), [false; 2], "dropped once the range moved");
}
