use super::*;
use crate::storage::contract::{Harness, storage_contract};

struct Memory;

impl Harness for Memory {
    type Engine = MemoryEngine;

    fn open(&mut self) -> MemoryEngine {
        MemoryEngine::new("test")
    }

    fn corrupt(&mut self, engine: MemoryEngine, key: &[u8]) -> MemoryEngine {
        engine.corrupt(key);
        engine
    }
}

storage_contract!(Memory);

#[test]
fn memory_engine_has_no_disk() {
    let engine = MemoryEngine::new("test");
    engine.put(b"ab", b"xyz").unwrap();
    assert!(matches!(
        engine.disk_usage(),
        Err(StorageError::Unsupported(_))
    ));
}
