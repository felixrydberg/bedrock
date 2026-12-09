//! Per-dataset engine instances (B-06, `kv.md` §2–§4, §7).
//!
//! Each binary declares the datasets it hosts; `lib` stays generic over datasets.
//! `bedrock-quicksilver` hosts `quicksilver`, `bedrock-cdn` hosts `cdn`, and neither opens the other's.
//! `bedrock-kv` (customer KV) hosts no relay-fed dataset.

pub mod capabilities;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use crate::node::ConfigError;
use crate::storage::{StorageEngine, StorageResult};

/// One engine instance per enabled dataset hosted by this process. The relay's replay instance is not in here.
pub struct Registry {
    instances: BTreeMap<&'static str, Instance>,
}

pub struct Instance {
    pub dataset: &'static str,
    /// A dataset whose engine failed to open keeps its error here; the other datasets still open.
    pub engine: StorageResult<Arc<dyn StorageEngine>>,
}

impl Registry {
    /// Opens `enabled` datasets, each of which must be in `hosted`. An empty list, or a dataset hosted by another
    /// binary, is a config error and nothing is opened.
    pub fn open(
        hosted: &[&'static str],
        enabled: &[String],
        mut open: impl FnMut(&'static str) -> StorageResult<Arc<dyn StorageEngine>>,
    ) -> Result<Registry, ConfigError> {
        if enabled.is_empty() {
            return Err(ConfigError("datasets must not be empty".into()));
        }
        let datasets = enabled
            .iter()
            .map(|name| {
                hosted.iter().copied().find(|d| *d == name).ok_or_else(|| {
                    ConfigError(format!(
                        "dataset {name:?} is not hosted by this binary (hosted: {hosted:?})"
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut instances = BTreeMap::new();
        for dataset in datasets {
            instances.entry(dataset).or_insert_with(|| {
                let engine = open(dataset);
                if let Err(error) = &engine {
                    tracing::error!(dataset, %error, "storage engine failed to open");
                }
                Instance { dataset, engine }
            });
        }
        Ok(Registry { instances })
    }

    /// `None` when this process does not have `dataset` enabled.
    pub fn get(&self, dataset: &str) -> Option<&Instance> {
        self.instances.get(dataset)
    }

    /// Instances in dataset name order.
    pub fn iter(&self) -> impl Iterator<Item = &Instance> {
        self.instances.values()
    }

    /// Ready only when every enabled dataset opened successfully and either serves reads and writes or is `quarantined`
    /// (B-14): a quarantined dataset is routed around, so the others keep the process ready.
    pub fn is_healthy(&self, quarantined: &BTreeSet<String>) -> bool {
        self.iter().all(|instance| {
            instance.engine.as_ref().is_ok_and(|engine| {
                quarantined.contains(instance.dataset) || engine.health().is_ok()
            })
        })
    }
}

/// The node's engine for `dataset`: RocksDB in `data_dir/{dataset}`, or in memory in simulation builds, which compile
/// RocksDB out (B-23a).
///
/// Damage that stops RocksDB opening would keep the dataset down until someone deleted it. Its contents cannot be trusted
/// and a rebuild replaces all of them, so the instance is deleted and starts empty and quarantined, and B-22 rebuilds it.
#[cfg(not(madsim))]
#[allow(clippy::disallowed_methods)] // deletes the unopenable instance's directory
pub fn open_engine(data_dir: &Path, dataset: &str) -> StorageResult<Arc<dyn StorageEngine>> {
    use crate::storage::rocksdb::RocksDbAdapter;
    use crate::storage::{ErrorContext, StorageError};
    let path = data_dir.join(dataset);
    // ponytail: RocksDB defaults; map the resolved dataset budget onto `RocksDbOptions` when budgets are enforced.
    let open = || RocksDbAdapter::open(&path, dataset, &Default::default());
    match open() {
        Err(StorageError::Corruption(damage)) => {
            tracing::error!(
                dataset,
                ?damage,
                "storage cannot open; deleting it to rebuild"
            );
            std::fs::remove_dir_all(&path).map_err(|e| {
                StorageError::IoError(ErrorContext {
                    detail: format!("deleting the damaged instance: {e}"),
                    ..damage
                })
            })?;
            let engine = open()?;
            crate::health::storage::quarantine(&engine)?;
            Ok(Arc::new(engine))
        }
        opened => Ok(Arc::new(opened?)),
    }
}

#[cfg(madsim)]
pub fn open_engine(data_dir: &Path, dataset: &str) -> StorageResult<Arc<dyn StorageEngine>> {
    Ok(crate::sim::engine(data_dir, dataset))
}

#[cfg(test)]
#[path = "../tests/unit/datasets.rs"]
mod tests;
