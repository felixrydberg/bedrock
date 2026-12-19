use super::*;
use bedrock_lib::storage::memory::MemoryEngine;
use std::sync::Arc;

#[test]
fn opens_only_cdn() {
    let r = Registry::open(DATASETS, &["cdn".into()], |d| {
        Ok(Arc::new(MemoryEngine::new(d)))
    })
    .unwrap();
    assert!(r.get("cdn").unwrap().engine.is_ok());
    for kv in ["quicksilver", "kv", "auth"] {
        assert!(Registry::open(DATASETS, &[kv.into()], |_| unreachable!()).is_err());
    }
}

#[test]
fn cdn_drains_nodes_through_its_ranges_and_refuses_one_namespace() {
    use bedrock_lib::reconciliation::drain::{Error, Outcome, Scope};
    let hooks = bedrock_lib::reconciliation::drain::ranged_with("cdn", |_| Ok(Default::default()));
    assert_eq!(hooks.len(), 1);
    let node = Scope::Node("cdn-1".into());
    assert_eq!(hooks[0].drain(&node, None), Ok(Outcome::NothingToMove));
    // Every cell holds its own copies: the cells taking a drained cell's traffic prewarm instead (#91 / B-43).
    let cell = Scope::Cell("eu-1a".into());
    assert_eq!(hooks[0].drain(&cell, None), Ok(Outcome::NothingToMove));
    assert!(matches!(
        hooks[0].drain(&node, Some("deployments")),
        Err(Error::Unsupported { .. })
    ));
}

/// The artifact store's settings sit beside the service's (#82 / B-34); outside simulation `[s3]` is required.
#[test]
// figment's test error is large; it is only a test failure.
#[allow(clippy::result_large_err)]
fn cdn_config_takes_s3_and_the_cache_size() {
    figment::Jail::expect_with(|jail| {
        jail.create_file(
            "bedrock.toml",
            r#"
            node_id = "cdn-1"
            listen = "0.0.0.0:7200"
            admin_listen = "0.0.0.0:7201"
            data_dir = "data"
            roles = ["l2"]
            datasets = ["cdn"]
            relays = ["relay-1:7300"]
            cache_mb = 64
            cache_engine = "filesystem"
            l1_mb = 32
            [location]
            region = "eu"
            dc = "arn1"
            cell = "eu-1a"
            [s3]
            endpoint = "http://s3"
            bucket = "bedrock"
            "#,
        )?;
        jail.set_env("BEDROCK_S3__ACCESS_KEY_ID", "local");
        jail.set_env("BEDROCK_S3__SECRET_ACCESS_KEY", "private-s3-key");
        let config: CdnConfig = node::load().map_err(|e| e.0)?;
        assert_eq!(config.cache_mb, 64);
        assert_eq!(config.cache_engine, CacheEngine::Filesystem);
        assert_eq!(config.l1_mb, 32);
        assert_eq!(config.s3.as_ref().unwrap().bucket, "bedrock");
        assert!(!format!("{config:?}").contains("private-s3-key"));
        // The selected engine opens its own layout under the data directory.
        #[cfg(not(madsim))]
        {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let health = StorageHealth::new(&bedrock_lib::admin::Admin::new());
            runtime
                .block_on(artifacts(
                    &config.service.node,
                    config.s3.as_ref(),
                    config.cache_mb,
                    config.cache_engine,
                    health,
                ))
                .map_err(|e| e.0)?;
            #[allow(clippy::disallowed_methods)] // the test inspects the adapter's layout
            let opened = config
                .service
                .node
                .data_dir
                .join("cdn-artifacts/files")
                .is_dir();
            assert!(opened);
        }
        let defaults = CdnConfig::from(config.service);
        assert_eq!(defaults.cache_mb, 10 * 1024);
        assert_eq!(defaults.cache_engine, CacheEngine::Foyer);
        assert_eq!(defaults.l1_mb, 0, "L1 is optional and off by default");
        Ok(())
    });
}

/// A node that can start without its relay or S3.
#[cfg(not(madsim))]
const LOCAL: &str = r#"
    node_id = "cdn-1"
    listen = "127.0.0.1:0"
    admin_listen = "127.0.0.1:0"
    data_dir = "data"
    roles = ["l2"]
    datasets = ["cdn"]
    relays = ["127.0.0.1:1"]
    cache_mb = 64
    cache_engine = "filesystem"
    gc = {}
    [location]
    region = "eu"
    dc = "arn1"
    cell = "eu-1a"
    [s3]
    endpoint = "http://127.0.0.1:1"
    bucket = "bedrock"
    access_key_id = "local"
    secret_access_key = "local"
"#;

/// Runs a node for up to 5 s: `None` when it was still running.
#[cfg(not(madsim))]
fn run_briefly(config: CdnConfig) -> Option<Result<(), ConfigError>> {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let limit = std::time::Duration::from_secs(5);
        tokio::time::timeout(limit, run(config)).await.ok()
    })
}

/// #92 / B-44: the collector's store is only bookkeeping, so a damaged one stops collection and not the node.
#[cfg(not(madsim))] // the simulated store cannot fail to open
#[test]
#[allow(clippy::result_large_err, clippy::disallowed_methods)] // as above, and the test damages the store's directory
fn a_damaged_gc_store_does_not_stop_the_node() {
    figment::Jail::expect_with(|jail| {
        jail.create_file("bedrock.toml", LOCAL)?;
        let config: CdnConfig = node::load().map_err(|e| e.0)?;
        let store = config.service.node.data_dir.join("cdn-gc");
        std::fs::create_dir_all(&config.service.node.data_dir).unwrap();
        std::fs::write(&store, b"not a store").unwrap();
        let ended = run_briefly(config);
        assert!(ended.is_none(), "the node stopped: {ended:?}");
        Ok(())
    });
}

/// #92 / B-44: a zero window would evict every artifact on every pass, so the node refuses it.
#[cfg(not(madsim))]
#[test]
#[allow(clippy::result_large_err)] // as above
fn a_zero_idle_window_is_refused() {
    figment::Jail::expect_with(|jail| {
        jail.create_file("bedrock.toml", LOCAL)?;
        let mut config: CdnConfig = node::load().map_err(|e| e.0)?;
        config.idle_window_s = 0;
        let error = run_briefly(config).expect("the node started").unwrap_err();
        assert!(error.0.contains("idle_window_s"), "{}", error.0);
        Ok(())
    });
}
