//! The in-process test adapter: a bundle's bytes name a Rust closure that stands in for its customer code. It takes the
//! same [`Call`]s and sends the same [`HostOp`]s as workerd, so tests of the executor, the gates and the actor host run
//! under madsim, where no child process can.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bedrock_lib::deploy::Limit;
use bedrock_lib::volume as pb;
use futures_util::future::BoxFuture;
use prost::bytes::Bytes;

use super::{Bundle, Call, HostChannel, Loaded, Runtime, Sandbox, Target};
use crate::runtime::Error;

pub type Code = Arc<
    dyn Fn(
            Target,
            Call,
            Arc<dyn HostChannel>,
        ) -> BoxFuture<'static, Result<pb::HttpResponse, Error>>
        + Send
        + Sync,
>;

/// Bundles by their code bytes.
#[derive(Default)]
pub struct TestSandbox {
    pub code: BTreeMap<Vec<u8>, Code>,
    /// Bundles launched, which a warm host launches once.
    pub launches: AtomicUsize,
    /// The compiled form's runtime (#99 / B-48); `None` has no compiled form.
    pub runtime: Option<String>,
    /// This host's date for deployments that name none.
    pub default_date: String,
    /// Launches from compiled output, also counted in `launches`.
    pub compiled_launches: AtomicUsize,
    /// Bundles compiled, which a compiled-cache hit skips.
    pub compiles: AtomicUsize,
    /// Every compile fails.
    pub compile_fails: bool,
    /// Every compile hangs.
    pub compile_hangs: AtomicBool,
    /// Every launch with compiled output fails, even this sandbox's own.
    pub refuses_compiled: AtomicBool,
    /// Whether the launched bundles' process has died.
    pub dead: Arc<AtomicBool>,
    /// While set, the bundles' process is over its memory limit: it is gone, and every launch stops at it.
    pub over_limit: Arc<AtomicBool>,
    /// Merged `env` (`settings.vars` + decrypted secrets) recorded per bundle code on launch.
    pub envs: Mutex<BTreeMap<Vec<u8>, BTreeMap<String, String>>>,
    /// Merged `env` (`settings.vars` + decrypted secrets) recorded for the most recent launch.
    pub last_env: Mutex<Option<BTreeMap<String, String>>>,
}

impl TestSandbox {
    /// Returns the merged `env` (`settings.vars` + decrypted secrets) passed to the most recent launch of `code`.
    pub fn env_for(&self, code: &[u8]) -> Option<BTreeMap<String, String>> {
        self.envs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(code)
            .cloned()
    }

    /// Returns the merged `env` (`settings.vars` + decrypted secrets) passed to the most recent launch.
    pub fn last_env(&self) -> Option<BTreeMap<String, String>> {
        self.last_env
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// What [`TestSandbox`] compiles `code` to for `date`; it launches no other compiled bytes.
pub fn compiled(code: &[u8], date: &str) -> Bytes {
    [b"compiled:", date.as_bytes(), b":", code].concat().into()
}

#[async_trait]
impl Sandbox for TestSandbox {
    fn runtime(&self) -> Option<Runtime> {
        self.runtime.clone().map(|id| Runtime {
            id,
            compatibility_date: self.default_date.clone(),
        })
    }

    async fn compile(&self, code: &Bytes, compatibility_date: &str) -> Result<Bytes, Error> {
        if self.compile_fails {
            return Err(Error::Handler("the test compiler fails".into()));
        }
        self.compiles.fetch_add(1, Ordering::SeqCst);
        if self.compile_hangs.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(compiled(code, compatibility_date))
    }

    async fn launch(&self, bundle: Arc<Bundle>) -> Result<Arc<dyn Loaded>, Error> {
        if bundle.compiled.as_ref().is_some_and(|c| {
            self.refuses_compiled.load(Ordering::SeqCst)
                || *c != compiled(&bundle.code, &bundle.settings.compatibility_date)
        }) {
            return Err(Error::Handler("not this bundle's compiled output".into()));
        }
        let code = self
            .code
            .get(bundle.code.as_ref())
            .ok_or_else(|| Error::Handler("unknown test bundle".into()))?
            .clone();
        let merged_env = bundle.secrets.merge_vars(&bundle.settings.vars);
        self.envs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(bundle.code.to_vec(), merged_env.as_map().clone());
        *self.last_env.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(merged_env.as_map().clone());
        self.launches.fetch_add(1, Ordering::SeqCst);
        if bundle.compiled.is_some() {
            self.compiled_launches.fetch_add(1, Ordering::SeqCst);
        }
        if self.over_limit.load(Ordering::SeqCst) {
            return Err(Error::Limit(Limit::Memory));
        }
        Ok(Arc::new(Launched(
            code,
            self.dead.clone(),
            self.over_limit.clone(),
        )))
    }
}

struct Launched(Code, Arc<AtomicBool>, Arc<AtomicBool>);

#[async_trait]
impl Loaded for Launched {
    fn alive(&self) -> bool {
        !self.1.load(Ordering::SeqCst) && !self.2.load(Ordering::SeqCst)
    }

    async fn call(
        &self,
        target: &Target,
        call: Call,
        host: Arc<dyn HostChannel>,
    ) -> Result<pb::HttpResponse, Error> {
        (self.0)(target.clone(), call, host).await
    }
}
