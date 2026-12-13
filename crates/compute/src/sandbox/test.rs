//! The in-process test adapter: a bundle's bytes name a Rust closure that stands in for its customer code. It takes the
//! same [`Call`]s and sends the same [`HostOp`]s as workerd, so tests of the executor, the gates and the actor host run
//! under madsim, where no child process can.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use bedrock_lib::volume as pb;
use futures_util::future::BoxFuture;

use super::{Bundle, Call, HostChannel, Loaded, Sandbox, Target};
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
    /// Whether the launched bundles' process has died.
    pub dead: Arc<AtomicBool>,
}

#[async_trait]
impl Sandbox for TestSandbox {
    async fn launch(&self, bundle: Arc<Bundle>) -> Result<Arc<dyn Loaded>, Error> {
        let code = self
            .code
            .get(bundle.code.as_ref())
            .ok_or_else(|| Error::Handler("unknown test bundle".into()))?
            .clone();
        self.launches.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(Launched(code, self.dead.clone())))
    }
}

struct Launched(Code, Arc<AtomicBool>);

#[async_trait]
impl Loaded for Launched {
    fn alive(&self) -> bool {
        !self.1.load(Ordering::SeqCst)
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
