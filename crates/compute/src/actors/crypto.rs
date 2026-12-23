//! Per-actor envelope encryption over tenant DEKs (#231 / E-04).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bedrock_lib::actors::{self, ActorId, ActorNamespace, Kind};
use bedrock_lib::client::Client;
use bedrock_lib::crypto::aead::{self, Aad};
use bedrock_lib::crypto::directory::TenantKeyResolver;
use bedrock_lib::crypto::metrics::CryptoMetrics;
use bedrock_lib::crypto::{CryptoError, DerivedKey, KeyVersion};
use bedrock_lib::d1;
use bedrock_lib::deploy;
use bedrock_lib::kv;
use bedrock_lib::volume as pb;
use tonic::{Code, Status};
use zeroize::{Zeroize, Zeroizing};

use super::volume;
use crate::runtime::Error;

/// Authoritative `(tenant_id, region)` owner resolved for an actor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorTenant {
    pub tenant_id: String,
    pub region: String,
}

/// Resolves which tenant and region own an actor's encryption key.
#[async_trait]
pub trait ActorTenantResolver: Send + Sync {
    async fn resolve(&self, actor: &pb::Actor) -> Result<ActorTenant, CryptoError>;
}

/// Default [`ActorTenantResolver`] backed by Quicksilver `infrastructure` and `deployments` records.
pub struct QuicksilverTenantResolver {
    client: Arc<Client>,
}

impl QuicksilverTenantResolver {
    pub fn new(client: Arc<Client>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl ActorTenantResolver for QuicksilverTenantResolver {
    async fn resolve(&self, actor: &pb::Actor) -> Result<ActorTenant, CryptoError> {
        let kind = Kind::try_from(actor.kind)
            .map_err(|_| CryptoError::InvalidInput(format!("unknown actor kind {}", actor.kind)))?;
        match kind {
            Kind::Kv => {
                let directory = kv::DirectoryView::new(self.client.clone());
                let record = directory
                    .record(&actor.namespace, 0)
                    .await
                    .map_err(status_to_crypto)?;
                if record.tenant.is_empty() || record.home_region.is_empty() {
                    return Err(CryptoError::InvalidInput(format!(
                        "KV namespace {} has empty tenant or home_region",
                        actor.namespace
                    )));
                }
                Ok(ActorTenant {
                    tenant_id: record.tenant,
                    region: record.home_region,
                })
            }
            Kind::D1 => {
                let (record, _) = d1::read(&self.client, &actor.id, 0)
                    .await
                    .map_err(status_to_crypto)?;
                let db = record.ok_or_else(|| CryptoError::NotFound(format!("d1/{}", actor.id)))?;
                if db.owner.is_empty() {
                    return Err(CryptoError::InvalidInput(format!(
                        "D1 database {} has empty owner",
                        actor.id
                    )));
                }
                Ok(ActorTenant {
                    tenant_id: db.owner,
                    region: actor_region(&actor.id)?,
                })
            }
            Kind::Do => {
                let (ns, _) = ActorNamespace::read(&self.client, &actor.namespace, 0)
                    .await
                    .map_err(actors_error_to_crypto)?;
                let ns = ns.ok_or_else(|| {
                    CryptoError::NotFound(format!("actor_ns/{}", actor.namespace))
                })?;
                if ns.worker.is_empty() {
                    return Err(CryptoError::InvalidInput(format!(
                        "actor namespace {} has empty worker",
                        actor.namespace
                    )));
                }
                let (deployment_id, rev) = deploy::active_at(&self.client, &ns.worker, 0)
                    .await
                    .map_err(status_to_crypto)?
                    .ok_or_else(|| CryptoError::NotFound(format!("worker/{}/active", ns.worker)))?;
                let deployment = deploy::get(&self.client, &deployment_id, rev)
                    .await
                    .map_err(status_to_crypto)?
                    .ok_or_else(|| CryptoError::NotFound(format!("deployment/{deployment_id}")))?;
                if deployment.owner.is_empty() {
                    return Err(CryptoError::InvalidInput(format!(
                        "deployment {deployment_id} has empty owner"
                    )));
                }
                Ok(ActorTenant {
                    tenant_id: deployment.owner,
                    region: actor_region(&actor.id)?,
                })
            }
            other => Err(CryptoError::InvalidInput(format!(
                "unsupported actor kind {} for tenant resolution",
                other.as_str()
            ))),
        }
    }
}

/// Unwraps tenant DEKs and derives per-actor HKDF-SHA256 subkeys on actor wake.
pub struct ActorCrypto {
    key_resolver: Arc<TenantKeyResolver>,
    tenant_resolver: Arc<dyn ActorTenantResolver>,
    metrics: Option<Arc<CryptoMetrics>>,
}

impl ActorCrypto {
    pub fn new(
        key_resolver: Arc<TenantKeyResolver>,
        tenant_resolver: Arc<dyn ActorTenantResolver>,
    ) -> Self {
        Self {
            key_resolver,
            tenant_resolver,
            metrics: None,
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<CryptoMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn key_resolver(&self) -> &Arc<TenantKeyResolver> {
        &self.key_resolver
    }

    pub async fn unwrap_for_actor(
        &self,
        actor: &pb::Actor,
    ) -> Result<Arc<ActorKeyRing>, CryptoError> {
        let tenant = self.tenant_resolver.resolve(actor).await?;
        if tenant.tenant_id.is_empty() || tenant.region.is_empty() {
            return Err(CryptoError::InvalidInput(format!(
                "resolved empty tenant or region for actor {}",
                actor.id
            )));
        }
        let (active_version, dek) = self
            .key_resolver
            .resolve(&tenant.tenant_id, &tenant.region, None)
            .await?;
        let derived = Arc::new(aead::derive_subkey(&dek, "actor", &actor.id));
        let mut subkeys = BTreeMap::new();
        subkeys.insert(active_version, derived);
        Ok(Arc::new(ActorKeyRing {
            actor_id: actor.id.clone(),
            tenant_id: tenant.tenant_id,
            region: tenant.region,
            active_version,
            subkeys: Mutex::new(subkeys),
            key_resolver: self.key_resolver.clone(),
            metrics: self.metrics.clone(),
        }))
    }

    pub async fn is_revoked(&self, tenant_id: &str, region: &str) -> Result<bool, CryptoError> {
        self.key_resolver.is_revoked(tenant_id, region).await
    }
}

/// Per-actor ring of domain-separated HKDF-SHA256 subkeys, zeroized on drop and redacted from `Debug`.
pub struct ActorKeyRing {
    actor_id: String,
    tenant_id: String,
    region: String,
    active_version: KeyVersion,
    subkeys: Mutex<BTreeMap<KeyVersion, Arc<DerivedKey>>>,
    key_resolver: Arc<TenantKeyResolver>,
    metrics: Option<Arc<CryptoMetrics>>,
}

impl fmt::Debug for ActorKeyRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self
            .subkeys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        f.debug_struct("ActorKeyRing")
            .field("actor_id", &self.actor_id)
            .field("tenant_id", &self.tenant_id)
            .field("region", &self.region)
            .field("active_version", &self.active_version)
            .field("subkeys", &format!("[{count} redacted]"))
            .finish()
    }
}

impl Drop for ActorKeyRing {
    fn drop(&mut self) {
        self.clear_subkeys();
    }
}

impl ActorKeyRing {
    pub fn active_version(&self) -> KeyVersion {
        self.active_version
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    pub fn actor_id(&self) -> &str {
        &self.actor_id
    }

    /// Drops every cached subkey immediately, zeroizing unshared instances in place.
    pub(crate) fn clear_subkeys(&self) {
        let mut subkeys = self.subkeys.lock().unwrap_or_else(PoisonError::into_inner);
        for (_, mut key) in std::mem::take(&mut *subkeys) {
            if let Some(inner) = Arc::get_mut(&mut key) {
                inner.zeroize();
            }
        }
    }

    /// Returns the cached actor subkey for `version`, or resolves and derives it from [`TenantKeyResolver`].
    pub async fn subkey_for(&self, version: KeyVersion) -> Result<Arc<DerivedKey>, CryptoError> {
        if let Some(key) = self
            .subkeys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&version)
            .cloned()
        {
            return Ok(key);
        }
        let (_, dek) = match self
            .key_resolver
            .resolve(&self.tenant_id, &self.region, Some(version))
            .await
        {
            Ok(resolved) => resolved,
            Err(err) => {
                if matches!(err, CryptoError::Revoked { .. }) {
                    self.clear_subkeys();
                }
                return Err(err);
            }
        };
        let derived = Arc::new(aead::derive_subkey(&dek, "actor", &self.actor_id));
        let mut subkeys = self.subkeys.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(subkeys.entry(version).or_insert(derived).clone())
    }

    /// Encrypts `plaintext` using `subkey` and `self.active_version`.
    pub fn encrypt_bytes(
        &self,
        subkey: &DerivedKey,
        aad: &Aad,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        aead::encrypt(subkey, self.active_version, aad, plaintext)
    }

    /// Peeks the envelope's [`KeyVersion`], fetches its subkey, and decrypts `ciphertext`.
    pub async fn decrypt_bytes_async(
        &self,
        ciphertext: &[u8],
        build_aad: impl Fn(KeyVersion) -> Aad,
    ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
        let version = match aead::peek_key_version(ciphertext) {
            Ok(version) => version,
            Err(err) => {
                self.record_aead_failure(&err);
                return Err(err);
            }
        };
        let subkey = self.subkey_for(version).await?;
        let aad = build_aad(version);
        match aead::decrypt(&subkey, Some(version), &aad, ciphertext) {
            Ok((_, plaintext)) => Ok(plaintext),
            Err(err) => {
                self.record_aead_failure(&err);
                Err(err)
            }
        }
    }

    async fn encrypt_with_active(
        &self,
        plaintext: &[u8],
        build_aad: impl FnOnce(KeyVersion) -> Aad,
    ) -> Result<Vec<u8>, CryptoError> {
        let version = self.active_version;
        let subkey = self.subkey_for(version).await?;
        let aad = build_aad(version);
        self.encrypt_bytes(&subkey, &aad, plaintext)
    }

    pub async fn encrypt_page(
        &self,
        page_no: u32,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        self.encrypt_with_active(plaintext, |v| Aad::actor_page(&self.actor_id, page_no, v))
            .await
    }

    pub async fn decrypt_page(
        &self,
        page_no: u32,
        ciphertext: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
        self.decrypt_bytes_async(ciphertext, |v| Aad::actor_page(&self.actor_id, page_no, v))
            .await
    }

    pub async fn encrypt_meta(
        &self,
        meta_key: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        self.encrypt_with_active(plaintext, |v| Aad::actor_meta(&self.actor_id, meta_key, v))
            .await
    }

    pub async fn decrypt_meta(
        &self,
        meta_key: &[u8],
        ciphertext: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
        self.decrypt_bytes_async(ciphertext, |v| Aad::actor_meta(&self.actor_id, meta_key, v))
            .await
    }

    pub async fn encrypt_kv_value(
        &self,
        namespace_id: &str,
        key: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        self.encrypt_with_active(plaintext, |v| Aad::kv_value(namespace_id, key, v))
            .await
    }

    pub async fn decrypt_kv_value(
        &self,
        namespace_id: &str,
        key: &[u8],
        ciphertext: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
        self.decrypt_bytes_async(ciphertext, |v| Aad::kv_value(namespace_id, key, v))
            .await
    }

    pub async fn encrypt_kv_event(
        &self,
        namespace_id: &str,
        revision: u64,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        self.encrypt_with_active(plaintext, |v| Aad::kv_event(namespace_id, revision, v))
            .await
    }

    pub async fn decrypt_kv_event(
        &self,
        namespace_id: &str,
        revision: u64,
        ciphertext: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
        self.decrypt_bytes_async(ciphertext, |v| Aad::kv_event(namespace_id, revision, v))
            .await
    }

    fn record_aead_failure(&self, err: &CryptoError) {
        if let CryptoError::Corruption(_) = err
            && let Some(metrics) = &self.metrics
        {
            metrics.record_aead_failure("corruption");
        }
    }
}

/// Maps a [`CryptoError`] from actor wake onto a [`runtime::Error`].
pub fn crypto_error_to_runtime(err: CryptoError) -> Error {
    match err {
        CryptoError::Revoked { .. }
        | CryptoError::RegionDenied { .. }
        | CryptoError::NotFound(_)
        | CryptoError::InvalidInput(_) => Error::Refused(err.to_string()),
        CryptoError::Unavailable(detail) => Error::Volume(volume::Error::Unavailable(detail)),
        CryptoError::Corruption(detail) => {
            Error::Volume(volume::Error::Rpc(Status::data_loss(detail)))
        }
    }
}

/// Maps a [`CryptoError`] on the storage path onto a [`volume::Error`] preserving explicit codes.
pub fn crypto_error_to_volume(err: CryptoError) -> volume::Error {
    match err {
        CryptoError::Corruption(detail) => volume::Error::Rpc(Status::data_loss(detail)),
        CryptoError::Unavailable(detail) => volume::Error::Unavailable(detail),
        CryptoError::Revoked { .. } | CryptoError::RegionDenied { .. } => {
            volume::Error::Rpc(Status::permission_denied(err.to_string()))
        }
        CryptoError::NotFound(detail) => volume::Error::Rpc(Status::failed_precondition(detail)),
        CryptoError::InvalidInput(detail) => volume::Error::Rpc(Status::invalid_argument(detail)),
    }
}

fn actor_region(actor_id: &str) -> Result<String, CryptoError> {
    ActorId::hash_of(actor_id)
        .map_err(|err| CryptoError::InvalidInput(format!("invalid actor ID {actor_id}: {err}")))?;
    let (region, _) = actor_id
        .rsplit_once('_')
        .ok_or_else(|| CryptoError::InvalidInput(format!("actor ID {actor_id} missing region")))?;
    Ok(region.to_owned())
}

fn status_to_crypto(status: Status) -> CryptoError {
    match status.code() {
        Code::InvalidArgument => CryptoError::InvalidInput(status.message().to_owned()),
        Code::DataLoss => CryptoError::Corruption(status.message().to_owned()),
        Code::NotFound => CryptoError::NotFound(status.message().to_owned()),
        _ => CryptoError::Unavailable(status.to_string()),
    }
}

fn actors_error_to_crypto(err: actors::Error) -> CryptoError {
    match err {
        actors::Error::Malformed(detail) => CryptoError::Corruption(detail),
        actors::Error::UnknownRegion(region) => {
            CryptoError::NotFound(format!("unknown region {region}"))
        }
        actors::Error::Read(code, detail) => status_to_crypto(Status::new(code, detail)),
    }
}
