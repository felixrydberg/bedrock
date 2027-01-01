//! Regional routing and pinning enforcement for [`KeyProvider`] implementations (#231 / E-03).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(not(madsim))]
use std::time::Duration;

use serde::Deserialize;
#[cfg(not(madsim))]
use zeroize::Zeroizing;

use super::{CryptoError, KekRef, KeyProvider};
use crate::node::ConfigError;

/// Extracts the region encoded in a [`KekRef`], if its scheme carries one.
///
/// Supported formats:
/// - `openbao://{region}/...`
/// - `arn:aws:kms:{region}:...`
/// - `sim://{region}/...`
pub fn kek_ref_region(kek_ref: &KekRef) -> Option<&str> {
    let raw = kek_ref.as_str();
    if let Some(rest) = raw
        .strip_prefix("openbao://")
        .or_else(|| raw.strip_prefix("sim://"))
    {
        let (region, _) = rest.split_once('/')?;
        return (!region.is_empty()
            && !region.contains(['?', '#', '\\'])
            && !region.chars().any(char::is_whitespace))
        .then_some(region);
    }
    if let Some(rest) = raw.strip_prefix("arn:aws:kms:") {
        let (region, _) = rest.split_once(':')?;
        return (!region.is_empty() && !region.chars().any(char::is_whitespace)).then_some(region);
    }
    None
}

fn has_regional_scheme(raw: &str) -> bool {
    raw.starts_with("openbao://")
        || raw.starts_with("sim://")
        || raw.starts_with("arn:aws:kms:")
        || raw.starts_with("arn:aws-")
}

/// Deterministic router mapping `(region, &KekRef)` to a [`KeyProvider`] while enforcing regional pinning.
#[derive(Default)]
pub struct RegionKeyProviders {
    defaults: BTreeMap<String, Arc<dyn KeyProvider>>,
    prefixes: BTreeMap<String, BTreeMap<String, Arc<dyn KeyProvider>>>,
    /// Optional explicit AWS region names authorized for a given Bedrock region (for example `"eu" -> {"eu-central-1"}`).
    aws_regions: BTreeMap<String, BTreeSet<String>>,
}

impl RegionKeyProviders {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds a [`RegionKeyProviders`] router from a flat `region -> provider` map.
    pub fn from_map(map: BTreeMap<String, Arc<dyn KeyProvider>>) -> Self {
        Self {
            defaults: map,
            prefixes: BTreeMap::new(),
            aws_regions: BTreeMap::new(),
        }
    }

    /// Returns `true` if `region` has either a default or prefix-scoped provider configured.
    pub fn has_region(&self, region: &str) -> bool {
        self.defaults.contains_key(region) || self.prefixes.contains_key(region)
    }

    /// Returns sorted distinct region names registered on this router.
    pub fn regions(&self) -> Vec<&str> {
        let mut set = BTreeSet::new();
        for region in self.defaults.keys() {
            set.insert(region.as_str());
        }
        for region in self.prefixes.keys() {
            set.insert(region.as_str());
        }
        set.into_iter().collect()
    }

    /// Registers the default provider for `region`.
    pub fn with_region(
        mut self,
        region: impl Into<String>,
        provider: Arc<dyn KeyProvider>,
    ) -> Self {
        self.defaults.insert(region.into(), provider);
        self
    }

    /// Authorizes `aws_region` ARN references under `bedrock_region` when their names differ.
    pub fn with_aws_region(
        mut self,
        bedrock_region: impl Into<String>,
        aws_region: impl Into<String>,
    ) -> Self {
        let aws_region = aws_region.into();
        if !aws_region.is_empty() {
            self.aws_regions
                .entry(bedrock_region.into())
                .or_default()
                .insert(aws_region);
        }
        self
    }

    /// Registers a BYOK or scheme/prefix-specific provider for `region`.
    ///
    /// When multiple prefixes match a [`KekRef`], the longest prefix wins.
    pub fn with_prefix(
        mut self,
        region: impl Into<String>,
        prefix: impl Into<String>,
        provider: Arc<dyn KeyProvider>,
    ) -> Self {
        let prefix = prefix.into();
        if !prefix.is_empty() {
            self.prefixes
                .entry(region.into())
                .or_default()
                .insert(prefix, provider);
        }
        self
    }

    /// Resolves the provider for `(region, kek_ref)`, failing closed on empty region or region mismatch.
    pub fn resolve(
        &self,
        region: &str,
        kek_ref: &KekRef,
    ) -> Result<Arc<dyn KeyProvider>, CryptoError> {
        if region.is_empty() {
            return Err(CryptoError::InvalidInput("region must not be empty".into()));
        }
        match kek_ref_region(kek_ref) {
            Some(ref_region) if ref_region != region => {
                let aws_allowed = kek_ref.as_str().starts_with("arn:aws:kms:")
                    && self
                        .aws_regions
                        .get(region)
                        .is_some_and(|allowed| allowed.contains(ref_region));
                if !aws_allowed {
                    return Err(CryptoError::RegionDenied {
                        worker: kek_ref.as_str().to_owned(),
                        region: region.to_owned(),
                    });
                }
            }
            Some(_) => {}
            None if has_regional_scheme(kek_ref.as_str()) => {
                return Err(CryptoError::InvalidInput(format!(
                    "malformed regional KEK ref: {}",
                    kek_ref.as_str()
                )));
            }
            None => {}
        }
        if let Some(by_prefix) = self.prefixes.get(region)
            && let Some((_, provider)) = by_prefix
                .iter()
                .filter(|(prefix, _)| kek_ref.as_str().starts_with(prefix.as_str()))
                .max_by_key(|(prefix, _)| prefix.len())
        {
            return Ok(Arc::clone(provider));
        }
        if let Some(provider) = self.defaults.get(region) {
            return Ok(Arc::clone(provider));
        }
        Err(CryptoError::NotFound(format!(
            "no key provider configured for region {region}"
        )))
    }
}

impl From<BTreeMap<String, Arc<dyn KeyProvider>>> for RegionKeyProviders {
    fn from(map: BTreeMap<String, Arc<dyn KeyProvider>>) -> Self {
        Self::from_map(map)
    }
}

impl fmt::Debug for RegionKeyProviders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegionKeyProviders")
            .field("regions", &self.regions())
            .finish()
    }
}

fn default_kms_timeout_ms() -> u64 {
    3_000
}

fn default_openbao_mount() -> String {
    "transit".to_owned()
}

/// TOML configuration for one regional OpenBao Transit cluster.
#[derive(Clone, Deserialize)]
pub struct OpenBaoTomlConfig {
    pub addr: String,
    #[serde(default = "default_openbao_mount")]
    pub mount: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    #[serde(default)]
    pub tls_ca_file: Option<PathBuf>,
    #[serde(default)]
    pub tls_client_cert_file: Option<PathBuf>,
    #[serde(default)]
    pub tls_client_key_file: Option<PathBuf>,
    #[serde(default = "default_kms_timeout_ms")]
    pub timeout_ms: u64,
}

impl fmt::Debug for OpenBaoTomlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenBaoTomlConfig")
            .field("addr", &self.addr)
            .field("mount", &self.mount)
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("token_file", &self.token_file)
            .field("tls_ca_file", &self.tls_ca_file)
            .field("tls_client_cert_file", &self.tls_client_cert_file)
            .field(
                "tls_client_key_file",
                &self.tls_client_key_file.as_ref().map(|_| "[REDACTED]"),
            )
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

/// TOML configuration for AWS KMS in one region (default or BYOK prefix-scoped).
#[derive(Clone, Deserialize)]
pub struct AwsKmsTomlConfig {
    /// AWS region name for SigV4 and ARN validation when it differs from the Bedrock region key.
    #[serde(default)]
    pub aws_region: Option<String>,
    #[serde(default)]
    pub endpoint_override: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default)]
    pub session_token: Option<String>,
    /// Optional KEK ref prefix (for example `arn:aws:kms:eu-central-1:123456789012:`).
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default = "default_kms_timeout_ms")]
    pub timeout_ms: u64,
}

impl fmt::Debug for AwsKmsTomlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKmsTomlConfig")
            .field("aws_region", &self.aws_region)
            .field("endpoint_override", &self.endpoint_override)
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &"[REDACTED]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("prefix", &self.prefix)
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

/// Mandatory regional KMS configuration for nodes that encrypt or decrypt tenant data.
#[derive(Clone, Default, Deserialize)]
pub struct CryptoConfig {
    #[serde(default)]
    pub openbao: BTreeMap<String, OpenBaoTomlConfig>,
    #[serde(default)]
    pub aws_kms: BTreeMap<String, AwsKmsTomlConfig>,
    /// Programmatic provider injection for tests and deterministic simulations.
    #[serde(skip)]
    pub runtime_providers: Option<Arc<RegionKeyProviders>>,
}

impl fmt::Debug for CryptoConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CryptoConfig")
            .field("openbao", &self.openbao)
            .field("aws_kms", &self.aws_kms)
            .field(
                "runtime_providers",
                &self.runtime_providers.as_ref().map(|p| p.regions()),
            )
            .finish()
    }
}

impl CryptoConfig {
    /// Builds a [`CryptoConfig`] backed directly by pre-constructed regional providers.
    pub fn from_providers(providers: Arc<RegionKeyProviders>) -> Self {
        Self {
            openbao: BTreeMap::new(),
            aws_kms: BTreeMap::new(),
            runtime_providers: Some(providers),
        }
    }

    /// Returns `true` when no runtime providers and no TOML KMS adapters are configured.
    pub fn is_empty(&self) -> bool {
        self.runtime_providers.is_none() && self.openbao.is_empty() && self.aws_kms.is_empty()
    }

    /// Builds a validated [`RegionKeyProviders`] router, failing closed if empty.
    pub fn build(&self) -> Result<Arc<RegionKeyProviders>, ConfigError> {
        if let Some(providers) = &self.runtime_providers {
            if providers.regions().is_empty() {
                return Err(ConfigError(
                    "crypto.runtime_providers must configure at least one region".into(),
                ));
            }
            return Ok(Arc::clone(providers));
        }
        #[cfg(madsim)]
        {
            Err(ConfigError(
                "crypto.runtime_providers is required in simulation builds".into(),
            ))
        }
        #[cfg(not(madsim))]
        {
            build_toml_providers(&self.openbao, &self.aws_kms)
        }
    }

    /// Builds a validated [`RegionKeyProviders`] router and verifies `region` is configured.
    pub fn build_for_region(&self, region: &str) -> Result<Arc<RegionKeyProviders>, ConfigError> {
        if region.is_empty() {
            return Err(ConfigError(
                "node location.region must not be empty when encryption is enabled".into(),
            ));
        }
        let providers = self.build()?;
        if !providers.has_region(region) {
            return Err(ConfigError(format!(
                "no KMS key provider configured for node region {region:?}"
            )));
        }
        Ok(providers)
    }
}

#[cfg(not(madsim))]
fn build_toml_providers(
    openbao: &BTreeMap<String, OpenBaoTomlConfig>,
    aws_kms: &BTreeMap<String, AwsKmsTomlConfig>,
) -> Result<Arc<RegionKeyProviders>, ConfigError> {
    let mut router = RegionKeyProviders::new();
    for (region, cfg) in openbao {
        let provider = super::openbao::OpenBaoTransit::new(super::openbao::OpenBaoTransitConfig {
            region: region.clone(),
            addr: cfg.addr.clone(),
            mount: cfg.mount.clone(),
            token: cfg.token.clone().map(Zeroizing::new),
            token_file: cfg.token_file.clone(),
            tls_ca_pem: None,
            tls_client_cert_pem: None,
            tls_client_key_pem: None,
            tls_ca_file: cfg.tls_ca_file.clone(),
            tls_client_cert_file: cfg.tls_client_cert_file.clone(),
            tls_client_key_file: cfg.tls_client_key_file.clone(),
            timeout: Duration::from_millis(cfg.timeout_ms),
        })
        .map_err(|e| ConfigError(format!("crypto.openbao.{region}: {e}")))?;
        router = router.with_region(region.clone(), Arc::new(provider));
    }
    for (region, cfg) in aws_kms {
        let aws_region = cfg.aws_region.as_deref().unwrap_or(region.as_str());
        let provider = super::aws_kms::AwsKmsProvider::new(super::aws_kms::AwsKmsConfig {
            region: aws_region.to_owned(),
            endpoint_override: cfg.endpoint_override.clone(),
            access_key_id: Zeroizing::new(cfg.access_key_id.clone()),
            secret_access_key: Zeroizing::new(cfg.secret_access_key.clone()),
            session_token: cfg.session_token.clone().map(Zeroizing::new),
            timeout: Duration::from_millis(cfg.timeout_ms),
        })
        .map_err(|e| ConfigError(format!("crypto.aws_kms.{region}: {e}")))?;
        let provider: Arc<dyn KeyProvider> = Arc::new(provider);
        router = router.with_aws_region(region.clone(), aws_region.to_owned());
        if let Some(prefix) = &cfg.prefix {
            router = router.with_prefix(region.clone(), prefix.clone(), provider);
        } else if openbao.contains_key(region) {
            router = router.with_prefix(
                region.clone(),
                format!("arn:aws:kms:{aws_region}:"),
                provider,
            );
        } else {
            router = router.with_region(region.clone(), provider);
        }
    }
    if router.regions().is_empty() {
        return Err(ConfigError(
            "crypto must configure at least one KMS provider (openbao or aws_kms)".into(),
        ));
    }
    Ok(Arc::new(router))
}
