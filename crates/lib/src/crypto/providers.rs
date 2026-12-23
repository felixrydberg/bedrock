//! Regional routing and pinning enforcement for [`KeyProvider`] implementations (#231 / E-03).

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{CryptoError, KekRef, KeyProvider};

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
}

impl RegionKeyProviders {
    pub fn new() -> Self {
        Self::default()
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
                return Err(CryptoError::RegionDenied {
                    worker: kek_ref.as_str().to_owned(),
                    region: region.to_owned(),
                });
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
