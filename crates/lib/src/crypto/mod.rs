//! Shared core primitives for per-tenant envelope encryption (#231 / E-01).

pub mod aead;
pub mod analytics;
pub mod aws_kms;
pub mod cache;
pub mod directory;
pub mod metrics;
pub mod openbao;
pub mod providers;
pub mod records;
pub mod secrets;
/// Simulated KMS/KEK provider for tests and madsim simulations; excluded from production builds.
#[cfg(any(test, madsim, feature = "test-support"))]
pub mod sim;

pub use cache::DekScope;
pub use providers::{AwsKmsTomlConfig, CryptoConfig, OpenBaoTomlConfig, RegionKeyProviders};

use std::fmt;
use std::num::NonZeroU32;

use async_trait::async_trait;
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::storage::{ErrorContext, StorageError};

/// Raw 256-bit data encryption key, zeroized on drop and redacted from `Debug`.
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct Dek([u8; 32]);

impl Dek {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn generate() -> Self {
        Self(random_bytes::<32>())
    }

    /// Exposes the raw key bytes for cryptographic adapters (`aead::derive_subkey`,
    /// KMS providers, and secret sealing). Callers must not log, persist in plaintext,
    /// or copy these bytes without zeroizing the copy.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for Dek {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Dek([REDACTED])")
    }
}

/// Domain-separated 256-bit subkey derived from a [`Dek`], zeroized on drop and redacted from `Debug`.
#[derive(Zeroize, ZeroizeOnDrop)]
pub struct DerivedKey([u8; 32]);

impl DerivedKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Exposes the raw derived subkey bytes for AEAD operations. Callers must not log,
    /// persist in plaintext, or copy these bytes without zeroizing the copy.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for DerivedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DerivedKey([REDACTED])")
    }
}

/// Positive, monotonically increasing key version identifier.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub struct KeyVersion(NonZeroU32);

impl KeyVersion {
    pub fn new(version: u32) -> Result<Self, CryptoError> {
        NonZeroU32::new(version)
            .map(Self)
            .ok_or_else(|| CryptoError::InvalidInput("key version must be >= 1".into()))
    }

    pub const fn get(self) -> u32 {
        self.0.get()
    }

    pub const fn first() -> Self {
        Self(NonZeroU32::MIN)
    }
}

/// Opaque ciphertext bytes representing a [`Dek`] wrapped by a KMS/KEK provider.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct WrappedDek(Vec<u8>);

impl WrappedDek {
    pub fn new(bytes: Vec<u8>) -> Result<Self, CryptoError> {
        if bytes.is_empty() {
            return Err(CryptoError::InvalidInput(
                "wrapped DEK must not be empty".into(),
            ));
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

/// Reference identifier for a key encryption key (KEK) managed by a [`KeyProvider`].
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub struct KekRef(String);

impl KekRef {
    pub fn new(kek_ref: impl Into<String>) -> Result<Self, CryptoError> {
        let value = kek_ref.into();
        if value.is_empty() {
            return Err(CryptoError::InvalidInput(
                "KEK reference must not be empty".into(),
            ));
        }
        if value.chars().any(char::is_control) {
            return Err(CryptoError::InvalidInput(
                "KEK reference must not contain control characters".into(),
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Lifecycle state of a tenant encryption key.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum KeyState {
    Active,
    Revoked,
}

/// Errors produced by envelope encryption, key wrapping, or DEK caching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CryptoError {
    Corruption(String),
    Unavailable(String),
    Revoked { tenant: String, region: String },
    RegionDenied { worker: String, region: String },
    NotFound(String),
    InvalidInput(String),
}

impl CryptoError {
    /// Maps a crypto failure onto an explicit [`StorageError`] (never `Ok(None)`).
    pub fn to_storage_error(
        &self,
        engine: &'static str,
        instance: impl Into<String>,
    ) -> StorageError {
        let ctx = ErrorContext {
            engine,
            instance: instance.into(),
            file: None,
            partition: None,
            detail: self.to_string(),
        };
        match self {
            Self::Corruption(_) => StorageError::Corruption(ctx),
            Self::Unavailable(_)
            | Self::Revoked { .. }
            | Self::RegionDenied { .. }
            | Self::NotFound(_) => StorageError::Unavailable(ctx),
            Self::InvalidInput(_) => StorageError::Unsupported(ctx),
        }
    }

    pub(crate) fn outcome_label(&self) -> &'static str {
        match self {
            Self::Corruption(_) => "corruption",
            Self::Unavailable(_) => "unavailable",
            Self::Revoked { .. } => "revoked",
            Self::RegionDenied { .. } => "region_denied",
            Self::NotFound(_) => "not_found",
            Self::InvalidInput(_) => "invalid_input",
        }
    }
}

impl fmt::Display for CryptoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corruption(detail) => write!(f, "crypto corruption: {detail}"),
            Self::Unavailable(detail) => write!(f, "crypto unavailable: {detail}"),
            Self::Revoked { tenant, region } => {
                write!(f, "key revoked for tenant {tenant} in region {region}")
            }
            Self::RegionDenied { worker, region } => {
                write!(f, "worker {worker} denied access to region {region}")
            }
            Self::NotFound(detail) => write!(f, "key not found: {detail}"),
            Self::InvalidInput(detail) => write!(f, "invalid crypto input: {detail}"),
        }
    }
}

impl std::error::Error for CryptoError {}

/// Generates `N` random bytes using madsim's seeded RNG under simulation and `OsRng` otherwise.
#[cfg(madsim)]
#[allow(clippy::disallowed_methods)]
pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    for byte in &mut out {
        *byte = madsim::rand::random::<u8>();
    }
    out
}

/// Generates `N` cryptographically secure random bytes from `OsRng`.
#[cfg(not(madsim))]
pub fn random_bytes<const N: usize>() -> [u8; N] {
    use chacha20poly1305::aead::OsRng;
    use chacha20poly1305::aead::rand_core::RngCore;

    let mut out = [0u8; N];
    OsRng.fill_bytes(&mut out);
    out
}

/// Asynchronous boundary for wrapping and unwrapping tenant [`Dek`]s under a remote or simulated KEK.
#[async_trait]
pub trait KeyProvider: Send + Sync {
    fn provider_name(&self) -> &'static str;

    async fn wrap(&self, kek_ref: &KekRef, dek: &Dek) -> Result<WrappedDek, CryptoError>;

    async fn unwrap(&self, kek_ref: &KekRef, wrapped: &WrappedDek) -> Result<Dek, CryptoError>;

    async fn rewrap(
        &self,
        kek_ref: &KekRef,
        wrapped: &WrappedDek,
    ) -> Result<WrappedDek, CryptoError> {
        let dek = self.unwrap(kek_ref, wrapped).await?;
        self.wrap(kek_ref, &dek).await
    }
}
