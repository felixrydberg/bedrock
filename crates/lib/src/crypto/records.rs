//! Quicksilver `infrastructure` protobuf records and key-path validation for regional tenant keys (#231 / E-02).

use prost::Message;

use super::{CryptoError, KekRef, KeyState, KeyVersion};

/// Quicksilver namespace storing regional tenant encryption key records.
pub const INFRASTRUCTURE_NAMESPACE: &str = "infrastructure";

/// Validates one key-path segment (`tenant_id` or `region`): non-empty and free of `/`, `\0`,
/// whitespace, and control characters.
pub fn validate_segment(label: &str, value: &str) -> Result<(), CryptoError> {
    if value.is_empty() {
        return Err(CryptoError::InvalidInput(format!(
            "{label} must not be empty"
        )));
    }
    if value.contains('/')
        || value.contains('\0')
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(CryptoError::InvalidInput(format!(
            "{label} contains invalid characters"
        )));
    }
    Ok(())
}

/// Returns the Quicksilver `infrastructure` key path `tenants/{tenant_id}/keys/{region}`.
pub fn tenant_key_path(tenant_id: &str, region: &str) -> Result<String, CryptoError> {
    validate_segment("tenant_id", tenant_id)?;
    validate_segment("region", region)?;
    Ok(format!("tenants/{tenant_id}/keys/{region}"))
}

/// Persisted lifecycle state of a [`TenantKeyRecord`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum RecordState {
    Active = 1,
    Revoked = 2,
}

impl From<KeyState> for RecordState {
    fn from(state: KeyState) -> Self {
        match state {
            KeyState::Active => Self::Active,
            KeyState::Revoked => Self::Revoked,
        }
    }
}

impl From<RecordState> for KeyState {
    fn from(state: RecordState) -> Self {
        match state {
            RecordState::Active => Self::Active,
            RecordState::Revoked => Self::Revoked,
        }
    }
}

/// One wrapped DEK version entry inside a [`TenantKeyRecord`]. Never holds plaintext key material.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct KeyVersionEntry {
    #[prost(uint32, tag = "1")]
    pub key_version: u32,
    #[prost(string, tag = "2")]
    pub kek_ref: String,
    #[prost(bytes = "vec", tag = "3")]
    pub wrapped_dek: Vec<u8>,
    #[prost(uint64, tag = "4")]
    pub created_at_ms: u64,
}

/// Regional tenant key record stored in `quicksilver/infrastructure` at `tenants/{tenant_id}/keys/{region}`.
///
/// Never stores a plaintext DEK.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct TenantKeyRecord {
    #[prost(string, tag = "1")]
    pub tenant_id: String,
    #[prost(string, tag = "2")]
    pub region: String,
    #[prost(uint32, tag = "3")]
    pub active_version: u32,
    #[prost(enumeration = "RecordState", tag = "4")]
    pub state: i32,
    #[prost(message, repeated, tag = "5")]
    pub versions: Vec<KeyVersionEntry>,
    #[prost(uint64, tag = "6")]
    pub updated_at_ms: u64,
}

impl TenantKeyRecord {
    /// Validates structural and lifecycle invariants of this record.
    pub fn validate(&self) -> Result<(), CryptoError> {
        validate_segment("tenant_id", &self.tenant_id)?;
        validate_segment("region", &self.region)?;
        let state = self.key_state()?;
        if self.active_version == 0 {
            return Err(CryptoError::InvalidInput(
                "active_version must be >= 1".into(),
            ));
        }
        if self.versions.is_empty() {
            return Err(CryptoError::InvalidInput(
                "versions must not be empty".into(),
            ));
        }
        let mut prev_version = 0u32;
        let mut found_active = false;
        for entry in &self.versions {
            if entry.key_version == 0 {
                return Err(CryptoError::InvalidInput(
                    "entry key_version must be >= 1".into(),
                ));
            }
            if entry.key_version <= prev_version {
                return Err(CryptoError::InvalidInput(
                    "versions must be strictly increasing and unique".into(),
                ));
            }
            prev_version = entry.key_version;
            if entry.key_version == self.active_version {
                found_active = true;
            }
            KekRef::new(&entry.kek_ref)?;
            if state == KeyState::Active && entry.wrapped_dek.is_empty() {
                return Err(CryptoError::InvalidInput(
                    "active key version must have non-empty wrapped_dek".into(),
                ));
            }
        }
        if !found_active {
            return Err(CryptoError::InvalidInput(
                "active_version must exist in versions".into(),
            ));
        }
        Ok(())
    }

    /// Returns the decoded [`KeyState`], rejecting unknown protobuf enum values.
    pub fn key_state(&self) -> Result<KeyState, CryptoError> {
        RecordState::try_from(self.state)
            .map(KeyState::from)
            .map_err(|_| {
                CryptoError::Corruption(format!("unknown tenant key state {}", self.state))
            })
    }

    /// Returns the [`KeyVersionEntry`] matching `active_version`.
    pub fn active_entry(&self) -> Result<&KeyVersionEntry, CryptoError> {
        let active = KeyVersion::new(self.active_version)?;
        self.entry(active).ok_or_else(|| {
            CryptoError::Corruption(format!(
                "active_version {} missing from versions",
                self.active_version
            ))
        })
    }

    /// Returns the [`KeyVersionEntry`] for `version`, if present.
    pub fn entry(&self, version: KeyVersion) -> Option<&KeyVersionEntry> {
        self.versions
            .iter()
            .find(|entry| entry.key_version == version.get())
    }

    /// Serializes the record to protobuf bytes.
    pub fn encode_record(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    /// Decodes and validates a stored protobuf [`TenantKeyRecord`].
    pub fn decode_record(bytes: &[u8]) -> Result<Self, CryptoError> {
        let record = Self::decode(bytes)
            .map_err(|err| CryptoError::Corruption(format!("invalid tenant key record: {err}")))?;
        record.validate().map_err(|err| match err {
            CryptoError::Corruption(_) => err,
            other => CryptoError::Corruption(other.to_string()),
        })?;
        Ok(record)
    }
}
