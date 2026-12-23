//! Deterministic in-memory [`KeyProvider`] for unit tests and madsim simulations.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use zeroize::{Zeroize, Zeroizing};

use super::aead::{NONCE_LEN, TAG_LEN, append_len_prefixed};
use super::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek, random_bytes};

const SIM_MAGIC: &[u8; 4] = b"SIMW";
const SIM_HEADER_LEN: usize = 4 + 4 + NONCE_LEN;
const SIM_WRAPPED_LEN: usize = SIM_HEADER_LEN + 32 + TAG_LEN;

struct KekRecord {
    current_version: u32,
    versions: BTreeMap<u32, [u8; 32]>,
    destroyed: bool,
}

impl KekRecord {
    fn new() -> Self {
        let mut versions = BTreeMap::new();
        versions.insert(1, random_bytes::<32>());
        Self {
            current_version: 1,
            versions,
            destroyed: false,
        }
    }

    fn destroyed() -> Self {
        Self {
            current_version: 0,
            versions: BTreeMap::new(),
            destroyed: true,
        }
    }
}

impl Drop for KekRecord {
    fn drop(&mut self) {
        for key in self.versions.values_mut() {
            key.zeroize();
        }
    }
}

#[derive(Default)]
struct SimState {
    unavailable: bool,
    latency: Duration,
    keks: BTreeMap<String, KekRecord>,
    wrap_count: u64,
    unwrap_count: u64,
    rewrap_count: u64,
}

/// Deterministic in-memory KMS/KEK simulator implementing [`KeyProvider`].
pub struct SimKeyProvider {
    provider_name: &'static str,
    expected_region: Option<String>,
    state: Mutex<SimState>,
}

impl Default for SimKeyProvider {
    fn default() -> Self {
        Self::new("sim")
    }
}

impl SimKeyProvider {
    pub fn new(provider_name: &'static str) -> Self {
        Self {
            provider_name,
            expected_region: None,
            state: Mutex::new(SimState::default()),
        }
    }

    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.expected_region = Some(region.into());
        self
    }

    pub fn set_unavailable(&self, unavailable: bool) {
        self.state.lock().unwrap().unavailable = unavailable;
    }

    pub fn set_latency(&self, latency: Duration) {
        self.state.lock().unwrap().latency = latency;
    }

    /// Rotates `kek_ref` to a new version while retaining older versions so existing ciphertexts
    /// remain decryptable until rewrapped or destroyed.
    pub fn rotate_kek(&self, kek_ref: &KekRef) -> u32 {
        let mut state = self.state.lock().unwrap();
        let record = state
            .keks
            .entry(kek_ref.as_str().to_owned())
            .or_insert_with(KekRecord::new);
        if record.destroyed {
            return record.current_version;
        }
        record.current_version += 1;
        record
            .versions
            .insert(record.current_version, random_bytes::<32>());
        record.current_version
    }

    /// Destroys `kek_ref` so future wrap, unwrap, and rewrap operations return [`CryptoError::Revoked`].
    pub fn destroy_kek(&self, kek_ref: &KekRef) {
        let mut state = self.state.lock().unwrap();
        if let Some(record) = state.keks.get_mut(kek_ref.as_str()) {
            record.destroyed = true;
            for key in record.versions.values_mut() {
                key.zeroize();
            }
            record.versions.clear();
        } else {
            state
                .keks
                .insert(kek_ref.as_str().to_owned(), KekRecord::destroyed());
        }
    }

    pub fn wrap_count(&self) -> u64 {
        self.state.lock().unwrap().wrap_count
    }

    pub fn unwrap_count(&self) -> u64 {
        self.state.lock().unwrap().unwrap_count
    }

    pub fn rewrap_count(&self) -> u64 {
        self.state.lock().unwrap().rewrap_count
    }

    pub fn reset_counts(&self) {
        let mut state = self.state.lock().unwrap();
        state.wrap_count = 0;
        state.unwrap_count = 0;
        state.rewrap_count = 0;
    }

    fn check_region(&self, kek_ref: &KekRef) -> Result<(), CryptoError> {
        let Some(expected) = self.expected_region.as_deref() else {
            return Ok(());
        };
        match extract_kek_region(kek_ref.as_str()) {
            Some(requested) if requested == expected => Ok(()),
            requested => Err(CryptoError::RegionDenied {
                worker: self.provider_name.to_owned(),
                region: requested.unwrap_or("unknown").to_owned(),
            }),
        }
    }

    fn revoked_error(&self, kek_ref: &KekRef) -> CryptoError {
        CryptoError::Revoked {
            tenant: kek_ref.as_str().to_owned(),
            region: self
                .expected_region
                .clone()
                .unwrap_or_else(|| self.provider_name.to_owned()),
        }
    }

    fn wrap_with_state(
        &self,
        state: &mut SimState,
        kek_ref: &KekRef,
        dek: &Dek,
    ) -> Result<WrappedDek, CryptoError> {
        let record = state
            .keks
            .entry(kek_ref.as_str().to_owned())
            .or_insert_with(KekRecord::new);
        if record.destroyed {
            return Err(self.revoked_error(kek_ref));
        }
        let kek_version = record.current_version;
        let kek_bytes = record
            .versions
            .get(&kek_version)
            .ok_or_else(|| self.revoked_error(kek_ref))?;
        let nonce = random_bytes::<NONCE_LEN>();
        let aad = wrap_aad(kek_ref, kek_version);
        let cipher = XChaCha20Poly1305::new(kek_bytes.into());
        let sealed = cipher
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: dek.as_bytes(),
                    aad: &aad,
                },
            )
            .map_err(|_| CryptoError::InvalidInput("sim wrap failed".into()))?;
        let mut out = Vec::with_capacity(SIM_WRAPPED_LEN);
        out.extend_from_slice(SIM_MAGIC);
        out.extend_from_slice(&kek_version.to_be_bytes());
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&sealed);
        WrappedDek::new(out)
    }

    fn unwrap_with_state(
        &self,
        state: &SimState,
        kek_ref: &KekRef,
        wrapped: &WrappedDek,
    ) -> Result<Dek, CryptoError> {
        let bytes = wrapped.as_bytes();
        if bytes.len() != SIM_WRAPPED_LEN || &bytes[0..4] != SIM_MAGIC {
            return Err(CryptoError::Corruption("invalid sim wrapped DEK".into()));
        }
        let kek_version = u32::from_be_bytes(bytes[4..8].try_into().expect("4-byte version slice"));
        let Some(record) = state.keks.get(kek_ref.as_str()) else {
            return Err(CryptoError::Corruption(
                "wrapped DEK does not match any known KEK".into(),
            ));
        };
        if record.destroyed {
            return Err(self.revoked_error(kek_ref));
        }
        let kek_bytes = record
            .versions
            .get(&kek_version)
            .ok_or_else(|| CryptoError::Corruption("unknown KEK version".into()))?;
        let aad = wrap_aad(kek_ref, kek_version);
        let cipher = XChaCha20Poly1305::new(kek_bytes.into());
        let plaintext = Zeroizing::new(
            cipher
                .decrypt(
                    XNonce::from_slice(&bytes[8..SIM_HEADER_LEN]),
                    Payload {
                        msg: &bytes[SIM_HEADER_LEN..],
                        aad: &aad,
                    },
                )
                .map_err(|_| {
                    CryptoError::Corruption("sim wrapped DEK authentication failed".into())
                })?,
        );
        let mut raw: [u8; 32] = plaintext
            .as_slice()
            .try_into()
            .map_err(|_| CryptoError::Corruption("sim unwrapped DEK length mismatch".into()))?;
        let dek = Dek::from_bytes(raw);
        raw.zeroize();
        Ok(dek)
    }

    async fn wait_and_check(&self, kek_ref: &KekRef) -> Result<(), CryptoError> {
        self.check_region(kek_ref)?;
        let (latency, unavailable) = {
            let state = self.state.lock().unwrap();
            (state.latency, state.unavailable)
        };
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }
        if unavailable {
            return Err(CryptoError::Unavailable(format!(
                "{} provider unavailable",
                self.provider_name
            )));
        }
        Ok(())
    }
}

fn extract_kek_region(raw: &str) -> Option<&str> {
    if let Some(rest) = raw
        .strip_prefix("sim://")
        .or_else(|| raw.strip_prefix("openbao://"))
    {
        rest.split_once('/')
            .map(|(region, _)| region)
            .filter(|region| !region.is_empty())
    } else if let Some(rest) = raw.strip_prefix("arn:aws:kms:") {
        rest.split_once(':')
            .map(|(region, _)| region)
            .filter(|region| !region.is_empty())
    } else {
        None
    }
}

fn wrap_aad(kek_ref: &KekRef, kek_version: u32) -> Vec<u8> {
    let mut aad = Vec::with_capacity(32 + kek_ref.as_str().len());
    append_len_prefixed(&mut aad, b"sim-wrap-v1");
    append_len_prefixed(&mut aad, kek_ref.as_str().as_bytes());
    append_len_prefixed(&mut aad, &kek_version.to_be_bytes());
    aad
}

#[async_trait]
impl KeyProvider for SimKeyProvider {
    fn provider_name(&self) -> &'static str {
        self.provider_name
    }

    async fn wrap(&self, kek_ref: &KekRef, dek: &Dek) -> Result<WrappedDek, CryptoError> {
        self.state.lock().unwrap().wrap_count += 1;
        self.wait_and_check(kek_ref).await?;
        let mut state = self.state.lock().unwrap();
        if state.unavailable {
            return Err(CryptoError::Unavailable(format!(
                "{} provider unavailable",
                self.provider_name
            )));
        }
        self.wrap_with_state(&mut state, kek_ref, dek)
    }

    async fn unwrap(&self, kek_ref: &KekRef, wrapped: &WrappedDek) -> Result<Dek, CryptoError> {
        self.state.lock().unwrap().unwrap_count += 1;
        self.wait_and_check(kek_ref).await?;
        let state = self.state.lock().unwrap();
        if state.unavailable {
            return Err(CryptoError::Unavailable(format!(
                "{} provider unavailable",
                self.provider_name
            )));
        }
        self.unwrap_with_state(&state, kek_ref, wrapped)
    }

    async fn rewrap(
        &self,
        kek_ref: &KekRef,
        wrapped: &WrappedDek,
    ) -> Result<WrappedDek, CryptoError> {
        self.state.lock().unwrap().rewrap_count += 1;
        self.wait_and_check(kek_ref).await?;
        let mut state = self.state.lock().unwrap();
        if state.unavailable {
            return Err(CryptoError::Unavailable(format!(
                "{} provider unavailable",
                self.provider_name
            )));
        }
        let dek = self.unwrap_with_state(&state, kek_ref, wrapped)?;
        self.wrap_with_state(&mut state, kek_ref, &dek)
    }
}
