//! XChaCha20-Poly1305 envelope framing, canonical domain-separated AAD, and HKDF-SHA256 subkeys.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use super::{CryptoError, Dek, DerivedKey, KeyVersion, random_bytes};

pub const MAGIC: &[u8; 4] = b"BENC";
pub const FORMAT_VERSION: u8 = 1;
pub const CIPHER_XCHACHA20_POLY1305: u8 = 1;
pub const NONCE_LEN: usize = 24;
pub const TAG_LEN: usize = 16;
pub const HEADER_LEN: usize = 4 + 1 + 1 + 4 + NONCE_LEN;
pub const MIN_CIPHERTEXT_LEN: usize = HEADER_LEN + TAG_LEN;

const HKDF_INFO_PREFIX: &[u8] = b"bedrock-hkdf-v1\0";

/// Length-prefixed, domain-separated associated data bound into every AEAD envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aad(Vec<u8>);

impl Aad {
    pub fn actor_page(actor_id: &str, page_no: u32, key_version: KeyVersion) -> Self {
        encode_aad(
            b"actor_page",
            &[
                actor_id.as_bytes(),
                &page_no.to_be_bytes(),
                &key_version.get().to_be_bytes(),
            ],
        )
    }

    pub fn actor_meta(actor_id: &str, meta_key: &[u8], key_version: KeyVersion) -> Self {
        encode_aad(
            b"actor_meta",
            &[
                actor_id.as_bytes(),
                meta_key,
                &key_version.get().to_be_bytes(),
            ],
        )
    }

    pub fn kv_value(namespace_id: &str, key: &[u8], key_version: KeyVersion) -> Self {
        encode_aad(
            b"kv_value",
            &[
                namespace_id.as_bytes(),
                key,
                &key_version.get().to_be_bytes(),
            ],
        )
    }

    pub fn worker_secret(
        tenant_id: &str,
        worker_id: &str,
        version: u64,
        home_region: &str,
        pinned: bool,
    ) -> Self {
        encode_aad(
            b"worker_secret",
            &[
                tenant_id.as_bytes(),
                worker_id.as_bytes(),
                &version.to_be_bytes(),
                home_region.as_bytes(),
                &[u8::from(pinned)],
            ],
        )
    }

    pub fn analytics_wal(
        tenant_id: &str,
        dataset_id: &str,
        source_id: &str,
        epoch: u64,
        seq: u64,
        key_version: KeyVersion,
    ) -> Self {
        encode_aad(
            b"analytics_wal",
            &[
                tenant_id.as_bytes(),
                dataset_id.as_bytes(),
                source_id.as_bytes(),
                &epoch.to_be_bytes(),
                &seq.to_be_bytes(),
                &key_version.get().to_be_bytes(),
            ],
        )
    }

    pub fn analytics_catalog(
        tenant_id: &str,
        dataset_id: &str,
        object_kind: &str,
        object_id: &str,
        key_version: KeyVersion,
    ) -> Self {
        encode_aad(
            b"analytics_catalog",
            &[
                tenant_id.as_bytes(),
                dataset_id.as_bytes(),
                object_kind.as_bytes(),
                object_id.as_bytes(),
                &key_version.get().to_be_bytes(),
            ],
        )
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

pub(crate) fn append_len_prefixed(buf: &mut Vec<u8>, field: &[u8]) {
    let len = u32::try_from(field.len()).expect("length-prefixed field exceeds u32::MAX");
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(field);
}

fn encode_aad(domain: &[u8], fields: &[&[u8]]) -> Aad {
    let capacity = 4 + domain.len() + fields.iter().map(|field| 4 + field.len()).sum::<usize>();
    let mut buf = Vec::with_capacity(capacity);
    append_len_prefixed(&mut buf, domain);
    for field in fields {
        append_len_prefixed(&mut buf, field);
    }
    Aad(buf)
}

fn parse_header(ciphertext: &[u8]) -> Result<KeyVersion, CryptoError> {
    if ciphertext.len() < MIN_CIPHERTEXT_LEN {
        return Err(CryptoError::Corruption(format!(
            "ciphertext too short: {} bytes (minimum {MIN_CIPHERTEXT_LEN})",
            ciphertext.len()
        )));
    }
    if &ciphertext[0..4] != MAGIC {
        return Err(CryptoError::Corruption("invalid envelope magic".into()));
    }
    if ciphertext[4] != FORMAT_VERSION {
        return Err(CryptoError::Corruption(format!(
            "unsupported envelope format version {}",
            ciphertext[4]
        )));
    }
    if ciphertext[5] != CIPHER_XCHACHA20_POLY1305 {
        return Err(CryptoError::Corruption(format!(
            "unsupported envelope cipher id {}",
            ciphertext[5]
        )));
    }
    let version = u32::from_be_bytes(
        ciphertext[6..10]
            .try_into()
            .expect("header slice is 4 bytes"),
    );
    KeyVersion::new(version)
        .map_err(|_| CryptoError::Corruption("envelope key version must be >= 1".into()))
}

fn authenticated_aad(header: &[u8], aad: &Aad) -> Vec<u8> {
    let mut full = Vec::with_capacity(HEADER_LEN + aad.0.len());
    full.extend_from_slice(header);
    full.extend_from_slice(&aad.0);
    full
}

/// Encrypts `plaintext` with a fresh 192-bit nonce, returning the framed envelope.
pub fn encrypt(
    key: &DerivedKey,
    key_version: KeyVersion,
    aad: &Aad,
    plaintext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let nonce = random_bytes::<NONCE_LEN>();
    let mut out = Vec::with_capacity(HEADER_LEN + plaintext.len() + TAG_LEN);
    out.extend_from_slice(MAGIC);
    out.push(FORMAT_VERSION);
    out.push(CIPHER_XCHACHA20_POLY1305);
    out.extend_from_slice(&key_version.get().to_be_bytes());
    out.extend_from_slice(&nonce);

    // Bind the fixed-size header into Poly1305 so tampering with any header field fails
    // verification even when `expected_version` is `None` and the caller's AAD omits it.
    let full_aad = authenticated_aad(&out[..HEADER_LEN], aad);
    let cipher = XChaCha20Poly1305::new(key.as_bytes().into());
    let sealed = cipher
        .encrypt(
            XNonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad: &full_aad,
            },
        )
        .map_err(|_| CryptoError::InvalidInput("AEAD encryption failed".into()))?;
    out.extend_from_slice(&sealed);
    Ok(out)
}

/// Validates and decrypts a framed envelope, returning its header [`KeyVersion`] and zeroized plaintext.
pub fn decrypt(
    key: &DerivedKey,
    expected_version: Option<KeyVersion>,
    aad: &Aad,
    ciphertext: &[u8],
) -> Result<(KeyVersion, Zeroizing<Vec<u8>>), CryptoError> {
    let version = parse_header(ciphertext)?;
    if let Some(expected) = expected_version
        && version != expected
    {
        return Err(CryptoError::Corruption(format!(
            "envelope key version {} does not match expected {}",
            version.get(),
            expected.get()
        )));
    }

    let full_aad = authenticated_aad(&ciphertext[..HEADER_LEN], aad);
    let nonce = XNonce::from_slice(&ciphertext[10..HEADER_LEN]);
    let cipher = XChaCha20Poly1305::new(key.as_bytes().into());
    let plaintext = cipher
        .decrypt(
            nonce,
            Payload {
                msg: &ciphertext[HEADER_LEN..],
                aad: &full_aad,
            },
        )
        .map_err(|_| CryptoError::Corruption("AEAD authentication failed".into()))?;
    Ok((version, Zeroizing::new(plaintext)))
}

/// Validates the envelope header and length and returns its [`KeyVersion`] without decrypting.
pub fn key_version(ciphertext: &[u8]) -> Result<KeyVersion, CryptoError> {
    parse_header(ciphertext)
}

/// Validates the envelope header and length and returns its [`KeyVersion`] without decrypting.
pub fn peek_key_version(ciphertext: &[u8]) -> Result<KeyVersion, CryptoError> {
    parse_header(ciphertext)
}

/// Derives a domain- and scope-separated 256-bit subkey via HKDF-SHA256.
pub fn derive_subkey(dek: &Dek, domain: &str, scope_id: &str) -> DerivedKey {
    let mut info =
        Vec::with_capacity(HKDF_INFO_PREFIX.len() + 4 + domain.len() + 4 + scope_id.len());
    info.extend_from_slice(HKDF_INFO_PREFIX);
    append_len_prefixed(&mut info, domain.as_bytes());
    append_len_prefixed(&mut info, scope_id.as_bytes());

    let hk = Hkdf::<Sha256>::new(None, dek.as_bytes());
    let mut derived = DerivedKey([0u8; 32]);
    hk.expand(&info, &mut derived.0)
        .expect("32-byte HKDF-SHA256 output is within max length");
    derived
}
