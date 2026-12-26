//! Per-region OpenBao Transit [`KeyProvider`] adapter and pure protocol helpers (#231 / E-03).

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use super::{CryptoError, Dek, KekRef, WrappedDek};

/// Connection and authentication settings for one regional OpenBao Transit cluster.
#[derive(Clone)]
pub struct OpenBaoTransitConfig {
    pub region: String,
    pub addr: String,
    pub mount: String,
    pub token: Option<Zeroizing<String>>,
    pub token_file: Option<PathBuf>,
    pub tls_ca_pem: Option<Vec<u8>>,
    pub tls_client_cert_pem: Option<Vec<u8>>,
    pub tls_client_key_pem: Option<Zeroizing<Vec<u8>>>,
    pub tls_ca_file: Option<PathBuf>,
    pub tls_client_cert_file: Option<PathBuf>,
    pub tls_client_key_file: Option<PathBuf>,
    pub timeout: Duration,
}

impl fmt::Debug for OpenBaoTransitConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenBaoTransitConfig")
            .field("region", &self.region)
            .field("addr", &self.addr)
            .field("mount", &self.mount)
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("token_file", &self.token_file)
            .field(
                "tls_ca_pem",
                &self
                    .tls_ca_pem
                    .as_ref()
                    .map(|b| format!("[{} bytes]", b.len())),
            )
            .field(
                "tls_client_cert_pem",
                &self
                    .tls_client_cert_pem
                    .as_ref()
                    .map(|b| format!("[{} bytes]", b.len())),
            )
            .field(
                "tls_client_key_pem",
                &self.tls_client_key_pem.as_ref().map(|_| "[REDACTED]"),
            )
            .field("tls_ca_file", &self.tls_ca_file)
            .field("tls_client_cert_file", &self.tls_client_cert_file)
            .field("tls_client_key_file", &self.tls_client_key_file)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// Parsed OpenBao Transit key reference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenBaoKeyRef {
    pub region: String,
    pub mount: String,
    pub key_name: String,
}

/// Validates `openbao://{region}/{mount}/{key_name}` (also accepting `/keys/{key_name}`),
/// rejecting empty segments, dot segments, query/fragment characters, and region mismatches.
pub fn parse_openbao_kek_ref(
    kek_ref: &KekRef,
    expected_region: &str,
) -> Result<OpenBaoKeyRef, CryptoError> {
    if expected_region.is_empty() {
        return Err(CryptoError::InvalidInput(
            "expected region must not be empty".into(),
        ));
    }
    let raw = kek_ref.as_str();
    let rest = raw.strip_prefix("openbao://").ok_or_else(|| {
        CryptoError::InvalidInput("openbao KEK ref must start with openbao://".into())
    })?;
    if rest.contains(['?', '#', '\\', '%']) || rest.chars().any(char::is_whitespace) {
        return Err(CryptoError::InvalidInput(
            "openbao KEK ref contains forbidden URL characters".into(),
        ));
    }
    let segments: Vec<&str> = rest.split('/').collect();
    if segments
        .iter()
        .any(|seg| seg.is_empty() || *seg == "." || *seg == "..")
    {
        return Err(CryptoError::InvalidInput(
            "openbao KEK ref must not contain empty or dot segments".into(),
        ));
    }
    let region = segments[0];
    if region != expected_region {
        return Err(CryptoError::RegionDenied {
            worker: raw.to_owned(),
            region: expected_region.to_owned(),
        });
    }
    let (mount, key_name) = match segments.as_slice() {
        [_, mount, key_name] => (*mount, *key_name),
        [_, mount, "keys", key_name] => (*mount, *key_name),
        _ => {
            return Err(CryptoError::InvalidInput(
                "openbao KEK ref must have format openbao://{region}/{mount}/{key_name}".into(),
            ));
        }
    };
    Ok(OpenBaoKeyRef {
        region: region.to_owned(),
        mount: mount.to_owned(),
        key_name: key_name.to_owned(),
    })
}

/// Encodes a Transit `encrypt` request body (`{"plaintext":"<base64>"}`), zeroizing plaintext buffers on drop.
pub fn encode_encrypt_body(dek: &Dek) -> Zeroizing<String> {
    const PREFIX: &str = "{\"plaintext\":\"";
    const SUFFIX: &str = "\"}";
    let mut b64 = Zeroizing::new(String::with_capacity(44));
    STANDARD.encode_string(dek.as_bytes(), &mut b64);
    let mut out = Zeroizing::new(String::with_capacity(
        PREFIX.len() + b64.len() + SUFFIX.len(),
    ));
    out.push_str(PREFIX);
    out.push_str(b64.as_str());
    out.push_str(SUFFIX);
    out
}

#[derive(Serialize)]
struct CiphertextRequest<'a> {
    ciphertext: &'a str,
}

/// Encodes a Transit `decrypt` request body (`{"ciphertext":"..."}`), rejecting non-UTF-8 ciphertexts.
pub fn encode_decrypt_body(wrapped: &WrappedDek) -> Result<String, CryptoError> {
    let ciphertext = std::str::from_utf8(wrapped.as_bytes())
        .map_err(|_| CryptoError::Corruption("openbao wrapped DEK is not valid UTF-8".into()))?;
    Ok(serde_json::to_string(&CiphertextRequest { ciphertext })
        .expect("serializing a single string field cannot fail"))
}

/// Encodes a Transit `rewrap` request body (`{"ciphertext":"..."}`), rejecting non-UTF-8 ciphertexts.
pub fn encode_rewrap_body(wrapped: &WrappedDek) -> Result<String, CryptoError> {
    encode_decrypt_body(wrapped)
}

#[derive(Deserialize)]
struct CiphertextResponse {
    data: CiphertextData,
}

#[derive(Deserialize)]
struct CiphertextData {
    ciphertext: String,
}

fn is_valid_vault_ciphertext(ciphertext: &str) -> bool {
    let Some(rest) = ciphertext.strip_prefix("vault:v") else {
        return false;
    };
    let Some((version, payload)) = rest.split_once(':') else {
        return false;
    };
    !version.is_empty() && version.bytes().all(|b| b.is_ascii_digit()) && !payload.is_empty()
}

/// Decodes a Transit `encrypt` or `rewrap` response and validates the `vault:v{n}:...` prefix.
pub fn decode_ciphertext_response(body: &[u8]) -> Result<WrappedDek, CryptoError> {
    let parsed: CiphertextResponse = serde_json::from_slice(body)
        .map_err(|_| CryptoError::Corruption("invalid openbao ciphertext JSON response".into()))?;
    if !is_valid_vault_ciphertext(&parsed.data.ciphertext) {
        return Err(CryptoError::Corruption(
            "openbao response ciphertext missing valid vault:v prefix".into(),
        ));
    }
    WrappedDek::new(parsed.data.ciphertext.into_bytes())
}

#[derive(Deserialize)]
struct PlaintextResponse {
    data: PlaintextData,
}

#[derive(Deserialize)]
struct PlaintextData {
    plaintext: String,
}

impl Drop for PlaintextData {
    fn drop(&mut self) {
        self.plaintext.zeroize();
    }
}

/// Decodes a Transit `decrypt` response into a 32-byte [`Dek`], zeroizing intermediate buffers.
pub fn decode_plaintext_response(body: &[u8]) -> Result<Dek, CryptoError> {
    let parsed: PlaintextResponse = serde_json::from_slice(body)
        .map_err(|_| CryptoError::Corruption("invalid openbao plaintext JSON response".into()))?;
    let mut decoded = Zeroizing::new(Vec::with_capacity(32));
    STANDARD
        .decode_vec(parsed.data.plaintext.as_bytes(), &mut decoded)
        .map_err(|_| CryptoError::Corruption("openbao plaintext is not valid base64".into()))?;
    if decoded.len() != 32 {
        return Err(CryptoError::Corruption(format!(
            "openbao plaintext DEK must be 32 bytes, got {}",
            decoded.len()
        )));
    }
    let mut raw = [0u8; 32];
    raw.copy_from_slice(&decoded);
    let dek = Dek::from_bytes(raw);
    raw.zeroize();
    Ok(dek)
}

#[derive(Deserialize)]
struct OpenBaoErrorBody {
    #[serde(default)]
    errors: Vec<String>,
}

fn summarize_error_body(body: &str) -> String {
    let raw = if let Ok(parsed) = serde_json::from_str::<OpenBaoErrorBody>(body)
        && !parsed.errors.is_empty()
    {
        parsed.errors.join("; ")
    } else {
        body.to_owned()
    };
    let sanitized: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(200)
        .collect();
    sanitized.trim().to_owned()
}

/// Maps an OpenBao HTTP status and response body onto a [`CryptoError`].
pub fn map_openbao_status(status: u16, body: &str) -> CryptoError {
    let summary = summarize_error_body(body);
    let lower = summary.to_ascii_lowercase();
    match status {
        403 => CryptoError::Revoked {
            tenant: "openbao".into(),
            region: "unknown".into(),
        },
        404 => CryptoError::NotFound(format!("openbao key not found: {summary}")),
        400 if lower.contains("encryption key not found") => {
            CryptoError::NotFound(format!("openbao key not found: {summary}"))
        }
        400 if lower.contains("invalid ciphertext")
            || lower.contains("unable to decrypt")
            || lower.contains("bad ciphertext")
            || lower.contains("ciphertext or signature was invalid")
            || lower.contains("message authentication failed") =>
        {
            CryptoError::Corruption(format!("openbao rejected ciphertext: {summary}"))
        }
        429 | 472 | 473 | 500..=599 => {
            CryptoError::Unavailable(format!("openbao returned HTTP {status}: {summary}"))
        }
        400..=499 => {
            CryptoError::InvalidInput(format!("openbao returned HTTP {status}: {summary}"))
        }
        _ => CryptoError::Unavailable(format!("openbao returned HTTP {status}: {summary}")),
    }
}

#[cfg(not(madsim))]
mod client {
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use axum::body::Bytes;
    use reqwest::header::{CONTENT_TYPE, HeaderValue};
    use zeroize::Zeroizing;

    use super::{
        OpenBaoKeyRef, OpenBaoTransitConfig, decode_ciphertext_response, decode_plaintext_response,
        encode_decrypt_body, encode_encrypt_body, encode_rewrap_body, map_openbao_status,
        parse_openbao_kek_ref,
    };
    use crate::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};

    const VAULT_TOKEN_HEADER: &str = "x-vault-token";
    const MAX_RESPONSE_BYTES: usize = 64 * 1024;
    /// How often configured TLS files are checked for renewals.
    const TLS_RELOAD_INTERVAL: Duration = Duration::from_secs(10);

    struct ZeroizingPayload(Zeroizing<String>);

    impl AsRef<[u8]> for ZeroizingPayload {
        fn as_ref(&self) -> &[u8] {
            self.0.as_bytes()
        }
    }

    fn is_valid_segment(s: &str) -> bool {
        !s.is_empty()
            && s != "."
            && s != ".."
            && !s.contains(['/', '?', '#', '\\', '%'])
            && !s.chars().any(|c| c.is_whitespace() || c.is_control())
    }

    #[derive(Clone)]
    struct TlsFiles {
        ca: Option<PathBuf>,
        cert: Option<PathBuf>,
        key: Option<PathBuf>,
    }

    type TlsSnapshot = (Option<Vec<u8>>, Option<Vec<u8>>, Option<Zeroizing<Vec<u8>>>);

    struct HttpClientState {
        client: Arc<reqwest::Client>,
        snapshot: TlsSnapshot,
        last_checked: tokio::time::Instant,
        ca_fallback: Option<Vec<u8>>,
        cert_fallback: Option<Vec<u8>>,
        key_fallback: Option<Zeroizing<Vec<u8>>>,
    }

    #[allow(clippy::disallowed_methods)]
    fn read_tls_file(path: &Path, label: &str) -> Result<Vec<u8>, CryptoError> {
        std::fs::read(path).map_err(|err| {
            CryptoError::InvalidInput(format!("reading openbao {label} {}: {err}", path.display()))
        })
    }

    #[allow(clippy::disallowed_methods)]
    fn read_tls_snapshot(files: &TlsFiles) -> Result<TlsSnapshot, CryptoError> {
        let ca = match &files.ca {
            Some(path) => Some(read_tls_file(path, "tls_ca_file")?),
            None => None,
        };
        let cert = match &files.cert {
            Some(path) => Some(read_tls_file(path, "tls_client_cert_file")?),
            None => None,
        };
        let key = match &files.key {
            Some(path) => Some(Zeroizing::new(read_tls_file(path, "tls_client_key_file")?)),
            None => None,
        };
        Ok((ca, cert, key))
    }

    fn build_http_client(
        timeout: Duration,
        ca_pem: Option<&[u8]>,
        cert_pem: Option<&[u8]>,
        key_pem: Option<&[u8]>,
    ) -> Result<reqwest::Client, CryptoError> {
        let mut builder = reqwest::Client::builder()
            .tls_backend_rustls()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout);
        if let Some(ca_pem) = ca_pem {
            let certs = reqwest::Certificate::from_pem_bundle(ca_pem).map_err(|_| {
                CryptoError::InvalidInput("invalid openbao TLS CA PEM bundle".into())
            })?;
            if certs.is_empty() {
                return Err(CryptoError::InvalidInput(
                    "openbao TLS CA PEM bundle is empty".into(),
                ));
            }
            builder = builder.tls_certs_only(certs);
        }
        match (cert_pem, key_pem) {
            (Some(cert_pem), Some(key_pem)) => {
                let mut combined =
                    Zeroizing::new(Vec::with_capacity(cert_pem.len() + key_pem.len() + 1));
                combined.extend_from_slice(cert_pem);
                if !cert_pem.ends_with(b"\n") {
                    combined.push(b'\n');
                }
                combined.extend_from_slice(key_pem);
                let identity = reqwest::Identity::from_pem(&combined).map_err(|_| {
                    CryptoError::InvalidInput("invalid openbao mTLS client identity".into())
                })?;
                builder = builder.identity(identity);
            }
            (None, None) => {}
            _ => {
                return Err(CryptoError::InvalidInput(
                    "openbao TLS client cert and key must both be set".into(),
                ));
            }
        }
        builder
            .build()
            .map_err(|_| CryptoError::InvalidInput("failed to build openbao HTTP client".into()))
    }

    /// Native HTTP/mTLS client for one regional OpenBao Transit engine.
    pub struct OpenBaoTransit {
        region: String,
        mount: String,
        addr: String,
        token: Option<Zeroizing<String>>,
        token_file: Option<PathBuf>,
        timeout: Duration,
        tls_files: Option<TlsFiles>,
        http: Mutex<HttpClientState>,
    }

    impl OpenBaoTransit {
        pub fn new(config: OpenBaoTransitConfig) -> Result<Self, CryptoError> {
            Self::new_inner(config, false)
        }

        /// Test-only constructor permitting plaintext `http://` mock endpoints.
        #[cfg(any(test, feature = "test-support"))]
        pub fn new_insecure_for_tests(config: OpenBaoTransitConfig) -> Result<Self, CryptoError> {
            Self::new_inner(config, true)
        }

        fn new_inner(config: OpenBaoTransitConfig, allow_http: bool) -> Result<Self, CryptoError> {
            let OpenBaoTransitConfig {
                region,
                addr,
                mount,
                token,
                token_file,
                tls_ca_pem,
                tls_client_cert_pem,
                tls_client_key_pem,
                tls_ca_file,
                tls_client_cert_file,
                tls_client_key_file,
                timeout,
            } = config;
            if !is_valid_segment(&region) {
                return Err(CryptoError::InvalidInput(
                    "openbao region must be a valid single path segment".into(),
                ));
            }
            if !is_valid_segment(&mount) {
                return Err(CryptoError::InvalidInput(
                    "openbao mount must be a valid single path segment".into(),
                ));
            }
            if timeout.is_zero() {
                return Err(CryptoError::InvalidInput(
                    "openbao timeout must be positive".into(),
                ));
            }
            if let Some(tok) = &token
                && tok.trim().is_empty()
            {
                return Err(CryptoError::InvalidInput(
                    "openbao token must not be empty or whitespace".into(),
                ));
            }
            if tls_ca_pem.is_some() && tls_ca_file.is_some() {
                return Err(CryptoError::InvalidInput(
                    "set only one of openbao tls_ca_pem or tls_ca_file".into(),
                ));
            }
            if tls_client_cert_pem.is_some() && tls_client_cert_file.is_some() {
                return Err(CryptoError::InvalidInput(
                    "set only one of openbao tls_client_cert_pem or tls_client_cert_file".into(),
                ));
            }
            if tls_client_key_pem.is_some() && tls_client_key_file.is_some() {
                return Err(CryptoError::InvalidInput(
                    "set only one of openbao tls_client_key_pem or tls_client_key_file".into(),
                ));
            }
            let has_cert = tls_client_cert_pem.is_some() || tls_client_cert_file.is_some();
            let has_key = tls_client_key_pem.is_some() || tls_client_key_file.is_some();
            if has_cert != has_key {
                return Err(CryptoError::InvalidInput(
                    "openbao TLS client cert and key must both be set".into(),
                ));
            }
            if addr.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err(CryptoError::InvalidInput(
                    "openbao addr must not contain whitespace or control characters".into(),
                ));
            }
            let parsed_addr = reqwest::Url::parse(&addr)
                .map_err(|_| CryptoError::InvalidInput("invalid openbao addr URL".into()))?;
            let allowed_scheme =
                parsed_addr.scheme() == "https" || (allow_http && parsed_addr.scheme() == "http");
            if !allowed_scheme {
                let msg = if allow_http {
                    "openbao addr must start with https:// or http://"
                } else {
                    "openbao addr must start with https://"
                };
                return Err(CryptoError::InvalidInput(msg.into()));
            }
            if parsed_addr.host_str().is_none_or(str::is_empty) {
                return Err(CryptoError::InvalidInput(
                    "openbao addr must include a host".into(),
                ));
            }
            if !parsed_addr.username().is_empty()
                || parsed_addr.password().is_some()
                || parsed_addr.query().is_some()
                || parsed_addr.fragment().is_some()
            {
                return Err(CryptoError::InvalidInput(
                    "openbao addr must not contain credentials, query, or fragment".into(),
                ));
            }
            let addr = parsed_addr.as_str().trim_end_matches('/').to_owned();
            let tls_files = if tls_ca_file.is_some()
                || tls_client_cert_file.is_some()
                || tls_client_key_file.is_some()
            {
                Some(TlsFiles {
                    ca: tls_ca_file,
                    cert: tls_client_cert_file,
                    key: tls_client_key_file,
                })
            } else {
                None
            };
            let snapshot = match &tls_files {
                Some(files) => read_tls_snapshot(files)?,
                None => (None, None, None),
            };
            let ca = snapshot.0.as_deref().or(tls_ca_pem.as_deref());
            let cert = snapshot.1.as_deref().or(tls_client_cert_pem.as_deref());
            let key = snapshot
                .2
                .as_deref()
                .map(Vec::as_slice)
                .or_else(|| tls_client_key_pem.as_deref().map(Vec::as_slice));
            let http = build_http_client(timeout, ca, cert, key)?;
            Ok(Self {
                region,
                mount,
                addr,
                token,
                token_file,
                timeout,
                tls_files,
                http: Mutex::new(HttpClientState {
                    client: Arc::new(http),
                    snapshot,
                    last_checked: crate::monotonic_now(),
                    ca_fallback: tls_ca_pem,
                    cert_fallback: tls_client_cert_pem,
                    key_fallback: tls_client_key_pem,
                }),
            })
        }

        fn current_http(&self) -> Arc<reqwest::Client> {
            Arc::clone(&self.http.lock().unwrap().client)
        }

        async fn maybe_reload_tls(&self, force: bool) -> bool {
            let Some(files) = self.tls_files.clone() else {
                return false;
            };
            if !force && self.http.lock().unwrap().last_checked.elapsed() < TLS_RELOAD_INTERVAL {
                return false;
            }
            let read = crate::blocking(move || read_tls_snapshot(&files)).await;
            let new_snapshot = match read {
                Ok(Ok(snapshot)) => snapshot,
                Ok(Err(err)) => {
                    tracing::warn!(%err, "failed to read openbao TLS files; keeping previous certificate");
                    self.http.lock().unwrap().last_checked = crate::monotonic_now();
                    return false;
                }
                Err(_) => {
                    tracing::warn!(
                        "openbao TLS file read task failed; keeping previous certificate"
                    );
                    self.http.lock().unwrap().last_checked = crate::monotonic_now();
                    return false;
                }
            };
            let mut state = self.http.lock().unwrap();
            let now = crate::monotonic_now();
            let unchanged = state.snapshot.0 == new_snapshot.0
                && state.snapshot.1 == new_snapshot.1
                && state.snapshot.2.as_deref() == new_snapshot.2.as_deref();
            if unchanged {
                state.last_checked = now;
                return false;
            }
            let ca = new_snapshot.0.as_deref().or(state.ca_fallback.as_deref());
            let cert = new_snapshot.1.as_deref().or(state.cert_fallback.as_deref());
            let key = new_snapshot
                .2
                .as_deref()
                .map(Vec::as_slice)
                .or_else(|| state.key_fallback.as_deref().map(Vec::as_slice));
            match build_http_client(self.timeout, ca, cert, key) {
                Ok(client) => {
                    state.client = Arc::new(client);
                    state.snapshot = new_snapshot;
                    state.last_checked = now;
                    true
                }
                Err(err) => {
                    tracing::warn!(%err, "failed to reload openbao TLS identity; keeping previous certificate");
                    state.last_checked = now;
                    false
                }
            }
        }

        async fn read_token(&self) -> Result<Option<Zeroizing<String>>, CryptoError> {
            if let Some(path) = self.token_file.clone() {
                // Adapter code: reload the OpenBao token file on demand so rotation applies live.
                #[allow(clippy::disallowed_methods)]
                let raw =
                    crate::blocking(move || std::fs::read_to_string(path).map(Zeroizing::new))
                        .await
                        .map_err(|_| {
                            CryptoError::Unavailable("openbao token file read task failed".into())
                        })?
                        .map_err(|_| {
                            CryptoError::Unavailable("failed to read openbao token file".into())
                        })?;
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(CryptoError::InvalidInput(
                        "openbao token file is empty".into(),
                    ));
                }
                return Ok(Some(Zeroizing::new(trimmed.to_owned())));
            }
            Ok(self.token.clone())
        }

        async fn post_transit(
            &self,
            op: &str,
            key_ref: &OpenBaoKeyRef,
            body: Bytes,
        ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
            if key_ref.region != self.region {
                return Err(CryptoError::RegionDenied {
                    worker: format!(
                        "openbao://{}/{}/{}",
                        key_ref.region, key_ref.mount, key_ref.key_name
                    ),
                    region: self.region.clone(),
                });
            }
            if key_ref.mount != self.mount {
                return Err(CryptoError::InvalidInput(format!(
                    "openbao mount {} does not match configured mount {}",
                    key_ref.mount, self.mount
                )));
            }
            let url = format!(
                "{}/v1/{}/{}/{}",
                self.addr, key_ref.mount, op, key_ref.key_name
            );
            self.maybe_reload_tls(false).await;
            let token = self.read_token().await?;
            let token_header = match token {
                Some(token) => {
                    let mut val = HeaderValue::from_str(token.as_str()).map_err(|_| {
                        CryptoError::InvalidInput(
                            "openbao token contains invalid header bytes".into(),
                        )
                    })?;
                    val.set_sensitive(true);
                    Some(val)
                }
                None => None,
            };
            let mut attempt = 0;
            let mut response = loop {
                let http = self.current_http();
                let mut req = http
                    .post(&url)
                    .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                    .body(body.clone());
                if let Some(val) = &token_header {
                    req = req.header(VAULT_TOKEN_HEADER, val.clone());
                }
                match req.send().await {
                    Ok(response) => break response,
                    Err(_) if attempt == 0 && self.maybe_reload_tls(true).await => {
                        attempt += 1;
                    }
                    Err(err) => {
                        return Err(CryptoError::Unavailable(format!(
                            "openbao request failed: {err}"
                        )));
                    }
                }
            };
            let status = response.status();
            let initial_cap = response
                .content_length()
                .and_then(|n| usize::try_from(n).ok())
                .map_or(512, |n| n.min(MAX_RESPONSE_BYTES));
            let mut bytes = Zeroizing::new(Vec::with_capacity(initial_cap));
            while let Some(chunk) = response.chunk().await.map_err(|_| {
                CryptoError::Unavailable("failed to read openbao response body".into())
            })? {
                if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(bytes.len()) {
                    return Err(CryptoError::Unavailable(format!(
                        "openbao response body exceeded {MAX_RESPONSE_BYTES} bytes"
                    )));
                }
                bytes.extend_from_slice(&chunk);
                drop(chunk);
            }
            if !status.is_success() {
                let text = String::from_utf8_lossy(&bytes);
                let err = map_openbao_status(status.as_u16(), &text);
                return Err(match err {
                    CryptoError::Revoked { .. } => CryptoError::Revoked {
                        tenant: key_ref.key_name.clone(),
                        region: self.region.clone(),
                    },
                    other => other,
                });
            }
            Ok(bytes)
        }
    }

    #[async_trait]
    impl KeyProvider for OpenBaoTransit {
        fn provider_name(&self) -> &'static str {
            "openbao"
        }

        async fn wrap(&self, kek_ref: &KekRef, dek: &Dek) -> Result<WrappedDek, CryptoError> {
            let key_ref = parse_openbao_kek_ref(kek_ref, &self.region)?;
            let payload = Bytes::from_owner(ZeroizingPayload(encode_encrypt_body(dek)));
            let resp = self.post_transit("encrypt", &key_ref, payload).await?;
            decode_ciphertext_response(&resp)
        }

        async fn unwrap(&self, kek_ref: &KekRef, wrapped: &WrappedDek) -> Result<Dek, CryptoError> {
            let key_ref = parse_openbao_kek_ref(kek_ref, &self.region)?;
            let body = encode_decrypt_body(wrapped)?;
            let resp = self
                .post_transit("decrypt", &key_ref, Bytes::from(body))
                .await?;
            decode_plaintext_response(&resp)
        }

        async fn rewrap(
            &self,
            kek_ref: &KekRef,
            wrapped: &WrappedDek,
        ) -> Result<WrappedDek, CryptoError> {
            let key_ref = parse_openbao_kek_ref(kek_ref, &self.region)?;
            let body = encode_rewrap_body(wrapped)?;
            let resp = self
                .post_transit("rewrap", &key_ref, Bytes::from(body))
                .await?;
            decode_ciphertext_response(&resp)
        }
    }
}

#[cfg(not(madsim))]
pub use client::OpenBaoTransit;
