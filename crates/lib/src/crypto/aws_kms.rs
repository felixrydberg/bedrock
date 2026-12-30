//! Customer BYOK AWS KMS [`KeyProvider`] adapter and pure SigV4/protocol helpers (#231 / E-03).

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

use super::{CryptoError, Dek, KekRef, WrappedDek};

type HmacSha256 = Hmac<Sha256>;

const KMS_CONTENT_TYPE: &str = "application/x-amz-json-1.1";

/// Credentials and endpoint settings for AWS KMS calls in one region.
#[derive(Clone)]
pub struct AwsKmsConfig {
    pub region: String,
    pub endpoint_override: Option<String>,
    pub access_key_id: Zeroizing<String>,
    pub secret_access_key: Zeroizing<String>,
    pub session_token: Option<Zeroizing<String>>,
    pub timeout: Duration,
}

impl fmt::Debug for AwsKmsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKmsConfig")
            .field("region", &self.region)
            .field("endpoint_override", &self.endpoint_override)
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &"[REDACTED]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// Parsed AWS KMS key or alias ARN.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AwsKmsArn {
    pub region: String,
    pub account_id: String,
    pub resource: String,
    pub raw: String,
}

/// Validates `arn:aws:kms:{region}:{account}:key/{key_id}` (or `:alias/{name}`),
/// rejecting region mismatches with [`CryptoError::RegionDenied`].
pub fn parse_kms_arn(kek_ref: &KekRef, expected_region: &str) -> Result<AwsKmsArn, CryptoError> {
    if expected_region.is_empty() {
        return Err(CryptoError::InvalidInput(
            "expected region must not be empty".into(),
        ));
    }
    let raw = kek_ref.as_str();
    let parts: Vec<&str> = raw.split(':').collect();
    if parts.len() != 6 || parts[0] != "arn" || parts[1] != "aws" || parts[2] != "kms" {
        return Err(CryptoError::InvalidInput(
            "AWS KMS KEK ref must have format arn:aws:kms:{region}:{account}:key/{key_id}".into(),
        ));
    }
    let region = parts[3];
    let account_id = parts[4];
    let resource = parts[5];
    if region.is_empty() || region.chars().any(char::is_whitespace) {
        return Err(CryptoError::InvalidInput(
            "AWS KMS ARN region must not be empty or contain whitespace".into(),
        ));
    }
    if region != expected_region {
        return Err(CryptoError::RegionDenied {
            worker: raw.to_owned(),
            region: expected_region.to_owned(),
        });
    }
    if account_id.len() != 12 || !account_id.bytes().all(|b| b.is_ascii_digit()) {
        return Err(CryptoError::InvalidInput(
            "AWS KMS ARN account ID must be 12 digits".into(),
        ));
    }
    let valid_resource = if let Some(key_id) = resource.strip_prefix("key/") {
        !key_id.is_empty() && !key_id.contains('/') && !key_id.chars().any(char::is_whitespace)
    } else if let Some(alias) = resource.strip_prefix("alias/") {
        !alias.is_empty() && !alias.contains("..") && !alias.chars().any(char::is_whitespace)
    } else {
        false
    };
    if !valid_resource {
        return Err(CryptoError::InvalidInput(
            "AWS KMS ARN resource must be key/{id} or alias/{name}".into(),
        ));
    }
    Ok(AwsKmsArn {
        region: region.to_owned(),
        account_id: account_id.to_owned(),
        resource: resource.to_owned(),
        raw: raw.to_owned(),
    })
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any size");
    mac.update(msg);
    let mut out = Zeroizing::new([0u8; 32]);
    out.copy_from_slice(&mac.finalize().into_bytes());
    out
}

fn is_valid_amz_date(amz_date: &str) -> bool {
    let b = amz_date.as_bytes();
    b.len() == 16
        && b[8] == b'T'
        && b[15] == b'Z'
        && b[..8].iter().all(u8::is_ascii_digit)
        && b[9..15].iter().all(u8::is_ascii_digit)
}

/// Formats Unix milliseconds as an AWS SigV4 timestamp (`YYYYMMDDTHHMMSSZ`).
pub fn format_amz_date_ms(unix_ms: u64) -> String {
    let total_secs = unix_ms / 1000;
    let days = (total_secs / 86_400) as i64;
    let secs_of_day = total_secs % 86_400;
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil_from_days algorithm (proleptic Gregorian calendar).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };

    format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z")
}

/// Computes AWS Signature Version 4 headers for a KMS JSON `POST` request.
///
/// The `host` header is included in the canonical signature calculation and omitted from the
/// returned map so the HTTP client emits a single `Host` header derived from the request URL.
pub fn sign_kms_request(
    config: &AwsKmsConfig,
    host: &str,
    canonical_uri: &str,
    target: &str,
    body: &[u8],
    amz_date: &str,
) -> Result<BTreeMap<String, String>, CryptoError> {
    if !is_valid_amz_date(amz_date) {
        return Err(CryptoError::InvalidInput(
            "amz_date must use format YYYYMMDDTHHMMSSZ".into(),
        ));
    }
    if host.is_empty() || host.chars().any(char::is_whitespace) {
        return Err(CryptoError::InvalidInput(
            "AWS KMS host must not be empty or contain whitespace".into(),
        ));
    }
    let uri = if canonical_uri.is_empty() {
        "/"
    } else {
        canonical_uri
    };
    let date_stamp = &amz_date[..8];
    let payload_hash = hex_lower(&Sha256::digest(body));

    let mut canonical: BTreeMap<&'static str, &str> = BTreeMap::new();
    canonical.insert("content-type", KMS_CONTENT_TYPE);
    canonical.insert("host", host);
    canonical.insert("x-amz-content-sha256", &payload_hash);
    canonical.insert("x-amz-date", amz_date);
    canonical.insert("x-amz-target", target);
    if let Some(session_token) = &config.session_token {
        canonical.insert("x-amz-security-token", session_token.as_str());
    }

    let canonical_headers_cap: usize = canonical
        .iter()
        .map(|(name, value)| name.len() + 1 + value.trim().len() + 1)
        .sum();
    let mut canonical_headers = Zeroizing::new(String::with_capacity(canonical_headers_cap));
    let mut signed_headers = String::new();
    for (idx, (name, value)) in canonical.iter().enumerate() {
        if idx > 0 {
            signed_headers.push(';');
        }
        signed_headers.push_str(name);
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(value.trim());
        canonical_headers.push('\n');
    }

    let canonical_request_cap = 5
        + uri.len()
        + 2
        + canonical_headers.len()
        + 1
        + signed_headers.len()
        + 1
        + payload_hash.len();
    let mut canonical_request = Zeroizing::new(String::with_capacity(canonical_request_cap));
    canonical_request.push_str("POST\n");
    canonical_request.push_str(uri);
    canonical_request.push_str("\n\n");
    canonical_request.push_str(canonical_headers.as_str());
    canonical_request.push('\n');
    canonical_request.push_str(&signed_headers);
    canonical_request.push('\n');
    canonical_request.push_str(&payload_hash);

    let credential_scope = format!("{date_stamp}/{}/kms/aws4_request", config.region);
    let canonical_hash = hex_lower(&Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_hash}");

    let mut k_secret = Zeroizing::new(String::with_capacity(4 + config.secret_access_key.len()));
    k_secret.push_str("AWS4");
    k_secret.push_str(config.secret_access_key.as_str());
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&*k_date, config.region.as_bytes());
    let k_service = hmac_sha256(&*k_region, b"kms");
    let k_signing = hmac_sha256(&*k_service, b"aws4_request");
    let signature = hex_lower(&*hmac_sha256(&*k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        config.access_key_id.as_str()
    );

    let mut out = BTreeMap::new();
    out.insert("authorization".into(), authorization);
    out.insert("content-type".into(), KMS_CONTENT_TYPE.into());
    out.insert("x-amz-content-sha256".into(), payload_hash);
    out.insert("x-amz-date".into(), amz_date.into());
    out.insert("x-amz-target".into(), target.into());
    if let Some(session_token) = &config.session_token {
        out.insert("x-amz-security-token".into(), session_token.as_str().into());
    }
    Ok(out)
}

/// Encodes an AWS KMS `Encrypt` request body with zeroized plaintext buffers.
pub fn encode_encrypt_body(arn: &AwsKmsArn, dek: &Dek) -> Zeroizing<String> {
    const PREFIX: &str = "{\"KeyId\":";
    const MID: &str = ",\"Plaintext\":\"";
    const SUFFIX: &str = "\"}";
    let key_id_json =
        serde_json::to_string(&arn.raw).expect("serializing a string field cannot fail");
    let mut b64 = Zeroizing::new(String::with_capacity(44));
    STANDARD.encode_string(dek.as_bytes(), &mut b64);
    let mut out = Zeroizing::new(String::with_capacity(
        PREFIX.len() + key_id_json.len() + MID.len() + b64.len() + SUFFIX.len(),
    ));
    out.push_str(PREFIX);
    out.push_str(&key_id_json);
    out.push_str(MID);
    out.push_str(b64.as_str());
    out.push_str(SUFFIX);
    out
}

#[derive(Serialize)]
struct DecryptRequest<'a> {
    #[serde(rename = "KeyId")]
    key_id: &'a str,
    #[serde(rename = "CiphertextBlob")]
    ciphertext_blob: &'a str,
}

/// Encodes an AWS KMS `Decrypt` request body.
pub fn encode_decrypt_body(arn: &AwsKmsArn, wrapped: &WrappedDek) -> String {
    let b64 = STANDARD.encode(wrapped.as_bytes());
    serde_json::to_string(&DecryptRequest {
        key_id: &arn.raw,
        ciphertext_blob: &b64,
    })
    .expect("serializing KMS decrypt request cannot fail")
}

#[derive(Serialize)]
struct ReEncryptRequest<'a> {
    #[serde(rename = "CiphertextBlob")]
    ciphertext_blob: &'a str,
    #[serde(rename = "SourceKeyId")]
    source_key_id: &'a str,
    #[serde(rename = "DestinationKeyId")]
    destination_key_id: &'a str,
}

/// Encodes an AWS KMS `ReEncrypt` request body.
pub fn encode_reencrypt_body(arn: &AwsKmsArn, wrapped: &WrappedDek) -> String {
    let b64 = STANDARD.encode(wrapped.as_bytes());
    serde_json::to_string(&ReEncryptRequest {
        ciphertext_blob: &b64,
        source_key_id: &arn.raw,
        destination_key_id: &arn.raw,
    })
    .expect("serializing KMS re-encrypt request cannot fail")
}

#[derive(Deserialize)]
struct CiphertextBlobResponse {
    #[serde(rename = "CiphertextBlob")]
    ciphertext_blob: String,
}

/// Decodes an AWS KMS `Encrypt` or `ReEncrypt` response into raw wrapped DEK bytes.
pub fn decode_ciphertext_blob_response(body: &[u8]) -> Result<WrappedDek, CryptoError> {
    let parsed: CiphertextBlobResponse = serde_json::from_slice(body)
        .map_err(|_| CryptoError::Corruption("invalid AWS KMS ciphertext JSON response".into()))?;
    let bytes = STANDARD
        .decode(parsed.ciphertext_blob.as_bytes())
        .map_err(|_| {
            CryptoError::Corruption("AWS KMS CiphertextBlob is not valid base64".into())
        })?;
    if bytes.is_empty() {
        return Err(CryptoError::Corruption(
            "AWS KMS CiphertextBlob must not be empty".into(),
        ));
    }
    WrappedDek::new(bytes)
}

#[derive(Deserialize)]
struct PlaintextResponse {
    #[serde(rename = "Plaintext")]
    plaintext: String,
}

impl Drop for PlaintextResponse {
    fn drop(&mut self) {
        self.plaintext.zeroize();
    }
}

/// Decodes an AWS KMS `Decrypt` response into a 32-byte [`Dek`], zeroizing intermediate buffers.
pub fn decode_plaintext_response(body: &[u8]) -> Result<Dek, CryptoError> {
    let parsed: PlaintextResponse = serde_json::from_slice(body)
        .map_err(|_| CryptoError::Corruption("invalid AWS KMS plaintext JSON response".into()))?;
    let mut decoded = Zeroizing::new(Vec::with_capacity(32));
    STANDARD
        .decode_vec(parsed.plaintext.as_bytes(), &mut decoded)
        .map_err(|_| CryptoError::Corruption("AWS KMS Plaintext is not valid base64".into()))?;
    if decoded.len() != 32 {
        return Err(CryptoError::Corruption(format!(
            "AWS KMS plaintext DEK must be 32 bytes, got {}",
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
struct AwsErrorBody {
    #[serde(rename = "__type", default)]
    error_type: String,
    #[serde(alias = "Message", default)]
    message: String,
}

fn sanitize_detail(raw: &str) -> String {
    let s: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(200)
        .collect();
    s.trim().to_owned()
}

/// Maps an AWS KMS HTTP status and JSON error body onto a [`CryptoError`].
pub fn map_aws_kms_error(status: u16, body: &[u8]) -> CryptoError {
    if let Ok(parsed) = serde_json::from_slice::<AwsErrorBody>(body) {
        let code = parsed
            .error_type
            .rsplit_once('#')
            .map_or(parsed.error_type.as_str(), |(_, name)| name);
        let detail = sanitize_detail(&parsed.message);
        match code {
            // The key's custom key store is disconnected, which passes; a key pending deletion has the same code. AWS
            // tells them apart only by this text (its "Key states of AWS KMS keys" page).
            "KMSInvalidStateException"
                if parsed
                    .message
                    .trim_end()
                    .trim_end_matches('.')
                    .ends_with(" is unavailable") =>
            {
                return CryptoError::Unavailable(format!("AWS KMS error ({code}): {detail}"));
            }
            "DisabledException" | "KMSInvalidStateException" | "AccessDeniedException" => {
                return CryptoError::Revoked {
                    tenant: "aws-kms".into(),
                    region: "unknown".into(),
                };
            }
            "NotFoundException" => {
                return CryptoError::NotFound(format!("AWS KMS key not found: {detail}"));
            }
            "InvalidCiphertextException" | "IncorrectKeyException" => {
                return CryptoError::Corruption(format!("AWS KMS rejected ciphertext: {detail}"));
            }
            "ThrottlingException"
            | "DependencyTimeoutException"
            | "KMSInternalException"
            | "KeyUnavailableException"
            | "TooManyRequestsException"
            | "RequestLimitExceeded"
            | "ExpiredTokenException" => {
                return CryptoError::Unavailable(format!("AWS KMS error ({code}): {detail}"));
            }
            _ => {}
        }
    }
    let detail = sanitize_detail(&String::from_utf8_lossy(body));
    match status {
        403 => CryptoError::Revoked {
            tenant: "aws-kms".into(),
            region: "unknown".into(),
        },
        404 => CryptoError::NotFound(format!("AWS KMS key not found: {detail}")),
        429 | 500..=599 => {
            CryptoError::Unavailable(format!("AWS KMS returned HTTP {status}: {detail}"))
        }
        400..=499 => CryptoError::InvalidInput(format!("AWS KMS returned HTTP {status}: {detail}")),
        _ => CryptoError::Unavailable(format!("AWS KMS returned HTTP {status}: {detail}")),
    }
}

#[cfg(not(madsim))]
mod client {
    use async_trait::async_trait;
    use axum::body::Bytes;
    use reqwest::header::{HeaderName, HeaderValue};
    use zeroize::Zeroizing;

    use super::{
        AwsKmsArn, AwsKmsConfig, decode_ciphertext_blob_response, decode_plaintext_response,
        encode_decrypt_body, encode_encrypt_body, encode_reencrypt_body, format_amz_date_ms,
        map_aws_kms_error, parse_kms_arn, sign_kms_request,
    };
    use crate::crypto::{CryptoError, Dek, KekRef, KeyProvider, WrappedDek};

    const MAX_RESPONSE_BYTES: usize = 64 * 1024;

    struct ZeroizingPayload(Zeroizing<String>);

    impl AsRef<[u8]> for ZeroizingPayload {
        fn as_ref(&self) -> &[u8] {
            self.0.as_bytes()
        }
    }

    fn parse_endpoint(
        endpoint: &str,
        allow_http: bool,
    ) -> Result<(String, String, String), CryptoError> {
        if endpoint
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(CryptoError::InvalidInput(
                "AWS KMS endpoint must not contain whitespace or control characters".into(),
            ));
        }
        let url = reqwest::Url::parse(endpoint)
            .map_err(|_| CryptoError::InvalidInput("invalid AWS KMS endpoint URL".into()))?;
        let allowed_scheme = url.scheme() == "https" || (allow_http && url.scheme() == "http");
        if !allowed_scheme {
            let msg = if allow_http {
                "AWS KMS endpoint must start with https:// or http://"
            } else {
                "AWS KMS endpoint must start with https://"
            };
            return Err(CryptoError::InvalidInput(msg.into()));
        }
        let Some(host_str) = url.host_str().filter(|h| !h.is_empty()) else {
            return Err(CryptoError::InvalidInput(
                "AWS KMS endpoint must include a host".into(),
            ));
        };
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(CryptoError::InvalidInput(
                "AWS KMS endpoint must not contain credentials, query, or fragment".into(),
            ));
        }
        let lower_host = host_str.to_ascii_lowercase();
        let host = match url.port() {
            Some(port) => format!("{lower_host}:{port}"),
            None => lower_host,
        };
        let canonical_uri = url.path().to_owned();
        Ok((url.as_str().to_owned(), host, canonical_uri))
    }

    /// Native HTTPS/SigV4 client for customer BYOK AWS KMS operations in one region.
    pub struct AwsKmsProvider {
        config: AwsKmsConfig,
        endpoint: String,
        host: String,
        canonical_uri: String,
        http: reqwest::Client,
    }

    impl AwsKmsProvider {
        pub fn new(config: AwsKmsConfig) -> Result<Self, CryptoError> {
            Self::new_inner(config, false)
        }

        /// Test-only constructor permitting plaintext `http://` mock endpoints.
        #[cfg(any(test, feature = "test-support"))]
        pub fn new_insecure_for_tests(config: AwsKmsConfig) -> Result<Self, CryptoError> {
            Self::new_inner(config, true)
        }

        fn new_inner(config: AwsKmsConfig, allow_http: bool) -> Result<Self, CryptoError> {
            if config.region.is_empty()
                || config
                    .region
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control())
            {
                return Err(CryptoError::InvalidInput(
                    "AWS KMS region must not be empty or contain whitespace".into(),
                ));
            }
            if config.access_key_id.trim().is_empty() || config.secret_access_key.trim().is_empty()
            {
                return Err(CryptoError::InvalidInput(
                    "AWS KMS credentials must not be empty".into(),
                ));
            }
            if let Some(session_token) = &config.session_token
                && session_token.trim().is_empty()
            {
                return Err(CryptoError::InvalidInput(
                    "AWS KMS session token must not be empty or whitespace".into(),
                ));
            }
            if config.timeout.is_zero() {
                return Err(CryptoError::InvalidInput(
                    "AWS KMS timeout must be positive".into(),
                ));
            }
            let raw_endpoint = config
                .endpoint_override
                .clone()
                .unwrap_or_else(|| format!("https://kms.{}.amazonaws.com/", config.region));
            let (endpoint, host, canonical_uri) = parse_endpoint(&raw_endpoint, allow_http)?;
            let http = reqwest::Client::builder()
                .tls_backend_rustls()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(config.timeout)
                .build()
                .map_err(|_| {
                    CryptoError::InvalidInput("failed to build AWS KMS HTTP client".into())
                })?;
            Ok(Self {
                config,
                endpoint,
                host,
                canonical_uri,
                http,
            })
        }

        /// Canonical lowercase `Host` header value derived from the configured endpoint.
        pub fn host(&self) -> &str {
            &self.host
        }

        /// Canonical URI path derived from the configured endpoint.
        pub fn canonical_uri(&self) -> &str {
            &self.canonical_uri
        }

        async fn call_kms(
            &self,
            arn: &AwsKmsArn,
            target: &str,
            body: Bytes,
        ) -> Result<Zeroizing<Vec<u8>>, CryptoError> {
            let amz_date = format_amz_date_ms(crate::wall_ms());
            let mut signed = sign_kms_request(
                &self.config,
                &self.host,
                &self.canonical_uri,
                target,
                &body,
                &amz_date,
            )?;
            let security_token = signed.remove("x-amz-security-token").map(Zeroizing::new);
            let mut req = self.http.post(&self.endpoint).body(body);
            for (name, value) in signed {
                let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                    CryptoError::InvalidInput(format!("invalid KMS header name: {name}"))
                })?;
                let mut header_value = HeaderValue::from_str(&value).map_err(|_| {
                    CryptoError::InvalidInput(format!("invalid KMS header value for {name}"))
                })?;
                if name == "authorization" {
                    header_value.set_sensitive(true);
                }
                req = req.header(header_name, header_value);
            }
            if let Some(token) = security_token {
                let mut header_value = HeaderValue::from_str(token.as_str()).map_err(|_| {
                    CryptoError::InvalidInput(
                        "invalid KMS header value for x-amz-security-token".into(),
                    )
                })?;
                header_value.set_sensitive(true);
                req = req.header(
                    HeaderName::from_static("x-amz-security-token"),
                    header_value,
                );
            }
            let mut response = req.send().await.map_err(|err| {
                CryptoError::Unavailable(format!("AWS KMS request failed: {err}"))
            })?;
            let status = response.status();
            let initial_cap = response
                .content_length()
                .and_then(|n| usize::try_from(n).ok())
                .map_or(512, |n| n.min(MAX_RESPONSE_BYTES));
            let mut bytes = Zeroizing::new(Vec::with_capacity(initial_cap));
            while let Some(chunk) = response.chunk().await.map_err(|_| {
                CryptoError::Unavailable("failed to read AWS KMS response body".into())
            })? {
                if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(bytes.len()) {
                    return Err(CryptoError::Unavailable(format!(
                        "AWS KMS response body exceeded {MAX_RESPONSE_BYTES} bytes"
                    )));
                }
                bytes.extend_from_slice(&chunk);
                drop(chunk);
            }
            if !status.is_success() {
                let err = map_aws_kms_error(status.as_u16(), &bytes);
                return Err(match err {
                    CryptoError::Revoked { .. } => CryptoError::Revoked {
                        tenant: arn.raw.clone(),
                        region: self.config.region.clone(),
                    },
                    other => other,
                });
            }
            Ok(bytes)
        }
    }

    #[async_trait]
    impl KeyProvider for AwsKmsProvider {
        fn provider_name(&self) -> &'static str {
            "aws-kms"
        }

        async fn wrap(&self, kek_ref: &KekRef, dek: &Dek) -> Result<WrappedDek, CryptoError> {
            let arn = parse_kms_arn(kek_ref, &self.config.region)?;
            let payload = Bytes::from_owner(ZeroizingPayload(encode_encrypt_body(&arn, dek)));
            let resp = self.call_kms(&arn, "TrentService.Encrypt", payload).await?;
            decode_ciphertext_blob_response(&resp)
        }

        async fn unwrap(&self, kek_ref: &KekRef, wrapped: &WrappedDek) -> Result<Dek, CryptoError> {
            let arn = parse_kms_arn(kek_ref, &self.config.region)?;
            let body = encode_decrypt_body(&arn, wrapped);
            let resp = self
                .call_kms(&arn, "TrentService.Decrypt", Bytes::from(body))
                .await?;
            decode_plaintext_response(&resp)
        }

        async fn rewrap(
            &self,
            kek_ref: &KekRef,
            wrapped: &WrappedDek,
        ) -> Result<WrappedDek, CryptoError> {
            let arn = parse_kms_arn(kek_ref, &self.config.region)?;
            let body = encode_reencrypt_body(&arn, wrapped);
            let resp = self
                .call_kms(&arn, "TrentService.ReEncrypt", Bytes::from(body))
                .await?;
            decode_ciphertext_blob_response(&resp)
        }
    }
}

#[cfg(not(madsim))]
pub use client::AwsKmsProvider;
