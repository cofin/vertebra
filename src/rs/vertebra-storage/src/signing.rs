//! Presigned URL signing and verification for HMAC-SHA256, S3 SigV4, Azure SAS, and GCS V4 (local RSA + IAM signBlob).

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, TimeZone, Utc};
use rsa::pkcs1::{DecodeRsaPrivateKey, DecodeRsaPublicKey};
use rsa::pkcs1v15::{Signature as RsaSignature, SigningKey, VerifyingKey};
use rsa::pkcs8::{DecodePrivateKey, DecodePublicKey};
use rsa::signature::{SignatureEncoding, Signer, Verifier};
use rsa::{PrivateKey, PublicKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::{
    GcpTokenCache, SharedGcpTokenCacheHandle, extract_adc_service_account_key,
};
use vertebra_core::outbound::sign_headers;
use vertebra_core::sigv4::{self, SigV4Credentials};
use vertebra_core::util::{constant_time_eq, hmac_sha256, sha256_hex};

use crate::store::{HttpTimeoutConfig, StorageError, select_http_client};

pub const MIN_PRESIGN_EXPIRES_SECS: u64 = 1;
pub const MAX_PRESIGN_EXPIRES_SECS: u64 = 604_800;

/// Typed error returned by multi-cloud URL and header signing operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SigningError {
    InvalidExpiry(String),
    InvalidKey(String),
    InvalidInput(String),
    RemoteSigning(String),
}

impl fmt::Display for SigningError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidExpiry(msg)
            | Self::InvalidKey(msg)
            | Self::InvalidInput(msg)
            | Self::RemoteSigning(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for SigningError {}

impl From<SigningError> for StorageError {
    fn from(err: SigningError) -> Self {
        match err {
            SigningError::InvalidExpiry(msg)
            | SigningError::InvalidKey(msg)
            | SigningError::InvalidInput(msg) => Self::InvalidInput(msg),
            SigningError::RemoteSigning(msg) => Self::Signing(msg),
        }
    }
}

impl From<SigningError> for pyo3::PyErr {
    fn from(err: SigningError) -> Self {
        match err {
            SigningError::InvalidExpiry(msg)
            | SigningError::InvalidKey(msg)
            | SigningError::InvalidInput(msg) => pyo3::exceptions::PyValueError::new_err(msg),
            SigningError::RemoteSigning(msg) => pyo3::exceptions::PyRuntimeError::new_err(msg),
        }
    }
}

/// Validate that `expires_in_secs` falls within `1..=604_800` (7 days).
pub fn validate_expires_in_secs(expires_in_secs: u64) -> Result<u64, SigningError> {
    if !(MIN_PRESIGN_EXPIRES_SECS..=MAX_PRESIGN_EXPIRES_SECS).contains(&expires_in_secs) {
        return Err(SigningError::InvalidExpiry(format!(
            "expires_in_secs must be in {MIN_PRESIGN_EXPIRES_SECS}..={MAX_PRESIGN_EXPIRES_SECS}, got {expires_in_secs}"
        )));
    }
    Ok(expires_in_secs)
}

/// Percent-encode `input` per RFC 3986 (`%20` for spaces, uppercase hex, preserving `-._~` and optionally `/`).
pub(crate) fn rfc3986_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    if encode_slash {
        sigv4::encode_rfc3986(input.as_bytes(), &mut out);
        return out;
    }
    for (index, segment) in input.split('/').enumerate() {
        if index > 0 {
            out.push('/');
        }
        sigv4::encode_rfc3986(segment.as_bytes(), &mut out);
    }
    out
}

pub(crate) fn percent_decode_utf8(input: &str) -> Result<String, SigningError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%' {
            if idx + 2 >= bytes.len() {
                return Err(SigningError::InvalidInput(format!(
                    "incomplete percent-encoding in `{input}`"
                )));
            }
            let hex_pair = std::str::from_utf8(&bytes[idx + 1..idx + 3]).map_err(|_| {
                SigningError::InvalidInput(format!("invalid percent-encoding in `{input}`"))
            })?;
            let decoded = u8::from_str_radix(hex_pair, 16).map_err(|_| {
                SigningError::InvalidInput(format!("invalid hex escape `%{hex_pair}` in `{input}`"))
            })?;
            out.push(decoded);
            idx += 3;
        } else {
            out.push(bytes[idx]);
            idx += 1;
        }
    }
    String::from_utf8(out).map_err(|e| {
        SigningError::InvalidInput(format!("decoded URI path is not valid UTF-8: {e}"))
    })
}

const RSA_KEY_CACHE_CAPACITY: usize = 64;
const RSA_KEY_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const IAM_SIGN_BLOB_TIMEOUT: Duration = Duration::from_secs(30);

struct CachedKey<T> {
    value: Arc<T>,
    inserted_at: Instant,
}

struct BoundedKeyCache<T> {
    entries: HashMap<[u8; 32], CachedKey<T>>,
    order: VecDeque<[u8; 32]>,
    capacity: usize,
    ttl: Duration,
}

impl<T> BoundedKeyCache<T> {
    fn new() -> Self {
        Self::with_limits(RSA_KEY_CACHE_CAPACITY, RSA_KEY_CACHE_TTL)
    }

    fn with_limits(capacity: usize, ttl: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            capacity,
            ttl,
        }
    }

    fn get(&self, digest: &[u8; 32]) -> Option<Arc<T>> {
        self.get_at(digest, Instant::now())
    }

    fn get_at(&self, digest: &[u8; 32], now: Instant) -> Option<Arc<T>> {
        let entry = self.entries.get(digest)?;
        if now.saturating_duration_since(entry.inserted_at) < self.ttl {
            Some(Arc::clone(&entry.value))
        } else {
            None
        }
    }

    fn prune_expired(&mut self, now: Instant) {
        let ttl = self.ttl;
        self.entries
            .retain(|_, entry| now.saturating_duration_since(entry.inserted_at) < ttl);
        self.order
            .retain(|digest| self.entries.contains_key(digest));
    }

    fn insert(&mut self, digest: [u8; 32], value: Arc<T>) -> Arc<T> {
        self.insert_at(digest, value, Instant::now())
    }

    fn insert_at(&mut self, digest: [u8; 32], value: Arc<T>, now: Instant) -> Arc<T> {
        if self.capacity == 0 || self.ttl.is_zero() {
            return value;
        }
        self.prune_expired(now);
        if let Some(existing) = self.entries.get(&digest) {
            return Arc::clone(&existing.value);
        }
        while self.entries.len() >= self.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.entries.insert(
            digest,
            CachedKey {
                value: Arc::clone(&value),
                inserted_at: now,
            },
        );
        self.order.push_back(digest);
        value
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }
}

static RSA_SIGNING_KEY_CACHE: LazyLock<RwLock<BoundedKeyCache<SigningKey<Sha256>>>> =
    LazyLock::new(|| RwLock::new(BoundedKeyCache::new()));

static RSA_VERIFYING_KEY_CACHE: LazyLock<RwLock<BoundedKeyCache<VerifyingKey<Sha256>>>> =
    LazyLock::new(|| RwLock::new(BoundedKeyCache::new()));

/// Evict all cached parsed RSA signing and verifying keys immediately.
pub fn clear_rsa_key_cache() {
    RSA_SIGNING_KEY_CACHE
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    RSA_VERIFYING_KEY_CACHE
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
}

fn pem_sha256_digest(trimmed: &str) -> [u8; 32] {
    Sha256::digest(trimmed.as_bytes()).into()
}

pub(crate) fn format_host_with_port(parsed: &Url, effective_host: &str) -> String {
    match parsed.port() {
        Some(port)
            if (parsed.scheme() == "http" && port != 80)
                || (parsed.scheme() == "https" && port != 443) =>
        {
            format!("{effective_host}:{port}")
        }
        _ => effective_host.to_string(),
    }
}

pub(crate) fn url_origin_matches(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

pub(crate) fn parse_unix_timestamp(now_unix: i64) -> Result<DateTime<Utc>, SigningError> {
    Utc.timestamp_opt(now_unix, 0)
        .single()
        .ok_or_else(|| SigningError::InvalidExpiry("invalid unix timestamp".to_string()))
}

pub(crate) fn require_non_empty(
    raw: &str,
    err: impl FnOnce() -> SigningError,
) -> Result<&str, SigningError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(err());
    }
    Ok(trimmed)
}

pub(crate) fn require_object_path<'a>(
    raw: &'a str,
    msg: &'static str,
) -> Result<&'a str, SigningError> {
    let trimmed = raw.trim_start_matches('/');
    if trimmed.is_empty() {
        return Err(SigningError::InvalidInput(msg.to_string()));
    }
    Ok(trimmed)
}

fn encode_sorted_query(pairs: &mut [(&str, String)]) -> String {
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", rfc3986_encode(k, true), rfc3986_encode(v, true)))
        .collect::<Vec<_>>()
        .join("&")
}

pub(crate) fn parse_rsa_private_key(pem: &str) -> Result<PrivateKey, SigningError> {
    let trimmed = require_non_empty(pem, || {
        SigningError::InvalidKey("RSA private key PEM must not be empty".to_string())
    })?;
    PrivateKey::from_pkcs8_pem(trimmed)
        .or_else(|_| PrivateKey::from_pkcs1_pem(trimmed))
        .map_err(|e| SigningError::InvalidKey(format!("invalid RSA private key PEM: {e}")))
}

pub(crate) fn cached_rsa_signing_key(pem: &str) -> Result<Arc<SigningKey<Sha256>>, SigningError> {
    let trimmed = require_non_empty(pem, || {
        SigningError::InvalidKey("RSA private key PEM must not be empty".to_string())
    })?;
    let digest = pem_sha256_digest(trimmed);
    if let Some(cached) = RSA_SIGNING_KEY_CACHE
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&digest)
    {
        return Ok(cached);
    }
    let key = Arc::new(SigningKey::<Sha256>::new(parse_rsa_private_key(trimmed)?));
    Ok(RSA_SIGNING_KEY_CACHE
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(digest, key))
}

pub(crate) fn parse_rsa_public_key(pem: &str) -> Result<PublicKey, SigningError> {
    let trimmed = require_non_empty(pem, || {
        SigningError::InvalidKey("RSA public key PEM must not be empty".to_string())
    })?;
    if let Ok(pub_key) = PublicKey::from_public_key_pem(trimmed) {
        return Ok(pub_key);
    }
    if let Ok(pub_key) = PublicKey::from_pkcs1_pem(trimmed) {
        return Ok(pub_key);
    }
    parse_rsa_private_key(trimmed)
        .map(|priv_key| PublicKey::from(&priv_key))
        .map_err(|e| SigningError::InvalidKey(format!("invalid RSA verification key PEM: {e}")))
}

pub(crate) fn cached_rsa_verifying_key(
    pem: &str,
) -> Result<Arc<VerifyingKey<Sha256>>, SigningError> {
    let trimmed = require_non_empty(pem, || {
        SigningError::InvalidKey("RSA public key PEM must not be empty".to_string())
    })?;
    let digest = pem_sha256_digest(trimmed);
    if let Some(cached) = RSA_VERIFYING_KEY_CACHE
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&digest)
    {
        return Ok(cached);
    }
    let key = Arc::new(VerifyingKey::<Sha256>::new(parse_rsa_public_key(trimmed)?));
    Ok(RSA_VERIFYING_KEY_CACHE
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(digest, key))
}

#[derive(Clone, Debug)]
pub struct HmacSigner {
    secret: Vec<u8>,
}

impl HmacSigner {
    pub fn new(secret: impl AsRef<[u8]>) -> Self {
        Self {
            secret: secret.as_ref().to_vec(),
        }
    }

    pub fn sign_url(
        &self,
        base_url: &str,
        method: &str,
        expires_in_secs: u64,
        now_unix: i64,
    ) -> Result<String, SigningError> {
        validate_expires_in_secs(expires_in_secs)?;
        if self.secret.is_empty() {
            return Err(SigningError::InvalidKey(
                "HMAC signing key must not be empty".to_string(),
            ));
        }
        let mut url = Url::parse(base_url)
            .map_err(|e| SigningError::InvalidInput(format!("invalid URL `{base_url}`: {e}")))?;
        let expires_at = now_unix
            .checked_add(expires_in_secs as i64)
            .ok_or_else(|| SigningError::InvalidExpiry("expiry timestamp overflow".to_string()))?;
        let upper_method = method.trim().to_ascii_uppercase();
        let canonical = format!("{upper_method}\n{}\n{expires_at}", url.path());
        let sig = hex::encode(hmac_sha256(&self.secret, canonical.as_bytes()));
        url.query_pairs_mut()
            .append_pair("X-Vtb-Expires", &expires_at.to_string())
            .append_pair("X-Vtb-Method", &upper_method)
            .append_pair("X-Vtb-Signature", &sig);
        Ok(url.into())
    }

    pub fn verify_url(
        &self,
        signed_url: &str,
        method: &str,
        now_unix: i64,
    ) -> Result<bool, SigningError> {
        let parsed = Url::parse(signed_url)
            .map_err(|e| SigningError::InvalidInput(format!("invalid URL `{signed_url}`: {e}")))?;
        let mut expires_at: Option<i64> = None;
        let mut signed_method: Option<String> = None;
        let mut signature: Option<String> = None;

        for (k, v) in parsed.query_pairs() {
            match k.as_ref() {
                "X-Vtb-Expires" => expires_at = v.parse::<i64>().ok(),
                "X-Vtb-Method" => signed_method = Some(v.into_owned()),
                "X-Vtb-Signature" => signature = Some(v.into_owned()),
                _ => {}
            }
        }

        let (Some(exp), Some(m), Some(sig)) = (expires_at, signed_method, signature) else {
            return Ok(false);
        };
        if now_unix > exp || !m.eq_ignore_ascii_case(method.trim()) {
            return Ok(false);
        }
        if self.secret.is_empty() {
            return Err(SigningError::InvalidKey(
                "HMAC signing key must not be empty".to_string(),
            ));
        }
        let canonical = format!("{}\n{}\n{}", m.to_ascii_uppercase(), parsed.path(), exp);
        let expected = hex::encode(hmac_sha256(&self.secret, canonical.as_bytes()));
        Ok(constant_time_eq(sig.as_bytes(), expected.as_bytes()))
    }
}

#[derive(Clone, Debug)]
pub struct S3SignConfig {
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub endpoint: Option<String>,
    pub virtual_hosted_style: bool,
}

impl S3SignConfig {
    fn path_prefix(&self, endpoint_prefix: &str, encoded_bucket: &str) -> String {
        if self.virtual_hosted_style {
            if endpoint_prefix.is_empty() {
                "/".to_string()
            } else {
                format!("/{}/", rfc3986_encode(endpoint_prefix, false))
            }
        } else if endpoint_prefix.is_empty() {
            format!("/{encoded_bucket}/")
        } else {
            format!(
                "/{}/{encoded_bucket}/",
                rfc3986_encode(endpoint_prefix, false)
            )
        }
    }

    /// Sign an S3 / Cloudflare R2 / S3-compatible SigV4 presigned URL with RFC 3986 path encoding and `1..=604_800` expiry validation.
    pub fn sign_v4_url(
        &self,
        method: &str,
        object_path: &str,
        expires_in_secs: u64,
        now_unix: i64,
    ) -> Result<String, SigningError> {
        validate_expires_in_secs(expires_in_secs)?;
        let bucket = require_non_empty(&self.bucket, || {
            SigningError::InvalidInput("empty S3 bucket".to_string())
        })?;
        let region = require_non_empty(&self.region, || {
            SigningError::InvalidInput("empty S3 region".to_string())
        })?;
        if self.access_key_id.trim().is_empty() || self.secret_access_key.is_empty() {
            return Err(SigningError::InvalidKey(
                "missing S3 access_key_id or secret_access_key".to_string(),
            ));
        }
        let trimmed_path = require_object_path(object_path, "empty S3 object_path")?;

        let timestamp = parse_unix_timestamp(now_unix)?;
        let amz_date = timestamp.format("%Y%m%dT%H%M%SZ").to_string();
        let datestamp = timestamp.format("%Y%m%d").to_string();

        let base_endpoint = self
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
        let base_url = Url::parse(&base_endpoint).map_err(|e| {
            SigningError::InvalidInput(format!("invalid S3 endpoint `{base_endpoint}`: {e}"))
        })?;
        self.reject_ip_literal_virtual_host(&base_url)?;
        let host_only = base_url
            .host_str()
            .ok_or_else(|| SigningError::InvalidInput("missing S3 host".to_string()))?;

        let endpoint_prefix = base_url.path().trim_matches('/');
        let encoded_bucket = rfc3986_encode(bucket, true);
        let encoded_object = rfc3986_encode(trimmed_path, false);

        let effective_host_only = if self.virtual_hosted_style {
            let bucket_dot = format!("{encoded_bucket}.");
            if host_only.starts_with(&bucket_dot) {
                host_only.to_string()
            } else {
                format!("{encoded_bucket}.{host_only}")
            }
        } else {
            host_only.to_string()
        };
        let host = format_host_with_port(&base_url, &effective_host_only);

        let raw_path = format!(
            "{}{encoded_object}",
            self.path_prefix(endpoint_prefix, &encoded_bucket)
        );
        let canonical_uri = sigv4::canonical_uri(&raw_path, false);
        let full_url = format!("{}://{host}{canonical_uri}", base_url.scheme());

        let credential_scope = format!("{datestamp}/{region}/s3/aws4_request");
        let credential = format!("{}/{credential_scope}", self.access_key_id.trim());

        let mut query_params = [
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_string()),
            ("X-Amz-Credential", credential),
            ("X-Amz-Date", amz_date.clone()),
            ("X-Amz-Expires", expires_in_secs.to_string()),
            ("X-Amz-SignedHeaders", "host".to_string()),
        ];
        let canonical_querystring = encode_sorted_query(&mut query_params);

        let canonical_request = format!(
            "{}\n{}\n{}\nhost:{}\n\nhost\nUNSIGNED-PAYLOAD",
            method.trim().to_ascii_uppercase(),
            canonical_uri,
            canonical_querystring,
            host
        );
        let string_to_sign =
            sigv4::string_to_sign(&amz_date, &credential_scope, &canonical_request);
        let k_signing =
            sigv4::derive_signing_key(&self.secret_access_key, &datestamp, region, "s3");
        let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

        Ok(format!(
            "{full_url}?{canonical_querystring}&X-Amz-Signature={signature}"
        ))
    }

    pub fn verify_v4_url(
        &self,
        method: &str,
        signed_url: &str,
        now_unix: i64,
    ) -> Result<bool, SigningError> {
        let parsed = Url::parse(signed_url).map_err(|e| {
            SigningError::InvalidInput(format!("invalid signed URL `{signed_url}`: {e}"))
        })?;
        let params: HashMap<String, String> = parsed
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();

        let (Some(amz_date), Some(expires_str), Some(signature)) = (
            params.get("X-Amz-Date"),
            params.get("X-Amz-Expires"),
            params.get("X-Amz-Signature"),
        ) else {
            return Ok(false);
        };
        let Ok(expires_secs) = expires_str.parse::<u64>() else {
            return Ok(false);
        };
        if validate_expires_in_secs(expires_secs).is_err() {
            return Ok(false);
        }

        let signed_dt = chrono::NaiveDateTime::parse_from_str(amz_date, "%Y%m%dT%H%M%SZ")
            .map_err(|e| SigningError::InvalidInput(format!("invalid X-Amz-Date: {e}")))?;
        let signed_unix = signed_dt.and_utc().timestamp();
        if now_unix > signed_unix.saturating_add(expires_secs as i64) {
            return Ok(false);
        }

        let encoded_bucket = rfc3986_encode(self.bucket.trim(), true);
        let parsed_endpoint = self
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|ep| !ep.is_empty())
            .and_then(|ep| Url::parse(ep).ok());
        if let Some(ref endpoint_url) = parsed_endpoint {
            self.reject_ip_literal_virtual_host(endpoint_url)?;
        }
        let endpoint_prefix = parsed_endpoint
            .map(|u| u.path().trim_matches('/').to_string())
            .unwrap_or_default();
        let path_prefix = self.path_prefix(&endpoint_prefix, &encoded_bucket);
        let Some(raw_encoded_key) = parsed.path().strip_prefix(&path_prefix) else {
            return Ok(false);
        };
        if raw_encoded_key.is_empty() {
            return Ok(false);
        }
        let decoded_key = percent_decode_utf8(raw_encoded_key)?;

        let regenerated = self.sign_v4_url(method, &decoded_key, expires_secs, signed_unix)?;
        let regen_parsed = Url::parse(&regenerated).map_err(|e| {
            SigningError::InvalidInput(format!("invalid regenerated URL `{regenerated}`: {e}"))
        })?;
        if !url_origin_matches(&parsed, &regen_parsed) || parsed.path() != regen_parsed.path() {
            return Ok(false);
        }
        let expected_sig = regen_parsed
            .query_pairs()
            .find(|(k, _)| k == "X-Amz-Signature")
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default();

        Ok(constant_time_eq(
            signature.as_bytes(),
            expected_sig.as_bytes(),
        ))
    }

    /// Reject IPv4/IPv6 literal endpoint hosts when `virtual_hosted_style` is enabled, since a bucket subdomain cannot be prefixed to an IP address.
    fn reject_ip_literal_virtual_host(&self, endpoint: &Url) -> Result<(), SigningError> {
        if self.virtual_hosted_style
            && matches!(
                endpoint.host(),
                Some(url::Host::Ipv4(_) | url::Host::Ipv6(_))
            )
        {
            return Err(SigningError::InvalidInput(format!(
                "virtual_hosted_style requires a DNS endpoint host; IP-literal endpoint `{endpoint}` cannot carry a bucket subdomain"
            )));
        }
        Ok(())
    }
}

pub(crate) const GCS_KMS_KEY_HEADER: &str = "x-goog-encryption-kms-key-name";

pub(crate) fn validate_kms_key_name_header(raw: &str) -> Result<http::HeaderValue, SigningError> {
    if raw.is_empty()
        || !raw.is_ascii()
        || raw
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '?' || c == '#')
    {
        return Err(SigningError::InvalidInput(
            "invalid GCS kms_key_name: must be ASCII without whitespace, control, '?' or '#' characters"
                .to_string(),
        ));
    }
    let parts: Vec<&str> = raw.split('/').collect();
    let valid_shape = match parts.as_slice() {
        [
            "projects",
            p,
            "locations",
            l,
            "keyRings",
            kr,
            "cryptoKeys",
            ck,
        ] => !p.is_empty() && !l.is_empty() && !kr.is_empty() && !ck.is_empty(),
        [
            "projects",
            p,
            "locations",
            l,
            "keyRings",
            kr,
            "cryptoKeys",
            ck,
            "cryptoKeyVersions",
            ver,
        ] => !p.is_empty() && !l.is_empty() && !kr.is_empty() && !ck.is_empty() && !ver.is_empty(),
        _ => false,
    };
    if !valid_shape {
        return Err(SigningError::InvalidInput(
            "invalid GCS kms_key_name: expected projects/<project>/locations/<location>/keyRings/<ring>/cryptoKeys/<key>"
                .to_string(),
        ));
    }
    http::HeaderValue::from_str(raw).map_err(|e| {
        SigningError::InvalidInput(format!("invalid GCS kms_key_name header value: {e}"))
    })
}

fn validate_kms_key_name(raw: &str) -> Result<String, SigningError> {
    let _ = validate_kms_key_name_header(raw)?;
    Ok(raw.to_string())
}

fn build_gcs_signed_headers(
    host: String,
    upper_method: &str,
    validated_kms_key: Option<String>,
) -> (String, String) {
    let mut entries: Vec<(&str, String)> = vec![("host", host)];
    if upper_method == "PUT"
        && let Some(kms_key) = validated_kms_key
    {
        entries.push((GCS_KMS_KEY_HEADER, kms_key));
    }
    entries.sort_by(|a, b| a.0.cmp(b.0));
    let signed_headers = entries
        .iter()
        .map(|(k, _)| *k)
        .collect::<Vec<_>>()
        .join(";");
    let canonical_headers = entries
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect::<String>();
    (signed_headers, canonical_headers)
}

#[derive(Clone, Debug)]
pub struct GcsSignConfig {
    pub bucket: String,
    pub service_account_email: String,
    pub private_key_pem: Option<String>,
    pub access_token: Option<String>,
    pub endpoint: Option<String>,
    pub kms_key_name: Option<String>,
}

/// Deterministic GCS V4 canonical request and string-to-sign components (`GOOG4-RSA-SHA256`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcsV4CanonicalRequest {
    pub canonical_uri: String,
    pub canonical_querystring: String,
    pub canonical_request: String,
    pub string_to_sign: String,
    pub base_url: String,
}

pub(crate) fn resolve_gcs_endpoint_origin(
    endpoint: Option<&str>,
) -> Result<(String, String, String), SigningError> {
    let Some(raw) = endpoint.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok((
            "https://storage.googleapis.com".to_string(),
            "storage.googleapis.com".to_string(),
            String::new(),
        ));
    };
    let parsed = Url::parse(raw)
        .map_err(|e| SigningError::InvalidInput(format!("invalid GCS endpoint `{raw}`: {e}")))?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(SigningError::InvalidInput(format!(
            "GCS endpoint `{raw}` must use http:// or https://"
        )));
    }
    let host_only = parsed.host_str().filter(|h| !h.is_empty()).ok_or_else(|| {
        SigningError::InvalidInput(format!("missing host in GCS endpoint `{raw}`"))
    })?;
    let host = format_host_with_port(&parsed, host_only);
    let prefix = parsed.path().trim_matches('/').to_string();
    let base_url = format!("{}://{host}", parsed.scheme());
    Ok((base_url, host, prefix))
}

/// Build the GCS V4 (`GOOG4-RSA-SHA256`) canonical request and string-to-sign without requiring a local private key.
pub fn build_gcs_v4_canonical_request(
    bucket: &str,
    service_account_email: &str,
    method: &str,
    object_path: &str,
    expires_in_secs: u64,
    now_unix: i64,
    endpoint: Option<&str>,
) -> Result<GcsV4CanonicalRequest, SigningError> {
    build_gcs_v4_canonical_request_with_headers(
        bucket,
        service_account_email,
        method,
        object_path,
        expires_in_secs,
        now_unix,
        endpoint,
        None,
    )
}

/// Build the GCS V4 (`GOOG4-RSA-SHA256`) canonical request and string-to-sign with optional CMEK header binding.
#[allow(
    clippy::too_many_arguments,
    reason = "GCS V4 canonical request builder accepts optional endpoint and CMEK key name"
)]
pub fn build_gcs_v4_canonical_request_with_headers(
    bucket: &str,
    service_account_email: &str,
    method: &str,
    object_path: &str,
    expires_in_secs: u64,
    now_unix: i64,
    endpoint: Option<&str>,
    kms_key_name: Option<&str>,
) -> Result<GcsV4CanonicalRequest, SigningError> {
    const ALGORITHM: &str = "GOOG4-RSA-SHA256";
    let validated_kms_key = kms_key_name.map(validate_kms_key_name).transpose()?;
    validate_expires_in_secs(expires_in_secs)?;
    let trimmed_bucket = bucket.trim();
    if trimmed_bucket.is_empty() {
        return Err(SigningError::InvalidInput("empty GCS bucket".to_string()));
    }
    let trimmed_identity = service_account_email.trim();
    if trimmed_identity.is_empty() {
        return Err(SigningError::InvalidKey(
            "missing GCS service_account_email or access_key_id".to_string(),
        ));
    }
    let trimmed_object = object_path.trim_start_matches('/');
    if trimmed_object.is_empty() {
        return Err(SigningError::InvalidInput(
            "empty GCS object_path".to_string(),
        ));
    }

    let (base_url, host, endpoint_prefix) = resolve_gcs_endpoint_origin(endpoint)?;

    let timestamp = parse_unix_timestamp(now_unix)?;
    let goog_date = timestamp.format("%Y%m%dT%H%M%SZ").to_string();
    let datestamp = timestamp.format("%Y%m%d").to_string();

    let encoded_bucket = rfc3986_encode(trimmed_bucket, true);
    let encoded_object = rfc3986_encode(trimmed_object, false);
    let canonical_uri = if endpoint_prefix.is_empty() {
        format!("/{encoded_bucket}/{encoded_object}")
    } else {
        format!(
            "/{}/{encoded_bucket}/{encoded_object}",
            rfc3986_encode(&endpoint_prefix, false)
        )
    };
    let credential_scope = format!("{datestamp}/auto/storage/goog4_request");
    let credential = format!("{trimmed_identity}/{credential_scope}");

    let upper_method = method.trim().to_ascii_uppercase();
    let (signed_headers_str, canonical_headers) =
        build_gcs_signed_headers(host, &upper_method, validated_kms_key);

    let mut query_params = [
        ("X-Goog-Algorithm", ALGORITHM.to_string()),
        ("X-Goog-Credential", credential),
        ("X-Goog-Date", goog_date.clone()),
        ("X-Goog-Expires", expires_in_secs.to_string()),
        ("X-Goog-SignedHeaders", signed_headers_str.clone()),
    ];
    let canonical_querystring = encode_sorted_query(&mut query_params);

    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\nUNSIGNED-PAYLOAD",
        upper_method, canonical_uri, canonical_querystring, canonical_headers, signed_headers_str
    );
    let string_to_sign = format!(
        "{ALGORITHM}\n{}\n{}\n{}",
        goog_date,
        credential_scope,
        sha256_hex(canonical_request.as_bytes())
    );

    Ok(GcsV4CanonicalRequest {
        canonical_uri,
        canonical_querystring,
        canonical_request,
        string_to_sign,
        base_url,
    })
}

/// Assemble a final GCS V4 presigned URL from a `GcsV4CanonicalRequest` and an IAM `signBlob` hex signature.
pub fn assemble_gcs_iam_v4_url(
    canonical: &GcsV4CanonicalRequest,
    signature_hex: &str,
) -> Result<String, SigningError> {
    let trimmed = signature_hex.trim();
    if trimmed.is_empty() {
        return Err(SigningError::InvalidKey(
            "GCS V4 signature hex must not be empty".to_string(),
        ));
    }
    let sig_bytes = hex::decode(trimmed)
        .map_err(|e| SigningError::InvalidKey(format!("invalid GCS V4 signature hex: {e}")))?;
    let normalized_hex = hex::encode(sig_bytes);
    let origin = if canonical.base_url.trim().is_empty() {
        "https://storage.googleapis.com"
    } else {
        canonical.base_url.trim_end_matches('/')
    };
    Ok(format!(
        "{origin}{}?{}&X-Goog-Signature={normalized_hex}",
        canonical.canonical_uri, canonical.canonical_querystring
    ))
}

/// Sign a GCS V4 presigned URL locally using a PKCS#8 or PKCS#1 RSA private key PEM (`GOOG4-RSA-SHA256`).
pub fn sign_gcs_v4_url(
    config: &GcsSignConfig,
    method: &str,
    object_path: &str,
    expires_in_secs: u64,
    now_unix: i64,
) -> Result<String, SigningError> {
    if let Some(raw_kms) = config.kms_key_name.as_deref() {
        let _ = validate_kms_key_name(raw_kms)?;
    }
    let pem = config
        .private_key_pem
        .as_deref()
        .ok_or_else(|| SigningError::InvalidKey("missing GCS RSA private key PEM".to_string()))?;
    let signing_key = cached_rsa_signing_key(pem)?;
    let canonical = build_gcs_v4_canonical_request_with_headers(
        &config.bucket,
        &config.service_account_email,
        method,
        object_path,
        expires_in_secs,
        now_unix,
        config.endpoint.as_deref(),
        config.kms_key_name.as_deref(),
    )?;
    let signature = signing_key.sign(canonical.string_to_sign.as_bytes());
    let hex_sig = hex::encode(signature.to_bytes());
    assemble_gcs_iam_v4_url(&canonical, &hex_sig)
}

/// Configuration for offline verification of GCS V4 (`GOOG4-RSA-SHA256` and `GOOG4-HMAC-SHA256`) presigned URLs.
#[derive(Clone, Debug)]
pub struct GcsVerifyConfig {
    pub bucket: String,
    pub service_account_email: String,
    pub verify_key_pem: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub endpoint: Option<String>,
    pub kms_key_name: Option<String>,
}

fn derive_gcs_v4_hmac_key(secret_access_key: &str, datestamp: &str, region: &str) -> [u8; 32] {
    let secret = format!("GOOG4{secret_access_key}");
    let k_date = hmac_sha256(secret.as_bytes(), datestamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"storage");
    hmac_sha256(&k_service, b"goog4_request")
}

/// Verify a GCS V4 (`GOOG4-RSA-SHA256` or `GOOG4-HMAC-SHA256`) presigned URL offline.
pub fn verify_gcs_v4_url(
    config: &GcsVerifyConfig,
    method: &str,
    signed_url: &str,
    now_unix: i64,
) -> Result<bool, SigningError> {
    let validated_kms_key = config
        .kms_key_name
        .as_deref()
        .map(validate_kms_key_name)
        .transpose()?;
    let trimmed_bucket = config.bucket.trim();
    if trimmed_bucket.is_empty() {
        return Err(SigningError::InvalidInput("empty GCS bucket".to_string()));
    }
    let (expected_base_url, expected_host, expected_endpoint_prefix) =
        resolve_gcs_endpoint_origin(config.endpoint.as_deref())?;
    let has_rsa = config
        .verify_key_pem
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    let has_hmac = config
        .access_key_id
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        && config
            .secret_access_key
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
    if !has_rsa && !has_hmac {
        return Err(SigningError::InvalidKey(
            "GCS URL verification requires verify_key_pem or access_key_id/secret_access_key"
                .to_string(),
        ));
    }

    let upper_method = method.trim().to_ascii_uppercase();
    if upper_method.is_empty() {
        return Ok(false);
    }

    let Ok(parsed) = Url::parse(signed_url) else {
        return Ok(false);
    };
    if parsed.fragment().is_some() {
        return Ok(false);
    }
    let expected_origin = Url::parse(&expected_base_url).map_err(|e| {
        SigningError::InvalidInput(format!("invalid GCS endpoint `{expected_base_url}`: {e}"))
    })?;
    if !url_origin_matches(&parsed, &expected_origin) {
        return Ok(false);
    }

    let mut fields: [Option<String>; 6] = [None, None, None, None, None, None];
    let mut canonical_pairs: Vec<(String, String)> = Vec::new();
    for (k, v) in parsed.query_pairs() {
        let (key, val) = (k.into_owned(), v.into_owned());
        let slot = match key.as_str() {
            "X-Goog-Algorithm" => Some(0),
            "X-Goog-Credential" => Some(1),
            "X-Goog-Date" => Some(2),
            "X-Goog-Expires" => Some(3),
            "X-Goog-SignedHeaders" => Some(4),
            "X-Goog-Signature" => Some(5),
            _ => None,
        };
        if let Some(idx) = slot {
            if fields[idx].is_some() {
                return Ok(false);
            }
            fields[idx] = Some(val.clone());
        }
        if slot != Some(5) {
            canonical_pairs.push((rfc3986_encode(&key, true), rfc3986_encode(&val, true)));
        }
    }
    let [
        Some(algorithm),
        Some(credential),
        Some(goog_date),
        Some(expires_str),
        Some(signed_headers),
        Some(signature),
    ] = fields
    else {
        return Ok(false);
    };

    let (expected_signed_headers, canonical_headers) =
        build_gcs_signed_headers(expected_host, &upper_method, validated_kms_key);
    if signed_headers != expected_signed_headers {
        return Ok(false);
    }

    let Ok(expires_secs) = expires_str.parse::<u64>() else {
        return Ok(false);
    };
    if validate_expires_in_secs(expires_secs).is_err() {
        return Ok(false);
    }
    let Ok(signed_dt) = chrono::NaiveDateTime::parse_from_str(&goog_date, "%Y%m%dT%H%M%SZ") else {
        return Ok(false);
    };
    let signed_unix = signed_dt.and_utc().timestamp();
    if now_unix > signed_unix.saturating_add(expires_secs as i64) {
        return Ok(false);
    }

    let cred_parts: Vec<&str> = credential.split('/').collect();
    if cred_parts.len() != 5 {
        return Ok(false);
    }
    let (cred_id, datestamp, region, service, terminator) = (
        cred_parts[0],
        cred_parts[1],
        cred_parts[2],
        cred_parts[3],
        cred_parts[4],
    );
    if cred_id.is_empty()
        || datestamp != &goog_date[..8]
        || region.is_empty()
        || service != "storage"
        || terminator != "goog4_request"
    {
        return Ok(false);
    }
    let credential_scope = format!("{datestamp}/{region}/storage/goog4_request");

    let encoded_bucket = rfc3986_encode(trimmed_bucket, true);
    let path_prefix = if expected_endpoint_prefix.is_empty() {
        format!("/{encoded_bucket}/")
    } else {
        format!(
            "/{}/{encoded_bucket}/",
            rfc3986_encode(&expected_endpoint_prefix, false)
        )
    };
    let Some(raw_encoded_key) = parsed.path().strip_prefix(&path_prefix) else {
        return Ok(false);
    };
    if raw_encoded_key.is_empty() {
        return Ok(false);
    }
    let Ok(decoded_object) = percent_decode_utf8(raw_encoded_key) else {
        return Ok(false);
    };
    let trimmed_object = decoded_object.trim_start_matches('/');
    if trimmed_object.is_empty() {
        return Ok(false);
    }
    let expected_canonical_uri = format!("{path_prefix}{}", rfc3986_encode(trimmed_object, false));
    if parsed.path() != expected_canonical_uri {
        return Ok(false);
    }

    canonical_pairs.sort();
    let canonical_querystring = canonical_pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical_request = format!(
        "{upper_method}\n{expected_canonical_uri}\n{canonical_querystring}\n{canonical_headers}\n{expected_signed_headers}\nUNSIGNED-PAYLOAD"
    );
    let string_to_sign = format!(
        "{algorithm}\n{goog_date}\n{credential_scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let Ok(sig_bytes) = hex::decode(signature.as_bytes()) else {
        return Ok(false);
    };

    match algorithm.as_str() {
        "GOOG4-RSA-SHA256" => {
            let pem = config
                .verify_key_pem
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    SigningError::InvalidKey("missing GCS RSA verify_key_pem".to_string())
                })?;
            let verifying_key = cached_rsa_verifying_key(pem)?;
            let expected_email = config.service_account_email.trim();
            if !expected_email.is_empty()
                && !constant_time_eq(cred_id.as_bytes(), expected_email.as_bytes())
            {
                return Ok(false);
            }
            let Ok(rsa_sig) = RsaSignature::try_from(sig_bytes.as_slice()) else {
                return Ok(false);
            };
            Ok(verifying_key
                .verify(string_to_sign.as_bytes(), &rsa_sig)
                .is_ok())
        }
        "GOOG4-HMAC-SHA256" => {
            let ak = config
                .access_key_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    SigningError::InvalidKey("missing GCS HMAC access_key_id".to_string())
                })?;
            let sk = config
                .secret_access_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    SigningError::InvalidKey("missing GCS HMAC secret_access_key".to_string())
                })?;
            if !constant_time_eq(cred_id.as_bytes(), ak.as_bytes()) {
                return Ok(false);
            }
            let k_signing = derive_gcs_v4_hmac_key(sk, datestamp, region);
            let expected_sig = hmac_sha256(&k_signing, string_to_sign.as_bytes());
            Ok(constant_time_eq(&sig_bytes, &expected_sig))
        }
        _ => Ok(false),
    }
}

#[derive(Serialize)]
struct IamSignBlobRequest {
    payload: String,
}

#[derive(Deserialize)]
struct IamSignBlobResponse {
    #[serde(rename = "signedBlob")]
    signed_blob: String,
}

fn select_iam_http_client(iam_base_url: &str) -> reqwest::Client {
    select_http_client(
        iam_base_url,
        TlsProfile::Compatible,
        HttpTimeoutConfig::default(),
    )
    .unwrap_or_default()
}

fn build_sign_blob_request(
    client: &reqwest::Client,
    url_endpoint: &str,
    payload_b64: &str,
    token: Option<&str>,
    quota_project: Option<&str>,
) -> reqwest::RequestBuilder {
    // Keep the shared default-timeout client pool while capping each IAM signBlob call at 30 s.
    let mut req = client
        .post(url_endpoint)
        .timeout(IAM_SIGN_BLOB_TIMEOUT)
        .json(&IamSignBlobRequest {
            payload: payload_b64.to_string(),
        });
    if let Some(tok) = token {
        req = req.bearer_auth(tok);
    }
    if let Some(qp) = quota_project.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("x-goog-user-project", qp);
    }
    req
}

static SIGNING_TOKEN_CACHES: LazyLock<RwLock<HashMap<String, Arc<GcpTokenCache>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

fn cached_signing_token_cache(
    cache_key: String,
    create: impl FnOnce() -> Option<Arc<GcpTokenCache>>,
) -> Option<Arc<GcpTokenCache>> {
    if let Some(existing) = SIGNING_TOKEN_CACHES
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&cache_key)
    {
        return Some(Arc::clone(existing));
    }
    let created = create()?;
    let mut guard = SIGNING_TOKEN_CACHES
        .write()
        .unwrap_or_else(|e| e.into_inner());
    Some(Arc::clone(
        guard
            .entry(cache_key)
            .or_insert_with(|| Arc::clone(&created)),
    ))
}

fn get_or_create_signing_token_cache(
    credentials_options: Option<&HashMap<String, String>>,
    iam_base_url: &str,
) -> Option<Arc<GcpTokenCache>> {
    if let Some(opts) = credentials_options {
        let mut pairs: Vec<(&str, &str)> =
            opts.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        pairs.sort_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(b.1)));
        let cache_key = format!(
            "opts:{}",
            pairs
                .into_iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join("&")
        );
        return cached_signing_token_cache(cache_key, || {
            GcpTokenCache::from_options(opts, crate::gcp_auth::GCS_OAUTH_SCOPES)
        });
    }
    if !iam_base_url.contains("googleapis.com") {
        return None;
    }
    let ambient_key = format!(
        "ambient:{:?}:{:?}:{:?}:{:?}:{:?}",
        std::env::var("GOOGLE_APPLICATION_CREDENTIALS").ok(),
        std::env::var("CLOUDSDK_CONFIG").ok(),
        std::env::var("GOOGLE_OAUTH_ACCESS_TOKEN").ok(),
        std::env::var("CLOUDSDK_AUTH_ACCESS_TOKEN").ok(),
        std::env::var("GCE_METADATA_HOST").ok(),
    );
    cached_signing_token_cache(ambient_key, || {
        GcpTokenCache::from_options(&HashMap::new(), crate::gcp_auth::GCS_OAUTH_SCOPES)
    })
}

/// Sign a GCS V4 presigned URL locally via RSA when a private key is available, or remotely via IAM `signBlob`.
pub async fn sign_gcs_v4_iam_url(
    config: &GcsSignConfig,
    credentials_options: Option<&HashMap<String, String>>,
    token_cache: Option<&SharedGcpTokenCacheHandle>,
    method: &str,
    object_path: &str,
    expires_in_secs: u64,
    now_unix: i64,
    iam_base_url: &str,
) -> Result<String, SigningError> {
    if let Some(raw_kms) = config.kms_key_name.as_deref() {
        let _ = validate_kms_key_name(raw_kms)?;
    }
    let mut local_sa_identity: Option<(String, String)> = config
        .private_key_pem
        .as_ref()
        .map(|pem| (config.service_account_email.clone(), pem.clone()));

    if local_sa_identity.is_none() && config.access_token.is_none() {
        let has_target_sa_override = credentials_options.is_some_and(|opts| {
            opts.get("target_service_account")
                .or_else(|| opts.get("google_target_service_account"))
                .or_else(|| opts.get("gcs_target_service_account"))
                .is_some_and(|v| !v.trim().is_empty())
        });
        if !has_target_sa_override {
            let discovered_key = if let Some(cache) = token_cache {
                cache.service_account_key()
            } else {
                match credentials_options {
                    Some(opts) => {
                        let allow_ambient = !opts
                            .get("allow_ambient_adc")
                            .is_some_and(|v| v.eq_ignore_ascii_case("false") || v == "0");
                        extract_adc_service_account_key(opts, allow_ambient)
                    }
                    None => extract_adc_service_account_key(&HashMap::new(), true),
                }
            };
            if let Some(sa_key) = discovered_key
                && (config.service_account_email.is_empty()
                    || sa_key.client_email == config.service_account_email)
            {
                local_sa_identity = Some((sa_key.client_email, sa_key.private_key_pem));
            }
        }
    }

    if let Some((email, pem)) = local_sa_identity {
        let local_cfg = GcsSignConfig {
            bucket: config.bucket.clone(),
            service_account_email: email,
            private_key_pem: Some(pem),
            access_token: None,
            endpoint: config.endpoint.clone(),
            kms_key_name: config.kms_key_name.clone(),
        };
        return sign_gcs_v4_url(&local_cfg, method, object_path, expires_in_secs, now_unix);
    }

    let canonical = build_gcs_v4_canonical_request_with_headers(
        &config.bucket,
        &config.service_account_email,
        method,
        object_path,
        expires_in_secs,
        now_unix,
        config.endpoint.as_deref(),
        config.kms_key_name.as_deref(),
    )?;

    let url_endpoint = format!(
        "{}/v1/projects/-/serviceAccounts/{}:signBlob",
        iam_base_url.trim_end_matches('/'),
        config.service_account_email.trim()
    );
    let client = select_iam_http_client(iam_base_url);
    let payload_b64 = BASE64_STANDARD.encode(canonical.string_to_sign.as_bytes());

    let resolved_cache = if config.access_token.is_some() {
        None
    } else if let Some(cache) = token_cache {
        Some(cache.clone())
    } else {
        get_or_create_signing_token_cache(credentials_options, iam_base_url)
            .map(SharedGcpTokenCacheHandle::from_arc)
    };

    let send_sign_blob = |token: Option<&str>, quota_project: Option<&str>| {
        build_sign_blob_request(&client, &url_endpoint, &payload_b64, token, quota_project).send()
    };

    let resp = if let Some(ref cache) = resolved_cache {
        let snap = cache
            .get_or_refresh()
            .await
            .map_err(SigningError::RemoteSigning)?;
        let first_resp = send_sign_blob(Some(&snap.access_token), snap.quota_project_id.as_deref())
            .await
            .map_err(|e| {
                SigningError::RemoteSigning(format!("IAM signBlob request failed: {e}"))
            })?;
        if first_resp.status() == reqwest::StatusCode::UNAUTHORIZED {
            cache.invalidate(snap.generation);
            let refreshed = cache
                .get_or_refresh()
                .await
                .map_err(SigningError::RemoteSigning)?;
            send_sign_blob(
                Some(&refreshed.access_token),
                refreshed.quota_project_id.as_deref(),
            )
            .await
            .map_err(|e| SigningError::RemoteSigning(format!("IAM signBlob request failed: {e}")))?
        } else {
            first_resp
        }
    } else {
        send_sign_blob(config.access_token.as_deref(), None)
            .await
            .map_err(|e| SigningError::RemoteSigning(format!("IAM signBlob request failed: {e}")))?
    };

    if !resp.status().is_success() {
        return Err(SigningError::RemoteSigning(format!(
            "IAM signBlob returned HTTP {}",
            resp.status()
        )));
    }
    let parsed: IamSignBlobResponse = resp
        .json()
        .await
        .map_err(|e| SigningError::RemoteSigning(format!("invalid IAM signBlob JSON: {e}")))?;
    let raw_sig = BASE64_STANDARD
        .decode(parsed.signed_blob.trim().as_bytes())
        .map_err(|e| {
            SigningError::InvalidKey(format!("invalid IAM signBlob base64 signature: {e}"))
        })?;
    let hex_sig = hex::encode(raw_sig);
    assemble_gcs_iam_v4_url(&canonical, &hex_sig)
}

#[derive(Clone, Debug)]
pub struct AzureSasConfig {
    pub account: String,
    pub container: String,
    pub access_key_b64: String,
    pub endpoint: Option<String>,
}

impl AzureSasConfig {
    fn validate_base(&self) -> Result<(&str, &str, Vec<u8>, String), SigningError> {
        let account = self.account.trim();
        if account.is_empty() {
            return Err(SigningError::InvalidInput(
                "empty Azure Storage account".to_string(),
            ));
        }
        let container = self.container.trim();
        if container.is_empty() {
            return Err(SigningError::InvalidInput(
                "empty Azure Blob container".to_string(),
            ));
        }
        let key_b64 = self.access_key_b64.trim();
        if key_b64.is_empty() {
            return Err(SigningError::InvalidKey(
                "Azure account access_key_b64 must not be empty".to_string(),
            ));
        }
        let raw_key = BASE64_STANDARD.decode(key_b64.as_bytes()).map_err(|e| {
            SigningError::InvalidKey(format!("invalid Azure Shared Key base64: {e}"))
        })?;
        if raw_key.is_empty() {
            return Err(SigningError::InvalidKey(
                "decoded Azure Shared Key must not be empty".to_string(),
            ));
        }
        let base_endpoint = self
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("https://{account}.blob.core.windows.net"));
        Ok((account, container, raw_key, base_endpoint))
    }

    /// Generate a zero-I/O Azure Shared Key Blob SAS URL (`sv=2020-12-06`) with strict base64 key and expiry bounds validation.
    pub fn sign_sas_url(
        &self,
        method: &str,
        blob_path: &str,
        expires_in_secs: u64,
        now_unix: i64,
    ) -> Result<String, SigningError> {
        validate_expires_in_secs(expires_in_secs)?;
        let (account, container, raw_key, base_endpoint) = self.validate_base()?;
        let trimmed_blob = blob_path.trim_start_matches('/');
        if trimmed_blob.is_empty() {
            return Err(SigningError::InvalidInput(
                "empty Azure blob_path".to_string(),
            ));
        }

        let start_dt = parse_unix_timestamp(now_unix)?;
        let expiry_unix = now_unix
            .checked_add(expires_in_secs as i64)
            .ok_or_else(|| SigningError::InvalidExpiry("expiry timestamp overflow".to_string()))?;
        let expiry_dt = parse_unix_timestamp(expiry_unix)
            .map_err(|_| SigningError::InvalidExpiry("invalid expiry timestamp".to_string()))?;
        let st = start_dt.format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let se = expiry_dt.format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let sp = match method.trim().to_ascii_uppercase().as_str() {
            "PUT" | "POST" => "cw",
            "DELETE" => "d",
            _ => "r",
        };
        let sv = "2020-12-06";
        let sr = "b";
        let canonicalized_resource = format!("/blob/{account}/{container}/{trimmed_blob}");
        let string_to_sign = format!(
            "{sp}\n{st}\n{se}\n{canonicalized_resource}\n\n\nhttps\n{sv}\n{sr}\n\n\n\n\n\n"
        );
        let sig_bytes = hmac_sha256(&raw_key, string_to_sign.as_bytes());
        let sig_b64 = BASE64_STANDARD.encode(sig_bytes);

        let encoded_container = rfc3986_encode(container, true);
        let encoded_blob = rfc3986_encode(trimmed_blob, false);
        let query = format!(
            "sv={}&st={}&se={}&sr={sr}&sp={sp}&spr=https&sig={}",
            rfc3986_encode(sv, true),
            rfc3986_encode(&st, true),
            rfc3986_encode(&se, true),
            rfc3986_encode(&sig_b64, true)
        );
        Ok(format!(
            "{}/{encoded_container}/{encoded_blob}?{query}",
            base_endpoint.trim_end_matches('/')
        ))
    }
}

/// Verify an Azure Shared Key Blob SAS URL (`sv=2020-12-06` or `sv=2022-11-02`) offline in constant time.
pub fn verify_azure_sas_url(
    config: &AzureSasConfig,
    method: &str,
    signed_url: &str,
    now_unix: i64,
) -> Result<bool, SigningError> {
    let (account, container, raw_key, base_endpoint) = config.validate_base()?;
    let expected_origin = Url::parse(&base_endpoint).map_err(|e| {
        SigningError::InvalidInput(format!("invalid Azure endpoint `{base_endpoint}`: {e}"))
    })?;

    let upper_method = method.trim().to_ascii_uppercase();
    if upper_method.is_empty() {
        return Ok(false);
    }

    let Ok(parsed) = Url::parse(signed_url) else {
        return Ok(false);
    };
    if parsed.fragment().is_some() || !url_origin_matches(&parsed, &expected_origin) {
        return Ok(false);
    }

    let encoded_container = rfc3986_encode(container, true);
    let endpoint_prefix = expected_origin.path().trim_matches('/');
    let path_prefix = if endpoint_prefix.is_empty() {
        format!("/{encoded_container}/")
    } else {
        format!(
            "/{}/{encoded_container}/",
            rfc3986_encode(endpoint_prefix, false)
        )
    };
    let Some(raw_blob) = parsed.path().strip_prefix(&path_prefix) else {
        return Ok(false);
    };
    if raw_blob.is_empty() {
        return Ok(false);
    }
    let Ok(decoded_blob) = percent_decode_utf8(raw_blob) else {
        return Ok(false);
    };
    let trimmed_blob = decoded_blob.trim_start_matches('/');
    if trimmed_blob.is_empty() {
        return Ok(false);
    }

    let mut params: HashMap<String, String> = HashMap::new();
    for (k, v) in parsed.query_pairs() {
        let key = k.into_owned();
        if !matches!(
            key.as_str(),
            "sv" | "st"
                | "se"
                | "sr"
                | "sp"
                | "spr"
                | "sig"
                | "si"
                | "sip"
                | "ses"
                | "rscc"
                | "rscd"
                | "rsce"
                | "rscl"
                | "rsct"
        ) {
            return Ok(false);
        }
        if params.insert(key, v.into_owned()).is_some() {
            return Ok(false);
        }
    }

    let (Some(sv), Some(se), Some(sr), Some(sp), Some(sig)) = (
        params.get("sv"),
        params.get("se"),
        params.get("sr"),
        params.get("sp"),
        params.get("sig"),
    ) else {
        return Ok(false);
    };
    if sr != "b" {
        return Ok(false);
    }

    let method_allowed = match upper_method.as_str() {
        "GET" | "HEAD" => sp.contains('r'),
        "PUT" | "POST" => sp.contains('w') || sp.contains('c'),
        "DELETE" => sp.contains('d'),
        _ => false,
    };
    if !method_allowed {
        return Ok(false);
    }

    let Ok(se_dt) = DateTime::parse_from_rfc3339(se) else {
        return Ok(false);
    };
    let se_unix = se_dt.timestamp();
    if now_unix > se_unix {
        return Ok(false);
    }
    let st = params.get("st").map(String::as_str).unwrap_or("");
    if !st.is_empty() {
        let Ok(st_dt) = DateTime::parse_from_rfc3339(st) else {
            return Ok(false);
        };
        let st_unix = st_dt.timestamp();
        if now_unix < st_unix || st_unix > se_unix {
            return Ok(false);
        }
    }

    let si = params.get("si").map(String::as_str).unwrap_or("");
    let sip = params.get("sip").map(String::as_str).unwrap_or("");
    let spr = params.get("spr").map(String::as_str).unwrap_or("");
    let ses = params.get("ses").map(String::as_str).unwrap_or("");
    let rscc = params.get("rscc").map(String::as_str).unwrap_or("");
    let rscd = params.get("rscd").map(String::as_str).unwrap_or("");
    let rsce = params.get("rsce").map(String::as_str).unwrap_or("");
    let rscl = params.get("rscl").map(String::as_str).unwrap_or("");
    let rsct = params.get("rsct").map(String::as_str).unwrap_or("");

    let canonicalized_resource = format!("/blob/{account}/{container}/{trimmed_blob}");
    let string_to_sign = match sv.as_str() {
        "2020-12-06" => format!(
            "{sp}\n{st}\n{se}\n{canonicalized_resource}\n{si}\n{sip}\n{spr}\n{sv}\n{sr}\n\n{rscc}\n{rscd}\n{rsce}\n{rscl}\n{rsct}"
        ),
        "2022-11-02" => format!(
            "{sp}\n{st}\n{se}\n{canonicalized_resource}\n{si}\n{sip}\n{spr}\n{sv}\n{sr}\n\n{ses}\n{rscc}\n{rscd}\n{rsce}\n{rscl}\n{rsct}"
        ),
        _ => return Ok(false),
    };

    let Ok(decoded_sig) = BASE64_STANDARD.decode(sig.as_bytes()) else {
        return Ok(false);
    };
    let expected_sig = hmac_sha256(&raw_key, string_to_sign.as_bytes());
    Ok(constant_time_eq(&decoded_sig, &expected_sig))
}

#[derive(Clone, Debug)]
pub struct AwsSigV4HeaderConfig {
    pub service: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

pub fn sign_aws_sigv4_headers(
    config: &AwsSigV4HeaderConfig,
    method: &str,
    url: &str,
    payload: &[u8],
    content_type: &str,
    now_unix: i64,
) -> Result<HashMap<String, String>, StorageError> {
    Url::parse(url).map_err(|e| StorageError::InvalidUrl(url.to_string(), e.to_string()))?;
    let credentials = SigV4Credentials {
        service: config.service.clone(),
        region: config.region.clone(),
        access_key_id: config.access_key_id.clone(),
        secret_access_key: config.secret_access_key.clone(),
        session_token: config.session_token.clone(),
    };
    let signed = sign_headers(&credentials, method, url, payload, content_type, now_unix)
        .map_err(StorageError::Signing)?;
    Ok(signed
        .into_iter()
        .map(|(name, value)| {
            if name == "authorization" {
                ("Authorization".to_string(), value)
            } else {
                (name, value)
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sign_aws_sigv4_headers_ses_v2() {
        let config = AwsSigV4HeaderConfig {
            service: "ses".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: Some("session-token-test".to_string()),
        };
        let payload = br#"{"FromEmailAddress":"sender@example.com"}"#;
        let headers = sign_aws_sigv4_headers(
            &config,
            "POST",
            "https://email.us-east-1.amazonaws.com/v2/email/outbound-emails",
            payload,
            "application/json",
            1_700_000_000,
        )
        .expect("signing must succeed");

        assert_eq!(
            headers.get("host").expect("host header"),
            "email.us-east-1.amazonaws.com"
        );
        assert_eq!(
            headers.get("x-amz-date").expect("x-amz-date header"),
            "20231114T221320Z"
        );
        assert_eq!(
            headers
                .get("x-amz-security-token")
                .expect("security token header"),
            "session-token-test"
        );
        let auth = headers.get("Authorization").expect("Authorization header");
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20231114/us-east-1/ses/aws4_request"
        ));
        assert!(auth.contains(
            "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
        ));
        assert!(auth.ends_with(
            "Signature=b942fe705c72ba2256d03ed11e5e30b4a40778bd9c187ec872e41c940c5c45ac"
        ));
    }

    #[test]
    fn test_bounded_key_cache_ttl_eviction_and_clear() {
        let ttl = Duration::from_secs(60);
        let mut cache = BoundedKeyCache::with_limits(2, ttl);
        let t0 = Instant::now();
        let k1 = [1u8; 32];
        let k2 = [2u8; 32];
        let k3 = [3u8; 32];

        let v1 = Arc::new(10u32);
        let v2 = Arc::new(20u32);
        let v1_refreshed = Arc::new(11u32);
        let v3 = Arc::new(30u32);

        cache.insert_at(k1, Arc::clone(&v1), t0);
        assert!(Arc::ptr_eq(
            &cache.get_at(&k1, t0 + Duration::from_secs(59)).unwrap(),
            &v1
        ));
        assert!(cache.get_at(&k1, t0 + ttl).is_none());

        // Insert k2 at t0 + 30s; at t0 + 60s k1 is expired while k2 is still fresh.
        cache.insert_at(k2, Arc::clone(&v2), t0 + Duration::from_secs(30));
        cache.insert_at(k3, Arc::clone(&v3), t0 + ttl);
        assert!(!cache.entries.contains_key(&k1));
        assert_eq!(cache.entries.len(), 2);
        assert_eq!(cache.order.len(), 2);
        assert!(Arc::ptr_eq(&cache.get_at(&k2, t0 + ttl).unwrap(), &v2));
        assert!(Arc::ptr_eq(&cache.get_at(&k3, t0 + ttl).unwrap(), &v3));

        // FIFO eviction removes the oldest fresh entry (k2) once at capacity.
        cache.insert_at(k1, Arc::clone(&v1_refreshed), t0 + Duration::from_secs(70));
        assert!(cache.get_at(&k2, t0 + Duration::from_secs(70)).is_none());
        assert!(Arc::ptr_eq(
            &cache.get_at(&k1, t0 + Duration::from_secs(70)).unwrap(),
            &v1_refreshed
        ));

        // Re-inserting an expired key replaces the old Arc rather than returning it.
        let v1_new = Arc::new(12u32);
        let stored = cache.insert_at(k1, Arc::clone(&v1_new), t0 + Duration::from_secs(200));
        assert!(Arc::ptr_eq(&stored, &v1_new));
        assert_eq!(cache.entries.len(), 1);

        cache.clear();
        assert!(cache.entries.is_empty());
        assert!(cache.order.is_empty());

        let test_pem = concat!(
            "-----BEGIN PRIVATE KEY-----\n",
            "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDJTl8KiBfisWRw\n",
            "nP4tfbLiOa0io1rTfTen2IIYQgek3ET1isNNTWqeWSaD8mzOrVlLZlAaDZopzq4Z\n",
            "jzLNq9uwIDWPuCzZIVMIAGDpcI+cAuofDs9FGRh3x5fO78Z0ch4tfwAh3SZpcu4P\n",
            "LqPpU1FwvhfHftK5UdM0LHW57xhPPzu+lfVuBH8fRULmrqQJvDpcwb0QZtHCTs/z\n",
            "VWbLGhl1XCLUEI/95CnOVctJHeckgJL5chUXxDoXpZGyFfv8qz832BgO3LN7Hnn1\n",
            "w9gLsidb94Bmq/kA49esiXDECgcBSRgZmpYSOZOwibU9RI3nFtNGb6IpGiXhiqI9\n",
            "ci5V3jtFAgMBAAECggEAAN/7ltGaSqh3xdB5tUlUQiEjhMQTGTHm+N2tuCA4FH8k\n",
            "zL4XILBbjhAAgB2uQNvrY290Frm94gA2s5s2CpRGiTdT4pWABoGRTz1HE5r6sJls\n",
            "v7SLgn96ekW+i2DCW9gMZOXOhDw3F/9/q3yXWwzjjKyhyFpLSQNVnBXqb5m1lwXy\n",
            "M9Eej90qFDr3Or+Y+Met0LEvt3E+tYuPjVlLTmQFjZOTCB/Kqudq3mkUG8G9cV6Y\n",
            "YNN+RXjsHj7xsL3Rp+V6vua3B3hWjSnsqpl1u0CD0fBDOrbie2yCmK4n7C/0Hi7H\n",
            "wwZoSGXR+y0hdMEXuZXX0iXjv3pFBvr7+RQwxWggAQKBgQDo8f2xFAUIUVH7t6Rm\n",
            "nSN2XbVqOl2vdR47yoYS5HOxjgQtmgMqHQ4eusVIVirSStyGMs49ZtVGiL4cYqxs\n",
            "vECXDHyiL3dPCcSS8MkzYcGv5QjXsuQLHvp4my2REWNB9RVCADslTIetMEFoFm0T\n",
            "GvQz+RMvyJoGZl26mchwFGldRQKBgQDdOsGlqtjSc+TQ5q5YtZ0+phIzPZ1usbN4\n",
            "qdjEYp5SCGNU2/AFayqKSPgD/ulMtdiXzA2qK4I9h5xmRE/A/FJVhW66S29+6CAP\n",
            "/EGtfAYdFozsaZpjxCpYszagGVBnvViv9Y4KWUeyhN1lwfkbTLZ0jIiICt4Vp3Ci\n",
            "5k6Vp2RGAQKBgA/6IQtXMy0p3rSkGNuM5ZTFwp6hmDFjmApDzsRW9PR1qCW0jYkC\n",
            "6ygCaWuXtWItDkkKDQk7F1+6G0f5IJhopQl3Ksk49jbulZP6feJPTyiQTfX1aBy3\n",
            "KDjDc/GiPquUcrvPJj9dq2Seja3k8+A+lgdGiyFY4e+Ub9NPnubJD5z9AoGBALeA\n",
            "2kmpykne2eixv+JTWwgxRp18OU8tVTn8YJKdXsear5IfERvdhZ7I4fimhCweFnfr\n",
            "SVZi2phhGUj21tS0NzM7B9q9YdF5h8barjvRyVxtbR1YhzjD6YBDv0bTWI+ETsE9\n",
            "xMEuxzr73I1gdVnAqwNH4qQ9p3N8vQBSWtLl01YBAoGBAND7MuyVNdG+9pGItdFt\n",
            "k9pz3Vc9t+8Fn31K9HldC9ejmnBapfkgwLdJemLQaqAs6tkbG2ajlCqv7Y4ZAARc\n",
            "qkcDJbfy9jP/h7kvb/UNP21SxDscrKTAczxEm7PiTk3HPNOwx3/N6tPc+5HhR8LR\n",
            "8OwWavCVE6HreFLFfrEAgSgF\n",
            "-----END PRIVATE KEY-----\n"
        );
        let priv_key = parse_rsa_private_key(test_pem).expect("parse test RSA key");
        let pub_key = PublicKey::from(&priv_key);
        RSA_SIGNING_KEY_CACHE
            .write()
            .unwrap()
            .insert(k1, Arc::new(SigningKey::<Sha256>::new(priv_key)));
        RSA_VERIFYING_KEY_CACHE
            .write()
            .unwrap()
            .insert(k1, Arc::new(VerifyingKey::<Sha256>::new(pub_key)));
        assert!(
            RSA_SIGNING_KEY_CACHE
                .read()
                .unwrap()
                .entries
                .contains_key(&k1)
        );
        assert!(
            RSA_VERIFYING_KEY_CACHE
                .read()
                .unwrap()
                .entries
                .contains_key(&k1)
        );

        clear_rsa_key_cache();
        assert!(RSA_SIGNING_KEY_CACHE.read().unwrap().entries.is_empty());
        assert!(RSA_VERIFYING_KEY_CACHE.read().unwrap().entries.is_empty());
    }

    #[test]
    fn test_build_sign_blob_request_sets_30s_timeout() {
        let client = select_iam_http_client("http://127.0.0.1:9");
        let req = build_sign_blob_request(
            &client,
            "http://127.0.0.1:9/v1/projects/-/serviceAccounts/sa@example.com:signBlob",
            "cGF5bG9hZA==",
            Some("tok-123"),
            Some("  quota-proj  "),
        )
        .build()
        .expect("build signBlob request");
        assert_eq!(req.timeout(), Some(&Duration::from_secs(30)));
        assert_eq!(
            req.headers().get("authorization").unwrap(),
            "Bearer tok-123"
        );
        assert_eq!(
            req.headers().get("x-goog-user-project").unwrap(),
            "quota-proj"
        );
    }
}
