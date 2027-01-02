//! Native Oracle Cloud Infrastructure (OCI) Object Storage v2 REST backend, PAR URL builder, and Cavage RSA-SHA256 signing.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use aws_lc_rs::rsa::KeyPair as RsaKeyPair;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::stream::{BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path as StorePath;
use object_store::{
    Attribute, AttributeValue, Attributes, CopyMode, CopyOptions, GetOptions, GetRange, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, RenameTargetMode,
    Result as StoreResult, UploadPart,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;
use vertebra_core::TlsProfile;
use vertebra_core::util::{constant_time_eq, url_is_local_endpoint};

use crate::signing::{
    MAX_CONTROL_PLANE_RESPONSE_BYTES, SigningError, cached_rsa_signing_key, format_host_with_port,
    parse_unix_timestamp, read_bounded_response_bytes, rfc3986_encode, sign_rsa_pkcs1_sha256,
    url_origin_matches, validate_expires_in_secs,
};
use crate::store::{
    HttpTimeoutConfig, MultipartCondition, StorageError, redact_url_for_error, select_http_client,
    validate_object_path, validate_tls_profile_endpoint,
};

pub use crate::store::{R2_UNIFORM_PART_SIZE, chunk_uniform_parts};

/// Base64 SHA-256 of an empty 0-byte body (`""`), required by OCI on 0-byte `POST`/`PUT` requests.
pub const EMPTY_BODY_SHA256_BASE64: &str = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=";

/// Compute the Base64-encoded SHA-256 digest of `body`.
pub fn sha256_base64(body: &[u8]) -> String {
    if body.is_empty() {
        return EMPTY_BODY_SHA256_BASE64.to_string();
    }
    let mut hasher = Sha256::new();
    hasher.update(body);
    BASE64_STANDARD.encode(hasher.finalize())
}

/// Access permission for a dynamic object-scoped OCI Pre-Authenticated Request (PAR).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OciParAccessType {
    ObjectRead,
    ObjectWrite,
    ObjectReadWrite,
}

impl OciParAccessType {
    pub const fn as_oci_str(self) -> &'static str {
        match self {
            Self::ObjectRead => "ObjectRead",
            Self::ObjectWrite => "ObjectWrite",
            Self::ObjectReadWrite => "ObjectReadWrite",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, StorageError> {
        match raw.trim() {
            "ObjectRead" => Ok(Self::ObjectRead),
            "ObjectWrite" => Ok(Self::ObjectWrite),
            "ObjectReadWrite" => Ok(Self::ObjectReadWrite),
            other => Err(StorageError::InvalidInput(format!(
                "unsupported OCI PAR access_type `{other}`; expected ObjectRead, ObjectWrite, or ObjectReadWrite"
            ))),
        }
    }

    pub fn from_http_method(method: &str) -> Result<Self, StorageError> {
        match method.trim().to_ascii_uppercase().as_str() {
            "GET" | "HEAD" => Ok(Self::ObjectRead),
            "PUT" | "POST" => Ok(Self::ObjectWrite),
            other => Err(StorageError::InvalidInput(format!(
                "unsupported HTTP method `{other}` for dynamic OCI PAR; expected GET, HEAD, PUT, or POST"
            ))),
        }
    }
}

/// Metadata and presigned URL returned when creating a dynamic OCI Pre-Authenticated Request (PAR).
#[derive(Clone, PartialEq, Eq)]
pub struct OciParResult {
    pub id: String,
    pub name: String,
    pub access_uri: String,
    pub url: String,
    pub object_name: String,
    pub access_type: String,
    pub time_created: Option<String>,
    pub time_expires: String,
}

impl fmt::Debug for OciParResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OciParResult")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("access_uri", &"<redacted>")
            .field("url", &"<redacted>")
            .field("object_name", &self.object_name)
            .field("access_type", &self.access_type)
            .field("time_created", &self.time_created)
            .field("time_expires", &self.time_expires)
            .finish()
    }
}

#[derive(Serialize)]
struct OciCreateParRequest<'a> {
    name: &'a str,
    #[serde(rename = "objectName")]
    object_name: &'a str,
    #[serde(rename = "accessType")]
    access_type: &'a str,
    #[serde(rename = "timeExpires")]
    time_expires: &'a str,
}

#[derive(Deserialize)]
struct OciCreateParResponse {
    id: String,
    name: String,
    #[serde(rename = "accessUri")]
    access_uri: String,
    #[serde(rename = "objectName", default)]
    object_name: Option<String>,
    #[serde(rename = "accessType")]
    access_type: String,
    #[serde(rename = "timeCreated", default)]
    time_created: Option<String>,
    #[serde(rename = "timeExpires")]
    time_expires: String,
}

static OCI_PAR_NAME_SEQ: AtomicU64 = AtomicU64::new(1);

/// Configuration for building an OCI Object Storage Pre-Authenticated Request (PAR) URL.
#[derive(Clone, PartialEq, Eq)]
pub struct OciParConfig {
    pub region: String,
    pub namespace: String,
    pub bucket: String,
    pub par_token: String,
    pub endpoint: Option<String>,
}

impl fmt::Debug for OciParConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OciParConfig")
            .field("region", &self.region)
            .field("namespace", &self.namespace)
            .field("bucket", &self.bucket)
            .field("par_token", &"<redacted>")
            .field(
                "endpoint",
                &self.endpoint.as_deref().map(redact_url_for_error),
            )
            .finish()
    }
}

fn normalize_oci_par_token(par_token: &str) -> Result<String, SigningError> {
    let trimmed = par_token.trim().trim_matches('/');
    let raw = trimmed
        .strip_prefix("p/")
        .unwrap_or(trimmed)
        .trim_matches('/');
    if raw.is_empty() {
        return Err(SigningError::InvalidKey(
            "OCI PAR token must not be empty".to_string(),
        ));
    }
    Ok(rfc3986_encode(raw, true))
}

fn resolve_oci_par_base_endpoint(config: &OciParConfig) -> Result<String, SigningError> {
    if let Some(ep) = config
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Url::parse(ep).map_err(|e| {
            SigningError::InvalidInput(format!(
                "invalid OCI endpoint `{}`: {e}",
                redact_url_for_error(ep)
            ))
        })?;
        Ok(ep.trim_end_matches('/').to_string())
    } else {
        let region = config.region.trim();
        if region.is_empty() {
            return Err(SigningError::InvalidInput("empty OCI region".to_string()));
        }
        Ok(format!("https://objectstorage.{region}.oraclecloud.com"))
    }
}

fn validate_oci_par_config(
    config: &OciParConfig,
) -> Result<(String, String, String, String), SigningError> {
    let encoded_token = normalize_oci_par_token(&config.par_token)?;
    let namespace = config.namespace.trim();
    if namespace.is_empty() {
        return Err(SigningError::InvalidInput(
            "empty OCI namespace".to_string(),
        ));
    }
    let bucket = config.bucket.trim();
    if bucket.is_empty() {
        return Err(SigningError::InvalidInput("empty OCI bucket".to_string()));
    }
    let base_endpoint = resolve_oci_par_base_endpoint(config)?;
    Ok((
        encoded_token,
        namespace.to_string(),
        bucket.to_string(),
        base_endpoint,
    ))
}

/// Construct a deterministic OCI Object Storage Pre-Authenticated Request (PAR) URL with RFC 3986 key escaping and expiry bounds check.
pub fn build_oci_par_url(
    config: &OciParConfig,
    object_key: &str,
    expires_in_secs: u64,
) -> Result<String, SigningError> {
    validate_expires_in_secs(expires_in_secs)?;
    let (encoded_token, namespace, bucket, base_endpoint) = validate_oci_par_config(config)?;
    let trimmed_key = object_key.trim_start_matches('/');
    if trimmed_key.is_empty() {
        return Err(SigningError::InvalidInput(
            "empty OCI object_key".to_string(),
        ));
    }

    let encoded_ns = rfc3986_encode(&namespace, true);
    let encoded_bkt = rfc3986_encode(&bucket, true);
    let encoded_key = rfc3986_encode(trimmed_key, true);

    Ok(format!(
        "{base_endpoint}/p/{encoded_token}/n/{encoded_ns}/b/{encoded_bkt}/o/{encoded_key}"
    ))
}

fn parse_oci_par_segments(
    url: &str,
    base_endpoint: &str,
    reject_query_and_origin: bool,
) -> Result<Option<[String; 4]>, SigningError> {
    let expected_origin = Url::parse(base_endpoint).map_err(|e| {
        SigningError::InvalidInput(format!(
            "invalid OCI endpoint `{}`: {e}",
            redact_url_for_error(base_endpoint)
        ))
    })?;
    let Ok(parsed) = Url::parse(url) else {
        return Ok(None);
    };
    if reject_query_and_origin
        && (parsed.query().is_some()
            || parsed.fragment().is_some()
            || !url_origin_matches(&parsed, &expected_origin))
    {
        return Ok(None);
    }
    let expected_prefix = expected_origin.path().trim_end_matches('/');
    let Some(rel_path) = parsed.path().strip_prefix(expected_prefix) else {
        return Ok(None);
    };
    let segs: Vec<&str> = rel_path.split('/').collect();
    if segs.len() != 9
        || !segs[0].is_empty()
        || segs[1] != "p"
        || segs[3] != "n"
        || segs[5] != "b"
        || segs[7] != "o"
    {
        return Ok(None);
    }
    Ok(Some([
        segs[2].to_string(),
        segs[4].to_string(),
        segs[6].to_string(),
        segs[8].to_string(),
    ]))
}

/// Verify an OCI Object Storage Pre-Authenticated Request (PAR) URL in constant time.
pub fn verify_oci_par_url(
    url: &str,
    config: &OciParConfig,
    object_key: &str,
    expires_at_unix: Option<i64>,
    now_unix: i64,
) -> Result<bool, SigningError> {
    let (encoded_token, namespace, bucket, base_endpoint) = validate_oci_par_config(config)?;
    let trimmed_key = object_key.trim_start_matches('/');
    if trimmed_key.is_empty() {
        return Err(SigningError::InvalidInput(
            "empty OCI object_key".to_string(),
        ));
    }
    if let Some(exp) = expires_at_unix
        && now_unix > exp
    {
        return Ok(false);
    }
    let Some([tok, ns, bkt, key]) = parse_oci_par_segments(url, &base_endpoint, true)? else {
        return Ok(false);
    };
    let encoded_ns = rfc3986_encode(&namespace, true);
    let encoded_bkt = rfc3986_encode(&bucket, true);
    let encoded_key = rfc3986_encode(trimmed_key, true);
    Ok(constant_time_eq(tok.as_bytes(), encoded_token.as_bytes())
        & constant_time_eq(ns.as_bytes(), encoded_ns.as_bytes())
        & constant_time_eq(bkt.as_bytes(), encoded_bkt.as_bytes())
        & constant_time_eq(key.as_bytes(), encoded_key.as_bytes()))
}

#[cfg(feature = "pyo3")]
pub(crate) fn extract_oci_par_object_key(
    url: &str,
    config: &OciParConfig,
) -> Result<Option<String>, SigningError> {
    let (_, _, _, base_endpoint) = validate_oci_par_config(config)?;
    let Some([_, _, _, key_seg]) = parse_oci_par_segments(url, &base_endpoint, false)? else {
        return Ok(None);
    };
    if key_seg.is_empty() {
        return Ok(None);
    }
    let Ok(decoded) = vertebra_core::util::percent_decode_strict(&key_seg) else {
        return Ok(None);
    };
    Ok((!decoded.trim_start_matches('/').is_empty()).then(|| decoded.into_owned()))
}

/// OCI `draft-cavage-http-signatures-08` credentials.
#[derive(Clone)]
pub struct OciCavageCredentials {
    pub tenancy_ocid: String,
    pub user_ocid: String,
    pub fingerprint: String,
    pub private_key_pem: String,
}

impl fmt::Debug for OciCavageCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OciCavageCredentials")
            .field("tenancy_ocid", &self.tenancy_ocid)
            .field("user_ocid", &self.user_ocid)
            .field("fingerprint", &self.fingerprint)
            .field("private_key_pem", &"<redacted>")
            .finish()
    }
}

impl OciCavageCredentials {
    /// Return the OCI `keyId` string (`{tenancy_ocid}/{user_ocid}/{fingerprint}`).
    pub fn key_id(&self) -> String {
        if self.tenancy_ocid.starts_with("ST$") {
            return format!("{}/{}", self.tenancy_ocid, self.fingerprint);
        }
        format!(
            "{}/{}/{}",
            self.tenancy_ocid, self.user_ocid, self.fingerprint
        )
    }

    fn validate_identity(&self) -> Result<(), SigningError> {
        if self.tenancy_ocid.trim().is_empty() || self.fingerprint.trim().is_empty() {
            return Err(SigningError::InvalidKey(
                "missing OCI tenancy_ocid or fingerprint".to_string(),
            ));
        }
        if !self.tenancy_ocid.starts_with("ST$") && self.user_ocid.trim().is_empty() {
            return Err(SigningError::InvalidKey(
                "missing OCI user_ocid".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct PreparedOciCredentials {
    key_id: String,
    signing_key: Arc<RsaKeyPair>,
}

impl fmt::Debug for PreparedOciCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedOciCredentials")
            .field("key_id", &self.key_id)
            .field("signing_key", &"<redacted>")
            .finish()
    }
}

impl PreparedOciCredentials {
    fn from_credentials(creds: &OciCavageCredentials) -> Result<Self, SigningError> {
        creds.validate_identity()?;
        let signing_key = cached_rsa_signing_key(&creds.private_key_pem)?;
        Ok(Self {
            key_id: creds.key_id(),
            signing_key,
        })
    }
}

/// Signed HTTP headers produced by `sign_oci_request_headers` and `sign_oci_cavage_request`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OciSignedHeaders {
    pub authorization: String,
    pub date: String,
    pub host: String,
    pub x_content_sha256: Option<String>,
    pub content_type: Option<String>,
    pub content_length: Option<String>,
}

fn sign_oci_request_headers_with_key(
    key_id: &str,
    signing_key: &RsaKeyPair,
    method: &str,
    url_str: &str,
    body: Option<&[u8]>,
    content_type: Option<&str>,
    now_unix: i64,
) -> Result<OciSignedHeaders, SigningError> {
    let parsed = Url::parse(url_str).map_err(|e| {
        SigningError::InvalidInput(format!(
            "invalid OCI URL `{}`: {e}",
            redact_url_for_error(url_str)
        ))
    })?;
    let host_only = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| SigningError::InvalidInput("missing OCI host".to_string()))?;
    let host = format_host_with_port(&parsed, host_only);
    let date_hdr = parse_unix_timestamp(now_unix)?
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();

    let method_lower = method.trim().to_ascii_lowercase();
    let path_and_query = match parsed.query() {
        Some(q) if !q.is_empty() => format!("{}?{}", parsed.path(), q),
        _ => parsed.path().to_string(),
    };

    let is_write = matches!(method.trim().to_ascii_uppercase().as_str(), "PUT" | "POST");
    let (headers_list, signing_string, x_sha, c_type, c_len) = if is_write {
        let payload = body.unwrap_or(&[]);
        let body_sha = sha256_base64(payload);
        let ct = content_type
            .unwrap_or("application/octet-stream")
            .to_string();
        let cl = payload.len().to_string();
        let signing_str = format!(
            "(request-target): {method_lower} {path_and_query}\ndate: {date_hdr}\nhost: {host}\nx-content-sha256: {body_sha}\ncontent-type: {ct}\ncontent-length: {cl}"
        );
        (
            "(request-target) date host x-content-sha256 content-type content-length",
            signing_str,
            Some(body_sha),
            Some(ct),
            Some(cl),
        )
    } else {
        let signing_str = format!(
            "(request-target): {method_lower} {path_and_query}\ndate: {date_hdr}\nhost: {host}"
        );
        ("(request-target) date host", signing_str, None, None, None)
    };

    let sig_bytes = sign_rsa_pkcs1_sha256(signing_key, signing_string.as_bytes())?;
    let sig_b64 = BASE64_STANDARD.encode(sig_bytes);
    let authorization = format!(
        "Signature version=\"1\",keyId=\"{key_id}\",algorithm=\"rsa-sha256\",headers=\"{headers_list}\",signature=\"{sig_b64}\""
    );

    Ok(OciSignedHeaders {
        authorization,
        date: date_hdr,
        host,
        x_content_sha256: x_sha,
        content_type: c_type,
        content_length: c_len,
    })
}

/// Sign an OCI REST v2 HTTP request target and headers using `draft-cavage-http-signatures-08` (`rsa-sha256`).
pub fn sign_oci_request_headers(
    creds: &OciCavageCredentials,
    method: &str,
    url_str: &str,
    body: Option<&[u8]>,
    content_type: Option<&str>,
    now_unix: i64,
) -> Result<OciSignedHeaders, SigningError> {
    creds.validate_identity()?;
    let signing_key = cached_rsa_signing_key(&creds.private_key_pem)?;
    sign_oci_request_headers_with_key(
        &creds.key_id(),
        &signing_key,
        method,
        url_str,
        body,
        content_type,
        now_unix,
    )
}

/// Sign an OCI REST v2 HTTP request using `draft-cavage-http-signatures-08` (`rsa-sha256`).
pub fn sign_oci_cavage_request(
    creds: &OciCavageCredentials,
    method: &str,
    url_str: &str,
    body: Option<&[u8]>,
    content_type: Option<&str>,
    now_unix: i64,
) -> Result<OciSignedHeaders, StorageError> {
    sign_oci_request_headers(creds, method, url_str, body, content_type, now_unix)
        .map_err(StorageError::from)
}

#[derive(Serialize)]
struct OciCreateMultipartRequest<'a> {
    object: &'a str,
}

#[derive(Deserialize)]
struct OciCreateMultipartResponse {
    #[serde(rename = "uploadId")]
    upload_id: String,
}

#[derive(Serialize)]
struct OciCommitPartDetail<'a> {
    #[serde(rename = "partNum")]
    part_num: usize,
    etag: &'a str,
}

#[derive(Serialize)]
struct OciCommitMultipartRequest<'a> {
    #[serde(rename = "partsToCommit")]
    parts_to_commit: Vec<OciCommitPartDetail<'a>>,
}

#[derive(Serialize)]
struct OciCopyObjectRequest<'a> {
    #[serde(rename = "sourceObjectName")]
    source_object_name: &'a str,
    #[serde(rename = "destinationRegion")]
    destination_region: &'a str,
    #[serde(rename = "destinationNamespace")]
    destination_namespace: &'a str,
    #[serde(rename = "destinationBucket")]
    destination_bucket: &'a str,
    #[serde(rename = "destinationObjectName")]
    destination_object_name: &'a str,
    #[serde(
        rename = "destinationObjectIfNoneMatchETag",
        skip_serializing_if = "Option::is_none"
    )]
    destination_if_none_match_etag: Option<&'a str>,
}

#[derive(Serialize)]
struct OciRenameObjectRequest<'a> {
    #[serde(rename = "sourceName")]
    source_name: &'a str,
    #[serde(rename = "newName")]
    new_name: &'a str,
    #[serde(
        rename = "newObjIfNoneMatchETag",
        skip_serializing_if = "Option::is_none"
    )]
    new_obj_if_none_match_etag: Option<&'a str>,
}

#[derive(Deserialize)]
struct OciWorkRequest {
    status: String,
}

#[derive(Deserialize)]
struct OciWorkRequestError {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

/// Initial delay between OCI work request status polls.
const OCI_WORK_REQUEST_INITIAL_BACKOFF: Duration = Duration::from_millis(50);
/// Upper bound on the delay between OCI work request status polls.
const OCI_WORK_REQUEST_MAX_BACKOFF: Duration = Duration::from_secs(1);
/// Overall deadline for an OCI work request to reach a terminal state.
const OCI_WORK_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Deserialize)]
struct OciListObjectsResponse {
    #[serde(default)]
    objects: Vec<OciObjectSummary>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(rename = "nextStartWith", default)]
    next_start_with: Option<String>,
}

#[derive(Deserialize)]
struct OciObjectSummary {
    name: String,
    size: Option<u64>,
    etag: Option<String>,
    #[serde(rename = "timeCreated", default)]
    time_created: Option<String>,
    #[serde(rename = "timeModified", default)]
    time_modified: Option<String>,
}

const OCI_GET_RANGES_CONCURRENCY: usize = 16;

fn oci_err(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> object_store::Error {
    object_store::Error::Generic {
        store: "OCI",
        source: source.into(),
    }
}

fn header_str(headers: &reqwest::header::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string)
}

fn oci_summary_to_meta(obj: OciObjectSummary) -> StoreResult<ObjectMeta> {
    Ok(ObjectMeta {
        location: parse_oci_store_path(&obj.name)?,
        last_modified: parse_http_timestamp(
            obj.time_modified.as_deref().or(obj.time_created.as_deref()),
        ),
        size: obj.size.unwrap_or(0),
        e_tag: obj.etag,
        version: None,
    })
}

fn parse_http_timestamp(raw: Option<&str>) -> DateTime<Utc> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Utc::now();
    };
    DateTime::parse_from_rfc2822(val)
        .or_else(|_| DateTime::parse_from_rfc3339(val))
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

fn parse_content_range_header(raw: &str) -> Option<(Range<u64>, u64)> {
    let rest = raw.trim().strip_prefix("bytes ")?;
    let (span, total_str) = rest.split_once('/')?;
    let (start_str, end_str) = span.split_once('-')?;
    let start = start_str.trim().parse::<u64>().ok()?;
    let end_inclusive = end_str.trim().parse::<u64>().ok()?;
    let total = total_str.trim().parse::<u64>().ok()?;
    let end_exclusive = end_inclusive.checked_add(1)?;
    (start <= end_exclusive).then_some((start..end_exclusive, total))
}

fn extract_oci_response_attributes(headers: &reqwest::header::HeaderMap) -> Attributes {
    let mut attrs = Attributes::new();
    if let Some(ct) = headers.get("content-type").and_then(|v| v.to_str().ok()) {
        attrs.insert(Attribute::ContentType, AttributeValue::from(ct.to_string()));
    }
    for (name, val) in headers {
        if let Some(meta_key) = name.as_str().strip_prefix("opc-meta-")
            && !meta_key.is_empty()
            && let Ok(val_str) = val.to_str()
        {
            attrs.insert(
                Attribute::Metadata(meta_key.to_string().into()),
                AttributeValue::from(val_str.to_string()),
            );
        }
    }
    attrs
}

fn apply_put_attributes_to_request(
    mut req: reqwest::RequestBuilder,
    attrs: &Attributes,
) -> reqwest::RequestBuilder {
    for (key, val) in attrs.iter() {
        if let Attribute::Metadata(meta_key) = key {
            let hdr_name = format!("opc-meta-{}", meta_key.as_ref());
            req = req.header(hdr_name, val.as_ref());
        }
    }
    req
}

fn parse_oci_store_path(raw: &str) -> StoreResult<StorePath> {
    StorePath::parse(raw).map_err(oci_err)
}

/// Native OCI Object Storage REST API v2 implementation (`/n/{ns}/b/{bucket}/o/{object}`).
#[derive(Clone, Debug)]
pub struct OciObjectStore {
    namespace: String,
    bucket: String,
    region: String,
    endpoint: String,
    credentials: Option<PreparedOciCredentials>,
    tls_profile: TlsProfile,
    client: reqwest::Client,
}

impl fmt::Display for OciObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "OciObjectStore(namespace={}, bucket={}, endpoint={})",
            self.namespace, self.bucket, self.endpoint
        )
    }
}

fn is_cleartext_http_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim();
    Url::parse(trimmed)
        .ok()
        .is_some_and(|u| u.scheme() == "http")
        || trimmed
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
}

fn is_dot_or_encoded_dot_segment(seg: &str) -> bool {
    seg == "."
        || seg == ".."
        || seg.eq_ignore_ascii_case("%2e")
        || seg.eq_ignore_ascii_case("%2e%2e")
        || seg.eq_ignore_ascii_case(".%2e")
        || seg.eq_ignore_ascii_case("%2e.")
}

fn validate_and_join_oci_par_access_uri(
    endpoint: &str,
    raw_access_uri: &str,
) -> Result<(String, String), StorageError> {
    let invalid_err = || {
        StorageError::Signing(
            "OCI CreatePreauthenticatedRequest returned an invalid accessUri; expected /p/... relative path"
                .to_string(),
        )
    };
    let access_uri = raw_access_uri.trim().to_string();
    let Some(rest) = access_uri.strip_prefix("/p/") else {
        return Err(invalid_err());
    };
    if rest.is_empty()
        || rest.starts_with('/')
        || access_uri.contains("://")
        || access_uri
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '?' | '#' | '\\'))
    {
        return Err(invalid_err());
    }
    if access_uri.split('/').any(is_dot_or_encoded_dot_segment) {
        return Err(invalid_err());
    }
    let base = Url::parse(endpoint).map_err(|_| invalid_err())?;
    let url = format!("{endpoint}{access_uri}");
    let joined = Url::parse(&url).map_err(|_| invalid_err())?;
    let expected_prefix = format!("{}/p/", base.path().trim_end_matches('/'));
    if !url_origin_matches(&joined, &base)
        || joined.query().is_some()
        || joined.fragment().is_some()
        || !joined.path().starts_with(&expected_prefix)
    {
        return Err(invalid_err());
    }
    Ok((access_uri, url))
}

impl OciObjectStore {
    pub fn new(
        namespace: String,
        bucket: String,
        region: String,
        endpoint: Option<String>,
        credentials: Option<OciCavageCredentials>,
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
    ) -> Result<Self, StorageError> {
        Self::new_with_allow_http(
            namespace,
            bucket,
            region,
            endpoint,
            credentials,
            false,
            tls_profile,
            timeouts,
        )
    }

    pub fn new_with_allow_http(
        namespace: String,
        bucket: String,
        region: String,
        endpoint: Option<String>,
        credentials: Option<OciCavageCredentials>,
        allow_http: bool,
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
    ) -> Result<Self, StorageError> {
        let namespace = namespace.trim().to_string();
        if namespace.is_empty() {
            return Err(StorageError::InvalidInput(
                "empty OCI namespace".to_string(),
            ));
        }
        let bucket = bucket.trim().to_string();
        if bucket.is_empty() {
            return Err(StorageError::InvalidInput("empty OCI bucket".to_string()));
        }
        let region = region.trim().to_string();
        let explicit_endpoint = endpoint
            .map(|ep| ep.trim().to_string())
            .filter(|ep| !ep.is_empty());
        let resolved_endpoint = match explicit_endpoint {
            Some(ep) => ep.trim_end_matches('/').to_string(),
            None => {
                if region.is_empty() {
                    return Err(StorageError::InvalidInput("empty OCI region".to_string()));
                }
                format!("https://objectstorage.{region}.oraclecloud.com")
            }
        };
        let parsed_endpoint = Url::parse(&resolved_endpoint).map_err(|e| {
            StorageError::InvalidInput(format!(
                "invalid OCI endpoint `{}`: {e}",
                redact_url_for_error(&resolved_endpoint)
            ))
        })?;
        if !matches!(parsed_endpoint.scheme(), "http" | "https")
            || parsed_endpoint.host_str().is_none_or(str::is_empty)
            || parsed_endpoint.query().is_some()
            || parsed_endpoint.fragment().is_some()
        {
            return Err(StorageError::InvalidInput(format!(
                "OCI endpoint `{}` must use http:// or https:// with a valid host and no query or fragment",
                redact_url_for_error(&resolved_endpoint)
            )));
        }
        validate_tls_profile_endpoint(tls_profile, allow_http, Some(resolved_endpoint.as_str()))?;
        if is_cleartext_http_endpoint(&resolved_endpoint)
            && !allow_http
            && !url_is_local_endpoint(&resolved_endpoint)
        {
            return Err(StorageError::InvalidInput(format!(
                "cleartext http:// OCI endpoint `{}` requires allow_http='true'",
                redact_url_for_error(&resolved_endpoint)
            )));
        }
        let prepared_creds = credentials
            .as_ref()
            .map(PreparedOciCredentials::from_credentials)
            .transpose()
            .map_err(StorageError::from)?;
        let client = select_http_client(&resolved_endpoint, tls_profile, timeouts)?;
        Ok(Self {
            namespace,
            bucket,
            region,
            endpoint: resolved_endpoint,
            credentials: prepared_creds,
            tls_profile,
            client,
        })
    }

    pub const fn tls_profile(&self) -> TlsProfile {
        self.tls_profile
    }

    pub fn object_url(&self, location: &StorePath) -> String {
        let encoded_name = rfc3986_encode(location.as_ref(), true);
        format!(
            "{}/n/{}/b/{}/o/{encoded_name}",
            self.endpoint, self.namespace, self.bucket
        )
    }

    pub fn par_url(&self, token_id: &str, location: &StorePath) -> String {
        let trimmed = token_id.trim().trim_matches('/');
        let raw_tok = trimmed
            .strip_prefix("p/")
            .unwrap_or(trimmed)
            .trim_matches('/');
        let encoded_tok = rfc3986_encode(raw_tok, true);
        let encoded_name = rfc3986_encode(location.as_ref(), true);
        format!(
            "{}/p/{encoded_tok}/n/{}/b/{}/o/{encoded_name}",
            self.endpoint, self.namespace, self.bucket
        )
    }

    pub fn par_create_url(&self) -> String {
        format!(
            "{}/n/{}/b/{}/p/",
            self.endpoint,
            rfc3986_encode(&self.namespace, true),
            rfc3986_encode(&self.bucket, true)
        )
    }

    /// Create a dynamic object-scoped, time-bounded OCI Pre-Authenticated Request via `POST /n/{ns}/b/{bucket}/p/`.
    pub async fn create_par(
        &self,
        object_path: &str,
        access_type: OciParAccessType,
        expires_in_secs: u64,
        now_unix: i64,
        name: Option<&str>,
    ) -> Result<OciParResult, StorageError> {
        if self.credentials.is_none() {
            return Err(StorageError::InvalidInput(
                "OCI Cavage credentials are required to create dynamic PARs".to_string(),
            ));
        }
        validate_expires_in_secs(expires_in_secs).map_err(StorageError::from)?;
        let normalized_path = validate_object_path(object_path)?;
        let object_name = normalized_path.as_ref();

        let expiry_unix = now_unix
            .checked_add(expires_in_secs as i64)
            .ok_or_else(|| {
                StorageError::InvalidInput("OCI PAR expiry timestamp overflow".to_string())
            })?;
        let time_expires = parse_unix_timestamp(expiry_unix)
            .map_err(StorageError::from)?
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();

        let resolved_name = match name {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(StorageError::InvalidInput(
                        "OCI PAR name must not be empty".to_string(),
                    ));
                }
                trimmed.to_string()
            }
            None => {
                let seq = OCI_PAR_NAME_SEQ.fetch_add(1, Ordering::Relaxed);
                format!("vtb-par-{now_unix}-{seq}")
            }
        };

        let create_url = self.par_create_url();
        let payload = OciCreateParRequest {
            name: &resolved_name,
            object_name,
            access_type: access_type.as_oci_str(),
            time_expires: &time_expires,
        };
        let resp = self
            .send_json_post(&create_url, &payload, None, &[])
            .await
            .map_err(StorageError::from)?;
        let status = resp.status();
        if status != reqwest::StatusCode::OK && status != reqwest::StatusCode::CREATED {
            return Err(StorageError::Signing(format!(
                "OCI CreatePreauthenticatedRequest failed with HTTP {status}"
            )));
        }

        let body_bytes = read_bounded_response_bytes(
            resp,
            MAX_CONTROL_PLANE_RESPONSE_BYTES,
            "OCI CreatePreauthenticatedRequest",
        )
        .await
        .map_err(StorageError::Signing)?;
        let parsed: OciCreateParResponse = serde_json::from_slice(&body_bytes).map_err(|e| {
            StorageError::Signing(format!(
                "invalid OCI CreatePreauthenticatedRequest JSON: {e}"
            ))
        })?;
        let (access_uri, url) =
            validate_and_join_oci_par_access_uri(&self.endpoint, &parsed.access_uri)?;
        if parsed.id.trim().is_empty()
            || parsed.name.trim().is_empty()
            || parsed.access_type.trim().is_empty()
            || parsed.time_expires.trim().is_empty()
        {
            return Err(StorageError::Signing(
                "OCI CreatePreauthenticatedRequest response is missing required metadata fields"
                    .to_string(),
            ));
        }

        let returned_object = parsed
            .object_name
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| object_name.to_string());
        Ok(OciParResult {
            id: parsed.id,
            name: parsed.name,
            access_uri,
            url,
            object_name: returned_object,
            access_type: parsed.access_type,
            time_created: parsed.time_created,
            time_expires: parsed.time_expires,
        })
    }

    fn build_list_url(&self, delimiter: bool, prefix: Option<&str>, start: Option<&str>) -> String {
        let mut query_parts = Vec::with_capacity(4);
        if delimiter {
            query_parts.push("delimiter=%2F".to_string());
        }
        query_parts.push("fields=name,size,etag,timeCreated,timeModified".to_string());
        if let Some(p) = prefix {
            let enc: String = url::form_urlencoded::byte_serialize(p.as_bytes()).collect();
            query_parts.push(format!("prefix={enc}"));
        }
        if let Some(s) = start {
            let enc: String = url::form_urlencoded::byte_serialize(s.as_bytes()).collect();
            query_parts.push(format!("start={enc}"));
        }
        format!(
            "{}/n/{}/b/{}/o?{}",
            self.endpoint,
            self.namespace,
            self.bucket,
            query_parts.join("&")
        )
    }

    async fn send_json_post<T: Serialize>(
        &self,
        url: &str,
        body: &T,
        attrs: Option<&Attributes>,
        extra_headers: &[(&str, &str)],
    ) -> StoreResult<reqwest::Response> {
        let body_bytes = serde_json::to_vec(body).map_err(oci_err)?;
        let mut req = self.apply_signing(
            self.client.post(url),
            "POST",
            url,
            Some(&body_bytes),
            Some("application/json"),
        )?;
        if self.credentials.is_none() {
            req = req.header("content-type", "application/json");
        }
        if let Some(a) = attrs {
            req = apply_put_attributes_to_request(req, a);
        }
        for &(k, v) in extra_headers {
            req = req.header(k, v);
        }
        req.body(body_bytes).send().await.map_err(oci_err)
    }

    async fn fetch_list_page(
        &self,
        delimiter: bool,
        prefix: Option<&str>,
        start: Option<&str>,
        op_name: &str,
    ) -> StoreResult<OciListObjectsResponse> {
        let url_str = self.build_list_url(delimiter, prefix, start);
        let req = self.apply_signing(self.client.get(&url_str), "GET", &url_str, None, None)?;
        let resp = req.send().await.map_err(oci_err)?;
        if !resp.status().is_success() {
            return Err(oci_err(format!(
                "OCI {op_name} failed with HTTP {}",
                resp.status()
            )));
        }
        resp.json().await.map_err(oci_err)
    }

    fn apply_signing(
        &self,
        mut builder: reqwest::RequestBuilder,
        method: &str,
        url_str: &str,
        body: Option<&[u8]>,
        content_type: Option<&str>,
    ) -> StoreResult<reqwest::RequestBuilder> {
        if let Some(ref creds) = self.credentials {
            let signed = sign_oci_request_headers_with_key(
                &creds.key_id,
                &creds.signing_key,
                method,
                url_str,
                body,
                content_type,
                Utc::now().timestamp(),
            )
            .map_err(|e| oci_err(StorageError::from(e)))?;
            builder = builder
                .header("Authorization", signed.authorization)
                .header("Date", signed.date)
                .header("Host", signed.host);
            if let Some(sha) = signed.x_content_sha256 {
                builder = builder.header("x-content-sha256", sha);
            }
            if let Some(ct) = signed.content_type {
                builder = builder.header("content-type", ct);
            }
            if let Some(cl) = signed.content_length {
                builder = builder.header("content-length", cl);
            }
        }
        Ok(builder)
    }

    /// Poll an asynchronous OCI work request (`GET /workRequests/{id}`) until it reaches a terminal state.
    ///
    /// `copyObject` returns `202 Accepted` with `opc-work-request-id`; conditional failures such as
    /// `destinationObjectIfNoneMatchETag: "*"` conflicts surface only when the work request ends
    /// `FAILED`, so completion must be observed before reporting success.
    async fn await_work_request(
        &self,
        work_request_id: &str,
        destination: &StorePath,
        is_create_only: bool,
    ) -> StoreResult<()> {
        let encoded_id = rfc3986_encode(work_request_id, true);
        let status_url = format!("{}/workRequests/{encoded_id}", self.endpoint);
        let deadline = Instant::now() + OCI_WORK_REQUEST_TIMEOUT;
        let mut backoff = OCI_WORK_REQUEST_INITIAL_BACKOFF;
        loop {
            let req =
                self.apply_signing(self.client.get(&status_url), "GET", &status_url, None, None)?;
            let resp = req.send().await.map_err(oci_err)?;
            let status = resp.status();
            if !status.is_success() {
                return Err(oci_err(format!(
                    "OCI GetWorkRequest `{work_request_id}` failed with HTTP {status}"
                )));
            }
            let parsed: OciWorkRequest = resp.json().await.map_err(oci_err)?;
            match parsed.status.as_str() {
                "COMPLETED" => return Ok(()),
                "FAILED" | "CANCELED" => {
                    return Err(self
                        .work_request_failure(
                            work_request_id,
                            &parsed.status,
                            destination,
                            is_create_only,
                        )
                        .await);
                }
                _ => {}
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(oci_err(format!(
                    "OCI work request `{work_request_id}` did not finish within {}s (last status {})",
                    OCI_WORK_REQUEST_TIMEOUT.as_secs(),
                    parsed.status
                )));
            }
            tokio::time::sleep(backoff.min(deadline.saturating_duration_since(now))).await;
            backoff = (backoff * 2).min(OCI_WORK_REQUEST_MAX_BACKOFF);
        }
    }

    /// Map a `FAILED`/`CANCELED` OCI work request to an `object_store` error using `GET /workRequests/{id}/errors`.
    async fn work_request_failure(
        &self,
        work_request_id: &str,
        terminal_status: &str,
        destination: &StorePath,
        is_create_only: bool,
    ) -> object_store::Error {
        let errors = self.fetch_work_request_errors(work_request_id).await;
        let detail = errors
            .iter()
            .map(|e| {
                format!(
                    "{}: {}",
                    e.code.as_deref().unwrap_or("Unknown"),
                    e.message.as_deref().unwrap_or("")
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        let is_conflict = errors.iter().any(|e| {
            let haystack = format!(
                "{} {}",
                e.code.as_deref().unwrap_or(""),
                e.message.as_deref().unwrap_or("")
            )
            .to_ascii_lowercase();
            [
                "precondition",
                "already exist",
                "ifnonematch",
                "if-none-match",
                "conflict",
            ]
            .iter()
            .any(|needle| haystack.contains(needle))
        });
        let summary = format!(
            "OCI work request `{work_request_id}` ended {terminal_status}{}",
            if detail.is_empty() {
                String::new()
            } else {
                format!(": {detail}")
            }
        );
        if is_create_only && terminal_status == "FAILED" && is_conflict {
            return object_store::Error::AlreadyExists {
                path: destination.to_string(),
                source: summary.into(),
            };
        }
        object_store::Error::Generic {
            store: "OCI",
            source: summary.into(),
        }
    }

    async fn fetch_work_request_errors(&self, work_request_id: &str) -> Vec<OciWorkRequestError> {
        let encoded_id = rfc3986_encode(work_request_id, true);
        let errors_url = format!("{}/workRequests/{encoded_id}/errors", self.endpoint);
        let Ok(req) =
            self.apply_signing(self.client.get(&errors_url), "GET", &errors_url, None, None)
        else {
            return Vec::new();
        };
        let Ok(resp) = req.send().await else {
            return Vec::new();
        };
        if !resp.status().is_success() {
            return Vec::new();
        }
        resp.json::<Vec<OciWorkRequestError>>()
            .await
            .unwrap_or_default()
    }
}

#[async_trait]
impl ObjectStore for OciObjectStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        let url_str = self.object_url(location);
        let bytes: Bytes = payload.into();
        let content_type = opts
            .attributes
            .get(&Attribute::ContentType)
            .map(AsRef::as_ref)
            .unwrap_or("application/octet-stream");
        let mut req = self.apply_signing(
            self.client.put(&url_str),
            "PUT",
            &url_str,
            Some(&bytes),
            Some(content_type),
        )?;
        if self.credentials.is_none() {
            req = req.header("content-type", content_type);
        }
        req = apply_put_attributes_to_request(req, &opts.attributes);

        let is_create_only = matches!(opts.mode, PutMode::Create);
        match opts.mode {
            PutMode::Overwrite => {}
            PutMode::Create => {
                req = req.header("if-none-match", "*");
            }
            PutMode::Update(ref uv) => {
                let Some(match_token) = uv.e_tag.as_deref().filter(|s| !s.is_empty()) else {
                    return Err(object_store::Error::Precondition {
                        path: location.to_string(),
                        source: "OCI PutMode::Update requires a non-empty e_tag".into(),
                    });
                };
                req = req.header("if-match", match_token);
            }
        }

        let resp = req.body(bytes).send().await.map_err(oci_err)?;
        let status = resp.status();
        if is_create_only && status == reqwest::StatusCode::CONFLICT {
            return Err(object_store::Error::AlreadyExists {
                path: location.to_string(),
                source: "OCI 409 object already exists".into(),
            });
        }
        if status == reqwest::StatusCode::PRECONDITION_FAILED {
            return if is_create_only {
                Err(object_store::Error::AlreadyExists {
                    path: location.to_string(),
                    source: "OCI 412 object already exists".into(),
                })
            } else {
                Err(object_store::Error::Precondition {
                    path: location.to_string(),
                    source: "OCI 412 precondition failed".into(),
                })
            };
        }
        if !status.is_success() {
            return Err(oci_err(format!("OCI PUT failed with HTTP {status}")));
        }
        let e_tag = header_str(resp.headers(), "etag");
        let version = header_str(resp.headers(), "opc-version-id");
        Ok(PutResult {
            e_tag,
            version,
            extensions: Default::default(),
        })
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        let condition = opts.extensions.get::<MultipartCondition>().cloned();
        let create_url = format!("{}/n/{}/b/{}/u", self.endpoint, self.namespace, self.bucket);
        let resp = self
            .send_json_post(
                &create_url,
                &OciCreateMultipartRequest {
                    object: location.as_ref(),
                },
                Some(&opts.attributes),
                &[],
            )
            .await?;
        if !resp.status().is_success() {
            return Err(oci_err(format!(
                "OCI multipart create failed with HTTP {}",
                resp.status()
            )));
        }
        let parsed: OciCreateMultipartResponse = resp.json().await.map_err(oci_err)?;
        Ok(Box::new(OciMultipartUpload {
            store: self.clone(),
            location: location.clone(),
            upload_id: parsed.upload_id,
            next_part: 1,
            parts: Arc::new(Mutex::new(HashMap::new())),
            condition,
        }))
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> StoreResult<GetResult> {
        if let Some(GetRange::Bounded(ref range)) = options.range {
            if range.start > range.end {
                return Err(oci_err(format!(
                    "OCI invalid bounded range: start {} exceeds end {}",
                    range.start, range.end
                )));
            }
            if range.start == range.end {
                let start = range.start;
                let head = self
                    .get_opts(
                        location,
                        GetOptions {
                            range: None,
                            head: true,
                            ..options
                        },
                    )
                    .await?;
                if start > head.meta.size {
                    return Err(oci_err(format!(
                        "OCI invalid bounded range: start {start} exceeds object size {}",
                        head.meta.size
                    )));
                }
                return Ok(GetResult {
                    payload: GetResultPayload::Stream(
                        futures_util::stream::empty::<StoreResult<Bytes>>().boxed(),
                    ),
                    meta: head.meta,
                    range: start..start,
                    attributes: head.attributes,
                    extensions: Default::default(),
                });
            }
        }

        let url_str = self.object_url(location);
        let (method, builder) = if options.head {
            ("HEAD", self.client.head(&url_str))
        } else {
            ("GET", self.client.get(&url_str))
        };
        let mut req = self.apply_signing(builder, method, &url_str, None, None)?;

        let requested_bounded = match options.range {
            Some(GetRange::Bounded(ref range)) => {
                req = req.header("Range", format!("bytes={}-{}", range.start, range.end - 1));
                Some(range.clone())
            }
            Some(GetRange::Offset(offset)) => {
                req = req.header("Range", format!("bytes={offset}-"));
                None
            }
            Some(GetRange::Suffix(suffix)) => {
                req = req.header("Range", format!("bytes=-{suffix}"));
                None
            }
            None => None,
        };
        let range_requested = options.range.is_some() && !options.head;

        if let Some(ref etag) = options.if_match {
            req = req.header("if-match", etag);
        }
        if let Some(ref etag) = options.if_none_match {
            req = req.header("if-none-match", etag);
        }
        if let Some(dt) = options.if_modified_since {
            req = req.header("if-modified-since", dt.to_rfc2822());
        }
        if let Some(dt) = options.if_unmodified_since {
            req = req.header("if-unmodified-since", dt.to_rfc2822());
        }

        let resp = req.send().await.map_err(oci_err)?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(object_store::Error::NotFound {
                path: location.to_string(),
                source: format!("OCI {method} 404 Not Found").into(),
            });
        }
        if status == reqwest::StatusCode::NOT_MODIFIED {
            return Err(object_store::Error::NotModified {
                path: location.to_string(),
                source: format!("OCI {method} 304 Not Modified").into(),
            });
        }
        if status == reqwest::StatusCode::PRECONDITION_FAILED {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: format!("OCI {method} 412 Precondition Failed").into(),
            });
        }
        if !status.is_success() {
            return Err(oci_err(format!("OCI {method} failed with HTTP {status}")));
        }
        if range_requested && status != reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(oci_err(format!(
                "OCI server ignored Range request (expected 206, got {status})"
            )));
        }

        let headers = resp.headers();
        let content_len = headers
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        let parsed_cr = headers
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range_header);
        let e_tag = header_str(headers, "etag");
        let version = header_str(headers, "opc-version-id");
        let last_modified =
            parse_http_timestamp(headers.get("last-modified").and_then(|v| v.to_str().ok()));
        let attributes = extract_oci_response_attributes(headers);

        let (range, total_size) = if let Some((cr_range, cr_total)) = parsed_cr {
            (cr_range, cr_total)
        } else if let Some(bounded) = requested_bounded {
            let len = content_len.unwrap_or_else(|| bounded.end.saturating_sub(bounded.start));
            let end = bounded.start.saturating_add(len);
            (bounded.start..end, end)
        } else if range_requested {
            return Err(object_store::Error::Generic {
                store: "OCI",
                source: "OCI 206 response for offset/suffix range is missing Content-Range".into(),
            });
        } else {
            let sz = content_len.unwrap_or(0);
            (0..sz, sz)
        };

        let meta = ObjectMeta {
            location: location.clone(),
            last_modified,
            size: total_size,
            e_tag,
            version,
        };

        if options.head {
            let empty_stream = futures_util::stream::empty::<StoreResult<Bytes>>().boxed();
            return Ok(GetResult {
                payload: GetResultPayload::Stream(empty_stream),
                meta,
                range,
                attributes,
                extensions: Default::default(),
            });
        }

        let stream = resp.bytes_stream().map_err(oci_err).boxed();
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
            extensions: Default::default(),
        })
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[Range<u64>],
    ) -> StoreResult<Vec<Bytes>> {
        futures_util::stream::iter(ranges.iter().cloned())
            .map(|range| async move {
                let res = self
                    .get_opts(
                        location,
                        GetOptions {
                            range: Some(GetRange::Bounded(range)),
                            ..Default::default()
                        },
                    )
                    .await?;
                res.bytes().await
            })
            .buffered(OCI_GET_RANGES_CONCURRENCY)
            .try_collect()
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<StorePath>>,
    ) -> BoxStream<'static, StoreResult<StorePath>> {
        let store = self.clone();
        locations
            .map(move |loc_res| {
                let s = store.clone();
                async move {
                    let location = loc_res?;
                    let url_str = s.object_url(&location);
                    let req =
                        s.apply_signing(s.client.delete(&url_str), "DELETE", &url_str, None, None)?;
                    let resp = req.send().await.map_err(oci_err)?;
                    if resp.status() == reqwest::StatusCode::NOT_FOUND {
                        return Err(object_store::Error::NotFound {
                            path: location.to_string(),
                            source: "OCI 404 Not Found".into(),
                        });
                    }
                    if !resp.status().is_success() {
                        return Err(oci_err(format!(
                            "OCI DELETE failed with HTTP {}",
                            resp.status()
                        )));
                    }
                    Ok(location)
                }
            })
            .buffered(10)
            .boxed()
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let store = self.clone();
        let prefix_str = prefix.map(|p| {
            let raw = p.as_ref();
            if raw.is_empty() {
                String::new()
            } else {
                format!("{}/", raw.trim_end_matches('/'))
            }
        });

        struct ListPageState {
            store: OciObjectStore,
            prefix: Option<String>,
            next_start_with: Option<String>,
            done: bool,
        }

        let initial = ListPageState {
            store,
            prefix: prefix_str.filter(|s| !s.is_empty()),
            next_start_with: None,
            done: false,
        };

        futures_util::stream::try_unfold(initial, |mut state| async move {
            if state.done {
                return Ok::<_, object_store::Error>(None);
            }
            let parsed = state
                .store
                .fetch_list_page(
                    false,
                    state.prefix.as_deref(),
                    state.next_start_with.as_deref(),
                    "LIST",
                )
                .await?;
            match parsed.next_start_with.filter(|s| !s.is_empty()) {
                Some(next) => state.next_start_with = Some(next),
                None => {
                    state.next_start_with = None;
                    state.done = true;
                }
            }
            let page_items: Vec<StoreResult<ObjectMeta>> = parsed
                .objects
                .into_iter()
                .map(oci_summary_to_meta)
                .collect::<StoreResult<Vec<_>>>()?
                .into_iter()
                .map(Ok)
                .collect();
            Ok(Some((futures_util::stream::iter(page_items), state)))
        })
        .try_flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> StoreResult<ListResult> {
        let normalized_prefix = prefix.and_then(|p| {
            let raw = p.as_ref().trim_matches('/');
            (!raw.is_empty()).then(|| format!("{raw}/"))
        });
        let mut objects = Vec::new();
        let mut common_prefixes_set = BTreeSet::new();
        let mut next_start_with: Option<String> = None;

        loop {
            let parsed = self
                .fetch_list_page(
                    true,
                    normalized_prefix.as_deref(),
                    next_start_with.as_deref(),
                    "LIST with delimiter",
                )
                .await?;
            for obj in parsed.objects {
                objects.push(oci_summary_to_meta(obj)?);
            }
            for pref in parsed.prefixes {
                let cleaned = pref.trim_matches('/');
                if !cleaned.is_empty() {
                    common_prefixes_set.insert(parse_oci_store_path(cleaned)?);
                }
            }
            match parsed.next_start_with.filter(|s| !s.is_empty()) {
                Some(next) => next_start_with = Some(next),
                None => break,
            }
        }

        Ok(ListResult {
            common_prefixes: common_prefixes_set.into_iter().collect(),
            objects,
            extensions: Default::default(),
        })
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> StoreResult<()> {
        let copy_url = format!(
            "{}/n/{}/b/{}/actions/copyObject",
            self.endpoint, self.namespace, self.bucket
        );
        let is_create_only = matches!(options.mode, CopyMode::Create);
        let resp = self
            .send_json_post(
                &copy_url,
                &OciCopyObjectRequest {
                    source_object_name: from.as_ref(),
                    destination_region: &self.region,
                    destination_namespace: &self.namespace,
                    destination_bucket: &self.bucket,
                    destination_object_name: to.as_ref(),
                    destination_if_none_match_etag: is_create_only.then_some("*"),
                },
                None,
                &[],
            )
            .await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(object_store::Error::NotFound {
                path: from.to_string(),
                source: "OCI copyObject 404 Not Found".into(),
            });
        }
        if status == reqwest::StatusCode::PRECONDITION_FAILED {
            return if is_create_only {
                Err(object_store::Error::AlreadyExists {
                    path: to.to_string(),
                    source: "OCI copyObject 412 destination already exists".into(),
                })
            } else {
                Err(object_store::Error::Precondition {
                    path: to.to_string(),
                    source: "OCI copyObject 412 precondition failed".into(),
                })
            };
        }
        if !status.is_success() {
            return Err(oci_err(format!("OCI copyObject failed with HTTP {status}")));
        }
        let work_request_id = header_str(resp.headers(), "opc-work-request-id")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        match work_request_id {
            Some(id) => self.await_work_request(&id, to, is_create_only).await,
            None if status == reqwest::StatusCode::OK => Ok(()),
            None => Err(oci_err(format!(
                "OCI copyObject returned HTTP {status} without opc-work-request-id; completion cannot be verified"
            ))),
        }
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> StoreResult<()> {
        let rename_url = format!(
            "{}/n/{}/b/{}/actions/renameObject",
            self.endpoint, self.namespace, self.bucket
        );
        let is_create_only = matches!(options.target_mode, RenameTargetMode::Create);
        let resp = self
            .send_json_post(
                &rename_url,
                &OciRenameObjectRequest {
                    source_name: from.as_ref(),
                    new_name: to.as_ref(),
                    new_obj_if_none_match_etag: is_create_only.then_some("*"),
                },
                None,
                &[],
            )
            .await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(object_store::Error::NotFound {
                path: from.to_string(),
                source: "OCI renameObject 404 Not Found".into(),
            });
        }
        if is_create_only
            && (status == reqwest::StatusCode::CONFLICT
                || status == reqwest::StatusCode::PRECONDITION_FAILED)
        {
            return Err(object_store::Error::AlreadyExists {
                path: to.to_string(),
                source: format!("OCI renameObject HTTP {status}: destination already exists")
                    .into(),
            });
        }
        if !status.is_success() {
            return Err(oci_err(format!(
                "OCI renameObject failed with HTTP {status}"
            )));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct OciMultipartUpload {
    store: OciObjectStore,
    location: StorePath,
    upload_id: String,
    next_part: usize,
    parts: Arc<Mutex<HashMap<usize, String>>>,
    condition: Option<MultipartCondition>,
}

#[async_trait]
impl MultipartUpload for OciMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part_num = self.next_part;
        self.next_part += 1;
        let store = self.store.clone();
        let location = self.location.clone();
        let upload_id = self.upload_id.clone();
        let parts_map = Arc::clone(&self.parts);
        let bytes: Bytes = data.into();

        Box::pin(async move {
            let encoded_name = rfc3986_encode(location.as_ref(), true);
            let part_url = format!(
                "{}/n/{}/b/{}/u/{encoded_name}?uploadId={upload_id}&uploadPartNum={part_num}",
                store.endpoint, store.namespace, store.bucket
            );
            let req = store
                .apply_signing(
                    store.client.put(&part_url),
                    "PUT",
                    &part_url,
                    Some(&bytes),
                    Some("application/octet-stream"),
                )?
                .body(bytes);
            let resp = req.send().await.map_err(oci_err)?;
            if !resp.status().is_success() {
                return Err(oci_err(format!(
                    "OCI put_part failed with HTTP {}",
                    resp.status()
                )));
            }
            let etag =
                header_str(resp.headers(), "etag").unwrap_or_else(|| "part-etag".to_string());
            parts_map
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(part_num, etag);
            Ok(())
        })
    }

    async fn complete(&mut self) -> StoreResult<PutResult> {
        let encoded_name = rfc3986_encode(self.location.as_ref(), true);
        let commit_url = format!(
            "{}/n/{}/b/{}/u/{encoded_name}?uploadId={}",
            self.store.endpoint, self.store.namespace, self.store.bucket, self.upload_id
        );
        let snapshot: Vec<(usize, String)> = {
            let guard = self.parts.lock().unwrap_or_else(|e| e.into_inner());
            let mut entries: Vec<(usize, String)> =
                guard.iter().map(|(k, v)| (*k, v.clone())).collect();
            entries.sort_by_key(|(k, _)| *k);
            entries
        };
        let commit_req = OciCommitMultipartRequest {
            parts_to_commit: snapshot
                .iter()
                .map(|(num, etag)| OciCommitPartDetail {
                    part_num: *num,
                    etag: etag.as_str(),
                })
                .collect(),
        };
        let extra: Vec<(&str, &str)> = match self.condition.as_ref() {
            Some(MultipartCondition::CreateOnly) => vec![("if-none-match", "*")],
            Some(MultipartCondition::IfMatch(etag)) => vec![("if-match", etag.as_str())],
            Some(MultipartCondition::IfNoneMatch(etag)) => vec![("if-none-match", etag.as_str())],
            None => Vec::new(),
        };
        let resp = self
            .store
            .send_json_post(&commit_url, &commit_req, None, &extra)
            .await?;
        let status = resp.status();
        let is_create_only = matches!(self.condition, Some(MultipartCondition::CreateOnly));
        if is_create_only && status == reqwest::StatusCode::CONFLICT {
            return Err(object_store::Error::AlreadyExists {
                path: self.location.to_string(),
                source: "OCI commit multipart 409 object already exists".into(),
            });
        }
        if status == reqwest::StatusCode::PRECONDITION_FAILED {
            return if is_create_only {
                Err(object_store::Error::AlreadyExists {
                    path: self.location.to_string(),
                    source: "OCI commit multipart 412 object already exists".into(),
                })
            } else {
                Err(object_store::Error::Precondition {
                    path: self.location.to_string(),
                    source: "OCI commit multipart 412 precondition failed".into(),
                })
            };
        }
        if !status.is_success() {
            return Err(oci_err(format!(
                "OCI commit multipart failed with HTTP {status}"
            )));
        }
        Ok(PutResult {
            e_tag: header_str(resp.headers(), "etag"),
            version: header_str(resp.headers(), "opc-version-id"),
            extensions: Default::default(),
        })
    }

    async fn abort(&mut self) -> StoreResult<()> {
        let encoded_name = rfc3986_encode(self.location.as_ref(), true);
        let abort_url = format!(
            "{}/n/{}/b/{}/u/{encoded_name}?uploadId={}",
            self.store.endpoint, self.store.namespace, self.store.bucket, self.upload_id
        );
        let req = self.store.apply_signing(
            self.store.client.delete(&abort_url),
            "DELETE",
            &abort_url,
            None,
            None,
        )?;
        let _ = req.send().await;
        Ok(())
    }
}

/// Create a dynamic object-scoped OCI Pre-Authenticated Request without constructing an `ObjectStoreEngine`.
#[allow(
    clippy::too_many_arguments,
    reason = "Standalone pure-Rust OCI dynamic PAR helper accepts explicit backend coordinates, Cavage credentials, TLS profile, and timeouts"
)]
pub async fn create_oci_par(
    namespace: &str,
    bucket: &str,
    region: &str,
    endpoint: Option<&str>,
    credentials: &OciCavageCredentials,
    object_path: &str,
    access_type: OciParAccessType,
    expires_in_secs: u64,
    now_unix: i64,
    name: Option<&str>,
    allow_http: bool,
    tls_profile: TlsProfile,
    timeouts: HttpTimeoutConfig,
) -> Result<OciParResult, StorageError> {
    let store = OciObjectStore::new_with_allow_http(
        namespace.to_string(),
        bucket.to_string(),
        region.to_string(),
        endpoint.map(str::to_string),
        Some(credentials.clone()),
        allow_http,
        tls_profile,
        timeouts,
    )?;
    store
        .create_par(object_path, access_type, expires_in_secs, now_unix, name)
        .await
}

#[cfg(test)]
mod tests {
    use object_store::ObjectStoreExt;

    use super::*;

    #[test]
    fn oci_object_store_strict_tls_profile_rejects_http_and_tracks_profile() {
        let err = OciObjectStore::new(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            Some("http://127.0.0.1:9".to_string()),
            None,
            TlsProfile::Strict,
            HttpTimeoutConfig::default(),
        )
        .expect_err("strict OCI store must reject http:// endpoint");
        assert!(matches!(err, StorageError::InvalidInput(_)));

        let strict_store = OciObjectStore::new(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            None,
            None,
            TlsProfile::Strict,
            HttpTimeoutConfig::default(),
        )
        .expect("strict OCI store with default https endpoint");
        assert_eq!(strict_store.tls_profile(), TlsProfile::Strict);

        let strict_custom_timeout_store = OciObjectStore::new(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            None,
            None,
            TlsProfile::Strict,
            HttpTimeoutConfig {
                request_timeout: Some(Duration::from_millis(100)),
                connect_timeout: Some(Duration::from_secs(1)),
            },
        )
        .expect("strict OCI store with custom timeouts and https endpoint");
        assert_eq!(
            strict_custom_timeout_store.tls_profile(),
            TlsProfile::Strict
        );

        let compatible_store = OciObjectStore::new(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            Some("http://127.0.0.1:9".to_string()),
            None,
            TlsProfile::Compatible,
            HttpTimeoutConfig::default(),
        )
        .expect("compatible OCI store allows loopback http:// endpoint");
        assert_eq!(compatible_store.tls_profile(), TlsProfile::Compatible);

        let remote_http_err = OciObjectStore::new(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            Some("  HTTP://objectstorage.example.com ".to_string()),
            None,
            TlsProfile::Compatible,
            HttpTimeoutConfig::default(),
        )
        .expect_err("compatible OCI store must reject non-loopback http:// without allow_http");
        assert!(matches!(remote_http_err, StorageError::InvalidInput(_)));

        let remote_http_ok = OciObjectStore::new_with_allow_http(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            Some("http://objectstorage.example.com".to_string()),
            None,
            true,
            TlsProfile::Compatible,
            HttpTimeoutConfig::default(),
        )
        .expect("compatible OCI store with allow_http=true permits non-loopback http://");
        assert_eq!(remote_http_ok.tls_profile(), TlsProfile::Compatible);

        let strict_allow_http_err = OciObjectStore::new_with_allow_http(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            Some("https://objectstorage.example.com".to_string()),
            None,
            true,
            TlsProfile::Strict,
            HttpTimeoutConfig::default(),
        )
        .expect_err("strict OCI store must reject allow_http=true");
        assert!(matches!(
            strict_allow_http_err,
            StorageError::InvalidInput(_)
        ));
    }

    #[tokio::test]
    async fn oci_object_store_strict_tls_profile_rejects_tls12_local_endpoint() {
        let certified = rcgen::generate_simple_self_signed(vec![
            "127.0.0.1".to_string(),
            "localhost".to_string(),
        ])
        .expect("generate self-signed cert");
        let cert_der = certified.cert.der().clone();
        let key_der =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());

        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server_cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS12])
            .expect("tls1.2 server config")
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der.into())
            .expect("server cert");

        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind tls12 listener");
        let addr = listener.local_addr().expect("listener addr");

        let accept_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept tcp");
            acceptor
                .accept(stream)
                .await
                .expect_err("tls12 server must reject tls13-only client")
        });

        let store = OciObjectStore::new(
            "ns1".to_string(),
            "bkt1".to_string(),
            "us-ashburn-1".to_string(),
            Some(format!("https://127.0.0.1:{}", addr.port())),
            None,
            TlsProfile::Strict,
            HttpTimeoutConfig {
                request_timeout: Some(Duration::from_secs(5)),
                connect_timeout: Some(Duration::from_secs(2)),
            },
        )
        .expect("build strict oci store");

        let client_err = store
            .get(&StorePath::parse("probe.txt").expect("store path"))
            .await
            .expect_err("strict OCI client must reject TLS 1.2 endpoint");
        assert!(matches!(client_err, object_store::Error::Generic { .. }));

        let server_err = accept_task.await.expect("server accept task");
        let rustls_err = server_err
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<rustls::Error>());
        assert!(
            matches!(rustls_err, Some(rustls::Error::PeerIncompatible(_))),
            "expected TLS protocol incompatibility error from TLS 1.2 server, got: {server_err}"
        );
    }

    #[tokio::test]
    async fn oci_par_access_type_and_fail_closed_validation() {
        assert_eq!(
            OciParAccessType::parse("ObjectRead").unwrap(),
            OciParAccessType::ObjectRead
        );
        assert_eq!(
            OciParAccessType::parse("ObjectWrite").unwrap(),
            OciParAccessType::ObjectWrite
        );
        assert_eq!(
            OciParAccessType::parse("ObjectReadWrite").unwrap(),
            OciParAccessType::ObjectReadWrite
        );
        assert!(OciParAccessType::parse("AnyObjectRead").is_err());
        assert_eq!(
            OciParAccessType::from_http_method("get").unwrap(),
            OciParAccessType::ObjectRead
        );
        assert_eq!(
            OciParAccessType::from_http_method("HEAD").unwrap(),
            OciParAccessType::ObjectRead
        );
        assert_eq!(
            OciParAccessType::from_http_method("PUT").unwrap(),
            OciParAccessType::ObjectWrite
        );
        assert_eq!(
            OciParAccessType::from_http_method("post").unwrap(),
            OciParAccessType::ObjectWrite
        );
        assert!(OciParAccessType::from_http_method("DELETE").is_err());

        let unauth = OciObjectStore::new(
            "ns 1".to_string(),
            "bkt 1".to_string(),
            "us-ashburn-1".to_string(),
            Some("https://objectstorage.us-ashburn-1.oraclecloud.com".to_string()),
            None,
            TlsProfile::Compatible,
            HttpTimeoutConfig::default(),
        )
        .expect("unauth store");
        assert_eq!(
            unauth.par_create_url(),
            "https://objectstorage.us-ashburn-1.oraclecloud.com/n/ns%201/b/bkt%201/p/"
        );
        assert!(matches!(
            unauth
                .create_par(
                    "a/b.txt",
                    OciParAccessType::ObjectRead,
                    600,
                    1_700_000_000,
                    None
                )
                .await,
            Err(StorageError::InvalidInput(_))
        ));

        for (ns, bkt, region, ep) in [
            ("   ", "bkt", "us-ashburn-1", None),
            ("ns", "  ", "us-ashburn-1", None),
            ("ns", "bkt", "   ", None),
            ("ns", "bkt", "us-ashburn-1", Some("ftp://bad.example.com")),
            (
                "ns",
                "bkt",
                "us-ashburn-1",
                Some("https://oci.example.com?foo=bar"),
            ),
            (
                "ns",
                "bkt",
                "us-ashburn-1",
                Some("https://oci.example.com#frag"),
            ),
        ] {
            assert!(
                matches!(
                    OciObjectStore::new(
                        ns.to_string(),
                        bkt.to_string(),
                        region.to_string(),
                        ep.map(str::to_string),
                        None,
                        TlsProfile::Compatible,
                        HttpTimeoutConfig::default(),
                    ),
                    Err(StorageError::InvalidInput(_))
                ),
                "expected InvalidInput for ({ns:?}, {bkt:?}, {region:?}, {ep:?})"
            );
        }
    }

    #[test]
    fn oci_par_access_uri_confinement_and_debug_redaction() {
        let ep = "https://objectstorage.us-ashburn-1.oraclecloud.com";
        let (uri, joined) =
            validate_and_join_oci_par_access_uri(ep, "/p/secret-tok/n/ns1/b/bkt1/o/a/b.parquet")
                .expect("valid /p/ accessUri");
        assert_eq!(uri, "/p/secret-tok/n/ns1/b/bkt1/o/a/b.parquet");
        assert_eq!(
            joined,
            "https://objectstorage.us-ashburn-1.oraclecloud.com/p/secret-tok/n/ns1/b/bkt1/o/a/b.parquet"
        );

        let prefixed_ep = "https://proxy.example.com/oci";
        let (_, prefixed_joined) = validate_and_join_oci_par_access_uri(
            prefixed_ep,
            "/p/secret-tok/n/ns1/b/bkt1/o/item.bin",
        )
        .expect("valid /p/ accessUri with endpoint prefix");
        assert_eq!(
            prefixed_joined,
            "https://proxy.example.com/oci/p/secret-tok/n/ns1/b/bkt1/o/item.bin"
        );

        for bad_uri in [
            "/p/../n/ns/b/bkt/o/other",
            "/p/%2e%2e/admin",
            "/p/%2E%2e/admin",
            "/p/.%2e/admin",
            "/p/%2e./admin",
            "/p/./n/ns/b/bkt/o/other",
            "/p/%2e/n/ns/b/bkt/o/other",
            "/p/",
            "/p//empty-tok/n/ns/b/bkt/o/a",
            "/p/tok?foo=bar#frag",
            "/p/tok?foo=bar",
            "/p/tok#frag",
            "/p/\\evil.example",
            "https://evil.example/p/tok/n/ns/b/bkt/o/a",
        ] {
            assert!(
                matches!(
                    validate_and_join_oci_par_access_uri(ep, bad_uri),
                    Err(StorageError::Signing(_))
                ),
                "expected accessUri rejection for {bad_uri:?}"
            );
        }

        let par = OciParResult {
            id: "par-1".to_string(),
            name: "p1".to_string(),
            access_uri: "/p/super-secret-par-tok/n/ns1/b/bkt1/o/a.bin".to_string(),
            url: format!("{ep}/p/super-secret-par-tok/n/ns1/b/bkt1/o/a.bin"),
            object_name: "a.bin".to_string(),
            access_type: "ObjectRead".to_string(),
            time_created: None,
            time_expires: "2026-01-01T00:00:00Z".to_string(),
        };
        let dbg = format!("{par:?}");
        assert!(!dbg.contains("super-secret-par-tok"));
        assert!(dbg.contains("<redacted>"));
    }
}
