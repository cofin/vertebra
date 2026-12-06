use std::collections::HashMap;
use std::time::Duration;

use object_store::path::Path as StorePath;
use object_store::{Attribute, AttributeValue, Attributes, ClientOptions};
use url::Url;
use vertebra_core::gcp_auth::SharedGcpTokenCacheHandle;
use vertebra_core::util::url_is_local_endpoint;

use crate::oci::OciCavageCredentials;

use super::digest::validate_expected_hex;
use super::error::StorageError;

pub(super) const GCS_KMS_KEY_HEADER: &str = "x-goog-encryption-kms-key-name";

#[derive(Clone, Debug)]
pub(super) struct GcsKmsKeyOverride(pub(super) http::HeaderValue);

pub(super) fn validate_kms_key_name(raw: &str) -> Result<http::HeaderValue, StorageError> {
    if raw.is_empty()
        || !raw.is_ascii()
        || raw
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '?' || c == '#')
    {
        return Err(StorageError::InvalidInput(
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
        return Err(StorageError::InvalidInput(
            "invalid GCS kms_key_name: expected projects/<project>/locations/<location>/keyRings/<ring>/cryptoKeys/<key>"
                .to_string(),
        ));
    }
    http::HeaderValue::from_str(raw).map_err(|e| {
        StorageError::InvalidInput(format!("invalid GCS kms_key_name header value: {e}"))
    })
}

fn is_gcs_xml_object_creation_request(req: &object_store::client::HttpRequest) -> bool {
    let query = req.uri().query().unwrap_or("");
    match *req.method() {
        http::Method::PUT => !query
            .split('&')
            .any(|pair| pair.split_once('=').map_or(pair, |(k, _)| k) == "uploadId"),
        http::Method::POST => query
            .split('&')
            .any(|pair| pair.split_once('=').map_or(pair, |(k, _)| k) == "uploads"),
        _ => false,
    }
}

#[derive(Debug)]
struct GcsKmsHttpService {
    inner: object_store::client::HttpClient,
    default_kms_key: Option<http::HeaderValue>,
}

#[async_trait::async_trait]
impl object_store::client::HttpService for GcsKmsHttpService {
    async fn call(
        &self,
        mut req: object_store::client::HttpRequest,
    ) -> Result<object_store::client::HttpResponse, object_store::client::HttpError> {
        if is_gcs_xml_object_creation_request(&req) {
            let effective = req
                .extensions()
                .get::<GcsKmsKeyOverride>()
                .map(|ov| ov.0.clone())
                .or_else(|| self.default_kms_key.clone());
            if let Some(value) = effective {
                req.headers_mut().insert(
                    http::header::HeaderName::from_static(GCS_KMS_KEY_HEADER),
                    value,
                );
            }
        }
        self.inner.execute(req).await
    }
}

#[derive(Debug)]
pub(super) struct GcsKmsHttpConnector {
    pub(super) default_kms_key: Option<http::HeaderValue>,
}

impl object_store::client::HttpConnector for GcsKmsHttpConnector {
    fn connect(
        &self,
        options: &ClientOptions,
    ) -> object_store::Result<object_store::client::HttpClient> {
        let inner = object_store::client::ReqwestConnector::default().connect(options)?;
        Ok(object_store::client::HttpClient::new(GcsKmsHttpService {
            inner,
            default_kms_key: self.default_kms_key.clone(),
        }))
    }
}

fn reject_traversal_segments(raw: &str) -> Result<(), StorageError> {
    for seg in raw.split(['/', '\\']) {
        if seg == ".."
            || seg.eq_ignore_ascii_case("%2e%2e")
            || seg.eq_ignore_ascii_case(".%2e")
            || seg.eq_ignore_ascii_case("%2e.")
        {
            return Err(StorageError::InvalidInput(format!(
                "invalid storage path '{raw}': parent traversal '..' is not allowed"
            )));
        }
    }
    Ok(())
}

pub(super) fn validate_object_path(path: &str) -> Result<StorePath, StorageError> {
    reject_traversal_segments(path)?;
    let trimmed = path.trim_matches('/');
    if trimmed.is_empty() {
        return Err(StorageError::InvalidInput(
            "object path must not be empty".to_string(),
        ));
    }
    StorePath::parse(trimmed)
        .map_err(|e| StorageError::InvalidInput(format!("invalid object path '{path}': {e}")))
}

pub(super) fn validate_optional_prefix(
    prefix: Option<&str>,
) -> Result<Option<StorePath>, StorageError> {
    match prefix {
        None => Ok(None),
        Some(p) => {
            reject_traversal_segments(p)?;
            let trimmed = p.trim_matches('/');
            if trimmed.is_empty() {
                Ok(None)
            } else {
                StorePath::parse(trimmed)
                    .map(Some)
                    .map_err(|e| StorageError::InvalidInput(format!("invalid prefix '{p}': {e}")))
            }
        }
    }
}

pub(super) fn build_store_attributes(
    content_type: Option<&str>,
    user_attributes: &HashMap<String, String>,
) -> Attributes {
    let mut attrs = Attributes::new();
    if let Some(ct) = content_type {
        attrs.insert(Attribute::ContentType, AttributeValue::from(ct.to_string()));
    }
    for (k, v) in user_attributes {
        attrs.insert(
            Attribute::Metadata(k.clone().into()),
            AttributeValue::from(v.clone()),
        );
    }
    attrs
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredObjectMeta {
    pub path: String,
    pub size: u64,
    pub last_modified: String,
    pub etag: Option<String>,
    pub version: Option<String>,
    pub content_type: Option<String>,
    pub attributes: HashMap<String, String>,
    pub sha256: Option<String>,
    pub crc32c: Option<String>,
    pub md5: Option<String>,
}

impl From<object_store::ObjectMeta> for StoredObjectMeta {
    fn from(value: object_store::ObjectMeta) -> Self {
        Self {
            path: value.location.to_string(),
            size: value.size,
            last_modified: value.last_modified.to_rfc3339(),
            etag: value.e_tag,
            version: value.version,
            content_type: None,
            attributes: HashMap::new(),
            sha256: None,
            crc32c: None,
            md5: None,
        }
    }
}

impl StoredObjectMeta {
    pub fn from_meta_and_attributes(value: object_store::ObjectMeta, attrs: &Attributes) -> Self {
        let mut content_type = None;
        let mut attributes = HashMap::new();
        for (key, val) in attrs.iter() {
            match key {
                Attribute::ContentType => {
                    content_type = Some(val.as_ref().to_string());
                }
                Attribute::Metadata(name) => {
                    attributes.insert(name.as_ref().to_string(), val.as_ref().to_string());
                }
                _ => {}
            }
        }
        Self {
            path: value.location.to_string(),
            size: value.size,
            last_modified: value.last_modified.to_rfc3339(),
            etag: value.e_tag,
            version: value.version,
            content_type,
            attributes,
            sha256: None,
            crc32c: None,
            md5: None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PutConditionalOptions {
    pub if_not_exists: bool,
    pub if_match: Option<String>,
    pub if_none_match: Option<String>,
    pub content_type: Option<String>,
    pub attributes: HashMap<String, String>,
    pub checksum: bool,
    pub expected_sha256: Option<String>,
    pub expected_crc32c: Option<String>,
    pub expected_md5: Option<String>,
    pub kms_key_name: Option<String>,
}

impl PutConditionalOptions {
    pub fn validate_expected_digests(&self) -> Result<(), StorageError> {
        if let Some(ref sha) = self.expected_sha256 {
            validate_expected_hex("expected_sha256", sha, 64)?;
        }
        if let Some(ref crc) = self.expected_crc32c {
            validate_expected_hex("expected_crc32c", crc, 8)?;
        }
        if let Some(ref md5) = self.expected_md5 {
            validate_expected_hex("expected_md5", md5, 32)?;
        }
        Ok(())
    }
}

pub(super) fn resolve_s3_endpoint(
    endpoint: Option<String>,
    bucket: &str,
    virtual_hosted_style: bool,
) -> Result<Option<String>, StorageError> {
    let Some(raw) = endpoint else {
        return Ok(None);
    };
    if !virtual_hosted_style {
        return Ok(Some(raw));
    }
    let mut parsed = Url::parse(&raw)
        .map_err(|e| StorageError::InvalidUrl(raw.clone(), format!("invalid S3 endpoint: {e}")))?;
    if matches!(parsed.host(), Some(url::Host::Ipv4(_) | url::Host::Ipv6(_))) {
        return Err(StorageError::InvalidInput(format!(
            "virtual_hosted_style requires a DNS endpoint host; IP-literal endpoint `{raw}` cannot carry a bucket subdomain"
        )));
    }
    if let Some(url::Host::Domain(domain)) = parsed.host() {
        let bucket_dot = format!("{bucket}.");
        if !domain.starts_with(&bucket_dot) {
            let new_host = format!("{bucket}.{domain}");
            parsed.set_host(Some(&new_host)).map_err(|e| {
                StorageError::InvalidUrl(raw, format!("invalid virtual-hosted S3 host: {e}"))
            })?;
        }
    }
    Ok(Some(parsed.to_string().trim_end_matches('/').to_string()))
}

const LOOPBACK_PROXY_EXCLUDES: &str = "127.0.0.1,localhost,.localhost,::1,metadata.google.internal";

fn ambient_proxy_url() -> Option<String> {
    for key in [
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn merged_loopback_proxy_excludes() -> String {
    for key in ["NO_PROXY", "no_proxy"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return format!("{trimmed},{LOOPBACK_PROXY_EXCLUDES}");
            }
        }
    }
    LOOPBACK_PROXY_EXCLUDES.to_string()
}

pub(super) fn build_http_client_options(
    allow_http: bool,
    endpoint: Option<&str>,
    default_headers: Option<http::HeaderMap>,
    explicit_proxy_url: Option<&str>,
) -> ClientOptions {
    let mut opts = ClientOptions::new()
        .with_pool_max_idle_per_host(64)
        .with_pool_idle_timeout(Duration::from_secs(90))
        .with_connect_timeout(Duration::from_secs(10))
        .with_timeout(Duration::from_secs(300))
        .with_http2_keep_alive_interval(Duration::from_secs(30))
        .with_allow_http(allow_http);
    if let Some(proxy_url) = explicit_proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        opts = opts.with_proxy_url(proxy_url);
    } else if endpoint.is_some_and(url_is_local_endpoint) {
        opts = opts.with_proxy_excludes(merged_loopback_proxy_excludes());
        if let Some(proxy_url) = ambient_proxy_url() {
            opts = opts.with_proxy_url(proxy_url);
        }
    }
    if let Some(headers) = default_headers
        && !headers.is_empty()
    {
        opts = opts.with_default_headers(headers);
    }
    opts
}

#[derive(Clone, Debug)]
pub enum BackendConfig {
    Memory,
    Local {
        root: String,
    },
    S3 {
        bucket: String,
        region: Option<String>,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        session_token: Option<String>,
        virtual_hosted_style: bool,
        endpoint: Option<String>,
        proxy_url: Option<String>,
        allow_http: bool,
    },
    Gcs {
        bucket: String,
        service_account_path: Option<String>,
        service_account_key: Option<String>,
        application_credentials_path: Option<String>,
        access_token: Option<String>,
        credential_cache: Option<SharedGcpTokenCacheHandle>,
        quota_project_id: Option<String>,
        kms_key_name: Option<String>,
        endpoint: Option<String>,
        allow_http: bool,
        skip_signature: bool,
        allow_ambient_adc: bool,
    },
    Azure {
        container: String,
        account: Option<String>,
        access_key: Option<String>,
        sas_token: Option<String>,
        tenant_id: Option<String>,
        client_id: Option<String>,
        client_secret: Option<String>,
        endpoint: Option<String>,
        allow_http: bool,
    },
    Oci {
        bucket: String,
        namespace: String,
        region: String,
        endpoint: Option<String>,
        credentials: Option<OciCavageCredentials>,
    },
    R2 {
        bucket: String,
        account_id: String,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        jurisdiction: Option<String>,
        endpoint: Option<String>,
        allow_http: bool,
    },
    Http {
        url: String,
        allow_http: bool,
        headers: HashMap<String, String>,
    },
}

impl BackendConfig {
    /// Return `true` when the backend executes `rename` atomically without a `copy + delete` fallback.
    pub const fn supports_atomic_rename(&self) -> bool {
        matches!(self, Self::Memory | Self::Local { .. } | Self::Oci { .. })
    }
}

/// Collect outbound HTTP headers from the JSON `headers` option and `header.<name>` /
/// `http_header.<name>` keys; every other option key is backend configuration, not a header.
pub(super) fn parse_http_headers_from_options(
    opts: &HashMap<String, String>,
) -> Result<HashMap<String, String>, StorageError> {
    let mut headers = HashMap::new();
    if let Some(raw_json) = opts.get("headers") {
        let parsed: HashMap<String, String> = serde_json::from_str(raw_json).map_err(|e| {
            StorageError::InvalidInput(format!("invalid Http headers JSON `{raw_json}`: {e}"))
        })?;
        headers.extend(parsed);
    }
    for (k, v) in opts {
        let Some(header_name) = k
            .strip_prefix("header.")
            .or_else(|| k.strip_prefix("http_header."))
        else {
            continue;
        };
        let header_name = header_name.trim();
        if !header_name.is_empty() {
            headers.insert(header_name.to_string(), v.clone());
        }
    }
    Ok(headers)
}

/// Parse an Azure Shared Access Signature query string into decoded `(key, value)` pairs.
pub(super) fn parse_azure_sas_query_pairs(
    raw_sas: &str,
) -> Result<Vec<(String, String)>, StorageError> {
    let without_prefix = raw_sas.trim().trim_start_matches('?').trim();
    if without_prefix.is_empty() || without_prefix.chars().any(char::is_whitespace) {
        return Err(StorageError::InvalidInput(
            "invalid Azure sas_token: expected non-empty query string".to_string(),
        ));
    }
    for segment in without_prefix.split('&') {
        let Some((raw_k, raw_v)) = segment.split_once('=') else {
            return Err(StorageError::InvalidInput(format!(
                "invalid Azure sas_token segment '{segment}': expected key=value query pairs"
            )));
        };
        if raw_k.is_empty() || raw_v.is_empty() {
            return Err(StorageError::InvalidInput(format!(
                "invalid Azure sas_token segment '{segment}': key and value must be non-empty"
            )));
        }
    }
    let pairs: Vec<(String, String)> = url::form_urlencoded::parse(without_prefix.as_bytes())
        .into_owned()
        .collect();
    if pairs.is_empty()
        || pairs.iter().any(|(k, v)| {
            k.is_empty() || v.is_empty() || k.contains('\u{FFFD}') || v.contains('\u{FFFD}')
        })
    {
        return Err(StorageError::InvalidInput(
            "invalid Azure sas_token: query pairs must be non-empty valid UTF-8".to_string(),
        ));
    }
    Ok(pairs)
}
