use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Duration;

use futures_util::TryStreamExt;
use http_body_util::{BodyDataStream, StreamBody};
use object_store::client::{
    ClientConfigKey, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpResponseBody,
    HttpService,
};
use object_store::path::Path as StorePath;
use object_store::{Attribute, AttributeValue, Attributes, ClientOptions};
use url::Url;
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::SharedGcpTokenCacheHandle;
use vertebra_core::tls::{CaRootMode, TlsClientConfigOptions, build_rustls_client_config};
use vertebra_core::util::url_is_local_endpoint;

use crate::oci::OciCavageCredentials;

use super::StorageError;
use super::digest::validate_expected_hex;

pub(super) const GCS_KMS_KEY_HEADER: &str = "x-goog-encryption-kms-key-name";

#[derive(Clone, Debug)]
pub(super) struct GcsKmsKeyOverride(pub(super) http::HeaderValue);

pub(super) fn validate_kms_key_name(raw: &str) -> Result<http::HeaderValue, StorageError> {
    crate::signing::validate_kms_key_name_header(raw).map_err(StorageError::from)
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

fn map_http_client_error(
    err: impl std::error::Error + Send + Sync + 'static,
) -> object_store::Error {
    object_store::Error::Generic {
        store: "HTTP client",
        source: Box::new(err),
    }
}

fn parse_client_bool(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "on" | "yes" | "y"
    )
}

fn parse_client_duration(raw: &str) -> Option<Duration> {
    let mut total = Duration::ZERO;
    let mut matched = false;
    for token in raw.split_whitespace() {
        let split_idx = token.find(|c: char| !c.is_ascii_digit())?;
        let (num_str, unit) = token.split_at(split_idx);
        let value: u64 = num_str.parse().ok()?;
        let part = match unit {
            "ns" => Duration::from_nanos(value),
            "us" | "µs" => Duration::from_micros(value),
            "ms" => Duration::from_millis(value),
            "s" => Duration::from_secs(value),
            "m" => Duration::from_secs(value.checked_mul(60)?),
            "h" => Duration::from_secs(value.checked_mul(3_600)?),
            "d" => Duration::from_secs(value.checked_mul(86_400)?),
            _ => return None,
        };
        total = total.checked_add(part)?;
        matched = true;
    }
    matched.then_some(total)
}

pub(crate) fn is_http_endpoint(raw: &str) -> bool {
    let trimmed = raw.trim();
    Url::parse(trimmed)
        .ok()
        .is_some_and(|u| u.scheme() == "http")
        || trimmed
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
}

pub(crate) fn validate_tls_profile_endpoint(
    tls_profile: TlsProfile,
    allow_http: bool,
    endpoint: Option<&str>,
) -> Result<(), StorageError> {
    if tls_profile != TlsProfile::Strict {
        return Ok(());
    }
    if allow_http {
        return Err(StorageError::InvalidInput(
            "tls_profile='strict' cannot be combined with allow_http=true".to_string(),
        ));
    }
    if endpoint.is_some_and(is_http_endpoint) {
        return Err(StorageError::InvalidInput(
            "tls_profile='strict' requires an https:// endpoint; http:// is not allowed"
                .to_string(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct TlsProfileConnector {
    pub(super) tls_profile: TlsProfile,
}

impl TlsProfileConnector {
    pub(super) const fn new(tls_profile: TlsProfile) -> Self {
        Self { tls_profile }
    }
}

fn build_strict_rustls_client_config(
    extra_roots: Vec<rustls::pki_types::CertificateDer<'static>>,
    alpn_protocols: Vec<Vec<u8>>,
) -> Result<rustls::ClientConfig, vertebra_core::tls::TlsClientConfigError> {
    let mut options = TlsClientConfigOptions::new(TlsProfile::Strict);
    options.ca_root_mode = CaRootMode::Extend;
    options.extra_der_roots = &extra_roots;
    options.alpn_protocols = alpn_protocols;
    build_rustls_client_config(&options)
}

pub(crate) fn build_http_client(
    tls_profile: TlsProfile,
    timeouts: HttpTimeoutConfig,
    loopback: bool,
    pool_max_idle_per_host: usize,
    http2_keep_alive_interval: Option<Duration>,
) -> Result<reqwest::Client, StorageError> {
    let connect_timeout = timeouts
        .connect_timeout
        .unwrap_or_else(|| Duration::from_secs_f64(DEFAULT_CONNECT_TIMEOUT_SECONDS));
    let request_timeout = timeouts
        .request_timeout
        .unwrap_or_else(|| Duration::from_secs_f64(DEFAULT_REQUEST_TIMEOUT_SECONDS));
    let mut builder = reqwest::Client::builder()
        .pool_max_idle_per_host(pool_max_idle_per_host)
        .pool_idle_timeout(Duration::from_secs(90))
        .connect_timeout(connect_timeout)
        .timeout(request_timeout);
    if loopback {
        builder = builder.no_proxy();
    }
    if let Some(interval) = http2_keep_alive_interval {
        builder = builder.http2_keep_alive_interval(interval);
    }
    if tls_profile == TlsProfile::Strict {
        let tls_config = build_strict_rustls_client_config(
            Vec::new(),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
        )
        .map_err(|e| {
            StorageError::InvalidInput(format!("failed to configure strict TLS client: {e}"))
        })?;
        builder = builder
            .https_only(true)
            .tls_backend_preconfigured(tls_config);
    }
    builder
        .build()
        .map_err(|e| StorageError::InvalidInput(format!("failed to build HTTP client: {e}")))
}

static SHARED_LOOPBACK_CLIENT: LazyLock<Result<reqwest::Client, String>> = LazyLock::new(|| {
    build_http_client(
        TlsProfile::Compatible,
        HttpTimeoutConfig::default(),
        true,
        64,
        Some(Duration::from_secs(30)),
    )
    .map_err(|e| e.to_string())
});

static SHARED_HTTP_CLIENT: LazyLock<Result<reqwest::Client, String>> = LazyLock::new(|| {
    build_http_client(
        TlsProfile::Compatible,
        HttpTimeoutConfig::default(),
        false,
        64,
        Some(Duration::from_secs(30)),
    )
    .map_err(|e| e.to_string())
});

static SHARED_STRICT_LOOPBACK_CLIENT: LazyLock<Result<reqwest::Client, String>> =
    LazyLock::new(|| {
        build_http_client(
            TlsProfile::Strict,
            HttpTimeoutConfig::default(),
            true,
            64,
            Some(Duration::from_secs(30)),
        )
        .map_err(|e| e.to_string())
    });

static SHARED_STRICT_HTTP_CLIENT: LazyLock<Result<reqwest::Client, String>> = LazyLock::new(|| {
    build_http_client(
        TlsProfile::Strict,
        HttpTimeoutConfig::default(),
        false,
        64,
        Some(Duration::from_secs(30)),
    )
    .map_err(|e| e.to_string())
});

pub(crate) fn select_http_client(
    endpoint: &str,
    tls_profile: TlsProfile,
    timeouts: HttpTimeoutConfig,
) -> Result<reqwest::Client, StorageError> {
    let loopback = url_is_local_endpoint(endpoint);
    if timeouts == HttpTimeoutConfig::default() {
        let client = match (tls_profile, loopback) {
            (TlsProfile::Compatible, true) => &*SHARED_LOOPBACK_CLIENT,
            (TlsProfile::Compatible, false) => &*SHARED_HTTP_CLIENT,
            (TlsProfile::Strict, true) => &*SHARED_STRICT_LOOPBACK_CLIENT,
            (TlsProfile::Strict, false) => &*SHARED_STRICT_HTTP_CLIENT,
        };
        return client
            .as_ref()
            .cloned()
            .map_err(|msg| StorageError::InvalidInput(msg.clone()));
    }
    build_http_client(
        tls_profile,
        timeouts,
        loopback,
        64,
        Some(Duration::from_secs(30)),
    )
}

fn opt_bool(options: &ClientOptions, key: ClientConfigKey) -> bool {
    options
        .get_config_value(&key)
        .is_some_and(|v| parse_client_bool(&v))
}

fn opt_duration(options: &ClientOptions, key: ClientConfigKey) -> Option<Duration> {
    options
        .get_config_value(&key)
        .and_then(|v| parse_client_duration(&v))
}

fn build_strict_reqwest_client(options: &ClientOptions) -> object_store::Result<reqwest::Client> {
    if opt_bool(options, ClientConfigKey::AllowInvalidCertificates) {
        return Err(object_store::Error::Generic {
            store: "HTTP client",
            source: "tls_profile='strict' cannot be combined with allow_invalid_certificates=true"
                .into(),
        });
    }

    let mut builder = reqwest::ClientBuilder::new().user_agent(
        options
            .get_config_value(&ClientConfigKey::UserAgent)
            .unwrap_or_else(|| concat!("vertebra-storage/", env!("CARGO_PKG_VERSION")).to_string()),
    );
    if let Some(headers) = options.get_default_headers() {
        builder = builder.default_headers(headers.clone());
    }

    let mut extra_roots = Vec::new();
    if let Some(proxy_url) = options.get_config_value(&ClientConfigKey::ProxyUrl) {
        let mut proxy = reqwest::Proxy::all(&proxy_url).map_err(map_http_client_error)?;
        if let Some(cert_pem) = options.get_config_value(&ClientConfigKey::ProxyCaCertificate) {
            let certs = vertebra_core::tls::parse_pem_certs(cert_pem.as_bytes())
                .map_err(|msg| map_http_client_error(std::io::Error::other(msg)))?;
            extra_roots.extend(certs);
        }
        if let Some(excludes) = options.get_config_value(&ClientConfigKey::ProxyExcludes) {
            proxy = proxy.no_proxy(reqwest::NoProxy::from_string(&excludes));
        }
        builder = builder.proxy(proxy);
    }

    if let Some(d) = opt_duration(options, ClientConfigKey::Timeout) {
        builder = builder.timeout(d);
    }
    if let Some(d) = opt_duration(options, ClientConfigKey::ConnectTimeout) {
        builder = builder.connect_timeout(d);
    }
    if let Some(d) = opt_duration(options, ClientConfigKey::PoolIdleTimeout) {
        builder = builder.pool_idle_timeout(d);
    }
    if let Some(n) = options
        .get_config_value(&ClientConfigKey::PoolMaxIdlePerHost)
        .and_then(|v| v.trim().parse::<usize>().ok())
    {
        builder = builder.pool_max_idle_per_host(n);
    }
    if let Some(d) = opt_duration(options, ClientConfigKey::Http2KeepAliveInterval) {
        builder = builder.http2_keep_alive_interval(d);
    }
    if let Some(d) = opt_duration(options, ClientConfigKey::Http2KeepAliveTimeout) {
        builder = builder.http2_keep_alive_timeout(d);
    }
    if opt_bool(options, ClientConfigKey::Http2KeepAliveWhileIdle) {
        builder = builder.http2_keep_alive_while_idle(true);
    }
    if let Some(n) = options
        .get_config_value(&ClientConfigKey::Http2MaxFrameSize)
        .and_then(|v| v.trim().parse::<u32>().ok())
    {
        builder = builder.http2_max_frame_size(Some(n));
    }

    let alpn_protocols = if opt_bool(options, ClientConfigKey::Http2Only) {
        builder = builder.http2_prior_knowledge();
        vec![b"h2".to_vec()]
    } else if opt_bool(options, ClientConfigKey::Http1Only) {
        builder = builder.http1_only();
        vec![b"http/1.1".to_vec()]
    } else {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    };

    let allow_http = opt_bool(options, ClientConfigKey::AllowHttp);
    let tls_config = build_strict_rustls_client_config(extra_roots, alpn_protocols)
        .map_err(map_http_client_error)?;

    builder
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .https_only(!allow_http)
        .tls_backend_preconfigured(tls_config)
        .build()
        .map_err(map_http_client_error)
}

#[derive(Debug, Clone)]
struct StrictReqwestService {
    client: reqwest::Client,
}

fn classify_reqwest_error(err: reqwest::Error) -> HttpError {
    let kind = if err.is_timeout() {
        HttpErrorKind::Timeout
    } else if err.is_connect() {
        HttpErrorKind::Connect
    } else if err.is_decode() {
        HttpErrorKind::Decode
    } else {
        HttpErrorKind::Unknown
    };
    HttpError::new(kind, err.without_url())
}

#[async_trait::async_trait]
impl HttpService for StrictReqwestService {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let (parts, body) = req.into_parts();
        let url: reqwest::Url = parts
            .uri
            .to_string()
            .parse()
            .map_err(|e| HttpError::new(HttpErrorKind::Request, e))?;
        let mut out_req = reqwest::Request::new(parts.method, url);
        *out_req.headers_mut() = parts.headers;
        *out_req.body_mut() = Some(match body.as_bytes() {
            Some(bytes) => reqwest::Body::from(bytes.clone()),
            None => reqwest::Body::wrap_stream(BodyDataStream::new(body)),
        });

        let resp = self
            .client
            .execute(out_req)
            .await
            .map_err(classify_reqwest_error)?;
        let status = resp.status();
        let version = resp.version();
        let headers = resp.headers().clone();
        let stream = resp
            .bytes_stream()
            .map_ok(hyper::body::Frame::data)
            .map_err(classify_reqwest_error);
        let resp_body = HttpResponseBody::new(StreamBody::new(stream));
        let mut http_resp = http::Response::new(resp_body);
        *http_resp.status_mut() = status;
        *http_resp.version_mut() = version;
        *http_resp.headers_mut() = headers;
        Ok(http_resp)
    }
}

impl object_store::client::HttpConnector for TlsProfileConnector {
    fn connect(
        &self,
        options: &ClientOptions,
    ) -> object_store::Result<object_store::client::HttpClient> {
        match self.tls_profile {
            TlsProfile::Compatible => {
                object_store::client::ReqwestConnector::default().connect(options)
            }
            TlsProfile::Strict => {
                let client = build_strict_reqwest_client(options)?;
                Ok(object_store::client::HttpClient::new(
                    StrictReqwestService { client },
                ))
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct GcsKmsHttpConnector {
    pub(super) default_kms_key: Option<http::HeaderValue>,
    pub(super) tls_profile: TlsProfile,
}

impl object_store::client::HttpConnector for GcsKmsHttpConnector {
    fn connect(
        &self,
        options: &ClientOptions,
    ) -> object_store::Result<object_store::client::HttpClient> {
        let inner = TlsProfileConnector::new(self.tls_profile).connect(options)?;
        Ok(object_store::client::HttpClient::new(GcsKmsHttpService {
            inner,
            default_kms_key: self.default_kms_key.clone(),
        }))
    }
}

pub(crate) fn redact_url_for_error(raw: &str) -> String {
    if let Ok(mut parsed) = Url::parse(raw) {
        if !parsed.username().is_empty() || parsed.password().is_some() {
            let _ = parsed.set_username("redacted");
            let _ = parsed.set_password(Some("redacted"));
        }
        if parsed.query().is_some() {
            parsed.set_query(Some("redacted"));
        }
        if parsed.fragment().is_some() {
            parsed.set_fragment(None);
        }
        return parsed.into();
    }
    let without_query = raw.split(['?', '#']).next().unwrap_or(raw);
    if let Some((scheme, rest)) = without_query.split_once("://")
        && let Some((_, host_and_path)) = rest.split_once('@')
    {
        return format!("{scheme}://redacted@{host_and_path}");
    }
    without_query.to_string()
}

fn reject_traversal_segments(raw: &str) -> Result<(), StorageError> {
    if raw.contains('\0') {
        return Err(StorageError::InvalidInput(
            "invalid storage path: NUL byte is not allowed".to_string(),
        ));
    }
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

pub(crate) fn validate_object_path(path: &str) -> Result<StorePath, StorageError> {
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
    let mut parsed = Url::parse(&raw).map_err(|e| {
        StorageError::InvalidUrl(
            redact_url_for_error(&raw),
            format!("invalid S3 endpoint: {e}"),
        )
    })?;
    if matches!(parsed.host(), Some(url::Host::Ipv4(_) | url::Host::Ipv6(_))) {
        return Err(StorageError::InvalidInput(format!(
            "virtual_hosted_style requires a DNS endpoint host; IP-literal endpoint `{}` cannot carry a bucket subdomain",
            redact_url_for_error(&raw)
        )));
    }
    if let Some(url::Host::Domain(domain)) = parsed.host() {
        let bucket_dot = format!("{bucket}.");
        if !domain.starts_with(&bucket_dot) {
            let new_host = format!("{bucket}.{domain}");
            parsed.set_host(Some(&new_host)).map_err(|e| {
                StorageError::InvalidUrl(
                    redact_url_for_error(&raw),
                    format!("invalid virtual-hosted S3 host: {e}"),
                )
            })?;
        }
    }
    Ok(Some(parsed.to_string().trim_end_matches('/').to_string()))
}

const LOOPBACK_PROXY_EXCLUDES: &str = "127.0.0.1,localhost,.localhost,::1,metadata.google.internal";

pub const DEFAULT_REQUEST_TIMEOUT_SECONDS: f64 = 300.0;
pub const DEFAULT_CONNECT_TIMEOUT_SECONDS: f64 = 10.0;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HttpTimeoutConfig {
    pub request_timeout: Option<Duration>,
    pub connect_timeout: Option<Duration>,
}

fn parse_timeout_seconds(key: &str, raw: &str) -> Result<Duration, StorageError> {
    let secs: f64 = raw.trim().parse().map_err(|_| {
        StorageError::InvalidInput(format!(
            "invalid {key} '{raw}': expected a positive finite number of seconds"
        ))
    })?;
    if !secs.is_finite() || secs <= 0.0 {
        return Err(StorageError::InvalidInput(format!(
            "invalid {key} '{raw}': expected a positive finite number of seconds"
        )));
    }
    let dur = Duration::try_from_secs_f64(secs).map_err(|_| {
        StorageError::InvalidInput(format!("invalid {key} '{raw}': duration out of range"))
    })?;
    if dur.is_zero() {
        return Err(StorageError::InvalidInput(format!(
            "invalid {key} '{raw}': duration must be at least 1 nanosecond"
        )));
    }
    Ok(dur)
}

pub(super) fn parse_timeout_options(
    opts: &HashMap<String, String>,
) -> Result<HttpTimeoutConfig, StorageError> {
    let request_timeout = opts
        .get("request_timeout_seconds")
        .map(|raw| parse_timeout_seconds("request_timeout_seconds", raw))
        .transpose()?;
    let connect_timeout = opts
        .get("connect_timeout_seconds")
        .map(|raw| parse_timeout_seconds("connect_timeout_seconds", raw))
        .transpose()?;
    Ok(HttpTimeoutConfig {
        request_timeout,
        connect_timeout,
    })
}

pub(super) fn build_retry_config(timeouts: HttpTimeoutConfig) -> object_store::RetryConfig {
    let mut cfg = object_store::RetryConfig::default();
    if let Some(req_timeout) = timeouts.request_timeout {
        cfg.retry_timeout = cfg.retry_timeout.min(req_timeout.mul_f64(0.8));
    }
    cfg
}

fn first_non_empty_env(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        std::env::var(key)
            .ok()
            .map(|val| val.trim().to_string())
            .filter(|s| !s.is_empty())
    })
}

fn ambient_proxy_url() -> Option<String> {
    first_non_empty_env(&[
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
    ])
}

fn merged_loopback_proxy_excludes() -> String {
    match first_non_empty_env(&["NO_PROXY", "no_proxy"]) {
        Some(existing) => format!("{existing},{LOOPBACK_PROXY_EXCLUDES}"),
        None => LOOPBACK_PROXY_EXCLUDES.to_string(),
    }
}

pub(super) fn build_http_client_options(
    allow_http: bool,
    endpoint: Option<&str>,
    default_headers: Option<http::HeaderMap>,
    explicit_proxy_url: Option<&str>,
    timeouts: HttpTimeoutConfig,
) -> ClientOptions {
    let connect_timeout = timeouts
        .connect_timeout
        .unwrap_or_else(|| Duration::from_secs_f64(DEFAULT_CONNECT_TIMEOUT_SECONDS));
    let request_timeout = timeouts
        .request_timeout
        .unwrap_or_else(|| Duration::from_secs_f64(DEFAULT_REQUEST_TIMEOUT_SECONDS));
    let mut opts = ClientOptions::new()
        .with_pool_max_idle_per_host(64)
        .with_pool_idle_timeout(Duration::from_secs(90))
        .with_connect_timeout(connect_timeout)
        .with_timeout(request_timeout)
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

#[derive(Clone)]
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
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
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
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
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
        token_endpoint: Option<String>,
        allow_http: bool,
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
    },
    Oci {
        bucket: String,
        namespace: String,
        region: String,
        endpoint: Option<String>,
        credentials: Option<OciCavageCredentials>,
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
    },
    R2 {
        bucket: String,
        account_id: String,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        jurisdiction: Option<String>,
        endpoint: Option<String>,
        allow_http: bool,
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
    },
    Http {
        url: String,
        allow_http: bool,
        headers: HashMap<String, String>,
        tls_profile: TlsProfile,
        timeouts: HttpTimeoutConfig,
    },
}

impl std::fmt::Debug for BackendConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Memory => f.write_str("Memory"),
            Self::Local { root } => f.debug_struct("Local").field("root", root).finish(),
            Self::S3 {
                bucket,
                region,
                access_key_id,
                secret_access_key,
                session_token,
                virtual_hosted_style,
                endpoint,
                proxy_url,
                allow_http,
                tls_profile,
                timeouts,
            } => f
                .debug_struct("S3")
                .field("bucket", bucket)
                .field("region", region)
                .field("access_key_id", access_key_id)
                .field(
                    "secret_access_key",
                    &secret_access_key.as_ref().map(|_| "<redacted>"),
                )
                .field(
                    "session_token",
                    &session_token.as_ref().map(|_| "<redacted>"),
                )
                .field("virtual_hosted_style", virtual_hosted_style)
                .field("endpoint", &endpoint.as_deref().map(redact_url_for_error))
                .field("proxy_url", &proxy_url.as_deref().map(redact_url_for_error))
                .field("allow_http", allow_http)
                .field("tls_profile", tls_profile)
                .field("timeouts", timeouts)
                .finish(),
            Self::Gcs {
                bucket,
                service_account_path,
                service_account_key,
                application_credentials_path,
                access_token,
                credential_cache,
                quota_project_id,
                kms_key_name,
                endpoint,
                allow_http,
                skip_signature,
                allow_ambient_adc,
                tls_profile,
                timeouts,
            } => f
                .debug_struct("Gcs")
                .field("bucket", bucket)
                .field("service_account_path", service_account_path)
                .field(
                    "service_account_key",
                    &service_account_key.as_ref().map(|_| "<redacted>"),
                )
                .field("application_credentials_path", application_credentials_path)
                .field("access_token", &access_token.as_ref().map(|_| "<redacted>"))
                .field(
                    "credential_cache",
                    &credential_cache.as_ref().map(|_| "<token-cache>"),
                )
                .field("quota_project_id", quota_project_id)
                .field("kms_key_name", kms_key_name)
                .field("endpoint", &endpoint.as_deref().map(redact_url_for_error))
                .field("allow_http", allow_http)
                .field("skip_signature", skip_signature)
                .field("allow_ambient_adc", allow_ambient_adc)
                .field("tls_profile", tls_profile)
                .field("timeouts", timeouts)
                .finish(),
            Self::Azure {
                container,
                account,
                access_key,
                sas_token,
                tenant_id,
                client_id,
                client_secret,
                endpoint,
                token_endpoint,
                allow_http,
                tls_profile,
                timeouts,
            } => f
                .debug_struct("Azure")
                .field("container", container)
                .field("account", account)
                .field("access_key", &access_key.as_ref().map(|_| "<redacted>"))
                .field("sas_token", &sas_token.as_ref().map(|_| "<redacted>"))
                .field("tenant_id", tenant_id)
                .field("client_id", client_id)
                .field(
                    "client_secret",
                    &client_secret.as_ref().map(|_| "<redacted>"),
                )
                .field("endpoint", &endpoint.as_deref().map(redact_url_for_error))
                .field(
                    "token_endpoint",
                    &token_endpoint.as_deref().map(redact_url_for_error),
                )
                .field("allow_http", allow_http)
                .field("tls_profile", tls_profile)
                .field("timeouts", timeouts)
                .finish(),
            Self::Oci {
                bucket,
                namespace,
                region,
                endpoint,
                credentials,
                tls_profile,
                timeouts,
            } => f
                .debug_struct("Oci")
                .field("bucket", bucket)
                .field("namespace", namespace)
                .field("region", region)
                .field("endpoint", &endpoint.as_deref().map(redact_url_for_error))
                .field("credentials", credentials)
                .field("tls_profile", tls_profile)
                .field("timeouts", timeouts)
                .finish(),
            Self::R2 {
                bucket,
                account_id,
                access_key_id,
                secret_access_key,
                jurisdiction,
                endpoint,
                allow_http,
                tls_profile,
                timeouts,
            } => f
                .debug_struct("R2")
                .field("bucket", bucket)
                .field("account_id", account_id)
                .field("access_key_id", access_key_id)
                .field(
                    "secret_access_key",
                    &secret_access_key.as_ref().map(|_| "<redacted>"),
                )
                .field("jurisdiction", jurisdiction)
                .field("endpoint", &endpoint.as_deref().map(redact_url_for_error))
                .field("allow_http", allow_http)
                .field("tls_profile", tls_profile)
                .field("timeouts", timeouts)
                .finish(),
            Self::Http {
                url,
                allow_http,
                headers,
                tls_profile,
                timeouts,
            } => {
                let redacted_headers: Vec<(&str, &str)> =
                    headers.keys().map(|k| (k.as_str(), "<redacted>")).collect();
                f.debug_struct("Http")
                    .field("url", &redact_url_for_error(url))
                    .field("allow_http", allow_http)
                    .field("headers", &redacted_headers)
                    .field("tls_profile", tls_profile)
                    .field("timeouts", timeouts)
                    .finish()
            }
        }
    }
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
            return Err(StorageError::InvalidInput(
                "invalid Azure sas_token: expected key=value query pairs".to_string(),
            ));
        };
        if raw_k.is_empty() || raw_v.is_empty() {
            return Err(StorageError::InvalidInput(
                "invalid Azure sas_token: query pair key and value must be non-empty".to_string(),
            ));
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

#[cfg(test)]
mod tests {
    use object_store::client::HttpConnector;

    use super::*;

    #[test]
    fn tls_profile_connector_builds_strict_client_and_preserves_options() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::HeaderName::from_static("x-test-header"),
            http::HeaderValue::from_static("strict-ok"),
        );
        let opts = build_http_client_options(
            false,
            Some("https://storage.example.com"),
            Some(headers),
            Some("http://127.0.0.1:8888"),
            HttpTimeoutConfig::default(),
        );
        let connector = TlsProfileConnector::new(TlsProfile::Strict);
        assert!(connector.connect(&opts).is_ok());

        let gcs_connector = GcsKmsHttpConnector {
            default_kms_key: None,
            tls_profile: TlsProfile::Strict,
        };
        assert!(gcs_connector.connect(&opts).is_ok());

        let insecure_opts = opts.with_config(ClientConfigKey::AllowInvalidCertificates, "true");
        assert!(connector.connect(&insecure_opts).is_err());
    }

    #[test]
    fn validate_tls_profile_endpoint_rejects_strict_with_http() {
        assert!(
            validate_tls_profile_endpoint(TlsProfile::Compatible, true, Some("http://127.0.0.1:9"))
                .is_ok()
        );
        assert!(
            validate_tls_profile_endpoint(TlsProfile::Strict, false, Some("https://example.com"))
                .is_ok()
        );
        assert!(
            validate_tls_profile_endpoint(TlsProfile::Strict, true, Some("https://example.com"))
                .is_err()
        );
        assert!(
            validate_tls_profile_endpoint(TlsProfile::Strict, false, Some("http://127.0.0.1:9"))
                .is_err()
        );
        assert!(
            validate_tls_profile_endpoint(TlsProfile::Strict, false, Some("  HTTP://127.0.0.1:9 "))
                .is_err()
        );
    }

    #[test]
    fn parse_timeout_options_and_client_options_defaults_and_validation() {
        let empty = HashMap::new();
        let defaults = parse_timeout_options(&empty).expect("empty options parse");
        assert_eq!(defaults, HttpTimeoutConfig::default());

        let default_client_opts = build_http_client_options(false, None, None, None, defaults);
        assert_eq!(
            default_client_opts.get_config_value(&ClientConfigKey::Timeout),
            Some("5m".to_string())
        );
        assert_eq!(
            default_client_opts.get_config_value(&ClientConfigKey::ConnectTimeout),
            Some("10s".to_string())
        );

        let custom_map = HashMap::from([
            ("request_timeout_seconds".to_string(), " 0.25 ".to_string()),
            ("connect_timeout_seconds".to_string(), "1.5".to_string()),
        ]);
        let custom = parse_timeout_options(&custom_map).expect("custom options parse");
        assert_eq!(custom.request_timeout, Some(Duration::from_millis(250)));
        assert_eq!(custom.connect_timeout, Some(Duration::from_millis(1500)));

        let custom_client_opts = build_http_client_options(false, None, None, None, custom);
        assert_eq!(
            custom_client_opts.get_config_value(&ClientConfigKey::Timeout),
            Some("250ms".to_string())
        );
        assert_eq!(
            custom_client_opts.get_config_value(&ClientConfigKey::ConnectTimeout),
            Some("1s 500ms".to_string())
        );
        assert!(
            TlsProfileConnector::new(TlsProfile::Strict)
                .connect(&custom_client_opts)
                .is_ok()
        );

        for bad in [
            "0", "-0.0", "-1.5", "nan", "NaN", "inf", "-inf", "abc", "", "1e-12", "1e300",
        ] {
            for key in ["request_timeout_seconds", "connect_timeout_seconds"] {
                let bad_opts = HashMap::from([(key.to_string(), bad.to_string())]);
                let err = parse_timeout_options(&bad_opts)
                    .expect_err(&format!("expected error for {key}={bad}"));
                assert!(matches!(err, StorageError::InvalidInput(_)));
            }
        }
    }
}
