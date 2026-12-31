//! Pooled `reqwest` client with in-flight permits, timeouts, and an address policy.

use std::collections::VecDeque;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tokio::runtime::Handle;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::AbortHandle;

use super::resolve::{AddressDenied, PolicyResolver, is_non_link_local, is_public};
use crate::sigv4::{SigV4Credentials, sign_headers};
use crate::tls::{
    CaRootMode, TlsClientConfigOptions, TlsProfile, build_rustls_client_config as build_shared_tls,
};

/// Which resolved addresses a client may connect to.
///
/// Every policy other than [`AddressPolicy::Any`] is checked against IP literals in the
/// request and redirect URLs and against every address the resolver returns, and turns
/// off environment proxies so the target host is always resolved and checked locally.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum AddressPolicy {
    /// Any address.
    #[default]
    Any,
    /// Only globally routable addresses.
    Public,
    /// Public, private, loopback, and unique-local addresses; refuses link-local
    /// (including `169.254.169.254` and `fe80::/10`), multicast, unspecified, and broadcast.
    Private,
}

impl AddressPolicy {
    /// Parse `"any"`, `"public"`, or `"private"`.
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "any" => Some(Self::Any),
            "public" => Some(Self::Public),
            "private" => Some(Self::Private),
            _ => None,
        }
    }

    /// The policy name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Any => "any",
            Self::Public => "public",
            Self::Private => "private",
        }
    }

    pub(crate) fn allows(self, addr: IpAddr) -> bool {
        match self {
            Self::Any => true,
            Self::Public => is_public(addr),
            Self::Private => is_non_link_local(addr),
        }
    }
}

/// Which phase of a request exceeded its deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeoutPhase {
    /// TCP or TLS setup.
    Connect,
    /// Gap between body chunks.
    Read,
    /// Whole-request deadline.
    Total,
}

/// Outbound request failure.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OutboundError {
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("HTTP client is closed")]
    Closed,
    #[error("timed out waiting for an HTTP connection permit")]
    PoolTimeout,
    #[error("connection failed: {0}")]
    Connect(String),
    #[error("{} timed out", match .0 { TimeoutPhase::Connect => "connect", TimeoutPhase::Read => "read", TimeoutPhase::Total => "request" })]
    Timeout(TimeoutPhase),
    #[error("address denied by policy: {0}")]
    AddressDenied(String),
    #[error("response body exceeds {limit} bytes")]
    TooLarge { limit: usize },
    #[error("protocol error: {0}")]
    Protocol(String),
}

/// Client construction settings.
///
/// [`Default`] negotiates HTTP/2 over TLS, pools up to 256 connections with 32 idle per host
/// kept for 90 s, waits 10 s for a pool slot or a connect and 120 s between reads, sets no total
/// timeout, pings HTTP/2 connections every 30 s, does not follow redirects (5 when enabled), caps
/// response bodies at 64 MiB, honours proxy environment variables, allows any address, and sends
/// `vertebra/<version>` as the user agent.
#[derive(Clone)]
pub struct OutboundClientConfig {
    pub http2: bool,
    pub http2_prior_knowledge: bool,
    pub max_connections: usize,
    pub pool_max_idle_per_host: usize,
    pub pool_idle_timeout: Duration,
    pub pool_timeout: Duration,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub timeout: Option<Duration>,
    pub http2_keep_alive_interval: Option<Duration>,
    pub follow_redirects: bool,
    pub max_redirects: usize,
    pub max_response_bytes: usize,
    pub default_headers: Vec<(String, String)>,
    pub trust_env: bool,
    pub ca_certificates: Option<Vec<u8>>,
    pub address_policy: AddressPolicy,
    pub user_agent: Option<String>,
    pub tls_profile: TlsProfile,
}

impl std::fmt::Debug for OutboundClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_headers: Vec<(&str, &str)> = self
            .default_headers
            .iter()
            .map(|(k, _)| (k.as_str(), "<redacted>"))
            .collect();
        f.debug_struct("OutboundClientConfig")
            .field("http2", &self.http2)
            .field("http2_prior_knowledge", &self.http2_prior_knowledge)
            .field("max_connections", &self.max_connections)
            .field("pool_max_idle_per_host", &self.pool_max_idle_per_host)
            .field("pool_idle_timeout", &self.pool_idle_timeout)
            .field("pool_timeout", &self.pool_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("read_timeout", &self.read_timeout)
            .field("timeout", &self.timeout)
            .field("http2_keep_alive_interval", &self.http2_keep_alive_interval)
            .field("follow_redirects", &self.follow_redirects)
            .field("max_redirects", &self.max_redirects)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("default_headers", &redacted_headers)
            .field("trust_env", &self.trust_env)
            .field(
                "ca_certificates",
                &self
                    .ca_certificates
                    .as_ref()
                    .map(|b| format!("<{} bytes>", b.len())),
            )
            .field("address_policy", &self.address_policy)
            .field("user_agent", &self.user_agent)
            .field("tls_profile", &self.tls_profile)
            .finish()
    }
}

impl Default for OutboundClientConfig {
    fn default() -> Self {
        Self {
            http2: true,
            http2_prior_knowledge: false,
            max_connections: 256,
            pool_max_idle_per_host: 32,
            pool_idle_timeout: Duration::from_secs(90),
            pool_timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_secs(120),
            timeout: None,
            http2_keep_alive_interval: Some(Duration::from_secs(30)),
            follow_redirects: false,
            max_redirects: 5,
            max_response_bytes: 64 * 1024 * 1024,
            default_headers: Vec::new(),
            trust_env: true,
            ca_certificates: None,
            address_policy: AddressPolicy::Any,
            user_agent: None,
            tls_profile: TlsProfile::Compatible,
        }
    }
}

/// One outbound request.
#[derive(Clone)]
pub struct OutboundRequest {
    pub method: http::Method,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<Bytes>,
    pub timeout: Option<Duration>,
    pub sigv4: Option<SigV4Credentials>,
}

fn redact_url_for_debug(raw: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(raw) else {
        return "<invalid-url>".to_string();
    };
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
    parsed.into()
}

impl std::fmt::Debug for OutboundRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_headers: Vec<(&str, &str)> = self
            .headers
            .iter()
            .map(|(k, _)| (k.as_str(), "<redacted>"))
            .collect();
        f.debug_struct("OutboundRequest")
            .field("method", &self.method)
            .field("url", &redact_url_for_debug(&self.url))
            .field("headers", &redacted_headers)
            .field(
                "body",
                &self.body.as_ref().map(|b| format!("<{} bytes>", b.len())),
            )
            .field("timeout", &self.timeout)
            .field("sigv4", &self.sigv4)
            .finish()
    }
}

impl OutboundRequest {
    /// A request with no headers, body, timeout override, or signature.
    pub fn new(method: http::Method, url: String) -> Self {
        Self {
            method,
            url,
            headers: Vec::new(),
            body: None,
            timeout: None,
            sigv4: None,
        }
    }

    /// A `GET` request.
    pub fn get(url: String) -> Self {
        Self::new(http::Method::GET, url)
    }
}

/// A response whose body was read in full.
#[derive(Clone, Debug)]
pub struct BufferedResponse {
    pub status: u16,
    pub http_version: &'static str,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

/// A response whose body is read chunk by chunk. Holds its permit until dropped.
pub struct StreamingResponse {
    pub status: u16,
    pub http_version: &'static str,
    pub headers: Vec<(String, String)>,
    response: reqwest::Response,
    started: Instant,
    timeout: Option<Duration>,
    _permit: OwnedSemaphorePermit,
}

impl StreamingResponse {
    /// Read the next body chunk, or `None` at the end of the body.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, OutboundError> {
        self.response
            .chunk()
            .await
            .map_err(|err| classify(err, self.started, self.timeout))
    }

    /// Declared `content-length`, if any.
    pub fn content_length(&self) -> Option<u64> {
        self.response.content_length()
    }

    /// First header value named `name` (lowercase).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Shared pooled client. Holds no event-loop state.
pub struct OutboundClient {
    http: reqwest::Client,
    default_headers: HeaderMap,
    permits: Arc<Semaphore>,
    pool_timeout: Duration,
    timeout: Option<Duration>,
    max_response_bytes: usize,
    address_policy: AddressPolicy,
    tls_profile: TlsProfile,
    follow_redirects: bool,
    max_redirects: usize,
    closed: AtomicBool,
}

impl std::fmt::Debug for OutboundClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutboundClient")
            .field("address_policy", &self.address_policy)
            .field("tls_profile", &self.tls_profile)
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

fn header_map(pairs: &[(String, String)]) -> Result<HeaderMap, OutboundError> {
    let mut map = HeaderMap::with_capacity(pairs.len());
    for (name, value) in pairs {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| OutboundError::InvalidRequest(format!("invalid header name {name:?}")))?;
        let value = HeaderValue::from_str(value).map_err(|_| {
            OutboundError::InvalidRequest(format!("invalid value for header {name}"))
        })?;
        map.insert(name, value);
    }
    Ok(map)
}

fn literal_host_denied(policy: AddressPolicy, url: &url::Url) -> Option<String> {
    let addr = match url.host()? {
        url::Host::Ipv4(v4) => IpAddr::V4(v4),
        url::Host::Ipv6(v6) => IpAddr::V6(v6),
        url::Host::Domain(_) => return None,
    };
    (!policy.allows(addr)).then(|| addr.to_string())
}

fn version_name(version: reqwest::Version) -> &'static str {
    match version {
        reqwest::Version::HTTP_09 => "HTTP/0.9",
        reqwest::Version::HTTP_10 => "HTTP/1.0",
        reqwest::Version::HTTP_2 => "HTTP/2.0",
        reqwest::Version::HTTP_3 => "HTTP/3.0",
        _ => "HTTP/1.1",
    }
}

fn classify(err: reqwest::Error, started: Instant, total: Option<Duration>) -> OutboundError {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&err);
    while let Some(current) = source {
        if let Some(denied) = current.downcast_ref::<AddressDenied>() {
            return OutboundError::AddressDenied(denied.0.clone());
        }
        source = current.source();
    }
    if err.is_timeout() {
        if err.is_connect() {
            return OutboundError::Timeout(TimeoutPhase::Connect);
        }
        if total.is_some_and(|limit| started.elapsed() >= limit) {
            return OutboundError::Timeout(TimeoutPhase::Total);
        }
        return OutboundError::Timeout(TimeoutPhase::Read);
    }
    let message = describe(&err);
    if err.is_builder() {
        return OutboundError::InvalidRequest(message);
    }
    if err.is_redirect() || err.is_decode() {
        return OutboundError::Protocol(message);
    }
    OutboundError::Connect(message)
}

fn describe(err: &reqwest::Error) -> String {
    let mut parts = Vec::new();
    let mut source = std::error::Error::source(err);
    while let Some(current) = source {
        parts.push(current.to_string());
        source = current.source();
    }
    if parts.is_empty() {
        parts.push(
            if err.is_connect() {
                "connect error"
            } else {
                "transport error"
            }
            .to_string(),
        );
    }
    parts.join(": ")
}

fn build_rustls_client_config(
    tls_profile: TlsProfile,
    ca_certificates: Option<&[u8]>,
    http2: bool,
    http2_prior_knowledge: bool,
) -> Result<rustls::ClientConfig, OutboundError> {
    let alpn_protocols = if !http2 {
        vec![b"http/1.1".to_vec()]
    } else if http2_prior_knowledge {
        vec![b"h2".to_vec()]
    } else {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    };
    let mut opts = TlsClientConfigOptions::new(tls_profile);
    opts.ca_pem = ca_certificates;
    opts.ca_root_mode = CaRootMode::Extend;
    opts.strict_ca_pem = true;
    opts.alpn_protocols = alpn_protocols;
    build_shared_tls(&opts).map_err(|e| OutboundError::InvalidRequest(e.to_string()))
}

impl OutboundClient {
    /// Build a client from `config`.
    pub fn new(config: OutboundClientConfig) -> Result<Arc<Self>, OutboundError> {
        let default_headers = header_map(&config.default_headers)?;
        let mut builder =
            reqwest::Client::builder()
                .tcp_nodelay(true)
                .pool_idle_timeout(config.pool_idle_timeout)
                .pool_max_idle_per_host(config.pool_max_idle_per_host)
                .connect_timeout(config.connect_timeout)
                .read_timeout(config.read_timeout)
                .redirect(reqwest::redirect::Policy::none())
                .user_agent(config.user_agent.clone().unwrap_or_else(|| {
                    concat!("vertebra/", env!("CARGO_PKG_VERSION")).to_string()
                }));
        if let Some(interval) = config.http2_keep_alive_interval {
            builder = builder
                .http2_keep_alive_interval(interval)
                .http2_keep_alive_while_idle(true);
        }
        if !config.trust_env || config.address_policy != AddressPolicy::Any {
            builder = builder.no_proxy();
        }
        if !config.http2 {
            builder = builder.http1_only();
        } else if config.http2_prior_knowledge {
            builder = builder.http2_prior_knowledge();
        }
        if config.tls_profile == TlsProfile::Strict {
            let rustls_cfg = build_rustls_client_config(
                config.tls_profile,
                config.ca_certificates.as_deref(),
                config.http2,
                config.http2_prior_knowledge,
            )?;
            builder = builder
                .https_only(true)
                .tls_backend_preconfigured(rustls_cfg);
        } else if let Some(pem) = &config.ca_certificates {
            let certs = reqwest::Certificate::from_pem_bundle(pem).map_err(|e| {
                OutboundError::InvalidRequest(format!("invalid CA certificate: {e}"))
            })?;
            if certs.is_empty() {
                return Err(OutboundError::InvalidRequest(
                    "invalid CA certificate: no PEM certificate blocks found".into(),
                ));
            }
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        if config.address_policy != AddressPolicy::Any {
            builder = builder.dns_resolver(Arc::new(PolicyResolver {
                policy: config.address_policy,
            }));
        }
        let http = builder
            .build()
            .map_err(|e| OutboundError::InvalidRequest(describe(&e)))?;
        Ok(Arc::new(Self {
            http,
            default_headers,
            permits: Arc::new(Semaphore::new(config.max_connections.max(1))),
            pool_timeout: config.pool_timeout,
            timeout: config.timeout,
            max_response_bytes: config.max_response_bytes,
            address_policy: config.address_policy,
            tls_profile: config.tls_profile,
            follow_redirects: config.follow_redirects,
            max_redirects: config.max_redirects,
            closed: AtomicBool::new(false),
        }))
    }

    /// The configured address policy.
    pub fn address_policy(&self) -> AddressPolicy {
        self.address_policy
    }

    /// The configured TLS profile.
    pub fn tls_profile(&self) -> TlsProfile {
        self.tls_profile
    }

    /// Whether the client follows redirects.
    pub fn follow_redirects(&self) -> bool {
        self.follow_redirects
    }

    /// The buffered-body limit.
    pub fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    /// Whether [`close`](Self::close) was called.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Refuse new requests. In-flight responses finish normally.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Send `request` and read the whole body up to `max_response_bytes`.
    pub async fn request(
        &self,
        request: OutboundRequest,
    ) -> Result<BufferedResponse, OutboundError> {
        let mut response = self.open(request).await?;
        let limit = self.max_response_bytes;
        if response
            .content_length()
            .is_some_and(|len| len > limit as u64)
        {
            return Err(OutboundError::TooLarge { limit });
        }
        let mut first: Option<Bytes> = None;
        let mut joined: Option<BytesMut> = None;
        let mut size = 0_usize;
        while let Some(chunk) = response.chunk().await? {
            size = size
                .checked_add(chunk.len())
                .ok_or(OutboundError::TooLarge { limit })?;
            if size > limit {
                return Err(OutboundError::TooLarge { limit });
            }
            match (&mut first, &mut joined) {
                (None, None) => first = Some(chunk),
                (Some(head), None) => {
                    let mut buf = BytesMut::with_capacity(size);
                    buf.extend_from_slice(head);
                    buf.extend_from_slice(&chunk);
                    joined = Some(buf);
                    first = None;
                }
                (_, Some(buf)) => buf.extend_from_slice(&chunk),
            }
        }
        let body = joined.map(BytesMut::freeze).or(first).unwrap_or_default();
        let status = response.status;
        let http_version = response.http_version;
        let headers = std::mem::take(&mut response.headers);
        drop(response);
        if matches!(http_version, "HTTP/1.1" | "HTTP/1.0") {
            // Let hyper-util's connection task return the HTTP/1.x socket to the idle
            // pool before an immediate sequential request opens a new TCP socket.
            tokio::task::yield_now().await;
        }
        Ok(BufferedResponse {
            status,
            http_version,
            headers,
            body,
        })
    }

    /// Send `request` and return once the response head arrives.
    pub async fn open(&self, request: OutboundRequest) -> Result<StreamingResponse, OutboundError> {
        if self.is_closed() {
            return Err(OutboundError::Closed);
        }
        let url = url::Url::parse(&request.url)
            .map_err(|e| OutboundError::InvalidRequest(format!("invalid URL: {e}")))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(OutboundError::InvalidRequest(format!(
                "unsupported URL scheme {:?}",
                url.scheme()
            )));
        }
        if self.tls_profile == TlsProfile::Strict && url.scheme() != "https" {
            return Err(OutboundError::InvalidRequest(format!(
                "cleartext {:?} URL is rejected when tls_profile is strict; use https://",
                url.scheme()
            )));
        }
        if let Some(denied) = literal_host_denied(self.address_policy, &url) {
            return Err(OutboundError::AddressDenied(denied));
        }
        let mut headers = self.default_headers.clone();
        for (name, value) in &request.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                OutboundError::InvalidRequest(format!("invalid header name {name:?}"))
            })?;
            let value = HeaderValue::from_str(value).map_err(|_| {
                OutboundError::InvalidRequest(format!("invalid value for header {name}"))
            })?;
            headers.insert(name, value);
        }
        let mut body = request.body.unwrap_or_default();
        if let Some(credentials) = &request.sigv4 {
            let signed = {
                let content_type = headers
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("application/json");
                let now = chrono::Utc::now().timestamp();
                sign_headers(
                    credentials,
                    request.method.as_str(),
                    url.as_str(),
                    &body,
                    content_type,
                    now,
                )
                .map_err(OutboundError::InvalidRequest)?
            };
            for (name, value) in signed {
                if name == "host" {
                    continue;
                }
                let name = HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| OutboundError::InvalidRequest("invalid signed header".into()))?;
                let value = HeaderValue::from_str(&value)
                    .map_err(|_| OutboundError::InvalidRequest("invalid signed header".into()))?;
                headers.insert(name, value);
            }
        }
        let permit = match tokio::time::timeout(
            self.pool_timeout,
            Arc::clone(&self.permits).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => return Err(OutboundError::Closed),
            Err(_) => return Err(OutboundError::PoolTimeout),
        };
        let timeout = request.timeout.or(self.timeout);
        let started = Instant::now();
        let response = if !self.follow_redirects {
            let mut builder = self.http.request(request.method, url).headers(headers);
            if !body.is_empty() {
                builder = builder.body(body);
            }
            if let Some(limit) = timeout {
                let Some(remaining) = limit.checked_sub(started.elapsed()) else {
                    return Err(OutboundError::Timeout(TimeoutPhase::Total));
                };
                if remaining.is_zero() {
                    return Err(OutboundError::Timeout(TimeoutPhase::Total));
                }
                builder = builder.timeout(remaining);
            }
            builder
                .send()
                .await
                .map_err(|err| classify(err, started, timeout))?
        } else {
            let mut current_method = request.method;
            let mut current_url = url;
            let mut hops = 0usize;
            loop {
                let mut builder = self
                    .http
                    .request(current_method.clone(), current_url.clone())
                    .headers(headers.clone());
                if !body.is_empty() {
                    builder = builder.body(body.clone());
                }
                if let Some(limit) = timeout {
                    let Some(remaining) = limit.checked_sub(started.elapsed()) else {
                        return Err(OutboundError::Timeout(TimeoutPhase::Total));
                    };
                    if remaining.is_zero() {
                        return Err(OutboundError::Timeout(TimeoutPhase::Total));
                    }
                    builder = builder.timeout(remaining);
                }
                let response = builder
                    .send()
                    .await
                    .map_err(|err| classify(err, started, timeout))?;

                if !is_redirect_status(response.status().as_u16()) {
                    break response;
                }
                let Some(raw_location) = response
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                else {
                    break response;
                };
                if hops >= self.max_redirects {
                    return Err(OutboundError::Protocol("too many redirects".into()));
                }
                let next_url = current_url.join(raw_location.trim()).map_err(|e| {
                    OutboundError::Protocol(format!("invalid redirect location: {e}"))
                })?;
                if !matches!(next_url.scheme(), "http" | "https") {
                    return Err(OutboundError::Protocol(format!(
                        "unsupported redirect scheme {:?}",
                        next_url.scheme()
                    )));
                }
                if (current_url.scheme() == "https" || self.tls_profile == TlsProfile::Strict)
                    && next_url.scheme() == "http"
                {
                    return Err(OutboundError::Protocol(
                        "refusing https to http redirect downgrade".into(),
                    ));
                }
                if let Some(denied) = literal_host_denied(self.address_policy, &next_url) {
                    return Err(OutboundError::AddressDenied(denied));
                }
                if current_url.origin() != next_url.origin() {
                    strip_cross_origin_headers(&mut headers);
                }
                let status_code = response.status().as_u16();
                if status_code == 303
                    && !matches!(current_method, http::Method::GET | http::Method::HEAD)
                    || matches!(status_code, 301 | 302) && current_method == http::Method::POST
                {
                    current_method = http::Method::GET;
                    body = Bytes::new();
                    headers.remove(reqwest::header::CONTENT_LENGTH);
                    headers.remove(reqwest::header::CONTENT_TYPE);
                    headers.remove(reqwest::header::TRANSFER_ENCODING);
                }
                current_url = next_url;
                hops += 1;
            }
        };
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();
        Ok(StreamingResponse {
            status: response.status().as_u16(),
            http_version: version_name(response.version()),
            headers,
            response,
            started,
            timeout,
            _permit: permit,
        })
    }
}

#[inline]
fn is_redirect_status(status: u16) -> bool {
    matches!(status, 301 | 302 | 303 | 307 | 308)
}

fn strip_cross_origin_headers(headers: &mut HeaderMap) {
    headers.remove(reqwest::header::AUTHORIZATION);
    headers.remove(reqwest::header::COOKIE);
    headers.remove(reqwest::header::PROXY_AUTHORIZATION);
    headers.remove("x-api-key");
    headers.remove("api-key");
    headers.remove("x-goog-api-key");
    headers.remove("x-amz-security-token");
    headers.remove("x-amz-date");
    headers.remove("x-amz-content-sha256");
    headers.remove(reqwest::header::HOST);
}

struct PumpState {
    chunks: VecDeque<Bytes>,
    buffered: usize,
    done: Option<Result<(), OutboundError>>,
}

struct PumpShared {
    state: Mutex<PumpState>,
    ready: Notify,
    drained: Notify,
}

/// Background reader that prefetches body chunks up to a byte bound.
pub struct BodyChunks {
    shared: Arc<PumpShared>,
    abort: AbortHandle,
}

impl BodyChunks {
    /// Spawn the reader for `response` on `runtime`.
    pub fn start(mut response: StreamingResponse, max_buffered: usize, runtime: &Handle) -> Self {
        let shared = Arc::new(PumpShared {
            state: Mutex::new(PumpState {
                chunks: VecDeque::new(),
                buffered: 0,
                done: None,
            }),
            ready: Notify::new(),
            drained: Notify::new(),
        });
        let reader = Arc::clone(&shared);
        let task = runtime.spawn(async move {
            loop {
                loop {
                    let full = reader
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .buffered
                        >= max_buffered;
                    if !full {
                        break;
                    }
                    reader.drained.notified().await;
                }
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        if chunk.is_empty() {
                            continue;
                        }
                        let mut state = reader.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.buffered = state.buffered.saturating_add(chunk.len());
                        state.chunks.push_back(chunk);
                        drop(state);
                        reader.ready.notify_one();
                    }
                    Ok(None) => {
                        let is_http1 = matches!(response.http_version, "HTTP/1.1" | "HTTP/1.0");
                        drop(response);
                        if is_http1 {
                            tokio::task::yield_now().await;
                        }
                        let mut state = reader.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.done = Some(Ok(()));
                        drop(state);
                        reader.ready.notify_one();
                        return;
                    }
                    Err(err) => {
                        drop(response);
                        let mut state = reader.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.done = Some(Err(err));
                        drop(state);
                        reader.ready.notify_one();
                        return;
                    }
                }
            }
        });
        Self {
            shared,
            abort: task.abort_handle(),
        }
    }

    /// Take every queued chunk; an empty vector marks the end of the body.
    pub fn try_take(&self) -> Option<Result<Vec<Bytes>, OutboundError>> {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.chunks.is_empty() {
            state.buffered = 0;
            let chunks = state.chunks.drain(..).collect();
            drop(state);
            self.shared.drained.notify_one();
            return Some(Ok(chunks));
        }
        match &state.done {
            None => None,
            Some(Ok(())) => Some(Ok(Vec::new())),
            Some(Err(err)) => {
                let err = err.clone();
                state.done = Some(Ok(()));
                Some(Err(err))
            }
        }
    }

    /// Wait until chunks, the end of the body, or an error is available.
    pub async fn wait(&self) -> Result<Vec<Bytes>, OutboundError> {
        loop {
            if let Some(outcome) = self.try_take() {
                return outcome;
            }
            self.shared.ready.notified().await;
        }
    }

    /// Stop the reader and drop the response.
    pub fn close(&self) {
        self.abort.abort();
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.done.is_none() {
            state.done = Some(Err(OutboundError::Closed));
        }
        drop(state);
        self.shared.ready.notify_one();
    }
}

impl Drop for BodyChunks {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::*;
    use crate::outbound::testing::{
        Step, chunk, chunked_head, last_chunk, ok, serve, serve_h2, serve_tls,
    };

    /// Sequential requests sent by the keep-alive tests.
    const KEEP_ALIVE_REQUESTS: usize = 8;

    fn config() -> OutboundClientConfig {
        OutboundClientConfig {
            trust_env: false,
            ..OutboundClientConfig::default()
        }
    }

    /// Script for [`KEEP_ALIVE_REQUESTS`] sequential requests.
    ///
    /// The pool takes a connection back on a task that runs after the body ends, so a request
    /// sent straight after the previous one can open a second connection. Each accepted
    /// connection takes one step when it opens and one per request, which is why the script
    /// holds two steps per request.
    fn keep_alive_script(body: &[u8]) -> Vec<Step> {
        (0..KEEP_ALIVE_REQUESTS * 2)
            .map(|_| Step::Respond(ok(body)))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn request_round_trips_method_headers_and_body() {
        let server = serve(vec![Step::Respond(
            b"HTTP/1.1 201 Created\r\nX-Echo: Yes\r\ncontent-length: 5\r\n\r\nhello".to_vec(),
        )])
        .await;
        let client = OutboundClient::new(config()).expect("client");
        let mut request = OutboundRequest::new(http::Method::POST, server.url("/echo"));
        request.headers.push(("X-Test".into(), "1".into()));
        request.body = Some(Bytes::from_static(b"payload"));
        let response = client.request(request).await.expect("response");
        assert_eq!(response.status, 201);
        assert_eq!(response.body.as_ref(), b"hello");
        assert!(
            response
                .headers
                .iter()
                .any(|(k, v)| k == "x-echo" && v == "Yes")
        );
        let seen = String::from_utf8(server.requests.lock().unwrap()[0].clone()).unwrap();
        assert!(seen.starts_with("POST /echo HTTP/1.1"));
        assert!(seen.to_ascii_lowercase().contains("x-test: 1"));
        assert!(seen.ends_with("payload"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn keep_alive_reuses_connections() {
        let server = serve(keep_alive_script(b"a")).await;
        let client = OutboundClient::new(config()).expect("client");
        for _ in 0..KEEP_ALIVE_REQUESTS {
            client
                .request(OutboundRequest::get(server.url("/")))
                .await
                .expect("response");
        }
        assert!((1..KEEP_ALIVE_REQUESTS).contains(&server.accepts.load(Ordering::SeqCst)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn body_chunks_reuses_connections_after_eof() {
        let server = serve(keep_alive_script(b"one")).await;
        let client = OutboundClient::new(config()).expect("client");
        let handle = tokio::runtime::Handle::current();
        for _ in 0..KEEP_ALIVE_REQUESTS {
            let response = client
                .open(OutboundRequest::get(server.url("/")))
                .await
                .expect("open");
            let pump = BodyChunks::start(response, 64 * 1024, &handle);
            let mut body = Vec::new();
            loop {
                let chunks = pump.wait().await.expect("chunks");
                if chunks.is_empty() {
                    break;
                }
                for chunk in chunks {
                    body.extend_from_slice(&chunk);
                }
            }
            pump.close();
            assert_eq!(body.as_slice(), b"one");
        }
        assert!((1..KEEP_ALIVE_REQUESTS).contains(&server.accepts.load(Ordering::SeqCst)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http2_prior_knowledge_negotiates_h2() {
        let addr = serve_h2(b"h2").await;
        let client = OutboundClient::new(OutboundClientConfig {
            http2_prior_knowledge: true,
            ..config()
        })
        .expect("client");
        let response = client
            .request(OutboundRequest::get(format!("http://{addr}/")))
            .await
            .expect("response");
        assert_eq!(response.http_version, "HTTP/2.0");
        assert_eq!(response.body.as_ref(), b"h2");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tls_alpn_selects_h2_with_extra_root() {
        let (addr, pem) = serve_tls(b"secure").await;
        let client = OutboundClient::new(OutboundClientConfig {
            ca_certificates: Some(pem),
            ..config()
        })
        .expect("client");
        let response = client
            .request(OutboundRequest::get(format!(
                "https://localhost:{}/",
                addr.port()
            )))
            .await
            .expect("response");
        assert_eq!(response.http_version, "HTTP/2.0");
        assert_eq!(response.body.as_ref(), b"secure");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pool_exhaustion_is_pool_timeout() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "text/plain")),
            Step::Hold,
        ])
        .await;
        let client = OutboundClient::new(OutboundClientConfig {
            max_connections: 1,
            pool_timeout: Duration::from_millis(50),
            ..config()
        })
        .expect("client");
        let held = client
            .open(OutboundRequest::get(server.url("/")))
            .await
            .expect("first");
        let second = client.request(OutboundRequest::get(server.url("/"))).await;
        assert_eq!(second.unwrap_err(), OutboundError::PoolTimeout);
        assert_eq!(server.accepts.load(Ordering::SeqCst), 1);
        drop(held);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_timeout_is_timeout_not_pool() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "text/plain")),
            Step::Hold,
        ])
        .await;
        let client = OutboundClient::new(OutboundClientConfig {
            read_timeout: Duration::from_millis(100),
            ..config()
        })
        .expect("client");
        let err = client
            .request(OutboundRequest::get(server.url("/")))
            .await
            .unwrap_err();
        assert_eq!(err, OutboundError::Timeout(TimeoutPhase::Read));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oversize_body_is_too_large() {
        let server = serve(vec![Step::Respond(ok(b"0123456789"))]).await;
        let client = OutboundClient::new(OutboundClientConfig {
            max_response_bytes: 4,
            ..config()
        })
        .expect("client");
        let err = client
            .request(OutboundRequest::get(server.url("/")))
            .await
            .unwrap_err();
        assert_eq!(err, OutboundError::TooLarge { limit: 4 });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_streams_chunks_and_releases_permit_on_drop() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "text/plain")),
            Step::Write(chunk(b"one")),
            Step::Sleep(Duration::from_millis(20)),
            Step::Write(chunk(b"two")),
            Step::Hold,
            Step::Respond(ok(b"again")),
        ])
        .await;
        let client = OutboundClient::new(OutboundClientConfig {
            max_connections: 1,
            pool_timeout: Duration::from_millis(500),
            ..config()
        })
        .expect("client");
        let mut response = client
            .open(OutboundRequest::get(server.url("/")))
            .await
            .expect("open");
        assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), b"one");
        assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), b"two");
        drop(response);
        let again = client
            .request(OutboundRequest::get(server.url("/")))
            .await
            .expect("permit released");
        assert_eq!(again.body.as_ref(), b"again");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn body_chunks_pump_reads_to_end() {
        let server = serve(vec![
            Step::Respond(chunked_head(200, "text/plain")),
            Step::Write(chunk(b"a")),
            Step::Write(chunk(b"b")),
            Step::Write(last_chunk()),
        ])
        .await;
        let client = OutboundClient::new(config()).expect("client");
        let response = client
            .open(OutboundRequest::get(server.url("/")))
            .await
            .expect("open");
        let pump = BodyChunks::start(response, 1024, &Handle::current());
        let mut collected = Vec::new();
        loop {
            let chunks = pump.wait().await.expect("chunks");
            if chunks.is_empty() {
                break;
            }
            for c in chunks {
                collected.extend_from_slice(&c);
            }
        }
        assert_eq!(collected, b"ab");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closed_client_rejects_requests() {
        let client = OutboundClient::new(config()).expect("client");
        client.close();
        let err = client
            .request(OutboundRequest::get("http://127.0.0.1:9/".into()))
            .await
            .unwrap_err();
        assert_eq!(err, OutboundError::Closed);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalid_scheme_and_redirect_passthrough() {
        let client = OutboundClient::new(config()).expect("client");
        let err = client
            .request(OutboundRequest::get("ftp://example.com/".into()))
            .await
            .unwrap_err();
        assert!(matches!(err, OutboundError::InvalidRequest(_)));
        let server = serve(vec![Step::Respond(
            b"HTTP/1.1 302 Found\r\nlocation: /next\r\ncontent-length: 0\r\n\r\n".to_vec(),
        )])
        .await;
        let response = client
            .request(OutboundRequest::get(server.url("/")))
            .await
            .expect("redirect");
        assert_eq!(response.status, 302);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connect_refused_is_connect_error() {
        let client = OutboundClient::new(config()).expect("client");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let err = client
            .request(OutboundRequest::get(format!("http://127.0.0.1:{port}/")))
            .await
            .unwrap_err();
        assert!(matches!(err, OutboundError::Connect(_)), "{err:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cross_origin_redirect_strips_auth_headers_and_preserves_same_origin() {
        let target = serve(vec![Step::Respond(ok(b"final"))]).await;
        let redirect_body = format!(
            "HTTP/1.1 302 Found\r\nlocation: {}\r\ncontent-length: 0\r\n\r\n",
            target.url("/landed")
        );
        let origin = serve(vec![
            Step::Respond(
                b"HTTP/1.1 302 Found\r\nlocation: /same\r\ncontent-length: 0\r\n\r\n".to_vec(),
            ),
            Step::Respond(redirect_body.as_bytes().to_vec()),
            Step::Respond(redirect_body.into_bytes()),
        ])
        .await;
        let client = OutboundClient::new(OutboundClientConfig {
            follow_redirects: true,
            default_headers: vec![("X-Api-Key".into(), "default-secret".into())],
            ..config()
        })
        .expect("client");

        let mut req = OutboundRequest::get(origin.url("/start"));
        req.headers
            .push(("Authorization".into(), "Bearer tok".into()));
        req.headers.push(("Cookie".into(), "sid=abc".into()));
        req.headers
            .push(("Proxy-Authorization".into(), "Basic xyz".into()));
        req.headers.push(("X-Trace".into(), "keep-me".into()));

        let resp = client.request(req).await.expect("redirect chain");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), b"final");

        let same_req = String::from_utf8(origin.requests.lock().unwrap()[1].clone())
            .unwrap()
            .to_ascii_lowercase();
        assert!(same_req.contains("authorization: bearer tok"));
        assert!(same_req.contains("x-api-key: default-secret"));
        assert!(same_req.contains("cookie: sid=abc"));
        assert!(same_req.contains("proxy-authorization: basic xyz"));

        let cross_req = String::from_utf8(target.requests.lock().unwrap()[0].clone())
            .unwrap()
            .to_ascii_lowercase();
        assert!(!cross_req.contains("authorization:"));
        assert!(!cross_req.contains("x-api-key:"));
        assert!(!cross_req.contains("cookie:"));
        assert!(!cross_req.contains("proxy-authorization:"));
        assert!(cross_req.contains("x-trace: keep-me"));
    }

    #[test]
    fn strip_cross_origin_headers_removes_auth_entries() {
        let mut hdrs = HeaderMap::new();
        hdrs.insert("authorization", HeaderValue::from_static("Bearer x"));
        hdrs.insert("cookie", HeaderValue::from_static("a=b"));
        hdrs.insert("proxy-authorization", HeaderValue::from_static("Basic y"));
        hdrs.insert("x-api-key", HeaderValue::from_static("k"));
        hdrs.insert("api-key", HeaderValue::from_static("k2"));
        hdrs.insert("x-goog-api-key", HeaderValue::from_static("gk"));
        hdrs.insert("x-amz-security-token", HeaderValue::from_static("tok"));
        hdrs.insert("x-amz-date", HeaderValue::from_static("20260101T000000Z"));
        hdrs.insert(
            "x-amz-content-sha256",
            HeaderValue::from_static("UNSIGNED-PAYLOAD"),
        );
        hdrs.insert("x-custom", HeaderValue::from_static("v"));
        strip_cross_origin_headers(&mut hdrs);
        assert!(!hdrs.contains_key("authorization"));
        assert!(!hdrs.contains_key("cookie"));
        assert!(!hdrs.contains_key("proxy-authorization"));
        assert!(!hdrs.contains_key("x-api-key"));
        assert!(!hdrs.contains_key("api-key"));
        assert!(!hdrs.contains_key("x-goog-api-key"));
        assert!(!hdrs.contains_key("x-amz-security-token"));
        assert!(!hdrs.contains_key("x-amz-date"));
        assert!(!hdrs.contains_key("x-amz-content-sha256"));
        assert_eq!(hdrs.get("x-custom").unwrap(), "v");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn strict_tls_profile_rejects_cleartext_http_while_compatible_allows_it() {
        let server = serve(vec![Step::Respond(ok(b"plain"))]).await;
        let strict = OutboundClient::new(OutboundClientConfig {
            tls_profile: TlsProfile::Strict,
            ..config()
        })
        .expect("strict client");

        let req_err = strict
            .request(OutboundRequest::get(server.url("/")))
            .await
            .expect_err("strict must reject http:// on request()");
        assert!(
            matches!(req_err, OutboundError::InvalidRequest(ref msg) if msg.contains("strict")),
            "unexpected error: {req_err:?}"
        );

        let open_err = strict
            .open(OutboundRequest::get(server.url("/")))
            .await
            .err()
            .expect("strict must reject http:// on open()");
        assert!(
            matches!(open_err, OutboundError::InvalidRequest(ref msg) if msg.contains("strict")),
            "unexpected error: {open_err:?}"
        );
        assert_eq!(server.accepts.load(Ordering::SeqCst), 0);

        let compatible = OutboundClient::new(config()).expect("compatible client");
        let response = compatible
            .request(OutboundRequest::get(server.url("/")))
            .await
            .expect("compatible must allow http://");
        assert_eq!(response.status, 200);
        assert_eq!(response.body.as_ref(), b"plain");
    }
}
