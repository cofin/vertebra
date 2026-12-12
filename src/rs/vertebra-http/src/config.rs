//! Server configuration.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use vertebra_core::tls::TlsProfile;

use crate::access_log::{AccessLogFormat, CompiledPathMatcher, RequestLoggingOffloadConfig};
use crate::assets::CrossOriginIsolationPolicy;
use crate::backpressure::{BackpressureConfig, CircuitBreakerConfig};
use crate::compression::CompressionOffloadConfig;
use crate::cors::CorsOffloadConfig;
use crate::dev_proxy::DevAssetProxy;
use crate::discovery::DiscoveryDocumentConfig;
use crate::grpc::DEFAULT_MAX_GRPC_MESSAGE_SIZE;
use crate::http3::Http3Config;
use crate::multipart::MultipartLimits;
use crate::payload::PayloadLimits;
use crate::profile::ProfileConfig;
use crate::tls::{ClientAuthMode, MtlsConfig, ProxyHeadersOffloadConfig, TrustedProxyConfig};
pub use crate::zpages::ZPagesConfig;

/// Static asset mount specification offloaded from Python frameworks.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StaticMountConfig {
    pub path_prefix: String,
    pub directories: Vec<String>,
    pub html_mode: bool,
    pub send_as_attachment: bool,
    pub follow_symlinks: bool,
    pub headers: HashMap<String, String>,
    pub exclude_prefixes: Vec<String>,
    pub precompressed: bool,
    pub immutable_max_age_secs: u64,
    pub default_max_age_secs: u64,
}

impl Default for StaticMountConfig {
    fn default() -> Self {
        Self {
            path_prefix: String::new(),
            directories: Vec::new(),
            html_mode: false,
            send_as_attachment: false,
            follow_symlinks: false,
            headers: HashMap::new(),
            exclude_prefixes: Vec::new(),
            precompressed: true,
            immutable_max_age_secs: 31_536_000,
            default_max_age_secs: 0,
        }
    }
}

/// Pre-rendered OpenAPI JSON payload specification offloaded to Rust.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenApiCacheConfig {
    pub schema_path: String,
    pub body: String,
    pub etag: String,
    pub content_type: String,
}

/// Prefix of the `Sec-WebSocket-Protocol` item that carries a realtime ticket.
const REALTIME_TICKET_PROTOCOL_PREFIX: &str = "vertebra.ticket.";
const REALTIME_MAX_FIELD_BYTES: usize = 128;

/// Authorized realtime WebSocket mount offloaded from a `LiveStateTicketMount`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RealtimeMountConfig {
    /// Normalized mount prefix, also the grant `mount` binding.
    pub path_prefix: String,
    /// Ticket audience the grant must carry.
    pub audience: String,
    /// Byte-exact allowed `Origin` values.
    pub origins: Vec<String>,
    /// Application subprotocols in server preference order.
    pub protocols: Vec<String>,
    /// Accept upgrades without a ticket and authenticate them in Python.
    pub socket_credentials: bool,
    /// Forward `Cookie` to Python on the socket-credential path when an `Origin` is present.
    pub cookie_credentials: bool,
    /// Interval between authorization rechecks, in milliseconds.
    pub recheck_ms: u64,
    /// Bound on live grants this mount contributes to the ingress store.
    pub max_pending: u32,
    /// Accept plain HTTP upgrades when the server binds a loopback address.
    pub allow_insecure_loopback: bool,
}

impl RealtimeMountConfig {
    /// Check the field bounds the ingress relies on.
    pub fn validate(&self) -> Result<(), String> {
        let prefix = self.path_prefix.as_str();
        if !prefix.starts_with('/')
            || prefix.ends_with('/')
            || prefix.len() > REALTIME_MAX_FIELD_BYTES
        {
            return Err(format!(
                "realtime mount prefix {prefix:?} must start with '/', not end with '/', and be at most {REALTIME_MAX_FIELD_BYTES} bytes"
            ));
        }
        if self.audience.is_empty() || self.audience.len() > REALTIME_MAX_FIELD_BYTES {
            return Err(format!(
                "realtime mount {prefix} needs an audience of 1 to {REALTIME_MAX_FIELD_BYTES} bytes"
            ));
        }
        if self.origins.is_empty()
            || self
                .origins
                .iter()
                .any(|origin| origin.is_empty() || origin.len() > REALTIME_MAX_FIELD_BYTES)
        {
            return Err(format!(
                "realtime mount {prefix} needs at least one origin of 1 to {REALTIME_MAX_FIELD_BYTES} bytes"
            ));
        }
        if self.protocols.is_empty()
            || self.protocols.iter().any(|protocol| {
                protocol.is_empty() || protocol.starts_with(REALTIME_TICKET_PROTOCOL_PREFIX)
            })
        {
            return Err(format!(
                "realtime mount {prefix} needs at least one application protocol and no {REALTIME_TICKET_PROTOCOL_PREFIX} protocol"
            ));
        }
        if self.recheck_ms == 0 {
            return Err(format!("realtime mount {prefix} needs recheck_ms >= 1"));
        }
        if self.max_pending == 0 {
            return Err(format!("realtime mount {prefix} needs max_pending >= 1"));
        }
        Ok(())
    }
}

/// Validate every realtime mount and reject two mounts with the same prefix.
fn validate_realtime_mounts(mounts: &[RealtimeMountConfig]) -> Result<(), String> {
    for (index, mount) in mounts.iter().enumerate() {
        mount.validate()?;
        if mounts[..index]
            .iter()
            .any(|earlier| earlier.path_prefix == mount.path_prefix)
        {
            return Err(format!(
                "realtime mount prefix {} is configured twice",
                mount.path_prefix
            ));
        }
    }
    Ok(())
}

fn default_www_redirect() -> bool {
    true
}

/// Allowed `Host` header ingress validation configuration offloaded to Rust.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AllowedHostsOffloadConfig {
    pub allowed_hosts: Vec<String>,
    pub exclude_paths: Vec<String>,
    #[serde(default = "default_www_redirect")]
    pub www_redirect: bool,
    pub redirect_domains: Vec<String>,
}

impl Default for AllowedHostsOffloadConfig {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            exclude_paths: Vec::new(),
            www_redirect: true,
            redirect_domains: Vec::new(),
        }
    }
}

/// Result of evaluating an incoming request `Host` header against [`CompiledAllowedHosts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllowedHostDecision<'a> {
    Allow,
    RedirectWww {
        bare_host: &'a str,
        port: Option<&'a str>,
    },
    Reject,
}

/// Zero-allocation startup-compiled `Host` header validation policy.
#[derive(Debug, Clone)]
pub struct CompiledAllowedHosts {
    allow_all: bool,
    exact_hosts: Vec<(String, Option<String>)>,
    wildcard_suffixes: Vec<(String, Option<String>)>,
    exclude_paths: CompiledPathMatcher,
    www_redirect: bool,
    redirect_domains: Vec<String>,
}

impl CompiledAllowedHosts {
    /// Compile an [`AllowedHostsOffloadConfig`] once at startup.
    pub fn compile(cfg: &AllowedHostsOffloadConfig) -> Self {
        let mut allow_all = false;
        let mut exact_hosts = Vec::new();
        let mut wildcard_suffixes = Vec::new();

        for raw in &cfg.allowed_hosts {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed == "*" {
                allow_all = true;
            } else if let Some(suffix_raw) = trimmed.strip_prefix('*') {
                let parsed_suffix = if suffix_raw.contains(':') {
                    split_host_and_port(suffix_raw)
                } else {
                    Some((suffix_raw, None))
                };
                if let Some((suffix_host, suffix_port)) = parsed_suffix
                    && suffix_host.starts_with('.')
                    && suffix_host.len() > 1
                {
                    wildcard_suffixes.push((
                        suffix_host.to_ascii_lowercase(),
                        suffix_port.map(str::to_owned),
                    ));
                }
            } else if let Some((entry_host, entry_port)) = split_host_and_port(trimmed)
                && !entry_host.is_empty()
            {
                exact_hosts.push((
                    entry_host.to_ascii_lowercase(),
                    entry_port.map(str::to_owned),
                ));
            }
        }

        let redirect_domains = cfg
            .redirect_domains
            .iter()
            .map(|d| d.trim().to_ascii_lowercase())
            .filter(|d| !d.is_empty())
            .collect();

        Self {
            allow_all,
            exact_hosts,
            wildcard_suffixes,
            exclude_paths: CompiledPathMatcher::compile(&cfg.exclude_paths),
            www_redirect: cfg.www_redirect,
            redirect_domains,
        }
    }

    #[inline]
    fn is_host_allowed(&self, host: &str, port: Option<&str>) -> bool {
        if self.allow_all {
            return true;
        }
        if self.exact_hosts.iter().any(|(h, entry_port)| {
            h.eq_ignore_ascii_case(host) && (entry_port.is_none() || entry_port.as_deref() == port)
        }) {
            return true;
        }
        if host.starts_with('.') || host.ends_with('.') {
            return false;
        }
        let host_bytes = host.as_bytes();
        for (suffix, suffix_port) in &self.wildcard_suffixes {
            if suffix_port.is_some() && suffix_port.as_deref() != port {
                continue;
            }
            let suffix_bytes = suffix.as_bytes();
            if host_bytes.len() > suffix_bytes.len() {
                let prefix_len = host_bytes.len() - suffix_bytes.len();
                if host_bytes[prefix_len - 1] != b'.'
                    && host_bytes[prefix_len..].eq_ignore_ascii_case(suffix_bytes)
                {
                    return true;
                }
            }
        }
        false
    }

    #[inline]
    fn matches_redirect_domain(&self, host: &str) -> bool {
        self.redirect_domains
            .iter()
            .any(|d| d.eq_ignore_ascii_case(host))
    }

    /// Evaluate `req_path` and `raw_host` without allocating on the hot path.
    pub fn evaluate<'a>(
        &self,
        req_path: &str,
        raw_host: Option<&'a str>,
    ) -> AllowedHostDecision<'a> {
        if self.exclude_paths.matches(req_path) {
            return AllowedHostDecision::Allow;
        }
        if self.allow_all && (!self.www_redirect || self.redirect_domains.is_empty()) {
            return AllowedHostDecision::Allow;
        }
        let Some(raw) = raw_host else {
            return AllowedHostDecision::Reject;
        };
        let Some((host, port)) = split_host_and_port(raw) else {
            return AllowedHostDecision::Reject;
        };
        if self.www_redirect
            && !self.redirect_domains.is_empty()
            && let Some(bare) = strip_www_prefix_ascii(host)
            && !bare.is_empty()
            && (self.matches_redirect_domain(host) || self.matches_redirect_domain(bare))
            && self.is_host_allowed(bare, port)
        {
            return AllowedHostDecision::RedirectWww {
                bare_host: bare,
                port,
            };
        }
        if self.is_host_allowed(host, port) {
            return AllowedHostDecision::Allow;
        }
        if self.www_redirect
            && self.redirect_domains.is_empty()
            && let Some(bare) = strip_www_prefix_ascii(host)
            && !bare.is_empty()
            && self.is_host_allowed(bare, port)
        {
            return AllowedHostDecision::RedirectWww {
                bare_host: bare,
                port,
            };
        }
        AllowedHostDecision::Reject
    }
}

#[inline]
fn strip_www_prefix_ascii(host: &str) -> Option<&str> {
    if host.len() > 4 && host.as_bytes()[..4].eq_ignore_ascii_case(b"www.") {
        Some(&host[4..])
    } else {
        None
    }
}

/// Split an HTTP `Host` header value into `(hostname, optional_port)` without allocating.
///
/// Bracketed IPv6 literals such as `[::1]:8000` return `("::1", Some("8000"))`.
fn split_host_and_port(raw: &str) -> Option<(&str, Option<&str>)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed
        .bytes()
        .any(|b| !(0x21..=0x7e).contains(&b) || matches!(b, b'/' | b'\\' | b'@' | b'?' | b'#'))
    {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']')?;
        let host = &rest[..end];
        if host.is_empty() {
            return None;
        }
        let after = &rest[end + 1..];
        if after.is_empty() {
            return Some((host, None));
        }
        let port = after.strip_prefix(':')?;
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        return Some((host, Some(port)));
    }
    if let Some(colon_idx) = trimmed.find(':') {
        let after = &trimmed[colon_idx + 1..];
        if after.contains(':') {
            return Some((trimmed, None));
        }
        let host = &trimmed[..colon_idx];
        if host.is_empty() || after.is_empty() || !after.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        return Some((host, Some(after)));
    }
    Some((trimmed, None))
}

/// Startup-configured WebSocket mount specification offloaded to Rust.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WsMountConfig {
    pub path_prefix: String,
    pub topic: Option<String>,
    pub allowed_origins: Vec<String>,
    pub supported_subprotocols: Vec<String>,
    pub max_frame_size: Option<usize>,
    pub max_message_size: Option<usize>,
    pub ping_interval_secs: Option<u64>,
    pub idle_timeout_secs: Option<u64>,
    pub enable_permessage_deflate: Option<bool>,
    pub fast_connect: Option<bool>,
}

impl WsMountConfig {
    /// Convert into a runtime `WsMount`, normalizing `path_prefix` and applying defaults.
    pub fn into_ws_mount(
        &self,
        base_config: &crate::ws_mount::WsConfig,
        default_origins: &[String],
        default_subprotocols: &[String],
    ) -> crate::server::WsMount {
        let mut mount = crate::server::WsMount::new(self.path_prefix.as_str());
        mount.topic = self.topic.clone();
        mount.allowed_origins = if self.allowed_origins.is_empty() {
            default_origins.to_vec()
        } else {
            self.allowed_origins.clone()
        };
        mount.supported_subprotocols = if self.supported_subprotocols.is_empty() {
            default_subprotocols.to_vec()
        } else {
            self.supported_subprotocols.clone()
        };
        mount.config = base_config.with_overrides(
            self.max_frame_size,
            self.max_message_size,
            self.ping_interval_secs,
            self.idle_timeout_secs,
            self.enable_permessage_deflate,
            self.fast_connect,
        );
        mount
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct OffloadPlanPayload {
    pub compression: Option<CompressionOffloadConfig>,
    pub cors: Option<CorsOffloadConfig>,
    pub proxy_headers: Option<ProxyHeadersOffloadConfig>,
    pub allowed_hosts: Option<AllowedHostsOffloadConfig>,
    pub request_logging: Option<RequestLoggingOffloadConfig>,
    pub static_mounts: Vec<StaticMountConfig>,
    pub cross_origin_isolation: Option<CrossOriginIsolationPolicy>,
    pub openapi: Option<OpenApiCacheConfig>,
    pub discovery: Vec<DiscoveryDocumentConfig>,
    pub payload_limits: Option<PayloadLimits>,
    pub realtime_mounts: Vec<RealtimeMountConfig>,
    pub ws_allowed_origins: Vec<String>,
    pub ws_supported_subprotocols: Vec<String>,
    pub ws_mounts: Vec<WsMountConfig>,
    pub mtls: Option<MtlsConfig>,
}

/// Top-level server configuration.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Address to bind on.
    pub bind: SocketAddr,
    /// Enable `SO_REUSEPORT` on Unix TCP listeners for multi-process worker scaling.
    pub reuse_port: bool,
    /// Number of worker threads for the Tokio runtime.
    /// Defaults to the number of logical CPUs.
    pub worker_threads: usize,
    /// Maximum batch size before forced drain.
    pub batch_size: usize,
    /// Maximum time between batch drains.
    pub batch_timeout: Duration,
    /// Optional TLS configuration. If `None`, the server is plain TCP.
    pub tls: Option<TlsConfig>,
    /// Connection keep-alive timeout.
    pub keepalive_timeout: Duration,
    /// Maximum number of concurrent connections (0 = unlimited).
    pub max_connections: usize,
    /// Enable dev-only control surfaces such as HMR.
    pub dev_mode: bool,
    /// Runtime topology (embedded or shm).
    pub topology: Topology,
    /// Multi-process worker configuration.
    pub workers: WorkerConfig,
    /// Number of Python threads per process (for free-threading).
    pub thread_count: usize,
    /// Admission control thresholds for the dispatcher ingress path.
    pub backpressure: BackpressureConfig,
    /// Enable adaptive HTTP/2 flow-control windows.
    pub h2_adaptive_window: bool,
    /// Initial HTTP/2 stream-level window size in bytes.
    pub h2_initial_stream_window_size: Option<u32>,
    /// Initial HTTP/2 connection-level window size in bytes.
    pub h2_initial_connection_window_size: Option<u32>,
    /// Maximum concurrent HTTP/2 streams per connection.
    pub h2_max_concurrent_streams: Option<u32>,
    /// HTTP/2 PING keep-alive interval in milliseconds.
    pub h2_keep_alive_interval_ms: Option<u64>,
    /// Maximum size of received HTTP/2 header blocks in bytes (`SETTINGS_MAX_HEADER_LIST_SIZE`).
    pub h2_max_header_list_size: Option<u32>,
    /// Timeout for reading complete HTTP/1 request headers.
    pub header_read_timeout: Duration,
    /// Maximum duration to wait for active connections to drain on shutdown.
    pub drain_timeout: Duration,
    /// Bounded streaming queue depth per streaming response.
    pub stream_queue_depth: usize,
    /// Enable cleartext HTTP/2 prior-knowledge `MSG_PEEK` detection (disabled by default for zero-peek HTTP/1.1 fastpath).
    pub enable_h2c_prior_knowledge: bool,
    /// CIDR-verified reverse proxies permitted to supply identity headers.
    pub trusted_proxies: TrustedProxyConfig,
    /// Optional Rust reverse-proxy forwarding and untrusted header stripping offload configuration.
    pub proxy_headers: Option<ProxyHeadersOffloadConfig>,
    /// Optional Rust `Host` header validation and `www.` redirect offload configuration.
    pub allowed_hosts: Option<AllowedHostsOffloadConfig>,
    /// Optional Rust structured request/response logging offload configuration.
    pub request_logging: Option<RequestLoggingOffloadConfig>,
    /// HTTP/3 over QUIC configuration and `Alt-Svc` advertisement settings.
    pub http3: Http3Config,
    /// Optional Rust CORS preflight and response header offload configuration.
    pub cors: Option<CorsOffloadConfig>,
    /// Optional Rust response compression offload configuration.
    pub compression: Option<CompressionOffloadConfig>,
    /// Optional Rust static file mount configurations.
    pub static_mounts: Vec<StaticMountConfig>,
    /// Isolation policy for the selected frontend mount.
    pub cross_origin_isolation: CrossOriginIsolationPolicy,
    /// Built frontend directory used for otherwise unmatched frontend GET/HEAD requests.
    pub frontend_asset_dir: Option<String>,
    /// Loopback Vite upstream for the selected frontend in development mode.
    pub frontend_dev_proxy: Option<SocketAddr>,
    /// Optional pre-rendered OpenAPI schema cache served directly in Rust.
    pub openapi_cache: Option<OpenApiCacheConfig>,
    /// Request body and decompression byte limits (`413 Payload Too Large`).
    pub payload_limits: PayloadLimits,
    /// Multipart form-data field and byte limits.
    pub multipart_limits: MultipartLimits,
    /// Maximum gRPC message size in bytes (default: 4 MiB).
    pub max_grpc_message_size: usize,
    /// Token-guarded `/debug/pprof/*` diagnostic endpoint configuration.
    pub profile: ProfileConfig,
    /// Opt-in z-pages diagnostic endpoint configuration.
    pub zpages: ZPagesConfig,
    /// Optional compiled HTTP access log format.
    pub access_log: Option<AccessLogFormat>,
    /// Pre-registered discovery documents served in Rust.
    pub discovery: Vec<DiscoveryDocumentConfig>,
    /// Authorized realtime WebSocket mounts served by the ingress.
    pub realtime_mounts: Vec<RealtimeMountConfig>,
    /// Enable unauthenticated public `/__vertebra/sse/{topic}` and `/__vertebra/ws/{topic}` routes.
    pub enable_public_realtime: bool,
    /// Base WebSocket frame, message, compression, and watchdog configuration.
    pub ws_config: crate::ws_mount::WsConfig,
    /// Default allowed `Origin` values for WebSocket mounts.
    pub ws_allowed_origins: Vec<String>,
    /// Default supported `Sec-WebSocket-Protocol` values for WebSocket mounts.
    pub ws_supported_subprotocols: Vec<String>,
    /// Startup-configured WebSocket mount definitions.
    pub ws_mounts: Vec<WsMountConfig>,
}

/// Runtime topology for Vertebra.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Topology {
    /// Single-process, Python in-process via PyO3.
    #[default]
    Embedded,
    /// Multi-process, Python workers via SHM IPC.
    Shm,
}

impl std::str::FromStr for Topology {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_lowercase().as_str() {
            "auto" | "embedded" => Ok(Self::Embedded),
            "shm" => Ok(Self::Shm),
            _ => Err(format!("invalid topology: {s}")),
        }
    }
}

/// Configuration for multi-process workers.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Number of worker processes (0 = in-process only, default).
    pub count: usize,
    /// Path to Python interpreter.
    pub python_bin: String,
    /// App import path (e.g. "myapp:app").
    pub app_path: String,
    /// Broker connection pool size (default 20).
    pub broker_pool_size: u32,
    /// Broker connection max overflow (default 10).
    pub broker_max_overflow: u32,
    /// Broker statement cache capacity (default 512).
    pub broker_stmt_capacity: u32,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            count: 0,
            python_bin: "python3".to_string(),
            app_path: String::new(),
            broker_pool_size: 20,
            broker_max_overflow: 10,
            broker_stmt_capacity: 512,
        }
    }
}

/// TLS configuration.
#[derive(Debug, Clone, Default)]
pub struct TlsConfig {
    /// Path to the PEM-encoded certificate chain.
    pub cert_path: std::path::PathBuf,
    /// Path to the PEM-encoded private key.
    pub key_path: std::path::PathBuf,
    /// Mutual TLS (mTLS) client certificate verification settings.
    pub mtls: MtlsConfig,
    /// Protocol versions and key exchange groups offered to clients over TCP and QUIC.
    pub profile: TlsProfile,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:8000".parse().unwrap(),
            reuse_port: false,
            worker_threads: num_cpus(),
            batch_size: 64,
            batch_timeout: Duration::from_millis(1),
            tls: None,
            keepalive_timeout: Duration::from_secs(75),
            max_connections: 0,
            dev_mode: false,
            topology: Topology::default(),
            workers: WorkerConfig::default(),
            thread_count: num_cpus(),
            backpressure: BackpressureConfig::default(),
            h2_adaptive_window: true,
            h2_initial_stream_window_size: None,
            h2_initial_connection_window_size: None,
            h2_max_concurrent_streams: None,
            h2_keep_alive_interval_ms: None,
            h2_max_header_list_size: Some(65_536),
            header_read_timeout: Duration::from_secs(10),
            drain_timeout: Duration::from_secs(15),
            stream_queue_depth: 64,
            enable_h2c_prior_knowledge: false,
            trusted_proxies: TrustedProxyConfig::default(),
            proxy_headers: None,
            allowed_hosts: None,
            request_logging: None,
            http3: Http3Config::default(),
            cors: None,
            compression: None,
            static_mounts: Vec::new(),
            cross_origin_isolation: CrossOriginIsolationPolicy::default(),
            frontend_asset_dir: None,
            frontend_dev_proxy: None,
            openapi_cache: None,
            payload_limits: PayloadLimits::default(),
            multipart_limits: MultipartLimits::default(),
            max_grpc_message_size: DEFAULT_MAX_GRPC_MESSAGE_SIZE,
            profile: ProfileConfig::default(),
            zpages: ZPagesConfig::default(),
            access_log: None,
            discovery: Vec::new(),
            realtime_mounts: Vec::new(),
            enable_public_realtime: false,
            ws_config: crate::ws_mount::WsConfig::default(),
            ws_allowed_origins: Vec::new(),
            ws_supported_subprotocols: Vec::new(),
            ws_mounts: Vec::new(),
        }
    }
}

impl ServerConfig {
    /// Parse a JSON middleware offload payload (`VERTEBRA_OFFLOAD_CONFIG`) into this `ServerConfig`.
    pub fn apply_offload_json(&mut self, raw: &str) -> Result<(), serde_json::Error> {
        let parsed: OffloadPlanPayload = serde_json::from_str(raw)?;
        if let Some(policy) = parsed.cross_origin_isolation {
            policy
                .validate()
                .map_err(<serde_json::Error as serde::de::Error>::custom)?;
            self.cross_origin_isolation = policy;
        }
        if let Some(comp) = parsed.compression {
            self.compression = Some(comp);
        }
        if let Some(cors) = parsed.cors {
            self.cors = Some(cors);
        }
        if let Some(proxy_headers) = parsed.proxy_headers {
            self.proxy_headers = Some(proxy_headers);
        }
        if let Some(allowed_hosts) = parsed.allowed_hosts {
            self.allowed_hosts = Some(allowed_hosts);
        }
        if let Some(request_logging) = parsed.request_logging {
            self.request_logging = Some(request_logging);
        }
        if !parsed.static_mounts.is_empty() {
            self.static_mounts = parsed.static_mounts;
        }
        if let Some(openapi) = parsed.openapi {
            self.openapi_cache = Some(openapi);
        }
        self.discovery.extend(parsed.discovery);
        if let Some(limits) = parsed.payload_limits {
            self.payload_limits = limits;
        }
        if !parsed.realtime_mounts.is_empty() {
            validate_realtime_mounts(&parsed.realtime_mounts)
                .map_err(<serde_json::Error as serde::de::Error>::custom)?;
            self.realtime_mounts = parsed.realtime_mounts;
        }
        if !parsed.ws_allowed_origins.is_empty() {
            self.ws_allowed_origins = parsed.ws_allowed_origins;
        }
        if !parsed.ws_supported_subprotocols.is_empty() {
            self.ws_supported_subprotocols = parsed.ws_supported_subprotocols;
        }
        if !parsed.ws_mounts.is_empty() {
            self.ws_mounts = parsed.ws_mounts;
        }
        if let Some(mtls) = parsed.mtls
            && let Some(ref mut tls) = self.tls
        {
            tls.mtls = mtls;
        }
        Ok(())
    }

    /// Return `true` when HTTP/3 over QUIC is enabled in configuration.
    pub fn enable_http3(&self) -> bool {
        self.http3.enabled
    }

    /// Validate that enabled HTTP/3 settings are backed by TLS configuration and the `http3` feature.
    pub fn validate_http3(&self) -> Result<(), String> {
        if !self.http3.enabled {
            return Ok(());
        }
        if self.tls.is_none() {
            return Err(
                "HTTP/3 requires TLS configuration (set VERTEBRA_TLS_CERT and VERTEBRA_TLS_KEY)"
                    .to_string(),
            );
        }
        #[cfg(not(feature = "http3"))]
        {
            Err(
                "HTTP/3 is enabled in ServerConfig, but vertebra-http was compiled without `--features http3`"
                    .to_string(),
            )
        }
        #[cfg(feature = "http3")]
        Ok(())
    }

    /// Read `VERTEBRA_TLS_CERT`, `VERTEBRA_TLS_KEY`, `VERTEBRA_TLS_PROFILE`,
    /// `VERTEBRA_TLS_CLIENT_AUTH`, and `VERTEBRA_TLS_CLIENT_CA`.
    ///
    /// An unset or blank `VERTEBRA_TLS_PROFILE` selects `TlsProfile::Compatible`. An
    /// unrecognized profile name, the `strict` profile without both a certificate and a key,
    /// an unrecognized client auth mode, or `optional`/`required` client auth without both
    /// `VERTEBRA_TLS_CLIENT_CA` and server certificate/key is an error so the server never
    /// starts with weaker TLS settings than requested.
    fn apply_tls_env<F>(&mut self, get_env: F) -> Result<(), String>
    where
        F: Fn(&str) -> Option<String>,
    {
        let profile = match get_env("VERTEBRA_TLS_PROFILE").filter(|raw| !raw.trim().is_empty()) {
            Some(raw) => {
                TlsProfile::parse(&raw).map_err(|err| format!("VERTEBRA_TLS_PROFILE: {err}"))?
            }
            None => TlsProfile::default(),
        };
        let client_auth = match get_env("VERTEBRA_TLS_CLIENT_AUTH")
            .map(|raw| raw.trim().to_string())
            .filter(|raw| !raw.is_empty())
        {
            None => ClientAuthMode::None,
            Some(raw) => match raw.to_ascii_lowercase().as_str() {
                "none" => ClientAuthMode::None,
                "optional" => ClientAuthMode::Optional,
                "required" => ClientAuthMode::Required,
                _ => {
                    return Err(format!(
                        "VERTEBRA_TLS_CLIENT_AUTH: unknown client auth mode {raw:?}; expected `none`, `optional`, or `required`"
                    ));
                }
            },
        };
        let client_ca_path = get_env("VERTEBRA_TLS_CLIENT_CA")
            .map(|raw| raw.trim().to_string())
            .filter(|raw| !raw.is_empty())
            .map(std::path::PathBuf::from);
        if client_auth != ClientAuthMode::None && client_ca_path.is_none() {
            let mode_name = match client_auth {
                ClientAuthMode::Optional => "optional",
                ClientAuthMode::Required => "required",
                ClientAuthMode::None => "none",
            };
            return Err(format!(
                "VERTEBRA_TLS_CLIENT_AUTH={mode_name} requires VERTEBRA_TLS_CLIENT_CA"
            ));
        }
        match (get_env("VERTEBRA_TLS_CERT"), get_env("VERTEBRA_TLS_KEY")) {
            (Some(cert), Some(key)) => {
                self.tls = Some(TlsConfig {
                    cert_path: cert.into(),
                    key_path: key.into(),
                    mtls: MtlsConfig {
                        mode: client_auth,
                        client_ca_path,
                    },
                    profile,
                });
            }
            _ if profile == TlsProfile::Strict => {
                return Err(
                    "VERTEBRA_TLS_PROFILE=strict requires both VERTEBRA_TLS_CERT and VERTEBRA_TLS_KEY"
                        .to_string(),
                );
            }
            _ if client_auth != ClientAuthMode::None => {
                let mode_name = match client_auth {
                    ClientAuthMode::Optional => "optional",
                    ClientAuthMode::Required => "required",
                    ClientAuthMode::None => "none",
                };
                return Err(format!(
                    "VERTEBRA_TLS_CLIENT_AUTH={mode_name} requires both VERTEBRA_TLS_CERT and VERTEBRA_TLS_KEY"
                ));
            }
            (Some(_), None) | (None, Some(_)) => {
                eprintln!(
                    "[vertebra] warning: both VERTEBRA_TLS_CERT and VERTEBRA_TLS_KEY must be set for TLS"
                );
            }
            (None, None) => {}
        }
        Ok(())
    }

    fn apply_http3_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(raw) = get_env("VERTEBRA_HTTP3") {
            self.http3.enabled = matches!(raw.trim().to_ascii_lowercase().as_str(), "1" | "true");
        }
        if let Some(raw) = get_env("VERTEBRA_HTTP3_ALT_SVC_MAX_AGE")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            self.http3.alt_svc_max_age = n;
        }
        if let Some(raw) = get_env("VERTEBRA_HTTP3_MAX_STREAMS")
            && let Ok(n) = raw.trim().parse::<u32>()
            && n > 0
        {
            self.http3.max_concurrent_bidi_streams = n;
        }
        if let Some(raw) = get_env("VERTEBRA_HTTP3_KEEP_ALIVE_MS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            self.http3.keep_alive_interval_ms = n;
        }
        if let Some(raw) = get_env("VERTEBRA_WEBTRANSPORT") {
            self.http3.enable_webtransport =
                matches!(raw.trim().to_ascii_lowercase().as_str(), "1" | "true");
        }
        if let Some(raw) = get_env("VERTEBRA_WEBTRANSPORT_MAX_SESSIONS")
            && let Ok(n) = raw.trim().parse::<u64>()
            && n > 0
        {
            self.http3.max_webtransport_sessions = n;
        }
    }

    /// Build config from environment variables, falling back to defaults.
    ///
    /// Reads `VERTEBRA_HOST`, `VERTEBRA_PORT`, TLS, and HTTP/3 settings from environment variables.
    /// Returns an error when the TLS settings name an unknown profile or select the `strict`
    /// profile without a certificate and key.
    pub fn from_env() -> Result<Self, String> {
        let mut config = Self::default();

        let host = std::env::var("VERTEBRA_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let port = std::env::var("VERTEBRA_PORT")
            .ok()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(8000);

        if let Ok(addr) = format!("{host}:{port}").parse() {
            config.bind = addr;
        }

        config.dev_mode = env_flag("VERTEBRA_DEV");
        config.reuse_port = env_flag("VERTEBRA_REUSE_PORT");
        config.enable_h2c_prior_knowledge = env_flag("VERTEBRA_H2C");
        config.enable_public_realtime = env_flag("VERTEBRA_PUBLIC_REALTIME");
        // TLS config (parsed before offload JSON so OffloadPlanPayload.mtls can apply onto self.tls)
        config.apply_tls_env(|key| std::env::var(key).ok())?;

        if let Ok(raw_offload) = std::env::var("VERTEBRA_OFFLOAD_CONFIG")
            && !raw_offload.trim().is_empty()
            && let Err(e) = config.apply_offload_json(&raw_offload)
        {
            eprintln!("[vertebra] warning: failed to parse VERTEBRA_OFFLOAD_CONFIG: {e}");
        }
        if config.cross_origin_isolation.enabled() {
            config.frontend_asset_dir = std::env::var("VERTEBRA_STATIC_DIR")
                .ok()
                .filter(|path| !path.is_empty());
            if config.dev_mode
                && let Ok(upstream) = std::env::var("VERTEBRA_VITE_PROXY")
            {
                config.frontend_dev_proxy = DevAssetProxy::parse_target(&upstream);
                if config.frontend_dev_proxy.is_none() {
                    eprintln!(
                        "[vertebra] warning: dev frontend proxy requires an explicit loopback HTTP address"
                    );
                }
            }
        }

        // Topology config
        let explicit_topology = std::env::var("VERTEBRA_TOPOLOGY").ok().and_then(|v| {
            let trimmed = v.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_lowercase())
        });
        if let Some(ref top) = explicit_topology
            && let Ok(t) = top.parse::<Topology>()
        {
            config.topology = t;
        }

        // Worker config (must run before thread budgeting so topology is finalized)
        if let Ok(count) = std::env::var("VERTEBRA_WORKERS")
            && let Ok(n) = count.parse::<usize>()
        {
            config.workers.count = n;
            #[cfg(all(unix, not(Py_GIL_DISABLED)))]
            if n > 1 && explicit_topology.as_deref() != Some("embedded") {
                config.topology = Topology::Shm;
            }
            #[cfg(unix)]
            if n > 1 && config.topology == Topology::Embedded {
                config.reuse_port = true;
            }
        }

        // Thread scaling config (clamped to available_parallelism / cgroup quota for Tokio)
        let available_cpus = num_cpus();
        config.apply_runtime_thread_env(available_cpus, cfg!(Py_GIL_DISABLED), |k| {
            std::env::var(k).ok()
        });
        if let Ok(python) = std::env::var("VERTEBRA_PYTHON_BIN") {
            config.workers.python_bin = python;
        }
        if let Ok(app) = std::env::var("VERTEBRA_APP") {
            config.workers.app_path = app;
        }
        if let Ok(v) = std::env::var("VERTEBRA_BROKER_POOL_SIZE")
            && let Ok(n) = v.parse::<u32>()
            && n > 0
        {
            config.workers.broker_pool_size = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_BROKER_MAX_OVERFLOW")
            && let Ok(n) = v.parse::<u32>()
        {
            config.workers.broker_max_overflow = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_BROKER_STMT_CAPACITY")
            && let Ok(n) = v.parse::<u32>()
            && n > 0
        {
            config.workers.broker_stmt_capacity = n;
        }

        // Backpressure controller knobs.
        if let Ok(v) = std::env::var("VERTEBRA_BP_MAX_IN_FLIGHT")
            && let Ok(n) = v.parse::<usize>()
        {
            config.backpressure.max_in_flight = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_BP_MAX_QUEUE_DEPTH")
            && let Ok(n) = v.parse::<usize>()
        {
            config.backpressure.max_queue_depth = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_BP_MAX_QUEUE_TIME_MS")
            && let Ok(n) = v.parse::<u64>()
        {
            config.backpressure.max_queue_time = Duration::from_millis(n);
        }
        // Circuit breaker knobs.
        let cb: &mut CircuitBreakerConfig = &mut config.backpressure.circuit_breaker;
        if let Ok(v) = std::env::var("VERTEBRA_BP_CB_FAILURE_RATE")
            && let Ok(f) = v.parse::<f64>()
            && (0.0..=1.0).contains(&f)
        {
            cb.failure_rate_threshold = f;
        }
        if let Ok(v) = std::env::var("VERTEBRA_BP_CB_MIN_SAMPLES")
            && let Ok(n) = v.parse::<u64>()
        {
            cb.min_samples = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_BP_CB_WINDOW_MS")
            && let Ok(n) = v.parse::<u64>()
        {
            cb.window = Duration::from_millis(n);
        }
        if let Ok(v) = std::env::var("VERTEBRA_BP_CB_HALF_OPEN_PROBES")
            && let Ok(n) = v.parse::<u64>()
        {
            cb.half_open_probe_count = n;
        }

        // Payload, multipart, gRPC, profiling, and access log knobs.
        if let Ok(v) = std::env::var("VERTEBRA_MAX_BODY_SIZE")
            && let Ok(n) = v.parse::<usize>()
            && n > 0
        {
            config.payload_limits.max_body_size = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_MAX_DECOMPRESSED_SIZE")
            && let Ok(n) = v.parse::<usize>()
            && n > 0
        {
            config.payload_limits.max_decompressed_size = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_MULTIPART_MAX_TOTAL_SIZE")
            && let Ok(n) = v.parse::<usize>()
            && n > 0
        {
            config.multipart_limits.max_total_size = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_MULTIPART_MAX_FILE_SIZE")
            && let Ok(n) = v.parse::<usize>()
            && n > 0
        {
            config.multipart_limits.max_file_size = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_MULTIPART_MAX_FIELDS")
            && let Ok(n) = v.parse::<usize>()
            && n > 0
        {
            config.multipart_limits.max_fields = n;
        }
        if let Ok(v) = std::env::var("VERTEBRA_GRPC_MAX_MESSAGE_SIZE")
            && let Ok(n) = v.parse::<usize>()
            && n > 0
        {
            config.max_grpc_message_size = n;
        }
        config.profile.enabled = env_flag("VERTEBRA_PPROF_ENABLED");
        if let Ok(token) = std::env::var("VERTEBRA_PPROF_TOKEN")
            && !token.trim().is_empty()
        {
            config.profile.bearer_token = Some(token);
        }
        config.apply_access_log_env(
            std::io::IsTerminal::is_terminal(&std::io::stderr()),
            std::env::var_os("NO_COLOR").is_some(),
            |key| std::env::var(key).ok(),
        );
        config.apply_http3_env(|key| std::env::var(key).ok());
        config.apply_limits_env(|key| std::env::var(key).ok());
        config.apply_zpages_env(|key| std::env::var(key).ok());
        config.apply_trusted_proxies_env(|key| std::env::var(key).ok());
        config.apply_ws_env(|key| std::env::var(key).ok());
        Ok(config)
    }

    /// Resolve the access log format from `VERTEBRA_ACCESS_LOG`, `VERTEBRA_ACCESS_LOG_FORMAT`,
    /// and `VERTEBRA_LOG_FORMAT`.
    ///
    /// An unset or empty `VERTEBRA_ACCESS_LOG` enables access logging only when `stderr` is a
    /// terminal. `0`/`false`/`off`/`no` disables it, `1`/`true`/`on`/`yes` enables it with the
    /// resolved format, and any other value is honored directly as a format name or custom pattern.
    fn apply_access_log_env<F>(&mut self, stderr_is_tty: bool, no_color: bool, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        let read = |key: &str| {
            get_env(key)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let named_format = |value: &str| match value.to_ascii_lowercase().as_str() {
            "tty" | "pretty" => AccessLogFormat::Tty {
                color: stderr_is_tty && !no_color,
            },
            "json" => AccessLogFormat::Json,
            "text" => AccessLogFormat::Text,
            "common" => AccessLogFormat::Common,
            "combined" => AccessLogFormat::Combined,
            _ => AccessLogFormat::Custom(value.to_string()),
        };
        let resolved_format = || {
            let explicit =
                read("VERTEBRA_ACCESS_LOG_FORMAT").filter(|v| !v.eq_ignore_ascii_case("auto"));
            if let Some(value) = explicit {
                return named_format(&value);
            }
            let json_logs =
                read("VERTEBRA_LOG_FORMAT").is_some_and(|v| v.eq_ignore_ascii_case("json"));
            if json_logs {
                AccessLogFormat::Json
            } else if stderr_is_tty {
                AccessLogFormat::Tty { color: !no_color }
            } else {
                AccessLogFormat::Combined
            }
        };

        let Some(raw) = read("VERTEBRA_ACCESS_LOG") else {
            if stderr_is_tty {
                self.access_log = Some(resolved_format());
            }
            return;
        };
        self.access_log = match raw.to_ascii_lowercase().as_str() {
            "0" | "false" | "off" | "no" => None,
            "1" | "true" | "on" | "yes" => Some(resolved_format()),
            _ => Some(named_format(&raw)),
        };
    }

    fn apply_zpages_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(raw) = get_env("VERTEBRA_ZPAGES_ENABLED") {
            let normalized = raw.trim().to_ascii_lowercase();
            self.zpages.enabled = matches!(normalized.as_str(), "1" | "true");
        }
        if let Some(raw) = get_env("VERTEBRA_ZPAGES_TOKEN") {
            self.zpages.bearer_token = Some(raw.trim().to_string());
        }
    }

    fn apply_trusted_proxies_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        let Some(raw) = get_env("VERTEBRA_TRUSTED_PROXIES") else {
            return;
        };
        let mut cidrs = Vec::new();
        for token in raw.split(',') {
            let trimmed = token.trim();
            if trimmed.is_empty() {
                continue;
            }
            match crate::tls::IpCidr::parse(trimmed) {
                Some(cidr) => cidrs.push(cidr),
                None => eprintln!(
                    "[vertebra] warning: ignoring invalid VERTEBRA_TRUSTED_PROXIES entry {trimmed:?}"
                ),
            }
        }
        self.trusted_proxies.trusted_cidrs = cidrs;
    }

    fn apply_ws_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(raw) = get_env("VERTEBRA_WS_ALLOWED_ORIGINS") {
            self.ws_allowed_origins = parse_csv_env_list(&raw);
        }
        if let Some(raw) = get_env("VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS") {
            self.ws_supported_subprotocols = parse_csv_env_list(&raw);
        }
    }

    fn apply_limits_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(raw) = get_env("VERTEBRA_H2_MAX_HEADER_LIST_SIZE")
            && let Ok(n) = raw.trim().parse::<u32>()
            && n > 0
        {
            self.h2_max_header_list_size = Some(n);
        }
        if let Some(raw) = get_env("VERTEBRA_HEADER_READ_TIMEOUT_MS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            self.header_read_timeout = Duration::from_millis(n);
        }
        if let Some(raw) = get_env("VERTEBRA_DRAIN_TIMEOUT_MS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            self.drain_timeout = Duration::from_millis(n);
        }
        if let Some(raw) = get_env("VERTEBRA_STREAM_QUEUE_DEPTH")
            && let Ok(n) = raw.trim().parse::<usize>()
            && n > 0
        {
            self.stream_queue_depth = n;
        }
    }

    fn apply_runtime_thread_env<F>(
        &mut self,
        available_cpus: usize,
        free_threaded: bool,
        get_env: F,
    ) where
        F: Fn(&str) -> Option<String>,
    {
        let available_cpus = available_cpus.max(1);
        let mut explicit_tokio_threads = false;
        if let Some(threads) = get_env("VERTEBRA_THREADS")
            && let Ok(n) = threads.trim().parse::<usize>()
            && n > 0
        {
            self.thread_count = n;
            self.worker_threads = n.min(available_cpus).max(1);
        }
        if let Some(tokio_threads) = get_env("VERTEBRA_TOKIO_THREADS")
            && let Ok(n) = tokio_threads.trim().parse::<usize>()
            && n > 0
        {
            self.worker_threads = n;
            explicit_tokio_threads = true;
        }
        if !explicit_tokio_threads {
            if self.topology == Topology::Shm && self.workers.count > 1 {
                self.worker_threads = available_cpus
                    .saturating_sub(self.workers.count)
                    .clamp(1, 4)
                    .min(available_cpus);
            } else if self.topology == Topology::Embedded && !free_threaded {
                self.worker_threads = available_cpus.clamp(1, 2);
            }
        }
    }
}

fn parse_csv_env_list(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn env_flag(key: &str) -> bool {
    matches!(
        std::env::var(key).as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("True")
    )
}

/// Compute `RequestBatcher` shard count aligned to active Python consumers (`1..=8`).
#[inline]
pub fn compute_batcher_shard_count(
    topology: Topology,
    shm_workers: usize,
    embedded_consumers: usize,
) -> usize {
    match topology {
        Topology::Shm => shm_workers.clamp(1, 8),
        Topology::Embedded => embedded_consumers.clamp(1, 8),
    }
}

/// Return available logical CPUs bounded by Linux cgroup v2 `cpu.max` quota when present.
pub fn num_cpus() -> usize {
    let available = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    #[cfg(target_os = "linux")]
    if let Ok(raw) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut parts = raw.split_whitespace();
        if let (Some(quota_str), Some(period_str)) = (parts.next(), parts.next())
            && quota_str != "max"
            && let (Ok(quota), Ok(period)) = (quota_str.parse::<u64>(), period_str.parse::<u64>())
            && quota > 0
            && period > 0
        {
            let cgroup_cpus = (quota.div_ceil(period) as usize).max(1);
            return available.min(cgroup_cpus).max(1);
        }
    }
    available
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::CompressionBackend;

    #[test]
    fn apply_offload_json_parses_litestar_offload_plan_payload() {
        let payload = r#"{
            "compression": {
                "backend": "zstd",
                "minimum_size": 256,
                "gzip_compress_level": 6,
                "brotli_quality": 4,
                "zstd_level": 3,
                "exclude_patterns": ["/healthz"],
                "excluded_paths": ["/raw"]
            },
            "cors": {
                "allow_origins": ["https://app.example.com"],
                "allow_methods": ["GET", "POST"],
                "allow_headers": ["Authorization"],
                "allow_credentials": true,
                "expose_headers": ["X-Trace-Id"],
                "max_age": 600,
                "allow_origin_regex": null
            },
            "static_mounts": [
                {
                    "path_prefix": "/static",
                    "directories": ["/var/www/static"],
                    "html_mode": true,
                    "send_as_attachment": false,
                    "headers": {"cache-control": "public, max-age=3600"}
                }
            ],
            "openapi": {
                "schema_path": "/schema/openapi.json",
                "body": "{\"openapi\":\"3.1.0\"}",
                "etag": "\"abc123\"",
                "content_type": "application/vnd.oai.openapi+json"
            }
        }"#;

        let mut cfg = ServerConfig::default();
        cfg.apply_offload_json(payload)
            .expect("valid offload payload");

        let comp = cfg.compression.expect("compression populated");
        assert_eq!(comp.backend, CompressionBackend::Zstd);
        assert_eq!(comp.minimum_size, 256);
        assert_eq!(comp.excluded_paths, vec!["/raw".to_string()]);

        let cors = cfg.cors.expect("cors populated");
        assert_eq!(
            cors.allow_origins,
            vec!["https://app.example.com".to_string()]
        );
        assert!(cors.allow_credentials);
        assert_eq!(cors.max_age, 600);

        assert_eq!(cfg.static_mounts.len(), 1);
        assert_eq!(cfg.static_mounts[0].path_prefix, "/static");
        assert!(cfg.static_mounts[0].html_mode);
        assert!(cfg.static_mounts[0].exclude_prefixes.is_empty());
        assert!(cfg.static_mounts[0].precompressed);
        assert_eq!(cfg.static_mounts[0].immutable_max_age_secs, 31_536_000);
        assert_eq!(cfg.static_mounts[0].default_max_age_secs, 0);

        let openapi = cfg.openapi_cache.expect("openapi cache populated");
        assert_eq!(openapi.schema_path, "/schema/openapi.json");
        assert_eq!(openapi.etag, "\"abc123\"");
    }

    #[test]
    fn apply_offload_json_parses_static_mount_options_and_defaults() {
        let payload = r#"{
            "static_mounts": [
                {
                    "path_prefix": "/",
                    "directories": ["/var/www/dist"],
                    "html_mode": true,
                    "exclude_prefixes": ["/api", "/index.html"],
                    "precompressed": false,
                    "immutable_max_age_secs": 86400,
                    "default_max_age_secs": 120
                },
                {
                    "path_prefix": "/assets",
                    "directories": ["/var/www/assets"]
                }
            ]
        }"#;

        let mut cfg = ServerConfig::default();
        cfg.apply_offload_json(payload)
            .expect("valid static mount payload");

        assert_eq!(cfg.static_mounts.len(), 2);
        let explicit = &cfg.static_mounts[0];
        assert_eq!(explicit.path_prefix, "/");
        assert!(explicit.html_mode);
        assert_eq!(explicit.exclude_prefixes, vec!["/api", "/index.html"]);
        assert!(!explicit.precompressed);
        assert_eq!(explicit.immutable_max_age_secs, 86_400);
        assert_eq!(explicit.default_max_age_secs, 120);

        let defaulted = &cfg.static_mounts[1];
        assert_eq!(defaulted.path_prefix, "/assets");
        assert!(!defaulted.html_mode);
        assert!(defaulted.exclude_prefixes.is_empty());
        assert!(defaulted.precompressed);
        assert_eq!(defaulted.immutable_max_age_secs, 31_536_000);
        assert_eq!(defaulted.default_max_age_secs, 0);
    }

    fn realtime_mount_json(prefix: &str) -> String {
        format!(
            r#"{{
                "path_prefix": "{prefix}",
                "audience": "app",
                "origins": ["https://app.test"],
                "protocols": ["app.v2", "vertebra.livestate.v1"],
                "socket_credentials": true,
                "cookie_credentials": false,
                "recheck_ms": 30000,
                "max_pending": 64,
                "allow_insecure_loopback": true
            }}"#
        )
    }

    #[test]
    fn apply_offload_json_parses_realtime_mounts() {
        let payload = format!(
            r#"{{"realtime_mounts": [{}]}}"#,
            realtime_mount_json("/live")
        );
        let mut cfg = ServerConfig::default();
        cfg.apply_offload_json(&payload)
            .expect("valid realtime mount");
        assert_eq!(
            cfg.realtime_mounts,
            vec![RealtimeMountConfig {
                path_prefix: "/live".to_owned(),
                audience: "app".to_owned(),
                origins: vec!["https://app.test".to_owned()],
                protocols: vec!["app.v2".to_owned(), "vertebra.livestate.v1".to_owned()],
                socket_credentials: true,
                cookie_credentials: false,
                recheck_ms: 30_000,
                max_pending: 64,
                allow_insecure_loopback: true,
            }]
        );

        let mut untouched = ServerConfig::default();
        untouched.apply_offload_json("{}").expect("empty payload");
        assert!(untouched.realtime_mounts.is_empty());
    }

    #[test]
    fn apply_offload_json_rejects_invalid_realtime_mount() {
        let valid = realtime_mount_json("/live");
        let cases = [
            valid.replace(r#"["https://app.test"]"#, "[]"),
            valid.replace(r#""app.v2""#, r#""vertebra.ticket.abc""#),
            realtime_mount_json("/live/"),
            realtime_mount_json("live"),
            valid.replace(r#""recheck_ms": 30000"#, r#""recheck_ms": 0"#),
            valid.replace(r#""max_pending": 64"#, r#""max_pending": 0"#),
            valid.replace(r#""audience": "app""#, r#""audience": """#),
            format!("{valid}, {valid}"),
        ];
        for entries in cases {
            let payload = format!(r#"{{"realtime_mounts": [{entries}]}}"#);
            let mut cfg = ServerConfig::default();
            assert!(
                cfg.apply_offload_json(&payload).is_err(),
                "accepted {entries}"
            );
            assert!(cfg.realtime_mounts.is_empty());
        }
    }

    #[test]
    fn apply_offload_json_parses_discovery_documents() {
        let payload = r#"{
            "discovery": [
                {
                    "path": "/mcp/server-card",
                    "body": "{\"name\":\"vertebra\"}",
                    "content_type": "application/mcp-server-card+json",
                    "etag": "\"card-1\"",
                    "headers": [["cache-control", "public, max-age=120"], ["vary", "origin"]],
                    "preflight_headers": [["allow", "GET, HEAD, OPTIONS"]]
                },
                {"path": "/.well-known/mcp.json", "body": "{}"}
            ]
        }"#;

        let mut cfg = ServerConfig::default();
        cfg.discovery.push(DiscoveryDocumentConfig {
            path: "/.well-known/agent-card.json".into(),
            ..DiscoveryDocumentConfig::default()
        });
        cfg.apply_offload_json(payload)
            .expect("valid offload payload");

        let paths: Vec<&str> = cfg.discovery.iter().map(|doc| doc.path.as_str()).collect();
        assert_eq!(
            paths,
            [
                "/.well-known/agent-card.json",
                "/mcp/server-card",
                "/.well-known/mcp.json"
            ]
        );
        let card = &cfg.discovery[1];
        assert_eq!(card.body, r#"{"name":"vertebra"}"#);
        assert_eq!(card.content_type, "application/mcp-server-card+json");
        assert_eq!(card.etag, "\"card-1\"");
        assert_eq!(
            card.headers,
            [
                (
                    "cache-control".to_string(),
                    "public, max-age=120".to_string()
                ),
                ("vary".to_string(), "origin".to_string())
            ]
        );
        assert_eq!(
            card.preflight_headers,
            [("allow".to_string(), "GET, HEAD, OPTIONS".to_string())]
        );
        let manifest = &cfg.discovery[2];
        assert!(manifest.content_type.is_empty() && manifest.etag.is_empty());
        assert!(manifest.headers.is_empty() && manifest.preflight_headers.is_empty());
    }

    #[test]
    fn http3_env_parsing_and_validation() {
        let mut cfg = ServerConfig::default();
        assert!(!cfg.enable_http3());
        assert!(cfg.http3.enable_webtransport);
        assert_eq!(cfg.http3.max_webtransport_sessions, 64);
        assert!(cfg.validate_http3().is_ok());

        cfg.apply_http3_env(|key| match key {
            "VERTEBRA_HTTP3" => Some("true".to_string()),
            "VERTEBRA_HTTP3_ALT_SVC_MAX_AGE" => Some("3600".to_string()),
            "VERTEBRA_HTTP3_MAX_STREAMS" => Some("512".to_string()),
            "VERTEBRA_HTTP3_KEEP_ALIVE_MS" => Some("2500".to_string()),
            "VERTEBRA_WEBTRANSPORT" => Some("false".to_string()),
            "VERTEBRA_WEBTRANSPORT_MAX_SESSIONS" => Some("128".to_string()),
            _ => None,
        });
        assert!(cfg.enable_http3());
        assert_eq!(cfg.http3.alt_svc_max_age, 3600);
        assert_eq!(cfg.http3.max_concurrent_bidi_streams, 512);
        assert_eq!(cfg.http3.keep_alive_interval_ms, 2500);
        assert!(!cfg.http3.enable_webtransport);
        assert_eq!(cfg.http3.max_webtransport_sessions, 128);

        cfg.apply_http3_env(|key| match key {
            "VERTEBRA_HTTP3" => Some("1".to_string()),
            "VERTEBRA_HTTP3_ALT_SVC_MAX_AGE" => Some("not-a-number".to_string()),
            "VERTEBRA_HTTP3_MAX_STREAMS" => Some("0".to_string()),
            "VERTEBRA_HTTP3_KEEP_ALIVE_MS" => Some("invalid".to_string()),
            "VERTEBRA_WEBTRANSPORT" => Some("1".to_string()),
            "VERTEBRA_WEBTRANSPORT_MAX_SESSIONS" => Some("0".to_string()),
            _ => None,
        });
        assert!(cfg.enable_http3());
        assert_eq!(cfg.http3.alt_svc_max_age, 3600);
        assert_eq!(cfg.http3.max_concurrent_bidi_streams, 512);
        assert_eq!(cfg.http3.keep_alive_interval_ms, 2500);
        assert!(cfg.http3.enable_webtransport);
        assert_eq!(cfg.http3.max_webtransport_sessions, 128);

        cfg.apply_http3_env(|key| match key {
            "VERTEBRA_HTTP3" => Some("false".to_string()),
            _ => None,
        });
        assert!(!cfg.enable_http3());
        assert!(cfg.validate_http3().is_ok());

        cfg.apply_http3_env(|key| match key {
            "VERTEBRA_HTTP3" => Some("invalid".to_string()),
            _ => None,
        });
        assert!(!cfg.enable_http3());

        cfg.http3.enabled = true;
        let err = cfg
            .validate_http3()
            .expect_err("http3 without tls must fail loud");
        assert!(err.contains("TLS"));

        cfg.tls = Some(TlsConfig::default());
        #[cfg(feature = "http3")]
        assert!(cfg.validate_http3().is_ok());
        #[cfg(not(feature = "http3"))]
        assert!(
            cfg.validate_http3()
                .expect_err("http3 without feature must fail loud")
                .contains("http3")
        );
    }

    #[test]
    fn tls_env_defaults_to_the_compatible_profile() {
        let mut cfg = ServerConfig::default();
        cfg.apply_tls_env(|_| None).unwrap();
        assert!(cfg.tls.is_none());

        cfg.apply_tls_env(|key| match key {
            "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
            "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
            _ => None,
        })
        .unwrap();
        let tls = cfg.tls.as_ref().expect("cert and key enable TLS");
        assert_eq!(tls.cert_path, std::path::PathBuf::from("/certs/server.pem"));
        assert_eq!(tls.key_path, std::path::PathBuf::from("/certs/server.key"));
        assert_eq!(tls.profile, TlsProfile::Compatible);

        let mut blank = ServerConfig::default();
        blank
            .apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_PROFILE" => Some("  ".to_string()),
                _ => None,
            })
            .unwrap();
        assert_eq!(blank.tls.unwrap().profile, TlsProfile::Compatible);

        let mut plaintext = ServerConfig::default();
        plaintext
            .apply_tls_env(|key| match key {
                "VERTEBRA_TLS_PROFILE" => Some("compatible".to_string()),
                _ => None,
            })
            .unwrap();
        assert!(plaintext.tls.is_none());

        let mut cert_only = ServerConfig::default();
        cert_only
            .apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                _ => None,
            })
            .unwrap();
        assert!(cert_only.tls.is_none());
    }

    #[test]
    fn tls_env_selects_the_strict_profile_in_any_case() {
        for raw in ["strict", "Strict", " STRICT "] {
            let mut cfg = ServerConfig::default();
            cfg.apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_PROFILE" => Some(raw.to_string()),
                _ => None,
            })
            .unwrap();
            assert_eq!(cfg.tls.unwrap().profile, TlsProfile::Strict, "{raw:?}");
        }
    }

    #[test]
    fn tls_env_rejects_an_unknown_profile() {
        for with_cert in [false, true] {
            let mut cfg = ServerConfig::default();
            let err = cfg
                .apply_tls_env(|key| match key {
                    "VERTEBRA_TLS_CERT" if with_cert => Some("/certs/server.pem".to_string()),
                    "VERTEBRA_TLS_KEY" if with_cert => Some("/certs/server.key".to_string()),
                    "VERTEBRA_TLS_PROFILE" => Some("modern".to_string()),
                    _ => None,
                })
                .expect_err("an unknown profile must not fall back to compatible");
            assert!(err.contains("VERTEBRA_TLS_PROFILE"), "{err}");
            assert!(err.contains("\"modern\""), "{err}");
            assert!(
                err.contains("`compatible`") && err.contains("`strict`"),
                "{err}"
            );
            assert!(cfg.tls.is_none());
        }
    }

    #[test]
    fn tls_env_rejects_strict_without_certificate_and_key() {
        for (cert, key) in [(false, false), (true, false), (false, true)] {
            let mut cfg = ServerConfig::default();
            let err = cfg
                .apply_tls_env(|name| match name {
                    "VERTEBRA_TLS_CERT" if cert => Some("/certs/server.pem".to_string()),
                    "VERTEBRA_TLS_KEY" if key => Some("/certs/server.key".to_string()),
                    "VERTEBRA_TLS_PROFILE" => Some("strict".to_string()),
                    _ => None,
                })
                .expect_err("strict without a certificate and key must not start plaintext");
            assert!(err.contains("VERTEBRA_TLS_PROFILE=strict"), "{err}");
            assert!(err.contains("VERTEBRA_TLS_CERT"), "{err}");
            assert!(err.contains("VERTEBRA_TLS_KEY"), "{err}");
            assert!(cfg.tls.is_none());
        }
    }

    #[test]
    fn limits_and_drain_defaults_and_env_parsing() {
        let mut cfg = ServerConfig::default();
        assert_eq!(cfg.h2_max_header_list_size, Some(65_536));
        assert_eq!(cfg.header_read_timeout, Duration::from_secs(10));
        assert_eq!(cfg.drain_timeout, Duration::from_secs(15));
        assert_eq!(cfg.stream_queue_depth, 64);

        cfg.apply_limits_env(|key| match key {
            "VERTEBRA_H2_MAX_HEADER_LIST_SIZE" => Some("131072".to_string()),
            "VERTEBRA_HEADER_READ_TIMEOUT_MS" => Some("2500".to_string()),
            "VERTEBRA_DRAIN_TIMEOUT_MS" => Some("4500".to_string()),
            "VERTEBRA_STREAM_QUEUE_DEPTH" => Some("128".to_string()),
            _ => None,
        });
        assert_eq!(cfg.h2_max_header_list_size, Some(131_072));
        assert_eq!(cfg.header_read_timeout, Duration::from_millis(2500));
        assert_eq!(cfg.drain_timeout, Duration::from_millis(4500));
        assert_eq!(cfg.stream_queue_depth, 128);

        cfg.apply_limits_env(|key| match key {
            "VERTEBRA_H2_MAX_HEADER_LIST_SIZE" => Some("0".to_string()),
            "VERTEBRA_HEADER_READ_TIMEOUT_MS" => Some("invalid".to_string()),
            "VERTEBRA_DRAIN_TIMEOUT_MS" => Some("invalid".to_string()),
            "VERTEBRA_STREAM_QUEUE_DEPTH" => Some("0".to_string()),
            _ => None,
        });
        assert_eq!(cfg.h2_max_header_list_size, Some(131_072));
        assert_eq!(cfg.header_read_timeout, Duration::from_millis(2500));
        assert_eq!(cfg.drain_timeout, Duration::from_millis(4500));
        assert_eq!(cfg.stream_queue_depth, 128);
    }

    #[test]
    fn zpages_defaults_and_env_parsing() {
        let mut cfg = ServerConfig::default();
        assert!(!cfg.zpages.enabled);
        assert_eq!(cfg.zpages.bearer_token, None);

        cfg.apply_zpages_env(|_| None);
        assert!(!cfg.zpages.enabled);
        assert_eq!(cfg.zpages.bearer_token, None);

        cfg.apply_zpages_env(|key| match key {
            "VERTEBRA_ZPAGES_ENABLED" => Some("1".to_string()),
            "VERTEBRA_ZPAGES_TOKEN" => Some(" my-secret ".to_string()),
            _ => None,
        });
        assert!(cfg.zpages.enabled);
        assert_eq!(cfg.zpages.bearer_token.as_deref(), Some("my-secret"));

        cfg.apply_zpages_env(|key| match key {
            "VERTEBRA_ZPAGES_ENABLED" => Some("TRUE".to_string()),
            "VERTEBRA_ZPAGES_TOKEN" => Some("   ".to_string()),
            _ => None,
        });
        assert!(cfg.zpages.enabled);
        assert_eq!(cfg.zpages.bearer_token, Some(String::new()));

        cfg.apply_zpages_env(|key| match key {
            "VERTEBRA_ZPAGES_ENABLED" => Some("0".to_string()),
            _ => None,
        });
        assert!(!cfg.zpages.enabled);
    }

    #[test]
    fn trusted_proxies_env_parses_cidrs_and_bare_ips() {
        let mut cfg = ServerConfig::default();
        assert!(cfg.trusted_proxies.trusted_cidrs.is_empty());
        assert!(!cfg.enable_public_realtime);

        cfg.apply_trusted_proxies_env(|key| match key {
            "VERTEBRA_TRUSTED_PROXIES" => {
                Some("10.0.0.0/8, 127.0.0.1, ::1/128, invalid/99, ".to_string())
            }
            _ => None,
        });
        assert_eq!(cfg.trusted_proxies.trusted_cidrs.len(), 3);
        assert!(
            cfg.trusted_proxies
                .is_trusted("10.5.6.7:1234".parse().unwrap())
        );
        assert!(
            cfg.trusted_proxies
                .is_trusted("[::ffff:10.5.6.7]:1234".parse().unwrap())
        );
        assert!(
            cfg.trusted_proxies
                .is_trusted("127.0.0.1:8080".parse().unwrap())
        );
        assert!(
            cfg.trusted_proxies
                .is_trusted("[::1]:8080".parse().unwrap())
        );
        assert!(
            !cfg.trusted_proxies
                .is_trusted("203.0.113.1:443".parse().unwrap())
        );
    }

    fn resolve_access_log_env(
        stderr_is_tty: bool,
        no_color: bool,
        vars: &[(&str, &str)],
    ) -> Option<AccessLogFormat> {
        let mut cfg = ServerConfig::default();
        cfg.apply_access_log_env(stderr_is_tty, no_color, |key| {
            vars.iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| (*value).to_string())
        });
        cfg.access_log
    }

    #[test]
    fn access_log_env_defaults_follow_stderr_tty() {
        assert_eq!(ServerConfig::default().access_log, None);
        assert_eq!(
            resolve_access_log_env(true, false, &[]),
            Some(AccessLogFormat::Tty { color: true })
        );
        assert_eq!(
            resolve_access_log_env(true, true, &[]),
            Some(AccessLogFormat::Tty { color: false })
        );
        assert_eq!(resolve_access_log_env(false, false, &[]), None);
        assert_eq!(
            resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", "  ")]),
            Some(AccessLogFormat::Tty { color: true })
        );
        assert_eq!(
            resolve_access_log_env(true, false, &[("VERTEBRA_LOG_FORMAT", "json")]),
            Some(AccessLogFormat::Json)
        );
        assert_eq!(
            resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG_FORMAT", "common")]),
            Some(AccessLogFormat::Common)
        );
        assert_eq!(
            resolve_access_log_env(false, false, &[("VERTEBRA_ACCESS_LOG_FORMAT", "json")]),
            None
        );
    }

    #[test]
    fn access_log_env_opt_out_disables_on_tty() {
        for value in ["0", "false", "FALSE", "off", "Off", "no", "NO", " 0 "] {
            assert_eq!(
                resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", value)]),
                None,
                "value {value:?}"
            );
        }
        let mut cfg = ServerConfig {
            access_log: Some(AccessLogFormat::Json),
            ..ServerConfig::default()
        };
        cfg.apply_access_log_env(true, false, |key| match key {
            "VERTEBRA_ACCESS_LOG" => Some("0".to_string()),
            _ => None,
        });
        assert_eq!(cfg.access_log, None);
    }

    #[test]
    fn access_log_env_opt_in_resolves_format() {
        for value in ["1", "true", "TRUE", "on", "yes"] {
            assert_eq!(
                resolve_access_log_env(false, false, &[("VERTEBRA_ACCESS_LOG", value)]),
                Some(AccessLogFormat::Combined),
                "value {value:?}"
            );
        }
        assert_eq!(
            resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", "1")]),
            Some(AccessLogFormat::Tty { color: true })
        );
        assert_eq!(
            resolve_access_log_env(true, true, &[("VERTEBRA_ACCESS_LOG", "1")]),
            Some(AccessLogFormat::Tty { color: false })
        );
        assert_eq!(
            resolve_access_log_env(
                false,
                false,
                &[
                    ("VERTEBRA_ACCESS_LOG", "1"),
                    ("VERTEBRA_LOG_FORMAT", "json")
                ]
            ),
            Some(AccessLogFormat::Json)
        );
        assert_eq!(
            resolve_access_log_env(
                false,
                false,
                &[
                    ("VERTEBRA_ACCESS_LOG", "1"),
                    ("VERTEBRA_ACCESS_LOG_FORMAT", "auto"),
                    ("VERTEBRA_LOG_FORMAT", "JSON")
                ]
            ),
            Some(AccessLogFormat::Json)
        );
        for (format, expected) in [
            ("json", AccessLogFormat::Json),
            ("common", AccessLogFormat::Common),
            ("combined", AccessLogFormat::Combined),
            ("tty", AccessLogFormat::Tty { color: false }),
            ("pretty", AccessLogFormat::Tty { color: false }),
            ("%m %U %s", AccessLogFormat::Custom("%m %U %s".to_string())),
        ] {
            assert_eq!(
                resolve_access_log_env(
                    false,
                    false,
                    &[
                        ("VERTEBRA_ACCESS_LOG", "1"),
                        ("VERTEBRA_ACCESS_LOG_FORMAT", format),
                        ("VERTEBRA_LOG_FORMAT", "json")
                    ]
                ),
                Some(expected),
                "format {format:?}"
            );
        }
        assert_eq!(
            resolve_access_log_env(
                true,
                false,
                &[
                    ("VERTEBRA_ACCESS_LOG", "1"),
                    ("VERTEBRA_ACCESS_LOG_FORMAT", "tty")
                ]
            ),
            Some(AccessLogFormat::Tty { color: true })
        );
        assert_eq!(
            resolve_access_log_env(
                true,
                true,
                &[
                    ("VERTEBRA_ACCESS_LOG", "1"),
                    ("VERTEBRA_ACCESS_LOG_FORMAT", "tty")
                ]
            ),
            Some(AccessLogFormat::Tty { color: false })
        );
    }

    #[test]
    fn access_log_env_direct_format_values_stay_supported() {
        for (value, expected) in [
            ("json", AccessLogFormat::Json),
            ("JSON", AccessLogFormat::Json),
            ("common", AccessLogFormat::Common),
            ("combined", AccessLogFormat::Combined),
            ("tty", AccessLogFormat::Tty { color: false }),
            ("%m %U %s", AccessLogFormat::Custom("%m %U %s".to_string())),
        ] {
            assert_eq!(
                resolve_access_log_env(false, false, &[("VERTEBRA_ACCESS_LOG", value)]),
                Some(expected),
                "value {value:?}"
            );
        }
        assert_eq!(
            resolve_access_log_env(true, false, &[("VERTEBRA_ACCESS_LOG", "tty")]),
            Some(AccessLogFormat::Tty { color: true })
        );
    }

    #[test]
    fn runtime_thread_env_defaults_embedded_gil_and_honors_overrides() {
        let mut gil_embedded = ServerConfig {
            topology: Topology::Embedded,
            ..ServerConfig::default()
        };
        gil_embedded.apply_runtime_thread_env(12, false, |_| None);
        assert_eq!(gil_embedded.worker_threads, 2);

        let mut gil_single_core = ServerConfig {
            topology: Topology::Embedded,
            ..ServerConfig::default()
        };
        gil_single_core.apply_runtime_thread_env(1, false, |_| None);
        assert_eq!(gil_single_core.worker_threads, 1);

        let mut gil_with_threads = ServerConfig {
            topology: Topology::Embedded,
            ..ServerConfig::default()
        };
        gil_with_threads.apply_runtime_thread_env(12, false, |k| match k {
            "VERTEBRA_THREADS" => Some("8".to_string()),
            _ => None,
        });
        assert_eq!(gil_with_threads.worker_threads, 2);
        assert_eq!(gil_with_threads.thread_count, 8);

        let mut gil_explicit_tokio = ServerConfig {
            topology: Topology::Embedded,
            ..ServerConfig::default()
        };
        gil_explicit_tokio.apply_runtime_thread_env(12, false, |k| match k {
            "VERTEBRA_TOKIO_THREADS" => Some("1".to_string()),
            _ => None,
        });
        assert_eq!(gil_explicit_tokio.worker_threads, 1);

        let mut ft_embedded = ServerConfig {
            topology: Topology::Embedded,
            worker_threads: 12,
            ..ServerConfig::default()
        };
        ft_embedded.apply_runtime_thread_env(12, true, |_| None);
        assert_eq!(ft_embedded.worker_threads, 12);

        let mut shm_4w = ServerConfig {
            topology: Topology::Shm,
            ..ServerConfig::default()
        };
        shm_4w.workers.count = 4;
        shm_4w.apply_runtime_thread_env(12, false, |_| None);
        assert_eq!(shm_4w.worker_threads, 4);
    }

    #[test]
    fn compute_batcher_shard_count_aligns_with_active_consumers() {
        assert_eq!(compute_batcher_shard_count(Topology::Embedded, 1, 1), 1);
        assert_eq!(compute_batcher_shard_count(Topology::Embedded, 1, 12), 8);
        assert_eq!(compute_batcher_shard_count(Topology::Embedded, 1, 0), 1);
        assert_eq!(compute_batcher_shard_count(Topology::Shm, 4, 0), 4);
        assert_eq!(compute_batcher_shard_count(Topology::Shm, 0, 0), 1);
        assert_eq!(compute_batcher_shard_count(Topology::Shm, 16, 0), 8);
        let available = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        let cpus = num_cpus();
        assert!(cpus >= 1 && cpus <= available);
    }

    #[test]
    fn apply_offload_json_parses_proxy_headers_allowed_hosts_and_request_logging() {
        let payload = r#"{
            "compression": {
                "backend": "zstd",
                "minimum_size": 256,
                "exclude_content_types": ["application/json", "text/csv"]
            },
            "proxy_headers": {
                "trusted_hosts": ["10.0.0.0/8", "127.0.0.1"],
                "trusted_proxy_hops": 2,
                "strip_untrusted": true
            },
            "allowed_hosts": {
                "allowed_hosts": ["example.com", "*.api.example.com", "[::1]"],
                "exclude_paths": ["/health", "/internal/*"],
                "www_redirect": true,
                "redirect_domains": []
            },
            "request_logging": {
                "enabled": true,
                "request_fields": ["method", "path", "query", "headers", "trace_id", "span_id"],
                "response_fields": ["status", "duration_ms"],
                "obfuscate_headers": ["Authorization", "X-Secret"],
                "redacted_value": "[MASKED]",
                "exclude_paths": ["/healthz"],
                "format": "text"
            }
        }"#;

        let mut cfg = ServerConfig::default();
        cfg.apply_offload_json(payload)
            .expect("valid offload payload");

        let compression = cfg.compression.expect("compression populated");
        assert_eq!(
            compression.exclude_content_types,
            vec!["application/json", "text/csv"]
        );

        let proxy = cfg.proxy_headers.expect("proxy_headers populated");
        assert_eq!(proxy.trusted_hosts, vec!["10.0.0.0/8", "127.0.0.1"]);
        assert_eq!(proxy.trusted_proxy_hops, Some(2));
        assert!(proxy.strip_untrusted);
        assert!(
            !cfg.trusted_proxies
                .is_trusted("10.1.2.3:8080".parse().unwrap())
        );
        let compiled_proxy =
            crate::tls::CompiledProxyHeaders::from_config(&proxy, &cfg.trusted_proxies);
        assert!(
            compiled_proxy
                .trusted
                .is_trusted("10.1.2.3:8080".parse().unwrap())
        );
        assert!(
            compiled_proxy
                .trusted
                .is_trusted("127.0.0.1:8080".parse().unwrap())
        );
        assert!(
            !compiled_proxy
                .identity_trusted
                .is_trusted("10.1.2.3:8080".parse().unwrap())
        );

        let hosts = cfg.allowed_hosts.expect("allowed_hosts populated");
        assert_eq!(
            hosts.allowed_hosts,
            vec!["example.com", "*.api.example.com", "[::1]"]
        );
        assert_eq!(hosts.exclude_paths, vec!["/health", "/internal/*"]);
        assert!(hosts.www_redirect);

        let logging = cfg.request_logging.expect("request_logging populated");
        assert!(logging.enabled);
        assert_eq!(
            logging.obfuscate_cookies,
            vec![
                "session",
                "__host-session",
                "csrf_token",
                "vtb_csrf",
                "__host-vtb-session-binding",
                "inertia_flash",
            ]
        );
        assert_eq!(logging.redacted_value, "[MASKED]");
        assert_eq!(logging.exclude_paths, vec!["/healthz"]);
        assert_eq!(logging.format.as_deref(), Some("text"));
    }

    #[test]
    fn compiled_allowed_hosts_validates_exact_wildcards_ipv6_exclusions_and_www_redirect() {
        let compiled = CompiledAllowedHosts::compile(&AllowedHostsOffloadConfig {
            allowed_hosts: vec![
                "example.com".to_string(),
                "*.sub.example.com".to_string(),
                "[::1]".to_string(),
            ],
            exclude_paths: vec!["/health".to_string(), "/probes/*".to_string()],
            www_redirect: true,
            redirect_domains: Vec::new(),
        });

        assert_eq!(
            compiled.evaluate("/api", Some("EXAMPLE.COM:8443")),
            AllowedHostDecision::Allow
        );
        assert_eq!(
            compiled.evaluate("/api", Some("v1.sub.example.com")),
            AllowedHostDecision::Allow
        );
        assert_eq!(
            compiled.evaluate("/api", Some("[::1]:8000")),
            AllowedHostDecision::Allow
        );
        assert_eq!(
            compiled.evaluate("/api", Some("[::1]")),
            AllowedHostDecision::Allow
        );
        assert_eq!(
            compiled.evaluate("/health", Some("evil.test")),
            AllowedHostDecision::Allow
        );
        assert_eq!(
            compiled.evaluate("/probes/ready", Some("evil.test")),
            AllowedHostDecision::Allow
        );
        assert_eq!(
            compiled.evaluate("/api", Some("www.example.com:8443")),
            AllowedHostDecision::RedirectWww {
                bare_host: "example.com",
                port: Some("8443"),
            }
        );
        assert_eq!(
            compiled.evaluate("/api", Some("sub.example.com")),
            AllowedHostDecision::Reject
        );
        assert_eq!(
            compiled.evaluate("/api", Some("evil.test")),
            AllowedHostDecision::Reject
        );
        assert_eq!(compiled.evaluate("/api", None), AllowedHostDecision::Reject);
        assert_eq!(
            compiled.evaluate("/api", Some("example.com:badport")),
            AllowedHostDecision::Reject
        );

        let no_redirect = CompiledAllowedHosts::compile(&AllowedHostsOffloadConfig {
            allowed_hosts: vec!["example.com".to_string()],
            exclude_paths: Vec::new(),
            www_redirect: false,
            redirect_domains: Vec::new(),
        });
        assert_eq!(
            no_redirect.evaluate("/api", Some("www.example.com")),
            AllowedHostDecision::Reject
        );
    }

    #[test]
    fn tls_env_parses_mtls_modes_and_rejects_invalid_or_incomplete_settings() {
        for raw in ["", "   ", "none", "NONE"] {
            let mut cfg = ServerConfig::default();
            cfg.apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_CLIENT_AUTH" => Some(raw.to_string()),
                _ => None,
            })
            .unwrap();
            let tls = cfg.tls.expect("tls configured");
            assert_eq!(tls.mtls.mode, ClientAuthMode::None, "{raw:?}");
            assert_eq!(tls.mtls.client_ca_path, None);
        }

        for (raw, expected_mode) in [
            ("optional", ClientAuthMode::Optional),
            ("Optional", ClientAuthMode::Optional),
            ("required", ClientAuthMode::Required),
            (" REQUIRED ", ClientAuthMode::Required),
        ] {
            let mut cfg = ServerConfig::default();
            cfg.apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_CLIENT_AUTH" => Some(raw.to_string()),
                "VERTEBRA_TLS_CLIENT_CA" => Some("/certs/ca.pem".to_string()),
                _ => None,
            })
            .unwrap();
            let tls = cfg.tls.expect("tls configured");
            assert_eq!(tls.mtls.mode, expected_mode, "{raw:?}");
            assert_eq!(
                tls.mtls.client_ca_path,
                Some(std::path::PathBuf::from("/certs/ca.pem"))
            );
        }

        for mode in ["optional", "required"] {
            let mut missing_ca = ServerConfig::default();
            let err = missing_ca
                .apply_tls_env(|key| match key {
                    "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                    "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
                    "VERTEBRA_TLS_CLIENT_AUTH" => Some(mode.to_string()),
                    _ => None,
                })
                .expect_err("mTLS mode without CA must fail loud");
            assert!(err.contains("VERTEBRA_TLS_CLIENT_CA"), "{err}");
            assert!(missing_ca.tls.is_none());

            let mut missing_cert = ServerConfig::default();
            let err = missing_cert
                .apply_tls_env(|key| match key {
                    "VERTEBRA_TLS_CLIENT_AUTH" => Some(mode.to_string()),
                    "VERTEBRA_TLS_CLIENT_CA" => Some("/certs/ca.pem".to_string()),
                    _ => None,
                })
                .expect_err("mTLS mode without cert/key must fail loud");
            assert!(err.contains("VERTEBRA_TLS_CERT"), "{err}");
            assert!(err.contains("VERTEBRA_TLS_KEY"), "{err}");
            assert!(missing_cert.tls.is_none());
        }

        let mut invalid = ServerConfig::default();
        let err = invalid
            .apply_tls_env(|key| match key {
                "VERTEBRA_TLS_CERT" => Some("/certs/server.pem".to_string()),
                "VERTEBRA_TLS_KEY" => Some("/certs/server.key".to_string()),
                "VERTEBRA_TLS_CLIENT_AUTH" => Some("bogus".to_string()),
                "VERTEBRA_TLS_CLIENT_CA" => Some("/certs/ca.pem".to_string()),
                _ => None,
            })
            .expect_err("unknown VERTEBRA_TLS_CLIENT_AUTH must fail loud");
        assert!(err.contains("VERTEBRA_TLS_CLIENT_AUTH"), "{err}");
        assert!(err.contains("\"bogus\""), "{err}");
        assert!(invalid.tls.is_none());
    }

    #[test]
    fn ws_env_parses_comma_separated_origins_and_subprotocols() {
        let mut cfg = ServerConfig::default();
        assert!(cfg.ws_allowed_origins.is_empty());
        assert!(cfg.ws_supported_subprotocols.is_empty());

        cfg.apply_ws_env(|key| match key {
            "VERTEBRA_WS_ALLOWED_ORIGINS" => {
                Some("https://a.test, ,  https://b.test  ,".to_string())
            }
            "VERTEBRA_WS_SUPPORTED_SUBPROTOCOLS" => Some(" json.v1 , , msgpack.v1 ".to_string()),
            _ => None,
        });
        assert_eq!(
            cfg.ws_allowed_origins,
            vec!["https://a.test".to_string(), "https://b.test".to_string()]
        );
        assert_eq!(
            cfg.ws_supported_subprotocols,
            vec!["json.v1".to_string(), "msgpack.v1".to_string()]
        );
    }

    #[test]
    fn apply_offload_json_parses_ws_mounts_and_mtls_while_accepting_minimal_payloads() {
        let mut minimal = ServerConfig::default();
        minimal.apply_offload_json("{}").unwrap();
        assert!(minimal.ws_mounts.is_empty());
        assert!(minimal.ws_allowed_origins.is_empty());
        assert!(minimal.ws_supported_subprotocols.is_empty());

        let mut cfg = ServerConfig {
            tls: Some(TlsConfig {
                cert_path: "/certs/server.pem".into(),
                key_path: "/certs/server.key".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let payload = r#"{
            "ws_allowed_origins": ["https://a.test"],
            "ws_supported_subprotocols": ["json.v1"],
            "ws_mounts": [
                {
                    "path_prefix": "/ws/chat/",
                    "topic": "chat.room",
                    "ping_interval_secs": 10,
                    "idle_timeout_secs": 40,
                    "fast_connect": true
                }
            ],
            "mtls": {
                "mode": "required",
                "client_ca_path": "/certs/client-ca.pem"
            }
        }"#;
        cfg.apply_offload_json(payload).unwrap();

        assert_eq!(cfg.ws_allowed_origins, vec!["https://a.test".to_string()]);
        assert_eq!(cfg.ws_supported_subprotocols, vec!["json.v1".to_string()]);
        assert_eq!(cfg.ws_mounts.len(), 1);
        let mount = cfg.ws_mounts[0].into_ws_mount(
            &cfg.ws_config,
            &cfg.ws_allowed_origins,
            &cfg.ws_supported_subprotocols,
        );
        assert_eq!(mount.path_prefix, "/ws/chat");
        assert_eq!(mount.topic.as_deref(), Some("chat.room"));
        assert_eq!(mount.allowed_origins, vec!["https://a.test".to_string()]);
        assert_eq!(mount.supported_subprotocols, vec!["json.v1".to_string()]);
        assert_eq!(mount.config.ping_interval, Duration::from_secs(10));
        assert_eq!(mount.config.idle_timeout, Duration::from_secs(40));
        assert!(mount.config.fast_connect);

        let tls = cfg.tls.expect("tls configured");
        assert_eq!(tls.mtls.mode, ClientAuthMode::Required);
        assert_eq!(
            tls.mtls.client_ca_path,
            Some(std::path::PathBuf::from("/certs/client-ca.pem"))
        );

        // When TLS is not configured, mtls in offload JSON is ignored cleanly.
        let mut plaintext = ServerConfig::default();
        plaintext.apply_offload_json(payload).unwrap();
        assert!(plaintext.tls.is_none());
        assert_eq!(plaintext.ws_mounts.len(), 1);
    }
}
