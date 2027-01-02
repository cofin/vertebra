//! Server configuration.

mod allowed_hosts;
mod mounts;

pub use crate::zpages::ZPagesConfig;
pub(crate) use allowed_hosts::is_valid_host_header;
pub use allowed_hosts::{AllowedHostDecision, AllowedHostsOffloadConfig, CompiledAllowedHosts};
pub use mounts::{OpenApiCacheConfig, RealtimeMountConfig, StaticMountConfig, WsMountConfig};

use crate::access_log::{AccessLogFormat, RequestLoggingOffloadConfig};
use crate::assets::CrossOriginIsolationPolicy;
use crate::backpressure::{BackpressureConfig, CircuitBreakerConfig};
use crate::compression::CompressionOffloadConfig;
use crate::cors::CorsOffloadConfig;
use crate::dev_proxy::DevAssetProxy;
use crate::discovery::DiscoveryDocumentConfig;
use crate::grpc::DEFAULT_MAX_GRPC_MESSAGE_SIZE;
use crate::http3::Http3Config;
use crate::jwks::JwksConfig;
use crate::multipart::MultipartLimits;
use crate::payload::PayloadLimits;
use crate::profile::ProfileConfig;
use crate::tls::{ClientAuthMode, MtlsConfig, ProxyHeadersOffloadConfig, TrustedProxyConfig};
use mounts::{OffloadPlanPayload, validate_realtime_mounts};
use std::net::SocketAddr;
use std::time::Duration;
use vertebra_core::tls::TlsProfile;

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
    /// Pre-drain lame-duck readiness window during which `/readyz` returns `503` while the
    /// listener keeps accepting probes and completing requests (`0` disables lame-duck).
    pub lame_duck_duration: Duration,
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
    /// Optional Rust inbound Bearer JWKS verification offload configuration.
    pub jwks: Option<JwksConfig>,
    /// Optional `Server` response header injected when handlers omit one.
    pub server_header: Option<http::HeaderValue>,
    /// Enable HTTP/1.1 `pipeline_flush` for pipelined response batching.
    pub h1_pipeline_flush: bool,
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
    /// Optional ALPN protocol list (`None` defaults to `["h2", "http/1.1"]`, `Some(vec![])` advertises no ALPN).
    pub alpn_protocols: Option<Vec<Vec<u8>>>,
}

impl TlsConfig {
    /// Configure explicit ALPN protocol identifiers advertised during the TLS handshake.
    #[must_use]
    pub fn with_alpn_protocols(mut self, protocols: Vec<Vec<u8>>) -> Self {
        self.alpn_protocols = Some(protocols);
        self
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([127, 0, 0, 1], 8000)),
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
            h2_max_concurrent_streams: Some(200),
            h2_keep_alive_interval_ms: None,
            h2_max_header_list_size: Some(65_536),
            header_read_timeout: Duration::from_secs(10),
            drain_timeout: Duration::from_secs(15),
            lame_duck_duration: Duration::ZERO,
            stream_queue_depth: crate::dispatcher::DEFAULT_STREAM_QUEUE_DEPTH,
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
            jwks: None,
            server_header: None,
            h1_pipeline_flush: false,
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
        if let Some(jwks) = parsed.jwks {
            self.jwks = Some(jwks);
        }
        Ok(())
    }

    /// Return `true` when HTTP/3 over QUIC is enabled in configuration.
    pub fn enable_http3(&self) -> bool {
        self.http3.enabled
    }

    /// Validate that enabled HTTP/3 settings are backed by TLS configuration and the `http3` feature.
    pub fn validate_http3(&self) -> Result<(), String> {
        self.validate_http3_with_tls(false)
    }

    pub(crate) fn validate_http3_with_tls(&self, has_external_tls: bool) -> Result<(), String> {
        if !self.http3.enabled {
            return Ok(());
        }
        if self.tls.is_none() && !has_external_tls {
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

    /// Validate that `stream_queue_depth` is at least 1 frame.
    pub fn validate_stream_queue_depth(&self) -> Result<(), String> {
        if self.stream_queue_depth == 0 {
            return Err("stream_queue_depth must be >= 1".to_string());
        }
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
                    alpn_protocols: None,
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
                return Err(
                    "both VERTEBRA_TLS_CERT and VERTEBRA_TLS_KEY must be set for TLS".to_string(),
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
        {
            config
                .apply_offload_json(&raw_offload)
                .map_err(|e| format!("failed to parse VERTEBRA_OFFLOAD_CONFIG: {e}"))?;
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

        let free_threaded_env = cfg!(Py_GIL_DISABLED)
            && !matches!(
                std::env::var("PYTHON_GIL").as_deref(),
                Ok("1") | Ok("true") | Ok("TRUE") | Ok("True")
            );
        // Topology and worker config (must run before thread budgeting so topology is finalized)
        config.apply_topology_and_workers_env(free_threaded_env, |k| std::env::var(k).ok());

        // Thread scaling config (clamped to available_parallelism / cgroup quota for Tokio)
        let available_cpus = num_cpus();
        config
            .apply_runtime_thread_env(available_cpus, free_threaded_env, |k| std::env::var(k).ok());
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
        if let Ok(v) = std::env::var("VERTEBRA_BP_OVERLOAD_STATUS")
            && let Ok(code) = v.trim().parse::<u16>()
            && (400..=599).contains(&code)
        {
            config.backpressure.overload_status = Some(code);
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
        config.apply_jwks_env(|key| std::env::var(key).ok());
        config.apply_ingress_env(|key| std::env::var(key).ok());
        config.validate_stream_queue_depth()?;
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

    fn apply_ingress_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(raw) = get_env("VERTEBRA_SERVER_HEADER") {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                self.server_header = None;
            } else {
                match http::HeaderValue::from_str(trimmed) {
                    Ok(value) => self.server_header = Some(value),
                    Err(_) => {
                        eprintln!(
                            "[vertebra] warning: ignoring invalid VERTEBRA_SERVER_HEADER value {trimmed:?}"
                        );
                        self.server_header = None;
                    }
                }
            }
        }
        if let Some(raw) = get_env("VERTEBRA_H1_PIPELINE_FLUSH") {
            self.h1_pipeline_flush =
                matches!(raw.trim().to_ascii_lowercase().as_str(), "1" | "true");
        }
    }

    fn apply_jwks_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        let jwks_keys = [
            "VERTEBRA_JWKS_URI",
            "VERTEBRA_JWKS_STATIC_JSON",
            "VERTEBRA_JWKS_ISSUER",
            "VERTEBRA_JWKS_AUDIENCE",
            "VERTEBRA_JWKS_ALGORITHMS",
            "VERTEBRA_JWKS_CACHE_TTL_SECS",
            "VERTEBRA_JWKS_REFRESH_COOLDOWN_SECS",
            "VERTEBRA_JWKS_LEEWAY_SECS",
            "VERTEBRA_JWKS_EXCLUDE_PATHS",
            "VERTEBRA_JWKS_PROTECTED_PREFIXES",
            "VERTEBRA_JWKS_CLAIMS_HEADER",
            "VERTEBRA_JWKS_SUBJECT_HEADER",
            "VERTEBRA_JWKS_REQUIRED",
        ];
        let has_any = jwks_keys
            .iter()
            .any(|key| get_env(key).is_some_and(|raw| !raw.trim().is_empty()));
        if !has_any && self.jwks.is_none() {
            return;
        }
        let cfg = self.jwks.get_or_insert_with(JwksConfig::default);
        if let Some(raw) = get_env("VERTEBRA_JWKS_URI") {
            let trimmed = raw.trim();
            cfg.jwks_uri = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_STATIC_JSON") {
            let trimmed = raw.trim();
            cfg.static_jwks_json = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_ISSUER") {
            cfg.issuers = parse_csv_env_list(&raw);
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_AUDIENCE") {
            cfg.audiences = parse_csv_env_list(&raw);
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_ALGORITHMS") {
            let algs = parse_csv_env_list(&raw);
            if !algs.is_empty() {
                cfg.algorithms = algs;
            }
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_CACHE_TTL_SECS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            cfg.cache_ttl_secs = n;
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_REFRESH_COOLDOWN_SECS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            cfg.refresh_cooldown_secs = n;
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_LEEWAY_SECS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            cfg.leeway_secs = n;
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_EXCLUDE_PATHS") {
            cfg.exclude_paths = parse_csv_env_list(&raw);
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_PROTECTED_PREFIXES") {
            cfg.protected_prefixes = parse_csv_env_list(&raw);
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_CLAIMS_HEADER") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.claims_header = trimmed.to_ascii_lowercase();
            }
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_SUBJECT_HEADER") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                cfg.subject_header = trimmed.to_ascii_lowercase();
            }
        }
        if let Some(raw) = get_env("VERTEBRA_JWKS_REQUIRED") {
            match raw.trim().to_ascii_lowercase().as_str() {
                "0" | "false" | "off" | "no" => cfg.required = false,
                "1" | "true" | "on" | "yes" => cfg.required = true,
                _ => {}
            }
        }
    }

    fn apply_limits_env<F>(&mut self, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(raw) = get_env("VERTEBRA_MAX_CONNECTIONS")
            && let Ok(n) = raw.trim().parse::<usize>()
        {
            self.max_connections = n;
        }
        if let Some(raw) = get_env("VERTEBRA_H2_MAX_CONCURRENT_STREAMS")
            && let Ok(n) = raw.trim().parse::<u32>()
            && n > 0
        {
            self.h2_max_concurrent_streams = Some(n);
        }
        if let Some(raw) = get_env("VERTEBRA_KEEPALIVE_TIMEOUT_MS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            self.keepalive_timeout = Duration::from_millis(n);
        }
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
        if let Some(raw) = get_env("VERTEBRA_LAME_DUCK_DURATION_MS")
            && let Ok(n) = raw.trim().parse::<u64>()
        {
            self.lame_duck_duration = Duration::from_millis(n);
        }
        if let Some(raw) = get_env("VERTEBRA_STREAM_QUEUE_DEPTH")
            && let Ok(n) = raw.trim().parse::<usize>()
            && n > 0
        {
            self.stream_queue_depth = n;
        }
    }

    fn apply_topology_and_workers_env<F>(&mut self, free_threaded: bool, get_env: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        let explicit_topology = get_env("VERTEBRA_TOPOLOGY").and_then(|v| {
            let trimmed = v.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_lowercase())
        });
        if let Some(ref top) = explicit_topology
            && let Ok(t) = top.parse::<Topology>()
        {
            self.topology = t;
        }

        if let Some(count) = get_env("VERTEBRA_WORKERS")
            && let Ok(n) = count.parse::<usize>()
        {
            self.workers.count = n;
            if !free_threaded && n > 1 && explicit_topology.as_deref() != Some("embedded") {
                self.topology = Topology::Shm;
            }
            #[cfg(unix)]
            if n > 1 && self.topology == Topology::Embedded {
                self.reuse_port = true;
            }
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
mod tests;
