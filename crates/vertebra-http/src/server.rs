//! Hyper/Tokio accept loop.
//!
//! Supports tuned direct HTTP/1.1 (`http1::Builder`) on the default zero-peek
//! cleartext fastpath, optional cleartext HTTP/2 (`h2c` prior knowledge), and
//! ALPN-negotiated HTTP/1.1 + HTTP/2 over TLS.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use base64::Engine as _;
use bytes::Bytes;
use http::{HeaderName, HeaderValue};
use hyper::Request;
use hyper::body::Incoming;
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::graceful::{GracefulShutdown, Watcher};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};

use crate::access_log::{AccessLogFormat, AccessLogger};
use crate::assets::{AssetDirectoryMode, AssetManager, StaticAssetServeConfig};
use crate::batcher::PendingRequest;
use crate::body::{HttpResponse, StreamingBody};
use crate::compression::{CompiledCompressionOffload, CompressionOffloadConfig};
use crate::config::{CompiledAllowedHosts, OpenApiCacheConfig, ServerConfig, StaticMountConfig};
use crate::cors::CompiledCorsOffload;
use crate::dev_proxy::DevAssetProxy;
use crate::discovery::{DiscoveryDocument, WellKnownDiscoveryCache};
use crate::dispatcher::Dispatcher;
use crate::h2c::{CleartextProtocol, detect_cleartext_protocol};
use crate::health::{HealthEndpoint, HealthState};
use crate::hmr::HmrState;
use crate::jwks::JwksVerifier;
use crate::profile::ProfileEndpoint;
use crate::pubsub::PubSubBroker;
use crate::realtime::RealtimeIngress;
#[cfg(feature = "tls")]
use crate::response::handle_tls_with_peer_shard;
use crate::response::handle_with_peer_shard;
use crate::routing::Router;
use crate::sse::{SseHub, SseHubConfig};
use crate::tls::{ClientIdentity, CompiledProxyHeaders};
use crate::ws_mount::{WsConfig, WsConnectionRegistry};
use crate::zpages::ZPagesEndpoint;
use vertebra_core::telemetry::W3cTraceContext;

#[cfg(feature = "tls")]
use crate::tls::TlsAcceptor;

/// Startup-compiled static file mount served directly in Rust.
pub struct StaticAssetMount {
    pub path_prefix: String,
    pub managers: Vec<AssetManager>,
    pub html_mode: bool,
    pub exclude_prefixes: Vec<String>,
    pub send_as_attachment: bool,
    pub follow_symlinks: bool,
    pub allow_dotfiles: bool,
    pub headers: Vec<(HeaderName, HeaderValue)>,
}

impl StaticAssetMount {
    /// Compile a static mount; outside dev mode a directory with a Vite manifest is indexed.
    pub fn from_config(cfg: &StaticMountConfig, dev_mode: bool) -> Self {
        let collapsed_prefix = vertebra_core::router::collapse_repeated_slashes(&cfg.path_prefix);
        let trimmed = collapsed_prefix.trim_matches('/');
        let path_prefix = if trimmed.is_empty() {
            "/".to_string()
        } else {
            format!("/{trimmed}")
        };
        let exclude_prefixes = cfg
            .exclude_prefixes
            .iter()
            .filter_map(|raw| {
                let collapsed = vertebra_core::router::collapse_repeated_slashes(raw.trim());
                let trimmed = collapsed.as_ref();
                if trimmed.is_empty() {
                    return None;
                }
                if trimmed == "/" {
                    return Some("/".to_string());
                }
                let inner = trimmed.trim_matches('/');
                if inner.is_empty() {
                    Some("/".to_string())
                } else {
                    Some(format!("/{inner}"))
                }
            })
            .collect();
        let serve_cfg = StaticAssetServeConfig {
            spa_fallback: cfg.html_mode,
            follow_symlinks: cfg.follow_symlinks,
            allow_dotfiles: cfg.allow_dotfiles,
            precompressed: cfg.precompressed,
            immutable_max_age_secs: cfg.immutable_max_age_secs,
            default_max_age_secs: cfg.default_max_age_secs,
            directory_mode: if dev_mode {
                AssetDirectoryMode::Live
            } else {
                AssetDirectoryMode::IndexedWhenManifest
            },
            ..StaticAssetServeConfig::default()
        };
        let managers = cfg
            .directories
            .iter()
            .map(|dir| AssetManager::with_config(Some(dir.as_str()), None, serve_cfg.clone()))
            .collect();
        let headers = cfg
            .headers
            .iter()
            .filter_map(|(k, v)| {
                let name = HeaderName::from_bytes(k.as_bytes()).ok()?;
                let val = HeaderValue::from_str(v).ok()?;
                Some((name, val))
            })
            .collect();
        Self {
            path_prefix,
            managers,
            html_mode: cfg.html_mode,
            exclude_prefixes,
            send_as_attachment: cfg.send_as_attachment,
            follow_symlinks: cfg.follow_symlinks,
            allow_dotfiles: cfg.allow_dotfiles,
            headers,
        }
    }

    #[inline]
    pub fn is_excluded(&self, req_path: &str) -> bool {
        let norm = vertebra_core::router::normalize_request_path(req_path);
        let p = norm.as_ref();
        self.exclude_prefixes.iter().any(|prefix| {
            prefix == "/"
                || p == prefix
                || p.strip_prefix(prefix.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    }

    #[inline]
    pub fn match_relative_path<'a>(&self, req_path: &'a str) -> Option<&'a str> {
        if self.is_excluded(req_path) {
            return None;
        }
        if self.path_prefix == "/" {
            return Some(req_path);
        }
        if req_path == self.path_prefix {
            return Some("/");
        }
        let rest = req_path.strip_prefix(self.path_prefix.as_str())?;
        if rest.starts_with('/') {
            Some(rest)
        } else {
            None
        }
    }
}

/// Startup-compiled OpenAPI JSON cache entry served directly in Rust.
pub struct CompiledOpenApiCache {
    pub schema_path: String,
    pub body: Bytes,
    pub etag: HeaderValue,
    pub content_type: HeaderValue,
    pub content_length: HeaderValue,
    pub etag_str: String,
}

impl CompiledOpenApiCache {
    pub fn from_config(cfg: &OpenApiCacheConfig) -> Option<Self> {
        if cfg.schema_path.is_empty() {
            return None;
        }
        let body = if cfg.body.trim_start().starts_with('{') {
            Bytes::copy_from_slice(cfg.body.as_bytes())
        } else {
            base64::engine::general_purpose::STANDARD
                .decode(cfg.body.as_bytes())
                .map(Bytes::from)
                .unwrap_or_else(|_| Bytes::copy_from_slice(cfg.body.as_bytes()))
        };
        let etag = HeaderValue::from_str(&cfg.etag).ok()?;
        let ct_raw = if cfg.content_type.is_empty() {
            "application/vnd.oai.openapi+json"
        } else {
            cfg.content_type.as_str()
        };
        let content_type = HeaderValue::from_str(ct_raw).ok()?;
        let content_length = HeaderValue::from_str(&body.len().to_string()).ok()?;
        Some(Self {
            schema_path: cfg.schema_path.clone(),
            body,
            etag,
            content_type,
            content_length,
            etag_str: cfg.etag.clone(),
        })
    }
}

/// Startup-configured WebSocket mount handled directly in Rust via `PubSubBroker`.
#[derive(Debug, Clone)]
pub struct WsMount {
    pub path_prefix: String,
    pub topic: Option<String>,
    pub allowed_origins: Vec<String>,
    pub supported_subprotocols: Vec<String>,
    pub config: WsConfig,
}

impl WsMount {
    /// Construct a `WsMount` for `path_prefix` using default `WsConfig`.
    pub fn new(path_prefix: impl Into<String>) -> Self {
        let raw = path_prefix.into();
        let trimmed = raw.trim_matches('/');
        let path_prefix = if trimmed.is_empty() {
            "/".to_string()
        } else {
            format!("/{trimmed}")
        };
        Self {
            path_prefix,
            topic: None,
            allowed_origins: Vec::new(),
            supported_subprotocols: Vec::new(),
            config: WsConfig::default(),
        }
    }

    /// Resolve the pub/sub topic name if `req_path` matches this mount.
    pub fn match_topic<'a>(&'a self, req_path: &'a str) -> Option<&'a str> {
        if self.path_prefix == "/" {
            let trimmed = req_path.trim_start_matches('/');
            if let Some(ref topic) = self.topic {
                return Some(topic.as_str());
            }
            return (!trimmed.is_empty()).then_some(trimmed);
        }
        if req_path == self.path_prefix {
            if let Some(ref topic) = self.topic {
                return Some(topic.as_str());
            }
            let fallback = self.path_prefix.trim_start_matches('/');
            return (!fallback.is_empty()).then_some(fallback);
        }
        let rest = req_path.strip_prefix(self.path_prefix.as_str())?;
        let topic = rest.strip_prefix('/')?;
        if topic.is_empty() {
            return None;
        }
        Some(self.topic.as_deref().unwrap_or(topic))
    }
}

/// Ingress metadata attached to `Request<StreamingBody>::extensions()` for mounted streaming services.
#[derive(Debug, Clone)]
pub struct StreamingRequestContext {
    pub peer_addr: SocketAddr,
    pub secure: bool,
    pub peer_identity: Option<Arc<ClientIdentity>>,
    pub trace_context: Option<W3cTraceContext>,
    pub grpc_timeout: Option<Duration>,
}

/// Rust-level streaming HTTP/2 and gRPC service mounted directly on [`ServerState`].
pub trait StreamingService: Send + Sync {
    fn call(
        &self,
        req: Request<StreamingBody>,
    ) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>>;
}

/// Segment-boundary path prefix mount for a [`StreamingService`].
pub struct StreamingServiceMount {
    pub path_prefix: String,
    pub service: Arc<dyn StreamingService>,
}

impl StreamingServiceMount {
    /// Construct a normalized streaming mount for `path_prefix`.
    pub fn new(path_prefix: impl Into<String>, service: Arc<dyn StreamingService>) -> Self {
        let raw = path_prefix.into();
        let collapsed = vertebra_core::router::collapse_repeated_slashes(&raw);
        let trimmed = collapsed.trim_matches('/');
        let path_prefix = if trimmed.is_empty() {
            "/".to_string()
        } else {
            format!("/{trimmed}")
        };
        Self {
            path_prefix,
            service,
        }
    }

    /// Return `true` when normalized `req_path` matches this mount on a segment boundary.
    #[inline]
    pub fn matches_path(&self, req_path: &str) -> bool {
        if self.path_prefix == "/" {
            return true;
        }
        if req_path == self.path_prefix {
            return true;
        }
        req_path
            .strip_prefix(self.path_prefix.as_str())
            .is_some_and(|rest| rest.starts_with('/'))
    }
}

/// Shared state threaded through every request service call.
pub struct ServerState {
    pub router: Arc<Router>,
    pub dispatcher: Arc<Dispatcher>,
    pub config: Arc<ServerConfig>,
    pub collector_shards: Vec<tokio::sync::mpsc::Sender<PendingRequest>>,
    pub next_shard: AtomicUsize,
    pub hmr: Arc<HmrState>,
    pub health_endpoint: HealthEndpoint,
    pub cors: Option<CompiledCorsOffload>,
    pub compression: Option<CompressionOffloadConfig>,
    pub(crate) compiled_compression: Option<CompiledCompressionOffload>,
    pub proxy_headers: Option<CompiledProxyHeaders>,
    pub allowed_hosts: Option<CompiledAllowedHosts>,
    pub static_mounts: Vec<StaticAssetMount>,
    pub(crate) frontend_assets: Option<AssetManager>,
    pub(crate) frontend_dev_proxy: Option<DevAssetProxy>,
    pub openapi_cache: Option<CompiledOpenApiCache>,
    pub profile_endpoint: ProfileEndpoint,
    pub zpages_endpoint: ZPagesEndpoint,
    pub discovery_cache: Arc<WellKnownDiscoveryCache>,
    pub access_logger: Option<Arc<AccessLogger>>,
    pub sse_hub: Arc<SseHub>,
    pub pubsub_broker: Arc<PubSubBroker>,
    pub ws_registry: Arc<WsConnectionRegistry>,
    pub ws_config: WsConfig,
    pub ws_allowed_origins: Vec<String>,
    pub ws_supported_subprotocols: Vec<String>,
    pub ws_mounts: Vec<WsMount>,
    /// Authorized realtime mounts and their grant store (`None` without a realtime mount).
    pub realtime: Option<Arc<RealtimeIngress>>,
    /// Optional Rust inbound Bearer JWKS token verifier (`None` when disabled).
    pub jwks: Option<Arc<JwksVerifier>>,
    /// Bound UDP port of the active HTTP/3 QUIC listener (`None` when inactive).
    pub http3_port: Option<u16>,
    /// Optional `Server` response header cached from `ServerConfig`.
    pub server_header: Option<http::HeaderValue>,
    /// Optional pre-built [`TlsAcceptor`] overriding `ServerConfig.tls` construction.
    #[cfg(feature = "tls")]
    pub tls_acceptor: Option<TlsAcceptor>,
    /// Rust-level streaming HTTP/2 and gRPC services sorted longest-prefix-first.
    pub streaming_services: Vec<StreamingServiceMount>,
}

impl ServerState {
    /// Construct a `ServerState` caching health and configured Rust middleware offloads.
    pub fn new(
        router: Arc<Router>,
        dispatcher: Arc<Dispatcher>,
        config: Arc<ServerConfig>,
        collector_shards: Vec<tokio::sync::mpsc::Sender<PendingRequest>>,
    ) -> Self {
        let cors = config.cors.clone().map(CorsOffloadConfigExt::into_compiled);
        let compression = config.compression.clone();
        let compiled_compression = compression.clone().map(CompressionOffloadConfig::compile);
        let proxy_headers = config
            .proxy_headers
            .as_ref()
            .map(|cfg| CompiledProxyHeaders::from_config(cfg, &config.trusted_proxies));
        let allowed_hosts = config
            .allowed_hosts
            .as_ref()
            .map(CompiledAllowedHosts::compile);
        let static_mounts = config
            .static_mounts
            .iter()
            .map(|mount| StaticAssetMount::from_config(mount, config.dev_mode))
            .collect();
        let frontend_assets = config
            .frontend_asset_dir
            .as_deref()
            .filter(|directory| {
                config.cross_origin_isolation.enabled() && std::path::Path::new(directory).is_dir()
            })
            .map(|directory| {
                let directory_mode = if config.dev_mode {
                    AssetDirectoryMode::Live
                } else {
                    AssetDirectoryMode::Indexed
                };
                AssetManager::with_config(
                    Some(directory),
                    None,
                    StaticAssetServeConfig {
                        directory_mode,
                        ..StaticAssetServeConfig::default()
                    },
                )
            });
        let frontend_dev_proxy = config
            .frontend_dev_proxy
            .filter(|address| {
                config.dev_mode
                    && config.cross_origin_isolation.enabled()
                    && address.ip().is_loopback()
                    && address.port() != 0
            })
            .map(DevAssetProxy::new);
        let openapi_cache = config
            .openapi_cache
            .as_ref()
            .and_then(CompiledOpenApiCache::from_config);
        let profile_endpoint = ProfileEndpoint::new(config.profile.clone());
        let zpages_endpoint =
            ZPagesEndpoint::new(config.zpages.clone(), config.bind.ip().is_loopback());
        let discovery_cache = Arc::new(WellKnownDiscoveryCache::new());
        for document in &config.discovery {
            if let Err(error) =
                discovery_cache.register_document(DiscoveryDocument::from(document.clone()))
            {
                warn!(path = %document.path, ?error, "skipping rejected discovery document");
            }
        }
        let access_logger = if let Some(ref rl) = config.request_logging
            && rl.enabled
        {
            let fmt = match rl.format.as_deref().map(str::trim) {
                Some(raw) if raw.eq_ignore_ascii_case("json") => AccessLogFormat::Json,
                Some(raw) if raw.eq_ignore_ascii_case("text") => AccessLogFormat::Text,
                Some(raw) if raw.eq_ignore_ascii_case("common") => AccessLogFormat::Common,
                Some(raw) if raw.eq_ignore_ascii_case("combined") => AccessLogFormat::Combined,
                Some(raw)
                    if raw.eq_ignore_ascii_case("tty") || raw.eq_ignore_ascii_case("pretty") =>
                {
                    AccessLogFormat::Tty { color: false }
                }
                Some(raw) if !raw.is_empty() => AccessLogFormat::Custom(raw.to_string()),
                _ => config.access_log.clone().unwrap_or(AccessLogFormat::Json),
            };
            Some(Arc::new(AccessLogger::with_request_logging(
                fmt,
                rl.clone(),
            )))
        } else {
            config
                .access_log
                .clone()
                .map(|fmt| Arc::new(AccessLogger::new(fmt)))
        };
        let sse_hub = Arc::new(SseHub::with_config(SseHubConfig::default()));
        dispatcher.bind_sse_hub(Arc::clone(&sse_hub));
        sse_hub.spawn_sweeper();
        let pubsub_broker = Arc::new(PubSubBroker::new(0, 256, Some(Arc::clone(&sse_hub)), None));
        if matches!(
            dispatcher.backend(),
            crate::dispatcher::DispatchBackend::Bridge(_)
        ) && let Some(bridge) = vertebra_core::bridge::BatchBridge::get()
        {
            sse_hub.set_detach_sink(Arc::new(|_channel, topic| {
                if let Some(bridge) = vertebra_core::bridge::BatchBridge::get() {
                    bridge.push_sse_detached(topic);
                }
                true
            }));
            let broker_weak = Arc::downgrade(&pubsub_broker);
            bridge.set_pubsub_sink(Arc::new(move |topic, payload, idempotency_key| {
                broker_weak
                    .upgrade()
                    .and_then(|broker| {
                        broker.pubsub_publish(
                            topic,
                            Bytes::copy_from_slice(payload),
                            idempotency_key,
                        )
                    })
                    .unwrap_or(0)
            }));
            let cache_weak = Arc::downgrade(&discovery_cache);
            bridge.set_discovery_event_sink(Arc::new(move |event| {
                cache_weak
                    .upgrade()
                    .is_some_and(|cache| cache.apply_event(event))
            }));
        }
        let ws_registry = Arc::new(WsConnectionRegistry::new());
        let ws_config = config.ws_config.clone();
        let ws_allowed_origins = config.ws_allowed_origins.clone();
        let ws_supported_subprotocols = config.ws_supported_subprotocols.clone();
        let mut ws_mounts: Vec<WsMount> = config
            .ws_mounts
            .iter()
            .map(|mount| {
                mount.into_ws_mount(
                    &config.ws_config,
                    &config.ws_allowed_origins,
                    &config.ws_supported_subprotocols,
                )
            })
            .collect();
        ws_mounts.sort_by_key(|mount| std::cmp::Reverse(mount.path_prefix.len()));
        let jwks = config
            .jwks
            .as_ref()
            .filter(|cfg| cfg.is_configured())
            .map(|cfg| Arc::new(JwksVerifier::from_config_or_fail_closed(cfg.clone())));
        let server_header = config.server_header.clone();

        Self {
            router,
            dispatcher,
            config,
            collector_shards,
            next_shard: AtomicUsize::new(0),
            hmr: Arc::new(HmrState::default()),
            health_endpoint: HealthEndpoint::default(),
            cors,
            compression,
            compiled_compression,
            proxy_headers,
            allowed_hosts,
            static_mounts,
            frontend_assets,
            frontend_dev_proxy,
            openapi_cache,
            profile_endpoint,
            zpages_endpoint,
            discovery_cache,
            access_logger,
            sse_hub,
            pubsub_broker,
            ws_registry,
            ws_config,
            ws_allowed_origins,
            ws_supported_subprotocols,
            ws_mounts,
            realtime: None,
            jwks,
            http3_port: None,
            server_header,
            #[cfg(feature = "tls")]
            tls_acceptor: None,
            streaming_services: Vec::new(),
        }
    }

    /// Mount a Rust-level [`StreamingService`] at `path_prefix` (longest-prefix-first segment match).
    pub fn with_streaming_service(
        mut self,
        path_prefix: impl Into<String>,
        service: Arc<dyn StreamingService>,
    ) -> Self {
        self.streaming_services
            .push(StreamingServiceMount::new(path_prefix, service));
        self.streaming_services
            .sort_by_key(|mount| std::cmp::Reverse(mount.path_prefix.len()));
        self
    }

    /// Resolve the longest-prefix [`StreamingService`] matching normalized `req_path`.
    #[inline]
    pub fn match_streaming_service(&self, req_path: &str) -> Option<Arc<dyn StreamingService>> {
        self.streaming_services
            .iter()
            .find(|mount| mount.matches_path(req_path))
            .map(|mount| Arc::clone(&mount.service))
    }

    /// Use a pre-built [`TlsAcceptor`] instead of constructing one from `ServerConfig.tls`.
    #[cfg(feature = "tls")]
    pub fn with_tls_acceptor(mut self, acceptor: TlsAcceptor) -> Self {
        self.tls_acceptor = Some(acceptor);
        self
    }

    /// Serve authorized realtime upgrades for the mounts in `realtime`.
    pub fn with_realtime(mut self, realtime: Arc<RealtimeIngress>) -> Self {
        self.realtime = Some(realtime);
        self
    }

    /// Configure allowed `Origin` values for `/__vertebra/ws/{topic}`.
    pub fn with_ws_allowed_origins(mut self, origins: Vec<String>) -> Self {
        self.ws_allowed_origins = origins;
        self
    }

    /// Configure supported `Sec-WebSocket-Protocol` values for `/__vertebra/ws/{topic}`.
    pub fn with_ws_supported_subprotocols(mut self, subprotocols: Vec<String>) -> Self {
        self.ws_supported_subprotocols = subprotocols;
        self
    }

    /// Add a custom WebSocket mount entry handled directly in Rust.
    pub fn with_ws_mount(mut self, mount: WsMount) -> Self {
        self.ws_mounts.push(mount);
        self
    }

    /// Publish an event to `topic` on this server's `PubSubBroker`.
    pub fn pubsub_publish(
        &self,
        topic: &str,
        payload: Bytes,
        idempotency_key: Option<&str>,
    ) -> Option<u64> {
        self.pubsub_broker
            .pubsub_publish(topic, payload, idempotency_key)
    }

    /// Select a collector shard index once per accepted connection.
    #[inline]
    pub fn next_collector_shard(&self) -> usize {
        let len = self.collector_shards.len();
        if len <= 1 {
            0
        } else {
            self.next_shard.fetch_add(1, Ordering::Relaxed) % len
        }
    }

    /// Get a collector shard sender (round-robin).
    #[inline]
    pub fn get_collector(&self) -> &tokio::sync::mpsc::Sender<PendingRequest> {
        let len = self.collector_shards.len();
        if len == 1 {
            return &self.collector_shards[0];
        }
        let idx = self.next_shard.fetch_add(1, Ordering::Relaxed) % len;
        &self.collector_shards[idx]
    }
}

trait CorsOffloadConfigExt {
    fn into_compiled(self) -> CompiledCorsOffload;
}

impl CorsOffloadConfigExt for crate::cors::CorsOffloadConfig {
    fn into_compiled(self) -> CompiledCorsOffload {
        self.compile()
    }
}

/// Bind a non-blocking `TcpListener` with `SO_REUSEADDR`, optional `SO_REUSEPORT`,
/// `TCP_NODELAY`, and a listen backlog of `2048`.
pub fn bind_listener(addr: SocketAddr, reuse_port: bool) -> io::Result<TcpListener> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    #[cfg(unix)]
    if reuse_port {
        socket.set_reuseport(true)?;
    }
    #[cfg(not(unix))]
    let _ = reuse_port;
    let _ = socket.set_nodelay(true);
    socket.bind(addr)?;
    socket.listen(2048)
}

/// Bind a non-blocking `std::net::UdpSocket` with `SO_REUSEADDR` and optional Unix `SO_REUSEPORT`.
pub fn bind_udp_listener(addr: SocketAddr, reuse_port: bool) -> io::Result<std::net::UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    if reuse_port {
        socket.set_reuse_port(true)?;
    }
    #[cfg(not(unix))]
    let _ = reuse_port;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

/// Run the HTTP server using a pre-constructed [`ServerState`] until `shutdown` resolves.
pub async fn run_with_collector_state(
    state: ServerState,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_with_collector_state_and_abort(state, shutdown, std::future::pending()).await
}

/// Run the HTTP server using a pre-constructed [`ServerState`] with both graceful `shutdown`
/// (entering the optional lame-duck readiness window) and `fast_abort` (skipping any remaining
/// lame-duck window immediately).
pub async fn run_with_collector_state_and_abort(
    state: ServerState,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    fast_abort: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = bind_listener(state.config.bind, state.config.reuse_port)?;
    run_with_listener_state_and_abort(listener, state, shutdown, fast_abort).await
}

/// Run the HTTP server on a pre-bound `TcpListener` until the shutdown signal resolves.
pub async fn run_with_listener(
    listener: TcpListener,
    config: Arc<ServerConfig>,
    router: Arc<Router>,
    dispatcher: Arc<Dispatcher>,
    collector_shards: Vec<tokio::sync::mpsc::Sender<PendingRequest>>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let state = ServerState::new(router, dispatcher, config, collector_shards);
    run_with_listener_state(listener, state, shutdown).await
}

/// Run the HTTP server on a pre-bound `TcpListener` and pre-constructed [`ServerState`].
pub async fn run_with_listener_state(
    listener: TcpListener,
    state: ServerState,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_with_listener_state_and_abort(listener, state, shutdown, std::future::pending()).await
}

/// Run the HTTP server on a pre-bound `TcpListener` and pre-constructed [`ServerState`] with
/// separate graceful `shutdown` (entering the configured lame-duck readiness drain window) and
/// `fast_abort` (terminating the lame-duck window immediately and transitioning to `ShuttingDown`).
pub async fn run_with_listener_state_and_abort(
    listener: TcpListener,
    mut state: ServerState,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    fast_abort: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let config = Arc::clone(&state.config);
    config.validate_http3()?;

    let bound_addr = listener.local_addr().unwrap_or(config.bind);
    info!(addr = %bound_addr, reuse_port = config.reuse_port, "vertebra-http listening");

    #[cfg(feature = "tls")]
    let tls_acceptor: Option<TlsAcceptor> = match state.tls_acceptor.clone() {
        Some(acceptor) => Some(acceptor),
        None => config
            .tls
            .as_ref()
            .map(TlsAcceptor::from_config)
            .transpose()?,
    };

    #[cfg(not(feature = "tls"))]
    let tls_acceptor: Option<()> = None;

    let _ = &tls_acceptor; // suppress unused warning in non-tls builds

    #[cfg(feature = "http3")]
    let (h3_endpoint_setup, quic_port) = if config.enable_http3() {
        let tls_acc = tls_acceptor
            .as_ref()
            .ok_or("HTTP/3 requires TLS configuration")?;
        let rustls_cfg = (*tls_acc.rustls_config()).clone();
        let quic_idle = (!config.keepalive_timeout.is_zero()).then_some(config.keepalive_timeout);
        let quic_cfg = crate::http3::build_quic_server_config_with_idle_timeout(
            rustls_cfg,
            &config.http3,
            quic_idle,
        )?;
        let udp_addr = SocketAddr::new(bound_addr.ip(), bound_addr.port());
        let udp_socket = bind_udp_listener(udp_addr, config.reuse_port)?;
        let endpoint = quinn::Endpoint::new(
            quinn::EndpointConfig::default(),
            Some(quic_cfg),
            udp_socket,
            Arc::new(quinn::TokioRuntime),
        )?;
        let quic_port = endpoint.local_addr()?.port();
        info!(udp_addr = %udp_addr, quic_port, "vertebra-http HTTP/3 QUIC listening");
        (Some((endpoint, quic_port)), Some(quic_port))
    } else {
        (None, None)
    };

    #[cfg(not(feature = "http3"))]
    let quic_port: Option<u16> = None;

    state.http3_port = quic_port;
    let state = Arc::new(state);
    let conn_semaphore =
        (config.max_connections > 0).then(|| Arc::new(Semaphore::new(config.max_connections)));

    #[cfg(feature = "http3")]
    let mut h3_handle = if let Some((endpoint, quic_port)) = h3_endpoint_setup {
        let (h3_shutdown_tx, h3_shutdown_rx) = tokio::sync::watch::channel(false);
        let h3_state = Arc::clone(&state);
        let h3_cfg = config.http3.clone();
        let embedded_topology = config.topology == crate::config::Topology::Embedded;
        let h3_dispatcher = Arc::clone(&state.dispatcher);
        let h3_handler = Arc::new(
            move |req: http::Request<Bytes>,
                  peer: SocketAddr,
                  peer_identity: Option<Arc<crate::tls::ClientIdentity>>| {
                let state = Arc::clone(&h3_state);
                async move {
                    match crate::response::handle_buffered_with_peer_identity(
                        req,
                        peer,
                        peer_identity,
                        state,
                    )
                    .await
                    {
                        Ok(resp) => resp,
                        Err(infallible) => match infallible {},
                    }
                }
            },
        );
        let h3_max_body_size = state.config.payload_limits.max_body_size;
        let h3_limits = crate::http3::H3RuntimeLimits {
            max_field_section_size: u64::from(config.h2_max_header_list_size.unwrap_or(65_536)),
            handshake_timeout: config.header_read_timeout,
            body_read_timeout: if config.header_read_timeout.is_zero() {
                crate::payload::DEFAULT_BODY_READ_TIMEOUT
            } else {
                config.header_read_timeout.saturating_mul(3)
            },
            conn_semaphore: conn_semaphore.clone(),
            ingress_state: Some(Arc::clone(&state)),
        };
        let join = tokio::spawn(crate::http3::serve_http3_with_state(
            endpoint,
            quic_port,
            h3_cfg,
            h3_max_body_size,
            h3_limits,
            h3_handler,
            h3_dispatcher,
            embedded_topology,
            h3_shutdown_rx,
        ));
        Some((h3_shutdown_tx, join))
    } else {
        None
    };

    let graceful = GracefulShutdown::new();
    let (h1_drain_tx, _) = watch::channel(());
    let mut conn_tasks = JoinSet::new();
    let mut accept_backoff = Duration::from_millis(5);
    let mut draining = false;
    let mut lame_duck_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;

    tokio::pin!(shutdown);
    tokio::pin!(fast_abort);

    'accept: loop {
        while conn_tasks.try_join_next().is_some() {}

        tokio::select! {
            accept = listener.accept() => {
                match accept {
                    Ok((stream, peer)) => {
                        accept_backoff = Duration::from_millis(5);
                        let permit = if let Some(ref sem) = conn_semaphore {
                            match Arc::clone(sem).try_acquire_owned() {
                                Ok(permit) => Some(permit),
                                Err(tokio::sync::TryAcquireError::NoPermits) => loop {
                                    tokio::select! {
                                        res = Arc::clone(sem).acquire_owned() => match res {
                                            Ok(permit) => break Some(permit),
                                            Err(_) => break 'accept,
                                        },
                                        Some(_) = conn_tasks.join_next(), if !conn_tasks.is_empty() => {}
                                        _ = &mut shutdown, if !draining => {
                                            state.health_endpoint.set_state(HealthState::Draining);
                                            draining = true;
                                            if config.lame_duck_duration.is_zero() {
                                                info!("shutdown signal received, stopping accept loop");
                                                break 'accept;
                                            }
                                            info!(
                                                lame_duck_ms = config.lame_duck_duration.as_millis() as u64,
                                                "shutdown signal received, entering lame-duck readiness drain window"
                                            );
                                            lame_duck_sleep = Some(Box::pin(tokio::time::sleep(config.lame_duck_duration)));
                                        }
                                        _ = &mut fast_abort => {
                                            if !draining {
                                                state.health_endpoint.set_state(HealthState::Draining);
                                            }
                                            info!("fast-abort signal received, ending accept loop immediately");
                                            break 'accept;
                                        }
                                        _ = async {
                                            if let Some(sleep) = lame_duck_sleep.as_mut() {
                                                sleep.as_mut().await;
                                            }
                                        }, if lame_duck_sleep.is_some() => {
                                            info!("lame-duck window elapsed, stopping accept loop");
                                            break 'accept;
                                        }
                                    }
                                },
                                Err(tokio::sync::TryAcquireError::Closed) => break 'accept,
                            }
                        } else {
                            None
                        };
                        let _ = stream.set_nodelay(true);
                        let state = Arc::clone(&state);
                        let watcher = graceful.watcher();
                        let h1_drain_rx = h1_drain_tx.subscribe();
                        #[cfg(feature = "tls")]
                        if let Some(ref tls_acc) = tls_acceptor {
                            let tls_acc = tls_acc.clone();
                            conn_tasks.spawn(async move {
                                let _permit = permit;
                                if let Err(e) = serve_tls(stream, peer, state, tls_acc, watcher, h1_drain_rx).await {
                                    debug!(peer = %peer, error = %e, "TLS connection error");
                                }
                            });
                            continue;
                        }
                        conn_tasks.spawn(async move {
                            let _permit = permit;
                            if let Err(e) = serve_plain(stream, peer, state, watcher, h1_drain_rx).await {
                                debug!(peer = %peer, error = %e, "HTTP connection error");
                            }
                        });
                    }
                    Err(e) => {
                        error!(
                            error = %e,
                            backoff_ms = accept_backoff.as_millis() as u64,
                            "accept failed"
                        );
                        let backoff_sleep = tokio::time::sleep(accept_backoff);
                        tokio::pin!(backoff_sleep);
                        loop {
                            tokio::select! {
                                _ = &mut backoff_sleep => break,
                                _ = &mut shutdown, if !draining => {
                                    state.health_endpoint.set_state(HealthState::Draining);
                                    draining = true;
                                    if config.lame_duck_duration.is_zero() {
                                        info!("shutdown signal received during accept backoff, stopping accept loop");
                                        break 'accept;
                                    }
                                    info!(
                                        lame_duck_ms = config.lame_duck_duration.as_millis() as u64,
                                        "shutdown signal received during accept backoff, entering lame-duck readiness drain window"
                                    );
                                    lame_duck_sleep = Some(Box::pin(tokio::time::sleep(config.lame_duck_duration)));
                                }
                                _ = &mut fast_abort => {
                                    if !draining {
                                        state.health_endpoint.set_state(HealthState::Draining);
                                    }
                                    info!("fast-abort signal received during accept backoff, stopping accept loop");
                                    break 'accept;
                                }
                                _ = async {
                                    if let Some(sleep) = lame_duck_sleep.as_mut() {
                                        sleep.as_mut().await;
                                    }
                                }, if lame_duck_sleep.is_some() => {
                                    info!("lame-duck window elapsed during accept backoff, stopping accept loop");
                                    break 'accept;
                                }
                            }
                        }
                        accept_backoff = accept_backoff
                            .saturating_mul(2)
                            .min(Duration::from_millis(100));
                    }
                }
            }
            Some(_) = conn_tasks.join_next(), if !conn_tasks.is_empty() => {}
            _ = &mut shutdown, if !draining => {
                state.health_endpoint.set_state(HealthState::Draining);
                draining = true;
                if config.lame_duck_duration.is_zero() {
                    info!("shutdown signal received, stopping accept loop");
                    break 'accept;
                }
                info!(
                    lame_duck_ms = config.lame_duck_duration.as_millis() as u64,
                    "shutdown signal received, entering lame-duck readiness drain window"
                );
                lame_duck_sleep = Some(Box::pin(tokio::time::sleep(config.lame_duck_duration)));
            }
            _ = &mut fast_abort => {
                if !draining {
                    state.health_endpoint.set_state(HealthState::Draining);
                }
                info!("fast-abort signal received, stopping accept loop immediately");
                break 'accept;
            }
            _ = async {
                if let Some(sleep) = lame_duck_sleep.as_mut() {
                    sleep.as_mut().await;
                }
            }, if lame_duck_sleep.is_some() => {
                info!("lame-duck window elapsed, stopping accept loop");
                break 'accept;
            }
        }
    }

    state.health_endpoint.set_state(HealthState::ShuttingDown);
    drop(listener);

    let drain_fut = async {
        tokio::join!(graceful.shutdown(), async {
            let _ = h1_drain_tx.send(());
            h1_drain_tx.closed().await;
        });
    };
    if tokio::time::timeout(config.drain_timeout, drain_fut)
        .await
        .is_err()
    {
        warn!(
            drain_timeout_ms = config.drain_timeout.as_millis() as u64,
            "graceful connection drain timed out, aborting stalled connections"
        );
        conn_tasks.shutdown().await;
    }

    state.sse_hub.close_all();
    state
        .ws_registry
        .close_all(1001, "Server shutting down")
        .await;

    #[cfg(feature = "http3")]
    if let Some((h3_shutdown_tx, join)) = h3_handle.take() {
        let _ = h3_shutdown_tx.send(true);
        match join.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                error!(error = %e, "HTTP/3 endpoint shutdown error");
                return Err(Box::new(e));
            }
            Err(join_err) => {
                error!(error = %join_err, "HTTP/3 endpoint task panicked during shutdown");
                return Err(Box::new(io::Error::other(format!(
                    "HTTP/3 endpoint task failed: {join_err}"
                ))));
            }
        }
    }

    if let Some(ref logger) = state.access_logger {
        let logger = Arc::clone(logger);
        let _ = tokio::task::spawn_blocking(move || logger.flush(Duration::from_secs(2))).await;
    }

    Ok(())
}

struct IdleTimeoutStream<S> {
    inner: S,
    timeout: Duration,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    activity: bool,
}

impl<S> IdleTimeoutStream<S> {
    fn new(inner: S, timeout: Duration) -> Self {
        let deadline = (!timeout.is_zero()).then(|| Box::pin(tokio::time::sleep(timeout)));
        Self {
            inner,
            timeout,
            deadline,
            activity: false,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for IdleTimeoutStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if buf.filled().len() > before {
                    self.activity = true;
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => {
                let this = &mut *self;
                if let Some(ref mut sleep) = this.deadline
                    && sleep.as_mut().poll(cx).is_ready()
                {
                    if this.activity {
                        this.activity = false;
                        sleep
                            .as_mut()
                            .reset(tokio::time::Instant::now() + this.timeout);
                        if sleep.as_mut().poll(cx).is_ready() {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "HTTP/1 connection idle timeout",
                            )));
                        }
                    } else {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "HTTP/1 connection idle timeout",
                        )));
                    }
                }
                Poll::Pending
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for IdleTimeoutStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.activity |= matches!(written, Poll::Ready(Ok(n)) if n > 0);
        written
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.activity |= matches!(written, Poll::Ready(Ok(n)) if n > 0);
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

async fn drive_h1_upgradeable<I, S, B>(
    conn: http1::UpgradeableConnection<I, S>,
    mut shutdown_rx: watch::Receiver<()>,
) -> hyper::Result<()>
where
    S: hyper::service::HttpService<Incoming, ResBody = B>,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
    B: hyper::body::Body + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    tokio::pin!(conn);
    tokio::select! {
        res = &mut conn => res,
        _ = shutdown_rx.changed() => {
            conn.as_mut().graceful_shutdown();
            conn.await
        }
    }
}

fn build_http1_builder(config: &ServerConfig) -> http1::Builder {
    let mut h1 = http1::Builder::new();
    h1.keep_alive(true)
        .half_close(false)
        .pipeline_flush(config.h1_pipeline_flush)
        .max_buf_size(65_536)
        .timer(TokioTimer::new())
        .header_read_timeout(config.header_read_timeout);
    h1
}

fn build_http2_builder(config: &ServerConfig) -> http2::Builder<TokioExecutor> {
    let mut h2 = http2::Builder::new(TokioExecutor::new());
    h2.timer(TokioTimer::new())
        .enable_connect_protocol()
        .adaptive_window(config.h2_adaptive_window)
        .initial_stream_window_size(config.h2_initial_stream_window_size)
        .initial_connection_window_size(config.h2_initial_connection_window_size);
    if let Some(max_streams) = config.h2_max_concurrent_streams {
        h2.max_concurrent_streams(max_streams);
    }
    if let Some(max_header_list_size) = config.h2_max_header_list_size {
        h2.max_header_list_size(max_header_list_size);
    }
    if let Some(interval_ms) = config.h2_keep_alive_interval_ms
        && interval_ms > 0
    {
        h2.keep_alive_interval(Some(Duration::from_millis(interval_ms)))
            .keep_alive_timeout(config.keepalive_timeout);
    }
    h2
}

async fn serve_plain(
    stream: TcpStream,
    peer: SocketAddr,
    state: Arc<ServerState>,
    watcher: Watcher,
    h1_drain_rx: watch::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    debug!(peer = %peer, "plain TCP connection");
    let collector_shard = state.next_collector_shard();

    if !state.config.enable_h2c_prior_knowledge {
        drop(watcher);
        let io = TokioIo::new(IdleTimeoutStream::new(
            stream,
            state.config.keepalive_timeout,
        ));
        let conn = build_http1_builder(&state.config)
            .serve_connection(
                io,
                service_fn(move |req: Request<Incoming>| {
                    let state = Arc::clone(&state);
                    async move { handle_with_peer_shard(req, peer, collector_shard, state).await }
                }),
            )
            .with_upgrades();
        drive_h1_upgradeable(conn, h1_drain_rx).await?;
        return Ok(());
    }

    let proto = tokio::time::timeout(
        state.config.header_read_timeout,
        detect_cleartext_protocol(&stream),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "cleartext protocol peek timeout"))??;

    let io = TokioIo::new(IdleTimeoutStream::new(
        stream,
        state.config.keepalive_timeout,
    ));
    match proto {
        CleartextProtocol::H2cPriorKnowledge => {
            drop(h1_drain_rx);
            let conn = build_http2_builder(&state.config).serve_connection(
                io,
                service_fn(move |req: Request<Incoming>| {
                    let state = Arc::clone(&state);
                    async move { handle_with_peer_shard(req, peer, collector_shard, state).await }
                }),
            );
            watcher.watch(conn).await?;
        }
        CleartextProtocol::Http1 => {
            drop(watcher);
            let conn =
                build_http1_builder(&state.config)
                    .serve_connection(
                        io,
                        service_fn(move |req: Request<Incoming>| {
                            let state = Arc::clone(&state);
                            async move {
                                handle_with_peer_shard(req, peer, collector_shard, state).await
                            }
                        }),
                    )
                    .with_upgrades();
            drive_h1_upgradeable(conn, h1_drain_rx).await?;
        }
    }
    Ok(())
}

#[cfg(feature = "tls")]
async fn serve_tls(
    stream: TcpStream,
    peer: SocketAddr,
    state: Arc<ServerState>,
    acceptor: TlsAcceptor,
    watcher: Watcher,
    h1_drain_rx: watch::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    debug!(peer = %peer, "TLS connection");
    let collector_shard = state.next_collector_shard();
    let tls_stream =
        tokio::time::timeout(state.config.header_read_timeout, acceptor.accept(stream))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timeout"))??;
    let is_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
    let peer_identity = TlsAcceptor::peer_identity(&tls_stream).map(Arc::new);
    let io = TokioIo::new(IdleTimeoutStream::new(
        tls_stream,
        state.config.keepalive_timeout,
    ));

    if is_h2 {
        drop(h1_drain_rx);
        let conn = build_http2_builder(&state.config).serve_connection(
            io,
            service_fn(move |req: Request<Incoming>| {
                let state = Arc::clone(&state);
                let peer_identity = peer_identity.clone();
                async move {
                    handle_tls_with_peer_shard(req, peer, collector_shard, peer_identity, state)
                        .await
                }
            }),
        );
        watcher.watch(conn).await?;
    } else {
        drop(watcher);
        let conn = build_http1_builder(&state.config)
            .serve_connection(
                io,
                service_fn(move |req: Request<Incoming>| {
                    let state = Arc::clone(&state);
                    let peer_identity = peer_identity.clone();
                    async move {
                        handle_tls_with_peer_shard(req, peer, collector_shard, peer_identity, state)
                            .await
                    }
                }),
            )
            .with_upgrades();
        drive_h1_upgradeable(conn, h1_drain_rx).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn vectored_writes_record_only_actual_activity() {
        let (mut peer, stream) = tokio::io::duplex(64);
        let mut writer = IdleTimeoutStream::new(stream, Duration::ZERO);
        assert!(writer.is_write_vectored());
        assert_eq!(writer.write_vectored(&[]).await.unwrap(), 0);
        assert!(!writer.activity);
        let buffers = [io::IoSlice::new(b"ab"), io::IoSlice::new(b"cd")];
        assert_eq!(writer.write_vectored(&buffers).await.unwrap(), 4);
        assert!(writer.activity);
        let mut bytes = [0u8; 4];
        peer.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"abcd");
    }

    #[tokio::test(start_paused = true)]
    async fn idle_timeout_stream_extends_on_activity_and_times_out_when_idle() {
        let (mut client, server) = tokio::io::duplex(64);
        let mut wrapped = IdleTimeoutStream::new(server, Duration::from_secs(5));

        client.write_all(b"ping").await.expect("write ping");
        let mut buf = [0u8; 4];
        wrapped.read_exact(&mut buf).await.expect("read ping");
        assert_eq!(&buf, b"ping");

        tokio::time::advance(Duration::from_secs(6)).await;
        let read_fut = wrapped.read(&mut buf);
        tokio::pin!(read_fut);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut read_fut)
                .await
                .is_err(),
            "first timer tick after activity must reset instead of timing out"
        );

        let err = read_fut
            .await
            .expect_err("second idle period with no activity must time out");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_timeout_stream_extends_on_write_activity() {
        let (mut client, server) = tokio::io::duplex(64);
        let mut wrapped = IdleTimeoutStream::new(server, Duration::from_secs(5));

        wrapped.write_all(b"pong").await.expect("write pong");
        let mut client_buf = [0u8; 4];
        client
            .read_exact(&mut client_buf)
            .await
            .expect("client read pong");
        assert_eq!(&client_buf, b"pong");

        tokio::time::advance(Duration::from_secs(6)).await;
        let mut server_buf = [0u8; 4];
        let read_fut = wrapped.read(&mut server_buf);
        tokio::pin!(read_fut);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut read_fut)
                .await
                .is_err(),
            "write activity must extend the idle deadline"
        );
        let err = read_fut
            .await
            .expect_err("subsequent idle window with no activity must time out");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_timeout_stream_zero_timeout_never_times_out() {
        let (_client, server) = tokio::io::duplex(64);
        let mut wrapped = IdleTimeoutStream::new(server, Duration::ZERO);
        let mut buf = [0u8; 4];
        assert!(
            tokio::time::timeout(Duration::from_secs(30), wrapped.read(&mut buf))
                .await
                .is_err(),
            "zero idle timeout must disable idle deadline"
        );
    }

    #[test]
    fn collector_shard_selection_pins_and_round_robins() {
        let (tx0, _rx0) = mpsc::channel(4);
        let (tx1, _rx1) = mpsc::channel(4);
        let (tx2, _rx2) = mpsc::channel(4);
        let state = ServerState::new(
            Arc::new(Router::from_table(crate::routing::RouteTable::new()).unwrap()),
            Arc::new(Dispatcher::new_direct(4).0),
            Arc::new(ServerConfig::default()),
            vec![tx0, tx1, tx2],
        );

        let s0 = state.next_collector_shard();
        let s1 = state.next_collector_shard();
        let s2 = state.next_collector_shard();
        let s3 = state.next_collector_shard();
        assert_eq!([s0, s1, s2, s3], [0, 1, 2, 0]);
        assert!(
            state.collector_shards[1 % state.collector_shards.len()]
                .same_channel(&state.collector_shards[4 % state.collector_shards.len()])
        );
    }

    #[test]
    fn static_asset_mount_excludes_normalized_segment_prefixes() {
        let cfg = StaticMountConfig {
            path_prefix: "/".to_string(),
            html_mode: true,
            exclude_prefixes: vec![
                "  ".to_string(),
                "".to_string(),
                "/api/".to_string(),
                " admin ".to_string(),
            ],
            ..StaticMountConfig::default()
        };
        let mount = StaticAssetMount::from_config(&cfg, false);
        assert!(mount.html_mode);
        assert_eq!(mount.exclude_prefixes, vec!["/api", "/admin"]);

        for excluded in ["/api", "/api/", "/api/v1", "/admin", "/admin/users"] {
            assert!(mount.is_excluded(excluded), "{excluded}");
            assert_eq!(mount.match_relative_path(excluded), None, "{excluded}");
        }
        for allowed in [
            "/",
            "/apiv2",
            "/apiv2/dashboard",
            "/api-docs",
            "/administrator",
        ] {
            assert!(!mount.is_excluded(allowed), "{allowed}");
            assert_eq!(
                mount.match_relative_path(allowed),
                Some(allowed),
                "{allowed}"
            );
        }

        let root_excluded = StaticAssetMount::from_config(
            &StaticMountConfig {
                path_prefix: "/".to_string(),
                exclude_prefixes: vec![" / ".to_string()],
                ..StaticMountConfig::default()
            },
            false,
        );
        assert_eq!(root_excluded.exclude_prefixes, vec!["/"]);
        assert_eq!(root_excluded.match_relative_path("/"), None);
        assert_eq!(root_excluded.match_relative_path("/anything"), None);
    }
}
