//! HTTP/3 over QUIC endpoint (`quinn 0.11.12`, `h3 0.0.8`, `h3-quinn 0.0.10`) and
//! `Alt-Svc` header advertisement.

#[cfg(feature = "http3")]
use std::convert::Infallible;
#[cfg(feature = "http3")]
use std::future::Future;
#[cfg(feature = "http3")]
use std::net::SocketAddr;
#[cfg(feature = "http3")]
use std::sync::Arc;
#[cfg(feature = "http3")]
use std::sync::atomic::Ordering;
#[cfg(feature = "http3")]
use std::time::Duration;

#[cfg(feature = "http3")]
use bytes::{Buf, BufMut, Bytes, BytesMut};
#[cfg(feature = "http3")]
use h3::ext::Protocol;
#[cfg(feature = "http3")]
use h3::proto::frame::Frame;
#[cfg(feature = "http3")]
use h3::quic::{
    Connection as H3QuicConnection, RecvStream as H3RecvStream, SendStream as H3SendStream,
    StreamId,
};
use http::{HeaderMap, HeaderValue};
#[cfg(feature = "http3")]
use http::{HeaderName, Method, Request, Response, StatusCode, header};
#[cfg(feature = "http3")]
use http_body_util::{BodyExt, Either, Full};
#[cfg(feature = "http3")]
use hyper::body::Body;
#[cfg(feature = "http3")]
use tokio::sync::{oneshot, watch};
#[cfg(feature = "http3")]
use tracing::{debug, warn};

#[cfg(feature = "http3")]
use crate::webtransport::{
    CloseCommand, WebTransportError, WebTransportRecvStream, WebTransportRegistry,
    WebTransportSendStream, WebTransportSession, WebTransportStream,
};
#[cfg(feature = "http3")]
use vertebra_core::bridge::{
    WebTransportBridgeError, WebTransportFuture, WebTransportRecvStreamHandle,
    WebTransportRecvStreamOps, WebTransportSendStreamHandle, WebTransportSendStreamOps,
    WebTransportSessionOps, WebTransportStreamHandle, WebTransportStreamOps,
};

#[cfg(feature = "http3")]
fn map_wt_error(err: WebTransportError) -> WebTransportBridgeError {
    match err {
        WebTransportError::SessionClosed(id) => WebTransportBridgeError::SessionClosed(id),
        WebTransportError::Stream(msg) => WebTransportBridgeError::Stream(msg),
        WebTransportError::Datagram(msg) => WebTransportBridgeError::Datagram(msg),
        WebTransportError::Protocol(msg) => WebTransportBridgeError::Protocol(msg),
    }
}

#[cfg(feature = "http3")]
impl WebTransportStreamOps for WebTransportStream {
    fn stream_id(&self) -> u64 {
        WebTransportStream::stream_id(self)
    }

    fn recv(
        self: Arc<Self>,
        max_bytes: usize,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportStream::recv(&self, max_bytes)
                .await
                .map_err(map_wt_error)
        })
    }

    fn send(
        self: Arc<Self>,
        data: Bytes,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportStream::send(&self, &data)
                .await
                .map_err(map_wt_error)
        })
    }

    fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportStream::finish(&self)
                .await
                .map_err(map_wt_error)
        })
    }
}

#[cfg(feature = "http3")]
impl WebTransportRecvStreamOps for WebTransportRecvStream {
    fn stream_id(&self) -> u64 {
        WebTransportRecvStream::stream_id(self)
    }

    fn recv(
        self: Arc<Self>,
        max_bytes: usize,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportRecvStream::recv(&self, max_bytes)
                .await
                .map_err(map_wt_error)
        })
    }

    fn stop_sending(
        self: Arc<Self>,
        error_code: u64,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportRecvStream::stop_sending(&self, error_code).await;
            Ok(())
        })
    }
}

#[cfg(feature = "http3")]
impl WebTransportSendStreamOps for WebTransportSendStream {
    fn stream_id(&self) -> u64 {
        WebTransportSendStream::stream_id(self)
    }

    fn send(
        self: Arc<Self>,
        data: Bytes,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSendStream::send(&self, &data)
                .await
                .map_err(map_wt_error)
        })
    }

    fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSendStream::finish(&self)
                .await
                .map_err(map_wt_error)
        })
    }

    fn reset(
        self: Arc<Self>,
        error_code: u64,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSendStream::reset(&self, error_code).await;
            Ok(())
        })
    }
}

#[cfg(feature = "http3")]
impl WebTransportSessionOps for WebTransportSession {
    fn session_id(&self) -> u64 {
        WebTransportSession::session_id(self)
    }

    fn path(&self) -> &str {
        WebTransportSession::path(self)
    }

    fn headers(&self) -> &[(Vec<u8>, Vec<u8>)] {
        WebTransportSession::headers(self)
    }

    fn accept_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSession::accept_bi(&self)
                .await
                .map(|s| Arc::new(s) as WebTransportStreamHandle)
                .map_err(map_wt_error)
        })
    }

    fn open_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSession::open_bi(&self)
                .await
                .map(|s| Arc::new(s) as WebTransportStreamHandle)
                .map_err(map_wt_error)
        })
    }

    fn accept_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportRecvStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSession::accept_uni(&self)
                .await
                .map(|s| Arc::new(s) as WebTransportRecvStreamHandle)
                .map_err(map_wt_error)
        })
    }

    fn open_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportSendStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSession::open_uni(&self)
                .await
                .map(|s| Arc::new(s) as WebTransportSendStreamHandle)
                .map_err(map_wt_error)
        })
    }

    fn recv_datagram(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSession::recv_datagram(&self)
                .await
                .map_err(map_wt_error)
        })
    }

    fn send_datagram(&self, data: &[u8]) -> Result<(), WebTransportBridgeError> {
        WebTransportSession::send_datagram(self, data).map_err(map_wt_error)
    }

    fn close(
        self: Arc<Self>,
        error_code: u32,
        reason: String,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            WebTransportSession::close(&self, error_code, &reason)
                .await
                .map_err(map_wt_error)
        })
    }
}

#[cfg(feature = "http3")]
enum WebTransportDispatch<W: ?Sized> {
    Embedded {
        is_ready: Arc<dyn Fn() -> bool + Send + Sync>,
        on_session: Arc<W>,
    },
    Shm {
        shm: Arc<crate::dispatcher::ShmDispatcher>,
    },
}

#[cfg(feature = "http3")]
impl<W: ?Sized> Clone for WebTransportDispatch<W> {
    fn clone(&self) -> Self {
        match self {
            Self::Embedded {
                is_ready,
                on_session,
            } => Self::Embedded {
                is_ready: Arc::clone(is_ready),
                on_session: Arc::clone(on_session),
            },
            Self::Shm { shm } => Self::Shm {
                shm: Arc::clone(shm),
            },
        }
    }
}

/// Configuration for the HTTP/3 over QUIC UDP listener and `Alt-Svc` advertisement.
#[derive(Debug, Clone)]
pub struct Http3Config {
    /// Whether the HTTP/3 UDP QUIC listener is enabled.
    pub enabled: bool,
    /// `ma=` max-age parameter in seconds advertised in `Alt-Svc` headers (default: `86400`).
    pub alt_svc_max_age: u64,
    /// Maximum concurrent bidirectional QUIC streams per connection.
    pub max_concurrent_bidi_streams: u32,
    /// QUIC keep-alive ping interval in milliseconds (`0` disables keep-alive so
    /// `keepalive_timeout` / `max_idle_timeout` can close idle connections).
    pub keep_alive_interval_ms: u64,
    /// Whether WebTransport over HTTP/3 extended `CONNECT` is enabled (default: `false`).
    pub enable_webtransport: bool,
    /// Maximum concurrent WebTransport sessions per HTTP/3 connection (default: `64`).
    pub max_webtransport_sessions: u64,
}

impl Default for Http3Config {
    fn default() -> Self {
        Self {
            enabled: false,
            alt_svc_max_age: 86_400,
            max_concurrent_bidi_streams: 256,
            keep_alive_interval_ms: 0,
            enable_webtransport: false,
            max_webtransport_sessions: 64,
        }
    }
}

/// Format an `Alt-Svc` header value advertising HTTP/3 on `port` with `max_age` seconds.
pub fn format_alt_svc_header(port: u16, max_age: u64) -> String {
    format!("h3=\":{port}\"; ma={max_age}")
}

/// Inject `Alt-Svc: h3=":<port>"; ma=<max_age>` into `headers` if not already present.
pub fn inject_alt_svc_header(headers: &mut HeaderMap, port: u16, max_age: u64) {
    if headers.contains_key(http::header::ALT_SVC) {
        return;
    }
    thread_local! {
        static ALT_SVC_CACHE: std::cell::RefCell<Option<(u16, u64, HeaderValue)>> =
            const { std::cell::RefCell::new(None) };
    }
    let val = ALT_SVC_CACHE.with_borrow_mut(|slot| {
        if let Some((cached_port, cached_max_age, cached_val)) = slot.as_ref()
            && *cached_port == port
            && *cached_max_age == max_age
        {
            return Some(cached_val.clone());
        }
        let val = HeaderValue::from_str(&format_alt_svc_header(port, max_age)).ok()?;
        *slot = Some((port, max_age, val.clone()));
        Some(val)
    });
    if let Some(val) = val {
        headers.insert(http::header::ALT_SVC, val);
    }
}

/// Errors returned by the HTTP/3 QUIC subsystem.
#[derive(Debug, thiserror::Error)]
pub enum Http3Error {
    #[error("I/O error on QUIC UDP socket: {0}")]
    Io(#[from] std::io::Error),
    #[error("TLS configuration error for QUIC: {0}")]
    Tls(String),
    #[error("HTTP/3 connection error: {0}")]
    H3(String),
}

/// Build a `quinn::ServerConfig` with ALPN `b"h3"` and configured QUIC transport parameters.
#[cfg(feature = "http3")]
pub fn build_quic_server_config(
    tls_config: rustls::ServerConfig,
    cfg: &Http3Config,
) -> Result<quinn::ServerConfig, Http3Error> {
    build_quic_server_config_with_idle_timeout(tls_config, cfg, None)
}

/// Build a `quinn::ServerConfig` with ALPN `b"h3"`, configured QUIC transport parameters,
/// and an optional QUIC `max_idle_timeout`.
#[cfg(feature = "http3")]
pub fn build_quic_server_config_with_idle_timeout(
    mut tls_config: rustls::ServerConfig,
    cfg: &Http3Config,
    max_idle_timeout: Option<Duration>,
) -> Result<quinn::ServerConfig, Http3Error> {
    tls_config.alpn_protocols = vec![b"h3".to_vec()];
    let quic_tls = quinn::crypto::rustls::QuicServerConfig::try_from(tls_config)
        .map_err(|e| Http3Error::Tls(e.to_string()))?;

    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(quic_tls));
    let mut transport = quinn::TransportConfig::default();
    transport.max_concurrent_bidi_streams(cfg.max_concurrent_bidi_streams.into());
    if let Some(idle) = max_idle_timeout
        && !idle.is_zero()
        && let Ok(idle_timeout) = quinn::IdleTimeout::try_from(idle)
    {
        transport.max_idle_timeout(Some(idle_timeout));
    }
    if cfg.keep_alive_interval_ms > 0 {
        transport.keep_alive_interval(Some(Duration::from_millis(cfg.keep_alive_interval_ms)));
    }
    if cfg.enable_webtransport {
        transport.datagram_receive_buffer_size(Some(65_536));
        transport.datagram_send_buffer_size(65_536);
    }
    server_config.transport_config(Arc::new(transport));
    Ok(server_config)
}

/// Runtime resource bounds and optional ingress policy state threaded into the HTTP/3 accept loop.
#[cfg(feature = "http3")]
#[derive(Clone)]
pub(crate) struct H3RuntimeLimits {
    pub(crate) max_field_section_size: u64,
    pub(crate) handshake_timeout: Duration,
    pub(crate) body_read_timeout: Duration,
    pub(crate) conn_semaphore: Option<Arc<tokio::sync::Semaphore>>,
    pub(crate) ingress_state: Option<Arc<crate::server::ServerState>>,
}

#[cfg(feature = "http3")]
impl Default for H3RuntimeLimits {
    fn default() -> Self {
        Self {
            max_field_section_size: 65_536,
            handshake_timeout: Duration::from_secs(10),
            body_read_timeout: crate::payload::DEFAULT_BODY_READ_TIMEOUT,
            conn_semaphore: None,
            ingress_state: None,
        }
    }
}

#[cfg(feature = "http3")]
fn extract_quic_peer_identity(
    quic_conn: &quinn::Connection,
) -> Option<Arc<crate::tls::ClientIdentity>> {
    let certs = quic_conn
        .peer_identity()?
        .downcast::<Vec<rustls::pki_types::CertificateDer<'static>>>()
        .ok()?;
    let leaf = certs.first()?;
    crate::tls::extract_client_identity_from_der(leaf.as_ref())
        .ok()
        .map(Arc::new)
}

#[cfg(feature = "http3")]
fn origin_matches_authority(origin: &str, host_or_authority: &str) -> bool {
    let Some((scheme, rest)) = origin.split_once("://") else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("https") {
        return false;
    }
    if rest.is_empty()
        || rest.contains(['/', '?', '#', '@'])
        || rest.bytes().any(|b| b.is_ascii_whitespace())
    {
        return false;
    }
    fn parse_port(raw: &str) -> Option<u16> {
        if raw.is_empty() || raw.len() > 5 || !raw.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        raw.parse::<u16>().ok()
    }
    fn normalize(authority: &str) -> Option<(&str, u16)> {
        let trimmed = authority.trim();
        if trimmed.is_empty()
            || trimmed.contains(['/', '?', '#', '@'])
            || trimmed.bytes().any(|b| b.is_ascii_whitespace())
        {
            return None;
        }
        if trimmed.starts_with('[') {
            let bracket_end = trimmed.find(']')?;
            let host = &trimmed[..=bracket_end];
            if host.len() <= 2 || trimmed[1..bracket_end].contains(['[', ']']) {
                return None;
            }
            let suffix = &trimmed[bracket_end + 1..];
            let port = if suffix.is_empty() {
                443
            } else {
                parse_port(suffix.strip_prefix(':')?)?
            };
            Some((host, port))
        } else {
            if trimmed.contains(['[', ']']) {
                return None;
            }
            if let Some((host, port_raw)) = trimmed.rsplit_once(':') {
                if host.is_empty() || host.contains(':') {
                    return None;
                }
                Some((host, parse_port(port_raw)?))
            } else {
                Some((trimmed, 443))
            }
        }
    }
    let Some((o_host, o_port)) = normalize(rest) else {
        return false;
    };
    let Some((a_host, a_port)) = normalize(host_or_authority) else {
        return false;
    };
    o_host.eq_ignore_ascii_case(a_host) && o_port == a_port
}

#[cfg(feature = "http3")]
pub(crate) fn validate_webtransport_origin(
    headers: &HeaderMap,
    authority: Option<&http::uri::Authority>,
    cors: Option<&crate::cors::CompiledCorsOffload>,
    ws_allowed_origins: &[String],
) -> bool {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let first = origins.next();
    if origins.next().is_some() {
        return false;
    }
    let has_ws_allowlist = !ws_allowed_origins.is_empty();
    let Some(origin_val) = first else {
        if has_ws_allowlist {
            return ws_allowed_origins.iter().any(|o| o == "*");
        }
        return match cors {
            Some(c) => c.allows_wildcard_origin(),
            None => true,
        };
    };
    let Ok(origin_raw) = origin_val.to_str() else {
        return false;
    };
    let origin = origin_raw.trim();
    if origin.is_empty() {
        return false;
    }
    if has_ws_allowlist {
        let refs: Vec<&str> = ws_allowed_origins.iter().map(String::as_str).collect();
        return crate::ws_mount::validate_origin(headers, &refs);
    }
    if let Some(c) = cors {
        return c.is_origin_allowed(origin);
    }
    let target_host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| authority.map(http::uri::Authority::as_str));
    target_host.is_some_and(|host| origin_matches_authority(origin, host))
}

#[cfg(feature = "http3")]
const H3_CONNECTION_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(feature = "http3")]
const H3_ENDPOINT_IDLE_TIMEOUT: Duration = Duration::from_millis(500);

#[cfg(feature = "http3")]
const HOP_BY_HOP_HEADERS: [HeaderName; 5] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

/// Strip HTTP/1.x connection-specific hop-by-hop headers forbidden by RFC 9114 §4.2 on HTTP/3.
#[cfg(feature = "http3")]
pub fn strip_hop_by_hop_headers(headers: &mut HeaderMap) {
    for name in &HOP_BY_HOP_HEADERS {
        headers.remove(name);
    }
}

/// Run the HTTP/3 over QUIC accept loop on `endpoint` until `shutdown_rx` signals `true`
/// or closes, then cleanly drain active connections before closing the endpoint.
#[cfg(feature = "http3")]
pub async fn serve_http3_endpoint<F, Fut, B>(
    endpoint: quinn::Endpoint,
    alt_svc_port: u16,
    cfg: Http3Config,
    max_body_size: usize,
    handler: Arc<F>,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Http3Error>
where
    F: Fn(Request<Bytes>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<Either<Full<Bytes>, B>>> + Send + 'static,
    B: Body<Data = Bytes, Error = Infallible> + Send + Unpin + 'static,
{
    let wrapped_handler = Arc::new(
        move |mut req: Request<Bytes>,
              peer: SocketAddr,
              _peer_identity: Option<Arc<crate::tls::ClientIdentity>>| {
            req.extensions_mut().insert(peer);
            handler(req)
        },
    );
    serve_http3_inner(
        endpoint,
        alt_svc_port,
        cfg,
        max_body_size,
        H3RuntimeLimits::default(),
        wrapped_handler,
        None::<WebTransportDispatch<fn(WebTransportSession)>>,
        shutdown_rx,
    )
    .await
}

/// Run the HTTP/3 over QUIC accept loop bridging WebTransport sessions through `BatchBridge`
/// in `Topology::Embedded` or `ShmDispatcher` in `Topology::Shm` (responding `501 Not Implemented`
/// when no handler or worker is available).
#[cfg(feature = "http3")]
#[allow(
    clippy::too_many_arguments,
    reason = "HTTP/3 bridge entrypoint binds QUIC endpoint, config, dispatcher, and shutdown watch"
)]
pub async fn serve_http3_with_bridge<F, Fut, B>(
    endpoint: quinn::Endpoint,
    alt_svc_port: u16,
    cfg: Http3Config,
    max_body_size: usize,
    handler: Arc<F>,
    dispatcher: Arc<crate::dispatcher::Dispatcher>,
    embedded_topology: bool,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Http3Error>
where
    F: Fn(Request<Bytes>, SocketAddr) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<Either<Full<Bytes>, B>>> + Send + 'static,
    B: Body<Data = Bytes, Error = Infallible> + Send + Unpin + 'static,
{
    let wrapped_handler = Arc::new(
        move |req: Request<Bytes>,
              peer: SocketAddr,
              _peer_identity: Option<Arc<crate::tls::ClientIdentity>>| {
            handler(req, peer)
        },
    );
    serve_http3_with_state(
        endpoint,
        alt_svc_port,
        cfg,
        max_body_size,
        H3RuntimeLimits::default(),
        wrapped_handler,
        dispatcher,
        embedded_topology,
        shutdown_rx,
    )
    .await
}

/// Internal HTTP/3 server entrypoint threading mTLS peer identity, shared connection limits,
/// header/body timeouts, and ingress security policies into both HTTP/3 and WebTransport.
#[cfg(feature = "http3")]
#[allow(
    clippy::too_many_arguments,
    reason = "HTTP/3 server entrypoint wires endpoint, limits, dispatcher, and shutdown watch"
)]
pub(crate) async fn serve_http3_with_state<F, Fut, B>(
    endpoint: quinn::Endpoint,
    alt_svc_port: u16,
    cfg: Http3Config,
    max_body_size: usize,
    limits: H3RuntimeLimits,
    handler: Arc<F>,
    dispatcher: Arc<crate::dispatcher::Dispatcher>,
    embedded_topology: bool,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Http3Error>
where
    F: Fn(Request<Bytes>, SocketAddr, Option<Arc<crate::tls::ClientIdentity>>) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Response<Either<Full<Bytes>, B>>> + Send + 'static,
    B: Body<Data = Bytes, Error = Infallible> + Send + Unpin + 'static,
{
    let wt_dispatch: Option<WebTransportDispatch<dyn Fn(WebTransportSession) + Send + Sync>> =
        if embedded_topology {
            Some(WebTransportDispatch::Embedded {
                is_ready: Arc::new(|| {
                    vertebra_core::bridge::BatchBridge::get()
                        .is_some_and(vertebra_core::bridge::BatchBridge::has_webtransport_sink)
                }),
                on_session: Arc::new(|session: WebTransportSession| {
                    if let Some(bridge) = vertebra_core::bridge::BatchBridge::get() {
                        let _ = bridge.submit_webtransport_session(Arc::new(session));
                    }
                }),
            })
        } else {
            dispatcher
                .shm_dispatcher()
                .map(|shm| WebTransportDispatch::Shm {
                    shm: Arc::clone(shm),
                })
        };
    serve_http3_inner(
        endpoint,
        alt_svc_port,
        cfg,
        max_body_size,
        limits,
        handler,
        wt_dispatch,
        shutdown_rx,
    )
    .await
}

/// Run the HTTP/3 over QUIC accept loop with optional WebTransport session handling.
#[cfg(feature = "http3")]
pub async fn serve_http3_with_webtransport<F, Fut, B, W>(
    endpoint: quinn::Endpoint,
    cfg: Http3Config,
    max_body_size: usize,
    handler: Arc<F>,
    wt_handler: Option<Arc<W>>,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Http3Error>
where
    F: Fn(Request<Bytes>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<Either<Full<Bytes>, B>>> + Send + 'static,
    B: Body<Data = Bytes, Error = Infallible> + Send + Unpin + 'static,
    W: Fn(WebTransportSession) + Send + Sync + 'static + ?Sized,
{
    let alt_svc_port = endpoint.local_addr().map(|a| a.port()).unwrap_or(0);
    let wt_dispatch = wt_handler.map(|on_session| WebTransportDispatch::Embedded {
        is_ready: Arc::new(|| true),
        on_session,
    });
    let wrapped_handler = Arc::new(
        move |mut req: Request<Bytes>,
              peer: SocketAddr,
              _peer_identity: Option<Arc<crate::tls::ClientIdentity>>| {
            req.extensions_mut().insert(peer);
            handler(req)
        },
    );
    serve_http3_inner(
        endpoint,
        alt_svc_port,
        cfg,
        max_body_size,
        H3RuntimeLimits::default(),
        wrapped_handler,
        wt_dispatch,
        shutdown_rx,
    )
    .await
}

#[cfg(feature = "http3")]
#[allow(
    clippy::too_many_arguments,
    reason = "internal HTTP/3 accept loop receives endpoint, limits, dispatchers, and shutdown watch"
)]
async fn serve_http3_inner<F, Fut, B, W>(
    endpoint: quinn::Endpoint,
    alt_svc_port: u16,
    cfg: Http3Config,
    max_body_size: usize,
    limits: H3RuntimeLimits,
    handler: Arc<F>,
    wt_dispatch: Option<WebTransportDispatch<W>>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Http3Error>
where
    F: Fn(Request<Bytes>, SocketAddr, Option<Arc<crate::tls::ClientIdentity>>) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Response<Either<Full<Bytes>, B>>> + Send + 'static,
    B: Body<Data = Bytes, Error = Infallible> + Send + Unpin + 'static,
    W: Fn(WebTransportSession) + Send + Sync + 'static + ?Sized,
{
    let mut conn_tasks = tokio::task::JoinSet::new();
    if !*shutdown_rx.borrow_and_update() {
        loop {
            while let Some(res) = conn_tasks.try_join_next() {
                if let Err(e) = res {
                    warn!(error = %e, "HTTP/3 connection task panicked");
                }
            }

            tokio::select! {
                maybe_incoming = endpoint.accept() => {
                    let Some(incoming) = maybe_incoming else {
                        break;
                    };
                    let permit = if let Some(ref sem) = limits.conn_semaphore {
                        match Arc::clone(sem).try_acquire_owned() {
                            Ok(permit) => Some(permit),
                            Err(tokio::sync::TryAcquireError::NoPermits) => {
                                let peer = incoming.remote_address();
                                incoming.refuse();
                                debug!(
                                    peer = %peer,
                                    "refused QUIC connection: max_connections limit reached"
                                );
                                continue;
                            }
                            Err(tokio::sync::TryAcquireError::Closed) => {
                                incoming.refuse();
                                break;
                            }
                        }
                    } else {
                        None
                    };
                    let handler = Arc::clone(&handler);
                    let wt_dispatch = wt_dispatch.clone();
                    let conn_cfg = cfg.clone();
                    let conn_limits = limits.clone();
                    let conn_shutdown = shutdown_rx.clone();
                    conn_tasks.spawn(async move {
                        let _permit = permit;
                        let handshake_timeout = conn_limits.handshake_timeout;
                        let handshake_res = if !handshake_timeout.is_zero() {
                            match tokio::time::timeout(
                                handshake_timeout,
                                async move { incoming.await },
                            )
                            .await
                            {
                                Ok(res) => res,
                                Err(_) => {
                                    debug!("QUIC handshake timed out");
                                    return;
                                }
                            }
                        } else {
                            incoming.await
                        };
                        match handshake_res {
                            Ok(quic_conn) => {
                                if let Err(e) = serve_h3_connection(
                                    quic_conn,
                                    alt_svc_port,
                                    conn_cfg,
                                    max_body_size,
                                    conn_limits,
                                    handler,
                                    wt_dispatch,
                                    conn_shutdown,
                                ).await {
                                    debug!(error = %e, "HTTP/3 connection closed");
                                }
                            }
                            Err(e) => {
                                debug!(error = %e, "QUIC handshake failed");
                            }
                        }
                    });
                }
                Some(res) = conn_tasks.join_next(), if !conn_tasks.is_empty() => {
                    if let Err(e) = res {
                        warn!(error = %e, "HTTP/3 connection task panicked");
                    }
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow_and_update() {
                        break;
                    }
                }
            }
        }
    }

    let drain_deadline = tokio::time::sleep(H3_CONNECTION_DRAIN_TIMEOUT);
    tokio::pin!(drain_deadline);
    while !conn_tasks.is_empty() {
        tokio::select! {
            res = conn_tasks.join_next() => {
                if let Some(Err(e)) = res {
                    warn!(error = %e, "HTTP/3 connection task panicked during shutdown");
                }
            }
            _ = &mut drain_deadline => {
                conn_tasks.abort_all();
                break;
            }
        }
    }

    endpoint.close(0u32.into(), b"server shutting down");
    let _ = tokio::time::timeout(H3_ENDPOINT_IDLE_TIMEOUT, endpoint.wait_idle()).await;
    Ok(())
}

#[cfg(feature = "http3")]
enum H3AcceptPoll {
    UniOnly,
    Bidi(Box<h3_quinn::BidiStream<Bytes>>),
    Closed,
}

#[cfg(feature = "http3")]
enum H3AcceptEvent {
    UniOnly,
    Request(Box<h3::server::RequestResolver<h3_quinn::Connection, Bytes>>),
    Closed,
}

#[cfg(feature = "http3")]
fn drain_and_dispatch_wt_uni_streams(
    h3_conn: &mut h3::server::Connection<h3_quinn::Connection, Bytes>,
    wt_registry: Option<&Arc<WebTransportRegistry>>,
) {
    let uni_streams = &mut h3_conn.inner.accepted_streams_mut().wt_uni_streams;
    if uni_streams.is_empty() {
        return;
    }
    for (wt_sid, mut stream) in uni_streams.drain(..) {
        let session_id = StreamId::from(wt_sid).into_inner();
        if let Some(registry) = wt_registry {
            if !registry.dispatch_uni_stream(session_id, stream) {
                debug!(session_id, "dropped WebTransport uni stream");
            }
        } else {
            H3RecvStream::stop_sending(&mut stream, h3::error::Code::H3_FRAME_UNEXPECTED.value());
        }
    }
}

#[cfg(feature = "http3")]
fn has_wt_uni_streams(h3_conn: &mut h3::server::Connection<h3_quinn::Connection, Bytes>) -> bool {
    !h3_conn
        .inner
        .accepted_streams_mut()
        .wt_uni_streams
        .is_empty()
}

#[cfg(feature = "http3")]
async fn accept_next_h3_event(
    h3_conn: &mut h3::server::Connection<h3_quinn::Connection, Bytes>,
) -> Result<H3AcceptEvent, h3::error::ConnectionError> {
    if has_wt_uni_streams(h3_conn) {
        return Ok(H3AcceptEvent::UniOnly);
    }
    let polled = std::future::poll_fn(|cx| {
        if has_wt_uni_streams(h3_conn) {
            return std::task::Poll::Ready(Ok(H3AcceptPoll::UniOnly));
        }
        match h3_conn.poll_accept_request_stream(cx) {
            std::task::Poll::Ready(Ok(Some(s))) => {
                std::task::Poll::Ready(Ok(H3AcceptPoll::Bidi(Box::new(s))))
            }
            std::task::Poll::Ready(Ok(None)) => std::task::Poll::Ready(Ok(H3AcceptPoll::Closed)),
            std::task::Poll::Ready(Err(e)) => std::task::Poll::Ready(Err(e)),
            std::task::Poll::Pending => {
                if has_wt_uni_streams(h3_conn) {
                    std::task::Poll::Ready(Ok(H3AcceptPoll::UniOnly))
                } else {
                    std::task::Poll::Pending
                }
            }
        }
    })
    .await?;

    match polled {
        H3AcceptPoll::UniOnly => Ok(H3AcceptEvent::UniOnly),
        H3AcceptPoll::Bidi(stream) => {
            let frame_stream = h3::frame::FrameStream::new(h3::stream::BufRecvStream::new(*stream));
            let resolver = h3_conn.create_resolver(frame_stream);
            h3_conn.inner.send_grease_frame = false;
            Ok(H3AcceptEvent::Request(Box::new(resolver)))
        }
        H3AcceptPoll::Closed => {
            let _ = h3_conn.shutdown(0).await;
            Ok(H3AcceptEvent::Closed)
        }
    }
}

#[cfg(feature = "http3")]
#[allow(
    clippy::too_many_arguments,
    reason = "per-connection HTTP/3 loop binds QUIC connection, limits, dispatchers, and shutdown watch"
)]
async fn serve_h3_connection<F, Fut, B, W>(
    quic_conn: quinn::Connection,
    alt_svc_port: u16,
    cfg: Http3Config,
    max_body_size: usize,
    limits: H3RuntimeLimits,
    handler: Arc<F>,
    wt_dispatch: Option<WebTransportDispatch<W>>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), Http3Error>
where
    F: Fn(Request<Bytes>, SocketAddr, Option<Arc<crate::tls::ClientIdentity>>) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Response<Either<Full<Bytes>, B>>> + Send + 'static,
    B: Body<Data = Bytes, Error = Infallible> + Send + Unpin + 'static,
    W: Fn(WebTransportSession) + Send + Sync + 'static,
    W: ?Sized,
{
    let peer_addr = quic_conn.remote_address();
    let peer_identity = extract_quic_peer_identity(&quic_conn);
    let raw_quic_conn = quic_conn.clone();
    let mut h3_builder = h3::server::builder();
    h3_builder
        .enable_webtransport(cfg.enable_webtransport)
        .enable_extended_connect(cfg.enable_webtransport)
        .enable_datagram(cfg.enable_webtransport)
        .max_field_section_size(limits.max_field_section_size)
        .max_webtransport_sessions(if cfg.enable_webtransport {
            cfg.max_webtransport_sessions
        } else {
            0
        });

    let mut h3_conn: h3::server::Connection<h3_quinn::Connection, Bytes> = h3_builder
        .build(h3_quinn::Connection::new(quic_conn))
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;

    let opener = <h3_quinn::Connection as H3QuicConnection<Bytes>>::opener(&h3_conn.inner.conn);
    let wt_registry = (cfg.enable_webtransport && wt_dispatch.is_some())
        .then(|| Arc::new(WebTransportRegistry::new(cfg.max_webtransport_sessions)));
    let (conn_close_tx, conn_close_rx) = watch::channel(false);

    let mut stream_tasks = tokio::task::JoinSet::new();
    let mut datagrams_active = wt_registry.is_some();

    if *shutdown_rx.borrow_and_update() {
        let _ = h3_conn.shutdown(0).await;
    } else {
        loop {
            drain_and_dispatch_wt_uni_streams(&mut h3_conn, wt_registry.as_ref());
            tokio::select! {
                accept_res = accept_next_h3_event(&mut h3_conn) => {
                    drain_and_dispatch_wt_uni_streams(&mut h3_conn, wt_registry.as_ref());
                    match accept_res {
                        Ok(H3AcceptEvent::Request(resolver)) => {
                            let handler = Arc::clone(&handler);
                            let wt_dispatch = wt_dispatch.clone();
                            let wt_registry = wt_registry.as_ref().map(Arc::clone);
                            let raw_quic_conn = raw_quic_conn.clone();
                            let opener = opener.clone();
                            let conn_close_rx = conn_close_rx.clone();
                            let alt_svc_max_age = cfg.alt_svc_max_age;
                            let wt_enabled = cfg.enable_webtransport;
                            let peer_identity = peer_identity.clone();
                            let header_read_timeout = limits.handshake_timeout;
                            let body_read_timeout = limits.body_read_timeout;
                            let ingress_state = limits.ingress_state.clone();
                            stream_tasks.spawn(async move {
                                let mut resolver = *resolver;
                                let header_deadline = (!header_read_timeout.is_zero())
                                    .then(|| tokio::time::Instant::now() + header_read_timeout);
                                let first_frame_fut = std::future::poll_fn(|cx| {
                                    resolver.frame_stream.poll_next(cx)
                                });
                                let first_frame = if let Some(deadline) = header_deadline {
                                    match tokio::time::timeout_at(deadline, first_frame_fut).await {
                                        Ok(frame) => frame,
                                        Err(_) => {
                                            debug!("HTTP/3 request header read timed out");
                                            let mut buf_stream = resolver.frame_stream.into_inner();
                                            H3RecvStream::stop_sending(
                                                &mut buf_stream,
                                                h3::error::Code::H3_REQUEST_CANCELLED.value(),
                                            );
                                            H3SendStream::reset(
                                                &mut buf_stream,
                                                h3::error::Code::H3_REQUEST_CANCELLED.value(),
                                            );
                                            return;
                                        }
                                    }
                                } else {
                                    first_frame_fut.await
                                };
                                if let Ok(Some(Frame::WebTransportStream(wt_sid))) = first_frame {
                                    let session_id = StreamId::from(wt_sid).into_inner();
                                    let mut buf_stream = resolver.frame_stream.into_inner();
                                    if let Some(ref registry) = wt_registry {
                                        if !registry.dispatch_bidi_stream(session_id, buf_stream) {
                                            debug!(session_id, "dropped WebTransport bidi stream");
                                        }
                                    } else {
                                        H3RecvStream::stop_sending(
                                            &mut buf_stream,
                                            h3::error::Code::H3_FRAME_UNEXPECTED.value(),
                                        );
                                        H3SendStream::reset(
                                            &mut buf_stream,
                                            h3::error::Code::H3_FRAME_UNEXPECTED.value(),
                                        );
                                    }
                                    return;
                                }

                                let resolved = match resolver.accept_with_frame(first_frame) {
                                    Ok(r) => r,
                                    Err(e) => {
                                        debug!(error = %e, "failed accepting HTTP/3 request frame");
                                        return;
                                    }
                                };
                                let resolve_res = if let Some(deadline) = header_deadline {
                                    match tokio::time::timeout_at(deadline, resolved.resolve())
                                        .await
                                    {
                                        Ok(res) => res,
                                        Err(_) => {
                                            debug!("HTTP/3 request resolution timed out");
                                            return;
                                        }
                                    }
                                } else {
                                    resolved.resolve().await
                                };
                                match resolve_res {
                                    Ok((req, stream)) => {
                                        let is_wt_connect = req.method() == Method::CONNECT
                                            && req.extensions().get::<Protocol>()
                                                == Some(&Protocol::WEB_TRANSPORT);
                                        if is_wt_connect {
                                            if let Err(e) = handle_webtransport_connect(
                                                req,
                                                stream,
                                                alt_svc_port,
                                                alt_svc_max_age,
                                                wt_enabled,
                                                wt_dispatch,
                                                wt_registry,
                                                raw_quic_conn,
                                                peer_addr,
                                                peer_identity,
                                                ingress_state,
                                                opener,
                                                conn_close_rx,
                                            )
                                            .await
                                            {
                                                warn!(error = %e, "failed handling WebTransport CONNECT stream");
                                            }
                                        } else if let Err(e) = handle_h3_request_with_peer(
                                            req,
                                            stream,
                                            peer_addr,
                                            peer_identity,
                                            alt_svc_port,
                                            alt_svc_max_age,
                                            max_body_size,
                                            body_read_timeout,
                                            handler,
                                            raw_quic_conn,
                                        )
                                        .await
                                        {
                                            warn!(error = %e, "failed handling HTTP/3 request stream");
                                        }
                                    }
                                    Err(e) => {
                                        debug!(error = %e, "failed resolving HTTP/3 request");
                                    }
                                }
                            });
                        }
                        Ok(H3AcceptEvent::UniOnly) => continue,
                        Ok(H3AcceptEvent::Closed) => break,
                        Err(e) => {
                            debug!(error = %e, "HTTP/3 accept loop terminated");
                            break;
                        }
                    }
                }
                dgram_res = raw_quic_conn.read_datagram(), if datagrams_active => {
                    match dgram_res {
                        Ok(raw) => {
                            if let Some(ref registry) = wt_registry {
                                let _ = registry.dispatch_datagram(raw);
                            }
                        }
                        Err(_) => {
                            datagrams_active = false;
                        }
                    }
                }
                Some(res) = stream_tasks.join_next(), if !stream_tasks.is_empty() => {
                    if let Err(e) = res {
                        warn!(error = %e, "HTTP/3 request task panicked");
                    }
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow_and_update() {
                        let _ = h3_conn.shutdown(0).await;
                        break;
                    }
                }
            }
        }
    }

    if let Some(ref registry) = wt_registry {
        registry.clear();
    }
    let _ = conn_close_tx.send(true);

    while let Some(res) = stream_tasks.join_next().await {
        if let Err(e) = res {
            warn!(error = %e, "HTTP/3 request task panicked during drain");
        }
    }
    Ok(())
}

#[cfg(feature = "http3")]
async fn send_wt_error_response(
    stream: &mut h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    status: StatusCode,
    alt_svc_port: u16,
    alt_svc_max_age: u64,
) -> Result<(), Http3Error> {
    let mut resp = Response::builder()
        .status(status)
        .body(())
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    inject_alt_svc_header(resp.headers_mut(), alt_svc_port, alt_svc_max_age);
    stream
        .send_response(resp)
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    stream
        .finish()
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    Ok(())
}

#[cfg(feature = "http3")]
#[allow(
    clippy::too_many_arguments,
    reason = "CONNECT handler wires HTTP/3 stream, registry, dispatcher, ingress policy, and peer socket coordinates"
)]
async fn handle_webtransport_connect<W>(
    req: Request<()>,
    mut stream: h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    alt_svc_port: u16,
    alt_svc_max_age: u64,
    wt_enabled: bool,
    wt_dispatch: Option<WebTransportDispatch<W>>,
    wt_registry: Option<Arc<WebTransportRegistry>>,
    quic_conn: quinn::Connection,
    mut peer_addr: SocketAddr,
    peer_identity: Option<Arc<crate::tls::ClientIdentity>>,
    ingress_state: Option<Arc<crate::server::ServerState>>,
    opener: h3_quinn::OpenStreams,
    mut conn_close_rx: watch::Receiver<bool>,
) -> Result<(), Http3Error>
where
    W: Fn(WebTransportSession) + Send + Sync + 'static,
    W: ?Sized,
{
    let (mut parts, ()) = req.into_parts();
    if !crate::response::has_valid_inbound_host(&parts.headers, parts.uri.authority()) {
        return send_wt_error_response(
            &mut stream,
            StatusCode::BAD_REQUEST,
            alt_svc_port,
            alt_svc_max_age,
        )
        .await;
    }

    let (Some(dispatch), Some(registry)) =
        (wt_enabled.then_some(wt_dispatch).flatten(), wt_registry)
    else {
        warn!(
            session_id = stream.id().into_inner(),
            wt_enabled,
            "WebTransport CONNECT rejected with 501 Not Implemented: WebTransport disabled or unconfigured"
        );
        return send_wt_error_response(
            &mut stream,
            StatusCode::NOT_IMPLEMENTED,
            alt_svc_port,
            alt_svc_max_age,
        )
        .await;
    };

    if let WebTransportDispatch::Embedded { ref is_ready, .. } = dispatch
        && !is_ready()
    {
        warn!(
            session_id = stream.id().into_inner(),
            "WebTransport CONNECT rejected with 501 Not Implemented: no embedded sink attached"
        );
        return send_wt_error_response(
            &mut stream,
            StatusCode::NOT_IMPLEMENTED,
            alt_svc_port,
            alt_svc_max_age,
        )
        .await;
    }

    if let Some(ref state) = ingress_state {
        let outcome = crate::tls::apply_ingress_proxy_headers(
            &mut parts.headers,
            peer_addr,
            true,
            &state.config.trusted_proxies,
            state.proxy_headers.as_ref(),
        );
        peer_addr = outcome.effective_peer;
        if let Some(identity) = peer_identity.as_deref() {
            crate::tls::inject_verified_client_identity_headers(&mut parts.headers, identity);
        }

        let norm_path = vertebra_core::router::collapse_repeated_slashes(parts.uri.path());
        if let Some(ref allowed_hosts) = state.allowed_hosts {
            let raw_host = match parts.headers.get(header::HOST) {
                Some(v) => v.to_str().ok(),
                None => parts.uri.authority().map(http::uri::Authority::as_str),
            };
            if !matches!(
                allowed_hosts.evaluate(norm_path.as_ref(), raw_host),
                crate::config::AllowedHostDecision::Allow
            ) {
                return send_wt_error_response(
                    &mut stream,
                    StatusCode::BAD_REQUEST,
                    alt_svc_port,
                    alt_svc_max_age,
                )
                .await;
            }
        }

        if !validate_webtransport_origin(
            &parts.headers,
            parts.uri.authority(),
            state.cors.as_ref(),
            &state.ws_allowed_origins,
        ) {
            return send_wt_error_response(
                &mut stream,
                StatusCode::FORBIDDEN,
                alt_svc_port,
                alt_svc_max_age,
            )
            .await;
        }

        if let Some(ref jwks) = state.jwks {
            jwks.strip_identity_headers(&mut parts.headers);
            if jwks.should_verify_path(norm_path.as_ref()) {
                match jwks.verify_headers_for_ingress(&parts.headers).await {
                    Ok(Some(verified)) => {
                        jwks.inject_ingress_identity_headers(&mut parts.headers, &verified);
                    }
                    Ok(None) | Err(_) if jwks.is_required() => {
                        return send_wt_error_response(
                            &mut stream,
                            StatusCode::UNAUTHORIZED,
                            alt_svc_port,
                            alt_svc_max_age,
                        )
                        .await;
                    }
                    Ok(None) | Err(_) => {}
                }
            }
        }
    } else {
        crate::tls::apply_ingress_proxy_headers(
            &mut parts.headers,
            peer_addr,
            true,
            &crate::tls::TrustedProxyConfig::default(),
            None,
        );
        if let Some(identity) = peer_identity.as_deref() {
            crate::tls::inject_verified_client_identity_headers(&mut parts.headers, identity);
        }
        if !validate_webtransport_origin(&parts.headers, parts.uri.authority(), None, &[]) {
            return send_wt_error_response(
                &mut stream,
                StatusCode::FORBIDDEN,
                alt_svc_port,
                alt_svc_max_age,
            )
            .await;
        }
    }

    let session_id = stream.id().into_inner();
    let Some(registration) = registry.register(session_id) else {
        return send_wt_error_response(
            &mut stream,
            StatusCode::SERVICE_UNAVAILABLE,
            alt_svc_port,
            alt_svc_max_age,
        )
        .await;
    };

    let closed_flag = Arc::clone(&registration.closed);
    let path_and_query = parts
        .uri
        .path_and_query()
        .cloned()
        .unwrap_or_else(|| http::uri::PathAndQuery::from_static("/"));
    let path = path_and_query.as_str().to_string();

    let (close_tx, mut close_rx) = oneshot::channel::<CloseCommand>();
    let mut shm_bridge_handle: Option<tokio::task::JoinHandle<()>> = None;

    match dispatch {
        WebTransportDispatch::Embedded { on_session, .. } => {
            let headers: Vec<(Vec<u8>, Vec<u8>)> = parts
                .headers
                .iter()
                .map(|(k, v)| (k.as_str().as_bytes().to_vec(), v.as_bytes().to_vec()))
                .collect();
            let resp = Response::builder()
                .status(StatusCode::OK)
                .body(())
                .map_err(|e| Http3Error::H3(e.to_string()))?;
            if let Err(e) = stream.send_response(resp).await {
                registry.deregister(session_id);
                return Err(Http3Error::H3(e.to_string()));
            }
            let session = WebTransportSession::new(
                session_id,
                path,
                headers,
                registration,
                quic_conn,
                opener,
                Arc::clone(&registry),
                close_tx,
            );
            (on_session)(session);
        }
        WebTransportDispatch::Shm { shm } => {
            let headers_mp = Bytes::from(vertebra_core::transport::encode_headers_compact_iter(
                parts
                    .headers
                    .iter()
                    .map(|(k, v)| (k.as_str().as_bytes(), v.as_bytes())),
            ));
            let open_outcome: Result<(usize, u64, crate::body::FrameReceiver), StatusCode> =
                async {
                    let home_worker = crate::wt_shm::select_wt_home_worker(&shm)
                        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
                    let (wt_conn_id, open_resp) = crate::wt_shm::dispatch_wt_open(
                        &shm,
                        home_worker,
                        &path_and_query,
                        headers_mp,
                        session_id,
                        peer_addr,
                    )
                    .await
                    .map_err(|err| match err {
                        crate::wt_shm::WtDispatchErr::Unavailable => {
                            StatusCode::SERVICE_UNAVAILABLE
                        }
                        crate::wt_shm::WtDispatchErr::Timeout => StatusCode::GATEWAY_TIMEOUT,
                    })?;
                    if open_resp.status != StatusCode::OK.as_u16() {
                        return Err(StatusCode::from_u16(open_resp.status)
                            .unwrap_or(StatusCode::NOT_IMPLEMENTED));
                    }
                    let frame_receiver = open_resp.stream_rx.ok_or(StatusCode::BAD_GATEWAY)?;
                    Ok((home_worker, wt_conn_id, frame_receiver))
                }
                .await;
            let (home_worker, wt_conn_id, frame_receiver) = match open_outcome {
                Ok(opened) => opened,
                Err(status) => {
                    registry.deregister(session_id);
                    return send_wt_error_response(
                        &mut stream,
                        status,
                        alt_svc_port,
                        alt_svc_max_age,
                    )
                    .await;
                }
            };

            let resp = Response::builder()
                .status(StatusCode::OK)
                .body(())
                .map_err(|e| Http3Error::H3(e.to_string()))?;
            if let Err(e) = stream.send_response(resp).await {
                registry.deregister(session_id);
                return Err(Http3Error::H3(e.to_string()));
            }
            let session = Arc::new(WebTransportSession::new(
                session_id,
                path,
                Vec::new(),
                registration,
                quic_conn,
                opener,
                Arc::clone(&registry),
                close_tx,
            ));
            shm_bridge_handle = Some(tokio::spawn(crate::wt_shm::run_shm_webtransport_session(
                session,
                wt_conn_id,
                home_worker,
                path_and_query,
                shm,
                frame_receiver,
            )));
        }
    }

    if !*conn_close_rx.borrow_and_update() {
        loop {
            tokio::select! {
                recv_res = stream.recv_data() => {
                    match recv_res {
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    }
                }
                close_cmd = &mut close_rx => {
                    registry.deregister(session_id);
                    closed_flag.store(true, Ordering::Release);
                    if let Ok((error_code, _reason, ack_tx)) = close_cmd {
                        if error_code == 0 {
                            let _ = stream.finish().await;
                        } else {
                            stream.stop_sending(h3::error::Code::H3_NO_ERROR);
                            stream.stop_stream(h3::error::Code::H3_NO_ERROR);
                        }
                        let _ = ack_tx.send(());
                        return Ok(());
                    }
                    let _ = stream.finish().await;
                    return Ok(());
                }
                changed = conn_close_rx.changed() => {
                    if changed.is_err() || *conn_close_rx.borrow_and_update() {
                        break;
                    }
                }
            }
        }
    }

    registry.deregister(session_id);
    closed_flag.store(true, Ordering::Release);
    let _ = stream.finish().await;
    if let Some(handle) = shm_bridge_handle {
        let _ = handle.await;
    }
    Ok(())
}

#[cfg(feature = "http3")]
async fn send_h3_text_error(
    stream: &mut h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    status: StatusCode,
    body: &'static [u8],
    alt_svc_port: u16,
    alt_svc_max_age: u64,
) -> Result<(), Http3Error> {
    stream.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
    let mut head_resp = Response::builder()
        .status(status)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        )
        .body(())
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    inject_alt_svc_header(head_resp.headers_mut(), alt_svc_port, alt_svc_max_age);
    stream
        .send_response(head_resp)
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    stream
        .send_data(Bytes::from_static(body))
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    stream
        .finish()
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    Ok(())
}

#[cfg(feature = "http3")]
#[allow(
    clippy::too_many_arguments,
    reason = "per-stream HTTP/3 handler receives connection close monitors and peer identity directly"
)]
async fn handle_h3_request_with_peer<F, Fut, B>(
    req: Request<()>,
    mut stream: h3::server::RequestStream<h3_quinn::BidiStream<Bytes>, Bytes>,
    peer_addr: SocketAddr,
    peer_identity: Option<Arc<crate::tls::ClientIdentity>>,
    alt_svc_port: u16,
    alt_svc_max_age: u64,
    max_body_size: usize,
    body_read_timeout: Duration,
    handler: Arc<F>,
    quic_conn: quinn::Connection,
) -> Result<(), Http3Error>
where
    F: Fn(Request<Bytes>, SocketAddr, Option<Arc<crate::tls::ClientIdentity>>) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Response<Either<Full<Bytes>, B>>> + Send + 'static,
    B: Body<Data = Bytes, Error = Infallible> + Send + Unpin + 'static,
{
    let (parts, ()) = req.into_parts();
    if let Some(len) = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok())
        && len > max_body_size
    {
        return send_h3_text_error(
            &mut stream,
            StatusCode::PAYLOAD_TOO_LARGE,
            b"Payload Too Large",
            alt_svc_port,
            alt_svc_max_age,
        )
        .await;
    }

    let body_deadline =
        (!body_read_timeout.is_zero()).then(|| tokio::time::Instant::now() + body_read_timeout);
    let mut body_buf = BytesMut::new();
    loop {
        let recv_res = if let Some(deadline) = body_deadline {
            match tokio::time::timeout_at(deadline, stream.recv_data()).await {
                Ok(res) => res,
                Err(_) => {
                    return send_h3_text_error(
                        &mut stream,
                        StatusCode::REQUEST_TIMEOUT,
                        b"Request Timeout",
                        alt_svc_port,
                        alt_svc_max_age,
                    )
                    .await;
                }
            }
        } else {
            stream.recv_data().await
        };
        let Some(chunk) = recv_res.map_err(|e| Http3Error::H3(e.to_string()))? else {
            break;
        };
        let chunk_len = chunk.remaining();
        if chunk_len > max_body_size.saturating_sub(body_buf.len()) {
            return send_h3_text_error(
                &mut stream,
                StatusCode::PAYLOAD_TOO_LARGE,
                b"Payload Too Large",
                alt_svc_port,
                alt_svc_max_age,
            )
            .await;
        }
        body_buf.put(chunk);
    }

    let full_req = Request::from_parts(parts, body_buf.freeze());
    let resp = tokio::select! {
        biased;
        _ = quic_conn.closed() => return Ok(()),
        resp = handler(full_req, peer_addr, peer_identity) => resp,
    };
    let (mut resp_parts, resp_body) = resp.into_parts();
    strip_hop_by_hop_headers(&mut resp_parts.headers);
    inject_alt_svc_header(&mut resp_parts.headers, alt_svc_port, alt_svc_max_age);

    let head_resp = Response::from_parts(resp_parts, ());
    stream
        .send_response(head_resp)
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;

    match resp_body {
        Either::Left(mut full) => {
            while let Some(Ok(frame)) = full.frame().await {
                if let Ok(data) = frame.into_data()
                    && !data.is_empty()
                {
                    stream
                        .send_data(data)
                        .await
                        .map_err(|e| Http3Error::H3(e.to_string()))?;
                }
            }
        }
        Either::Right(mut streaming) => loop {
            let next_frame = tokio::select! {
                biased;
                _ = quic_conn.closed() => return Ok(()),
                maybe_frame = streaming.frame() => maybe_frame,
            };
            let Some(Ok(frame)) = next_frame else {
                break;
            };
            match frame.into_data() {
                Ok(data) => {
                    if !data.is_empty() {
                        stream
                            .send_data(data)
                            .await
                            .map_err(|e| Http3Error::H3(e.to_string()))?;
                    }
                }
                Err(frame) => {
                    if let Ok(trailers) = frame.into_trailers()
                        && !trailers.is_empty()
                    {
                        stream
                            .send_trailers(trailers)
                            .await
                            .map_err(|e| Http3Error::H3(e.to_string()))?;
                    }
                }
            }
        },
    }

    stream
        .finish()
        .await
        .map_err(|e| Http3Error::H3(e.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inject_alt_svc_header_caches_and_updates_on_change() {
        let mut h1 = HeaderMap::new();
        inject_alt_svc_header(&mut h1, 443, 86_400);
        assert_eq!(
            h1.get(http::header::ALT_SVC).and_then(|v| v.to_str().ok()),
            Some("h3=\":443\"; ma=86400")
        );

        let mut h2 = HeaderMap::new();
        inject_alt_svc_header(&mut h2, 443, 86_400);
        assert_eq!(
            h2.get(http::header::ALT_SVC).and_then(|v| v.to_str().ok()),
            Some("h3=\":443\"; ma=86400")
        );

        let mut h3 = HeaderMap::new();
        inject_alt_svc_header(&mut h3, 8443, 3600);
        assert_eq!(
            h3.get(http::header::ALT_SVC).and_then(|v| v.to_str().ok()),
            Some("h3=\":8443\"; ma=3600")
        );

        let mut existing = HeaderMap::new();
        existing.insert(http::header::ALT_SVC, HeaderValue::from_static("clear"));
        inject_alt_svc_header(&mut existing, 443, 86_400);
        assert_eq!(
            existing
                .get(http::header::ALT_SVC)
                .and_then(|v| v.to_str().ok()),
            Some("clear")
        );
    }

    #[test]
    fn http3_config_defaults_webtransport_off_and_idle_keepalive_disabled() {
        let cfg = Http3Config::default();
        assert!(!cfg.enabled);
        assert!(!cfg.enable_webtransport);
        assert_eq!(cfg.keep_alive_interval_ms, 0);
        assert_eq!(cfg.max_webtransport_sessions, 64);
    }

    #[cfg(feature = "http3")]
    #[test]
    fn validate_webtransport_origin_enforces_single_allowlist_and_same_origin() {
        use crate::cors::CorsOffloadConfig;

        let authority: http::uri::Authority = "app.example.com:8443".parse().unwrap();

        // Non-browser client without Origin is allowed when no allowlist is configured.
        let empty = HeaderMap::new();
        assert!(validate_webtransport_origin(
            &empty,
            Some(&authority),
            None,
            &[]
        ));

        // Same-origin matches Host/:authority, including normalized default port.
        let mut same = HeaderMap::new();
        same.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://app.example.com:8443"),
        );
        assert!(validate_webtransport_origin(
            &same,
            Some(&authority),
            None,
            &[]
        ));

        let default_port_auth: http::uri::Authority = "app.example.com".parse().unwrap();
        let mut same_default_port = HeaderMap::new();
        same_default_port.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://app.example.com:443"),
        );
        assert!(validate_webtransport_origin(
            &same_default_port,
            Some(&default_port_auth),
            None,
            &[]
        ));

        // Cross-origin and duplicate Origin headers are rejected.
        let mut cross = HeaderMap::new();
        cross.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example.com"),
        );
        assert!(!validate_webtransport_origin(
            &cross,
            Some(&authority),
            None,
            &[]
        ));

        let mut dup = HeaderMap::new();
        dup.append(
            header::ORIGIN,
            HeaderValue::from_static("https://app.example.com:8443"),
        );
        dup.append(
            header::ORIGIN,
            HeaderValue::from_static("https://app.example.com:8443"),
        );
        assert!(!validate_webtransport_origin(
            &dup,
            Some(&authority),
            None,
            &[]
        ));

        // Configured CORS allowlist requires a matching Origin and rejects absent Origin.
        let cors = CorsOffloadConfig {
            allow_origins: vec!["https://trusted.example.com".to_string()],
            ..CorsOffloadConfig::default()
        }
        .compile();
        assert!(!validate_webtransport_origin(
            &empty,
            Some(&authority),
            Some(&cors),
            &[]
        ));
        let mut allowed = HeaderMap::new();
        allowed.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://trusted.example.com"),
        );
        assert!(validate_webtransport_origin(
            &allowed,
            Some(&authority),
            Some(&cors),
            &[]
        ));
        assert!(!validate_webtransport_origin(
            &cross,
            Some(&authority),
            Some(&cors),
            &[]
        ));

        // Plaintext http:// scheme downgrade is rejected against HTTPS HTTP/3 authorities.
        for (raw_origin, raw_auth) in [
            ("http://app.example.com:8443", "app.example.com:8443"),
            ("http://app.example.com", "app.example.com"),
            ("http://app.example.com:80", "app.example.com"),
            ("https://app.example.com:80", "app.example.com"),
            ("https://app.example.com:", "app.example.com"),
            ("https://user:pass@app.example.com", "app.example.com"),
            ("https://app.example.com", "user:pass@app.example.com"),
            ("https://[::1]garbage", "[::1]"),
            ("https://[::1]:abc", "[::1]"),
            ("https://[::1]:", "[::1]"),
            ("https://[::1]:99999", "[::1]:99999"),
            ("https://[::1]:123456", "[::1]"),
            ("https://[::1]", "[::1]evil"),
            ("https://[::1]", "user:pass@[::1]"),
            ("https:// app.example.com", "app.example.com"),
        ] {
            assert!(
                !origin_matches_authority(raw_origin, raw_auth),
                "expected reject for origin={raw_origin:?} authority={raw_auth:?}"
            );
        }

        for (raw_origin, raw_auth) in [
            ("https://app.example.com:443", "app.example.com"),
            ("HTTPS://APP.EXAMPLE.COM", "app.example.com:443"),
            ("https://[::1]:443", "[::1]"),
            ("https://[::1]", "[::1]:443"),
            ("https://[::1]:8443", "[::1]:8443"),
        ] {
            assert!(
                origin_matches_authority(raw_origin, raw_auth),
                "expected match for origin={raw_origin:?} authority={raw_auth:?}"
            );
        }

        // Explicit ws_allowed_origins takes precedence over permissive REST CORS ["*"].
        let wildcard_cors = CorsOffloadConfig {
            allow_origins: vec!["*".to_string()],
            allow_credentials: false,
            ..CorsOffloadConfig::default()
        }
        .compile();
        let ws_only = vec!["https://ws.example.com".to_string()];
        let mut ws_ok = HeaderMap::new();
        ws_ok.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://ws.example.com"),
        );
        assert!(validate_webtransport_origin(
            &ws_ok,
            Some(&authority),
            Some(&wildcard_cors),
            &ws_only
        ));
        assert!(!validate_webtransport_origin(
            &cross,
            Some(&authority),
            Some(&wildcard_cors),
            &ws_only
        ));
        assert!(!validate_webtransport_origin(
            &empty,
            Some(&authority),
            Some(&wildcard_cors),
            &ws_only
        ));

        // Wildcard CORS without credentials allows absent Origin when ws_allowed_origins is empty.
        assert!(validate_webtransport_origin(
            &empty,
            Some(&authority),
            Some(&wildcard_cors),
            &[]
        ));
        assert!(validate_webtransport_origin(
            &cross,
            Some(&authority),
            Some(&wildcard_cors),
            &[]
        ));

        // Wildcard CORS with credentials fails closed for both absent and present Origin.
        let wildcard_cors_creds = CorsOffloadConfig {
            allow_origins: vec!["*".to_string()],
            allow_credentials: true,
            ..CorsOffloadConfig::default()
        }
        .compile();
        assert!(!validate_webtransport_origin(
            &empty,
            Some(&authority),
            Some(&wildcard_cors_creds),
            &[]
        ));
        assert!(!validate_webtransport_origin(
            &cross,
            Some(&authority),
            Some(&wildcard_cors_creds),
            &[]
        ));
    }
}
