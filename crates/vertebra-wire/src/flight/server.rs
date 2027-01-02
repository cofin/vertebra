//! Arrow Flight HTTP/2 server mounted onto `vertebra-http` streaming pass-through.

use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, Version, header};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tonic::codegen::Service as TonicService;
use vertebra_http::body::{HttpResponse, StreamingBody, boxed_body, full_body};
use vertebra_http::config::ServerConfig;
use vertebra_http::dispatcher::Dispatcher;
use vertebra_http::grpc::is_native_grpc_content_type;
use vertebra_http::routing::{RouteTable, Router};
use vertebra_http::server::{self, ServerState, StreamingRequestContext, StreamingService};
use vertebra_http::tls::TlsAcceptor;

use super::auth::FlightAuthProvider;
use super::error::FlightError;
use super::service::VertebraFlightService;
use super::traits::FlightBackend;

/// Canonical gRPC path prefix for Apache Arrow Flight (`FlightService`).
pub const FLIGHT_SERVICE_PATH_PREFIX: &str = "/arrow.flight.protocol.FlightService";

/// Default maximum inbound gRPC message size (`16 MiB`).
pub const DEFAULT_MAX_DECODING_MESSAGE_SIZE: usize = 16 * 1024 * 1024;
/// Default maximum outbound gRPC message size (`16 MiB`).
pub const DEFAULT_MAX_ENCODING_MESSAGE_SIZE: usize = 16 * 1024 * 1024;
/// Default bounded batch channel depth for streaming RPCs.
pub const DEFAULT_STREAM_BUFFER_BATCHES: usize = 4;
/// Default concurrent TCP connection ceiling.
pub const DEFAULT_MAX_CONNECTIONS: usize = 1024;

/// Runtime configuration for [`FlightServer`].
#[derive(Clone)]
pub struct FlightServerConfig {
    /// Socket address to bind (`host:port`; port `0` selects an ephemeral OS port).
    pub bind: SocketAddr,
    /// Optional `rustls` TLS/mTLS acceptor (should advertise `"h2"` ALPN).
    pub tls: Option<TlsAcceptor>,
    /// Enable cleartext HTTP/2 (`h2c` prior knowledge) when `tls` is `None`.
    pub enable_h2c: bool,
    /// Maximum decoded gRPC message size in bytes (default `16 MiB`).
    pub max_decoding_message_size: usize,
    /// Maximum encoded gRPC message size in bytes (default `16 MiB`).
    pub max_encoding_message_size: usize,
    /// Bounded batch channel depth for `DoGet`, `DoPut`, and `DoExchange` backpressure.
    pub stream_buffer_batches: usize,
    /// Maximum concurrent client TCP connections.
    pub max_connections: usize,
}

impl fmt::Debug for FlightServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightServerConfig")
            .field("bind", &self.bind)
            .field("tls_enabled", &self.tls.is_some())
            .field("enable_h2c", &self.enable_h2c)
            .field("max_decoding_message_size", &self.max_decoding_message_size)
            .field("max_encoding_message_size", &self.max_encoding_message_size)
            .field("stream_buffer_batches", &self.stream_buffer_batches)
            .field("max_connections", &self.max_connections)
            .finish()
    }
}

impl Default for FlightServerConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8815),
            tls: None,
            enable_h2c: false,
            max_decoding_message_size: DEFAULT_MAX_DECODING_MESSAGE_SIZE,
            max_encoding_message_size: DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
            stream_buffer_batches: DEFAULT_STREAM_BUFFER_BATCHES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
        }
    }
}

impl FlightServerConfig {
    /// Validate transport security and bounded-memory limits.
    pub fn validate(&self) -> Result<(), FlightError> {
        if self.tls.is_none() && !self.enable_h2c {
            return Err(FlightError::InvalidConfig(
                "FlightServer requires either tls or enable_h2c = true".to_owned(),
            ));
        }
        if self.max_decoding_message_size < 1024 {
            return Err(FlightError::InvalidConfig(
                "max_decoding_message_size must be >= 1024".to_owned(),
            ));
        }
        if self.max_encoding_message_size < 1024 {
            return Err(FlightError::InvalidConfig(
                "max_encoding_message_size must be >= 1024".to_owned(),
            ));
        }
        if self.stream_buffer_batches == 0 {
            return Err(FlightError::InvalidConfig(
                "stream_buffer_batches must be >= 1".to_owned(),
            ));
        }
        if self.max_connections == 0 {
            return Err(FlightError::InvalidConfig(
                "max_connections must be >= 1".to_owned(),
            ));
        }
        Ok(())
    }
}

/// [`StreamingService`] adapter wrapping a `tonic` [`FlightServiceServer`] with zero full-body
/// buffering and `StreamingRequestContext.peer_identity` propagation.
struct FlightStreamingService<T: FlightService> {
    server: FlightServiceServer<T>,
}

fn plain_http_error(status: StatusCode, detail: &'static str, allow_post: bool) -> HttpResponse {
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8");
    if allow_post {
        builder = builder.header(header::ALLOW, "POST");
    }
    builder
        .body(full_body(Bytes::from_static(detail.as_bytes())))
        .unwrap_or_else(|_| {
            let mut resp = Response::new(full_body(Bytes::new()));
            *resp.status_mut() = status;
            resp
        })
}

impl<T: FlightService + 'static> StreamingService for FlightStreamingService<T> {
    fn call(
        &self,
        mut req: Request<StreamingBody>,
    ) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>> {
        if req.version() != Version::HTTP_2 {
            return Box::pin(async {
                plain_http_error(
                    StatusCode::UPGRADE_REQUIRED,
                    "Arrow Flight requires HTTP/2",
                    false,
                )
            });
        }
        if req.method() != Method::POST {
            return Box::pin(async {
                plain_http_error(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "Arrow Flight requires HTTP POST",
                    true,
                )
            });
        }
        let valid_ct = req
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(is_native_grpc_content_type);
        if !valid_ct {
            return Box::pin(async {
                plain_http_error(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "Arrow Flight requires a native gRPC content-type",
                    false,
                )
            });
        }
        if let Some(peer_identity) = req
            .extensions()
            .get::<StreamingRequestContext>()
            .and_then(|ctx| ctx.peer_identity.clone())
        {
            req.extensions_mut().insert(peer_identity);
        }
        let mut svc = self.server.clone();
        Box::pin(async move {
            match svc.call(req).await {
                Ok(resp) => resp.map(boxed_body),
                Err(infallible) => match infallible {},
            }
        })
    }
}

/// Arrow Flight / Flight SQL server hosted directly on `vertebra-http`'s streaming HTTP/2 stack.
pub struct FlightServer {
    listener: std::net::TcpListener,
    local_addr: SocketAddr,
    state: ServerState,
    config: FlightServerConfig,
}

impl fmt::Debug for FlightServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightServer")
            .field("local_addr", &self.local_addr)
            .field("config", &self.config)
            .finish()
    }
}

impl FlightServer {
    /// Wrap any `arrow-flight` [`FlightService`] into a `vertebra-http` [`StreamingService`]
    /// without binding a TCP port (useful for in-process testing or custom server mounting).
    pub fn build_streaming_service<T: FlightService + 'static>(
        config: &FlightServerConfig,
        service: T,
    ) -> Result<Arc<dyn StreamingService>, FlightError> {
        config.validate()?;
        let grpc_server = FlightServiceServer::new(service)
            .max_decoding_message_size(config.max_decoding_message_size)
            .max_encoding_message_size(config.max_encoding_message_size);
        Ok(Arc::new(FlightStreamingService {
            server: grpc_server,
        }))
    }

    /// Bind a [`FlightServer`] backed by any [`FlightService`] implementation (core Flight or
    /// Flight SQL) onto `config.bind`.
    pub fn bind<T: FlightService + 'static>(
        config: FlightServerConfig,
        service: T,
    ) -> Result<Self, FlightError> {
        let streaming_service = Self::build_streaming_service(&config, service)?;
        let listener = std::net::TcpListener::bind(config.bind).map_err(|err| {
            FlightError::Internal(format!("failed to bind Arrow Flight listener: {err}"))
        })?;
        listener.set_nonblocking(true).map_err(|err| {
            FlightError::Internal(format!(
                "failed to set Arrow Flight listener nonblocking: {err}"
            ))
        })?;
        let local_addr = listener.local_addr().map_err(|err| {
            FlightError::Internal(format!(
                "failed to read Arrow Flight listener local_addr: {err}"
            ))
        })?;

        let http_cfg = Arc::new(ServerConfig {
            bind: local_addr,
            tls: None,
            jwks: None,
            enable_h2c_prior_knowledge: config.enable_h2c,
            max_connections: config.max_connections,
            max_grpc_message_size: config
                .max_decoding_message_size
                .max(config.max_encoding_message_size),
            h2_keep_alive_interval_ms: Some(30_000),
            keepalive_timeout: Duration::from_secs(300),
            drain_timeout: Duration::from_secs(2),
            ..ServerConfig::default()
        });
        let router = Arc::new(
            Router::from_table(RouteTable::new())
                .map_err(|err| FlightError::Internal(format!("failed to init router: {err}")))?,
        );
        let (dispatcher_raw, _batch_rx) = Dispatcher::new_direct(1);
        let dispatcher = Arc::new(dispatcher_raw);
        let (collector_tx, _collector_rx) = mpsc::channel(1);
        let mut state = ServerState::new(router, dispatcher, http_cfg, vec![collector_tx])
            .with_streaming_service(FLIGHT_SERVICE_PATH_PREFIX, streaming_service);
        if let Some(acceptor) = config.tls.clone() {
            state = state.with_tls_acceptor(acceptor);
        }

        Ok(Self {
            listener,
            local_addr,
            state,
            config,
        })
    }

    /// Convenience constructor binding a [`FlightBackend`] + [`FlightAuthProvider`] directly.
    pub fn bind_backend<B: FlightBackend + 'static>(
        config: FlightServerConfig,
        backend: Arc<B>,
        auth: Arc<dyn FlightAuthProvider>,
    ) -> Result<Self, FlightError> {
        let service = VertebraFlightService::new(backend, auth).with_limits(
            config.stream_buffer_batches,
            config.max_decoding_message_size,
            config.max_encoding_message_size,
        );
        Self::bind(config, service)
    }

    /// Return the bound local socket address (useful when binding to port `0`).
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local_addr)
    }

    /// Serve Arrow Flight HTTP/2 traffic via `vertebra-http` until `shutdown` becomes `true` or
    /// the sender is dropped.
    pub async fn serve(self, mut shutdown: watch::Receiver<bool>) -> Result<(), FlightError> {
        let listener = TcpListener::from_std(self.listener).map_err(|err| {
            FlightError::Internal(format!("failed to adopt Arrow Flight TcpListener: {err}"))
        })?;
        server::run_with_listener_state(listener, self.state, async move {
            if *shutdown.borrow() {
                return;
            }
            while shutdown.changed().await.is_ok() {
                if *shutdown.borrow() {
                    break;
                }
            }
        })
        .await
        .map_err(|err| FlightError::Internal(err.to_string()))
    }
}
