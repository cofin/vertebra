//! Hyper HTTP/1.1 + HTTP/2 (+ optional TLS) Delta Sharing REST server implementing all 8
//! protocol endpoints and progressive NDJSON `/query` streaming.

use std::convert::Infallible;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use _storage::signing::validate_expires_in_secs;
use bytes::Bytes;
use http::header::{CONTENT_TYPE, HeaderName, HeaderValue, WWW_AUTHENTICATE};
use http::{HeaderMap, Method, Request, Response, StatusCode, Uri};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc, watch};
use vertebra_core::util::percent_decode_strict;
use vertebra_http::body::{BoxError, HttpResponse, boxed_body, full_body};
use vertebra_http::tls::TlsAcceptor;

use super::auth::DeltaSharingAuth;
use super::presign::PresignBackend;
use super::protocol::{
    DeltaSharingError, FileAction, FileLine, MetadataLine, PageRequest, ProtocolLine,
    ShareEnvelope, TableQueryRequest,
};
use super::traits::ShareTableProvider;

/// Default maximum `/query` JSON request body size (`1 MiB`).
pub const DEFAULT_MAX_REQUEST_BODY_BYTES: usize = 1024 * 1024;
/// Default presigned URL TTL (`900` seconds = 15 minutes).
pub const DEFAULT_PRESIGN_TTL_SECS: u64 = 900;
/// Default TLS handshake timeout (`10` seconds).
pub const DEFAULT_TLS_HANDSHAKE_TIMEOUT_SECS: u64 = 10;
/// Default HTTP/1.1 header read timeout (`30` seconds).
pub const DEFAULT_HEADER_READ_TIMEOUT_SECS: u64 = 30;
/// Default HTTP request body read timeout (`30` seconds).
pub const DEFAULT_BODY_READ_TIMEOUT_SECS: u64 = 30;

const DELTA_TABLE_VERSION_HEADER: HeaderName = HeaderName::from_static("delta-table-version");
const CONTENT_TYPE_JSON: &str = "application/json; charset=utf-8";
const CONTENT_TYPE_NDJSON: &str = "application/x-ndjson; charset=utf-8";

struct FallibleFrameStream {
    rx: mpsc::Receiver<Result<Frame<Bytes>, BoxError>>,
}

impl Body for FallibleFrameStream {
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.rx.poll_recv(cx)
    }
}

/// Runtime configuration for [`DeltaSharingServer`].
#[derive(Clone)]
pub struct DeltaSharingConfig {
    /// Socket address to bind (`host:port`, port `0` selects an ephemeral OS port).
    pub bind: SocketAddr,
    /// Optional TLS acceptor for HTTPS serving.
    pub tls: Option<TlsAcceptor>,
    /// Optional URL path prefix (e.g. `"/delta-sharing"`; empty serves at root `/shares`).
    pub path_prefix: String,
    /// Lifetime in seconds for presigned file URLs (`1..=604_800`).
    pub presign_ttl_secs: u64,
    /// Maximum allowed `/query` JSON body size in bytes (default `1 MiB`).
    pub max_request_body_bytes: usize,
    /// Maximum concurrent client TCP connections.
    pub max_connections: usize,
    /// Maximum time allowed for the TLS handshake (default `10s`).
    pub tls_handshake_timeout: Duration,
    /// Maximum time allowed for reading HTTP/1.1 request headers (default `30s`).
    pub header_read_timeout: Duration,
    /// Maximum time allowed for reading an inbound HTTP request body (default `30s`).
    pub body_read_timeout: Duration,
}

impl fmt::Debug for DeltaSharingConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeltaSharingConfig")
            .field("bind", &self.bind)
            .field("tls_enabled", &self.tls.is_some())
            .field("path_prefix", &self.path_prefix)
            .field("presign_ttl_secs", &self.presign_ttl_secs)
            .field("max_request_body_bytes", &self.max_request_body_bytes)
            .field("max_connections", &self.max_connections)
            .field("tls_handshake_timeout", &self.tls_handshake_timeout)
            .field("header_read_timeout", &self.header_read_timeout)
            .field("body_read_timeout", &self.body_read_timeout)
            .finish()
    }
}

impl Default for DeltaSharingConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
            tls: None,
            path_prefix: String::new(),
            presign_ttl_secs: DEFAULT_PRESIGN_TTL_SECS,
            max_request_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
            max_connections: 1024,
            tls_handshake_timeout: Duration::from_secs(DEFAULT_TLS_HANDSHAKE_TIMEOUT_SECS),
            header_read_timeout: Duration::from_secs(DEFAULT_HEADER_READ_TIMEOUT_SECS),
            body_read_timeout: Duration::from_secs(DEFAULT_BODY_READ_TIMEOUT_SECS),
        }
    }
}

pub(crate) struct DeltaSharingShared {
    config: DeltaSharingConfig,
    normalized_prefix: String,
    auth: DeltaSharingAuth,
    provider: Arc<dyn ShareTableProvider>,
    presign: Arc<PresignBackend>,
    conn_semaphore: Arc<Semaphore>,
}

/// Delta Sharing REST Protocol HTTP/1.1 + HTTP/2 server.
pub struct DeltaSharingServer {
    listener: std::net::TcpListener,
    local_addr: SocketAddr,
    shared: Arc<DeltaSharingShared>,
}

impl fmt::Debug for DeltaSharingServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeltaSharingServer")
            .field("local_addr", &self.local_addr)
            .field("config", &self.shared.config)
            .finish()
    }
}

fn normalize_prefix(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() || trimmed == "/" {
        String::new()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

impl DeltaSharingServer {
    /// Validate `config` and construct an in-process router handle without binding a TCP port.
    ///
    /// Useful for hermetic unit/integration tests that dispatch HTTP requests directly.
    pub fn build_service(
        config: DeltaSharingConfig,
        auth: DeltaSharingAuth,
        provider: Arc<dyn ShareTableProvider>,
        presign: Arc<PresignBackend>,
    ) -> Result<DeltaSharingService, DeltaSharingError> {
        let shared = build_shared(config, auth, provider, presign)?;
        Ok(DeltaSharingService { shared })
    }

    /// Bind a new [`DeltaSharingServer`] to `config.bind` without yet starting the accept loop.
    pub fn bind(
        config: DeltaSharingConfig,
        auth: DeltaSharingAuth,
        provider: Arc<dyn ShareTableProvider>,
        presign: Arc<PresignBackend>,
    ) -> Result<Self, DeltaSharingError> {
        let bind_addr = config.bind;
        let shared = build_shared(config, auth, provider, presign)?;
        let listener = std::net::TcpListener::bind(bind_addr).map_err(|err| {
            DeltaSharingError::Internal(format!("failed to bind Delta Sharing listener: {err}"))
        })?;
        listener.set_nonblocking(true).map_err(|err| {
            DeltaSharingError::Internal(format!(
                "failed to set Delta Sharing listener nonblocking: {err}"
            ))
        })?;
        let local_addr = listener.local_addr().map_err(|err| {
            DeltaSharingError::Internal(format!(
                "failed to read Delta Sharing listener local_addr: {err}"
            ))
        })?;
        Ok(Self {
            listener,
            local_addr,
            shared,
        })
    }

    /// Return the bound local socket address (useful when binding to port `0`).
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local_addr)
    }

    /// Run the async HTTP/1.1 + HTTP/2 accept loop until `shutdown` transitions to `true` or is dropped.
    pub async fn serve(self, mut shutdown: watch::Receiver<bool>) -> Result<(), DeltaSharingError> {
        let listener = TcpListener::from_std(self.listener).map_err(|err| {
            DeltaSharingError::Internal(format!("failed to adopt Delta Sharing TcpListener: {err}"))
        })?;
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let (stream, peer_addr) = match accept_res {
                        Ok(pair) => pair,
                        Err(err) => {
                            tracing::warn!(error = %err, "delta-sharing accept failed");
                            continue;
                        }
                    };
                    let Ok(permit) = Arc::clone(&self.shared.conn_semaphore).try_acquire_owned() else {
                        tracing::warn!(%peer_addr, "delta-sharing connection rejected: max_connections reached");
                        drop(stream);
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    let shared = Arc::clone(&self.shared);
                    tokio::spawn(async move {
                        let _permit = permit;
                        let mut builder = AutoConnBuilder::new(TokioExecutor::new());
                        builder
                            .http1()
                            .timer(TokioTimer::new())
                            .header_read_timeout(shared.config.header_read_timeout);
                        if let Some(acceptor) = shared.config.tls.clone() {
                            match tokio::time::timeout(
                                shared.config.tls_handshake_timeout,
                                acceptor.accept(stream),
                            )
                            .await
                            {
                                Ok(Ok(tls_stream)) => {
                                    let svc_shared = Arc::clone(&shared);
                                    let service = service_fn(move |req: Request<Incoming>| {
                                        let st = Arc::clone(&svc_shared);
                                        async move {
                                            Ok::<_, Infallible>(handle_incoming_request(st, req).await)
                                        }
                                    });
                                    let _ = builder
                                        .serve_connection(TokioIo::new(tls_stream), service)
                                        .await;
                                }
                                Ok(Err(err)) => {
                                    tracing::debug!(%peer_addr, error = %err, "delta-sharing TLS handshake failed");
                                }
                                Err(_) => {
                                    tracing::debug!(%peer_addr, "delta-sharing TLS handshake timed out");
                                }
                            }
                        } else {
                            let svc_shared = Arc::clone(&shared);
                            let service = service_fn(move |req: Request<Incoming>| {
                                let st = Arc::clone(&svc_shared);
                                async move {
                                    Ok::<_, Infallible>(handle_incoming_request(st, req).await)
                                }
                            });
                            let _ = builder
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        }
                    });
                }
            }
        }
        Ok(())
    }
}

/// In-process Delta Sharing HTTP request dispatcher for hermetic non-socket tests.
#[derive(Clone)]
pub struct DeltaSharingService {
    shared: Arc<DeltaSharingShared>,
}

impl DeltaSharingService {
    /// Dispatch a single HTTP request and return the resulting [`HttpResponse`].
    pub async fn handle(
        &self,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> HttpResponse {
        dispatch_request(Arc::clone(&self.shared), method, uri, headers, body).await
    }
}

fn build_shared(
    config: DeltaSharingConfig,
    auth: DeltaSharingAuth,
    provider: Arc<dyn ShareTableProvider>,
    presign: Arc<PresignBackend>,
) -> Result<Arc<DeltaSharingShared>, DeltaSharingError> {
    validate_expires_in_secs(config.presign_ttl_secs).map_err(|err| {
        DeltaSharingError::bad_request("INVALID_PARAMETER_VALUE", err.to_string())
    })?;
    if config.max_connections == 0 {
        return Err(DeltaSharingError::bad_request(
            "INVALID_PARAMETER_VALUE",
            "max_connections must be >= 1",
        ));
    }
    if config.max_request_body_bytes < 64 {
        return Err(DeltaSharingError::bad_request(
            "INVALID_PARAMETER_VALUE",
            "max_request_body_bytes must be >= 64",
        ));
    }
    if config.tls_handshake_timeout.is_zero()
        || config.header_read_timeout.is_zero()
        || config.body_read_timeout.is_zero()
    {
        return Err(DeltaSharingError::bad_request(
            "INVALID_PARAMETER_VALUE",
            "Delta Sharing timeouts must be > 0",
        ));
    }
    if let DeltaSharingAuth::Profile(profile) = &auth {
        profile.validate_structure()?;
    }
    let normalized_prefix = normalize_prefix(&config.path_prefix);
    let max_connections = config.max_connections;
    Ok(Arc::new(DeltaSharingShared {
        config,
        normalized_prefix,
        auth,
        provider,
        presign,
        conn_semaphore: Arc::new(Semaphore::new(max_connections)),
    }))
}

async fn handle_incoming_request(
    shared: Arc<DeltaSharingShared>,
    req: Request<Incoming>,
) -> HttpResponse {
    let (parts, mut incoming) = req.into_parts();
    let max_bytes = shared.config.max_request_body_bytes;
    let body_res = tokio::time::timeout(shared.config.body_read_timeout, async {
        let mut body = Vec::new();
        while let Some(frame_res) = incoming.frame().await {
            match frame_res {
                Ok(frame) => {
                    if let Ok(data) = frame.into_data() {
                        if body.len().saturating_add(data.len()) > max_bytes {
                            return Err(DeltaSharingError::PayloadTooLarge(format!(
                                "request body exceeds {max_bytes}-byte limit"
                            )));
                        }
                        body.extend_from_slice(&data);
                    }
                }
                Err(_) => {
                    return Err(DeltaSharingError::bad_request(
                        "INVALID_REQUEST",
                        "failed to read request body",
                    ));
                }
            }
        }
        Ok(body)
    })
    .await;
    let body = match body_res {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(err)) => return error_response(&err),
        Err(_) => {
            return error_response(&DeltaSharingError::RequestTimeout(
                "timed out reading request body".to_string(),
            ));
        }
    };
    dispatch_request(
        shared,
        parts.method,
        parts.uri,
        parts.headers,
        Bytes::from(body),
    )
    .await
}

async fn dispatch_request(
    shared: Arc<DeltaSharingShared>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> HttpResponse {
    if body.len() > shared.config.max_request_body_bytes {
        return error_response(&DeltaSharingError::PayloadTooLarge(format!(
            "request body exceeds {}-byte limit",
            shared.config.max_request_body_bytes
        )));
    }

    let principal = match shared.auth.authenticate(&headers).await {
        Ok(p) => p,
        Err(err) => return error_response(&err),
    };

    let raw_path = uri.path();
    let relative_path = if shared.normalized_prefix.is_empty() {
        raw_path
    } else if let Some(rest) = raw_path.strip_prefix(shared.normalized_prefix.as_str()) {
        if rest.is_empty() || rest.starts_with('/') {
            rest
        } else {
            return error_response(&DeltaSharingError::NotFound("route not found".to_string()));
        }
    } else {
        return error_response(&DeltaSharingError::NotFound("route not found".to_string()));
    };

    let trimmed = relative_path.trim_matches('/');
    if trimmed.is_empty() {
        return error_response(&DeltaSharingError::NotFound("route not found".to_string()));
    }
    let raw_segments: Vec<&str> = trimmed.split('/').collect();

    let result = match (method, raw_segments.as_slice()) {
        (Method::GET, ["shares"]) => {
            let page = match parse_page_request(uri.query()) {
                Ok(p) => p,
                Err(err) => return error_response(&err),
            };
            shared
                .provider
                .list_shares(&principal, page)
                .await
                .and_then(|resp| json_response(&resp))
        }
        (Method::GET, ["shares", share_raw]) => {
            let share = match decode_segment(share_raw, "share") {
                Ok(s) => s,
                Err(err) => return error_response(&err),
            };
            shared
                .provider
                .get_share(&principal, &share)
                .await
                .and_then(|s| json_response(&ShareEnvelope { share: &s }))
        }
        (Method::GET, ["shares", share_raw, "schemas"]) => {
            let share = match decode_segment(share_raw, "share") {
                Ok(s) => s,
                Err(err) => return error_response(&err),
            };
            let page = match parse_page_request(uri.query()) {
                Ok(p) => p,
                Err(err) => return error_response(&err),
            };
            shared
                .provider
                .list_schemas(&principal, &share, page)
                .await
                .and_then(|resp| json_response(&resp))
        }
        (Method::GET, ["shares", share_raw, "all-tables"]) => {
            let share = match decode_segment(share_raw, "share") {
                Ok(s) => s,
                Err(err) => return error_response(&err),
            };
            let page = match parse_page_request(uri.query()) {
                Ok(p) => p,
                Err(err) => return error_response(&err),
            };
            shared
                .provider
                .list_all_tables(&principal, &share, page)
                .await
                .and_then(|resp| json_response(&resp))
        }
        (Method::GET, ["shares", share_raw, "schemas", schema_raw, "tables"]) => {
            let (share, schema) = match (
                decode_segment(share_raw, "share"),
                decode_segment(schema_raw, "schema"),
            ) {
                (Ok(s), Ok(sc)) => (s, sc),
                (Err(e), _) | (_, Err(e)) => return error_response(&e),
            };
            let page = match parse_page_request(uri.query()) {
                Ok(p) => p,
                Err(err) => return error_response(&err),
            };
            shared
                .provider
                .list_tables(&principal, &share, &schema, page)
                .await
                .and_then(|resp| json_response(&resp))
        }
        (
            Method::GET,
            [
                "shares",
                share_raw,
                "schemas",
                schema_raw,
                "tables",
                table_raw,
                "version",
            ],
        ) => {
            let (share, schema, table) = match decode_table_path(share_raw, schema_raw, table_raw) {
                Ok(t) => t,
                Err(err) => return error_response(&err),
            };
            let starting_timestamp = parse_query_param(uri.query(), "startingTimestamp");
            shared
                .provider
                .table_version(
                    &principal,
                    &share,
                    &schema,
                    &table,
                    starting_timestamp.as_deref(),
                )
                .await
                .and_then(|version| {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(DELTA_TABLE_VERSION_HEADER, version.to_string())
                        .body(full_body(Bytes::new()))
                        .map_err(|_| {
                            DeltaSharingError::Internal(
                                "failed to construct version response".to_string(),
                            )
                        })
                })
        }
        (
            Method::GET,
            [
                "shares",
                share_raw,
                "schemas",
                schema_raw,
                "tables",
                table_raw,
                "metadata",
            ],
        ) => {
            let (share, schema, table) = match decode_table_path(share_raw, schema_raw, table_raw) {
                Ok(t) => t,
                Err(err) => return error_response(&err),
            };
            shared
                .provider
                .table_metadata(&principal, &share, &schema, &table)
                .await
                .and_then(|meta| {
                    let mut buf = Vec::with_capacity(512);
                    encode_ndjson_line(
                        &ProtocolLine {
                            protocol: &meta.protocol,
                        },
                        &mut buf,
                    )?;
                    encode_ndjson_line(
                        &MetadataLine {
                            meta_data: &meta.metadata,
                        },
                        &mut buf,
                    )?;
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(CONTENT_TYPE, CONTENT_TYPE_NDJSON)
                        .header(DELTA_TABLE_VERSION_HEADER, meta.version.to_string())
                        .body(full_body(Bytes::from(buf)))
                        .map_err(|_| {
                            DeltaSharingError::Internal(
                                "failed to construct metadata response".to_string(),
                            )
                        })
                })
        }
        (
            Method::POST,
            [
                "shares",
                share_raw,
                "schemas",
                schema_raw,
                "tables",
                table_raw,
                "query",
            ],
        ) => {
            let (share, schema, table) = match decode_table_path(share_raw, schema_raw, table_raw) {
                Ok(t) => t,
                Err(err) => return error_response(&err),
            };
            let query_req = if body.is_empty() {
                TableQueryRequest::default()
            } else {
                match serde_json::from_slice::<TableQueryRequest>(&body) {
                    Ok(q) => q,
                    Err(err) => {
                        return error_response(&DeltaSharingError::bad_request(
                            "INVALID_PARAMETER_VALUE",
                            format!("invalid query JSON body: {err}"),
                        ));
                    }
                }
            };
            if let Err(err) = query_req.validate() {
                return error_response(&err);
            }
            let suppress_files = query_req.limit_hint == Some(0);
            let query_res = match shared
                .provider
                .query_table(&principal, &share, &schema, &table, query_req)
                .await
            {
                Ok(r) => r,
                Err(err) => return error_response(&err),
            };

            let mut header_lines = Vec::with_capacity(512);
            if let Err(err) = encode_ndjson_line(
                &ProtocolLine {
                    protocol: &query_res.protocol,
                },
                &mut header_lines,
            )
            .and_then(|()| {
                encode_ndjson_line(
                    &MetadataLine {
                        meta_data: &query_res.metadata,
                    },
                    &mut header_lines,
                )
            }) {
                return error_response(&err);
            }

            if suppress_files || query_res.files.is_empty() {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, CONTENT_TYPE_NDJSON)
                    .header(DELTA_TABLE_VERSION_HEADER, query_res.version.to_string())
                    .body(full_body(Bytes::from(header_lines)))
                    .map_err(|_| {
                        DeltaSharingError::Internal(
                            "failed to construct empty query response".to_string(),
                        )
                    })
            } else {
                let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, BoxError>>(16);
                let presign = Arc::clone(&shared.presign);
                let ttl_secs = shared.config.presign_ttl_secs;
                let files = query_res.files;
                tokio::spawn(async move {
                    if tx
                        .send(Ok(Frame::data(Bytes::from(header_lines))))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    for desc in files {
                        let (url, exp_ms) = match presign
                            .presign_get(&desc.object_path, ttl_secs)
                            .await
                        {
                            Ok(pair) => pair,
                            Err(err) => {
                                tracing::warn!(
                                    file_id = %desc.id,
                                    error = %err,
                                    "delta-sharing presign failed for table file; aborting stream"
                                );
                                let _ = tx.send(Err(Box::new(err))).await;
                                break;
                            }
                        };
                        let action = FileAction {
                            url,
                            id: desc.id,
                            partition_values: desc.partition_values,
                            size: desc.size,
                            stats: desc.stats,
                            timestamp: desc.timestamp,
                            version: desc.version,
                            expiration_timestamp: Some(exp_ms),
                        };
                        let mut line = Vec::with_capacity(256);
                        if let Err(err) = encode_ndjson_line(&FileLine { file: &action }, &mut line)
                        {
                            let _ = tx.send(Err(Box::new(err))).await;
                            break;
                        }
                        if tx.send(Ok(Frame::data(Bytes::from(line)))).await.is_err() {
                            break;
                        }
                    }
                });
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, CONTENT_TYPE_NDJSON)
                    .header(DELTA_TABLE_VERSION_HEADER, query_res.version.to_string())
                    .body(boxed_body(FallibleFrameStream { rx }))
                    .map_err(|_| {
                        DeltaSharingError::Internal(
                            "failed to construct streaming query response".to_string(),
                        )
                    })
            }
        }
        _ => Err(DeltaSharingError::NotFound("route not found".to_string())),
    };

    match result {
        Ok(resp) => resp,
        Err(err) => error_response(&err),
    }
}

fn decode_segment(raw: &str, label: &str) -> Result<String, DeltaSharingError> {
    if raw.is_empty() {
        return Err(DeltaSharingError::bad_request(
            "INVALID_PARAMETER_VALUE",
            format!("{label} path segment must not be empty"),
        ));
    }
    let decoded = percent_decode_strict(raw).map_err(|_| {
        DeltaSharingError::bad_request(
            "INVALID_PARAMETER_VALUE",
            format!("invalid percent-encoding in {label} path segment"),
        )
    })?;
    let s = decoded.as_ref();
    if s.is_empty()
        || s == "."
        || s == ".."
        || s.chars().any(|c| c.is_control() || c == '/' || c == '\\')
    {
        return Err(DeltaSharingError::bad_request(
            "INVALID_PARAMETER_VALUE",
            format!("invalid characters in {label} path segment"),
        ));
    }
    Ok(s.to_string())
}

fn decode_table_path(
    share_raw: &str,
    schema_raw: &str,
    table_raw: &str,
) -> Result<(String, String, String), DeltaSharingError> {
    Ok((
        decode_segment(share_raw, "share")?,
        decode_segment(schema_raw, "schema")?,
        decode_segment(table_raw, "table")?,
    ))
}

fn parse_page_request(query: Option<&str>) -> Result<PageRequest, DeltaSharingError> {
    let mut max_results = None;
    let mut page_token = None;
    if let Some(q) = query {
        for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
            match k.as_ref() {
                "maxResults" => {
                    let parsed: u32 = v.parse().map_err(|_| {
                        DeltaSharingError::bad_request(
                            "INVALID_PARAMETER_VALUE",
                            "maxResults must be a positive integer",
                        )
                    })?;
                    if parsed == 0 {
                        return Err(DeltaSharingError::bad_request(
                            "INVALID_PARAMETER_VALUE",
                            "maxResults must be >= 1",
                        ));
                    }
                    max_results = Some(parsed);
                }
                "pageToken" if !v.is_empty() => {
                    page_token = Some(v.into_owned());
                }
                _ => {}
            }
        }
    }
    Ok(PageRequest {
        max_results,
        page_token,
    })
}

fn parse_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let q = query?;
    for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
        if k == key && !v.is_empty() {
            return Some(v.into_owned());
        }
    }
    None
}

fn encode_ndjson_line<T: serde::Serialize>(
    val: &T,
    out: &mut Vec<u8>,
) -> Result<(), DeltaSharingError> {
    serde_json::to_writer(&mut *out, val).map_err(|_| {
        DeltaSharingError::Internal("failed to serialize NDJSON action".to_string())
    })?;
    out.push(b'\n');
    Ok(())
}

fn json_response<T: serde::Serialize>(value: &T) -> Result<HttpResponse, DeltaSharingError> {
    let body = serde_json::to_vec(value).map_err(|_| {
        DeltaSharingError::Internal("failed to serialize JSON response".to_string())
    })?;
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, CONTENT_TYPE_JSON)
        .body(full_body(Bytes::from(body)))
        .map_err(|_| DeltaSharingError::Internal("failed to build JSON response".to_string()))
}

fn error_response(err: &DeltaSharingError) -> HttpResponse {
    let mut builder = Response::builder()
        .status(err.status_code())
        .header(CONTENT_TYPE, CONTENT_TYPE_JSON);
    if matches!(err, DeltaSharingError::Unauthenticated(_)) {
        builder = builder.header(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    builder
        .body(full_body(err.to_json_bytes()))
        .expect("static error HTTP response is always valid")
}
