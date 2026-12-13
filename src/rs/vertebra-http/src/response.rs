//! Response construction and the top-level request dispatch function.
//!
//! `handle_with_peer_shard` and `handle_tls_with_peer_shard` are the `service_fn` targets for
//! plain and TLS connections.

use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::HeaderName;
use http::uri::PathAndQuery;
use http::{HeaderMap, HeaderValue, Method, Response, StatusCode, header};
use http_body_util::Either;
use hyper::Request;
use hyper::body::{Body, Incoming};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::sync::oneshot;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::Role;
use tracing::{debug, warn};

use vertebra_core::transport::{
    MAX_CUSTOM_METHOD_LEN, METHOD_TAG_CUSTOM, encode_headers_compact, iter_raw_headers,
    method_tag_from_str,
};

use crate::access_log::{
    AccessLogEntry, AccessLogger, StructuredLogContext, extract_request_id, extract_trace_context,
};
use crate::asgi_ws::handle_asgi_websocket_upgrade;
use crate::assets::{AssetBody, StaticAssetResponse, stream_file};
use crate::backpressure::{
    BackpressureController, BackpressureMetricsSnapshot, CircuitState, RejectionReason,
};
use crate::batcher::{PendingRequest, PendingResponse, http_version_tag};
use crate::compression::CompressionOffloadConfig;
use crate::config::AllowedHostDecision;
use crate::cors::CompiledCorsOffload;
use crate::discovery::DiscoveryOutcome;
use crate::dispatcher::{BridgeCorrelation, DispatchBackend, ShmDispatcher, ShmTargetError};
use crate::grpc::{
    GRPC_HEADER_LEN, GrpcError, GrpcStatus, GrpcWireFormat, build_grpc_trailers_only_response,
    parse_grpc_timeout,
};
use crate::health::HealthState;
use crate::hmr;
use crate::mcp_bridge::extract_mcp_observability_headers;
use crate::multipart::parse_multipart_body;
use crate::payload::{
    PayloadError, collect_bounded_body, decode_buffered_body, is_active_content_encoding,
};
use crate::pubsub::is_private_topic;
use crate::realtime::handle_realtime_upgrade;
use crate::routing::{DISCOVERY_HANDLER_ID, RouteResolution, ZPAGES_HANDLER_ID};
use crate::server::{ServerState, StaticAssetMount};
use crate::tls::ClientIdentity;
use crate::ws_mount::{
    WebSocketHandshakeDecision, WsConfig, WsIncoming, WsOutgoing, build_handshake_response,
    client_offers_permessage_deflate, is_h2_websocket_connect_parts, is_websocket_upgrade_parts,
    negotiate_subprotocol, run_ws_connection, validate_origin,
};
use crate::zpages::{
    WorkerZPageOutcome, ZPAGES_REQUEST_TIMEOUT, ZPagesRequest, json_response,
    merge_shm_zpages_responses,
};

/// Path for the backpressure-aware health endpoint. Always returns 200 so
/// that load balancers can probe it even when the controller is
/// saturated or the circuit is open.
const HEALTH_PATH: &str = "/__vertebra/health";
const HDR_MCP_METHOD: HeaderName = HeaderName::from_static("x-mcp-method");
const HDR_MCP_NAME: HeaderName = HeaderName::from_static("x-mcp-name");

pub use crate::body::{FrameReceiver, HttpResponse, ResponseBody, full_body, stream_body};

enum RequestBodySource {
    Incoming(Incoming),
    Buffered(Bytes),
}

/// Top-level request handler pinned to a per-connection collector shard.
pub async fn handle_with_peer_shard(
    req: Request<Incoming>,
    peer: SocketAddr,
    collector_shard: usize,
    state: Arc<ServerState>,
) -> Result<HttpResponse, Infallible> {
    handle_with_peer_inner(req, peer, collector_shard, false, None, state).await
}

/// Top-level request handler for a TLS connection pinned to a per-connection collector shard.
///
/// Requests carry [`vertebra_core::protocol::flags::TLS`], so Python sees `https`/`wss`.
#[cfg(feature = "tls")]
pub(crate) async fn handle_tls_with_peer_shard(
    req: Request<Incoming>,
    peer: SocketAddr,
    collector_shard: usize,
    peer_identity: Option<Arc<ClientIdentity>>,
    state: Arc<ServerState>,
) -> Result<HttpResponse, Infallible> {
    handle_with_peer_inner(req, peer, collector_shard, true, peer_identity, state).await
}

async fn handle_with_peer_inner(
    mut req: Request<Incoming>,
    peer: SocketAddr,
    collector_shard: usize,
    secure: bool,
    peer_identity: Option<Arc<ClientIdentity>>,
    state: Arc<ServerState>,
) -> Result<HttpResponse, Infallible> {
    if state.config.dev_mode && state.hmr.handles_path(req.uri().path()) {
        let hmr_resp = hmr::handle(req, state).await;
        let (parts, body) = hmr_resp.into_parts();
        return Ok(Response::from_parts(parts, Either::Left(body)));
    }
    let on_upgrade = (req.headers().contains_key(header::UPGRADE)
        || is_h2_websocket_connect_parts(
            req.method(),
            req.version(),
            req.headers(),
            req.extensions(),
        ))
    .then(|| hyper::upgrade::on(&mut req));
    let (parts, body) = req.into_parts();
    dispatch_request(
        parts,
        RequestBodySource::Incoming(body),
        on_upgrade,
        peer,
        Some(collector_shard),
        secure,
        peer_identity,
        state,
    )
    .await
}

/// Shared ingress request handler for protocols supplying pre-buffered request bodies (HTTP/3 QUIC).
///
/// HTTP/3 always runs over TLS, so every request carries [`vertebra_core::protocol::flags::TLS`].
pub async fn handle_buffered(
    req: Request<Bytes>,
    state: Arc<ServerState>,
) -> Result<HttpResponse, Infallible> {
    let peer = req
        .extensions()
        .get::<SocketAddr>()
        .copied()
        .unwrap_or_else(|| SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)));
    handle_buffered_with_peer(req, peer, state).await
}

/// Shared ingress request handler for protocols supplying pre-buffered request bodies with an explicit peer address.
///
/// HTTP/3 always runs over TLS, so every request carries [`vertebra_core::protocol::flags::TLS`].
pub async fn handle_buffered_with_peer(
    req: Request<Bytes>,
    peer: SocketAddr,
    state: Arc<ServerState>,
) -> Result<HttpResponse, Infallible> {
    let (parts, body) = req.into_parts();
    dispatch_request(
        parts,
        RequestBodySource::Buffered(body),
        None,
        peer,
        None,
        true,
        None,
        state,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "internal ingress dispatch forwards per-connection metadata without extra allocation"
)]
async fn dispatch_request(
    mut parts: http::request::Parts,
    body: RequestBodySource,
    on_upgrade: Option<OnUpgrade>,
    mut peer_addr: SocketAddr,
    collector_shard: Option<usize>,
    mut secure: bool,
    peer_identity: Option<Arc<ClientIdentity>>,
    state: Arc<ServerState>,
) -> Result<HttpResponse, Infallible> {
    let raw_tcp_peer = peer_addr;
    let identity_trusted = state
        .proxy_headers
        .as_ref()
        .map_or(&state.config.trusted_proxies, |ph| &ph.identity_trusted);
    let proxy_auth = crate::tls::normalize_trusted_proxy_headers(
        &mut parts.headers,
        raw_tcp_peer,
        identity_trusted,
    );
    if identity_trusted.is_trusted(raw_tcp_peer) {
        crate::tls::inject_xfcc_identity_headers(&mut parts.headers, &proxy_auth);
    }

    if let Some(ref proxy_headers) = state.proxy_headers {
        let outcome = proxy_headers.apply(&mut parts.headers, peer_addr, secure);
        peer_addr = outcome.effective_peer;
        secure = outcome.effective_secure;
    } else {
        crate::tls::strip_untrusted_proxy_headers(
            &mut parts.headers,
            peer_addr,
            &state.config.trusted_proxies,
        );
    }

    if let Some(identity) = peer_identity.as_deref() {
        crate::tls::inject_verified_client_identity_headers(&mut parts.headers, identity);
    }

    let log_capture = state.access_logger.as_ref().and_then(|logger| {
        if logger.is_path_excluded(parts.uri.path()) {
            return None;
        }
        Some(capture_request_log_state(logger, &parts, peer_addr, secure))
    });

    let mut resp = dispatch_request_inner(
        parts,
        body,
        on_upgrade,
        peer_addr,
        collector_shard,
        secure,
        &state,
    )
    .await;
    if let Some(port) = state.http3_port {
        crate::http3::inject_alt_svc_header(
            resp.headers_mut(),
            port,
            state.config.http3.alt_svc_max_age,
        );
    }
    if let (Some(logger), Some(captured)) = (&state.access_logger, log_capture) {
        emit_access_log(logger, captured, &resp);
    }
    Ok(resp)
}

fn static_asset_response(
    asset: StaticAssetResponse,
    request: &http::request::Parts,
    mount: Option<&StaticAssetMount>,
    is_frontend: bool,
    state: &ServerState,
) -> HttpResponse {
    let (mut parts, body) = asset.response.into_parts();
    if let Some(mount) = mount {
        for (name, value) in &mount.headers {
            parts.headers.insert(name.clone(), value.clone());
        }
        if mount.send_as_attachment {
            parts.headers.insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment"),
            );
        }
    }
    if let Some(cors) = &state.cors
        && let Some(origin) = request
            .headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok())
    {
        cors.apply_response_headers(origin, &mut parts.headers);
    }
    if is_frontend {
        state.config.cross_origin_isolation.apply(
            request.uri.path(),
            asset.mime,
            &request.headers,
            parts.status,
            &mut parts.headers,
        );
    }
    let body = match body {
        _ if request.method == Method::HEAD => full_body(Bytes::new()),
        AssetBody::Empty => full_body(Bytes::new()),
        AssetBody::Bytes(bytes) => full_body(bytes),
        AssetBody::File { path, start, len } => stream_file(path, start, len),
    };
    Response::from_parts(parts, body)
}

fn accepts_spa_fallback(path: &str, headers: &http::HeaderMap) -> bool {
    if path == "/" {
        return true;
    }
    if path
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .is_some_and(|name| name.contains('.'))
    {
        return false;
    }
    if let Some(destination) = headers
        .get("sec-fetch-dest")
        .and_then(|value| value.to_str().ok())
    {
        return matches!(destination, "document" | "frame" | "iframe");
    }
    headers.get_all(header::ACCEPT).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value.split(',').any(|range| {
                let mut parameters = range.split(';');
                parameters
                    .next()
                    .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/html"))
                    && !parameters
                        .filter_map(|parameter| parameter.trim().strip_prefix("q="))
                        .any(|quality| quality.parse::<f32>().is_ok_and(|quality| quality <= 0.0))
            })
        })
    })
}

struct CapturedRequestLog {
    started: Instant,
    method: Method,
    uri: http::Uri,
    protocol: &'static str,
    scheme: &'static str,
    host: Option<HeaderValue>,
    peer_ip: std::net::IpAddr,
    referer: Option<HeaderValue>,
    user_agent: Option<HeaderValue>,
    request_id: Option<HeaderValue>,
    trace_context: Option<vertebra_core::telemetry::W3cTraceContext>,
    request_headers: Option<HeaderMap>,
}

struct RoutedMeta {
    handler_id: u64,
    path_params: Bytes,
    is_grpc: bool,
    is_mcp: bool,
    peer_addr: SocketAddr,
    collector_shard: Option<usize>,
    secure: bool,
}

fn is_pprof_request(req_path: &str, state: &ServerState) -> bool {
    state.config.profile.enabled && req_path.starts_with("/debug/pprof/")
}

#[inline]
fn resolve_route<'r>(
    state: &'r ServerState,
    method: &Method,
    path: &'r str,
) -> RouteResolution<'r> {
    state.router.resolve_method(method, path)
}

fn try_intercept_health(
    req_path: &str,
    bp: Option<&Arc<BackpressureController>>,
    state: &ServerState,
) -> Option<HttpResponse> {
    if req_path == HEALTH_PATH
        && state.health_endpoint.state() == HealthState::Healthy
        && let Some(controller) = bp
    {
        return Some(health_response(Some(controller.snapshot())));
    }
    state
        .health_endpoint
        .try_intercept(req_path)
        .map(|health_resp| {
            let (resp_parts, body) = health_resp.into_parts();
            Response::from_parts(resp_parts, Either::Left(body))
        })
}

async fn try_intercept_pprof(
    parts: &http::request::Parts,
    req_path: &str,
    state: &ServerState,
) -> Option<HttpResponse> {
    let pprof_uri = parts
        .uri
        .path_and_query()
        .map_or(req_path, PathAndQuery::as_str);
    state
        .profile_endpoint
        .try_handle_async(pprof_uri, &parts.headers)
        .await
        .map(|resp| resp.map(Either::Left))
}

fn try_preflight_zpages(
    parts: &http::request::Parts,
    state: &ServerState,
) -> Option<Result<ZPagesRequest, HttpResponse>> {
    if !state.zpages_endpoint.is_enabled() {
        return None;
    }
    let decision = state
        .zpages_endpoint
        .preflight(&parts.method, &parts.uri, &parts.headers)?;
    Some(decision.map_err(|resp| resp.map(Either::Left)))
}

fn match_sse_topic<'a>(
    parts: &http::request::Parts,
    req_path: &'a str,
    state: &ServerState,
) -> Option<&'a str> {
    if !state.config.enable_public_realtime || parts.method != Method::GET {
        return None;
    }
    req_path
        .strip_prefix("/__vertebra/sse/")
        .filter(|topic| !topic.is_empty())
}

async fn handle_sse_subscribe(
    parts: &http::request::Parts,
    req_path: &str,
    topic: &str,
    bp: Option<&Arc<BackpressureController>>,
    state: &ServerState,
) -> HttpResponse {
    if names_private_topic(topic) {
        return error_response(StatusCode::NOT_FOUND, "Not Found");
    }
    let _handshake_permit = if let Some(controller) = bp {
        match controller.try_acquire_for_path(req_path).await {
            Ok(permit) => Some(permit),
            Err(reason) => return rejection_response(reason),
        }
    } else {
        None
    };
    let stream_guard = if let Some(controller) = bp {
        match controller.acquire_stream() {
            Ok(guard) => Some(guard),
            Err(reason) => return rejection_response(reason),
        }
    } else {
        None
    };
    let last_event_id = parts
        .headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok());
    let Some(sse_resp) =
        state
            .sse_hub
            .try_subscribe_response_with_guard(topic, last_event_id, stream_guard)
    else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "SSE topic capacity exhausted",
        );
    };
    let (resp_parts, body) = sse_resp.into_parts();
    Response::from_parts(resp_parts, Either::Right(body))
}

fn needs_upgrade_interceptor(
    parts: &http::request::Parts,
    req_path: &str,
    state: &ServerState,
) -> bool {
    parts.headers.contains_key(header::UPGRADE)
        || is_h2_websocket_connect_parts(
            &parts.method,
            parts.version,
            &parts.headers,
            &parts.extensions,
        )
        || (state.config.enable_public_realtime
            && req_path
                .strip_prefix("/__vertebra/ws/")
                .is_some_and(|topic| !topic.is_empty()))
}

async fn try_intercept_upgrade(
    parts: &http::request::Parts,
    on_upgrade: Option<OnUpgrade>,
    peer_addr: SocketAddr,
    secure: bool,
    bp: Option<&Arc<BackpressureController>>,
    state: &Arc<ServerState>,
) -> Option<HttpResponse> {
    let req_path = parts.uri.path();
    if parts.headers.contains_key(header::UPGRADE) {
        if let Some(realtime) = state.realtime.as_ref()
            && let Some((mount, topic)) = realtime.match_mount(req_path)
        {
            return Some(
                handle_realtime_upgrade(
                    parts,
                    on_upgrade,
                    peer_addr.ip(),
                    secure,
                    mount,
                    topic,
                    state,
                )
                .await,
            );
        }
        if let Some(ws_mount) = match_ws_mount(req_path, state) {
            if is_websocket_upgrade_parts(&parts.method, parts.version, &parts.headers) {
                return Some(handle_ws_upgrade(parts, on_upgrade, ws_mount, bp, state).await);
            }
            return Some(error_response(
                StatusCode::BAD_REQUEST,
                "Invalid WebSocket upgrade request",
            ));
        }
        if is_blocked_ws_mount_path(req_path, state) {
            return Some(error_response(StatusCode::NOT_FOUND, "Not Found"));
        }
        if is_websocket_upgrade_parts(&parts.method, parts.version, &parts.headers) {
            return Some(
                handle_asgi_websocket_upgrade(parts, on_upgrade, peer_addr, secure, false, state)
                    .await,
            );
        }
        return None;
    }
    if is_h2_websocket_connect_parts(
        &parts.method,
        parts.version,
        &parts.headers,
        &parts.extensions,
    ) {
        if is_blocked_ws_mount_path(req_path, state) {
            return Some(error_response(StatusCode::NOT_FOUND, "Not Found"));
        }
        return Some(
            handle_asgi_websocket_upgrade(parts, on_upgrade, peer_addr, secure, true, state).await,
        );
    }
    if state.config.enable_public_realtime
        && req_path
            .strip_prefix("/__vertebra/ws/")
            .is_some_and(|topic| !topic.is_empty())
    {
        return Some(
            Response::builder()
                .status(StatusCode::UPGRADE_REQUIRED)
                .header(header::UPGRADE, HeaderValue::from_static("websocket"))
                .body(full_body(Bytes::from_static(b"Upgrade Required")))
                .unwrap(),
        );
    }
    None
}

fn try_intercept_cors_preflight(
    parts: &http::request::Parts,
    state: &ServerState,
) -> Option<HttpResponse> {
    if parts.method != Method::OPTIONS {
        return None;
    }
    let cors = state.cors.as_ref()?;
    let origin = parts.headers.get(header::ORIGIN)?.to_str().ok()?;
    let req_method = parts
        .headers
        .get(header::ACCESS_CONTROL_REQUEST_METHOD)?
        .to_str()
        .ok()?;
    let req_headers = parts
        .headers
        .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
        .and_then(|v| v.to_str().ok());
    let (status, preflight_headers) =
        cors.evaluate_preflight(origin, Some(req_method), req_headers);
    let mut resp = Response::builder()
        .status(status)
        .body(full_body(Bytes::new()))
        .unwrap();
    *resp.headers_mut() = preflight_headers;
    Some(resp)
}

fn try_intercept_openapi(
    parts: &http::request::Parts,
    req_path: &str,
    state: &ServerState,
) -> Option<HttpResponse> {
    if !matches!(parts.method, Method::GET | Method::HEAD) {
        return None;
    }
    let openapi = state.openapi_cache.as_ref()?;
    if req_path != openapi.schema_path {
        return None;
    }
    let inm_matches = parts
        .headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|inm| etag_matches_if_none_match(inm, &openapi.etag_str));
    let (status, resp_body) = if inm_matches {
        (StatusCode::NOT_MODIFIED, Bytes::new())
    } else if parts.method == Method::HEAD {
        (StatusCode::OK, Bytes::new())
    } else {
        (StatusCode::OK, openapi.body.clone())
    };
    let mut resp = Response::builder()
        .status(status)
        .body(full_body(resp_body))
        .unwrap();
    let hdrs = resp.headers_mut();
    hdrs.insert(header::CONTENT_TYPE, openapi.content_type.clone());
    hdrs.insert(header::ETAG, openapi.etag.clone());
    hdrs.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=0, must-revalidate"),
    );
    if status == StatusCode::OK {
        hdrs.insert(header::CONTENT_LENGTH, openapi.content_length.clone());
    }
    if let Some(ref cors) = state.cors
        && let Some(origin) = parts
            .headers
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok())
    {
        cors.apply_response_headers(origin, hdrs);
    }
    Some(resp)
}

async fn try_intercept_static_mounts<'r>(
    parts: &http::request::Parts,
    req_path: &'r str,
    state: &'r ServerState,
    cached_route: &mut Option<RouteResolution<'r>>,
) -> Option<HttpResponse> {
    let policy = &state.config.cross_origin_isolation;
    for mount in &state.static_mounts {
        if let Some(rel_path) = mount.match_relative_path(req_path) {
            let is_frontend = policy.enabled() && mount.path_prefix == policy.frontend_prefix;
            let confine_to_root = !mount.follow_symlinks;
            let is_mount_root = rel_path.trim_matches('/').is_empty();
            let allow_spa_fallback = mount.html_mode
                && accepts_spa_fallback(rel_path, &parts.headers)
                && match cached_route
                    .get_or_insert_with(|| resolve_route(state, &parts.method, req_path))
                {
                    RouteResolution::NotFound => true,
                    RouteResolution::MethodNotAllowed(_) => is_mount_root,
                    RouteResolution::Matched(_) => false,
                };
            for manager in &mount.managers {
                if let Some(asset) = manager
                    .serve_static_representation(
                        rel_path,
                        &parts.headers,
                        allow_spa_fallback,
                        confine_to_root,
                        parts.method == Method::HEAD,
                    )
                    .await
                {
                    return Some(static_asset_response(
                        asset,
                        parts,
                        Some(mount),
                        is_frontend,
                        state,
                    ));
                }
            }
        }
    }
    None
}

fn is_grpc_request(parts: &http::request::Parts) -> bool {
    parts.method == Method::POST
        && parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/grpc"))
}

fn validate_grpc_timeout(parts: &http::request::Parts) -> Option<HttpResponse> {
    let raw_timeout = parts
        .headers
        .get("grpc-timeout")
        .and_then(|v| v.to_str().ok())?;
    let err = parse_grpc_timeout(raw_timeout).err()?;
    let wf = GrpcWireFormat::from_headers(&parts.headers);
    Some(
        build_grpc_trailers_only_response(wf, err.status(), Some(&err.to_string()))
            .map(Either::Left),
    )
}

async fn handle_not_found_fallback(
    parts: &http::request::Parts,
    path: &str,
    state: &ServerState,
) -> HttpResponse {
    let policy = &state.config.cross_origin_isolation;
    if let Some(proxy) = state.frontend_dev_proxy.as_ref()
        && let Some(relative) = policy.relative_path(path)
        && let Some(asset) = proxy
            .serve(
                parts,
                relative,
                !policy.is_shared(path) && accepts_spa_fallback(relative, &parts.headers),
                policy,
            )
            .await
    {
        return static_asset_response(asset, parts, None, false, state);
    }
    if matches!(parts.method, Method::GET | Method::HEAD)
        && let Some(manager) = state.frontend_assets.as_ref()
        && let Some(relative) = policy.relative_path(path)
        && let Some(asset) = manager
            .serve_static_representation(
                relative,
                &parts.headers,
                !policy.is_shared(path) && accepts_spa_fallback(relative, &parts.headers),
                true,
                parts.method == Method::HEAD,
            )
            .await
    {
        return static_asset_response(asset, parts, None, true, state);
    }
    error_response(StatusCode::NOT_FOUND, "Not Found")
}

fn method_not_allowed_response(allowed: &[String]) -> HttpResponse {
    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .header("allow", allowed.join(", "))
        .body(full_body(Bytes::from_static(b"Method Not Allowed")))
        .unwrap()
}

async fn collect_request_body(
    body: RequestBodySource,
    headers: &mut HeaderMap,
    state: &ServerState,
) -> Result<Bytes, HttpResponse> {
    let collected_res: Result<(Bytes, bool), PayloadError> = match body {
        RequestBodySource::Incoming(incoming) => {
            let (content_length, active_encoding) = extract_body_headers(headers);
            collect_bounded_body(
                incoming,
                content_length,
                active_encoding,
                &state.config.payload_limits,
            )
            .await
            .map(|bytes| (bytes, active_encoding.is_some()))
        }
        RequestBodySource::Buffered(raw_bytes) => {
            let (content_length, active_encoding) = extract_body_headers(headers);
            decode_buffered_body(
                raw_bytes,
                content_length,
                active_encoding,
                &state.config.payload_limits,
            )
        }
    };
    match collected_res {
        Ok((bytes, was_decompressed)) => {
            if was_decompressed {
                headers.remove(header::CONTENT_ENCODING);
                if let Ok(cl_val) = HeaderValue::from_str(&bytes.len().to_string()) {
                    headers.insert(header::CONTENT_LENGTH, cl_val);
                }
            }
            Ok(bytes)
        }
        Err(err) => {
            warn!(error = %err, "request payload rejected");
            let msg = match err {
                PayloadError::TooLarge { .. } | PayloadError::DecompressedTooLarge { .. } => {
                    "Payload Too Large"
                }
                PayloadError::UnsupportedEncoding(_) => "Unsupported Media Type",
                PayloadError::DecompressionFailed(_) | PayloadError::StreamRead(_) => "Bad Request",
            };
            Err(error_response(err.status_code(), msg))
        }
    }
}

fn has_multipart_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_multipart_content_type)
}

async fn validate_multipart_request(
    body_bytes: &Bytes,
    headers: &HeaderMap,
    state: &ServerState,
) -> Option<HttpResponse> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())?;
    let err = parse_multipart_body(body_bytes.clone(), ct, &state.config.multipart_limits)
        .await
        .err()?;
    warn!(error = %err, "multipart request rejected");
    let msg = match err.status_code() {
        StatusCode::PAYLOAD_TOO_LARGE => "Payload Too Large",
        _ => "Bad Request",
    };
    Some(error_response(err.status_code(), msg))
}

fn validate_non_multipart_body(
    parts: &mut http::request::Parts,
    body_bytes: &Bytes,
    is_grpc: bool,
    is_mcp: bool,
    state: &ServerState,
) -> Option<HttpResponse> {
    if body_bytes.is_empty() {
        return None;
    }
    if is_grpc {
        if body_bytes.len() >= GRPC_HEADER_LEN {
            let flag = body_bytes[0];
            let msg_len =
                u32::from_be_bytes([body_bytes[1], body_bytes[2], body_bytes[3], body_bytes[4]])
                    as usize;
            if flag > 1 {
                let wf = GrpcWireFormat::from_headers(&parts.headers);
                let err = GrpcError::InvalidCompressionFlag(flag);
                return Some(
                    build_grpc_trailers_only_response(wf, err.status(), Some(&err.to_string()))
                        .map(Either::Left),
                );
            }
            if msg_len > state.config.max_grpc_message_size {
                let wf = GrpcWireFormat::from_headers(&parts.headers);
                return Some(
                    build_grpc_trailers_only_response(
                        wf,
                        GrpcStatus::ResourceExhausted,
                        Some("gRPC message exceeds max_grpc_message_size"),
                    )
                    .map(Either::Left),
                );
            }
        }
    } else if parts.method == Method::POST
        && is_mcp
        && let Some(obs) = extract_mcp_observability_headers(body_bytes)
    {
        if let Some(ref m) = obs.mcp_method
            && let Ok(val) = HeaderValue::from_str(m)
        {
            parts.headers.insert(HDR_MCP_METHOD, val);
        }
        if let Some(ref n) = obs.mcp_name
            && let Ok(val) = HeaderValue::from_str(n)
        {
            parts.headers.insert(HDR_MCP_NAME, val);
        }
    }
    None
}

fn capture_request_log_state(
    logger: &AccessLogger,
    parts: &http::request::Parts,
    peer_addr: SocketAddr,
    secure: bool,
) -> CapturedRequestLog {
    let structured = logger.structured_config();
    let capture_ref_ua = structured.is_none_or(|cfg| cfg.needs_referer_or_ua());
    let host = structured
        .and_then(|_| parts.headers.get(header::HOST))
        .cloned();
    let request_id = structured
        .filter(|cfg| cfg.needs_request_id())
        .and_then(|_| parts.headers.get("x-request-id"))
        .cloned();
    let trace_context = structured
        .filter(|cfg| cfg.needs_trace_context())
        .and_then(|_| extract_trace_context(&parts.headers));
    let request_headers = structured
        .filter(|cfg| cfg.needs_request_headers())
        .map(|_| parts.headers.clone());

    CapturedRequestLog {
        started: Instant::now(),
        method: parts.method.clone(),
        uri: parts.uri.clone(),
        protocol: match parts.version {
            http::Version::HTTP_10 => "HTTP/1.0",
            http::Version::HTTP_11 => "HTTP/1.1",
            http::Version::HTTP_2 => "HTTP/2.0",
            http::Version::HTTP_3 => "HTTP/3.0",
            _ => "HTTP/1.1",
        },
        scheme: if secure { "https" } else { "http" },
        host,
        peer_ip: peer_addr.ip(),
        referer: capture_ref_ua
            .then(|| parts.headers.get(header::REFERER).cloned())
            .flatten(),
        user_agent: capture_ref_ua
            .then(|| parts.headers.get(header::USER_AGENT).cloned())
            .flatten(),
        request_id,
        trace_context,
        request_headers,
    }
}

fn log_header(value: &Option<HeaderValue>) -> Option<&str> {
    value.as_ref()?.to_str().ok()
}

fn emit_access_log(logger: &AccessLogger, captured: CapturedRequestLog, resp: &HttpResponse) {
    let resp_bytes = resp.body().size_hint().lower() as usize;
    let duration_micros = captured.started.elapsed().as_micros() as u64;
    let client_ip = captured.peer_ip.to_string();
    let referer = log_header(&captured.referer).unwrap_or("-");
    let user_agent = log_header(&captured.user_agent).unwrap_or("-");
    if logger.structured_config().is_some() {
        let host = log_header(&captured.host)
            .or_else(|| captured.uri.authority().map(http::uri::Authority::as_str))
            .unwrap_or("");
        let req_id = log_header(&captured.request_id)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| extract_request_id(resp.headers()));
        let trace_ctx = captured
            .trace_context
            .or_else(|| extract_trace_context(resp.headers()));
        logger.log_structured(&StructuredLogContext {
            method: captured.method.as_str(),
            path: captured.uri.path(),
            query: captured.uri.query(),
            protocol: captured.protocol,
            scheme: captured.scheme,
            host,
            client_ip: &client_ip,
            referer,
            user_agent,
            request_id: req_id,
            trace_context: trace_ctx,
            request_headers: captured.request_headers.as_ref(),
            status: resp.status().as_u16(),
            response_bytes: resp_bytes,
            duration_micros,
            response_headers: Some(resp.headers()),
        });
    } else {
        logger.record(&AccessLogEntry {
            remote_addr: &client_ip,
            method: captured.method.as_str(),
            path: captured.uri.path(),
            protocol: captured.protocol,
            status: resp.status().as_u16(),
            response_bytes: resp_bytes,
            duration_micros,
            referer,
            user_agent,
        });
    }
}

fn www_redirect_response(
    parts: &http::request::Parts,
    bare_host: &str,
    port: Option<&str>,
    secure: bool,
) -> HttpResponse {
    let scheme = if secure { "https" } else { "http" };
    let pq = parts.uri.path_and_query().map_or("/", PathAndQuery::as_str);
    let safe_pq = if pq.starts_with("//") {
        pq.trim_start_matches('/')
    } else {
        pq
    };
    let slash = if safe_pq.starts_with('/') { "" } else { "/" };
    let location = match port {
        Some(p) => format!("{scheme}://{bare_host}:{p}{slash}{safe_pq}"),
        None => format!("{scheme}://{bare_host}{slash}{safe_pq}"),
    };
    Response::builder()
        .status(StatusCode::MOVED_PERMANENTLY)
        .header(header::LOCATION, location)
        .body(full_body(Bytes::new()))
        .unwrap_or_else(|_| error_response(StatusCode::BAD_REQUEST, "Invalid host header"))
}

async fn dispatch_routed_request(
    mut parts: http::request::Parts,
    body: RequestBodySource,
    routed: RoutedMeta,
    bp: Option<&Arc<BackpressureController>>,
    state: &ServerState,
) -> HttpResponse {
    let body_bytes = match body {
        RequestBodySource::Incoming(inc) if inc.size_hint().exact() == Some(0) => Bytes::new(),
        other => match collect_request_body(other, &mut parts.headers, state).await {
            Ok(bytes) => bytes,
            Err(resp) => return resp,
        },
    };
    if routed.is_mcp {
        parts.headers.remove(&HDR_MCP_METHOD);
        parts.headers.remove(&HDR_MCP_NAME);
    }
    if !routed.is_grpc && has_multipart_content_type(&parts.headers) {
        if let Some(resp) = Box::pin(validate_multipart_request(
            &body_bytes,
            &parts.headers,
            state,
        ))
        .await
        {
            return resp;
        }
    } else if let Some(resp) = validate_non_multipart_body(
        &mut parts,
        &body_bytes,
        routed.is_grpc,
        routed.is_mcp,
        state,
    ) {
        return resp;
    }

    let cors_origin = state
        .cors
        .as_ref()
        .and_then(|_| parts.headers.get(header::ORIGIN).cloned());
    let accept_encoding = state
        .compression
        .as_ref()
        .and_then(|_| parts.headers.get(header::ACCEPT_ENCODING).cloned());

    // Synthesize `host` from HTTP/2 or HTTP/3 `:authority` when absent, then encode headers.
    if !parts.headers.contains_key(header::HOST)
        && let Some(authority) = parts.uri.authority()
        && let Ok(host_val) = HeaderValue::from_str(authority.as_str())
    {
        parts.headers.insert(header::HOST, host_val);
    }
    let is_head = parts.method == Method::HEAD;
    let req_method_tag = method_tag_from_str(parts.method.as_str());
    let custom_method = if req_method_tag == METHOD_TAG_CUSTOM {
        let method_str = parts.method.as_str();
        if method_str.len() > MAX_CUSTOM_METHOD_LEN {
            return error_response(StatusCode::NOT_IMPLEMENTED, "unsupported HTTP method");
        }
        Bytes::copy_from_slice(method_str.as_bytes())
    } else {
        Bytes::new()
    };
    let req_version_tag = http_version_tag(parts.version);
    let headers_mp = encode_header_map_compact(&parts.headers);
    let (reply_tx, reply_rx) = oneshot::channel::<PendingResponse>();
    let path_and_query = parts
        .uri
        .into_parts()
        .path_and_query
        .unwrap_or_else(|| PathAndQuery::from_static("/"));
    let offload_path = state.compression.as_ref().map(|_| path_and_query.clone());

    let peer_addr = routed.peer_addr;
    let pending = PendingRequest {
        handler_id: routed.handler_id,
        method_tag: req_method_tag,
        http_version_tag: req_version_tag,
        flags: if routed.secure {
            vertebra_core::protocol::flags::TLS
        } else {
            vertebra_core::protocol::flags::NONE
        },
        path_and_query,
        headers_mp,
        body: body_bytes,
        path_params: routed.path_params,
        peer_addr: (!peer_addr.ip().is_unspecified() || peer_addr.port() != 0).then_some(peer_addr),
        custom_method,
        reply: reply_tx,
    };

    let collector = routed
        .collector_shard
        .map_or_else(|| state.get_collector(), |s| state.collector_for_shard(s));
    if collector.send(pending).await.is_err() {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "server shutting down");
    }
    let hyper_resp = match reply_rx.await {
        Ok(resp) => build_response_with_offloads(
            resp,
            is_head,
            state.cors.as_ref(),
            cors_origin.as_ref(),
            state.compression.as_ref(),
            offload_path.as_ref().map(PathAndQuery::path),
            accept_encoding.as_ref(),
        ),
        Err(_) => {
            warn!(
                handler_id = routed.handler_id,
                "worker dropped response channel"
            );
            error_response(StatusCode::INTERNAL_SERVER_ERROR, "worker error")
        }
    };
    if let Some(controller) = bp {
        if hyper_resp.status().is_server_error() {
            controller.record_failure();
        } else {
            controller.record_success();
        }
    }
    hyper_resp
}

async fn dispatch_request_inner(
    parts: http::request::Parts,
    body: RequestBodySource,
    on_upgrade: Option<OnUpgrade>,
    peer_addr: SocketAddr,
    collector_shard: Option<usize>,
    secure: bool,
    state: &Arc<ServerState>,
) -> HttpResponse {
    let req_path = parts.uri.path();
    if let Some(ref allowed_hosts) = state.allowed_hosts {
        let raw_host = parts
            .headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .or_else(|| parts.uri.authority().map(http::uri::Authority::as_str));
        match allowed_hosts.evaluate(req_path, raw_host) {
            AllowedHostDecision::Allow => {}
            AllowedHostDecision::RedirectWww { bare_host, port } => {
                return www_redirect_response(&parts, bare_host, port, secure);
            }
            AllowedHostDecision::Reject => {
                return error_response(StatusCode::BAD_REQUEST, "Invalid host header");
            }
        }
    }
    let bp = state.dispatcher.backpressure();

    if let Some(resp) = try_intercept_health(req_path, bp, state) {
        return resp;
    }
    if is_pprof_request(req_path, state)
        && let Some(resp) = Box::pin(try_intercept_pprof(&parts, req_path, state)).await
    {
        return resp;
    }
    if let Some(decision) = try_preflight_zpages(&parts, state) {
        return match decision {
            Ok(zreq) => Box::pin(handle_zpages_request(zreq, state)).await,
            Err(resp) => resp,
        };
    }
    if state.discovery_cache.may_serve(req_path)
        && matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS)
    {
        let if_none_match = parts
            .headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok());
        match state
            .discovery_cache
            .resolve_outcome(&parts.method, req_path, if_none_match)
        {
            DiscoveryOutcome::Served(disc) => {
                let mut resp = Response::new(full_body(disc.body));
                *resp.status_mut() = disc.status;
                *resp.headers_mut() = disc.headers;
                return resp;
            }
            DiscoveryOutcome::FallbackToWorker => {
                let _permit = if let Some(controller) = bp {
                    match controller.try_acquire_for_path(req_path).await {
                        Ok(permit) => Some(permit),
                        Err(reason) => return rejection_response(reason),
                    }
                } else {
                    None
                };
                let routed = RoutedMeta {
                    handler_id: DISCOVERY_HANDLER_ID,
                    path_params: Bytes::new(),
                    is_grpc: false,
                    is_mcp: false,
                    peer_addr,
                    collector_shard,
                    secure,
                };
                return dispatch_routed_request(parts, body, routed, bp, state).await;
            }
            DiscoveryOutcome::Miss => {}
        }
    }
    if let Some(topic) = match_sse_topic(&parts, req_path, state) {
        return Box::pin(handle_sse_subscribe(&parts, req_path, topic, bp, state)).await;
    }
    if needs_upgrade_interceptor(&parts, req_path, state)
        && let Some(resp) = Box::pin(try_intercept_upgrade(
            &parts, on_upgrade, peer_addr, secure, bp, state,
        ))
        .await
    {
        return resp;
    }
    if let Some(resp) = try_intercept_cors_preflight(&parts, state) {
        return resp;
    }
    if let Some(resp) = try_intercept_openapi(&parts, req_path, state) {
        return resp;
    }
    let mut cached_route = None;
    if !state.static_mounts.is_empty()
        && matches!(parts.method, Method::GET | Method::HEAD)
        && let Some(resp) =
            try_intercept_static_mounts(&parts, req_path, state, &mut cached_route).await
    {
        return resp;
    }

    let _permit = if let Some(controller) = bp {
        match controller.try_acquire_for_path(req_path).await {
            Ok(permit) => Some(permit),
            Err(reason) => return rejection_response(reason),
        }
    } else {
        None
    };
    let is_grpc = is_grpc_request(&parts);
    if is_grpc && let Some(resp) = validate_grpc_timeout(&parts) {
        return resp;
    }

    let (handler_id, path_params) = match cached_route
        .unwrap_or_else(|| resolve_route(state, &parts.method, req_path))
    {
        RouteResolution::Matched(m) => (m.handler_id, m.encoded_params()),
        RouteResolution::NotFound => {
            if state.frontend_dev_proxy.is_some() || state.frontend_assets.is_some() {
                return Box::pin(handle_not_found_fallback(&parts, req_path, state)).await;
            }
            return error_response(StatusCode::NOT_FOUND, "Not Found");
        }
        RouteResolution::MethodNotAllowed(allowed) => return method_not_allowed_response(&allowed),
    };
    let is_mcp = req_path.starts_with("/mcp");
    debug!(handler_id, method = %parts.method, path = req_path, "routed request");

    let routed = RoutedMeta {
        handler_id,
        path_params,
        is_grpc,
        is_mcp,
        peer_addr,
        collector_shard,
        secure,
    };
    dispatch_routed_request(parts, body, routed, bp, state).await
}

fn rejection_response(reason: RejectionReason) -> HttpResponse {
    let (status, msg) = match reason {
        RejectionReason::Saturated => (StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable"),
        RejectionReason::QueueTimeout => (StatusCode::SERVICE_UNAVAILABLE, "Server Busy"),
        RejectionReason::StreamLimitExceeded => {
            (StatusCode::SERVICE_UNAVAILABLE, "Stream Limit Exceeded")
        }
        RejectionReason::CircuitOpen => (StatusCode::TOO_MANY_REQUESTS, "Too Many Requests"),
    };
    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .header("retry-after", "1")
        .body(full_body(Bytes::from_static(msg.as_bytes())))
        .unwrap_or_else(|_| error_response(status, msg))
}

fn health_response(snapshot: Option<BackpressureMetricsSnapshot>) -> HttpResponse {
    let body = match snapshot {
        Some(s) => format!(
            "{{\"status\":\"healthy\",\"backpressure\":{{\"in_flight\":{},\"queue_depth\":{},\"circuit_state\":\"{}\",\"counters\":{{\"accepted\":{},\"saturated_rejected\":{},\"queue_rejected\":{},\"circuit_rejected\":{},\"timeout_rejected\":{}}}}}}}",
            s.in_flight,
            s.queue_depth,
            circuit_state_str(s.circuit_state),
            s.accepted,
            s.saturated_rejected,
            s.queue_rejected,
            s.circuit_rejected,
            s.timeout_rejected,
        ),
        None => "{\"status\":\"healthy\"}".to_string(),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(full_body(Bytes::from(body)))
        .unwrap_or_else(|_| error_response(StatusCode::INTERNAL_SERVER_ERROR, "health error"))
}

fn circuit_state_str(state: CircuitState) -> &'static str {
    match state {
        CircuitState::Closed => "closed",
        CircuitState::Open => "open",
        CircuitState::HalfOpen => "half_open",
    }
}

#[inline]
fn extract_body_headers(headers: &HeaderMap) -> (Option<usize>, Option<&str>) {
    let content_length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok());
    let active_encoding = is_active_content_encoding(
        headers
            .get(header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok()),
    );
    (content_length, active_encoding)
}

/// Encode an `http::HeaderMap` directly into compact binary `Bytes` with exact capacity.
///
/// Wire format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`.
/// Duplicate header names are preserved in iteration order and oversized components are clamped.
#[inline]
pub fn encode_header_map_compact(headers: &HeaderMap) -> Bytes {
    if headers.is_empty() {
        return Bytes::new();
    }
    Bytes::from(encode_header_map_compact_vec(headers))
}

fn encode_header_map_compact_vec(headers: &HeaderMap) -> Vec<u8> {
    use vertebra_core::transport::{compact_pair_len, push_compact_pair};
    let pairs = || {
        headers
            .iter()
            .map(|(name, value)| (name.as_str().as_bytes(), value.as_bytes()))
    };
    let size = pairs().map(|(k, v)| compact_pair_len(k, v)).sum();
    let mut buf = Vec::with_capacity(size);
    for (name, value) in pairs() {
        push_compact_pair(&mut buf, name, value);
    }
    buf
}

/// Build an `HttpResponse` from a `PendingResponse`, taking the streaming branch when `stream_rx` is present.
pub fn build_response(resp: PendingResponse) -> HttpResponse {
    build_response_with_offloads(resp, false, None, None, None, None, None)
}

fn build_response_with_offloads(
    resp: PendingResponse,
    is_head: bool,
    cors: Option<&CompiledCorsOffload>,
    cors_origin: Option<&HeaderValue>,
    compression: Option<&CompressionOffloadConfig>,
    req_path: Option<&str>,
    accept_encoding: Option<&HeaderValue>,
) -> HttpResponse {
    let mut response = Response::new(full_body(Bytes::new()));
    *response.status_mut() =
        StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

    if !resp.headers_mp.is_empty() {
        let headers = response.headers_mut();
        for (name, value) in iter_raw_headers(&resp.headers_mp) {
            if let (Ok(hname), Ok(hval)) = (
                http::HeaderName::from_bytes(name),
                HeaderValue::from_bytes(value),
            ) {
                headers.append(hname, hval);
            }
        }
    }

    if let (Some(cors_engine), Some(origin_val)) = (cors, cors_origin)
        && let Ok(origin_str) = origin_val.to_str()
    {
        cors_engine.apply_response_headers(origin_str, response.headers_mut());
    }

    match resp.stream_rx {
        Some(stream_rx) => {
            if is_head {
                drop(stream_rx);
                *response.body_mut() = full_body(Bytes::new());
            } else {
                *response.body_mut() = stream_body(stream_rx.into_inner());
            }
        }
        None => {
            let final_body = if is_head {
                if !response.headers().contains_key(header::CONTENT_LENGTH)
                    && !resp.body.is_empty()
                    && let Ok(cl) = HeaderValue::from_str(&resp.body.len().to_string())
                {
                    response.headers_mut().insert(header::CONTENT_LENGTH, cl);
                }
                Bytes::new()
            } else if let Some(comp) = compression {
                let accept_str = accept_encoding.and_then(|v| v.to_str().ok());
                comp.compress_if_eligible(
                    req_path.unwrap_or("/"),
                    accept_str,
                    response.headers_mut(),
                    resp.body,
                )
            } else {
                resp.body
            };
            *response.body_mut() = full_body(final_body);
        }
    }

    response
}

fn etag_matches_if_none_match(if_none_match: &str, current_etag: &str) -> bool {
    let trimmed = if_none_match.trim();
    if trimmed == "*" {
        return true;
    }
    let current = current_etag.trim();
    let current_opaque = current.strip_prefix("W/").unwrap_or(current);
    if current_opaque.is_empty() {
        return false;
    }
    let mut in_quotes = false;
    let mut start = 0;
    let check_candidate = |raw: &str| {
        let candidate = raw.trim();
        if candidate == "*" {
            return true;
        }
        let opaque = candidate.strip_prefix("W/").unwrap_or(candidate);
        !opaque.is_empty() && opaque == current_opaque
    };
    for (idx, ch) in trimmed.char_indices() {
        if ch == '"' {
            in_quotes = !in_quotes;
        } else if ch == ',' && !in_quotes {
            if check_candidate(&trimmed[start..idx]) {
                return true;
            }
            start = idx + 1;
        }
    }
    check_candidate(&trimmed[start..])
}

fn is_multipart_content_type(ct: &str) -> bool {
    let trimmed = ct.trim_start();
    trimmed
        .get(..19)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("multipart/form-data"))
        && trimmed[19..]
            .chars()
            .next()
            .is_none_or(|ch| ch == ';' || ch.is_ascii_whitespace())
}

struct ResolvedWsMount<'a> {
    topic: &'a str,
    allowed_origins: &'a [String],
    supported_subprotocols: &'a [String],
    config: &'a WsConfig,
}

/// Return `true` when a raw or percent-encoded request topic names the private namespace.
fn names_private_topic(topic: &str) -> bool {
    is_private_topic(topic)
        || topic
            .get(..3)
            .is_some_and(|escape| escape.eq_ignore_ascii_case("%00"))
}

fn is_blocked_ws_mount_path(req_path: &str, state: &ServerState) -> bool {
    if let Some(topic) = req_path.strip_prefix("/__vertebra/ws/")
        && !topic.is_empty()
    {
        return !state.config.enable_public_realtime || names_private_topic(topic);
    }
    state
        .ws_mounts
        .iter()
        .any(|mount| mount.match_topic(req_path).is_some_and(names_private_topic))
}

fn match_ws_mount<'a>(req_path: &'a str, state: &'a ServerState) -> Option<ResolvedWsMount<'a>> {
    if state.config.enable_public_realtime
        && let Some(topic) = req_path.strip_prefix("/__vertebra/ws/")
        && !topic.is_empty()
    {
        if names_private_topic(topic) {
            return None;
        }
        return Some(ResolvedWsMount {
            topic,
            allowed_origins: &state.ws_allowed_origins,
            supported_subprotocols: &state.ws_supported_subprotocols,
            config: &state.ws_config,
        });
    }
    for mount in &state.ws_mounts {
        if let Some(topic) = mount.match_topic(req_path) {
            if names_private_topic(topic) {
                return None;
            }
            return Some(ResolvedWsMount {
                topic,
                allowed_origins: &mount.allowed_origins,
                supported_subprotocols: &mount.supported_subprotocols,
                config: &mount.config,
            });
        }
    }
    None
}

fn payload_to_ws_outgoing(payload: Bytes) -> WsOutgoing {
    match std::str::from_utf8(&payload) {
        Ok(text) => WsOutgoing::Text(text.to_owned()),
        Err(_) => WsOutgoing::Binary(payload.to_vec()),
    }
}

async fn handle_ws_upgrade(
    parts: &http::request::Parts,
    on_upgrade: Option<OnUpgrade>,
    ws_mount: ResolvedWsMount<'_>,
    bp: Option<&Arc<BackpressureController>>,
    state: &Arc<ServerState>,
) -> HttpResponse {
    let req_path = parts.uri.path();
    let _handshake_permit = if let Some(controller) = bp {
        match controller.try_acquire_for_path(req_path).await {
            Ok(permit) => Some(permit),
            Err(reason) => return rejection_response(reason),
        }
    } else {
        None
    };
    let stream_guard = if let Some(controller) = bp {
        match controller.acquire_stream() {
            Ok(guard) => Some(guard),
            Err(reason) => return rejection_response(reason),
        }
    } else {
        None
    };

    let allowed_refs: Vec<&str> = ws_mount
        .allowed_origins
        .iter()
        .map(String::as_str)
        .collect();
    if !validate_origin(&parts.headers, &allowed_refs) {
        return build_handshake_response(
            "",
            false,
            WebSocketHandshakeDecision::Reject {
                status: StatusCode::FORBIDDEN.as_u16(),
                headers: vec![(
                    "content-type".to_string(),
                    "text/plain; charset=utf-8".to_string(),
                )],
                body: Bytes::from_static(b"Origin not allowed"),
            },
        )
        .map(Either::Left);
    }

    let subprotocol_refs: Vec<&str> = ws_mount
        .supported_subprotocols
        .iter()
        .map(String::as_str)
        .collect();
    let subprotocol = negotiate_subprotocol(&parts.headers, &subprotocol_refs);
    let sec_key = match parts
        .headers
        .get(header::SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
    {
        Some(key) if !key.is_empty() => key,
        _ => return error_response(StatusCode::BAD_REQUEST, "Missing Sec-WebSocket-Key"),
    };
    let negotiate_deflate = ws_mount.config.enable_permessage_deflate
        && client_offers_permessage_deflate(&parts.headers);
    let Some(on_upgrade) = on_upgrade else {
        return error_response(
            StatusCode::UPGRADE_REQUIRED,
            "WebSocket upgrade requires HTTP/1.1 connection",
        );
    };

    let last_event_id = parts
        .headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.trim().parse::<u64>().ok());
    let topic_owned = ws_mount.topic.to_owned();
    let req_path_owned = req_path.to_owned();
    let ws_config = ws_mount.config.clone();
    let broker = Arc::clone(&state.pubsub_broker);
    let Some((replayed, mut envelope_rx)) =
        broker.try_subscribe_with_replay(&topic_owned, last_event_id)
    else {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Pub/Sub topic capacity exhausted",
        );
    };
    let is_pattern = topic_owned.contains('*');
    let mut pattern_rx = if is_pattern {
        let Some(rx) = broker.try_subscribe_pattern(&topic_owned) else {
            return error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "Pub/Sub pattern capacity exhausted",
            );
        };
        Some(rx)
    } else {
        None
    };

    let resp = build_handshake_response(
        sec_key,
        negotiate_deflate,
        WebSocketHandshakeDecision::Accept {
            subprotocol: subprotocol.clone(),
            headers: Vec::new(),
        },
    )
    .map(Either::Left);

    let registry = Arc::clone(&state.ws_registry);
    tokio::spawn(async move {
        let _stream_guard = stream_guard;
        let upgraded = match on_upgrade.await {
            Ok(upgraded) => upgraded,
            Err(err) => {
                debug!(path = %req_path_owned, error = %err, "websocket upgrade failed");
                return;
            }
        };
        let ws_stream = WebSocketStream::from_raw_socket(
            TokioIo::new(upgraded),
            Role::Server,
            Some(ws_config.to_tungstenite_config()),
        )
        .await;

        let (incoming_tx, mut incoming_rx) = tokio::sync::mpsc::channel::<WsIncoming>(64);
        let (outgoing_tx, outgoing_rx) = tokio::sync::mpsc::channel::<WsOutgoing>(64);

        let forward_topic = topic_owned.clone();
        let forward_broker = Arc::clone(&broker);
        let forward_task = tokio::spawn(async move {
            for env in replayed {
                if outgoing_tx
                    .send(payload_to_ws_outgoing(env.payload))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            loop {
                tokio::select! {
                    recv = envelope_rx.recv() => {
                        match recv {
                            Ok(env) => {
                                if outgoing_tx
                                    .send(payload_to_ws_outgoing(env.payload))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                                debug!(skipped, topic = %forward_topic, "websocket pubsub subscriber lagged");
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    pat_recv = async {
                        match pattern_rx.as_mut() {
                            Some(rx) => rx.recv().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        match pat_recv {
                            Ok(payload) => {
                                if outgoing_tx
                                    .send(payload_to_ws_outgoing(payload))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                                debug!(skipped, pattern = %forward_topic, "websocket pattern subscriber lagged");
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    inc = incoming_rx.recv() => {
                        match inc {
                            Some(WsIncoming::Text(text)) => {
                                forward_broker.pubsub_publish(
                                    &forward_topic,
                                    Bytes::from(text.into_bytes()),
                                    None,
                                );
                            }
                            Some(WsIncoming::Binary(data)) => {
                                forward_broker.pubsub_publish(
                                    &forward_topic,
                                    Bytes::from(data),
                                    None,
                                );
                            }
                            Some(WsIncoming::Close(_, _)) | None => break,
                        }
                    }
                }
            }
        });

        run_ws_connection(
            ws_stream,
            req_path_owned,
            subprotocol,
            ws_config,
            registry,
            incoming_tx,
            outgoing_rx,
        )
        .await;

        forward_task.abort();
        let _ = forward_task.await;
        if is_pattern {
            broker.prune_empty_patterns();
        }
    });

    resp
}

fn error_response(status: StatusCode, msg: &'static str) -> HttpResponse {
    Response::builder()
        .status(status)
        .body(full_body(Bytes::from_static(msg.as_bytes())))
        .unwrap()
}

fn build_zpage_pending(path: &'static str) -> (PendingRequest, oneshot::Receiver<PendingResponse>) {
    let (tx, rx) = oneshot::channel();
    let pending = PendingRequest {
        handler_id: ZPAGES_HANDLER_ID,
        method_tag: 0,
        http_version_tag: 1,
        flags: vertebra_core::protocol::flags::NONE,
        path_and_query: PathAndQuery::from_static(path),
        headers_mp: Bytes::new(),
        body: Bytes::new(),
        path_params: Bytes::new(),
        peer_addr: None,
        custom_method: Bytes::new(),
        reply: tx,
    };
    (pending, rx)
}

pub(crate) enum CancelTarget<'a> {
    Bridge(&'a BridgeCorrelation),
    Shm(&'a ShmDispatcher),
}

/// Cancels an in-flight correlation on drop unless disarmed after its reply arrives.
pub(crate) struct CorrelationCancelGuard<'a> {
    target: CancelTarget<'a>,
    cid: Option<u64>,
}

impl<'a> CorrelationCancelGuard<'a> {
    pub(crate) fn bridge(corr: &'a BridgeCorrelation, cid: u64) -> Self {
        Self {
            target: CancelTarget::Bridge(corr),
            cid: Some(cid),
        }
    }

    pub(crate) fn shm(shm: &'a ShmDispatcher, cid: u64) -> Self {
        Self {
            target: CancelTarget::Shm(shm),
            cid: Some(cid),
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.cid = None;
    }
}

impl Drop for CorrelationCancelGuard<'_> {
    fn drop(&mut self) {
        if let Some(cid) = self.cid.take() {
            match self.target {
                CancelTarget::Bridge(corr) => {
                    let _ = corr.cancel_correlation(cid);
                }
                CancelTarget::Shm(shm) => {
                    let _ = shm.cancel_correlation(cid);
                }
            }
        }
    }
}

async fn handle_zpages_request(zreq: ZPagesRequest, state: &Arc<ServerState>) -> HttpResponse {
    handle_zpages_request_with_timeout(zreq, state, ZPAGES_REQUEST_TIMEOUT).await
}

async fn handle_zpages_request_with_timeout(
    zreq: ZPagesRequest,
    state: &Arc<ServerState>,
    timeout: Duration,
) -> HttpResponse {
    match state.dispatcher.backend() {
        DispatchBackend::Bridge(corr) => {
            if let Some(id) = zreq.target_worker
                && id > 0
            {
                let body = format!(
                    "{{\"error\":\"worker_not_found\",\"worker_id\":{id},\"worker_count\":1}}"
                );
                return json_response(StatusCode::NOT_FOUND, Bytes::from(body), zreq.is_head)
                    .map(Either::Left);
            }
            let (pending, reply_rx) = build_zpage_pending(zreq.path);
            let Some(cid) = corr.dispatch_single(pending) else {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(Either::Left);
            };
            let mut guard = CorrelationCancelGuard::bridge(corr, cid);
            match tokio::time::timeout(timeout, reply_rx).await {
                Ok(Ok(resp)) => {
                    guard.disarm();
                    let status = StatusCode::from_u16(resp.status)
                        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                    json_response(status, resp.body, zreq.is_head).map(Either::Left)
                }
                Ok(Err(_)) => json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(Either::Left),
                Err(_) => json_response(
                    StatusCode::GATEWAY_TIMEOUT,
                    Bytes::from_static(b"{\"error\":\"zpages_timeout\"}"),
                    zreq.is_head,
                )
                .map(Either::Left),
            }
        }
        DispatchBackend::Direct(_) => {
            if let Some(id) = zreq.target_worker
                && id > 0
            {
                let body = format!(
                    "{{\"error\":\"worker_not_found\",\"worker_id\":{id},\"worker_count\":1}}"
                );
                return json_response(StatusCode::NOT_FOUND, Bytes::from(body), zreq.is_head)
                    .map(Either::Left);
            }
            let (pending, reply_rx) = build_zpage_pending(zreq.path);
            let mut reqs = vec![pending];
            if state.dispatcher.dispatch_requests(&mut reqs) == 0 {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(Either::Left);
            }
            match tokio::time::timeout(timeout, reply_rx).await {
                Ok(Ok(resp)) => {
                    let status = StatusCode::from_u16(resp.status)
                        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                    json_response(status, resp.body, zreq.is_head).map(Either::Left)
                }
                Ok(Err(_)) => json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"zpages_unavailable\"}"),
                    zreq.is_head,
                )
                .map(Either::Left),
                Err(_) => json_response(
                    StatusCode::GATEWAY_TIMEOUT,
                    Bytes::from_static(b"{\"error\":\"zpages_timeout\"}"),
                    zreq.is_head,
                )
                .map(Either::Left),
            }
        }
        DispatchBackend::Shm(shm) => {
            if let Some(worker_id) = zreq.target_worker {
                let (pending, reply_rx) = build_zpage_pending(zreq.path);
                let cid = match shm.dispatch_to_worker(worker_id, pending) {
                    Ok(cid) => cid,
                    Err(ShmTargetError::NotFound) => {
                        let body = format!(
                            "{{\"error\":\"worker_not_found\",\"worker_id\":{worker_id},\"worker_count\":{}}}",
                            shm.worker_count()
                        );
                        return json_response(
                            StatusCode::NOT_FOUND,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(Either::Left);
                    }
                    Err(ShmTargetError::Unhealthy) => {
                        let body =
                            format!("{{\"error\":\"worker_unhealthy\",\"worker_id\":{worker_id}}}");
                        return json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(Either::Left);
                    }
                    Err(
                        ShmTargetError::RingFull
                        | ShmTargetError::CorrelationFull
                        | ShmTargetError::SendFailed,
                    ) => {
                        let body = format!(
                            "{{\"error\":\"worker_unavailable\",\"worker_id\":{worker_id}}}"
                        );
                        return json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(Either::Left);
                    }
                };
                let mut guard = CorrelationCancelGuard::shm(shm, cid);
                return match tokio::time::timeout(timeout, reply_rx).await {
                    Ok(Ok(resp)) => {
                        guard.disarm();
                        let status = StatusCode::from_u16(resp.status)
                            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                        json_response(status, resp.body, zreq.is_head).map(Either::Left)
                    }
                    Ok(Err(_)) => {
                        let body = format!(
                            "{{\"error\":\"worker_unavailable\",\"worker_id\":{worker_id}}}"
                        );
                        json_response(
                            StatusCode::SERVICE_UNAVAILABLE,
                            Bytes::from(body),
                            zreq.is_head,
                        )
                        .map(Either::Left)
                    }
                    Err(_) => {
                        let body =
                            format!("{{\"error\":\"zpages_timeout\",\"worker_id\":{worker_id}}}");
                        json_response(StatusCode::GATEWAY_TIMEOUT, Bytes::from(body), zreq.is_head)
                            .map(Either::Left)
                    }
                };
            }

            let healthy_ids = shm.healthy_worker_ids();
            if healthy_ids.is_empty() {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    Bytes::from_static(b"{\"error\":\"no_healthy_workers\"}"),
                    zreq.is_head,
                )
                .map(Either::Left);
            }

            let futs = healthy_ids.into_iter().map(|worker_id| {
                let (pending, reply_rx) = build_zpage_pending(zreq.path);
                let guard_res = shm
                    .dispatch_to_worker(worker_id, pending)
                    .map(|cid| CorrelationCancelGuard::shm(shm, cid));
                async move {
                    let mut guard = match guard_res {
                        Ok(guard) => guard,
                        Err(ShmTargetError::NotFound) => {
                            return WorkerZPageOutcome::Error {
                                worker_id,
                                message: "worker_not_found".to_string(),
                            };
                        }
                        Err(ShmTargetError::Unhealthy) => {
                            return WorkerZPageOutcome::Error {
                                worker_id,
                                message: "worker_unhealthy".to_string(),
                            };
                        }
                        Err(
                            ShmTargetError::RingFull
                            | ShmTargetError::CorrelationFull
                            | ShmTargetError::SendFailed,
                        ) => {
                            return WorkerZPageOutcome::Error {
                                worker_id,
                                message: "worker_unavailable".to_string(),
                            };
                        }
                    };
                    match tokio::time::timeout(timeout, reply_rx).await {
                        Ok(Ok(resp)) => {
                            guard.disarm();
                            if resp.status != StatusCode::OK.as_u16() {
                                return WorkerZPageOutcome::Error {
                                    worker_id,
                                    message: format!("worker_status_{}", resp.status),
                                };
                            }
                            match serde_json::from_slice::<serde_json::Value>(&resp.body) {
                                Ok(payload) => WorkerZPageOutcome::Ok { worker_id, payload },
                                Err(_) => WorkerZPageOutcome::Error {
                                    worker_id,
                                    message: "invalid_json".to_string(),
                                },
                            }
                        }
                        Ok(Err(_)) => WorkerZPageOutcome::Error {
                            worker_id,
                            message: "worker_unavailable".to_string(),
                        },
                        Err(_) => WorkerZPageOutcome::Timeout { worker_id },
                    }
                }
            });

            let outcomes = futures_util::future::join_all(futs).await;
            let (status, body) = merge_shm_zpages_responses(zreq.path, outcomes);
            json_response(status, body, zreq.is_head).map(Either::Left)
        }
    }
}

/// Encode response headers into the compact binary format.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn encode_response_headers(headers: &[(Vec<u8>, Vec<u8>)]) -> Bytes {
    Bytes::from(encode_headers_compact(headers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::time::Duration;

    use http_body_util::BodyExt;
    use tokio::sync::mpsc;
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    use crate::assets::{CrossOriginIsolationMode, CrossOriginIsolationPolicy};
    use crate::backpressure::BackpressureConfig;
    use crate::batcher::Batch;
    use crate::config::{ServerConfig, StaticMountConfig};
    use crate::discovery::DiscoveryDocumentConfig;
    use crate::dispatcher::{Dispatcher, ShmDispatcher};
    use crate::routing::{RouteTable, Router, ZPAGES_HANDLER_ID, handler_id};
    use crate::zpages::{ZPagesConfig, ZPagesRequest};

    async fn read_http_body(resp: HttpResponse) -> Bytes {
        resp.into_body()
            .collect()
            .await
            .expect("collect response body")
            .to_bytes()
    }

    fn isolation_state(config: ServerConfig, routes: &[(&str, &str)]) -> Arc<ServerState> {
        let mut table = RouteTable::new();
        for (method, path) in routes {
            table.insert(method, path);
        }
        let (dispatcher, _) = Dispatcher::new_direct(16);
        Arc::new(ServerState::new(
            Arc::new(Router::from_table(table).unwrap()),
            Arc::new(dispatcher),
            Arc::new(config),
            Vec::new(),
        ))
    }

    #[tokio::test]
    async fn discovery_documents_answer_get_head_options_and_conditional_requests() {
        let preflight = vec![
            ("access-control-allow-origin".to_owned(), "*".to_owned()),
            ("allow".to_owned(), "GET, HEAD, OPTIONS".to_owned()),
        ];
        let documents = [
            (
                "/mcp/server-card",
                r#"{"name":"vertebra"}"#,
                "application/mcp-server-card+json",
            ),
            (
                "/.well-known/ai-catalog.json",
                r#"{"entries":[]}"#,
                "application/json",
            ),
        ];
        let state = isolation_state(
            ServerConfig {
                discovery: documents
                    .iter()
                    .map(|(path, body, content_type)| DiscoveryDocumentConfig {
                        path: (*path).to_owned(),
                        body: (*body).to_owned(),
                        content_type: (*content_type).to_owned(),
                        headers: vec![("access-control-allow-origin".to_owned(), "*".to_owned())],
                        preflight_headers: preflight.clone(),
                        ..DiscoveryDocumentConfig::default()
                    })
                    .chain([DiscoveryDocumentConfig {
                        path: "/rejected?query".to_owned(),
                        ..DiscoveryDocumentConfig::default()
                    }])
                    .collect(),
                ..ServerConfig::default()
            },
            &[],
        );
        let send = |method: Method, path: &'static str, if_none_match: Option<String>| {
            let state = Arc::clone(&state);
            async move {
                let mut request = Request::builder().method(method).uri(path);
                if let Some(value) = if_none_match {
                    request = request.header(header::IF_NONE_MATCH, value);
                }
                handle_buffered(request.body(Bytes::new()).unwrap(), state)
                    .await
                    .unwrap()
            }
        };

        for (path, body, content_type) in documents {
            let get = send(Method::GET, path, None).await;
            assert_eq!(get.status(), StatusCode::OK, "{path}");
            assert_eq!(get.headers()[header::CONTENT_TYPE], content_type);
            assert_eq!(get.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
            assert_eq!(
                get.headers()[header::CACHE_CONTROL],
                "public, max-age=60, must-revalidate"
            );
            let etag = get.headers()[header::ETAG].to_str().unwrap().to_owned();
            assert_eq!(read_http_body(get).await, body.as_bytes());

            let head = send(Method::HEAD, path, None).await;
            assert_eq!(head.status(), StatusCode::OK, "{path}");
            assert_eq!(head.headers()[header::ETAG], etag.as_str());
            assert!(read_http_body(head).await.is_empty());

            let options = send(Method::OPTIONS, path, None).await;
            assert_eq!(options.status(), StatusCode::NO_CONTENT, "{path}");
            assert_eq!(options.headers()[header::ALLOW], "GET, HEAD, OPTIONS");
            assert!(!options.headers().contains_key(header::ETAG));
            assert!(read_http_body(options).await.is_empty());

            let conditional = send(Method::GET, path, Some(format!("\"other\", W/{etag}"))).await;
            assert_eq!(conditional.status(), StatusCode::NOT_MODIFIED, "{path}");
            assert_eq!(conditional.headers()[header::ETAG], etag.as_str());
            assert!(read_http_body(conditional).await.is_empty());
        }

        for (method, path) in [
            (Method::GET, "/rejected"),
            (Method::GET, "/mcp/unregistered"),
            (Method::GET, "/.well-known/unregistered"),
        ] {
            let miss = send(method, path, None).await;
            assert_eq!(miss.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn scoped_cross_origin_isolation_applies_to_native_assets_and_conditional_replies() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("index.html"), "<html>Frontend</html>").unwrap();
        std::fs::write(
            directory.path().join("worker.js"),
            "self.onmessage = () => {};",
        )
        .unwrap();
        std::fs::write(directory.path().join("script.js"), "export {};").unwrap();
        std::fs::write(directory.path().join("module.wasm"), b"wasm").unwrap();
        for suffix in ["gz", "br", "zst"] {
            std::fs::write(
                directory.path().join(format!("module.wasm.{suffix}")),
                b"compressed wasm",
            )
            .unwrap();
        }
        std::fs::create_dir(directory.path().join("shared")).unwrap();
        std::fs::write(directory.path().join("shared/style.css"), "body {}").unwrap();

        for (mode, coep) in [
            (CrossOriginIsolationMode::RequireCorp, "require-corp"),
            (CrossOriginIsolationMode::Credentialless, "credentialless"),
        ] {
            let config = ServerConfig {
                frontend_asset_dir: Some(directory.path().to_string_lossy().into_owned()),
                cross_origin_isolation: CrossOriginIsolationPolicy {
                    mode,
                    frontend_prefix: "/site".into(),
                    worker_paths: vec!["/site/worker.js".into()],
                    shared_asset_prefixes: vec!["/site/shared".into()],
                },
                ..ServerConfig::default()
            };
            let state = isolation_state(config, &[("POST", "/site/api")]);

            for (method, path) in [("GET", "/site/index.html"), ("HEAD", "/site/nested")] {
                let request = Request::builder()
                    .method(method)
                    .uri(path)
                    .header(header::ACCEPT, "text/html")
                    .body(Bytes::new())
                    .unwrap();
                let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response.headers()["cross-origin-opener-policy"],
                    "same-origin"
                );
                assert_eq!(response.headers()["cross-origin-embedder-policy"], coep);
                assert_eq!(
                    response.headers()["cross-origin-resource-policy"],
                    "same-origin"
                );
                let etag = response.headers()[header::ETAG].clone();
                if method == "HEAD" {
                    assert!(read_http_body(response).await.is_empty());
                }
                let request = Request::builder()
                    .method(method)
                    .uri(path)
                    .header(header::ACCEPT, "text/html")
                    .header(header::IF_NONE_MATCH, etag)
                    .body(Bytes::new())
                    .unwrap();
                let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
                assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
                assert_eq!(
                    response.headers()["cross-origin-opener-policy"],
                    "same-origin"
                );
                assert_eq!(response.headers()["cross-origin-embedder-policy"], coep);
                assert_eq!(
                    response.headers()["cross-origin-resource-policy"],
                    "same-origin"
                );
            }

            for (path, destination, expect_coep) in [
                ("/site/worker.js", "empty", true),
                ("/site/script.js", "worker", true),
                ("/site/script.js", "script", false),
            ] {
                let request = Request::builder()
                    .uri(path)
                    .header("sec-fetch-dest", destination)
                    .body(Bytes::new())
                    .unwrap();
                let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert!(
                    !response
                        .headers()
                        .contains_key("cross-origin-opener-policy")
                );
                assert_eq!(
                    response
                        .headers()
                        .get("cross-origin-embedder-policy")
                        .and_then(|v| v.to_str().ok()),
                    expect_coep.then_some(coep)
                );
                assert_eq!(
                    response.headers()["cross-origin-resource-policy"],
                    "same-origin"
                );
                if path == "/site/script.js" {
                    assert!(
                        response
                            .headers()
                            .get_all(header::VARY)
                            .iter()
                            .any(|v| v == "Sec-Fetch-Dest")
                    );
                }
            }

            for (encoding, expected) in [
                ("identity", None),
                ("gzip", Some("gzip")),
                ("br", Some("br")),
                ("zstd", Some("zstd")),
            ] {
                let request = Request::builder()
                    .uri("/site/module.wasm")
                    .header(header::ACCEPT_ENCODING, encoding)
                    .body(Bytes::new())
                    .unwrap();
                let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.headers()[header::CONTENT_TYPE], "application/wasm");
                assert_eq!(
                    response.headers()["cross-origin-resource-policy"],
                    "same-origin"
                );
                assert_eq!(
                    response
                        .headers()
                        .get(header::CONTENT_ENCODING)
                        .and_then(|v| v.to_str().ok()),
                    expected
                );
                assert!(
                    !response
                        .headers()
                        .contains_key("cross-origin-embedder-policy")
                );
            }

            for (path, expected) in [
                ("/site/shared/style.css", StatusCode::OK),
                ("/site/api", StatusCode::METHOD_NOT_ALLOWED),
                ("/site/missing.json", StatusCode::NOT_FOUND),
                ("/site-admin/index.html", StatusCode::NOT_FOUND),
            ] {
                let request = Request::builder()
                    .uri(path)
                    .header(header::ACCEPT, "text/html")
                    .body(Bytes::new())
                    .unwrap();
                let response = handle_buffered(request, Arc::clone(&state)).await.unwrap();
                assert_eq!(response.status(), expected);
                assert!(
                    !response
                        .headers()
                        .contains_key("cross-origin-resource-policy")
                );
            }
        }
    }

    fn frontend_state(directory: &std::path::Path, dev_mode: bool) -> Arc<ServerState> {
        isolation_state(
            ServerConfig {
                frontend_asset_dir: Some(directory.to_string_lossy().into_owned()),
                cross_origin_isolation: CrossOriginIsolationPolicy {
                    mode: CrossOriginIsolationMode::RequireCorp,
                    frontend_prefix: "/site".into(),
                    ..CrossOriginIsolationPolicy::default()
                },
                dev_mode,
                ..ServerConfig::default()
            },
            &[],
        )
    }

    async fn frontend_get(
        state: &Arc<ServerState>,
        method: Method,
        path: &str,
        accept: &str,
    ) -> HttpResponse {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::ACCEPT, accept)
            .body(Bytes::new())
            .unwrap();
        handle_buffered(request, Arc::clone(state)).await.unwrap()
    }

    #[tokio::test]
    async fn frontend_miss_does_not_fall_back_for_asset_paths() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(directory.path().join(".vite")).unwrap();
        std::fs::write(
            directory.path().join(".vite/manifest.json"),
            r#"{"index.html":{"file":"assets/index-a1.js","css":["assets/index-a1.css"]}}"#,
        )
        .unwrap();
        std::fs::write(directory.path().join("index.html"), "<html>Frontend</html>").unwrap();
        let state = frontend_state(directory.path(), false);
        assert!(state.frontend_assets.as_ref().unwrap().is_indexed());

        let miss = frontend_get(&state, Method::GET, "/site/missing.json", "text/html").await;
        assert_eq!(miss.status(), StatusCode::NOT_FOUND);
        let navigation = frontend_get(&state, Method::GET, "/site/nested", "text/html").await;
        assert_eq!(navigation.status(), StatusCode::OK);
        assert_eq!(navigation.headers().get_all(header::LINK).iter().count(), 2);
        assert_eq!(
            read_http_body(navigation).await,
            Bytes::from_static(b"<html>Frontend</html>")
        );
    }

    #[tokio::test]
    async fn dev_mode_serves_files_created_after_startup() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("index.html"), "<html></html>").unwrap();
        let state = frontend_state(directory.path(), true);
        assert!(!state.frontend_assets.as_ref().unwrap().is_indexed());
        std::fs::write(directory.path().join("late.js"), "export {};").unwrap();
        let late = frontend_get(&state, Method::GET, "/site/late.js", "*/*").await;
        assert_eq!(late.status(), StatusCode::OK);
        assert_eq!(
            read_http_body(late).await,
            Bytes::from_static(b"export {};")
        );
    }

    #[tokio::test]
    async fn streamed_asset_body_matches_file_and_content_length() {
        let directory = tempfile::tempdir().unwrap();
        let payload: Vec<u8> = (0..1024 * 1024).map(|index| (index % 251) as u8).collect();
        std::fs::write(directory.path().join("module.wasm"), &payload).unwrap();
        let state = frontend_state(directory.path(), false);

        let response = frontend_get(&state, Method::GET, "/site/module.wasm", "*/*").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            payload.len().to_string().as_str()
        );
        assert!(matches!(response.body(), Either::Right(_)));
        assert_eq!(read_http_body(response).await, payload.as_slice());
    }

    #[tokio::test]
    async fn head_on_large_asset_has_headers_and_empty_body() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("module.wasm"),
            vec![7u8; 4 * 1024 * 1024],
        )
        .unwrap();
        let state = frontend_state(directory.path(), false);

        let response = frontend_get(&state, Method::HEAD, "/site/module.wasm", "*/*").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "4194304");
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/wasm");
        assert!(response.headers().contains_key(header::ETAG));
        assert!(read_http_body(response).await.is_empty());
    }

    #[tokio::test]
    async fn static_mount_conflicts_use_one_scoped_policy_and_leave_default_headers_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("index.html"), "<html>Frontend</html>").unwrap();
        let mount = StaticMountConfig {
            path_prefix: "/site".into(),
            directories: vec![directory.path().to_string_lossy().into_owned()],
            html_mode: true,
            headers: [("cross-origin-embedder-policy".into(), "unsafe-none".into())].into(),
            ..StaticMountConfig::default()
        };
        for (mode, expected) in [
            (CrossOriginIsolationMode::Off, "unsafe-none"),
            (CrossOriginIsolationMode::RequireCorp, "require-corp"),
        ] {
            let state = isolation_state(
                ServerConfig {
                    cross_origin_isolation: CrossOriginIsolationPolicy {
                        mode,
                        frontend_prefix: "/site".into(),
                        ..CrossOriginIsolationPolicy::default()
                    },
                    static_mounts: vec![mount.clone()],
                    ..ServerConfig::default()
                },
                &[],
            );
            let request = Request::builder().uri("/site").body(Bytes::new()).unwrap();
            let response = handle_buffered(request, state).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let embedder: Vec<_> = response
                .headers()
                .get_all("cross-origin-embedder-policy")
                .iter()
                .filter_map(|v| v.to_str().ok())
                .collect();
            assert_eq!(embedder, vec![expected]);
            assert_eq!(
                response
                    .headers()
                    .contains_key("cross-origin-opener-policy"),
                mode != CrossOriginIsolationMode::Off
            );
        }
    }

    fn make_direct_state(
        zpages: ZPagesConfig,
        with_user_taskz: bool,
        with_saturated_bp: bool,
    ) -> (
        Arc<ServerState>,
        mpsc::Receiver<Batch>,
        mpsc::Receiver<PendingRequest>,
    ) {
        let mut table = RouteTable::new();
        if with_user_taskz {
            table.insert("GET", "/taskz");
        }
        let router = Router::from_table(table).unwrap();
        let (mut dispatcher, batch_rx) = Dispatcher::new_direct(16);
        if with_saturated_bp {
            dispatcher = dispatcher.with_backpressure(BackpressureConfig {
                max_in_flight: 0,
                ..BackpressureConfig::default()
            });
        }
        let cfg = ServerConfig {
            zpages,
            ..ServerConfig::default()
        };
        let (collector_tx, collector_rx) = mpsc::channel(16);
        let state = Arc::new(ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(cfg),
            vec![collector_tx],
        ));
        (state, batch_rx, collector_rx)
    }

    fn make_shm_state(
        zpages: ZPagesConfig,
        worker_count: usize,
    ) -> (Arc<ServerState>, Arc<ShmDispatcher>, Vec<Arc<RingPair>>) {
        let pairs: Vec<Arc<RingPair>> = (0..worker_count)
            .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
            .collect();
        let shm = ShmDispatcher::new(
            pairs.clone(),
            64,
            crate::dispatcher::DEFAULT_STREAM_QUEUE_DEPTH,
        );
        let dispatcher = Dispatcher::from_shm(Arc::clone(&shm));
        let cfg = ServerConfig {
            zpages,
            ..ServerConfig::default()
        };
        let (collector_tx, _collector_rx) = mpsc::channel(16);
        let state = Arc::new(ServerState::new(
            Arc::new(Router::from_table(RouteTable::new()).unwrap()),
            Arc::new(dispatcher),
            Arc::new(cfg),
            vec![collector_tx],
        ));
        (state, shm, pairs)
    }

    #[tokio::test]
    async fn disabled_zpages_routes_to_user_app() {
        let (state, _batch_rx, mut collector_rx) =
            make_direct_state(ZPagesConfig::default(), true, false);
        let req = Request::builder()
            .method(Method::GET)
            .uri("/taskz")
            .body(Bytes::new())
            .unwrap();

        let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
        let pending = collector_rx
            .recv()
            .await
            .expect("user route should reach collector");
        assert_eq!(pending.handler_id, handler_id("GET", "/taskz"));
        assert_ne!(pending.handler_id, ZPAGES_HANDLER_ID);
        pending
            .reply
            .send(PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"user-taskz"),
                stream_rx: None,
            })
            .unwrap();

        let resp = resp_task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(read_http_body(resp).await.as_ref(), b"user-taskz");
    }

    #[tokio::test]
    async fn enabled_zpages_intercepts_above_backpressure() {
        let cfg = ZPagesConfig {
            enabled: true,
            bearer_token: None,
        };
        let (state, mut batch_rx, _collector_rx) = make_direct_state(cfg, true, true);
        let req = Request::builder()
            .method(Method::GET)
            .uri("/taskz")
            .body(Bytes::new())
            .unwrap();

        let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
        let mut batch = batch_rx
            .recv()
            .await
            .expect("zpages request should dispatch directly");
        assert_eq!(batch.requests.len(), 1);
        let pending = batch.requests.pop().unwrap();
        assert_eq!(pending.handler_id, ZPAGES_HANDLER_ID);
        assert_eq!(pending.path(), "/taskz");
        pending
            .reply
            .send(PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"{\"total_tasks\":1}"),
                stream_rx: None,
            })
            .unwrap();

        let resp = resp_task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(
            resp.headers()
                .get("cache-control")
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        assert_eq!(read_http_body(resp).await.as_ref(), b"{\"total_tasks\":1}");
    }

    #[tokio::test]
    async fn head_taskz_returns_empty_body() {
        let cfg = ZPagesConfig {
            enabled: true,
            bearer_token: None,
        };
        let (state, mut batch_rx, _collector_rx) = make_direct_state(cfg, false, false);
        let req = Request::builder()
            .method(Method::HEAD)
            .uri("/taskz")
            .body(Bytes::new())
            .unwrap();

        let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
        let mut batch = batch_rx
            .recv()
            .await
            .expect("zpages HEAD should dispatch directly");
        let pending = batch.requests.pop().unwrap();
        pending
            .reply
            .send(PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"{\"total_tasks\":3}"),
                stream_rx: None,
            })
            .unwrap();

        let resp = resp_task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert!(read_http_body(resp).await.is_empty());
    }

    #[tokio::test]
    async fn wedged_worker_returns_504_timeout() {
        let cfg = ZPagesConfig {
            enabled: true,
            bearer_token: None,
        };
        let (state, mut batch_rx, _collector_rx) = make_direct_state(cfg, false, false);
        let zreq = ZPagesRequest {
            path: "/taskz",
            is_head: false,
            target_worker: None,
        };

        let resp_task = tokio::spawn(async move {
            handle_zpages_request_with_timeout(zreq, &state, Duration::from_millis(50)).await
        });
        let _held_batch = batch_rx.recv().await.expect("receive wedged batch");

        let resp = resp_task.await.unwrap();
        assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            read_http_body(resp).await.as_ref(),
            b"{\"error\":\"zpages_timeout\"}"
        );
    }

    #[tokio::test]
    async fn shm_targeted_worker_dispatch_and_errors() {
        let cfg = ZPagesConfig {
            enabled: true,
            bearer_token: None,
        };
        let (state, shm, pairs) = make_shm_state(cfg, 2);

        // Target worker 1 only.
        let req = Request::builder()
            .method(Method::GET)
            .uri("/taskz?worker=1")
            .body(Bytes::new())
            .unwrap();
        let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));

        let view = loop {
            if let Ok(v) = pairs[1].request_ring.try_recv_view() {
                break v;
            }
            tokio::task::yield_now().await;
        };
        assert!(pairs[0].request_ring.try_recv_view().is_err());
        let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap.node(0).handler_id, ZPAGES_HANDLER_ID);
        let cid = snap.node(0).correlation_id;
        assert!(shm.complete_one(
            cid,
            PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"{\"worker\":1}"),
                stream_rx: None,
            },
        ));
        let resp = resp_task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(read_http_body(resp).await.as_ref(), b"{\"worker\":1}");

        // Out-of-range worker 9 returns 404.
        let req_missing = Request::builder()
            .method(Method::GET)
            .uri("/taskz?worker=9")
            .body(Bytes::new())
            .unwrap();
        let resp_missing = handle_buffered(req_missing, Arc::clone(&state))
            .await
            .unwrap();
        assert_eq!(resp_missing.status(), StatusCode::NOT_FOUND);
        let missing_json: serde_json::Value =
            serde_json::from_slice(&read_http_body(resp_missing).await).unwrap();
        assert_eq!(missing_json["error"], "worker_not_found");
        assert_eq!(missing_json["worker_id"], 9);
        assert_eq!(missing_json["worker_count"], 2);

        // Unhealthy worker 1 returns 503.
        shm.set_worker_healthy(1, false);
        let req_unhealthy = Request::builder()
            .method(Method::GET)
            .uri("/taskz?worker=1")
            .body(Bytes::new())
            .unwrap();
        let resp_unhealthy = handle_buffered(req_unhealthy, Arc::clone(&state))
            .await
            .unwrap();
        assert_eq!(resp_unhealthy.status(), StatusCode::SERVICE_UNAVAILABLE);
        let unhealthy_json: serde_json::Value =
            serde_json::from_slice(&read_http_body(resp_unhealthy).await).unwrap();
        assert_eq!(unhealthy_json["error"], "worker_unhealthy");
        assert_eq!(unhealthy_json["worker_id"], 1);
    }

    #[tokio::test]
    async fn shm_fanout_merges_two_workers_in_parallel() {
        let cfg = ZPagesConfig {
            enabled: true,
            bearer_token: None,
        };
        let (state, shm, pairs) = make_shm_state(cfg, 2);

        let req = Request::builder()
            .method(Method::GET)
            .uri("/taskz")
            .body(Bytes::new())
            .unwrap();
        let resp_task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));

        for (worker_id, pair) in pairs.iter().enumerate() {
            let view = loop {
                if let Ok(v) = pair.request_ring.try_recv_view() {
                    break v;
                }
                tokio::task::yield_now().await;
            };
            let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
            assert_eq!(snap.node(0).handler_id, ZPAGES_HANDLER_ID);
            let cid = snap.node(0).correlation_id;
            let body = serde_json::to_vec(&serde_json::json!({
                "total_tasks": worker_id + 1,
                "tasks": [{"id": worker_id, "name": format!("t{worker_id}")}],
                "loops": {"main": {"running": true}}
            }))
            .unwrap();
            assert!(shm.complete_one(
                cid,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from(body),
                    stream_rx: None,
                },
            ));
        }

        let resp = resp_task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json: serde_json::Value = serde_json::from_slice(&read_http_body(resp).await).unwrap();
        assert_eq!(json["total_tasks"], 3);
        assert_eq!(json["tasks"].as_array().unwrap().len(), 2);
        assert!(json["loops"].get("worker.0.main").is_some());
        assert!(json["loops"].get("worker.1.main").is_some());
        assert_eq!(json["workers"].as_array().unwrap().len(), 2);
        assert_eq!(shm.in_flight(), 0);
    }

    #[tokio::test]
    async fn shm_timeout_and_client_drop_reclaim_slots_immediately() {
        let cfg = ZPagesConfig {
            enabled: true,
            bearer_token: None,
        };
        let (state, shm, pairs) = make_shm_state(cfg, 2);

        // 1. Timeout case: worker 0 replies, worker 1 never replies.
        let zreq = ZPagesRequest {
            path: "/taskz",
            is_head: false,
            target_worker: None,
        };
        let state_clone = Arc::clone(&state);
        let resp_task = tokio::spawn(async move {
            handle_zpages_request_with_timeout(zreq, &state_clone, Duration::from_millis(50)).await
        });

        let view0 = loop {
            if let Ok(v) = pairs[0].request_ring.try_recv_view() {
                break v;
            }
            tokio::task::yield_now().await;
        };
        let snap0 = BatchSnapshot::from_mpmc_slot(view0).unwrap();
        assert!(shm.complete_one(
            snap0.node(0).correlation_id,
            PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"{\"total_tasks\":1,\"tasks\":[],\"loops\":{}}"),
                stream_rx: None,
            },
        ));
        // Drain worker 1 ring without replying.
        let _view1 = loop {
            if let Ok(v) = pairs[1].request_ring.try_recv_view() {
                break v;
            }
            tokio::task::yield_now().await;
        };

        let resp = resp_task.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(shm.in_flight(), 0);
        assert_eq!(shm.worker_in_flight(1), 0);

        // 2. Client drop case: poll once so requests are dispatched, then drop future.
        let mut drop_fut = Box::pin(handle_zpages_request_with_timeout(
            zreq,
            &state,
            Duration::from_secs(5),
        ));
        let waker = futures_util::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(drop_fut.as_mut().poll(&mut cx).is_pending());
        assert_eq!(shm.in_flight(), 2);
        drop(drop_fut);
        assert_eq!(shm.in_flight(), 0);
        assert_eq!(shm.worker_in_flight(0), 0);
        assert_eq!(shm.worker_in_flight(1), 0);
    }

    #[test]
    fn encode_header_map_compact_roundtrips_duplicates_and_long_values() {
        assert!(encode_header_map_compact(&HeaderMap::new()).is_empty());

        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("example.test"));
        headers.append(header::SET_COOKIE, HeaderValue::from_static("a=1"));
        headers.append(header::SET_COOKIE, HeaderValue::from_static("b=2"));
        let long_val = "x".repeat(512);
        headers.insert(
            http::HeaderName::from_static("x-long-value"),
            HeaderValue::from_str(&long_val).unwrap(),
        );

        let buf = encode_header_map_compact_vec(&headers);
        assert_eq!(buf.len(), buf.capacity());
        let encoded = encode_header_map_compact(&headers);
        let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(&encoded).collect();
        assert_eq!(decoded.len(), 4);
        assert!(decoded.contains(&(b"host".as_slice(), b"example.test".as_slice())));
        assert!(decoded.contains(&(b"set-cookie".as_slice(), b"a=1".as_slice())));
        assert!(decoded.contains(&(b"set-cookie".as_slice(), b"b=2".as_slice())));
        assert!(decoded.contains(&(b"x-long-value".as_slice(), long_val.as_bytes())));
    }

    #[tokio::test]
    async fn dispatch_request_pins_explicit_collector_shard_and_validates_buffered_encoding() {
        let mut table = RouteTable::new();
        table.insert("POST", "/echo");
        let router = Router::from_table(table).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(8);
        let (tx0, mut rx0) = mpsc::channel(8);
        let (tx1, mut rx1) = mpsc::channel(8);
        let state = Arc::new(ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(ServerConfig::default()),
            vec![tx0, tx1],
        ));

        let req = Request::builder()
            .method(Method::POST)
            .uri("/echo")
            .body(Bytes::from_static(b"hello"))
            .unwrap();
        let (parts, body) = req.into_parts();
        let resp_task = tokio::spawn(dispatch_request(
            parts,
            RequestBodySource::Buffered(body),
            None,
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            Some(1),
            false,
            None,
            Arc::clone(&state),
        ));
        let pending = rx1
            .recv()
            .await
            .expect("pinned shard 1 must receive request");
        assert!(
            rx0.try_recv().is_err(),
            "shard 0 must not receive pinned request"
        );
        assert_eq!(pending.body.as_ref(), b"hello");
        pending
            .reply
            .send(PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"ok"),
                stream_rx: None,
            })
            .unwrap();
        let resp = resp_task.await.unwrap().unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let bad_enc = Request::builder()
            .method(Method::POST)
            .uri("/echo")
            .header(header::CONTENT_ENCODING, "bogus-codec")
            .body(Bytes::from_static(b"data"))
            .unwrap();
        let resp_bad = handle_buffered(bad_enc, Arc::clone(&state)).await.unwrap();
        assert_eq!(resp_bad.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test]
    async fn handle_buffered_with_peer_propagates_real_peer_and_skips_unspecified() {
        let mut table = RouteTable::new();
        table.insert("GET", "/ping");
        let router = Router::from_table(table).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(8);
        let (tx, mut rx) = mpsc::channel(8);
        let state = Arc::new(ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(ServerConfig::default()),
            vec![tx],
        ));

        let real_peer: SocketAddr = "203.0.113.77:51234".parse().unwrap();
        let req1 = Request::builder()
            .method(Method::GET)
            .uri("/ping")
            .body(Bytes::new())
            .unwrap();
        let t1 = tokio::spawn(handle_buffered_with_peer(
            req1,
            real_peer,
            Arc::clone(&state),
        ));
        let pending1 = rx.recv().await.expect("routed request");
        assert_eq!(pending1.peer_addr, Some(real_peer));
        assert_eq!(pending1.flags, vertebra_core::protocol::flags::TLS);
        pending1
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::from_static(b"ok"),
            ))
            .unwrap();
        assert_eq!(t1.await.unwrap().unwrap().status(), StatusCode::OK);

        let req2 = Request::builder()
            .method(Method::GET)
            .uri("/ping")
            .body(Bytes::new())
            .unwrap();
        let t2 = tokio::spawn(handle_buffered(req2, Arc::clone(&state)));
        let pending2 = rx.recv().await.expect("routed request");
        assert_eq!(pending2.peer_addr, None);
        pending2
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::from_static(b"ok"),
            ))
            .unwrap();
        assert_eq!(t2.await.unwrap().unwrap().status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn root_mount_takes_any_method_but_not_an_authority_form_connect() {
        let mut table = RouteTable::new();
        table.insert("GET", "/page");
        let mount_id = table.insert_mount_prefix("/");
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(8);
        let (tx, mut rx) = mpsc::channel(8);
        let state = Arc::new(ServerState::new(
            Arc::new(Router::from_table(table).unwrap()),
            Arc::new(dispatcher),
            Arc::new(ServerConfig::default()),
            vec![tx],
        ));

        for method in ["TRACE", "PURGE"] {
            let req = Request::builder()
                .method(Method::from_bytes(method.as_bytes()).unwrap())
                .uri("/page")
                .body(Bytes::new())
                .unwrap();
            let task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
            let pending = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .unwrap_or_else(|_| panic!("{method} /page never reached the mount"))
                .expect("routed request");
            assert_eq!(pending.handler_id, mount_id, "{method}");
            pending
                .reply
                .send(PendingResponse::unary(200, Bytes::new(), Bytes::new()))
                .unwrap();
            assert_eq!(task.await.unwrap().unwrap().status(), StatusCode::OK);
        }

        let connect = Request::builder()
            .method(Method::CONNECT)
            .uri("example.com:443")
            .body(Bytes::new())
            .unwrap();
        let resp = handle_buffered(connect, Arc::clone(&state)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn dispatch_applies_proxy_headers_allowed_hosts_and_outer_structured_logging() {
        use std::io::{self, Write};
        use std::sync::Mutex;

        use crate::access_log::{AccessLogFormat, RequestLoggingOffloadConfig};
        use crate::config::AllowedHostsOffloadConfig;
        use crate::cors::CorsOffloadConfig;
        use crate::tls::ProxyHeadersOffloadConfig;

        struct SharedBuf(Arc<Mutex<Vec<u8>>>);
        impl Write for SharedBuf {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut table = RouteTable::new();
        table.insert("GET", "/items");
        table.insert("GET", "/health");
        let router = Router::from_table(table).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
        let (tx, mut rx) = mpsc::channel(16);

        let cfg = ServerConfig {
            proxy_headers: Some(ProxyHeadersOffloadConfig {
                trusted_hosts: vec!["10.0.0.0/8".to_string()],
                trusted_proxy_hops: None,
                strip_untrusted: true,
            }),
            allowed_hosts: Some(AllowedHostsOffloadConfig {
                allowed_hosts: vec!["example.com".to_string(), "*.api.example.com".to_string()],
                exclude_paths: vec!["/health".to_string()],
                www_redirect: true,
                redirect_domains: Vec::new(),
            }),
            cors: Some(CorsOffloadConfig {
                allow_origins: vec!["https://app.example.com".to_string()],
                allow_methods: vec!["GET".to_string(), "POST".to_string()],
                allow_headers: vec!["Authorization".to_string()],
                ..CorsOffloadConfig::default()
            }),
            ..ServerConfig::default()
        };

        let log_cfg = RequestLoggingOffloadConfig {
            enabled: true,
            request_fields: vec![
                "method".to_string(),
                "path".to_string(),
                "query".to_string(),
                "headers".to_string(),
                "client_ip".to_string(),
                "scheme".to_string(),
                "host".to_string(),
                "request_id".to_string(),
                "trace_id".to_string(),
                "span_id".to_string(),
            ],
            response_fields: vec![
                "status".to_string(),
                "headers".to_string(),
                "body_size".to_string(),
                "duration_ms".to_string(),
            ],
            obfuscate_headers: vec!["Authorization".to_string(), "Set-Cookie".to_string()],
            obfuscate_cookies: vec!["sid".to_string()],
            redacted_value: "***".to_string(),
            exclude_paths: vec!["/health".to_string()],
            format: Some("json".to_string()),
        };

        let sink = Arc::new(Mutex::new(Vec::new()));
        let logger = Arc::new(AccessLogger::with_request_logging_writer(
            AccessLogFormat::Json,
            log_cfg,
            SharedBuf(Arc::clone(&sink)),
        ));

        let mut state = ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(cfg),
            vec![tx],
        );
        state.access_logger = Some(Arc::clone(&logger));
        let state = Arc::new(state);

        let trusted_proxy: SocketAddr = "10.0.0.5:45000".parse().unwrap();
        let untrusted_peer: SocketAddr = "198.51.100.8:45000".parse().unwrap();

        let (routed_parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/items?page=2")
            .header(header::HOST, "internal.local")
            .header("x-forwarded-for", "203.0.113.10")
            .header("x-forwarded-proto", "https")
            .header("x-forwarded-host", "v1.api.example.com")
            .header(header::AUTHORIZATION, "Bearer top-secret")
            .body(())
            .unwrap()
            .into_parts();
        let routed_task = tokio::spawn(dispatch_request(
            routed_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            trusted_proxy,
            None,
            false,
            None,
            Arc::clone(&state),
        ));
        let pending = rx.recv().await.expect("routed request");
        assert_eq!(
            pending.peer_addr,
            Some(SocketAddr::new(
                std::net::IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10)),
                0
            ))
        );
        assert_eq!(pending.flags, vertebra_core::protocol::flags::TLS);
        let resp_hdrs = encode_headers_compact(&[
            (b"x-request-id".as_slice(), b"resp-req-7".as_slice()),
            (
                b"traceparent".as_slice(),
                b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".as_slice(),
            ),
            (b"set-cookie".as_slice(), b"sid=secret; HttpOnly".as_slice()),
        ]);
        pending
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::from(resp_hdrs),
                Bytes::from_static(b"ok"),
            ))
            .unwrap();
        assert_eq!(routed_task.await.unwrap().unwrap().status(), StatusCode::OK);

        let (www_parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/items?x=1")
            .header(header::HOST, "www.example.com")
            .header("x-forwarded-proto", "https")
            .body(())
            .unwrap()
            .into_parts();
        let www_resp = dispatch_request(
            www_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            trusted_proxy,
            None,
            false,
            None,
            Arc::clone(&state),
        )
        .await
        .unwrap();
        assert_eq!(www_resp.status(), StatusCode::MOVED_PERMANENTLY);
        assert_eq!(
            www_resp.headers()[header::LOCATION],
            "https://example.com/items?x=1"
        );

        let (bad_host_parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/items")
            .header(header::HOST, "evil.test")
            .header("x-forwarded-host", "example.com")
            .body(())
            .unwrap()
            .into_parts();
        let bad_host_resp = dispatch_request(
            bad_host_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            untrusted_peer,
            None,
            false,
            None,
            Arc::clone(&state),
        )
        .await
        .unwrap();
        assert_eq!(bad_host_resp.status(), StatusCode::BAD_REQUEST);

        let (not_found_parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/missing")
            .header(header::HOST, "example.com")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(
            dispatch_request(
                not_found_parts,
                RequestBodySource::Buffered(Bytes::new()),
                None,
                untrusted_peer,
                None,
                false,
                None,
                Arc::clone(&state),
            )
            .await
            .unwrap()
            .status(),
            StatusCode::NOT_FOUND
        );

        let (method_parts, _) = Request::builder()
            .method(Method::DELETE)
            .uri("/items")
            .header(header::HOST, "example.com")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(
            dispatch_request(
                method_parts,
                RequestBodySource::Buffered(Bytes::new()),
                None,
                untrusted_peer,
                None,
                false,
                None,
                Arc::clone(&state),
            )
            .await
            .unwrap()
            .status(),
            StatusCode::METHOD_NOT_ALLOWED
        );

        let (preflight_parts, _) = Request::builder()
            .method(Method::OPTIONS)
            .uri("/items")
            .header(header::HOST, "example.com")
            .header(header::ORIGIN, "https://app.example.com")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(
            dispatch_request(
                preflight_parts,
                RequestBodySource::Buffered(Bytes::new()),
                None,
                untrusted_peer,
                None,
                false,
                None,
                Arc::clone(&state),
            )
            .await
            .unwrap()
            .status(),
            StatusCode::NO_CONTENT
        );

        let (excluded_parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/health")
            .header(header::HOST, "evil.test")
            .body(())
            .unwrap()
            .into_parts();
        let excluded_task = tokio::spawn(dispatch_request(
            excluded_parts,
            RequestBodySource::Buffered(Bytes::new()),
            None,
            untrusted_peer,
            None,
            false,
            None,
            Arc::clone(&state),
        ));
        let health_pending = rx.recv().await.expect("excluded path bypasses host check");
        health_pending
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::from_static(b"ok"),
            ))
            .unwrap();
        assert_eq!(
            excluded_task.await.unwrap().unwrap().status(),
            StatusCode::OK
        );

        assert!(logger.flush(Duration::from_secs(5)));
        let text = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        let records: Vec<serde_json::Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).expect("valid json log line"))
            .collect();
        assert_eq!(
            records.len(),
            6,
            "expected 6 logged requests (excluding /health), got {records:?}"
        );
        assert_eq!(records[0]["status"], 200);
        assert_eq!(records[0]["client_ip"], "203.0.113.10");
        assert_eq!(records[0]["scheme"], "https");
        assert_eq!(records[0]["host"], "v1.api.example.com");
        assert_eq!(records[0]["query"], "page=2");
        assert_eq!(records[0]["request_id"], "resp-req-7");
        assert_eq!(records[0]["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(records[0]["span_id"], "00f067aa0ba902b7");
        assert_eq!(records[0]["headers"]["authorization"], "***");
        assert_eq!(records[0]["response_headers"]["set-cookie"], "***");

        assert_eq!(records[1]["status"], 301);
        assert_eq!(records[2]["status"], 400);
        assert_eq!(records[3]["status"], 404);
        assert_eq!(records[4]["status"], 405);
        assert_eq!(records[5]["status"], 204);
    }

    #[test]
    fn server_state_text_request_logging_formats_key_value_not_literal_text() {
        use crate::access_log::{RequestLoggingOffloadConfig, StructuredLogContext};

        let cfg = ServerConfig {
            request_logging: Some(RequestLoggingOffloadConfig {
                enabled: true,
                request_fields: vec!["method".to_string(), "path".to_string()],
                response_fields: vec!["status".to_string()],
                format: Some("text".to_string()),
                ..RequestLoggingOffloadConfig::default()
            }),
            ..ServerConfig::default()
        };
        let router = Router::from_table(RouteTable::new()).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(4);
        let (tx, _rx) = mpsc::channel(4);
        let state = ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(cfg),
            vec![tx],
        );
        let logger = state.access_logger.as_ref().expect("access logger active");
        let formatted = logger.format_structured(&StructuredLogContext {
            method: "POST",
            path: "/orders",
            query: None,
            protocol: "HTTP/1.1",
            scheme: "https",
            host: "api.example.com",
            client_ip: "127.0.0.1",
            referer: "-",
            user_agent: "test",
            request_id: None,
            trace_context: None,
            request_headers: None,
            status: 201,
            response_bytes: 12,
            duration_micros: 200,
            response_headers: None,
        });
        assert_eq!(formatted, "method=POST path=/orders status=201");
    }

    #[tokio::test]
    async fn static_mount_disk_spa_enforces_exclusions_accept_metadata_and_cache_options() {
        let root_dir = tempfile::tempdir().unwrap();
        let app_dir = tempfile::tempdir().unwrap();
        std::fs::write(root_dir.path().join("index.html"), "<html>Root SPA</html>").unwrap();
        std::fs::write(root_dir.path().join("module.wasm"), b"\0asm\x01\0\0\0").unwrap();
        std::fs::write(root_dir.path().join("module.wasm.gz"), b"compressed-wasm").unwrap();
        std::fs::create_dir_all(root_dir.path().join("assets")).unwrap();
        std::fs::write(
            root_dir.path().join("assets/app-12345678.js"),
            "console.log('ok');",
        )
        .unwrap();
        std::fs::write(
            root_dir.path().join("tauri.conf.json"),
            r#"{"productName":"secret"}"#,
        )
        .unwrap();
        std::fs::create_dir_all(root_dir.path().join(".vertebra")).unwrap();
        std::fs::write(
            root_dir.path().join(".vertebra/secret.json"),
            r#"{"token":"secret"}"#,
        )
        .unwrap();
        std::fs::write(app_dir.path().join("index.html"), "<html>App SPA</html>").unwrap();

        let ping_handler = handler_id("GET", "/app/api/ping");
        let mut table = RouteTable::new();
        table.insert("GET", "/app/api/ping");
        let router = Router::from_table(table).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
        let (collector_tx, mut collector_rx) = mpsc::channel(16);
        let state = Arc::new(ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(ServerConfig {
                static_mounts: vec![
                    StaticMountConfig {
                        path_prefix: "/app".to_string(),
                        directories: vec![app_dir.path().to_string_lossy().into_owned()],
                        html_mode: true,
                        ..StaticMountConfig::default()
                    },
                    StaticMountConfig {
                        path_prefix: "/".to_string(),
                        directories: vec![root_dir.path().to_string_lossy().into_owned()],
                        html_mode: true,
                        exclude_prefixes: vec!["/api".to_string()],
                        precompressed: false,
                        immutable_max_age_secs: 7_200,
                        default_max_age_secs: 90,
                        ..StaticMountConfig::default()
                    },
                ],
                ..ServerConfig::default()
            }),
            vec![collector_tx],
        ));

        for path in ["/", "/dashboard", "/dashboard/", "/apiv2/page"] {
            let req = Request::builder()
                .uri(path)
                .header(header::ACCEPT, "text/html")
                .body(Bytes::new())
                .unwrap();
            let resp = handle_buffered(req, Arc::clone(&state)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{path}");
            assert_eq!(
                read_http_body(resp).await.as_ref(),
                b"<html>Root SPA</html>"
            );
        }

        for (path, accept) in [
            ("/api/missing", Some("text/html")),
            ("/assets/missing.js", Some("text/html")),
            ("/dashboard", Some("application/json")),
            ("/dashboard", Some("*/*")),
            ("/tauri.conf.json", Some("text/html")),
            ("/.vertebra/secret.json", Some("text/html")),
        ] {
            let mut builder = Request::builder().uri(path);
            if let Some(accept_val) = accept {
                builder = builder.header(header::ACCEPT, accept_val);
            }
            let resp = handle_buffered(builder.body(Bytes::new()).unwrap(), Arc::clone(&state))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{path} ({accept:?})");
        }

        let ping_req = Request::builder()
            .uri("/app/api/ping")
            .header(header::ACCEPT, "text/html")
            .body(Bytes::new())
            .unwrap();
        let ping_task = tokio::spawn(handle_buffered(ping_req, Arc::clone(&state)));
        let pending = collector_rx
            .recv()
            .await
            .expect("registered route under non-root SPA must bypass fallback");
        assert_eq!(pending.handler_id, ping_handler);
        pending
            .reply
            .send(PendingResponse::unary(
                200,
                Bytes::new(),
                Bytes::from_static(b"pong"),
            ))
            .unwrap();
        let ping_resp = ping_task.await.unwrap().unwrap();
        assert_eq!(ping_resp.status(), StatusCode::OK);
        assert_eq!(read_http_body(ping_resp).await.as_ref(), b"pong");

        let wasm_req = Request::builder()
            .uri("/module.wasm")
            .header(header::ACCEPT_ENCODING, "gzip, br")
            .body(Bytes::new())
            .unwrap();
        let wasm_resp = handle_buffered(wasm_req, Arc::clone(&state)).await.unwrap();
        assert_eq!(wasm_resp.status(), StatusCode::OK);
        assert_eq!(
            wasm_resp.headers()[header::CONTENT_TYPE],
            "application/wasm"
        );
        assert!(!wasm_resp.headers().contains_key(header::CONTENT_ENCODING));
        assert_eq!(
            wasm_resp.headers()[header::CACHE_CONTROL],
            "public, max-age=90"
        );
        assert_eq!(read_http_body(wasm_resp).await.as_ref(), b"\0asm\x01\0\0\0");

        let js_req = Request::builder()
            .uri("/assets/app-12345678.js")
            .body(Bytes::new())
            .unwrap();
        let js_resp = handle_buffered(js_req, Arc::clone(&state)).await.unwrap();
        assert_eq!(js_resp.status(), StatusCode::OK);
        assert_eq!(
            js_resp.headers()[header::CACHE_CONTROL],
            "public, max-age=7200, immutable"
        );
        assert!(collector_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn static_mount_dynamic_shell_offload_serves_assets_and_delegates_shell_routes() {
        let dist_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dist_dir.path().join("index.html"),
            "<html>Disk Shell</html>",
        )
        .unwrap();
        std::fs::create_dir_all(dist_dir.path().join("assets")).unwrap();
        std::fs::write(
            dist_dir.path().join("assets/app-12345678.js"),
            "export const ok = true;",
        )
        .unwrap();

        let root_handler = handler_id("GET", "/");
        let spa_handler = handler_id("GET", "/*spa_path");
        let mut table = RouteTable::new();
        table.insert("GET", "/");
        table.insert("GET", "/*spa_path");
        let router = Router::from_table(table).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
        let (collector_tx, mut collector_rx) = mpsc::channel(16);
        let state = Arc::new(ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(ServerConfig {
                static_mounts: vec![StaticMountConfig {
                    path_prefix: "/".to_string(),
                    directories: vec![dist_dir.path().to_string_lossy().into_owned()],
                    html_mode: false,
                    exclude_prefixes: vec!["/index.html".to_string(), "/api".to_string()],
                    ..StaticMountConfig::default()
                }],
                ..ServerConfig::default()
            }),
            vec![collector_tx],
        ));

        let asset_req = Request::builder()
            .uri("/assets/app-12345678.js")
            .body(Bytes::new())
            .unwrap();
        let asset_resp = handle_buffered(asset_req, Arc::clone(&state))
            .await
            .unwrap();
        assert_eq!(asset_resp.status(), StatusCode::OK);
        assert_eq!(
            read_http_body(asset_resp).await.as_ref(),
            b"export const ok = true;"
        );
        assert!(
            collector_rx.try_recv().is_err(),
            "hashed asset must be served directly in Rust"
        );

        for (path, expected_handler, body) in [
            ("/", root_handler, b"dynamic-root".as_slice()),
            ("/index.html", spa_handler, b"dynamic-index".as_slice()),
            ("/dashboard", spa_handler, b"dynamic-dashboard".as_slice()),
        ] {
            let req = Request::builder()
                .uri(path)
                .header(header::ACCEPT, "text/html")
                .body(Bytes::new())
                .unwrap();
            let task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
            let pending = collector_rx
                .recv()
                .await
                .unwrap_or_else(|| panic!("{path} must dispatch to registered fallback route"));
            assert_eq!(pending.handler_id, expected_handler, "{path}");
            pending
                .reply
                .send(PendingResponse::unary(
                    200,
                    Bytes::new(),
                    Bytes::copy_from_slice(body),
                ))
                .unwrap();
            let resp = task.await.unwrap().unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{path}");
            assert_eq!(read_http_body(resp).await.as_ref(), body, "{path}");
        }
    }

    #[tokio::test]
    async fn html_mode_mount_root_serves_index_when_only_other_method_is_registered() {
        let root_dir = tempfile::tempdir().unwrap();
        let app_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            root_dir.path().join("index.html"),
            "<html>Root Index</html>",
        )
        .unwrap();
        std::fs::write(app_dir.path().join("index.html"), "<html>App Index</html>").unwrap();

        let post_root_handler = handler_id("POST", "/");
        let post_app_handler = handler_id("POST", "/app");
        let mut table = RouteTable::new();
        table.insert("POST", "/");
        table.insert("POST", "/app");
        table.insert("POST", "/app/api");
        let router = Router::from_table(table).unwrap();
        let (dispatcher, _batch_rx) = Dispatcher::new_direct(16);
        let (collector_tx, mut collector_rx) = mpsc::channel(16);
        let state = Arc::new(ServerState::new(
            Arc::new(router),
            Arc::new(dispatcher),
            Arc::new(ServerConfig {
                static_mounts: vec![
                    StaticMountConfig {
                        path_prefix: "/app".to_string(),
                        directories: vec![app_dir.path().to_string_lossy().into_owned()],
                        html_mode: true,
                        ..StaticMountConfig::default()
                    },
                    StaticMountConfig {
                        path_prefix: "/".to_string(),
                        directories: vec![root_dir.path().to_string_lossy().into_owned()],
                        html_mode: true,
                        ..StaticMountConfig::default()
                    },
                ],
                ..ServerConfig::default()
            }),
            vec![collector_tx],
        ));

        for (method, path, expected_body) in [
            (Method::GET, "/", b"<html>Root Index</html>".as_slice()),
            (Method::HEAD, "/", b"".as_slice()),
            (Method::GET, "/app", b"<html>App Index</html>".as_slice()),
            (Method::GET, "/app/", b"<html>App Index</html>".as_slice()),
            (Method::HEAD, "/app", b"".as_slice()),
        ] {
            let req = Request::builder()
                .method(method.clone())
                .uri(path)
                .body(Bytes::new())
                .unwrap();
            let resp = handle_buffered(req, Arc::clone(&state)).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{method} {path}");
            assert_eq!(
                read_http_body(resp).await.as_ref(),
                expected_body,
                "{method} {path}"
            );
        }

        // Non-root sub-path registered for POST must still return 405 on GET, even with text/html.
        let sub_req = Request::builder()
            .method(Method::GET)
            .uri("/app/api")
            .header(header::ACCEPT, "text/html")
            .body(Bytes::new())
            .unwrap();
        let sub_resp = handle_buffered(sub_req, Arc::clone(&state)).await.unwrap();
        assert_eq!(sub_resp.status(), StatusCode::METHOD_NOT_ALLOWED);

        // POST requests at both mount roots continue dispatching to their registered handlers.
        for (path, expected_handler, reply_body) in [
            ("/", post_root_handler, b"posted-root".as_slice()),
            ("/app", post_app_handler, b"posted-app".as_slice()),
        ] {
            let req = Request::builder()
                .method(Method::POST)
                .uri(path)
                .body(Bytes::from_static(b"body"))
                .unwrap();
            let task = tokio::spawn(handle_buffered(req, Arc::clone(&state)));
            let pending = collector_rx
                .recv()
                .await
                .unwrap_or_else(|| panic!("POST {path} must dispatch to registered handler"));
            assert_eq!(pending.handler_id, expected_handler, "POST {path}");
            pending
                .reply
                .send(PendingResponse::unary(
                    200,
                    Bytes::new(),
                    Bytes::copy_from_slice(reply_body),
                ))
                .unwrap();
            let resp = task.await.unwrap().unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "POST {path}");
            assert_eq!(
                read_http_body(resp).await.as_ref(),
                reply_body,
                "POST {path}"
            );
        }
    }
}
