//! Response construction and the top-level request dispatch function.
//!
//! `handle_with_peer_shard` and `handle_tls_with_peer_shard` are the `service_fn` targets for
//! plain and TLS connections.

mod encode;
mod intercepts;
mod ws_upgrade;
mod zpages;

pub use crate::body::{FrameReceiver, HttpResponse, ResponseBody, full_body, stream_body};
use crate::body::{PermitGuardBody, StreamingBody, boxed_body};
pub(crate) use encode::etag_matches_if_none_match;
pub use encode::{
    McpObservabilityHeaders, build_response, encode_header_map_compact, encode_response_headers,
    extract_mcp_observability_headers,
};
pub(crate) use zpages::CorrelationCancelGuard;

use crate::access_log::extract_trace_context;
use crate::backpressure::AdmissionPermit;
use crate::batcher::{PendingRequest, PendingResponse, http_version_tag};
use crate::config::AllowedHostDecision;
use crate::discovery::DiscoveryOutcome;
use crate::grpc::parse_grpc_timeout;
use crate::hmr;
use crate::routing::{DISCOVERY_HANDLER_ID, RouteResolution};
use crate::server::{ServerState, StreamingRequestContext};
use crate::tls::ClientIdentity;
use crate::ws_mount::is_h2_websocket_connect_parts;
use bytes::Bytes;
use encode::{
    build_response_with_offloads, capture_request_log_state, collect_request_body, emit_access_log,
    has_multipart_content_type, validate_content_type_headers, validate_empty_body_headers,
    validate_multipart_request, validate_non_multipart_body,
};
use http::header::HeaderName;
use http::uri::PathAndQuery;
use http::{HeaderValue, Method, Response, StatusCode, header};
use http_body_util::Full;
use hyper::Request;
use hyper::body::{Body, Incoming};
use hyper::upgrade::OnUpgrade;
use intercepts::{
    error_response, handle_not_found_fallback, handle_sse_subscribe, is_grpc_request,
    is_pprof_request, match_sse_topic, method_not_allowed_response, needs_upgrade_interceptor,
    rejection_response, try_intercept_cors_preflight, try_intercept_discovery,
    try_intercept_health, try_intercept_openapi, try_intercept_pprof, try_intercept_static_mounts,
    try_intercept_upgrade, try_preflight_zpages, validate_grpc_timeout, www_redirect_response,
};
use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::sync::oneshot;
use tracing::{debug, warn};
use vertebra_core::transport::{MAX_CUSTOM_METHOD_LEN, METHOD_TAG_CUSTOM, method_tag_from_str};
use zpages::handle_zpages_request;

const HDR_MCP_METHOD: HeaderName = HeaderName::from_static("x-mcp-method");
const HDR_MCP_NAME: HeaderName = HeaderName::from_static("x-mcp-name");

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
    if state.config.dev_mode {
        let is_hmr = {
            let norm = vertebra_core::router::collapse_repeated_slashes(req.uri().path());
            state.hmr.handles_path(norm.as_ref())
        };
        if is_hmr {
            let hmr_resp = hmr::handle(req, state).await;
            let (parts, body) = hmr_resp.into_parts();
            return Ok(Response::from_parts(parts, ResponseBody::Full(body)));
        }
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
    handle_buffered_with_peer_identity(req, peer, None, state).await
}

/// Shared ingress request handler for protocols supplying pre-buffered request bodies with an
/// explicit peer address and optional verified mTLS client identity (HTTP/3 QUIC).
pub async fn handle_buffered_with_peer_identity(
    req: Request<Bytes>,
    peer: SocketAddr,
    peer_identity: Option<Arc<ClientIdentity>>,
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
        peer_identity,
        state,
    )
    .await
}

/// Validate inbound `Host` headers and URI `:authority` consistency per RFC 9110.
pub(crate) fn has_valid_inbound_host(
    headers: &http::HeaderMap,
    authority: Option<&http::uri::Authority>,
) -> bool {
    let mut hosts = headers.get_all(header::HOST).iter();
    let header_host = match hosts.next() {
        Some(first) => {
            if hosts.next().is_some() {
                return false;
            }
            let Ok(raw) = first.to_str() else {
                return false;
            };
            let trimmed = raw.trim_matches(|c| matches!(c, ' ' | '\t'));
            if !crate::config::is_valid_host_header(trimmed) {
                return false;
            }
            Some(trimmed)
        }
        None => None,
    };

    let authority_host = if let Some(auth) = authority {
        let raw = auth.as_str();
        if !crate::config::is_valid_host_header(raw) {
            return false;
        }
        Some(raw)
    } else {
        None
    };

    if let (Some(h), Some(a)) = (header_host, authority_host)
        && !h.eq_ignore_ascii_case(a)
    {
        return false;
    }

    true
}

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
    let inbound_host_valid = has_valid_inbound_host(&parts.headers, parts.uri.authority());
    let had_forwarded_header =
        state.zpages_endpoint.is_enabled() && crate::zpages::has_forwarded_header(&parts.headers);
    if inbound_host_valid {
        let outcome = crate::tls::apply_ingress_proxy_headers(
            &mut parts.headers,
            peer_addr,
            secure,
            &state.config.trusted_proxies,
            state.proxy_headers.as_ref(),
        );
        peer_addr = outcome.effective_peer;
        secure = outcome.effective_secure;

        if let Some(identity) = peer_identity.as_deref() {
            crate::tls::inject_verified_client_identity_headers(&mut parts.headers, identity);
        }
    }

    let log_capture = state.access_logger.as_ref().and_then(|logger| {
        let norm_path = vertebra_core::router::collapse_repeated_slashes(parts.uri.path());
        if logger.is_path_excluded(norm_path.as_ref()) {
            return None;
        }
        Some(capture_request_log_state(logger, &parts, peer_addr, secure))
    });

    #[cfg(feature = "otel-otlp")]
    let otel_span = crate::otlp::is_active().then(|| {
        let span = tracing::info_span!(
            "http.server.request",
            http.request.method = %parts.method,
            url.path = %parts.uri.path(),
            http.response.status_code = tracing::field::Empty,
        );
        if !span.is_disabled() {
            crate::otlp::attach_w3c_parent(&span, extract_trace_context(&parts.headers).as_ref());
        }
        span
    });

    let mut resp = if !inbound_host_valid {
        let mut bad = error_response(StatusCode::BAD_REQUEST, "Invalid host header");
        if parts.version == http::Version::HTTP_11 && parts.headers.contains_key(header::UPGRADE) {
            bad.headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
        }
        bad
    } else {
        let inner = dispatch_request_inner(
            &mut parts,
            body,
            on_upgrade,
            peer_addr,
            collector_shard,
            secure,
            peer_identity,
            had_forwarded_header,
            &state,
        );
        #[cfg(feature = "otel-otlp")]
        let resp = if let Some(ref span) = otel_span {
            tracing::Instrument::instrument(inner, span.clone()).await
        } else {
            inner.await
        };
        #[cfg(not(feature = "otel-otlp"))]
        let resp = inner.await;
        resp
    };
    #[cfg(feature = "otel-otlp")]
    if let Some(ref span) = otel_span {
        span.record(
            "http.response.status_code",
            i64::from(resp.status().as_u16()),
        );
    }
    apply_server_header(resp.headers_mut(), state.server_header.as_ref());
    if let Some(port) = state.http3_port {
        crate::http3::inject_alt_svc_header(
            resp.headers_mut(),
            port,
            state.config.http3.alt_svc_max_age,
        );
    }
    if let (Some(logger), Some(captured)) = (&state.access_logger, log_capture) {
        emit_access_log(logger, captured, &parts, &resp);
    }
    Ok(resp)
}

pub(crate) fn apply_server_header(
    headers: &mut http::HeaderMap,
    server_header: Option<&http::HeaderValue>,
) {
    if let Some(value) = server_header
        && !headers.contains_key(header::SERVER)
    {
        headers.insert(header::SERVER, value.clone());
    }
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

#[inline]
fn resolve_route<'r>(
    state: &'r ServerState,
    method: &Method,
    path: &'r str,
) -> RouteResolution<'r> {
    if state.router.route_count() == 0 && state.router.mount_count() == 0 {
        return RouteResolution::NotFound;
    }
    state.router.resolve_method(method, path)
}

async fn dispatch_routed_request(
    parts: &mut http::request::Parts,
    body: RequestBodySource,
    routed: RoutedMeta,
    permit: Option<AdmissionPermit<'_>>,
    state: &ServerState,
    normalized_path: Option<&str>,
) -> HttpResponse {
    let body_bytes = match body {
        RequestBodySource::Incoming(inc) if inc.size_hint().exact() == Some(0) => {
            if let Some(resp) = validate_empty_body_headers(&parts.headers) {
                return resp;
            }
            Bytes::new()
        }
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
    } else if let Some(resp) =
        validate_non_multipart_body(parts, &body_bytes, routed.is_grpc, routed.is_mcp, state)
    {
        return resp;
    }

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
        .path_and_query()
        .cloned()
        .unwrap_or_else(|| PathAndQuery::from_static("/"));
    let req_path = state.compiled_compression.as_ref().map(|_| {
        let path = normalized_path.unwrap_or_else(|| parts.uri.path());
        if path.is_empty() { "/" } else { path }
    });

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

    let collector = routed.collector_shard.map_or_else(
        || state.get_collector(),
        |s| &state.collector_shards[s % state.collector_shards.len()],
    );
    if collector.send(pending).await.is_err() {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "server shutting down");
    }
    let hyper_resp = match reply_rx.await {
        Ok(resp) => {
            let cors_origin = state
                .cors
                .as_ref()
                .and_then(|_| parts.headers.get(header::ORIGIN));
            let accept_encoding = state
                .compiled_compression
                .as_ref()
                .and_then(|_| parts.headers.get(header::ACCEPT_ENCODING));
            build_response_with_offloads(
                resp,
                is_head,
                state.cors.as_ref(),
                cors_origin,
                state.compiled_compression.as_ref(),
                req_path,
                accept_encoding,
            )
            .await
        }
        Err(_) => {
            warn!(
                handler_id = routed.handler_id,
                "worker dropped response channel"
            );
            error_response(StatusCode::INTERNAL_SERVER_ERROR, "worker error")
        }
    };
    if let Some(permit) = permit {
        if hyper_resp.status().is_server_error() {
            permit.record_failure();
        } else {
            permit.record_success();
        }
    }
    hyper_resp
}

async fn dispatch_request_inner(
    parts: &mut http::request::Parts,
    body: RequestBodySource,
    on_upgrade: Option<OnUpgrade>,
    peer_addr: SocketAddr,
    collector_shard: Option<usize>,
    secure: bool,
    peer_identity: Option<Arc<ClientIdentity>>,
    had_forwarded_header: bool,
    state: &Arc<ServerState>,
) -> HttpResponse {
    if let Some(ref jwks) = state.jwks {
        jwks.strip_identity_headers(&mut parts.headers);
    }
    let norm_path_cow = vertebra_core::router::collapse_repeated_slashes(parts.uri.path());
    let req_path = norm_path_cow.as_ref();
    if let Some(ref allowed_hosts) = state.allowed_hosts {
        let raw_host = match parts.headers.get(header::HOST) {
            Some(v) => v.to_str().ok(),
            None => parts.uri.authority().map(http::uri::Authority::as_str),
        };
        match allowed_hosts.evaluate(req_path, raw_host) {
            AllowedHostDecision::Allow => {}
            AllowedHostDecision::RedirectWww { bare_host, port } => {
                return www_redirect_response(parts, bare_host, port, secure);
            }
            AllowedHostDecision::Reject => {
                return error_response(StatusCode::BAD_REQUEST, "Invalid host header");
            }
        }
    }
    if let Some(ref jwks) = state.jwks {
        let is_cors_preflight = parts.method == Method::OPTIONS
            && state.cors.is_some()
            && parts
                .headers
                .get(header::ORIGIN)
                .and_then(|v| v.to_str().ok())
                .is_some()
            && parts
                .headers
                .get(header::ACCESS_CONTROL_REQUEST_METHOD)
                .and_then(|v| v.to_str().ok())
                .is_some();
        if !is_cors_preflight && jwks.should_verify_path(req_path) {
            match jwks.verify_headers_for_ingress(&parts.headers).await {
                Ok(Some(verified)) => {
                    jwks.inject_ingress_identity_headers(&mut parts.headers, &verified);
                }
                Ok(None) => {
                    if jwks.is_required() {
                        return unauthorized_jwks_response(parts, state, "Missing bearer token");
                    }
                }
                Err(err) => {
                    if jwks.is_required() {
                        return unauthorized_jwks_response(parts, state, err.client_message());
                    }
                }
            }
        }
    }
    let bp = state.dispatcher.backpressure();

    if let Some(resp) = try_intercept_health(req_path, bp, state) {
        return resp;
    }
    if is_pprof_request(req_path, state)
        && let Some(resp) = Box::pin(try_intercept_pprof(parts, req_path, state)).await
    {
        return resp;
    }
    if let Some(decision) = try_preflight_zpages(parts, had_forwarded_header, state) {
        return match decision {
            Ok(zreq) => Box::pin(handle_zpages_request(zreq, state)).await,
            Err(resp) => resp,
        };
    }
    match try_intercept_discovery(parts, req_path, state) {
        DiscoveryOutcome::Served(disc) => {
            let mut resp = Response::new(full_body(disc.body));
            *resp.status_mut() = disc.status;
            *resp.headers_mut() = disc.headers;
            return resp;
        }
        DiscoveryOutcome::FallbackToWorker => {
            if let Some(resp) = validate_content_type_headers(&parts.headers) {
                return resp;
            }
            let permit = if let Some(controller) = bp {
                match controller.try_acquire_for_path(req_path).await {
                    Ok(permit) => Some(permit),
                    Err(reason) => return rejection_response(reason, bp),
                }
            } else {
                None
            };
            let owned_norm_path = match norm_path_cow {
                std::borrow::Cow::Owned(s) if state.compiled_compression.is_some() => Some(s),
                _ => None,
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
            return dispatch_routed_request(
                parts,
                body,
                routed,
                permit,
                state,
                owned_norm_path.as_deref(),
            )
            .await;
        }
        DiscoveryOutcome::Miss => {}
    }
    if let Some(topic) = match_sse_topic(parts, req_path, state) {
        return Box::pin(handle_sse_subscribe(parts, req_path, topic, bp, state)).await;
    }
    if needs_upgrade_interceptor(parts, req_path, state)
        && let Some(mut resp) = Box::pin(try_intercept_upgrade(
            parts, req_path, on_upgrade, peer_addr, secure, bp, state,
        ))
        .await
    {
        // WebSocket clients wait for EOF when the server declines an HTTP/1.1 upgrade.
        if resp.status() != StatusCode::SWITCHING_PROTOCOLS
            && parts.version == http::Version::HTTP_11
            && parts.headers.contains_key(header::UPGRADE)
        {
            resp.headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
        }
        return resp;
    }
    if let Some(resp) = try_intercept_cors_preflight(parts, state) {
        return resp;
    }
    if let Some(resp) = try_intercept_openapi(parts, req_path, state) {
        return resp;
    }
    let mut cached_route = None;
    if !state.static_mounts.is_empty()
        && matches!(parts.method, Method::GET | Method::HEAD)
        && let Some(resp) =
            try_intercept_static_mounts(parts, req_path, state, &mut cached_route).await
    {
        return resp;
    }

    if let Some(resp) = validate_content_type_headers(&parts.headers) {
        return resp;
    }

    if !state.streaming_services.is_empty()
        && let Some(service) = state.match_streaming_service(req_path)
    {
        let permit = if let Some(controller) = bp {
            match controller.try_acquire_owned_for_path(req_path).await {
                Ok(permit) => Some(permit),
                Err(reason) => return rejection_response(reason, bp),
            }
        } else {
            None
        };
        let is_grpc = is_grpc_request(parts);
        if is_grpc && let Some(resp) = validate_grpc_timeout(parts) {
            return resp;
        }
        let grpc_timeout = parts
            .headers
            .get("grpc-timeout")
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| parse_grpc_timeout(raw).ok());
        let trace_context = extract_trace_context(&parts.headers);
        let streaming_body = match body {
            RequestBodySource::Incoming(inc) => StreamingBody::Incoming(inc),
            RequestBodySource::Buffered(buf) => StreamingBody::Buffered(Full::new(buf)),
        };
        let (mut req_parts, ()) = Request::new(()).into_parts();
        req_parts.version = parts.version;
        req_parts.extensions = std::mem::take(&mut parts.extensions);
        if state.access_logger.is_none() {
            req_parts.method = std::mem::take(&mut parts.method);
            req_parts.uri = std::mem::take(&mut parts.uri);
            req_parts.headers = std::mem::take(&mut parts.headers);
        } else {
            req_parts.method = parts.method.clone();
            req_parts.uri = parts.uri.clone();
            req_parts.headers = parts.headers.clone();
        }
        req_parts.extensions.insert(StreamingRequestContext {
            peer_addr,
            secure,
            peer_identity: peer_identity.clone(),
            trace_context,
            grpc_timeout,
        });
        if let Some(identity) = peer_identity {
            req_parts.extensions.insert(identity);
        }
        let req = Request::from_parts(req_parts, streaming_body);
        let mut resp = service.call(req).await;
        if let Some(permit) = permit {
            let initial_failed = resp.status().is_server_error()
                || PermitGuardBody::has_nonzero_grpc_status(resp.headers());
            let (resp_parts, resp_body) = resp.into_parts();
            resp = Response::from_parts(
                resp_parts,
                boxed_body(PermitGuardBody::new(resp_body, permit, initial_failed)),
            );
        }
        return resp;
    }

    let permit = if let Some(controller) = bp {
        match controller.try_acquire_for_path(req_path).await {
            Ok(permit) => Some(permit),
            Err(reason) => return rejection_response(reason, bp),
        }
    } else {
        None
    };
    let is_grpc = is_grpc_request(parts);
    if is_grpc && let Some(resp) = validate_grpc_timeout(parts) {
        return resp;
    }

    let (handler_id, path_params) = match cached_route
        .unwrap_or_else(|| resolve_route(state, &parts.method, req_path))
    {
        RouteResolution::Matched(m) => (m.handler_id, m.encoded_params()),
        RouteResolution::NotFound => {
            if state.frontend_dev_proxy.is_some() || state.frontend_assets.is_some() {
                return Box::pin(handle_not_found_fallback(parts, req_path, state)).await;
            }
            return error_response(StatusCode::NOT_FOUND, "Not Found");
        }
        RouteResolution::MethodNotAllowed(allowed) => return method_not_allowed_response(&allowed),
    };
    let is_mcp = req_path == "/mcp" || req_path.starts_with("/mcp/");
    debug!(handler_id, method = %parts.method, path = req_path, "routed request");
    let owned_norm_path = match norm_path_cow {
        std::borrow::Cow::Owned(s) if state.compiled_compression.is_some() => Some(s),
        _ => None,
    };

    let routed = RoutedMeta {
        handler_id,
        path_params,
        is_grpc,
        is_mcp,
        peer_addr,
        collector_shard,
        secure,
    };
    dispatch_routed_request(
        parts,
        body,
        routed,
        permit,
        state,
        owned_norm_path.as_deref(),
    )
    .await
}

fn unauthorized_jwks_response(
    parts: &http::request::Parts,
    state: &ServerState,
    detail: &str,
) -> HttpResponse {
    let body = serde_json::json!({
        "error": "invalid_token",
        "detail": detail,
    })
    .to_string();
    let mut resp = Response::new(full_body(Bytes::from(body)));
    *resp.status_mut() = StatusCode::UNAUTHORIZED;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Bearer error=\"invalid_token\""),
    );
    if let Some(ref cors) = state.cors
        && let Some(origin) = parts
            .headers
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok())
    {
        cors.apply_response_headers(origin, resp.headers_mut());
    }
    resp
}

#[cfg(test)]
mod tests;
