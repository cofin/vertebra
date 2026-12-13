use super::encode::etag_matches_if_none_match;
use super::ws_upgrade::{
    handle_ws_upgrade, is_blocked_ws_mount_path, match_ws_mount, names_private_topic,
};
use super::{HttpResponse, full_body, resolve_route};
use crate::asgi_ws::handle_asgi_websocket_upgrade;
use crate::assets::{AssetBody, StaticAssetResponse, stream_file};
use crate::backpressure::{
    BackpressureController, BackpressureMetricsSnapshot, CircuitState, RejectionReason,
};
use crate::discovery::DiscoveryOutcome;
use crate::grpc::{GrpcWireFormat, build_grpc_trailers_only_response, parse_grpc_timeout};
use crate::health::HealthState;
use crate::realtime::handle_realtime_upgrade;
use crate::routing::RouteResolution;
use crate::server::{ServerState, StaticAssetMount};
use crate::ws_mount::{is_h2_websocket_connect_parts, is_websocket_upgrade_parts};
use crate::zpages::ZPagesRequest;
use bytes::Bytes;
use http::uri::PathAndQuery;
use http::{HeaderValue, Method, Response, StatusCode, header};
use http_body_util::Either;
use hyper::upgrade::OnUpgrade;
use std::net::SocketAddr;
use std::sync::Arc;

/// Path for the backpressure-aware health endpoint. Always returns 200 so
/// that load balancers can probe it even when the controller is
/// saturated or the circuit is open.
const HEALTH_PATH: &str = "/__vertebra/health";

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

pub(super) fn is_pprof_request(req_path: &str, state: &ServerState) -> bool {
    state.config.profile.enabled && req_path.starts_with("/debug/pprof/")
}

pub(super) fn try_intercept_health(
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

pub(super) async fn try_intercept_pprof(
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

pub(super) fn try_preflight_zpages(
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

pub(super) fn try_intercept_discovery(
    parts: &http::request::Parts,
    state: &ServerState,
) -> DiscoveryOutcome {
    let path = parts.uri.path();
    if !state.discovery_cache.may_serve(path)
        || !matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS)
    {
        return DiscoveryOutcome::Miss;
    }
    let if_none_match = parts
        .headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok());
    state
        .discovery_cache
        .resolve_outcome(&parts.method, path, if_none_match)
}

pub(super) fn match_sse_topic<'a>(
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

pub(super) async fn handle_sse_subscribe(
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

pub(super) fn needs_upgrade_interceptor(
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

pub(super) async fn try_intercept_upgrade(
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

pub(super) fn try_intercept_cors_preflight(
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

pub(super) fn try_intercept_openapi(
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

pub(super) async fn try_intercept_static_mounts<'r>(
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

pub(super) fn is_grpc_request(parts: &http::request::Parts) -> bool {
    parts.method == Method::POST
        && parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/grpc"))
}

pub(super) fn validate_grpc_timeout(parts: &http::request::Parts) -> Option<HttpResponse> {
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

pub(super) async fn handle_not_found_fallback(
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

pub(super) fn method_not_allowed_response(allowed: &[String]) -> HttpResponse {
    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .header("allow", allowed.join(", "))
        .body(full_body(Bytes::from_static(b"Method Not Allowed")))
        .unwrap()
}

pub(super) fn www_redirect_response(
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

pub(super) fn rejection_response(reason: RejectionReason) -> HttpResponse {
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

pub(super) fn error_response(status: StatusCode, msg: &'static str) -> HttpResponse {
    Response::builder()
        .status(status)
        .body(full_body(Bytes::from_static(msg.as_bytes())))
        .unwrap()
}
