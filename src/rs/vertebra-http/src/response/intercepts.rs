use super::encode::etag_matches_if_none_match;
use super::ws_upgrade::{
    handle_ws_upgrade, is_blocked_ws_mount_path, match_ws_mount, names_private_topic,
};
use super::{CorrelationCancelGuard, HttpResponse, full_body, resolve_route};
use crate::asgi_ws::handle_asgi_websocket_upgrade;
use crate::assets::{AssetBody, StaticAssetResponse, stream_file};
use crate::backpressure::{
    BackpressureController, BackpressureMetricsSnapshot, CircuitState, RejectionReason,
};
use crate::batcher::{PendingRequest, PendingResponse};
use crate::discovery::DiscoveryOutcome;
use crate::dispatcher::DispatchBackend;
use crate::grpc::{GrpcWireFormat, build_grpc_trailers_only_response, parse_grpc_timeout};
use crate::health::HealthState;
use crate::profile::{
    ProfileKind, collect_heap_profile, handle_cpu_profile_async, heap_json_response,
};
use crate::realtime::handle_realtime_upgrade;
use crate::routing::{RouteResolution, ZPAGES_HANDLER_ID};
use crate::server::{ServerState, StaticAssetMount};
use crate::ws_mount::{is_h2_websocket_connect_parts, is_websocket_upgrade_parts};
use crate::zpages::{ZPAGES_REQUEST_TIMEOUT, ZPagesRequest};
use bytes::Bytes;
use futures_util::future::join_all;
use http::uri::PathAndQuery;
use http::{HeaderValue, Method, Response, StatusCode, header};
use http_body_util::Either;
use hyper::upgrade::OnUpgrade;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

/// Path for the backpressure-aware health endpoint. Always returns 200 so
/// that load balancers can probe it even when the controller is
/// saturated or the circuit is open.
const HEALTH_PATH: &str = "/__vertebra/health";

fn apply_cors_if_present(
    state: &ServerState,
    req_headers: &http::HeaderMap,
    resp_headers: &mut http::HeaderMap,
) {
    if let Some(cors) = &state.cors
        && let Some(origin) = req_headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok())
    {
        cors.apply_response_headers(origin, resp_headers);
    }
}

fn static_asset_response(
    asset: StaticAssetResponse,
    request: &http::request::Parts,
    req_path: &str,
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
    apply_cors_if_present(state, &request.headers, &mut parts.headers);
    if is_frontend {
        state.config.cross_origin_isolation.apply(
            req_path,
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
        AssetBody::File { file, start, len } => stream_file(file, start, len),
    };
    Response::from_parts(parts, body)
}

fn parse_accept_q(range: &str) -> Option<f32> {
    for parameter in range.split(';').skip(1) {
        let trimmed = parameter.trim();
        if let Some(rest) = trimmed
            .strip_prefix("q=")
            .or_else(|| trimmed.strip_prefix("Q="))
        {
            return rest.trim().parse::<f32>().ok();
        }
    }
    Some(1.0)
}

fn accepts_html_root(headers: &http::HeaderMap) -> bool {
    let mut has_any_range = false;
    let mut best_specificity: i8 = -1;
    let mut best_q: f32 = 0.0;
    for value in headers.get_all(header::ACCEPT) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for range in raw.split(',') {
            let trimmed = range.trim();
            if trimmed.is_empty() {
                continue;
            }
            has_any_range = true;
            let media = trimmed.split(';').next().unwrap_or("").trim();
            let specificity = if media.eq_ignore_ascii_case("text/html") {
                2
            } else if media.eq_ignore_ascii_case("text/*") {
                1
            } else if media == "*/*" {
                0
            } else {
                continue;
            };
            let Some(q) = parse_accept_q(trimmed) else {
                continue;
            };
            if specificity > best_specificity || (specificity == best_specificity && q > best_q) {
                best_specificity = specificity;
                best_q = q;
            }
        }
    }
    if !has_any_range {
        return true;
    }
    best_specificity >= 0 && best_q > 0.0
}

fn accepts_spa_fallback(path: &str, headers: &http::HeaderMap) -> bool {
    let trimmed = path.trim_matches('/');
    if trimmed.is_empty() {
        if let Some(destination) = headers
            .get("sec-fetch-dest")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            && !(destination.eq_ignore_ascii_case("document")
                || destination.eq_ignore_ascii_case("frame")
                || destination.eq_ignore_ascii_case("iframe")
                || destination.eq_ignore_ascii_case("navigate"))
        {
            return false;
        }
        return accepts_html_root(headers);
    }
    if trimmed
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
        let dest = destination.trim();
        return dest.eq_ignore_ascii_case("document")
            || dest.eq_ignore_ascii_case("frame")
            || dest.eq_ignore_ascii_case("iframe");
    }
    let mut has_positive_html = false;
    for value in headers.get_all(header::ACCEPT) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for range in raw.split(',') {
            let media = range.split(';').next().unwrap_or("").trim();
            if !media.eq_ignore_ascii_case("text/html") {
                continue;
            }
            let Some(q) = parse_accept_q(range) else {
                continue;
            };
            if q <= 0.0 {
                return false;
            }
            has_positive_html = true;
        }
    }
    has_positive_html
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

enum WorkerHeapData {
    Single(Value),
    Shm(Vec<(usize, Value)>),
}

fn build_heap_query_pending(
    path_and_query: PathAndQuery,
) -> (PendingRequest, oneshot::Receiver<PendingResponse>) {
    let (tx, rx) = oneshot::channel();
    let pending = PendingRequest {
        handler_id: ZPAGES_HANDLER_ID,
        method_tag: 0,
        http_version_tag: 1,
        flags: vertebra_core::protocol::flags::NONE,
        path_and_query,
        headers_mp: Bytes::new(),
        body: Bytes::new(),
        path_params: Bytes::new(),
        peer_addr: None,
        custom_method: Bytes::new(),
        reply: tx,
    };
    (pending, rx)
}

fn parse_worker_heap_response(resp: PendingResponse) -> Option<Value> {
    if resp.status != StatusCode::OK.as_u16() || resp.body.is_empty() {
        return None;
    }
    serde_json::from_slice::<Value>(&resp.body)
        .ok()
        .filter(Value::is_object)
}

fn extract_tracemalloc_field(val: &Value) -> Option<Value> {
    if let Some(tm) = val.get("tracemalloc") {
        return Some(tm.clone());
    }
    if val.get("tracemalloc_active").is_some()
        || val.get("top_allocations").is_some()
        || val.get("current_bytes").is_some()
    {
        return Some(val.clone());
    }
    None
}

async fn query_worker_heap_with_timeout(
    path_and_query: PathAndQuery,
    state: &ServerState,
    timeout: Duration,
) -> Option<WorkerHeapData> {
    match state.dispatcher.backend() {
        DispatchBackend::Direct(_) => None,
        DispatchBackend::Bridge(corr) => {
            let (pending, reply_rx) = build_heap_query_pending(path_and_query);
            let cid = corr.dispatch_single(pending)?;
            let mut guard = CorrelationCancelGuard::bridge(corr, cid);
            match tokio::time::timeout(timeout, reply_rx).await {
                Ok(Ok(resp)) => {
                    guard.disarm();
                    parse_worker_heap_response(resp).map(WorkerHeapData::Single)
                }
                Ok(Err(_)) | Err(_) => None,
            }
        }
        DispatchBackend::Shm(shm) => {
            let healthy_ids = shm.healthy_worker_ids();
            if healthy_ids.is_empty() {
                return None;
            }
            let futs = healthy_ids.into_iter().map(|worker_id| {
                let (pending, reply_rx) = build_heap_query_pending(path_and_query.clone());
                let guard_res = shm
                    .dispatch_to_worker(worker_id, pending)
                    .map(|cid| CorrelationCancelGuard::shm(shm, cid));
                async move {
                    let mut guard = guard_res.ok()?;
                    match tokio::time::timeout(timeout, reply_rx).await {
                        Ok(Ok(resp)) => {
                            guard.disarm();
                            parse_worker_heap_response(resp).map(|val| (worker_id, val))
                        }
                        Ok(Err(_)) | Err(_) => None,
                    }
                }
            });
            let outcomes: Vec<(usize, Value)> =
                join_all(futs).await.into_iter().flatten().collect();
            if outcomes.is_empty() {
                None
            } else {
                Some(WorkerHeapData::Shm(outcomes))
            }
        }
    }
}

fn merge_worker_heap(rust_payload: &mut Value, worker_data: Option<WorkerHeapData>) {
    let (Some(obj), Some(data)) = (rust_payload.as_object_mut(), worker_data) else {
        return;
    };
    match data {
        WorkerHeapData::Single(worker_val) => {
            if let Some(tm) = extract_tracemalloc_field(&worker_val) {
                obj.insert("tracemalloc".to_string(), tm);
            }
            obj.insert("python".to_string(), worker_val);
        }
        WorkerHeapData::Shm(worker_vals) => {
            let mut workers_json = Vec::with_capacity(worker_vals.len());
            let mut first_tracemalloc = None;
            for (worker_id, payload) in worker_vals {
                if first_tracemalloc.is_none() {
                    first_tracemalloc = extract_tracemalloc_field(&payload);
                }
                workers_json.push(json!({
                    "worker_id": worker_id,
                    "payload": payload,
                }));
            }
            if let Some(tm) = first_tracemalloc {
                obj.insert("tracemalloc".to_string(), tm);
            }
            obj.insert("workers".to_string(), Value::Array(workers_json));
        }
    }
}

async fn handle_heap_pprof_with_timeout(
    parts: &http::request::Parts,
    state: &ServerState,
    timeout: Duration,
) -> HttpResponse {
    let path_and_query = parts
        .uri
        .path_and_query()
        .cloned()
        .unwrap_or_else(|| PathAndQuery::from_static("/debug/pprof/heap"));
    let (rust_res, worker_data) = tokio::join!(
        tokio::task::spawn_blocking(collect_heap_profile),
        query_worker_heap_with_timeout(path_and_query, state, timeout),
    );
    let mut payload = rust_res.unwrap_or_else(|_| collect_heap_profile());
    merge_worker_heap(&mut payload, worker_data);
    heap_json_response(&payload).map(Either::Left)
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
    let kind = match state
        .profile_endpoint
        .preflight(&parts.method, pprof_uri, &parts.headers)?
    {
        Ok(kind) => kind,
        Err(resp) => return Some(resp.map(Either::Left)),
    };
    match kind {
        ProfileKind::Cpu(duration) => {
            Some(handle_cpu_profile_async(duration).await.map(Either::Left))
        }
        ProfileKind::Heap => {
            Some(handle_heap_pprof_with_timeout(parts, state, ZPAGES_REQUEST_TIMEOUT).await)
        }
    }
}

pub(super) fn try_preflight_zpages(
    parts: &http::request::Parts,
    had_forwarded_header: bool,
    state: &ServerState,
) -> Option<Result<ZPagesRequest, HttpResponse>> {
    if !state.zpages_endpoint.is_enabled() {
        return None;
    }
    let decision = state.zpages_endpoint.preflight_with_forwarded(
        &parts.method,
        &parts.uri,
        &parts.headers,
        had_forwarded_header,
    )?;
    Some(decision.map_err(|resp| resp.map(Either::Left)))
}

pub(super) fn try_intercept_discovery(
    parts: &http::request::Parts,
    req_path: &str,
    state: &ServerState,
) -> DiscoveryOutcome {
    if !state.discovery_cache.may_serve(req_path)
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
        .resolve_outcome(&parts.method, req_path, if_none_match)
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
            Err(reason) => return rejection_response(reason, bp),
        }
    } else {
        None
    };
    let stream_guard = if let Some(controller) = bp {
        match controller.acquire_stream() {
            Ok(guard) => Some(guard),
            Err(reason) => return rejection_response(reason, bp),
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

#[allow(
    clippy::too_many_arguments,
    reason = "internal upgrade interceptor forwards request metadata without allocation"
)]
pub(super) async fn try_intercept_upgrade(
    parts: &http::request::Parts,
    req_path: &str,
    on_upgrade: Option<OnUpgrade>,
    peer_addr: SocketAddr,
    secure: bool,
    bp: Option<&Arc<BackpressureController>>,
    state: &Arc<ServerState>,
) -> Option<HttpResponse> {
    let is_h2_connect = is_h2_websocket_connect_parts(
        &parts.method,
        parts.version,
        &parts.headers,
        &parts.extensions,
    );
    if parts.headers.contains_key(header::UPGRADE) || is_h2_connect {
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
            if is_h2_connect
                || is_websocket_upgrade_parts(&parts.method, parts.version, &parts.headers)
            {
                return Some(
                    handle_ws_upgrade(parts, on_upgrade, ws_mount, is_h2_connect, bp, state).await,
                );
            }
            return Some(error_response(
                StatusCode::BAD_REQUEST,
                "Invalid WebSocket upgrade request",
            ));
        }
        if is_blocked_ws_mount_path(req_path, state) {
            return Some(error_response(StatusCode::NOT_FOUND, "Not Found"));
        }
        if is_h2_connect || is_websocket_upgrade_parts(&parts.method, parts.version, &parts.headers)
        {
            return Some(
                handle_asgi_websocket_upgrade(
                    parts,
                    on_upgrade,
                    peer_addr,
                    secure,
                    is_h2_connect,
                    state,
                )
                .await,
            );
        }
        return None;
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
    apply_cors_if_present(state, &parts.headers, hdrs);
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
                && !crate::discovery::is_excluded_from_spa_fallback(req_path)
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
                        req_path,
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
            .is_some_and(crate::grpc::is_native_grpc_content_type)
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
    let spa_excluded = crate::discovery::is_excluded_from_spa_fallback(path);
    if let Some(proxy) = state.frontend_dev_proxy.as_ref()
        && let Some(relative) = policy.relative_path(path)
        && let Some(asset) = proxy
            .serve(
                parts,
                relative,
                !spa_excluded
                    && !policy.is_shared(path)
                    && accepts_spa_fallback(relative, &parts.headers),
                policy,
            )
            .await
    {
        return static_asset_response(asset, parts, path, None, false, state);
    }
    if matches!(parts.method, Method::GET | Method::HEAD)
        && let Some(manager) = state.frontend_assets.as_ref()
        && let Some(relative) = policy.relative_path(path)
        && let Some(asset) = manager
            .serve_static_representation(
                relative,
                &parts.headers,
                !spa_excluded
                    && !policy.is_shared(path)
                    && accepts_spa_fallback(relative, &parts.headers),
                true,
                parts.method == Method::HEAD,
            )
            .await
    {
        return static_asset_response(asset, parts, path, None, true, state);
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

pub(super) fn rejection_response(
    reason: RejectionReason,
    bp: Option<&Arc<BackpressureController>>,
) -> HttpResponse {
    let (default_status, msg) = match reason {
        RejectionReason::Saturated => (StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable"),
        RejectionReason::QueueTimeout => (StatusCode::SERVICE_UNAVAILABLE, "Server Busy"),
        RejectionReason::StreamLimitExceeded => {
            (StatusCode::SERVICE_UNAVAILABLE, "Stream Limit Exceeded")
        }
        RejectionReason::CircuitOpen => (StatusCode::TOO_MANY_REQUESTS, "Too Many Requests"),
    };
    let status = bp
        .and_then(|controller| controller.overload_status())
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(default_status);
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
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(full_body(Bytes::from_static(msg.as_bytes())))
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ServerConfig;
    use crate::dispatcher::{Dispatcher, ShmDispatcher};
    use crate::profile::ProfileConfig;
    use crate::routing::{RouteTable, Router};
    use http::{HeaderValue, Request};
    use http_body_util::BodyExt;
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    fn make_direct_state(profile: ProfileConfig) -> Arc<ServerState> {
        let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
        let (dispatcher, _) = Dispatcher::new_direct(16);
        let config = ServerConfig {
            profile,
            ..ServerConfig::default()
        };
        Arc::new(ServerState::new(
            router,
            Arc::new(dispatcher),
            Arc::new(config),
            Vec::new(),
        ))
    }

    fn make_shm_state(
        profile: ProfileConfig,
        worker_count: usize,
    ) -> (Arc<ServerState>, Arc<ShmDispatcher>, Vec<Arc<RingPair>>) {
        let pairs: Vec<Arc<RingPair>> = (0..worker_count)
            .map(|_| {
                Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"))
            })
            .collect();
        let shm = ShmDispatcher::new(
            pairs.clone(),
            64,
            crate::dispatcher::DEFAULT_STREAM_QUEUE_DEPTH,
        );
        let dispatcher = Dispatcher::from_shm(Arc::clone(&shm));
        let router = Arc::new(Router::from_table(RouteTable::new()).unwrap());
        let config = ServerConfig {
            profile,
            ..ServerConfig::default()
        };
        let state = Arc::new(ServerState::new(
            router,
            Arc::new(dispatcher),
            Arc::new(config),
            Vec::new(),
        ));
        (state, shm, pairs)
    }

    #[test]
    fn disabled_pprof_short_circuits_hot_path() {
        let state = make_direct_state(ProfileConfig {
            enabled: false,
            bearer_token: Some("test-token-placeholder".to_string()),
        });
        assert!(!is_pprof_request("/debug/pprof/heap", &state));
        assert!(!is_pprof_request("/debug/pprof/profile", &state));
    }

    #[tokio::test]
    async fn heap_intercept_checks_auth_before_worker_dispatch() {
        let (state, _shm, pairs) = make_shm_state(
            ProfileConfig {
                enabled: true,
                bearer_token: Some("test-token-placeholder".to_string()),
            },
            1,
        );
        let (parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/debug/pprof/heap")
            .body(())
            .unwrap()
            .into_parts();
        let resp = try_intercept_pprof(&parts, "/debug/pprof/heap", &state)
            .await
            .expect("intercept heap");
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert!(pairs[0].request_ring.try_recv_view().is_err());
    }

    #[tokio::test]
    async fn heap_intercept_direct_returns_rust_snapshot() {
        let state = make_direct_state(ProfileConfig {
            enabled: true,
            bearer_token: Some("test-token-placeholder".to_string()),
        });
        let (parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/debug/pprof/heap")
            .header(
                header::AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token-placeholder"),
            )
            .body(())
            .unwrap()
            .into_parts();
        let resp = try_intercept_pprof(&parts, "/debug/pprof/heap", &state)
            .await
            .expect("intercept heap");
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert!(json["heap"].is_object());
        assert!(json.get("workers").is_none());
    }

    #[tokio::test]
    async fn heap_intercept_merges_shm_python_tracemalloc_snapshot() {
        let (state, shm, pairs) = make_shm_state(
            ProfileConfig {
                enabled: true,
                bearer_token: Some("test-token-placeholder".to_string()),
            },
            1,
        );
        let (parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/debug/pprof/heap?capture=1")
            .header(
                header::AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token-placeholder"),
            )
            .body(())
            .unwrap()
            .into_parts();
        let state_clone = Arc::clone(&state);
        let task = tokio::spawn(async move {
            handle_heap_pprof_with_timeout(&parts, &state_clone, Duration::from_millis(500)).await
        });

        let view = loop {
            if let Ok(v) = pairs[0].request_ring.try_recv_view() {
                break v;
            }
            tokio::task::yield_now().await;
        };
        let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap.node(0).handler_id, ZPAGES_HANDLER_ID);
        assert_eq!(snap.path(0), "/debug/pprof/heap");
        assert_eq!(snap.query(0), Some("capture=1"));

        let cid = snap.node(0).correlation_id;
        assert!(shm.complete_one(
            cid,
            PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(
                    br#"{"tracemalloc_active":true,"current_bytes":4096,"peak_bytes":8192,"top_allocations":[{"size_bytes":4096,"count":2}]}"#,
                ),
                stream_rx: None,
            },
        ));

        let resp = task.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert!(json["heap"].is_object());
        assert_eq!(json["tracemalloc"]["tracemalloc_active"], true);
        assert_eq!(json["tracemalloc"]["current_bytes"], 4096);
        assert_eq!(json["workers"][0]["worker_id"], 0);
        assert_eq!(json["workers"][0]["payload"]["peak_bytes"], 8192);
    }

    #[tokio::test]
    async fn heap_intercept_falls_back_to_rust_stats_on_worker_404_or_timeout() {
        let (state, shm, pairs) = make_shm_state(
            ProfileConfig {
                enabled: true,
                bearer_token: Some("test-token-placeholder".to_string()),
            },
            1,
        );
        let (parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/debug/pprof/heap")
            .header(
                header::AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token-placeholder"),
            )
            .body(())
            .unwrap()
            .into_parts();
        let state_clone = Arc::clone(&state);
        let task = tokio::spawn(async move {
            handle_heap_pprof_with_timeout(&parts, &state_clone, Duration::from_millis(200)).await
        });

        let view = loop {
            if let Ok(v) = pairs[0].request_ring.try_recv_view() {
                break v;
            }
            tokio::task::yield_now().await;
        };
        let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
        assert!(shm.complete_one(
            snap.node(0).correlation_id,
            PendingResponse {
                status: 404,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"{\"error\":\"not_found\"}"),
                stream_rx: None,
            },
        ));

        let resp_404 = task.await.unwrap();
        assert_eq!(resp_404.status(), StatusCode::OK);
        let json_404: Value =
            serde_json::from_slice(&resp_404.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(json_404["status"], "ok");
        assert!(json_404.get("workers").is_none());

        let (parts_timeout, _) = Request::builder()
            .method(Method::GET)
            .uri("/debug/pprof/heap")
            .header(
                header::AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token-placeholder"),
            )
            .body(())
            .unwrap()
            .into_parts();
        let resp_timeout =
            handle_heap_pprof_with_timeout(&parts_timeout, &state, Duration::from_millis(30)).await;
        assert_eq!(resp_timeout.status(), StatusCode::OK);
        let json_timeout: Value =
            serde_json::from_slice(&resp_timeout.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(json_timeout["status"], "ok");
        assert!(json_timeout.get("workers").is_none());
    }

    #[test]
    fn test_is_grpc_request_excludes_web_and_preserves_native_timeout_status() {
        for ct in [
            "application/grpc",
            "application/grpc+proto",
            "application/grpc+json",
            "application/grpc+msgpack",
            "Application/gRPC+Proto; charset=utf-8",
        ] {
            let (parts, _) = Request::builder()
                .method(Method::POST)
                .uri("/pkg.Service/Method")
                .header(header::CONTENT_TYPE, ct)
                .header("grpc-timeout", "bad-unit")
                .body(())
                .unwrap()
                .into_parts();
            assert!(is_grpc_request(&parts), "expected native gRPC for {ct}");
            let resp = validate_grpc_timeout(&parts).expect("malformed timeout must be rejected");
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(resp.headers().get("grpc-status").unwrap(), "3");
        }

        for ct in [
            "application/grpc-web",
            "application/grpc-web+proto",
            "application/grpc-web+json; charset=utf-8",
            "application/grpc-web-text",
            "application/grpc-web-text+proto; charset=utf-8",
            "APPLICATION/GRPC-WEB-TEXT+JSON",
            "application/grpc+",
            "application/grpcfoo",
            "application/grpc-other",
        ] {
            let (parts, _) = Request::builder()
                .method(Method::POST)
                .uri("/pkg.Service/Method")
                .header(header::CONTENT_TYPE, ct)
                .header("grpc-timeout", "bad-unit")
                .body(())
                .unwrap()
                .into_parts();
            assert!(
                !is_grpc_request(&parts),
                "expected non-native gRPC classification for {ct}"
            );
        }

        let (get_parts, _) = Request::builder()
            .method(Method::GET)
            .uri("/pkg.Service/Method")
            .header(header::CONTENT_TYPE, "application/grpc+proto")
            .body(())
            .unwrap()
            .into_parts();
        assert!(!is_grpc_request(&get_parts));
    }

    #[test]
    fn test_accepts_spa_fallback_and_error_response_media_type() {
        let mut empty = http::HeaderMap::new();
        assert!(accepts_spa_fallback("/", &empty));
        assert!(!accepts_spa_fallback("/dashboard", &empty));

        let mut json_only = http::HeaderMap::new();
        json_only.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
        assert!(!accepts_spa_fallback("/", &json_only));
        assert!(!accepts_spa_fallback("/dashboard", &json_only));

        let mut excluded_html = http::HeaderMap::new();
        excluded_html.insert(
            header::ACCEPT,
            HeaderValue::from_static("text/html;Q=0, */*;q=0.8"),
        );
        assert!(!accepts_spa_fallback("/", &excluded_html));
        assert!(!accepts_spa_fallback("/dashboard", &excluded_html));

        let mut text_wildcard = http::HeaderMap::new();
        text_wildcard.insert(header::ACCEPT, HeaderValue::from_static("text/*"));
        assert!(accepts_spa_fallback("/", &text_wildcard));
        assert!(!accepts_spa_fallback("/dashboard", &text_wildcard));

        empty.insert("sec-fetch-dest", HeaderValue::from_static("DOCUMENT"));
        assert!(accepts_spa_fallback("/dashboard", &empty));

        let mut fetch_dest = http::HeaderMap::new();
        fetch_dest.insert("sec-fetch-dest", HeaderValue::from_static("empty"));
        fetch_dest.insert(header::ACCEPT, HeaderValue::from_static("text/html"));
        assert!(!accepts_spa_fallback("/", &fetch_dest));
        assert!(!accepts_spa_fallback("/dashboard", &fetch_dest));

        let not_found = error_response(StatusCode::NOT_FOUND, "Not Found");
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            not_found
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
    }
}
