use super::intercepts::error_response;
use super::{HDR_MCP_METHOD, HDR_MCP_NAME, HttpResponse, RequestBodySource, full_body};
use crate::access_log::{
    AccessLogEntry, AccessLogger, StructuredLogContext, extract_request_id, extract_trace_context,
};
use crate::batcher::PendingResponse;
use crate::compression::CompressionOffloadConfig;
use crate::cors::CompiledCorsOffload;
use crate::grpc::{
    GRPC_HEADER_LEN, GrpcError, GrpcStatus, GrpcWireFormat, build_grpc_trailers_only_response,
};
use crate::multipart::validate_multipart_body;
use crate::payload::{
    PayloadError, collect_bounded_body, decode_buffered_body, is_active_content_encoding,
};
use crate::server::ServerState;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Response, StatusCode, header};
use http_body_util::Either;
use hyper::body::Body;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::time::Instant;
use tracing::warn;
use vertebra_core::transport::{encode_headers_compact, iter_raw_headers};

struct StackText<const N: usize> {
    buf: [u8; N],
    len: usize,
}

impl<const N: usize> StackText<N> {
    const fn new() -> Self {
        Self {
            buf: [0; N],
            len: 0,
        }
    }

    fn as_str(&self) -> &str {
        // SAFETY: `write_str` only copies valid UTF-8 slices into `self.buf[..self.len]`.
        unsafe { std::str::from_utf8_unchecked(&self.buf[..self.len]) }
    }
}

impl<const N: usize> std::fmt::Write for StackText<N> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let bytes = s.as_bytes();
        let end = self.len.checked_add(bytes.len()).ok_or(std::fmt::Error)?;
        if end > N {
            return Err(std::fmt::Error);
        }
        self.buf[self.len..end].copy_from_slice(bytes);
        self.len = end;
        Ok(())
    }
}

/// MCP JSON-RPC 2.0 observability headers extracted from POST request bodies.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct McpObservabilityHeaders {
    pub mcp_method: Option<String>,
    pub mcp_name: Option<String>,
}

/// Extract `method` and `params.name` from a JSON-RPC 2.0 MCP request payload.
pub fn extract_mcp_observability_headers(payload: &[u8]) -> Option<McpObservabilityHeaders> {
    let parsed: serde_json::Value = serde_json::from_slice(payload).ok()?;
    let mcp_method = parsed
        .get("method")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let mcp_name = parsed
        .get("params")
        .and_then(|p| p.get("name"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    Some(McpObservabilityHeaders {
        mcp_method,
        mcp_name,
    })
}

pub(super) struct CapturedRequestLog {
    started: Instant,
    protocol: &'static str,
    scheme: &'static str,
    peer_ip: std::net::IpAddr,
    capture_ref_ua: bool,
    request_headers: Option<HeaderMap>,
    trace_context: Option<vertebra_core::telemetry::W3cTraceContext>,
}

pub(super) async fn collect_request_body(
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

pub(super) fn has_multipart_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_multipart_content_type)
}

pub(super) async fn validate_multipart_request(
    body_bytes: &Bytes,
    headers: &HeaderMap,
    state: &ServerState,
) -> Option<HttpResponse> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())?;
    let err = validate_multipart_body(body_bytes.clone(), ct, &state.config.multipart_limits)
        .await
        .err()?;
    warn!(error = %err, "multipart request rejected");
    let msg = match err.status_code() {
        StatusCode::PAYLOAD_TOO_LARGE => "Payload Too Large",
        _ => "Bad Request",
    };
    Some(error_response(err.status_code(), msg))
}

pub(super) fn validate_non_multipart_body(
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

pub(super) fn capture_request_log_state(
    logger: &AccessLogger,
    parts: &http::request::Parts,
    peer_addr: SocketAddr,
    secure: bool,
) -> CapturedRequestLog {
    let structured = logger.structured_config();
    let capture_ref_ua = structured.is_none_or(|cfg| cfg.needs_referer_or_ua());
    let request_headers = structured
        .filter(|cfg| cfg.needs_request_headers())
        .map(|_| parts.headers.clone());
    let trace_context = structured
        .filter(|cfg| cfg.needs_trace_context())
        .and_then(|_| extract_trace_context(&parts.headers));

    CapturedRequestLog {
        started: Instant::now(),
        protocol: match parts.version {
            http::Version::HTTP_10 => "HTTP/1.0",
            http::Version::HTTP_11 => "HTTP/1.1",
            http::Version::HTTP_2 => "HTTP/2.0",
            http::Version::HTTP_3 => "HTTP/3.0",
            _ => "HTTP/1.1",
        },
        scheme: if secure { "https" } else { "http" },
        peer_ip: peer_addr.ip(),
        capture_ref_ua,
        request_headers,
        trace_context,
    }
}

fn log_header(value: Option<&HeaderValue>) -> Option<&str> {
    value?.to_str().ok()
}

pub(super) fn emit_access_log(
    logger: &AccessLogger,
    captured: CapturedRequestLog,
    parts: &http::request::Parts,
    resp: &HttpResponse,
) {
    let resp_bytes = resp.body().size_hint().lower() as usize;
    let duration_micros = captured.started.elapsed().as_micros() as u64;
    let mut ip_buf = StackText::<48>::new();
    let _ = write!(&mut ip_buf, "{}", captured.peer_ip);
    let client_ip = ip_buf.as_str();
    let referer = if captured.capture_ref_ua {
        log_header(parts.headers.get(header::REFERER)).unwrap_or("-")
    } else {
        "-"
    };
    let user_agent = if captured.capture_ref_ua {
        log_header(parts.headers.get(header::USER_AGENT)).unwrap_or("-")
    } else {
        "-"
    };
    if let Some(cfg) = logger.structured_config() {
        let host = log_header(parts.headers.get(header::HOST))
            .or_else(|| parts.uri.authority().map(http::uri::Authority::as_str))
            .unwrap_or("");
        let req_id = if cfg.needs_request_id() {
            log_header(parts.headers.get("x-request-id"))
                .map(str::trim)
                .filter(|s| !s.is_empty())
        } else {
            None
        }
        .or_else(|| extract_request_id(resp.headers()));
        let trace_ctx = captured
            .trace_context
            .or_else(|| extract_trace_context(resp.headers()));
        logger.log_structured(&StructuredLogContext {
            method: parts.method.as_str(),
            path: parts.uri.path(),
            query: parts.uri.query(),
            protocol: captured.protocol,
            scheme: captured.scheme,
            host,
            client_ip,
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
            remote_addr: client_ip,
            method: parts.method.as_str(),
            path: parts.uri.path(),
            protocol: captured.protocol,
            status: resp.status().as_u16(),
            response_bytes: resp_bytes,
            duration_micros,
            referer,
            user_agent,
        });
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

pub(super) fn encode_header_map_compact_vec(headers: &HeaderMap) -> Vec<u8> {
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

pub(super) fn build_response_with_offloads(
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
                *response.body_mut() = Either::Right(stream_rx);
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

pub(super) fn etag_matches_if_none_match(if_none_match: &str, current_etag: &str) -> bool {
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

/// Encode response headers into the compact binary format.
///
/// Format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`
pub fn encode_response_headers(headers: &[(Vec<u8>, Vec<u8>)]) -> Bytes {
    Bytes::from(encode_headers_compact(headers))
}
