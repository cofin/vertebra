use super::intercepts::error_response;
use super::{HDR_MCP_METHOD, HDR_MCP_NAME, HttpResponse, RequestBodySource, full_body};
use crate::access_log::{
    AccessLogEntry, AccessLogger, StructuredLogContext, extract_request_id, extract_trace_context,
};
use crate::batcher::PendingResponse;
use crate::body::ResponseBody;
use crate::compression::CompiledCompressionOffload;
use crate::cors::CompiledCorsOffload;
use crate::grpc::{
    GRPC_HEADER_LEN, GrpcError, GrpcStatus, GrpcWireFormat, build_grpc_trailers_only_response,
};
use crate::multipart::validate_multipart_body;
use crate::payload::{
    DEFAULT_BODY_READ_TIMEOUT, PayloadError, collect_bounded_body_with_timeout,
    decode_buffered_body_async,
};
use crate::server::ServerState;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Response, StatusCode, header};
use hyper::body::Body;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::time::Instant;
use tracing::warn;
use vertebra_core::transport::{encode_headers_compact, iter_raw_headers, push_compact_pair};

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

/// Extract `method` and `params.name` from a JSON-RPC 2.0 MCP request payload
/// without constructing an intermediate `serde_json::Value` tree.
pub fn extract_mcp_observability_headers(payload: &[u8]) -> Option<McpObservabilityHeaders> {
    struct OptionalJsonString(Option<String>);

    impl<'de> serde::Deserialize<'de> for OptionalJsonString {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            struct StringOrSkip;

            impl<'de> serde::de::Visitor<'de> for StringOrSkip {
                type Value = OptionalJsonString;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("any JSON value")
                }

                fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(Some(value.to_owned())))
                }

                fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(Some(value)))
                }

                fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(None))
                }

                fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(None))
                }

                fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(None))
                }

                fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(None))
                }

                fn visit_unit<E>(self) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(None))
                }

                fn visit_none<E>(self) -> Result<Self::Value, E> {
                    Ok(OptionalJsonString(None))
                }

                fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::SeqAccess<'de>,
                {
                    while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                    Ok(OptionalJsonString(None))
                }

                fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::MapAccess<'de>,
                {
                    while map
                        .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                        .is_some()
                    {}
                    Ok(OptionalJsonString(None))
                }
            }

            deserializer.deserialize_any(StringOrSkip)
        }
    }

    struct OptionalParamsName(Option<String>);

    impl<'de> serde::Deserialize<'de> for OptionalParamsName {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            struct ParamsVisitor;

            impl<'de> serde::de::Visitor<'de> for ParamsVisitor {
                type Value = OptionalParamsName;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("JSON-RPC params value")
                }

                fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::MapAccess<'de>,
                {
                    let mut name = None;
                    while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                        if key == "name" {
                            name = map.next_value::<OptionalJsonString>()?.0;
                        } else {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                    Ok(OptionalParamsName(name))
                }

                fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(OptionalParamsName(None))
                }

                fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(OptionalParamsName(None))
                }

                fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(OptionalParamsName(None))
                }

                fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(OptionalParamsName(None))
                }

                fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                    Ok(OptionalParamsName(None))
                }

                fn visit_unit<E>(self) -> Result<Self::Value, E> {
                    Ok(OptionalParamsName(None))
                }

                fn visit_none<E>(self) -> Result<Self::Value, E> {
                    Ok(OptionalParamsName(None))
                }

                fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::SeqAccess<'de>,
                {
                    while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                    Ok(OptionalParamsName(None))
                }
            }

            deserializer.deserialize_any(ParamsVisitor)
        }
    }

    struct McpRoot(McpObservabilityHeaders);

    impl<'de> serde::Deserialize<'de> for McpRoot {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            struct RootVisitor;

            impl<'de> serde::de::Visitor<'de> for RootVisitor {
                type Value = McpRoot;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("JSON-RPC MCP payload")
                }

                fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::MapAccess<'de>,
                {
                    let mut mcp_method = None;
                    let mut mcp_name = None;
                    while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                        if key == "method" {
                            mcp_method = map.next_value::<OptionalJsonString>()?.0;
                        } else if key == "params" {
                            mcp_name = map.next_value::<OptionalParamsName>()?.0;
                        } else {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                    Ok(McpRoot(McpObservabilityHeaders {
                        mcp_method,
                        mcp_name,
                    }))
                }

                fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }

                fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }

                fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }

                fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }

                fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }

                fn visit_unit<E>(self) -> Result<Self::Value, E> {
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }

                fn visit_none<E>(self) -> Result<Self::Value, E> {
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }

                fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::SeqAccess<'de>,
                {
                    while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                    Ok(McpRoot(McpObservabilityHeaders::default()))
                }
            }

            deserializer.deserialize_any(RootVisitor)
        }
    }

    serde_json::from_slice::<McpRoot>(payload)
        .ok()
        .map(|root| root.0)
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

fn payload_error_response(err: PayloadError) -> HttpResponse {
    warn!(error = %err, "request payload rejected");
    let msg = match err {
        PayloadError::TooLarge { .. } | PayloadError::DecompressedTooLarge { .. } => {
            "Payload Too Large"
        }
        PayloadError::UnsupportedEncoding(_) => "Unsupported Media Type",
        PayloadError::DecompressionFailed(_) | PayloadError::StreamRead(_) => "Bad Request",
        PayloadError::Timeout => "Request Timeout",
    };
    error_response(err.status_code(), msg)
}

pub(super) fn validate_empty_body_headers(headers: &HeaderMap) -> Option<HttpResponse> {
    if let Some(resp) = validate_content_type_headers(headers) {
        return Some(resp);
    }
    if !headers.contains_key(header::CONTENT_ENCODING) {
        return None;
    }
    match extract_body_headers(headers) {
        Ok(_) => None,
        Err(err) => Some(payload_error_response(err)),
    }
}

pub(super) async fn collect_request_body(
    body: RequestBodySource,
    headers: &mut HeaderMap,
    state: &ServerState,
) -> Result<Bytes, HttpResponse> {
    let body_timeout = if state.config.header_read_timeout.is_zero() {
        DEFAULT_BODY_READ_TIMEOUT
    } else {
        state.config.header_read_timeout.saturating_mul(3)
    };
    let collected_res: Result<(Bytes, bool), PayloadError> = match extract_body_headers(headers) {
        Err(err) => Err(err),
        Ok((content_length, active_encoding)) => match body {
            RequestBodySource::Incoming(incoming) => collect_bounded_body_with_timeout(
                incoming,
                content_length,
                active_encoding,
                &state.config.payload_limits,
                body_timeout,
            )
            .await
            .map(|bytes| (bytes, active_encoding.is_some())),
            RequestBodySource::Buffered(raw_bytes) => {
                decode_buffered_body_async(
                    raw_bytes,
                    content_length,
                    active_encoding,
                    &state.config.payload_limits,
                )
                .await
            }
        },
    };
    match collected_res {
        Ok((bytes, was_decompressed)) => {
            if was_decompressed {
                headers.remove(header::CONTENT_ENCODING);
                headers.insert(header::CONTENT_LENGTH, HeaderValue::from(bytes.len()));
            }
            Ok(bytes)
        }
        Err(err) => Err(payload_error_response(err)),
    }
}

/// Reject requests carrying conflicting duplicate `Content-Type` headers.
pub(super) fn validate_content_type_headers(headers: &HeaderMap) -> Option<HttpResponse> {
    let mut iter = headers.get_all(header::CONTENT_TYPE).iter();
    let first = iter.next()?;
    let second = iter.next()?;
    let Ok(first_str) = first.to_str().map(str::trim) else {
        return Some(error_response(
            StatusCode::BAD_REQUEST,
            "Invalid Content-Type header",
        ));
    };
    for val in std::iter::once(second).chain(iter) {
        let Ok(next_str) = val.to_str().map(str::trim) else {
            return Some(error_response(
                StatusCode::BAD_REQUEST,
                "Invalid Content-Type header",
            ));
        };
        if !next_str.eq_ignore_ascii_case(first_str) {
            return Some(error_response(
                StatusCode::BAD_REQUEST,
                "Conflicting Content-Type headers",
            ));
        }
    }
    None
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
                        .map(ResponseBody::Full),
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
                    .map(ResponseBody::Full),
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
fn extract_body_headers(
    headers: &HeaderMap,
) -> Result<(Option<usize>, Option<&str>), PayloadError> {
    let content_length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok());
    let mut active_encoding: Option<&str> = None;
    let mut saw_any_encoding = false;
    for val in headers.get_all(header::CONTENT_ENCODING) {
        let Ok(raw) = val.to_str() else {
            return Err(PayloadError::UnsupportedEncoding(
                "invalid content-encoding header".to_owned(),
            ));
        };
        for token in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if saw_any_encoding {
                return Err(PayloadError::UnsupportedEncoding(format!(
                    "multiple content-encoding values: {raw}"
                )));
            }
            saw_any_encoding = true;
            if !token.eq_ignore_ascii_case("identity") {
                active_encoding = Some(token);
            }
        }
    }
    Ok((content_length, active_encoding))
}

/// Encode an `http::HeaderMap` directly into compact binary `Bytes`.
///
/// Wire format per header: `[name_len: u8][name: bytes][value_len: u16 LE][value: bytes]`.
/// Duplicate header names are preserved in iteration order; entries with oversized name or
/// value components are rejected (`false` returned, not written).
#[inline]
pub fn encode_header_map_compact(headers: &HeaderMap) -> Bytes {
    if headers.is_empty() {
        return Bytes::new();
    }
    let total: usize = headers
        .iter()
        .map(|(name, value)| {
            let k = name.as_str().len();
            let v = value.as_bytes().len();
            if k <= u8::MAX as usize && v <= u16::MAX as usize {
                3 + k + v
            } else {
                0
            }
        })
        .sum();
    let mut buf = Vec::with_capacity(total);
    for (name, value) in headers {
        let _ = push_compact_pair(&mut buf, name.as_str().as_bytes(), value.as_bytes());
    }
    Bytes::from(buf)
}

#[inline]
fn init_response_from_pending(status: u16, headers_mp: &Bytes) -> HttpResponse {
    let mut response = Response::new(full_body(Bytes::new()));
    *response.status_mut() =
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

    if !headers_mp.is_empty() {
        let headers = response.headers_mut();
        for (name, value) in iter_raw_headers(headers_mp) {
            if let (Ok(hname), Ok(hval)) = (
                http::HeaderName::from_bytes(name),
                HeaderValue::from_maybe_shared(headers_mp.slice_ref(value)),
            ) {
                headers.append(hname, hval);
            }
        }
    }
    response
}

/// Build an `HttpResponse` from a `PendingResponse`, taking the streaming branch when `stream_rx` is present.
pub fn build_response(resp: PendingResponse) -> HttpResponse {
    let mut response = init_response_from_pending(resp.status, &resp.headers_mp);

    match resp.stream_rx {
        Some(stream_rx) => *response.body_mut() = ResponseBody::Stream(stream_rx),
        None => *response.body_mut() = full_body(resp.body),
    }

    response
}

pub(super) async fn build_response_with_offloads(
    resp: PendingResponse,
    is_head: bool,
    cors: Option<&CompiledCorsOffload>,
    cors_origin: Option<&HeaderValue>,
    compression: Option<&CompiledCompressionOffload>,
    req_path: Option<&str>,
    accept_encoding: Option<&HeaderValue>,
) -> HttpResponse {
    let mut response = init_response_from_pending(resp.status, &resp.headers_mp);

    if let (Some(cors_engine), Some(origin_val)) = (cors, cors_origin)
        && let Ok(origin_str) = origin_val.to_str()
    {
        cors_engine.apply_response_headers(origin_str, response.headers_mut());
    }

    match resp.stream_rx {
        Some(stream_rx) => {
            if is_head {
                if !response.headers().contains_key(header::CONTENT_LENGTH)
                    && let Some(exact) = stream_rx.size_hint().exact()
                    && exact > 0
                {
                    response
                        .headers_mut()
                        .insert(header::CONTENT_LENGTH, HeaderValue::from(exact));
                }
                drop(stream_rx);
                *response.body_mut() = full_body(Bytes::new());
            } else {
                *response.body_mut() = ResponseBody::Stream(stream_rx);
            }
        }
        None => {
            let final_body = if is_head {
                if !response.headers().contains_key(header::CONTENT_LENGTH) && !resp.body.is_empty()
                {
                    response
                        .headers_mut()
                        .insert(header::CONTENT_LENGTH, HeaderValue::from(resp.body.len()));
                }
                Bytes::new()
            } else if let Some(comp) = compression {
                let accept_str = accept_encoding.and_then(|v| v.to_str().ok());
                comp.compress_if_eligible_async(
                    req_path.unwrap_or("/"),
                    accept_str,
                    response.headers_mut(),
                    resp.body,
                )
                .await
            } else {
                resp.body
            };
            *response.body_mut() = full_body(final_body);
        }
    }

    response
}

pub(crate) fn etag_matches_if_none_match(if_none_match: &str, current_etag: &str) -> bool {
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use http_body_util::BodyExt;
    use vertebra_core::shm::ShmRegion;

    use super::*;

    #[tokio::test]
    async fn head_response_preserves_exact_content_length_for_shm_region_body() {
        let region = Arc::new(ShmRegion::create_in_process(4096).expect("create_in_process"));
        let pending =
            PendingResponse::from_shm_region(200, Bytes::new(), region, 16, 16 + 1234, None);
        let resp = build_response_with_offloads(pending, true, None, None, None, None, None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok()),
            Some("1234")
        );
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert!(body.is_empty());
    }
}
