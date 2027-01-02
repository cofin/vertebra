//! General ASGI 3.0 WebSocket ingress over HTTP/1.1 (`Upgrade: websocket`) and
//! HTTP/2 extended `CONNECT` (RFC 8441 `:protocol: websocket`).
//!
//! Works across embedded (`BatchBridge`), multi-process (`ShmDispatcher`,
//! worker-pinned per connection), and `Direct` dispatch backends by reusing
//! reserved [`WEBSOCKET_HANDLER_ID`] requests for ingress-to-worker operations
//! and `ResponseStreamRegistry` progressive frames on the `OP_OPEN` request ID
//! for worker-to-ingress WebSocket messages.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use crate::body::ResponseBody;
use bytes::Bytes;
use http::header::{self, HeaderMap, HeaderValue};
use http::uri::PathAndQuery;
use http::{Response, StatusCode};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::Role;
use tracing::debug;
use vertebra_core::transport::iter_raw_headers;

use crate::batcher::{PendingRequest, http_version_tag};
use crate::body::{HttpResponse, PendingResponse, full_body};
use crate::dispatcher::DispatchBackend;
use crate::response::CorrelationCancelGuard;
use crate::routing::WEBSOCKET_HANDLER_ID;
use crate::server::ServerState;
use crate::ws_mount::{
    WebSocketHandshakeDecision, WsConfig, WsIncoming, WsOutgoing, build_h2_handshake_response,
    build_handshake_response, run_ws_connection,
};

/// Ingress -> worker operation tags.
pub const OP_OPEN: u8 = 1;
pub const OP_TEXT: u8 = 2;
pub const OP_BINARY: u8 = 3;
pub const OP_CLOSE: u8 = 4;

/// Flag set on the final chunk of a client-to-server or server-to-client message.
pub const CHUNK_FLAG_FINAL: u8 = 1 << 0;

/// Worker -> ingress framed record tags carried inside `OP_OPEN` response stream chunks.
pub const OUT_TEXT: u8 = 1;
pub const OUT_BINARY: u8 = 2;
pub const OUT_CLOSE: u8 = 3;

const DEFAULT_CLIENT_CHUNK_BYTES: usize = 32 * 1024;
const MIN_CLIENT_CHUNK_BYTES: usize = 1024;
const WS_CHANNEL_CAPACITY: usize = 64;
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const FRAME_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const CLOSE_NORMAL: u16 = 1000;
const CLOSE_ABNORMAL: u16 = 1006;
const CLOSE_MESSAGE_TOO_BIG: u16 = 1009;
const CLOSE_INTERNAL_ERROR: u16 = 1011;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_SHM_WORKER: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DispatchErr {
    Unavailable,
    Timeout,
}

fn next_conn_id() -> u64 {
    NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed)
}

fn select_home_worker(state: &ServerState) -> Option<usize> {
    match state.dispatcher.backend() {
        DispatchBackend::Shm(shm) => {
            let count = shm.worker_count();
            if count == 0 {
                return Some(0);
            }
            let start = NEXT_SHM_WORKER.fetch_add(1, Ordering::Relaxed) % count;
            for offset in 0..count {
                let candidate = (start + offset) % count;
                if shm.is_worker_healthy(candidate) {
                    return Some(candidate);
                }
            }
            Some(start)
        }
        DispatchBackend::Bridge(_) | DispatchBackend::Direct(_) => None,
    }
}

fn encode_open_body(conn_id: u64, server_addr: SocketAddr, raw_path: &[u8], secure: bool) -> Bytes {
    let host = server_addr.ip().to_string();
    let host_bytes = &host.as_bytes()[..host.len().min(usize::from(u16::MAX))];
    let path_len = raw_path.len().min(u32::MAX as usize);
    let mut out = Vec::with_capacity(1 + 8 + 1 + 2 + 2 + host_bytes.len() + 4 + path_len);
    out.push(OP_OPEN);
    out.extend_from_slice(&conn_id.to_le_bytes());
    out.push(u8::from(secure));
    out.extend_from_slice(&server_addr.port().to_le_bytes());
    out.extend_from_slice(&(host_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(host_bytes);
    out.extend_from_slice(&(path_len as u32).to_le_bytes());
    out.extend_from_slice(&raw_path[..path_len]);
    Bytes::from(out)
}

fn encode_frame_chunk(op: u8, conn_id: u64, is_final: bool, payload: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(1 + 8 + 1 + payload.len());
    out.push(op);
    out.extend_from_slice(&conn_id.to_le_bytes());
    out.push(if is_final { CHUNK_FLAG_FINAL } else { 0 });
    out.extend_from_slice(payload);
    Bytes::from(out)
}

fn encode_close_body(conn_id: u64, code: u16, reason: &str) -> Bytes {
    let reason_bytes = &reason.as_bytes()[..reason.len().min(123)];
    let mut out = Vec::with_capacity(1 + 8 + 2 + reason_bytes.len());
    out.push(OP_CLOSE);
    out.extend_from_slice(&conn_id.to_le_bytes());
    out.extend_from_slice(&code.to_le_bytes());
    out.extend_from_slice(reason_bytes);
    Bytes::from(out)
}

fn encode_request_headers_for_ws(headers: &HeaderMap, uri: &http::Uri) -> Bytes {
    let host_fallback = (!headers.contains_key(header::HOST))
        .then(|| {
            uri.authority()
                .map(|authority| (b"host".as_slice(), authority.as_str().as_bytes()))
        })
        .flatten();
    Bytes::from(vertebra_core::transport::encode_headers_compact_iter(
        headers
            .iter()
            .map(|(name, value)| (name.as_str().as_bytes(), value.as_bytes()))
            .chain(host_fallback),
    ))
}

fn decode_accept_headers(headers_raw: &[u8]) -> (Option<String>, Vec<(String, String)>) {
    let mut subprotocol = None;
    let mut extra = Vec::new();
    for (name, value) in iter_raw_headers(headers_raw) {
        let Ok(name_str) = std::str::from_utf8(name) else {
            continue;
        };
        let Ok(val_str) = std::str::from_utf8(value) else {
            continue;
        };
        if name_str.eq_ignore_ascii_case("sec-websocket-protocol") {
            if subprotocol.is_none() && !val_str.is_empty() {
                subprotocol = Some(val_str.to_owned());
            }
            continue;
        }
        if name_str.eq_ignore_ascii_case("connection")
            || name_str.eq_ignore_ascii_case("upgrade")
            || name_str.eq_ignore_ascii_case("sec-websocket-accept")
        {
            continue;
        }
        extra.push((name_str.to_owned(), val_str.to_owned()));
    }
    (subprotocol, extra)
}

fn decode_reject_headers(headers_raw: &[u8]) -> Vec<(String, String)> {
    iter_raw_headers(headers_raw)
        .filter_map(|(name, value)| {
            let name_str = std::str::from_utf8(name).ok()?;
            let val_str = std::str::from_utf8(value).ok()?;
            Some((name_str.to_owned(), val_str.to_owned()))
        })
        .collect()
}

fn backpressure_status(
    reason: crate::backpressure::RejectionReason,
    overload_status: Option<u16>,
) -> HttpResponse {
    let status = StatusCode::from_u16(reason.status_with_override(overload_status))
        .unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    let message = match reason {
        crate::backpressure::RejectionReason::CircuitOpen => "Too Many Requests",
        _ => "Service Unavailable",
    };
    Response::builder()
        .status(status)
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .header(header::RETRY_AFTER, HeaderValue::from_static("1"))
        .body(full_body(Bytes::from_static(message.as_bytes())))
        .unwrap_or_else(|_| plain_status(status, message))
}

fn plain_status(status: StatusCode, msg: &'static str) -> HttpResponse {
    Response::builder()
        .status(status)
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .body(full_body(Bytes::from_static(msg.as_bytes())))
        .unwrap_or_else(|_| {
            let mut response = Response::new(full_body(Bytes::new()));
            *response.status_mut() = status;
            response
        })
}

async fn dispatch_ws_op(
    state: &Arc<ServerState>,
    path_and_query: &PathAndQuery,
    http_ver: u8,
    flags: u32,
    headers_mp: Bytes,
    body: Bytes,
    peer_addr: Option<SocketAddr>,
    home: Option<usize>,
    timeout: Duration,
) -> Result<PendingResponse, DispatchErr> {
    let (reply, reply_rx) = oneshot::channel();
    let pending = PendingRequest {
        handler_id: WEBSOCKET_HANDLER_ID,
        method_tag: 0,
        http_version_tag: http_ver,
        flags,
        path_and_query: path_and_query.clone(),
        headers_mp,
        body,
        path_params: Bytes::new(),
        peer_addr,
        custom_method: Bytes::new(),
        reply,
    };
    let mut guard = match state.dispatcher.backend() {
        DispatchBackend::Bridge(corr) => {
            let cid = corr
                .dispatch_single(pending)
                .ok_or(DispatchErr::Unavailable)?;
            Some(CorrelationCancelGuard::bridge(corr, cid))
        }
        DispatchBackend::Direct(_) => {
            let mut requests = vec![pending];
            if state.dispatcher.dispatch_requests(&mut requests) == 0 {
                return Err(DispatchErr::Unavailable);
            }
            None
        }
        DispatchBackend::Shm(shm) => {
            let cid = shm
                .dispatch_to_worker(home.unwrap_or(0), pending)
                .map_err(|_| DispatchErr::Unavailable)?;
            Some(CorrelationCancelGuard::shm(shm, cid))
        }
    };
    match tokio::time::timeout(timeout, reply_rx).await {
        Ok(Ok(response)) => {
            if let Some(guard) = guard.as_mut() {
                guard.disarm();
            }
            Ok(response)
        }
        Ok(Err(_)) => Err(DispatchErr::Unavailable),
        Err(_) => Err(DispatchErr::Timeout),
    }
}

/// Incremental decoder for worker-to-ingress WebSocket stream records.
struct OutFrameDecoder {
    buf: Vec<u8>,
    max_message_size: usize,
    pending_kind: Option<u8>,
    pending_msg: Vec<u8>,
}

enum DecodeResult {
    Frame(WsOutgoing),
    NeedMore,
    TooLarge,
    Malformed,
}

impl OutFrameDecoder {
    fn new(max_message_size: usize) -> Self {
        Self {
            buf: Vec::new(),
            max_message_size,
            pending_kind: None,
            pending_msg: Vec::new(),
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        self.buf.extend_from_slice(chunk);
    }

    fn next_frame(&mut self) -> DecodeResult {
        loop {
            if self.buf.is_empty() {
                return DecodeResult::NeedMore;
            }
            match self.buf[0] {
                kind @ (OUT_TEXT | OUT_BINARY) => {
                    if self.buf.len() < 6 {
                        return DecodeResult::NeedMore;
                    }
                    let flags = self.buf[1];
                    let payload_len =
                        u32::from_le_bytes([self.buf[2], self.buf[3], self.buf[4], self.buf[5]])
                            as usize;
                    if payload_len > self.max_message_size {
                        return DecodeResult::TooLarge;
                    }
                    let Some(record_end) = 6usize.checked_add(payload_len) else {
                        return DecodeResult::TooLarge;
                    };
                    if self.buf.len() < record_end {
                        return DecodeResult::NeedMore;
                    }
                    let is_final = (flags & CHUNK_FLAG_FINAL) != 0;
                    let payload = &self.buf[6..record_end];
                    if self.pending_kind.is_none() && is_final {
                        let out = if kind == OUT_TEXT {
                            match std::str::from_utf8(payload) {
                                Ok(text) => WsOutgoing::Text(text.to_owned()),
                                Err(_) => {
                                    self.buf.drain(..record_end);
                                    return DecodeResult::Malformed;
                                }
                            }
                        } else {
                            WsOutgoing::Binary(payload.to_vec())
                        };
                        self.buf.drain(..record_end);
                        return DecodeResult::Frame(out);
                    }
                    if let Some(existing) = self.pending_kind
                        && existing != kind
                    {
                        self.buf.drain(..record_end);
                        return DecodeResult::Malformed;
                    }
                    let Some(new_len) = self.pending_msg.len().checked_add(payload_len) else {
                        self.buf.drain(..record_end);
                        return DecodeResult::TooLarge;
                    };
                    if new_len > self.max_message_size {
                        self.buf.drain(..record_end);
                        return DecodeResult::TooLarge;
                    }
                    self.pending_kind = Some(kind);
                    self.pending_msg.extend_from_slice(payload);
                    self.buf.drain(..record_end);
                    if is_final {
                        let assembled = std::mem::take(&mut self.pending_msg);
                        self.pending_kind = None;
                        if kind == OUT_TEXT {
                            return match String::from_utf8(assembled) {
                                Ok(text) => DecodeResult::Frame(WsOutgoing::Text(text)),
                                Err(_) => DecodeResult::Malformed,
                            };
                        }
                        return DecodeResult::Frame(WsOutgoing::Binary(assembled));
                    }
                }
                OUT_CLOSE => {
                    if self.buf.len() < 5 {
                        return DecodeResult::NeedMore;
                    }
                    let code = u16::from_le_bytes([self.buf[1], self.buf[2]]);
                    let reason_len = u16::from_le_bytes([self.buf[3], self.buf[4]]) as usize;
                    let record_end = 5 + reason_len;
                    if self.buf.len() < record_end {
                        return DecodeResult::NeedMore;
                    }
                    let reason = String::from_utf8_lossy(&self.buf[5..record_end]).into_owned();
                    self.buf.drain(..record_end);
                    return DecodeResult::Frame(WsOutgoing::Close(code, reason));
                }
                _ => return DecodeResult::Malformed,
            }
        }
    }
}

fn client_chunk_limit(
    state: &ServerState,
    path_and_query: &PathAndQuery,
    home: Option<usize>,
) -> usize {
    match state.dispatcher.backend() {
        DispatchBackend::Shm(shm) => {
            let cap = shm
                .worker_request_payload_capacity(home.unwrap_or(0))
                .unwrap_or(DEFAULT_CLIENT_CHUNK_BYTES);
            // Reserve space for batch header (16), one TransportNode (64), path+query, and 10-byte op header.
            let overhead = 16
                + std::mem::size_of::<vertebra_core::transport::TransportNode>()
                + path_and_query.as_str().len()
                + 64;
            cap.saturating_sub(overhead)
                .clamp(MIN_CLIENT_CHUNK_BYTES, DEFAULT_CLIENT_CHUNK_BYTES)
        }
        DispatchBackend::Bridge(_) | DispatchBackend::Direct(_) => DEFAULT_CLIENT_CHUNK_BYTES,
    }
}

/// Handle a general ASGI WebSocket upgrade (HTTP/1.1 `Upgrade: websocket` or HTTP/2 RFC 8441 `CONNECT`).
pub async fn handle_asgi_websocket_upgrade(
    parts: &http::request::Parts,
    on_upgrade: Option<OnUpgrade>,
    peer_addr: SocketAddr,
    secure: bool,
    is_h2_connect: bool,
    state: &Arc<ServerState>,
) -> HttpResponse {
    let sec_key = if is_h2_connect {
        ""
    } else {
        match parts
            .headers
            .get(header::SEC_WEBSOCKET_KEY)
            .and_then(|v| v.to_str().ok())
            .filter(|k| !k.is_empty())
        {
            Some(key) => key,
            None => return plain_status(StatusCode::BAD_REQUEST, "Missing Sec-WebSocket-Key"),
        }
    };
    let Some(on_upgrade) = on_upgrade else {
        return plain_status(StatusCode::UPGRADE_REQUIRED, "Upgrade Required");
    };

    let raw_path = parts.uri.path();
    let bp_path = vertebra_core::router::collapse_repeated_slashes(raw_path);
    let handshake_permit = if let Some(controller) = state.dispatcher.backpressure() {
        match controller.try_acquire_for_path(bp_path.as_ref()).await {
            Ok(permit) => Some(permit),
            Err(reason) => return backpressure_status(reason, controller.overload_status()),
        }
    } else {
        None
    };
    let stream_guard = if let Some(controller) = state.dispatcher.backpressure() {
        match controller.acquire_stream() {
            Ok(guard) => Some(guard),
            Err(reason) => return backpressure_status(reason, controller.overload_status()),
        }
    } else {
        None
    };

    let path_and_query = parts
        .uri
        .path_and_query()
        .cloned()
        .unwrap_or_else(|| PathAndQuery::from_static("/"));
    let conn_id = next_conn_id();
    let home = select_home_worker(state);
    let http_ver = http_version_tag(parts.version);
    let flags = if secure {
        vertebra_core::protocol::flags::TLS
    } else {
        vertebra_core::protocol::flags::NONE
    };
    let headers_mp = encode_request_headers_for_ws(&parts.headers, &parts.uri);
    let open_body = encode_open_body(conn_id, state.config.bind, raw_path.as_bytes(), secure);

    let reply = dispatch_ws_op(
        state,
        &path_and_query,
        http_ver,
        flags,
        headers_mp,
        open_body,
        Some(peer_addr),
        home,
        OPEN_TIMEOUT,
    )
    .await;

    let response = match reply {
        Ok(resp) => resp,
        Err(DispatchErr::Unavailable) => {
            if let Some(permit) = handshake_permit {
                permit.record_failure();
            }
            return plain_status(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable");
        }
        Err(DispatchErr::Timeout) => {
            if let Some(permit) = handshake_permit {
                permit.record_failure();
            }
            return plain_status(StatusCode::GATEWAY_TIMEOUT, "WebSocket handshake timeout");
        }
    };

    let Some(frame_receiver) = response.stream_rx else {
        if response.status == StatusCode::SWITCHING_PROTOCOLS.as_u16() {
            if let Some(permit) = handshake_permit {
                permit.record_failure();
            }
            return plain_status(StatusCode::BAD_GATEWAY, "Invalid WebSocket accept response");
        }
        if let Some(permit) = handshake_permit {
            if response.status >= 500 {
                permit.record_failure();
            } else {
                permit.record_success();
            }
        }
        let headers = decode_reject_headers(&response.headers_mp);
        return build_handshake_response(
            "",
            false,
            WebSocketHandshakeDecision::Reject {
                status: response.status,
                headers,
                body: response.body,
            },
        )
        .map(ResponseBody::Full);
    };

    if response.status != StatusCode::SWITCHING_PROTOCOLS.as_u16() {
        if let Some(permit) = handshake_permit {
            if response.status >= 500 {
                permit.record_failure();
            } else {
                permit.record_success();
            }
        }
        drop(frame_receiver);
        let headers = decode_reject_headers(&response.headers_mp);
        return build_handshake_response(
            "",
            false,
            WebSocketHandshakeDecision::Reject {
                status: response.status,
                headers,
                body: response.body,
            },
        )
        .map(ResponseBody::Full);
    }

    if let Some(permit) = handshake_permit {
        permit.record_success();
    }

    let (subprotocol, accept_headers) = decode_accept_headers(&response.headers_mp);
    let decision = WebSocketHandshakeDecision::Accept {
        subprotocol: subprotocol.clone(),
        headers: accept_headers,
    };
    let http_resp = if is_h2_connect {
        build_h2_handshake_response(decision)
    } else {
        build_handshake_response(sec_key, false, decision)
    }
    .map(ResponseBody::Full);

    let ws_state = Arc::clone(state);
    let ws_path = raw_path.to_owned();
    let chunk_limit = client_chunk_limit(state, &path_and_query, home);
    let mut frame_rx = frame_receiver.into_inner();

    tokio::spawn(async move {
        let _stream_guard = stream_guard;
        let upgraded = match on_upgrade.await {
            Ok(upgraded) => upgraded,
            Err(err) => {
                debug!(path = %ws_path, error = %err, "ASGI WebSocket upgrade failed");
                let _ = dispatch_ws_op(
                    &ws_state,
                    &path_and_query,
                    http_ver,
                    flags,
                    Bytes::new(),
                    encode_close_body(conn_id, CLOSE_ABNORMAL, ""),
                    None,
                    home,
                    CLOSE_TIMEOUT,
                )
                .await;
                return;
            }
        };

        let ws_config = WsConfig {
            enable_permessage_deflate: false,
            ..ws_state.ws_config.clone()
        };
        let max_message_size = ws_config.max_message_size;
        let ws_stream = WebSocketStream::from_raw_socket(
            TokioIo::new(upgraded),
            Role::Server,
            Some(ws_config.to_tungstenite_config()),
        )
        .await;

        let (incoming_tx, mut incoming_rx) = mpsc::channel::<WsIncoming>(WS_CHANNEL_CAPACITY);
        let (outgoing_tx, outgoing_rx) = mpsc::channel::<WsOutgoing>(WS_CHANNEL_CAPACITY);

        let outbound_task = tokio::spawn(async move {
            let mut decoder = OutFrameDecoder::new(max_message_size);
            while let Some(Ok(frame)) = frame_rx.recv().await {
                let Some(data) = frame.data_ref() else {
                    continue;
                };
                if data.is_empty() {
                    continue;
                }
                decoder.push(data);
                loop {
                    match decoder.next_frame() {
                        DecodeResult::NeedMore => break,
                        DecodeResult::Frame(WsOutgoing::Close(code, reason)) => {
                            let _ = outgoing_tx.send(WsOutgoing::Close(code, reason)).await;
                            return;
                        }
                        DecodeResult::Frame(msg) => {
                            if outgoing_tx.send(msg).await.is_err() {
                                return;
                            }
                        }
                        DecodeResult::TooLarge => {
                            let _ = outgoing_tx
                                .send(WsOutgoing::Close(
                                    CLOSE_MESSAGE_TOO_BIG,
                                    "Message too big".to_owned(),
                                ))
                                .await;
                            return;
                        }
                        DecodeResult::Malformed => {
                            let _ = outgoing_tx
                                .send(WsOutgoing::Close(
                                    CLOSE_INTERNAL_ERROR,
                                    "Invalid frame from worker".to_owned(),
                                ))
                                .await;
                            return;
                        }
                    }
                }
            }
            let _ = outgoing_tx
                .send(WsOutgoing::Close(CLOSE_NORMAL, String::new()))
                .await;
        });

        let in_state = Arc::clone(&ws_state);
        let in_pq = path_and_query.clone();
        let inbound_task = tokio::spawn(async move {
            let mut close_sent = false;
            while let Some(msg) = incoming_rx.recv().await {
                match msg {
                    WsIncoming::Text(text) => {
                        let bytes = text.as_bytes();
                        if !send_chunked_client_msg(
                            &in_state,
                            &in_pq,
                            http_ver,
                            flags,
                            home,
                            conn_id,
                            OP_TEXT,
                            bytes,
                            chunk_limit,
                        )
                        .await
                        {
                            close_sent = true;
                            break;
                        }
                    }
                    WsIncoming::Binary(data) => {
                        if !send_chunked_client_msg(
                            &in_state,
                            &in_pq,
                            http_ver,
                            flags,
                            home,
                            conn_id,
                            OP_BINARY,
                            &data,
                            chunk_limit,
                        )
                        .await
                        {
                            close_sent = true;
                            break;
                        }
                    }
                    WsIncoming::Close(code, reason) => {
                        let _ = dispatch_ws_op(
                            &in_state,
                            &in_pq,
                            http_ver,
                            flags,
                            Bytes::new(),
                            encode_close_body(conn_id, code, reason.as_deref().unwrap_or("")),
                            None,
                            home,
                            CLOSE_TIMEOUT,
                        )
                        .await;
                        close_sent = true;
                        break;
                    }
                }
            }
            if !close_sent {
                let _ = dispatch_ws_op(
                    &in_state,
                    &in_pq,
                    http_ver,
                    flags,
                    Bytes::new(),
                    encode_close_body(conn_id, CLOSE_NORMAL, ""),
                    None,
                    home,
                    CLOSE_TIMEOUT,
                )
                .await;
            }
        });

        run_ws_connection(
            ws_stream,
            ws_path,
            subprotocol,
            ws_config,
            Arc::clone(&ws_state.ws_registry),
            incoming_tx,
            outgoing_rx,
        )
        .await;

        outbound_task.abort();
        let _ = inbound_task.await;
    });

    http_resp
}

async fn send_chunked_client_msg(
    state: &Arc<ServerState>,
    path_and_query: &PathAndQuery,
    http_ver: u8,
    flags: u32,
    home: Option<usize>,
    conn_id: u64,
    op: u8,
    payload: &[u8],
    chunk_limit: usize,
) -> bool {
    if payload.is_empty() {
        let body = encode_frame_chunk(op, conn_id, true, b"");
        return matches!(
            dispatch_ws_op(
                state,
                path_and_query,
                http_ver,
                flags,
                Bytes::new(),
                body,
                None,
                home,
                FRAME_TIMEOUT,
            )
            .await,
            Ok(resp) if resp.status < 400
        );
    }
    let mut offset = 0usize;
    while offset < payload.len() {
        let end = (offset + chunk_limit).min(payload.len());
        let is_final = end == payload.len();
        let body = encode_frame_chunk(op, conn_id, is_final, &payload[offset..end]);
        match dispatch_ws_op(
            state,
            path_and_query,
            http_ver,
            flags,
            Bytes::new(),
            body,
            None,
            home,
            FRAME_TIMEOUT,
        )
        .await
        {
            Ok(resp) if resp.status < 400 => {}
            _ => return false,
        }
        offset = end;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoder_reassembles_chunked_text_and_binary_records() {
        let mut decoder = OutFrameDecoder::new(1024);
        let mut wire = Vec::new();
        wire.push(OUT_TEXT);
        wire.push(0);
        wire.extend_from_slice(&5u32.to_le_bytes());
        wire.extend_from_slice(b"hello");
        wire.push(OUT_TEXT);
        wire.push(CHUNK_FLAG_FINAL);
        wire.extend_from_slice(&6u32.to_le_bytes());
        wire.extend_from_slice(b" world");
        wire.push(OUT_BINARY);
        wire.push(CHUNK_FLAG_FINAL);
        wire.extend_from_slice(&3u32.to_le_bytes());
        wire.extend_from_slice(&[1, 2, 3]);
        wire.push(OUT_CLOSE);
        wire.extend_from_slice(&1000u16.to_le_bytes());
        wire.extend_from_slice(&3u16.to_le_bytes());
        wire.extend_from_slice(b"bye");

        // Feed 1 byte at a time to exercise arbitrary split boundaries.
        let mut frames = Vec::new();
        for b in wire {
            decoder.push(&[b]);
            if let DecodeResult::Frame(frame) = decoder.next_frame() {
                frames.push(frame);
            }
        }
        assert_eq!(
            frames,
            vec![
                WsOutgoing::Text("hello world".to_owned()),
                WsOutgoing::Binary(vec![1, 2, 3]),
                WsOutgoing::Close(1000, "bye".to_owned()),
            ]
        );
    }

    #[test]
    fn decoder_rejects_oversized_and_mismatched_chunks() {
        let mut decoder = OutFrameDecoder::new(4);
        let mut wire = vec![OUT_BINARY, CHUNK_FLAG_FINAL];
        wire.extend_from_slice(&5u32.to_le_bytes());
        decoder.push(&wire);
        assert!(matches!(decoder.next_frame(), DecodeResult::TooLarge));

        let mut decoder2 = OutFrameDecoder::new(64);
        let mut bad = vec![OUT_TEXT, 0];
        bad.extend_from_slice(&1u32.to_le_bytes());
        bad.push(b'a');
        bad.push(OUT_BINARY);
        bad.push(CHUNK_FLAG_FINAL);
        bad.extend_from_slice(&1u32.to_le_bytes());
        bad.push(b'b');
        decoder2.push(&bad);
        assert!(matches!(decoder2.next_frame(), DecodeResult::Malformed));
    }
}
