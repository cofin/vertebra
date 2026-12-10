//! Lightweight HMR control plane for local development.
//!
//! `GET /__vertebra/hmr` upgrades to a WebSocket when the client asks for one.
//! Plain `GET` requests return JSON status so the signal path remains debuggable
//! even without a browser WebSocket client.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{self, HeaderValue};
use http::{Method, Request, Response, StatusCode, Version};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use tokio::sync::broadcast;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Message, Role};
use tracing::{debug, warn};

use crate::server::ServerState;
use crate::ws_mount::is_websocket_upgrade;

type HyperResponse = Response<Full<Bytes>>;

pub const HMR_PATH: &str = "/__vertebra/hmr";
pub const HMR_SIGNAL_PATH: &str = "/__vertebra/hmr/signal";
pub const HMR_EVENT_NAME: &str = "vertebra:types-changed";
const MAX_HMR_SIGNAL_BODY_BYTES: usize = 64 * 1024;

/// HMR event kind emitted over the HMR WebSocket channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HmrEventKind {
    Connected,
    CssUpdate,
    FullReload,
    TypesUpdate,
}

impl HmrEventKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::CssUpdate => "css-update",
            Self::FullReload => "full-reload",
            Self::TypesUpdate => "types-update",
        }
    }

    pub fn as_event_str(&self) -> &'static str {
        match self {
            Self::TypesUpdate => HMR_EVENT_NAME,
            other => other.as_str(),
        }
    }
}

/// Structured HMR event payload serialized with both `"type"` and `"event"` fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HmrEvent {
    pub kind: HmrEventKind,
    pub path: String,
    pub generation: u64,
}

impl HmrEvent {
    pub fn new(kind: HmrEventKind, path: impl Into<String>, generation: u64) -> Self {
        Self {
            kind,
            path: path.into(),
            generation,
        }
    }

    pub fn serialize(&self) -> String {
        let kind_type = self.kind.as_str();
        let kind_event = self.kind.as_event_str();
        let quoted_path = serde_json::to_string(&self.path).unwrap_or_else(|_| "\"\"".to_owned());
        format!(
            r#"{{"type":"{kind_type}","event":"{kind_event}","path":{quoted_path},"reason":{quoted_path},"version":"{}","generation":{},"updates":[{{"path":{quoted_path},"timestamp":{}}}],"timestamp":{}}}"#,
            self.generation, self.generation, self.generation, self.generation,
        )
    }
}

/// Shared HMR state used by both the signal endpoint and WebSocket clients.
pub struct HmrState {
    generation: AtomicU64,
    connected_clients: AtomicUsize,
    tx: broadcast::Sender<u64>,
}

impl Default for HmrState {
    fn default() -> Self {
        let (tx, _) = broadcast::channel(32);
        Self {
            generation: AtomicU64::new(0),
            connected_clients: AtomicUsize::new(0),
            tx,
        }
    }
}

impl HmrState {
    pub fn signal(&self) -> u64 {
        let generation = self.generation.fetch_add(1, Ordering::Relaxed) + 1;
        let _ = self.tx.send(generation);
        generation
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Relaxed)
    }

    pub fn connected_clients(&self) -> usize {
        self.connected_clients.load(Ordering::Relaxed)
    }

    fn register_client(&self) {
        self.connected_clients.fetch_add(1, Ordering::Relaxed);
    }

    fn unregister_client(&self) {
        self.connected_clients.fetch_sub(1, Ordering::Relaxed);
    }

    fn subscribe(&self) -> broadcast::Receiver<u64> {
        self.tx.subscribe()
    }
}

pub async fn handle(req: Request<Incoming>, state: Arc<ServerState>) -> HyperResponse {
    match (req.method(), req.uri().path()) {
        (&Method::GET, HMR_PATH) => handle_hmr_get(req, state).await,
        (&Method::POST, HMR_SIGNAL_PATH) => handle_hmr_signal(req, state).await,
        (_, HMR_PATH) => method_not_allowed("GET"),
        (_, HMR_SIGNAL_PATH) => method_not_allowed("POST"),
        _ => not_found(),
    }
}

fn handles_path(path: &str) -> bool {
    matches!(path, HMR_PATH | HMR_SIGNAL_PATH)
}

pub fn is_hmr_path(path: &str) -> bool {
    handles_path(path)
}

async fn handle_hmr_get(mut req: Request<Incoming>, state: Arc<ServerState>) -> HyperResponse {
    if !is_websocket_upgrade(&req) {
        return status_response(&state.hmr);
    }

    let Some(accept_key) = req
        .headers()
        .get(header::SEC_WEBSOCKET_KEY)
        .map(|key| derive_accept_key(key.as_bytes()))
    else {
        return bad_request("missing websocket key");
    };
    let response = switching_protocols_response(req.version(), &accept_key);
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        return response;
    }

    let on_upgrade = hyper::upgrade::on(&mut req);
    let hmr = Arc::clone(&state.hmr);

    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => run_websocket(upgraded, hmr).await,
            Err(error) => debug!(error = %error, "hmr websocket upgrade failed"),
        }
    });

    response
}

async fn handle_hmr_signal(req: Request<Incoming>, state: Arc<ServerState>) -> HyperResponse {
    let (_, body) = req.into_parts();
    if let Err(error) = Limited::new(body, MAX_HMR_SIGNAL_BODY_BYTES)
        .collect()
        .await
    {
        if error.downcast_ref::<LengthLimitError>().is_some() {
            warn!(
                limit = MAX_HMR_SIGNAL_BODY_BYTES,
                "hmr signal body exceeded limit"
            );
            return payload_too_large();
        }
        warn!(error = %error, "failed to read hmr signal body");
        return bad_request("failed to read body");
    }

    let generation = state.hmr.signal();
    debug!(generation, "hmr signal emitted");

    signal_no_content()
}

async fn run_websocket(upgraded: Upgraded, hmr: Arc<HmrState>) {
    let io = TokioIo::new(upgraded);
    let mut stream = WebSocketStream::from_raw_socket(io, Role::Server, None).await;
    let mut rx = hmr.subscribe();

    hmr.register_client();

    loop {
        tokio::select! {
            recv = rx.recv() => {
                match recv {
                    Ok(generation) => {
                        let payload = websocket_payload(generation);
                        if stream.send(Message::Text(payload.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let payload = websocket_payload(hmr.generation());
                        if stream.send(Message::Text(payload.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Ping(payload))) => {
                        if stream.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(frame))) => {
                        let _ = stream.send(Message::Close(frame)).await;
                        break;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(error)) => {
                        debug!(error = %error, "hmr websocket client errored");
                        break;
                    }
                    None => break,
                }
            }
        }
    }

    hmr.unregister_client();
}

fn build_response(status: StatusCode, body: Bytes) -> HyperResponse {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    response
}

fn switching_protocols_response(version: Version, accept_key: &str) -> HyperResponse {
    let Ok(accept_header) = HeaderValue::from_str(accept_key) else {
        return bad_request("invalid websocket key");
    };
    let mut response = build_response(StatusCode::SWITCHING_PROTOCOLS, Bytes::new());
    *response.version_mut() = version;
    let headers = response.headers_mut();
    headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(header::SEC_WEBSOCKET_ACCEPT, accept_header);
    response
}

fn payload_too_large() -> HyperResponse {
    build_response(
        StatusCode::PAYLOAD_TOO_LARGE,
        Bytes::from_static(b"Payload Too Large"),
    )
}

fn signal_no_content() -> HyperResponse {
    let mut response = build_response(StatusCode::NO_CONTENT, Bytes::new());
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn status_response(hmr: &HmrState) -> HyperResponse {
    let body = format!(
        "{{\"ok\":true,\"event\":\"{HMR_EVENT_NAME}\",\"generation\":{},\"connected_clients\":{},\"websocket\":true}}",
        hmr.generation(),
        hmr.connected_clients(),
    );

    let mut response = build_response(StatusCode::OK, Bytes::from(body));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn websocket_payload(generation: u64) -> String {
    HmrEvent::new(HmrEventKind::TypesUpdate, HMR_PATH, generation).serialize()
}

fn method_not_allowed(allow: &'static str) -> HyperResponse {
    let mut response = build_response(
        StatusCode::METHOD_NOT_ALLOWED,
        Bytes::from_static(b"Method Not Allowed"),
    );
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static(allow));
    response
}

fn bad_request(message: &'static str) -> HyperResponse {
    build_response(
        StatusCode::BAD_REQUEST,
        Bytes::from_static(message.as_bytes()),
    )
}

fn not_found() -> HyperResponse {
    build_response(StatusCode::NOT_FOUND, Bytes::from_static(b"Not Found"))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn read_body(response: HyperResponse) -> Bytes {
        response
            .into_body()
            .collect()
            .await
            .expect("full body is infallible")
            .to_bytes()
    }

    #[tokio::test]
    async fn status_response_returns_json_with_no_store() {
        let hmr = HmrState::default();
        hmr.signal();
        hmr.register_client();

        let response = status_response(&hmr);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/json"))
        );
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL),
            Some(&HeaderValue::from_static("no-store"))
        );

        let body = read_body(response).await;
        let expected = format!(
            "{{\"ok\":true,\"event\":\"{HMR_EVENT_NAME}\",\"generation\":1,\"connected_clients\":1,\"websocket\":true}}"
        );
        assert_eq!(body, Bytes::from(expected));
    }

    #[tokio::test]
    async fn method_not_allowed_sets_status_allow_header_and_body() {
        for allow in ["GET", "POST"] {
            let response = method_not_allowed(allow);
            assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
            assert_eq!(
                response.headers().get(header::ALLOW),
                Some(&HeaderValue::from_static(allow))
            );
            assert_eq!(
                read_body(response).await,
                Bytes::from_static(b"Method Not Allowed")
            );
        }
    }

    #[tokio::test]
    async fn bad_request_returns_400_with_message_body() {
        let response = bad_request("missing websocket key");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            read_body(response).await,
            Bytes::from_static(b"missing websocket key")
        );
    }

    #[tokio::test]
    async fn not_found_returns_404_with_body() {
        let response = not_found();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(read_body(response).await, Bytes::from_static(b"Not Found"));
    }

    #[tokio::test]
    async fn signal_and_payload_limit_responses_preserve_contracts() {
        let no_content = signal_no_content();
        assert_eq!(no_content.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            no_content.headers().get(header::CACHE_CONTROL),
            Some(&HeaderValue::from_static("no-store"))
        );
        assert!(read_body(no_content).await.is_empty());

        let too_large = payload_too_large();
        assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            read_body(too_large).await,
            Bytes::from_static(b"Payload Too Large")
        );
    }

    #[tokio::test]
    async fn switching_protocols_response_handles_valid_and_invalid_accept_keys() {
        let valid_accept = derive_accept_key(b"dGhlIHNhbXBsZSBub25jZQ==");
        let ok = switching_protocols_response(Version::HTTP_11, &valid_accept);
        assert_eq!(ok.status(), StatusCode::SWITCHING_PROTOCOLS);
        assert_eq!(ok.version(), Version::HTTP_11);
        assert_eq!(
            ok.headers().get(header::CONNECTION),
            Some(&HeaderValue::from_static("Upgrade"))
        );
        assert_eq!(
            ok.headers().get(header::UPGRADE),
            Some(&HeaderValue::from_static("websocket"))
        );
        assert_eq!(
            ok.headers().get(header::SEC_WEBSOCKET_ACCEPT),
            Some(&HeaderValue::from_str(&valid_accept).expect("derived key is valid header"))
        );
        assert!(read_body(ok).await.is_empty());

        let invalid = switching_protocols_response(Version::HTTP_11, "bad\r\nheader");
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            read_body(invalid).await,
            Bytes::from_static(b"invalid websocket key")
        );
    }
}
