//! Lightweight HMR control plane for local development.
//!
//! `GET /__vertebra/hmr` upgrades to a WebSocket when the client asks for one.
//! Plain `GET` requests return JSON status so the signal path remains debuggable
//! even without a browser WebSocket client.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::header::{self, HeaderValue};
use http::{Method, Request, Response, StatusCode, Version};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{OnceCell, broadcast};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Utf8Bytes;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Message, Role};
use tracing::{debug, warn};

use crate::assets::{AssetManager, StaticAssetServeConfig};
use crate::server::ServerState;
use crate::ws_mount::{
    WebSocketHandshakeDecision, build_h2_handshake_response, is_h2_websocket_connect_parts,
    is_websocket_upgrade,
};

type HyperResponse = Response<Full<Bytes>>;

pub const HMR_PATH: &str = "/__vertebra/hmr";
pub const HMR_SIGNAL_PATH: &str = "/__vertebra/hmr/signal";
pub const HMR_BOOT_PATH: &str = "/__vertebra/hmr-boot.js";
const HMR_CLIENT_PREFIX: &str = "/__vertebra/client/";
const HMR_BOOT_SCRIPT: &[u8] =
    b"import { initHotReload } from \"/__vertebra/client/hmr/index.js\";\ninitHotReload();\n";
pub const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);
pub const HMR_EVENT_NAME: &str = "vertebra:types-changed";
const MAX_HMR_SIGNAL_BODY_BYTES: usize = 64 * 1024;

/// HMR event kind emitted over the HMR WebSocket channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HmrEventKind {
    Connected,
    CssUpdate,
    FullReload,
    TypesUpdate,
    Update,
}

impl HmrEventKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::CssUpdate => "css-update",
            Self::FullReload => "full-reload",
            Self::TypesUpdate => "types-update",
            Self::Update => "update",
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
    pub reason: Option<String>,
    pub version: Option<String>,
    pub updates: Vec<String>,
}

impl HmrEvent {
    pub fn new(kind: HmrEventKind, path: impl Into<String>, generation: u64) -> Self {
        Self {
            kind,
            path: path.into(),
            generation,
            reason: None,
            version: None,
            updates: Vec::new(),
        }
    }

    pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    pub fn with_updates(mut self, updates: Vec<String>) -> Self {
        self.updates = updates;
        self
    }

    pub fn serialize(&self) -> String {
        let paths = if self.updates.is_empty() {
            std::slice::from_ref(&self.path)
        } else {
            self.updates.as_slice()
        };
        let updates: Vec<_> = paths
            .iter()
            .map(|path| json!({"path": path, "timestamp": self.generation}))
            .collect();
        let version_owned;
        let version = match self.version.as_deref() {
            Some(v) => v,
            None => {
                version_owned = self.generation.to_string();
                version_owned.as_str()
            }
        };
        json!({
            "type": self.kind.as_str(),
            "event": self.kind.as_event_str(),
            "path": self.path,
            "reason": self.reason.as_ref().unwrap_or(&self.path),
            "version": version,
            "generation": self.generation,
            "updates": updates,
            "timestamp": self.generation,
        })
        .to_string()
    }
}

struct BroadcastHmrEvent {
    #[cfg(test)]
    generation: u64,
    #[cfg(test)]
    kind: HmrEventKind,
    payload: Utf8Bytes,
}

/// Shared HMR state used by both the signal endpoint and WebSocket clients.
pub struct HmrState {
    generation: Mutex<u64>,
    tx: broadcast::Sender<Arc<BroadcastHmrEvent>>,
    keepalive_interval: Duration,
    client: Option<Box<ClientAssets>>,
}

impl Default for HmrState {
    fn default() -> Self {
        Self::with_keepalive_interval(DEFAULT_KEEPALIVE_INTERVAL)
    }
}

impl HmrState {
    pub fn with_keepalive_interval(keepalive_interval: Duration) -> Self {
        let (tx, _) = broadcast::channel(64);
        Self {
            generation: Mutex::new(0),
            tx,
            keepalive_interval: keepalive_interval.max(Duration::from_millis(1)),
            client: None,
        }
        .with_client_dir(std::env::var("VERTEBRA_DEV_CLIENT_DIR").ok())
    }

    /// Configure the directory containing the wheel's JavaScript bundle.
    pub fn with_client_dir(mut self, root: Option<String>) -> Self {
        self.client = root.filter(|root| !root.is_empty()).map(|root| {
            Box::new(ClientAssets {
                root,
                manager: OnceCell::new(),
            })
        });
        self
    }

    pub fn keepalive_interval(&self) -> Duration {
        self.keepalive_interval
    }

    pub fn signal_event(
        &self,
        kind: HmrEventKind,
        path: impl Into<String>,
        reason: Option<String>,
        version: Option<String>,
        updates: Vec<String>,
    ) -> HmrEvent {
        let path = path.into();
        // Concurrent watcher requests must publish in generation order.
        let mut generation = self
            .generation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *generation += 1;
        let event = HmrEvent {
            kind,
            path,
            generation: *generation,
            reason,
            version,
            updates,
        };
        if self.tx.receiver_count() > 0 {
            let payload: Utf8Bytes = event.serialize().into();
            let _ = self.tx.send(Arc::new(BroadcastHmrEvent {
                #[cfg(test)]
                generation: event.generation,
                #[cfg(test)]
                kind: event.kind,
                payload,
            }));
        }
        event
    }

    pub fn signal(&self) -> u64 {
        self.signal_event(HmrEventKind::TypesUpdate, HMR_PATH, None, None, Vec::new())
            .generation
    }

    pub fn generation(&self) -> u64 {
        *self
            .generation
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub fn connected_clients(&self) -> usize {
        self.tx.receiver_count()
    }

    fn subscribe(&self) -> broadcast::Receiver<Arc<BroadcastHmrEvent>> {
        self.tx.subscribe()
    }

    async fn next_event(
        &self,
        rx: &mut broadcast::Receiver<Arc<BroadcastHmrEvent>>,
    ) -> Option<Arc<BroadcastHmrEvent>> {
        match rx.recv().await {
            Ok(event) => Some(event),
            Err(broadcast::error::RecvError::Closed) => None,
            Err(broadcast::error::RecvError::Lagged(_)) => {
                // Skip the obsolete backlog and resume after the reload generation.
                let generation = self
                    .generation
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *rx = rx.resubscribe();
                let event = HmrEvent::new(HmrEventKind::FullReload, HMR_PATH, *generation)
                    .with_reason("hmr event stream lagged");
                Some(Arc::new(BroadcastHmrEvent {
                    #[cfg(test)]
                    generation: event.generation,
                    #[cfg(test)]
                    kind: event.kind,
                    payload: event.serialize().into(),
                }))
            }
        }
    }

    pub(crate) fn handles_path(&self, path: &str) -> bool {
        is_hmr_path(path)
            || (self.client.is_some()
                && path.starts_with(HMR_CLIENT_PREFIX)
                && path.ends_with(".js"))
    }
}

struct ClientAssets {
    root: String,
    manager: OnceCell<AssetManager>,
}

impl ClientAssets {
    async fn serve(&self, path: &str, head_only: bool) -> Option<HyperResponse> {
        let relative = path.strip_prefix(HMR_CLIENT_PREFIX)?;
        if !relative.ends_with(".js")
            || relative.split('/').any(|segment| {
                segment.is_empty()
                    || segment.starts_with('.')
                    || !segment.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'@')
                    })
            })
        {
            return None;
        }
        let manager = self
            .manager
            .get_or_try_init(|| {
                let root = self.root.clone();
                tokio::task::spawn_blocking(move || {
                    AssetManager::with_config(
                        Some(&root),
                        None,
                        StaticAssetServeConfig {
                            precompressed: false,
                            etag: false,
                            range_requests: false,
                            spa_fallback: false,
                            ..StaticAssetServeConfig::default()
                        },
                    )
                })
            })
            .await
            .ok()?;
        let mut response = manager
            .serve_static_representation(relative, &http::HeaderMap::new(), false, true, head_only)
            .await?
            .into_full()
            .await?;
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        Some(response)
    }
}

pub async fn handle(req: Request<Incoming>, state: Arc<ServerState>) -> HyperResponse {
    let is_h2_ws =
        is_h2_websocket_connect_parts(req.method(), req.version(), req.headers(), req.extensions());
    let raw_path = req.uri().path().to_owned();
    let path = vertebra_core::router::collapse_repeated_slashes(&raw_path).into_owned();
    match (req.method(), path.as_str()) {
        (&Method::GET, HMR_PATH) => handle_hmr_get(req, false, state).await,
        (&Method::CONNECT, HMR_PATH) if is_h2_ws => handle_hmr_get(req, true, state).await,
        (&Method::POST, HMR_SIGNAL_PATH) => handle_hmr_signal(req, state).await,
        (_, HMR_PATH) => method_not_allowed("GET"),
        (_, HMR_SIGNAL_PATH) => method_not_allowed("POST"),
        (&Method::GET | &Method::HEAD, HMR_BOOT_PATH) => {
            boot_script_response(req.method() == Method::HEAD)
        }
        (_, HMR_BOOT_PATH) => method_not_allowed("GET, HEAD"),
        (method, path)
            if let Some(client) = &state.hmr.client
                && path.starts_with(HMR_CLIENT_PREFIX) =>
        {
            if !matches!(*method, Method::GET | Method::HEAD) {
                return method_not_allowed("GET, HEAD");
            }
            client
                .serve(&raw_path, method == Method::HEAD)
                .await
                .unwrap_or_else(not_found)
        }
        _ => not_found(),
    }
}

pub fn is_hmr_path(path: &str) -> bool {
    matches!(path, HMR_PATH | HMR_SIGNAL_PATH | HMR_BOOT_PATH)
}

async fn handle_hmr_get(
    mut req: Request<Incoming>,
    is_h2_connect: bool,
    state: Arc<ServerState>,
) -> HyperResponse {
    if !is_h2_connect && !is_websocket_upgrade(&req) {
        return status_response(&state.hmr);
    }

    let response = if is_h2_connect {
        build_h2_handshake_response(WebSocketHandshakeDecision::Accept {
            subprotocol: None,
            headers: Vec::new(),
        })
    } else {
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
        response
    };

    let on_upgrade = hyper::upgrade::on(&mut req);
    let hmr = Arc::clone(&state.hmr);
    // Subscribe before sending the upgrade response so the first signal cannot be missed.
    let rx = hmr.subscribe();

    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => run_websocket(upgraded, hmr, rx).await,
            Err(error) => debug!(error = %error, "hmr websocket upgrade failed"),
        }
    });

    response
}

#[derive(Default, Deserialize)]
struct HmrSignalPayload {
    #[serde(rename = "type")]
    kind: Option<String>,
    event: Option<String>,
    path: Option<String>,
    reason: Option<String>,
    version: Option<String>,
    #[serde(default)]
    updates: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct HmrSignal {
    kind: HmrEventKind,
    path: String,
    reason: Option<String>,
    version: Option<String>,
    updates: Vec<String>,
}

fn parse_signal_payload(body: &[u8]) -> Result<HmrSignal, &'static str> {
    // Serde also accepts positional arrays for structs. Signals are named JSON objects.
    let payload: HmrSignalPayload = match body.trim_ascii_start().first() {
        None => HmrSignalPayload::default(),
        Some(b'{') => serde_json::from_slice(body).map_err(|_| "invalid signal payload")?,
        _ => return Err("invalid signal payload"),
    };
    let path = payload.path.filter(|s| !s.is_empty());
    let reason = payload.reason.filter(|s| !s.is_empty());
    let kind = match payload.kind.as_deref().or(payload.event.as_deref()) {
        Some("full-reload") => HmrEventKind::FullReload,
        Some("css-update") => HmrEventKind::CssUpdate,
        Some("update") => HmrEventKind::Update,
        Some("types-update" | HMR_EVENT_NAME) => HmrEventKind::TypesUpdate,
        Some(_) => return Err("unsupported hmr event type"),
        None if !payload.updates.is_empty() => HmrEventKind::Update,
        None if reason.is_some() || path.is_some() => HmrEventKind::FullReload,
        None => HmrEventKind::TypesUpdate,
    };
    Ok(HmrSignal {
        kind,
        path: path
            .or_else(|| payload.updates.first().cloned())
            .or_else(|| reason.clone())
            .unwrap_or_else(|| HMR_PATH.to_owned()),
        reason,
        version: payload.version.filter(|s| !s.is_empty()),
        updates: payload.updates,
    })
}

async fn handle_hmr_signal(req: Request<Incoming>, state: Arc<ServerState>) -> HyperResponse {
    let bytes = match Limited::new(req.into_body(), MAX_HMR_SIGNAL_BODY_BYTES)
        .collect()
        .await
    {
        Ok(body) => body.to_bytes(),
        Err(error) if error.downcast_ref::<LengthLimitError>().is_some() => {
            warn!(
                limit = MAX_HMR_SIGNAL_BODY_BYTES,
                "hmr signal body exceeded limit"
            );
            return payload_too_large();
        }
        Err(error) => {
            warn!(error = %error, "failed to read hmr signal body");
            return bad_request("failed to read body");
        }
    };
    let signal = match parse_signal_payload(&bytes) {
        Ok(signal) => signal,
        Err(message) => {
            warn!(reason = message, "rejected hmr signal payload");
            return bad_request(message);
        }
    };
    let event = state.hmr.signal_event(
        signal.kind,
        signal.path,
        signal.reason,
        signal.version,
        signal.updates,
    );
    debug!(
        generation = event.generation,
        kind = event.kind.as_str(),
        "hmr signal emitted"
    );
    signal_no_content()
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn ping_payload(timestamp_ms: u64) -> String {
    format!(r#"{{"type":"ping","timestamp":{timestamp_ms}}}"#)
}

async fn run_websocket(
    upgraded: Upgraded,
    hmr: Arc<HmrState>,
    mut rx: broadcast::Receiver<Arc<BroadcastHmrEvent>>,
) {
    let io = TokioIo::new(upgraded);
    let mut stream = WebSocketStream::from_raw_socket(io, Role::Server, None).await;
    let interval = hmr.keepalive_interval();
    let mut keepalive = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let message = tokio::select! {
            event = hmr.next_event(&mut rx) => match event {
                Some(event) => Message::Text(event.payload.clone()),
                None => break,
            },
            _ = keepalive.tick() => Message::Text(ping_payload(unix_timestamp_ms()).into()),
            incoming = stream.next() => match incoming {
                Some(Ok(Message::Ping(payload))) => Message::Pong(payload),
                Some(Ok(Message::Close(frame))) => {
                    let _ = stream.send(Message::Close(frame)).await;
                    break;
                }
                Some(Ok(_)) => continue,
                Some(Err(error)) => {
                    debug!(error = %error, "hmr websocket client errored");
                    break;
                }
                None => break,
            }
        };
        if stream.send(message).await.is_err() {
            break;
        }
    }
}

fn boot_script_response(head_only: bool) -> HyperResponse {
    let body = if head_only {
        Bytes::new()
    } else {
        Bytes::from_static(HMR_BOOT_SCRIPT)
    };
    let mut response = build_response(StatusCode::OK, body);
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript; charset=utf-8"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from(HMR_BOOT_SCRIPT.len()),
    );
    response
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

    #[test]
    fn parse_signal_payload_resolves_kind_path_and_fields() {
        use HmrEventKind::*;
        for (input, kind, path) in [
            ("", TypesUpdate, HMR_PATH),
            ("  \n", TypesUpdate, HMR_PATH),
            (
                r#"{"event":"vertebra:types-changed"}"#,
                TypesUpdate,
                HMR_PATH,
            ),
            (r#"{"reason":"legacy"}"#, FullReload, "legacy"),
            (r#"{"path":"file.ts"}"#, FullReload, "file.ts"),
            (
                r#"{"type":"css-update","path":"app.css"}"#,
                CssUpdate,
                "app.css",
            ),
            (r#"{"updates":["file.ts","file.css"]}"#, Update, "file.ts"),
            (
                r#"{"type":"full-reload","reason":""}"#,
                FullReload,
                HMR_PATH,
            ),
            (
                r#"{"type":"update","path":"first","updates":["second"],"reason":"third"}"#,
                Update,
                "first",
            ),
        ] {
            let signal = parse_signal_payload(input.as_bytes()).unwrap();
            assert_eq!((signal.kind, signal.path.as_str()), (kind, path), "{input}");
        }
        let signal =
            parse_signal_payload(br#"{"version":"","reason":"","path":"","extra":true}"#).unwrap();
        assert_eq!(signal, parse_signal_payload(b"").unwrap());
    }

    #[test]
    fn parse_signal_payload_rejects_malformed_and_unknown() {
        for input in [
            b"{bad".as_slice(),
            b"\xff",
            b"[]",
            br#"["full-reload"]"#,
            br#"{"updates":"x"}"#,
            br#"{"updates":[1]}"#,
            br#"{"type":false}"#,
        ] {
            assert_eq!(parse_signal_payload(input), Err("invalid signal payload"));
        }
        assert_eq!(
            parse_signal_payload(br#"{"type":"explode"}"#),
            Err("unsupported hmr event type")
        );
    }

    #[test]
    fn hmr_event_serialize_emits_client_frame_fields() {
        let path = r#"src/a"b\c.css"#;
        let event = HmrEvent::new(HmrEventKind::CssUpdate, path, 7);
        let frame: serde_json::Value = serde_json::from_str(&event.serialize()).unwrap();
        assert_eq!(
            frame,
            json!({
                "type": "css-update", "event": "css-update", "path": path, "reason": path,
                "generation": 7, "timestamp": 7, "version": "7", "updates": [{"path": path, "timestamp": 7}]
            })
        );
        let event = event
            .with_reason("r")
            .with_version("v9")
            .with_updates(vec!["x.css".into(), "y.ts".into()]);
        let frame: serde_json::Value = serde_json::from_str(&event.serialize()).unwrap();
        assert_eq!(frame["version"], "v9");
        assert_eq!(frame["reason"], "r");
        assert_eq!(
            frame["updates"],
            json!([{"path": "x.css", "timestamp": 7}, {"path": "y.ts", "timestamp": 7}])
        );
    }

    #[test]
    fn concurrent_signals_publish_in_generation_order() {
        let state = HmrState::default();
        let mut rx = state.subscribe();
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    barrier.wait();
                    for _ in 0..16 {
                        state.signal();
                    }
                });
            }
        });
        for generation in 1..=64 {
            assert_eq!(rx.try_recv().unwrap().generation, generation);
        }
        drop(rx);
        assert_eq!(state.connected_clients(), 0);
    }

    #[tokio::test]
    async fn lagged_clients_reload_once_then_receive_new_events() {
        let state = HmrState::default();
        let mut rx = state.subscribe();
        for _ in 0..65 {
            state.signal();
        }
        let reload = state.next_event(&mut rx).await.unwrap();
        assert_eq!(reload.kind, HmrEventKind::FullReload);
        assert_eq!(reload.generation, 65);
        assert!(rx.is_empty());
        state.signal();
        assert_eq!(rx.try_recv().unwrap().generation, 66);
    }

    #[test]
    fn hmr_keepalive_defaults_and_clamps() {
        assert_eq!(
            HmrState::default().keepalive_interval(),
            Duration::from_secs(20)
        );
        assert_eq!(
            HmrState::with_keepalive_interval(Duration::ZERO).keepalive_interval(),
            Duration::from_millis(1)
        );
        let ping: serde_json::Value =
            serde_json::from_str(&ping_payload(1_700_000_000_123)).unwrap();
        assert_eq!(
            ping,
            json!({"type":"ping","timestamp":1_700_000_000_123u64})
        );
    }

    #[tokio::test]
    async fn boot_script_response_head_keeps_length_with_empty_body() {
        let get = boot_script_response(false);
        let head = boot_script_response(true);
        assert_eq!(get.status(), StatusCode::OK);
        assert_eq!(get.headers(), head.headers());
        assert_eq!(
            get.headers()[header::CONTENT_LENGTH],
            HMR_BOOT_SCRIPT.len().to_string()
        );
        assert_eq!(read_body(get).await, HMR_BOOT_SCRIPT);
        assert!(read_body(head).await.is_empty());
    }

    #[test]
    fn hmr_client_routes_require_an_explicit_directory() {
        let state = HmrState::default().with_client_dir(None);
        assert!(!state.handles_path("/__vertebra/client/hmr/index.js"));
        assert!(state.handles_path(HMR_BOOT_PATH));
    }

    #[tokio::test]
    async fn status_response_returns_json_with_no_store() {
        let hmr = HmrState::default();
        hmr.signal();
        let _client = hmr.subscribe();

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
        for allow in ["GET", "POST", "GET, HEAD"] {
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
