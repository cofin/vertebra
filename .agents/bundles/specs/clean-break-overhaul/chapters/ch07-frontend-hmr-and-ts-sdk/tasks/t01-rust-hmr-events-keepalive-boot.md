---
type: Task
id: "ch07:t01"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Unify Rust hmr.rs typed signal events, periodic keepalive pings, and /__vertebra/hmr-boot.js"
description: "Extend vertebra-http/src/hmr.rs to parse JSON signal payloads into typed HmrEvent broadcasts, send periodic JSON keepalive ping frames on WebSocket connections, and serve CSP-safe external /__vertebra/hmr-boot.js."
worksheet_format: full
status: stable
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/hmr.rs:1-155"
  - "src/rs/vertebra-http/src/hmr.rs:156-335"
  - "src/rs/vertebra-http/src/hmr.rs:336-449"
  - "src/rs/vertebra-http/tests/it/hmr.rs:1-138"
  - "src/ts/vertebra-client/src/hmr/index.ts:12-30"
  - "src/ts/vertebra-client/src/hmr/index.ts:166-225"
files:
  - src/rs/vertebra-http/src/hmr.rs
tests:
  - src/rs/vertebra-http/tests/it/hmr.rs
estimated_loc: 195
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-hmr
    resource: "repo:src/rs/vertebra-http/src/hmr.rs::HmrState"
    title: "Rust ingress HMR WebSocket and signal handler"
  - id: ts-hmr
    resource: "repo:src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient"
    title: "Browser HMR WebSocket client message and ping timeout contract"
tags:
  - rust
  - hmr
  - websocket
  - http-ingress
---

# Task ch07:t01 — Unify Rust hmr.rs typed signal events, periodic keepalive pings, and /__vertebra/hmr-boot.js

## Objective & Scope Boundary

Fix the Rust ingress HMR control plane in `src/rs/vertebra-http/src/hmr.rs`[^http-hmr] so it serves as the single dev HMR endpoint for browser clients (`HotReloadClient`[^ts-hmr] and static SPA dev clients):

1. Parse optional JSON bodies sent to `POST /__vertebra/hmr/signal` and broadcast structured `HmrEvent` payloads preserving event kind (`full-reload`, `css-update`, `update`, `types-update`), `path`, `reason`, `version`, and `updates`.
2. Send periodic JSON text keepalive frames (`{"type":"ping","timestamp":<unix_ms>}`) on active `/__vertebra/hmr` WebSocket connections every 20 seconds by default (configurable for tests) so `HotReloadClient`'s 45-second `PING_TIMEOUT_MS` timer never drops idle dev sockets.
3. Serve `GET|HEAD /__vertebra/hmr-boot.js` directly from `hmr.rs` with CSP-safe external module source importing `initHotReload` from `/__vertebra/client/hmr/index.js` and invoking `initHotReload()` (`Cache-Control: no-store`, exact `Content-Length`, empty body on `HEAD`, `405` with `Allow: GET, HEAD` on other methods).

Do not modify `src/rs/vertebra-http/src/response.rs` because `hmr::is_hmr_path` already routes every matching path in `dev_mode` into `hmr::handle`.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/hmr.rs:1-155` — constants, `HmrEventKind`, `HmrEvent`, `HmrState`, `handle`, and `is_hmr_path`.
- `src/rs/vertebra-http/src/hmr.rs:156-335` — `handle_hmr_get`, `handle_hmr_signal`, `run_websocket`, and HTTP response builders.
- `src/rs/vertebra-http/src/hmr.rs:336-449` — existing unit tests.
- `src/rs/vertebra-http/tests/it/hmr.rs:1-138` — existing HTTP and WebSocket integration tests.
- `src/ts/vertebra-client/src/hmr/index.ts:12-30` and `src/ts/vertebra-client/src/hmr/index.ts:166-225` — expected JSON frame schema and `PING_TIMEOUT_MS = 45_000` behavior.

## Symbol & Signature Contracts

Update `src/rs/vertebra-http/src/hmr.rs`:

1. **Constants**:
   - Keep `pub const HMR_PATH: &str = "/__vertebra/hmr";`, `pub const HMR_SIGNAL_PATH: &str = "/__vertebra/hmr/signal";`, and `pub const HMR_EVENT_NAME: &str = "vertebra:types-changed";`.
   - Add `pub const HMR_BOOT_PATH: &str = "/__vertebra/hmr-boot.js";`.
   - Add `pub const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);`.
   - Add `const HMR_BOOT_SCRIPT: &[u8] = b"import { initHotReload } from \"/__vertebra/client/hmr/index.js\";\ninitHotReload();\n";`.
   - Update `handles_path(path: &str) -> bool` to match `HMR_PATH | HMR_SIGNAL_PATH | HMR_BOOT_PATH`.
   - Update `handle(req, state)` to route `(&Method::GET, HMR_BOOT_PATH) => boot_script_response(false)`, `(&Method::HEAD, HMR_BOOT_PATH) => boot_script_response(true)`, and `(_, HMR_BOOT_PATH) => method_not_allowed("GET, HEAD")`.
2. **`HmrEventKind` and `HmrEvent`**:
   - Add `Update` (`as_str() => "update"`, `as_event_str() => "update"`) to `HmrEventKind` (do not add an unused `Ping` variant).
   - Extend `HmrEvent`:
     ```rust
     #[derive(Debug, Clone, PartialEq, Eq)]
     pub struct HmrEvent {
         pub kind: HmrEventKind,
         pub path: String,
         pub generation: u64,
         pub reason: Option<String>,
         pub version: Option<String>,
         pub updates: Vec<String>,
     }
     ```
   - Keep `HmrEvent::new(kind: HmrEventKind, path: impl Into<String>, generation: u64) -> Self` initializing `reason: None`, `version: None`, `updates: Vec::new()`.
   - Add builder methods `with_reason(mut self, reason: impl Into<String>) -> Self`, `with_version(mut self, version: impl Into<String>) -> Self`, and `with_updates(mut self, updates: Vec<String>) -> Self`.
   - In `HmrEvent::serialize(&self) -> String`:
     - Build valid JSON using `serde_json::json!` (or `serde_json::to_string`) so all string fields escape safely, emitting:
       - `"type"`: `self.kind.as_str()`
       - `"event"`: `self.kind.as_event_str()`
       - `"path"`: `&self.path`
       - `"reason"`: `self.reason.as_deref().unwrap_or(&self.path)`
       - `"version"`: `self.version.as_deref().map(str::to_owned).unwrap_or_else(|| self.generation.to_string())`
       - `"generation"`: `self.generation`
       - `"updates"`: if `self.updates.is_empty()` then `[{"path": self.path, "timestamp": self.generation}]` else one `{"path": p, "timestamp": self.generation}` object per entry in `self.updates`
       - `"timestamp"`: `self.generation`
3. **`HmrState`**:
   - Store `tx: broadcast::Sender<HmrEvent>` (capacity `64`) and `keepalive_interval: Duration`.
   - `Default::default()` sets `keepalive_interval: DEFAULT_KEEPALIVE_INTERVAL`.
   - Add `pub fn with_keepalive_interval(keepalive_interval: Duration) -> Self` (clamping `Duration::ZERO` to `Duration::from_millis(1)`) and `pub fn keepalive_interval(&self) -> Duration`.
   - Keep `pub fn signal(&self) -> u64` calling `self.signal_event(HmrEventKind::TypesUpdate, HMR_PATH, None, None, Vec::new()).generation`.
   - Add `pub fn signal_event(&self, kind: HmrEventKind, path: impl Into<String>, reason: Option<String>, version: Option<String>, updates: Vec<String>) -> HmrEvent` which increments `generation` via `fetch_add(1, Ordering::Relaxed) + 1`, constructs the `HmrEvent`, broadcasts it on `self.tx`, and returns it.
4. **Signal payload parser (`parse_signal_payload`)**:
   - Deserialize optional JSON `HmrSignalPayload { #[serde(rename = "type")] kind: Option<String>, event: Option<String>, path: Option<String>, reason: Option<String>, version: Option<String>, updates: Option<Vec<String>> }`.
   - Empty or whitespace-only bytes -> `(HmrEventKind::TypesUpdate, HMR_PATH.to_owned(), None, None, Vec::new())`.
   - Invalid UTF-8 or malformed JSON -> `Err("invalid signal payload")`.
   - Kind resolution from `kind.as_deref().or(event.as_deref())`:
     - `Some("full-reload")` -> `HmrEventKind::FullReload`
     - `Some("css-update")` -> `HmrEventKind::CssUpdate`
     - `Some("update")` -> `HmrEventKind::Update`
     - `Some("types-update" | "vertebra:types-changed")` -> `HmrEventKind::TypesUpdate`
     - `None` -> if `updates` non-empty then `Update`, else if `reason` or `path` non-empty then `FullReload`, else `TypesUpdate`
     - `Some(_)` -> `Err("unsupported hmr event type")`
   - Path defaults to `payload.path.or_else(|| payload.updates.as_ref().and_then(|u| u.first().cloned())).or_else(|| payload.reason.clone()).unwrap_or_else(|| HMR_PATH.to_owned())`.
5. **WebSocket keepalive loop (`run_websocket`)**:
   - Add private helpers `fn unix_timestamp_ms() -> u64` (`SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)`) and `fn ping_payload(timestamp_ms: u64) -> String` (`format!(r#"{{"type":"ping","timestamp":{timestamp_ms}}}"#)`).
   - Use `let interval = hmr.keepalive_interval(); let mut keepalive = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval); keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);`.
   - In `tokio::select!`:
     - `recv = rx.recv()` -> `Ok(event)` sends `Message::Text(event.serialize().into())`; `Err(RecvError::Lagged(_))` sends `HmrEvent::new(HmrEventKind::FullReload, HMR_PATH, hmr.generation()).with_reason("hmr event stream lagged").serialize()`; `Err(RecvError::Closed)` breaks.
     - `_ = keepalive.tick()` -> sends `Message::Text(ping_payload(unix_timestamp_ms()).into())`, breaking on send error.
     - `incoming = stream.next()` -> keeps existing `Ping -> Pong`, `Close -> echo Close & break`, ignores `Text`/`Pong` (including client `{"type":"pong"}`), breaks on `Err`/`None`.
6. **Boot script response (`boot_script_response`)**:
   - Signature: `fn boot_script_response(head_only: bool) -> HyperResponse`.
   - Returns `200 OK` with `Content-Type: application/javascript; charset=utf-8`, `Cache-Control: no-store`, explicit `Content-Length` equal to `HMR_BOOT_SCRIPT.len()`, and body `Bytes::new()` when `head_only` is `true` else `Bytes::from_static(HMR_BOOT_SCRIPT)`.

## Edge Cases & Error Semantics

- Empty `POST /__vertebra/hmr/signal` keeps emitting `event: "vertebra:types-changed"`, `type: "types-update"`, `generation: N`, preserving compatibility with existing `tests/it/hmr.rs`.
- `POST /__vertebra/hmr/signal` with body exceeding `MAX_HMR_SIGNAL_BODY_BYTES` (64 KiB) still returns `413 Payload Too Large` without advancing `generation`.
- Malformed JSON or unknown `type` on `POST /__vertebra/hmr/signal` returns `400 Bad Request` without advancing `generation` or broadcasting.
- `GET|HEAD /__vertebra/hmr-boot.js` is only active when `state.config.dev_mode` is `true` (returns `404` outside dev mode through normal routing), and aligns identically with `DevMiddleware` (`Allow: GET, HEAD`, `Cache-Control: no-store`, exact `Content-Length` with empty body on `HEAD`).
- `keepalive` uses `interval_at(now + interval, interval)` so connecting clients never receive a premature `ping` before immediate signal delivery.

## Public-Seam Test Blueprint

Add unit tests in `src/rs/vertebra-http/src/hmr.rs` and integration tests in `src/rs/vertebra-http/tests/it/hmr.rs`:

1. `parse_signal_payload` unit tests covering empty body (`TypesUpdate`), `{"type":"full-reload","reason":"src/app.ts"}`, `{"type":"css-update","path":"/static/app.css"}`, `{"type":"update","updates":["/a.css","/b.ts"]}`, `{"reason":"legacy"}` -> `FullReload`, malformed JSON -> `Err`, and unknown type -> `Err`.
2. `boot_script_response` unit test verifying `head_only=false` returns status `200`, `Content-Type: application/javascript; charset=utf-8`, `Cache-Control: no-store`, exact `Content-Length`, and exact `initHotReload()` import from `/__vertebra/client/hmr/index.js`, while `head_only=true` returns status `200`, matching `Content-Length`, `Cache-Control: no-store`, and an empty body.
3. Integration tests in `tests/it/hmr.rs`:
   - `GET /__vertebra/hmr-boot.js` returns `200` with JS MIME and `Cache-Control: no-store` in dev mode, `HEAD /__vertebra/hmr-boot.js` returns `200` with empty body and matching `Content-Length`, `POST` returns `405` (`Allow: GET, HEAD`), and `GET` returns `404` outside dev mode.
   - `POST /__vertebra/hmr/signal` with `{"type":"full-reload","reason":"src/app.ts"}` delivers `{"type":"full-reload","event":"full-reload","reason":"src/app.ts",...}` to connected WebSocket clients.
   - `POST /__vertebra/hmr/signal` with `{"type":"css-update","path":"/app.css"}` delivers `{"type":"css-update","path":"/app.css",...}`.
   - `POST /__vertebra/hmr/signal` with invalid JSON returns `400` and does not advance `generation`.
   - Keepalive ping integration test (using a helper spawning `ServerState` or `run_websocket` with `HmrState::with_keepalive_interval(Duration::from_millis(50))`) verifying a connected idle WebSocket client receives `{"type":"ping","timestamp":...}` within 500 ms and remains connected after sending `{"type":"pong"}`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http hmr -q
```

## Acceptance Criteria

- `POST /__vertebra/hmr/signal` parses JSON event payloads (`full-reload`, `css-update`, `update`, `types-update`) and rejects malformed JSON or unknown types with `400` without bumping `generation`.
- Idle `/__vertebra/hmr` WebSocket connections receive periodic JSON `{"type":"ping","timestamp":...}` keepalive frames at `HmrState::keepalive_interval()` (default 20 s).
- `GET|HEAD /__vertebra/hmr-boot.js` serves the CSP-safe external module invoking `initHotReload()` from `/__vertebra/client/hmr/index.js` (`Cache-Control: no-store`, exact `Content-Length`, empty body on `HEAD`, `Allow: GET, HEAD` on `405`) when `dev_mode` is enabled.
- `cargo fmt --check`, `cargo clippy -p vertebra-http --all-targets -- -D warnings`, and `cargo test -p vertebra-http hmr` pass with zero warnings.

## Notes & Discoveries

- Browser `WebSocket.onmessage` never fires for RFC 6455 protocol Ping frames; `HotReloadClient` resets `PING_TIMEOUT_MS = 45_000` only on JSON `Message::Text` frames and answers `{"type":"ping"}` with `{"type":"pong"}`. Sending JSON text pings from `run_websocket` directly satisfies the browser liveness contract.
