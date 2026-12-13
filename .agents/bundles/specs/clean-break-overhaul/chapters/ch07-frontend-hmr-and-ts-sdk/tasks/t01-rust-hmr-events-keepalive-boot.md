---
type: Task
id: "ch07:t01"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Parse typed HMR signal payloads in Rust hmr.rs and broadcast structured HmrEvent frames"
description: "Parse the JSON body of POST /__vertebra/hmr/signal into a typed HmrEvent (full-reload, css-update, update, types-update), broadcast that event to every /__vertebra/hmr WebSocket client, and reject malformed payloads with 400."
worksheet_format: full
status: stable
state: in_progress
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/hmr.rs:1-151"
  - "src/rs/vertebra-http/src/hmr.rs:183-255"
  - "src/rs/vertebra-http/src/hmr.rs:308-332"
  - "src/rs/vertebra-http/src/hmr.rs:334-449"
  - "src/rs/vertebra-http/tests/it/hmr.rs:1-138"
  - "src/ts/vertebra-client/src/hmr/index.ts::ServerMessage"
  - "src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient"
  - "src/py/vertebra/build/spa.py:36-49"
files:
  - src/rs/vertebra-http/src/hmr.rs
tests:
  - src/rs/vertebra-http/tests/it/hmr.rs
estimated_loc: 290
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: codex:clean-break-ch07
claimed_at: 2026-12-13T05:43:40Z
commit: null
sources:
  - id: http-hmr
    resource: "repo:src/rs/vertebra-http/src/hmr.rs::HmrState"
    title: "Rust ingress HMR WebSocket and signal handler"
  - id: ts-hmr
    resource: "repo:src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient"
    title: "Browser HMR WebSocket client message contract"
  - id: spa-hmr
    resource: "repo:src/py/vertebra/build/spa.py::export_static_spa"
    title: "Static SPA dev export and its full-reload-only HMR client"
tags:
  - rust
  - hmr
  - websocket
  - http-ingress
---

# Task ch07:t01 — Parse typed HMR signal payloads in Rust hmr.rs and broadcast structured HmrEvent frames

## Objective & Scope Boundary

`handle_hmr_signal` in `src/rs/vertebra-http/src/hmr.rs`[^http-hmr] reads the request body only to enforce the 64 KiB limit and then calls `HmrState::signal()`, which broadcasts a bare `u64` generation. Every WebSocket client therefore receives a `types-update` frame regardless of what the watcher posted. `HotReloadClient`[^ts-hmr] reloads only on `full-reload` and hot-swaps only on `css-update`, and the static SPA dev client reloads only when `type === "full-reload"`[^spa-hmr], so neither reacts to a rebuild.

This task makes the signal endpoint carry the event the watcher sends:

1. Parse the optional JSON body of `POST /__vertebra/hmr/signal` into an event kind (`full-reload`, `css-update`, `update`, `types-update`) plus `path`, `reason`, `version`, and `updates`.
2. Broadcast a structured `HmrEvent` over `broadcast::Sender<HmrEvent>` and serialize it per connection.
3. Return `400 Bad Request` for malformed JSON or an unknown event type without advancing `generation`.

Out of scope: keepalive pings (`ch07:t18`) and the `/__vertebra/hmr-boot.js` endpoint (`ch07:t19`). `src/rs/vertebra-http/src/response.rs` stays untouched; `handle_with_peer_inner` already routes every `hmr::is_hmr_path` request into `hmr::handle` when `state.config.dev_mode` is set.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/hmr.rs:1-151` — imports, path constants, `MAX_HMR_SIGNAL_BODY_BYTES`, `HmrEventKind`, `HmrEvent`, `HmrState`, `handle`, `handles_path`, and `is_hmr_path`.
- `src/rs/vertebra-http/src/hmr.rs:183-255` — `handle_hmr_signal` and `run_websocket`.
- `src/rs/vertebra-http/src/hmr.rs:308-332` — `websocket_payload`, `method_not_allowed`, `bad_request`, and `not_found`.
- `src/rs/vertebra-http/src/hmr.rs:334-449` — the in-file `tests` module and its `read_body` helper.
- `src/rs/vertebra-http/tests/it/hmr.rs:1-138` — `http_client`, `spawn_hmr_server`, and the four existing integration tests.
- `src/ts/vertebra-client/src/hmr/index.ts::ServerMessage` and `::HotReloadClient` — the frame fields `onMessage` reads: `type`, `event`, `updates[].path`, `updates[].timestamp`, `path`, `reason`, `version`, and `generation`.
- `src/py/vertebra/build/spa.py:36-49` — `_HMR_CLIENT`, which reloads only on `type === "full-reload"`.

## Symbol & Signature Contracts

All edits are in `src/rs/vertebra-http/src/hmr.rs`.

1. **Imports**: add `use serde::Deserialize;`. `serde` (with `derive`) and `serde_json` are already dependencies of `vertebra-http`.

2. **`HmrEventKind`**: add the variant `Update` after `TypesUpdate`. `as_str()` returns `"update"` for it; `as_event_str()` needs no new arm because the fallback arm already returns `as_str()`.

3. **`HmrEvent`**:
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
   - `HmrEvent::new(kind: HmrEventKind, path: impl Into<String>, generation: u64) -> Self` keeps its signature and sets `reason: None`, `version: None`, `updates: Vec::new()`.
   - Add `pub fn with_reason(mut self, reason: impl Into<String>) -> Self`, `pub fn with_version(mut self, version: impl Into<String>) -> Self`, and `pub fn with_updates(mut self, updates: Vec<String>) -> Self`.
   - `pub fn serialize(&self) -> String` builds the frame with `serde_json::json!` and returns `.to_string()`. Keys and values:
     - `"type"`: `self.kind.as_str()`
     - `"event"`: `self.kind.as_event_str()`
     - `"path"`: `self.path`
     - `"reason"`: `self.reason.as_deref().unwrap_or(&self.path)`
     - `"version"`: `self.version.clone().unwrap_or_else(|| self.generation.to_string())`
     - `"generation"`: `self.generation`
     - `"updates"`: one `{"path": p, "timestamp": self.generation}` object per entry of `self.updates`, or the single object `{"path": self.path, "timestamp": self.generation}` when `self.updates` is empty
     - `"timestamp"`: `self.generation`

4. **`HmrState`**:
   - Change the field to `tx: broadcast::Sender<HmrEvent>` and create the channel with `broadcast::channel(64)`.
   - `fn subscribe(&self) -> broadcast::Receiver<HmrEvent>`.
   - Add:
     ```rust
     pub fn signal_event(
         &self,
         kind: HmrEventKind,
         path: impl Into<String>,
         reason: Option<String>,
         version: Option<String>,
         updates: Vec<String>,
     ) -> HmrEvent
     ```
     It computes `generation = self.generation.fetch_add(1, Ordering::Relaxed) + 1`, builds the `HmrEvent`, sends a clone on `self.tx` ignoring the send error, and returns the event.
   - `pub fn signal(&self) -> u64` keeps its signature and returns `self.signal_event(HmrEventKind::TypesUpdate, HMR_PATH, None, None, Vec::new()).generation`.

5. **Signal payload parsing** (private items placed above `handle_hmr_signal`):
   ```rust
   #[derive(Debug, Default, Deserialize)]
   struct HmrSignalPayload {
       #[serde(rename = "type")]
       kind: Option<String>,
       event: Option<String>,
       path: Option<String>,
       reason: Option<String>,
       version: Option<String>,
       updates: Option<Vec<String>>,
   }

   #[derive(Debug, PartialEq, Eq)]
   struct HmrSignal {
       kind: HmrEventKind,
       path: String,
       reason: Option<String>,
       version: Option<String>,
       updates: Vec<String>,
   }

   fn parse_signal_payload(body: &[u8]) -> Result<HmrSignal, &'static str>
   ```
   - A body that is empty or ASCII whitespace only returns `HmrSignal { kind: TypesUpdate, path: HMR_PATH.to_owned(), reason: None, version: None, updates: Vec::new() }`.
   - `serde_json::from_slice::<HmrSignalPayload>(body)` failing (invalid UTF-8, malformed JSON, a non-object value, or a field of the wrong type) returns `Err("invalid signal payload")`. Unknown keys are ignored.
   - Empty strings in `path`, `reason`, and `version` are treated as absent (`filter(|s| !s.is_empty())`). `updates` defaults to an empty vector.
   - Kind resolution reads `payload.kind.as_deref().or(payload.event.as_deref())`:
     - `Some("full-reload")` → `FullReload`
     - `Some("css-update")` → `CssUpdate`
     - `Some("update")` → `Update`
     - `Some("types-update" | "vertebra:types-changed")` → `TypesUpdate`
     - `Some(_)` → `Err("unsupported hmr event type")`
     - `None` → `Update` when `updates` is non-empty, else `FullReload` when `reason` or `path` is present, else `TypesUpdate`
   - `path` resolves to the payload `path`, else the first `updates` entry, else the payload `reason`, else `HMR_PATH`.

6. **`handle_hmr_signal`**: keep the `Limited::new(body, MAX_HMR_SIGNAL_BODY_BYTES).collect().await` call and both error branches, and bind the success value with `.to_bytes()`. Call `parse_signal_payload(&bytes)`; on `Err(message)` log `warn!(reason = message, "rejected hmr signal payload")` and return `bad_request(message)`. On success call `state.hmr.signal_event(signal.kind, signal.path, signal.reason, signal.version, signal.updates)`, log `debug!(generation = event.generation, kind = event.kind.as_str(), "hmr signal emitted")`, and return `signal_no_content()`.

7. **`run_websocket`**: in the `rx.recv()` arm, `Ok(event)` sends `Message::Text(event.serialize().into())`. `Err(RecvError::Lagged(_))` sends `HmrEvent::new(HmrEventKind::FullReload, HMR_PATH, hmr.generation()).with_reason("hmr event stream lagged").serialize()`. `Err(RecvError::Closed)` still breaks. The `stream.next()` arm is unchanged.

8. **Delete `websocket_payload`**: `run_websocket` is its only caller.

## Edge Cases & Error Semantics

- An empty `POST /__vertebra/hmr/signal` still produces a frame with `"type":"types-update"`, `"event":"vertebra:types-changed"`, and the new `generation`, so the three existing integration tests pass unchanged.
- A body over `MAX_HMR_SIGNAL_BODY_BYTES` still returns `413 Payload Too Large` and leaves `generation` unchanged.
- Malformed JSON and unknown types return `400` with the parser message as the body, broadcast nothing, and leave `generation` unchanged.
- `{"type":"css-update","path":"src/app.css"}` serializes with `"path":"src/app.css"`, which `HotReloadClient.hotSwapCss` matches against stylesheet `href` values.
- `{"type":"update","updates":["src/a.css","src/b.ts"]}` serializes `updates` as two `{path, timestamp}` objects, the shape `HotReloadClient.onMessage` filters for.
- `{"reason":"src/app.ts"}` with no `type` resolves to `FullReload` with `path` and `reason` both `"src/app.ts"`.
- String fields pass through `serde_json`, so quotes and backslashes in paths are escaped in the frame.
- A receiver that lags behind the 64-event channel gets one `full-reload` frame so the page reloads instead of missing events.

## Public-Seam Test Blueprint

Unit tests in the `tests` module of `src/rs/vertebra-http/src/hmr.rs`:

1. `parse_signal_payload_resolves_kind_path_and_fields` — a table of `(body, expected HmrSignal)` rows asserted with `assert_eq!`:
   - `b""` and `b"  \n"` → `TypesUpdate`, path `HMR_PATH`
   - `{"type":"full-reload","reason":"src/app.ts"}` → `FullReload`, path `src/app.ts`, reason `Some("src/app.ts")`
   - `{"type":"css-update","path":"src/app.css"}` → `CssUpdate`, path `src/app.css`
   - `{"type":"update","updates":["src/a.css","src/b.ts"]}` → `Update`, path `src/a.css`, two updates
   - `{"type":"types-update","version":"abc123"}` → `TypesUpdate`, version `Some("abc123")`
   - `{"event":"vertebra:types-changed"}` → `TypesUpdate`
   - `{"reason":"legacy"}` → `FullReload`
   - `{"updates":["src/a.ts"]}` → `Update`
   - `{"type":"full-reload","reason":""}` → `FullReload`, reason `None`, path `HMR_PATH`
2. `parse_signal_payload_rejects_malformed_and_unknown` — `b"{not json"`, `b"[1,2]"`, `b"\xff"`, and `{"updates":"src/a.ts"}` return `Err("invalid signal payload")`; `{"type":"explode"}` returns `Err("unsupported hmr event type")`.
3. `hmr_event_serialize_emits_client_frame_fields` — parse the output of `serialize()` with `serde_json::from_str::<serde_json::Value>` and assert:
   - `HmrEvent::new(HmrEventKind::CssUpdate, "src/a\"b.css", 7)` yields `type == "css-update"`, `event == "css-update"`, `path == "src/a\"b.css"`, `reason == "src/a\"b.css"`, `version == "7"`, `generation == 7`, `timestamp == 7`, and `updates == [{"path":"src/a\"b.css","timestamp":7}]`.
   - `.with_reason("r").with_version("v9").with_updates(vec!["x.css".into(), "y.ts".into()])` yields `reason == "r"`, `version == "v9"`, and two `updates` objects.
   - `HmrEvent::new(HmrEventKind::TypesUpdate, HMR_PATH, 1)` yields `event == "vertebra:types-changed"`.

Integration tests in `src/rs/vertebra-http/tests/it/hmr.rs`, each using `spawn_hmr_server(true)`, a WebSocket from `connect_async`, and `http_client()`:

4. `test_hmr_signal_full_reload_payload_reaches_websocket` — post `{"type":"full-reload","reason":"src/app.ts"}` with `content-type: application/json`; expect `204`; the next WebSocket frame has `type == "full-reload"`, `event == "full-reload"`, `reason == "src/app.ts"`, and `generation == 1`.
5. `test_hmr_signal_css_update_payload_reaches_websocket` — post `{"type":"css-update","path":"src/app.css"}`; the frame has `type == "css-update"` and `path == "src/app.css"`.
6. `test_hmr_signal_update_payload_lists_changed_paths` — post `{"type":"update","updates":["src/a.css","src/b.ts"]}`; the frame has `type == "update"` and `updates[0].path == "src/a.css"`, `updates[1].path == "src/b.ts"`.
7. `test_hmr_signal_rejects_malformed_and_unknown_payloads` — post `{not json` and then `{"type":"explode"}`; both return `400`; a following `GET /__vertebra/hmr` reports `generation == 0`.

Each WebSocket read uses `timeout(Duration::from_secs(2), websocket.next())` as the existing `test_hmr_websocket_receives_signal_events` does.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http hmr -q
```

## Acceptance Criteria

- `POST /__vertebra/hmr/signal` broadcasts the posted event kind, path, reason, version, and updates to every connected `/__vertebra/hmr` client.
- An empty signal body still emits `types-update` with `event: "vertebra:types-changed"`.
- Malformed JSON and unknown event types return `400` and leave `generation` unchanged.
- `websocket_payload` is deleted and `HmrState` broadcasts `HmrEvent` values.
- `cargo fmt --check`, `cargo clippy -p vertebra-http --all-targets -- -D warnings`, and `cargo test -p vertebra-http hmr` pass.

## Notes & Discoveries

- The workspace `serde_json` dependency enables only `raw_value`, so `json!` objects serialize with keys in sorted order. No test or client depends on key order; every assertion parses the frame first.
- `ServerState::new` builds `hmr` with `HmrState::default()`, so no caller outside `hmr.rs` constructs the broadcast channel.
- `HmrEventKind::Connected` has no sender in `hmr.rs`; it stays because the enum is public.
