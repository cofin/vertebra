---
type: Task
id: "ch07:t18"
chapter_id: ch07-frontend-hmr-and-ts-sdk
title: "Send periodic JSON keepalive pings on Rust /__vertebra/hmr WebSocket connections"
description: "Give HmrState a configurable keepalive interval (20 s default) and make run_websocket emit a JSON ping text frame on every tick so the 45 s ping timer in HotReloadClient never closes an idle dev socket."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch07:t01"
read_set:
  - "src/rs/vertebra-http/src/hmr.rs::HmrState"
  - "src/rs/vertebra-http/src/hmr.rs::run_websocket"
  - "src/rs/vertebra-http/tests/it/hmr.rs::spawn_hmr_server"
  - "src/rs/vertebra-http/src/server.rs::ServerState"
  - "src/rs/vertebra-http/src/server.rs::run_with_listener_state"
  - "src/rs/vertebra-http/tests/it/ws_mount.rs:170-200"
  - "src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient"
files:
  - src/rs/vertebra-http/src/hmr.rs
tests:
  - src/rs/vertebra-http/tests/it/hmr.rs
estimated_loc: 135
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6be10342
sources:
  - id: http-hmr
    resource: "repo:src/rs/vertebra-http/src/hmr.rs::HmrState"
    title: "Rust ingress HMR state and WebSocket loop"
  - id: http-server-state
    resource: "repo:src/rs/vertebra-http/src/server.rs::ServerState"
    title: "Server state with the public hmr field"
  - id: ts-hmr
    resource: "repo:src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient"
    title: "Browser HMR client ping timeout contract"
tags:
  - rust
  - hmr
  - websocket
  - keepalive
---

# Task ch07:t18 — Send periodic JSON keepalive pings on Rust `/__vertebra/hmr` WebSocket connections

## Objective & Scope Boundary

`HotReloadClient`[^ts-hmr] restarts a 45-second timer (`PING_TIMEOUT_MS`) on every text frame and closes the socket when the timer fires. `run_websocket` in `src/rs/vertebra-http/src/hmr.rs`[^http-hmr] sends frames only when a signal arrives, so an idle dev page closes and reconnects every 45 seconds.

This task adds a server keepalive: `HmrState` holds a keepalive interval (20 seconds by default), and `run_websocket` sends the JSON text frame `{"type":"ping","timestamp":<unix_ms>}` on every tick. The interval is configurable so the integration test runs with 50 ms.

Out of scope: signal parsing (`ch07:t01`) and the boot script endpoint (`ch07:t19`). `src/rs/vertebra-http/src/server.rs` stays untouched; the test replaces the public `ServerState::hmr` field[^http-server-state].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/hmr.rs::HmrState` — fields, `Default`, `signal_event`, and `subscribe` as `ch07:t01` leaves them.
- `src/rs/vertebra-http/src/hmr.rs::run_websocket` — the `tokio::select!` loop with the `rx.recv()` and `stream.next()` arms.
- `src/rs/vertebra-http/tests/it/hmr.rs::spawn_hmr_server` — listener, router, dispatcher, and collector setup to mirror.
- `src/rs/vertebra-http/src/server.rs::ServerState` — `pub hmr: Arc<HmrState>` and `ServerState::new(router, dispatcher, config, collector_shards)`.
- `src/rs/vertebra-http/src/server.rs::run_with_listener_state` — the `(listener, state, shutdown)` entry point that accepts a prebuilt `ServerState`.
- `src/rs/vertebra-http/tests/it/ws_mount.rs:170-200` — an existing test that builds `ServerState::new(...)` and runs `server::run_with_listener_state`.
- `src/ts/vertebra-client/src/hmr/index.ts::HotReloadClient` — `resetPingTimer`, `PING_TIMEOUT_MS`, and the `"ping"` branch that answers `{"type":"pong"}`.

## Contracts & Edge Cases

Edits in `src/rs/vertebra-http/src/hmr.rs`:

- Add `use std::time::{Duration, SystemTime, UNIX_EPOCH};`.
- Add `pub const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);` below `HMR_EVENT_NAME`.
- `HmrState` gains the field `keepalive_interval: Duration`.
  - `pub fn with_keepalive_interval(keepalive_interval: Duration) -> Self` builds the state with a fresh `broadcast::channel(64)` and stores `keepalive_interval.max(Duration::from_millis(1))`.
  - `impl Default for HmrState` returns `Self::with_keepalive_interval(DEFAULT_KEEPALIVE_INTERVAL)`.
  - `pub fn keepalive_interval(&self) -> Duration` returns the stored value.
- Add two private helpers:
  ```rust
  fn unix_timestamp_ms() -> u64 {
      SystemTime::now()
          .duration_since(UNIX_EPOCH)
          .map_or(0, |elapsed| elapsed.as_millis() as u64)
  }

  fn ping_payload(timestamp_ms: u64) -> String {
      format!(r#"{{"type":"ping","timestamp":{timestamp_ms}}}"#)
  }
  ```
- `run_websocket`:
  - Before the loop:
    ```rust
    let interval = hmr.keepalive_interval();
    let mut keepalive = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ```
  - Add a third `tokio::select!` arm:
    ```rust
    _ = keepalive.tick() => {
        let payload = ping_payload(unix_timestamp_ms());
        if stream.send(Message::Text(payload.into())).await.is_err() {
            break;
        }
    }
    ```
  - The `stream.next()` arm stays as is: `Some(Ok(_)) => {}` already ignores the client's `{"type":"pong"}` text frame.

Edge cases:

- `interval_at(now + interval, interval)` delays the first tick by one full interval, so a client that connects and then receives a signal sees the signal frame first.
- `Duration::ZERO` clamps to 1 ms because `tokio::time::interval_at` panics on a zero period.
- A failed ping send breaks the loop and `hmr.unregister_client()` still runs.
- Browsers never surface RFC 6455 Ping control frames to `WebSocket.onmessage`, so the keepalive is a text frame.

## Test Matrix

| Case | Location | Expected Outcome |
| --- | --- | --- |
| `ping_payload_is_json_ping_frame` | `tests` module in `hmr.rs` | `serde_json::from_str::<serde_json::Value>(&ping_payload(1_700_000_000_123))` has `type == "ping"` and `timestamp == 1_700_000_000_123` |
| `hmr_state_keepalive_interval_defaults_and_clamps` | `tests` module in `hmr.rs` | `HmrState::default().keepalive_interval() == DEFAULT_KEEPALIVE_INTERVAL`; `with_keepalive_interval(Duration::from_millis(50))` returns 50 ms; `with_keepalive_interval(Duration::ZERO)` returns 1 ms |
| `test_hmr_websocket_receives_keepalive_pings` | `tests/it/hmr.rs` | With a 50 ms interval, an idle client receives a text frame with `type == "ping"` and a non-zero `timestamp` within 500 ms, sends `{"type":"pong"}`, and receives a second `ping` within 500 ms |
| `test_hmr_websocket_receives_signal_events` (existing) | `tests/it/hmr.rs` | With the 20 s default, the first frame after a signal is still the signal event |

Integration helper in `src/rs/vertebra-http/tests/it/hmr.rs`:

```rust
async fn spawn_hmr_server_with_keepalive(
    keepalive: Duration,
) -> (std::net::SocketAddr, oneshot::Sender<()>)
```

It repeats the setup of `spawn_hmr_server(true)` and replaces the `server::run_with_listener(...)` call with:

```rust
let mut state = ServerState::new(router, dispatcher, config, vec![collector_tx]);
state.hmr = Arc::new(HmrState::with_keepalive_interval(keepalive));
tokio::spawn(async move {
    server::run_with_listener_state(listener, state, async move {
        let _ = shutdown_rx.await;
    })
    .await
    .unwrap();
});
```

Add `hmr::HmrState` and `server::ServerState` to the `vertebra_http` import list, `SinkExt` to the `futures_util` import, and `use tokio_tungstenite::tungstenite::Message;`. The test sends the pong with `websocket.send(Message::Text(r#"{"type":"pong"}"#.into())).await.unwrap()` and reads each frame with `timeout(Duration::from_millis(500), websocket.next())`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http hmr -q
```

## Acceptance Criteria

- An idle `/__vertebra/hmr` connection receives `{"type":"ping","timestamp":<unix_ms>}` text frames at `HmrState::keepalive_interval()`, 20 seconds by default.
- The first ping waits one full interval, and a client `{"type":"pong"}` frame keeps the connection open.
- `HmrState::with_keepalive_interval` clamps a zero duration to 1 ms.
- `cargo fmt --check`, `cargo clippy -p vertebra-http --all-targets -- -D warnings`, and `cargo test -p vertebra-http hmr` pass.
