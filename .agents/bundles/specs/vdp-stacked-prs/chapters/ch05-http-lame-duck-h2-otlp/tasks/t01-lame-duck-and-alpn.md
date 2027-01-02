---
type: Task
id: "ch05:t01"
chapter_id: ch05-http-lame-duck-h2-otlp
title: "Add lame-duck readiness drain window and configurable TlsAcceptor ALPN"
description: "Wire ServerConfig.lame_duck_duration (VERTEBRA_LAME_DUCK_DURATION_MS) into server::run_with_listener_state with HealthState::Draining and fast-abort, and expose configurable ALPN protocols on TlsConfig and TlsAcceptor."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - crates/vertebra-http/src/config/mod.rs
  - crates/vertebra-http/src/config/tests.rs
  - crates/vertebra-http/src/health.rs
  - crates/vertebra-http/src/server.rs
  - crates/vertebra-http/src/tls.rs
  - crates/vertebra-http/src/main.rs
  - crates/vertebra-http/tests/it/server.rs
  - crates/vertebra-http/tests/it/tls.rs
files:
  - crates/vertebra-http/src/config/mod.rs
  - crates/vertebra-http/src/server.rs
  - crates/vertebra-http/src/tls.rs
  - crates/vertebra-http/src/main.rs
tests:
  - crates/vertebra-http/src/config/tests.rs
  - crates/vertebra-http/tests/it/server.rs
  - crates/vertebra-http/tests/it/tls.rs
estimated_loc: 260
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "ba1199d22"
last_verified_commit: "ba1199d22"
last_verified_at: "2027-01-02T02:56:00Z"
verification_evidence:
  - "cargo clippy -p vertebra-http --no-default-features --features tls --all-targets -- -D warnings (exit 0)"
  - "cargo test -p vertebra-http --no-default-features --features tls --lib config::tests --quiet (32 passed)"
  - "cargo test -p vertebra-http --no-default-features --features tls --test it -- lame_duck alpn --quiet (4 passed)"
sources:
  - id: ch05-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/chapters/ch05-http-lame-duck-h2-otlp/spec.md
    title: "Chapter 05 specification"
  - id: http-config
    resource: repo:crates/vertebra-http/src/config/mod.rs::ServerConfig
    title: "ServerConfig, TlsConfig, and apply_limits_env"
  - id: http-health
    resource: repo:crates/vertebra-http/src/health.rs::HealthEndpoint
    title: "HealthState and HealthEndpoint probe interceptor"
  - id: http-server
    resource: repo:crates/vertebra-http/src/server.rs::run_with_listener_state
    title: "HTTP server accept loop and graceful drain"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "Rustls TlsAcceptor ALPN configuration"
  - id: http-main
    resource: repo:crates/vertebra-http/src/main.rs::wait_for_shutdown_signal
    title: "Binary shutdown signal handling and worker cancellation"
tags:
  - http
  - tls
  - alpn
  - shutdown
  - rust
---

# Add Lame-Duck Readiness Drain Window and Configurable `TlsAcceptor` ALPN

## Objective & Scope Boundary

Implement the Kubernetes lame-duck pre-drain window and configurable TLS ALPN protocol list in `crates/vertebra-http` per [`spec.md`](../spec.md) (`R07.1`, `R07.2`) [^ch05-spec]. Stay strictly within `config/mod.rs`, `server.rs`, `tls.rs`, `main.rs`, and their tests; do not modify `ResponseBody`, streaming dispatch (`ch05:t02`), or OTLP (`ch05:t03`).

## Bounded Read Manifest

- `crates/vertebra-http/src/config/mod.rs` — `ServerConfig`, `TlsConfig`, `Default`, `apply_limits_env` [^http-config].
- `crates/vertebra-http/src/config/tests.rs` — existing env parsing and `TlsConfig` tests.
- `crates/vertebra-http/src/health.rs` — `HealthState::{Healthy, Draining, ShuttingDown}` and `HealthEndpoint::set_state` [^http-health].
- `crates/vertebra-http/src/server.rs` — `run_with_listener_state`, `run_with_collector_state`, `run_with_listener`, accept loop, and graceful drain [^http-server].
- `crates/vertebra-http/src/tls.rs` — `TlsAcceptor::from_config` ALPN wiring [^http-tls].
- `crates/vertebra-http/src/main.rs` — `wait_for_shutdown_signal` (`main.rs:757`), `server::run_with_collector_state`, and `EmbeddedSupervisor::run` (`main.rs:1470`) [^http-main].
- `crates/vertebra-http/tests/it/server.rs` and `crates/vertebra-http/tests/it/tls.rs` — existing server shutdown and TLS handshake integration tests.

## Contracts & Edge Cases

- **`ServerConfig` & Env Parsing (`config/mod.rs`)**:
  - Add `pub lame_duck_duration: Duration` (default `Duration::ZERO`).
  - In `apply_limits_env`, parse `VERTEBRA_LAME_DUCK_DURATION_MS` (`u64` milliseconds); non-numeric or negative values are ignored (retaining default `0`), matching `VERTEBRA_DRAIN_TIMEOUT_MS`.
- **Lame-Duck Accept Loop & Fast-Abort (`server.rs`, `main.rs`)**:
  - Preserve existing signatures of `run_with_listener`, `run_with_collector_state`, and `run_with_listener_state` by forwarding to `run_with_listener_state_and_abort(listener, state, shutdown, std::future::pending())`.
  - Add `pub async fn run_with_listener_state_and_abort<S, F>(listener: TcpListener, state: ServerState, shutdown: S, fast_abort: F)` and `pub async fn run_with_collector_state_and_abort<S, F>(state: ServerState, shutdown: S, fast_abort: F)`.
  - On first `shutdown` completion:
    1. Call `state.health_endpoint.set_state(HealthState::Draining)`.
    2. If `!config.lame_duck_duration.is_zero()`, arm a `tokio::time::sleep(config.lame_duck_duration)` timer and stay inside the accept loop handling new probes/requests and connection completions until either the timer elapses or `fast_abort` resolves.
    3. Exit the accept loop, call `state.health_endpoint.set_state(HealthState::ShuttingDown)`, drop `listener`, and run the existing `drain_timeout` graceful drain.
  - Handle edge cases: `lame_duck_duration == Duration::ZERO` skips the sleep completely; `fast_abort` firing before or during lame-duck breaks out immediately (including while waiting for a `max_connections` semaphore permit or accept error backoff); repeated shutdown trigger during lame-duck does not re-arm the sleep.
  - In `main.rs`, reconcile `main.rs:757` by keeping repeated `SIGTERM` ignored per process-group safety: split shutdown signaling into a paired helper returning `(graceful_shutdown, fast_abort)` where first `SIGTERM` fires `graceful_shutdown` (subsequent `SIGTERM`s stay ignored), `SIGINT` (whether first signal or received during a `SIGTERM`-initiated lame-duck) fires `graceful_shutdown` and `fast_abort` while a second `SIGINT` retains immediate cleanup + exit `130`, and `server_shutdown_token.cancelled()` (worker failure) fires both `graceful_shutdown` and `fast_abort` so dead worker pools never linger in lame-duck. Keep `main.rs:1470` (`EmbeddedSupervisor::run(wait_for_shutdown_signal())`) wired cleanly in the shutdown-helper refactor (preserving `wait_for_shutdown_signal` or updating `EmbeddedSupervisor::run` to consume the refactored graceful-shutdown future).
- **Configurable `TlsAcceptor` ALPN & Acceptor Injection (`config/mod.rs`, `tls.rs`, `server.rs`)**:
  - Add `pub alpn_protocols: Option<Vec<Vec<u8>>>` (default `None`) to `TlsConfig` and `pub fn with_alpn_protocols(mut self, protocols: Vec<Vec<u8>>) -> Self`.
  - Add `TlsAcceptor::from_config_with_alpn(cfg: &TlsConfig, alpn_protocols: Vec<Vec<u8>>) -> Result<Self, BoxError>`.
  - `TlsAcceptor::from_config(cfg)` delegates to `from_config_with_alpn(cfg, cfg.alpn_protocols.clone().unwrap_or_else(|| vec![b"h2".to_vec(), b"http/1.1".to_vec()]))`.
  - Add `#[cfg(feature = "tls")] pub tls_acceptor: Option<TlsAcceptor>` (initialized `None` in `ServerState::new`) and `#[cfg(feature = "tls")] pub fn with_tls_acceptor(mut self, acceptor: TlsAcceptor) -> Self` to `ServerState`; `run_with_listener_state_and_abort` uses `state.tls_acceptor` when pre-supplied and otherwise builds `TlsAcceptor::from_config` from `ServerConfig.tls` (honoring `alpn_protocols`).
  - Update the two non-default `TlsConfig { ... }` struct literals at `crates/vertebra-http/src/config/mod.rs:406` (`apply_tls_env`) and `crates/vertebra-http/tests/it/tls.rs:289` (`handshake_with_profile`), and verify all other literals in `config/tests.rs` and `tests/it/http3_quic.rs` compile cleanly.

## Test Matrix

| Case | Location | Assertion |
| --- | --- | --- |
| `VERTEBRA_LAME_DUCK_DURATION_MS` parsing (`"2500"`, `"0"`, invalid, unset) | `crates/vertebra-http/src/config/tests.rs` | `lame_duck_duration` equals `2500ms`, `0ms`, `0ms`, `0ms` |
| Lame-duck readiness vs liveness and in-flight completion | `crates/vertebra-http/tests/it/server.rs` | After `shutdown` fires, `/readyz` returns `503 {"status":"draining"}`, `/healthz` returns `200 {"status":"draining"}`, routed request succeeds, and server shuts down after `lame_duck_duration` |
| Fast-abort skips remaining lame-duck window | `crates/vertebra-http/tests/it/server.rs` | With `lame_duck_duration = 30s`, firing `fast_abort` completes shutdown in `< 1s` |
| Zero lame-duck preserves immediate listener drop | `crates/vertebra-http/tests/it/server.rs` | With `lame_duck_duration = 0`, shutdown transitions to `ShuttingDown` and closes listener immediately |
| `TlsAcceptor` default ALPN (`h2`/`http/1.1`), empty ALPN (`vec![]`), `h2`-only ALPN via `ServerState::with_tls_acceptor`, and `postgresql` ALPN | `crates/vertebra-http/tests/it/tls.rs` | Client TLS handshakes observe negotiated ALPN `Some(b"h2")`, `None`, `Some(b"h2")`, and `Some(b"postgresql")` respectively |

## Verification

```bash
cargo test -p vertebra-http --no-default-features --features tls config::tests && cargo test -p vertebra-http --no-default-features --features tls --test it -- lame_duck alpn
```

## Acceptance Criteria

- `ServerConfig.lame_duck_duration` defaults to `Duration::ZERO` and parses `VERTEBRA_LAME_DUCK_DURATION_MS`.
- `run_with_listener_state` sets `HealthState::Draining` during lame-duck, serves `/readyz` (`503`) and `/healthz` (`200`) plus in-flight requests until the timer expires or `fast_abort` resolves, then sets `HealthState::ShuttingDown` and drains.
- `main.rs` keeps repeated `SIGTERM` ignored per process-group safety (`main.rs:757`), fast-aborts lame-duck on `SIGINT` or worker crash, and preserves `EmbeddedSupervisor::run` at `main.rs:1470`.
- `TlsAcceptor` defaults to HTTP ALPN (`h2`, `http/1.1`) and honors empty or custom (for example `h2` or `postgresql`) ALPN via `TlsConfig.alpn_protocols`, `TlsAcceptor::from_config_with_alpn`, and `ServerState::with_tls_acceptor`.
- All existing `vertebra-http` config, server, and TLS tests pass with zero clippy warnings.

[^ch05-spec]: `.agents/bundles/specs/vdp-stacked-prs/chapters/ch05-http-lame-duck-h2-otlp/spec.md` — Chapter 05 specification.
[^http-config]: `crates/vertebra-http/src/config/mod.rs::ServerConfig` — `ServerConfig`, `TlsConfig`, and `apply_limits_env`.
[^http-health]: `crates/vertebra-http/src/health.rs::HealthEndpoint` — `HealthState` and `HealthEndpoint` probe interceptor.
[^http-server]: `crates/vertebra-http/src/server.rs::run_with_listener_state` — HTTP server accept loop and graceful drain.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — Rustls `TlsAcceptor` ALPN configuration.
[^http-main]: `crates/vertebra-http/src/main.rs::wait_for_shutdown_signal` — Binary shutdown signal handling and worker cancellation.
