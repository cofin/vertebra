---
type: Task
id: "ch06:t35"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-http/src/response/{intercepts,ws_upgrade}.rs"
description: "Split request interceptors and WebSocket mount upgrade handling out of vertebra-http/src/response/mod.rs into intercepts.rs and ws_upgrade.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t34"
read_set:
  - "src/rs/vertebra-http/src/response/mod.rs::try_intercept_health"
  - "src/rs/vertebra-http/src/response/mod.rs::handle_ws_upgrade"
files:
  - src/rs/vertebra-http/src/response/mod.rs
  - src/rs/vertebra-http/src/response/intercepts.rs
  - src/rs/vertebra-http/src/response/ws_upgrade.rs
tests:
  - src/rs/vertebra-http/src/response/tests.rs
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::build_response"
    title: "HTTP request interceptors and WebSocket upgrade pipeline"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t35 — Extract vertebra-http/src/response/{intercepts,ws_upgrade}.rs

## Objective & Scope Boundary

Extract fast-path HTTP interceptors into `src/rs/vertebra-http/src/response/intercepts.rs` and WebSocket mount matching/upgrade handling into `src/rs/vertebra-http/src/response/ws_upgrade.rs` from `response/mod.rs`[^http-response]. Keep `response/tests.rs` compiling through `pub(super)` re-exports in `response/mod.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/response/mod.rs::try_intercept_health` — health, pprof, z-pages preflight, discovery, SSE, upgrade, CORS, OpenAPI, static mounts, gRPC validation, not-found/405/www-redirect, and error/health response builders.
- `src/rs/vertebra-http/src/response/mod.rs::handle_ws_upgrade` — `ResolvedWsMount`, `names_private_topic`, `is_blocked_ws_mount_path`, `match_ws_mount`, `payload_to_ws_outgoing`, and `handle_ws_upgrade` (with `ch01` `WsMountConfig` enforcement).

## Contracts & Edge Cases

- `src/rs/vertebra-http/src/response/intercepts.rs`:
  - Own `static_asset_response`, `accepts_spa_fallback`, `is_pprof_request`, `try_intercept_health`, `try_intercept_pprof`, `try_preflight_zpages`, `try_intercept_discovery`, `match_sse_topic`, `handle_sse_subscribe`, `needs_upgrade_interceptor`, `try_intercept_upgrade`, `try_intercept_cors_preflight`, `try_intercept_openapi`, `try_intercept_static_mounts`, `is_grpc_request`, `validate_grpc_timeout`, `handle_not_found_fallback`, `method_not_allowed_response`, `www_redirect_response`, `rejection_response`, `health_response`, `circuit_state_str`, and `error_response`.
- `src/rs/vertebra-http/src/response/ws_upgrade.rs`:
  - Own `ResolvedWsMount`, `names_private_topic`, `is_blocked_ws_mount_path`, `match_ws_mount`, `payload_to_ws_outgoing`, and `handle_ws_upgrade`.
- Declare `mod intercepts; mod ws_upgrade;` in `response/mod.rs` with `use` imports (and `#[cfg(test)] use ...` for private helpers tested directly by `response/tests.rs`).

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `response::tests` | Run `cargo test -p vertebra-http --features tls,http3,compression response::tests` | Every interceptor and WS upgrade test passes |
| Clippy and formatting | Run `rustfmt --edition 2024 --check` on touched files and `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-http/src/response/mod.rs src/rs/vertebra-http/src/response/intercepts.rs src/rs/vertebra-http/src/response/ws_upgrade.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression response::tests -q
```

## Acceptance Criteria

- `response/intercepts.rs` and `response/ws_upgrade.rs` hold their respective domain code cleanly with zero compiler or Clippy warnings.
- All `vertebra-http` response tests pass.
