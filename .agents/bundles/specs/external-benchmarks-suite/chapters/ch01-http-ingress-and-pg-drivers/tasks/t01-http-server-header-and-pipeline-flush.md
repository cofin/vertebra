---
type: Task
id: "ch01:t01"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Add opt-in Server header and HTTP/1.1 pipeline_flush to vertebra-http"
description: "Expose opt-in VERTEBRA_SERVER_HEADER and VERTEBRA_H1_PIPELINE_FLUSH on ServerConfig, inject Server once in dispatch_request across HTTP/1.1/2/3, wire pipeline_flush in serve_plain, and add Rust unit tests."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/config/mod.rs:30-250"
  - "src/rs/vertebra-http/src/config/mod.rs:455-510"
  - "src/rs/vertebra-http/src/config/tests.rs:1-60"
  - "src/rs/vertebra-http/src/server.rs:260-325"
  - "src/rs/vertebra-http/src/server.rs:960-1045"
  - "src/rs/vertebra-http/src/response/mod.rs:195-235"
files:
  - src/rs/vertebra-http/src/config/mod.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/response/mod.rs
tests:
  - src/rs/vertebra-http/src/config/tests.rs
estimated_loc: 80
plan_revision: 4
plan_commit: 5a018240
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: ch01-spec
    resource: "repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md"
    title: "Chapter 01 concrete contracts"
  - id: http-config
    resource: "repo:src/rs/vertebra-http/src/config/mod.rs::ServerConfig"
    title: "ServerConfig struct and from_env parser"
  - id: http-dispatch
    resource: "repo:src/rs/vertebra-http/src/response/mod.rs::dispatch_request"
    title: "Unified request dispatch path"
tags:
  - rust
  - http-ingress
  - benchmarks
---

# `ch01:t01` — Add opt-in Server header and HTTP/1.1 pipeline_flush to vertebra-http

## Objective & Scope Boundary

Add opt-in `server_header` and `h1_pipeline_flush` controls on `ServerConfig`[^http-config], wire `apply_server_header` inside `dispatch_request`[^http-dispatch] so HTTP/1.1, HTTP/2, HTTP/3, static mounts, and error responses share one injection point, and pass `h1_pipeline_flush` into `serve_plain` per `ch01` spec[^ch01-spec].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/config/mod.rs` — `ServerConfig`, `Default`, `from_env`, and env helpers.
- `src/rs/vertebra-http/src/server.rs` — `ServerState::new`, `configure_auto_builder`, `serve_plain`.
- `src/rs/vertebra-http/src/response/mod.rs` — `dispatch_request` (`Alt-Svc` injection site at lines `216-225`).

## Symbol & Signature Contracts

Reference `ch01-http-ingress-and-pg-drivers/spec.md`[^ch01-spec]:

- `ServerConfig.server_header: Option<http::HeaderValue>` (`None` default, parsed from `VERTEBRA_SERVER_HEADER`).
- `ServerConfig.h1_pipeline_flush: bool` (`false` default, parsed from `VERTEBRA_H1_PIPELINE_FLUSH`).
- `ServerState.server_header: Option<http::HeaderValue>` copied from `config.server_header.clone()`.
- `pub(crate) fn apply_server_header(headers: &mut http::HeaderMap, server_header: Option<&http::HeaderValue>)` in `src/rs/vertebra-http/src/response/mod.rs`, called in `dispatch_request` right beside `Alt-Svc` injection, inserting `header::SERVER` only when `Some` and `!headers.contains_key(header::SERVER)`.
- `serve_plain` passes `state.config.h1_pipeline_flush` to `http1::Builder::new().pipeline_flush(...)` and cleartext `configure_auto_builder(&state.config, state.config.h1_pipeline_flush)`.

## Edge Cases & Error Semantics

- Blank or whitespace-only `VERTEBRA_SERVER_HEADER` leaves `server_header = None`.
- Invalid non-ASCII or CR/LF `VERTEBRA_SERVER_HEADER` logs an `eprintln!` warning matching `VERTEBRA_TRUSTED_PROXIES` style and leaves `server_header = None`.
- Handler-supplied `server` header takes precedence over `ServerConfig.server_header`.

## Public-Seam Test Blueprint

In `src/rs/vertebra-http/src/config/tests.rs` (and `response/mod.rs` unit tests):

1. Default `ServerConfig` has `server_header.is_none()` and `!h1_pipeline_flush`.
2. Env parsing helper tests valid `VERTEBRA_SERVER_HEADER=vertebra`, blank string -> `None`, invalid control-char value -> `None`, and `VERTEBRA_H1_PIPELINE_FLUSH=1` -> `true`.
3. `apply_server_header` inserts `server: vertebra` when `Some` and absent, leaves headers untouched when `None`, and preserves an explicit handler `server` header.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --check && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib
```

## Acceptance Criteria

- Default `ServerConfig` emits no `Server` header and keeps `pipeline_flush(false)`.
- `VERTEBRA_SERVER_HEADER=vertebra` emits `server: vertebra` across HTTP/1.1, HTTP/2, HTTP/3, static, and error responses unless overridden by the handler.
- `cargo fmt --check`, `cargo clippy -p vertebra-http --all-targets`, and `cargo test -p vertebra-http --lib` exit `0`.

## Notes & Discoveries

Injecting `header::SERVER` in `dispatch_request` leaves `build_response_with_offloads` in `src/rs/vertebra-http/src/response/encode.rs` unchanged while covering `handle_with_peer_shard` and `handle_buffered_with_peer` (HTTP/3) together.
