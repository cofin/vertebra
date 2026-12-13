---
type: Task
id: "ch01:t01"
chapter_id: ch01-http-ingress-and-pg-drivers
title: "Add opt-in Server header and HTTP/1.1 pipeline_flush to vertebra-http"
description: "Expose opt-in VERTEBRA_SERVER_HEADER and VERTEBRA_H1_PIPELINE_FLUSH on ServerConfig, thread them through ServerState and build_response_with_offloads, and add Rust unit tests."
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
  - "src/rs/vertebra-http/src/server.rs:936-1045"
  - "src/rs/vertebra-http/src/response/encode.rs:320-395"
  - "src/rs/vertebra-http/src/response/mod.rs:345-365"
files:
  - src/rs/vertebra-http/src/config/mod.rs
  - src/rs/vertebra-http/src/server.rs
  - src/rs/vertebra-http/src/response/encode.rs
  - src/rs/vertebra-http/src/response/mod.rs
tests:
  - src/rs/vertebra-http/src/config/tests.rs
estimated_loc: 95
plan_revision: 3
plan_commit: 78303f46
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
  - id: http-encode
    resource: "repo:src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads"
    title: "Response header builder"
tags:
  - rust
  - http-ingress
  - benchmarks
---

# `ch01:t01` — Add opt-in Server header and HTTP/1.1 pipeline_flush to vertebra-http

## Objective & Scope Boundary

Add opt-in `server_header` and `h1_pipeline_flush` controls on `vertebra_http::config::ServerConfig`[^http-config] matching the contracts in `ch01` spec[^ch01-spec], leaving default production behavior unchanged when unset.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/config/mod.rs` — `ServerConfig`, `Default`, `from_env`, and env helpers.
- `src/rs/vertebra-http/src/server.rs` — `ServerState::new`, `configure_auto_builder`, `serve_plain`.
- `src/rs/vertebra-http/src/response/encode.rs` — `build_response`, `build_response_with_offloads`[^http-encode].
- `src/rs/vertebra-http/src/response/mod.rs` — `handle_with_peer_shard` and any TLS handler call sites of `build_response_with_offloads`.

## Symbol & Signature Contracts

Reference `ServerConfig`, `ServerState`, and `build_response_with_offloads` contracts in `ch01-http-ingress-and-pg-drivers/spec.md`[^ch01-spec]:

- `ServerConfig::server_header: Option<http::HeaderValue>` (`None` default, parsed from `VERTEBRA_SERVER_HEADER`).
- `ServerConfig::h1_pipeline_flush: bool` (`false` default, parsed from `VERTEBRA_H1_PIPELINE_FLUSH`).
- `ServerState::server_header: Option<http::HeaderValue>` copied from `config.server_header.clone()`.
- `build_response_with_offloads(..., server_header: Option<&HeaderValue>) -> HttpResponse` inserts `header::SERVER` only when `Some` and not already present.

## Edge Cases & Error Semantics

- Blank or whitespace-only `VERTEBRA_SERVER_HEADER` leaves `server_header = None`.
- Invalid non-ASCII/CR/LF `VERTEBRA_SERVER_HEADER` logs an `eprintln!` warning matching `VERTEBRA_TRUSTED_PROXIES` style and leaves `server_header = None`.
- Handler-supplied `server` header takes precedence over `ServerConfig.server_header` (checked via `!response.headers().contains_key(header::SERVER)`).

## Public-Seam Test Blueprint

In `src/rs/vertebra-http/src/config/tests.rs` (plus `encode.rs` unit test if local):

1. `ServerConfig::default()` has `server_header.is_none()` and `!h1_pipeline_flush`.
2. Env parsing helper tests valid `VERTEBRA_SERVER_HEADER=vertebra`, blank string -> `None`, invalid control-char value -> `None`, and `VERTEBRA_H1_PIPELINE_FLUSH=1` -> `true`.
3. `build_response_with_offloads` injects `server: vertebra` when `Some` and absent, and preserves an explicit handler `server` header.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --check && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --lib
```

## Acceptance Criteria

- Default `ServerConfig` emits zero `Server` header and keeps `pipeline_flush(false)`.
- `VERTEBRA_SERVER_HEADER=vertebra` emits `server: vertebra` on responses without handler-level overrides.
- `cargo fmt --check`, `cargo clippy -p vertebra-http --all-targets`, and `cargo test -p vertebra-http --lib` exit `0`.

## Notes & Discoveries

Check both plain and TLS response callers in `src/rs/vertebra-http/src/response/mod.rs` so all `build_response_with_offloads` sites pass `state.server_header.as_ref()`.

[^ch01-spec]: repo:.agents/bundles/specs/external-benchmarks-suite/chapters/ch01-http-ingress-and-pg-drivers/spec.md
[^http-config]: repo:src/rs/vertebra-http/src/config/mod.rs::ServerConfig
[^http-encode]: repo:src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads
