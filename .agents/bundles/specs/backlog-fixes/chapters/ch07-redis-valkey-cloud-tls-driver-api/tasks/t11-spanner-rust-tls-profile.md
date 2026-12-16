---
type: Task
id: "ch07:t11"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Wire tls_profile into Spanner Rust DatabaseAdmin REST client and _spanner.pyi (Refs #486)"
description: "Add tls_profile to SpannerClientConfig, SyncSpannerClient, AsyncSpannerClient, and _spanner.pyi, enforcing TlsProfile on DatabaseAdmin REST reqwest transport and recording the pinned gRPC builder gap for ch12."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t04"
  - "ch07:t05"
read_set:
  - "src/rs/vertebra-spanner/Cargo.toml:18-45"
  - "src/rs/vertebra-spanner/src/client.rs:75-189"
  - "src/rs/vertebra-spanner/src/client.rs:400-481"
  - "src/rs/vertebra-spanner/src/client.rs:1234-1315"
  - "src/rs/vertebra-spanner/src/py_client.rs:240-315"
  - "src/py/vertebra/_spanner.pyi:244-295"
  - "src/py/vertebra/_spanner.pyi:386-440"
files:
  - src/rs/vertebra-spanner/Cargo.toml
  - src/rs/vertebra-spanner/src/client.rs
  - src/rs/vertebra-spanner/src/py_client.rs
  - src/py/vertebra/_spanner.pyi
tests:
  - src/rs/vertebra-spanner/tests/spanner_wire_tests.rs
estimated_loc: 145
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: spanner-client-rs
    resource: repo:src/rs/vertebra-spanner/src/client.rs::SpannerClient
    title: "Spanner gRPC and DatabaseAdmin client"
  - id: core-tls-rs
    resource: repo:src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "Shared TlsProfile rustls builder"
tags:
  - spanner
  - tls
  - pyo3
completed_at: 2026-12-16T20:20:25Z
blocked_reason: null
---

# Task ch07:t11 — Wire tls_profile into Spanner Rust DatabaseAdmin REST client and _spanner.pyi (Refs #486)

## Objective & Scope Boundary

Add `tls_profile: TlsProfile` to `SpannerClientConfig`, apply it to the `DatabaseAdmin` REST `reqwest::Client` in `src/rs/vertebra-spanner/src/client.rs`[^spanner-client-rs], expose `tls_profile: str = "compatible"` on `SyncSpannerClient`/`AsyncSpannerClient` in `py_client.rs`, and update `src/py/vertebra/_spanner.pyi`. Because neither pinned `google-cloud-spanner = "=0.34.8-preview"` (`Spanner::builder()` / `omni::TlsConfig`) nor `tonic 0.14` (`ClientTlsConfig` in `src/rs/vertebra-spanner/src/rw_tx.rs:596-627`) exposes a custom `rustls::ClientConfig` hook, do not build a hand-written gRPC transport connector; record the Spanner gRPC `TlsProfile::Strict` gap for `ch12-packaging-and-docs` (`gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md`) and link commits with `Refs #486` (not `Closes #486`).

## Bounded Read Manifest

- `src/rs/vertebra-spanner/Cargo.toml:18-45` (`[dependencies]`, `vertebra-core` features)
- `src/rs/vertebra-spanner/src/client.rs:75-189`, `400-481`, and `1234-1315` (`SpannerClientConfig`, `validate_spanner_config`, `official_spanner`, `database_admin`, `update_database_ddl`)
- `src/rs/vertebra-spanner/src/py_client.rs:240-315` (`SyncSpannerClient::new`, `AsyncSpannerClient::new`)
- `src/py/vertebra/_spanner.pyi:244-295` and `386-440`

## Contracts & Edge Cases

- **Manifest (`src/rs/vertebra-spanner/Cargo.toml`)**: Enable `"rustls-provider"` on `vertebra-core` and add `rustls = { workspace = true }`, `rustls-pemfile = { workspace = true }`, and `webpki-root-certs = { workspace = true }` under `[dependencies]` (serialized after `ch07:t05`, which adds `reqwest`).
- Add `pub tls_profile: TlsProfile` (default `TlsProfile::Compatible`) to `SpannerClientConfig`.
- Reject `TlsProfile::Strict` combined with `http://` `endpoint` or `admin_endpoint` in `validate_spanner_config` (`SpannerError::InvalidArgument`).
- When `tls_profile == TlsProfile::Strict`, build `rustls::ClientConfig` via `TlsProfile::Strict.crypto_provider()` and `TlsProfile::Strict.protocol_versions()` (loading `webpki-root-certs` plus any `ca_pem` certificates parsed via `rustls-pemfile`) and apply it to the `DatabaseAdmin` REST `reqwest::Client` (from `ch07:t05`) via `reqwest::Client::builder().tls_backend_preconfigured(...)`.
- Accept `tls_profile: &str = "compatible"` on `SyncSpannerClient::new` and `AsyncSpannerClient::new` (parsing via `TlsProfile::parse`), and update `src/py/vertebra/_spanner.pyi`.
- **Deferred gRPC limitation (`ch12`)**: Record the `google-cloud-spanner = "=0.34.8-preview"` (`Spanner::builder()` / `omni::TlsConfig`) and `tonic 0.14` (`ClientTlsConfig` in `src/rs/vertebra-spanner/src/rw_tx.rs::grpc_channel`) `TlsProfile::Strict` gRPC gap for `ch12` (`gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md`).

## Test Matrix

- Extend `src/rs/vertebra-spanner/tests/spanner_wire_tests.rs`:
  - `TlsProfile::Strict` rejects `http://` emulator endpoints and TLS 1.2-only `DatabaseAdmin` servers while completing TLS 1.3 `DatabaseAdmin` REST handshakes with `ca_pem`.
  - Invalid `tls_profile` strings fail with `SpannerError::InvalidArgument`.

## Verification

```bash
make dev-ext EXT=spanner && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner
```

## Acceptance Criteria

- Spanner Rust `DatabaseAdmin` REST client and `.pyi` stub validate and apply `tls_profile`, and the Spanner gRPC `TlsProfile::Strict` builder gap is recorded for `ch12` (`Refs #486`).

## Notes & Discoveries

- **Deferred gRPC `TlsProfile::Strict` gap (`ch12-packaging-and-docs`)**: Pinned `google-cloud-spanner = "=0.34.8-preview"` (`Spanner::builder()` / `google_cloud_spanner::omni::TlsConfig` in `src/rs/vertebra-spanner/src/client.rs::official_spanner`) and `tonic 0.14` (`ClientTlsConfig` in `src/rs/vertebra-spanner/src/rw_tx.rs::grpc_channel`) do not accept a custom `rustls::ClientConfig`, so `TlsProfile::Strict` (TLS 1.3-only + `X25519MLKEM768` / `SECP384R1MLKEM1024` / `SECP384R1`) is enforced on the `DatabaseAdmin` REST `reqwest::Client` (when `injected_admin.is_none()` and `tls_profile == TlsProfile::Strict` or `ca_pem.is_some()`), while gRPC channels only validate against cleartext `http://` endpoints and use the pinned upstream TLS builders (`Refs #486`, `ch12:t11` / `ch12:t12` own `rust-driver-crate-limitations.md` and `gcp-bigquery-and-spanner-drivers.md`).
- **Sandbox `UV_CACHE_DIR`**: Running `make dev-ext EXT=spanner` inside the sandbox required `UV_CACHE_DIR=/tmp/uv-cache` because `~/.cache/uv` is read-only.
- **Full `make lint` vs targeted checks**: `make lint` runs workspace-wide auto-fixers across parallel `ch07` workers' uncommitted files; targeted `cargo fmt -p vertebra-spanner`, `cargo clippy -p vertebra-spanner --all-targets -- -D warnings`, `mypy.stubtest vertebra._spanner`, `ruff`, `mypy`, and `pyright` on `_spanner.pyi` were run instead alongside `UV_CACHE_DIR=/tmp/uv-cache make dev-ext EXT=spanner && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner`.
