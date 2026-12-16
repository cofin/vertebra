---
type: Task
id: "ch07:t09"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Wire tls_profile into BigQuery Rust REST client and _bigquery.pyi (Refs #486)"
description: "Add tls_profile to BigQueryClientConfig, SyncBigQueryClient, AsyncBigQueryClient, and _bigquery.pyi, enforcing TlsProfile on REST v2 reqwest transport and recording the pinned Storage gRPC builder gap for ch12."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch07:t04"
read_set:
  - "src/rs/vertebra-bigquery/Cargo.toml:18-36"
  - "src/rs/vertebra-bigquery/src/client.rs:65-195"
  - "src/rs/vertebra-bigquery/src/lib.rs:235-320"
  - "src/py/vertebra/_bigquery.pyi:87-140"
  - "src/py/vertebra/_bigquery.pyi:249-300"
files:
  - src/rs/vertebra-bigquery/Cargo.toml
  - src/rs/vertebra-bigquery/src/client.rs
  - src/rs/vertebra-bigquery/src/lib.rs
  - src/py/vertebra/_bigquery.pyi
tests:
  - src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: bq-client-rs
    resource: repo:src/rs/vertebra-bigquery/src/client.rs::BigQueryClient
    title: "BigQuery REST and gRPC client"
  - id: core-tls-rs
    resource: repo:src/rs/vertebra-core/src/tls.rs::TlsProfile
    title: "Shared TlsProfile rustls builder"
tags:
  - bigquery
  - tls
  - pyo3
completed_at: 2026-12-16T20:58:13Z
blocked_reason: null
---

# Task ch07:t09 — Wire tls_profile into BigQuery Rust REST client and _bigquery.pyi (Refs #486)

## Objective & Scope Boundary

Add `tls_profile: TlsProfile` to `BigQueryClientConfig`, apply it to the REST v2 `reqwest::Client` in `src/rs/vertebra-bigquery/src/client.rs`[^bq-client-rs], expose `tls_profile: str = "compatible"` on `SyncBigQueryClient`/`AsyncBigQueryClient` in `lib.rs`, and update `src/py/vertebra/_bigquery.pyi`. Because pinned `google-cloud-bigquery = "=0.19.0"` exposes no custom `Channel` or `rustls::ClientConfig` hook on `Read::builder()` or `Write::builder()`, do not build a hand-written gRPC transport client; record the Storage Read/Write gRPC `tls_profile` gap for `ch12-packaging-and-docs` (`gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md`) and link commits with `Refs #486` (not `Closes #486`).

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/Cargo.toml:18-36` (`[dependencies]`, `vertebra-core` features)
- `src/rs/vertebra-bigquery/src/client.rs:65-195` (`BigQueryClientConfig`, `BigQueryClient::new`)
- `src/rs/vertebra-bigquery/src/lib.rs:235-320` (`SyncBigQueryClient::new`, `AsyncBigQueryClient::new`)
- `src/py/vertebra/_bigquery.pyi:87-140` and `249-300`

## Contracts & Edge Cases

- **Manifest (`src/rs/vertebra-bigquery/Cargo.toml`)**: Enable `"rustls-provider"` on `vertebra-core` and add `rustls = { workspace = true }`, `rustls-pemfile = { workspace = true }`, and `webpki-root-certs = { workspace = true }` under `[dependencies]`.
- Add `pub tls_profile: TlsProfile` (default `TlsProfile::Compatible`) to `BigQueryClientConfig`.
- Reject `TlsProfile::Strict` combined with cleartext `http://` `rest_endpoint` or `storage_endpoint` with `BigQueryError::InvalidArgument`.
- When `tls_profile == TlsProfile::Strict`, build `rustls::ClientConfig` via `TlsProfile::Strict.crypto_provider()` and `TlsProfile::Strict.protocol_versions()` (loading `webpki-root-certs` plus any `ca_pem` certificates parsed via `rustls-pemfile`) and pass it to `reqwest::Client::builder().tls_backend_preconfigured(...)` for REST v2 traffic.
- Accept `tls_profile: &str = "compatible"` on `SyncBigQueryClient::new` and `AsyncBigQueryClient::new` (parsing via `TlsProfile::parse`), and update `src/py/vertebra/_bigquery.pyi`.
- **Deferred gRPC limitation (`ch12`)**: Record the `google-cloud-bigquery = "=0.19.0"` Storage Read/Write gRPC `tls_profile` gap for `ch12` (`gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md`).

## Test Matrix

- Extend `src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs`:
  - `TlsProfile::Strict` succeeds against a TLS 1.3 local REST server (with `ca_pem`) and rejects TLS 1.2-only and `http://` endpoints.
  - Invalid `tls_profile` strings return `BigQueryError::InvalidArgument`.

## Verification

```bash
make dev-ext EXT=bigquery && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bigquery
```

## Acceptance Criteria

- BigQuery Rust REST client and `.pyi` stub validate and apply `tls_profile`, and the Storage Read/Write gRPC builder gap is recorded for `ch12` (`Refs #486`).

## Notes & Discoveries

- **Deferred gRPC limitation (`ch12`, `Refs #486`)**: Pinned `google-cloud-bigquery = "=0.19.0"` exposes no custom `Channel` or `rustls::ClientConfig` hook on `Read::builder()` or `Write::builder()`, so `BigQueryClientConfig.tls_profile` (like `ca_pem`) applies only to the REST v2 `reqwest::Client` (`jobs.query`, `jobs.getQueryResults`, `jobs.insert`). Storage Read/Write gRPC traffic continues to use the pinned crate builder's system trust store and default TLS settings. Record this in `gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md` under `ch12-packaging-and-docs` (`ch12:t11`, `ch12:t12`).
- **Loopback `no_proxy()` on REST HTTPS**: `BigQueryClient::new` passes `no_proxy()` to `reqwest::Client::builder()` when either `rest_endpoint` or `storage_endpoint` is cleartext `http://` or loopback (`vertebra_core::util::url_is_loopback`) so local `https://127.0.0.1` servers bypass `HTTPS_PROXY` while remote HTTPS endpoints continue to honor proxy settings.
- **Stub & Python property parity**: Added `#[getter] fn tls_profile(&self) -> &'static str` on `SyncBigQueryClient` and `AsyncBigQueryClient` and `@property def tls_profile(self) -> str` in `src/py/vertebra/_bigquery.pyi` (matching sibling drivers and passing `mypy.stubtest`).
