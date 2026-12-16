---
type: Task
id: "ch07:t05"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Propagate ca_pem to Spanner DatabaseAdmin REST client (Refs #538)"
description: "Wire ca_pem into Spanner DatabaseAdmin DDL REST requests via reqwest and record the pinned BigQuery Storage gRPC builder ca_pem gap for ch12."
worksheet_format: compact
status: draft
state: pending
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-spanner/Cargo.toml:18-45"
  - "src/rs/vertebra-spanner/src/client.rs:452-481"
  - "src/rs/vertebra-spanner/src/client.rs:1234-1315"
  - "src/rs/vertebra-spanner/tests/spanner_wire_tests.rs:1-120"
files:
  - src/rs/vertebra-spanner/Cargo.toml
  - src/rs/vertebra-spanner/src/client.rs
tests:
  - src/rs/vertebra-spanner/tests/spanner_wire_tests.rs
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: spanner-client-rs
    resource: repo:src/rs/vertebra-spanner/src/client.rs::SpannerClient.database_admin
    title: "Spanner DatabaseAdmin builder and DDL runner"
  - id: bq-client-rs
    resource: repo:src/rs/vertebra-bigquery/src/client.rs::BigQueryClient.storage_read
    title: "BigQuery Storage Read and Write gRPC builders"
tags:
  - spanner
  - bigquery
  - tls
  - rest
---

# Task ch07:t05 — Propagate ca_pem to Spanner DatabaseAdmin REST client (Refs #538)

## Objective & Scope Boundary

Propagate `ca_pem` into Spanner `DatabaseAdmin` DDL operations in `src/rs/vertebra-spanner/src/client.rs`[^spanner-client-rs] via `reqwest::Client`. Spanner data-plane `official_spanner()` (`omni::TlsConfig`), `SpannerClient::grpc_channel()` (`src/rs/vertebra-spanner/src/rw_tx.rs:596-627`), and BigQuery REST v2 (`src/rs/vertebra-bigquery/src/client.rs:173-185`) already honor `ca_pem`. Because pinned `google-cloud-bigquery = "=0.19.0"` exposes no custom `Channel` or `TlsConfig` seam on `Read::builder()` or `Write::builder()` (`Write` has no `from_stub` and `generated::gapic_storage` is private)[^bq-client-rs], BigQuery Storage Read/Write gRPC `ca_pem` is not hand-written here; record the gap for `ch12-packaging-and-docs` (`gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md`) and link commits with `Refs #538` (not `Closes #538`).

## Bounded Read Manifest

- `src/rs/vertebra-spanner/Cargo.toml:18-45` (`[dependencies]`)
- `src/rs/vertebra-spanner/src/client.rs:452-481` and `1234-1315` (`database_admin`, `update_database_ddl`)
- `src/rs/vertebra-spanner/tests/spanner_wire_tests.rs:1-120`

## Contracts & Edge Cases

- **Manifest (`src/rs/vertebra-spanner/Cargo.toml`)**: Add `reqwest = { workspace = true }` under `[dependencies]`.
- **Spanner `DatabaseAdmin` REST DDL (`src/rs/vertebra-spanner/src/client.rs`)**: When `self.config.ca_pem` is `Some(pem)` and no `injected_admin` stub was provided, execute `update_database_ddl` (`PATCH {admin_endpoint}/v1/{database}/ddl`) and long-running operation polling (`GET {admin_endpoint}/v1/{operation_name}`) over a `reqwest::Client` configured with `reqwest::Certificate::from_pem_bundle(pem)` (rejecting empty or invalid PEM bundles with `SpannerError::InvalidArgument`) and OAuth Bearer auth from `self.token_cache`.
- Preserve `injected_admin` test injection hooks and existing `SpannerError::Ddl` / `SpannerError::DdlTimeout` / `SpannerError::Protocol` mappings.
- **Deferred gRPC limitation (`ch12`)**: Do not implement a hand-written gRPC transport client for BigQuery Storage Read/Write. Record the `google-cloud-bigquery = "=0.19.0"` `ca_pem` gap in the `ch12` handoff for `gcp-bigquery-and-spanner-drivers.md` and `rust-driver-crate-limitations.md` (`Refs #538`).

## Test Matrix

- Add loopback HTTPS wire tests in `src/rs/vertebra-spanner/tests/spanner_wire_tests.rs` using ephemeral self-signed CA certificates:
  - Spanner `update_database_ddl` and operation polling against a local HTTPS server succeed when `ca_pem` trusts the server CA and fail TLS verification when `ca_pem` is omitted or mismatched.
  - Empty or malformed `ca_pem` fails fast with `SpannerError::InvalidArgument`.

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-spanner --all-targets -- -D warnings) && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-spanner
```

## Acceptance Criteria

- Spanner `DatabaseAdmin` DDL operations honor `ca_pem` over `reqwest` with loopback TLS tests passing, and the BigQuery Storage gRPC `ca_pem` crate limitation is recorded for `ch12` (`Refs #538`).
