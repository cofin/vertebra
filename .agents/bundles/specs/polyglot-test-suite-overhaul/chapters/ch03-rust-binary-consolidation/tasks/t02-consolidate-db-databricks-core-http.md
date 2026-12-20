---
type: Task
id: "ch03:t02"
chapter_id: ch03-rust-binary-consolidation
title: "Consolidate vertebra-db, vertebra-databricks, vertebra-core, and vertebra-http binaries"
description: "Merge 14 integration test binaries across vertebra-db (5->1), vertebra-databricks (5->1), vertebra-core (2->1), and vertebra-http (2->1) into one tests/it/main.rs each."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-db/Cargo.toml
  - src/rs/vertebra-db/tests/arrow_ffi_tests.rs
  - src/rs/vertebra-db/tests/arrow_shm_stream_tests.rs
  - src/rs/vertebra-db/tests/broker_engine_capsule_tests.rs
  - src/rs/vertebra-db/tests/gcp_credentials_tests.rs
  - src/rs/vertebra-db/tests/postgres_vector_tests.rs
  - src/rs/vertebra-databricks/tests/common/mod.rs
  - src/rs/vertebra-core/tests/it/main.rs
  - src/rs/vertebra-core/tests/outbound_policy.rs
  - src/rs/vertebra-http/tests/it/main.rs
  - src/rs/vertebra-http/tests/jwks_ingress.rs
files:
  - src/rs/vertebra-db/Cargo.toml
tests:
  - src/rs/vertebra-db/tests/it/main.rs
  - src/rs/vertebra-db/tests/it/arrow_ffi.rs
  - src/rs/vertebra-db/tests/it/arrow_shm_stream.rs
  - src/rs/vertebra-db/tests/it/broker_engine_capsule.rs
  - src/rs/vertebra-db/tests/it/gcp_credentials.rs
  - src/rs/vertebra-db/tests/it/postgres_vector.rs
  - src/rs/vertebra-databricks/tests/it/main.rs
  - src/rs/vertebra-databricks/tests/it/common/mod.rs
  - src/rs/vertebra-databricks/tests/it/databricks_client.rs
  - src/rs/vertebra-databricks/tests/it/databricks_rest_links.rs
  - src/rs/vertebra-databricks/tests/it/databricks_rest.rs
  - src/rs/vertebra-databricks/tests/it/databricks_thrift_fetch.rs
  - src/rs/vertebra-databricks/tests/it/databricks_thrift.rs
  - src/rs/vertebra-core/tests/it/main.rs
  - src/rs/vertebra-core/tests/it/gcp_auth.rs
  - src/rs/vertebra-core/tests/it/outbound_policy.rs
  - src/rs/vertebra-http/tests/it/main.rs
  - src/rs/vertebra-http/tests/it/jwks_ingress.rs
estimated_loc: 280
plan_revision: 3
plan_commit: f9db7db3
commit: 324e3a13
last_verified_at: "2026-12-20T01:33:30Z"
last_verified_commit: 324e3a13
verification_evidence: "1 binary (it) each via cargo metadata, clippy -D warnings clean, all unit+it tests passed across db/databricks/core/http"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: db-cargo
    resource: repo:src/rs/vertebra-db/Cargo.toml
    title: "Feature-gated vertebra-db integration test targets"
  - id: db-common-databricks
    resource: repo:src/rs/vertebra-databricks/tests/common/mod.rs
    title: "Shared Databricks loopback HTTP test helper module"
  - id: core-it
    resource: repo:src/rs/vertebra-core/tests/it/main.rs
    title: "Existing vertebra-core consolidated integration test entrypoint"
  - id: core-outbound
    resource: repo:src/rs/vertebra-core/tests/outbound_policy.rs
    title: "Feature-gated outbound-http proxy env integration test"
  - id: http-it
    resource: repo:src/rs/vertebra-http/tests/it/main.rs
    title: "Existing vertebra-http consolidated integration test entrypoint"
  - id: http-jwks
    resource: repo:src/rs/vertebra-http/tests/jwks_ingress.rs
    title: "Standalone JWKS ingress integration test to fold into it"
tags:
  - rust
  - cargo
  - consolidation
  - vertebra-db
  - vertebra-http
---

# Task ch03:t02: Consolidate vertebra-db, vertebra-databricks, vertebra-core, and vertebra-http binaries

## Objective & Scope Boundary

Reduce 14 integration test binaries across 4 crates to 4 (`tests/it/main.rs` each), removing 10 Cargo link steps in parallel with `ch03:t01`:
- `vertebra-db` (`5 -> 1`): remove all 5 `[[test]]` declarations in `src/rs/vertebra-db/Cargo.toml`[^db-cargo] and register each module in `tests/it/main.rs` with its exact `#[cfg(feature = "...")]` guard.
- `vertebra-databricks` (`5 -> 1`): move `tests/common/mod.rs`[^db-common-databricks] and all 5 integration files under `tests/it/`, declaring `mod common;` once in `tests/it/main.rs`.
- `vertebra-core` (`2 -> 1`): move `tests/outbound_policy.rs`[^core-outbound] into `tests/it/outbound_policy.rs` behind `#[cfg(feature = "outbound-http")]` in `tests/it/main.rs`[^core-it], adding a shared `ENV_LOCK` + RAII env guard with `gcp_auth.rs`.
- `vertebra-http` (`2 -> 1`): move `tests/jwks_ingress.rs`[^http-jwks] into `tests/it/jwks_ingress.rs` and declare `mod jwks_ingress;` in `tests/it/main.rs`[^http-it].

Out of scope: adding `vertebra-test-support` dependencies (`vertebra-core` and `vertebra-db` must never depend on it) or touching production `src/` files.

## Bounded Read Manifest

- `src/rs/vertebra-db/Cargo.toml` and `src/rs/vertebra-db/tests/*.rs` — Exact `required-features` mapping (`arrow-ffi`, `arrow-shm`, `broker`, `gcp`, `codecs-pg`)[^db-cargo].
- `src/rs/vertebra-databricks/tests/common/mod.rs` — Existing `mod common;` references across all 5 test files[^db-common-databricks].
- `src/rs/vertebra-core/tests/it/main.rs`, `tests/it/gcp_auth.rs`, and `tests/outbound_policy.rs` — Env var mutations (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`, `no_proxy`, `REQUEST_METHOD`) and `#![cfg(feature = "outbound-http")]` inner attribute[^core-it][^core-outbound].
- `src/rs/vertebra-http/tests/it/main.rs` and `tests/jwks_ingress.rs` — Existing `BridgeTestGuard` conventions and `http3`/`tls` feature gates[^http-it][^http-jwks].

## Contracts & Edge Cases

- **`vertebra-db` feature gates**: `tests/it/main.rs` declares `#[cfg(feature = "arrow-ffi")] mod arrow_ffi;`, `#[cfg(feature = "arrow-shm")] mod arrow_shm_stream;`, `#[cfg(feature = "broker")] mod broker_engine_capsule;`, `#[cfg(feature = "gcp")] mod gcp_credentials;`, and `#[cfg(feature = "codecs-pg")] mod postgres_vector;`. Compiling with `--no-default-features` or any single feature subset must emit zero dead-code warnings.
- **`vertebra-databricks` module paths**: Replace per-file `mod common;` declarations with `use crate::common::*;` and remove the `#![allow(dead_code, ...)]` inner attribute if no longer needed (or keep with `reason = "..."` if helper functions vary by platform).
- **`vertebra-core` env isolation**: Remove inner `#![cfg(feature = "outbound-http")]` from `outbound_policy.rs` (moved onto `mod outbound_policy;` in `tests/it/main.rs`). Expose `pub(crate) fn lock_env()` / RAII restore guard in `tests/it/main.rs` and acquire it in `outbound_policy.rs` and `gcp_auth.rs` around `std::env::set_var`/`remove_var` so in-process `cargo test` runs deterministically without races.
- **`vertebra-http` fail-loud test path**: Keep `src/rs/vertebra-http/tests/it/server.rs::test_run_with_listener_fails_loud_without_http3_feature` reachable under `--test it` so `Makefile::rs-test` and `.github/workflows/ci.yml::test-rust` require zero filter changes.
- **Delete moved root files**: Remove every old top-level `tests/*.rs` file after migrating into `tests/it/` so Cargo compiles exactly 1 integration binary per crate.

## Test Matrix

| Crate | Binary Count | Verification Focus |
|---|---:|---|
| `vertebra-db` | 1 (`it`) | `--no-default-features`, `--features gcp`, and `--all-features` all compile and pass all 5 suites |
| `vertebra-databricks` | 1 (`it`) | All 5 client/REST/Thrift suites pass via single `it` binary |
| `vertebra-core` | 1 (`it`) | `outbound_policy` + `gcp_auth` pass concurrently under `cargo test --features gcp-auth,outbound-http,tls` |
| `vertebra-http` | 1 (`it`) | `jwks_ingress` passes under `--test it`, plus non-http3 fail-loud check passes |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --no-default-features --no-run
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features arrow-ffi,arrow-shm,broker,gcp,codecs-pg --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features gcp-auth,outbound-http,tls,compression --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,compression --test it jwks_ingress --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,compression --test it test_run_with_listener_fails_loud_without_http3_feature --quiet
```

## Acceptance Criteria

- Each of `vertebra-db`, `vertebra-databricks`, `vertebra-core`, and `vertebra-http` compiles exactly 1 Cargo integration test binary (`it`).
- All 5 `[[test]]` entries are removed from `src/rs/vertebra-db/Cargo.toml` while per-feature compilation stays green.
- `vertebra-core` `outbound_policy` restores all mutated proxy environment variables under a shared lock and passes alongside `gcp_auth` under `cargo test`.
- `cargo clippy` passes with `-D warnings` across all 4 crates.

[^db-cargo]: `src/rs/vertebra-db/Cargo.toml`
[^db-common-databricks]: `src/rs/vertebra-databricks/tests/common/mod.rs`
[^core-it]: `src/rs/vertebra-core/tests/it/main.rs`
[^core-outbound]: `src/rs/vertebra-core/tests/outbound_policy.rs`
[^http-it]: `src/rs/vertebra-http/tests/it/main.rs`
[^http-jwks]: `src/rs/vertebra-http/tests/jwks_ingress.rs`
