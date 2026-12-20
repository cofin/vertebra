---
type: Task
id: "ch03:t01"
chapter_id: ch03-rust-binary-consolidation
title: "Create vertebra-test-support dev-dependency crate and broker-pinning macro"
description: "Add workspace dev-only crate src/rs/vertebra-test-support/ with shared wire builders, TLS/loopback harnesses, proptest generators, and broker_pinning_suite! macro."
status: stable
state: completed
priority: high
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/Cargo.toml
  - src/rs/vertebra-db/src/dbrpc_test_codec.rs
  - src/rs/vertebra-postgres/tests/support/mod.rs
  - src/rs/vertebra-db2/tests/broker_pinning_tests.rs
  - src/rs/vertebra-mssql/tests/broker_pinning_tests.rs
  - src/rs/vertebra-mysql/tests/broker_pinning_tests.rs
  - src/rs/vertebra-sybase/tests/broker_pinning_tests.rs
files:
  - src/rs/Cargo.toml
  - src/rs/vertebra-test-support/Cargo.toml
  - src/rs/vertebra-test-support/src/lib.rs
  - src/rs/vertebra-test-support/src/env.rs
  - src/rs/vertebra-test-support/src/tls.rs
  - src/rs/vertebra-test-support/src/loopback.rs
  - src/rs/vertebra-test-support/src/proptest_gen.rs
  - src/rs/vertebra-test-support/src/broker.rs
  - src/rs/vertebra-test-support/src/wire/mod.rs
  - src/rs/vertebra-test-support/src/wire/pg.rs
  - src/rs/vertebra-test-support/src/wire/tds.rs
  - src/rs/vertebra-test-support/src/wire/drda.rs
  - src/rs/vertebra-test-support/src/wire/tns.rs
tests:
  - src/rs/vertebra-test-support/src/tests.rs
estimated_loc: 1100
plan_revision: 3
plan_commit: f9db7db3
commit: 2e4ec70e
last_verified_at: "2026-12-20T01:17:00Z"
last_verified_commit: 2e4ec70e
verification_evidence: "cargo test --no-default-features (1 passed), --all-features (9 passed), cargo clippy --all-targets --all-features -D warnings clean"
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
  - id: ws-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Rust workspace manifest and shared workspace dependencies"
  - id: dbrpc-codec
    resource: repo:src/rs/vertebra-db/src/dbrpc_test_codec.rs
    title: "DBRPC v2 request/response test codec and existing broker assertions"
  - id: pg-support
    resource: repo:src/rs/vertebra-postgres/tests/support/mod.rs
    title: "PostgreSQL wire frame builders and loopback helpers"
  - id: mssql-broker
    resource: repo:src/rs/vertebra-mssql/tests/broker_pinning_tests.rs
    title: "Representative wire broker-pinning suite with TDS framing and loopback server"
tags:
  - rust
  - test-support
  - broker-pinning
  - wire-protocol
  - proptest
---

# Task ch03:t01: Create vertebra-test-support dev-dependency crate and broker-pinning macro

## Objective & Scope Boundary

Create the workspace dev-only library crate `src/rs/vertebra-test-support/` (`publish = false`, `crate-type = ["rlib"]`, no `pyproject.toml`) and register it in `src/rs/Cargo.toml` `[workspace] members`[^ws-cargo]. Host shared env-lock, TLS/mTLS fixture, TCP loopback lifecycle, protocol wire builders (`pg`, `scram`, `tds`, `drda`, `tns`), `proptest` generators, and the generic `broker_pinning_suite!` macro built atop `vertebra_db::dbrpc_test_codec`[^dbrpc-codec].

Out of scope: migrating downstream crates (`t03`–`t05`), editing `vertebra-db/src/dbrpc_test_codec.rs`, or updating `Makefile` / `Cargo.lock` (`t06`). Add zero files under `src/rs/vertebra-test-support/tests/` so workspace integration binary count does not grow.

## Bounded Read Manifest

- `src/rs/Cargo.toml` — Workspace members, `[workspace.dependencies]`, and `[workspace.lints]`[^ws-cargo].
- `src/rs/vertebra-db/src/dbrpc_test_codec.rs` — Existing `BrokerContractOptions`, `encode_request_frame`, `decode_response`, and `assert_broker_*` contracts[^dbrpc-codec].
- `src/rs/vertebra-postgres/tests/support/mod.rs` — PostgreSQL v3 frame builders and SCRAM helpers[^pg-support].
- `src/rs/vertebra-mssql/tests/broker_pinning_tests.rs` — Reference loopback lifecycle, TDS framing, dirty-conn, and per-lease cancel test structure[^mssql-broker].
- `src/rs/vertebra-db2/tests/broker_pinning_tests.rs`, `src/rs/vertebra-mysql/tests/broker_pinning_tests.rs`, `src/rs/vertebra-sybase/tests/broker_pinning_tests.rs` — Common broker-pinning patterns to parameterize.

## Contracts & Edge Cases

- **Feature matrix (`src/rs/vertebra-test-support/Cargo.toml`)**:
  - `default = []`; `tls`, `loopback`, `proptest`, and `broker` opt-in features using workspace dependencies only (`rcgen`, `rustls`, `rustls-pemfile`, `tokio-rustls`, `tokio`, `bytes`, `sha2`, `hmac`, `base64`, `proptest`, plus optional `vertebra-core` and `vertebra-db` only under `broker`).
  - Inherits `version.workspace = true`, `edition.workspace = true`, `license.workspace = true`, and `[lints] workspace = true`.
- **Cycle-free invariant**: `vertebra-core` and `vertebra-db` must never add `vertebra-test-support` to `[dev-dependencies]`; `vertebra-test-support` is strictly a leaf dev-support crate above them.
- **Public API (`spec.md` §2)**:
  - `env::{ENV_LOCK, EnvGuard}`: restores prior `OsString` values (or removes newly set keys) on `Drop`, recovering from mutex poison cleanly.
  - `tls::{TestTlsBundle, build_tls_acceptor, build_mtls_acceptor}`: generates localhost/127.0.0.1 CA + server/client certs via `rcgen` with explicit rustls `aws_lc_rs` provider setup.
  - `loopback::{LoopbackServer, EventLog, FaultController}`: binds `127.0.0.1:0`, spawns a dedicated runtime thread with `Notify` shutdown and `Drop` join, tracks connection/event history, and exposes `fail_commit`, `fail_rollback`, and `block_query` barriers.
  - `wire::{pg, tds, drda, tns}`: pure byte-level builders (zero driver crate deps), including SCRAM-SHA-256 server handshake helpers in `wire::pg`.
  - `proptest_gen`: reusable strategies for valid/invalid SQL identifiers, savepoint names, UTF-8 payloads, and DBRPC headers.
  - `broker`: `BrokerPinningFixture`, `FaultInjectableFixture`, `CancellableFixture`, reusable `assert_broker_full_pinning_contract`, `assert_broker_dirty_conn_discard`, `assert_broker_per_lease_cancel_and_fencing`, `assert_broker_offline_fencing`, and declarative `broker_pinning_suite!` macro generating standardized `#[test]` entrypoints.
- **Clippy & lint cleanliness**: Every `#[allow(...)]` attribute must include `reason = "..."` to satisfy `[workspace.lints.clippy] allow_attributes_without_reason = "warn"`, and `unsafe_op_in_unsafe_fn = "deny"` applies workspace-wide.

## Test Matrix

| Behavior | Test Location | Assertion |
|---|---|---|
| Feature isolation (`default`, `tls`, `loopback`, `proptest`, `broker`) | `src/rs/vertebra-test-support/src/tests.rs` | Crate compiles cleanly under `--no-default-features` and `--all-features` |
| `EnvGuard` RAII restore and unset cleanup | `src/rs/vertebra-test-support/src/tests.rs` | Mutated and newly added env keys restore original values on drop |
| `TestTlsBundle` + `LoopbackServer` handshake & clean drop | `src/rs/vertebra-test-support/src/tests.rs` | Client connects over ephemeral TLS port, records event, and server thread exits on drop |
| Wire frame round-trips (`pg`, `tds`, `drda`, `tns`) | `src/rs/vertebra-test-support/src/tests.rs` | Frame length headers, tags, and payloads match wire specs |
| `proptest_gen` strategies & `broker_pinning_suite!` macro | `src/rs/vertebra-test-support/src/tests.rs` | Macro expands and runs against an in-memory mock `BrokerPoolBackend` verifying wire, pinning, dirty-conn, and cancel fencing |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-test-support --no-default-features --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-test-support --all-features --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-test-support --all-targets --all-features -- -D warnings
```

## Acceptance Criteria

- `src/rs/vertebra-test-support/` exists with `publish = false`, zero `pyproject.toml`, and zero files under `tests/`.
- All unit tests pass under both `--no-default-features` and `--all-features`, and `cargo clippy --all-targets --all-features -- -D warnings` exits 0.
- `broker_pinning_suite!` compiles and executes against a mock `BrokerPoolBackend` covering wire v2, tx pinning, generation eviction, concurrent slot race, dirty-conn discard, and per-lease cancel fencing.

[^ws-cargo]: `src/rs/Cargo.toml`
[^dbrpc-codec]: `src/rs/vertebra-db/src/dbrpc_test_codec.rs`
[^pg-support]: `src/rs/vertebra-postgres/tests/support/mod.rs`
[^mssql-broker]: `src/rs/vertebra-mssql/tests/broker_pinning_tests.rs`
