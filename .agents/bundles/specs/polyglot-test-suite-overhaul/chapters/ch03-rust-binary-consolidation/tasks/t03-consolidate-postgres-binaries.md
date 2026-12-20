---
type: Task
id: "ch03:t03"
chapter_id: ch03-rust-binary-consolidation
title: "Consolidate vertebra-postgres 39 integration binaries into tests/it/main.rs"
description: "Merge all 39 Cargo integration test binaries in vertebra-postgres into one tests/it/main.rs and migrate Postgres wire/TLS/broker helpers onto vertebra-test-support."
status: stable
state: completed
priority: high
verification_strategy: characterization
worksheet_format: compact
depends_on:
  - "ch03:t01"
read_set:
  - src/rs/vertebra-postgres/Cargo.toml
  - src/rs/vertebra-postgres/tests/common/mod.rs
  - src/rs/vertebra-postgres/tests/support/mod.rs
  - src/rs/vertebra-postgres/tests/broker_pinning_tests.rs
  - src/rs/vertebra-postgres/tests/postgres_auth_wire_tests.rs
  - src/rs/vertebra-postgres/tests/postgres_tls_wire_tests.rs
  - src/rs/vertebra-postgres/tests/postgres_cloud_wire_tests.rs
  - src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs
  - src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs
files:
  - src/rs/vertebra-postgres/Cargo.toml
tests:
  - src/rs/vertebra-postgres/tests/it/main.rs
  - src/rs/vertebra-postgres/tests/it/common/mod.rs
  - src/rs/vertebra-postgres/tests/it/support/mod.rs
  - src/rs/vertebra-postgres/tests/it/array_codecs.rs
  - src/rs/vertebra-postgres/tests/it/array_text.rs
  - src/rs/vertebra-postgres/tests/it/broker_pinning.rs
  - src/rs/vertebra-postgres/tests/it/cancellation_protocol.rs
  - src/rs/vertebra-postgres/tests/it/command_deadlines.rs
  - src/rs/vertebra-postgres/tests/it/composite_codecs.rs
  - src/rs/vertebra-postgres/tests/it/datetime_text.rs
  - src/rs/vertebra-postgres/tests/it/extended_protocol.rs
  - src/rs/vertebra-postgres/tests/it/interval_text.rs
  - src/rs/vertebra-postgres/tests/it/json_codecs.rs
  - src/rs/vertebra-postgres/tests/it/metadata_normalization.rs
  - src/rs/vertebra-postgres/tests/it/numeric_codecs.rs
  - src/rs/vertebra-postgres/tests/it/physical_pool.rs
  - src/rs/vertebra-postgres/tests/it/pipeline_outcomes.rs
  - src/rs/vertebra-postgres/tests/it/pipeline_scope.rs
  - src/rs/vertebra-postgres/tests/it/pipeline_wire.rs
  - src/rs/vertebra-postgres/tests/it/pool_reset.rs
  - src/rs/vertebra-postgres/tests/it/portal_protocol.rs
  - src/rs/vertebra-postgres/tests/it/postgres_arrow_import.rs
  - src/rs/vertebra-postgres/tests/it/postgres_arrow.rs
  - src/rs/vertebra-postgres/tests/it/postgres_auth_wire.rs
  - src/rs/vertebra-postgres/tests/it/postgres_cloud_wire.rs
  - src/rs/vertebra-postgres/tests/it/postgres_copy_codec.rs
  - src/rs/vertebra-postgres/tests/it/postgres_copy_wire.rs
  - src/rs/vertebra-postgres/tests/it/postgres_notification_wire.rs
  - src/rs/vertebra-postgres/tests/it/postgres_pgoutput.rs
  - src/rs/vertebra-postgres/tests/it/postgres_replication_wire.rs
  - src/rs/vertebra-postgres/tests/it/postgres_tls_wire.rs
  - src/rs/vertebra-postgres/tests/it/postgres_wire.rs
  - src/rs/vertebra-postgres/tests/it/python_value_contract.rs
  - src/rs/vertebra-postgres/tests/it/query_protocol.rs
  - src/rs/vertebra-postgres/tests/it/result_contract.rs
  - src/rs/vertebra-postgres/tests/it/scalar_codecs.rs
  - src/rs/vertebra-postgres/tests/it/statement_cache.rs
  - src/rs/vertebra-postgres/tests/it/temporal_codecs.rs
  - src/rs/vertebra-postgres/tests/it/timezone_text.rs
  - src/rs/vertebra-postgres/tests/it/transaction_state.rs
  - src/rs/vertebra-postgres/tests/it/type_catalog.rs
  - src/rs/vertebra-postgres/tests/it/vector_codecs.rs
estimated_loc: 450
plan_revision: 3
plan_commit: f9db7db3
commit: dcffdbef
last_verified_at: "2026-12-20T01:26:30Z"
last_verified_commit: dcffdbef
verification_evidence: "1 integration binary (it), cargo test -p vertebra-postgres 293 passed, clippy -D warnings clean, -655 net LOC"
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
  - id: pg-cargo
    resource: repo:src/rs/vertebra-postgres/Cargo.toml
    title: "vertebra-postgres manifest and dev-dependencies"
  - id: pg-common
    resource: repo:src/rs/vertebra-postgres/tests/common/mod.rs
    title: "Shared PostgreSQL replication and framing test helpers"
  - id: pg-support
    resource: repo:src/rs/vertebra-postgres/tests/support/mod.rs
    title: "PostgreSQL loopback wire server and SCRAM test helpers"
  - id: pg-broker
    resource: repo:src/rs/vertebra-postgres/tests/broker_pinning_tests.rs
    title: "PostgreSQL broker pinning integration suite (1,131 LOC)"
tags:
  - rust
  - postgres
  - consolidation
  - broker-pinning
  - wire-protocol
---

# Task ch03:t03: Consolidate vertebra-postgres 39 integration binaries into tests/it/main.rs

## Objective & Scope Boundary

Merge all 39 standalone Cargo integration test binaries (`33,713 LOC`) in `src/rs/vertebra-postgres/tests/` into a single `src/rs/vertebra-postgres/tests/it/main.rs` binary (`-38` link steps), add `vertebra-test-support` (`features = ["broker", "loopback", "tls", "proptest"]`) to `[dev-dependencies]` in `src/rs/vertebra-postgres/Cargo.toml`[^pg-cargo], and migrate `support/mod.rs`[^pg-support] and `broker_pinning`[^pg-broker] onto `vertebra-test-support`'s shared wire, TLS, loopback, and `broker_pinning_suite!` primitives.

Out of scope: editing `src/rs/vertebra-postgres/src/` production code, `benches/postgres_native.rs`, or `src/rs/Cargo.lock` (`t06`).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/Cargo.toml` — `[dev-dependencies]` and `[[bench]]` entries[^pg-cargo].
- `src/rs/vertebra-postgres/tests/common/mod.rs` and `tests/support/mod.rs` — Helper functions imported via `mod common;` / `mod support;` across 6 integration files[^pg-common][^pg-support].
- `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs` — `MockPgServer`, v2/tx pinning, row paging, and cancel/fencing tests (`1,131 LOC`)[^pg-broker].
- `src/rs/vertebra-postgres/tests/postgres_{auth,tls,cloud,wire,pgoutput,replication_wire}_tests.rs` — `mod support;` / `mod common;` imports and TLS/SCRAM loopback setup.
- Remaining 31 `src/rs/vertebra-postgres/tests/*.rs` files — Move into `src/rs/vertebra-postgres/tests/it/` and declare in `tests/it/main.rs`: `array_codecs`, `array_text`, `cancellation_protocol`, `command_deadlines`, `composite_codecs`, `datetime_text`, `extended_protocol`, `interval_text`, `json_codecs`, `metadata_normalization`, `numeric_codecs`, `physical_pool`, `pipeline_outcomes`, `pipeline_scope`, `pipeline_wire`, `pool_reset`, `portal_protocol`, `postgres_arrow_import` (from `postgres_arrow_import_tests.rs`), `postgres_arrow` (from `postgres_arrow_tests.rs`), `postgres_copy_codec` (from `postgres_copy_codec_tests.rs`), `postgres_copy_wire` (from `postgres_copy_wire_tests.rs`), `postgres_notification_wire` (from `postgres_notification_wire_tests.rs`), `python_value_contract`, `query_protocol`, `result_contract`, `scalar_codecs`, `statement_cache`, `temporal_codecs`, `timezone_text`, `transaction_state`, `type_catalog`, and `vector_codecs`.

## Contracts & Edge Cases

- **Single root helper modules**: Declare `mod common;` and `mod support;` once in `tests/it/main.rs`. Replace every submodule `mod common;` / `mod support;` declaration with `use crate::common::*;` / `use crate::support::*;` (preventing duplicate compilation and unused-helper warnings).
- **Delegate duplicated primitives**: Delegate `support/mod.rs` wire frame builders and `postgres_{tls,cloud}_wire` ephemeral `rcgen` / `TlsAcceptor` setup to `vertebra_test_support::{wire::pg, tls, loopback}`.
- **Broker-pinning macro adoption**: Replace boilerplate in `broker_pinning.rs` with `vertebra_test_support::broker_pinning_suite!` (v2 wire, tx pinning, eviction, concurrent slot race, dirty-conn discard, per-lease cancel fencing) while retaining Postgres-specific row-paging tests (`postgres_broker_row_paging_pages_without_replaying_sql`).
- **`CARGO_MANIFEST_DIR` paths**: `env!("CARGO_MANIFEST_DIR")` resolves to `src/rs/vertebra-postgres` regardless of module depth; verify `postgres_arrow_import`, `postgres_arrow`, `postgres_pgoutput`, and `python_value_contract` keep resolving repo fixture paths cleanly.
- **Delete all 39 old root test files**: Remove every old `src/rs/vertebra-postgres/tests/*.rs`, `tests/common/`, and `tests/support/` path once migrated into `tests/it/` so Cargo compiles exactly 1 integration binary (`it`).

## Test Matrix

| Area | Submodules in `tests/it/main.rs` | Assertion |
|---|---|---|
| Binary count | All 39 migrated modules | `cargo test -p vertebra-postgres --no-run --message-format=json` emits exactly 1 `test` target (`it`) |
| Wire & TLS suites | `postgres_{wire,auth_wire,tls_wire,cloud_wire,copy_wire,notification_wire,replication_wire,pgoutput}` | All protocol, SCRAM, TLS/mTLS, COPY, and logical replication tests pass |
| Codec, protocol & arrow suites | `array_*`, `scalar_codecs`, `composite_codecs`, `json_codecs`, `numeric_codecs`, `temporal_codecs`, `vector_codecs`, `extended_protocol`, `portal_protocol`, `pipeline_*`, `postgres_arrow*`, `python_value_contract` | All codec, protocol, and Arrow import/export tests pass |
| Broker pinning | `broker_pinning` | `broker_pinning_suite!` + Postgres row-paging tests pass with net `-550+` LOC reduction |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --no-run
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test it broker_pinning --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test it postgres_auth_wire --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets -- -D warnings
```

## Acceptance Criteria

- `vertebra-postgres` compiles exactly 1 integration test binary (`it`), removing 38 Cargo link steps.
- Every test function across all 39 original integration files executes under `tests/it/main.rs` with zero deleted assertions.
- `broker_pinning.rs` adopts `vertebra_test_support::broker_pinning_suite!` and drops duplicate loopback/frame boilerplate.
- `cargo clippy -p vertebra-postgres --all-targets -- -D warnings` exits 0.

[^pg-cargo]: `src/rs/vertebra-postgres/Cargo.toml`
[^pg-common]: `src/rs/vertebra-postgres/tests/common/mod.rs`
[^pg-support]: `src/rs/vertebra-postgres/tests/support/mod.rs`
[^pg-broker]: `src/rs/vertebra-postgres/tests/broker_pinning_tests.rs`
