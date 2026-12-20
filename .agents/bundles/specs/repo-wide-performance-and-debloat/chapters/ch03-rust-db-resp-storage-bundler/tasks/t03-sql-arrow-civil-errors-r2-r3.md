---
type: Task
id: "ch03:t03"
chapter_id: ch03-rust-db-resp-storage-bundler
title: "Consolidate SQL Arrow/civil/errors (R2/R3) and fix Oracle dialer"
description: "Adopt shared vertebra-db arrow_shm, civil, and py_errors helpers across 11 SQL crates (saving 550-1,100 prod LOC) and replace vertebra-oracle dialer's per-call Tokio runtime and uncached GcpTokenCache."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch03:t01"
read_set:
  - src/rs/vertebra-postgres/src/arrow/ipc_writer.rs
  - src/rs/vertebra-sqlite/src/arrow_bridge.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-mysql/src/arrow_ipc.rs
  - src/rs/vertebra-mssql/src/arrow_export.rs
  - src/rs/vertebra-oracle/src/arrow.rs
  - src/rs/vertebra-db2/src/arrow_export.rs
  - src/rs/vertebra-sybase/src/arrow_export.rs
  - src/rs/vertebra-bigquery/src/arrow_ipc.rs
  - src/rs/vertebra-spanner/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
  - src/rs/vertebra-postgres/src/errors.rs
  - src/rs/vertebra-oracle/src/dialer.rs
files:
  - src/rs/vertebra-postgres/src/arrow/ipc_writer.rs
  - src/rs/vertebra-sqlite/src/arrow_bridge.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-mysql/src/arrow_ipc.rs
  - src/rs/vertebra-mssql/src/arrow_export.rs
  - src/rs/vertebra-oracle/src/arrow.rs
  - src/rs/vertebra-db2/src/arrow_export.rs
  - src/rs/vertebra-sybase/src/arrow_export.rs
  - src/rs/vertebra-bigquery/src/arrow_ipc.rs
  - src/rs/vertebra-spanner/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
  - src/rs/vertebra-postgres/src/errors.rs
  - src/rs/vertebra-sqlite/src/errors.rs
  - src/rs/vertebra-duckdb/src/errors.rs
  - src/rs/vertebra-mysql/src/errors.rs
  - src/rs/vertebra-mssql/src/errors.rs
  - src/rs/vertebra-oracle/src/errors.rs
  - src/rs/vertebra-db2/src/errors.rs
  - src/rs/vertebra-sybase/src/errors.rs
  - src/rs/vertebra-bigquery/src/errors.rs
  - src/rs/vertebra-spanner/src/errors.rs
  - src/rs/vertebra-databricks/src/errors.rs
  - src/rs/vertebra-oracle/src/dialer.rs
tests:
  - src/rs/vertebra-postgres/tests/postgres_arrow_tests.rs
  - src/rs/vertebra-bigquery/tests/bigquery_wire_tests.rs
  - src/rs/vertebra-spanner/tests/spanner_wire_tests.rs
estimated_loc: 1100
plan_revision: 3
plan_commit: f9db7db3
commit: 9d331c89
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:55:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "R2/R3 Arrow/civil/errors debloat and Oracle dialer audit"
  - id: rs-duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs
    title: "DuckDB Arrow IPC SHM writer"
  - id: rs-oracle-dialer
    resource: repo:src/rs/vertebra-oracle/src/dialer.rs
    title: "Oracle dialer per-call Tokio runtime and uncached token cache"
  - id: rs-db-arrow-shm
    resource: repo:src/rs/vertebra-db/src/arrow_shm.rs
    title: "Shared Arrow SHM writer contract"
  - id: rs-db-errors
    resource: repo:src/rs/vertebra-db/src/py_errors.rs
    title: "Shared Python database exception hierarchy"
tags:
  - rust
  - database
  - arrow
  - oracle
  - debloat
---

# Consolidate SQL Arrow/civil/errors (R2/R3) and fix Oracle dialer

## Objective & Scope Boundary

1. **R2 (`-350` to `-650` prod LOC)**: Migrate the 11 SQL crate Arrow modules (`postgres`, `sqlite`, `duckdb`[^rs-duckdb-exec], `mysql`, `mssql`, `oracle` scoped strictly to `src/rs/vertebra-oracle/src/arrow.rs` while `src/rs/vertebra-oracle/src/client/py.rs` SHM migration runs in `ch03:t05`, `db2`, `sybase`, `bigquery`, `spanner`, `databricks`) onto `vertebra_db::arrow_shm::write_batches_to_shm_ipc`[^rs-db-arrow-shm] (reusing `allocate_shm_region`'s `EPERM` in-process fallback) and `vertebra_db::civil` date/time helpers[^sqlspec-audit].
2. **R3 (`-200` to `-450` prod LOC)**: Migrate all 11 SQL `errors.rs` files onto `vertebra_db::py_errors::{classify_sqlstate, attach_gcp_error_attrs}`[^rs-db-errors] while preserving vendor error codes, `.sqlstate`, `.vendor_code`, `.is_transient`, and GCP metadata attributes.
3. **Oracle dialer fix (`src/rs/vertebra-oracle/src/dialer.rs::resolve_bearer_token`)**[^rs-oracle-dialer]: Replace per-dial `GcpTokenCache::from_options` and `tokio::runtime::Builder::new_current_thread()` with a bounded persistent process-level `GcpTokenCache` map keyed by normalized `token_auth_options` and `vertebra_db::py_async::block_on_db`.

Out of scope: broker files (`t02`), cursor files (`t04`), and wire-encoding client files including `src/rs/vertebra-oracle/src/client/py.rs` (`t05`).

## Bounded Read Manifest

- `src/rs/vertebra-*/src/{arrow_ipc,arrow_export,arrow_bridge,arrow,exec}.rs` and `src/rs/vertebra-postgres/src/arrow/ipc_writer.rs` — duplicate IPC streaming loops and date/time formatters (Oracle scoped to `src/rs/vertebra-oracle/src/arrow.rs`).
- `src/rs/vertebra-*/src/errors.rs` — duplicate SQLSTATE class match arms and GCP error attribute assignment.
- `src/rs/vertebra-oracle/src/dialer.rs` — `resolve_bearer_token`.

## Contracts & Edge Cases

- Every SQL Arrow module must preserve existing schema types, nullability, threshold semantics (`Inline` reserved strictly for below-threshold rows), and `EPERM` in-process `ShmRegion::create_in_process` fallback without leaking SHM segments on write failure.
- Every SQL `errors.rs` must keep vendor-specific code overrides (for example, Oracle ORA-codes, MySQL errno, MSSQL/Sybase TDS numbers, SQLite extended codes, BigQuery/Spanner gRPC status codes) ahead of generic SQLSTATE classification.
- Oracle's persistent token cache must normalize option keys deterministically (for example via `BTreeMap` key order), evict or cap entries to prevent unbounded memory growth, and work safely when invoked from inside an active Tokio runtime via `block_on_db`.

## Test Matrix

| Case | Target | Assertion |
|---|---|---|
| Arrow SHM streaming & in-process `EPERM` fallback | `postgres_arrow_tests.rs`, `vertebra-duckdb` unit tests | Multi-batch IPC frames round-trip with valid schema/EOS and fall back to `ShmRegion::create_in_process` under `EPERM` (preserving `threshold_rows == 0` invariants and `Inline` strictly for below-threshold rows) |
| SQLSTATE & GCP error mapping | `bigquery_wire_tests.rs`, `spanner_wire_tests.rs`, crate `--lib` error tests | Exception subclasses, `.sqlstate`, `.vendor_code`, `.is_transient`, and GCP attrs remain identical |
| Oracle dialer cache reuse & runtime safety | `vertebra-oracle` `dialer::tests` | Repeated dials with identical `token_auth_options` hit cached token without spawning a new Tokio runtime; nested runtime dial succeeds via `block_on_db` |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-duckdb -p vertebra-postgres -p vertebra-bigquery -p vertebra-spanner --lib -- -D warnings && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle dialer --lib -- --quiet && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_arrow_tests -- --quiet
```

## Acceptance Criteria

1. All 11 SQL Arrow modules and 11 SQL `errors.rs` files reuse `vertebra-db` R2/R3 helpers with `-550` to `-1,100` prod LOC removed.
2. `vertebra-oracle/src/dialer.rs` contains zero `tokio::runtime::Builder::new_current_thread()` calls and reuses persistent `GcpTokenCache` instances.
3. Scoped Clippy and unit/integration tests pass with zero warnings.

[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^rs-duckdb-exec]: `src/rs/vertebra-duckdb/src/exec.rs`
[^rs-oracle-dialer]: `src/rs/vertebra-oracle/src/dialer.rs`
[^rs-db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs`
[^rs-db-errors]: `src/rs/vertebra-db/src/py_errors.rs`
