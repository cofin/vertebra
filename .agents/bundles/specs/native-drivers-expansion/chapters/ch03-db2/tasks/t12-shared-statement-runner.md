---
type: Task
id: "ch03-db2:t12"
chapter_id: ch03-db2
title: "Implement the shared statement runner"
description: "Build Db2StatementRunner for row, DML, and batch statements over streaming Db2RowReader with plan validation, timeouts, and cancel."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t04"
  - "ch03-db2:t09"
  - "ch03-db2:t11"
read_set:
  - "src/rs/vertebra-mssql/src/cursor.rs:1-80"
  - "src/rs/vertebra-db/src/py_cursor.rs:1-60"
files:
  - src/rs/vertebra-db2/src/runner.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 260
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Native cursor, single runner, and connection-scoped lease rules"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - runner
---

# Implement the shared statement runner

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/runner.rs` and add `pub mod runner;` to `src/lib.rs`. This is the single execution path for cursors and single-call methods (ADR-006) [^adr-006]. Arrow and LOB streaming entry points live in `streaming.rs` (`t13`) and reuse `validate_and_plan` and `with_timeout` from here.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/cursor.rs:1-80`
- `src/rs/vertebra-db/src/py_cursor.rs:1-60`

## Symbol & Signature Contracts

```rust
#[derive(Clone, Debug)]
pub struct Db2StatementOutcome {
    pub columns: Vec<Db2ColumnMeta>,
    pub rows: Vec<Vec<Db2CellValue>>,
    pub rowcount: i64,
    pub lastrowid: Option<i64>,
    pub has_result_set: bool,
}

pub struct Db2StatementRunner;

impl Db2StatementRunner {
    pub async fn run_statement(conn: &mut Db2Connection, sql: &str, params: &[Db2Param], lazy_begin: bool) -> Result<Db2StatementOutcome, Db2Error>;
    pub async fn run_dml(conn: &mut Db2Connection, sql: &str, params: &[Db2Param], lazy_begin: bool) -> Result<(i64, Option<i64>), Db2Error>;
    pub async fn run_many(conn: &mut Db2Connection, sql: &str, param_sets: &[Vec<Db2Param>], lazy_begin: bool) -> Result<i64, Db2Error>;
}

pub(crate) fn validate_and_plan(conn: &mut Db2Connection, sql: &str, params: &[Db2Param]) -> Result<(), Db2Error>;
pub(crate) async fn with_timeout<T>(conn: &Db2Connection, fut: impl Future<Output = Result<T, Db2Error>>) -> Result<T, Db2Error>;
pub fn extract_first_scalar(outcome: Db2StatementOutcome) -> Result<Db2CellValue, Db2Error>;
```

- `validate_and_plan` rejects empty SQL and NUL bytes, compares `count_qmark_placeholders` with `params.len()` (caching the count in `conn.plan_cache`), and raises `Db2Error::programming` on mismatch.
- `lazy_begin` calls `conn.begin(None)` when no transaction is open.
- `run_statement` opens `query_stream` (no params) or `query_stream_with_params(sql, &values)` with `param_to_upstream` values, reads `next_ref()` rows through `cell_from_upstream`, and calls `reader.close().await` before returning. Upstream marks the session closed when a `Db2RowReader` drops unfinished, so early exits close the reader explicitly and set `conn.broken` on failure.
- `run_dml` uses `execute_insert_with_params` when the statement starts with `INSERT` (reporting `last_insert_id` as `lastrowid`), else `execute_with_params`. `run_many` uses `execute_batch_with_params` and maps `Db2BatchError.cause`.
- `with_timeout` wraps a future in `tokio::time::timeout(query_timeout_ms)`. On expiry it awaits `conn.cancel.interrupt()` when supported, marks the connection broken, and returns `Db2Error::cancelled("query timed out")`.
- The materialized `Db2Session::query*` and `Db2Transaction::query*` APIs, which cap results at `32 MiB`, are never called [^crate-justybase-db2].

## Edge Cases & Error Semantics

- Zero-row `SELECT`: `has_result_set = true`, columns kept, `rows = []`.
- `run_many` with no parameter sets returns `Ok(0)` without I/O.
- `extract_first_scalar` returns `Db2Error::not_found` for no rows.
- `rowcount` is `-1` for result sets and the server count for DML.

## Public-Seam Test Blueprint

- `test_validate_and_plan_rejects_empty_nul_and_arity_mismatch` (pure helper over SQL and param count).
- `test_validate_and_plan_caches_qmark_count`.
- `test_extract_first_scalar_returns_value_or_not_found`.
- `test_run_many_empty_sets_returns_zero_without_io`.
- `test_with_timeout_returns_query_cancelled` (pending future, `tokio::time::pause`).

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib runner:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- One runner serves cursors and single-call methods; neither duplicates validation or row reading.
- Every row read goes through `Db2RowReader`, and unfinished readers are closed explicitly.

## Notes & Discoveries

- `validate_and_plan` and `with_timeout` stay `pub(crate)` so `streaming.rs` (`t13`) reuses the same plan validation and timeout-cancel handling without duplication.

[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Native cursor, single runner, and connection-scoped lease rules.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
