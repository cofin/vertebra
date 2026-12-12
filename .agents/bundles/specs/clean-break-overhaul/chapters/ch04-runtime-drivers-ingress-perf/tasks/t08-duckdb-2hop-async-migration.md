---
type: Task
id: "ch04:t08"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Migrate DuckDB async client and cursor to 2-hop blocking helper"
description: "Migrate AsyncDuckDBClient (spawn_cancellable, spawn_blocking_op, close) and AsyncDuckDBCursor (spawn_statement) from 4-hop spawn_rust_db_task_with_attr + spawn_blocking to 2-hop spawn_blocking_completion_with_cancel and spawn_blocking_completion, then run serialized make dev-ext EXT=duckdb."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t02"
  - "ch04:t06"
  - "ch04:t07"
read_set:
  - "src/rs/vertebra-duckdb/src/client.rs:393-475"
  - "src/rs/vertebra-duckdb/src/client.rs:615-715"
  - "src/rs/vertebra-duckdb/src/cursor.rs:531-590"
  - "src/rs/vertebra-duckdb/src/inner.rs:504-525"
  - "src/rs/vertebra-duckdb/src/inner.rs:1230-1258"
  - "src/py/tests/unit/db/adapters/duckdb/test_driver.py:1-140"
  - "src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-120"
files:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/rs/vertebra-duckdb/src/inner.rs
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
estimated_loc: 145
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: duckdb-client
    resource: "repo:src/rs/vertebra-duckdb/src/client.rs::AsyncDuckDBClient"
    title: "DuckDB async client blocking dispatchers"
  - id: duckdb-cursor
    resource: "repo:src/rs/vertebra-duckdb/src/cursor.rs::AsyncDuckDBCursor"
    title: "DuckDB async cursor methods"
tags:
  - duckdb
  - async-bridge
  - performance
---

# ch04:t08 — Migrate DuckDB Async Client and Cursor to 2-Hop Blocking Helper

## Objective & Scope Boundary

Migrate `AsyncDuckDBClient` (`spawn_cancellable`, `spawn_blocking_op`, `close`, keeping `spawn_single_call` delegating through `spawn_cancellable`) and `AsyncDuckDBCursor::spawn_statement` from 4-hop `spawn_rust_db_task_with_attr` + `tokio::task::spawn_blocking` to 2-hop `spawn_blocking_completion_with_cancel` and `spawn_blocking_completion` preserving DuckDB C-level `interrupt_matching` query interruption, then execute the serialized `make dev-ext EXT=duckdb` rebuild checkpoint verifying `ch04:t01`, `ch04:t02`, and `ch04:t08` end-to-end[^duckdb-client][^duckdb-cursor].

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/client.rs:393-475` — `spawn_cancellable`, `spawn_blocking_op`, and `spawn_single_call`.
- `src/rs/vertebra-duckdb/src/client.rs:615-715` — `release_savepoint`, `close`, `fetch_rows`/`fetch_dicts`/`fetch_value`/`execute_dml`, and `__aenter__`/`__aexit__`.
- `src/rs/vertebra-duckdb/src/cursor.rs:531-590` — `AsyncDuckDBCursor::spawn_statement`.
- `src/rs/vertebra-duckdb/src/inner.rs:504-525` — `DuckDBInner::interrupt_matching` (`cancel_flag.store(true, Ordering::Release)` + `worker.interrupt_if_matching`).
- `src/rs/vertebra-duckdb/src/inner.rs:1230-1258` — `pub(crate) struct CancelOnDropGuard` and its `impl`/`Drop` blocks (only referenced by `src/rs/vertebra-duckdb/src/client.rs:409` and `src/rs/vertebra-duckdb/src/cursor.rs:548`, zero test callers).
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py:1-140` — async DuckDB driver tests.
- `src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-120` — async DuckDB cursor tests.

## Contracts & Edge Cases

- Import `spawn_blocking_completion` and `spawn_blocking_completion_with_cancel` from `vertebra_db::py_async` in `client.rs` and `cursor.rs`.
- Migrate `AsyncDuckDBClient::spawn_cancellable` (used by `spawn_single_call`, `execute`, `execute_many`, `select_to_arrow`, `load_from_arrow`, `begin`, `commit`, `rollback`, `rollback_to_savepoint`, and `ch03:t13`'s async wire/struct methods) to `spawn_blocking_completion_with_cancel`:
  - Register `cancel_flag = inner.register_cancel_flag()`, clone `cancel_inner = Arc::clone(&inner)` and `cancel_flag_for_cancel = Arc::clone(&cancel_flag)`, pass `on_cancel = move || { cancel_inner.interrupt_matching(&cancel_flag_for_cancel); }`, and pass `DUCKDB_COMPLETION_DRAINER_ATTR`.
  - Update the return type of `spawn_cancellable`, `spawn_single_call`, and delegating `#[pymethods]` to `PyResult<Bound<'py, TaskAwaitable>>` (identical Python ABI to `TaskAwaitable`, matching `AsyncSQLiteClient`).
- Migrate `AsyncDuckDBClient::spawn_blocking_op` (`savepoint`, `release_savepoint`) and `AsyncDuckDBClient::close` to `spawn_blocking_completion(py, work, map_ok, |py, err| err.into_py_err(py), DUCKDB_COMPLETION_DRAINER_ATTR)` returning `PyResult<TaskAwaitable>`.
- Migrate `AsyncDuckDBCursor::spawn_statement` to `spawn_blocking_completion_with_cancel` with `on_cancel = move || { cancel_inner.interrupt_matching(&cancel_flag_for_cancel); }` and `DUCKDB_COMPLETION_DRAINER_ATTR`, keeping `ExecutingGuard` settling in `map_ok`/`map_err` (and clearing on drop if cancelled before completion).
- Leave `AsyncDuckDBClient::__aenter__` on `ready_ok` (or unchanged `spawn_rust_db_task_with_attr`) because it performs no blocking work.
- Delete `pub(crate) struct CancelOnDropGuard` and its `impl`/`Drop` blocks from `src/rs/vertebra-duckdb/src/inner.rs:1231-1257` and remove its unused imports from `client.rs` and `cursor.rs` (zero remaining callers or tests exist in `vertebra-duckdb`, avoiding `dead_code` errors under `clippy -D warnings`).
- Edge cases: Cancelling an awaited DuckDB query future or dropping an unawaited `TaskAwaitable` invokes `inner.interrupt_matching(&cancel_flag)`, interrupting DuckDB via `interrupt_handle.interrupt()` and preserving exact `DuckDBClientError` -> Python exception mapping and transaction-pinning semantics.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Prepared statement cache & config forwarding (`t01` + `t02`) | `test_prepare_cache.py`, `test_config.py` | Cached parameterized/wire queries, DDL/rollback/Arrow invalidation, and `statement_cache_size` config pass against rebuilt `_duckdb`. |
| Async DuckDB queries, Arrow reads, transactions, cancellation, close | `test_driver.py` | All async DuckDB operations complete with identical results and exception types, and cancelled queries interrupt cleanly via `interrupt_matching`. |
| Async cursor iteration and cancellation | `test_cursor.py` | `execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`, and `close` succeed and tolerate cancelled/unawaited futures cleanly. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --locked -q
make dev-ext EXT=duckdb
uv run --no-sync python -m mypy.stubtest vertebra._duckdb
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_prepare_cache.py src/py/tests/unit/db/adapters/duckdb/test_config.py src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/duckdb/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- [ ] Zero 4-hop `spawn_rust_db_task_with_attr` + `spawn_blocking` wrappers remain in `vertebra-duckdb/src/client.rs` or `cursor.rs`.
- [ ] `spawn_cancellable`, `spawn_single_call`, and `AsyncDuckDBCursor::spawn_statement` use `spawn_blocking_completion_with_cancel` with `DUCKDB_COMPLETION_DRAINER_ATTR` and active `interrupt_matching` cancellation; `spawn_blocking_op` and `close` use `spawn_blocking_completion`.
- [ ] `CancelOnDropGuard` is deleted from `src/rs/vertebra-duckdb/src/inner.rs` along with its imports in `client.rs` and `cursor.rs`, leaving zero `dead_code` warnings under Clippy.
- [ ] `make dev-ext EXT=duckdb`, `cargo test -p vertebra-duckdb`, `mypy.stubtest vertebra._duckdb`, and all DuckDB cache/config/driver/cursor tests pass.
