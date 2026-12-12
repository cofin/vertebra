---
type: Task
id: "ch04:t07"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Migrate SQLite async client and cursor to 2-hop blocking helper"
description: "Migrate AsyncSQLiteClient and AsyncSQLiteCursor blocking methods from 4-hop spawn_rust_db_task_with_attr_and_cancel + spawn_blocking to 2-hop spawn_blocking_completion_with_cancel, run serialized make dev-ext EXT=sqlite rebuild, and verify point_select_1 non-regression."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t04"
  - "ch04:t06"
  - "ch04:t22"
read_set:
  - "src/rs/vertebra-sqlite/src/client.rs:530-995"
  - "src/rs/vertebra-sqlite/src/cursor.rs:442-510"
  - "src/py/tests/unit/db/adapters/sqlite/test_driver.py:1-140"
  - "src/py/tests/unit/db/adapters/sqlite/test_pipeline.py:1-51"
files:
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_pipeline.py
estimated_loc: 170
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlite-client
    resource: "repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient"
    title: "SQLite async client blocking hand-offs and pipeline execution"
  - id: sqlite-cursor
    resource: "repo:src/rs/vertebra-sqlite/src/cursor.rs::AsyncSQLiteCursor"
    title: "SQLite async cursor blocking hand-offs"
tags:
  - sqlite
  - async-bridge
  - performance
---

# ch04:t07 — Migrate SQLite Async Client and Cursor to 2-Hop Blocking Helper

## Objective & Scope Boundary

Replace all 14 nested `spawn_rust_db_task_with_attr_and_cancel(..., async move { tokio::task::spawn_blocking(...).await })` sites in `AsyncSQLiteClient` and `AsyncSQLiteCursor::spawn_statement` with direct 2-hop `spawn_blocking_completion_with_cancel` calls preserving C-level `sqlite3_interrupt` cancellation, then execute the serialized `make dev-ext EXT=sqlite` rebuild checkpoint verifying `ch04:t04` + `ch04:t07` tests, `stubtest`, and `point_select_1` latency (`PERF-01`)[^sqlite-client][^sqlite-cursor].

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/client.rs:530-995` — all `AsyncSQLiteClient` async methods (`spawn_single_call`, `execute`, `execute_many`, `execute_script`, `execute_pipeline`, `select_to_arrow`, `load_from_arrow`, `backup_to`, `restore_from`, `begin`, `commit`, `rollback`, `close`).
- `src/rs/vertebra-sqlite/src/cursor.rs:442-510` — `AsyncSQLiteCursor::spawn_statement` async fetch/execute/cancel hook.
- `src/py/tests/unit/db/adapters/sqlite/test_driver.py:1-140` — async SQLite driver query, transaction, cancellation, and error tests.
- `src/py/tests/unit/db/adapters/sqlite/test_pipeline.py:1-51` — async and sync pipeline result tests.

## Contracts & Edge Cases

- Import `spawn_blocking_completion_with_cancel` from `vertebra_db::py_async` in `client.rs` and `cursor.rs`.
- Migrate every blocking async site on `AsyncSQLiteClient` (`spawn_single_call`, `execute`, `execute_many`, `execute_script`, `execute_pipeline`, `select_to_arrow`, `load_from_arrow`, `backup_to`, `restore_from`, `begin`, `commit`, `rollback`, `close`, plus any `ch03:t10` `return_format` / `fetch_structs` async methods) to:
  ```rust
  spawn_blocking_completion_with_cancel(
      py,
      move || pool.run_with_op_id(op_id, &sql_owned, bound),
      map_ok,
      |py, err| err.into_py_err(py),
      move || {
          cancel_pool.cancel_operation(op_id);
      },
      SQLITE_COMPLETION_DRAINER_ATTR,
  )
  ```
- Migrate `AsyncSQLiteCursor::spawn_statement` identically using `spawn_blocking_completion_with_cancel` and `SQLITE_COMPLETION_DRAINER_ATTR`, keeping both `cancel_pool.cancel_operation(op_id)` and the `cancel_state`/`cancel_settled` result-clear cleanup inside the `on_cancel` closure so cancelled or dropped unawaited cursor operations still interrupt SQLite and clear cursor state.
- Edge cases: `JoinError` flattening from the removed inner `spawn_blocking` is no longer needed because `spawn_blocking_completion_with_cancel` maps panics directly; preserve exact SQLite error types (`OperationalError`, `IntegrityError`, `ProgrammingError`, `ClosedError`) and `sqlite3_interrupt` cancellation across every migrated method.
- Performance verification (`PERF-01`): verify `vertebra-sqlite-sync` `point_select_1` latency via `tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory:` does not regress after `ch04:t04` + `ch04:t07`, and record observed sync/async numbers in `## Notes & Discoveries`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Async query, DML, tx, error propagation, and active cancellation | `test_driver.py` | All async SQLite methods resolve cleanly, cancel running queries via `sqlite3_interrupt`, and raise identical Python exception subclasses on SQL or closed-client errors. |
| Column-name cache & presized cursor/pipeline results (`t04` + `t07`) | `test_cursor.py`, `test_pipeline.py` | Repeated `SELECT *`, DDL invalidation, and empty/multi-statement sync/async pipelines return exact expected results. |
| Stub conformance & `point_select_1` latency check | `mypy.stubtest`, `tools.benchmarks.adapters.sql` | `mypy.stubtest vertebra._sqlite` exits `0` and `point_select_1` shows no regression. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --locked -q
make dev-ext EXT=sqlite
uv run --no-sync python -m mypy.stubtest vertebra._sqlite
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_cursor.py src/py/tests/unit/db/adapters/sqlite/test_driver.py src/py/tests/unit/db/adapters/sqlite/test_pipeline.py -q --tb=short
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --iterations 200 --warmup 20 --no-external
```

## Acceptance Criteria

- [ ] Zero `spawn_rust_db_task_with_attr_and_cancel` + inner `spawn_blocking` double hand-offs remain in `vertebra-sqlite/src/client.rs` or `cursor.rs`, and all migrated methods use `spawn_blocking_completion_with_cancel` with `SQLITE_COMPLETION_DRAINER_ATTR` preserving `cancel_pool.cancel_operation(op_id)`.
- [ ] `make dev-ext EXT=sqlite`, `cargo test -p vertebra-sqlite`, `mypy.stubtest vertebra._sqlite`, and the SQLite cursor/driver/pipeline pytest suites pass.
- [ ] SQLite `point_select_1` latency sanity check shows no regression and numbers are logged in `## Notes & Discoveries`.

## Notes & Discoveries

- Record post-change `vertebra-sqlite-sync` and `vertebra-sqlite-async` `point_select_1` medians here upon execution.
