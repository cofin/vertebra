---
type: Task
id: "ch04:t07"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Migrate SQLite async client and cursor to 2-hop blocking helper"
description: "Replace every nested async-task-plus-spawn_blocking hand-off in AsyncSQLiteClient and AsyncSQLiteCursor with spawn_blocking_completion_with_cancel, then rebuild _sqlite and run the SQLite stubtest, pytest, and point_select_1 checks."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch04:t04"
  - "ch04:t06"
read_set:
  - "src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient"
  - "src/rs/vertebra-sqlite/src/client.rs::spawn_single_call"
  - "src/rs/vertebra-sqlite/src/cursor.rs::spawn_statement"
  - "src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel"
  - "src/py/tests/unit/db/adapters/sqlite/test_driver.py::test_sqlite_driver_cursor_backed_query_results"
  - "src/py/tests/unit/db/adapters/sqlite/test_pipeline.py:1-50"
files:
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_pipeline.py
estimated_loc: 180
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 833dc3ee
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

Every async SQLite call wraps `tokio::task::spawn_blocking(...)` inside an async block passed to `spawn_rust_db_task_with_attr_and_cancel`: thirteen sites in `AsyncSQLiteClient` (`client.rs`) and one in `AsyncSQLiteCursor::spawn_statement` (`cursor.rs`)[^sqlite-client][^sqlite-cursor]. This task moves each site to `spawn_blocking_completion_with_cancel` from `ch04:t06`, which runs the work in one blocking job, and keeps `sqlite3_interrupt` cancellation through `cancel_pool.cancel_operation(op_id)`.

This task is also the SQLite rebuild checkpoint: it runs `make dev-ext EXT=sqlite`, `mypy.stubtest vertebra._sqlite`, the SQLite pytest modules (including the tests `ch04:t04` wrote), and the `point_select_1` comparison.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient` — the `#[pymethods]` block: `execute`, `execute_many`, `execute_script`, `execute_pipeline`, `select_to_arrow`, `load_from_arrow`, `backup_to`, `restore_from`, `begin`, `commit`, `rollback`, `close`, and any async method `ch03:t10` adds.
- `src/rs/vertebra-sqlite/src/client.rs::spawn_single_call` — the shared single-statement helper and the `SQLITE_COMPLETION_DRAINER_ATTR` constant it passes.
- `src/rs/vertebra-sqlite/src/cursor.rs::spawn_statement` — the cursor hand-off: `ExecutingGuard` travels through the work result, and `on_cancel` clears cursor state when `cancel_settled` is unset.
- `src/rs/vertebra-core/src/py_async.rs::spawn_rust_task_with_attr_and_cancel` — the helper in use today, next to `spawn_blocking_completion_with_cancel` (same `map_ok`, `map_err`, `on_cancel`, `attr_name` parameters; `work: FnOnce() -> Result<T, E>` in place of a future).
- `src/py/tests/unit/db/adapters/sqlite/test_driver.py::test_sqlite_driver_cursor_backed_query_results` — the `mode` parametrization and `settle` usage for the new test.
- `src/py/tests/unit/db/adapters/sqlite/test_pipeline.py:1-50` — `test_sqlite_pipeline_exit_contract` (runs unchanged).

## Contracts & Edge Cases

- In `client.rs` and `cursor.rs`, replace the `spawn_rust_db_task_with_attr_and_cancel` import with `spawn_blocking_completion_with_cancel` from `vertebra_db::py_async`.
- Every `spawn_rust_db_task_with_attr_and_cancel(py, async move { tokio::task::spawn_blocking(move || WORK).await.map_err(|e| SqliteClientError::operational(e.to_string()))? }, map_ok, map_err, on_cancel, SQLITE_COMPLETION_DRAINER_ATTR)` call becomes:

  ```rust
  spawn_blocking_completion_with_cancel(
      py,
      move || WORK,
      map_ok,
      |py, err| err.into_py_err(py),
      move || {
          cancel_pool.cancel_operation(op_id);
      },
      SQLITE_COMPLETION_DRAINER_ATTR,
  )
  ```

  `WORK`, `map_ok`, `map_err`, and `on_cancel` keep their current bodies. The `JoinError` mapping goes away; the helper maps a panic in `WORK` to `TaskPanicError`.
- `AsyncSQLiteCursor::spawn_statement` passes this work closure and keeps its `map_ok`, `map_err`, and `on_cancel` closures unchanged:

  ```rust
  move || {
      let result = (|| {
          if begin && !pool.in_transaction() {
              pool.begin_with_op_id(op_id, "IMMEDIATE".to_string())?;
          }
          run(&pool, op_id)
      })();
      match result {
          Ok(outcome) => Ok((outcome, guard)),
          Err(err) => Err((err, guard)),
      }
  }
  ```

- After the change, `rg -n "spawn_rust_db_task_with_attr_and_cancel|tokio::task::spawn_blocking" src/rs/vertebra-sqlite/src/client.rs src/rs/vertebra-sqlite/src/cursor.rs` returns nothing.
- Edge cases: SQLite errors keep their Python classes (`OperationalError`, `IntegrityError`, `ProgrammingError`, `InterfaceError` on a closed client). Cancelling the awaitable, or dropping it without awaiting, runs `on_cancel` once and interrupts the running statement. A cancelled cursor statement clears its result.
- **`point_select_1` check**: capture once before `make dev-ext EXT=sqlite` (the installed `_sqlite` predates `ch04:t04`) and once after. The task passes when the `vertebra-sqlite-sync` and `vertebra-sqlite-async` `point_select_1` medians after the rebuild are at most `1.10` times the medians before it. Record all four medians under `## Notes & Discoveries`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Cancellation interrupts and the client recovers | `src/py/tests/unit/db/adapters/sqlite/test_driver.py`, `test_async_sqlite_cancelled_query_interrupts_and_recovers` | `asyncio.create_task(driver.execute_tuples("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"))`, `await asyncio.sleep(0.05)`, `task.cancel()`; awaiting the task raises `asyncio.CancelledError`; `await asyncio.wait_for(driver.execute_tuples("SELECT 1"), 5)` returns `[(1,)]`. |
| Unawaited drop interrupts | `test_driver.py`, `test_async_sqlite_unawaited_call_does_not_block_later_queries` | Call `AsyncSQLiteClient(":memory:").fetch_value(<the endless CTE>)` without awaiting, delete the awaitable, and assert `await asyncio.wait_for(client.fetch_value("SELECT 1"), 5) == 1`. |
| Existing async driver behavior | `test_driver.py` | The module passes unchanged apart from the two added tests. |
| Cursor and pipeline results (`ch04:t04` + this task) | `src/py/tests/unit/db/adapters/sqlite/test_cursor.py`, `test_pipeline.py` | Both modules pass against the rebuilt extension. |
| Stub conformance | `mypy.stubtest` | `mypy.stubtest vertebra._sqlite` exits `0`. |
| `point_select_1` | `tools.benchmarks.adapters.sql` | Medians after the rebuild are at most `1.10` times the medians before it. |

## Verification

```bash
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --iterations 200 --warmup 20 --no-external --output /tmp/vtb_sqlite_before.json
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --all-targets --locked -- -D warnings
rg -n "spawn_rust_db_task_with_attr_and_cancel|tokio::task::spawn_blocking" src/rs/vertebra-sqlite/src/client.rs src/rs/vertebra-sqlite/src/cursor.rs
make dev-ext EXT=sqlite
uv run --no-sync python -m mypy.stubtest vertebra._sqlite
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_cursor.py src/py/tests/unit/db/adapters/sqlite/test_driver.py src/py/tests/unit/db/adapters/sqlite/test_pipeline.py -q --tb=short
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --iterations 200 --warmup 20 --no-external --output /tmp/vtb_sqlite_after.json
rm -f /tmp/vtb_sqlite_before.json /tmp/vtb_sqlite_after.json
```

The `rg` command prints nothing.

## Acceptance Criteria

- [ ] No `spawn_rust_db_task_with_attr_and_cancel` call and no `tokio::task::spawn_blocking` call remains in `vertebra-sqlite/src/client.rs` or `cursor.rs`; every async method uses `spawn_blocking_completion_with_cancel` with `SQLITE_COMPLETION_DRAINER_ATTR` and `cancel_pool.cancel_operation(op_id)`.
- [ ] `cargo test -p vertebra-sqlite`, Clippy, `make dev-ext EXT=sqlite`, `mypy.stubtest vertebra._sqlite`, and the SQLite cursor, driver, and pipeline pytest modules pass.
- [ ] The `point_select_1` medians meet the `1.10` bound and are recorded under `## Notes & Discoveries`.

## Notes & Discoveries

- Record the before and after `vertebra-sqlite-sync` and `vertebra-sqlite-async` `point_select_1` medians here.

SQLite point_select_1 debug medians over 200 iterations after 20 warmups are 5.542 to 5.833 µs sync and 51.167 to 44.063 µs async. Both ratios are below 1.10.
