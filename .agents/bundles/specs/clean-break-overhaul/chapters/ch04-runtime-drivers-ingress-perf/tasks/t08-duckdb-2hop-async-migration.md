---
type: Task
id: "ch04:t08"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Migrate DuckDB async client and cursor to 2-hop blocking helper"
description: "Move AsyncDuckDBClient (spawn_cancellable, spawn_blocking_op, close) and AsyncDuckDBCursor::spawn_statement from an async Tokio task that awaits spawn_blocking to spawn_blocking_completion_with_cancel and spawn_blocking_completion, delete CancelOnDropGuard, then rebuild _duckdb and run the DuckDB stubtest and pytest checks."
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
  - "src/rs/vertebra-duckdb/src/client.rs::spawn_cancellable"
  - "src/rs/vertebra-duckdb/src/client.rs::spawn_blocking_op"
  - "src/rs/vertebra-duckdb/src/client.rs::spawn_single_call"
  - "src/rs/vertebra-duckdb/src/client.rs::AsyncDuckDBClient"
  - "src/rs/vertebra-duckdb/src/cursor.rs::spawn_statement"
  - "src/rs/vertebra-duckdb/src/cursor.rs::AsyncDuckDBCursor"
  - "src/rs/vertebra-duckdb/src/inner.rs::interrupt_matching"
  - "src/rs/vertebra-duckdb/src/inner.rs::CancelOnDropGuard"
  - "src/rs/vertebra-duckdb/src/lib.rs::DUCKDB_COMPLETION_DRAINER_ATTR"
  - "src/py/tests/unit/db/adapters/duckdb/test_driver.py::test_duckdb_driver_queries_take_no_lease_and_cache_no_statement"
  - "src/py/tests/unit/db/adapters/duckdb/test_cursor.py::test_duckdb_native_cursor_statement_outcomes"
files:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/lib.rs
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
estimated_loc: 170
plan_revision: 4
plan_commit: ea74084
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

`AsyncDuckDBClient::spawn_cancellable`, `spawn_blocking_op`, `close`, and `AsyncDuckDBCursor::spawn_statement` each pass `spawn_rust_db_task_with_attr` an async block that awaits `tokio::task::spawn_blocking`, and interrupt DuckDB through `CancelOnDropGuard` when that async task is dropped[^duckdb-client][^duckdb-cursor]. This task moves the four sites to the `ch04:t06` helpers, which run the work in one blocking job, and interrupts through an explicit `on_cancel` closure that calls `DuckDBInner::interrupt_matching`.

This task is also the DuckDB rebuild checkpoint: it runs `make dev-ext EXT=duckdb`, `mypy.stubtest vertebra._duckdb`, and the DuckDB pytest modules, including the tests `ch04:t01` and `ch04:t02` wrote.

Out of scope: `AsyncDuckDBClient::__aenter__` (it does no blocking work and keeps `spawn_rust_db_task_with_attr`), and the Python adapter.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/client.rs::spawn_cancellable` — registers `cancel_flag`, builds `CancelOnDropGuard`, awaits `spawn_blocking(move || work(inner, cancel_flag))`; returns `PyResult<TaskAwaitable>`.
- `src/rs/vertebra-duckdb/src/client.rs::spawn_blocking_op` — non-cancellable helper used by `savepoint` and `release_savepoint`.
- `src/rs/vertebra-duckdb/src/client.rs::spawn_single_call` — delegates to `spawn_cancellable`.
- `src/rs/vertebra-duckdb/src/client.rs::AsyncDuckDBClient` — the `impl_duckdb_client_pymethods!(AsyncDuckDBClient, ...)` block: every method that calls `spawn_cancellable` or `spawn_single_call` (including the async methods `ch03:t13` adds), plus `close`, `__aenter__`, `__aexit__`.
- `src/rs/vertebra-duckdb/src/cursor.rs::spawn_statement` — cursor hand-off carrying `ExecutingGuard` through the work result.
- `src/rs/vertebra-duckdb/src/cursor.rs::AsyncDuckDBCursor` — the `#[pymethods]` that return the `spawn_statement` awaitable.
- `src/rs/vertebra-duckdb/src/inner.rs::interrupt_matching` — sets the flag and calls `worker.interrupt_if_matching` on every worker; a flag whose statement has finished matches no worker.
- `src/rs/vertebra-duckdb/src/inner.rs::CancelOnDropGuard` — struct, `new`, `mark_completed`, and `Drop`; used only by `client.rs` and `cursor.rs`.
- `src/rs/vertebra-duckdb/src/lib.rs::DUCKDB_COMPLETION_DRAINER_ATTR` — the drainer attribute constant, and the crate doc comment at the top of the file naming `spawn_rust_db_task_with_attr`.
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py::test_duckdb_driver_queries_take_no_lease_and_cache_no_statement` and `src/py/tests/unit/db/adapters/duckdb/test_cursor.py::test_duckdb_native_cursor_statement_outcomes` — fixture and parametrization style for the new tests.

## Contracts & Edge Cases

- **Imports**: `client.rs` imports `spawn_blocking_completion`, `spawn_blocking_completion_with_cancel`, `spawn_rust_db_task_with_attr` (still used by `__aenter__`), and `TaskAwaitable` from `vertebra_db::py_async`; `cursor.rs` replaces `spawn_rust_db_task_with_attr` with `spawn_blocking_completion_with_cancel`. Both drop `CancelOnDropGuard` from their `crate::inner` import.
- **`spawn_cancellable`** becomes `fn spawn_cancellable<'py, T, W, M>(&self, py: Python<'py>, work: W, map_ok: M) -> PyResult<Bound<'py, TaskAwaitable>>` with the same bounds on `T`, `W`, `M`:

  ```rust
  let inner = Arc::clone(&self.inner);
  let cancel_flag = inner.register_cancel_flag();
  let cancel_inner = Arc::clone(&inner);
  let cancel_flag_for_cancel = Arc::clone(&cancel_flag);
  spawn_blocking_completion_with_cancel(
      py,
      move || work(inner, cancel_flag),
      map_ok,
      |py, err| err.into_py_err(py),
      move || cancel_inner.interrupt_matching(&cancel_flag_for_cancel),
      DUCKDB_COMPLETION_DRAINER_ATTR,
  )
  ```

- **`spawn_single_call`** and every `#[pymethods]` function that returns the result of `spawn_cancellable` or `spawn_single_call` take `py: Python<'py>` and return `PyResult<Bound<'py, TaskAwaitable>>`. The Python-visible type is unchanged, so `_duckdb.pyi` needs no edit.
- **`spawn_blocking_op`** keeps its signature and calls `spawn_blocking_completion(py, move || work(inner), map_ok, |py, err| err.into_py_err(py), DUCKDB_COMPLETION_DRAINER_ATTR)`.
- **`AsyncDuckDBClient::close`** keeps its signature and calls `spawn_blocking_completion` with work `move || { inner.close_all(); Ok::<(), DuckDBClientError>(()) }`.
- **`AsyncDuckDBCursor::spawn_statement`** becomes `fn spawn_statement<'py, F>(slf: &Bound<'py, Self>, guard: ExecutingGuard, begin: bool, run: F) -> PyResult<Bound<'py, TaskAwaitable>>`. It keeps its `map_ok` and `map_err` closures and passes this work closure and the same `on_cancel` as `spawn_cancellable`:

  ```rust
  move || {
      let result = (|| {
          if begin && !inner.in_transaction.load(Ordering::Acquire) {
              inner.begin_tx(&cancel_flag)?;
          }
          run(&inner, &cancel_flag)
      })();
      match result {
          Ok(outcome) => Ok((outcome, guard)),
          Err(err) => Err((err, guard)),
      }
  }
  ```

  Its doc comment states that cancelling or dropping the awaitable interrupts the statement through `interrupt_matching`. The cursor `#[pymethods]` that return it adopt `Bound<'py, TaskAwaitable>`.
- **`inner.rs`**: delete `CancelOnDropGuard`, its `impl`, and its `Drop`.
- **`lib.rs`**: the crate doc comment names `vertebra_db::py_async::spawn_blocking_completion_with_cancel` in place of `spawn_rust_db_task_with_attr`.
- After the change, `rg -n "tokio::task::spawn_blocking|CancelOnDropGuard" src/rs/vertebra-duckdb/src` returns nothing.
- **Edge cases**: cancelling the awaited future or dropping the awaitable without awaiting runs `on_cancel` once and interrupts the matching worker; a cancel that arrives after the statement finished interrupts nothing; `DuckDBClientError` keeps its Python exception mapping; a panic in the work closure resolves the future with `TaskPanicError`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Cancellation interrupts and the client recovers | `src/py/tests/unit/db/adapters/duckdb/test_driver.py`, `test_async_duckdb_cancelled_query_interrupts_and_recovers` | `asyncio.create_task(driver.execute_tuples("SELECT max(random() * i) FROM range(100000000000) t(i)"))`, `await asyncio.sleep(0.1)`, `task.cancel()`; awaiting raises `asyncio.CancelledError`; `await asyncio.wait_for(driver.execute_tuples("SELECT 1"), 10)` returns `[(1,)]`. |
| Unawaited drop interrupts | `test_driver.py`, `test_async_duckdb_unawaited_call_does_not_block_later_queries` | `AsyncDuckDBClient(":memory:", max_connections=1).fetch_value(<the long query>)` is created and deleted without awaiting; `await asyncio.wait_for(client.fetch_value("SELECT 1"), 10) == 1`. |
| Async cursor cancellation clears the result | `src/py/tests/unit/db/adapters/duckdb/test_cursor.py`, `test_duckdb_async_cursor_cancelled_execute_clears_result` | Cancel `cursor.execute(<the long query>)` as a task; `cursor.description is None`; a following `await cursor.execute("SELECT 7 AS n")` then `await cursor.fetchall()` returns `[(7,)]`. |
| Statement reuse and config forwarding (`ch04:t01`, `ch04:t02`) | `test_driver.py`, `src/py/tests/unit/db/adapters/duckdb/test_config.py` | The tests those tasks added pass against the rebuilt `_duckdb`. |
| Existing async behavior | `test_driver.py`, `test_cursor.py` | Both modules pass. |
| Stub conformance | `mypy.stubtest` | `mypy.stubtest vertebra._duckdb` exits `0`. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --all-targets --locked -- -D warnings
rg -n "tokio::task::spawn_blocking|CancelOnDropGuard" src/rs/vertebra-duckdb/src
make dev-ext EXT=duckdb
uv run --no-sync python -m mypy.stubtest vertebra._duckdb
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_config.py src/py/tests/unit/db/adapters/duckdb/test_driver.py src/py/tests/unit/db/adapters/duckdb/test_cursor.py -q --tb=short
uv run --no-sync ruff check src/py/tests/unit/db/adapters/duckdb
```

The `rg` command prints nothing.

## Acceptance Criteria

- [ ] No `tokio::task::spawn_blocking` call remains in `vertebra-duckdb/src/client.rs` or `cursor.rs`.
- [ ] `spawn_cancellable`, `spawn_single_call`, and `AsyncDuckDBCursor::spawn_statement` use `spawn_blocking_completion_with_cancel` with `DUCKDB_COMPLETION_DRAINER_ATTR` and an `interrupt_matching` cancel closure; `spawn_blocking_op` and `close` use `spawn_blocking_completion`.
- [ ] `CancelOnDropGuard` is deleted and Clippy reports no dead code.
- [ ] `cargo test -p vertebra-duckdb`, `make dev-ext EXT=duckdb`, `mypy.stubtest vertebra._duckdb`, and the DuckDB config, driver, and cursor pytest modules pass.
