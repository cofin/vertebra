---
type: Task
id: "perf-headroom:ch05:t05"
chapter_id: ch05-async-completion-path
title: DuckDB query path uses the blocking helper
description: AsyncDuckDBClient spawn_cancellable runs its closure through spawn_blocking_db_task_with_attr_and_cancel, with interrupt-on-cancel moved into the cancel callback; spawn_blocking_op and close keep today's path.
status: stable
state: pending
priority: P2
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t02", "perf-headroom:ch05:t13"]
read_set:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/cursor.rs
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
files:
  - src/rs/vertebra-duckdb/src/client.rs
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
estimated_loc: 130
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: duckdb-client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs::AsyncDuckDBClient
    title: "Async client spawn sites"
  - id: duckdb-guard
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::CancelOnDropGuard
    title: "Interrupt on drop, interrupt_matching, and register_cancel_flag"
  - id: duckdb-cursor
    resource: repo:src/rs/vertebra-duckdb/src/cursor.rs::AsyncDuckDBCursor
    title: "Cursor spawn site that stays on the abort path"
tags: [async, duckdb, pyo3]
---

# ch05:t05 — DuckDB Query Path Uses the Blocking Helper

## Objective & Scope Boundary

Convert `AsyncDuckDBClient::spawn_cancellable`, the one DuckDB site in the chapter spec's Site inventory (R5.2).[^duckdb-client] Every async client method that runs a statement goes through it: `execute`, `execute_many`, `select_to_arrow`, `stream_arrow_batches`, `load_from_arrow`, `begin`, `commit`, `rollback`, `rollback_to_savepoint`, and, through `spawn_single_call`, `fetch_rows`, `fetch_dicts`, `fetch_value`, and `execute_dml`. Its work runs `DuckDBInner::execute`, which returns before touching the connection when the cancel flag is set. Today an abort interrupts the statement by dropping a `CancelOnDropGuard`.[^duckdb-guard] With the helper, the cancel callback calls `interrupt_matching` directly, and the helper's skip keeps work that was cancelled before it started from running.

`spawn_blocking_op` (`savepoint`, `release_savepoint`) and `close` stay on `spawn_rust_db_task_with_attr`: their work has no cancel check. `AsyncDuckDBCursor::spawn_statement` stays as it is.[^duckdb-cursor] Its abort drops the cursor's `ExecutingGuard` at once; with the helper, a re-execute right after a cancel would raise `cursor is already executing`.

ch02 edits `client.rs` first; read its current state. If t02 reverted the helper, this task completes without a change and records that.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/client.rs` — `impl AsyncDuckDBClient`: `spawn_cancellable`, `spawn_single_call`, and the `impl_duckdb_client_pymethods!(AsyncDuckDBClient, ...)` block.
- `src/rs/vertebra-duckdb/src/inner.rs` — `CancelOnDropGuard`, `DuckDBInner::{register_cancel_flag, interrupt_matching, interrupt_all}`, and `execute`'s two flag checks.
- `src/py/tests/unit/db/adapters/duckdb/test_cursor.py` — the `test_duckdb_async_single_call_*` tests.

## Contracts & Edge Cases

- `spawn_cancellable`: register the flag as today. `work` is `move || work(inner, cancel_flag)`. `finish` maps `Err(msg)` to `Err(DuckDBClientError::Operational(msg))` and passes `Ok(res)` through as `res`. `on_cancel` is `move || cancel_inner.interrupt_matching(&cancel_for_cb)` on clones of the two `Arc`s. `CancelOnDropGuard` is no longer used in `client.rs`, so its import there goes; the cursor still uses it.
- `spawn_cancellable`, `spawn_single_call`, and every `#[pymethods]` entry listed in the objective change their return type from `PyResult<TaskAwaitable>` to `PyResult<Bound<'py, TaskAwaitable>>`. These methods sit in the macro's `extra` block, which passes them through unchanged, so naming `'py` works. The Python type is unchanged, so `vertebra/_duckdb.pyi` does not change.
- `spawn_blocking_op`, `savepoint`, `release_savepoint`, `close`, `__aenter__`, and `__aexit__` keep `spawn_rust_db_task_with_attr` and `PyResult<TaskAwaitable>`.
- `register_cancel_flag` prunes flags whose `Arc` count drops to 1. The pending `on_cancel` now holds a clone until the awaitable and its canceller are collected, so a finished call's flag stays listed a little longer. `interrupt_all` sets it; no worker holds it, so nothing is interrupted.
- Cancel after the closure returns calls `interrupt_matching` on a flag no worker holds; nothing is interrupted.

## Test Matrix

`test_cursor.py` starts with `from __future__ import annotations`. Remove it first, quote any forward reference Mypy then reports, and run Mypy on the file plus its tests. Then add the two tests and run them on the current build, so they pin today's behaviour.

| Test | Assertion |
| --- | --- |
| `test_duckdb_async_single_call_cancel_interrupts_and_recovers` (new) | Client built with `max_connections=1`, so the next call needs the interrupted connection. `fetch_value("SELECT count(*) FROM range(10000000000)")` in a task; cancel after it starts; awaiting raises `CancelledError`; `await client.fetch_value("SELECT 1") == 1` within `asyncio.wait_for(..., 5)` |
| `test_duckdb_async_single_call_unawaited_drop_interrupts` (new) | Same `max_connections=1` client. Build the long `fetch_value` awaitable, let it start with `await asyncio.sleep(0.05)`, drop it unawaited, then `fetch_value("SELECT 1")` returns `1` within 5 s |
| Existing `test_duckdb_async_single_call_*` and `test_duckdb_async_native_cursor_*` | Pass unchanged |

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
uv run --no-sync ruff check src/py/tests/unit/db/adapters/duckdb/test_cursor.py
uv run --no-sync mypy src/py/tests/unit/db/adapters/duckdb/test_cursor.py
(cd src/rs && cargo clippy -q -p vertebra-duckdb --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-duckdb)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._duckdb
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Benchmark: `uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine duckdb --dsn :memory: --no-external --iterations 2000 --warmup 200 --output .tmp/bench/ch05/duckdb-<before|after>-<n>.json`, five alternating runs per the chapter spec's Environment and measurement section. Record async `point_select_1` medians.

Keep rule: DuckDB statement time after ch02 can exceed the two removed hand-offs by an order of magnitude, so the adapter capture may not resolve the gain. The conversion's benchmark is t02's pair for this shape: it stays only if the `blocking_helper_cancel` median t02 recorded improves on `nested_spawn_blocking_abort` by more than the spread, the larger of the two cases' maximum minus minimum across the five runs, and async `point_select_1` does not regress by more than its own spread. Otherwise revert the conversion, keep the two new tests, and record the result.

## Acceptance Criteria

- In `vertebra-duckdb/src`, `tokio::task::spawn_blocking` remains only in `AsyncDuckDBClient::{spawn_blocking_op, close}` and `AsyncDuckDBCursor::spawn_statement`.
- Both new tests pass before and after the change.
- The commit body lists five before and after medians and the t02 medians it relies on.

[^duckdb-client]: repo:src/rs/vertebra-duckdb/src/client.rs::AsyncDuckDBClient
[^duckdb-guard]: repo:src/rs/vertebra-duckdb/src/inner.rs::CancelOnDropGuard
[^duckdb-cursor]: repo:src/rs/vertebra-duckdb/src/cursor.rs::AsyncDuckDBCursor
