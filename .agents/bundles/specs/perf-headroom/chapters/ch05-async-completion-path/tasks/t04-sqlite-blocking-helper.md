---
type: Task
id: "perf-headroom:ch05:t04"
chapter_id: ch05-async-completion-path
title: SQLite sites use the blocking helper
description: Twelve AsyncSQLiteClient spawn sites and AsyncSQLiteCursor::spawn_statement run their closures through spawn_blocking_db_task_with_attr_and_cancel with unchanged cancellation and error classes; close keeps its current spawn.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t02", "perf-headroom:ch05:t13"]
read_set:
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
  - src/rs/vertebra-sqlite/src/worker.rs
  - src/rs/vertebra-db/src/py_async.rs
files:
  - src/rs/vertebra-sqlite/src/client.rs
  - src/rs/vertebra-sqlite/src/cursor.rs
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
  - src/rs/vertebra-sqlite/tests/sqlite_client.rs
estimated_loc: 190
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient
    title: "Async client spawn sites"
  - id: sqlite-cursor
    resource: repo:src/rs/vertebra-sqlite/src/cursor.rs::AsyncSQLiteCursor
    title: "Async cursor spawn_statement and ExecutingGuard"
  - id: sqlite-worker
    resource: repo:src/rs/vertebra-sqlite/src/worker.rs::SqlitePool
    title: "cancel_operation, run_flagged_op, and the bounded cancelled-id set"
tags: [async, sqlite, pyo3]
---

# ch05:t04 — SQLite Sites Use the Blocking Helper

## Objective & Scope Boundary

Convert the 13 SQLite async spawn sites listed in the chapter spec's Site inventory to `spawn_blocking_db_task_with_attr_and_cancel` (R5.2).[^sqlite-client] SQLite already uses the custom-cancel helper, so every site keeps its `on_cancel`.

`AsyncSQLiteClient::close` stays on `spawn_rust_db_task_with_attr_and_cancel`. Its work calls `pool.close()` with no op-id check, so today a cancelled or unawaited `close()` still closes the pool. The helper's skip would leave it open.

Out of scope: worker code, result builders (t09), and sync paths. If t02 reverted the helper, this task completes without a change and records that.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/client.rs` — `impl AsyncSQLiteClient`: `spawn_single_call`, and the `#[pymethods]` `execute`, `execute_many`, `execute_script`, `execute_pipeline`, `select_to_arrow`, `load_from_arrow`, `backup_to`, `restore_from`, `begin`, `commit`, `rollback`, `close`.
- `src/rs/vertebra-sqlite/src/cursor.rs` — `AsyncSQLiteCursor::spawn_statement`, `ExecutingGuard` and its `Drop`.[^sqlite-cursor]
- `src/rs/vertebra-sqlite/src/worker.rs` — `SqlitePool::cancel_operation`, `InterruptState::{cancel_op, begin_op}`, `run_flagged_op`, `MAX_CANCELLED_OP_IDS`.[^sqlite-worker]

## Contracts & Edge Cases

- Client sites: `work` is the body of today's `spawn_blocking` closure. `finish` is `|joined| joined.unwrap_or_else(|msg| Err(SqliteClientError::operational(msg)))`. `map_ok`, `map_err`, and `on_cancel` stay as they are.
- `spawn_statement`: `work` runs the optional `begin_with_op_id` and `run`. `finish` captures `guard` and returns `Ok((outcome, guard))` or `Err((err, guard))`; a panic becomes `Err((SqliteClientError::operational(msg), guard))`. The mapper, error mapper, and `on_cancel` stay as they are.
- `spawn_single_call` keeps its `last_rowid` store in `map_ok`.
- Return types stay `PyResult<Bound<'py, TaskAwaitable>>`. `spawn_rust_db_task_with_attr_and_cancel` stays imported for `close`.
- Every converted site reaches `run_flagged_op` before any statement work, so a cancel before the closure starts ends as today: the statement never runs and awaiting raises `CancelledError`. The one internal difference is that the op id `cancel_operation` marked stays in the bounded cancelled set until evicted, because no `begin_op` consumes it. Op ids never repeat, and a cancel after completion leaves the same kind of mark today.
- A skipped cursor statement drops `finish`, and with it `ExecutingGuard`, on the blocking thread. The guard's `Drop` clears an unsettled result and releases the in-flight flag no later than today's drain of the discarded completion. `CursorState` uses a `parking_lot` mutex, so the drop needs no GIL.

## Test Matrix

Run these on the current build first, so they pin today's behaviour.

| Test | Pins |
| --- | --- |
| `test_async_single_call_cancel_recovers` | In-flight cancel interrupts, keeps `last_statement_rowid`, and the client serves the next query |
| `test_async_cursor_cancelled_execute_clears_result_and_releases_cursor` | Cursor cancel clears the result and frees the cursor |
| Rust `test_run_pre_cancelled_op_does_not_execute`, `test_run_live_op_cancellation_interrupts_statement`, `test_cancel_of_finished_op_leaves_later_ops_alone` | Op-id cancellation at each moment |
| `src/py/tests/unit/db/adapters/sqlite` suite | Results and error classes of every converted method, and `close` |

This task runs `sqlite/test_cursor.py` and does not edit it. The file contains `from __future__ import annotations`; a test added to it first drops that import, quotes forward references, and runs Mypy on the file plus its tests.

## Verification

```bash
source .tmp/bench-env.sh
export PYTHONHOME="$("$PYO3_PYTHON" -c 'import sys; print(sys.base_prefix)')"
export PYTHONPATH="$PWD/src/py:$("$PYO3_PYTHON" -c 'import os, site; print(os.pathsep.join(site.getsitepackages()))')"
export LD_LIBRARY_PATH="$("$PYO3_PYTHON" -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd src/rs && cargo clippy -q -p vertebra-sqlite --all-targets -- -D warnings)
(cd src/rs && cargo test -q -p vertebra-sqlite)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-sqlite/Cargo.toml
uv run --no-sync python -m mypy.stubtest vertebra._sqlite
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Benchmark: `uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --no-external --iterations 2000 --warmup 200 --output .tmp/bench/ch05/sqlite-<before|after>-<n>.json`, five alternating runs per the chapter spec's Environment and measurement section. Record async `point_select_1` and `multi_row_select_10` medians, then run `compare --candidate <after> --baseline <before>`.

Keep rule: the conversion stays only if the async `point_select_1` median improves by more than the spread, the larger of the two sides' maximum minus minimum across the five runs. Otherwise revert, keep the tests, and record the result.

## Acceptance Criteria

- `rg -n 'tokio::task::spawn_blocking' src/rs/vertebra-sqlite/src` lists only the line in `AsyncSQLiteClient::close`.
- Every listed test passes before and after the change.
- The commit body lists five before and after medians for both cases.

[^sqlite-client]: repo:src/rs/vertebra-sqlite/src/client.rs::AsyncSQLiteClient
[^sqlite-cursor]: repo:src/rs/vertebra-sqlite/src/cursor.rs::AsyncSQLiteCursor
[^sqlite-worker]: repo:src/rs/vertebra-sqlite/src/worker.rs::SqlitePool
