---
type: Task
id: "ch04:t01"
chapter_id: ch04-postgres-and-oracle
title: "Forward timeout and parameter_oids through Postgres execute_many (#453)"
description: "Accept parameter_oids and timeout on SyncPostgresCursor.executemany and AsyncPostgresCursor.executemany and forward them from SyncPostgreSQLDriver.execute_many and AsyncPostgreSQLDriver.execute_many."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-postgres/src/cursor.rs:355-375"
  - "src/rs/vertebra-postgres/src/cursor.rs:561-675"
  - "src/rs/vertebra-postgres/src/cursor.rs:827-888"
  - "src/rs/vertebra-postgres/src/cursor.rs:1869-1965"
  - "src/py/vertebra/db/adapters/postgres/driver.py:702-735"
  - "src/py/vertebra/db/adapters/postgres/driver.py:1664-1698"
  - "src/py/vertebra/_postgres.pyi:323-328"
  - "src/py/vertebra/_postgres.pyi:670-676"
files:
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/py/vertebra/db/adapters/postgres/driver.py
  - src/py/vertebra/_postgres.pyi
tests:
  - src/py/tests/unit/db/adapters/postgres/test_cursor.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/ports.py
estimated_loc: 140
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: pg-cursor
    resource: repo:src/rs/vertebra-postgres/src/cursor.rs::SyncPostgresCursor.executemany
    title: "Native sync and async Postgres cursor executemany"
  - id: pg-driver
    resource: repo:src/py/vertebra/db/adapters/postgres/driver.py::SyncPostgreSQLDriver.execute_many
    title: "Python sync and async Postgres driver execute_many"
tags:
  - postgres
  - cursor
  - execute-many
completed_at: 2026-12-16T01:20:29Z
blocked_reason: null
---

# Task ch04:t01 — Forward timeout and parameter_oids through Postgres execute_many (#453)

## Objective & Scope Boundary

Thread `parameter_oids` and `timeout` from `SyncPostgreSQLDriver.execute_many` and `AsyncPostgreSQLDriver.execute_many`[^pg-driver] into native `SyncPostgresCursor.executemany` and `AsyncPostgresCursor.executemany`[^pg-cursor], updating `src/py/vertebra/_postgres.pyi`. Covers GitHub issue `#453` only.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/cursor.rs:355-375` (`prepare_statement_call`, `extract_strict_opt_f64`, `CommandBudget::validate_optional_seconds`)
- `src/rs/vertebra-postgres/src/cursor.rs:561-675` (`prepare_param_batches`, `run_executemany_cancellable` across both `CursorSource::Session` and `CursorSource::Pool`)
- `src/rs/vertebra-postgres/src/cursor.rs:827-888` (`SyncPostgresCursor.executemany`)
- `src/rs/vertebra-postgres/src/cursor.rs:1869-1965` (`AsyncPostgresCursor.executemany`)
- `src/py/vertebra/db/adapters/postgres/driver.py:702-735` (`SyncPostgreSQLDriver.execute_many`)
- `src/py/vertebra/db/adapters/postgres/driver.py:1664-1698` (`AsyncPostgreSQLDriver.execute_many`)
- `src/py/vertebra/_postgres.pyi:323-328` and `src/py/vertebra/_postgres.pyi:670-676`

## Contracts & Edge Cases

- Add `#[pyo3(signature = (sql, seq_of_params, *, parameter_oids = None, timeout = None))]` to both `SyncPostgresCursor.executemany` and `AsyncPostgresCursor.executemany`.
- Parse `timeout` via `extract_strict_opt_f64` and `CommandBudget::validate_optional_seconds` (followed by `CommandBudget::start_from_duration`) before dispatching batches so invalid or expired timeouts fail fast and the cumulative command budget spans all parameter sets in the batch.
- Validate `parameter_oids` once against the compiled plan/first batch via `extract_cursor_parameters` (preserving `0` / explicit OIDs per positional position across all sets in `param_batches`), rejecting mismatched lengths before network I/O.
- Wire `budget` and `parameter_oids` into both branches of `run_executemany_cancellable`:
  - `CursorSource::Session`: pass `parameter_oids.as_deref()` and `budget` into `session.query_as_with_generation_and_budget(...)`.
  - `CursorSource::Pool`: wrap each leased `lease.query(&sql_owned, params, parameter_oids.as_deref())` with `lease.enter_session_command_deadline(budget.deadline())`, retiring the lease if `dl_guard.timed_out()` or `lease.is_closed()`.
- Validate `timeout` and `parameter_oids` even when `seq_of_params` / `parameter_sets` is empty: in `cursor.executemany` run timeout and OID validation before returning `0` on empty `param_batches`; in `SyncPostgreSQLDriver.execute_many` and `AsyncPostgreSQLDriver.execute_many` pop `timeout` and `parameter_oids` before the empty-batch check and validate/reject invalid `timeout` or `parameter_oids` before returning `0`.
- Update `SyncPostgreSQLDriver.execute_many` and `AsyncPostgreSQLDriver.execute_many` to pass both kwargs to `cursor.executemany(annotated_sql, parameter_sets, parameter_oids=parameter_oids, timeout=timeout)`.
- Update `SyncPostgresCursor.executemany` and `AsyncPostgresCursor.executemany` stubs in `src/py/vertebra/_postgres.pyi`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/postgres/test_cursor.py` with `@pytest.mark.parametrize("is_async", [False, True])` tests:
  - Explicit `parameter_oids` propagate to Parse wire frames for every batch item across both session-backed and pool-backed cursors, and mismatched `parameter_oids` length raises before executing SQL (including on empty `seq_of_params` / `parameter_sets`).
  - Positive `timeout` enforces a batch `CommandBudget` deadline (`QueryTimeoutError` on slow server) on both session-backed and pool-backed cursors, while non-positive/NaN `timeout` raises `InterfaceError` / `ValueError` even when `parameter_sets` is empty.
  - Both `SyncPostgreSQLDriver.execute_many` and `AsyncPostgreSQLDriver.execute_many` forward `timeout` and `parameter_oids` end-to-end.

## Verification

```bash
make dev-ext EXT=postgres && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres && uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/driver.py src/py/vertebra/_postgres.pyi src/py/tests/unit/db/adapters/postgres/test_cursor.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/driver.py src/py/vertebra/_postgres.pyi src/py/tests/unit/db/adapters/postgres/test_cursor.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- Issue `#453` criteria pass: `execute_many` and `executemany` enforce `timeout` and forward `parameter_oids` in both sync and async paths.
- `make dev-ext EXT=postgres`, `ruff`, `mypy`, and `test_cursor.py` pass with zero errors.
