---
type: Task
id: "ch06:t12"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "Sybase pipeline() and load_from_arrow bulk ingestion (#479)"
description: "Implement SyncSybasePipeline and AsyncSybasePipeline and implement load_from_arrow on SyncSybaseDriver and AsyncSybaseDriver via batched parameterized inserts."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t11"
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:114-180"
  - "src/py/vertebra/db/adapters/db2/driver.py:488-510"
  - "src/py/vertebra/db/adapters/sybase/driver.py:197-245"
  - "src/py/vertebra/db/adapters/sybase/driver.py:392-404"
  - "src/py/vertebra/db/adapters/sybase/driver.py:478-525"
  - "src/py/vertebra/db/adapters/sybase/driver.py:675-685"
  - "src/py/vertebra/db/adapters/sybase/__init__.py:1-44"
files:
  - src/py/vertebra/db/adapters/sybase/pipeline.py
  - src/py/vertebra/db/adapters/sybase/driver.py
  - src/py/vertebra/db/adapters/sybase/__init__.py
tests:
  - src/py/tests/unit/db/adapters/sybase/test_driver.py
estimated_loc: 230
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: sybase-driver
    resource: "repo:src/py/vertebra/db/adapters/sybase/driver.py::SyncSybaseDriver"
    title: "Sybase sync and async Python drivers"
tags:
  - sybase
  - pipeline
  - arrow
  - python
completed_at: 2026-12-16T15:54:05Z
blocked_reason: null
---

# Task ch06:t12 — Sybase pipeline() and load_from_arrow bulk ingestion (#479)

## Objective & Scope Boundary

Add `SyncSybasePipeline` and `AsyncSybasePipeline` in `src/py/vertebra/db/adapters/sybase/pipeline.py` and replace the `NotSupportedError` stub in `SyncSybaseDriver.load_from_arrow` / `AsyncSybaseDriver.load_from_arrow` with Arrow RecordBatch/Table/ArrowCursor coercion into batched parameterized inserts[^sybase-driver]. Covers GitHub issue `#479`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/capabilities.py:114-180` (`SyncPipeline`, `AsyncPipeline`)
- `src/py/vertebra/db/adapters/db2/driver.py:488-510` (`load_from_arrow` via `_table_to_rows_and_cols` + `execute_many`)
- `src/py/vertebra/db/adapters/sybase/driver.py:197-245`, `392-404`, `478-525`, `675-685`
- `src/py/vertebra/db/adapters/sybase/__init__.py:1-44` (`__all__`, `lazy_exports`)

## Contracts & Edge Cases

- Create `src/py/vertebra/db/adapters/sybase/pipeline.py` exporting `SyncSybasePipeline` and `AsyncSybasePipeline`:
  - Queue `execute(sql, parameters=None)` and `select(sql, parameters=None)` operations cleanly with zero I/O until `results()` or `__exit__`/`__aexit__`.
  - When flushing, begin an outer transaction if `not self._driver.in_transaction` (committing on clean exit, rolling back on error), or open a nested `SAVE TRANSACTION <name>` savepoint via `savepoint()` (`rollback_to_savepoint()` on error; T-SQL/Sybase releases savepoints on outer commit).
  - Return ordered per-statement results (`int` rowcount for `execute`, `list[dict[str, Any]]` for `select`).
- In `src/py/vertebra/db/adapters/sybase/driver.py`:
  - Add `def pipeline(self) -> SyncSybasePipeline:` on `SyncSybaseDriver` and `def pipeline(self) -> AsyncSybasePipeline:` on `AsyncSybaseDriver`.
  - Implement `load_from_arrow` on `SyncSybaseDriver` and `AsyncSybaseDriver`: validate `table_name` (`allow_dots=True`) and `columns` (`allow_dots=False`), stream/coerce PyArrow `Table`, `RecordBatchReader`, `RecordBatch`, `ArrowCursor`, or row sequences via `_table_to_rows_and_cols` (or batching `RecordBatch` chunks via `to_pylist()` to bound memory), build `INSERT INTO {table_name} ({col_sql}) VALUES ({placeholders})`, and execute via `self.execute_many(sql, batch_rows)`, returning `0` on empty inputs.
- Export `SyncSybasePipeline` and `AsyncSybasePipeline` lazily in `src/py/vertebra/db/adapters/sybase/__init__.py`.

## Test Matrix

- Update `src/py/tests/unit/db/adapters/sybase/test_driver.py` (replacing the old `unsupported_bulk_load` expectation in `test_single_call_queries_arrow_and_unsupported_bulk_load` and adding `@pytest.mark.parametrize("mode", ["sync", "async"])` tests) verifying:
  - `pipeline()` executes batched `execute`/`select` statements in order, supports nested `savepoint`, and rolls back cleanly on failure.
  - `load_from_arrow` ingests PyArrow `Table`, `RecordBatch`, `ArrowCursor`, and empty inputs into `execute_many` with validated identifiers and returns total affected row count.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sybase/pipeline.py src/py/vertebra/db/adapters/sybase/driver.py src/py/vertebra/db/adapters/sybase/__init__.py src/py/tests/unit/db/adapters/sybase/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/sybase/pipeline.py src/py/vertebra/db/adapters/sybase/driver.py src/py/vertebra/db/adapters/sybase/__init__.py src/py/tests/unit/db/adapters/sybase/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/sybase/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Both `SyncSybaseDriver` and `AsyncSybaseDriver` satisfy `SyncPipelineCapable` / `AsyncPipelineCapable`.
- `load_from_arrow` ingests Arrow payloads via `execute_many` with identifier validation and returns inserted row counts.
- `ruff`, `mypy`, and `test_driver.py` pass with zero errors.

## Notes & Discoveries

- `SyncSybasePipeline` and `AsyncSybasePipeline` open outer transactions or `SAVE TRANSACTION <name>` savepoints lazily on first flush (`results()` or exit) and skip explicit savepoint release on clean nested exit because T-SQL/Sybase ASE releases savepoints on outer commit.
- `load_from_arrow` streams `pyarrow.RecordBatchReader`, `pyarrow.Table`, `__arrow_c_stream__`, `pyarrow.RecordBatch`, `ArrowCursor`, IPC bytes, and row sequences into parameterized `INSERT INTO ... VALUES (...)` batches via `execute_many`.
- Unit tests in `src/py/tests/unit/db/adapters/sybase/test_driver.py` use `_FakeSyncClient` / `_FakeAsyncClient` doubles (no live Sybase ASE server). Repo-wide `make lint-py` hits an unrelated pre-existing `PERF401` error in `src/py/tests/unit/db/adapters/datafusion/test_datafusion.py:375`; all Sybase target files pass `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest`.
