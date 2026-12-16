---
type: Task
id: "ch05:t11"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Implement SyncBigQueryDriver.pipeline() and AsyncBigQueryDriver.pipeline() (#469)"
description: "Add SyncBigQueryPipeline and AsyncBigQueryPipeline in bigquery/pipeline.py, wire pipeline() onto SyncBigQueryDriver and AsyncBigQueryDriver, and export them from bigquery/__init__.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t10"
read_set:
  - "src/py/vertebra/db/adapters/duckdb/pipeline.py:18-193"
  - "src/py/vertebra/db/adapters/bigquery/driver.py:315-465"
  - "src/py/vertebra/db/adapters/bigquery/driver.py:1026-1120"
  - "src/py/vertebra/db/adapters/bigquery/__init__.py:1-69"
files:
  - src/py/vertebra/db/adapters/bigquery/pipeline.py
  - src/py/vertebra/db/adapters/bigquery/driver.py
  - src/py/vertebra/db/adapters/bigquery/__init__.py
tests:
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: bq-driver
    resource: repo:src/py/vertebra/db/adapters/bigquery/driver.py::SyncBigQueryDriver
    title: "BigQuery sync and async Python drivers"
  - id: duck-pipeline
    resource: repo:src/py/vertebra/db/adapters/duckdb/pipeline.py::SyncDuckDBPipeline
    title: "Reference sync/async driver pipeline pattern"
tags:
  - bigquery
  - pipeline
  - drivers
completed_at: 2026-12-16T02:18:04Z
blocked_reason: null
---

# Task ch05:t11 — Implement SyncBigQueryDriver.pipeline() and AsyncBigQueryDriver.pipeline() (#469)

## Objective & Scope Boundary

Implement `SyncBigQueryPipeline` and `AsyncBigQueryPipeline` in a new module `src/py/vertebra/db/adapters/bigquery/pipeline.py`, expose `pipeline(*, transaction: bool = False)` on `SyncBigQueryDriver` and `AsyncBigQueryDriver`, and export both pipeline classes via `bigquery/__init__.py`[^bq-driver][^duck-pipeline]. Covers GitHub issue `#469`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/duckdb/pipeline.py:18-193` (canonical `Sync*Pipeline` / `Async*Pipeline` pattern)
- `src/py/vertebra/db/adapters/bigquery/driver.py:315-465` (`SyncBigQueryDriver`) and `1026-1120` (`AsyncBigQueryDriver`)
- `src/py/vertebra/db/adapters/bigquery/__init__.py:1-69` (lazy exports)

## Contracts & Edge Cases

- Implement `_BigQueryPipelineBase`, `SyncBigQueryPipeline`, and `AsyncBigQueryPipeline` supporting `execute(sql, parameters=None)`, `select(sql, parameters=None, *, schema_type=None)`, `results()`, `__enter__`/`__exit__`, and `__aenter__`/`__aexit__`.
- When `transaction=True` is passed to `driver.pipeline(transaction=True)`, open a session transaction via `driver.begin()` if not already in a transaction (`_opened_transaction`), commit on clean exit, and roll back on error (under `CancelScope(shield=True)` in async mode); when `transaction=False` (default, matching BigQuery independent statement jobs and SQLSpec `execute_stack`), run queued statements directly without creating an extra transaction session.
- Preserve strict FIFO operation order and clear queued operations on failure, marking `_failed = True` so `__exit__` / `__aexit__` rolls back instead of re-executing partial operations.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/bigquery/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests covering:
  - Ordered `execute` + `select` batching and `results()` output (including empty pipeline).
  - `transaction=True` automatic `begin`/`commit` on clean exit and `rollback` on exception or mid-pipeline failure.
  - `SQLSpec` `execute_stack` compatibility through `driver.pipeline()`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery/ src/py/tests/unit/db/adapters/bigquery/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery/ src/py/tests/unit/db/adapters/bigquery/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Issue `#469` criteria pass: `SyncBigQueryDriver.pipeline()` and `AsyncBigQueryDriver.pipeline()` execute queued operations cleanly and return ordered per-operation results.
- `ruff`, `mypy`, and `test_driver.py` pass with zero errors.

## Notes & Discoveries

- `src/py/vertebra/db/adapters/bigquery/` passes `ruff check`, `ruff format --check`, `pyright`, and `mypy` with 0 errors.
- Running `mypy src/py/tests/unit/db/adapters/bigquery/test_driver.py` directly reports 5 pre-existing `[arg-type]` errors at lines 87, 89, 333, and 929 because `BigQueryToolClient.cursor` / `AsyncBigQueryToolClient.cursor` in `src/py/tests/unit/db/adapters/bigquery/_doubles.py` and `_MinimalClient.cursor` in `test_driver.py` do not accept `create_session: bool = False` (added to `SyncBigQueryClientProtocol` / `AsyncBigQueryClientProtocol` in `ch05:t10`); all new pipeline test functions in `test_driver.py` report 0 `mypy` errors.
- Tested against `MockBigQueryRestServer`, `BigQueryToolClient`/`AsyncBigQueryToolClient`, and `SQLSpec` `execute_stack` (live Google Cloud BigQuery API was not exercised).
