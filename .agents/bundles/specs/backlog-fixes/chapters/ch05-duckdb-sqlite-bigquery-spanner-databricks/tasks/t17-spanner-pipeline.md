---
type: Task
id: "ch05:t17"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Implement SyncSpannerDriver.pipeline() and AsyncSpannerDriver.pipeline() (#472)"
description: "Add SyncSpannerPipeline and AsyncSpannerPipeline in spanner/pipeline.py leveraging execute_batch_dml for consecutive DML operations and wire pipeline() on Spanner drivers."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t14"
read_set:
  - "src/py/vertebra/db/adapters/mssql/pipeline.py:19-100"
  - "src/py/vertebra/db/adapters/spanner/driver.py:429-595"
  - "src/py/vertebra/db/adapters/spanner/driver.py:1381-1540"
  - "src/py/vertebra/db/adapters/spanner/__init__.py:1-105"
files:
  - src/py/vertebra/db/adapters/spanner/pipeline.py
  - src/py/vertebra/db/adapters/spanner/driver.py
  - src/py/vertebra/db/adapters/spanner/__init__.py
tests:
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
estimated_loc: 195
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 09acc1c10
sources:
  - id: spanner-driver
    resource: repo:src/py/vertebra/db/adapters/spanner/driver.py::SyncSpannerDriver
    title: "Cloud Spanner sync and async Python drivers"
  - id: mssql-pipeline
    resource: repo:src/py/vertebra/db/adapters/mssql/pipeline.py::SyncMSSQLPipeline
    title: "Reference transactional pipeline with delayed commit"
tags:
  - spanner
  - pipeline
  - batch-dml
completed_at: 2026-12-16T14:50:12Z
blocked_reason: null
---

# Task ch05:t17 — Implement SyncSpannerDriver.pipeline() and AsyncSpannerDriver.pipeline() (#472)

## Objective & Scope Boundary

Implement `SyncSpannerPipeline` and `AsyncSpannerPipeline` in `src/py/vertebra/db/adapters/spanner/pipeline.py`, wire `pipeline(*, transaction: bool = True, transaction_tag: str | None = None, max_commit_delay_ms: int | None = None, exclude_txn_from_change_streams: bool = False)` onto `SyncSpannerDriver` and `AsyncSpannerDriver`, and export both classes from `spanner/__init__.py`[^spanner-driver][^mssql-pipeline]. Covers GitHub issue `#472`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mssql/pipeline.py:19-100` (transactional delayed-commit pipeline reference)
- `src/py/vertebra/db/adapters/spanner/driver.py:429-595` (`SyncSpannerDriver.begin`, `commit`, `rollback`, `execute_batch_dml`)
- `src/py/vertebra/db/adapters/spanner/driver.py:1381-1540` (`AsyncSpannerDriver.begin`, `commit`, `rollback`, `execute_batch_dml`)
- `src/py/vertebra/db/adapters/spanner/__init__.py:1-105` (lazy exports)

## Contracts & Edge Cases

- Implement `_SpannerPipelineBase`, `SyncSpannerPipeline`, and `AsyncSpannerPipeline` exposing `execute(sql, parameters=None)`, `select(sql, parameters=None, *, schema_type=None)`, `results()`, `__enter__`/`__exit__`, and `__aenter__`/`__aexit__`.
- Inside `results()`, coalesce contiguous DML-only `execute` operations (when multiple consecutive DML operations run inside a transaction without DDL) into one `driver.execute_batch_dml(...)` RPC, expanding per-statement counts in FIFO order. Fall back to `driver.execute(...)` for single operations or DDL, and `driver.select(...)` for `select` operations.
- When `transaction=True` and the driver is not already in a transaction, open a `ReadWrite` transaction lazily when `results()` executes (if non-empty), commit on clean exit, and roll back on exception (under `CancelScope(shield=True)` in async mode); if already inside an active `driver.in_transaction`, join it without committing/rolling back the caller's outer transaction (unless failed).

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/spanner/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests verifying:
  - Contiguous DML `execute()` operations coalesce into `execute_batch_dml` and preserve ordered per-operation counts alongside interleaved `select()` queries.
  - Transaction lifecycle (auto-commit on clean exit, rollback on error, no-op on empty pipeline, outer transaction preservation).
  - SQLSpec `execute_stack` integration via `driver.pipeline()`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/ src/py/tests/unit/db/adapters/spanner/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/ src/py/tests/unit/db/adapters/spanner/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_driver.py -q --tb=short
```

## Acceptance Criteria

- Issue `#472` criteria pass: `SyncSpannerDriver.pipeline()` and `AsyncSpannerDriver.pipeline()` batch DML via `execute_batch_dml` and return ordered results.
- `ruff`, `mypy`, and `test_driver.py` pass with zero errors.
