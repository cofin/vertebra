---
type: Task
id: "ch06:t10"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "IBM Db2 sync and async pipeline() transactional batching (#478)"
description: "Implement SyncDB2Pipeline and AsyncDB2Pipeline matching the driver pipeline contract and expose pipeline() on SyncDB2Driver and AsyncDB2Driver."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t09"
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:114-180"
  - "src/py/vertebra/db/adapters/mssql/pipeline.py:19-248"
  - "src/py/vertebra/db/adapters/db2/driver.py:360-545"
  - "src/py/vertebra/db/adapters/db2/driver.py:754-948"
  - "src/py/vertebra/db/adapters/db2/__init__.py:1-47"
files:
  - src/py/vertebra/db/adapters/db2/pipeline.py
  - src/py/vertebra/db/adapters/db2/driver.py
  - src/py/vertebra/db/adapters/db2/__init__.py
tests:
  - src/py/tests/unit/db/adapters/db2/test_driver.py
estimated_loc: 210
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: db2-driver
    resource: "repo:src/py/vertebra/db/adapters/db2/driver.py::SyncDB2Driver"
    title: "Db2 sync and async Python drivers"
tags:
  - db2
  - pipeline
  - driver
  - python
completed_at: 2026-12-16T19:12:24Z
blocked_reason: null
---

# Task ch06:t10 — IBM Db2 sync and async pipeline() transactional batching (#478)

## Objective & Scope Boundary

Create `SyncDB2Pipeline` and `AsyncDB2Pipeline` in `src/py/vertebra/db/adapters/db2/pipeline.py` matching `SyncPipeline`/`AsyncPipeline` and expose `pipeline()` on `SyncDB2Driver` and `AsyncDB2Driver`[^db2-driver]. Covers GitHub issue `#478`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/capabilities.py:114-180` (`SyncPipeline`, `AsyncPipeline`, `SyncPipelineCapable`, `AsyncPipelineCapable`)
- `src/py/vertebra/db/adapters/mssql/pipeline.py:19-248` (reference sync/async pipeline state machine)
- `src/py/vertebra/db/adapters/db2/driver.py:360-545` (`SyncDB2Driver`) and `754-948` (`AsyncDB2Driver`)
- `src/py/vertebra/db/adapters/db2/__init__.py:1-47` (`__all__` and `lazy_exports`)

## Contracts & Edge Cases

- Create `src/py/vertebra/db/adapters/db2/pipeline.py` exporting `SyncDB2Pipeline` and `AsyncDB2Pipeline`:
  - Queue `execute(sql, parameters=None)` and `select(sql, parameters=None)` operations without performing I/O until `results()` or `__exit__`/`__aexit__`.
  - When flushing queued operations: if the driver is not already `in_transaction`, call `begin()` and own the transaction (committing on clean exit, rolling back on error); if already `in_transaction`, create a savepoint (`_vtb_pipe_<seq>`) via `savepoint()` (`release_savepoint()` on clean exit, `rollback_to_savepoint()` on error).
  - Return ordered per-statement results (`int` rowcount for `execute`, `list[dict[str, Any]]` for `select`), clear the queue before running so failed retries never replay stale operations, and shield async cleanup with `anyio.CancelScope(shield=True)`.
- Expose `def pipeline(self) -> SyncDB2Pipeline:` on `SyncDB2Driver` and `def pipeline(self) -> AsyncDB2Pipeline:` on `AsyncDB2Driver` in `src/py/vertebra/db/adapters/db2/driver.py` (ensuring `isinstance(driver, SyncPipelineCapable)` / `isinstance(driver, AsyncPipelineCapable)`), and export `SyncDB2Pipeline` / `AsyncDB2Pipeline` lazily from `src/py/vertebra/db/adapters/db2/__init__.py`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/db2/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests verifying:
  - `pipeline()` satisfies `SyncPipelineCapable` / `AsyncPipelineCapable`, returns ordered `execute` + `select` results, and commits an outer transaction when none was active.
  - Nested `pipeline()` inside an active transaction uses `savepoint` / `release_savepoint`, and rolls back to the savepoint (or rolls back the owned outer transaction) on statement errors while clearing queued ops.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/db2/pipeline.py src/py/vertebra/db/adapters/db2/driver.py src/py/vertebra/db/adapters/db2/__init__.py src/py/tests/unit/db/adapters/db2/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/db2/pipeline.py src/py/vertebra/db/adapters/db2/driver.py src/py/vertebra/db/adapters/db2/__init__.py src/py/tests/unit/db/adapters/db2/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/db2/test_driver.py -q --tb=short
```

## Acceptance Criteria

- `SyncDB2Driver.pipeline()` and `AsyncDB2Driver.pipeline()` implement the shared pipeline protocol cleanly.
- Ordered results, savepoint nesting, and error rollback behave identically across sync and async drivers.
- `ruff`, `mypy`, and `test_driver.py` pass with zero errors.
