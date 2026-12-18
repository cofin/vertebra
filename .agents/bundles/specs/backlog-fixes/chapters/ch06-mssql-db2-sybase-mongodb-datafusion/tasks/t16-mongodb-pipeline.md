---
type: Task
id: "ch06:t16"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "MongoDB sync and async pipeline() batched execution (#481)"
description: "Implement SyncMongoDBPipeline and AsyncMongoDBPipeline in mongodb/pipeline.py and expose pipeline() on SyncMongoDBDriver and AsyncMongoDBDriver."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t15"
read_set:
  - "src/py/vertebra/db/adapters/mongodb/driver.py:106-453"
  - "src/py/vertebra/db/adapters/mongodb/driver.py:454-803"
  - "src/py/vertebra/db/adapters/mongodb/__init__.py:1-54"
files:
  - src/py/vertebra/db/adapters/mongodb/pipeline.py
  - src/py/vertebra/db/adapters/mongodb/driver.py
  - src/py/vertebra/db/adapters/mongodb/__init__.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
estimated_loc: 220
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: mongo-driver-py
    resource: "repo:src/py/vertebra/db/adapters/mongodb/driver.py::SyncMongoDBDriver"
    title: "MongoDB sync and async Python drivers"
tags:
  - mongodb
  - pipeline
  - driver
  - python
completed_at: 2026-12-16T19:29:31Z
blocked_reason: null
---

# Task ch06:t16 — MongoDB sync and async pipeline() batched execution (#481)

## Objective & Scope Boundary

Add `SyncMongoDBPipeline` and `AsyncMongoDBPipeline` in `src/py/vertebra/db/adapters/mongodb/pipeline.py` and expose `pipeline()` on `SyncMongoDBDriver` and `AsyncMongoDBDriver` for grouping commands, queries, and aggregation operations with ordered results[^mongo-driver-py]. Covers GitHub issue `#481`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mongodb/driver.py:106-453` (`SyncMongoDBDriver`)
- `src/py/vertebra/db/adapters/mongodb/driver.py:454-803` (`AsyncMongoDBDriver`)
- `src/py/vertebra/db/adapters/mongodb/__init__.py:1-54` (`__all__`, `lazy_exports`)

## Contracts & Edge Cases

- Create `src/py/vertebra/db/adapters/mongodb/pipeline.py` exporting `SyncMongoDBPipeline` and `AsyncMongoDBPipeline`:
  - Support context management (`__enter__`/`__exit__`, `__aenter__`/`__aexit__`).
  - Provide queueing methods without I/O until `results()` or clean exit: `run_command(command, *, database=None)`, `run_raw_command(command, *, database=None)`, `find(collection, filter=None, *, database=None, projection=None, sort=None, limit=None, skip=None, max_time_ms=None, batch_size=None)` (materializing `cursor.to_list()`), and `aggregate(collection, pipeline, *, database=None, max_time_ms=None, allow_disk_use=None, batch_size=None)` (materializing `cursor.to_list()`). Validate collections and raw commands eagerly when queued.
  - `results()` (and `async def results()`) clears the queued operation list before executing operations sequentially against the driver, returning `list[Any]` in queue order; if an exception occurs, mark the pipeline failed, discard remaining queued operations, and re-raise without running additional operations. On `__exit__`/`__aexit__` with an active exception, discard queued operations cleanly.
- Expose `def pipeline(self) -> SyncMongoDBPipeline:` on `SyncMongoDBDriver` and `def pipeline(self) -> AsyncMongoDBPipeline:` on `AsyncMongoDBDriver` (raising `InterfaceError` when closed), and export `SyncMongoDBPipeline` / `AsyncMongoDBPipeline` lazily from `src/py/vertebra/db/adapters/mongodb/__init__.py`.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/mongodb/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests verifying:
  - `driver.pipeline()` queues `run_command`, `run_raw_command`, `find`, and `aggregate`, returns ordered results via `results()` and on clean context exit, and rejects closed drivers or invalid collection/raw-command inputs.
  - Errors mid-pipeline clear remaining queued operations and propagate cleanly without invoking subsequent operations.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/pipeline.py src/py/vertebra/db/adapters/mongodb/driver.py src/py/vertebra/db/adapters/mongodb/__init__.py src/py/tests/unit/db/adapters/mongodb/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/pipeline.py src/py/vertebra/db/adapters/mongodb/driver.py src/py/vertebra/db/adapters/mongodb/__init__.py src/py/tests/unit/db/adapters/mongodb/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_driver.py -q --tb=short
```

## Acceptance Criteria

- `SyncMongoDBDriver.pipeline()` and `AsyncMongoDBDriver.pipeline()` batch commands and read/write commands in order with clean error propagation.
- `ruff`, `mypy`, and `test_driver.py` pass with zero errors.

## Notes & Discoveries

- `SyncMongoDBCursor` and `AsyncMongoDBCursor` (`src/py/vertebra/_mongodb.pyi` and `src/rs/vertebra-mongodb/src/py_cursor.rs`) expose `fetch_all()` rather than `to_list()`; `SyncMongoDBPipeline` and `AsyncMongoDBPipeline` materialize `find` and `aggregate` cursors via `cursor.fetch_all()` and close cursors in `finally`.
- Unit tests in `src/py/tests/unit/db/adapters/mongodb/test_driver.py` verify pipeline queueing, ordering, eager validation, and mid-batch error discard against in-memory client doubles rather than a live `mongod` server.
