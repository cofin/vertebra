---
type: Task
id: "ch03:t07"
chapter_id: ch03-broker-and-change-streams
title: "Implement SyncMSSQLChangeStreamSource and AsyncMSSQLChangeStreamSource (#416)"
description: "Add self-contained SQL Server Change Tracking SyncChangeSource and AsyncChangeSource implementations using CHANGETABLE(CHANGES ...) with version checkpoints and ChangeFeed spill."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:224-240"
  - "src/py/vertebra/db/cdc.py:21-180"
  - "src/py/vertebra/db/adapters/mssql/driver.py:305-360"
  - "src/py/vertebra/db/adapters/mssql/driver.py:685-740"
  - "src/py/vertebra/db/adapters/mssql/__init__.py:1-54"
files:
  - src/py/vertebra/db/adapters/mssql/change_stream.py
  - src/py/vertebra/db/adapters/mssql/__init__.py
  - src/py/vertebra/db/adapters/mssql/driver.py
tests:
  - src/py/tests/unit/db/adapters/mssql/test_change_stream.py
estimated_loc: 235
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: db-capabilities
    resource: "repo:src/py/vertebra/db/driver/capabilities.py::AsyncChangeSource"
    title: "SyncChangeSource and AsyncChangeSource protocols"
  - id: mssql-driver
    resource: "repo:src/py/vertebra/db/adapters/mssql/driver.py::SyncMSSQLDriver"
    title: "SQL Server sync and async drivers"
tags:
  - mssql
  - change-stream
  - cdc
  - issue-416
completed_at: 2026-12-17T17:18:36Z
blocked_reason: null
---

# Task ch03:t07 — Implement SyncMSSQLChangeStreamSource and AsyncMSSQLChangeStreamSource (#416)

## Objective & Scope Boundary

Implement adapter-owned `SyncMSSQLChangeStreamSource` (`SyncChangeSource`) and `AsyncMSSQLChangeStreamSource` (`AsyncChangeSource`) [^db-capabilities] in `src/py/vertebra/db/adapters/mssql/change_stream.py` using SQL Server Change Tracking (`CHANGETABLE(CHANGES ...)` and `CHANGE_TRACKING_CURRENT_VERSION()`) [^mssql-driver] for GitHub issue `#416`. Keep all checkpoint and Change Tracking SQL builders inside `mssql/` with zero cross-adapter shared helper modules.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/capabilities.py:224-240` (`SyncChangeSource`, `AsyncChangeSource`)
- `src/py/vertebra/db/cdc.py:21-180` (`ChangeEvent`, `CDCConfig`, `ChangeFeed`)
- `src/py/vertebra/db/adapters/mssql/driver.py:305-360` (`SyncMSSQLDriver.select`, `select_one_or_none`)
- `src/py/vertebra/db/adapters/mssql/driver.py:685-740` (`AsyncMSSQLDriver.select`, `select_one_or_none`)
- `src/py/vertebra/db/adapters/mssql/__init__.py:1-54` (lazy exports map)

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/mssql/change_stream.py`**:
   - `MSSQLChangeConfig(FrozenBaseStruct, frozen=True, gc=False)`: `table: str`, `schema: str = "dbo"`, `start_version: int | None = None`, `poll_interval_seconds: float = 0.5`, `max_rows_per_poll: int = 1000`, `cdc_config: CDCConfig | None = None`. Validate `table` and `schema` with `validate_identifier(..., allow_dots=False)`, `start_version >= 0` when set, `poll_interval_seconds >= 0.0`, and `max_rows_per_poll >= 1`.
   - `MSSQLCheckpoint(FrozenBaseStruct, frozen=True, gc=False)`: `table_key: str`, `sync_version: int`, `next_event_id: int`, `version: int = 1`.
   - `MSSQLCheckpointStore` (`Protocol`) + `MemoryMSSQLCheckpointStore`: optimistic CAS `load(table_key)` / `save(checkpoint, *, expected)`.
   - `SyncMSSQLChangeStreamSource(SyncChangeSource)` and `AsyncMSSQLChangeStreamSource(AsyncChangeSource)`:
     - `build_current_version_query()` -> `"SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version"`.
     - `build_changes_query()` -> parameterized `SELECT TOP (<max_rows>) CT.SYS_CHANGE_VERSION, CT.SYS_CHANGE_OPERATION, CT.* FROM CHANGETABLE(CHANGES [schema].[table], @P1) AS CT WHERE CT.SYS_CHANGE_VERSION <= @P2 ORDER BY CT.SYS_CHANGE_VERSION ASC`.
     - `poll_once()` / `stream()` mapping `SYS_CHANGE_OPERATION` (`"I"` -> `"INSERT"`, `"U"` -> `"UPDATE"`, `"D"` -> `"DELETE"`), publishing `ChangeEvent`s to `ChangeFeed` (supporting `ObjectStore` spill), and advancing `checkpoint` monotonically when `current_version > last_version`.
     - `replay_since(last_event_id)` and `close()` / `aclose()`.
2. **`src/py/vertebra/db/adapters/mssql/driver.py` & `__init__.py`**:
   - Add `open_change_stream(self, config: MSSQLChangeConfig, checkpoint_store: MSSQLCheckpointStore | None = None, *, feed: ChangeFeed | None = None, store: SyncObjectStore | None = None)` on `SyncMSSQLDriver` and `AsyncMSSQLDriver`.
   - Export `AsyncMSSQLChangeStreamSource`, `MSSQLChangeConfig`, `MSSQLCheckpoint`, `MSSQLCheckpointStore`, `MemoryMSSQLCheckpointStore`, `SyncMSSQLChangeStreamSource` via `__all__`, `__lazy_modules__`, and `_EXPORT_MAP` in `mssql/__init__.py`.
   - Omit `from __future__ import annotations` and inline `#` comments.

## Edge Cases & Error Semantics

- **Uninitialized Change Tracking**: If `CHANGE_TRACKING_CURRENT_VERSION()` returns `None`, raise `OperationalError("SQL Server Change Tracking is not enabled on database")` instead of emitting empty snapshots silently.
- **Invalid Identifiers**: Bracket-quoted identifiers must pass `validate_identifier(..., allow_dots=False)` before SQL construction.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/mssql/test_change_stream.py`**:
  - Verify `isinstance(sync_src, SyncChangeSource)` and `isinstance(async_src, AsyncChangeSource)`.
  - Verify `CHANGETABLE` SQL generation, `I`/`U`/`D` operation mapping, version checkpoint resume, `None` version failure, `ObjectStore` spill, and identifier rejection using sync and async MSSQL driver stand-ins.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mssql/change_stream.py src/py/vertebra/db/adapters/mssql/__init__.py src/py/vertebra/db/adapters/mssql/driver.py src/py/tests/unit/db/adapters/mssql/test_change_stream.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mssql/change_stream.py src/py/vertebra/db/adapters/mssql/__init__.py src/py/vertebra/db/adapters/mssql/driver.py src/py/tests/unit/db/adapters/mssql/test_change_stream.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_change_stream.py -q --tb=short
```

## Acceptance Criteria

- `SyncMSSQLChangeStreamSource` and `AsyncMSSQLChangeStreamSource` implement `SyncChangeSource` and `AsyncChangeSource` over SQL Server Change Tracking.
- Ruff, Mypy, and `test_change_stream.py` pass with zero errors.

## Notes & Discoveries

- Binding `@P1` and `@P2` through `SyncMSSQLDriver`/`AsyncMSSQLDriver` matches SQL Server's native `@P` parameter convention.
- `MSSQLCheckpointStore` defines synchronous `load`/`save` methods so both `SyncMSSQLChangeStreamSource` and `AsyncMSSQLChangeStreamSource` share `MemoryMSSQLCheckpointStore` and the unified `open_change_stream(..., checkpoint_store=...)` signature without requiring an event loop for sync callers.
- Unit verification (`test_change_stream.py`, 19 passed) exercised sync/async driver stand-ins and in-memory `SyncObjectStore("memory://")`; live SQL Server Change Tracking execution and full `make lint` / `make mssql-test` (two unrelated `test_cursor.py` failures due to unbuilt `AsyncMSSQLCursor.__aenter__` in `.venv`) are deferred to chapter verification.
