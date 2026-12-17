---
type: Task
id: "ch03:t09"
chapter_id: ch03-broker-and-change-streams
title: "Implement SyncMySQLChangeStreamSource and AsyncMySQLChangeStreamSource (#416)"
description: "Add self-contained MySQL and MariaDB binary-log SyncChangeSource and AsyncChangeSource implementations with (log_file, pos) checkpoints and ChangeFeed spill."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:224-240"
  - "src/py/vertebra/db/cdc.py:21-180"
  - "src/py/vertebra/db/adapters/mysql/driver.py:365-415"
  - "src/py/vertebra/db/adapters/mysql/driver.py:860-910"
  - "src/py/vertebra/db/adapters/mysql/__init__.py:1-64"
files:
  - src/py/vertebra/db/adapters/mysql/change_stream.py
  - src/py/vertebra/db/adapters/mysql/__init__.py
  - src/py/vertebra/db/adapters/mysql/driver.py
tests:
  - src/py/tests/unit/db/adapters/mysql/test_change_stream.py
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
  - id: mysql-driver
    resource: "repo:src/py/vertebra/db/adapters/mysql/driver.py::SyncMySQLDriver"
    title: "MySQL sync and async drivers"
tags:
  - mysql
  - change-stream
  - cdc
  - issue-416
completed_at: 2026-12-17T17:26:04Z
blocked_reason: null
---

# Task ch03:t09 — Implement SyncMySQLChangeStreamSource and AsyncMySQLChangeStreamSource (#416)

## Objective & Scope Boundary

Implement adapter-owned `SyncMySQLChangeStreamSource` (`SyncChangeSource`) and `AsyncMySQLChangeStreamSource` (`AsyncChangeSource`) [^db-capabilities] in `src/py/vertebra/db/adapters/mysql/change_stream.py` over MySQL/MariaDB binary log positions (`SHOW BINARY LOG STATUS` / `SHOW MASTER STATUS` and `SHOW BINLOG EVENTS`) [^mysql-driver] for GitHub issue `#416`. Keep all checkpoint and binlog parsing logic inside `mysql/` with zero cross-adapter shared helper modules.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/capabilities.py:224-240` (`SyncChangeSource`, `AsyncChangeSource`)
- `src/py/vertebra/db/cdc.py:21-180` (`ChangeEvent`, `CDCConfig`, `ChangeFeed`)
- `src/py/vertebra/db/adapters/mysql/driver.py:365-415` (`SyncMySQLDriver.select`)
- `src/py/vertebra/db/adapters/mysql/driver.py:860-910` (`AsyncMySQLDriver.select`)
- `src/py/vertebra/db/adapters/mysql/__init__.py:1-64` (lazy exports map)

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/mysql/change_stream.py`**:
   - `MySQLChangeConfig(FrozenBaseStruct, frozen=True, gc=False)`: `log_file: str | None = None`, `start_position: int = 4`, `poll_interval_seconds: float = 0.5`, `batch_limit: int = 500`, `include_event_types: tuple[str, ...] = ("Write_rows", "Update_rows", "Delete_rows", "Query", "Xid")`, `cdc_config: CDCConfig | None = None`. Validate `log_file` matches `^[A-Za-z0-9._-]+$` when set, `start_position >= 4`, `poll_interval_seconds >= 0.0`, and `batch_limit >= 1`.
   - `MySQLCheckpoint(FrozenBaseStruct, frozen=True, gc=False)`: `stream_key: str`, `log_file: str`, `position: int`, `next_event_id: int`, `version: int = 1`.
   - `MySQLCheckpointStore` (`Protocol`) + `MemoryMySQLCheckpointStore`: optimistic CAS `load(stream_key)` / `save(checkpoint, *, expected)`.
   - `SyncMySQLChangeStreamSource(SyncChangeSource)` and `AsyncMySQLChangeStreamSource(AsyncChangeSource)`:
     - Resolve initial `(log_file, position)` via `SHOW BINARY LOG STATUS` (falling back to `SHOW MASTER STATUS` on older MySQL/MariaDB if the former fails with syntax/unknown error) when no checkpoint or `log_file` is supplied.
     - Query `SHOW BINLOG EVENTS IN '<validated_log_file>' FROM <pos> LIMIT <limit>` (validating `log_file` strictly before formatting, and detecting `Rotate` events to advance to the next binlog file at offset `4`), mapping `Write_rows` -> `"INSERT"`, `Update_rows` -> `"UPDATE"`, `Delete_rows` -> `"DELETE"`, and `Query`/`Xid` -> event operation into `ChangeEvent` via `ChangeFeed`.
     - Advance `(log_file, position)` monotonically from `End_log_pos` and persist checkpoints on `acknowledge()` / `poll_once()`.
     - `replay_since(last_event_id)` and `close()` / `aclose()`.
2. **`src/py/vertebra/db/adapters/mysql/driver.py` & `__init__.py`**:
   - Add `open_change_stream(self, config: MySQLChangeConfig | None = None, checkpoint_store: MySQLCheckpointStore | None = None, *, feed: ChangeFeed | None = None, store: SyncObjectStore | None = None)` on `SyncMySQLDriver` and `AsyncMySQLDriver`.
   - Export `AsyncMySQLChangeStreamSource`, `MemoryMySQLCheckpointStore`, `MySQLChangeConfig`, `MySQLCheckpoint`, `MySQLCheckpointStore`, `SyncMySQLChangeStreamSource` via `__all__`, `__lazy_modules__`, and `_EXPORT_MAP` in `mysql/__init__.py`.
   - Omit `from __future__ import annotations` and inline `#` comments.

## Edge Cases & Error Semantics

- **Disabled Binary Logging**: If both `SHOW BINARY LOG STATUS` and `SHOW MASTER STATUS` return empty rows, raise `OperationalError("MySQL binary logging is disabled or unavailable")`.
- **Binlog Rotation**: When a `Rotate` event reports a new log file name in `Info`, validate the rotated filename against `^[A-Za-z0-9._-]+$` and switch subsequent polls to the new file starting at `pos = 4`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/mysql/test_change_stream.py`**:
  - Verify `isinstance(sync_src, SyncChangeSource)` and `isinstance(async_src, AsyncChangeSource)`.
  - Verify `SHOW BINARY LOG STATUS` / `SHOW MASTER STATUS` fallback, `SHOW BINLOG EVENTS` row mapping, `Rotate` file transitions, checkpoint resume, `ObjectStore` spill, and invalid `log_file` rejection using sync and async MySQL driver stand-ins.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/change_stream.py src/py/vertebra/db/adapters/mysql/__init__.py src/py/vertebra/db/adapters/mysql/driver.py src/py/tests/unit/db/adapters/mysql/test_change_stream.py && uv run --no-sync mypy src/py/vertebra/db/adapters/mysql/change_stream.py src/py/vertebra/db/adapters/mysql/__init__.py src/py/vertebra/db/adapters/mysql/driver.py src/py/tests/unit/db/adapters/mysql/test_change_stream.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/test_change_stream.py -q --tb=short
```

## Acceptance Criteria

- `SyncMySQLChangeStreamSource` and `AsyncMySQLChangeStreamSource` implement `SyncChangeSource` and `AsyncChangeSource` over MySQL/MariaDB binary log events.
- Ruff, Mypy, and `test_change_stream.py` pass with zero errors.

## Notes & Discoveries

- Falling back from `SHOW BINARY LOG STATUS` (MySQL 8.4+) to `SHOW MASTER STATUS` supports both modern MySQL and MariaDB servers cleanly.
- Implemented `MySQLChangeConfig` with a `stream_key: str = "mysql:binlog"` default (plus `MySQLCheckpointConflictError` in `change_stream.py`) so checkpoints remain stable across binlog file rotations while keeping `MySQLChangeConfig()` zero-arg constructible.
- Unit tests in `test_change_stream.py` exercise protocol conformance, `SHOW BINARY LOG STATUS` / `SHOW MASTER STATUS` fallback, `SHOW BINLOG EVENTS` mapping, `Rotate` transitions, CAS checkpoints, `ObjectStore` spill, and `SyncMySQLDriver`/`AsyncMySQLDriver.open_change_stream` against stand-in drivers/clients; live MySQL/MariaDB binlog verification is deferred to `ch07-live-cloud-and-db-tests`.
