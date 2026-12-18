---
type: Task
id: "ch03:t08"
chapter_id: ch03-broker-and-change-streams
title: "Implement SyncOracleChangeStreamSource and AsyncOracleChangeStreamSource (#416)"
description: "Add self-contained Oracle Flashback VERSIONS BETWEEN SCN SyncChangeSource and AsyncChangeSource implementations with SCN checkpoints and ChangeFeed spill."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:224-240"
  - "src/py/vertebra/db/cdc.py:21-180"
  - "src/py/vertebra/db/adapters/oracle/driver.py:1361-1410"
  - "src/py/vertebra/db/adapters/oracle/driver.py:1514-1530"
  - "src/py/vertebra/db/adapters/oracle/driver.py:2457-2502"
  - "src/py/vertebra/db/adapters/oracle/driver.py:2600-2616"
  - "src/py/vertebra/db/adapters/oracle/__init__.py:1-129"
files:
  - src/py/vertebra/db/adapters/oracle/change_stream.py
  - src/py/vertebra/db/adapters/oracle/__init__.py
  - src/py/vertebra/db/adapters/oracle/driver.py
tests:
  - src/py/tests/unit/db/adapters/oracle/test_change_stream.py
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
  - id: oracle-driver
    resource: "repo:src/py/vertebra/db/adapters/oracle/driver.py::SyncOracleDriver"
    title: "Oracle sync and async drivers"
tags:
  - oracle
  - change-stream
  - cdc
  - issue-416
completed_at: 2026-12-17T17:21:43Z
blocked_reason: null
---

# Task ch03:t08 — Implement SyncOracleChangeStreamSource and AsyncOracleChangeStreamSource (#416)

## Objective & Scope Boundary

Implement adapter-owned `SyncOracleChangeStreamSource` (`SyncChangeSource`) and `AsyncOracleChangeStreamSource` (`AsyncChangeSource`) [^db-capabilities] in `src/py/vertebra/db/adapters/oracle/change_stream.py` using Oracle Flashback Version Query (`VERSIONS BETWEEN SCN`) and SCN checkpoints [^oracle-driver] for GitHub issue `#416`. Keep all checkpoint and Flashback SQL builders inside `oracle/` with zero cross-adapter shared helper modules.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/capabilities.py:224-240` (`SyncChangeSource`, `AsyncChangeSource`)
- `src/py/vertebra/db/cdc.py:21-180` (`ChangeEvent`, `CDCConfig`, `ChangeFeed`)
- `src/py/vertebra/db/adapters/oracle/driver.py:1361-1410` (`SyncOracleDriver.select`)
- `src/py/vertebra/db/adapters/oracle/driver.py:1514-1530` (`SyncOracleDriver.notification_source` entrypoint pattern)
- `src/py/vertebra/db/adapters/oracle/driver.py:2457-2502` (`AsyncOracleDriver.select`)
- `src/py/vertebra/db/adapters/oracle/driver.py:2600-2616` (`AsyncOracleDriver.notification_source` entrypoint pattern)
- `src/py/vertebra/db/adapters/oracle/__init__.py:1-129` (lazy exports map)

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/oracle/change_stream.py`**:
   - `OracleChangeConfig(FrozenBaseStruct, frozen=True, gc=False)`: `table: str`, `schema: str | None = None`, `start_scn: int | None = None`, `poll_interval_seconds: float = 0.5`, `max_rows_per_poll: int = 1000`, `cdc_config: CDCConfig | None = None`. Validate `table` and optional `schema` with `validate_identifier(..., allow_dots=False)`, `start_scn >= 0` when set, `poll_interval_seconds >= 0.0`, and `max_rows_per_poll >= 1`.
   - `OracleCheckpoint(FrozenBaseStruct, frozen=True, gc=False)`: `table_key: str`, `scn: int`, `next_event_id: int`, `version: int = 1`.
   - `OracleCheckpointStore` (`Protocol`) + `MemoryOracleCheckpointStore`: optimistic CAS `load(table_key)` / `save(checkpoint, *, expected)`.
   - `SyncOracleChangeStreamSource(SyncChangeSource)` and `AsyncOracleChangeStreamSource(AsyncChangeSource)`:
     - `build_current_scn_query()` -> `"SELECT CURRENT_SCN AS current_scn FROM V$DATABASE"`.
     - `build_versions_query()` -> parameterized `SELECT t.*, VERSIONS_STARTSCN, VERSIONS_ENDSCN, VERSIONS_OPERATION, RAWTOHEX(VERSIONS_XID) AS VERSIONS_XID FROM "SCHEMA"."TABLE" VERSIONS BETWEEN SCN :start_scn AND :end_scn WHERE VERSIONS_OPERATION IS NOT NULL ORDER BY VERSIONS_STARTSCN ASC FETCH FIRST :max_rows ROWS ONLY`.
     - `poll_once()` / `stream()` mapping `VERSIONS_OPERATION` (`"I"` -> `"INSERT"`, `"U"` -> `"UPDATE"`, `"D"` -> `"DELETE"`), publishing `ChangeEvent`s to `ChangeFeed` (supporting `ObjectStore` spill), and advancing `scn` checkpoint monotonically to `end_scn`.
     - `replay_since(last_event_id)` and `close()` / `aclose()`.
2. **`src/py/vertebra/db/adapters/oracle/driver.py` & `__init__.py`**:
   - Add `open_change_stream(self, config: OracleChangeConfig, checkpoint_store: OracleCheckpointStore | None = None, *, feed: ChangeFeed | None = None, store: SyncObjectStore | None = None)` on `SyncOracleDriver` and `AsyncOracleDriver`.
   - Export `AsyncOracleChangeStreamSource`, `MemoryOracleCheckpointStore`, `OracleChangeConfig`, `OracleCheckpoint`, `OracleCheckpointStore`, `SyncOracleChangeStreamSource` via `__all__`, `__lazy_modules__`, and `_EXPORT_MAP` in `oracle/__init__.py`.
   - Omit `from __future__ import annotations` and inline `#` comments.

## Edge Cases & Error Semantics

- **First Poll Baseline**: When neither checkpoint nor `start_scn` is set, query `CURRENT_SCN` once to anchor the initial window (`start_scn = current_scn`) and yield subsequent changes strictly above `start_scn` (`start_scn + 1..=end_scn`).
- **Invalid Identifiers**: Quoted Oracle identifiers must pass `validate_identifier(..., allow_dots=False)` before SQL construction.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/oracle/test_change_stream.py`**:
  - Verify `isinstance(sync_src, SyncChangeSource)` and `isinstance(async_src, AsyncChangeSource)`.
  - Verify `VERSIONS BETWEEN SCN` SQL generation, `I`/`U`/`D` mapping, SCN checkpoint persistence and resume, `ObjectStore` spill, and identifier rejection using sync and async Oracle driver stand-ins.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/change_stream.py src/py/vertebra/db/adapters/oracle/__init__.py src/py/vertebra/db/adapters/oracle/driver.py src/py/tests/unit/db/adapters/oracle/test_change_stream.py && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/change_stream.py src/py/vertebra/db/adapters/oracle/__init__.py src/py/vertebra/db/adapters/oracle/driver.py src/py/tests/unit/db/adapters/oracle/test_change_stream.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_change_stream.py -q --tb=short
```

## Acceptance Criteria

- `SyncOracleChangeStreamSource` and `AsyncOracleChangeStreamSource` implement `SyncChangeSource` and `AsyncChangeSource` over Oracle Flashback Version queries.
- Ruff, Mypy, and `test_change_stream.py` pass with zero errors.

## Notes & Discoveries

- Oracle Flashback `VERSIONS BETWEEN SCN` provides row-level DML history with monotonic SCN watermarks alongside Oracle's existing TxEventQ/`DBMS_AQ` `notify.py` source.
- `build_versions_query()` aliases the Flashback table reference as `t` (`FROM ... VERSIONS BETWEEN SCN :start_scn AND :end_scn t`) so `SELECT t.*` is valid Oracle SQL.
- Verified offline via `SyncOracleDriver` / `AsyncOracleDriver` stub clients and Flashback driver stand-ins; live Oracle Flashback execution is deferred to `ch07-live-cloud-and-db-tests`.
- Read-only `make lint-py`, `make review-check`, and scoped `ruff`, `mypy`, `pyright`, and `test_change_stream.py` passed (`make lint` omitted to avoid mutating parallel workers' files).
