---
type: Task
id: "ch03:t14"
chapter_id: ch03-sqlspec-data-plane
title: "Update _duckdb.pyi and wire direct wire encoding, raw JSON, and fetch_structs on Python DuckDB drivers"
description: "Bring src/py/vertebra/_duckdb.pyi into stubtest parity for new client defaults and methods, and expose fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value, fetch_structs, and json_decode_mode on SyncDuckDBDriver and AsyncDuckDBDriver."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t05"
read_set:
  - "src/py/vertebra/_duckdb.pyi:1-160"
  - "src/py/vertebra/db/adapters/duckdb/_sync.py:160-310"
  - "src/py/vertebra/db/adapters/duckdb/_async.py:160-310"
  - "src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-140"
files:
  - src/py/vertebra/db/adapters/duckdb/_base.py
  - src/py/vertebra/_duckdb.pyi
  - src/py/vertebra/db/adapters/duckdb/_sync.py
  - src/py/vertebra/db/adapters/duckdb/_async.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_gcs_auth.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
estimated_loc: 150
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 47be52fc
sources:
  - id: duckdb-pyi
    resource: "repo:src/py/vertebra/_duckdb.pyi"
    title: "Type stubs for vertebra._duckdb native module"
  - id: duckdb-py-sync
    resource: "repo:src/py/vertebra/db/adapters/duckdb/_sync.py::SyncDuckDBDriver"
    title: "Python synchronous DuckDB driver"
  - id: duckdb-py-async
    resource: "repo:src/py/vertebra/db/adapters/duckdb/_async.py::AsyncDuckDBDriver"
    title: "Python asynchronous DuckDB driver"
tags:
  - python
  - duckdb
  - stubs
  - wire-encode
  - structs
---

# Task ch03:t14: Update `_duckdb.pyi` and wire direct wire encoding, raw JSON, and `fetch_structs` on Python DuckDB drivers

## Objective & Scope Boundary

Update `src/py/vertebra/_duckdb.pyi` to match the updated `vertebra._duckdb` extension (`ch03:t13`) and expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="decode" | "raw"` on `SyncDuckDBDriver` and `AsyncDuckDBDriver`[^duckdb-pyi][^duckdb-py-sync][^duckdb-py-async].

In scope:
- Updating constructor defaults (`parquet_metadata_cache: bool = False`, `httpfs_connection_caching: bool = False`, `enable_http_metadata_cache: bool = False`) and declaring all new client methods in `src/py/vertebra/_duckdb.pyi`.
- Adding `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode` on `_fetch_rows` / `execute_with_description` in `src/py/vertebra/db/adapters/duckdb/_sync.py` and `_async.py`.
- End-to-end sync and async DuckDB driver tests in `src/py/tests/unit/db/adapters/duckdb/test_cursor.py`.

Out of scope:
- SQLSpec DuckDB adapter defaults and `StatementConfig` (owned by `ch03:t23`).
- SQLSpec base driver wiring (owned by `ch03:t16`).

## Bounded Read Manifest

- `src/py/vertebra/_duckdb.pyi:1-160`: existing `SyncDuckDBClient` and `AsyncDuckDBClient` stub signatures.
- `src/py/vertebra/db/adapters/duckdb/_sync.py:160-310`: `_fetch_rows`, `execute_with_description`, `execute_dml`, and client lifecycle.
- `src/py/vertebra/db/adapters/duckdb/_async.py:160-310`: async counterparts.
- `src/py/tests/unit/db/adapters/duckdb/test_cursor.py:1-140`: existing sync/async DuckDB cursor and driver unit tests.

## Symbol & Signature Contracts

### `src/py/vertebra/_duckdb.pyi`

Update `__init__` defaults to `False` for `parquet_metadata_cache`, `httpfs_connection_caching`, and `enable_http_metadata_cache`, and add typed declarations for `_fetch_rows(..., json_decode_mode=...)`, `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs[T]` on both `SyncDuckDBClient` and `AsyncDuckDBClient`.

### `src/py/vertebra/db/adapters/duckdb/_sync.py` & `_async.py`

Mirror the exact signature contract of `SyncSQLiteDriver` / `AsyncSQLiteDriver` (`ch03:t11`):
- `execute_with_description(self, sql, params=None, *, json_decode_mode="decode")`
- `_fetch_rows(self, sql, params=None, *, json_decode_mode="decode")`
- `fetch_json_bytes(self, sql, params=None, *, status=200) -> RawJsonResponse`
- `fetch_msgpack_bytes(self, sql, params=None, *, status=200) -> RawMsgPackResponse`
- `fetch_raw_json_value(self, sql, params=None, *, status=200) -> RawJsonResponse | None`
- `fetch_structs[T](self, sql, params, schema_type: type[T], *, json_decode_mode="decode") -> list[T]`

## Edge Cases & Error Semantics

- **Closed driver**: All new methods raise the standard closed-connection error when called after `close()`.
- **Stubtest parity**: `python -m mypy.stubtest vertebra._duckdb` must pass with zero allowlist additions.
- **Parameter normalization**: Preserve DuckDB's existing parameter conversion for sequences and mappings.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/adapters/duckdb/test_cursor.py`:
  - `test_duckdb_driver_fetch_json_msgpack_raw_and_structs_sync`: verify `:memory:` round trips for `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="raw"`.
  - `test_duckdb_driver_fetch_json_msgpack_raw_and_structs_async`: mirror all five operations on `AsyncDuckDBDriver`.

Coordinate client, pool, stub and Python adapter acceptance in one build per engine. Implement the client methods first, then verify all layers with the same binary.

## Verification

```bash
uv run --no-sync python -m mypy.stubtest vertebra._duckdb
uv run --no-sync ruff check src/py/vertebra/_duckdb.pyi src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py src/py/tests/unit/db/adapters/duckdb/test_cursor.py
uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/_sync.py src/py/vertebra/db/adapters/duckdb/_async.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- [x] `_duckdb.pyi` passes `stubtest` with updated defaults and new methods.
- [x] `SyncDuckDBDriver` and `AsyncDuckDBDriver` expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode`.
- [x] `ruff check`, `mypy`, and `test_cursor.py` pass.

## Notes & Discoveries

- Ensure `execute_with_description` and `_fetch_rows` both accept `json_decode_mode` so both direct callers and SQLSpec `BaseSyncDriver` / `BaseAsyncDriver` dispatch through the same path.
