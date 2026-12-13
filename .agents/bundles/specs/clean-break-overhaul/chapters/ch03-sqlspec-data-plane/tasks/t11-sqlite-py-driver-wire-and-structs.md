---
type: Task
id: "ch03:t11"
chapter_id: ch03-sqlspec-data-plane
title: "Wire direct wire encoding, raw JSON, and fetch_structs on Python SQLite sync and async drivers"
description: "Expose fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value, fetch_structs, and json_decode_mode on SyncSQLiteDriver and AsyncSQLiteDriver delegating to the native Rust SQLite clients."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t05"
read_set:
  - "src/py/vertebra/db/adapters/sqlite/_sync.py:160-290"
  - "src/py/vertebra/db/adapters/sqlite/_async.py:160-290"
  - "src/py/tests/unit/db/adapters/sqlite/test_cursor.py:1-140"
files:
  - src/py/vertebra/db/adapters/sqlite/_sync.py
  - src/py/vertebra/db/adapters/sqlite/_async.py
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
estimated_loc: 130
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: "298148e2"
sources:
  - id: sqlite-py-sync
    resource: "repo:src/py/vertebra/db/adapters/sqlite/_sync.py::SyncSQLiteDriver"
    title: "Python synchronous SQLite driver"
  - id: sqlite-py-async
    resource: "repo:src/py/vertebra/db/adapters/sqlite/_async.py::AsyncSQLiteDriver"
    title: "Python asynchronous SQLite driver"
tags:
  - python
  - sqlite
  - driver
  - wire-encode
  - structs
---

# Task ch03:t11: Wire direct wire encoding, raw JSON, and `fetch_structs` on Python SQLite sync and async drivers

## Objective & Scope Boundary

Expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="decode" | "raw"` on `SyncSQLiteDriver` and `AsyncSQLiteDriver`[^sqlite-py-sync][^sqlite-py-async] so `BaseSyncDriver` / `BaseAsyncDriver` and direct DB callers access SQLite's zero-copy Rust serialization and struct hydration.

In scope:
- Forwarding `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and optional `json_decode_mode` on `_fetch_rows` / `execute_with_description` in `src/py/vertebra/db/adapters/sqlite/_sync.py` and `_async.py`.
- End-to-end tests in `src/py/tests/unit/db/adapters/sqlite/test_cursor.py`.

Out of scope:
- SQLite Rust client changes (completed in `ch03:t10`).
- SQLSpec base driver wiring (owned by `ch03:t16`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/sqlite/_sync.py:160-290`: `_fetch_rows`, `_run_dml`, `execute`, `execute_with_description`, `select`.
- `src/py/vertebra/db/adapters/sqlite/_async.py:160-290`: async counterparts.
- `src/py/tests/unit/db/adapters/sqlite/test_cursor.py:1-140`: sync and async SQLite cursor/driver tests.

## Symbol & Signature Contracts

### `src/py/vertebra/db/adapters/sqlite/_sync.py` (`SyncSQLiteDriver`) & `_async.py` (`AsyncSQLiteDriver`)

Add matching methods (sync on `SyncSQLiteDriver`, `async def` on `AsyncSQLiteDriver`):
```python
def _fetch_rows(
    self,
    sql: str,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    *,
    json_decode_mode: Literal["decode", "raw"] = "decode",
) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

def fetch_json_bytes(
    self,
    sql: str,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    *,
    status: int = 200,
) -> RawJsonResponse: ...

def fetch_msgpack_bytes(
    self,
    sql: str,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    *,
    status: int = 200,
) -> RawMsgPackResponse: ...

def fetch_raw_json_value(
    self,
    sql: str,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    *,
    status: int = 200,
) -> RawJsonResponse | None: ...

def fetch_structs[T](
    self,
    sql: str,
    params: Sequence[Any] | Mapping[str, Any] | None,
    schema_type: type[T],
    *,
    json_decode_mode: Literal["decode", "raw"] = "decode",
) -> list[T]: ...
```
Ensure lazy connection initialization (`_ensure_client()`) and parameter normalization match `execute_with_description` / `_fetch_rows`.

## Edge Cases & Error Semantics

- **Closed driver**: Calling any new method after `close()` must raise the same closed-connection error as `execute()`.
- **Named vs. positional parameters**: Pass normalized parameters matching `_fetch_rows` so dict (`:name`) and tuple (`?`) binds both work identically.
- **Exception mapping**: Keep driver exception translation consistent with `execute_with_description`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/adapters/sqlite/test_cursor.py`:
  - `test_sqlite_driver_fetch_json_msgpack_raw_and_structs_sync`: verify end-to-end `:memory:` execution for `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `_fetch_rows(..., json_decode_mode="raw")`.
  - `test_sqlite_driver_fetch_json_msgpack_raw_and_structs_async`: mirror all five operations on `AsyncSQLiteDriver`.
  - `test_sqlite_driver_closed_raises`: verify calling `fetch_json_bytes` on a closed driver fails with the standard closed-driver exception.

Coordinate client, pool, stub and Python adapter acceptance in one build per engine. Implement the client methods first, then verify all layers with the same binary.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sqlite/_sync.py src/py/vertebra/db/adapters/sqlite/_async.py src/py/tests/unit/db/adapters/sqlite/test_cursor.py
uv run --no-sync mypy src/py/vertebra/db/adapters/sqlite/_sync.py src/py/vertebra/db/adapters/sqlite/_async.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_cursor.py -q --tb=short
```

## Acceptance Criteria

- [x] `SyncSQLiteDriver` and `AsyncSQLiteDriver` expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode`.
- [x] Named and positional parameters work across all five methods.
- [x] `ruff check`, `mypy`, and `test_cursor.py` pass.

## Notes & Discoveries

- Keep `_fetch_rows` default signature compatible with `BaseSyncDriver._single_call_pair(self.native_driver, "_fetch_rows", "_run_dml")`.
