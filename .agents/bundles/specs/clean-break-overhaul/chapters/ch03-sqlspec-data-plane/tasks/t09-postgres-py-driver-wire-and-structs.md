---
type: Task
id: "ch03:t09"
chapter_id: ch03-sqlspec-data-plane
title: "Wire direct wire encoding, raw JSON, and fetch_structs on Python Postgres sync and async drivers"
description: "Expose fetch_json_bytes, fetch_msgpack_bytes, fetch_raw_json_value, fetch_structs, and json_decode_mode on SyncPostgreSQLDriver and AsyncPostgreSQLDriver delegating through existing _single_call and pinned-transaction dispatch."
worksheet_format: full
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t05"
read_set:
  - "src/py/vertebra/db/adapters/postgres/_sync.py:296-380"
  - "src/py/vertebra/db/adapters/postgres/_sync.py:739-815"
  - "src/py/vertebra/db/adapters/postgres/_async.py:312-395"
  - "src/py/vertebra/db/adapters/postgres/_async.py:786-865"
  - "src/py/tests/unit/db/adapters/postgres/test_driver.py:1-140"
  - "src/py/tests/unit/db/adapters/postgres/test_types.py:1-140"
files:
  - src/py/vertebra/db/adapters/postgres/_sync.py
  - src/py/vertebra/db/adapters/postgres/_async.py
tests:
  - src/py/tests/integration/db/test_postgres_native_features_live.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_types.py
estimated_loc: 150
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 47be52fc
sources:
  - id: pg-py-sync
    resource: "repo:src/py/vertebra/db/adapters/postgres/_sync.py::SyncPostgreSQLDriver"
    title: "Python synchronous PostgreSQL driver"
  - id: pg-py-async
    resource: "repo:src/py/vertebra/db/adapters/postgres/_async.py::AsyncPostgreSQLDriver"
    title: "Python asynchronous PostgreSQL driver"
tags:
  - python
  - postgres
  - driver
  - wire-encode
  - structs
---

# Task ch03:t09: Wire direct wire encoding, raw JSON, and `fetch_structs` on Python Postgres sync and async drivers

## Objective & Scope Boundary

Expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode="decode" | "raw"` on `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver`[^pg-py-sync][^pg-py-async], preserving transaction pinning, IAM token refresh retry (`_single_call_checked`), and error translation.

In scope:
- Adding `json_decode_mode: Literal["decode", "raw"] = "decode"` to `execute_with_description` and `execute_tuples` on both sync and async Postgres drivers.
- Adding `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs` on both sync and async Postgres drivers.
- Unit tests in `test_driver.py` and `test_types.py` covering delegation to pinned client vs. pool, `json_decode_mode="raw"`, and UUID projection correctness without dict overhead.

Out of scope:
- SQLSpec `BaseSyncDriver` / `BaseAsyncDriver` integration (owned by `ch03:t16`).
- Rust client/pool changes (completed in `ch03:t07`–`ch03:t08`).

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/_sync.py:296-380`: `execute`, `execute_dml`, `execute_with_description`, `execute_tuples`, `select`, `select_value`.
- `src/py/vertebra/db/adapters/postgres/_sync.py:739-815`: `_single_call` and `_single_call_checked`.
- `src/py/vertebra/db/adapters/postgres/_async.py:312-395`: async counterparts of single-call methods.
- `src/py/vertebra/db/adapters/postgres/_async.py:786-865`: async `_single_call` and `_single_call_checked`.
- `src/py/tests/unit/db/adapters/postgres/test_driver.py:1-140`: driver unit tests with fake pool/client doubles.
- `src/py/tests/unit/db/adapters/postgres/test_types.py:1-140`: Postgres type conversion tests (UUID, JSON/JSONB).

## Symbol & Signature Contracts

### `src/py/vertebra/db/adapters/postgres/_sync.py` (`SyncPostgreSQLDriver`)

```python
def execute_with_description(
    self,
    sql: str,
    params: Sequence[Any] | None = None,
    *,
    json_decode_mode: Literal["decode", "raw"] = "decode",
) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

def execute_tuples(
    self,
    sql: str,
    params: Sequence[Any] | None = None,
    *,
    json_decode_mode: Literal["decode", "raw"] = "decode",
) -> list[tuple[Any, ...]]: ...

def fetch_json_bytes(
    self,
    sql: str,
    params: Sequence[Any] | None = None,
    *,
    status: int = 200,
) -> RawJsonResponse: ...

def fetch_msgpack_bytes(
    self,
    sql: str,
    params: Sequence[Any] | None = None,
    *,
    status: int = 200,
) -> RawMsgPackResponse: ...

def fetch_raw_json_value(
    self,
    sql: str,
    params: Sequence[Any] | None = None,
    *,
    status: int = 200,
) -> RawJsonResponse | None: ...

def fetch_structs[T](
    self,
    sql: str,
    params: Sequence[Any] | None,
    schema_type: type[T],
    *,
    json_decode_mode: Literal["decode", "raw"] = "decode",
) -> list[T]: ...
```

### `src/py/vertebra/db/adapters/postgres/_async.py` (`AsyncPostgreSQLDriver`)

Add exact `async def` mirrors of all six methods above routing through `await self._single_call_checked(...)` (when no transaction is pinned) or directly through `self._pinned_client` (when inside an active transaction or tenant scope).

## Edge Cases & Error Semantics

- **Pinned transaction vs. pooled autocommit**: When `self._pinned_client is not None`, invoke the new methods on `self._pinned_client` so queries observe uncommitted transaction state and tenant GUCs. Otherwise invoke on the pool via `_single_call_checked` so IAM auth refresh works identically to `execute_with_description`.
- **Backward compatibility for callers omitting `json_decode_mode`**: Default `"decode"` omits forwarding `json_decode_mode` when calling custom test doubles that do not accept keyword arguments, or passes `json_decode_mode=json_decode_mode` only when `json_decode_mode != "decode"` so legacy mock doubles in tests keep working.

## Public-Seam Test Blueprint

- `src/py/tests/unit/db/adapters/postgres/test_driver.py`:
  - `test_sync_and_async_fetch_json_msgpack_raw_json_and_structs_pool_vs_tx`: verify calls hit the pool in autocommit mode and hit the pinned client inside `begin()` transactions, returning `RawJsonResponse` / `RawMsgPackResponse` / `list[T]`.
  - `test_execute_with_description_forwards_raw_json_mode`: verify `json_decode_mode="raw"` forwards through to the client/pool and default `"decode"` preserves compatibility.
- `src/py/tests/unit/db/adapters/postgres/test_types.py`:
  - Add regression assertion confirming UUID decoding from 16-byte network order matches `uuid.UUID(int=...)` across boundary values (nil UUID, max UUID, UUIDv4, UUIDv7).

Coordinate client, pool, stub and Python adapter acceptance in one build per engine. Implement the client methods first, then verify all layers with the same binary.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py src/py/tests/unit/db/adapters/postgres/test_driver.py src/py/tests/unit/db/adapters/postgres/test_types.py
uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_driver.py src/py/tests/unit/db/adapters/postgres/test_types.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncPostgreSQLDriver` and `AsyncPostgreSQLDriver` expose `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, `fetch_structs`, and `json_decode_mode`.
- [ ] Pinned transaction and pooled autocommit routing both work and preserve IAM retry semantics.
- [ ] `ruff check`, `mypy`, `test_driver.py`, and `test_types.py` pass.

## Notes & Discoveries

- Passing `json_decode_mode` only when `json_decode_mode != "decode"` keeps mock doubles in existing unit tests working while guaranteeing full forwarding for `"raw"`.
