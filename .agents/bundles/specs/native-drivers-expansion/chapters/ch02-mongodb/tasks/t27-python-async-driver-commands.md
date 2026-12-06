---
type: Task
id: "ch02-mongodb:t27"
chapter_id: ch02-mongodb
title: "Implement AsyncMongoDBDriver commands, listing, BSON helpers, and lifecycle"
description: "Create src/py/vertebra/db/adapters/mongodb/_async.py with AsyncMongoDBDriver construction, awaitable command and list methods, BSON helpers, and close semantics, plus unit tests."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t20"
  - "ch02-mongodb:t24"
read_set:
  - "src/py/vertebra/db/adapters/redis/_async.py:41-95"
  - "src/py/vertebra/db/driver/_common.py:115-150"
files:
  - src/py/vertebra/db/adapters/mongodb/_async.py
tests:
  - src/py/tests/unit/db/test_mongodb_async_driver.py
estimated_loc: 260
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
sources:
  - id: redis-async
    resource: src/py/vertebra/db/adapters/redis/_async.py
    title: "Non-SQL AsyncRedisDriver over CommonDriverMixin"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared driver mixin without SQL base class coupling"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-02 and REQ-21 async document API"
tags:
  - python
  - mongodb
  - driver
  - async
---

# t27 — Implement `AsyncMongoDBDriver` commands, listing, BSON helpers, and lifecycle

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/_async.py` defining `AsyncMongoDBDriver(CommonDriverMixin[MongoDBConfig])` with `src/py/tests/unit/db/test_mongodb_async_driver.py` using `@pytest.mark.anyio` [^redis-async] [^driver-common]. Query methods live in `t28`. Runs in parallel with `t25`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/_async.py:41-95` — Mixin subclass and async native client wrapper.
- `src/py/vertebra/db/driver/_common.py:115-150` — `CommonDriverMixin.__init__`.

## Symbol & Signature Contracts

Same names and keywords as `t25`, with these differences:

- `ping`, `run_command`, `run_raw_command`, `run_cursor_command`, `list_databases`, `list_collections`, and `list_collection_names` are `async def`.
- `run_cursor_command` overloads return `AsyncMongoDBCursor` for `raw: Literal[False]` and `AsyncMongoDBRawCursor` for `raw: Literal[True]`.
- `encode_bson`, `decode_bson`, and `bson_size` stay synchronous.
- `async def close(self) -> None`, `async def aclose(self) -> None`, `async def __aenter__(self) -> Self`, `async def __aexit__(...) -> Literal[False]`.

## Edge Cases & Error Semantics

- No `AsyncDatabaseDriver` base [^root-spec].
- A missing wheel raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- `aclose()` awaits `close()`, so `DatabaseRegistry.aclose()` closes async MongoDB drivers.
- Calls after `await close()` raise `InterfaceError`.
- Native types import under `TYPE_CHECKING`; no inline `#` comments.

## Public-Seam Test Blueprint

In `test_mongodb_async_driver.py`:

1. `test_async_driver_is_non_sql_and_sets_dialect_tag` — not an `AsyncDatabaseDriver` subclass; tag `14`.
2. `test_async_driver_raises_missing_dependency_when_wheel_absent` — `MissingDependencyError` matching `vertebra-core\[mongodb\]`.
3. `test_async_driver_lifecycle_aclose_and_context_manager` (`anyio`) — leaving `async with` closes; `aclose()` twice succeeds; `await driver.ping()` raises `InterfaceError`.
4. `test_async_driver_bson_helpers_threaded` — concurrent `ThreadPoolExecutor` round-trips through `encode_bson`, `decode_bson`, and `bson_size`.
5. `test_async_driver_rejects_malformed_raw_command` (`anyio`) — `await run_raw_command(b"\x01\x02")` raises `DataError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_async_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/test_mongodb_async_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/test_mongodb_async_driver.py
```

## Acceptance Criteria

- [ ] `AsyncMongoDBDriver` mirrors the `t25` surface with awaitable network methods.
- [ ] `close()` and `aclose()` are idempotent.
- [ ] Tests use AnyIO, and `pytest`, `ruff check`, and `mypy` pass.

## Notes & Discoveries

AnyIO is the only async test backend in `src/py/tests/conftest.py`.

[^redis-async]: `src/py/vertebra/db/adapters/redis/_async.py` — Non-SQL async driver template.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver mixin.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02 and REQ-21 contracts.
