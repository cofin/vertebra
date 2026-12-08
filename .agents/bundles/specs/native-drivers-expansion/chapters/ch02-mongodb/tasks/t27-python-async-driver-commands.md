---
type: Task
id: "ch02-mongodb:t27"
chapter_id: ch02-mongodb
title: "Implement AsyncMongoDBDriver commands, listing, and lifecycle"
description: "Create src/py/vertebra/db/adapters/mongodb/_async.py inheriting _MongoDBDriverBase with awaitable command, listing, and close methods, and expand test_driver.py to sync/async mode parametrization."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t26"
read_set:
  - "src/py/vertebra/db/adapters/mongodb/_base.py::_MongoDBDriverBase"
  - "src/py/vertebra/db/adapters/redis/_async.py:41-95"
  - "src/py/vertebra/db/driver/_common.py:115-150"
files:
  - src/py/vertebra/db/adapters/mongodb/_async.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
estimated_loc: 230
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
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
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1/PA-09 typed broker, R3 shared _base.py, R5 layout, and R7 parametrized twin tests"
tags:
  - python
  - mongodb
  - driver
  - async
---

# t27 — Implement `AsyncMongoDBDriver` commands, listing, and lifecycle

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/_async.py` defining `AsyncMongoDBDriver(_MongoDBDriverBase)` inheriting `_MongoDBDriverBase` first from `_base.py` (`t25`), and expand the command and lifecycle tests in `src/py/tests/unit/db/adapters/mongodb/test_driver.py` to `@pytest.mark.parametrize("mode", ["sync", "async"])` with `@pytest.mark.anyio` [^redis-async] [^driver-common] [^cleanup-spec]. Query methods live in `t28`. Depends on `t26` so writes to `test_driver.py` stay sequential.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mongodb/_base.py::_MongoDBDriverBase` — Shared non-I/O base class (`__init__`, `dialect`, `dialect_tag`, `closed`, BSON helpers).
- `src/py/vertebra/db/adapters/redis/_async.py:41-95` — Mixin subclass and async native client wrapper.
- `src/py/vertebra/db/driver/_common.py:115-150` — `CommonDriverMixin.__init__`.

## Symbol & Signature Contracts

`class AsyncMongoDBDriver(_MongoDBDriverBase)` (`__slots__ = ("_client",)`), inheriting `__init__` (typed `broker: SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None`), `dialect`, `dialect_tag`, `closed`, `encode_bson`, `decode_bson`, and `bson_size` from `_MongoDBDriverBase` with no duplicate definitions:

- `ping`, `run_command`, `run_raw_command`, `run_cursor_command`, `list_databases`, `list_collections`, and `list_collection_names` are `async def`.
- `run_cursor_command` overloads return `AsyncMongoDBCursor` for `raw: Literal[False]` and `AsyncMongoDBRawCursor` for `raw: Literal[True]`.
- `async def close(self) -> None`, `async def aclose(self) -> None`, `async def __aenter__(self) -> Self`, `async def __aexit__(...) -> Literal[False]`.

## Edge Cases & Error Semantics

- No `AsyncDatabaseDriver` base [^root-spec].
- A missing wheel raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- `aclose()` awaits `close()`, so `DatabaseRegistry.aclose()` closes async MongoDB drivers.
- Calls after `await close()` raise `InterfaceError`.
- Follow R5/R8 rules: `__all__` sorted per `RUF022`, module/class ordering, no `PLC0415`, no `BLE001`/`S110`/`S112`, no docstrings on `@overload` stubs (`D418`), clean under Pyright unnecessary rules, native types imported under `TYPE_CHECKING`, no inline `#` comments.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/adapters/mongodb/test_driver.py`:

1. Expand `test_driver_is_non_sql_and_sets_dialect_tag`, `test_driver_raises_missing_dependency_when_wheel_absent`, `test_driver_lifecycle_close_and_context_manager`, `test_driver_bson_helpers_respect_config_flags`, and `test_driver_rejects_malformed_raw_command` to `@pytest.mark.parametrize("mode", ["sync", "async"])`.
2. Add `test_async_driver_aclose_and_context_manager` (`anyio`) — leaving `async with` closes; `aclose()` twice succeeds; `await driver.ping()` raises `InterfaceError`.
3. Add `test_driver_bson_helpers_threaded` — concurrent `ThreadPoolExecutor` round-trips through `encode_bson`, `decode_bson`, and `bson_size`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync pyright src/py/vertebra/db/adapters/mongodb/_async.py
```

## Acceptance Criteria

- [ ] `AsyncMongoDBDriver` inherits `_MongoDBDriverBase` first (zero duplicated non-I/O members) and mirrors the `t25` command surface with awaitable network methods.
- [ ] `close()` and `aclose()` are idempotent.
- [ ] `test_driver.py` parametrizes shared sync/async tests by `mode` using AnyIO, and `pytest`, `ruff check`, `mypy`, and `pyright` pass.

## Notes & Discoveries

AnyIO is the only async test backend in `src/py/tests/conftest.py`.

[^redis-async]: `src/py/vertebra/db/adapters/redis/_async.py` — Non-SQL async driver template.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver mixin.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02 and REQ-21 contracts.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1/PA-09, R3, R5, and R7 rules.
