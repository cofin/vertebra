---
type: Task
id: "ch02-mongodb:t15"
chapter_id: ch02-mongodb
title: "Implement AsyncMongoDBDriver non-SQL document driver with unit tests"
description: "Create src/py/vertebra/db/adapters/mongodb/_async.py implementing AsyncMongoDBDriver and paired unit tests in test_mongodb_async_driver.py."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t13"
read_set:
  - "src/py/vertebra/db/adapters/redis/_async.py:41-95"
  - "src/py/vertebra/db/driver/_common.py:115-150"
files:
  - src/py/vertebra/db/adapters/mongodb/_async.py
tests:
  - src/py/tests/unit/db/test_mongodb_async_driver.py
estimated_loc: 235
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: redis-async
    resource: src/py/vertebra/db/adapters/redis/_async.py
    title: "Non-SQL AsyncRedisDriver structure over CommonDriverMixin"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared driver mixin without SQL base class coupling"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-02, REQ-21, and REQ-22 async document API"
tags:
  - python
  - mongodb
  - driver
  - async
---

# t15 — Implement `AsyncMongoDBDriver` non-SQL document driver with unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/_async.py` defining `AsyncMongoDBDriver(CommonDriverMixin[MongoDBConfig])` mirroring `SyncMongoDBDriver` with `async def` methods [^redis-async] [^driver-common]. Pair it with `src/py/tests/unit/db/test_mongodb_async_driver.py` using `@pytest.mark.anyio` (AnyIO asyncio backend). Runs in parallel with `t14`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/_async.py:41-95` — `CommonDriverMixin` subclass, `__slots__`, and async native client wrapper.
- `src/py/vertebra/db/driver/_common.py:115-150` — `CommonDriverMixin.__init__(config, broker=broker)`.

## Symbol & Signature Contracts

Define in `src/py/vertebra/db/adapters/mongodb/_async.py`:

```python
class AsyncMongoDBDriver(CommonDriverMixin[MongoDBConfig]):
    dialect: ClassVar[str] = "mongodb"
    dialect_tag: ClassVar[int] = MONGODB_DIALECT_TAG
    __slots__ = ("_client",)

    def __init__(self, config: MongoDBConfig | None = None, *, broker: Any = None) -> None: ...
    @property
    def closed(self) -> bool: ...
    async def ping(self, *, database: str | None = None) -> bool: ...
    async def run_command(self, command: Mapping[str, Any], *, database: str | None = None) -> dict[str, Any]: ...
    async def run_raw_command(self, command: bytes, *, database: str | None = None) -> bytes: ...
    async def run_cursor_command(
        self,
        command: Mapping[str, Any],
        *,
        database: str | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> AsyncMongoDBCursor | AsyncMongoDBRawCursor: ...
    async def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        allow_disk_use: bool | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> AsyncMongoDBCursor | AsyncMongoDBRawCursor: ...
    async def aggregate_arrow(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        schema: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
        max_time_ms: int | None = None,
        allow_disk_use: bool | None = None,
        batch_size: int | None = None,
    ) -> ArrowCursor: ...
    async def find(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = None,
        *,
        database: str | None = None,
        projection: Mapping[str, Any] | None = None,
        sort: Mapping[str, Any] | None = None,
        limit: int | None = None,
        skip: int | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> AsyncMongoDBCursor | AsyncMongoDBRawCursor: ...
    async def find_arrow(
        self,
        collection: str,
        filter: Mapping[str, Any] | None = None,
        *,
        database: str | None = None,
        projection: Mapping[str, Any] | None = None,
        schema: Mapping[str, str] | Sequence[tuple[str, str]] | None = None,
        sort: Mapping[str, Any] | None = None,
        limit: int | None = None,
        skip: int | None = None,
        max_time_ms: int | None = None,
        batch_size: int | None = None,
    ) -> ArrowCursor: ...
    async def list_databases(
        self,
        filter: Mapping[str, Any] | None = None,
        *,
        name_only: bool | None = None,
    ) -> list[dict[str, Any]]: ...
    async def list_collections(
        self,
        *,
        database: str | None = None,
        filter: Mapping[str, Any] | None = None,
        name_only: bool | None = None,
        batch_size: int | None = None,
    ) -> list[dict[str, Any]]: ...
    async def list_collection_names(
        self,
        *,
        database: str | None = None,
        filter: Mapping[str, Any] | None = None,
    ) -> list[str]: ...
    def encode_bson(self, document: Mapping[str, Any]) -> bytes: ...
    def decode_bson(self, data: bytes) -> dict[str, Any]: ...
    def bson_size(self, document: Mapping[str, Any]) -> int: ...
    async def close(self) -> None: ...
    async def aclose(self) -> None: ...
    async def __aenter__(self) -> Self: ...
    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]: ...
```

Provide `@overload` signatures for `raw: Literal[True]` and `raw: Literal[False]` on `run_cursor_command`, `aggregate`, and `find`.

## Edge Cases & Error Semantics

- Do not inherit `AsyncDatabaseDriver`; MongoDB exposes a document/command interface [^root-spec].
- Missing `vertebra._mongodb` raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- `aclose()` delegates to `await self.close()` so `DatabaseRegistry.aclose()` closes async MongoDB drivers via its standard hook.
- `encode_bson`, `decode_bson`, and `bson_size` are synchronous CPU-bound helpers matching `SyncMongoDBDriver`.
- Calling async methods after `await close()` raises canonical `InterfaceError`.
- Keep all native imports under `TYPE_CHECKING`; zero inline `#` comments or `# type: ignore[override]`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_mongodb_async_driver.py`:

1. `test_async_driver_is_non_sql_and_sets_dialect_tag` — assert `not issubclass(AsyncMongoDBDriver, AsyncDatabaseDriver)`, `dialect == "mongodb"`, `dialect_tag == 14`.
2. `test_async_driver_raises_missing_dependency_when_wheel_absent` — monkeypatch `sys.modules["vertebra._mongodb"] = None`, reset dependency cache, assert `MissingDependencyError` matching `vertebra-core\[mongodb\]`.
3. `test_async_driver_lifecycle_aclose_and_context_manager` (`@pytest.mark.anyio`) — construct `AsyncMongoDBDriver(MongoDBConfig())`, exit `async with`, assert `closed is True`, call `await driver.aclose()` twice, assert `await driver.ping()` raises `InterfaceError`.
4. `test_async_driver_bson_helpers_and_threaded_encode` — run concurrent `ThreadPoolExecutor` `encode_bson`/`decode_bson`/`bson_size` round-trips verifying free-threaded safety (`GIL_USED is False`).
5. `test_async_driver_rejects_malformed_raw_command` (`@pytest.mark.anyio`) — assert `await driver.run_raw_command(b"\x01\x02")` raises `DataError`.

## Verification

```bash
# Run AsyncMongoDBDriver unit tests
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_async_driver.py -q --tb=short

# Lint and type-check touched files
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/test_mongodb_async_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_async.py src/py/tests/unit/db/test_mongodb_async_driver.py
```

## Acceptance Criteria

- [ ] `AsyncMongoDBDriver` mirrors every document, command, cursor, BSON, and Arrow method of `SyncMongoDBDriver`.
- [ ] `aclose()` and `close()` are idempotent and support `DatabaseRegistry.aclose()`.
- [ ] All tests use `@pytest.mark.anyio` and verify threaded BSON safety.
- [ ] `pytest`, `ruff check`, and `mypy` pass cleanly with zero inline `#` comments.

## Notes & Discoveries

Never use `pytest-asyncio`; AnyIO is the sole async test backend configured in `src/py/tests/conftest.py`.

[^redis-async]: `src/py/vertebra/db/adapters/redis/_async.py` — Non-SQL async driver template.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver mixin.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02, REQ-21, and REQ-22 contracts.
