---
type: Task
id: "ch02-mongodb:t14"
chapter_id: ch02-mongodb
title: "Implement SyncMongoDBDriver non-SQL document driver with unit tests"
description: "Create src/py/vertebra/db/adapters/mongodb/_sync.py implementing SyncMongoDBDriver and paired unit tests in test_mongodb_sync_driver.py."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t13"
read_set:
  - "src/py/vertebra/db/adapters/redis/_sync.py:41-97"
  - "src/py/vertebra/db/driver/_common.py:115-150"
files:
  - src/py/vertebra/db/adapters/mongodb/_sync.py
tests:
  - src/py/tests/unit/db/test_mongodb_sync_driver.py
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
  - id: redis-sync
    resource: src/py/vertebra/db/adapters/redis/_sync.py
    title: "Non-SQL SyncRedisDriver structure over CommonDriverMixin"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared driver mixin without SQL base class coupling"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-21 and REQ-22 document and Arrow API"
tags:
  - python
  - mongodb
  - driver
  - sync
---

# t14 — Implement `SyncMongoDBDriver` non-SQL document driver with unit tests

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/_sync.py` defining `SyncMongoDBDriver(CommonDriverMixin[MongoDBConfig])` without inheriting SQL driver base classes [^redis-sync] [^driver-common]. Pair it with `src/py/tests/unit/db/test_mongodb_sync_driver.py`. This task runs in parallel with `t15` (`_async.py`) because they touch separate files.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/_sync.py:41-97` — `CommonDriverMixin` subclass, `__slots__`, and lazy native client construction.
- `src/py/vertebra/db/driver/_common.py:115-150` — `CommonDriverMixin.__init__(config, broker=broker)`.

## Symbol & Signature Contracts

Define in `src/py/vertebra/db/adapters/mongodb/_sync.py`:

```python
class SyncMongoDBDriver(CommonDriverMixin[MongoDBConfig]):
    dialect: ClassVar[str] = "mongodb"
    dialect_tag: ClassVar[int] = MONGODB_DIALECT_TAG
    __slots__ = ("_client",)

    def __init__(self, config: MongoDBConfig | None = None, *, broker: Any = None) -> None: ...
    @property
    def closed(self) -> bool: ...
    def ping(self, *, database: str | None = None) -> bool: ...
    def run_command(self, command: Mapping[str, Any], *, database: str | None = None) -> dict[str, Any]: ...
    def run_raw_command(self, command: bytes, *, database: str | None = None) -> bytes: ...
    def run_cursor_command(
        self,
        command: Mapping[str, Any],
        *,
        database: str | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> SyncMongoDBCursor | SyncMongoDBRawCursor: ...
    def aggregate(
        self,
        collection: str | None,
        pipeline: Sequence[Mapping[str, Any]],
        *,
        database: str | None = None,
        max_time_ms: int | None = None,
        allow_disk_use: bool | None = None,
        batch_size: int | None = None,
        raw: bool = False,
    ) -> SyncMongoDBCursor | SyncMongoDBRawCursor: ...
    def aggregate_arrow(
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
    def find(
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
    ) -> SyncMongoDBCursor | SyncMongoDBRawCursor: ...
    def find_arrow(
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
    def list_databases(
        self,
        filter: Mapping[str, Any] | None = None,
        *,
        name_only: bool | None = None,
    ) -> list[dict[str, Any]]: ...
    def list_collections(
        self,
        *,
        database: str | None = None,
        filter: Mapping[str, Any] | None = None,
        name_only: bool | None = None,
        batch_size: int | None = None,
    ) -> list[dict[str, Any]]: ...
    def list_collection_names(
        self,
        *,
        database: str | None = None,
        filter: Mapping[str, Any] | None = None,
    ) -> list[str]: ...
    def encode_bson(self, document: Mapping[str, Any]) -> bytes: ...
    def decode_bson(self, data: bytes) -> dict[str, Any]: ...
    def bson_size(self, document: Mapping[str, Any]) -> int: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]: ...
```

Provide `@overload` signatures for `raw: Literal[True]` and `raw: Literal[False]` on `run_cursor_command`, `aggregate`, and `find`.

## Edge Cases & Error Semantics

- Do not inherit `SyncDatabaseDriver`; MongoDB is a document/command driver [^root-spec].
- Missing `vertebra._mongodb` raises `MissingDependencyError` naming `vertebra-core[mongodb]` via `load_native_mongodb()`.
- `decode_bson` respects `self.config.preserve_int_types`, `self.config.preserve_binary`, and `self.config.uuid_representation`.
- `find_arrow` and `aggregate_arrow` pass `normalize_arrow_schema(schema)` straight to native `_client`.
- `close()` is idempotent; after `close()`, `.closed` is `True` and command/query calls raise canonical `InterfaceError`.
- Keep all native imports under `TYPE_CHECKING`; zero inline `#` comments or `# type: ignore[override]`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/test_mongodb_sync_driver.py`:

1. `test_sync_driver_is_non_sql_and_sets_dialect_tag` — assert `not issubclass(SyncMongoDBDriver, SyncDatabaseDriver)`, `dialect == "mongodb"`, `dialect_tag == 14`.
2. `test_sync_driver_raises_missing_dependency_when_wheel_absent` — monkeypatch `sys.modules["vertebra._mongodb"] = None`, reset dependency cache, assert `MissingDependencyError` matching `vertebra-core\[mongodb\]`.
3. `test_sync_driver_lifecycle_close_and_context_manager` — construct real `SyncMongoDBDriver(MongoDBConfig())` (lazy native client, no network), verify `closed is False`, exit `with` block, verify `closed is True`, verify second `close()` succeeds, verify `ping()` and `run_command({"ping": 1})` raise `InterfaceError`.
4. `test_sync_driver_bson_helpers_respect_config_flags` — verify `encode_bson`, `decode_bson`, and `bson_size` honoring `preserve_int_types=True`.
5. `test_sync_driver_rejects_malformed_raw_command_and_empty_collection` — assert `run_raw_command(b"\x01\x02")` raises `DataError` and `find("")` raises `ImproperConfigurationError`.

## Verification

```bash
# Run SyncMongoDBDriver unit tests
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_sync_driver.py -q --tb=short

# Lint and type-check touched files
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/test_mongodb_sync_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/test_mongodb_sync_driver.py
```

## Acceptance Criteria

- [ ] `SyncMongoDBDriver` exposes all required non-SQL document, command, raw cursor, BSON, and Arrow methods.
- [ ] `SyncMongoDBDriver` does not subclass `SyncDatabaseDriver`.
- [ ] Missing extension raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- [ ] All tests in `test_mongodb_sync_driver.py`, `ruff check`, and `mypy` pass cleanly.

## Notes & Discoveries

None at planning time.

[^redis-sync]: `src/py/vertebra/db/adapters/redis/_sync.py` — Non-SQL sync driver template.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver mixin.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-21 and REQ-22 contracts.
