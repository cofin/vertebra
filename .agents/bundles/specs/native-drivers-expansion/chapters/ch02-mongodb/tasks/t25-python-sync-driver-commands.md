---
type: Task
id: "ch02-mongodb:t25"
chapter_id: ch02-mongodb
title: "Implement SyncMongoDBDriver commands, listing, BSON helpers, and lifecycle"
description: "Create src/py/vertebra/db/adapters/mongodb/_sync.py with SyncMongoDBDriver construction, command methods, list methods, BSON helpers, and close semantics, plus unit tests."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t20"
  - "ch02-mongodb:t24"
read_set:
  - "src/py/vertebra/db/adapters/redis/_sync.py:41-97"
  - "src/py/vertebra/db/driver/_common.py:115-150"
files:
  - src/py/vertebra/db/adapters/mongodb/_sync.py
tests:
  - src/py/tests/unit/db/test_mongodb_sync_driver.py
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
  - id: redis-sync
    resource: src/py/vertebra/db/adapters/redis/_sync.py
    title: "Non-SQL SyncRedisDriver over CommonDriverMixin"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared driver mixin without SQL base class coupling"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-21 document and command API"
tags:
  - python
  - mongodb
  - driver
  - sync
---

# t25 — Implement `SyncMongoDBDriver` commands, listing, BSON helpers, and lifecycle

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/_sync.py` defining `SyncMongoDBDriver(CommonDriverMixin[MongoDBConfig])` with `src/py/tests/unit/db/test_mongodb_sync_driver.py` [^redis-sync] [^driver-common]. Find, aggregate, and Arrow methods live in `t26`. Runs in parallel with `t27`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/_sync.py:41-97` — Mixin subclass, `__slots__`, lazy native client.
- `src/py/vertebra/db/driver/_common.py:115-150` — `CommonDriverMixin.__init__(config, broker=broker)`.

## Symbol & Signature Contracts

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
    @overload
    def run_cursor_command(self, command: Mapping[str, Any], *, database: str | None = ..., batch_size: int | None = ..., raw: Literal[False] = ...) -> SyncMongoDBCursor: ...
    @overload
    def run_cursor_command(self, command: Mapping[str, Any], *, database: str | None = ..., batch_size: int | None = ..., raw: Literal[True]) -> SyncMongoDBRawCursor: ...
    def list_databases(self, filter: Mapping[str, Any] | None = None, *, name_only: bool | None = None) -> list[dict[str, Any]]: ...
    def list_collections(self, *, database: str | None = None, filter: Mapping[str, Any] | None = None, name_only: bool | None = None, batch_size: int | None = None) -> list[dict[str, Any]]: ...
    def list_collection_names(self, *, database: str | None = None, filter: Mapping[str, Any] | None = None) -> list[str]: ...
    def encode_bson(self, document: Mapping[str, Any]) -> bytes: ...
    def decode_bson(self, data: bytes) -> dict[str, Any]: ...
    def bson_size(self, document: Mapping[str, Any]) -> int: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]: ...
```

## Edge Cases & Error Semantics

- No `SyncDatabaseDriver` base [^root-spec].
- The native client builds lazily from `build_mongodb_client_kwargs(config)` through `load_native_mongodb()`; a missing wheel raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- `decode_bson` uses `config.preserve_int_types`, `preserve_binary`, and `uuid_representation`.
- `close()` is idempotent; afterwards `closed` is `True` and calls raise `InterfaceError`.
- Native types import under `TYPE_CHECKING`; no inline `#` comments or `# type: ignore[override]`.

## Public-Seam Test Blueprint

In `test_mongodb_sync_driver.py`:

1. `test_sync_driver_is_non_sql_and_sets_dialect_tag` — not a `SyncDatabaseDriver` subclass; `dialect == "mongodb"`; tag `14`.
2. `test_sync_driver_raises_missing_dependency_when_wheel_absent` — `sys.modules["vertebra._mongodb"] = None` plus cache reset raises `MissingDependencyError` matching `vertebra-core\[mongodb\]`.
3. `test_sync_driver_lifecycle_close_and_context_manager` — `SyncMongoDBDriver(MongoDBConfig())` needs no network; leaving `with` closes; second `close()` succeeds; `ping()` and `run_command({"ping": 1})` raise `InterfaceError`.
4. `test_sync_driver_bson_helpers_respect_config_flags` — `preserve_int_types=True` returns `Int32` and `Int64`.
5. `test_sync_driver_rejects_malformed_raw_command` — `run_raw_command(b"\x01\x02")` raises `DataError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mongodb_sync_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/test_mongodb_sync_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/test_mongodb_sync_driver.py
```

## Acceptance Criteria

- [ ] `SyncMongoDBDriver` exposes commands, listing, BSON helpers, and lifecycle without SQL base classes.
- [ ] A missing wheel raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- [ ] Tests, `ruff check`, and `mypy` pass.

## Notes & Discoveries

None.

[^redis-sync]: `src/py/vertebra/db/adapters/redis/_sync.py` — Non-SQL sync driver template.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver mixin.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-21 contracts.
