---
type: Task
id: "ch02-mongodb:t25"
chapter_id: ch02-mongodb
title: "Implement _MongoDBDriverBase and SyncMongoDBDriver commands, listing, and lifecycle"
description: "Create adapters/mongodb/_base.py (_MongoDBDriverBase for shared non-I/O members) and _sync.py (SyncMongoDBDriver commands, listing, and lifecycle), plus mode-parametrized unit tests."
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
  - src/py/vertebra/db/adapters/mongodb/_base.py
  - src/py/vertebra/db/adapters/mongodb/_sync.py
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_driver.py
estimated_loc: 270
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
  - id: redis-sync
    resource: src/py/vertebra/db/adapters/redis/_sync.py
    title: "Non-SQL SyncRedisDriver over CommonDriverMixin"
  - id: driver-common
    resource: src/py/vertebra/db/driver/_common.py::CommonDriverMixin
    title: "Shared driver mixin without SQL base class coupling"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-21 document and command API"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R1/PA-09 typed broker, R3 shared _base.py, R5 layout, and R7 parametrized twin tests"
tags:
  - python
  - mongodb
  - driver
  - sync
---

# t25 — Implement `_MongoDBDriverBase` and `SyncMongoDBDriver` commands, listing, and lifecycle

## Objective & Scope Boundary

Create `src/py/vertebra/db/adapters/mongodb/_base.py` defining `_MongoDBDriverBase(CommonDriverMixin[MongoDBConfig])` (`__slots__ = ()`) for all non-I/O members shared by the sync and async drivers (R3), and create `src/py/vertebra/db/adapters/mongodb/_sync.py` defining `SyncMongoDBDriver(_MongoDBDriverBase)` with `src/py/tests/unit/db/adapters/mongodb/test_driver.py` [^redis-sync] [^driver-common] [^cleanup-spec]. Find, aggregate, and Arrow methods live in `t26`; `AsyncMongoDBDriver` inherits `_MongoDBDriverBase` and adds `"async"` mode to `test_driver.py` in `t27`–`t28`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/redis/_sync.py:41-97` — Mixin subclass, `__slots__`, lazy native client.
- `src/py/vertebra/db/driver/_common.py:115-150` — `CommonDriverMixin.__init__(config, broker=broker)`.

## Symbol & Signature Contracts

In `src/py/vertebra/db/adapters/mongodb/_base.py` (`SyncBrokerLeaseSource` and `AsyncBrokerLeaseSource` imported under `TYPE_CHECKING` from `vertebra.extensions.broker.transport` per PA-09):

```python
class _MongoDBDriverBase(CommonDriverMixin[MongoDBConfig]):
    dialect: ClassVar[str] = "mongodb"
    dialect_tag: ClassVar[int] = MONGODB_DIALECT_TAG
    __slots__ = ()

    def __init__(
        self,
        config: MongoDBConfig | None = None,
        *,
        broker: SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None,
    ) -> None: ...
    @property
    def closed(self) -> bool: ...
    def encode_bson(self, document: Mapping[str, Any]) -> bytes: ...
    def decode_bson(self, data: bytes) -> dict[str, Any]: ...
    def bson_size(self, document: Mapping[str, Any]) -> int: ...
```

In `src/py/vertebra/db/adapters/mongodb/_sync.py` (inheriting `_MongoDBDriverBase` first):

```python
class SyncMongoDBDriver(_MongoDBDriverBase):
    __slots__ = ("_client",)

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
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]: ...
```

## Edge Cases & Error Semantics

- No `SyncDatabaseDriver` base [^root-spec].
- The native client builds lazily from `build_mongodb_client_kwargs(config)` through `load_native_mongodb()`; a missing wheel raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- `decode_bson` on `_MongoDBDriverBase` uses `config.preserve_int_types`, `preserve_binary`, and `uuid_representation`.
- `close()` is idempotent; afterwards `closed` is `True` and calls raise `InterfaceError`.
- Follow R5/R8 rules: `__all__` sorted per `RUF022`, module ordering (docstring, imports, `TYPE_CHECKING`, `__all__`, public, private), class ordering (`__slots__`, `__init__`, properties, public, private), no `PLC0415`, no `BLE001`/`S110`/`S112`, no docstrings on `@overload` stubs (`D418`), clean under Pyright unnecessary rules, no inline `#` comments or `# type: ignore[override]`.

## Public-Seam Test Blueprint

In `src/py/tests/unit/db/adapters/mongodb/test_driver.py` (structured with `@pytest.mark.parametrize("mode", ["sync"])` helper so `t27` adds `"async"` cleanly without duplicate files):

1. `test_driver_is_non_sql_and_sets_dialect_tag` — not a `SyncDatabaseDriver` subclass; `dialect == "mongodb"`; tag `14`.
2. `test_driver_raises_missing_dependency_when_wheel_absent` — `sys.modules["vertebra._mongodb"] = None` plus cache reset raises `MissingDependencyError` matching `vertebra-core\[mongodb\]`.
3. `test_driver_lifecycle_close_and_context_manager` — `SyncMongoDBDriver(MongoDBConfig())` needs no network; leaving `with` closes; second `close()` succeeds; `ping()` and `run_command({"ping": 1})` raise `InterfaceError`.
4. `test_driver_bson_helpers_respect_config_flags` — `preserve_int_types=True` returns `Int32` and `Int64`.
5. `test_driver_rejects_malformed_raw_command` — `run_raw_command(b"\x01\x02")` raises `DataError`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_driver.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/mongodb/_base.py src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync mypy src/py/vertebra/db/adapters/mongodb/_base.py src/py/vertebra/db/adapters/mongodb/_sync.py src/py/tests/unit/db/adapters/mongodb/test_driver.py
uv run --no-sync pyright src/py/vertebra/db/adapters/mongodb/_base.py src/py/vertebra/db/adapters/mongodb/_sync.py
```

## Acceptance Criteria

- [ ] `_MongoDBDriverBase(CommonDriverMixin[MongoDBConfig])` owns all shared non-I/O members (`__slots__ = ()`) and types `broker: SyncBrokerLeaseSource | AsyncBrokerLeaseSource | None = None`.
- [ ] `SyncMongoDBDriver` inherits `_MongoDBDriverBase` first and exposes commands, listing, and lifecycle without SQL base classes.
- [ ] A missing wheel raises `MissingDependencyError` naming `vertebra-core[mongodb]`.
- [ ] Tests, `ruff check`, `mypy`, and `pyright` pass.

## Notes & Discoveries

None.

[^redis-sync]: `src/py/vertebra/db/adapters/redis/_sync.py` — Non-SQL sync driver template.
[^driver-common]: `src/py/vertebra/db/driver/_common.py::CommonDriverMixin` — Shared driver mixin.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-21 contracts.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R1/PA-09, R3, R5, and R7 rules.
