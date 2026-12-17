---
type: Task
id: "ch06:t26"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 2): Implement DataFusion typing contexts and data dictionary"
description: "Create adapters/datafusion/_typing.py (parameter TypedDicts including table/store registration options and contexts) and adapters/datafusion/data_dictionary.py over SyncDataDictionaryBase/AsyncDataDictionaryBase."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t25"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/_typing.py:1-160"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/_typing.py:499-512"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/data_dictionary.py:1-60"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268"
  - "src/py/vertebra/db/adapters/datafusion/driver.py:20-96"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: df-engine
    resource: "repo:src/py/vertebra/db/adapters/datafusion/driver.py::DataFusionEngine"
    title: "DataFusion engine source registration APIs"
  - id: duckdb-dd
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/duckdb/data_dictionary.py::DuckDBSyncDataDictionary"
    title: "Reference analytical data dictionary"
tags:
  - sqlspec
  - datafusion
  - typing
  - data-dictionary
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/datafusion/_typing.py` and `src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` for `#414`. Because `sqlspec.data_dictionary.dialects` has no DataFusion dialect module, subclass public `SyncDataDictionaryBase` and `AsyncDataDictionaryBase` (`sqlspec.driver`) using `information_schema.tables` and `information_schema.columns` without importing `sqlspec.adapters.*` or private `sqlspec._*` modules.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/_typing.py:1-160` — `TypedDict` schemas and the sync connection context.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/_typing.py:499-512` — session context subclasses.
- `src/py/vertebra/extensions/sqlspec/adapters/duckdb/data_dictionary.py:1-60` — `SyncDataDictionary` / `AsyncDataDictionary` layout.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130` — `_AdapterSyncConnectionContext` attributes and constructor.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268` — `_needs_cleanup`, `_should_reset`, and the default `_rollback_conn` / `_reset_conn` hooks.
- `src/py/vertebra/db/adapters/datafusion/driver.py:20-96` — `DataFusionEngine` table/Arrow registration methods.

## Symbol & Signature Contracts

- **`adapters/datafusion/_typing.py`**:
  - `DataFusionConnectionParams(TypedDict, total=False)`: `dsn`, `url`, `mode`, `target_partitions`, `memory_limit_mb`, `tables`, `arrow_tables`, `object_stores`, `extra`.
  - `DataFusionPoolParams(DataFusionConnectionParams, total=False)`: `min_size`, `max_size`, `share_pool`.
  - `DataFusionDriverFeatures(TypedDict, total=False)`: `json_serializer`, `json_deserializer`, `on_connection_create`, `reset_session_on_release`, `tables`, `arrow_tables`, `object_stores`, `enable_events`, `events_backend`.
  - `DataFusionSyncConnectionContext`, `DataFusionAsyncConnectionContext`, `DataFusionSyncSessionContext`, `DataFusionAsyncSessionContext` with `__slots__ = ()` and `_engine_label: ClassVar[str] = "DataFusion"`. The session contexts set `_connection_context_type` to the matching connection context.
  - Under `TYPE_CHECKING`, parameterize the connection bases with `DataFusionEngine` and the session bases with `Any`. `_typing.py` does not import `adapters/datafusion/driver.py`, which `ch06:t27` creates.
  - Keep the inherited `_rollback_conn` and `_reset_conn`. `DataFusionEngine` has no `in_transaction`, `rollback`, `reset_session`, or `reset`, so both do nothing on release.
- **`adapters/datafusion/data_dictionary.py`**:
  - `DataFusionSyncDataDictionary(SyncDataDictionaryBase)` and `DataFusionAsyncDataDictionary(AsyncDataDictionaryBase)`:
    - `dialect: ClassVar[str] = "datafusion"`, `__slots__ = ()`.
    - Module constant `DATAFUSION_CONFIG: Final[DialectConfig] = DialectConfig(name="datafusion", feature_versions={}, feature_flags={"supports_transactions": False, "supports_indexes": False, "supports_foreign_keys": False, "supports_returning": False, "supports_cte": True, "supports_window_functions": True, "supports_arrow": True}, type_mappings={"json": "VARCHAR", "uuid": "VARCHAR", "text": "VARCHAR", "boolean": "BOOLEAN", "integer": "BIGINT", "float": "DOUBLE", "timestamp": "TIMESTAMP", "blob": "BYTEA"}, version_pattern=re.compile(r"(\d+)\.(\d+)\.(\d+)"), default_schema="public", parameter_style="numeric")`, with `DialectConfig` imported from `sqlspec.data_dictionary`. Never pass it to `register_dialect`.
    - Override `get_dialect_config(self) -> DialectConfig` to return `DATAFUSION_CONFIG`. The inherited method looks `"datafusion"` up in the upstream registry and raises `ValueError: Unknown dialect: datafusion`.
    - Use inline SQL only. Never call `get_query`, `get_query_text`, or `get_query_text_or_none`; they load per-dialect SQL files that do not exist for DataFusion.
    - Implement `get_version` (`SELECT version()`, parsed with `DATAFUSION_CONFIG.version_pattern`; the engine returns text such as `Apache DataFusion 55.2.0, x86_64 on linux`), `get_tables` (`SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_schema = $1`), `get_columns` (`SELECT table_schema, table_name, column_name, data_type, is_nullable, ordinal_position FROM information_schema.columns WHERE ...`), `get_indexes` (`[]`, DataFusion has no B-tree secondary indexes), `get_foreign_keys` (`[]`), `get_optimal_type` (lookup in `DATAFUSION_CONFIG.type_mappings`, default `"VARCHAR"`), `list_available_features` (sorted `feature_flags` keys), `get_feature_flag` (lookup in `feature_flags`, default `False`), and `resolve_ddl_dialect(self, driver: Any) -> str | None` returning `"postgres"`.
    - `information_schema.columns.ordinal_position` is zero-based and `data_type` holds Arrow type names (`Int64`, `Utf8`). Order columns by `ordinal_position` and pass `data_type` through unchanged.

## Edge Cases & Error Semantics

- Use zero `sqlspec.adapters.*` or private `sqlspec._*` imports in `data_dictionary.py`.
- Default `schema` to `"public"` when `schema is None` in `information_schema` queries.
- The information schema is off on a fresh `DataFusionEngine`. Tests call `enable_information_schema(engine)` from `ch06:t25` first; `ch06:t28` makes the config do the same for every engine it builds.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py` verifying `DataFusionSyncDataDictionary` and `DataFusionAsyncDataDictionary` against driver doubles that run their SQL on a live in-process `DataFusionEngine` with the information schema enabled (`get_version`, `get_tables`, `get_columns`, `get_indexes() == []`, `get_foreign_keys() == []`), `get_dialect_config() is DATAFUSION_CONFIG`, `resolve_schema(None) == "public"` without `ValueError`, `resolve_ddl_dialect(driver) == "postgres"`, plus `TypedDict` and context cleanup behavior.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/_typing.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/_typing.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/_typing.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion.py -q --tb=short
```

## Acceptance Criteria

- [x] `_typing.py` defines parameter/feature schemas (including `tables`, `arrow_tables`, `object_stores`) and connection/session contexts.
- [x] `data_dictionary.py` implements `DataFusionSyncDataDictionary` and `DataFusionAsyncDataDictionary` over `information_schema` using public `sqlspec` APIs only.
- [x] `ruff`, `mypy`, and `test_datafusion.py` pass with zero errors.

## Notes & Discoveries

Implemented `adapters/datafusion/_typing.py` and `adapters/datafusion/data_dictionary.py` with static `DATAFUSION_CONFIG` (`DialectConfig`) and `information_schema` queries using public `sqlspec` APIs only. Verified with `ruff`, `mypy`, `pyright`, and live DataFusion tests in `test_datafusion.py`.
