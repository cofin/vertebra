---
type: Task
id: "ch06:t10"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 2): Implement Sybase typing contexts and data dictionary"
description: "Create adapters/sybase/_typing.py (parameter TypedDicts and contexts with reset_session_on_release) and adapters/sybase/data_dictionary.py providing SybaseSyncDataDictionary and AsyncDataDictionaryBase-backed SybaseAsyncDataDictionary."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t09"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:1-60"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:131-220"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:838-935"
  - "src/py/vertebra/db/adapters/sybase/driver.py:52-135"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py
estimated_loc: 245
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: mssql-typing
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py::MSSQLConnectionParams"
    title: "Reference TypedDicts and lifecycle contexts"
  - id: driver-contexts
    resource: "repo:src/py/vertebra/extensions/sqlspec/driver/contexts.py::_AdapterSyncConnectionContext"
    title: "Shared connection and session contexts"
tags:
  - sqlspec
  - sybase
  - typing
  - data-dictionary
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/sybase/_typing.py` and `src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py`, and extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` for `#411`. Because upstream `sqlspec.data_dictionary.dialects.sybase.dictionary` provides `SybaseSyncDataDictionary` only, implement `SybaseAsyncDataDictionary` over public `AsyncDataDictionaryBase` (`sqlspec.driver`) and `sqlspec.data_dictionary.dialects.sybase` helpers without importing `sqlspec.adapters.*`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:1-60` — imports, `TYPE_CHECKING` base aliases, and the start of the `TypedDict` layout.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:131-220` — pool and feature `TypedDict`s and the four context subclasses.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130` — `_AdapterSyncConnectionContext` attributes and constructor.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268` — `_needs_cleanup`, `_should_reset`, and the default `_rollback_conn` / `_reset_conn` hooks.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:838-935` — `_record_exit_exception`, `_rollback_connection_sync` / `_async`, and `_reset_connection_sync` / `_async`.
- `src/py/vertebra/db/adapters/sybase/driver.py:52-135` — `_SybaseDriverBase` (`in_transaction`); the native drivers expose no `reset_session()` or `reset()`.

## Symbol & Signature Contracts

- **`adapters/sybase/_typing.py`**:
  - `SybaseConnectionParams(TypedDict, total=False)`: `dsn`, `url`, `connection_string`, `host`, `server`, `address`, `port`, `database`, `db`, `user`, `uid`, `password`, `pwd`, `application_name`, `charset`, `packet_size`, `tls_mode`, `tls_profile`, `password_encryption`, `ca_pem`, `client_cert_pem`, `client_key_pem`, `server_name`, `connect_timeout_ms`, `connect_timeout`, `query_timeout_ms`, `enable_lowercase_column_names`, `extra`.
  - `SybasePoolParams(SybaseConnectionParams, total=False)`: `min_size`, `max_size`, `share_pool`, `statement_cache_size`, `statement_cache_capacity`. `SybaseConfig` has no pool-size fields, so `ch06:t12` treats `min_size` and `max_size` as pool-only keys and never passes them to `build_connection_config`.
  - `SybaseDriverFeatures(TypedDict, total=False)`: `json_serializer`, `json_deserializer`, `on_connection_create`, `reset_session_on_release`, `enable_events`, `events_backend`.
  - `SybaseSyncConnectionContext`, `SybaseAsyncConnectionContext`, `SybaseSyncSessionContext`, `SybaseAsyncSessionContext` with `__slots__ = ()` and `_engine_label: ClassVar[str] = "Sybase"`. The session contexts set `_connection_context_type` to the matching connection context.
  - Under `TYPE_CHECKING`, parameterize the connection bases with `SyncSybaseDriver` / `AsyncSybaseDriver` and the session bases with `Any`. `_typing.py` does not import `adapters/sybase/driver.py`, which `ch06:t11` creates.
  - `_rollback_conn(self, conn)` calls `_rollback_connection_sync(conn, rollback_sql="ROLLBACK TRANSACTION", check_closed=True)` (async: `await _rollback_connection_async(...)`).
  - `_reset_conn(self, conn)` calls `_reset_connection_sync(conn, "SET ROWCOUNT 0", check_closed=True)` (async: `await _reset_connection_async(...)`).
- **`adapters/sybase/data_dictionary.py`**:
  - `SybaseSyncDataDictionary(_UpstreamSybaseSyncDataDictionary)`: `dialect: ClassVar[str] = "sybase"`, `__slots__ = ()`.
  - `SybaseAsyncDataDictionary(AsyncDataDictionaryBase)`: `dialect: ClassVar[str] = "sybase"`, `__slots__ = ()`, using `SYBASE_CONFIG`, `build_column_metadata`, `build_foreign_key_metadata`, `build_index_metadata`, and `parse_sybase_version` from `sqlspec.data_dictionary.dialects.sybase` with `await driver.select(...)` / `await driver.select_one_or_none(...)` / `await driver.select_value_or_none(...)` for `get_version`, `get_feature_flag`, `get_optimal_type`, `get_tables`, `get_columns`, `get_indexes`, `get_foreign_keys`, and `list_available_features`.

## Edge Cases & Error Semantics

- Use zero `sqlspec.adapters.*` or private `sqlspec._*` imports in `data_dictionary.py`.
- Re-export `SybaseVersionInfo` from `sqlspec.data_dictionary.dialects.sybase`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py` verifying:
  - `SybaseSyncDataDictionary` and `SybaseAsyncDataDictionary` `dialect == "sybase"`, `get_optimal_type`, `list_available_features`, and async `get_version` / `get_tables` / `get_columns` / `get_indexes` queries on an async driver double.
  - `SybaseSyncConnectionContext` / `SybaseAsyncConnectionContext` roll back an open transaction on exit, run `SET ROWCOUNT 0` when `reset_session_on_release=True`, prefer a `reset_session()` hook when the connection double has one, and propagate cleanup failures without swallowing primary exceptions.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/_typing.py src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/_typing.py src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/_typing.py src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase.py -q --tb=short
```

## Acceptance Criteria

- [x] `_typing.py` defines schemas and contexts that roll back and reset on release.
- [x] `data_dictionary.py` implements both `SybaseSyncDataDictionary` and `SybaseAsyncDataDictionary` using public `sqlspec` APIs only.
- [x] `ruff`, `mypy`, and `test_sybase.py` pass with zero errors.

## Notes & Discoveries

None yet.
