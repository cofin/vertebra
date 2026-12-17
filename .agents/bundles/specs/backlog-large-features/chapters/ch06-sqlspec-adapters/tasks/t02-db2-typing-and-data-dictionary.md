---
type: Task
id: "ch06:t02"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 2): Implement Db2 typing contexts and data dictionary"
description: "Create adapters/db2/_typing.py (parameter TypedDicts and connection/session contexts with reset_session_on_release) and adapters/db2/data_dictionary.py subclassing upstream Db2SyncDataDictionary and Db2AsyncDataDictionary."
worksheet_format: full
status: complete
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t01"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:1-60"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:131-220"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/data_dictionary.py:1-33"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268"
  - "src/py/vertebra/extensions/sqlspec/driver/contexts.py:838-935"
  - "src/py/vertebra/db/adapters/db2/driver.py:105-187"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/_typing.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/data_dictionary.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py
estimated_loc: 215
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
  - db2
  - typing
  - data-dictionary
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/db2/_typing.py` and `src/py/vertebra/extensions/sqlspec/adapters/db2/data_dictionary.py`, and add unit tests to `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` for `#409`. Keep `data_dictionary.py` free of `sqlspec.adapters.*` imports by subclassing `sqlspec.data_dictionary.dialects.db2.dictionary`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:1-60` — imports, `TYPE_CHECKING` base aliases, and the start of the `TypedDict` layout.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/_typing.py:131-220` — pool and feature `TypedDict`s and the four context subclasses.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/data_dictionary.py:1-33` — upstream dialect dictionary subclassing pattern.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:89-130` — `_AdapterSyncConnectionContext` attributes and constructor.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:244-268` — `_needs_cleanup`, `_should_reset`, and the default `_rollback_conn` / `_reset_conn` hooks.
- `src/py/vertebra/extensions/sqlspec/driver/contexts.py:838-935` — `_record_exit_exception`, `_rollback_connection_sync` / `_async`, and `_reset_connection_sync` / `_async`.
- `src/py/vertebra/db/adapters/db2/driver.py:105-187` — `_DB2DriverBase` (`in_transaction`, `closed`); the native drivers expose no `reset_session()` or `reset()`.

## Symbol & Signature Contracts

- **`src/py/vertebra/extensions/sqlspec/adapters/db2/_typing.py`**:
  - `DB2ConnectionParams(TypedDict, total=False)`: `dsn`, `url`, `connection_string`, `host`, `hostname`, `port`, `database`, `user`, `uid`, `password`, `pwd`, `application_name`, `current_schema`, `security`, `secmec`, `tls_enabled`, `tls_profile`, `trust_server_certificate`, `ca_pem`, `server_name`, `krb_token`, `krb_principal`, `token_provider`, `connect_timeout_ms`, `connect_timeout`, `query_timeout_ms`, `fetch_batch_size`, `lob_chunk_size`, `enable_lowercase_column_names`, `extra`.
  - `DB2PoolParams(DB2ConnectionParams, total=False)`: `min_size`, `max_size`, `pool_min_size`, `pool_max_size`, `acquire_timeout`, `share_pool`, `statement_cache_size`.
  - `DB2DriverFeatures(TypedDict, total=False)`: `json_serializer`, `json_deserializer`, `on_connection_create`, `reset_session_on_release`, `enable_events`, `events_backend`.
  - `DB2SyncConnectionContext`, `DB2AsyncConnectionContext`, `DB2SyncSessionContext`, `DB2AsyncSessionContext`: subclass `_AdapterSyncConnectionContext`, `_AdapterAsyncConnectionContext`, `_AdapterSyncSessionContext`, and `_AdapterAsyncSessionContext` with `__slots__ = ()` and `_engine_label: ClassVar[str] = "DB2"`. The session contexts set `_connection_context_type` to the matching connection context.
  - Under `TYPE_CHECKING`, parameterize the connection bases with `SyncDB2Driver` / `AsyncDB2Driver` and the session bases with `Any`. `_typing.py` does not import `adapters/db2/driver.py`, which `ch06:t03` creates.
  - `_rollback_conn(self, conn)` calls `_rollback_connection_sync(conn, rollback_sql="ROLLBACK", check_closed=True)` (async: `await _rollback_connection_async(...)`).
  - `_reset_conn(self, conn)` calls `_reset_connection_sync(conn, statement, check_closed=True)` (async: `await _reset_connection_async(...)`). `statement` is `SET CURRENT SCHEMA = {quote_db2_identifier(schema)}` when `self._config.driver_config.current_schema` is set, else `SET CURRENT SCHEMA = USER`.
- **`src/py/vertebra/extensions/sqlspec/adapters/db2/data_dictionary.py`**:
  - Import `Db2SyncDataDictionary` and `Db2AsyncDataDictionary` from `sqlspec.data_dictionary.dialects.db2.dictionary` and `Db2VersionInfo` from `sqlspec.data_dictionary.dialects.db2`.
  - Export `DB2SyncDataDictionary`, `DB2AsyncDataDictionary`, and `Db2VersionInfo` with `dialect: ClassVar[str] = "db2"` and `__slots__ = ()`.

## Edge Cases & Error Semantics

- Preserve primary body exceptions during context exit while surfacing rollback/reset/release errors via `_record_exit_exception` inherited from `_AdapterSyncConnectionContext` / `_AdapterAsyncConnectionContext`.
- Avoid importing `sqlspec.adapters.*` or private `sqlspec._*` modules in `data_dictionary.py`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py` verifying:
  - `DB2SyncDataDictionary` and `DB2AsyncDataDictionary` have `dialect == "db2"` and inherit from upstream `Db2SyncDataDictionary` / `Db2AsyncDataDictionary`.
  - `DB2ConnectionParams`, `DB2PoolParams`, and `DB2DriverFeatures` `TypedDict` keys resolve cleanly.
  - `DB2SyncConnectionContext` / `DB2AsyncConnectionContext` roll back an open transaction on exit, run `SET CURRENT SCHEMA = USER` (or the configured schema) when `reset_session_on_release=True`, prefer a `reset_session()` hook when the connection double has one, and propagate cleanup failures without swallowing primary exceptions.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/_typing.py src/py/vertebra/extensions/sqlspec/adapters/db2/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/_typing.py src/py/vertebra/extensions/sqlspec/adapters/db2/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/_typing.py src/py/vertebra/extensions/sqlspec/adapters/db2/data_dictionary.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2.py -q --tb=short
```

## Acceptance Criteria

- [x] `_typing.py` defines parameter `TypedDict` schemas and sync/async connection and session contexts.
- [x] `data_dictionary.py` subclasses `Db2SyncDataDictionary` and `Db2AsyncDataDictionary` without importing `sqlspec.adapters`.
- [x] `ruff`, `mypy`, and `test_db2.py` pass with zero errors.

## Notes & Discoveries

None yet.
