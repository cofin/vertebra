---
type: Task
id: "ch02:t23"
chapter_id: ch02-serializers-bridge-caches
title: "Audit explicit gc=False structs & is_struct checks across vertebra.db"
description: "Remove gc=False from BaseDatabaseConfig, BaseRESPConfig, NotificationEvent, cyclic database configs, CDC/RLS records, and cyclic Postgres value structs while keeping acyclic primitive DB structs gc=False, and update test_capabilities.py."
worksheet_format: compact
status: stable
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t02"
read_set:
  - "src/py/vertebra/db/driver/_common.py:70-82"
  - "src/py/vertebra/db/driver/_resp.py:155-175"
  - "src/py/vertebra/db/driver/capabilities.py:39-56"
  - "src/py/vertebra/db/cdc.py:20-38"
  - "src/py/vertebra/db/rls.py:38-55"
  - "src/py/vertebra/db/adapters/oracle/core.py:520-530"
  - "src/py/vertebra/db/adapters/postgres/types.py:66-80"
  - "src/py/vertebra/db/adapters/postgres/types.py:146-205"
  - "src/py/vertebra/db/adapters/postgres/types.py:318-330"
  - "src/py/vertebra/db/adapters/postgres/types.py:420-498"
  - "src/py/vertebra/db/adapters/redis/config.py:15-28"
  - "src/py/vertebra/db/adapters/sybase/config.py:20-34"
  - "src/py/vertebra/db/adapters/valkey/config.py:17-30"
  - "src/py/tests/unit/db/driver/test_capabilities.py:593-626"
files:
  - src/py/vertebra/db/adapters/bigquery/config.py
  - src/py/vertebra/db/adapters/databricks/config.py
  - src/py/vertebra/db/adapters/db2/config.py
  - src/py/vertebra/db/adapters/duckdb/config.py
  - src/py/vertebra/db/adapters/mongodb/config.py
  - src/py/vertebra/db/adapters/mssql/config.py
  - src/py/vertebra/db/adapters/mysql/config.py
  - src/py/vertebra/db/adapters/oracle/config.py
  - src/py/vertebra/db/adapters/oracle/core.py
  - src/py/vertebra/db/adapters/postgres/config.py
  - src/py/vertebra/db/adapters/postgres/options.py
  - src/py/vertebra/db/adapters/postgres/types.py
  - src/py/vertebra/db/adapters/redis/config.py
  - src/py/vertebra/db/adapters/spanner/change_stream.py
  - src/py/vertebra/db/adapters/spanner/config.py
  - src/py/vertebra/db/adapters/sqlite/config.py
  - src/py/vertebra/db/adapters/sybase/config.py
  - src/py/vertebra/db/adapters/valkey/config.py
  - src/py/vertebra/db/cdc.py
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_resp.py
  - src/py/vertebra/db/driver/capabilities.py
  - src/py/vertebra/db/rls.py
tests:
  - src/py/tests/unit/db/driver/test_capabilities.py
estimated_loc: 75
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8a0d5302
sources:
  - id: db-capabilities
    resource: "repo:src/py/vertebra/db/driver/capabilities.py::NotificationEvent"
    title: "Database notification event and capability structs"
  - id: db-common-config
    resource: "repo:src/py/vertebra/db/driver/_common.py::BaseDatabaseConfig"
    title: "Base database configuration struct"
tags:
  - gc-safety
  - msgspec
  - database
completed_at: 2026-12-12T21:00:20Z
blocked_reason: null
---

## Objective & Scope Boundary

Remove explicit `gc=False` from `BaseDatabaseConfig`, `BaseRESPConfig`, `NotificationEvent` (which holds `metadata: dict[str, Any]`), cyclic adapter configs, `ChangeEvent`, `TenantPredicate`, and cyclic Postgres value containers across `src/py/vertebra/db/` (`#344`), adopt `msgspec.inspect.is_struct` in `db/adapters/oracle/core.py` (`#345`), and update `src/py/tests/unit/db/driver/test_capabilities.py` lines 606–624 for `NotificationEvent` cyclic-GC tracking[^db-capabilities][^db-common-config].

Out of scope: database driver runtime optimizations (`ch04`) and SQL queue consolidation (`ch05`).

## Bounded Read Manifest

Read only the targeted class headers in `read_set` plus the one-line class headers of the listed adapter `config.py` files (`BigQueryConfig`, `BigQueryDryRunResult`, `DatabricksConfig`, `DB2Config`, `DuckDBConfig`, `MongoDBConfig`, `MSSQLConfig`, `MySQLConfig`, `_ParsedCloudSQLDSN`, `OracleWallet`, `PostgreSQLConfig`, `_AuthOptions`, `_PoolOptions`, `RedisConfig`, `SpannerChangeStreamRecord`, `SpannerConfig`, `SQLiteConfig`, `SybaseConfig`, `ValkeyConfig`).

## Contracts & Edge Cases

1. **Remove `gc=False` from cyclic-capable `db/` structs (`#344`)**:
   - `src/py/vertebra/db/driver/_common.py:71` (`BaseDatabaseConfig` — removing `gc=False` also flips `OracleConfig`, which inherits from `BaseDatabaseConfig` without explicit `gc=False`, to `gc=True`) and `src/py/vertebra/db/driver/_resp.py:158` (`BaseRESPConfig`).
   - `src/py/vertebra/db/driver/capabilities.py:40` (`NotificationEvent` — holds `metadata: dict[str, Any]`; keep `QueueExtraColumn` `gc=False` since its fields are `str` and `str | None`).
   - `src/py/vertebra/db/cdc.py:23` (`ChangeEvent`), `src/py/vertebra/db/rls.py:41` (`TenantPredicate`).
   - Adapter configs & options: `src/py/vertebra/db/adapters/bigquery/config.py:31` (`BigQueryConfig`), `src/py/vertebra/db/adapters/bigquery/config.py:273` (`BigQueryDryRunResult`), `src/py/vertebra/db/adapters/databricks/config.py:27` (`DatabricksConfig`), `src/py/vertebra/db/adapters/db2/config.py:29` (`DB2Config`), `src/py/vertebra/db/adapters/duckdb/config.py:195` (`DuckDBConfig`), `src/py/vertebra/db/adapters/mongodb/config.py:29` (`MongoDBConfig`), `src/py/vertebra/db/adapters/mssql/config.py:33` (`MSSQLConfig`), `src/py/vertebra/db/adapters/mysql/config.py:59` (`MySQLConfig`), `src/py/vertebra/db/adapters/mysql/config.py:696` (`_ParsedCloudSQLDSN`), `src/py/vertebra/db/adapters/oracle/config.py:116` (`OracleWallet`), `src/py/vertebra/db/adapters/postgres/config.py:46` (`PostgreSQLConfig`), `src/py/vertebra/db/adapters/postgres/options.py:352` (`_AuthOptions`), `src/py/vertebra/db/adapters/postgres/options.py:374` (`_PoolOptions`), `src/py/vertebra/db/adapters/redis/config.py:18` (`RedisConfig` — inherits `BaseRESPConfig`), `src/py/vertebra/db/adapters/spanner/change_stream.py:43` (`SpannerChangeStreamRecord`), `src/py/vertebra/db/adapters/spanner/config.py:30` (`SpannerConfig`), `src/py/vertebra/db/adapters/sqlite/config.py:18` (`SQLiteConfig`), `src/py/vertebra/db/adapters/sybase/config.py:23` (`SybaseConfig` — inherits `BaseDatabaseConfig`), `src/py/vertebra/db/adapters/valkey/config.py:20` (`ValkeyConfig` — inherits `BaseRESPConfig`).
   - `src/py/vertebra/db/adapters/postgres/types.py`: remove `gc=False` from `PostgresQueryResult` (line 69), `PgArray` (line 149), `PgComposite` (line 193), `PgJSON` (line 320), `PgParameter` (line 422), `PostgresPipelineOperation` (line 455), and `PostgresPipelineOutcome` (line 487) which hold `PostgresValue` / `Any` / `dict` / `tuple` of arbitrary values. Keep strictly primitive structs (`PostgresColumn`, `PgInterval`, `PgTemporal`, `PgBitString`, `PgVector`, `PostgresErrorInfo`, `PgUnchangedToast`, `PostgresReplicationIdentity`) `gc=False`.
2. **Adopt `is_struct` (`#345`)**:
   - `src/py/vertebra/db/adapters/oracle/core.py:524`: replace `isinstance(value, (dict, msgspec.Struct))` with `isinstance(value, dict) or is_struct(value)`.
3. **Update `test_capabilities.py`**:
   - Update lines 606–624 to assert `gc.is_tracked(first) is True`, `gc.is_tracked(populated) is True`, and add a cyclic-collection test (`event.metadata["self"] = event`; `weakref.ref(event)` becomes `None` after `gc.collect()`).

## Test Matrix

- `test_capabilities.py`:
  - `NotificationEvent` is GC-tracked (`gc.is_tracked(...) is True`) and collects cycles stored inside `event.metadata`.
  - `QueueExtraColumn` remains acyclic (`gc.is_tracked(...) is False`).
  - `BaseDatabaseConfig`, `PostgreSQLConfig`, `SQLiteConfig`, `ChangeEvent`, and `PostgresQueryResult` report `__struct_config__.gc is True`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/_resp.py src/py/vertebra/db/driver/capabilities.py src/py/vertebra/db/cdc.py src/py/vertebra/db/rls.py src/py/vertebra/db/adapters/oracle/core.py src/py/vertebra/db/adapters/postgres/types.py src/py/tests/unit/db/driver/test_capabilities.py
uv run --no-sync mypy src/py/vertebra/db/driver/capabilities.py src/py/vertebra/db/driver/_common.py src/py/vertebra/db/adapters/postgres/types.py
uv run --no-sync pytest src/py/tests/unit/db/driver/test_capabilities.py -q --tb=short
```

## Acceptance Criteria

- All 31 explicit cyclic-capable structs across `vertebra.db` (plus inherited `OracleConfig`) run with `gc=True` while strictly primitive DB structs keep `gc=False`.
- `NotificationEvent` cyclic references are collected by `gc.collect()` and `test_capabilities.py` passes.
- All ruff, mypy, and pytest checks exit `0`.
