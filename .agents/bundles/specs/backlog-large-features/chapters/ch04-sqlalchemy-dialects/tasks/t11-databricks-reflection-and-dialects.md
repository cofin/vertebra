---
type: Task
id: "ch04:t11"
chapter_id: ch04-sqlalchemy-dialects
title: "Complete Databricks reflection, Sync/Async dialects, and opt-in live test (#412 part 2)"
description: "Implement _DatabricksDialectMixin, SyncDatabricksDialect, AsyncDatabricksDialect, Unity Catalog INFORMATION_SCHEMA reflection, NullPool default, disconnect rules, and protocol/live tests."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t10"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/databricks.py:1-120"
  - "src/rs/vertebra-databricks/src/errors.rs:150-260"
  - "src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py:1-80"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/databricks.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: sa-base
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/_base.py::_CommonDialectMixin"
    title: "Shared SQLAlchemy dialect mixins and disconnect checks"
  - id: dbx-errors
    resource: "repo:src/rs/vertebra-databricks/src/errors.rs::classify_sqlstate"
    title: "Databricks SQLSTATE and transport error classification"
tags:
  - sqlalchemy
  - databricks
  - reflection
  - issue-412
completed_at: 2026-12-17T20:40:21Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement `_DatabricksDialectMixin`, `SyncDatabricksDialect`, and `AsyncDatabricksDialect` in `src/py/vertebra/extensions/sqlalchemy/dialects/databricks.py` with Unity Catalog `INFORMATION_SCHEMA` reflection, version resolution, `NullPool` default, and Databricks disconnect classification, plus protocol-fake and env-gated live tests in `test_databricks_dialect.py` (`#412` part 2) [^sa-base] [^dbx-errors].

Scope boundaries:
- Keep all Databricks helpers local to `dialects/databricks.py`.
- Leave `dialects/__init__.py` and `pyproject.toml` entry points to `ch04:t13` and `ch04:t16`.
- Link any live Databricks warehouse verification via `Refs #412` behind `VERTEBRA_LIVE_DATABRICKS=1`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165` — `_SyncDialectMixin`, `_AsyncDialectMixin`, `_resolve_broker_pool_class` [^sa-base]
- `src/py/vertebra/extensions/sqlalchemy/dialects/databricks.py:1-120` — preparer, compilers, `DatabricksExecutionContext`
- `src/rs/vertebra-databricks/src/errors.rs:150-260` — Databricks SQLSTATEs and timeout/transport errors [^dbx-errors]
- `src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py:1-80` — compilation unit tests

## Symbol & Signature Contracts

1. **`_DatabricksDialectMixin`, `SyncDatabricksDialect`, `AsyncDatabricksDialect` (`dialects/databricks.py`)**:
   - Subclass `DefaultDialect` (`SyncDatabricksDialect(_DatabricksDialectMixin, _SyncDialectMixin, DefaultDialect)`, `AsyncDatabricksDialect(_DatabricksDialectMixin, _AsyncDialectMixin, DefaultDialect)`).
   - Set `name = "databricks"`, `driver = "vtb"` / `"vtb_async"`, `paramstyle = "named"`, `default_paramstyle = "named"`, `positional = False`, `supports_statement_cache = True`, `supports_alter = True`, `supports_comments = True`, `supports_sequences = False`, `supports_identity_columns = True`, `supports_native_boolean = True`, `supports_native_decimal = True`, `supports_multivalues_insert = True`, `postfetch_lastrowid = False`, `insert_returning = False`, `update_returning = False`, `delete_returning = False`, `_use_null_pool_when_unbrokered = True`, `preparer = DatabricksIdentifierPreparer`, `statement_compiler = DatabricksCompiler`, `ddl_compiler = DatabricksDDLCompiler`, `type_compiler_cls = DatabricksTypeCompiler`, `execution_ctx_cls = DatabricksExecutionContext`.
   - Define `ischema_names` (`BOOLEAN`, `TINYINT`, `BYTE`, `SMALLINT`, `SHORT`, `INT`, `INTEGER`, `BIGINT`, `LONG`, `FLOAT`, `REAL`, `DOUBLE`, `DECIMAL`, `STRING`, `BINARY`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `VARIANT`, `VOID`).
   - Implement Unity Catalog `INFORMATION_SCHEMA` reflection (`_get_default_schema_name` via `SELECT current_schema()`, `get_schema_names`, `get_table_names`, `get_view_names`, `get_view_definition`, `has_table`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, `get_indexes` returning `[]`, `get_table_comment`), `_get_server_version_info` (`SELECT current_version().dbr_version` with safe `None` fallback), `do_ping` (`SELECT 1`), and disconnect checks (`08*` SQLSTATEs and HTTP 502/503/504 / Thrift transport closed phrases).

## Edge Cases & Error Semantics

- Three-part `catalog.schema` reflection: when `schema` contains `"."` (for example `"main.analytics"`), query `\`main\`.INFORMATION_SCHEMA.*` scoped to `table_schema = 'analytics'`; otherwise query active `INFORMATION_SCHEMA.*`.
- Default pooling uses `NullPool` when unbrokered (`_use_null_pool_when_unbrokered = True`) and `SyncBrokerPool`/`AsyncBrokerPool` when `?broker=true` is set, matching BigQuery and Spanner HTTP/RPC clients.
- `DatabricksConfig` supports stateless REST (`autocommit=True`) and Thrift session transactions (added in `backlog-fixes` `ch05:t06`/`t07`); `do_rollback` delegates cleanly to `dbapi_connection.rollback()`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py`**:
  - Exercise sync and async `create_engine` / `create_async_engine` over protocol-fake Databricks drivers (`SELECT`, `:name` binds, `INSERT`, `do_ping`).
  - Exercise Unity Catalog `INFORMATION_SCHEMA` reflection (2-part and 3-part `catalog.schema`), `NullPool` vs `?broker=true` pool selection, and `is_disconnect` classification.
  - Add `@pytest.mark.skipif(os.environ.get("VERTEBRA_LIVE_DATABRICKS") != "1", ...)` live Databricks SQL test (`Refs #412`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/databricks.py src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/databricks.py src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py -q --tb=short`

## Acceptance Criteria

- `SyncDatabricksDialect` and `AsyncDatabricksDialect` support sync/async DBAPI execution, Unity Catalog reflection, `NullPool`/broker pooling, and disconnect checks.
- All unit tests pass offline, and the opt-in live test skips cleanly unless `VERTEBRA_LIVE_DATABRICKS=1`.

## Notes & Discoveries

- `ch04:t13` and `ch04:t16` register `databricks.{vertebra,vtb,vertebra_async,vtb_async}` in `dialects/__init__.py` and `pyproject.toml`.
- Live Databricks SQL Warehouse execution and Unity Catalog reflection (`test_databricks_live_warehouse_roundtrip`, `Refs #412`) are gated behind `VERTEBRA_LIVE_DATABRICKS=1` and skipped offline; all 112 unit/protocol-fake tests passed.
- Workspace-wide `make lint` was not run because sibling chapter tasks (`ch04:t04`, `ch04:t12`) are concurrently in progress; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` passed on `dialects/databricks.py` and `test_databricks_dialect.py`.
