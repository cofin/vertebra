---
type: Task
id: "ch04:t01"
chapter_id: ch04-sqlalchemy-dialects
title: "Implement self-contained DuckDB SQLAlchemy dialect without duckdb-engine (#401)"
description: "Replace duckdb-engine and psycopg2 execution context inheritance in dialects/duckdb.py with self-contained PGDialect subclasses, DuckDB catalog reflection, and unguarded unit tests."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py:1-122"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165"
  - "src/rs/vertebra-duckdb/README.md:14-21"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:105-136"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:1196-1275"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:1617-1639"
  - "src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:2025-2150"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py
  - src/rs/vertebra-duckdb/README.md
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca1af8b78
sources:
  - id: sa-duckdb
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py::SyncDuckDBDialect"
    title: "DuckDB SQLAlchemy dialect module"
  - id: sa-base
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/_base.py::_CommonDialectMixin"
    title: "Shared SQLAlchemy dialect mixins"
  - id: duckdb-tests
    resource: "repo:src/py/tests/unit/extensions/sqlalchemy/test_dialects.py::test_duckdb_sqlalchemy21_real_execution"
    title: "DuckDB SQLAlchemy unit tests"
tags:
  - sqlalchemy
  - duckdb
  - issue-401
completed_at: 2026-12-17T20:15:31Z
blocked_reason: null
---

## Objective & Scope Boundary

Make `src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py` completely self-contained over SQLAlchemy 2.1 `PGDialect` and `vertebra.extensions.sqlalchemy.dialects._base`, eliminating the `duckdb-engine` and `psycopg2` dependency for issue `#401` [^sa-duckdb] [^sa-base].

Scope boundaries:
- Keep all DuckDB preparer, inspector, type map, reflection, and execution context code inside `src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py`.
- Do not modify `test_types.py` or `test_alembic.py` here (owned by `ch04:t14` and `ch04:t15`).
- Omit `from __future__ import annotations` and inline `#` comments; use PEP 585/604 types and Google docstrings.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py:1-122` — existing `DuckDBExecutionContext`, `_DuckDBDialectMixin`, `SyncDuckDBDialect`, `AsyncDuckDBDialect` [^sa-duckdb]
- `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165` — `_CommonDialectMixin`, `_SyncDialectMixin`, `_AsyncDialectMixin` [^sa-base]
- `src/rs/vertebra-duckdb/README.md:14-21` — stale `duckdb-engine` feature line
- `src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:105-136`, `1196-1275`, `1617-1639`, `2025-2150` — `_HAS_DUCKDB_ENGINE` guards, `test_sqlalchemy_vtb_dialect_nullpool_selection`, and DuckDB dialect tests [^duckdb-tests]

## Symbol & Signature Contracts

1. **No third-party base import (`src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py`)**:
   - Remove `ensure_module("duckdb_engine", ...)` and `PGExecutionContext_psycopg2`.
   - Subclass `sqlalchemy.dialects.postgresql.base.PGExecutionContext` in `DuckDBExecutionContext` (keeping `_log_notices` guard if notices exist).
   - Define `DuckDBIdentifierPreparer(PGIdentifierPreparer)` supporting DuckDB reserved keywords and `database.schema` splitting in `_separate` / `format_schema` / `quote_schema`.
   - Define `DuckDBInspector(PGInspector)` raising `NotImplementedError` from `get_check_constraints` when unsupported by DuckDB catalog tables.
2. **Self-contained `_DuckDBDialectMixin` (`PGDialect` subclassing)**:
   - Inherit `SyncDuckDBDialect(_DuckDBDialectMixin, _SyncDialectMixin, PGDialect)` and `AsyncDuckDBDialect(_DuckDBDialectMixin, _AsyncDialectMixin, PGDialect)` with `name = "duckdb"`, `driver = "vtb"` / `"vtb_async"`, `default_paramstyle = "qmark"`, `paramstyle = "qmark"`, `positional = True`, `supports_statement_cache = True`, `supports_sane_rowcount = False`, `supports_sane_multi_rowcount = False`, `supports_server_side_cursors = False`, `div_is_floordiv = False`, `preparer = DuckDBIdentifierPreparer`, `inspector = DuckDBInspector`, `execution_ctx_cls = DuckDBExecutionContext`.
   - Extend `ischema_names` from `PGDialect.ischema_names` with DuckDB types (`hugeint`, `uhugeint`, `tinyint`, `utinyint`, `usmallint`, `uinteger`, `ubigint`, `int8`, `int4`, `int2`, `float4`, `float8`, `varint`, `timetz`, `timestamptz`, `timestamp_s`, `timestamp_ms`, `timestamp_ns`, `enum`, `bool`, `varchar`, `json`, `jsonb`).
   - Implement DuckDB catalog reflection using `duckdb_schemas()`, `duckdb_tables()`, `duckdb_views()`, `duckdb_columns()`, `duckdb_indexes()`, and `duckdb_constraints()` (`get_schema_names`, `get_table_names`, `get_view_names`, `has_table`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, `get_indexes`, `get_table_oid`, `initialize`) so `MetaData.reflect()` and `inspect(engine)` work cleanly over `duckdb+vtb:///:memory:`.
   - Preserve `json_serializer` / `json_deserializer` constructor handling, `create_connect_args` unescaped `/:memory:`, `do_begin`, `do_rollback`, `do_ping`, `_get_server_version_info` -> `(8, 0)`, and `_check_connection_closed = True`.
3. **Documentation cleanup (`src/rs/vertebra-duckdb/README.md`)**:
   - Update line 19 to state that `duckdb+vtb://` and `duckdb+vtb_async://` SQLAlchemy dialects are built in with no external dialect package required.

## Edge Cases & Error Semantics

- `:memory:` URL preservation: `create_connect_args` must still unescape `/%3Amemory%3A` back to `/:memory:` while stripping `shm_broker` query params.
- DuckDB `AUTOCOMMIT` / `do_begin`: `do_begin` stays a no-op so `SyncDBAPIConnection` / `AsyncDBAPIConnection` starts the native transaction lazily on first statement execution without calling `.begin()` directly on async adapters.
- Parameter binding: because `PGDialect` defaults `positional = False` / `pyformat`, `_DuckDBDialectMixin` must explicitly keep `paramstyle = "qmark"`, `default_paramstyle = "qmark"`, and `positional = True` so SQLAlchemy compiles `?` placeholders for `vertebra._duckdb`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_dialects.py`**:
  - Remove `_HAS_DUCKDB_ENGINE` skip marks, the `_HAS_DUCKDB_ENGINE` branches in `test_sqlalchemy_vtb_dialect_nullpool_selection` (`src/py/tests/unit/extensions/sqlalchemy/test_dialects.py:1630-1635`), and `duckdb_engine` monkeypatches; import `SyncDuckDBDialect` and `AsyncDuckDBDialect` unconditionally (leaving only `len(ALL_DIALECT_SCHEMES) == 48` and new-engine parametrization to `ch04:t15`).
  - Update `test_duckdb_sqlalchemy21_real_execution` to test sync/async DDL, DML, `json_serializer`/`json_deserializer`, `inspect(sync_engine)` table/column/index/PK reflection on `duckdb+vtb:///:memory:`, and `do_ping`.
  - Replace `test_duckdb_missing_dependency_error_when_uninstalled` with an isolation test proving `duckdb+vtb:///:memory:` succeeds with `sys.modules["duckdb_engine"] = None`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/duckdb.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_dialects.py -k duckdb -q --tb=short`

## Acceptance Criteria

- `duckdb.py` imports nothing from `duckdb_engine` or `psycopg2` and works with `sys.modules["duckdb_engine"] = None`.
- Sync and async DuckDB engines execute DDL, DML, reflection (`get_table_names`, `get_columns`, `get_pk_constraint`, `get_indexes`), and disconnect checks cleanly on `vertebra._duckdb`.
- `ruff`, `mypy`, and all DuckDB tests in `test_dialects.py` pass without skips.

## Notes & Discoveries

- `len(ALL_DIALECT_SCHEMES)` assertion (`36` -> `48`) in `test_dialects.py` is updated in `ch04:t15` after `t13` registers the new dialects.
- `PGDialect.get_multi_*` queries `pg_catalog` directly, so `_DuckDBDialectMixin` delegates `get_multi_*` to `DefaultDialect.get_multi_*` and overrides `initialize` to call `DefaultDialect.initialize` without executing PostgreSQL-only `SHOW standard_conforming_strings` or `SHOW transaction isolation level`.
- `duckdb_indexes().expressions` emits DuckDB bracketed expression strings (such as `[a, b]` or `['"name"']`) rather than JSON arrays; `_parse_index_expressions` parses top-level comma items and unwraps outer quotes.
- Repo-wide `make lint-py` hit unrelated WIP mypy errors in `src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py` from parallel chapter tasks; scoped `ruff check`, `ruff format --check`, `mypy`, `pyright`, and DuckDB `pytest` suites on `ch04:t01` files all passed with zero errors.
