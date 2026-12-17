---
type: Task
id: "ch04:t09"
chapter_id: ch04-sqlalchemy-dialects
title: "Complete SAP ASE / Sybase reflection, Sync/Async dialects, and opt-in live test (#410 part 2)"
description: "Implement _SybaseDialectMixin, SyncSybaseDialect, AsyncSybaseDialect, ASE catalog reflection, isolation levels, TDS disconnect checks, and protocol/live tests in test_sybase_dialect.py."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t08"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py:1-120"
  - "src/rs/vertebra-sybase/src/exec.rs:185-210"
  - "src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py:1-80"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py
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
  - id: sybase-exec
    resource: "repo:src/rs/vertebra-sybase/src/exec.rs::push_eed"
    title: "Sybase EED SQLSTATE and error propagation"
tags:
  - sqlalchemy
  - sybase
  - reflection
  - issue-410
completed_at: 2026-12-17T20:32:27Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement `_SybaseDialectMixin`, `SyncSybaseDialect`, and `AsyncSybaseDialect` in `src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py` with SAP ASE catalog reflection, version detection, isolation levels, and TDS disconnect classification, plus protocol-fake and env-gated live tests in `test_sybase_dialect.py` (`#410` part 2) [^sa-base] [^sybase-exec].

Scope boundaries:
- Keep all Sybase helpers local to `dialects/sybase.py`.
- Leave `dialects/__init__.py` and `pyproject.toml` entry points to `ch04:t13` and `ch04:t16`.
- Link any live Sybase ASE verification via `Refs #410` behind `VERTEBRA_LIVE_SYBASE=1`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165` — `_SyncDialectMixin`, `_AsyncDialectMixin`, `is_disconnect` [^sa-base]
- `src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py:1-120` — preparer, compilers, `SybaseExecutionContext`
- `src/rs/vertebra-sybase/src/exec.rs:185-210` — Sybase EED error SQLSTATE handling [^sybase-exec]
- `src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py:1-80` — compilation unit tests

## Symbol & Signature Contracts

1. **`_SybaseDialectMixin`, `SyncSybaseDialect`, `AsyncSybaseDialect` (`dialects/sybase.py`)**:
   - Subclass `DefaultDialect` (`SyncSybaseDialect(_SybaseDialectMixin, _SyncDialectMixin, DefaultDialect)`, `AsyncSybaseDialect(_SybaseDialectMixin, _AsyncDialectMixin, DefaultDialect)`).
   - Set `name = "sybase"`, `driver = "vtb"` / `"vtb_async"`, `paramstyle = "qmark"`, `default_paramstyle = "qmark"`, `positional = True`, `supports_statement_cache = True`, `supports_sequences = False`, `supports_identity_columns = True`, `postfetch_lastrowid = True`, `insert_returning = False`, `update_returning = False`, `delete_returning = False`, `supports_native_boolean = False`, `supports_native_decimal = True`, `preparer = SybaseIdentifierPreparer`, `statement_compiler = SybaseCompiler`, `ddl_compiler = SybaseDDLCompiler`, `type_compiler_cls = SybaseTypeCompiler`, `execution_ctx_cls = SybaseExecutionContext`.
   - Define `ischema_names` (`tinyint`, `smallint`, `int`, `integer`, `bigint`, `numeric`, `decimal`, `real`, `float`, `double precision`, `bit`, `char`, `varchar`, `nchar`, `nvarchar`, `unichar`, `univarchar`, `text`, `unitext`, `binary`, `varbinary`, `image`, `date`, `time`, `datetime`, `smalldatetime`, `bigdatetime`, `money`, `smallmoney`).
   - Implement ASE system catalog reflection (`_get_default_schema_name` -> `"dbo"`, `get_schema_names` via `sysusers`, `get_table_names` / `get_view_names` / `has_table` via `sysobjects`, `get_view_definition` via `syscomments`, `get_columns` via `syscolumns` + `systypes`, `get_pk_constraint` and `get_indexes` via `sysindexes` + `index_col`, `get_foreign_keys` via `sysreferences`).
   - Implement `_get_server_version_info` (via driver metadata or `SELECT @@version` parsing `Adaptive Server Enterprise/(\d+)\.(\d+)...`, defaulting gracefully to `(16, 0, 0)` on stubs), `do_ping` (`SELECT 1`), isolation levels (`AUTOCOMMIT`, `READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE` -> `SET TRANSACTION ISOLATION LEVEL 0..3`), and TDS disconnect rules (`08*`, `JZ0C0`, `JZ006`, codes `1608`, `2754`, `10054`).

## Edge Cases & Error Semantics

- `SybaseExecutionContext` and `_SybaseDialectMixin` must guard `server_version_info` parsing so non-ASE banner strings or driver stubs never raise `ValueError`.
- Isolation-level queries (`SELECT @@isolation`) return integer `0..3` in SAP ASE; map `0 -> READ UNCOMMITTED`, `1 -> READ COMMITTED`, `2 -> REPEATABLE READ`, `3 -> SERIALIZABLE`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py`**:
  - Exercise sync and async `create_engine` / `create_async_engine` over protocol-fake Sybase drivers (`SELECT`, `INSERT` + `@@identity`, `commit`/`rollback`, `do_ping`).
  - Exercise ASE catalog reflection (`get_schema_names`, `get_table_names`, `get_view_names`, `has_table`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, `get_indexes`), isolation levels (`0..3` + `AUTOCOMMIT`), broker pool selection, and `is_disconnect`.
  - Add `@pytest.mark.skipif(os.environ.get("VERTEBRA_LIVE_SYBASE") != "1", ...)` live Sybase test (`Refs #410`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py -q --tb=short`

## Acceptance Criteria

- `SyncSybaseDialect` and `AsyncSybaseDialect` support sync/async DBAPI execution, ASE catalog reflection, isolation levels, broker pools, and disconnect checks.
- All unit tests pass offline, and the opt-in live test skips cleanly unless `VERTEBRA_LIVE_SYBASE=1`.

## Notes & Discoveries

- `ch04:t12` adds `"sybase"` connect args and `"sybases"` alias to `db/dbapi/_sync.py`, and `ch04:t13`/`t16` register `sybase.{vertebra,vtb,vertebra_async,vtb_async}`.
- `test_sybase_live_server_roundtrip` (`VERTEBRA_LIVE_SYBASE=1`) is skipped in offline runs; all 101 offline unit and protocol-fake tests pass (`ruff`, `mypy`, `pyright` clean).
- Temporary `registry.impls` registration fixture in `test_sybase_dialect.py` exercises `create_engine`/`create_async_engine` before `ch04:t13`/`ch04:t16` wire package entry points.
