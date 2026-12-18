---
type: Task
id: "ch04:t08"
chapter_id: ch04-sqlalchemy-dialects
title: "Implement SAP ASE / Sybase preparer, type/SQL/DDL compilers, and execution context (#410 part 1)"
description: "Create dialects/sybase.py with SybaseIdentifierPreparer, SybaseTypeCompiler, SybaseCompiler, SybaseDDLCompiler, and SybaseExecutionContext plus compilation unit tests in test_sybase_dialect.py."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:20-55"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py:69-95"
  - "src/py/vertebra/db/adapters/sybase/config.py:21-75"
  - "src/rs/vertebra-sybase/src/params.rs:191-215"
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
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/_base.py::SyncExecutionContext"
    title: "Shared SQLAlchemy dialect execution context base"
  - id: sybase-config
    resource: "repo:src/py/vertebra/db/adapters/sybase/config.py::SybaseConfig"
    title: "SAP ASE / Sybase configuration"
  - id: sybase-params
    resource: "repo:src/rs/vertebra-sybase/src/params.rs::rewrite_sybase_placeholders"
    title: "Sybase TDS 5.0 ? placeholder contract"
tags:
  - sqlalchemy
  - sybase
  - compiler
  - issue-410
completed_at: 2026-12-17T20:25:36Z
blocked_reason: null
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py` with the SAP ASE / Sybase (TDS 5.0) identifier preparer, type compiler, SQL compiler, DDL compiler, and execution context (`#410` part 1), paired with unit tests in `src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py`.

Scope boundaries:
- Keep all Sybase preparer, type, SQL/DDL compiler, and execution context logic local to `dialects/sybase.py` (no cross-adapter shared helper modules).
- Leave ASE catalog reflection, `SyncSybaseDialect`/`AsyncSybaseDialect` registration, and DB-API connect_args wiring to `ch04:t09`, `ch04:t12`, and `ch04:t13`.
- Omit `from __future__ import annotations` and inline `#` comments.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:20-55` — execution context and `create_connect_args` [^sa-base]
- `src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py:69-95` — reference TDS execution context structure
- `src/py/vertebra/db/adapters/sybase/config.py:21-75` — `SybaseConfig` fields and TDS 5.0 options [^sybase-config]
- `src/rs/vertebra-sybase/src/params.rs:191-215` — Sybase `?` placeholder rules [^sybase-params]

## Symbol & Signature Contracts

1. **`SybaseIdentifierPreparer(IdentifierPreparer)`**:
   - Standard SQL `"` (with ASE `SET QUOTED_IDENTIFIER ON`) or `[` / `]` quoting, ASE reserved words (`COMPUTE`, `HOLDLOCK`, `IDENTITY`, `NOHOLDLOCK`, `OFFSETS`, `PRINT`, `RAISERROR`, `READTEXT`, `ROWCOUNT`, `TEXTSIZE`, `TRUNCATE`, `WRITETEXT`), and `max_identifier_length = 255`.
2. **`SybaseTypeCompiler(GenericTypeCompiler)`**:
   - Compile SQLAlchemy types to SAP ASE: `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `NUMERIC(p, s)` / `DECIMAL(p, s)`, `REAL`, `FLOAT`, `DOUBLE PRECISION`, `BIT`, `VARCHAR(n)` / `TEXT` (`String`, `Text`), `NVARCHAR(n)` / `UNITEXT` (`Unicode`, `UnicodeText`), `VARBINARY(n)` / `IMAGE` (`LargeBinary`), `DATE`, `TIME`, `DATETIME`, `BIGDATETIME`, `MONEY`, and `TEXT` for `JSON`.
3. **`SybaseCompiler(SQLCompiler)`**:
   - Positional `qmark` (`?`) binds matching `TDS_DYNAMIC`.
   - Render `SELECT TOP <n>` in `get_select_precolumns` (and raise `exc.CompileError` cleanly if unsupported `OFFSET` is supplied without `TOP` emulation), `+` for string concatenation (`visit_concat_op_binary`), `GETDATE()` for `visit_now_func`, `CHAR_LENGTH` / `DATALENGTH`, and `CAST(... AS ...)`.
4. **`SybaseDDLCompiler(DDLCompiler)`**:
   - Render ASE `IDENTITY` columns (`<type> IDENTITY NOT NULL`), `DROP INDEX <table>.<index>` (`visit_drop_index`), `CREATE INDEX`, and `ALTER TABLE ... MODIFY` / `ADD`.
5. **`SybaseExecutionContext(DefaultExecutionContext)`**:
   - Fetch `SELECT @@identity` in `post_exec` when `isinsert` and `postfetch_lastrowid` are active and no explicit PK value was supplied.

## Edge Cases & Error Semantics

- SAP ASE `BIT` columns cannot be `NULL` in standard ASE tables (`DEFAULT 0 NOT NULL` or `TINYINT` fallback when nullable `Boolean` is requested in `get_column_specification` / `visit_BOOLEAN`).
- `SybaseCompiler` must fail loudly with `exc.CompileError` on non-zero `OFFSET` clauses because SAP ASE does not support `OFFSET ... ROWS`.
- `SybaseDDLCompiler.visit_drop_index` must qualify the table name (`DROP INDEX table.index`), as required by SAP ASE DDL syntax.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py`**:
  - Test `SybaseIdentifierPreparer`, `SybaseTypeCompiler` (`INT`, `BIGINT`, `BIT`, `TEXT`, `UNITEXT`, `IMAGE`, `BIGDATETIME`, `MONEY`), `SybaseCompiler` (`TOP N`, `OFFSET` `CompileError`, `+` concat, `GETDATE()`, `?` binds), `SybaseDDLCompiler` (`IDENTITY`, `DROP INDEX tbl.idx`), and `SybaseExecutionContext` `@@identity` fetch.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/sybase.py src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py -q --tb=short`

## Acceptance Criteria

- `sybase.py` compiles SAP ASE SQL, DDL, `TOP`, `IDENTITY`, `DROP INDEX table.index`, and `?` positional binds cleanly.
- `ruff`, `mypy`, and `test_sybase_dialect.py` pass.

## Notes & Discoveries

- `ch04:t09` completes `_SybaseDialectMixin`, ASE catalog reflection, `SyncSybaseDialect`, `AsyncSybaseDialect`, and protocol/live tests in `test_sybase_dialect.py`.
