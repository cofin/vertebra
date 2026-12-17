---
type: Task
id: "ch04:t07"
chapter_id: ch04-sqlalchemy-dialects
title: "Complete IBM Db2 reflection, Sync/Async dialects, and opt-in live test (#408 part 2)"
description: "Implement _DB2DialectMixin, SyncDB2Dialect, AsyncDB2Dialect, SYSCAT.* reflection, isolation levels, disconnect checks, and protocol/live tests in test_db2_dialect.py."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t06"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/db2.py:1-120"
  - "src/rs/vertebra-db2/src/errors.rs:138-250"
  - "src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py:1-80"
files:
  - src/py/vertebra/extensions/sqlalchemy/dialects/db2.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py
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
  - id: db2-errors
    resource: "repo:src/rs/vertebra-db2/src/errors.rs::classify_sqlstate"
    title: "IBM Db2 SQLSTATE and SQLCODE error classification"
tags:
  - sqlalchemy
  - db2
  - reflection
  - issue-408
completed_at: 2026-12-17T20:24:42Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement `_DB2DialectMixin`, `SyncDB2Dialect`, and `AsyncDB2Dialect` in `src/py/vertebra/extensions/sqlalchemy/dialects/db2.py` with `SYSCAT.*` reflection, server version lookup, isolation levels, and Db2 disconnect rules, plus protocol-fake and env-gated live tests in `test_db2_dialect.py` (`#408` part 2) [^sa-base] [^db2-errors].

Scope boundaries:
- Keep all Db2 reflection and dialect helpers local to `dialects/db2.py`.
- Leave `dialects/__init__.py` and `pyproject.toml` entry points to `ch04:t13` and `ch04:t16`.
- Link any live Db2 server verification with `Refs #408` behind `VERTEBRA_LIVE_DB2=1`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:28-165` — `_SyncDialectMixin`, `_AsyncDialectMixin`, `is_disconnect` [^sa-base]
- `src/py/vertebra/extensions/sqlalchemy/dialects/db2.py:1-120` — `DB2IdentifierPreparer`, compilers, `DB2ExecutionContext`
- `src/rs/vertebra-db2/src/errors.rs:138-250` — Db2 SQLSTATEs and SQLCODEs (`-30081`, `-30082`, `-1224`, `-1229`, `-952`, `-803`, `-911`) [^db2-errors]
- `src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py:1-80` — Db2 compilation test suite

## Symbol & Signature Contracts

1. **`_DB2DialectMixin`, `SyncDB2Dialect`, `AsyncDB2Dialect` (`dialects/db2.py`)**:
   - Subclass `DefaultDialect` (`SyncDB2Dialect(_DB2DialectMixin, _SyncDialectMixin, DefaultDialect)`, `AsyncDB2Dialect(_DB2DialectMixin, _AsyncDialectMixin, DefaultDialect)`).
   - Set `name = "db2"`, `driver = "vtb"` / `"vtb_async"`, `paramstyle = "qmark"`, `default_paramstyle = "qmark"`, `positional = True`, `supports_statement_cache = True`, `supports_sequences = True`, `sequences_optional = True`, `supports_identity_columns = True`, `supports_native_boolean = True`, `supports_native_decimal = True`, `insert_returning = True`, `update_returning = True`, `delete_returning = True`, `preparer = DB2IdentifierPreparer`, `statement_compiler = DB2Compiler`, `ddl_compiler = DB2DDLCompiler`, `type_compiler_cls = DB2TypeCompiler`, `execution_ctx_cls = DB2ExecutionContext`.
   - Define `ischema_names` (`SMALLINT`, `INTEGER`, `BIGINT`, `DECIMAL`, `REAL`, `DOUBLE`, `BOOLEAN`, `CHARACTER`, `VARCHAR`, `CLOB`, `GRAPHIC`, `VARGRAPHIC`, `DBCLOB`, `BLOB`, `DATE`, `TIME`, `TIMESTAMP`, `DECFLOAT`, `XML`).
   - Implement `SYSCAT.*` reflection: `_get_default_schema_name` (`CURRENT SCHEMA`), `get_schema_names` (`SYSCAT.SCHEMATA`), `get_table_names` (`SYSCAT.TABLES WHERE TYPE = 'T'`), `get_view_names` (`SYSCAT.TABLES WHERE TYPE = 'V'`), `get_view_definition` (`SYSCAT.VIEWS`), `has_table`, `get_columns` (`SYSCAT.COLUMNS`), `get_pk_constraint` (`SYSCAT.TABCONST` + `SYSCAT.KEYCOLUSE`), `get_foreign_keys` (`SYSCAT.REFERENCES` + `SYSCAT.KEYCOLUSE`), `get_indexes` (`SYSCAT.INDEXES` + `SYSCAT.INDEXCOLUSE`), `get_check_constraints` (`SYSCAT.CHECKS`), and `get_sequence_names` (`SYSCAT.SEQUENCES`).
   - Implement `_get_server_version_info` (via driver metadata or `SELECT SERVICE_LEVEL FROM TABLE(SYSPROC.ENV_GET_INST_INFO())`, falling back to `(11, 5, 0)` on protocol stubs without `SYSPROC`), `do_ping` (`SELECT 1 FROM SYSIBM.SYSDUMMY1`), `get_isolation_level_values` / `get_isolation_level` / `set_isolation_level` (`AUTOCOMMIT`, `READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE` -> `SET CURRENT ISOLATION = UR|CS|RS|RR`).
   - Configure `_disconnect_sqlstates = frozenset({"08001", "08003", "08004", "08006", "08007", "40003", "57017", "57019"})`, `_non_disconnect_sqlstates = frozenset({"23505", "40001", "57014"})`, `_disconnect_codes = frozenset({-30081, -1224, -1229})`, `_non_disconnect_codes = frozenset({-803, -911, -913, -952, -30082})`.

## Edge Cases & Error Semantics

- Uppercase identifier normalization: Db2 stores unquoted identifiers uppercase in `SYSCAT.*` while `DB2Config.enable_lowercase_column_names` defaults to `True`; normalize schema/table filter lookups cleanly via case-insensitive or uppercase matching.
- Negative SQLCODEs (`-30081`, `-1224`, `-1229`, `-952`, `-30082`, `-803`) must compare directly as signed integers in `_disconnect_codes` / `_non_disconnect_codes`; `-952` / SQLSTATE `57014` (statement cancel/timeout on an intact session) and `-30082` (security/auth failure) must return `False` from `is_disconnect` per `src/rs/vertebra-db2/src/errors.rs:140,143,150`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py`**:
  - Exercise sync and async `create_engine` / `create_async_engine` execution via protocol-fake Db2 drivers (`SELECT`, parameterized `INSERT`, `commit`/`rollback`, `do_ping`).
  - Exercise `SYSCAT.*` reflection (`get_schema_names`, `get_table_names`, `get_view_names`, `has_table`, `get_columns`, `get_pk_constraint`, `get_foreign_keys`, `get_indexes`), isolation level switching, `QueuePool` / `SyncBrokerPool` / `NullPool` selection, and positive (`-30081`, `-1224`, `-1229`, `08006`) vs negative (`-952`, `"57014"`, `-30082`, `-803`, `-911`) `is_disconnect` cases.
  - Add `@pytest.mark.skipif(os.environ.get("VERTEBRA_LIVE_DB2") != "1", ...)` live Db2 test (`Refs #408`).

## Verification

- `uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/dialects/db2.py src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py`
- `uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/dialects/db2.py src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py`
- `uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py -q --tb=short`

## Acceptance Criteria

- `SyncDB2Dialect` and `AsyncDB2Dialect` support sync/async DBAPI execution, `SYSCAT.*` reflection, isolation levels, broker pools, and disconnect detection.
- All unit tests pass offline, and the opt-in live test skips cleanly unless `VERTEBRA_LIVE_DB2=1`.

## Notes & Discoveries

- `ch04:t12` adds `"db2"` connect args and `"db2s"` alias to `db/dbapi/_sync.py`, and `ch04:t13`/`t16` register `db2.{vertebra,vtb,vertebra_async,vtb_async}`.
- `test_db2_dialect.py` uses a local `register_db2_dialects` fixture (`monkeypatch.setitem(registry.impls, ...)`) so `create_engine("db2+vtb://...")` and `create_async_engine("db2+vtb_async://...")` run cleanly before `ch04:t13`/`t16` land.
- `test_db2_live_server_roundtrip` (`VERTEBRA_LIVE_DB2=1`) was skipped offline because no live IBM Db2 server was running in this sandbox (`Refs #408`).
- Full repo `make lint` was not run because other parallel chapter tasks (`ch04:t02`, `ch04:t08`) are actively modifying sibling files in the shared worktree; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` passed on `db2.py` and `test_db2_dialect.py`.
