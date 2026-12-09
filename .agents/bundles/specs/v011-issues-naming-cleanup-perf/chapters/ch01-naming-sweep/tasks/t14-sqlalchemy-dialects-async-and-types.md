---
type: Task
id: "ch01-naming-sweep:t14"
chapter_id: ch01-naming-sweep
title: "Rename SQLAlchemy execution contexts, async adapters, DBAPI, and StructuredJSON"
description: "Rename MSExecutionContext_vtb, OracleExecutionContext_vtb, AsyncAdapt_vertebra_*, SQLAlchemyAsyncDBAPI, and MsgspecJSON across vertebra.extensions.sqlalchemy, Alembic hooks, and SQLAlchemy tests."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: characterization
depends_on:
  - "ch01-naming-sweep:t13"
read_set:
  - "src/py/vertebra/extensions/sqlalchemy/__init__.py:1-160"
  - "src/py/vertebra/extensions/sqlalchemy/async_adapter.py:55-185"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py:1-85"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py:1-115"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py:248-265"
  - "src/py/vertebra/extensions/sqlalchemy/dialects/_base.py:1-55"
  - "src/py/vertebra/extensions/sqlalchemy/types.py:1-60"
  - "src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py:90-120"
  - "src/py/vertebra/extensions/sqlalchemy/pool.py:25-90"
files:
  - src/py/vertebra/extensions/sqlalchemy/__init__.py
  - src/py/vertebra/extensions/sqlalchemy/async_adapter.py
  - src/py/vertebra/extensions/sqlalchemy/pool.py
  - src/py/vertebra/extensions/sqlalchemy/types.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/__init__.py
  - src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_alembic.py
  - src/py/tests/unit/extensions/sqlalchemy/test_async_adapter.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_pool.py
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
  - src/py/tests/unit/db/driver/test_contracts.py
estimated_loc: 175
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-sa-async
    resource: src/py/vertebra/extensions/sqlalchemy/async_adapter.py
    title: "SQLAlchemy async DBAPI adapter classes"
  - id: src-sa-oracle
    resource: src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py
    title: "SQLAlchemy Oracle dialect and execution context"
  - id: src-sa-alembic
    resource: src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py
    title: "Alembic autogenerate rendering hooks"
tags:
  - naming
  - python
  - sqlalchemy
  - alembic
---

# Task t14 — Rename SQLAlchemy execution contexts, async adapters, DBAPI, and StructuredJSON

## Objective & Scope Boundary

Execute all clean-break renames across `src/py/vertebra/extensions/sqlalchemy/` [^src-sa-async] [^src-sa-oracle] [^src-sa-alembic], update `SQLAlchemyAsyncDBAPI` -> `AsyncSQLAlchemyDBAPI` in `pool.py`, and update all SQLAlchemy and driver-contract tests (including `SyncBrokerTransport`/`AsyncBrokerTransport` references from `t13`) with zero aliases. Top-level broker transport imports in `pool.py` were already updated atomically by `t13`; leave `_BaseSHMSessionBroker` in `pool.py` for `t17`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/__init__.py:1-160` — lazy export map and `__all__`.
- `src/py/vertebra/extensions/sqlalchemy/async_adapter.py:55-185` — `AsyncAdapt_vertebra_cursor`, `AsyncAdapt_vertebra_ss_cursor`, `AsyncAdapt_vertebra_connection`, `SQLAlchemyAsyncDBAPI`.
- `src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py:1-85` — `MSExecutionContext_vtb` and `execution_ctx_cls`.
- `src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py:1-115,248-265` — upstream `OracleExecutionContext` import, `OracleExecutionContext_vtb`, `MsgspecJSON`, and `execution_ctx_cls`.
- `src/py/vertebra/extensions/sqlalchemy/types.py:1-60` and `alembic/hooks.py:90-120` — `MsgspecJSON` class and Alembic autogenerate import/render strings.
- `src/py/vertebra/extensions/sqlalchemy/pool.py:25-90` — `SQLAlchemyAsyncDBAPI` import and constructor call.

## Contracts & Edge Cases

- Rename all 7 SQLAlchemy extension classes with zero aliases:
  - `MSExecutionContext_vtb` -> `MSSQLExecutionContext`
  - `OracleExecutionContext_vtb` -> `OracleExecutionContext`
  - `AsyncAdapt_vertebra_cursor` -> `SQLAlchemyAsyncCursor`
  - `AsyncAdapt_vertebra_ss_cursor` -> `SQLAlchemyAsyncStreamingCursor`
  - `AsyncAdapt_vertebra_connection` -> `SQLAlchemyAsyncConnection`
  - `SQLAlchemyAsyncDBAPI` -> `AsyncSQLAlchemyDBAPI`
  - `MsgspecJSON` -> `StructuredJSON`
- Shadowing fix in `src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py:11`: alias the upstream SQLAlchemy import as `from sqlalchemy.dialects.oracle.base import OracleExecutionContext as _BaseOracleExecutionContext` so `class OracleExecutionContext(_BaseOracleExecutionContext):` does not shadow its own base class.
- Alembic codegen strings in `src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py:103-104`: update to `imports.add("from vertebra.extensions.sqlalchemy import StructuredJSON")` and `return "StructuredJSON()"`, and update `test_alembic.py` assertions to match.
- Update `SQLAlchemyAsyncDBAPI` -> `AsyncSQLAlchemyDBAPI` in `pool.py` (lines `33`, `82`) and update `SyncSHMBrokerTransport`/`AsyncSHMBrokerTransport` -> `SyncBrokerTransport`/`AsyncBrokerTransport` in SQLAlchemy test files (`test_pool.py`, `test_dialects.py`, `test_gcp_dialects.py`).

## Test Matrix

- All SQLAlchemy unit tests (`test_alembic.py`, `test_async_adapter.py`, `test_dialects.py`, `test_gcp_dialects.py`, `test_pool.py`, `test_types.py`) and `db/driver/test_contracts.py`.
- Ruff check across `src/py/vertebra/extensions/sqlalchemy/`.

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/ src/py/tests/unit/db/driver/test_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy/
```

## Acceptance Criteria

- Zero occurrences of `MSExecutionContext_vtb`, `OracleExecutionContext_vtb`, `AsyncAdapt_vertebra_*`, `SQLAlchemyAsyncDBAPI`, or `MsgspecJSON` remain in `extensions/sqlalchemy/` or owned tests.
- Alembic autogenerate renders `StructuredJSON()` with `from vertebra.extensions.sqlalchemy import StructuredJSON`.
- All verification commands exit `0`.

## Notes & Discoveries

- Repo-wide `make lint` was skipped because the shared workspace holds uncommitted edits from concurrent/prior `ch01-naming-sweep` tasks and `make lint` runs auto-fixers across all Python, Rust, and TypeScript files; scoped `ruff check`, `ruff format --check`, `mypy`, and `pyright` all exited `0` across every modified SQLAlchemy and driver-contract path.
- Running `uv run --no-sync` inside the sandbox required `UV_CACHE_DIR=/tmp/uv-cache` because `~/.cache/uv` is read-only.
- `.agents/bundles/knowledge/domains/extensions/sqlalchemy-limitations.md` still references `AsyncAdapt_vertebra_connection`, `OracleExecutionContext_vtb`, and `MSExecutionContext_vtb`; left untouched to avoid editing knowledge files outside declared `files:` during parallel chapter execution (update during docs/knowledge sweep or spec closeout).

[^src-sa-async]: `src/py/vertebra/extensions/sqlalchemy/async_adapter.py` — SQLAlchemy async DBAPI adapter classes.
[^src-sa-oracle]: `src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py` — SQLAlchemy Oracle dialect and execution context.
[^src-sa-alembic]: `src/py/vertebra/extensions/sqlalchemy/alembic/hooks.py` — Alembic autogenerate rendering hooks.
