---
type: Task
id: "ch03:t03"
chapter_id: ch03-data
title: "Merge _base, _sync, and _async into driver.py for eight zero-collision adapters"
description: "Merge _base.py, _sync.py, and _async.py into driver.py for bigquery, databricks, mongodb, mssql, mysql, oracle, sqlite, and sybase, preserving extra barrel exports and updating adapter __init__.py maps."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t02"
read_set:
  - "src/py/vertebra/db/adapters/mysql/driver.py:1-12"
  - "src/py/vertebra/db/adapters/oracle/driver.py:1-30"
  - "src/py/vertebra/db/adapters/sqlite/__init__.py:1-44"
  - "src/py/vertebra/db/adapters/sqlite/_async.py:1-20"
  - "src/py/vertebra/db/adapters/mongodb/__init__.py:1-45"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
  - src/py/vertebra/db/adapters/bigquery/driver.py
  - src/py/vertebra/db/adapters/databricks/driver.py
  - src/py/vertebra/db/adapters/mongodb/driver.py
  - src/py/vertebra/db/adapters/mssql/driver.py
  - src/py/vertebra/db/adapters/mysql/driver.py
  - src/py/vertebra/db/adapters/oracle/driver.py
  - src/py/vertebra/db/adapters/sqlite/driver.py
  - src/py/vertebra/db/adapters/sybase/driver.py
tests: []
estimated_loc: 180
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 430941d5
sources:
  - id: ch03-spec
    resource: "repo:.agents/bundles/specs/python-module-layout/chapters/ch03-data/spec.md"
    title: "Chapter 03 specification"
tags:
  - db-adapters
  - python-layout
completed_at: 2026-12-15T04:33:45Z
blocked_reason: null
---

# `ch03:t03` — Merge `_base`, `_sync`, and `_async` into `driver.py` for eight zero-collision adapters

## Objective & Scope Boundary

Add `ch03:t03` move-map entries mapping `vertebra.db.adapters.<engine>.{_base,_sync,_async}` to `vertebra.db.adapters.<engine>.driver` for `bigquery`, `databricks`, `mongodb`, `mssql`, `mysql`, `oracle`, `sqlite`, and `sybase`, run the Chapter 01 rewrite script, hand-assemble each `driver.py` in dependency order (`_base.py` -> `_sync.py` -> `_async.py`), and remove the 24 replaced `_base.py`/`_sync.py`/`_async.py` files per Chapter 03[^ch03-spec]. Leave `postgres`, `db2`, `duckdb`, `spanner`, `redis`, `valkey`, and external caller switches to `ch03:t04`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/mysql/driver.py:1-12` — Existing pipeline re-exports (`AsyncMySQLPipeline`, `SyncMySQLPipeline`) that must remain in `mysql/driver.py`.
- `src/py/vertebra/db/adapters/oracle/driver.py:1-30` — Existing pipeline re-exports and lazy `__getattr__` for `ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED`.
- `src/py/vertebra/db/adapters/sqlite/__init__.py:1-44` and `src/py/vertebra/db/adapters/mongodb/__init__.py:1-45` — Lazy-export tables previously pointing to `._async`/`._sync`.
- `src/py/vertebra/db/adapters/sqlite/_async.py:1-20` — Self-import of `SyncSQLiteDriver` from `_sync` to drop upon merge.
- Top imports and `__all__` tuples of `_base.py`, `_sync.py`, and `_async.py` for `bigquery`, `databricks`, `mongodb`, `mssql`, `mysql`, `oracle`, `sqlite`, and `sybase`.

## Symbol & Signature Contracts

- For each of the 8 engines (`bigquery`, `databricks`, `mongodb`, `mssql`, `mysql`, `oracle`, `sqlite`, `sybase`):
  - Replace the 9–30 line re-export `driver.py` with the hand-assembled module ordering `_base.py` first, then `_sync.py`, then `_async.py`.
  - Combine imports once (deduplicating shared imports and removing internal `_base` / `_sync` cross-imports) and combine `__all__` once (keeping public `Sync*`/`Async*` drivers, pools, and any preserved barrel re-exports).
  - Preserve `AsyncMySQLPipeline` and `SyncMySQLPipeline` imports and `__all__` entries in `mysql/driver.py`.
  - Preserve `AsyncOraclePipeline`, `SyncOraclePipeline`, `TYPE_CHECKING` declaration, and `__getattr__` for `ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED` in `oracle/driver.py`.
  - Delete `_base.py`, `_sync.py`, and `_async.py` for all 8 engines.
  - Ensure each engine's `__init__.py` (`TYPE_CHECKING`, `__lazy_modules__`, `_EXPORT_MAP`) points to `.driver` (verified across `sqlite/__init__.py`, `mongodb/__init__.py`, and the other 6 `__init__.py` files after the rewrite pass).

## Edge Cases & Error Semantics

- **Zero behavior edits**: Function and class bodies from `_base.py`, `_sync.py`, and `_async.py` are concatenated verbatim; none of these 8 adapters have colliding top-level symbol definitions.
- **`ruff check --fix` import merging**: Run `ruff check --fix` on touched files to merge duplicate `from vertebra.db.adapters.<engine>.driver import ...` lines created by AST rewrites in sibling modules and unit tests.
- **Lazy root preservation**: Do not eagerly import `driver.py` inside `<engine>/__init__.py`; keep all root exports behind `lazy_exports`.

## Public-Seam Test Blueprint

- Verify `tests/unit/db/adapters/{bigquery,databricks,mongodb,mssql,mysql,oracle,sqlite,sybase}/` pass cleanly against the merged `driver.py` modules.

## Verification

```bash
uv run --no-sync ruff check src/py tools && uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/db/adapters/bigquery src/py/tests/unit/db/adapters/databricks src/py/tests/unit/db/adapters/mongodb src/py/tests/unit/db/adapters/mssql src/py/tests/unit/db/adapters/mysql src/py/tests/unit/db/adapters/oracle src/py/tests/unit/db/adapters/sqlite src/py/tests/unit/db/adapters/sybase -q --tb=short
```

## Acceptance Criteria

- `_base.py`, `_sync.py`, and `_async.py` are removed for `bigquery`, `databricks`, `mongodb`, `mssql`, `mysql`, `oracle`, `sqlite`, and `sybase`, replaced by assembled `driver.py` modules.
- `mysql/driver.py` and `oracle/driver.py` retain their pipeline re-exports and `oracle.__getattr__`.
- Ruff, Mypy, and the 8 adapter unit test directories exit `0`.

## Notes & Discoveries

- External callers in `framework/queues/backends/{sqlite,oracle}.py` and `extensions/sqlspec/adapters/oracle/_typing.py` route directly to their package roots (`vertebra.db.adapters.<engine>`) via `move-map.json` importer-scope rules so each caller is edited once.
