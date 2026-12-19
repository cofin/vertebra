---
type: Task
id: "ch06:t07"
chapter_id: ch06-python-extensions-cli-build
title: "Optimize SQLAlchemy store, types, pool, adapter, and deduplicate dialects"
description: "Pre-compile SQLAlchemyStore bindparam ASTs, hoist Vector dialect processors, fix SyncBrokerPool double lock, cursor close fallback, Spanner readonly check, Sybase N+1 index reflection, and dedup dialects (-1,500 to -2,000 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/extensions/sqlalchemy/pool.py
  - src/py/vertebra/extensions/sqlalchemy/store.py
  - src/py/vertebra/extensions/sqlalchemy/types.py
  - src/py/vertebra/extensions/sqlalchemy/async_adapter.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/sybase/reflection.py
files:
  - src/py/vertebra/extensions/sqlalchemy/pool.py
  - src/py/vertebra/extensions/sqlalchemy/store.py
  - src/py/vertebra/extensions/sqlalchemy/types.py
  - src/py/vertebra/extensions/sqlalchemy/async_adapter.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/_base.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner/compiler.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner/reflection.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/spanner/types.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/sybase/dialect.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/sybase/compiler.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/sybase/reflection.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/sybase/types.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/bigquery/dialect.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/bigquery/compiler.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/bigquery/reflection.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/bigquery/types.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/databricks/dialect.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/databricks/compiler.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/databricks/reflection.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/databricks/types.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/db2/dialect.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/db2/compiler.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/db2/reflection.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/db2/types.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/duckdb/dialect.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/duckdb/reflection.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/mssql.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/mysql.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/oracle.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/postgresql.py
  - src/py/vertebra/extensions/sqlalchemy/dialects/sqlite.py
tests:
  - src/py/tests/unit/extensions/sqlalchemy/test_pool.py
  - src/py/tests/unit/extensions/sqlalchemy/test_types.py
  - src/py/tests/unit/extensions/sqlalchemy/test_async_adapter.py
  - src/py/tests/unit/extensions/sqlalchemy/test_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py
  - src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py
  - src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py
  - src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py
estimated_loc: 640
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:59:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch06-spec
    resource: ../spec.md
    title: "Chapter 06 specification"
  - id: sa-store
    resource: repo:src/py/vertebra/extensions/sqlalchemy/store.py
    title: "SQLAlchemyStore per-operation Core AST construction and ensure_module calls"
  - id: sa-types
    resource: repo:src/py/vertebra/extensions/sqlalchemy/types.py
    title: "Vector bind_processor and result_processor per-row dialect parsing"
  - id: sa-pool
    resource: repo:src/py/vertebra/extensions/sqlalchemy/pool.py
    title: "SyncBrokerPool._do_get double _lease_lock acquisition"
  - id: sa-adapter
    resource: repo:src/py/vertebra/extensions/sqlalchemy/async_adapter.py
    title: "SQLAlchemyAsyncCursor.close() silent leak outside greenlet"
  - id: sa-spanner
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py
    title: "Spanner _is_readonly_statement full-SQL uppercase allocation"
  - id: sa-sybase
    resource: repo:src/py/vertebra/extensions/sqlalchemy/dialects/sybase/reflection.py
    title: "Sybase N+1 index_col query loop during index and unique reflection"
tags:
  - sqlalchemy
  - dialects
  - vector
  - performance
  - debloat
---

# ch06:t07 — SQLAlchemy Store, Types & Dialects

## Objective & Scope Boundary

Optimize `SQLAlchemyStore`, `Vector` type processors, `SyncBrokerPool`, `SQLAlchemyAsyncCursor`, Spanner readonly detection, and Sybase index reflection while deduplicating cross-dialect boilerplate across `extensions/sqlalchemy/dialects/` by `1,500-2,000` LOC[^ch06-spec]. Preserve every registered SQLAlchemy dialect entrypoint and Alembic compatibility.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlalchemy/{pool,store,types,async_adapter}.py`
- `src/py/vertebra/extensions/sqlalchemy/dialects/_base.py` and dialect packages listed in `files:`.

## Contracts & Edge Cases

1. **Pre-compiled `bindparam` ASTs (`sqlalchemy/store.py`)**: Compile parameterized SQLAlchemy Core statements (`_stmt_get`, `_stmt_renew`, `_stmt_delete`, `_stmt_delete_all`, `_stmt_exists`, `_stmt_expires_in`, `_stmt_delete_expired`, `_stmt_fallback_update`, `_stmt_fallback_insert`) once in `__init__`, and lazily cache per-dialect upsert ASTs (`postgresql`/`sqlite`/`mysql`) in `_upsert_cache: dict[str, Any]` without repeating `ensure_module` or AST construction per call[^sa-store].
2. **Hoisted `Vector` processors & fast codec (`sqlalchemy/types.py`)**: Normalize `dialect_name`, `binary_format`, and `typecode` once inside `Vector.bind_processor` and `Vector.result_processor`, returning specialized per-dialect callables instead of re-parsing dialect strings per row[^sa-types]. Replace per-element `[float(x) for x in ...]` and Python formatting loops with fast native/`array`/`struct` codecs; deduplicate `PgVector`/`HalfVector`/`SparseVector`/`OracleVector`/`SpannerVector` shared boilerplate.
3. **Single-lock `SyncBrokerPool._do_get` (`sqlalchemy/pool.py`)**: Pop an eligible idle `ConnectionPoolEntry`, record `self._entry_leases[id(entry)] = (entry, lease)`, and snapshot `self._dispose_epoch` inside a single `with self._lease_lock:` block on the hot idle-hit path[^sa-pool].
4. **`SQLAlchemyAsyncCursor.close()` non-greenlet fallback (`sqlalchemy/async_adapter.py`)**: When `self._awaitable_cursor_close` is `True` and `not in_greenlet()`, invoke `raw_cursor.close_sync()` or `raw_cursor.terminate()` if available (or close synchronous cursor fallback) and clear `self._cursor = None` instead of silently leaking the cursor[^sa-adapter].
5. **Spanner `_is_readonly_statement` (`dialects/spanner/dialect.py`)**: Skip leading whitespace and SQL comments (`--`, `/* */`) and inspect only the leading keyword slice (avoiding `statement.upper()` copying megabyte SQL strings); recognize `SELECT` and read-only `WITH ... SELECT` while returning `False` for `FOR UPDATE` or mutating CTEs[^sa-spanner].
6. **Sybase batched index reflection (`dialects/sybase/reflection.py`)**: Replace the per-index, per-key `SELECT index_col(...)` loop in `_resolve_index_columns` / `get_indexes` / `get_unique_constraints` / `get_pk_constraint` with a single batched SQL query returning all index key columns for the table at once[^sa-sybase].
7. **Cross-dialect consolidation (`-1,500` to `-2,000` LOC)**: Move repeated version-string parsing, disconnect SQLSTATE checks, reflection cache helpers, JSON/identifier compiler helpers, and sync/async dialect wiring into `dialects/_base.py`.

## Test Matrix

| Scenario | Assertion |
|---|---|
| `SQLAlchemyStore` repeated `get`/`set`/`delete`/`exists`/`delete_expired` | Reuses pre-compiled `bindparam` ASTs and cached dialect upsert statement |
| `Vector.bind_processor` / `result_processor` across PG, Oracle, SQLite, DuckDB, BigQuery, Spanner | Produces identical wire representations with hoisted dialect specialization |
| `SyncBrokerPool` idle checkout/checkin cycle | Acquires `_lease_lock` once on idle `_do_get()` hit; invalidation and dispose epoch stay exact |
| `SQLAlchemyAsyncCursor.close()` called outside greenlet (e.g. GC/sync teardown) | Calls sync close/terminate fallback without raising greenlet error or leaking cursor |
| Spanner `_is_readonly_statement` on commented `SELECT`, `WITH ... SELECT`, `SELECT ... FOR UPDATE`, `INSERT` | Accurately classifies readonly vs mutating without full-string uppercasing |
| Sybase `get_indexes` + `get_unique_constraints` on multi-index composite table | Resolves all index columns in a single batched query (eliminating N*K queries) |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlalchemy
uv run --no-sync mypy src/py/vertebra/extensions/sqlalchemy/pool.py src/py/vertebra/extensions/sqlalchemy/store.py src/py/vertebra/extensions/sqlalchemy/types.py src/py/vertebra/extensions/sqlalchemy/async_adapter.py src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py src/py/vertebra/extensions/sqlalchemy/dialects/sybase/reflection.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlalchemy/test_pool.py src/py/tests/unit/extensions/sqlalchemy/test_types.py src/py/tests/unit/extensions/sqlalchemy/test_async_adapter.py src/py/tests/unit/extensions/sqlalchemy/test_dialects.py src/py/tests/unit/extensions/sqlalchemy/test_gcp_dialects.py src/py/tests/unit/extensions/sqlalchemy/test_databricks_dialect.py src/py/tests/unit/extensions/sqlalchemy/test_db2_dialect.py src/py/tests/unit/extensions/sqlalchemy/test_sybase_dialect.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SQLAlchemyStore` uses pre-compiled `bindparam` ASTs and cached dialect upsert statements.
- [ ] `Vector` processors hoist dialect/precision setup once per statement and pass all vector codec tests.
- [ ] `SyncBrokerPool._do_get` uses single lock on idle hits, `SQLAlchemyAsyncCursor.close()` handles non-greenlet teardown, Spanner avoids full-SQL uppercase, and Sybase eliminates N+1 index queries.
- [ ] Net LOC in `extensions/sqlalchemy/` drops by `1,500-2,000` lines with all SQLAlchemy unit tests passing.

[^ch06-spec]: `../spec.md`
[^sa-store]: `src/py/vertebra/extensions/sqlalchemy/store.py`
[^sa-types]: `src/py/vertebra/extensions/sqlalchemy/types.py`
[^sa-pool]: `src/py/vertebra/extensions/sqlalchemy/pool.py`
[^sa-adapter]: `src/py/vertebra/extensions/sqlalchemy/async_adapter.py`
[^sa-spanner]: `src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py`
[^sa-sybase]: `src/py/vertebra/extensions/sqlalchemy/dialects/sybase/reflection.py`
