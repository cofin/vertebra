---
type: Task
id: "ch03:t04"
chapter_id: ch03-data
title: "Merge remaining six adapter drivers, rename spanner/farmhash.py, switch root callers, and verify db"
description: "Merge driver.py for postgres, db2, duckdb, spanner, redis, and valkey with symbol collision cleanup, rename spanner/_farmhash.py to farmhash.py, switch outside callers to package roots, update test_import_boundaries.py, and verify db."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch03:t03"
read_set:
  - "src/py/vertebra/db/adapters/postgres/_sync.py:935-955"
  - "src/py/vertebra/db/adapters/postgres/_async.py:928-945"
  - "src/py/vertebra/db/adapters/db2/_sync.py:405-419"
  - "src/py/vertebra/db/adapters/db2/_async.py:440-445"
  - "src/py/vertebra/db/adapters/spanner/driver.py:1-19"
  - "src/py/vertebra/db/adapters/redis/_sync.py:1-25"
  - "src/py/vertebra/db/adapters/valkey/_sync.py:1-30"
  - "src/py/tests/unit/db/test_import_boundaries.py:26-40"
  - "src/py/tests/unit/db/test_import_boundaries.py:420-488"
  - "src/py/vertebra/framework/database.py:1-20"
  - "src/py/vertebra/extensions/django/db/backends/__init__.py:1-25"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
  - src/py/vertebra/db/adapters/postgres/driver.py
  - src/py/vertebra/db/adapters/db2/driver.py
  - src/py/vertebra/db/adapters/duckdb/driver.py
  - src/py/vertebra/db/adapters/spanner/driver.py
  - src/py/vertebra/db/adapters/spanner/farmhash.py
  - src/py/vertebra/db/adapters/redis/driver.py
  - src/py/vertebra/db/adapters/valkey/driver.py
  - src/py/vertebra/framework/queues/backends/sqlite.py
  - src/py/vertebra/framework/queues/backends/postgres.py
  - src/py/vertebra/framework/queues/backends/spanner.py
  - src/py/vertebra/framework/queues/backends/oracle.py
  - src/py/vertebra/framework/database.py
  - src/py/vertebra/cache/_async.py
  - src/py/vertebra/cache/_sync.py
  - src/py/vertebra/cache/_backends.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/_typing.py
  - src/py/vertebra/extensions/django/db/backends/__init__.py
tests:
  - src/py/tests/unit/db/test_import_boundaries.py
estimated_loc: 220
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
  - id: db-import-boundaries
    resource: "repo:src/py/tests/unit/db/test_import_boundaries.py"
    title: "Database import-boundary and DuckDB module tests"
tags:
  - db-adapters
  - python-layout
  - import-boundaries
completed_at: 2026-12-15T04:33:45Z
blocked_reason: null
---

# `ch03:t04` — Merge remaining six adapter drivers, rename `spanner/farmhash.py`, switch root callers, and verify `db`

## Objective & Scope Boundary

Add `ch03:t04` move-map entries, run the Chapter 01 rewrite script, merge `driver.py` for `postgres`, `db2`, `duckdb`, `spanner`, `redis`, and `valkey`, and resolve symbol collisions in `postgres`, `db2`, and `duckdb`. Then rename `spanner/_farmhash.py` to `spanner/farmhash.py`, switch remaining out-of-`db` callers to package roots, update `src/py/tests/unit/db/test_import_boundaries.py`[^db-import-boundaries], and verify zero stale Chapter 03 paths remain per Chapter 03[^ch03-spec]. Keep `db/adapters/datafusion/driver.py` untouched.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/_sync.py:935-955` and `src/py/vertebra/db/adapters/postgres/_async.py:928-945` — Duplicate `_EXECUTE_DML` and eight `_FETCH_*` attrgetters plus `_logger`.
- `src/py/vertebra/db/adapters/db2/_sync.py:405-419` and `src/py/vertebra/db/adapters/db2/_async.py:440-445` — Identical `_wrap_arrow_cursor` definitions.
- `src/py/vertebra/db/adapters/duckdb/_sync.py:25-35` and `src/py/vertebra/db/adapters/duckdb/_async.py:25-36` — Identical `_logger` definitions.
- `src/py/vertebra/db/adapters/spanner/driver.py:1-19` — Existing transaction re-exports (`AsyncSpannerSnapshot`, `AsyncSpannerTransaction`, `SyncSpannerSnapshot`, `SyncSpannerTransaction`).
- `src/py/vertebra/db/adapters/redis/_sync.py:1-25` and `src/py/vertebra/db/adapters/valkey/_sync.py:1-30` — Imports of `_reject_memory_url` and `_build_valkey_client_config`/`_decode_pubsub_item`/`_reject_valkey_url`.
- `src/py/tests/unit/db/test_import_boundaries.py:26-40`, `420-488` — `duckdb._{base,sync,async}` and `postgres._async` imports in test assertions[^db-import-boundaries].
- `src/py/vertebra/framework/database.py:1-20` and `src/py/vertebra/extensions/django/db/backends/__init__.py:1-25` — Out-of-`db` `BaseDatabaseConfig` imports from `db.driver._common`.

## Symbol & Signature Contracts

- **Merged adapter drivers**:
  - `postgres/driver.py` (`_base.py` -> `_sync.py` -> `_async.py`): collapse identical `_logger = logging.getLogger(__name__)`, `_EXECUTE_DML`, `_FETCH_JSON_BYTES`, `_FETCH_MSGPACK_BYTES`, `_FETCH_RAW_JSON_VALUE`, `_FETCH_STRUCTS`, `_FETCH_ROWS`, `_FETCH_DICTS`, and `_FETCH_VALUE` into one definition each.
  - `db2/driver.py` (`_base.py` -> `_sync.py` -> `_async.py`): collapse identical `_wrap_arrow_cursor(raw_cursor: object) -> ArrowCursor` into one definition.
  - `duckdb/driver.py` (`_base.py` -> `_sync.py` -> `_async.py`): collapse identical `_logger = logging.getLogger(__name__)` into one definition.
  - `spanner/driver.py` (`_base.py` -> `_sync.py` -> `_async.py`): preserve `AsyncSpannerSnapshot`, `AsyncSpannerTransaction`, `SyncSpannerSnapshot`, and `SyncSpannerTransaction` re-exports from `spanner.transactions` and `__all__`.
  - `redis/driver.py` (`_sync.py` -> `_async.py`) and `valkey/driver.py` (`_sync.py` -> `_async.py`): import `_reject_memory_url` from `vertebra.db.adapters.redis.core` and `_build_valkey_client_config`, `_decode_pubsub_item`, `_reject_valkey_url` from `vertebra.db.adapters.valkey.core`.
  - Delete replaced `_base.py`, `_sync.py`, and `_async.py` files across all 6 engines and verify `__init__.py` lazy exports point to `.driver`.
- **`spanner/farmhash.py`**: `git mv` `src/py/vertebra/db/adapters/spanner/_farmhash.py` to `src/py/vertebra/db/adapters/spanner/farmhash.py` and rewrite `spanner/queue.py`, `extensions/sqlspec/adapters/spanner/core.py`, and `tests/unit/extensions/sqlspec/adapters/test_spanner.py`.
- **Outside callers switched to package roots**:
  - `framework/queues/backends/{sqlite,postgres,spanner,oracle}.py` -> import `Sync*Driver` and `Async*Driver` from `vertebra.db.adapters.{sqlite,postgres,spanner,oracle}` (post-Chapter 02 paths).
  - `cache/{_async,_sync,_backends}.py` -> import `SyncRedisDriver`, `AsyncRedisDriver`, `SyncValkeyDriver`, `AsyncValkeyDriver` from `vertebra.db.adapters.redis` and `vertebra.db.adapters.valkey`.
  - `extensions/sqlspec/adapters/oracle/_typing.py` -> import `AsyncOraclePool` and `SyncOraclePool` from `vertebra.db.adapters.oracle`.
  - `framework/database.py` and `extensions/django/db/backends/__init__.py` -> import `BaseDatabaseConfig` from `vertebra.db.driver`.
- **`src/py/tests/unit/db/test_import_boundaries.py`[^db-import-boundaries]**:
  - Update `async_pg_mod` to `from vertebra.db.adapters.postgres import driver as pg_driver_mod` and inspect `pg_driver_mod.AsyncPostgreSQLDriver` in `test_async_driver_has_zero_thread_offload`.
  - Update `duckdb` imports and parametrization in `test_duckdb_adapter_modules_have_no_thread_offload_or_legacy_imports` to cover `config`, `core`, `driver`, and `pipeline` (dropping removed `_base`, `_sync`, `_async` entries).

## Edge Cases & Error Semantics

- **DataFusion preserved**: Leave `src/py/vertebra/db/adapters/datafusion/driver.py` untouched.
- **Adapter-internal underscores preserved**: Leave `databricks/_cli.py`, `postgres/_dsn.py`, `spanner/_queue_schema.py`, and `spanner/_queue_sql.py` intact because no external directory in `src/py/vertebra` imports them.
- **Zero stale Chapter 03 paths, depth checks, and underscore leaks**: Run `rewrite_layout.py --chapter ch03-data --check` to confirm zero old `db/` paths remain and fix any `__file__`-relative depth changes in moved files. Confirm zero cross-directory underscore imports in finished packages (`server/`, `cli/`, `supervisor/`, `framework/`, `db/`); fix any leak exposed by a move by dropping the underscore while keeping the stem, or record an open decision on a name clash.

## Public-Seam Test Blueprint

- Verify `tests/unit/test_import_boundaries.py` and the full `tests/unit/db` unit suite pass alongside `tests/unit/cache` and `tests/unit/framework/test_queue_backends_and_channels.py`.

## Verification

```bash
uv run --no-sync python .agents/scratch/rewrite_layout.py --chapter ch03-data --check && uv run --no-sync ruff check src/py tools && uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/db src/py/tests/unit/cache src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
```

## Acceptance Criteria

- All 14 non-DataFusion engines have single assembled `driver.py` modules, `spanner/farmhash.py` has no leading underscore, and zero `_base.py`/`_sync.py`/`_async.py` files remain in `db/adapters/`.
- Zero callers outside `vertebra.db` import `db.adapters.<engine>.driver`, `db.driver._common`, `db.dbapi._sync`, or `db.cloud._common`.
- The rewrite script reports `0` remaining old Chapter 03 paths, and Ruff, Mypy, `test_import_boundaries.py`, and `tests/unit/db` exit `0`.

## Notes & Discoveries

- Note `framework/queues/backends/{sqlite,postgres,spanner,oracle}.py` assume Chapter 02 (`ch02-framework`) already relocated them from `framework/queues/`.
