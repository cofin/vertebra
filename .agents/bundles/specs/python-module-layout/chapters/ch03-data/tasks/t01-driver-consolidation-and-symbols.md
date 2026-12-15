---
type: Task
id: "ch03:t01"
chapter_id: ch03-data
title: "Consolidate db/driver RESP and queue modules, split _gcp.py, and promote symbols"
description: "Merge db/driver RESP and SQL queue files, move engine-specific RESP helpers to redis/core.py and valkey/core.py, split _gcp.py across db layers, merge _rows.py into arrow.py, rename staging.py, and promote apply_dialect_metadata and cached_pid."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_resp.py:1-45"
  - "src/py/vertebra/db/driver/_resp_driver.py:1-55"
  - "src/py/vertebra/db/driver/_resp_driver.py:660-738"
  - "src/py/vertebra/db/driver/_resp_queue.py:1-45"
  - "src/py/vertebra/db/driver/_resp_queue_scripts.py:1-20"
  - "src/py/vertebra/db/driver/_sql_queue.py:1-45"
  - "src/py/vertebra/db/driver/_queue_rows.py:1-40"
  - "src/py/vertebra/db/driver/_gcp.py:1-179"
  - "src/py/vertebra/db/driver/_common.py:415-445"
  - "src/py/vertebra/db/driver/__init__.py:158-238"
  - "src/py/vertebra/db/dbapi/_sync.py:1025-1051"
  - "src/py/vertebra/db/dbapi/__init__.py:1-130"
  - "src/py/vertebra/db/arrow.py:1-30"
  - "src/py/vertebra/db/_rows.py:1-63"
  - "src/py/vertebra/db/adapters/bigquery/core.py:1-25"
  - "src/py/vertebra/db/adapters/bigquery/tools.py:1-20"
  - "src/py/vertebra/db/adapters/spanner/core.py:1-25"
  - "src/py/vertebra/db/adapters/spanner/tools.py:1-20"
  - "src/py/vertebra/db/adapters/redis/_sync.py:1-25"
  - "src/py/vertebra/db/adapters/redis/_async.py:1-25"
  - "src/py/vertebra/db/adapters/valkey/core.py:1-30"
  - "src/py/vertebra/db/adapters/valkey/_sync.py:1-30"
  - "src/py/vertebra/db/adapters/valkey/_async.py:1-30"
  - "src/py/vertebra/extensions/sqlalchemy/async_adapter.py:18-50"
  - "src/py/vertebra/extensions/sqlalchemy/async_adapter.py:337-345"
files:
  - .agents/bundles/specs/python-module-layout/move-map.json
  - src/py/vertebra/db/driver/__init__.py
  - src/py/vertebra/db/driver/resp.py
  - src/py/vertebra/db/driver/resp_notify.py
  - src/py/vertebra/db/driver/resp_queue.py
  - src/py/vertebra/db/driver/sql_queue.py
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_async.py
  - src/py/vertebra/db/arrow.py
  - src/py/vertebra/db/staging.py
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/db/dbapi/__init__.py
  - src/py/vertebra/db/adapters/redis/core.py
  - src/py/vertebra/db/adapters/redis/_sync.py
  - src/py/vertebra/db/adapters/redis/_async.py
  - src/py/vertebra/db/adapters/valkey/core.py
  - src/py/vertebra/db/adapters/valkey/_sync.py
  - src/py/vertebra/db/adapters/valkey/_async.py
  - src/py/vertebra/db/adapters/bigquery/core.py
  - src/py/vertebra/db/adapters/bigquery/tools.py
  - src/py/vertebra/db/adapters/bigquery/embeddings.py
  - src/py/vertebra/db/adapters/spanner/core.py
  - src/py/vertebra/db/adapters/spanner/tools.py
  - src/py/vertebra/db/adapters/spanner/embeddings.py
  - src/py/vertebra/extensions/sqlalchemy/async_adapter.py
  - src/py/vertebra/extensions/alchemy/broker.py
  - src/py/vertebra/extensions/sqlalchemy/pool.py
tests: []
estimated_loc: 240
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
  - id: driver-resp
    resource: "repo:src/py/vertebra/db/driver/_resp_driver.py"
    title: "RESP driver base and engine-specific helpers"
  - id: driver-gcp
    resource: "repo:src/py/vertebra/db/driver/_gcp.py"
    title: "Shared GCP query, Arrow capsule, and Vertex helpers"
  - id: dbapi-sync
    resource: "repo:src/py/vertebra/db/dbapi/_sync.py::_apply_dialect_metadata"
    title: "DB-API dialect metadata helper"
  - id: driver-common
    resource: "repo:src/py/vertebra/db/driver/_common.py::_cached_pid"
    title: "Cached worker PID helper"
tags:
  - db-driver
  - python-layout
  - resp
  - sql-queue
completed_at: 2026-12-15T04:33:45Z
blocked_reason: null
---

# `ch03:t01` — Consolidate `db/driver/` RESP and queue modules, split `_gcp.py`, and promote symbols

## Objective & Scope Boundary

Add the `ch03:t01` path mappings to the Chapter 01 move map, run the Chapter 01 rewrite script in `.agents/scratch/`, hand-assemble the merged `db/driver/` modules (`resp.py`, `resp_queue.py`, `sql_queue.py`) and `db/arrow.py`, split `db/driver/_gcp.py` across `driver/_common.py`, `driver/_async.py`, `db/arrow.py`, `bigquery/embeddings.py`, and `spanner/embeddings.py`, rename `db/staging.py` and `db/driver/resp_notify.py`, and promote `apply_dialect_metadata` and `cached_pid` per Chapter 03[^ch03-spec]. Leave `db/driver/__init__.py` cloud-auth removals to `ch03:t02` and adapter `driver.py` merges to `ch03:t03`–`ch03:t04`.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_resp.py:1-45`, `src/py/vertebra/db/driver/_resp_driver.py:1-55`, and `src/py/vertebra/db/driver/_resp_driver.py:660-738` — `__all__`, shared RESP imports, and the four engine-specific helpers (`_reject_memory_url`, `_reject_valkey_url`, `_build_valkey_client_config`, `_decode_pubsub_item`)[^driver-resp].
- `src/py/vertebra/db/driver/_resp_queue.py:1-45`, `src/py/vertebra/db/driver/_resp_queue_scripts.py:1-20`, `src/py/vertebra/db/driver/_sql_queue.py:1-45`, and `src/py/vertebra/db/driver/_queue_rows.py:1-40` — Import blocks and `__all__` tuples to combine in dependency order.
- `src/py/vertebra/db/driver/_gcp.py:1-179` — Full eight-symbol module split across four destinations[^driver-gcp].
- `src/py/vertebra/db/driver/_common.py:415-445` and `src/py/vertebra/db/dbapi/_sync.py:1025-1051` — `_cached_pid` and `_apply_dialect_metadata` definitions[^driver-common][^dbapi-sync].
- `src/py/vertebra/db/dbapi/__init__.py:1-130` — Lazy-export map receiving `apply_dialect_metadata`.
- `src/py/vertebra/db/arrow.py:1-30` and `src/py/vertebra/db/_rows.py:1-63` — Existing `_hydrate_rows_with_schema` import and `_rows.py` definitions.
- `src/py/vertebra/extensions/sqlalchemy/async_adapter.py:18-50`, `337-345` — `dbapi._sync`/`dbapi._async` imports switched to `vertebra.db.dbapi`.

## Symbol & Signature Contracts

- `src/py/vertebra/db/driver/resp.py` — Combines `_resp.py` first, then `_resp_driver.py`, preserving both `__all__` sets minus the four engine-specific helpers.
- `src/py/vertebra/db/adapters/valkey/core.py` — Receives `_reject_valkey_url`, `_build_valkey_client_config`, and `_decode_pubsub_item` (removed from `driver/_resp_driver.py` and added to `valkey/core.py` `__all__`; drops `valkey/core.py:22`'s existing import of `_build_valkey_client_config` from `_resp_driver`; symbol entries in `move-map.json` rewrite `valkey/_sync.py` and `valkey/_async.py` directly to `vertebra.db.adapters.valkey.core`).
- `src/py/vertebra/db/adapters/redis/core.py` — Receives `_reject_memory_url` (removed from `driver/_resp_driver.py` and added to `redis/core.py` `__all__`; symbol entries in `move-map.json` rewrite `redis/_sync.py` and `redis/_async.py` directly to `vertebra.db.adapters.redis.core`).
- `src/py/vertebra/db/driver/resp_notify.py` — Whole-file `git mv` from `_resp_notify.py`.
- `src/py/vertebra/db/driver/resp_queue.py` — Combines `_resp_queue_scripts.py` first, then `_resp_queue.py`, dropping the cross-module import.
- `src/py/vertebra/db/driver/sql_queue.py` — Combines `_queue_rows.py` first, then `_sql_queue.py`, uniting both `__all__` tuples so callers importing `normalize_job_ids`, `resolve_companion_table`, `row_to_queue_entry`, `row_to_reservation`, `parse_headers`, `serialize_headers`, or `validate_positive_limit` resolve from `vertebra.db.driver.sql_queue`.
- `src/py/vertebra/db/driver/_common.py` & `src/py/vertebra/db/driver/__init__.py` — `_common.py` receives `MUTATING_VERBS`, `hydrate_query_rows`, `leading_verb`, and `_LEADING_COMMENT_RE` from `_gcp.py`, and renames `_cached_pid` -> `cached_pid` (added to `__all__`); `db/driver/__init__.py` exports `cached_pid` in `TYPE_CHECKING`, `__all__`, and `_EXPORT_MAP`.
- `src/py/vertebra/db/driver/_async.py` — Receives `select_rows` and `_SyncSelectPort` from `_gcp.py` (added to `__all__`).
- `src/py/vertebra/db/arrow.py` — Merges `_hydrate_rows_with_schema` and `_rows_to_dicts` from `db/_rows.py` plus `ArrowStreamView` and `ArrowArrayView` from `_gcp.py` (added to `__all__`), removing `db/_rows.py`.
- `src/py/vertebra/db/staging.py` — Whole-file `git mv` from `db/_staging.py`.
- `_gcp.py` split callers (`bigquery/{core,tools,embeddings}.py` and `spanner/{core,tools,embeddings}.py`) — Add symbol entries in `move-map.json` mapping `db.driver._gcp` names to their new homes (`db.driver._common`, `db.driver._async`, `db.arrow`), and give `bigquery/embeddings.py` and `spanner/embeddings.py` each its own local copy of `VERTEX_TASK_TYPES` and `extract_vector` (using `decode_json` from `vertebra.utils.serializers` and `DataError` from `vertebra.db.driver`). Verify `bigquery/core.py`, `bigquery/tools.py`, `spanner/core.py`, and `spanner/tools.py` resolve their split imports cleanly in one pass.
- `src/py/vertebra/db/dbapi/_sync.py` & `src/py/vertebra/db/dbapi/__init__.py` — Rename `_apply_dialect_metadata` -> `apply_dialect_metadata`, update internal call at line 657, and export `apply_dialect_metadata` in `dbapi/__init__.py` (`TYPE_CHECKING`, `__all__`, `_EXPORT_MAP`).
- External symbol callers (symbol entries in `move-map.json`, edited once straight to their final import):
  - `src/py/vertebra/extensions/sqlalchemy/async_adapter.py` -> replace `dbapi._sync`, `dbapi._async`, and `_apply_dialect_metadata` with `import vertebra.db.dbapi as dbapi_root` (`dbapi_module=dbapi_root`) and `from vertebra.db.dbapi import (..., apply_dialect_metadata)`.
  - `src/py/vertebra/extensions/alchemy/broker.py` and `src/py/vertebra/extensions/sqlalchemy/pool.py` -> switch directly to `from vertebra.db.driver import cached_pid`.

## Edge Cases & Error Semantics

- **RESP base purity**: Confirm neither `_SyncRESPDriverBase` nor `_AsyncRESPDriverBase` in `resp.py` references `_build_valkey_client_config`, `_reject_valkey_url`, `_decode_pubsub_item`, or `_reject_memory_url` before moving them to `valkey/core.py` and `redis/core.py`.
- **Longest-path-first rewrites**: `_resp_driver`, `_resp_notify`, `_resp_queue_scripts`, and `_resp_queue` must be rewritten before `_resp` so `_resp` never corrupts longer module stems.
- **No relative imports & zero inline `#` comments**: Keep all imports absolute under `vertebra.` and update `db/driver/__init__.py` `_resp` entries via the rewrite script.
- **`test_import_boundaries.py` engine purity**: `test_generic_db_engine_purity` scans `db/*.py` and `db/driver/*.py`; `db/driver/_common.py`, `db/driver/_async.py`, and `db/arrow.py` must import zero `vertebra.db.adapters.*` modules.

## Public-Seam Test Blueprint

- Verify `tests/unit/db/test_arrow.py` (updating its `_rows` import via the move map), `tests/unit/db/driver/test_sql_queue_base.py`, `tests/unit/db/driver/test_capabilities.py`, `tests/unit/db/dbapi/test_dbapi.py`, and `tests/unit/db/adapters/redis_valkey/` pass without behavior changes.
- Verify `tests/unit/db/test_import_boundaries.py` (`test_generic_db_engine_purity`, `test_dbapi_source_has_no_forbidden_imports`, `test_arrow_count_keeps_arrow_module_engine_agnostic`) passes.

## Verification

```bash
uv run --no-sync ruff check src/py tools && uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/db/test_import_boundaries.py src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/driver src/py/tests/unit/db/dbapi src/py/tests/unit/db/adapters/redis_valkey -q --tb=short
```

## Acceptance Criteria

- Old files `_resp.py`, `_resp_driver.py`, `_resp_notify.py`, `_resp_queue.py`, `_resp_queue_scripts.py`, `_sql_queue.py`, `_queue_rows.py`, `_gcp.py`, `_rows.py`, and `_staging.py` are deleted (`git mv` or merged and removed).
- `apply_dialect_metadata` is exported from `vertebra.db.dbapi` and `cached_pid` is exported from `vertebra.db.driver`, with `extensions/sqlalchemy/async_adapter.py`, `extensions/alchemy/broker.py`, and `extensions/sqlalchemy/pool.py` importing from those package roots directly.
- The rewrite script reports zero remaining old `ch03:t01` paths across the repository, and Ruff, Mypy, and targeted unit tests exit `0`.

## Notes & Discoveries

- `db/driver/resp.py` still imports `_cloud_auth` and `_entra_auth` until `ch03:t02` consolidates them into `db/cloud/`.
