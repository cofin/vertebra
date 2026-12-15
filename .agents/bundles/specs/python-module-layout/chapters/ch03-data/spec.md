---
type: Spec
kind: Spec
parent_prd: null
parent_flow: python-module-layout
chapter_id: ch03-data
title: "Chapter 03: db/ Driver Consolidation, Adapter Merges & db/cloud/"
description: "Consolidate db/driver/ RESP, queue, and _gcp helpers, merge db/dialer/ and cloud auth modules into db/cloud/, merge 14 db/adapters/<engine>/ driver modules, promote apply_dialect_metadata and cached_pid, and switch outside callers to package roots."
status: draft
state: completed
planning_status: complete
depends_on_chapters:
  - ch02-framework
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: "85a6ab7"
state_revision: 1
last_reviewed_commit: 9db98521
created_at: "2026-12-15T01:43:09Z"
tags:
  - python-layout
  - db-adapters
  - db-cloud
  - db-driver
  - module-structure
sources:
  - id: db-init
    resource: "repo:src/py/vertebra/db/__init__.py"
    title: "Database root lazy-export table"
  - id: db-driver-init
    resource: "repo:src/py/vertebra/db/driver/__init__.py"
    title: "Database driver root lazy-export table"
  - id: driver-common
    resource: "repo:src/py/vertebra/db/driver/_common.py::_cached_pid"
    title: "Cached PID helper promoted to cached_pid"
  - id: driver-gcp
    resource: "repo:src/py/vertebra/db/driver/_gcp.py"
    title: "Shared GCP query, Arrow capsule, and Vertex helpers split across db layers"
  - id: driver-resp
    resource: "repo:src/py/vertebra/db/driver/_resp_driver.py"
    title: "RESP driver base and engine-specific helper extractions"
  - id: dbapi-sync
    resource: "repo:src/py/vertebra/db/dbapi/_sync.py::_apply_dialect_metadata"
    title: "DB-API dialect metadata helper promoted to apply_dialect_metadata"
  - id: dialer-init
    resource: "repo:src/py/vertebra/db/dialer/__init__.py"
    title: "Dialer package root renamed to db/cloud"
  - id: db-arrow
    resource: "repo:src/py/vertebra/db/arrow.py"
    title: "Shared Arrow IPC cursor module receiving _rows and Arrow views"
  - id: db-import-boundaries
    resource: "repo:src/py/tests/unit/db/test_import_boundaries.py"
    title: "Database import-boundary and engine-purity test suite"
---

# Chapter 03: `db/` Driver Consolidation, Adapter Merges & `db/cloud/`

<!-- truth: start -->
- Chapter 03 runs after Chapter 02 (`ch02-framework`) on branch `feat/dunder-stuff`, updating the Chapter 01 move map and running the Chapter 01 rewrite script after each task until zero old `db/` paths remain.
- `db/driver/` merges `_resp.py` + `_resp_driver.py` -> `resp.py` (moving `_build_valkey_client_config`, `_reject_valkey_url`, `_decode_pubsub_item` to `valkey/core.py` and `_reject_memory_url` to `redis/core.py`), `_resp_notify.py` -> `resp_notify.py`, `_resp_queue.py` + `_resp_queue_scripts.py` -> `resp_queue.py`, and `_sql_queue.py` + `_queue_rows.py` -> `sql_queue.py`.
- `db/driver/_gcp.py` splits across `driver/_common.py` (`hydrate_query_rows`, `leading_verb`, `MUTATING_VERBS`), `driver/_async.py` (`select_rows`), `db/arrow.py` (`ArrowStreamView`, `ArrowArrayView`, plus `db/_rows.py`), and copies of `extract_vector` and `VERTEX_TASK_TYPES` in `bigquery/embeddings.py` and `spanner/embeddings.py`; `db/_staging.py` moves to `db/staging.py`.
- `db/dialer/` and `db/driver/{_cloud_auth,_auth_http,_aws_auth,_entra_auth}.py` consolidate into `db/cloud/{_common,aws,azure,gcp}.py`, moving token providers and `AZURE_*_SCOPE` exports from `vertebra.db.driver` to `vertebra.db.cloud`.
- All 14 non-DataFusion engines under `db/adapters/<engine>/` merge `_base.py`, `_sync.py`, and `_async.py` into `driver.py`, `spanner/_farmhash.py` becomes `spanner/farmhash.py`, `apply_dialect_metadata` and `cached_pid` export from `vertebra.db.dbapi` and `vertebra.db.driver`, and external callers switch to package roots.
<!-- truth: end -->

## 1. Specification, Context & Provenance

`src/py/vertebra/db/` currently groups unrelated families inside `db/driver/` (five `_resp*` modules, four cloud auth modules, two SQL queue files, `_gcp.py`, and the core driver bases). It also splits cloud dialers (`db/dialer/`) from cloud token providers (`db/driver/`), and splits each non-DataFusion adapter driver across `_base.py`, `_sync.py`, `_async.py`, and a 9–30 line re-export `driver.py`.

Every source path and symbol listed in the approved layout plan for `db/` was checked against the working tree and confirmed present. All 14 non-DataFusion adapters (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `redis`, `spanner`, `sqlite`, `sybase`, `valkey`) have re-export `driver.py` files (`datafusion/driver.py` is already a full driver module). Executing Chapter 03 in sequence (`ch03:t01` through `ch03:t04`) preserves every root export on `vertebra.db`[^db-init], `vertebra.db.driver`[^db-driver-init], `vertebra.db.dbapi`[^dbapi-sync], and `vertebra.db.adapters.<engine>` with zero behavior changes or compatibility aliases.

## 2. Requirements, Concrete Contracts & Architecture

### Alternatives Considered

| Option | Module Depth | Locality of Change | Adapter / File Count | Verdict |
| --- | --- | --- | --- | --- |
| Merge adapter `_base`/`_sync`/`_async` into `driver.py`, consolidate `db/cloud/` with token providers, and flatten `db/driver/` families[^dialer-init][^driver-gcp] | High: each adapter exposes one `driver.py`, `db/cloud/` pairs dialers with vendor credentials, and `db/driver/` keeps only core bases and shared RESP/SQL families | Local to `db/`, adapter `__init__.py` maps, and 14 external package-root import sites | 15 uniform adapters, 4 `db/cloud/` modules, zero re-export shims | Selected |
| Rename adapter `_base.py` to `_common.py`, keep `_sync`/`_async` split, delete `driver.py` re-exports, and add a separate `db/auth/` package | Medium: preserves 3 files per adapter and separates cloud HTTP token providers from dialer modules | Same external caller churn plus an extra package root (`db/auth/`) | +39 split driver files and +1 extra `db/auth/` package | Rejected |
| Keep current `db/dialer/` and `db/driver/` splits with re-export shims | Low: cross-directory underscore imports violate the directory-privacy rule[^db-import-boundaries] | Touches callers twice and preserves fragmented `_gcp.py` and `_rows.py` helpers | 20+ temporary shim modules | Rejected |

Merging into `driver.py` and `db/cloud/` aligns `db/` directly with `extensions/sqlspec/adapters/` and removes 47 redundant split files without changing any public class name.

### Concrete Contracts

- **`db/driver/` consolidations, `_gcp.py` split & symbol promotions (`ch03:t01`)**:
  - Rename `db/_staging.py` -> `db/staging.py` and `db/driver/_resp_notify.py` -> `db/driver/resp_notify.py`.
  - Merge `db/driver/_resp.py` + `db/driver/_resp_driver.py` -> `db/driver/resp.py`[^driver-resp], using symbol entries in `move-map.json` to move `_build_valkey_client_config`, `_reject_valkey_url`, and `_decode_pubsub_item` to `db/adapters/valkey/core.py` (dropping `valkey/core.py`'s existing self-import from `_resp_driver`) and `_reject_memory_url` to `db/adapters/redis/core.py`, updating `redis/{_sync,_async}.py` and `valkey/{_sync,_async}.py` in one pass.
  - Merge `db/driver/_resp_queue_scripts.py` + `db/driver/_resp_queue.py` -> `db/driver/resp_queue.py`, and merge `db/driver/_queue_rows.py` + `db/driver/_sql_queue.py` -> `db/driver/sql_queue.py`.
  - Split `db/driver/_gcp.py`[^driver-gcp] using symbol entries (`MUTATING_VERBS`, `hydrate_query_rows`, `leading_verb`, `_LEADING_COMMENT_RE` -> `db/driver/_common.py`; `select_rows`, `_SyncSelectPort` -> `db/driver/_async.py`; `ArrowStreamView`, `ArrowArrayView` -> `db/arrow.py`[^db-arrow]; `VERTEX_TASK_TYPES`, `extract_vector` copied into `bigquery/embeddings.py` and `spanner/embeddings.py`), updating `bigquery/{core,tools,embeddings}.py` and `spanner/{core,tools,embeddings}.py` once.
  - Merge `db/_rows.py` (`_hydrate_rows_with_schema`, `_rows_to_dicts`) into `db/arrow.py`[^db-arrow].
  - Promote `_apply_dialect_metadata` -> `apply_dialect_metadata` in `db/dbapi/_sync.py`[^dbapi-sync] (exported from `vertebra.db.dbapi`) and `_cached_pid` -> `cached_pid` in `db/driver/_common.py`[^driver-common] (exported from `vertebra.db.driver`[^db-driver-init] in `ch03:t01`), using symbol entries so `extensions/sqlalchemy/async_adapter.py`, `extensions/alchemy/broker.py`, and `extensions/sqlalchemy/pool.py` switch directly to those package roots in one pass.
- **`db/cloud/` consolidation (`ch03:t02`)**:
  - Merge `db/dialer/_base.py` + `db/driver/_cloud_auth.py` + shared `db/driver/_auth_http.py` helpers -> `db/cloud/_common.py` (updating logger name `"vertebra.db.dialer"` -> `"vertebra.db.cloud"`).
  - Merge `db/driver/_aws_auth.py` + AWS `db/driver/_auth_http.py` helpers + `db/dialer/aws.py` -> `db/cloud/aws.py`.
  - Merge `db/driver/_entra_auth.py` + Azure `db/driver/_auth_http.py` helpers + `db/dialer/azure.py` -> `db/cloud/azure.py`.
  - Merge `db/dialer/alloydb.py` + `db/dialer/cloudsql.py` -> `db/cloud/gcp.py`.
  - Move `AWSRDSIAMTokenProvider`, `AWSAuroraDSQLIAMTokenProvider`, `AzureEntraTokenProvider`, `DatabaseTokenProvider`, and `AZURE_{MSSQL,MYSQL,POSTGRES,REDIS}_SCOPE` exports from `vertebra.db.driver`[^db-driver-init] to `vertebra.db.cloud` using symbol entries in `move-map.json` so every caller — including `db/adapters/mysql/{_base,config}.py`, `tests/unit/db/driver/test_cloud_auth.py`, `tests/unit/db/dialer/{test_aws,test_azure}.py`, and all seven affected adapter unit test files — switches directly to `vertebra.db.cloud`. Update `vertebra.db`[^db-init] lazy exports from `vertebra.db.dialer` to `vertebra.db.cloud`, and route `extensions/sqlspec/adapters/{postgres,mysql,mssql}` callers of `dialer._base` and `_cloud_auth`/`_entra_auth` to `vertebra.db.cloud`.
- **Adapter `driver.py` merges & external root switches (`ch03:t03`, `ch03:t04`)**:
  - Merge `_base.py` -> `_sync.py` -> `_async.py` into `driver.py` across all 14 non-DataFusion engines (`ch03:t03`: `bigquery`, `databricks`, `mongodb`, `mssql`, `mysql`, `oracle`, `sqlite`, `sybase`; `ch03:t04`: `postgres`, `db2`, `duckdb`, `spanner`, `redis`, `valkey`), preserving pipeline re-exports in `mysql/driver.py` and `oracle/driver.py`, `ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED` `__getattr__` in `oracle/driver.py`, and transaction re-exports in `spanner/driver.py`.
  - Collapse identical colliding definitions in `postgres/driver.py` (`_logger`, `_EXECUTE_DML`, and eight `_FETCH_*` attrgetters), `db2/driver.py` (`_wrap_arrow_cursor`), and `duckdb/driver.py` (`_logger`).
  - Rename `db/adapters/spanner/_farmhash.py` -> `db/adapters/spanner/farmhash.py` and keep `db/adapters/datafusion/driver.py` unchanged.
  - Switch outside callers to package roots: `framework/queues/backends/{sqlite,postgres,spanner,oracle}.py`, `cache/{_async,_sync,_backends}.py`, `extensions/sqlspec/adapters/oracle/_typing.py`, `framework/database.py`, and `extensions/django/db/backends/__init__.py`.
  - Update `src/py/tests/unit/db/test_import_boundaries.py`[^db-import-boundaries] where `duckdb._base`/`_sync`/`_async` and `postgres._async` are imported directly.

### Non-Goals

- Changing SQL, wire, queue, or credential behavior, or renaming private base classes (`_SyncRESPDriverBase`, `_BaseSqlQueueStore`, `_BaseGCPDialer`).
- Modifying `db/adapters/datafusion/driver.py` or adapter-internal private files (`databricks/_cli.py`, `postgres/_dsn.py`, `spanner/_queue_schema.py`, `spanner/_queue_sql.py`).
- Adding compatibility aliases or re-export modules for removed `_base.py`, `_sync.py`, `_async.py`, `_gcp.py`, `_rows.py`, or `db/dialer/`.

### Failure Modes

- **Lost extra symbols in `driver.py` barrels**: Replacing `mysql/driver.py`, `oracle/driver.py`, or `spanner/driver.py` without checking existing exports would drop `Sync*Pipeline`/`Async*Pipeline`, `ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED`, or `Sync*Snapshot`/`Async*Transaction` -> prevented by preserving those exports explicitly in each merged `driver.py`.
- **Cross-package reserved-name leak in `extensions/` or `framework/`**: Rewriting `db.dialer._base` or `db.driver._cloud_auth` to `db.cloud._common` inside `extensions/sqlspec/`, or leaving `db.driver._common` in `framework/database.py` and `extensions/django/db/backends/__init__.py`, would fail the directory-privacy test in Chapter 06 -> prevented by mapping all out-of-`db` importers to `vertebra.db.cloud` or `vertebra.db.driver`.
- **Stale adapter imports in `test_import_boundaries.py`**: `test_duckdb_adapter_modules_have_no_thread_offload_or_legacy_imports` and `test_async_driver_has_zero_thread_offload` import `duckdb._{base,sync,async}` and `postgres._async` -> prevented by updating those test imports to `.driver` in `ch03:t04`.

## 3. Documentation & OKF Knowledge Plan

No knowledge chapters or changelog pages are edited directly inside Chapter 03; the Chapter 01 rewrite script updates existing path mentions across `docs/` and `.agents/bundles/knowledge/` when each task runs, and Chapter 06 updates the changelog and OKF pattern chapters after Chapter 05 completes.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Files / Tests | Verification |
| --- | --- | --- | --- |
| `R4` `db/driver/` merges, `_gcp.py` split, `arrow.py`, `staging.py`, `apply_dialect_metadata`, `cached_pid` | `ch03:t01` | `db/driver/{__init__,resp,resp_notify,resp_queue,sql_queue,_common,_async}.py`, `db/{arrow,staging}.py`, `db/dbapi/{__init__,_sync}.py`, `redis/{core,_sync,_async}.py`, `valkey/{core,_sync,_async}.py`, `{bigquery,spanner}/{core,tools,embeddings}.py`, `extensions/{sqlalchemy/async_adapter,alchemy/broker,sqlalchemy/pool}.py` | Ruff, Mypy, `test_import_boundaries.py`, `tests/unit/db/driver`, `tests/unit/db/dbapi`, `tests/unit/db/test_arrow.py` |
| `R4` `db/cloud/` creation, `_auth_http.py` split, `gcp.py` merge, token provider exports | `ch03:t02` | `db/cloud/{__init__,_common,aws,azure,gcp}.py`, `db/__init__.py`, `db/driver/__init__.py`, `db/adapters/mysql/{_base,config}.py`, `extensions/sqlspec/adapters/{postgres,mysql,mssql}/`, 10 db unit test files | Ruff, Mypy, `test_import_boundaries.py`, `tests/unit/db/dialer`, `tests/unit/db/driver/test_cloud_auth.py`, affected adapter tests |
| `R4` Adapter `driver.py` merges (8 zero-collision engines) | `ch03:t03` | `db/adapters/{bigquery,databricks,mongodb,mssql,mysql,oracle,sqlite,sybase}/driver.py` | Ruff, Mypy, `test_import_boundaries.py`, unit tests for the 8 adapters |
| `R4` Adapter `driver.py` merges (6 remaining engines + collision fixes), `spanner/farmhash.py`, external root callers, `db/` verification | `ch03:t04` | `db/adapters/{postgres,db2,duckdb,spanner,redis,valkey}/driver.py`, `spanner/farmhash.py`, `framework/{queues/backends/*,database.py}`, `cache/*`, `extensions/{sqlspec,django}/*`, `tests/unit/db/test_import_boundaries.py` | Rewrite script zero-stale check, Ruff, Mypy, `test_import_boundaries.py`, `tests/unit/db` |

## 5. Implementation Plan

- [x] [430941d] `ch03:t01` — Consolidate `db/driver/` RESP and queue modules, split `_gcp.py`, merge `_rows.py` into `arrow.py`, rename `staging.py`, and promote `apply_dialect_metadata` and `cached_pid` (`tasks/t01-driver-consolidation-and-symbols.md`)
- [x] [430941d] `ch03:t02` — Merge `db/dialer/` and cloud auth modules into `db/cloud/`, relocate token provider exports to `vertebra.db.cloud`, and switch `extensions/sqlspec` callers (`tasks/t02-db-cloud-consolidation.md`)
- [x] [430941d] `ch03:t03` — Merge `_base.py`, `_sync.py`, and `_async.py` into `driver.py` across `bigquery`, `databricks`, `mongodb`, `mssql`, `mysql`, `oracle`, `sqlite`, and `sybase` (`tasks/t03-adapter-driver-merges-batch-a.md`)
- [x] [430941d] `ch03:t04` — Merge remaining 6 adapter drivers (`postgres`, `db2`, `duckdb`, `spanner`, `redis`, `valkey`), rename `spanner/farmhash.py`, switch outside callers to package roots, and verify `db/` (`tasks/t04-adapter-driver-merges-batch-b-and-callers.md`)

### Chapter Check

```bash
uv run --no-sync ruff check src/py tools && uv run --no-sync mypy src/py/vertebra tools && uv run --no-sync pytest src/py/tests/unit/test_import_boundaries.py src/py/tests/unit/db -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

Chapter 03 is `status: draft` and `state: planned`, waiting on `ch02-framework`. Four sequential tasks (`ch03:t01` -> `ch03:t02` -> `ch03:t03` -> `ch03:t04`) cover every `db/` file move, module merge, symbol promotion, and external root-import switch before `ch04-support` starts.
