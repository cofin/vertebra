---
type: Task
id: "ch05:t13"
chapter_id: ch05-sqlspec-and-python-db
title: "Consolidate DB-API connect args via msgspec.structs.fields, Spanner/MongoDB queues, and remaining DB drivers"
description: "Replace the 320-LOC _SUPPORTED_CONNECT_ARGS_BY_DIALECT table using msgspec.structs.fields, consolidate Spanner and MongoDB queues with shared queue scaffolding, and trim driver boilerplate across spanner, oracle, db2, sybase, and databricks (net ~-4,200 LOC)."
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch05:t08"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/db/dbapi/_async.py
  - src/py/vertebra/db/driver/sql_queue.py
  - src/py/vertebra/db/adapters/spanner/queue.py
  - src/py/vertebra/db/adapters/mongodb/queue.py
  - src/py/vertebra/db/adapters/spanner/driver.py
  - src/py/vertebra/db/adapters/oracle/driver.py
  - src/py/vertebra/db/adapters/db2/driver.py
  - src/py/vertebra/db/adapters/sybase/driver.py
  - src/py/vertebra/db/adapters/databricks/driver.py
files:
  - src/py/vertebra/db/dbapi/_sync.py
  - src/py/vertebra/db/dbapi/_async.py
  - src/py/vertebra/db/driver/sql_queue.py
  - src/py/vertebra/db/adapters/spanner/queue.py
  - src/py/vertebra/db/adapters/mongodb/queue.py
  - src/py/vertebra/db/adapters/spanner/driver.py
  - src/py/vertebra/db/adapters/oracle/driver.py
  - src/py/vertebra/db/adapters/db2/driver.py
  - src/py/vertebra/db/adapters/sybase/driver.py
  - src/py/vertebra/db/adapters/databricks/driver.py
tests:
  - src/py/tests/unit/db/dbapi/test_dbapi.py
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/mongodb/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/db2/test_driver.py
  - src/py/tests/unit/db/adapters/sybase/test_driver.py
  - src/py/tests/unit/db/adapters/databricks/test_driver.py
estimated_loc: 4200
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:58:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 05 specification and Requirement R5.13"
  - id: repo-audit
    resource: ../../../research/repo-wide-performance-and-debloat_20261219.md
    title: "Python db layer debloat audit"
  - id: dbapi-sync
    resource: repo:src/py/vertebra/db/dbapi/_sync.py
    title: "320-LOC hand-maintained _SUPPORTED_CONNECT_ARGS_BY_DIALECT table"
  - id: sql-queue
    resource: repo:src/py/vertebra/db/driver/sql_queue.py
    title: "Shared SQL queue base"
  - id: spanner-queue
    resource: repo:src/py/vertebra/db/adapters/spanner/queue.py
    title: "Spanner sync/async queue implementation"
  - id: mongo-queue
    resource: repo:src/py/vertebra/db/adapters/mongodb/queue.py
    title: "MongoDB sync/async queue implementation"
tags:
  - debloat
  - database
  - dbapi
  - queues
  - python
---

# Consolidate DB-API Args, Queues, and Adapter Drivers

## Objective & Scope Boundary

Complete the Python `db/` layer `-10,570` to `-13,370` LOC non-breaking reduction by replacing the hand-maintained 320-LOC `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` table with dynamic `msgspec.structs.fields` derivation, consolidating `spanner`/`mongodb` queues onto shared queue scaffolding, and trimming duplicated sync/async boilerplate across `dbapi/` and the remaining 5 SQL adapter drivers (`spanner`, `oracle`, `db2`, `sybase`, `databricks`)[^ch-spec][^repo-audit].

Changes stay strictly inside the 10 listed files. Do not modify `postgres`, `sqlite`, `duckdb`, `mysql`, `mssql`, `bigquery`, `mongodb`, `redis`, or `valkey` drivers, nor `db/cloud/`, `db/cdc.py`, `pipeline.py`, or `change_stream.py`.

## Bounded Read Manifest

- `../spec.md` — Requirement R5.13 and zero-breaking-change constraints[^ch-spec].
- `src/py/vertebra/db/dbapi/_sync.py::_SUPPORTED_CONNECT_ARGS_BY_DIALECT` & `src/py/vertebra/db/dbapi/_async.py` — Inspect the hand-maintained dialect connect-arg allowlist and shared cursor/connection validation logic[^dbapi-sync].
- `src/py/vertebra/db/driver/sql_queue.py` — Inspect shared SQL queue primitives (`1,024` LOC)[^sql-queue].
- `src/py/vertebra/db/adapters/spanner/queue.py` (`1,538` LOC) & `adapters/mongodb/queue.py` (`2,026` LOC) — Inspect duplicated sync/async envelope serialization, lease/heartbeat/reap/cancel orchestration, and reservation logic[^spanner-queue][^mongo-queue].
- `src/py/vertebra/db/adapters/{spanner,oracle,db2,sybase,databricks}/driver.py` — Inspect duplicated sync/async cursor wrappers, parameter compilation, and error-mapping boilerplate.

## Contracts & Edge Cases

- **Dynamic `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` via `msgspec.structs.fields` (`db/dbapi/_sync.py`, `_async.py`)**: Derive each dialect's allowed connect kwargs lazily and cached from `{f.name for f in msgspec.structs.fields(config_cls)}` unioned with a tiny explicit set of dialect-only aliases (for example `dsn`, `url`, `timeout` where accepted by DB-API connect helpers) and subtracting internal/disallowed fields if any[^dbapi-sync]. Verify that the derived `frozenset[str]` for EVERY dialect matches every previously accepted connect argument (zero breaking rejections) and still rejects unknown kwargs cleanly. Factor duplicated sync/async DB-API cursor/connection validation helpers between `_sync.py` and `_async.py`.
- **`spanner` & `mongodb` queue consolidation (`sql_queue.py`, `spanner/queue.py`, `mongodb/queue.py`)**: Extract engine-neutral queue record serialization, status transitions, reservation/identity checks, batch claim/ack/nack/heartbeat/reap parameter validation, and sync/async mixin helpers into `sql_queue.py` (or a private queue base exported from it), trimming duplicated sync/async methods in `spanner/queue.py` and `mongodb/queue.py` while keeping Spanner mutations/DML and MongoDB `findOneAndUpdate`/BSON queries and every public class/method intact[^sql-queue][^spanner-queue][^mongo-queue].
- **Remaining 5 SQL adapter drivers (`spanner`, `oracle`, `db2`, `sybase`, `databricks`)**: Reuse `SyncDatabaseDriver`/`AsyncDatabaseDriver` single-row hydration (`ch05:t08`) and factor pure sync/async helper mixins (query validation, bind normalization, cursor option building, error mapping) across each driver pair without altering any public method signature or engine-specific feature.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| DB-API connect arg validation across all dialects | `dbapi/test_dbapi.py` | Dynamically derived `msgspec.structs.fields` allowlists accept every valid dialect kwarg and reject unknown kwargs with `ImproperConfigurationError`/`TypeError` |
| Shared SQL queue base + Spanner & MongoDB queues | `driver/test_sql_queue_base.py`, `spanner/test_queue.py`, `mongodb/test_queue.py` | Enqueue, claim, ack, nack, heartbeat, renew_claims, reap_stale, cancel, and identity reservation pass identically in sync and async modes |
| Consolidated Spanner, Oracle, DB2, Sybase & Databricks drivers | `adapters/{spanner,oracle,db2,sybase,databricks}/test_driver.py` | Sync and async execution, transactions, single-row selects, Arrow exports, and error mapping pass with zero regressions |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/dbapi src/py/vertebra/db/driver/sql_queue.py src/py/vertebra/db/adapters/spanner/queue.py src/py/vertebra/db/adapters/mongodb/queue.py src/py/vertebra/db/adapters/spanner/driver.py src/py/vertebra/db/adapters/oracle/driver.py src/py/vertebra/db/adapters/db2/driver.py src/py/vertebra/db/adapters/sybase/driver.py src/py/vertebra/db/adapters/databricks/driver.py && \
uv run --no-sync mypy src/py/vertebra/db/dbapi src/py/vertebra/db/driver/sql_queue.py src/py/vertebra/db/adapters/spanner/queue.py src/py/vertebra/db/adapters/mongodb/queue.py && \
uv run --no-sync pytest src/py/tests/unit/db/dbapi/test_dbapi.py src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/spanner/test_queue.py src/py/tests/unit/db/adapters/mongodb/test_queue.py src/py/tests/unit/db/adapters/spanner/test_driver.py src/py/tests/unit/db/adapters/oracle/test_driver.py src/py/tests/unit/db/adapters/db2/test_driver.py src/py/tests/unit/db/adapters/sybase/test_driver.py src/py/tests/unit/db/adapters/databricks/test_driver.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_SUPPORTED_CONNECT_ARGS_BY_DIALECT` derives dialect connect arguments dynamically via `msgspec.structs.fields` with full backward compatibility.
- [ ] `spanner/queue.py` and `mongodb/queue.py` delegate shared queue orchestration to common helpers without breaking public signatures.
- [ ] `spanner`, `oracle`, `db2`, `sybase`, and `databricks` drivers eliminate duplicated sync/async boilerplate.
- [ ] Scoped `ruff`, `mypy`, and all 9 pytest suites exit 0.

[^ch-spec]: `../spec.md`
[^repo-audit]: `../../../research/repo-wide-performance-and-debloat_20261219.md`
[^dbapi-sync]: `src/py/vertebra/db/dbapi/_sync.py`
[^sql-queue]: `src/py/vertebra/db/driver/sql_queue.py`
[^spanner-queue]: `src/py/vertebra/db/adapters/spanner/queue.py`
[^mongo-queue]: `src/py/vertebra/db/adapters/mongodb/queue.py`
