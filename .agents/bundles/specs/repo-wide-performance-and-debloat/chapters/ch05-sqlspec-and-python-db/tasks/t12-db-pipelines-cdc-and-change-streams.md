---
type: Task
id: "ch05:t12"
chapter_id: ch05-sqlspec-and-python-db
title: "Fix ChangeFeed lock I/O and pipeline savepoint collisions, and consolidate 9 pipelines and 6 change streams"
description: "Move ChangeFeed.publish_event spill ObjectStore.put() outside _id_lock, fix hardcoded pipeline savepoint collisions, and consolidate 9 SQL pipeline.py clones and 6 change_stream.py implementations into shared db/driver bases (net -4,000 to -5,200 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/db/cdc.py
  - src/py/vertebra/db/adapters/mysql/pipeline.py
  - src/py/vertebra/db/adapters/mssql/pipeline.py
  - src/py/vertebra/db/adapters/duckdb/pipeline.py
  - src/py/vertebra/db/adapters/mysql/change_stream.py
  - src/py/vertebra/db/adapters/mssql/change_stream.py
  - src/py/vertebra/db/adapters/postgres/change_stream.py
files:
  - src/py/vertebra/db/cdc.py
  - src/py/vertebra/db/driver/pipeline.py
  - src/py/vertebra/db/driver/change_stream.py
  - src/py/vertebra/db/adapters/bigquery/pipeline.py
  - src/py/vertebra/db/adapters/databricks/pipeline.py
  - src/py/vertebra/db/adapters/db2/pipeline.py
  - src/py/vertebra/db/adapters/duckdb/pipeline.py
  - src/py/vertebra/db/adapters/mssql/pipeline.py
  - src/py/vertebra/db/adapters/mysql/pipeline.py
  - src/py/vertebra/db/adapters/oracle/pipeline.py
  - src/py/vertebra/db/adapters/sqlite/pipeline.py
  - src/py/vertebra/db/adapters/sybase/pipeline.py
  - src/py/vertebra/db/adapters/mongodb/change_stream.py
  - src/py/vertebra/db/adapters/mssql/change_stream.py
  - src/py/vertebra/db/adapters/mysql/change_stream.py
  - src/py/vertebra/db/adapters/oracle/change_stream.py
  - src/py/vertebra/db/adapters/postgres/change_stream.py
  - src/py/vertebra/db/adapters/spanner/change_stream.py
tests:
  - src/py/tests/unit/db/test_cdc_and_pipelines.py
  - src/py/tests/unit/db/adapters/duckdb/test_pipeline.py
  - src/py/tests/unit/db/adapters/mssql/test_pipeline.py
  - src/py/tests/unit/db/adapters/oracle/test_pipeline.py
  - src/py/tests/unit/db/adapters/mongodb/test_change_stream.py
  - src/py/tests/unit/db/adapters/mssql/test_change_stream.py
  - src/py/tests/unit/db/adapters/mysql/test_change_stream.py
  - src/py/tests/unit/db/adapters/oracle/test_change_stream.py
  - src/py/tests/unit/db/adapters/postgres/test_change_stream.py
  - src/py/tests/unit/db/adapters/spanner/test_change_stream.py
estimated_loc: 4600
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
    title: "Chapter 05 specification and Requirement R5.12"
  - id: db-cdc
    resource: repo:src/py/vertebra/db/cdc.py::ChangeFeed
    title: "ChangeFeed.publish_event blocking spill store I/O under _id_lock"
  - id: mysql-pipe
    resource: repo:src/py/vertebra/db/adapters/mysql/pipeline.py
    title: "MySQL pipeline hardcoded _vtb_mysql_pipe savepoint collision"
  - id: mssql-pipe
    resource: repo:src/py/vertebra/db/adapters/mssql/pipeline.py
    title: "MSSQL pipeline queued operation and savepoint scaffolding"
  - id: mysql-cs
    resource: repo:src/py/vertebra/db/adapters/mysql/change_stream.py
    title: "MySQL change stream checkpointing and polling base"
  - id: pg-cs
    resource: repo:src/py/vertebra/db/adapters/postgres/change_stream.py
    title: "PostgreSQL change stream checkpointing and lifecycle"
tags:
  - performance
  - debloat
  - database
  - cdc
  - pipelines
  - change-streams
---

# Harden ChangeFeed and Consolidate Pipelines and Streams

## Objective & Scope Boundary

Eliminate lock-held `ObjectStore.put()` I/O in `ChangeFeed.publish_event`, fix nested pipeline savepoint collisions, consolidate the 9 duplicated SQL `pipeline.py` clones and 6 `change_stream.py` implementations into shared bases (`-4,000` to `-5,200` LOC), and create the new regression test module `src/py/tests/unit/db/test_cdc_and_pipelines.py`[^ch-spec].

Changes stay strictly inside `db/cdc.py`, new `db/driver/{pipeline,change_stream}.py`, the 9 listed `adapters/*/pipeline.py` files (do NOT touch `postgres`, `spanner`, or `mongodb` `pipeline.py`), the 6 `adapters/*/change_stream.py` files, and the listed test modules (including new `test_cdc_and_pipelines.py`).

## Bounded Read Manifest

- `../spec.md` — Requirement R5.12 and shared pipeline/change-stream base contracts[^ch-spec].
- `src/py/vertebra/db/cdc.py::ChangeFeed.publish_event` — Inspect spill path holding `self._id_lock` across `self._store.put(spill_key, encoded)`[^db-cdc].
- `src/py/vertebra/db/adapters/{bigquery,databricks,db2,duckdb,mssql,mysql,oracle,sqlite,sybase}/pipeline.py` — Inspect shared `_XPipelineBase`, `SyncXPipeline`, `AsyncXPipeline`, `src/py/vertebra/db/adapters/mysql/pipeline.py::SyncMySQLPipeline._begin_scope`, `AsyncMySQLPipeline._begin_scope` (hardcoded `_vtb_mysql_pipe`), and `src/py/vertebra/db/adapters/mssql/pipeline.py::_MSSQLPipelineBase.__init__` (`_savepoint_seq`)[^mysql-pipe][^mssql-pipe].
- `src/py/vertebra/db/adapters/{mongodb,mssql,mysql,oracle,postgres,spanner}/change_stream.py` — Inspect duplicated checkpoint persistence, backoff polling, cursor lifecycle, and `ChangeFeed` publishing[^mysql-cs][^pg-cs].

## Contracts & Edge Cases

- **`ChangeFeed.publish_event` lock-free spill I/O (`src/py/vertebra/db/cdc.py::ChangeFeed.publish_event`)**: Allocate `event_id` under `self._id_lock` (and release the lock BEFORE running `self._store.put(spill_key, encoded)`), construct `wire_envelope` and `evt` outside the lock, then re-acquire `self._id_lock` briefly only to update `_spill_store` (when `self._store is None`), append `evt` to `_history`, and snapshot `listeners`[^db-cdc]. If `self._store.put()` raises, neither `_history` nor listeners see the failed event.
- **Shared SQL pipeline base & unique savepoints (`db/driver/pipeline.py`, 9 `adapters/*/pipeline.py`)**: Extract `_SQLPipelineBase`, `_SyncSQLPipelineBase`, and `_AsyncSQLPipelineBase` into `db/driver/pipeline.py` handling operation queuing (`execute`, `execute_many`, `select`, etc.), context entry/exit, delayed-commit transaction vs savepoint lifecycle, and rollback/release cleanup. Replace hardcoded `"_vtb_mysql_pipe"` (`src/py/vertebra/db/adapters/mysql/pipeline.py::SyncMySQLPipeline._begin_scope` / `AsyncMySQLPipeline._begin_scope`) and per-instance `_savepoint_seq = 0` (`src/py/vertebra/db/adapters/mssql/pipeline.py::_MSSQLPipelineBase.__init__`, which still collides across two nested pipeline instances on the same driver!) with a shared monotonic atomic/locked counter (`_next_pipeline_savepoint_name(prefix)`) or driver-scoped `savepoint()` sequence so nested pipelines NEVER collide[^mysql-pipe][^mssql-pipe]. Keep every `Sync<Engine>Pipeline` / `Async<Engine>Pipeline` class name, method signature, and engine-specific option intact.
- **Shared change-stream base (`db/driver/change_stream.py`, 6 `adapters/*/change_stream.py`)**: Extract shared checkpoint store protocols/base helpers, exponential backoff polling loop, pause/resume/close lifecycle, and `ChangeFeed` envelope dispatch into `db/driver/change_stream.py`, refactoring all 6 adapters (`mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `spanner`) to inherit shared mechanics while preserving engine-specific wire protocols (MongoDB resume tokens, PG logical replication/LSN, MySQL binlog/GTID, MSSQL CDC/CT, Oracle CQN/LogMiner, Spanner change streams) and all public exports[^mysql-cs][^pg-cs].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| `ChangeFeed.publish_event` concurrent spill I/O | `test_cdc_and_pipelines.py` (new test module to create) | Blocking `store.put()` executes with `_id_lock` unlocked so concurrent non-spilled publishes proceed without blocking; failed `put()` does not pollute `_history` |
| Nested MySQL & MSSQL pipelines on one active transaction | `test_cdc_and_pipelines.py` (new test module to create), `mssql/test_pipeline.py` | Nested pipelines generate distinct savepoint names and roll back inner pipeline independently of outer pipeline |
| Consolidated SQL pipelines across all 9 engines | `duckdb/test_pipeline.py`, `mssql/test_pipeline.py`, `oracle/test_pipeline.py`, `test_cdc_and_pipelines.py` (new) | Queued operations commit on clean exit and roll back on error with identical public APIs |
| All 6 consolidated change streams | `adapters/{mongodb,mssql,mysql,oracle,postgres,spanner}/test_change_stream.py` | Checkpointing, backoff polling, resume, and CDC event delivery pass unchanged |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/cdc.py src/py/vertebra/db/driver/pipeline.py src/py/vertebra/db/driver/change_stream.py src/py/vertebra/db/adapters/*/pipeline.py src/py/vertebra/db/adapters/*/change_stream.py && \
uv run --no-sync mypy src/py/vertebra/db/cdc.py src/py/vertebra/db/driver/pipeline.py src/py/vertebra/db/driver/change_stream.py src/py/vertebra/db/adapters/mysql/pipeline.py src/py/vertebra/db/adapters/mssql/pipeline.py && \
uv run --no-sync pytest src/py/tests/unit/db/test_cdc_and_pipelines.py src/py/tests/unit/db/adapters/duckdb/test_pipeline.py src/py/tests/unit/db/adapters/mssql/test_pipeline.py src/py/tests/unit/db/adapters/oracle/test_pipeline.py src/py/tests/unit/db/adapters/mongodb/test_change_stream.py src/py/tests/unit/db/adapters/mssql/test_change_stream.py src/py/tests/unit/db/adapters/mysql/test_change_stream.py src/py/tests/unit/db/adapters/oracle/test_change_stream.py src/py/tests/unit/db/adapters/postgres/test_change_stream.py src/py/tests/unit/db/adapters/spanner/test_change_stream.py -q --tb=short
```

## Acceptance Criteria

- [ ] `ChangeFeed.publish_event` performs `ObjectStore.put()` outside `self._id_lock`.
- [ ] Nested pipelines generate globally unique savepoint names with zero collisions on MySQL, MSSQL, and sibling SQL engines.
- [ ] 9 SQL `pipeline.py` clones and 6 `change_stream.py` implementations inherit shared bases in `db/driver/{pipeline,change_stream}.py` with zero public API changes.
- [ ] New test module `src/py/tests/unit/db/test_cdc_and_pipelines.py` is created, and scoped `ruff`, `mypy`, and all 10 pytest suites exit 0.

[^ch-spec]: `../spec.md`
[^db-cdc]: `src/py/vertebra/db/cdc.py::ChangeFeed`
[^mysql-pipe]: `src/py/vertebra/db/adapters/mysql/pipeline.py`
[^mssql-pipe]: `src/py/vertebra/db/adapters/mssql/pipeline.py`
[^mysql-cs]: `src/py/vertebra/db/adapters/mysql/change_stream.py`
[^pg-cs]: `src/py/vertebra/db/adapters/postgres/change_stream.py`
