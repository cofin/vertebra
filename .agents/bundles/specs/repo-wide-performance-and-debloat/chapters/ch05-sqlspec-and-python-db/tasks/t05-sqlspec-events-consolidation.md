---
type: Task
id: "ch05:t05"
chapter_id: ch05-sqlspec-and-python-db
title: "Consolidate SQLSpec events backends and AdapterEventQueueStore across 12 adapters"
description: "Execute SQLSpec debloat Stream 5 (-800 to -1,050 LOC) by extracting shared Events backend logic and AdapterEventQueueStore base across events.py and all 12 adapters/*/events.py."
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/extensions/sqlspec/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
files:
  - src/py/vertebra/extensions/sqlspec/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/events.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_events.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_events.py
estimated_loc: 950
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
    title: "Chapter 05 specification and Stream 5 events consolidation"
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec Stream 5 events LOC targets"
  - id: sqlspec-events
    resource: repo:src/py/vertebra/extensions/sqlspec/events.py
    title: "Shared SQLSpec events backends and queue store interfaces"
  - id: oracle-events
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py
    title: "Oracle AQ/events adapter store"
tags:
  - debloat
  - sqlspec
  - events
  - python
---

# Consolidate SQLSpec Events Backends Across Twelve Adapters

## Objective & Scope Boundary

Execute SQLSpec debloat Stream 5 (`-800` to `-1,050` LOC) by consolidating duplicated event-queue store lifecycle, DDL/SQL dispatch, and publish/poll/ack/nack orchestration into `AdapterEventQueueStore` in `events.py` across all 12 `adapters/*/events.py` modules[^ch-spec][^sqlspec-audit].

Changes stay strictly inside `extensions/sqlspec/events.py` and `extensions/sqlspec/adapters/*/events.py`. Do not edit adapter configs, drivers, Litestar stores, or `__init__.py`.

## Bounded Read Manifest

- `../spec.md` — Stream 5 requirements and public export invariance[^ch-spec].
- `src/py/vertebra/extensions/sqlspec/events.py` — Inspect shared table-queue event store and sync/async backend classes[^sqlspec-events].
- `src/py/vertebra/extensions/sqlspec/adapters/{oracle,postgres,spanner}/events.py` — Inspect largest adapter event stores (`1,240`, `746`, `464` LOC) alongside thin dialect stores (`bigquery`, `databricks`, `datafusion`, `db2`, `duckdb`, `mssql`, `mysql`, `sqlite`, `sybase`)[^oracle-events].

## Contracts & Edge Cases

- **Shared `AdapterEventQueueStore` base (`events.py`)**: Extract common table-name validation, pre-formatted event SQL templates, payload JSON serialization, publish/dequeue/ack/nack/purge flows, and sync/async session context helpers into `AdapterEventQueueStore` (with sync and async base variants preserving exact public method signatures)[^sqlspec-events].
- **Native engine features preserved**: Keep PostgreSQL `LISTEN`/`NOTIFY` & `SKIP LOCKED`, Oracle AQ/TxEventQ & continuous query notification, and Spanner change-stream/interleaved queue specializations intact while delegating shared queue/store plumbing to `AdapterEventQueueStore`[^oracle-events].
- **Zero breaking exports**: Preserve every existing public class, factory function, and `__all__` export across `events.py` and all 12 `adapters/*/events.py`.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Core `AdapterEventQueueStore` publish/poll/ack/nack/DDL | `test_events.py` | Sync and async event backends emit, consume, acknowledge, retry, and purge events identically |
| Engine-specific event adapters | `adapters/test_{bigquery,databricks,datafusion,db2,spanner,sybase}_events.py` | Dialect DDL, placeholder styles, and queue operations pass without regression |
| Oracle & Postgres native event hooks | `test_events.py` | Specialized `LISTEN`/`NOTIFY` and Oracle AQ paths remain intact and importable |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/events.py src/py/vertebra/extensions/sqlspec/adapters/*/events.py && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/events.py src/py/vertebra/extensions/sqlspec/adapters/postgres/events.py src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_spanner_events.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_events.py -q --tb=short
```

## Acceptance Criteria

- [ ] `events.py` provides shared `AdapterEventQueueStore` base classes with pre-formatted SQL templates.
- [ ] All 12 `adapters/*/events.py` delegate shared store plumbing without breaking engine-specific features or public exports.
- [ ] Scoped `ruff`, `mypy`, and all 7 event pytest suites exit 0 with `-800` to `-1,050` LOC saved.

[^ch-spec]: `../spec.md`
[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^sqlspec-events]: `src/py/vertebra/extensions/sqlspec/events.py`
[^oracle-events]: `src/py/vertebra/extensions/sqlspec/adapters/oracle/events.py`
