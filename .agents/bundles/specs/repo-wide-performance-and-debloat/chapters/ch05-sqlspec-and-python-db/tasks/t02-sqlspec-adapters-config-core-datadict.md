---
type: Task
id: "ch05:t02"
chapter_id: ch05-sqlspec-and-python-db
title: "Debloat 12 SQLSpec adapters config, core, and data_dictionary modules"
description: "Apply SQLSpec debloat Streams 1, 2, and 7 across all 12 adapters using declarative derive_pool/replicas (keeping typed __init__ DX), driver/_helpers.py re-exports, and deduplicated data_dictionary twins (net -3,450 to -4,450 LOC)."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch05:t01"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch05-sqlspec-and-python-db/spec.md
  - src/py/vertebra/extensions/sqlspec/driver/config.py
  - src/py/vertebra/extensions/sqlspec/driver/_helpers.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py
files:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/data_dictionary.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
  - src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py
estimated_loc: 3500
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
    title: "Chapter 05 specification and SQLSpec Streams 1, 2, 7"
  - id: sqlspec-audit
    resource: ../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md
    title: "SQLSpec 8-stream non-breaking code reduction breakdown"
  - id: pg-core
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py::map_native_database_exception
    title: "Duplicate map_native_database_exception in postgres core"
  - id: spanner-dict
    resource: repo:src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py
    title: "Spanner sync/async data_dictionary twins"
tags:
  - debloat
  - sqlspec
  - adapters
  - python
  - data-dictionary
---

# Debloat SQLSpec Adapter Config, Core, and Dictionaries

## Objective & Scope Boundary

Deliver SQLSpec non-breaking debloat Streams 1, 2, and 7 (`~-3,450` to `-4,450` LOC) across all 12 adapters' `config.py`, `core.py`, and `data_dictionary.py` modules while preserving every public export, typed `__init__` signature, and SQL dialect behavior[^ch-spec][^sqlspec-audit].

Changes stay strictly inside `adapters/*/{config,core,data_dictionary}.py`. Do not modify `driver.py`, `_typing.py`, `litestar.py`, `events.py`, `reconcile.py`, or `__init__.py`.

## Bounded Read Manifest

- `../spec.md` — Shared `driver/_helpers.py` and declarative `derive_pool` contracts[^ch-spec].
- `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md` — Streams 1, 2, and 7 LOC targets and DX preservation rules[^sqlspec-audit].
- `src/py/vertebra/extensions/sqlspec/driver/config.py` & `driver/_helpers.py` — Shared base methods introduced in `ch05:t01`.
- `src/py/vertebra/extensions/sqlspec/adapters/{postgres,oracle,spanner}/core.py` — 3 duplicated `map_native_database_exception` copies (`228` LOC) and shared helper aliases[^pg-core].
- `src/py/vertebra/extensions/sqlspec/adapters/{spanner,sybase,databricks,datafusion,bigquery,oracle}/data_dictionary.py` — Sync/async data-dictionary twins[^spanner-dict].

## Contracts & Edge Cases

- **Stream 1 — Declarative `config.py` across 12 adapters**: Replace repeated per-adapter `derive_pool()`, replica parser, and pool-key boilerplate with declarative class attributes/hooks inherited from `SyncAdapterConfig`/`AsyncAdapterConfig`. Preserve explicit typed `__init__` signatures on all 24 sync/async adapter config classes so IDE hover and `mypy`/`pyright` ergonomics remain intact[^sqlspec-audit]. Preserve `DataFusionSyncConfig` replica rejection (`supports_read_routing is False`).
- **Stream 2 — Shared `driver/_helpers.py` across 12 `core.py` files**: Replace the 3 duplicate `map_native_database_exception` implementations in `adapters/{postgres,oracle,spanner}/core.py` with 1-line re-exports from `driver/_helpers.py`[^pg-core]. Migrate repeated UTC normalization, row shaping, identifier/table-ref validation, JSON codec, statement-config, and URL helpers to `driver/_helpers.py` while keeping every existing public helper name as a 1-line alias in each adapter's `core.py` so external imports and `adapters/*/driver.py` continue working without change.
- **Stream 7 — Sync/async `data_dictionary.py` twins**: Factor shared SQL query builders, version parsing, and row/metadata normalization into pure sync/async base mixins across the 12 `data_dictionary.py` modules (focusing on `Spanner`, `Sybase`, `Databricks`, `DataFusion`, `BigQuery`, and `Oracle`) while keeping every sync/async method signature and dialect-specific SQL intact[^spanner-dict].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Adapter config instantiation, `derive_pool`, and replica parsing | `adapters/test_adapter_contract.py` | All 12 adapters instantiate with typed kwargs, `derive_pool` preserves overrides without mutation, and zero-replica configs have `supports_read_routing is False` |
| Public `core.py` aliases & `map_native_database_exception` | `adapters/test_adapter_contract.py`, `adapters/test_postgres_compiler.py` | All existing `adapters/*/core.py` public exports resolve identically and map native DB exceptions without drift |
| Sync/async data-dictionary queries & metadata parsing | `test_data_dictionary.py` | All 12 adapters' sync/async `data_dictionary` implementations return identical version, table, column, and index metadata |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters && \
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py && \
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py -q --tb=short
```

## Acceptance Criteria

- [ ] All 12 adapters' `config.py` use declarative `derive_pool`/replica specs while keeping typed `__init__` signatures intact.
- [ ] All 12 adapters' `core.py` delegate shared helpers and `map_native_database_exception` to `driver/_helpers.py` via 1-line public aliases.
- [ ] Sync/async `data_dictionary.py` twins share pure SQL/normalization mixins across all 12 adapters.
- [ ] Scoped `ruff`, `mypy`, and `pytest` exit 0 with net `-3,450` to `-4,450` LOC saved across Streams 1, 2, and 7.

[^ch-spec]: `../spec.md`
[^sqlspec-audit]: `../../../research/sqlspec-perf-debloat-and-polyglot-surfaces_20261219.md`
[^pg-core]: `src/py/vertebra/extensions/sqlspec/adapters/postgres/core.py::map_native_database_exception`
[^spanner-dict]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py`
