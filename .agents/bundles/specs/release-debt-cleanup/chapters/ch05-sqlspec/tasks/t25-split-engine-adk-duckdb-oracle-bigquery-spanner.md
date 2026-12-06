---
type: Task
id: "ch05-sqlspec:t25"
chapter_id: ch05-sqlspec
title: "Split engine adk.py: DuckDB, Oracle, BigQuery, Spanner"
description: "Pure move of adapters/<engine>/adk.py into adk/{__init__,session,memory,artifact}.py for duckdb, oracle, bigquery, spanner."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t23"
read_set:
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py
files:
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/session.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk/artifact.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 2000
plan_revision: 2
plan_commit: a75234db
state_revision: 3
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T23:05:00Z"
last_verified_commit: 234bd468
last_reviewed_commit: 234bd468
verification_evidence: "Dual review remediated at 234bd468: ruff/mypy/pyright 0 errors across 136 files; 1,965 passed in 43.95s; provider/_sync.py and provider/_async.py aligned; review_setup validate exit 0"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T23:05:00Z"
commit: a41b5563
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - sqlspec
  - cleanup
  - adk
  - layout
---

# Split engine adk.py: DuckDB, Oracle, BigQuery, Spanner

## Objective & Scope Boundary

Apply the engine `adk.py` split from scout section 3 [^scout]. Pure move. Class: `equivalent`. Requirement: R6.

## Bounded Read Manifest

- The four engine `adk.py` files after t11.

## Contracts & Edge Cases

- `adk/session.py`: session SQL mixin, DDL helpers, and session stores. `adk/memory.py` and `adk/artifact.py` likewise.
- `adk/__init__.py` re-exports every public name the old module defined, including the `*ADKConfig` TypedDicts, so `vertebra.extensions.sqlspec.adapters.<engine>.adk.<Name>` and the engine `__init__` lazy maps keep working.
- Module helpers used by one section move into that section; helpers used by two or more go in `adk/__init__.py` above the re-exports or in `_adk/_exec.py` when engine-neutral.
- No logic edits.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Public paths | `from vertebra.extensions.sqlspec.adapters.<engine>.adk import <Store>` | Resolves |
| Behavior | Full ADK test set | Same pass count as before |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  -q --tb=short
```

## Acceptance Criteria

- No engine `adk.py` module file remains for these engines.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^layout-pattern].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
