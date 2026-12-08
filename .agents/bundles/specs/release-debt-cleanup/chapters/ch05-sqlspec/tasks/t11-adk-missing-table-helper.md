---
type: Task
id: "ch05-sqlspec:t11"
chapter_id: ch05-sqlspec
title: "Fold ADK missing-table handlers into one helper"
description: "Replace repeated try/except blocks that return a default when the ADK table is absent with one sync and one async method decorator in _adk.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t07"
  - "ch05-sqlspec:t08"
  - "ch05-sqlspec:t09"
  - "ch05-sqlspec:t10"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk.py::_ADKAdapterHooksMixin._is_table_missing"
  - src/py/vertebra/extensions/sqlspec/_litestar.py
files:
  - src/py/vertebra/extensions/sqlspec/_adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/mysql/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/adk.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 220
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
commit: be62a3d9
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: adk-base
    resource: src/py/vertebra/extensions/sqlspec/_adk/__init__.py
    title: "Shared ADK store bases and helpers"
  - id: litestar-base
    resource: src/py/vertebra/extensions/sqlspec/_litestar.py
    title: "Shared Litestar session store base"
tags:
  - sqlspec
  - cleanup
  - adk
  - duplication
---

# Fold ADK missing-table handlers into one helper

## Objective & Scope Boundary

Remove the ADK part of scout finding 15 [^scout]. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- Every `except Exception as exc: if self._is_table_missing(exc): return <default>; raise` block in `_adk.py` and `adapters/*/adk.py` (`git grep -n "_is_table_missing" src/py/vertebra/extensions/sqlspec`).

## Contracts & Edge Cases

- Add `returns_when_table_missing(default)` for sync methods and `returns_when_table_missing_async(default)` for async methods in `_adk.py`. Each calls `self._is_table_missing(exc)` and re-raises otherwise.
- Apply them only where the try block wraps the whole method body. Leave partial-body blocks inline.
- `except BaseException` rollback and re-raise blocks stay (chapter keep list).
- `_litestar.py` stays inline: its session `get` runs per request, and the root spec forbids an extra frame there [^litestar-base].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Absent table | Read on each engine before DDL | Same default value as before |
| Other error | Driver raises a non-missing-table error | Error propagates unchanged |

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

- No whole-body missing-table try/except remains in ADK store files.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^adk-base].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
[^litestar-base]: `src/py/vertebra/extensions/sqlspec/_litestar.py` — Shared Litestar session store base.
