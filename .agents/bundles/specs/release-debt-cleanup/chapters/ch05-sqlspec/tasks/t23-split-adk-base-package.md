---
type: Task
id: "ch05-sqlspec:t23"
chapter_id: ch05-sqlspec
title: "Split _adk.py into a private package"
description: "Pure move of _adk.py into _adk/{__init__,session,memory,artifact,_exec}.py and removal of private _Base* names from __all__."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t11"
read_set:
  - src/py/vertebra/extensions/sqlspec/_adk.py
files:
  - src/py/vertebra/extensions/sqlspec/_adk.py
  - src/py/vertebra/extensions/sqlspec/_adk/__init__.py
  - src/py/vertebra/extensions/sqlspec/_adk/session.py
  - src/py/vertebra/extensions/sqlspec/_adk/memory.py
  - src/py/vertebra/extensions/sqlspec/_adk/artifact.py
  - src/py/vertebra/extensions/sqlspec/_adk/_exec.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 1300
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
commit: 9d506b2a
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
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - sqlspec
  - cleanup
  - adk
  - layout
---

# Split _adk.py into a private package

## Objective & Scope Boundary

Apply the `_adk.py` split from scout section 3 [^scout]. Pure move; no logic edits. Class: `equivalent`. Requirement: R6.

## Bounded Read Manifest

- `_adk.py` after t11.

## Contracts & Edge Cases

- `_adk/_exec.py`: module helpers (`adk_settings`, `resolve_json_codecs`, `adk_bind_args`, `rows_affected`, `validate_event_scope`, `is_renewal_requested`, the missing-table decorators) and `_ADKAdapterHooksMixin`.
- `_adk/session.py`, `memory.py`, `artifact.py`: the matching core bases and Sync/Async/Cloud stores.
- `_adk/__init__.py` re-exports the names engine modules import, so `from vertebra.extensions.sqlspec._adk import X` keeps working.
- Drop `_BaseAsyncADKArtifactStore`, `_BaseAsyncADKMemoryStore`, `_BaseSyncADKArtifactStore`, `_BaseSyncADKMemoryStore` from `__all__`; no engine imports them.
- The `ensure_module(..., package="google-adk")` block moves intact to the module that uses it. No function-local imports.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Imports | Every engine `adk.py` import of `_adk` | Resolves |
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

- `_adk.py` no longer exists; `git diff --stat -M` shows moves.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^adk-base], [^layout-pattern].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
