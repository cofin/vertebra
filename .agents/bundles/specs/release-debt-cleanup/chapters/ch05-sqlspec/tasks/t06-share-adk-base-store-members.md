---
type: Task
id: "ch05-sqlspec:t06"
chapter_id: ch05-sqlspec
title: "Share no-I/O members of ADK base twins"
description: "Move statement plans, DDL, decoding, and setup shared by the Adapter Sync/Async session, memory, artifact, and Cloud artifact stores into per-kind bases in _adk.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t05"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk.py::AdapterSyncADKArtifactStore"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::AdapterAsyncADKArtifactStore"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::AdapterSyncADKStore"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::AdapterAsyncADKStore"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::CloudSyncADKArtifactStore"
files:
  - src/py/vertebra/extensions/sqlspec/_adk.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 500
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
commit: 3e25fbb6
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
tags:
  - sqlspec
  - cleanup
  - adk
  - sync-async
---

# Share no-I/O members of ADK base twins

## Objective & Scope Boundary

Start scout finding 1 [^scout] in `_adk.py`. Each store kind gets one private core base holding its no-I/O members; the Sync and Async classes keep only I/O. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `_adk.py::_ADKAdapterHooksMixin` and the eight Adapter and Cloud store classes listed in `read_set`, plus `AdapterSyncADKMemoryStore` and `AdapterAsyncADKMemoryStore`.

## Contracts & Edge Cases

- Root decision: share members that perform no I/O through a common base. No code generation and no thread offload [^root-spec].
- No-I/O members are statement plans (`*_sql_and_params`), DDL builders, row decoders, settings and table-name setup, and argument validation.
- I/O members stay on the Sync and Async classes: anything that opens `provide_session`, calls `execute`, `select*`, `commit`, or awaits.
- Public class names and their MRO roots (`BaseSyncADKStore`, `BaseAsyncADKStore`, and the memory and artifact bases) stay unchanged.
- Duplicated `__init__` bodies become one `_init_common(...)` on the shared base, called from each twin `__init__`.
- Add `_ADKSessionStoreCore`, `_ADKMemoryStoreCore`, and `_ADKArtifactStoreCore` in `_adk.py`, each deriving from `_ADKAdapterHooksMixin`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| All engines | Full ADK test set | Same pass count as before |
| MRO | `issubclass(PostgresSyncADKStore, BaseSyncADKStore)` | True |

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

- A line diff of each Adapter Sync/Async pair after name normalisation shows only I/O methods.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^adk-base].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
