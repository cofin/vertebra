---
type: Task
id: "ch05-sqlspec:t10"
chapter_id: ch05-sqlspec
title: "Share ADK twin members: BigQuery, Spanner"
description: "Move no-I/O members duplicated across the BigQuery, Spanner Sync/Async ADK stores into each engine's existing SQL mixins."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t06"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk.py::BigQuerySyncADKStore"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py::SpannerSyncADKStore"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::AdapterSyncADKStore"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
estimated_loc: 600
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
commit: 101bbbe9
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

# Share ADK twin members: BigQuery, Spanner

## Objective & Scope Boundary

Continue scout finding 1 [^scout] for BigQuery, Spanner. Each engine's Sync and Async stores keep only I/O methods. Class: `equivalent`. Requirement: R3.

## Bounded Read Manifest

- `adapters/bigquery/adk.py::_BigQueryADKSessionMixin`, `::_BigQueryADKMemoryMixin`, `::_BigQueryADKArtifactMixin`
- `adapters/spanner/adk.py::_SpannerADKSessionMixin`, `::_SpannerADKMemoryMixin`, `::_SpannerADKArtifactMixin`
- The six Sync/Async store classes per engine in `adapters/bigquery/adk.py`, `adapters/spanner/adk.py`.
- `_adk.py` core bases from t06.

## Contracts & Edge Cases

- Root decision: share members that perform no I/O through a common base. No code generation and no thread offload [^root-spec].
- No-I/O members are statement plans (`*_sql_and_params`), DDL builders, row decoders, settings and table-name setup, and argument validation.
- I/O members stay on the Sync and Async classes: anything that opens `provide_session`, calls `execute`, `select*`, `commit`, or awaits.
- Public class names and their MRO roots (`BaseSyncADKStore`, `BaseAsyncADKStore`, and the memory and artifact bases) stay unchanged.
- Duplicated `__init__` bodies become one `_init_common(...)` on the shared base, called from each twin `__init__`.
- SQL and DDL text stays engine-specific (chapter keep list).

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Store behavior | BigQuery, Spanner session, memory, and artifact tests | Same pass count as before |
| Twin diff | Normalised diff of each Sync/Async pair | Only I/O methods differ |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  -q --tb=short
```

## Acceptance Criteria

- Every BigQuery, Spanner Sync/Async store pair differs only in I/O methods.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^adk-base].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
