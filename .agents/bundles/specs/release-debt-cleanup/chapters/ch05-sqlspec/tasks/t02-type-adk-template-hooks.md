---
type: Task
id: "ch05-sqlspec:t02"
chapter_id: ch05-sqlspec
title: "Type ADK template hooks and drop ref-cols flag"
description: "Replace TYPE_CHECKING Any hook declarations with typed method stubs, remove cast pass-throughs, and give every artifact SQL builder one signature so _include_ref_cols_kwarg goes away."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t01"
read_set:
  - "src/py/vertebra/extensions/sqlspec/_adk.py::AdapterSyncADKArtifactStore"
  - "src/py/vertebra/extensions/sqlspec/_adk.py::CloudSyncADKArtifactStore"
  - "src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk.py::DuckDBSyncADKArtifactStore"
files:
  - src/py/vertebra/extensions/sqlspec/_adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/adk.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/adk.py
tests:
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 260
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
commit: 246c0e90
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
  - id: duckdb-adk
    resource: src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/__init__.py
    title: "DuckDB ADK stores"
tags:
  - sqlspec
  - cleanup
  - adk
  - typing
---

# Type ADK template hooks and drop ref-cols flag

## Objective & Scope Boundary

Remove scout finding 4 [^scout]. ADK base classes declare their hooks as typed methods, so callers need no `cast` [^adk-base]. Class: `equivalent`. Requirement: R1.

## Bounded Read Manifest

- `_adk.py`: the `if TYPE_CHECKING:` hook blocks in `AdapterSyncADKArtifactStore`, `AdapterAsyncADKArtifactStore`, `AdapterSyncADKMemoryStore`, `AdapterAsyncADKMemoryStore`, `AdapterSyncADKStore`, `AdapterAsyncADKStore`.
- `_adk.py::AdapterSyncADKArtifactStore._resolve_get_artifact_sql` and its async twin.
- `_include_ref_cols_kwarg` in `_adk.py` (`CloudSyncADKArtifactStore`, `CloudAsyncADKArtifactStore`) and `adapters/duckdb/adk.py::DuckDBSyncADKArtifactStore`.
- `_get_artifact_sql_and_params` overrides in `adapters/{duckdb,bigquery,spanner}/adk.py`.

## Contracts & Edge Cases

- Each hook becomes a method on the base with its real signature and a body that raises `NotImplementedError`. Return types name the real tuples, such as `tuple[str, Sequence[Any]]`.
- Delete the `cast("str", ...)` and `cast("tuple[str, Any]", ...)` pass-throughs that only re-type hook results.
- Every `_get_artifact_sql_and_params` accepts `include_ref_cols: bool`. DuckDB and the Cloud stores ignore it by name in the signature. Then delete `_include_ref_cols_kwarg` and the branch in `_resolve_get_artifact_sql`, and inline that helper.
- Hook names and engine overrides keep their names. No public name changes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Artifact read | DuckDB, BigQuery, Spanner, Postgres artifact `load_artifact` | Same rows as before |
| Type check | `pyright src/py/vertebra/extensions/sqlspec` | 0 errors with no new ignores |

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

- `git grep -n "_include_ref_cols_kwarg" src/py` returns nothing.
- No `if TYPE_CHECKING:` block in `_adk.py` declares a hook as `Any`.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^duckdb-adk].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^adk-base]: `src/py/vertebra/extensions/sqlspec/_adk/__init__.py` — Shared ADK store bases and helpers.
[^duckdb-adk]: `src/py/vertebra/extensions/sqlspec/adapters/duckdb/adk/__init__.py` — DuckDB ADK stores.
