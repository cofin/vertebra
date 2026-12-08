---
type: Task
id: "ch05-sqlspec:t15"
chapter_id: ch05-sqlspec
title: "Share config twin members: Postgres, Oracle, BigQuery, Spanner"
description: "Move no-I/O members duplicated across Sync/Async configs into one per-engine mixin and break up the 138-line Spanner config function."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t14"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py::PostgresSyncConfig"
  - "src/py/vertebra/extensions/sqlspec/adapters/oracle/config.py::OracleSyncConfig"
  - "src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py::SpannerSyncConfig"
  - "src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py::BigQuerySyncConfig"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/postgres/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/oracle/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/config.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/db/test_oracle_adapter.py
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
commit: d8c4d440
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: spanner-config
    resource: src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py
    title: "Spanner SQLSpec configs"
tags:
  - sqlspec
  - cleanup
  - config
  - sync-async
---

# Share config twin members: Postgres, Oracle, BigQuery, Spanner

## Objective & Scope Boundary

Finish scout finding 8 and the `adapters/spanner/config.py` long-function item from scout section 3 [^scout]. Class: `equivalent`. Requirements: R3, R5.

## Bounded Read Manifest

- `PostgresSyncConfig`/`PostgresAsyncConfig`, `OracleSyncConfig`/`OracleAsyncConfig`, `BigQuerySyncConfig`/`BigQueryAsyncConfig`, `SpannerSyncConfig`/`SpannerAsyncConfig` in their `config.py` files.
- The 138-line function that starts near the top of `adapters/spanner/config.py` (scout section 3 names it by line 181; find it with `awk` on function lengths).
- `SpangresSyncConfig` and `SpangresAsyncConfig` stay subclasses.

## Contracts & Edge Cases

- Add one `_<Engine>ConfigMixin` per file, as in t14.
- Split the long Spanner function into named private steps on the owning class. Behavior and argument order stay.
- `_SyncSnapshotAsyncProxy` and `_SyncSpannerAsyncProxy` stay; they are Spanner async bridges, not twins.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Construct | Each config with defaults | Same connection and pool parameters |
| Oracle | `test_oracle_adapter.py` config cases | Pass |
| Spanner | Spanner config from URL and from dict | Same resolved settings |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/db/test_oracle_adapter.py \
  -q --tb=short
```

## Acceptance Criteria

- No function in the four files exceeds 80 lines.
- Normalised diff of each Sync/Async config pair shows only I/O members.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^spanner-config].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^spanner-config]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/config.py` — Spanner SQLSpec configs.
