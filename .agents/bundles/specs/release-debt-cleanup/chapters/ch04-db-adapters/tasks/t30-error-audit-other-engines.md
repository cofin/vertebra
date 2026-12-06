---
type: Task
id: "ch04-db-adapters:t30"
chapter_id: ch04-db-adapters
title: "Swallowed-error and re-validation audit for other engines"
description: "Apply R2 and internal ValueError/TypeError cuts across bigquery, spanner, duckdb, sqlite, redis, valkey, datafusion, and the shared GCP and RESP modules."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t12"
  - "ch04-db-adapters:t13"
  - "ch04-db-adapters:t17"
  - "ch04-db-adapters:t19"
  - "ch04-db-adapters:t20"
  - "ch04-db-adapters:t22"
  - "ch04-db-adapters:t23"
  - "ch04-db-adapters:t24"
  - "ch04-db-adapters:t27"
  - "ch04-db-adapters:t28"
read_set:
  - src/py/vertebra/db/adapters/bigquery
  - src/py/vertebra/db/adapters/spanner
  - src/py/vertebra/db/adapters/duckdb
  - src/py/vertebra/db/adapters/sqlite
  - src/py/vertebra/db/adapters/redis
  - src/py/vertebra/db/adapters/valkey
  - src/py/vertebra/db/adapters/datafusion
  - src/py/vertebra/db/adapters/_gcp.py
  - src/py/vertebra/db/adapters/_resp_driver.py
  - src/py/vertebra/db/adapters/_resp_notify.py
files:
  - src/py/vertebra/db/adapters/bigquery
  - src/py/vertebra/db/adapters/spanner
  - src/py/vertebra/db/adapters/duckdb
  - src/py/vertebra/db/adapters/sqlite
  - src/py/vertebra/db/adapters/redis
  - src/py/vertebra/db/adapters/valkey
  - src/py/vertebra/db/adapters/datafusion
  - src/py/vertebra/db/adapters/_gcp.py
  - src/py/vertebra/db/adapters/_resp_driver.py
  - src/py/vertebra/db/adapters/_resp_notify.py
tests:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 250
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - errors
  - over-check
---

# Swallowed-error and re-validation audit for other engines

## Objective & Scope Boundary

Finish R2 and R1 for the remaining adapter packages after their logic tasks land. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- The same grep as `t29` over the listed paths, then each hit in context.

## Contracts & Edge Cases

- Visit every `except Exception`, `except BaseException`, `suppress(`, `raise ValueError`, and `raise TypeError` site in the listed packages.
- Delete a swallow when it wraps our own code and is not cancellation-safe cleanup, a user-callback boundary, or a fail-closed auth path.
- Delete a `raise ValueError`/`raise TypeError` that re-checks a value our code produced or a typed internal argument; keep checks on public arguments and wire data.
- A removal that lets a new error reach a public caller is not made here; list the site in `verification_evidence` for a new register row.
- Rewrite docstrings that restate the signature or use puffery into one plain sentence.
- `_gcp.py::hydrate_query_rows` and `_resp_notify.py::_hydrate_payload` swallows stay; `t37` owns them.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Hydration swallow | bad schema type | Unchanged here |
| Close on error | driver close during exception | Original error propagates |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_sqlite_driver.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/adapters/datafusion && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/adapters/datafusion && uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery src/py/vertebra/db/adapters/spanner src/py/vertebra/db/adapters/duckdb src/py/vertebra/db/adapters/sqlite src/py/vertebra/db/adapters/redis src/py/vertebra/db/adapters/valkey src/py/vertebra/db/adapters/datafusion
```

## Acceptance Criteria

- Every remaining swallow in the packages is a keep-list item or a `t37` site.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
