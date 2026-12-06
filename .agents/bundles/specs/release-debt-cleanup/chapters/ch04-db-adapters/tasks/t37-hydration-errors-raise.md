---
type: Task
id: "ch04-db-adapters:t37"
chapter_id: ch04-db-adapters
title: "Let row and notification hydration errors raise"
description: "Remove the swallow-and-retry ladder in _gcp.hydrate_query_rows and the except-Exception-pass blocks in _resp_notify._hydrate_payload."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: regression_tdd
depends_on:
  - "ch04-db-adapters:t32"
  - "ch04-db-adapters:t33"
  - "ch04-db-adapters:t39"
read_set:
  - "src/py/vertebra/db/adapters/_gcp.py::hydrate_query_rows"
  - src/py/vertebra/db/adapters/_resp_notify.py
files:
  - src/py/vertebra/db/adapters/_gcp.py
  - src/py/vertebra/db/adapters/_resp_notify.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - CHANGELOG.md
tests:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 80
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
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Owner Approval Register and Classification Contract"
tags:
  - adapters
  - errors
  - public-surface
---

# Let row and notification hydration errors raise

## Objective & Scope Boundary

Stop hiding hydration failures. The change is public, so the task waits for PA-31. Class `behavior_change`, public. [^scout-db-adapters] [^chapter-spec] [^root-spec]

## Bounded Read Manifest

- `hydrate_query_rows` after `t12`.
- `_hydrate_payload` after `t23`.

## Contracts & Edge Cases

- `hydrate_query_rows`: when `can_vectorcall_hydrate_schema(schema_type)` is true, return `hydrate_rows_vectorcall(...)` with no `try`; otherwise return `to_schema(...)` with no `try` and no `msgspec.convert`/constructor retry.
- `_hydrate_payload`: decode errors on a change-feed payload raise; a payload without the `b64:` prefix returns raw bytes as today.
- Add tests that a bad schema type and a malformed change-feed payload raise.
- Add one `CHANGELOG.md` entry under the unreleased heading for this change, in the same commit.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Bad schema | schema type that rejects a row | Error raises |
| Plain text payload | `b"hello"` | `b"hello"` |
| Malformed change feed | invalid JSON with change feed set | Error raises |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/_gcp.py src/py/vertebra/db/adapters/_resp_notify.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/_gcp.py src/py/vertebra/db/adapters/_resp_notify.py && uv run --no-sync mypy src/py/vertebra/db/adapters/_gcp.py src/py/vertebra/db/adapters/_resp_notify.py
```

## Acceptance Criteria

- No `except Exception` remains in either function.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Owner Approval Register and Classification Contract.
