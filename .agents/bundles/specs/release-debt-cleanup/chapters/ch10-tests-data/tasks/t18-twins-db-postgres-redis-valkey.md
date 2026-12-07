---
type: Task
id: "ch10-tests-data:t18"
chapter_id: ch10-tests-data
title: "Parametrize Postgres, Redis, and Valkey twin tests"
description: "Merge sync and async twin tests in Postgres and Redis/Valkey db test files and deduplicate nested Redis/Valkey fake classes."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t10"
  - "ch10-tests-data:t11"
  - "ch10-tests-data:t13"
  - "ch10-tests-data:t14"
  - "ch10-tests-data:t16"
read_set:
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
tests:
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
estimated_loc: 900
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: b906b97e
last_reviewed_commit: bc69d87d
verification_evidence: "Postgres, Redis, and Valkey twins parametrized and fakes collapsed (-1265 lines); 2843 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: b906b97e
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
tags:
  - tests
  - database
  - parametrize
---

# Parametrize Postgres, Redis, and Valkey twin tests

## Objective & Scope Boundary

Merge sync and async twin tests in the Postgres and Redis/Valkey test suites, and collapse duplicated nested Redis/Valkey fake classes into module-level definitions[^scout]. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- All 7 Postgres and Redis/Valkey test files listed in `files:`
- Chapter spec section 2.2 twin rules[^chapter-spec]

## Contracts & Edge Cases

- Merge each `test_sync_<x>`/`test_async_<x>` pair into one `@pytest.mark.anyio` test `test_<x>` parametrized over `mode` using `tests.unit.db._doubles.settle(mode, ...)` per chapter spec section 2.2.
- Keep pairs separate when their assertions differ or when a sync context-manager adapter would exceed the duplicated body.
- Find candidates with `grep -nE '^(async )?def test_(a)?sync_' <file>`.
- In `test_redis_valkey_driver.py` and `test_redis_valkey_resp3.py`, collapse `_FakeValkeyClientConfig` (4 nested copies), `_FakeValkeyModule` (3), `_FakeAsyncValkeyClient` (3), `_FakeAsyncRedisClient` (3), `_FakeValkeyClient`, `_FakeRedisClient`, and `_FakeRedisModule` into one module-level class each, and parametrize Redis-vs-Valkey duplicates over an `engine` parameter.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Same cases | Merged tests | Case count preserved. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_adapters.py src/py/tests/unit/db/test_postgres_native_adapter_arrow.py src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py src/py/tests/unit/db/test_postgres_native_arrow_streams.py src/py/tests/unit/db/test_postgres_native_queries.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py -q --tb=short -n auto
```

## Acceptance Criteria

- No mergeable twin pair remains in the 7 listed files, and each Redis/Valkey fake class is defined once.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
