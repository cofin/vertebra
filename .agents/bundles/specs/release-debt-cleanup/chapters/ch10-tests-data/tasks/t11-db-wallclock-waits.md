---
type: Task
id: "ch10-tests-data:t11"
chapter_id: ch10-tests-data
title: "Replace wall-clock waits in db tests"
description: "Swap ordering sleeps in loopback servers and async tests for events."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t01"
read_set:
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_cancel.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_cancel.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_sqlite_driver.py
tests:
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_cancel.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_sqlite_driver.py
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: c9a2ea9f
last_reviewed_commit: bc69d87d
verification_evidence: "DB wall-clock ordering waits replaced with event synchronization; 515 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: c9a2ea9f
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
  - id: test-strength
    resource: .agents/skills/review-core/references/test-strength.md
    title: "Strong and weak test criteria"
tags:
  - tests
  - database
  - timing
---

# Replace wall-clock waits in db tests

## Objective & Scope Boundary

Replace sleeps that wait for another thread or task to reach a state with `threading.Event` or `asyncio.Event` waits[^test-strength]. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_postgres_native_queries.py`
- `src/py/tests/unit/db/test_postgres_native_pools.py`
- `src/py/tests/unit/db/test_postgres_native_cancel.py`
- `src/py/tests/unit/db/test_async_broker_lease.py`
- `src/py/tests/unit/db/test_redis_valkey_driver.py`
- `src/py/tests/unit/db/test_redis_valkey_resp3.py`
- `src/py/tests/unit/db/test_spanner_queue_and_cdc.py`
- `src/py/tests/unit/db/test_sqlite_driver.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- In `test_postgres_native_queries.py::test_sync_cursor_timeout_matches_client_query`, `::test_sync_single_call_timeout_and_server_error`, and `::test_async_single_call_errors_and_timeout`, the loopback `_serve` waits on an event the test sets after the client timeout, bounded by `wait(timeout=5.0)`, instead of `time.sleep(0.3)`.
- Audit every `time.sleep(` and `asyncio.sleep(0.<n>)` in the listed files. An ordering wait becomes an event. A sleep inside a fake that simulates latency, or a poll loop with a deadline, stays.
- `asyncio.sleep(0)` yields stay.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Timeout parity | Cursor and client query time out | Same exception type; server thread exits via the event. |
| No ordering sleeps | `git grep -n 'time.sleep(0.3)' src/py/tests/unit/db` | No hits. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_queries.py src/py/tests/unit/db/test_postgres_native_pools.py src/py/tests/unit/db/test_postgres_native_cancel.py src/py/tests/unit/db/test_async_broker_lease.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/db/test_redis_valkey_resp3.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_sqlite_driver.py -q --tb=short -n auto
```

## Acceptance Criteria

- No db test orders threads or tasks with a wall-clock sleep.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria.
