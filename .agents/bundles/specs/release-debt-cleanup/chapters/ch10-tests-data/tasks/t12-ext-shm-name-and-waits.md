---
type: Task
id: "ch10-tests-data:t12"
chapter_id: ch10-tests-data
title: "Fix fixed SHM name and extension waits"
description: "Give the fast-path SHM segment a unique name and swap ordering sleeps for events in extension tests."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t03"
  - "ch10-tests-data:t09"
read_set:
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
tests:
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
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
last_verified_commit: f75c54fe
last_reviewed_commit: bc69d87d
verification_evidence: "Extension fixed SHM name replaced with unique_shm_name and ordering waits replaced; 684 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: f75c54fe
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
  - extensions
  - timing
---

# Fix fixed SHM name and extension waits

## Objective & Scope Boundary

Remove the shared fixed SHM segment name and ordering sleeps from extension tests[^test-strength]. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py`
- `src/py/tests/unit/extensions/test_shm_lease_broker.py`
- `src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py`
- `src/py/tests/unit/extensions/test_litestar_plugin.py`
- `src/py/tests/unit/extensions/test_data_storage_integrations.py`
- `src/py/tests/unit/extensions/test_worker_lanes.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- In `test_gcp_adapters_and_sqlalchemy.py::test_fastpath_zero_copy_arrow_cursor_and_streaming_storage`, name the segment `f"/vtb-test-fastpath-{os.getpid()}-{uuid.uuid4().hex[:8]}"`.
- Audit every `asyncio.sleep(0.<n>)` in the listed files with the rule from `t11`: ordering waits become events; latency fakes and deadline polls stay.
- The multi-process tests in `test_shm_lease_broker.py` keep their real processes and named SHM.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Unique SHM name | Parallel xdist workers | No segment collision. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/extensions/test_data_storage_integrations.py src/py/tests/unit/extensions/test_worker_lanes.py -q --tb=short -n auto
```

## Acceptance Criteria

- `git grep -n '"/vtb-test-fastpath"' src/py/tests` finds nothing.
- No extension test orders tasks with a wall-clock sleep.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-strength]: `.agents/skills/review-core/references/test-strength.md` — Strong and weak test criteria.
