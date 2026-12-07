---
type: Task
id: "ch10-tests-data:t09"
chapter_id: ch10-tests-data
title: "Replace broker lease private-detail pins"
description: "Rewrite lease-plan and lease-releaser tests onto broker release counts."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t01"
  - "ch10-tests-data:t03"
read_set:
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_oracle_adapter.py
tests:
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_oracle_adapter.py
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
last_verified_commit: 50cda042
last_reviewed_commit: bc69d87d
verification_evidence: "Broker lease private-detail pins replaced with observable release counts; 348 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 50cda042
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
  - broker
  - private-coupling
---

# Replace broker lease private-detail pins

## Objective & Scope Boundary

Replace tests that inspect `_BrokerLeasePlan` and release-call shapes with assertions on the recording broker's release counts. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_shm_lease_broker.py`
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`
- `src/py/tests/unit/db/test_oracle_adapter.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Rewrite `test_shm_lease_broker.py::test_broker_lease_plan_releases_async_connection_lease_via_release_sync` to drive the public driver and assert one release on the broker double; delete it if a sibling test already asserts that release.
- Rewrite `test_db_unified_driver_contracts.py::test_lease_releaser_invokes_expected_broker_release_shape` the same way.
- Audit assertions on `_cache_hit_state`, `_cache_hit_executor`, `_stmt_cache_enabled`, `_BrokerLeasePlan`, and `_pending_session_attrs` in `test_oracle_adapter.py` with the same rule.
- Keep the real multi-process SHM tests in `test_shm_lease_broker.py`, such as `test_async_broker_cross_process_wake_via_named_shm`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Release count | Driver acquires and releases a lease | Broker double records one release. |
| Cross-process wake | Existing test | Unchanged and passing. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/db/test_db_unified_driver_contracts.py src/py/tests/unit/db/test_oracle_adapter.py -q --tb=short -n auto
```

## Acceptance Criteria

- No test in the three files imports or inspects `_BrokerLeasePlan`.
- Lease release behavior stays covered.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
