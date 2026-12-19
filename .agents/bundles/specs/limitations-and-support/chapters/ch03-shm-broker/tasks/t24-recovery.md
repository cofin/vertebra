---
type: Task
id: "t24"
chapter_id: ch03-shm-broker
title: "Count only completed rollback and disposal actions"
description: "Count only completed rollback and disposal actions for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t23", "t14"]
read_set:
  - "src/py/vertebra/extensions/broker/host.py:293-338"
  - "src/py/vertebra/extensions/broker/host.py:400-526"
  - "src/py/vertebra/extensions/broker/host.py:564-574"
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:483-528"
files: ["src/py/vertebra/extensions/broker/host.py"]
tests: ["src/py/tests/unit/extensions/broker/test_shm_broker.py"]
estimated_loc: 175
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/host.py::BrokerHost"
    title: "Count only completed rollback and disposal actions"
tags: [broker, databases]
---
# Count only completed rollback and disposal actions

## Objective & Scope Boundary

Count only completed rollback and disposal actions. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/host.py:293-338`
- `src/py/vertebra/extensions/broker/host.py:400-526`
- `src/py/vertebra/extensions/broker/host.py:564-574`
- `src/py/tests/unit/extensions/broker/test_shm_broker.py:483-528`

## Contracts & Edge Cases

Atomically consume the matching registration, including the prior generation when reclaim advanced it. Prune older registrations for that index and preserve newer ones. Use the registered original generation for engine rollback. Prefer hook, registered route, then pool binding. Check reply ID, version and typed status through checked_response. Increment rolled_back_leases only when an action succeeds. Always invoke an available disposal hook once, including after failure or no rollback. Count successful disposals separately. Record sanitized class, SQLSTATE and safe message without SQL, credentials or parameters.

CRITICAL CORRECTION: Match registration `(slot, g)` or `(slot, g-1)`, prune `< matched_gen`, and pass reclaimed **`lease.generation` (`g+1`)** to `_send_rollback` so all 8 capsules advance `high_water_gen` and fence zombie traffic. Update `test_shm_broker.py:503,517`.

## Test Matrix

Assert counter deltas for missing routes, hook and engine success, wrong ID, engine failure, failed disposal and stale registration. Verify one disposal per recovery and no action on a newer generation.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_shm_broker.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/host.py src/py/tests/unit/extensions/broker/test_shm_broker.py
```

## Acceptance Criteria

- [ ] Assert counter deltas for missing routes, hook and engine success, wrong ID, engine failure, failed disposal and stale registration.
- [ ] The listed checks pass without skipping the changed behavior.
