---
type: Task
id: "t19"
chapter_id: ch03-shm-broker
title: "Wake only eligible partition waiters"
description: "Wake only eligible partition waiters for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t18"]
read_set:
  - "src/py/vertebra/extensions/broker/transport.py:1506-1650"
  - "src/py/vertebra/extensions/broker/transport.py:1119-1173"
  - "src/py/tests/unit/extensions/broker/test_transport.py:1-24"
files: ["src/py/vertebra/extensions/broker/transport.py"]
tests: ["src/py/tests/unit/extensions/broker/test_transport.py"]
estimated_loc: 105
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::AsyncBrokerTransport"
    title: "Wake only eligible partition waiters"
tags: [broker, databases]
---
# Wake only eligible partition waiters

## Objective & Scope Boundary

Wake only eligible partition waiters. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/transport.py:1506-1650`
- `src/py/vertebra/extensions/broker/transport.py:1119-1173`
- `src/py/tests/unit/extensions/broker/test_transport.py:1-24`

## Contracts & Edge Cases

For a known partition select its oldest live waiter, then an unpartitioned waiter. Never transfer a local wake to another partition. Remove cancelled futures without consuming a credit. Keep global native notifications separate from local credits.

Also run `src/py/tests/unit/extensions/broker/test_lease_broker.py` in verification.

## Test Matrix

Block two partitions behind controlled leases. Cancel the first matching waiter and release one lease. Assert only the next eligible task completes. Repeat with a global waiter and check close drains the queues.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_transport.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py
```

## Acceptance Criteria

- [x] Block two partitions behind controlled leases.
- [x] The listed checks pass without skipping the changed behavior.
