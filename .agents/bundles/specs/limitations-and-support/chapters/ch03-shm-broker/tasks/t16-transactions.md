---
type: Task
id: "t16"
chapter_id: ch03-shm-broker
title: "Align local and routed session lifecycles"
description: "Align local and routed session lifecycles for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t14"]
read_set:
  - "src/py/vertebra/extensions/broker/transport.py:958-1029"
  - "src/py/vertebra/extensions/broker/transport.py:1268-1357"
  - "src/py/tests/unit/extensions/broker/test_transport.py:718-755"
files: ["src/py/vertebra/extensions/broker/transport.py"]
tests: ["src/py/tests/unit/extensions/broker/test_transport.py"]
estimated_loc: 230
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::SyncBrokerTransport"
    title: "Align local and routed session lifecycles"
tags: [broker, databases]
---
# Align local and routed session lifecycles

## Objective & Scope Boundary

Align local and routed session lifecycles. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/transport.py:958-1029`
- `src/py/vertebra/extensions/broker/transport.py:1268-1357`
- `src/py/tests/unit/extensions/broker/test_transport.py:718-755`

## Contracts & Edge Cases

Validate before pinning. Only (0,None) selects local bookkeeping for begin, commit and rollback. Otherwise require positive tag and nonnegative pool ID together or raise ValueError. Rebind pinned leases under the lock on both begin paths. Change transaction state only after success and quarantine failed rollback. Add sync and async savepoint, release_savepoint and rollback_to_savepoint with (session_or_lease, name: str, *, dialect_tag: int, engine_pool_id: int) -> None. Require active routed transaction and ASCII [A-Za-z_][A-Za-z0-9_]* or raise ValueError. Send 6,10,11 without ending the transaction.

Store active routed `(dialect_tag, engine_pool_id)` per `lease_id` in `_BaseBrokerTransport._tx_routes` (respecting `_BaseConnectionLease.__slots__`) and reject `bool` tags.

## Test Matrix

Check both modes with session IDs and leases, no native local calls, partial route rejection before acquisition, async rebind, stale pin, full rollback and failed nested actions.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_transport.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py
```

## Acceptance Criteria

- [ ] Check both modes with session IDs and leases, no native local calls, partial route rejection before acquisition, async rebind, stale pin, full rollback and failed nested actions..
- [ ] The listed checks pass without skipping the changed behavior.
