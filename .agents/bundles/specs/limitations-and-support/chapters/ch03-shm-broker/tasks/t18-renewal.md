---
type: Task
id: "t18"
chapter_id: ch03-shm-broker
title: "Renew only active lease generations"
description: "Renew only active lease generations for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t17"]
read_set:
  - "src/py/vertebra/extensions/broker/_lease.py:73-186"
  - "src/py/vertebra/extensions/broker/transport.py:661-730"
  - "src/py/vertebra/_vertebra.pyi:1445-1455"
  - "src/rs/vertebra-core/src/broker/lease/mod.rs:1347-1400"
  - "src/py/tests/unit/extensions/broker/test_lease_broker.py:289-334"
files: ["src/py/vertebra/extensions/broker/_lease.py","src/py/vertebra/extensions/broker/transport.py"]
tests: ["src/py/tests/unit/extensions/broker/test_lease_broker.py"]
estimated_loc: 135
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/_lease.py::SyncConnectionLease"
    title: "Renew only active lease generations"
tags: [broker, databases]
---
# Renew only active lease generations

## Objective & Scope Boundary

Renew only active lease generations. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/_lease.py:73-186`
- `src/py/vertebra/extensions/broker/transport.py:661-730`
- `src/py/vertebra/_vertebra.pyi:1445-1455`
- `src/rs/vertebra-core/src/broker/lease/mod.rs:1347-1400`
- `src/py/tests/unit/extensions/broker/test_lease_broker.py:289-334`

## Contracts & Edge Cases

Expose renew() -> None and async renew() -> None on connection leases. Under the transport lock verify the active object and call native heartbeat with original index and generation. Raise LeaseQuarantinedError for quarantine and RuntimeError for released, detached or stale leases. Parse release IDs as two unsigned decimal components within u32 and u64. Raise ValueError on malformed IDs and return false for already released valid IDs.

Translate `BrokerError::LeaseNotFound` (`KeyError`) to `RuntimeError` and parse release IDs with `isascii() and isdigit()`.

## Test Matrix

Renew across the original expiry and reap after the refreshed TTL. Verify stale renewal cannot refresh a replacement. Exercise duplicate release, malformed IDs, quarantine and async context exit.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_lease_broker.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/_lease.py src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_lease_broker.py
```

## Acceptance Criteria

- [x] Renew across the original expiry and reap after the refreshed TTL.
- [x] The listed checks pass without skipping the changed behavior.
