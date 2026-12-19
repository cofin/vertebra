---
type: Task
id: "t17"
chapter_id: ch03-shm-broker
title: "Honor explicit attachment settings and pool limits"
description: "Honor explicit attachment settings and pool limits for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t16"]
read_set:
  - "src/py/vertebra/extensions/broker/_config.py:25-60"
  - "src/py/vertebra/extensions/broker/transport.py:109-152"
  - "src/py/tests/unit/extensions/broker/test_transport.py:1475-1516"
files: ["src/py/vertebra/extensions/broker/_config.py","src/py/vertebra/extensions/broker/transport.py"]
tests: ["src/py/tests/unit/extensions/broker/test_transport.py"]
estimated_loc: 135
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/_config.py::BrokerConfig"
    title: "Honor explicit attachment settings and pool limits"
tags: [broker, databases]
---
# Honor explicit attachment settings and pool limits

## Objective & Scope Boundary

Honor explicit attachment settings and pool limits. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/_config.py:25-60`
- `src/py/vertebra/extensions/broker/transport.py:109-152`
- `src/py/tests/unit/extensions/broker/test_transport.py:1475-1516`

## Contracts & Edge Cases

Reject nonpositive pool_size, lease_ttl_ms, acquire_timeout_ms and statement_cache_capacity and negative max_overflow with field-specific ValueError. Keep zero overflow and existing partition bounds. Prefer supplied native, worker socket, named region, then inherited descriptor for a worker without an endpoint or omitted config. Explicit owner creates locally without consulting environment. Never fall through after failed explicit attachment.

## Test Matrix

Test negative, zero and minimum valid bounds. Supply conflicting inherited and explicit settings. Assert selected region identity, worker missing endpoint failure, and secret-free errors.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_transport.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/_config.py src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py
```

## Acceptance Criteria

- [x] Test negative, zero and minimum valid bounds.
- [x] The listed checks pass without skipping the changed behavior.
