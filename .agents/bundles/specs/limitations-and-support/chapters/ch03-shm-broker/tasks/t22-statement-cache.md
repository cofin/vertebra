---
type: Task
id: "t22"
chapter_id: ch03-shm-broker
title: "Keep unrelated compiled statements warm"
description: "Keep unrelated compiled statements warm for the shared-memory broker."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: ["ch03-shm-broker:t19","ch03-shm-broker:t21"]
read_set:
  - "src/py/vertebra/extensions/broker/transport.py:316-354"
  - "src/py/tests/unit/extensions/broker/test_transport.py:1145-1176"
files: ["src/py/vertebra/extensions/broker/transport.py"]
tests: ["src/py/tests/unit/extensions/broker/test_transport.py"]
estimated_loc: 90
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/transport.py::_BaseBrokerTransport"
    title: "Keep unrelated compiled statements warm"
tags: [broker, databases]
---
# Keep unrelated compiled statements warm

## Objective & Scope Boundary

Keep unrelated compiled statements warm. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/transport.py:316-354`
- `src/py/tests/unit/extensions/broker/test_transport.py:1145-1176`

## Contracts & Edge Cases

Extend invalidate_statements(self, *, dialect: str | None = None, raw_sql: str | None = None) -> None. Keep no-argument global invalidation. Require a known case-insensitive dialect when SQL is supplied. Encode SQL exactly as the lookup path does. Reject unknown dialects and SQL alone with ValueError before eviction.

## Test Matrix

Count compiler calls through two attached transports. Only the selected statement recompiles, then only the selected dialect. Invalid filters preserve hits. Global invalidation still clears all.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_transport.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/transport.py src/py/tests/unit/extensions/broker/test_transport.py
```

## Acceptance Criteria

- [ ] Seed distinct plans for two statements in each of two dialects. Read through the second transport and compare every returned plan after each eviction. Only selected entries change. Invalid filters preserve all values. Global invalidation replaces them all.
- [ ] The listed checks pass without skipping the changed behavior.
