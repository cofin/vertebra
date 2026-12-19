---
type: Task
id: "t23"
chapter_id: ch03-shm-broker
title: "Fail host startup before advertising readiness"
description: "Fail host startup before advertising readiness for the shared-memory broker."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t14"]
read_set:
  - "src/py/vertebra/extensions/broker/host.py:51-82"
  - "src/py/vertebra/extensions/broker/host.py:160-183"
  - "src/py/vertebra/extensions/broker/host.py:592-657"
  - "src/py/tests/unit/extensions/broker/test_shm_broker.py:483-528"
files: ["src/py/vertebra/extensions/broker/host.py"]
tests: ["src/py/tests/unit/extensions/broker/test_shm_broker.py"]
estimated_loc: 105
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: e08ebde4
sources:
  - id: seam
    resource: "repo:src/py/vertebra/extensions/broker/host.py::BrokerHost"
    title: "Fail host startup before advertising readiness"
tags: [broker, databases]
---
# Fail host startup before advertising readiness

## Objective & Scope Boundary

Fail host startup before advertising readiness. Keep changes within the listed implementation and regression paths.[^seam]

## Bounded Read Manifest

- `src/py/vertebra/extensions/broker/host.py:51-82`
- `src/py/vertebra/extensions/broker/host.py:160-183`
- `src/py/vertebra/extensions/broker/host.py:592-657`
- `src/py/tests/unit/extensions/broker/test_shm_broker.py:483-528`

## Contracts & Edge Cases

Reject worker configuration without an injected transport instead of changing role. Raise BrokerAttachError when executor readiness wait returns false after 5.0 seconds. Signal stop and release partially started resources without waiting indefinitely. Keep started false, skip engine registration and socket binding on timeout and make stop idempotent.

Stop `_executor` if `BrokerAttachServer.start()` fails after `_executor.start()`.

## Test Matrix

Control the readiness event rather than sleeping. Assert timeout argument, no advertised socket, no late work, repeated stop safety and successful normal startup.

## Verification

Run the focused checks from the repository root.

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/extensions/broker/test_shm_broker.py
uv run --no-sync ruff check src/py/vertebra/extensions/broker/host.py src/py/tests/unit/extensions/broker/test_shm_broker.py
```

## Acceptance Criteria

- [x] Control the readiness event rather than sleeping.
- [x] The listed checks pass without skipping the changed behavior.
