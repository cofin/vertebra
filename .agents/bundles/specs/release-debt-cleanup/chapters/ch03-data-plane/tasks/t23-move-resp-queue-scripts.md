---
type: Task
id: "ch03-data-plane:t23"
chapter_id: ch03-data-plane
title: "Move RESP queue Lua scripts to their own module"
description: "Pure move of the 19 Lua script constants from _resp_queue.py into _resp_queue_scripts.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch03-data-plane:t21"
read_set:
  - "src/py/vertebra/db/driver/_resp_queue.py"
files:
  - src/py/vertebra/db/driver/_resp_queue.py
  - src/py/vertebra/db/driver/_resp_queue_scripts.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
estimated_loc: 620
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: 6d4f3029
last_reviewed_commit: null
verification_evidence: "19 RESP Lua scripts moved to _resp_queue_scripts.py (SHA1 identical), 191 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: 6d4f3029
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: resp-queue
    resource: src/py/vertebra/db/driver/_resp_queue.py
    title: "RESP queue store"
tags:
  - queues
  - file-split
---

# Move RESP queue Lua scripts to their own module

## Objective & Scope Boundary

Move the Lua scripts out of `_resp_queue.py` so the module opens with its classes (scout section 3)[^scout][^resp-queue]. Pure move.

## Bounded Read Manifest

- `_resp_queue.py`: `_STORE_ENQUEUE_LUA` through `_STORE_RELEASE_LEASE_LUA` and their uses.

## Contracts & Edge Cases

- `_resp_queue_scripts.py` holds the 19 constants as `Final[str]` under their current names. The module is private, so it needs no `__all__` entries beyond those names.
- `_resp_queue.py` imports the constants. No script text changes.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Queue suites | Listed tests | Pass; script SHA values unchanged. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/db/test_redis_valkey_driver.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `_resp_queue.py` has no triple-quoted Lua strings.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^resp-queue]: `src/py/vertebra/db/driver/_resp_queue.py` — RESP queue store.
