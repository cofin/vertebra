---
type: Task
id: "ch03-data-plane:t21"
chapter_id: ch03-data-plane
title: "Audit RESP queue store and broker host modules"
description: "Audit _resp_queue.py method bodies and extensions/broker/{host,plugin,dbrpc,engines}.py for R1-R5 patterns, keeping host callbacks and app_config probes."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_resp_queue.py::RESPQueueStoreBase"
  - "src/py/vertebra/db/driver/_resp_queue.py::SyncRESPQueueStore"
  - "src/py/vertebra/db/driver/_resp_queue.py::AsyncRESPQueueStore"
  - "src/py/vertebra/extensions/broker/host.py"
  - "src/py/vertebra/extensions/broker/plugin.py"
  - "src/py/vertebra/extensions/broker/dbrpc.py"
  - "src/py/vertebra/extensions/broker/engines.py"
files:
  - src/py/vertebra/db/driver/_resp_queue.py
  - src/py/vertebra/extensions/broker/host.py
  - src/py/vertebra/extensions/broker/plugin.py
  - src/py/vertebra/extensions/broker/dbrpc.py
  - src/py/vertebra/extensions/broker/engines.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/extensions/test_shm_broker.py
estimated_loc: 200
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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
  - broker
  - audit
---

# Audit RESP queue store and broker host modules

## Objective & Scope Boundary

The scout outlined these files but did not read the method bodies[^scout]. Read them and cut what R1 to R5 cover. The Lua script move belongs to `t23`.

## Bounded Read Manifest

- `db/driver/_resp_queue.py`[^resp-queue]: `RESPQueueStoreBase`, `SyncRESPQueueStore`, `AsyncRESPQueueStore`, and the record helpers.
- `extensions/broker/host.py`, `plugin.py`, `dbrpc.py`, `engines.py`.

## Contracts & Edge Cases

Look for these patterns from root R1 to R5[^root-spec]:

- `isinstance`, `hasattr`, 3-argument `getattr`, `callable`, and `inspect.isawaitable` on values our code produces or our stubs declare.
- `except Exception` or `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- Verbatim or near-verbatim copies, including sync and async twins with identical non-I/O bodies.
- Symbols with no production caller, proven with `git grep -n -F` plus `__all__`, docs, and dynamic-dispatch checks.
- `Any` or `cast()` on our own types.

The chapter keep list in `spec.md` section 2 limits every cut. Each cut is `equivalent` or `behavior_change`, internal. A public change found here stops the cut; report it as a new register row.

- Keep `extensions/broker/plugin.py` duck-typed `app_config` handling (keep list).
- Keep the six `except Exception` blocks in `broker/host.py`; they wrap operational callbacks (keep list).
- `dbrpc.py` decodes wire frames; keep its checks.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| Queue and broker suites | Listed tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/db/test_redis_valkey_driver.py src/py/tests/unit/extensions/test_shm_broker.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- Every listed file is read and either changed or recorded as clean in the commit message.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^resp-queue]: `src/py/vertebra/db/driver/_resp_queue.py` — RESP queue store.
