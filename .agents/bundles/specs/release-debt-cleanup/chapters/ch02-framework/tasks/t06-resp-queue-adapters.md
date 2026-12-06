---
type: Task
id: "ch02-framework:t06"
chapter_id: ch02-framework
title: "Share RESP adapter members and narrow suppress blocks"
description: "Move identical members of the Redis and Valkey queue stream adapters onto a shared base in _resp.py, drop the await probe in the Valkey close, and narrow the three suppress(Exception) blocks."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/queues/_resp.py"
  - "src/py/vertebra/framework/queues/redis.py"
  - "src/py/vertebra/framework/queues/valkey.py"
  - "src/py/vertebra/_valkey.pyi"
  - "src/py/vertebra/_redis.pyi"
files:
  - src/py/vertebra/framework/queues/_resp.py
  - src/py/vertebra/framework/queues/redis.py
  - src/py/vertebra/framework/queues/valkey.py
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T10:42:00Z"
last_verified_commit: 8c4aab91
last_reviewed_commit: null
verification_evidence: "shared _BaseRESPStreamAdapter base members, 0 suppress(Exception) hits, 49 tests passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T10:42:00Z"
commit: 8c4aab91
sources:
  - id: scout-framework
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-framework.md
    title: "Scout audit: Framework Package"
tags:
  - framework
  - queues
  - redis
  - valkey
---

# Share RESP adapter members and narrow suppress blocks

## Objective & Scope Boundary

Class `behavior_change`, internal: errors that were hidden now surface or log [^scout-framework].

- `queues/redis.py` and `queues/valkey.py` differ only where the client APIs differ (`xadd`, `xreadgroup`, `xrange`, `zadd`, `eval`, close). Move every identical method onto a private base class in `queues/_resp.py`; each file keeps only the differing methods.
- In the Valkey adapter close, the stub declares `aclose()` as a coroutine. Await it directly and drop the `hasattr(res, "__await__")` probe.
- The two wakeup `publish` calls after `xadd` in the sync and async `enqueue` sit under `contextlib.suppress(Exception)`. The task is already stored, so the call must not raise. Catch the client's error type only and log it at `warning` with the lane.
- The `xgroup_create` call in the claim loop sits under `suppress(Exception)` to ignore an existing group. Catch the client error, ignore it only when the message starts with `BUSYGROUP`, and re-raise anything else.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/_resp.py` (enqueue, claim loop, adapter protocols)
- `src/py/vertebra/framework/queues/redis.py`, `src/py/vertebra/framework/queues/valkey.py`
- Client error classes in `src/py/vertebra/_redis.pyi` and `src/py/vertebra/_valkey.pyi`

## Contracts & Edge Cases

- `_normalize_stream_fields` stays (keep list: RESP wire shapes).
- Keep the explicit per-client call shapes; merging them needs flags (R3 exception).
- If the two clients raise different error classes, catch a tuple of both from the stubs; never fall back to `Exception`.

## Test Matrix

| Case | Test |
| --- | --- |
| Enqueue succeeds and logs when the wakeup publish fails | new case in `test_queue_backends_and_channels.py` |
| Existing consumer group (`BUSYGROUP`) is ignored | new case |
| Other `xgroup_create` error propagates | new case |
| Redis and Valkey adapters pass existing stream tests | existing tests |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/framework src/py/tests/unit/framework
```

## Acceptance Criteria

- `git grep -n 'suppress(Exception)' -- src/py/vertebra/framework/queues/_resp.py` returns no hits.
- Identical adapter methods exist once.

[^scout-framework]: `.agents/bundles/specs/release-debt-cleanup/research/scout-framework.md` — Scout audit: Framework Package.
