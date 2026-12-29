---
type: Task
id: "hot-path-debloat:ch01:t05"
chapter_id: ch01-tasks-and-queues
title: "Fix Litestar StoreQueueBackend (#682) and framework queue bugs"
description: "Remove process-local _cleared_execution_refs using replace_payload, derive lease duration from worker settings, unify stale recovery with heartbeats, implement missing execution-ref/external-dispatch methods, uncap stats/cancel, fix WorkerRunner.reap_stale, and fix SharedQueueBackend duplicate enqueue."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "hot-path-debloat:ch01:t04"
read_set:
  - "src/py/vertebra/extensions/litestar/queues/backend.py"
  - "src/py/vertebra/extensions/litestar/queues/shm_backend.py:835-1050"
  - "src/py/vertebra/extensions/litestar/queues/_time.py"
  - "src/py/vertebra/framework/queues/runner.py:925-975"
  - "src/py/vertebra/framework/queues/backends/core.py:120-160"
files:
  - src/py/vertebra/extensions/litestar/queues/backend.py
  - src/py/vertebra/extensions/litestar/queues/shm_backend.py
  - src/py/vertebra/extensions/litestar/queues/_records.py
  - src/py/vertebra/framework/queues/runner.py
  - src/py/vertebra/framework/queues/backends/core.py
tests:
  - src/py/tests/unit/extensions/litestar/test_queues.py
  - src/py/tests/unit/framework/test_queue_backends_shm_memory.py
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
estimated_loc: 420
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: 167052ec0
sources:
  - id: litestar-queues
    resource: repo:src/py/vertebra/extensions/litestar/queues/backend.py::StoreQueueBackend
    title: "Litestar store-backed queue backend"
tags:
  - queues
  - litestar
---

# Fix Litestar StoreQueueBackend (#682) and framework queue bugs

## Objective & Scope Boundary
Resolve `#682` in `StoreQueueBackend` and fix adjacent lease, recovery, statistics, runner reaping, and SHM duplicate-enqueue bugs.[^litestar-queues]

## Bounded Read Manifest
- `src/py/vertebra/extensions/litestar/queues/backend.py`
- `src/py/vertebra/extensions/litestar/queues/shm_backend.py:835-1050`
- `src/py/vertebra/extensions/litestar/queues/_time.py`
- `src/py/vertebra/framework/queues/runner.py:925-975`
- `src/py/vertebra/framework/queues/backends/core.py:120-160`

## Contracts & Edge Cases
- Remove `_cleared_execution_refs`; clear/mutate `execution_ref` via `replace_payload` before requeuing so every process sees the cleared state and crashes leave a claimed job for the next sweep.
- Compute `self._lease_seconds = max(30.0, worker.stale_after or worker.heartbeat_interval * (1 + worker.heartbeat_jitter_fraction) * (worker.heartbeat_miss_threshold + 1))` (99s default) and use it across all claim/renewal calls.
- Unify limited and unlimited `requeue_stale_running` on one heartbeat-aware recovery path reporting exact requeued and failed IDs/counts.
- Implement `set_execution_ref`, `clear_execution_ref`, `replace_execution_ref`, `reserve_external_dispatch`, `reserve_scheduled_execution_ref`, `release_external_dispatch`, `finalize_external_dispatch`, `set_execution_backend`, and `list_dispatch_repair_candidates` sharing mutators in `_records.py` (replacing `_time.py`).
- Uncap `get_statistics` (via store `get_statistics`) and `cancel_tasks` (full paging); avoid 2 reads per job in `touch_heartbeats`; log one warning naming `replace_payload` if a third-party store lacks `AsyncQueuePayloadCapable`.
- `WorkerRunner` calls `backend.reap_stale()` instead of `backend._store.reap_stale()`.
- `SharedQueueBackend.enqueue_sync` returns the stored envelope on duplicate idempotency key.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Long task lease | Two `StoreQueueBackend` instances on one SQLite store, task runs 40s | Single execution; no duplicate claim |
| Cross-process `execution_ref` | Backend A clears/mutates ref; Backend B reads | Backend B sees persisted change immediately |
| Stale recovery | Unlimited and limited sweeps on stale-heartbeat vs expired-lease jobs | Heartbeat-stale jobs recovered; exhausted jobs counted as failed |
| SHM duplicate enqueue | Two `enqueue_sync` calls with same idempotency key | Second call returns stored envelope |

## Verification
- `uv run --no-sync pytest src/py/tests/unit/extensions/litestar/test_queues.py src/py/tests/unit/framework/test_queue_backends_shm_memory.py src/py/tests/unit/framework/test_queue_worker_and_scheduler.py -q`

## Acceptance Criteria
- [x] All #682 defects, derived lease, missing methods, runner reap, and SHM duplicate enqueue are fixed and tested.
