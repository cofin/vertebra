---
type: Task
id: "ch07:t01"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Optimize SHM, RESP, and Memory queue backends"
description: "Deliver single-pass SHM dequeue and O(1) result lookup, cached-group throttled pipelined RESP dequeue/ack with EVALSHA, and 3.14t-safe locking on MemoryQueueBackend."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/queues/backends/core.py
  - src/py/vertebra/framework/queues/backends/resp.py
  - src/py/vertebra/framework/queues/backends/memory.py
  - src/py/vertebra/framework/queues/backends/redis.py
  - src/py/vertebra/framework/queues/backends/valkey.py
  - src/py/vertebra/framework/queues/backends/shm.py
files:
  - src/py/vertebra/framework/queues/backends/core.py
  - src/py/vertebra/framework/queues/backends/resp.py
  - src/py/vertebra/framework/queues/backends/memory.py
  - src/py/vertebra/framework/queues/backends/redis.py
  - src/py/vertebra/framework/queues/backends/valkey.py
tests:
  - src/py/tests/unit/framework/test_queue_backends_and_channels.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
estimated_loc: 320
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: queues-core
    resource: repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend
    title: "SHM queue double full-table scan and DLQ-before-result lookup"
  - id: queues-resp
    resource: repo:src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend
    title: "RESP stream queue multi-RTT dequeue and 40k-entry get_task scan"
  - id: queues-mem
    resource: repo:src/py/vertebra/framework/queues/backends/memory.py::MemoryQueueBackend
    title: "Unlocked in-memory queue collections under 3.14t"
tags:
  - queues
  - shm
  - resp
  - performance
  - concurrency
---

# ch07:t01 — Optimize SHM, RESP, and Memory queue backends

## Objective & Scope Boundary

Eliminate redundant SHM full-table scans and RESP round trips in queue dequeue, ack, and lookup hot paths, and make `MemoryQueueBackend` thread-safe under Python `3.14t`/`3.15t`.

- **`SharedQueueBackend`** (`core.py`)[^queues-core]:
  - Combine scheduled promotion, expired in-flight reclaim, and ready claiming into a single `ring.list_records("task:")` pass inside `dequeue()`, promoting due scheduled items inline or into the ready pool without rescanning SHM.
  - Check O(1) `self.get_result(task_id)` (`res:{task_id}`) before scanning `dlq:` in `get_task()` (preserving active `task:{task_id}` precedence first, then `res:`, falling back to `dlq:` only when no active record or non-dead-letter result matches, or storing `res:` with status `"dead_letter"` semantics verified against existing tests).
- **`RESPStreamQueueBackend`** (`resp.py`, `redis.py`, `valkey.py`)[^queues-resp]:
  - Cache created `(stream_key, consumer_group)` pairs in a per-instance set; recreate automatically only on `NOGROUP` errors.
  - Throttle `promote_scheduled()` and `xautoclaim` on `dequeue()` by monotonic interval (defaulting to a short cadence such as `min(1.0, visibility_timeout_seconds / 4)` while preserving explicit `promote_scheduled()` calls).
  - Cache compiled Lua script SHA1 hashes and invoke `EVALSHA` with automatic `NOSCRIPT` fallback to `EVAL` / `SCRIPT LOAD`.
  - Pipeline `ack()` cleanup (`XDEL` + cancel-marker `DEL`) in one round trip after `XACK` succeeds (or via a single atomic Lua script when supported).
  - Short-circuit `get_task()` when `result_rec` is present with a non-DLQ terminal status instead of scanning 10,000 DLQ and 30,000 lane entries; check `_remember_entry` / `XRANGE` targeted by cached entry ID before full stream fallback.
  - Deduplicate shared adapter plumbing between `redis.py` and `valkey.py` without changing public class names or signatures.
- **`MemoryQueueBackend`** (`memory.py`)[^queues-mem]:
  - Protect all mutable dicts, deques, lists, and sets with a `threading.Lock` (or `threading.RLock` where internal helpers nest) so concurrent free-threaded callers cannot corrupt state.

Out of scope: SQL/NoSQL backends (`t02`), `WorkerRunner`/`CronScheduler`/`QueueService` (`t03`), and Rust `SharedQueue` (`ch01`/`ch02`).

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/core.py`
- `src/py/vertebra/framework/queues/backends/resp.py`
- `src/py/vertebra/framework/queues/backends/memory.py`
- `src/py/vertebra/framework/queues/backends/redis.py`
- `src/py/vertebra/framework/queues/backends/valkey.py`
- `src/py/vertebra/framework/queues/backends/shm.py`

## Contracts & Edge Cases

- **SHM single-pass ordering**: Reclaimed expired in-flight tasks keep precedence over newly ready tasks, and priority + sequence ordering remains identical to the two-pass algorithm. Due scheduled items whose `scheduled_at <= now` are promoted via CAS and eligible for immediate claiming in the same `dequeue()` call.
- **SHM `get_task()` dead-letter fidelity**: If a dead-lettered task also has a `res:{task_id}` record with `status == "dead_letter"`, preserve full `TaskRecord` metadata (including `envelope`, `task_name`, `lane`, `error`) by checking `dlq:` only when `status == "dead_letter"` or `res:` is absent, so normal `"completed"`/`"cancelled"` lookups stay O(1) without scanning `dlq:`.
- **RESP `NOGROUP` & `NOSCRIPT` resilience**: If Redis/Valkey flushes or restarts mid-run, `NOGROUP` invalidates the cached group entry and retries `xgroup_create`; `NOSCRIPT` falls back cleanly to `EVAL` and refreshes the cached SHA.
- **RESP throttling semantics**: Calling `await backend.promote_scheduled()` directly always executes immediately; only the implicit promotion/autoclaim inside `dequeue()` is interval-gated, with immediate reclaim on first poll (`last_at == 0.0`) or when `visibility_timeout_seconds <= 0.25` (unit-test fast timeouts).
- **Memory locking**: Never hold the `MemoryQueueBackend` lock across any `await` or user callback; release before yielding.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| SHM single-pass dequeue | 50 ready + 5 due scheduled + 2 expired in-flight records; spy `ring.list_records` | `list_records("task:")` called once per `dequeue()`; expired reclaimed first, due scheduled promoted and claimed |
| SHM `get_task` O(1) hit | Completed task with `res:{id}` and 100 unrelated `dlq:` entries; spy `ring.list_records` | Returns completed `TaskRecord` with zero `list_records("dlq:")` scans; dead-lettered task still returns full DLQ metadata |
| RESP cached group & throttled autoclaim | 5 consecutive `dequeue()` calls on mocked RESP client | `xgroup_create` called once per lane (re-called on `NOGROUP`); `xautoclaim` and `promote_scheduled` throttled between polls |
| RESP `get_task` short-circuit | Completed `result_rec` present in RESP store | Returns `TaskRecord` without calling `xrange` on DLQ or lane streams |
| Memory 3.14t thread safety | 8 threads concurrently calling `enqueue_sync`, `dequeue`, `ack`, `heartbeat`, `get_task` | Zero `RuntimeError` / lost tasks / negative counts |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/core.py src/py/vertebra/framework/queues/backends/resp.py src/py/vertebra/framework/queues/backends/memory.py src/py/vertebra/framework/queues/backends/redis.py src/py/vertebra/framework/queues/backends/valkey.py
uv run --no-sync mypy src/py/vertebra/framework/queues/backends/core.py src/py/vertebra/framework/queues/backends/resp.py src/py/vertebra/framework/queues/backends/memory.py src/py/vertebra/framework/queues/backends/redis.py src/py/vertebra/framework/queues/backends/valkey.py
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_backends_and_channels.py src/py/tests/unit/db/adapters/redis_valkey/test_queue.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SharedQueueBackend.dequeue()` scans `task:` at most once per non-blocking poll and `get_task()` avoids `dlq:` scans on completed/cancelled results.
- [ ] `RESPStreamQueueBackend` caches consumer groups with `NOGROUP` recovery, caches Lua `EVALSHA` with `NOSCRIPT` fallback, throttles implicit `promote_scheduled`/`xautoclaim`, pipelines `ack()` cleanup, and short-circuits `get_task()` on `result_rec`.
- [ ] `MemoryQueueBackend` synchronizes all mutable collections under `threading.Lock`/`RLock` with zero public API changes.
- [ ] Ruff, Mypy, and both unit test files pass with zero regressions.

[^queues-core]: `repo:src/py/vertebra/framework/queues/backends/core.py::SharedQueueBackend`
[^queues-resp]: `repo:src/py/vertebra/framework/queues/backends/resp.py::RESPStreamQueueBackend`
[^queues-mem]: `repo:src/py/vertebra/framework/queues/backends/memory.py::MemoryQueueBackend`
