---
type: Task
id: "ch07:t03"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Optimize queue runner, scheduler, events, and service DI"
description: "Gate CronScheduler.tick and cache CronExpression/ZoneInfo, replace 2-task per-job heartbeats with a batched runner timer, cache task DI metadata, bound _results_cache, and lock QueueEventLog/QueueService state."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/queues/runner.py
  - src/py/vertebra/framework/queues/scheduler.py
  - src/py/vertebra/framework/queues/events.py
  - src/py/vertebra/framework/queues/service/core.py
  - src/py/vertebra/framework/queues/service/enqueue.py
  - src/py/vertebra/framework/queues/service/execution.py
  - src/py/vertebra/framework/queues/service/identity.py
  - src/py/vertebra/framework/queues/service/queries.py
  - src/py/vertebra/framework/queues/base.py
  - src/py/vertebra/framework/queues/task.py
files:
  - src/py/vertebra/framework/queues/runner.py
  - src/py/vertebra/framework/queues/scheduler.py
  - src/py/vertebra/framework/queues/events.py
  - src/py/vertebra/framework/queues/service/core.py
  - src/py/vertebra/framework/queues/service/enqueue.py
  - src/py/vertebra/framework/queues/service/execution.py
  - src/py/vertebra/framework/queues/service/identity.py
  - src/py/vertebra/framework/queues/service/queries.py
tests:
  - src/py/tests/unit/framework/test_queue_worker_and_scheduler.py
  - src/py/tests/unit/framework/test_queue_task_api_and_di.py
  - src/py/tests/unit/framework/test_queue_introspection_events_and_background.py
  - src/py/tests/unit/framework/test_queue_plugin.py
estimated_loc: 420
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
  - id: queues-runner
    resource: repo:src/py/vertebra/framework/queues/runner.py::WorkerRunner
    title: "2-task per-job heartbeat wrapper and per-poll scheduler tick"
  - id: queues-sched
    resource: repo:src/py/vertebra/framework/queues/scheduler.py::CronScheduler
    title: "Uncached CronExpression.parse and ZoneInfo lookup on every tick"
  - id: queues-events
    resource: repo:src/py/vertebra/framework/queues/events.py::QueueEventLog
    title: "Unlocked QueueEventLog sequence, deque, and subscriber set"
  - id: queues-exec
    resource: repo:src/py/vertebra/framework/queues/service/execution.py::invoke_task_body
    title: "Per-task DI inspection, DIContext allocation, and unbounded _results_cache"
tags:
  - queues
  - worker
  - scheduler
  - di
  - concurrency
---

# ch07:t03 — Optimize queue runner, scheduler, events, and service DI

## Objective & Scope Boundary

Eliminate per-job task-spawning, repeated reflection, ungated cron lease polling, unbounded result caching, and `3.14t` locking gaps across `WorkerRunner`, `CronScheduler`, `QueueEventLog`, and `QueueService`.

- **`CronScheduler` & `CronExpression`** (`scheduler.py`)[^queues-sched]:
  - Cache `CronExpression.parse()` results and `ZoneInfo` lookups (bounded `functools.lru_cache` / dict cache) and pre-parse `CronExpression` inside `_RegisteredSchedule` at registration time.
  - Track `_last_tick_at` / interval gating in `WorkerRunner.run()` so `self._scheduler.tick()` runs at most once per scheduler check interval (default `1.0s`, or sooner when an interval schedule has a shorter cadence) instead of on every 50 ms poll loop iteration.
- **`WorkerRunner` batched heartbeat timer** (`runner.py`)[^queues-runner]:
  - Replace the two extra `asyncio.Task` objects spawned per envelope (`active_exec_task` + `heartbeat_task`) in `_process_envelope_guarded()` with one runner-level batched heartbeat loop driven by an active map `_active_heartbeats: dict[str, tuple[TaskEnvelope, asyncio.Task[Any]]]`.
  - Send one batched `store.renew_claims(task_ids, ...)` / `backend.heartbeat(task_ids, ...)` call per `heartbeat_interval_seconds` (falling back per-envelope only for legacy backends whose `heartbeat` accepts a single `TaskEnvelope`).
  - Cancel only the specific executing task whose `task_id` appears in `missed_job_ids` or `cancel_requested_job_ids`.
- **`QueueService` DI/payload caching & events** (`service/{core,enqueue,execution,identity,queries}.py`)[^queues-exec]:
  - Cache per-task DI parameter names, payload `inspect.Signature`, and callable bindings keyed by `(tdef.fn, di_plugins)` (invalidated on `bind_di()` / `register()`).
  - Skip creating request/handler `DIContext` objects when a task declares zero DI parameters and zero runtime context parameters (`TaskExecutionContext` / `TaskEnvelope`).
  - Bound `QueueService._results_cache` (LRU `OrderedDict` with configurable max capacity, defaulting to `10_000`) to prevent unbounded worker memory growth.
  - Support opt-in / batched event persistence on `QueueEventLog` (skip backend persistence overhead when no subscribers and persistence is disabled or batch-buffered, preserving default semantics when `backend.append_event` is configured).
- **Free-threaded `3.14t`/`3.15t` locking** (`events.py`, `service/*.py`)[^queues-events]:
  - Guard `QueueEventLog` (`_sequence`, `_events`, `_subscribers`) with `threading.Lock` (releasing before awaiting `append_event`).
  - Guard `QueueService._results_cache`, `_running_contexts`, `_running_tasks`, and `_active_identities`/`_forever_identities` consistently under locks.

Out of scope: queue backend storage classes (`t01`, `t02`).

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/runner.py`
- `src/py/vertebra/framework/queues/scheduler.py`
- `src/py/vertebra/framework/queues/events.py`
- `src/py/vertebra/framework/queues/service/core.py`
- `src/py/vertebra/framework/queues/service/enqueue.py`
- `src/py/vertebra/framework/queues/service/execution.py`
- `src/py/vertebra/framework/queues/service/identity.py`
- `src/py/vertebra/framework/queues/service/queries.py`

## Contracts & Edge Cases

- **Heartbeat claim-loss cancellation parity**: When `process_once()` or `run()` executes a long-running envelope and the batched heartbeat reports `missed_job_ids` or `cancel_requested_job_ids` containing `env.task_id`, `queue_service.mark_task_cancelled(env.task_id, reason=...)` runs and the executing task is cancelled identically to the prior per-job loop.
- **Heartbeat timer shutdown**: When `WorkerRunner.stop()` completes or `_active_heartbeats` drains to empty, the runner heartbeat timer exits cleanly without leaking pending tasks.
- **Zero-DI fast path accuracy**: Only bypass `DIContext` creation when cached inspection proves the task has no DI parameters, no `TaskExecutionContext`/`TaskEnvelope` injection, and no middleware/seed requirements; tasks using `get_current_task_context()` still execute inside `bind_task_context(task_ctx)`.
- **Explicit `CronScheduler.tick(now=...)` calls**: Direct unit-test invocations of `await scheduler.tick(now=...)` always run immediately without being suppressed by runner tick gating.
- **Bounded `_results_cache` eviction**: Evicts oldest entries beyond cap while leaving durable backend result lookups (`backend.aget_result`) unaffected.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Batched runner heartbeat | 4 concurrent long-running tasks on `WorkerRunner(heartbeat_interval_seconds=0.05)` | Single batched `heartbeat`/`renew_claims` call carries all 4 task IDs; cancelling 1 task cancels only that task |
| Scheduler tick gating | `WorkerRunner.run()` polling at `0.02s` for `0.25s` with attached `CronScheduler` | `acquire_lease()` invoked once per tick window rather than ~12 times |
| Cached `CronExpression` & `ZoneInfo` | Repeated `CronExpression.parse("*/5 * * * *")` and `matches()` calls | Returns cached struct/timezone without reparsing or reloading tzdata |
| Zero-DI fast path & cached metadata | Enqueue + execute 0-DI task vs DI-injected task | 0-DI task avoids `DIContext` instantiation; DI task resolves dependencies normally; `bind_di()` invalidates cache |
| `_results_cache` bound & `QueueEventLog` 3.14t lock | Persist 12k results + 8-thread concurrent `emit_sync`/`list_events` | `_results_cache` stays <= cap; zero race errors in `QueueEventLog` |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues/runner.py src/py/vertebra/framework/queues/scheduler.py src/py/vertebra/framework/queues/events.py src/py/vertebra/framework/queues/service
uv run --no-sync mypy src/py/vertebra/framework/queues/runner.py src/py/vertebra/framework/queues/scheduler.py src/py/vertebra/framework/queues/events.py src/py/vertebra/framework/queues/service
uv run --no-sync pytest src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/framework/test_queue_task_api_and_di.py src/py/tests/unit/framework/test_queue_introspection_events_and_background.py src/py/tests/unit/framework/test_queue_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] `WorkerRunner` uses one batched heartbeat timer across active tasks instead of 2 asyncio tasks per job, preserving per-task claim-loss cancellation.
- [ ] `CronScheduler.tick()` is interval-gated inside `WorkerRunner.run()` and caches parsed `CronExpression` and `ZoneInfo` instances.
- [ ] `QueueService` caches task DI/payload metadata, skips `DIContext` on 0-DI tasks, and bounds `_results_cache`.
- [ ] `QueueEventLog` and `QueueService` shared registries are synchronized for free-threaded `3.14t`/`3.15t`.
- [ ] Ruff, Mypy, and all 4 queue unit test suites pass.

[^queues-runner]: `repo:src/py/vertebra/framework/queues/runner.py::WorkerRunner`
[^queues-sched]: `repo:src/py/vertebra/framework/queues/scheduler.py::CronScheduler`
[^queues-events]: `repo:src/py/vertebra/framework/queues/events.py::QueueEventLog`
[^queues-exec]: `repo:src/py/vertebra/framework/queues/service/execution.py::invoke_task_body`
