---
type: Task
id: "ch04:t05"
chapter_id: ch04-python-core-server-pipeline
title: "Harden Concurrency Primitives, EventLoopPool, ChannelBus, and Shared Lifespans"
description: "Fix AsyncLoopShardedResource cold-start leak, remove per-call os.getpid()/locks in SyncPool and CapacityLimiter, fix EventLoopPool eager-start naming and triple wrapper, fix ChannelBus shutdown QueueFull and cross-thread fan-in, and fix _enter_shared_lifespan startup/shutdown race."
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/utils/concurrency/_pool.py
  - src/py/vertebra/server/loops.py
  - src/py/vertebra/server/channels.py
  - src/py/vertebra/server/worker/lifespan.py
  - src/py/tests/unit/utils/test_concurrency.py
  - src/py/tests/unit/server/test_runtime_tuning.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/server/test_vertebra_mount.py
files:
  - src/py/vertebra/utils/concurrency/_pool.py
  - src/py/vertebra/server/loops.py
  - src/py/vertebra/server/channels.py
  - src/py/vertebra/server/worker/lifespan.py
tests:
  - src/py/tests/unit/utils/test_concurrency.py
  - src/py/tests/unit/server/test_runtime_tuning.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/server/test_vertebra_mount.py
estimated_loc: 520
plan_revision: 3
plan_commit: f9db7db3
commit: f306a2c6
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:56:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: py-pool
    resource: repo:src/py/vertebra/utils/concurrency/_pool.py::AsyncLoopShardedResource
    title: "AsyncLoopShardedResource, SyncPool, and CapacityLimiter"
  - id: py-loops
    resource: repo:src/py/vertebra/server/loops.py::EventLoopPool
    title: "EventLoopPool shard task naming and dispatch wrappers"
  - id: py-channels
    resource: repo:src/py/vertebra/server/channels.py::ChannelBus
    title: "ChannelBus shutdown and fan-in delivery"
  - id: py-lifespan
    resource: repo:src/py/vertebra/server/worker/lifespan.py::_enter_shared_lifespan
    title: "Shared application lifespan refcounting and locking"
tags:
  - concurrency
  - loops
  - channels
  - lifespan
  - performance
  - python
---

# Harden Concurrency Primitives, EventLoopPool, ChannelBus, and Shared Lifespans

## Objective & Scope Boundary

Fix five concurrency and resource-lifecycle bugs across `utils/concurrency/_pool.py`, `server/loops.py`, `server/channels.py`, and `server/worker/lifespan.py`, while cutting per-call syscall and lock overhead in `SyncPool` and `CapacityLimiter` and collapsing redundant wrappers (`~450–550` LOC saved)[^ch-spec][^py-pool][^py-loops][^py-channels][^py-lifespan].

Scope is strictly limited to those 4 source files and 4 test files. Do not edit `server/worker/runner.py`, `server/worker/runtime.py`, or `server/mounts/middleware.py` (owned by `ch04:t06`).

## Bounded Read Manifest

- `src/py/vertebra/utils/concurrency/_pool.py` — `SyncLoopShardedResource`, `AsyncLoopShardedResource.get`, `SyncPool._ensure_executor`/`_get_loop_queue`, and `CapacityLimiter`.
- `src/py/vertebra/server/loops.py` — `EventLoopPool._install_shard_task_naming`, `_create_tracked_tasks`, `_dispatch_shard_coros`, and `stop`.
- `src/py/vertebra/server/channels.py` — `ChannelBus.on_shutdown`, `_register_stream_queue`, `publish`, `publish_sync`, and `_fan_in_local`.
- `src/py/vertebra/server/worker/lifespan.py` — `_SharedLifespanEntry` and `_enter_shared_lifespan`.
- `src/py/tests/unit/utils/test_concurrency.py`, `src/py/tests/unit/server/{test_runtime_tuning,test_vertebra_mount}.py`, and `src/py/tests/unit/framework/test_channels.py`.

## Contracts & Edge Cases

- **`AsyncLoopShardedResource.get` cold-start leak fix (`utils/concurrency/_pool.py`)**:
  - Track per-loop in-flight creation (`_init_locks: WeakKeyDictionary[AbstractEventLoop, asyncio.Lock]` or single-flight `asyncio.Future` per loop) so concurrent coroutines calling `await resource.get()` on a cold loop invoke `self._async_factory()` exactly once instead of discarding and leaking extra created resources[^py-pool].
  - Propagate factory exceptions or `CancelledError` cleanly without wedging subsequent waiters.
- **Trim `SyncPool` & `CapacityLimiter` syscalls and locks (`utils/concurrency/_pool.py`)**:
  - Replace per-call `os.getpid()` syscalls with a module-level `_FORK_EPOCH: int` incremented via `os.register_at_fork(after_in_child=...)` on POSIX (falling back cleanly where `register_at_fork` is absent)[^py-pool].
  - Read `self._executor` and `self._loop_queues` lock-free when `self._fork_epoch == _FORK_EPOCH` (via snapshot dict / fast path), acquiring locks only on cold init or post-fork reset.
  - In `CapacityLimiter.__aenter__`/`__aexit__`, retain the acquired loop-affine `asyncio.Semaphore` per entry (or cache loop -> semaphore lock-free on the hot path) so `async with limiter:` performs zero locks and zero `os.getpid()` syscalls on warm calls while keeping standalone `acquire()`/`release()` and `total_tokens.setter` reset semantics intact.
- **`EventLoopPool` eager-start naming fix & wrapper collapse (`server/loops.py`)**:
  - Remove the mutable closure variable `pending_name` shared across re-entrant `create_task` calls in `_install_shard_task_naming`, which corrupted task names when Python 3.12+ eager tasks synchronously spawned child tasks[^py-loops].
  - Collapse the triple `create_task` wrapper (`_create_tracked_tasks` -> `_named_create_task` -> `orig_create_task` -> `_shard_task_factory`) into a single `_shard_task_factory` registered via `loop.set_task_factory(...)` that assigns default names and `should_start_eagerly(coro, eager_start)` directly (keeping a minimal fallback only if `set_task_factory` raises `AttributeError`/`NotImplementedError`).
- **`ChannelBus` shutdown & cross-thread publish fixes (`server/channels.py`)**:
  - In `ChannelBus.on_shutdown()`, never crash with `asyncio.QueueFull` when a subscriber queue is full: evict one stale item (`get_nowait` under `suppress(QueueEmpty)`) before enqueuing the `None` shutdown sentinel, and deliver off-loop sentinels via the queue's owning loop[^py-channels].
  - Record `(queue, loop)` when registering subscriber queues in `_register_stream_queue`; in `_fan_in_local` and `close_subscriber`, check whether the current running loop matches the queue's owning loop and marshal enqueue/eviction via `owner_loop.call_soon_threadsafe(...)` when called from another thread (such as `publish_sync` or a synchronous changefeed listener)[^py-channels].
  - Deduplicate repeated `ChannelEnvelope` framing across `publish` and `publish_sync`.
- **`_enter_shared_lifespan` concurrent startup/shutdown race fix (`server/worker/lifespan.py`)**:
  - Keep `entry` registered in `_SHARED_LIFESPANS` (or hold `entry.lock` around both `stack_to_close.close()` and removal from `_SHARED_LIFESPANS`) so a new entrant cannot create a second `_SharedLifespanEntry` and run `startup()` concurrently while the previous exit is still running `shutdown()` on the same `app_obj`[^py-lifespan].
  - Handle re-entry after shutdown cleanly: if a concurrent thread arrives while `entry` is closing, it waits on `entry.lock` and either re-starts on the same entry or re-fetches a fresh entry after shutdown finishes, never executing overlapping startup and shutdown.

## Test Matrix

- **`AsyncLoopShardedResource` single-flight cold start**: Launch 16 concurrent `asyncio.gather(*(res.get() for _ in range(16)))` tasks with an async factory yielding across `asyncio.sleep(0)` and assert factory call count is strictly `1`, plus test retry after an initial factory exception.
- **`SyncPool` & `CapacityLimiter` hot path**: Assert zero `os.getpid()` calls on warm `SyncPool.submit_async` and `async with CapacityLimiter(4)` invocations (spy on `os.getpid`), verify `total_tokens` setter reset, and verify simulated fork-epoch bump resets executor and semaphores cleanly.
- **`EventLoopPool` eager-start naming**: Spawn an eager coroutine that synchronously creates a nested child task with an explicit name and another without a name; verify both parent and child receive distinct, uncorrupted shard/explicit names.
- **`ChannelBus` full-queue shutdown & cross-thread publish**: Fill a `maxsize=1` subscriber queue, call `await bus.on_shutdown()`, and assert clean shutdown with zero `QueueFull` exception and clean subscriber exit; call `bus.publish_sync(...)` from a worker thread while an async subscriber consumes on an event loop and assert reliable delivery.
- **`_enter_shared_lifespan` startup/shutdown serialization**: Inject a barrier/sleep in `app.shutdown()`, exit the first worker while a second worker thread enters `_enter_shared_lifespan(app_obj)` concurrently, and assert strict non-overlapping lifecycle events (`startup -> shutdown -> startup -> shutdown`).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/utils/concurrency/_pool.py src/py/vertebra/server/loops.py src/py/vertebra/server/channels.py src/py/vertebra/server/worker/lifespan.py
uv run --no-sync mypy src/py/vertebra/utils/concurrency/_pool.py src/py/vertebra/server/loops.py src/py/vertebra/server/channels.py src/py/vertebra/server/worker/lifespan.py
uv run --no-sync pytest src/py/tests/unit/utils/test_concurrency.py src/py/tests/unit/server/test_runtime_tuning.py src/py/tests/unit/framework/test_channels.py src/py/tests/unit/server/test_vertebra_mount.py -q --tb=short
```

## Acceptance Criteria

- [ ] `AsyncLoopShardedResource.get` executes its async factory at most once under concurrent cold-start contention.
- [ ] `SyncPool` and `CapacityLimiter` avoid per-call `os.getpid()` syscalls and redundant lock acquisitions on warm paths while preserving fork safety.
- [ ] `EventLoopPool` fixes eager-start task naming corruption and removes redundant `create_task` wrapping layers.
- [ ] `ChannelBus` handles full subscriber queues on `on_shutdown` without crashing and marshals cross-thread `_fan_in_local` deliveries onto each queue's owning loop.
- [ ] `_enter_shared_lifespan` serializes shutdown and subsequent startup for the same `app_obj` with zero concurrent overlap, and all targeted checks pass.

[^ch-spec]: `../spec.md`
[^py-pool]: `src/py/vertebra/utils/concurrency/_pool.py::AsyncLoopShardedResource`
[^py-loops]: `src/py/vertebra/server/loops.py::EventLoopPool`
[^py-channels]: `src/py/vertebra/server/channels.py::ChannelBus`
[^py-lifespan]: `src/py/vertebra/server/worker/lifespan.py::_enter_shared_lifespan`
