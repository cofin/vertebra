---
type: Task
id: "ch01-server-runtime:t01"
chapter_id: ch01-server-runtime
title: "Remove scheduler, batch, and per-batch recomputation checks"
description: "Type the async dispatch path on EventLoopPool and RequestBatch, delete hasattr scheduler probes, hoist per-batch constants in Worker._process_batch to startup, and keep the sync-native result ladder inline."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch01-server-runtime:t20"
read_set:
  - "src/py/vertebra/server/_dispatch.py::_schedule_coros"
  - "src/py/vertebra/server/_dispatch.py::dispatch_batch"
  - "src/py/vertebra/server/worker.py::Worker._process_batch"
  - "src/py/vertebra/server/worker.py::Worker.run"
  - "src/py/vertebra/server/worker.py::_instantiate_mount_runners"
  - "src/py/vertebra/server/_loops.py::EventLoopPool"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/ffi/test_ffi.py
tests:
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_asgi_sse.py
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_worker_exceptions.py
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 140
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T06:22:00Z"
last_verified_commit: 4c83b515
last_reviewed_commit: null
verification_evidence: "pytest 341 passed, ruff/mypy/pyright exit 0, dispatch_compiled_batch 80.1k ops/s, dispatch_compiled_async_batch 13.0k ops/s"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T06:22:00Z"
commit: 4c83b515
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md
    title: "Scout findings 7 and 8"
  - id: loops
    resource: src/py/vertebra/server/_loops.py
    title: "EventLoopPool"
tags:
  - server
  - hot-path
  - dispatch
---

# Remove scheduler, batch, and per-batch recomputation checks

## Objective & Scope Boundary

Delete duck typing on Vertebra's own scheduler and batch types in the async dispatch path, and compute per-batch constants once at startup [^scout]. Class: `equivalent` in production. Tests that pass a bare event loop as the scheduler move onto `EventLoopPool` [^loops].

Out of scope: the `if not async_mode:` branch of `dispatch_batch` (`t06`), `vr_cls` (`t07`), `error_handler` (`t08`), and `getattr` on `Request` (`t09`).

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py::_schedule_coros`, the async half of `dispatch_batch` (from `active_submit = ...` to the end), and the RSGI mount block inside it.
- `src/py/vertebra/server/worker.py::Worker._process_batch`, `Worker.run` (where `_process_batch` is called), and `_instantiate_mount_runners`.
- `src/py/vertebra/server/_loops.py::EventLoopPool` for `spawn_batch`, `primary_loop`, `next_loop`, and `size`.

## Contracts & Edge Cases

- `_schedule_coros(scheduler: EventLoopPool, coros)` calls `scheduler.spawn_batch(coros)` directly. Delete the `AbstractEventLoop`, `primary_loop`, and `loop` branches. If `_create_tasks_batch` and `_gather_coros_inline` lose every caller, delete them.
- `dispatch_batch` async half: annotate `scheduler: EventLoopPool`; replace `active_scheduler = scheduler or loop` with `scheduler`. Delete `_ = handlers` and keep the parameter until `t06` drops it.
- RSGI mounts in the async half: call `adapter.spawn_batch(..., loop=scheduler.next_loop())` when `use_native_batch_submit`, else `adapter.run_single(req)`. Delete `hasattr(adapter, "spawn_batch")`, `hasattr(a, "run_single")`, `hasattr(scheduler, "next_loop")`, and the `isinstance(target_loop, AbstractEventLoop)` check. `RsgiAdapter` defines both methods.
- `_instantiate_mount_runners(scheduler: EventLoopPool, ...)`: use `scheduler.primary_loop` directly.
- `Worker._process_batch`: drop the second `isinstance(batch, RequestBatch)` reserved-id scan only if `get_batch` returns `RequestBatch` only; verify with `git grep -n "_process_batch(" src/py/vertebra`. Keep the single-root `isinstance(batch, RequestBatch)` guards when a list can reach them after reserved-id filtering.
- Hoist `can_use_drive_native` inputs that are fixed at startup (`self._error_handler is None`, `loop_pool.size == 1`) into one boolean computed in `Worker.run` and passed to `_process_batch`. Replace `getattr(loop_pool, "size", 1)` with `loop_pool.size`.
- Compute `_has_custom_not_found(base_ctx)` once per worker, not per unmatched request.
- Test the reserved handler id at most once per request.
- Perf guard: keep the sync-native result ladder inline inside `Worker._process_batch`; never extract a per-request helper call frame (such as `_route_sync_result(...)`) inside the sync-native inner loop.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Async native batch | `EventLoopPool` with one loop, async handler | Response submitted, behavior unchanged |
| Multi-loop pool | `EventLoopPool(size=2)` | `_guard_native_coro` path not taken; coroutines spawned |
| RSGI mount | Mounted RSGI app under `dispatch_batch(async_mode=True)` | Response submitted through `spawn_batch` |
| Unmatched request with custom not-found | Worker batch | Custom handler runs once per request |
| Test passing a bare loop | `test_asgi_sse.py` SSE streaming test | Rewritten to pass an `EventLoopPool`; still streams |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_asgi_sse.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_worker_exceptions.py src/py/tests/unit/ffi/test_ffi.py -q --tb=short
make bench-micro
```

Run `make bench-micro` before the edit and after it, and record the `dispatch_compiled_batch`, `dispatch_compiled_async_batch`, and `asgi_dispatch_batch` results in `verification_evidence`.

## Acceptance Criteria

- `git grep -nE 'hasattr\((scheduler|adapter|a), ' src/py/vertebra/server/_dispatch.py` returns only lines inside the `if not async_mode:` branch.
- `getattr(loop_pool, "size"` no longer appears in `server/worker.py`.
- The sync-native result ladder stays inline inside `Worker._process_batch`.
- The listed tests pass and `make bench-micro` shows no regression in `dispatch_compiled_batch` or `dispatch_compiled_async_batch`.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-server-cli-utils.md` — Scout findings 7 and 8.
[^loops]: `src/py/vertebra/server/_loops.py` — EventLoopPool.
