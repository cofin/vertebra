---
type: Task
id: "ch06-performance-optimizations:t07"
chapter_id: ch06-performance-optimizations
title: "Pass Worker's startup-compiled middleware pipeline into dispatch_batch"
description: "Accept keyword-only app_middleware_pipeline in dispatch_batch, _dispatch_app_middleware_partition, and _build_middleware_batch_coros, and wire _WorkerRuntime.app_middleware_pipeline from worker.py without module-level cache globals."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/server/_dispatch.py:145-185"
  - "src/py/vertebra/server/_dispatch.py:512-546"
  - "src/py/vertebra/server/_dispatch.py:715-741"
  - "src/py/vertebra/server/worker.py:398-426"
  - "src/py/vertebra/server/worker.py:850-925"
  - "src/py/tests/unit/server/test_dispatch.py:1-140"
files:
  - src/py/vertebra/server/_dispatch.py
  - src/py/vertebra/server/worker.py
tests:
  - src/py/tests/unit/server/test_dispatch.py
estimated_loc: 65
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-server-dispatch
    resource: src/py/vertebra/server/_dispatch.py
    title: "Request batch partitioning, middleware pipeline, and native dispatch"
  - id: src-server-worker
    resource: src/py/vertebra/server/worker.py
    title: "Worker batch loop and precompiled middleware pipeline"
tags:
  - performance
  - dispatch
  - middleware
  - python
completed_at: 2026-12-10T00:34:39Z
blocked_reason: null
---

# Task t07: Pass `Worker`'s Startup-Compiled Middleware Pipeline into `dispatch_batch`

## Objective & Scope Boundary

Stop recompiling the worker middleware chain on mixed-mount batches (`perf-07`, `REQ-17`) in `src/py/vertebra/server/_dispatch.py` [^src-server-dispatch] and `src/py/vertebra/server/worker.py` [^src-server-worker]. Reuse the `app_middleware_pipeline` already compiled once and attached onto `_WorkerRuntime` (`src/py/vertebra/server/worker.py:400-424`) by wiring it directly into `dispatch_batch` with zero module-level cache globals. Do not modify `_AsyncErrorStub` or `_guard_native_coro` lines (owned by `t15`).

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py:145-185`: Inspect `dispatch_batch` signature and middleware partition branch.
- `src/py/vertebra/server/_dispatch.py:512-546`: Inspect `_dispatch_app_middleware_partition` and `_compile_worker_middleware_pipeline`.
- `src/py/vertebra/server/_dispatch.py:715-741`: Inspect `_build_middleware_batch_coros`.
- `src/py/vertebra/server/worker.py:398-426`: Inspect `_WorkerRuntime` startup compilation of `app_middleware_pipeline`.
- `src/py/vertebra/server/worker.py:850-925`: Inspect `Worker._process_batch` forwarding `app_middleware_pipeline` to `_process_native_batch` and calling `dispatch_batch` on mixed-mount batches.
- `src/py/tests/unit/server/test_dispatch.py:1-140`: Inspect existing `dispatch_batch` and worker middleware pipeline tests.

## Symbol & Signature Contracts

Update `src/py/vertebra/server/_dispatch.py` [^src-server-dispatch]:

- Extend `dispatch_batch` with keyword-only `app_middleware_pipeline: NextHandler | None = None`:
  - Trigger `_dispatch_app_middleware_partition` when `app_middleware_pipeline is not None or app_middleware`, forwarding both `app_middleware=app_middleware` and `app_middleware_pipeline=app_middleware_pipeline`.
- Extend `_dispatch_app_middleware_partition` to accept `app_middleware: Sequence[MiddlewareCallable] | None = None` and `app_middleware_pipeline: NextHandler | None = None`, forwarding both to `_build_middleware_batch_coros`.
- Extend `_build_middleware_batch_coros` to accept `app_middleware: Sequence[MiddlewareCallable] | None = None` and `app_middleware_pipeline: NextHandler | None = None`:
  - When `app_middleware_pipeline is not None`: collect `requests` directly from `(partitioned.sync_native, partitioned.sync_thread, partitioned.async_native)` and `partitioned.unmatched`, skipping `batch_handlers: dict[int, HandlerSpec]` construction and `_compile_worker_middleware_pipeline`, and return `[_run_worker_middleware_request(app_middleware_pipeline, request, dispatch_ctx, active_submit) for request in requests]`.
  - When `app_middleware_pipeline is None` and `app_middleware` is provided (for direct unit-test callers): keep existing per-batch compilation via `_compile_worker_middleware_pipeline(app_middleware, batch_handlers, dispatch_ctx, executor, contexts_premerged=contexts_premerged)`.
- Do NOT introduce any module-level cache dictionary, lock, or `ContextVar` handler map; pipeline ownership stays strictly scoped to `_WorkerRuntime` so worker shutdown releases all references cleanly.

Update `src/py/vertebra/server/worker.py` [^src-server-worker]:

- At the mixed-mount `dispatch_batch(...)` call site (`src/py/vertebra/server/worker.py:910-921`), pass `app_middleware_pipeline=app_middleware_pipeline` alongside `app_middleware=app_middlewares or None` so `Worker` reuses its startup-compiled `_WorkerRuntime.app_middleware_pipeline` on mixed-mount batches just as `_process_native_batch` already does.

## Edge Cases & Error Semantics

- **Mixed-mount batches with middleware**: Native sync, sync-thread, async, and unmatched 404 requests run through `app_middleware_pipeline`, while `partitioned.mounts` continue dispatching to their ASGI, RSGI, or WSGI mount runners unaffected.
- **Precompiled pipeline passed with `app_middleware=None`**: Passing `app_middleware_pipeline=pipeline` alone triggers middleware dispatch without requiring callers to also pass `app_middleware`.
- **Missing scheduler with precompiled pipeline**: Calling `dispatch_batch(..., scheduler=None, app_middleware_pipeline=pipeline)` raises the same `RuntimeError` as passing `app_middleware` without an `EventLoopPool`.
- **Zero reference retention**: Because `app_middleware_pipeline` is held solely on `_WorkerRuntime`, reloading an app or shutting down a worker frees middleware closures, `ExceptionDispatchContext`, and `ThreadPoolExecutor` instances immediately.

## Public-Seam Test Blueprint

Update `src/py/tests/unit/server/test_dispatch.py`:

- Verify passing a precompiled `app_middleware_pipeline` into `dispatch_batch` (with `app_middleware=None`) executes matched sync, async, and unmatched 404 requests through that pipeline with expected headers and status codes while dispatching mounted sub-apps independently.
- Verify `Worker._process_batch` on a mixed-mount batch with `app_middleware_pipeline` executes native routes through the supplied pipeline (verified via observable response headers and mount output) and still works for direct `dispatch_batch(..., app_middleware=...)` callers when `app_middleware_pipeline=None`.
- Verify `dispatch_batch(..., scheduler=None, app_middleware_pipeline=pipeline)` raises `RuntimeError`.

## Verification

Run dispatch unit tests and static checks:

```bash
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/tests/unit/server/test_dispatch.py
uv run --no-sync mypy src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py src/py/tests/unit/server/test_dispatch.py
uv run --no-sync pyright src/py/vertebra/server/_dispatch.py src/py/vertebra/server/worker.py
```

## Acceptance Criteria

- [ ] `dispatch_batch`, `_dispatch_app_middleware_partition`, and `_build_middleware_batch_coros` accept keyword-only `app_middleware_pipeline: NextHandler | None = None` and skip per-batch compilation when provided.
- [ ] `Worker._process_batch` forwards `_WorkerRuntime.app_middleware_pipeline` into `dispatch_batch` on mixed-mount batches.
- [ ] Zero module-level middleware cache globals or strong-reference dicts are introduced.
- [ ] Direct `dispatch_batch(..., app_middleware=...)` callers and mixed-mount batches behave identically.
- [ ] All targeted pytest, Ruff, Mypy, and Pyright checks pass.

## Notes & Discoveries

- `Worker._init_runtime` already compiles `app_middleware_pipeline` once at startup (`src/py/vertebra/server/worker.py:400-409`) and attaches it to `_WorkerRuntime`; forwarding it at `src/py/vertebra/server/worker.py:910-921` closes the sole production per-batch recompilation gap cleanly.

[^src-server-dispatch]: `src/py/vertebra/server/_dispatch.py` — Request batch partitioning, middleware pipeline, and native dispatch.
[^src-server-worker]: `src/py/vertebra/server/worker.py` — Worker batch loop and precompiled middleware pipeline.
