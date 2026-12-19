---
type: Task
id: "ch04:t06"
chapter_id: ch04-python-core-server-pipeline
title: "Fix Coercion Cache, Worker Batch Fast Paths, Direct Submit, and Mount Runner"
description: "Fix StructMeta cache bypass in coercion.py with CopyOnWriteBoundedCache, wire observation-only before_send and ch02 batch.has_reserved() into worker/batch dispatch, defer WS header conversion to OP_OPEN, fix _notify_direct_submit_from_box identity bug, and fix MiddlewareMountRunner.spawn_batch idle inline loop drop."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on:
  - "ch04:t02"
  - "ch04:t03"
  - "ch04:t05"
read_set:
  - src/py/vertebra/server/responses/coercion.py
  - src/py/vertebra/server/responses/background.py
  - src/py/vertebra/server/worker/runner.py
  - src/py/vertebra/server/worker/runtime.py
  - src/py/vertebra/server/dispatch/batch.py
  - src/py/vertebra/server/protocols/asgi/ws_bridge.py
  - src/py/vertebra/server/mounts/middleware.py
  - src/py/vertebra/utils/_weak_cache.py
  - src/py/vertebra/server/dispatch/exceptions.py
  - src/py/tests/unit/server/test_responses_fastpaths.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_mount_pipeline.py
  - src/py/tests/unit/server/test_websocket_asgi.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
files:
  - src/py/vertebra/server/responses/coercion.py
  - src/py/vertebra/server/responses/background.py
  - src/py/vertebra/server/worker/runner.py
  - src/py/vertebra/server/worker/runtime.py
  - src/py/vertebra/server/dispatch/batch.py
  - src/py/vertebra/server/protocols/asgi/ws_bridge.py
  - src/py/vertebra/server/mounts/middleware.py
tests:
  - src/py/tests/unit/server/test_responses_fastpaths.py
  - src/py/tests/unit/server/test_worker.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_mount_pipeline.py
  - src/py/tests/unit/server/test_websocket_asgi.py
  - src/py/tests/unit/testing/test_background_response_and_direct_submit.py
estimated_loc: 720
plan_revision: 3
plan_commit: f9db7db3
commit: null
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
  - id: py-coercion
    resource: repo:src/py/vertebra/server/responses/coercion.py::_classify_return_type
    title: "Return classification lru_cache bypass and async submission"
  - id: py-background
    resource: repo:src/py/vertebra/server/responses/background.py::_invoke_on_complete
    title: "Direct-submit completion callback dispatch"
  - id: py-worker-runner
    resource: repo:src/py/vertebra/server/worker/runner.py::Worker
    title: "Worker batch loop, reserved ID scan, and WS bridge forwarding"
  - id: py-worker-runtime
    resource: repo:src/py/vertebra/server/worker/runtime.py::start_runtime_mounts
    title: "Worker runtime drive_native_batch eligibility"
  - id: py-dispatch-batch
    resource: repo:src/py/vertebra/server/dispatch/batch.py::dispatch_batch
    title: "Partitioned batch dispatch and before_send handling"
  - id: py-ws-bridge
    resource: repo:src/py/vertebra/server/protocols/asgi/ws_bridge.py::AsgiWebSocketRequest
    title: "ASGI WebSocket bridge request snapshot"
  - id: py-mount-mw
    resource: repo:src/py/vertebra/server/mounts/middleware.py::MiddlewareMountRunner
    title: "MiddlewareMountRunner.spawn_batch loop scheduling"
tags:
  - worker
  - coercion
  - dispatch
  - mounts
  - websocket
  - performance
  - python
---

# Fix Coercion Cache, Batch Dispatch, and Mounts

## Objective & Scope Boundary

Fix the `StructMeta` cache bypass in `coercion.py` using `CopyOnWriteBoundedCache` from `ch04:t02`, wire `ch04:t03`'s observation-only `before_send` split and `ch02`'s `batch.has_reserved()` into `worker/{runner,runtime}.py`, `dispatch/batch.py`, and `responses/coercion.py`, defer WebSocket header materialization to `OP_OPEN`, fix `_notify_direct_submit_from_box` identity mismatch in `background.py`, and fix `MiddlewareMountRunner.spawn_batch` dropping requests on idle inline loops (`~850–1,000` LOC saved via deduplicated sync/direct-submit dispatch)[^ch-spec][^py-coercion][^py-background][^py-worker-runner][^py-worker-runtime][^py-dispatch-batch][^py-ws-bridge][^py-mount-mw].

Scope is strictly limited to the 7 listed source files and 6 listed test files. Preserve `ch01`'s lock-free `Worker.handle_sigterm` and async-aware `LameDuckController` refcounting.

## Bounded Read Manifest

- `src/py/vertebra/server/responses/coercion.py` — `_BASE_RETURN_KINDS`, `_cached_return_kind`, `_classify_return_type`, and `_await_async_item`.
- `src/py/vertebra/server/responses/background.py` — `_notify_direct_submit`, `_notify_direct_submit_async`, `_invoke_on_complete`, and `_invoke_on_complete_async`.
- `src/py/vertebra/server/worker/runner.py` — `_process_batch`, `_process_native_batch`, `_handle_websocket_request`, `_set_status_box`, and `_notify_direct_submit_from_box`.
- `src/py/vertebra/server/worker/runtime.py` — `can_use_drive_native` computation in `start_runtime_mounts`.
- `src/py/vertebra/server/dispatch/batch.py` — `dispatch_batch` sync-native, sync-thread, and async-native pipelines.
- `src/py/vertebra/server/protocols/asgi/ws_bridge.py` — `AsgiWebSocketRequest` and `OP_OPEN` header consumption.
- `src/py/vertebra/server/mounts/middleware.py` — `MiddlewareMountRunner.spawn_batch`.
- `src/py/vertebra/utils/_weak_cache.py` and `src/py/vertebra/server/dispatch/exceptions.py` — Read-only contracts from `ch04:t02` and `ch04:t03`.

## Contracts & Edge Cases

- **Lock-free `StructMeta`-safe return classifier (`server/responses/coercion.py`)**:
  - Replace `@functools.lru_cache` + `if type(raw_type) is not type:` bypass with `CopyOnWriteBoundedCache[type[Any], int](maxsize=_RETURN_KIND_CACHE_MAX)` checked after `_BASE_RETURN_KINDS.get(raw_type)`[^py-coercion].
  - Gate cache insertion on `type(raw_type).__hash__ is type.__hash__ and type(raw_type).__eq__ is type.__eq__` so `msgspec.Struct` (`StructMeta`), `Enum`, `ABCMeta`, Pydantic models, and standard classes hit O(1) lock-free caching without ever invoking overridden user metaclass `__eq__` or `__hash__`.
- **Observation-only `before_send` fast paths (`worker/runtime.py`, `worker/runner.py`, `dispatch/batch.py`, `responses/coercion.py`)**:
  - Keep `runtime.can_use_drive_native = True` when `worker._exception_context.has_custom_pipeline` is `False` and `not worker._exception_context.has_header_emitting_observation_before_send` (i.e., zero-header observation hooks such as `ZPagesPlugin` and `TelemetryPlugin(propagate_trace_headers=False)`), while keeping sync batched `submit_batch_raw` active for ALL observation-only hooks including default `TelemetryPlugin(propagate_trace_headers=True)`[^py-worker-runtime].
  - On sync native paths in `worker/runner.py` and `dispatch/batch.py`, when `not effective_ctx.has_mutating_before_send`: stay on batched `submit_batch_raw(raw_items)`, invoke `apply_observation_before_send_sync(req, status, effective_ctx.observation_before_send)` once per plain item (calling `_RequestSpanHook`'s unified `on_direct_submit` to finalize the span and emit matching compact `traceparent` header bytes without allocating `Response`), and append any returned compact binary headers to the item's raw header bytes; on explicit `Response` returns, invoke each observation hook as `hook(response, req)` rather than appending raw bytes so `set_header_if_absent` semantics are preserved[^py-worker-runner][^py-dispatch-batch].
  - On unmatched 404 fast path when only observation hooks exist (`not self._has_custom_not_found`), append `(req_id, 404, b"not found")` with any compact binary headers returned by `apply_observation_before_send_sync(req, 404, ...)` without allocating `NotFoundException` or `Response`.
  - On async native paths, preserve `drive_native_batch` for zero-header observation hooks (`drive_native_enabled` is `True` and `not effective_ctx.has_header_emitting_observation_before_send`, wrapping the coroutine with a lightweight status observer only when `observation_before_send` is non-empty); route header-emitting async observation hooks (default `TelemetryPlugin(propagate_trace_headers=True)`) through `_await_async_item`, which skips `_materialize_response` on plain returns when `not ctx.has_mutating_before_send` and submits via `active_submit_raw` with appended compact binary headers returned by `apply_observation_before_send_async`, while calling `hook(response, req)` on explicit `Response` objects to preserve `set_header_if_absent`[^py-coercion].
- **`batch.has_reserved()` & lazy WebSocket headers (`worker/runner.py`, `ws_bridge.py`)**:
  - In `Worker._process_batch` and `_process_native_batch`, call `batch.has_reserved()` when `isinstance(batch, RequestBatch)` (falling back to Python scanning only for non-`RequestBatch` sequence test doubles), skipping per-request reserved-ID checks in the loop when `has_reserved` is `False`[^py-worker-runner].
  - In `Worker._handle_websocket_request`, inspect the opcode byte (`body[0] == OP_OPEN`) and call `req.headers.asgi_items()` only on `OP_OPEN` handshakes; pass an empty header list/tuple on `OP_TEXT`, `OP_BINARY`, and `OP_CLOSE` frames (`AsgiWebSocketRequest` keeps full compatibility when callers pass explicit `headers`)[^py-worker-runner][^py-ws-bridge].
- **`_notify_direct_submit_from_box` identity bug fix (`responses/background.py`, `worker/runner.py`, `dispatch/batch.py`)**:
  - Move `_set_status_box` and `_notify_direct_submit_from_box` into `server/responses/background.py` and have `_invoke_on_complete` and `_invoke_on_complete_async` recognize both `_notify_direct_submit` and `_notify_direct_submit_from_box` partials so sync callers pass `scheduler=scheduler` and async callers await `_notify_direct_submit_async(ctx, req, status_box[0])`[^py-background].
  - Remove duplicate definitions of `_set_status_box` / `_notify_direct_submit_from_box` from `worker/runner.py` and `dispatch/batch.py`.
- **`MiddlewareMountRunner.spawn_batch` idle inline loop fix (`server/mounts/middleware.py`)**:
  - Route `spawn_batch` through `self._scheduler.spawn_batch(coros)` when `loop is None` (or when `loop` is the scheduler's idle inline primary loop and `not loop.is_running()`), ensuring requests are executed via `run_until_complete` instead of silently enqueued onto a stopped inline loop via `call_soon_threadsafe`[^py-mount-mw].

## Test Matrix

- **`StructMeta` return-type caching**: Verify `_classify_return_type(MyStruct)` hits `CopyOnWriteBoundedCache` on repeated calls (single classification invocation), while a custom metaclass raising in `__eq__`/`__hash__` still classifies without invoking either dunder.
- **Observation-only `before_send` fast paths**: Run a `Worker` with `ZPagesPlugin`, `TelemetryPlugin(TelemetryConfig(propagate_trace_headers=False))`, and default `TelemetryPlugin()` (`propagate_trace_headers=True`): assert `runtime.can_use_drive_native is True` and async batches invoke `drive_native_batch` for zero-header hooks (`ZPagesPlugin`, `propagate_trace_headers=False`), sync batches submit via `submit_batch_raw` in a single batch call for all three configurations, async default `propagate_trace_headers=True` skips `_materialize_response` on plain returns via `_await_async_item` + `active_submit_raw`, `/rpcz` and `SpanExporter` record accurate counts/spans, and default `propagate_trace_headers=True` emits `traceparent` headers whose `span_id` matches the recorded span while preserving `set_header_if_absent` on explicit `Response` objects.
- **`batch.has_reserved()` & lazy WS headers**: Verify `RequestBatch.has_reserved()` avoids iterating the batch on single-root ASGI/RSGI/WSGI fast paths; verify `OP_TEXT` / `OP_BINARY` / `OP_CLOSE` frames never call `req.headers.asgi_items()`, while `OP_OPEN` still delivers full handshake headers.
- **`_notify_direct_submit_from_box` async & sync**: Verify an async `on_direct_submit` hook attached to a direct-submit streaming response is awaited cleanly via `_invoke_on_complete_async` and scheduled via `scheduler` in sync dispatch with the final updated status from `status_box[0]`.
- **`MiddlewareMountRunner.spawn_batch` idle inline loop**: Construct an inline single-loop `EventLoopPool(size=1, inline_single_loop=True)` without calling `loop.run_forever()`, call `runner.spawn_batch([req])`, and assert the response is submitted instead of dropped.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/responses/coercion.py src/py/vertebra/server/responses/background.py src/py/vertebra/server/worker/runner.py src/py/vertebra/server/worker/runtime.py src/py/vertebra/server/dispatch/batch.py src/py/vertebra/server/protocols/asgi/ws_bridge.py src/py/vertebra/server/mounts/middleware.py
uv run --no-sync mypy src/py/vertebra/server/responses/coercion.py src/py/vertebra/server/responses/background.py src/py/vertebra/server/worker/runner.py src/py/vertebra/server/worker/runtime.py src/py/vertebra/server/dispatch/batch.py src/py/vertebra/server/protocols/asgi/ws_bridge.py src/py/vertebra/server/mounts/middleware.py
uv run --no-sync pytest src/py/tests/unit/server/test_responses_fastpaths.py src/py/tests/unit/server/test_worker.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_mount_pipeline.py src/py/tests/unit/server/test_websocket_asgi.py src/py/tests/unit/testing/test_background_response_and_direct_submit.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_classify_return_type` caches `msgspec.Struct` and standard classes in lock-free `CopyOnWriteBoundedCache` without invoking custom metaclass `__eq__`/`__hash__`.
- [ ] `ZPagesPlugin` and `TelemetryPlugin(propagate_trace_headers=False)` preserve `drive_native_batch`, all observation-only hooks (including default `TelemetryPlugin(propagate_trace_headers=True)`) preserve batched `submit_batch_raw` on sync paths and zero-`Response` `active_submit_raw` on async plain returns while recording exact metrics, spans, and matching `span_id` `traceparent` headers (invoking `hook(response, req)` to preserve `set_header_if_absent` on explicit `Response` objects).
- [ ] `Worker` consumes `batch.has_reserved()` on `RequestBatch` and calls `req.headers.asgi_items()` only for `OP_OPEN` WebSocket frames.
- [ ] `_invoke_on_complete` / `_invoke_on_complete_async` recognize `_notify_direct_submit_from_box`, and `MiddlewareMountRunner.spawn_batch` executes requests on idle inline loops without drops.
- [ ] All targeted `ruff`, `mypy`, and `pytest` checks pass.

[^ch-spec]: `../spec.md`
[^py-coercion]: `src/py/vertebra/server/responses/coercion.py::_classify_return_type`
[^py-background]: `src/py/vertebra/server/responses/background.py::_invoke_on_complete`
[^py-worker-runner]: `src/py/vertebra/server/worker/runner.py::Worker`
[^py-worker-runtime]: `src/py/vertebra/server/worker/runtime.py::start_runtime_mounts`
[^py-dispatch-batch]: `src/py/vertebra/server/dispatch/batch.py::dispatch_batch`
[^py-ws-bridge]: `src/py/vertebra/server/protocols/asgi/ws_bridge.py::AsgiWebSocketRequest`
[^py-mount-mw]: `src/py/vertebra/server/mounts/middleware.py::MiddlewareMountRunner`
