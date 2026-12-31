---
type: Guide
title: "Python Server, Worker Loop & Protocol Adapters Domain"
description: "Canonical domain types for Vertebra's Python worker runtime, EventLoopPool, RouteDispatchProvider, BatchDispatchPlan, mounted Vertebra apps, Rust ASGI/RSGI drivers, WSGI adapter, server platform, and process supervision."
status: stable
tags:
  - domains
  - server
  - worker
  - asgi
  - rsgi
  - wsgi
generated:
  by: flow/0.40.0
  at: "2026-12-11T22:31:05Z"
verified:
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-learn
    at: "2026-12-11T22:31:05Z"
    commit: e3b2529c
  - by: agent:flow-executor
    at: "2026-12-11T12:00:00Z"
    commit: 5f60d582
  - by: agent:flow-executor
    at: "2026-12-06T06:15:00Z"
    commit: c111e2ea
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-13T06:06:00Z"
    commit: 05d88d00
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: worker-tree
    resource: repo:src/py/vertebra/server/mounts/runners.py::build_mount_runners
    title: Worker mount tree and lifespans
  - id: worker-middleware
    resource: repo:src/py/vertebra/server/mounts/middleware.py::MiddlewareMountRunner
    title: Protocol middleware orchestration
  - id: asgi-mount
    resource: repo:src/rs/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel
    title: Bounded ASGI stream handoff
  - id: wsgi-mount
    resource: repo:src/rs/vertebra-py/src/wsgi/runner/mount.rs::WsgiMountCapture
    title: WSGI capture and iterator cleanup
  - id: rsgi-mount
    resource: repo:src/rs/vertebra-py/src/rsgi/mount.rs::RsgiMountProtocol
    title: RSGI mount response adapter
  - id: sink-capture
    resource: repo:src/rs/vertebra-py/src/transport/capture.rs::TestResponseSink
    title: Native test sink
  - id: type-cache
    resource: repo:src/py/vertebra/server/responses/coercion.py::_classify_return_type
    title: Return type classification via CopyOnWriteBoundedCache
  - id: src-server-worker-py
    resource: repo:src/py/vertebra/server/worker/runner.py
    title: "Python implementation module (src/py/vertebra/server/worker/runner.py)"
  - id: src-server-dispatch-py
    resource: repo:src/py/vertebra/server/dispatch/batch.py
    title: "BatchDispatchPlan, partition_batch, and dispatch_batch (src/py/vertebra/server/dispatch/batch.py)"
  - id: src-server-websocket-routes-py
    resource: repo:src/py/vertebra/server/dispatch/websocket.py
    title: "Native WebSocket route router and ASGI handler adapter (src/py/vertebra/server/dispatch/websocket.py)"
  - id: src-server-handler-spec-py
    resource: repo:src/py/vertebra/server/dispatch/handlers.py
    title: "HandlerSpec compilation and specialized invoker builders (src/py/vertebra/server/dispatch/handlers.py)"
  - id: src-server-guards-py
    resource: repo:src/py/vertebra/server/dispatch/guards.py
    title: "Precompiled guard plans, sync/async enforcement, and security-context resolution (src/py/vertebra/server/dispatch/guards.py)"
  - id: src-server-args-py
    resource: repo:src/py/vertebra/server/dispatch/arguments.py
    title: "Parameter and DI argument assembly (src/py/vertebra/server/dispatch/arguments.py)"
  - id: src-server-responses-py
    resource: repo:src/py/vertebra/server/responses/coercion.py
    title: "Response coercion, streaming, async completion, and worker executor lifecycle (src/py/vertebra/server/responses/coercion.py)"
  - id: src-server-exception-policy-py
    resource: repo:src/py/vertebra/server/dispatch/exceptions.py
    title: "Centralized exception resolution, traceback logging policy, and hook execution (src/py/vertebra/server/dispatch/exceptions.py)"
  - id: src-server-mounts-py
    resource: repo:src/py/vertebra/server/mounts/spec.py
    title: "Mount resolution, WorkerStartupError, and mount runner orchestration (src/py/vertebra/server/mounts/spec.py)"
  - id: src-server-loops-py
    resource: repo:src/py/vertebra/server/loops.py
    title: "Python implementation module (src/py/vertebra/server/loops.py)"
  - id: src-server-fastpath-core-py
    resource: repo:src/py/vertebra/server/routing/compiled.py
    title: "Python implementation module (src/py/vertebra/server/routing/compiled.py)"
  - id: src-server-fastpath-py
    resource: repo:src/py/vertebra/server/routing/direct.py
    title: "Python implementation module (src/py/vertebra/server/routing/direct.py)"
  - id: src-server-gil-audit-py
    resource: repo:src/py/vertebra/server/gil_audit.py
    title: "Python implementation module (src/py/vertebra/server/gil_audit.py)"
  - id: src-server-platform-py
    resource: repo:src/py/vertebra/server/platform.py
    title: "Python implementation module (src/py/vertebra/server/platform.py)"
  - id: src-server-asgi-runner-py
    resource: repo:src/py/vertebra/server/protocols/asgi/runner.py
    title: "Python implementation module (src/py/vertebra/server/protocols/asgi/runner.py)"
  - id: src-server-asgi-queues-py
    resource: repo:src/py/vertebra/server/protocols/asgi/queues.py
    title: "Python implementation module (src/py/vertebra/server/protocols/asgi/queues.py)"
  - id: src-server-rsgi-adapter-py
    resource: repo:src/py/vertebra/server/protocols/rsgi/adapter.py
    title: "Python implementation module (src/py/vertebra/server/protocols/rsgi/adapter.py)"
  - id: src-server-wsgi-adapter-py
    resource: repo:src/py/vertebra/server/protocols/wsgi/adapter.py
    title: "Python implementation module (src/py/vertebra/server/protocols/wsgi/adapter.py)"
  - id: src-supervisor-supervisor-py
    resource: repo:src/py/vertebra/supervisor/_supervisor.py
    title: "Python implementation module (src/py/vertebra/supervisor/_supervisor.py)"
  - id: src-supervisor-worker-py
    resource: repo:src/py/vertebra/supervisor/_worker.py
    title: "Python implementation module (src/py/vertebra/supervisor/_worker.py)"
  - id: src-vertebra-py-src-asgi-rs
    resource: repo:src/rs/vertebra-py/src/asgi/mod.rs
    title: "Rust ASGI module root and submodule exports (src/rs/vertebra-py/src/asgi/mod.rs)"
  - id: src-server-rsgi-websocket-py
    resource: repo:src/py/vertebra/server/protocols/rsgi/websocket.py
    title: "RSGI 2.0 WebSocket protocol served through the ASGI WebSocket session (src/py/vertebra/server/protocols/rsgi/websocket.py)"
  - id: src-vertebra-py-src-rsgi-mod-rs
    resource: repo:src/rs/vertebra-py/src/rsgi/mod.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/rsgi/mod.rs)"
  - id: src-vertebra-py-src-rsgi-scope-rs
    resource: repo:src/rs/vertebra-py/src/rsgi/scope.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/rsgi/scope.rs)"
  - id: src-vertebra-py-src-rsgi-http-rs
    resource: repo:src/rs/vertebra-py/src/rsgi/http.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/rsgi/http.rs)"
  - id: src-vertebra-py-src-wsgi-environ-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/environ.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/wsgi/environ.rs)"
  - id: src-vertebra-py-src-wsgi-runner-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/runner.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/wsgi/runner.rs)"
  - id: src-vertebra-py-src-wsgi-pool-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/pool.rs
    title: "Rust adaptive WSGI executor and lazy thread pool (src/rs/vertebra-py/src/wsgi/pool.rs)"
---

# Python Server, Worker Loop & Protocol Adapters Domain

<!-- truth: start -->
- `Worker` and `BatchDispatchPlan` execute `RequestBatch` snapshots via single-pass `all_sync_native`/`native_only` dispatch, `SyncPool` / worker thread offloads, `EventLoopPool` async shards, progressive stream frames (`submit_stream_frame`), Rust-driven ASGI/RSGI/WSGI mounts, and `MountedAppRunner` for `"vertebra"` mounts; lazy mount import, ASGI lifespan, and RSGI `__rsgi_init__` failures raise `WorkerStartupError` (exit code `78`).
- Every catch block in `dispatch/batch.py`, `responses/coercion.py`, and `Worker._process_native_batch` routes through `handle_exception_sync` / `handle_exception_async` in `dispatch/exceptions.py` with a frozen `ExceptionDispatchContext` (`exception_handlers`, `after_exception`, `before_send`, `observation_before_send`, `debug`, `error_handler`, `type_encoders`). Hooks tagged with `mark_observation_before_send` keep `drive_native_batch` and batched `submit_batch_raw` enabled. `Worker` builds the context only from `Vertebra` apps, and `compile_handler_table` pre-merges route-level handlers onto each `HandlerSpec.exception_context` at startup.
- `classify_exception_logging` is the single source of truth for logging on `vertebra.server.exceptions`, and each failure logs at most once: nothing for `WebSocketException`, for `HTTPException` below 500, or for handler-mapped responses below 500; one summary line for handler-mapped responses at 500 or above (a traceback when the handler is marked by `log_traceback_opt_in`); a traceback for unhandled `HTTPException` at 500 or above, unmapped crashes, and failures inside an exception handler.
- `compile_handler_spec` precompiles guards into `GuardPlan` / `GuardArg` bindings (`request`, `route`, `state`, `app`, `security_context`, `principal`, parameter markers, and `app`- or `request`-scoped DI), so dispatch does no per-request signature inspection; other scopes raise `DIScopeError` at compile time. `AsyncErrorStub(request_id, method, path)` carries request metadata across `await` without retaining the `BatchSnapshot`.
- `loops.py` resolves `LoopBackend` (`auto`, `uvloop`, `winloop`, `rloop`, `zuvloop`, `asyncio`) via `_LOOP_BACKEND_SPECS` (`winloop` on `win32`; `uvloop` on `posix`; `zuvloop` on all platforms; `rloop` on `posix`), and `routing/compiled.py` defines `CompiledRouteBase`, canonical `__vertebra_fastpath__` helpers, and lazy `RouteDispatchProvider` adapters (`CompiledHandlerPlan`, `QueryParamSpec`).
- `Worker._build_asgi_websocket_registry` builds `WebSocketRouter.from_app` after mount lifespans start and before co-located workers; a route conflict or compile failure raises `WorkerStartupError("/", "websocket")`, and the lifespans unwind through normal shutdown. Native sessions run on the primary loop like every bridge session. The ingress sends each reserved WebSocket and realtime operation as its own one-request batch on every backend, so the `batch_len == 1` check in `_process_batch` routes it to `_handle_reserved_request` ahead of the single-root batch drivers.
- The worker resolves the mount tree once, starts lifespans parents first, and serves each mounted `Vertebra` app through a `MountedAppRunner` that matches with the native PyO3 `Router` and resolves middleware with offload off. `wrap_mount_runners` wraps ASGI, RSGI, and WSGI runners in `MiddlewareMountRunner` only when the root has Python middleware left after dropping `rust_offloaded` classes, so mounts under a root without it keep their native batch drivers and add only the prefix lookup [^src-server-worker-py]. Details live in [Mounted Vertebra Apps in the Worker](mounted-vertebra-apps.md).
- `vertebra.supervisor` publicly exports `EmbeddedPythonRuntime`, `run_supervisor`, `build_server_command`, `find_server_binary`, `find_repo_root`, `is_packaged_server_binary`, and `worker_main`; `vertebra.server.platform` provides `CgroupQuota`, `LameDuckController`, `HealthProbeServer`, `ZPagesRegistry`, `PlatformAdapter`, and `SHMAllocationPolicy`, while `vertebra.server.gil_audit` provides `GilAuditReport`.
- `server/mounts/middleware.py` orchestrates middleware around native protocol hooks [^worker-middleware]. `AsgiStreamChannel` bounds outstanding ASGI data. `WsgiMountCapture` collects WSGI output and `RsgiMountProtocol` handles RSGI response calls [^asgi-mount][^wsgi-mount][^rsgi-mount].
- `dispatch_batch` submits natively. Tests attach a `TestResponseSink` instead of injecting a submission callback. The `server/responses/` package owns coercion and media rendering, classifying return types via `_classify_return_type` over a lock-free `CopyOnWriteBoundedCache` [^sink-capture][^type-cache].
<!-- truth: end -->

[`vertebra.server`](../../../../../src/py/vertebra/server/__init__.py) and [`vertebra.supervisor`](../../../../../src/py/vertebra/supervisor/__init__.py) host the embedded and multi-process Python worker loops, `uvloop`/`winloop`/`rloop`/`zuvloop` event-loop management, lazy import-string mounts, lazy `RouteDispatchProvider` framework adapters, and inline vectorized batch execution. They also host the Rust C-API `PyIter_Send` ASGI 3.0 and RSGI 2.0 drivers (async and `rsgi-sync`), adaptive Rust-pooled PEP 3333 WSGI adapters, container platform primitives, and process launch utilities.

## 1. Worker Loop, Event Loops, Mounts & Batch Dispatch (`worker/runner.py`, `dispatch/handlers.py`, `dispatch/guards.py`, `dispatch/arguments.py`, `responses/coercion.py`, `dispatch/batch.py`, `dispatch/exceptions.py`, `mounts/spec.py`, `loops.py`, `routing/compiled.py`, `gil_audit.py`, `supervisor/_worker.py`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`EventLoopPool`](../../../../../src/py/vertebra/server/loops.py)[^src-server-loops-py] / [`LoopBackend`](../../../../../src/py/vertebra/server/loops.py) / [`resolve_loop_backend`](../../../../../src/py/vertebra/server/loops.py) / [`create_event_loop`](../../../../../src/py/vertebra/server/loops.py) / [`configure_worker_affinity`](../../../../../src/py/vertebra/server/loops.py) / [`resolve_loop_shards`](../../../../../src/py/vertebra/server/loops.py) / [`LoopTaskSnapshot`](../../../../../src/py/vertebra/server/loops.py) | `vertebra.server.loops` | Resolves `VERTEBRA_LOOP` across `_LOOP_BACKEND_SPECS` (`winloop` on `win32`; `uvloop` on `posix`; `zuvloop` with `platforms="all"`; `rloop` on `posix`; `asyncio` fallback), attaches `_eager_task_factory`, coalesces multi-loop scheduling in `spawn_batch` / `schedule_batch` (`1` loop on GIL builds, sharded on `3.14t`/`3.15t`), tracks per-loop stream tasks, supports `VERTEBRA_PIN_AFFINITY=1`, samples lag via `attach_recorder`, and captures `/taskz` call graphs (`capture_loop_task_snapshots`, `format_task_call_graphs`). Shutdown drains tasks and async generators before closing loops. |
| [`MountSpec`](../../../../../src/py/vertebra/server/mounts/spec.py)[^src-server-mounts-py] / [`WorkerStartupError`](../../../../../src/py/vertebra/server/mounts/spec.py) / [`resolve_mount_target`](../../../../../src/py/vertebra/server/mounts/spec.py) / [`parse_mount_spec`](../../../../../src/py/vertebra/server/mounts/spec.py) / [`build_mounted_app_from_env`](../../../../../src/py/vertebra/server/mounts/spec.py) / [`_AsgiMountRunner`](../../../../../src/py/vertebra/server/mounts/spec.py) / [`_instantiate_mount_runners`](../../../../../src/py/vertebra/server/mounts/spec.py) | `vertebra.server.mounts.spec` | Parses CLI `--mount PREFIX=MODULE:ATTR[@PROTOCOL]` and `[tool.vertebra.mounts]` specs (a spec replaces a `Vertebra` base app's own mount at the same prefix in place), resolves lazy `module:attr` / `module:factory()` strings at worker startup inside `building_mount_target()`, builds protocol adapters and sharded ASGI mount runners (`_resolve_asgi_batch_timeout`), defines `WorkerStartupError` (re-exported by `vertebra.server.worker`), and exposes the PEP 562 `vertebra.server.mounts.spec:app` (`MOUNT_ENTRYPOINT_APP_PATH`) entrypoint from `VERTEBRA_MOUNTS` and `VERTEBRA_BASE_APP`. |
| [`RouteDispatchProvider`](../../../../../src/py/vertebra/server/routing/compiled.py)[^src-server-fastpath-core-py] / [`CompiledRouteBase`](../../../../../src/py/vertebra/server/routing/compiled.py) / [`CompiledHandlerPlan`](../../../../../src/py/vertebra/server/routing/compiled.py) / [`attach_framework_fastpath`](../../../../../src/py/vertebra/server/routing/direct.py)[^src-server-fastpath-py] | `vertebra.server.routing.compiled`, `vertebra.server.routing.direct` | Shared compiled route base (`CompiledRouteBase`, `CompiledHandlerPlan`, `QueryParamSpec`), canonical `__vertebra_fastpath__` attachment (`get_attached_fastpath`, `set_attached_fastpath`), `has_custom_exception_handlers`, and lazy provider registry wrapping `Litestar`, `FastAPI`, `Starlette`, `Flask`, and `Django` without importing unused frameworks. |
| [`GilAuditReport`](../../../../../src/py/vertebra/server/gil_audit.py)[^src-server-gil-audit-py] | `vertebra.server.gil_audit` | Frozen `msgspec.Struct` returned by `GilAuditReport.audit()` at worker startup; detects extensions that re-enabled the GIL on `3.14t`/`3.15t` and raises when `VERTEBRA_STRICT_FREE_THREADING=1`. |
| [`HandlerSpec`](../../../../../src/py/vertebra/server/dispatch/handlers.py)[^src-server-handler-spec-py] / [`compile_handler_spec`](../../../../../src/py/vertebra/server/dispatch/handlers.py) / [`compile_handler_table`](../../../../../src/py/vertebra/server/dispatch/handlers.py) | `vertebra.server.dispatch.handlers` | Frozen `msgspec.Struct` compiling route signatures (`sync_to_thread: bool = False`), specialized `(has_guards, has_req_scope, has_handler_scope)` invokers, Inertia route negotiation wrapping, and pre-merged per-route `HandlerSpec.exception_context` via `compile_handler_table(..., exception_context=...)`. |
| [`GuardPlan`](../../../../../src/py/vertebra/server/dispatch/guards.py)[^src-server-guards-py] / [`GuardArg`](../../../../../src/py/vertebra/server/dispatch/guards.py) / [`enforce_guards_sync`](../../../../../src/py/vertebra/server/dispatch/guards.py) / [`enforce_guards_async`](../../../../../src/py/vertebra/server/dispatch/guards.py) / [`_reject_sync_guard_result`](../../../../../src/py/vertebra/server/dispatch/guards.py) | `vertebra.server.dispatch.guards` | Precompiled guard plans (`guard`, `is_security_guard`, `is_async`, `args: tuple[GuardArg, ...]`), with `GuardArg.kind` in `request`, `route`, `state`, `app`, `security_context`, `principal`, `param`, or `di` (guard DI limited to `app` and `request` scopes; `DIScopeError` otherwise), fail-closed sync-guard awaitable rejection, and security-context resolvers. |
| [`_ParamPlan`](../../../../../src/py/vertebra/server/dispatch/arguments.py)[^src-server-args-py] / [`_assemble_sync_fast_args`](../../../../../src/py/vertebra/server/dispatch/arguments.py) / [`_assemble_sync_args`](../../../../../src/py/vertebra/server/dispatch/arguments.py) / [`_assemble_async_args`](../../../../../src/py/vertebra/server/dispatch/arguments.py) | `vertebra.server.dispatch.arguments` | Compiled parameter and DI seed plans, argument resolvers, and the flattened `_invoke_async_no_di_flat` invoker builder. |
| [`coerce_response`](../../../../../src/py/vertebra/server/responses/coercion.py)[^src-server-responses-py] / [`submit_coerced`](../../../../../src/py/vertebra/server/responses/coercion.py) / [`await_async_item`](../../../../../src/py/vertebra/server/responses/coercion.py) / [`AsyncErrorStub`](../../../../../src/py/vertebra/server/responses/coercion.py) / [`get_worker_executor`](../../../../../src/py/vertebra/server/responses/coercion.py) / [`shutdown_worker_executor`](../../../../../src/py/vertebra/server/responses/coercion.py) | `vertebra.server.responses` | Copy-free buffer coercion, progressive `(status, headers, AsyncIterable \| Iterable)` streaming over `submit_stream_frame` / `max_stream_frame_payload` with per-loop stream-task tracking, worker-scoped `ThreadPoolExecutor` lifecycle, `schedule_coros`, `has_custom_not_found`, and `Request` unpinning before `await` for native coroutines with static error metadata. |
| [`BatchDispatchPlan`](../../../../../src/py/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py] / [`partition_batch`](../../../../../src/py/vertebra/server/dispatch/batch.py) / [`dispatch_batch`](../../../../../src/py/vertebra/server/dispatch/batch.py) | `vertebra.server.dispatch.batch` | Frozen `msgspec.Struct` partitioning batches across compiled `HandlerSpec` entries (`sync_native`, `sync_thread`, `async_native`), root discovery documents (answered before any mount), mounts matched strictly via `O(1)` `MOUNT_HANDLER_BASE \| mount_idx` bitmask, and `unmatched` requests, then executing inline sync (`submit_batch_raw`), opt-in `sync_to_thread=True` worker-executor offloads, async (`drive_native_batch` / `await_async_item`), and mount batches while routing catch blocks through `handle_exception_sync` / `handle_exception_async` and applying custom 404 policy only when `has_custom_not_found` finds a 404 handler or hooks. |
| [`ExceptionDispatchContext`](../../../../../src/py/vertebra/server/dispatch/exceptions.py)[^src-server-exception-policy-py] / [`handle_exception_sync`](../../../../../src/py/vertebra/server/dispatch/exceptions.py) / [`handle_exception_async`](../../../../../src/py/vertebra/server/dispatch/exceptions.py) / [`classify_exception_logging`](../../../../../src/py/vertebra/server/dispatch/exceptions.py) | `vertebra.server.dispatch.exceptions` | Frozen `msgspec.Struct(gc=False)` context (`exception_handlers`, `after_exception`, `before_send`, `debug`, `error_handler`, `type_encoders`, and derived `has_async_before_send`, `has_async_exception_hooks`, `has_custom_pipeline`) with `with_overrides(...)` and `merge_route(route_ctx)`. `handle_exception_*` wraps unmapped `msgspec.ValidationError` / `ParamValidationError` in `ValidationException`, resolves a handler through `get_exception_handler` (or the worker `error_handler`), falls back to `create_exception_response`, logs once, then runs `after_exception` and `before_send` hooks, whose own failures are logged and do not replace the response. `classify_exception_logging(exc, *, status_code, matched_handler)` returns `ExceptionLogMode` (`"none"`, `"summary"`, `"traceback"`): `WebSocketException` and any `< 500` result log nothing; handler-mapped `>= 500` results log a summary, or a traceback when the handler carries `__vertebra_log_traceback__`; unhandled `>= 500` `HTTPException` and unmapped crashes log a traceback. `log_exception_event` adds method, path, `request_id`, and the trace ID (`TraceContext`, OpenTelemetry, `x-trace-id`, or `traceparent`). `apply_before_send_sync` / `apply_before_send_async` coerce hook results and preserve `request_id`. Open caveats live in [Native Dispatch Limitations](dispatch-and-runtime-logging-limitations.md). |
| `Worker` and `run_worker` | `vertebra.server.worker` | `runner.py` handles polling and batch execution. `runtime.py` owns runtime state, `mounts/runners.py` builds the mount tree and `lifespan.py` coordinates shared lifespans [^worker-tree]. |
| [`WebSocketRouter`](../../../../../src/py/vertebra/server/dispatch/websocket.py)[^src-server-websocket-routes-py] / [`WebSocketRouteApp`](../../../../../src/py/vertebra/server/dispatch/websocket.py) | `vertebra.server.dispatch.websocket` | `WebSocketRouter.from_app` walks the app and nested `Vertebra` mounts, keeps servable `WEBSOCKET` routes, rejects duplicate full paths and routes under ingress-served LiveState prefixes, compiles each stamped wrapper with `compile_handler_spec`, and attaches the owning app's `SecurityPlugin` with the plan it compiled (`SecurityPlugin._runtime_plan`); `match(path)` returns a `WebSocketRouteMatch` holding the compiled route entry, the stripped path, and the raw and converted path parameters (most static segments first, typed parameters must convert). `WebSocketRouteApp` is the ASGI callable the bridge and test clients run: it builds the handshake `Request`, applies the origin policy against the `Host` header and scheme the ingress already resolved from trusted proxy headers, or the `ws_security` connect-token check (tokens bind to the full mounted path; a `SecurityPlugin` re-resolves the token principal through its identity hooks), stores `WebSocket` in `request.state`, invokes the compiled spec, and maps `HTTPException` and `WebSocketException` to HTTP denials or close codes. |
| [`worker_main`](../../../../../src/py/vertebra/supervisor/_worker.py)[^src-supervisor-worker-py] | `vertebra.supervisor._worker` | Subprocess worker entry point (`EXIT_STARTUP_FAILURE = 78`): resolves single-root ASGI/RSGI/WSGI vs native routes (`resolve_worker_targets` when `VERTEBRA_NATIVE=0`) without circular imports with `vertebra.cli`. It imports the application first and then calls `configure_logging_from_env(preserve_user_handlers=True)`, so root handlers installed by user code at import time stay in place. An import failure or a `WorkerStartupError` logs one root-cause traceback (the chained `__cause__`) and exits with `EXIT_STARTUP_FAILURE` (`78`). |

`dispatch_batch` uses native submission for every protocol. Tests can capture responses with `vertebra._vertebra._testing.TestResponseSink`. Its context covers all threads in the process. Keep it open until scheduled work completes. Use `wait_for(count, timeout)` from a test thread when a worker runs on another loop. Use `stream_frames` for incremental bodies and trailers. Nested scopes capture only the innermost submission.

## 2. ASGI 3.0, RSGI 2.0 & WSGI Protocol Adapters (`protocols/asgi/`, `protocols/rsgi/`, `protocols/wsgi/`, `vertebra-py`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`AsgiRunner`](../../../../../src/py/vertebra/server/protocols/asgi/runner.py)[^src-server-asgi-runner-py] / [`drive_asgi_batch`](../../../../../src/rs/vertebra-py/src/asgi/batch.rs)[^src-vertebra-py-src-asgi-rs] / [`AsgiProtocol`](../../../../../src/rs/vertebra-py/src/asgi/protocol.rs) | `vertebra.server.protocols.asgi.runner`, `vertebra._vertebra` | Finalizes `VertebraPlugin.ensure_finalized`, exposes `dispatch_app` (`__vertebra_fastpath__.dispatch` bypass), and drives unary HTTP batches in Rust via `RequestTaskScope` and `PyIter_Send` (recycled `RequestTask` on single-step GIL handlers; `ResponseSubmitter::submit_batch_flushed` batch flush; direct event-loop suspension on wait). Unhandled application exceptions go through `log_app_exception` (`asgi/finalize.rs`), which logs on `logging.getLogger("vertebra.server")` with a full `exc_info=(type, value, tb)` tuple and the available `method`, `path`, and `request_id` (plus `protocol`) as record attributes. |
| [`AsgiScope`](../../../../../src/rs/vertebra-py/src/asgi/scope.rs) / [`EmptyAwaitable` / `ValueAwaitable`](../../../../../src/rs/vertebra-py/src/asgi/awaitables.rs) | `vertebra._vertebra` | Lazy 24-slot PyO3 ASGI 3.0 HTTP scope (`0..14` ASGI 3.0, `14..20` Litestar, `20..24` Starlette/FastAPI; `immutable_type`, conditional `freelist = 128`, PEP 814 frozen extension dicts on 3.15) and zero-suspension Rust awaitables. |
| [`AsgiReceive`](../../../../../src/py/vertebra/server/protocols/asgi/queues.py)[^src-server-asgi-queues-py] / [`AsgiSend`](../../../../../src/py/vertebra/server/protocols/asgi/queues.py) | `vertebra.server.protocols.asgi.queues` | Buffered ASGI helpers. Native `AsgiStreamChannel` handles bounded streaming. |
| [`RsgiAdapter`](../../../../../src/py/vertebra/server/protocols/rsgi/adapter.py)[^src-server-rsgi-adapter-py] / [`drive_rsgi_batch`](../../../../../src/rs/vertebra-py/src/rsgi/mod.rs)[^src-vertebra-py-src-rsgi-mod-rs] / [`RsgiScope`](../../../../../src/rs/vertebra-py/src/rsgi/scope.rs)[^src-vertebra-py-src-rsgi-scope-rs] / [`RsgiHttpProtocol`](../../../../../src/rs/vertebra-py/src/rsgi/http.rs)[^src-vertebra-py-src-rsgi-http-rs] / [`RsgiWebSocketApp`](../../../../../src/py/vertebra/server/protocols/rsgi/websocket.py)[^src-server-rsgi-websocket-py] | `vertebra.server.protocols.rsgi.adapter`, `vertebra.server.protocols.rsgi.websocket`, `vertebra._vertebra` | RSGI 2.0 adapter (async and `--interface rsgi-sync`) delegating batches to `drive_rsgi_batch` over zero-alloc lazy `RsgiScope` (`rsgi_version = "2.0"`, batch-shared `Arc<RsgiServerMeta>`, `PyOnceLock<Py<Headers>>`, `pyo3::intern!`), frozen `RsgiReadyAwaitable` (`_RsgiReadyAwaitable`, `&self`), direct-submitting `RsgiHttpProtocol` (`read`/`reader`/`watch`/`write*`/`writer`/`abort`, `RSGIProtocolError`/`RSGIProtocolClosed`/`RSGIReadError`), zero-arg `__rsgi_init__()`/`__rsgi_del__()`, and `ResponseSubmitter::submit_batch_flushed`. Unhandled RSGI application exceptions use the shared `log_app_exception` with the full `exc_info` tuple, `method`, `path`, and `request_id`. `RsgiWebSocketApp` serves RSGI mount WebSockets through the worker's `AsgiWebSocketRegistry` with an RSGI 2.0 `ws` scope and `RsgiWebSocketProtocol` (`accept() -> (reader, writer)`, `close = 0`). |
| [`WsgiAdapter`](../../../../../src/py/vertebra/server/protocols/wsgi/adapter.py)[^src-server-wsgi-adapter-py] / [`drive_wsgi_batch`](../../../../../src/rs/vertebra-py/src/wsgi/runner.rs)[^src-vertebra-py-src-wsgi-runner-rs] / [`WsgiExecutor`](../../../../../src/rs/vertebra-py/src/wsgi/pool.rs)[^src-vertebra-py-src-wsgi-pool-rs] / [`WsgiEnviron`](../../../../../src/rs/vertebra-py/src/wsgi/environ.rs)[^src-vertebra-py-src-wsgi-environ-rs] | `vertebra.server.protocols.wsgi.adapter`, `vertebra._vertebra` | PEP 3333 WSGI adapter delegating batches to `drive_wsgi_batch` over zero-copy `WsgiInput::from_snapshot`, batch-shared `Arc<WsgiServerConfig>`, lazy PyO3 `WsgiEnviron` mappings (`WsgiFileWrapper`, `intern_static_wsgi_key`), and adaptive `WsgiExecutor` (`VERTEBRA_WSGI_MODE`, lazy OS thread pool + stall watchdog, `submit_batch_flushed` on inline batches and `submit_raw_inner` on concurrent workers). Unhandled WSGI application exceptions in `wsgi/runner.rs` and `wsgi/pool.rs` use the shared `log_app_exception` with the full `exc_info` tuple, `method`, `path`, and `request_id`. |

## 3. Platform Lifecycle, SHM Hardening & Process Launch (`platform.py`, `_supervisor.py`)

- **[`CgroupQuota`](../../../../../src/py/vertebra/server/platform.py)[^src-server-platform-py], [`LameDuckController`](../../../../../src/py/vertebra/server/platform.py), [`ZPagesRegistry`](../../../../../src/py/vertebra/server/platform.py), [`HealthProbeServer`](../../../../../src/py/vertebra/server/platform.py), [`SHMAllocationPolicy`](../../../../../src/py/vertebra/server/platform.py)**: Container cgroup v2 CPU/memory quota detection (`effective_workers`, `effective_cpu_count`), lame-duck readiness draining (`503 {"status": "lame_duck"}`), `/healthz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, and `/taskz` (`/debug/zpages/tasks`, `/debug/zpages/broker`) diagnostics, anonymous `memfd_create` / `/dev/shm` capacity validator (`min_free_bytes=16 MiB`), and `SCM_RIGHTS` descriptor passing (`send_fd` / `recv_fd`).
- **[`run_supervisor`](../../../../../src/py/vertebra/supervisor/_supervisor.py)[^src-supervisor-supervisor-py], [`find_server_binary`](../../../../../src/py/vertebra/supervisor/_supervisor.py) & `EmbeddedPythonRuntime`**: Exported lazily from `vertebra.supervisor` (`run_supervisor`, `build_server_command`, `find_server_binary`, `find_repo_root`, `is_packaged_server_binary`, `worker_main`, `EmbeddedPythonRuntime`); forwards `SIGTERM` to the child server on the main thread and resolves `VERTEBRA_SERVER_BINARY`, `CARGO_TARGET_DIR`, packaged `vertebra/bin/vertebra-server` (`require_shared_library` enforces POSIX shared `libpython`), and workspace Rust targets (`release` before `debug`, newest by `st_mtime_ns`). Background job lanes (`WorkerRunner.resolve_queue_service`, `vtb run --worker-only` with `HealthProbeServer`) live in [Multi-Lane Worker Runner](worker-lanes.md).

[^src-server-worker-py]: `src/py/vertebra/server/worker/runner.py` — Python implementation module (src/py/vertebra/server/worker/runner.py).
[^src-server-dispatch-py]: `src/py/vertebra/server/dispatch/batch.py` — BatchDispatchPlan, partition_batch, and dispatch_batch (src/py/vertebra/server/dispatch/batch.py).
[^src-server-websocket-routes-py]: `src/py/vertebra/server/dispatch/websocket.py` — Native WebSocket route router and ASGI handler adapter (src/py/vertebra/server/dispatch/websocket.py).
[^src-server-handler-spec-py]: `src/py/vertebra/server/dispatch/handlers.py` — HandlerSpec compilation and specialized invoker builders (src/py/vertebra/server/dispatch/handlers.py).
[^src-server-guards-py]: `src/py/vertebra/server/dispatch/guards.py` — Precompiled guard plans, sync/async enforcement, and security-context resolution (src/py/vertebra/server/dispatch/guards.py).
[^src-server-args-py]: `src/py/vertebra/server/dispatch/arguments.py` — Parameter and DI argument assembly (src/py/vertebra/server/dispatch/arguments.py).
[^src-server-responses-py]: `src/py/vertebra/server/responses/coercion.py` — Response coercion, streaming, async completion, and worker executor lifecycle (src/py/vertebra/server/responses/coercion.py).
[^src-server-exception-policy-py]: `src/py/vertebra/server/dispatch/exceptions.py` — Centralized exception resolution, traceback logging policy, and hook execution (src/py/vertebra/server/dispatch/exceptions.py).
[^src-server-mounts-py]: `src/py/vertebra/server/mounts/spec.py` — Mount resolution, WorkerStartupError, and mount runner orchestration (src/py/vertebra/server/mounts/spec.py).
[^src-server-loops-py]: `src/py/vertebra/server/loops.py` — Python implementation module (src/py/vertebra/server/loops.py).
[^src-server-fastpath-core-py]: `src/py/vertebra/server/routing/compiled.py` — Python implementation module (src/py/vertebra/server/routing/compiled.py).
[^src-server-fastpath-py]: `src/py/vertebra/server/routing/direct.py` — Python implementation module (src/py/vertebra/server/routing/direct.py).
[^src-server-gil-audit-py]: `src/py/vertebra/server/gil_audit.py` — Python implementation module (src/py/vertebra/server/gil_audit.py).
[^src-server-platform-py]: `src/py/vertebra/server/platform.py` — Python implementation module (src/py/vertebra/server/platform.py).
[^src-server-asgi-runner-py]: `src/py/vertebra/server/protocols/asgi/runner.py` — Python implementation module (src/py/vertebra/server/protocols/asgi/runner.py).
[^src-server-asgi-queues-py]: `src/py/vertebra/server/protocols/asgi/queues.py` — Python implementation module (src/py/vertebra/server/protocols/asgi/queues.py).
[^src-server-rsgi-adapter-py]: `src/py/vertebra/server/protocols/rsgi/adapter.py` — Python implementation module (src/py/vertebra/server/protocols/rsgi/adapter.py).
[^src-server-wsgi-adapter-py]: `src/py/vertebra/server/protocols/wsgi/adapter.py` — Python implementation module (src/py/vertebra/server/protocols/wsgi/adapter.py).
[^src-supervisor-supervisor-py]: `src/py/vertebra/supervisor/_supervisor.py` — Python implementation module (src/py/vertebra/supervisor/_supervisor.py).
[^src-supervisor-worker-py]: `src/py/vertebra/supervisor/_worker.py` — Python implementation module (src/py/vertebra/supervisor/_worker.py).
[^src-vertebra-py-src-asgi-rs]: `src/rs/vertebra-py/src/asgi/mod.rs` — Rust ASGI module root and submodule exports (src/rs/vertebra-py/src/asgi/mod.rs).
[^src-server-rsgi-websocket-py]: `src/py/vertebra/server/protocols/rsgi/websocket.py` — RSGI 2.0 WebSocket protocol served through the ASGI WebSocket session (src/py/vertebra/server/protocols/rsgi/websocket.py).
[^src-vertebra-py-src-rsgi-mod-rs]: `src/rs/vertebra-py/src/rsgi/mod.rs` — Rust implementation module (src/rs/vertebra-py/src/rsgi/mod.rs).
[^src-vertebra-py-src-rsgi-scope-rs]: `src/rs/vertebra-py/src/rsgi/scope.rs` — Rust implementation module (src/rs/vertebra-py/src/rsgi/scope.rs).
[^src-vertebra-py-src-rsgi-http-rs]: `src/rs/vertebra-py/src/rsgi/http.rs` — Rust implementation module (src/rs/vertebra-py/src/rsgi/http.rs).
[^src-vertebra-py-src-wsgi-environ-rs]: `src/rs/vertebra-py/src/wsgi/environ.rs` — Rust implementation module (src/rs/vertebra-py/src/wsgi/environ.rs).
[^src-vertebra-py-src-wsgi-runner-rs]: `src/rs/vertebra-py/src/wsgi/runner.rs` — Rust implementation module (src/rs/vertebra-py/src/wsgi/runner.rs).
[^src-vertebra-py-src-wsgi-pool-rs]: `src/rs/vertebra-py/src/wsgi/pool.rs` — Rust adaptive WSGI executor and lazy thread pool (src/rs/vertebra-py/src/wsgi/pool.rs).
[^worker-tree]: `src/py/vertebra/server/mounts/runners.py::build_mount_runners` — Worker mount tree and lifespans.
[^worker-middleware]: `src/py/vertebra/server/mounts/middleware.py::MiddlewareMountRunner` — Protocol middleware orchestration.
[^asgi-mount]: `src/rs/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel` — Bounded ASGI stream handoff.
[^wsgi-mount]: `src/rs/vertebra-py/src/wsgi/runner/mount.rs::WsgiMountCapture` — WSGI capture and iterator cleanup.
[^rsgi-mount]: `src/rs/vertebra-py/src/rsgi/mount.rs::RsgiMountProtocol` — RSGI mount response adapter.
[^sink-capture]: `src/rs/vertebra-py/src/transport/capture.rs::TestResponseSink` — Native test sink.
[^type-cache]: `src/py/vertebra/server/responses/coercion.py::_classify_return_type` — Return type classification via `CopyOnWriteBoundedCache`.
