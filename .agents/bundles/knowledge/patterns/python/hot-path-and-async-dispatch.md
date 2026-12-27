---
type: Pattern
title: "Hot-Path Caching & Single-Wake Async Dispatch"
description: "Hot-path request dispatch patterns covering startup signature caching, inline vectorized sync batches, LoopBackend Dekker polling, Rust ASGI/RSGI drivers, and zero-copy response coercion."
status: stable
tags:
  - patterns
  - python
  - performance
  - batch-dispatch
  - async
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:bb-learn
    at: "2026-12-27T17:45:00Z"
    commit: "e75b06428"
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:bb-executor
    at: "2026-12-10T01:20:00Z"
    commit: d9d180cf
  - by: agent:flow-executor
    at: "2026-12-06T11:40:00Z"
    commit: 07a8a2fc
  - by: agent:flow-executor
    at: "2026-12-06T06:15:00Z"
    commit: c111e2ea
  - by: agent:codex
    at: "2026-11-28T04:11:05Z"
    commit: 1b934b31942f637a62633a0b768ea2e1613b488b
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:codex
    at: "2026-11-05T06:09:26Z"
    commit: 80ff8a65e43a2bcef9e48a7763e89a7352118232
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: type-cache
    resource: repo:src/py/vertebra/server/responses/coercion.py::_classify_return_type
    title: Return type classification via CopyOnWriteBoundedCache
  - id: scope-lifecycle
    resource: repo:src/py/vertebra/di/_context.py::DIContext
    title: Request-scoped cleanup and error handling
  - id: send-asgi
    resource: repo:src/py/vertebra/server/protocols/asgi/queues.py::AsgiSend
    title: Synchronous ASGI message handling
  - id: asgi-mount
    resource: repo:src/rs/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel
    title: Bounded ASGI stream handoff
  - id: sink-capture
    resource: repo:src/rs/vertebra-py/src/transport/capture.rs::TestResponseSink
    title: Native test sink
  - id: src-server-worker-py
    resource: repo:src/py/vertebra/server/worker/runner.py
    title: "Python implementation module (src/py/vertebra/server/worker/runner.py)"
  - id: src-server-dispatch-py
    resource: repo:src/py/vertebra/server/dispatch/batch.py
    title: "Batch partitioning and dispatch execution (src/py/vertebra/server/dispatch/batch.py)"
  - id: src-server-handler-spec-py
    resource: repo:src/py/vertebra/server/dispatch/handlers.py
    title: "HandlerSpec compilation and specialized invoker builders (src/py/vertebra/server/dispatch/handlers.py)"
  - id: src-server-handler-spec-cache
    resource: repo:src/py/vertebra/server/dispatch/handlers.py::_wrap_response_cache_spec
    title: "Compiled per-route response cache wrapper in HandlerSpec (src/py/vertebra/server/dispatch/handlers.py)"
  - id: src-framework-cache-py
    resource: repo:src/py/vertebra/framework/routing/response_cache.py::_CachedResponseEnvelope
    title: "Compact array-like MessagePack response envelope and v2 key builder (src/py/vertebra/framework/routing/response_cache.py)"
  - id: src-server-responses-py
    resource: repo:src/py/vertebra/server/responses/coercion.py
    title: "Response coercion, streaming, async completion, and worker executor lifecycle (src/py/vertebra/server/responses/coercion.py)"
  - id: src-framework-params-request-py
    resource: repo:src/py/vertebra/framework/params/request.py
    title: "One-shot RequestParams compiler (src/py/vertebra/framework/params/request.py)"
  - id: src-framework-di-context-py
    resource: repo:src/py/vertebra/di/_context.py
    title: "DIContext scoped resolution and solve_sync_fast (src/py/vertebra/di/_context.py)"
  - id: src-framework-stores-py
    resource: repo:src/py/vertebra/framework/stores.py
    title: "Lazy Litestar and Redis/Valkey key-value store registrations (src/py/vertebra/framework/stores.py)"
  - id: src-framework-app-py
    resource: repo:src/py/vertebra/framework/app/core.py
    title: "Vertebra application container, deferred offload/mount imports, and slotted State (src/py/vertebra/framework/app/core.py)"
  - id: src-framework-live-py
    resource: repo:src/py/vertebra/framework/realtime/live.py
    title: "Slotted LiveState and HLC containers (src/py/vertebra/framework/realtime/live.py)"
  - id: src-framework-security-principal-py
    resource: repo:src/py/vertebra/framework/security/principal.py
    title: "Acyclic frozen gc=False security value objects (src/py/vertebra/framework/security/principal.py)"
  - id: src-utils-serializers-json-py
    resource: repo:src/py/vertebra/utils/serializers/_json.py
    title: "Lock-free copy-on-write JSON typed decoder and custom encoder caches (src/py/vertebra/utils/serializers/_json.py)"
  - id: src-utils-serializers-msgpack-py
    resource: repo:src/py/vertebra/utils/serializers/_msgpack.py
    title: "Lock-free copy-on-write MsgPack typed decoder cache (src/py/vertebra/utils/serializers/_msgpack.py)"
  - id: src-cache-memory-py
    resource: repo:src/py/vertebra/cache/_memory.py
    title: "MemoryCache Lock, in-place entry updates, and conditional clock skipping (src/py/vertebra/cache/_memory.py)"
  - id: src-server-loops-py
    resource: repo:src/py/vertebra/server/loops.py
    title: "Python implementation module (src/py/vertebra/server/loops.py)"
  - id: src-server-fastpath-py
    resource: repo:src/py/vertebra/server/routing/direct.py
    title: "Python implementation module (src/py/vertebra/server/routing/direct.py)"
  - id: src-server-fastpath-core-py
    resource: repo:src/py/vertebra/server/routing/compiled.py
    title: "Shared RouteDispatchProvider registry and direct route compilation core (src/py/vertebra/server/routing/compiled.py)"
  - id: src-server-asgi-runner-py
    resource: repo:src/py/vertebra/server/protocols/asgi/runner.py
    title: "Python implementation module (src/py/vertebra/server/protocols/asgi/runner.py)"
  - id: src-server-rsgi-adapter-py
    resource: repo:src/py/vertebra/server/protocols/rsgi/adapter.py
    title: "Python implementation module (src/py/vertebra/server/protocols/rsgi/adapter.py)"
  - id: src-server-wsgi-adapter-py
    resource: repo:src/py/vertebra/server/protocols/wsgi/adapter.py
    title: "Python implementation module (src/py/vertebra/server/protocols/wsgi/adapter.py)"
  - id: src-utils-concurrency-py
    resource: repo:src/py/vertebra/utils/concurrency/__init__.py
    title: "Python implementation package (src/py/vertebra/utils/concurrency)"
  - id: src-extensions-litestar-fastpath-py
    resource: repo:src/py/vertebra/extensions/litestar/fastpath.py
    title: "Python implementation module (src/py/vertebra/extensions/litestar/fastpath.py)"
  - id: src-extensions-litestar-direct-plan-py
    resource: repo:src/py/vertebra/extensions/litestar/_direct_plan.py
    title: "Litestar direct signature plan compilation and execution (src/py/vertebra/extensions/litestar/_direct_plan.py)"
  - id: src-extensions-web-fastpath-base-py
    resource: repo:src/py/vertebra/extensions/web/fastpath_base.py
    title: "Shared ASGI DirectRouteDispatcher base class (src/py/vertebra/extensions/web/fastpath_base.py)"
  - id: src-extensions-web-wsgi-fastpath-py
    resource: repo:src/py/vertebra/extensions/web/wsgi_fastpath.py
    title: "Shared WSGI/ASGI DirectRouteDispatcher base class (src/py/vertebra/extensions/web/wsgi_fastpath.py)"
  - id: src-agent-core-context-py
    resource: repo:src/py/vertebra/agent/core/context.py::enter_request_task
    title: "Task entry before agent context binding on the native eager path"
  - id: src-vertebra-py-src-asgi-rs
    resource: repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch
    title: "Eager native coroutine stepping with PyIter_Send"
  - id: src-vertebra-py-src-request-rs
    resource: repo:src/rs/vertebra-py/src/request.rs
    title: "Rust Request PyO3 binding and direct Request::body access (src/rs/vertebra-py/src/request.rs)"
---

# Hot-Path Caching & Single-Wake Async Dispatch

<!-- truth: start -->
- A single unconstrained scalar path, query or header parameter can use a direct positional resolver without a decode hook. Multiple fields use structured msgspec conversion. Escaped query strings retain standard URL decoding [^src-framework-params-request-py].
- Route and framework handlers compile signatures and `get_type_hints()` once at startup (`HandlerSpec`, `RequestParams` with direct `<= 4`-header lookups, `compile_positional_extractor`, and `TypeCodecRegistry` body plans, `_CompiledHandlerPlan`, `RouteDispatchProvider`), specializing 0-arg, 0-dep/1-arg sync handlers, single typed `Request` seed handlers, flattened async fast paths (`_invoke_async_no_di_flat`), and `DIContext.solve_sync_fast` without `inspect.signature()` or `get_type_hints()` on the request path.
- Startup defers optional Litestar, Redis/Valkey, mount, offload, and welcome-page imports via `ensure_module` in `stores.py` and `app/core.py`; serializer typed-decoder and custom-encoder caches use copy-on-write lock-free snapshots (`_json.py`, `_msgpack.py`), child `DIContext` scopes lazily initialize `_lock` under a 64-stripe guard plus `_cells`/`_teardown`, `MemoryCache` uses `threading.Lock` with in-place overwrites and conditional clock skips, and verified acyclic security structs in `principal.py` set `gc=False`.
- Pure-sync (`all_sync_native`) and mixed sync/async (`native_only`) routes share a single pass in `Worker._process_batch`, forwarding pre-composed `_WorkerRuntime.app_middleware_pipeline` into `dispatch_batch`, flushing sync replies via `submit_batch_raw`, and stepping async coroutines via 4-tuple `drive_native_batch` (with `HandlerSpec.error_method`/`error_path` deferring `_AsyncErrorStub` when `not self._exception_context.has_custom_pipeline` and `loop_pool.size == 1`) without `ThreadPoolExecutor` hops.
- `Worker._run_inline_event_loop` splits `_on_notify_readable` and `_drain_batches` (up to `_INLINE_DRAIN_BUDGET = 16` batches/turn) with a 1-turn `call_soon` grace check before re-arming Dekker `prepare_request_sleep` / `cancel_request_sleep` barriers on `loop.add_reader(notify_fd)`.
- `drive_native_batch`, `drive_asgi_batch`, and `drive_rsgi_batch` step initial `PyIter_Send` (along with sync ASGI/RSGI call entry, `try_submit_native_special`, and inline `StreamCoro` first step) inside a copied `contextvars.Context` (`ContextEnterGuard`) that is dropped before `create_task(..., context=ctx)` (falling back to 2-arg `task_factory` on `PyTypeError` while entered). Native MCP and A2A handlers still await `enter_request_task()` once before any task-dependent `asyncio` primitive (`asyncio.timeout`, `TaskGroup`, `CancelScope`) or `bind_agent_context`; rejections answered from headers alone return before that yield.
- `Request::body` returns Python `bytes` directly from the underlying `BatchSnapshot` slice, and suspended `async_native` coroutines drop `Request` references (using `HandlerSpec.error_method`/`error_path` on the default 4-tuple path or `_AsyncErrorStub` in `_await_async_item`) so in-flight I/O never pins `Arc<BatchSnapshot>` buffers.
- `_classify_return_type` caches up to 512 type classifications in a lock-free `CopyOnWriteBoundedCache` (handling `StructMeta` and unhashable/dynamic types cleanly). `DIContext._create_fast` initializes the request scope on the compiled path using a plain `dict` cache for single-request scopes [^type-cache][^scope-lifecycle].
- `AsgiSend.__call__` processes each message synchronously and returns an `EmptyAwaitable`. Mounted response streams use `AsgiStreamChannel` for backpressure [^send-asgi][^asgi-mount].
- `TestResponseSink` captures native submissions. `wait_for(count, timeout)` detaches while waiting and raises `TimeoutError` on expiry [^sink-capture].
- Opt-in route response caching compiles strictly for routes with `cache` enabled inside `compile_handler_spec` (`_wrap_response_cache_spec`), storing materialized responses as compact `_CachedResponseEnvelope(msgspec.Struct, frozen=True, array_like=True, gc=False)` `msgpack` payloads in `app.stores[config.store]` (direct sync `MemoryStore._cache._backend._get_sync` on unsubclassed sync handlers, async `store.get`/`store.set` otherwise) with zero wrapper overhead on uncached routes while skipping status `>= 400`, `Set-Cookie` headers, and streaming/offload returns [^src-server-handler-spec-cache][^src-framework-cache-py].
<!-- truth: end -->

Python worker code on the request hot path ([`worker/runner.py`](../../../../../src/py/vertebra/server/worker/runner.py)[^src-server-worker-py], [`dispatch/handlers.py`](../../../../../src/py/vertebra/server/dispatch/handlers.py)[^src-server-handler-spec-py], [`partition_batch` / `dispatch_batch`](../../../../../src/py/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py], [`responses/coercion.py`](../../../../../src/py/vertebra/server/responses/coercion.py)[^src-server-responses-py], [`loops.py`](../../../../../src/py/vertebra/server/loops.py)[^src-server-loops-py], [`protocols/asgi/runner.py`](../../../../../src/py/vertebra/server/protocols/asgi/runner.py)[^src-server-asgi-runner-py]) avoids per-request reflection, GIL-thrashing thread pools, per-request cross-thread wakeups, and unnecessary `asyncio.Task` allocations.

## 1. Startup Signature Caching (`HandlerSpec` / `compile_handler_spec`)

Never call `inspect.signature()` on the request path. [`compile_handler_spec(handler, sync_to_thread=..., route=..., di_registry=..., app_di_context=...)`](../../../../../src/py/vertebra/server/dispatch/handlers.py) (pre-compiled at worker startup via `compile_handler_table(handlers, exception_context=...)`) compiles a `HandlerSpec`, one-shot [`RequestParams`](../../../../../src/py/vertebra/framework/params/request.py)[^src-framework-params-request-py] `msgspec.Struct` validation (`compile_request_params`), DI v3 plans, guards, pre-merged per-route `ExceptionDispatchContext`, and a specialized invoker closure once:

- **Zero-Argument, 0-Dep/1-Arg & Typed `Request` Seed Specialization**: Zero-argument handlers (`_invoke_no_args`), 0-dependency/1-argument sync handlers, and single typed `Request` seed handlers (`invoker=handler`) dispatch directly without `dict`/`kwargs` packing or per-request context allocation.
- **Direct Header Extraction & Positional `RequestParams` Compilation**: [`RequestParams`](../../../../../src/py/vertebra/framework/params/request.py)[^src-framework-params-request-py] resolves `get_type_hints()` and body codec plans once at startup. When a route declares `<= 4` headers (`_DIRECT_HEADER_LOOKUP_LIMIT`), it queries `request.headers.get(wire_name)` directly instead of materializing `headers.as_dict()`. When all declared route parameters validate through `validation_struct` without a request body, `RequestParams.compile_positional_extractor` compiles an `operator.attrgetter`-backed positional tuple extractor so handler invocation skips intermediate `dict[ParamKey, Any]` construction; body declarations compile once through `TypeCodecRegistry.compile`. Cookie parameters read every `Cookie` field line (HTTP/2 and HTTP/3 clients split them) through `_parse_cookies` in `security/surface.py`, the parser `WebSocket.cookies` also uses: the first pair for a name wins and one pair of surrounding quotes is removed. `_find_cookie` applies the same rules with an early exit for single-cookie security lookups.
- **Flattened Async Fast Path**: `async def` handlers without DI or guards compile to `_invoke_async_no_di_flat`, validating parameters in one shot via `RequestParams.extract_and_validate(request, path_map)` and returning the handler coroutine directly without an extra wrapper coroutine.
- **Sync-Fast DI (`DIContext.solve_sync_fast`) vs Lazy Child `DIContext`**: Pure-sync, non-generator DI subgraphs compile to `_invoke_sync_fast` backed by [`DIContext.solve_sync_fast`](../../../../../src/py/vertebra/di/_context.py)[^src-framework-di-context-py] (avoiding per-request `DIContext` allocation). Single-request `DIContext` scopes store resolved values in a plain `dict` cache keyed by `(provider, predecessors)` rather than per-provider wrapper cells. Root `DIContext` instances eagerly create `_lock`, while single-request child scopes keep `_lock`, `_cells`, and `_teardown` as `None` until needed and initialize `_lock`, `_values`, and `_attachments` lazily under a 64-stripe `_LOCK_INIT_GUARDS` table (`_ensure_lock`, `_ensure_values`, `set_attachment`, and `_begin_teardown`). `DIContext`, `PreparedDIContext`, [`LiveState`](../../../../../src/py/vertebra/framework/realtime/live.py)[^src-framework-live-py], and [`State`](../../../../../src/py/vertebra/framework/app/core.py)[^src-framework-app-py] declare `__slots__` to cut per-instance allocation overhead.
- **Deferred Startup Imports**: [`stores.py`](../../../../../src/py/vertebra/framework/stores.py)[^src-framework-stores-py] inherits `BaseKeyValueStore` directly from `object`, registers the 6 store classes with `litestar.stores.base.Store` lazily via `_register_stores()` only when `"litestar" in sys.modules`, and resolves `vertebra.db.adapters.redis` / `valkey` via `ensure_module(...)` only when constructing a default driver. [`app/core.py`](../../../../../src/py/vertebra/framework/app/core.py)[^src-framework-app-py] places `DiscoveryDocument`, `OffloadPlan`, and `StaticMountOffloadSpec` under `if TYPE_CHECKING:` and resolves `vertebra.server.offload`, `vertebra.server.mounts.spec`, and `vertebra.framework._welcome` via `ensure_module(...)` on demand.
- **Compiled Opt-In Response Caching (`_wrap_response_cache_spec`)**: Routes with `cache=False` compile untouched with zero wrapper frames or store lookups. When `_resolve_route_cache` resolves an attached [`CompiledRouteCache`](../../../../../src/py/vertebra/framework/routing/response_cache.py)[^src-framework-cache-py] or non-`False` `Route.cache` (excluding `WEBSOCKET` routes), [`_wrap_response_cache_spec`](../../../../../src/py/vertebra/server/dispatch/handlers.py)[^src-server-handler-spec-cache] compiles `_invoke_cached_sync` when the handler is sync and `_resolve_sync_memory_store(store)` confirms an unsubclassed `MemoryStore` without custom driver/method overrides (reading `_cache._backend._get_sync(key)` and writing `_cache._state.set(...)`), or `_invoke_cached_async` for async handlers, `sync_to_thread` handlers, and external stores (`RedisStore`/`ValkeyStore`). Cache writes materialize the output via `_materialize_cached_response`, encode `(status, headers, body)` into `_CachedResponseEnvelope(msgspec.Struct, frozen=True, array_like=True, gc=False)` via `encode_cached_response` / `decode_cached_response`, delete corrupt entries on decode failure, and bypass caching when `_is_uncacheable_result` matches streams, generators, `TopicSubscription`, `FileResponse`, or background responses, `cache_response_filter(status)` returns `False`, `_has_set_cookie_header` detects `set-cookie`, or `_resolve_cache_ttl` yields `False` or `<= 0`.
- JSON and MessagePack typed decoder snapshots allow reads without locking. A miss publishes a new snapshot under the writer lock [^src-utils-serializers-json-py][^src-utils-serializers-msgpack-py].

`HandlerSpec` is frozen and GC-tracked because handler metadata can retain application objects.

Native `App` registrations hold route metadata on an app-owned callable. At startup, `compile_handler_spec` extracts the effective route and compiles the original route handler, and `compile_handler_table` pre-merges the worker `ExceptionDispatchContext` onto each `HandlerSpec.exception_context` so dispatch reads the merged context directly without per-request cache lookups. [^src-server-handler-spec-py]

## 2. Single-Pass `all_sync_native` / `native_only` Dispatch, Split Inline Drain & `O(1)` Mounts

- **Merged Single-Pass `all_sync_native` / `native_only`, Cached Middleware Pipeline & Inline Vectorized Sync Execution**: Non-async native handlers default to `sync_to_thread=False`. `_WorkerRuntime` pre-composes `app_middleware_pipeline` once at startup and forwards it through [`Worker._process_batch`](../../../../../src/py/vertebra/server/worker/runner.py) into [`dispatch_batch`](../../../../../src/py/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py] instead of rebuilding middleware chains per batch. When no mounted apps, app middleware, or `sync_to_thread=True` handlers are registered, `Worker._process_batch` delegates both `all_sync_native` and `native_only` batches to `Worker._process_native_batch`—bypassing `partition_batch` bucket allocation, flushing sync completions through `submit_batch_raw(raw_items)`, and handing async items straight to `drive_native_batch` (`0` `ThreadPoolExecutor` submissions). Single-root `"/"` mounts bypass `partition_batch` directly into `drive_asgi_batch`, `drive_rsgi_batch`, or `drive_wsgi_batch` (adaptive `WsgiExecutor` with `ResponseSubmitter::submit_batch_flushed`). Only handlers explicitly opted into `sync_to_thread=True` (the effective route flag for native registrations or the callable marker for standalone integrations) allocate the worker sync `ThreadPoolExecutor` (`max_workers=max(16, worker_count * 8)`, or cached [`get_worker_executor(min_workers=32)`](../../../../../src/py/vertebra/server/responses/coercion.py)[^src-server-responses-py]).
- **Split `_on_notify_readable` / `_drain_batches` & Dekker Polling**: [`create_event_loop()`](../../../../../src/py/vertebra/server/loops.py) resolves `LoopBackend` via `_LOOP_BACKEND_SPECS` (`winloop` on `win32`, `uvloop` on `posix`, `zuvloop` on all platforms, `rloop` on `posix`, or stdlib `asyncio`, honoring `--loop` / `VERTEBRA_LOOP` and `GilAuditReport` `quarantined_modules` without deprecated `EventLoopPolicy` APIs) and attaches `_eager_task_factory`. In SHM mode and per-consumer Embedded mode on Unix (`get_request_notify_fd() >= 0`), `Worker._run_inline_event_loop` registers `_on_notify_readable` on `loop.add_reader(notify_fd, ...)` to drain `eventfd` only on wakeup and delegates batch draining to `_drain_batches` (up to `_INLINE_DRAIN_BUDGET = 16` batches/turn), scheduling a 1-turn `loop.call_soon` grace check when the ring empties before arming Dekker `prepare_request_sleep` / `cancel_request_sleep` barriers—cutting redundant `eventfd` reads/writes under steady load while executing async, ASGI, and RSGI coroutines inline with zero `call_soon_threadsafe` hops (Windows returns `notify_fd = -1` and polls `get_batch`).
- **`O(1)` `MOUNT_HANDLER_BASE` Mount Dispatch, `drive_native_batch` & `RouteDispatchProvider` Stacking**: Mounted prefixes encode `MOUNT_HANDLER_BASE | mount_idx` (`0xFFFF_0000_0000_0000 | idx`) in the Rust router's longest-prefix mount list beside the `matchit` trees so [`partition_batch`](../../../../../src/py/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py] resolves compiled `HandlerSpec` entries and mounts strictly via `O(1)` bitmask indexing. Native `async def` handlers without guards or DI compile to the flattened `_invoke_async_no_di_flat` invoker (returning the handler coroutine directly without a wrapper coroutine) and step via C-API `drive_native_batch` (`PyIter_Send`), while async handlers with guards or DI compile to `_invoke_compiled_async`. Standalone and `App.mount("/prefix", sub_app)` applications across `Litestar`, `FastAPI`, `Starlette`, `Flask`, and `Django` auto-attach their zero-closure `DirectRouteDispatcher` (`__vertebra_fastpath__`) via [`attach_framework_fastpath`](../../../../../src/py/vertebra/server/routing/direct.py)[^src-server-fastpath-py] and [`routing/compiled.py`](../../../../../src/py/vertebra/server/routing/compiled.py)[^src-server-fastpath-core-py], enforcing `extract_scope_body_fast(..., max_body_size=...)` (`413 Payload Too Large` on oversized chunked streams), zero-copy `ArrowCursor` buffer-view responses, and raw `bytes` header preservation in `AsgiSend.send_raw_response`.

## 3. Direct `Request::body`, Zero-Copy Response Coercion & Snapshot Unpinning

- **Direct `Request::body` & Zero-Copy Buffer Coercion (`_submit_coerced` / `_coerce_response`)**: [`Request::body`](../../../../../src/rs/vertebra-py/src/request.rs)[^src-vertebra-py-src-request-rs] materializes Python `bytes` directly from the `BatchSnapshot` body slice (`PyBytes::new`), while `req.body_view` exposes a zero-copy `memoryview`. [`_submit_coerced` and `_coerce_response`](../../../../../src/py/vertebra/server/responses/coercion.py)[^src-server-responses-py] accept `_RAW_BUFFER_TYPES` (`bytes`, `bytearray`, `memoryview`), `str`, `Response`, and `msgspec`-serializable values (`encode_json_bytes`), forwarding buffers directly to Rust `submit_batch_raw` (`PyBuffer` extraction).
- **Unpinning `BatchSnapshot` & Lazy Async Error Metadata Across `await`**: On default async native routes (`not effective_ctx.has_custom_pipeline`), `Worker._process_native_batch` and [`dispatch_batch`](../../../../../src/py/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py] pass 4-tuples `(coro, req_id, status_code, req_or_none)` directly to `drive_native_batch` (omitting `req` and skipping eager `_AsyncErrorStub` when `spec.error_method` and `spec.error_path` are static on `HandlerSpec`, and falling back to `_await_async_item` with `_AsyncErrorStub` only when needed) so suspended I/O tasks never pin `Arc<BatchSnapshot>` buffers or pay per-request error-stub allocation on the success path.
- **Loop-Local & Fused Fast Paths**: Use [`SyncLoopShardedResource[T]` / `AsyncLoopShardedResource[T]`](../../../../../src/py/vertebra/utils/concurrency/_pool.py) to shard non-thread-safe primitives across `EventLoopPool` loops on free-threaded Python `3.14t`/`3.15t`. Host-framework fast paths share [`AsgiDirectRouteBase`](../../../../../src/py/vertebra/extensions/web/fastpath_base.py)[^src-extensions-web-fastpath-base-py] across Litestar, Starlette, and FastAPI and [`WsgiDirectRouteBase`](../../../../../src/py/vertebra/extensions/web/wsgi_fastpath.py)[^src-extensions-web-wsgi-fastpath-py] across Flask and Django, while Litestar pairs [`DirectRouteDispatcher` / `dispatch_handler_direct`](../../../../../src/py/vertebra/extensions/litestar/fastpath.py)[^src-extensions-litestar-fastpath-py] with [`compile_direct_signature_plan` / `execute_direct_signature_plan`](../../../../../src/py/vertebra/extensions/litestar/_direct_plan.py)[^src-extensions-litestar-direct-plan-py] for fused direct dispatch.
- **Prepared Database & Tool Boundaries**: Prepared statement retention, native parameter bind modes, and Arrow zero-copy rules are documented in [Database Drivers, Native Dialers & Arrow Zero-Copy](../../domains/data/database-drivers-and-dialers.md), while typed tool schema compilation and confirmation gates live in [MCP, WebMCP & A2A Protocol Harness](../../domains/agent/mcp-and-a2a-protocol-harness.md).

## 4. Task Entry Before Agent Context Binding

`drive_native_batch` steps each native `async def` handler with `PyIter_Send` (`step_coro_once`) outside any `asyncio.Task` and without a private `contextvars.Context`. [^src-vertebra-py-src-asgi-rs] Two things break if agent protocol code runs in that state:

- Task-scoped `asyncio` primitives (`TaskGroup`, `CancelScope`, `asyncio.timeout`) require an active `asyncio.Task` to propagate cancellations cleanly.
- `bind_agent_context` before the first suspension sets the caller's context in the ambient context, where the next stepped request reads it through `AgentContext.current()`, leaking one caller's identity into another request.

[`enter_request_task()`](../../../../../src/py/vertebra/agent/core/context.py)[^src-agent-core-context-py] returns at once when a task is running and otherwise yields with `asyncio.sleep(0)`, so the continuation runs in a task with its own context copy. Keep the yield for every request that reaches dispatch. Skip it only for responses produced from headers alone: the native MCP mount calls the synchronous `MCPCore.reject_early` (host, origin, unsupported version and stateless `GET`/`DELETE`) before the yield, and builds the request context only after it. Removing the yield for dispatched requests requires the stepper to give each coroutine its own context and pass it to the continuation task.

Provenance sources: [^src-server-rsgi-adapter-py], [^src-server-wsgi-adapter-py], [^src-utils-concurrency-py].

[^src-server-worker-py]: `src/py/vertebra/server/worker/runner.py` — Python implementation module (src/py/vertebra/server/worker/runner.py).
[^src-server-dispatch-py]: `src/py/vertebra/server/dispatch/batch.py` — Batch partitioning and dispatch execution (src/py/vertebra/server/dispatch/batch.py).
[^src-server-handler-spec-py]: `src/py/vertebra/server/dispatch/handlers.py` — HandlerSpec compilation and specialized invoker builders (src/py/vertebra/server/dispatch/handlers.py).
[^src-server-handler-spec-cache]: `src/py/vertebra/server/dispatch/handlers.py::_wrap_response_cache_spec` — Compiled per-route response cache wrapper in `HandlerSpec`.
[^src-framework-cache-py]: `src/py/vertebra/framework/routing/response_cache.py::_CachedResponseEnvelope` — Compact array-like MessagePack response envelope and `v2:` key builder.
[^src-server-responses-py]: `src/py/vertebra/server/responses/coercion.py` — Response coercion, streaming, async completion, and worker executor lifecycle (src/py/vertebra/server/responses/coercion.py).
[^src-framework-params-request-py]: `src/py/vertebra/framework/params/request.py` — One-shot `RequestParams` compiler (`compile_request_params`).
[^src-framework-di-context-py]: `src/py/vertebra/di/_context.py` — `DIContext` scoped resolution, lazy child lock/cells/teardown, and `solve_sync_fast`.
[^src-framework-stores-py]: `src/py/vertebra/framework/stores.py` — Lazy Litestar and Redis/Valkey key-value store registrations.
[^src-framework-app-py]: `src/py/vertebra/framework/app/core.py` — Vertebra application container, deferred offload/mount imports, and slotted `State`.
[^src-framework-live-py]: `src/py/vertebra/framework/realtime/live.py` — Slotted `LiveState` and HLC containers.
[^src-framework-security-principal-py]: `src/py/vertebra/framework/security/principal.py` — Acyclic frozen `gc=False` security value objects.
[^src-utils-serializers-json-py]: `src/py/vertebra/utils/serializers/_json.py` — Lock-free copy-on-write JSON typed decoder and custom encoder caches.
[^src-utils-serializers-msgpack-py]: `src/py/vertebra/utils/serializers/_msgpack.py` — Lock-free copy-on-write MsgPack typed decoder cache.
[^src-cache-memory-py]: `src/py/vertebra/cache/_memory.py` — `MemoryCache` `Lock`, in-place entry updates, and conditional clock skipping.
[^src-server-loops-py]: `src/py/vertebra/server/loops.py` — Python implementation module (src/py/vertebra/server/loops.py).
[^src-server-fastpath-py]: `src/py/vertebra/server/routing/direct.py` — Python implementation module (src/py/vertebra/server/routing/direct.py).
[^src-server-fastpath-core-py]: `src/py/vertebra/server/routing/compiled.py` — Shared RouteDispatchProvider registry and direct route compilation core (src/py/vertebra/server/routing/compiled.py).
[^src-server-asgi-runner-py]: `src/py/vertebra/server/protocols/asgi/runner.py` — Python implementation module (src/py/vertebra/server/protocols/asgi/runner.py).
[^src-server-rsgi-adapter-py]: `src/py/vertebra/server/protocols/rsgi/adapter.py` — Python implementation module (src/py/vertebra/server/protocols/rsgi/adapter.py).
[^src-server-wsgi-adapter-py]: `src/py/vertebra/server/protocols/wsgi/adapter.py` — Python implementation module (src/py/vertebra/server/protocols/wsgi/adapter.py).
[^src-utils-concurrency-py]: `src/py/vertebra/utils/concurrency/__init__.py` — Python implementation package (src/py/vertebra/utils/concurrency).
[^src-extensions-litestar-fastpath-py]: `src/py/vertebra/extensions/litestar/fastpath.py` — Python implementation module (src/py/vertebra/extensions/litestar/fastpath.py).
[^src-extensions-litestar-direct-plan-py]: `src/py/vertebra/extensions/litestar/_direct_plan.py` — Litestar direct signature plan compilation and execution.
[^src-extensions-web-fastpath-base-py]: `src/py/vertebra/extensions/web/fastpath_base.py` — Shared ASGI DirectRouteDispatcher skeleton (`AsgiDirectRouteBase`) for Litestar, Starlette, and FastAPI.
[^src-extensions-web-wsgi-fastpath-py]: `src/py/vertebra/extensions/web/wsgi_fastpath.py` — Shared WSGI/ASGI DirectRouteDispatcher skeleton (`WsgiDirectRouteBase`) for Flask and Django.
[^src-agent-core-context-py]: `src/py/vertebra/agent/core/context.py::enter_request_task` — Task entry before agent context binding on the native eager path.
[^src-vertebra-py-src-asgi-rs]: `src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch` — Eager native coroutine stepping with `PyIter_Send`.
[^src-vertebra-py-src-request-rs]: `src/rs/vertebra-py/src/request.rs` — Rust Request PyO3 binding and direct Request::body access (src/rs/vertebra-py/src/request.rs).
[^type-cache]: `src/py/vertebra/server/responses/coercion.py::_classify_return_type` — Return type classification via `CopyOnWriteBoundedCache`.
[^scope-lifecycle]: `src/py/vertebra/di/_context.py::DIContext` — Request-scoped cleanup and error handling.
[^send-asgi]: `src/py/vertebra/server/protocols/asgi/queues.py::AsgiSend` — Synchronous ASGI message handling.
[^asgi-mount]: `src/rs/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel` — Bounded ASGI stream handoff.
[^sink-capture]: `src/rs/vertebra-py/src/transport/capture.rs::TestResponseSink` — Native test sink.
