---
type: Guide
title: "ASGI, RSGI & WSGI Runners"
description: "How the Python worker drives mounted ASGI 3.0, RSGI 2.0, and PEP 3333 WSGI apps via Rust C-API PyIter_Send batch drivers, lazy scopes, and zero-suspension awaitables, and how MiddlewareMountRunner runs root Python middleware around them."
status: stable
tags:
  - architecture
  - worker
  - asgi
  - rsgi
  - wsgi
  - python
generated:
  by: flow/0.40.0
  at: "2026-12-12T01:56:52Z"
verified:
  - by: agent:flow-executor
    at: "2026-12-13T16:48:28Z"
    commit: d64def3b
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-learn
    at: "2026-12-11T22:30:00Z"
    commit: 67aa7dff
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
  - by: agent:flow-sync
    at: "2026-11-12T01:15:00Z"
    commit: c8722c76
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: asgi-submit
    resource: repo:crates/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked
    title: Submission tracking for native responses
  - id: src-server-worker-py
    resource: repo:python/vertebra/server/worker/runner.py
    title: "Python implementation module (python/vertebra/server/worker/runner.py)"
  - id: src-server-mounts-py
    resource: repo:python/vertebra/server/mounts/spec.py
    title: "Lazy mount resolution and mount adapter/runner builders (python/vertebra/server/mounts/spec.py)"
  - id: src-server-loops-py
    resource: repo:python/vertebra/server/loops.py
    title: "Python implementation module (python/vertebra/server/loops.py)"
  - id: src-server-dispatch-py
    resource: repo:python/vertebra/server/dispatch/batch.py
    title: "Batch partitioning and O(1) mount decoding (python/vertebra/server/dispatch/batch.py)"
  - id: src-server-fastpath-core-py
    resource: repo:python/vertebra/server/routing/compiled.py
    title: "Python implementation module (python/vertebra/server/routing/compiled.py)"
  - id: src-server-fastpath-py
    resource: repo:python/vertebra/server/routing/direct.py
    title: "Python implementation module (python/vertebra/server/routing/direct.py)"
  - id: src-server-asgi-runner-py
    resource: repo:python/vertebra/server/protocols/asgi/runner.py
    title: "Python implementation module (python/vertebra/server/protocols/asgi/runner.py)"
  - id: src-server-asgi-queues-py
    resource: repo:python/vertebra/server/protocols/asgi/queues.py
    title: "Python implementation module (python/vertebra/server/protocols/asgi/queues.py)"
  - id: src-server-asgi-wire-py
    resource: repo:python/vertebra/server/protocols/asgi/_wire.py
    title: "Python implementation module (python/vertebra/server/protocols/asgi/_wire.py)"
  - id: src-server-rsgi-adapter-py
    resource: repo:python/vertebra/server/protocols/rsgi/adapter.py
    title: "Python implementation module (python/vertebra/server/protocols/rsgi/adapter.py)"
  - id: src-server-rsgi-websocket-py
    resource: repo:python/vertebra/server/protocols/rsgi/websocket.py
    title: "RSGI 2.0 WebSocket protocol served through the ASGI WebSocket session (python/vertebra/server/protocols/rsgi/websocket.py)"
  - id: src-server-asgi-ws-bridge-py
    resource: repo:python/vertebra/server/protocols/asgi/ws_bridge.py
    title: "Worker-side WebSocket bridge registry over reserved handler IDs (python/vertebra/server/protocols/asgi/ws_bridge.py)"
  - id: src-server-websocket-routes-py
    resource: repo:python/vertebra/server/dispatch/websocket.py
    title: "Native WebSocket route router and ASGI handler adapter (python/vertebra/server/dispatch/websocket.py)"
  - id: src-server-wsgi-adapter-py
    resource: repo:python/vertebra/server/protocols/wsgi/adapter.py
    title: "Python implementation module (python/vertebra/server/protocols/wsgi/adapter.py)"
  - id: src-server-mount-pipeline-py
    resource: repo:python/vertebra/server/mounts/middleware.py::MiddlewareMountRunner
    title: "Root Python middleware around ASGI, RSGI, and WSGI mounts with bounded streams"
  - id: src-server-vertebra-mount-py
    resource: repo:python/vertebra/server/mounts/runners.py::MountedAppRunner
    title: "Buffered protocol children of a mounted Vertebra app"
  - id: src-server-responses-py
    resource: repo:python/vertebra/server/responses/coercion.py
    title: "Progressive stream frames and trailers on async body iterators (python/vertebra/server/responses/coercion.py)"
  - id: src-server-dispatch-mw-py
    resource: repo:python/vertebra/server/dispatch/batch.py::run_worker_middleware_request
    title: "Worker middleware request runner and streamed placeholder hand-off"
  - id: src-vertebra-py-src-asgi-rs
    resource: repo:crates/vertebra-py/src/asgi/mod.rs
    title: "Rust ASGI module root and submodule exports (crates/vertebra-py/src/asgi/mod.rs)"
  - id: src-vertebra-py-src-rsgi-mod-rs
    resource: repo:crates/vertebra-py/src/rsgi/mod.rs
    title: "Rust implementation module (crates/vertebra-py/src/rsgi/mod.rs)"
  - id: src-vertebra-py-src-rsgi-scope-rs
    resource: repo:crates/vertebra-py/src/rsgi/scope.rs
    title: "Rust implementation module (crates/vertebra-py/src/rsgi/scope.rs)"
  - id: src-vertebra-py-src-rsgi-http-rs
    resource: repo:crates/vertebra-py/src/rsgi/http.rs
    title: "Rust implementation module (crates/vertebra-py/src/rsgi/http.rs)"
  - id: src-vertebra-py-src-wsgi-environ-rs
    resource: repo:crates/vertebra-py/src/wsgi/environ.rs
    title: "Rust implementation module (crates/vertebra-py/src/wsgi/environ.rs)"
  - id: src-vertebra-py-src-wsgi-runner-rs
    resource: repo:crates/vertebra-py/src/wsgi/runner.rs
    title: "Rust implementation module (crates/vertebra-py/src/wsgi/runner.rs)"
  - id: src-vertebra-py-src-wsgi-pool-rs
    resource: repo:crates/vertebra-py/src/wsgi/pool.rs
    title: "Rust adaptive WSGI executor and lazy thread pool (crates/vertebra-py/src/wsgi/pool.rs)"
---

# ASGI, RSGI & WSGI Runners

<!-- truth: start -->
- `drive_asgi_batch`, `drive_native_batch`, and `drive_rsgi_batch` open one `RequestTaskScope` per batch and step coroutines in Rust via `PyIter_Send` inside a native `RequestTask` (`asgi/request_task.rs`), flushing completed inline replies through `ResponseSubmitter::submit_batch_flushed` and suspending waiting requests on the active event loop without extra wrapper tasks.
- `loops.py` resolves `LoopBackend` (`auto`, `uvloop`, `winloop`, `rloop`, `zuvloop`, `asyncio`) via `_LOOP_BACKEND_SPECS`, probing platform fast loops before falling back to stdlib `asyncio`.
- `routing/compiled.py` defines `CompiledRouteBase`, `RouteDispatchProvider`, `CompiledHandlerPlan`, and `QueryParamSpec` so `attach_framework_fastpath` resolves lazy framework adapters and `__vertebra_fastpath__` without importing unselected frameworks.
- `AsgiProtocol` and `RsgiHttpProtocol` stream chunks progressively via `submit_stream_frame` while `AsgiRunner.__call__` stays buffered; lazy mount import, ASGI lifespan, and RSGI `__rsgi_init__` failures raise `WorkerStartupError` (`EXIT_STARTUP_FAILURE = 78`).
- WebSocket upgrades reach the worker's `AsgiWebSocketRegistry`, which resolves the longest covering ASGI or RSGI mount; RSGI mounts register as `RsgiWebSocketApp` targets that serve the RSGI 2.0 WebSocket protocol through the same ASGI session, security checks, and close handling. Native WebSocket routes match first; otherwise the longest covering mount serves, and a path whose longest covering mount is WSGI is rejected with `404` instead of reaching a shorter mount.
- `drive_rsgi_batch` drives RSGI 2.0 scopes (async and `--interface rsgi-sync` sync variants) with frozen `_RsgiReadyAwaitable` singletons, batch-shared `Arc<RsgiServerMeta>`, and lazy `RsgiHttpProtocol` initialization; `drive_wsgi_batch` routes PEP 3333 batches through the adaptive `WsgiExecutor` (`2_000 µs` stall threshold, `2 s` hysteresis, watchdog handoff, `cpus * 12` clamped `64..128` lazy threads) over shared `Arc<WsgiServerConfig>` and zero-copy `WsgiInput::from_snapshot` buffers.
- With root Python middleware, `MiddlewareMountRunner` serves each ASGI, RSGI, and WSGI mount through the compiled chain and an endpoint that returns a native `Response`; multi-chunk bodies return a streaming placeholder fed by a queue bounded at `DEFAULT_STREAM_HIGH_WATERMARK = 192`. Without it, mounts keep the batch drivers above [^src-server-mount-pipeline-py].
- ASGI, RSGI, and WSGI children of a mounted `Vertebra` app answer buffered: ASGI through `run_single` (`pathsend` as `Response.from_file`), RSGI through `run_single` and `take_response`, and WSGI on the worker executor with a plain `500` for an exception [^src-server-vertebra-mount-py].
<!-- truth: end -->

Mounted applications (`App.mount(prefix, app_or_spec, protocol=..., lazy=True)` or `vtb run --mount`) run through protocol adapters built via [`instantiate_mount_runners`](../../../../../python/vertebra/server/mounts/spec.py)[^src-server-mounts-py] for [`Worker`](../../../../../python/vertebra/server/worker/runner.py)[^src-server-worker-py] after resolving lazy string specs via `resolve_mount_target` (`detect_interface` checks `__rsgi__`, then ASGI, then WSGI) on the loop selected by [`resolve_loop_backend`](../../../../../python/vertebra/server/loops.py)[^src-server-loops-py]. Mounts resolve strictly in `O(1)` via `MOUNT_HANDLER_BASE | mount_idx` in [`partition_batch`](../../../../../python/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py] (see [PyO3 FFI & Batch Dispatch](pyo3-ffi-and-batch-dispatch.md) and [Framework Extensions](../../domains/extensions/litestar.md)).

## ASGI 3.0 (`asgi/`, `protocols/asgi/runner.py`)

The native finalizer tracks `vertebra.server.responses.streaming.submit_stream_frame`. Patch that module in tests. Once the first frame commits headers, a failing producer must end the stream without submitting a second HTTP response. Test failures on both sides of the first submission [^asgi-submit].

### Rust `AsgiScope`, `AsgiProtocol` & `drive_asgi_batch` ([`asgi/mod.rs`](../../../../../crates/vertebra-py/src/asgi/mod.rs)[^src-vertebra-py-src-asgi-rs])

- **`AsgiScope`** ([`asgi/scope.rs`](../../../../../crates/vertebra-py/src/asgi/scope.rs)): Lazy mapping (`immutable_type`, conditional `freelist = 128` on GIL builds) over `Arc<BatchSnapshot>` with a 24-slot inline cache (`KNOWN_KEYS`: `0..14` standard ASGI 3.0, `14..20` Litestar v2/v3, `20..24` Starlette/FastAPI; interned via `pyo3::intern!`, using `PyFrozenDict::empty` and immortal singletons on Python 3.15) tracked by a `u32` `populated_mask` so `Drop` decrements only materialized slots via `trailing_zeros()` instead of scanning all 24 slots. `body_bytes()` reads directly from `BatchSnapshot` without allocating an ASGI request dict.
- **Immediate Awaitables** ([`asgi/awaitables.rs`](../../../../../crates/vertebra-py/src/asgi/awaitables.rs)): `EmptyAwaitable` and `ValueAwaitable` (`frozen, immutable_type`) complete on `__next__` via `PyStopIteration` without yielding to the event loop.
- **`AsgiProtocol`** ([`asgi/protocol.rs`](../../../../../crates/vertebra-py/src/asgi/protocol.rs)): Implements `receive`, `send`, `__call__`, and `send_raw_response(status, headers, body)` in Rust. `receive()` returns `http.request` via `ValueAwaitable` and parks on a disconnect future only on subsequent reads. `send_raw_response()` bypasses intermediate ASGI dicts; `send()` streams progressive chunks via `submit_stream_frame` (and `http.response.pathsend`), emitting `STREAM_FLAG_ERROR` on mid-stream failure.
- **Coroutine Stepping (`drive_asgi_batch`, `drive_native_batch` in [`asgi/batch.rs`](../../../../../crates/vertebra-py/src/asgi/batch.rs))**: Opens one `RequestTaskScope` per batch and steps each coroutine inside a native `RequestTask` ([`asgi/request_task.rs`](../../../../../crates/vertebra-py/src/asgi/request_task.rs)) with `PyIter_Send(coro, None, &mut result)`:
  - `PYGEN_RETURN`: completes inline, recycles the task object when unreferenced on GIL builds, and flushes inline replies through `ResponseSubmitter::submit_batch_flushed` (moving owned `Vec<u8>` headers/bodies zero-copy into `Bytes` on Embedded mode and serializing SHM writes under `ShmResponseLock`).
  - `PYGEN_NEXT`: suspends the `RequestTask` onto the active event loop with its yielded awaitable, protocol finalizer, and isolated `contextvars.Context` while keeping it visible in `asyncio.all_tasks()`.
  - `PYGEN_ERROR`: logs unhandled exceptions and emits `500` if headers were not sent.

### `AsgiRunner`, `AsgiLifespan` & Fastpath Attachment

- **Lifespan**: [`AsgiLifespan`](../../../../../python/vertebra/server/protocols/asgi/runner.py)[^src-server-asgi-runner-py] runs ASGI `lifespan.startup` on worker entry and `lifespan.shutdown` on exit, passing `lifespan_state` into `scope["state"]`; nested `Vertebra` mounts run `startup()` and `shutdown()` in its place. Apps without lifespan degrade to HTTP-only; lazy mount import (`phase="import"`), ASGI lifespan (`phase="lifespan"`), and RSGI `__rsgi_init__` (`phase="rsgi_init"`) failures raise `WorkerStartupError` (exit code `78`).
- **Lazy Fastpath Registry**: [`routing/compiled.py`](../../../../../python/vertebra/server/routing/compiled.py)[^src-server-fastpath-core-py] defines `RouteDispatchProvider`, `get_attached_fastpath` / `set_attached_fastpath` (falling back to `app.state` for slotted apps), `_BUFFERED_RESPONSE_SPECS` / `serialize_buffered_response`, and lazy providers for Litestar, FastAPI, Starlette, Flask, and Django. [`attach_framework_fastpath`](../../../../../python/vertebra/server/routing/direct.py)[^src-server-fastpath-py] finalizes `VertebraPlugin` state and attaches matching fastpaths, forwarding standard buffered responses without background tasks directly before falling back to wrapped ASGI.
[`AsgiReceive` and `AsgiSend`](../../../../../python/vertebra/server/protocols/asgi/queues.py)[^src-server-asgi-queues-py] support buffered calls. Native `AsgiStreamChannel` provides bounded inbound and outbound queues on one event loop. Ready operations return immediately. A blocked reader or writer owns an asyncio future. Cancelling a writer prevents its item from being sent.

## RSGI 2.0 (`rsgi/`, `protocols/rsgi/adapter.py`)

- **`RsgiScope`** ([`rsgi/scope.rs`](../../../../../crates/vertebra-py/src/rsgi/scope.rs)[^src-vertebra-py-src-rsgi-scope-rs]): Frozen `immutable_type` storing `(Arc<BatchSnapshot>, index, Arc<RsgiServerMeta>, OnceLock<Option<String>>, PyOnceLock<Py<Headers>>)` with zero eager string allocations; exposes `rsgi_version = "2.0"` (omitting removed `root_path`), slices `path` lazily, and returns interned constants for `proto`, `http_version`, `scheme`, and standard methods. Lifecycle hooks `__rsgi_init__()` and `__rsgi_del__()` take zero arguments.
- **`RsgiReadyAwaitable` & Lazy `RsgiHttpProtocol`** ([`rsgi/http.rs`](../../../../../crates/vertebra-py/src/rsgi/http.rs)[^src-vertebra-py-src-rsgi-http-rs]): `_RsgiReadyAwaitable` is frozen (`&self` on `__await__`/`__next__`) so concurrent awaits under free-threaded Python never race on mutable borrows. `RsgiHttpProtocol` exposes RSGI 2.0 `read`/`reader`/`watch`/`write*`/`writer`/`abort` methods alongside `RSGIProtocolError`, `RSGIProtocolClosed`, and `RSGIReadError`, lazily initializes buffered/streaming state only on demand, and submits directly into SHM/`BatchBridge` (detaching the GIL for file reads; buffering only when `direct_submit=False` in tests).
- **`drive_rsgi_batch`** ([`rsgi/mod.rs`](../../../../../crates/vertebra-py/src/rsgi/mod.rs)[^src-vertebra-py-src-rsgi-mod-rs]): Resolves `getattr(app, "__rsgi__", app)` once per batch (supporting both async and `--interface rsgi-sync` callables), shares one `Arc<RsgiServerMeta>` across the batch, opens a `RequestTaskScope` to step async handlers via `PyIter_Send` inside `RequestTask`, suspends waiting coroutines directly on the event loop, and flushes completed inline responses via `ResponseSubmitter::submit_batch_flushed`. [`RsgiAdapter`](../../../../../python/vertebra/server/protocols/rsgi/adapter.py)[^src-server-rsgi-adapter-py] delegates directly to it.
- **WebSocket mounts** ([`protocols/rsgi/websocket.py`](../../../../../python/vertebra/server/protocols/rsgi/websocket.py)[^src-server-rsgi-websocket-py]): The Rust ingress forwards every WebSocket upgrade that no native realtime mount claims to the worker over the reserved WebSocket handler ID; the worker's [`AsgiWebSocketRegistry`](../../../../../python/vertebra/server/protocols/asgi/ws_bridge.py)[^src-server-asgi-ws-bridge-py] first asks its [`WebSocketRouter`](../../../../../python/vertebra/server/dispatch/websocket.py)[^src-server-websocket-routes-py] for a native route, serving a match through `WebSocketRouteApp` with the owning app's prefix as `root_path` and skipping registry-level handshake security, and otherwise matches the longest mount prefix on a segment boundary. `Worker._build_asgi_websocket_registry` passes WSGI mount prefixes as `blocked_prefixes`, so a WebSocket under a WSGI mount gets `404` exactly as HTTP routing would send it to that WSGI app, and wraps each RSGI mount's `__rsgi__` target in `RsgiWebSocketApp`, an ASGI WebSocket callable that builds an RSGI 2.0 `ws` `RsgiScope` and hands the app an `RsgiWebSocketProtocol`. `accept()` returns a `(reader, writer)` transport pair; `reader.read()` yields `RsgiWebSocketMessage(kind, data)` with `kind` `0` (`close`), `1` (`bytes`), or `2` (`string`). `close(status)` before `accept()` rejects the upgrade with HTTP `status` (`403` unless 4xx/5xx), an app that returns without accepting is rejected with `403`, and `writer.close(code)` after `accept()` sends that close code (default `1000`, also sent when the app returns without closing). Sending after close raises `RSGIProtocolClosed`. The test client reuses `RsgiWebSocketApp`, so RSGI WebSocket behavior is identical in-process.

## WSGI / PEP 3333 (`wsgi/`, `protocols/wsgi/adapter.py`)

- **`WsgiEnviron`, `WsgiServerConfig` & `WsgiInput`** ([`wsgi/environ.rs`](../../../../../crates/vertebra-py/src/wsgi/environ.rs)[^src-vertebra-py-src-wsgi-environ-rs]): Lazy PEP 3333 mapping over `Arc<BatchSnapshot>` backed by a batch-shared `Arc<WsgiServerConfig>` (`root_path`, `server_name`, `server_port`, `server_port_str`, `url_scheme`), `intern_static_wsgi_key` (`pyo3::intern!`), cached `WSGI_VERSION_TUPLE`, and on-demand `HTTP_*` construction. `WsgiInput::from_snapshot` reads request bodies zero-copy from the snapshot.
- **Adaptive `WsgiExecutor`, `drive_wsgi_batch` & `WsgiStartResponse`** ([`wsgi/pool.rs`](../../../../../crates/vertebra-py/src/wsgi/pool.rs)[^src-vertebra-py-src-wsgi-pool-rs], [`wsgi/runner.rs`](../../../../../crates/vertebra-py/src/wsgi/runner.rs)[^src-vertebra-py-src-wsgi-runner-rs]): [`WsgiExecutor`](../../../../../crates/vertebra-py/src/wsgi/pool.rs)[^src-vertebra-py-src-wsgi-pool-rs] keeps zero-I/O PEP 3333 handlers (and Flask/Django fastpaths) on the inline batch path while automatically spilling blocking I/O batches into a lazy Rust worker thread pool:
  - `VERTEBRA_WSGI_MODE`: `"auto"` (default on GIL builds: adaptive inline-to-pool fallback), `"concurrent"` (default on free-threaded `Py_GIL_DISABLED` builds: always dispatch to the Rust thread pool), or `"inline"` (strictly inline).
  - `VERTEBRA_WSGI_THREADS`: defaults to `available_cpus * 12` clamped to `64..=128` (explicit overrides clamped to `1..=512`), spawning `vertebra-wsgi-{idx}` OS threads lazily on first concurrent dispatch so zero-I/O apps pay zero worker-thread overhead.
  - `VERTEBRA_WSGI_STALL_US`: defaults to `2_000` (`2 ms`); multi-item inline batches record per-item timestamps (reusing `item_end` as the next `item_start`) and publish an `InlineBatchHandoff` monitored by a lazy `vertebra-wsgi-watchdog` thread so stalled batches hand off unclaimed items mid-flight and hold concurrent dispatch for a `2 s` hysteresis window (`DEFAULT_HYSTERESIS_US = 2_000_000`) before returning to inline execution. `Worker.run()` drains and joins the pool on shutdown via `shutdown_wsgi_executor()` (detaching the GIL across joins).
  - `WsgiStartResponse.send_raw_response(status, headers, body)` lets Flask/Django fastpaths bypass status-line formatting and header-list allocation; single-chunk `[b"..."]` or `(b"...",)` bodies submit zero-copy via `PreparedRawBody::PyBytes` through `ResponseSubmitter::submit_batch_flushed` on inline batches (and `submit_raw_inner` from concurrent worker threads, serialized by `ShmResponseLock` in SHM mode) while preserving PEP 3333 `write()` and pre-header `exc_info`. [`WsgiAdapter.spawn_batch`](../../../../../python/vertebra/server/protocols/wsgi/adapter.py)[^src-server-wsgi-adapter-py] and `single_root_wsgi` invoke `drive_wsgi_batch` directly without Python `ThreadPoolExecutor` hops.

## Root Middleware Around Mounts (`mounts/middleware.py`)

- **Scheduling**: [`MiddlewareMountRunner`](../../../../../python/vertebra/server/mounts/middleware.py)[^src-server-mount-pipeline-py] compiles root middleware once around a protocol endpoint. `spawn_batch` starts one task per request on the scheduler's next loop and submits through `submit_response`; `run_single` reads any stream into the body.
- **ASGI**: The endpoint pushes `http.request` into an `AsgiStreamChannel` and drives `dispatch_app` on `asyncio.Task(..., eager_start=True)`. A single body message returns a plain `Response`, and `pathsend` returns `Response.from_file`. More body messages, or `trailers: True` at start, return a placeholder whose `_AsgiBodyStream` yields chunks and collects `http.response.trailers` into `trailers`. A missing start, a status outside `100..599`, or an unsupported message raises `AsgiProtocolError`.
- `WsgiMountCapture` runs the application on a worker thread. It can return a materialized body or a file response directly. A generator hands off the first chunk before the producer continues. Closing the consumer wakes a writer blocked on a full queue.
- `RsgiMountProtocol` tracks the response and exposes disconnects. A later response replaces the earlier one. File operations raise in the app. Stream sends honor backpressure and report a closed peer with `ConnectionResetError`. An app that exits without a response produces a 500.
- **Stream hand-off**: [`run_worker_middleware_request`](../../../../../python/vertebra/server/dispatch/batch.py)[^src-server-dispatch-mw-py], route middleware, flattened mounts, and nested mounts share one `PendingStream` owner (`vertebra.server.responses.streaming.PendingStream`, re-exported from `server.dispatch.batch`) that tags the placeholder response with a sentinel header and carries background tasks. When middleware returns the tagged placeholder or a rebuilt empty-body response preserving status or returning a `2xx` status other than `204`, `PendingStream.claim` attaches the stream and merges headers; returning a replacement response or raising calls `PendingStream.claim` / `PendingStream.abandon` to close unconsumed generators and cancel mounted app tasks. Each mount endpoint passes a multi-chunk body to `_StreamHolder.hand_off`, which registers via `PendingStream.current().mark(...)` and returns the placeholder (returning `None` outside a middleware scope so the endpoint reads whole with `_join`).
- **Trailers and HTTP version**: [`_stream_async_iterable`](../../../../../python/vertebra/server/responses/coercion.py)[^src-server-responses-py] reads `body_iter.trailers` after the last chunk and sends them on the final frame with `STREAM_FLAG_TRAILERS | STREAM_FLAG_FINAL`. Rebuilt mount requests use `Request.from_parts(..., http_version=...)` (default `"1.1"`), so children see the client's version ([`MountedAppRunner`](../../../../../python/vertebra/server/mounts/runners.py)[^src-server-vertebra-mount-py]).

## Wire Helpers & `isinstance` Rule

[`protocols/asgi/_wire.py`](../../../../../python/vertebra/server/protocols/asgi/_wire.py)[^src-server-asgi-wire-py] provides ASGI wire helpers, and [`protocols/wsgi/adapter.py`](../../../../../python/vertebra/server/protocols/wsgi/adapter.py) constructs synthetic `WsgiEnviron` mappings for unit tests. Always import native FFI classes (`AsgiScope`, `WsgiEnviron`, `Request`, `Response`, `Headers`) from `vertebra._vertebra` for `isinstance` checks.

[^src-server-worker-py]: `python/vertebra/server/worker/runner.py` — Python implementation module (python/vertebra/server/worker/runner.py).
[^src-server-mounts-py]: `python/vertebra/server/mounts/spec.py` — Lazy mount resolution and mount adapter/runner builders (python/vertebra/server/mounts/spec.py).
[^src-server-loops-py]: `python/vertebra/server/loops.py` — Python implementation module (python/vertebra/server/loops.py).
[^src-server-dispatch-py]: `python/vertebra/server/dispatch/batch.py` — Batch partitioning and O(1) mount decoding (python/vertebra/server/dispatch/batch.py).
[^src-server-fastpath-core-py]: `python/vertebra/server/routing/compiled.py` — Python implementation module (python/vertebra/server/routing/compiled.py).
[^src-server-fastpath-py]: `python/vertebra/server/routing/direct.py` — Python implementation module (python/vertebra/server/routing/direct.py).
[^src-server-asgi-runner-py]: `python/vertebra/server/protocols/asgi/runner.py` — Python implementation module (python/vertebra/server/protocols/asgi/runner.py).
[^src-server-asgi-queues-py]: `python/vertebra/server/protocols/asgi/queues.py` — Python implementation module (python/vertebra/server/protocols/asgi/queues.py).
[^src-server-asgi-wire-py]: `python/vertebra/server/protocols/asgi/_wire.py` — Python implementation module (python/vertebra/server/protocols/asgi/_wire.py).
[^src-server-rsgi-adapter-py]: `python/vertebra/server/protocols/rsgi/adapter.py` — Python implementation module (python/vertebra/server/protocols/rsgi/adapter.py).
[^src-server-rsgi-websocket-py]: `python/vertebra/server/protocols/rsgi/websocket.py` — RSGI 2.0 WebSocket protocol served through the ASGI WebSocket session (python/vertebra/server/protocols/rsgi/websocket.py).
[^src-server-asgi-ws-bridge-py]: `python/vertebra/server/protocols/asgi/ws_bridge.py` — Worker-side WebSocket bridge registry over reserved handler IDs (python/vertebra/server/protocols/asgi/ws_bridge.py).
[^src-server-websocket-routes-py]: `python/vertebra/server/dispatch/websocket.py` — Native WebSocket route router and ASGI handler adapter (python/vertebra/server/dispatch/websocket.py).
[^src-server-wsgi-adapter-py]: `python/vertebra/server/protocols/wsgi/adapter.py` — Python implementation module (python/vertebra/server/protocols/wsgi/adapter.py).
[^src-server-mount-pipeline-py]: `python/vertebra/server/mounts/middleware.py::MiddlewareMountRunner` — Root Python middleware around ASGI, RSGI, and WSGI mounts with bounded streams.
[^src-server-vertebra-mount-py]: `python/vertebra/server/mounts/runners.py::MountedAppRunner` — Buffered protocol children of a mounted `Vertebra` app.
[^src-server-responses-py]: `python/vertebra/server/responses/coercion.py` — Progressive stream frames and trailers on async body iterators.
[^src-server-dispatch-mw-py]: `python/vertebra/server/dispatch/batch.py::run_worker_middleware_request` — Worker middleware request runner and streamed placeholder hand-off.
[^src-vertebra-py-src-asgi-rs]: `crates/vertebra-py/src/asgi/mod.rs` — Rust ASGI module root and submodule exports (crates/vertebra-py/src/asgi/mod.rs).
[^src-vertebra-py-src-rsgi-mod-rs]: `crates/vertebra-py/src/rsgi/mod.rs` — Rust implementation module (crates/vertebra-py/src/rsgi/mod.rs).
[^src-vertebra-py-src-rsgi-scope-rs]: `crates/vertebra-py/src/rsgi/scope.rs` — Rust implementation module (crates/vertebra-py/src/rsgi/scope.rs).
[^src-vertebra-py-src-rsgi-http-rs]: `crates/vertebra-py/src/rsgi/http.rs` — Rust implementation module (crates/vertebra-py/src/rsgi/http.rs).
[^src-vertebra-py-src-wsgi-environ-rs]: `crates/vertebra-py/src/wsgi/environ.rs` — Rust implementation module (crates/vertebra-py/src/wsgi/environ.rs).
[^src-vertebra-py-src-wsgi-runner-rs]: `crates/vertebra-py/src/wsgi/runner.rs` — Rust implementation module (crates/vertebra-py/src/wsgi/runner.rs).
[^src-vertebra-py-src-wsgi-pool-rs]: `crates/vertebra-py/src/wsgi/pool.rs` — Rust adaptive WSGI executor and lazy thread pool (crates/vertebra-py/src/wsgi/pool.rs).
[^asgi-submit]: `crates/vertebra-py/src/asgi/finalize.rs::try_submit_native_special_checked` — Submission tracking for native responses.
