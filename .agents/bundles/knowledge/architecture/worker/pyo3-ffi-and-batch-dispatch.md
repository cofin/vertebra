---
type: Guide
title: PyO3 FFI & Vectorized Batch Dispatch
description: "The vertebra._vertebra module surface, anchored zero-copy Request/Headers/Response/RequestBatch types, RouteDispatchProvider dispatch plans, and Worker batch execution."
status: stable
tags:
- architecture
- worker
- pyo3
- ffi
- batch-dispatch
generated:
  by: flow/0.26.0
  at: '2026-11-04T04:33:00Z'
verified:
- by: agent:antigravity
  at: "2026-12-28T18:15:00Z"
  commit: "167052ec0"
- by: agent:executor
  at: "2026-12-20T20:55:00Z"
  commit: "712f80c60"
- by: agent:flow-docs
  at: '2026-12-13T15:48:03Z'
  commit: 30416beb
- by: agent:flow-learn
  at: "2026-12-12T01:56:52Z"
  commit: 565e5a797
- by: agent:flow-executor
  at: '2026-12-06T06:15:00Z'
  commit: c111e2ea
- by: agent:flow-setup
  at: '2026-11-27T22:10:00Z'
  commit: f3b624a2
- by: agent:flow-executor
  at: '2026-11-13T06:06:00Z'
  commit: 05d88d00
- by: agent:flow-learn
  at: '2026-11-08T18:26:31.591504Z'
  commit: 067fa901
sources:
- id: wire-submit
  resource: repo:crates/vertebra-py/src/transport/submit.rs::submit_batch_raw
  title: Batch response handoff
- id: wire-streams
  resource: repo:crates/vertebra-py/src/transport/stream.rs::submit_stream_frame
  title: Stream delivery
- id: router-ffi
  resource: repo:crates/vertebra-py/src/router.rs::PyRouter
  title: Python binding to the native router
- id: native-call
  resource: repo:crates/vertebra-py/src/asgi/batch.rs::drive_native_batch
  title: Initial coroutine step
- id: raw-types
  resource: repo:python/vertebra/server/responses/media.py::DIRECT_SUBMIT_TYPES
  title: Directly submitted response classes
- id: raw-response
  resource: repo:crates/vertebra-py/src/response.rs::RawJsonResponse
  title: Immutable JSON and MessagePack response buffers
- id: asgi-mount
  resource: repo:crates/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel
  title: Bounded ASGI stream handoff
- id: wsgi-mount
  resource: repo:crates/vertebra-py/src/wsgi/runner/mount.rs::WsgiMountCapture
  title: WSGI capture and iterator cleanup
- id: rsgi-mount
  resource: repo:crates/vertebra-py/src/rsgi/mount.rs::RsgiMountProtocol
  title: RSGI mount response adapter
- id: sink-capture
  resource: repo:crates/vertebra-py/src/transport/capture.rs::TestResponseSink
  title: Native test sink
- id: cache-dto
  resource: repo:crates/vertebra-py/src/msgspec_bridge/dispatch.rs::ColumnPermutationPlan
  title: Decoder lookup and DTO projection
- id: src-vertebra-py-src-lib-rs
  resource: repo:crates/vertebra-py/src/lib.rs
  title: Rust implementation module (crates/vertebra-py/src/lib.rs)
- id: src-vertebra-py-src-transport-rs
  resource: repo:crates/vertebra-py/src/transport/mod.rs
  title: Rust implementation module (crates/vertebra-py/src/transport/mod.rs)
- id: src-vertebra-py-src-request-rs
  resource: repo:crates/vertebra-py/src/request.rs
  title: Rust implementation module (crates/vertebra-py/src/request.rs)
- id: src-vertebra-py-src-headers-rs
  resource: repo:crates/vertebra-py/src/headers.rs
  title: Rust implementation module (crates/vertebra-py/src/headers.rs)
- id: src-vertebra-py-src-response-rs
  resource: repo:crates/vertebra-py/src/response.rs
  title: Rust implementation module (crates/vertebra-py/src/response.rs)
- id: src-vertebra-py-src-msgspec-bridge-rs
  resource: repo:crates/vertebra-py/src/msgspec_bridge/mod.rs
  title: Rust implementation module (crates/vertebra-py/src/msgspec_bridge/mod.rs)
- id: src-vertebra-py-src-async-bridge-rs
  resource: repo:crates/vertebra-py/src/lib.rs
  title: Core ReadyAwaitable, TaskAwaitable, and TaskPanicError bridge
- id: src-vertebra-py-src-broker-rs
  resource: repo:crates/vertebra-py/src/broker.rs
  title: Native LeaseBroker, StatementCache, SharedCache, and pubsub_publish bindings
- id: src-vertebra-py-src-gcp-auth-rs
  resource: repo:crates/vertebra-py/src/gcp_auth.rs
  title: Native GCP token cache and HTTP/2 post exports in vertebra._vertebra
- id: src-vertebra-py-src-gcp-identity-rs
  resource: repo:crates/vertebra-py/src/gcp_identity.rs
  title: Native GCP OIDC ID token cache exports in vertebra._vertebra
- id: src-vertebra-py-src-errors-rs
  resource: repo:crates/vertebra-py/src/errors.rs
  title: Canonical DatabaseError and GoogleCloudError exception hierarchy
- id: src-vertebra-py-src-vector-rs
  resource: repo:crates/vertebra-py/src/vector.rs
  title: Zero-copy VectorView, VectorBatchView, VectorCache, and StaticTextEmbedder
- id: src-vertebra-py-src-text-rs
  resource: repo:crates/vertebra-py/src/text.rs
  title: Native text, identifier, humanize, and UUID/NanoID primitives
- id: src-vertebra-pyi
  resource: repo:python/vertebra/_vertebra.pyi
  title: Core extension type stubs (python/vertebra/_vertebra.pyi)
- id: src-bundler-pyi
  resource: repo:python/vertebra/build/_native.pyi
  title: Python implementation module (python/vertebra/build/_native.pyi)
- id: src-storage-pyi
  resource: repo:python/vertebra/storage/_native.pyi
  title: Python implementation module (python/vertebra/storage/_native.pyi)
- id: src-bigquery-pyi
  resource: repo:python/vertebra/db/adapters/bigquery/_native.pyi
  title: Python implementation module (python/vertebra/db/adapters/bigquery/_native.pyi)
- id: src-spanner-pyi
  resource: repo:python/vertebra/db/adapters/spanner/_native.pyi
  title: Python implementation module (python/vertebra/db/adapters/spanner/_native.pyi)
- id: src-postgres-pyi
  resource: repo:python/vertebra/db/adapters/postgres/_native.pyi
  title: Python stub module (python/vertebra/db/adapters/postgres/_native.pyi)
- id: src-vertebra-postgres-src-lib-rs
  resource: repo:crates/vertebra-postgres/src/lib.rs
  title: Native PostgreSQL PyO3 extension exports and gil_used = false
- id: src-vertebra-postgres-src-replication-mod-rs
  resource: repo:crates/vertebra-postgres/src/replication/mod.rs
  title: AsyncPostgresReplication bridge, future cancellation, and delivery gating
- id: src-server-worker-py
  resource: repo:python/vertebra/server/worker/runner.py
  title: Python implementation module (python/vertebra/server/worker/runner.py)
- id: src-server-dispatch-py
  resource: repo:python/vertebra/server/dispatch/batch.py
  title: BatchDispatchPlan, partition_batch, and dispatch_batch
- id: src-server-handler-spec-py
  resource: repo:python/vertebra/server/dispatch/handlers.py
  title: HandlerSpec and compile_handler_table compilation
- id: src-server-responses-py
  resource: repo:python/vertebra/server/responses/coercion.py
  title: Response coercion and progressive stream submission
- id: src-server-mounts-py
  resource: repo:python/vertebra/server/mounts/spec.py
  title: Lazy import-string mount resolution (python/vertebra/server/mounts/spec.py)
- id: src-server-loops-py
  resource: repo:python/vertebra/server/loops.py
  title: Python implementation module (python/vertebra/server/loops.py)
- id: src-server-fastpath-py
  resource: repo:python/vertebra/server/routing/direct.py
  title: Python implementation module (python/vertebra/server/routing/direct.py)
- id: src-server-fastpath-core-py
  resource: repo:python/vertebra/server/routing/compiled.py
  title: RouteDispatchProvider protocol and CompiledHandlerPlan route bypass contracts
- id: src-utils-zero-copy-py
  resource: repo:python/vertebra/utils/serializers/_zero_copy.py
  title: Direct vectorcall and gRPC LPM native bindings
- id: src-db-py-async
  resource: repo:crates/vertebra-db/src/py_async.rs
  title: Per-extension completion queues and SHM capsule construction
- id: src-core-shm-capsule
  resource: repo:crates/vertebra-core/src/shm.rs
  title: C ABI capsule and shared-memory mapping ownership
- id: src-py-arrow-cursor
  resource: repo:crates/vertebra-py/src/db/mod.rs
  title: ArrowCursor capsule adoption, dialers, and native DB exports
- id: src-storage-native-completion
  resource: repo:crates/vertebra-storage/src/lib.rs::spawn_rust_task
  title: Native storage completion and cancellation
- id: src-storage-core-gcp
  resource: repo:crates/vertebra-core/src/gcp_auth/cache.rs::GcpTokenCache
  title: Canonical GCP token authority
- id: src-storage-python-facade
  resource: repo:python/vertebra/storage/_sync.py
  title: Storage facade and shared cache handles
- id: src-py-arrow-py
  resource: repo:crates/vertebra-py/src/db/arrow_py.rs
  title: Column-dispatched CPython PyDateTime Arrow hydration
- id: src-server-dispatch-exceptions
  resource: repo:python/vertebra/server/dispatch/exceptions.py::mark_observation_before_send
  title: Observation-only before_send hook tagging
- id: src-storage-codec-bridge
  resource: repo:python/vertebra/storage/arrow.py::_CodecBridge
  title: Caller-loop I/O and worker codec ownership
---

# PyO3 FFI & Vectorized Batch Dispatch

<!-- truth: start -->
- All 17 PyO3 extensions declare `#[pymodule(gil_used = false)]`. The public bindings of the core module are listed in `python/vertebra/_vertebra.pyi`, with internal test helpers under `vertebra._testing` (`_testing.pyi`) [^src-vertebra-pyi].
- `RequestBatch`, `Request` and their read-only views share an `Arc<BatchSnapshot>`. A retained view keeps its backing alive until the last consumer releases it.
- `Worker` compiles routes into `HandlerSpec` tables, checks `RequestBatch::has_reserved()` before scanning for reserved control handlers, keeps `all_sync_native` and `native_only` on the native batch path even with observation-only `before_send` hooks (flushing sync replies via `submit_batch_raw` and driving async replies via `drive_native_batch`), defers WebSocket `OP_OPEN` header materialization until open frames, streams tuple iterables progressively, resolves lazy string mounts on startup, and drives ASGI/RSGI/WSGI mounts directly from Rust [^src-server-dispatch-exceptions].
- Optional database extensions (`_bigquery`, `_duckdb`, `_mssql`, `_mysql`, `_oracle`, `_postgres`, `_redis`, `_spanner`, `_sqlite`, `_valkey`) isolate per-loop completion drainers (`spawn_rust_db_task_with_attr` / `_and_future` / `_and_cancel`), guard ordered replication and listener leases with RAII guards, and transfer Arrow tables via `vertebra.ShmCapsule`.
- `drive_native_batch` accepts optional `raw_header` and `content_type` alongside the request. The finalizer retains them across suspension [^native-call].
- `DIRECT_SUBMIT_TYPES` includes `RawJsonResponse` and `RawMsgPackResponse`. These immutable buffers already carry the encoded payload and media type. Submit them directly to avoid double encoding [^raw-types][^raw-response].
- `AsgiStreamChannel` bounds outstanding ASGI data. `WsgiMountCapture` collects WSGI output and `RsgiMountProtocol` handles RSGI response calls [^asgi-mount][^wsgi-mount][^rsgi-mount].
- `vertebra._testing.TestResponseSink` captures native submissions. `wait_for(count, timeout)` detaches while waiting and raises `TimeoutError` on expiry [^sink-capture].
<!-- truth: end -->

The native `Router` exposes the same route matcher used at ingress [^router-ffi].

## Module surface (`lib.rs`, `transport/mod.rs`)

- **Runtime flags & hot classes**: `__version__`, `FREE_THREADED`, `GIL_USED` (`False`), `Request`, `Headers`, `HeadersIterator`, `Response`, `RequestBatch`, and `RequestBatchIterator`. Non-subclassed `#[pyclass]` types declare `immutable_type` (`Py_TPFLAGS_IMMUTABLETYPE`) and gate `freelist = 128` behind `#[cfg_attr(not(Py_GIL_DISABLED), ...)]` to avoid free-threaded global mutex contention.
- **Protocol & stream drivers**: `AsgiScope`, `AsgiProtocol` (`body_bytes()`, `send_raw_response`, progressive `submit_stream_frame`), `EmptyAwaitable`, `ValueAwaitable`, `RequestTask`, `drive_asgi_batch`, `drive_native_batch`, `RsgiScope`, `RsgiHttpProtocol`, `RsgiTransport`, `drive_rsgi_batch`, `WsgiEnviron`, `WsgiInput`, `WsgiFileWrapper`, `WsgiStartResponse`, `run_wsgi_callable`, `drive_wsgi_batch` and `shutdown_wsgi_executor` (see [ASGI, RSGI & WSGI Runners](asgi-and-wsgi-runners.md)). RSGI reuses `EmptyAwaitable` and `ValueAwaitable` directly. `AsgiScope`, `WsgiEnviron`, and `RsgiHttpProtocol` implement cyclic GC `__traverse__` and `__clear__` hooks so Python object references stored in scope/environ dicts are collected without reference-cycle leaks.
- `init_transport(mode)` selects the embedded `BatchBridge` (`"inprocess"`) or inherited SHM ring descriptors (`"shm"` on Unix). Use `submit_batch_raw` for unary replies and `submit_stream_frame` for ordered chunks [^wire-submit][^wire-streams].
- **Async bridge, broker, GCP auth/identity, vectors & text**: [`lib.rs`](../../../../../crates/vertebra-py/src/lib.rs)[^src-vertebra-py-src-async-bridge-rs] exports `ReadyAwaitable`, `TaskAwaitable` (implementing the `asyncio` Future duck-type protocol directly in Rust and resuming `RequestTask` without allocating an `asyncio.Future`), and `TaskPanicError`; [`broker.rs`](../../../../../crates/vertebra-py/src/broker.rs)[^src-vertebra-py-src-broker-rs] exports `LeaseBroker` (including `wake_seq`, `partition_count`, `record_timeout`, `wait_for_wake_async`), `BrokerAttachServer`, `BrokerAttachClient`, `BrokerEngineRegistry`, `StatementCache`, `SharedCache` (`try_get_inline_with` borrows inline hits without yielding; arena hits and contended entries fall back to detached `get`), `stable_hash64`, and `pubsub_publish`; [`gcp_auth.rs`](../../../../../crates/vertebra-py/src/gcp_auth.rs)[^src-vertebra-py-src-gcp-auth-rs] & [`gcp_identity.rs`](../../../../../crates/vertebra-py/src/gcp_identity.rs)[^src-vertebra-py-src-gcp-identity-rs] export `SyncGcpTokenCache`, `AsyncGcpTokenCache`, `GcpTokenSnapshot`, `SyncGcpIdTokenCache`, `AsyncGcpIdTokenCache`, `GcpIdTokenSnapshot`, and `gcp_http2_post_{sync,async}`; [`db/mod.rs`](../../../../../crates/vertebra-py/src/db/mod.rs)[^src-py-arrow-cursor] & [`errors.rs`](../../../../../crates/vertebra-py/src/errors.rs)[^src-vertebra-py-src-errors-rs] export canonical `DatabaseError`/`GoogleCloudError` subclasses, dialers ([`db/dialers.rs`](../../../../../crates/vertebra-py/src/db/dialers.rs)), and `ArrowCursor` ([`db/cursor.rs`](../../../../../crates/vertebra-py/src/db/cursor.rs) with column-dispatched CPython `PyDateTime` hydration in [`db/arrow_py.rs`](../../../../../crates/vertebra-py/src/db/arrow_py.rs)[^src-py-arrow-py]); [`vector.rs`](../../../../../crates/vertebra-py/src/vector.rs)[^src-vertebra-py-src-vector-rs] & [`text.rs`](../../../../../crates/vertebra-py/src/text.rs)[^src-vertebra-py-src-text-rs] export `VectorView`/`VectorBatchView`/`VectorCache`/`StaticTextEmbedder`, `encode_gemini_embed_grpc_frame`, `encode_gemini_embed_contents_grpc_frame`, `encode_gemini_embed_grpc_response_frame`, `decode_gemini_embed_grpc_frame_to_batch`, and fail-loud `getrandom` UUID/NanoID primitives.

## Snapshot types & C-API zero-copy bridge (`request.rs`, `msgspec_bridge/`)

- [`RequestBatch`](../../../../../crates/vertebra-py/src/request.rs)[^src-vertebra-py-src-request-rs] and `Request` share `Arc<BatchSnapshot>` without copying payloads; `RequestBatch::has_reserved()` lets workers skip reserved-handler scans in O(1), and `Request.__getbuffer__` pins `slf.as_ptr()` in `PyBuffer_FillInfo` so `memoryview(req)` and `req.body_view` stay valid past `del req`.
- `Request.decode_with` and `WsgiInput.decode_with` pass a read-only view to the decoder. WSGI advances to EOF before calling Python. A retained slice keeps the original bytes alive, including for gRPC frame payloads. Vectorcall DTO hydration uses `SmallPyArgs` (stack-allocated up to 32 arguments, heap fallback above) and requires distinct string keywords and writable scratch space when using the offset flag.
- `Request` exposes headers through its snapshot view. The native module handles typed decoding, vectorcall DTO hydration and gRPC framing [^cache-dto].
- [`Headers`](../../../../../crates/vertebra-py/src/headers.rs)[^src-vertebra-py-src-headers-rs] and [`Response`](../../../../../crates/vertebra-py/src/response.rs)[^src-vertebra-py-src-response-rs] allocate via `PyBytes::new_with`, intern common header names via `pyo3::intern!`, and intern path parameter names in thread-local `PATH_PARAM_NAMES` to eliminate global lock contention on free-threaded Python.

## Startup compilation & batch execution (`worker/runner.py`, `dispatch/handlers.py`, `dispatch/batch.py`, `responses/coercion.py`, `mounts/spec.py`, `loops.py`)

- [`compile_handler_table`](../../../../../python/vertebra/server/dispatch/handlers.py)[^src-server-handler-spec-py] compiles routes into frozen `HandlerSpec` entries (pre-merging per-route `ExceptionDispatchContext`, with `sync_to_thread=False` default running inline and flushing via `submit_batch_raw`). [`_submit_coerced` / `_coerce_response`](../../../../../python/vertebra/server/responses/coercion.py)[^src-server-responses-py] accept `_RAW_BUFFER_TYPES` copy-free; returning `(status, headers, AsyncIterable | Iterable)` streams non-empty chunks progressively over `submit_stream_frame` / `max_stream_frame_payload` with per-loop stream-task tracking.
- `Worker._process_batch` delegates pure-sync (`all_sync_native`) and mixed sync/async (`native_only`) batches to `Worker._process_native_batch` in a single pass (flushing sync completions via `submit_batch_raw` and stepping `async def` handlers in C via `drive_native_batch`, zero `asyncio.Task` allocations on `PYGEN_RETURN`), and routes mixed mount or threaded batches through [`partition_batch` / `dispatch_batch`](../../../../../python/vertebra/server/dispatch/batch.py)[^src-server-dispatch-py].
- [`mounts/spec.py`](../../../../../python/vertebra/server/mounts/spec.py)[^src-server-mounts-py] validates and lazily resolves `module:attr` / `module:factory()` mount targets at worker startup and hosts `_AsgiMountRunner` and `_instantiate_mount_runners`; [`routing/compiled.py`](../../../../../python/vertebra/server/routing/compiled.py)[^src-server-fastpath-core-py] defines `CompiledRouteBase`, canonical `__vertebra_fastpath__` attachment helpers (`get_attached_fastpath` / `set_attached_fastpath`), `RouteDispatchProvider`, and `CompiledHandlerPlan`; [`attach_framework_fastpath`](../../../../../python/vertebra/server/routing/direct.py)[^src-server-fastpath-py] wraps mounted Litestar, FastAPI, Starlette, Flask, and Django apps resolved strictly in `O(1)` via `MOUNT_HANDLER_BASE | mount_idx`.
- [`loops.py`](../../../../../python/vertebra/server/loops.py)[^src-server-loops-py] resolves `LoopBackend` (`uvloop`, `winloop`, `rloop`, `zuvloop`, `asyncio`) via `create_event_loop`; single-loop workers register `_on_notify_readable` on `loop.add_reader(notify_fd, ...)` and delegate draining to `_drain_batches` with Dekker guards.

## Database & storage extension boundaries

- `vertebra._vertebra` owns canonical database exceptions and `ArrowCursor`; optional drivers import them at runtime, drain per-loop queues through `spawn_rust_db_task_with_attr`[^src-db-py-async], and adopt unregistered `ShmCapsule`[^src-core-shm-capsule][^src-py-arrow-cursor] mappings zero-copy.
- [`AsyncPostgresReplication`](../../../../../crates/vertebra-postgres/src/replication/mod.rs)[^src-vertebra-postgres-src-replication-mod-rs] uses `spawn_rust_db_task_with_attr_and_future` to re-check `handle.is_cancelled()` under the GIL before `delivery.publish()`, guarding pre-publish leases via `ReplicationInFlightGuard` / `ReplicationEventDelivery`[^src-db-py-async].
- `vertebra.storage._native` exports `TaskAwaitable`[^src-storage-native-completion], shares `GcpTokenCache`[^src-storage-core-gcp][^src-storage-python-facade], and coordinates synchronous PyArrow codec callbacks via `_CodecBridge`[^src-storage-codec-bridge]. See [ADR-004](../../decisions/adr-004-optional-driver-wheels-and-shm-ownership.md).

Provenance sources: [^src-vertebra-py-src-transport-rs].

[^src-vertebra-py-src-lib-rs]: `crates/vertebra-py/src/lib.rs` — Rust implementation module.
[^src-vertebra-py-src-transport-rs]: `crates/vertebra-py/src/transport/mod.rs` — Rust transport, `ShmResponseLock`, `submit_batch_flushed`, and stream FFI.
[^src-vertebra-py-src-request-rs]: `crates/vertebra-py/src/request.rs` — Zero-copy `RequestBatch` and `Request`.
[^src-vertebra-py-src-headers-rs]: `crates/vertebra-py/src/headers.rs` — `Headers` native wrapper.
[^src-vertebra-py-src-response-rs]: `crates/vertebra-py/src/response.rs` — `Response` native wrapper.
[^src-vertebra-py-src-msgspec-bridge-rs]: `crates/vertebra-py/src/msgspec_bridge/mod.rs` — C-API decode, vectorcall & LPM codecs.
[^src-vertebra-py-src-async-bridge-rs]: `crates/vertebra-py/src/lib.rs` — Core `ReadyAwaitable`, `TaskAwaitable`, and `TaskPanicError` bridge.
[^src-vertebra-py-src-broker-rs]: `crates/vertebra-py/src/broker.rs` — Native `LeaseBroker`, `StatementCache`, `SharedCache`, and `pubsub_publish` bindings.
[^src-vertebra-py-src-gcp-auth-rs]: `crates/vertebra-py/src/gcp_auth.rs` — Native GCP token cache & HTTP/2 post.
[^src-vertebra-py-src-gcp-identity-rs]: `crates/vertebra-py/src/gcp_identity.rs` — Native GCP OIDC ID token cache exports.
[^src-vertebra-py-src-errors-rs]: `crates/vertebra-py/src/errors.rs` — Canonical DB & Google Cloud exception classes.
[^src-vertebra-py-src-vector-rs]: `crates/vertebra-py/src/vector.rs` — Vector views, cache, Gemini gRPC frame codecs & embedder core.
[^src-vertebra-py-src-text-rs]: `crates/vertebra-py/src/text.rs` — Native text & fail-loud UUID/NanoID bindings.
[^src-vertebra-pyi]: `python/vertebra/_vertebra.pyi` - Core extension type stubs (internal test helpers live in `python/vertebra/_testing.pyi`).
[^src-bundler-pyi]: `python/vertebra/build/_native.pyi` — Bundler extension type stubs.
[^src-storage-pyi]: `python/vertebra/storage/_native.pyi` — Storage extension type stubs.
[^src-bigquery-pyi]: `python/vertebra/db/adapters/bigquery/_native.pyi` — BigQuery extension type stubs.
[^src-spanner-pyi]: `python/vertebra/db/adapters/spanner/_native.pyi` — Spanner extension type stubs.
[^src-postgres-pyi]: `python/vertebra/db/adapters/postgres/_native.pyi` — PostgreSQL extension type stubs.
[^src-vertebra-postgres-src-lib-rs]: `crates/vertebra-postgres/src/lib.rs` — PostgreSQL extension exports & `gil_used = false`.
[^src-vertebra-postgres-src-replication-mod-rs]: `crates/vertebra-postgres/src/replication/mod.rs` — `AsyncPostgresReplication` cancel-safe delivery bridge.
[^src-server-worker-py]: `python/vertebra/server/worker/runner.py` — Worker batch loop & lifespan runner.
[^src-server-dispatch-py]: `python/vertebra/server/dispatch/batch.py` — `BatchDispatchPlan`, `partition_batch`, and `dispatch_batch`.
[^src-server-handler-spec-py]: `python/vertebra/server/dispatch/handlers.py` — `HandlerSpec` and `compile_handler_table` compilation.
[^src-server-responses-py]: `python/vertebra/server/responses/coercion.py` — Response coercion and progressive stream submission.
[^src-server-mounts-py]: `python/vertebra/server/mounts/spec.py` — Lazy import-string mount resolution.
[^src-server-loops-py]: `python/vertebra/server/loops.py` — Unified event loop backend resolution.
[^src-server-fastpath-py]: `python/vertebra/server/routing/direct.py` — Framework DirectRouteDispatcher attachment.
[^src-server-fastpath-core-py]: `python/vertebra/server/routing/compiled.py` — `CompiledRouteBase`, `__vertebra_fastpath__` helpers, `CompiledHandlerPlan`.
[^src-utils-zero-copy-py]: `python/vertebra/utils/serializers/_zero_copy.py` — Direct `vertebra._vertebra` vectorcall/LPM bindings.
[^src-db-py-async]: `crates/vertebra-db/src/py_async.rs` — Per-extension completion queues & SHM capsule construction.
[^src-core-shm-capsule]: `crates/vertebra-core/src/shm.rs` — C ABI capsule & shared-memory mapping ownership.
[^src-py-arrow-cursor]: `crates/vertebra-py/src/db/mod.rs` — `ArrowCursor` capsule adoption, dialers, and native DB exports.
[^src-storage-native-completion]: `crates/vertebra-storage/src/lib.rs::spawn_rust_task` — Native storage completion & cancellation.
[^src-storage-core-gcp]: `crates/vertebra-core/src/gcp_auth/cache.rs::GcpTokenCache` — Canonical GCP token authority.
[^src-storage-python-facade]: `python/vertebra/storage/_sync.py` — Storage facade & shared cache handles.
[^src-py-arrow-py]: `crates/vertebra-py/src/db/arrow_py.rs` — Column-dispatched CPython `PyDateTime` Arrow hydration.
[^src-server-dispatch-exceptions]: `python/vertebra/server/dispatch/exceptions.py::mark_observation_before_send` — Observation-only `before_send` hook tagging.
[^src-storage-codec-bridge]: `python/vertebra/storage/arrow.py::_CodecBridge` — Caller-loop I/O & worker codec ownership.
[^wire-submit]: `crates/vertebra-py/src/transport/submit.rs::submit_batch_raw` — Batch response handoff.
[^wire-streams]: `crates/vertebra-py/src/transport/stream.rs::submit_stream_frame` — Stream delivery.
[^router-ffi]: `crates/vertebra-py/src/router.rs::PyRouter` — Python binding to the native router.
[^native-call]: `crates/vertebra-py/src/asgi/batch.rs::drive_native_batch` — Initial coroutine step.
[^raw-types]: `python/vertebra/server/responses/media.py::DIRECT_SUBMIT_TYPES` — Directly submitted response classes.
[^raw-response]: `crates/vertebra-py/src/response.rs::RawJsonResponse` — Immutable JSON and MessagePack response buffers.
[^asgi-mount]: `crates/vertebra-py/src/asgi/channel.rs::AsgiStreamChannel` — Bounded ASGI stream handoff.
[^wsgi-mount]: `crates/vertebra-py/src/wsgi/runner/mount.rs::WsgiMountCapture` — WSGI capture and iterator cleanup.
[^rsgi-mount]: `crates/vertebra-py/src/rsgi/mount.rs::RsgiMountProtocol` — RSGI mount response adapter.
[^sink-capture]: `crates/vertebra-py/src/transport/capture.rs::TestResponseSink` — Native test sink.
[^cache-dto]: `crates/vertebra-py/src/msgspec_bridge/dispatch.rs::ColumnPermutationPlan` — Decoder lookup and DTO projection.
