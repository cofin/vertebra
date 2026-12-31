---
type: Gotcha
title: "PyO3 FFI, Embedded Globals & Python Runtime Gotchas"
description: "Runtime pitfalls in embedded PyO3 module initialization, free-threaded 3.14t/3.15t freelists vs cyclic GC (PyGC_Head), writable PyBuffer copies, ArrowCursor GIL detachment, worker-scoped executor teardown, coroutine stepping, _vertebra/__init__.pyi and _testing.pyi stubs, and cross-extension Arrow capsules."
status: stable
tags:
  - gotchas
  - pyo3
  - asgi
  - python
  - free-threaded
  - litestar
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:executor
    at: "2026-12-20T20:55:00Z"
    commit: "712f80c60"
  - by: agent:flow-learn
    at: "2026-12-19T23:45:00Z"
    commit: "1a00d9f8"
  - by: agent:flow-archive
    at: "2026-12-13T16:44:29Z"
    commit: 4e918cc9
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-executor
    at: "2026-12-06T11:40:00Z"
    commit: 07a8a2fc
  - by: agent:flow-executor
    at: "2026-12-06T06:15:00Z"
    commit: c111e2ea
  - by: agent:codex
    at: '2026-11-29T02:53:38.051053+00:00'
    commit: 4a66a64f
  - by: agent:codex
    at: "2026-11-28T04:11:05Z"
    commit: 1b934b31942f637a62633a0b768ea2e1613b488b
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-17T04:20:00Z"
    commit: 5a833832
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:codex
    at: "2026-11-05T06:09:26Z"
    commit: 80ff8a65e43a2bcef9e48a7763e89a7352118232
sources:
  - id: extension-builds
    resource: repo:Makefile
    title: Companion extension inventory, build commands and wheel checks
  - id: cache-dto
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge/dispatch.rs::ColumnPermutationPlan
    title: Decoder lookup and DTO projection
  - id: raw-types
    resource: repo:src/py/vertebra/server/responses/media.py::DIRECT_SUBMIT_TYPES
    title: Directly submitted response classes
  - id: raw-response
    resource: repo:src/rs/vertebra-py/src/response.rs::RawJsonResponse
    title: Immutable JSON and MessagePack response buffers
  - id: wire-submit
    resource: repo:src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw
    title: Batch response handoff
  - id: src-vertebra-http-src-main-rs
    resource: repo:src/rs/vertebra-http/src/main.rs
    title: "Embedded interpreter init and inittab registration"
  - id: src-vertebra-py-src-lib-rs
    resource: repo:src/rs/vertebra-py/src/lib.rs
    title: "Core PyO3 extension module exports and gil_used = false"
  - id: src-vertebra-py-src-request-rs
    resource: repo:src/rs/vertebra-py/src/request.rs
    title: "Zero-copy Request buffer protocol and PyBuffer_FillInfo refcounting"
  - id: src-vertebra-py-src-transport-rs
    resource: repo:src/rs/vertebra-py/src/transport/mod.rs
    title: "Writable and non-contiguous PyBuffer copying before py.detach and ShmResponseLock"
  - id: src-vertebra-py-src-asgi-rs
    resource: repo:src/rs/vertebra-py/src/asgi/request_task.rs
    title: "RequestTask cyclic GC slots and RequestTaskScope without freelist"
  - id: src-vertebra-py-src-msgspec-bridge-rs
    resource: repo:src/rs/vertebra-py/src/msgspec_bridge/mod.rs
    title: "Weakref-keyed decoder caches and CachedCallableBox GC traversal"
  - id: src-vertebra-py-src-rsgi-http-rs
    resource: repo:src/rs/vertebra-py/src/rsgi/http.rs
    title: "Frozen RsgiReadyAwaitable singleton and PyIter_Send stepping"
  - id: src-vertebra-py-src-wsgi-runner-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/runner.rs
    title: "PEP 3333 WsgiStartResponse called vs headers_sent state machine"
  - id: src-vertebra-py-src-wsgi-pool-rs
    resource: repo:src/rs/vertebra-py/src/wsgi/pool.rs
    title: "WsgiExecutor GilSafePyObject drop safety and GIL-detached shutdown"
  - id: src-server-gil-audit-py
    resource: repo:src/py/vertebra/server/gil_audit.py
    title: "Free-threaded extension GIL audit enforcement"
  - id: src-server-asgi-runner-py
    resource: repo:src/py/vertebra/server/protocols/asgi/runner.py
    title: "Task-free ASGI batch stepping and task promotion"
  - id: src-server-responses-py
    resource: repo:src/py/vertebra/server/responses/coercion.py
    title: "Worker-scoped ThreadPoolExecutor lifecycle and shutdown"
  - id: src-server-worker-py
    resource: repo:src/py/vertebra/server/worker/runner.py
    title: "Single-root ASGI, RSGI, and WSGI batch routing and executor teardown in Worker"
  - id: src-vertebra-pyi
    resource: repo:src/py/vertebra/_vertebra/__init__.pyi
    title: "Native _vertebra type stub rules for Buffer and non-instantiable classes"
  - id: src-supervisor-supervisor-py
    resource: repo:src/py/vertebra/supervisor/_supervisor.py
    title: "Server binary mtime resolution across target directories"
  - id: src-extensions-litestar-plugin-py
    resource: repo:src/py/vertebra/extensions/litestar/plugin.py
    title: "Guarded Litestar compression offload activation"
  - id: src-extensions-litestar-fastpath-py
    resource: repo:src/py/vertebra/extensions/litestar/fastpath.py
    title: "Litestar DirectRouteDispatcher compression and CORS disqualifiers"
  - id: src-extensions-litestar-handlers-py
    resource: repo:src/py/vertebra/extensions/litestar/_handlers.py
    title: "Litestar v2/v3 ownership_layers handler introspection"
  - id: src-extensions-litestar-offload-py
    resource: repo:src/py/vertebra/extensions/litestar/offload.py
    title: "Litestar v2/v3 resolve_opts and zstd_compress_level offload extraction"
  - id: src-utils-text-py
    resource: repo:src/py/vertebra/utils/text.py
    title: "Direct native text primitive imports from vertebra._vertebra"
  - id: src-utils-init-py
    resource: repo:src/py/vertebra/utils/__init__.py
    title: "Thin vertebra.utils package contract"
  - id: src-embeddings-google-py
    resource: repo:src/py/vertebra/embeddings/_google.py
    title: "Direct GCP token cache and HTTP/2 imports from vertebra._vertebra"
  - id: src-tools-docs-generate-cli-docs-py
    resource: repo:tools/docs/generate_cli_docs.py
    title: "Doc-only native module stubbing in _make_stub_getattr"
  - id: src-pyproject-toml
    resource: repo:pyproject.toml
    title: "Root maturin, coverage, and optional dependency configuration"
  - id: src-provider-bridge
    resource: repo:src/py/vertebra/agent/tools/__init__.py
    title: "Owned tool invocation snapshots and recursive type-sensitive approval"
  - id: src-stack-implementation
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/base.py
    title: "Prepared SQLSpec result metadata and native bind placeholders"
  - id: src-channel-implementation
    resource: repo:src/py/vertebra/server/channels.py
    title: "Non-null shared-feed identity and independent output channels"
  - id: src-core-py-async
    resource: repo:src/rs/vertebra-core/src/py_async/mod.rs
    title: "Shared PyO3 Tokio completion bridge with per-extension drainer_attr"
  - id: src-db-arrow-shm
    resource: repo:src/rs/vertebra-db/src/arrow_shm.rs
    title: "Unregistered Arrow SHM writers for cross-extension transfer"
  - id: src-db-py-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs
    title: "Per-extension completion drainers and capsule destructors"
  - id: src-core-shm-capsule
    resource: repo:src/rs/vertebra-core/src/shm.rs
    title: "Named vertebra.ShmCapsule ABI and unlink vs mapping lifetime"
  - id: src-py-arrow-cursor
    resource: repo:src/rs/vertebra-py/src/db/cursor.rs
    title: "Single-consumer ArrowCursor capsule adoption, release, and SHM read GIL detachment"
  - id: src-vertebra-postgres-src-lib-rs
    resource: repo:src/rs/vertebra-postgres/src/lib.rs
    title: "Native PostgreSQL PyO3 extension exports and gil_used = false"
  - id: src-vertebra-postgres-src-replication-mod-rs
    resource: repo:src/rs/vertebra-postgres/src/replication/mod.rs
    title: "Replication future cancellation and RAII delivery drop ordering"
  - id: src-vertebra-postgres-src-replication-supervisor-rs
    resource: repo:src/rs/vertebra-postgres/src/replication/supervisor.rs
    title: "PostgreSQL replication supervisor and ReplicationEventDelivery leases"
  - id: src-vertebra-postgres-src-async-client-rs
    resource: repo:src/rs/vertebra-postgres/src/async_client.rs
    title: "PostgreSQL async listener PendingDeliveryGuard cancellation bridge"
  - id: src-storage-it-engine
    resource: repo:src/rs/vertebra-storage/tests/it/engine.rs::test_pyo3_sync_and_async_streaming_multipart_conditional_pagination_and_rename
    title: "Synthetic parent module registration for pure-Rust PyO3 integration tests without _vertebra"
  - id: src-check-package-metadata
    resource: repo:tools/scripts/check_package_metadata.py::find_metadata_problems
    title: "Manifest field and maturin>=1.12,<2 checks across all 18 manifests"
  - id: src-import-map
    resource: repo:src/py/vertebra/build/import_map.py::ImportMapGenerator.sync_wheel_client
    title: "Wheel client package.json sideEffects: false for Bun worker tree-shaking"
---

# PyO3 FFI, Embedded Globals & Python Runtime Gotchas

<!-- truth: start -->
- All 17 PyO3 extensions declare `#[pymodule(gil_used = false)]` (16 companions export `#[pymodule(name = "_native", gil_used = false)]` into owning subpackages while retaining unique Cargo `[lib] name = "_<pkg>"`). Test the exact binary that imports the extension, since embedded Python shares the executable’s statically linked globals.
- Pure-Rust PyO3 integration tests (`cargo nextest` in CI) run without a built `vertebra._vertebra` binary: synthesize `PyModule::new(py, "vertebra.<subpkg>")` in `sys.modules` instead of `py.import("vertebra.<subpkg>")` whenever `<subpkg>/__init__.py` imports `vertebra._vertebra` [^src-storage-it-engine].
- Pass borrowed `slf.as_ptr()` (never `into_ptr()`) to `PyBuffer_FillInfo`, copy writable (`!readonly()`) or non-contiguous `PyBuffer<u8>` views via `to_vec(py)` before `py.detach`, run `ArrowCursor::read_ipc_from_shm` inside `py.detach`, serialize multi-thread SHM response writes via `ShmResponseLock`, wrap background-thread `Py<PyAny>` handles in `GilSafePyObject`, shut down the worker-scoped `ThreadPoolExecutor` and Rust `WsgiExecutor` (detaching the GIL across joins) on worker exit, keep `_vertebra/__init__.pyi` and `_vertebra/_testing.pyi` constructors/`Buffer` types synchronized (`stubtest` + `pyright`), run `maturin develop` for `vertebra-py` from repository root without `-m`, and keep `tools/docs/generate_cli_docs.py` `fallback_none_attrs` synchronized with `--only-group doc` builds.
- Transfer cross-extension Arrow buffers through unregistered `ShmRegion` writers, `vertebra.ShmCapsule` single-claim adoption, and per-extension `vertebra-core::py_async` drainer attributes; gate ordered stream commits with `spawn_rust_db_task_with_attr_and_future` (`ReplicationInFlightGuard` / `ReplicationEventDelivery`) and listener delivery with `spawn_rust_db_task_with_attr_and_cancel` (`PendingDeliveryGuard`) so cancelled futures retire without advancing stream state.
- `msgspec_bridge/` probes a 128-slot thread-local L1 and a shared L2 with 16 `RwLock` shards. Non-weak-referenceable targets use a bounded 256-entry LRU [^cache-dto].
- `DIRECT_SUBMIT_TYPES` includes `RawJsonResponse` and `RawMsgPackResponse`. These immutable buffers already carry the encoded payload and media type. Submit them directly to avoid double encoding [^raw-types][^raw-response].
<!-- truth: end -->

## 1. Embedded Split-Globals & Free-Threaded `3.14t`/`3.15t` Discipline

- **Dual `.so` Split-Globals in `Topology::Embedded`**: `vertebra-server` statically links `vertebra-py` (`_vertebra`), whereas `.venv` holds a separate `_vertebra.cpython-*.so` with its own uninitialized `static BRIDGE: OnceLock<BatchBridge>`. [`main.rs`](../../../../src/rs/vertebra-http/src/main.rs)[^src-vertebra-http-src-main-rs] must call `pyo3::append_to_inittab!(pymodule_init)` before the first `Python::attach` and alias `sys.modules["vertebra._vertebra"] = sys.modules["_vertebra"]` before importing Vertebra Python modules.
- **Cyclic GC vs. Freelists & 23 `frozen` `#[pyclass]` Invariants**: Disable PyO3 `freelist = 128` under `Py_GIL_DISABLED` to avoid free-threaded global mutex contention. `AsgiScope`, `AsgiProtocol`, `WsgiEnviron`, and `RsgiHttpProtocol` implement `__traverse__` and `__clear__`, keep `freelist = 128` gated on `not(Py_GIL_DISABLED)`, and call `ensure_gc_tracked` so recycled instances stay tracked by CPython cyclic GC. `RequestTask` implements `__traverse__` and `__clear__`, while `CachedCallableBox` implements `__traverse__` only. Neither uses `freelist` [^src-vertebra-py-src-asgi-rs][^src-vertebra-py-src-rsgi-http-rs][^src-vertebra-py-src-msgspec-bridge-rs]. All 23 thread-shared read-only or interior-synchronized `#[pyclass]` structs across the extensions declare `frozen` so concurrent `3.14t`/`3.15t` callers never trigger `PyBorrowMutError`.
- **`RsgiReadyAwaitable` Must Be `frozen`**: In [`rsgi/http.rs`](../../../../src/rs/vertebra-py/src/rsgi/http.rs)[^src-vertebra-py-src-rsgi-http-rs], `_RsgiReadyAwaitable` is shared across concurrent coroutines on `3.14t`/`3.15t`; `__await__` and `__next__` must take `&self` (`frozen`) to avoid `PyBorrowMutError`.
- **Free-Threaded Buffer Copy Lock Scope**: Under `Py_GIL_DISABLED`, `with_buffer_read_lock` in [`response.rs`](../../../../src/rs/vertebra-py/src/response.rs) acquires a per-object critical section for `bytearray`, `array.array`, and `memoryview` objects whose `.obj` resolves to either type. Plain `bytes` and `memoryview(bytes)` skip the lock and avoid importing `array`. Custom Python PEP 688 `__buffer__` wrappers fall outside that lock guarantee because CPython sets `memoryview(wrapper).obj` to an internal `_buffer_wrapper` instance rather than the underlying `bytearray` or `array.array`.
- **Shared Lifespan Startup Thread on Background Loops**: Whenever `EventLoopPool` runs a background loop shard (`loop.is_running()` is `True`, such as on free-threaded multi-shard workers, `VERTEBRA_LOOP_SHARDS > 1`, or `inline_single_loop=False`), `_run_on_loop` in [`lifespan.py`](../../../../src/py/vertebra/server/worker/lifespan.py) dispatches `app.startup()` via `asyncio.run_coroutine_threadsafe`, so `on_startup` hooks execute on a shard thread rather than the worker thread entering `_enter_vertebra_lifespan`.
- **xdist Controller Warning Imports on `3.15t`**: `pytest-xdist` unserializes worker warnings inside `execnet` gateway receiver threads by calling `importlib.import_module` on the warning class module. Emitting `LitestarDeprecationWarning` imports `litestar.exceptions` (and transitively `sqlalchemy` and `greenlet._greenlet`) on a background thread in the GIL-disabled controller, where `greenlet` 3.5.6 can segfault in `ThreadState_DestroyNoGIL::PendingCallback_DestroyQueue` during `teardown_nodes`. Annotate Litestar test handler `data` parameters with `JSONBody[...]` and avoid uncaptured third-party warnings that import `greenlet`.
- **`asyncio.eager_task_factory` Under `uvloop` on Python 3.13**: `src/py/tests/conftest.py` runs `async def` tests on `create_runner()`, which selects `uvloop` when installed and attaches `_eager_task_factory` from [`_loops.py`](../../../../src/py/vertebra/utils/concurrency/_loops.py). On Python 3.13, `uvloop` 0.23+ passes `eager_start=` to the configured task factory, which stdlib `asyncio.eager_task_factory` rejects with `TypeError`. Tests that install `asyncio.eager_task_factory` directly must be synchronous `def` tests calling `asyncio.run(...)` on a stdlib loop.

## 2. Coroutine Stepping, PEP 3333 State, Buffer Refcounts, Executor Lifecycle & Stubs

- **Native `RequestTask` on `drive_asgi_batch`, `drive_native_batch`, and `drive_rsgi_batch`**: Each batch driver opens a `RequestTaskScope` ([`asgi/request_task.rs`](../../../../src/rs/vertebra-py/src/asgi/request_task.rs)[^src-vertebra-py-src-asgi-rs]) so every async request executes inside an active `RequestTask` (`asyncio.current_task()` is non-`None`) from its first step (`PyIter_Send`), recycling the task object on GIL builds only when unreferenced after inline completion. [`Worker._process_batch`](../../../../src/py/vertebra/server/worker/runner.py)[^src-server-worker-py] routes single-root `"/"` ASGI, RSGI, and WSGI mounts directly through `drive_asgi_batch`, `drive_rsgi_batch`, and `drive_wsgi_batch(single_root_wsgi.app, batch, root_path="")` rather than `partition_batch`.
- **Worker-Scoped `ThreadPoolExecutor` & Rust `WsgiExecutor` Lifecycle**: Never allocate a fresh `ThreadPoolExecutor` per batch; [`responses/coercion.py`](../../../../src/py/vertebra/server/responses/coercion.py)[^src-server-responses-py] caches one lazily initialized worker-scoped pool (`get_worker_executor(min_workers=32)`, `"vertebra-worker"` threads) under `_EXECUTOR_LOCK`. On worker exit, [`Worker.run()`](../../../../src/py/vertebra/server/worker/runner.py)[^src-server-worker-py] shuts down any per-worker sync `executor`, calls `shutdown_worker_executor(wait=True)`, and calls `shutdown_wsgi_executor()` before `loop_pool.stop()`. In [`wsgi/pool.rs`](../../../../src/rs/vertebra-py/src/wsgi/pool.rs)[^src-vertebra-py-src-wsgi-pool-rs], `shutdown_wsgi_executor()` detaches the GIL (`py.detach(|| exec.shutdown())`) before joining watchdog/worker threads to avoid GIL deadlock, `GilSafePyObject` ensures background threads never decref `Py<PyAny>` without `Python::attach`, and `ShmResponseLock` in [`transport/mod.rs`](../../../../src/rs/vertebra-py/src/transport/mod.rs)[^src-vertebra-py-src-transport-rs] serializes concurrent SHM response ring writes (detaching the GIL on lock contention).
- **PEP 3333 `WsgiStartResponse` `called` vs `headers_sent`**: [`WsgiStartResponse`](../../../../src/rs/vertebra-py/src/wsgi/runner.rs)[^src-vertebra-py-src-wsgi-runner-rs] tracks `called` and `headers_sent` separately (setting `headers_sent = true` only on non-empty `write()` or body yield) so error middleware can replace headers before body output and re-raise `exc_info[1]` once `headers_sent` is `true`.
- Pass a borrowed `slf.as_ptr()` to `PyBuffer_FillInfo`. It increments the exporter reference itself. Copy mutable and strided inputs before releasing the GIL [^wire-submit].
- **Non-Instantiable `.pyi` Constructors & `Buffer` Typing**: Classes with no native Python constructor (`Request`, `Headers`, `HeadersIterator`, `RequestBatch`, `RequestBatchIterator`, `AsgiScopeIterator`, `WsgiEnviron`, `WsgiEnvironIterator`, `WsgiStartResponse`, `RsgiTransport`) must omit `__new__` in [`_vertebra/__init__.pyi`](../../../../src/py/vertebra/_vertebra/__init__.pyi)[^src-vertebra-pyi] (and internal test helpers in `_vertebra/_testing.pyi`), and buffer-protocol parameters (such as `RsgiHttpProtocol.response_bytes`) must be typed as `collections.abc.Buffer` without `Any` leakage so `mypy.stubtest vertebra._vertebra vertebra._vertebra._testing` and `pyright` pass.
- Build `vertebra-http` with `PYO3_PYTHON="$(CURDIR)/.venv/bin/python"`. `prepare_embedded_python_env` and `ensure_embedded_python_path` anchor `.venv` resolution [^src-vertebra-http-src-main-rs].
- Run `uv run --no-sync maturin develop --uv` at the repository root for `vertebra-py` so maturin uses the root `pyproject.toml` [^src-pyproject-toml]. For any of the 16 companions in `EXTENSIONS`, `make dev-ext EXT=<name>` supplies `-m src/rs/vertebra-<name>/Cargo.toml` and the required feature flags [^extension-builds].
- `find_server_binary()` checks `VERTEBRA_SERVER_BINARY`, `CARGO_TARGET_DIR`, packaged `vertebra/bin` and workspace targets. It prefers release builds and picks the newest workspace binary within a profile [^src-supervisor-supervisor-py]. Benchmark dependencies live in `[dependency-groups].bench` (`duckdb`, `granian`, `uvicorn[standard]`, and `test-loops`) and `postgres-bench` / `bench-*` [^src-pyproject-toml].
- **Relocated `_native` Modules, Maturin `exclude` Precedence & PEP 639**: Companion crates export `#[pymodule(name = "_native", gil_used = false)]` under `vertebra.build._native`, `vertebra.storage._native`, or `vertebra.db.adapters.<engine>._native` while keeping unique Cargo `[lib] name = "_<pkg>"` so shared `CARGO_TARGET_DIR` never collides on `lib_native.{dylib,so}`. Companion manifests set `python-packages = []` with separate `**/*.so`, `**/*.pyd`, and `**/*.dylib` excludes (and the 14 database companions add a globset brace exclude for sibling adapter directories); never put `**/*.pyi` in `exclude`, because maturin `exclude` overrides `include` and strips the crate's own `_native.pyi`. Because no root `LICENSE` file exists, manifests declare PEP 639 `license = "MIT"` without `license-files` and omit deprecated `"License :: OSI Approved :: MIT License"` classifiers as required by the manifest checker [^src-check-package-metadata].
- **Pure-Rust PyO3 Integration Tests Without `_vertebra`**: CI `test-rust` (`cargo nextest`) executes Rust integration tests without compiling `vertebra._vertebra`. Never call `py.import("vertebra.storage")` (or any subpackage whose `__init__.py` imports `vertebra._vertebra`) when registering a companion `_native` module in Rust tests; create `PyModule::new(py, "vertebra.storage")`, bind `_native` onto it, bind `storage` onto the lazy `vertebra` package, and insert both into `sys.modules` [^src-storage-it-engine].
- **Bun Worker Bundle Tree-Shaking**: [`ImportMapGenerator.sync_wheel_client`](../../../../src/py/vertebra/build/import_map.py)[^src-import-map] writes `"sideEffects": False` into the generated `@vertebra/client/package.json`; omitting it causes Bun to retain unused `/__vertebra/hmr` chunks in dedicated Web Worker static exports.

Each registered route freezes its own route-local `DIRegistry` (`self._di_registry.merge(effective_route.dependencies).freeze()`), checks divergence against the app and sibling registries on shared `"app"` scope providers (`check_divergence(..., shared_scopes=("app",))`), and shares the single root `"app"` `DIContext` (`__vertebra_app_di_context__`, closed in `app.shutdown()`). Route-local providers never mutate `app.di_registry` or leak into sibling routes, while missing required `Dependency`/`TypeDependency` providers fail fast with `MissingProviderError` at compile time unless a parameter default is provided. [Regression coverage](../../../../src/py/tests/unit/server/test_dispatch.py).

## 3. Litestar v2/v3 Offload, Batched Audit Logs & Driver Teardown

- **Litestar v2/v3 Fast-Path & Offload Disqualifiers**: Litestar v2 `resolve_opts()` mutates in place and returns `None` ([`offload.py`](../../../../src/py/vertebra/extensions/litestar/offload.py)[^src-extensions-litestar-offload-py]), storing `after_request`, `type_decoders`, and `response_class` on `ownership_layers` inspected in [`_handlers.py`](../../../../src/py/vertebra/extensions/litestar/_handlers.py)[^src-extensions-litestar-handlers-py]. Litestar v3 renames `zstd_level` to `zstd_compress_level` ([`offload.py`](../../../../src/py/vertebra/extensions/litestar/offload.py)[^src-extensions-litestar-offload-py]), and [`VertebraPlugin.on_app_init`](../../../../src/py/vertebra/extensions/litestar/plugin.py)[^src-extensions-litestar-plugin-py] must clear `app_config.compression_config = None` only when `VERTEBRA_SERVER_ACTIVE=1` or `VERTEBRA_RUST_OFFLOAD=1` for Rust-supported codecs (`zstd`, `gzip`, `brotli`), disqualifying [`DirectRouteDispatcher`](../../../../src/py/vertebra/extensions/litestar/fastpath.py)[^src-extensions-litestar-fastpath-py] when Python `CompressionConfig` or `CORSConfig` remains active.
- **`AsyncLogCore` Batched JSONL Chunks, TNS Validation & Socket Teardown**: Native `AsyncLogCore` drains multi-record `\n`-delimited `bytes` chunks whereas Python `BoundedLogQueue` yields one record per item; split drained chunks with `chunk.splitlines()` in tests. Validate `OracleConnectDescriptor.to_tns_descriptor()` fields against `^[A-Za-z0-9._-]+$`, and pair async driver `writer.close()` calls with bounded `asyncio.wait_for(writer.wait_closed(), timeout=...)`.

## 4. `make docs` Stubs, Direct `_vertebra` Primitives, Thin `utils` & CI Guards

- **Direct `vertebra._vertebra` Primitives vs `--only-group doc` Stubs**: `src/py/vertebra/utils/{text,humanize}.py` ([`text.py`](../../../../src/py/vertebra/utils/text.py)[^src-utils-text-py]) import native primitives (`camelize`, `snake_case`, `slugify`, `validate_identifier`, `humanize`) directly from `vertebra._vertebra` alongside native ID helpers (`uuid4_u128`, `uuid7_u128`) with zero pure-Python `_py_*` fallbacks, and [`embeddings/_google.py`](../../../../src/py/vertebra/embeddings/_google.py)[^src-embeddings-google-py] imports `SyncGcpTokenCache`, `AsyncGcpTokenCache`, and `gcp_http2_post_async` directly from `vertebra._vertebra`. For CI's `uv sync --no-install-project --only-group doc` (`make docs`), `ensure_native_stub_module` in [`generate_cli_docs.py`](../../../../tools/docs/generate_cli_docs.py)[^src-tools-docs-generate-cli-docs-py] stubs `vertebra._vertebra` and `vertebra.build._native` while `_make_stub_getattr` sets `fallback_none_attrs` strictly to `{"AsyncObjectStore", "SchemaDigestCache", "SyncObjectStore", "field_id", "handler_id", "state_id"}` (returning `_StubNativeBase` subclasses for other attributes); `vertebra.storage._native` is left unstubbed so `vertebra.storage` uses its Python fallbacks, and optional web frameworks resolve via `import_optional(...)`.
- **Thin `vertebra.utils`, Coverage Omit, TS Fallback, `msgspec.Struct` & `GuardProtocol`**: [`utils/__init__.py`](../../../../src/py/vertebra/utils/__init__.py)[^src-utils-init-py] must contain only its module docstring with zero attributes (`test_utils_package_is_thin`). Keep `[tool.coverage.report]` omitting `server/_js/**` and `tests/**` in [`pyproject.toml`](../../../../pyproject.toml) (and pass `-i` on `coverage xml`/`html` for Litestar's synthetic `dto_transfer_function_*` frames). Fall back from `.gitignore`d `server/_js/bundle/` to `src/ts/vertebra-client/{dist,src}/` when `make py-test` runs without `make ts-build`. Document `msgspec.Struct` fields with per-field docstrings (never class `Attributes:` blocks), and check `getattr(guard, "check", None)` before `guard(ctx)` on `GuardProtocol` subclasses.

## 5. SQLSpec Binds, Owned Tool Snapshots & Channel Feed Identity

- **Owned Tool Snapshots & Type-Sensitive Bind Approval**: [`build_tools`](../../../../src/py/vertebra/agent/tools/__init__.py)[^src-provider-bridge] materializes defaults, deep-copies bound arguments into independent invocation and ticket snapshots, maps `ToolPolicyError` only at the agent bridge, and compares converted scalar types as well as values recursively (`True == 1 == 1.0` maps to distinct `BOOL`/`INT64`/`FLOAT64` binds).
- **Early Tenant Rejection, Prepared SQLSpec Results & Converter Evidence**: BigQuery and Spanner config/driver constructors reject non-null tenant enforcement at construction before base/broker setup. [`sqlspec/driver/base.py`](../../../../src/py/vertebra/extensions/sqlspec/driver/base.py)[^src-stack-implementation] uses the prepared statement's `returns_rows()`, `SQLResult`/`StackResult` factories, wrapper-owned placeholder styles, and `is_many=True` batch preparation rather than leading-keyword heuristics; treat `pytest.importorskip` converter skips as distinct from converter-enabled runs.
- **Non-Null Shared-Feed Identity**: [`channels.py`](../../../../src/py/vertebra/server/channels.py)[^src-channel-implementation] suppresses duplicate local delivery only for non-null shared feed object identity (`None is None` never suppresses delivery).

## Cross-extension Arrow capsules and release

- **Unregistered SHM Writers, `ArrowCursor` GIL Detachment & Single Ownership Claim**: Optional extensions have private static maps and must materialize capsule buffers via `write_shm_arrow_region_unregistered` or `ShmArrowStreamWriter::finish_unregistered` ([`arrow_shm.rs`](../../../../src/rs/vertebra-db/src/arrow_shm.rs)[^src-db-arrow-shm]). `ArrowCursor._from_shm_capsule` ([`db/cursor.rs`](../../../../src/rs/vertebra-py/src/db/cursor.rs)[^src-py-arrow-cursor]) validates the `vertebra.ShmCapsule` name, pointer, and length before atomically claiming `ctx` once (`ValueError` on second claim), leaving unconsumed cleanup in the producer's destructor ([`py_async.rs`](../../../../src/rs/vertebra-db/src/py_async.rs)[^src-db-py-async]). When reading IPC payloads directly by name, `ArrowCursor::read_ipc_from_shm` (and `ArrowCursor::read_bytes` fallback) calls `read_shm_arrow_frame` inside `py.detach(|| ...)` so `shm_open`, `mmap`, and payload copies never hold the GIL.
- **Unlink vs Unmap & Distinct Completion Drainers**: `release()` and `close()` unlink the Unix SHM name while retained cursor views keep the mapping readable until the producer's `drop_fn` runs ([`shm.rs`](../../../../src/rs/vertebra-core/src/shm.rs)[^src-core-shm-capsule]). All extensions share the canonical completion bridge in [`vertebra-core/src/py_async/mod.rs`](../../../../src/rs/vertebra-core/src/py_async/mod.rs)[^src-core-py-async] (`spawn_rust_task_with_attr`), used via `vertebra-db::py_async` or directly in `vertebra-py`, and each separately linked `.so` must pass a unique drainer attribute name (`_vertebra_core_completion_drainer`, `_vertebra_storage_drainer`, `_vertebra_postgres_completion_drainer`, etc.; see [architecture](../architecture/worker/pyo3-ffi-and-batch-dispatch.md#database--storage-extension-boundaries) and [ADR-004](../decisions/adr-004-optional-driver-wheels-and-shm-ownership.md)). `LoopCloseHook` attaches on both Unix `add_reader` loops and fallback loops without `add_reader` (including Windows `ProactorEventLoop`), removing the drainer attribute and discarding queued `CompletedTask` items on close or failed `call_soon_threadsafe` so cancelled futures cannot keep a closed loop alive. Loops that reject `setattr("close", ...)` fall back to `weakref.finalize`, so a `CompletedTask` already queued before `loop.close()` (where `call_soon_threadsafe` succeeded before close dropped pending callbacks) can retain that loop until interpreter exit because `CompletionDrainer` does not implement cyclic-GC traversal.
- **Cancelled Stream Futures & Ordered Delivery Leases**: Cancelling an `asyncio.Future` after a Tokio delivery resolves but before or during drainer execution skips delivery unless the outcome producer re-checks cancellation. Pair `spawn_rust_db_task_with_attr_and_future` (`py_fut.cancelled()`) with RAII `ReplicationInFlightGuard` ([`replication/mod.rs`](../../../../src/rs/vertebra-postgres/src/replication/mod.rs)[^src-vertebra-postgres-src-replication-mod-rs]) and `ReplicationEventDelivery` ([`supervisor.rs`](../../../../src/rs/vertebra-postgres/src/replication/supervisor.rs)[^src-vertebra-postgres-src-replication-supervisor-rs]), and pair `PyAsyncPostgresListener::next` (`spawn_rust_db_task_with_attr_and_cancel`) with `PendingDeliveryGuard` ([`async_client.rs`](../../../../src/rs/vertebra-postgres/src/async_client.rs)[^src-vertebra-postgres-src-async-client-rs]) so cancelled or dropped futures retire cleanly without losing ordered records or advancing generation state.

## Portable sidecar extraction

A target-built executable embeds a digest-verified Python runtime and wheel set. Its private cache verifies the complete extracted tree before starting the packaged Python. Store writable application files in a separate application data directory. An existing export directory can be replaced only when its filesystem inventory matches Vertebra's ownership record. [Native webview packaging](../../../../docs/usage/native-webview.md)

[^src-vertebra-http-src-main-rs]: `src/rs/vertebra-http/src/main.rs` — Embedded interpreter init and inittab registration.
[^src-vertebra-py-src-lib-rs]: `src/rs/vertebra-py/src/lib.rs` — Core PyO3 extension module exports and gil_used = false.
[^src-vertebra-py-src-request-rs]: `src/rs/vertebra-py/src/request.rs` — Zero-copy Request buffer protocol and PyBuffer_FillInfo refcounting.
[^src-vertebra-py-src-transport-rs]: `src/rs/vertebra-py/src/transport/mod.rs` — Writable and non-contiguous PyBuffer copying before py.detach and ShmResponseLock.
[^src-vertebra-py-src-asgi-rs]: `src/rs/vertebra-py/src/asgi/request_task.rs` — RequestTask cyclic GC slots and RequestTaskScope without freelist.
[^src-vertebra-py-src-msgspec-bridge-rs]: `src/rs/vertebra-py/src/msgspec_bridge/mod.rs` — Weakref-keyed decoder caches and CachedCallableBox GC traversal.
[^src-vertebra-py-src-rsgi-http-rs]: `src/rs/vertebra-py/src/rsgi/http.rs` — Frozen RsgiReadyAwaitable singleton and PyIter_Send stepping.
[^src-vertebra-py-src-wsgi-runner-rs]: `src/rs/vertebra-py/src/wsgi/runner.rs` — PEP 3333 WsgiStartResponse called vs headers_sent state machine.
[^src-vertebra-py-src-wsgi-pool-rs]: `src/rs/vertebra-py/src/wsgi/pool.rs` — WsgiExecutor GilSafePyObject drop safety and GIL-detached shutdown.
[^src-server-gil-audit-py]: `src/py/vertebra/server/gil_audit.py` — Free-threaded extension GIL audit enforcement.
[^src-server-asgi-runner-py]: `src/py/vertebra/server/protocols/asgi/runner.py` — Task-free ASGI batch stepping and task promotion.
[^src-server-responses-py]: `src/py/vertebra/server/responses/coercion.py` — Worker-scoped ThreadPoolExecutor lifecycle and shutdown.
[^src-server-worker-py]: `src/py/vertebra/server/worker/runner.py` — Single-root ASGI, RSGI, and WSGI batch routing and executor teardown in Worker.
[^src-vertebra-pyi]: `src/py/vertebra/_vertebra/__init__.pyi` - Native `_vertebra` type stub rules for `Buffer` and non-instantiable classes (internal test helpers live in `src/py/vertebra/_vertebra/_testing.pyi`).
[^src-supervisor-supervisor-py]: `src/py/vertebra/supervisor/_supervisor.py` — Server binary mtime resolution across target directories.
[^src-extensions-litestar-plugin-py]: `src/py/vertebra/extensions/litestar/plugin.py` — Guarded Litestar compression offload activation.
[^src-extensions-litestar-fastpath-py]: `src/py/vertebra/extensions/litestar/fastpath.py` — Litestar `DirectRouteDispatcher` compression and CORS disqualifiers.
[^src-extensions-litestar-handlers-py]: `src/py/vertebra/extensions/litestar/_handlers.py` — Litestar v2/v3 `ownership_layers` handler introspection.
[^src-extensions-litestar-offload-py]: `src/py/vertebra/extensions/litestar/offload.py` — Litestar v2/v3 `resolve_opts` and `zstd_compress_level` offload extraction.
[^src-utils-text-py]: `src/py/vertebra/utils/text.py` — Direct native text primitive imports from vertebra._vertebra.
[^src-utils-init-py]: `src/py/vertebra/utils/__init__.py` — Thin vertebra.utils package contract.
[^src-embeddings-google-py]: `src/py/vertebra/embeddings/_google.py` — Direct GCP token cache and HTTP/2 imports from vertebra._vertebra.
[^src-tools-docs-generate-cli-docs-py]: `tools/docs/generate_cli_docs.py` — Doc-only native module stubbing in _make_stub_getattr.
[^src-pyproject-toml]: `pyproject.toml` — Root maturin, coverage, and optional dependency configuration.
[^src-provider-bridge]: `src/py/vertebra/agent/tools/__init__.py` — Owned tool invocation snapshots and recursive type-sensitive approval.
[^src-stack-implementation]: `src/py/vertebra/extensions/sqlspec/driver/base.py` — Prepared SQLSpec result metadata and native bind placeholders.
[^src-channel-implementation]: `src/py/vertebra/server/channels.py` — Non-null shared-feed identity and independent output channels.
[^src-core-py-async]: `src/rs/vertebra-core/src/py_async/mod.rs` — Shared PyO3 Tokio completion bridge with per-extension drainer_attr.
[^src-db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs` — Unregistered Arrow SHM writers for cross-extension transfer.
[^src-db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Per-extension completion drainers and capsule destructors.
[^src-core-shm-capsule]: `src/rs/vertebra-core/src/shm.rs` — Named vertebra.ShmCapsule ABI and unlink vs mapping lifetime.
[^src-py-arrow-cursor]: `src/rs/vertebra-py/src/db/cursor.rs` — Single-consumer ArrowCursor capsule adoption, release, and SHM read GIL detachment.
[^src-vertebra-postgres-src-lib-rs]: `src/rs/vertebra-postgres/src/lib.rs` — Native PostgreSQL PyO3 extension exports and gil_used = false.
[^src-vertebra-postgres-src-replication-mod-rs]: `src/rs/vertebra-postgres/src/replication/mod.rs` — Replication future cancellation and RAII delivery drop ordering.
[^src-vertebra-postgres-src-replication-supervisor-rs]: `src/rs/vertebra-postgres/src/replication/supervisor.rs` — PostgreSQL replication supervisor and ReplicationEventDelivery leases.
[^src-vertebra-postgres-src-async-client-rs]: `src/rs/vertebra-postgres/src/async_client.rs` — PostgreSQL async listener PendingDeliveryGuard cancellation bridge.
[^cache-dto]: `src/rs/vertebra-py/src/msgspec_bridge/dispatch.rs::ColumnPermutationPlan` — Decoder lookup and DTO projection.
[^raw-types]: `src/py/vertebra/server/responses/media.py::DIRECT_SUBMIT_TYPES` — Directly submitted response classes.
[^raw-response]: `src/rs/vertebra-py/src/response.rs::RawJsonResponse` — Immutable JSON and MessagePack response buffers.
[^wire-submit]: `src/rs/vertebra-py/src/transport/submit.rs::submit_batch_raw` — Batch response handoff.
[^extension-builds]: `Makefile` — Companion extension inventory, build commands and wheel checks.
[^src-storage-it-engine]: `src/rs/vertebra-storage/tests/it/engine.rs::test_pyo3_sync_and_async_streaming_multipart_conditional_pagination_and_rename` — Synthetic parent module registration for pure-Rust PyO3 integration tests without `_vertebra`.
[^src-check-package-metadata]: `tools/scripts/check_package_metadata.py::find_metadata_problems` — Manifest field and `maturin>=1.12,<2` checks across all 18 manifests.
[^src-import-map]: `src/py/vertebra/build/import_map.py::ImportMapGenerator.sync_wheel_client` — Wheel client `package.json` `"sideEffects": False` for Bun worker tree-shaking.
