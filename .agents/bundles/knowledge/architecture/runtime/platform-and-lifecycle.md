---
type: Guide
title: "Server Platform & Process Lifecycle"
description: "Python-side runtime around vertebra-server: the launcher, binary discovery, worker loop and uvloop inline polling, free-threaded loop sharding, OTel loop telemetry, sync pools, and /taskz platform diagnostics."
status: stable
tags:
  - architecture
  - runtime
  - free-threaded
  - platform
  - process-lifecycle
generated:
  by: flow/0.26.0
  at: "2026-11-04T04:33:00Z"
verified:
  - by: agent:antigravity
    at: "2026-12-28T18:15:00Z"
    commit: "167052ec0"
  - by: agent:bb-learn
    at: "2026-12-27T18:35:00Z"
    commit: "0951962c6"
  - by: agent:bb-learn
    at: "2026-12-27T17:45:00Z"
    commit: "e75b06428"
  - by: agent:flow-executor
    at: "2026-12-06T06:15:00Z"
    commit: c111e2ea
  - by: agent:docs-okf-specialist
    at: "2026-12-01T21:59:00Z"
    commit: ebe14eed
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-executor
    at: "2026-11-19T00:15:00Z"
    commit: 6f76f8a7
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
  - by: agent:flow-setup
    at: "2026-11-04T04:33:00Z"
    commit: f741701
sources:
  - id: src-supervisor-supervisor-py
    resource: repo:python/vertebra/supervisor/_supervisor.py
    title: "Python implementation module (python/vertebra/supervisor/_supervisor.py)"
  - id: src-cli-run-py
    resource: repo:python/vertebra/cli/run.py
    title: "Python implementation module (python/vertebra/cli/run.py)"
  - id: src-cli-launch-py
    resource: repo:python/vertebra/cli/launch.py
    title: "Python implementation module (python/vertebra/cli/launch.py)"
  - id: src-cli-dev-py
    resource: repo:python/vertebra/cli/dev.py
    title: "Python implementation module (python/vertebra/cli/dev.py)"
  - id: src-server-worker-py
    resource: repo:python/vertebra/server/worker/runner.py
    title: "Python implementation module (python/vertebra/server/worker/runner.py)"
  - id: src-server-responses-py
    resource: repo:python/vertebra/server/responses/coercion.py
    title: "Worker executor lifecycle and response dispatch (python/vertebra/server/responses/coercion.py)"
  - id: src-server-mounts-py
    resource: repo:python/vertebra/server/mounts/spec.py
    title: "Mount specification, lazy resolution, and sharded mount runners (python/vertebra/server/mounts/spec.py)"
  - id: src-server-loops-py
    resource: repo:python/vertebra/server/loops.py
    title: "Python implementation module (python/vertebra/server/loops.py)"
  - id: src-server-lanes-py
    resource: repo:python/vertebra/server/lanes.py
    title: "Python implementation module (python/vertebra/server/lanes.py)"
  - id: src-server-gil-audit-py
    resource: repo:python/vertebra/server/gil_audit.py
    title: "Python implementation module (python/vertebra/server/gil_audit.py)"
  - id: src-server-platform-py
    resource: repo:python/vertebra/server/platform.py
    title: "Python implementation module (python/vertebra/server/platform.py)"
  - id: src-telemetry-otel-py
    resource: repo:python/vertebra/telemetry/otel.py
    title: "Python implementation module (python/vertebra/telemetry/otel.py)"
  - id: src-utils-concurrency-py
    resource: repo:python/vertebra/utils/concurrency/__init__.py
    title: "Python implementation package (python/vertebra/utils/concurrency)"
  - id: src-vertebra-http-src-health-rs
    resource: repo:crates/vertebra-http/src/health.rs
    title: "Rust implementation module (crates/vertebra-http/src/health.rs)"
  - id: src-vertebra-http-src-response-rs
    resource: repo:crates/vertebra-http/src/response/mod.rs
    title: "Rust implementation module (crates/vertebra-http/src/response/mod.rs)"
  - id: src-vertebra-core-runtime-rs
    resource: repo:crates/vertebra-core/src/runtime.rs::RuntimeConfig
    title: "Pure-Rust shared Tokio runtime holder under feature = runtime (crates/vertebra-core/src/runtime.rs)"
  - id: src-vertebra-core-py-async-rs
    resource: repo:crates/vertebra-core/src/py_async/mod.rs
    title: "PyO3 completion drainer and Future-free TaskAwaitable bridge (crates/vertebra-core/src/py_async/mod.rs)"
  - id: src-vertebra-core-blocking-lane-rs
    resource: repo:crates/vertebra-core/src/blocking_lane.rs::submit
    title: "Shared spin-then-park blocking worker lane (crates/vertebra-core/src/blocking_lane.rs)"
  - id: src-vertebra-http-src-main-rs
    resource: repo:crates/vertebra-http/src/main.rs
    title: "Embedded vertebra-server startup and runtime handle sharing (crates/vertebra-http/src/main.rs)"
  - id: src-vertebra-duckdb-src-client-rs
    resource: repo:crates/vertebra-duckdb/src/client.rs
    title: "DuckDB client async context manager (crates/vertebra-duckdb/src/client.rs)"
---

# Server Platform & Process Lifecycle

<!-- truth: start -->
- `run_supervisor` launches `vertebra-server` resolved by `find_server_binary`, applies `EmbeddedPythonRuntime` metadata, forwards `SIGTERM` to the child process, exports `VERTEBRA_*` env config, and bounds shutdown with `SIGINT` and then `SIGKILL` escalation.
- `create_event_loop()` attaches `_eager_task_factory` (eager `asyncio.Task` start that defers third-party `anyio` `_run_coro` wrappers when present) across every resolved `LoopBackend` (`winloop`, `uvloop`, `zuvloop`, `rloop`, custom registered backends, `VERTEBRA_LOOP=module:factory`, and `asyncio`); `vertebra.utils.concurrency` (`run_async`, `create_runner`, `run_`) delegates blocking loop creation to it.
- `EventLoopPool` manages 1 inline/background shard on GIL builds and `N` shards on free-threaded Python, names shard tasks `vertebra.loop.shard.{idx}.task.{seq}`, and drains pending tasks plus async generators on `stop()`.
- Each of the 16 async-capable native extensions calls `configure_runtime` (`vtb-<label>` thread names, `<= 15` bytes) during `#[pymodule]` init: async-IO extensions default to `available_cpus.clamp(2, 4)` Tokio workers, blocking-only `sqlite` and `duckdb` default to `1` (`AsyncDuckDBClient.__aenter__` returns `ReadyAwaitable` without starting Tokio), SQLite/DuckDB/Oracle blocking calls route through the shared `blocking_lane` (bounded by `max_blocking_threads`), `TaskAwaitable` implements the `asyncio` Future protocol directly in Rust, and embedded `vertebra-server` shares its `vtb-http` runtime handle with statically linked `vertebra-py` when `worker_threads > 1`.
- `EventLoopMetricSample` and `EventLoopRecorder` (`vertebra.telemetry`) record per-shard scheduling lag, active-task counts, Python 3.14+ `zuvloop` callbacks, and optional OpenTelemetry metrics.
- `WorkerRunner` names background tasks `vertebra.worker.runner` and `vertebra.worker.lane.{lane}.{seq}`; `ZPagesPlugin`, `ZPagesRegistry`, and `HealthProbeServer` serve `/taskz` and `/debug/zpages/tasks` via Python 3.14+ `asyncio.capture_call_graph` (with Python 3.12–3.13 stack fallbacks) and share `app.state["zpages"]` and `app.state["lame_duck"]` across HTTP and queue workers.
<!-- truth: end -->

This chapter covers the Python runtime that launches `vertebra-server` and executes inside workers. See [SHM Worker Spawn & Shutdown](shm-supervision-and-recovery.md) and [Runtime Topologies](topologies-and-embedding.md) for Rust supervision and topology selection.

## Launcher (`vertebra.supervisor._supervisor`)

[`run_supervisor`](../../../../../python/vertebra/supervisor/_supervisor.py)[^src-supervisor-supervisor-py] starts `vertebra-server` via `subprocess.Popen` and returns its exit code (multi-process `SO_REUSEPORT` and SHM worker supervision happen inside `vertebra-server`).

- **Environment, Mounts & TUI**: `vtb run` and `vtb dev` populate `VERTEBRA_*` variables via `ServerLaunchEnv` (preserving pre-existing env vars when flags are omitted, including repeatable `--mount PREFIX=MODULE:ATTR[@PROTOCOL]` and `[tool.vertebra.mounts]` exported as `VERTEBRA_MOUNTS` / `VERTEBRA_BASE_APP`) and invoke `run_supervisor`. When stderr is a TTY, `vtb dev` passes `tui=True` to pipe output into `_run_with_tui`.
- **Binary Discovery**: `find_server_binary` checks `VERTEBRA_SERVER_BINARY`, then `CARGO_TARGET_DIR/{release,debug}/vertebra-server[.exe]`, then packaged `vertebra/bin/vertebra-server[.exe]`, and finally workspace `target/` and `target/` directories (preferring `release` over `debug` and choosing the newest binary by `st_mtime_ns` within the profile).
- **Runtime & Shutdown Timeouts**: Applies `EmbeddedPythonRuntime.detect()` (`PYTHONHOME`, platform dynamic loader path, and POSIX shared `libpython` validation), exports `VERTEBRA_DRAIN_TIMEOUT_MS` and `VERTEBRA_SHUTDOWN_TIMEOUT_MS`, installs a scoped `SIGTERM` forwarder on the main thread, and on `KeyboardInterrupt` waits `shutdown_timeout_ms`, then (`_wait_or_force_stop`) sends `SIGINT` on POSIX (`SIGTERM` elsewhere), because a draining server ignores further `SIGTERM`s and exits on a second `SIGINT`, and sends `SIGKILL` if the server is still running 5 s later.

## Worker Loop Lifecycle (`worker/runner.py`)

[`run_worker`](../../../../../python/vertebra/server/worker/runner.py)[^src-server-worker-py] executes inside each embedded Python worker thread or SHM subprocess. Inside `worker/`, `worker_count` means per-process Python worker threads (`1` in SHM subprocesses). Both `Worker` and `run_worker` accept `loop_shards: int | None = None`: `Worker(loop_shards=...)` preserves `explicit > env > default` precedence, while `spawn_python_workers` passes `loop_shards=1` for all embedded workers only when `VERTEBRA_LOOP_SHARDS` is unset or blank:

1. Validates `SHMAllocationPolicy`, runs `GilAuditReport.audit()`, and applies optional Linux CPU affinity (`VERTEBRA_PIN_AFFINITY=1`/`true`) via `configure_worker_affinity` (`os.sched_setaffinity`). `Worker.handle_sigterm` enters lame-duck draining mode (`_lame_duck.enter_lame_duck()`).
2. Initializes transport (`init_transport(mode="shm")` when `VERTEBRA_TRANSPORT_MODE=shm`, else `init_transport()`).
3. Compiles handler specs (`sync_inline`, `sync_thread`, or `async_native`), resolves lazy import-string mounts via [`resolve_mount_target`](../../../../../python/vertebra/server/mounts/spec.py)[^src-server-mounts-py] (raising `WorkerStartupError(prefix, "import")` on failure and running `ensure_vertebra_integration`), runs the root `Vertebra.startup()` on the primary loop (embedded worker threads and SHM worker processes both pass the app as `app_obj`; `WorkerStartupError("/", "lifespan")`), then enters each ASGI-resolved mount's lifespan (`Vertebra.startup()` for nested `Vertebra` mounts, otherwise `enter_litestar_server_lifespan`, the FastAPI server lifespan, and `AsgiLifespan`; `WorkerStartupError(prefix, "lifespan")`), all through the reference-counted `_enter_shared_lifespan` so worker threads sharing one app start it once per process, instantiates mount runners (`WorkerStartupError(prefix, "rsgi_init")` on `__rsgi_init__` failure), and freezes the startup heap (`gc.collect(); gc.freeze()`, paired with `gc.unfreeze()` in `finally`).
4. Builds one `_BatchDispatchConfig` and picks the loop mode:
   - Single-shard async/ASGI/RSGI/co-located-worker mode with a request `notify_fd >= 0`: runs `_run_inline_event_loop` splitting `_on_notify_readable` on `loop.add_reader(notify_fd, ...)` and `_drain_batches` (up to `_INLINE_DRAIN_BUDGET = 16` batches per turn with a 1-turn `call_soon` grace check before Dekker `prepare_request_sleep` / `cancel_request_sleep`).
   - Multi-loop free-threaded pools or platforms without a `notify_fd` (such as Windows): polls `get_batch` and dispatches async work via `EventLoopPool` (`spawn_batch` / `drive_*_batch`).
   - Pure-sync (`all_sync_native`) and mixed sync/async (`native_only`) native routes share a single-pass dispatch path flushing sync replies via `submit_batch_raw` and stepping async replies via `drive_native_batch`; single-root ASGI/RSGI/WSGI mounts call `drive_asgi_batch`, `drive_rsgi_batch`, or `drive_wsgi_batch` directly.
5. On exit, stops co-located `WorkerRunner`, closes WebSocket bridges, shuts down the per-worker sync `executor` and cached [`shutdown_worker_executor(wait=True)`](../../../../../python/vertebra/server/responses/coercion.py)[^src-server-responses-py], calls `shutdown_wsgi_executor()`, closes `lifespan_stack` (mount lifespans, then the root `Vertebra.shutdown()`, in reverse start order; the last worker thread sharing an app runs its shutdown, on a fresh loop if the starting thread's loop is already closed), and calls `loop_pool.stop()`.

## Event Loops, Telemetry & Free-Threaded Sharding

- **Loop Resolution (`loops.py`)**: [`resolve_loop_backend`](../../../../../python/vertebra/server/loops.py)[^src-server-loops-py] evaluates `_LOOP_BACKEND_SPECS` (`winloop` on `win32`, `uvloop` on POSIX, `zuvloop` on all platforms, `rloop` on POSIX, fallback `asyncio`), honoring `--loop` and `VERTEBRA_LOOP` and skipping `quarantined_modules` (extensions that re-enabled the GIL under free-threaded Python). `vtb run`, `vtb dev`, and `litestar run` default `--loop` to `None`, preserving inherited `VERTEBRA_LOOP` (including original `module:Factory` casing) whenever the flag is omitted. `create_event_loop()` calls `new_event_loop()` directly and attaches `_eager_task_factory`.
- **GIL Auditing (`gil_audit.py`)**: [`is_free_threaded()` and `GilAuditReport`](../../../../../python/vertebra/server/gil_audit.py)[^src-server-gil-audit-py] compare GIL state across imports, flag newly imported native extensions as suspects if the GIL re-enabled, and raise `RuntimeError` under `VERTEBRA_STRICT_FREE_THREADING=1`.
- **`EventLoopPool` & Call-Graph Snapshots**: Runs inline on the caller thread when `size == 1` (`inline_single_loop=True`), or spawns daemon threads `vertebra-event-loop-{i}` coalescing batch wakeups via one `call_soon_threadsafe` per target loop. `stop()` cancels pending tasks and calls `_drain_loop()` (`shutdown_asyncgens`). `capture_loop_task_snapshots()` and `format_task_call_graphs()` use Python 3.14+ `asyncio.capture_call_graph` with `Task.get_stack(limit=8)` fallback on 3.12–3.13. [`WorkerRunner`](../../../../../python/vertebra/server/lanes.py)[^src-server-lanes-py] names lane tasks `vertebra.worker.lane.{lane}.{seq}`.
- **Loop Telemetry (`telemetry/otel.py`)**: [`EventLoopMetricSample` and `EventLoopRecorder`](../../../../../python/vertebra/telemetry/otel.py)[^src-telemetry-otel-py] track lag histograms, active-task snapshots, `zuvloop` telemetry callbacks, and optional `opentelemetry.metrics` instruments (`vertebra.loop.lag_ms`, `vertebra.loop.active_tasks`).
- **Sharded ASGI Mounts**: When `EventLoopPool` has multiple shards, [`_instantiate_mount_runners`](../../../../../python/vertebra/server/mounts/spec.py)[^src-server-mounts-py] creates [`_AsgiMountRunner`](../../../../../python/vertebra/server/mounts/spec.py), wrapping one `AsgiRunner` (bound to `pool.primary_loop`) and dispatching across shards via `pool.schedule_batch` / `pool.next_loop()`. Direct `_AsgiMountRunner.__call__` batches wait up to `VERTEBRA_ASGI_BATCH_TIMEOUT` (default 30 s, `0`/`none` disables), returning `504` and cancelling timed-out tasks.

## Concurrency Primitives, Sync Pools & Loop-Affine Resources (`utils/concurrency/`)

- **`run_()` / `run_async()`**: `run_()` delegates to `PortalProvider.default().call(...)` when a loop is already running on the thread; otherwise calls `run_async(...)` (`asyncio.run(..., loop_factory=create_event_loop)`) [^src-utils-concurrency-py].
- **`SyncPool` & `run_sync()`**: Lazy `ThreadPoolExecutor` (`cpu_count * 2` default) with per-loop `_AsyncCompletionQueue` wakeups coalesced via `loop.call_soon_threadsafe(self.drain)`, `contextvars` propagation, and post-`fork` recreation. `run_sync()` and `async_()` use `SyncPool.default()` instead of `asyncio.to_thread` when the GIL is disabled.
- **Structured Tasks & Channels**: Native `asyncio` `CancelScope`, `shield_cleanup`, `TaskGroup`, `fail_after`, `move_on_after`, and `create_memory_channel` replace AnyIO across all runtime modules.
- **`SyncLoopShardedResource[T]` / `AsyncLoopShardedResource[T]`**: Caches one resource per event loop in a `WeakKeyDictionary`.
- **Per-Wheel Tokio Runtimes & Blocking Lane (`vertebra-core::runtime`, `py_async`, `blocking_lane`)**: Pure-Rust [`vertebra_core::runtime`](../../../../../crates/vertebra-core/src/runtime.rs)[^src-vertebra-core-runtime-rs] (enabled via `feature = "runtime"` and re-exported by `vertebra_core::py_async` and `vertebra_db::runtime`) owns `configure_runtime(RuntimeConfig)`, `set_embedded_runtime_handle`, `runtime_handle`, and `block_on_runtime`. Each extension registers its `vtb-<label>` thread name (`bigquery`, `databricks`, `db2`, `duckdb`, `mongodb`, `mssql`, `mysql`, `oracle`, `postgres`, `py`, `redis`, `spanner`, `sqlite`, `storage`, `sybase`, `valkey`), default worker count (`Some(1)` for blocking-only `sqlite` and `duckdb`, `available_cpus.clamp(2, 4)` otherwise), and optional `max_blocking_threads` cap (default 512, forwarded to `blocking_lane::configure_lane`) before lazy runtime creation; `AsyncDuckDBClient.__aenter__` returns `ReadyAwaitable` without starting Tokio [^src-vertebra-core-py-async-rs][^src-vertebra-core-blocking-lane-rs][^src-vertebra-duckdb-src-client-rs]. Blocking completions (`spawn_blocking_completion`, `spawn_blocking_completion_with_cancel`, and Oracle pool checkout/release) run on `blocking_lane` with a short spin-before-park handoff and skip pre-start cancelled work. `TaskAwaitable` holds its result in Rust and resumes `RequestTask` directly inside `CompletionDrainer` without allocating an `asyncio.Future`. `VERTEBRA_IO_THREADS` (`1..=64`) overrides each wheel independently, and Tokio's blocking pool shares the same `vtb-<label>` thread name. Inside `vertebra-server`, `build_tokio_runtime` names multi-thread runtimes `vtb-http` and calls `vertebra_core::runtime::set_embedded_runtime_handle` when `worker_threads > 1` regardless of `feature = "python"` (taking precedence over `VERTEBRA_IO_THREADS` for statically linked `vertebra-py`), while `EmbeddedPythonWorkers` joins worker threads in `Drop` before the Tokio runtime exits [^src-vertebra-http-src-main-rs].

## Platform Helpers (`platform.py`)

- **`CgroupQuota.detect()`**: Reads cgroup v2 `cpu.max` and `memory.max` (falling back to `os.cpu_count()`) to compute `effective_workers` and `memory_max_bytes`; `CgroupQuota.effective_cpu_count()` combines `os.sched_getaffinity(0)` with the cgroup quota [^src-server-platform-py].
- **`LameDuckController`**: `enter_lame_duck()` flips `readiness_status()` from `(200, {"status": "ok"})` to `(503, {"status": "lame_duck", ...})`.
- **`ZPagesPlugin`, `ZPagesRegistry` & `HealthProbeServer`**: `ZPagesPlugin(ZPagesConfig(...))` registers `ZPagesRegistry` and `LameDuckController` in `app.state` and DI (`TypeDependency`), wires `BrokerPlugin` `/brokerz` metrics, tracks per-route `/rpcz` latencies via `before_send`, and optionally mounts diagnostic routes directly (`mount_routes=True`); `Worker` and `execute_worker_cli` adopt `app.state["zpages"]` and `app.state["lame_duck"]`. `ZPagesRegistry` and `HealthProbeServer` serve `/healthz`, `/statusz`, `/varz`, `/rpcz`, `/brokerz`, and `/taskz` (`/debug/zpages/tasks`) over async HTTP/1.1, and discover `vertebra.platform_adapters` entry points (`PlatformAdapter`). The Rust `HealthEndpoint` ([`response.rs`](../../../../../crates/vertebra-http/src/response/mod.rs)[^src-vertebra-http-src-response-rs], [`health.rs`](../../../../../crates/vertebra-http/src/health.rs)[^src-vertebra-http-src-health-rs]) intercepts `/healthz`, `/livez`, `/__vertebra/health`, and `/readyz` separately in Rust.
- **`SHMAllocationPolicy`**: Allocates anonymous SHM FDs via `os.memfd_create` (or duplicated tmpfile fallback) and passes FDs across `AF_UNIX` sockets via `SCM_RIGHTS`.

Provenance sources: [^src-cli-run-py], [^src-cli-launch-py], [^src-cli-dev-py], [^src-utils-concurrency-py].

[^src-supervisor-supervisor-py]: `python/vertebra/supervisor/_supervisor.py` — Python implementation module (python/vertebra/supervisor/_supervisor.py).
[^src-cli-run-py]: `python/vertebra/cli/run.py` — Python implementation module (python/vertebra/cli/run.py).
[^src-cli-launch-py]: `python/vertebra/cli/launch.py` — Python implementation module (python/vertebra/cli/launch.py).
[^src-cli-dev-py]: `python/vertebra/cli/dev.py` — Python implementation module (python/vertebra/cli/dev.py).
[^src-server-worker-py]: `python/vertebra/server/worker/runner.py` — Python implementation module (python/vertebra/server/worker/runner.py).
[^src-server-responses-py]: `python/vertebra/server/responses/coercion.py` — Worker executor lifecycle and response dispatch (python/vertebra/server/responses/coercion.py).
[^src-server-mounts-py]: `python/vertebra/server/mounts/spec.py` — Mount specification, lazy resolution, and sharded mount runners (python/vertebra/server/mounts/spec.py).
[^src-server-loops-py]: `python/vertebra/server/loops.py` — Python implementation module (python/vertebra/server/loops.py).
[^src-server-lanes-py]: `python/vertebra/server/lanes.py` — Python implementation module (python/vertebra/server/lanes.py).
[^src-server-gil-audit-py]: `python/vertebra/server/gil_audit.py` — Python implementation module (python/vertebra/server/gil_audit.py).
[^src-server-platform-py]: `python/vertebra/server/platform.py` — Python implementation module (python/vertebra/server/platform.py).
[^src-telemetry-otel-py]: `python/vertebra/telemetry/otel.py` — Python implementation module (python/vertebra/telemetry/otel.py).
[^src-utils-concurrency-py]: `python/vertebra/utils/concurrency/__init__.py` — Python implementation package (python/vertebra/utils/concurrency).
[^src-vertebra-http-src-health-rs]: `crates/vertebra-http/src/health.rs` — Rust implementation module (crates/vertebra-http/src/health.rs).
[^src-vertebra-http-src-response-rs]: `crates/vertebra-http/src/response/mod.rs` — Rust implementation module (crates/vertebra-http/src/response/mod.rs).
[^src-vertebra-core-runtime-rs]: `crates/vertebra-core/src/runtime.rs::RuntimeConfig` — Pure-Rust shared Tokio runtime holder under `feature = "runtime"`.
[^src-vertebra-core-py-async-rs]: `crates/vertebra-core/src/py_async/mod.rs` — PyO3 completion drainer and Future-free `TaskAwaitable` bridge.
[^src-vertebra-core-blocking-lane-rs]: `crates/vertebra-core/src/blocking_lane.rs::submit` — Shared spin-then-park blocking worker lane.
[^src-vertebra-http-src-main-rs]: `crates/vertebra-http/src/main.rs` — Embedded `vertebra-server` startup and runtime handle sharing.
[^src-vertebra-duckdb-src-client-rs]: `crates/vertebra-duckdb/src/client.rs` — DuckDB client async context manager.
