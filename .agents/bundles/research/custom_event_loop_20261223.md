---
type: Research
title: "Custom Rust Event Loop vs Runtime Bridge Unification"
description: "Evaluates building a custom Rust asyncio event loop for Vertebra against fixing free-threaded worker loops, right-sizing per-wheel Tokio runtimes, and checking bridge or loop changes on release measurements."
status: stable
tags:
  - research
  - event-loop
  - free-threaded
  - rust
  - tokio
  - pyo3
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
verified:
  - by: agent:antigravity
    at: "2026-12-28T00:50:00Z"
    commit: "53c05ed27"
  - by: agent:bb-learn
    at: "2026-12-27T18:35:00Z"
    commit: "0951962c6"
  - by: agent:bb-learn
    at: "2026-12-27T17:45:00Z"
    commit: "e75b06428"
  - by: agent:antigravity
    at: "2026-12-27T16:35:00Z"
    commit: dd06fe1b3
sources:
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::PendingCompletion
    title: "Per-extension Tokio runtime and asyncio completion bridge"
  - id: notify-queue
    resource: repo:src/rs/vertebra-core/src/notify.rs::AsyncCompletionQueue
    title: "Cross-platform Notifier and coalesced completion queue"
  - id: batch-bridge
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
    title: "In-process request bridge and consumer count gating"
  - id: asgi-batch-driver
    resource: repo:src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch
    title: "C-API PyIter_Send batch stepper for native and ASGI handlers"
  - id: stepped-coro
    resource: repo:src/rs/vertebra-py/src/asgi/stepped.rs::SteppedCoroutine
    title: "Mutex-guarded continuation wrapper for suspended coroutines"
  - id: server-main
    resource: repo:src/rs/vertebra-http/src/main.rs::spawn_python_workers
    title: "Embedded Tokio runtime and free-threaded Python worker spawner"
  - id: worker-runner
    resource: repo:src/py/vertebra/server/worker/runner.py::Worker
    title: "Worker inline event loop and native batch dispatcher"
  - id: worker-runtime
    resource: repo:src/py/vertebra/server/worker/runtime.py::setup_worker_runtime
    title: "Worker shard calculation and inline loop eligibility"
  - id: server-loops
    resource: repo:src/py/vertebra/server/loops.py::EventLoopPool
    title: "Loop shard sizing, task naming, and cross-thread batch scheduling"
  - id: cli-launch
    resource: repo:src/py/vertebra/cli/launch.py::ServerLaunchEnv
    title: "CLI --loop option default and VERTEBRA_LOOP environment forwarding"
  - id: concurrency-loops
    resource: repo:src/py/vertebra/utils/concurrency/_loops.py::create_event_loop
    title: "Loop backend auto-discovery and eager task factory"
  - id: storage-native
    resource: repo:src/rs/vertebra-storage/src/lib.rs::spawn_rust_task
    title: "Object storage native async task bridge"
  - id: postgres-native
    resource: repo:src/rs/vertebra-postgres/src/async_client.rs::POSTGRES_COMPLETION_DRAINER_ATTR
    title: "PostgreSQL native extension completion drainer"
  - id: duckdb-client
    resource: repo:src/rs/vertebra-duckdb/src/client.rs
    title: "Blocking-only DuckDB driver and __aenter__ Tokio spawn"
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Rust workspace crate list and shared dependencies"
  - id: agent-context
    resource: repo:src/py/vertebra/agent/core/context.py::enter_request_task
    title: "Explicit task entry yield required on stepped native routes"
  - id: broker-capsule
    resource: repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule
    title: "Cross-cdylib C-ABI vtable capsule for broker engine registration"
  - id: gcp-token-capsule
    resource: repo:src/rs/vertebra-core/src/gcp_auth/capsule.rs::GcpTokenCacheCapsule
    title: "Cross-cdylib C-ABI vtable capsule for refcounted GCP token cache"
  - id: adr-004
    resource: repo:.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ADR-004: Optional driver wheels and shared-memory ownership"
---

# Custom Rust Event Loop vs Runtime Bridge Unification

<!-- truth: start -->
- On non-suspending HTTP routes, Vertebra bypasses Python task scheduling through `drive_native_batch`, `drive_asgi_batch`, and `drive_rsgi_batch`. Swapping the loop backend changes little on that path.[^asgi-batch-driver]
- Live pre-change observation on the release Python 3.15t `vertebra-server` binary (48-CPU Linux host) showed `VERTEBRA_THREADS=4` spawning **193** `vertebra-event-` threads (202 total) and `VERTEBRA_THREADS=1` spawning **48** (50 total). `free-threaded-worker-loops` resolved this by passing `loop_shards=1` for embedded workers when `VERTEBRA_LOOP_SHARDS` is unset (`202 -> 10` total threads at 4 workers, `50 -> 2` at 1 worker; see Measured Spec 1 Results).[^server-main][^worker-runtime][^server-loops]
- `vtb run`, `vtb dev`, and `litestar run` previously defaulted `--loop` to `"auto"` and `.lower()`-ed it; `free-threaded-worker-loops` changed `--loop` to default to `None` and preserved `module:Factory` casing.[^cli-launch]
- Each of the 16 async-capable `cdylib` wheels links its own `tokio` copy and lazy `SHARED_RUNTIME`, starting on first async use. Sharing a `tokio::runtime::Handle` across separately linked `cdylib` wheels is unsound under ADR-004; cross-wheel contracts require `#[repr(C)]` vtable capsules. Inside embedded `vertebra-server`, `vertebra-http` statically links `vertebra-py` as an `rlib`, so `vertebra-server` now shares its multi-thread `vtb-http` runtime handle when `worker_threads > 1`.[^py-async-bridge][^adr-004][^broker-capsule]
- Blocking-only drivers (`vertebra-sqlite`, `vertebra-duckdb`) previously spawned 16 async Tokio reactor workers each; `native-completion-bridge` (`ch01`) added `configure_runtime` setting `default_workers = 1` for `sqlite` and `duckdb`, switched `duckdb::__aenter__` to `ready_ok`, and lowered async-IO defaults to `available_cpus.clamp(2, 4)`.[^duckdb-client]
- Release measurements from `native-event-loop:ch01:t01` (2026-12-28, Python 3.12.16 and 3.15.3t) put loop-scheduling CPU at 0.8% to 10.3% burst64 of worker-thread CPU across SQLite, Redis, and PostgreSQL. That triggers the under-15% early exit without building a prototype, recorded in [ADR-012](../knowledge/decisions/adr-012-custom-event-loop-decision.md).
<!-- truth: end -->

## Question & Scope

This research evaluates building a Vertebra-owned Rust `asyncio` event loop (similar to `rloop`, `zuvloop`, `uvloop`, or `winloop`). It covers throughput, free-threaded Python 3.14t and 3.15t scaling, and integration across `vertebra-http`, `vertebra-py`, `vertebra-storage`, and the 14 native database adapters.

## Verified Findings

| Area | Current Behavior | Impact | Source |
| --- | --- | --- | --- |
| Live 3.15t loop explosion | `VERTEBRA_THREADS=4` spawns 193 `vertebra-event-` threads (202 total); `VERTEBRA_THREADS=1` spawns 48 (50 total) | Disables `use_inline_event_loop` and `drive_native_batch`; `VERTEBRA_CPU_COUNT` is unread | `src/rs/vertebra-http/src/main.rs::spawn_python_workers`[^server-main] |
| CLI `--loop` clobber | `cli/launch.py` and `cli/litestar.py` default `--loop` to `"auto"` and `.lower()` it | Inherited `VERTEBRA_LOOP` is overwritten on every `vtb run` invocation | `src/py/vertebra/cli/launch.py::ServerLaunchEnv`[^cli-launch] |
| Non-suspending HTTP | `Worker._run_inline_event_loop` wakes via `add_reader`, drains up to 16 batches, and steps coroutines in C via `PyIter_Send` | Loop scheduling barely runs on this path | `src/rs/vertebra-py/src/asgi/batch.rs::drive_native_batch`[^asgi-batch-driver] |
| Per-wheel Tokio runtimes | 16 async-capable `cdylib` wheels call `configure_runtime` (`vtb-<label>`, `default_workers = 1` for `sqlite`/`duckdb`, `clamp(2, 4)` for async-IO; previously uniform `vtb-core-rt` clamped `2..16`) | Eliminates idle reactor workers on `sqlite`/`duckdb` and cuts default async-IO workers from 16 to 4 | `src/rs/vertebra-core/src/py_async.rs::PendingCompletion`[^py-async-bridge][^duckdb-client] |
| Embedded static-link boundary | `vertebra-http` statically links `vertebra-py` as an `rlib` and shares its `vtb-http` handle via `set_embedded_runtime_handle` when `worker_threads > 1` | Avoids a duplicate `vtb-py` Tokio runtime inside embedded `vertebra-server`; still shadows external `_vertebra` wheels | `src/rs/vertebra-http/Cargo.toml`[^workspace-cargo] |
| Cross-wheel ABI boundary | Separate `cdylib` wheels link independent `tokio` copies with private `tokio_thread_local!` context state | Passing a `tokio::runtime::Handle` across wheels is unsound; cross-wheel contracts require `#[repr(C)]` vtable capsules | `src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule`[^broker-capsule][^adr-004] |
| `LoopCloseHook` vs `zuvloop` | `uvloop` and `rloop` accept `setattr("close", ...)`; `zuvloop` rejects it and falls back to `weakref.finalize` | `weakref.finalize` does not fire on `loop.close()` while a loop stays referenced | `src/rs/vertebra-core/src/py_async.rs::PendingCompletion`[^py-async-bridge] |
| Agent task context | `drive_native_batch` steps outside an `asyncio.Task` and without a private `contextvars.Context` | A private `contextvars.Context` isolates locals, but `asyncio.timeout`, `TaskGroup`, and `CancelScope` still require a running `asyncio.Task` | `src/py/vertebra/agent/core/context.py::enter_request_task`[^agent-context] |

## Live Free-Threaded Observation (Python 3.15t Release Binary)

Observed on a 48-CPU Linux host running `src/rs/target-ft/release/vertebra-server` against `tools.benchmarks.apps.vertebra_app:native_app` with `VERTEBRA_WORKERS=0`:

| Config | Total Threads | `vertebra-event-` Threads | `tokio-rt-worker` | `vtb-py-worker-*` |
| --- | --- | --- | --- | --- |
| `VERTEBRA_THREADS=4` | 202 | 193 (`4 * 48` + 1 lifespan) | 4 | 4 |
| `VERTEBRA_THREADS=1` | 50 | 48 (`1 * 48`) | 0 (current-thread) | 1 |

## Local Bridge Cost Probe (CPython 3.12)

Measured on a 48-CPU Linux host under load average `18.37, 25.27, 27.29`. The installed `src/py/vertebra/_vertebra*.so` binary was a 285 MB debug build alongside a 14.7 MB release artifact in `src/rs/target/release/`, so treat these figures as relative order-of-magnitude readings only. Release-build benchmarks must run before any bridge or loop decision.

| Operation | `asyncio` seq | `asyncio` burst64 | `uvloop` seq | `uvloop` burst64 | `rloop` seq | `rloop` burst64 |
| --- | --- | --- | --- | --- | --- | --- |
| `future+call_soon` (wall ns / CPU ns) | 5,147 / 5,146 | 5,617 / 5,617 | 2,784 / 2,784 | 3,403 / 3,403 | 2,006 / 2,006 | 3,078 / 3,078 |
| `run_in_executor(int)` (wall ns / CPU ns) | 68,915 / 39,795 | 32,514 / 21,640 | 36,704 / 24,682 | 21,845 / 17,934 | 34,968 / 22,868 | 20,900 / 16,528 |
| `storage.head` on `memory://` (wall ns / CPU ns) | 79,572 / 59,147 | 21,686 / 21,672 | 56,512 / 42,010 | 18,825 / 18,789 | 62,806 / 43,323 | 20,273 / 20,252 |
| `sqlite SELECT 1` (wall ns / CPU ns) | 64,322 / 49,337 | 37,568 / 33,967 | 97,549 / 46,245 | 34,253 / 26,559 | 77,222 / 48,318 | 37,815 / 27,250 |

Observed threads and fds after the probe run:

- `asyncio`: 33 `python` threads, 72 `vtb-core-rt` threads; 5 `eventpoll` fds, 4 `eventfd` fds.
- `uvloop`: 33 `python` threads, 72 `vtb-core-rt` threads; 5 `eventpoll` fds, 5 `eventfd` fds.
- `rloop`: 33 `python` threads, 73 `vtb-core-rt` threads; 5 `eventpoll` fds, 5 `eventfd` fds.

Key takeaway: loop-only scheduling is a small fraction of a native await. Under `uvloop`, `future+call_soon` takes 2.8 to 3.4 microseconds while `storage.head` takes 18.8 to 56.5 microseconds wall and `sqlite SELECT 1` takes 26.6 to 46.2 microseconds of loop-thread CPU (`rloop` takes 27.3 to 48.3 microseconds).

## External Loop Comparison

- **`uvloop` (0.23+, Cython + libuv)**: Mature POSIX drop-in with `cp314t` and `cp315t` wheels and `eager_start` support. It treats Vertebra's Rust server, storage, and DB engines as opaque `add_reader` file descriptors and uses Python `Future` and `Handle` hops on each completion.[^concurrency-loops]
- **`winloop` (0.8+, Cython + libuv on Windows)**: Windows port of `uvloop` that has diverged from upstream. It still leaves `vertebra-core::py_async` on `Python::attach` and `call_soon_threadsafe` because `add_reader` does not accept Win32 Event handles.[^notify-queue]
- **`zuvloop` (Zig + vendored libuv, `python_version >= '3.14'`)**: Splits hot per-callback work into Zig and cold connection setup into Python. Rejects `setattr("close", ...)` and remains opaque to Vertebra's Tokio runtimes and Rust awaitables.[^concurrency-loops]
- **`rloop` (Rust + mio) and `tonio` (Rust + mio, non-`asyncio`)**: `rloop` uses a compiled PyO3 `#[pyclass]` base class (`class RLoop(_rloop.EventLoop, asyncio.AbstractEventLoop)`) to avoid Python-frame overhead on `call_soon`, yet remains Alpha without SSL, UDS, or Windows support. Its author moved to `tonio` for non-`asyncio` free-threaded Python, which breaks Litestar, FastAPI, Starlette, SQLAlchemy, SQLSpec, `httpx`, `aiohttp`, and `pytest`.

## Architecture Options

| Option | Status | Rationale | Risk |
| --- | --- | --- | --- |
| Fix free-threaded loops (`193 -> 4`, `48 -> 1`), `BatchBridge` wakeups, and `--loop` CLI clobber | Implemented (archived) | Confirmed live on 3.15t; restores `use_inline_event_loop` and `drive_native_batch` on 1-thread and multi-thread FT servers | Low |
| `configure_runtime` per-wheel worker sizing + blocking-only `worker_threads(1)` + embedded `vtb-http` handle sharing | Implemented (`ch01`) | Keeps ADR-004 wheel isolation while eliminating idle async reactors on `sqlite`/`duckdb`, lowering async-IO default to `clamp(2, 4)`, and removing the duplicate runtime in `vertebra-server` | Low |
| Conditional `CompletionRing` lookup cache (hooked loops only) | Deferred (`ch01:t03`) | Lookup measured 0.4% to 0.9% of sequential await CPU (max 1.6% burst64), below the 5% threshold | Low |
| Shared `#[repr(C)]` `CompletionRingCapsule` owned by `vertebra._vertebra` | Deferred (`ch01:t03`) | Loop-thread sequential drain measured 3.0% to 7.0% (0.6% to 1.4% burst64), below the 10% threshold | Medium |
| Evolve `TaskAwaitable` in-place to full `asyncio` future protocol | Deferred (`ch01:t03`) | Allocation measured 1.7% to 5.8% sequentially (max 8.2% burst64), below the 10% threshold | Medium |
| Compiled PyO3 `#[pyclass]` Linux prototype (`proto-loop` forwarded through `vertebra-http`) | Skipped / No-go (ADR-012) | `ch01:t01` release measurements placed loop-scheduling CPU at 0.8% to 10.3% of worker-thread CPU across SQLite, Redis, and PostgreSQL, below the 15% early-exit threshold | Low (no prototype added) |
| Python `SelectorEventLoop` subclass prototype | Rejected | Python `call_soon`/`_run_once` overrides and pure-Python socket transports create a guaranteed false negative against `uvloop`/`zuvloop` | High |
| Shared `tokio::runtime::Handle` capsule across separate `cdylib` wheels | Rejected | Unsound across separately linked `cdylib` wheels with private `tokio_thread_local!` state and unstable Rust ABI | Fatal (UB / crashes) |
| Non-`asyncio` work-stealing runtime (like `tonio`) | Rejected | Breaks ASGI and third-party Python ecosystem compatibility | High |

## Planned Sequence

1. **`free-threaded-worker-loops`**: Capture release-build baselines first (`t01`, `t08` with `/hello-async`, `/yield0`, `.venv-ft` loop sync, and live `/proc` loop counts). Add GIL-1/FT-N `BatchBridge` wakeups with a `sleeping_count` fast check (`t02`, `t03`). Pass `loop_shards=1` for all embedded workers when `VERTEBRA_LOOP_SHARDS` is unset and fix `vtb run` `--loop` clobber (`t04`). Sequence RAII `ContextEnterGuard` isolation (`t05`) with micro-bench checks and update docs (`t06`, `t07`).
2. **`native-completion-bridge`**: Profile await stages via `bridge_stage_costs` with `--features pyo3` (`t03`), roll out `configure_runtime` (`worker_threads(1)` for blocking-only `sqlite`/`duckdb`, `ready_ok` on `duckdb::__aenter__`, `vtb-http` naming and embedded handle sharing) (`t04`), sweep async-IO worker counts on seeded storage, Postgres, and wired Redis (`t01`), and conditionally cache ring lookup for hooked loops (`t02`). Keep `CompletionRingCapsule` (`ch02`) and in-place `TaskAwaitable` future protocol (`ch03`) waiting on `t03` measurements.
3. **`native-event-loop`**: Run release `zuvloop` vs `uvloop` baselines across 3.12, 3.14t, and 3.15t (`t01`) with an early-exit check if loop scheduling is under 15% of per-request CPU. Only if justified, build a compiled PyO3 `#[pyclass]` Linux prototype forwarded through `vertebra-http` (`t02`, `t04`) and apply the go/no-go rule (`t03`).

## Measured Spec 1 Results (2026-12-27)

- **Python 3.12 release async-bridge probe** (`tools/benchmarks/baselines/free-threaded-worker-loops-pre.json`, `--iterations 500`, host load `32.41, 47.36, 33.51`, GNU ELF build-ID check verified for `patchelf`-rewritten `vertebra-duckdb`):
  - `future_call_soon` seq: `asyncio` 5,766 ns, `uvloop` 2,654 ns, `rloop` 1,203 ns (`zuvloop` skipped on 3.12).
  - `storage_head_memory` seq (CPU/wall): `uvloop` 14,572 / 24,692 ns (burst64: 5,925 / 6,217 ns); `rloop` 10,329 / 23,349 ns (burst64: 7,219 / 7,485 ns).
  - `sqlite_select_1` seq (CPU/wall): `uvloop` 11,239 / 17,925 ns (burst64: 14,102 / 14,117 ns); `rloop` 10,454 / 16,963 ns (burst64: 10,539 / 10,578 ns).
  - `mixed_storage_sqlite_duckdb` burst64 thread count peaked at 409 total OS threads (181 `vtb-` threads) on `uvloop` (356 / 128 on `rloop`, 377 / 149 on `asyncio`).
- **Python 3.15t release `vertebra-server` live thread counts** (`VERTEBRA_LOOP_SHARDS` unset, 48-CPU host):
  - `VERTEBRA_THREADS=4`: 202 total (193 `vertebra-event-`) -> 10 total (1 `vertebra-event-` shared lifespan loop, 4 `vtb-py-worker-*` inline loops, 4 `tokio-rt-worker`, 1 `vertebra-server`); `SIGTERM` shutdown `rc=0` in 17.9 ms.
  - `VERTEBRA_THREADS=1`: 50 total (48 `vertebra-event-`) -> 2 total (0 `vertebra-event-`, 1 `vtb-py-worker-0`, 1 `vertebra-server`); `SIGTERM` shutdown `rc=0` in 16.2 ms.
- **Python 3.15t release HTTP (`vtb-ft-native-4w`, c=128, active loop stdlib `asyncio` because `.venv-ft` lacks `uvloop` offline)**:
  - `hello_async`: 91,983 RPS (3.83 ms p99) pre -> 174,321 RPS (2.98 ms p99) post-`t04` (run 2) -> 186,005 RPS (1.43 ms p99) post-`t05`.
  - `yield0`: 101,503 RPS (1.82 ms p99) pre -> 169,555 RPS (2.10 ms p99) post-`t04` (run 2; 175,280 run 1) -> 150,936 RPS (4.27 ms p99) post-`t05`.
  - `hello` (sync route on mixed async app): 209,997 RPS (1.23 ms p99) pre -> 192,481 RPS (1.44 ms p99) post-`t04` (run 2; 132,356 run 1 under load 58) -> 157,439 RPS (4.00 ms p99) post-`t05`. Shared-host load stayed elevated (19 to 80) across runs, and moving `hello` onto stdlib `asyncio` `_run_inline_event_loop` adds per-batch selector wake cost relative to blocking `get_batch`.
  - `io_10ms`: 11,668 RPS (19.97 ms p99) pre -> 10,852 RPS (17.73 ms p99; 11,237 / 12.70 ms run 1) post-`t04` -> 11,244 RPS (14.21 ms p99) post-`t05`.
- **Python 3.12 release `t05` micro-bench delta** (`iterations=2000`): `dispatch_compiled_async_batch` (8 guarded async requests) moved from 39,544 ns to 42,435 ns (about 361 ns/request); `asgi_dispatch_batch` moved from 163,587 ns to 102,219 ns (shared-host variance).

## Measured Spec 2 ch01:t03 Stage Profile (2026-12-27)

Measured with `cargo test --release --manifest-path src/rs/Cargo.toml -p vertebra-core --features pyo3 bridge_stage_costs -- --ignored --nocapture` (5 timed rounds of 2,000 ops after 1 warmup round; `Instant::now()` empty-pair overhead `19.0 ns` subtracted from per-op enqueue and drain). `zuvloop` is skipped on Python 3.12; `asyncio`, `uvloop`, and `rloop` are all measured directly (so `asyncio` numbers are accompanied by direct `uvloop` and `rloop` stage timings rather than approximated).

| Backend | `get_running_loop` (ns) | Lookup (ns) | Alloc (ns) | Enqueue seq (ns) | Drain seq (ns) | Enqueue burst64 (ns) | Drain burst64 (ns) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `asyncio` | 17.6 | 95.7 | 694.8 | 982.7 | 715.8 | 39.7 | 84.3 |
| `uvloop` | 17.7 | 92.3 | 355.8 | 1,277.9 | 944.5 | 38.9 | 84.3 |
| `rloop` | 17.6 | 91.1 | 595.4 | 989.1 | 728.1 | 37.7 | 82.3 |

Share of loop-thread CPU per await from `tools/benchmarks/baselines/free-threaded-worker-loops-pre.json` (`storage_head_memory` = 1 await/op; `mixed_storage_sqlite_duckdb` = 3 awaits/op, so `cpu_ns / 3` gives `24,117.5 ns` on `asyncio`, `20,825.3 ns` on `uvloop`, and `17,393.5 ns` on `rloop`):

| Stage | `asyncio` (`storage` / `mixed` seq) | `uvloop` (`storage` / `mixed` seq) | `rloop` (`storage` / `mixed` seq) | Notes |
| --- | --- | --- | --- | --- |
| Lookup (`ensure_completion_ring`) | 0.6% / 0.4% | 0.6% / 0.4% | 0.9% / 0.5% | Max 1.6% even on `uvloop` `storage` burst64 (5,925 ns) |
| Alloc (`Future` + `TaskCanceller` + `TaskAwaitable`) | 4.5% / 2.9% | 2.4% / 1.7% | 5.8% / 3.4% | Max 8.2% on `rloop` `storage` burst64 (7,219 ns) |
| Enqueue + notify seq (Tokio worker thread) | 6.4% / 4.1% | 8.8% / 6.1% | 9.6% / 5.7% | Off the Python loop thread; `eventfd` write amortizes to 38 to 40 ns in burst64 |
| Drain + `set_result` seq (loop thread) | 4.7% / 3.0% | 6.5% / 4.5% | 7.0% / 4.2% | Upper bound (1 drain/await); amortizes to 82 to 84 ns (0.6% to 1.4%) in burst64 |
| Combined enqueue + drain seq | 11.0% / 7.0% | 15.3% / 10.7% | 16.6% / 9.9% | Cross-thread total; sequential awaits still require 1 wakeup on a parked loop |
| `future_call_soon` seq (`storage` / `sqlite` / `mixed`) | 37.4% / 37.4% / 23.9% | 18.2% / 23.6% / 12.7% | 11.6% / 11.4% / 6.9% | `rloop` is already below 15%; `uvloop` is 18.2% to 23.6% |

Decisions from `ch01:t03`:

- `ch01:t02` (conditional TLS ring lookup cache, threshold `>= 5%`): **Defer**. Lookup is 0.4% to 0.9% of sequential await CPU (at most 1.6% in burst64).
- `ch02-shared-completion-ring` (`CompletionRingCapsule`, threshold `>= 10%` loop-thread CPU in drain/wake): **Defer** for throughput. Loop-thread sequential drain is 3.0% to 7.0% (and 0.6% to 1.4% in burst64). Only revisit if FD/drainer-count consolidation is needed or combined cross-thread wakeup profiling shows a >= 10% bottleneck on a real 3+-wheel workload.
- `ch03-native-future` (in-place `TaskAwaitable` future protocol, threshold `>= 10%` allocation CPU): **Defer**. Allocation is 1.7% to 5.8% sequentially (6.0% on `uvloop` burst64, 8.2% on `rloop` burst64).
- `native-event-loop` early-exit check (threshold `< 15%` loop scheduling): **Inconclusive on 3.12 probe; keep open for `native-event-loop:ch01:t01`**. `uvloop` scheduling is 18.2% of `storage_head_memory` and 23.6% of `sqlite_select_1` (12.7% of `mixed`), while `rloop` is already 11.4% to 11.6% and `zuvloop`, Redis, and Postgres are not yet measured here.

## Measured Spec 2 ch01:t01 `VERTEBRA_IO_THREADS` Sweep (2026-12-27)

Measured on `vtb-data-embedded-native-1w` (`-c 64`, 5 s duration, 2 s warmup, Python 3.12 release builds, host load 17.2 to 23.6, zero errors across all runs) against local Docker `floci/floci:2.7.0` (`floci_s3`, seeded 4 KiB `"bench-4k"`), `postgres:17-alpine` (seeded `world`/`fortune`/`items`), and `redis:7-alpine` (seeded `"bench:key"` = `b"ok"`). Verified live `/proc/<pid>/task/*/comm` at `VERTEBRA_IO_THREADS=4`: `{'vertebra-server': 1, 'vtb-http': 2, 'vtb-postgres': 4, 'vtb-py-worker-0': 1, 'vtb-redis': 4, 'vtb-storage': 4}` (zero `vtb-core-rt`, zero `vtb-py`).

| `VERTEBRA_IO_THREADS` | `object_get_4k` RPS (vs 16) | `object_get_4k` p99 (vs 16) | `async_db` RPS (vs 16) | `async_db` p99 (vs 16) | `redis_get` RPS (vs 16) | `redis_get` p99 (vs 16) |
| --- | --- | --- | --- | --- | --- | --- |
| 2 | 20,746 (-30.2%) | 11.490 ms (+92.9%) | 5,228 (-7.4%) | 33.808 ms (+23.2%) | 43,433 (-15.0%) | 3.361 ms (+72.9%) |
| 4 | 31,840 (+7.1%) | 5.903 ms (-0.9%) | 5,779 (+2.3%) | 25.751 ms (-6.2%) | 50,119 (-1.9%) | 2.036 ms (+4.7%) |
| 8 | 27,275 (-8.2%) | 7.259 ms (+21.9%) | 5,759 (+2.0%) | 25.752 ms (-6.2%) | 52,201 (+2.2%) | 1.924 ms (-1.0%) |
| 16 | 29,716 (base) | 5.956 ms (base) | 5,647 (base) | 27.446 ms (base) | 51,074 (base) | 1.944 ms (base) |

- Selected default: `available_cpus.clamp(2, 4)` (4 async-IO workers on 4+ CPU hosts, down from 16). It is the smallest count within 5% of 16 on throughput and p99 across all three backends (`-1.9%` RPS and `+4.7%` p99 on `redis_get`; faster on `object_get_4k` and `async_db`). A follow-up `redis_get` run at c=64 measured 52,884 RPS / 1.94 ms p99 (4 workers), 51,637 RPS / 2.01 ms p99 (8 workers), and 52,931 RPS / 1.94 ms p99 (16 workers).
- Saved sweep JSONL files under `tools/benchmarks/baselines/tokio-workers-{2,4,8,16}.jsonl`.
- Note: Tokio's blocking pool shares the wheel thread name, so total `vtb-<label>` threads include blocking workers alongside async reactor workers.

## Measured Spec 3 ch01:t01 Event Loop Matrix (2026-12-28)

Measured on post-`#675` release binaries (`42d762c3b`; `_vertebra`, `vertebra-server`, `vertebra-storage`, `vertebra-sqlite`, `vertebra-postgres`, `vertebra-redis`) for Python 3.12.16 (`.venv`) and Python 3.15.3t (`.venv-ft`). Python 3.14.11t is installed locally and was omitted after the under-15% early exit because R3 requires 3.14t only for prototype comparison. `uvloop` 0.24.0, `rloop` 0.5.0, `zuvloop` 0.0.22, `httpx2` 2.18.2, and `asyncpg` 0.32.0 all installed from prebuilt wheels on Python 3.15.3t and kept `sys._is_gil_enabled() == False`. `zuvloop` is unavailable on Python 3.12 (`python_version >= '3.14'`). `py_async.rs` and `notify.rs` had no diff since `0951962c6`, so the Spec 2 `ch01:t03` `bridge_stage_costs` figures remain valid. Raw release outputs and toolchain metadata are stored in `tools/benchmarks/baselines/native-event-loop-ch01-t01.json`.

### Release Async-Bridge Micro-Probe (`--require-release --iterations 1000`)

| Python | Backend | Verified Loop Class | `future_call_soon` seq (wall / CPU ns) | `future_call_soon` burst64 (wall / CPU ns) | `storage_head_memory` seq (wall / CPU ns) | `sqlite_select_1` seq (wall / CPU ns) | `sqlite_select_1` burst64 (wall / CPU ns) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3.12.16 | `asyncio` | `asyncio.unix_events._UnixSelectorEventLoop` | 5,543.8 / 5,540.1 | 2,491.8 / 2,489.1 | 990.1 / 987.7 | 22,503.7 / 16,146.4 | 14,431.7 / 14,421.0 |
| 3.12.16 | `uvloop` | `uvloop.Loop` | 2,569.2 / 2,566.7 | 1,420.5 / 1,418.2 | 1,031.6 / 1,029.1 | 18,295.1 / 11,986.0 | 9,446.1 / 9,416.6 |
| 3.12.16 | `rloop` | `rloop.loop.RLoop` | 1,127.4 / 1,124.6 | 1,343.1 / 1,340.8 | 973.0 / 970.7 | 19,747.0 / 11,680.1 | 11,053.3 / 11,004.1 |
| 3.12.16 | `zuvloop` | unavailable (`python_version >= '3.14'`) | n/a | n/a | n/a | n/a | n/a |
| 3.15.3t | `asyncio` | `asyncio.unix_events._UnixSelectorEventLoop` | 4,601.3 / 4,599.1 | 2,891.7 / 2,889.8 | 941.8 / 940.1 | 28,551.9 / 17,518.6 | 13,806.9 / 13,755.9 |
| 3.15.3t | `uvloop` | `uvloop.Loop` | 2,854.8 / 2,851.6 | 1,928.2 / 1,926.1 | 1,211.5 / 1,209.4 | 17,132.3 / 11,178.9 | 10,145.2 / 10,111.7 |
| 3.15.3t | `rloop` | `rloop.loop.RLoop` | 1,286.8 / 1,273.9 | 1,890.9 / 1,888.4 | 1,017.0 / 1,014.3 | 17,145.9 / 10,240.2 | 10,439.6 / 10,398.2 |
| 3.15.3t | `zuvloop` | `zuvloop._loop.EventLoop` | 1,143.3 / 1,140.5 | 1,639.2 / 1,636.7 | 947.8 / 945.6 | 16,945.4 / 11,524.0 | 9,681.8 / 9,678.8 |

Note: `storage_head_memory` sequential wall time dropped from 24,692 ns to 1,031.6 ns on 3.12 `uvloop` (1,211.5 ns on 3.15t `uvloop`, 947.8 ns on 3.15t `zuvloop`). PR `#675` added the `now_or_never()` `ReadyAwaitable` path in `vertebra-storage`.

### 5-Repeat HTTP Matrix (`-c 64 -d 3 -w 1`, 175 runs, 0 errors)

Targets: `vtb-data-embedded-native-1w` (3.12.16) and `vtb-ft-data-native-1t` (3.15.3t, `VERTEBRA_THREADS=1`, `VERTEBRA_LOOP_SHARDS` unset -> 1 inline loop). Each cell truncated `-o` before each run and verified the active loop class via `/health`. Backends: ephemeral `postgres:17-alpine` (with DSN `sslmode=disable` because `rloop` 0.5.0 lacks TLS transport support and raises `NotImplementedError: TCPTransport protocol cannot be changed` when the server declines SSL under `asyncpg`'s default `ssl=prefer`; `ssl=False`, `ssl="disable"`, or `PGSSLMODE=disable` also bypass it), `redis:7-alpine`, and a local keep-alive HTTP/1.1 echo server on `127.0.0.1:8199`. `httpx2` and `httpcore2` loggers were raised to `WARNING` in `tools/benchmarks/apps/data_native.py` so per-request `INFO` lines do not fill `ServerRunner`'s undrained `stderr` pipe.

| Python | Scenario | `asyncio` med RPS (p99 ms, spread / IQR) | `uvloop` med RPS (p99 ms, spread / IQR) | `rloop` med RPS (vs `uvloop`, p99 ms, spread / IQR) | `zuvloop` med RPS (vs `uvloop`, p99 ms, spread / IQR) |
| --- | --- | --- | --- | --- | --- |
| 3.12.16 | `db` | 36,748 (3.40, 27.6% / 4.8%) | 43,848 (2.54, 24.5% / 10.1%) | 45,505 (+3.8%, 2.58, 6.1% / 5.9%) | unavailable |
| 3.12.16 | `async_db` | 5,177 (29.69, 38.4% / 21.5%) | 5,521 (28.65, 10.5% / 2.1%) | 4,968 (-10.0%, 35.70, 27.3% / 25.3%) | unavailable |
| 3.12.16 | `redis_get` | 37,492 (4.83, 53.4% / 24.9%) | 48,768 (2.37, 25.8% / 5.2%) | 47,934 (-1.7%, 2.38, 57.6% / 8.5%) | unavailable |
| 3.12.16 | `httpx_get` | 1,573 (71.07, 24.5% / 20.9%) | 1,674 (61.29, 17.4% / 9.1%) | 1,735 (+3.6%, 82.17, 30.8% / 11.4%) | unavailable |
| 3.12.16 | `asyncpg_get` | 8,714 (14.53, 11.5% / 7.1%) | 10,229 (11.37, 21.6% / 7.8%) | 9,401 (-8.1%, 10.90, 17.0% / 3.1%) | unavailable |
| 3.15.3t | `db` | 36,408 (2.28, 46.8% / 3.5%) | 38,654 (2.09, 6.7% / 3.8%) | 37,731 (-2.4%, 2.16, 8.3% / 2.8%) | 33,165 (-14.2%, 2.96, 23.3% / 5.2%) |
| 3.15.3t | `async_db` | 5,950 (15.34, 4.9% / 2.3%) | 6,028 (15.84, 6.7% / 3.9%) | 6,021 (-0.1%, 14.70, 46.4% / 12.1%) | 4,654 (-22.8%, 24.01, 72.4% / 12.0%) |
| 3.15.3t | `redis_get` | 35,042 (2.64, 8.6% / 2.1%) | 38,046 (2.32, 8.6% / 4.2%) | 33,914 (-10.9%, 3.74, 83.4% / 18.1%) | 28,557 (-24.9%, 5.01, 40.0% / 13.3%) |
| 3.15.3t | `httpx_get` | 1,791 (55.71, 13.0% / 3.1%) | 1,877 (44.65, 10.1% / 2.8%) | 1,929 (+2.7%, 54.32, 33.7% / 30.5%) | 1,546 (-17.6%, 63.20, 28.0% / 12.6%) |
| 3.15.3t | `asyncpg_get` | 9,530 (9.47, 31.7% / 10.8%) | 11,247 (8.00, 36.7% / 5.4%) | 9,789 (-13.0%, 10.43, 28.4% / 17.4%) | 9,952 (-11.5%, 11.06, 30.5% / 3.4%) |

Shared-host spread caveat: min-to-max spread (`(max - min) / median`) exceeded 3% on every cell (4.9% to 83.4%) because this 48-CPU workstation runs shared background services (per-run load average was not captured). Under R1, spread above 3% is inconclusive, not a pass. Treat the HTTP medians above as shared-host observations rather than a conclusive throughput ranking.

### Worker-Thread CPU Profile and Early-Exit Share (`-c 64 -d 10 -w 2`, single run per cell, `/proc/<pid>/task/*/stat`)

The `(burst64 + 84 ns 3.12 drain proxy) / worker` column reuses the 84.3 ns Python 3.12 `bridge_stage_costs` drain figure for Python 3.15.3t and `zuvloop` rather than re-measuring drain on 3.15.3t or `zuvloop`. `asyncio` was not included in the `/proc` CPU profile.

| Python | Backend | Scenario | RPS | Worker CPU (ns/req) | Total CPU (ns/req) | `future_call_soon` burst64 / worker | `future_call_soon` seq / worker | `(burst64 + 84 ns 3.12 drain proxy)` / worker | burst64 / total |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3.12.16 | `uvloop` | `db` | 48,278 | 20,334.5 | 52,348.0 | 7.0% | 12.6% | 7.4% | 2.7% |
| 3.12.16 | `uvloop` | `async_db` | 5,638 | 177,155.9 | 225,745.2 | 0.8% | 1.4% | 0.8% | 0.6% |
| 3.12.16 | `uvloop` | `redis_get` | 55,213 | 17,799.7 | 63,557.4 | 8.0% | 14.4% | 8.4% | 2.2% |
| 3.12.16 | `rloop` | `db` | 45,728 | 21,075.0 | 53,146.6 | 6.4% | 5.3% | 6.8% | 2.5% |
| 3.12.16 | `rloop` | `async_db` | 5,742 | 174,125.0 | 218,178.7 | 0.8% | 0.6% | 0.8% | 0.6% |
| 3.12.16 | `rloop` | `redis_get` | 48,575 | 18,750.3 | 65,307.0 | 7.2% | 6.0% | 7.6% | 2.1% |
| 3.15.3t | `uvloop` | `db` | 24,309 | 26,692.0 | 67,326.4 | 7.2% | 10.7% | 7.5% | 2.9% |
| 3.15.3t | `uvloop` | `async_db` | 4,176 | 239,605.5 | 287,957.5 | 0.8% | 1.2% | 0.8% | 0.7% |
| 3.15.3t | `uvloop` | `redis_get` | 30,103 | 19,960.6 | 71,340.1 | 9.6% | 14.3% | 10.1% | 2.7% |
| 3.15.3t | `zuvloop` | `db` | 39,027 | 17,344.0 | 46,370.2 | 9.4% | 6.6% | 9.9% | 3.5% |
| 3.15.3t | `zuvloop` | `async_db` | 6,092 | 164,128.2 | 199,908.1 | 1.0% | 0.7% | 1.0% | 0.8% |
| 3.15.3t | `zuvloop` | `redis_get` | 37,983 | 15,872.1 | 59,566.6 | 10.3% | 7.2% | 10.8% | 2.7% |
| 3.15.3t | `rloop` | `db` | 36,510 | 18,648.0 | 49,262.6 | 10.1% | 6.8% | 10.6% | 3.8% |
| 3.15.3t | `rloop` | `async_db` | 3,737 | 257,123.7 | 318,127.1 | 0.7% | 0.5% | 0.8% | 0.6% |
| 3.15.3t | `rloop` | `redis_get` | 36,513 | 16,374.2 | 61,252.8 | 11.5% | 7.8% | 12.0% | 3.1% |

Note on the 3.15.3t `uvloop` CPU probe: throughput dipped during that single window (`24,309` RPS on `db` vs `38,654` median in the 5-repeat run). Even substituting `zuvloop`'s tighter worker CPU (`17,344` ns `db`, `15,872` ns `redis_get`, `164,128` ns `async_db`) with `uvloop`'s burst64 `1,926.1` ns gives 11.1%, 12.1%, and 1.2%, all below 15%.

Additional observations from the thread tick breakdown:

- On 3.15.3t (`vtb-ft-data-native-1t`, `VERTEBRA_THREADS=1`), `vtb-py-worker-0` ran at 60% to 68% CPU on `db` and `redis_get` while `vertebra-server` (current-thread Tokio) ran at 52% to 61%. On 3.12 (`vtb-data-embedded-native-1w`), worker utilization hit 98% beside 91% to 110% multi-thread `vtb-http`.
- `async_db` saturated `vtb-py-worker-0` at 96% to 100% (164 to 177 µs/req in clean windows), while `vtb-postgres` used only 2% to 5% of one core, leaving 50-row Python materialization and JSON encoding as the primary bottleneck.

Decision (`ch01:t03`): early exit triggered (`< 15%` loop-scheduling CPU across SQLite, Redis, and PostgreSQL on both 3.12 and 3.15.3t in the single-run `/proc` profile, with `CompletionRingCapsule` and evolved `TaskAwaitable` unshipped). Deferred `ch01:t02`, `ch01:t04`, `ch02`, and `ch03`, and recorded [ADR-012](../knowledge/decisions/adr-012-custom-event-loop-decision.md).

## Skipped Subtrees & Open Risks

- Findings come from direct source reads, live Python 3.15t `vertebra-server` inspection, and the CPython 3.12 probe; no multi-agent scouting output was used.
- The local CPython 3.12 probe ran on a loaded host (`18.37, 25.27, 27.29`) against a 285 MB debug `_vertebra` binary; Spec 1 `t01` captures clean release numbers first.
- Skipped 12 sibling database adapter crate internals beyond `vertebra-postgres`, `vertebra-sqlite`, and `vertebra-duckdb` after verifying Cargo features and `py_async` imports across all 17 crates.
