---
type: Decision
title: 'ADR-012: Keep External Asyncio Event Loops and Defer a Custom Loop'
description: Keep external asyncio event loops without shipping a vertebra-loop package, while removing per-request task, Future, task-factory, and blocking-wakeup costs around the loop.
status: stable
tags:
- decisions
- adr
- event-loop
- runtime
- benchmarks
- free-threaded
generated:
  by: agent:antigravity
  at: '2026-12-28T00:50:00Z'
verified:
- by: agent:antigravity
  at: '2026-12-28T18:15:00Z'
  commit: 167052ec0
- by: agent:antigravity
  at: '2026-12-28T00:50:00Z'
  commit: 53c05ed27
sources:
- id: research-dossier
  resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
  title: Custom Rust Event Loop vs Runtime Bridge Unification
- id: concurrency-loops
  resource: repo:python/vertebra/utils/concurrency/_loops.py::create_event_loop
  title: Event loop backend discovery and selection
- id: py-async-bridge
  resource: repo:crates/vertebra-core/src/py_async/awaitable.rs::TaskAwaitable
  title: Future-free Rust TaskAwaitable and asyncio completion bridge
- id: blocking-lane
  resource: repo:crates/vertebra-core/src/blocking_lane.rs::submit
  title: Shared spin-then-park blocking worker lane for SQLite, DuckDB, and Oracle
- id: request-task
  resource: repo:crates/vertebra-py/src/asgi/request_task.rs::RequestTask
  title: Native Rust request task driving batched HTTP requests from step one
- id: adr-004
  resource: repo:.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
  title: 'ADR-004: Optional Driver Wheels and Shared-Memory Ownership'
- id: packaging-pgo
  resource: repo:.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md
  title: Packaging, release workflow, and PyPI Trusted Publisher bootstrap
- id: data-native-bench
  resource: repo:tools/benchmarks/apps/data_native.py::create_native_data_app
  title: Native data benchmark application with loop verification
---

# ADR-012: Keep External Asyncio Event Loops and Defer a Custom Loop

<!-- truth: start -->
- Vertebra keeps external `asyncio` event loops (`uvloop`, `winloop`, `zuvloop`, `rloop`, and stdlib `asyncio`) and does not ship a custom Rust `asyncio` event loop or `vertebra-loop` PyPI package [^research-dossier][^concurrency-loops].
- On Python 3.12 (`uvloop`) and Python 3.15t (`uvloop` and `zuvloop`), loop scheduling takes 0.8% to 10.3% of worker-thread CPU per HTTP request. That is 0.6% to 3.5% of total server CPU, below the 15% early-exit threshold [^research-dossier].
- Re-review exposed costs that the initial `future_call_soon` probe missed. Real requests also paid for `asyncio.Task` creation, done callbacks, `_fast_shard_task_factory` (~10.8% inclusive CPU on Redis), per-await `asyncio.Future` allocation, and Tokio `spawn_blocking` wakeups (~18% on SQLite). Vertebra now removes these costs around the external loop via `_RequestTask`, Future-free `TaskAwaitable`, and the shared `blocking_lane` [^request-task][^py-async-bridge][^blocking-lane].
- `auto` probes `winloop`, `zuvloop`, then `asyncio` on Windows, and `uvloop`, `zuvloop`, `rloop`, then `asyncio` on POSIX whenever a higher-priority backend is absent or quarantined. Explicit overrides, including `module:factory`, remain available through `VERTEBRA_LOOP` or `--loop` [^concurrency-loops].
- No custom-loop prototype files or `proto-loop` Cargo features were added, and the earlier `native-completion-bridge` and `native-async-runtime` specs are closed as superseded by `hot-path-debloat` [^research-dossier].
<!-- truth: end -->

## Context

Each of Vertebra's 16 async-capable PyO3 `cdylib` wheels owns its own Tokio runtime and completion queue under ADR-004 [^adr-004][^py-async-bridge]. Earlier work fixed free-threaded loop fan-out (`193` to `4` threads at 4 workers), right-sized per-wheel Tokio runtimes (`clamp(2, 4)` async-IO workers, `1` for SQLite and DuckDB), and added `ReadyAwaitable` reads in `vertebra-storage`. `native-event-loop` then measured whether a custom Rust `#[pyclass]` event loop would justify its maintenance cost [^research-dossier].

The initial release probe measured only one `Future` and one `call_soon` callback (`future_call_soon`), finding loop scheduling at 0.8% to 10.3% of worker CPU. Follow-up profiling on `6c2bf6a16` confirmed that libuv/loop scheduling itself stays around 5% to 10% of worker CPU, while the dominant per-request Python overhead sat directly around the loop:

- **Task creation and Python task factory**: Suspended requests created a Python `asyncio.Task` through the shard task factory (`_fast_shard_task_factory` took ~10.8% inclusive worker CPU on Redis `/redis-get`) and attached done callbacks. Running the first step outside a task also left `asyncio.current_task()` as `None`, breaking `asyncio.timeout`, `TaskGroup`, and Starlette or FastAPI HTTP middleware.
- **Per-await `asyncio.Future` allocation**: Every async driver call created a Python `asyncio.Future` and cancel wrapper even though the completion already arrived through `CompletionDrainer`.
- **Blocking worker wakeups**: SQLite, DuckDB, and Oracle routed each call through Tokio `spawn_blocking` plus a global cancellation mutex/map (~18% worker CPU on SQLite `/db`).

## Decision

Keep external `asyncio` event loops and do not build `proto_loop.rs`, a `proto-loop` Cargo feature, or a `vertebra-loop` PyPI package [^research-dossier]. Instead, remove the measured per-request costs around the loop inside Vertebra's existing crates:

1. **Native request task (`_RequestTask`)**: Drive every native, ASGI, and RSGI request inside a native Rust `_RequestTask` (`RequestTaskScope`) from step one, removing Python task-factory hooks and fixing `asyncio.current_task()` for middleware and cancellation scopes [^request-task].
2. **Future-free `TaskAwaitable`**: Implement the `asyncio` Future duck-type protocol directly on `TaskAwaitable` in `vertebra-core/src/py_async/awaitable.rs`, holding outcomes in Rust and resuming `_RequestTask` directly inside `CompletionDrainer` without allocating an `asyncio.Future` per await [^py-async-bridge].
3. **Shared `blocking_lane`**: Route SQLite, DuckDB, and Oracle blocking calls through `vertebra-core/src/blocking_lane.rs` (a bounded worker lane respecting `max_blocking_threads` with a short spin-before-park handoff and pre-start cancellation skip) and replace global cancel maps with per-operation atomics [^blocking-lane].

Interleaved release benchmarks against `6c2bf6a16` (concurrency 64, 0 errors) confirm double-digit gains across Python builds without a custom loop [^data-native-bench]:

| Build (loop, rounds) | SQLite `/db` | SQLite `/async-db` | Redis `/redis-get` | `/hello-async` | `/yield0` |
| --- | --- | --- | --- | --- | --- |
| Python 3.12 (`uvloop`, 5) | +30.1% RPS (-15.5% CPU) | +19.2% RPS (-32.7% CPU) | +19.2% RPS (-4.8% CPU) | +2.9% RPS | +8.9% RPS |
| Python 3.14 (`uvloop`, 3) | +27.6% RPS (-12.8% CPU) | +11.1% RPS (-31.8% CPU) | +24.5% RPS (-7.5% CPU) | +0.6% RPS | +8.9% RPS |
| Python 3.15t (`asyncio`, 3) | +36.9% RPS (-27.2% CPU) | +46.5% RPS (-46.7% CPU) | +26.4% RPS (-12.3% CPU) | +0.9% RPS | +16.4% RPS |

The new `/async-db-json` route (`fetch_json_bytes`) reaches 19,290 RPS on Python 3.12, 18,908 RPS on Python 3.14, and 18,699 RPS on Python 3.15t.

Release loop baselines on 2026-12-28 (Python 3.12.16 and 3.15.3t at concurrency 64, 5 repeats per cell, 175 HTTP runs, 0 errors) remain the reference for external loop selection [^data-native-bench][^research-dossier]:

- Python 3.12 (`uvloop` 0.24.0; `zuvloop` requires Python 3.14 or newer): burst64 `future_call_soon` CPU is 1,418 ns (7.0% of worker CPU on SQLite `/db`, 8.0% on Redis `/redis-get`, 0.8% on PostgreSQL `/async-db`).
- Python 3.15t (`uvloop` 0.24.0 and `zuvloop` 0.0.22; all tested wheels keep `gil_enabled=False`): burst64 share is 7.2% to 9.6% on `uvloop` and 9.4% to 10.3% on `zuvloop`, with PostgreSQL at 0.8% to 1.0%.
- Same-boundary Rust reference (`rloop` 0.5.0): cuts sequential `future_call_soon` by 56% on 3.12 (1,125 vs 2,567 ns) over the same `eventfd` boundary, yet lacks `start_tls` and `create_connection(ssl=...)` TLS support (requiring `sslmode=disable` with `asyncpg`).

## Alternatives Rejected

- **Build `proto_loop.rs` and `vertebra-loop` now**: Rejected. Removing task, `Future`, task-factory, and `spawn_blocking` overhead delivers the bulk of the achievable gain without maintaining `epoll`, `kqueue`, IOCP, socket transports, TLS upgrade hooks, signals, fork handling, and free-threaded CPython ABI compatibility across platforms.
- **Switch `auto` from `uvloop` to `zuvloop` or `rloop`**: Rejected. `zuvloop` 0.0.22 rejects `setattr("close")` and trailed `uvloop` 0.24.0 on shared-host 3.15t medians; `rloop` 0.5.0 lacks TLS transport support for default `asyncpg` connections.
- **Adopt a non-`asyncio` runtime**: Rejected. Breaking the `asyncio` contract drops compatibility with ASGI frameworks, SQLAlchemy, SQLSpec, `httpx2`, and `asyncpg`.

## Consequences

- `uvloop` remains the preferred POSIX loop backend, with zero new PyPI packages and zero custom loop surface in `vertebra-py` or `vertebra-http` [^concurrency-loops].
- `CompletionRingCapsule` remains deferred; `TaskAwaitable` now delivers Future-free completion and direct `_RequestTask` wakeup without cross-`cdylib` runtime handle sharing [^py-async-bridge][^adr-004].
- `native-completion-bridge` and `native-async-runtime` are closed because `hot-path-debloat` delivers the worthwhile parts (`_RequestTask`, Future-free `TaskAwaitable`, and `blocking_lane`) and settles the custom-loop decision.
- Revisit a custom loop only if:
  1. Post-Chapter-2 profiling on an isolated, pinned host (run-to-run spread at or below 3%) shows loop-scheduling CPU alone at or above 15% of worker-thread CPU on SQLite, Redis, or PostgreSQL under the best of `uvloop` and `zuvloop`, or
  2. `uvloop` drops free-threaded CPython or platform support.
- If revisited and approved, ship the loop inside `vertebra-core` (`vertebra._vertebra`) by default so it shares `BatchBridge` with zero extra PyPI package. Split out `vertebra-loop` only if wheel size, platform build constraints, or standalone installs require it, using the `0.0.1a0` token bootstrap from `packaging-and-pgo.md` before attaching the shared `release.yaml` `pypi` Trusted Publisher [^packaging-pgo].

[^research-dossier]: `.agents/bundles/research/custom_event_loop_20261223.md` — Custom Rust Event Loop vs Runtime Bridge Unification.
[^concurrency-loops]: `python/vertebra/utils/concurrency/_loops.py::create_event_loop` — Event loop backend discovery and selection.
[^py-async-bridge]: `crates/vertebra-core/src/py_async/awaitable.rs::TaskAwaitable` — Future-free Rust `TaskAwaitable` and asyncio completion bridge.
[^blocking-lane]: `crates/vertebra-core/src/blocking_lane.rs::submit` — Shared spin-then-park blocking worker lane for SQLite, DuckDB, and Oracle.
[^request-task]: `crates/vertebra-py/src/asgi/request_task.rs::RequestTask` — Native Rust request task driving batched HTTP requests from step one.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Optional Driver Wheels and Shared-Memory Ownership.
[^packaging-pgo]: `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` — Packaging, release workflow, and PyPI Trusted Publisher bootstrap.
[^data-native-bench]: `tools/benchmarks/apps/data_native.py::create_native_data_app` — Native data benchmark application with loop verification.
