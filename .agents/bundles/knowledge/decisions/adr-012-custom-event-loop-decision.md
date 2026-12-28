---
type: Decision
title: 'ADR-012: Keep External Asyncio Event Loops and Defer a Custom Loop'
description: Do not build a custom Rust asyncio event loop or publish a vertebra-loop PyPI package while loop scheduling stays under 15% of per-request worker CPU.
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
  at: '2026-12-28T00:50:00Z'
  commit: 53c05ed27
sources:
- id: research-dossier
  resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
  title: Custom Rust Event Loop vs Runtime Bridge Unification
- id: concurrency-loops
  resource: repo:src/py/vertebra/utils/concurrency/_loops.py::create_event_loop
  title: Event loop backend discovery and selection
- id: py-async-bridge
  resource: repo:src/rs/vertebra-core/src/py_async.rs::PendingCompletion
  title: Per-extension Tokio runtime and asyncio completion bridge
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
- Vertebra does not ship a custom Rust `asyncio` event loop or a `vertebra-loop` PyPI package. Release measurements triggered the under-15% early exit for the custom-loop decision [^research-dossier].
- On Python 3.12 (`uvloop` 0.24.0), burst64 `future_call_soon` is 0.8% to 8.0% of worker-thread CPU per HTTP request. On Python 3.15t (`uvloop` 0.24.0 and `zuvloop` 0.0.22), it is 0.8% to 10.3%. That is 0.7% to 3.5% of total server CPU on 3.15t, or 0.6% to 3.5% across both versions [^research-dossier].
- `auto` probes `winloop`, `zuvloop`, then `asyncio` on Windows, and `uvloop`, `zuvloop`, `rloop`, then `asyncio` on POSIX whenever a higher-priority backend is absent or quarantined. Explicit overrides, including `module:factory`, remain available through `VERTEBRA_LOOP` or `--loop` [^concurrency-loops].
- No prototype files or `proto-loop` Cargo features were added to the repository, and the planned production-loop and multi-platform rollout phases remain unimplemented [^research-dossier].
<!-- truth: end -->

## Context

Each of Vertebra's 16 async-capable PyO3 `cdylib` wheels owns its own Tokio runtime and completion queue under ADR-004 [^adr-004][^py-async-bridge]. Non-suspending HTTP routes bypass Python task scheduling through `PyIter_Send` batch stepping. Earlier specs fixed free-threaded loop fan-out (`193` to `4` threads at 4 workers), right-sized per-wheel Tokio runtimes (`clamp(2, 4)` async-IO workers, `1` for SQLite and DuckDB), and added `ReadyAwaitable` reads in `vertebra-storage`. `native-event-loop` then checked whether a custom Rust `#[pyclass]` event loop would still justify its maintenance cost [^research-dossier].

Both `CompletionRingCapsule` and the evolved `TaskAwaitable` future protocol remain deferred after `bridge_stage_costs`. Loop-thread drain measured 3.0% to 7.0% sequentially (0.6% to 1.4% burst64), and allocation measured 1.7% to 5.8% sequentially (up to 8.2% burst64). `py_async.rs` and `notify.rs` are unchanged since that profile (`0951962c6`) [^research-dossier][^py-async-bridge].

## Decision

Stop after the release baseline and keep external `asyncio` loops. Do not build `proto_loop.rs`, do not add a `proto-loop` Cargo feature, and do not publish a `vertebra-loop` package on PyPI [^research-dossier].

Release benchmarks on 2026-12-28 ran on Python 3.12.16 and 3.15.3t at concurrency 64 with 5 repeats per cell (175 HTTP runs, 0 errors). Startup and `/health` verified the active loop class on `data_native.py` [^data-native-bench][^research-dossier]:

- Python 3.12 (`uvloop` 0.24.0; `zuvloop` requires Python 3.14 or newer): burst64 `future_call_soon` CPU is 1,418 ns. That is 7.0% of worker-thread CPU on SQLite `/db` (20.3 µs/req), 8.0% on Redis `/redis-get` (17.8 µs/req), and 0.8% on PostgreSQL `/async-db` (177.2 µs/req). Adding the 84.3 ns burst64 drain keeps every route at 0.8% to 8.4%. Substituting the sequential probe (2,567 ns) stays at 12.6%, 14.4%, and 1.4% [^research-dossier].
- Python 3.15t (`uvloop` 0.24.0 and `zuvloop` 0.0.22; all tested wheels keep `gil_enabled=False`): on the shared host, `uvloop` posted higher 5-repeat HTTP medians than `zuvloop` on every route (`db` 38.7k, `async_db` 6.0k, `redis_get` 38.0k, `httpx_get` 1.9k, `asyncpg_get` 11.2k RPS). `zuvloop` trailed by 11.5% to 24.9% in those medians despite leading `future_call_soon` (1,141 ns sequential, 1,637 ns burst64). Because every HTTP cell exceeded the 3% repeat-spread limit, those median gaps are inconclusive for throughput ranking. Burst64 share is 7.2% to 9.6% on `uvloop` and 9.4% to 10.3% on `zuvloop`, with PostgreSQL at 0.8% to 1.0%. Pairing `uvloop` burst64 with `zuvloop`'s 15.9 to 17.3 µs worker CPU stays at 11.1% to 12.1% [^research-dossier].
- Same-boundary Rust reference (`rloop` 0.5.0): `rloop` uses a compiled PyO3 `#[pyclass]` loop over the same `eventfd` boundary proposed for `proto_loop.rs`. It cuts sequential `future_call_soon` by 56% on 3.12 (1,125 vs 2,567 ns). Observed shared-host HTTP medians shifted by at most +3.8% on 3.12 (`db`) and +2.7% on 3.15t (`httpx_get`), and trailed `uvloop` on Redis (`-1.7%`, `-10.9%`) and `asyncpg_get` (`-8.1%`, `-13.0%`). `rloop` 0.5.0 also lacks `start_tls` and `create_connection(ssl=...)` TLS support, raising `NotImplementedError: TCPTransport protocol cannot be changed` when the server declines SSL under `asyncpg`'s default `ssl=prefer` and bare `NotImplementedError` when TLS is attempted. Use DSN `sslmode=disable` (or `ssl=False`, `ssl="disable"`, or `PGSSLMODE=disable`) with `asyncpg` on `rloop` [^research-dossier].

Because the 48-CPU workstation shared load with background services during the 15-minute matrix, min-to-max spread across the 5 repeats exceeded 3% on every HTTP cell (4.9% to 83.4% overall; IQR was 2.1% to 10.1% for `uvloop`). Under the 3% repeat-spread rule, spread above 3% is inconclusive. The `/proc` worker-thread CPU profile was also a single 10-second run per cell. All measured worker-thread CPU-per-request ratios stayed below 15% across tested routes, including when pairing 3.15t `uvloop` burst64 with `zuvloop`'s lower worker CPU. Waiving the 3% repeat-spread rule or rerunning on an isolated host stays open for owner confirmation [^research-dossier].

## Alternatives Rejected

- **Build `proto_loop.rs` and `vertebra-loop` now**: Rejected. Without `CompletionRingCapsule`, a custom Rust loop shares `rloop`'s `eventfd` ceiling while requiring maintenance of `epoll`, `kqueue`, IOCP, socket transports, TLS upgrade hooks, signals, fork handling, and free-threaded CPython ABI compatibility.
- **Switch `auto` from `uvloop` to `zuvloop` or `rloop`**: Rejected. `zuvloop` 0.0.22 recorded lower shared-host medians than `uvloop` 0.24.0 across all 5 HTTP routes on 3.15t (inconclusive under the 3% spread rule) and rejects `setattr("close")`. `rloop` 0.5.0 lacks `TCPTransport.set_protocol` and TLS transport support for default `asyncpg` connections.
- **Adopt a non-`asyncio` runtime**: Rejected. Breaking the `asyncio` contract drops compatibility with ASGI frameworks, SQLAlchemy, SQLSpec, `httpx2`, and `asyncpg`.

## Consequences

- `uvloop` remains the preferred POSIX loop backend, with zero new PyPI packages and zero added Rust surface in `vertebra-py` or `vertebra-http` [^concurrency-loops].
- Future work should target larger measured costs first. On single-thread 3.15t (`vtb-ft-data-native-1t`), `vtb-py-worker-0` ran at 60% to 68% CPU on `db` and `redis_get`, while current-thread Tokio (`vertebra-server`) ran at 52% to 61%. On `async_db`, Python 50-row materialization and encoding took 164 to 177 µs/req on the worker thread [^research-dossier].
- Revisit this decision only if:
  1. `CompletionRingCapsule` and the evolved `TaskAwaitable` future protocol ship and remove per-await `Future` and `eventfd` overhead, or
  2. A release profile on an isolated, pinned host (run-to-run spread at or below 3%) shows loop-scheduling CPU at or above 15% of worker-thread CPU on SQLite, Redis, or PostgreSQL under the best of `uvloop` and `zuvloop`, or
  3. `uvloop` drops free-threaded CPython or platform support.
- If revisited and approved, ship the loop inside `vertebra-core` (`vertebra._vertebra`) by default so it shares `BatchBridge` with zero extra PyPI package. Split out `vertebra-loop` only if wheel size, platform build constraints, or standalone installs require it, using the `0.0.1a0` token bootstrap from `packaging-and-pgo.md` before attaching the shared `release.yaml` `pypi` Trusted Publisher [^packaging-pgo].

[^research-dossier]: `.agents/bundles/research/custom_event_loop_20261223.md` — Custom Rust Event Loop vs Runtime Bridge Unification.
[^concurrency-loops]: `src/py/vertebra/utils/concurrency/_loops.py::create_event_loop` — Event loop backend discovery and selection.
[^py-async-bridge]: `src/rs/vertebra-core/src/py_async.rs::PendingCompletion` — Per-extension Tokio runtime and asyncio completion bridge.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Optional Driver Wheels and Shared-Memory Ownership.
[^packaging-pgo]: `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` — Packaging, release workflow, and PyPI Trusted Publisher bootstrap.
[^data-native-bench]: `tools/benchmarks/apps/data_native.py::create_native_data_app` — Native data benchmark application with loop verification.
