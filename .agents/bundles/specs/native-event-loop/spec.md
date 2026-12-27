---
type: Spec
kind: Spec
parent_prd: native-async-runtime
flow_id: native-event-loop
title: "Native event loop"
description: "Benchmark asyncio, uvloop, rloop, and zuvloop with a <15% early exit, then run a compiled PyO3 #[pyclass] Linux event-loop prototype forwarded through vertebra-http with explicit go/no-go thresholds."
status: stable
state: planned
has_chapters: true
chapters:
  - ch01-prototype-and-decision
  - ch02-production-loop
  - ch03-platforms-and-rollout
current_chapter: ch01-prototype-and-decision
current_task: "native-event-loop:ch01:t01"
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - event-loop
  - benchmarks
  - prototype
sources:
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Custom Rust event loop vs runtime bridge research dossier"
  - id: parent-prd
    resource: repo:.agents/bundles/specs/native-async-runtime/spec.md
    title: "Parent PRD: Native async runtime"
  - id: concurrency-loops
    resource: repo:src/py/vertebra/utils/concurrency/_loops.py::register_loop_backend
    title: "Pluggable event loop backend registration and VERTEBRA_LOOP selector"
  - id: micro-bench
    resource: repo:tools/benchmarks/micro.py
    title: "Micro-benchmark runner"
---

# Native event loop

<!-- truth: start -->
- Child spec 3 of `native-async-runtime`. Prerequisites `free-threaded-worker-loops` (archived, including the `--loop` CLI fix) and `native-completion-bridge` (`ch01-runtime-footprint`, completed) are satisfied; `ch01-prototype-and-decision` is `pending` behind `runtime-perf-di-and-litestar3:ch01`.[^parent-prd][^research-dossier]
- Early exit before prototyping: if `bridge_stage_costs` plus `asyncio`, `uvloop`, `rloop`, and `zuvloop` baselines show loop scheduling under 15% of per-request CPU on sqlite, Redis, and Postgres, skip `t02` and `t04` and write the "no custom loop" ADR directly.
- If a prototype proceeds, build a compiled Rust `#[pyclass]` base class (mirroring `rloop`'s `class RLoop(_rloop.EventLoop, asyncio.AbstractEventLoop)`) with `proto-loop` forwarded through `src/rs/vertebra-http/Cargo.toml`, NOT a Python `SelectorEventLoop` subclass.
- Each wheel's completion queue is private, so a loop in `_vertebra` directly polls only registered eventfds (plus `BatchBridge` via single-owner reader dispatch without claiming a second `ConsumerSlotGuard`) unless `CompletionRingCapsule` ships.
<!-- truth: end -->

## 1. Specification, Context & Provenance

This specification is child spec 3 under `parent_prd: native-async-runtime`.[^parent-prd]
The local CPython 3.12 probe measured `uvloop` loop-only scheduling at 2.8 to 3.4 microseconds (`rloop` at 2.0 to 3.1 microseconds).

Under `uvloop`, `storage.head` takes 19 to 57 microseconds wall. On `sqlite SELECT 1`, `uvloop` takes 27 to 46 microseconds of loop-thread CPU (`rloop` takes 27 to 48 microseconds).[^research-dossier]

Because Python-level overrides on `SelectorEventLoop` add frame and FFI overhead on every `call_soon`, any prototype must use a compiled PyO3 `#[pyclass]` base class so the decision is fair.

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (`asyncio`, `uvloop`, `rloop`, and `zuvloop` baseline + early exit, `ch01:t01`)**: Build FT adapter wheels, install `uvloop`, `rloop`, and `zuvloop` into `.venv-ft` (recording any unavailable wheels plainly), and start a managed local loopback echo server (`VTB_BENCH_UPSTREAM_URL`). Assert the active loop class at startup (relying on Spec 1 `t04`'s fixed `--loop`) and truncate `-o` before each run. Capture >= 5 repeated release runs per DB backend across sqlite, Postgres, Redis, `/httpx-get` (`httpx2`), and `/asyncpg-get` on Python 3.12 (`vtb-data-embedded-native-1w`) and 3.15t (`vtb-ft-data-native-1t`; include 3.14t when available for R3). Spread > 3% is inconclusive. Exit early to `t03` if loop-scheduling CPU under the best of `uvloop` and `zuvloop` is under 15% on sqlite, Redis, and Postgres, and neither `CompletionRingCapsule` nor evolved `TaskAwaitable` has shipped. Write the "no custom loop" ADR directly without building `t02` or `t04`.[^micro-bench]
- **R2 (Compiled Rust `#[pyclass]` prototype, `ch01:t02` and `ch01:t04`)**: Run only if `t01` meets or exceeds the 15% threshold. Compile a Linux-only Rust `#[pyclass]` loop base class in `src/rs/vertebra-py/src/proto_loop.rs` behind default-off Cargo feature `proto-loop`, forwarded in `src/rs/vertebra-http/Cargo.toml` (`proto-loop = ["_vertebra?/proto-loop"]`) so embedded `vertebra-server` never shadows it. Keeping `BatchBridge` on `eventfd` without `CompletionRingCapsule` matches `rloop`'s boundary, which trailed `uvloop` by 20% on burst64 and gained only 5.4% on `storage_head_memory` sequential wall time. Implement `run_forever`, `call_soon`, `call_soon_threadsafe`, `call_later`, `call_at`, `add_reader`, `remove_reader`, `add_writer`, `remove_writer`, `_add_callback`, `_add_callback_signalsafe`, `close`, and `Handle` with `PyObject_Vectorcall` and `contextvars.Context` capture directly in Rust. Keep single ownership of `BatchBridge` wakeups (dispatching the registered `notify_fd` reader callback directly without claiming a second `ConsumerSlotGuard` or mutating `sleeping`). Delegate cold protocols (`ssl.SSLContext` MemoryBIO, UDS, datagrams, subprocesses) in thin `tools/benchmarks/proto_loop.py` (`class ProtoLoop(_proto_loop.ProtoEventLoop, asyncio.AbstractEventLoop)`), loaded only via `register_loop_backend` or `VERTEBRA_LOOP=module:factory`.[^concurrency-loops]
- **R3 (Go/no-go decision rule, `ch01:t03`)**: Advance past `ch01-prototype-and-decision` only if ALL hold against the best of `uvloop` and `zuvloop` (with spread <= 3%):
  - At least 15% higher throughput on at least 2 of sqlite, Redis, and Postgres routes at concurrency 64 on both Python 3.12 and 3.14t.
  - No server scenario loses more than 3% throughput or more than 5% p99 latency.
  - Cold-path `httpx2` and `asyncpg` run with zero deadlocks or errors in `ch01` (with <= 3% throughput parity checked in `ch02` once native socket transports exist).
  - Otherwise record a "no custom loop" ADR (`adr-012` or next free number), delete `proto_loop.rs`, revert `#[cfg(feature = "proto-loop")]` wiring in `src/rs/vertebra-py/src/lib.rs`, remove `proto-loop` features in both `vertebra-py/Cargo.toml` and `vertebra-http/Cargo.toml`, delete `test_proto_loop.py` and `proto_loop.py`, and archive `ch02` and `ch03`.
- **R4 (Production loop, waits on measurements)**: Only if R3 passes, promote `ch02-production-loop` covering native socket transports (`httpx2`/`asyncpg` <= 3% check), signals, debug mode, fork, `current_task`/call-graph, and the CPython `asyncio` test subset.
- **R5 (Platforms and rollout, waits on measurements)**: Only after `ch02` finishes, promote `ch03-platforms-and-rollout` covering macOS, Windows, wheels, `--loop` choice, docs, and telemetry. If `ch01` passes, default to shipping inside `vertebra-core` (`vertebra._vertebra`) with zero new PyPI package. Create and publish `vertebra-loop` on PyPI only if wheel size, platform build constraints, or standalone non-Vertebra installs require a split. Reuse the `0.0.1a0` Trusted Publisher bootstrap in `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` before cutting releases through `release.yaml`. Because PyPI Pending Publishers cannot reuse the already-registered monorepo workflow tuple, publish `0.0.1a0` with a temporary token, attach the shared `cofin/vertebra` `release.yaml` `pypi` Trusted Publisher, yank `0.0.1a0`, and revoke the token. As a separate `cdylib`, `vertebra-loop` cannot share `BatchBridge` directly without `eventfd` or a `#[repr(C)]` capsule (ADR-004). `auto` never selects the custom loop until a separate decision.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Compiled Rust `#[pyclass]` base class (`proto-loop` forwarded via `vertebra-http`) + cold protocol delegation | High: zero Python frames on `call_soon`/`_run_once` while reusing stdlib TLS/subprocess | High: isolated default-off feature + opt-in module | Low: zero default backend changes | Chosen (if early-exit passes) |
| Python `SelectorEventLoop` subclass overriding `call_soon`/`_run_once` | Low: Python frame + FFI overhead guarantees false negative vs `uvloop`/`zuvloop` | Medium | Low | Rejected |
| Full `AbstractEventLoop` from scratch | High if finished, very high upfront cost | Low: rewrites TLS, `SIGCHLD`, UDP, Windows pipes | High | Rejected |

### Non-Goals

- Changing the default `auto` loop backend during this spec.
- Building a non-`asyncio` runtime (such as a `tonio`-style scheduler).
- Directly polling private storage or DB wheel completion queues without `CompletionRingCapsule`.

### Failure Modes

- Embedded `vertebra-server` statically linking `vertebra-py` shadows `maturin develop --features proto-loop`; prevented by forwarding `proto-loop` in `src/rs/vertebra-http/Cargo.toml` and rebuilding `vertebra-server`.
- Missing `_add_writer`/`_remove_writer`/`_remove_reader`/`close` deadlocks TCP/TLS or leaks FDs; prevented by implementing the full selector and callback lifecycle in `t02` and verifying `EPOLLOUT`, FD reuse, and `close()` cleanup in `test_proto_loop.py`.
- Double-registering `BatchBridge` `notify_fd` or claiming a second `ConsumerSlotGuard` starves sibling threads; prevented by single-owner reader dispatch.

## 3. Documentation & OKF Knowledge Plan

- Write either a "go" or "no custom loop" ADR (`adr-012-custom-event-loop-decision.md` or next free number) at the end of `ch01:t03`.
- Update `.agents/bundles/research/custom_event_loop_20261223.md` with the `zuvloop` vs `uvloop` vs prototype benchmark tables.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Chapter / Task | Verification |
| --- | --- | --- |
| R1 | `ch01:t01` | Release benchmark matrix (>=5 runs/cell) + `< 15%` early-exit check |
| R2 | `ch01:t02`, `ch01:t04` | `test_proto_loop.py` (`EPOLLOUT`, FD reuse, `ContextVar`, `close`, TLS, subprocess) |
| R3 | `ch01:t03` | Go/no-go ADR + cleanup of all 5 prototype artifacts on no-go |
| R4 | `ch02-production-loop` (`ch02:t01`) | Empirical check + native transports + CPython asyncio subset |
| R5 | `ch03-platforms-and-rollout` (`ch03:t01`) | Empirical check + platform wheel matrix |

## 5. Implementation Plan

- [ ] ch01-prototype-and-decision: Benchmark `asyncio`, `uvloop`, `rloop`, and `zuvloop` with early exit (`t01`), build compiled Rust `#[pyclass]` prototype (`t02`, `t04`), and decide go/no-go (`t03`) (chapters/ch01-prototype-and-decision/spec.md)
- [ ] ch02-production-loop: Native socket transports, signals, fork, debug mode, and asyncio test subset (waits on measurements) (chapters/ch02-production-loop/spec.md)
- [ ] ch03-platforms-and-rollout: macOS, Windows, wheels, `--loop` option, docs, and telemetry (waits on measurements) (chapters/ch03-platforms-and-rollout/spec.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `stable` (`plan_revision: 2`). Cross-spec prerequisites `free-threaded-worker-loops` (archived) and `native-completion-bridge` (`ch01-runtime-footprint`, completed) are satisfied. `ch01:t01` is `pending` and sequenced after `runtime-perf-di-and-litestar3:ch01` runtime hot-path fixes.
- `ch02-production-loop` and `ch03-platforms-and-rollout` stay `empirical_dependent`.
