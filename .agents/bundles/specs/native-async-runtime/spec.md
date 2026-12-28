---
type: Spec
kind: PRD
flow_id: native-async-runtime
title: "Native async runtime"
description: "Coordinate free-threaded worker loop fixes, per-wheel Tokio runtime right-sizing, and a measurement-checked compiled Rust event loop."
status: stable
state: planned
has_chapters: false
planning_quality: standard
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
current_task: native-async-runtime:t01
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
created_at: "2026-12-23T21:11:47Z"
tags:
  - runtime
  - event-loop
  - free-threaded
  - tokio
sources:
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Custom Rust event loop vs runtime bridge research dossier"
  - id: adr-004
    resource: repo:.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ADR-004: Optional driver wheels and shared-memory ownership"
  - id: adr-012
    resource: repo:.agents/bundles/knowledge/decisions/adr-012-custom-event-loop-decision.md
    title: "ADR-012: Keep External Asyncio Event Loops and Defer a Custom Loop"
  - id: server-main
    resource: repo:src/rs/vertebra-http/src/main.rs::spawn_python_workers
    title: "Embedded Tokio runtime and free-threaded Python worker spawner"
  - id: cli-launch
    resource: repo:src/py/vertebra/cli/launch.py::ServerLaunchEnv
    title: "CLI --loop option default and VERTEBRA_LOOP forwarding"
  - id: batch-bridge
    resource: repo:src/rs/vertebra-core/src/bridge/mod.rs::BatchBridge
    title: "In-process request bridge and wakeup state"
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::PendingCompletion
    title: "Per-extension Tokio runtime and asyncio completion bridge"
  - id: broker-capsule
    resource: repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule
    title: "Cross-cdylib C-ABI vtable capsule pattern"
  - id: gcp-token-capsule
    resource: repo:src/rs/vertebra-core/src/gcp_auth/capsule.rs::GcpTokenCacheCapsule
    title: "Cross-cdylib C-ABI refcounted cache capsule pattern"
  - id: agent-context
    resource: repo:src/py/vertebra/agent/core/context.py::enter_request_task
    title: "Explicit task entry yield on stepped native routes"
---

# Native async runtime

<!-- truth: start -->
- This PRD coordinates three ordered child specs: `free-threaded-worker-loops`, `native-completion-bridge`, and `native-event-loop`.[^research-dossier]
- Before `free-threaded-worker-loops`, live checks on Python 3.15t release `vertebra-server` showed `VERTEBRA_THREADS=4` spawning 193 `vertebra-event-` threads (202 total) and `VERTEBRA_THREADS=1` spawning 48 (50 total). Afterward, those counts dropped to 10 total and 2 total.[^research-dossier]
- `free-threaded-worker-loops` (archived), `native-completion-bridge` (`ch01-runtime-footprint` complete; `t02` deferred on `t03`; `ch02` and `ch03` remain `planned` and `empirical_dependent`), and `native-event-loop` (archived via ADR-012 `< 15%` early exit; `ch01:t01`/`t03` completed, `ch01:t02`/`t04`, `ch02`, and `ch03` deferred) have all run their measurement checks.[^research-dossier][^adr-012]
- Sharing a `tokio::runtime::Handle` across separately linked `cdylib` wheels is rejected as unsound under ADR-004; cross-wheel sharing uses `#[repr(C)]` vtable capsules only. Inside embedded `vertebra-server`, sharing `vertebra-server`'s handle with statically linked `vertebra-py` is safe.[^adr-004][^broker-capsule][^gcp-token-capsule]
- `native-event-loop` triggered the under-15% early exit in ADR-012, keeping external `asyncio` loops and adding no prototype or `vertebra-loop` package. If revisited and approved under ADR-012, any custom loop must use a compiled PyO3 `#[pyclass]` base class rather than a Python `SelectorEventLoop` subclass.[^adr-012][^research-dossier]
<!-- truth: end -->

## 1. Specification, Context & Provenance

Vertebra runs a Python `asyncio` framework over a Rust HTTP server, object storage crate, and 14 native database adapter wheels.[^adr-004]

Each of the 16 async-capable PyO3 `cdylib` wheels links its own `tokio` copy and lazy `SHARED_RUNTIME`. That runtime starts on first async use and registers its own drainer and `Notifier` fd per loop.[^py-async-bridge][^research-dossier]

Live inspection of `src/rs/target-ft/release/vertebra-server` on Python 3.15t (48-CPU Linux host) confirms the free-threaded loop explosion. With `VERTEBRA_THREADS=4`, the process spawns 193 `vertebra-event-` threads (202 total). With `VERTEBRA_THREADS=1`, it spawns 48 `vertebra-event-` threads (50 total).[^server-main][^research-dossier]

Before `free-threaded-worker-loops`, `vtb run`, `vtb dev`, and `litestar run` defaulted `--loop` to `"auto"` and called `.lower()`, clobbering inherited `VERTEBRA_LOOP` overrides and mangling case-sensitive `module:Factory` strings (`e75b06428` switched `--loop` to `None` by default and preserved casing).[^cli-launch]

### Local Bridge Cost Evidence (CPython 3.12)

The probe ran on a 48-CPU Linux host under load average `18.37, 25.27, 27.29` against a 285 MB debug `_vertebra` binary. Treat these figures as relative order-of-magnitude readings only.[^research-dossier]

| Operation | `asyncio` seq | `asyncio` burst64 | `uvloop` seq | `uvloop` burst64 | `rloop` seq | `rloop` burst64 |
| --- | --- | --- | --- | --- | --- | --- |
| `future+call_soon` (wall ns / CPU ns) | 5,147 / 5,146 | 5,617 / 5,617 | 2,784 / 2,784 | 3,403 / 3,403 | 2,006 / 2,006 | 3,078 / 3,078 |
| `run_in_executor(int)` (wall ns / CPU ns) | 68,915 / 39,795 | 32,514 / 21,640 | 36,704 / 24,682 | 21,845 / 17,934 | 34,968 / 22,868 | 20,900 / 16,528 |
| `storage.head` on `memory://` (wall ns / CPU ns) | 79,572 / 59,147 | 21,686 / 21,672 | 56,512 / 42,010 | 18,825 / 18,789 | 62,806 / 43,323 | 20,273 / 20,252 |
| `sqlite SELECT 1` (wall ns / CPU ns) | 64,322 / 49,337 | 37,568 / 33,967 | 97,549 / 46,245 | 34,253 / 26,559 | 77,222 / 48,318 | 37,815 / 27,250 |

After running storage and sqlite workloads, the process held 72 `vtb-core-rt` threads (workers plus blocking pools), 5 `eventpoll` fds, and 4 to 5 `eventfd` fds.[^research-dossier]

Under `uvloop`, loop-only scheduling takes 2.8 to 3.4 microseconds. A `storage.head` await takes 19 to 57 microseconds wall, and `sqlite SELECT 1` takes 27 to 46 microseconds of loop-thread CPU (`rloop` takes 27 to 48 microseconds).[^research-dossier]

## 2. Requirements, Concrete Contracts & Architecture

### Child Specs in Execution Order

| Order | Spec ID | Readiness | Scope |
| --- | --- | --- | --- |
| 1 | `free-threaded-worker-loops` | Completed and archived (`e75b06428`, `7f6da5869`) | Release baselines (`/hello-async`, `/yield0`), GIL-1/FT-N `BatchBridge` wakeups, `loop_shards=1` for all embedded workers (`==1` and `>1`), `vtb run` `--loop` fix, sequenced RAII `contextvars.Context` isolation (`t05`), docs |
| 2 | `native-completion-bridge` | `ch01` completed (`0951962c6`, `5426e6d69`); `t02` deferred on `t03`; `ch02`/`ch03` remain `planned` (`empirical_dependent`) | Profile `bridge_stage_costs` (`--features pyo3`), `configure_runtime` (blocking-only `worker_threads(1)`, `vtb-http` naming, embedded handle sharing), seeded async-IO worker sweep (`clamp(2, 4)`), conditional ring lookup cache; `CompletionRingCapsule` and in-place `TaskAwaitable` future wait on `t03` |
| 3 | `native-event-loop` | Archived via ADR-012 (`e9d0c2ba5`, `db2a9b45d`; `< 15%` early exit; `t02`/`t04`/`ch02`/`ch03` deferred) | Release 3.12 and 3.15t matrix (`zuvloop` on 3.15t only, unavailable on 3.12): `uvloop` and `zuvloop` burst64 `future_call_soon` measured 0.8% to 10.3% of worker-thread CPU on `db`, `async_db`, and `redis_get` (0.8% to 10.8% with the 84 ns 3.12 drain proxy). `rloop` measured 0.7% to 11.5%; `asyncio` was not `/proc` CPU-profiled.[^adr-012] |

### Requirements

- R1: Execute `free-threaded-worker-loops` first so both single-thread and multi-thread free-threaded servers run 1 inline loop per worker thread (`193 -> 4` on 4 threads, `48 -> 1` on 1 thread) and `vtb run` preserves inherited `VERTEBRA_LOOP`.
- R2: Keep every cross-wheel contract ABI-safe via `#[repr(C)]` function-table capsules following `BrokerEngineCapsule` and `GcpTokenCacheCapsule`. Never share Tokio handles across separate `cdylib` wheels; allow handle sharing only inside embedded `vertebra-server`'s single statically linked binary.[^adr-004][^broker-capsule][^gcp-token-capsule]
- R3: Hold `CompletionRingCapsule`, in-place `TaskAwaitable` future protocol, and any custom event loop prototype until release-build measurements taken after R1 and Spec 2 `ch01` justify them.
- R4: Apply the custom-loop decision rule without exception. Skip straight to a "no custom loop" ADR if `bridge_stage_costs` plus `zuvloop`/`uvloop` baselines show loop scheduling under 15% of per-request CPU. Otherwise advance from `native-event-loop` `ch01` to `ch02` only if ALL hold against the best of `uvloop` and `zuvloop` (with run-to-run spread <= 3%):
  - At least 15% higher throughput on at least 2 of sqlite, Redis, and Postgres routes at concurrency 64 on both Python 3.12 and 3.14t.
  - No server scenario loses more than 3% throughput or more than 5% p99 latency.
  - Cold-path `httpx2` and `asyncpg` run with zero deadlocks or errors in `ch01` (with <= 3% throughput parity verified in `ch02` once native socket transports ship).
  - If any condition fails, write a "no custom loop" ADR (`adr-012` or next free number), delete all prototype files and Cargo features, and archive `ch02` and `ch03`.
- R5: Preserve `enter_request_task()` on agent routes because `asyncio.timeout`, `TaskGroup`, and `CancelScope` still require a running `asyncio.Task`.[^agent-context]
- R6: Verify the PRD decision record once child specs finish or hit a no-go exit.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Three ordered specs: worker loops, runtime bridge, measurement-checked compiled Rust event loop | High: isolates ready fixes from speculative loop work | High: each spec owns one boundary and measurement check | Low: one `configure_runtime` call per wheel (`16` `lib.rs` files) | Chosen |
| Single monolithic runtime and custom loop rewrite | Low: mixes urgent free-threaded bugfix with high-risk loop internals | Low: couples `BatchBridge`, capsules, and custom event loop | High: touches server, storage, and all 14 DB wheels before proving need | Rejected |
| Shared `tokio::runtime::Handle` capsule across separate `cdylib` wheels | Unsound: private `tokio_thread_local!` state and unstable Rust ABI | Low: violates ADR-004 wheel isolation | High: breaks independently linked `cdylib` safety | Rejected |

### Non-Goals

- Building a non-`asyncio` runtime (such as a `tonio`-style work-stealing scheduler).
- Sharing `tokio` handles or Rust trait objects across separately linked `cdylib` wheels.
- Prototyping via a Python `SelectorEventLoop` subclass (biases against C-level `uvloop`/`zuvloop`).
- Changing the default `--loop` backend (`auto`) without passing the measurement check and a separate rollout decision.
- Claiming unmeasured percentage uplift before release-build benchmarks land.

### Failure Modes

- Lost wakeup or GIL O(N) scan under multi-consumer `BatchBridge` polling; mitigated by `SeqCst` fences, `sleeping_count` O(1) busy-path check, GIL-1 sizing, `release_consumer_slot` wakeup handoff, and `notify_all_sleeping()` at all four `stop_event.set()` sites.
- Unmeasured `PyContext_CopyCurrent` regression on non-suspending async routes; mitigated by sequencing `t05` after Spec 1 FT benchmarks with explicit micro-bench checks.
- Silent `VERTEBRA_LOOP` clobber or `asyncio` fallback corrupting benchmarks; mitigated by fixing `cli/launch.py` and asserting the active loop class at benchmark startup.
- Embedded `vertebra-server` statically linking `vertebra-py` shadows `maturin develop --features proto-loop`; mitigated by forwarding `proto-loop` in `src/rs/vertebra-http/Cargo.toml`.

### Success Measures

- Free-threaded servers drop from `193` to `4` event loops (`VERTEBRA_THREADS=4`) and `48` to `1` (`VERTEBRA_THREADS=1`), with no regression on non-suspending, `/hello-async`, `/io10`, or `/yield0` scenarios.
- Blocking-only wheels (`sqlite`, `duckdb`) drop from 16 to 1 async reactor worker; embedded `vertebra-server` shares one Tokio runtime with statically linked `vertebra-py`; async-IO wheels stay within 5% of 16 workers on throughput and p99 at concurrency 64.
- Written go or no-go ADR for `CompletionRingCapsule`, in-place `TaskAwaitable` future protocol, and custom event loop backed by reproducible release-build output.

## 3. Documentation & OKF Knowledge Plan

- Keep `.agents/bundles/research/custom_event_loop_20261223.md` aligned with live 3.15t measurements and release-build results.
- Child specs update `topologies-and-embedding.md` (fixing "13 PyO3 extensions" to 17), `platform-and-lifecycle.md`, `hot-path-and-async-dispatch.md`, `tiered-rings-and-batch-bridge.md`, `transport-and-rings.md`, `server-runtime-limitations.md`, and `docs/getting-started/configuration.md`.
- Record new ADRs under `.agents/bundles/knowledge/decisions/` (`adr-012` or next free number) when extending ADR-004 (`CompletionRingCapsule`) or recording the custom-loop decision.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owner | Verification |
| --- | --- | --- |
| R1 | Child spec `free-threaded-worker-loops` | Live 3.15t thread count, `bridge/tests.rs`, CLI `--loop` tests |
| R2 | Child spec `native-completion-bridge` | Capsule ABI tests, embedded runtime sharing tests, ADR |
| R3 | Child specs `native-completion-bridge`, `native-event-loop` | `empirical_dependent` `replan_trigger` checks |
| R4 | Child spec `native-event-loop` (`ch01-prototype-and-decision`) | Early-exit check, benchmark matrix, and ADR |
| R5 | Child spec `free-threaded-worker-loops` (`t05`) | RAII context isolation tests keeping `enter_request_task()` |
| R6 | `native-async-runtime:t01` | `bb okf validate --strict --include-specs` and ADR check |

## 5. Implementation Plan

- [ ] t01: Verify PRD decision record and child spec outcomes (tasks/t01-task.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `stable` (`plan_revision: 2`). Three child specs are ordered: `free-threaded-worker-loops` -> `native-completion-bridge` -> `native-event-loop`.
- Completed: `free-threaded-worker-loops` (archived), `native-completion-bridge` `ch01-runtime-footprint` (`t02` deferred on `t03`), and `native-event-loop` (archived via ADR-012 `< 15%` early exit; `ch01:t01`/`t03` completed, `ch01:t02`/`t04`, `ch02`, and `ch03` deferred).[^adr-012]
- Next: verify `native-async-runtime:t01` once `native-completion-bridge` is archived or kept with `ch02`/`ch03` on hold, and record the user decision on the shared-host 3% repeat-spread caveat from ADR-012.
- Waiting on measurements: `native-completion-bridge` `ch02`/`ch03` remain `planned` (`empirical_dependent`; loop-thread drain 3.0% to 7.0%, allocation 1.7% to 5.8%, both under 10%).
