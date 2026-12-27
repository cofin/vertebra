---
type: Spec
flow_id: native-event-loop
parent_flow: native-event-loop
chapter_id: ch01-prototype-and-decision
title: "Prototype and go/no-go decision"
description: "Benchmark asyncio, uvloop, rloop, and zuvloop with <15% early exit, build a compiled PyO3 #[pyclass] Linux prototype forwarded via vertebra-http if justified, and apply the go/no-go rule."
status: stable
state: planned
planning_status: complete
planning_quality: standard
depends_on_chapters: []
replan_trigger: null
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
current_task: "native-event-loop:ch01:t01"
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - event-loop
  - prototype
sources:
  - id: concurrency-loops
    resource: repo:src/py/vertebra/utils/concurrency/_loops.py::register_loop_backend
    title: "Pluggable event loop backend registration"
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Research dossier and decision thresholds"
---

# Prototype and go/no-go decision

<!-- truth: start -->
- Prerequisites `free-threaded-worker-loops` and `native-completion-bridge` (`ch01-runtime-footprint`) are complete. Sequence running `ch01:t01` after `runtime-perf-di-and-litestar3:ch01` runtime hot-path fixes.
- Run order: `t01` (`asyncio`, `uvloop`, `rloop`, and `zuvloop` baseline with `< 15%` early exit). Skip `t02` and `t04` directly to `t03` if loop scheduling is under 15%. Otherwise run `t02` (compiled Rust `#[pyclass]` base class, estimated 600 to 900 LOC) -> `t04` (thin Python wrapper + tests) -> `t03` (go/no-go ADR).[^concurrency-loops][^research-dossier]
- Single ownership of `BatchBridge` wakeups: `t02` dispatches registered `notify_fd` callbacks without claiming a second `ConsumerSlotGuard` or mutating `sleeping`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Before building any custom loop, measure `asyncio`, `uvloop`, `rloop`, and `zuvloop` across Python 3.12 and 3.15t (plus 3.14t when available for R3) and check whether loop scheduling exceeds 15% of per-request CPU. Keeping `BatchBridge` on `eventfd` without `CompletionRingCapsule` matches `rloop`'s boundary, which trailed `uvloop` by 20% on burst64 and gained only 5.4% on `storage_head_memory` sequential wall time. If justified, prototype a compiled Rust `#[pyclass]` base class (mirroring `rloop`) rather than a Python `SelectorEventLoop` subclass.[^research-dossier]

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (`t01`)**: Install `uvloop`, `rloop`, and `zuvloop` into `.venv-ft` (recording any unavailable wheels plainly), build FT adapter wheels, start a local loopback echo server, and verify active loop class at startup. Capture >= 5 repeated release runs per DB backend across Python 3.12 and 3.15t (spread > 3% is inconclusive). Exit early to `t03` (skipping `t02` and `t04`) if loop scheduling is under 15% of per-request CPU.
- **R2 (`t02` + `t04`)**: Build compiled Rust `#[pyclass]` `EventLoop` in `src/rs/vertebra-py/src/proto_loop.rs` behind default-off `proto-loop` forwarded through `src/rs/vertebra-http/Cargo.toml`. Budget 600 to 900 LOC split across core loop, handles/timers, vectorcall/contextvars, and tests before claiming `t02`. Document that `BatchBridge` on `eventfd` without `CompletionRingCapsule` shares `rloop`'s architectural ceiling (20% behind `uvloop` on burst64, 5.4% sequential wall gain on `storage_head_memory`). Cover full selector, callback, timer, `ContextVar`, and `close()` lifecycle, with thin `tools/benchmarks/proto_loop.py` and `src/py/tests/unit/server/test_proto_loop.py`.
- **R3 (`t03`)**: Apply the go/no-go rule (`>= 15%` on `>= 2` of sqlite, Redis, and Postgres at `-c 64` on 3.12 and 3.14t; `<= 3%` loss and `<= 5%` p99 elsewhere; zero deadlocks on `httpx2` and `asyncpg`). `t03` depends only on `t01` so a sub-15% early exit skips `t02` and `t04`. Write `adr-012-custom-event-loop-decision.md` (or next free number) and remove all prototype artifacts (including `src/rs/vertebra-py/src/lib.rs` feature wiring) on no-go.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Compiled Rust `#[pyclass]` base class (`proto-loop` forwarded via `vertebra-http`) | High: zero Python frames on `call_soon`/`_run_once` | High: default-off feature + opt-in module | Low: zero default changes | Chosen |
| Python `SelectorEventLoop` subclass | Low: Python frame + FFI overhead guarantees false negative | Medium | Low | Rejected |

### Non-Goals

- Public API exposure or changing `auto` backend selection.
- Non-Linux support during `ch01`.

### Failure Modes

- Embedded `vertebra-server` shadows `maturin develop --features proto-loop`; avoided by forwarding `proto-loop` in `src/rs/vertebra-http/Cargo.toml`.
- `make stubtest` fails if `_vertebra` exports Cargo-feature symbols without stubs; expose as an opt-in submodule or rebuild default `_vertebra` before running `make stubtest`.

## 3. Documentation & OKF Knowledge Plan

- Write the go/no-go ADR (`adr-012-custom-event-loop-decision.md` or next free number) and update `.agents/bundles/research/custom_event_loop_20261223.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1 | `native-event-loop:ch01:t01` | Saved benchmark matrix (>=5 runs/cell) + early-exit check |
| R2 | `native-event-loop:ch01:t02`, `ch01:t04` | `test_proto_loop.py` |
| R3 | `native-event-loop:ch01:t03` | ADR + cleanup of all prototype artifacts (including `lib.rs` wiring) on no-go |

## 5. Implementation Plan

- [ ] ch01:t01: Benchmark `asyncio`, `uvloop`, `rloop`, and `zuvloop` across 3.12 and 3.15t with `< 15%` early exit (tasks/t01-zuvloop-vs-uvloop.md)
- [ ] ch01:t02: Add compiled Rust `#[pyclass]` `proto_loop.rs` base class behind `proto-loop` (tasks/t02-linux-prototype.md)
- [ ] ch01:t04: Add thin Python `proto_loop.py` cold-path wrapper and unit tests (tasks/t04-proto-loop-python.md)
- [ ] ch01:t03: Run go/no-go comparison and write ADR (tasks/t03-go-nogo-decision.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `stable` (`plan_revision: 2`). `ch01:t01` is `pending` (prerequisites `free-threaded-worker-loops` and `native-completion-bridge:ch01` are complete; run after `runtime-perf-di-and-litestar3:ch01` runtime hot-path fixes).
