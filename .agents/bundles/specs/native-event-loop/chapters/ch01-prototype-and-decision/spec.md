---
type: Spec
flow_id: native-event-loop
parent_flow: native-event-loop
chapter_id: ch01-prototype-and-decision
title: "Prototype and go/no-go decision"
description: "Benchmark zuvloop vs uvloop with <15% early exit, build a compiled PyO3 #[pyclass] Linux prototype forwarded via vertebra-http if justified, and apply the go/no-go rule."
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
- Execute only after `free-threaded-worker-loops` and `native-completion-bridge` (`ch01-runtime-footprint`) land.
- Run order: `t01` (`zuvloop` vs `uvloop` + `< 15%` early exit) -> `t02` (compiled Rust `#[pyclass]` base class behind `proto-loop` forwarded via `vertebra-http`) -> `t04` (thin Python wrapper + tests) -> `t03` (go/no-go ADR).[^concurrency-loops][^research-dossier]
- Single ownership of `BatchBridge` wakeups: `t02` dispatches registered `notify_fd` callbacks without claiming a second `ConsumerSlotGuard` or mutating `sleeping`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Before building any custom loop, measure `zuvloop` against `uvloop` across Python 3.12, 3.14t, and 3.15t and verify whether loop scheduling exceeds 15% of per-request CPU. If justified, prototype a compiled Rust `#[pyclass]` base class (mirroring `rloop`) rather than a Python `SelectorEventLoop` subclass.[^research-dossier]

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (`t01`)**: Provision `.venv-ft` with loops and FT adapter wheels, start a local loopback echo server, verify active loop class at startup, and capture >= 5 repeated release runs per DB backend (spread > 3% is inconclusive). Exit early to `t03` if loop scheduling is under 15% of per-request CPU.
- **R2 (`t02` + `t04`)**: Build compiled Rust `#[pyclass]` `EventLoop` in `src/rs/vertebra-py/src/proto_loop.rs` behind default-off `proto-loop` forwarded through `src/rs/vertebra-http/Cargo.toml`, covering full selector/callback/timer/`ContextVar`/`close()` lifecycle, with thin `tools/benchmarks/proto_loop.py` and `src/py/tests/unit/server/test_proto_loop.py`.
- **R3 (`t03`)**: Apply the go/no-go rule (`>= 15%` on `>= 2` of sqlite/Redis/Postgres at `-c 64` on 3.12 and 3.14t; `<= 3%` loss / `<= 5%` p99 elsewhere; zero deadlocks on `httpx2`/`asyncpg`). Write `adr-012-custom-event-loop-decision.md` (or next free number) and remove all prototype artifacts (including `src/rs/vertebra-py/src/lib.rs` feature wiring) on no-go.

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
- `make stubtest` fails if `_vertebra` exports feature-gated symbols without stubs; expose as an opt-in submodule or rebuild default `_vertebra` before running `make stubtest`.

## 3. Documentation & OKF Knowledge Plan

- Write the go/no-go ADR (`adr-012-custom-event-loop-decision.md` or next free number) and update `.agents/bundles/research/custom_event_loop_20261223.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1 | `native-event-loop:ch01:t01` | Saved benchmark matrix (>=5 runs/cell) + early-exit check |
| R2 | `native-event-loop:ch01:t02`, `ch01:t04` | `test_proto_loop.py` |
| R3 | `native-event-loop:ch01:t03` | ADR + cleanup of all prototype artifacts (including `lib.rs` wiring) on no-go |

## 5. Implementation Plan

- [!] ch01:t01 — Benchmark `zuvloop` vs `uvloop` across 3.12, 3.14t, and 3.15t with `< 15%` early exit (tasks/t01-zuvloop-vs-uvloop.md)
- [ ] ch01:t02 — Add compiled Rust `#[pyclass]` `proto_loop.rs` base class behind `proto-loop` (tasks/t02-linux-prototype.md)
- [ ] ch01:t04 — Add thin Python `proto_loop.py` cold-path wrapper and unit tests (tasks/t04-proto-loop-python.md)
- [ ] ch01:t03 — Run go/no-go comparison and write ADR (tasks/t03-go-nogo-decision.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `draft` (`plan_revision: 2`). `ch01:t01` is blocked on `free-threaded-worker-loops` and `native-completion-bridge` (`ch01-runtime-footprint`).
