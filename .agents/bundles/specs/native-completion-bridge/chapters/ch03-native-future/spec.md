---
type: Spec
flow_id: native-completion-bridge
parent_flow: native-completion-bridge
chapter_id: ch03-native-future
title: "In-place TaskAwaitable future protocol"
description: "Measurement-checked chapter evolving TaskAwaitable in-place to implement the full asyncio future protocol and eliminate Python Future and TaskCanceller allocations."
status: stable
state: planned
planning_status: empirical_dependent
planning_quality: standard
depends_on_chapters:
  - ch01-runtime-footprint
replan_trigger: "ch01:t03 profile shows >=10% of loop-thread CPU per await spent allocating Future, TaskCanceller, and TaskAwaitable"
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
current_task: "native-completion-bridge:ch03:t01"
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - pyo3
  - asyncio
sources:
  - id: py-async-bridge
    resource: repo:src/rs/vertebra-core/src/py_async.rs::TaskAwaitable
    title: "Current TaskAwaitable, Future, and TaskCanceller bridge"
---

# In-place TaskAwaitable future protocol

<!-- truth: start -->
- Waits on measurements (`empirical_dependent`). Do not execute until `ch01-runtime-footprint` meets `replan_trigger`.
- Evolves `TaskAwaitable` in-place (preserving its public name across `_vertebra.pyi` and `storage/_native.pyi` for `make stubtest`) to implement the full `asyncio` future protocol across all loop backends.[^py-async-bridge]
<!-- truth: end -->

## 1. Specification, Context & Provenance

Each native await currently allocates a Python `Future`, a `TaskCanceller`, and a `TaskAwaitable`.[^py-async-bridge]
This chapter activates only if `ch01:t03` shows those allocations account for at least 10% of loop-thread CPU per await.

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (Full `asyncio` future protocol on `TaskAwaitable`)**: Evolve `TaskAwaitable` in-place without breaking its exported name in `src/py/vertebra/_vertebra.pyi` or `src/py/vertebra/storage/_native.pyi`. Implement `done()`, `cancelled()`, `result()`, `exception()`, `add_done_callback(fn, *, context=None)`, `remove_done_callback(fn)`, `cancel(msg=None)`, `get_loop()`, and writable `_asyncio_future_blocking` (`AtomicBool` getter and setter).
- **R2 (Cross-loop and ecosystem parity)**: Pass `asyncio.isfuture`, `asyncio.wait`, `asyncio.gather`, `asyncio.shield`, SQLAlchemy `await_`, `PendingDeliveryGuard` leases, unawaited-drop cleanup, and `make stubtest` across `asyncio`, `uvloop`, `zuvloop`, and `rloop`.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Evolve `TaskAwaitable` in-place with full `asyncio` future protocol | High: eliminates Python `Future` + `TaskCanceller` while preserving stubs | High: stays in `vertebra-core/src/py_async.rs` | Low: works across all loops | Chosen (if triggered) |
| Rename `TaskAwaitable` to a new `VtbFuture` type | Low: breaks `_vertebra.pyi`, `storage/_native.pyi`, and typed callers | Low: churns 35+ stub methods | High | Rejected |
| Keep Python `Future` + `TaskCanceller` | Low: 3 allocations per await | High: zero change | Low: zero change | Fallback if below 10% |

### Non-Goals

- Requiring a custom event loop to use the evolved `TaskAwaitable`.
- Breaking `make stubtest` or `verify_wheels.py`.

### Failure Modes

- Loop backend checks `asyncio.Future` internals or `isfuture`; verify against `asyncio`, `uvloop`, `zuvloop`, `rloop`, and `asyncio.wait`/`gather`/`shield` before promoting.

## 3. Documentation & OKF Knowledge Plan

- Update `hot-path-and-async-dispatch.md` and `.pyi` stubs only if promoted and shipped.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1–R2 | `native-completion-bridge:ch03:t01` | Expand via `spec refine` when triggered |

## 5. Implementation Plan

- [ ] ch03:t01 — Promote and refine in-place TaskAwaitable future protocol after ch01 trigger (tasks/t01-native-future.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `draft` (`plan_revision: 2`), `planning_status: empirical_dependent`. Blocked on `ch01-runtime-footprint` measurements.
