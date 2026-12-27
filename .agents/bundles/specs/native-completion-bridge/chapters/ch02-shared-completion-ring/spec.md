---
type: Spec
flow_id: native-completion-bridge
parent_flow: native-completion-bridge
chapter_id: ch02-shared-completion-ring
title: "Shared CompletionRingCapsule"
description: "Measurement-checked chapter consolidating per-wheel completion drainers behind a versioned #[repr(C)] capsule owned by vertebra._vertebra."
status: stable
state: planned
planning_status: empirical_dependent
planning_quality: standard
depends_on_chapters:
  - ch01-runtime-footprint
replan_trigger: "ch01:t03 profile shows >=10% loop-thread CPU in drain/wakeup on a >=3-wheel workload, or a prototype shows >=10% throughput gain"
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
current_task: "native-completion-bridge:ch02:t01"
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-27T16:15:00Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - capsule
  - abi
sources:
  - id: broker-capsule
    resource: repo:src/rs/vertebra-db/src/broker_capsule.rs::BrokerEngineCapsule
    title: "Cross-cdylib C-ABI vtable capsule pattern"
  - id: adr-004
    resource: repo:.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ADR-004: Optional driver wheels and shared-memory ownership"
---

# Shared CompletionRingCapsule

<!-- truth: start -->
- Waits on measurements (`empirical_dependent`). Do not execute until `ch01-runtime-footprint` meets `replan_trigger`.
- Exposes one per-loop drainer and `Notifier` fd from `vertebra._vertebra` via a versioned `#[repr(C)]` `vertebra.CompletionRingCapsule` with exactly-once `run`/`drop` ownership, closed-ring `push` rejection, and per-wheel fallback.[^broker-capsule][^adr-004]
<!-- truth: end -->

## 1. Specification, Context & Provenance

If `ch01:t03` shows high drain and wakeup CPU across 3 or more wheels, consolidate drainers behind a `#[repr(C)]` capsule owned by `vertebra._vertebra`.[^broker-capsule]

Each wheel's Tokio runtime stays isolated, while kernel fds and wakeup callbacks per loop drop.

## 2. Requirements, Concrete Contracts & Architecture

- **R1 (Acquisition and prefix-safe ABI check)**: Expose `get_completion_ring_capsule(loop: AbstractEventLoop) -> PyCapsule` on `vertebra._vertebra` (declared in `src/py/vertebra/_vertebra.pyi` for `make stubtest`), keyed per loop so multi-thread workers with distinct inline loops never share one ring. Consumers validate `abi_version` via `std::ptr::addr_of!((*ptr).abi_version).read()` before forming `&*ptr` (matching `src/rs/vertebra-db/src/broker_capsule.rs:444`).
- **R2 (Exactly-once ownership, thread preconditions, and closed-ring rejection)**: Export `abi_version: u32`, `ctx: *const c_void`, `retain`, `release`, `is_closed_fn`, and `push(ctx, item_ctx, run_fn, drop_fn) -> i32`.
  - Host invokes either `run_fn(item_ctx)` OR `drop_fn(item_ctx)` exactly once, never both.
  - `run_fn` executes on the event-loop thread with Python attached and no active exception; the foreign wheel checks `is_future_cancelled`, traps panics via `catch_unwind`, resolves `future.set_exception(TaskPanicError)` inside the foreign wheel, and consumes/frees `item_ctx`.
  - `drop_fn` may execute on any thread with Python detached (for example post-close `push` rejection or off-thread ring drop); it must be `Send` and use `Python::try_attach` when touching Python handles, releasing `PendingDeliveryGuard` leases safely.
  - `push` checks `closed` atomically with enqueue; on a closed ring (or Windows fallback failure), `push` invokes `drop_fn(item_ctx)` and returns non-zero.
- **R3 (Fallback)**: Fall back to the wheel's local drainer whenever `vertebra._vertebra` is absent or `abi_version` mismatches.
- **R4 (ADR)**: Write a new ADR extending ADR-004 (`adr-012` or the next free number when written) before shipping the capsule contract.[^adr-004]

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Versioned `#[repr(C)]` `CompletionRingCapsule` with local fallback | High: mirrors `BrokerEngineCapsule` | High: core owns queue and fd | Low: opt-in in `vertebra-core` | Chosen (if triggered) |
| Sharing Rust `Arc<AsyncCompletionQueue>` across wheels | Unsound: unstable Rust ABI | Low: breaks ADR-004 | High: unsafe across wheels | Rejected |

### Non-Goals

- Sharing Tokio runtime handles across separate `cdylib` wheels.
- Removing per-wheel fallback for standalone adapter tests.

### Failure Modes

- Double-free or leaked `PendingDeliveryGuard` lease on close; prevented by exactly-once `run`/`drop` ownership and atomic closed-ring `push` rejection.
- Coroutine hangs after panic inside `extern "C" fn run`; prevented by resolving `TaskPanicError` on the future inside the foreign wheel's `catch_unwind`.

## 3. Documentation & OKF Knowledge Plan

- Author a new ADR under `.agents/bundles/knowledge/decisions/` extending ADR-004.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1–R4 | `native-completion-bridge:ch02:t01` | Expand via `spec refine` when triggered |

## 5. Implementation Plan

- [ ] ch02:t01 — Promote and refine CompletionRingCapsule implementation after ch01 trigger (tasks/t01-completion-ring-capsule.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `draft` (`plan_revision: 2`), `planning_status: empirical_dependent`. Blocked on `ch01-runtime-footprint` measurements.
