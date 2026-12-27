---
type: Spec
flow_id: native-event-loop
parent_flow: native-event-loop
chapter_id: ch02-production-loop
title: "Production loop"
description: "Measurement-checked chapter completing scheduler, handles, signals, debug mode, fork, current_task/call-graph, and CPython asyncio tests."
status: stable
state: planned
planning_status: empirical_dependent
planning_quality: standard
depends_on_chapters:
  - ch01-prototype-and-decision
replan_trigger: "ch01-prototype-and-decision ADR records a go verdict passing all R3 thresholds"
plan_revision: 2
plan_commit: dd06fe1
state_revision: 1
current_task: "native-event-loop:ch02:t01"
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-23T23:50:03Z"
created_at: "2026-12-23T23:50:03Z"
tags:
  - runtime
  - event-loop
sources:
  - id: research-dossier
    resource: repo:.agents/bundles/research/custom_event_loop_20261223.md
    title: "Research dossier"
---

# Production loop

<!-- truth: start -->
- Waits on measurements (`empirical_dependent`). Archive this chapter if `ch01-prototype-and-decision` returns no-go.[^research-dossier]
- Covers scheduler, handles, signals, debug mode, fork, `current_task`/call-graph, and CPython `asyncio` test subset.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Promoted only after the opt-in prototype satisfies every go/no-go threshold in `native-event-loop/spec.md` R3.[^research-dossier]

## 2. Requirements, Concrete Contracts & Architecture

- **R1**: Complete native socket transports (`httpx2`/`asyncpg` <= 3% parity check), scheduler, handle lifecycle, signals, debug mode, `fork` invalidation, `asyncio.current_task()`, and call-graph compatibility.
- **R2**: Pass the targeted CPython `asyncio` test subset on 3.12, 3.14t, and 3.15t.

### Alternatives Considered

| Interface Shape | Depth | Locality | Adapter Count | Decision |
| --- | --- | --- | --- | --- |
| Complete compiled Rust PyO3 loop | High | Medium | Low | Chosen (if R3 passes) |
| Archive chapter on no-go | High | High | Zero | Default if R3 fails |

### Non-Goals

- Changing `auto` selection (deferred past `ch03`).

### Failure Modes

- Signal or fork regressions; guarded by running the CPython `asyncio` test subset.

## 3. Documentation & OKF Knowledge Plan

- Refine doc targets once promoted.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1–R2 | `native-event-loop:ch02:t01` | Expand via `spec refine` if go |

## 5. Implementation Plan

- [ ] ch02:t01: Promote and refine production loop plan if ch01 returns go (tasks/t01-production-loop.md)

## 6. Current State & Remaining Plan Snapshot

- Status: `stable`, `planning_status: empirical_dependent`. Blocked on `ch01-prototype-and-decision`.
