---
type: Spec
flow_id: hot-path-debloat
parent_flow: hot-path-debloat
chapter_id: ch02-hot-paths
title: "Faster database and cache routes"
description: "Evolve TaskAwaitable to resume _RequestTask without asyncio.Future, add shared blocking_lane for SQLite/DuckDB/Oracle, eliminate row-decoding and HTTP allocations, freeze startup heap, update benchmark apps, amend ADR-012, and close superseded specs."
status: stable
state: completed
planning_status: complete
planning_quality: standard
depends_on_chapters:
  - ch01-tasks-and-queues
replan_trigger: null
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 2
current_task: null
last_reviewed_commit: "210343e74"
generated:
  by: agent:antigravity
  at: "2026-12-28T15:15:00Z"
created_at: "2026-12-28T15:15:00Z"
tags:
  - performance
  - runtime
sources:
  - id: py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs::TaskAwaitable
    title: "Rust async completion bridge"
---

# Faster database and cache routes

<!-- truth: start -->
- Removes per-await `asyncio.Future` allocation via in-place `TaskAwaitable`, replaces Tokio `spawn_blocking` wakeups for SQLite/DuckDB/Oracle with `vertebra-core/src/blocking_lane.rs`, fixes row-decoding and HTTP hot-path allocations, freezes startup heap, amends ADR-012, and closes `native-completion-bridge` and `native-async-runtime`.[^py-async]
<!-- truth: end -->

## 1. Specification, Context & Provenance

Depends on `ch01-tasks-and-queues` merging first.[^py-async]

## 2. Requirements, Concrete Contracts & Architecture

- **R1**: Evolve `TaskAwaitable` in `src/rs/vertebra-core/src/py_async.rs` and migrate Postgres in-flight futures.
- **R2**: Add `src/rs/vertebra-core/src/blocking_lane.rs` and per-op atomic cancel flags for SQLite, DuckDB, and Oracle.
- **R3**: Fix row-decoding, HTTP, and worker loop allocations, freeze startup heap, update benchmark apps and docs, amend ADR-012, and close superseded specs.

## 3. Documentation & OKF Knowledge Plan

- Update `docs/usage/databases.md`, `docs/changelog/index.md`, and `adr-012-custom-event-loop-decision.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1-R3 | `hot-path-debloat:ch02:t01` | Interleaved benchmarks vs `main` on 3.12, 3.14, free-threaded + `make check` |

## 5. Implementation Plan

- [x] [210343e] ch02:t01 — Implement Future-free TaskAwaitable, blocking_lane, row/HTTP/worker optimizations, and ADR-012 update (tasks/t01-hot-paths-and-adr.md)

## 6. Current State & Remaining Plan Snapshot

- Completed on branch `feat/hot-path-debloat-ch02` (`210343e74`, PR [#684](https://github.com/cofin/vertebra/pull/684)).
