---
type: Spec
flow_id: hot-path-debloat
parent_flow: hot-path-debloat
chapter_id: ch04-rust-ts-tools-ci
title: "Less duplicate Rust, TypeScript, tools, and CI"
description: "Deduplicate Rust driver PyO3 wrappers and shared vertebra-db helpers, shrink TypeScript client and benchmark/release scripts, and speed up test-rust and 3.14t CI jobs."
status: stable
state: completed
planning_status: complete
planning_quality: standard
depends_on_chapters:
  - ch02-hot-paths
replan_trigger: null
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 2
current_task: null
last_reviewed_commit: "aec9e51be"
generated:
  by: agent:antigravity
  at: "2026-12-28T15:15:00Z"
created_at: "2026-12-28T15:15:00Z"
tags:
  - rust
  - typescript
  - ci
sources:
  - id: wire-encode
    resource: repo:src/rs/vertebra-db/src/wire_encode.rs
    title: "Shared database wire encoding"
---

# Less duplicate Rust, TypeScript, tools, and CI

<!-- truth: start -->
- Deduplicates Rust driver PyO3 methods, `vertebra-db` helpers, runtime crate duplicates, TS client helpers, benchmark/release tools, and CI workflows.[^wire-encode]
<!-- truth: end -->

## 1. Specification, Context & Provenance

Depends on `ch02-hot-paths`.[^wire-encode]

## 2. Requirements, Concrete Contracts & Architecture

- **R1**: Consolidate Rust driver/runtime duplicates, TS client internals, tools/Makefile/pyproject.toml, and CI jobs while preserving all 17 `.pyi` stubs and TS `exports`.

## 3. Documentation & OKF Knowledge Plan

- Trim duplicated docs sections and update `docs/changelog/index.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1 | `hot-path-debloat:ch04:t01` | `make lint-all && make test && make docs` + all 17 wheel/stubtest checks |

## 5. Implementation Plan

- [x] [aec9e51] ch04:t01 — Consolidate Rust, TypeScript, tooling, docs, and CI (tasks/t01-rust-ts-tools-ci.md)

## 6. Current State & Remaining Plan Snapshot

- Complete on `feat/hot-path-debloat-ch04` at `aec9e51be` (independently reviewed and approved across Rust/CI correctness, TypeScript/tools correctness, and code quality).
