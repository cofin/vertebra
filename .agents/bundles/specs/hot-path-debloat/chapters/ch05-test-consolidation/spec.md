---
type: Spec
flow_id: hot-path-debloat
parent_flow: hot-path-debloat
chapter_id: ch05-test-consolidation
title: "Smaller, faster tests"
description: "Consolidate ~82 redundant test files into engine-table contract suites, remove test-scaffolding meta-tests, replace slow local servers/sleeps with fakes and events, and bring unit CPU below 500s without losing coverage."
status: stable
state: planned
planning_status: complete
planning_quality: standard
depends_on_chapters:
  - ch03-python-modules
  - ch04-rust-ts-tools-ci
replan_trigger: null
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
current_task: hot-path-debloat:ch05:t01
last_reviewed_commit: null
generated:
  by: agent:antigravity
  at: "2026-12-28T15:15:00Z"
created_at: "2026-12-28T15:15:00Z"
tags:
  - testing
  - consolidation
sources:
  - id: sql-queue-tests
    resource: repo:src/py/tests/unit/db/driver/test_sql_queue_base.py
    title: "Parameterized SQL queue contract tests"
---

# Smaller, faster tests

<!-- truth: start -->
- Consolidates ~82 test files into parameterized contract suites with per-area coverage parity, fault injection before deleting legacy files, and unit CPU under 500s.[^sql-queue-tests]
<!-- truth: end -->

## 1. Specification, Context & Provenance

Depends on `ch03-python-modules` and `ch04-rust-ts-tools-ci`.[^sql-queue-tests]

## 2. Requirements, Concrete Contracts & Architecture

- **R1**: Consolidate per-engine and overlapping unit/integration test files, share fakes in `tests/_support/`, remove scaffolding meta-tests, and replace slow servers/openssl/sleeps with fakes and events.

## 3. Documentation & OKF Knowledge Plan

- Update `docs/changelog/index.md` and `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1 | `hot-path-debloat:ch05:t01` | Per-area coverage parity + fault injection + `make coverage` + unit CPU < 500s |

## 5. Implementation Plan

- [ ] ch05:t01 — Consolidate and speed up Python test suite (tasks/t01-test-suite-consolidation.md)

## 6. Current State & Remaining Plan Snapshot

- Waiting on `ch03-python-modules` and `ch04-rust-ts-tools-ci`.
