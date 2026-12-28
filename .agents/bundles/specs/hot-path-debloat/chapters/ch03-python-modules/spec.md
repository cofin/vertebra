---
type: Spec
flow_id: hot-path-debloat
parent_flow: hot-path-debloat
chapter_id: ch03-python-modules
title: "Fewer Python modules"
description: "Remove 125 internal Python modules without import shims, lift shared SQLSpec/queue/driver/security/agent/codegen logic, and update test and OKF references while preserving all documented public names and package __all__."
status: stable
state: completed
planning_status: complete
planning_quality: standard
depends_on_chapters:
  - ch01-tasks-and-queues
replan_trigger: null
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
current_task: null
last_reviewed_commit: "8c6a52667"
generated:
  by: agent:antigravity
  at: "2026-12-28T15:15:00Z"
created_at: "2026-12-28T15:15:00Z"
tags:
  - consolidation
  - python
sources:
  - id: sqlspec-config
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/config.py
    title: "SQLSpec adapter lifecycle mixin"
---

# Fewer Python modules

<!-- truth: start -->
- Removes 125 internal Python modules and consolidates duplicated SQLSpec, queue store, driver, vector pushdown, security, agent, and codegen logic without breaking documented public APIs or wheel boundaries.[^sqlspec-config]
<!-- truth: end -->

## 1. Specification, Context & Provenance

Depends on `ch01-tasks-and-queues`.[^sqlspec-config]

## 2. Requirements, Concrete Contracts & Architecture

- **R1**: Consolidate 125 Python modules and lift shared base helpers while keeping documented names, package `__all__`, and wheel boundaries intact.

## 3. Documentation & OKF Knowledge Plan

- Update `docs/changelog/index.md` migration table and the 24 affected OKF knowledge files.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Task | Verification |
| --- | --- | --- |
| R1 | `hot-path-debloat:ch03:t01` | Public API snapshot diff + wheel checks + `make bench-micro` + `make check` |

## 5. Implementation Plan

- [x] [8c6a526] ch03:t01 — Consolidate 125 Python modules and shared helpers (tasks/t01-python-module-consolidation.md)

## 6. Current State & Remaining Plan Snapshot

- Completed in `8c6a52667` on stacked branch `feat/hot-path-debloat-ch03` (based on `feat/hot-path-debloat-ch02` `d2afd7970`).
