---
type: Spec
parent_flow: limitations-and-support
chapter_id: ch01-public-guides
title: "Correct durable public guides and client skill"
description: "Align installation, transaction, storage key, and TypeScript client skill guidance with shipped behavior."
status: stable
state: completed
planning_status: complete
depends_on_chapters: []
replan_trigger: null
current_task: null
planning_quality: standard
planning_degraded_reason: null
kind: Spec
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
last_reviewed_commit: "e41538a8"
created_at: 2026-12-19T01:46:10Z
tags: [documentation, compatibility]
sources:
  - id: extension-guide
    resource: "repo:src/py/vertebra/extensions/sqlalchemy/dialects/spanner/dialect.py::SpangresDialectMixin"
    title: "Correct dialect, transaction, and Django guidance"
  - id: storage-keys
    resource: "repo:src/py/vertebra/storage/_common.py::_BaseObjectStore._normalize_key"
    title: "Explain key normalization and prefix behavior"
  - id: client-skill
    resource: "repo:src/ts/vertebra-client/tsup.config.ts"
    title: "Align TypeScript client skill entrypoints"
---
# Correct durable public guides and client skill

## 1. Specification, Context & Provenance

<!-- truth: start -->
Readers need installation instructions that match the registered backends and transaction modes; Spangres rejects two-phase commit.[^extension-guide]

Storage normalizes redundant separators and rejects parent segments.[^storage-keys] The TypeScript client skill must list all shipped entrypoints including `src/csrf.ts` and `src/acp.ts`.[^client-skill]
<!-- truth: end -->

This chapter updates only the three durable non-OKF guides that do not overlap `ch09-limitation-records-and-release`, allowing all code lanes to start in parallel.

## 2. Requirements, Concrete Contracts & Architecture

Update `docs/usage/extensions.md`, `docs/usage/storage.md`, and `.agents/skills/typescript-client/SKILL.md`. All OKF domain limitation records are reconciled once in `ch09-limitation-records-and-release` after code chapters complete.

## 3. Documentation & OKF Knowledge Plan

Run `gmake docs` and `flow okf validate --strict --json` after all three tasks complete.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Observable outcome | Task |
| --- | --- | --- |
| R1.1 | Correct dialect, Alembic, transaction, and Django guidance [^extension-guide] | t01 |
| R1.2 | Explain key normalization and prefix behavior [^storage-keys] | t02 |
| R1.3 | Align TypeScript client skill entrypoints [^client-skill] | t03 |

## 5. Implementation Plan

- [x] [53b0e2f2] [t01 Correct dialect, transaction, and Django guidance](tasks/t01-extension-guide.md)
- [x] [53b0e2f2] [t02 Explain key normalization and prefix behavior](tasks/t02-storage-keys.md)
- [x] [53b0e2f2] [t03 Align TypeScript client skill entrypoints](tasks/t03-client-skill.md)

## 6. Current State & Remaining Plan Snapshot

All tasks are completed and reviewed at `e41538a8`.
