---
type: Spec
flow_id: agent-runtime-and-protocols
title: Unify agent turn execution
description: Unify agent turn execution for Vertebra.
status: stable
state: completed
planning_quality: standard
plan_revision: 1
plan_commit: 627c6942
planning_status: complete
has_chapters: false
chapter_id: ch01-unify-turns
parent_flow: agent-runtime-and-protocols
depends_on_chapters: []
current_task: null
last_reviewed_commit: 1c16948b
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: implementation
    resource: src/py/vertebra/agent/runtime.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Unify agent turn execution

<!-- truth: start -->
Run buffered and SSE turns through a common turn engine. Preserve ordered tool-only assistant messages and structured tool results through session persistence. Keep public frame and response types, with internal durable replay state. Resolve optional per-agent providers at handoff while retaining legacy injected providers. Share budget, confirmation, retry, cancellation, and terminal-state semantics with queued dispatch, and bind queued event access to the owner.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Run buffered and SSE turns through a common turn engine. Preserve ordered tool-only assistant messages and structured tool results through session persistence. Keep public frame and response types, with internal durable replay state. Resolve optional per-agent providers at handoff while retaining legacy injected providers. Share budget, confirmation, retry, cancellation, and terminal-state semantics with queued dispatch, and bind queued event access to the owner.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

The agent guide, API reference, and protocol harness knowledge describe shared turn execution, approval and replay.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch01-unify-turns:t01 implements this chapter's runtime contracts and regression tests.

## 5. Implementation Plan

- [x] [1c16948b] agent-runtime-and-protocols:ch01-unify-turns:t01 — Unify agent turn execution (tasks/t01-unify-turns.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The shared runtime powers buffered, streaming, and process-local background turns. Provider integration and durable external action reservations remain in later chapters.

[^implementation]: `src/py/vertebra/agent/runtime.py` — existing implementation.
