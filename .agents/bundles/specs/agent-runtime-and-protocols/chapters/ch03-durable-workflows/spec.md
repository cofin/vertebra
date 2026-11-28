---
type: Spec
flow_id: agent-runtime-and-protocols
title: Execute and revise model-authored plans
description: Execute and revise model-authored plans for Vertebra.
status: stable
state: completed
planning_quality: standard
plan_revision: 2
plan_commit: a1ced285
planning_status: complete
has_chapters: false
chapter_id: ch03-durable-workflows
parent_flow: agent-runtime-and-protocols
depends_on_chapters: [ch02-gemini-and-telemetry]
current_task: null
last_reviewed_commit: 7ab011a7
generated: {by: flow/0.34.1, at: "2026-11-28T20:53:30.535396+00:00"}
sources:
  - id: implementation
    resource: src/py/vertebra/agent/workflow.py
    title: Existing implementation
tags: [agent, workflow, protocols]
---
# Execute and revise model-authored plans

<!-- truth: start -->
Validate typed plans and revisions against an application-owned action registry and caller-visible local, MCP, skill and A2A capabilities. Preserve completed and running nodes at revision boundaries, verify approved tool identity and arguments, and use checkpointed action reservations and stable idempotency keys. Recompute ready nodes after revisions, report progress through LiveState, and pause ambiguous side effects for reconciliation.
<!-- truth: end -->

## 1. Specification, Context & Provenance

Use the existing Vertebra agent, workflow and protocol entry points at `627c6942`. [^implementation]

## 2. Requirements, Concrete Contracts & Architecture

Validate typed plans and revisions against an application-owned action registry and caller-visible local, MCP, skill and A2A capabilities. Preserve completed and running nodes at revision boundaries, verify approved tool identity and arguments, and use checkpointed action reservations and stable idempotency keys. Recompute ready nodes after revisions, report progress through LiveState, and pause ambiguous side effects for reconciliation.

## 3. Documentation & OKF Knowledge Plan

[3/3 files documented]

Update the agent usage, reference and protocol knowledge documentation as each chapter's published behavior lands.

## 4. Requirement-to-Task Traceability Matrix

- agent-runtime-and-protocols:ch03-durable-workflows:t01 implements this chapter's runtime contracts and regression tests.

## 5. Implementation Plan

- [x] [7ab011a7] agent-runtime-and-protocols:ch03-durable-workflows:t01 — Execute and revise model-authored plans (tasks/t01-durable-workflows.md)

- [x] [4ab96345] agent-runtime-and-protocols:ch03-durable-workflows:t02 — Persist workflow checkpoints with atomic compare-and-swap (tasks/t02-checkpoint-store.md)

### Chapter Recovery Checkpoint

Run the touched public-interface tests and Ruff against changed Python files within 60 seconds. Run official protocol conformance and opt-in live model checks at closeout.

## 6. Current State & Remaining Plan Snapshot

The planner validates typed plans against caller-visible tools. The workflow executor uses owner-scoped atomic checkpoints, approval-bound reservations, versioned revisions, and explicit recovery for ambiguous side effects.

[^implementation]: `src/py/vertebra/agent/workflow.py` — existing implementation.
