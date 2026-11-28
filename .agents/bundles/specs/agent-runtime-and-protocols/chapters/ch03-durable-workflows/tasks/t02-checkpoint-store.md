---
type: Task
id: agent-runtime-and-protocols:ch03-durable-workflows:t02
chapter_id: ch03-durable-workflows
title: Persist workflow checkpoints with atomic compare-and-swap
description: Persist workflow checkpoints with atomic compare-and-swap with public-interface regression coverage.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/workflow.py]
files: [src/py/vertebra/agent/workflow_store.py]
tests: [src/py/tests/unit/agent/test_workflow_store.py]
estimated_loc: 230
plan_revision: 2
plan_commit: a1ced285
claimed_by: null
claimed_at: null
commit: 4ab96345
last_verified_commit: 4ab96345
last_verified_at: "2026-11-28T22:19:24.251594+00:00"
verification_evidence: "359 targeted tests, Ruff, mypy, correctness and quality reviews"
sources:
  - id: implementation
    resource: src/py/vertebra/agent/workflow.py
    title: Existing implementation
tags: [agent, tests]
---
# Persist workflow checkpoints with atomic compare-and-swap

## Objective & Scope Boundary

Expose a WorkflowCheckpointStore protocol and in-memory and SQLite implementations. Load and compare-and-swap opaque checkpoint bytes by owner ID and run ID. Use an atomic SQLite write that succeeds for only one contender across store instances and survives a new instance.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Preserve the existing public entry points and stored data compatibility. Use the typed interfaces described by the chapter and retain optional dependencies.

## Test Matrix

Exercise the chapter's positive and failure-path contracts through the listed public-interface tests. Verify buffered, streamed, cancellation, retry or resume behavior where the chapter exposes those modes.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_workflow_store.py
.venv/bin/ruff check src/py/vertebra/agent/workflow_store.py src/py/tests/unit/agent/test_workflow_store.py
```

## Acceptance Criteria

Regression fixtures exercise the behavior described in the objective. The targeted gate passes and the chapter documents its supported behavior.

[^implementation]: `src/py/vertebra/agent/workflow.py` — existing implementation.
