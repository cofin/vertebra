---
type: Task
id: agent-runtime-and-protocols:ch01-unify-turns:t01
chapter_id: ch01-unify-turns
title: Unify agent turn execution
description: Unify agent turn execution with public-interface regression coverage.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/runtime.py, src/py/vertebra/agent/agents.py, src/py/vertebra/agent/controller.py, src/py/vertebra/agent/core/sse.py, src/py/vertebra/agent/plugin.py, src/py/tests/unit/agent/test_runtime_and_workflows.py]
files: [src/py/vertebra/agent/runtime.py, src/py/vertebra/agent/agents.py, src/py/vertebra/agent/controller.py, src/py/vertebra/agent/core/sse.py, src/py/vertebra/agent/plugin.py]
tests: [src/py/tests/unit/agent/test_runtime_and_workflows.py]
estimated_loc: 230
plan_revision: 1
plan_commit: 627c6942
claimed_by: null
claimed_at: null
commit: 1c16948b
last_verified_commit: 1c16948b
last_verified_at: "2026-11-28T21:29:22.237284+00:00"
verification_evidence: "336 targeted tests, Ruff, mypy, and independent correctness and quality reviews"
sources:
  - id: implementation
    resource: src/py/vertebra/agent/runtime.py
    title: Existing implementation
tags: [agent, tests]
---
# Unify agent turn execution

## Objective & Scope Boundary

Run buffered and SSE turns through a common turn engine. Preserve ordered tool-only assistant messages and structured tool results through session persistence. Keep public frame and response types, with internal durable replay state. Resolve optional per-agent providers at handoff while retaining legacy injected providers. Share budget, confirmation, retry, cancellation, and terminal-state semantics with queued dispatch, and bind queued event access to the owner.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Preserve the existing public entry points and stored data compatibility. Use the typed interfaces described by the chapter and retain optional dependencies.

## Test Matrix

Exercise the chapter's positive and failure-path contracts through the listed public-interface tests. Verify buffered, streamed, cancellation, retry or resume behavior where the chapter exposes those modes.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_runtime_and_workflows.py
.venv/bin/ruff check src/py/vertebra/agent/runtime.py src/py/tests/unit/agent/test_runtime_and_workflows.py
```

## Acceptance Criteria

Regression fixtures exercise the behavior described in the objective. The targeted gate passes and the chapter documents its supported behavior.

[^implementation]: `src/py/vertebra/agent/runtime.py` — existing implementation.
