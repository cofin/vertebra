---
type: Task
id: agent-runtime-and-protocols:ch02-gemini-and-telemetry:t01
chapter_id: ch02-gemini-and-telemetry
title: Build Gemini and Vertex AI reference adapter and observability
description: Build Gemini and Vertex AI reference adapter and observability with public-interface regression coverage.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/runtime.py, src/py/tests/unit/agent/test_runtime_and_workflows.py]
files: [src/py/vertebra/agent/runtime.py]
tests: [src/py/tests/unit/agent/test_runtime_and_workflows.py]
estimated_loc: 230
plan_revision: 1
plan_commit: 627c6942
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: implementation
    resource: src/py/vertebra/agent/runtime.py
    title: Existing implementation
tags: [agent, tests]
---
# Build Gemini and Vertex AI reference adapter and observability

## Objective & Scope Boundary

Use native asynchronous GenerateContent and stateless Interactions for supported environments. Preserve signed parts, tools and tool results. Accept injected clients, Gemini API keys and explicit Vertex ADC locations. Use gemini-3.8-flash as the stock default. Export real normalized usage, request and resolved models, retry, outcome, first chunk and end-to-end time through local and optional OpenTelemetry recorders. Treat unknown usage and cost as unknown.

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
