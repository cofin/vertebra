---
type: Task
id: agent-runtime-and-protocols:ch02-gemini-and-telemetry:t01
chapter_id: ch02-gemini-and-telemetry
title: Implement the native Google model adapter
description: Implement the native Google model adapter with public-interface regression coverage.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/runtime.py, src/py/tests/unit/agent/test_runtime_and_workflows.py]
files: [src/py/vertebra/agent/runtime.py, src/py/vertebra/agent/agents.py, pyproject.toml, uv.lock]
tests: [src/py/tests/unit/agent/test_runtime_and_workflows.py]
estimated_loc: 230
plan_revision: 2
plan_commit: 0442d0ad
claimed_by: null
claimed_at: null
commit: fb76b2b6
last_verified_commit: fb76b2b6
last_verified_at: "2026-11-28T21:51:20.416256+00:00"
verification_evidence: "419 targeted tests, Ruff, mypy, and independent correctness and quality reviews"
sources:
  - id: implementation
    resource: src/py/vertebra/agent/runtime.py
    title: Existing implementation
tags: [agent, tests]
---
# Implement the native Google model adapter

## Objective & Scope Boundary

Use asynchronous GenerateContent and stateless Interactions with explicit Developer API key or Vertex ADC, project and location. Replay signed parts in order and send structured tool responses. Preserve injected clients, hold partial arguments until complete and emit final provider-reported usage only. Use gemini-4-hydrogen with low thinking for the fast default and gemini-4-neon with high thinking for the thinking default. Preserve explicit model overrides.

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
