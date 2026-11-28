---
type: Task
id: agent-runtime-and-protocols:ch02-gemini-and-telemetry:t02
chapter_id: ch02-gemini-and-telemetry
title: Implement provider-aware GenAI telemetry
description: Implement provider-aware GenAI telemetry with public-interface regression coverage.
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set: [src/py/vertebra/agent/runtime.py, src/py/tests/unit/agent/test_core_and_observability.py, src/py/tests/unit/telemetry/test_telemetry_and_platform.py]
files: [src/py/vertebra/agent/core/schema.py, src/py/vertebra/agent/telemetry.py, src/py/vertebra/telemetry/genai.py, src/py/vertebra/telemetry/otel.py]
tests: [src/py/tests/unit/agent/test_core_and_observability.py, src/py/tests/unit/telemetry/test_telemetry_and_platform.py]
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
    resource: src/py/vertebra/agent/telemetry.py
    title: Existing implementation
tags: [agent, tests]
---
# Implement provider-aware GenAI telemetry

## Objective & Scope Boundary

Keep local token and duration samples and export optional OpenTelemetry model-attempt spans and metrics. Distinguish requested and resolved models, provider identity, known and unknown usage, cost provenance, retries and terminal outcomes. Observe first chunk timing and preserve trace continuity without exporting content.

## Bounded Read Manifest

Read the implementation and tests listed in frontmatter and the chapter specification. [^implementation]

## Contracts & Edge Cases

Preserve the existing public entry points and stored data compatibility. Use the typed interfaces described by the chapter and retain optional dependencies.

## Test Matrix

Exercise the chapter's positive and failure-path contracts through the listed public-interface tests. Verify buffered, streamed, cancellation, retry or resume behavior where the chapter exposes those modes.

## Verification

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider src/py/tests/unit/agent/test_core_and_observability.py
.venv/bin/ruff check src/py/vertebra/agent/runtime.py src/py/tests/unit/agent/test_core_and_observability.py
```

## Acceptance Criteria

Regression fixtures exercise the behavior described in the objective. The targeted gate passes and the chapter documents its supported behavior.

[^implementation]: `src/py/vertebra/agent/telemetry.py` — existing implementation.
