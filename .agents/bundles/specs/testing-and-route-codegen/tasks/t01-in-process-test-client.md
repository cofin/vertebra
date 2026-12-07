---
type: Task
id: "testing-and-route-codegen:t01"
flow_id: testing-and-route-codegen
title: "Add public in-process vertebra.testing TestClient and AsyncTestClient (#254)"
description: "Create vertebra.testing with TestClient, AsyncTestClient, TestResponse, cookie jar, lifespan management, real dispatch pipeline execution, and update docs/usage/testing.md."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "testing-and-route-codegen:t02"
  - "testing-and-route-codegen:t03"
read_set:
  - "src/py/vertebra/testing/__init__.py"
  - "src/py/vertebra/testing/_client.py"
  - "src/py/vertebra/testing/_response.py"
  - "src/py/vertebra/testing/_routing.py"
  - "src/py/vertebra/__init__.py"
  - "docs/usage/testing.md"
files:
  - "src/py/vertebra/testing/__init__.py"
  - "src/py/vertebra/testing/_client.py"
  - "src/py/vertebra/testing/_response.py"
  - "src/py/vertebra/testing/_routing.py"
  - "src/py/vertebra/__init__.py"
  - "docs/usage/testing.md"
tests:
  - "src/py/tests/unit/testing/test_client.py"
estimated_loc: 220
plan_revision: 1
plan_commit: 85e8cb98
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T15:12:00Z"
last_verified_commit: 8cab29af
last_reviewed_commit: 8cab29af
verification_evidence: "ruff/mypy/pyright 0 errors + 15 test_client tests + docstring hygiene passed"
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T15:12:00Z"
commit: null
sources:
  - id: primary
    resource: docs/usage/testing.md
    title: "Primary implementation target"
tags:
  - testing
  - codegen
---

# Add public in-process vertebra.testing TestClient and AsyncTestClient (#254)

## Objective & Scope Boundary

Create vertebra.testing with TestClient, AsyncTestClient, TestResponse, cookie jar, lifespan management, real dispatch pipeline execution, and update docs/usage/testing.md. [^primary].

## Acceptance Criteria

- Behavior implemented cleanly with targeted unit tests and zero lint, typing, or stubtest regressions.

[^primary]: `docs/usage/testing.md` — Primary implementation target.
