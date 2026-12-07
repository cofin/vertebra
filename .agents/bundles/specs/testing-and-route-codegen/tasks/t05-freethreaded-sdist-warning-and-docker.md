---
type: Task
id: "testing-and-route-codegen:t05"
flow_id: testing-and-route-codegen
title: "Add free-threaded 3.15t sdist C-extension warning and Docker recipe (#259)"
description: "Detect sdist-only or non-free-threaded native wheel packages in uv.lock and pylock.toml when building for 3.14t/3.15t, emit actionable warnings in CLI/builder, and document a multi-stage 3.15t Docker recipe."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/packaging/standalone.py"
  - "src/py/vertebra/cli/build.py"
  - "docs/usage/packaging-and-deployment.md"
files:
  - "src/py/vertebra/build/packaging/standalone.py"
  - "src/py/vertebra/cli/build.py"
  - "docs/usage/packaging-and-deployment.md"
tests:
  - "src/py/tests/unit/build/packaging/test_standalone.py"
estimated_loc: 220
plan_revision: 1
plan_commit: 85e8cb98
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T14:25:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/build/packaging/standalone.py
    title: "Primary implementation target"
tags:
  - testing
  - codegen
---

# Add free-threaded 3.15t sdist C-extension warning and Docker recipe (#259)

## Objective & Scope Boundary

Detect sdist-only or non-free-threaded native wheel packages in uv.lock and pylock.toml when building for 3.14t/3.15t, emit actionable warnings in CLI/builder, and document a multi-stage 3.15t Docker recipe. [^primary].

## Acceptance Criteria

- Behavior implemented cleanly with targeted unit tests and zero lint, typing, or stubtest regressions.

[^primary]: `src/py/vertebra/build/packaging/standalone.py` — Primary implementation target.
