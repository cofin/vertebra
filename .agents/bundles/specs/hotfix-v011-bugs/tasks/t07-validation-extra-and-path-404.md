---
type: Task
id: "hotfix-v011-bugs:t07"
flow_id: hotfix-v011-bugs
title: "Align validation error extra shape with Litestar and return 404 on path converter mismatch (#280)"
description: "Emit Litestar-compatible {message, key, source} validation extras with nested body field extraction and Validation failed for METHOD PATH detail, and convert path converter ValueError to 404 NotFoundException."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/params/_markers.py"
  - "src/py/vertebra/framework/params/_request.py"
  - "src/py/vertebra/server/_exception_policy.py"
  - "src/py/vertebra/framework/_router.py"
files:
  - "src/py/vertebra/framework/params/_markers.py"
  - "src/py/vertebra/framework/params/_request.py"
  - "src/py/vertebra/server/_exception_policy.py"
  - "src/py/vertebra/framework/_router.py"
tests:
  - "src/py/tests/unit/framework/test_params.py"
  - "src/py/tests/unit/server/test_exception_policy.py"
  - "src/py/tests/unit/server/test_routing.py"
estimated_loc: 120
plan_revision: 1
plan_commit: 0e518262
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T13:06:00Z"
last_verified_commit: 52031df7
last_reviewed_commit: 52031df7
verification_evidence: "ruff/mypy/pyright 0 errors + 248 params/exception/routing tests passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/framework/params/_markers.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Align validation error extra shape with Litestar and return 404 on path converter mismatch (#280)

## Objective & Scope Boundary

Emit Litestar-compatible {message, key, source} validation extras with nested body field extraction and Validation failed for METHOD PATH detail, and convert path converter ValueError to 404 NotFoundException. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/framework/params/_markers.py` — Primary implementation target.
