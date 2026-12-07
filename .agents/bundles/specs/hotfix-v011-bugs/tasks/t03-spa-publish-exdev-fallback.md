---
type: Task
id: "hotfix-v011-bugs:t03"
flow_id: hotfix-v011-bugs
title: "Handle EXDEV/mountpoint fallback with rollback in SPA _publish (#249)"
description: "Handle OSError(EXDEV) and mountpoint EBUSY in spa._publish with copy-and-replace fallback and rollback from previous while preserving ownership validation and symlink rejection."
worksheet_format: compact
status: stable
state: pending
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/build/spa.py"
files:
  - "src/py/vertebra/build/spa.py"
tests:
  - "src/py/tests/unit/build/test_spa_export.py"
estimated_loc: 120
plan_revision: 1
plan_commit: 0e518262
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
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T12:40:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/build/spa.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Handle EXDEV/mountpoint fallback with rollback in SPA _publish (#249)

## Objective & Scope Boundary

Handle OSError(EXDEV) and mountpoint EBUSY in spa._publish with copy-and-replace fallback and rollback from previous while preserving ownership validation and symlink rejection. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/build/spa.py` — Primary implementation target.
