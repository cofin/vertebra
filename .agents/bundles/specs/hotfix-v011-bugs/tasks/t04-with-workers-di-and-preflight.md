---
type: Task
id: "hotfix-v011-bugs:t04"
flow_id: hotfix-v011-bugs
title: "Resolve DI QueueService and preflight --with-workers before bind (#250)"
description: "Resolve QueueService from app dependency_context in WorkerRunner.resolve_queue_service, prevent mount states from shadowing app DI in worker.py, and validate --with-workers before binding TCP in vtb run and vtb dev."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/server/lanes.py"
  - "src/py/vertebra/server/worker.py"
  - "src/py/vertebra/cli/run.py"
  - "src/py/vertebra/cli/dev.py"
files:
  - "src/py/vertebra/server/lanes.py"
  - "src/py/vertebra/server/worker.py"
  - "src/py/vertebra/cli/run.py"
  - "src/py/vertebra/cli/dev.py"
tests:
  - "src/py/tests/unit/server/test_lanes.py"
  - "src/py/tests/unit/cli/test_run_with_workers.py"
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
last_verified_commit: 87d72b6c
last_reviewed_commit: 87d72b6c
verification_evidence: "ruff/mypy/pyright 0 errors + 133 lanes/cli/queue tests passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/server/lanes.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Resolve DI QueueService and preflight --with-workers before bind (#250)

## Objective & Scope Boundary

Resolve QueueService from app dependency_context in WorkerRunner.resolve_queue_service, prevent mount states from shadowing app DI in worker.py, and validate --with-workers before binding TCP in vtb run and vtb dev. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/server/lanes.py` — Primary implementation target.
