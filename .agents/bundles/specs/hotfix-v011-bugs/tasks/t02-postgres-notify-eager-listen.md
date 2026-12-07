---
type: Task
id: "hotfix-v011-bugs:t02"
flow_id: hotfix-v011-bugs
title: "Eagerly establish LISTEN in Postgres NotificationSource.subscribe (#248)"
description: "Open the dedicated notification listener and issue LISTEN inside AsyncPostgresNotificationSource.subscribe and SyncPostgresNotificationSource.subscribe, and reuse the open listener in listen()."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/notify.py"
files:
  - "src/py/vertebra/db/adapters/postgres/notify.py"
tests:
  - "src/py/tests/unit/db/adapters/postgres/test_notify.py"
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
last_verified_commit: b1839b91
last_reviewed_commit: b1839b91
verification_evidence: "ruff/mypy/pyright 0 errors + 124 test_notify + 18 test_channels passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/db/adapters/postgres/notify.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Eagerly establish LISTEN in Postgres NotificationSource.subscribe (#248)

## Objective & Scope Boundary

Open the dedicated notification listener and issue LISTEN inside AsyncPostgresNotificationSource.subscribe and SyncPostgresNotificationSource.subscribe, and reuse the open listener in listen(). [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/db/adapters/postgres/notify.py` — Primary implementation target.
