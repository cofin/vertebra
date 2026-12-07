---
type: Task
id: "hotfix-v011-bugs:t05"
flow_id: hotfix-v011-bugs
title: "Allow mapping-keyed anonymous lambda Providers in dependencies (#251)"
description: "Defer anonymous Provider key validation from Provider.__post_init__ to unkeyed registration paths so mapping-keyed dependencies={key: Provider(lambda: ..., scope=app)} works while unkeyed registration still raises DIRegistrationError."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/di/_core.py"
  - "src/py/vertebra/framework/di/_registry.py"
files:
  - "src/py/vertebra/framework/di/_core.py"
  - "src/py/vertebra/framework/di/_registry.py"
tests:
  - "src/py/tests/unit/framework/test_di_provider.py"
  - "src/py/tests/unit/framework/test_di_registry.py"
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
last_verified_commit: 9458db0f
last_reviewed_commit: 9458db0f
verification_evidence: "ruff/mypy/pyright 0 errors + 155 DI unit tests passed"
created_at: "2026-12-07T12:40:00Z"
updated_at: "2026-12-07T13:06:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/framework/di/_core.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Allow mapping-keyed anonymous lambda Providers in dependencies (#251)

## Objective & Scope Boundary

Defer anonymous Provider key validation from Provider.__post_init__ to unkeyed registration paths so mapping-keyed dependencies={key: Provider(lambda: ..., scope=app)} works while unkeyed registration still raises DIRegistrationError. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/framework/di/_core.py` — Primary implementation target.
