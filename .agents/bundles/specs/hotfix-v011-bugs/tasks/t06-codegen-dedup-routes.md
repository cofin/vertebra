---
type: Task
id: "hotfix-v011-bugs:t06"
flow_id: hotfix-v011-bugs
title: "Deduplicate trailing-slash MCP/A2A keys in routes.ts and types.d.ts (#252)"
description: "Exclude trailing-slash MCP/A2A alias routes from schema/codegen, sanitize dots in _operation_id for .well-known paths, and deduplicate emitted route keys in routes.ts and types.d.ts."
worksheet_format: compact
status: stable
state: pending
priority: P0
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/agent/mcp/routes.py"
  - "src/py/vertebra/agent/a2a/routes.py"
  - "src/py/vertebra/build/codegen/_metadata.py"
  - "src/py/vertebra/build/codegen/_typescript.py"
files:
  - "src/py/vertebra/agent/mcp/routes.py"
  - "src/py/vertebra/agent/a2a/routes.py"
  - "src/py/vertebra/build/codegen/_metadata.py"
  - "src/py/vertebra/build/codegen/_typescript.py"
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_typescript.py"
  - "src/py/tests/unit/build/codegen/test_codegen_suite.py"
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
    resource: src/py/vertebra/agent/mcp/routes.py
    title: "Primary implementation target"
tags:
  - hotfix
---

# Deduplicate trailing-slash MCP/A2A keys in routes.ts and types.d.ts (#252)

## Objective & Scope Boundary

Exclude trailing-slash MCP/A2A alias routes from schema/codegen, sanitize dots in _operation_id for .well-known paths, and deduplicate emitted route keys in routes.ts and types.d.ts. [^primary].

## Acceptance Criteria

- Behavior fixed with targeted negative and regression unit tests passing cleanly under strict Ruff, Mypy, Pyright, and Clippy.

[^primary]: `src/py/vertebra/agent/mcp/routes.py` — Primary implementation target.
