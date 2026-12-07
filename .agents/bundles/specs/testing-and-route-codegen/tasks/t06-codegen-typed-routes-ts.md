---
type: Task
id: "testing-and-route-codegen:t06"
flow_id: testing-and-route-codegen
title: "Emit typed route(), wsUrl(), createRoutes(), schema-hidden opt-in, and collision checks in codegen (#281)"
description: "Support include_in_schema=False + opt={vertebra_route} opt-in in RouteCollector, filter hidden routes in OpenAPIGenerator, sanitize non-identifier names in TypeScriptGenerator/validators, emit typed route()/wsUrl()/createRoutes() in routes.ts passing tsc --strict --noUncheckedIndexedAccess."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "testing-and-route-codegen:t02"
read_set:
  - "src/py/vertebra/build/codegen/_metadata.py"
  - "src/py/vertebra/build/codegen/_typescript.py"
  - "src/py/vertebra/build/codegen/openapi.py"
  - "src/py/vertebra/build/codegen/_emitter.py"
  - "src/py/vertebra/build/codegen/_manifest.py"
files:
  - "src/py/vertebra/build/codegen/_metadata.py"
  - "src/py/vertebra/build/codegen/_typescript.py"
  - "src/py/vertebra/build/codegen/openapi.py"
  - "src/py/vertebra/build/codegen/_emitter.py"
  - "src/py/vertebra/build/codegen/_manifest.py"
tests:
  - "src/py/tests/unit/build/codegen/test_codegen_typescript.py"
  - "src/py/tests/unit/build/codegen/test_codegen_suite.py"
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
last_verified_commit: df7829b7
last_reviewed_commit: df7829b7
verification_evidence: "ruff/mypy/pyright 0 errors + 64 codegen tests including live tsc --strict --noUncheckedIndexedAccess and bun passed"
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T15:12:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/build/codegen/_typescript.py
    title: "Primary implementation target"
tags:
  - testing
  - codegen
---

# Emit typed route(), wsUrl(), createRoutes(), schema-hidden opt-in, and collision checks in codegen (#281)

## Objective & Scope Boundary

Support include_in_schema=False + opt={vertebra_route} opt-in in RouteCollector, filter hidden routes in OpenAPIGenerator, sanitize non-identifier names in TypeScriptGenerator/validators, emit typed route()/wsUrl()/createRoutes() in routes.ts passing tsc --strict --noUncheckedIndexedAccess. [^primary].

## Acceptance Criteria

- Behavior implemented cleanly with targeted unit tests and zero lint, typing, or stubtest regressions.

[^primary]: `src/py/vertebra/build/codegen/_typescript.py` — Primary implementation target.
