---
type: Task
id: "testing-and-route-codegen:t02"
flow_id: testing-and-route-codegen
title: "Add Route name, include_in_schema, RouteNameCollisionError, route_reverse, and OpenAPI filtering (#281)"
description: "Add name and include_in_schema to Route and all decorators, RouteNameCollisionError and NoRouteMatchFoundException, Vertebra.route_reverse with typed validation and traversal rejection, and OpenAPISpecBuilder filtering/operationId."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/_exceptions.py"
  - "src/py/vertebra/framework/_router.py"
  - "src/py/vertebra/framework/_app.py"
  - "src/py/vertebra/framework/openapi.py"
  - "src/py/vertebra/framework/__init__.py"
  - "src/py/vertebra/__init__.py"
files:
  - "src/py/vertebra/framework/_exceptions.py"
  - "src/py/vertebra/framework/_router.py"
  - "src/py/vertebra/framework/_app.py"
  - "src/py/vertebra/framework/openapi.py"
  - "src/py/vertebra/framework/__init__.py"
  - "src/py/vertebra/__init__.py"
tests:
  - "src/py/tests/unit/framework/test_app.py"
  - "src/py/tests/unit/framework/test_router_di.py"
  - "src/py/tests/unit/framework/test_exceptions.py"
  - "src/py/tests/unit/framework/test_openapi_asyncapi_plugins.py"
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
last_verified_commit: c4013ef1
last_reviewed_commit: c4013ef1
verification_evidence: "ruff/mypy/pyright 0 errors + 234 framework routing/app/openapi tests passed"
created_at: "2026-12-07T14:25:00Z"
updated_at: "2026-12-07T15:12:00Z"
commit: null
sources:
  - id: primary
    resource: src/py/vertebra/framework/_router.py
    title: "Primary implementation target"
tags:
  - testing
  - codegen
---

# Add Route name, include_in_schema, RouteNameCollisionError, route_reverse, and OpenAPI filtering (#281)

## Objective & Scope Boundary

Add name and include_in_schema to Route and all decorators, RouteNameCollisionError and NoRouteMatchFoundException, Vertebra.route_reverse with typed validation and traversal rejection, and OpenAPISpecBuilder filtering/operationId. [^primary].

## Acceptance Criteria

- Behavior implemented cleanly with targeted unit tests and zero lint, typing, or stubtest regressions.

[^primary]: `src/py/vertebra/framework/_router.py` — Primary implementation target.
