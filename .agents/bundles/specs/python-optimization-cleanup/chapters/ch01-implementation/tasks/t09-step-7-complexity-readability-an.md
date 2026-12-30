---
type: Task
id: python-optimization-cleanup:ch01:t09
chapter_id: ch01-implementation
title: "Step 7: Complexity, Readability, and Slop Cleanup"
description: "Decompose the 26 functions exceeding McCabe complexity 56 (starting with `agent/mcp/_core/subscriptions.py::_handle_subscriptions_listen` at 89, `cli/build.py::build` at 84, `server/dispatch/handlers.py::_plan_handler_compilation` at 82 and `_compile_guarded_cached_spec` at 71, `agent/workflow/_schema.py::_validate_value_node` at 73, `build/packaging/onefile.py::_build_project_pack_config` at 72, `extensions/fastapi/fastpath.py::_compile_routes_from_table` at 70, `framework/openapi.py::_inspect_route` at 68, `extensions/sqlspec/driver/helpers.py::map_native_database_exception` at 68, `build/codegen/_json_schema.py::json_schema_to_type_node` at 67, and `server/dispatch/batch.py::dispatch_batch` at 64)."
status: draft
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - agent/mcp/_core/subscriptions.py
  - cli/build.py
  - server/dispatch/handlers.py
  - agent/workflow/_schema.py
  - build/packaging/onefile.py
  - extensions/fastapi/fastpath.py
  - framework/openapi.py
  - extensions/sqlspec/driver/helpers.py
  - build/codegen/_json_schema.py
  - server/dispatch/batch.py
  - pyproject.toml
  - partial.args
  - alchemy/providers.py
  - di/registry.py
  - framework/app/routing.py
  - utils/serializers/_zero_copy.py
files:
  - agent/mcp/_core/subscriptions.py
  - cli/build.py
  - server/dispatch/handlers.py
  - agent/workflow/_schema.py
  - build/packaging/onefile.py
  - extensions/fastapi/fastpath.py
  - framework/openapi.py
  - extensions/sqlspec/driver/helpers.py
  - build/codegen/_json_schema.py
  - server/dispatch/batch.py
  - pyproject.toml
  - partial.args
  - alchemy/providers.py
  - di/registry.py
  - framework/app/routing.py
  - utils/serializers/_zero_copy.py
tests: []
estimated_loc: 80
plan_revision: 1
plan_commit: b6e4ee5
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
generated:
  by: agent:bb-planner
  at: 2026-12-30T02:28:31Z
created_at: 2026-12-30T02:28:31Z
commit: 8c7737cec
tags: [feature]
sources:
  - id: plan-artifact
    resource: artifact://implementation_plan.md
    title: "Source implementation plan"
completed_at: 2026-12-30T05:33:00Z
---

# Step 7: Complexity, Readability, and Slop Cleanup

## Objective & Scope Boundary
Decompose the 26 functions exceeding McCabe complexity 56 (starting with `agent/mcp/_core/subscriptions.py::_handle_subscriptions_listen` at 89, `cli/build.py::build` at 84, `server/dispatch/handlers.py::_plan_handler_compilation` at 82 and `_compile_guarded_cached_spec` at 71, `agent/workflow/_schema.py::_validate_value_node` at 73, `build/packaging/onefile.py::_build_project_pack_config` at 72, `extensions/fastapi/fastpath.py::_compile_routes_from_table` at 70, `framework/openapi.py::_inspect_route` at 68, `extensions/sqlspec/driver/helpers.py::map_native_database_exception` at 68, `build/codegen/_json_schema.py::json_schema_to_type_node` at 67, and `server/dispatch/batch.py::dispatch_batch` at 64).[^plan-artifact]

## Bounded Read Manifest
- `agent/mcp/_core/subscriptions.py`
- `cli/build.py`
- `server/dispatch/handlers.py`
- `agent/workflow/_schema.py`
- `build/packaging/onefile.py`
- `extensions/fastapi/fastpath.py`
- `framework/openapi.py`
- `extensions/sqlspec/driver/helpers.py`
- `build/codegen/_json_schema.py`
- `server/dispatch/batch.py`
- `pyproject.toml`
- `partial.args`
- `alchemy/providers.py`
- `di/registry.py`
- `framework/app/routing.py`
- `utils/serializers/_zero_copy.py`

## Contracts & Edge Cases
- Preserve public contracts and handle empty or invalid inputs explicitly.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Baseline | Valid input | Expected output |

## Verification
- Fast check: `make lint`
- Chapter check: `make test`

## Acceptance Criteria
- [ ] Implementation and public-seam tests pass.
