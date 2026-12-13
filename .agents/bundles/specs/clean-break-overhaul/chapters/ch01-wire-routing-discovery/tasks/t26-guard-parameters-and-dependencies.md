---
type: Task
id: "ch01:t26"
chapter_id: ch01-wire-routing-discovery
title: Bind guard parameters consistently at startup and describe them in OpenAPI
description: Preserve explicit guard injection and positional compatibility while rejecting ambiguous typed inputs.
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["ch01:t22"]
read_set:
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/framework/di/_core.py
  - src/py/vertebra/framework/openapi.py
files:
  - src/py/vertebra/server/_guards.py
  - src/py/vertebra/framework/di/_core.py
  - src/py/vertebra/framework/openapi.py
tests:
  - src/py/tests/unit/framework/test_response_content_type.py
  - src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py
  - src/py/tests/unit/framework/test_di_provider.py
estimated_loc: 160
plan_revision: 4
plan_commit: ea74084
claimed_by: null
claimed_at: null
commit: 67bd21a8
sources:
  - id: guards
    resource: repo:src/py/vertebra/server/_guards.py::_compile_guard_plans
    title: Guard registration and binding
tags: [guards, di, openapi]
---

## Objective & Scope Boundary

Use one set of guard declarations for native dispatch and OpenAPI [^guards]. Litestar proposals #5361 and #4896 inform these cases. Preserve Vertebra's existing callable API, body policy and HTTP error contract.

## Bounded Read Manifest

Inspect the binding, guard plan, handler parameter merge and OpenAPI route inspection functions in the read set.

## Contracts & Edge Cases

Compile keyword-only names once. Keep ordinary positional guards allocation-free for keyword arguments. Reserve the implicit request and route fallback for untyped positional parameters and compatible annotations. Reject unrelated types at registration. Resolve NamedDependency and TypeDependency strings without overriding a caller's own types. Merge direct and transitive guard fields with normal OpenAPI route declarations without duplication.

If a response alias is opaque at runtime, omit its unresolved schema instead of passing it to msgspec.

## Test Matrix

Exercise sync and async keyword-only header guards, invalid typed fallbacks, untyped positional guards, string dependency aliases and direct and provider-backed OpenAPI fields.

## Verification

Run Ruff, mypy on changed modules and focused pytest on DI, guard and OpenAPI tests.

## Acceptance Criteria

A valid keyword-only guard runs once. An unrelated int never receives a request. Required guard headers appear once in the schema. Existing request-scope cleanup and authorization tests pass.

[^guards]: `src/py/vertebra/server/_guards.py::_compile_guard_plans` compiles declarations for guards.
