---
type: Task
id: "t20"
chapter_id: ch02-drivers-and-runtime
title: "Bind response callback shape before exception dispatch"
description: "Bind response callback shape before exception dispatch."
worksheet_format: compact
status: draft
state: pending
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/py/vertebra/server/dispatch/exceptions.py::_coerce_with_callback","src/py/vertebra/server/dispatch/handlers.py::_coerce_middleware_response","src/py/vertebra/server/dispatch/batch.py:688-710","src/py/vertebra/server/dispatch/batch.py:1180-1205","src/py/vertebra/server/dispatch/handlers.py:1330-1349","src/py/tests/unit/server/test_exception_policy.py:1-35"]
files: ["src/py/vertebra/server/dispatch/exceptions.py","src/py/vertebra/server/dispatch/handlers.py"]
tests: ["src/py/tests/unit/server/test_exception_policy.py"]
estimated_loc: 145
plan_revision: 1
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: exception-arity
    resource: "repo:src/py/vertebra/server/dispatch/exceptions.py::_coerce_with_callback"
    title: "Bind response callback shape before exception dispatch"
tags: [compatibility]
---
# Bind response callback shape before exception dispatch

## Objective & Scope Boundary

Bind response callback shape before exception dispatch.[^exception-arity] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/py/vertebra/server/dispatch/exceptions.py::_coerce_with_callback`
- `src/py/vertebra/server/dispatch/handlers.py::_coerce_middleware_response`
- `src/py/vertebra/server/dispatch/batch.py:688-710`
- `src/py/vertebra/server/dispatch/batch.py:1180-1205`
- `src/py/vertebra/server/dispatch/handlers.py:1330-1349`
- `src/py/tests/unit/server/test_exception_policy.py:1-35`

## Contracts & Edge Cases

Prepare internal coercers at definition time. Bind two positional inputs and pass `status_code` for an explicit keyword or `**kwargs`. Reject unsupported shapes during preparation. Recognize partials of prepared middleware callbacks without retaining request state. For direct custom callbacks preserve the existing signature check on first use, including required keyword-only status. Cache only the calling convention by callable identity with weak references. Inspect uncachable custom callables directly rather than discarding status or retaining them indefinitely. Never retry a callback after `TypeError`. Preserve request IDs. Test direct and prepared callbacks separately.

## Test Matrix

Exercise sync and async dispatch with legacy, keyword, kwargs, bound and partial callbacks. Disable signature inspection after preparation and assert correct status and exactly one call even on failure. Verify Response passthrough, default encoder and mixed batch child statuses.

## Verification

```sh
uv run --no-sync pytest -q --tb=short src/py/tests/unit/server/test_exception_policy.py
uv run --no-sync ruff check src/py/vertebra/server/dispatch/exceptions.py src/py/vertebra/server/dispatch/handlers.py src/py/tests/unit/server/test_exception_policy.py
```

## Acceptance Criteria

- [ ] Exercise sync and async dispatch with legacy, keyword, kwargs, bound and partial callbacks.
- [ ] Run the listed checks and identify any skipped live cases.
