---
type: Task
id: "hot-path-debloat:ch01:t03"
chapter_id: ch01-tasks-and-queues
title: "Unify streaming middleware ownership via PendingStream"
description: "Introduce PendingStream to own streaming bodies and background tasks across app, route, flattened-mount, and nested-mount middleware, and unify response coercion in server/responses/coercion.py."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "hot-path-debloat:ch01:t01"
read_set:
  - "src/py/vertebra/server/dispatch/batch.py:740-960"
  - "src/py/vertebra/server/dispatch/batch.py:1160-1280"
  - "src/py/vertebra/server/dispatch/handlers.py:1265-1505"
  - "src/py/vertebra/server/mounts/nested.py:140-265"
  - "src/py/vertebra/server/dispatch/exceptions.py:1010-1080"
  - "src/py/vertebra/server/responses/coercion.py"
files:
  - src/py/vertebra/server/dispatch/batch.py
  - src/py/vertebra/server/dispatch/handlers.py
  - src/py/vertebra/server/mounts/nested.py
  - src/py/vertebra/server/dispatch/exceptions.py
  - src/py/vertebra/server/responses/coercion.py
tests:
  - src/py/tests/unit/server/test_dispatch.py
  - src/py/tests/unit/server/test_mount_pipeline.py
estimated_loc: 280
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: 167052ec0
sources:
  - id: dispatch-batch
    resource: repo:src/py/vertebra/server/dispatch/batch.py
    title: "Middleware streaming sentinel lifecycle"
tags:
  - server
  - streaming
  - middleware
---

# Unify streaming middleware ownership via PendingStream

## Objective & Scope Boundary
Replace identity-based stream matching (`response is special_slot[-1][0]`) and four duplicated sentinel lifecycles with one `PendingStream` owner, delete `_ROUTE_MW_SPECIAL` and `_ROUTE_MW_BG_TASKS`, and unify response coercion in `coercion.py`.[^dispatch-batch]

## Bounded Read Manifest
- `src/py/vertebra/server/dispatch/batch.py:740-960,1160-1280`
- `src/py/vertebra/server/dispatch/handlers.py:1265-1505`
- `src/py/vertebra/server/mounts/nested.py:140-265`
- `src/py/vertebra/server/dispatch/exceptions.py:1010-1080`
- `src/py/vertebra/server/responses/coercion.py`

## Contracts & Edge Cases
- `PendingStream` exposes `mark(raw, response) -> Response`, `async claim(response) -> Any`, `async abandon() -> None`, and holds collected background tasks so they run once after response finalization.
- Middleware that rebuilds a `Response` preserving the sentinel header receives the stream body with merged headers and closes the generator on completion.
- Middleware that replaces the response or raises an exception closes the abandoned async generator immediately.
- `_coerce_middleware_response` and `_default_coerce_response` share one canonical helper in `src/py/vertebra/server/responses/coercion.py`.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Rebuilt response | App, route, flattened mount, and nested mount middleware returning new `Response` copying headers | Stream body delivered with added headers; generator closed |
| Replaced response | Middleware discards `call_next` response and returns 202 | 202 returned; abandoned generator closed |
| Raising middleware | Middleware raises after `call_next` returns stream | Error handled; abandoned generator closed |

## Verification
- `uv run --no-sync pytest src/py/tests/unit/server/test_dispatch.py src/py/tests/unit/server/test_mount_pipeline.py -q`

## Acceptance Criteria
- [ ] All four middleware paths use `PendingStream` and pass rebuilt, replaced, and failing stream tests with zero leaked generators.
