---
type: Task
id: "ch10:t11"
chapter_id: ch10-framework-server-security-storage
title: "Fix guard exception routing, nested fallback handling, and contextvars propagation (#521)"
description: "Ensure guard exceptions route through configured exception handlers and before_send, prevent nested exception fallback re-entry loops, and propagate contextvars cleanly into dispatched handlers and background tasks."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch10:t09"
read_set:
  - "src/py/vertebra/server/dispatch/guards.py:225-260"
  - "src/py/vertebra/server/dispatch/exceptions.py:218-355"
  - "src/py/vertebra/server/responses/background.py:130-190"
  - "src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:1-140"
files:
  - src/py/vertebra/server/dispatch/guards.py
  - src/py/vertebra/server/dispatch/exceptions.py
  - src/py/vertebra/server/responses/background.py
tests:
  - src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
estimated_loc: 145
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: dispatch-guards
    resource: "repo:src/py/vertebra/server/dispatch/guards.py::_enforce_guards_sync"
    title: "Guard plan enforcement and exception propagation"
  - id: dispatch-exceptions
    resource: "repo:src/py/vertebra/server/dispatch/exceptions.py::handle_exception_async"
    title: "Exception handler dispatch, fallback 500, and before_send hooks"
  - id: dispatch-bg
    resource: "repo:src/py/vertebra/server/responses/background.py::_run_background_tasks_async"
    title: "Background task execution and context propagation"
tags:
  - server
  - guards
  - exceptions
  - contextvars
  - issue-521
completed_at: 2026-12-17T01:24:10Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve GitHub issue `#521` across guard error handling, nested exception handler fallbacks, and `contextvars` propagation into dispatched handlers and background tasks[^dispatch-guards][^dispatch-exceptions][^dispatch-bg].

Scope boundaries:
- Do not modify worker middleware pipeline handling (`batch.py`, owned by `ch10:t09`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/server/dispatch/guards.py:225-260` — guard enforcement builders (`_build_async_scoped_guarded`, `_build_sync_fast_guarded`, `_build_sync_scoped_guarded`)[^dispatch-guards]
- `src/py/vertebra/server/dispatch/exceptions.py:218-355` — `handle_exception_sync`, `handle_exception_async`, `apply_before_send_*`[^dispatch-exceptions]
- `src/py/vertebra/server/responses/background.py:130-190` — `_run_background_tasks_async`, `_run_background_tasks_sync`, `_run_or_schedule_coro`[^dispatch-bg]
- `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py:1-140` — guard and exception dispatch tests

## Symbol & Signature Contracts

1. **`src/py/vertebra/server/dispatch/guards.py`**:
   - Ensure exceptions raised by guards (including `PermissionDeniedError`, `NotAuthorizedException`, `TooManyRequestsException`, and custom guard exceptions) preserve full exception metadata and never bypass configured route/app exception handlers or `before_send` hooks across sync fast, sync scoped, and async scoped guarded invokers.
   - Ensure DI-injected guard parameter errors propagate through the same exception policy with request-scoped `contextvars` intact.
2. **`src/py/vertebra/server/dispatch/exceptions.py`**:
   - Guard against re-entrant exception handler loops when a custom exception handler raises (or when `coerce_response` / `before_send` fails during exception handling), falling back cleanly to `_build_fallback_500` while still running `after_exception` once (`_claim_after_exception_notification`) and invoking `before_send` safely when `run_before_send=True`.
3. **`src/py/vertebra/server/responses/background.py`**:
   - Capture `contextvars.copy_context()` at background task scheduling (`_schedule_coros`, `_run_or_schedule_coro`, `_run_background_tasks_sync` thread offload) and run deferred tasks inside that captured context. Request `ContextVar` values (`TraceContext`, correlation IDs, tenant vars) stay visible in background tasks without leaking across requests.

## Edge Cases & Error Semantics

- **Secondary exception inside handler**: When an exception handler itself raises a different exception type that has another handler registered, avoid unbounded recursion; fall back directly to `_build_fallback_500` on secondary failure and log once.
- **Background task isolation**: Mutating a `ContextVar` inside a background task runs inside a copied context and must not leak to subsequent requests on the worker thread or event loop.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py`**:
  - Add `@pytest.mark.parametrize` tests covering:
    - Guard exceptions (`PermissionDeniedError`, custom exception) routed through custom exception handlers and `before_send`.
    - Secondary exception inside an exception handler falling back safely to `500` without re-entry loops while running `before_send`.
    - `ContextVar` set in middleware/handler preserved inside sync and async `BackgroundTasks` and isolated between consecutive requests.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/server/dispatch/guards.py src/py/vertebra/server/dispatch/exceptions.py src/py/vertebra/server/responses/background.py src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py`
- `uv run --no-sync mypy src/py/vertebra/server/dispatch/guards.py src/py/vertebra/server/dispatch/exceptions.py src/py/vertebra/server/responses/background.py`
- `uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py -q --tb=short`

## Acceptance Criteria

- Guard failures route through configured exception handlers and `before_send` hooks across sync and async invokers.
- Nested exception handler failures terminate cleanly with fallback `500` responses without recursion.
- `contextvars` set during request handling propagate into deferred background tasks without leaking across requests.

## Notes & Discoveries

- Keep worker middleware pipeline handling in `batch.py` untouched (`ch10:t09`).
- `_enforce_guards_sync` / `_enforce_guards_async` now pass `seed_ctx` (`req_ctx` with `app_ctx` fallback) into security context and snapshot resolution so app-scoped security providers resolve consistently when `req_ctx` is absent.
- `handle_exception_sync` / `handle_exception_async` guard against re-entrant exception dispatch via `_IN_EXCEPTION_DISPATCH` and catch coercion/rendering failures in `_finalize_exception_response`, degrading via `_safe_fallback_500` while preserving one-time `after_exception` and `before_send` execution.
- `background.py` captures `contextvars.copy_context()` in `_schedule_coros`, `_run_or_schedule_coro`, `_run_background_tasks_sync`, `_run_background_tasks_async`, and `_run_background_tail_async` and executes each deferred task in an isolated context copy (using `asyncio.create_task(..., context=...)` for awaitables) so request `ContextVar` values remain visible without leaking across requests or worker threads.
- Shared `.agents/bundles/knowledge/` limitation updates remain deferred to `ch12-packaging-and-docs` per the root spec; `uv` required `UV_CACHE_DIR=/tmp/uv-cache` in the read-only sandbox.
