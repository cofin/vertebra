---
type: Task
id: "ch03:t37"
chapter_id: ch03-sqlspec-data-plane
title: "Capture the response status on request DIContext scopes for plugin-flagged routes"
description: "Add a compile-time capture_response_status flag to _CompiledHandlerPlan, set it from the sqlspec_plugin entry in app state, and record _direct_submit_status on req_ctx in the unguarded and guarded request-scoped invokers before the scope exits."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t01"
  - "ch03:t04"
read_set:
  - "src/py/vertebra/server/_handler_spec.py::compile_handler_spec"
  - "src/py/vertebra/server/_handler_spec.py::_CompiledHandlerPlan"
  - "src/py/vertebra/server/_handler_spec.py::_plan_handler_compilation"
  - "src/py/vertebra/server/_handler_spec.py::_build_sync_scoped_unguarded"
  - "src/py/vertebra/server/_handler_spec.py::_build_async_scoped_unguarded"
  - "src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req"
  - "src/py/vertebra/server/_guards.py::_build_async_scoped_guarded_req"
  - "src/py/vertebra/server/_responses.py::_direct_submit_status"
  - "src/py/tests/unit/server/test_dispatch_handler_spec.py::test_dispatch_sync_fast_path_vs_provider_async_and_sync_to_thread_promotion"
files:
  - src/py/vertebra/storage/_streaming.py
  - src/py/vertebra/server/_responses.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_guards.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
estimated_loc: 170
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: e29ef401
sources:
  - id: handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py::compile_handler_spec"
    title: "Compile-time route handler and DI scope compilation"
  - id: server-guards
    resource: "repo:src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req"
    title: "Guarded request-scoped route invokers"
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_direct_submit_status"
    title: "Status resolution for handler return values"
tags:
  - server
  - handler-spec
  - di
  - sqlspec
---

# Task ch03:t37: Capture the response status on request `DIContext` scopes for plugin-flagged routes

## Objective & Scope Boundary

A route whose dependency graph can check out a SQLSpec session records the status of the handler's return value on its request `DIContext` before that scope closes[^handler-spec][^server-guards][^server-responses]. Teardown callbacks registered through `DIContext.add_teardown` (`ch03:t01`) then read `response_status` to choose commit or rollback. Routes the plugin does not flag compile to the same invoker behavior as today.

In scope:
- `capture_response_status: bool` on `_CompiledHandlerPlan`, computed in `_plan_handler_compilation`.
- Counting context-aware guard dependencies in `has_guard_gen_di`.
- Status capture in the four unguarded and five guarded invokers that own a `req_ctx`.

Out of scope:
- `SQLSpecPlugin.route_requires_session_teardown` itself (`ch03:t02`). This task reads it by attribute from app state and treats a missing attribute as "no capture".
- `DIContext`, `DIRegistry`, and `server/_args.py` (`ch03:t01`).

## Bounded Read Manifest

- `src/py/vertebra/server/_handler_spec.py::compile_handler_spec`: reads `bound_app_ctx.seeds.get(State)` and `app_state.get("inertia_plugin")`; the same lookup shape applies here.
- `src/py/vertebra/server/_handler_spec.py::_CompiledHandlerPlan`: every field is required and `status_code` is already present.
- `src/py/vertebra/server/_handler_spec.py::_plan_handler_compilation`: `guard_di_keys`, `guards_need_di_context`, `handler_di_keys`, `has_di_context_param`, the `has_guard_gen_di` assignment, and the `_CompiledHandlerPlan(...)` call.
- `src/py/vertebra/server/_handler_spec.py::_build_sync_scoped_unguarded` and `::_build_async_scoped_unguarded`: `_invoke_req_handler` and `_invoke_req_only` in each.
- `src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req`: `_invoke_req_handler`, `_invoke_req_no_params`, `_invoke_req_only`.
- `src/py/vertebra/server/_guards.py::_build_async_scoped_guarded_req`: `_invoke_req_handler`, `_invoke_req_only`.
- `src/py/vertebra/server/_responses.py::_direct_submit_status` resolves HTTP status using the response rules in `ch03:t04`.
- `src/py/tests/unit/server/test_dispatch_handler_spec.py`: existing DI and guard dispatch tests to model new tests on.

## Symbol & Signature Contracts

### `src/py/vertebra/server/_handler_spec.py`

1. Add `_direct_submit_status` to the existing `from vertebra.server._responses import (...)` block.
2. Add `capture_response_status: bool` to `_CompiledHandlerPlan` directly after `can_use_sync_fast`.
3. Add a module-level helper:
   ```python
   def _route_captures_response_status(
       app_ctx: DIContext | None,
       registry: DIRegistry | None,
       direct_keys: Sequence[DependencyKey],
       *,
       has_di_context: bool,
   ) -> bool:
       """Return True when the app's SQLSpec plugin reports that this route can check out a session."""
   ```
   - Return `False` when `app_ctx is None`.
   - Read `app_state = app_ctx.seeds.get(State)` and `plugin = app_state.get("sqlspec_plugin") if isinstance(app_state, Mapping) else None`.
   - Read `requires = getattr(plugin, "route_requires_session_teardown", None)` and return `False` when it is not callable.
   - Return `bool(requires(registry, direct_keys, has_di_context=has_di_context))`.
4. In `_plan_handler_compilation`:
   - Set the guard scope flag to `has_guard_gen_di = has_guard_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware`.
   - Before the `return`, compute `capture_response_status = _route_captures_response_status(bound_app_ctx, route_registry, (*handler_di_keys, *guard_di_keys), has_di_context=has_di_context_param or guards_need_di_context)` and pass it to `_CompiledHandlerPlan(...)`.
5. In `_build_sync_scoped_unguarded` and `_build_async_scoped_unguarded`, read `capture = plan.capture_response_status` and `default_status = plan.status_code` once, bind them as closure defaults `_capture: bool = capture` and `_status: int = default_status` on `_invoke_req_handler` and `_invoke_req_only`, and change each body inside the `req_ctx` block to this shape:
   ```python
   result = _h(*_assemble_sync_args(_plans, request, validated, req_ctx))
   if _capture:
       req_ctx.response_status = _direct_submit_status(result, _status)
   return result
   ```
   The async invokers apply the same three lines after `result` is awaited. `_invoke_handler_only` and `_invoke_unscoped` have no `req_ctx` and do not change.

### `src/py/vertebra/server/_guards.py`

1. Add `from vertebra.server._responses import _direct_submit_status` at module level. `_responses.py` imports neither `_guards.py` nor `_handler_spec.py`, so no cycle forms.
2. In `_build_sync_scoped_guarded_req` (`_invoke_req_handler`, `_invoke_req_no_params`, `_invoke_req_only`) and `_build_async_scoped_guarded_req` (`_invoke_req_handler`, `_invoke_req_only`), bind `_capture` and `_status` the same way and apply the same three-line shape where each invoker currently returns the handler result inside its `req_ctx` block.

Pass `has_di_context=True` for guards and provider subgraphs that can resolve dependencies dynamically. Status comes from the handler result before middleware rewrites.

## Edge Cases & Error Semantics

- **No plugin, or a plugin without the method**: `capture_response_status` is `False`, and `HandlerSpec.is_async`, `sync_to_thread`, and `arg_resolver` match what the route compiles to on HEAD.
- **`BackgroundResponse(Response(status=400), ...)`**: `_direct_submit_status` returns `400`.
- Ordinary data uses the route status even when its payload contains fields named `status` or `status_code`.
- **`(409, headers, body)` tuple**: `409` is recorded.
- **Handler raises**: no status is recorded; `req_ctx` exits with the exception and callbacks receive it.
- **Guard rejects the request**: the handler never runs and `response_status` stays `None`.
- **Context-aware guard dependency**: `has_guard_gen_di` is `True`, so `can_use_sync_fast` is `False` and the guarded scoped invoker runs.

## Public-Seam Test Blueprint

- `src/py/tests/unit/server/test_dispatch_handler_spec.py`, using a stub object exposing `route_requires_session_teardown(registry, direct_keys, *, has_di_context=False)` stored under `"sqlspec_plugin"` in the app `State` seed, and a provider that takes `di_context: DIContext` and registers a callback recording `di_context.response_status`:
  - `test_flagged_route_records_response_status_before_request_scope_exit`: parametrized over sync and async handlers and over return values `{"ok": True}` (route `status_code=201`), `Response(status=400, ...)`, and `(409, [], b"")`; the callback observes `201`, `400`, and `409`.
  - Return a struct with `status=500` and a dataclass with `status_code=404` on a 201 route. Both must record 201. Compare the recorded and actual statuses for raw responses with and without an explicit status.
  - `test_flagged_guarded_route_records_response_status`: parametrized over sync and async guarded routes, with and without a handler-scoped dependency.
  - `test_unflagged_route_leaves_response_status_unset`: the stub returns `False`; the callback observes `None`.
  - `test_context_aware_guard_dependency_disables_sync_fast`: a guard depending on a context-aware provider compiles a scoped invoker.

Use the storage descriptor status available at scope exit for signed redirects and byte ranges. Session callbacks own cleanup.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_guards.py src/py/tests/unit/server/test_dispatch_handler_spec.py
uv run --no-sync mypy src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_guards.py
uv run --no-sync pytest src/py/tests/unit/server/test_dispatch_handler_spec.py -q --tb=short
```

## Acceptance Criteria

- [ ] `_CompiledHandlerPlan.capture_response_status` is `True` only when the app-state plugin reports the route.
- [ ] All nine request-scoped invokers record `_direct_submit_status(result, plan.status_code)` on `req_ctx` before the scope exits when the flag is set.
- [ ] A guard dependency with `is_subgraph_context_aware` keeps the route off the sync-fast guarded invoker.
- [ ] The listed tests, `ruff check`, and `mypy` pass.

## Notes & Discoveries

- `src/py/tests/unit/server/test_dispatch_handler_spec.py` imports `vertebra.server._route_matcher` at line 77 on HEAD, and that module no longer exists. `ch01:t20` removes the import; the test module collects once that task lands.
- `SQLSpecPlugin.on_app_init` already stores itself under `app_config.state["sqlspec_plugin"]` (`src/py/vertebra/extensions/sqlspec/native.py:202`).
