---
type: Task
id: "ch03:t01"
chapter_id: ch03-sqlspec-data-plane
title: "Add DIContext attachments, response_status, callback teardown, and provider DIContext injection"
description: "Extend DIContext with lazily allocated attachments, a response_status slot, and LIFO teardown callbacks unwound in _close_sync and _close_async; record ProviderPlan.context_param and transitive is_subgraph_context_aware in DIRegistry; and keep DIContext-aware sync subgraphs off solve_sync_fast in server/_args.py."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/di/_context.py:106-192"
  - "src/py/vertebra/framework/di/_context.py:299-345"
  - "src/py/vertebra/framework/di/_context.py:639-671"
  - "src/py/vertebra/framework/di/_context.py:720-730"
  - "src/py/vertebra/framework/di/_context.py:778-840"
  - "src/py/vertebra/framework/di/_context.py:913-1016"
  - "src/py/vertebra/framework/di/_context.py:1166-1190"
  - "src/py/vertebra/framework/di/_registry.py:64-101"
  - "src/py/vertebra/framework/di/_registry.py:273-358"
  - "src/py/vertebra/framework/di/_registry.py:458-465"
  - "src/py/vertebra/framework/di/_registry.py:536-665"
  - "src/py/vertebra/server/_args.py:257-294"
  - "src/py/vertebra/server/_args.py:510-550"
  - "src/py/vertebra/server/_args.py:571-590"
  - "src/py/vertebra/server/_args.py:632-650"
  - "src/py/vertebra/server/_args.py:703-717"
  - "src/py/tests/unit/framework/test_di_context.py:1-140"
  - "src/py/tests/unit/framework/test_di_registry.py:1-120"
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/di/_registry.py
  - src/py/vertebra/server/_args.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_di_registry.py
estimated_loc: 230
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: 31e73c2c
sources:
  - id: di-context
    resource: "repo:src/py/vertebra/framework/di/_context.py::DIContext"
    title: "DI v3 runtime scope container and LIFO teardown"
  - id: di-registry
    resource: "repo:src/py/vertebra/framework/di/_registry.py::ProviderPlan"
    title: "DI provider plan compilation and special parameter metadata"
  - id: server-args
    resource: "repo:src/py/vertebra/server/_args.py::_can_solve_subgraph_sync_fast"
    title: "Sync-fast DI eligibility and argument resolver compilation"
tags:
  - di
  - framework
  - sqlspec
  - lifecycle
---

# Task ch03:t01: Add `DIContext` attachments, `response_status`, callback teardown, and provider `DIContext` injection

## Objective & Scope Boundary

A provider can ask for the active `DIContext` by annotation, store per-scope state on it, and register a callback that runs when the scope closes[^di-context][^di-registry]. Sync routes whose dependency graph contains such a provider run inside a scoped `DIContext` invoker instead of `DIContext.solve_sync_fast`[^server-args]. `SQLSpecPlugin` uses this in `ch03:t02` to drop its plugin-wide lock and app-global hooks.

In scope:
- Three lazily allocated slots on `DIContext` (`_attachments`, `_response_status`, `_teardown_callbacks`) with public accessors and `add_teardown`.
- LIFO callback unwinding in `DIContext._close_sync` and `DIContext._close_async`, which `close()`, `aclose()`, `__exit__`, and `__aexit__` all call.
- `ProviderPlan.context_param` and transitive `ProviderPlan.is_subgraph_context_aware`, computed in `DIRegistry.freeze()`.
- Rejecting context-aware plans in `DIRegistry.is_pure_sync_no_gen`, `DIContext.solve_sync_fast`, `_can_solve_subgraph_sync_fast`, and the `has_gen_di` flag that `_build_sync_arg_resolver` reads.

Out of scope:
- `SQLSpecPlugin` (`ch03:t02`) and status capture in `server/_handler_spec.py` and `server/_guards.py` (`ch03:t37`).
- Handler-level `DIContext` parameters. `_compile_handler_param_plans` already plans them as `kind="di_context"` (`src/py/vertebra/server/_args.py:537-550`).

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py:106-192`: `DIContext.__slots__`, `__init__` (child scopes start with `self._lock = None`), and `_ensure_lock`.
- `src/py/vertebra/framework/di/_context.py:299-345`: `solve_sync_fast` and its `is_subgraph_async` and generator rejections at lines 334–339.
- `src/py/vertebra/framework/di/_context.py:639-671`: `reopen`, `close`, `aclose`, `__exit__`, and `__aexit__`.
- `src/py/vertebra/framework/di/_context.py:720-730`: `_append_teardown`, the locking pattern `add_teardown` copies.
- `src/py/vertebra/framework/di/_context.py:778-840`: `_build_non_dep_kwargs` and the `plan.has_params` branch in `_instantiate_sync`.
- `src/py/vertebra/framework/di/_context.py:913-1016`: `_close_sync` and `_close_async`.
- `src/py/vertebra/framework/di/_context.py:1166-1190`: `_raise_teardown_errors` and `_await_shielded`.
- `src/py/vertebra/framework/di/_registry.py:64-101`: `ProviderPlan` fields.
- `src/py/vertebra/framework/di/_registry.py:273-358`: `DIRegistry.freeze()`.
- `src/py/vertebra/framework/di/_registry.py:458-465`: `is_pure_sync_no_gen`.
- `src/py/vertebra/framework/di/_registry.py:536-665`: `_resolve_provider_dependencies`, called only from `freeze()` at line 309.
- `src/py/vertebra/server/_args.py:257-294`: `_can_solve_subgraph_sync_fast`.
- `src/py/vertebra/server/_args.py:510-550`, `571-590`, `632-650`: `_compile_handler_param_plans` and its two `has_gen_di` assignments at lines 577 and 637.
- `src/py/vertebra/server/_args.py:703-717`: `_build_sync_arg_resolver` returning `None` when `plan.has_gen_di` is set.
- `src/py/tests/unit/framework/test_di_context.py:1-140` and `src/py/tests/unit/framework/test_di_registry.py:1-120`: imports and existing fixtures.

## Symbol & Signature Contracts

### `src/py/vertebra/framework/di/_context.py`

1. Add `"_attachments"`, `"_response_status"`, and `"_teardown_callbacks"` to `DIContext.__slots__` in alphabetical position. Add the class attribute `__vertebra_di_context__: ClassVar[bool] = True` directly under the class docstring and import `ClassVar` from `typing`.
2. In `__init__`, after `self._teardown` is set, assign:
   ```python
   self._attachments: dict[Any, Any] | None = None
   self._response_status: int | None = None
   self._teardown_callbacks: list[tuple[Callable[[DIContext, BaseException | None], Any], bool]] | None = None
   ```
3. Add these members after the `closed` property:
   ```python
   @property
   def response_status(self) -> int | None:
       """Return the HTTP status recorded for this scope, or None when none was recorded."""

   @response_status.setter
   def response_status(self, value: int | None) -> None:
       """Record the HTTP status that teardown callbacks read."""

   def get_attachment(self, key: Any, default: Any = None) -> Any:
       """Return the value stored under key on this scope, or default."""

   def set_attachment(self, key: Any, value: Any) -> None:
       """Store value under key on this scope."""

   def pop_attachment(self, key: Any, default: Any = None) -> Any:
       """Remove and return the value stored under key on this scope, or default."""

   def add_teardown(
       self,
       callback: Callable[[DIContext, BaseException | None], Any],
       *,
       is_async: bool = False,
   ) -> None:
       """Register a callback that runs in LIFO order before generator teardowns when this scope closes."""
   ```
   - `get_attachment` and `pop_attachment` return `default` without allocating when `self._attachments is None`. `set_attachment` allocates the dict on first use. Initialize the dictionary once under the existing striped guard so concurrent first writers keep both values. Reads, pops and subsequent writes use the local dictionary directly.
   - `add_teardown` mirrors `_append_teardown`: inside `with self._ensure_lock():` raise `DIContextClosedError(f"Cannot register teardown on closed DIContext for scope {self._scope!r}")` when `self._closed`, allocate the list on first use, and append `(callback, is_async)`.
4. In `_build_non_dep_kwargs`, after the `default_params` loop, add `if plan.context_param is not None: kwargs[plan.context_param] = self`.
5. In `solve_sync_fast`, directly after the `plan.is_subgraph_async` check at line 334, add:
   ```python
   if plan.is_subgraph_context_aware:
       msg = f"Cannot resolve DIContext-aware dependency {format_dependency_key(key)} via solve_sync_fast"
       raise DIScopeError(msg)
   ```
6. Add two module-level helpers next to `_step_sync_teardown`:
   ```python
   def _step_sync_callback(
       callback: Callable[[DIContext, BaseException | None], Any],
       is_async: bool,
       ctx: DIContext,
       active_exc: BaseException | None,
   ) -> BaseException | None:
       """Run one sync teardown callback and return the error it raised, or None."""

   async def _step_async_callback(
       callback: Callable[[DIContext, BaseException | None], Any],
       ctx: DIContext,
       active_exc: BaseException | None,
   ) -> BaseException | None:
       """Run one teardown callback, await an awaitable result, and return the error it raised, or None."""
   ```
   - `_step_sync_callback` returns `DIScopeError("Cannot run async DIContext teardown callback synchronously; use aclose() or async with")` without calling `callback` when `is_async` is `True`. Otherwise it calls `callback(ctx, active_exc)` inside `try/except BaseException as err: return err`. When the result is awaitable it closes a coroutine result (`inspect.iscoroutine(result)` then `result.close()`) and returns the same `DIScopeError`.
   - `_step_async_callback` calls `callback(ctx, active_exc)`, awaits the result when `inspect.isawaitable(result)`, and returns any `BaseException` it catches.
7. In `_close_sync` and `_close_async`:
   - On the `lock is None` path, set `self._attachments = None` and `self._response_status = None` before `return`.
   - Under `with lock:`, snapshot `self._teardown_callbacks` into a local `callbacks` list and set the slot to `None`, alongside the existing `entries` snapshot.
   - Replace `if not entries: return` with `if not entries and not callbacks:`, clearing both slots before that `return`.
   - Run `for callback, is_async in reversed(callbacks)` before the `entries` loop. `_close_sync` calls `_step_sync_callback(callback, is_async, self, exc)`. `_close_async` calls `await _await_shielded(_step_async_callback(callback, self, exc))` and tracks `cancel_err` into `deferred_cancel` exactly as the `entry.is_async` branch at lines 983–985 does. Append each returned error that is not `None` and `is not exc` to `errors`.
   - After the `entries` loop and before `_raise_teardown_errors(errors)`, set `self._attachments = None` and `self._response_status = None`.

### `src/py/vertebra/framework/di/_registry.py`

1. Add two defaulted fields at the end of `ProviderPlan`, each with a one-line attribute docstring:
   - `context_param: str | None = None`
   - `is_subgraph_context_aware: bool = False`
2. Add a module-level helper:
   ```python
   def _is_di_context_annotation(annotation: Any) -> bool:
       """Return True when annotation, or the non-None member of an Optional, is the DIContext class."""
       inner = unwrap_optional_type(annotation)
       return isinstance(inner, type) and getattr(inner, "__vertebra_di_context__", False) is True
   ```
   `_registry.py` cannot import `DIContext` at module level because `_context.py` imports `_registry.py`; the class attribute is the marker.
3. In `_resolve_provider_dependencies`:
   - Append `str | None` as an eighth element of the return annotation. Return `(), (), (), (), (), (), [], None` when `provider.fn is None`, and append `context_param` to the final return tuple.
   - Initialize `context_param: str | None = None`. In the binding loop, directly after the variadic check, add:
     ```python
     if binding.marker is None and _is_di_context_annotation(binding.annotation):
         if context_param is not None:
             msg = f"Provider {format_dependency_key(key)} declares more than one DIContext parameter"
             raise DIRegistrationError(msg)
         context_param = binding.name
         continue
     ```
4. In `freeze()`:
   - Add `context_param_by_key: dict[DependencyKey, str | None] = {}`, set it to `None` in the seed branch, and unpack the eighth tuple element into it.
   - Inside the `topo_order` loop compute `context_param = context_param_by_key[key]` and `is_subgraph_context_aware = context_param is not None or any(child.is_subgraph_context_aware for child in child_plans)`.
   - Pass `context_param=context_param` and `is_subgraph_context_aware=is_subgraph_context_aware` to `ProviderPlan(...)`, and change `has_params` to `bool(dep_entries or seed_entries or request_entries or default_entries or context_param is not None)`.
5. In `is_pure_sync_no_gen`, add `or plan.is_subgraph_context_aware` to the rejection at line 463.

### `src/py/vertebra/server/_args.py`

1. In `_can_solve_subgraph_sync_fast`, add `or root_plan.is_subgraph_context_aware` to the rejection at line 268.
2. In `_compile_handler_param_plans`, change both assignments at lines 577 and 637 to `has_gen_di = has_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware`. `_build_sync_arg_resolver` then returns `None` for these routes, and `_plan_handler_compilation` in `src/py/vertebra/server/_handler_spec.py` computes `can_use_sync_fast = False` from the same flag.

## Edge Cases & Error Semantics

- **Untouched child scope**: a scope that never calls `set_attachment` or `add_teardown` keeps `_lock`, `_attachments`, and `_teardown_callbacks` at `None` and allocates nothing extra.
- **Child scope with a callback**: `add_teardown` creates the lock through `_ensure_lock()`, so `close()`, `aclose()`, `with`, and `async with` all reach the callback loop.
- **Callback raising**: the remaining callbacks and every generator teardown still run. One error re-raises as itself and several re-raise through `_raise_teardown_errors`.
- **Async callback in a sync close**: `DIScopeError` is collected, a coroutine result is closed, and no `RuntimeWarning` for an unawaited coroutine is emitted.
- **Nested scopes**: attachments and callbacks belong to the scope they were registered on.
- **`DIContext | None` and string annotations**: `inspect_callable_bindings` resolves string annotations before `_is_di_context_annotation` runs, and `unwrap_optional_type` handles the Optional form.
- **`Annotated[DIContext, Dependency(...)]`**: `binding.marker` is set, so the parameter stays an ordinary dependency.
- **Transitive graph**: when `UserService` depends on a provider that takes `di_context: DIContext`, the `UserService` plan has `is_subgraph_context_aware is True`.
- **Root scope `reopen()`**: closing set `_teardown_callbacks` to `None`, so a reopened root starts with no callbacks.

## Public-Seam Test Blueprint

- `src/py/tests/unit/framework/test_di_context.py`:
  - `test_attachments_lazy_and_isolated`: `_attachments is None` before the first `set_attachment`; `get_attachment` and `pop_attachment` round-trip; a child scope does not see its parent's attachments.
  - `test_response_status_property_and_cleanup`: a callback reads `ctx.response_status == 201` during teardown and the property is `None` after the scope exits.
  - `test_child_scope_teardown_callbacks_lifo`: parametrized over `with`, `async with`, `close()`, and `aclose()`; a child scope with two callbacks and one generator provider records `["cb2", "cb1", "provider_cleanup"]`.
  - `test_teardown_callback_receives_body_exception_and_runs_remaining`: the callback receives the exception raised in the body, and a later callback still runs after an earlier one raises.
  - `test_async_teardown_callback_in_sync_scope_raises_di_scope_error`: parametrized over `is_async=True` and a sync-registered callback returning a coroutine; `pytest.warns` is not triggered.
  - `test_add_teardown_on_closed_scope_raises`: `DIContextClosedError`.
  - `test_solve_sync_fast_rejects_context_aware_provider`: `DIScopeError` for the provider and for a dependent of it.
- `src/py/tests/unit/framework/test_di_registry.py`:
  - `test_provider_injects_di_context_sync_and_async`: `plan.context_param == "di_context"`, `plan.is_subgraph_context_aware is True`, `plan.has_params is True`, the name is absent from `plan.dep_params`, `registry.is_pure_sync_no_gen([key])` is `False`, and the provider receives the scope it is resolved in.
  - `test_transitive_context_aware_flag_and_sync_fast_check`: the dependent plan is context-aware and `_can_solve_subgraph_sync_fast` returns `False`.
  - `test_provider_with_two_di_context_parameters_is_rejected`: `DIRegistrationError`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/di/_registry.py src/py/vertebra/server/_args.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_registry.py
uv run --no-sync mypy src/py/vertebra/framework/di src/py/vertebra/server/_args.py
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_registry.py -q --tb=short
```

## Acceptance Criteria

- [x] `DIContext` exposes `response_status`, `get_attachment`, `set_attachment`, `pop_attachment`, and `add_teardown`, and allocates their storage on first use.
- [x] `_close_sync` and `_close_async` run callbacks in LIFO order before generator teardowns and clear attachments and `response_status` on every exit path.
- [x] `ProviderPlan` carries `context_param` and `is_subgraph_context_aware`, and `has_params` is `True` when `context_param` is set.
- [x] `is_pure_sync_no_gen`, `solve_sync_fast`, `_can_solve_subgraph_sync_fast`, and `has_gen_di` all treat a context-aware plan as not sync-fast.
- [x] The listed tests, `ruff check`, and `mypy` pass, and the edited Python has no inline `#` comments.

## Notes & Discoveries

- `ProviderPlan` is `msgspec.Struct, frozen=True` with the default `gc=True` on HEAD; the two new fields need no struct option change.
- `_await_shielded` raises when its coroutine raises, so `_step_async_callback` returns the error instead of raising it.
