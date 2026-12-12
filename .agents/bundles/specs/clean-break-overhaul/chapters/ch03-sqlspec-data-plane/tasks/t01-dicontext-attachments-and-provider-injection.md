---
type: Task
id: "ch03:t01"
chapter_id: ch03-sqlspec-data-plane
title: "Add DIContext attachments, response_status, callback teardown, and provider DIContext injection"
description: "Extend DIContext with lazily initialized per-request attachments, response_status tracking, and callable LIFO teardown hooks in _close_sync and _close_async; extend DIRegistry ProviderPlan with context_param and transitive is_subgraph_context_aware; and guard sync-fast compilation in server/_args.py."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/framework/di/_context.py:106-195"
  - "src/py/vertebra/framework/di/_context.py:299-380"
  - "src/py/vertebra/framework/di/_context.py:645-660"
  - "src/py/vertebra/framework/di/_context.py:720-1009"
  - "src/py/vertebra/framework/di/_registry.py:64-125"
  - "src/py/vertebra/framework/di/_registry.py:273-360"
  - "src/py/vertebra/framework/di/_registry.py:458-665"
  - "src/py/vertebra/server/_args.py:257-295"
  - "src/py/vertebra/server/_args.py:565-715"
  - "src/py/tests/unit/framework/test_di_context.py:1-140"
  - "src/py/tests/unit/framework/test_di_registry.py:1-120"
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/di/_registry.py
  - src/py/vertebra/server/_args.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_di_registry.py
estimated_loc: 165
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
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

Add request-scoped storage and teardown callbacks directly on `DIContext`, allow DI providers to request the active `DIContext` by type annotation, and keep `DIContext`-aware sync dependency subgraphs off the context-free `solve_sync_fast` path[^di-context][^di-registry][^server-args]. This removes the need for plugins such as `SQLSpecPlugin` to maintain process-global locked dictionaries or app-global response hooks.

In scope:
- Lazily allocated per-context attachment store, `response_status` attribute, and LIFO teardown callback list unwound in `DIContext._close_sync` and `DIContext._close_async` (covering both `close()`/`aclose()` and `__exit__`/`__aexit__`).
- Compile-time detection of a `DIContext`-annotated parameter on `ProviderPlan.context_param` plus transitive `ProviderPlan.is_subgraph_context_aware` in `DIRegistry`, injecting `self` during provider resolution and excluding `DIContext`-aware plans from `DIRegistry.is_pure_sync_no_gen` and `DIContext.solve_sync_fast`.
- Updating `server/_args.py` (`_can_solve_subgraph_sync_fast` and `_compile_handler_params` / `_build_sync_arg_resolver`) so sync routes depending on any `DIContext`-aware provider always execute inside a scoped `DIContext` invoker rather than `solve_sync_fast`.
- Unit tests covering attachment CRUD, child-scope callback teardown via both `close()`/`aclose()` and context-manager exits, LIFO ordering before generator teardowns, `DIScopeError` on async callbacks in sync scopes, and `DIContext` provider injection.

Out of scope:
- Modifying `SQLSpecPlugin`, `compile_handler_spec`, or `server/_guards.py` (owned by `ch03:t02`).
- Changing non-`DIContext` special parameter bindings (`Request`, `State`, `WebSocket`).

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py:106-195`: `DIContext.__slots__`, `__init__` (`self._lock = None` on child scopes), and `_ensure_lock`.
- `src/py/vertebra/framework/di/_context.py:299-380`: `DIContext.solve_sync_fast` guards and parameter resolution.
- `src/py/vertebra/framework/di/_context.py:645-660`: `close()` and `aclose()` entry points delegating to `_close_sync` and `_close_async`.
- `src/py/vertebra/framework/di/_context.py:720-1009`: `_append_teardown`, `_build_non_dep_kwargs`, `_instantiate_sync`, `_instantiate_async`, `_close_sync`, and `_close_async` LIFO teardown loops.
- `src/py/vertebra/framework/di/_registry.py:64-125`: `ProviderPlan` fields (`dep_params`, `has_params`, `is_subgraph_async`, `is_subgraph_generator`, `requires_thread`).
- `src/py/vertebra/framework/di/_registry.py:273-360`: `DIRegistry.freeze()` topological compilation and `ProviderPlan` construction.
- `src/py/vertebra/framework/di/_registry.py:458-665`: `is_pure_sync_no_gen` and `_resolve_provider_dependencies`.
- `src/py/vertebra/server/_args.py:257-295`: `_can_solve_subgraph_sync_fast`.
- `src/py/vertebra/server/_args.py:565-715`: `has_gen_di` propagation in handler parameter compilation and `_build_sync_arg_resolver`.
- `src/py/tests/unit/framework/test_di_context.py:1-140`: existing sync and async `DIContext` lifecycle tests.
- `src/py/tests/unit/framework/test_di_registry.py:1-120`: existing `DIRegistry` compilation tests.

## Symbol & Signature Contracts

### `src/py/vertebra/framework/di/_context.py`

1. Add three attributes to `DIContext.__slots__`:
   - `"_attachments"` (`dict[Any, Any] | None`, initialized to `None`)
   - `"_response_status"` (`int | None`, initialized to `None`)
   - `"_teardown_callbacks"` (`list[tuple[Callable[[DIContext, BaseException | None], Any], bool]] | None`, initialized to `None`)
2. Add methods and property on `DIContext`:
   ```python
   @property
   def response_status(self) -> int | None:
       """Return the HTTP status recorded before request teardown, or None outside HTTP."""

   @response_status.setter
   def response_status(self, value: int | None) -> None:
       """Record the HTTP response status for request-scoped teardown callbacks."""

   def get_attachment(self, key: Any, default: Any = None) -> Any:
       """Return an attachment stored on this scope without allocating a dict on miss."""

   def set_attachment(self, key: Any, value: Any) -> None:
       """Store a per-scope attachment, lazily allocating the backing dict."""

   def pop_attachment(self, key: Any, default: Any = None) -> Any:
       """Remove and return a per-scope attachment if present."""

   def add_teardown(
       self,
       callback: Callable[[DIContext, BaseException | None], Any],
       *,
       is_async: bool = False,
   ) -> None:
       """Register a callback invoked in LIFO order before provider teardowns on scope exit."""
   ```
   - `add_teardown` synchronizes through `with self._ensure_lock():` (mirroring `_append_teardown` at line 722), checks `if self._closed: raise DIContextClosedError(...)`, lazily initializes `self._teardown_callbacks = []`, and appends `(callback, is_async)`. Calling `_ensure_lock()` guarantees child `DIContext` scopes (which start with `self._lock = None`) never skip teardown callbacks in `_close_sync` or `_close_async`.
3. In `DIContext._build_non_dep_kwargs(self, plan: ProviderPlan, registry: DIRegistry)`:
   - When `plan.context_param is not None`, bind `kwargs[plan.context_param] = self`.
4. In `DIContext.solve_sync_fast(...)` (line 334):
   - Check `if plan.is_subgraph_context_aware:` (or `plan.context_param is not None`) and raise `DIScopeError(f"Cannot resolve DIContext-aware dependency {format_dependency_key(key)} via solve_sync_fast")`.
5. Teardown execution order in `_close_sync(self, exc: BaseException | None)` and `_close_async(self, exc: BaseException | None)` (shared by `close()`/`aclose()` and `__exit__`/`__aexit__`):
   - On the `lock is None` fast path (when neither cells nor teardowns nor callbacks were registered on a child scope): also clear `self._attachments = None` and `self._response_status = None` before returning.
   - Under `with lock:`: snapshot and clear `self._teardown_callbacks` into `callbacks` alongside `self._teardown` (`entries`) and `self._cells`. Return early only when `not callbacks and not entries` (still clearing `self._attachments = None` and `self._response_status = None`).
   - Run `callbacks` in LIFO order (`reversed(callbacks)`) **before** unwinding generator `_teardown` `entries`, so session commit/rollback callbacks execute while underlying pool or connection resources remain open.
   - In `_close_sync`: for each `(cb, is_async)` in `reversed(callbacks)`:
     - If `is_async` is `True`, append `DIScopeError("Cannot run async DIContext teardown callback synchronously; use aclose() or async with")` to `errors` and continue (matching line 942 for async generator providers).
     - Otherwise call `res = cb(self, exc)` inside `try/except BaseException as step_err`; if `inspect.isawaitable(res)`, close any coroutine (`if inspect.iscoroutine(res): res.close()`) and append `DIScopeError("Cannot run async DIContext teardown callback synchronously; use aclose() or async with")` to `errors`; if `step_err is not exc`, append `step_err` to `errors`.
   - In `_close_async`: for each `(cb, is_async)` in `reversed(callbacks)`:
     - Invoke `res = cb(self, exc)`; if `is_async` or `inspect.isawaitable(res)`, await via `_await_shielded(res)` (tracking `deferred_cancel` identically to generator teardown at lines 982–1006). Collect any non-`exc` exception in `errors`.
   - Clear `self._attachments = None` and `self._response_status = None` in `finally` after both callback and generator teardown loops complete, then call `_raise_teardown_errors(errors)`.

### `src/py/vertebra/framework/di/_registry.py`

1. Add two fields to `ProviderPlan`[^di-registry]:
   - `context_param: str | None = None`
   - `is_subgraph_context_aware: bool = False`
2. In `_resolve_provider_dependencies`: recognize a parameter whose resolved type annotation is `DIContext` (direct class match, `Annotated[DIContext, ...]`, or optional union `DIContext | None` unwrapped via `unwrap_optional_type`):
   - Record its parameter name as `context_param` (raise `DIRegistrationError` if a provider declares multiple `DIContext` parameters).
   - Do not add it to `dep_params`, `seed_params`, or `graph_deps`.
3. In `DIRegistry.freeze()` (lines 321–352):
   - Compute `is_subgraph_context_aware = (context_param is not None) or any(child.is_subgraph_context_aware for child in child_plans)`.
   - Set `has_params = bool(dep_entries or seed_entries or request_entries or default_entries or context_param is not None)` so `_instantiate_sync` and `_instantiate_async` always call `_build_non_dep_kwargs` when `context_param` is set.
4. In `DIRegistry.is_pure_sync_no_gen` (line 458):
   - Return `False` when `plan.is_subgraph_async or plan.is_subgraph_generator or plan.requires_thread or plan.is_subgraph_context_aware`.

### `src/py/vertebra/server/_args.py`

1. In `_can_solve_subgraph_sync_fast` (line 268)[^server-args]:
   - Reject `root_plan.is_subgraph_context_aware` alongside `is_subgraph_async`, `is_subgraph_generator`, and `requires_thread` so sync routes with `DIContext`-aware providers stay on the scoped `DIContext` invoker path.
2. In handler parameter compilation (lines 577 and 637):
   - Propagate `has_gen_di = has_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware` so `_build_sync_arg_resolver` (line 705) also declines to resolve context-aware sync subgraphs outside a scoped invoker.

## Edge Cases & Error Semantics

- **Zero overhead on untouched child contexts**: A `DIContext` that never calls `set_attachment` or `add_teardown` keeps `_lock is None`, `_attachments is None`, and `_teardown_callbacks is None`, incurring zero dict, list, or lock allocations per request.
- **Child scope calling `add_teardown` then `close()` / `aclose()` / `with` / `async with`**: Because `add_teardown` initializes `self._lock` via `_ensure_lock()`, both explicit `close()`/`aclose()` and context-manager exits execute every callback in LIFO order.
- **Multiple teardown callbacks with exceptions**: If callback N raises an exception, callbacks N-1 down to 0 and all generator teardowns still run; collected errors propagate through `_raise_teardown_errors(errors)`.
- **Async callback registered in sync scope**: Fails loudly with `DIScopeError` and closes any returned coroutine object with zero `RuntimeWarning`.
- **Nested child `DIContext` scopes**: Attachments and teardown callbacks belong strictly to the `DIContext` instance on which they are registered; `get_attachment` does not walk parent scopes.
- **Forward-referenced `"DIContext"` annotation**: Stringified `"DIContext"` annotations resolved through `inspect_callable_bindings` match `DIContext` identically to live class annotations.
- **Transitive `DIContext`-aware provider on sync route**: If `UserService` depends on `db_session` whose sync provider takes `di_context: DIContext`, `UserService`'s `ProviderPlan.is_subgraph_context_aware` is `True`, `is_pure_sync_no_gen([UserService])` is `False`, and `_can_solve_subgraph_sync_fast` returns `False`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/framework/test_di_context.py`:
  - `test_attachments_lazy_and_isolated`: verify `_attachments is None` before `set_attachment`, round-trip `get_attachment`/`pop_attachment`, and confirm child scopes do not inherit parent attachments.
  - `test_response_status_property_and_cleanup`: set `ctx.response_status = 201` on a child scope, confirm teardown callback observes `201`, and verify reset to `None` after exit.
  - `test_child_scope_teardown_callbacks_lifo_via_close_and_context_manager`: verify child scopes (`parent=app_ctx`, initially `_lock is None`) execute callbacks in `[cb2, cb1, provider_cleanup]` order across `with`, `async with`, `close()`, and `aclose()`.
  - `test_teardown_callback_receives_body_exception_and_runs_remaining`: raise inside `with`/`async with`, verify callback receives the exception instance, and verify remaining callbacks still execute when one callback fails.
  - `test_async_teardown_callback_in_sync_scope_raises_di_scope_error`: verify `DIScopeError` with zero unawaited-coroutine warnings for both `is_async=True` and a callback returning a coroutine.
  - `test_solve_sync_fast_rejects_context_aware_provider`: verify `DIContext.solve_sync_fast` raises `DIScopeError` for a `DIContext`-aware provider and its transitive dependents.
- `src/py/tests/unit/framework/test_di_registry.py`:
  - `test_provider_injects_di_context_sync_and_async`: register `def provide_session(di_context: DIContext) -> Session`, verify `plan.context_param == "di_context"`, `plan.is_subgraph_context_aware is True`, `plan.has_params is True`, `di_context` is excluded from `plan.dep_params`, `registry.is_pure_sync_no_gen(...)` returns `False`, and the active `DIContext` is injected in sync and async contexts.
  - `test_transitive_context_aware_flag_and_sync_fast_check`: register `UserService -> provide_session(di_context: DIContext)`, assert `UserService` plan has `is_subgraph_context_aware is True` and `_can_solve_subgraph_sync_fast(...)` returns `False`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/di/_registry.py src/py/vertebra/server/_args.py src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_registry.py
uv run --no-sync mypy src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/di/_registry.py src/py/vertebra/server/_args.py
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_di_registry.py -q --tb=short
```

## Acceptance Criteria

- [ ] `DIContext` exposes `response_status`, `get_attachment`, `set_attachment`, `pop_attachment`, and `add_teardown` (calling `_ensure_lock()`) with lazy attribute allocation.
- [ ] `_close_sync` and `_close_async` unwind `_teardown_callbacks` in LIFO order before provider generator teardowns across `close()`, `aclose()`, `__exit__`, and `__aexit__`, raising `DIScopeError` if an async callback runs synchronously.
- [ ] `DIRegistry` records `ProviderPlan.context_param`, propagates transitive `is_subgraph_context_aware`, sets `has_params`, excludes `context_param` from `dep_params`, and marks `is_pure_sync_no_gen` `False`.
- [ ] `src/py/vertebra/server/_args.py::_can_solve_subgraph_sync_fast` and `_build_sync_arg_resolver` keep `DIContext`-aware sync routes on scoped invokers.
- [ ] All unit tests, `ruff check`, and `mypy` pass with zero inline `#` comments in edited Python files.

## Notes & Discoveries

- Child `DIContext` instances initialize `self._lock = None` to keep lock-free scopes fast; calling `self._ensure_lock()` inside `add_teardown` matches `_append_teardown` and prevents `_close_sync`/`_close_async` from returning early before callbacks run.
