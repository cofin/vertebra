---
type: Task
id: "ch03:t02"
chapter_id: ch03-sqlspec-data-plane
title: "Refactor SQLSpecPlugin to route-scoped lock-free DIContext teardown"
description: "Remove app-global before_send, after_exception, and self._lock session tables from SQLSpecPlugin, store active handles with pre-bound sync and async commit, rollback, and exit callables on DIContext, and attach status capture via _direct_submit_status on both unguarded and guarded DB routes."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t01"
  - "ch03:t04"
read_set:
  - "src/py/vertebra/extensions/sqlspec/native.py:1-140"
  - "src/py/vertebra/extensions/sqlspec/native.py:420-690"
  - "src/py/vertebra/extensions/sqlspec/native.py:691-1045"
  - "src/py/vertebra/server/_handler_spec.py:110-185"
  - "src/py/vertebra/server/_handler_spec.py:338-550"
  - "src/py/vertebra/server/_handler_spec.py:625-895"
  - "src/py/vertebra/server/_guards.py:733-865"
  - "src/py/vertebra/server/_guards.py:925-1030"
  - "src/py/vertebra/server/_responses.py:489-515"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:795-1050"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1140-1238"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1304-1364"
  - "src/py/tests/unit/server/test_dispatch_handler_spec.py:1-160"
files:
  - src/py/vertebra/extensions/sqlspec/native.py
  - src/py/vertebra/server/_handler_spec.py
  - src/py/vertebra/server/_guards.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
estimated_loc: 255
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlspec-native
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin"
    title: "Native SQLSpecPlugin lifecycle, DI providers, and session hooks"
  - id: handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py::compile_handler_spec"
    title: "Compile-time route handler and DI scope compilation"
  - id: server-guards
    resource: "repo:src/py/vertebra/server/_guards.py::_build_sync_scoped_guarded_req"
    title: "Guarded request-scoped sync and async route invokers"
  - id: server-responses
    resource: "repo:src/py/vertebra/server/_responses.py::_direct_submit_status"
    title: "Response status extraction including BackgroundResponse unwrapping"
tags:
  - sqlspec
  - plugin
  - di
  - handler-spec
  - lock-free
---

# Task ch03:t02: Refactor `SQLSpecPlugin` to route-scoped lock-free `DIContext` teardown

## Objective & Scope Boundary

Eliminate process-global `threading.Lock` contention and app-global `before_send` / `after_exception` hooks in `SQLSpecPlugin`[^sqlspec-native]. Inspect each route's compiled DI graph at compile time in `server/_handler_spec.py`[^handler-spec] and attach per-request status capture using `src/py/vertebra/server/_responses.py::_direct_submit_status`[^server-responses] across both unguarded invokers (`server/_handler_spec.py`) and guarded invokers (`server/_guards.py`)[^server-guards] on DB routes only. Store active session handles with pre-bound `commit_fn`, `rollback_fn`, and `exit_fn` callables on the request `DIContext`.

In scope:
- Replacing `_ActiveSessionHandle` with pre-bound callables and moving handle tracking onto `DIContext` attachments plus `DIContext.add_teardown`.
- Removing `self._lock`, `self._active_sessions`, `self._secondary_sessions`, `self._before_send`, and `self._after_exception` from `SQLSpecPlugin`.
- Exposing `SQLSpecPlugin.route_requires_session_teardown(registry, direct_keys, *, has_di_context=False) -> bool` accepting `Iterable[DependencyKey]` (covering both string keys and type-keyed providers created via `_make_type_alias`) and storing the plugin on `app_config.state["sqlspec_plugin"]`.
- Wiring compile-time route inspection in `server/_handler_spec.py` and status capture via `_direct_submit_status` in both `server/_handler_spec.py` and `server/_guards.py` so unguarded and guarded DB routes capture `req_ctx.response_status` before `req_ctx` exits while non-DB routes stay on `drive_native_batch` with zero plugin overhead.
- Updating `has_guard_gen_di` in `server/_handler_spec.py` (line 417) to include `plan.is_subgraph_context_aware`.
- Updating existing `test_native_sqlspec_plugin.py` assertions that inspected removed `_before_send`/`_after_exception`/`_active_sessions` attributes and adding sync DB route, guarded DB route, `BackgroundResponse`, type-keyed DI, and route-isolation tests.

Out of scope:
- Changing `DIContext`, `DIRegistry`, or `server/_args.py` (completed in `ch03:t01`).
- Changing SQLSpec driver execution or serializer behavior (owned by `ch03:t16`–`ch03:t32`).

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/native.py:1-140`: `_ActiveSessionHandle`, `_ConfigBinding`, and plugin `__slots__`.
- `src/py/vertebra/extensions/sqlspec/native.py:420-690`: `on_app_init`, provider creation, session checkout, and transaction finalization logic.
- `src/py/vertebra/extensions/sqlspec/native.py:691-1045`: `_make_type_alias`, `_make_session_provider`, `_make_secondary_session_provider`, `_before_send`, `_after_exception`, `_finalize_active_session`, and commit-mode status predicate (`auto`, `autocommit`, `autocommit_include_redirect`, `manual`).
- `src/py/vertebra/server/_handler_spec.py:110-185`: `HandlerSpec` fields and plugin compilation hooks.
- `src/py/vertebra/server/_handler_spec.py:338-550`: `_plan_handler_compilation`, `has_guard_gen_di`, `can_use_sync_fast`, and `_CompiledHandlerPlan` construction.
- `src/py/vertebra/server/_handler_spec.py:625-895`: `_build_sync_scoped_unguarded` and `_build_async_scoped_unguarded`.
- `src/py/vertebra/server/_guards.py:733-865`: `_build_sync_scoped_guarded_req` (`_invoke_req_handler`, `_invoke_req_no_params`, `_invoke_req_only`).
- `src/py/vertebra/server/_guards.py:925-1030`: `_build_async_scoped_guarded_req` (`_invoke_req_handler`, `_invoke_req_only`).
- `src/py/vertebra/server/_responses.py:489-515`: `_direct_submit_status` (including `BackgroundResponse` unwrapping).
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:795-1050`: existing tests for handler exception rollback, `exit_fn` exception propagation, and legacy `_before_send`/`_after_exception`/`_active_sessions` assertions.
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1140-1238`: sync and async `manual` rollback and `autocommit_include_redirect` tests.
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1304-1364`: commit failure rollback-and-log plus `exit_exc_type` propagation tests.
- `src/py/tests/unit/server/test_dispatch_handler_spec.py:1-160`: compiled handler spec and fast-path eligibility tests.

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/native.py`

1. Replace `_ActiveSessionHandle` with a class defining `__slots__` and holding pre-bound callables resolved once at checkout:
   ```python
   class _ActiveSessionHandle:
       __slots__ = ("binding", "commit_fn", "exit_fn", "is_async", "rollback_fn", "session", "transactional")

       def __init__(
           self,
           *,
           binding: _ConfigBinding,
           session: Any,
           exit_fn: Callable[[Any, Any, Any], Any],
           commit_fn: Callable[[], Any] | None,
           rollback_fn: Callable[[], Any] | None,
           is_async: bool,
           transactional: bool,
       ) -> None: ...
   ```
   Resolve `commit_fn = getattr(session, "commit", None)` and `rollback_fn = getattr(session, "rollback", None)` once when creating the handle so teardown performs zero attribute lookups.
2. Define a module-level sentinel key `_SQLSPEC_HANDLES_KEY: Final[object] = object()` for `DIContext` attachments.
3. On `SQLSpecPlugin`:
   - Remove `self._lock`, `self._active_sessions`, `self._secondary_sessions`, `self._before_send`, and `self._after_exception`.
   - Track `self._session_dependency_keys: frozenset[DependencyKey]` containing every registered primary, secondary, connection, and type-alias (`_make_type_alias` `type[Any]`) dependency key across all configured bindings.
   - In `on_app_init(self, app_config: AppConfig) -> AppConfig`:
     - Do **not** append to `app_config.before_send` or `app_config.after_exception`.
     - Store `app_config.state["sqlspec_plugin"] = self` alongside existing pool/config state entries.
     - Register session/connection providers that accept `di_context: DIContext` (resolved via `ch03:t01`, automatically setting `ProviderPlan.is_subgraph_context_aware = True`).
   - Add public method:
     ```python
     def route_requires_session_teardown(
         self,
         registry: DIRegistry | None,
         direct_keys: Iterable[DependencyKey],
         *,
         has_di_context: bool = False,
     ) -> bool:
         """Return True when a route's transitive DI graph or DIContext injection may check out a SQLSpec session."""
     ```
     Walk `registry.plans` (BFS/DFS over `plan.dep_params` starting from `direct_keys`, reading `for _, dep_key in plan.dep_params:`) and return `True` if any visited key is in `self._session_dependency_keys` or `has_di_context` is `True`.
4. Provider checkout and teardown attachment:
   - On session/connection checkout inside the sync or async provider, construct `_ActiveSessionHandle` and append it to `handles = di_context.get_attachment(_SQLSPEC_HANDLES_KEY)`.
   - On the first handle attached to `di_context`, create the list `handles = [handle]`, call `di_context.set_attachment(_SQLSPEC_HANDLES_KEY, handles)`, and register one teardown callback via `di_context.add_teardown(self._teardown_sync_handles, is_async=False)` (or `self._teardown_async_handles, is_async=True` when any async binding is checked out; upgrade to an async callback if an async handle is later appended to an async `DIContext`).
   - Teardown callbacks (`_teardown_sync_handles(di_context, exc)` and `_teardown_async_handles(di_context, exc)`) pop `_SQLSPEC_HANDLES_KEY` and finalize every handle in LIFO order (`reversed(handles)`), recording `first_error` and logging `"SQLSpec session finalization failed after an earlier failure"` (`exc_info=True`) on subsequent failures so every remaining handle still finalizes, then re-raising `first_error` after the loop:
     - Determine `should_commit` per handle:
       - If `exc is not None`: `should_commit = False`.
       - Else if `di_context.response_status is not None`: call `handle.binding.should_commit(di_context.response_status)` (`src/py/vertebra/extensions/sqlspec/native.py:97-108`), preserving `handle.binding.extra_commit_statuses`, `handle.binding.extra_rollback_statuses`, `autocommit`, `autocommit_include_redirect`, and `commit_mode == "manual"` returning `False`.
       - Else (standalone non-HTTP `DIContext` scope): `should_commit = handle.binding.supports_transactions and handle.binding.commit_mode != "manual"`.
     - Preserve exact `_finalize_sync_handle` / `_finalize_async_handle` (`src/py/vertebra/extensions/sqlspec/native.py:584-642`) error and exit semantics:
       - Initialize `exit_exc = (type(exc), exc, exc.__traceback__) if exc is not None else (None, None, None)`.
       - Inside `try:`: when `handle.transactional` is `True`:
         - If `should_commit` and `handle.commit_fn is not None`: call `handle.commit_fn()` (or `await _maybe_await(handle.commit_fn())`); on `BaseException`, capture `exit_exc = sys.exc_info()`, attempt `handle.rollback_fn()` (logging `"SQLSpec session rollback failed after commit error"` with `exc_info=True` if rollback raises `Exception`), and re-raise.
         - Else if `handle.rollback_fn is not None` (covering `exc is not None`, non-committing HTTP statuses, and `commit_mode == "manual"` so uncommitted transactions roll back and never leak across pooled connections): call `handle.rollback_fn()` (or `await _maybe_await(handle.rollback_fn())`).
       - In `except BaseException:`: if `exit_exc[0] is None`, set `exit_exc = sys.exc_info()`; re-raise.
       - In `finally:`: always call `handle.exit_fn(*exit_exc)` (or `await handle.exit_fn(*exit_exc)` for async) so `exit_fn` receives `(type(exit_err), exit_err, exit_err.__traceback__)` whenever `exc is not None` or commit/rollback raises, and `(None, None, None)` on clean exit.

### `src/py/vertebra/server/_handler_spec.py`

1. Reuse `from vertebra.server._responses import _direct_submit_status` directly rather than adding a parallel status-extraction helper so `BackgroundResponse(Response(status=400))`, `Response`, `RawJsonResponse`, `RawMsgPackResponse`, `Stream`, and fast-path tuples share one authoritative status extractor[^server-responses].
2. In `_plan_handler_compilation` (`src/py/vertebra/server/_handler_spec.py:340`, line 417):
   - Include `plan.is_subgraph_context_aware` in `has_guard_gen_di = has_guard_gen_di or plan.is_subgraph_generator or plan.is_subgraph_context_aware`.
3. Add `capture_di_response_status: bool = False` and `default_status: int = 200` on `_CompiledHandlerPlan`.
4. In `compile_handler_spec(...)`:
   - Look up `sqlspec_plugin = app_state.get("sqlspec_plugin")` when `app_state` is present.
   - Compute `direct_keys: tuple[DependencyKey, ...] = (*handler_di_keys, *guard_di_keys)` and `has_di_context = bool(has_di_context_param or guards_need_di_context)`.
   - If `sqlspec_plugin is not None and sqlspec_plugin.route_requires_session_teardown(route_registry, direct_keys, has_di_context=has_di_context)`:
     - Set `capture_di_response_status = True` and `default_status = status_code` on `_CompiledHandlerPlan`.
   - In `_build_sync_scoped_unguarded` and `_build_async_scoped_unguarded`, when `plan.capture_di_response_status` is `True`, assign `req_ctx.response_status = _direct_submit_status(result, _default_status)` **before** exiting `with req_ctx:` / `async with req_ctx:`.
   - For routes where `route_requires_session_teardown(...)` returns `False`, leave `capture_di_response_status = False` and emit the exact unchanged invoker and native-batch flags.

### `src/py/vertebra/server/_guards.py`

1. Import `_direct_submit_status` from `vertebra.server._responses`.
2. In `_build_sync_scoped_guarded_req` (all three specialized invokers: `_invoke_req_handler`, `_invoke_req_no_params`, `_invoke_req_only`) and `_build_async_scoped_guarded_req` (`_invoke_req_handler`, `_invoke_req_only`):
   - When `plan.capture_di_response_status` is `True`, capture `result = ...`, set `req_ctx.response_status = _direct_submit_status(result, _default_status)` **before** exiting `req_ctx`, and return `result`.
   - When `plan.capture_di_response_status` is `False`, keep the existing direct `return _h(...)` fast path unchanged.

## Edge Cases & Error Semantics

- **Sync DB route staying off `solve_sync_fast`**: Because `_provide_sync_session` and `_provide_sync_secondary` take `di_context: DIContext`, `ch03:t01` marks their `ProviderPlan.is_subgraph_context_aware = True`, ensuring sync DB routes compile a scoped invoker with `req_ctx` instead of `solve_sync_fast`.
- **Guarded sync and async DB routes**: Both `_build_sync_scoped_guarded_req` and `_build_async_scoped_guarded_req` assign `req_ctx.response_status = _direct_submit_status(result, _default_status)` before exiting `req_ctx`, so 4xx/5xx responses on guarded routes roll back instead of falling into the standalone non-HTTP commit branch.
- **`BackgroundResponse` wrapping an error response**: Returning `BackgroundResponse(Response(status=400), ...)` resolves to status `400` through `_direct_submit_status`, rolling back the DB transaction under `autocommit` / `autocommit_include_redirect`.
- **Exception caught by an exception handler returning HTTP 200**: `req_ctx` exits around the handler invocation before route or app exception handlers convert the exception into a response. `DIContext` teardown therefore sees `exc is not None`, rolls back the transaction, and passes `(type(exc), exc, exc.__traceback__)` to `handle.exit_fn`.
- **Direct response types returning 4xx/5xx**: Returning `Response(status=422)`, `RawJsonResponse(b"{}", status=400)`, or a `(409, ...)` tuple sets `req_ctx.response_status` to `422`/`400`/`409`, triggering rollback under `autocommit` / `autocommit_include_redirect`.
- **Commit-mode matrix (`manual`, redirects, custom statuses)**: Preserves `binding.should_commit(status)` (`autocommit` rolls back 3xx; `autocommit_include_redirect` commits 2xx and 3xx; `extra_commit_statuses` and `extra_rollback_statuses` override the base mode; `manual` returns `should_commit=False` and rolls back uncommitted writes at request end so uncommitted transactions never leak across pooled connections).
- **Commit failure and multiple bindings in one request**: Secondary and primary sessions append to the same `DIContext` attachment list and finalize in LIFO order. If `commit_fn` raises, teardown attempts `rollback_fn` (logging secondary rollback errors with `exc_info=True`), passes the commit error triple to `handle.exit_fn(*exit_exc)`, and still finalizes all remaining handles before re-raising the first error.
- **Transitive and type-keyed DI dependencies**: A route depending on `user_service: UserService` (where `UserService` depends on `db_session`) or directly on a type-keyed session alias (`PostgresAsyncDriver` / `SQLiteSyncDriver`) returns `True` from `route_requires_session_teardown`.
- **Non-DB route**: A route with no SQLSpec dependency has `len(app.before_send) == 0`, `len(app.after_exception) == 0`, and remains eligible for `drive_native_batch`.

## Public-Seam Test Blueprint

- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`:
  - Verify `SQLSpecPlugin` registers zero `before_send` and zero `after_exception` hooks on `AppConfig` and has no `_lock`, `_active_sessions`, or `_secondary_sessions` attributes.
  - Test sync and async DB route commit on 200, rollback on 400 `Response`, rollback on `BackgroundResponse(Response(status=400))`, rollback on unhandled exception even when an exception handler maps it to HTTP 200, redirect handling under `autocommit` vs. `autocommit_include_redirect`, `extra_commit_statuses` / `extra_rollback_statuses`, rollback of uncommitted writes under `manual` mode, and commit-failure rollback plus `(exc_type, exc, tb)` delivery to `handle.exit_fn`.
  - Test guarded sync and async DB routes capturing `response_status` and rolling back on 400/500 responses.
  - Test transitive DI injection (`Route -> Service -> db_session`) and type-keyed session alias injection (`Route -> SQLiteSyncDriver`) commit on 200 and roll back on 500.
  - Test standalone non-HTTP `DIContext` checkout commits on clean exit and rolls back on exception.
  - Test concurrent requests checking out sessions on the same plugin without any shared lock or cross-request handle leakage.
- `src/py/tests/unit/server/test_dispatch_handler_spec.py`:
  - Verify `compile_handler_spec` disables `can_use_sync_fast` and enables `capture_di_response_status` on sync, async, guarded, type-keyed, and transitive DB routes while leaving non-DB routes untouched (`can_use_native_batch` / `has_custom_pipeline` unaffected).

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_guards.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/server/test_dispatch_handler_spec.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/native.py src/py/vertebra/server/_handler_spec.py src/py/vertebra/server/_guards.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py src/py/tests/unit/server/test_dispatch_handler_spec.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SQLSpecPlugin` has no `self._lock`, no `_active_sessions`/`_secondary_sessions` dicts, and registers zero `before_send` or `after_exception` hooks.
- [ ] Active session handles live on `DIContext` attachments with pre-bound `commit_fn`, `rollback_fn`, and `exit_fn` callables.
- [ ] `route_requires_session_teardown` accepts `Iterable[DependencyKey]` and walks `ProviderPlan.dep_params` transitively across string and type keys.
- [ ] Both `src/py/vertebra/server/_handler_spec.py` (unguarded) and `src/py/vertebra/server/_guards.py` (guarded) capture `req_ctx.response_status` via `src/py/vertebra/server/_responses.py::_direct_submit_status` on DB routes only, keeping sync DB routes on scoped invokers and non-DB routes on native batch dispatch.
- [ ] All tests in `test_native_sqlspec_plugin.py` and `test_dispatch_handler_spec.py` pass alongside `ruff check` and `mypy`.

## Notes & Discoveries

- Check `test_native_sqlspec_plugin.py` lines 838–863, 904–922, 938–939, and 1029 for legacy white-box assertions against `_before_send`, `_after_exception`, and `_active_sessions`, and migrate them to test the public route-scoped `DIContext` lifecycle contract.
