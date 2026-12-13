---
type: Task
id: "ch03:t02"
chapter_id: ch03-sqlspec-data-plane
title: "Refactor SQLSpecPlugin to route-scoped lock-free DIContext teardown"
description: "Move SQLSpecPlugin session tracking from plugin-wide locked dictionaries and app-global before_send and after_exception hooks onto request DIContext attachments and teardown callbacks, and expose route_requires_session_teardown for compile-time route inspection."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t01"
  - "ch03:t37"
read_set:
  - "src/py/vertebra/extensions/sqlspec/native.py:1-137"
  - "src/py/vertebra/extensions/sqlspec/native.py:179-308"
  - "src/py/vertebra/extensions/sqlspec/native.py:353-382"
  - "src/py/vertebra/extensions/sqlspec/native.py:577-717"
  - "src/py/vertebra/extensions/sqlspec/native.py:754-780"
  - "src/py/vertebra/extensions/sqlspec/native.py:823-1178"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:780-1050"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1130-1140"
  - "src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:1280-1420"
files:
  - src/py/vertebra/extensions/sqlspec/native.py
tests:
  - src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
estimated_loc: 300
plan_revision: 4
plan_commit: adc70241
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlspec-native
    resource: "repo:src/py/vertebra/extensions/sqlspec/native.py::SQLSpecPlugin"
    title: "Native SQLSpecPlugin lifecycle, DI providers, and session hooks"
  - id: di-context
    resource: "repo:src/py/vertebra/framework/di/_context.py::DIContext"
    title: "DI v3 runtime scope container and LIFO teardown"
  - id: handler-spec
    resource: "repo:src/py/vertebra/server/_handler_spec.py::compile_handler_spec"
    title: "Compile-time route handler and DI scope compilation"
tags:
  - sqlspec
  - plugin
  - di
  - lock-free
---

# Task ch03:t02: Refactor `SQLSpecPlugin` to route-scoped lock-free `DIContext` teardown

## Objective & Scope Boundary

Routes that use no SQLSpec dependency stop paying for the plugin: it registers no `before_send` or `after_exception` hook and holds no lock[^sqlspec-native]. A route that checks out a session keeps its handles on the request `DIContext` and commits or rolls back in a teardown callback that reads `DIContext.response_status`[^di-context]. `route_requires_session_teardown` tells `compile_handler_spec` which routes need the status recorded (`ch03:t37`)[^handler-spec].

In scope:
- Session and secondary-session providers that take `di_context: DIContext` and register one teardown callback per scope.
- Removing `_lock`, `_active_sessions`, `_secondary_sessions`, `_make_before_send_hook`, `_make_after_exception_hook`, `_pop_request_handles`, `_request_handles`, `_finalize_sync_request`, and `_finalize_async_request`.
- `SQLSpecPlugin.route_requires_session_teardown`.
- Rewriting the tests that reach into the removed attributes.

Out of scope:
- `DIContext`, `DIRegistry`, `server/_args.py` (`ch03:t01`) and the server invokers (`ch03:t37`).
- `src/py/vertebra/extensions/alchemy/native.py`, which keeps its own hooks.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/native.py:1-137`: imports, `_ConfigBinding.should_commit` (lines 97–107), `_ActiveSessionHandle` (lines 110–116), and `SQLSpecPlugin.__slots__`.
- `src/py/vertebra/extensions/sqlspec/native.py:179-308`: the `__init__` tail and `on_app_init`, which already stores `app_config.state["sqlspec_plugin"] = self` at line 202 and appends the two hooks at lines 291–306.
- `src/py/vertebra/extensions/sqlspec/native.py:353-382`: `_shutdown` and its lingering-session sweep.
- `src/py/vertebra/extensions/sqlspec/native.py:577-717`: `_maybe_await`, `_finalize_async_handle`, `_finalize_sync_handle`, `_request_handles`, `_finalize_async_request`, `_finalize_sync_request`.
- `src/py/vertebra/extensions/sqlspec/native.py:754-780`: `_make_type_alias`, which registers type-keyed providers that depend on a string session key.
- `src/py/vertebra/extensions/sqlspec/native.py:823-1178`: `_make_session_provider`, `_make_secondary_session_provider`, `_pop_request_handles`, `_make_before_send_hook`, `_make_after_exception_hook`.
- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py:780-1050`, `1130-1140`, `1280-1420`: tests that read `app._before_send`, `app._after_exception`, `plugin._active_sessions`, and `on_direct_submit` (lines 789, 838–857, 904, 938, 1029, 1046, 1136, 1284, 1366–1415).

## Symbol & Signature Contracts

### `src/py/vertebra/extensions/sqlspec/native.py`

1. Replace `_ActiveSessionHandle` with a plain slotted class holding callables resolved once at checkout:
   ```python
   class _ActiveSessionHandle:
       """Entered SQLSpec session with its exit, commit, and rollback callables bound at checkout."""

       __slots__ = ("binding", "commit_fn", "exit_fn", "rollback_fn", "session", "transactional")

       def __init__(
           self,
           *,
           binding: _ConfigBinding,
           session: Any,
           exit_fn: Callable[..., Any],
           transactional: bool,
       ) -> None: ...
   ```
   `__init__` sets `commit_fn = getattr(session, "commit", None)` and `rollback_fn = getattr(session, "rollback", None)`. `exit_fn` is the context manager's bound `__exit__` or `__aexit__`.
2. Add `_SYNC_HANDLES_KEY: Final[object] = object()` and `_ASYNC_HANDLES_KEY: Final[object] = object()` at module level and import `Final`, `Iterable`, `DIContext`, `DIRegistry`, and `DependencyKey` at module level (`from vertebra.framework.di import ...`; add the names to the existing import).
3. Change `_finalize_sync_handle` and `_finalize_async_handle` to use the bound callables and keep their control flow: `handle.commit_fn()` in place of `handle.session.commit()`, `handle.rollback_fn()` in place of `handle.session.rollback()`, and `handle.exit_fn(*exit_exc)` in place of `handle.ctx.__exit__(*exit_exc)` / `handle.ctx.__aexit__(*exit_exc)`. A `None` `commit_fn` or `rollback_fn` skips that call.
4. Add two module-level teardown callbacks:
   ```python
   def _teardown_sync_handles(di_context: DIContext, exc: BaseException | None) -> None:
       """Finalize every sync SQLSpec handle attached to di_context, newest first."""

   async def _teardown_async_handles(di_context: DIContext, exc: BaseException | None) -> None:
       """Finalize every async SQLSpec handle attached to di_context, newest first."""
   ```
   Each one:
   - Pops its own list (`di_context.pop_attachment(_SYNC_HANDLES_KEY)` in the sync callback, `_ASYNC_HANDLES_KEY` in the async one) and returns when it is `None`.
   - Reads `status = di_context.response_status` once.
   - Builds `exc_info = (type(exc), exc, exc.__traceback__) if exc is not None else _EMPTY_EXC_INFO`.
   - For each handle in `reversed(handles)` computes `should_commit`: `False` when `exc is not None`; `handle.binding.should_commit(status)` when `status is not None`; otherwise `handle.binding.supports_transactions and handle.binding.commit_mode != "manual"`.
   - Calls `_finalize_sync_handle` / `await _finalize_async_handle` with `should_commit` and `exc_info`, keeps the first `BaseException` as `first_error`, logs later ones with `logger.warning("SQLSpec session finalization failed after an earlier failure", exc_info=True)`, and re-raises `first_error` after the loop.
5. Add a module-level helper used by all four providers:
   ```python
   def _attach_handle(di_context: DIContext, handle: _ActiveSessionHandle, *, is_async: bool) -> None:
       """Append handle to the scope's handle list, registering the teardown callback on first use."""
   ```
   It selects `_ASYNC_HANDLES_KEY` and `_teardown_async_handles` when `is_async`, else `_SYNC_HANDLES_KEY` and `_teardown_sync_handles`. On the first handle for that key it calls `di_context.set_attachment(key, [handle])` and then `di_context.add_teardown(callback, is_async=is_async)`. Later handles append to the stored list. A scope that holds both sync and async handles has one list and one callback of each kind.
6. Rewrite `_make_session_provider(binding)` and `_make_secondary_session_provider(binding, *, key, open_session, transactional, return_type)` without the `active_sessions`, `secondary_sessions`, and `lock` parameters. Each returns a `Provider` whose `fn` is a plain function, not a generator:
   ```python
   def _provide_sync_session(di_context: DIContext) -> Any:
       ctx = binding.config.provide_session()
       session = ctx.__enter__()
       _attach_handle(
           di_context,
           _ActiveSessionHandle(binding=binding, session=session, exit_fn=ctx.__exit__, transactional=transactional),
           is_async=False,
       )
       return session
   ```
   The async variant is `async def`, awaits `ctx.__aenter__()`, passes `ctx.__aexit__`, and uses `is_async=True`. Secondary providers call `open_session()` in place of `binding.config.provide_session()`. Keep the existing `__name__` assignments, `scope="request"`, `return_type`, and `sync_to_thread=False` on the sync providers.
7. On `SQLSpecPlugin`:
   - Remove `"_active_sessions"`, `"_lock"`, and `"_secondary_sessions"` from `__slots__` and their assignments in `__init__`; add `"_session_dependency_keys"` and initialize it to `frozenset()`.
   - In `on_app_init`, drop the bucket locals and the two hook registrations, call the providers with the new signatures, and collect every key passed to `app_config.dependencies.setdefault` for a session, connection, replica, routing, or type-alias provider into `self._session_dependency_keys: frozenset[DependencyKey]`.
   - In `_shutdown`, delete the lingering-session loop (lines 356–371) and keep the pool-close loop.
   - Add:
     ```python
     def route_requires_session_teardown(
         self,
         registry: DIRegistry | None,
         direct_keys: Iterable[DependencyKey],
         *,
         has_di_context: bool = False,
     ) -> bool:
         """Return True when a route's DI graph, or a DIContext parameter, can check out a SQLSpec session."""
     ```
     Return `True` when `has_di_context`. Return `False` when `registry is None`. Otherwise walk depth-first from `direct_keys`, skipping keys absent from `registry.plans`, following `for _, dep_key in plan.dep_params`, and return `True` on the first visited key found in `self._session_dependency_keys`.
8. Delete `_request_handles`, `_finalize_sync_request`, `_finalize_async_request`, `_pop_request_handles`, `_make_before_send_hook`, and `_make_after_exception_hook`, and remove imports they alone used (`threading`, `Generator`, `AsyncGenerator`, `Request`, `Response`, and the `_AsyncErrorStub` type import).

## Edge Cases & Error Semantics

- **Commit matrix**: `_ConfigBinding.should_commit` is unchanged. `autocommit` commits 2xx; `autocommit_include_redirect` commits 2xx and 3xx; `extra_commit_statuses` and `extra_rollback_statuses` override; `manual` never commits and the teardown rolls back so no open transaction returns to the pool.
- **Handler raises**: the request scope exits with the exception before any exception handler builds a response, so the teardown rolls back and passes the exception triple to `exit_fn`, whatever status the client receives.
- **Commit fails**: `_finalize_*_handle` attempts `rollback_fn`, logs a rollback failure with `"SQLSpec session rollback failed after commit error"`, passes the commit error triple to `exit_fn`, and re-raises.
- **Several handles in one request**: handles of one kind finalize newest first; a failure on one does not stop the others.
- **Sync and async bindings in one request scope**: each kind has its own attachment list and callback, so a sync handle is never finalized by the async path or the reverse.
- **Scope outside HTTP**: `response_status` is `None`, so a clean exit commits unless the binding is `manual`, and an exception rolls back.
- **Type-keyed dependency**: a route depending on the driver type resolves through `_make_type_alias`, whose plan lists the string session key in `dep_params`; both keys are in `_session_dependency_keys`.
- **Sync route**: the providers take `di_context: DIContext`, so `ch03:t01` marks their plans context-aware and the route compiles a scoped invoker.
- **Non-DB route**: `app.before_send` and `app.after_exception` gain no entry from the plugin.

## Public-Seam Test Blueprint

- `src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py`:
  - Replace `test_after_exception_hook_finalizes_primary_and_secondary_handles`, `test_shutdown_drains_lingering_secondary_sessions`, `test_after_exception_and_shutdown_lingering_session_cleanup`, and every assertion on `plugin._active_sessions`, `app._before_send`, `app._after_exception`, or `on_direct_submit` with requests driven through the test client and assertions on the recorded commit, rollback, and exit calls of the session doubles.
  - `test_plugin_registers_no_app_hooks_and_holds_no_lock`: no plugin entry in `AppConfig.before_send` or `after_exception`; `SQLSpecPlugin.__slots__` has none of the removed names.
  - `test_route_commit_and_rollback_by_status`: parametrized over sync and async bindings and over `(commit_mode, response, expected)` rows covering 200, 302, `Response(status=400)`, `BackgroundResponse(Response(status=400))`, `extra_commit_statuses`, `extra_rollback_statuses`, and `manual`.
  - `test_handler_exception_rolls_back_even_when_handler_maps_to_200`.
  - `test_guarded_route_rolls_back_on_error_status`: parametrized over sync and async.
  - `test_secondary_and_primary_handles_finalize_newest_first_and_survive_one_failure`.
  - `test_commit_failure_rolls_back_and_passes_error_to_exit`.
  - `test_route_requires_session_teardown`: parametrized over a direct string key, a type-keyed alias, a transitive service dependency, `has_di_context=True`, and a route with no SQLSpec dependency.
  - `test_standalone_scope_commits_on_clean_exit_and_rolls_back_on_error`.
  - `test_concurrent_requests_keep_handles_separate`.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/native.py src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py
uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/native.py
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/test_native_sqlspec_plugin.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SQLSpecPlugin` has no `_lock`, `_active_sessions`, or `_secondary_sessions`, and registers no `before_send` or `after_exception` hook.
- [ ] Session handles live in `DIContext` attachments with `commit_fn`, `rollback_fn`, and `exit_fn` bound at checkout, and one teardown callback per scope and handle kind finalizes them.
- [ ] `route_requires_session_teardown` returns `True` for direct, type-keyed, and transitive session dependencies and for `has_di_context=True`.
- [ ] The listed tests, `ruff check`, and `mypy` pass.

## Notes & Discoveries

- The session providers on HEAD are generator providers that branch on `request is None`; the rewritten providers have one path because the scope they receive is the same object in HTTP and non-HTTP use.
- `_ConfigBinding` stays a `msgspec.Struct`; `_ActiveSessionHandle` becomes a plain class because it holds bound methods of the session it references.
