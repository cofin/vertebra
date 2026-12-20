---
type: Task
id: "ch04:t04"
chapter_id: ch04-python-core-server-pipeline
title: "Optimize Request DI Scopes, ProcedureRouter, and Routing/Dispatch Debloat"
description: "Use a plain dict cache for single-request DIContext scopes, skip eager missing_seeds comprehensions under allow_lazy_seeds, generalize _route_captures_response_status for multi-plugin session teardown, specialize 0-dep/1-arg sync fast args, cache/lock ProcedureRouter plans, and share HTTP verb decorator and guard/invoker factories."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/routing/procedures.py
  - src/py/vertebra/framework/routing/router.py
  - src/py/vertebra/framework/app/core.py
  - src/py/vertebra/server/dispatch/arguments.py
  - src/py/vertebra/server/dispatch/handlers.py
  - src/py/vertebra/server/dispatch/guards.py
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_router_di.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/routing/procedures.py
  - src/py/vertebra/framework/routing/router.py
  - src/py/vertebra/framework/app/core.py
  - src/py/vertebra/server/dispatch/arguments.py
  - src/py/vertebra/server/dispatch/handlers.py
  - src/py/vertebra/server/dispatch/guards.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
  - src/py/tests/unit/framework/test_router_di.py
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/server/test_dispatch_handler_spec.py
estimated_loc: 850
plan_revision: 3
plan_commit: f9db7db3
commit: 84021335
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:56:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: py-di-ctx
    resource: repo:src/py/vertebra/framework/di/_context.py::DIContext
    title: "DIContext initialization and provider resolution"
  - id: py-procedures
    resource: repo:src/py/vertebra/framework/routing/procedures.py::ProcedureRouter
    title: "ProcedureRouter plan cache and guard enforcement"
  - id: py-router
    resource: repo:src/py/vertebra/framework/routing/router.py::get
    title: "HTTP verb route decorators"
  - id: py-app-core
    resource: repo:src/py/vertebra/framework/app/core.py::Vertebra
    title: "Vertebra application HTTP verb decorators"
  - id: py-dispatch-args
    resource: repo:src/py/vertebra/server/dispatch/arguments.py::_assemble_sync_fast_args
    title: "Sync fast-path argument assembler"
  - id: py-dispatch-handlers
    resource: repo:src/py/vertebra/server/dispatch/handlers.py::compile_handler_spec
    title: "Handler spec compiler and invoker factories"
  - id: py-dispatch-guards
    resource: repo:src/py/vertebra/server/dispatch/guards.py::_enforce_guards_sync
    title: "Shared guard compilation and enforcement"
tags:
  - di
  - routing
  - procedures
  - dispatch
  - performance
  - debloat
  - python
---

# Optimize Request DI Scopes, ProcedureRouter, and Routing/Dispatch Debloat

## Objective & Scope Boundary

Eliminate per-provider `_ProviderCell` lock/condition allocations and eager `missing_seeds` set comprehensions on single-request `DIContext` scopes (`"request"` / `"handler"`)[^ch-spec][^py-di-ctx]. Generalize `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` to query every registered session-teardown plugin in `app_state` (enabling `AlchemyPlugin` ADR-011 teardown in `ch06:t06` alongside `SQLSpecPlugin`), specialize 0-dep and 1-arg `_assemble_sync_fast_args`, cache and lock `ProcedureRouter` bindings and procedure registries for `3.14t` safety, share one HTTP verb decorator factory across `router.py` and `app/core.py`, and deduplicate guard and scoped-invoker builders across `procedures.py` and `server/dispatch/` (`~2,200–2,600` LOC saved)[^py-procedures][^py-router][^py-app-core][^py-dispatch-args][^py-dispatch-handlers][^py-dispatch-guards].

Scope is strictly limited to the 7 listed source files and 4 listed test files. Keep every specialized zero-guard/zero-DI leaf invoker fast and preserve exact static type signatures for all HTTP verb decorators.

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_context.py` — `DIContext._initialize`, `missing_seeds`, `seed`, `has_solved`, `get`, `_resolve_plan_{sync,async}`, `_begin_teardown`, and `_ProviderCell`.
- `src/py/vertebra/framework/routing/procedures.py` — `ProcedureRouter.{register,rebind_guards,query,mutation,subscription,call,_register_procedure,_compile_procedure_plan,_compile_proc_guard_plans}` and `_enforce_proc_guards`.
- `src/py/vertebra/framework/routing/router.py` — Module-level `get`, `post`, `put`, `delete`, `patch`, `head`, `options`, and `http_query` decorators.
- `src/py/vertebra/framework/app/core.py` — `Vertebra.{get,post,put,delete,patch,head,options}` methods.
- `src/py/vertebra/server/dispatch/{arguments,handlers,guards}.py` — `_assemble_sync_fast_args`, `_route_captures_response_status`, `_build_sync_scoped_unguarded`, `_build_async_scoped_*`, and guard enforcement helpers.

## Contracts & Edge Cases

- **Single-request plain `dict` DI cache (`framework/di/_context.py`)**:
  - For scopes in `_SINGLE_REQUEST_SCOPES = frozenset({"request", "handler"})` with a parent or created per request, store resolved provider values in a plain `_values: dict[DependencyKey, Any] | None` without allocating `_ProviderCell` (`threading.Lock` + `threading.Condition` + `WeakKeyDictionary`)[^py-di-ctx].
  - Keep `_ProviderCell` for shared outer scopes (`"app"`, `"session"`, or custom non-request root scopes) where concurrent threads or event loops resolve the same provider simultaneously.
  - Handle async in-flight deduplication within a single-request scope safely if two tasks in the same request `asyncio.gather` the same async provider (e.g., store a lightweight in-flight `asyncio.Future` / task sentinel in `_values` and replace it with the resolved value or clear on exception).
  - Update `has_solved`, `get`, and `_begin_teardown` to inspect and clear `_values` cleanly.
  - Skip building the `missing_seeds` set in `_initialize` when `allow_lazy_seeds=True`; compute `missing_seeds` lazily from `self._declared_seeds - self._seeds.keys()` only when `.missing_seeds`, `enter_nested(allow_lazy_seeds=False)`, or `DIContext(..., parent=parent, allow_lazy_seeds=False)` checks it[^py-di-ctx].
- **0-dep / 1-arg sync fast-path specialization (`server/dispatch/arguments.py`)**:
  - Specialize `_build_sync_fast_unguarded` / `_assemble_sync_fast_args` for 0-dependency and 1-argument plans so single-parameter routes avoid allocating `req_cache`, `handler_cache`, and intermediate `list` containers per request[^py-dispatch-args].
  - Consolidate duplicated sync/async argument assembly loops while keeping zero extra branching on the compiled hot path.
- **`ProcedureRouter` caching, locking & guard dedup (`framework/routing/procedures.py`)**:
  - Cache resolved callable `bindings` inside `_registry_cache` alongside `(proc, base_registry, merged, guard_plans, guard_params, bindings)` so `call()` never re-runs `resolve_callable_bindings` per invocation[^py-procedures].
  - Guard `_procedures` and `_registry_cache` mutations under `self._lock` with copy-on-write dict snapshots for lock-free concurrent reads on `3.14t`.
  - Deduplicate `ProcedureRouter.{query,mutation,subscription}` and top-level `query`/`mutation`/`subscription` wrappers via a shared helper, and reuse `server/dispatch/guards.py` security-context and guard-enforcement primitives instead of maintaining parallel copies[^py-dispatch-guards].
- **Multi-plugin ADR-011 session-teardown seam (`src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status`)**:
  - Extend `_route_captures_response_status` to query every registered session-teardown plugin in `app_state` (checking both `sqlspec_plugin` and `alchemy_plugin`, or a shared session-teardown plugin protocol/registry exposing `route_requires_session_teardown(registry, direct_keys, *, has_di_context=...)`) instead of reading only `app_state.get("sqlspec_plugin")`[^py-dispatch-handlers].
  - Compute `has_di_context` once across `direct_keys` and short-circuit returning `True` as soon as any registered session-teardown plugin requires response status capture for the route, enabling `ch06:t06` (`AlchemyPlugin`) to adopt ADR-011 route-scoped teardown cleanly.
- **Shared HTTP verb decorator factory & invoker dedup (`router.py`, `app/core.py`, `dispatch/{handlers,guards}.py`)**:
  - Factor the repeated 45-line verb decorator bodies in `router.py` (`get`..`http_query`) and `app/core.py` (`Vertebra.get`..`options`) onto shared internal factories while keeping explicit typed signatures/overloads so `mypy --strict` and IDE hover remain identical[^py-router][^py-app-core].
  - Deduplicate repeated scoped sync/async invoker factories in `handlers.py` and `guards.py` while keeping compiled leaf invokers specialized and branch-free[^py-dispatch-handlers][^py-dispatch-guards].

## Test Matrix

- **Single-request DI dict vs outer `_ProviderCell`**: Verify `"request"`/`"handler"` scopes allocate zero `_ProviderCell` instances for sync and async providers, deduplicate concurrent `asyncio.gather` solves of one async provider in a request scope, and still synchronize concurrent threads in `"app"` scope via `_ProviderCell`.
- **Lazy `missing_seeds` semantics**: Verify `DIContext(..., allow_lazy_seeds=True)` skips eager set creation yet still reports accurate `.missing_seeds`, updates after `seed()`, and raises `MissingSeedError` on `enter_nested(allow_lazy_seeds=False)`.
- **0-dep & 1-arg sync fast path**: Verify 0-arg, 1-arg (`Request`, single param, single sync DI dep), and multi-arg routes return identical results and preserve error semantics.
- **`ProcedureRouter` caching & concurrency**: Verify repeated `call()` invocations hit cached bindings and plans, `rebind_guards()` invalidates cache atomically, and concurrent `register()` + `call()` threads never raise `RuntimeError`.
- **Multi-plugin `_route_captures_response_status`**: Verify routes touching `sqlspec_plugin`, `alchemy_plugin`, or any plugin implementing `route_requires_session_teardown` in `app_state` capture `response_status`, while routes without session dependencies do not.
- **HTTP verb decorators & guard parity**: Verify all `get`/`post`/`put`/`delete`/`patch`/`head`/`options`/`http_query` decorators (module-level and `Vertebra.*`) and procedure/route guards behave identically.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/routing/procedures.py src/py/vertebra/framework/routing/router.py src/py/vertebra/framework/app/core.py src/py/vertebra/server/dispatch/arguments.py src/py/vertebra/server/dispatch/handlers.py src/py/vertebra/server/dispatch/guards.py
uv run --no-sync mypy src/py/vertebra/framework/di/_context.py src/py/vertebra/framework/routing/procedures.py src/py/vertebra/framework/routing/router.py src/py/vertebra/framework/app/core.py src/py/vertebra/server/dispatch/arguments.py src/py/vertebra/server/dispatch/handlers.py src/py/vertebra/server/dispatch/guards.py
uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/server/test_dispatch_handler_spec.py -q --tb=short
```

## Acceptance Criteria

- [ ] `"request"` and `"handler"` `DIContext` scopes use a plain `dict` cache without `_ProviderCell` locks, and `allow_lazy_seeds=True` skips eager `missing_seeds` set allocation.
- [ ] `_assemble_sync_fast_args` specializes 0-dep and 1-arg routes with zero cache-dict allocations.
- [ ] `ProcedureRouter` caches callable bindings in `_registry_cache`, protects `_procedures`/`_registry_cache` under lock/CoW snapshots, and shares guard helpers with `server/dispatch/guards.py`.
- [ ] `src/py/vertebra/server/dispatch/handlers.py::_route_captures_response_status` queries every registered session-teardown plugin in `app_state` (`sqlspec_plugin`, `alchemy_plugin`, or shared protocol/registry).
- [ ] HTTP verb decorators and scoped dispatch invokers are deduplicated with exact static typing preserved and all targeted checks passing.

[^ch-spec]: `../spec.md`
[^py-di-ctx]: `src/py/vertebra/framework/di/_context.py::DIContext`
[^py-procedures]: `src/py/vertebra/framework/routing/procedures.py::ProcedureRouter`
[^py-router]: `src/py/vertebra/framework/routing/router.py::get`
[^py-app-core]: `src/py/vertebra/framework/app/core.py::Vertebra`
[^py-dispatch-args]: `src/py/vertebra/server/dispatch/arguments.py::_assemble_sync_fast_args`
[^py-dispatch-handlers]: `src/py/vertebra/server/dispatch/handlers.py::compile_handler_spec`
[^py-dispatch-guards]: `src/py/vertebra/server/dispatch/guards.py::_enforce_guards_sync`
