---
type: Task
id: "ch02-litestar3-di-and-params:t07"
chapter_id: ch02-litestar3-di-and-params
title: "Compile one-shot request params, DIContext, and request-scoped guards in _dispatch.py"
description: "Migrate compile_handler_spec and guard resolution in _dispatch.py to RequestParams and DIContext, preserve the flattened async fast path, and update affected server tests and benchmark apps."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-litestar3-di-and-params:t06"
read_set:
  - "src/py/vertebra/server/_dispatch.py:130-538"
  - "src/py/vertebra/server/_dispatch.py:1318-1668"
  - "src/py/vertebra/framework/params.py:1-265"
  - "src/py/vertebra/framework/di/_context.py:1-255"
  - "src/py/tests/unit/server/test_runner.py:230-270"
  - "src/py/tests/unit/server/test_runner.py:618-636"
  - "src/py/tests/unit/server/test_runner.py:1044-1260"
  - "src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:412-453"
  - "src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:696-707"
  - "src/py/tests/unit/server/test_e2e.py:155-210"
  - "src/py/tests/unit/server/test_asgi.py:785-805"
  - "tools/benchmarks/apps/vertebra_app.py:55-80"
  - "tools/benchmarks/apps/data_native.py:75-100"
files:
  - src/py/vertebra/server/_dispatch.py
  - tools/benchmarks/apps/vertebra_app.py
  - tools/benchmarks/apps/data_native.py
tests:
  - src/py/tests/unit/server/test_runner.py
  - src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py
  - src/py/tests/unit/server/test_e2e.py
estimated_loc: 280
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-11-30T17:00:00Z"
updated_at: "2026-11-30T17:00:00Z"
sources:
  - id: vtb-dispatch
    resource: src/py/vertebra/server/_dispatch.py::compile_handler_spec
    title: "Handler compilation, parameter extraction, and guard evaluation"
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Audit of out-of-scope guard generator leaks and hot-path sync fast path"
tags:
  - dispatch
  - di
  - params
  - hot-path
commit: 713518f2
---

# Compile one-shot request params, DIContext, and request-scoped guards in _dispatch.py

## Objective & Scope Boundary

Migrate `src/py/vertebra/server/_dispatch.py` from legacy `Container`, ad-hoc extractors, implicit name DI, and reserved kwargs (`request`, `req`, `body`, `headers`, `method`, `path`, `query`) to DI v3 (`DIRegistry`, `DIContext`) and unified `RequestParams`. Preserve both the zero-allocation sync fast path (`DIContext.solve_sync_fast`) and the flattened coroutine fast path for async handlers without DI or guards. Run guards inside the active `request`-scoped `DIContext` so guard-resolved generator providers tear down at request end. Update unmigrated server tests and benchmark apps relying on legacy reserved kwargs (`test_runner.py`, `test_hotpath_dispatch_and_freethreaded.py`, `test_e2e.py`, `tools/benchmarks/apps/vertebra_app.py`, `tools/benchmarks/apps/data_native.py`).

Out of scope: `HTTPException` / `ProblemDetailsPlugin` error mapping, precompiled guard bindings, and logging across the five silent catch blocks (owned by `ch03-exceptions-and-problem-details`).

## Bounded Read Manifest

- `src/py/vertebra/server/_dispatch.py:130-538` — `_PARAM_EXTRACTORS`, `_CompiledParamPlan`, `HandlerSpec`, and `compile_handler_spec`.
- `src/py/vertebra/server/_dispatch.py:1318-1668` — `_compile_non_di_param`, query/header/cookie lookups, and `_enforce_guards_sync`/`_enforce_guards_async`.
- `src/py/vertebra/framework/params.py:1-265` — `compile_request_params`, `extract_param_declaration`, and `RequestParams`.
- `src/py/vertebra/framework/di/_context.py:1-255` — `DIContext`, `solve_sync_fast`, and `has_seed`.
- `src/py/tests/unit/server/test_runner.py:230-270`, `618-636`, `1044-1260` — `_resolve_handler_args`, `_handler_meta`, and native dispatch DI/guard tests.
- `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py:412-453`, `696-707` — simple extractor and `echo_body` tests to migrate to `Request` and `FromBody[bytes]`.
- `src/py/tests/unit/server/test_e2e.py:155-210` — `handler(req: Any)` tests to migrate to `handler(req: Request)`.
- `src/py/tests/unit/server/test_asgi.py:785-805` — flattened coroutine fast-path assertion (`coro.__qualname__ == parameterized_async.__qualname__`).
- `tools/benchmarks/apps/vertebra_app.py:55-80` and `tools/benchmarks/apps/data_native.py:75-100` — benchmark handlers using reserved `body: bytes` to migrate to `FromBody[bytes]`.

## Symbol & Signature Contracts

In `src/py/vertebra/server/_dispatch.py`:

- Update `compile_handler_spec` signature:
  ```python
  def compile_handler_spec(
      handler: Callable[..., Any],
      *,
      sync_to_thread: bool | None = None,
      route: Route | None = None,
      di_registry: DIRegistry | None = None,
      app_di_context: DIContext | None = None,
  ) -> HandlerSpec: ...
  ```
- Parameter resolution rules in `compile_handler_spec` (Litestar 3.0 parity):
  1. Explicit `Dependency` marker (`NamedDependency[T]`, `TypeDependency[T]`, `Annotated[T, Dependency(...)]`): resolve from `route_registry`. A missing non-default provider raises `MissingProviderError` at compile time; a missing provider with default uses `binding.default`.
  2. Framework seed type annotation (`Request`, `Vertebra`, `State`, `SecurityContext`, `Principal`): matched by type annotation only, never by parameter name. A 1-arg `def h(req: Request)` with no guards compiles directly to `invoker=handler`.
  3. Request parameter and body declarations: extract explicit markers (`FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `FromBody`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`), path template parameter names, typed struct/dataclass/Pydantic/attrs body annotations, and bare annotated scalar parameters (`int`, `str`, `float`, `bool`, `UUID`, `Decimal`, `date`, `datetime`, `Enum`, and their `| None` unions, which bind as query parameters, never implicit DI). Merge handler declarations with `route_registry.collect_request_param_declarations(handler_di_keys)` and compile once via `compile_request_params(all_declarations)`.
  4. Remove `_PARAM_EXTRACTORS` reserved-name fallbacks (`"request"`, `"req"`, `"body"`, `"headers"`, `"method"`, `"path"`, `"query"`) and remove the silent unknown-parameter-receives-request fallback. Any unannotated parameter (`def h(body)`), bare `Any`-annotated parameter (`def h(req: Any)`), or non-scalar/non-body unrecognized annotation without a marker raises `DIRegistrationError` at compile time.
- Execution paths in `compile_handler_spec`:
  - **0-arg, no guards**: direct `_invoke_no_args`.
  - **1-arg typed `Request`, no guards**: direct `invoker=handler`.
  - **Flattened async fast path (no DI and no guards)**: For `async def` handlers without DI or guards (such as `parameterized_async` in `test_asgi.py`), compile a sync wrapper that validates parameters via `compiled_params.extract_and_validate(request, path_map)`. Return `handler(*args)` or `handler(**kwargs)` directly without an outer `async def` wrapper (`coro.__qualname__ == handler.__qualname__`).
  - **Pure sync, no generators**: validate once with `validated = request_params.extract_and_validate(request, path_map)`, pass `request_params=validated` into `DIContext.solve_sync_fast(route_registry, scope_index, ...)` for request and handler dependencies, and invoke `handler` with zero `DIContext` or `asyncio.Lock` allocations.
  - **Sync with generators or guards needing request DI**: validate once, enter `with DIContext(route_registry, "request", parent=app_ctx, seeds=req_seeds, request_params=validated, scope_index=req_scope_index) as req_ctx:`, enforce guards inside `req_ctx`, enter `with DIContext(route_registry, "handler", parent=req_ctx, scope_index=handler_scope_index) as handler_ctx:`, invoke `handler`, and unwind LIFO.
  - **Async handler with DI or guards (or sync handler with async DI or async guards)**: validate once, enter `async with DIContext(route_registry, "request", parent=app_ctx, seeds=req_seeds, request_params=validated, scope_index=req_scope_index) as req_ctx:`, enforce guards inside `req_ctx`, enter `async with DIContext(route_registry, "handler", parent=req_ctx, scope_index=handler_scope_index) as handler_ctx:`, await `handler`, and unwind LIFO.
- Security context resolution inside guards (`_resolve_security_context_sync` and `_resolve_security_context_async`):
  - Receive active `req_ctx: DIContext` and `request`.
  - Build `req_seeds` per request with `Request: request`, plus `Principal: request.principal` when `Principal` is a seed and `request.principal is not None`, plus `SecurityContext: request.security_context` when `SecurityContext` is a seed and `request.security_context is not None`.
  - Resolve in precedence order without raising `DIScopeError` when `request.principal is None`:
    1. If `SecurityContext` is in `req_ctx.registry.providers` and either `not provider.is_seed` or `req_ctx.has_seed(SecurityContext)`: solve `SecurityContext` from `req_ctx`.
    2. Else if `"security_context"` is in `req_ctx.registry.providers`: solve `"security_context"` from `req_ctx`.
    3. Else if `Principal` is in `req_ctx.registry.providers` and (`not provider.is_seed` or `req_ctx.has_seed(Principal)`), or `"principal"` is in `req_ctx.registry.providers`: solve it from `req_ctx` and wrap non-`None` results in `SecurityContext(principal=principal)`.
    4. Else return `SecurityContext(principal=getattr(request, "principal", None))`.
- Migrate caller handlers in tests and benchmarks:
  - `src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py`: update `test_compile_handler_spec_specializes_simple_extractors` and `echo_body` to use `FromBody[bytes]` and `req: Request`.
  - `src/py/tests/unit/server/test_e2e.py:156,199`: update `handler(req: Any)` to `handler(req: Request)`.
  - `src/py/tests/unit/server/test_runner.py:230-270,618-636,1044-1260`: update `_resolve_handler_args`, `_handler_meta`, and native dispatch tests to typed `Request`, `FromBody[bytes]`, and explicit `Dependency` markers.
  - `tools/benchmarks/apps/vertebra_app.py:66`: update `echo(body: bytes)` to `echo(body: FromBody[bytes])`.
  - `tools/benchmarks/apps/data_native.py:87`: update `put_object_endpoint(key: str, body: bytes = b"")` to `put_object_endpoint(key: FromPath[str], body: FromBody[bytes] = b"")`.

## Edge Cases & Error Semantics

- A guard resolving a `"request"`-scoped generator `Principal` provider that rejects with `PermissionDeniedError` still runs the generator's `finally` cleanup block on request exit.
- A provider declaring `x_tenant: FromHeader[str]` and a handler declaring `tenant: Annotated[str, Parameter(header="X-Tenant")]` share one validated value from `RequestParams` keyed by `("header", "x-tenant")`. Conflicting types raise `ParamConflictError` at startup.
- `ParamValidationError` (which subclasses `msgspec.ValidationError`) returns HTTP `400` from `build_error_response`, ready for `ch03`'s `ValidationException` and `ProblemDetailsPlugin`.
- `sync_to_thread` on a route handler disables thread offload when `effective_is_async` is `True`. Provider-level `Provider(..., sync_to_thread=True)` marks the compiled route `effective_is_async = True` so it runs via the async DI path.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Typed `Request` fast path | `def h(req: Request) -> str` | `compile_handler_spec(h).invoker is h` and `_resolve_handler_args` returns `(req,)` |
| Flattened async fast path preserved | `async def parameterized_async(user_id: int, tag: str = "v1")` | `spec.invoker(req).__qualname__ == parameterized_async.__qualname__` (`test_asgi.py`) |
| Reserved kwargs removed & scalar query default | Unannotated `def h(body)` or `def h(req: Any)` vs `def h(service: str)` with `"service"` registered in DI | Unannotated/`Any` raises `DIRegistrationError` at compile time; `service: str` binds as required query param (400 if absent, never injects DI `"service"`) |
| Shared provider + handler request param | Provider `x_tenant: FromHeader[str]` and handler `tenant: Annotated[str, Parameter(header="X-Tenant")]` | Both receive `"acme"` from one `extract_and_validate` call |
| Guard generator teardown & unauthenticated `None` | Guard resolving `"request"`-scoped `Principal` generator that denies access; unauthenticated request with default `Principal` seed | Denying guard returns `403` and runs generator `finally`; unauthenticated request returns `SecurityContext(principal=None)` without `DIScopeError` |
| One-shot `msgspec.Struct` validation | Route with path `{id:int}`, constrained `Parameter(query="limit", ge=1, le=50)`, header, cookie, and `JSONBody[Item]` | Valid request returns `200`; `?limit=99` fails with `400` (`ParamValidationError`) |
| Sync fast path vs async promotion | Sync handler with pure sync DI (`is_async is False`) vs async DI (`is_async is True`) | Dispatches inline without loop for pure sync; promotes for async DI |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/server/test_runner.py -k "resolve_handler_args or native_dispatch or router_and_controller or shared_root_handler" -q` fails before migrating `_dispatch.py`.
- Final: `uv run --no-sync pytest src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_asgi.py -q` and `uv run --no-sync ruff check src/py/vertebra/server/_dispatch.py tools/benchmarks/apps/vertebra_app.py tools/benchmarks/apps/data_native.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_e2e.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R5` (`REQ-06`, `REQ-07`): `_dispatch.py` uses `DIRegistry`, `DIContext`, and `RequestParams` with zero legacy `Container` imports, zero implicit name DI, zero reserved kwargs, zero guard generator leaks, and preserved flattened async fast path.
- [x] All affected server tests (`test_runner.py`, `test_hotpath_dispatch_and_freethreaded.py`, `test_e2e.py`, `test_asgi.py`) and benchmark app edits pass Ruff and pytest.

## Notes & Discoveries

- `DIContext.solve_sync_fast` delegates outer-scope lookups (`plan.scope_index < scope_index`) to `parent.solve_sync(key)`, which resolves against `parent.registry` (`app_ctx.registry`). Therefore `_can_solve_subgraph_sync_fast` restricts the zero-allocation sync fast path to subgraphs whose nodes live in the target scope (`request` or `handler`) or already exist in `app_ctx.registry.providers`. Route-local `app`-scoped providers or `handler`-scoped providers that depend on `request`-scoped providers/seeds transparently enter the scoped `DIContext` path (`_invoke_sync_scoped`) so they resolve without `MissingProviderError` or `DIScopeError`.
- Security guard DI keys (`SecurityContext`, `"security_context"`, `Principal`, `"principal"`) are inspected at compile time so non-seed guard providers propagate `is_subgraph_async`, `requires_thread`, `is_subgraph_generator`, and `collect_request_param_declarations` into `HandlerSpec` and `RequestParams`.
- `build_error_response` maps `ParamValidationError` to `exc.status_code` (HTTP `400`), leaving `HTTPException` / `ProblemDetailsPlugin` mapping to `ch03`.
- Verified `193 passed` across `test_runner.py`, `test_hotpath_dispatch_and_freethreaded.py`, `test_e2e.py`, and `test_asgi.py`, plus `ruff check`, `ruff format --check`, `mypy`, and `pyright` (0 issues).
