---
type: Task
id: "ch02-litestar3-di-and-params:t04"
chapter_id: ch02-litestar3-di-and-params
title: "DIContext, zero-allocation solve_sync_fast, free-threaded async solve, and LIFO teardown"
description: "Implement DIContext with fast sync resolution, validated request-param forwarding, free-threaded-safe async locking, sync_to_thread contextvars preservation, and LIFO generator teardown."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-litestar3-di-and-params:t03"
read_set:
  - "src/py/vertebra/framework/di/_core.py:1-240"
  - "src/py/vertebra/framework/di/_registry.py:1-260"
  - "src/py/vertebra/framework/di/__init__.py:1-60"
  - "src/py/vertebra/framework/params.py:1-90"
files:
  - src/py/vertebra/framework/di/_context.py
  - src/py/vertebra/framework/di/__init__.py
tests:
  - src/py/tests/unit/framework/test_di_context.py
estimated_loc: 255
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
  - id: litestar-di-pr
    resource: https://github.com/litestar-org/litestar/pull/5227
    title: "Litestar 3.0 PR #5227 DIContext, PreparedDIContext, and LIFO teardown"
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Free-threaded Python 3.14t/3.15t and zero-allocation sync fast-path constraints"
tags:
  - di
  - context
  - concurrency
  - free-threading
commit: 713518f2
---

# DIContext, zero-allocation solve_sync_fast, free-threaded async solve, and LIFO teardown

## Objective & Scope Boundary

Implement `src/py/vertebra/framework/di/_context.py` providing `DIContext` and finalize `src/py/vertebra/framework/di/__init__.py`. Deliver a zero-allocation `DIContext.solve_sync_fast` path for pure-sync generator-free subgraphs and a free-threaded-safe `async solve` path for Python `3.14t` and `3.15t`. Support validated request-parameter lookup from `RequestParams`, `sync_to_thread`, strict scope boundaries, `use_cache=False`, registry rebinding for post-init app extensions, and LIFO exception-propagating generator teardown.

Out of scope: wiring into `Vertebra`, `Router`, `Controller`, `ProcedureRouter`, and `_dispatch.py` (`t05` through `t07`).

## Bounded Read Manifest

- `src/py/vertebra/framework/di/_core.py:1-240` — `Provider`, `DependencyKey`, exceptions, and `DependencyBinding`.
- `src/py/vertebra/framework/di/_registry.py:1-260` — `DIRegistry` and `ProviderPlan`.
- `src/py/vertebra/framework/di/__init__.py:1-60` — package exports to finalize.
- `src/py/vertebra/framework/params.py:1-90` — `ParamKey` and `ParamDeclaration`.

## Symbol & Signature Contracts

In `src/py/vertebra/framework/di/_context.py`:

```python
class DIContext:
    def __init__(
        self,
        registry: DIRegistry,
        scope: str,
        *,
        parent: DIContext | None = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        request_params: Mapping[ParamKey, Any] | None = None,
        scope_index: int | None = None,
    ) -> None: ...

    @staticmethod
    def solve_sync_fast(
        registry: DIRegistry,
        scope_index: int,
        key: DependencyKey,
        *,
        parent: DIContext | None = None,
        seeds: Mapping[DependencyKey, Any] | None = None,
        request_params: Mapping[ParamKey, Any] | None = None,
        local_cache: dict[DependencyKey, Any] | None = None,
    ) -> Any: ...

    @property
    def scope(self) -> str: ...
    @property
    def scope_index(self) -> int: ...
    @property
    def registry(self) -> DIRegistry: ...
    @property
    def parent(self) -> DIContext | None: ...
    @property
    def seeds(self) -> MappingProxyType[DependencyKey, Any]: ...

    def has_seed(self, key: DependencyKey) -> bool: ...
    def rebind_registry(self, registry: DIRegistry) -> None: ...
    def solve_sync(self, key: DependencyKey) -> Any: ...
    def solve_many_sync(self, keys: Sequence[DependencyKey]) -> tuple[Any, ...]: ...
    async def solve(self, key: DependencyKey) -> Any: ...
    async def solve_many(self, keys: Sequence[DependencyKey]) -> tuple[Any, ...]: ...
    def close(self, exc: BaseException | None = None) -> None: ...
    async def aclose(self, exc: BaseException | None = None) -> None: ...
    def __enter__(self) -> DIContext: ...
    def __exit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> bool: ...
    async def __aenter__(self) -> DIContext: ...
    async def __aexit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> bool: ...
```

Update `src/py/vertebra/framework/di/__init__.py` `__all__` to export:
- `CaptiveDependencyError`, `CircularDependencyError`, `DEFAULT_SCOPES`, `DIContext`, `DIDivergenceError`, `DIError`, `DIRegistrationError`, `DIRegistry`, `DIScopeError`, `Dependency`, `DependencyBinding`, `DependencyKey`, `DependencyKind`, `MissingProviderError`, `NamedDependency`, `Provider`, `ProviderPlan`, `Scope`, `TypeDependency`, `coerce_dependencies`, `extract_dependency_marker`, `inspect_callable_bindings`, `provide`.

## Edge Cases & Error Semantics

- **Strict scope enforcement**: Resolving a key whose `scope_index` is not owned by `self` or an ancestor `parent` raises `DIScopeError`. When `scope_index` is `None`, `DIContext.__init__` validates `scope` and `parent` via `registry.validate_scope(...)`; callers that pre-validated via `registry.validate_scope(...)` at startup pass `scope_index` directly to skip per-request checks.
- **Missing seed at runtime**: Resolving a seed key absent from `seeds` raises `DIScopeError`. `has_seed(key)` lets callers inspect whether an optional seed (such as `Principal`) was supplied for the current scope.
- **Validated request-parameter lookup**: When invoking a provider whose `plan.request_params` is non-empty, look up each `decl.param_key` (`(location, wire_name)`) in `self._request_params`, walking ancestor `parent` contexts when absent on the inner context. If missing and `decl.has_default`, pass `decl.default`; otherwise raise `DIScopeError`.
- **Safe registry rebinding**: `rebind_registry(registry)` verifies `registry.is_frozen` and `registry.check_divergence(self._registry, shared_scopes=(self._scope,))`, then swaps `self._registry` while preserving cached values and generator teardowns already entered on this context.
- **Sync call on async subgraph**: Calling `solve_sync` on a key whose `plan.is_subgraph_async` is `True` raises `DIScopeError`.
- **Zero-allocation sync fast path**: `DIContext.solve_sync_fast` resolves pure-sync generator-free subgraphs from `ProviderPlan` tuples without allocating a `DIContext`, `asyncio.Lock`, or teardown stack. Outer `"app"` values delegate to `parent.solve_sync(key)`.
- **Free-threaded safety (`3.14t`/`3.15t`)**: Each cached provider cell holds a `threading.Lock` protecting cell state (`UNSET`, `RESOLVING`, `READY`) and per-loop `asyncio.Lock` instances keyed by running event loop. Concurrent threads resolving one `"app"` provider on separate loops initialize it once and share the result.
- **`sync_to_thread` with shared `contextvars.Context`**: Sync callable providers with `sync_to_thread=True` run via `asyncio.to_thread(ctx.run, ...)`. Sync generator providers capture one `contextvars.copy_context()` and execute both `next(gen)` and teardown (`next` or `throw`) on that same `Context` so `ContextVar` tokens reset safely.
- **Unified LIFO exception-propagating teardown**: Sync and async generators append to one ordered `_teardown` list and unwind in reverse order on `close` or `aclose`:
  - Active exceptions throw into earlier generators via `gen.throw(exc)` or `await agen.athrow(exc)`.
  - If a generator catches and suppresses `exc` (`StopIteration` or `StopAsyncIteration`), `active_exc` clears to `None` and `__exit__` / `__aexit__` returns `True`.
  - If a generator yields a second time during teardown, close it and raise `DIError("Generator provider yielded more than once")`.
- **`use_cache=False`**: Instantiates fresh on every solve while attaching generator teardown to the owning scope's LIFO stack.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Three-scope hierarchy | `app` -> `request` -> `handler` contexts sharing one `app` context across two requests | `app` runs once, `request` once per request, `handler` once per handler, closed at matching exits |
| Strict scope error | Resolve `"request"` generator inside `"app"`-only context | Raises `DIScopeError` with zero leak into `app` teardown |
| Provider request-param forwarding | `"handler"` provider declaring `x_tenant: FromHeader[str]` inside `"request"` context with `request_params={("header", "x-tenant"): "acme"}` | Resolves `"acme"` from parent `"request"` context; missing non-default raises `DIScopeError` |
| Zero-allocation `solve_sync_fast` | Pure sync provider chain (`app` + `request`) with `request_params` | Returns expected value with `is_pure_sync_no_gen(...) is True` |
| Registry rebinding | `app_ctx.rebind_registry(extended_registry)` after solving `"app"` provider A | Preserves cached A instance and solves newly added `"app"` provider B |
| LIFO exception propagation | Sync gen A enters, async gen B enters, body raises `ValueError("boom")` | B receives `ValueError` via `athrow`, then A via `throw`, in order `["B_err", "A_err"]` |
| Double-yield rejection | Generator yielding twice (`yield 1; yield 2`) | Teardown raises `DIError` naming double yield |
| `sync_to_thread` + `ContextVar` | Sync generator with `sync_to_thread=True` setting and resetting a `ContextVar` token | Runs off main thread and resets `ContextVar` token on the same `contextvars.Context` |
| Free-threaded concurrent `app` init | 8 threads concurrently solving one `"app"` provider behind a `threading.Barrier` | Provider runs once and all threads receive the identical object |
| `use_cache=False` | Non-cached generator solved twice in one `"request"` context | Two distinct instances returned; both tear down in LIFO order |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py -q` fails before implementing `_context.py`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_di_provider.py src/py/tests/unit/framework/test_di_registry.py src/py/tests/unit/framework/test_di_context.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/di/ src/py/tests/unit/framework/test_di_*.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R3` (`REQ-05`): `DIContext` implements `app`/`request`/`handler` scopes, `solve_sync_fast`, request-param lookup, `rebind_registry`, thread-safe `async solve`, `sync_to_thread` context preservation, double-yield rejection, and LIFO exception propagation.
- [x] `vertebra.framework.di.__all__` exports the full DI v3 surface with zero legacy `Container`, `DependencyGraph`, `Inject`, `Provide`, or `RequestScope` symbols and no unused `DIContext.inject`.

## Notes & Discoveries

- `_ProviderCell` combines a `threading.Condition(threading.Lock())`, per-loop `asyncio.Lock` entries in a `WeakKeyDictionary`, and cross-loop `(loop, asyncio.Event)` waiters woken via `loop.call_soon_threadsafe(event.set)` so concurrent threads resolving one `app`-scoped provider across separate event loops initialize it strictly once without blocking event loops or deadlocking on init failures.
- Full workspace `make lint` was not run during `t04` because downstream modules (`_app.py`, `_router.py`, `_dispatch.py`, `procedures.py`, `openapi.py`, extensions) still import legacy DI symbols until `t05`–`t07`; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` across `src/py/vertebra/framework/di/` and `src/py/tests/unit/framework/test_di_*.py` all passed cleanly.
- Concurrent `threading.Barrier` tests ran under Python 3.12 in `.venv`; native Python `3.14t`/`3.15t` free-threaded verification remains deferred to CI / `bench-ft`.
