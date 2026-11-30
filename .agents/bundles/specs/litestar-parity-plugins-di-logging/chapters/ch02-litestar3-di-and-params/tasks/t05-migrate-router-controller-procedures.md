---
type: Task
id: "ch02-litestar3-di-and-params:t05"
chapter_id: ch02-litestar3-di-and-params
title: "Migrate Router, Controller, Route, and ProcedureRouter to DI v3"
description: "Update Route, Router, Controller, and ProcedureRouter to accept mapping or sequence Provider dependencies, use explicit Dependency markers, and resolve procedures through DIRegistry and DIContext."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-litestar3-di-and-params:t04"
read_set:
  - "src/py/vertebra/framework/_router.py:49-294"
  - "src/py/vertebra/framework/_router.py:421-498"
  - "src/py/vertebra/framework/procedures.py:40-296"
  - "src/py/vertebra/framework/procedures.py:428-460"
  - "src/py/vertebra/framework/di/__init__.py:1-80"
files:
  - src/py/vertebra/framework/_router.py
  - src/py/vertebra/framework/procedures.py
tests:
  - src/py/tests/unit/framework/test_router_di.py
estimated_loc: 210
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
  - id: vtb-router
    resource: src/py/vertebra/framework/_router.py::Controller
    title: "Route, Router, and Controller hierarchical DI bindings"
  - id: vtb-procedures
    resource: src/py/vertebra/framework/procedures.py::ProcedureRouter
    title: "Typed RPC Procedure and ProcedureRouter DI resolution"
tags:
  - di
  - routing
  - procedures
commit: 713518f2
---

# Migrate Router, Controller, Route, and ProcedureRouter to DI v3

## Objective & Scope Boundary

Migrate `src/py/vertebra/framework/_router.py` and `src/py/vertebra/framework/procedures.py` off legacy `Provide`, `Inject`, and `Container` onto DI v3 (`Provider`, `Dependency`, `DIRegistry`, `DIContext`). Support both mapping (`Mapping[DependencyKey, Provider | Callable]`) and sequence (`Sequence[Provider]`) dependency declarations at `Route`, `Router`, `Controller`, and `Procedure` layers, and remove implicit name DI and reserved `"request"`/`"req"` kwargs in `ProcedureRouter.call`.

Out of scope: `Vertebra` app integration (`t06`) and HTTP `_dispatch.py` handler compilation (`t07`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_router.py:49-294` — `Route`, `Controller`, `Router` dependency merging and binding.
- `src/py/vertebra/framework/_router.py:421-498` — `_route` decorator and `_bind_controller_method`.
- `src/py/vertebra/framework/procedures.py:40-296` — `Procedure`, `ProcedureRouter`, and `ProcedureRouter.call`.
- `src/py/vertebra/framework/procedures.py:428-460` — `_infer_procedure_types`.
- `src/py/vertebra/framework/di/__init__.py:1-80` — DI v3 public API.

## Symbol & Signature Contracts

- Type alias used across `_router.py` and `procedures.py`:
  ```python
  type DependencyInput = Mapping[DependencyKey, Provider | Callable[..., Any]] | Sequence[Provider] | None
  ```
- In `src/py/vertebra/framework/_router.py`:
  - `Route.dependencies: dict[DependencyKey, Provider]` (normalized via `coerce_dependencies` in `__post_init__` / `with_context`).
  - `Router.__init__(..., dependencies: DependencyInput = None, ...)`, `Controller.dependencies: ClassVar[DependencyInput] = {}`, and `get`/`post`/`put`/`delete`/`patch(..., dependencies: DependencyInput = None, ...)`.
  - `Controller._resolve_binding_mode`: uses `inspect_callable_bindings(cls)` and registers constructor-injected controllers as `merged_deps[ctrl_key] = Provider(cls, key=ctrl_key, kind="named", scope="request")` with `_bind_controller_method` annotating `_controller_self` as `Annotated[ctrl_cls, Dependency(ctrl_key)]`.
- In `src/py/vertebra/framework/procedures.py`:
  - `Procedure.dependencies: dict[DependencyKey, Provider]` and `Procedure.with_context(..., dependencies: DependencyInput = None, ...)`.
  - `ProcedureRouter.__init__(..., dependencies: DependencyInput = None, di_registry: DIRegistry | None = None, app_di_context: DIContext | None = None)` and `ProcedureRouter.from_proto(..., dependencies: DependencyInput = None, di_registry: DIRegistry | None = None, app_di_context: DIContext | None = None)`.
  - `ProcedureRouter.call(self, name: str, payload: Any = None, *, request: Any = None, di_registry: DIRegistry | None = None, app_di_context: DIContext | None = None) -> Any`:
    - Builds or caches a frozen per-procedure `DIRegistry` merged from `base_registry` + `proc.dependencies` (plus `Provider.seed(Request, scope="request")`).
    - Reuses `app_di_context` without copying singletons or creating leaking child stacks. Enters `request` -> `handler` `DIContext` seeded with `{Request: request}` when `request is not None`, resolves explicit `Dependency` markers and typed `Request` seed parameters, binds the coerced payload to the single non-DI payload parameter, and awaits or returns the result.
  - `_infer_procedure_types`: skips parameters where `binding.marker is not None` or `binding.annotation is Request`.

## Edge Cases & Error Semantics

- Passing a `Sequence[Provider]` (for example `[provide_repo, provide_audit]` decorated with `@provide`) to `Router`, `Controller`, `@get`, or `ProcedureRouter` normalizes cleanly into `dict[DependencyKey, Provider]` keyed by `provider.resolved_key`.
- Inner layer dependencies (`Route` over `Controller` over `Router` over `Vertebra`) override outer layer dependencies sharing the same `DependencyKey`.
- Procedure parameters without an explicit `Dependency` marker are never silently resolved from `DIRegistry` by parameter name; bare `req: Request` resolves via the `Request` seed, and unannotated `request` is not treated as a reserved kwarg.
- If a procedure has an `"app"`-scoped provider and `app_di_context` is `None` (standalone `ProcedureRouter` without `Vertebra`), `ProcedureRouter` lazily enters a router-owned `"app"` `DIContext` closed via `await router.aclose()`.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Sequence `@provide` on `Router` & `Controller` | `Router(dependencies=[provide_repo])` with `Controller` using `NamedDependency[Repo]` | Route receives coerced `Provider` dict and merges inner overrides cleanly |
| Constructor-injected `Controller` | `Controller.__init__(self, repo: NamedDependency[Repo])` | `_bind_controller_method` annotates `_controller_self` with `Dependency(ctrl_key)` and registers `Provider(cls, scope="request")` |
| `ProcedureRouter.call` with DI v3 & generators | Procedure with `NamedDependency[Session]` generator and `Request` seed | Generator enters before call and tears down after call; `app`-scoped provider runs once across two calls |
| Implicit name & reserved kwarg removed | Procedure `def p(repo: str = "d")` when `"repo"` is registered, and `def q(request: str = "x")` | Neither silently injects DI `"repo"` nor `Request`; defaults remain `"d"` and `"x"` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_router_di.py -q` fails before updating `_router.py` and `procedures.py`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_router_di.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/_router.py src/py/vertebra/framework/procedures.py src/py/tests/unit/framework/test_router_di.py` exit `0`.

## Acceptance Criteria

- [x] Maps to `CH02-R5` (`REQ-06`): `_router.py` and `procedures.py` contain zero references to legacy `Provide`, `Inject`, `Container`, or `create_child`.
- [x] All tests in `src/py/tests/unit/framework/test_router_di.py` pass with zero Ruff warnings.

## Notes & Discoveries

- `_infer_procedure_types` in `src/py/vertebra/framework/procedures.py` now resolves postponed `return` annotations via `typing.get_type_hints(..., include_extras=True)` before falling back to `inspect.signature(fn).return_annotation`, fixing `output_type` inference under `from __future__ import annotations`.
- `Controller._resolve_binding_mode` requires both `b.has_default` and `b.marker is None` before instantiating a singleton controller so optional `Dependency`-marked constructor parameters still resolve per request.
- `Vertebra` app integration (`t06`) and HTTP dispatch compilation (`t07`) remain out of scope for this task, so repo-wide `make lint` was not run here; targeted `ruff check`, `ruff format --check`, `mypy`, `pyright`, and `pytest` all exited `0` on the owned files and Chapter 2 DI tests (`191 passed`).
