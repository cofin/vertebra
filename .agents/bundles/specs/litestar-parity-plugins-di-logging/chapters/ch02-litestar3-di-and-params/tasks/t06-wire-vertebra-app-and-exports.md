---
type: Task
id: "ch02-litestar3-di-and-params:t06"
chapter_id: ch02-litestar3-di-and-params
title: "Wire root app DIRegistry and DIContext into Vertebra and top-level exports"
description: "Own one root app-scoped DIRegistry and DIContext on Vertebra closed in shutdown(), define State(dict), support post-init dependency extension, check app-scope divergence, fix _rpc_http_handler, and update exports."
worksheet_format: full
status: draft
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch02-litestar3-di-and-params:t02"
  - "ch02-litestar3-di-and-params:t05"
read_set:
  - "src/py/vertebra/framework/_app.py:98-390"
  - "src/py/vertebra/framework/_app.py:643-738"
  - "src/py/vertebra/framework/__init__.py:1-150"
  - "src/py/vertebra/__init__.py:1-156"
files:
  - src/py/vertebra/framework/_app.py
  - src/py/vertebra/framework/__init__.py
  - src/py/vertebra/__init__.py
tests:
  - src/py/tests/unit/framework/test_vertebra_di.py
estimated_loc: 265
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
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Application container DI wiring and shutdown lifecycle"
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Audit of child-container singleton generator stack leaks"
tags:
  - di
  - vertebra-app
  - exports
  - lifecycle
commit: 713518f2
---

# Wire root app DIRegistry and DIContext into Vertebra and top-level exports

## Objective & Scope Boundary

Eliminate per-route `Container.create_child()` singleton copies and unclosed generator stacks on `Vertebra` (`src/py/vertebra/framework/_app.py`). Define a concrete `State(dict[str, Any])` subclass for `app.state`, wire one root `app`-scoped `DIRegistry` and `DIContext` closed in `Vertebra.shutdown()`, and add `Vertebra.extend_dependencies` for post-init plugin and autowire registration. Run `shared_scopes=("app",)` divergence checks in `Vertebra.add_route`, migrate `_rpc_http_handler` to typed `Request` and DI v3 arguments, and update lazy exports in `vertebra/__init__.py` and `vertebra/framework/__init__.py`.

Out of scope: `_dispatch.py` compilation (`t07`) and migrating `autowire.py`, `openapi.py`, `build/codegen/_metadata.py`, and `test_app.py` (`t08`).

## Bounded Read Manifest

- `src/py/vertebra/framework/_app.py:98-390` — `Vertebra.__init__`, `add_route`, `register`, and properties.
- `src/py/vertebra/framework/_app.py:643-738` — `startup`, `shutdown`, `_register_procedure_and_mount`, and `_rpc_http_handler`.
- `src/py/vertebra/framework/__init__.py:1-150` — framework lazy export map and `__lazy_modules__`.
- `src/py/vertebra/__init__.py:1-156` — top-level lazy exports and `_DI_EXPORTS`.

## Symbol & Signature Contracts

In `src/py/vertebra/framework/_app.py`:

- Define and export concrete `State`:
  ```python
  class State(dict[str, Any]):
      """Mutable application state dictionary seeded at app scope."""
  ```
  Wrap `self._state: State = State(app_config.state)` so `isinstance(app.state, dict)` remains `True` while `State` acts as an unambiguous typed framework seed.
- `Vertebra` DI registry and root context ownership:
  - Build `self._di_registry: DIRegistry` with `scopes=app_config.dependency_scopes or DEFAULT_SCOPES` and `di_plugins=self.plugins.di`.
  - Register built-in framework seeds first, then merge `app_config.dependencies` over them so user dependencies always take precedence over built-in seeds:
    - `Provider.seed(Vertebra, scope="app")` and `Provider.seed(State, scope="app")` when `"app"` is in `scopes`.
    - `Provider.seed(Request, scope="request")`, `Provider.seed(SecurityContext, scope="request")`, and `Provider.seed(Principal, scope="request")` when `"request"` is in `scopes`.
  - Freeze `self._di_registry` and enter `self._app_di_context: DIContext | None` once (seeded with `{Vertebra: self, State: self._state}`) when `"app"` is in `scopes`.
  - Close `self._app_di_context` once in `async def shutdown(self)` via `await self._app_di_context.aclose()`.
  - Track frozen route registries in `self._route_di_registries: list[DIRegistry]`.
  - Public read-only properties: `app.di_registry -> DIRegistry` and `app.app_di_context -> DIContext | None`.
- Post-init dependency extension method:
  ```python
  def extend_dependencies(self, dependencies: DependencyInput) -> DIRegistry: ...
  ```
  - Coerces `dependencies` via `coerce_dependencies(dependencies)` and returns `self._di_registry` immediately when empty.
  - Builds `new_registry = self._di_registry.merge(coerced).freeze()`.
  - When `"app"` is in `self._scopes`, checks `new_registry.check_divergence(route_reg, shared_scopes=("app",))` against every registry in `self._route_di_registries`.
  - Updates `self._di_registry = new_registry`, updates `self._dependencies`, and calls `self._app_di_context.rebind_registry(new_registry)` when `self._app_di_context is not None`.
  - `Vertebra.register(plugin)` invokes `self.extend_dependencies(added_deps)` when imperative plugin registration appends new entries to `app_config.dependencies`.
- `Vertebra.add_route(self, route: Route)`:
  - Builds `route_registry = self._di_registry.merge(effective_route.dependencies).freeze()`.
  - Because sibling routes share only the root `"app"` `DIContext` (never a `"request"` `DIContext`), checks `route_registry.check_divergence(self._di_registry, shared_scopes=("app",))` and against previously registered route registries with `shared_scopes=("app",)` when `"app"` is in `self._scopes`.
  - Appends `route_registry` to `self._route_di_registries`.
  - Computes active request seed keys as `(k for k in (Request, SecurityContext, Principal) if k in route_registry.providers and route_registry.providers[k].is_seed)`.
  - Pre-validates scopes at registration via `req_scope_index = route_registry.validate_scope("request", parent_scope="app" if self._app_di_context else None, seed_keys=active_req_seeds)` and `handler_scope_index = route_registry.validate_scope("handler", parent_scope="request")`.
  - Attaches `__vertebra_di_registry__ = route_registry`, `__vertebra_app_di_context__ = self._app_di_context`, `__vertebra_request_scope_index__ = req_scope_index`, and `__vertebra_handler_scope_index__ = handler_scope_index` onto the wrapped handler.
- `_register_procedure_and_mount` (`_app.py:676-684`) and `call_procedure`:
  - Annotate `async def _rpc_http_handler(request: Request) -> Any:` so `compile_handler_spec` resolves `request` as the typed `Request` seed.
  - Replace `container=self._container` with `di_registry=self._di_registry, app_di_context=self._app_di_context` in both `_rpc_http_handler` and `Vertebra.call_procedure`.
- In `src/py/vertebra/framework/__init__.py` and `src/py/vertebra/__init__.py`:
  - Replace legacy `Container`, `DependencyGraph`, `Inject`, and `Provide` exports with `Provider`, `provide`, `ProviderPlan`, `Dependency`, `NamedDependency`, `TypeDependency`, `DIRegistry`, `DIContext`, `State`, `FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `FromBody`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`, and `SkipValidation`.
  - Add `"vertebra.framework.params"` to `vertebra.framework.__lazy_modules__`.

## Edge Cases & Error Semantics

- **Zero per-route singleton leak**: Two routes sharing an `"app"`-scoped generator provider instantiate it once in `self._app_di_context` and close it once during `await app.shutdown()`.
- **Sibling route `"request"` overrides allowed**: Two routes on different routers or controllers overriding a `"request"`-scoped dependency register without raising `DIDivergenceError`. Overriding an `"app"`-scoped dependency consumed by a shared `"app"` provider raises `DIDivergenceError` at `add_route`.
- **User provider overrides built-in seed**: Registering `Provider(custom_principal, key=Principal, scope="request")` replaces the default `Principal` seed without raising `DIRegistrationError` or `DIScopeError`.
- **Custom `dependency_scopes`**: When `AppConfig.dependency_scopes` omits `"app"` (such as `("request", "handler")`), `self._app_di_context` is `None` and `route_registry.validate_scope("request", parent_scope=None, ...)` succeeds cleanly.
- **Clean-break exports**: `hasattr(vertebra, "Container")`, `hasattr(vertebra, "DependencyGraph")`, `hasattr(vertebra, "Inject")`, and `hasattr(vertebra, "Provide")` are all `False`.

## Public-Seam Test Blueprint

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Clean-break top-level exports | Inspect `vertebra` and `vertebra.framework` attributes | DI v3, `State`, and unified param symbols exist; `Container`, `DependencyGraph`, `Inject`, and `Provide` are absent |
| `State` subclass contract | `app = Vertebra(state={"k": 1})` | `isinstance(app.state, State)` and `isinstance(app.state, dict)` are both `True`; `app.app_di_context.solve_sync(State) is app.state` |
| Root `app` singleton shared & closed | Two routes sharing an `"app"`-scoped generator provider, then `await app.shutdown()` | Generator enters once and exits once during `shutdown()` |
| App-only cross-route `check_divergence` | Two routes overriding a `"request"` provider vs a route overriding an `"app"` provider consumed by a shared `"app"` provider | `"request"` overrides succeed; `"app"` divergence raises `DIDivergenceError` |
| Post-init `extend_dependencies` & `register(plugin)` | Call `app.extend_dependencies(...)` and imperative `app.register(plugin)` after `Vertebra()` | New providers resolve from `app.di_registry` and `app.app_di_context` without losing existing `"app"` singletons |
| User override of `Principal` seed | `Vertebra(dependencies={Principal: Provider(build_principal, scope="request")})` | `Principal` provider has `is_seed is False` and is excluded from `validate_scope` `seed_keys` |
| `_rpc_http_handler` typed `Request` & DI v3 | Register a `@query` procedure on `Vertebra` and invoke `call_procedure` and `_rpc_http_handler` | `_rpc_http_handler` annotates `request: Request` and invokes `_procedure_router.call` with `di_registry` and `app_di_context` |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_vertebra_di.py -q` fails before wiring DI v3 onto `Vertebra`.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_vertebra_di.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/_app.py src/py/vertebra/framework/__init__.py src/py/vertebra/__init__.py src/py/tests/unit/framework/test_vertebra_di.py` exit `0`. (Full `src/py/tests/unit/framework/test_app.py` runs in `t08` after `autowire.py`, `openapi.py`, and `_metadata.py` migrate off `Container`.)

## Acceptance Criteria

- [x] Maps to `CH02-R5` (`REQ-06`): `Vertebra` owns one root `app` `DIContext` closed in `shutdown()`, defines `State(dict)`, exposes `extend_dependencies`, runs `shared_scopes=("app",)` divergence checks, updates `_rpc_http_handler`, and removes `Container.create_child()`.
- [x] Top-level `vertebra` and `vertebra.framework` lazily export DI v3, `State`, and unified param symbols with zero legacy DI names.
- [x] All tests in `src/py/tests/unit/framework/test_vertebra_di.py` pass with zero Ruff warnings.

## Notes & Discoveries

- `src/py/vertebra/framework/_app.py` previously imported `OpenAPIConfig` and `OpenAPISpecBuilder` eagerly at module top level even though `Vertebra.__init__` already lazy-loaded `vertebra.framework.openapi` via `ensure_module`. Switching `Vertebra.enable_docs` to `ensure_module("vertebra.framework.openapi")` eliminates the eager import and prevents `openapi.py` (scheduled for migration off `Container` in `t08`) from blocking `Vertebra` imports and `test_vertebra_di.py`.
- Full `src/py/tests/unit/framework/test_app.py` and `make lint` across the full repo remain deferred until `t07` (`_dispatch.py`) and `t08` (`autowire.py`, `openapi.py`, `build/codegen/_metadata.py`, `test_app.py`) complete their DI v3 migration.
- Verified `test_vertebra_di.py` (58 passed), `test_router_di.py` (24 passed), `ruff check`, `ruff format --check`, `mypy`, and `pyright` on all four touched files with zero errors.
