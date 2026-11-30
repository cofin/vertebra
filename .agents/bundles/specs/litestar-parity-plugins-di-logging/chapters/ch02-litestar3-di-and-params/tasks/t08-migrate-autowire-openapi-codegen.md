---
type: Task
id: "ch02-litestar3-di-and-params:t08"
chapter_id: ch02-litestar3-di-and-params
title: "Migrate autowire, channels, security, openapi, and codegen metadata to DI v3"
description: "Update AutowireLoader, AutowirePlugin, ChannelsPlugin, SecurityPlugin, OpenAPISpecBuilder, and RouteCollector to DI v3, and migrate test_app.py and test_framework_subdomains.py."
worksheet_format: compact
status: draft
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch02-litestar3-di-and-params:t06"
read_set:
  - "src/py/vertebra/framework/autowire.py:69-140"
  - "src/py/vertebra/framework/channels.py:120-190"
  - "src/py/vertebra/framework/security.py:240-290"
  - "src/py/vertebra/framework/openapi.py:438-476"
  - "src/py/vertebra/build/codegen/_metadata.py:1-25"
  - "src/py/vertebra/build/codegen/_metadata.py:113-126"
  - "src/py/vertebra/build/codegen/_metadata.py:214-258"
  - "src/py/tests/unit/framework/test_app.py:200-340"
  - "src/py/tests/unit/framework/test_framework_subdomains.py:65-176"
files:
  - src/py/vertebra/framework/autowire.py
  - src/py/vertebra/framework/channels.py
  - src/py/vertebra/framework/security.py
  - src/py/vertebra/framework/openapi.py
  - src/py/vertebra/build/codegen/_metadata.py
tests:
  - src/py/tests/unit/framework/test_app.py
  - src/py/tests/unit/framework/test_framework_subdomains.py
estimated_loc: 225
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
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Internal DI import blast-radius inventory"
tags:
  - di
  - autowire
  - channels
  - openapi
  - codegen
commit: 713518f2
---

# Migrate autowire, channels, security, openapi, and codegen metadata to DI v3

## Objective & Scope Boundary

Migrate `autowire.py` (`AutowireLoader` and `AutowirePlugin`), `channels.py` (`ChannelsPlugin`), `security.py` (`SecurityPlugin`), `openapi.py`, and `build/codegen/_metadata.py` off legacy `Container`, `Provide`, `scope="singleton"`, and `create_child()` onto DI v3 (`Provider`, `DIRegistry`, `Vertebra.extend_dependencies`, and explicit `Dependency` markers). Migrate `test_app.py` and `test_framework_subdomains.py` and verify the full codegen test suite.

Out of scope: queue and extension migrations (`t09` through `t11`) and `QueuePlugin` / `EmailPlugin` / `DatabasePlugin` / `AgentPlugin` / `BrokerPlugin` migrations (`t12`).

## Bounded Read Manifest

- `src/py/vertebra/framework/autowire.py:69-140` — `AutowireLoader.register_all` and `AutowirePlugin.on_app_init`.
- `src/py/vertebra/framework/channels.py:120-190` — `ChannelsPlugin.on_app_init` dependency registration.
- `src/py/vertebra/framework/security.py:240-290` — `SecurityPlugin.on_app_init` `"security_context"` provider registration.
- `src/py/vertebra/framework/openapi.py:438-476` — `OpenAPISpecBuilder.from_app` DI filtering and request body schema inspection.
- `src/py/vertebra/build/codegen/_metadata.py:1-25`, `113-126`, and `214-258` — `RouteCollector._collect_vertebra` and `_from_route`.
- `src/py/tests/unit/framework/test_app.py:200-340` — controller, OpenAPI, `RouteCollector`, and `AutowireLoader` tests.
- `src/py/tests/unit/framework/test_framework_subdomains.py:65-176` — subdomain DI and plugin tests.

## Contracts & Edge Cases

- `AutowireLoader.register_all(self, app: Any, *, service_scope: Scope = "app")`: builds `[Provider(svc_cls, key=svc_cls, kind="type", scope=service_scope) for svc_cls in services]` and registers them post-init via `app.extend_dependencies(...)` before registering controllers.
- `AutowirePlugin`: defaults `service_scope: Scope = "app"` and registers each discovered service in `app_config.dependencies` via `app_config.dependencies.setdefault(svc_cls, Provider(svc_cls, key=svc_cls, kind="type", scope=self._service_scope))`.
- `ChannelsPlugin.on_app_init`: upgrades the `ch01` plain zero-argument callable to `app_config.dependencies.setdefault(self._dependency_key, Provider.value(self._backend, key=self._dependency_key, scope="app"))`.
- `SecurityPlugin.on_app_init`: registers `Provider(provider_fn, key="security_context", scope="request")` via `setdefault` so guards and handlers share one `SecurityContext` per request.
- `OpenAPISpecBuilder.from_app`, `OpenAPISpecBuilder.add_route`, and `OpenAPIPlugin`: remove legacy `Container` and `DependencyGraph` arguments; inspect route handlers via `inspect_callable_bindings(handler, di_plugins=app.plugins.di)`, exclude parameters with `binding.marker is not None` or framework seed types (`Request`, `Vertebra`, `State`, `SecurityContext`, `Principal`), and detect `JSONBody[T]`, `FromBody[T]`, `Body(...)`, and `msgspec.Struct` bodies without child containers.
- `RouteCollector._from_route`: replaces `app_container: Container | None` with `di_registry: DIRegistry | None`, filters out parameters with `binding.marker is not None` or typed framework seeds (`Request`, `State`, `Vertebra`, `SecurityContext`, `Principal`), and preserves path, query, header, cookie, and body metadata.
- Update `test_app.py` (`_WidgetController`, `_ConstructorInjectedController`, `OrderController`, export assertions, `app.app_di_context.solve_sync(OrderService)`) and `test_framework_subdomains.py` (`AutowirePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `DIRegistry`, `DIContext`, `Provider`, `ProcedureRouter`).

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Post-init `AutowireLoader.register_all` | `AutowireLoader.register_all(app)` with `OrderService` and `OrderController` | Calls `app.extend_dependencies`, mounts `/orders`, and resolves `OrderService` via `app.app_di_context.solve_sync(OrderService)` |
| `AutowirePlugin`, `ChannelsPlugin`, `SecurityPlugin` | `Vertebra(plugins=[AutowirePlugin(...), ChannelsPlugin(), SecurityPlugin(...)])` | Registers DI v3 `Provider` entries with `"app"` / `"request"` scopes; zero `Provide` or `scope="singleton"` references |
| OpenAPI DI exclusion | Handler with `NamedDependency[Repo]`, `req: Request`, and `JSONBody[CreateItem]` | `requestBody` references `CreateItem`; DI and seed params excluded from OpenAPI |
| Codegen `RouteCollector` & suites | `RouteCollector().collect(app)` and `src/py/tests/unit/codegen/` + `test_codegen_suite.py` | Excludes DI and seed parameters while retaining request params and Valibot/Zod constraints |

## Verification

- Initial: `uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_framework_subdomains.py -q` fails on legacy `Container` and `Provide` imports.
- Final: `uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_framework_subdomains.py src/py/tests/unit/codegen/ src/py/tests/unit/extensions/test_codegen_suite.py -q` and `uv run --no-sync ruff check src/py/vertebra/framework/autowire.py src/py/vertebra/framework/channels.py src/py/vertebra/framework/security.py src/py/vertebra/framework/openapi.py src/py/vertebra/build/codegen/_metadata.py src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_framework_subdomains.py` exit `0`.

## Acceptance Criteria

- [ ] Maps to `CH02-R6` (`REQ-06`): zero `Container`, `Provide`, `scope="singleton"`, or `create_child` references remain in `autowire.py`, `channels.py`, `security.py`, `openapi.py`, or `build/codegen/_metadata.py`.
- [ ] All tests in `test_app.py`, `test_framework_subdomains.py`, `src/py/tests/unit/codegen/`, and `test_codegen_suite.py` pass with zero Ruff warnings.
