---
type: Chapter
flow_id: litestar-parity-plugins-di-logging
chapter_id: ch02-litestar3-di-and-params
title: "Litestar 3.0 DI v3 Overhaul and Unified Parameter Markers"
description: "Replace Vertebra's legacy DI container with Litestar 3.0 PR #5227 semantics, unified one-shot msgspec request parameter validation, leak-free app/request/handler scopes, and full internal and plugin migration."
status: stable
state: completed
planning_status: complete
planning_quality: standard
planning_degraded_reason: null
depends_on_chapters:
  - ch01-vertebra-app-plugins-and-cli
replan_trigger: null
plan_revision: 1
plan_commit: a62dae6
state_revision: 1
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: 396c1685
created_at: "2026-11-30T17:00:00Z"
updated_at: "2026-11-30T17:35:00Z"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/litestar-parity-plugins-di-logging/spec.md
    title: "Root Litestar 3.0 Parity Specification"
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
  - id: vtb-di
    resource: src/py/vertebra/framework/di.py::Container
    title: "Legacy Vertebra DI graph, scopes, Provide, Inject, and RequestScope"
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Application container route registration, DI child containers, and shutdown"
  - id: vtb-router
    resource: src/py/vertebra/framework/_router.py::Controller
    title: "Route, Router, and Controller hierarchical DI bindings"
  - id: vtb-dispatch
    resource: src/py/vertebra/server/_dispatch.py::compile_handler_spec
    title: "Native handler compilation, parameter extraction, and guard evaluation"
  - id: vtb-markers
    resource: src/py/vertebra/build/codegen/markers.py::LocationMarker
    title: "Existing parameter, body, and dependency markers for codegen"
  - id: litestar-di-pr
    resource: https://github.com/litestar-org/litestar/pull/5227
    title: "Litestar 3.0 PR #5227: New dependency injection (di-2)"
tags:
  - litestar-parity
  - di
  - params
  - validation
  - framework
---

# Litestar 3.0 DI v3 Overhaul and Unified Parameter Markers

<!-- truth: start -->
- `vertebra.framework.di` becomes a package exposing Litestar 3.0 PR `#5227` primitives: `Provider`, `@provide`, `ProviderPlan`, `Provider.seed`, `Provider.value`, `Dependency`, `NamedDependency[T]`, `TypeDependency[T]`, `DIRegistry`, `DIContext`, and typed DI exceptions (`DIError`, `DIRegistrationError`, `CircularDependencyError`, `MissingProviderError`, `CaptiveDependencyError`, `DIScopeError`, `DIDivergenceError`).[^litestar-di-pr][^vtb-di]
- `DIRegistry` freezes at startup using `graphlib.TopologicalSorter`, tracks provider request-parameter declarations, rejects cycles, missing providers, captive dependencies (including request params on `app` providers), and variadic params, queries `DIPlugin`, validates scope chains, and verifies shared-scope `check_divergence`.[^litestar-di-pr][^root-spec]
- `DIContext` supports `app`, `request`, and `handler` scopes (plus custom chains) with a zero-allocation `solve_sync_fast` path, validated request-param forwarding, free-threaded-safe `async solve`, `sync_to_thread` on a shared `contextvars.Context`, and LIFO exception-propagating generator teardown.[^research-dossier][^vtb-dispatch]
- `Vertebra` defines `State(dict[str, Any])`, owns one root `app`-scoped `DIContext` closed once in `Vertebra.shutdown()`, supports post-init `extend_dependencies`, checks `shared_scopes=("app",)` across sibling routes, eliminates singleton and guard generator leaks, and preserves the flattened async coroutine fast path.[^vtb-app][^vtb-router][^vtb-dispatch]
- `vertebra.framework.params` unifies `FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `FromBody`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`, and `SkipValidation` (re-exported by `vertebra.build.codegen.markers` with `NamedDependencyMarker` removed), compiles one startup `msgspec.Struct` keyed by `(location, wire_name)`, and subclasses `ParamValidationError(msgspec.ValidationError, VertebraError)` for `ch03` alignment.[^vtb-markers][^root-spec]
- All 24 internal and plugin modules (including `ch01` plugins), 4 codegen marker modules, and 2 benchmark apps migrate off legacy DI. Fourteen existing test files, 5 OKF chapters, and 6 user doc files update in tandem.[^research-dossier]
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Chapter Scope & Non-Goals

This chapter delivers `REQ-05`, `REQ-06`, and `REQ-07` from the root specification[^root-spec]:

- **In scope**:
  - Replace `src/py/vertebra/framework/di.py` with package `src/py/vertebra/framework/di/` (`_core.py`, `_registry.py`, `_context.py`, `__init__.py`) implementing Litestar 3.0 PR `#5227` semantics with `solve_sync_fast` and free-threaded-safe `async solve`.
  - Introduce `src/py/vertebra/framework/params.py` unifying parameter and body markers with one-shot `msgspec.Struct` validation keyed by `(location, wire_name)`, unify `src/py/vertebra/build/codegen/markers.py` exports (removing `NamedDependencyMarker` and stale `Provide`), and fix `UNSET` filtering in `_json_schema.py`.
  - Remove implicit name-based DI and reserved kwargs (`request`, `req`, `body`, `headers`, `query`, `path`, `method`) on native handlers and providers; resolve framework values via typed seeds (`Vertebra`, `Request`, `State`, `SecurityContext`, `Principal`, `TaskEnvelope`).
  - Fix child-container singleton generator stack leaks in `Vertebra.add_route` / `Vertebra.shutdown()` and out-of-scope generator fallbacks during guard evaluation in `src/py/vertebra/server/_dispatch.py`, while preserving the flattened coroutine fast path for DI-free, guard-free async handlers.
  - Migrate all 24 internal and built-in plugin modules (`_app.py`, `_router.py`, `procedures.py`, `autowire.py`, `channels.py`, `security.py`, `openapi.py`, `queues/base.py`, `queues/_asgi.py`, `queues/plugin.py`, `email/plugin.py`, `db/plugin.py`, `agent/plugin.py`, `extensions/broker/plugin.py`, `server/_dispatch.py`, `server/lanes.py`, `build/codegen/_metadata.py`, `extensions/django/*`, `extensions/flask/queues.py`, `extensions/litestar/queues/*`, `framework/__init__.py`, `vertebra/__init__.py`), 2 benchmark apps, 14 existing test files, 5 OKF chapters, and 6 user doc/reference/example files.
- **Non-goals (deferred to sibling chapters)**:
  - `App` to `Vertebra` rename, `AppConfig`, `DIPlugin`, `MsgspecDIPlugin`, and `PluginRegistry` definitions live in `ch01-vertebra-app-plugins-and-cli` (consumed here).
  - `HTTPException` / `ValidationException` / `ProblemDetailsPlugin`, precompiled guard bindings, and logging across silent hot-path catch blocks live in `ch03-exceptions-and-problem-details` (`ParamValidationError` subclasses `msgspec.ValidationError` with `status_code = 400` and structured `errors` for direct `ch03` normalization).
  - Unified `vtb run` logging and Rust runtime diagnostics live in `ch04-vtb-run-logging-and-runtime`.

### 1.2 Code Analysis & Seam Summary

| Area | Files Examined | Public Seam and Dependency Category |
| --- | --- | --- |
| Legacy DI engine | `src/py/vertebra/framework/di.py:1-818` | `Container`, `DependencyGraph`, `Provide`, `Inject`, `RequestScope`, `inspect_callable_bindings` (replaced by `di/` package)[^vtb-di] |
| Parameter markers | `src/py/vertebra/build/codegen/markers.py:1-151`, `_json_schema.py:170-265`, `__init__.py:40-145`, `procedures.py:25-82` | `LocationMarker`, `ParameterMarker`, `BodyMarker`, `FromPath`..`MsgPackBody`, `Parameter`, `Body` (unified in `framework/params.py`)[^vtb-markers] |
| App & Router | `src/py/vertebra/framework/_app.py:98-390,643-738`, `_router.py:49-294,421-498` | `Vertebra` root DI ownership, `State(dict)`, `extend_dependencies`, `_rpc_http_handler`, `Controller` / `Router` DI bindings[^vtb-app][^vtb-router] |
| Procedures & Subdomains | `procedures.py:40-296`, `autowire.py:69-140`, `channels.py:120-190`, `security.py:240-290`, `openapi.py:438-476` | `ProcedureRouter.call`, `AutowireLoader`, `AutowirePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `OpenAPISpecBuilder` |
| Native dispatch & benchmarks | `src/py/vertebra/server/_dispatch.py:130-538,1318-1668`, `tools/benchmarks/apps/{vertebra_app,data_native}.py` | `compile_handler_spec`, `HandlerSpec`, flattened async fast path, parameter extraction, request-scoped guards[^vtb-dispatch] |
| Queues, Extensions & Built-in Plugins | `queues/{base,_asgi,plugin}.py`, `email/plugin.py`, `db/plugin.py`, `agent/plugin.py`, `extensions/{broker,django,flask,litestar}/*`, `server/lanes.py` | `QueueService`, `WorkerRunner`, built-in `InitPlugin` providers, and framework queue bridges |
| Top-level exports | `src/py/vertebra/__init__.py:18-156`, `src/py/vertebra/framework/__init__.py:9-150` | PEP 810 `__lazy_modules__` and PEP 562 `__getattr__` lazy exports |

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements

- **CH02-R1 (`REQ-05` Core Types, Markers & `Provider`)**: Implement `DIError`, `DIRegistrationError`, `CircularDependencyError`, `MissingProviderError`, `CaptiveDependencyError`, `DIScopeError`, `DIDivergenceError`, `Dependency`, `NamedDependency[T]`, `TypeDependency[T]`, `DependencyBinding`, `Provider`, `@provide`, `Provider.seed`, `Provider.value`, and `DIPlugin`-aware `inspect_callable_bindings`.
- **CH02-R2 (`REQ-05` Frozen `DIRegistry` & Validation)**: Implement `DIRegistry` with mapping/sequence declarations, layer merging, `DIPlugin` inspection, provider request-parameter tracking with captive checks, `graphlib` topological freeze, variadic rejection, missing provider detection, captive dependency detection, and shared-scope `check_divergence`.
- **CH02-R3 (`REQ-05` `DIContext` Runtime)**: Implement runtime `DIContext` supporting `app`/`request`/`handler` scopes, zero-allocation `DIContext.solve_sync_fast`, validated request-parameter lookup, `rebind_registry`, free-threaded-safe `async solve`, `sync_to_thread` on a shared `contextvars.Context`, `use_cache=False`, and LIFO exception-propagating generator teardown that rejects double yields.
- **CH02-R4 (`REQ-07` Unified Parameter & Body Markers)**: Implement `src/py/vertebra/framework/params.py` exporting unified markers, `ParamConflictError`, `ParamValidationError(msgspec.ValidationError, VertebraError)`, `extract_param_declaration`, and `compile_request_params(declarations)`. Merge declarations by `(location, wire_name)` into one startup `msgspec.Struct` decoded once per request, unify `build/codegen/markers.py` exports, and filter `UNSET` defaults in `_json_schema.py`.
- **CH02-R5 (`REQ-06` App, Router, Procedure & Dispatch Migration and Leak Fixes)**: Define `State(dict[str, Any])`, wire one root `app`-scoped `DIRegistry` and `DIContext` closed in `Vertebra.shutdown()`, add `Vertebra.extend_dependencies`, and check `shared_scopes=("app",)` across routes. Migrate `_rpc_http_handler`, `Route`, `Router`, `Controller`, `ProcedureRouter`, `_dispatch.py`, server tests, and benchmark apps, removing implicit name DI and reserved kwargs while preserving the flattened async fast path and request-scoped guards.
- **CH02-R6 (`REQ-06` Remaining Internal Modules, Built-in Plugins & Extension Migration)**: Migrate `autowire.py`, `channels.py`, `security.py`, `openapi.py`, `build/codegen/_metadata.py`, `queues/{base,_asgi,plugin}.py`, `email/plugin.py`, `db/plugin.py`, `agent/plugin.py`, `extensions/broker/plugin.py`, `server/lanes.py`, `extensions/django/*`, `extensions/flask/queues.py`, `extensions/litestar/queues/*`, and all paired test suites to DI v3.
- **CH02-R7 (Documentation, Reference, Examples & OKF Knowledge Sync)**: Update five OKF knowledge chapters (`routing-and-app.md`, `subdomains.md`, `hot-path-and-async-dispatch.md`, `codegen-and-inertia.md`, `pyo3-and-python-runtime.md`), three user guides (`framework-features.md`, `routing-and-handlers.md`, `testing.md`), API reference (`docs/reference/framework.md`), and two runnable examples (`embeddings_app.py`, `routing_and_dtos.py`).

### 2.2 Concrete Module & Signature Contracts

#### DI Package (`src/py/vertebra/framework/di/`)

```python
type DependencyKey = str | type[Any]
type DependencyKind = Literal["named", "type"]
type Scope = Literal["app", "request", "handler"]
DEFAULT_SCOPES: Final[tuple[str, ...]] = ("app", "request", "handler")

class Dependency(msgspec.Struct, frozen=True, gc=False, cache_hash=True):
    key: DependencyKey | None = None
    kind: DependencyKind | None = None
    skip_validation: bool = False

NamedDependency = Annotated[T, Dependency(kind="named")]
TypeDependency = Annotated[T, Dependency(kind="type")]

class Provider(msgspec.Struct, frozen=True, gc=False):
    dependency: Callable[..., Any] | None = None
    key: DependencyKey | None = None
    kind: DependencyKind | None = None
    scope: str = "handler"
    sync_to_thread: bool | None = None
    use_cache: bool = True
    is_seed: bool = False

    @classmethod
    def seed(cls, key: DependencyKey, *, scope: str = "request") -> Provider: ...
    @classmethod
    def value(cls, instance: Any, *, key: DependencyKey | None = None, scope: str = "app") -> Provider: ...

def provide(
    fn: Callable[..., Any] | None = None,
    *,
    key: DependencyKey | None = None,
    kind: DependencyKind | None = None,
    scope: str = "handler",
    sync_to_thread: bool | None = None,
    use_cache: bool = True,
) -> Provider | Callable[[Callable[..., Any]], Provider]: ...
```

- **Registry & Context**:
  - `DIRegistry(dependencies=None, *, scopes=DEFAULT_SCOPES, di_plugins=(), parent=None)` with `.register(...)`, `.register_seed(...)`, `.register_many(...)`, `.merge(...)`, `.freeze()`, `.get_plan(key) -> ProviderPlan`, `.validate_scope(...)`, `.is_pure_sync_no_gen(keys)`, `.resolve_callable_bindings(fn)`, `.collect_request_param_declarations(keys)`, and `.check_divergence(other, *, shared_scopes=None)`.
  - `DIContext` with `.solve_sync_fast(...)`, `.has_seed(key)`, `.rebind_registry(registry)`, `.solve_sync(key)`, `.solve_many_sync(keys)`, `async .solve(key)`, `async .solve_many(keys)`, `.close(exc=None)`, `async .aclose(exc=None)`, plus sync and async context manager protocols.
- **Framework Seeds & Precedence**:
  - `Vertebra` defines `class State(dict[str, Any]):` and registers default seeds (`Vertebra`, `State` at `"app"`; `Request`, `SecurityContext`, `Principal` at `"request"`) before merging `app_config.dependencies` so user providers always override built-in seeds.
  - `Vertebra.add_route` validates `check_divergence(..., shared_scopes=("app",))` so sibling routes share one `"app"` context while permitting distinct per-route `"request"` overrides.
  - `QueueService` seeds `TaskEnvelope` and `"task_id"` at `"request"` scope when executing background tasks.
- **Free-Threaded Concurrency Contract**:
  - Each cached provider cell inside `DIContext` holds a `threading.Lock` protecting state transitions and per-loop `asyncio.Lock` instances keyed by running event loop, preventing double instantiation of `"app"` singletons under Python `3.14t`/`3.15t`.
- **Unified Parameter Compiler (`src/py/vertebra/framework/params.py`)**:
  - `extract_param_declaration(name, raw_annotation, *, has_default=False, default=None, path_param_names=frozenset(), require_explicit_marker=False) -> ParamDeclaration | None`
  - `compile_request_params(declarations: Sequence[ParamDeclaration]) -> RequestParams` deduplicates declarations by `ParamKey = (location, wire_name)`, normalizes headers with `.lower()`, rejects conflicting types or constraints with `ParamConflictError`, and compiles one `msgspec.defstruct` decoded once per request via `extract_and_validate(request, path_map) -> dict[ParamKey, Any]`.
  - `ParamValidationError(msgspec.ValidationError, VertebraError)` carries `status_code = 400` and structured `errors` for direct `ch03` `ValidationException` / Problem Details handling.

## 3. Documentation & OKF Knowledge Plan

- `[0/11 files documented]`
  - OKF knowledge chapters (`t13`):
    - `.agents/bundles/knowledge/domains/framework/routing-and-app.md`
    - `.agents/bundles/knowledge/domains/framework/subdomains.md`
    - `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md`
    - `.agents/bundles/knowledge/architecture/frontend/codegen-and-inertia.md`
    - `.agents/bundles/knowledge/gotchas/pyo3-and-python-runtime.md`
  - User documentation, reference, and runnable examples (`t14`):
    - `docs/usage/framework-features.md`
    - `docs/usage/routing-and-handlers.md`
    - `docs/usage/testing.md`
    - `docs/reference/framework.md`
    - `docs/examples/embeddings_app.py`
    - `docs/examples/routing_and_dtos.py`

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Owning Chapter / Task | Verification Strategy | Canonical Test / Doc Check |
| --- | --- | --- | --- |
| `CH02-R1` (`REQ-05`) | `ch02-litestar3-di-and-params:t01` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_di_provider.py -q` |
| `CH02-R4` (`REQ-07`) | `ch02-litestar3-di-and-params:t02` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_params.py -q` |
| `CH02-R2` (`REQ-05`) | `ch02-litestar3-di-and-params:t03` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_di_registry.py -q` |
| `CH02-R3` (`REQ-05`) | `ch02-litestar3-di-and-params:t04` | `behavior_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_di_context.py -q` |
| `CH02-R5` (`REQ-06`) | `ch02-litestar3-di-and-params:t05`, `t06`, `t07` | `behavior_tdd`, `regression_tdd` | `uv run --no-sync pytest src/py/tests/unit/framework/test_router_di.py src/py/tests/unit/framework/test_vertebra_di.py src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_asgi.py -q` |
| `CH02-R6` (`REQ-06`) | `ch02-litestar3-di-and-params:t08`, `t09`, `t10`, `t11`, `t12` | `characterization` | `uv run --no-sync pytest src/py/tests/unit/framework/test_app.py src/py/tests/unit/framework/test_framework_subdomains.py src/py/tests/unit/codegen/ src/py/tests/unit/framework/test_queue_worker_and_scheduler.py src/py/tests/unit/extensions/test_django_plugin.py src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py src/py/tests/unit/framework/test_queue_plugin.py src/py/tests/unit/framework/test_email_providers.py src/py/tests/unit/db/test_database_plugin.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py -q` |
| `CH02-R7` | `ch02-litestar3-di-and-params:t13`, `t14` | `documentation_validation` | `make review-check && make docs && uv run --no-sync pytest src/py/tests/unit/docs/test_examples.py -k test_native_example_responses -q` |

## 5. Implementation Plan

- [x] [713518f] t01 — DI v3 core exceptions, markers, `Provider`, `@provide`, and `DIPlugin` inspection (tasks/t01-di-core-markers-and-provider.md)
- [x] [713518f] t02 — Unified parameter and body markers with one-shot `msgspec.Struct` compiler (tasks/t02-unified-params-and-body-compiler.md)
- [x] [713518f] t03 — Frozen `DIRegistry` graph compilation and startup validation (tasks/t03-di-registry-and-validation.md)
- [x] [713518f] t04 — `DIContext`, zero-allocation `solve_sync_fast`, free-threaded `async solve`, and LIFO teardown (tasks/t04-di-context-and-prepared-runtime.md)
- [x] [713518f] t05 — Migrate `Router`, `Controller`, `Route`, and `ProcedureRouter` to DI v3 (tasks/t05-migrate-router-controller-procedures.md)
- [x] [713518f] t06 — Wire root `app` `DIRegistry` and `DIContext` into `Vertebra` and top-level exports (tasks/t06-wire-vertebra-app-and-exports.md)
- [x] [713518f] t07 — Compile one-shot request params, `DIContext`, and request-scoped guards in `_dispatch.py` (tasks/t07-dispatch-params-and-di-v3.md)
- [x] [713518f] t08 — Migrate `autowire`, `channels`, `security`, `openapi`, and codegen metadata to DI v3 (tasks/t08-migrate-autowire-openapi-codegen.md)
- [x] [713518f] t09 — Migrate `QueueService`, ASGI queue helpers, and `WorkerRunner` lanes to DI v3 (tasks/t09-migrate-queues-and-lanes.md)
- [x] [713518f] t10 — Migrate Django and Flask queue extensions to DI v3 (tasks/t10-migrate-django-flask-extensions.md)
- [x] [713518f] t11 — Migrate Litestar queue backend DI bridge to DI v3 (tasks/t11-migrate-litestar-queue-backend.md)
- [x] [713518f] t12 — Migrate `ch01` built-in plugins (`QueuePlugin`, `EmailPlugin`, `DatabasePlugin`, `AgentPlugin`, `BrokerPlugin`) and paired tests to DI v3 (tasks/t12-migrate-builtin-plugins-to-di-v3.md)
- [x] [396c168] t13 — Update OKF knowledge chapters for DI v3 and unified parameter markers (tasks/t13-update-okf-knowledge-chapters.md)
- [x] [713518f] t14 — Update user documentation guides, API reference, and runnable examples for DI v3 (tasks/t14-update-user-docs-and-examples.md)
- **Chapter Recovery Checkpoint**: `make lint-py && uv run --no-sync pytest src/py/tests/unit/framework/ src/py/tests/unit/server/test_runner.py src/py/tests/unit/server/test_hotpath_dispatch_and_freethreaded.py src/py/tests/unit/server/test_e2e.py src/py/tests/unit/server/test_asgi.py src/py/tests/unit/extensions/test_django_plugin.py src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py src/py/tests/unit/extensions/test_broker_transport.py src/py/tests/unit/extensions/test_codegen_suite.py src/py/tests/unit/db/test_database_plugin.py src/py/tests/unit/agent/test_mcp_core_and_plugin.py src/py/tests/unit/codegen/ src/py/tests/unit/docs/test_examples.py -q`

## 6. Current State & Remaining Plan Snapshot

- Chapter state: `completed` (`planning_status: complete`, `plan_revision: 1`, `plan_commit: a62dae6`).
- Completed tasks: `14 / 14` (`713518f2`, `396c1685`).
- Current task: none.
- Last reviewed commit: none.

[^root-spec]: `.agents/bundles/specs/litestar-parity-plugins-di-logging/spec.md`
[^research-dossier]: `.agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md`
[^vtb-di]: `src/py/vertebra/framework/di.py::Container`
[^vtb-app]: `src/py/vertebra/framework/_app.py::App`
[^vtb-router]: `src/py/vertebra/framework/_router.py::Controller`
[^vtb-dispatch]: `src/py/vertebra/server/_dispatch.py::compile_handler_spec`
[^vtb-markers]: `src/py/vertebra/build/codegen/markers.py::LocationMarker`
[^litestar-di-pr]: `https://github.com/litestar-org/litestar/pull/5227`
