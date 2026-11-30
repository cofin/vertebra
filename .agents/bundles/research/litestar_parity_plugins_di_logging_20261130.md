---
type: Research
title: "Litestar Parity: Plugin Architecture, CLI Extensions, DI v3 Overhaul, and Runtime Logging"
description: "Audit of Vertebra's plugin hooks, CLI extension discovery, dependency injection container, and vtb run exception logging against Litestar 3.0 and peer web frameworks."
status: stable
tags:
  - research
  - plugins
  - cli
  - di
  - logging
  - litestar-parity
sources:
  - id: vtb-app
    resource: src/py/vertebra/framework/_app.py::App
    title: "Native App container, route registration, and plugin duck-typing"
  - id: vtb-router
    resource: src/py/vertebra/framework/_router.py::Controller
    title: "Route, Router, and Controller hierarchical DI and decorators"
  - id: vtb-di
    resource: src/py/vertebra/framework/di.py::Container
    title: "Vertebra DI graph, scopes, Provide, Inject, and RequestScope"
  - id: vtb-dispatch
    resource: src/py/vertebra/server/_dispatch.py::compile_handler_spec
    title: "Handler compilation, guard evaluation, and error response dispatch"
  - id: vtb-worker
    resource: src/py/vertebra/server/worker.py::Worker
    title: "Worker loop native fast-path batch dispatch and error handling"
  - id: vtb-cli-init
    resource: src/py/vertebra/cli/__init__.py::_build_cli
    title: "Root vtb Click group construction and entry-point loading"
  - id: vtb-cli-plugins
    resource: src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup
    title: "CLIPluginProtocol, VertebraEnv discovery, and entry-point commands"
  - id: vtb-cli-run
    resource: src/py/vertebra/cli/run.py::run
    title: "vtb run entrypoint, flags, banner, and supervisor invocation"
  - id: vtb-cli-launch
    resource: src/py/vertebra/cli/_launch.py::ServerLaunchEnv
    title: "Environment variable propagation from CLI to Rust server and workers"
  - id: vtb-cli-logging
    resource: src/py/vertebra/cli/_logging.py::configure_logging
    title: "CLI logging formatters (Rich, StructuredFormatter, JsonFormatter)"
  - id: vtb-sup-worker
    resource: src/py/vertebra/supervisor/_worker.py::main
    title: "SHM and inprocess Python worker subprocess entrypoint"
  - id: vtb-telemetry-logger
    resource: src/py/vertebra/telemetry/logger.py::LoggingConfig
    title: "Non-blocking Rust-backed LogSink and LogHandler"
  - id: vtb-agent-plugin
    resource: src/py/vertebra/agent/plugin.py::AgentPlugin
    title: "First-party dual native/Litestar AgentPlugin"
  - id: vtb-broker-plugin
    resource: src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin
    title: "Database broker plugin mutating app state and dependencies"
  - id: vtb-http-main
    resource: src/rs/vertebra-http/src/main.rs::main
    title: "Rust vertebra-server entrypoint, tracing init, and embedded workers"
  - id: vtb-http-config
    resource: src/rs/vertebra-http/src/config.rs::ServerConfig
    title: "Rust server config and VERTEBRA_ACCESS_LOG parsing"
  - id: vtb-http-access-log
    resource: src/rs/vertebra-http/src/access_log.rs::AccessLogger
    title: "Pre-compiled zero-GIL HTTP access logger writing to stdout"
  - id: vtb-py-asgi
    resource: src/rs/vertebra-py/src/asgi.rs::log_app_exception
    title: "PyO3 ASGI, RSGI, WSGI, and native unhandled exception logging"
  - id: vtb-cli-doc
    resource: .agents/bundles/knowledge/domains/framework/cli.md
    title: "Existing OKF CLI chapter documenting entry-point group name"
  - id: litestar-di-pr
    resource: https://github.com/litestar-org/litestar/pull/5227
    title: "Litestar 3.0 PR #5227: New dependency injection (di-2)"
  - id: litestar-exc-pr
    resource: https://github.com/litestar-org/litestar/pull/4610
    title: "Litestar 3.0 PR #4610: Normalise exception handling"
  - id: litestar-log-pr
    resource: https://github.com/litestar-org/litestar/pull/4615
    title: "Litestar 3.0 PR #4615: Radically new logging experience"
  - id: litestar-plugins
    resource: https://github.com/litestar-org/litestar/blob/main/litestar/plugins/base.py
    title: "Litestar 3.0 plugin protocols and PluginRegistry"
  - id: litestar-cli
    resource: https://github.com/litestar-org/litestar/blob/main/litestar/cli/_utils.py
    title: "Litestar 3.0 LitestarExtensionGroup, LitestarGroup, and LitestarEnv"
---

# Litestar Parity: Plugin Architecture, CLI Extensions, DI v3 Overhaul, and Runtime Logging

<!-- truth: start -->
- Vertebra's `vtb` CLI already implements `CLIPluginProtocol`, `CLIPlugin`, `VertebraGroup`, `VertebraExtensionGroup`, and `entry_points(group="vertebra.cli")`, but `App` lacks Litestar's `AppConfig`, `PluginRegistry`, and the remaining five plugin protocols (`InitPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`).[^vtb-cli-plugins][^vtb-app][^litestar-plugins]
- `App.register` passes `self` to `on_app_init` inside `contextlib.suppress(TypeError, AttributeError)`, silently hiding failures, while `App.dependencies` returns a copy so `BrokerPlugin.on_app_init` mutates a discarded dict instead of registering dependencies.[^vtb-app][^vtb-broker-plugin]
- Litestar 3.0 PR `#5227` (`di-2`, merged) replaces implicit name DI and `KwargsModel`/`SignatureModel` with `Provider`, `@provide`, explicit `NamedDependency[T]` / `TypeDependency[T]`, hierarchical `app`/`request`/`handler` scopes, `DIRegistry`, `DIContext`, `PreparedDIContext`, and one-shot `msgspec.Struct` request parameter validation; overhauling Vertebra's `vertebra.framework.di` now is feasible because only 15 source modules and 6 unit test files import it.[^litestar-di-pr][^vtb-di]
- Vertebra's current DI leaks per-route child container singleton generator stacks on `App.shutdown()`, falls back to `_singleton_*_stack` for out-of-scope generators, ignores `Provide.sync_to_thread` and compiled topological `_order`, and builds kwargs dicts on every request.[^vtb-app][^vtb-di][^vtb-dispatch]
- Under `vtb run`, Rust `vertebra-server` (`EnvFilter::from_default_env()`) and Python worker subprocesses ignore `VERTEBRA_LOG_LEVEL`. `StructuredFormatter`, `telemetry.LogHandler`, and `vertebra-py` `log_app_exception` omit tracebacks, five native catch blocks log nothing, and `AccessLogger` defaults to off.[^vtb-cli-launch][^vtb-cli-logging][^vtb-sup-worker][^vtb-telemetry-logger][^vtb-http-main][^vtb-http-config][^vtb-py-asgi][^vtb-dispatch][^vtb-worker]
- Litestar 3.0 PR `#4610` and PR `#4615` removed `litestar.logging` from core and bubble unhandled non-`HTTPException` 500 errors to the ASGI server. Full server-side tracebacks in `vtb run` are therefore required for both native Vertebra and Litestar 3.0 apps.[^litestar-exc-pr][^litestar-log-pr]
<!-- truth: end -->

## Question & Scope

This research evaluates what is required to achieve close architectural parity with Litestar 3.0 across three areas in Vertebra:

1. **Plugin System & CLI Extensions**: What is needed for a Litestar-style plugin and CLI extension architecture so users can register lifecycle, DI, serialization, route, OpenAPI, and CLI hooks. Also covers how Vertebra's own capabilities compose as plugins.
2. **Litestar 3.0 DI Overhaul**: How Litestar 3.0's merged DI rewrite (`litestar-org/litestar#5227`) works and whether Vertebra can overhaul `vertebra.framework.di` now without regressing native hot-path throughput.
3. **Logging & Exception Diagnostics**: How logging works across `vtb run`, Python workers, and Rust `vertebra-server`. Compares Litestar 3.0, Starlette/FastAPI/Uvicorn, Granian, and Django exception logging to define concrete `vtb run` improvements.

## 1. Plugin System & CLI Extensions (Litestar Parity)

### Litestar 3.0 Plugin Architecture

Litestar defines six plugin base classes/protocols in `litestar/plugins/base.py` composed through a mutable `AppConfig` pre-freeze phase and indexed by `PluginRegistry` on `app.plugins`:[^litestar-plugins]

| Protocol / Base Class | Hook Methods | Purpose |
| --- | --- | --- |
| `InitPlugin` (`InitPluginProtocol`) | `on_app_init(app_config: AppConfig) -> AppConfig` | Mutates `AppConfig` before freeze: adds routes, dependencies, middleware, guards, exception handlers, stores, lifespan hooks, state, type encoders/decoders, or child plugins. |
| `CLIPlugin` (`CLIPluginProtocol`) | `on_cli_init(cli: click.Group) -> None`, `server_lifespan(app) -> Iterator[None]` | Adds or overrides Click commands/groups on the root CLI and wraps supervised server startup/shutdown. |
| `ReceiveRoutePlugin` | `receive_route(route: BaseRoute) -> None` | Observes every route as it is registered on the application (useful for codegen, MCP tool discovery, telemetry, or metrics). |
| `SerializationPlugin` | `supports_type(field_definition) -> bool`, `create_dto_for_type(field_definition) -> type[AbstractDTO]` | Extends request/response serialization for custom types (for example ORM models). |
| `DIPlugin` | `has_typed_init(type_) -> bool`, `get_typed_init(type_) -> tuple[Signature, dict[str, Any]]` | Teaches DI how to inspect constructor signatures of non-standard models (`msgspec.Struct`, Pydantic `BaseModel`, `attrs`, custom dataclasses). |
| `OpenAPISchemaPlugin` | `is_plugin_supported_field(field_definition) -> bool`, `to_openapi_schema(field_definition, schema_creator)` | Emits OpenAPI schemas for custom types. |

During `Litestar.__init__`:
1. Default plugins (`MsgspecDIPlugin`, optional `PydanticPlugin` / `AttrsSchemaPlugin`, `FileSystemRegistry`, `OpenAPIPlugin`, and built-in schema plugins) are assembled onto `AppConfig.plugins`.
2. Every `on_app_init` callback and every `InitPlugin.on_app_init(config)` runs in registration order, returning the updated `AppConfig`.
3. `self.plugins = PluginRegistry(config.plugins)` buckets plugins into `.init`, `.cli`, `.receive_route`, `.serialization`, `.di`, and `.openapi`, supporting `app.plugins.get(MyPlugin)` by class or string name.
4. `LitestarExtensionGroup` loads third-party Click commands from `importlib.metadata.entry_points(group="litestar.commands")` and invokes `plugin.on_cli_init(self)` for every plugin in `env.app.plugins.cli`, using `LitestarGroup` (`group_class = LitestarGroup`) so nested sub-groups inherit automatic `app`, `env`, and `ctx` injection.[^litestar-cli]

### Current State and Gaps in Vertebra

Vertebra already has a solid CLI extension foundation in `src/py/vertebra/cli/plugin_registry.py`, but native `App` has no plugin lifecycle or `AppConfig`:[^vtb-cli-plugins][^vtb-app]

- **Implemented in CLI**: `CLIPluginProtocol`, `CLIPlugin` (with `on_cli_init` and `server_lifespan`), `VertebraEnv`, `VertebraGroup` (injecting `app`, `env`, `ctx`), `VertebraExtensionGroup`, `discover_entry_point_commands`, and `enter_app_server_lifespan`.
- **CLI defects found**:
  - `VertebraGroup.group_class = type` (`plugin_registry.py:166`) instead of `VertebraGroup`, so `@cli.group()` sub-groups created by plugins do not automatically inherit `VertebraGroup`'s `app`/`env` injection unless wrapped via `add_command`.
  - `_build_cli` (`cli/__init__.py:89`) and `VertebraExtensionGroup._prepare` (`cli/plugin_registry.py:239`) both call `discover_entry_point_commands(self)`, scanning entry points twice and swallowing all plugin load errors inside `contextlib.suppress(Exception)` without debug/warning diagnostics.
  - Documentation mismatch: `.agents/bundles/knowledge/domains/framework/cli.md:81` documents the entry-point group as `vertebra.cli_plugins`, whereas `plugin_registry.py:259` scans `vertebra.cli` (and Litestar uses `litestar.commands`).
  - `VertebraExtensionGroup._prepare` swallows all app-loading failures silently (`plugin_registry.py:248`), which hides user syntax/import bugs when running a plugin-provided command that fails to appear.
  - Missing core Litestar-parity inspection commands on `vtb`: `vtb info`, `vtb routes`, and `vtb schema` (for OpenAPI/AsyncAPI export).
- **Missing in `vertebra.framework`**:
  - No `vertebra.framework.plugins` (or `vertebra.plugins`) module defining `InitPlugin`, `InitPluginProtocol`, `CLIPlugin`, `CLIPluginProtocol`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, `PluginProtocol`, and `PluginRegistry`.
  - No `AppConfig` mutable pre-freeze configuration struct (`route_handlers`, `dependencies`, `dependency_scopes`, `guards`, `middleware`, `exception_handlers`, `after_exception`, `before_request`, `after_request`, `after_response`, `on_startup`, `on_shutdown`, `lifespan`, `plugins`, `state`, `stores`, `openapi_config`, `type_encoders`, `type_decoders`, `debug`, `cross_origin_isolation`, `tags`).
  - `App.plugins` returns a raw `tuple[Any, ...]` instead of a `PluginRegistry` with `.get(PluginType)`, `.cli`, `.init`, `.di`, `.receive_route`, `.serialization`, and `.openapi`.
  - `App.register` (`_app.py:379-386`) passes `self` (`App`) to `on_app_init` inside `with contextlib.suppress(TypeError, AttributeError):` instead of passing `AppConfig`, masking plugin errors and forcing first-party plugins (`AgentPlugin`, `CodegenPlugin`, `BrokerPlugin`) to branch between `App` and `AppConfig`.
  - `App.dependencies` (`_app.py:219-221`) returns a shallow copy (`dict(self._dependencies)`), causing `BrokerPlugin.on_app_init` (`extensions/broker/plugin.py:99-110`) to insert `db_broker` into a throwaway dict that never reaches the DI container.

### Composing Built-in Framework Subdomains as Plugins

Vertebra has 14 built-in framework subdomains plus `agent`, `build/codegen`, `extensions/broker`, and `db`, almost all wired imperatively today (`App.enable_docs()`, `App.register()` DB duck-typing, manual `AutowireLoader`). Restructuring built-in capabilities as first-party plugins makes the framework dogfood the exact same extension surface users get:

| Built-in Capability | Target Plugin Class | Protocols Implemented | What It Contributes via `AppConfig` / CLI |
| --- | --- | --- | --- |
| `msgspec` / Pydantic / `attrs` models | `MsgspecDIPlugin`, `PydanticPlugin`, `AttrsSchemaPlugin` (auto-attached when installed) | `DIPlugin`, `OpenAPISchemaPlugin`, `SerializationPlugin` | Struct/model constructor DI inspection, zero-copy codecs, OpenAPI component schemas. |
| OpenAPI & Docs Portal | `OpenAPIPlugin` (replaces imperative `App.enable_docs` as default when `openapi_config` is set) | `InitPlugin`, `ReceiveRoutePlugin`, `CLIPlugin` | Mounts `/openapi.json` and Scalar/Swagger/Redoc/Elements/RapiDoc routes; adds `vtb schema` command. |
| AsyncAPI | `AsyncAPIPlugin` | `InitPlugin`, `ReceiveRoutePlugin` | Collects WebSocket/SSE/channel routes and mounts AsyncAPI 3.0 spec/docs. |
| Autowire | `AutowirePlugin` | `InitPlugin` | Scans configured domain packages and appends discovered `Controller`/`Router`/providers to `app_config` before route compilation. |
| Queues & Cron | `QueuePlugin` | `InitPlugin`, `CLIPlugin` | Registers `QueueService` (`app`-scoped DI), lifespan startup/shutdown, and `vtb workers` commands. |
| Channels & Live State | `ChannelsPlugin`, `LiveStatePlugin` | `InitPlugin` | Registers `ChannelsBackend` / `LiveStateTicketMount`, mounts realtime endpoints, and populates offload config. |
| Stores & Cache | `StoreRegistry` (on `AppConfig.stores`) | Lifespan manager + `InitPlugin` | Central named store registry (`memory://`, `shm://`, `valkey://`, `redis://`, object store) auto-closed on shutdown. |
| Security & Auth | `SecurityPlugin` | `InitPlugin` | Attaches auth guards, CSRF/rate-limit offload metadata, `Principal`/`SecurityContext` providers, and OAuth/passkey routes. |
| Email | `EmailPlugin` | `InitPlugin` | Registers `EmailService` provider and shutdown cleanup. |
| Frontend / Inertia / HTMX / SSR / Codegen | `FrontendPlugin`, `InertiaPlugin`, `HTMXPlugin`, `CodegenPlugin` | `InitPlugin`, `ReceiveRoutePlugin`, `CLIPlugin` | Registers SSR pool lifespan, Vite/HMR dev middleware, route codegen hooks, and `vtb js` / `vtb build` commands. |
| Agent (MCP / A2A) | `AgentPlugin` | `InitPlugin`, `ReceiveRoutePlugin`, `CLIPlugin` | Discovers routes via `receive_route`, registers `MCPCore`/`AgentRuntime` DI providers, and `vtb ai` commands. |
| Database & SHM Broker | `DatabasePlugin`, `BrokerPlugin` | `InitPlugin`, `CLIPlugin` | Replaces `App.register` `provide_session`/`provide_connection` duck-typing with explicit `app`- and `request`-scoped providers, pool lifespan hooks, and migration/status CLI hooks. |

## 2. Dependency Injection Overhaul (Litestar 3.0 PR #5227 Parity)

### What Litestar 3.0 PR `#5227` (`di-2`, Merged) Changed

Direct inspection of `litestar-org/litestar#5227` and `litestar/di/` on `main` shows a clean, self-contained DI engine (~3,400 LOC across 10 modules) with these core design decisions:[^litestar-di-pr]

1. **First-class `Provider` and `@provide` decorator (`litestar/di/provider.py`)**:
   - `Provide` is deprecated in favor of `Provider(fn, key=..., kind="named"|"type", scope="app"|"request"|"handler", sync_to_thread=...)` and the `@provide(...)` decorator.
   - `dependencies` on `App`, `Router`, `Controller`, and route handlers accepts either a `Mapping[DependencyKey, Provider | Provide | Callable]` or a `Sequence[Provider]` (enabled by `@provide`).
   - `Provider.seed(key, scope=...)` declares runtime-supplied seeds (`App`, `Request`, `State`, validated request parameters) so framework values flow through the exact same graph as user dependencies.
2. **Explicit dependency markers and removal of reserved kwargs**:
   - Implicit name-based DI is removed. Parameters declare dependencies via `NamedDependency[T]` (`Annotated[T, Dependency(kind="named")]`), `TypeDependency[T]` (`Annotated[T, Dependency(kind="type")]`), or `Annotated[T, Dependency("custom_key")]`.
   - Reserved kwarg names (`request`, `data`, `body`, `state`, `socket`) are removed; framework values resolve solely by type annotation (`req: Request`, `state: State`) and body/param values resolve by marker (`payload: JSONBody[Item]`, `limit: FromQuery[int]`, `token: FromHeader[str]`, `sid: FromCookie[str]`).
3. **Three hierarchical lifetime scopes (`app`, `request`, `handler`)**:
   - `app`: lives across the application lifespan (replaces `use_cache=True`, now supporting generator cleanup on app shutdown).
   - `request`: lives across the full request including middleware and guards (`ScopeState.dependency_context` allows middleware to call `solve`, `solve_many`, or `inject`).
   - `handler`: lives for the matched route handler execution (default scope for providers).
   - Custom scope chains are configurable via `dependency_scopes` (for example omitting `"app"` when lifespan is unavailable).
4. **Frozen `DIRegistry` with startup validation (`litestar/di/registry.py`)**:
   - A `DIRegistry` freezes on first use and runs `graphlib` topological checks at startup. It catches cycles (`CircularDependencyError`), missing providers (`MissingProviderError`), captive dependencies (`CaptiveDependencyError`), variadic `*args`/`**kwargs` (`DIRegistrationError`), and cross-route graph divergence (`check_divergence`).
5. **`DIContext` and `PreparedDIContext` (`litestar/di/context.py`)**:
   - `PreparedDIContext(registry, scope, parent)` pre-validates scope chains and seed keys at startup so per-request `DIContext` creation does minimal work.
   - Each provider state lives in a lightweight `_ProviderSlot` with a lazily allocated `asyncio.Lock` for safe concurrent resolution within a scope.
   - Generator teardown runs in LIFO order, throws active exceptions into earlier entered generators, and raises on double yield. Sync generator setup and teardown both run in a worker thread sharing one `contextvars.Context`.
6. **Unified one-shot request parameter validation (`litestar/_request_parameters/`)**:
   - `KwargsModel` and `SignatureModel` are deleted. All `FromPath`/`FromQuery`/`FromHeader`/`FromCookie`/`JSONBody`/`MsgPackBody` declarations across handler, providers, and layers are merged at startup (rejecting conflicting types/constraints, case-insensitively normalizing headers) and compiled into a single `msgspec.Struct` validated once per request.
7. **`DIPlugin` integration (`ProvideConverter`)**:
   - `MsgspecDIPlugin` (built-in) and `PydanticDIPlugin` supply `has_typed_init` / `get_typed_init` so `msgspec.Struct` and Pydantic models work directly as DI providers without losing field defaults or `msgspec.NODEFAULT` semantics.

### Vertebra's Current DI vs Litestar 3.0: Defects and Feasibility

Vertebra's current `src/py/vertebra/framework/di.py` (818 LOC) already shares several instincts with Litestar 3.0 (`msgspec.Struct` descriptors, topological compilation, generator `ExitStack`/`AsyncExitStack`, `Inject[T]` and `NamedDependencyMarker` recognition), but has concrete bugs and parity gaps:[^vtb-di][^vtb-app][^vtb-dispatch]

| Dimension | Vertebra Today (`di.py` + `_dispatch.py`) | Litestar 3.0 (`litestar.di`) | Defect / Gap Impact |
| --- | --- | --- | --- |
| Scopes | `singleton`, `request`, `transient` | `app`, `request`, `handler` (plus configurable scope chain) | Missing `handler` vs `request` separation (guards/middleware vs handler); `transient` can remain as an opt-in non-cached mode (`use_cache=False` / `"transient"`). |
| Singleton lifetime & child containers | `App.add_route` calls `container.create_child()` (`_app.py:305`), shallow-copying `_singletons` and allocating a brand-new `_singleton_*_stack` per route that `App.shutdown()` never closes (`_app.py:666`). | Single root `app`-scoped `DIContext` shared across all child `request`/`handler` contexts; closed once on shutdown. | **Bug**: Lazy singletons instantiate once per route instead of once per app, and route-level singleton generators leak on shutdown. |
| Out-of-scope generator cleanup | `Container.resolve` / `resolve_sync` (`di.py:473,525,535`) fall back to `self._singleton_*_stack` when `exit_stack is None` (which happens during guard resolution in `_dispatch.py:1586,1612`). | Every scope owns its own cleanup stack; resolving a provider outside an active context of its scope raises `DIScopeError`. | **Bug**: Request-scoped generator resources resolved in guards stay open until process shutdown (memory/connection leak). |
| Captive dependency detection | Not checked (`singleton` can silently capture `request` data on first call). | Rejected at startup with `CaptiveDependencyError`. | **Bug**: Silent cross-request data leakage. |
| Provider declaration | `Provide(fn, scope=...)`, mapping-only `dependencies={...}`; `Provide.sync_to_thread` stored but never executed (`di.py:87`). | `Provider`, `@provide`, mapping or sequence `dependencies`, deprecated `Provide` bridge, enforced `sync_to_thread`. | Missing `@provide`, sequence declarations, and `sync_to_thread` execution. |
| Parameter marking | Implicit name + bare-type matching alongside `Inject[T]` / `NamedDependencyMarker`. | Explicit `NamedDependency[T]`, `TypeDependency[T]`, `Dependency(...)`, typed framework seeds, no reserved kwargs. | Implicit name matching collides with query parameters and breaks parity with Litestar 3.0 handlers. |
| Hot-path compilation | Ignores compiled `_order`; recursively allocates a `kwargs: dict` at every resolution hop (`di.py:572-635`). | `PreparedDIContext` + precomputed `fn_seed_parameters` + one-shot `msgspec.Struct` parameter validation. | Unnecessary per-request dict allocations on Vertebra's hot path. |
| `DIPlugin` support | Hardcoded `isinstance(fn, type) and issubclass(fn, msgspec.Struct)` branch (`di.py:700`). | Pluggable `DIPlugin` (`MsgspecDIPlugin`, `PydanticDIPlugin`, user plugins). | Third-party models cannot participate in typed constructor DI. |

**Feasibility verdict: Yes — overhaul now.**

The internal blast radius is small and contained: `git grep` shows `vertebra.framework.di` is imported by only **15 source modules** (`_app.py`, `_router.py`, `procedures.py`, `autowire.py`, `openapi.py`, `queues/{base,_asgi}.py`, `server/{_dispatch,lanes}.py`, `build/codegen/_metadata.py`, `extensions/{django,flask,litestar}/...`) and **6 unit test files**. Overhauling DI now fixes real resource-leak bugs (`create_child` singleton leaks and guard generator leaks) before external adoption grows.

**Critical Vertebra-specific constraint to preserve during the overhaul**:
Litestar 3.0's `DIContext` is async-only (`await ctx.solve(...)`), whereas Vertebra supports zero-overhead **inline synchronous native handlers** (`compile_handler_spec` in `_dispatch.py:393-489`) and **free-threaded Python 3.14t/3.15t** worker threads. Therefore, Vertebra's `DIContext` / `PreparedDIContext` must provide **both** `solve_sync(...)` (with a fast path that skips `asyncio.Lock` and `AsyncExitStack` when a route's dependency subgraph is pure sync and generator-free) and `async solve(...)` (using thread-safe/event-loop-safe per-scope locking for `app`-scoped providers under free-threaded Python). This gives 100% API parity with Litestar 3.0 (`Provider`, `@provide`, `NamedDependency`, `TypeDependency`, `Dependency`, `DIRegistry`, `DIContext`, `PreparedDIContext`, `app`/`request`/`handler` scopes, `check_divergence`, `DIPlugin`) while preserving Vertebra's sub-microsecond native dispatch benchmark advantage.

## 3. Logging Architecture, Exception Logging & `vtb run` Output

### Root-Cause Audit of Vertebra's Current Logging

Tracing a request and server lifecycle end-to-end across `vtb run` revealed **seven concrete defects** across Python and Rust:

| Defect | Exact Code Location | Observed Impact Under `vtb run` |
| --- | --- | --- |
| 1. `VERTEBRA_LOG_LEVEL` ignored by Rust `vertebra-server` | `cli/_launch.py:138` sets `VERTEBRA_LOG_LEVEL`; `rs/vertebra-http/src/main.rs:880-882` calls `EnvFilter::from_default_env()` (reads `RUST_LOG` only). | `vtb run --log-level info` or `--log-level debug` produces zero Rust startup, route, worker, or shutdown logs because `EnvFilter` defaults to `ERROR`. |
| 2. Python worker processes never configure logging | `cli/run.py:150` calls `configure_logging` only in the parent CLI process; `supervisor/_worker.py:79-112` (SHM worker) and `rs/vertebra-http/src/main.rs:296-436` (embedded worker) never call `configure_logging`. | Worker `logger.info("starting, ...")` is dropped by Python's default `WARNING` level; errors emit raw unformatted `lastResort` text to `stderr`. |
| 3. `StructuredFormatter` drops tracebacks | `cli/_logging.py:27-31` returns `f"{ts} | {level} | {record.name} | {record.getMessage()}"` and ignores `record.exc_info` / `record.stack_info`. | Every `logger.exception(...)` call in prod/plain mode prints only the one-line message with zero stack trace. |
| 4. `telemetry.LogHandler` drops tracebacks | `telemetry/logger.py:236-259` encodes `{timestamp, level, logger, message, trace_id?, span_id?}` and ignores `record.exc_info`. | Non-blocking Rust-backed JSON logs lose all exception stack traces. |
| 5. PyO3 `log_app_exception` drops tracebacks | `rs/vertebra-py/src/asgi.rs:2304-2318` calls `logger.error("Unhandled exception in %s application: %s", protocol_label, err.value(py))` without passing `exc_info=(type, value, tb)`. | Every unhandled exception in ASGI (including Litestar 3.0 / Starlette / FastAPI), RSGI, WSGI, and `drive_native_batch` loses its entire traceback, method, path, and request ID. |
| 6. Five native hot-path catch blocks log nothing | `server/_dispatch.py:777-779, 1114-1116, 1131-1133, 1155-1157, 1171-1174, 1187-1190` and `server/worker.py:984-987, 1035-1037` catch `Exception` and return `build_error_response(...)` without logging. | Unhandled 500 crashes in live `async_mode=True` native handlers return `500 internal server error` with complete silence in server logs. |
| 7. Access logs disabled by default & stream mismatch | `rs/vertebra-http/src/config.rs:338` defaults `access_log: None`; `rs/vertebra-http/src/access_log.rs:61` writes to `stdout`; `cli/run.py` exposes no `--access-log` or `--log-format` options and ignores `[tool.vertebra.logging]`. | `vtb run` emits no HTTP request access logs unless `VERTEBRA_ACCESS_LOG` is manually exported, and enabling it writes to `stdout` while CLI/TUI/Rust tracing write to `stderr`. |

Additionally, Vertebra's native framework lacks structured HTTP exception types and hooks: `build_error_response` (`_dispatch.py:540-571`) hardcodes only `PermissionDeniedError -> 403` and every other exception `-> 500`, with no `HTTPException`, no `exception_handlers` map (by status code or exception MRO), no `after_exception` hooks, and no `debug=True` traceback error response.

### How Peer Frameworks Log Framework Errors & Exceptions

| Framework / Server | 4xx / Expected `HTTPException` | Unhandled 5xx Exceptions | Server / Access / Startup Output |
| --- | --- | --- | --- |
| **Litestar 3.0** (`#4610`, `#4615`)[^litestar-exc-pr][^litestar-log-pr] | Caught by `ExceptionHandlerMiddleware`; converted via `exception_handlers` or `create_exception_response`; **not** logged as a traceback (unless custom `after_exception` hook logs it). | When `debug=True`, returns rich HTML/JSON debug response; when `debug=False` and no 500 handler is registered, **bubbles up to the ASGI server** so the server logs the full traceback once (eliminating duplicate logging). Removed `litestar.logging` from core; `LoggingMiddleware` takes any stdlib/structlog logger handle. | Delegates server/access logs to Uvicorn/Granian/Vertebra; `litestar run` prints app path, host/port, reload, and worker summary. |
| **Starlette / FastAPI + Uvicorn** | `ExceptionMiddleware` turns `HTTPException` / `RequestValidationError` into JSON responses with zero traceback spam. | `ServerErrorMiddleware` sends a 500 (or HTML traceback when `debug=True`) and **always re-raises** so Uvicorn's protocol handler logs `ERROR: Exception in ASGI application` with `exc_info=exc` on `uvicorn.error`. | `uvicorn.error` prints clean `INFO: Started server process [pid]`, `Waiting for application startup`, `Uvicorn running on http://...`; `uvicorn.access` logs `127.0.0.1:PORT - "GET /path HTTP/1.1" 200 OK` with colorized status on TTY. |
| **Granian (Rust + Python)** | Handled inside the hosted Python framework (ASGI/RSGI/WSGI). | Rust boundary catches unhandled Python exceptions and logs full formatted tracebacks through Python's `_granian` stdlib logger (`exc_info` preserved), ensuring user `logging` / `structlog` / JSON configs format server errors uniformly. | Clean startup summary (`Starting granian`, `Listening at`, `Spawning worker-N with pid: ...`); `--log-level`, `--log-dictconfig`, `--access-log`, `--access-log-fmt` propagated to every worker. |
| **Django** | `Http404`, `PermissionDenied`, `SuspiciousOperation` logged at `WARNING` on `django.request` **without** stack trace. | `handle_uncaught_exception` logs `ERROR` on `django.request` with `exc_info=sys.exc_info()` and `extra={"status_code": 500, "request": request}`. | Unified `LOGGING` dictConfig; clean status-coded dev request lines. |

### Concrete Improvements for `vtb run` and Vertebra Exception Logging

1. **Adopt the Litestar 3.0 + Granian separation of concerns**:
   - **Framework layer (`vertebra.framework`)**: Add `HTTPException` (and standard subclasses like `NotFoundException`, `BadRequestException`, `ValidationException`, `NotAuthorizedException`, `PermissionDeniedException`), hierarchical `exception_handlers` (matched by status code then MRO, identical to Litestar's `get_exception_handler`), `after_exception` hooks (run once per exception for Sentry/telemetry/audit), and a `debug=True` structured debug response (`create_debug_response`).
   - **4xx vs 5xx discipline**: Never log stack traces for handled `HTTPException` (4xx) responses; log unhandled 5xx exceptions (or `5xx` `HTTPException`s when configured) **once** at the worker/server boundary with request context (`method`, `path`, `request_id`, `status=500`, `trace_id`) and full `exc_info`.
   - **Never silence hot-path crashes**: Route all five silent catch blocks in `_dispatch.py` and `worker.py` through one centralized exception-handling path that logs unhandled 5xx exceptions with `exc_info` (when not handled by a user `exception_handlers` entry).
2. **Fix PyO3 `log_app_exception` (`src/rs/vertebra-py/src/asgi.rs:2304`)**:
   - Pass `exc_info=(err.get_type(py), err.value(py), err.traceback(py))` via `call_method("error", args, Some(&kwargs))` and include the request `method`, `path`, and `request_id` when available. This immediately restores full tracebacks for Litestar 3.0, Starlette, FastAPI, Flask, Django, and native apps running on `vtb run`.
3. **Unify `vtb run` logging across Rust and Python workers**:
   - **CLI flags & `pyproject.toml`**: Add `--log-format auto|plain|json|rich` and `--access-log / --no-access-log` (plus `--access-log-format`) to `vtb run` and `vtb dev`, honoring `[tool.vertebra.logging]` via `LoggingConfig.from_pyproject`. Default `auto` format to human-readable styled text on TTY and structured plain/JSON when non-TTY (piped/containers).
   - **Propagate to Rust**: In `src/rs/vertebra-http/src/main.rs:880`, build `EnvFilter` from `RUST_LOG` when set, otherwise map `VERTEBRA_LOG_LEVEL` (default `info` for `vertebra_http`/`vertebra_core`, `warn` for `hyper`/`h2`/`quinn`/`rustls`). Honor `VERTEBRA_LOG_FORMAT=json` via `tracing_subscriber::fmt().json()` and keep compact human-readable `fmt()` on `stderr` for TTY runs.
   - **Propagate to Python workers**: Call `configure_logging(level=..., mode=..., log_format=...)` at the top of `supervisor/_worker.py::main` and inside embedded worker bootstrap in `rs/vertebra-http/src/main.rs:spawn_python_workers`. Preserve any user-configured root logger handlers instead of clobbering user `structlog` or stdlib setup.
   - **Fix traceback formatting in Python**: Append `self.formatException(record.exc_info)` and `record.stack_info` in `StructuredFormatter.format` (`cli/_logging.py:27`) and include `"exception"` in `telemetry.LogHandler.emit` (`telemetry/logger.py:236`).
4. **Upgrade `vtb run` startup & runtime UX**:
   - Show an informative, compact startup block (in both TTY and non-TTY modes, suppressed only by `--no-banner` or `--log-level warning|error`) summarizing: app path (`myapp:app`), listening URL (`http://127.0.0.1:8000` or `https://...`), topology (`embedded` vs `shm`), workers/threads, interface (`native`/`asgi`/`rsgi`/`wsgi`), event loop (`uvloop`/`asyncio`), route count, and active plugins.
   - Align `AccessLogger` output to `stderr` by default (with a configurable sink) so `vtb dev` TUI and container collectors capture access and error logs in one stream. Add a colorized TTY access format (`INFO  GET /items 200 1.4ms`) alongside `combined`, `common`, and `json`.
   - On startup failure (app import error, port already in use, worker exit code 78), surface the exact root cause and formatted Python traceback once without redundant supervisor wrapper noise.

## Verified Findings & Key Seams

| Claim | Evidence | Source |
| --- | --- | --- |
| Only `CLIPluginProtocol` exists; 5 other Litestar plugin protocols + `AppConfig` + `PluginRegistry` are missing | `App.__init__`/`register` duck-type `on_app_init(self)` inside `contextlib.suppress(TypeError, AttributeError)` | `src/py/vertebra/framework/_app.py::App.register:364-386`[^vtb-app] |
| `BrokerPlugin.on_app_init` mutates a discarded copy of `App.dependencies` | `App.dependencies` returns `dict(self._dependencies)`; `BrokerPlugin` calls `dependencies.setdefault(...)` on that copy | `src/py/vertebra/framework/_app.py:219-221`[^vtb-app], `src/py/vertebra/extensions/broker/plugin.py:99-110`[^vtb-broker-plugin] |
| CLI entry-point group name conflicts between code and OKF docs, and scans twice | Code scans `vertebra.cli` in both `_build_cli` and `VertebraExtensionGroup._prepare`; docs cite `vertebra.cli_plugins` | `src/py/vertebra/cli/__init__.py:89`[^vtb-cli-init], `src/py/vertebra/cli/plugin_registry.py:239,259`[^vtb-cli-plugins], `.agents/bundles/knowledge/domains/framework/cli.md:81`[^vtb-cli-doc] |
| Litestar 3.0 PR `#5227` (`di-2`) is merged and establishes explicit `Provider` / `DIRegistry` / `DIContext` / `NamedDependency` / `TypeDependency` | Direct GitHub API inspection of PR `#5227` and `litestar/di/{provider,registry,context,_route_handler,_request,_builtin_providers}.py` | `litestar-org/litestar#5227`[^litestar-di-pr] |
| Vertebra DI leaks child singleton stacks and guard-resolved generator cleanups | `App.add_route` creates unclosed child containers (`create_child`); `resolve`/`resolve_sync` fall back to `_singleton_*_stack` when `exit_stack is None` | `src/py/vertebra/framework/_app.py:305,666`[^vtb-app], `src/py/vertebra/framework/di.py:410-535`[^vtb-di] |
| Rust `vertebra-server` ignores `VERTEBRA_LOG_LEVEL` and Python workers never init logging | `main.rs:881` uses `EnvFilter::from_default_env()`; `_worker.py:79-112` never calls `configure_logging` | `src/rs/vertebra-http/src/main.rs:880-882`[^vtb-http-main], `src/py/vertebra/supervisor/_worker.py:79-112`[^vtb-sup-worker] |
| Tracebacks are dropped in 3 formatters/bridges and 5 native hot-path catch blocks | `StructuredFormatter`, `LogHandler.emit`, and `log_app_exception` omit `exc_info`; `dispatch_batch` and `worker.py` catch blocks omit `log.exception` | `src/py/vertebra/cli/_logging.py:27-31`[^vtb-cli-logging], `src/py/vertebra/telemetry/logger.py:236-259`[^vtb-telemetry-logger], `src/rs/vertebra-py/src/asgi.rs:2304-2318`[^vtb-py-asgi], `src/py/vertebra/server/_dispatch.py:777,1114-1190`[^vtb-dispatch], `src/py/vertebra/server/worker.py:984,1035`[^vtb-worker] |
| Litestar 3.0 `#4610`/`#4615` bubbles unhandled 500s to the ASGI server and removes core `litestar.logging` | Direct GitHub API inspection of PRs `#4610` and `#4615` and `ExceptionHandlerMiddleware.get_default_http_exception_handler` | `litestar-org/litestar#4610`[^litestar-exc-pr], `litestar-org/litestar#4615`[^litestar-log-pr] |

## Proposed Implementation Plan Outline

The work splits cleanly into seven separate-file jobs suitable for `/bb:spec`:

1. **Core Plugin Protocols & `AppConfig`** (`src/py/vertebra/framework/_plugins.py`, `src/py/vertebra/framework/_config.py`): Define `InitPlugin` / `InitPluginProtocol`, `CLIPlugin` / `CLIPluginProtocol`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, `PluginProtocol`, `PluginRegistry`, and `AppConfig`.
2. **Wire `AppConfig`, `PluginRegistry`, and CLI Discovery** (`src/py/vertebra/framework/_app.py`, `src/py/vertebra/cli/plugin_registry.py`, `src/py/vertebra/cli/__init__.py`, `src/py/vertebra/cli/commands/`): Execute `on_app_init` pipeline before freezing `App`, invoke `receive_route` on route registration, fix `VertebraGroup.group_class = VertebraGroup`, deduplicate `discover_entry_point_commands`, log plugin load errors cleanly, align `vertebra.cli` docs, and add `vtb info` / `vtb routes` / `vtb schema` commands.
3. **Convert Built-in Framework Features to Plugins** (`src/py/vertebra/framework/openapi.py`, `autowire.py`, `queues/`, `channels.py`, `email/`, `security.py`, `agent/plugin.py`, `build/codegen/plugin.py`, `extensions/broker/plugin.py`): Implement `MsgspecDIPlugin`, `OpenAPIPlugin`, `AutowirePlugin`, `QueuePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `EmailPlugin`, and update `AgentPlugin`/`CodegenPlugin`/`BrokerPlugin` to target `AppConfig`.
4. **Litestar 3.0 DI Overhaul** (`src/py/vertebra/framework/di.py`, `src/py/vertebra/framework/_router.py`, `src/py/vertebra/framework/params.py`): Implement `Provider`, `@provide`, `Dependency`, `NamedDependency`, `TypeDependency`, `DIRegistry` (frozen validation: cycles, missing providers, captive dependencies, `check_divergence`), `DIContext` + `PreparedDIContext` (both sync fast-path and async, free-threaded safe), `app`/`request`/`handler` scopes, `DIPlugin` typed-init hooks, and unified `FromPath`/`FromQuery`/`FromHeader`/`FromCookie`/`JSONBody`/`MsgPackBody` parameter markers.
5. **Framework Exception Handling & Dispatch Hot Path** (`src/py/vertebra/framework/_exceptions.py`, `src/py/vertebra/server/_dispatch.py`, `src/py/vertebra/server/worker.py`): Add `HTTPException`, `exception_handlers` (status code + MRO), `after_exception` hooks, `debug=True` debug response, server-boundary 5xx logging across all previously silent catch blocks, precompiled guard bindings, and compiled DI invocation plans.
6. **Python CLI, Worker & Telemetry Logging** (`src/py/vertebra/cli/_logging.py`, `src/py/vertebra/cli/_launch.py`, `src/py/vertebra/cli/run.py`, `src/py/vertebra/cli/dev.py`, `src/py/vertebra/cli/banner/renderer.py`, `src/py/vertebra/supervisor/_worker.py`, `src/py/vertebra/telemetry/logger.py`): Fix `exc_info` in `StructuredFormatter` and `LogHandler`, add `--log-format` and `--access-log/--no-access-log` to `vtb run`, wire `[tool.vertebra.logging]`, bootstrap worker logging without clobbering user handlers, and enrich the `vtb run` startup summary.
7. **Rust Runtime & PyO3 Logging Fixes** (`src/rs/vertebra-http/src/main.rs`, `src/rs/vertebra-http/src/config.rs`, `src/rs/vertebra-http/src/access_log.rs`, `src/rs/vertebra-py/src/asgi.rs`): Map `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` in `tracing_subscriber` when `RUST_LOG` is unset, align `AccessLogger` stream and TTY formatting, initialize Python worker logging in embedded workers, and pass full Python `exc_info` tuples in `log_app_exception`.

## Open Decisions & Skipped Subtrees

### Settled Decisions for Spec Planning

1. **Application Class Name (`Vertebra`)**: Rename `App` to `Vertebra` (`from vertebra import Vertebra`) cleanly across 23 Python source files, 2 Rust files (`src/rs/vertebra-http/src/main.rs` lines 69 and 319), 49 test files, and 14 docs/README files with no legacy alias.
2. **Litestar Migration Ergonomics & Dynamic Plugin Expansion**: Match Litestar's `Vertebra(plugins=[...])` and `AppConfig` surface so migrating a Litestar app requires minimal import and constructor changes. Loop `on_app_init` dynamically until all child plugins appended to `app_config.plugins` by a root plugin have also been initialized.
3. **DI Strictness & Naming**: Adopt Litestar 3.0 DI naming (`Provider`, `@provide`, `NamedDependency[T]`, `TypeDependency[T]`, `Dependency(...)`, `DIRegistry`, `DIContext`, `PreparedDIContext`, `app`/`request`/`handler` scopes) and remove implicit name-based DI on native `Vertebra`, updating all 15 internal call sites and 6 test files in the same spec.
4. **CLI Entry-Point Group (`vertebra.cli`)**: Standardize on `vertebra.cli`, fix `VertebraGroup.group_class = VertebraGroup`, deduplicate entry-point scanning, and update `.agents/bundles/knowledge/domains/framework/cli.md`.
5. **Single-Source-of-Truth Exception Mapping & FastAPI-Style Error Output**: Provide `HTTPException` subclasses, hierarchical `exception_handlers`, and built-in RFC 9457 `ProblemDetailsPlugin` (`ProblemDetailsConfig(enable_for_all_http_exceptions=True, exception_to_problem_detail_map={...})`). Drive stack-trace logging directly from those mappings so users never duplicate `disable_stack_trace` lists. Mapped `< 500` client errors and `WebSocketException` emit no traceback, while mapped `>= 500` domain errors emit a concise one-line summary unless opted in. Unmapped 500 crashes emit one clean plain Python traceback without boxed Rich panels or worker/lifespan duplication.
6. **Default Access Logging in `vtb run`**: Enable `AccessLogger` by default on TTY with `--no-access-log` (`VERTEBRA_ACCESS_LOG=0`) opt-out, writing to `stderr` so error logs, Rust tracing, and access logs stay aligned.

### Skipped Subtrees

- `src/py/vertebra/db/`, `src/py/vertebra/storage/`, `src/py/vertebra/cache/`, `src/py/vertebra/extensions/{django,fastapi,starlette,flask}/`, `src/rs/{vertebra-db,vertebra-storage}/`, `src/ts/`, and `docs/` were outside the direct scout scope and should be checked when planning `DatabasePlugin` or updating user-facing documentation.

[^vtb-app]: `src/py/vertebra/framework/_app.py::App`
[^vtb-router]: `src/py/vertebra/framework/_router.py::Controller`
[^vtb-di]: `src/py/vertebra/framework/di.py::Container`
[^vtb-dispatch]: `src/py/vertebra/server/_dispatch.py::compile_handler_spec`
[^vtb-worker]: `src/py/vertebra/server/worker.py::Worker`
[^vtb-cli-init]: `src/py/vertebra/cli/__init__.py::_build_cli`
[^vtb-cli-plugins]: `src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup`
[^vtb-cli-run]: `src/py/vertebra/cli/run.py::run`
[^vtb-cli-launch]: `src/py/vertebra/cli/_launch.py::ServerLaunchEnv`
[^vtb-cli-logging]: `src/py/vertebra/cli/_logging.py::configure_logging`
[^vtb-sup-worker]: `src/py/vertebra/supervisor/_worker.py::main`
[^vtb-telemetry-logger]: `src/py/vertebra/telemetry/logger.py::LoggingConfig`
[^vtb-agent-plugin]: `src/py/vertebra/agent/plugin.py::AgentPlugin`
[^vtb-broker-plugin]: `src/py/vertebra/extensions/broker/plugin.py::BrokerPlugin`
[^vtb-http-main]: `src/rs/vertebra-http/src/main.rs::main`
[^vtb-http-config]: `src/rs/vertebra-http/src/config.rs::ServerConfig`
[^vtb-http-access-log]: `src/rs/vertebra-http/src/access_log.rs::AccessLogger`
[^vtb-py-asgi]: `src/rs/vertebra-py/src/asgi.rs::log_app_exception`
[^vtb-cli-doc]: `.agents/bundles/knowledge/domains/framework/cli.md`
[^litestar-di-pr]: `https://github.com/litestar-org/litestar/pull/5227` — Litestar 3.0 PR `#5227` (`di-2`, merged)
[^litestar-exc-pr]: `https://github.com/litestar-org/litestar/pull/4610` — Litestar 3.0 PR `#4610` (exception handling normalization)
[^litestar-log-pr]: `https://github.com/litestar-org/litestar/pull/4615` — Litestar 3.0 PR `#4615` (logging simplification)
[^litestar-plugins]: `https://github.com/litestar-org/litestar/blob/main/litestar/plugins/base.py` — Litestar 3.0 plugin protocols and `PluginRegistry`
[^litestar-cli]: `https://github.com/litestar-org/litestar/blob/main/litestar/cli/_utils.py` — Litestar 3.0 CLI extension group and env loader
