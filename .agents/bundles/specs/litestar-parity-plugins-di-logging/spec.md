---
type: Spec
flow_id: litestar-parity-plugins-di-logging
title: "Litestar 3.0 Parity: Vertebra App, Plugins, CLI, DI v3, Exceptions, and Runtime Logging"
description: "Rename App to Vertebra and align plugins, CLI extensions, dependency injection, exception handling, RFC 9457 Problem Details, and vtb run logging with Litestar 3.0."
status: stable
state: active
has_chapters: true
chapters:
  - ch01-vertebra-app-plugins-and-cli
  - ch02-litestar3-di-and-params
  - ch03-exceptions-and-problem-details
  - ch04-vtb-run-logging-and-runtime
current_chapter: ch03-exceptions-and-problem-details
current_task: ch03-exceptions-and-problem-details:t05
planning_quality: standard
planning_degraded_reason: null
plan_revision: 2
plan_commit: a62dae6
state_revision: 1
last_reviewed_commit: null
created_at: "2026-11-30T16:50:28Z"
tags:
  - litestar-parity
  - plugins
  - cli
  - di
  - exceptions
  - logging
sources:
  - id: research-dossier
    resource: .agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md
    title: "Litestar Parity Research Dossier"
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
  - id: vtb-cli-plugins
    resource: src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup
    title: "CLIPluginProtocol, VertebraEnv discovery, and entry-point commands"
  - id: vtb-cli-logging
    resource: src/py/vertebra/cli/_logging.py::configure_logging
    title: "CLI logging formatters (Rich, StructuredFormatter, JsonFormatter)"
  - id: vtb-telemetry-logger
    resource: src/py/vertebra/telemetry/logger.py::LoggingConfig
    title: "Non-blocking Rust-backed LogSink and LogHandler"
  - id: vtb-http-main
    resource: src/rs/vertebra-http/src/main.rs::main
    title: "Rust vertebra-server entrypoint, tracing init, and embedded workers"
  - id: vtb-http-access-log
    resource: src/rs/vertebra-http/src/access_log.rs::AccessLogger
    title: "Pre-compiled zero-GIL HTTP access logger"
  - id: vtb-py-asgi
    resource: src/rs/vertebra-py/src/asgi.rs::log_app_exception
    title: "PyO3 ASGI, RSGI, WSGI, and native unhandled exception logging"
  - id: litestar-di-pr
    resource: https://github.com/litestar-org/litestar/pull/5227
    title: "Litestar 3.0 PR #5227: New dependency injection (di-2)"
  - id: litestar-exc-pr
    resource: https://github.com/litestar-org/litestar/pull/4610
    title: "Litestar 3.0 PR #4610: Normalise exception handling"
  - id: litestar-log-pr
    resource: https://github.com/litestar-org/litestar/pull/4615
    title: "Litestar 3.0 PR #4615: Radically new logging experience"
---

# Litestar 3.0 Parity: Vertebra App, Plugins, CLI, DI v3, Exceptions, and Runtime Logging

<!-- truth: start -->
- Users migrating a Litestar 3.0 application to Vertebra can construct `from vertebra import Vertebra`, register Litestar-shaped plugins through mutable `AppConfig`, and rely on consistent DI, exception responses, and server tracebacks across `vtb run` and `vtb dev`.[^research-dossier]
- `App` is renamed to `Vertebra` with zero legacy `App` alias across Python, Rust (`src/rs/vertebra-http/src/main.rs`), tests, and documentation; `Vertebra.__init__` runs `on_app_init` dynamically until every child plugin appended to `app_config.plugins` is initialized, then freezes `app.plugins` as a `PluginRegistry`.[^vtb-app]
- All six Litestar plugin protocols (`InitPlugin`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`) exist in `vertebra.framework._plugins`, and built-in framework capabilities (`MsgspecDIPlugin`, `OpenAPIPlugin`, `AsyncAPIPlugin`, `AutowirePlugin`, `QueuePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `EmailPlugin`, `DatabasePlugin`, plus updated `AgentPlugin`, `CodegenPlugin`, `BrokerPlugin`) compose through those protocols.[^research-dossier]
- `vertebra.framework.di` adopts Litestar 3.0 PR `#5227` (`Provider`, `@provide`, `ProviderPlan`, `Dependency`, `NamedDependency[T]`, `TypeDependency[T]`, `DIRegistry`, `DIContext`, `app`/`request`/`handler` scopes, `Provider.seed`, `DIPlugin` typed-init hooks, LIFO exception-propagating generator teardown, and one-shot `msgspec.Struct` parameter validation) while retaining a zero-allocation `solve_sync_fast` path and free-threaded-safe `async solve`.[^litestar-di-pr][^vtb-di]
- Exception handling adds `HTTPException` subclasses, status-code-then-MRO `exception_handlers`, built-in RFC 9457 `ProblemDetailsPlugin`, `after_exception` and `before_send` hooks, and `debug=True` responses. Precompiled guard bindings, mapping-driven traceback suppression, and logging across all five silent native catch blocks complete the path.[^litestar-exc-pr][^vtb-dispatch][^vtb-worker]
- `vtb run` and `vtb dev` unify Python and Rust logging: `StructuredFormatter`, `telemetry.LogHandler`, and PyO3 `log_app_exception` emit plain Python tracebacks; workers configure logging without clobbering user handlers; Rust maps `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` when `RUST_LOG` is unset; and `AccessLogger` defaults to colorized `stderr` on TTY with `--no-access-log` opt-out.[^vtb-cli-logging][^vtb-telemetry-logger][^vtb-http-main][^vtb-http-access-log][^vtb-py-asgi]
<!-- truth: end -->

## 1. Specification, Context & Provenance

### Problem Statement & User Impact

Developers migrating from Litestar 3.0 to Vertebra encounter four structural mismatches that block drop-in adoption and obscure runtime failures:

1. **Application container, plugin lifecycle, and CLI gaps**: Vertebra exposes `App` without a mutable `AppConfig` pre-freeze phase, `PluginRegistry`, or five of Litestar's six plugin protocols (`InitPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`). `App.register` suppresses `TypeError` and `AttributeError` around `on_app_init(self)`, `App.dependencies` returns a copy that discards `BrokerPlugin` mutations, `VertebraGroup.group_class` defaults to `type`, entry-point discovery scans `vertebra.cli` twice, `.agents/bundles/knowledge/domains/framework/cli.md` documents the wrong entry-point group (`vertebra.cli_plugins`), and `vtb` lacks `vtb info`, `vtb routes`, and `vtb schema`.[^vtb-app][^vtb-cli-plugins][^research-dossier]
2. **Legacy DI semantics and resource leaks**: `vertebra.framework.di` relies on implicit parameter-name matching, reserved kwargs, and per-route `Container.create_child()` copies whose singleton generator stacks are never closed by `shutdown()`. Guard resolution falls back to singleton stacks for out-of-scope generators, captive dependencies go unchecked, `Provide.sync_to_thread` is ignored, and per-request kwargs dicts are allocated at every resolution hop.[^vtb-di][^vtb-dispatch][^litestar-di-pr]
3. **Missing HTTP exception model and silent hot-path crashes**: Native dispatch hardcodes only `PermissionDeniedError` (403) and generic 500 responses. It lacks `HTTPException` subclasses, hierarchical `exception_handlers`, RFC 9457 Problem Details, `after_exception` / `before_send` hooks, `debug=True` output, precompiled guard bindings, and error logging across five native catch blocks in `_dispatch.py` and `worker.py`.[^vtb-dispatch][^vtb-worker][^litestar-exc-pr]
4. **Disconnected `vtb run` logging across Python and Rust**: Rust `vertebra-server` ignores `VERTEBRA_LOG_LEVEL` when `RUST_LOG` is unset, and SHM and embedded Python workers never initialize logging. `StructuredFormatter`, `telemetry.LogHandler`, and PyO3 `log_app_exception` drop tracebacks. `AccessLogger` defaults to off on `stdout`, and startup failures emit duplicate lifespan tracebacks.[^vtb-cli-logging][^vtb-telemetry-logger][^vtb-http-main][^vtb-http-access-log][^vtb-py-asgi][^litestar-log-pr]

### Settled Scope & Architectural Decisions

All design trade-offs from the research dossier are resolved:

- **Application Class Name (`Vertebra`)**: Rename `App` to `Vertebra` (`from vertebra import Vertebra`) across Python, Rust (`src/rs/vertebra-http/src/main.rs`), tests, and docs with zero legacy `App` alias.
- **Dynamic Plugin Expansion**: Execute `on_app_init` in a loop until every child plugin appended onto `app_config.plugins` by a root plugin has been initialized in registration order.
- **Litestar 3.0 DI Parity with Native Fast Path**: Adopt Litestar 3.0 PR `#5227` naming and remove implicit name DI and reserved kwargs across routers, controllers, and handlers. Migrate all 24 internal and plugin modules, 4 codegen modules, 2 benchmark apps, and 14 test files while keeping a zero-allocation `solve_sync` fast path and free-threaded safety.[^vtb-router]
- **Single-Source-of-Truth Exception Logging**: Drive traceback suppression directly from `exception_handlers` and `ProblemDetailsConfig.exception_to_problem_detail_map` rather than duplicate `disable_stack_trace` lists. Unmapped 500 crashes emit one plain Python traceback (FastAPI/Uvicorn style, never boxed Rich panels).
- **Unified `stderr` Logging and TTY Access Logs**: Enable colorized `AccessLogger` on TTY by default (writing to `stderr`) with `--no-access-log` (`VERTEBRA_ACCESS_LOG=0`) opt-out.
- **CLI Entry-Point Group**: Standardize on `vertebra.cli`, deduplicate discovery, and fix `.agents/bundles/knowledge/domains/framework/cli.md`.

### Provenance

Primary analysis and verified line-level evidence reside in [`.agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md`](../../research/litestar_parity_plugins_di_logging_20261130.md)[^research-dossier].

## 2. Requirements, Concrete Contracts & Architecture

### Functional Requirements

- **REQ-01 (Clean `Vertebra` Rename)**: Replace `App` with `Vertebra` (`from vertebra import Vertebra`, `from vertebra.framework import Vertebra`) with zero legacy `App` alias across Python source, Rust (`src/rs/vertebra-http/src/main.rs`), unit/integration tests, examples, and documentation.
- **REQ-02 (`AppConfig`, Six Plugin Protocols, and `PluginRegistry`)**: Provide mutable `AppConfig` pre-freeze state, all six Litestar plugin protocols (`InitPlugin`/`InitPluginProtocol`, `CLIPlugin`/`CLIPluginProtocol`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, plus `PluginProtocol`), `PluginRegistry` (`app.plugins.get(cls_or_name)` and protocol buckets `.init`, `.cli`, `.receive_route`, `.serialization`, `.di`, `.openapi`), and dynamic `on_app_init` expansion for child plugins appended during initialization without swallowing plugin exceptions.
- **REQ-03 (Built-in Framework Capabilities as Plugins)**: Implement `MsgspecDIPlugin`, `OpenAPIPlugin`, `AsyncAPIPlugin`, `AutowirePlugin`, `QueuePlugin`, `ChannelsPlugin`, `SecurityPlugin`, `EmailPlugin`, and `DatabasePlugin`, and update `AgentPlugin`, `CodegenPlugin`, and `BrokerPlugin` to configure `AppConfig` directly (fixing `BrokerPlugin`'s discarded dependency dict mutation).
- **REQ-04 (CLI Group Inheritance, Discovery, Docs, and Inspection Commands)**: Set `VertebraGroup.group_class = VertebraGroup`, scan `vertebra.cli` entry points once with warning/debug diagnostics on plugin load errors, align `cli.md` to `vertebra.cli`, and add `vtb info`, `vtb routes`, and `vtb schema` commands.
- **REQ-05 (Litestar 3.0 DI Engine & Scopes)**: Implement `Provider`, `@provide`, `ProviderPlan`, `Dependency`, `NamedDependency[T]`, `TypeDependency[T]`, `Provider.seed`, and `DIRegistry` with startup validation for cycles, missing providers, captive dependencies, variadic parameters, and `check_divergence`. Add `DIContext` (`solve_sync_fast` and free-threaded `async solve`), `app`/`request`/`handler` scopes, `DIPlugin` hooks, and LIFO exception-propagating generator teardown honoring `sync_to_thread`.
- **REQ-06 (DI Cleanup & Internal Migration)**: Remove implicit name-based DI and reserved kwargs. Eliminate per-route child-container singleton generator leaks and out-of-scope singleton stack fallbacks, and migrate all 24 internal and plugin modules, 4 codegen modules, 2 benchmark apps, and 14 test files.
- **REQ-07 (Unified Parameter & Body Markers)**: Provide `FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `JSONBody`, `MsgPackBody`, `Parameter`, and `Body` compiled across handlers, providers, and layers into one-shot `msgspec.Struct` validation with case-insensitive header normalization and startup conflict rejection.
- **REQ-08 (`HTTPException`, `exception_handlers`, and `ProblemDetailsPlugin`)**: Implement the `HTTPException` hierarchy and `WebSocketException`, Litestar-compatible hierarchical `exception_handlers` (status code then MRO, sync or async), built-in RFC 9457 `ProblemDetailsPlugin` / `ProblemDetailsConfig` / `ProblemDetailsException`, `after_exception` and `before_send` hooks, and `debug=True` structured debug responses.
- **REQ-09 (Single-Source-of-Truth Exception Logging, Guards, and Hot-Path Catch Blocks)**: Suppress tracebacks for mapped `< 500` errors and `WebSocketException`, and emit a one-line summary for mapped `>= 500` domain errors unless opted in. Log one plain Python traceback with request context for unmapped 500 crashes, precompile guard bindings in `_dispatch.py`, and route all five silent catch blocks in `_dispatch.py` and `worker.py` through centralized exception handling.
- **REQ-10 (Python CLI, Worker, and Telemetry Logging)**: Format `exc_info` and `stack_info` as plain Python tracebacks in `StructuredFormatter` and `telemetry.LogHandler`, and wire `--log-format`, `--access-log`/`--no-access-log`, `--access-log-format`, and `[tool.vertebra.logging]` through `vtb run`/`vtb dev` and `ServerLaunchEnv`. Bootstrap worker Python logging without clobbering user root handlers, and emit a structured startup summary plus single-pass startup failure diagnostics.
- **REQ-11 (Rust Server & PyO3 Exception Logging)**: Map `VERTEBRA_LOG_LEVEL` and `VERTEBRA_LOG_FORMAT` in `src/rs/vertebra-http/src/main.rs` when `RUST_LOG` is unset, and align `AccessLogger` to `stderr` with TTY-default colorized output and `--no-access-log` opt-out. Initialize Python logging in embedded workers and pass full Python `exc_info` tuples with request context in `src/rs/vertebra-py/src/asgi.rs::log_app_exception`.

### Concrete Module & Architecture Contracts

#### Chapter 1: `Vertebra`, `AppConfig`, Plugins & CLI (`ch01-vertebra-app-plugins-and-cli`)

- **Core container & config**:
  - `src/py/vertebra/framework/_config.py`: `AppConfig` mutable configuration container (`route_handlers`, `dependencies`, `dependency_scopes`, `guards`, `exception_handlers`, `after_exception`, `before_send`, `on_startup`, `on_shutdown`, `plugins`, `state`, `stores`, `openapi_config`, `type_encoders`, `debug`, `cross_origin_isolation`, `tags`, `on_app_init`, `discovery_documents`, `on_app_ready`).
  - `src/py/vertebra/framework/_plugins.py`: `InitPluginProtocol`, `InitPlugin`, `CLIPluginProtocol`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`, `PluginProtocol`, `PluginRegistry`.
  - `src/py/vertebra/framework/_app.py` and `src/py/vertebra/__init__.py`: `Vertebra` class replacing `App` (zero `App` alias). Dynamic `on_app_init` loop tracks visited plugin object IDs (`seen: set[int]`) and keeps iterating over `app_config.plugins` until no unvisited `InitPlugin` remains, preventing duplicate initialization while supporting root plugins that append child plugins. After initialization, `Vertebra` freezes `self.plugins = PluginRegistry(app_config.plugins)`, publishes `discovery_documents`, dispatches `plugin.receive_route(route)` for every registered route, and invokes `on_app_ready` callbacks.
  - Rust symbol alignment: update `App` references in `src/rs/vertebra-http/src/main.rs` and `dev_proxy.rs` to `Vertebra`.
- **Built-in plugins**:
  - `MsgspecDIPlugin` (auto-attached default `DIPlugin` / `OpenAPISchemaPlugin` / `SerializationPlugin`), `OpenAPIPlugin` (`InitPlugin`, `ReceiveRoutePlugin`), `AsyncAPIPlugin` (`InitPlugin`, `ReceiveRoutePlugin`), `AutowirePlugin` (`InitPlugin`), `QueuePlugin` (`InitPlugin`), `ChannelsPlugin` (`InitPlugin`), `SecurityPlugin` (`InitPlugin`), `EmailPlugin` (`InitPlugin`), `DatabasePlugin` (`InitPlugin`).
  - Update `AgentPlugin` (`src/py/vertebra/agent/plugin.py`), `CodegenPlugin` (`src/py/vertebra/build/codegen/plugin.py`), and `BrokerPlugin` (`src/py/vertebra/extensions/broker/plugin.py`) to implement `on_app_init(self, app_config: AppConfig) -> AppConfig` directly against `AppConfig`.
- **CLI extensions & commands**:
  - `src/py/vertebra/cli/plugin_registry.py`: `VertebraGroup.group_class = VertebraGroup`; single-pass `discover_entry_point_commands` on `vertebra.cli` with structured warning/debug logging on failed plugin imports; surface app-load failures directly when invoking app-dependent commands.
  - `src/py/vertebra/cli/__init__.py` and new command module(s): register `vtb info`, `vtb routes`, and `vtb schema` (OpenAPI/AsyncAPI JSON/YAML export).

#### Chapter 2: Litestar 3.0 DI Overhaul & Parameter Validation (`ch02-litestar3-di-and-params`)

- **DI package/module surface (`src/py/vertebra/framework/di.py` or `src/py/vertebra/framework/di/` re-exported from `vertebra.framework.di`)**:
  - `Provider(fn, *, key=None, kind="named"|"type", scope="handler"|"request"|"app", sync_to_thread=None, use_cache=True)` and `@provide(...)` decorator; `Provider.seed(key, *, scope=...)`.
  - Markers: `Dependency(key=None, *, kind=..., skip_validation=False)`, `NamedDependency[T]`, `TypeDependency[T]`.
  - Exceptions: `DIError`, `DIRegistrationError`, `CircularDependencyError`, `MissingProviderError`, `CaptiveDependencyError`, `DIScopeError`, `DIDivergenceError`.
  - `DIRegistry`: merges layer dependencies (`Mapping[DependencyKey, Provider | Callable]` or `Sequence[Provider]`), queries registered `DIPlugin` instances (`has_typed_init` / `get_typed_init`) for constructor inspection, freezes with `graphlib` topological validation, rejects cycles, missing providers, captive dependencies, variadic `*args`/`**kwargs`, and verifies cross-route consistency via `check_divergence`.
  - `DIContext`: uses startup-validated scope indices from `DIRegistry` and exposes `DIContext.solve_sync_fast(...)` (zero-allocation direct path when subgraph is pure sync and generator-free) and `async solve(...)` (per-provider thread-safe/loop-safe synchronization safe under Python 3.14t/3.15t free-threading). LIFO generator teardown propagates active exceptions into earlier entered generators, rejects double yield, and keeps `sync_to_thread` generator setup/teardown on a shared `contextvars.Context`.
  - Root `app`-scoped `DIContext` is owned by `Vertebra` and closed once in `Vertebra.shutdown()`, eliminating per-route child-container singleton leaks and out-of-scope singleton stack fallbacks.
- **Parameter & body markers (`src/py/vertebra/framework/params.py`)**:
  - `FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `JSONBody`, `MsgPackBody`, `Parameter`, `Body`.
  - Startup compiler merges declarations across handler, providers, and layers, normalizes header names case-insensitively, rejects conflicting types or constraints at startup, and generates a single `msgspec.Struct` decoded once per request.
- **Internal migration**: Update all 24 internal and plugin modules, 4 codegen modules, 2 benchmark apps, and 14 test files importing `vertebra.framework.di`. Switch every caller to explicit markers and typed framework seeds with zero implicit name DI or reserved kwargs.

#### Chapter 3: Exceptions, Problem Details & Hot-Path Dispatch (`ch03-exceptions-and-problem-details`)

- **Exception hierarchy & hooks (`src/py/vertebra/framework/_exceptions.py`, `src/py/vertebra/framework/problem_details.py`)**:
  - `HTTPException(detail, status_code=500, headers=None, extra=None)` and standard 4xx/5xx subclasses plus `WebSocketException(code=1000, reason="")`.
  - `get_exception_handler(mapping, exc)` matching by exact status code (for `HTTPException`) then exception class MRO, cascading route -> controller -> router -> app.
  - `ProblemDetailsException`, `ProblemDetailsConfig(enable_for_all_http_exceptions=False, exception_to_problem_detail_map=..., type_encoders=..., extra_headers=...)`, and `ProblemDetailsPlugin(InitPlugin)` emitting RFC 9457 `application/problem+json` payloads.
  - `after_exception` (observability/audit hooks run once per exception) and `before_send` (response/scope mutation hooks) on `AppConfig` / `Vertebra`.
  - `create_debug_response(request, exc)` for `debug=True` returning plain/JSON structured traceback details without boxed Rich panels.
- **Single-source-of-truth traceback policy & hot-path fixes (`src/py/vertebra/server/_dispatch.py`, `src/py/vertebra/server/worker.py`)**:
  - Mapped `< 500` errors and `WebSocketException`: zero traceback logged.
  - Explicitly mapped `>= 500` domain errors: single-line warning/error summary (`method`, `path`, `status`, `exc_type`, `request_id`) without traceback unless the mapping explicitly opts in (`log_traceback=True`).
  - Unmapped 500 crashes: single plain Python traceback with request context (`method`, `path`, `request_id`, `status=500`, `trace_id`) logged once at the server/worker boundary.
  - Precompile guard dependency/parameter bindings at handler compilation time so guards execute inside `request` scope without per-request signature inspection.
  - Route all five silent catch blocks in `_dispatch.py` and `worker.py` through the centralized exception pipeline.

#### Chapter 4: Unified `vtb run` Logging & Rust Runtime Diagnostics (`ch04-vtb-run-logging-and-runtime`)

- **Python CLI, worker, and telemetry logging**:
  - `src/py/vertebra/cli/_logging.py`: append `self.formatException(record.exc_info)` and `record.stack_info` in `StructuredFormatter.format`; default plain Python tracebacks (disable boxed Rich tracebacks by default so exceptions render in FastAPI/Uvicorn style). Add `preserve_user_handlers: bool = False` option for worker bootstrap so user-configured root logger handlers (such as `structlog` or custom stdlib config) are preserved.
  - `src/py/vertebra/telemetry/logger.py`: include formatted `"exception"` in `LogHandler.emit` when `record.exc_info` is present.
  - `src/py/vertebra/cli/run.py`, `dev.py`, `_launch.py`, `config.py`: add `--log-format auto|plain|json|rich`, `--access-log/--no-access-log`, and `--access-log-format`, load `[tool.vertebra.logging]` via `LoggingConfig.from_pyproject`, and propagate `VERTEBRA_LOG_LEVEL`, `VERTEBRA_LOG_FORMAT`, `VERTEBRA_ACCESS_LOG`, and `VERTEBRA_ACCESS_LOG_FORMAT` via `ServerLaunchEnv`.
  - `src/py/vertebra/supervisor/_worker.py`: initialize worker Python logging at startup (`preserve_user_handlers=True`) and emit single-pass startup failure diagnostics (exact root cause + one formatted traceback on import error or lifespan failure without duplicate supervisor stack traces).
  - `src/py/vertebra/cli/banner/renderer.py` and `run.py`: compact startup summary (app path, listening URL, topology, workers/threads, interface, event loop, route count, active plugins) shown unless `--no-banner` or `--log-level warning|error`.
- **Rust server & PyO3 bridge**:
  - `src/rs/vertebra-http/src/main.rs`: when `RUST_LOG` is unset, build `EnvFilter` from `VERTEBRA_LOG_LEVEL` (default `info` for `vertebra_http` and `vertebra_core`, `warn` for `hyper`, `h2`, `quinn`, `rustls`); honor `VERTEBRA_LOG_FORMAT=json` via `tracing_subscriber::fmt().json()` and keep compact `fmt()` on `stderr` otherwise. Initialize Python logging inside embedded worker bootstrap without clobbering user root handlers. Surface worker exit code 78 without redundant wrapper tracebacks.
  - `src/rs/vertebra-http/src/access_log.rs` & `config.rs`: route default `AccessLogger` output to `stderr`, add a colorized TTY access format (`INFO  GET /items 200 1.4ms`) alongside `common`, `combined`, `json`, and `custom`, and enable access logging by default on TTY with `VERTEBRA_ACCESS_LOG=0` (`--no-access-log`) opt-out.
  - `src/rs/vertebra-py/src/asgi.rs`: update `log_app_exception` to pass `exc_info=(err.get_type(py), err.value(py), err.traceback(py))` via keyword args and include `method`, `path`, and `request_id` when available.

### Chapter Dependency Architecture

```text
ch01-vertebra-app-plugins-and-cli
  ├──> ch02-litestar3-di-and-params
  │      └──> ch03-exceptions-and-problem-details
  │             └──> ch04-vtb-run-logging-and-runtime
  └──> ch04-vtb-run-logging-and-runtime (Rust main.rs rename & CLI plugin summary)
```

## 3. Documentation & OKF Knowledge Plan

Each chapter updates affected user documentation and OKF knowledge chapters in place when its code lands:

- `ch01-vertebra-app-plugins-and-cli`:
  - Update `.agents/bundles/knowledge/domains/framework/cli.md` (fix `vertebra.cli_plugins` -> `vertebra.cli`, document `vtb info`, `vtb routes`, `vtb schema`, and `VertebraGroup.group_class`).
  - Update `.agents/bundles/knowledge/domains/framework/routing-and-app.md` and `subdomains.md` (`App` -> `Vertebra`, `AppConfig`, six plugin protocols, `PluginRegistry`, and built-in framework plugins).
  - Update user-facing `docs/` and `README.md` references from `App` to `Vertebra` and document the plugin lifecycle.
- `ch02-litestar3-di-and-params`:
  - Update `.agents/bundles/knowledge/domains/framework/routing-and-app.md` and `patterns/python/hot-path-and-async-dispatch.md` (`Provider`, `@provide`, `ProviderPlan`, `DIRegistry`, `DIContext`, `solve_sync_fast`, and unified parameter markers).
  - Update user-facing DI and request parameter documentation under `docs/`.
- `ch03-exceptions-and-problem-details`:
  - Update `.agents/bundles/knowledge/domains/framework/routing-and-app.md` and `domains/server/worker-and-protocols.md` (`HTTPException`, `exception_handlers`, `ProblemDetailsPlugin`, `after_exception`, `before_send`, precompiled guards, and single-source-of-truth traceback suppression).
  - Update user-facing exception handling and Problem Details documentation under `docs/`.
- `ch04-vtb-run-logging-and-runtime`:
  - Update `.agents/bundles/knowledge/domains/framework/cli.md`, `domains/telemetry/logging-tracing-and-genai.md`, `domains/server/worker-and-protocols.md`, and `domains/http/server-and-dispatch.md` (`--log-format`, `--access-log`/`--no-access-log`, `[tool.vertebra.logging]`, Rust `VERTEBRA_LOG_LEVEL`/`VERTEBRA_LOG_FORMAT`, `stderr` `AccessLogger`, and PyO3 `exc_info` propagation).
  - Update `docs/reference/cli.md` and logging guides under `docs/`.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Summary | Owning Chapter | Verification Strategy |
| --- | --- | --- | --- |
| `REQ-01` | Clean `App` -> `Vertebra` rename across Python, Rust, tests, and docs | `ch01-vertebra-app-plugins-and-cli` | `static_validation`, `characterization` |
| `REQ-02` | `AppConfig`, six Litestar plugin protocols, `PluginRegistry`, dynamic `on_app_init` expansion | `ch01-vertebra-app-plugins-and-cli` | `behavior_tdd` |
| `REQ-03` | Built-in framework plugins (`MsgspecDIPlugin` through `DatabasePlugin`) plus updated `AgentPlugin`/`CodegenPlugin`/`BrokerPlugin` | `ch01-vertebra-app-plugins-and-cli` | `behavior_tdd`, `regression_tdd` |
| `REQ-04` | `VertebraGroup.group_class`, single-scan `vertebra.cli`, `cli.md` fix, `vtb info`/`routes`/`schema` | `ch01-vertebra-app-plugins-and-cli` | `regression_tdd`, `behavior_tdd`, `documentation_validation` |
| `REQ-05` | Litestar 3.0 DI engine (`Provider`, `@provide`, `ProviderPlan`, `DIRegistry`, `DIContext`, scopes, `DIPlugin`, LIFO teardown) | `ch02-litestar3-di-and-params` | `behavior_tdd` |
| `REQ-06` | Remove implicit name DI/reserved kwargs, fix singleton/guard leaks, migrate 24 modules, 4 codegen files, 2 benchmarks, and 14 test files | `ch02-litestar3-di-and-params` | `regression_tdd`, `characterization` |
| `REQ-07` | Unified `FromPath`/`FromQuery`/`FromHeader`/`FromCookie`/`JSONBody`/`MsgPackBody`/`Parameter`/`Body` with one-shot `msgspec.Struct` validation | `ch02-litestar3-di-and-params` | `behavior_tdd` |
| `REQ-08` | `HTTPException` hierarchy, `exception_handlers` (status + MRO), RFC 9457 `ProblemDetailsPlugin`, `after_exception`, `before_send`, `debug=True` | `ch03-exceptions-and-problem-details` | `behavior_tdd` |
| `REQ-09` | Single-source-of-truth traceback suppression, precompiled guard bindings, and five native hot-path catch-block fixes | `ch03-exceptions-and-problem-details` | `regression_tdd`, `behavior_tdd` |
| `REQ-10` | Python `StructuredFormatter` & `telemetry.LogHandler` tracebacks, CLI logging flags & `pyproject.toml`, worker bootstrap, startup summary & single-pass errors | `ch04-vtb-run-logging-and-runtime` | `regression_tdd`, `behavior_tdd`, `integration_acceptance` |
| `REQ-11` | Rust `VERTEBRA_LOG_LEVEL`/`VERTEBRA_LOG_FORMAT`, `stderr` TTY-default `AccessLogger`, embedded worker logging init, PyO3 `log_app_exception` `exc_info` | `ch04-vtb-run-logging-and-runtime` | `regression_tdd`, `integration_acceptance` |

## 5. Implementation Plan

Chapter catalog: [`chapters/index.md`](chapters/index.md).

- [x] [396c168] `ch01-vertebra-app-plugins-and-cli` — Rename `App` to `Vertebra`, implement `AppConfig`, six plugin protocols, `PluginRegistry`, dynamic `on_app_init`, built-in plugins, CLI discovery fixes, and inspection commands ([`chapters/ch01-vertebra-app-plugins-and-cli/spec.md`](chapters/ch01-vertebra-app-plugins-and-cli/spec.md))
- [x] [396c168] `ch02-litestar3-di-and-params` — Overhaul `vertebra.framework.di` to Litestar 3.0 PR `#5227` with `solve_sync` and free-threaded `async solve`, add unified parameter/body markers, fix DI leaks, and migrate internal call sites ([`chapters/ch02-litestar3-di-and-params/spec.md`](chapters/ch02-litestar3-di-and-params/spec.md))
- [~] `ch03-exceptions-and-problem-details` — Add `HTTPException`, hierarchical `exception_handlers`, RFC 9457 `ProblemDetailsPlugin`, `after_exception`/`before_send`, `debug=True` responses, precompiled guards, single-source-of-truth traceback policy, and native catch-block logging ([`chapters/ch03-exceptions-and-problem-details/spec.md`](chapters/ch03-exceptions-and-problem-details/spec.md))
- [ ] `ch04-vtb-run-logging-and-runtime` — Unify Python and Rust logging across `vtb run`/`vtb dev`, SHM/embedded workers, `StructuredFormatter`, `telemetry.LogHandler`, `AccessLogger`, startup diagnostics, and PyO3 `log_app_exception` ([`chapters/ch04-vtb-run-logging-and-runtime/spec.md`](chapters/ch04-vtb-run-logging-and-runtime/spec.md))

## 6. Current State & Remaining Plan Snapshot

- **Status**: `stable` (`state: active`, `plan_revision: 2`, `plan_commit: a62dae6`).
- **Completed Chapters**: `2 / 4` (`34 / 46` tasks committed at `713518f2` and `396c1685`).
- **Active Chapter**: `ch03-exceptions-and-problem-details` (`4 / 7` tasks complete; next task `ch03-exceptions-and-problem-details:t05`).
- **Remaining Chapters**:
  1. `ch03-exceptions-and-problem-details` (`active`, 3 remaining tasks: `t05`, `t06`, `t07`)
  2. `ch04-vtb-run-logging-and-runtime` (`planned`, 9 tasks, depends on `ch01-vertebra-app-plugins-and-cli`, `ch03-exceptions-and-problem-details`)
- **Open Decisions**: None (all six architectural trade-offs settled in the research dossier and user goal).

[^research-dossier]: `.agents/bundles/research/litestar_parity_plugins_di_logging_20261130.md`
[^vtb-app]: `src/py/vertebra/framework/_app.py::App`
[^vtb-router]: `src/py/vertebra/framework/_router.py::Controller`
[^vtb-di]: `src/py/vertebra/framework/di.py::Container`
[^vtb-dispatch]: `src/py/vertebra/server/_dispatch.py::compile_handler_spec`
[^vtb-worker]: `src/py/vertebra/server/worker.py::Worker`
[^vtb-cli-plugins]: `src/py/vertebra/cli/plugin_registry.py::VertebraExtensionGroup`
[^vtb-cli-logging]: `src/py/vertebra/cli/_logging.py::configure_logging`
[^vtb-telemetry-logger]: `src/py/vertebra/telemetry/logger.py::LoggingConfig`
[^vtb-http-main]: `src/rs/vertebra-http/src/main.rs::main`
[^vtb-http-access-log]: `src/rs/vertebra-http/src/access_log.rs::AccessLogger`
[^vtb-py-asgi]: `src/rs/vertebra-py/src/asgi.rs::log_app_exception`
[^litestar-di-pr]: `https://github.com/litestar-org/litestar/pull/5227`
[^litestar-exc-pr]: `https://github.com/litestar-org/litestar/pull/4610`
[^litestar-log-pr]: `https://github.com/litestar-org/litestar/pull/4615`
