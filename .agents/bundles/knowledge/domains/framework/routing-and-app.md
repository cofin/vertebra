---
type: Guide
title: "Python Framework, Routing & Serialization Domain"
description: "Canonical domain types for Vertebra's Python HTTP application container, router, Inertia v3 protocol, PEP 810 lazy exports, and JSON and MessagePack serialization."
status: stable
tags:
  - domains
  - framework
  - routing
  - serialization
  - python
generated:
  by: flow/0.26.0
  at: "2026-12-12T01:58:02Z"
verified:
  - by: agent:flow-executor
    at: "2026-12-13T16:54:57Z"
    commit: d64def3b
  - by: agent:flow-docs
    at: '2026-12-13T15:48:03Z'
    commit: 30416beb
  - by: agent:flow-learn
    at: "2026-12-12T01:56:52Z"
    commit: 565e5a797
  - by: agent:flow-executor
    at: "2026-12-11T12:00:00Z"
    commit: 5f60d582
  - by: agent:flow-executor
    at: "2026-12-06T06:15:00Z"
    commit: c111e2ea
  - by: agent:docs-okf-specialist
    at: "2026-12-01T21:59:00Z"
    commit: ebe14eed
  - by: agent:flow-setup
    at: "2026-11-27T22:10:00Z"
    commit: f3b624a2
  - by: agent:flow-setup
    at: "2026-11-07T03:55:00Z"
    commit: 067fa901
sources:
  - id: mount-method
    resource: repo:src/py/tests/unit/server/test_vertebra_mount.py::test_child_mount_wins_over_parent_method_mismatch_and_not_found
    title: Per-method dispatch at mounted paths
  - id: guard-schema
    resource: repo:src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py::test_guard_binds_keyword_only_headers_and_dependencies
    title: Sync and async guards with nested header declarations
  - id: guard-sharing
    resource: repo:src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py
    title: Request scoping and early rejection
  - id: guard-inputs
    resource: repo:src/py/vertebra/server/dispatch/guards.py::_compile_callable_guard_plan
    title: Typed guard parameter bindings
  - id: flat-routing
    resource: repo:src/py/vertebra/framework/app/routing.py::build_ingress_route_table
    title: Flattened routes and fallback mounts
  - id: router-core
    resource: repo:src/rs/vertebra-core/src/router.rs::Router
    title: Request path and mount matching
  - id: publish-documents
    resource: repo:src/py/vertebra/framework/app/discovery.py::publish_discovery_document
    title: Per-app discovery ownership
  - id: raw-types
    resource: repo:src/py/vertebra/server/responses/media.py::_DIRECT_SUBMIT_TYPES
    title: Directly submitted response classes
  - id: raw-response
    resource: repo:src/rs/vertebra-py/src/response.rs::RawJsonResponse
    title: Immutable JSON and MessagePack response buffers
  - id: mount-assets
    resource: repo:src/rs/vertebra-http/src/assets/mod.rs
    title: Static asset handling
  - id: media-error
    resource: repo:src/py/vertebra/framework/exceptions.py::_UnrenderableMediaTypeError
    title: Media-type rendering errors
  - id: src-routing-rs-fold
    resource: repo:src/rs/vertebra-core/src/router.rs
    title: "Shared router and request path normalization"
  - id: src-request-app
    resource: repo:src/rs/vertebra-py/src/request.rs
    title: "Native Request with the app getter"
  - id: src-init-py
    resource: repo:src/py/vertebra/__init__.py
    title: "Python implementation module (src/py/vertebra/__init__.py)"
  - id: src-framework-init-py
    resource: repo:src/py/vertebra/framework/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/__init__.py)"
  - id: src-framework-app-py
    resource: repo:src/py/vertebra/framework/app/core.py
    title: "Python implementation module (src/py/vertebra/framework/app/core.py)"
  - id: src-framework-config-py
    resource: repo:src/py/vertebra/framework/config.py
    title: "Python implementation module (src/py/vertebra/framework/config.py)"
  - id: src-framework-plugins-py
    resource: repo:src/py/vertebra/framework/plugins.py
    title: "Python implementation module (src/py/vertebra/framework/plugins.py)"
  - id: src-framework-procedures-py
    resource: repo:src/py/vertebra/framework/routing/procedures.py::ProcedureRouter
    title: "Locked and cached ProcedureRouter execution plans"
  - id: src-framework-router-py
    resource: repo:src/py/vertebra/framework/routing/router.py
    title: "Python implementation module (src/py/vertebra/framework/routing/router.py)"
  - id: src-framework-websocket-py
    resource: repo:src/py/vertebra/framework/routing/websocket.py
    title: "WebSocket connection object for native WebSocket routes (src/py/vertebra/framework/routing/websocket.py)"
  - id: src-framework-exceptions-py
    resource: repo:src/py/vertebra/framework/exceptions.py
    title: "HTTP and WebSocket exception hierarchy, handler lookup, and error response builders (src/py/vertebra/framework/exceptions.py)"
  - id: src-framework-problem-details-py
    resource: repo:src/py/vertebra/framework/problem_details.py
    title: "RFC 9457 Problem Details exception, configuration, and InitPlugin (src/py/vertebra/framework/problem_details.py)"
  - id: src-framework-static-py
    resource: repo:src/py/vertebra/framework/frontend/static.py
    title: "Native StaticFilesConfig, StaticFilesPlugin, SPAConfig, and SPAPlugin with Rust offload and fallback middleware (src/py/vertebra/framework/frontend/static.py)"
  - id: src-build-assets-py
    resource: repo:src/py/vertebra/framework/frontend/assets.py::is_protected_build_metadata_path
    title: "Shared Python protected build metadata, traversal, and Windows device-name check"
  - id: src-http-assets-rs
    resource: repo:src/rs/vertebra-http/src/assets/index.rs::is_windows_reserved_device_name
    title: "Rust Windows reserved device-name rule for static asset paths"
  - id: src-framework-di-init-py
    resource: repo:src/py/vertebra/di/__init__.py
    title: "Python implementation module (src/py/vertebra/di/__init__.py)"
  - id: src-framework-params-init-py
    resource: repo:src/py/vertebra/framework/params/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/params/__init__.py)"
  - id: src-framework-params-multipart-py
    resource: repo:src/py/vertebra/framework/params/_multipart.py::UploadFile
    title: "Native UploadFile and Rust-backed multipart/form-data decoding (src/py/vertebra/framework/params/_multipart.py)"
  - id: src-framework-cache-py
    resource: repo:src/py/vertebra/framework/routing/response_cache.py::ResponseCacheConfig
    title: "Response cache configuration, v2 key builder, and compact envelope (src/py/vertebra/framework/routing/response_cache.py)"
  - id: src-framework-welcome-py
    resource: repo:src/py/vertebra/framework/_welcome.py
    title: "Python implementation module (src/py/vertebra/framework/_welcome.py)"
  - id: src-framework-welcome-html
    resource: repo:src/py/vertebra/framework/assets/welcome.html
    title: "Development welcome HTML5 template (src/py/vertebra/framework/assets/welcome.html)"
  - id: src-framework-welcome-css
    resource: repo:src/py/vertebra/framework/assets/welcome.css
    title: "Development welcome stylesheet (src/py/vertebra/framework/assets/welcome.css)"
  - id: src-framework-inertia-init-py
    resource: repo:src/py/vertebra/framework/frontend/inertia/__init__.py
    title: "Python implementation module (src/py/vertebra/framework/frontend/inertia/__init__.py)"
  - id: src-utils-serializers-json-py
    resource: repo:src/py/vertebra/utils/serializers/_json.py
    title: "Python implementation module (src/py/vertebra/utils/serializers/_json.py)"
  - id: src-utils-serializers-msgpack-py
    resource: repo:src/py/vertebra/utils/serializers/_msgpack.py
    title: "Python implementation module (src/py/vertebra/utils/serializers/_msgpack.py)"
  - id: src-utils-module-loader-py
    resource: repo:src/py/vertebra/utils/module_loader.py
    title: "Python implementation module (src/py/vertebra/utils/module_loader.py)"
  - id: src-typing-py
    resource: repo:src/py/vertebra/typing.py
    title: "Python implementation module (src/py/vertebra/typing.py)"
  - id: src-vertebra-py-src-request-rs
    resource: repo:src/rs/vertebra-py/src/request.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/request.rs)"
  - id: src-vertebra-py-src-response-rs
    resource: repo:src/rs/vertebra-py/src/response.rs
    title: "Rust implementation module (src/rs/vertebra-py/src/response.rs)"
  - id: src-server-handler-spec-content-type
    resource: repo:src/py/vertebra/server/dispatch/handlers.py::_attach_route_content_type
    title: "Route response content type decided from media_type or the return annotation"
  - id: litestar-issue-4473
    resource: https://github.com/litestar-org/litestar/issues/4473
    title: "Litestar issue proposing text/plain for Literal returns and media_type-driven encoding"
---

# Python Framework, Routing & Serialization Domain

<!-- truth: start -->
- `Vertebra`, `Router`, `Controller` and `Route` compose dependencies, guards and OpenAPI metadata. Rust matches the path and method. FNV-1a gives each handler a stable identifier [^router-core].
- Standalone and app-bound HTTP verb decorators (`get`, `post`, `put`, `delete`, `patch`, `head`, `options`, `http_query`) share unified decorator factories for explicit assembly through `Vertebra(route_handlers=[...])`, nested `Router` instances, and `Controller` classes. `ProcedureRouter` caches compiled procedure execution plans under a lock for thread-safe RPC dispatch [^src-framework-procedures-py]. Guard order runs from app through outer and inner routers to controller and handler.
- One app rejects a second handler for the same HTTP method and normalized path with `ImproperConfigurationError` (`Handler already registered for path '/items' and http method GET`), as Litestar does, and a second WebSocket route at one path with `Duplicate WebSocket route path`. `_check_route_collisions` checks each batch (multi-method handler, controller, router, late `app.register`) before adding any route, so registering one target twice on an app raises; the same target on separate apps is legal. Re-applying a standalone decorator to the same function replaces its earlier route for that method and path (`_attach_routes`).
- Native routes serve `/users`, `/users/` and `/users//` without a redirect. `request.path` contains the normalized path. Use `request.raw_path` for the original bytes. ASGI and WSGI mounts retain slash distinctions in the suffix [^src-routing-rs-fold][^mount-method].
- `request.app` returns the `Vertebra` app serving the request: handlers, middleware, and exception handlers in a mounted app get the mounted app, root middleware gets the root, and requests built for foreign ASGI, RSGI, or WSGI mounts return `None` [^src-request-app].
- `Vertebra` initializes a mutable `AppConfig` through `InitPluginProtocol.on_app_init` hooks (including dynamically appended plugins), freezes an immutable bucketed `PluginRegistry` across six runtime-checkable plugin protocols (`InitPlugin`, `CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`), auto-attaches `MsgspecDIPlugin`, and runs `on_app_ready` callbacks.
- `Vertebra` builds a frozen `di_registry` (`DIRegistry`), enters one root `"app"` `app_di_context` (`DIContext`, seeded with `Vertebra` and `State(dict)`, closed in `shutdown()`, and reopened through `DIContext.reopen()` at the start of the next `startup()`, so the same context object, which compiled handlers and the procedure router hold, serves sequential test clients and restarts with fresh app-scoped instances), and supports post-init `extend_dependencies(...)` which freezes a merged registry and rebinds `app_di_context`. Native registration stores per-app route metadata, a route-local frozen `DIRegistry`, and `app_di_context` on a wrapper; dispatch compiles the effective original handler, so reusing a declaration in a second app leaves the first binding intact.
- `HTTPException(detail, status_code, headers, extra)` and its `ClientException` / `ServerException` subclasses (400–504) fix one status each; `WebSocketException(code, reason)` and `WebSocketDisconnect` carry a close code. `vertebra.framework.security.PermissionDeniedError` subclasses `PermissionDeniedException` and `PermissionError`, so guard rejections resolve as 403 through the same handlers.
- `exception_handlers` maps (`int | type[Exception]` to `(request, exc)` callables) merge from `Vertebra` through `Router`, `Controller`, and `Route`, with the inner layer replacing an outer entry on the same key. `get_exception_handler` checks the `HTTPException` status code first, then walks the exception MRO. `Vertebra` also takes `after_exception` hooks `(exc, request)`, `before_send` hooks `(response, request)`, and `debug`, which makes `create_exception_response` return `create_debug_response` tracebacks for non-`HTTPException` errors.
- `ProblemDetailsPlugin(ProblemDetailsConfig(...))` is an `InitPlugin` that registers `application/problem+json` handlers with `setdefault`, so user handlers win. It covers `ProblemDetailsException`, optionally every `HTTPException` (`enable_for_all_http_exceptions`), and mapped domain exceptions (`exception_to_problem_detail_map`, with `log_traceback_for` opting classes into traceback logging through `log_traceback_opt_in`).
- `StaticFilesPlugin(StaticFilesConfig(...))` and `SPAPlugin(SPAConfig(...))` register `AppConfig.static_mounts` specs emitted by `Vertebra.build_offload_plan()` (`exclude_prefixes`, `precompressed`, `immutable_max_age`, `default_max_age`) alongside Python fallback middleware. Disk SPAs offload HTML (`html_mode=True`, zero Python routes), while manifest or custom-index SPAs set `html_mode=False`, exclude `index_file` from Rust when a manifest is set, and register internal `on_app_ready` `GET`/`HEAD` routes. Both runtimes block protected build metadata, `.vertebra/` paths, and Windows reserved device names, and set `Content-Type` from one case-insensitive extension table. Python fallback 404s raise `NotFoundException`, so the app's exception policy (including `ProblemDetailsPlugin`) renders them.
- `@app.websocket(path)` and module-level `websocket(path)` build `Route(method="WEBSOCKET")` with frozen `WebSocketRouteOptions` (`subprotocols`, `allowed_origins`, `ws_security`, `receives`, `sends`) on `Route.websocket`; `WS` normalizes to `WEBSOCKET`, and paths under `/__vertebra/ws/` are rejected. `add_route` stores WebSocket routes in `websocket_routes` and stamped wrappers in the private `_websocket_handlers` map, never in `routes`, `handler_index`, or `_handlers`, and still calls `ReceiveRoutePlugin.receive_route`, which gives `SecurityPlugin` its plan. A route is served only when its handler is async and declares a parameter annotated with Vertebra's `WebSocket` (identity check after unwrapping `X | None`).
- `_attach_route_content_type` compiles the response header and encoder. Explicit `media_type` wins. A return annotation of `str`, `bytes`, `AnyStr` or a `Literal` made entirely of strings or bytes selects `text/plain; charset=utf-8` [^src-server-handler-spec-content-type].
- `WebSocket` and `WebSocketConnectAuthorization` are framework seed types, served by request-scoped app-registry providers that read `request.state`; providers reach them through `TypeDependency[...]`, and HTTP routes that use either fail at handler compile time.
- `WelcomePageRenderer` loads externalized `src/py/vertebra/framework/assets/welcome.html` and `welcome.css` via `importlib.resources` and binds unclaimed `GET /` only in debug or `VERTEBRA_DEV=1` mode without mutating `app.routes`.
- `vertebra/__init__.py` and `vertebra/framework/__init__.py` enforce PEP 810 `__lazy_modules__` + PEP 562 `__getattr__` lazy imports (including `di`, `params`, `auth`, `database`, `realtime_auth` (`vertebra.framework.realtime.auth`), `storage`, and `vite`), and all JSON and MessagePack serialization routes through `JSONSerializer` and `MsgPackSerializer` in `vertebra.utils.serializers`.
- `framework/app/routing.py` builds the ingress route table and flattens eligible eager mounts. Parameterized mounts capture their prefix parameters. Matching folds repeated and trailing slashes while preserving `raw_path` [^flat-routing][^router-core].
- Each app tracks its own active prefixes and discovery documents. Rust serves static mount assets through `vertebra-http/src/assets/` [^publish-documents][^mount-assets].
- `_DIRECT_SUBMIT_TYPES` includes `RawJsonResponse` and `RawMsgPackResponse`. These immutable buffers already carry the encoded payload and media type. Submit them directly to avoid double encoding [^raw-types][^raw-response].
- `UploadFile` (`vertebra`, `vertebra.framework`, `vertebra.framework.params`), `MultipartBody`, and `BodyKwarg(multipart_form_part_limit=...)` decode `multipart/form-data` payloads via Rust `parse_multipart_body` (`RequestParams`), supporting single/optional/list/tuple uploads and mixed text/file models while raising `PayloadTooLargeException` (413) on limit violations and `ParamValidationError` (400) on missing required files or invalid boundaries [^src-framework-params-multipart-py].
- `ResponseCacheConfig` (`default_expiration=60`, `key_builder=default_cache_key_builder`, `store="response_cache"`, `cache_response_filter=default_cache_response_filter`), `CACHE_FOREVER`, and collision-resistant `v2:<len>:<method><len>:<scheme><len>:<authority><len>:<path><len>:<sorted_query>` keys wire into `Vertebra(response_cache_config=...)`, `AppConfig`, `Route`, `Router`, and route decorators (`cache`, `cache_key_builder`), auto-provisioning `MemoryStore` under `app.stores[config.store]` when absent [^src-framework-cache-py].
<!-- truth: end -->

[`vertebra`](../../../../../src/py/vertebra/__init__.py)[^src-init-py], [`vertebra.framework`](../../../../../src/py/vertebra/framework/__init__.py)[^src-framework-init-py], and [`vertebra.utils`](../../../../../src/py/vertebra/utils/__init__.py) define the Python-facing application container, pre-freeze configuration and plugin protocols, declarative router, PEP 810 `__lazy_modules__` exports, Inertia.js v3 protocol middleware, and JSON/MessagePack serialization primitives.

## 1. Application Container, Configuration, Plugins & Routing (`app/core.py`, `config.py`, `plugins.py`, `routing/router.py`, `_welcome.py`)

Guards can declare keyword-only parameters such as `x_key: FromHeader[int]` and `limit: NamedDependency[int]`. Use explicit markers for request parameters and named dependencies. An unsupported typed argument raises `DIRegistrationError` during compilation. The guard and handler share request-scoped providers. A guard cannot depend on a handler-scoped provider [^guard-inputs][^guard-sharing].

OpenAPI follows explicit declarations on guards and their providers. A header used by both a provider and the handler appears once in the operation [^guard-schema]. When adding a guard, test both a rejected request and the generated operation.

At a mounted prefix, check the request method before returning 405. For example, a parent `POST /api/x` can coexist with a mounted app that handles `GET /api/x` [^mount-method].

| Symbol | Source | Responsibility |
|---|---|---|
| [`Vertebra`](../../../../../src/py/vertebra/framework/app/core.py)[^src-framework-app-py] | `vertebra.framework.app` | Top-level HTTP container assembled with `Vertebra(route_handlers=[...], plugins=[...], static_mounts=[...], response_cache_config=...)` or `register(...)`. Runs `AppConfig` through `InitPluginProtocol.on_app_init` hooks, freezes `PluginRegistry` (auto-attaching `MsgspecDIPlugin`), builds a frozen `di_registry: DIRegistry` and enters a single root `"app"` `app_di_context: DIContext \| None` (seeded with `Vertebra` and `State` and closed in `shutdown()`), executes `on_app_ready` callbacks, emits `static_mounts` through `build_offload_plan()` (and suppresses the dev welcome route when a static mount claims `/`), auto-provisions `MemoryStore()` under `app.stores[config.store]` when `response_cache_config` is set or any registered route enables `cache`, and dispatches `ReceiveRoutePlugin.receive_route(route)` as routes register. App-bound HTTP decorators (`route`, `get`, `post`, `put`, `delete`, `patch`, `head`, `options`, `http_query`) register immediately and accept `cache` and `cache_key_builder`. Configuration includes `debug: bool = False`, `response_cache_config`, `exception_handlers`, `after_exception`, and `before_send` (read back through same-named properties and attached to each registered route wrapper for the worker), mutable [`State`](../../../../../src/py/vertebra/framework/app/core.py) (`State(dict[str, Any])`, exposed via `app.state`), `extend_dependencies(dependencies)` (merges and freezes a new `DIRegistry` and rebinds `app_di_context`), `ensure_dev_welcome_route()`, `enable_docs()`, `register(Router \| Controller \| ProcedureRouter \| Procedure \| Route \| handler)`, `add_route(Route)`, `call_procedure(name, payload)`, `mount(prefix, sub_app, *, protocol="auto", lazy=True)` (supporting live objects or lazy/eager `"module:attr"` / `"module:factory()"` strings resolved on worker startup via `vertebra.server.mounts.spec`), `on_startup`/`on_shutdown` hooks (`startup()`, `shutdown()`), and `handler_index: dict[int, HandlerInfo]`. |
| [`AppConfig`](../../../../../src/py/vertebra/framework/config.py)[^src-framework-config-py] / [`CrossOriginIsolationPolicy`](../../../../../src/py/vertebra/framework/config.py) | `vertebra.framework.config` | Mutable pre-freeze `msgspec.Struct(kw_only=True)` threaded through `on_app_init` hooks (`route_handlers`, `dependencies`, `dependency_scopes`, `guards`, `exception_handlers`, `after_exception`, `before_send`, `on_startup`, `on_shutdown`, `plugins`, `state`, `stores`, `openapi_config`, `type_encoders`, `debug`, `cross_origin_isolation`, `response_cache_config`, `tags`, `on_app_init`, `discovery_documents`, `on_app_ready`, `static_mounts`), paired with the frozen `CrossOriginIsolationPolicy` value object (`mode`, `frontend_prefix`, `worker_paths`, `shared_asset_prefixes`). |
| [`PluginRegistry`](../../../../../src/py/vertebra/framework/plugins.py)[^src-framework-plugins-py] / [`MsgspecDIPlugin`](../../../../../src/py/vertebra/framework/plugins.py) | `vertebra.framework.plugins` | Defines the six runtime-checkable plugin protocols and base classes (`InitPluginProtocol`/`InitPlugin`, `CLIPluginProtocol`/`CLIPlugin`, `ReceiveRoutePlugin`, `SerializationPlugin`, `DIPlugin`, `OpenAPISchemaPlugin`), `FieldDefinition`, the immutable identity-deduplicated bucketed `PluginRegistry` (`plugins`, `init`, `cli`, `receive_route`, `serialization`, `di`, `openapi`, `get(...)`), and built-in `MsgspecDIPlugin` (synthesizing typed initializers, OpenAPI JSON Schemas, and serialization DTOs for `msgspec.Struct`). |
| [`WelcomePageRenderer`](../../../../../src/py/vertebra/framework/_welcome.py)[^src-framework-welcome-py] / [`WelcomeSnapshot`](../../../../../src/py/vertebra/framework/_welcome.py) | `vertebra.framework._welcome` | Compiles externalized [`welcome.html`](../../../../../src/py/vertebra/framework/assets/welcome.html)[^src-framework-welcome-html] and [`welcome.css`](../../../../../src/py/vertebra/framework/assets/welcome.css)[^src-framework-welcome-css] package assets via `importlib.resources` (`_load_compiled_welcome_template`) to render the offline-ready HTML5 development welcome page (`collect_snapshot(app)`, `render_html(app)`, `make_handler(app)`) automatically bound to unclaimed `GET /` when `Vertebra(debug=True)` or `VERTEBRA_DEV=1` is active without mutating `app.routes`. |
| [`HTTPException`](../../../../../src/py/vertebra/framework/exceptions.py)[^src-framework-exceptions-py] / [`WebSocketException`](../../../../../src/py/vertebra/framework/exceptions.py) / [`get_exception_handler`](../../../../../src/py/vertebra/framework/exceptions.py) / [`create_exception_response`](../../../../../src/py/vertebra/framework/exceptions.py) / [`create_debug_response`](../../../../../src/py/vertebra/framework/exceptions.py) | `vertebra.framework.exceptions` | `HTTPException(*args, detail, status_code, headers, extra)` over `VertebraError` with `ClientException` subclasses (`BadRequestException`, `ValidationException`, `NotAuthorizedException`, `PermissionDeniedException`, `NotFoundException`, `MethodNotAllowedException`, `NotAcceptableException`, `ConflictException`, `GoneException`, `LengthRequiredException`, `PreconditionFailedException`, `PayloadTooLargeException`, `UnsupportedMediaTypeException`, `UnprocessableEntityException`, `TooManyRequestsException`) and `ServerException` subclasses (`InternalServerException`, `NotImplementedException`, `BadGatewayException`, `ServiceUnavailableException`, `GatewayTimeoutException`); `WebSocketException(code=1000, reason="", *, detail)` and `WebSocketDisconnect`. Type aliases `ExceptionHandler`, `ExceptionHandlersMap`, `AfterExceptionHookHandler`, and `BeforeSendHookHandler`. `get_exception_handler(exception_handlers, exc)` resolves status code then MRO; `create_exception_response(request, exc, *, debug, type_encoders)` emits `{"status_code", "detail", "extra"}` JSON with exception headers, or a generic 500; `create_debug_response(request, exc)` emits the traceback as JSON or as `text/plain` when `Accept` asks for it; `log_traceback_opt_in(handler, *, log_traceback=True)` sets `__vertebra_log_traceback__`. [`PermissionDeniedError`](../../../../../src/py/vertebra/framework/security/__init__.py) in `vertebra.framework.security` subclasses `PermissionDeniedException` and `PermissionError` (403). |
| [`ProblemDetailsPlugin`](../../../../../src/py/vertebra/framework/problem_details.py)[^src-framework-problem-details-py] / [`ProblemDetailsConfig`](../../../../../src/py/vertebra/framework/problem_details.py) / [`ProblemDetailsException`](../../../../../src/py/vertebra/framework/problem_details.py) | `vertebra.framework.problem_details` | RFC 9457 support. `ProblemDetailsException(detail, *, status_code, type_, title, instance, headers, extra)` serializes through `to_dict()` (`type`, `title`, `status`, `detail`, `instance`, plus `extra` members). `ProblemDetailsConfig` is a frozen `msgspec.Struct(gc=False, kw_only=True)` with `enable_for_all_http_exceptions`, `exception_to_problem_detail_map`, `type_encoders`, `extra_headers`, and `log_traceback_for`. `ProblemDetailsPlugin.on_app_init` registers handlers on `AppConfig.exception_handlers` with `setdefault`, and `create_problem_details_response` encodes `PROBLEM_DETAILS_MEDIA_TYPE` (`application/problem+json`). |
| [`Controller`](../../../../../src/py/vertebra/framework/routing/router.py)[^src-framework-router-py] | `vertebra.framework.routing.router` | Declarative class-based route and procedure group (`path`, `dependencies`, `guards`, `exception_handlers`, `tags`, `sync_to_thread`) supporting both singleton instance binding and constructor dependency injection via `get_routes()` and `get_procedures()`. |
| [`Router`](../../../../../src/py/vertebra/framework/routing/router.py) | `vertebra.framework.routing.router` | Prefix route group (`__slots__ = ("dependencies", "exception_handlers", "guards", "prefix", "procedures", "routes", "tags")`) that collects functions decorated with module-level `get`/`post`/`put`/`delete`/`patch`, `Controller` classes/instances, `Procedure` instances, and nested `Router` instances via `register(target)` and `route_handlers`. |
| [`Route`](../../../../../src/py/vertebra/framework/routing/router.py) / [`ParamSpec`](../../../../../src/py/vertebra/framework/routing/router.py) | `vertebra.framework.routing.router` | Frozen `Route` with GC enabled and a hash-cached, acyclic `ParamSpec` with `method`, `path`, `handler`, `sync_to_thread: bool = False`, `dependencies`, `guards`, `exception_handlers`, `tags`, `status_code`, `media_type: str \| None`, `cache: CacheExpiration = False`, `cache_key_builder: Callable[[Any], str] \| None = None`, and compiled `segments: tuple[str \| ParamSpec, ...]`. Stable FNV-1a 64-bit route IDs come from `handler_id(method, path)`; `extract_path_params(template, path)` coerces typed path parameters (`int`, `float`, `bool`, `uuid`, `path`, `str`). |
| [`ResponseCacheConfig`](../../../../../src/py/vertebra/framework/routing/response_cache.py)[^src-framework-cache-py] / [`CompiledRouteCache`](../../../../../src/py/vertebra/framework/routing/response_cache.py) / [`default_cache_key_builder`](../../../../../src/py/vertebra/framework/routing/response_cache.py) | `vertebra.framework.routing.response_cache` | Frozen `ResponseCacheConfig(default_expiration=60, key_builder=default_cache_key_builder, store="response_cache", cache_response_filter=default_cache_response_filter)` and `CACHE_FOREVER` sentinel; `default_cache_key_builder(request)` emits `v2:<len>:<method><len>:<scheme><len>:<authority><len>:<path><len>:<sorted_query>` length-prefixed keys preventing scheme/authority/path/query boundary collisions; `CompiledRouteCache` binds resolved config, backing store, expiration, and key builder onto wrapped handlers during route registration. |
| [`UploadFile`](../../../../../src/py/vertebra/framework/params/_multipart.py)[^src-framework-params-multipart-py] / [`MultipartBody`](../../../../../src/py/vertebra/framework/params/markers.py) | `vertebra.framework.params._multipart`, `vertebra.framework.params.markers` | `UploadFile(content, *, filename="", content_type="application/octet-stream", headers=None)` (`filename`, `content_type`, `headers`, `size`, `read`/`aread`, `seek`/`aseek`, `close`/`aclose`, `__get_pydantic_core_schema__`) backed by `io.BytesIO`; `MultipartBody = Annotated[T, _Location("body", "multipart/form-data")]` and `BodyKwarg.multipart_form_part_limit` decode via Rust `parse_multipart_body`, handling `UploadFile`, `UploadFile \| None`, `list[UploadFile]`, `tuple[UploadFile, ...]`, empty bodies, and mixed structured models (raising `PayloadTooLargeException` on limits and `ParamValidationError` on missing files or malformed boundaries). |
| [`WebSocket`](../../../../../src/py/vertebra/framework/routing/websocket.py)[^src-framework-websocket-py] / [`WebSocketRouteOptions`](../../../../../src/py/vertebra/framework/routing/router.py) / [`websocket`](../../../../../src/py/vertebra/framework/routing/router.py) | `vertebra.framework.routing.websocket`, `vertebra.framework.routing.router` | `WebSocket` wraps an ASGI `websocket` scope with the handshake `Request`, typed `path_params`, `query_params`, `headers`, `cookies`, offered `subprotocols` (connect-token forms removed), `accept(subprotocol, headers)` choosing by the route's preference order, `receive_*`/`iter_*`/`send_*` helpers (`1003` on a frame-kind mismatch, `1007` on invalid JSON, `WebSocketDisconnect` on client close), and idempotent `close` (reason truncated to 123 bytes). `websocket(path, ...)` takes the HTTP route keywords plus the `WebSocketRouteOptions` fields and raises `TypeError` for handlers it cannot serve. |
| [`HandlerInfo`](../../../../../src/py/vertebra/framework/app/core.py) | `vertebra.framework.app` | Frozen `msgspec.Struct(gc=False, cache_hash=True)` storing per-handler index metadata (`handler_id`, `method`, `path`, `handler_name`, `sync_to_thread`) in `Vertebra.handler_index`. |
| [`Request`](../../../../../src/rs/vertebra-py/src/request.rs)[^src-vertebra-py-src-request-rs] | `vertebra._vertebra` | Lazy PyO3 proxy (`frozen, immutable_type`, conditional `freelist = 128`) over `Arc<BatchSnapshot>` + index implementing PEP 688 `__buffer__` (`memoryview(req)` and anchored zero-copy `body_view`), direct `batch.body(index)` slicing in `body`, `OnceLock`-cached `headers`, `method`, `path`, `raw_path`, `query`, `raw_query: bytes`, `handler_id`, `flags`, `request_id`, `asgi_scope()`, `wsgi_environ()`, `rsgi_scope()`, and `rsgi_protocol()`. |
| [`Response`](../../../../../src/rs/vertebra-py/src/response.rs)[^src-vertebra-py-src-response-rs] | `vertebra._vertebra` | PyO3 HTTP response (`immutable_type`, conditional `freelist = 128`, `status`, `headers: Vec<(Vec<u8>, Vec<u8>)>`, `body: Bytes`, `request_id`, `Response.from_buffer`, `PyBytes::new_with` `to_bytes`). Pure-Python fallback `Headers`/`Request`/`Response` structs live in [`routing/router.py`](../../../../../src/py/vertebra/framework/routing/router.py). |

### Response Content Types

[`_attach_route_content_type`](../../../../../src/py/vertebra/server/dispatch/handlers.py)[^src-server-handler-spec-content-type] unwraps `Annotated` and type aliases before selecting a renderer. Other annotations default to JSON except `Response` subclasses. Unannotated byte returns have no automatic content type. Sync and async handlers share the same compiled header. Explicit response headers take precedence.

A string result is UTF-8 encoded and byte results pass through unchanged. For other values, the MessagePack and JSON renderers apply request `type_encoders`. An unsupported value raises `_UnrenderableMediaTypeError`. The default non-debug 500 response has a JSON body and retains only `text/plain`, `application/json` or a `+json` content type. Other types fall back to `application/json` [^raw-types][^media-error].

## 2. Static Files & SPA Serving (`framework/frontend/static.py`)

[`vertebra.framework.frontend.static`](../../../../../src/py/vertebra/framework/frontend/static.py)[^src-framework-static-py] provides first-party static asset and Single Page Application plugins that offload asset delivery to Rust `vertebra-http` while pairing with Python middleware for in-process `SyncTestClient`/`AsyncTestClient` and non-offloaded execution:

| Symbol | Responsibility |
|---|---|
| [`StaticFilesConfig`](../../../../../src/py/vertebra/framework/frontend/static.py) / [`StaticFilesPlugin`](../../../../../src/py/vertebra/framework/frontend/static.py) | Frozen `msgspec.Struct(kw_only=True)` (`path`, `directories`, `html_mode`, `send_as_attachment`, `follow_symlinks`, `headers`, `exclude_prefixes`, `precompressed`, `immutable_max_age`, `default_max_age`). `StaticFilesPlugin.on_app_init` appends `config.to_offload_spec()` to `AppConfig.static_mounts` (emitted by `Vertebra.build_offload_plan()`) and registers `_StaticFilesMiddleware` without adding Python routes. |
| [`SPAConfig`](../../../../../src/py/vertebra/framework/frontend/static.py) / [`SPAPlugin`](../../../../../src/py/vertebra/framework/frontend/static.py) | Frozen `msgspec.Struct(kw_only=True)` extending static mount options (`directory`, `path`, `index_file`, `exclude_prefixes`, `follow_symlinks`, `headers`, `precompressed`, `immutable_max_age`, `default_max_age`) with optional `AssetManifest` HTML shell rendering (`manifest`, `entry`, `asset_url`, `title`, `root_id`, `csp_nonce`, `emit_early_hints`, `preload_dynamic`). |

- **Offload emission**: `Vertebra.build_offload_plan()` emits `AppConfig.static_mounts` as `StaticMountOffloadSpec` entries carrying `exclude_prefixes`, `precompressed`, `immutable_max_age`, and `default_max_age` to Rust static serving.
- **Disk SPA versus dynamic SPA**: When `manifest is None` and `index_file == "index.html"`, `SPAPlugin` operates in disk SPA mode (`html_mode=True`, zero Python routes registered, unmatched HTML navigation requests fall back to `index.html` after route lookup). When `manifest` is configured or `index_file != "index.html"`, `SPAConfig.to_offload_spec()` sets `html_mode=False`, appends the mounted `index_file` path to `exclude_prefixes` when `manifest` is set so Rust never serves a raw disk `index_file`, and `SPAPlugin` schedules an `on_app_ready` callback to register internal (`include_in_schema=False`) `GET` and `HEAD` mount/catch-all routes after user routes.
- **Protected path blocking**: `is_protected_build_metadata_path` in `vertebra/framework/frontend/assets.py`[^src-build-assets-py] and Rust `is_protected_build_metadata` in `vertebra-http/src/assets/mod.rs`[^src-http-assets-rs] apply the same rules. They block the protected metadata names (`manifest.json`, `.vite/manifest.json`, `ssr-manifest.json`, `.vite/ssr-manifest.json`, `hot`, `.vertebra/importmap.json`, `.litestar.json`, `tauri.conf.json`) at any depth and with any stacked `.zst`/`.br`/`.gz` suffix, any `.vertebra` segment, empty, `.`, `..`, or `:`-bearing segments, backslashes, NUL bytes, drive letters, and Windows reserved device names. A segment is a device name when its part before the first `.`, with trailing spaces removed, is `CON`, `PRN`, `AUX`, `NUL`, `CONIN$`, `CONOUT$`, or `COM`/`LPT` followed by one of `1`-`9`, `¹`, `²`, or `³` (case-insensitive), so `nul.txt`, `com1.js`, and `COM¹.js` are blocked while `COM0`, `COM10`, `COM⁴`, and `CONSOLE` are not. The Litestar Vite route guard calls the same helper.
- **Fallback 404s**: `_StaticFilesMiddleware`, `_SPAMiddleware`, and the dynamic shell route raise `NotFoundException` for blocked paths, protected metadata, a blocked disk index, and a file that disappears between resolve and read. `static.py` builds no 404 response itself, so a blocked path returns the same body as an unmatched route, or `application/problem+json` under `ProblemDetailsPlugin(ProblemDetailsConfig(enable_for_all_http_exceptions=True))`. Both middlewares return `call_next(request)` first when `is_rust_offload_active()` is true.
- **Content types**: `_mime_type_for` returns `_MIME_TYPES.get(path.suffix.lower(), "application/octet-stream")`. Sidecar negotiation keeps the logical path's type, so `app.js` served from `app.js.br` is `application/javascript` with `Content-Encoding: br`, while a direct request for `app.js.br` is `application/octet-stream` with no `Content-Encoding`. Rust `mime_for_path` matches the same table.

### Static Extension Table

Python `_MIME_TYPES` and Rust `mime_for_path` carry this table. Unlisted extensions, including `.br`, `.gz`, and `.zst`, are `application/octet-stream`.

| Extensions | Content-Type |
|---|---|
| `.html`, `.htm` | `text/html; charset=utf-8` in Python, `text/html` in Rust (cross-origin isolation compares the exact string) |
| `.js`, `.mjs` | `application/javascript` |
| `.css` | `text/css` |
| `.json`, `.map` | `application/json` |
| `.webmanifest` | `application/manifest+json` |
| `.wasm` | `application/wasm` |
| `.txt` | `text/plain; charset=utf-8` |
| `.xml` | `application/xml` |
| `.svg` | `image/svg+xml` |
| `.png` | `image/png` |
| `.jpg`, `.jpeg` | `image/jpeg` |
| `.gif` | `image/gif` |
| `.webp` | `image/webp` |
| `.avif` | `image/avif` |
| `.ico` | `image/x-icon` |
| `.woff2` | `font/woff2` |
| `.woff` | `font/woff` |
| `.ttf` | `font/ttf` |
| `.otf` | `font/otf` |
| `.mp4` | `video/mp4` |
| `.webm` | `video/webm` |
| `.mp3` | `audio/mpeg` |
| `.pdf` | `application/pdf` |

## 3. Inertia.js v3 Protocol (`frontend/inertia/__init__.py`)

| Symbol | Source | Responsibility |
|---|---|---|
| [`InertiaPlugin` / `SyncInertiaMiddleware` / `AsyncInertiaMiddleware`](../../../../../src/py/vertebra/framework/frontend/inertia/__init__.py)[^src-framework-inertia-init-py] | `vertebra.framework.frontend.inertia` | `InertiaPlugin` registers `SyncInertiaMiddleware` and `AsyncInertiaMiddleware` in `app.state` and DI (sharing `SSRPlugin` clients when configured) and activates native route negotiation in `vertebra.server.dispatch.handlers`, converting `InertiaResponse` returns into full-page HTML shell / SSR replies, `X-Inertia: true` JSON visits, or `409 Conflict` (`X-Inertia-Location`) redirects while supporting partial prop filtering (`X-Inertia-Partial-Data` / `Except`) and `X-Inertia-Reset` / `X-Inertia-Except-Once-Props` resolution. |
| [`InertiaConfig`](../../../../../src/py/vertebra/framework/frontend/inertia/__init__.py) | `vertebra.framework.frontend.inertia` | Frozen `msgspec.Struct(kw_only=True)` configuring `enabled`, `root_template`, `version`, `ssr: SSRConfig \| None` (exposed via `ssr_enabled`), `shared_data`, `static_props`, `manifest_path`, `asset_manifest`, `entry`, `asset_url`, `early_hints`, and `csp_nonce_header`. |
| [`InertiaResponse`](../../../../../src/py/vertebra/framework/frontend/inertia/__init__.py) / [`inertia`](../../../../../src/py/vertebra/framework/frontend/inertia/__init__.py) | `vertebra.framework.frontend.inertia` | Frozen `msgspec.Struct` returned by handlers (`component`, `props`, `encrypt_history`, `clear_history`); `_BaseInertiaMiddleware.build_page_object` / `abuild_page_object` emit the Inertia v3 page dict including `deferredProps`, `mergeProps`, `prependProps`, `deepMergeProps`, `scrollProps`, and `onceProps`. |

## 4. Serialization, Lazy Modules & Subdomains (`utils/`, `typing.py`, `framework/*`)

- **[`JSONSerializer`](../../../../../src/py/vertebra/utils/serializers/_json.py)[^src-utils-serializers-json-py]** (`get_default_json_serializer`, `encode_json`, `encode_json_bytes`, `encode_json_into`, `decode_json`, `format_json`) & **[`MsgPackSerializer`](../../../../../src/py/vertebra/utils/serializers/_msgpack.py)[^src-utils-serializers-msgpack-py]** (`get_default_msgpack_serializer`, `encode_msgpack_bytes`, `encode_msgpack_into`, `decode_msgpack`): Centralized `msgspec.json` and `msgspec.msgpack` serializers with reusable `bytearray` buffer encoding and typed `msgspec` struct/adapter caches.
- **[`module_loader`](../../../../../src/py/vertebra/utils/module_loader.py)[^src-utils-module-loader-py] & [`vertebra.typing`](../../../../../src/py/vertebra/typing.py)[^src-typing-py]**: `import_app`, `sys.modules`-backed `import_optional` / `ensure_module` (`module_available`, `reset_dependency_cache`), `import_string`, and public struct/sentinel/exception exports (`BaseStruct`, `FrozenBaseStruct`, `Empty`, `EmptyType`, `UNSET`, `VertebraError`, `MissingDependencyError`, `ImproperConfigurationError`, `IntegrityError`, `PreconditionError`, `UnsupportedBackendError`, `OptionalDependency`).
- **PEP 810 `__lazy_modules__` & [Framework Subdomains](subdomains.md)**: Both [`vertebra/__init__.py`](../../../../../src/py/vertebra/__init__.py) and [`vertebra/framework/__init__.py`](../../../../../src/py/vertebra/framework/__init__.py) declare PEP 810 `__lazy_modules__` alongside PEP 562 `__getattr__` for fast startup on Python 3.12–3.15+. `vertebra/__init__.py` lazily exports [`di`](../../../../../src/py/vertebra/di/__init__.py)[^src-framework-di-init-py] (shipped in `vertebra-core` with `Provider`, `provide`, `ProviderPlan`, `Dependency`, `NamedDependency`, `TypeDependency`, `DIRegistry`, `DIContext`, `PreparedDIContext`, `ValueGraphDivergence`, and `check_divergence`; `vertebra/framework/__init__.py` no longer re-exports `di`), and both lazily export [`params`](../../../../../src/py/vertebra/framework/params/__init__.py)[^src-framework-params-init-py] (`FromPath`, `FromQuery`, `FromHeader`, `FromCookie`, `FromBody`, `JSONBody`, `MsgPackBody`, `MultipartBody`, `UploadFile`, `BodyKwarg`, `Parameter`, `Body`, `SkipValidation`), `ResponseCacheConfig`, `default_cache_key_builder`, `State`, and the 15 capability subdomains in [Framework Subdomains](subdomains.md) and [Live State Synchronization](live-state.md).

[^src-init-py]: `src/py/vertebra/__init__.py` — Python implementation module (src/py/vertebra/__init__.py).
[^src-framework-init-py]: `src/py/vertebra/framework/__init__.py` — Python implementation module (src/py/vertebra/framework/__init__.py).
[^src-framework-app-py]: `src/py/vertebra/framework/app/core.py` — Python implementation module (src/py/vertebra/framework/app/core.py).
[^src-framework-config-py]: `src/py/vertebra/framework/config.py` — Python implementation module (src/py/vertebra/framework/config.py).
[^src-framework-plugins-py]: `src/py/vertebra/framework/plugins.py` — Python implementation module (src/py/vertebra/framework/plugins.py).
[^src-framework-procedures-py]: `src/py/vertebra/framework/routing/procedures.py::ProcedureRouter` — Locked and cached `ProcedureRouter` execution plans.
[^src-framework-router-py]: `src/py/vertebra/framework/routing/router.py` — Python implementation module (src/py/vertebra/framework/routing/router.py).
[^src-framework-websocket-py]: `src/py/vertebra/framework/routing/websocket.py` — WebSocket connection object for native WebSocket routes (src/py/vertebra/framework/routing/websocket.py).
[^src-framework-exceptions-py]: `src/py/vertebra/framework/exceptions.py` — HTTP and WebSocket exception hierarchy, handler lookup, and error response builders (src/py/vertebra/framework/exceptions.py).
[^src-framework-problem-details-py]: `src/py/vertebra/framework/problem_details.py` — RFC 9457 Problem Details exception, configuration, and InitPlugin (src/py/vertebra/framework/problem_details.py).
[^src-framework-static-py]: `src/py/vertebra/framework/frontend/static.py` — Native `StaticFilesConfig`, `StaticFilesPlugin`, `SPAConfig`, and `SPAPlugin` with Rust offload and fallback middleware.
[^src-build-assets-py]: `src/py/vertebra/framework/frontend/assets.py::is_protected_build_metadata_path` — Shared Python protected build metadata, traversal, and Windows device-name check.
[^src-http-assets-rs]: `src/rs/vertebra-http/src/assets/index.rs::is_windows_reserved_device_name` — Rust Windows reserved device-name rule for static asset paths.
[^src-framework-di-init-py]: `src/py/vertebra/di/__init__.py` — Python implementation module (src/py/vertebra/di/__init__.py).
[^src-framework-params-init-py]: `src/py/vertebra/framework/params/__init__.py` — Python implementation module (src/py/vertebra/framework/params/__init__.py).
[^src-framework-params-multipart-py]: `src/py/vertebra/framework/params/_multipart.py::UploadFile` — Native `UploadFile` and Rust-backed `multipart/form-data` decoding.
[^src-framework-cache-py]: `src/py/vertebra/framework/routing/response_cache.py::ResponseCacheConfig` — Response cache configuration, `v2:` key builder, and compact envelope.
[^src-framework-welcome-py]: `src/py/vertebra/framework/_welcome.py` — Python implementation module (src/py/vertebra/framework/_welcome.py).
[^src-framework-welcome-html]: `src/py/vertebra/framework/assets/welcome.html` — Development welcome HTML5 template (src/py/vertebra/framework/assets/welcome.html).
[^src-framework-welcome-css]: `src/py/vertebra/framework/assets/welcome.css` — Development welcome stylesheet (src/py/vertebra/framework/assets/welcome.css).
[^src-framework-inertia-init-py]: `src/py/vertebra/framework/frontend/inertia/__init__.py` — Python implementation module (src/py/vertebra/framework/frontend/inertia/__init__.py).
[^src-utils-serializers-json-py]: `src/py/vertebra/utils/serializers/_json.py` — Python implementation module (src/py/vertebra/utils/serializers/_json.py).
[^src-utils-serializers-msgpack-py]: `src/py/vertebra/utils/serializers/_msgpack.py` — Python implementation module (src/py/vertebra/utils/serializers/_msgpack.py).
[^src-utils-module-loader-py]: `src/py/vertebra/utils/module_loader.py` — Python implementation module (src/py/vertebra/utils/module_loader.py).
[^src-typing-py]: `src/py/vertebra/typing.py` — Python implementation module (src/py/vertebra/typing.py).
[^src-vertebra-py-src-request-rs]: `src/rs/vertebra-py/src/request.rs` — Rust implementation module (src/rs/vertebra-py/src/request.rs).
[^src-vertebra-py-src-response-rs]: `src/rs/vertebra-py/src/response.rs` — Rust implementation module (src/rs/vertebra-py/src/response.rs).
[^src-server-handler-spec-content-type]: `src/py/vertebra/server/dispatch/handlers.py::_attach_route_content_type` — Route response content type decided from `media_type` or the return annotation.
[^litestar-issue-4473]: https://github.com/litestar-org/litestar/issues/4473 — Litestar issue proposing `text/plain` for `Literal` returns and `media_type`-driven encoding.
[^flat-routing]: `src/py/vertebra/framework/app/routing.py::build_ingress_route_table` — Flattened routes and fallback mounts.
[^router-core]: `src/rs/vertebra-core/src/router.rs::Router` — Request path and mount matching.
[^publish-documents]: `src/py/vertebra/framework/app/discovery.py::publish_discovery_document` — Per-app discovery ownership.
[^raw-types]: `src/py/vertebra/server/responses/media.py::_DIRECT_SUBMIT_TYPES` — Directly submitted response classes.
[^raw-response]: `src/rs/vertebra-py/src/response.rs::RawJsonResponse` — Immutable JSON and MessagePack response buffers.
[^mount-assets]: `src/rs/vertebra-http/src/assets/mod.rs` — Static asset handling.
[^media-error]: `src/py/vertebra/framework/exceptions.py::_UnrenderableMediaTypeError` — Media-type rendering errors.
[^src-routing-rs-fold]: `src/rs/vertebra-core/src/router.rs` — Shared router and request path normalization.
[^src-request-app]: `src/rs/vertebra-py/src/request.rs` — Native Request with the app getter.
[^guard-inputs]: `src/py/vertebra/server/dispatch/guards.py::_compile_callable_guard_plan` — Typed guard parameter bindings.
[^guard-sharing]: `src/py/tests/unit/server/test_dispatch_exceptions_and_guards.py` — Request scoping and early rejection.
[^guard-schema]: `src/py/tests/unit/framework/security/test_policy_authorization_and_di_guards.py::test_guard_binds_keyword_only_headers_and_dependencies` — Sync and async guards with nested header declarations.
[^mount-method]: `src/py/tests/unit/server/test_vertebra_mount.py::test_child_mount_wins_over_parent_method_mismatch_and_not_found` — Per-method dispatch at mounted paths.
