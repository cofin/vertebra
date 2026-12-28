---
type: Concept
title: 'Framework Extensions: Litestar, Starlette, FastAPI, Flask, and Django'
description: "First-class framework plugins, matchit 0.9 RouteCompiler, Rust middleware offload specs, RouteDispatchProvider dispatch, and ecosystem bridges across Litestar, Starlette, FastAPI, Flask, and Django."
status: stable
tags:
- domains
- extensions
- litestar
- starlette
- fastapi
- flask
- django
- fastpath
generated:
  by: flow/0.26.0
  at: '2026-11-04T04:33:00Z'
verified:
- by: agent:bb-executor
  at: "2026-12-17T23:30:00Z"
  commit: cd553e2a
- by: agent:bb-executor
  at: "2026-12-13T22:15:00Z"
  commit: 5a018240
- by: agent:flow-executor
  at: '2026-12-06T11:40:00Z'
  commit: 07a8a2fc
- by: agent:codex
  at: '2026-11-29T02:53:38.051053+00:00'
  commit: 4a66a64f
- by: agent:flow-executor
  at: '2026-11-17T05:50:00Z'
  commit: 5a833832
- by: agent:flow-executor
  at: '2026-11-13T20:35:00Z'
  commit: 54a5103d
- by: agent:flow-sync
  at: '2026-11-12T01:15:00Z'
  commit: c8722c76
- by: agent:codex
  at: '2026-11-08T18:27:30.456016Z'
  commit: 067fa901
sources:
- id: src-extensions-litestar-init-py
  resource: repo:src/py/vertebra/extensions/litestar/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/__init__.py)
- id: src-extensions-litestar-config-py
  resource: repo:src/py/vertebra/extensions/litestar/config.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/config.py)
- id: src-extensions-litestar-plugin-py
  resource: repo:src/py/vertebra/extensions/litestar/plugin.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/plugin.py)
- id: src-extensions-litestar-cli-py
  resource: repo:src/py/vertebra/cli/litestar.py
  title: Litestar run CLI command builder (src/py/vertebra/cli/litestar.py)
- id: src-extensions-litestar-router-py
  resource: repo:src/py/vertebra/extensions/litestar/router.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/router.py)
- id: src-extensions-litestar-offload-py
  resource: repo:src/py/vertebra/extensions/litestar/offload.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/offload.py)
- id: src-extensions-litestar-fastpath-py
  resource: repo:src/py/vertebra/extensions/litestar/fastpath.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/fastpath.py)
- id: src-extensions-litestar-direct-plan-py
  resource: repo:src/py/vertebra/extensions/litestar/fastpath.py::compile_direct_signature_plan
  title: Litestar direct signature plan compilation and execution (src/py/vertebra/extensions/litestar/fastpath.py)
- id: src-extensions-litestar-handlers-py
  resource: repo:src/py/vertebra/extensions/litestar/_handlers.py
  title: Litestar v2/v3 handler, layer, plugin, and codec introspection helpers (src/py/vertebra/extensions/litestar/_handlers.py)
- id: src-extensions-litestar-responses-py
  resource: repo:src/py/vertebra/extensions/litestar/_responses.py
  title: Litestar response serialization, pathsend, SSE offload, and upload cleanup (src/py/vertebra/extensions/litestar/_responses.py)
- id: src-extensions-litestar-channels-py
  resource: repo:src/py/vertebra/extensions/litestar/channels.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/channels.py)
- id: src-extensions-litestar-store-py
  resource: repo:src/py/vertebra/extensions/litestar/store.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/store.py)
- id: src-extensions-litestar-openapi-py
  resource: repo:src/py/vertebra/extensions/litestar/openapi.py
  title: Python implementation module (src/py/vertebra/extensions/litestar/openapi.py)
- id: src-extensions-starlette-init-py
  resource: repo:src/py/vertebra/extensions/starlette/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/starlette/__init__.py)
- id: src-extensions-starlette-mcp-py
  resource: repo:src/py/vertebra/extensions/web/asgi_mcp.py::mount_asgi_mcp_routes
  title: Shared ASGI MCP route mount for Starlette and FastAPI (src/py/vertebra/extensions/web/asgi_mcp.py)
- id: src-extensions-fastapi-init-py
  resource: repo:src/py/vertebra/extensions/fastapi/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/fastapi/__init__.py)
- id: src-extensions-flask-init-py
  resource: repo:src/py/vertebra/extensions/flask/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/flask/__init__.py)
- id: src-extensions-flask-mcp-py
  resource: repo:src/py/vertebra/extensions/flask/mcp.py
  title: Python implementation module (src/py/vertebra/extensions/flask/mcp.py)
- id: src-extensions-django-init-py
  resource: repo:src/py/vertebra/extensions/django/__init__.py
  title: Python implementation module (src/py/vertebra/extensions/django/__init__.py)
- id: src-extensions-django-plugin-py
  resource: repo:src/py/vertebra/extensions/django/plugin.py::VertebraPlugin
  title: Django VertebraPlugin allowlisting all 8 Vertebra database backends
- id: src-extensions-django-mcp-py
  resource: repo:src/py/vertebra/extensions/django/mcp.py
  title: Python implementation module (src/py/vertebra/extensions/django/mcp.py)
- id: src-agent-mcp-routes-py
  resource: repo:src/py/vertebra/agent/mcp/routes.py
  title: Shared ASGI and WSGI MCP route apps (src/py/vertebra/agent/mcp/routes.py)
- id: src-agent-mcp-service-py
  resource: repo:src/py/vertebra/agent/mcp/service.py
  title: Shared MCP JSON-RPC protocol core (src/py/vertebra/agent/mcp/service.py)
- id: src-agent-mcp-webmcp-py
  resource: repo:src/py/vertebra/agent/mcp/webmcp.py
  title: Browser WebMCP manifest builder (src/py/vertebra/agent/mcp/webmcp.py)
- id: src-server-channels-py
  resource: repo:src/py/vertebra/server/channels.py
  title: Engine-neutral channel fan-out and capability bridges
- id: src-server-offload-py
  resource: repo:src/py/vertebra/server/offload.py
  title: Framework-neutral offload plans and evaluators (src/py/vertebra/server/offload.py)
- id: src-server-routing-py
  resource: repo:src/py/vertebra/server/routing/paths.py
  title: Python implementation module (src/py/vertebra/server/routing/paths.py)
- id: src-server-fastpath-core-py
  resource: repo:src/py/vertebra/server/routing/compiled.py
  title: Shared RouteDispatchProvider registry and CompiledHandlerPlan compilation primitives
- id: src-server-fastpath-py
  resource: repo:src/py/vertebra/server/routing/direct.py
  title: Python implementation module (src/py/vertebra/server/routing/direct.py)
- id: src-extensions-django-storage-py
  resource: repo:src/py/vertebra/extensions/django/storage.py
  title: Deconstructible storage, storage-bound File, and migration serializers
- id: src-extensions-django-orm-py
  resource: repo:src/py/vertebra/extensions/django/orm.py
  title: Django ORMBridge vectorcall, Pydantic batching, and no_lazy_load guard (src/py/vertebra/extensions/django/orm.py)
- id: src-extensions-django-fastpath-py
  resource: repo:src/py/vertebra/extensions/django/fastpath.py
  title: Django fastpath DirectRouteDispatcher and CompiledRoute param_converters_map cache (src/py/vertebra/extensions/django/fastpath.py)
- id: src-extensions-django-cursor-py
  resource: repo:src/py/vertebra/extensions/django/db/backends/_cursor.py
  title: Slotted Django DB-API cursor wrappers and cached bind_named_args key tuples (src/py/vertebra/extensions/django/db/backends/_cursor.py)
- id: src-extensions-web-fastpath-base-py
  resource: repo:src/py/vertebra/extensions/web/fastpath_base.py
  title: Shared ASGI DirectRouteDispatcher skeleton and Starlette/FastAPI request helpers (src/py/vertebra/extensions/web/fastpath_base.py)
- id: src-extensions-web-wsgi-fastpath-py
  resource: repo:src/py/vertebra/extensions/web/wsgi_fastpath.py
  title: Shared WSGI/ASGI DirectRouteDispatcher skeleton for Flask and Django (src/py/vertebra/extensions/web/wsgi_fastpath.py)
- id: src-extensions-web-host-bind-py
  resource: repo:src/py/vertebra/extensions/web/host_bind.py
  title: Shared lazy host-base class binder (src/py/vertebra/extensions/web/host_bind.py)
- id: src-extensions-web-asgi-headers-py
  resource: repo:src/py/vertebra/extensions/web/asgi_headers.py
  title: Shared ASGI response header helpers (src/py/vertebra/extensions/web/asgi_headers.py)
- id: src-extensions-web-state-py
  resource: repo:src/py/vertebra/extensions/web/state.py
  title: Shared Starlette and FastAPI app.state, channels, and storage helpers (src/py/vertebra/extensions/web/state.py)
- id: src-extensions-web-offload-py
  resource: repo:src/py/vertebra/extensions/web/offload.py
  title: Shared ASGI middleware, static mount, and OpenAPI offload extraction (src/py/vertebra/extensions/web/offload.py)
- id: src-extensions-web-vite-py
  resource: repo:src/py/vertebra/extensions/web/vite.py
  title: Shared Vite and Inertia extension base for Starlette and FastAPI (src/py/vertebra/extensions/web/vite.py)
- id: src-extensions-web-docs-py
  resource: repo:src/py/vertebra/extensions/web/docs.py
  title: Shared Starlette and FastAPI OpenAPI/AsyncAPI docs portal route mounting (src/py/vertebra/extensions/web/docs.py)
---

# Framework Extensions: Litestar, Starlette, FastAPI, Flask, and Django

<!-- truth: start -->
- Host-framework extensions (`vertebra.extensions.{litestar,starlette,fastapi,flask,django}`) subclass authentic host base classes lazily via `vertebra.extensions.web.host_bind` (`AppConfig`, `BaseEmailBackend` with `suppress_send=False`, `BaseCache`, `litestar.stores.base.Store`, `litestar.channels.backends.base.ChannelsBackend`) with zero cross-extension imports and zero `ABC.register()` shims.
- Shared offload plans (`vertebra.server.offload`), routing (`routing/paths.py`), `RouteDispatchProvider` (`routing/compiled.py`), internal web helpers (`vertebra.extensions.web.{host_bind,asgi_headers,fastpath_base,wsgi_fastpath,state,offload,vite,docs}`), OpenAPI/Vite/storage/channels/security/ASGI-queue helpers (`vertebra.framework.*`), and `vertebra.cache` keep each host extension isolated to its own adapter.
- `RouteCompiler`, `OffloadPlan`, `DirectRouteDispatcher` (`AsgiDirectRouteBase` / `WsgiDirectRouteBase`), and `RouteDispatchProvider` compile framework routes into `matchit 0.9` tables, Rust CORS/compression/static offloads, and `CompiledHandlerPlan` C-API dispatch plans; Starlette and FastAPI `VertebraPlugin.init_app` wire lifespan and offload/fastpath ASGI middleware idempotently.
- `StoreQueueBackend` and `SharedQueueBackend` implement `litestar_queues.backends.base.BaseQueueBackend` over `AsyncQueueStore` and cross-process Rust `SharedQueue`; Starlette, FastAPI, Flask, and Django MCP adapters share `MCPCore`, while an explicitly configured upstream Litestar MCP plugin owns its endpoint and filtered catalog.
- `ObjectKVStore` and `ObjectStoreFileSystemAdapter` are lazy public Litestar exports backed by explicitly configured `AsyncObjectStore` [^src-extensions-litestar-store-py].
<!-- truth: end -->

Vertebra provides symmetric, zero-coupling extensions for **Litestar** (`vertebra.extensions.litestar`), **Starlette** (`vertebra.extensions.starlette`), **FastAPI** (`vertebra.extensions.fastapi`), **Flask** (`vertebra.extensions.flask`), and **Django** (`vertebra.extensions.django`). Each extension imports no sibling framework extension or `vertebra.extensions.alchemy`, guards host imports behind `TYPE_CHECKING` and `ensure_module`, routes offload specs through [`vertebra.server.offload`](../../../../../src/py/vertebra/server/offload.py)[^src-server-offload-py], routes path converter normalization through [`vertebra.server.routing.paths`](../../../../../src/py/vertebra/server/routing/paths.py)[^src-server-routing-py], is detected by a built-in `RouteDispatchProvider` in [`vertebra.server.routing.compiled`](../../../../../src/py/vertebra/server/routing/compiled.py)[^src-server-fastpath-core-py], and uses [`vertebra.server.routing.direct`](../../../../../src/py/vertebra/server/routing/direct.py)[^src-server-fastpath-py] for zero-closure C-API `send_raw_response` dispatch and automatic `App.mount("/prefix", sub_app)` fastpath stacking across all 6 frameworks. See [Framework Extension Limitations](../framework/framework-extension-limitations.md) for host extra and driver boundaries.

## 1. Litestar Integration (`vertebra.extensions.litestar`)

`ObjectKVStore(store, namespace=None)` accepts an existing `AsyncObjectStore`, a `StorageConfig`, or a nonempty URI; missing configuration raises `ImproperConfigurationError`. Both adapters share `_resolve_object_store`; existing MemoryStore defaults are independent. Store values always contain `b"VTBSTORE\x01"` plus centralized MessagePack `(expires_at_ms, payload)`. This envelope keeps TTLs persistent when Local storage strips custom metadata; expiring writes also carry `vertebra-expires-at-ms` attributes. Corrupt magic/version or typed payload decoding fails explicitly. Reads delete expired values, renewal affects only live entries already carrying expiry, and `expires_in` returns nonnegative whole seconds for live expiring values and `None` for missing, expired, or immortal entries.

`with_namespace` creates hierarchical children beneath `vertebra-store/`; each logical key is a `~`-prefixed UTF-8 hex segment. Paginated `delete_all` removes descendants while preserving sibling prefixes and unrelated objects. Native listed paths/cursors escape `~` to `%7E`; the adapter unquotes them before deletion and continuation reuse. Empty bytes are valid stored values. Both classes appear in module/package `__all__`, TYPE_CHECKING imports, and `_EXPORT_MAP` [^src-extensions-litestar-store-py].

`ObjectStoreFileSystemAdapter(store, base_path="")` exposes read-only virtual-root paths beneath a validated relative base prefix. Mount it with `create_static_files_router(path="/assets", directories=["/"], file_system=adapter, resolve_symlinks=False)`. `info` resolves metadata or populated directory prefixes and rejects parent/backslash traversal; `open(..., mode="rb")` returns the existing native async reader with async reads/context management and synchronous nonblocking seek/tell. Static GET/HEAD tests verify exact bytes, Content-Length, missing paths, and confinement. Range delivery uses a separate Litestar `Stream` handler that awaits `StreamingStorageResponse.from_async_store` before consuming `aiter_chunks`, copying status/headers and explicitly converting chunks to bytes at this response boundary. Static filesystem integration alone does not implement HTTP Range parsing. The [persistent TTL envelope decision](../../decisions/adr-005-persistent-object-store-ttl-envelopes.md) records the storage format and metadata trade-off.

- **[`VertebraPlugin`](../../../../../src/py/vertebra/extensions/litestar/plugin.py)[^src-extensions-litestar-plugin-py] & [`VertebraConfig`](../../../../../src/py/vertebra/extensions/litestar/config.py)[^src-extensions-litestar-config-py]**: Implements `InitPluginProtocol` and `CLIPluginProtocol`. During `on_app_init`, registers `app_config.state["vertebra_config"] = self._config` and `app_config.state["vertebra_plugin"] = self`, clears `app_config.compression_config = None` when `app_config.compression_config` uses `gzip`/`brotli`/`br`/`zstd`, `app_config.before_send` is empty, and `is_rust_offload_active()` holds, attaches explicit `mcp_config`/`a2a_config`/`agent_config` integrations (`app_config.state["litestar_mcp_plugin"]`, `app_config.state["litestar_a2a_plugin"]`, `AgentPlugin`) and runs `AutowirePlugin` once, swaps `ChannelsPlugin`'s `MemoryChannelsBackend` to Vertebra's `ChannelsBackend` when `VertebraConfig.swap_memory_channels` is enabled (`_swap_memory_channels`), sets `FASTPATH_ATTR` (`DirectRouteDispatcher`), and serializes `offload_middlewares(app_config, config=self._config, strip_python_middleware=False)` into `app_config.state["vertebra_offload_config_json"]`. During `on_cli_init(cli)`, replaces Litestar's `run` command on `LitestarGroup` via [`build_litestar_run_command`](../../../../../src/py/vertebra/cli/litestar.py)[^src-extensions-litestar-cli-py] so `litestar run` launches the native Vertebra supervisor with full support for standard `litestar run` flags and Vertebra runtime flags (`--workers`, `--topology`, `--threads`, `--loop`, `--drain-timeout`, `--jit` / `--no-jit`, `--no-banner`).
- **[`VertebraPlugin.ensure_finalized`](../../../../../src/py/vertebra/extensions/litestar/plugin.py) & [`enter_litestar_server_lifespan`](../../../../../src/py/vertebra/extensions/litestar/plugin.py)**: Idempotent post-`Litestar.__init__` hook invoked by `enter_litestar_server_lifespan`, `AsgiRunner`, `DirectRouteDispatcher.dispatch`, and `vertebra-http`'s `extract_offload_json_from_app` to swap in `MemoryStore` (`swap_response_cache_store`) when `VertebraConfig.swap_memory_response_cache` is enabled (default `False`), compile the finalized Litestar route table via `RouteCompiler`, extract `OffloadPlan` into `VERTEBRA_OFFLOAD_CONFIG`, compile `DirectRouteDispatcher`, and bind `app.state`.
- **[`RouteCompiler`](../../../../../src/py/vertebra/extensions/litestar/router.py)[^src-extensions-litestar-router-py] / [`RouterTable`](../../../../../src/py/vertebra/extensions/litestar/router.py)**: Introspects Litestar routes into [`ExtractedRoute`](../../../../../src/py/vertebra/extensions/litestar/router.py) items (`RouteCompiler.compile`, `RouteCompiler.extract_entries`, `extract_routes`, `extract_route_entries`) and rewrites `{param:type}` paths to `matchit 0.9` syntax (`normalize_path_for_matchit`, `convert_path_params`).
- **[`offload_middlewares`](../../../../../src/py/vertebra/extensions/litestar/offload.py)[^src-extensions-litestar-offload-py] / [`OffloadPlan`](../../../../../src/py/vertebra/extensions/litestar/offload.py)**: Extracts Litestar `CORSConfig`, `CompressionConfig`, static mounts (reading `_static_files_config` without triggering Litestar deprecation warnings), and `OpenAPIConfig` into frozen `CorsOffloadSpec`, `CompressionOffloadSpec`, `StaticMountOffloadSpec`, and `OpenApiOffloadSpec` descriptors (`to_server_config`, `to_server_config_json`).
- **[`DirectRouteDispatcher`](../../../../../src/py/vertebra/extensions/litestar/fastpath.py)[^src-extensions-litestar-fastpath-py] & [`CompiledRoute`](../../../../../src/py/vertebra/extensions/litestar/fastpath.py)**: Subclasses [`AsgiDirectRouteBase`](../../../../../src/py/vertebra/extensions/web/fastpath_base.py)[^src-extensions-web-fastpath-base-py] with a frozen `msgspec.Struct(gc=False, kw_only=True)` route table compiled by `compile_fastpath_routes` using shared [`CompiledHandlerPlan`](../../../../../src/py/vertebra/server/routing/compiled.py) and [`QueryParamSpec`](../../../../../src/py/vertebra/server/routing/compiled.py) primitives. [`compile_direct_signature_plan`](../../../../../src/py/vertebra/extensions/litestar/fastpath.py)[^src-extensions-litestar-direct-plan-py] unwraps Litestar 2.x/3.0 `FromPath[T]`, `FromQuery[T]`, and `JSONBody[T]` (`Annotated` markers) into zero-`Request` plans executed by `execute_direct_signature_plan` while falling back to `KwargsModel` for constrained `Parameter(gt=...)` / `FromHeader` / `FromCookie` markers. Handler, layer, and codec introspection lives in [`_handlers.py`](../../../../../src/py/vertebra/extensions/litestar/_handlers.py)[^src-extensions-litestar-handlers-py], while response serialization, `http.response.pathsend` checks (`can_pathsend_file_response`), SSE offload (`offload_sse_response`), and upload cleanup (`close_scope_upload_files`) live in [`_responses.py`](../../../../../src/py/vertebra/extensions/litestar/_responses.py)[^src-extensions-litestar-responses-py]. `DirectRouteDispatcher.dispatch` and `DirectRouteDispatcher.wrap_asgi` read bodies zero-copy via `AsgiScope.body_bytes()`, emit unary responses in 1 C-API call via `send.send_raw_response`, close unawaited `ASGIFileResponse.file_info` coroutines when intercepting `http.response.pathsend`, and route DI/DTO/`File`/`ServerSentEvent` handlers through [`dispatch_handler_direct`](../../../../../src/py/vertebra/extensions/litestar/fastpath.py).
- **[`ChannelsBackend` / `create_channels_plugin`](../../../../../src/py/vertebra/extensions/litestar/channels.py)[^src-extensions-litestar-channels-py]** & **[`ValkeyStore` / `RedisStore` / `MemoryStore`](../../../../../src/py/vertebra/extensions/litestar/store.py)[^src-extensions-litestar-store-py]**: `ChannelsBackend` subclasses [`ChannelBus`](../../../../../src/py/vertebra/server/channels.py)[^src-server-channels-py] and `litestar.channels.backends.base.ChannelsBackend` (`__getattr__`) across Memory, Valkey, Redis, PostgreSQL, and Oracle via `SyncNotificationSource` and `AsyncNotificationSource` with origin-node deduplication, bounded replay, `ChangeFeed` spill hydration, and shielded stream cleanup. `ValkeyStore`, `RedisStore`, and `MemoryStore` lazily subclass `litestar.stores.base.Store` over `AsyncCacheStore` (`_AsyncCacheStoreAdapter`), supporting RESP3 `CLIENT TRACKING` L1 invalidation, `key_prefix` isolation, `SCAN` + `UNLINK` deletion, and millisecond `PX` TTLs.

## 2. Starlette, FastAPI, Flask & Django Extensions

Shared internal host-extension helpers live under `vertebra.extensions.web`: [`AsgiDirectRouteBase`](../../../../../src/py/vertebra/extensions/web/fastpath_base.py)[^src-extensions-web-fastpath-base-py] (Litestar/Starlette/FastAPI), [`WsgiDirectRouteBase`](../../../../../src/py/vertebra/extensions/web/wsgi_fastpath.py)[^src-extensions-web-wsgi-fastpath-py] (Flask/Django), lazy host-base class binding in [`host_bind.py`](../../../../../src/py/vertebra/extensions/web/host_bind.py)[^src-extensions-web-host-bind-py], ASGI response header helpers in [`asgi_headers.py`](../../../../../src/py/vertebra/extensions/web/asgi_headers.py)[^src-extensions-web-asgi-headers-py], and Starlette/FastAPI state, offload, Vite, and docs helpers in [`state.py`](../../../../../src/py/vertebra/extensions/web/state.py)[^src-extensions-web-state-py], [`offload.py`](../../../../../src/py/vertebra/extensions/web/offload.py)[^src-extensions-web-offload-py], [`vite.py`](../../../../../src/py/vertebra/extensions/web/vite.py)[^src-extensions-web-vite-py], and [`docs.py`](../../../../../src/py/vertebra/extensions/web/docs.py)[^src-extensions-web-docs-py]. Starlette, FastAPI, Flask, and Django MCP adapters delegate protocol dispatch to [`MCPCore`](../../../../../src/py/vertebra/agent/mcp/service.py)[^src-agent-mcp-service-py], [`AsgiMCPApp`](../../../../../src/py/vertebra/agent/mcp/routes.py)[^src-agent-mcp-routes-py], [`WsgiMCPApp`](../../../../../src/py/vertebra/agent/mcp/routes.py), [`WebMCPConfig`](../../../../../src/py/vertebra/agent/mcp/webmcp.py)[^src-agent-mcp-webmcp-py], and [`build_webmcp_manifest`](../../../../../src/py/vertebra/agent/mcp/webmcp.py).

| Extension Package | Plugin & Config | Route Compiler & DirectRouteDispatcher | Ecosystem & Data Bridges |
|---|---|---|---|
| [`vertebra.extensions.starlette`](../../../../../src/py/vertebra/extensions/starlette/__init__.py)[^src-extensions-starlette-init-py] | `VertebraPlugin` (`init_app` idempotently wraps lifespan and registers offload/fastpath middleware), `VertebraConfig` | `RouteCompiler` (`Mount`/`Route`/`WebSocketRoute` -> `matchit 0.9`), `DirectRouteDispatcher` (`wrap_asgi_fastpath`, `send_raw_response`, inline `sync_to_thread=False` default, `msgspec.Struct`, `pydantic.BaseModel`, `@dataclass`, `@attrs.define`), `offload_middlewares` (`GZipMiddleware`, `CORSMiddleware`, `StaticFiles`) | `SyncStorageRegistry` / `AsyncStorageRegistry`, `CacheStore` (`ValkeyStore`/`RedisStore`), `ChannelsBackend`, `QueueService` (`attach_queue_service`, `queue_lifespan`), `JWTAuthBackend`, `RateLimitGuard`, `JWKSVerifier`, `OpenAPIConfig` (`mount_docs_routes`), [`ToolRegistry` (`mount_asgi_mcp_routes`)](../../../../../src/py/vertebra/extensions/web/asgi_mcp.py)[^src-extensions-starlette-mcp-py], `ViteBridge` |
| [`vertebra.extensions.fastapi`](../../../../../src/py/vertebra/extensions/fastapi/__init__.py)[^src-extensions-fastapi-init-py] | `VertebraPlugin` (`init_app` wraps lifespan, registers `FastAPIOffloadMiddleware`, and sets `JSONResponse`), `VertebraConfig` | `RouteCompiler` (`APIRoute`), `CompiledDependantPlan` (`compile_dependant_plan` topological DAG with `needs_request` tracking and `sync_to_thread=True` default), `DirectRouteDispatcher` (`wrap_asgi_fastpath`, `send_raw_response`, `sync_to_thread=True` default, `JSONResponse`, lazy `starlette.requests.Request` skipped when `needs_request=False`, `decode_pydantic_json` + `__pydantic_serializer__.to_json` / `decode_msgspec` C-API bypass) | `SyncStorageRegistry` / `AsyncStorageRegistry`, `CacheStore`, `ChannelsBackend`, `QueueService` (`attach_queue_service`, `queue_lifespan`), `JWTAuthBackend`, `RateLimitGuard`, `JWKSVerifier`, `OpenAPIConfig` (`mount_docs_routes`), `ToolRegistry` (`mount_mcp_routes`), `ViteBridge` |
| [`vertebra.extensions.flask`](../../../../../src/py/vertebra/extensions/flask/__init__.py)[^src-extensions-flask-init-py] | `VertebraPlugin`, `VertebraConfig` | `RouteCompiler` (Werkzeug `app.url_map.iter_rules()` -> `matchit 0.9`), `DirectRouteDispatcher` (`WsgiDirectRouteBase` for sync `def` WSGI and `async def` ASGI dispatch via `dispatch_async`, `wrap_asgi`, `wrap_wsgi`, and `_WsgiStartResponse.send_raw_response` over `WsgiInput.decode_msgspec` / `decode_pydantic_json`), `offload_middlewares` (`Flask-Compress`, `Flask-CORS`, `static_folder`) | `CacheBackend`, `FlaskCachingBackend` (`flask_caching.backends.base.BaseCache` over `SyncCacheStore`, prefix-scoped `clear()`, `_NONE_SENTINEL` for cached `None`), `SyncStorageRegistry` / `AsyncStorageRegistry`, `MailBackend` (`MailConfig`, `MailMessage`), `ChannelsBackend`, `QueueBackend` (`QueueService` + `Container.scope()`), `JWTAuthGuard`, `RateLimitGuard`, `JWKSVerifier`, `ViteBridge`, `OpenAPIConfig`, [`MCPConfig` / `ToolRegistry`](../../../../../src/py/vertebra/extensions/flask/mcp.py)[^src-extensions-flask-mcp-py] |
| [`vertebra.extensions.django`](../../../../../src/py/vertebra/extensions/django/__init__.py)[^src-extensions-django-init-py] | [`VertebraPlugin`](../../../../../src/py/vertebra/extensions/django/plugin.py)[^src-extensions-django-plugin-py], `VertebraConfig`, `VertebraAppConfig` (`django.apps.AppConfig` subclass, `name="vertebra.extensions.django"`, `label="vertebra_django"`, `ready()` instantiates `self.plugin` with `ROOT_URLCONF`) | `RouteCompiler` (`URLPattern` / `URLResolver`), [`DirectRouteDispatcher` / `CompiledRoute`](../../../../../src/py/vertebra/extensions/django/fastpath.py)[^src-extensions-django-fastpath-py] (`@vertebra_view`, pre-allocated stateless `StructuredView` instances, cached immutable `MappingProxyType` `CompiledRoute.param_converters_map`, sync `def` and `async def` views across `dispatch`, `dispatch_async`, `dispatch_wsgi` with `send_raw_response`, and `wrap_asgi`), `offload_middlewares` (`GZipMiddleware`, `CorsMiddleware`, `WhiteNoiseMiddleware`, `SecurityMiddleware`), [`ORMBridge`](../../../../../src/py/vertebra/extensions/django/orm.py)[^src-extensions-django-orm-py] (projected-dict C-API vectorcall, safe `@dataclass`/`@attrs.define` + `msgspec.Struct` vectorcall via `can_vectorcall_hydrate_schema`, cached `TypeAdapter(list[T])` Pydantic batching, and `no_lazy_load=True` `LazyLoadError` guard over `_state.fields_cache`, `_prefetched_objects_cache`, and deferred fields) | Native Django `6.0+` `vertebra.extensions.django.db.backends.{postgresql,mysql,sqlite3,oracle,duckdb,bigquery,spanner,mssql}` (all 8 self-contained `DatabaseWrapper` backends accepted by `VertebraPlugin` over `vertebra.db.dbapi` `SyncDBAPIModule` — including Spanner GoogleSQL and Spangres dialects — with zero `django-google-spanner`, `duckdb-engine`, `pyodbc`, `pymssql`, or `sys.modules` shims, plus slotted [`_FormatCursorWrapper`](../../../../../src/py/vertebra/extensions/django/db/backends/_cursor.py)[^src-extensions-django-cursor-py] / `_NamedFormatCursorWrapper` and `__slots__ = ()` cursor subclasses across MySQL, Oracle, DuckDB, BigQuery, Spanner/Spangres, and MSSQL with direct DB-API forwarding and `lru_cache`-backed `bind_named_args` key tuples), `ArrowQuerySet`, `CacheBackend` (`django.core.cache.backends.base.BaseCache` over `SyncCacheStore`/`AsyncCacheStore`), `TaskBackend(BaseTaskBackend)` (`enqueue`/`aenqueue`, `vertebra_worker` command with `Container.scope()`), distributed `ChannelLayer` (`ChannelBus`), `DjangoStorage`, `EmailBackend` (`django.core.mail.backends.base.BaseEmailBackend`, `suppress_send=False` default), `SecurityBridge`, `JWKSVerifier`, `TemplateBridge`, `ViteBridge`, `OpenAPIConfig`, [`MCPConfig` / `ToolRegistry`](../../../../../src/py/vertebra/extensions/django/mcp.py)[^src-extensions-django-mcp-py] |

`DjangoStorage` is a deconstructible Django `Storage` backend over an explicitly configured native store. Its storage-bound `File` reopens the qualified object and refreshes its size, including cached `FieldFile` reuse. `aopen` awaits metadata before constructing the synchronous reader so construction performs no synchronous storage I/O. Modification time comes from native metadata; creation/access timestamps raise `NotImplementedError` [^src-extensions-django-storage-py].

Migration serialization uses Django's public `MigrationWriter.register_serializer` for each provider configuration, preserving constructor fields and public `vertebra.storage` names. Live native handles are nonportable migration inputs. The binary `File` specialization exists only for typing; runtime annotations resolve without modifying Django classes [^src-extensions-django-storage-py].

## 3. First-Party Litestar Ecosystem Subpackages (`extensions/litestar/*`)

All `litestar-*` ecosystem integrations live under [`vertebra.extensions.litestar`](../../../../../src/py/vertebra/extensions/litestar/__init__.py)[^src-extensions-litestar-init-py].

| Subpackage | Canonical Helpers & Adapters | Upstream Integration |
|---|---|---|
| `queues` | `StoreQueueBackend`, `StoreQueueBackendConfig`, `SharedQueueBackend`, `SharedQueueBackendConfig`, `SharedExecutionBackend`, `DITaskDependencyProvider`, `create_store_queue_config()`, `create_shm_queue_config()`, `create_sqlspec_queue_config()` | Wraps `litestar_queues>=0.16.0` (`QueuePlugin`, `QueueConfig`, `BaseQueueBackend`, `queue_store_class`/`events_store_class`) with full `StoreQueueBackend` `BaseQueueBackend` parity (`enqueue_many(requests)`, worker-derived `lease_seconds`, cross-process `replace_payload` execution-ref and external-dispatch mutations, unified heartbeat-aware `requeue_stale_running`, uncapped `get_statistics` and `cancel_tasks`, single-batch `touch_heartbeats`, shared `_records.py` helpers, `cleanup_terminal`, `has_identity`, queue-scoped lookups), cross-process Rust `SharedQueue` in `SharedQueueBackend`, SQLSpec stores, and `Container.scope()` task DI. |
| `security` | `JWTAuthenticator`, `JWTAuthenticationMechanism`, `IngressIdentityMechanism`, `RateLimitGuard`, `create_jwt_authentication_mechanism()`, `create_ingress_identity_mechanism()`, `exempt_vertebra_routes()`, `configure_vertebra_exclusions()` | Wraps `litestar_security` (`SecurityPlugin`, `SecurityConfig`) with zero-copy bearer/ingress identity slots, `JWTAuthGuard` / `JWKSVerifier` JWT authentication, and Rust rate-limit guards. |
| `autowire` | `AutowireBridgeIntegration`, `create_autowire_plugin()`, `ensure_autowire_before_route_compiler()` | Wraps `litestar_autowire` with domain package scanning and route-compiler ordering. |
| `email` | `SESEmailBackend`, `SESEmailConfig` | Bridges `litestar_email` to Vertebra transactional SES email delivery. |
| `mcp` | `create_mcp_plugin()`, `create_shm_mcp_task_config()`, `JSONRPCFrameClassifier`, `ObjectStoreSkillSource`, `WellKnownAgentCardOffload` | Bridges `litestar_mcp>=0.22.0` (`LitestarMCP`, `LitestarA2A`) dual-mode delegation, well-known skill list merging, Rust JSON-RPC frame acceleration, SHM task backends, object-store skills, and cached `.well-known` discovery. |
| `vite` | `create_vite_plugin()`, `get_vertebra_client_path()`, `get_vertebra_client_vite_aliases()` | Bridges `litestar_vite` (`RuntimeConfig(executor="bun")`) with `vertebra-bundler` (Rolldown/Oxc) asset compilation, bundled `@vertebra/client` alias injection, and Inertia SSR. |
| [`openapi`](../../../../../src/py/vertebra/extensions/litestar/openapi.py)[^src-extensions-litestar-openapi-py] | `OpenAPIConfig`, `ScalarDocsConfig`, `SwaggerDocsConfig`, `RedocDocsConfig`, `ElementsDocsConfig`, `RapiDocDocsConfig`, `AsyncAPIDocsConfig`, `ScalarSpecSource`, `build_docs_route_handlers()` | Configurable multi-spec API documentation portal (Scalar default, Swagger UI, Redoc, Elements, RapiDoc, and AsyncAPI 3.0) over `vertebra.framework.openapi`. |
| `htmx` | `create_htmx_plugin()` | Configures `litestar_htmx` (`HTMXPlugin`, `HTMXConfig`) for server-rendered HTML applications. |
| `asyncapi` | `create_asyncapi_plugin()` | Configures `litestar_asyncapi` (`AsyncAPIPlugin`, `AsyncAPIConfig`) event documentation. |

## Litestar 3.0 dual-version support

The Litestar extension supports both Litestar 2.25 and Litestar 3.0.0b0 without eager `litestar` imports at module load time:

- `VertebraPlugin.__new__` checks `sys.modules` for `litestar.plugins` and returns a cached dynamic subclass combining `VertebraPlugin` with `InitPlugin` and `CLIPlugin` when already loaded (with a deferred `__class__` property handling instances constructed before `litestar` is imported), so constructing `VertebraPlugin()` never eagerly imports `litestar` while Litestar 3.0 `isinstance` checks in `PluginRegistry` still register `on_cli_init` and `server_lifespan` [^src-extensions-litestar-plugin-py].
- `ObjectStoreFileSystemAdapter.__new__` lazily subclasses `litestar.file_system.BaseFileSystem` when exposed, implements half-open `[start, end)` `read_bytes` and `iter` (`end=-1` through EOF), keeps `open` for 2.x, and returns both `is_symlink` and `islink` in `info` [^src-extensions-litestar-store-py].
- `fastpath.py` gates request DI context creation on `_injection_setup.needs_request_context`, invokes `_create_di_request_context` even when `app.dependency_context` is `None` (unless `app.dependency_registry` is present, raising `RuntimeError`), detects the 3.0 `_call_handler_function(request, seeds, handler_context)` signature at compile time, enters `_create_di_handler_context` when `fn_has_dependencies_to_resolve` or `guards_take_dependencies` holds, avoids duplicate `authorize_connection` calls (running `authorize_connection` inside `_call_v3_handler` after `handler_context` entry when `handler.guards` is empty), and resets `scope_state.handler_dependency_context` to `litestar.types.Empty` in `finally` [^src-extensions-litestar-fastpath-py].
- `fastpath.py` requires explicit `PathParameter` (`FromPath`) annotations for path segments on Litestar 3.0, leaves unmarked `data` as a query parameter on Litestar 3.0, handles `Annotated[T, BodyKwarg(...)]` across `JSONBody`, `RequestBody`, `MsgPackBody`, `MultipartBody`, and `URLEncodedBody`, and bails out to full Litestar dispatch for non-JSON bodies, `RawBody`, `SkipValidationMarker`, and handlers where `handler_has_dependencies_or_dto` sees `fn_has_dependencies_to_resolve` [^src-extensions-litestar-direct-plan-py][^src-extensions-litestar-handlers-py].
- `offload.py` skips static offloading for `str` `FileSystemRegistry` keys, unwraps `FsspecSyncWrapper` and `FsspecAsyncWrapper` via `wrapped_fs`, and propagates `allow_symlinks_outside_directory` to `StaticMountOffloadSpec.follow_symlinks` [^src-extensions-litestar-offload-py].
- `cli/litestar.py` sets `LITESTAR_DEBUG` and `LITESTAR_PDB` before invoking `raw_env()` instead of mutating read-only `app.debug` and `app.pdb_on_exception` [^src-extensions-litestar-cli-py].

## MCP and A2A ownership

Use `VertebraConfig.mcp_config` to register or reuse the upstream `LitestarMCP` plugin. Its actual configured path, route guards, dependency injection, and filters govern its endpoint. Vertebra's descriptor reflects that catalog. `ObjectStoreSkillSource` bounds manifest totals, verifies file digests, and invalidates the catalog on updates. Native `AgentPlugin` routes can coexist on distinct paths. The native A2A handler also mounts on Litestar with native Litestar SSE. An explicit `LitestarA2AMount` keeps upstream ownership for an application-provided SDK handler.

[^src-extensions-litestar-init-py]: `src/py/vertebra/extensions/litestar/__init__.py` — Python implementation module (src/py/vertebra/extensions/litestar/__init__.py).
[^src-extensions-litestar-config-py]: `src/py/vertebra/extensions/litestar/config.py` — Python implementation module (src/py/vertebra/extensions/litestar/config.py).
[^src-extensions-litestar-plugin-py]: `src/py/vertebra/extensions/litestar/plugin.py` — Python implementation module (src/py/vertebra/extensions/litestar/plugin.py).
[^src-extensions-litestar-cli-py]: `src/py/vertebra/cli/litestar.py` — Litestar `run` CLI command builder (`build_litestar_run_command`).
[^src-extensions-litestar-router-py]: `src/py/vertebra/extensions/litestar/router.py` — Python implementation module (src/py/vertebra/extensions/litestar/router.py).
[^src-extensions-litestar-offload-py]: `src/py/vertebra/extensions/litestar/offload.py` — Python implementation module (src/py/vertebra/extensions/litestar/offload.py).
[^src-extensions-litestar-fastpath-py]: `src/py/vertebra/extensions/litestar/fastpath.py` — Python implementation module (src/py/vertebra/extensions/litestar/fastpath.py).
[^src-extensions-litestar-direct-plan-py]: `src/py/vertebra/extensions/litestar/fastpath.py::compile_direct_signature_plan` — Litestar direct signature plan compilation and execution.
[^src-extensions-litestar-handlers-py]: `src/py/vertebra/extensions/litestar/_handlers.py` — Litestar v2/v3 handler, layer, plugin, and codec introspection helpers.
[^src-extensions-litestar-responses-py]: `src/py/vertebra/extensions/litestar/_responses.py` — Litestar response serialization, pathsend checks, SSE offload, and upload cleanup.
[^src-extensions-litestar-channels-py]: `src/py/vertebra/extensions/litestar/channels.py` — Python implementation module (src/py/vertebra/extensions/litestar/channels.py).
[^src-extensions-litestar-store-py]: `src/py/vertebra/extensions/litestar/store.py` — Python implementation module (src/py/vertebra/extensions/litestar/store.py).
[^src-extensions-litestar-openapi-py]: `src/py/vertebra/extensions/litestar/openapi.py` — Python implementation module (src/py/vertebra/extensions/litestar/openapi.py).
[^src-extensions-starlette-init-py]: `src/py/vertebra/extensions/starlette/__init__.py` — Python implementation module (src/py/vertebra/extensions/starlette/__init__.py).
[^src-extensions-starlette-mcp-py]: `src/py/vertebra/extensions/web/asgi_mcp.py::mount_asgi_mcp_routes` — Shared ASGI MCP route mount used by Starlette.
[^src-extensions-fastapi-init-py]: `src/py/vertebra/extensions/fastapi/__init__.py` — Python implementation module (src/py/vertebra/extensions/fastapi/__init__.py).
[^src-extensions-flask-init-py]: `src/py/vertebra/extensions/flask/__init__.py` — Python implementation module (src/py/vertebra/extensions/flask/__init__.py).
[^src-extensions-flask-mcp-py]: `src/py/vertebra/extensions/flask/mcp.py` — Python implementation module (src/py/vertebra/extensions/flask/mcp.py).
[^src-extensions-django-init-py]: `src/py/vertebra/extensions/django/__init__.py` — Python implementation module (src/py/vertebra/extensions/django/__init__.py).
[^src-extensions-django-plugin-py]: `src/py/vertebra/extensions/django/plugin.py::VertebraPlugin` — Django `VertebraPlugin` allowlisting all 8 Vertebra database backends.
[^src-extensions-django-mcp-py]: `src/py/vertebra/extensions/django/mcp.py` — Python implementation module (src/py/vertebra/extensions/django/mcp.py).
[^src-agent-mcp-routes-py]: `src/py/vertebra/agent/mcp/routes.py` — Shared ASGI and WSGI MCP route apps (src/py/vertebra/agent/mcp/routes.py).
[^src-agent-mcp-service-py]: `src/py/vertebra/agent/mcp/service.py` — Shared MCP JSON-RPC protocol core (src/py/vertebra/agent/mcp/service.py).
[^src-agent-mcp-webmcp-py]: `src/py/vertebra/agent/mcp/webmcp.py` — Browser WebMCP manifest builder (src/py/vertebra/agent/mcp/webmcp.py).
[^src-server-channels-py]: `src/py/vertebra/server/channels.py` — Engine-neutral channel fan-out, bounded replay, and capability stream bridges.
[^src-server-offload-py]: `src/py/vertebra/server/offload.py` — Framework-neutral offload plans and evaluators.
[^src-server-routing-py]: `src/py/vertebra/server/routing/paths.py` — Python implementation module (src/py/vertebra/server/routing/paths.py).
[^src-server-fastpath-core-py]: `src/py/vertebra/server/routing/compiled.py` — Shared RouteDispatchProvider registry and CompiledHandlerPlan compilation primitives.
[^src-server-fastpath-py]: `src/py/vertebra/server/routing/direct.py` — Python implementation module (src/py/vertebra/server/routing/direct.py).
[^src-extensions-django-storage-py]: `src/py/vertebra/extensions/django/storage.py` — Native Django storage and portable configuration serialization.
[^src-extensions-django-orm-py]: `src/py/vertebra/extensions/django/orm.py` — Django `ORMBridge` vectorcall, Pydantic batching, and `no_lazy_load` guard.
[^src-extensions-django-fastpath-py]: `src/py/vertebra/extensions/django/fastpath.py` — Django fastpath `DirectRouteDispatcher` and `CompiledRoute` `param_converters_map` cache.
[^src-extensions-django-cursor-py]: `src/py/vertebra/extensions/django/db/backends/_cursor.py` — Slotted Django DB-API cursor wrappers and cached `bind_named_args` key tuples.
[^src-extensions-web-fastpath-base-py]: `src/py/vertebra/extensions/web/fastpath_base.py` — Shared ASGI DirectRouteDispatcher skeleton (`AsgiDirectRouteBase`) and Starlette/FastAPI request helpers.
[^src-extensions-web-wsgi-fastpath-py]: `src/py/vertebra/extensions/web/wsgi_fastpath.py` — Shared WSGI/ASGI DirectRouteDispatcher skeleton (`WsgiDirectRouteBase`) for Flask and Django.
[^src-extensions-web-host-bind-py]: `src/py/vertebra/extensions/web/host_bind.py` — Shared lazy host-base class binder for optional web-framework extensions.
[^src-extensions-web-asgi-headers-py]: `src/py/vertebra/extensions/web/asgi_headers.py` — Shared ASGI response header helpers for Starlette and FastAPI offload middleware.
[^src-extensions-web-state-py]: `src/py/vertebra/extensions/web/state.py` — Shared Starlette and FastAPI `app.state`, channels, and storage helpers.
[^src-extensions-web-offload-py]: `src/py/vertebra/extensions/web/offload.py` — Shared ASGI middleware, static mount, and OpenAPI offload extraction helpers.
[^src-extensions-web-vite-py]: `src/py/vertebra/extensions/web/vite.py` — Shared Vite and Inertia extension base (`BaseViteExtension`) for Starlette and FastAPI.
[^src-extensions-web-docs-py]: `src/py/vertebra/extensions/web/docs.py` — Shared Starlette and FastAPI OpenAPI/AsyncAPI docs portal route mounting (`mount_starlette_docs_routes`).
