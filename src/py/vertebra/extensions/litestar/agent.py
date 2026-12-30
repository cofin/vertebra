"""Litestar host adapter for AgentPlugin mounting MCP, A2A, ACP, and Live endpoints."""

import contextlib
import re
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, cast

from vertebra.agent.a2a.routes import _REST_MOUNTS, _REST_V03_MOUNTS
from vertebra.agent.bots.router import BotRouter
from vertebra.agent.bots.types import BotAdapter
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import AgentContext, LoweredHeaders
from vertebra.agent.core.validation import match_allowed_host, origin_allowed
from vertebra.agent.plugin import AgentPlugin, register_host_adapter
from vertebra.agent.services import AgentServices
from vertebra.extensions.litestar.config import VertebraConfig
from vertebra.extensions.litestar.mcp import (
    bind_skill_sources,
    configure_app_mcp,
    mcp_descriptor_handler,
    normalized_path,
    route_paths,
)
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from litestar import Request as LitestarRequest
    from litestar import Response as LitestarResponse

    from vertebra.server.discovery import DiscoveryDocument

__all__ = ("on_litestar_app_init",)


def _scope_with_path(request: "LitestarRequest[Any, Any, Any]") -> Mapping[str, Any]:
    """Return ``request.scope`` with a non-empty ``path`` fallback when ``raw_path`` and ``path`` are empty."""
    scope = cast("Mapping[str, Any]", request.scope)
    if AgentContext._decode_raw_path(scope.get("raw_path")):
        return scope
    path = scope.get("path")
    if isinstance(path, str) and path:
        return scope
    url_path = getattr(getattr(request, "url", None), "path", None)
    if isinstance(url_path, str) and url_path:
        return {**scope, "path": url_path}
    return scope


def on_litestar_app_init(plugin: AgentPlugin, app_config: Any) -> Any:
    """Configure a Litestar ``AppConfig`` with agent services, DI providers, routes, and lifespans."""
    generation_options, service_tier = _sync_litestar_mcp_capabilities(plugin, app_config)

    if hasattr(app_config, "state"):
        AgentServices.register(
            app_config,
            mcp=plugin.mcp_service,
            a2a=plugin.a2a_service,
            acp=plugin.acp_service,
            runtime=plugin.runtime,
            bots=plugin.bots,
            bot_router=plugin.bot_router,
        )
        app_config.state["mcp_registry"] = plugin.mcp_registry
        app_config.state["mcp_service"] = plugin.mcp_service
        if plugin.mcp_server is not None:
            app_config.state["mcp_server"] = plugin.mcp_server
        app_config.state["skill_catalog"] = plugin.skill_catalog
        app_config.state["a2a_service"] = plugin.a2a_service
        if plugin.a2a_service is not None:
            app_config.state["a2a_file_uri_policy"] = plugin.a2a_service.config.file_uri_policy
        app_config.state["acp_service"] = plugin.acp_service
        app_config.state["live_bridge"] = plugin.live_bridge
        app_config.state["agent_runtime"] = plugin.runtime
        app_config.state["agent_observability"] = plugin.observability
        app_config.state["agent_chat_controller"] = plugin.chat_controller
        app_config.state["agent_hooks"] = plugin.runtime.hooks
        app_config.state["workflow_store"] = plugin.workflow_store
        app_config.state["workflow_engine"] = plugin.workflow_engine
        app_config.state["confirmation_store"] = plugin.confirmation_store
        app_config.state["agent_bots"] = plugin.bots
        app_config.state["agent_bot_router"] = plugin.bot_router
        if generation_options is not None:
            app_config.state["agent_generation_options"] = generation_options
        if service_tier is not None:
            app_config.state["agent_service_tier"] = service_tier

    if hasattr(app_config, "dependencies") and isinstance(app_config.dependencies, dict):
        di_mod = import_optional("litestar.di")
        provider_cls = getattr(di_mod, "Provider", None) if di_mod is not None else None
        provide_cls = getattr(di_mod, "Provide", None) if di_mod is not None else None
        if provider_cls is not None:
            dependency_scopes = getattr(app_config, "dependency_scopes", None)
            scope: Any = dependency_scopes[0] if dependency_scopes else "app"
            app_config.dependencies["mcp_registry"] = provider_cls(
                lambda: plugin.mcp_registry,
                key="mcp_registry",
                scope=scope,
                sync_to_thread=False,
            )
            app_config.dependencies["agent_runtime"] = provider_cls(
                lambda: plugin.runtime,
                key="agent_runtime",
                scope=scope,
                sync_to_thread=False,
            )
        elif provide_cls is not None:
            app_config.dependencies["mcp_registry"] = provide_cls(
                lambda: plugin.mcp_registry,
                sync_to_thread=False,
            )
            app_config.dependencies["agent_runtime"] = provide_cls(
                lambda: plugin.runtime,
                sync_to_thread=False,
            )
        else:
            app_config.dependencies["mcp_registry"] = lambda: plugin.mcp_registry
            app_config.dependencies["agent_runtime"] = lambda: plugin.runtime

    handlers = getattr(app_config, "route_handlers", None)
    if handlers is not None:
        for host_plugin in list(getattr(app_config, "plugins", None) or ()):
            settings = getattr(host_plugin, "config", None)
            if isinstance(settings, VertebraConfig) and settings.mcp_config is not None:
                configure_app_mcp(app_config, settings.mcp_config)
        if not _litestar_plugins(app_config, "LitestarMCP"):
            plugin._discover_handlers(handlers)
        if plugin.mcp_service is not None:
            plugin.mcp_service.validate()
        _mount_litestar_routes(plugin, handlers, app_config=app_config)

    startup = getattr(app_config, "on_startup", None)
    shutdown = getattr(app_config, "on_shutdown", None)
    if plugin.mcp_service is not None:
        if plugin.mcp_server is not None and plugin.mcp_server.has_lifespan:
            if isinstance(startup, list) and plugin.mcp_server.startup not in startup:
                startup.append(plugin.mcp_server.startup)
            if isinstance(shutdown, list) and plugin.mcp_server.shutdown not in shutdown:
                shutdown.append(plugin.mcp_server.shutdown)
        elif isinstance(shutdown, list) and plugin.mcp_service.aclose not in shutdown:
            shutdown.append(plugin.mcp_service.aclose)

    if plugin.bots and isinstance(startup, list) and plugin.start_bot_loops not in startup:
        startup.append(plugin.start_bot_loops)

    if isinstance(shutdown, list):
        if plugin.chat_controller.aclose not in shutdown:
            shutdown.append(plugin.chat_controller.aclose)
        if plugin.runtime.aclose not in shutdown:
            shutdown.append(plugin.runtime.aclose)
        if plugin.aclose not in shutdown:
            shutdown.append(plugin.aclose)

    return app_config


def _mount_litestar_routes(plugin: AgentPlugin, route_handlers: list[Any], *, app_config: Any = None) -> None:
    """Mount Litestar route handlers for MCP, A2A, ACP, and Gemini Live."""
    litestar_mod = import_optional("litestar")
    if litestar_mod is None:
        return
    get_fn = getattr(litestar_mod, "get", None)
    if get_fn is None:
        return

    occupied = route_paths(route_handlers)
    litestar_mcp_plugins = _litestar_plugins(app_config, "LitestarMCP")

    srv = plugin.mcp_service
    handler = plugin.mcp_http_handler
    if srv is not None and handler is not None:
        endpoint_path = normalized_path(srv.config.path)
        delegated = [
            mcp_plugin
            for mcp_plugin in litestar_mcp_plugins
            if normalized_path(mcp_plugin.config.base_path) == endpoint_path
        ]
        if len(delegated) > 1:
            raise ValueError(f"Multiple LitestarMCP plugins claim {endpoint_path}")
        upstream = delegated[0] if delegated else None
        if upstream is None and endpoint_path in occupied:
            raise ValueError(f"AgentPlugin MCP route conflicts with an existing Litestar route at {endpoint_path}")
        if upstream is not None:
            if handler.bindings.authorization is not None or handler.bindings.server_card is not None:
                raise ValueError(
                    "AgentPlugin MCP authorization and Server Card require ownership of the configured MCP route"
                )
            bind_skill_sources(upstream)

        def _litestar_document_response(
            document: "DiscoveryDocument", request: "LitestarRequest[Any, Any, Any]"
        ) -> "LitestarResponse[bytes]":
            status, headers, body = document.response(request.method, request.headers.get("if-none-match", ""))
            return cast(
                "LitestarResponse[bytes]",
                litestar_mod.Response(content=body, status_code=status, headers=headers),
            )

        def _litestar_mcp_metadata(
            request: "LitestarRequest[Any, Any, Any]",
        ) -> "LitestarResponse[bytes]":
            response = handler.metadata_response(
                request.method, request.url.path.rstrip("/"), request.headers.get("if-none-match", "")
            )
            return cast(
                "LitestarResponse[bytes]",
                litestar_mod.Response(content=response.body, status_code=response.status, headers=response.headers),
            )

        for path in handler.metadata_paths():
            if normalized_path(path) in occupied:
                raise ValueError("MCP metadata requires a distinct Litestar route")
            route_handlers.append(
                litestar_mod.route(
                    path,
                    http_method=["GET", "HEAD", "OPTIONS"],
                    include_in_schema=False,
                    opt={"exclude_from_auth": True},
                    sync_to_thread=False,
                    signature_namespace={
                        "LitestarRequest": litestar_mod.Request,
                        "LitestarResponse": litestar_mod.Response,
                    },
                )(_litestar_mcp_metadata)
            )
        descriptors = set(occupied)
        for mcp_plugin in litestar_mcp_plugins:
            descriptors.update(route_paths(getattr(mcp_plugin, "_dynamic_handlers", ())))
        well_known_already_mounted = normalized_path(srv.config.well_known_path) in descriptors
        if srv.config.expose_well_known and not well_known_already_mounted:

            def _litestar_mcp_well_known(
                request: "LitestarRequest[Any, Any, Any]",
            ) -> "LitestarResponse[bytes]":
                return _litestar_document_response(handler.well_known_document(), request)

            route_handlers.append(
                mcp_descriptor_handler(upstream, srv.config.well_known_path)
                if upstream is not None
                else get_fn(
                    srv.config.well_known_path,
                    include_in_schema=False,
                    opt={"exclude_from_auth": True},
                    sync_to_thread=False,
                    signature_namespace={
                        "LitestarRequest": litestar_mod.Request,
                        "LitestarResponse": litestar_mod.Response,
                    },
                )(_litestar_mcp_well_known)
            )

        if upstream is None:
            srv.require_python_streams()

            async def _litestar_mcp_endpoint(
                request: "LitestarRequest[Any, Any, Any]",
            ) -> "LitestarResponse[bytes] | Any":
                raw_headers = LoweredHeaders.from_pairs(request.headers.items())
                headers: dict[str, str] = dict(raw_headers)
                context = None
                if (
                    request.method != "OPTIONS"
                    and "host" not in raw_headers.duplicates
                    and match_allowed_host(raw_headers.get("host"), srv.config.allowed_hosts)
                    and "origin" not in raw_headers.duplicates
                    and origin_allowed(raw_headers.get("origin"), raw_headers.get("host"), srv.config.allowed_origins)
                ):
                    context = await handler.request_context(
                        _scope_with_path(request), headers, srv.config.identity_source or plugin.config.identity_source
                    )
                    if (
                        handler.bindings.authorization is not None
                        and len(request.headers.getall("authorization", [])) > 1
                    ):
                        raw_headers = LoweredHeaders.from_pairs(
                            (k, v) for k, v in request.headers.items() if k.lower() != "authorization"
                        )
                mcp_resp = await handler.dispatch(
                    request.method,
                    request.scope.get("path", srv.config.path),
                    raw_headers,
                    await request.body(),
                    context,
                )
                if mcp_resp.stream is not None:
                    response_mod = getattr(litestar_mod, "response", None) or import_optional("litestar.response")
                    stream_cls = getattr(response_mod, "Stream", None) if response_mod is not None else None
                    if stream_cls is not None:
                        stream = cast("AsyncIterator[bytes]", mcp_resp.stream)

                        async def _litestar_stream() -> AsyncIterator[bytes]:
                            try:
                                async for chunk in stream:
                                    yield chunk
                            finally:
                                await aclose_quietly(stream)

                        return stream_cls(
                            _litestar_stream(),
                            status_code=mcp_resp.status,
                            headers=mcp_resp.headers,
                            media_type=mcp_resp.headers.get("Content-Type")
                            or mcp_resp.headers.get("content-type", "text/event-stream"),
                        )
                return cast(
                    "LitestarResponse[bytes]",
                    litestar_mod.Response(
                        content=mcp_resp.body,
                        status_code=mcp_resp.status,
                        headers=mcp_resp.headers,
                        media_type=mcp_resp.headers.get("Content-Type")
                        or mcp_resp.headers.get("content-type", "application/json"),
                    ),
                )

            route_handlers.append(
                litestar_mod.route(
                    srv.config.path,
                    http_method=["POST", "GET", "DELETE", "OPTIONS"],
                    include_in_schema=False,
                    signature_namespace={
                        "LitestarRequest": litestar_mod.Request,
                        "LitestarResponse": litestar_mod.Response,
                    },
                )(_litestar_mcp_endpoint)
            )

        if (
            srv.config.webmcp is not None
            and srv.config.webmcp.enabled
            and normalized_path(srv.config.webmcp.manifest_path) not in occupied
        ):
            webmcp_cfg = srv.config.webmcp

            def _litestar_webmcp_well_known(
                request: "LitestarRequest[Any, Any, Any]",
            ) -> "LitestarResponse[bytes]":
                return _litestar_document_response(handler.webmcp_document(), request)

            route_handlers.append(
                get_fn(
                    webmcp_cfg.manifest_path,
                    include_in_schema=False,
                    opt={"exclude_from_auth": True},
                    sync_to_thread=False,
                    signature_namespace={
                        "LitestarRequest": litestar_mod.Request,
                        "LitestarResponse": litestar_mod.Response,
                    },
                )(_litestar_webmcp_well_known)
            )

    if plugin.a2a_service is not None:
        _mount_litestar_a2a(plugin, litestar_mod, app_config)

    if plugin.acp_service is not None and plugin.acp_mount is not None:
        asgi_decorator: Any = getattr(litestar_mod, "asgi", None)
        if asgi_decorator is not None and callable(asgi_decorator):
            acp_path = normalized_path(plugin.acp_service.config.path)
            if acp_path not in occupied:
                mount_callable = plugin.acp_mount

                async def _litestar_acp_asgi(scope: Any, receive: Any, send: Any) -> None:
                    await mount_callable(scope, receive, send)

                route_handlers.append(
                    cast("Any", asgi_decorator)(
                        acp_path,
                        is_mount=True,
                        copy_scope=True,
                        opt={"exclude_from_auth": True},
                    )(_litestar_acp_asgi)
                )
                shutdown = getattr(app_config, "on_shutdown", None)
                if isinstance(shutdown, list):
                    shutdown.append(plugin.acp_service.aclose)

    if plugin.live_bridge is not None:
        live_asgi_decorator: Any = getattr(litestar_mod, "asgi", None)
        if live_asgi_decorator is not None and callable(live_asgi_decorator):
            live_path = normalized_path(plugin.live_bridge.config.path)
            if live_path not in occupied:
                live_callable = plugin.live_bridge

                async def _litestar_live_asgi(scope: Any, receive: Any, send: Any) -> None:
                    await live_callable(scope, receive, send)

                route_handlers.append(
                    cast("Any", live_asgi_decorator)(
                        live_path,
                        is_mount=True,
                        copy_scope=True,
                        opt={"exclude_from_auth": True},
                    )(_litestar_live_asgi)
                )

    if plugin.bots and plugin.bot_router is not None:
        post_fn = getattr(litestar_mod, "post", None)
        if post_fn is not None:
            bot_router = plugin.bot_router
            for adapter in plugin.bots:
                bot_path = normalized_path(adapter.webhook_path)
                if bot_path in occupied:
                    raise ValueError(f"AgentPlugin bot route conflicts with an existing Litestar route at {bot_path}")
                occupied.add(bot_path)
                route_handlers.append(
                    post_fn(
                        adapter.webhook_path,
                        status_code=200,
                        include_in_schema=False,
                        opt={"exclude_from_auth": True},
                        signature_namespace={
                            "LitestarRequest": litestar_mod.Request,
                            "LitestarResponse": litestar_mod.Response,
                        },
                    )(_make_litestar_bot_handler(litestar_mod, adapter, bot_router))
                )


def _make_litestar_bot_handler(
    litestar_mod: Any,
    adapter: BotAdapter,
    bot_router: BotRouter,
) -> Callable[["LitestarRequest[Any, Any, Any]"], Awaitable["LitestarResponse[bytes]"]]:
    async def _litestar_bot_webhook(
        request: "LitestarRequest[Any, Any, Any]",
    ) -> "LitestarResponse[bytes]":
        headers = LoweredHeaders.from_pairs(request.headers.items())
        body = await request.body()
        resp = await adapter.handle_webhook(headers, body, bot_router)
        return cast(
            "LitestarResponse[bytes]",
            litestar_mod.Response(
                content=resp.body,
                status_code=resp.status_code,
                headers=dict(resp.headers),
            ),
        )

    return _litestar_bot_webhook


def _normalize_route_shape(path: str) -> str:
    """Normalize path-parameter placeholders for route collision checks."""
    return re.sub(r"\{[^{}]+\}", "{}", path)


def _mount_litestar_a2a(plugin: AgentPlugin, litestar: Any, app_config: Any) -> None:
    """Mount A2A endpoints and agent card routes on a Litestar ``AppConfig``."""
    service = plugin.a2a_service
    if service is None:
        return
    bindings = plugin.config.a2a_bindings
    if bindings is not None and bindings.grpc_ingress:
        raise ValueError(
            "grpc_ingress needs the native route table, which the Litestar mount does not have; "
            "serve A2A gRPC with register_a2a_grpc on your own grpc.aio.Server"
        )
    handler = plugin._build_a2a_handler(service)
    card_path = normalized_path(handler.config.agent_card_path)
    if "{" in card_path or "}" in card_path:
        raise ValueError("The A2A Agent Card requires a static Litestar route")
    route_methods: dict[str, list[str]] = {}
    for method, path in handler.route_bindings():
        route_methods.setdefault(re.sub(r"\{([^{}]+)\}", r"{\1:str}", path), []).append(method)
    if any(method not in ("GET", "OPTIONS") for method in route_methods[card_path]):
        raise ValueError("The Litestar A2A Agent Card requires a separate route")
    occupied = route_paths(app_config.route_handlers)
    policy = service.config.file_uri_policy
    for host_plugin in _litestar_plugins(app_config, "LitestarA2A"):
        config = host_plugin.config
        if policy is not None:
            for target in (host_plugin, config):
                if hasattr(target, "file_uri_policy") and getattr(target, "file_uri_policy", None) is None:
                    with contextlib.suppress(AttributeError, TypeError):
                        target.file_uri_policy = policy
        host_path = normalized_path(config.path)
        occupied.update((host_path, normalized_path(config.agent_card_path)))
        occupied.update(route_paths(getattr(host_plugin, "_dynamic_handlers", ()) or ()))
        if config.enable_http_json:
            host_prefix = host_path.rstrip("/")
            occupied.update(f"{host_prefix}{subpath}" for _, subpath in _REST_MOUNTS)
            occupied.update(f"{host_prefix}/{{tenant}}{subpath}" for _, subpath in _REST_MOUNTS)
            occupied.update(f"{host_prefix}{subpath}" for _, subpath in _REST_V03_MOUNTS)
            if (
                handler.bindings is not None
                and handler.bindings.http_json_path
                and normalized_path(handler.bindings.http_json_path) == host_path
            ):
                raise ValueError(f"Multiple A2A HTTP+JSON bindings claim {config.path}")
    occupied_shapes = {_normalize_route_shape(path) for path in occupied}
    collisions = sorted(path for path in route_methods if _normalize_route_shape(path) in occupied_shapes)
    if collisions:
        raise ValueError(f"A2A route collision: {', '.join(collisions)}")
    plugin.a2a_http_handler = handler
    service.require_python_streams()
    response_module = ensure_module("litestar.response", package="litestar")
    background = ensure_module("litestar.background_tasks", package="litestar")

    async def endpoint(request: "LitestarRequest[Any, Any, Any]") -> "LitestarResponse[bytes] | Any":
        scope = _scope_with_path(request)
        path = str(scope.get("path", "") or getattr(getattr(request, "url", None), "path", ""))
        pairs = list(request.headers.items())
        if request.scope.get("scheme") == "https" and not any(name.lower() == "x-forwarded-proto" for name, _ in pairs):
            pairs.append(("x-forwarded-proto", "https"))
        headers = LoweredHeaders.from_pairs(pairs)
        for ext_key in ("a2a-extensions", "x-a2a-extensions"):
            if ext_key in headers.duplicates:
                headers[ext_key] = ", ".join(value for name, value in pairs if name.lower() == ext_key)
        context = None
        if request.method != "OPTIONS" and normalized_path(path) != card_path:
            context = await handler.request_context(scope, headers, plugin.config.identity_source)
        status, response_headers, payload = await handler.dispatch(
            request.method, path, headers, await request.body(), context, query=request.url.query
        )
        if isinstance(payload, bytes):
            return litestar.Response(content=payload, status_code=status, headers=response_headers)
        body = cast("AsyncGenerator[bytes]", payload)

        async def close() -> None:
            await shield_cleanup(body.aclose())

        async def stream() -> AsyncIterator[bytes]:
            try:
                async for chunk in body:
                    yield chunk
            finally:
                await close()

        return response_module.Stream(
            stream(),
            status_code=status,
            headers=response_headers,
            media_type="text/event-stream",
            background=background.BackgroundTask(close),
        )

    for path, methods in route_methods.items():
        app_config.route_handlers.append(
            litestar.route(
                path,
                http_method=methods,
                status_code=200,
                include_in_schema=False,
                opt={"exclude_from_auth": True, **handler.config.agent_card_route_opt} if path == card_path else {},
                signature_namespace={"LitestarRequest": litestar.Request, "LitestarResponse": litestar.Response},
            )(endpoint)
        )
    shutdown = getattr(app_config, "on_shutdown", None)
    if isinstance(shutdown, list):
        shutdown.append(service.aclose)


def _litestar_plugins(app_config: Any, name: str) -> list[Any]:
    """Return plugins attached to ``app_config`` whose MRO includes ``litestar_mcp.*.<name>``."""
    return [
        host_plugin
        for host_plugin in getattr(app_config, "plugins", None) or ()
        if any(cls.__name__ == name and cls.__module__.startswith("litestar_mcp.") for cls in type(host_plugin).__mro__)
    ]


def _litestar_mcp_any_plugins(app_config: Any) -> list[Any]:
    """Return all attached plugins originating from ``litestar_mcp``."""
    return [
        host_plugin
        for host_plugin in getattr(app_config, "plugins", None) or ()
        if any(cls.__module__.startswith("litestar_mcp.") for cls in type(host_plugin).__mro__)
    ]


def _probe_targets(root: Any) -> tuple[Any, ...]:
    targets = [root]
    for attr in ("config", "runtime"):
        nested = getattr(root, attr, None)
        if nested is not None:
            targets.append(nested)
    return tuple(targets)


def _sync_litestar_mcp_capabilities(plugin: AgentPlugin, app_config: Any) -> tuple[Any, Any]:
    """Defensively duck-type and forward hooks, generation_options, and service_tier with litestar-mcp."""
    mcp_plugins = _litestar_mcp_any_plugins(app_config)
    merged_hooks = list(plugin.runtime.hooks)
    plugin_targets: tuple[Any, ...] = (plugin, plugin.config, plugin.runtime, plugin.chat_controller)

    generation_options: Any = None
    service_tier: Any = None
    for target in plugin_targets:
        if generation_options is None:
            generation_options = getattr(target, "generation_options", None)
        if service_tier is None:
            service_tier = getattr(target, "service_tier", None)

    mcp_targets: list[Any] = []
    for mcp_plugin in mcp_plugins:
        for target in _probe_targets(mcp_plugin):
            mcp_targets.append(target)
            raw_hooks = getattr(target, "hooks", None)
            if isinstance(raw_hooks, Iterable) and not isinstance(raw_hooks, (str, bytes)):
                for hook in raw_hooks:
                    if hook not in merged_hooks:
                        merged_hooks.append(hook)
            if generation_options is None:
                generation_options = getattr(target, "generation_options", None)
            if service_tier is None:
                service_tier = getattr(target, "service_tier", None)

    if len(merged_hooks) != len(plugin.runtime.hooks):
        plugin.runtime.hooks = tuple(merged_hooks)

    if plugin.runtime.hooks:
        for target in mcp_targets:
            register_fn = getattr(target, "add_hook", None) or getattr(target, "register_hook", None)
            if callable(register_fn):
                existing = getattr(target, "hooks", None)
                existing_list = (
                    list(existing) if isinstance(existing, Iterable) and not isinstance(existing, (str, bytes)) else []
                )
                for hook in plugin.runtime.hooks:
                    if hook not in existing_list:
                        with contextlib.suppress(AttributeError, TypeError):
                            register_fn(hook)
                continue
            current_hooks = getattr(target, "hooks", None)
            if isinstance(current_hooks, list):
                for hook in plugin.runtime.hooks:
                    if hook not in current_hooks:
                        current_hooks.append(hook)
            elif hasattr(target, "hooks"):
                with contextlib.suppress(AttributeError, TypeError):
                    target.hooks = plugin.runtime.hooks

    if generation_options is not None:
        for target in (*plugin_targets, *mcp_targets):
            if hasattr(target, "generation_options") and getattr(target, "generation_options", None) is None:
                with contextlib.suppress(AttributeError, TypeError):
                    target.generation_options = generation_options

    if service_tier is not None:
        for target in (*plugin_targets, *mcp_targets):
            if hasattr(target, "service_tier") and getattr(target, "service_tier", None) is None:
                with contextlib.suppress(AttributeError, TypeError):
                    target.service_tier = service_tier

    return generation_options, service_tier


register_host_adapter("litestar", on_litestar_app_init)
