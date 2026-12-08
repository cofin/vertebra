"""Litestar MCP factory and discovery using the upstream filtered catalog."""

from __future__ import annotations

import re
from importlib.metadata import version
from typing import TYPE_CHECKING, Any, Literal, cast

from vertebra.agent.mcp.models import MCPConfig as VertebraMCPConfig
from vertebra.agent.mcp.routes import build_well_known_mcp_document
from vertebra.extensions.litestar.mcp.skills import ObjectStoreSkillSource
from vertebra.extensions.litestar.mcp.tasks import create_shm_mcp_task_config
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable

    from litestar import Request
    from litestar_mcp import LitestarMCP, MCPConfig
    from litestar_mcp.mcp.tasks import MCPTaskExecutor

__all__ = ["create_mcp_plugin"]


def create_mcp_plugin(
    config: MCPConfig | None = None,
    *,
    name: str = "Vertebra MCP API",
    enable_tasks: bool = True,
    task_executor: MCPTaskExecutor | Literal["in_process"] | bool | None = None,
    registry: Any | None = None,
    expose_well_known: bool = True,
    well_known_path: str = "/.well-known/mcp.json",
    **kwargs: Any,
) -> LitestarMCP:
    """Create an upstream LitestarMCP plugin with optional Vertebra task and discovery support.

    The registry argument is retained for callers of the prior factory signature.
    The published catalog follows the upstream MCP plugin's route registration.
    """
    del registry
    module = ensure_module("litestar_mcp", package="litestar-mcp")
    supported = getattr(module, "SUPPORTED_PROTOCOL_VERSIONS", ())
    installed = re.match(r"(\d+)\.(\d+)\.(\d+)(?:[.+]|$)", version("litestar-mcp"))
    if (
        installed is None
        or tuple(map(int, installed.groups())) < (0, 22, 0)
        or not {
            "2026-07-28",
            "2025-11-25",
        }.issubset(supported)
    ):
        raise MissingDependencyError("litestar-mcp", install_package="litestar-mcp>=0.22.0")
    if config is not None and task_executor is not None:
        msg = "Cannot pass both config and task_executor to create_mcp_plugin"
        raise ValueError(msg)
    resolved = (
        config
        if config is not None
        else module.MCPConfig(
            name=name,
            tasks=create_shm_mcp_task_config(executor=task_executor) if enable_tasks else False,
            **kwargs,
        )
    )
    plugin = cast("LitestarMCP", module.LitestarMCP(resolved))
    bind_skill_sources(plugin)
    if expose_well_known:
        plugin.register_dynamic_handler(mcp_descriptor_handler(plugin, well_known_path))
    return plugin


def normalized_path(path: str) -> str:
    """Normalize the leading and trailing slashes used by Litestar route ownership."""
    return "/" + path.strip("/")


def route_paths(handlers: Iterable[Any]) -> set[str]:
    """Resolve effective paths using Litestar's router without changing original ownership."""
    litestar = ensure_module("litestar", package="litestar")
    paths: set[str] = set()
    for handler in handlers:
        if isinstance(handler, litestar.Router):
            paths.update(normalized_path(route.path) for route in handler.routes)
        elif isinstance(handler, type) and issubclass(handler, litestar.Controller):
            owner = litestar.Router(path="/", route_handlers=[])
            paths.update(normalized_path(route.path) for route in handler(owner=owner).as_router().routes)
        else:
            paths.update(normalized_path(path) for path in getattr(handler, "paths", ()) or ())
    return paths


def configure_app_mcp(app_config: Any, config: MCPConfig) -> LitestarMCP:
    """Resolve one upstream MCP owner before either plugin installs its routes."""
    module = ensure_module("litestar_mcp", package="litestar-mcp")
    endpoint = normalized_path(config.base_path)
    plugins = app_config.plugins
    existing = [plugin for plugin in plugins if isinstance(plugin, module.LitestarMCP)]
    if existing:
        if len(existing) != 1 or existing[0].config != config:
            raise ValueError("A Litestar app supports one configured upstream MCP plugin")
        plugin = cast("LitestarMCP", existing[0])
        bind_skill_sources(plugin)
        discovery_path = "/.well-known/mcp.json"
        if discovery_path not in route_paths(app_config.route_handlers) | route_paths(plugin._dynamic_handlers):
            app_config.route_handlers.append(mcp_descriptor_handler(plugin, discovery_path))
    else:
        occupied = route_paths(app_config.route_handlers)
        if endpoint in occupied:
            raise ValueError(f"LitestarMCP route conflicts with an existing Litestar route at {endpoint}")
        plugin = create_mcp_plugin(config, expose_well_known="/.well-known/mcp.json" not in occupied)
        plugins.append(plugin)
    app_config.state["litestar_mcp_plugin"] = plugin
    return plugin


def bind_skill_sources(plugin: LitestarMCP) -> None:
    """Connect storage-backed skill updates to the effective upstream catalog."""
    catalog = plugin.skill_catalog
    if catalog is not None:
        for source in catalog.sources:
            if isinstance(source, ObjectStoreSkillSource):
                source.bind_catalog(catalog)


def mcp_descriptor_handler(plugin: LitestarMCP, path: str) -> Any:
    """Create a descriptor honoring the actual endpoint's filters and request context."""
    litestar = ensure_module("litestar", package="litestar")
    service = ensure_module("litestar_mcp.mcp.service", package="litestar-mcp")
    config = plugin.config
    opt = dict(config.route_opt or {})
    if config.auth is not None:
        opt["auth"] = config.auth
    elif not config.guards and "auth" not in opt:
        opt.setdefault("exclude_from_auth", True)

    async def descriptor(request: Request[Any, Any, Any]) -> dict[str, Any]:
        upstream = service.MCPHandlerService(
            config=config,
            discovered_tools=plugin.discovered_tools,
            discovered_resources=plugin.discovered_resources,
            discovered_prompts=plugin.discovered_prompts,
            app_ref=request.app,
            registry=plugin.registry,
            skill_catalog=plugin.skill_catalog,
        )
        tools = upstream.build_tool_entries(include_app_only=not config.filter_app_only_tools)
        skills: list[str] = []
        if plugin.skill_catalog is not None:
            context = service.MCPRequestContext(client_id="discovery", owner_id=None, request=request)
            params: dict[str, Any] = {}
            while True:
                page = await upstream.skills_list(params, context)
                skills.extend(entry["frontmatter"]["name"] for entry in page["skills"])
                cursor = page.get("nextCursor")
                if cursor is None:
                    break
                params["cursor"] = cursor
        openapi = request.app.openapi_config
        return build_well_known_mcp_document(
            VertebraMCPConfig(
                server_name=config.name or (openapi.title if openapi is not None else "Litestar MCP Server"),
                server_version=openapi.version if openapi is not None else "1.0.0",
                path=normalized_path(config.base_path),
                well_known_path=path,
            ),
            tool_names=(entry["name"] for entry in tools),
            skill_names=skills,
        )

    return litestar.get(
        path,
        include_in_schema=False,
        guards=config.guards,
        opt=opt,
        signature_namespace={"Request": litestar.Request},
    )(descriptor)
