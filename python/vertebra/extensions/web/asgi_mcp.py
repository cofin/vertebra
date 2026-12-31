"""Shared ASGI MCP and browser WebMCP route mounter for FastAPI and Starlette."""

from typing import Any

from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.routes import AsgiMCPApp, MCPBindingsConfig, render_well_known_mcp_json
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.mcp.webmcp import WebMCPConfig, render_webmcp_manifest_json
from vertebra.agent.services import AgentServices
from vertebra.extensions.web.state import set_state_item
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "mount_asgi_mcp_routes",
    "mount_fastapi_mcp_routes",
)


def mount_asgi_mcp_routes(
    app: Any,
    *,
    registry: ToolRegistry | None = None,
    config: MCPConfig | None = None,
    webmcp_config: WebMCPConfig | None = None,
    skills: MCPSkillsConfig | SkillCatalog | None = None,
    bindings: MCPBindingsConfig | None = None,
    required_module: str | None = None,
    required_package: str | None = None,
) -> ToolRegistry:
    """Discover MCP decorators on ``app`` routes and mount ``AsgiMCPApp`` onto Starlette/FastAPI."""
    if required_module is not None:
        ensure_module(required_module, package=required_package or required_module)
    resolved_config = config if config is not None else MCPConfig(webmcp=webmcp_config)
    resolved_webmcp = webmcp_config if webmcp_config is not None else resolved_config.webmcp
    resolved_registry = registry if registry is not None else ToolRegistry()
    resolved_registry.discover_app_routes(app)

    resolved_skills = SkillCatalog.coerce(skills)
    core = MCPCore(config=resolved_config, registry=resolved_registry, skill_catalog=resolved_skills)
    core.validate()
    mcp_app = AsgiMCPApp(core, bindings=bindings)

    state = getattr(app, "state", None)
    if state is not None:
        set_state_item(state, "mcp_registry", resolved_registry)
        set_state_item(state, "mcp_core", core)
        set_state_item(state, "mcp_app", mcp_app)
    AgentServices.register(app, mcp=core)

    routes = getattr(app, "routes", None)
    if isinstance(routes, list):
        routing_mod = ensure_module("starlette.routing", package="starlette")
        responses_mod = ensure_module("starlette.responses", package="starlette")
        existing_paths = {getattr(r, "path", None) for r in routes}

        if resolved_config.path not in existing_paths:
            routes.append(
                routing_mod.Route(
                    resolved_config.path,
                    endpoint=mcp_app.handle_starlette_request,
                    methods=["POST", "GET", "DELETE", "OPTIONS"],
                    include_in_schema=False,
                )
            )
            existing_paths.add(resolved_config.path)

        for meta_path in mcp_app.metadata_paths():
            if meta_path not in existing_paths:
                routes.append(
                    routing_mod.Route(
                        meta_path,
                        endpoint=mcp_app.handle_starlette_request,
                        methods=["GET", "HEAD", "OPTIONS"],
                        include_in_schema=False,
                    )
                )
                existing_paths.add(meta_path)

        if resolved_config.expose_well_known and resolved_config.well_known_path not in existing_paths:
            skill_names = [s.name for s in resolved_skills.list_skills()] if resolved_skills is not None else None
            well_known_bytes = render_well_known_mcp_json(
                resolved_config,
                resolved_registry,
                skill_names=skill_names,
            )

            async def _serve_well_known(_request: Any) -> Any:
                return responses_mod.Response(content=well_known_bytes, media_type="application/json")

            routes.append(
                routing_mod.Route(
                    resolved_config.well_known_path,
                    endpoint=_serve_well_known,
                    methods=["GET"],
                    include_in_schema=False,
                )
            )
            existing_paths.add(resolved_config.well_known_path)

        if (
            resolved_webmcp is not None
            and resolved_webmcp.enabled
            and resolved_webmcp.manifest_path not in existing_paths
        ):
            manifest_bytes = render_webmcp_manifest_json(resolved_registry, config=resolved_webmcp).encode("utf-8")

            async def _serve_webmcp(_request: Any) -> Any:
                return responses_mod.Response(content=manifest_bytes, media_type="application/json")

            routes.append(
                routing_mod.Route(
                    resolved_webmcp.manifest_path,
                    endpoint=_serve_webmcp,
                    methods=["GET"],
                    include_in_schema=False,
                )
            )
    return resolved_registry


def mount_fastapi_mcp_routes(
    app: Any,
    *,
    registry: ToolRegistry | None = None,
    config: MCPConfig | None = None,
    webmcp_config: WebMCPConfig | None = None,
    skills: MCPSkillsConfig | SkillCatalog | None = None,
    bindings: MCPBindingsConfig | None = None,
) -> ToolRegistry:
    """Discover MCP decorators on FastAPI ``app`` routes and mount ``AsgiMCPApp``."""
    return mount_asgi_mcp_routes(
        app,
        registry=registry,
        config=config,
        webmcp_config=webmcp_config,
        skills=skills,
        bindings=bindings,
        required_module="fastapi",
        required_package="fastapi",
    )
