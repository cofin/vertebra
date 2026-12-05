"""Route-annotation/controller-driven MCP and browser WebMCP integration for FastAPI."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from vertebra.agent.mcp.controllers import (
    PromptController,
    SkillController,
    mcp_prompt,
    mcp_resource,
    mcp_tool,
)
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.routes import AsgiMCPApp, render_well_known_mcp_json
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.mcp.webmcp import (
    WebMCPConfig,
    WebMCPManifest,
    WebMCPToolDescriptor,
    build_webmcp_manifest,
    render_webmcp_manifest_json,
)
from vertebra.utils.module_loader import ensure_module, import_optional

__all__ = (
    "AsgiMCPApp",
    "MCPConfig",
    "MCPCore",
    "PromptController",
    "SkillController",
    "ToolRegistry",
    "WebMCPConfig",
    "WebMCPManifest",
    "WebMCPToolDescriptor",
    "build_webmcp_manifest",
    "mcp_prompt",
    "mcp_resource",
    "mcp_tool",
    "mount_mcp_routes",
    "render_webmcp_manifest_json",
)


def mount_mcp_routes(
    app: Any,
    *,
    registry: ToolRegistry | None = None,
    config: MCPConfig | None = None,
    webmcp_config: WebMCPConfig | None = None,
    skills: MCPSkillsConfig | SkillCatalog | None = None,
) -> ToolRegistry:
    """Discover @mcp_tool/@mcp_resource/@mcp_prompt on ``app`` routes and mount shared AsgiMCPApp."""
    ensure_module("fastapi", package="fastapi")
    resolved_config = config or MCPConfig(webmcp=webmcp_config)
    resolved_webmcp = webmcp_config or (
        resolved_config.webmcp if isinstance(resolved_config.webmcp, WebMCPConfig) else None
    )
    resolved_registry = registry if isinstance(registry, ToolRegistry) else ToolRegistry()
    resolved_registry.discover_app_routes(app)

    resolved_skills = SkillCatalog.coerce(skills)
    core = MCPCore(config=resolved_config, registry=resolved_registry, skill_catalog=resolved_skills)
    core.validate()
    mcp_app = AsgiMCPApp(core)

    state = getattr(app, "state", None)
    if state is not None:
        if isinstance(state, dict):
            state["mcp_registry"] = resolved_registry
            state["mcp_core"] = core
            state["mcp_app"] = mcp_app
        else:
            state.mcp_registry = resolved_registry
            state.mcp_core = core
            state.mcp_app = mcp_app

    routes = getattr(app, "routes", None)
    if isinstance(routes, list):
        routing_mod = import_optional("starlette.routing")
        responses_mod = import_optional("starlette.responses")
        existing_paths = {getattr(r, "path", None) for r in routes}

        if resolved_config.path not in existing_paths:
            if routing_mod is not None and hasattr(routing_mod, "Route"):
                routes.append(
                    routing_mod.Route(
                        resolved_config.path,
                        endpoint=mcp_app.handle_starlette_request,
                        methods=["POST", "GET", "OPTIONS"],
                        include_in_schema=False,
                    )
                )
            else:
                routes.append(
                    SimpleNamespace(
                        path=resolved_config.path,
                        endpoint=mcp_app.handle_starlette_request,
                        methods=["POST", "GET", "OPTIONS"],
                        name="_vertebra_mcp_endpoint",
                    )
                )

        if resolved_config.expose_well_known and resolved_config.well_known_path not in existing_paths:
            skill_names = [s.name for s in resolved_skills.list_skills()] if resolved_skills is not None else None
            raw_well_known = render_well_known_mcp_json(
                resolved_config,
                resolved_registry,
                skill_names=skill_names,
            )
            well_known_bytes = raw_well_known if isinstance(raw_well_known, bytes) else raw_well_known.encode("utf-8")

            async def _serve_well_known(_request: Any) -> Any:
                if responses_mod is not None and hasattr(responses_mod, "Response"):
                    return responses_mod.Response(content=well_known_bytes, media_type="application/json")
                return well_known_bytes

            if routing_mod is not None and hasattr(routing_mod, "Route"):
                routes.append(
                    routing_mod.Route(
                        resolved_config.well_known_path,
                        endpoint=_serve_well_known,
                        methods=["GET"],
                        include_in_schema=False,
                    )
                )
            else:
                routes.append(
                    SimpleNamespace(
                        path=resolved_config.well_known_path,
                        endpoint=_serve_well_known,
                        methods=["GET"],
                        name="_vertebra_mcp_well_known",
                    )
                )

        if (
            resolved_webmcp is not None
            and resolved_webmcp.enabled
            and resolved_webmcp.manifest_path not in existing_paths
        ):
            raw_manifest = render_webmcp_manifest_json(resolved_registry, config=resolved_webmcp)
            manifest_bytes = raw_manifest if isinstance(raw_manifest, bytes) else raw_manifest.encode("utf-8")

            async def _serve_webmcp(_request: Any) -> Any:
                if responses_mod is not None and hasattr(responses_mod, "Response"):
                    return responses_mod.Response(content=manifest_bytes, media_type="application/json")
                return manifest_bytes

            if routing_mod is not None and hasattr(routing_mod, "Route"):
                routes.append(
                    routing_mod.Route(
                        resolved_webmcp.manifest_path,
                        endpoint=_serve_webmcp,
                        methods=["GET"],
                        include_in_schema=False,
                    )
                )
            else:
                routes.append(
                    SimpleNamespace(
                        path=resolved_webmcp.manifest_path,
                        endpoint=_serve_webmcp,
                        methods=["GET"],
                        name="_vertebra_webmcp_manifest",
                    )
                )
    return resolved_registry
