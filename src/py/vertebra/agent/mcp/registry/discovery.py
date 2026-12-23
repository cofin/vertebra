"""Discovery of MCP capabilities on controllers, routes, and applications."""

from collections.abc import Collection, Iterable, Mapping
from typing import TYPE_CHECKING, Any, cast

from vertebra.agent.core.schema import Tool, strip_docstring_sections
from vertebra.agent.mcp.models import PromptEntry, ResourceEntry, ResourceTemplateEntry, coerce_mcp_icons
from vertebra.agent.mcp.registry.helpers import (
    _extract_component_tags,
    _merge_annotations,
    infer_http_method_annotations,
)
from vertebra.agent.mcp.transforms import coerce_tags

if TYPE_CHECKING:
    from vertebra.agent.mcp.registry.core import ToolRegistry

__all__ = (
    "discover_app_routes_into",
    "register_controller_into",
    "register_route_handler_into",
    "register_routes_recursive",
)


def register_controller_into(registry: "ToolRegistry", controller: Any) -> None:
    """Discover and register all tools, prompts, and resources from a controller."""
    inst = controller() if isinstance(controller, type) else controller
    raw_ctrl_tags = getattr(inst, "tags", None)
    ctrl_tags = (
        coerce_tags(raw_ctrl_tags)
        if isinstance(raw_ctrl_tags, Collection) and not isinstance(raw_ctrl_tags, (str, bytes))
        else frozenset()
    )
    get_tools = getattr(inst, "get_tools", None)
    if callable(get_tools):
        for t in cast("Iterable[Tool]", get_tools()):
            registry.register_tool(t, tags=ctrl_tags | _extract_component_tags(None, t, t.spec.meta))
    get_resources = getattr(inst, "get_resources", None)
    if callable(get_resources):
        for r in cast("Iterable[ResourceEntry]", get_resources()):
            registry.register_resource(r, tags=ctrl_tags | _extract_component_tags(None, r, r.meta))
    get_resource_templates = getattr(inst, "get_resource_templates", None)
    if callable(get_resource_templates):
        for rt in cast("Iterable[ResourceTemplateEntry]", get_resource_templates()):
            registry.register_resource_template(rt, tags=ctrl_tags | _extract_component_tags(None, rt, rt.meta))
    get_prompts = getattr(inst, "get_prompts", None)
    if callable(get_prompts):
        for p in cast("Iterable[PromptEntry]", get_prompts()):
            registry.register_prompt(p, tags=ctrl_tags | _extract_component_tags(None, p, p.meta))
    if hasattr(inst, "to_agent_skill") and callable(inst.to_agent_skill):
        ctrl_id = getattr(inst, "skill_id", None) or getattr(inst, "prefix", None) or inst.__class__.__name__
        registry._skill_controllers[ctrl_id] = inst


def register_route_handler_into(registry: "ToolRegistry", handler: Any, *, opt: dict[str, Any] | None = None) -> None:
    """Inspect a route handler callable and optional opt dictionary for explicit MCP annotations."""
    fn = getattr(handler, "fn", getattr(handler, "handler", getattr(handler, "endpoint", handler)))
    if not callable(fn):
        return
    options = dict(opt or getattr(handler, "opt", {}) or {})

    tool_meta = getattr(fn, "_mcp_tool_meta", None)
    has_opt_tool = "mcp_tool" in options
    opt_tool = options.get("mcp_tool")
    tool_opted_out = has_opt_tool and (
        opt_tool is False or opt_tool is None or (isinstance(opt_tool, str) and not opt_tool.strip())
    )
    tool_opted_in = (
        opt_tool is True or (isinstance(opt_tool, str) and bool(opt_tool.strip())) or isinstance(opt_tool, dict)
    )
    if not tool_opted_out and (tool_meta is not None or tool_opted_in):
        meta_dict = tool_meta if isinstance(tool_meta, dict) else {}
        opt_tool_dict = opt_tool if isinstance(opt_tool, dict) else {}
        raw_opt_name = opt_tool.strip() if isinstance(opt_tool, str) else opt_tool_dict.get("name")
        if isinstance(raw_opt_name, str):
            raw_opt_name = raw_opt_name.strip() or None
        resolved_name = raw_opt_name or meta_dict.get("name") or getattr(fn, "__name__", "tool")
        resolved_description = (
            options.get("mcp_description")
            or opt_tool_dict.get("description")
            or meta_dict.get("description")
            or strip_docstring_sections(getattr(fn, "__doc__", None))
        )
        raw_confirmation = options.get(
            "mcp_requires_confirmation",
            opt_tool_dict.get(
                "requires_confirmation",
                meta_dict.get("requires_confirmation", False),
            ),
        )
        resolved_confirmation: Any = False if raw_confirmation is None else raw_confirmation
        resolved_timeout = options.get(
            "mcp_timeout_seconds",
            opt_tool_dict.get("timeout_seconds", meta_dict.get("timeout_seconds")),
        )
        resolved_webmcp = bool(
            options.get(
                "webmcp",
                options.get(
                    "mcp_webmcp",
                    opt_tool_dict.get("webmcp", meta_dict.get("webmcp", False)),
                ),
            )
        )
        merged_annotations: dict[str, Any] = {}
        if registry.infer_http_method_annotations and not options.get("_mcp_synthesized_tool"):
            _merge_annotations(merged_annotations, infer_http_method_annotations(handler))
        _merge_annotations(merged_annotations, meta_dict.get("annotations"))
        _merge_annotations(merged_annotations, opt_tool_dict.get("annotations"))
        _merge_annotations(merged_annotations, options.get("mcp_annotations"))
        if "mcp_read_only" in options and options["mcp_read_only"] is not None:
            merged_annotations["readOnlyHint"] = bool(options["mcp_read_only"])
        resolved_title = options.get("mcp_title") or opt_tool_dict.get("title") or meta_dict.get("title") or ""
        raw_tool_meta = options.get("mcp_meta") or opt_tool_dict.get("meta") or meta_dict.get("meta")
        resolved_tool_meta = dict(raw_tool_meta) if isinstance(raw_tool_meta, Mapping) else None
        resolved_task_support = options.get("mcp_task_support")
        if resolved_task_support is None:
            resolved_task_support = opt_tool_dict.get("task_support")
        if resolved_task_support is None:
            resolved_task_support = meta_dict.get("task_support")
        registry.register_tool(
            Tool(
                fn,
                name=resolved_name,
                title=str(resolved_title),
                description=resolved_description,
                requires_confirmation=resolved_confirmation,
                timeout_seconds=resolved_timeout,
                webmcp=resolved_webmcp,
                annotations=merged_annotations,
                meta=resolved_tool_meta,
                task_support=resolved_task_support,
            )
        )

    res_meta = getattr(fn, "_mcp_resource", None)
    opt_res = options.get("mcp_resource")
    if res_meta is not None:
        registry.register_resource(
            ResourceEntry(
                uri=res_meta["uri"],
                name=res_meta["name"],
                title=res_meta.get("title"),
                description=res_meta["description"],
                mimeType=res_meta["mimeType"],
                icons=coerce_mcp_icons(res_meta.get("icons")),
                meta=dict(res_meta["meta"]) if isinstance(res_meta.get("meta"), Mapping) else None,
                reader=fn,
            )
        )
    elif isinstance(opt_res, str) and opt_res.strip():
        registry.register_resource(
            ResourceEntry(
                uri=opt_res.strip(),
                name=getattr(fn, "__name__", "resource"),
                title=options.get("mcp_resource_title"),
                description=strip_docstring_sections(getattr(fn, "__doc__", None)),
                mimeType="text/plain",
                icons=coerce_mcp_icons(options.get("mcp_resource_icons")),
                meta=(
                    dict(options["mcp_resource_meta"])
                    if isinstance(options.get("mcp_resource_meta"), Mapping)
                    else None
                ),
                reader=fn,
            )
        )

    tmpl_meta = getattr(fn, "_mcp_resource_template", None)
    opt_tmpl = options.get("mcp_resource_template")
    if tmpl_meta is not None:
        registry.register_resource_template(
            ResourceTemplateEntry(
                uriTemplate=tmpl_meta["uriTemplate"],
                name=tmpl_meta["name"],
                title=tmpl_meta.get("title"),
                description=tmpl_meta["description"],
                mimeType=tmpl_meta["mimeType"],
                icons=coerce_mcp_icons(tmpl_meta.get("icons")),
                meta=dict(tmpl_meta["meta"]) if isinstance(tmpl_meta.get("meta"), Mapping) else None,
                reader=fn,
            )
        )
    elif isinstance(opt_tmpl, str) and opt_tmpl.strip():
        registry.register_resource_template(
            ResourceTemplateEntry(
                uriTemplate=opt_tmpl.strip(),
                name=getattr(fn, "__name__", "template"),
                description=strip_docstring_sections(getattr(fn, "__doc__", None)),
                mimeType="text/plain",
                reader=fn,
            )
        )

    prompt_meta = getattr(fn, "_mcp_prompt", None)
    opt_prompt = options.get("mcp_prompt")
    if prompt_meta is not None:
        registry.register_prompt(
            PromptEntry(
                name=prompt_meta["name"],
                description=prompt_meta["description"],
                arguments=prompt_meta.get("arguments", ()),
                getter=fn,
            )
        )
    elif opt_prompt is True or (isinstance(opt_prompt, str) and opt_prompt.strip()):
        prompt_name = opt_prompt.strip() if isinstance(opt_prompt, str) else getattr(fn, "__name__", "prompt")
        registry.register_prompt(
            PromptEntry(
                name=prompt_name,
                description=strip_docstring_sections(getattr(fn, "__doc__", None)),
                arguments=(),
                getter=fn,
            )
        )


def discover_app_routes_into(registry: "ToolRegistry", app: Any) -> None:
    """Scan an application's routes and controllers for explicit MCP annotations."""
    controllers = getattr(app, "controllers", ()) or ()
    for ctrl in controllers:
        if hasattr(ctrl, "get_tools") or hasattr(ctrl, "get_prompts") or hasattr(ctrl, "get_resources"):
            registry.register_controller(ctrl)

    routes = getattr(app, "routes", ()) or ()
    registry.register_routes(routes)


def register_routes_recursive(registry: "ToolRegistry", routes: Iterable[Any], *, visited: set[int]) -> None:
    for route in routes:
        route_id = id(route)
        if route_id in visited:
            continue
        visited.add(route_id)
        handler_map = getattr(route, "route_handler_map", None)
        if isinstance(handler_map, Mapping):
            register_routes_recursive(registry, handler_map.values(), visited=visited)
            continue
        nested_routes = getattr(route, "routes", None)
        nested_handlers = getattr(route, "route_handlers", None)
        walked_children = False
        if isinstance(nested_routes, Iterable) and not isinstance(nested_routes, (str, bytes, Mapping)):
            register_routes_recursive(registry, nested_routes, visited=visited)
            walked_children = True
        if isinstance(nested_handlers, Iterable) and not isinstance(nested_handlers, (str, bytes, Mapping)):
            register_routes_recursive(registry, nested_handlers, visited=visited)
            walked_children = True
        if not walked_children:
            registry.register_route_handler(route)
