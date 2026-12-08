"""Registry for MCP tools, resources, templates, prompts, and schema caching.

This module maintains the registered catalog of capabilities exposed by an MCP server,
storing immutable ToolSpec metadata alongside Tool descriptors, ingesting neutral
ToolProvider instances, SkillControllers, and route handlers, and computing
deterministic schema digests and ETags across mutations.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec

from vertebra.agent.core.jsonrpc import CallableShape, callable_shape
from vertebra.agent.core.schema import (
    SchemaDigestCache,
    Tool,
    ToolExposure,
    ToolSpec,
    extract_ui_resource_uris,
    strip_docstring_sections,
)
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.models import (
    SUPPORTED_PROTOCOL_VERSIONS,
    UI_EXTENSION,
    UI_MIME_TYPE,
    PromptEntry,
    ResourceEntry,
    ResourceTemplateEntry,
    coerce_mcp_icons,
)
from vertebra.agent.tools import build_tools
from vertebra.typing import ImproperConfigurationError, ToolProvider
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.confirmation import ConfirmationGate

__all__ = (
    "MCPAppAudience",
    "RegistryChangeKind",
    "ToolRegistry",
    "infer_http_method_annotations",
)

type RegistryChangeKind = Literal["tools", "resources", "prompts"]
type MCPAppAudience = Literal["host", "model", "app"]

_TEMPLATE_VARIABLE = re.compile(r"\{([a-zA-Z0-9_]+)\}")

type _CompiledTemplate = tuple[re.Pattern[str], tuple[str, ...], ResourceTemplateEntry]

_MCP_APPS_REVISION = "2026-01-26"
_MCP_APPS_SOURCE = (
    "https://github.com/modelcontextprotocol/ext-apps/blob/87bcdc8cb626d214917f7485595169d1540db61d/"
    "specification/2026-01-26/apps.mdx"
)


def infer_http_method_annotations(handler: Any) -> dict[str, bool]:
    """Infer default MCP ``ToolAnnotations`` hints from a route handler's HTTP methods."""
    raw_methods = getattr(handler, "http_methods", None)
    if not raw_methods:
        single = getattr(handler, "http_method", None) or getattr(handler, "method", None)
        raw_methods = (single,) if single else ()
    iterable = raw_methods if isinstance(raw_methods, (set, frozenset, list, tuple)) else (raw_methods,)
    methods = {val.upper() for method in iterable if isinstance((val := getattr(method, "value", method)), str) and val}
    if not methods:
        return {}
    if methods <= {"GET", "HEAD"}:
        return {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True}
    if methods == {"PUT"}:
        return {"readOnlyHint": False, "idempotentHint": True}
    if methods == {"DELETE"}:
        return {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True}
    if methods <= {"POST", "PATCH"}:
        return {"readOnlyHint": False}
    return {}


class ToolRegistry:
    """Central catalog of tools (ToolSpec + Tool), resources, resource templates, and prompts.

    Sorted listings, projected tool mappings, and compiled template patterns are built once
    and reused until the matching ``register_*`` call replaces them. Each rebuilt view is
    stored with one attribute assignment, so a concurrent reader sees the old or the new view.
    """

    def __init__(
        self,
        schema_cache: SchemaDigestCache | None = None,
        *,
        confirmation_gate: ConfirmationGate | None = None,
        infer_http_method_annotations: bool = True,
    ) -> None:
        self._entries: dict[str, tuple[ToolSpec, Tool]] = {}
        self._resources: dict[str, ResourceEntry] = {}
        self._templates: dict[str, ResourceTemplateEntry] = {}
        self._prompts: dict[str, PromptEntry] = {}
        self._completions: dict[str, tuple[Callable[..., Any], CallableShape]] = {}
        self._skill_controllers: dict[str, Any] = {}
        self._listeners: list[tuple[Callable[..., Any], CallableShape]] = []
        self._generation = 0
        self._sorted_entries: dict[ToolExposure | None, tuple[tuple[ToolSpec, Tool], ...]] = {}
        self._sorted_resources: tuple[ResourceEntry, ...] | None = None
        self._sorted_templates: tuple[ResourceTemplateEntry, ...] | None = None
        self._sorted_prompts: tuple[PromptEntry, ...] | None = None
        self._template_patterns: dict[str, tuple[re.Pattern[str], tuple[str, ...]]] = {}
        self._compiled_templates: tuple[_CompiledTemplate, ...] = ()
        self._projections: dict[tuple[str, bool], tuple[ToolSpec, dict[str, Any]]] = {}
        self.schema_cache = schema_cache if schema_cache is not None else SchemaDigestCache()
        self.confirmation_gate = confirmation_gate
        self.infer_http_method_annotations = infer_http_method_annotations

    @property
    def skill_controllers(self) -> dict[str, Any]:
        """Return registered skill controllers."""
        return self._skill_controllers

    @property
    def generation(self) -> int:
        """Return the change counter, increased once per registration before listeners run."""
        return self._generation

    def etag(self) -> str:
        """Return deterministic weak ETag across all registered tools, resources, templates, and prompts."""
        return self.schema_cache.combined_etag()

    def add_listener(
        self,
        listener: Callable[[], None] | Callable[[RegistryChangeKind], None],
    ) -> None:
        """Register a callback invoked with change kind (or zero args) on registry mutation."""
        self._listeners.append((listener, callable_shape(listener)))

    def register_tool(self, tool_or_fn: Tool | Callable[..., Any]) -> Tool:
        """Register a Tool descriptor (or callable) and cache its ToolSpec digest."""
        tool_obj = tool_or_fn if isinstance(tool_or_fn, Tool) else Tool(tool_or_fn)
        spec = tool_obj.spec
        self._entries[spec.name] = (spec, tool_obj)
        self._sorted_entries = {}
        self._projections = {key: value for key, value in self._projections.items() if key[0] != spec.name}
        spec_payload = {
            "name": spec.name,
            "title": spec.title,
            "description": spec.description,
            "input_schema": spec.input_schema,
            "output_schema": spec.output_schema,
            "annotations": spec.annotations.to_mcp_dict(),
            "exposure": sorted(spec.exposure),
            "requires_confirmation": spec.requires_confirmation,
            "meta": spec.meta,
        }
        self.schema_cache.put(f"tool:{spec.name}", encode_json_bytes(spec_payload))
        self._notify("tools")
        return tool_obj

    def register_provider(
        self,
        provider: ToolProvider,
        *,
        confirmation_gate: ConfirmationGate | None = None,
    ) -> dict[str, Tool]:
        """Adapt and register all operations from a neutral ToolProvider."""
        effective_gate = confirmation_gate if confirmation_gate is not None else self.confirmation_gate
        adapted = build_tools(provider, confirmation_gate=effective_gate)
        for tool_obj in adapted.values():
            self.register_tool(tool_obj)
        return adapted

    def get_tool(self, name: str) -> Tool | None:
        """Retrieve a tool descriptor by name."""
        entry = self._entries.get(name)
        return entry[1] if entry is not None else None

    def get_spec(self, name: str) -> ToolSpec | None:
        """Retrieve an immutable ToolSpec by name."""
        entry = self._entries.get(name)
        return entry[0] if entry is not None else None

    def entries(self, *, exposure: ToolExposure | None = None) -> list[tuple[ToolSpec, Tool]]:
        """Return registered (ToolSpec, Tool) pairs sorted by tool name, optionally filtered by exposure."""
        return list(self._entry_view(exposure))

    def _entry_view(self, exposure: ToolExposure | None) -> tuple[tuple[ToolSpec, Tool], ...]:
        """Return the stored sorted entries for ``exposure``, building them after a registration."""
        views = self._sorted_entries
        view = views.get(exposure)
        if view is None:
            ordered = tuple(self._entries[k] for k in sorted(self._entries))
            view = ordered if exposure is None else tuple(item for item in ordered if exposure in item[0].exposure)
            views[exposure] = view
        return view

    def list_specs(self, *, exposure: ToolExposure | None = None) -> list[ToolSpec]:
        """Return registered ToolSpec items sorted by name, optionally filtered by exposure."""
        return [spec for spec, _ in self._entry_view(exposure)]

    def list_tools(self, *, exposure: ToolExposure | None = None) -> list[Tool]:
        """Return registered Tool descriptors sorted by name, optionally filtered by exposure."""
        return [t for _, t in self._entry_view(exposure)]

    def apps_binding(self, configured_mime_types: Sequence[str] | None = None) -> ExtensionBinding | None:
        """Project Apps capability from explicit policy or registered UI resources."""
        if configured_mime_types is None:
            configured_mime_types = (
                *[res.mimeType for res in self._resources.values() if res.uri.startswith("ui://")],
                *[entry.mimeType for entry in self._templates.values() if entry.uriTemplate.startswith("ui://")],
            )
        if UI_MIME_TYPE not in {_normalize_mime_type(mime) for mime in configured_mime_types}:
            return None
        return ExtensionBinding(
            identifier=UI_EXTENSION,
            revision=_MCP_APPS_REVISION,
            source=_MCP_APPS_SOURCE,
            protocol_versions=SUPPORTED_PROTOCOL_VERSIONS,
            advertised_settings={"mimeTypes": [UI_MIME_TYPE]},
            peer_validator=_supports_apps_mime_type,
            capability_only=True,
        )

    @staticmethod
    def mcp_tool_visible(
        spec: ToolSpec, *, apps_enabled: bool, hide_app_only: bool = True, audience: MCPAppAudience = "host"
    ) -> bool:
        """Apply Apps visibility to both listing and dispatch for a trusted audience.

        Hosts can discover and route tools for their model and App frames. An
        application can supply the narrower audience after authenticating the
        connection or frame. Peer capabilities alone do not authorize tools.
        """
        visibility = _tool_ui_visibility(spec)
        if audience == "app":
            return apps_enabled and "app" in visibility
        if audience == "model":
            return "model" in visibility
        if "model" in visibility:
            return True
        return "app" in visibility and (apps_enabled or not hide_app_only)

    def project_mcp_tool(self, spec: ToolSpec, *, apps_enabled: bool) -> dict[str, Any]:
        """Project a tool with canonical Apps metadata only for a compatible peer.

        The mapping is stored per tool name and ``apps_enabled`` and returned again while the
        same ``spec`` is registered. Callers copy it before mutating it.
        """
        key = (spec.name, apps_enabled)
        stored = self._projections.get(key)
        if stored is not None and stored[0] is spec:
            return stored[1]
        item = _project_tool(spec, apps_enabled=apps_enabled)
        self._projections[key] = (spec, item)
        return item

    def register_resource(self, resource: ResourceEntry) -> None:
        """Register a static resource descriptor."""
        if resource.uri.startswith("ui://") and _normalize_mime_type(resource.mimeType) == UI_MIME_TYPE:
            resource = msgspec.structs.replace(resource, mimeType=UI_MIME_TYPE)
        self._resources[resource.uri] = resource
        self._sorted_resources = None
        res_dict = {
            "uri": resource.uri,
            "name": resource.name,
            "title": resource.title,
            "description": resource.description,
            "mimeType": resource.mimeType,
            "icons": [icon.to_mcp_dict() for icon in resource.icons],
            "meta": resource.meta,
        }
        self.schema_cache.put(f"resource:{resource.uri}", encode_json_bytes(res_dict))
        self._notify("resources")

    def get_resource(self, uri: str) -> ResourceEntry | None:
        """Retrieve a static resource descriptor by exact URI."""
        return self._resources.get(uri)

    def list_resources(self) -> list[ResourceEntry]:
        """Return all registered static resources sorted by URI."""
        view = self._sorted_resources
        if view is None:
            view = tuple(self._resources[k] for k in sorted(self._resources))
            self._sorted_resources = view
        return list(view)

    def register_resource_template(self, template: ResourceTemplateEntry) -> None:
        """Register a dynamic URI template resource descriptor."""
        if template.uriTemplate.startswith("ui://") and _normalize_mime_type(template.mimeType) == UI_MIME_TYPE:
            template = msgspec.structs.replace(template, mimeType=UI_MIME_TYPE)
        self._templates[template.uriTemplate] = template
        self._sorted_templates = None
        self._template_patterns[template.uriTemplate] = (
            re.compile("^" + _TEMPLATE_VARIABLE.sub(r"([^/]+)", template.uriTemplate) + "$"),
            tuple(_TEMPLATE_VARIABLE.findall(template.uriTemplate)),
        )
        self._compiled_templates = tuple(
            (*self._template_patterns[key], entry) for key, entry in self._templates.items()
        )
        tmpl_dict = {
            "uriTemplate": template.uriTemplate,
            "name": template.name,
            "title": template.title,
            "description": template.description,
            "mimeType": template.mimeType,
            "icons": [icon.to_mcp_dict() for icon in template.icons],
            "meta": template.meta,
        }
        self.schema_cache.put(f"template:{template.uriTemplate}", encode_json_bytes(tmpl_dict))
        self._notify("resources")

    def validate_ui_links(self, *, allowed_mime_types: Sequence[str] = (UI_MIME_TYPE,)) -> None:
        """Verify all ``ui://`` resources and tool UI resource links resolve with allowed MIME types."""
        allowed = {_normalize_mime_type(mime) for mime in allowed_mime_types if mime.strip()}

        for res in self._resources.values():
            if res.uri.startswith("ui://") and _normalize_mime_type(res.mimeType) not in allowed:
                raise ImproperConfigurationError(
                    f"UI resource {res.uri!r} has disallowed mimeType {res.mimeType!r}; expected one of {tuple(allowed_mime_types)}"
                )

        for tmpl in self._templates.values():
            if tmpl.uriTemplate.startswith("ui://") and _normalize_mime_type(tmpl.mimeType) not in allowed:
                raise ImproperConfigurationError(
                    f"UI resource template {tmpl.uriTemplate!r} has disallowed mimeType {tmpl.mimeType!r}; expected one of {tuple(allowed_mime_types)}"
                )

        for spec, _ in self.entries():
            ui = (spec.meta or {}).get("ui")
            if isinstance(ui, Mapping) and "visibility" in ui and _read_ui_visibility(ui["visibility"]) is None:
                msg = f"Tool {spec.name!r} specifies invalid MCP Apps visibility; expected model and/or app"
                raise ImproperConfigurationError(msg)
            for raw_uri in extract_ui_resource_uris(spec.meta):
                if not isinstance(raw_uri, str) or not raw_uri.startswith("ui://") or raw_uri == "ui://":
                    raise ImproperConfigurationError(
                        f"Tool {spec.name!r} specifies invalid UI resourceUri {raw_uri!r}; expected 'ui://...'"
                    )
                target: ResourceEntry | ResourceTemplateEntry | None = self.get_resource(raw_uri)
                if target is None:
                    matched = self.match_resource_template(raw_uri)
                    target = matched[0] if matched is not None else None
                if target is None:
                    raise ImproperConfigurationError(f"Tool {spec.name!r} references missing UI resource {raw_uri!r}")
                if _normalize_mime_type(target.mimeType) not in allowed:
                    raise ImproperConfigurationError(
                        f"UI resource {raw_uri!r} referenced by tool {spec.name!r} has disallowed mimeType {target.mimeType!r}; expected one of {tuple(allowed_mime_types)}"
                    )

    def list_resource_templates(self) -> list[ResourceTemplateEntry]:
        """Return all registered resource templates sorted by template string."""
        view = self._sorted_templates
        if view is None:
            view = tuple(self._templates[k] for k in sorted(self._templates))
            self._sorted_templates = view
        return list(view)

    def match_resource_template(self, uri: str) -> tuple[ResourceTemplateEntry, dict[str, str]] | None:
        """Match an incoming URI against registered URI templates and extract variables."""
        for pattern, param_names, template in self._compiled_templates:
            match = pattern.match(uri)
            if match:
                return template, dict(zip(param_names, match.groups(), strict=False))
        return None

    def register_prompt(self, prompt: PromptEntry) -> None:
        """Register a prompt template descriptor."""
        self._prompts[prompt.name] = prompt
        self._sorted_prompts = None
        prompt_dict = {
            "name": prompt.name,
            "description": prompt.description,
            "arguments": [
                {"name": a.name, "description": a.description, "required": a.required} for a in prompt.arguments
            ],
        }
        self.schema_cache.put(f"prompt:{prompt.name}", encode_json_bytes(prompt_dict))
        self._notify("prompts")

    def get_prompt(self, name: str) -> PromptEntry | None:
        """Retrieve a prompt template by name."""
        return self._prompts.get(name)

    def list_prompts(self) -> list[PromptEntry]:
        """Return all registered prompt templates sorted by name."""
        view = self._sorted_prompts
        if view is None:
            view = tuple(self._prompts[k] for k in sorted(self._prompts))
            self._sorted_prompts = view
        return list(view)

    def register_completion(self, name: str, callback: Callable[..., Any]) -> None:
        """Register a completion handler for an argument or resource."""
        self._completions[name] = (callback, callable_shape(callback))

    def get_completion(self, name: str) -> Callable[..., Any] | None:
        """Retrieve a completion callback by name."""
        entry = self._completions.get(name)
        return entry[0] if entry is not None else None

    def get_completion_shape(self, name: str) -> tuple[Callable[..., Any], CallableShape] | None:
        """Retrieve a completion callback with the call shape stored at registration."""
        return self._completions.get(name)

    def register_controller(self, controller: Any) -> None:
        """Discover and register all tools, prompts, and resources from a controller."""
        inst = controller() if isinstance(controller, type) else controller
        get_tools = getattr(inst, "get_tools", None)
        if callable(get_tools):
            for t in cast("Iterable[Tool]", get_tools()):
                self.register_tool(t)
        get_resources = getattr(inst, "get_resources", None)
        if callable(get_resources):
            for r in cast("Iterable[ResourceEntry]", get_resources()):
                self.register_resource(r)
        get_resource_templates = getattr(inst, "get_resource_templates", None)
        if callable(get_resource_templates):
            for rt in cast("Iterable[ResourceTemplateEntry]", get_resource_templates()):
                self.register_resource_template(rt)
        get_prompts = getattr(inst, "get_prompts", None)
        if callable(get_prompts):
            for p in cast("Iterable[PromptEntry]", get_prompts()):
                self.register_prompt(p)
        if hasattr(inst, "to_agent_skill") and callable(inst.to_agent_skill):
            ctrl_id = getattr(inst, "skill_id", None) or getattr(inst, "prefix", None) or inst.__class__.__name__
            self._skill_controllers[ctrl_id] = inst

    def register_route_handler(self, handler: Any, *, opt: dict[str, Any] | None = None) -> None:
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
            if self.infer_http_method_annotations and not options.get("_mcp_synthesized_tool"):
                _merge_annotations(merged_annotations, infer_http_method_annotations(handler))
            _merge_annotations(merged_annotations, meta_dict.get("annotations"))
            _merge_annotations(merged_annotations, opt_tool_dict.get("annotations"))
            _merge_annotations(merged_annotations, options.get("mcp_annotations"))
            if "mcp_read_only" in options and options["mcp_read_only"] is not None:
                merged_annotations["readOnlyHint"] = bool(options["mcp_read_only"])
            resolved_title = options.get("mcp_title") or opt_tool_dict.get("title") or meta_dict.get("title") or ""
            raw_tool_meta = options.get("mcp_meta") or opt_tool_dict.get("meta") or meta_dict.get("meta")
            resolved_tool_meta = dict(raw_tool_meta) if isinstance(raw_tool_meta, Mapping) else None
            self.register_tool(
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
                )
            )

        res_meta = getattr(fn, "_mcp_resource", None)
        opt_res = options.get("mcp_resource")
        if res_meta is not None:
            self.register_resource(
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
            self.register_resource(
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
            self.register_resource_template(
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
            self.register_resource_template(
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
            self.register_prompt(
                PromptEntry(
                    name=prompt_meta["name"],
                    description=prompt_meta["description"],
                    arguments=prompt_meta.get("arguments", ()),
                    getter=fn,
                )
            )
        elif opt_prompt is True or (isinstance(opt_prompt, str) and opt_prompt.strip()):
            prompt_name = opt_prompt.strip() if isinstance(opt_prompt, str) else getattr(fn, "__name__", "prompt")
            self.register_prompt(
                PromptEntry(
                    name=prompt_name,
                    description=strip_docstring_sections(getattr(fn, "__doc__", None)),
                    arguments=(),
                    getter=fn,
                )
            )

    def register_routes(self, routes: Iterable[Any]) -> None:
        """Recursively register an iterable of route objects, nested routers, or route handler callables."""
        self._register_routes_recursive(routes, visited=set())

    def discover_app_routes(self, app: Any) -> None:
        """Scan an application's routes and controllers for explicit MCP annotations."""
        controllers = getattr(app, "controllers", ()) or ()
        for ctrl in controllers:
            if hasattr(ctrl, "get_tools") or hasattr(ctrl, "get_prompts") or hasattr(ctrl, "get_resources"):
                self.register_controller(ctrl)

        routes = getattr(app, "routes", ()) or ()
        self.register_routes(routes)

    def _register_routes_recursive(self, routes: Iterable[Any], *, visited: set[int]) -> None:
        for route in routes:
            route_id = id(route)
            if route_id in visited:
                continue
            visited.add(route_id)
            handler_map = getattr(route, "route_handler_map", None)
            if isinstance(handler_map, Mapping):
                self._register_routes_recursive(handler_map.values(), visited=visited)
                continue
            nested_routes = getattr(route, "routes", None)
            nested_handlers = getattr(route, "route_handlers", None)
            walked_children = False
            if isinstance(nested_routes, Iterable) and not isinstance(nested_routes, (str, bytes, Mapping)):
                self._register_routes_recursive(nested_routes, visited=visited)
                walked_children = True
            if isinstance(nested_handlers, Iterable) and not isinstance(nested_handlers, (str, bytes, Mapping)):
                self._register_routes_recursive(nested_handlers, visited=visited)
                walked_children = True
            if not walked_children:
                self.register_route_handler(route)

    def _notify(self, kind: RegistryChangeKind) -> None:
        self._generation += 1
        for listener, shape in self._listeners:
            if shape.has_varargs or shape.positional:
                listener(kind)
            else:
                listener()


_ANNOTATION_KEY_MAP: dict[str, str] = {
    "read_only": "readOnlyHint",
    "destructive": "destructiveHint",
    "idempotent": "idempotentHint",
    "open_world": "openWorldHint",
    "untrustedContentHint": "openWorldHint",
    "consequential": "consequentialHint",
}


def _merge_annotations(target: dict[str, Any], source: Any) -> None:
    if not isinstance(source, Mapping):
        return
    for key, value in source.items():
        canonical = _ANNOTATION_KEY_MAP.get(str(key), str(key))
        target[canonical] = value


def _project_tool(spec: ToolSpec, *, apps_enabled: bool) -> dict[str, Any]:
    """Build the MCP tool mapping for ``spec``."""
    item: dict[str, Any] = {
        "name": spec.name,
        "description": spec.description,
        "inputSchema": spec.input_schema,
        "title": spec.title,
    }
    if spec.output_schema is not None:
        item["outputSchema"] = spec.output_schema
    annotations = spec.annotations.to_mcp_dict()
    if annotations:
        item["annotations"] = annotations
    metadata = dict(spec.meta or {})
    ui = metadata.pop("ui", None)
    flat_uri = metadata.pop("ui/resourceUri", None)
    if apps_enabled:
        ui_metadata = dict(ui) if isinstance(ui, Mapping) else {}
        if ui_metadata.get("resourceUri") is None and flat_uri is not None:
            ui_metadata["resourceUri"] = flat_uri
        if ui_metadata:
            metadata["ui"] = ui_metadata
    if metadata:
        item["_meta"] = metadata
    return item


def _normalize_mime_type(mime_type: str) -> str:
    return ";".join(parameter.strip().lower() for parameter in mime_type.split(";"))


def _supports_apps_mime_type(settings: Mapping[str, Any]) -> bool:
    mime_types = settings.get("mimeTypes")
    return isinstance(mime_types, list | tuple) and any(
        isinstance(mime, str) and _normalize_mime_type(mime) == UI_MIME_TYPE for mime in mime_types
    )


def _read_ui_visibility(value: object) -> frozenset[str] | None:
    if isinstance(value, list | tuple) and all(isinstance(item, str) and item in {"app", "model"} for item in value):
        return frozenset(value)
    return None


def _tool_ui_visibility(spec: ToolSpec) -> frozenset[str]:
    ui = (spec.meta or {}).get("ui")
    if isinstance(ui, Mapping) and "visibility" in ui:
        return _read_ui_visibility(ui["visibility"]) or frozenset()
    return frozenset({"app", "model"})
