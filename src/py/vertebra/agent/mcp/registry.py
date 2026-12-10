"""Registry for MCP tools, resources, templates, prompts, and schema caching.

This module maintains the registered catalog of capabilities exposed by an MCP server,
storing immutable ToolSpec metadata alongside Tool descriptors, ingesting neutral
ToolProvider instances, SkillControllers, and route handlers, and computing
deterministic schema digests and ETags across mutations.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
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
    A2UI_DEFAULT_CATALOG_ID,
    A2UI_MCP_EXTENSION,
    A2UI_MIME_TYPE,
    A2UI_URI_PREFIX,
    SUPPORTED_PROTOCOL_VERSIONS,
    UI_EXTENSION,
    UI_MIME_TYPE,
    PromptEntry,
    ResourceEntry,
    ResourceTemplateEntry,
    coerce_mcp_icons,
)
from vertebra.agent.mcp.transforms import (
    ComponentCatalog,
    ComponentTransform,
    coerce_tags,
    matches_tag_filter,
)
from vertebra.agent.tools import build_tools
from vertebra.typing import ImproperConfigurationError, ToolProvider
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.confirmation import ConfirmationGate

__all__ = (
    "ComponentKind",
    "MCPAppAudience",
    "RegistryChangeKind",
    "ToolRegistry",
    "infer_http_method_annotations",
)

type ComponentKind = Literal["tool", "resource", "resource_template", "prompt"]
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
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
        transforms: Sequence[ComponentTransform] = (),
    ) -> None:
        self._entries: dict[str, tuple[ToolSpec, Tool]] = {}
        self._resources: dict[str, ResourceEntry] = {}
        self._templates: dict[str, ResourceTemplateEntry] = {}
        self._prompts: dict[str, PromptEntry] = {}
        self._completions: dict[str, tuple[Callable[..., Any], CallableShape]] = {}
        self._skill_controllers: dict[str, Any] = {}
        self._listeners: list[tuple[Callable[..., Any], CallableShape]] = []
        self._tool_tags: dict[str, frozenset[str]] = {}
        self._resource_tags: dict[str, frozenset[str]] = {}
        self._template_tags: dict[str, frozenset[str]] = {}
        self._prompt_tags: dict[str, frozenset[str]] = {}
        self._disabled_tools: set[str] = set()
        self._disabled_resources: set[str] = set()
        self._disabled_templates: set[str] = set()
        self._disabled_prompts: set[str] = set()
        self._include_tags: frozenset[str] | None = coerce_tags(include_tags) if include_tags is not None else None
        self._exclude_tags: frozenset[str] = coerce_tags(exclude_tags)
        self._transforms: list[ComponentTransform] = list(transforms)
        self._external_digest_tokens: list[str] = []
        self._generation = 0
        self._effective: ComponentCatalog | None = None
        self._sorted_entries: dict[ToolExposure | None, tuple[tuple[ToolSpec, Tool], ...]] = {}
        self._sorted_resources: tuple[ResourceEntry, ...] | None = None
        self._sorted_templates: tuple[ResourceTemplateEntry, ...] | None = None
        self._sorted_prompts: tuple[PromptEntry, ...] | None = None
        self._template_patterns: dict[str, tuple[re.Pattern[str], tuple[str, ...]]] = {}
        self._compiled_templates: tuple[_CompiledTemplate, ...] | None = None
        self._projections: dict[tuple[str, bool, bool], tuple[ToolSpec, dict[str, Any]]] = {}
        self._custom_schema_cache = schema_cache is not None
        self.schema_cache = schema_cache if schema_cache is not None else SchemaDigestCache()
        self.confirmation_gate = confirmation_gate
        self.infer_http_method_annotations = infer_http_method_annotations

    @property
    def skill_controllers(self) -> dict[str, Any]:
        """Return registered skill controllers."""
        return self._skill_controllers

    @property
    def generation(self) -> int:
        """Return the change counter, increased once per mutation before listeners run."""
        return self._generation

    @property
    def tags(self) -> frozenset[str]:
        """Return the union of tags across all effective tools, resources, templates, and prompts."""
        catalog = self._resolve_effective()
        combined: set[str] = set()
        for tag_map in (catalog.tool_tags, catalog.resource_tags, catalog.template_tags, catalog.prompt_tags):
            for tag_set in tag_map.values():
                combined.update(tag_set)
        return frozenset(combined)

    @property
    def include_tags(self) -> frozenset[str] | None:
        """Return the active registry-level include tag filter, or ``None`` when unrestricted."""
        return self._include_tags

    @property
    def exclude_tags(self) -> frozenset[str]:
        """Return the active registry-level exclude tag filter."""
        return self._exclude_tags

    @property
    def transforms(self) -> tuple[ComponentTransform, ...]:
        """Return registered ``ComponentTransform`` objects in application order."""
        return tuple(self._transforms)

    def etag(self) -> str:
        """Return deterministic weak ETag across all effective tools, resources, templates, and prompts."""
        return self.schema_cache.combined_etag()

    def add_listener(
        self,
        listener: Callable[[], None] | Callable[[RegistryChangeKind], None],
    ) -> None:
        """Register a callback invoked with change kind (or zero args) on registry mutation."""
        self._listeners.append((listener, callable_shape(listener)))

    def register_tool(
        self,
        tool_or_fn: Tool | Callable[..., Any],
        *,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> Tool:
        """Register a Tool descriptor (or callable), attach optional tags, and cache its ToolSpec digest."""
        tool_obj = tool_or_fn if isinstance(tool_or_fn, Tool) else Tool(tool_or_fn)
        spec = tool_obj.spec
        resolved_tags = _extract_component_tags(tags, tool_obj, spec.meta)
        self._entries[spec.name] = (spec, tool_obj)
        self._tool_tags[spec.name] = resolved_tags
        if enabled:
            self._disabled_tools.discard(spec.name)
        else:
            self._disabled_tools.add(spec.name)
        self._invalidate_views(drop_projection=spec.name)
        if self._has_dynamic_pipeline():
            self._rebuild_schema_cache()
        else:
            self.schema_cache.put(f"tool:{spec.name}", _tool_digest_bytes(spec))
        self._notify("tools")
        return tool_obj

    def unregister_tool(self, name: str) -> bool:
        """Remove a registered tool by name, invalidate caches and ETags, and emit ``list_changed``."""
        if name not in self._entries:
            return False
        self._entries.pop(name, None)
        self._tool_tags.pop(name, None)
        self._disabled_tools.discard(name)
        self._invalidate_views(drop_projection=name)
        self._rebuild_schema_cache()
        self._notify("tools")
        return True

    def register_provider(
        self,
        provider: ToolProvider,
        *,
        confirmation_gate: ConfirmationGate | None = None,
        tags: Collection[str] | None = None,
    ) -> dict[str, Tool]:
        """Adapt and register all operations from a neutral ToolProvider."""
        effective_gate = confirmation_gate if confirmation_gate is not None else self.confirmation_gate
        adapted = build_tools(provider, confirmation_gate=effective_gate)
        for tool_obj in adapted.values():
            self.register_tool(tool_obj, tags=tags)
        return adapted

    def get_tool(self, name: str) -> Tool | None:
        """Retrieve an effective, enabled tool descriptor by name."""
        entry = self._resolve_effective().tools.get(name)
        return entry[1] if entry is not None else None

    def get_spec(self, name: str) -> ToolSpec | None:
        """Retrieve an immutable effective, enabled ToolSpec by name."""
        entry = self._resolve_effective().tools.get(name)
        return entry[0] if entry is not None else None

    def entries(
        self,
        *,
        exposure: ToolExposure | None = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[tuple[ToolSpec, Tool]]:
        """Return effective (ToolSpec, Tool) pairs sorted by tool name, optionally filtered by exposure and tags."""
        items = self._entry_view(exposure)
        if include_tags is None and exclude_tags is None:
            return list(items)
        inc = coerce_tags(include_tags) if include_tags is not None else None
        exc = coerce_tags(exclude_tags)
        tool_tags = self._resolve_effective().tool_tags
        return [
            item
            for item in items
            if matches_tag_filter(tool_tags.get(item[0].name, frozenset()), include_tags=inc, exclude_tags=exc)
        ]

    def _entry_view(self, exposure: ToolExposure | None) -> tuple[tuple[ToolSpec, Tool], ...]:
        """Return the stored sorted effective entries for ``exposure``, rebuilding after mutations."""
        effective = self._resolve_effective()
        views = self._sorted_entries
        view = views.get(exposure)
        if view is None:
            ordered = tuple(effective.tools[k] for k in sorted(effective.tools))
            view = ordered if exposure is None else tuple(item for item in ordered if exposure in item[0].exposure)
            views[exposure] = view
        return view

    def list_specs(
        self,
        *,
        exposure: ToolExposure | None = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[ToolSpec]:
        """Return effective ToolSpec items sorted by name, optionally filtered by exposure and tags."""
        return [
            spec for spec, _ in self.entries(exposure=exposure, include_tags=include_tags, exclude_tags=exclude_tags)
        ]

    def list_tools(
        self,
        *,
        exposure: ToolExposure | None = None,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[Tool]:
        """Return effective Tool descriptors sorted by name, optionally filtered by exposure and tags."""
        return [
            tool_obj
            for _, tool_obj in self.entries(exposure=exposure, include_tags=include_tags, exclude_tags=exclude_tags)
        ]

    def apps_binding(self, configured_mime_types: Sequence[str] | None = None) -> ExtensionBinding | None:
        """Project Apps capability from explicit policy or registered UI resources."""
        if configured_mime_types is None:
            catalog = self._resolve_effective()
            configured_mime_types = (
                *[res.mimeType for res in catalog.resources.values() if res.uri.startswith("ui://")],
                *[
                    entry.mimeType
                    for entry in catalog.resource_templates.values()
                    if entry.uriTemplate.startswith("ui://")
                ],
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

    def has_a2ui_surface(self) -> bool:
        """Return True when any effective A2UI resource, template, tool binding, or reserved tool exists."""
        catalog = self._resolve_effective()
        if any(uri.startswith(A2UI_URI_PREFIX) for uri in catalog.resources):
            return True
        if any(uri_t.startswith(A2UI_URI_PREFIX) for uri_t in catalog.resource_templates):
            return True
        return any(
            name.startswith("a2ui_") or isinstance((spec.meta or {}).get(A2UI_MCP_EXTENSION), Mapping)
            for name, (spec, _) in catalog.tools.items()
        )

    def a2ui_binding(
        self,
        *,
        enabled: bool | None = None,
        catalog_ids: Sequence[str] = (A2UI_DEFAULT_CATALOG_ID,),
        accept_inline_catalogs: bool = False,
        configured_mime_types: Sequence[str] | None = None,
    ) -> ExtensionBinding | None:
        """Project A2UI v1.0 ``org.a2ui/ui`` capability from explicit policy or registered A2UI surfaces."""
        if enabled is False:
            return None
        if enabled is None:
            has_configured_mime = configured_mime_types is not None and (
                A2UI_MIME_TYPE in {_normalize_mime_type(mime) for mime in configured_mime_types}
            )
            if not has_configured_mime and not self.has_a2ui_surface():
                return None
        a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
        return cast(
            "ExtensionBinding",
            a2ui_mod.build_a2ui_extension_binding(
                catalog_ids=catalog_ids,
                accept_inline_catalogs=accept_inline_catalogs,
            ),
        )

    @staticmethod
    def mcp_tool_visible(
        spec: ToolSpec,
        *,
        apps_enabled: bool,
        hide_app_only: bool = True,
        audience: MCPAppAudience = "host",
        a2ui_enabled: bool = False,
    ) -> bool:
        """Apply SEP-1865 and A2UI visibility to both listing and dispatch for a trusted audience.

        Hosts can discover and route tools for their model and UI frames. Reserved
        ``a2ui_*`` tools are app-only and require an accepted ``org.a2ui/ui`` capability.
        Peer capabilities alone do not authorize tools.
        """
        if spec.name.startswith("a2ui_"):
            if audience == "model":
                return False
            return a2ui_enabled

        ui_vis = _explicit_ui_visibility(spec)
        a2ui_vis = _explicit_a2ui_visibility(spec)
        if ui_vis is None and a2ui_vis is None:
            return True
        if a2ui_vis is None:
            visibility = ui_vis if ui_vis is not None else frozenset({"app", "model"})
            if audience == "app":
                return apps_enabled and "app" in visibility
            if audience == "model":
                return "model" in visibility
            if "model" in visibility:
                return True
            return "app" in visibility and (apps_enabled or not hide_app_only)
        if ui_vis is None:
            if audience == "app":
                return a2ui_enabled and "app" in a2ui_vis
            if audience == "model":
                return "model" in a2ui_vis
            if "model" in a2ui_vis:
                return True
            return "app" in a2ui_vis and (a2ui_enabled or not hide_app_only)

        if audience == "app":
            return (apps_enabled and "app" in ui_vis) or (a2ui_enabled and "app" in a2ui_vis)
        if audience == "model":
            return "model" in ui_vis or "model" in a2ui_vis
        if "model" in ui_vis or "model" in a2ui_vis:
            return True
        return ("app" in ui_vis and (apps_enabled or not hide_app_only)) or (
            "app" in a2ui_vis and (a2ui_enabled or not hide_app_only)
        )

    def project_mcp_tool(
        self,
        spec: ToolSpec,
        *,
        apps_enabled: bool,
        a2ui_enabled: bool = False,
    ) -> dict[str, Any]:
        """Project a tool with canonical SEP-1865 and A2UI metadata only for compatible peers.

        The mapping is stored per tool name, ``apps_enabled``, and ``a2ui_enabled`` and
        returned again while the same ``spec`` is registered. Callers copy it before mutating it.
        """
        key = (spec.name, apps_enabled, a2ui_enabled)
        stored = self._projections.get(key)
        if stored is not None and stored[0] is spec:
            return stored[1]
        item = _project_tool(spec, apps_enabled=apps_enabled, a2ui_enabled=a2ui_enabled)
        self._projections[key] = (spec, item)
        return item

    def register_resource(
        self,
        resource: ResourceEntry,
        *,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> None:
        """Register a static resource descriptor with optional tags and enabled state."""
        if resource.uri.startswith("ui://") and _normalize_mime_type(resource.mimeType) == UI_MIME_TYPE:
            resource = msgspec.structs.replace(resource, mimeType=UI_MIME_TYPE)
        elif resource.uri.startswith(A2UI_URI_PREFIX) and _normalize_mime_type(resource.mimeType) == A2UI_MIME_TYPE:
            resource = msgspec.structs.replace(resource, mimeType=A2UI_MIME_TYPE)
        resolved_tags = _extract_component_tags(tags, resource, resource.meta)
        self._resources[resource.uri] = resource
        self._resource_tags[resource.uri] = resolved_tags
        if enabled:
            self._disabled_resources.discard(resource.uri)
        else:
            self._disabled_resources.add(resource.uri)
        self._invalidate_views()
        if self._has_dynamic_pipeline():
            self._rebuild_schema_cache()
        else:
            self.schema_cache.put(f"resource:{resource.uri}", _resource_digest_bytes(resource))
        self._notify("resources")

    def unregister_resource(self, uri: str) -> bool:
        """Remove a static resource (or matching resource template) by URI and emit ``list_changed``."""
        removed = False
        if uri in self._resources:
            self._resources.pop(uri, None)
            self._resource_tags.pop(uri, None)
            self._disabled_resources.discard(uri)
            removed = True
        if uri in self._templates:
            self._templates.pop(uri, None)
            self._template_patterns.pop(uri, None)
            self._template_tags.pop(uri, None)
            self._disabled_templates.discard(uri)
            removed = True
        if not removed:
            return False
        self._invalidate_views()
        self._rebuild_schema_cache()
        self._notify("resources")
        return True

    def get_resource(self, uri: str) -> ResourceEntry | None:
        """Retrieve an effective, enabled static resource descriptor by exact URI."""
        return self._resolve_effective().resources.get(uri)

    def list_resources(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[ResourceEntry]:
        """Return all effective static resources sorted by URI, optionally filtered by tags."""
        catalog = self._resolve_effective()
        view = self._sorted_resources
        if view is None:
            view = tuple(catalog.resources[k] for k in sorted(catalog.resources))
            self._sorted_resources = view
        if include_tags is None and exclude_tags is None:
            return list(view)
        inc = coerce_tags(include_tags) if include_tags is not None else None
        exc = coerce_tags(exclude_tags)
        return [
            entry
            for entry in view
            if matches_tag_filter(catalog.resource_tags.get(entry.uri, frozenset()), include_tags=inc, exclude_tags=exc)
        ]

    def register_resource_template(
        self,
        template: ResourceTemplateEntry,
        *,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> None:
        """Register a dynamic URI template resource descriptor with optional tags and enabled state."""
        if template.uriTemplate.startswith("ui://") and _normalize_mime_type(template.mimeType) == UI_MIME_TYPE:
            template = msgspec.structs.replace(template, mimeType=UI_MIME_TYPE)
        elif (
            template.uriTemplate.startswith(A2UI_URI_PREFIX)
            and _normalize_mime_type(template.mimeType) == A2UI_MIME_TYPE
        ):
            template = msgspec.structs.replace(template, mimeType=A2UI_MIME_TYPE)
        resolved_tags = _extract_component_tags(tags, template, template.meta)
        self._templates[template.uriTemplate] = template
        self._template_tags[template.uriTemplate] = resolved_tags
        self._template_patterns[template.uriTemplate] = (
            re.compile("^" + _TEMPLATE_VARIABLE.sub(r"([^/]+)", template.uriTemplate) + "$"),
            tuple(_TEMPLATE_VARIABLE.findall(template.uriTemplate)),
        )
        if enabled:
            self._disabled_templates.discard(template.uriTemplate)
        else:
            self._disabled_templates.add(template.uriTemplate)
        self._invalidate_views()
        if self._has_dynamic_pipeline():
            self._rebuild_schema_cache()
        else:
            self.schema_cache.put(f"template:{template.uriTemplate}", _template_digest_bytes(template))
        self._notify("resources")

    def unregister_resource_template(self, uri_template: str) -> bool:
        """Remove a dynamic resource template by URI template string and emit ``list_changed``."""
        if uri_template not in self._templates:
            return False
        self._templates.pop(uri_template, None)
        self._template_patterns.pop(uri_template, None)
        self._template_tags.pop(uri_template, None)
        self._disabled_templates.discard(uri_template)
        self._invalidate_views()
        self._rebuild_schema_cache()
        self._notify("resources")
        return True

    def validate_ui_links(self, *, allowed_mime_types: Sequence[str] = (UI_MIME_TYPE,)) -> None:
        """Verify all ``ui://`` and ``a2ui://`` resources and tool UI links resolve with allowed MIME types."""
        allowed = {_normalize_mime_type(mime) for mime in allowed_mime_types if mime.strip()}
        catalog = self._resolve_effective()

        for res in catalog.resources.values():
            if res.uri.startswith("ui://") and _normalize_mime_type(res.mimeType) not in allowed:
                raise ImproperConfigurationError(
                    f"UI resource {res.uri!r} has disallowed mimeType {res.mimeType!r}; expected one of {tuple(allowed_mime_types)}"
                )
            if res.uri.startswith(A2UI_URI_PREFIX) and _normalize_mime_type(res.mimeType) != A2UI_MIME_TYPE:
                raise ImproperConfigurationError(
                    f"A2UI resource {res.uri!r} has disallowed mimeType {res.mimeType!r}; expected {A2UI_MIME_TYPE!r}"
                )

        for tmpl in catalog.resource_templates.values():
            if tmpl.uriTemplate.startswith("ui://") and _normalize_mime_type(tmpl.mimeType) not in allowed:
                raise ImproperConfigurationError(
                    f"UI resource template {tmpl.uriTemplate!r} has disallowed mimeType {tmpl.mimeType!r}; expected one of {tuple(allowed_mime_types)}"
                )
            if tmpl.uriTemplate.startswith(A2UI_URI_PREFIX) and _normalize_mime_type(tmpl.mimeType) != A2UI_MIME_TYPE:
                raise ImproperConfigurationError(
                    f"A2UI resource template {tmpl.uriTemplate!r} has disallowed mimeType {tmpl.mimeType!r}; expected {A2UI_MIME_TYPE!r}"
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

            a2ui_meta = (spec.meta or {}).get(A2UI_MCP_EXTENSION)
            if isinstance(a2ui_meta, Mapping):
                if "visibility" in a2ui_meta and _read_ui_visibility(a2ui_meta["visibility"]) is None:
                    msg = f"Tool {spec.name!r} specifies invalid A2UI visibility; expected model and/or app"
                    raise ImproperConfigurationError(msg)
                raw_a2ui_uri = a2ui_meta.get("resourceUri")
                if raw_a2ui_uri is not None:
                    if (
                        not isinstance(raw_a2ui_uri, str)
                        or not raw_a2ui_uri.startswith(A2UI_URI_PREFIX)
                        or raw_a2ui_uri == A2UI_URI_PREFIX
                    ):
                        raise ImproperConfigurationError(
                            f"Tool {spec.name!r} specifies invalid A2UI resourceUri {raw_a2ui_uri!r}; expected 'a2ui://...'"
                        )
                    a2ui_target: ResourceEntry | ResourceTemplateEntry | None = self.get_resource(raw_a2ui_uri)
                    if a2ui_target is None:
                        matched_a2ui = self.match_resource_template(raw_a2ui_uri)
                        a2ui_target = matched_a2ui[0] if matched_a2ui is not None else None
                    if a2ui_target is None:
                        raise ImproperConfigurationError(
                            f"Tool {spec.name!r} references missing A2UI resource {raw_a2ui_uri!r}"
                        )
                    if _normalize_mime_type(a2ui_target.mimeType) != A2UI_MIME_TYPE:
                        raise ImproperConfigurationError(
                            f"A2UI resource {raw_a2ui_uri!r} referenced by tool {spec.name!r} has disallowed mimeType {a2ui_target.mimeType!r}; expected {A2UI_MIME_TYPE!r}"
                        )

    def list_resource_templates(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[ResourceTemplateEntry]:
        """Return all effective resource templates sorted by template string, optionally filtered by tags."""
        catalog = self._resolve_effective()
        view = self._sorted_templates
        if view is None:
            view = tuple(catalog.resource_templates[k] for k in sorted(catalog.resource_templates))
            self._sorted_templates = view
        if include_tags is None and exclude_tags is None:
            return list(view)
        inc = coerce_tags(include_tags) if include_tags is not None else None
        exc = coerce_tags(exclude_tags)
        return [
            entry
            for entry in view
            if matches_tag_filter(
                catalog.template_tags.get(entry.uriTemplate, frozenset()), include_tags=inc, exclude_tags=exc
            )
        ]

    def match_resource_template(self, uri: str) -> tuple[ResourceTemplateEntry, dict[str, str]] | None:
        """Match an incoming URI against effective URI templates and extract variables."""
        for pattern, param_names, template in self._effective_compiled_templates():
            match = pattern.match(uri)
            if match:
                return template, dict(zip(param_names, match.groups(), strict=False))
        return None

    def register_prompt(
        self,
        prompt: PromptEntry,
        *,
        tags: Collection[str] | None = None,
        enabled: bool = True,
    ) -> None:
        """Register a prompt template descriptor with optional tags and enabled state."""
        resolved_tags = _extract_component_tags(tags, prompt, prompt.meta)
        self._prompts[prompt.name] = prompt
        self._prompt_tags[prompt.name] = resolved_tags
        if enabled:
            self._disabled_prompts.discard(prompt.name)
        else:
            self._disabled_prompts.add(prompt.name)
        self._invalidate_views()
        if self._has_dynamic_pipeline():
            self._rebuild_schema_cache()
        else:
            self.schema_cache.put(f"prompt:{prompt.name}", _prompt_digest_bytes(prompt))
        self._notify("prompts")

    def unregister_prompt(self, name: str) -> bool:
        """Remove a registered prompt template by name and emit ``list_changed``."""
        if name not in self._prompts:
            return False
        self._prompts.pop(name, None)
        self._prompt_tags.pop(name, None)
        self._disabled_prompts.discard(name)
        self._invalidate_views()
        self._rebuild_schema_cache()
        self._notify("prompts")
        return True

    def get_prompt(self, name: str) -> PromptEntry | None:
        """Retrieve an effective, enabled prompt template by name."""
        return self._resolve_effective().prompts.get(name)

    def list_prompts(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[PromptEntry]:
        """Return all effective prompt templates sorted by name, optionally filtered by tags."""
        catalog = self._resolve_effective()
        view = self._sorted_prompts
        if view is None:
            view = tuple(catalog.prompts[k] for k in sorted(catalog.prompts))
            self._sorted_prompts = view
        if include_tags is None and exclude_tags is None:
            return list(view)
        inc = coerce_tags(include_tags) if include_tags is not None else None
        exc = coerce_tags(exclude_tags)
        return [
            entry
            for entry in view
            if matches_tag_filter(catalog.prompt_tags.get(entry.name, frozenset()), include_tags=inc, exclude_tags=exc)
        ]

    def register_completion(self, name: str, callback: Callable[..., Any]) -> None:
        """Register a completion handler for an argument or resource."""
        self._completions[name] = (callback, callable_shape(callback))

    def unregister_completion(self, name: str) -> bool:
        """Remove a registered completion handler by reference name."""
        return self._completions.pop(name, None) is not None

    def get_completion(self, name: str) -> Callable[..., Any] | None:
        """Retrieve a completion callback by name."""
        entry = self._completions.get(name)
        return entry[0] if entry is not None else None

    def get_completion_shape(self, name: str) -> tuple[Callable[..., Any], CallableShape] | None:
        """Retrieve a completion callback with the call shape stored at registration."""
        return self._completions.get(name)

    def list_completions(self) -> dict[str, tuple[Callable[..., Any], CallableShape]]:
        """Return a shallow copy of registered completion callbacks and call shapes."""
        return dict(self._completions)

    def enable(
        self,
        kind: ComponentKind | None = None,
        name: str | None = None,
        *,
        tags: Collection[str] | None = None,
    ) -> bool:
        """Enable one component by ``(kind, name)`` or all components matching ``tags``."""
        return self._set_enabled_state(enabled=True, kind=kind, name=name, tags=tags)

    def disable(
        self,
        kind: ComponentKind | None = None,
        name: str | None = None,
        *,
        tags: Collection[str] | None = None,
    ) -> bool:
        """Disable one component by ``(kind, name)`` or all components matching ``tags``."""
        return self._set_enabled_state(enabled=False, kind=kind, name=name, tags=tags)

    def enable_tool(self, name: str) -> bool:
        """Enable a tool by name and return True when its state changed."""
        return self.enable("tool", name)

    def disable_tool(self, name: str) -> bool:
        """Disable a tool by name and return True when its state changed."""
        return self.disable("tool", name)

    def enable_resource(self, uri: str) -> bool:
        """Enable a resource or template by URI and return True when its state changed."""
        return self.enable("resource", uri)

    def disable_resource(self, uri: str) -> bool:
        """Disable a resource or template by URI and return True when its state changed."""
        return self.disable("resource", uri)

    def enable_prompt(self, name: str) -> bool:
        """Enable a prompt by name and return True when its state changed."""
        return self.enable("prompt", name)

    def disable_prompt(self, name: str) -> bool:
        """Disable a prompt by name and return True when its state changed."""
        return self.disable("prompt", name)

    def is_enabled(self, kind: ComponentKind, name: str) -> bool:
        """Return True when the named component is registered and currently enabled."""
        normalized = _normalize_component_kind(kind)
        if normalized == "tool":
            return (name in self._entries or name in self._resolve_effective().tools) and (
                name not in self._disabled_tools
            )
        if normalized == "resource":
            if name in self._resources:
                return name not in self._disabled_resources
            if name in self._templates:
                return name not in self._disabled_templates
            effective = self._resolve_effective()
            return (name in effective.resources and name not in self._disabled_resources) or (
                name in effective.resource_templates and name not in self._disabled_templates
            )
        if normalized == "resource_template":
            return (name in self._templates or name in self._resolve_effective().resource_templates) and (
                name not in self._disabled_templates
            )
        return (name in self._prompts or name in self._resolve_effective().prompts) and (
            name not in self._disabled_prompts
        )

    def get_tags(self, kind: ComponentKind, name: str) -> frozenset[str]:
        """Return the normalized ``frozenset[str]`` tags attached to a component."""
        normalized = _normalize_component_kind(kind)
        effective = self._resolve_effective()
        if normalized == "tool":
            if name in effective.tool_tags:
                return effective.tool_tags[name]
            return self._tool_tags.get(name, frozenset())
        if normalized == "resource":
            if name in effective.resource_tags:
                return effective.resource_tags[name]
            if name in effective.template_tags:
                return effective.template_tags[name]
            if name in self._resource_tags:
                return self._resource_tags[name]
            return self._template_tags.get(name, frozenset())
        if normalized == "resource_template":
            if name in effective.template_tags:
                return effective.template_tags[name]
            return self._template_tags.get(name, frozenset())
        if name in effective.prompt_tags:
            return effective.prompt_tags[name]
        return self._prompt_tags.get(name, frozenset())

    def set_tags(self, kind: ComponentKind, name: str, tags: Collection[str]) -> frozenset[str]:
        """Replace tags on a registered component and refresh effective visibility, ETag, and listeners."""
        normalized = _normalize_component_kind(kind)
        coerced = coerce_tags(tags)
        before = self._catalog_fingerprint()
        if normalized == "tool":
            if name not in self._entries:
                msg = f"Unknown tool: {name}"
                raise KeyError(msg)
            self._tool_tags[name] = coerced
            notify_kind: RegistryChangeKind = "tools"
        elif normalized == "resource":
            if name in self._resources:
                self._resource_tags[name] = coerced
            elif name in self._templates:
                self._template_tags[name] = coerced
            else:
                msg = f"Unknown resource: {name}"
                raise KeyError(msg)
            notify_kind = "resources"
        elif normalized == "resource_template":
            if name not in self._templates:
                msg = f"Unknown resource template: {name}"
                raise KeyError(msg)
            self._template_tags[name] = coerced
            notify_kind = "resources"
        else:
            if name not in self._prompts:
                msg = f"Unknown prompt: {name}"
                raise KeyError(msg)
            self._prompt_tags[name] = coerced
            notify_kind = "prompts"
        self._invalidate_views()
        after = self._catalog_fingerprint()
        if after != before:
            self._rebuild_schema_cache()
            self._notify(notify_kind)
        return coerced

    def set_tag_filters(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> None:
        """Update registry-level ``include_tags`` and ``exclude_tags`` filters and emit change notifications."""
        new_include = coerce_tags(include_tags) if include_tags is not None else None
        new_exclude = coerce_tags(exclude_tags)
        if new_include == self._include_tags and new_exclude == self._exclude_tags:
            return
        before = self._catalog_fingerprint()
        self._include_tags = new_include
        self._exclude_tags = new_exclude
        self._invalidate_views()
        after = self._catalog_fingerprint()
        self._rebuild_schema_cache()
        self._notify_diff(before, after)

    def add_transform(self, transform: ComponentTransform) -> None:
        """Append a ``ComponentTransform`` to the catalog pipeline, rebuild digests, and emit ``list_changed``."""
        before = self._catalog_fingerprint()
        self._transforms.append(transform)
        self._invalidate_views()
        after = self._catalog_fingerprint()
        self._rebuild_schema_cache()
        self._notify_diff(before, after)

    def remove_transform(self, transform: ComponentTransform) -> bool:
        """Remove a previously added ``ComponentTransform`` and emit ``list_changed`` for changed families."""
        try:
            idx = self._transforms.index(transform)
        except ValueError:
            return False
        before = self._catalog_fingerprint()
        self._transforms.pop(idx)
        self._invalidate_views()
        after = self._catalog_fingerprint()
        self._rebuild_schema_cache()
        self._notify_diff(before, after)
        return True

    def effective_catalog(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> ComponentCatalog:
        """Return the effective transformed ``ComponentCatalog``, optionally narrowed by tag filters."""
        catalog = self._resolve_effective()
        if include_tags is None and exclude_tags is None:
            return catalog
        inc = coerce_tags(include_tags) if include_tags is not None else None
        exc = coerce_tags(exclude_tags)
        return ComponentCatalog(
            tools={
                k: v
                for k, v in catalog.tools.items()
                if matches_tag_filter(catalog.tool_tags.get(k, frozenset()), include_tags=inc, exclude_tags=exc)
            },
            tool_tags={
                k: v for k, v in catalog.tool_tags.items() if matches_tag_filter(v, include_tags=inc, exclude_tags=exc)
            },
            resources={
                k: v
                for k, v in catalog.resources.items()
                if matches_tag_filter(catalog.resource_tags.get(k, frozenset()), include_tags=inc, exclude_tags=exc)
            },
            resource_tags={
                k: v
                for k, v in catalog.resource_tags.items()
                if matches_tag_filter(v, include_tags=inc, exclude_tags=exc)
            },
            resource_templates={
                k: v
                for k, v in catalog.resource_templates.items()
                if matches_tag_filter(catalog.template_tags.get(k, frozenset()), include_tags=inc, exclude_tags=exc)
            },
            template_tags={
                k: v
                for k, v in catalog.template_tags.items()
                if matches_tag_filter(v, include_tags=inc, exclude_tags=exc)
            },
            prompts={
                k: v
                for k, v in catalog.prompts.items()
                if matches_tag_filter(catalog.prompt_tags.get(k, frozenset()), include_tags=inc, exclude_tags=exc)
            },
            prompt_tags={
                k: v
                for k, v in catalog.prompt_tags.items()
                if matches_tag_filter(v, include_tags=inc, exclude_tags=exc)
            },
        )

    def notify_external_change(
        self,
        token: str,
        kinds: Iterable[RegistryChangeKind] = ("tools", "resources", "prompts"),
    ) -> None:
        """Record an external mount mutation (such as a live proxy), invalidate ETag, and notify listeners."""
        self._external_digest_tokens.append(token)
        self._invalidate_views()
        self._rebuild_schema_cache()
        for kind in kinds:
            self._notify(kind)

    def register_controller(self, controller: Any) -> None:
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
                self.register_tool(t, tags=ctrl_tags | _extract_component_tags(None, t, t.spec.meta))
        get_resources = getattr(inst, "get_resources", None)
        if callable(get_resources):
            for r in cast("Iterable[ResourceEntry]", get_resources()):
                self.register_resource(r, tags=ctrl_tags | _extract_component_tags(None, r, r.meta))
        get_resource_templates = getattr(inst, "get_resource_templates", None)
        if callable(get_resource_templates):
            for rt in cast("Iterable[ResourceTemplateEntry]", get_resource_templates()):
                self.register_resource_template(rt, tags=ctrl_tags | _extract_component_tags(None, rt, rt.meta))
        get_prompts = getattr(inst, "get_prompts", None)
        if callable(get_prompts):
            for p in cast("Iterable[PromptEntry]", get_prompts()):
                self.register_prompt(p, tags=ctrl_tags | _extract_component_tags(None, p, p.meta))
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

    def _set_enabled_state(
        self,
        *,
        enabled: bool,
        kind: ComponentKind | None,
        name: str | None,
        tags: Collection[str] | None,
    ) -> bool:
        if name is not None and tags is not None:
            msg = "Specify either 'name' or 'tags', not both"
            raise ValueError(msg)
        if name is None and tags is None:
            msg = "Specify either 'name' or 'tags'"
            raise ValueError(msg)

        changed_kinds: list[RegistryChangeKind] = []
        if name is not None:
            if kind is None:
                msg = "'kind' is required when enabling or disabling a single component by name"
                raise ValueError(msg)
            normalized = _normalize_component_kind(kind)
            if self._toggle_single(normalized, name, enabled=enabled):
                changed_kinds.append(_change_kind_for(normalized))
        else:
            target_tags = coerce_tags(tags)
            if not target_tags:
                return False
            kinds_to_scan: tuple[ComponentKind, ...] = (
                (_normalize_component_kind(kind),) if kind is not None else ("tool", "resource", "prompt")
            )
            effective = self._resolve_effective()
            for scan_kind in kinds_to_scan:
                if self._toggle_by_tags(scan_kind, target_tags, enabled=enabled, effective=effective):
                    change_kind = _change_kind_for(scan_kind)
                    if change_kind not in changed_kinds:
                        changed_kinds.append(change_kind)

        if not changed_kinds:
            return False
        self._invalidate_views()
        self._rebuild_schema_cache()
        for change_kind in changed_kinds:
            self._notify(change_kind)
        return True

    def _toggle_single(self, kind: ComponentKind, name: str, *, enabled: bool) -> bool:
        effective = self._resolve_effective()
        if kind == "tool":
            if name not in self._entries and name not in effective.tools and name not in self._disabled_tools:
                return False
            return self._mutate_disabled_set(self._disabled_tools, name, enabled=enabled)
        if kind == "resource":
            changed = False
            if name in self._resources or name in effective.resources or name in self._disabled_resources:
                changed |= self._mutate_disabled_set(self._disabled_resources, name, enabled=enabled)
            if name in self._templates or name in effective.resource_templates or name in self._disabled_templates:
                changed |= self._mutate_disabled_set(self._disabled_templates, name, enabled=enabled)
            return changed
        if kind == "resource_template":
            if (
                name not in self._templates
                and name not in effective.resource_templates
                and name not in self._disabled_templates
            ):
                return False
            return self._mutate_disabled_set(self._disabled_templates, name, enabled=enabled)
        if name not in self._prompts and name not in effective.prompts and name not in self._disabled_prompts:
            return False
        return self._mutate_disabled_set(self._disabled_prompts, name, enabled=enabled)

    def _toggle_by_tags(
        self,
        kind: ComponentKind,
        target_tags: frozenset[str],
        *,
        enabled: bool,
        effective: ComponentCatalog,
    ) -> bool:
        if kind == "tool":
            raw_map: dict[str, frozenset[str]] = self._tool_tags
            eff_map: dict[str, frozenset[str]] = effective.tool_tags
            disabled_set = self._disabled_tools
        elif kind == "resource":
            raw_map = self._resource_tags
            eff_map = effective.resource_tags
            disabled_set = self._disabled_resources
        elif kind == "resource_template":
            raw_map = self._template_tags
            eff_map = effective.template_tags
            disabled_set = self._disabled_templates
        else:
            raw_map = self._prompt_tags
            eff_map = effective.prompt_tags
            disabled_set = self._disabled_prompts

        matched_keys: set[str] = {key for key, tag_set in raw_map.items() if tag_set & target_tags}
        matched_keys.update(key for key, tag_set in eff_map.items() if tag_set & target_tags)
        changed = False
        for key in sorted(matched_keys):
            changed |= self._mutate_disabled_set(disabled_set, key, enabled=enabled)
        if kind == "resource":
            changed |= self._toggle_by_tags("resource_template", target_tags, enabled=enabled, effective=effective)
        return changed

    @staticmethod
    def _mutate_disabled_set(disabled_set: set[str], key: str, *, enabled: bool) -> bool:
        if enabled:
            if key not in disabled_set:
                return False
            disabled_set.discard(key)
            return True
        if key in disabled_set:
            return False
        disabled_set.add(key)
        return True

    def _has_dynamic_pipeline(self) -> bool:
        return bool(
            self._transforms
            or self._include_tags is not None
            or self._exclude_tags
            or self._disabled_tools
            or self._disabled_resources
            or self._disabled_templates
            or self._disabled_prompts
            or self._external_digest_tokens
        )

    def _invalidate_views(self, *, drop_projection: str | None = None) -> None:
        self._effective = None
        self._sorted_entries = {}
        self._sorted_resources = None
        self._sorted_templates = None
        self._sorted_prompts = None
        self._compiled_templates = None
        if drop_projection is None:
            self._projections = {}
        else:
            self._projections = {k: v for k, v in self._projections.items() if k[0] != drop_projection}

    def _resolve_effective(self) -> ComponentCatalog:
        if self._effective is not None:
            return self._effective

        inc = self._include_tags
        exc = self._exclude_tags

        tools: dict[str, tuple[ToolSpec, Tool]] = {}
        tool_tags: dict[str, frozenset[str]] = {}
        for name, entry in self._entries.items():
            if name in self._disabled_tools:
                continue
            item_tags = self._tool_tags.get(name, frozenset())
            if not matches_tag_filter(item_tags, include_tags=inc, exclude_tags=exc):
                continue
            tools[name] = entry
            tool_tags[name] = item_tags

        resources: dict[str, ResourceEntry] = {}
        resource_tags: dict[str, frozenset[str]] = {}
        for uri, res_entry in self._resources.items():
            if uri in self._disabled_resources:
                continue
            item_tags = self._resource_tags.get(uri, frozenset())
            if not matches_tag_filter(item_tags, include_tags=inc, exclude_tags=exc):
                continue
            resources[uri] = res_entry
            resource_tags[uri] = item_tags

        templates: dict[str, ResourceTemplateEntry] = {}
        template_tags: dict[str, frozenset[str]] = {}
        for uri_t, tmpl_entry in self._templates.items():
            if uri_t in self._disabled_templates:
                continue
            item_tags = self._template_tags.get(uri_t, frozenset())
            if not matches_tag_filter(item_tags, include_tags=inc, exclude_tags=exc):
                continue
            templates[uri_t] = tmpl_entry
            template_tags[uri_t] = item_tags

        prompts: dict[str, PromptEntry] = {}
        prompt_tags: dict[str, frozenset[str]] = {}
        for name, prompt_entry in self._prompts.items():
            if name in self._disabled_prompts:
                continue
            item_tags = self._prompt_tags.get(name, frozenset())
            if not matches_tag_filter(item_tags, include_tags=inc, exclude_tags=exc):
                continue
            prompts[name] = prompt_entry
            prompt_tags[name] = item_tags

        catalog = ComponentCatalog(
            tools=tools,
            tool_tags=tool_tags,
            resources=resources,
            resource_tags=resource_tags,
            resource_templates=templates,
            template_tags=template_tags,
            prompts=prompts,
            prompt_tags=prompt_tags,
        )
        for transform in self._transforms:
            catalog = transform.apply(catalog)

        if self._transforms and (
            self._disabled_tools or self._disabled_resources or self._disabled_templates or self._disabled_prompts
        ):
            catalog = ComponentCatalog(
                tools={k: v for k, v in catalog.tools.items() if k not in self._disabled_tools},
                tool_tags={k: v for k, v in catalog.tool_tags.items() if k not in self._disabled_tools},
                resources={k: v for k, v in catalog.resources.items() if k not in self._disabled_resources},
                resource_tags={k: v for k, v in catalog.resource_tags.items() if k not in self._disabled_resources},
                resource_templates={
                    k: v for k, v in catalog.resource_templates.items() if k not in self._disabled_templates
                },
                template_tags={k: v for k, v in catalog.template_tags.items() if k not in self._disabled_templates},
                prompts={k: v for k, v in catalog.prompts.items() if k not in self._disabled_prompts},
                prompt_tags={k: v for k, v in catalog.prompt_tags.items() if k not in self._disabled_prompts},
            )

        self._effective = catalog
        return catalog

    def _effective_compiled_templates(self) -> tuple[_CompiledTemplate, ...]:
        compiled = self._compiled_templates
        if compiled is not None:
            return compiled
        catalog = self._resolve_effective()
        entries: list[_CompiledTemplate] = []
        for uri_t, entry in catalog.resource_templates.items():
            cached_pattern = self._template_patterns.get(uri_t)
            if cached_pattern is None:
                pattern = re.compile("^" + _TEMPLATE_VARIABLE.sub(r"([^/]+)", uri_t) + "$")
                param_names = tuple(_TEMPLATE_VARIABLE.findall(uri_t))
            else:
                pattern, param_names = cached_pattern
            entries.append((pattern, param_names, entry))
        compiled = tuple(entries)
        self._compiled_templates = compiled
        return compiled

    def _catalog_fingerprint(self) -> tuple[dict[str, bytes], dict[str, bytes], dict[str, bytes]]:
        catalog = self._resolve_effective()
        tools_fp = {
            name: _tool_digest_bytes(spec) + encode_json_bytes(sorted(catalog.tool_tags.get(name, frozenset())))
            for name, (spec, _) in catalog.tools.items()
        }
        resources_fp: dict[str, bytes] = {
            f"r:{uri}": _resource_digest_bytes(entry)
            + encode_json_bytes(sorted(catalog.resource_tags.get(uri, frozenset())))
            for uri, entry in catalog.resources.items()
        }
        for uri_t, tmpl in catalog.resource_templates.items():
            resources_fp[f"t:{uri_t}"] = _template_digest_bytes(tmpl) + encode_json_bytes(
                sorted(catalog.template_tags.get(uri_t, frozenset()))
            )
        prompts_fp = {
            name: _prompt_digest_bytes(entry) + encode_json_bytes(sorted(catalog.prompt_tags.get(name, frozenset())))
            for name, entry in catalog.prompts.items()
        }
        return tools_fp, resources_fp, prompts_fp

    def _notify_diff(
        self,
        before: tuple[dict[str, bytes], dict[str, bytes], dict[str, bytes]],
        after: tuple[dict[str, bytes], dict[str, bytes], dict[str, bytes]],
    ) -> None:
        if before[0] != after[0]:
            self._notify("tools")
        if before[1] != after[1]:
            self._notify("resources")
        if before[2] != after[2]:
            self._notify("prompts")

    def _rebuild_schema_cache(self) -> None:
        catalog = self._resolve_effective()
        if not self._custom_schema_cache:
            cache = SchemaDigestCache()
            for name, (spec, _) in catalog.tools.items():
                cache.put(f"tool:{name}", _tool_digest_bytes(spec))
            for uri, resource in catalog.resources.items():
                cache.put(f"resource:{uri}", _resource_digest_bytes(resource))
            for uri_t, template in catalog.resource_templates.items():
                cache.put(f"template:{uri_t}", _template_digest_bytes(template))
            for name, prompt in catalog.prompts.items():
                cache.put(f"prompt:{name}", _prompt_digest_bytes(prompt))
            for idx, token in enumerate(self._external_digest_tokens):
                cache.put(f"external:{idx}", token.encode("utf-8"))
            self.schema_cache = cache
            return

        for name, (spec, _) in catalog.tools.items():
            self.schema_cache.put(f"tool:{name}", _tool_digest_bytes(spec))
        for uri, resource in catalog.resources.items():
            self.schema_cache.put(f"resource:{uri}", _resource_digest_bytes(resource))
        for uri_t, template in catalog.resource_templates.items():
            self.schema_cache.put(f"template:{uri_t}", _template_digest_bytes(template))
        for name, prompt in catalog.prompts.items():
            self.schema_cache.put(f"prompt:{name}", _prompt_digest_bytes(prompt))
        state_marker = {
            "tools": sorted(catalog.tools),
            "resources": sorted(catalog.resources),
            "templates": sorted(catalog.resource_templates),
            "prompts": sorted(catalog.prompts),
            "external": self._external_digest_tokens,
            "generation": self._generation + 1,
        }
        self.schema_cache.put("__registry__:state", encode_json_bytes(state_marker))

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


def _project_tool(spec: ToolSpec, *, apps_enabled: bool, a2ui_enabled: bool = False) -> dict[str, Any]:
    """Build the MCP tool mapping for ``spec`` preserving independent SEP-1865 and A2UI metadata."""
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
    a2ui = metadata.pop(A2UI_MCP_EXTENSION, None)
    if apps_enabled:
        ui_metadata = dict(ui) if isinstance(ui, Mapping) else {}
        if ui_metadata.get("resourceUri") is None and flat_uri is not None:
            ui_metadata["resourceUri"] = flat_uri
        if ui_metadata:
            metadata["ui"] = ui_metadata
    if a2ui_enabled and isinstance(a2ui, Mapping) and a2ui:
        metadata[A2UI_MCP_EXTENSION] = dict(a2ui)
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


def _explicit_ui_visibility(spec: ToolSpec) -> frozenset[str] | None:
    ui = (spec.meta or {}).get("ui")
    if isinstance(ui, Mapping) and "visibility" in ui:
        return _read_ui_visibility(ui["visibility"]) or frozenset()
    return None


def _explicit_a2ui_visibility(spec: ToolSpec) -> frozenset[str] | None:
    a2ui = (spec.meta or {}).get(A2UI_MCP_EXTENSION)
    if isinstance(a2ui, Mapping) and "visibility" in a2ui:
        return _read_ui_visibility(a2ui["visibility"]) or frozenset()
    return None


def _normalize_component_kind(kind: str) -> ComponentKind:
    lowered = kind.strip().lower()
    if lowered in ("tool", "tools"):
        return "tool"
    if lowered in ("resource", "resources"):
        return "resource"
    if lowered in ("resource_template", "resource_templates", "template", "templates"):
        return "resource_template"
    if lowered in ("prompt", "prompts"):
        return "prompt"
    msg = f"Unsupported MCP component kind {kind!r}; expected 'tool', 'resource', 'resource_template', or 'prompt'"
    raise ValueError(msg)


def _change_kind_for(kind: ComponentKind) -> RegistryChangeKind:
    if kind == "tool":
        return "tools"
    if kind in ("resource", "resource_template"):
        return "resources"
    return "prompts"


def _extract_component_tags(
    explicit: Collection[str] | None,
    obj: Any,
    meta: Mapping[str, Any] | None,
) -> frozenset[str]:
    if explicit is not None:
        return coerce_tags(explicit)
    attr_tags = getattr(obj, "tags", None)
    if isinstance(attr_tags, Collection) and not isinstance(attr_tags, (str, bytes)):
        return coerce_tags(attr_tags)
    if isinstance(meta, Mapping):
        meta_tags = meta.get("tags")
        if isinstance(meta_tags, Collection) and not isinstance(meta_tags, (str, bytes)):
            return coerce_tags(meta_tags)
    return frozenset()


def _tool_digest_bytes(spec: ToolSpec) -> bytes:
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
    return encode_json_bytes(spec_payload)


def _resource_digest_bytes(resource: ResourceEntry) -> bytes:
    res_dict = {
        "uri": resource.uri,
        "name": resource.name,
        "title": resource.title,
        "description": resource.description,
        "mimeType": resource.mimeType,
        "icons": [icon.to_mcp_dict() for icon in resource.icons],
        "meta": resource.meta,
    }
    return encode_json_bytes(res_dict)


def _template_digest_bytes(template: ResourceTemplateEntry) -> bytes:
    tmpl_dict = {
        "uriTemplate": template.uriTemplate,
        "name": template.name,
        "title": template.title,
        "description": template.description,
        "mimeType": template.mimeType,
        "icons": [icon.to_mcp_dict() for icon in template.icons],
        "meta": template.meta,
    }
    return encode_json_bytes(tmpl_dict)


def _prompt_digest_bytes(prompt: PromptEntry) -> bytes:
    prompt_dict = {
        "name": prompt.name,
        "title": prompt.title,
        "description": prompt.description,
        "arguments": [{"name": a.name, "description": a.description, "required": a.required} for a in prompt.arguments],
    }
    return encode_json_bytes(prompt_dict)
