"""Tool, resource, completion, and prompt registration."""

import re
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.agent.core.jsonrpc import CallableShape, callable_shape
from vertebra.agent.core.schema import SchemaDigestCache, Tool, ToolExposure, ToolSpec, strip_docstring_sections
from vertebra.agent.mcp.extensions import ExtensionBinding
from vertebra.agent.mcp.models import (
    A2UI_DEFAULT_CATALOG_ID,
    A2UI_MIME_TYPE,
    A2UI_URI_PREFIX,
    UI_MIME_TYPE,
    PromptEntry,
    ResourceEntry,
    ResourceTemplateEntry,
    coerce_mcp_icons,
)
from vertebra.agent.mcp.registry.catalog import (
    _TEMPLATE_VARIABLE,
    ComponentKind,
    MCPAppAudience,
    RegistryChangeKind,
    _CompiledTemplate,
    _extract_component_tags,
    _merge_annotations,
    _normalize_component_kind,
    _normalize_mime_type,
    _prompt_digest_bytes,
    _resource_digest_bytes,
    _template_digest_bytes,
    _tool_digest_bytes,
    a2ui_binding_for,
    apps_binding_for,
    catalog_fingerprint,
    effective_compiled_templates,
    has_a2ui_surface_for,
    has_dynamic_pipeline,
    infer_http_method_annotations,
    mcp_tool_visible_for,
    project_mcp_tool_for,
    rebuild_schema_cache,
    resolve_effective_catalog,
    resolve_effective_view,
    set_enabled_state,
    validate_ui_links_for,
)
from vertebra.agent.mcp.transforms import ComponentCatalog, ComponentTransform, coerce_tags, matches_tag_filter
from vertebra.agent.tools import build_tools
from vertebra.typing import ToolProvider

if TYPE_CHECKING:
    from vertebra.agent.confirmation import AsyncConfirmationGate
    from vertebra.agent.mcp.routes import WsgiMCPApp

__all__ = (
    "ToolRegistry",
    "discover_app_routes_into",
    "register_controller_into",
    "register_route_handler_into",
    "register_routes_recursive",
)


class ToolRegistry:
    """Central catalog of tools (ToolSpec + Tool), resources, resource templates, and prompts.

    Sorted listings, projected tool mappings, and compiled template patterns are built once
    and reused until the matching ``register_*`` call replaces them. Each rebuilt view is
    stored with one attribute assignment, so a concurrent reader sees the old or the new view.
    """

    __slots__ = (
        "_compiled_templates",
        "_completions",
        "_custom_schema_cache",
        "_disabled_prompts",
        "_disabled_resources",
        "_disabled_templates",
        "_disabled_tools",
        "_effective",
        "_entries",
        "_exclude_tags",
        "_external_digest_tokens",
        "_generation",
        "_include_tags",
        "_listeners",
        "_mcp_app",
        "_projections",
        "_prompt_tags",
        "_prompts",
        "_resource_tags",
        "_resources",
        "_skill_controllers",
        "_sorted_entries",
        "_sorted_prompts",
        "_sorted_resources",
        "_sorted_templates",
        "_template_patterns",
        "_template_tags",
        "_templates",
        "_tool_tags",
        "_transforms",
        "confirmation_gate",
        "infer_http_method_annotations",
        "schema_cache",
    )

    def __init__(
        self,
        schema_cache: SchemaDigestCache | None = None,
        *,
        confirmation_gate: "AsyncConfirmationGate | None" = None,
        infer_http_method_annotations: bool = True,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
        transforms: Sequence[ComponentTransform] = (),
    ) -> None:
        self._mcp_app: WsgiMCPApp | None = None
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
        catalog = resolve_effective_view(self)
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
        if has_dynamic_pipeline(self):
            rebuild_schema_cache(self)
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
        rebuild_schema_cache(self)
        self._notify("tools")
        return True

    def register_provider(
        self,
        provider: ToolProvider,
        *,
        confirmation_gate: "AsyncConfirmationGate | None" = None,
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
        entry = resolve_effective_view(self).tools.get(name)
        return entry[1] if entry is not None else None

    def get_spec(self, name: str) -> ToolSpec | None:
        """Retrieve an immutable effective, enabled ToolSpec by name."""
        entry = resolve_effective_view(self).tools.get(name)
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
        tool_tags = resolve_effective_view(self).tool_tags
        return [
            item
            for item in items
            if matches_tag_filter(tool_tags.get(item[0].name, frozenset()), include_tags=inc, exclude_tags=exc)
        ]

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
        return apps_binding_for(self, configured_mime_types)

    def has_a2ui_surface(self) -> bool:
        """Return True when any effective A2UI resource, template, tool binding, or reserved tool exists."""
        return has_a2ui_surface_for(self)

    def a2ui_binding(
        self,
        *,
        enabled: bool | None = None,
        catalog_ids: Sequence[str] = (A2UI_DEFAULT_CATALOG_ID,),
        accept_inline_catalogs: bool = False,
        configured_mime_types: Sequence[str] | None = None,
    ) -> ExtensionBinding | None:
        """Project A2UI v1.0 ``org.a2ui/ui`` capability from explicit policy or registered A2UI surfaces."""
        return a2ui_binding_for(
            self,
            enabled=enabled,
            catalog_ids=catalog_ids,
            accept_inline_catalogs=accept_inline_catalogs,
            configured_mime_types=configured_mime_types,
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
        return mcp_tool_visible_for(
            spec, apps_enabled=apps_enabled, hide_app_only=hide_app_only, audience=audience, a2ui_enabled=a2ui_enabled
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
        return project_mcp_tool_for(self, spec, apps_enabled=apps_enabled, a2ui_enabled=a2ui_enabled)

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
        if has_dynamic_pipeline(self):
            rebuild_schema_cache(self)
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
        rebuild_schema_cache(self)
        self._notify("resources")
        return True

    def get_resource(self, uri: str) -> ResourceEntry | None:
        """Retrieve an effective, enabled static resource descriptor by exact URI."""
        return resolve_effective_view(self).resources.get(uri)

    def list_resources(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[ResourceEntry]:
        """Return all effective static resources sorted by URI, optionally filtered by tags."""
        catalog = resolve_effective_view(self)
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
        if has_dynamic_pipeline(self):
            rebuild_schema_cache(self)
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
        rebuild_schema_cache(self)
        self._notify("resources")
        return True

    def validate_ui_links(self, *, allowed_mime_types: Sequence[str] = (UI_MIME_TYPE,)) -> None:
        """Verify all ``ui://`` and ``a2ui://`` resources and tool UI links resolve with allowed MIME types."""
        validate_ui_links_for(self, allowed_mime_types=allowed_mime_types)

    def list_resource_templates(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[ResourceTemplateEntry]:
        """Return all effective resource templates sorted by template string, optionally filtered by tags."""
        catalog = resolve_effective_view(self)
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
        for pattern, param_names, template in effective_compiled_templates(self):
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
        if has_dynamic_pipeline(self):
            rebuild_schema_cache(self)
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
        rebuild_schema_cache(self)
        self._notify("prompts")
        return True

    def get_prompt(self, name: str) -> PromptEntry | None:
        """Retrieve an effective, enabled prompt template by name."""
        return resolve_effective_view(self).prompts.get(name)

    def list_prompts(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> list[PromptEntry]:
        """Return all effective prompt templates sorted by name, optionally filtered by tags."""
        catalog = resolve_effective_view(self)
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
        return set_enabled_state(self, enabled=True, kind=kind, name=name, tags=tags)

    def disable(
        self,
        kind: ComponentKind | None = None,
        name: str | None = None,
        *,
        tags: Collection[str] | None = None,
    ) -> bool:
        """Disable one component by ``(kind, name)`` or all components matching ``tags``."""
        return set_enabled_state(self, enabled=False, kind=kind, name=name, tags=tags)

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
            return (name in self._entries or name in resolve_effective_view(self).tools) and (
                name not in self._disabled_tools
            )
        if normalized == "resource":
            if name in self._resources:
                return name not in self._disabled_resources
            if name in self._templates:
                return name not in self._disabled_templates
            effective = resolve_effective_view(self)
            return (name in effective.resources and name not in self._disabled_resources) or (
                name in effective.resource_templates and name not in self._disabled_templates
            )
        if normalized == "resource_template":
            return (name in self._templates or name in resolve_effective_view(self).resource_templates) and (
                name not in self._disabled_templates
            )
        return (name in self._prompts or name in resolve_effective_view(self).prompts) and (
            name not in self._disabled_prompts
        )

    def get_tags(self, kind: ComponentKind, name: str) -> frozenset[str]:
        """Return the normalized ``frozenset[str]`` tags attached to a component."""
        normalized = _normalize_component_kind(kind)
        effective = resolve_effective_view(self)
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
        before = catalog_fingerprint(self)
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
        after = catalog_fingerprint(self)
        if after != before:
            rebuild_schema_cache(self)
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
        before = catalog_fingerprint(self)
        self._include_tags = new_include
        self._exclude_tags = new_exclude
        self._invalidate_views()
        after = catalog_fingerprint(self)
        rebuild_schema_cache(self)
        self._notify_diff(before, after)

    def add_transform(self, transform: ComponentTransform) -> None:
        """Append a ``ComponentTransform`` to the catalog pipeline, rebuild digests, and emit ``list_changed``."""
        before = catalog_fingerprint(self)
        self._transforms.append(transform)
        self._invalidate_views()
        after = catalog_fingerprint(self)
        rebuild_schema_cache(self)
        self._notify_diff(before, after)

    def remove_transform(self, transform: ComponentTransform) -> bool:
        """Remove a previously added ``ComponentTransform`` and emit ``list_changed`` for changed families."""
        try:
            idx = self._transforms.index(transform)
        except ValueError:
            return False
        before = catalog_fingerprint(self)
        self._transforms.pop(idx)
        self._invalidate_views()
        after = catalog_fingerprint(self)
        rebuild_schema_cache(self)
        self._notify_diff(before, after)
        return True

    def effective_catalog(
        self,
        *,
        include_tags: Collection[str] | None = None,
        exclude_tags: Collection[str] | None = None,
    ) -> ComponentCatalog:
        """Return the effective transformed ``ComponentCatalog``, optionally narrowed by tag filters."""
        return resolve_effective_catalog(self, include_tags=include_tags, exclude_tags=exclude_tags)

    def notify_external_change(
        self,
        token: str,
        kinds: Iterable[RegistryChangeKind] = ("tools", "resources", "prompts"),
    ) -> None:
        """Record an external mount mutation (such as a live proxy), invalidate ETag, and notify listeners."""
        self._external_digest_tokens.append(token)
        self._invalidate_views()
        rebuild_schema_cache(self)
        for kind in kinds:
            self._notify(kind)

    def register_controller(self, controller: Any) -> None:
        """Discover and register all tools, prompts, and resources from a controller."""
        register_controller_into(self, controller)

    def register_route_handler(self, handler: Any, *, opt: dict[str, Any] | None = None) -> None:
        """Inspect a route handler callable and optional opt dictionary for explicit MCP annotations."""
        register_route_handler_into(self, handler, opt=opt)

    def register_routes(self, routes: Iterable[Any]) -> None:
        """Recursively register an iterable of route objects, nested routers, or route handler callables."""
        register_routes_recursive(self, routes, visited=set())

    def discover_app_routes(self, app: Any) -> None:
        """Scan an application's routes and controllers for explicit MCP annotations."""
        discover_app_routes_into(self, app)

    def _entry_view(self, exposure: ToolExposure | None) -> tuple[tuple[ToolSpec, Tool], ...]:
        """Return the stored sorted effective entries for ``exposure``, rebuilding after mutations."""
        effective = resolve_effective_view(self)
        views = self._sorted_entries
        view = views.get(exposure)
        if view is None:
            ordered = tuple(effective.tools[k] for k in sorted(effective.tools))
            view = ordered if exposure is None else tuple(item for item in ordered if exposure in item[0].exposure)
            views[exposure] = view
        return view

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

    def _notify(self, kind: RegistryChangeKind) -> None:
        self._generation += 1
        for listener, shape in self._listeners:
            if shape.has_varargs or shape.positional:
                listener(kind)
            else:
                listener()


def register_controller_into(registry: ToolRegistry, controller: Any) -> None:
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


def register_route_handler_into(registry: ToolRegistry, handler: Any, *, opt: dict[str, Any] | None = None) -> None:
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


def discover_app_routes_into(registry: ToolRegistry, app: Any) -> None:
    """Scan an application's routes and controllers for explicit MCP annotations."""
    controllers = getattr(app, "controllers", ()) or ()
    for ctrl in controllers:
        if hasattr(ctrl, "get_tools") or hasattr(ctrl, "get_prompts") or hasattr(ctrl, "get_resources"):
            registry.register_controller(ctrl)

    routes = getattr(app, "routes", ()) or ()
    registry.register_routes(routes)


def register_routes_recursive(registry: ToolRegistry, routes: Iterable[Any], *, visited: set[int]) -> None:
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
