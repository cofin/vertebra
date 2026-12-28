"""Filtered catalogs, UI bindings, enablement, and schema digests."""

import re
from collections.abc import Collection, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

from vertebra.agent.core.schema import (
    SchemaDigestCache,
    Tool,
    ToolSpec,
    extract_a2ui_resource_uris,
    extract_ui_resource_uris,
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
)
from vertebra.agent.mcp.transforms import ComponentCatalog, coerce_tags, matches_tag_filter
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.mcp.registry.core import ToolRegistry

type ComponentKind = Literal["tool", "resource", "resource_template", "prompt"]
type RegistryChangeKind = Literal["tools", "resources", "prompts"]
type MCPAppAudience = Literal["host", "model", "app"]
type _CompiledTemplate = tuple[re.Pattern[str], tuple[str, ...], ResourceTemplateEntry]

_TEMPLATE_VARIABLE = re.compile(r"\{([a-zA-Z0-9_]+)\}")
_MCP_APPS_REVISION = "2026-01-26"
_MCP_APPS_SOURCE = (
    "https://github.com/modelcontextprotocol/ext-apps/blob/87bcdc8cb626d214917f7485595169d1540db61d/"
    "specification/2026-01-26/apps.mdx"
)
_ANNOTATION_KEY_MAP: dict[str, str] = {
    "read_only": "readOnlyHint",
    "destructive": "destructiveHint",
    "idempotent": "idempotentHint",
    "open_world": "openWorldHint",
    "untrustedContentHint": "openWorldHint",
    "consequential": "consequentialHint",
}

__all__ = (
    "_TEMPLATE_VARIABLE",
    "ComponentKind",
    "MCPAppAudience",
    "RegistryChangeKind",
    "_CompiledTemplate",
    "_extract_component_tags",
    "_merge_annotations",
    "_normalize_component_kind",
    "_normalize_mime_type",
    "_prompt_digest_bytes",
    "_resource_digest_bytes",
    "_template_digest_bytes",
    "_tool_digest_bytes",
    "a2ui_binding_for",
    "apps_binding_for",
    "catalog_fingerprint",
    "effective_compiled_templates",
    "has_a2ui_surface_for",
    "has_dynamic_pipeline",
    "infer_http_method_annotations",
    "mcp_tool_visible_for",
    "mutate_disabled_set",
    "project_mcp_tool_for",
    "rebuild_schema_cache",
    "resolve_effective_catalog",
    "resolve_effective_view",
    "set_enabled_state",
    "toggle_by_tags",
    "toggle_single",
    "validate_ui_links_for",
)


def apps_binding_for(
    registry: "ToolRegistry", configured_mime_types: Sequence[str] | None = None
) -> ExtensionBinding | None:
    """Project Apps capability from explicit policy or registered UI resources."""
    if configured_mime_types is None:
        catalog = resolve_effective_view(registry)
        configured_mime_types = (
            *[res.mimeType for res in catalog.resources.values() if res.uri.startswith("ui://")],
            *[entry.mimeType for entry in catalog.resource_templates.values() if entry.uriTemplate.startswith("ui://")],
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


def _is_reserved_a2ui_tool(name: str) -> bool:
    if not name.startswith("a2ui_"):
        return False
    a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
    return bool(a2ui_mod.is_reserved_a2ui_tool(name))


def _has_a2ui_tool_meta(meta: Mapping[str, Any] | None) -> bool:
    if not isinstance(meta, Mapping):
        return False
    if isinstance(meta.get(A2UI_MCP_EXTENSION), Mapping):
        return True
    try:
        return bool(extract_a2ui_resource_uris(meta))
    except ValueError:
        return True


def has_a2ui_surface_for(registry: "ToolRegistry") -> bool:
    """Return True when any effective A2UI resource, template, tool binding, or reserved tool exists."""
    catalog = resolve_effective_view(registry)
    if any(uri.startswith(A2UI_URI_PREFIX) for uri in catalog.resources):
        return True
    if any(uri_t.startswith(A2UI_URI_PREFIX) for uri_t in catalog.resource_templates):
        return True
    return any(
        _is_reserved_a2ui_tool(name) or _has_a2ui_tool_meta(spec.meta) for name, (spec, _) in catalog.tools.items()
    )


def a2ui_binding_for(
    registry: "ToolRegistry",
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
        if not has_configured_mime and not registry.has_a2ui_surface():
            return None
    a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
    return cast(
        "ExtensionBinding",
        a2ui_mod.build_a2ui_extension_binding(
            catalog_ids=catalog_ids,
            accept_inline_catalogs=accept_inline_catalogs,
        ),
    )


def mcp_tool_visible_for(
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
    if _is_reserved_a2ui_tool(spec.name):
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


def project_mcp_tool_for(
    registry: "ToolRegistry",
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
    stored = registry._projections.get(key)
    if stored is not None and stored[0] is spec:
        return stored[1]
    item = _project_tool(spec, apps_enabled=apps_enabled, a2ui_enabled=a2ui_enabled)
    registry._projections[key] = (spec, item)
    return item


def validate_ui_links_for(registry: "ToolRegistry", *, allowed_mime_types: Sequence[str] = (UI_MIME_TYPE,)) -> None:
    """Verify all ``ui://`` and ``a2ui://`` resources and tool UI links resolve with allowed MIME types."""
    allowed = {_normalize_mime_type(mime) for mime in allowed_mime_types if mime.strip()}
    catalog = resolve_effective_view(registry)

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

    for spec, _ in registry.entries():
        ui = (spec.meta or {}).get("ui")
        if isinstance(ui, Mapping) and "visibility" in ui and _read_ui_visibility(ui["visibility"]) is None:
            msg = f"Tool {spec.name!r} specifies invalid MCP Apps visibility; expected model and/or app"
            raise ImproperConfigurationError(msg)
        for raw_uri in extract_ui_resource_uris(spec.meta):
            if not isinstance(raw_uri, str) or not raw_uri.startswith("ui://") or raw_uri == "ui://":
                raise ImproperConfigurationError(
                    f"Tool {spec.name!r} specifies invalid UI resourceUri {raw_uri!r}; expected 'ui://...'"
                )
            target: ResourceEntry | ResourceTemplateEntry | None = registry.get_resource(raw_uri)
            if target is None:
                matched = registry.match_resource_template(raw_uri)
                target = matched[0] if matched is not None else None
            if target is None:
                raise ImproperConfigurationError(f"Tool {spec.name!r} references missing UI resource {raw_uri!r}")
            if _normalize_mime_type(target.mimeType) not in allowed:
                raise ImproperConfigurationError(
                    f"UI resource {raw_uri!r} referenced by tool {spec.name!r} has disallowed mimeType {target.mimeType!r}; expected one of {tuple(allowed_mime_types)}"
                )

        a2ui_meta = (spec.meta or {}).get(A2UI_MCP_EXTENSION)
        if (
            isinstance(a2ui_meta, Mapping)
            and "visibility" in a2ui_meta
            and _read_ui_visibility(a2ui_meta["visibility"]) is None
        ):
            msg = f"Tool {spec.name!r} specifies invalid A2UI visibility; expected model and/or app"
            raise ImproperConfigurationError(msg)
        try:
            a2ui_uris = extract_a2ui_resource_uris(spec.meta)
        except ValueError as exc:
            raise ImproperConfigurationError(f"Tool {spec.name!r} specifies invalid A2UI resourceUri: {exc}") from exc
        for raw_a2ui_uri in a2ui_uris:
            a2ui_target: ResourceEntry | ResourceTemplateEntry | None = registry.get_resource(raw_a2ui_uri)
            if a2ui_target is None:
                matched_a2ui = registry.match_resource_template(raw_a2ui_uri)
                a2ui_target = matched_a2ui[0] if matched_a2ui is not None else None
            if a2ui_target is None:
                raise ImproperConfigurationError(
                    f"Tool {spec.name!r} references missing A2UI resource {raw_a2ui_uri!r}"
                )
            if _normalize_mime_type(a2ui_target.mimeType) != A2UI_MIME_TYPE:
                raise ImproperConfigurationError(
                    f"A2UI resource {raw_a2ui_uri!r} referenced by tool {spec.name!r} has disallowed mimeType {a2ui_target.mimeType!r}; expected {A2UI_MIME_TYPE!r}"
                )


def resolve_effective_catalog(
    registry: "ToolRegistry",
    *,
    include_tags: Collection[str] | None = None,
    exclude_tags: Collection[str] | None = None,
) -> ComponentCatalog:
    """Return the effective transformed ``ComponentCatalog``, optionally narrowed by tag filters."""
    catalog = resolve_effective_view(registry)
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
            k: v for k, v in catalog.resource_tags.items() if matches_tag_filter(v, include_tags=inc, exclude_tags=exc)
        },
        resource_templates={
            k: v
            for k, v in catalog.resource_templates.items()
            if matches_tag_filter(catalog.template_tags.get(k, frozenset()), include_tags=inc, exclude_tags=exc)
        },
        template_tags={
            k: v for k, v in catalog.template_tags.items() if matches_tag_filter(v, include_tags=inc, exclude_tags=exc)
        },
        prompts={
            k: v
            for k, v in catalog.prompts.items()
            if matches_tag_filter(catalog.prompt_tags.get(k, frozenset()), include_tags=inc, exclude_tags=exc)
        },
        prompt_tags={
            k: v for k, v in catalog.prompt_tags.items() if matches_tag_filter(v, include_tags=inc, exclude_tags=exc)
        },
    )


def set_enabled_state(
    registry: "ToolRegistry",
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
        if toggle_single(registry, normalized, name, enabled=enabled):
            changed_kinds.append(_change_kind_for(normalized))
    else:
        target_tags = coerce_tags(tags)
        if not target_tags:
            return False
        kinds_to_scan: tuple[ComponentKind, ...] = (
            (_normalize_component_kind(kind),) if kind is not None else ("tool", "resource", "prompt")
        )
        effective = resolve_effective_view(registry)
        for scan_kind in kinds_to_scan:
            if toggle_by_tags(registry, scan_kind, target_tags, enabled=enabled, effective=effective):
                change_kind = _change_kind_for(scan_kind)
                if change_kind not in changed_kinds:
                    changed_kinds.append(change_kind)

    if not changed_kinds:
        return False
    registry._invalidate_views()
    rebuild_schema_cache(registry)
    for change_kind in changed_kinds:
        registry._notify(change_kind)
    return True


def toggle_single(registry: "ToolRegistry", kind: ComponentKind, name: str, *, enabled: bool) -> bool:
    effective = resolve_effective_view(registry)
    if kind == "tool":
        if name not in registry._entries and name not in effective.tools and name not in registry._disabled_tools:
            return False
        return mutate_disabled_set(registry._disabled_tools, name, enabled=enabled)
    if kind == "resource":
        changed = False
        if name in registry._resources or name in effective.resources or name in registry._disabled_resources:
            changed |= mutate_disabled_set(registry._disabled_resources, name, enabled=enabled)
        if name in registry._templates or name in effective.resource_templates or name in registry._disabled_templates:
            changed |= mutate_disabled_set(registry._disabled_templates, name, enabled=enabled)
        return changed
    if kind == "resource_template":
        if (
            name not in registry._templates
            and name not in effective.resource_templates
            and name not in registry._disabled_templates
        ):
            return False
        return mutate_disabled_set(registry._disabled_templates, name, enabled=enabled)
    if name not in registry._prompts and name not in effective.prompts and name not in registry._disabled_prompts:
        return False
    return mutate_disabled_set(registry._disabled_prompts, name, enabled=enabled)


def toggle_by_tags(
    registry: "ToolRegistry",
    kind: ComponentKind,
    target_tags: frozenset[str],
    *,
    enabled: bool,
    effective: ComponentCatalog,
) -> bool:
    if kind == "tool":
        raw_map: dict[str, frozenset[str]] = registry._tool_tags
        eff_map: dict[str, frozenset[str]] = effective.tool_tags
        disabled_set = registry._disabled_tools
    elif kind == "resource":
        raw_map = registry._resource_tags
        eff_map = effective.resource_tags
        disabled_set = registry._disabled_resources
    elif kind == "resource_template":
        raw_map = registry._template_tags
        eff_map = effective.template_tags
        disabled_set = registry._disabled_templates
    else:
        raw_map = registry._prompt_tags
        eff_map = effective.prompt_tags
        disabled_set = registry._disabled_prompts

    matched_keys: set[str] = {key for key, tag_set in raw_map.items() if tag_set & target_tags}
    matched_keys.update(key for key, tag_set in eff_map.items() if tag_set & target_tags)
    changed = False
    for key in sorted(matched_keys):
        changed |= mutate_disabled_set(disabled_set, key, enabled=enabled)
    if kind == "resource":
        changed |= toggle_by_tags(registry, "resource_template", target_tags, enabled=enabled, effective=effective)
    return changed


def mutate_disabled_set(disabled_set: set[str], key: str, *, enabled: bool) -> bool:
    if enabled:
        if key not in disabled_set:
            return False
        disabled_set.discard(key)
        return True
    if key in disabled_set:
        return False
    disabled_set.add(key)
    return True


def has_dynamic_pipeline(registry: "ToolRegistry") -> bool:
    return bool(
        registry._transforms
        or registry._include_tags is not None
        or registry._exclude_tags
        or registry._disabled_tools
        or registry._disabled_resources
        or registry._disabled_templates
        or registry._disabled_prompts
        or registry._external_digest_tokens
    )


def resolve_effective_view(registry: "ToolRegistry") -> ComponentCatalog:
    if registry._effective is not None:
        return registry._effective

    inc = registry._include_tags
    exc = registry._exclude_tags

    tools: dict[str, tuple[ToolSpec, Tool]] = {}
    tool_tags: dict[str, frozenset[str]] = {}
    for name, entry in registry._entries.items():
        if name in registry._disabled_tools:
            continue
        item_tags = registry._tool_tags.get(name, frozenset())
        if not matches_tag_filter(item_tags, include_tags=inc, exclude_tags=exc):
            continue
        tools[name] = entry
        tool_tags[name] = item_tags

    resources: dict[str, ResourceEntry] = {}
    resource_tags: dict[str, frozenset[str]] = {}
    for uri, res_entry in registry._resources.items():
        if uri in registry._disabled_resources:
            continue
        item_tags = registry._resource_tags.get(uri, frozenset())
        if not matches_tag_filter(item_tags, include_tags=inc, exclude_tags=exc):
            continue
        resources[uri] = res_entry
        resource_tags[uri] = item_tags

    templates: dict[str, ResourceTemplateEntry] = {}
    template_tags: dict[str, frozenset[str]] = {}
    for uri_t, tmpl_entry in registry._templates.items():
        if uri_t in registry._disabled_templates:
            continue
        item_tags = registry._template_tags.get(uri_t, frozenset())
        if not matches_tag_filter(item_tags, include_tags=inc, exclude_tags=exc):
            continue
        templates[uri_t] = tmpl_entry
        template_tags[uri_t] = item_tags

    prompts: dict[str, PromptEntry] = {}
    prompt_tags: dict[str, frozenset[str]] = {}
    for name, prompt_entry in registry._prompts.items():
        if name in registry._disabled_prompts:
            continue
        item_tags = registry._prompt_tags.get(name, frozenset())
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
    for transform in registry._transforms:
        catalog = transform.apply(catalog)

    if registry._transforms and (
        registry._disabled_tools
        or registry._disabled_resources
        or registry._disabled_templates
        or registry._disabled_prompts
    ):
        catalog = ComponentCatalog(
            tools={k: v for k, v in catalog.tools.items() if k not in registry._disabled_tools},
            tool_tags={k: v for k, v in catalog.tool_tags.items() if k not in registry._disabled_tools},
            resources={k: v for k, v in catalog.resources.items() if k not in registry._disabled_resources},
            resource_tags={k: v for k, v in catalog.resource_tags.items() if k not in registry._disabled_resources},
            resource_templates={
                k: v for k, v in catalog.resource_templates.items() if k not in registry._disabled_templates
            },
            template_tags={k: v for k, v in catalog.template_tags.items() if k not in registry._disabled_templates},
            prompts={k: v for k, v in catalog.prompts.items() if k not in registry._disabled_prompts},
            prompt_tags={k: v for k, v in catalog.prompt_tags.items() if k not in registry._disabled_prompts},
        )

    registry._effective = catalog
    return catalog


def effective_compiled_templates(registry: "ToolRegistry") -> tuple[_CompiledTemplate, ...]:
    compiled = registry._compiled_templates
    if compiled is not None:
        return compiled
    catalog = resolve_effective_view(registry)
    entries: list[_CompiledTemplate] = []
    for uri_t, entry in catalog.resource_templates.items():
        cached_pattern = registry._template_patterns.get(uri_t)
        if cached_pattern is None:
            pattern = re.compile("^" + _TEMPLATE_VARIABLE.sub(r"([^/]+)", uri_t) + "$")
            param_names = tuple(_TEMPLATE_VARIABLE.findall(uri_t))
        else:
            pattern, param_names = cached_pattern
        entries.append((pattern, param_names, entry))
    compiled = tuple(entries)
    registry._compiled_templates = compiled
    return compiled


def catalog_fingerprint(registry: "ToolRegistry") -> tuple[dict[str, bytes], dict[str, bytes], dict[str, bytes]]:
    catalog = resolve_effective_view(registry)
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


def rebuild_schema_cache(registry: "ToolRegistry") -> None:
    catalog = resolve_effective_view(registry)
    if not registry._custom_schema_cache:
        cache = SchemaDigestCache()
        for name, (spec, _) in catalog.tools.items():
            cache.put(f"tool:{name}", _tool_digest_bytes(spec))
        for uri, resource in catalog.resources.items():
            cache.put(f"resource:{uri}", _resource_digest_bytes(resource))
        for uri_t, template in catalog.resource_templates.items():
            cache.put(f"template:{uri_t}", _template_digest_bytes(template))
        for name, prompt in catalog.prompts.items():
            cache.put(f"prompt:{name}", _prompt_digest_bytes(prompt))
        for idx, token in enumerate(registry._external_digest_tokens):
            cache.put(f"external:{idx}", token.encode("utf-8"))
        registry.schema_cache = cache
        return

    for name, (spec, _) in catalog.tools.items():
        registry.schema_cache.put(f"tool:{name}", _tool_digest_bytes(spec))
    for uri, resource in catalog.resources.items():
        registry.schema_cache.put(f"resource:{uri}", _resource_digest_bytes(resource))
    for uri_t, template in catalog.resource_templates.items():
        registry.schema_cache.put(f"template:{uri_t}", _template_digest_bytes(template))
    for name, prompt in catalog.prompts.items():
        registry.schema_cache.put(f"prompt:{name}", _prompt_digest_bytes(prompt))
    state_marker = {
        "tools": sorted(catalog.tools),
        "resources": sorted(catalog.resources),
        "templates": sorted(catalog.resource_templates),
        "prompts": sorted(catalog.prompts),
        "external": registry._external_digest_tokens,
        "generation": registry._generation + 1,
    }
    registry.schema_cache.put("__registry__:state", encode_json_bytes(state_marker))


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
        "task_support": spec.task_support,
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
