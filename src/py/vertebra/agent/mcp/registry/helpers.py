"""MCP component metadata, annotations, visibility, and catalog digests."""

import re
from collections.abc import Collection, Mapping
from typing import Any, Literal

from vertebra.agent.core.schema import ToolSpec
from vertebra.agent.mcp.models import (
    A2UI_MCP_EXTENSION,
    UI_MIME_TYPE,
    PromptEntry,
    ResourceEntry,
    ResourceTemplateEntry,
)
from vertebra.agent.mcp.transforms import coerce_tags
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "ComponentKind",
    "MCPAppAudience",
    "RegistryChangeKind",
    "_change_kind_for",
    "_explicit_a2ui_visibility",
    "_explicit_ui_visibility",
    "_extract_component_tags",
    "_merge_annotations",
    "_normalize_component_kind",
    "_normalize_mime_type",
    "_project_tool",
    "_prompt_digest_bytes",
    "_read_ui_visibility",
    "_resource_digest_bytes",
    "_supports_apps_mime_type",
    "_template_digest_bytes",
    "_tool_digest_bytes",
    "infer_http_method_annotations",
)

type ComponentKind = Literal["tool", "resource", "resource_template", "prompt"]
type RegistryChangeKind = Literal["tools", "resources", "prompts"]
type MCPAppAudience = Literal["host", "model", "app"]

_TEMPLATE_VARIABLE = re.compile(r"\{([a-zA-Z0-9_]+)\}")

type _CompiledTemplate = tuple[re.Pattern[str], tuple[str, ...], ResourceTemplateEntry]  # noqa: PYI047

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
