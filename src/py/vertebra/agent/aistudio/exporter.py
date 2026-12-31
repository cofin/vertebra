"""Google AI Studio Build exporter supporting Python 3.12+ and Node 22 web runtimes."""

import re
import zipfile
from collections.abc import Collection, Mapping, Sequence
from pathlib import Path
from typing import Any, Final, Literal
from urllib.parse import unquote

import msgspec

from vertebra import __version__
from vertebra.agent.core.schema import ToolSpec
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.services import AgentServices
from vertebra.agent.stdio import is_litestar_mcp_app
from vertebra.utils.serializers import format_json

__all__ = (
    "MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API",
    "AIStudioExportConfig",
    "AIStudioExportResult",
    "AIStudioRuntime",
    "export_aistudio_app",
    "synthesize_schema_mock",
)

type AIStudioRuntime = Literal["python", "web"]

MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API: Final[str] = "MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API"
_DEFAULT_APP_NAME: Final[str] = "Vertebra AI Studio App"
_DEFAULT_DESCRIPTION: Final[str] = "Turnkey Vertebra agent application for Google AI Studio Build."
_DEFAULT_PORT: Final[int] = 3000
_MAX_SYNTHESIS_DEPTH: Final[int] = 12
_SLUG_RE: Final[re.Pattern[str]] = re.compile(r"[^a-z0-9]+")


class AIStudioExportConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Immutable configuration controlling Google AI Studio Build project generation."""

    app_name: str = _DEFAULT_APP_NAME
    """Display name written to ``metadata.json`` and generated UI headers."""
    description: str = _DEFAULT_DESCRIPTION
    """Application summary written to ``metadata.json`` and generated documentation."""
    runtime: AIStudioRuntime = "web"
    """Target AI Studio Build container runtime (``"python"`` or ``"web"``)."""
    include_mocks: bool = True
    """Emit deterministic JSON Schema-derived tool mock fixtures for offline preview."""
    force: bool = False
    """Allow overwriting an existing ``.zip`` archive or writing into a non-empty directory."""
    port: int = _DEFAULT_PORT
    """HTTP listen port configured for the AI Studio container proxy (default ``3000``)."""
    request_frame_permissions: tuple[str, ...] = ()
    """Iframe permission directives recorded in ``metadata.json``."""
    major_capabilities: tuple[str, ...] = (MAJOR_CAPABILITY_SERVER_SIDE_GEMINI_API,)
    """AI Studio Build capability flags advertised in ``metadata.json``."""


class AIStudioExportResult(msgspec.Struct, frozen=True, kw_only=True):
    """Summary returned by ``export_aistudio_app`` after materializing a directory or archive."""

    output_path: Path
    """Destination directory or ``.zip`` archive written to disk."""
    runtime: AIStudioRuntime
    """Runtime target generated (``"python"`` or ``"web"``)."""
    format: Literal["directory", "zip"]
    """Materialized output container format."""
    files: tuple[str, ...] = ()
    """Sorted relative POSIX paths of every generated file."""
    tool_count: int = 0
    """Number of live ``ToolSpec`` entries introspected from the source application."""
    include_mocks: bool = True
    """Whether schema-derived tool mock fixtures were included in the output."""
    app_name: str = ""
    """Resolved display name written into ``metadata.json``."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize this export result into a JSON-compatible dictionary."""
        return {
            "output_path": str(self.output_path),
            "runtime": self.runtime,
            "format": self.format,
            "files": list(self.files),
            "tool_count": self.tool_count,
            "include_mocks": self.include_mocks,
            "app_name": self.app_name,
        }


def synthesize_schema_mock(
    schema: Mapping[str, Any] | bool | None,
    *,
    defs: Mapping[str, Any] | None = None,
    _seen: Collection[str] | None = None,
    _depth: int = 0,
) -> Any:
    """Synthesize a deterministic mock JSON value matching a JSON Schema 2020-12 fragment.

    Handles ``object``, ``array``, ``string``, ``integer``, ``number``, ``boolean``,
    ``null``, ``enum``, ``const``, ``anyOf``, ``oneOf``, ``allOf``, and internal ``$ref``
    pointers while terminating safely on recursive schema cycles.

    Args:
        schema: JSON Schema mapping, boolean schema, or ``None``.
        defs: Optional root definition map (``$defs`` / ``definitions``) used when resolving
            ``$ref`` pointers across recursive calls.
        _seen: Internal set of active ``$ref`` pointers currently on the call stack.
        _depth: Internal recursion depth counter guarding against cyclic object graphs.

    Returns:
        A deterministic JSON-serializable Python value satisfying the schema shape.
    """
    if schema is None or schema is False:
        return None
    if schema is True:
        return {}
    if _depth >= _MAX_SYNTHESIS_DEPTH:
        return None

    seen = frozenset(_seen) if _seen is not None else frozenset()
    merged_defs = _merge_defs(defs, schema)

    if "$ref" in schema and isinstance(schema["$ref"], str):
        ref = schema["$ref"]
        target = _resolve_ref(ref, schema=schema, defs=merged_defs)
        if ref in seen:
            return _cycle_fallback(target)
        if target is None:
            return {}
        return synthesize_schema_mock(
            target,
            defs=merged_defs,
            _seen=seen | {ref},
            _depth=_depth + 1,
        )

    if "const" in schema:
        return schema["const"]

    raw_enum = schema.get("enum")
    if isinstance(raw_enum, Sequence) and not isinstance(raw_enum, (str, bytes)) and raw_enum:
        return raw_enum[0]

    if "allOf" in schema:
        branches = schema["allOf"]
        if isinstance(branches, Sequence) and not isinstance(branches, (str, bytes)) and branches:
            merged_obj: dict[str, Any] = {}
            first_scalar: Any = None
            has_obj = False
            for branch in branches:
                value = synthesize_schema_mock(branch, defs=merged_defs, _seen=seen, _depth=_depth + 1)
                if isinstance(value, dict):
                    merged_obj.update(value)
                    has_obj = True
                elif first_scalar is None and value is not None:
                    first_scalar = value
            return merged_obj if has_obj else first_scalar

    for union_key in ("anyOf", "oneOf"):
        if union_key in schema:
            branches = schema[union_key]
            if isinstance(branches, Sequence) and not isinstance(branches, (str, bytes)) and branches:
                chosen = _pick_union_branch(branches, seen)
                return synthesize_schema_mock(chosen, defs=merged_defs, _seen=seen, _depth=_depth + 1)

    if "default" in schema and schema["default"] is not None:
        return schema["default"]

    raw_examples = schema.get("examples")
    if isinstance(raw_examples, Sequence) and not isinstance(raw_examples, (str, bytes)) and raw_examples:
        return raw_examples[0]

    schema_type = _resolve_primary_type(schema)
    if schema_type == "object":
        return _synthesize_object(schema, defs=merged_defs, seen=seen, depth=_depth)
    if schema_type == "array":
        return _synthesize_array(schema, defs=merged_defs, seen=seen, depth=_depth)
    if schema_type == "string":
        return _synthesize_string(schema)
    if schema_type == "integer":
        return _synthesize_integer(schema)
    if schema_type == "number":
        return _synthesize_number(schema)
    if schema_type == "boolean":
        return True
    if schema_type == "null":
        return None
    return {}


def export_aistudio_app(
    app: Any,
    output_path: str | Path,
    *,
    runtime: AIStudioRuntime = "web",
    include_mocks: bool = True,
    force: bool = False,
    app_name: str | None = None,
    description: str | None = None,
) -> AIStudioExportResult:
    """Export a Vertebra application into a turnkey Google AI Studio Build bundle.

    Generates either a Python 3.12+ ``pythonRuntime`` workspace (``runtime="python"``)
    or a Node 22 + React + Vite + Tailwind v4 companion workspace (``runtime="web"``),
    materialized as either a directory tree or a deterministic ``.zip`` archive when
    ``output_path`` ends with ``.zip``.

    Args:
        app: Target Vertebra application, ``MCPServer``, ``MCPCore``, ``ToolRegistry``,
            or compatible host application exposing agent tools.
        output_path: Destination directory path or ``.zip`` archive path.
        runtime: Target AI Studio container runtime (``"python"`` or ``"web"``).
        include_mocks: Emit schema-derived deterministic tool mock fixtures when True.
        force: Allow writing into an existing non-empty directory or overwriting an
            existing ``.zip`` archive.
        app_name: Optional display name override written to ``metadata.json``.
        description: Optional application summary override written to ``metadata.json``.

    Returns:
        An immutable ``AIStudioExportResult`` summarizing the generated files.

    Raises:
        ValueError: When ``runtime`` is not ``"python"`` or ``"web"``.
        FileExistsError: When ``output_path`` is a non-empty directory or existing archive
            and ``force`` is False.
    """
    raw_runtime: object = runtime
    if raw_runtime not in ("python", "web"):
        msg = f"Unsupported AI Studio runtime {runtime!r}; expected 'python' or 'web'."
        raise ValueError(msg)

    dest = Path(output_path)
    is_zip = dest.suffix.lower() == ".zip"
    _check_output_target(dest, is_zip=is_zip, force=force)

    inspected = _introspect_app(app)
    resolved_name = (app_name or "").strip() or inspected.app_name or _DEFAULT_APP_NAME
    resolved_desc = (description or "").strip() or inspected.description or _DEFAULT_DESCRIPTION
    config = AIStudioExportConfig(
        app_name=resolved_name,
        description=resolved_desc,
        runtime=runtime,
        include_mocks=include_mocks,
        force=force,
    )

    mock_payload = _build_tools_mock_payload(resolved_name, inspected.tools)
    if runtime == "python":
        files = _render_python_bundle(config, inspected, mock_payload)
    else:
        files = _render_web_bundle(config, inspected, mock_payload)

    sorted_paths = tuple(sorted(files.keys()))
    if is_zip:
        _write_zip_bundle(dest, files, sorted_paths)
        output_format: Literal["directory", "zip"] = "zip"
    else:
        _write_directory_bundle(dest, files, sorted_paths)
        output_format = "directory"

    return AIStudioExportResult(
        output_path=dest,
        runtime=runtime,
        format=output_format,
        files=sorted_paths,
        tool_count=len(inspected.tools),
        include_mocks=include_mocks,
        app_name=resolved_name,
    )


class _InspectedApp(msgspec.Struct, frozen=True, kw_only=True):
    app_name: str = ""
    description: str = ""
    mcp_path: str = "/mcp"
    acp_path: str = "/acp"
    tools: tuple[ToolSpec, ...] = ()


def _introspect_app(app: Any) -> _InspectedApp:
    if app is None:
        return _InspectedApp()
    if isinstance(app, MCPServer):
        return _InspectedApp(
            app_name=app.name,
            description=app.instructions,
            mcp_path=app.config.path,
            tools=tuple(app.registry.list_specs(exposure="mcp")),
        )
    if isinstance(app, MCPCore):
        return _InspectedApp(
            app_name=app.config.server_name,
            description=app.config.instructions,
            mcp_path=app.config.path,
            tools=tuple(app.registry.list_specs(exposure="mcp")),
        )
    if isinstance(app, ToolRegistry):
        return _InspectedApp(tools=tuple(app.list_specs(exposure="mcp")))

    services = AgentServices.from_app(app)
    if services is not None:
        resolved_name = ""
        resolved_desc = ""
        mcp_path = "/mcp"
        acp_path = "/acp"
        specs: tuple[ToolSpec, ...] = ()
        if services.mcp is not None:
            specs = tuple(services.mcp.registry.list_specs(exposure="mcp"))
            if services.mcp.config.server_name and services.mcp.config.server_name != "vertebra-mcp":
                resolved_name = services.mcp.config.server_name
            resolved_desc = services.mcp.config.instructions
            mcp_path = services.mcp.config.path
        if services.a2a is not None:
            card = services.a2a.resolve_agent_card()
            if card is not None:
                resolved_name = resolved_name or card.name
                resolved_desc = resolved_desc or card.description
        if services.acp is not None:
            acp_path = services.acp.config.path
        return _InspectedApp(
            app_name=resolved_name,
            description=resolved_desc,
            mcp_path=mcp_path,
            acp_path=acp_path,
            tools=specs,
        )

    if is_litestar_mcp_app(app):
        return _InspectedApp(tools=_collect_litestar_specs(app))

    return _InspectedApp()


def _collect_litestar_specs(app: Any) -> tuple[ToolSpec, ...]:
    state = getattr(app, "state", None)
    plugin = state.get("litestar_mcp_plugin") if isinstance(state, Mapping) else None
    if plugin is None:
        for candidate in getattr(app, "plugins", ()) or ():
            if type(candidate).__module__.startswith("litestar_mcp"):
                plugin = candidate
                break
    if plugin is None:
        return ()
    for attr in ("discovered_tools", "tools"):
        raw = getattr(plugin, attr, None)
        items: list[Any]
        if isinstance(raw, Mapping):
            items = list(raw.values())
        elif isinstance(raw, (list, tuple)):
            items = list(raw)
        else:
            continue
        specs: list[ToolSpec] = []
        for item in items:
            if isinstance(item, ToolSpec):
                specs.append(item)
            elif isinstance(item, Mapping):
                specs.append(
                    ToolSpec(
                        name=str(item.get("name", "")),
                        description=str(item.get("description", "") or ""),
                        input_schema=dict(item.get("inputSchema") or item.get("input_schema") or {"type": "object"}),
                        output_schema=(
                            dict(item["outputSchema"]) if isinstance(item.get("outputSchema"), Mapping) else None
                        ),
                    )
                )
        return tuple(specs)
    return ()


def _merge_defs(defs: Mapping[str, Any] | None, schema: Mapping[str, Any]) -> dict[str, Any]:
    merged: dict[str, Any] = dict(defs) if defs is not None else {}
    for key in ("definitions", "$defs"):
        local_defs = schema.get(key)
        if isinstance(local_defs, Mapping):
            for def_name, def_schema in local_defs.items():
                merged[str(def_name)] = def_schema
    return merged


def _resolve_ref(ref: str, *, schema: Mapping[str, Any], defs: Mapping[str, Any]) -> Any | None:
    if ref == "#":
        return schema
    for prefix in ("#/$defs/", "#/definitions/"):
        if ref.startswith(prefix):
            tail = ref[len(prefix) :]
            parts = [unquote(seg).replace("~1", "/").replace("~0", "~") for seg in tail.split("/")]
            current: Any = defs.get(parts[0])
            for part in parts[1:]:
                if isinstance(current, Mapping) and part in current:
                    current = current[part]
                else:
                    return None
            return current
    if ref.startswith("#/"):
        current = schema
        for raw_seg in ref[2:].split("/"):
            seg = unquote(raw_seg).replace("~1", "/").replace("~0", "~")
            if isinstance(current, Mapping) and seg in current:
                current = current[seg]
            else:
                return None
        return current
    return defs.get(ref)


def _cycle_fallback(target: Any) -> Any:
    if not isinstance(target, Mapping):
        return None
    primary = _resolve_primary_type(target)
    if primary == "array":
        return []
    if primary == "object":
        return {}
    if primary == "string":
        return ""
    if primary == "integer":
        return 0
    if primary == "number":
        return 0.0
    if primary == "boolean":
        return False
    return None


def _is_null_branch(branch: Any) -> bool:
    return isinstance(branch, Mapping) and branch.get("type") == "null"


def _is_seen_ref_branch(branch: Any, seen: frozenset[str]) -> bool:
    return isinstance(branch, Mapping) and isinstance(branch.get("$ref"), str) and branch["$ref"] in seen


def _pick_union_branch(branches: Sequence[Any], seen: frozenset[str]) -> Any:
    for branch in branches:
        if not _is_null_branch(branch) and not _is_seen_ref_branch(branch, seen):
            return branch
    for branch in branches:
        if _is_null_branch(branch):
            return branch
    return branches[0]


def _resolve_primary_type(schema: Mapping[str, Any]) -> str | None:
    raw_type = schema.get("type")
    if isinstance(raw_type, str):
        return raw_type
    if isinstance(raw_type, list) and raw_type:
        for item in raw_type:
            if isinstance(item, str) and item != "null":
                return item
        return str(raw_type[0])
    if "properties" in schema or "additionalProperties" in schema:
        return "object"
    if "items" in schema or "prefixItems" in schema:
        return "array"
    return None


def _synthesize_object(
    schema: Mapping[str, Any],
    *,
    defs: Mapping[str, Any],
    seen: frozenset[str],
    depth: int,
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    props = schema.get("properties")
    if isinstance(props, Mapping):
        for prop_name, prop_schema in props.items():
            out[str(prop_name)] = synthesize_schema_mock(
                prop_schema,
                defs=defs,
                _seen=seen,
                _depth=depth + 1,
            )
        return out
    addl = schema.get("additionalProperties")
    if isinstance(addl, Mapping):
        out["sample"] = synthesize_schema_mock(addl, defs=defs, _seen=seen, _depth=depth + 1)
    return out


def _synthesize_array(
    schema: Mapping[str, Any],
    *,
    defs: Mapping[str, Any],
    seen: frozenset[str],
    depth: int,
) -> list[Any]:
    prefix_items = schema.get("prefixItems")
    if isinstance(prefix_items, Sequence) and not isinstance(prefix_items, (str, bytes)) and prefix_items:
        return [
            synthesize_schema_mock(item_schema, defs=defs, _seen=seen, _depth=depth + 1) for item_schema in prefix_items
        ]
    items = schema.get("items")
    if not isinstance(items, Mapping):
        return []
    raw_min = schema.get("minItems")
    min_items = raw_min if isinstance(raw_min, int) and not isinstance(raw_min, bool) and raw_min >= 0 else 0
    if isinstance(items.get("$ref"), str) and items["$ref"] in seen and min_items == 0:
        return []
    count = max(1, min(min_items, 3)) if min_items > 0 else 1
    return [synthesize_schema_mock(items, defs=defs, _seen=seen, _depth=depth + 1) for _ in range(count)]


def _synthesize_string(schema: Mapping[str, Any]) -> str:
    fmt = schema.get("format")
    if fmt == "date-time":
        return "2026-01-01T00:00:00Z"
    if fmt == "date":
        return "2026-01-01"
    if fmt == "time":
        return "00:00:00Z"
    if fmt == "email":
        return "user@example.com"
    if fmt in ("uri", "url", "iri"):
        return "https://example.com"
    if fmt == "uuid":
        return "00000000-0000-4000-8000-000000000000"
    if fmt == "ipv4":
        return "192.0.2.1"
    if fmt == "ipv6":
        return "2001:db8::1"

    base = "example"
    raw_min = schema.get("minLength")
    raw_max = schema.get("maxLength")
    if isinstance(raw_min, int) and not isinstance(raw_min, bool) and raw_min > len(base):
        base = base.ljust(raw_min, "x")
    if isinstance(raw_max, int) and not isinstance(raw_max, bool) and 0 <= raw_max < len(base):
        base = base[:raw_max]
    return base


def _synthesize_integer(schema: Mapping[str, Any]) -> int:
    value = 1
    minimum = schema.get("minimum")
    if isinstance(minimum, (int, float)) and not isinstance(minimum, bool):
        value = max(value, int(minimum))
    excl_min = schema.get("exclusiveMinimum")
    if isinstance(excl_min, (int, float)) and not isinstance(excl_min, bool):
        value = max(value, int(excl_min) + 1)
    maximum = schema.get("maximum")
    if isinstance(maximum, (int, float)) and not isinstance(maximum, bool):
        value = min(value, int(maximum))
    excl_max = schema.get("exclusiveMaximum")
    if isinstance(excl_max, (int, float)) and not isinstance(excl_max, bool):
        value = min(value, int(excl_max) - 1)
    multiple = schema.get("multipleOf")
    if isinstance(multiple, int) and not isinstance(multiple, bool) and multiple > 0 and value % multiple != 0:
        value = ((value // multiple) + 1) * multiple
    return value


def _synthesize_number(schema: Mapping[str, Any]) -> float:
    value = 1.0
    minimum = schema.get("minimum")
    if isinstance(minimum, (int, float)) and not isinstance(minimum, bool):
        value = max(value, float(minimum))
    excl_min = schema.get("exclusiveMinimum")
    if isinstance(excl_min, (int, float)) and not isinstance(excl_min, bool):
        value = max(value, float(excl_min) + 0.5)
    maximum = schema.get("maximum")
    if isinstance(maximum, (int, float)) and not isinstance(maximum, bool):
        value = min(value, float(maximum))
    excl_max = schema.get("exclusiveMaximum")
    if isinstance(excl_max, (int, float)) and not isinstance(excl_max, bool):
        value = min(value, float(excl_max) - 0.5)
    return value


def _build_tools_mock_payload(app_name: str, tools: Sequence[ToolSpec]) -> dict[str, Any]:
    entries: list[dict[str, Any]] = []
    for spec in tools:
        entry: dict[str, Any] = {
            "name": spec.name,
            "title": spec.title or spec.name,
            "description": spec.description,
            "inputSchema": dict(spec.input_schema),
            "mockInput": synthesize_schema_mock(spec.input_schema),
            "mockOutput": (
                synthesize_schema_mock(spec.output_schema)
                if spec.output_schema is not None
                else {"status": "ok", "tool": spec.name, "mock": True}
            ),
        }
        if spec.output_schema is not None:
            entry["outputSchema"] = dict(spec.output_schema)
        entries.append(entry)
    return {
        "appName": app_name,
        "generatedBy": "vertebra.agent.aistudio",
        "tools": entries,
    }


def _check_output_target(dest: Path, *, is_zip: bool, force: bool) -> None:
    if is_zip:
        if dest.exists():
            if dest.is_dir():
                msg = f"Archive output path {dest} points to an existing directory."
                raise FileExistsError(msg)
            if not force:
                msg = f"Archive {dest} already exists; pass force=True (--force) to overwrite."
                raise FileExistsError(msg)
        return

    if dest.exists():
        if dest.is_file():
            msg = f"Output directory path {dest} points to an existing file."
            raise FileExistsError(msg)
        if any(dest.iterdir()) and not force:
            msg = f"Output directory {dest} is not empty; pass force=True (--force) to overwrite."
            raise FileExistsError(msg)


def _write_directory_bundle(dest: Path, files: Mapping[str, str], sorted_paths: Sequence[str]) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    for rel_path in sorted_paths:
        target = dest / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(files[rel_path], encoding="utf-8")


def _write_zip_bundle(dest: Path, files: Mapping[str, str], sorted_paths: Sequence[str]) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for rel_path in sorted_paths:
            info = zipfile.ZipInfo(filename=rel_path, date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, files[rel_path].encode("utf-8"))


def _slugify(name: str) -> str:
    slug = _SLUG_RE.sub("-", name.strip().lower()).strip("-")
    return slug or "vertebra-aistudio-app"


def _render_metadata_json(config: AIStudioExportConfig) -> str:
    payload = {
        "name": config.app_name,
        "description": config.description,
        "requestFramePermissions": list(config.request_frame_permissions),
        "majorCapabilities": list(config.major_capabilities),
    }
    return format_json(payload) + "\n"


def _render_env_example(*, runtime: AIStudioRuntime) -> str:
    if runtime == "python":
        return "GEMINI_API_KEY=\nGEMINI_MODEL=\nPORT=\n"
    return "GEMINI_API_KEY=\nGEMINI_MODEL=\nVERTEBRA_URL=\nPORT=\n"


def _render_python_bundle(
    config: AIStudioExportConfig,
    inspected: _InspectedApp,
    mock_payload: Mapping[str, Any],
) -> dict[str, str]:
    files: dict[str, str] = {
        "metadata.json": _render_metadata_json(config),
        ".env.example": _render_env_example(runtime="python"),
        "requirements.txt": "vertebra-core>=0.12.0\n",
        "app.py": _render_python_app_py(config, inspected),
        "static/index.html": _render_python_index_html(config),
    }
    if config.include_mocks:
        files["mocks/tools.json"] = format_json(dict(mock_payload)) + "\n"
    return files


def _render_python_app_py(config: AIStudioExportConfig, inspected: _InspectedApp) -> str:
    app_name_lit = repr(config.app_name)
    desc_lit = repr(config.description)
    mcp_path_lit = repr(inspected.mcp_path)
    acp_path_lit = repr(inspected.acp_path)
    default_port_lit = repr(str(config.port))
    return f'''"""Google AI Studio Python 3.12+ entrypoint generated by Vertebra."""

import os
from pathlib import Path
from typing import Any

from vertebra import Vertebra, get, post
from vertebra.agent.acp.models import ACPConfig
from vertebra.agent.agents import AgentMessage
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.agent.providers.google import GoogleGenAIProvider
from vertebra.cli.run import run as run_cli
from vertebra.utils.serializers import decode_json

APP_NAME: str = {app_name_lit}
APP_DESCRIPTION: str = {desc_lit}
BASE_DIR: Path = Path(__file__).resolve().parent
STATIC_INDEX: Path = BASE_DIR / "static" / "index.html"
MOCK_TOOLS_PATH: Path = BASE_DIR / "mocks" / "tools.json"


def _load_mock_catalog() -> dict[str, Any]:
    """Load optional schema-derived tool mock fixtures bundled alongside app.py."""
    if not MOCK_TOOLS_PATH.is_file():
        return {{"appName": APP_NAME, "tools": []}}
    decoded = decode_json(MOCK_TOOLS_PATH.read_bytes())
    return decoded if isinstance(decoded, dict) else {{"appName": APP_NAME, "tools": []}}


@get("/")
async def index() -> tuple[int, dict[str, str], bytes]:
    """Serve the built-in AI Studio preview HTML page."""
    body = STATIC_INDEX.read_bytes() if STATIC_INDEX.is_file() else b"<h1>Vertebra AI Studio App</h1>"
    return (200, {{"content-type": "text/html; charset=utf-8"}}, body)


@get("/health")
async def health() -> dict[str, Any]:
    """Report liveness and active port configuration for the AI Studio proxy."""
    return {{
        "status": "ok",
        "runtime": "python",
        "app": APP_NAME,
        "port": int(os.environ.get("PORT", {default_port_lit})),
    }}


@get("/api/tools")
async def api_tools() -> dict[str, Any]:
    """Expose bundled tool schemas and deterministic mock payloads for preview."""
    return _load_mock_catalog()


@post("/api/chat")
async def api_chat(data: dict[str, Any]) -> dict[str, Any]:
    """Invoke Gemini strictly server-side using the GEMINI_API_KEY environment secret."""
    prompt = str(data.get("prompt") or "").strip()
    if not prompt:
        return {{"error": "Prompt must be a non-empty string."}}

    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        catalog = _load_mock_catalog()
        tool_names = [item.get("name", "") for item in catalog.get("tools", ()) if isinstance(item, dict)]
        return {{
            "mode": "mock",
            "reply": f"Preview mode for {{APP_NAME}} (set GEMINI_API_KEY in AI Studio Secrets for live Gemini turns).",
            "prompt": prompt,
            "tools": tool_names,
        }}

    provider = GoogleGenAIProvider(
        model=os.environ.get("GEMINI_MODEL") or None,
        api_key=api_key,
    )
    chunks: list[str] = []
    try:
        async for batch in provider.stream_chat_batches(
            [AgentMessage(role="user", content=prompt)],
            (),
            APP_DESCRIPTION,
        ):
            for delta in batch:
                if delta.text:
                    chunks.append(delta.text)
    finally:
        await provider.aclose()
    return {{"mode": "live", "reply": "".join(chunks)}}


def create_app() -> Vertebra:
    """Assemble the standalone Vertebra application with MCP, ACP, and AI Studio API routes."""
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name=APP_NAME, path={mcp_path_lit}),
            acp=ACPConfig(path={acp_path_lit}),
        )
    )
    return Vertebra(
        route_handlers=[index, health, api_tools, api_chat],
        plugins=[plugin],
    )


app: Vertebra = create_app()


def main() -> None:
    """Bind 0.0.0.0 on the PORT environment variable (default 3000) for AI Studio Build."""
    port = int(os.environ.get("PORT", {default_port_lit}))
    run_cli.main(
        ["app:app", "--host", "0.0.0.0", "--port", str(port)],
        prog_name="vtb run",
        standalone_mode=False,
    )


if __name__ == "__main__":
    main()
'''


def _render_python_index_html(config: AIStudioExportConfig) -> str:
    title = _escape_html(config.app_name)
    desc = _escape_html(config.description)
    return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>{title}</title>
    <style>
      body {{ font-family: system-ui, sans-serif; margin: 2rem auto; max-width: 760px; padding: 0 1rem; color: #0f172a; }}
      header {{ margin-bottom: 1.5rem; }}
      form {{ display: flex; gap: 0.5rem; margin-bottom: 1rem; }}
      input {{ flex: 1; padding: 0.6rem 0.8rem; border: 1px solid #cbd5e1; border-radius: 0.5rem; }}
      button {{ padding: 0.6rem 1rem; border: none; border-radius: 0.5rem; background: #2563eb; color: #fff; cursor: pointer; }}
      pre {{ background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 0.5rem; padding: 1rem; overflow-x: auto; }}
    </style>
  </head>
  <body>
    <header>
      <h1>{title}</h1>
      <p>{desc}</p>
    </header>
    <form id="chat-form">
      <input id="prompt" type="text" placeholder="Ask your Vertebra agent..." required />
      <button type="submit">Send</button>
    </form>
    <pre id="output">Ready. Credentials are managed strictly server-side via GEMINI_API_KEY.</pre>
    <section>
      <h2>Discovered Tools</h2>
      <pre id="tools">Loading tools...</pre>
    </section>
    <script>
      async function loadTools() {{
        const res = await fetch("/api/tools");
        const data = await res.json();
        document.getElementById("tools").textContent = JSON.stringify(data.tools || [], null, 2);
      }}
      document.getElementById("chat-form").addEventListener("submit", async (event) => {{
        event.preventDefault();
        const prompt = document.getElementById("prompt").value;
        const res = await fetch("/api/chat", {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify({{ prompt }}),
        }});
        const data = await res.json();
        document.getElementById("output").textContent = JSON.stringify(data, null, 2);
      }});
      loadTools();
    </script>
  </body>
</html>
"""


def _render_web_bundle(
    config: AIStudioExportConfig,
    inspected: _InspectedApp,
    mock_payload: Mapping[str, Any],
) -> dict[str, str]:
    files: dict[str, str] = {
        "metadata.json": _render_metadata_json(config),
        ".env.example": _render_env_example(runtime="web"),
        "package.json": _render_web_package_json(config),
        "tsconfig.json": _render_web_tsconfig_json(),
        "vite.config.ts": _render_web_vite_config(config),
        "server.ts": _render_web_server_ts(config, inspected),
        "index.html": _render_web_index_html(config),
        "src/index.css": _render_web_index_css(),
        "src/main.tsx": _render_web_main_tsx(),
        "src/App.tsx": _render_web_app_tsx(config),
    }
    if config.include_mocks:
        files["src/mocks/tools.json"] = format_json(dict(mock_payload)) + "\n"
    return files


def _render_web_package_json(config: AIStudioExportConfig) -> str:
    payload = {
        "name": _slugify(config.app_name),
        "private": True,
        "version": "0.1.0",
        "type": "module",
        "engines": {"node": ">=22.0.0"},
        "scripts": {
            "dev": "tsx server.ts",
            "build": "vite build",
            "start": "NODE_ENV=production tsx server.ts",
        },
        "dependencies": {
            "@google/genai": "^1.0.0",
            "@vertebra/client": f"^{__version__}",
            "react": "^19.0.0",
            "react-dom": "^19.0.0",
        },
        "devDependencies": {
            "@tailwindcss/vite": "^4.0.0",
            "@types/node": "^22.0.0",
            "@types/react": "^19.0.0",
            "@types/react-dom": "^19.0.0",
            "@vitejs/plugin-react": "^4.3.0",
            "tailwindcss": "^4.0.0",
            "tsx": "^4.19.0",
            "typescript": "^5.7.0",
            "vite": "^6.0.0",
        },
    }
    return format_json(payload) + "\n"


def _render_web_tsconfig_json() -> str:
    payload = {
        "compilerOptions": {
            "target": "ES2022",
            "module": "ESNext",
            "moduleResolution": "Bundler",
            "jsx": "react-jsx",
            "strict": True,
            "resolveJsonModule": True,
            "esModuleInterop": True,
            "skipLibCheck": True,
            "noEmit": True,
        },
        "include": ["src", "server.ts", "vite.config.ts"],
    }
    return format_json(payload) + "\n"


def _render_web_vite_config(config: AIStudioExportConfig) -> str:
    return f"""import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import {{ defineConfig }} from "vite";

export default defineConfig({{
  plugins: [react(), tailwindcss()],
  server: {{
    host: "0.0.0.0",
    port: {config.port},
  }},
}});
"""


def _render_web_server_ts(config: AIStudioExportConfig, inspected: _InspectedApp) -> str:
    """Render the Node 22 server with the ACP WebSocket relay and streaming HTTP proxy."""
    app_name_json = format_json(config.app_name)
    mcp_path_json = format_json(inspected.mcp_path)
    acp_path_json = format_json(inspected.acp_path)
    return f"""import {{ existsSync, readFileSync, realpathSync, statSync }} from "node:fs";
import {{
  type ClientRequest,
  createServer,
  request as httpRequest,
  type IncomingMessage,
  STATUS_CODES,
  type ServerResponse,
}} from "node:http";
import {{ request as httpsRequest }} from "node:https";
import type {{ AddressInfo, Socket }} from "node:net";
import {{ extname, isAbsolute, join, relative, resolve, sep }} from "node:path";
import {{ type Duplex, Readable }} from "node:stream";
import type {{ ReadableStream as NodeReadableStream }} from "node:stream/web";

const APP_NAME = {app_name_json};
const MCP_PATH = {mcp_path_json};
const ACP_PATH = {acp_path_json};
const PORT = Number(process.env.PORT ?? "{config.port}");
const DIST_DIR = resolve(process.cwd(), "dist");
const MOCKS_PATH = resolve(process.cwd(), "src", "mocks", "tools.json");
const ACP_RELAY_PATH = "/api/acp";
const RELAY_CONNECT_TIMEOUT_MS = 10_000;
const RELAY_REQUEST_HEADERS = [
  "origin",
  "sec-websocket-key",
  "sec-websocket-version",
  "sec-websocket-protocol",
  "sec-websocket-extensions",
  "user-agent",
];
const PROXY_REQUEST_HEADERS = [
  "content-type",
  "accept",
  "mcp-protocol-version",
  "mcp-session-id",
  "acp-session-id",
  "last-event-id",
];
const PROXY_RESPONSE_HEADERS = ["cache-control", "mcp-session-id", "mcp-protocol-version", "acp-session-id"];

interface MockToolCatalog {{
  appName: string;
  tools: Array<{{
    name: string;
    title?: string;
    description?: string;
    inputSchema?: Record<string, unknown>;
    mockInput?: unknown;
    mockOutput?: unknown;
  }}>;
}}

function readMockCatalog(): MockToolCatalog {{
  if (!existsSync(MOCKS_PATH)) {{
    return {{ appName: APP_NAME, tools: [] }};
  }}
  return JSON.parse(readFileSync(MOCKS_PATH, "utf-8")) as MockToolCatalog;
}}

async function readRequestBody(req: IncomingMessage): Promise<Buffer> {{
  const chunks: Buffer[] = [];
  for await (const chunk of req) {{
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
  }}
  return Buffer.concat(chunks);
}}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {{
  res.writeHead(status, {{ "Content-Type": "application/json; charset=utf-8" }});
  res.end(JSON.stringify(payload));
}}

type VertebraBase =
  | {{ kind: "unset" }}
  | {{ kind: "invalid"; message: string }}
  | {{ kind: "ok"; origin: string; prefix: string }};
type VertebraTarget = {{ kind: "unset" }} | {{ kind: "invalid"; message: string }} | {{ kind: "ok"; url: URL }};

const VERTEBRA_BASE = parseVertebraUrl((process.env.VERTEBRA_URL ?? "").trim());

function parseVertebraUrl(raw: string): VertebraBase {{
  if (!raw) {{
    return {{ kind: "unset" }};
  }}
  const base = URL.canParse(raw) ? new URL(raw) : null;
  if (!base || (base.protocol !== "http:" && base.protocol !== "https:")) {{
    return {{ kind: "invalid", message: "VERTEBRA_URL must be an absolute http:// or https:// URL." }};
  }}
  if (base.search || base.hash) {{
    return {{ kind: "invalid", message: "VERTEBRA_URL must not include a query string or fragment." }};
  }}
  return {{ kind: "ok", origin: base.origin, prefix: base.pathname.replace(/\\/+$/, "") }};
}}

function vertebraTarget(path: string, search = ""): VertebraTarget {{
  if (VERTEBRA_BASE.kind !== "ok") {{
    return VERTEBRA_BASE;
  }}
  return {{ kind: "ok", url: new URL(`${{VERTEBRA_BASE.origin}}${{VERTEBRA_BASE.prefix}}${{path}}${{search}}`) }};
}}

async function handleChat(req: IncomingMessage, res: ServerResponse): Promise<void> {{
  const raw = await readRequestBody(req);
  const body = raw.length > 0 ? (JSON.parse(raw.toString("utf-8")) as Record<string, unknown>) : {{}};
  const prompt = String(body.prompt ?? "").trim();
  if (!prompt) {{
    sendJson(res, 400, {{ error: "Prompt must be a non-empty string." }});
    return;
  }}

  const apiKey = (process.env.GEMINI_API_KEY ?? "").trim();
  if (!apiKey) {{
    const catalog = readMockCatalog();
    sendJson(res, 200, {{
      mode: "mock",
      reply: `Preview response for ${{APP_NAME}}. Configure GEMINI_API_KEY in AI Studio Secrets for live Gemini Interactions.`,
      tools: catalog.tools.map((tool) => tool.name),
    }});
    return;
  }}

  const mcpTarget = vertebraTarget(MCP_PATH);
  if (mcpTarget.kind === "invalid") {{
    sendJson(res, 502, {{ error: mcpTarget.message }});
    return;
  }}
  const {{ GoogleGenAI }} = await import("@google/genai");
  const ai = new GoogleGenAI({{ apiKey }});
  const model = process.env.GEMINI_MODEL || "gemini-2.5-flash";
  const tools =
    mcpTarget.kind === "ok"
      ? [
          {{
            type: "mcp_server" as const,
            name: APP_NAME,
            url: mcpTarget.url.href,
          }},
        ]
      : [];

  const interaction = await (ai as unknown as {{
    interactions: {{
      create: (params: Record<string, unknown>) => Promise<Record<string, unknown>>;
    }};
  }}).interactions.create({{
    model,
    input: prompt,
    ...(tools.length > 0 ? {{ tools }} : {{}}),
  }});
  sendJson(res, 200, {{ mode: "live", interaction }});
}}

async function proxyUpstream(
  req: IncomingMessage,
  res: ServerResponse,
  upstreamPath: string,
  fallbackPayload: unknown,
): Promise<void> {{
  const target = vertebraTarget(upstreamPath);
  if (target.kind === "unset") {{
    sendJson(res, 200, fallbackPayload);
    return;
  }}
  if (target.kind === "invalid") {{
    sendJson(res, 502, {{ error: target.message }});
    return;
  }}
  const body = req.method === "GET" || req.method === "HEAD" ? undefined : await readRequestBody(req);
  const headers: Record<string, string> = {{}};
  for (const name of PROXY_REQUEST_HEADERS) {{
    const value = req.headers[name];
    if (typeof value === "string") {{
      headers[name] = value;
    }}
  }}

  const controller = new AbortController();
  res.on("close", () => {{
    if (!res.writableFinished) {{
      controller.abort();
    }}
  }});
  const upstream = await fetch(target.url, {{
    method: req.method ?? "POST",
    headers,
    body: body === undefined ? undefined : new Uint8Array(body),
    signal: controller.signal,
  }});
  const responseHeaders: Record<string, string> = {{
    "content-type": upstream.headers.get("content-type") ?? "application/json",
  }};
  for (const name of PROXY_RESPONSE_HEADERS) {{
    const value = upstream.headers.get(name);
    if (value !== null) {{
      responseHeaders[name] = value;
    }}
  }}
  res.writeHead(upstream.status, responseHeaders);
  if (upstream.body === null) {{
    res.end();
    return;
  }}
  Readable.fromWeb(upstream.body as NodeReadableStream<Uint8Array>)
    .on("error", () => res.destroy())
    .pipe(res);
}}

function rejectUpgrade(socket: Duplex, status: number, message: string): void {{
  if (socket.destroyed || socket.writableEnded) {{
    return;
  }}
  const body = Buffer.from(message, "utf-8");
  const head =
    `HTTP/1.1 ${{status}} ${{STATUS_CODES[status] ?? "Error"}}\\r\\n` +
    "Connection: close\\r\\n" +
    "Content-Type: text/plain; charset=utf-8\\r\\n" +
    `Content-Length: ${{body.length}}\\r\\n\\r\\n`;
  socket.end(Buffer.concat([Buffer.from(head, "latin1"), body]), () => socket.destroy());
}}

function relayAcpUpgrade(req: IncomingMessage, socket: Duplex, head: Buffer): void {{
  let upstreamReq: ClientRequest | null = null;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let settled = false;
  const settle = (): boolean => {{
    if (settled) {{
      return false;
    }}
    settled = true;
    clearTimeout(timer);
    upstreamReq?.destroy();
    return true;
  }};
  const abandon = (): void => {{
    if (settle()) {{
      socket.destroy();
    }}
  }};
  const fail = (status: number, message: string): void => {{
    if (settle()) {{
      rejectUpgrade(socket, status, message);
    }}
  }};
  socket.on("error", abandon);

  let reqUrl: URL;
  try {{
    reqUrl = new URL(req.url ?? "/", "http://localhost");
  }} catch {{
    fail(400, "Bad Request");
    return;
  }}
  if (reqUrl.pathname !== ACP_RELAY_PATH) {{
    fail(404, "Not Found");
    return;
  }}
  const target = vertebraTarget(ACP_PATH, reqUrl.search);
  if (target.kind === "unset") {{
    fail(503, "Configure VERTEBRA_URL to relay live ACP sessions.");
    return;
  }}
  if (target.kind === "invalid") {{
    fail(502, target.message);
    return;
  }}

  socket.on("data", abandon);
  socket.on("end", abandon);
  socket.on("close", abandon);

  const headers: Record<string, string> = {{ Connection: "Upgrade", Upgrade: "websocket" }};
  for (const name of RELAY_REQUEST_HEADERS) {{
    const value = req.headers[name];
    if (typeof value === "string") {{
      headers[name] = value;
    }}
  }}
  upstreamReq = (target.url.protocol === "https:" ? httpsRequest : httpRequest)(target.url, {{ method: "GET", headers }});
  timer = setTimeout(() => {{
    fail(504, "Upstream ACP endpoint did not answer the WebSocket upgrade in time.");
  }}, RELAY_CONNECT_TIMEOUT_MS);

  upstreamReq.on("upgrade", (upstreamRes: IncomingMessage, upstreamSocket: Socket, upstreamHead: Buffer) => {{
    if (settled) {{
      upstreamSocket.destroy();
      return;
    }}
    settled = true;
    clearTimeout(timer);
    const closeBoth = (): void => {{
      socket.destroy();
      upstreamSocket.destroy();
    }};
    upstreamSocket.on("error", closeBoth);
    upstreamSocket.on("close", closeBoth);
    socket.on("close", closeBoth);

    const raw = upstreamRes.rawHeaders;
    let response = "HTTP/1.1 101 Switching Protocols\\r\\n";
    for (let index = 0; index + 1 < raw.length; index += 2) {{
      response += `${{raw[index]}}: ${{raw[index + 1]}}\\r\\n`;
    }}
    socket.write(`${{response}}\\r\\n`);
    if (upstreamHead.length > 0) {{
      socket.write(upstreamHead);
    }}
    if (head.length > 0) {{
      upstreamSocket.write(head);
    }}
    (socket as Socket).setNoDelay(true);
    upstreamSocket.setNoDelay(true);
    socket.removeListener("data", abandon);
    socket.removeListener("end", abandon);
    socket.pipe(upstreamSocket);
    upstreamSocket.pipe(socket);
  }});
  upstreamReq.on("response", (upstreamRes: IncomingMessage) => {{
    upstreamRes.resume();
    fail(upstreamRes.statusCode ?? 502, "Upstream ACP endpoint refused the WebSocket upgrade.");
  }});
  upstreamReq.on("error", () => {{
    fail(502, "Upstream ACP endpoint is unreachable.");
  }});
  upstreamReq.end();
}}

function serveStatic(reqPath: string, res: ServerResponse): void {{
  let decodedPath: string;
  try {{
    decodedPath = decodeURIComponent(reqPath);
  }} catch {{
    res.writeHead(400, {{ "Content-Type": "text/plain" }});
    res.end("Bad Request");
    return;
  }}
  if (decodedPath.includes("\\0")) {{
    res.writeHead(400, {{ "Content-Type": "text/plain" }});
    res.end("Bad Request");
    return;
  }}
  const safePath = decodedPath === "/" ? "/index.html" : decodedPath;
  const candidate = resolve(DIST_DIR, safePath.replace(/^\\/+/, ""));
  const rel = relative(DIST_DIR, candidate);
  if (rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel)) {{
    res.writeHead(403, {{ "Content-Type": "text/plain" }});
    res.end("Forbidden");
    return;
  }}
  let realDistDir: string;
  try {{
    realDistDir = realpathSync(DIST_DIR);
  }} catch {{
    res.writeHead(404, {{ "Content-Type": "text/plain" }});
    res.end("Build output not found. Run npm run build.");
    return;
  }}
  const indexPath = join(DIST_DIR, "index.html");
  const candidates = existsSync(candidate) ? [candidate, indexPath] : [indexPath];
  let target: string | null = null;
  for (const entry of candidates) {{
    if (!existsSync(entry)) {{
      continue;
    }}
    let realEntry: string;
    let isFile: boolean;
    try {{
      realEntry = realpathSync(entry);
      isFile = statSync(realEntry).isFile();
    }} catch {{
      continue;
    }}
    const realRel = relative(realDistDir, realEntry);
    if (realRel === ".." || realRel.startsWith(".." + sep) || isAbsolute(realRel)) {{
      res.writeHead(403, {{ "Content-Type": "text/plain" }});
      res.end("Forbidden");
      return;
    }}
    if (isFile) {{
      target = realEntry;
      break;
    }}
  }}
  if (target === null) {{
    res.writeHead(404, {{ "Content-Type": "text/plain" }});
    res.end("Build output not found. Run npm run build.");
    return;
  }}
  const mimeByExt: Record<string, string> = {{
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
  }};
  res.writeHead(200, {{ "Content-Type": mimeByExt[extname(target)] ?? "application/octet-stream" }});
  res.end(readFileSync(target));
}}

async function start(): Promise<void> {{
  const isProd = process.env.NODE_ENV === "production";
  const vite = isProd
    ? null
    : await (await import("vite")).createServer({{
        server: {{ middlewareMode: true }},
        appType: "spa",
      }});

  const server = createServer(async (req, res) => {{
    let reqUrl: URL;
    try {{
      reqUrl = new URL(req.url ?? "/", `http://localhost:${{PORT}}`);
    }} catch {{
      sendJson(res, 400, {{ error: "Bad Request" }});
      return;
    }}
    try {{
      if (reqUrl.pathname === "/api/health") {{
        sendJson(res, 200, {{ status: "ok", runtime: "web", app: APP_NAME, port: PORT }});
        return;
      }}
      if (reqUrl.pathname === "/api/tools") {{
        sendJson(res, 200, readMockCatalog());
        return;
      }}
      if (reqUrl.pathname === "/api/chat" && req.method === "POST") {{
        await handleChat(req, res);
        return;
      }}
      if (reqUrl.pathname === "/api/mcp") {{
        const catalog = readMockCatalog();
        await proxyUpstream(req, res, MCP_PATH, {{
          jsonrpc: "2.0",
          result: {{ tools: catalog.tools, mock: true }},
        }});
        return;
      }}
      if (reqUrl.pathname === ACP_RELAY_PATH) {{
        await proxyUpstream(req, res, ACP_PATH, {{
          protocolVersion: 1,
          status: "mock",
          message: "Configure VERTEBRA_URL to proxy live ACP sessions.",
        }});
        return;
      }}
      if (vite) {{
        vite.middlewares(req, res);
        return;
      }}
      serveStatic(reqUrl.pathname, res);
    }} catch (err) {{
      sendJson(res, 500, {{ error: err instanceof Error ? err.message : String(err) }});
    }}
  }});

  server.on("upgrade", relayAcpUpgrade);
  server.listen(PORT, "0.0.0.0", () => {{
    const {{ port }} = server.address() as AddressInfo;
    console.log(`${{APP_NAME}} listening on http://0.0.0.0:${{port}}`);
  }});
}}

void start();
"""


def _render_web_index_html(config: AIStudioExportConfig) -> str:
    title = _escape_html(config.app_name)
    return f"""<!doctype html>
<html lang="en">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>{title}</title>
  </head>
  <body class="bg-slate-950 text-slate-100 antialiased">
    <div id="root"></div>
    <script type="module" src="/src/main.tsx"></script>
  </body>
</html>
"""


def _render_web_index_css() -> str:
    return '@import "tailwindcss";\n'


def _render_web_main_tsx() -> str:
    return """import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";
import "./index.css";

const rootEl = document.getElementById("root");
if (rootEl) {
  createRoot(rootEl).render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}
"""


def _render_web_app_tsx(config: AIStudioExportConfig) -> str:
    """Render the React frontend; WebMCP targets the local /api/mcp proxy."""
    app_name_json = format_json(config.app_name)
    desc_json = format_json(config.description)
    return f"""import {{
  A2UISurfaceStore,
  ACPClient,
  registerWebMCPTools,
  renderA2UISurfaceToHtml,
  type WebMCPToolDescriptor,
}} from "@vertebra/client";
import {{ type FormEvent, useEffect, useMemo, useState }} from "react";

interface ExportedTool {{
  name: string;
  title?: string;
  description?: string;
  inputSchema?: Record<string, unknown>;
  mockInput?: unknown;
  mockOutput?: unknown;
}}

const APP_NAME = {app_name_json};
const APP_DESCRIPTION = {desc_json};

export function App() {{
  const [prompt, setPrompt] = useState("");
  const [reply, setReply] = useState("Ready. Gemini API credentials stay strictly server-side.");
  const [tools, setTools] = useState<ExportedTool[]>([]);
  const [acpStatus, setAcpStatus] = useState<"idle" | "connected" | "preview">("preview");

  const surfaceStore = useMemo(() => {{
    const store = new A2UISurfaceStore();
    store.processMessage({{
      version: "1.0",
      createSurface: {{
        surfaceId: "overview",
        rootId: "root",
        components: [
          {{ id: "root", component: "Column", children: ["heading"] }},
          {{ id: "heading", component: "Text", text: APP_NAME }},
        ],
      }},
    }});
    return store;
  }}, []);

  const surfaceHtml = useMemo(() => {{
    const surface = surfaceStore.getSurface("overview");
    return surface ? renderA2UISurfaceToHtml(surface) : "";
  }}, [surfaceStore]);

  useEffect(() => {{
    let active = true;
    const acpUrl = `${{window.location.protocol === "https:" ? "wss:" : "ws:"}}//${{window.location.host}}/api/acp`;
    const acpClient = new ACPClient({{ url: acpUrl }});

    void fetch("/api/tools")
      .then((response) => response.json())
      .then((catalog: {{ tools?: ExportedTool[] }}) => {{
        if (!active) {{
          return;
        }}
        const loaded = Array.isArray(catalog.tools) ? catalog.tools : [];
        setTools(loaded);
        const descriptors: WebMCPToolDescriptor[] = loaded.map((item) => ({{
          name: item.name,
          description: item.description ?? item.title ?? item.name,
          inputSchema: item.inputSchema ?? {{ type: "object" }},
        }}));
        if (descriptors.length > 0) {{
          registerWebMCPTools({{
            manifest: {{
              mcpEndpoint: "/api/mcp",
              tools: descriptors,
            }},
          }});
        }}
      }})
      .catch(() => {{
        if (active) {{
          setTools([]);
        }}
      }});

    void acpClient
      .initialize()
      .then(() => {{
        if (active) {{
          setAcpStatus("connected");
        }}
      }})
      .catch(() => {{
        if (active) {{
          setAcpStatus("preview");
        }}
      }});

    return () => {{
      active = false;
      acpClient.close();
    }};
  }}, []);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {{
    event.preventDefault();
    const response = await fetch("/api/chat", {{
      method: "POST",
      headers: {{ "Content-Type": "application/json" }},
      body: JSON.stringify({{ prompt }}),
    }});
    const payload = (await response.json()) as Record<string, unknown>;
    setReply(JSON.stringify(payload, null, 2));
  }}

  return (
    <main className="mx-auto flex min-h-screen max-w-4xl flex-col gap-6 p-6">
      <header className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
        <div className="flex items-center justify-between gap-4">
          <div>
            <h1 className="text-2xl font-semibold text-white">{{APP_NAME}}</h1>
            <p className="mt-1 text-sm text-slate-300">{{APP_DESCRIPTION}}</p>
          </div>
          <span className="rounded-full bg-slate-800 px-3 py-1 text-xs font-medium text-sky-300">
            ACP: {{acpStatus}}
          </span>
        </div>
      </header>

      <section className="rounded-xl border border-slate-800 bg-slate-900/50 p-5">
        <form onSubmit={{handleSubmit}} className="flex gap-3">
          <input
            type="text"
            value={{prompt}}
            onChange={{(event) => setPrompt(event.target.value)}}
            placeholder="Send a prompt through /api/chat..."
            className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
            required
          />
          <button
            type="submit"
            className="rounded-lg bg-sky-500 px-4 py-2 text-sm font-medium text-slate-950 hover:bg-sky-400"
          >
            Send
          </button>
        </form>
        <pre className="mt-4 overflow-x-auto rounded-lg bg-slate-950 p-4 text-xs text-slate-200">{{reply}}</pre>
      </section>

      <section className="grid gap-4 md:grid-cols-2">
        <div className="rounded-xl border border-slate-800 bg-slate-900/50 p-5">
          <h2 className="text-sm font-semibold uppercase tracking-wide text-slate-400">
            A2UI v1.0 Surface
          </h2>
          <div className="mt-3 text-sm text-slate-200" dangerouslySetInnerHTML={{{{ __html: surfaceHtml }}}} />
        </div>
        <div className="rounded-xl border border-slate-800 bg-slate-900/50 p-5">
          <h2 className="text-sm font-semibold uppercase tracking-wide text-slate-400">
            MCP / WebMCP Tools ({{tools.length}})
          </h2>
          <ul className="mt-3 space-y-2 text-xs text-slate-300">
            {{tools.map((item) => (
              <li key={{item.name}} className="rounded-md border border-slate-800 bg-slate-950 p-2">
                <div className="font-mono font-semibold text-sky-300">{{item.name}}</div>
                {{item.description ? <p className="mt-1 text-slate-400">{{item.description}}</p> : null}}
              </li>
            ))}}
          </ul>
        </div>
      </section>
    </main>
  );
}}
"""


def _escape_html(value: str) -> str:
    return (
        value.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&#39;")
    )
